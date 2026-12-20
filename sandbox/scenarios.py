"""Drive the sandbox queue through real GitHub and assert what GitHub shows.

Usage: python3 -I sandbox/scenarios.py [scenario ...]   (default: all)
Each scenario reproduces a bug seen live; it prints PASS/FAIL with evidence
and cleans up its PRs and branches. Exit 1 if any scenario failed.
"""

import json
import pathlib
import shutil
import sys
import time
import traceback
from dataclasses import dataclass, field

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from sandboxlib import LABEL, REPO, TRUNK, WORK, api, graphql, run, sandbox_app  # noqa: E402

POLL = 10
LAND_TIMEOUT = 12 * 60
HOLD_TIMEOUT = 5 * 60
CLONE = WORK / "clone"
BOT = sandbox_app()["slug"] + "[bot]"
RUN_ID = time.strftime("%m%d%H%M%S")


class Failed(Exception):
    pass


def check(cond: bool, msg: str) -> None:
    if not cond:
        raise Failed(msg)


def git(*args: str) -> str:
    return run("git", *args, cwd=CLONE).strip()


def master_sha() -> str:
    return api(f"repos/{REPO}/commits/{TRUNK}")["sha"]


@dataclass
class PR:
    number: int
    title: str
    branch: str


@dataclass
class Scenario:
    name: str
    prs: list[PR] = field(default_factory=list)
    start_sha: str = ""
    start_time: str = ""
    evidence: list[str] = field(default_factory=list)

    def note(self, line: str) -> None:
        self.evidence.append(line)
        print(f"    {line}", flush=True)

    # --- building PRs -----------------------------------------------------

    def branch(self, key: str) -> str:
        return f"sbx/{RUN_ID}/{self.name}/{key}"

    def make_pr(self, key: str, files: dict[str, str], base: str = TRUNK, title: str = "") -> PR:
        br = self.branch(key)
        git("checkout", "-q", "-B", br, f"origin/{base}")
        for path, content in files.items():
            p = CLONE / path
            p.parent.mkdir(parents=True, exist_ok=True)
            p.write_text(content)
        title = title or f"fix: sandbox {self.name} {key} {RUN_ID}"
        git("add", "-A")
        git("commit", "-qm", title)
        git("push", "-q", "-u", "origin", br)
        url = run("gh", "pr", "create", "-R", REPO, "--base", base, "--head", br, "--title", title, "--body", f"sandbox scenario {self.name}").strip()
        pr = PR(int(url.rsplit("/", 1)[1]), title, br)
        self.prs.append(pr)
        self.note(f"opened #{pr.number} {br} -> {base}")
        return pr

    def push_more(self, pr: PR, files: dict[str, str], msg: str) -> str:
        git("checkout", "-q", pr.branch)
        for path, content in files.items():
            (CLONE / path).write_text(content)
        git("add", "-A")
        git("commit", "-qm", msg)
        git("push", "-q", "origin", pr.branch)
        return git("rev-parse", "HEAD")

    def label(self, *prs: PR) -> None:
        for pr in prs:
            api(f"repos/{REPO}/issues/{pr.number}/labels", "POST", {"labels": [LABEL]})
        self.note("labelled " + ", ".join(f"#{p.number}" for p in prs))

    # --- reading GitHub ---------------------------------------------------

    def pull(self, pr: PR) -> dict:
        return api(f"repos/{REPO}/pulls/{pr.number}")

    def labels(self, pr: PR) -> list[str]:
        return [lb["name"] for lb in api(f"repos/{REPO}/issues/{pr.number}/labels")]

    def bot_comments(self, pr: PR) -> list[str]:
        return [c["body"] for c in api(f"repos/{REPO}/issues/{pr.number}/comments?per_page=100") if c["user"]["login"] == BOT]

    def mq_status(self, pr: PR) -> str:
        head = self.pull(pr)["head"]["sha"]
        for st in api(f"repos/{REPO}/commits/{head}/statuses?per_page=100"):
            if st["context"] == "gitea-mq":
                return f"{st['state']}: {st['description']}"
        return ""

    def wait(self, what: str, fn, timeout: int = LAND_TIMEOUT):
        deadline = time.time() + timeout
        while time.time() < deadline:
            got = fn()
            if got:
                return got
            time.sleep(POLL)
        raise Failed(f"timed out after {timeout}s waiting for {what}")

    def wait_merged(self, *prs: PR, timeout: int = LAND_TIMEOUT) -> None:
        def done():
            states = {p.number: self.pull(p) for p in prs}
            for p in prs:
                d = states[p.number]
                if d["state"] == "closed" and not d["merged"]:
                    raise Failed(f"#{p.number} was closed without merging")
                if not d["merged"]:
                    comments = self.bot_comments(p)
                    if comments and comments[-1].startswith(("❌", "⚠️")) and LABEL not in self.labels(p):
                        raise Failed(f"#{p.number} was ejected: {comments[-1][:400]}")
            return all(states[p.number]["merged"] for p in prs)

        self.wait("merge of " + ", ".join(f"#{p.number}" for p in prs), done, timeout)
        self.note("merged: " + ", ".join(f"#{p.number}" for p in prs))

    def wait_ejected(self, pr: PR, timeout: int = LAND_TIMEOUT) -> str:
        def ejected():
            if LABEL in self.labels(pr):
                return ""
            comments = [c for c in self.bot_comments(pr) if c.startswith(("❌", "⚠️"))]
            return comments[-1] if comments else ""

        body = self.wait(f"ejection of #{pr.number}", ejected, timeout)
        check(not self.pull(pr)["merged"], f"#{pr.number} merged although it was ejected")
        self.note(f"#{pr.number} ejected: {body.splitlines()[0][:200]}")
        return body

    def wait_hold(self, pr: PR, needle: str, timeout: int = HOLD_TIMEOUT) -> str:
        last = [""]

        def held():
            last[0] = self.mq_status(pr)
            return last[0] if needle.lower() in last[0].lower() else ""

        try:
            got = self.wait(f"hold reason containing {needle!r} on #{pr.number}", held, timeout)
        except Failed as e:
            raise Failed(f"{e}; last gitea-mq status: {last[0]!r}; bot comments: {self.bot_comments(pr)[-1:]}")
        self.note(f"#{pr.number} status: {got}")
        return got

    # --- assertions on master ---------------------------------------------

    def assert_landed(self, *prs: PR) -> None:
        """Master gained exactly one squash commit per PR, titled '<title> (#N)', and nothing else."""
        cmp = api(f"repos/{REPO}/compare/{self.start_sha}...{TRUNK}")
        subjects = [c["commit"]["message"].splitlines()[0] for c in cmp["commits"]]
        want = sorted(f"{p.title} (#{p.number})" for p in prs)
        check(sorted(subjects) == want, f"master gained {subjects}, want exactly {want}")
        for c in cmp["commits"]:
            check(len(c["parents"]) == 1, f"{c['sha'][:10]} is a merge commit")
        for p in prs:
            sha = self.pull(p)["merge_commit_sha"]
            check(any(c["sha"] == sha for c in cmp["commits"]), f"#{p.number}'s merge_commit_sha {sha} is not on master")
        self.note(f"master +{len(subjects)}: {subjects}")

    def assert_master_unchanged(self) -> None:
        check(master_sha() == self.start_sha, f"master moved from {self.start_sha[:10]} to {master_sha()[:10]}")

    def assert_tree_tested(self) -> None:
        """Master's tree is the tree of the last green queue build since the scenario began."""
        runs = api(f"repos/{REPO}/actions/runs?event=push&per_page=50&created=>={self.start_time}")["workflow_runs"]
        green = [r for r in runs if r["head_branch"].startswith("gitea-mq/") and r["conclusion"] == "success"]
        check(bool(green), "no green queue build (push to gitea-mq/**) since the scenario began")
        tested = api(f"repos/{REPO}/git/commits/{green[0]['head_sha']}")["tree"]["sha"]
        landed = api(f"repos/{REPO}/git/commits/{master_sha()}")["tree"]["sha"]
        check(tested == landed, f"master tree {landed[:10]} != tested tree {tested[:10]} ({green[0]['head_branch']})")
        self.note(f"master tree == tested tree of {green[0]['head_branch']} @ {green[0]['head_sha'][:10]}")

    def batch_of(self, pr: PR) -> str:
        for body in self.bot_comments(pr):
            if body.startswith("✅") and "via batch #" in body:
                return body.split("via batch #", 1)[1].split(".")[0]
        return ""

    # --- lifecycle ----------------------------------------------------------

    def cleanup(self) -> None:
        for pr in self.prs:
            d = self.pull(pr)
            if LABEL in self.labels(pr):
                api(f"repos/{REPO}/issues/{pr.number}/labels/{LABEL}", "DELETE", check=False)
            if d["state"] == "open":
                api(f"repos/{REPO}/pulls/{pr.number}", "PATCH", {"state": "closed"})
        for pr in self.prs:
            api(f"repos/{REPO}/git/refs/heads/{pr.branch}", "DELETE", check=False)


def stack(s: Scenario, n: int) -> list[PR]:
    prs, base = [], TRUNK
    for i in range(1, n + 1):
        pr = s.make_pr(f"s{i}", {f"stack/{RUN_ID}-{s.name}-{i}.txt": f"{i}\n"}, base=base)
        prs.append(pr)
        base = pr.branch
    run("gh", "stack", "link", *[f"https://github.com/{REPO}/pull/{p.number}" for p in prs], cwd=CLONE)
    s.note("linked stack " + " <- ".join(f"#{p.number}" for p in prs))
    return prs


def f(s: Scenario, key: str) -> dict[str, str]:
    return {f"files/{RUN_ID}-{s.name}-{key}.txt": f"{key}\n"}


# --- scenarios ------------------------------------------------------------


def a_single(s: Scenario) -> None:
    pr = s.make_pr("a", f(s, "a"))
    s.label(pr)
    s.wait_merged(pr)
    s.assert_landed(pr)
    s.assert_tree_tested()


def b_batch_of_two(s: Scenario) -> None:
    p1, p2 = s.make_pr("a", f(s, "a")), s.make_pr("b", f(s, "b"))
    s.label(p1, p2)
    s.wait_merged(p1, p2)
    s.assert_landed(p1, p2)
    b1, b2 = s.batch_of(p1), s.batch_of(p2)
    check(b1 != "" and b1 == b2, f"landed from batches {b1!r} and {b2!r}, want one")
    s.note(f"both via batch #{b1}")
    s.assert_tree_tested()


def c_stack_of_three(s: Scenario) -> None:
    prs = stack(s, 3)
    s.label(prs[-1])
    s.wait_merged(*prs)
    for p in prs:
        check(s.pull(p)["merged"], f"stack member #{p.number} shows as not merged")
    s.assert_landed(*prs)
    s.assert_tree_tested()


def d_conflict(s: Scenario) -> None:
    path = f"conflict/{RUN_ID}.txt"
    seed = s.make_pr("seed", {path: "base\n"})
    run("gh", "pr", "merge", str(seed.number), "-R", REPO, "--squash", "--admin")
    s.note(f"#{seed.number} merged directly (admin) to create {path}")
    git("fetch", "-q", "origin")
    mine = s.make_pr("mine", {path: "mine\n"})
    theirs = s.make_pr("theirs", {path: "theirs\n"})
    run("gh", "pr", "merge", str(theirs.number), "-R", REPO, "--squash", "--admin")
    s.note(f"#{theirs.number} merged directly (admin); #{mine.number} now conflicts")
    s.start_sha = master_sha()
    s.label(mine)
    s.wait_hold(mine, "conflicts with master")
    s.assert_master_unchanged()


def e_failing_check(s: Scenario) -> None:
    pr = s.make_pr("a", {**f(s, "a"), "FAIL_IN_QUEUE": "x\n", "SLOW": "x\n"})
    s.label(pr)
    body = s.wait_ejected(pr)
    check("[lint](" in body, f"eject comment does not name the failed job lint: {body[:400]}")
    ejected_at = [c for c in api(f"repos/{REPO}/issues/{pr.number}/comments") if c["user"]["login"] == BOT][-1]["created_at"]
    runs = api(f"repos/{REPO}/actions/runs?event=push&per_page=20&created=>={s.start_time}")["workflow_runs"]
    queue = [r for r in runs if r["head_branch"].startswith("gitea-mq/")]
    check(bool(queue), "no queue build ran")
    slow = next(j for j in api(f"repos/{REPO}/actions/runs/{queue[0]['id']}/jobs")["jobs"] if j["name"] == "slow")
    done = slow["completed_at"] or "still running"
    s.note(f"ejected at {ejected_at}; slow lane finished at {done}")
    check(slow["completed_at"] is None or ejected_at < slow["completed_at"], "the queue waited for the slow lane instead of failing fast")
    s.assert_master_unchanged()


def f_push_mid_batch(s: Scenario) -> None:
    pr = s.make_pr("a", f(s, "a"))
    s.label(pr)
    s.wait("a queue build to start", lambda: [r for r in api(f"repos/{REPO}/actions/runs?event=push&created=>={s.start_time}")["workflow_runs"] if r["head_branch"].startswith("gitea-mq/")])
    path, content = f"files/{RUN_ID}-{s.name}-late.txt", "late\n"
    sha = s.push_more(pr, {path: content}, "fix: late commit")
    s.note(f"pushed {sha[:10]} to #{pr.number} mid-batch")
    time.sleep(3 * POLL)
    check(LABEL in s.labels(pr), f"#{pr.number} lost its label after the push")
    s.wait_merged(pr)
    s.assert_landed(pr)
    got = api(f"repos/{REPO}/contents/{path}?ref={TRUNK}", check=False)
    check(bool(got), f"the commit pushed mid-batch ({path}) is not on master")
    s.assert_tree_tested()


def g_workflow_change(s: Scenario) -> None:
    noop = "name: noop\non: workflow_dispatch\njobs:\n  noop:\n    runs-on: ubuntu-24.04\n    steps:\n      - run: echo noop " + RUN_ID + "\n"
    pr = s.make_pr("a", {".github/workflows/noop.yml": noop})
    s.label(pr)
    s.wait_merged(pr)
    s.assert_landed(pr)
    s.assert_tree_tested()


def h_unresolved_thread(s: Scenario) -> None:
    pr = s.make_pr("a", f(s, "a"))
    d = s.pull(pr)
    api(f"repos/{REPO}/pulls/{pr.number}/comments", "POST", {
        "body": "unresolved sandbox thread", "commit_id": d["head"]["sha"],
        "path": next(iter(f(s, "a"))), "line": 1, "side": "RIGHT",
    })
    s.note(f"opened a review thread on #{pr.number}")
    s.label(pr)

    def reason():
        st = s.mq_status(pr)
        if "unresolved" in st.lower():
            return f"status {st}"
        ejected = [c for c in s.bot_comments(pr) if c.startswith(("❌", "⚠️"))]
        if ejected:
            return f"comment {ejected[-1]}"
        return ""

    got = s.wait(f"a block reason on #{pr.number}", reason)
    s.note(f"#{pr.number}: {got.splitlines()[0][:200]}")
    check("unresolved review thread" in got.lower(), f"the reason does not name the unresolved thread: {got[:400]}")
    s.assert_master_unchanged()


def i_stack_and_followers(s: Scenario) -> None:
    prs = stack(s, 2)
    s.label(prs[-1])
    time.sleep(2 * POLL)
    p1, p2 = s.make_pr("p1", f(s, "p1")), s.make_pr("p2", f(s, "p2"))
    s.label(p1, p2)
    s.wait_merged(p1, p2)
    b1, b2 = s.batch_of(p1), s.batch_of(p2)
    check(b1 != "" and b1 == b2, f"followers landed from batches {b1!r} and {b2!r}, want one")
    stack_state = [s.pull(p)["merged"] for p in prs]
    s.note(f"followers via batch #{b1}; stack merged: {stack_state}")


SCENARIOS = {
    "a": a_single,
    "b": b_batch_of_two,
    "c": c_stack_of_three,
    "d": d_conflict,
    "e": e_failing_check,
    "f": f_push_mid_batch,
    "g": g_workflow_change,
    "h": h_unresolved_thread,
    "i": i_stack_and_followers,
}


def prepare_clone() -> None:
    if not (CLONE / ".git").exists():
        shutil.rmtree(CLONE, ignore_errors=True)
        CLONE.parent.mkdir(parents=True, exist_ok=True)
        run("gh", "repo", "clone", REPO, str(CLONE), "--", "-q")
    git("fetch", "-q", "--prune", "origin")


def wait_idle() -> None:
    """No labelled PR is left from an earlier run before a scenario starts."""
    for pr in json.loads(run("gh", "pr", "list", "-R", REPO, "--label", LABEL, "--json", "number")):
        api(f"repos/{REPO}/issues/{pr['number']}/labels/{LABEL}", "DELETE", check=False)


def main(names: list[str]) -> int:
    prepare_clone()
    results = []
    for key in names or list(SCENARIOS):
        fn = SCENARIOS[key]
        s = Scenario(f"{key}-{fn.__name__.split('_', 1)[1].replace('_', '-')}")
        print(f"== {s.name}", flush=True)
        wait_idle()
        git("fetch", "-q", "--prune", "origin")
        s.start_sha = master_sha()
        s.start_time = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - 5))
        t0 = time.time()
        try:
            fn(s)
            verdict = "PASS"
        except Failed as e:
            verdict = f"FAIL: {e}"
        except Exception:
            verdict = "ERROR: " + traceback.format_exc(limit=3)
        finally:
            try:
                s.cleanup()
            except Exception as e:
                print(f"    cleanup failed: {e}", flush=True)
        line = f"{s.name}: {verdict} ({time.time() - t0:.0f}s)"
        print(line, flush=True)
        results.append(line)
    print("\n== summary")
    print("\n".join(results))
    return 0 if all(": PASS" in r for r in results) else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
