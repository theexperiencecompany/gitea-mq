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
from collections.abc import Iterator
from dataclasses import dataclass, field

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from sandboxlib import HOST, LABEL, REPO, TRUNK, WORK, api, run, sandbox_app  # noqa: E402

POLL = 10
LAND_TIMEOUT = 45 * 60
HOLD_TIMEOUT = 5 * 60
CLONE = WORK / "clone"
CONTAINER = "gitea-mq-sandbox-gitea-mq-1"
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

    def make_pr(self, key: str, files: dict[str, str], base: str = TRUNK, title: str = "", at: str = "") -> PR:
        """Open a PR of one commit adding files, branched from at (default: the head of base)."""
        br = self.branch(key)
        git("checkout", "-q", "-B", br, at or f"origin/{base}")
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
        # On GitHub the queue reports through a check run, not a commit status.
        runs = api(f"repos/{REPO}/commits/{head}/check-runs?check_name=gitea-mq")["check_runs"]
        return f"{runs[0]['conclusion'] or runs[0]['status']}: {runs[0]['output']['summary']}" if runs else ""

    def wait(self, what: str, fn, timeout: int = LAND_TIMEOUT):
        deadline = time.time() + timeout
        while time.time() < deadline:
            got = fn()
            if got:
                return got
            time.sleep(POLL)
        raise Failed(f"timed out after {timeout}s waiting for {what}")

    def wait_green(self) -> None:
        """Every open PR of the scenario has its own required checks green, so labelling acts at once."""

        def green(pr: PR) -> bool:
            d = self.pull(pr)
            # GitHub starts no CI on a PR that conflicts with its base, and
            # computes mergeable only once asked, so read it on every poll.
            if d["state"] == "closed" or d["mergeable"] is False:
                return True
            runs = api(f"repos/{REPO}/commits/{d['head']['sha']}/check-runs?per_page=100")["check_runs"]
            ok = {r["name"] for r in runs if r["conclusion"] == "success"}
            return {"quality-gate", "Validate PR Title"} <= ok

        self.wait("the PRs' own checks", lambda: all(green(p) for p in self.prs))

    def wait_building(self) -> None:
        self.wait("a queue build to start", self.queue_runs)

    def wait_in_batch(self, *prs: PR) -> None:
        self.wait("all in one batch", lambda: all("esting" in (st := self.mq_status(p)) or "batch" in st for p in prs))

    def move_master(self, pr: PR) -> None:
        run("gh", "pr", "merge", str(pr.number), "-R", REPO, "--squash", "--admin")
        git("fetch", "-q", "origin")
        self.note(f"master moved: #{pr.number} admin-merged")

    def merge_master_into(self, pr: PR) -> None:
        git("checkout", "-q", pr.branch)
        git("merge", "-q", "--no-edit", "--no-ff", f"origin/{TRUNK}")
        git("push", "-q", "origin", pr.branch)
        self.note(f"git merge origin/{TRUNK} into #{pr.number}")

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
        """Master's tree is the tree of a green queue build of this scenario."""
        landed = api(f"repos/{REPO}/git/commits/{master_sha()}")["tree"]["sha"]
        green = [r for r in self.queue_runs() if r["conclusion"] == "success"]
        for run_ in green:
            if api(f"repos/{REPO}/git/commits/{run_['head_sha']}")["tree"]["sha"] == landed:
                self.note(f"master tree == tested tree of {run_['head_branch']} @ {run_['head_sha'][:10]}")
                return
        raise Failed(f"UNTESTED TREE: master tree {landed[:10]} is in none of the green queue builds {[r['head_sha'][:10] for r in green]}")

    def queue_runs(self) -> list[dict]:
        """CI runs of the queue's own branches since the scenario began, newest first."""
        runs = api(f"repos/{REPO}/actions/runs?event=push&per_page=50&created=>={self.start_time}")["workflow_runs"]
        return [r for r in runs if r["head_branch"].startswith("gitea-mq/")]

    def batch_of(self, pr: PR) -> str:
        """The batch that landed pr, from the queue's check run ('Merged via batch #N')."""
        _, _, batch = self.mq_status(pr).partition("via batch #")
        return batch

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


def slow(s: Scenario, secs: int) -> dict[str, str]:
    """Files that make the queue build of this PR last at least secs."""
    return {f"slow/{RUN_ID}-{s.name}": f"{secs}\n"}


def link(s: Scenario, prs: list[PR]) -> None:
    run("gh", "stack", "link", *[f"https://github.com/{REPO}/pull/{p.number}" for p in prs], cwd=CLONE)
    s.note("linked stack " + " <- ".join(f"#{p.number}" for p in prs))


def stack(s: Scenario, n: int, extra: dict[int, dict[str, str]] | None = None) -> list[PR]:
    """n stacked PRs, bottom first; extra adds files to member i (1 = bottom)."""
    prs: list[PR] = []
    for i in range(1, n + 1):
        base = prs[-1].branch if prs else TRUNK
        prs.append(s.make_pr(f"s{i}", {**f(s, f"s{i}"), **(extra or {}).get(i, {})}, base=base))
    link(s, prs)
    return prs


def f(s: Scenario, key: str) -> dict[str, str]:
    return {f"files/{RUN_ID}-{s.name}-{key}.txt": f"{key}\n"}


# --- scenarios ------------------------------------------------------------
# Each opens its PRs, yields, then labels and asserts. All PRs are opened first,
# so their own CI runs together; the queue still sees one scenario at a time.


def a_single(s: Scenario) -> Iterator[None]:
    pr = s.make_pr("a", f(s, "a"))
    yield
    s.label(pr)
    s.wait_merged(pr)
    s.assert_landed(pr)
    s.assert_tree_tested()


def b_batch_of_two(s: Scenario) -> Iterator[None]:
    p1, p2 = s.make_pr("a", f(s, "a")), s.make_pr("b", f(s, "b"))
    yield
    s.label(p1, p2)
    s.wait_merged(p1, p2)
    s.assert_landed(p1, p2)
    b1, b2 = s.batch_of(p1), s.batch_of(p2)
    check(b1 != "" and b1 == b2, f"landed from batches {b1!r} and {b2!r}, want one")
    s.note(f"both via batch #{b1}")
    s.assert_tree_tested()


def c_stack_of_three(s: Scenario) -> Iterator[None]:
    prs = stack(s, 3)
    yield
    s.label(prs[-1])
    s.wait_merged(*prs)
    for p in prs:
        check(s.pull(p)["merged"], f"stack member #{p.number} shows as not merged")
    s.assert_landed(*prs)
    s.assert_tree_tested()


def d_conflict(s: Scenario) -> Iterator[None]:
    """One PR opened in conflict (GitHub starts no CI on it), one green before master conflicted."""
    path = f"conflict/{RUN_ID}.txt"
    s.move_master(s.make_pr("seed", {path: "base\n"}))
    old = git("rev-parse", f"origin/{TRUNK}")
    green = s.make_pr("green", {path: "green\n"})
    s.wait_green()
    s.move_master(s.make_pr("theirs", {path: "theirs\n"}))
    born = s.make_pr("born-conflicting", {path: "born\n"}, at=old)
    yield
    s.label(born)
    s.wait_hold(born, f"#{born.number} conflicts with master")
    s.label(green)
    body = s.wait_ejected(green)
    # cd798f5 and 27424ec word it the first way, f59278f the second.
    named = "Merge conflict with target branch" in body or f"#{green.number}: has merge conflicts" in body
    check(named, f"the reason does not name the conflict: {body[:400]}")
    s.assert_master_unchanged()


def e_failing_check(s: Scenario) -> Iterator[None]:
    pr = s.make_pr("a", {**f(s, "a"), "FAIL_IN_QUEUE": "x\n", **slow(s, 60)})
    yield
    s.label(pr)
    body = s.wait_ejected(pr)
    check("[lint](" in body, f"eject comment does not name the failed job lint: {body[:400]}")
    ejected_at = [c for c in api(f"repos/{REPO}/issues/{pr.number}/comments") if c["user"]["login"] == BOT][-1]["created_at"]
    queue = s.queue_runs()
    check(bool(queue), "no queue build ran")
    lane = next(j for j in api(f"repos/{REPO}/actions/runs/{queue[0]['id']}/jobs")["jobs"] if j["name"] == "slow")
    done = lane["completed_at"] or "still running"
    s.note(f"ejected at {ejected_at}; slow lane finished at {done}")
    check(lane["conclusion"] != "success" or ejected_at < lane["completed_at"], "the queue waited for the slow lane instead of failing fast")
    s.assert_master_unchanged()


def f_push_mid_batch(s: Scenario) -> Iterator[None]:
    pr = s.make_pr("a", {**f(s, "a"), **slow(s, 60)})
    yield
    s.label(pr)
    s.wait_building()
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


def g_workflow_change(s: Scenario) -> Iterator[None]:
    noop = "name: noop\non: workflow_dispatch\njobs:\n  noop:\n    runs-on: ubuntu-24.04\n    steps:\n      - run: echo noop " + RUN_ID + "\n"
    pr = s.make_pr("a", {".github/workflows/noop.yml": noop})
    yield
    s.label(pr)
    s.wait_merged(pr)
    s.assert_landed(pr)
    s.assert_tree_tested()


def open_thread(s: Scenario, pr: PR) -> None:
    path = run("gh", "pr", "diff", str(pr.number), "-R", REPO, "--name-only").splitlines()[0]
    api(f"repos/{REPO}/pulls/{pr.number}/comments", "POST", {
        "body": "unresolved sandbox thread", "commit_id": s.pull(pr)["head"]["sha"], "path": path, "line": 1, "side": "RIGHT",
    })
    s.note(f"opened a review thread on #{pr.number}")


def assert_thread_blocks(s: Scenario, prs: list[PR]) -> None:
    """The queue names the unresolved thread on the last PR, and nothing lands."""

    def reason() -> str:
        landed = [p.number for p in prs if s.pull(p)["merged"]]
        check(not landed, f"{landed} landed with an unresolved review thread")
        st = s.mq_status(prs[-1])
        ejected = [c for c in s.bot_comments(prs[-1]) if c.startswith(("❌", "⚠️"))]
        return ejected[-1] if ejected else st if "unresolved" in st else ""

    got = s.wait(f"a block reason on #{prs[-1].number}", reason)
    s.note(f"#{prs[-1].number}: {got[:300]!r}")
    check("unresolved review thread" in got, f"the reason does not name the unresolved thread: {got[:400]}")
    s.assert_master_unchanged()


def h_unresolved_thread(s: Scenario) -> Iterator[None]:
    pr = s.make_pr("a", f(s, "a"))
    open_thread(s, pr)
    yield
    s.label(pr)
    assert_thread_blocks(s, [pr])


def i_stack_and_followers(s: Scenario) -> Iterator[None]:
    prs = stack(s, 2, {1: slow(s, 60)})
    p1, p2 = s.make_pr("p1", f(s, "p1")), s.make_pr("p2", f(s, "p2"))
    yield
    s.label(prs[-1])
    s.wait_building()
    s.label(p1, p2)
    s.wait_merged(p1, p2)
    b1, b2 = s.batch_of(p1), s.batch_of(p2)
    check(b1 != "" and b1 == b2, f"followers landed from batches {b1!r} and {b2!r}, want one")
    s.note(f"followers via batch #{b1}")
    s.wait_merged(*prs)
    s.assert_landed(*prs, p1, p2)
    built = min(r["created_at"] for r in s.queue_runs() if r["head_branch"] == f"gitea-mq/batch/{b1}")
    stack_landed = s.pull(prs[-1])["merged_at"]
    s.note(f"follower build started {built}, stack landed {stack_landed}")
    check(built < stack_landed, "the followers' build waited for the stack to land")
    s.assert_tree_tested()


def j_stack_with_master_merges(s: Scenario) -> Iterator[None]:
    movers = [s.make_pr(f"mover{i}", f(s, f"mover{i}")) for i in (1, 2, 3)]
    prs: list[PR] = []
    for i in range(1, 7):
        prs.append(s.make_pr(f"s{i}", f(s, f"s{i}"), base=prs[-1].branch if prs else TRUNK))
        if i in (1, 3, 5):  # these members hold their own merge of a newer master
            s.move_master(movers.pop())
            s.merge_master_into(prs[-1])
    late = s.make_pr("late", f(s, "late"))
    s.move_master(late)  # and master has moved again since
    link(s, prs)
    yield
    s.label(prs[-1])
    s.wait_merged(*prs)
    s.assert_landed(*prs)
    s.assert_tree_tested()


def k_master_moves_mid_stack(s: Scenario) -> Iterator[None]:
    prs = stack(s, 2, {1: slow(s, 60)})
    mover = s.make_pr("mover", f(s, "mover"))
    yield
    s.label(prs[-1])
    s.wait_building()
    s.move_master(mover)
    check(not any(r["conclusion"] for r in s.queue_runs()), "the queue build finished before master moved: not a mid-batch move")
    s.wait_merged(*prs)
    s.assert_landed(mover, *prs)
    s.note(f"queue builds: {len(s.queue_runs())}")
    s.assert_tree_tested()


def l_stack_middle_fails(s: Scenario) -> Iterator[None]:
    prs = stack(s, 3, {2: {"FAIL_IN_QUEUE": "x\n"}})
    yield
    s.label(prs[-1])
    body = s.wait_ejected(prs[-1])
    check("[lint](" in body, f"eject comment does not name the failed job lint: {body[:400]}")
    for p in prs:
        check(not s.pull(p)["merged"], f"#{p.number} landed although the stack failed")
    s.assert_master_unchanged()


def m_lower_member_pushed(s: Scenario) -> Iterator[None]:
    """A push to the bottom member that the members above do not contain."""
    prs = stack(s, 3, {1: slow(s, 60)})
    yield
    top = prs[-1]
    s.label(top)
    s.wait_building()
    late = f"files/{RUN_ID}-{s.name}-late.txt"
    s.note(f"pushed {s.push_more(prs[0], {late: 'late'}, 'fix: late commit')[:10]} to #{prs[0].number} without a restack")

    def settled() -> str:
        if all(s.pull(p)["merged"] for p in prs):
            return "landed"
        if LABEL not in s.labels(top):
            return "ejected"
        st = s.mq_status(top)
        return f"held ({st})" if "Not queued" in st and "running" not in st else ""

    outcome = s.wait("the stack to land, be ejected or be held", settled)
    s.note(f"outcome: {outcome}; status {s.mq_status(top)!r}; last bot comment {(s.bot_comments(top) or ['none'])[-1][:300]!r}")
    time.sleep(6 * POLL)  # a landing already under way must have finished
    if master_sha() == s.start_sha:
        s.note("master unchanged")
        return
    s.assert_landed(*prs)
    s.assert_tree_tested()
    has_late = bool(run("gh", "api", f"repos/{REPO}/contents/{late}", check=False).startswith('{"name"'))
    s.note(f"late commit on master: {has_late}")


def n_one_culprit_of_three(s: Scenario) -> Iterator[None]:
    p1, bad, p3 = s.make_pr("a", f(s, "a")), s.make_pr("bad", {"FAIL_IN_QUEUE": "x\n"}), s.make_pr("c", f(s, "c"))
    yield
    s.label(p1, bad, p3)
    body = s.wait_ejected(bad)
    check("[lint](" in body, f"eject comment does not name the failed job lint: {body[:400]}")
    s.wait_merged(p1, p3)
    s.assert_landed(p1, p3)
    s.assert_tree_tested()


def alone_runs(s: Scenario) -> list[dict]:
    """The runs of one PR alone the queue started since the scenario began."""
    runs = api(f"repos/{REPO}/actions/runs?event=workflow_dispatch&per_page=50&created=>={s.start_time}")["workflow_runs"]
    return [r for r in runs if r["head_branch"].startswith("gitea-mq-alone/")]


def queue_together(s: Scenario, *prs: PR) -> PR:
    """Queue prs behind a batch that is past its join window, so they form one batch, whole from its first build; return that PR."""
    first = s.make_pr("first", {**f(s, "first"), **slow(s, 90)})
    s.wait_green()
    s.label(first)
    s.wait_building()
    time.sleep(70)
    s.label(*prs)
    s.wait_merged(first)
    s.wait_in_batch(*prs)
    return first


def assert_nothing_left_alone(s: Scenario) -> None:
    left = [r["ref"] for r in api(f"repos/{REPO}/git/matching-refs/heads/gitea-mq-alone/")]
    check(not left, f"branches of PRs alone left behind: {left}")


def t_culprit_tested_alone(s: Scenario) -> Iterator[None]:
    """Four PRs, one breaks CI: it is found in one round, not by bisecting."""
    good = [s.make_pr(k, f(s, k)) for k in "abc"]
    bad = s.make_pr("bad", {"FAIL_IN_QUEUE": "x\n"})
    yield
    first = queue_together(s, *good, bad)
    body = s.wait_ejected(bad)
    check("[lint](" in body and "FAIL_IN_QUEUE" in body, f"eject comment does not name what failed: {body[:400]}")
    s.wait_merged(*good)
    s.assert_landed(first, *good)
    s.assert_tree_tested()
    alone = alone_runs(s)
    check(len(alone) == 8, f"{len(alone)} runs of a PR alone, want two for each of four")
    for r in alone:
        jobs = {j["name"]: j["conclusion"] for j in api(f"repos/{REPO}/actions/runs/{r['id']}/jobs")["jobs"]}
        check(jobs["slow"] == "skipped" and jobs["lint"] != "skipped", f"run {r['id']} ran more than the failed check: {jobs}")
    batches = {s.batch_of(p) for p in good}
    check(len(batches) == 1, f"the others landed from batches {batches}, want one")
    branch = f"gitea-mq/batch/{batches.pop()}"
    built = [r for r in s.queue_runs() if r["head_branch"] == branch]
    s.note(f"batch builds: {len(built)}; runs alone: {len(alone)}")
    check(len(built) == 2, f"{len(built)} builds of {branch}, want the failed one and one without the culprit")
    assert_nothing_left_alone(s)


def w_place_of_the_ejected_stays_empty(s: Scenario) -> Iterator[None]:
    """A PR queued while the culprit is looked for waits: it does not take the culprit's place."""
    good = [s.make_pr(k, f(s, k)) for k in "ab"]
    bad = s.make_pr("bad", {"FAIL_IN_QUEUE": "x\n"})
    late = s.make_pr("late", f(s, "late"))
    yield
    queue_together(s, *good, bad)
    s.wait("the runs of each PR alone", lambda: bool(alone_runs(s)), 600)
    s.label(late)
    s.wait_ejected(bad)
    s.wait_merged(*good, late)
    s.assert_tree_tested()
    batches = {s.batch_of(p) for p in good}
    check(len(batches) == 1, f"the good PRs landed from batches {batches}, want one")
    check(s.batch_of(late) not in batches, f"the late PR landed from batch {s.batch_of(late)}, in the ejected PR's place")
    s.note(f"good from batch {batches}, late from {s.batch_of(late)}")


def x_bottom_of_a_stack_mid_batch(s: Scenario) -> Iterator[None]:
    """A queued PR gets a PR on top while CI runs (GAIA batch 274): the whole batch still lands, on one build."""
    ps = [s.make_pr(k, {**f(s, k), **(slow(s, 90) if k == "a" else {})}) for k in "abc"]
    yield
    s.label(*ps)
    s.wait_in_batch(*ps)
    s.wait_building()
    time.sleep(65)  # past the join window, so nothing rebuilds it
    before = len(s.queue_runs())
    top = s.make_pr("top", f(s, "top"), base=ps[1].branch)
    link(s, [ps[1], top])
    s.wait_merged(*ps)
    s.assert_landed(*ps)
    s.assert_tree_tested()
    check(len(s.queue_runs()) == before, f"{len(s.queue_runs()) - before} more builds after the stack was linked, want none")
    check(s.pull(top)["state"] == "open", "the PR on top landed untested")
    check(not s.bot_comments(ps[1]), f"comments on the stacked PR: {s.bot_comments(ps[1])}")


def y_put_on_an_untested_pr_mid_batch(s: Scenario) -> Iterator[None]:
    """A queued PR is put on top of one that was never queued: it leaves with a reason, the others land."""
    ps = [s.make_pr(k, {**f(s, k), **(slow(s, 90) if k == "a" else {})}) for k in "abc"]
    low = s.make_pr("low", f(s, "low"))
    yield
    s.label(*ps)
    s.wait_in_batch(*ps)
    s.wait_building()
    time.sleep(65)
    link(s, [low, ps[1]])
    body = s.wait_ejected(ps[1])
    check(f"on top of #{low.number}" in body, f"the comment does not say why: {body[:400]}")
    s.wait_merged(ps[0], ps[2])
    s.assert_landed(ps[0], ps[2])
    s.assert_tree_tested()
    check(s.pull(low)["state"] == "open", "the untested PR below landed")


def u_fail_only_together(s: Scenario) -> Iterator[None]:
    """Neither fails alone, so neither is blamed for it; bisecting lands one and ejects the other."""
    a, b = s.make_pr("a", {f"half/{RUN_ID}/a": "x\n"}), s.make_pr("b", {f"half/{RUN_ID}/b": "x\n"})
    yield
    first = queue_together(s, a, b)
    landed = s.wait("one of the two to land", lambda: next((p for p in (a, b) if s.pull(p)["merged"]), None))
    s.wait_ejected(b if landed is a else a)
    s.assert_landed(first, landed)
    s.assert_tree_tested()
    check(len(alone_runs(s)) == 4, f"{len(alone_runs(s))} runs of a PR alone, want one round of four")
    assert_nothing_left_alone(s)


def v_flaky_failure(s: Scenario) -> Iterator[None]:
    """The first build fails for no reason: nobody loses their place."""
    a, b = s.make_pr("a", {f"flaky/{RUN_ID}": "x\n"}), s.make_pr("b", f(s, "b"))
    yield
    first = queue_together(s, a, b)
    s.wait_merged(a, b)
    s.assert_landed(first, a, b)
    s.assert_tree_tested()
    check(len(alone_runs(s)) == 4, f"{len(alone_runs(s))} runs of a PR alone: the first build did not fail")
    told_off = [c for p in (a, b) for c in s.bot_comments(p) if c.startswith("❌")]
    check(not told_off, f"somebody was ejected for a flake: {told_off}")
    check(s.batch_of(a) == s.batch_of(b) != "", "they did not land together")
    assert_nothing_left_alone(s)


def o_parallel_batch_after_failure(s: Scenario) -> Iterator[None]:
    bad = s.make_pr("bad", {"LATE_FAIL_IN_QUEUE": "x\n", **slow(s, 150)})
    good = s.make_pr("good", f(s, "good"))
    yield
    s.label(bad)
    s.wait_building()
    time.sleep(70)  # past the 1 min join window, so good forms its own batch
    s.label(good)
    s.wait("a second batch building beside the first", lambda: len({r["head_branch"] for r in s.queue_runs()}) > 1)
    check(not s.bot_comments(bad), "the first batch had already failed when the second started")
    s.wait_ejected(bad)
    s.wait_merged(good)
    s.assert_landed(good)
    s.assert_tree_tested()


def p_restarts(s: Scenario) -> Iterator[None]:
    prs = [s.make_pr(k, {**f(s, k), **(slow(s, 45) if k == "a" else {})}) for k in "abcde"]
    yield
    s.label(*prs)
    s.wait_building()
    run("ssh", HOST, f"docker restart -t 5 {CONTAINER}")
    s.note("queue restarted mid-batch")
    deadline = time.time() + LAND_TIMEOUT
    while not (landed := [p.number for p in prs if s.pull(p)["merged"]]):
        check(time.time() < deadline, "nothing landed after the restart")
        time.sleep(0.5)
    run("ssh", HOST, f"docker kill {CONTAINER} && docker start {CONTAINER}")
    still = [p.number for p in prs if not s.pull(p)["merged"]]
    s.note(f"queue killed mid-landing after {landed}; open when it came back: {still}")
    check(bool(still), "every PR had landed before the kill: not a mid-landing restart")
    s.wait_merged(*prs)
    s.assert_landed(*prs)
    s.assert_tree_tested()


def q_label_removed_and_closed(s: Scenario) -> Iterator[None]:
    keep, unlabelled, closed = s.make_pr("keep", {**f(s, "keep"), **slow(s, 60)}), s.make_pr("unlabelled", f(s, "unlabelled")), s.make_pr("closed", f(s, "closed"))
    yield
    s.label(keep, unlabelled, closed)
    s.wait_building()
    s.wait_in_batch(keep, unlabelled, closed)
    api(f"repos/{REPO}/issues/{unlabelled.number}/labels/{LABEL}", "DELETE")
    api(f"repos/{REPO}/pulls/{closed.number}", "PATCH", {"state": "closed"})
    s.note(f"unlabelled #{unlabelled.number}, closed #{closed.number} mid-batch")
    s.wait_merged(keep)
    s.assert_landed(keep)
    s.assert_tree_tested()


def r_fixed_after_ejection(s: Scenario) -> Iterator[None]:
    pr = s.make_pr("a", {**f(s, "a"), "FAIL_IN_QUEUE": "x\n"})
    yield
    s.label(pr)
    s.wait_ejected(pr)
    git("checkout", "-q", pr.branch)
    git("rm", "-q", "FAIL_IN_QUEUE")
    s.push_more(pr, {}, "fix: drop the failure")
    s.label(pr)
    s.wait_merged(pr)
    s.assert_landed(pr)
    s.assert_tree_tested()


def hs_stack_unresolved_thread(s: Scenario) -> Iterator[None]:
    prs = stack(s, 2)
    open_thread(s, prs[0])
    yield
    s.label(prs[-1])
    assert_thread_blocks(s, prs)


def h2_thread_mid_batch(s: Scenario) -> Iterator[None]:
    mate, bad = s.make_pr("mate", {**f(s, "mate"), **slow(s, 60)}), s.make_pr("bad", f(s, "bad"))
    yield
    s.label(mate, bad)
    s.wait_building()
    s.wait_in_batch(mate, bad)
    open_thread(s, bad)
    body = s.wait_ejected(bad)
    check("unresolved review thread" in body, f"the reason does not name the unresolved thread: {body[:400]}")
    s.wait_merged(mate)
    s.assert_landed(mate)
    s.assert_tree_tested()


def h3_stack_thread_mid_batch(s: Scenario) -> Iterator[None]:
    prs = stack(s, 3, {1: slow(s, 60)})
    yield
    s.label(prs[-1])
    s.wait_building()
    open_thread(s, prs[0])
    assert_thread_blocks(s, prs)


def rerun_own_ci(s: Scenario, pr: PR) -> int:
    head = s.pull(pr)["head"]["sha"]
    run_id = api(f"repos/{REPO}/actions/runs?event=pull_request&head_sha={head}")["workflow_runs"][0]["id"]
    run("gh", "run", "rerun", str(run_id), "-R", REPO)
    s.note(f"re-ran CI {run_id} on #{pr.number}'s head mid-batch")
    return run_id


def s_check_rerun_mid_batch(s: Scenario) -> Iterator[None]:
    """The PR's own CI is re-run mid-batch and outlasts the batch: landing waits for it."""
    pr = s.make_pr("a", {**f(s, "a"), **slow(s, 60)})
    yield
    s.label(pr)
    s.wait_building()
    own = rerun_own_ci(s, pr)
    s.wait_merged(pr)
    again = api(f"repos/{REPO}/actions/runs/{own}")
    batch = s.queue_runs()[0]
    merged_at = s.pull(pr)["merged_at"]
    s.note(f"batch build done {batch['updated_at']}, re-run {again['status']}/{again['conclusion']} {again['updated_at']}, merged {merged_at}")
    check(again["status"] == "completed" and again["updated_at"] <= merged_at, "landed before the re-run required check finished")
    check(batch["updated_at"] < again["updated_at"], "the re-run finished before the batch did: landing had nothing to wait for")
    s.assert_landed(pr)
    s.assert_tree_tested()


def s2_check_rerun_goes_red(s: Scenario) -> Iterator[None]:
    """The PR's own CI is re-run and fails while the batch is still building."""
    pr = s.make_pr("a", {**f(s, "a"), **slow(s, 90), "FAIL_ON_RERUN": "x\n"})
    yield
    s.label(pr)
    s.wait_building()
    own = rerun_own_ci(s, pr)

    def finished() -> dict | None:
        r = api(f"repos/{REPO}/actions/runs/{own}")
        return r if r["run_attempt"] > 1 and r["status"] == "completed" else None

    red = s.wait("the re-run to finish", finished)
    check(red["conclusion"] == "failure", f"the re-run ended {red['conclusion']}, want failure")
    check(s.queue_runs()[0]["status"] != "completed", "the batch finished before the re-run went red")
    body = s.wait_ejected(pr)
    batch = s.queue_runs()[0]
    s.note(f"re-run red {red['updated_at']}; batch build {batch['status']}/{batch['conclusion']} {batch['updated_at']}")
    check("quality-gate" in body, f"eject comment does not name the red required check: {body[:400]}")
    s.note(repr(body[:300]))
    s.assert_master_unchanged()


SCENARIOS = {
    fn.__name__.split("_")[0]: fn
    for fn in (
        a_single, b_batch_of_two, c_stack_of_three, d_conflict, e_failing_check, f_push_mid_batch,
        g_workflow_change, h_unresolved_thread, i_stack_and_followers, j_stack_with_master_merges,
        k_master_moves_mid_stack, l_stack_middle_fails, m_lower_member_pushed, n_one_culprit_of_three,
        o_parallel_batch_after_failure, p_restarts, q_label_removed_and_closed, r_fixed_after_ejection,
        hs_stack_unresolved_thread, h2_thread_mid_batch, h3_stack_thread_mid_batch, s_check_rerun_mid_batch,
        s2_check_rerun_goes_red, t_culprit_tested_alone, w_place_of_the_ejected_stays_empty,
        x_bottom_of_a_stack_mid_batch, y_put_on_an_untested_pr_mid_batch, u_fail_only_together, v_flaky_failure,
    )
}


def prepare_clone() -> None:
    if not (CLONE / ".git").exists():
        shutil.rmtree(CLONE, ignore_errors=True)
        CLONE.parent.mkdir(parents=True, exist_ok=True)
        run("gh", "repo", "clone", REPO, str(CLONE), "--", "-q")
    git("fetch", "-q", "--prune", "origin")


def close_leftovers() -> None:
    """Close every open PR, so an aborted earlier run leaves nothing in the queue."""
    for pr in json.loads(run("gh", "pr", "list", "-R", REPO, "-L", "200", "--json", "number,headRefName")):
        run("gh", "pr", "close", str(pr["number"]), "-R", REPO, "--delete-branch")


def main(names: list[str]) -> int:
    prepare_clone()
    close_leftovers()
    runs: list[tuple[Scenario, Iterator[None]]] = []
    results = []
    try:
        for key in names or list(SCENARIOS):
            fn = SCENARIOS[key]
            s = Scenario(f"{key}-{fn.__name__.split('_', 1)[1].replace('_', '-')}")
            print(f"== {s.name}: opening PRs", flush=True)
            git("fetch", "-q", "--prune", "origin")
            steps = fn(s)
            runs.append((s, steps))
            next(steps)
        for s, steps in runs:
            print(f"== {s.name}", flush=True)
            t0 = time.time()
            try:
                s.wait_green()
                s.start_sha = master_sha()
                s.start_time = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
                next(steps, None)
                verdict = "PASS"
            except Failed as e:
                verdict = f"FAIL: {e}"
            except Exception:
                verdict = "ERROR: " + traceback.format_exc()
            s.cleanup()
            line = f"{s.name}: {verdict} ({time.time() - t0:.0f}s) PRs " + " ".join(f"#{p.number}" for p in s.prs)
            print(line, flush=True)
            results.append(line)
    finally:
        for s, _ in runs[len(results):]:
            s.cleanup()
    print("\n== summary")
    print("\n".join(results))
    return 0 if all(": PASS" in r for r in results) else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
