"""Create or refresh gaia-mq-sandbox: repo, settings, label, gaia's live rulesets.

Idempotent. Rulesets are re-read from gaia every run, so the sandbox follows
gaia's; the production App's bypass is swapped for the sandbox App's.
"""

import pathlib
import shutil
import sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from sandboxlib import APP_JSON, GAIA, HERE, LABEL, PROD_APP_ID, REPO, TRUNK, WORK, api, run, sandbox_app  # noqa: E402

# Same merge settings as gaia.
SETTINGS = {
    "allow_squash_merge": True,
    "allow_merge_commit": False,
    "allow_rebase_merge": False,
    "allow_auto_merge": True,
    "delete_branch_on_merge": False,
    "squash_merge_commit_title": "PR_TITLE",
    "squash_merge_commit_message": "COMMIT_MESSAGES",
}


def ensure_repo() -> None:
    if run("gh", "repo", "view", REPO, check=False).strip():
        return
    run("gh", "repo", "create", REPO, "--public", "--description", "Real-GitHub test bed for GAIA's merge queue (gitea-mq)")


def ensure_content() -> None:
    if api(f"repos/{REPO}/branches", check=False):
        return
    seed = WORK / "seed"
    shutil.rmtree(seed, ignore_errors=True)
    shutil.copytree(HERE / "repo", seed)
    (seed / "README.md").write_text("Test bed for GAIA's merge queue. Managed by gitea-mq/sandbox; do not use.\n")
    run("git", "init", "-q", "-b", TRUNK, cwd=seed)
    run("git", "add", "-A", cwd=seed)
    run("git", "commit", "-qm", "chore: seed the sandbox", cwd=seed)
    run("git", "push", "-q", f"https://github.com/{REPO}.git", TRUNK, cwd=seed)


def sync_content() -> None:
    """Bring master's copy of sandbox/repo up to date, through an admin-merged PR once rulesets exist."""
    clone = WORK / "setup"
    shutil.rmtree(clone, ignore_errors=True)
    run("gh", "repo", "clone", REPO, str(clone), "--", "-q")
    shutil.copytree(HERE / "repo", clone, dirs_exist_ok=True)
    run("git", "add", "-A", cwd=clone)
    if not run("git", "status", "--porcelain", cwd=clone):
        return
    branch, title = "sbx/setup", "ci: sync the sandbox workflow"
    run("git", "checkout", "-qB", branch, cwd=clone)
    run("git", "commit", "-qm", title, cwd=clone)
    run("git", "push", "-qf", "origin", branch, cwd=clone)
    run("gh", "pr", "create", "--base", TRUNK, "--head", branch, "--title", title, "--body", "sandbox/setup.py", cwd=clone)
    run("gh", "pr", "merge", branch, "--squash", "--admin", "--delete-branch", cwd=clone)
    print("workflow synced to master")


def sync_rulesets(app_id: int) -> None:
    existing = {r["name"]: r["id"] for r in api(f"repos/{REPO}/rulesets")}
    for summary in api(f"repos/{GAIA}/rulesets"):
        rs = api(f"repos/{GAIA}/rulesets/{summary['id']}")
        for actor in rs["bypass_actors"]:
            if actor["actor_type"] == "Integration" and actor["actor_id"] == PROD_APP_ID:
                actor["actor_id"] = app_id
        body = {k: rs[k] for k in ("name", "target", "enforcement", "conditions", "rules", "bypass_actors")}
        if rs["name"] in existing:
            api(f"repos/{REPO}/rulesets/{existing[rs['name']]}", "PUT", body)
        else:
            api(f"repos/{REPO}/rulesets", "POST", body)
        print(f"ruleset {rs['name']}: synced from gaia")


if __name__ == "__main__":
    ensure_repo()
    api(f"repos/{REPO}", "PATCH", SETTINGS)
    ensure_content()
    sync_content()
    run("gh", "label", "create", LABEL, "-R", REPO, "--force", "--color", "0e8a16")
    if not APP_JSON.exists():
        sys.exit("repo ready, rulesets NOT synced: run sandbox/create-app.py, install the App, then rerun this")
    app = sandbox_app()
    sync_rulesets(int(app["id"]))
    print(f"https://github.com/{REPO} ready for App {app['slug']} ({app['id']})")
