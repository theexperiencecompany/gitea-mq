"""Shared helpers for the sandbox scripts: gh calls, paths, the sandbox App."""

import json
import os
import pathlib
import subprocess
import sys

ORG = "theexperiencecompany"
REPO = f"{ORG}/gaia-mq-sandbox"
GAIA = f"{ORG}/gaia"
TRUNK = "master"
LABEL = "merge-queue"
# The production queue's App. The sandbox must never run with it: an instance
# manages every repo its App is installed on and repoints the App's webhook.
PROD_APP_ID = 6304469

HERE = pathlib.Path(__file__).resolve().parent
CONFIG = pathlib.Path.home() / ".config" / "gaia-mq-sandbox"
APP_JSON = CONFIG / "app.json"
WORK = pathlib.Path.home() / ".cache" / "gaia-mq-sandbox"

ENV = {k: v for k, v in os.environ.items() if k != "GH_TOKEN"}


def run(*args: str, cwd: pathlib.Path | None = None, check: bool = True, input_: str | None = None) -> str:
    p = subprocess.run(args, cwd=cwd, env=ENV, text=True, capture_output=True, input=input_)
    if check and p.returncode != 0:
        raise RuntimeError(f"{' '.join(args)} exited {p.returncode}:\n{p.stdout}{p.stderr}")
    return p.stdout


def api(path: str, method: str = "GET", body: object | None = None, check: bool = True) -> object:
    args = ["gh", "api", "-X", method, "-H", "Accept: application/vnd.github+json", path]
    if body is not None:
        args += ["--input", "-"]
    out = run(*args, check=check, input_=json.dumps(body) if body is not None else None)
    return json.loads(out) if out.strip() else None


def graphql(query: str, **variables: object) -> dict:
    return api("graphql", "POST", {"query": query, "variables": variables})["data"]


def sandbox_app() -> dict:
    if not APP_JSON.exists():
        sys.exit(f"no sandbox App: run sandbox/create-app.py first ({APP_JSON} missing)")
    app = json.loads(APP_JSON.read_text())
    if int(app["id"]) == PROD_APP_ID:
        sys.exit("refusing: the sandbox App is the production queue's App")
    return app
