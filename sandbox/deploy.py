"""(Re)start the sandbox queue on gaia-home-server with IMAGE, from an empty database.

Queue behaviour settings are read live from production, so every run tests
production's configuration; only instance settings (App, repo, database,
polling) are the sandbox's own. Secret values are never printed.
"""

import os
import pathlib
import secrets
import subprocess
import sys
import time

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from sandboxlib import HERE, HOST, REPO, sandbox_app  # noqa: E402

REMOTE_DIR = "gitea-mq-sandbox"
PROD = ("rex-oracle", "/opt/gitea-mq/.env")
# Behaviour settings copied from production. Anything else production sets is
# instance-specific or secret and stays there.
FROM_PROD = {
    "GITEA_MQ_BLAME_WORKFLOW", "GITEA_MQ_BATCH_MAX", "GITEA_MQ_BATCH_JOIN_WINDOW", "GITEA_MQ_BATCH_LAND", "GITEA_MQ_BATCH_LINEAR",
    "GITEA_MQ_BATCH_PARALLEL", "GITEA_MQ_BISECT_MAX_STEPS", "GITEA_MQ_CHECK_TIMEOUT", "GITEA_MQ_EJECT_HINT",
    "GITEA_MQ_FAIL_FAST", "GITEA_MQ_FAIL_FAST_IGNORE", "GITEA_MQ_LABEL_PREFIX", "GITEA_MQ_MERGE_LABEL",
    "GITEA_MQ_PRIORITY_LABEL", "GITEA_MQ_REQUEUE_ON_PUSH", "GITEA_MQ_REQUIRED_CHECKS",
    "GITEA_MQ_SKIP_QUEUE_IF_UP_TO_DATE",
}
PROD_ONLY = {
    "POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB", "GITEA_MQ_DATABASE_URL", "GITEA_MQ_EXTERNAL_URL",
    "GITEA_MQ_GITHUB_APP_ID", "GITEA_MQ_GITHUB_PRIVATE_KEY_FILE", "GITEA_MQ_GITHUB_REPOS",
    "GITEA_MQ_GITHUB_WEBHOOK_SECRET",
}


def ssh(host: str, cmd: str, input_: str | None = None) -> str:
    p = subprocess.run(["ssh", host, cmd], input=input_, text=True, capture_output=True)
    if p.returncode != 0:
        sys.exit(f"ssh {host} {cmd!r} failed ({p.returncode}): {p.stderr.strip()}")
    return p.stdout


def prod_settings() -> list[str]:
    lines = []
    for line in ssh(PROD[0], f"sudo cat {PROD[1]}").splitlines():
        key = line.split("=", 1)[0].strip()
        if key in FROM_PROD:
            lines.append(line)
        elif key and not key.startswith("#") and key not in PROD_ONLY:
            sys.exit(f"production sets {key}, which deploy.py neither copies nor knows is instance-only: classify it")
    # A setting on trial before production has it: SANDBOX_SET="KEY=value ...".
    for line in os.environ.get("SANDBOX_SET", "").split():
        key = line.split("=", 1)[0]
        if key not in FROM_PROD:
            sys.exit(f"SANDBOX_SET: {key} is not a behaviour setting")
        lines = [ln for ln in lines if ln.split("=", 1)[0] != key] + [line]
    print("from production, then SANDBOX_SET: " + ", ".join(sorted(ln.split("=", 1)[0] for ln in lines)))
    return lines


def main(image: str) -> None:
    app = sandbox_app()
    db_pw = secrets.token_hex(16)
    env = [
        "POSTGRES_USER=mq", f"POSTGRES_PASSWORD={db_pw}", "POSTGRES_DB=mq",
        f"GITEA_MQ_DATABASE_URL=postgres://mq:{db_pw}@db:5432/mq?sslmode=disable",
        f"GITEA_MQ_GITHUB_APP_ID={app['id']}",
        "GITEA_MQ_GITHUB_PRIVATE_KEY_FILE=/run/secrets/github-app.pem",
        f"GITEA_MQ_GITHUB_WEBHOOK_SECRET={secrets.token_hex(16)}",
        f"GITEA_MQ_GITHUB_REPOS={REPO}",
        f"GITEA_MQ_EXTERNAL_URL=http://{HOST}:18397",
        # No webhooks reach the sandbox: polling drives it.
        "GITEA_MQ_POLL_INTERVAL=15s", "GITEA_MQ_IDLE_POLL_INTERVAL=15s",
        *prod_settings(),
    ]
    ssh(HOST, f"mkdir -p -m 700 ~/{REMOTE_DIR}")
    ssh(HOST, f"umask 077 && cat > ~/{REMOTE_DIR}/.env", "\n".join(env) + "\n")
    ssh(HOST, f"umask 077 && cat > ~/{REMOTE_DIR}/github-app.pem", app["pem"])
    ssh(HOST, f"cat > ~/{REMOTE_DIR}/docker-compose.yml", (HERE / "compose.yml").read_text())
    compose = f"cd ~/{REMOTE_DIR} && IMAGE={image} docker compose"
    ssh(HOST, f"{compose} down -v --remove-orphans && {compose} pull -q gitea-mq && {compose} up -d --wait")
    for _ in range(30):
        if subprocess.run(["ssh", HOST, "curl -fsS localhost:18397/healthz"], capture_output=True).returncode == 0:
            break
        time.sleep(2)
    else:
        sys.exit("sandbox queue never became healthy:\n" + ssh(HOST, f"{compose} logs --tail 40 gitea-mq"))
    print(ssh(HOST, f"{compose} logs gitea-mq 2>&1 | grep -m3 -E 'starting|discovery: reconciled|managed'"), end="")
    print(f"sandbox queue up: {image} (dashboard http://{HOST}:18397 over the tailnet)")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: deploy.py <image>")
    main(sys.argv[1])
