#!/usr/bin/env bash
# Gate before deploying a gitea-mq image: run it against real GitHub.
# usage: sandbox/run.sh <image> [scenario ...]    e.g. sandbox/run.sh ghcr.io/theexperiencecompany/gitea-mq:<sha> a c
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
[ $# -ge 1 ] || { sed -n 3p "$0"; exit 2; }
image="$1"; shift
python3 -I "$here/setup.py"
python3 -I "$here/deploy.py" "$image"
status=0
python3 -I "$here/scenarios.py" "$@" || status=$?
ssh gaia-home-server 'cd ~/gitea-mq-sandbox && docker compose logs --no-color gitea-mq' > "$HOME/.cache/gaia-mq-sandbox/last-run.log" 2>&1 || true
ssh gaia-home-server 'cd ~/gitea-mq-sandbox && IMAGE=unused docker compose stop -t 5' >/dev/null 2>&1 || true
echo "queue log: ~/.cache/gaia-mq-sandbox/last-run.log"
exit "$status"
