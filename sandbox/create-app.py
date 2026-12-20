"""Create the sandbox's own GitHub App through the manifest flow (one click).

Opens a local page that posts the manifest to GitHub; GitHub redirects back
here with a code, which is exchanged for the App's id and private key, saved
under ~/.config/gaia-mq-sandbox/. Then install the App on gaia-mq-sandbox only.
"""

import html
import http.server
import json
import pathlib
import secrets
import subprocess
import sys
import urllib.parse
import urllib.request

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
from sandboxlib import APP_JSON, CONFIG, ORG  # noqa: E402

PORT = 8765
STATE = secrets.token_urlsafe(16)
# Same permissions and events as gaia-merge-queue (read from GET /app on 2026-12-21).
MANIFEST = {
    "name": "gaia-merge-queue-sandbox",
    "url": f"https://github.com/{ORG}/gitea-mq",
    "hook_attributes": {"url": "https://example.invalid/webhook/github", "active": False},
    "redirect_url": f"http://localhost:{PORT}/callback",
    "public": False,
    "default_permissions": {
        "administration": "write",
        "checks": "write",
        "contents": "write",
        "metadata": "read",
        "pull_requests": "write",
        "statuses": "read",
        "workflows": "write",
    },
    "default_events": ["check_run", "pull_request", "status"],
}
FORM = f"""<!doctype html><form id=f method=post
action="https://github.com/organizations/{ORG}/settings/apps/new?state={STATE}">
<input type=hidden name=manifest value="{html.escape(json.dumps(MANIFEST))}">
<button>Create gaia-merge-queue-sandbox</button></form>
<script>document.getElementById('f').submit()</script>"""


class Handler(http.server.BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        url = urllib.parse.urlparse(self.path)
        if url.path == "/":
            self.reply(FORM)
            return
        q = urllib.parse.parse_qs(url.query)
        if url.path != "/callback" or q.get("state") != [STATE]:
            self.send_error(404)
            return
        req = urllib.request.Request(
            f"https://api.github.com/app-manifests/{q['code'][0]}/conversions",
            method="POST",
            headers={"Accept": "application/vnd.github+json"},
        )
        app = json.load(urllib.request.urlopen(req))
        CONFIG.mkdir(parents=True, exist_ok=True, mode=0o700)
        APP_JSON.write_text(json.dumps(app))
        APP_JSON.chmod(0o600)
        install = f"https://github.com/apps/{app['slug']}/installations/new"
        self.reply(f'Created. Now <a href="{install}">install it on {ORG}/gaia-mq-sandbox only</a>.')
        print(f"saved App {app['id']} to {APP_JSON}; install: {install}", flush=True)
        raise KeyboardInterrupt

    def reply(self, body: str) -> None:
        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.end_headers()
        self.wfile.write(body.encode())


if __name__ == "__main__":
    if APP_JSON.exists():
        sys.exit(f"{APP_JSON} exists: the sandbox App is already created")
    server = http.server.HTTPServer(("127.0.0.1", PORT), Handler)
    print(f"opening http://localhost:{PORT}/ ...", flush=True)
    subprocess.run(["open", f"http://localhost:{PORT}/"], check=False)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
