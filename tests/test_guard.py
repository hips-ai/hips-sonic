"""the watcher that releases a dev session's endpoints if the session dies."""

import io
import json
import os
import subprocess
import sys
import textwrap
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest

from hips_sonic.apps import guard
from hips_sonic.apps.utils.names import dev_endpoint_name

from .standin import KEY, worker_range
from .test_dev import QUEUE_PROJECT, _dev_once, _project

NONE = (0, 0)


class _Child:
    def __init__(self):
        self.stdin = io.BytesIO()


def test_dev_names_its_endpoints_to_the_watcher(hips, tmp_path, monkeypatch):
    child = _Child()
    monkeypatch.setattr(guard, "_spawn", lambda: child)
    path = _project(tmp_path, "guard_app", QUEUE_PROJECT, "guarded")

    _dev_once(path)

    lines = child.stdin.getvalue().decode().splitlines()
    assert lines == [dev_endpoint_name("guarded", "square"), "done"]


@pytest.mark.parametrize(
    "said, expected",
    [("{name}\n", NONE), ("{name}\ndone\n", (0, 3))],
)
def test_the_watcher_releases_unless_told_done(hips, monkeypatch, said, expected):
    monkeypatch.setattr(guard, "SETTLE_SECONDS", 0.0)
    _, endpoint, _ = hips._create({"name": "dev-a-b", "image": "img"})
    _, other, _ = hips._create({"name": "dev-other", "image": "img"})
    monkeypatch.setattr(sys, "stdin", io.StringIO(said.format(name="dev-a-b")))

    guard.main()

    assert worker_range(hips.endpoints[endpoint["id"]]) == expected
    assert worker_range(hips.endpoints[other["id"]]) == (0, 3)


@pytest.mark.skipif(os.name == "nt", reason="sends SIGKILL")
def test_a_killed_session_leaves_no_workers(tmp_path):
    released = threading.Event()
    patched = []

    class Api(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _answer(self, document):
            body = json.dumps(document).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _body(self):
            length = int(self.headers.get("Content-Length") or 0)
            return json.loads(self.rfile.read(length) or b"null")

        def do_GET(self):
            endpoint = {"id": "dep_1", "name": "dev-a-b", "type": "QUEUE"}
            if self.path.startswith("/v2/serverless/"):
                self._answer(endpoint)
            else:
                page = {"nextCursor": None, "hasNextPage": False}
                self._answer({"endpoints": [endpoint], "pagination": page})

        def do_POST(self):
            self._body()
            self._answer({"removed": 0, "status": "completed"})

        def do_PATCH(self):
            patched.append((self.path, self._body()))
            self._answer({"id": "dep_1"})
            released.set()

    server = ThreadingHTTPServer(("127.0.0.1", 0), Api)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{server.server_port}"
    session = textwrap.dedent(
        """
        import os, signal
        from hips_sonic.apps.guard import Guard

        Guard().watch("dev-a-b")
        os.kill(os.getpid(), signal.SIGKILL)
        """
    )
    env = {
        **os.environ,
        "HOME": str(tmp_path),
        "HIPS_API_KEY": KEY,
        "HIPS_API_BASE_URL": url,
        "HIPS_ENDPOINT_BASE_URL": f"{url}/v2",
        "HIPS_SONIC_NO_UPDATE_CHECK": "1",
        "PYTHONPATH": str(Path(guard.__file__).resolve().parents[2]),
        "NO_PROXY": "127.0.0.1",
    }
    try:
        killed = subprocess.run(
            [sys.executable, "-c", session], env=env, cwd=tmp_path, timeout=60
        )
        assert killed.returncode == -9
        assert released.wait(60), "the watcher never released the endpoint"
    finally:
        server.shutdown()
        server.server_close()

    ((path, body),) = patched
    assert path == "/v2/serverless/dep_1"
    assert body == {"workers": {"min": 0, "max": 0}}
