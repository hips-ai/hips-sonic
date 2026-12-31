"""The job server's routes, answered in the test process."""

import json
import queue
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit

KEY = "test-key"
HOLD_S = 5


class JobServer:
    def __init__(self) -> None:
        self.jobs: queue.Queue = queue.Queue()
        self.stops: queue.Queue = queue.Queue()
        self.results: dict[str, list[dict]] = {}
        self.progress: dict[str, list] = {}
        self.parts: dict[str, list] = {}
        self.pings: list[list[str]] = []
        self.takes: list[dict] = []
        self.requests: list[tuple[str, str, dict]] = []
        # Faults: connections closed with no answer, or a status to answer.
        self.drop_results = 0
        self.drop_parts = 0
        self.result_status = 200
        self.changed = threading.Condition()
        server = self

        class Requests(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *_):
                pass

            def answer(self, status, body=None):
                data = b"" if body is None else json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(data)))
                self.send_header("Connection", "close")
                self.end_headers()
                self.wfile.write(data)

            def handle_one_request(self):
                try:
                    super().handle_one_request()
                except (BrokenPipeError, ConnectionResetError):
                    self.close_connection = True

            def seen(self):
                url = urlsplit(self.path)
                query = {k: v[0] for k, v in parse_qs(url.query).items()}
                server.requests.append((self.command, url.path, dict(self.headers)))
                parts = url.path.strip("/").split("/")
                return parts[2], parts[4] if len(parts) > 4 else None, query

            def do_GET(self):
                route, _, query = self.seen()
                if self.headers["Authorization"] != KEY:
                    self.answer(401)
                elif route == "ping":
                    ids = query.get("job_id", "")
                    server.note(lambda: server.pings.append(ids.split(",")))
                    self.answer(200)
                elif route in ("job-take", "job-stop"):
                    source = server.jobs if route == "job-take" else server.stops
                    if route == "job-take":
                        server.note(lambda: server.takes.append(query))
                    try:
                        item = source.get(timeout=HOLD_S)
                    except queue.Empty:
                        self.answer(204)
                        return
                    if route == "job-stop":
                        item = {"jobsToStop": [item]}
                    self.answer(200, item)
                else:
                    self.answer(404)

            def do_POST(self):
                route, job_id, query = self.seen()
                body = self.rfile.read(int(self.headers["Content-Length"]))
                body = json.loads(body)
                if route == "job-stream":
                    server.note(
                        lambda: server.parts.setdefault(job_id, []).append(
                            body["output"]
                        )
                    )
                    if server.drop_parts > 0:
                        server.drop_parts -= 1
                        self.close_connection = True
                        return
                elif body.get("status") == "IN_PROGRESS":
                    server.note(
                        lambda: server.progress.setdefault(job_id, []).append(
                            body["output"]
                        )
                    )
                else:
                    if server.drop_results > 0:
                        server.drop_results -= 1
                        self.close_connection = True
                        return
                    body["query"] = query
                    server.note(
                        lambda: server.results.setdefault(job_id, []).append(body)
                    )
                    self.answer(server.result_status)
                    return
                self.answer(200)

        self.http = ThreadingHTTPServer(("127.0.0.1", 0), Requests)
        self.http.daemon_threads = True
        threading.Thread(target=self.http.serve_forever, daemon=True).start()

    def note(self, change) -> None:
        with self.changed:
            change()
            self.changed.notify_all()

    def wait(self, ready, timeout: float = 10) -> None:
        with self.changed:
            assert self.changed.wait_for(ready, timeout), "the worker did not do it"

    def offer(self, value=None, job_id: str = "job-1") -> None:
        self.jobs.put({"id": job_id, "input": value if value is not None else {}})

    def result(self, job_id: str = "job-1") -> dict:
        self.wait(lambda: job_id in self.results)
        body = dict(self.results[job_id][0])
        del body["query"]
        return body

    def env(self) -> dict[str, str]:
        base = f"http://127.0.0.1:{self.http.server_port}/v2/dep"
        return {
            "HIPS_WEBHOOK_GET_JOB": f"{base}/job-take/w1?gpu=TEST",
            "HIPS_WEBHOOK_PING": f"{base}/ping/w1?gpu=TEST",
            "HIPS_WEBHOOK_POST_OUTPUT": f"{base}/job-done/w1/$ID?gpu=TEST",
            "HIPS_WEBHOOK_POST_STREAM": f"{base}/job-stream/w1/$ID?gpu=TEST",
            "HIPS_AI_API_KEY": KEY,
            "HIPS_PING_INTERVAL": "1000",
        }

    def close(self) -> None:
        self.http.shutdown()
        self.http.server_close()
