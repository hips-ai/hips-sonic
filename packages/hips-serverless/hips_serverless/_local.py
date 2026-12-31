"""Try a handler without HIPS: one job, or a small local server."""

import argparse
import collections
import json
import queue
import sys
import threading
import time
import traceback
import uuid
from collections.abc import Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import urlsplit

from . import _log
from ._run import (
    Cancel,
    Job,
    Loop,
    answer_bytes,
    encode,
    reporting,
    run_handler,
)
from ._worker import clamp

_BODY_MAX_BYTES = 20 * 1_048_576
_RUNSYNC_WAIT = 90.0
_LOOPBACK = {"127.0.0.1", "localhost", "::1"}


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(add_help=False, allow_abbrev=False)
    parser.add_argument("--test-input")
    parser.add_argument("--serve", action="store_true")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", default="8000")
    # Anything else belongs to the handler's own script.
    return parser.parse_known_args(argv)[0]


def test_input(handler: Callable[[Job], Any], text: str, aggregate: bool) -> int:
    """Run one job, print its answer and return the exit code."""
    try:
        body = json.loads(text)
    except ValueError:
        body = None
    if not isinstance(body, dict) or body.get("input") is None:
        print(
            '--test-input takes JSON with an "input": {"input": {...}}',
            file=sys.stderr,
        )
        return 2
    job: Job = {"id": f"local-{uuid.uuid4()}", "input": body["input"]}

    def emit(part: object) -> bytes:
        data = encode(part)
        print(f'{{"stream":{data.decode()}}}', flush=True)
        return data

    def show(value: object) -> None:
        _log.event("progress", job["id"])

    started = time.monotonic()
    with reporting(job["id"], show):
        outcome = run_handler(
            handler, job, cancel=Cancel(), loop=Loop(), emit=emit, aggregate=aggregate
        )
    if outcome.exception is not None:
        traceback.print_exception(outcome.exception)
    data, outcome = answer_bytes(outcome, fresh=False)
    failed = "error" in outcome.body
    _log.event(
        "job_done",
        job["id"],
        status="failed" if failed else "completed",
        run_ms=(time.monotonic() - started) * 1000,
    )
    answer = {"id": job["id"], "status": "FAILED" if failed else "COMPLETED"}
    answer.update(json.loads(data))
    print(json.dumps(answer, ensure_ascii=False), flush=True)
    return 1 if failed else 0


class _Record:
    def __init__(self, value: object) -> None:
        self.job: Job = {"id": str(uuid.uuid4()), "input": value}
        self.status = "IN_QUEUE"
        self.answer: dict[str, Any] = {}
        self.progress: object = None
        # Appended by the job's thread, taken by a request's.
        self.parts: collections.deque[Any] = collections.deque()
        self.submitted = time.monotonic()
        self.started: float | None = None
        self.ended: float | None = None
        self.done = threading.Event()

    def view(self) -> dict[str, Any]:
        view: dict[str, Any] = {}
        if self.started is not None:
            view["delayTime"] = round((self.started - self.submitted) * 1000)
        if "error" in self.answer:
            view["error"] = self.answer["error"]
        if self.started is not None and self.ended is not None:
            view["executionTime"] = round((self.ended - self.started) * 1000)
        view["id"] = self.job["id"]
        if "output" in self.answer:
            view["output"] = self.answer["output"]
        elif self.status == "IN_PROGRESS" and self.progress is not None:
            view["output"] = self.progress
        if self.status == "FAILED":
            view["retries"] = 0
        view["status"] = self.status
        return view


class _Jobs:
    """The local server's jobs, worked in this process."""

    def __init__(
        self, handler: Callable[[Job], Any], workers: int, aggregate: bool
    ) -> None:
        self.records: dict[str, _Record] = {}
        self._handler = handler
        self._aggregate = aggregate
        self._waiting: queue.Queue[_Record] = queue.Queue()
        self._loop = Loop()
        for _ in range(workers):
            threading.Thread(target=self._work, daemon=True).start()

    def submit(self, value: object) -> _Record:
        record = _Record(value)
        self.records[record.job["id"]] = record
        self._waiting.put(record)
        return record

    def _work(self) -> None:
        while True:
            record = self._waiting.get()
            job_id = record.job["id"]
            record.started = time.monotonic()
            record.status = "IN_PROGRESS"
            _log.event("job_taken", job_id)

            def emit(part: object, record: _Record = record) -> bytes:
                data = encode(part)
                record.parts.append(json.loads(data))
                return data

            def show(value: object, record: _Record = record) -> None:
                record.progress = json.loads(encode(value))

            with reporting(job_id, show):
                outcome = run_handler(
                    self._handler,
                    record.job,
                    cancel=Cancel(),
                    loop=self._loop,
                    emit=emit,
                    aggregate=self._aggregate,
                )
            data, outcome = answer_bytes(outcome, fresh=False)
            record.answer = json.loads(data)
            record.ended = time.monotonic()
            record.status = "FAILED" if "error" in record.answer else "COMPLETED"
            record.done.set()
            _log.event(
                "job_done",
                job_id,
                status=record.status.lower(),
                run_ms=(record.ended - record.started) * 1000,
            )


class _Requests(BaseHTTPRequestHandler):
    server: "LocalServer"
    protocol_version = "HTTP/1.1"

    def log_message(self, *_: object) -> None:
        pass

    def _send(self, status: int, body: object, kind: str = "json") -> None:
        data = json.dumps(body, ensure_ascii=False).encode()
        self.send_response(status)
        content = "application/json" if kind == "json" else "application/problem+json"
        self.send_header("Content-Type", content)
        self.send_header("Content-Length", str(len(data)))
        if self.close_connection:
            self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(data)

    def _refuse(self, status: int, title: str, detail: str) -> None:
        self.close_connection = True
        problem = {"title": title, "detail": detail, "status": status}
        self._send(status, problem, "problem")

    def _from_a_page(self) -> bool:
        """Refuse a web page's request: it could run the handler unasked."""
        if self.headers.get("Origin") is not None:
            return True
        if self.server.bound_host not in _LOOPBACK:
            return False
        host = urlsplit(f"//{self.headers.get('Host', '')}").hostname
        return host not in _LOOPBACK

    def _route(self) -> tuple[str, str]:
        parts = [part for part in urlsplit(self.path).path.split("/") if part]
        if parts[:1] == ["v2"]:
            parts = parts[2:]
        return (parts + ["", ""])[0], (parts + ["", ""])[1]

    def do_POST(self) -> None:
        if self._from_a_page():
            self._refuse(403, "Forbidden", "open this server from your own tools")
            return
        route, _ = self._route()
        if route not in ("run", "runsync"):
            self._refuse(404, "Not Found", "no such route")
            return
        try:
            length = int(self.headers.get("Content-Length", ""))
        except ValueError:
            length = -1
        if not 0 <= length <= _BODY_MAX_BYTES:
            self._refuse(413, "Payload Too Large", "the body is too large or unsized")
            return
        try:
            body = json.loads(self.rfile.read(length))
        except (ValueError, RecursionError):
            body = None
        if not isinstance(body, dict):
            self._refuse(400, "Bad Request", "the body is not a JSON object")
            return
        if body.get("input") is None:
            self._refuse(
                400, "Bad Request", "the body has no input, or its input is null"
            )
            return
        record = self.server.jobs.submit(body["input"])
        if route == "run":
            self._send(200, {"id": record.job["id"], "status": "IN_QUEUE"})
            return
        record.done.wait(_RUNSYNC_WAIT)
        self._send(200, record.view())

    def do_GET(self) -> None:
        if self._from_a_page():
            self._refuse(403, "Forbidden", "open this server from your own tools")
            return
        route, job_id = self._route()
        record = self.server.jobs.records.get(job_id)
        if route not in ("status", "stream") or record is None:
            self._refuse(404, "Not Found", "no such route or job")
            return
        if route == "status":
            self._send(200, record.view())
            return
        status = record.status
        stream = []
        while record.parts:
            stream.append({"output": record.parts.popleft()})
        self._send(200, {"status": status, "stream": stream})


class LocalServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address: tuple[str, int], jobs: _Jobs) -> None:
        super().__init__(address, _Requests)
        self.jobs = jobs
        self.bound_host = address[0]


def local_server(
    handler: Callable[[Job], Any],
    host: str,
    port: int,
    *,
    concurrency: int | Callable[[], int] = 1,
    aggregate_stream: bool = True,
) -> LocalServer:
    workers = clamp(concurrency() if callable(concurrency) else concurrency)
    return LocalServer((host, port), _Jobs(handler, workers, aggregate_stream))


def serve(
    handler: Callable[[Job], Any],
    host: str,
    port: int,
    *,
    concurrency: int | Callable[[], int],
    aggregate_stream: bool,
) -> None:
    server = local_server(
        handler,
        host,
        port,
        concurrency=concurrency,
        aggregate_stream=aggregate_stream,
    )
    _log.event("local_server_started", host=host, port=server.server_port)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
