"""Take jobs from the job server, work them and answer them."""

import collections
import json
import signal
import threading
import time
from collections.abc import Callable
from typing import Any
from urllib.parse import quote

from . import _log
from ._env import Settings
from ._http import FAILURES, Call, NotConnected
from ._run import (
    PART_MAX_BYTES,
    PROGRESS_MAX_BYTES,
    BadAnswer,
    Cancel,
    Job,
    Loop,
    Outcome,
    answer_bytes,
    encode,
    failed,
    reporting,
    run_handler,
)

CONCURRENCY_MAX = 256
_TAKE_TIMEOUT = 75.0  # the server holds a take for 60 s
_POST_TIMEOUT = 60.0
_PING_TIMEOUT = 5.0
# A result is sent again after these waits, about 48 s in all.
_RESULT_WAITS = (0.5, 1, 2, 4, 8, 16, 16)
_PART_WAITS = (0.5, 1, 2, 4)
# After asking for a fresh worker, take nothing new for at most this long.
_FRESH_WAIT = 30.0


def clamp(count: object) -> int:
    return max(1, min(int(count), CONCURRENCY_MAX))  # type: ignore[call-overload]


def _with_query(url: str, **values: str) -> str:
    query = "&".join(f"{key}={value}" for key, value in values.items())
    return f"{url}{'&' if '?' in url else '?'}{query}"


def _job_url(url: str, job_id: str) -> str:
    return url.replace("$ID", quote(job_id, safe="-._~"))


def _read_job(body: bytes) -> Job | None:
    try:
        job = json.loads(body)
    except (ValueError, RecursionError):
        return None
    if not isinstance(job, dict):
        return None
    job_id = job.get("id")
    if not isinstance(job_id, str) or not 0 < len(job_id) <= 128:
        return None
    job.pop("fresh_worker", None)
    return job  # type: ignore[return-value]


class _Slot:
    """A thread that takes one job at a time."""

    def __init__(self) -> None:
        self.take: Call | None = None
        self.cancel: Cancel | None = None
        self.failures = 0


class Worker:
    """The worker protocol for one handler."""

    def __init__(
        self,
        handler: Callable[[Job], Any],
        settings: Settings,
        *,
        concurrency: int | Callable[[], int] = 1,
        aggregate_stream: bool = True,
        fresh_worker: bool = False,
        agent: str = "hips-serverless",
    ) -> None:
        self._handler = handler
        self._settings = settings
        self._concurrency = concurrency
        self._aggregate = aggregate_stream
        self._fresh = fresh_worker
        self._headers = {
            "Authorization": settings.api_key,
            "Content-Type": "application/json",
            "User-Agent": agent,
        }
        self._loop = Loop()
        self._lock = threading.Lock()
        self._slots: set[_Slot] = set()
        self._wanted = 1
        self._in_hand: dict[str, Cancel] = {}
        # Cancels that arrived for a job not yet registered.
        self._early_stops: collections.deque[str] = collections.deque(maxlen=256)
        self._paused_until = 0.0
        self._stop = threading.Event()
        self._done = threading.Event()

    def run(
        self, stop: threading.Event, told: Callable[[], object] = lambda: False
    ) -> None:
        """Work jobs until told to stop, then finish those in hand.

        Stops once ``stop`` is set or ``told()`` is true.
        """
        self._stop = stop
        self._done.clear()
        _log.event("worker_started")
        ping = threading.Thread(target=self._ping, name="hips-ping", daemon=True)
        ping.start()
        stops = None
        if self._settings.stop_url is not None:
            stops = _CancelPoll(self, self._settings.stop_url)
            stops.start()
        counted = 0.0
        while not stop.is_set() and not told():
            if time.monotonic() >= counted:
                self._count()
                counted = time.monotonic() + 1
            self._fill()
            time.sleep(0.1)
        stop.set()
        with self._lock:
            jobs = len(self._in_hand)
            takes = [slot.take for slot in self._slots if slot.take is not None]
        _log.event("worker_stopping", jobs=jobs)
        for take in takes:
            take.cut()
        self._finish()
        self._done.set()
        if stops is not None:
            stops.cut()
        ping.join(_PING_TIMEOUT + 1)
        _log.event("worker_stopped")

    def _finish(self) -> None:
        # A cancelled plain function cannot be interrupted and is not waited for.
        while True:
            with self._lock:
                busy = [
                    slot
                    for slot in self._slots
                    if slot.cancel is None or not slot.cancel.is_set()
                ]
            if not busy:
                return
            time.sleep(0.05)

    def _count(self) -> None:
        try:
            value = self._concurrency
            self._wanted = clamp(value() if callable(value) else value)
        except Exception as error:
            _log.event("concurrency_failed", error_type=type(error).__name__)

    def _fill(self) -> None:
        with self._lock:
            new = [_Slot() for _ in range(self._wanted - len(self._slots))]
            self._slots.update(new)
        for slot in new:
            thread = threading.Thread(
                target=self._work_slot, args=(slot,), name="hips-job", daemon=True
            )
            try:
                thread.start()
            except RuntimeError as error:
                _log.event("thread_failed", error_type=type(error).__name__)
                with self._lock:
                    self._slots.discard(slot)

    def _work_slot(self, slot: _Slot) -> None:
        try:
            while not self._stop.is_set():
                with self._lock:
                    if len(self._slots) > self._wanted:
                        return
                pause = self._paused_until - time.monotonic()
                if pause > 0:
                    self._stop.wait(min(pause, 1))
                    continue
                job = self._take(slot)
                if job is not None:
                    self._work(slot, job)
        finally:
            with self._lock:
                self._slots.discard(slot)

    def _back_off(self, slot: _Slot, event: str, **fields: object) -> None:
        slot.failures += 1
        if slot.failures == 1 or slot.failures % 30 == 0:
            _log.event(event, failures=slot.failures, **fields)
        self._stop.wait(min(0.5 * 2 ** min(slot.failures - 1, 6), 10))

    def _take(self, slot: _Slot) -> Job | None:
        url = _with_query(
            self._settings.take_url,
            job_in_progress="1" if self._in_hand else "0",
        )
        call = Call(url, _TAKE_TIMEOUT)
        with self._lock:
            if self._stop.is_set():
                return None
            slot.take = call
        started = time.monotonic()
        try:
            status, body = call.send("GET", self._headers)
        except FAILURES as error:
            if not self._stop.is_set():
                self._back_off(slot, "take_failed", error_type=type(error).__name__)
            return None
        finally:
            with self._lock:
                slot.take = None
        if status == 204:
            slot.failures = 0
            if time.monotonic() - started < 1:
                self._stop.wait(1)
            return None
        job = _read_job(body) if status == 200 else None
        if job is None:
            self._back_off(slot, "take_failed", status=status)
            return None
        slot.failures = 0
        return job

    def _work(self, slot: _Slot, job: Job) -> None:
        job_id = job["id"]
        cancel = Cancel()
        with self._lock:
            self._in_hand[job_id] = cancel
            slot.cancel = cancel
            if job_id in self._early_stops:
                cancel.set()
        _log.event("job_taken", job_id)
        started = time.monotonic()
        try:
            with reporting(job_id, lambda value: self._progress(job_id, cancel, value)):
                outcome = run_handler(
                    self._handler,
                    job,
                    cancel=cancel,
                    loop=self._loop,
                    emit=lambda part: self._part(job_id, cancel, part),
                    aggregate=self._aggregate,
                )
            run_ms = (time.monotonic() - started) * 1000
            if outcome.cancelled or cancel.is_set():
                _log.event("job_cancelled", job_id, run_ms=run_ms)
                return
            fresh = self._fresh or job.get("fresh_worker") is True
            self._answer(job_id, outcome, fresh, run_ms)
            if fresh:
                self._paused_until = time.monotonic() + _FRESH_WAIT
        finally:
            with self._lock:
                self._in_hand.pop(job_id, None)
                slot.cancel = None

    def _answer(
        self, job_id: str, outcome: Outcome, fresh: bool, run_ms: float
    ) -> None:
        data, outcome = answer_bytes(outcome, fresh)
        status = "failed" if "error" in outcome.body else "completed"
        extra: dict[str, object] = {}
        if outcome.error_type is not None:
            extra["error_type"] = outcome.error_type
        if outcome.at is not None:
            extra["at"] = outcome.at
        _log.event("job_done", job_id, status=status, run_ms=run_ms, **extra)
        self._send_result(job_id, data, fresh)

    def _send_result(self, job_id: str, data: bytes, fresh: bool) -> None:
        url = _with_query(
            _job_url(self._settings.result_url, job_id),
            isStream="false",
        )
        started = time.monotonic()
        reason: object = None
        for wait in (0, *_RESULT_WAITS):
            time.sleep(wait)
            try:
                status, _ = Call(url, _POST_TIMEOUT).send("POST", self._headers, data)
            except FAILURES as error:
                reason = type(error).__name__
                continue
            if status == 200:
                send_ms = (time.monotonic() - started) * 1000
                _log.event("result_sent", job_id, send_ms=send_ms)
                return
            reason = status
            if status == 413:
                too_large = failed("the answer is too large", "TooLarge")
                data, _ = answer_bytes(too_large, fresh)
            elif status in (400, 401, 403, 404):
                break
        _log.event("result_lost", job_id, reason=reason)

    def _part(self, job_id: str, cancel: Cancel, part: object) -> bytes:
        data = encode(part)
        if len(data) > PART_MAX_BYTES:
            raise BadAnswer(f"a streamed part is larger than {PART_MAX_BYTES} bytes")
        url = _with_query(
            _job_url(self._settings.stream_url, job_id),
            isStream="true",
        )
        body = b'{"output":' + data + b"}"
        reason: object = None
        for wait in (0, *_PART_WAITS):
            time.sleep(wait)
            if cancel.is_set():
                return data
            try:
                status, _ = Call(url, _POST_TIMEOUT).send("POST", self._headers, body)
            except NotConnected:
                reason = "not_connected"
                continue
            except FAILURES as error:
                # The server may hold it: a gap is better than a part twice.
                reason = type(error).__name__
                break
            if status == 200:
                return data
            reason = status
            if status != 408:
                break
        _log.event("part_lost", job_id, reason=reason)
        return data

    def _progress(self, job_id: str, cancel: Cancel, value: object) -> None:
        if cancel.is_set():
            return
        try:
            data = encode({"status": "IN_PROGRESS", "output": value})
            if len(data) > PROGRESS_MAX_BYTES:
                raise BadAnswer("too large")
            url = _job_url(self._settings.result_url, job_id)
            status, _ = Call(url, _PING_TIMEOUT).send("POST", self._headers, data)
            if status != 200:
                _log.event("progress_lost", job_id, reason=status)
        except (BadAnswer, *FAILURES) as error:
            _log.event("progress_lost", job_id, reason=type(error).__name__)

    def _ping(self) -> None:
        healthy = True
        while True:
            with self._lock:
                ids = [quote(job_id, safe="-._~") for job_id in self._in_hand]
            url = self._settings.ping_url
            if ids:
                url = _with_query(url, job_id=",".join(ids))
            try:
                status, _ = Call(url, _PING_TIMEOUT).send("GET", self._headers)
                ok = status == 200
            except FAILURES:
                ok = False
            if ok != healthy:
                _log.event("ping_recovered" if ok else "ping_failed")
                healthy = ok
            if self._done.wait(self._settings.ping_seconds):
                return

    def _cancel(self, job_ids: list[object]) -> None:
        for job_id in job_ids:
            if not isinstance(job_id, str):
                continue
            with self._lock:
                cancel = self._in_hand.get(job_id)
                if cancel is None:
                    self._early_stops.append(job_id)
            if cancel is not None:
                cancel.set()


class _CancelPoll(threading.Thread):
    """Ask which jobs were cancelled, for as long as the worker runs."""

    def __init__(self, worker: Worker, url: str) -> None:
        super().__init__(name="hips-cancel", daemon=True)
        self._worker = worker
        self._url = url
        self._call: Call | None = None
        self._lock = threading.Lock()

    def run(self) -> None:
        done = self._worker._done
        while not done.is_set():
            call = Call(self._url, _TAKE_TIMEOUT)
            with self._lock:
                self._call = call
            started = time.monotonic()
            try:
                status, body = call.send("GET", self._worker._headers)
                if status == 200:
                    listed = json.loads(body).get("jobsToStop")
                    if isinstance(listed, list):
                        self._worker._cancel(listed)
            except (ValueError, AttributeError, *FAILURES):
                done.wait(2)
            if time.monotonic() - started < 1:
                done.wait(1)

    def cut(self) -> None:
        with self._lock:
            if self._call is not None:
                self._call.cut()


def run_until_signalled(worker: Worker) -> None:
    """Run ``worker`` until the process is told to stop."""
    # A handler may only note the signal: setting an Event there can deadlock.
    signals: list[int] = []
    before: dict[int, Any] = {}
    if threading.current_thread() is threading.main_thread():
        for number in (signal.SIGTERM, signal.SIGINT):
            before[number] = signal.signal(number, lambda got, _: signals.append(got))
    try:
        worker.run(threading.Event(), lambda: signals)
    finally:
        for number, previous in before.items():
            signal.signal(number, previous)
