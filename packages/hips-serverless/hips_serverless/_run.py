"""Run a handler for one job, whatever kind of function it is."""

import asyncio
import concurrent.futures
import inspect
import json
import os
import threading
import traceback
from collections.abc import AsyncGenerator, Awaitable, Callable, Generator
from dataclasses import dataclass, field
from typing import Any, Required, TypedDict

RESULT_MAX_BYTES = 20_000_000
PART_MAX_BYTES = 1_048_576
PROGRESS_MAX_BYTES = 65_536
_ERROR_MAX_CHARS = 10_000
# Sends an async generator's parts. A send waits while the server's buffer is
# full, so these are not the loop's few default threads.
_SENDERS = concurrent.futures.ThreadPoolExecutor(
    max_workers=256, thread_name_prefix="hips-send"
)


class Job(TypedDict, total=False):
    """What a handler is given.

    ``id`` and ``input`` come from the request. Set ``fresh_worker`` to
    ``True`` to have HIPS start a new worker once this job is answered.
    """

    id: Required[str]
    input: Required[Any]
    fresh_worker: bool


class BadAnswer(Exception):
    """An answer or a streamed part that cannot be sent."""


@dataclass
class Outcome:
    """How a job ended: the answer to send, and what to log."""

    body: dict[str, Any] = field(default_factory=dict)
    error_type: str | None = None
    at: str | None = None
    cancelled: bool = False
    exception: BaseException | None = None


def encode(value: object) -> bytes:
    """``value`` as JSON bytes."""
    try:
        text = json.dumps(
            value, ensure_ascii=False, separators=(",", ":"), allow_nan=False
        )
        return text.encode()
    except (TypeError, ValueError, RecursionError) as error:
        raise BadAnswer(f"the handler's answer is not valid JSON: {error}") from None


def failed(message: str, error_type: str, at: str | None = None) -> Outcome:
    message = message.encode("utf-8", "replace").decode()[:_ERROR_MAX_CHARS]
    return Outcome({"error": message}, error_type=error_type, at=at)


def answer_bytes(outcome: Outcome, fresh: bool) -> tuple[bytes, Outcome]:
    """The bytes to post for ``outcome``, and what they say."""
    extra = {"stopPod": True} if fresh else {}
    try:
        data = encode({**outcome.body, **extra})
        if len(data) > RESULT_MAX_BYTES:
            raise BadAnswer(f"the answer is larger than {RESULT_MAX_BYTES} bytes")
    except BadAnswer as error:
        outcome = failed(str(error), "BadAnswer")
        data = encode({**outcome.body, **extra})
    return data, outcome


class Cancel:
    """Whether a job was cancelled, and how to stop what runs for it."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._stoppers: list[Callable[[], object]] = []
        self._set = False

    def is_set(self) -> bool:
        return self._set

    def set(self) -> None:
        with self._lock:
            self._set = True
            stoppers, self._stoppers = self._stoppers, []
        for stop in stoppers:
            stop()

    def on_set(self, stop: Callable[[], object]) -> None:
        with self._lock:
            if not self._set:
                self._stoppers.append(stop)
                return
        stop()


class Loop:
    """The one event loop every async handler runs on, started when needed."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None

    def run(self, work: Awaitable[Any], cancel: Cancel) -> Any:
        """Run ``work`` to its end, from a thread that is not the loop's."""
        with self._lock:
            if self._loop is None:
                self._loop = asyncio.new_event_loop()
                threading.Thread(
                    target=self._loop.run_forever, name="hips-async", daemon=True
                ).start()
        future = asyncio.run_coroutine_threadsafe(_guarded(work), self._loop)
        cancel.on_set(future.cancel)
        return future.result()


async def _guarded(work: Awaitable[Any]) -> Any:
    # An exit raised in a task would stop the loop for every other job.
    try:
        return await work
    except (SystemExit, KeyboardInterrupt) as error:
        raise RuntimeError(f"the handler raised {type(error).__name__}") from None


def run_handler(
    handler: Callable[[Job], Any],
    job: Job,
    *,
    cancel: Cancel,
    loop: Loop,
    emit: Callable[[object], bytes],
    aggregate: bool,
) -> Outcome:
    """Call ``handler`` and collect what it answers.

    ``emit`` sends one streamed part and returns it as JSON bytes. Nothing a
    handler raises gets past this: the job fails with it.
    """
    try:
        result = handler(job)
        if inspect.isawaitable(result):
            result = loop.run(result, cancel)
        if inspect.isgenerator(result):
            return _drain(result, cancel, emit, aggregate)
        if inspect.isasyncgen(result):
            return loop.run(_drain_async(result, cancel, emit, aggregate), cancel)
        return _answered(result)
    except BadAnswer as error:
        return failed(str(error), "BadAnswer")
    except BaseException as error:
        if cancel.is_set():
            return Outcome(cancelled=True)
        if isinstance(
            error, (asyncio.CancelledError, concurrent.futures.CancelledError)
        ):
            return failed("the handler was cancelled", "CancelledError")
        name = type(error).__name__
        outcome = failed(_message(error) or name, name, _where(error))
        outcome.exception = error
        return outcome


def _message(error: BaseException) -> str:
    try:
        return str(error)
    except Exception:
        return ""


def _where(error: BaseException) -> str | None:
    frames = traceback.extract_tb(error.__traceback__)
    if not frames:
        return None
    last = frames[-1]
    return f"{os.path.basename(last.filename)}:{last.lineno} in {last.name}"


def _is_error(value: object) -> bool:
    return isinstance(value, dict) and value.get("error") is not None


def _answered(result: object) -> Outcome:
    if not _is_error(result):
        return Outcome({"output": result})
    error = result["error"]  # type: ignore[index]
    try:
        encode(error)
    except BadAnswer:
        error = str(error)
    return Outcome({"error": error}, error_type="returned")


class _Parts:
    """The streamed parts kept for the final answer."""

    def __init__(self, aggregate: bool) -> None:
        self._kept: list[Any] | None = [] if aggregate else None
        self._bytes = 0
        self._too_large = False

    def add(self, data: bytes) -> None:
        if self._kept is None:
            return
        self._bytes += len(data) + 1
        if self._bytes > RESULT_MAX_BYTES:
            self._kept, self._too_large = None, True
        else:
            # A copy, so a handler may reuse the object it yielded.
            self._kept.append(json.loads(data))

    def outcome(self) -> Outcome:
        if self._too_large:
            return failed(
                f"the answer is larger than {RESULT_MAX_BYTES} bytes; "
                "start the worker with aggregate_stream=False",
                "TooLarge",
            )
        return Outcome({"output": self._kept or []})


def _drain(
    parts: Generator[Any, None, Any],
    cancel: Cancel,
    emit: Callable[[object], bytes],
    aggregate: bool,
) -> Outcome:
    kept = _Parts(aggregate)
    try:
        for part in parts:
            if cancel.is_set():
                return Outcome(cancelled=True)
            if _is_error(part):
                return _answered(part)
            kept.add(emit(part))
    finally:
        parts.close()
    return Outcome(cancelled=True) if cancel.is_set() else kept.outcome()


async def _drain_async(
    parts: AsyncGenerator[Any, None],
    cancel: Cancel,
    emit: Callable[[object], bytes],
    aggregate: bool,
) -> Outcome:
    kept = _Parts(aggregate)
    loop = asyncio.get_running_loop()
    try:
        async for part in parts:
            if cancel.is_set():
                return Outcome(cancelled=True)
            if _is_error(part):
                return _answered(part)
            kept.add(await loop.run_in_executor(_SENDERS, emit, part))
    finally:
        await parts.aclose()
    return kept.outcome()


_reporters: dict[str, Callable[[object], None]] = {}


def progress(job: Job, value: object) -> None:
    """Show ``value`` as the running job's ``output`` while it is in progress.

    Never fails the job: a value that cannot be sent is logged and dropped.
    """
    report = _reporters.get(job["id"])
    if report is not None:
        report(value)


class reporting:
    """While open, ``progress`` for ``job_id`` goes to ``report``."""

    def __init__(self, job_id: str, report: Callable[[object], None]) -> None:
        self._job_id, self._report = job_id, report

    def __enter__(self) -> None:
        _reporters[self._job_id] = self._report

    def __exit__(self, *_: object) -> None:
        _reporters.pop(self._job_id, None)
