"""a first start: HIPS copies a new endpoint's image to its storage before a
worker can start, which takes minutes. calls wait for that instead of giving
up. the endpoint says so as `imageStatus`, gone once the image is ready.
"""

import asyncio
import threading
import time
from typing import Any, Awaitable, Callable, Dict, Optional

from .errors import AppError, AppHTTPError

# the longest a call waits while its image is being copied
FIRST_START_SECONDS = 20 * 60.0
STATE_SECONDS = 5.0
# a reused endpoint reads "preparing" for a few seconds without copying
NOTE_AFTER_SECONDS = 10.0
# workers restored on a kept endpoint reach the request routes a little late
SETTLE_SECONDS = 30.0
RETRY_SECONDS = 1.0

NOTE = "Copying your image (first time only)"

_PAUSED = "ENDPOINT_PAUSED"
_NO_WORKERS = "no workers available"


class FirstStart:
    """one endpoint's first start, shared by every call to it."""

    def __init__(
        self,
        api: Any,
        endpoint_id: str,
        *,
        note: Callable[[str], None],
        stopping: Optional[threading.Event] = None,
        restored: bool = False,
    ):
        self.api = api
        self.endpoint_id = endpoint_id
        self.stopping = stopping or threading.Event()
        # a worker has taken a call: nothing is left to wait for
        self.over = False
        self._note = note
        self._noted = False
        self._settled_at = time.monotonic() + (SETTLE_SECONDS if restored else 0)
        self._status: Optional[Dict[str, str]] = None
        self._read_at = float("-inf")

    def settling(self) -> bool:
        return time.monotonic() < self._settled_at

    def note(self) -> None:
        if not self._noted:
            self._noted = True
            self._note(NOTE)

    async def image_status(self) -> Optional[Dict[str, str]]:
        """{"state": "preparing"|"failed", "message"}, or None when ready."""
        if time.monotonic() - self._read_at >= STATE_SECONDS:
            self._read_at = time.monotonic()
            try:
                endpoint = await self.api.get_endpoint(self.endpoint_id)
            except Exception:  # noqa: BLE001 - a missed read changes nothing
                pass
            else:
                self._status = endpoint.get("imageStatus")
        return self._status

    async def retry_paused(self, submit: Callable[[], Awaitable[Any]]) -> Any:
        """submit a job, again while restored workers are not yet seen."""
        while True:
            try:
                return await submit()
            except AppHTTPError as exc:
                if _PAUSED not in exc.body_excerpt or not self.settling():
                    raise
            await asyncio.sleep(RETRY_SECONDS)


class Patience:
    """how long one call waits: its own timeout, or up to 20 minutes while the
    image is being copied. once a worker has it, its own timeout again."""

    def __init__(self, first_start: Optional[FirstStart], timeout: float):
        self.first_start = first_start
        self.timeout = timeout
        self.started = time.monotonic()
        self.deadline = self.started + timeout
        self.copying = False

    def expired(self) -> bool:
        return time.monotonic() >= self.deadline

    @property
    def seconds(self) -> int:
        return round(self.deadline - self.started)

    async def observe(self, status: Optional[str]) -> None:
        """a job's status as just read."""
        if status == "IN_QUEUE":
            await self.queued()
        elif status in ("IN_PROGRESS", "COMPLETED"):
            self.running()

    async def queued(self) -> None:
        """no worker has taken the call yet."""
        first = self.first_start
        if first is None:
            return
        if self.copying and first.stopping.is_set():
            raise AppError("stopped while the image was being copied")
        if first.over:
            return
        status = await first.image_status()
        if not status:
            return
        if status.get("state") == "failed":
            raise AppError(status.get("message") or "HIPS could not copy the image")
        self.copying = True
        self.deadline = max(self.deadline, self.started + FIRST_START_SECONDS)
        if time.monotonic() - self.started >= NOTE_AFTER_SECONDS:
            first.note()

    def running(self) -> None:
        if self.first_start is not None:
            self.first_start.over = True
        if self.copying:
            self.copying = False
            self.deadline = time.monotonic() + self.timeout


async def ride_out(
    first_start: Optional[FirstStart],
    send: Callable[[], Awaitable[Any]],
    timeout: float,
) -> Any:
    """a load-balanced call through a first start: it is answered
    "no workers available" after two minutes without a worker, so it is sent
    again while the image is being copied."""
    if first_start is None:
        return await send()
    patience = Patience(first_start, timeout)
    while True:
        await patience.queued()
        attempt = asyncio.ensure_future(send())
        try:
            while not attempt.done():
                await asyncio.wait({attempt}, timeout=RETRY_SECONDS)
                if not attempt.done():
                    await patience.queued()
            result = attempt.result()
        except AppHTTPError as exc:
            waiting = patience.copying or first_start.settling()
            if _NO_WORKERS not in exc.body_excerpt or not waiting:
                raise
            if patience.expired():
                raise
        else:
            first_start.over = True
            return result
        finally:
            attempt.cancel()
        await asyncio.sleep(RETRY_SECONDS)
