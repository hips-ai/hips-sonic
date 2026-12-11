"""request-time worker observability for dev sessions.

while a dev call is in flight, a WorkerMonitor watches the endpoint's
rest worker summary for state transitions (initializing, throttled, ready)
and reports the worker a job is assigned to. HIPS has no api route for a
worker's container logs yet, so they are not followed. everything
surfaces through a duck-typed event sink; missing handlers are silently
skipped.
"""

import asyncio
import logging
from typing import Any, Dict, List, Optional

from .utils.events import emit

log = logging.getLogger(__name__)

METRICS_POLL_INTERVAL = 2.0

# worker states worth reporting, in display order
_TRACKED_STATES = ("initializing", "ready", "running", "throttled", "unhealthy")


class WorkerMonitor:
    """observes one in-flight request against a live endpoint.

    start() launches a metrics poller; on_status(payload) should be fed
    every job-status payload so the assigned worker is reported as soon
    as a workerId appears. stop() tears everything down.
    """

    def __init__(
        self,
        endpoint_id: str,
        resource_name: str,
        events: object,
        api=None,
    ):
        self.endpoint_id = endpoint_id
        self.name = resource_name
        self.events = events
        from .utils.client import default_client

        self.api = default_client(api)
        self._tasks: List[asyncio.Task] = []
        self._workers: set = set()
        self._last_counts: Optional[Dict[str, int]] = None

    async def start(self) -> None:
        self._tasks.append(asyncio.ensure_future(self._poll_metrics()))

    def on_status(self, data: Dict[str, Any]) -> None:
        """inspect a job-status payload for the assigned worker."""
        worker_id = data.get("workerId")
        if worker_id and worker_id not in self._workers:
            emit(self.events, "worker_ready", self.name, str(worker_id))
            self._workers.add(str(worker_id))

    async def stop(self) -> None:
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()

    async def _poll_metrics(self) -> None:
        while True:
            try:
                data = await self.api.endpoint_workers(self.endpoint_id)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - observability is best-effort
                await asyncio.sleep(METRICS_POLL_INTERVAL)
                continue
            self._report_counts(data)
            await asyncio.sleep(METRICS_POLL_INTERVAL)

    def _report_counts(self, data: Dict[str, Any]) -> None:
        # once a worker picked the job up, pool churn is noise
        if self._workers:
            return
        workers = data.get("summary")
        if not isinstance(workers, dict):
            return
        counts = {
            state: workers.get("idle" if state == "ready" else state, 0) or 0
            for state in _TRACKED_STATES
        }
        if counts == self._last_counts:
            return
        first = self._last_counts is None
        self._last_counts = counts
        # the first snapshot is only interesting when workers are still
        # coming up (or wedged); a steady ready/running pool is implied
        if first and not (
            counts["initializing"] or counts["throttled"] or counts["unhealthy"]
        ):
            return
        emit(self.events, "worker_status", self.name, counts)


def format_worker_counts(counts: Dict[str, int]) -> str:
    """human summary like '1 initializing, 2 ready'."""
    parts = [f"{count} {state}" for state, count in counts.items() if count]
    return ", ".join(parts) if parts else "no workers"
