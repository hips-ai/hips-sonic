"""invocation targets: where a `.remote()` call actually goes.

a target is resolved per-call by App._resolve and knows how to reach one
dev-session endpoint: its queue routes by endpoint id, and a load-balanced
resource on the url its deployment answered (`requestUrls.base`), never on
a host derived from the id. no local state is kept.
"""

import asyncio
import inspect
import json
import math
import threading
from abc import ABC, abstractmethod
from typing import Any, AsyncIterator, Callable, Dict, Optional

import aiohttp

from ..user_agent import APPS_USER_AGENT, SOURCE_HEADER, SOURCE_VALUE
from .errors import (
    AppError,
    AppHTTPError,
    EndpointNotFound,
    JobNotFound,
    RemoteExecutionError,
)
from .first_start import FirstStart, Patience, ride_out
from .invoker import close_iterator
from .protocol import FORMAT_JSON, FunctionRequest
from .serialization import require_json_value
from .spec import ResourceSpec
from .utils.events import emit
from .utils.http import raise_for_status
from .utils.network import api_key as _api_key
from .utils.network import endpoint_url_base as _endpoint_url_base

DEFAULT_TIMEOUT_SECONDS = 300.0
QUEUE_EXECUTION_HEADROOM_SECONDS = 60.0

# terminal job statuses on the queue data plane
FINAL_STATUSES = frozenset({"COMPLETED", "FAILED", "CANCELLED", "TIMED_OUT"})


def _headers(extra: Optional[Dict[str, str]] = None) -> Dict[str, str]:
    headers = {
        "Content-Type": "application/json",
        "User-Agent": APPS_USER_AGENT,
        "Authorization": f"Bearer {_api_key()}",
        SOURCE_HEADER: SOURCE_VALUE,
    }
    if extra:
        headers.update(extra)
    return headers


def _lb_url(lb_url: Optional[str], resource_name: str) -> str:
    """the load-balanced base url the endpoint's deployment answered."""
    if not lb_url:
        raise AppError(
            f"'{resource_name or 'resource'}' has no load-balanced url: its "
            "deployment answered none (requestUrls.base)"
        )
    return lb_url.rstrip("/")


def args_to_input(fn: Callable, args: tuple, kwargs: dict) -> Dict[str, Any]:
    """map positional args onto parameter names so the job input is a dict."""
    sig = inspect.signature(fn)
    params = [n for n in sig.parameters if n not in ("self", "cls")]
    body: Dict[str, Any] = {}
    for i, arg in enumerate(args):
        if i >= len(params):
            raise TypeError(
                f"{fn.__name__}() got {len(args)} positional args, "
                f"expected at most {len(params)}"
            )
        if params[i] in kwargs:
            raise TypeError(
                f"{fn.__name__}() got multiple values for argument '{params[i]}'"
            )
        body[params[i]] = arg
    body.update(kwargs)
    # the platform strips empty input dicts from jobs; keep one field so
    # the worker's job polling never sees a missing input
    if not body:
        body = {"__empty": True}
    return body


def build_job_options(
    webhook: Optional[str] = None,
    execution_timeout: Optional[int] = None,
    ttl: Optional[int] = None,
    low_priority: Optional[bool] = None,
    s3_config: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """shape per-job queue options into the wire payload.

    these ride alongside `input` on a queue job request, matching
    the raw data-plane api's job payload.
    """
    options: Dict[str, Any] = {}
    if webhook is not None:
        options["webhook"] = webhook
    policy: Dict[str, Any] = {}
    if execution_timeout is not None:
        policy["executionTimeout"] = execution_timeout
    if ttl is not None:
        policy["ttl"] = ttl
    if low_priority is not None:
        policy["lowPriority"] = low_priority
    if policy:
        options["policy"] = policy
    if s3_config is not None:
        options["s3Config"] = s3_config
    return options


def merge_job_options(base: Dict[str, Any], new: Dict[str, Any]) -> Dict[str, Any]:
    """combine two option sets; policy fields accumulate rather than
    overwrite so chained with_options calls compose."""
    merged = dict(base)
    for key, value in new.items():
        if key == "policy" and isinstance(merged.get("policy"), dict):
            merged["policy"] = {**merged["policy"], **value}
        else:
            merged[key] = value
    return merged


def unwrap_job_output(data: Dict[str, Any]) -> Any:
    """extract output from a queue response, raising on failure."""
    output = data.get("output", data)
    require_json_value(output, "queue results must be JSON-serializable")
    if data.get("status") == "FAILED" or data.get("error"):
        err = data.get("error")
        if not err:
            if isinstance(output, dict):
                err = output.get("error")
            elif isinstance(output, list):
                err = next(
                    (
                        item["error"]
                        for item in reversed(output)
                        if isinstance(item, dict) and item.get("error")
                    ),
                    None,
                )
        raise RemoteExecutionError(f"remote execution failed: {err or 'unknown'}")
    if isinstance(output, dict) and "error" in output:
        raise RemoteExecutionError(f"remote execution failed: {output['error']}")
    return output


class InvocationTarget(ABC):
    """one resolved destination for remote calls.

    each target owns its payload shape: sentinel targets send plain
    kwargs (the deployed worker resolves functions from the unpacked
    build), live targets send the full FunctionRequest with source.
    """

    def build_payload(
        self, fn: Callable, spec: ResourceSpec, args: tuple, kwargs: dict
    ) -> Dict[str, Any]:
        from .serialization import require_json_args

        require_json_args(fn, args, kwargs)
        return {"input": args_to_input(fn, args, kwargs)}

    def unwrap(self, data: Dict[str, Any]) -> Any:
        return unwrap_job_output(data)

    @abstractmethod
    async def invoke(self, payload: Dict[str, Any], *, timeout: float) -> Any:
        """submit and wait for the result."""

    @abstractmethod
    async def submit(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """submit without waiting; returns the raw job data."""

    async def job_status(self, job_id: str) -> Dict[str, Any]:
        """fetch the current state of a submitted job."""
        raise NotImplementedError(f"{type(self).__name__} does not support job status")

    async def cancel_job(self, job_id: str) -> Dict[str, Any]:
        """cancel a submitted job."""
        raise NotImplementedError(
            f"{type(self).__name__} does not support job cancellation"
        )

    async def retry_job(self, job_id: str) -> Dict[str, Any]:
        """retry a failed or timed-out job."""
        raise NotImplementedError(f"{type(self).__name__} does not support job retries")

    def stream_job(self, job_id: str, *, timeout: float) -> AsyncIterator[Any]:
        """yield partial outputs of a generator job as they arrive."""
        raise NotImplementedError(
            f"{type(self).__name__} does not support job streaming"
        )

    async def wait(
        self,
        job_data: Dict[str, Any],
        *,
        timeout: float,
        on_status: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> Any:
        """wait for a submitted job to finish and return its output."""
        raise NotImplementedError(f"{type(self).__name__} does not support job polling")

    async def request(
        self, method: str, path: str, body: Any = None, *, timeout: float
    ) -> Any:
        """plain http call (lb resources only)."""
        raise NotImplementedError(f"{type(self).__name__} does not serve http routes")


# transient statuses are retried only for idempotent requests; a failed
# submission response does not prove the job was rejected.
RETRYABLE_STATUSES = frozenset({429, 500, 502, 503, 504, 520, 522, 524})
RETRY_ATTEMPTS = 4
JOB_PROPAGATION_ATTEMPTS = 7
RETRY_BASE_DELAY = 0.5

# problem-details "detail" the queue api returns when the endpoint is missing
ENDPOINT_NOT_FOUND_DETAIL = "endpoint not found"


def _is_endpoint_not_found(body: str) -> bool:
    """true when a 404 body says the endpoint, not the job, is missing."""
    try:
        problem = json.loads(body)
    except ValueError:
        return False
    return (
        isinstance(problem, dict) and problem.get("detail") == ENDPOINT_NOT_FOUND_DETAIL
    )


async def _request_json(
    method: str,
    url: str,
    headers: Dict[str, str],
    timeout: float,
    *,
    payload: Any = None,
    app_name: str = "",
    resource_name: str = "",
    retry_not_found: bool = False,
    job_id: Optional[str] = None,
) -> Dict[str, Any]:
    """http json call with exponential backoff on transient failures."""
    require_json_value(payload, "remote request body must be JSON-serializable")
    retry_transient = method.upper() in {"GET", "HEAD", "OPTIONS"}

    client_timeout = aiohttp.ClientTimeout(total=timeout)
    last_exc: Optional[Exception] = None
    attempts = (
        JOB_PROPAGATION_ATTEMPTS
        if retry_not_found
        else RETRY_ATTEMPTS
        if retry_transient
        else 1
    )
    for attempt in range(attempts):
        if attempt:
            await asyncio.sleep(RETRY_BASE_DELAY * (2 ** (attempt - 1)))
        try:
            async with aiohttp.ClientSession(timeout=client_timeout) as session:
                async with session.request(
                    method, url, json=payload, headers=headers
                ) as resp:
                    if (
                        resp.status == 404
                        and job_id is not None
                        and not retry_not_found
                    ):
                        # a 404 on a job route means either the job id or the
                        # endpoint is unknown; the problem body tells them
                        # apart. retrying cannot help either case. reuse the
                        # sanitized diagnostics.
                        try:
                            await raise_for_status(resp, job_id=job_id)
                        except AppHTTPError as exc:
                            if _is_endpoint_not_found(exc.body_excerpt):
                                raise EndpointNotFound(
                                    app_name, resource_name
                                ) from None
                            raise JobNotFound(
                                job_id, exc.method, exc.url, exc.body_excerpt
                            ) from None
                    if resp.status == 404 and job_id is None:
                        last_exc = EndpointNotFound(app_name, resource_name)
                        if retry_not_found and attempt < attempts - 1:
                            continue
                        raise last_exc
                    await raise_for_status(resp, job_id=job_id)
                    return await resp.json()
        except AppHTTPError as exc:
            if (exc.status == 404 and retry_not_found) or (
                exc.status in RETRYABLE_STATUSES and retry_transient
            ):
                last_exc = exc
                continue
            raise
        except (aiohttp.ClientConnectionError, asyncio.TimeoutError) as exc:
            if not retry_transient:
                raise
            last_exc = exc
            continue
    if last_exc is None:  # pragma: no cover - loop always runs once
        raise RuntimeError("request retry loop exited cleanly")
    raise last_exc


JOB_ROUTE_PREFIXES = ("status/", "stream/", "cancel/", "retry/")


def _job_id_from_path(path: str) -> Optional[str]:
    """return the job id for job-scoped routes, None for endpoint routes."""
    for prefix in JOB_ROUTE_PREFIXES:
        if path.startswith(prefix):
            return path[len(prefix) :]
    return None


async def _post_json(
    url: str,
    payload: Any,
    headers: Dict[str, str],
    timeout: float,
    *,
    app_name: str = "",
    resource_name: str = "",
) -> Dict[str, Any]:
    return await _request_json(
        "POST",
        url,
        headers,
        timeout,
        payload=payload,
        app_name=app_name,
        resource_name=resource_name,
    )


async def _get_json(
    url: str,
    headers: Dict[str, str],
    timeout: float,
    *,
    app_name: str = "",
    resource_name: str = "",
    retry_not_found: bool = False,
    job_id: Optional[str] = None,
) -> Dict[str, Any]:
    return await _request_json(
        "GET",
        url,
        headers,
        timeout,
        app_name=app_name,
        resource_name=resource_name,
        retry_not_found=retry_not_found,
        job_id=job_id,
    )


async def _wait_terminal(
    base_url: str,
    data: Dict[str, Any],
    headers: Dict[str, str],
    timeout: float,
    on_status: Optional[Callable[[Dict[str, Any]], None]] = None,
    *,
    app_name: str = "",
    resource_name: str = "",
    patience: Optional[Patience] = None,
) -> Dict[str, Any]:
    """poll /status until the job reaches a terminal state.

    on_status receives every payload, including admission and completion,
    so observers can attach to the assigned worker.
    """
    if on_status is not None:
        on_status(data)
    patience = patience or Patience(None, timeout)
    interval = 0.5
    # observed polls (dev sessions) stay tight so the worker id
    # surfaces fast enough for log streams to attach in realtime
    max_interval = 1.0 if on_status is not None else 5.0
    while data.get("status") not in FINAL_STATUSES:
        job_id = data.get("id")
        if not job_id:
            raise RemoteExecutionError(
                "non-terminal job response is missing a job id "
                f"(status: {data.get('status', 'UNKNOWN')})"
            )
        await patience.observe(data.get("status"))
        if patience.expired():
            raise TimeoutError(
                f"job {job_id} did not complete within {patience.seconds}s "
                f"(last status: {data.get('status', 'UNKNOWN')})"
            )
        await asyncio.sleep(interval)
        interval = min(interval * 1.5, max_interval)
        data = await _get_json(
            f"{base_url}/status/{job_id}",
            headers,
            30.0,
            app_name=app_name,
            resource_name=resource_name,
            retry_not_found=True,
            job_id=job_id,
        )
        if on_status is not None:
            on_status(data)
    return data


class QueueClient:
    """queue data-plane client for a single endpoint id.

    owns the run/runsync/status/cancel/retry routes and, for http
    resources, the load-balanced url the deployment answered.
    """

    def __init__(
        self,
        endpoint_id: str,
        headers: Callable[[], Dict[str, str]],
        *,
        app_name: str = "",
        resource_name: str = "",
        lb_url: Optional[str] = None,
        first_start: Optional[FirstStart] = None,
    ):
        self.endpoint_id = endpoint_id
        self._headers = headers
        self._app_name = app_name
        self._resource_name = resource_name
        self.lb_url = lb_url
        self.first_start = first_start

    @property
    def base_url(self) -> str:
        return f"{_endpoint_url_base()}/{self.endpoint_id}"

    async def _call(
        self,
        method: str,
        path: str,
        payload: Any = None,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
    ) -> Dict[str, Any]:
        return await _request_json(
            method,
            f"{self.base_url}/{path}",
            self._headers(),
            timeout,
            payload=payload,
            app_name=self._app_name,
            resource_name=self._resource_name,
            retry_not_found=path.startswith("status/"),
            job_id=_job_id_from_path(path),
        )

    async def _submit(
        self, path: str, payload: Dict[str, Any], timeout: float
    ) -> Dict[str, Any]:
        def send():
            return self._call("POST", path, payload, timeout)

        if self.first_start is None:
            return await send()
        return await self.first_start.retry_paused(send)

    async def run(
        self, payload: Dict[str, Any], *, timeout: float = DEFAULT_TIMEOUT_SECONDS
    ) -> Dict[str, Any]:
        return await self._submit("run", payload, timeout)

    async def purge(self) -> Dict[str, Any]:
        """drop every job still waiting in the queue."""
        return await self._call("POST", "purge-queue")

    async def invoke(
        self,
        payload: Dict[str, Any],
        *,
        timeout: float,
        on_status: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> Dict[str, Any]:
        policy = payload.get("policy")
        execution_timeout = (
            policy.get("executionTimeout") if isinstance(policy, dict) else None
        )
        try:
            if (
                isinstance(execution_timeout, (int, float))
                and not isinstance(execution_timeout, bool)
                and math.isfinite(execution_timeout)
                and execution_timeout > 0
            ):
                timeout = max(
                    timeout, execution_timeout / 1000 + QUEUE_EXECUTION_HEADROOM_SECONDS
                )
        except OverflowError:
            raise ValueError(
                "execution_timeout is too large for the client timeout"
            ) from None
        patience = Patience(self.first_start, timeout)
        # leave transport headroom for the server to return a pollable job id.
        wait_ms = int(min(90.0, max(1.0, timeout - 1.0)) * 1000)
        if on_status is not None:
            wait_ms = 1000
        data = await self._submit(f"runsync?wait={wait_ms}", payload, timeout)
        return await self.wait(
            data, timeout=timeout, on_status=on_status, patience=patience
        )

    async def status(self, job_id: str) -> Dict[str, Any]:
        return await self._call("GET", f"status/{job_id}")

    async def cancel(self, job_id: str) -> Dict[str, Any]:
        return await self._call("POST", f"cancel/{job_id}")

    async def retry(self, job_id: str) -> Dict[str, Any]:
        return await self._call("POST", f"retry/{job_id}")

    async def stream(self, job_id: str, *, timeout: float) -> AsyncIterator[Any]:
        """yield partial outputs from /stream until the job is terminal.

        the route long-polls (wait=) and drains buffered chunks, so each
        call returns quickly with whatever is available.
        """
        patience = Patience(self.first_start, timeout)
        while True:
            if patience.expired():
                raise TimeoutError(
                    f"job {job_id} stream did not complete within "
                    f"{patience.seconds}s"
                )
            data = await self._call("GET", f"stream/{job_id}")
            await patience.observe(data.get("status"))
            if data.get("status") == "FAILED" or data.get("error"):
                unwrap_job_output(data)
            for chunk in data.get("stream") or []:
                require_json_value(
                    chunk.get("output"), "queue results must be JSON-serializable"
                )
                yield chunk.get("output")
            if data.get("status") in FINAL_STATUSES:
                return

    async def wait(
        self,
        data: Dict[str, Any],
        *,
        timeout: float,
        on_status: Optional[Callable[[Dict[str, Any]], None]] = None,
        patience: Optional[Patience] = None,
    ) -> Dict[str, Any]:
        return await _wait_terminal(
            self.base_url,
            data,
            self._headers(),
            timeout,
            on_status,
            app_name=self._app_name,
            resource_name=self._resource_name,
            patience=patience or Patience(self.first_start, timeout),
        )

    async def http(
        self,
        method: str,
        path: str,
        body: Any = None,
        *,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
    ) -> Any:
        """plain http call through the endpoint's load-balanced url."""
        require_json_value(body, "api request body must be JSON-serializable")
        url = f"{_lb_url(self.lb_url, self._resource_name)}{path}"
        client_timeout = aiohttp.ClientTimeout(total=timeout)
        async with aiohttp.ClientSession(timeout=client_timeout) as session:
            async with session.request(
                method, url, json=body, headers=self._headers()
            ) as resp:
                if resp.status == 404 and self._app_name:
                    raise EndpointNotFound(self._app_name, self._resource_name)
                await raise_for_status(resp)
                text = await resp.text()
        try:
            result = json.loads(text)
        except json.JSONDecodeError:
            return text
        require_json_value(result, "api results must be JSON-serializable")
        return result


class LiveTarget(InvocationTarget):
    """a dev-session live endpoint: source code ships with every request,
    so the worker executes whatever is currently on disk.

    provisioning of the live endpoint itself is owned by the dev session
    (see hips_sonic.apps.dev); this target only speaks to an endpoint id.
    when an event sink is attached, each call gets a dispatch line,
    live worker status/log feed, and a completion line.
    """

    def __init__(
        self,
        endpoint_id: str,
        resource_name: str = "",
        events: Optional[object] = None,
        api=None,
        lb_url: Optional[str] = None,
        stopping: Optional[threading.Event] = None,
        restored: bool = False,
    ):
        self.endpoint_id = endpoint_id
        self.resource_name = resource_name
        self.events = events
        self.api = api
        self.lb_url = lb_url
        self.first_start = None
        if api is not None:
            self.first_start = FirstStart(
                api,
                endpoint_id,
                note=lambda line: emit(events, "task_status", resource_name, line),
                stopping=stopping,
                restored=restored,
            )
        self._client = QueueClient(
            endpoint_id,
            _headers,
            resource_name=resource_name,
            lb_url=lb_url,
            first_start=self.first_start,
        )
        self._source_target: Optional[Any] = None
        self._source_resource: str = ""
        self._source_spec: Optional[ResourceSpec] = None
        # source hash the worker last confirmed; None forces a sync
        self._synced_hash: Optional[str] = None
        self._sync_lock = asyncio.Lock()

    def attach_source(
        self, target: Any, resource: str, spec: Optional[ResourceSpec] = None
    ) -> None:
        """register the object whose module backs this api resource.

        live api endpoints materialize their routes from module source
        pushed over /_runpod/sync (once per source change), keeping dev
        behavior identical to deployed. the spec rides along so the
        worker can install the resource's dependencies before @init.
        """
        self._source_target = target
        self._source_resource = resource
        self._source_spec = spec

    async def _sync_source(self, timeout: float) -> None:
        """push the current module source to the worker if it changed."""
        if self._source_target is None:
            return
        import hashlib

        from .serialization import get_function_source

        async with self._sync_lock:
            source = get_function_source(self._source_target)
            digest = hashlib.sha256(source.encode()).hexdigest()
            if digest == self._synced_hash:
                return
            url = f"{_lb_url(self.lb_url, self.resource_name)}/_runpod/sync"
            payload: Dict[str, Any] = {
                "source": source,
                "resource": self._source_resource,
            }
            if self._source_spec is not None:
                payload["dependencies"] = self._source_spec.dependencies
                payload["system_dependencies"] = self._source_spec.system_dependencies
            await _post_json(url, payload, _headers(), timeout)
            self._synced_hash = digest

    def build_payload(
        self, fn: Callable, spec: ResourceSpec, args: tuple, kwargs: dict
    ) -> Dict[str, Any]:
        from .serialization import get_function_source, require_json_args

        # queue arguments are plain json, the same contract deployed
        # workers serve; non-json arguments fail here in dev exactly as
        # they would against a deployed endpoint
        require_json_args(fn, args, kwargs)
        request = FunctionRequest(
            function_name=fn.__name__,
            function_code=get_function_source(fn),
            args=list(args),
            kwargs=dict(kwargs),
            dependencies=spec.dependencies,
            system_dependencies=spec.system_dependencies,
            accelerate_downloads=spec.accelerate_downloads,
            serialization_format=FORMAT_JSON,
        )
        return {"input": request.to_input()}

    def unwrap(self, data: Dict[str, Any]) -> Any:
        output = unwrap_job_output(data)
        # the live handler is a generator handler, so job output is an
        # aggregated list: one plain response for normal functions,
        # __stream__-marked chunk envelopes for generator functions
        if isinstance(output, list):
            if (
                len(output) == 1
                and isinstance(output[0], dict)
                and not output[0].get("__stream__")
            ):
                return self._unwrap_response(output[0])
            return [self._unwrap_response(o) for o in output]
        return self._unwrap_response(output)

    def _unwrap_response(self, output: Any) -> Any:
        require_json_value(output, "queue results must be JSON-serializable")
        if isinstance(output, dict) and "success" in output:
            from .serialization import unwrap_function_response

            return unwrap_function_response(output)
        return output

    def _monitor(self):
        if self.events is None:
            return None
        from .monitor import WorkerMonitor

        return WorkerMonitor(
            self.endpoint_id,
            self.resource_name,
            self.events,
            api=self.api,
        )

    async def invoke(
        self, payload: Dict[str, Any], *, timeout: float = DEFAULT_TIMEOUT_SECONDS
    ) -> Any:
        import time

        monitor = self._monitor()
        emit(self.events, "dispatch", self.resource_name)
        start = time.monotonic()
        if monitor is not None:
            await monitor.start()
        try:
            data = await self._client.invoke(
                payload,
                timeout=timeout,
                on_status=monitor.on_status if monitor else None,
            )
            result = self.unwrap(data)
        except Exception:
            emit(
                self.events,
                "request_failed",
                self.resource_name,
                time.monotonic() - start,
            )
            raise
        finally:
            if monitor is not None:
                await monitor.stop()
        emit(
            self.events,
            "request_completed",
            self.resource_name,
            time.monotonic() - start,
        )
        return result

    async def submit(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        return await self._client.run(payload)

    async def job_status(self, job_id: str) -> Dict[str, Any]:
        return await self._client.status(job_id)

    async def cancel_job(self, job_id: str) -> Dict[str, Any]:
        return await self._client.cancel(job_id)

    async def retry_job(self, job_id: str) -> Dict[str, Any]:
        return await self._client.retry(job_id)

    async def stream_job(
        self, job_id: str, *, timeout: float = DEFAULT_TIMEOUT_SECONDS
    ) -> AsyncIterator[Any]:
        # live workers stream serialized chunk envelopes through the
        # same /stream route deployed workers use
        stream = self._client.stream(job_id, timeout=timeout)
        try:
            async for chunk in stream:
                yield self._unwrap_response(chunk)
        finally:
            await close_iterator(stream)

    async def wait(
        self,
        job_data: Dict[str, Any],
        *,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
        on_status: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> Any:
        data = await self._client.wait(job_data, timeout=timeout, on_status=on_status)
        return self.unwrap(data)

    async def request(
        self,
        method: str,
        path: str,
        body: Any = None,
        *,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
    ) -> Any:
        import time

        emit(self.events, "dispatch", self.resource_name, f"{method} {path}")
        start = time.monotonic()
        try:
            require_json_value(body, "api request body must be JSON-serializable")

            async def send():
                await self._sync_source(timeout)
                return await self._client.http(method, path, body, timeout=timeout)

            result = await ride_out(self.first_start, send, timeout)
        except Exception:
            emit(
                self.events,
                "request_failed",
                self.resource_name,
                time.monotonic() - start,
            )
            raise
        emit(
            self.events,
            "request_completed",
            self.resource_name,
            time.monotonic() - start,
        )
        return result
