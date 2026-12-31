"""A stand-in for HIPS's API, in process, with no network.

It answers the calls HIPS Sonic makes as HIPS's API host (`/v2` and `/v1`
routes), its queue host and a deployment's load-balanced host answer them,
checks a serverless deployment's settings as HIPS checks them, and records
every call. A fake worker runs each queue job's function.

Both HTTP stacks the SDK uses are covered: aiohttp through aioresponses and
requests through responses, so one model answers both.
"""

from __future__ import annotations

import ast
import base64
import json
import re
import uuid
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Tuple
from urllib.parse import parse_qs, urlsplit

API_BASE = "https://ai.hips.com"
QUEUE_BASE = "https://api.hips.run/v2"
API_HOST = "ai.hips.com"
QUEUE_HOST = "api.hips.run"
KEY = "stand-in-key"

# the top-level settings a serverless deployment takes
SETTINGS = {
    "name",
    "type",
    "image",
    "registry",
    "args",
    "templateId",
    "env",
    "ports",
    "disk",
    "workerType",
    "workerPriority",
    "gpu",
    "workers",
    "idleTimeout",
    "timeout",
    "jobTtl",
    "scaling",
    "flashboot",
    "networkVolumes",
    "volumeMountPath",
    "dataCenterIds",
    "cachedModel",
    "pool",
    "egress",
    "acknowledgements",
    "capacity",
    "loading",
    "mounts",
    "cmd",
    "entrypoint",
}
GPU_SETTINGS = {
    "pools",
    "count",
    "minCudaVersion",
    "allowedCudaVersions",
    "excludedTypes",
    "priority",
}
GPU_PRIORITIES = ("listed", "fastest", "cheapest")
WORKER_SETTINGS = {"min", "max", "idleTimeout", "initTimeout"}
# the worker env names HIPS sets itself, refused in a deployment's env
INJECTED_ENV = {
    "RUNPOD_AI_API_ID",
    "RUNPOD_AI_API_KEY",
    "RUNPOD_CPU_COUNT",
    "RUNPOD_CPU_POD_PODVERSION",
    "RUNPOD_DC_ID",
    "RUNPOD_ENDPOINT_ID",
    "RUNPOD_GPU_COUNT",
    "RUNPOD_MEM_GB",
    "RUNPOD_PING_INTERVAL",
    "RUNPOD_POD_HOSTNAME",
    "RUNPOD_POD_ID",
    "RUNPOD_PROXY_BASE",
    "RUNPOD_WEBHOOK_GET_JOB",
    "RUNPOD_WEBHOOK_PING",
    "RUNPOD_WEBHOOK_POST_OUTPUT",
    "RUNPOD_WEBHOOK_POST_STREAM",
}
# the mount path a read shows for a deployment that named none
UNNAMED_MOUNT_PATH = "/workspace"
# some of the folders a mount path is never in
SYSTEM_FOLDERS = ("etc", "proc", "sys", "dev", "tmp", "usr")
ENV_NAME = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
CUDA = re.compile(r"^1[123]\.[0-9]$")
PORT = re.compile(r"^([0-9]{1,5})/http$")

# a Certified machine holds the first group's GPUs; the second has none.
# HIPS names a type by its id: no table names a type for display.
GPUS = [
    {
        "id": "nvidia-cc120-96g",
        "name": "nvidia-cc120-96g",
        "pool": "BLACKWELL_96",
        "manufacturer": "NVIDIA",
        "memory": 96,
        "secure": True,
        "community": True,
        "maxCount": {"secure": 8, "community": 1},
    },
    {
        "id": "nvidia-cc89-24g",
        "name": "nvidia-cc89-24g",
        "pool": "ADA_24",
        "manufacturer": "NVIDIA",
        "memory": 24,
        "secure": False,
        "community": True,
        "maxCount": {"secure": 0, "community": 1},
    },
]

APPLICATION_JSON = "application/json"
PROBLEM_JSON = "application/problem+json"


class Unreachable(ConnectionError):
    """a host HIPS does not serve: the name does not resolve."""


@dataclass
class Call:
    method: str
    url: str
    host: str
    path: str
    query: Dict[str, str]
    headers: Dict[str, str]
    body: Any
    status: int = 0
    answer: Any = None
    unreachable: bool = False
    override: Optional[Tuple[int, Any]] = None


def _problem(
    status: int, title: str, detail: str, code: Optional[str] = None, errors=None
):
    document: Dict[str, Any] = {"title": title, "status": status, "detail": detail}
    if code:
        document["code"] = code
    if errors:
        document["errors"] = errors
    return status, document, PROBLEM_JSON


NOT_OFFERED = _problem(404, "Not Found", "resource not found", "route_not_offered")
NO_SUCH_ROUTE = (
    404,
    {
        "error": {
            "message": "No such route. See https://hips.com/docs for the API.",
            "type": "not_found_error",
            "param": None,
            "code": "route_not_found",
        }
    },
    APPLICATION_JSON,
)


def _public(job: Dict[str, Any]) -> Dict[str, Any]:
    return {k: v for k, v in job.items() if not k.startswith("_")}


def worker_range(endpoint: Dict[str, Any]) -> Tuple[int, int]:
    """(min, max): max 0 reserves no worker of the workspace's limit."""
    return endpoint["workers"]["min"], endpoint["workers"]["max"]


def _ids() -> Tuple[str, str]:
    """a deployment's public id and the label of its load-balanced host."""
    b32 = base64.b32encode(uuid.uuid4().bytes).decode().lower().rstrip("=")
    return f"dep_{b32}", f"dep-{b32}"


@dataclass
class HipsStandIn:
    """HIPS's API as the SDK sees it, recording each call."""

    key: str = KEY
    gpus: List[Dict[str, Any]] = field(default_factory=lambda: [dict(g) for g in GPUS])
    calls: List[Call] = field(default_factory=list)
    endpoints: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    secrets: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    registries: List[Dict[str, Any]] = field(default_factory=list)
    volumes: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    jobs: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    lb_hosts: Dict[str, str] = field(default_factory=dict)
    # a runsync's wait runs out before its job ends: the job is answered
    # IN_QUEUE and ends at its first status read
    hold_jobs: bool = False
    # how many reads of a new deployment still answer that its image is being
    # copied; no worker takes a call until then
    copy_reads: int = 0
    # what that copy ends as: "ready" or "failed"
    copy_end: str = "ready"
    # a worker takes each job and never finishes it
    hang: bool = False
    # submits still refused as paused after workers were restored
    stale_paused: int = 0
    synced: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    # set by a run that must go on past an answer HIPS gives differently:
    # (call) -> (status, payload) or None, recorded as the call's override
    compat: Optional[Callable[[Call], Optional[Tuple[int, Any]]]] = None

    # ---------------------------------------------------------- dispatch

    def handle(self, method: str, url: str, headers: Dict[str, str], body: Any):
        parts = urlsplit(url)
        call = Call(
            method=method.upper(),
            url=url,
            host=parts.hostname or "",
            path=parts.path,
            query={k: v[-1] for k, v in parse_qs(parts.query).items()},
            headers={k.lower(): v for k, v in (headers or {}).items()},
            body=body,
        )
        self.calls.append(call)
        try:
            status, payload, kind = self._route(call)
        except Unreachable:
            call.unreachable = True
            status, payload, kind = 0, None, None
        call.status, call.answer = status, payload
        if self.compat is not None:
            override = self.compat(call)
            if override is not None:
                call.override = override
                return override[0], override[1], APPLICATION_JSON
        if call.unreachable:
            raise Unreachable(f"Cannot connect to host {call.host}:443")
        return status, payload, kind

    def _route(self, call: Call):
        if call.host == API_HOST:
            if not self._authorized(call):
                return _problem(
                    401,
                    "Unauthorized",
                    "The API key is missing or not valid.",
                    "invalid_api_key",
                )
            return self._api(call)
        if call.host == QUEUE_HOST:
            if not self._authorized(call):
                return _problem(
                    401, "Unauthorized", "The API key is missing or not valid."
                )
            return self._queue(call)
        endpoint_id = self.lb_hosts.get(call.host)
        if endpoint_id is not None:
            if not self._authorized(call):
                return _problem(
                    401, "Unauthorized", "The API key is missing or not valid."
                )
            return self._load_balanced(endpoint_id, call)
        raise Unreachable(call.host)

    def _authorized(self, call: Call) -> bool:
        return call.headers.get("authorization") == f"Bearer {self.key}"

    # -------------------------------------------------------- api host

    def _api(self, call: Call):
        m, p = call.method, call.path.rstrip("/")
        if p == "/v2/catalog/gpus" and m == "GET":
            return 200, {"gpus": self.gpus}, APPLICATION_JSON
        if p == "/v2/serverless":
            if m == "GET":
                return (
                    200,
                    {
                        "endpoints": [_public(e) for e in self.endpoints.values()],
                        "pagination": {"nextCursor": None, "hasNextPage": False},
                    },
                    APPLICATION_JSON,
                )
            if m == "POST":
                return self._create(call.body)
        match = re.fullmatch(r"/v2/serverless/([^/]+)(/workers)?", p)
        if match:
            endpoint = self.endpoints.get(match[1])
            if endpoint is None:
                return _problem(
                    404, "Not Found", "No deployment has that id.", "not_found"
                )
            if match[2]:
                if m == "GET":
                    return (
                        200,
                        {
                            "workers": [],
                            "summary": {
                                "running": 0,
                                "idle": 1,
                                "initializing": 0,
                                "throttled": 0,
                                "unhealthy": 0,
                                "total": 1,
                            },
                            "endpointVersion": endpoint["version"],
                        },
                        APPLICATION_JSON,
                    )
            elif m == "GET":
                self._copy_step(endpoint)
                return 200, _public(endpoint), APPLICATION_JSON
            elif m == "PATCH":
                return self._patch(endpoint, call.body)
            elif m == "DELETE":
                del self.endpoints[match[1]]
                self.lb_hosts = {
                    h: i for h, i in self.lb_hosts.items() if i != match[1]
                }
                return 204, None, None
            return _problem(
                405, "Method Not Allowed", "method not allowed", "method_not_allowed"
            )
        if p == "/v2/network-volumes":
            if m == "GET":
                return (
                    200,
                    {
                        "networkVolumes": list(self.volumes.values()),
                        "pagination": {"nextCursor": None, "hasNextPage": False},
                    },
                    APPLICATION_JSON,
                )
            if m == "POST":
                return self._create_volume(call.body)
        if p == "/v1/secrets":
            if m == "GET":
                items = [
                    {k: v for k, v in s.items() if k != "value"}
                    for s in self.secrets.values()
                ]
                return (
                    200,
                    {
                        "object": "list",
                        "items": items,
                        "has_more": False,
                        "next_cursor": None,
                    },
                    APPLICATION_JSON,
                )
            if m == "POST":
                return self._create_secret(call.body)
        match = re.fullmatch(r"/v1/secrets/([^/]+)", p)
        if match and m == "DELETE":
            if self.secrets.pop(match[1], None) is None:
                return _problem(404, "Not Found", "No secret has that id.", "not_found")
            return (
                200,
                {"id": match[1], "object": "secret", "deleted": True},
                APPLICATION_JSON,
            )
        if p == "/v1/registry-credentials" and m == "GET":
            return (
                200,
                {
                    "object": "list",
                    "items": self.registries,
                    "has_more": False,
                    "next_cursor": None,
                },
                APPLICATION_JSON,
            )
        if p.startswith("/v2/"):
            return NOT_OFFERED
        return NO_SUCH_ROUTE

    # ------------------------------------------------ deployment settings

    def _check(self, body: Any) -> Tuple[List[str], str]:
        """HIPS's refusals of a deployment's settings, as '<param>: <message>'."""
        if not isinstance(body, dict):
            return ["body: The body is a JSON object."], "invalid_deployment"
        errors: List[str] = []
        code = "invalid_deployment"
        for key in body.keys() - SETTINGS:
            errors.append(
                f"{key}: That parameter is not a serverless deployment setting."
            )
        if body.get("workerType") not in (None, "GPU"):
            return ["workerType: HIPS runs workers on GPUs only."], "cpu_not_offered"
        if body.get("type", "QUEUE") not in ("QUEUE", "LOAD_BALANCER"):
            errors.append("type: type is QUEUE or LOAD_BALANCER.")
        image = body.get("image")
        if image is not None:
            host = image.split("/", 1)[0] if "/" in image else ""
            if "." in host and (host.endswith("hips.com") or host.endswith("hips.run")):
                errors.append("image: HIPS's own hosts are not image registries.")
        path = body.get("volumeMountPath")
        if path is not None and path.split("/")[1] in SYSTEM_FOLDERS:
            errors.append(
                f"volumeMountPath: {path} is a system folder. Choose another path."
            )
        gpu = body.get("gpu") or {}
        for key in set(gpu) - GPU_SETTINGS:
            errors.append(
                f"gpu.{key}: That parameter is not a serverless deployment setting."
            )
        pools = gpu.get("pools")
        if pools is not None:
            if not pools or len(pools) > 128:
                errors.append("gpu.pools: gpu.pools has 1 to 128 strings.")
            elif len(set(pools)) != len(pools):
                errors.append(
                    "gpu.pools: gpu.pools entries are distinct and in priority order."
                )
            else:
                offered = {g["pool"] for g in self.gpus if g.get("secure")}
                for pool in pools:
                    if pool not in offered:
                        return [
                            f"gpu.pools: No Certified machine holds a GPU of {pool}."
                        ], "gpu_pool_not_offered"
        if gpu.get("priority") not in (None, *GPU_PRIORITIES):
            errors.append(
                'gpu.priority: gpu.priority is "listed", "fastest", or "cheapest".'
            )
        if gpu.get("minCudaVersion") is not None and not CUDA.match(
            str(gpu["minCudaVersion"])
        ):
            errors.append(
                "gpu.minCudaVersion: A CUDA version is 11.x, 12.x, or 13.x with one minor digit."
            )
        workers = body.get("workers") or {}
        for key in set(workers) - WORKER_SETTINGS:
            errors.append(
                f"workers.{key}: That parameter is not a serverless deployment setting."
            )
        low, high = workers.get("min"), workers.get("max")
        if isinstance(low, int) and isinstance(high, int) and low > high:
            errors.append("workers.min: workers.min is at most workers.max.")
        idle = workers.get("idleTimeout")
        if idle is not None and not 1 <= idle <= 3600:
            errors.append("workers.idleTimeout: workers.idleTimeout is from 1 to 3600.")
        timeout = body.get("timeout")
        if timeout is not None and not 5000 <= timeout <= 604800000:
            errors.append("timeout: timeout is from 5000 to 604800000 ms, or null.")
        scaling = body.get("scaling")
        if scaling is not None:
            kind = scaling.get("type")
            if kind == "REQUEST_COUNT":
                if not 1 <= scaling.get("requestCount", 4) <= 1000:
                    errors.append(
                        "scaling.requestCount: scaling.requestCount is from 1 to 1000."
                    )
            elif kind == "QUEUE_DELAY":
                if not 0.5 <= scaling.get("queueDelay", 4) <= 3600:
                    errors.append(
                        "scaling.queueDelay: scaling.queueDelay is from 0.5 to 3600."
                    )
            else:
                errors.append(
                    "scaling.type: scaling.type is QUEUE_DELAY or REQUEST_COUNT."
                )
            if body.get("type") == "LOAD_BALANCER" and kind != "REQUEST_COUNT":
                errors.append(
                    "scaling.type: A load-balanced deployment scales by REQUEST_COUNT."
                )
        if body.get("flashboot") not in (
            None,
            "OFF",
            "FLASHBOOT",
            "PRIORITY_FLASHBOOT",
        ):
            errors.append(
                "flashboot: flashboot is OFF, FLASHBOOT or PRIORITY_FLASHBOOT."
            )
        # absent is the default; null is refused like any other non-number
        disk = body.get("disk", 5)
        if not isinstance(disk, int) or not 1 <= disk <= 200:
            errors.append("disk: disk is a whole number from 1 to 200.")
        for name in body.get("env") or {}:
            if not ENV_NAME.match(name):
                errors.append(
                    f"env.{name}: An env name is a letter or an underscore, then letters, digits and underscores."
                )
            elif (
                name.startswith("HIPS_") and name != "HIPS_INIT_TIMEOUT"
            ) or name in INJECTED_ENV:
                errors.append(f"env.{name}: HIPS sets {name} itself.")
        for port in body.get("ports") or []:
            match = PORT.match(str(port))
            if not match or not 1 <= int(match[1]) <= 65535:
                errors.append(
                    "ports: Each port is <port>/http with a port from 1 to 65535."
                )
        if body.get("cachedModel") is not None:
            return [
                "cachedModel: Cached models are not offered."
            ], "cached_model_not_offered"
        return errors, code

    def _create(self, body: Any):
        errors, code = self._check(body)
        if not errors and not (body.get("image") or body.get("templateId")):
            errors = ["image is required."]
        if errors:
            return _problem(
                400,
                "Bad Request",
                "The deployment's settings are not valid.",
                code,
                errors,
            )
        endpoint_id, label = _ids()
        endpoint = {
            "id": endpoint_id,
            "name": body.get("name"),
            "type": body.get("type", "QUEUE"),
            "image": body.get("image"),
            "registry": body.get("registry"),
            "args": body.get("args", ""),
            "env": body.get("env") or {},
            "ports": body.get("ports") or [],
            "disk": body.get("disk", 5),
            "workerType": "GPU",
            "gpu": {"priority": "listed", **(body.get("gpu") or {})},
            "workers": {"min": 0, "max": 3, **(body.get("workers") or {})},
            "timeout": body.get("timeout") or 600000,
            "scaling": body.get("scaling") or {"type": "QUEUE_DELAY", "queueDelay": 4},
            "flashboot": body.get("flashboot", "FLASHBOOT"),
            "networkVolumes": body.get("networkVolumes") or [],
            "dataCenterIds": body.get("dataCenterIds") or [],
            "pool": "certified",
            "mounts": {"network": body.get("networkVolumes") or []},
            "volumeMountPath": body.get("volumeMountPath") or UNNAMED_MOUNT_PATH,
            # kept on the record only: a read says the path itself
            "_mount_path_named": bool(body.get("volumeMountPath")),
            "state": "active",
            "version": 1,
            "stopped": False,
            "createdAt": "2026-12-11T00:00:00Z",
            "requestUrls": {
                "base": f"https://{label}.hips.run",
                "queue": f"{QUEUE_BASE}/{endpoint_id}/",
            },
        }
        if self.copy_reads:
            endpoint["imageStatus"] = {
                "state": "preparing",
                "message": "Preparing the image",
            }
            endpoint["_copy_reads"] = self.copy_reads
        self.endpoints[endpoint_id] = endpoint
        self.lb_hosts[f"{label}.hips.run"] = endpoint_id
        return 200, _public(endpoint), APPLICATION_JSON

    def _copy_step(self, endpoint: Dict[str, Any]) -> None:
        if not endpoint.get("_copy_reads"):
            return
        endpoint["_copy_reads"] -= 1
        if endpoint["_copy_reads"]:
            return
        if self.copy_end == "failed":
            endpoint["imageStatus"] = {
                "state": "failed",
                "message": "HIPS could not copy the image",
            }
        else:
            del endpoint["imageStatus"]

    def _taken(self, job: Dict[str, Any]) -> None:
        """a worker takes a waiting job, once one can start."""
        endpoint = self.endpoints[job["_endpoint"]]
        if "_done" not in job or "imageStatus" in endpoint:
            return
        if self.hang:
            job["status"] = "IN_PROGRESS"
        else:
            job.update(job.pop("_done"))

    def _patch(self, endpoint: Dict[str, Any], body: Any):
        if not isinstance(body, dict):
            return _problem(
                400, "Bad Request", "The patch is an object.", "invalid_deployment"
            )
        # HIPS takes one settings group per PATCH
        if len(body) != 1:
            return _problem(
                400,
                "Bad Request",
                "The deployment's settings are not valid.",
                "invalid_deployment",
                [
                    "body: Send exactly one settings group per PATCH; env replaces the whole map."
                ],
            )
        merged = dict(endpoint)
        for key, value in body.items():
            if key in ("gpu", "workers", "scaling", "egress") and isinstance(
                value, dict
            ):
                merged[key] = {**(endpoint.get(key) or {}), **value}
            else:
                merged[key] = value
        if merged.get("timeout") is None:
            merged["timeout"] = 600000
        if "volumeMountPath" in body:
            merged["_mount_path_named"] = bool(body["volumeMountPath"])
            merged["volumeMountPath"] = body["volumeMountPath"] or UNNAMED_MOUNT_PATH
        snapshot = {k: v for k, v in merged.items() if k in SETTINGS | body.keys()}
        errors, code = self._check(snapshot)
        if errors:
            return _problem(
                400,
                "Bad Request",
                "The deployment's settings are not valid.",
                code,
                errors,
            )
        merged["version"] = endpoint["version"] + 1
        endpoint.clear()
        endpoint.update(merged)
        return 200, _public(endpoint), APPLICATION_JSON

    def _create_volume(self, body: Any):
        if not isinstance(body, dict) or set(body) - {
            "name",
            "size",
            "dataCenter",
            "type",
        }:
            return _problem(
                400,
                "Bad Request",
                "That is not a field of a network volume.",
                "invalid_volume",
            )
        name = str(body.get("name") or "").strip()
        size = body.get("size")
        if not 1 <= len(name) <= 64 or not name.isprintable():
            return _problem(
                400,
                "Bad Request",
                "name is 1 to 64 characters.",
                "invalid_volume",
            )
        if type(size) is not int or not 1 <= size <= 4096:
            return _problem(
                400,
                "Bad Request",
                "size is from 1 to 4096 GB.",
                "invalid_volume",
            )
        if body.get("type") not in (None, "STANDARD"):
            return _problem(
                400,
                "Bad Request",
                "HIPS offers the STANDARD type.",
                "volume_type_not_offered",
            )
        if body.get("dataCenter") != "eu":
            return _problem(
                400,
                "Bad Request",
                "Volumes are offered in eu.",
                "data_center_not_offered",
            )
        volume_id = "nv_" + uuid.uuid4().hex[:24]
        volume = {
            "id": volume_id,
            "name": body["name"],
            "size": body["size"],
            "dataCenter": "eu",
            "type": "STANDARD",
            "state": "available",
            "bytesUsed": 0,
            "createdAt": "2026-12-11T00:00:00Z",
        }
        self.volumes[volume_id] = volume
        return 200, volume, APPLICATION_JSON

    def add_volume(self, name: str, data_center: str = "eu") -> Dict[str, Any]:
        _, volume, _ = self._create_volume(
            {"name": name, "size": 10, "dataCenter": data_center}
        )
        return volume

    def _create_secret(self, body: Any):
        if not isinstance(body, dict) or set(body) - {"name", "value", "description"}:
            return _problem(400, "Bad Request", "unknown field", "invalid_secret")
        secret_id = "sec_" + uuid.uuid4().hex[:24]
        secret = {
            "id": secret_id,
            "object": "secret",
            "name": body["name"],
            "description": body.get("description"),
            "version": 1,
            "createdAt": "2026-12-11T00:00:00Z",
            "value": body["value"],
        }
        self.secrets[secret_id] = secret
        return 201, {k: v for k, v in secret.items() if k != "value"}, APPLICATION_JSON

    def add_secret(self, name: str) -> None:
        self._create_secret({"name": name, "value": "not-a-real-value"})

    # ------------------------------------------------------ queue host

    def _queue(self, call: Call):
        match = re.fullmatch(
            r"/v2/([^/]+)/(run|runsync|status|stream|cancel|purge-queue)(?:/([^/]+))?",
            call.path,
        )
        if not match:
            return _problem(404, "Not Found", "resource not found")
        endpoint = self.endpoints.get(match[1])
        if endpoint is None:
            return _problem(404, "Not Found", "No deployment has that id.")
        verb = match[2]
        if verb == "purge-queue":
            waiting = [
                job_id
                for job_id, job in self.jobs.items()
                if job["_endpoint"] == match[1] and job["status"] == "IN_QUEUE"
            ]
            for job_id in waiting:
                del self.jobs[job_id]
            answer = {"removed": len(waiting), "status": "completed"}
            return 200, answer, APPLICATION_JSON
        if verb in ("run", "runsync"):
            if call.method != "POST":
                return _problem(405, "Method Not Allowed", "method not allowed")
            if verb == "runsync" and "wait" in call.query:
                wait = int(call.query["wait"])
                if not 1000 <= wait <= 570000:
                    return _problem(
                        400, "Bad Request", "wait is outside 1000 to 570000 ms"
                    )
            if endpoint["workers"]["max"] == 0 or self.stale_paused:
                self.stale_paused = max(0, self.stale_paused - 1)
                return _problem(
                    409,
                    "Conflict",
                    "The endpoint is paused: it is stopped or its maximum "
                    "workers is 0, so no job was queued.",
                    "ENDPOINT_PAUSED",
                )
            job_id = str(uuid.uuid4())
            job = {
                "delayTime": 1,
                "error": None,
                "executionTime": 1,
                "id": job_id,
                "output": None,
                "retries": 0,
                "status": "IN_QUEUE",
            }
            job["_endpoint"] = match[1]
            job["_done"] = self._work((call.body or {}).get("input"))
            if verb == "runsync" and not self.hold_jobs:
                self._taken(job)
            self.jobs[job_id] = job
            if verb == "run":
                return 200, {"id": job_id, "status": "IN_QUEUE"}, APPLICATION_JSON
            return 200, _public(job), APPLICATION_JSON
        job = self.jobs.get(match[3] or "")
        if job is None:
            return _problem(404, "Not Found", "No job has that id.")
        self._taken(job)
        return 200, _public(job), APPLICATION_JSON

    def _work(self, request: Any) -> Dict[str, Any]:
        """the fake worker: run the named function from the shipped module."""
        try:
            tree = ast.parse(request["function_code"])
            fn = next(
                node
                for node in tree.body
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                and node.name == request["function_name"]
            )
            fn.decorator_list = []
            namespace: Dict[str, Any] = {}
            exec(
                compile(ast.Module(body=[fn], type_ignores=[]), "<job>", "exec"),
                namespace,
            )
            result = namespace[fn.name](
                *request.get("args", []), **request.get("kwargs", {})
            )
        except Exception as exc:  # noqa: BLE001 - a worker reports the failure
            return {"status": "FAILED", "error": repr(exc)}
        return {
            "status": "COMPLETED",
            "output": [{"success": True, "json_result": result}],
        }

    # ---------------------------------------------- load-balanced host

    def _load_balanced(self, endpoint_id: str, call: Call):
        endpoint = self.endpoints[endpoint_id]
        if "imageStatus" in endpoint or endpoint["workers"]["max"] == 0:
            return 400, {"error": "no workers available"}, APPLICATION_JSON
        if call.path == "/_runpod/sync" and call.method == "POST":
            self.synced[endpoint_id] = call.body
            return 200, {"ok": True}, APPLICATION_JSON
        return (
            200,
            {"endpoint": endpoint_id, "path": call.path, "body": call.body},
            APPLICATION_JSON,
        )

    # --------------------------------------------------------- helpers

    def calls_to(self, method: str, url_prefix: str) -> List[Call]:
        return [
            c
            for c in self.calls
            if c.method == method and c.url.split("?", 1)[0].startswith(url_prefix)
        ]


# ------------------------------------------------------------- mocks


class _Content:
    """the part of aiohttp's StreamReader the SDK reads."""

    def __init__(self, body: bytes):
        self._body = body

    async def read(self, n: int = -1) -> bytes:
        return self._body if n < 0 else self._body[:n]

    async def readexactly(self, n: int) -> bytes:
        import asyncio

        if len(self._body) < n:
            raise asyncio.IncompleteReadError(self._body, n)
        return self._body[:n]


class _AioResponse:
    """a finished aiohttp response holding the stand-in's answer."""

    def __init__(
        self, method: str, url, status: int, body: bytes, headers: Dict[str, str]
    ):
        import aiohttp
        from multidict import CIMultiDict, CIMultiDictProxy

        self.method = method
        self.url = url
        self.status = status
        self.reason = "OK" if status < 400 else "Error"
        self.ok = status < 400
        self.headers = CIMultiDictProxy(CIMultiDict(headers))
        self.content_type = headers.get("Content-Type", "application/octet-stream")
        self.history = ()
        self.content = _Content(body)
        self.request_info = aiohttp.RequestInfo(
            url=url,
            method=method,
            headers=CIMultiDictProxy(CIMultiDict()),
            real_url=url,
        )
        self._body = body

    async def read(self) -> bytes:
        return self._body

    async def text(self, encoding: Optional[str] = None, errors: str = "strict") -> str:
        return self._body.decode(encoding or "utf-8", errors)

    async def json(self, *, loads=json.loads, **_: Any) -> Any:
        return loads(self._body.decode()) if self._body else None

    def raise_for_status(self) -> None:
        import aiohttp

        if self.status >= 400:
            raise aiohttp.ClientResponseError(
                self.request_info,
                (),
                status=self.status,
                message=self.reason,
                headers=self.headers,
            )

    def release(self) -> None:
        pass

    def close(self) -> None:
        pass

    async def wait_for_close(self) -> None:
        pass

    async def __aenter__(self) -> "_AioResponse":
        return self

    async def __aexit__(self, *exc_info: Any) -> None:
        pass


def _decode(data: Any) -> Any:
    if data is None or isinstance(data, (dict, list)):
        return data
    try:
        return json.loads(data)
    except (TypeError, ValueError):
        return data


def install(standin: HipsStandIn, monkeypatch, requests_mock) -> None:
    """route every request of both HTTP stacks to the stand-in.

    aiohttp: ClientSession._request answers from the stand-in, so every
    session.request/get/post (awaited or as a context manager) gets a
    finished response. requests: the responses library.
    """
    import aiohttp
    import requests
    from yarl import URL

    async def fake_request(
        session,
        method,
        str_or_url,
        *,
        params=None,
        data=None,
        json=None,
        headers=None,
        **_,
    ):
        url = URL(str(str_or_url))
        if params:
            url = url.update_query({k: str(v) for k, v in dict(params).items()})
        sent = {**dict(session.headers), **dict(headers or {})}
        body = json if json is not None else _decode(data)
        try:
            status, payload, kind = standin.handle(method, str(url), sent, body)
        except Unreachable as exc:
            raise aiohttp.ClientConnectionError(str(exc)) from None
        raw = b"" if payload is None else _json_bytes(payload)
        return _AioResponse(
            method, url, status, raw, {"Content-Type": kind} if kind else {}
        )

    monkeypatch.setattr(aiohttp.ClientSession, "_request", fake_request)

    def requests_callback(request):
        try:
            status, payload, kind = standin.handle(
                request.method,
                request.url,
                dict(request.headers),
                _decode(request.body),
            )
        except Unreachable as exc:
            raise requests.ConnectionError(str(exc)) from None
        headers = {"Content-Type": kind} if kind else {}
        return status, headers, "" if payload is None else json_text(payload)

    pattern = re.compile(r"^https://.*$")
    for method in ("GET", "POST", "PATCH", "PUT", "DELETE"):
        requests_mock.add_callback(method, pattern, callback=requests_callback)


def json_text(payload: Any) -> str:
    return json.dumps(payload)


def _json_bytes(payload: Any) -> bytes:
    return json.dumps(payload).encode()
