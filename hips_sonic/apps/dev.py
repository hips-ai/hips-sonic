"""dev session: the live endpoints of `hips-sonic dev`.

lifecycle: get-or-create endpoints named dev-{app}-{resource} on HIPS's
GPU runtime images, run the local entrypoint, and leave each endpoint with
no workers on exit (deleted with `remove`), so the next run reuses it and
its copied image. the api is the only source of truth; nothing is persisted
locally.

a dev worker holds no key of the developer's: its template carries the
session's markers and the resource's own env, nothing else.
"""

import asyncio
import logging
import os as _os
import threading
from typing import Dict, List, Optional, Set, Union

from .api import AppsApiClient
from .app import App
from .errors import AppError
from .gpu import needs_gpu_catalog
from .handles import ApiHandle, FunctionHandle
from .shim import runtime_launcher
from .spec import ResourceKind, ResourceSpec
from .targets import LiveTarget, QueueClient, _headers
from .utils.events import emit
from .utils.names import dev_endpoint_name

log = logging.getLogger(__name__)


def _comparable(payload: Dict) -> Dict:
    """payload normalized for change detection.

    the generation env is bumped on every refresh by design; strip it so
    only real configuration differences count.
    """
    import copy

    clean = copy.deepcopy(payload)
    clean.pop("id", None)
    template = clean.get("template") or {}
    template["env"] = [
        e for e in template.get("env") or [] if e.get("key") != GENERATION_ENV
    ]
    return clean


def _changed_fields(old: Dict, new: Dict) -> List[str]:
    """human-readable names of top-level payload fields that differ."""
    fields = []
    for key in sorted(set(old) | set(new)):
        if old.get(key) == new.get(key):
            continue
        if key == "template":
            t_old, t_new = old.get(key) or {}, new.get(key) or {}
            for sub in sorted(set(t_old) | set(t_new)):
                if t_old.get(sub) != t_new.get(sub):
                    fields.append("image" if sub == "imageName" else sub)
        else:
            fields.append(key)
    return fields


def _image_for(spec: ResourceSpec) -> str:
    """dev worker image: custom image, env override, or the builtin
    runtime image matched to the local python (dev requests carry
    pickled source, so client and worker versions should align)."""

    if spec.image:
        return spec.image

    override = _os.getenv("HIPS_SONIC_DEV_IMAGE")
    if override:
        return override

    from .images import image_for_spec, local_python_version

    return image_for_spec(spec, python_version=local_python_version())


def _render_env(env):
    from .secret import render_env

    return render_env(env)


def _lb_url(endpoint: Dict) -> Optional[str]:
    """the load-balanced url HIPS answered for an endpoint, if any."""
    urls = endpoint.get("requestUrls")
    base = urls.get("base") if isinstance(urls, dict) else None
    return base if isinstance(base, str) and base else None


# template env var bumped on refresh; env is a version-triggering template
# property, so changing it recreates all workers server-side
GENERATION_ENV = "RUNPOD_DEV_GENERATION"
# sent with every update: clears what an earlier spec set and this one lacks
_CLEARED = {"locations": "", "flashBootType": "OFF", "gpuPriority": "listed"}
# the container disk HIPS gives an endpoint created with none
DEFAULT_DISK_GB = 5


def _update_input(payload: Dict) -> Dict:
    """the payload as an update of an endpoint an earlier spec saved.

    only what the body holds is changed, so what this spec leaves unset is
    sent as its default.
    """
    template = {
        "containerDiskInGb": DEFAULT_DISK_GB,
        # null clears a registry credential
        "containerRegistryAuthId": None,
        **payload["template"],
    }
    return {**_CLEARED, **payload, "template": template}


def _endpoint_type(payload: Dict) -> str:
    return "LOAD_BALANCER" if payload.get("type") == "LB" else "QUEUE"


def _must_replace(image: Optional[str], kind: str, payload: Dict) -> bool:
    """whether an endpoint cannot take this config: another image (which is
    copied anew) or a change between queue and load-balanced."""
    if image and image != payload["template"]["imageName"]:
        return True
    return kind != _endpoint_type(payload)


async def release_endpoint(api: AppsApiClient, endpoint_id: str) -> None:
    """keep an endpoint with no workers: nothing runs and none are reserved."""
    try:
        await QueueClient(endpoint_id, _headers).purge()
    except Exception as exc:  # noqa: BLE001 - scaling down matters more
        log.debug("no queue to purge on %s: %s", endpoint_id, exc)
    await api.save_endpoint({"id": endpoint_id, "workersMin": 0, "workersMax": 0})


def _endpoint_input(
    app: App,
    spec: ResourceSpec,
    generation: int = 1,
    *,
    pool_members: Optional[Dict[str, Set[str]]] = None,
) -> Dict:
    """build a live endpoint payload with an atomically bound container config."""

    spec.validate()
    resource_env = _render_env(spec.env)
    resource_env["RUNPOD_DEV_RESOURCE"] = spec.name
    if spec.kind is ResourceKind.API:
        resource_env["PORT"] = "80"
        resource_env["PORT_HEALTH"] = "80"

    payload: Dict = {
        "name": dev_endpoint_name(app.name, spec.name),
        "workersMin": spec.workers[0],
        "workersMax": spec.workers[1],
        "idleTimeout": spec.idle_timeout,
        "scalerType": spec.effective_scaler_type,
        "scalerValue": spec.scaler_value,
        "executionTimeoutMs": spec.execution_timeout_ms,
        "template": {
            "imageName": _image_for(spec),
            "dockerArgs": "",
            "env": [
                {"key": GENERATION_ENV, "value": str(generation)},
                # the dev-session marker; no credential goes with it, so a
                # dev worker cannot call another resource (a later version
                # brings credentials scoped to the app)
                {"key": "RUNPOD_DEV_APP", "value": app.name},
                *(
                    [
                        {
                            "key": "RUNPOD_MAX_CONCURRENCY",
                            "value": str(spec.max_concurrency),
                        }
                    ]
                    if spec.max_concurrency > 1
                    else []
                ),
                *({"key": k, "value": v} for k, v in resource_env.items()),
            ],
        },
    }

    # with none set HIPS gives a new endpoint its default
    if spec.container_disk_gb:
        payload["template"]["containerDiskInGb"] = spec.container_disk_gb
    if spec.flashboot:
        payload["flashBootType"] = "FLASHBOOT"

    if spec.image:
        # custom images start the runtime they carry
        payload["template"]["env"].append(
            {"key": "RUNPOD_RUNTIME_KIND", "value": spec.kind.value}
        )
        payload["template"]["dockerArgs"] = runtime_launcher(spec.kind.value)
    if spec.kind is ResourceKind.API:
        payload["type"] = "LB"
        payload["template"]["ports"] = "80/http"
    if spec.datacenter:
        payload["locations"] = ",".join(spec.datacenter)
    from .gpu import gpu_ids_value, needs_gpu_catalog

    payload["gpuIds"] = gpu_ids_value(spec.gpu, pool_members=pool_members)
    payload["gpuCount"] = spec.gpu_count
    # who names no gpu is not given the dearest one first
    priority = spec.gpu_priority
    if not priority and needs_gpu_catalog(spec.gpu):
        priority = "cheapest"
    if priority:
        payload["gpuPriority"] = priority
    payload["minCudaVersion"] = spec.effective_min_cuda_version
    return payload


class DevSession:
    """owns the live endpoints for one `hips-sonic dev` invocation.

    lifecycle: adopt-or-create by name on start, reconcile on refresh
    (config updates + a generation bump that recreates workers so every
    request after a code change runs fully fresh), keep with no workers on
    stop, or delete with `remove`.

    `events`, when provided, receives lifecycle callbacks:
    provisioning(name, kind, hardware), adopted(name, id),
    replacing(name), ready(name, id), deleted(name), kept(name).

    `guard`, when provided, releases the endpoints if this process dies
    without stopping (see hips_sonic.apps.guard).
    """

    def __init__(
        self,
        apps: List[App],
        api: Optional[AppsApiClient] = None,
        events: Optional[object] = None,
        *,
        remove: bool = False,
        guard: Optional[object] = None,
    ):
        self.apps = apps
        self.api = api or AppsApiClient()
        self.generation = 1
        self.events = events
        self.remove = remove
        self.guard = guard
        # set once the session is stopping: waits for a first start end
        self.stopping = threading.Event()
        # endpoint name -> id for everything this session owns
        self._endpoints: Dict[str, str] = {}
        self._resource_names: Dict[str, str] = {}
        # endpoint name -> comparable payload, for refresh diffing
        self._payloads: Dict[str, Dict] = {}
        # volumes resolve once per session (placement is stable)
        self._volume_resolver = None

    def _emit(self, event: str, *args) -> None:
        emit(self.events, event, *args)

    async def _attach_volumes(self, payload: Dict, spec, app) -> None:
        """resolve the resource's volumes and registry auth onto a
        dev endpoint payload."""
        from .registry import resolve_registry_auth
        from .volume import VolumeResolver, attach_endpoint_volumes

        if spec.registry_auth:
            auth_id = await resolve_registry_auth(spec.registry_auth, api=self.api)
            payload["template"]["containerRegistryAuthId"] = auth_id
        if self._volume_resolver is None:
            self._volume_resolver = VolumeResolver(self.api, events=self.events)
        await attach_endpoint_volumes(payload, spec, self._volume_resolver, app)

    @property
    def _endpoint_ids(self) -> List[str]:
        return list(self._endpoints.values())

    def _provisionable(self, app: App) -> List[Union[FunctionHandle, ApiHandle]]:
        """endpoints only; tasks have no standing infra to manage."""
        return [
            h
            for h in app.resources.values()
            if h.spec.kind in (ResourceKind.QUEUE, ResourceKind.API)
        ]

    async def start(self) -> None:
        """provision (or adopt) a live endpoint per queue/api resource and
        register the targets on each app."""
        self._emit("session_starting")
        from .secret import secret_names, validate_secrets

        referenced = [
            name
            for app in self.apps
            for handle in app.resources.values()
            for name in secret_names(handle.spec.env)
        ]
        await validate_secrets(referenced, api=self.api)
        from .volume import VolumeResolver

        self._volume_resolver = VolumeResolver(self.api, events=self.events)
        await self._volume_resolver.preflight(
            [handle.spec for app in self.apps for handle in app.resources.values()]
        )
        for app in self.apps:
            # task targets read the sink off the app at resolve time
            app._dev_events = self.events
        existing = {e["name"]: e for e in await self.api.list_my_endpoints()}
        if self.guard is not None:
            # named before any create or update, so a crash releases them
            for app in self.apps:
                for handle in self._provisionable(app):
                    self.guard.watch(dev_endpoint_name(app.name, handle.spec.name))

        for app in self.apps:
            for handle in self._provisionable(app):
                spec = handle.spec
                name = dev_endpoint_name(app.name, spec.name)
                found = existing.get(name)
                if found:
                    self._endpoints[name] = found["id"]
                    self._resource_names[name] = spec.name
                spec.validate()
                members = None
                if needs_gpu_catalog(spec.gpu):
                    members = await self.api.gpu_pool_members()
                payload = _endpoint_input(
                    app, spec, self.generation, pool_members=members or {}
                )
                await self._attach_volumes(payload, spec, app)

                hardware = ",".join(spec.gpu or ["any"])
                if found and (
                    _must_replace(
                        found.get("image"),
                        found.get("type") or _endpoint_type(payload),
                        payload,
                    )
                    # a failed copy stays failed; a new endpoint copies again
                    or (found.get("imageStatus") or {}).get("state") == "failed"
                ):
                    self._emit("replacing", spec.name)
                    await self.api.delete_endpoint(found["id"])
                    del self._endpoints[name]
                    del self._resource_names[name]
                    found = None
                restored = bool(found) and (found.get("workers") or {}).get("max") == 0
                if found:
                    # adopt: reconcile the kept endpoint to the current
                    # spec instead of creating a duplicate
                    self._emit("adopted", spec.name, found["id"])
                    result = await self.api.save_endpoint(
                        {**_update_input(payload), "id": found["id"]}
                    )
                    endpoint_id = result["id"]
                    log.info("adopted dev endpoint %s (%s)", name, endpoint_id)
                else:
                    self._emit("provisioning", spec.name, spec.kind.value, hardware)
                    result = await self._create_tracked(name, spec.name, payload)
                    endpoint_id = result["id"]
                    log.info("provisioned dev endpoint %s (%s)", name, endpoint_id)

                self._endpoints[name] = endpoint_id
                self._resource_names[name] = spec.name
                self._emit("ready", spec.name, endpoint_id)
                self._payloads[name] = _comparable(payload)
                app._dev_targets[spec.name] = LiveTarget(
                    endpoint_id,
                    spec.name,
                    events=self.events,
                    api=self.api,
                    lb_url=_lb_url(result),
                    stopping=self.stopping,
                    restored=restored,
                )

        self._emit("session_started")

    async def refresh(self, apps: List[App]) -> None:
        """reconcile endpoints against a re-scanned set of apps.

        every surviving endpoint gets the new config plus a bumped
        generation env var; env is a version-triggering template
        property, so the platform recreates all workers and subsequent
        requests execute in fresh processes. added resources are
        provisioned, removed ones deleted."""

        from .volume import VolumeResolver

        if self._volume_resolver is None:
            self._volume_resolver = VolumeResolver(self.api, events=self.events)
        await self._volume_resolver.preflight(
            [handle.spec for app in apps for handle in app.resources.values()]
        )
        self.generation += 1
        self.apps = apps
        for app in apps:
            # re-scanned apps are fresh instances; re-attach the sink
            # so task lifecycle events keep rendering after reloads
            app._dev_events = self.events

        desired: Dict[str, tuple] = {}
        for app in apps:
            for handle in self._provisionable(app):
                name = dev_endpoint_name(app.name, handle.spec.name)
                desired[name] = (app, handle)

        # delete endpoints whose resources disappeared
        failures = []
        for name in list(self._endpoints):
            if name not in desired:
                endpoint_id = self._endpoints[name]
                resource = self._resource_names[name]
                try:
                    await self.api.delete_endpoint(endpoint_id)
                except Exception as exc:
                    failures.append(f"{resource} ({endpoint_id}): {exc}")
                    self._emit("delete_failed", resource)
                    log.warning("failed to delete %s (%s): %s", name, endpoint_id, exc)
                else:
                    del self._endpoints[name]
                    del self._resource_names[name]
                    self._payloads.pop(name, None)
                    self._emit("resource_removed", resource)
                    log.info("deleted removed dev endpoint %s", name)

        if failures:
            raise AppError("dev cleanup incomplete: " + "; ".join(failures))

        # update survivors (config + generation bump) and create additions
        for name, (app, handle) in desired.items():
            handle.spec.validate()
            members = None
            if needs_gpu_catalog(handle.spec.gpu):
                members = await self.api.gpu_pool_members()
            payload = _endpoint_input(
                app, handle.spec, self.generation, pool_members=members or {}
            )
            await self._attach_volumes(payload, handle.spec, app)

            if self.guard is not None:
                self.guard.watch(name)
            existing_id = self._endpoints.get(name)
            comparable = _comparable(payload)
            previous = self._payloads.get(name)

            if (
                existing_id
                and previous
                and _must_replace(
                    previous["template"]["imageName"],
                    _endpoint_type(previous),
                    payload,
                )
            ):
                self._emit("replacing", handle.spec.name)
                await self.api.delete_endpoint(existing_id)
                del self._endpoints[name]
                del self._resource_names[name]
                existing_id = None

            if existing_id:
                payload["id"] = existing_id
                result = await self.api.save_endpoint(_update_input(payload))
            else:
                result = await self._create_tracked(name, handle.spec.name, payload)
            endpoint_id = result["id"]

            self._endpoints[name] = endpoint_id
            self._resource_names[name] = handle.spec.name
            self._payloads[name] = comparable
            app._dev_targets[handle.spec.name] = LiveTarget(
                endpoint_id,
                handle.spec.name,
                events=self.events,
                api=self.api,
                lb_url=_lb_url(result),
                stopping=self.stopping,
            )

            spec = handle.spec
            hardware = ",".join(spec.gpu or ["any"])

            if previous is None:
                self._emit("resource_added", spec.name, spec.kind.value, hardware)
            elif previous != comparable:
                self._emit(
                    "resource_changed",
                    spec.name,
                    _changed_fields(previous, comparable),
                )

            log.info(
                "refreshed dev endpoint %s (%s, generation %d)",
                name,
                endpoint_id,
                self.generation,
            )

    async def _create_tracked(self, name: str, resource: str, payload: Dict) -> Dict:
        """create an endpoint, recording it even if the session is
        canceled mid-request, so teardown releases it."""
        create = asyncio.ensure_future(self.api.save_endpoint(payload))
        try:
            return await asyncio.shield(create)
        except asyncio.CancelledError:
            await self._record_late_create(create, name, resource)
            raise

    async def _record_late_create(
        self, create: "asyncio.Future[Dict]", name: str, resource: str
    ) -> None:
        """wait for a create the session was canceled during, and record
        the endpoint it made."""
        try:
            result = await create
        except Exception:  # noqa: BLE001 - the create failed; nothing to track
            return
        self._endpoints[name] = result["id"]
        self._resource_names[name] = resource

    async def _let_go(self, name: str, endpoint_id: str) -> bool:
        """keep an endpoint with no workers, or delete it. true when deleted."""
        if not self.remove:
            try:
                await release_endpoint(self.api, endpoint_id)
                return False
            except Exception as exc:  # noqa: BLE001 - never leave workers
                log.warning("could not keep %s, deleting it: %s", name, exc)
        await self.api.delete_endpoint(endpoint_id)
        return True

    async def stop(self, events: Optional[object] = None) -> None:
        """release every endpoint this session owns: kept with no workers,
        or deleted with `remove`.

        events, when given, overrides the session sink for teardown
        rendering: cleanup_started(total), deleting(name), deleted(name),
        kept(name), delete_failed(name).
        """
        self.stopping.set()
        sink = events if events is not None else self.events

        pending = list(self._endpoints.items())
        failures = []
        emit(sink, "cleanup_started", len(pending))
        for name, endpoint_id in pending:
            resource = self._resource_names[name]
            emit(sink, "deleting", resource)
            try:
                deleted = await self._let_go(name, endpoint_id)
            except Exception as exc:
                failures.append(f"{resource} ({endpoint_id}): {exc}")
                emit(sink, "delete_failed", resource)
                log.warning("failed to delete dev endpoint %s: %s", endpoint_id, exc)
            else:
                del self._endpoints[name]
                del self._resource_names[name]
                self._payloads.pop(name, None)
                emit(sink, "deleted" if deleted else "kept", resource)
                log.info("released dev endpoint %s (%s)", name, endpoint_id)
        for app in self.apps:
            app._dev_targets.clear()
            app._dev_events = None
        if failures:
            raise AppError("dev cleanup incomplete: " + "; ".join(failures))
        if self.guard is not None:
            self.guard.done()

    async def __aenter__(self) -> "DevSession":
        try:
            await self.start()
        except BaseException:
            await self.stop()
            raise
        return self

    async def __aexit__(self, *exc_info) -> None:
        await self.stop()
