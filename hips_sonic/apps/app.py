"""the App registry: where a project declares its resources.

    import hips_sonic
    from hips_sonic import App, GpuGroup

    app = App("my-app")

    @app.queue(name="transcribe", gpu=GpuGroup.BLACKWELL_96)
    async def transcribe(audio_url: str): ...

`hips-sonic dev` imports project modules, collects App instances from the
module-level registry, and runs each app's resources on temporary
endpoints. apps hold no persistent local state.
"""

import os
import sys
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Tuple, Union

from .context import Context, current_context
from .errors import (
    CPU_REFUSED,
    DEPLOY_LATER,
    NESTED_LATER,
    TASK_REFUSED,
    EndpointNotFound,
    InvalidResourceError,
    NotOffered,
)
from .gpu import GpuLike
from .handles import ApiHandle, FunctionHandle
from .spec import (
    DEFAULT_SCALER_VALUE,
    ResourceKind,
    ResourceSpec,
)
from .targets import InvocationTarget
from .volume import Volume

DEFAULT_ENV = "default"

_REGISTRY: List["App"] = []


def get_registered_apps() -> List["App"]:
    """all App instances created in this process."""
    return list(_REGISTRY)


def _clear_registry() -> None:
    """testing only."""
    _REGISTRY.clear()


def _restore_registry(apps: List["App"]) -> None:
    """restore the registry from a discovery snapshot."""
    _REGISTRY[:] = apps


class App:
    """a named collection of deployable resources."""

    def __init__(self, name: str, *, env: str = DEFAULT_ENV):
        if not name or not isinstance(name, str):
            raise InvalidResourceError("App name must be a non-empty string")
        self.name = name
        self.env = env
        self._source_file = Path(sys._getframe(1).f_code.co_filename).resolve()
        self._resources: Dict[str, Union[FunctionHandle, ApiHandle]] = {}
        self._dev_events: Optional[object] = None
        self._dev_targets: Dict[str, InvocationTarget] = {}
        _REGISTRY.append(self)

    @property
    def resources(self) -> Dict[str, Union[FunctionHandle, ApiHandle]]:
        return dict(self._resources)

    def _register(self, name: str, handle: Union[FunctionHandle, ApiHandle]) -> None:
        if name in self._resources:
            raise InvalidResourceError(
                f"duplicate resource name '{name}' in app '{self.name}'"
            )
        self._resources[name] = handle

    def queue(
        self,
        *,
        name: Optional[str] = None,
        gpu: Optional[Union[GpuLike, List[GpuLike]]] = None,
        cpu: Optional[Union[str, List[str]]] = None,
        gpu_count: int = 1,
        gpu_priority: Optional[str] = None,
        workers: Union[int, Tuple[int, int], None] = None,
        idle_timeout: int = 60,
        dependencies: Optional[List[str]] = None,
        system_dependencies: Optional[List[str]] = None,
        mounts: Optional[Mapping[str, Volume]] = None,
        env: Optional[Dict[str, Any]] = None,
        datacenter: Optional[Union[str, List[str]]] = None,
        image: Optional[str] = None,
        registry_auth: Optional[str] = None,
        model: Optional[Any] = None,
        max_concurrency: int = 1,
        execution_timeout_ms: int = 0,
        flashboot: bool = True,
        scaler_type: Optional[str] = None,
        scaler_value: int = DEFAULT_SCALER_VALUE,
        min_cuda_version: Optional[str] = None,
        accelerate_downloads: bool = True,
        container_disk_gb: Optional[int] = None,
    ) -> Callable[[Callable], FunctionHandle]:
        """declare a queue-based serverless endpoint from a function.

        gpu resources default to min_cuda_version="12.8", including custom
        images. set an explicit version to select a different host cuda floor.
        gpu_priority= is how HIPS picks among the gpu= groups: "listed" (the
        default; "cheapest" for any gpu), "fastest" or "cheapest".
        cpu= is refused: HIPS runs every serverless worker on a GPU.
        """
        if cpu is not None:
            raise NotOffered("cpu=", CPU_REFUSED)

        def decorator(fn: Callable) -> FunctionHandle:
            spec = ResourceSpec(
                kind=ResourceKind.QUEUE,
                name=name or fn.__name__,
                gpu=gpu,
                cpu=cpu,
                gpu_count=gpu_count,
                gpu_priority=gpu_priority,
                workers=workers,
                idle_timeout=idle_timeout,
                dependencies=dependencies,
                system_dependencies=system_dependencies,
                mounts=mounts,
                env=env,
                datacenter=datacenter,
                image=image,
                registry_auth=registry_auth,
                model=model,
                max_concurrency=max_concurrency,
                execution_timeout_ms=execution_timeout_ms,
                flashboot=flashboot,
                scaler_type=scaler_type,
                scaler_value=scaler_value,
                min_cuda_version=min_cuda_version,
                accelerate_downloads=accelerate_downloads,
                container_disk_gb=container_disk_gb,
            )
            handle = FunctionHandle(self, fn, spec)
            self._register(spec.name, handle)
            return handle

        return decorator

    def task(self, *args: Any, **kwargs: Any) -> Callable[[Callable], FunctionHandle]:
        """refused: tasks run on GPU pods, which HIPS does not offer yet.

        the signature takes anything so a project written for the upstream
        api fails here, with the reason, rather than on an argument.
        """
        raise NotOffered("@app.task", TASK_REFUSED)

    def api(
        self,
        *,
        name: Optional[str] = None,
        gpu: Optional[Union[GpuLike, List[GpuLike]]] = None,
        cpu: Optional[Union[str, List[str]]] = None,
        gpu_count: int = 1,
        gpu_priority: Optional[str] = None,
        workers: Union[int, Tuple[int, int], None] = None,
        idle_timeout: int = 60,
        dependencies: Optional[List[str]] = None,
        system_dependencies: Optional[List[str]] = None,
        mounts: Optional[Mapping[str, Volume]] = None,
        env: Optional[Dict[str, Any]] = None,
        datacenter: Optional[Union[str, List[str]]] = None,
        image: Optional[str] = None,
        registry_auth: Optional[str] = None,
        model: Optional[Any] = None,
        execution_timeout_ms: int = 0,
        flashboot: bool = True,
        scaler_type: Optional[str] = None,
        scaler_value: int = DEFAULT_SCALER_VALUE,
        min_cuda_version: Optional[str] = None,
        accelerate_downloads: bool = True,
        container_disk_gb: Optional[int] = None,
    ) -> Callable[[Any], ApiHandle]:
        """declare a load-balanced serverless endpoint.

        gpu resources default to min_cuda_version="12.8", including custom
        images. set an explicit version to select a different host cuda floor.
        gpu_priority= is how HIPS picks among the gpu= groups: "listed" (the
        default; "cheapest" for any gpu), "fastest" or "cheapest".

        decorate a class with route markers for the native experience, or
        a zero-argument function returning an asgi app to serve an
        existing fastapi/starlette application:

            @app.api(name="inference", gpu=GpuGroup.BLACKWELL_96)
            class Inference:
                @init
                def setup(self): self.model = load()

                @post("/generate")
                async def generate(self, body: dict): ...

            @app.api(name="fast", gpu="BLACKWELL_96")
            def web():
                from fastapi import FastAPI
                server = FastAPI()
                ...
                return server

        native routes use literal paths. GET methods take only self.
        POST/PUT/PATCH/DELETE methods take self and optionally one required
        positional argument containing the complete JSON object. its
        annotation may be omitted, dict, typing.Dict, Any, dict[str, Any],
        or typing.Dict[str, Any], including imported aliases. defaults,
        keyword-only arguments, variadics, non-string dictionary keys,
        and body schemas are unsupported.
        use a fastapi factory for path/query binding and field validation.

        cpu= is refused: HIPS runs every serverless worker on a GPU.
        """
        if cpu is not None:
            raise NotOffered("cpu=", CPU_REFUSED)

        def decorator(target: Any) -> ApiHandle:
            spec = ResourceSpec(
                kind=ResourceKind.API,
                name=name or target.__name__,
                gpu=gpu,
                cpu=cpu,
                gpu_count=gpu_count,
                gpu_priority=gpu_priority,
                workers=workers,
                idle_timeout=idle_timeout,
                dependencies=dependencies,
                system_dependencies=system_dependencies,
                mounts=mounts,
                env=env,
                datacenter=datacenter,
                image=image,
                registry_auth=registry_auth,
                model=model,
                execution_timeout_ms=execution_timeout_ms,
                flashboot=flashboot,
                scaler_type=scaler_type,
                scaler_value=scaler_value,
                min_cuda_version=min_cuda_version,
                accelerate_downloads=accelerate_downloads,
                container_disk_gb=container_disk_gb,
            )
            handle = ApiHandle(self, target, spec)
            self._register(spec.name, handle)
            return handle

        return decorator

    async def _resolve(self, spec: ResourceSpec) -> InvocationTarget:
        """resolve a resource spec to an invocation target.

        only a dev session's own endpoints resolve: deployed apps and calls
        from one resource to another arrive in a later version.
        """
        spec.validate()
        if spec.kind is ResourceKind.TASK:
            raise NotOffered("@app.task", TASK_REFUSED)

        ctx = current_context()

        if ctx is Context.DEV:
            target = self._dev_targets.get(spec.name)
            if target is not None:
                return target
            raise EndpointNotFound(self.name, spec.name)

        if ctx is Context.WORKER and os.getenv("RUNPOD_DEV_APP") == self.name:
            raise NotOffered("calling another resource from a dev worker", NESTED_LATER)

        raise NotOffered(f"calling '{spec.name}' outside a dev session", DEPLOY_LATER)

    def __repr__(self) -> str:
        return f"<App {self.name!r} resources={len(self._resources)}>"
