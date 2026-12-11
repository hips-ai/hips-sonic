"""runtime image selection.

one place maps (resource kind, python version) to HIPS's GPU runtime
images, which carry the worker runtime and HIPS Sonic baked in. there are
no cpu images: HIPS runs every serverless worker on a GPU. task images
wait for GPU pods.

HIPS_SONIC_RUNTIME_REGISTRY moves the images to another registry, and
HIPS_SONIC_RUNTIME_TAG selects the image channel (latest, or a pinned
version).
"""

import os
import sys
from typing import Optional

from .errors import CPU_REFUSED, TASK_REFUSED, NotOffered
from .spec import ResourceKind, ResourceSpec

# the pythons HIPS builds a runtime image for.
SUPPORTED_PYTHON_VERSIONS = ("3.11", "3.12", "3.13", "3.14")
DEFAULT_PYTHON_VERSION = "3.12"

DEFAULT_RUNTIME_REGISTRY = "ghcr.io/hips-ai"

_REPOS = {
    ResourceKind.QUEUE: "serverless-runtime-queue-gpu",
    ResourceKind.API: "serverless-runtime-api-gpu",
}


def runtime_registry() -> str:
    return os.environ.get(
        "HIPS_SONIC_RUNTIME_REGISTRY", DEFAULT_RUNTIME_REGISTRY
    ).rstrip("/")


def runtime_tag() -> str:
    return os.environ.get("HIPS_SONIC_RUNTIME_TAG", "latest")


def local_python_version() -> str:
    """the local interpreter's version, which the worker must match.

    live execution ships python source from the client. matching the
    interpreter keeps syntax and language behavior consistent between
    local development and the worker.
    """
    version = f"{sys.version_info.major}.{sys.version_info.minor}"
    if version not in SUPPORTED_PYTHON_VERSIONS:
        raise RuntimeError(
            f"python {version} has no runtime image "
            f"(supported: {', '.join(SUPPORTED_PYTHON_VERSIONS)}). "
            f"run under a supported python or use a custom image= built "
            f"for {version}."
        )
    return version


def runtime_image(
    kind: ResourceKind,
    *,
    gpu: bool = True,
    python_version: Optional[str] = None,
) -> str:
    """the builtin runtime image for a resource shape."""
    if not gpu:
        raise NotOffered("a cpu runtime image", CPU_REFUSED)
    if kind is ResourceKind.TASK:
        raise NotOffered("a task runtime image", TASK_REFUSED)
    version = python_version or DEFAULT_PYTHON_VERSION
    if version not in SUPPORTED_PYTHON_VERSIONS:
        raise ValueError(
            f"python {version} is not supported by the runtime images "
            f"(supported: {', '.join(SUPPORTED_PYTHON_VERSIONS)})"
        )
    return f"{runtime_registry()}/{_REPOS[kind]}:py{version}-{runtime_tag()}"


def image_for_spec(spec: ResourceSpec, *, python_version: Optional[str] = None) -> str:
    """the image a resource runs on: its custom image or the builtin."""
    if spec.image:
        return spec.image
    return runtime_image(spec.kind, gpu=not spec.is_cpu, python_version=python_version)
