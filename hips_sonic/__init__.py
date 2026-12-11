"""HIPS Sonic: run Python functions and classes on HIPS serverless GPUs.

import hips_sonic as runpod

app = runpod.App("my-app")

@app.queue(gpu="BLACKWELL_96")
def hello(name: str) -> str:
    return f"hello {name}"
"""

import importlib
import logging
import os

from .version import __version__

# public names resolved on first access (PEP 562). keeping the top-level
# import light means `import hips_sonic` pulls only what it actually
# touches, not the whole sdk and cli closure.
_LAZY_ATTRS = {
    # api helpers
    "get_gpus": "hips_sonic.api.ctl_commands",
    # config helpers
    "check_credentials": "hips_sonic.cli.config",
    "get_credentials": "hips_sonic.cli.config",
    "set_credentials": "hips_sonic.cli.config",
    # endpoint clients
    "AsyncioEndpoint": "hips_sonic.endpoint",
    "AsyncioJob": "hips_sonic.endpoint",
    "Endpoint": "hips_sonic.endpoint",
    # apps surface
    "Api": "hips_sonic.apps",
    "App": "hips_sonic.apps",
    "DataCenter": "hips_sonic.apps",
    "EndpointNotFound": "hips_sonic.apps",
    "GlobalVolume": "hips_sonic.apps",
    "Job": "hips_sonic.apps",
    "Model": "hips_sonic.apps",
    "NetworkVolume": "hips_sonic.apps",
    "NotOffered": "hips_sonic.apps",
    "Queue": "hips_sonic.apps",
    "Task": "hips_sonic.apps",
    "Secret": "hips_sonic.apps",
    "Volume": "hips_sonic.apps",
    "is_local": "hips_sonic.apps",
    "local_entrypoint": "hips_sonic.apps",
    "schedule": "hips_sonic.apps",
    "CpuInstanceType": "hips_sonic.apps.gpu",
    "GpuGroup": "hips_sonic.apps.gpu",
    "GpuType": "hips_sonic.apps.gpu",
    "delete": "hips_sonic.apps.markers",
    "get": "hips_sonic.apps.markers",
    "init": "hips_sonic.apps.markers",
    "patch": "hips_sonic.apps.markers",
    "post": "hips_sonic.apps.markers",
    "put": "hips_sonic.apps.markers",
}

# lazy names resolve through __getattr__, so __all__ derives from the
# lazy table plus the eagerly-defined module attributes
__all__ = [
    *_LAZY_ATTRS,
    "__version__",
    "profile",
    "api_key",
    "endpoint_url_base",
]


DEFAULT_PROFILE = "default"


def _selected_profile() -> str:
    """credential profile in the config file to use.

    set HIPS_PROFILE to pick a named profile (saved with
    `hips-sonic login --profile NAME`); unset or blank means "default".
    """
    return os.environ.get("HIPS_PROFILE", "").strip() or DEFAULT_PROFILE


def _load_api_key():
    """resolve the api key from the environment, then stored credentials.

    the credential lookup is deferred (and tolerant of a missing cli
    dependency closure) so a bare `import hips_sonic` never drags in the
    config and cli modules.
    """
    key = os.environ.get("HIPS_API_KEY")
    if key:
        return key
    try:
        creds = importlib.import_module("hips_sonic.cli.config").get_credentials(
            profile
        )
    except Exception:  # noqa: BLE001 - no stored key is a valid state
        return None
    return creds.get("api_key") if creds else None


def __getattr__(name):
    module_path = _LAZY_ATTRS.get(name)
    if module_path is None:
        raise AttributeError(f"module 'hips_sonic' has no attribute {name!r}")
    module = importlib.import_module(module_path)
    value = module if module_path == f"hips_sonic.{name}" else getattr(module, name)
    globals()[name] = value
    return value


profile = _selected_profile()  # pylint: disable=invalid-name

api_key = _load_api_key()  # pylint: disable=invalid-name

endpoint_url_base = os.environ.get("HIPS_ENDPOINT_BASE_URL", "https://api.hips.run/v2")  # pylint: disable=invalid-name


logging.getLogger("urllib3").setLevel(logging.WARNING)
