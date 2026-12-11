"""Service hosts used to build console, management and endpoint URLs.

Each host can be overridden with an environment variable, which is read on
every call so a change takes effect without re-importing ``hips_sonic``.
Unset or blank values fall back to the public HIPS hosts.

    HIPS_API_BASE_URL       management API base URL (default https://ai.hips.com)
    HIPS_ENDPOINT_BASE_URL  serverless queue base URL (default https://api.hips.run/v2)
    HIPS_CONSOLE_URL        web console base URL (default https://console.hips.com)

A load-balanced endpoint is reached on the URL its deployment answered
(``requestUrls.base``), never on a host derived from its id.
"""

import os

DEFAULT_API_BASE_URL = "https://ai.hips.com"
DEFAULT_CONSOLE_URL = "https://console.hips.com"
DEFAULT_ENDPOINT_BASE_URL = "https://api.hips.run/v2"


def _env(name: str, default: str) -> str:
    value = os.environ.get(name, "").strip()
    return value or default


def api_base_url() -> str:
    """Management API base URL, without a trailing slash."""
    return _env("HIPS_API_BASE_URL", DEFAULT_API_BASE_URL).rstrip("/")


def console_url() -> str:
    """Web console base URL, without a trailing slash."""
    return _env("HIPS_CONSOLE_URL", DEFAULT_CONSOLE_URL).rstrip("/")


def endpoint_base_url() -> str:
    """Serverless queue base URL, without a trailing slash.

    ``HIPS_ENDPOINT_BASE_URL`` wins; when it is unset or blank, a non-blank
    ``hips_sonic.endpoint_url_base`` set programmatically is used.
    """
    import hips_sonic

    module_base = (hips_sonic.endpoint_url_base or "").strip()
    return _env(
        "HIPS_ENDPOINT_BASE_URL", module_base or DEFAULT_ENDPOINT_BASE_URL
    ).rstrip("/")
