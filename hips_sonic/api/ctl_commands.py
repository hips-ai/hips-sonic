"""Small helpers shared by the control-plane calls."""

from typing import Any, Iterable, Optional
from urllib.parse import quote

from hips_sonic.user_agent import USER_AGENT

from .rest import run_rest_request


def _path_segment(value: str) -> str:
    return quote(value, safe="")


def _split_values(value: Optional[Iterable[Any] | str]) -> list[str]:
    if value is None:
        return []
    if isinstance(value, str):
        values = value.split(",")
    else:
        values = value
    return [str(item).strip() for item in values if str(item).strip()]


def get_gpus(
    api_key: Optional[str] = None, *, user_agent: str = USER_AGENT
) -> list[dict]:
    """The GPU types of the HIPS catalog, each with the group it belongs to."""
    response = run_rest_request(
        "GET", "/v2/catalog/gpus", api_key=api_key, user_agent=user_agent
    )
    return response["gpus"]
