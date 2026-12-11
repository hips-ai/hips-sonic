"""shared authentication and lightweight data-plane requests."""

import os
from typing import Any, Dict

import aiohttp

from ...user_agent import APPS_USER_AGENT, SOURCE_HEADER, SOURCE_VALUE
from .http import raise_for_status


def api_key() -> str:
    key = os.getenv("HIPS_API_KEY")
    if not key:
        import hips_sonic

        key = hips_sonic.api_key
    if not key:
        raise RuntimeError(
            "no api key configured. run `hips-sonic login` or set HIPS_API_KEY."
        )
    return key


def endpoint_url_base() -> str:
    from ..._hosts import endpoint_base_url

    return endpoint_base_url()


async def get_json(url: str, headers: Dict[str, str], timeout: float) -> Dict[str, Any]:
    client_timeout = aiohttp.ClientTimeout(total=timeout)
    async with aiohttp.ClientSession(timeout=client_timeout) as session:
        async with session.get(
            url,
            headers={
                **headers,
                "User-Agent": APPS_USER_AGENT,
                SOURCE_HEADER: SOURCE_VALUE,
            },
        ) as response:
            await raise_for_status(response)
            return await response.json()
