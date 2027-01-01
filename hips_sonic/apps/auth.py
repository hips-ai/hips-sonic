"""sign-in: the HIPS Console's API key page, then the key pasted here.

the Console shows a new API key once; the key is checked against HIPS's
serverless api before it is stored. a sign-in without a browser (device
authorization) arrives in a later version.
"""

import asyncio
from typing import Callable, Optional

from hips_sonic._hosts import console_url

from ..error import QueryError
from .api import AppsApiClient
from .errors import AppError

MAX_KEY_ATTEMPTS = 3
KEYS_PATH = "/keys"
FULL_ACCESS_NEEDED = 'login needs a key with Full access, not "Inference only"'


class LoginError(AppError):
    pass


def api_keys_url() -> str:
    """the Console page where a member creates an API key."""
    return f"{console_url()}{KEYS_PATH}"


async def browser_login(
    *,
    prompt_key: Callable[[], str],
    on_url: Callable[[str], None],
    on_rejected: Callable[[str], None],
    api: Optional[AppsApiClient] = None,
) -> str:
    """open the Console's API key page and return the first key that works."""
    api = api or AppsApiClient()
    on_url(api_keys_url())
    for attempt in range(1, MAX_KEY_ATTEMPTS + 1):
        key = (await asyncio.to_thread(prompt_key)).strip()
        reason = "no key entered"
        if key:
            try:
                if await api.verify_api_key(key):
                    return key
                reason = "HIPS did not accept that key"
            except QueryError as exc:
                if exc.status_code != 403:
                    raise
                # the sentence alone: a person typing a key needs no code
                said = "\n".join([str(exc.message), *map(str, exc.errors)]).rstrip(".")
                reason = f"{said}. {FULL_ACCESS_NEEDED}"
        if attempt < MAX_KEY_ATTEMPTS:
            on_rejected(reason)
    raise LoginError(
        f"{reason}. create a key in the HIPS Console at {api_keys_url()} "
        "and run `hips-sonic login` again"
    )
