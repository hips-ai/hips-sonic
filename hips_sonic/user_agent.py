"""The User-Agent HIPS Sonic sends, and the header naming where a call came from."""

import os
import platform
import re
from typing import Optional

from hips_sonic.version import __version__ as sonic_version

# HIPS reads this header as a label for where a request came from; it
# changes no price, route, limit or permission.
SOURCE_HEADER = "x-hips-source"
SOURCE_VALUE = "sonic"


def construct_user_agent(integration: Optional[str] = None):
    """Constructs the User-Agent string.

    Example:
        HIPS-Sonic/0.2.1 (Linux 6.8.0; x86_64) Language/Python 3.12.4

    explicit integrations precede the user's HIPS_UA_INTEGRATION tag.
    """
    if integration is not None and not re.fullmatch(r"[A-Za-z0-9._-]+", integration):
        raise ValueError(
            "integration must be a non-empty token using A-Z, a-z, 0-9, ., _, or -"
        )
    os_info = f"{platform.system()} {platform.release()}; {platform.machine()}"
    python_version = platform.python_version()
    integration_method = os.getenv("HIPS_UA_INTEGRATION")

    ua_components = [
        f"HIPS-Sonic/{sonic_version}",
        f"({os_info})",
        f"Language/Python {python_version}",
    ]

    if integration:
        ua_components.append(f"Integration/{integration}")
    if integration_method and integration_method != integration:
        ua_components.append(f"Integration/{integration_method}")

    return " ".join(ua_components)


USER_AGENT = construct_user_agent()
APPS_USER_AGENT = construct_user_agent(integration="apps")
