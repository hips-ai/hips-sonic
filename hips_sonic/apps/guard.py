"""a watcher for `hips-sonic dev`: if the session dies without stopping, its
endpoints are left with no workers.

the session starts a small process and names its endpoints to it over a pipe.
a clean stop says "done"; a pipe that closes without it means the session is
gone.
"""

import asyncio
import logging
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Iterable, Optional

log = logging.getLogger(__name__)

_DONE = "done"
# a create the dead session had just sent gets time to land
SETTLE_SECONDS = 2.0
_CHILD = (
    "import sys; sys.path.append(sys.argv[1]); "
    "from hips_sonic.apps.guard import main; main()"
)


def _spawn() -> Optional[subprocess.Popen]:
    import hips_sonic

    env = dict(os.environ)
    if hips_sonic.api_key:
        env["HIPS_API_KEY"] = hips_sonic.api_key
    # out of the terminal's process group, so the signal that ends the
    # session does not end its watcher
    if os.name == "nt":
        detached = {
            "creationflags": subprocess.CREATE_NEW_PROCESS_GROUP
            | subprocess.CREATE_NO_WINDOW
        }
    else:
        detached = {"start_new_session": True}
    root = str(Path(__file__).resolve().parents[2])
    try:
        return subprocess.Popen(
            [sys.executable, "-P", "-c", _CHILD, root],
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=env,
            **detached,
        )
    except OSError as exc:
        log.warning("could not start the endpoint watcher: %s", exc)
        return None


class Guard:
    """the session's end of the watcher."""

    def __init__(self) -> None:
        self._child: Optional[subprocess.Popen] = None

    def watch(self, name: str) -> None:
        if self._child is None:
            self._child = _spawn()
        self._tell(name)

    def done(self) -> None:
        """the session released its endpoints itself."""
        self._tell(_DONE)
        self._child = None

    def _tell(self, line: str) -> None:
        if self._child is None or self._child.stdin is None:
            return
        try:
            self._child.stdin.write(f"{line}\n".encode())
            self._child.stdin.flush()
        except OSError as exc:
            log.warning("the endpoint watcher is gone: %s", exc)


async def release(names: Iterable[str]) -> None:
    from .api import AppsApiClient
    from .dev import release_endpoint

    wanted = set(names)
    api = AppsApiClient()
    for endpoint in await api.list_my_endpoints():
        if endpoint.get("name") in wanted:
            try:
                await release_endpoint(api, endpoint["id"])
            except Exception as exc:  # noqa: BLE001 - go on to the next one
                log.warning("could not release %s: %s", endpoint["id"], exc)


def main() -> None:
    names = set()
    for line in sys.stdin:
        line = line.strip()
        if line == _DONE:
            return
        if line:
            names.add(line)
    if names:
        time.sleep(SETTLE_SECONDS)
        asyncio.run(release(names))
