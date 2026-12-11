"""undeploy: delete an app's endpoints.

this version runs apps in dev sessions only, so an app's endpoints are its
dev endpoints, named dev-{app}-{resource}-{digest}. a session deletes its
own on exit; undeploy removes what a killed session left behind. the api
is the source of truth: the endpoints are found by name in the
workspace's list, nothing is tracked locally.
"""

import hashlib
import logging
from dataclasses import dataclass, field
from typing import List, Optional

from .errors import DEPLOY_LATER, NotOffered
from .utils.client import default_client
from .utils.events import emit
from .utils.names import DEV_PREFIX

log = logging.getLogger(__name__)

DEFAULT_ENV = "default"


@dataclass
class UndeployResult:
    endpoints_deleted: int = 0
    failures: List[str] = field(default_factory=list)


def is_dev_endpoint_of(endpoint_name: str, app_name: str) -> bool:
    """true when endpoint_name is dev_endpoint_name(app_name, <some resource>)."""
    prefix = f"{DEV_PREFIX}-{app_name}-"
    if not endpoint_name.startswith(prefix):
        return False
    resource, _, digest = endpoint_name[len(prefix) :].rpartition("-")
    if not resource or len(digest) != 6:
        return False
    expected = hashlib.sha256(f"{app_name}/{resource}".encode()).hexdigest()[:6]
    return digest == expected


async def undeploy_app(
    app_name: str,
    env_name: str = DEFAULT_ENV,
    *,
    api=None,
    events: Optional[object] = None,
) -> UndeployResult:
    """delete every endpoint of app_name's dev sessions."""
    if env_name != DEFAULT_ENV:
        raise NotOffered(f"the environment '{env_name}'", DEPLOY_LATER)
    api = default_client(api)
    result = UndeployResult()
    endpoints = [
        e
        for e in await api.list_my_endpoints()
        if is_dev_endpoint_of(str(e.get("name", "")), app_name)
    ]
    emit(events, "cleanup_started", len(endpoints))
    for endpoint in endpoints:
        name = endpoint["name"]
        emit(events, "deleting", name)
        try:
            await api.delete_endpoint(endpoint["id"])
        except Exception as exc:  # noqa: BLE001 - report every failure
            result.failures.append(f"{name} ({endpoint['id']}): {exc}")
            emit(events, "delete_failed", name)
            log.warning("failed to delete %s: %s", name, exc)
        else:
            result.endpoints_deleted += 1
            emit(events, "deleted", name)
    return result
