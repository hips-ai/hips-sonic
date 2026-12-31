"""control-plane calls for app provisioning.

every call is HIPS's REST api: the endpoint, catalog, volume and registry
calls keep their upstream paths and shapes under /v2 on HIPS's api host,
and secrets use HIPS's /v1/secrets. a save whose settings the REST shape
cannot carry is refused with the fields it named; nothing falls back to
another protocol.
"""

from typing import Any, Dict, List, Optional, Set

from ..api.ctl_commands import _path_segment, _split_values
from ..api.rest import run_rest_paginated_request_async, run_rest_request_async
from ..error import AuthenticationError, QueryError
from ..user_agent import APPS_USER_AGENT
from .errors import ENDPOINT_TEMPLATE_REFUSED, NotOffered

_REST_ENDPOINT_FIELDS = {
    "id",
    "name",
    "type",
    "template",
    "templateId",
    "workersMin",
    "workersMax",
    "idleTimeout",
    "scalerType",
    "scalerValue",
    "executionTimeoutMs",
    "flashBootType",
    "locations",
    "instanceIds",
    "gpuIds",
    "gpuCount",
    "minCudaVersion",
    "allowedCudaVersions",
    "networkVolumeIds",
}
_REST_TEMPLATE_FIELDS = {
    "imageName",
    "containerDiskInGb",
    "dockerArgs",
    "containerRegistryAuthId",
    "env",
    "ports",
}


def _unsupported_fields(endpoint: Dict[str, Any]) -> List[str]:
    """the endpoint settings the REST shape has no field for."""
    template = endpoint.get("template") or {}
    return sorted(
        [*(endpoint.keys() - _REST_ENDPOINT_FIELDS)]
        + [f"template.{key}" for key in template.keys() - _REST_TEMPLATE_FIELDS]
    )


def _rest_endpoint_input(endpoint: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """translate only saves whose capabilities rest can preserve atomically."""
    fields = {
        "id",
        "name",
        "type",
        "template",
        "templateId",
        "workersMin",
        "workersMax",
        "idleTimeout",
        "scalerType",
        "scalerValue",
        "executionTimeoutMs",
        "flashBootType",
        "locations",
        "instanceIds",
        "gpuIds",
        "gpuCount",
        "minCudaVersion",
        "allowedCudaVersions",
        "networkVolumeIds",
    }
    template_fields = {
        "imageName": "image",
        "containerDiskInGb": "disk",
        "dockerArgs": "args",
        "containerRegistryAuthId": "registry",
    }
    template = endpoint.get("template") or {}
    # cached models, schedules and template metadata are not deployment settings.
    if endpoint.keys() - fields or template.keys() - (
        template_fields.keys() | {"env", "ports"}
    ):
        return None
    if endpoint.get("type", "QB") not in {"QB", "LB"}:
        return None
    scaler = endpoint.get("scalerType")
    if scaler not in {None, "QUEUE_DELAY", "REQUEST_COUNT"}:
        return None
    if ("scalerType" in endpoint) != ("scalerValue" in endpoint):
        return None
    if not endpoint.get("id") and (
        scaler is None or not (template.get("imageName") or endpoint.get("templateId"))
    ):
        return None

    body = {
        rest: template[gql] for gql, rest in template_fields.items() if gql in template
    }
    if "env" in template:
        body["env"] = {item["key"]: item["value"] for item in template["env"]}
    if "ports" in template:
        body["ports"] = _split_values(template["ports"])
    for gql, rest in (
        ("name", "name"),
        ("templateId", "templateId"),
        ("executionTimeoutMs", "timeout"),
        ("flashBootType", "flashboot"),
    ):
        if gql in endpoint:
            body[rest] = endpoint[gql]
    # 0 means "no timeout of the endpoint's own": HIPS takes null for that
    if body.get("timeout") == 0:
        body["timeout"] = None
    if "networkVolumeIds" in endpoint:
        volumes = endpoint["networkVolumeIds"]
        if any(set(volume) != {"networkVolumeId"} for volume in volumes):
            return None
        body["networkVolumes"] = [volume["networkVolumeId"] for volume in volumes]
    if not endpoint.get("id"):
        body["type"] = "LOAD_BALANCER" if endpoint.get("type") == "LB" else "QUEUE"
    if "locations" in endpoint:
        body["dataCenterIds"] = _split_values(endpoint["locations"])
    if "instanceIds" in endpoint:
        # HIPS runs workers on GPUs only
        return None
    gpu = {}
    if "gpuIds" in endpoint:
        tokens = _split_values(endpoint["gpuIds"])
        gpu["pools"] = [token for token in tokens if not token.startswith("-")]
        gpu["excludedTypes"] = [token[1:] for token in tokens if token.startswith("-")]
    for key in ("gpuCount", "minCudaVersion", "allowedCudaVersions"):
        if key in endpoint:
            gpu["count" if key == "gpuCount" else key] = (
                _split_values(endpoint[key])
                if key == "allowedCudaVersions"
                else endpoint[key]
            )
    if gpu:
        body["gpu"] = gpu
    workers = {
        rest: endpoint[gql]
        for gql, rest in (
            ("workersMin", "min"),
            ("workersMax", "max"),
            ("idleTimeout", "idleTimeout"),
        )
        if gql in endpoint
    }
    # queue request-count scaling ignores idle timeout upstream and rest rejects it.
    if (
        not endpoint.get("id")
        and endpoint.get("type", "QB") == "QB"
        and scaler == "REQUEST_COUNT"
    ):
        workers.pop("idleTimeout", None)
    if workers:
        body["workers"] = workers
    if scaler is not None:
        key = "queueDelay" if scaler == "QUEUE_DELAY" else "requestCount"
        body["scaling"] = {"type": scaler, key: endpoint["scalerValue"]}
    return body


class AppsApiClient:
    """async control-plane client scoped to apps provisioning."""

    def __init__(self, api_key: Optional[str] = None):
        self._api_key = api_key

    async def gpu_pool_members(self) -> Optional[Dict[str, Set[str]]]:
        from .gpu import live_pool_members_async

        return await live_pool_members_async(self._api_key)

    async def save_endpoint(self, endpoint_input: Dict[str, Any]) -> Dict[str, Any]:
        """save via rest; settings rest cannot carry are refused by name."""
        body = _rest_endpoint_input(endpoint_input)
        endpoint_id = endpoint_input.get("id")
        if body is not None and endpoint_id:
            current = await run_rest_request_async(
                "GET",
                f"/v2/serverless/{_path_segment(endpoint_id)}",
                user_agent=APPS_USER_AGENT,
                api_key=self._api_key,
            )
            if not current:
                raise QueryError(
                    f"endpoint '{endpoint_id}' returned an empty response",
                    f"GET /v2/serverless/{_path_segment(endpoint_id)}",
                )
            requested_type = endpoint_input.get("type")
            expected = (
                ("LOAD_BALANCER" if requested_type == "LB" else "QUEUE")
                if requested_type is not None
                else current.get("type")
            )
            # rest updates cannot change the routing type.
            if current.get("type") != expected:
                raise NotOffered(
                    "changing an endpoint between queue and load-balanced",
                    "delete the endpoint and start the session again",
                )
            if (
                current.get("type") == "QUEUE"
                and body.get("scaling", current.get("scaling", {})).get("type")
                == "REQUEST_COUNT"
            ):
                body.get("workers", {}).pop("idleTimeout", None)
        if body is None:
            fields = _unsupported_fields(endpoint_input)
            named = ", ".join(fields) if fields else "its scaler or routing settings"
            raise NotOffered(
                f"saving endpoint '{endpoint_input.get('name') or endpoint_id}'",
                f"{ENDPOINT_TEMPLATE_REFUSED} ({named})",
            )
        path = "/v2/serverless"
        if endpoint_id:
            path += f"/{_path_segment(endpoint_id)}"
        return await run_rest_request_async(
            "PATCH" if endpoint_id else "POST",
            path,
            user_agent=APPS_USER_AGENT,
            api_key=self._api_key,
            json=body,
        )

    async def get_endpoint(self, endpoint_id: str) -> Dict[str, Any]:
        return await run_rest_request_async(
            "GET",
            f"/v2/serverless/{_path_segment(endpoint_id)}",
            user_agent=APPS_USER_AGENT,
            api_key=self._api_key,
        )

    async def delete_endpoint(self, endpoint_id: str) -> bool:
        await run_rest_request_async(
            "DELETE",
            f"/v2/serverless/{_path_segment(endpoint_id)}",
            user_agent=APPS_USER_AGENT,
            api_key=self._api_key,
        )
        return True

    async def list_my_endpoints(self) -> List[Dict[str, Any]]:
        """every endpoint of the workspace, following the list's cursor."""
        return await run_rest_paginated_request_async(
            "/v2/serverless",
            "endpoints",
            user_agent=APPS_USER_AGENT,
            api_key=self._api_key,
        )

    async def endpoint_workers(self, endpoint_id: str) -> Dict[str, Any]:
        """worker state uses the user key."""
        return await run_rest_request_async(
            "GET",
            f"/v2/serverless/{_path_segment(endpoint_id)}/workers",
            user_agent=APPS_USER_AGENT,
            api_key=self._api_key,
            timeout=10,
        )

    async def list_network_volumes(self) -> List[Dict[str, Any]]:
        """list every rest page, retrying transient read failures with backoff."""
        return await run_rest_paginated_request_async(
            "/v2/network-volumes",
            "networkVolumes",
            user_agent=APPS_USER_AGENT,
            api_key=self._api_key,
        )

    async def create_network_volume(
        self, name: str, size: int, data_center_id: str
    ) -> Dict[str, Any]:
        return await run_rest_request_async(
            "POST",
            "/v2/network-volumes",
            user_agent=APPS_USER_AGENT,
            api_key=self._api_key,
            json={"name": name, "size": size, "dataCenter": data_center_id},
        )

    async def delete_network_volume(self, volume_id: str) -> bool:
        """permanently delete a network volume and its data by id."""
        await run_rest_request_async(
            "DELETE",
            f"/v2/network-volumes/{_path_segment(volume_id)}",
            user_agent=APPS_USER_AGENT,
            api_key=self._api_key,
        )
        return True

    async def _list_v1(self, path: str) -> List[Dict[str, Any]]:
        """every item of a HIPS /v1 list, following its cursor."""
        items: List[Dict[str, Any]] = []
        cursor: Optional[str] = None
        seen: Set[str] = set()
        while True:
            data = await run_rest_request_async(
                "GET",
                path,
                user_agent=APPS_USER_AGENT,
                api_key=self._api_key,
                params={"cursor": cursor} if cursor else None,
            )
            page = data.get("items") if isinstance(data, dict) else None
            if not isinstance(page, list):
                raise QueryError("the list is missing items", f"GET {path}")
            items.extend(page)
            cursor = data.get("next_cursor")
            if (
                not data.get("has_more")
                or not isinstance(cursor, str)
                or cursor in seen
            ):
                return items
            seen.add(cursor)

    async def list_registry_auths(self) -> List[Dict[str, Any]]:
        """the workspace's registry credentials (names and ids; no password)."""
        return await self._list_v1("/v1/registry-credentials")

    async def list_secrets(self) -> List[Dict[str, Any]]:
        """every workspace secret (names and ids only; values never return)."""
        return await self._list_v1("/v1/secrets")

    async def create_secret(
        self, name: str, value: str, description: str = ""
    ) -> Dict[str, Any]:
        body: Dict[str, Any] = {"name": name, "value": value}
        if description:
            body["description"] = description
        return await run_rest_request_async(
            "POST",
            "/v1/secrets",
            user_agent=APPS_USER_AGENT,
            api_key=self._api_key,
            json=body,
        )

    async def delete_secret(self, secret_id: str) -> bool:
        await run_rest_request_async(
            "DELETE",
            f"/v1/secrets/{_path_segment(secret_id)}",
            user_agent=APPS_USER_AGENT,
            api_key=self._api_key,
        )
        return True

    async def verify_api_key(self, api_key: str) -> bool:
        """true when api_key reaches the serverless api; transport failures raise.

        401 reads as a key that will not work here; any other refusal (403
        for a key without this access, for one) is raised with HIPS's own
        words.
        """
        try:
            await run_rest_request_async(
                "GET",
                "/v2/serverless",
                user_agent=APPS_USER_AGENT,
                api_key=api_key,
                params={"limit": 1},
            )
        except AuthenticationError:
            return False
        return True
