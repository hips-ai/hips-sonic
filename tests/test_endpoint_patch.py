"""An endpoint is changed one settings group per PATCH."""

import asyncio

import pytest

from hips_sonic.apps.api import AppsApiClient
from hips_sonic.apps.dev import DevSession
from hips_sonic.apps.discovery import discover_apps
from hips_sonic.error import QueryError

from .standin import API_BASE, worker_range
from .test_dev import QUEUE_PROJECT, _project

ENDPOINTS = f"{API_BASE}/v2/serverless"
TEMPLATE = {
    "imageName": "registry.example.com/app:1",
    "containerDiskInGb": 30,
    "dockerArgs": "",
    "env": [{"key": "MODE", "value": "one"}],
}


def _saved(**changes):
    payload = {
        "name": "patched",
        "workersMin": 0,
        "workersMax": 2,
        "idleTimeout": 30,
        "scalerType": "REQUEST_COUNT",
        "scalerValue": 4,
        "executionTimeoutMs": 0,
        "gpuIds": "BLACKWELL_96",
        "gpuCount": 1,
        "template": TEMPLATE,
    }
    payload.update(changes)
    return payload


def _save(payload):
    return asyncio.run(AppsApiClient().save_endpoint(payload))


def _patches(hips, endpoint_id):
    calls = hips.calls_to("PATCH", f"{ENDPOINTS}/{endpoint_id}")
    return [call.body for call in calls]


def _new(hips, **changes):
    return _save(_saved(**changes))["id"]


def test_nothing_that_differs_is_not_written(hips):
    endpoint_id = _new(hips)

    answer = _save(_saved(id=endpoint_id))

    assert _patches(hips, endpoint_id) == []
    assert answer["id"] == endpoint_id and answer["requestUrls"]


def test_the_idle_timeout_stays_with_request_count_scaling(hips):
    endpoint_id = _new(hips)

    assert hips.endpoints[endpoint_id]["workers"]["idleTimeout"] == 30


def test_each_changed_group_is_one_patch_and_raised_workers_go_last(hips):
    endpoint_id = _new(hips, workersMax=0)
    template = {**TEMPLATE, "env": [{"key": "MODE", "value": "two"}]}

    answer = _save(_saved(id=endpoint_id, template=template, gpuCount=2, workersMax=3))

    patches = _patches(hips, endpoint_id)
    assert patches == [
        {"env": {"MODE": "two"}},
        {"gpu": {"pools": ["BLACKWELL_96"], "excludedTypes": [], "count": 2}},
        {"workers": {"min": 0, "max": 3, "idleTimeout": 30}},
    ]
    assert answer["env"] == {"MODE": "two"} and worker_range(answer) == (0, 3)


def test_lowered_workers_go_first(hips):
    endpoint_id = _new(hips)
    template = {**TEMPLATE, "containerDiskInGb": 40}

    _save(_saved(id=endpoint_id, template=template, workersMax=0))

    assert [list(body) for body in _patches(hips, endpoint_id)] == [
        ["workers"],
        ["disk"],
    ]


def test_data_centers_are_cleared_before_the_gpus_change(hips):
    endpoint_id = _new(hips, locations="EU-1")

    _save(_saved(id=endpoint_id, locations="EU-2", gpuCount=2))

    patches = _patches(hips, endpoint_id)
    assert [list(body) for body in patches] == [
        ["dataCenterIds"],
        ["gpu"],
        ["dataCenterIds"],
    ]
    assert patches[0] == {"dataCenterIds": []}
    assert patches[-1] == {"dataCenterIds": ["EU-2"]}


def test_a_failed_change_leaves_no_workers_up(hips):
    endpoint_id = _new(hips)
    template = {**TEMPLATE, "env": [{"key": "MODE", "value": "two"}]}

    def refuse_gpu(call):
        if call.method == "PATCH" and "gpu" in call.body:
            return 500, {"title": "Error", "status": 500}
        return None

    hips.compat = refuse_gpu
    with pytest.raises(QueryError):
        _save(_saved(id=endpoint_id, template=template, gpuCount=2))

    assert worker_range(hips.endpoints[endpoint_id]) == (0, 0)


def test_a_refused_first_change_leaves_the_workers_alone(hips):
    endpoint_id = _new(hips)

    with pytest.raises(QueryError):
        _save(_saved(id=endpoint_id, gpuCount=2, gpuIds="NOT_A_POOL"))

    assert worker_range(hips.endpoints[endpoint_id]) == (0, 2)


def test_the_stand_in_refuses_two_groups_in_one_patch(hips):
    endpoint_id = _new(hips)

    status, document, _ = hips._patch(
        hips.endpoints[endpoint_id], {"env": {}, "disk": 10}
    )

    assert status == 400 and "exactly one settings group" in document["errors"][0]


def test_a_refresh_clears_what_the_code_no_longer_sets(hips, tmp_path):
    path = _project(tmp_path, "clear_app", QUEUE_PROJECT, "clear")
    apps = discover_apps(path, strict=True)
    (handle,) = apps[0].resources.values()

    async def session():
        dev = DevSession(apps, api=AppsApiClient())
        handle.spec.datacenter = ["EU-1"]
        await dev.start()
        (endpoint,) = hips.endpoints.values()
        held = list(endpoint["dataCenterIds"])
        handle.spec.datacenter = None
        await dev.refresh(apps)
        cleared = list(endpoint["dataCenterIds"])
        await dev.stop()
        return held, cleared

    held, cleared = asyncio.run(session())

    assert held and cleared == []
