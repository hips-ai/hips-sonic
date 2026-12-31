"""An endpoint's GPU groups, and how HIPS picks among them."""

import asyncio
import copy

import pytest

from hips_sonic.apps.api import AppsApiClient
from hips_sonic.apps.dev import DevSession
from hips_sonic.apps.discovery import discover_apps
from hips_sonic.apps.errors import InvalidResourceError
from hips_sonic.apps.gpu import gpu_ids_value
from hips_sonic.apps.spec import ResourceSpec

from .standin import API_BASE, GPUS
from .test_dev import QUEUE_PROJECT, _project

ENDPOINTS = f"{API_BASE}/v2/serverless"
FIVE_GROUPS = ["ADA_24", "AMPERE_48", "BLACKWELL_180", "BLACKWELL_96", "HOPPER_141"]


@pytest.fixture
def five_groups(hips):
    """a catalog with five groups on Certified machines."""
    hips.gpus = [{**GPUS[0], "id": pool.lower(), "pool": pool} for pool in FIVE_GROUPS]
    return hips


def _deploy(hips, tmp_path, *settings):
    """a dev session that saves the first settings and refreshes for each
    next one, answering the endpoint's gpu settings after each."""
    project = _project(tmp_path, "groups_app", QUEUE_PROJECT, "groups")
    apps = discover_apps(project, strict=True)
    (handle,) = apps[0].resources.values()

    async def session():
        dev = DevSession(apps, api=AppsApiClient())
        held = []
        for index, (gpu, priority) in enumerate(settings):
            handle.spec.gpu, handle.spec.gpu_priority = gpu, priority
            await (dev.refresh(apps) if index else dev.start())
            (endpoint,) = hips.endpoints.values()
            held.append(copy.deepcopy(endpoint["gpu"]))
        await dev.stop()
        return held

    return asyncio.run(session())


def _created(hips):
    calls = hips.calls_to("POST", ENDPOINTS)
    (body,) = [call.body for call in calls if "image" in call.body]
    return body


def _gpu_patches(hips):
    calls = hips.calls_to("PATCH", ENDPOINTS)
    return [call.body["gpu"] for call in calls if "gpu" in call.body]


def test_any_gpu_sends_every_group_in_the_catalog(five_groups, tmp_path):
    _deploy(five_groups, tmp_path, ("any", None))

    assert _created(five_groups)["gpu"]["pools"] == FIVE_GROUPS


@pytest.mark.parametrize("gpu", [None, "any", ["ADA_24", "any"]])
def test_any_gpu_is_created_cheapest_first(five_groups, tmp_path, gpu):
    _deploy(five_groups, tmp_path, (gpu, None))

    assert _created(five_groups)["gpu"]["priority"] == "cheapest"


def test_an_update_to_any_gpu_asks_for_the_cheapest_first(five_groups, tmp_path):
    held = _deploy(
        five_groups, tmp_path, ("ADA_24", None), ("any", None), ("any", None)
    )

    assert [gpu["priority"] for gpu in _gpu_patches(five_groups)] == ["cheapest"]
    assert [gpu["priority"] for gpu in held] == ["listed", "cheapest", "cheapest"]


def test_a_priority_set_for_any_gpu_wins(five_groups, tmp_path):
    held = _deploy(
        five_groups, tmp_path, ("any", "fastest"), ("any", "fastest"), ("any", None)
    )

    assert _created(five_groups)["gpu"]["priority"] == "fastest"
    assert [gpu["priority"] for gpu in _gpu_patches(five_groups)] == ["cheapest"]
    assert [gpu["priority"] for gpu in held] == ["fastest", "fastest", "cheapest"]


def test_named_groups_without_a_priority_stay_listed(five_groups, tmp_path):
    held = _deploy(five_groups, tmp_path, ("ADA_24", None), ("HOPPER_141", None))

    assert "priority" not in _created(five_groups)["gpu"]
    assert [gpu["priority"] for gpu in _gpu_patches(five_groups)] == ["listed"]
    assert [gpu["priority"] for gpu in held] == ["listed", "listed"]


def test_named_groups_are_sent_in_the_order_given(five_groups, tmp_path):
    named = list(reversed(FIVE_GROUPS))

    _deploy(five_groups, tmp_path, (named, None))

    assert _created(five_groups)["gpu"]["pools"] == named


def test_a_list_past_what_hips_takes_is_refused():
    groups = [f"GROUP_{number}" for number in range(129)]

    assert gpu_ids_value(groups[:128]).split(",") == groups[:128]
    with pytest.raises(InvalidResourceError, match="129 GPU groups.*at most 128"):
        gpu_ids_value(groups)


@pytest.mark.parametrize("priority", ["listed", "fastest", "cheapest"])
def test_a_priority_goes_with_the_groups(five_groups, tmp_path, priority):
    _deploy(five_groups, tmp_path, ("ADA_24", priority))

    assert _created(five_groups)["gpu"]["priority"] == priority


def test_a_priority_is_changed_and_cleared_with_the_gpu_group(five_groups, tmp_path):
    held = _deploy(
        five_groups,
        tmp_path,
        ("ADA_24", "cheapest"),
        ("ADA_24", "cheapest"),
        ("ADA_24", "fastest"),
        ("ADA_24", None),
        ("ADA_24", None),
    )

    assert [gpu["priority"] for gpu in _gpu_patches(five_groups)] == [
        "fastest",
        "listed",
    ]
    assert [gpu["priority"] for gpu in held] == [
        "cheapest",
        "cheapest",
        "fastest",
        "listed",
        "listed",
    ]


def test_an_unknown_priority_is_refused():
    with pytest.raises(InvalidResourceError, match="'listed', 'fastest' or 'cheapest'"):
        ResourceSpec(kind="queue", name="square", gpu_priority="fast")


def test_the_manifest_holds_a_priority_only_when_set():
    named = ResourceSpec(kind="queue", name="square", gpu_priority="cheapest")
    unset = ResourceSpec(kind="queue", name="square")

    assert named.to_manifest()["gpuPriority"] == "cheapest"
    assert "gpuPriority" not in unset.to_manifest()
