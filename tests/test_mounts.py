"""A network volume is mounted where the code names it."""

import asyncio
import copy
from pathlib import Path

import pytest

from hips_sonic.apps import volume
from hips_sonic.apps.api import AppsApiClient
from hips_sonic.apps.dev import DevSession
from hips_sonic.apps.discovery import discover_apps
from hips_sonic.apps.volume import NetworkVolume, VolumeError
from hips_sonic.error import QueryError

from .standin import API_BASE
from .test_dev import QUEUE_PROJECT, _project

ENDPOINTS = f"{API_BASE}/v2/serverless"


def _deploy(hips, tmp_path, *paths):
    """a dev session that mounts the volume at the first path and refreshes for
    each next one (None mounts nothing), answering the endpoint after each."""
    project = _project(tmp_path, "mount_app", QUEUE_PROJECT, "mount")
    apps = discover_apps(project, strict=True)
    (handle,) = apps[0].resources.values()
    models = NetworkVolume("models")
    if not hips.volumes:
        hips.add_volume("models")

    async def session():
        dev = DevSession(apps, api=AppsApiClient())
        held = []
        for index, path in enumerate(paths):
            handle.spec.mounts = {path: models} if path else {}
            await (dev.refresh(apps) if index else dev.start())
            (endpoint,) = hips.endpoints.values()
            held.append(copy.deepcopy(endpoint))
        await dev.stop()
        return held

    return asyncio.run(session())


def _bodies(hips, method):
    return [call.body for call in hips.calls_to(method, ENDPOINTS)]


def _path_patches(hips):
    return [body for body in _bodies(hips, "PATCH") if "volumeMountPath" in body]


def test_a_named_path_is_sent_with_the_volume(hips, tmp_path):
    (endpoint,) = _deploy(hips, tmp_path, "/data/models/")

    (create,) = [b for b in _bodies(hips, "POST") if "image" in b]
    assert create["volumeMountPath"] == "/data/models"
    assert create["networkVolumes"] == endpoint["networkVolumes"]
    assert "/data/models" in endpoint["env"]["RUNPOD_MOUNTS"]


def test_the_runpod_volume_path_is_never_named(hips, tmp_path):
    _deploy(hips, tmp_path, "/runpod-volume", "/runpod-volume", None)

    sent = _bodies(hips, "POST") + _bodies(hips, "PATCH")
    assert not [body for body in sent if "volumeMountPath" in (body or {})]


def test_each_change_of_path_is_a_patch_of_its_own(hips, tmp_path):
    held = _deploy(
        hips, tmp_path, "/runpod-volume", "/data", "/data", "/models", "/runpod-volume"
    )

    assert _path_patches(hips) == [
        {"volumeMountPath": "/data"},
        {"volumeMountPath": "/models"},
        {"volumeMountPath": None},
    ]
    assert [e["_mount_path_named"] for e in held] == [False, True, True, True, False]


def test_the_path_is_written_before_the_env_that_records_it(hips, tmp_path):
    _deploy(hips, tmp_path, "/runpod-volume", "/data")

    patches = [next(iter(body)) for body in _bodies(hips, "PATCH")]
    assert patches.index("volumeMountPath") < patches.index("env")


def test_a_named_workspace_is_sent_once_and_cleared_again(hips, tmp_path):
    held = _deploy(
        hips,
        tmp_path,
        "/runpod-volume",
        "/workspace",
        "/workspace",
        "/runpod-volume",
        "/runpod-volume",
    )

    assert _path_patches(hips) == [
        {"volumeMountPath": "/workspace"},
        {"volumeMountPath": None},
    ]
    assert [e["_mount_path_named"] for e in held] == [False, True, True, False, False]


def test_removing_the_volume_clears_its_path(hips, tmp_path):
    held = _deploy(hips, tmp_path, "/data", None)

    assert _path_patches(hips) == [{"volumeMountPath": None}]
    assert held[1]["networkVolumes"] == []


def test_a_kept_endpoint_takes_the_path_the_code_names_now(hips, tmp_path):
    _deploy(hips, tmp_path, "/runpod-volume")
    _deploy(hips, tmp_path, "/data")

    (endpoint,) = hips.endpoints.values()
    assert _path_patches(hips) == [{"volumeMountPath": "/data"}]
    assert endpoint["volumeMountPath"] == "/data"


def test_the_refusal_of_a_path_is_the_one_hips_gives(hips, tmp_path):
    with pytest.raises(QueryError, match="/etc/models is a system folder"):
        _deploy(hips, tmp_path, "/etc/models")


def test_an_endpoint_takes_one_mount_path(tmp_path):
    mounts = {"/data": NetworkVolume("one"), "/models": NetworkVolume("two")}

    with pytest.raises(VolumeError, match="one mount path"):
        volume.validate_mounts(mounts, "queue", False)


def test_volume_path_in_the_worker_is_the_named_one(hips, tmp_path, monkeypatch):
    (endpoint,) = _deploy(hips, tmp_path, "/data")
    # what a worker starts with, before anything bound its mounts
    monkeypatch.setenv("RUNPOD_MOUNTS", endpoint["env"]["RUNPOD_MOUNTS"])
    monkeypatch.setattr(volume, "_mounts_configured", False)
    monkeypatch.setattr(volume, "_mount_bindings", {})

    assert NetworkVolume("models").path == Path("/data")
