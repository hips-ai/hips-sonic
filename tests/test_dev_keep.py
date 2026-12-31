"""`hips-sonic dev` keeps its endpoints between runs, with no workers."""

import asyncio
from pathlib import Path

from click.testing import CliRunner

from hips_sonic.apps import first_start
from hips_sonic.apps.api import AppsApiClient
from hips_sonic.apps.dev import DevSession
from hips_sonic.apps.discovery import discover_apps
from hips_sonic.apps.utils.names import dev_endpoint_name
from hips_sonic.cli.main import cli

from .standin import API_BASE, worker_range
from .test_dev import API_PROJECT, QUEUE_PROJECT, _dev_once, _project

NONE = (0, 0)
ENDPOINTS = f"{API_BASE}/v2/serverless"
NOTE = "Copying your image (first time only)"


def _only(hips):
    (endpoint,) = hips.endpoints.values()
    return endpoint


def _run(path: Path, *options: str):
    result = CliRunner().invoke(
        cli, ["dev", str(path), "--once", *options], catch_exceptions=False
    )
    assert result.exit_code == 0, result.output
    return result


def test_the_second_run_reuses_the_kept_endpoint(hips, tmp_path):
    path = _project(tmp_path, "keep_app", QUEUE_PROJECT, "keep")

    first = _dev_once(path)
    endpoint_id = _only(hips)["id"]
    _dev_once(path)

    assert len(hips.calls_to("POST", ENDPOINTS)) == 1
    assert not hips.calls_to("DELETE", API_BASE)
    patches = hips.calls_to("PATCH", f"{ENDPOINTS}/{endpoint_id}")
    maxima = [p.body["workers"]["max"] for p in patches]
    # released, restored for the second run, released again
    assert maxima[0] == 0 and maxima[1] > 0 and maxima[2] == 0, maxima
    assert worker_range(_only(hips)) == NONE
    assert "1 kept with 0 workers" in first.output


def test_a_kept_api_endpoint_is_reused_too(hips, tmp_path):
    path = _project(tmp_path, "keep_api_app", API_PROJECT, "keep-api")

    _dev_once(path)
    _dev_once(path)

    assert len(hips.calls_to("POST", ENDPOINTS)) == 1
    assert worker_range(_only(hips)) == NONE


def test_rm_deletes_the_endpoints(hips, tmp_path):
    path = _project(tmp_path, "rm_app", QUEUE_PROJECT, "rm")

    result = _run(path, "--rm")

    assert hips.endpoints == {}
    assert "1 deleted" in result.output


def test_another_image_replaces_the_kept_endpoint(hips, tmp_path):
    path = _project(tmp_path, "image_app", QUEUE_PROJECT, "image")
    _dev_once(path)
    old = _only(hips)
    old["image"] = "registry.example.com/before:1"
    old_id = old["id"]

    _dev_once(path)

    assert hips.calls_to("DELETE", f"{ENDPOINTS}/{old_id}")
    assert len(hips.calls_to("POST", ENDPOINTS)) == 2
    assert _only(hips)["id"] != old_id


def test_a_kept_endpoint_whose_copy_failed_is_replaced(hips, tmp_path):
    path = _project(tmp_path, "failed_app", QUEUE_PROJECT, "failed")
    _dev_once(path)
    old = _only(hips)
    old["imageStatus"] = {"state": "failed", "message": "no"}

    _dev_once(path)

    assert _only(hips)["id"] != old["id"]


def test_an_endpoint_that_cannot_be_kept_is_deleted(hips, tmp_path):
    def refuse_zero(call):
        if call.method == "PATCH" and call.body.get("workers", {}).get("max") == 0:
            return 500, {"title": "Error", "status": 500}
        return None

    hips.compat = refuse_zero
    path = _project(tmp_path, "refused_app", QUEUE_PROJECT, "refused")

    _dev_once(path)

    assert hips.endpoints == {}


def test_undeploy_removes_kept_endpoints(hips, tmp_path):
    path = _project(tmp_path, "gone_app", QUEUE_PROJECT, "gone")
    _dev_once(path)

    result = CliRunner().invoke(
        cli, ["undeploy", "--app", "gone", "--yes"], catch_exceptions=False
    )

    assert result.exit_code == 0, result.output
    assert hips.endpoints == {}


def test_the_first_run_says_it_is_copying(hips, tmp_path, monkeypatch):
    monkeypatch.setattr(first_start, "STATE_SECONDS", 0.0)
    monkeypatch.setattr(first_start, "NOTE_AFTER_SECONDS", 0.0)
    hips.copy_reads = 2
    path = _project(tmp_path, "first_app", QUEUE_PROJECT, "first")

    result = _dev_once(path)

    assert result.output.count(NOTE) == 1, result.output


def test_the_first_run_of_an_api_waits_for_the_copy(hips, tmp_path, monkeypatch):
    monkeypatch.setattr(first_start, "STATE_SECONDS", 0.0)
    monkeypatch.setattr(first_start, "NOTE_AFTER_SECONDS", 0.0)
    monkeypatch.setattr(first_start, "RETRY_SECONDS", 0.01)
    hips.copy_reads = 2
    path = _project(tmp_path, "first_api_app", API_PROJECT, "first-api")

    result = _dev_once(path)

    assert result.output.count(NOTE) == 1, result.output


def test_a_changed_image_replaces_the_endpoint_while_watching(hips, tmp_path):
    path = _project(tmp_path, "watch_app", QUEUE_PROJECT, "watch")
    apps = discover_apps(path, strict=True)
    (handle,) = apps[0].resources.values()

    async def session():
        dev = DevSession(apps, api=AppsApiClient())
        await dev.start()
        first = _only(hips)["id"]
        await dev.refresh(apps)
        assert _only(hips)["id"] == first
        handle.spec.image = "registry.example.com/after:2"
        await dev.refresh(apps)
        second = _only(hips)
        await dev.stop()
        return first, second

    first, second = asyncio.run(session())

    assert second["id"] != first
    assert second["image"] == "registry.example.com/after:2"
    assert second["name"] == dev_endpoint_name("watch", "square")
    assert worker_range(second) == NONE


def test_no_disk_is_sent_unless_one_is_set(hips, tmp_path):
    path = _project(tmp_path, "disk_unset_app", QUEUE_PROJECT, "unset")

    _dev_once(path)

    (created,) = hips.calls_to("POST", ENDPOINTS)
    assert "disk" not in created.body


def test_a_set_disk_is_sent_and_kept(hips, tmp_path):
    source = QUEUE_PROJECT.replace(
        "BLACKWELL_96)", "BLACKWELL_96, container_disk_gb=12)"
    )
    path = _project(tmp_path, "disk_set_app", source, "set")

    _dev_once(path)
    _dev_once(path)

    (created,) = hips.calls_to("POST", ENDPOINTS)
    assert created.body["disk"] == 12
    assert _only(hips)["disk"] == 12
    patches = hips.calls_to("PATCH", f"{ENDPOINTS}/{_only(hips)['id']}")
    assert not [p for p in patches if "disk" in p.body]


def test_a_kept_endpoint_gets_the_default_disk_back(hips, tmp_path):
    path = _project(tmp_path, "disk_kept_app", QUEUE_PROJECT, "kept")
    _dev_once(path)
    _only(hips)["disk"] = 30

    _dev_once(path)

    assert _only(hips)["disk"] == 5
    patches = hips.calls_to("PATCH", f"{ENDPOINTS}/{_only(hips)['id']}")
    assert [p.body for p in patches if "disk" in p.body] == [{"disk": 5}]


def test_a_disk_taken_out_while_watching_goes_back_to_the_default(hips, tmp_path):
    path = _project(tmp_path, "disk_watch_app", QUEUE_PROJECT, "watched")
    apps = discover_apps(path, strict=True)
    (handle,) = apps[0].resources.values()

    async def session():
        dev = DevSession(apps, api=AppsApiClient())
        await dev.start()
        handle.spec.container_disk_gb = 40
        await dev.refresh(apps)
        with_disk = _only(hips)["disk"]
        handle.spec.container_disk_gb = None
        await dev.refresh(apps)
        without = _only(hips)["disk"]
        await dev.stop()
        return with_disk, without

    assert asyncio.run(session()) == (40, 5)


def test_a_registry_the_code_no_longer_names_is_cleared(hips, tmp_path):
    path = _project(tmp_path, "registry_gone_app", QUEUE_PROJECT, "gone")
    _dev_once(path)
    _only(hips)["registry"] = "cra_earlier"

    _dev_once(path)

    assert _only(hips)["registry"] is None
    patches = hips.calls_to("PATCH", f"{ENDPOINTS}/{_only(hips)['id']}")
    assert [p.body for p in patches if "registry" in p.body] == [{"registry": None}]


def test_a_named_registry_is_sent_and_kept(hips, tmp_path):
    hips.registries.append({"id": "cra_1", "name": "my-ghcr"})
    source = QUEUE_PROJECT.replace(
        "BLACKWELL_96)", 'BLACKWELL_96, registry_auth="my-ghcr")'
    )
    path = _project(tmp_path, "registry_named_app", source, "named")

    _dev_once(path)
    _dev_once(path)

    (created,) = hips.calls_to("POST", ENDPOINTS)
    assert created.body["registry"] == "cra_1"
    assert _only(hips)["registry"] == "cra_1"
    patches = hips.calls_to("PATCH", f"{ENDPOINTS}/{_only(hips)['id']}")
    assert not [p for p in patches if "registry" in p.body]
