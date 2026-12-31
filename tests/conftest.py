"""Shared fixtures: a clean environment and the stand-in HIPS API."""

import pytest
import responses

import hips_sonic
from hips_sonic.apps import gpu

from .standin import KEY, HipsStandIn, install


@pytest.fixture(autouse=True)
def no_watcher(monkeypatch):
    """no test starts the real watcher process of `hips-sonic dev`."""
    from hips_sonic.apps import guard

    monkeypatch.setattr(guard, "_spawn", lambda: None)


@pytest.fixture(autouse=True)
def clean_env(monkeypatch, tmp_path):
    """no host overrides, no stored credentials, the stand-in key."""
    for name in (
        "HIPS_API_BASE_URL",
        "HIPS_ENDPOINT_BASE_URL",
        "HIPS_CONSOLE_URL",
        "HIPS_PROFILE",
        "HIPS_SONIC_DEV_IMAGE",
        "HIPS_SONIC_RUNTIME_REGISTRY",
        "HIPS_SONIC_RUNTIME_TAG",
        "RUNPOD_API_KEY",
        "RUNPOD_DEV_APP",
        "RUNPOD_ENDPOINT_ID",
        "RUNPOD_POD_ID",
    ):
        monkeypatch.delenv(name, raising=False)
    # `hips-sonic dev` marks its own process; an empty value reads as unset
    # and lets monkeypatch remove what a test's dev run set
    monkeypatch.setenv("HIPS_SONIC_DEV_SESSION", "")
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("HIPS_API_KEY", KEY)
    monkeypatch.setenv("HIPS_SONIC_NO_UPDATE_CHECK", "1")
    monkeypatch.setattr(hips_sonic, "api_key", KEY)
    gpu._clear_catalog_cache()
    yield
    gpu._clear_catalog_cache()


@pytest.fixture
def hips(monkeypatch):
    """the stand-in HIPS API, answering every https call of both HTTP stacks."""
    standin = HipsStandIn()
    with responses.RequestsMock(assert_all_requests_are_fired=False) as requests_mock:
        install(standin, monkeypatch, requests_mock)
        yield standin
