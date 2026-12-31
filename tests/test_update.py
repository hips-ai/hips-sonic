"""a copy that is not from an index never asks pypi or installs from it."""

from importlib import metadata
from pathlib import Path

import pytest
from click.testing import CliRunner

from hips_sonic.cli import update
from hips_sonic.cli.main import cli


class Dist:
    def __init__(self, direct_url):
        self.direct_url = direct_url

    def read_text(self, name):
        assert name == "direct_url.json"
        return self.direct_url


def installed(monkeypatch, direct_url):
    monkeypatch.setattr(metadata, "distribution", lambda name: Dist(direct_url))


def forbid_pypi(monkeypatch):
    def asked(*args, **kwargs):
        raise AssertionError("pypi was asked or installed from")

    monkeypatch.setattr(update, "fetch_pypi_metadata", asked)
    monkeypatch.setattr(update, "run_install", asked)


def test_a_copy_from_github_is_not_from_an_index(monkeypatch):
    installed(monkeypatch, '{"url": "https://github.com/hips-ai/hips-sonic.git"}')
    assert update.from_index() is False


def test_a_copy_from_pypi_is_from_an_index(monkeypatch):
    installed(monkeypatch, None)
    assert update.from_index() is True


def test_no_installed_copy_is_not_from_an_index(monkeypatch):
    def missing(name):
        raise metadata.PackageNotFoundError(name)

    monkeypatch.setattr(metadata, "distribution", missing)
    assert update.from_index() is False


def test_update_prints_the_github_command_and_leaves_pypi_alone(monkeypatch):
    installed(monkeypatch, "{}")
    forbid_pypi(monkeypatch)
    result = CliRunner().invoke(cli, ["update"])
    assert result.exit_code != 0
    assert update.GITHUB_URL in result.output


def test_the_background_check_leaves_pypi_alone(monkeypatch, tmp_path: Path):
    installed(monkeypatch, "{}")
    forbid_pypi(monkeypatch)
    monkeypatch.setattr(update, "CACHE_PATH", tmp_path / "update_check.json")
    monkeypatch.setattr(update, "_newer_version", None)
    update._run_check()
    assert update._newer_version is None
    assert not (tmp_path / "update_check.json").exists()


def test_the_readme_install_is_the_address_update_names():
    readme = (Path(__file__).parent.parent / "README.md").read_text(encoding="utf-8")
    if "Not on PyPI yet" not in readme:
        pytest.skip("published")
    assert f"pip install {update.GITHUB_URL}" in readme
    assert "pip install hips-sonic" not in readme
