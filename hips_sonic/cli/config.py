"""Stored credentials: one TOML file, ~/.hips/sonic/config.toml, one table per profile.

[default]
api_key = "..."
"""

import os
import tempfile
from pathlib import Path

import tomli as toml
import tomlkit

CREDENTIAL_FILE = os.path.expanduser("~/.hips/sonic/config.toml")
CREDENTIAL_FILE_SHOWN = "~/.hips/sonic/config.toml"


def set_credentials(api_key: str, profile: str = "default", overwrite=False) -> None:
    """Store an API key under a profile.

    If the profile already exists the caller must pass overwrite=True.
    """
    config = _load_config()
    if not overwrite and profile in config:
        raise ValueError(
            "Profile already exists. Use set_credentials(overwrite=True) to update."
        )
    _set_profile_values(config, profile, {"api_key": api_key})
    _write_config(config)


def _load_config() -> tomlkit.TOMLDocument:
    """the config file as an editable document, created empty if missing."""
    os.makedirs(os.path.dirname(CREDENTIAL_FILE), mode=0o700, exist_ok=True)
    Path(CREDENTIAL_FILE).touch(mode=0o600, exist_ok=True)
    with open(CREDENTIAL_FILE, "r", encoding="UTF-8") as cred_file:
        content = cred_file.read()
    try:
        return tomlkit.parse(content) if content.strip() else tomlkit.document()
    except tomlkit.exceptions.ParseError as exc:
        raise ValueError(f"{CREDENTIAL_FILE_SHOWN} is not a valid TOML file.") from exc


def _set_profile_values(
    config: tomlkit.TOMLDocument, profile: str, values: dict
) -> None:
    """set values in a profile, keeping its other keys."""
    if profile in config:
        config[profile].update(values)
    else:
        config[profile] = values


def _write_config(config: tomlkit.TOMLDocument) -> None:
    """replace the config file atomically; mkstemp keeps it owner-only."""
    cred_dir = os.path.dirname(CREDENTIAL_FILE)
    fd, tmp_path = tempfile.mkstemp(dir=cred_dir, suffix=".toml")
    try:
        with os.fdopen(fd, "w", encoding="UTF-8") as tmp_file:
            tomlkit.dump(config, tmp_file)
        os.replace(tmp_path, CREDENTIAL_FILE)
    except BaseException:
        os.unlink(tmp_path)
        raise


def check_credentials(profile: str = "default"):
    """Whether the credentials file exists and holds an api_key for the profile."""
    if not os.path.exists(CREDENTIAL_FILE):
        return False, f"{CREDENTIAL_FILE_SHOWN} does not exist."

    try:
        with open(CREDENTIAL_FILE, "rb") as cred_file:
            config = toml.load(cred_file)

        if profile not in config:
            return False, f"{CREDENTIAL_FILE_SHOWN} is missing {profile} profile."

        if "api_key" not in config[profile]:
            return (
                False,
                f"{CREDENTIAL_FILE_SHOWN} is missing api_key for {profile} profile.",
            )

    except (TypeError, ValueError):
        return False, f"{CREDENTIAL_FILE_SHOWN} is not a valid TOML file."

    return True, None


def get_credentials(profile="default"):
    """The stored values of a profile, or None.

    None when the file does not exist, is not valid TOML, or does not
    contain the requested profile.
    """
    if not os.path.exists(CREDENTIAL_FILE):
        return None

    try:
        with open(CREDENTIAL_FILE, "rb") as cred_file:
            credentials = toml.load(cred_file)
    except (TypeError, ValueError):
        return None

    if profile not in credentials:
        return None

    return credentials[profile]
