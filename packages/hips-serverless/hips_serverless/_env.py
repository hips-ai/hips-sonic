"""What HIPS tells a worker through its environment."""

from collections.abc import Mapping
from dataclasses import dataclass

_NAMES = {
    "take_url": "HIPS_WEBHOOK_GET_JOB",
    "ping_url": "HIPS_WEBHOOK_PING",
    "result_url": "HIPS_WEBHOOK_POST_OUTPUT",
    "stream_url": "HIPS_WEBHOOK_POST_STREAM",
    "api_key": "HIPS_AI_API_KEY",
}


class NotOnHips(Exception):
    """The environment does not describe a HIPS job server."""


@dataclass(frozen=True)
class Settings:
    """Where the worker's jobs come from and where its answers go."""

    take_url: str
    ping_url: str
    result_url: str
    stream_url: str
    api_key: str
    ping_seconds: float

    @property
    def stop_url(self) -> str | None:
        """Where cancelled jobs are listed, beside the take route."""
        if "/job-take/" not in self.take_url:
            return None
        return self.take_url.replace("/job-take/", "/job-stop/", 1)


def from_env(env: Mapping[str, str]) -> Settings:
    """Read the settings, or say which are missing."""
    missing = [name for name in _NAMES.values() if not env.get(name)]
    if missing:
        raise NotOnHips(", ".join(missing))
    try:
        ping_seconds = int(env.get("HIPS_PING_INTERVAL", "")) / 1000
    except ValueError:
        ping_seconds = 10.0
    return Settings(
        ping_seconds=max(ping_seconds, 1.0),
        **{field: env[name] for field, name in _NAMES.items()},
    )
