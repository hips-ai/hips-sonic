"""One JSON line per event, on standard error."""

import json
import sys
import threading
from datetime import UTC, datetime

_lock = threading.Lock()


def event(name: str, job: str | None = None, **fields: object) -> None:
    """Write one event. A field ending in ``_ms`` is a time in milliseconds."""
    now = datetime.now(UTC).isoformat(timespec="milliseconds")
    parts = [f'"time":{json.dumps(now)}', f'"event":{json.dumps(name)}']
    if job is not None:
        parts.append(f'"job":{json.dumps(job)}')
    for key, value in fields.items():
        if key.endswith("_ms"):
            text = f"{max(float(value), 0.001):.3f}"
        else:
            text = json.dumps(value, default=str)
        parts.append(f"{json.dumps(key)}:{text}")
    line = "{" + ",".join(parts) + "}\n"
    with _lock:
        try:
            sys.stderr.write(line)
            sys.stderr.flush()
        except (OSError, ValueError):
            pass
