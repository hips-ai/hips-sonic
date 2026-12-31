"""calls while HIPS copies a new endpoint's image, against the stand-in."""

import asyncio
import threading

import pytest

from hips_sonic.apps import first_start
from hips_sonic.apps.api import AppsApiClient
from hips_sonic.apps.errors import AppError, AppHTTPError
from hips_sonic.apps.targets import LiveTarget, QueueClient, _headers

NOTE = "Copying your image (first time only)"
SQUARE = {
    "input": {
        "function_code": "def square(x):\n    return x * x\n",
        "function_name": "square",
        "args": [7],
    }
}
# shorter than any copy below: only a longer wait gets through
SHORT = 0.2


@pytest.fixture
def quick(monkeypatch):
    monkeypatch.setattr(first_start, "STATE_SECONDS", 0.0)
    monkeypatch.setattr(first_start, "NOTE_AFTER_SECONDS", 0.0)
    monkeypatch.setattr(first_start, "RETRY_SECONDS", 0.01)
    # a hang bound for the tests
    monkeypatch.setattr(first_start, "FIRST_START_SECONDS", 60.0)


def _endpoint(hips, **settings):
    status, endpoint, _ = hips._create({"name": "e", "image": "img", **settings})
    assert status == 200, endpoint
    return endpoint


def _client(endpoint, **kwargs):
    notes = []
    first = first_start.FirstStart(
        AppsApiClient(), endpoint["id"], note=notes.append, **kwargs
    )
    return QueueClient(endpoint["id"], _headers, first_start=first), notes


async def test_a_call_waits_for_the_copy_past_its_own_timeout(hips, quick):
    hips.copy_reads = 3
    client, notes = _client(_endpoint(hips))

    job = await client.invoke(SQUARE, timeout=SHORT)

    assert job["status"] == "COMPLETED"
    assert job["output"][0]["json_result"] == 49
    assert notes == [NOTE]


async def test_a_spawned_job_waits_for_the_copy_too(hips, quick):
    hips.copy_reads = 2
    client, notes = _client(_endpoint(hips))

    job = await client.wait(await client.run(SQUARE), timeout=SHORT)

    assert job["status"] == "COMPLETED"
    assert notes == [NOTE]


async def test_a_job_that_hangs_keeps_its_own_limit(hips, quick):
    hips.hang = True
    client, notes = _client(_endpoint(hips))

    with pytest.raises(TimeoutError, match="within 1s .last status: IN_PROGRESS"):
        await client.invoke(SQUARE, timeout=0.7)

    assert notes == []


async def test_after_the_copy_a_job_that_hangs_keeps_its_own_limit(hips, quick):
    hips.copy_reads = 2
    hips.hang = True
    client, _ = _client(_endpoint(hips))

    with pytest.raises(TimeoutError, match="last status: IN_PROGRESS"):
        await asyncio.wait_for(client.invoke(SQUARE, timeout=0.7), 30)


async def test_the_wait_for_a_copy_is_bounded(hips, quick, monkeypatch):
    monkeypatch.setattr(first_start, "FIRST_START_SECONDS", 1.0)
    hips.copy_reads = 10**6
    client, _ = _client(_endpoint(hips))

    with pytest.raises(TimeoutError, match="within 1s .last status: IN_QUEUE"):
        await client.invoke(SQUARE, timeout=SHORT)


def test_the_longest_wait_for_a_copy_is_20_minutes():
    assert first_start.FIRST_START_SECONDS == 20 * 60


async def test_a_failed_copy_ends_the_call(hips, quick):
    hips.copy_reads = 1
    hips.copy_end = "failed"
    client, _ = _client(_endpoint(hips))

    with pytest.raises(AppError, match="HIPS could not copy the image"):
        await client.invoke(SQUARE, timeout=30)


async def test_stopping_ends_a_wait_for_the_copy(hips, quick):
    hips.copy_reads = 10**6
    endpoint = _endpoint(hips)
    stopping = threading.Event()
    first = first_start.FirstStart(
        AppsApiClient(),
        endpoint["id"],
        # ^C arrives once the copy is known
        note=lambda line: stopping.set(),
        stopping=stopping,
    )
    client = QueueClient(endpoint["id"], _headers, first_start=first)

    with pytest.raises(AppError, match="stopped while the image was being copied"):
        await asyncio.wait_for(client.invoke(SQUARE, timeout=30), 30)


async def test_a_restored_endpoint_still_read_as_paused_is_asked_again(hips, quick):
    endpoint = _endpoint(hips)
    hips.stale_paused = 2
    client, _ = _client(endpoint, restored=True)

    job = await client.invoke(SQUARE, timeout=30)

    assert job["status"] == "COMPLETED"


async def test_a_paused_endpoint_nobody_restored_is_refused(hips, quick):
    client, _ = _client(_endpoint(hips, workers={"min": 0, "max": 0}))

    with pytest.raises(AppHTTPError, match="ENDPOINT_PAUSED"):
        await client.run(SQUARE)


class _Events:
    def __init__(self):
        self.lines = []

    def task_status(self, name, line):
        self.lines.append((name, line))


def _live(endpoint, events):
    return LiveTarget(
        endpoint["id"],
        "api",
        events=events,
        api=AppsApiClient(),
        lb_url=endpoint["requestUrls"]["base"],
    )


async def test_a_load_balanced_call_is_sent_again_while_copying(hips, quick):
    hips.copy_reads = 3
    endpoint = _endpoint(hips, type="LOAD_BALANCER")
    events = _Events()

    answer = await _live(endpoint, events).request(
        "POST", "/generate", {"prompt": "hi"}, timeout=SHORT
    )

    assert answer["path"] == "/generate"
    assert events.lines == [("api", NOTE)]
    sent = hips.calls_to("POST", endpoint["requestUrls"]["base"])
    assert [call.status for call in sent][-1] == 200
    assert 400 in [call.status for call in sent]


async def test_a_load_balanced_refusal_with_no_copy_is_not_retried(hips, quick):
    endpoint = _endpoint(hips, type="LOAD_BALANCER", workers={"min": 0, "max": 0})

    with pytest.raises(AppHTTPError, match="no workers available"):
        await _live(endpoint, _Events()).request("POST", "/generate", {}, timeout=30)

    assert len(hips.calls_to("POST", endpoint["requestUrls"]["base"])) == 1
