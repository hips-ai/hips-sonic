import json
import threading
import time
import urllib.error
import urllib.request

import pytest

import hips_serverless
from hips_serverless import _local


def handler(job):
    value = job["input"]
    if value == "parts":
        return (part for part in ["a", "b"])
    if value == "fail":
        raise ValueError("boom")
    hips_serverless.progress(job, "half")
    if value == "slow":
        time.sleep(1)
    return {"echo": value}


@pytest.fixture
def local():
    server = _local.local_server(handler, "127.0.0.1", 0)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()
    server.server_close()


def call(url, body=None, headers=None):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url, data=data, headers=headers or {})
    try:
        with urllib.request.urlopen(request, timeout=10) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, json.load(error)


def test_runsync_answers_as_hips_does(local):
    status, answer = call(f"{local}/runsync", {"input": 7})

    assert status == 200
    assert list(answer) == ["delayTime", "executionTime", "id", "output", "status"]
    assert answer["output"] == {"echo": 7}
    assert answer["status"] == "COMPLETED"


def test_run_then_status(local):
    status, queued = call(f"{local}/run", {"input": "slow"})
    assert (status, queued["status"]) == (200, "IN_QUEUE")

    seen = []
    while not seen or seen[-1]["status"] != "COMPLETED":
        time.sleep(0.1)
        seen.append(call(f"{local}/status/{queued['id']}")[1])
    assert {"status": "IN_PROGRESS", "output": "half"}.items() <= seen[0].items()


def test_a_failed_job(local):
    answer = call(f"{local}/v2/any/runsync", {"input": "fail"})[1]

    assert answer["status"] == "FAILED"
    assert answer["error"] == "boom"
    assert answer["retries"] == 0


def test_each_streamed_part_is_read_once(local):
    answer = call(f"{local}/runsync", {"input": "parts"})[1]
    stream = f"{local}/stream/{answer['id']}"

    assert call(stream)[1]["stream"] == [{"output": "a"}, {"output": "b"}]
    assert call(stream)[1]["stream"] == []
    assert answer["output"] == ["a", "b"]


@pytest.mark.parametrize("body", [{}, {"input": None}, [1]])
def test_a_body_without_input_is_refused(local, body):
    status, problem = call(f"{local}/run", body)

    assert status == 400
    assert problem["status"] == 400


def test_a_web_page_cannot_run_the_handler(local):
    page = {"Origin": "https://example.org"}
    assert call(f"{local}/run", {"input": 1}, page)[0] == 403
    rebound = {"Host": "example.org"}
    assert call(f"{local}/run", {"input": 1}, rebound)[0] == 403


def test_an_unknown_job_is_not_found(local):
    assert call(f"{local}/status/nothing")[0] == 404
