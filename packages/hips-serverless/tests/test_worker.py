import asyncio
import json
import re
import sys
import threading
import time

import pytest

import hips_serverless
from hips_serverless import _worker


def test_a_job_is_taken_run_and_answered_once(server, work):
    def handler(job):
        return {"message": f"Hello, {job['input'].get('name', 'World')}!"}

    server.offer({"name": "Ada"})
    work(handler)

    assert server.result() == {"output": {"message": "Hello, Ada!"}}
    time.sleep(0.2)
    assert len(server.results["job-1"]) == 1
    assert server.results["job-1"][0]["query"] == {"gpu": "TEST", "isStream": "false"}
    assert server.takes[0] == {"gpu": "TEST", "job_in_progress": "0"}
    headers = server.requests[0][2]
    assert headers["Authorization"] == "test-key"
    assert headers["User-Agent"] == "hips-serverless"


def test_an_async_handler(server, work):
    async def handler(job):
        await asyncio.sleep(0.01)
        return job["input"]["n"] * 2

    server.offer({"n": 21})
    work(handler)

    assert server.result() == {"output": 42}


def sync_parts(job):
    yield "a"
    yield {"b": 1}


async def async_parts(job):
    yield "a"
    await asyncio.sleep(0)
    yield {"b": 1}


@pytest.mark.parametrize("handler", [sync_parts, async_parts])
def test_a_generator_streams_each_part_and_answers_with_all(server, work, handler):
    server.offer()
    work(handler)

    assert server.result() == {"output": ["a", {"b": 1}]}
    assert server.parts["job-1"] == ["a", {"b": 1}]


def test_a_generator_can_answer_without_its_parts(server, work):
    server.offer()
    work(sync_parts, aggregate_stream=False)

    assert server.result() == {"output": []}
    assert server.parts["job-1"] == ["a", {"b": 1}]


def test_a_part_may_be_the_same_object_each_time(server, work):
    def handler(job):
        part = {}
        for n in range(3):
            part["n"] = n
            yield part

    server.offer()
    work(handler)

    assert server.result() == {"output": [{"n": 0}, {"n": 1}, {"n": 2}]}


def returns_an_error(job):
    return {"error": "the image is missing"}


def raises(job):
    raise ValueError("boom")


async def raises_async(job):
    raise KeyError("gone")


def yields_an_error(job):
    yield {"error": "half way"}
    yield "never"


def leaves(job):
    sys.exit(3)


async def leaves_async(job):
    sys.exit(3)


@pytest.mark.parametrize(
    ("handler", "error"),
    [
        (returns_an_error, "the image is missing"),
        (raises, "boom"),
        (raises_async, "'gone'"),
        (yields_an_error, "half way"),
        (leaves, "3"),
        (leaves_async, "the handler raised SystemExit"),
        (lambda job: {1, 2}, "not valid JSON"),
        (lambda job: float("nan"), "not valid JSON"),
        (lambda job: "\ud800", "not valid JSON"),
        (lambda job: "x" * 20_000_001, "larger than 20000000 bytes"),
    ],
)
def test_a_failure_fails_the_job_and_not_the_worker(server, work, handler, error):
    server.offer()
    work(handler)

    assert error in server.result()["error"]
    assert set(server.result()) == {"error"}

    server.offer(job_id="job-2")
    assert server.result("job-2")


def test_progress_is_posted_before_the_answer(server, work):
    def handler(job):
        hips_serverless.progress(job, "step 1 of 2")
        hips_serverless.progress(job, {"step": 2})
        return "done"

    server.offer()
    work(handler)

    assert server.result() == {"output": "done"}
    assert server.progress["job-1"] == ["step 1 of 2", {"step": 2}]


def test_progress_that_cannot_be_sent_does_not_fail_the_job(server, work):
    def handler(job):
        hips_serverless.progress(job, "x" * 70_000)
        hips_serverless.progress(job, {1})
        return "done"

    server.offer()
    work(handler)

    assert server.result() == {"output": "done"}
    assert "job-1" not in server.progress


@pytest.mark.parametrize("concurrency", [3, lambda: 3])
def test_several_jobs_run_at_once(server, work, concurrency):
    together = threading.Barrier(3, timeout=10)

    def handler(job):
        together.wait()
        return job["input"]

    for n in range(3):
        server.offer(n, f"job-{n}")
    work(handler, concurrency=concurrency)

    for n in range(3):
        assert server.result(f"job-{n}") == {"output": n}


def test_the_number_of_jobs_at_once_is_asked_again(server, work):
    wanted = [1]
    running = threading.Semaphore(0)
    release = threading.Event()

    def handler(job):
        running.release()
        release.wait(10)

    work(handler, concurrency=lambda: wanted[0])
    server.offer(job_id="a")
    server.offer(job_id="b")
    assert running.acquire(timeout=5)
    assert not running.acquire(timeout=1.5)
    wanted[0] = 2
    assert running.acquire(timeout=5)
    release.set()


def test_a_concurrency_function_that_wants_arguments_is_refused(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["handler.py"])

    with pytest.raises(TypeError, match="takes no arguments"):
        hips_serverless.start(lambda job: None, concurrency=lambda running: 4)


@pytest.mark.parametrize("per_job", [False, True])
def test_a_fresh_worker_is_asked_for_with_the_answer(server, work, per_job):
    def handler(job):
        job["fresh_worker"] = per_job
        return "ok"

    server.offer()
    server.offer(job_id="job-2")
    work(handler, fresh_worker=not per_job)

    assert server.result() == {"output": "ok", "stopPod": True}
    # Nothing more is taken while HIPS replaces the worker.
    time.sleep(1)
    assert "job-2" not in server.results


def test_pings_name_every_job_in_hand(server, work):
    release = threading.Event()
    work(lambda job: release.wait(10), concurrency=2)
    server.offer(job_id="a")
    server.offer(job_id="b")

    server.wait(lambda: any(sorted(ids) == ["a", "b"] for ids in server.pings))
    release.set()


def test_a_cancelled_async_job_stops(server, work):
    started, stopped = threading.Event(), threading.Event()

    async def handler(job):
        if job["id"] != "job-1":
            return "next"
        started.set()
        try:
            await asyncio.sleep(30)
        finally:
            stopped.set()

    server.offer()
    work(handler)
    assert started.wait(5)
    server.stops.put("job-1")

    assert stopped.wait(5)
    server.offer(job_id="job-2")
    assert server.result("job-2") == {"output": "next"}
    assert "job-1" not in server.results


@pytest.mark.parametrize("asynchronous", [False, True])
def test_a_cancelled_generator_is_closed(server, work, asynchronous):
    stopped = threading.Event()

    def endless(job):
        try:
            while True:
                yield "part"
                time.sleep(0.05)
        finally:
            stopped.set()

    async def endless_async(job):
        try:
            while True:
                yield "part"
                await asyncio.sleep(0.05)
        finally:
            stopped.set()

    server.offer()
    work(endless_async if asynchronous else endless)
    server.wait(lambda: "job-1" in server.parts)
    server.stops.put("job-1")

    assert stopped.wait(5)
    time.sleep(0.3)
    assert "job-1" not in server.results


def test_a_cancelled_plain_function_keeps_its_id_until_it_returns(server, work):
    started, release = threading.Event(), threading.Event()

    def handler(job):
        started.set()
        release.wait(20)
        return "too late"

    server.offer()
    stop, thread = work(handler)
    assert started.wait(5)
    server.stops.put("job-1")
    time.sleep(0.5)
    seen = len(server.pings)
    server.wait(lambda: len(server.pings) > seen)
    assert server.pings[-1] == ["job-1"]

    # Stopping does not wait for it.
    stop.set()
    thread.join(5)
    assert not thread.is_alive()
    release.set()
    assert "job-1" not in server.results


def test_a_result_is_sent_again_after_a_network_fault(server, work):
    server.drop_results = 2
    server.offer()
    work(lambda job: "kept")

    assert server.result() == {"output": "kept"}
    time.sleep(0.2)
    assert len(server.results["job-1"]) == 1


def test_a_refused_result_is_not_sent_again(server, work, capsys):
    server.result_status = 404
    server.offer()
    work(lambda job: "x")

    server.result()
    time.sleep(1.5)
    assert len(server.results["job-1"]) == 1
    assert '"event":"result_lost"' in capsys.readouterr().err


def test_a_part_the_server_may_hold_is_not_sent_twice(server, work):
    server.drop_parts = 1
    server.offer()
    work(sync_parts)

    assert server.result() == {"output": ["a", {"b": 1}]}
    assert server.parts["job-1"] == ["a", {"b": 1}]


def test_told_to_stop_the_job_in_hand_is_finished(server, work):
    started = threading.Event()

    def handler(job):
        started.set()
        time.sleep(1)
        return "finished"

    server.offer()
    stop, thread = work(handler)
    assert started.wait(5)
    stop.set()
    thread.join(10)

    assert not thread.is_alive()
    assert server.results["job-1"][0]["output"] == "finished"


def test_a_job_arriving_as_the_worker_stops_is_not_lost(server, work):
    server.offer()
    stop, thread = work(lambda job: "done")
    server.wait(lambda: server.takes)
    stop.set()
    thread.join(10)

    # Either it was never handed out, or it was answered.
    assert server.jobs.qsize() == 1 or "job-1" in server.results


def test_logs_are_json_lines_without_input_or_answer(server, work, capsys):
    def handler(job):
        if job["id"] == "job-2":
            raise ValueError(job["input"])
        return "answer-marker"

    server.offer("input-marker")
    server.offer("input-marker", "job-2")
    stop, thread = work(handler)
    server.result()
    server.result("job-2")
    stop.set()
    thread.join(10)

    text = capsys.readouterr().err
    lines = [json.loads(line) for line in text.splitlines()]
    assert {"worker_started", "job_taken", "job_done", "result_sent"} <= {
        line["event"] for line in lines
    }
    done = [line for line in lines if line["event"] == "job_done"]
    assert [line["job"] for line in done] == ["job-1", "job-2"]
    assert done[1]["error_type"] == "ValueError"
    times = re.findall(r'"\w+_ms":([0-9.]+)', text)
    assert times and all(re.fullmatch(r"\d+\.\d{3}", t) for t in times)
    assert all(float(t) > 0 for t in times)
    for secret in ("input-marker", "answer-marker", "test-key"):
        assert secret not in text


def test_the_count_of_jobs_at_once_is_kept_in_bounds():
    assert [_worker.clamp(n) for n in (0, 1, 9, 10_000)] == [1, 1, 9, 256]
