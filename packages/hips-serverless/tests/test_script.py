"""A handler script run as its own process, as on HIPS and as tried locally."""

import json
import os
import signal
import subprocess
import sys
import textwrap
from pathlib import Path

PACKAGE = Path(__file__).resolve().parents[1]

SCRIPT = """
    import time
    import hips_serverless

    def handler(job):
        name = job["input"].get("name", "World")
        if name == "slow":
            time.sleep(1.5)
        if name == "":
            return {"error": "no name"}
        return {"message": f"Hello, {name}!"}

    hips_serverless.start(handler)
"""


def script(tmp_path: Path) -> list[str]:
    path = tmp_path / "handler.py"
    path.write_text(textwrap.dedent(SCRIPT))
    return [sys.executable, "-u", str(path)]


def env(extra: dict[str, str] | None = None) -> dict[str, str]:
    base = {k: v for k, v in os.environ.items() if not k.startswith("HIPS_")}
    base["PYTHONPATH"] = str(PACKAGE)
    return base | (extra or {})


def test_sigterm_finishes_the_job_in_hand_and_exits(tmp_path, server):
    server.offer({"name": "slow"})
    process = subprocess.Popen(
        script(tmp_path), env=env(server.env()), stderr=subprocess.PIPE, text=True
    )
    try:
        server.wait(lambda: ["job-1"] in server.pings)
        process.send_signal(signal.SIGTERM)
        _, log = process.communicate(timeout=20)
    finally:
        process.kill()

    assert process.returncode == 0, log
    assert server.result() == {"output": {"message": "Hello, slow!"}}
    assert '"event":"worker_stopped"' in log


def test_sigterm_ends_an_idle_worker_at_once(tmp_path, server):
    process = subprocess.Popen(
        script(tmp_path), env=env(server.env()), stderr=subprocess.PIPE, text=True
    )
    try:
        server.wait(lambda: server.takes and server.pings)
        process.send_signal(signal.SIGTERM)
        # The server holds a take for 5 s; the worker does not wait it out.
        _, log = process.communicate(timeout=3)
    finally:
        process.kill()

    assert process.returncode == 0, log


def run(tmp_path: Path, *arguments: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [*script(tmp_path), *arguments],
        env=env(),
        capture_output=True,
        text=True,
        timeout=20,
    )


def test_one_job_can_be_tried_without_hips(tmp_path):
    done = run(tmp_path, "--test-input", '{"input": {"name": "Ada"}}')

    assert done.returncode == 0, done.stderr
    answer = json.loads(done.stdout)
    assert answer["status"] == "COMPLETED"
    assert answer["output"] == {"message": "Hello, Ada!"}


def test_a_failed_job_tried_locally_exits_1(tmp_path):
    done = run(tmp_path, "--test-input", '{"input": {"name": ""}}')

    assert done.returncode == 1
    assert json.loads(done.stdout)["error"] == "no name"


def test_a_test_input_needs_an_input(tmp_path):
    done = run(tmp_path, "--test-input", '{"name": "Ada"}')

    assert done.returncode == 2
    assert '"input"' in done.stderr


def test_without_hips_the_script_says_how_to_try_it(tmp_path):
    done = run(tmp_path)

    assert done.returncode == 1
    assert "HIPS_WEBHOOK_GET_JOB" in done.stderr
    assert "--test-input" in done.stderr
