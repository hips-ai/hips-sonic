"""`hips-sonic dev` against the stand-in HIPS API."""

import textwrap
from pathlib import Path

from click.testing import CliRunner

from hips_sonic.apps.utils.names import dev_endpoint_name
from hips_sonic.cli.main import cli

from .standin import API_BASE, API_HOST, KEY, QUEUE_BASE, QUEUE_HOST, worker_range

QUEUE_PROJECT = """
import hips_sonic
from hips_sonic import App, GpuGroup

app = App("{app}")


@app.queue(gpu=GpuGroup.BLACKWELL_96)
def square(x: int) -> int:
    return x * x


@hips_sonic.local_entrypoint
def main():
    result = square.remote(x=7)
    assert result == 49, result
"""

API_PROJECT = """
import hips_sonic
from hips_sonic import App, post

app = App("{app}")


@app.api(gpu="BLACKWELL_96")
class Inference:
    @post("/generate")
    async def generate(self, body: dict):
        return body


@hips_sonic.local_entrypoint
def main():
    answer = Inference.post("/generate", {{"prompt": "hi"}})
    assert answer["path"] == "/generate", answer
"""


def _project(tmp_path: Path, module: str, source: str, app: str) -> Path:
    path = tmp_path / "project" / f"{module}.py"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(textwrap.dedent(source.format(app=app)))
    return path


def _dev_once(path: Path):
    result = CliRunner().invoke(
        cli, ["dev", str(path), "--once"], catch_exceptions=False
    )
    assert result.exit_code == 0, result.output
    return result


def test_dev_once_creates_the_endpoint_on_hips_and_runs_the_job(hips, tmp_path):
    path = _project(tmp_path, "sq_queue_app", QUEUE_PROJECT, "sq-queue")

    _dev_once(path)

    creates = hips.calls_to("POST", f"{API_BASE}/v2/serverless")
    assert len(creates) == 1
    create = creates[0]
    assert create.status == 200, create.answer
    assert create.body["name"] == dev_endpoint_name("sq-queue", "square")
    assert create.body["name"].startswith("dev-sq-queue-square-")
    assert create.body["type"] == "QUEUE"
    assert create.body["gpu"]["pools"] == ["BLACKWELL_96"]
    endpoint_id = create.answer["id"]

    runs = hips.calls_to("POST", f"{QUEUE_BASE}/{endpoint_id}/runsync")
    assert len(runs) == 1
    assert runs[0].status == 200
    assert runs[0].answer["status"] == "COMPLETED"
    assert runs[0].answer["output"] == [{"success": True, "json_result": 49}]

    # the session keeps what it made, with no workers and no waiting jobs
    assert not hips.calls_to("DELETE", API_BASE)
    assert worker_range(hips.endpoints[endpoint_id]) == (0, 0)
    assert hips.calls_to("POST", f"{QUEUE_BASE}/{endpoint_id}/purge-queue")

    # HIPS's hosts only, REST only, HIPS's headers on every call
    assert {c.host for c in hips.calls} == {API_HOST, QUEUE_HOST}
    assert not [c for c in hips.calls if c.path.endswith("/graphql")]
    for call in hips.calls:
        assert call.headers["authorization"] == f"Bearer {KEY}"
        assert call.headers["x-hips-source"] == "sonic"
        assert call.headers["user-agent"].startswith("HIPS-Sonic/")


def test_dev_worker_template_carries_no_buyer_key(hips, tmp_path):
    path = _project(tmp_path, "sq_key_app", QUEUE_PROJECT, "sq-key")

    _dev_once(path)

    (create,) = hips.calls_to("POST", f"{API_BASE}/v2/serverless")
    env = create.body["env"]
    assert KEY not in env.values()
    assert not {"RUNPOD_API_KEY", "RUNPOD_AI_API_KEY", "HIPS_API_KEY"} & set(env)
    assert env["RUNPOD_DEV_APP"] == "sq-key"
    assert env["RUNPOD_DEV_RESOURCE"] == "square"


def test_api_resource_is_called_on_the_host_its_deployment_answered(hips, tmp_path):
    path = _project(tmp_path, "sq_api_app", API_PROJECT, "sq-api")

    _dev_once(path)

    (create,) = hips.calls_to("POST", f"{API_BASE}/v2/serverless")
    assert create.body["type"] == "LOAD_BALANCER"
    endpoint_id = create.answer["id"]
    base = create.answer["requestUrls"]["base"]
    assert base.startswith("https://dep-") and base.endswith(".hips.run")

    syncs = hips.calls_to("POST", f"{base}/_runpod/sync")
    routes = hips.calls_to("POST", f"{base}/generate")
    assert len(syncs) == 1 and syncs[0].status == 200
    assert len(routes) == 1 and routes[0].status == 200
    assert routes[0].body == {"prompt": "hi"}
    assert hips.synced[endpoint_id]["resource"] == "Inference"
    # never a host built from the endpoint id
    assert not [c for c in hips.calls if endpoint_id in c.host]
    assert not [c for c in hips.calls if c.unreachable]


def test_a_job_that_outlasts_the_wait_is_read_on_the_queue_host(hips, tmp_path):
    hips.hold_jobs = True
    path = _project(tmp_path, "sq_held_app", QUEUE_PROJECT, "sq-held")

    _dev_once(path)

    (create,) = hips.calls_to("POST", f"{API_BASE}/v2/serverless")
    endpoint_id = create.answer["id"]
    (run,) = hips.calls_to("POST", f"{QUEUE_BASE}/{endpoint_id}/runsync")
    assert run.answer["status"] == "IN_QUEUE"
    reads = hips.calls_to(
        "GET", f"{QUEUE_BASE}/{endpoint_id}/status/{run.answer['id']}"
    )
    assert reads and reads[-1].answer["status"] == "COMPLETED"
    assert reads[-1].answer["output"] == [{"success": True, "json_result": 49}]
