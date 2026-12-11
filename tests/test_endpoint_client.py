"""The endpoint client calls HIPS's queue host with HIPS's headers."""

import hips_sonic

from .standin import KEY, QUEUE_BASE


def test_run_sync_calls_the_queue_host(hips):
    _, created, _ = hips._create(
        {
            "name": "client",
            "image": "ghcr.io/example/worker:1",
            "gpu": {"pools": ["BLACKWELL_96"]},
        }
    )
    endpoint = hips_sonic.Endpoint(created["id"])

    run = endpoint.run(
        {"input": {"function_name": "f", "function_code": "def f():\n    return 1\n"}}
    )
    assert run.job_id

    (call,) = hips.calls_to("POST", f"{QUEUE_BASE}/{created['id']}/run")
    assert call.headers["authorization"] == f"Bearer {KEY}"
    assert call.headers["x-hips-source"] == "sonic"
    assert call.headers["user-agent"].startswith("HIPS-Sonic/")
