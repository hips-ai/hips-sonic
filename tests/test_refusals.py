"""What HIPS does not offer is refused with its reason."""

import pytest

from hips_sonic import App, NotOffered
from hips_sonic.apps.errors import CPU_REFUSED, TASK_REFUSED
from hips_sonic.apps.gpu import gpu_ids_value
from hips_sonic.apps.spec import ResourceKind, ResourceSpec


def test_cpu_is_refused_with_its_reason():
    app = App("refuse-cpu")
    with pytest.raises(NotOffered) as queue:
        app.queue(cpu="cpu3c-2-4")
    with pytest.raises(NotOffered) as api:
        app.api(cpu=["cpu5c-4-8"])
    with pytest.raises(NotOffered) as spec:
        ResourceSpec(kind=ResourceKind.QUEUE, name="x", cpu="cpu3c-2-4").validate()
    for refused in (queue, api, spec):
        assert refused.value.reason == CPU_REFUSED
        assert "GPU" in str(refused.value)


def test_task_is_refused_with_its_reason():
    app = App("refuse-task")
    with pytest.raises(NotOffered) as bare:

        @app.task
        def train():
            pass

    with pytest.raises(NotOffered) as called:
        app.task(gpu="BLACKWELL_96")
    for refused in (bare, called):
        assert refused.value.reason == TASK_REFUSED
        assert "GPU pods" in str(refused.value)


def test_any_gpu_is_the_groups_a_certified_machine_holds():
    from hips_sonic.apps.gpu import _parse_catalog

    from .standin import GPUS

    members = _parse_catalog({"gpus": GPUS})
    assert gpu_ids_value(None, pool_members=members) == "BLACKWELL_96"
    assert gpu_ids_value(["any"], pool_members=members) == "BLACKWELL_96"
    # a device name selects its whole group
    assert gpu_ids_value(["NVIDIA GeForce RTX 4090"], pool_members=members) == "ADA_24"
    with pytest.raises(NotOffered):
        gpu_ids_value(None, pool_members={})
