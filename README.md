# HIPS Sonic

HIPS Sonic runs your Python functions and classes on HIPS's serverless GPUs.
Decorate a function, call it, and it runs on a GPU worker; HIPS starts the
workers when calls arrive and stops them when they end.

Compatible with Runpod Flash: a project written for Runpod's Python SDK moves
by changing one import line.

```python
import hips_sonic as runpod
```

HIPS Sonic is an independent project of HIPS. It is not affiliated with, endorsed by or sponsored by Runpod. Runpod and Flash are trademarks of their owners.

## Install

```sh
pip install hips-sonic
```

HIPS Sonic needs Python 3.11 or later.

## Sign in

```sh
hips-sonic login
```

This opens the HIPS Console's API key page and stores the key you paste in
`~/.hips/sonic/config.toml`. You can also set `HIPS_API_KEY`.

The key needs Full access, not "Inference only".

## A first function

```python
# main.py
import hips_sonic
from hips_sonic import App, GpuGroup

app = App("hello")


@app.queue(gpu=GpuGroup.BLACKWELL_96)
def square(x: int) -> int:
    return x * x


@hips_sonic.local_entrypoint
def main():
    print(square.remote(x=7))
```

```sh
hips-sonic dev main.py --once
```

`hips-sonic dev` starts an endpoint for each resource and runs your entry
point. Without `--once` it watches your files and runs again on every change.

The first start of a new image takes a few minutes while HIPS copies it. On
exit the endpoints are kept with 0 workers, so the next run skips the copy.

The container disk is held in memory today: 5 GB unless you set
`container_disk_gb`.

- `--rm` deletes them on exit.
- `hips-sonic undeploy --app NAME` deletes kept ones. Do this after pushing
  a new image under the same tag.

An `@app.api` class serves HTTP routes on its own URL:

```python
from hips_sonic import post


@app.api(gpu=GpuGroup.BLACKWELL_96)
class Inference:
    @post("/generate")
    async def generate(self, body: dict):
        return {"text": body["prompt"].upper()}
```

## What this version does

- `App`, `@app.queue`, `@app.api`, `.remote`, `.spawn`, `.stream` and
  `.local`, `@local_entrypoint`, `Secret`, `NetworkVolume`, the endpoint
  client and the GPU names.
- `gpu=` takes up to 128 GPU groups, or `"any"`. `gpu_priority=` picks among
  them: `"listed"`, `"fastest"` or `"cheapest"`.
- `mounts=` puts an endpoint's `NetworkVolume` at a path of your own:
  `mounts={"/data": NetworkVolume("models")}`.
- `hips-sonic dev`, `login`, `undeploy`, `secret` and `update`.
- Every worker runs on a GPU. `cpu=` is refused, and so is `@app.task`,
  which needs GPU pods. `hips-sonic deploy` and calls from one resource to
  another arrive in a later version.

## Help

The HIPS Docs are at https://hips.com/docs.

## License

MIT. See LICENSE and NOTICE.
