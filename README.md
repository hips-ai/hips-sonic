# HIPS Sonic

HIPS Sonic runs your Python functions and classes on HIPS's serverless GPUs.
Decorate a function, call it, and it runs on a GPU worker; HIPS starts the
workers when calls arrive and stops them when they end.

Compatible with Runpod Flash: a project written for Runpod's Python SDK moves
by changing one import line.

```python
import hips_sonic as runpod
```

<!-- PENDING: the next line's wording awaits the company's approval. Remove
this comment once it is approved, before the repository is published. -->
Runpod Flash is Runpod's product. HIPS is not affiliated with Runpod.

## Install

```sh
pip install hips-sonic
```

HIPS Sonic needs Python 3.11 or later. Each release on PyPI lists the SHA-256
of its files, and pip checks them when you install with `--require-hashes`.

## Sign in

```sh
hips-sonic login
```

This opens the HIPS Console's API key page and stores the key you paste in
`~/.hips/sonic/config.toml`. You can also set `HIPS_API_KEY`.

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

`hips-sonic dev` starts a temporary endpoint for each resource, runs your
entry point, and deletes the endpoints when it exits. Without `--once` it
watches your files and runs again on every change.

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
- `hips-sonic dev`, `login`, `undeploy`, `secret` and `update`.
- Every worker runs on a GPU. `cpu=` is refused, and so is `@app.task`,
  which needs GPU pods. `hips-sonic deploy` and calls from one resource to
  another arrive in a later version.

## Help

The HIPS Docs are at https://hips.com/docs.

## License

MIT. See LICENSE and NOTICE.
