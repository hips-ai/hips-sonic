# hips-serverless

Run your Python function as a serverless worker on [HIPS](https://hips.com).

Python 3.11 to 3.14. No dependencies.

## Install

Not on PyPI yet. Install it from this repository:

```sh
pip install "hips-serverless @ https://github.com/hips-ai/hips-sonic/archive/main.tar.gz#subdirectory=packages/hips-serverless"
```

## Use

```python
# handler.py
import hips_serverless


def handler(job):
    return {"message": f"Hello, {job['input'].get('name', 'World')}!"}


hips_serverless.start(handler)
```

```dockerfile
FROM python:3.12-slim
RUN pip install --no-cache-dir "hips-serverless @ https://github.com/hips-ai/hips-sonic/archive/main.tar.gz#subdirectory=packages/hips-serverless"
COPY handler.py /app/handler.py
CMD ["python", "-u", "/app/handler.py"]
```

`job["input"]` is the request's `input`. What you return is the job's `output`.

## Handlers

**Async**

```python
async def handler(job):
    return await answer(job["input"])
```

**Streaming.** Each part is sent as it is made. `output` is the list of parts.

```python
def handler(job):
    for word in job["input"]["text"].split():
        yield word
```

`start(handler, aggregate_stream=False)` leaves `output` empty.

**Errors.** Raise, or return `{"error": "..."}`. The caller sees the message.

**Progress.** Shown as `output` while the job runs.

```python
hips_serverless.progress(job, "step 1 of 2")
```

**Several jobs at once.** A number, or a function with no arguments that says
how many; it is asked again while the worker runs.

```python
hips_serverless.start(handler, concurrency=4)
```

**A fresh worker.** `start(handler, fresh_worker=True)` for every job, or
`job["fresh_worker"] = True` inside the handler for one.

## Cancel and stop

- A cancelled `async` handler is cancelled.
- A cancelled generator is closed before its next part.
- A plain function cannot be interrupted. Its answer is dropped, and HIPS
  replaces the worker if it is still running 30 seconds later.
- A stopping worker finishes the jobs it has.

## Try it on your machine

One job:

```sh
python handler.py --test-input '{"input": {"name": "Ada"}}'
```

A local server with `/run`, `/runsync`, `/status` and `/stream`:

```sh
python handler.py --serve
curl -d '{"input": {"name": "Ada"}}' http://127.0.0.1:8000/runsync
```

## Logs

One JSON line per event on stderr, with the job's id and times in
milliseconds. Never the input or the answer.

## Limits

| What | Up to |
|---|---|
| Answer | 20 MB |
| One streamed part | 1 MB |
| Progress | 64 KB |

## License

MIT
