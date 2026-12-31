import threading

import pytest
from job_server import JobServer

from hips_serverless import _env, _worker


@pytest.fixture
def server():
    server = JobServer()
    yield server
    server.close()


@pytest.fixture
def work(server):
    """Start a worker on the job server; it is stopped after the test."""
    running = []

    def start(handler, **options):
        settings = _env.from_env(server.env())
        worker = _worker.Worker(handler, settings, **options)
        stop = threading.Event()
        thread = threading.Thread(target=worker.run, args=(stop,), daemon=True)
        thread.start()
        running.append((stop, thread))
        return stop, thread

    yield start
    for stop, _ in running:
        stop.set()
    for _, thread in running:
        thread.join(15)
        assert not thread.is_alive(), "the worker did not stop"
