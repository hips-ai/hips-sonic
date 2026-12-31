"""Run your handler as a serverless worker on HIPS.

Example::

    import hips_serverless

    def handler(job):
        return {"message": f"Hello, {job['input'].get('name', 'World')}!"}

    hips_serverless.start(handler)
"""

import inspect
import os
import sys
from collections.abc import Callable
from typing import Any

from . import _env, _local, _worker
from ._run import Job, progress

__version__ = "0.1.0"
__all__ = ["Job", "__version__", "progress", "start"]


def start(
    handler: Callable[[Job], Any],
    *,
    concurrency: int | Callable[[], int] = 1,
    aggregate_stream: bool = True,
    fresh_worker: bool = False,
) -> None:
    """Work jobs with ``handler`` until the worker is told to stop.

    ``handler`` is a plain or ``async`` function, or a generator whose parts
    are streamed. It gets the job and returns the answer. An exception, or an
    answer with an ``error``, fails the job.

    ``concurrency`` is how many jobs run at once: a number, or a function
    with no arguments that says how many. ``aggregate_stream`` also answers a
    generator's job with all its parts. ``fresh_worker`` has HIPS start a new
    worker after every job.

    Run the script with ``--test-input '{"input": {...}}'`` to try one job,
    or with ``--serve`` for a local server.
    """
    if not callable(handler):
        raise TypeError("the handler must be a function")
    if callable(concurrency):
        _check_no_arguments(concurrency)
    options = _local.parse_args(sys.argv[1:])
    if options.test_input is not None:
        sys.exit(_local.test_input(handler, options.test_input, aggregate_stream))
    if options.serve:
        _local.serve(
            handler,
            options.host,
            int(options.port),
            concurrency=concurrency,
            aggregate_stream=aggregate_stream,
        )
        return
    try:
        settings = _env.from_env(os.environ)
    except _env.NotOnHips as missing:
        sys.exit(
            f"Not running on HIPS: {missing} not set. Try one job with "
            "--test-input '{\"input\": {}}', or a local server with --serve."
        )
    worker = _worker.Worker(
        handler,
        settings,
        concurrency=concurrency,
        aggregate_stream=aggregate_stream,
        fresh_worker=fresh_worker,
        agent=f"hips-serverless/{__version__}",
    )
    _worker.run_until_signalled(worker)


def _check_no_arguments(concurrency: Callable[[], int]) -> None:
    """Refuse at start a function that would fail every time it is asked."""
    try:
        inspect.signature(concurrency).bind()
    except TypeError:
        raise TypeError("the concurrency function takes no arguments") from None
    except ValueError:
        pass  # a function whose arguments Python cannot read
