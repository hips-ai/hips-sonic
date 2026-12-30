"""A duration the command line prints is never 0."""

import pytest
from rich.text import Text

from hips_sonic.cli import console as ui


@pytest.mark.parametrize(
    ("elapsed", "shown"),
    [
        (0.00031, "0.31ms"),
        (0.000004, "0.01ms"),
        (0.0, "0.01ms"),
        (0.5, "500.00ms"),
        (1.5, "1.5s"),
    ],
)
@pytest.mark.parametrize(
    "line",
    [
        lambda s: ui.DevEvents().request_completed("square", s),
        lambda s: ui.DevEvents().request_failed("square", s),
        lambda s: ui.entrypoint_success(s),
        lambda s: ui.entrypoint_failure(s, "boom"),
        lambda s: ui.request_completed("square", s),
        lambda s: ui.request_failed("square", s),
    ],
    ids=[
        "dev-completed",
        "dev-failed",
        "entrypoint-success",
        "entrypoint-failure",
        "completed",
        "failed",
    ],
)
def test_a_time_under_half_a_millisecond_is_never_0(line, elapsed, shown):
    with ui.console.capture() as captured:
        line(elapsed)

    assert shown in Text.from_ansi(captured.get()).plain
