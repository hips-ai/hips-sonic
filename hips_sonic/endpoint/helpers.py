"""Helper functions for the endpoint client."""

from typing import Optional

from hips_sonic.error import JobError

# Terminal job statuses; a job in any of these never changes again.
FINAL_STATES = ["COMPLETED", "FAILED", "TIMED_OUT", "CANCELLED"]

# Exception Messages
UNAUTHORIZED_MSG = "401 Unauthorized | Make sure your HIPS API key is set and valid."
API_KEY_NOT_SET_MSG = (
    "Expected `hips_sonic.api_key` to be initialized. "
    "Set HIPS_API_KEY, run `hips-sonic login`, or set "
    "`hips_sonic.api_key = 'your-key'`. "
    "Create an API key in the HIPS Console at https://console.hips.com"
)


def is_completed(status: str) -> bool:
    """Returns true if status is one of the possible final states for a serverless request."""
    return status in FINAL_STATES


def raise_for_job_state(job_id: str, status: str, error: Optional[str] = None) -> None:
    """Raise JobError when a job ended in a final state other than COMPLETED."""
    if status != "COMPLETED" and is_completed(status):
        raise JobError(job_id, status, error)
