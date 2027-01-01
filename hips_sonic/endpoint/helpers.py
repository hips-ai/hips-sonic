"""Helper functions for the endpoint client."""

import json
from typing import Mapping, Optional

import requests

from hips_sonic.error import (
    EndpointRequestError,
    EndpointUnauthorizedError,
    JobError,
    REQUEST_ID_HEADER,
    named,
)

# How much of an answer that is not JSON goes into the exception.
BODY_EXCERPT_LIMIT = 200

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


def refusal(
    status_code: int,
    body: str,
    headers: Mapping[str, str],
    response: Optional[requests.Response] = None,
) -> EndpointRequestError:
    """The exception for a refused request, built from the answer itself.

    HIPS answers ``{"error": {"message", "code", ...}}``; the queue's own
    refusals are problem documents with ``detail`` and sometimes ``code``.
    """
    try:
        payload = json.loads(body)
    except ValueError:
        payload = None
    if not isinstance(payload, dict):
        payload = {}
    fields = payload.get("error")
    if not isinstance(fields, dict):
        fields = payload

    message = fields.get("message") or fields.get("detail") or fields.get("title")
    if not message:
        message = " ".join(body.split())[:BODY_EXCERPT_LIMIT] or None
    code = fields.get("code")
    request_id = headers.get(REQUEST_ID_HEADER) or fields.get("request_id")

    if status_code == 401:
        kind = EndpointUnauthorizedError
        text = f"401 Unauthorized | {message}" if message else UNAUTHORIZED_MSG
    else:
        kind = EndpointRequestError
        text = f"HTTP {status_code}: {message}" if message else f"HTTP {status_code}"
    return kind(
        text + named(code, request_id),
        status_code=status_code,
        message=message,
        code=code,
        request_id=request_id,
        response=response,
    )


def raise_for_job_state(job_id: str, status: str, error: Optional[str] = None) -> None:
    """Raise JobError when a job ended in a final state other than COMPLETED."""
    if status != "COMPLETED" and is_completed(status):
        raise JobError(job_id, status, error)
