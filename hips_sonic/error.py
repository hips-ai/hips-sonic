"""The error classes of the hips_sonic package."""

from typing import Optional

import requests

# The header HIPS names a request in.
REQUEST_ID_HEADER = "x-hips-request-id"


def named(code: Optional[str], request_id: Optional[str]) -> str:
    """A refusal's code and request id, as the end of its line."""
    parts = [("code", code), ("request id", request_id)]
    details = ", ".join(f"{name}: {value}" for name, value in parts if value)
    return f" ({details})" if details else ""


class SonicError(Exception):
    """
    Base class for all hips_sonic errors
    """

    def __init__(self, message: Optional[str] = None):
        super().__init__(message)
        self.message = message

    def __str__(self):
        if self.message:
            return self.message
        return super().__str__()


class AuthenticationError(SonicError):
    """
    Raised when authentication fails
    """


class QueryError(SonicError):
    """
    Raised when an API request fails

    ``code`` and ``request_id`` are None where the answer had none.
    """

    def __init__(
        self,
        message: Optional[str] = None,
        query: Optional[str] = None,
        status_code: Optional[int] = None,
        errors: Optional[list[str]] = None,
        code: Optional[str] = None,
        request_id: Optional[str] = None,
    ):
        super().__init__(message)
        self.query = query
        self.status_code = status_code
        self.errors = errors or []
        self.code = code
        self.request_id = request_id

    def __str__(self):
        # HIPS says why in errors; its message may only say that it refused
        line = super().__str__() + named(self.code, self.request_id)
        return "\n".join([line, *map(str, self.errors)])


class RateLimitError(QueryError):
    """A REST quota exceeds the request's retry or wait budget."""

    def __init__(
        self,
        message: str,
        query: str,
        retry_after: float,
        errors: Optional[list[str]] = None,
        code: Optional[str] = None,
        request_id: Optional[str] = None,
    ):
        super().__init__(
            message,
            query,
            status_code=429,
            errors=errors,
            code=code,
            request_id=request_id,
        )
        self.retry_after = retry_after


class EndpointRequestError(requests.HTTPError):
    """HIPS refused a request on the endpoint client.

    ``str()`` gives the status, what HIPS answered, the code and the request
    id on one line. ``status_code``, ``message``, ``code`` and ``request_id``
    hold the same; each but the status is None where the answer had none.
    """

    def __init__(
        self,
        text: str,
        *,
        status_code: int,
        message: Optional[str] = None,
        code: Optional[str] = None,
        request_id: Optional[str] = None,
        response: Optional[requests.Response] = None,
    ):
        super().__init__(text, response=response)
        self.status_code = status_code
        self.message = message
        self.code = code
        self.request_id = request_id


class EndpointUnauthorizedError(EndpointRequestError, RuntimeError):
    """A 401. Also a RuntimeError, which this client raises for one."""


class JobError(SonicError):
    """A serverless job ended FAILED, TIMED_OUT or CANCELLED.

    Raised by Endpoint.run_sync and Job.output instead of returning None,
    so a failed job can't be mistaken for a handler that returned None.
    """

    def __init__(self, job_id: str, status: str, error: Optional[str] = None):
        detail = f": {error}" if error else ""
        super().__init__(f"job {job_id} {status}{detail}")
        self.job_id = job_id
        self.status = status
        self.error = error
