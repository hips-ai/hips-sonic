"""errors raised by the apps surface."""

from yarl import URL


class AppError(Exception):
    """base error for the apps sdk."""


class AppHTTPError(AppError):
    """an http failure with a sanitized request url and response excerpt."""

    def __init__(self, method: str, url: str, status: int, body_excerpt: str = ""):
        self.method = method
        self.url = str(URL(url).with_user(None).with_query(None).with_fragment(None))
        self.status = status
        self.body_excerpt = body_excerpt
        detail = f": {body_excerpt}" if body_excerpt else ""
        super().__init__(f"HTTP {status} ({method} {self.url}){detail}")


class EndpointNotFound(AppError):
    """a resource was invoked but is not deployed."""

    def __init__(self, app_name: str, resource_name: str):
        self.app_name = app_name
        self.resource_name = resource_name
        super().__init__(
            f"'{resource_name}' in app '{app_name}' is not running. "
            f"run it in `hips-sonic dev`, or use .local() to run it here."
        )


class RemoteExecutionError(AppError):
    """the remote worker reported a failure executing the function."""


class JobStatusError(AppHTTPError):
    """a job-status request failed with an http error."""

    def __init__(
        self, job_id: str, status: int, method: str, url: str, body_excerpt: str = ""
    ):
        self.job_id = job_id
        super().__init__(method, url, status, body_excerpt)
        self.args = (f"could not retrieve status for job '{job_id}': {self.args[0]}",)


class JobNotFound(AppHTTPError):
    """a job-scoped request (cancel, retry, stream) named an unknown job."""

    def __init__(self, job_id: str, method: str, url: str, body_excerpt: str = ""):
        self.job_id = job_id
        super().__init__(method, url, 404, body_excerpt)
        self.args = (f"job '{job_id}' was not found: {self.args[0]}",)


class ScheduleNotSupported(AppError):
    """@schedule requires backend support that is not yet available."""

    def __init__(self) -> None:
        super().__init__(
            "recurring schedules are not offered by HIPS yet. "
            "the @schedule decorator records intent but cannot be deployed."
        )


class NotOffered(AppError):
    """a part of the api that HIPS does not offer, with the reason why.

    `reason` is the plain sentence shown to the developer; `what` names
    the refused feature.
    """

    def __init__(self, what: str, reason: str):
        self.what = what
        self.reason = reason
        super().__init__(f"{what} is not offered on HIPS: {reason}")


# the reasons, worded once so the cli, the sdk and the tests agree
CPU_REFUSED = (
    "HIPS runs every serverless worker on a GPU; there are no CPU workers. "
    "Remove cpu= and set gpu= instead."
)
TASK_REFUSED = (
    "tasks run on GPU pods, which HIPS does not offer yet. "
    "Use @app.queue for a function that runs once per call."
)
DEPLOY_LATER = (
    "deployed apps arrive in a later version of HIPS Sonic. "
    "Run your resources with `hips-sonic dev` until then."
)
NESTED_LATER = (
    "calls from one resource to another arrive in a later version of HIPS "
    "Sonic, with credentials scoped to the app. A dev worker holds no key of "
    "yours, so it cannot call another resource."
)
GLOBAL_VOLUME_REFUSED = "HIPS offers network volumes only. Use NetworkVolume instead."
MODEL_REFUSED = (
    "cached models are not offered yet. The image and its network volume "
    "carry the worker's model."
)
ENDPOINT_TEMPLATE_REFUSED = (
    "the endpoint asks for a setting HIPS's endpoint API does not take"
)


class InvalidResourceError(AppError):
    """a decorator was applied to an unsupported target or with bad config."""
