"""A refused request raises with what HIPS answered."""

import aiohttp
import pytest
import responses

import hips_sonic
from hips_sonic import error
from hips_sonic._hosts import api_base_url
from hips_sonic.api.rest import run_rest_request, run_rest_request_async

from .standin import QUEUE_BASE

RUN_URL = f"{QUEUE_BASE}/ep/run"

CREDIT = "The workspace has no credit left. Add credit at console.hips.com/billing."
BUDGET = "The workspace has reached its budget cap."
SPEND_CAP = "The key's spend cap is reached for this month."
SCOPE = "Deployment management needs a full key."
BAD_KEY = (
    "Invalid API key or access token. Keys start with hips_live_, access tokens "
    "with hips_at_, and either is sent as Authorization: Bearer <value>."
)

# HIPS's 402 codes on a queue endpoint
PAYMENT_REFUSALS = [
    ("insufficient_credit", CREDIT),
    ("budget_exceeded", BUDGET),
    ("key_spend_cap_reached", SPEND_CAP),
]


def envelope(kind, code, message):
    return {"error": {"message": message, "type": kind, "param": None, "code": code}}


@pytest.mark.parametrize("code, message", PAYMENT_REFUSALS)
def test_a_refused_payment_carries_the_answer(code, message):
    with responses.RequestsMock() as mock:
        mock.post(
            RUN_URL,
            status=402,
            json=envelope("insufficient_credit", code, message),
            headers={"x-hips-request-id": "req_1"},
        )
        with pytest.raises(error.EndpointRequestError) as refused:
            hips_sonic.Endpoint("ep").run({"input": {}})

    raised = refused.value
    assert (raised.status_code, raised.code) == (402, code)
    assert (raised.message, raised.request_id) == (message, "req_1")
    assert str(raised) == f"HTTP 402: {message} (code: {code}, request id: req_1)"
    assert raised.response.status_code == 402


def test_a_401_carries_the_answer_and_stays_a_runtime_error():
    with responses.RequestsMock() as mock:
        mock.post(
            RUN_URL,
            status=401,
            json=envelope("authentication_error", "invalid_api_key", BAD_KEY),
            headers={"x-hips-request-id": "req_2"},
        )
        with pytest.raises(RuntimeError) as refused:
            hips_sonic.Endpoint("ep").run({"input": {}})

    assert isinstance(refused.value, error.EndpointUnauthorizedError)
    assert str(refused.value) == (
        f"401 Unauthorized | {BAD_KEY} (code: invalid_api_key, request id: req_2)"
    )


def test_a_problem_document_gives_its_detail_and_code():
    detail = (
        "The endpoint is paused: it is stopped or its maximum workers is 0, "
        "so no job was queued."
    )
    with responses.RequestsMock() as mock:
        mock.post(
            RUN_URL,
            status=409,
            json={
                "title": "Conflict",
                "detail": detail,
                "status": 409,
                "code": "ENDPOINT_PAUSED",
            },
        )
        with pytest.raises(error.EndpointRequestError) as refused:
            hips_sonic.Endpoint("ep").run({"input": {}})

    assert str(refused.value) == f"HTTP 409: {detail} (code: ENDPOINT_PAUSED)"


def test_the_last_429_is_not_lost_to_the_retries():
    message = "The request rate limit is reached."
    with responses.RequestsMock() as mock:
        mock.get(
            f"{QUEUE_BASE}/ep/health",
            status=429,
            json=envelope("rate_limit_error", "rate_limit_exceeded", message),
        )
        with pytest.raises(error.EndpointRequestError) as refused:
            hips_sonic.Endpoint("ep").health()

    assert (refused.value.code, refused.value.message) == (
        "rate_limit_exceeded",
        message,
    )


async def test_the_async_client_raises_the_same(hips):
    hips.compat = lambda call: (
        402,
        envelope("insufficient_credit", "insufficient_credit", CREDIT),
    )
    async with aiohttp.ClientSession() as session:
        endpoint = hips_sonic.AsyncioEndpoint("ep", session)
        job = hips_sonic.AsyncioJob("ep", "job_1", session, endpoint.headers)
        for call in (
            endpoint.run({}),
            endpoint.health(),
            endpoint.purge_queue(),
            job.status(),
            job.cancel(),
        ):
            with pytest.raises(error.EndpointRequestError) as refused:
                await call
            assert (refused.value.code, refused.value.message) == (
                "insufficient_credit",
                CREDIT,
            )


def test_a_401_from_the_management_api_says_why(hips):
    with pytest.raises(error.AuthenticationError) as refused:
        run_rest_request("GET", "serverless", api_key="wrong")

    assert str(refused.value) == (
        "Unauthorized request, please check your API key. "
        "The API key is missing or not valid."
    )


@pytest.mark.parametrize(
    "status, body, raised, code",
    [
        (
            403,
            {"title": "key_scope_denied", "detail": SCOPE, "status": 403},
            error.QueryError,
            "key_scope_denied",
        ),
        (
            429,
            {"error": {"message": SCOPE, "code": "rate_limit_exceeded"}},
            error.RateLimitError,
            "rate_limit_exceeded",
        ),
        (502, {"title": "Bad Gateway", "detail": SCOPE}, error.QueryError, None),
    ],
)
def test_a_refused_management_call_names_its_code_and_request_id(
    status, body, raised, code
):
    with responses.RequestsMock() as mock:
        mock.add(
            responses.GET,
            f"{api_base_url()}/serverless",
            status=status,
            json=body,
            headers={"x-hips-request-id": "req_1"},
        )
        with pytest.raises(raised) as refused:
            run_rest_request("GET", "serverless", api_key="key", max_retries=0)

    assert (refused.value.code, refused.value.request_id) == (code, "req_1")
    details = f"code: {code}, " if code else ""
    assert str(refused.value) == f"{SCOPE} ({details}request id: req_1)"


async def test_the_async_management_call_names_them_too(hips):
    body = {"message": SCOPE, "code": "key_scope_denied", "request_id": "req_2"}
    hips.compat = lambda call: (403, {"error": body})

    with pytest.raises(error.QueryError) as refused:
        await run_rest_request_async("GET", "serverless")

    assert (refused.value.code, refused.value.request_id) == (
        "key_scope_denied",
        "req_2",
    )
