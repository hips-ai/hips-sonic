"""sign-in says why HIPS refused a key."""

import pytest

from hips_sonic.apps.auth import LoginError, browser_login

from .standin import KEY

# the answer HIPS gives an "Inference only" key on the serverless api
SCOPE_REFUSAL = "Deployment management needs a full key, or a sign-in carrying admin."


async def sign_in(key: str):
    rejected = []
    with pytest.raises(LoginError) as refused:
        await browser_login(
            prompt_key=lambda: key,
            on_url=lambda url: None,
            on_rejected=rejected.append,
        )
    return rejected, str(refused.value)


async def test_a_key_hips_does_not_know_is_not_accepted(hips):
    rejected, message = await sign_in("not-the-key")
    assert rejected == ["HIPS did not accept that key"] * 2
    assert message.startswith("HIPS did not accept that key. create a key")
    assert "Inference only" not in message


async def test_a_key_without_the_access_is_told_why(hips):
    problem = {
        "title": "Forbidden",
        "status": 403,
        "detail": SCOPE_REFUSAL,
        "code": "key_scope_denied",
    }
    hips.compat = lambda call: (403, problem)
    why = (
        "Deployment management needs a full key, or a sign-in carrying admin. "
        'login needs a key with Full access, not "Inference only"'
    )
    rejected, message = await sign_in(KEY)
    assert rejected == [why] * 2
    assert message.startswith(f"{why}. create a key")
