"""Unit tests of foz_api.core that need no services."""

import asyncio
import json
import logging
from datetime import date
from http import HTTPStatus

import pytest
from foz_api.core import auth
from foz_api.core.auth import (
    KEY_PREFIXES,
    Authenticator,
    PlanLimits,
    Principal,
    bearer_key,
    display_prefix,
    generate_key,
    hash_key,
    is_well_formed,
)
from foz_api.core.errors import (
    ApiError,
    Problem,
    from_status,
    quota_exceeded,
    rate_limited,
)
from foz_api.core.limits import Decision, decision, token_bucket_script
from foz_api.core.metering import Usage, month_bounds
from foz_api.http.app import problem_for, route_path

pytestmark = pytest.mark.anyio

FREE = PlanLimits("free", "Free", 2.0, 10, 10_000, 0, snapshots=False, history=False)
SHA256_HEX = 64
TTL = 30.0
RETRY = 3
TWO_CALLS = 2
MISS_TTL = 5.0
LOOKUPS = 4
FLOOD = 40
ODD_STATUS = 599


class CountingStore:
    def __init__(self, principal: Principal | None) -> None:
        self.principal = principal
        self.calls = 0

    async def resolve(self, key_hash: str) -> Principal | None:
        del key_hash
        self.calls += 1
        return self.principal


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def principal(*, revoked: bool = False) -> Principal:
    return Principal(1, "lume_live_abcdef", 2, "acme", FREE, revoked=revoked)


def test_generated_keys_are_well_formed_and_distinct() -> None:
    live, test = generate_key("live"), generate_key("test")
    assert live.startswith(KEY_PREFIXES["live"])
    assert test.startswith(KEY_PREFIXES["test"])
    assert is_well_formed(live)
    assert is_well_formed(test)
    assert live != generate_key("live")


def test_hash_is_hex_sha256_and_never_the_key() -> None:
    key = generate_key()
    digest = hash_key(key)
    assert len(digest) == SHA256_HEX
    assert key not in digest
    assert digest == hash_key(key)


def test_display_prefix_shows_six_secret_characters() -> None:
    key = KEY_PREFIXES["live"] + "abcdefghij" * 4
    assert display_prefix(key) == "lume_live_abcdef"
    assert display_prefix("plainvalue") == "plainv"
    underscored = KEY_PREFIXES["test"] + "ab_cd_ef_gh" * 4
    assert display_prefix(underscored) == "lume_test_ab_cd_"


@pytest.mark.parametrize(
    "header", [None, "", "Token x", "Bearer ", "Bearer lume_live_tooshort"]
)
def test_bearer_key_rejects_bad_headers(header: str | None) -> None:
    with pytest.raises(ApiError) as caught:
        bearer_key(header)
    assert caught.value.problem.status == HTTPStatus.UNAUTHORIZED


def test_bearer_key_accepts_any_scheme_case() -> None:
    key = generate_key()
    assert bearer_key(f"bearer  {key} ") == key


async def test_authenticator_caches_known_keys_for_the_ttl() -> None:
    store = CountingStore(principal())
    clock = Clock()
    authenticator = Authenticator(store, cache_seconds=TTL, clock=clock)
    header = f"Bearer {generate_key()}"
    await authenticator.authenticate(header)
    await authenticator.authenticate(header)
    assert store.calls == 1
    clock.now = TTL + 1
    await authenticator.authenticate(header)
    assert store.calls == TWO_CALLS


async def test_unknown_keys_are_remembered_for_a_few_seconds() -> None:
    store = CountingStore(None)
    clock = Clock()
    authenticator = Authenticator(store, clock=clock, miss_seconds=MISS_TTL)
    header = f"Bearer {generate_key()}"
    for _ in range(3):
        with pytest.raises(ApiError):
            await authenticator.authenticate(header)
    assert store.calls == 1
    clock.now = MISS_TTL + 1
    with pytest.raises(ApiError):
        await authenticator.authenticate(header)
    assert store.calls == TWO_CALLS


async def test_a_new_key_works_at_once_despite_cached_misses() -> None:
    store = CountingStore(None)
    authenticator = Authenticator(store, clock=Clock())
    with pytest.raises(ApiError):
        await authenticator.authenticate(f"Bearer {generate_key()}")
    store.principal = principal()
    created = await authenticator.authenticate(f"Bearer {generate_key()}")
    assert created.account_name == "acme"


async def test_the_miss_cache_is_bounded(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(auth, "MAX_MISSES", 2)
    store = CountingStore(None)
    authenticator = Authenticator(store, clock=Clock())
    first, second, third = (f"Bearer {generate_key()}" for _ in range(3))
    for header in (first, second, third, first):
        with pytest.raises(ApiError):
            await authenticator.authenticate(header)
    assert store.calls == len((first, second, third, first))


class SlowStore:
    def __init__(self) -> None:
        self.running = 0
        self.peak = 0

    async def resolve(self, key_hash: str) -> Principal | None:
        del key_hash
        self.running += 1
        self.peak = max(self.peak, self.running)
        await asyncio.sleep(0.01)
        self.running -= 1
        return None


async def test_store_lookups_are_capped_under_a_flood_of_bad_keys() -> None:
    store = SlowStore()
    authenticator = Authenticator(store, max_lookups=LOOKUPS)

    async def attempt() -> None:
        with pytest.raises(ApiError):
            await authenticator.authenticate(f"Bearer {generate_key()}")

    await asyncio.gather(*(attempt() for _ in range(FLOOD)))
    assert store.peak == LOOKUPS


async def test_authenticator_rejects_revoked_keys() -> None:
    authenticator = Authenticator(CountingStore(principal(revoked=True)))
    with pytest.raises(ApiError) as caught:
        await authenticator.authenticate(f"Bearer {generate_key()}")
    assert "revoked" in caught.value.problem.detail


@pytest.mark.parametrize("seconds", [-1.0, 61.0])
def test_plan_cache_is_capped_at_sixty_seconds(seconds: float) -> None:
    with pytest.raises(ValueError, match="cache_seconds"):
        Authenticator(CountingStore(None), cache_seconds=seconds)


def test_problem_body_is_rfc9457() -> None:
    problem = Problem(HTTPStatus.NOT_FOUND, "not-found", "No such thing.")
    body = json.loads(problem.body("https://errors.test/", "/v1/x"))
    assert body == {
        "type": "https://errors.test/not-found",
        "title": "Not Found",
        "status": 404,
        "detail": "No such thing.",
        "instance": "/v1/x",
    }
    assert "instance" not in json.loads(problem.body())


def test_rate_limited_and_quota_problems_carry_their_headers() -> None:
    limited = rate_limited(RETRY, (("RateLimit-Limit", "10"),)).problem
    assert ("Retry-After", str(RETRY)) in limited.headers
    assert ("RateLimit-Limit", "10") in limited.headers
    assert limited.extensions == {"retry_after": RETRY}
    quota = quota_exceeded(7, 5, "https://up.test", ()).problem
    assert quota.status == HTTPStatus.PAYMENT_REQUIRED
    assert quota.extensions["upgrade_url"] == "https://up.test"


def test_non_standard_statuses_get_a_generic_title() -> None:
    problem = from_status(ODD_STATUS, "odd")
    assert problem.slug == "http-599"
    assert json.loads(problem.body())["title"] == "Error"


def test_problem_for_does_not_log(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.DEBUG):
        problem_for(RuntimeError("boom"))
    assert not caplog.records


@pytest.mark.parametrize(
    ("path", "root", "expected"),
    [
        ("/v1/me", "", "/v1/me"),
        ("/v1/me/", "", "/v1/me"),
        ("/api/v1/me/", "/api", "/v1/me"),
        ("/", "", "/"),
    ],
)
def test_route_path_ignores_root_path_and_trailing_slash(
    path: str, root: str, expected: str
) -> None:
    assert route_path({"path": path, "root_path": root}) == expected


def test_from_status_and_unexpected_errors_are_problems() -> None:
    assert from_status(404, "x").slug == "not-found"
    problem = problem_for(RuntimeError("boom"))
    assert problem.status == HTTPStatus.INTERNAL_SERVER_ERROR
    assert "boom" not in problem.detail


def test_decision_reads_the_script_reply() -> None:
    allowed = decision([1, b"3.75", b"0", b"3.1"], 10)
    assert allowed == Decision(True, 10, 3, 4, 1)
    denied = decision([0, "0.2", "0.4", "4.9"], 10)
    assert not denied.allowed
    assert denied.retry_after == 1
    with pytest.raises(ApiError) as caught:
        denied.enforce()
    assert caught.value.problem.status == HTTPStatus.TOO_MANY_REQUESTS
    allowed.enforce()
    assert dict(allowed.headers()) == {
        "RateLimit-Limit": "10",
        "RateLimit-Remaining": "3",
        "RateLimit-Reset": "4",
    }


def test_token_bucket_script_ships_with_the_package() -> None:
    assert "redis.call('TIME')" in token_bucket_script()


def test_usage_and_month_bounds() -> None:
    assert month_bounds(date(2026, 12, 31)) == (date(2026, 12, 1), date(2027, 1, 1))
    assert Usage("2026-12", 12, 10).remaining == 0
    assert Usage("2026-12", 3, None).remaining is None
