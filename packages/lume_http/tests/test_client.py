import json
import logging
from collections.abc import Iterator
from typing import Any

import httpx
import pytest
import respx
from lume_http import (
    HttpClient,
    HttpConfig,
    HttpDecodeError,
    HttpGiveUpError,
    HttpRedirectError,
    HttpRequestError,
    HttpStatusError,
)
from pydantic import SecretStr

BASE = "https://api.example.test"
ITEMS = f"{BASE}/v1/items"
CANARY = "canary-secret-value"


def config(**overrides: Any) -> HttpConfig:
    values: dict[str, Any] = {
        "base_url": BASE,
        "requests_per_second": 1000.0,
        "max_retries": 5,
        **overrides,
    }
    return HttpConfig(**values)


def test_get_json_returns_decoded_body(
    respx_mock: respx.MockRouter, make_client: Any
) -> None:
    respx_mock.get(ITEMS).respond(200, json={"items": [1, 2]})
    with make_client(config()) as client:
        assert client.get_json("/v1/items") == {"items": [1, 2]}


@pytest.mark.parametrize("path", ["v1/items", "/v1/items"])
@pytest.mark.parametrize("base", [BASE, f"{BASE}/"])
def test_url_is_base_plus_path(
    path: str, base: str, respx_mock: respx.MockRouter, make_client: Any
) -> None:
    route = respx_mock.get(ITEMS).respond(200, json=[])
    make_client(config(base_url=base)).get_json(path)
    assert route.call_count == 1


def test_params_are_merged_over_config_query_params(
    respx_mock: respx.MockRouter, make_client: Any
) -> None:
    route = respx_mock.get(ITEMS).respond(200, json=[])
    client = make_client(
        config(query_params={"fixed": "1", "page": "0", "key": SecretStr(CANARY)})
    )
    client.get_json("v1/items", {"page": "3", "q": "x"})
    sent = route.calls.last.request.url.params
    assert dict(sent) == {"fixed": "1", "page": "3", "q": "x", "key": CANARY}


def test_headers_and_user_agent_are_sent(
    respx_mock: respx.MockRouter, make_client: Any
) -> None:
    route = respx_mock.get(ITEMS).respond(200, json=[])
    client = make_client(
        config(headers={"X-Api-Key": SecretStr(CANARY), "Accept": "application/json"})
    )
    client.get_json("v1/items")
    headers = route.calls.last.request.headers
    assert headers["x-api-key"] == CANARY
    assert headers["accept"] == "application/json"
    assert headers["user-agent"].startswith("Lumescope-ingest/")


def test_custom_user_agent(respx_mock: respx.MockRouter, make_client: Any) -> None:
    route = respx_mock.get(ITEMS).respond(200, json=[])
    make_client(config(user_agent="Custom/1")).get_json("v1/items")
    assert route.calls.last.request.headers["user-agent"] == "Custom/1"


def test_503_503_200_retries_with_exponential_backoff(
    respx_mock: respx.MockRouter, make_client: Any, fake_time: Any
) -> None:
    route = respx_mock.get(ITEMS).mock(
        side_effect=[
            httpx.Response(503),
            httpx.Response(503),
            httpx.Response(200, json={"ok": True}),
        ]
    )
    assert make_client(config(), jitter=0.5).get_json("v1/items") == {"ok": True}
    assert route.call_count == pytest.approx(3)
    assert fake_time.sleeps == [1.5, 2.5]


def test_404_is_not_retried(
    respx_mock: respx.MockRouter, make_client: Any, fake_time: Any
) -> None:
    route = respx_mock.get(ITEMS).respond(404)
    with pytest.raises(HttpStatusError) as caught:
        make_client(config()).get_json("v1/items")
    assert caught.value.status == pytest.approx(404)
    assert caught.value.url == ITEMS
    assert route.call_count == 1
    assert fake_time.sleeps == []


@pytest.mark.parametrize("status", [400, 401, 403, 408, 410, 499])
def test_other_4xx_are_not_retried(
    status: int, respx_mock: respx.MockRouter, make_client: Any
) -> None:
    route = respx_mock.get(ITEMS).respond(status)
    with pytest.raises(HttpStatusError):
        make_client(config()).get_json("v1/items")
    assert route.call_count == 1


def test_status_300_is_an_error(respx_mock: respx.MockRouter, make_client: Any) -> None:
    respx_mock.get(ITEMS).respond(300)
    with pytest.raises(HttpStatusError):
        make_client(config()).get_json("v1/items")


def test_status_299_is_success(respx_mock: respx.MockRouter, make_client: Any) -> None:
    respx_mock.get(ITEMS).respond(299, json=[1])
    assert make_client(config()).get_json("v1/items") == [1]


def test_redirects_are_followed(respx_mock: respx.MockRouter, make_client: Any) -> None:
    respx_mock.get(ITEMS).respond(302, headers={"Location": f"{BASE}/v2/items"})
    respx_mock.get(f"{BASE}/v2/items").respond(200, json=["moved"])
    assert make_client(config()).get_json("v1/items") == ["moved"]


def test_429_is_retried(respx_mock: respx.MockRouter, make_client: Any) -> None:
    route = respx_mock.get(ITEMS).mock(
        side_effect=[httpx.Response(429), httpx.Response(200, json=[])]
    )
    make_client(config()).get_json("v1/items")
    assert route.call_count == pytest.approx(2)


def test_gives_up_after_max_retries(
    respx_mock: respx.MockRouter, make_client: Any, fake_time: Any
) -> None:
    route = respx_mock.get(ITEMS).respond(503)
    with pytest.raises(HttpGiveUpError) as caught:
        make_client(config(max_retries=3)).get_json("v1/items", {"q": "x"})
    assert route.call_count == pytest.approx(4)
    assert caught.value.attempts == pytest.approx(4)
    assert caught.value.last_status == pytest.approx(503)
    assert caught.value.url == ITEMS
    assert fake_time.sleeps == [1.0, 2.0, 4.0]


def test_zero_retries_means_one_attempt(
    respx_mock: respx.MockRouter, make_client: Any, fake_time: Any
) -> None:
    route = respx_mock.get(ITEMS).respond(500)
    with pytest.raises(HttpGiveUpError) as caught:
        make_client(config(max_retries=0)).get_json("v1/items")
    assert route.call_count == 1
    assert caught.value.attempts == 1
    assert fake_time.sleeps == []


def test_last_status_is_the_last_attempt(
    respx_mock: respx.MockRouter, make_client: Any
) -> None:
    respx_mock.get(ITEMS).mock(
        side_effect=[httpx.Response(429), httpx.Response(502), httpx.Response(500)]
    )
    with pytest.raises(HttpGiveUpError) as caught:
        make_client(config(max_retries=2)).get_json("v1/items")
    assert caught.value.last_status == pytest.approx(500)


def test_backoff_is_capped_at_sixty_seconds(
    respx_mock: respx.MockRouter, make_client: Any, fake_time: Any
) -> None:
    respx_mock.get(ITEMS).respond(503)
    with pytest.raises(HttpGiveUpError):
        make_client(config(max_retries=8), jitter=0.25).get_json("v1/items")
    assert fake_time.sleeps == [1.25, 2.25, 4.25, 8.25, 16.25, 32.25, 60.25, 60.25]


def test_timeout_is_retried(
    respx_mock: respx.MockRouter, make_client: Any, fake_time: Any
) -> None:
    route = respx_mock.get(ITEMS).mock(
        side_effect=[httpx.ReadTimeout("slow"), httpx.Response(200, json=[7])]
    )
    assert make_client(config()).get_json("v1/items") == [7]
    assert route.call_count == pytest.approx(2)
    assert fake_time.sleeps == [1.0]


def test_connection_error_is_retried(
    respx_mock: respx.MockRouter, make_client: Any
) -> None:
    route = respx_mock.get(ITEMS).mock(
        side_effect=[httpx.ConnectError("refused"), httpx.Response(200, json=[8])]
    )
    assert make_client(config()).get_json("v1/items") == [8]
    assert route.call_count == pytest.approx(2)


def test_gives_up_without_status_after_connection_errors(
    respx_mock: respx.MockRouter, make_client: Any
) -> None:
    respx_mock.get(ITEMS).mock(side_effect=httpx.ConnectError("refused"))
    with pytest.raises(HttpGiveUpError) as caught:
        make_client(config(max_retries=1)).get_json("v1/items")
    assert caught.value.last_status is None
    assert caught.value.attempts == pytest.approx(2)


def test_status_is_cleared_by_a_later_network_error(
    respx_mock: respx.MockRouter, make_client: Any
) -> None:
    respx_mock.get(ITEMS).mock(
        side_effect=[httpx.Response(503), httpx.ConnectError("refused")]
    )
    with pytest.raises(HttpGiveUpError) as caught:
        make_client(config(max_retries=1)).get_json("v1/items")
    assert caught.value.last_status is None


def test_retry_after_seconds_replaces_backoff(
    respx_mock: respx.MockRouter, make_client: Any, fake_time: Any
) -> None:
    respx_mock.get(ITEMS).mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "7"}),
            httpx.Response(200, json=[]),
        ]
    )
    make_client(config(), jitter=0.9).get_json("v1/items")
    assert fake_time.sleeps == [7.0]


def test_retry_after_zero_is_honored(
    respx_mock: respx.MockRouter, make_client: Any, fake_time: Any
) -> None:
    respx_mock.get(ITEMS).mock(
        side_effect=[
            httpx.Response(503, headers={"Retry-After": "0"}),
            httpx.Response(200, json=[]),
        ]
    )
    make_client(config()).get_json("v1/items")
    assert fake_time.sleeps[0] == 0.0


def test_retry_after_date_is_honored(
    respx_mock: respx.MockRouter, make_client: Any, fake_time: Any
) -> None:
    respx_mock.get(ITEMS).mock(
        side_effect=[
            httpx.Response(
                503, headers={"Retry-After": "Thu, 01 Jan 2026 00:00:45 GMT"}
            ),
            httpx.Response(200, json=[]),
        ]
    )
    make_client(config()).get_json("v1/items")
    assert fake_time.sleeps == [45.0]


def test_retry_after_only_applies_to_its_own_response(
    respx_mock: respx.MockRouter, make_client: Any, fake_time: Any
) -> None:
    respx_mock.get(ITEMS).mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "7"}),
            httpx.Response(503),
            httpx.Response(200, json=[]),
        ]
    )
    make_client(config()).get_json("v1/items")
    assert fake_time.sleeps == [7.0, 2.0]


def test_unusable_retry_after_falls_back_to_backoff(
    respx_mock: respx.MockRouter, make_client: Any, fake_time: Any
) -> None:
    respx_mock.get(ITEMS).mock(
        side_effect=[
            httpx.Response(503, headers={"Retry-After": "later"}),
            httpx.Response(200, json=[]),
        ]
    )
    make_client(config()).get_json("v1/items")
    assert fake_time.sleeps == [1.0]


def test_rate_limit_spaces_requests(
    respx_mock: respx.MockRouter, make_client: Any, fake_time: Any
) -> None:
    respx_mock.get(ITEMS).respond(200, json=[])
    client = make_client(config(requests_per_second=2.0))
    for _ in range(3):
        client.get_json("v1/items")
    assert fake_time.sleeps == [0.5, 0.5]


def test_rate_limit_applies_to_every_attempt(
    respx_mock: respx.MockRouter, make_client: Any, fake_time: Any
) -> None:
    respx_mock.get(ITEMS).mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "0"}),
            httpx.Response(200, json=[]),
        ]
    )
    make_client(config(requests_per_second=2.0)).get_json("v1/items")
    assert fake_time.sleeps == [0.0, 0.5]


def test_each_client_has_its_own_limiter(
    respx_mock: respx.MockRouter, make_client: Any, fake_time: Any
) -> None:
    respx_mock.get(ITEMS).respond(200, json=[])
    make_client(config(requests_per_second=1.0)).get_json("v1/items")
    make_client(config(requests_per_second=1.0)).get_json("v1/items")
    assert fake_time.sleeps == []


def test_invalid_json_raises_decode_error(
    respx_mock: respx.MockRouter, make_client: Any
) -> None:
    respx_mock.get(ITEMS).respond(200, text="<html>")
    with pytest.raises(HttpDecodeError) as caught:
        make_client(config()).get_json("v1/items", {"q": "x"})
    assert caught.value.url == ITEMS


def test_get_stream_yields_the_body(
    respx_mock: respx.MockRouter, make_client: Any
) -> None:
    respx_mock.get(ITEMS).respond(200, content=b"abc" * 1000)
    chunks = list(make_client(config()).get_stream("v1/items"))
    assert b"".join(chunks) == b"abc" * 1000


def test_get_stream_sends_the_request_eagerly(
    respx_mock: respx.MockRouter, make_client: Any
) -> None:
    route = respx_mock.get(ITEMS).respond(200, content=b"abc")
    stream = make_client(config()).get_stream("v1/items")
    assert route.call_count == 1
    assert next(stream) == b"abc"


def test_get_stream_retries_before_the_body(
    respx_mock: respx.MockRouter, make_client: Any, fake_time: Any
) -> None:
    route = respx_mock.get(ITEMS).mock(
        side_effect=[httpx.Response(503), httpx.Response(200, content=b"data")]
    )
    assert b"".join(make_client(config()).get_stream("v1/items")) == b"data"
    assert route.call_count == pytest.approx(2)
    assert fake_time.sleeps == [1.0]


def test_get_stream_404_raises(respx_mock: respx.MockRouter, make_client: Any) -> None:
    respx_mock.get(ITEMS).respond(404)
    with pytest.raises(HttpStatusError):
        make_client(config()).get_stream("v1/items")


def test_get_stream_gives_up(respx_mock: respx.MockRouter, make_client: Any) -> None:
    respx_mock.get(ITEMS).respond(500)
    with pytest.raises(HttpGiveUpError):
        make_client(config(max_retries=1)).get_stream("v1/items")


def test_get_stream_merges_params(
    respx_mock: respx.MockRouter, make_client: Any
) -> None:
    route = respx_mock.get(ITEMS).respond(200, content=b"x")
    client = make_client(config(query_params={"fixed": "1"}))
    list(client.get_stream("v1/items", {"page": "2"}))
    assert dict(route.calls.last.request.url.params) == {"fixed": "1", "page": "2"}


def test_secrets_never_reach_errors_or_logs(
    respx_mock: respx.MockRouter,
    make_client: Any,
    caplog: pytest.LogCaptureFixture,
) -> None:
    respx_mock.get(ITEMS).respond(503)
    client = make_client(
        config(max_retries=1, query_params={"api_key": SecretStr(CANARY)})
    )
    with caplog.at_level(logging.WARNING), pytest.raises(HttpGiveUpError) as caught:
        client.get_json("v1/items")
    assert CANARY not in str(caught.value)
    assert CANARY not in caught.value.url
    assert CANARY not in caplog.text
    assert caplog.messages == [f"GET {ITEMS} returned HTTP 503"] * 2


def test_network_errors_are_logged_by_type(
    respx_mock: respx.MockRouter,
    make_client: Any,
    caplog: pytest.LogCaptureFixture,
) -> None:
    respx_mock.get(ITEMS).mock(side_effect=httpx.ConnectError("refused"))
    with caplog.at_level(logging.WARNING), pytest.raises(HttpGiveUpError):
        make_client(config(max_retries=0)).get_json("v1/items")
    assert caplog.messages == [f"GET {ITEMS} failed: ConnectError"]


def test_default_client_uses_real_time_and_closes(respx_mock: respx.MockRouter) -> None:
    respx_mock.get(ITEMS).respond(200, content=json.dumps({"a": 1}))
    with HttpClient(config()) as client:
        assert client.get_json("v1/items") == {"a": 1}
    with pytest.raises(RuntimeError):
        client.get_json("v1/items")


def test_timeout_comes_from_the_config(
    respx_mock: respx.MockRouter, make_client: Any
) -> None:
    route = respx_mock.get(ITEMS).respond(200, json=[])
    make_client(config(timeout_s=12.5)).get_json("v1/items")
    timeout = route.calls.last.request.extensions["timeout"]
    assert timeout == dict.fromkeys(("connect", "read", "write", "pool"), 12.5)


def test_error_urls_drop_query_and_fragment(
    respx_mock: respx.MockRouter, make_client: Any
) -> None:
    respx_mock.get(ITEMS).respond(404)
    with pytest.raises(HttpStatusError) as caught:
        make_client(config()).get_json("v1/items?x=1#section")
    assert caught.value.url == ITEMS


def test_decode_error_url_drops_query_and_fragment(
    respx_mock: respx.MockRouter, make_client: Any
) -> None:
    respx_mock.get(ITEMS).respond(200, text="nope")
    with pytest.raises(HttpDecodeError) as caught:
        make_client(config()).get_json("v1/items#section", {"q": "x"})
    assert caught.value.url == ITEMS


def test_get_stream_does_not_read_the_whole_body_up_front(
    respx_mock: respx.MockRouter, make_client: Any
) -> None:
    produced: list[int] = []

    def body() -> Iterator[bytes]:
        for number in range(3):
            produced.append(number)
            yield b"x"

    respx_mock.get(ITEMS).respond(200, content=body())
    stream = make_client(config()).get_stream("v1/items")
    next(stream)
    assert produced == [0]
    stream.close()


def test_get_json_reads_the_body_before_returning(
    respx_mock: respx.MockRouter, make_client: Any
) -> None:
    respx_mock.get(ITEMS).respond(200, json={"a": 1})
    assert make_client(config()).get_json("v1/items") == {"a": 1}


def test_retry_after_is_clamped_to_sixty_seconds(
    respx_mock: respx.MockRouter, make_client: Any, fake_time: Any
) -> None:
    respx_mock.get(ITEMS).mock(
        side_effect=[
            httpx.Response(429, headers={"Retry-After": "86400"}),
            httpx.Response(
                429, headers={"Retry-After": "Fri, 01 Jan 2027 00:00:00 GMT"}
            ),
            httpx.Response(429, headers={"Retry-After": "60"}),
            httpx.Response(429, headers={"Retry-After": "59"}),
            httpx.Response(200, json=[]),
        ]
    )
    make_client(config()).get_json("v1/items")
    assert fake_time.sleeps == [60.0, 60.0, 60.0, 59.0]


def test_huge_max_retries_do_not_overflow_the_backoff(
    respx_mock: respx.MockRouter, make_client: Any, fake_time: Any
) -> None:
    respx_mock.get(ITEMS).respond(503)
    with pytest.raises(HttpGiveUpError):
        make_client(config(max_retries=1100)).get_json("v1/items")
    assert max(fake_time.sleeps) == pytest.approx(60.0)
    assert len(fake_time.sleeps) == pytest.approx(1100)


def test_httpx_loggers_never_print_secret_query_values(
    respx_mock: respx.MockRouter,
    make_client: Any,
    caplog: pytest.LogCaptureFixture,
) -> None:
    respx_mock.get(ITEMS).respond(200, json=[])
    client = make_client(config(query_params={"api_key": SecretStr(CANARY)}))
    with caplog.at_level(logging.DEBUG):
        client.get_json("v1/items", {"token": CANARY})
    assert CANARY not in caplog.text
    assert logging.getLogger("httpx").level == logging.WARNING
    assert logging.getLogger("httpcore").level == logging.WARNING


OTHER = "https://other.example.test"


def test_same_origin_redirect_keeps_config_headers(
    respx_mock: respx.MockRouter, make_client: Any
) -> None:
    respx_mock.get(ITEMS).respond(302, headers={"Location": "/v2/items?page=2"})
    final = respx_mock.get(f"{BASE}/v2/items").respond(200, json=["ok"])
    client = make_client(config(headers={"X-Api-Key": SecretStr(CANARY)}))
    assert client.get_json("v1/items") == ["ok"]
    assert final.calls.last.request.headers["x-api-key"] == CANARY
    assert dict(final.calls.last.request.url.params) == {"page": "2"}


def test_cross_origin_redirect_drops_secrets(
    respx_mock: respx.MockRouter, make_client: Any
) -> None:
    respx_mock.get(ITEMS).respond(302, headers={"Location": f"{OTHER}/file?x=1"})
    final = respx_mock.get(f"{OTHER}/file").respond(200, json=["ok"])
    client = make_client(
        config(
            headers={"X-Api-Key": SecretStr(CANARY), "Authorization": "Bearer abc"},
            query_params={"api_key": SecretStr(CANARY)},
            user_agent="Custom/1",
        )
    )
    assert client.get_json("v1/items") == ["ok"]
    request = final.calls.last.request
    assert "x-api-key" not in request.headers
    assert "authorization" not in request.headers
    assert request.headers["user-agent"] == "Custom/1"
    assert dict(request.url.params) == {"x": "1"}
    assert CANARY not in str(request.url)


@pytest.mark.parametrize("target", [f"{BASE}:8443/x", "http://api.example.test/x"])
def test_different_port_or_scheme_is_cross_origin(
    target: str, respx_mock: respx.MockRouter, make_client: Any
) -> None:
    respx_mock.get(ITEMS).respond(302, headers={"Location": target})
    final = respx_mock.get(target).respond(200, json=[])
    make_client(config(headers={"X-Api-Key": SecretStr(CANARY)})).get_json("v1/items")
    assert "x-api-key" not in final.calls.last.request.headers


def test_redirect_loop_raises_without_retrying(
    respx_mock: respx.MockRouter, make_client: Any, fake_time: Any
) -> None:
    route = respx_mock.get(ITEMS).respond(302, headers={"Location": ITEMS})
    with pytest.raises(HttpRedirectError) as caught:
        make_client(config()).get_json("v1/items", {"q": CANARY})
    assert caught.value.url == ITEMS
    assert caught.value.limit == pytest.approx(5)
    assert route.call_count == pytest.approx(6)
    assert fake_time.sleeps == []
    assert CANARY not in str(caught.value)


def test_redirect_without_location_is_a_plain_status_error(
    respx_mock: respx.MockRouter, make_client: Any
) -> None:
    respx_mock.get(ITEMS).respond(302)
    with pytest.raises(HttpStatusError):
        make_client(config()).get_json("v1/items")


@pytest.mark.parametrize(
    "error",
    [
        httpx.UnsupportedProtocol("scheme"),
        httpx.ProxyError("proxy"),
        httpx.LocalProtocolError("local"),
        httpx.DecodingError("gzip"),
        httpx.TooManyRedirects("loop"),
    ],
)
def test_permanent_transport_errors_are_wrapped_and_not_retried(
    error: httpx.RequestError,
    respx_mock: respx.MockRouter,
    make_client: Any,
    fake_time: Any,
) -> None:
    route = respx_mock.get(ITEMS).mock(side_effect=error)
    with pytest.raises(HttpRequestError) as caught:
        make_client(config()).get_json("v1/items", {"api_key": CANARY})
    assert route.call_count == 1
    assert fake_time.sleeps == []
    assert caught.value.__cause__ is error
    assert caught.value.url == ITEMS
    assert caught.value.reason == type(error).__name__
    assert str(caught.value) == f"GET {ITEMS} failed: {type(error).__name__}"


@pytest.mark.parametrize(
    "error",
    [
        httpx.ConnectTimeout("t"),
        httpx.ReadTimeout("t"),
        httpx.WriteTimeout("t"),
        httpx.PoolTimeout("t"),
        httpx.ConnectError("c"),
        httpx.ReadError("r"),
        httpx.WriteError("w"),
        httpx.RemoteProtocolError("p"),
        httpx.CloseError("c"),
    ],
)
def test_transient_transport_errors_are_retried(
    error: httpx.RequestError, respx_mock: respx.MockRouter, make_client: Any
) -> None:
    route = respx_mock.get(ITEMS).mock(
        side_effect=[error, httpx.Response(200, json=[1])]
    )
    assert make_client(config()).get_json("v1/items") == [1]
    assert route.call_count == pytest.approx(2)


def test_invalid_url_is_wrapped_without_the_query(make_client: Any) -> None:
    client = make_client(config(base_url="http://host:99x"))
    with pytest.raises(HttpRequestError) as caught:
        client.get_json("v1/items?a=1?api_key=" + CANARY + "#frag")
    assert CANARY not in str(caught.value)
    assert caught.value.url == "http://host:99x/v1/items"
    assert caught.value.reason == "InvalidURL"
    assert isinstance(caught.value.__cause__, httpx.InvalidURL)


def test_body_read_errors_in_get_stream_are_wrapped(
    respx_mock: respx.MockRouter, make_client: Any
) -> None:
    def body() -> Iterator[bytes]:
        yield b"first"
        raise httpx.ReadError("cut")

    respx_mock.get(ITEMS).respond(200, content=body())
    stream = make_client(config()).get_stream("v1/items", {"q": CANARY})
    assert next(stream) == b"first"
    with pytest.raises(HttpRequestError) as caught:
        next(stream)
    assert caught.value.url == ITEMS
    assert caught.value.reason == "ReadError"
    assert isinstance(caught.value.__cause__, httpx.ReadError)
