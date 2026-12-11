import dataclasses
import math

import pytest
from lume_common import __version__
from lume_http import HttpConfig, InvalidConfigError
from lume_http.config import reveal
from pydantic import SecretStr


def test_defaults() -> None:
    config = HttpConfig(base_url="https://api.example.test", requests_per_second=2)
    assert config.max_retries == pytest.approx(5)
    assert config.timeout_s == pytest.approx(30.0)
    assert config.headers == {}
    assert config.query_params == {}
    assert config.user_agent == f"Lumescope-ingest/{__version__}"


def test_config_is_frozen() -> None:
    config = HttpConfig(base_url="https://api.example.test", requests_per_second=2)
    with pytest.raises(dataclasses.FrozenInstanceError):
        config.max_retries = 1  # type: ignore[misc]


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"base_url": ""}, "base_url must not be empty"),
        ({"requests_per_second": 0}, "requests_per_second must be positive and finite"),
        (
            {"requests_per_second": -1},
            "requests_per_second must be positive and finite",
        ),
        ({"timeout_s": 0}, "timeout_s must be positive and finite"),
        ({"timeout_s": -1}, "timeout_s must be positive and finite"),
        (
            {"requests_per_second": math.nan},
            "requests_per_second must be positive and finite",
        ),
        (
            {"requests_per_second": math.inf},
            "requests_per_second must be positive and finite",
        ),
        ({"timeout_s": math.nan}, "timeout_s must be positive and finite"),
        ({"timeout_s": math.inf}, "timeout_s must be positive and finite"),
        ({"timeout_s": -math.inf}, "timeout_s must be positive and finite"),
        ({"max_retries": -1}, "max_retries must not be negative"),
    ],
)
def test_invalid_values_are_rejected(
    overrides: dict[str, object], message: str
) -> None:
    values: dict[str, object] = {
        "base_url": "https://api.example.test",
        "requests_per_second": 1,
        **overrides,
    }
    with pytest.raises(InvalidConfigError) as caught:
        HttpConfig(**values)  # type: ignore[arg-type]
    assert str(caught.value) == message
    assert message.startswith(caught.value.field_name)


def test_zero_retries_is_allowed() -> None:
    config = HttpConfig(
        base_url="https://api.example.test", requests_per_second=1, max_retries=0
    )
    assert config.max_retries == 0


def test_reveal_unwraps_secrets_only() -> None:
    assert reveal(SecretStr("hidden")) == "hidden"
    assert reveal("plain") == "plain"


def test_secret_values_are_not_in_repr() -> None:
    config = HttpConfig(
        base_url="https://api.example.test",
        requests_per_second=1,
        headers={"X-Api-Key": SecretStr("canary-value")},
    )
    assert "canary-value" not in repr(config)


@pytest.mark.parametrize("timeout_s", [0.001, 1, 1.0])
def test_small_positive_timeouts_are_allowed(timeout_s: float) -> None:
    config = HttpConfig(
        base_url="https://api.example.test",
        requests_per_second=1,
        timeout_s=timeout_s,
    )
    assert config.timeout_s == pytest.approx(timeout_s)
