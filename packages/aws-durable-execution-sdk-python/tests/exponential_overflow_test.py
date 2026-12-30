"""Exponential backoff remains capped when the power exceeds the float range."""

from unittest.mock import patch

import pytest

from aws_durable_execution_sdk_python.config import Duration, JitterStrategy
from aws_durable_execution_sdk_python.exceptions import WaitForConditionError
from aws_durable_execution_sdk_python.retries import (
    RetryStrategyConfig,
    create_retry_strategy,
)
from aws_durable_execution_sdk_python.waits import (
    WaitStrategyConfig,
    create_wait_strategy,
)


def _delay(
    kind: str,
    attempt: int,
    *,
    rate: int | float = 2.0,
    initial: int = 5,
    maximum: int = 120,
    jitter: JitterStrategy = JitterStrategy.NONE,
) -> int:
    if kind == "retry":
        retry = create_retry_strategy(
            RetryStrategyConfig(
                max_attempts=10000,
                initial_delay=Duration(initial),
                max_delay=Duration(maximum),
                backoff_rate=rate,
                jitter_strategy=jitter,
            )
        )
        decision = retry(ValueError("transient"), attempt)
        assert decision.should_retry
        return decision.delay_seconds

    wait = create_wait_strategy(
        WaitStrategyConfig[bool](
            should_continue_polling=lambda _: True,
            max_attempts=10000,
            initial_delay=Duration(initial),
            max_delay=Duration(maximum),
            backoff_rate=rate,
            jitter_strategy=jitter,
        )
    )
    waiting = wait(True, attempt)
    assert waiting.should_continue
    return waiting.delay_seconds


@pytest.mark.parametrize("kind", ["retry", "wait"])
@pytest.mark.parametrize(
    ("rate", "attempt", "expected"),
    [
        (2.0, 1, 5),
        (2.0, 2, 10),
        (2.0, 4, 40),
        (2.0, 10, 120),
        (2.0, 1024, 120),
        (2.0, 1025, 120),
        (2.0, 9999, 120),
        (1.5, 2000, 120),
        (10.0, 1000, 120),
        (2, 1025, 120),
        (1.0, 9999, 5),
        (0.5, 4, 1),
        (0.5, 9999, 1),
        (float("inf"), 2, 120),
    ],
)
def test_exponential_delay(
    kind: str, rate: int | float, attempt: int, expected: int
) -> None:
    assert _delay(kind, attempt, rate=rate) == expected


@pytest.mark.parametrize("kind", ["retry", "wait"])
@pytest.mark.parametrize(
    ("jitter", "expected"),
    [
        (JitterStrategy.NONE, 120),
        (JitterStrategy.FULL, 30),
        (JitterStrategy.HALF, 75),
    ],
)
def test_overflow_delay_applies_jitter_to_maximum(
    kind: str, jitter: JitterStrategy, expected: int
) -> None:
    with patch(
        "aws_durable_execution_sdk_python.config.random.random", return_value=0.25
    ):
        assert _delay(kind, 2000, jitter=jitter) == expected


@pytest.mark.parametrize("kind", ["retry", "wait"])
@pytest.mark.parametrize(
    ("initial", "maximum"),
    [
        (0, 120),
        (5, 0),
        (0, 0),
    ],
)
def test_overflow_with_zero_delay(kind: str, initial: int, maximum: int) -> None:
    # Both strategies enforce a minimum delay of one second.
    assert _delay(kind, 2000, initial=initial, maximum=maximum) == 1


@pytest.mark.parametrize("kind", ["retry", "wait"])
def test_overflow_with_negative_rate_still_raises(kind: str) -> None:
    with pytest.raises(OverflowError):
        _delay(kind, 2000, rate=-2.0)


def test_overflow_does_not_extend_retry_or_polling_limits() -> None:
    retry = create_retry_strategy(RetryStrategyConfig(max_attempts=2000))
    assert not retry(ValueError("transient"), 2000).should_retry

    wait = create_wait_strategy(
        WaitStrategyConfig[bool](
            should_continue_polling=lambda pending: pending, max_attempts=2000
        )
    )
    with pytest.raises(WaitForConditionError):
        wait(True, 2000)
    assert not wait(False, 1500).should_continue


def test_retry_pause_is_preserved_after_overflow() -> None:
    retry = create_retry_strategy(
        RetryStrategyConfig(
            max_attempts=2001,
            jitter_strategy=JitterStrategy.NONE,
            pause_every=1000,
        )
    )
    decision = retry(ValueError("transient"), 2000)
    assert decision.should_retry
    assert decision.pause
    assert decision.delay_seconds == 300
