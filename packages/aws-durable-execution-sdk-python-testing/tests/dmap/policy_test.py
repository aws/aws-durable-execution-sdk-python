"""Tests for distributed map run limits, completion tolerance and retry rules."""

from __future__ import annotations

import datetime
import random

import pytest
from aws_durable_execution_sdk_python.lambda_service import (
    DistributedMapCompletionConfig,
    DistributedMapOptions,
    DistributedMapProcessorConfig,
    DistributedMapResultCollectionConfig,
    DistributedMapResultCollectionMode,
    DistributedMapSourceConfig,
)

from aws_durable_execution_sdk_python_testing.dmap.policy import (
    MAX_ITEMS_PER_RUN,
    CompletionTolerance,
    RetryPolicy,
    RunLimits,
    backoff_delay_seconds,
)
from aws_durable_execution_sdk_python_testing.exceptions import (
    InvalidParameterValueException,
)


@pytest.mark.parametrize(
    "config",
    [
        DistributedMapCompletionConfig(tolerated_failure_count=0),
        DistributedMapCompletionConfig(tolerated_failure_percentage=0),
        DistributedMapCompletionConfig(tolerated_failure_percentage=100),
        DistributedMapCompletionConfig(
            tolerated_failure_percentage=5, minimum_sample_size=1
        ),
    ],
)
def test_valid_completion_configs_pass(
    config: DistributedMapCompletionConfig,
) -> None:
    assert CompletionTolerance.create(config) == CompletionTolerance(config)


def test_no_completion_config_tolerates_no_failures() -> None:
    assert CompletionTolerance.create(None) == CompletionTolerance(
        DistributedMapCompletionConfig(tolerated_failure_count=0)
    )
    assert CompletionTolerance.create(None).is_breached(
        succeeded=0, failed=1, known_total=None
    )


@pytest.mark.parametrize(
    "config",
    [
        DistributedMapCompletionConfig(),
        DistributedMapCompletionConfig(
            tolerated_failure_count=1, tolerated_failure_percentage=1
        ),
        DistributedMapCompletionConfig(
            tolerated_failure_count=1, minimum_sample_size=10
        ),
        DistributedMapCompletionConfig(minimum_sample_size=10),
    ],
)
def test_invalid_completion_configs_raise_the_completion_config_message(
    config: DistributedMapCompletionConfig,
) -> None:
    with pytest.raises(InvalidParameterValueException) as raised:
        CompletionTolerance.create(config)

    assert raised.value.message == (
        "CompletionConfig must set exactly one of ToleratedFailureCount (0 or more) "
        "and ToleratedFailurePercentage (0 to 100), and may set MinimumSampleSize "
        "(1 or more) only with ToleratedFailurePercentage."
    )


def _breached(
    config: DistributedMapCompletionConfig,
    succeeded: int,
    failed: int,
    *,
    total: int | None = 0,
) -> bool:
    return CompletionTolerance(config).is_breached(
        succeeded=succeeded, failed=failed, known_total=total
    )


def test_count_tolerance_breaches_only_above_the_count() -> None:
    config = DistributedMapCompletionConfig(tolerated_failure_count=2)

    assert not _breached(config, 0, 2, total=None)
    assert _breached(config, 0, 3, total=None)


def test_percentage_with_known_total_uses_the_total() -> None:
    config = DistributedMapCompletionConfig(tolerated_failure_percentage=20)

    assert not _breached(config, 0, 2, total=10)
    assert _breached(config, 0, 3, total=10)
    assert not _breached(config, 0, 0, total=0)


def test_percentage_with_known_total_skips_the_minimum_sample_size() -> None:
    config = DistributedMapCompletionConfig(
        tolerated_failure_percentage=10, minimum_sample_size=100
    )

    # One failure of a known total of 5 breaches 10% from the first completion.
    assert _breached(config, 0, 1, total=5)
    assert not _breached(config, 0, 1, total=None)


def test_percentage_with_a_known_total_of_zero_never_breaches() -> None:
    config = DistributedMapCompletionConfig(tolerated_failure_percentage=0)

    assert not _breached(config, 0, 1, total=0)


def test_percentage_with_unknown_total_waits_for_the_sample() -> None:
    config = DistributedMapCompletionConfig(
        tolerated_failure_percentage=10, minimum_sample_size=4
    )

    assert not _breached(config, 1, 2, total=None)
    assert _breached(config, 2, 2, total=None)
    assert not _breached(config, 0, 0, total=None)


def test_percentage_with_unknown_total_defaults_the_sample_to_100() -> None:
    config = DistributedMapCompletionConfig(tolerated_failure_percentage=10)

    assert not _breached(config, 0, 99, total=None)
    assert _breached(config, 0, 100, total=None)


@pytest.mark.parametrize(
    ("percentage", "failed", "total", "breached"),
    [
        (5.6, 7, 125, False),
        (5.6, 8, 125, True),
        (33.3, 333, 1_000, False),
        (33.3, 334, 1_000, True),
        (5.6, 77, 1_375, False),
    ],
)
def test_percentage_compares_the_shortest_decimal_exactly(
    percentage: float, failed: int, total: int, breached: bool
) -> None:
    config = DistributedMapCompletionConfig(tolerated_failure_percentage=percentage)

    assert _breached(config, 0, failed, total=total) is breached


@pytest.mark.parametrize(
    ("config", "known_total", "details"),
    [
        (
            DistributedMapCompletionConfig(tolerated_failure_count=0),
            None,
            "Failed items: 1. ToleratedFailureCount: 0.",
        ),
        (
            DistributedMapCompletionConfig(tolerated_failure_percentage=5.6),
            None,
            "Failed items: 1 of 3 completed. ToleratedFailurePercentage: 5.6.",
        ),
        (
            DistributedMapCompletionConfig(tolerated_failure_percentage=50.0),
            10,
            "Failed items: 1 of 10. ToleratedFailurePercentage: 50.",
        ),
    ],
)
def test_breach_message_names_the_counts_and_the_tolerance(
    config: DistributedMapCompletionConfig, known_total: int | None, details: str
) -> None:
    message = CompletionTolerance(config).breach_message(
        succeeded=2, failed=1, known_total=known_total
    )

    assert message == (
        "The distributed map run failed because more items failed than its failure "
        f"tolerance allows. {details}"
    )


def test_retry_policy_defaults() -> None:
    policy = RetryPolicy.from_processor_config(DistributedMapProcessorConfig("p"))

    assert policy == RetryPolicy(max_attempts=2, max_duration_seconds=21_600)


T0 = datetime.datetime(2026, 1, 1, tzinfo=datetime.UTC)


def _at(seconds: int) -> datetime.datetime:
    return T0 + datetime.timedelta(seconds=seconds)


def test_retry_policy_counts_attempts() -> None:
    policy = RetryPolicy(max_attempts=2, max_duration_seconds=600)

    assert policy.can_retry(1, _at(0), _at(2))
    assert policy.can_retry(2, _at(0), _at(2))
    assert not policy.can_retry(3, _at(0), _at(2))


def test_retry_policy_zero_attempts_never_retries() -> None:
    assert not RetryPolicy(0, 600).can_retry(1, _at(0), _at(2))


def test_retry_policy_unbounded_attempts_are_limited_by_duration() -> None:
    policy = RetryPolicy(max_attempts=-1, max_duration_seconds=60)

    assert policy.can_retry(1000, _at(100), _at(159))
    assert not policy.can_retry(1000, _at(100), _at(160))


def test_retry_policy_compares_whole_seconds() -> None:
    policy = RetryPolicy(max_attempts=-1, max_duration_seconds=60)
    first_failure = T0 + datetime.timedelta(seconds=0.9)

    assert not policy.can_retry(1, first_failure, T0 + datetime.timedelta(seconds=60.8))
    assert policy.can_retry(1, first_failure, T0 + datetime.timedelta(seconds=59.9))


def test_whole_seconds_drops_the_fraction() -> None:
    assert RetryPolicy.whole_seconds(T0 + datetime.timedelta(seconds=1.75)) == _at(1)


def test_backoff_has_a_two_second_floor() -> None:
    rng = random.Random(0)

    assert all(backoff_delay_seconds(1, rng) == 2 for _ in range(100))


def test_backoff_grows_and_caps_at_300_seconds() -> None:
    rng = random.Random(0)
    values = [backoff_delay_seconds(n, rng) for n in range(1, 40) for _ in range(20)]

    assert min(values) >= 2
    assert max(values) <= 300
    assert max(backoff_delay_seconds(3, rng) for _ in range(200)) <= 8


class _MaxRandom(random.Random):
    def randint(self, a: int, b: int) -> int:  # type: ignore[override]
        return b


class _MinRandom(random.Random):
    def randint(self, a: int, b: int) -> int:  # type: ignore[override]
        return a


def test_backoff_ceiling_doubles_per_attempt() -> None:
    assert [backoff_delay_seconds(n, _MaxRandom()) for n in range(1, 10)] == [
        2,
        4,
        8,
        16,
        32,
        64,
        128,
        256,
        300,
    ]


def test_backoff_is_half_jitter() -> None:
    # The draw never goes below half the ceiling.
    assert [backoff_delay_seconds(n, _MinRandom()) for n in range(1, 10)] == [
        2,
        2,
        4,
        8,
        16,
        32,
        64,
        128,
        150,
    ]


def _run_options(
    *,
    max_items: int | None = None,
    batch_size: int | None = None,
    collection: DistributedMapResultCollectionConfig | None = None,
    timeout: int | None = None,
) -> DistributedMapOptions:
    return DistributedMapOptions(
        max_concurrency=1,
        source=DistributedMapSourceConfig.create_inline(["a"], max_items=max_items),
        processor=DistributedMapProcessorConfig("p", batch_size=batch_size),
        result_collection=collection,
        timeout_seconds=timeout,
    )


def test_run_limits_apply_the_defaults() -> None:
    assert RunLimits.from_options(_run_options()) == RunLimits(
        batch_size=100,
        max_items_to_read=100_000_000,
        inline_results=False,
        timeout_seconds=1_296_000,
    )


def test_run_limits_read_the_options() -> None:
    options = _run_options(
        max_items=5,
        batch_size=3,
        collection=DistributedMapResultCollectionConfig(
            DistributedMapResultCollectionMode.INLINE
        ),
        timeout=60,
    )

    assert RunLimits.from_options(options) == RunLimits(
        batch_size=3, max_items_to_read=5, inline_results=True, timeout_seconds=60
    )


def test_run_limits_use_the_requested_item_count() -> None:
    requested = RunLimits.from_options(_run_options(max_items=100_000_000))
    unset = RunLimits.from_options(_run_options())

    assert requested.max_items_to_read == 100_000_000
    assert unset.max_items_to_read == MAX_ITEMS_PER_RUN
