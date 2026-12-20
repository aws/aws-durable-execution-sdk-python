"""Run limits, completion tolerance, retry rules, and unsupported S3 messages for a distributed map run."""

from __future__ import annotations

import datetime
import decimal
import random
from dataclasses import dataclass

from aws_durable_execution_sdk_python.lambda_service import (
    DistributedMapCompletionConfig,
    DistributedMapOptions,
    DistributedMapProcessorConfig,
    DistributedMapResultCollectionMode,
)

from aws_durable_execution_sdk_python_testing.exceptions import (
    InvalidParameterValueException,
)


INVALID_COMPLETION_CONFIG_MESSAGE = (
    "CompletionConfig must set exactly one of ToleratedFailureCount (0 or more) and "
    "ToleratedFailurePercentage (0 to 100), and may set MinimumSampleSize (1 or more) "
    "only with ToleratedFailurePercentage."
)
FAILURE_TOLERANCE_EXCEEDED_MESSAGE = (
    "The distributed map run failed because more items failed than its failure "
    "tolerance allows."
)
DEFAULT_MINIMUM_SAMPLE_SIZE = 100
DEFAULT_MAX_RETRY_ATTEMPTS = 2
UNBOUNDED_RETRY_ATTEMPTS = -1
# The item limit of a run whose source sets no MaxItems. It is the service's
# largest MaxItemsToRead.
MAX_ITEMS_PER_RUN = 100_000_000
DEFAULT_MAX_RETRY_DURATION_SECONDS = 21_600
BACKOFF_BASE_MILLIS = 2_000
BACKOFF_CAP_MILLIS = 300_000
DEFAULT_BATCH_SIZE = 100
# The default of the account's maximum run duration.
MAX_RUN_DURATION_SECONDS = 1_296_000
DEFAULT_TIMEOUT_SECONDS = MAX_RUN_DURATION_SECONDS
_MAX_BACKOFF_DOUBLINGS = 30
S3_SOURCE_UNSUPPORTED_MESSAGE = (
    "Distributed map S3 sources are not implemented in the local runner."
)
S3_DESTINATION_UNSUPPORTED_MESSAGE = (
    "Distributed map S3 destinations are not implemented in the local runner."
)
DEFAULT_COMPLETION_CONFIG = DistributedMapCompletionConfig(tolerated_failure_count=0)


@dataclass(frozen=True)
class CompletionTolerance:
    """A validated completion config. It sets how many permanent item failures a run tolerates."""

    config: DistributedMapCompletionConfig

    @classmethod
    def create(
        cls, config: DistributedMapCompletionConfig | None
    ) -> CompletionTolerance:
        """Validate ``config``. None tolerates no failures. Raise InvalidParameterValueException when malformed."""
        if config is None:
            return cls(DEFAULT_COMPLETION_CONFIG)
        has_count = config.tolerated_failure_count is not None
        has_percentage = config.tolerated_failure_percentage is not None
        has_sample_size = config.minimum_sample_size is not None
        if has_count == has_percentage or (has_sample_size and not has_percentage):
            raise InvalidParameterValueException(INVALID_COMPLETION_CONFIG_MESSAGE)
        return cls(config)

    def is_breached(
        self, *, succeeded: int, failed: int, known_total: int | None
    ) -> bool:
        """Return whether permanent failures exceed the tolerance.

        ``known_total`` is the run's item total when it is known. An INLINE
        source knows it from the start. A reader knows it once reading ends. A known
        total replaces the minimum sample size, and a total of 0 never
        breaches.
        """
        if self.config.tolerated_failure_count is not None:
            return failed > self.config.tolerated_failure_count
        percentage = self.config.tolerated_failure_percentage
        if percentage is None:
            return False
        tolerated = decimal.Decimal(_tolerated_percentage_text(percentage))
        if known_total is not None:
            return known_total > 0 and decimal.Decimal(failed) * 100 > (
                tolerated * known_total
            )
        completed = succeeded + failed
        sample = self.config.minimum_sample_size or DEFAULT_MINIMUM_SAMPLE_SIZE
        if completed < sample:
            return False
        return decimal.Decimal(failed) * 100 > tolerated * completed

    def breach_message(
        self, *, succeeded: int, failed: int, known_total: int | None
    ) -> str:
        """The run error message of a breach, with the counts and the tolerance."""
        percentage = self.config.tolerated_failure_percentage
        if percentage is None:
            count = self.config.tolerated_failure_count
            details = f"Failed items: {failed}. ToleratedFailureCount: {count}."
        elif known_total is None:
            details = (
                f"Failed items: {failed} of {succeeded + failed} completed. "
                f"ToleratedFailurePercentage: {_tolerated_percentage_text(percentage)}."
            )
        else:
            details = (
                f"Failed items: {failed} of {known_total}. "
                f"ToleratedFailurePercentage: {_tolerated_percentage_text(percentage)}."
            )
        return f"{FAILURE_TOLERANCE_EXCEEDED_MESSAGE} {details}"


def _tolerated_percentage_text(value: float) -> str:
    """The shortest decimal text of ``value``."""
    return format(decimal.Decimal(repr(value)).normalize(), "f")


def backoff_delay_seconds(attempt: int, rng: random.Random) -> int:
    """Return the half-jitter delay after a failed ``attempt``, counting from 1.

    The delay is ``max(2 s, floor(U[c / 2, c]))`` with ceiling
    ``c = min(300 s, 2 s * 2^(attempt - 1))``.
    """
    doublings = min(attempt - 1, _MAX_BACKOFF_DOUBLINGS)
    ceiling = min(BACKOFF_BASE_MILLIS * 2**doublings, BACKOFF_CAP_MILLIS)
    return max(BACKOFF_BASE_MILLIS // 1000, rng.randint(ceiling // 2, ceiling) // 1000)


@dataclass(frozen=True)
class RetryPolicy:
    """Retry limits. ``max_attempts`` of -1 means no attempt limit."""

    max_attempts: int
    max_duration_seconds: int

    @classmethod
    def from_processor_config(
        cls, processor: DistributedMapProcessorConfig
    ) -> RetryPolicy:
        """Resolve the processor's retry fields, applying the defaults."""
        attempts = processor.max_retry_attempts
        duration = processor.max_retry_duration_seconds
        return cls(
            max_attempts=DEFAULT_MAX_RETRY_ATTEMPTS if attempts is None else attempts,
            max_duration_seconds=DEFAULT_MAX_RETRY_DURATION_SECONDS
            if duration is None
            else duration,
        )

    @staticmethod
    def whole_seconds(moment: datetime.datetime) -> datetime.datetime:
        """Return ``moment`` truncated to whole seconds, the precision of retry timing."""
        return moment.replace(microsecond=0)

    def can_retry(
        self,
        failed_attempts: int,
        first_failure: datetime.datetime,
        ready_at: datetime.datetime,
    ) -> bool:
        """Return whether work with ``failed_attempts`` counted failures may run again at ``ready_at``."""
        under_attempts = (
            self.max_attempts == UNBOUNDED_RETRY_ATTEMPTS
            or failed_attempts <= self.max_attempts
        )
        max_duration = datetime.timedelta(seconds=self.max_duration_seconds)
        return under_attempts and self.whole_seconds(ready_at) < (
            self.whole_seconds(first_failure) + max_duration
        )


@dataclass(frozen=True)
class RunLimits:
    """The run options with the defaults applied."""

    batch_size: int
    max_items_to_read: int
    inline_results: bool
    timeout_seconds: int

    @classmethod
    def from_options(cls, options: DistributedMapOptions) -> RunLimits:
        """Resolve batch size, item cap, result collection and timeout from ``options``."""
        collection = options.result_collection
        batch_size = options.processor.batch_size
        max_items = options.source.max_items
        timeout_seconds = options.timeout_seconds
        return cls(
            batch_size=DEFAULT_BATCH_SIZE if batch_size is None else batch_size,
            max_items_to_read=MAX_ITEMS_PER_RUN if max_items is None else max_items,
            inline_results=collection is not None
            and collection.mode is DistributedMapResultCollectionMode.INLINE,
            timeout_seconds=DEFAULT_TIMEOUT_SECONDS
            if timeout_seconds is None
            else timeout_seconds,
        )
