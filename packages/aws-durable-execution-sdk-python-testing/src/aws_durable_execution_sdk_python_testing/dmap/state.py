"""Everything one distributed map run knows.

The run lane owns one ``DistributedMapState``. Event rules and the
engine change it. ``schedule`` only reads it.
"""

from __future__ import annotations

import datetime
import threading
import uuid
from collections import deque
from dataclasses import dataclass, field
from enum import Enum
from typing import TYPE_CHECKING, Protocol

from aws_durable_execution_sdk_python.lambda_service import (
    DistributedMapDetails,
    DistributedMapOptions,
    DistributedMapResultItem,
    ErrorObject,
    OperationStatus,
)

from aws_durable_execution_sdk_python_testing.dmap.policy import (
    CompletionTolerance,
    RetryPolicy,
    RunLimits,
)
from aws_durable_execution_sdk_python_testing.dmap.requests import SourceItem
from aws_durable_execution_sdk_python_testing.dmap.responses import (
    MAX_RUN_ERROR_SIZE_BYTES,
    limit_error,
)


if TYPE_CHECKING:
    from concurrent.futures import Future

    from aws_durable_execution_sdk_python_testing.dmap.activities import (
        _GroupCollector,
    )
    from aws_durable_execution_sdk_python_testing.dmap.engine import (
        DistributedMapRun,
    )
    from aws_durable_execution_sdk_python_testing.dmap.invoker import (
        ResolvedFunction,
    )


INTERNAL_ERROR_MESSAGE = "We encountered an internal error. Please try again."
ITEM_STOPPED_ERROR = ErrorObject(
    message="The distributed map run ended before the item completed.",
    type="ItemStoppedByDistributedMap",
    data=None,
    stack_trace=None,
)
INLINE_RESULT_LIMIT_MESSAGE = (
    "The distributed map run's inline results are larger than 1048576 bytes."
)


class FunctionPreflight(Enum):
    """What preflight learned about a processor or reader."""

    READY = "READY"
    NOT_INVOCABLE = "NOT_INVOCABLE"
    DURABLE = "DURABLE"


class DistributedMapErrorType(Enum):
    """A run's completion reason, valued by its run error type."""

    FAILURE_TOLERANCE_EXCEEDED = "FailureToleranceExceeded"
    SOURCE_FAILED = "SourceReadFailed"
    PROCESSOR_FAILED = "ProcessorInvocationFailed"
    INLINE_RESULT_LIMIT_EXCEEDED = "InlineResultSizeExceeded"
    INTERNAL_ERROR = "InternalError"


class RunStatus(Enum):
    """RUNNING, or the stopping status the run closes with."""

    RUNNING = "RUNNING"
    FAILED = "FAILED"
    TIMED_OUT = "TIMED_OUT"
    STOPPED = "STOPPED"

    @property
    def rank(self) -> int:
        # FAILED over TIMED_OUT over STOPPED.
        return ("RUNNING", "STOPPED", "TIMED_OUT", "FAILED").index(self.value)


class PreflightState(Enum):
    NOT_STARTED = "NOT_STARTED"
    OPEN = "OPEN"
    DONE = "DONE"


@dataclass(frozen=True)
class TerminalCause:
    """A stopping run's reason and error."""

    error_type: DistributedMapErrorType | str | None = None
    message: str | None = None
    # Only an error from the reader function itself keeps these.
    data: str | None = None
    stack_trace: list[str] | None = None

    @classmethod
    def failed(
        cls,
        reason: DistributedMapErrorType | str,
        message: str | None = None,
        *,
        data: str | None = None,
        stack_trace: list[str] | None = None,
    ) -> TerminalCause:
        """A FAILED cause. An internal error carries the service message."""
        if reason is DistributedMapErrorType.INTERNAL_ERROR:
            return cls(reason, INTERNAL_ERROR_MESSAGE)
        return cls(reason, message, data, stack_trace)

    @classmethod
    def source_failed(cls, error: ErrorObject) -> TerminalCause:
        """SOURCE_FAILED with the message, data and stack trace of ``error``."""
        return cls(
            DistributedMapErrorType.SOURCE_FAILED,
            error.message,
            error.data,
            error.stack_trace,
        )

    def to_error(self) -> ErrorObject | None:
        """The run error, limited after its type is set, or None when the cause has no type."""
        if self.error_type is None:
            return None
        error_type = (
            self.error_type.value
            if isinstance(self.error_type, DistributedMapErrorType)
            else self.error_type
        )
        error = ErrorObject(
            message=self.message,
            type=error_type,
            data=self.data,
            stack_trace=self.stack_trace,
        )
        return limit_error(error, MAX_RUN_ERROR_SIZE_BYTES)


@dataclass(frozen=True)
class BatchAttempt:
    """One dispatch of a batch.

    ``failed_attempts`` excludes infrastructure failures. The batch's own
    elapsed is the monotonic time since ``first_failure_monotonic`` plus
    ``skipped_seconds``, the skipped time of its own backoffs.
    ``earlier_errors`` holds each item's error from the attempt before
    this retry, so a stop can fail the item with it. ``batch_seq`` is the
    batch's 0-based place in source order. Its retries keep it.
    ``attempt`` is 1 for the first attempt and grows by 1 per retry.
    A retry's ``ready_point`` is its ready time on the run timeline.
    """

    items: list[SourceItem]
    ready_at: datetime.datetime
    attempt: int = 1
    failed_attempts: int = 0
    first_failure_monotonic: float | None = None
    skipped_seconds: float = 0.0
    earlier_errors: tuple[ErrorObject | None, ...] | None = None
    batch_seq: int = 0
    ready_point: float | None = None
    attempt_id: str = field(default_factory=lambda: uuid.uuid4().hex)


class TimerHandle(Protocol):
    """An armed timer. ``cancel`` stops it from firing."""

    def cancel(self) -> bool: ...


@dataclass
class ReaderRetry:
    """The reader's retry record for the page awaiting retry.

    ``attempt`` counts function and infrastructure failures together.
    The infrastructure budget is the monotonic time since
    ``first_infrastructure_failure_monotonic`` plus ``skipped_seconds``.
    ``ready_point`` is the retry's ready time on the run timeline.
    """

    attempt: int = 0
    function_errors: int = 0
    first_infrastructure_failure_monotonic: float | None = None
    skipped_seconds: float = 0.0
    ready_at: datetime.datetime | None = None
    ready_point: float | None = None


@dataclass
class OpenChunk:
    """An open reader chunk with its pool future and its stop flag."""

    activity_id: str
    future: Future[None] | None = None
    stop_flag: threading.Event = field(default_factory=threading.Event)


@dataclass
class OpenGroup:
    """An open dispatch group with its attempts and the collector of its batch tasks."""

    activity_id: str
    attempts: list[BatchAttempt]
    collector: _GroupCollector


@dataclass(frozen=True)
class DistributedMapRunOutcome:
    """The terminal status of a run and the details the parent operation carries."""

    status: OperationStatus
    details: DistributedMapDetails

    @classmethod
    def start_failure(cls) -> DistributedMapRunOutcome:
        """The FAILED outcome of a run that failed to start, with zero counts and no run ARN."""
        return cls(
            OperationStatus.FAILED,
            DistributedMapDetails(
                success_count=0,
                failure_count=0,
                read_count=0,
                error=ErrorObject(
                    message=f"{INTERNAL_ERROR_MESSAGE} (RequestId: {uuid.uuid4()})",
                    type=DistributedMapErrorType.INTERNAL_ERROR.value,
                    data=None,
                    stack_trace=None,
                ),
            ),
        )


@dataclass
class DistributedMapState:
    """Everything one run knows, including its identity."""

    run: DistributedMapRun
    operation_id: str
    options: DistributedMapOptions
    skip_backoffs: bool
    limits: RunLimits
    retry_policy: RetryPolicy
    tolerance: CompletionTolerance

    status: RunStatus = RunStatus.RUNNING
    cause: TerminalCause | None = None

    preflight: PreflightState = PreflightState.NOT_STARTED
    preflight_activity_id: str | None = None
    preflight_future: Future[None] | None = None
    resolved_processor: ResolvedFunction | None = None
    processor_preflight: FunctionPreflight | None = None
    # A qualified durable reader reads through reader executions.
    reader_preflight: FunctionPreflight | None = None
    resolved_reader: ResolvedFunction | None = None

    reader_state: str | None = None
    max_items_per_page: int | None = None
    reader_retry: ReaderRetry | None = None
    source_exhausted: bool = False
    item_limit_reached: bool = False
    inline_offset: int = 0
    chunk: OpenChunk | None = None

    # Each prepared batch with its batch_seq, in source order.
    prepared: deque[tuple[int, list[SourceItem]]] = field(default_factory=deque)
    next_batch_seq: int = 0
    retries: list[BatchAttempt] = field(default_factory=list)
    in_flight: dict[str, BatchAttempt] = field(default_factory=dict)
    groups: dict[str, OpenGroup] = field(default_factory=dict)

    items_read: int = 0
    succeeded: int = 0
    failed: int = 0
    stop_failed_item: bool = False

    # The run timeline holds the monotonic moment of Start, the
    # skipped time of the run's own backoffs, the run timeout length, the
    # real run-timeout timer, and whether TimedOut applied.
    start_monotonic: float | None = None
    run_skipped: float = 0.0
    run_timeout_seconds: int | None = None
    run_timeout_timer_id: str | None = None
    timed_out: bool = False
    timers: dict[str, TimerHandle] = field(default_factory=dict)
    # The ready time and the run-timeline ready point of each armed retry timer.
    retry_timer_ready_ats: dict[str, tuple[datetime.datetime, float]] = field(
        default_factory=dict
    )

    drain_initialized: bool = False
    drain_timer_id: str | None = None
    drain_window_closed: bool = False
    in_flight_work_stopped: bool = False
    # Whether StopDurableChildren ran, and the child completion timer.
    children_stopped: bool = False
    child_completion_timer_id: str | None = None

    results: list[tuple[int, DistributedMapResultItem]] = field(default_factory=list)
    results_bytes: int = 0
    inline_limit_exceeded: bool = False

    parent_ended: bool = False
    closed: bool = False
    # An INLINE run reports its total as read only once preflight applied no stop.
    preflight_passed: bool = False

    @property
    def stopping(self) -> bool:
        return self.status is not RunStatus.RUNNING

    @property
    def reading_complete(self) -> bool:
        return self.source_exhausted or self.item_limit_reached

    @property
    def work_in_flight(self) -> bool:
        """An open activity or a batch in flight."""
        return (
            self.preflight is PreflightState.OPEN
            or self.chunk is not None
            or bool(self.groups)
            or bool(self.in_flight)
        )

    @property
    def stop_changed_no_item_outcome(self) -> bool:
        """The run is STOPPED, and every read item had its outcome before the stop."""
        return (
            self.status is RunStatus.STOPPED
            and self.reading_complete
            and not self.prepared
            and not self.retries
            and not self.work_in_flight
            and not self.stop_failed_item
            and self.succeeded + self.failed == self.items_read
        )
