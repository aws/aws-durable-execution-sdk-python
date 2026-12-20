"""What a distributed map run starts next.

``schedule`` reads the run state and returns actions. It does not
modify the run state.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from aws_durable_execution_sdk_python.lambda_service import OperationStatus

from aws_durable_execution_sdk_python_testing.dmap.policy import (
    MAX_RUN_DURATION_SECONDS,
)
from aws_durable_execution_sdk_python_testing.dmap.state import (
    INLINE_RESULT_LIMIT_MESSAGE,
    BatchAttempt,
    DistributedMapErrorType,
    DistributedMapState,
    PreflightState,
    RunStatus,
)


if TYPE_CHECKING:
    import datetime


DRAIN_WINDOW_SECONDS = 900
# How long a run waits for its stopped children.
CHILD_COMPLETION_TIMEOUT_SECONDS = 60


@dataclass(frozen=True)
class BeginStop:
    """Set the closing status, which only rises from STOPPED to TIMED_OUT to FAILED."""

    status: RunStatus
    reason: DistributedMapErrorType | None = None
    message: str | None = None


@dataclass(frozen=True)
class Close:
    """Build the outcome, remove the run and schedule the parent's completion."""

    status: OperationStatus


@dataclass(frozen=True)
class FailPendingRetries:
    """Fail each ran-before pending retry with its earlier attempt's errors."""


@dataclass(frozen=True)
class StopChunk:
    """Cancel the open reader chunk."""


@dataclass(frozen=True)
class CloseDrainWindow:
    """Close an open drain window once nothing is in flight."""


@dataclass(frozen=True)
class ArmDrainTimer:
    seconds: int = DRAIN_WINDOW_SECONDS


@dataclass(frozen=True)
class StopInFlightWork:
    """Fail the work still in flight when the drain window closed."""


@dataclass(frozen=True)
class StopDurableChildren:
    """Stop every linked child of the run. The links and attempts stay."""


@dataclass(frozen=True)
class ArmChildCompletionTimer:
    seconds: int = CHILD_COMPLETION_TIMEOUT_SECONDS


@dataclass(frozen=True)
class ArmRunTimeout:
    seconds: int


@dataclass(frozen=True)
class StartPreflight:
    pass


@dataclass(frozen=True)
class StartChunk:
    pass


@dataclass(frozen=True)
class StartGroup:
    attempts: tuple[BatchAttempt, ...]


@dataclass(frozen=True)
class ArmRetryTimer:
    ready_at: datetime.datetime


Action = (
    BeginStop
    | Close
    | FailPendingRetries
    | StopChunk
    | CloseDrainWindow
    | ArmDrainTimer
    | StopInFlightWork
    | StopDurableChildren
    | ArmChildCompletionTimer
    | ArmRunTimeout
    | StartPreflight
    | StartChunk
    | StartGroup
    | ArmRetryTimer
)


def known_total(state: DistributedMapState) -> int | None:
    """The run's total item count, or None while a reader source is still reading."""
    inline = state.options.source.inline_source_config
    if inline is not None:
        return min(len(inline.items), state.limits.max_items_to_read)
    return state.items_read if state.reading_complete else None


def threshold_breached(state: DistributedMapState) -> bool:
    """The failure threshold is breached and applies.

    It applies while the run is running. It also applies while the run is stopping
    when the stop changed no item's outcome.
    """
    return (
        not state.stopping or state.stop_changed_no_item_outcome
    ) and state.tolerance.is_breached(
        succeeded=state.succeeded, failed=state.failed, known_total=known_total(state)
    )


def schedule(state: DistributedMapState, now: datetime.datetime) -> list[Action]:
    """The actions to carry out next, in rule order."""
    if state.closed:
        return []
    # 1. Threshold.
    if threshold_breached(state):
        return [
            BeginStop(
                RunStatus.FAILED,
                DistributedMapErrorType.FAILURE_TOLERANCE_EXCEEDED,
                state.tolerance.breach_message(
                    succeeded=state.succeeded,
                    failed=state.failed,
                    known_total=known_total(state),
                ),
            )
        ]
    # 2. SUCCEEDED.
    if (
        state.status is RunStatus.RUNNING
        and state.preflight is PreflightState.DONE
        and state.reading_complete
        and not state.prepared
        and not state.work_in_flight
        and not state.retries
    ):
        return [Close(OperationStatus.SUCCEEDED)]
    if (
        state.status is RunStatus.STOPPED
        and state.stop_changed_no_item_outcome
        and not state.drain_window_closed
    ):
        if state.inline_limit_exceeded:
            return [
                BeginStop(
                    RunStatus.FAILED,
                    DistributedMapErrorType.INLINE_RESULT_LIMIT_EXCEEDED,
                    INLINE_RESULT_LIMIT_MESSAGE,
                )
            ]
        return [Close(OperationStatus.SUCCEEDED)]
    # 3. Drain.
    if state.stopping:
        return _drain(state)
    # 4. The run timeout and preflight, once.
    actions: list[Action] = []
    if state.run_timeout_seconds is None:
        actions.append(
            ArmRunTimeout(min(state.limits.timeout_seconds, MAX_RUN_DURATION_SECONDS))
        )
    if state.preflight is PreflightState.NOT_STARTED:
        actions.append(StartPreflight())
    if state.preflight is not PreflightState.DONE:
        return actions
    # 5. Read, dispatch, and wake retries.
    reader_ready_at = (
        state.reader_retry.ready_at if state.reader_retry is not None else None
    )
    reader_waiting = reader_ready_at is not None and reader_ready_at > now
    if state.chunk is None and not state.reading_complete and not reader_waiting:
        actions.append(StartChunk())
    actions.extend(_start_groups(state, now))
    # One retry timer for the earliest future ready time.
    ready_ats = [r.ready_at for r in state.retries if r.ready_at > now]
    if reader_ready_at is not None and reader_waiting:
        ready_ats.append(reader_ready_at)
    if ready_ats:
        earliest = min(ready_ats)
        if earliest not in (
            ready_at for ready_at, _ in state.retry_timer_ready_ats.values()
        ):
            actions.append(ArmRetryTimer(earliest))
    return actions


def _drain(state: DistributedMapState) -> list[Action]:
    actions: list[Action] = []
    # Pending retries fail on every drain step.
    # The first step always runs it, so it sets drain_initialized.
    if not state.drain_initialized or state.retries:
        actions.append(FailPendingRetries())
    if not state.drain_initialized:
        if state.chunk is not None:
            actions.append(StopChunk())
        if state.work_in_flight and state.drain_timer_id is None:
            actions.append(ArmDrainTimer())
        return actions
    # drain_initialized is true here, and CloseDrainWindow closes an open
    # window once nothing is in flight.
    if not state.work_in_flight and state.drain_window_closed:
        actions.append(Close(OperationStatus(state.status.value)))
        return actions
    if not state.drain_window_closed:
        # With nothing in flight the window closes at once.
        if not state.work_in_flight:
            actions.append(CloseDrainWindow())
        elif state.drain_timer_id is None:
            actions.append(ArmDrainTimer())
        return actions
    if not state.in_flight_work_stopped:
        actions.append(StopInFlightWork())
        return actions
    # An open durable group can still start a child, so the children are
    # stopped only once no group is open. With no group open,
    # every batch in flight is a durable batch whose child started.
    if not state.groups and state.in_flight and not state.children_stopped:
        actions.extend([StopDurableChildren(), ArmChildCompletionTimer()])
    return actions


def _start_groups(state: DistributedMapState, now: datetime.datetime) -> list[Action]:
    # The engine fails the run with InternalError when schedule raises.
    if state.limits.batch_size < 1:
        msg = f"BatchSize {state.limits.batch_size} is below 1."
        raise ValueError(msg)
    free = state.options.max_concurrency - len(state.in_flight)
    if free <= 0:
        return []
    candidates: list[BatchAttempt] = [r for r in state.retries if r.ready_at <= now]
    candidates = candidates[:free]
    for batch_seq, items in list(state.prepared)[: free - len(candidates)]:
        candidates.append(BatchAttempt(items=items, ready_at=now, batch_seq=batch_seq))
    return [StartGroup(tuple(candidates))] if candidates else []
