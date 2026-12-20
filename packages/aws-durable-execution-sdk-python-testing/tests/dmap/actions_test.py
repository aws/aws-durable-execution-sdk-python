"""Unit tests of ``schedule``, which takes plain states and returns actions."""

from __future__ import annotations

import copy
import datetime
import decimal
from typing import Any

import pytest
from aws_durable_execution_sdk_python.lambda_service import (
    DistributedMapCompletionConfig,
    ErrorObject,
    OperationStatus,
)

from aws_durable_execution_sdk_python_testing.dmap.activities import _GroupCollector
from aws_durable_execution_sdk_python_testing.dmap.engine import DistributedMapRun
from aws_durable_execution_sdk_python_testing.dmap.policy import (
    CompletionTolerance,
    RetryPolicy,
    RunLimits,
)
from aws_durable_execution_sdk_python_testing.dmap.requests import SourceItem
from aws_durable_execution_sdk_python_testing.dmap.actions import (
    ArmChildCompletionTimer,
    ArmDrainTimer,
    ArmRetryTimer,
    ArmRunTimeout,
    BeginStop,
    Close,
    CloseDrainWindow,
    FailPendingRetries,
    StartChunk,
    StartGroup,
    StartPreflight,
    StopChunk,
    StopDurableChildren,
    StopInFlightWork,
    schedule,
)
from aws_durable_execution_sdk_python_testing.dmap.state import (
    INTERNAL_ERROR_MESSAGE,
    BatchAttempt,
    DistributedMapErrorType,
    DistributedMapState,
    OpenChunk,
    OpenGroup,
    PreflightState,
    ReaderRetry,
    RunStatus,
    TerminalCause,
)
from tests.dmap.engine_driver import START, EngineDriver, options, reader_source


NOW = START + datetime.timedelta(seconds=100)
ERR = ErrorObject(message="e", type="E", data=None, stack_trace=None)
BREACH = (
    "The distributed map run failed because more items failed than its failure "
    "tolerance allows. "
)


def _state(**opts: Any) -> DistributedMapState:
    effective = options(**opts)
    return DistributedMapState(
        run=DistributedMapRun(
            execution_arn="parent",
            run_arn="arn-parent/distributed-map-run/r",
            account_id="123456789012",
            started_at=START,
        ),
        operation_id="op",
        options=effective,
        skip_backoffs=True,
        limits=RunLimits.from_options(effective),
        retry_policy=RetryPolicy.from_processor_config(effective.processor),
        tolerance=CompletionTolerance.create(effective.completion_config),
    )


def _running(**opts: Any) -> DistributedMapState:
    """A run past preflight, with its timeout armed."""
    state = _state(**opts)
    state.run_timeout_seconds = 1_296_000
    state.preflight = PreflightState.DONE
    return state


def _batch(*indexes: int) -> list[SourceItem]:
    return [SourceItem(i, str(i)) for i in indexes]


def _prepare(state: DistributedMapState, *batches: list[SourceItem]) -> None:
    """Append prepared batches with the next batch sequence numbers, as ChunkDone does."""
    for items in batches:
        state.prepared.append((state.next_batch_seq, items))
        state.next_batch_seq += 1


def _in_flight(state: DistributedMapState, *indexes: int) -> None:
    attempt = BatchAttempt(_batch(*indexes), ready_at=START)
    state.in_flight[attempt.attempt_id] = attempt
    state.groups["g-" + attempt.attempt_id] = OpenGroup(
        "g-" + attempt.attempt_id, [attempt], _GroupCollector(1, lambda _: None)
    )


def _retry(*indexes: int, ready_at: datetime.datetime = NOW) -> BatchAttempt:
    return BatchAttempt(
        _batch(*indexes),
        ready_at=ready_at,
        attempt=2,
        failed_attempts=1,
        earlier_errors=tuple(ERR for _ in indexes),
    )


def _stopping(status: RunStatus, **opts: Any) -> DistributedMapState:
    state = _running(**opts)
    state.status = status
    state.cause = (
        TerminalCause.failed(DistributedMapErrorType.SOURCE_FAILED)
        if status is RunStatus.FAILED
        else TerminalCause()
    )
    return state


def test_a_breached_threshold_stops_before_any_dispatch() -> None:
    state = _running(items=["a", "b"])
    _prepare(state, _batch(1))
    state.failed = 1

    assert schedule(state, NOW) == [
        BeginStop(
            RunStatus.FAILED,
            DistributedMapErrorType.FAILURE_TOLERANCE_EXCEEDED,
            BREACH + "Failed items: 1. ToleratedFailureCount: 0.",
        )
    ]


def test_a_failed_run_waits_for_in_flight_batches_then_closes() -> None:
    state = _stopping(RunStatus.FAILED, items=["a"])
    state.drain_initialized = True
    state.drain_timer_id = "t"
    _in_flight(state, 0)
    assert schedule(state, NOW) == []

    state.in_flight.clear()
    state.groups.clear()
    state.drain_window_closed = True
    assert schedule(state, NOW) == [Close(OperationStatus.FAILED)]


def test_a_failed_run_without_a_reason_still_closes_failed() -> None:
    # The engine gives a FAILED close with no reason the INTERNAL_ERROR error.
    state = _stopping(RunStatus.FAILED, items=["a"])
    state.cause = None
    state.drain_initialized = True
    state.drain_window_closed = True

    assert schedule(state, NOW) == [Close(OperationStatus.FAILED)]

    driver = _stopping_driver(RunStatus.FAILED, items=["a"])
    driver.state.cause = None
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.FAILED
    assert outcome.details.error == ErrorObject(
        message=INTERNAL_ERROR_MESSAGE,
        type="InternalError",
        data=None,
        stack_trace=None,
    )


def _stopping_driver(status: RunStatus, **opts: Any) -> EngineDriver:
    """An engine driver whose run is past preflight and stopping with ``status``."""
    driver = EngineDriver(options(**opts))
    driver.state.run_timeout_seconds = 1_296_000
    driver.state.preflight = PreflightState.DONE
    driver.state.status = status
    return driver


def _closes_only_when_drained(status: RunStatus) -> None:
    state = _stopping(status, items=["a"])
    _in_flight(state, 0)
    close = Close(OperationStatus(status.value))
    # Before the first drain step, and while work is in flight, no close.
    assert close not in schedule(state, NOW)
    state.drain_initialized = True
    state.drain_timer_id = "t"
    assert close not in schedule(state, NOW)
    state.drain_window_closed = True
    state.in_flight_work_stopped = True
    assert close not in schedule(state, NOW)

    state.in_flight.clear()
    state.groups.clear()
    assert schedule(state, NOW) == [close]


def test_a_failed_run_closes_failed_only_when_drained() -> None:
    _closes_only_when_drained(RunStatus.FAILED)


def test_a_timed_out_run_closes_timed_out_only_when_drained() -> None:
    _closes_only_when_drained(RunStatus.TIMED_OUT)


def test_a_running_run_with_all_work_done_closes_succeeded() -> None:
    state = _running(items=["a"])
    state.source_exhausted = True

    assert schedule(state, NOW) == [Close(OperationStatus.SUCCEEDED)]


@pytest.mark.parametrize("blocker", ["prepared", "in_flight", "retry", "reading"])
def test_a_running_run_with_work_left_does_not_close(blocker: str) -> None:
    state = _running(items=["a"], max_concurrency=0)
    state.source_exhausted = True
    if blocker == "prepared":
        _prepare(state, _batch(0))
    elif blocker == "in_flight":
        _in_flight(state, 0)
    elif blocker == "retry":
        state.retries.append(_retry(0, ready_at=NOW + datetime.timedelta(seconds=5)))
    else:
        state.source_exhausted = False
        state.chunk = OpenChunk("c")

    assert Close(OperationStatus.SUCCEEDED) not in schedule(state, NOW)


def _stopped_without_change(status: RunStatus) -> DistributedMapState:
    state = _stopping(status, items=["a"])
    state.source_exhausted = True
    state.items_read = 1
    state.succeeded = 1
    return state


def test_stopped_run_whose_stop_changed_nothing_closes_succeeded() -> None:
    state = _stopped_without_change(RunStatus.STOPPED)
    assert schedule(state, NOW) == [Close(OperationStatus.SUCCEEDED)]

    state.drain_window_closed = True
    assert Close(OperationStatus.SUCCEEDED) not in schedule(state, NOW)


@pytest.mark.parametrize("status", [RunStatus.FAILED, RunStatus.TIMED_OUT])
def test_failed_and_timed_out_runs_never_close_succeeded(status: RunStatus) -> None:
    state = _stopped_without_change(status)

    assert schedule(state, NOW) == [FailPendingRetries()]
    state.drain_initialized = True
    assert schedule(state, NOW) == [CloseDrainWindow()]
    state.drain_window_closed = True
    assert schedule(state, NOW) == [Close(OperationStatus(status.value))]


def test_first_drain_step_with_work_in_flight_arms_the_drain_timer() -> None:
    state = _stopping(RunStatus.TIMED_OUT, items=["a"])
    _in_flight(state, 0)

    assert schedule(state, NOW) == [FailPendingRetries(), ArmDrainTimer(900)]


def test_first_drain_step_with_nothing_in_flight_arms_no_timer() -> None:
    state = _stopping(RunStatus.TIMED_OUT, items=["a"])

    assert schedule(state, NOW) == [FailPendingRetries()]


def test_later_drain_steps_return_neither() -> None:
    state = _stopping(RunStatus.TIMED_OUT, items=["a"])
    _in_flight(state, 0)
    state.drain_initialized = True
    state.drain_timer_id = "t"

    actions = schedule(state, NOW)
    assert FailPendingRetries() not in actions
    assert not any(isinstance(a, ArmDrainTimer) for a in actions)


@pytest.mark.parametrize(
    "status", [RunStatus.FAILED, RunStatus.TIMED_OUT, RunStatus.STOPPED]
)
def test_pending_retries_with_nothing_in_flight_fail_before_the_close(
    status: RunStatus,
) -> None:
    state = _stopping(status, items=["a"])
    state.parent_ended = status is RunStatus.STOPPED
    state.retries.append(_retry(0))

    actions = schedule(state, NOW)
    assert FailPendingRetries() in actions
    assert not any(isinstance(a, Close) for a in actions)
    # The engine fails the retries and sets drain_initialized.
    state.retries.clear()
    state.failed = 1
    state.stop_failed_item = True
    state.drain_initialized = True
    assert schedule(state, NOW) == [CloseDrainWindow()]
    state.drain_window_closed = True
    assert schedule(state, NOW) == [Close(OperationStatus(status.value))]


def test_a_stopping_run_starts_no_chunk_and_no_group() -> None:
    state = _stopping(RunStatus.TIMED_OUT, items=["a"])
    _prepare(state, _batch(0))

    actions = schedule(state, NOW)
    assert not any(isinstance(a, (StartChunk, StartGroup)) for a in actions)


def test_an_omitted_timeout_arms_the_maximum_run_duration() -> None:
    assert schedule(_state(items=["a"]), NOW)[0] == ArmRunTimeout(1_296_000)
    assert schedule(_state(items=["a"], timeout=2_000_000), NOW)[0] == (
        ArmRunTimeout(1_296_000)
    )


def test_a_nan_percentage_raises_once_a_completion_is_counted() -> None:
    state = _running(
        source=reader_source(),
        completion=DistributedMapCompletionConfig(
            tolerated_failure_percentage=float("nan"), minimum_sample_size=1
        ),
    )
    assert schedule(state, NOW) == [StartChunk()]
    state.failed = 1

    with pytest.raises(decimal.InvalidOperation):
        schedule(state, NOW)


def test_a_new_run_arms_its_timeout_and_starts_preflight_once() -> None:
    state = _state(items=["a"], timeout=60)

    assert schedule(state, NOW) == [ArmRunTimeout(60), StartPreflight()]
    state.run_timeout_seconds = 1_296_000
    state.preflight = PreflightState.OPEN
    assert schedule(state, NOW) == []


def test_before_preflight_is_done_nothing_reads_or_dispatches() -> None:
    state = _state(items=["a"])
    state.run_timeout_seconds = 1_296_000
    state.preflight = PreflightState.OPEN
    _prepare(state, _batch(0))

    assert schedule(state, NOW) == []


def test_start_chunk_only_when_no_chunk_is_open_and_the_reader_is_ready() -> None:
    state = _running(items=["a"])
    assert schedule(state, NOW) == [StartChunk()]

    state.chunk = OpenChunk("c")
    assert StartChunk() not in schedule(state, NOW)

    state.chunk = None
    state.reader_retry = ReaderRetry(ready_at=NOW + datetime.timedelta(seconds=3))
    assert StartChunk() not in schedule(state, NOW)

    state.reader_retry = None
    state.source_exhausted = True
    assert StartChunk() not in schedule(state, NOW)


def test_ready_retries_are_grouped_before_fresh_batches() -> None:
    state = _running(items=["a"], max_concurrency=3)
    state.source_exhausted = True
    _prepare(state, _batch(1), _batch(2))
    retry = _retry(0)
    state.retries.append(retry)

    (group,) = schedule(state, NOW)
    assert isinstance(group, StartGroup)
    assert group.attempts[0] is retry
    assert [a.items for a in group.attempts[1:]] == [_batch(1), _batch(2)]


def _run_with_retries(pending: int, ready: int) -> DistributedMapState:
    """A run with 10 free slots, ``pending`` retries of which ``ready`` are ready, and two fresh batches."""
    state = _running(items=["a"], max_concurrency=10)
    later = NOW + datetime.timedelta(seconds=60)
    state.retries = [
        _retry(i, ready_at=NOW if i < ready else later) for i in range(pending)
    ]
    _prepare(state, _batch(9_000), _batch(9_001))
    return state


def _started_batches(actions: list[Any]) -> list[int]:
    return [
        attempt.items[0].index
        for action in actions
        if isinstance(action, StartGroup)
        for attempt in action.attempts
    ]


def test_pending_retries_do_not_hold_fresh_batches() -> None:
    assert _started_batches(schedule(_run_with_retries(5, 1), NOW)) == [0, 9_000, 9_001]
    assert _started_batches(schedule(_run_with_retries(5, 0), NOW)) == [9_000, 9_001]


def test_groups_fill_exactly_the_free_slots() -> None:
    state = _running(items=["a"], max_concurrency=13)
    state.source_exhausted = True
    _prepare(state, *(_batch(i) for i in range(20)))
    _in_flight(state, 99)

    groups = schedule(state, NOW)
    assert [len(g.attempts) for g in groups if isinstance(g, StartGroup)] == [12]


def test_fresh_batches_keep_the_batch_sequence_numbers_chunk_done_gave_them() -> None:
    state = _running(items=["a"], max_concurrency=3)
    state.source_exhausted = True
    state.prepared.extend([(7, _batch(1)), (8, _batch(2))])

    (group,) = schedule(state, NOW)
    assert isinstance(group, StartGroup)
    assert [a.batch_seq for a in group.attempts] == [7, 8]


def test_one_retry_timer_at_the_earliest_future_ready_time() -> None:
    state = _running(items=["a"], max_concurrency=0)
    state.source_exhausted = True
    early = NOW + datetime.timedelta(seconds=4)
    state.retries.extend(
        [
            _retry(0, ready_at=NOW + datetime.timedelta(seconds=9)),
            _retry(1, ready_at=early),
        ]
    )

    assert schedule(state, NOW) == [ArmRetryTimer(early)]
    state.retry_timer_ready_ats["t"] = (early, 4.0)
    assert schedule(state, NOW) == []


def test_schedule_does_not_change_the_state() -> None:
    state = _running(items=["a"], max_concurrency=2)
    _prepare(state, _batch(0), _batch(1))
    state.retries.append(_retry(2))
    _in_flight(state, 3)
    state.chunk = OpenChunk("c")
    before = copy.deepcopy(
        {k: v for k, v in vars(state).items() if k not in ("groups", "chunk")}
    )
    groups_and_chunk_before = _groups_and_chunk(state)

    schedule(state, NOW)

    after = {k: v for k, v in vars(state).items() if k not in ("groups", "chunk")}
    assert after == before
    assert _groups_and_chunk(state) == groups_and_chunk_before


def _groups_and_chunk(state: DistributedMapState) -> tuple[Any, Any]:
    """A comparable copy of ``groups`` and ``chunk``."""
    groups = {
        group_id: (group.activity_id, list(group.attempts), id(group.collector))
        for group_id, group in state.groups.items()
    }
    chunk = state.chunk
    if chunk is None:
        return groups, None
    return groups, (
        chunk.activity_id,
        id(chunk.future),
        id(chunk.stop_flag),
        chunk.stop_flag.is_set(),
    )


def test_a_stopped_run_that_changed_nothing_fails_on_a_breach() -> None:
    state = _stopped_without_change(RunStatus.STOPPED)
    state.succeeded = 0
    state.failed = 1

    assert schedule(state, NOW) == [
        BeginStop(
            RunStatus.FAILED,
            DistributedMapErrorType.FAILURE_TOLERANCE_EXCEEDED,
            BREACH + "Failed items: 1. ToleratedFailureCount: 0.",
        )
    ]


@pytest.mark.parametrize("case", ["stop_failed_an_item", "timed_out", "failed"])
def test_a_breach_returns_no_threshold_stop_for_other_stopping_runs(case: str) -> None:
    status = {
        "stop_failed_an_item": RunStatus.STOPPED,
        "timed_out": RunStatus.TIMED_OUT,
        "failed": RunStatus.FAILED,
    }[case]
    state = _stopped_without_change(status)
    state.succeeded = 0
    state.failed = 1
    state.stop_failed_item = case == "stop_failed_an_item"

    assert not any(isinstance(a, BeginStop) for a in schedule(state, NOW))


def test_an_open_reader_chunk_is_stopped_on_the_first_drain_step_only() -> None:
    state = _stopping(RunStatus.FAILED, items=["a"])
    state.chunk = OpenChunk("c")

    assert StopChunk() in schedule(state, NOW)
    state.drain_initialized = True
    state.drain_timer_id = "t"
    assert StopChunk() not in schedule(state, NOW)


def test_stop_in_flight_work_once_then_close_when_nothing_is_in_flight() -> None:
    state = _stopping(RunStatus.TIMED_OUT, items=["a"])
    _in_flight(state, 0)
    state.drain_initialized = True
    state.drain_timer_id = "t"
    state.drain_window_closed = True

    assert schedule(state, NOW) == [StopInFlightWork()]
    state.in_flight_work_stopped = True
    assert schedule(state, NOW) == []
    state.in_flight.clear()
    state.groups.clear()
    assert schedule(state, NOW) == [Close(OperationStatus.TIMED_OUT)]


def test_a_child_stop_does_not_close_the_run_before_the_childs_terminal_event() -> None:
    # A durable batch whose child started is in flight with no open group.
    state = _stopping(RunStatus.STOPPED, items=["a"])
    attempt = BatchAttempt(_batch(0), ready_at=START)
    state.in_flight[attempt.attempt_id] = attempt
    state.drain_initialized = True
    state.drain_timer_id = "t"
    state.drain_window_closed = True

    assert schedule(state, NOW) == [StopInFlightWork()]
    state.in_flight_work_stopped = True
    assert schedule(state, NOW) == [StopDurableChildren(), ArmChildCompletionTimer(60)]
    state.children_stopped = True
    assert schedule(state, NOW) == []
    # An open durable group can still start a child, so no stop yet.
    state.children_stopped = False
    state.groups["g"] = OpenGroup(
        "g", [attempt], _GroupCollector(1, lambda _: None, durable=True)
    )
    assert schedule(state, NOW) == []
    state.groups.clear()
    state.in_flight.clear()
    assert schedule(state, NOW) == [Close(OperationStatus.STOPPED)]


def test_a_stopped_run_past_the_inline_limit_fails_instead_of_succeeding() -> None:
    state = _stopped_without_change(RunStatus.STOPPED)
    state.inline_limit_exceeded = True

    (stop,) = schedule(state, NOW)
    assert stop == BeginStop(
        RunStatus.FAILED,
        DistributedMapErrorType.INLINE_RESULT_LIMIT_EXCEEDED,
        "The distributed map run's inline results are larger than 1048576 bytes.",
    )
    state.status = RunStatus.FAILED
    assert schedule(state, NOW) == [FailPendingRetries()]
    state.drain_initialized = True
    assert schedule(state, NOW) == [CloseDrainWindow()]
    state.drain_window_closed = True
    assert schedule(state, NOW) == [Close(OperationStatus.FAILED)]

    driver = _stopping_driver(RunStatus.STOPPED, items=["a"], inline_results=True)
    driver.state.cause = TerminalCause()
    driver.state.source_exhausted = True
    driver.state.items_read = 1
    driver.state.succeeded = 1
    driver.state.inline_limit_exceeded = True
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.FAILED
    assert outcome.details.results is None
    assert outcome.details.error == ErrorObject(
        message=stop.message,
        type="InlineResultSizeExceeded",
        data=None,
        stack_trace=None,
    )


def test_tolerance_uses_the_completion_config() -> None:
    state = _running(
        items=[str(i) for i in range(10)],
        completion=DistributedMapCompletionConfig(tolerated_failure_count=2),
    )
    state.failed = 2
    assert not any(isinstance(a, BeginStop) for a in schedule(state, NOW))
    state.failed = 3
    assert isinstance(schedule(state, NOW)[0], BeginStop)


def test_a_retry_created_during_the_drain_fails_on_the_next_drain_step() -> None:
    # Pending retries fail on every drain step.
    state = _stopping(RunStatus.TIMED_OUT, items=["a"])
    state.drain_initialized = True
    state.drain_timer_id = "t"
    _in_flight(state, 1)
    state.retries.append(_retry(0))

    assert FailPendingRetries() in schedule(state, NOW)


def test_an_inline_percentage_uses_the_known_total_before_reading_ends() -> None:
    # 1 failure of 10 known INLINE items breaches 5%, although no sample of
    # 100 items has completed and reading has not ended.
    state = _running(
        items=[str(i) for i in range(10)],
        completion=DistributedMapCompletionConfig(tolerated_failure_percentage=5),
    )
    state.failed = 1

    assert schedule(state, NOW)[0] == BeginStop(
        RunStatus.FAILED,
        DistributedMapErrorType.FAILURE_TOLERANCE_EXCEEDED,
        BREACH + "Failed items: 1 of 10. ToleratedFailurePercentage: 5.",
    )


def test_a_drain_step_with_nothing_in_flight_closes_the_window() -> None:
    state = _stopping(RunStatus.TIMED_OUT, items=["a"])
    assert CloseDrainWindow() not in schedule(state, NOW)
    state.drain_initialized = True

    assert schedule(state, NOW) == [CloseDrainWindow()]
    state.drain_window_closed = True
    assert schedule(state, NOW) == [Close(OperationStatus.TIMED_OUT)]
    state.drain_window_closed = False
    _in_flight(state, 0)
    assert CloseDrainWindow() not in schedule(state, NOW)
