"""Tests of the clock rule.

Backoffs use the skippable clock. The run timeout and the drain window
are real timers. A batch's retry budget and the reader's 21,600-second
budget are measured on their own timelines.
"""

from __future__ import annotations

import datetime
import json
import time
from typing import Any

import pytest
from aws_durable_execution_sdk_python.config import (
    DistributedMapConfig,
    DistributedMapProcessor,
    Duration,
)
from aws_durable_execution_sdk_python.context import DurableContext
from aws_durable_execution_sdk_python import (
    process_distributed_map_items,
)
from aws_durable_execution_sdk_python.execution import durable_execution
from aws_durable_execution_sdk_python.lambda_service import (
    ErrorObject,
    OperationStatus,
)

from aws_durable_execution_sdk_python_testing.dmap import engine as engine_module
from aws_durable_execution_sdk_python_testing.dmap.events import (
    ChunkDone,
    GroupDone,
    RetryDue,
    TimedOut,
)
from aws_durable_execution_sdk_python_testing.dmap.invoker import (
    DistributedMapCallFunctionError,
    DistributedMapCallInfrastructureError,
    DistributedMapCallResult,
    DistributedMapCallSucceeded,
    InvokeFailureCause,
)
from aws_durable_execution_sdk_python_testing.dmap.policy import (
    DEFAULT_MAX_RETRY_DURATION_SECONDS,
)
from aws_durable_execution_sdk_python_testing.dmap.actions import (
    DRAIN_WINDOW_SECONDS,
    Action,
    ArmRetryTimer,
    StartChunk,
    StartGroup,
)
from aws_durable_execution_sdk_python_testing.dmap.registry import InboxEntry
from aws_durable_execution_sdk_python_testing.dmap.state import RunStatus
from aws_durable_execution_sdk_python_testing.runner import DurableFunctionTestRunner
from tests.dmap.engine_driver import (
    BOOM,
    MAX_STEPS,
    EngineDriver,
    FakeFunction,
    HeldExecutor,
    options,
    reader_source,
)


def _fail_each_once() -> Any:
    seen: set[str] = set()

    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        item = request["records"][0]["itemId"]
        if item in seen:
            return DistributedMapCallSucceeded(None)
        seen.add(item)
        return DistributedMapCallFunctionError(BOOM)

    return respond


def _fail_times(n: int) -> Any:
    calls = {"n": 0}

    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        calls["n"] += 1
        if calls["n"] <= n:
            return DistributedMapCallFunctionError(BOOM)
        return DistributedMapCallSucceeded(None)

    return respond


def test_skip_mode_retry_starts_on_the_next_turn_after_the_backoff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _backoff(monkeypatch, 2)
    holder: dict[str, EngineDriver] = {}
    # Each call's pass number and clock time.
    calls: list[tuple[int, datetime.datetime]] = []
    fail_once = _fail_times(1)

    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        driver = holder["driver"]
        calls.append((len(driver.handled), driver.clock.now()))
        return fail_once(request)

    driver = EngineDriver(options(["a"]), processor=FakeFunction(respond))
    holder["driver"] = driver
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.SUCCEEDED
    [(_, failed_at), (retry_pass, retried_at)] = calls
    failure_pass = next(
        i for i, e in enumerate(driver.handled, 1) if isinstance(e, GroupDone)
    )
    # The retry starts in the RetryDue pass, after the pass that applied the failure.
    assert retry_pass > failure_pass
    assert isinstance(driver.handled[retry_pass - 1], RetryDue)
    assert retried_at == failed_at + datetime.timedelta(seconds=2)
    # No real time passed. The virtual clock moved by the backoff.
    assert driver.now_seconds == 0


def test_skip_mode_default_timeout_still_succeeds() -> None:
    def flaky(event: dict, context: Any) -> dict:
        flaky.calls += 1  # type: ignore[attr-defined]
        if flaky.calls == 1:  # type: ignore[attr-defined]
            msg = "first attempt fails"
            raise ValueError(msg)
        return process_distributed_map_items(event, lambda item, item_ctx: item)

    flaky.calls = 0  # type: ignore[attr-defined]

    @durable_execution
    def parent(event: Any, context: DurableContext) -> dict:
        summary = context.distributed_map(
            [1],
            DistributedMapProcessor.report_item_outcomes("flaky"),
            max_concurrency=1,
            name="map",
        )
        return {"status": summary.status.value}

    with DurableFunctionTestRunner(handler=parent) as runner:
        runner.register_function("flaky", flaky)
        result = runner.run(input="{}", execution_timeout=60)

    assert json.loads(result.result or "") == {"status": "SUCCEEDED"}


def test_another_executions_wait_does_not_end_a_drain_early() -> None:
    pool = HeldExecutor()
    driver = EngineDriver(options(["a"], timeout=10), processor_pool=pool)
    driver.start()
    driver.run_until_idle(max_steps=5)  # through the run timeout
    assert driver.state.drain_timer_id is not None
    # Another execution's wait moves the shared virtual clock by one day.
    driver.clock.virtual_offset += 86_400
    assert not driver.state.drain_window_closed
    pool.run(0)
    outcome = driver.run_until_closed()

    # The batch finished inside the real drain window, so its outcome counts.
    assert outcome.status is OperationStatus.TIMED_OUT
    assert outcome.details.success_count == 1
    assert driver.now_seconds < 10 + DRAIN_WINDOW_SECONDS


def test_another_executions_wait_does_not_consume_a_batch_retry_budget() -> None:
    holder: dict[str, EngineDriver] = {}

    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        # Every attempt sees a day of another execution's skipped time.
        holder["driver"].clock.virtual_offset += 86_400
        return DistributedMapCallFunctionError(BOOM)

    driver = EngineDriver(
        options(["a"], max_retry_attempts=3, max_retry_duration=60),
        processor=FakeFunction(respond),
    )
    holder["driver"] = driver
    outcome = driver.run_until_closed()

    # The budget is the batch's own. 2 + 4 + 8 seconds of backoff fit in 60.
    assert len(driver.processor.requests) == 4
    assert outcome.details.failure_count == 1


def test_skip_mode_backoffs_inside_the_timeout_end_the_run_succeeded() -> None:
    # The two skipped backoffs sum to at most 6 seconds on the run timeline,
    # which stays inside the 10-second run timeout.
    driver = EngineDriver(
        options(["a"], timeout=10), processor=FakeFunction(_fail_times(2))
    )
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.SUCCEEDED
    assert driver.clock.virtual_offset > 0
    assert 0 < driver.state.run_skipped <= 6
    assert driver.now_seconds < 10


def _backoff(monkeypatch: pytest.MonkeyPatch, seconds: float) -> None:
    monkeypatch.setattr(engine_module, "backoff_delay_seconds", lambda _a, _r: seconds)


def _run_timeout_timer(driver: EngineDriver) -> Any:
    return driver.state.timers[driver.state.run_timeout_timer_id or ""]


def test_a_timeout_above_the_ceiling_arms_one_timer_for_1_296_000_seconds() -> None:
    driver = EngineDriver(options(["a"], timeout=1_296_001))
    driver.start()
    driver.step()

    assert [t.due for t in driver.timers if not t.cancelled] == [1_296_000]
    assert driver.state.run_timeout_seconds == 1_296_000
    assert driver.state.options.timeout_seconds == 1_296_001


def test_overlapping_backoffs_raise_the_run_timeline_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Two batches of one group back off 30 seconds over the same
    # stretch of the run timeline.
    _backoff(monkeypatch, 30)
    driver = EngineDriver(
        options(["a", "b"], max_concurrency=2),
        processor=FakeFunction(_fail_each_once()),
    )
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.SUCCEEDED
    assert driver.processor.item_ids == [["item-0"], ["item-1"]] * 2
    assert any(isinstance(e, RetryDue) for e in driver.handled)
    assert driver.state.run_skipped == 30


def test_another_executions_wait_leaves_the_run_timeline_unchanged() -> None:
    holder: dict[str, EngineDriver] = {}

    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        holder["driver"].clock.virtual_offset += 86_400
        return DistributedMapCallSucceeded(None)

    driver = EngineDriver(options(["a"], timeout=60), processor=FakeFunction(respond))
    holder["driver"] = driver
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.SUCCEEDED
    assert driver.state.run_skipped == 0


def test_each_growth_of_the_run_timeline_re_arms_the_run_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _backoff(monkeypatch, 30)
    driver = EngineDriver(
        options(["a"], timeout=100), processor=FakeFunction(_fail_times(1))
    )
    driver.start()
    driver.step()
    first = _run_timeout_timer(driver)
    assert first.due == 100
    for _ in range(MAX_STEPS):
        if driver.handled and isinstance(driver.handled[-1], RetryDue):
            break
        assert driver.step()
    else:
        pytest.fail(f"RetryDue was not handled within {MAX_STEPS} steps")

    second = _run_timeout_timer(driver)
    assert first.cancelled
    assert second is not first
    assert second.due == 70


def test_real_mode_backoff_waits_real_time() -> None:
    # The first backoff is 2 seconds for any RNG draw.
    calls: list[float] = []

    def flaky(event: dict, context: Any) -> dict:
        calls.append(time.monotonic())
        if len(calls) == 1:
            msg = "first attempt fails"
            raise ValueError(msg)
        return process_distributed_map_items(event, lambda item, item_ctx: item)

    @durable_execution
    def parent(event: Any, context: DurableContext) -> dict:
        summary = context.distributed_map(
            [1],
            DistributedMapProcessor.report_item_outcomes("flaky"),
            max_concurrency=1,
            name="map",
        )
        return {"status": summary.status.value}

    started = time.monotonic()
    with DurableFunctionTestRunner(handler=parent, skip_time=False) as runner:
        runner.register_function("flaky", flaky)
        result = runner.run(input="{}", execution_timeout=30)
    elapsed = time.monotonic() - started

    assert json.loads(result.result or "") == {"status": "SUCCEEDED"}
    assert len(calls) == 2
    # The ready time is truncated to whole seconds, so the real wait is at least 1 second.
    assert calls[1] - calls[0] >= 1
    assert elapsed < 30


def test_skip_mode_unbounded_attempts_fail_once_own_backoffs_pass_six_hours() -> None:
    driver = EngineDriver(
        options(["a"], max_retry_attempts=-1),
        processor=FakeFunction(lambda r: DistributedMapCallFunctionError(BOOM)),
    )
    outcome = driver.run_until_closed()

    assert outcome.details.failure_count == 1
    assert driver.now_seconds == 0
    # The skipped backoffs sum to just under the 21,600-second budget.
    assert DEFAULT_MAX_RETRY_DURATION_SECONDS - 300 <= driver.clock.virtual_offset
    assert driver.clock.virtual_offset < DEFAULT_MAX_RETRY_DURATION_SECONDS


def test_one_batchs_skipped_time_does_not_count_for_another_batch() -> None:
    attempts: dict[str, int] = {}

    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        item = request["records"][0]["itemId"]
        attempts[item] = attempts.get(item, 0) + 1
        if item == "item-0" and attempts[item] <= 5:
            return DistributedMapCallFunctionError(BOOM)
        if item == "item-1" and attempts[item] == 1:
            return DistributedMapCallFunctionError(BOOM)
        return DistributedMapCallSucceeded(None)

    driver = EngineDriver(
        options(["a", "b"], max_concurrency=1, max_retry_attempts=10),
        processor=FakeFunction(respond),
    )
    retries_seen: list[tuple[str, float]] = []
    original = driver.engine._apply_attempt_outcome  # noqa: SLF001

    def spy(attempt: Any, outcome: Any) -> None:
        original(attempt, outcome)
        for retry in driver.state.retries:
            retries_seen.append((retry.items[0].item_id, retry.skipped_seconds))

    driver.engine._apply_attempt_outcome = spy  # type: ignore[method-assign]  # noqa: SLF001
    driver.run_until_closed()

    # item-1's first retry carries only its own first backoff (2 seconds),
    # though item-0's backoffs skipped far more time before it.
    item_1 = [skipped for item, skipped in retries_seen if item == "item-1"]
    assert item_1 and item_1[0] == 2


def _arm_retry_late(
    monkeypatch: pytest.MonkeyPatch, late: float
) -> tuple[EngineDriver, list[float], list[float], list[Any]]:
    """A real-mode run whose one retry timer is armed ``late`` seconds after its failure.

    Returns the driver, the driver time of each processor call, the delay
    of the armed retry timer, and the retries pending at the arm.
    """
    _backoff(monkeypatch, 4)
    holder: dict[str, EngineDriver] = {}
    calls: list[float] = []

    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        driver = holder["driver"]
        calls.append(driver.now_seconds)
        # Each call takes 10 real seconds.
        driver.clock.advance(10)
        if len(calls) == 1:
            return DistributedMapCallFunctionError(BOOM)
        return DistributedMapCallSucceeded(None)

    driver = EngineDriver(options(["a"]), processor=FakeFunction(respond), skip=False)
    holder["driver"] = driver
    armed: list[float] = []
    retries: list[Any] = []
    arming: list[bool] = []
    real_schedule = engine_module.schedule

    def schedule_then_wait(state: Any, now: datetime.datetime) -> list[Action]:
        actions = real_schedule(state, now)
        if any(isinstance(a, ArmRetryTimer) for a in actions):
            retries.extend(state.retries)
            arming.append(True)
            driver.clock.advance(late)
        return actions

    call_later = driver.engine._call_later  # noqa: SLF001

    def record_arm(delay: float, callback: Any) -> Any:
        if arming:
            arming.pop()
            armed.append(delay)
        return call_later(delay, callback)

    monkeypatch.setattr(engine_module, "schedule", schedule_then_wait)
    driver.engine._call_later = record_arm  # noqa: SLF001
    return driver, calls, armed, retries


def test_real_mode_counts_no_second_twice(monkeypatch: pytest.MonkeyPatch) -> None:
    driver, calls, armed, retries = _arm_retry_late(monkeypatch, 1)
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.SUCCEEDED
    (retry,) = retries
    # Own elapsed is the monotonic time since the failure at 10 seconds.
    assert retry.first_failure_monotonic == 10
    assert retry.skipped_seconds == 0
    # The second spent before the arm is not waited again.
    assert armed == [3]
    assert calls == [0, 14]


def test_real_mode_overdue_retry_starts_at_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    driver, calls, armed, retries = _arm_retry_late(monkeypatch, 6)
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.SUCCEEDED
    (retry,) = retries
    assert retry.skipped_seconds == 0
    # The arm at 16 seconds is past the ready time of 14 seconds.
    assert armed == [0]
    assert calls == [0, 16]


# Reader rules.

CUSTOMER_INFRA = DistributedMapCallInfrastructureError(
    ErrorObject(
        message="Rate exceeded",
        type="TooManyRequestsException",
        data=None,
        stack_trace=None,
    ),
    InvokeFailureCause.CUSTOMER,
)
THROTTLED_READER_MESSAGE = (
    "The distributed map run could not invoke the reader function: "
    "TooManyRequestsException: Rate exceeded"
)


def test_another_executions_wait_does_not_consume_the_reader_budget() -> None:
    holder: dict[str, EngineDriver] = {}

    def read(request: dict[str, Any]) -> DistributedMapCallResult:
        # Every attempt sees a day of another execution's skipped time.
        holder["driver"].clock.virtual_offset += 86_400
        return CUSTOMER_INFRA

    driver = EngineDriver(options(source=reader_source()), reader=FakeFunction(read))
    holder["driver"] = driver
    outcome = driver.run_until_closed()

    # Own backoffs reach 21,600 s after at least 78 attempts (2 + 4 + ... + 300).
    assert len(driver.reader.requests) >= 78
    assert outcome.details.error is not None
    assert outcome.details.error.message == THROTTLED_READER_MESSAGE


def test_another_executions_wait_during_a_chunk_does_not_end_it_early() -> None:
    holder: dict[str, EngineDriver] = {}

    def read(request: dict[str, Any]) -> DistributedMapCallResult:
        holder["driver"].clock.virtual_offset += 86_400
        if request.get("state") is None:
            return DistributedMapCallSucceeded('{"items":["1"],"nextState":"a"}')
        return DistributedMapCallSucceeded('{"items":["2"]}')

    driver = EngineDriver(options(source=reader_source()), reader=FakeFunction(read))
    holder["driver"] = driver
    outcome = driver.run_until_closed()

    # The 120-second page window is real time, so one chunk read both pages.
    assert sum(isinstance(e, ChunkDone) for e in driver.handled) == 1
    assert outcome.details.success_count == 2


def test_skip_mode_reader_fails_once_own_backoffs_pass_21_600_seconds() -> None:
    driver = EngineDriver(
        options(source=reader_source()), reader=FakeFunction(lambda r: CUSTOMER_INFRA)
    )
    outcome = driver.run_until_closed()

    assert outcome.details.error is not None
    assert outcome.details.error.type == "SourceReadFailed"
    assert outcome.details.error.message == THROTTLED_READER_MESSAGE
    assert driver.now_seconds == 0
    # The skipped backoffs sum to just under the 21,600-second budget.
    assert 21_600 - 300 <= driver.clock.virtual_offset < 21_600


def test_a_lower_ready_point_keeps_the_run_timeline_and_its_timer() -> None:
    # The run timeline only grows, and a stale
    # TimedOut from a replaced timer changes nothing.
    driver = EngineDriver(options(["a"], timeout=100))
    driver.start()
    driver.step()
    first = _run_timeout_timer(driver)
    first_id = driver.state.run_timeout_timer_id

    driver.engine._raise_run_timeline(30)  # noqa: SLF001
    second = _run_timeout_timer(driver)
    driver.engine._raise_run_timeline(20)  # noqa: SLF001

    assert driver.state.run_skipped == 30
    assert _run_timeout_timer(driver) is second
    assert second.due == 70
    driver.handle(TimedOut(first_id or ""))
    assert first.cancelled
    assert driver.state.status is RunStatus.RUNNING
    assert not driver.state.timed_out


def test_skip_mode_backoff_past_the_timeout_times_the_run_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The 70-second backoff ends past the 60-second timeout.
    _backoff(monkeypatch, 70)
    driver = EngineDriver(
        options(["a"], timeout=60, inline_results=True),
        processor=FakeFunction(_fail_times(1)),
    )
    driver.start()
    driver.step()
    run_timer = _run_timeout_timer(driver)
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.TIMED_OUT
    assert len(driver.processor.requests) == 1
    assert outcome.details.failure_count == 1
    assert outcome.details.results is not None
    assert [r.error for r in outcome.details.results] == [BOOM]
    assert run_timer.cancelled
    assert not any(isinstance(e, TimedOut) for e in driver.handled)


def _hold_retry_timers(driver: EngineDriver) -> list[Any]:
    """Keep every 0-delay timer (the skipped retry timers) from firing."""
    held: list[Any] = []
    call_later = driver.call_later

    def holding(delay: float, callback: Any) -> Any:
        if delay == 0:
            held.append(callback)
            return driver.call_later(86_400 * 365, lambda: None)
        return call_later(delay, callback)

    driver.engine._call_later = holding  # noqa: SLF001
    return held


def _late_retry_case(
    monkeypatch: pytest.MonkeyPatch, timeout: int | None
) -> tuple[EngineDriver, list[float]]:
    # 2 INLINE items, BatchSize 1, MaxConcurrency 1, a 30-second backoff, and
    # a processor that fails the first item's first attempt.
    _backoff(monkeypatch, 30)
    driver = EngineDriver(
        options(
            ["a", "b"],
            batch_size=1,
            max_concurrency=1,
            timeout=timeout,
            inline_results=True,
        ),
        processor=FakeFunction(_fail_times(1)),
    )
    _hold_retry_timers(driver)
    skipped_at_retry: list[float] = []
    start_group = driver.engine._start_group  # noqa: SLF001

    def spy(attempts: list[Any]) -> None:
        if any(a.attempt > 1 for a in attempts):
            skipped_at_retry.append(driver.state.run_skipped)
        start_group(attempts)

    driver.engine._start_group = spy  # type: ignore[method-assign]  # noqa: SLF001
    return driver, skipped_at_retry


def test_a_retry_started_before_its_retry_due_raises_the_run_timeline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    driver, skipped_at_retry = _late_retry_case(monkeypatch, None)
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.SUCCEEDED
    assert not any(isinstance(e, RetryDue) for e in driver.handled)
    (skipped,) = skipped_at_retry
    assert 29 < skipped <= 30


def test_a_late_retry_at_start_group_times_the_run_out(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The late retry case with TimeoutSeconds=20.
    driver, skipped_at_retry = _late_retry_case(monkeypatch, 20)
    driver.start()
    driver.step()
    run_timer = _run_timeout_timer(driver)
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.TIMED_OUT
    assert driver.processor.item_ids == [["item-0"], ["item-1"]]
    assert skipped_at_retry == []
    assert outcome.details.success_count == 1
    assert outcome.details.failure_count == 1
    assert outcome.details.results is not None
    assert [(r.item_id, r.error) for r in outcome.details.results] == [
        ("item-0", BOOM),
        ("item-1", None),
    ]
    assert run_timer.cancelled
    assert not any(isinstance(e, (RetryDue, TimedOut)) for e in driver.handled)


def test_a_reader_retry_past_the_timeout_starts_no_chunk(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _backoff(monkeypatch, 30)
    driver = EngineDriver(
        options(source=reader_source(), timeout=20),
        reader=FakeFunction(lambda r: CUSTOMER_INFRA),
    )
    _hold_retry_timers(driver)
    driver.start()
    driver.run_until_idle(max_steps=3)  # Start, PreflightDone, ChunkDone
    assert driver.state.reader_retry is not None
    # Any later event runs a pass. The shared clock is already past the
    # retry's ready time, so schedule returns StartChunk.
    driver.post(GroupDone("unknown"))
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.TIMED_OUT
    assert len(driver.reader.requests) == 1
    assert not any(isinstance(e, TimedOut) for e in driver.handled)


def test_a_pass_applies_the_timeout_before_an_entry_posted_past_it() -> None:
    # The held batch keeps the run open after the timeout.
    driver = EngineDriver(options(["a"], timeout=60), processor_pool=HeldExecutor())
    driver.start()
    driver.run_until_idle(max_steps=3)  # Start, PreflightDone, ChunkDone
    run_timer = _run_timeout_timer(driver)
    timer_id = driver.state.run_timeout_timer_id or ""
    statuses: list[tuple[Any, RunStatus]] = []
    pass_events = driver.engine._pass_events  # noqa: SLF001

    def spy(entries: Any) -> Any:
        # The pass applies each event's rule before it takes the next event.
        for event in pass_events(entries):
            yield event
            statuses.append((event, driver.state.status))

    driver.engine._pass_events = spy  # type: ignore[method-assign]  # noqa: SLF001
    first, second, third = GroupDone("first"), GroupDone("second"), GroupDone("third")
    driver.engine.handle(
        [InboxEntry(first, 50), InboxEntry(second, 60), InboxEntry(third, 62)]
    )

    # One TimedOut, before the first entry at or past the timeout.
    assert statuses == [
        (first, RunStatus.RUNNING),
        (TimedOut(timer_id), RunStatus.TIMED_OUT),
        (second, RunStatus.TIMED_OUT),
        (third, RunStatus.TIMED_OUT),
    ]
    assert not driver.state.closed
    assert run_timer.cancelled
    # The real timer's own TimedOut changes nothing.
    statuses.clear()
    driver.handle(TimedOut(timer_id))
    assert statuses == [(TimedOut(timer_id), RunStatus.TIMED_OUT)]
    assert driver.state.run_timeout_timer_id is None


def test_real_mode_a_last_result_posted_past_the_timeout_times_the_run_out() -> None:
    pool = HeldExecutor()
    driver = EngineDriver(options(["a"], timeout=60), skip=False, processor_pool=pool)
    driver.start()
    driver.run_until_idle(max_steps=3)  # Start, PreflightDone, ChunkDone
    run_timer = _run_timeout_timer(driver)
    driver.clock.advance(61)
    pool.run(0)
    # The batch's GroupDone is applied before the real timer's TimedOut.
    _, _, entry = driver._queue.get_nowait()  # noqa: SLF001
    assert isinstance(entry.event, GroupDone)
    assert entry.point == 61
    driver.engine.handle([entry])
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.TIMED_OUT
    assert outcome.details.success_count == 1
    assert run_timer.cancelled


def _extend_lists(
    monkeypatch: pytest.MonkeyPatch,
    driver: EngineDriver,
    trigger: Any,
    extra: Any,
) -> list[list[Action]]:
    """Append ``extra(state)`` to each schedule result that ``trigger`` selects."""
    lists: list[list[Action]] = []
    real = engine_module.schedule

    def extended(state: Any, now: datetime.datetime) -> list[Action]:
        actions = list(real(state, now))
        if trigger(state, actions):
            actions.extend(extra(state))
        lists.append(actions)
        return actions

    monkeypatch.setattr(engine_module, "schedule", extended)
    return lists


def _spy_starts(driver: EngineDriver) -> tuple[list[Any], list[Any]]:
    groups: list[Any] = []
    chunks: list[Any] = []
    start_group = driver.engine._start_group  # noqa: SLF001
    carry_out = driver.engine._carry_out  # noqa: SLF001

    def group_spy(attempts: list[Any]) -> None:
        groups.append(list(attempts))
        start_group(attempts)

    def chunk_spy(action: Any) -> bool:
        # A StartChunk that opens a chunk records whether the run had timed out.
        timed_out = driver.state.timed_out
        chunk = driver.state.chunk
        again = carry_out(action)
        if isinstance(action, StartChunk) and driver.state.chunk is not chunk:
            chunks.append(timed_out)
        return again

    driver.engine._start_group = group_spy  # type: ignore[method-assign]  # noqa: SLF001
    driver.engine._carry_out = chunk_spy  # type: ignore[method-assign]  # noqa: SLF001
    return groups, chunks


def test_a_late_retry_raise_carries_out_no_later_action_of_its_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The late retry case with TimeoutSeconds=20, and StartChunk and
    # ArmRetryTimer appended after the late retry's StartGroup.
    driver, _ = _late_retry_case(monkeypatch, 20)
    groups, chunks = _spy_starts(driver)

    def late_group(state: Any, actions: list[Action]) -> bool:
        return any(
            isinstance(a, StartGroup) and any(t.attempt > 1 for t in a.attempts)
            for a in actions
        )

    timers: dict[str, Any] = {}

    def extra(state: Any) -> list[Action]:
        timers.update(state.retry_timer_ready_ats)
        return [StartChunk(), ArmRetryTimer(ready_at=state.retries[0].ready_at)]

    lists = _extend_lists(monkeypatch, driver, late_group, extra)
    outcome = driver.run_until_closed()

    late = next(i for i, actions in enumerate(lists) if late_group(None, actions))
    assert outcome.status is OperationStatus.TIMED_OUT
    assert all(a.attempt == 1 for group in groups for a in group)
    assert chunks == [False]  # only the run's first chunk
    assert timers
    assert driver.state.retry_timer_ready_ats == timers
    # schedule is called again on the same pass, for the drain.
    assert len(lists) > late + 1


def test_a_late_reader_retry_raise_carries_out_no_later_action_of_its_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The reader variant of the late retry case.
    _backoff(monkeypatch, 30)
    driver = EngineDriver(
        options(source=reader_source(), timeout=20),
        reader=FakeFunction(lambda r: CUSTOMER_INFRA),
    )
    _hold_retry_timers(driver)
    driver.start()
    driver.run_until_idle(max_steps=3)  # Start, PreflightDone, ChunkDone
    retry = driver.state.reader_retry
    assert retry is not None
    ready_at = retry.ready_at
    assert ready_at is not None
    timers = dict(driver.state.retry_timer_ready_ats)
    _, chunks = _spy_starts(driver)

    def chunk_first(state: Any, actions: list[Action]) -> bool:
        return bool(actions) and isinstance(actions[0], StartChunk)

    lists = _extend_lists(
        monkeypatch,
        driver,
        chunk_first,
        lambda state: [ArmRetryTimer(ready_at=ready_at), StartChunk()],
    )
    driver.post(GroupDone("unknown"))
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.TIMED_OUT
    assert chunks == []
    assert driver.state.retry_timer_ready_ats.keys() <= timers.keys()
    late = next(i for i, actions in enumerate(lists) if chunk_first(None, actions))
    assert len(lists) > late + 1


def test_a_raise_after_the_timeout_arms_no_run_timeout_timer() -> None:
    driver = EngineDriver(options(["a"], timeout=60), processor_pool=HeldExecutor())
    driver.start()
    driver.run_until_idle(max_steps=3)  # Start, PreflightDone, ChunkDone
    assert driver.engine._raise_run_timeline(70)  # noqa: SLF001
    assert driver.state.timed_out
    assert driver.state.run_timeout_timer_id is None

    assert not driver.engine._raise_run_timeline(80)  # noqa: SLF001
    assert driver.state.run_skipped > 70
    assert driver.state.run_timeout_timer_id is None


def test_skip_mode_child_completion_timer_is_a_real_60_second_timer() -> None:
    from aws_durable_execution_sdk_python_testing.dmap.events import (
        DrainOver,
        ParentEnded,
    )
    from aws_durable_execution_sdk_python_testing.dmap.state import (
        FunctionPreflight,
    )

    driver = EngineDriver(options(["a"]), preflight=FunctionPreflight.DURABLE)
    driver.start()
    for _ in range(MAX_STEPS):
        if driver.state.in_flight:
            break
        assert driver.step()
    else:
        pytest.fail(f"no batch was in flight within {MAX_STEPS} steps")
    driver.handle(ParentEnded())
    arms: list[Any] = []

    def arm(wake: Any) -> float:
        arms.append(wake)
        return 0.0

    driver.clock.arm = arm  # type: ignore[method-assign]
    offset = driver.clock.virtual_offset
    # The DrainOver pass stops the child and arms the child completion timer.
    for _ in range(MAX_STEPS):
        if driver.handled and isinstance(driver.handled[-1], DrainOver):
            break
        assert driver.step()
    else:
        pytest.fail(f"DrainOver was not handled within {MAX_STEPS} steps")

    timer = driver.state.timers[driver.state.child_completion_timer_id or ""]
    assert timer.due == DRAIN_WINDOW_SECONDS + 60  # type: ignore[attr-defined]
    assert arms == []
    assert driver.clock.virtual_offset == offset


def test_skip_mode_a_durable_child_waiting_one_day_adds_no_run_time(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    run_skipped: list[float] = []
    close = engine_module.DistributedMapEngine._close  # noqa: SLF001

    def record_close(self: Any, status: Any) -> None:
        run_skipped.append(self.state.run_skipped)
        close(self, status)

    monkeypatch.setattr(engine_module.DistributedMapEngine, "_close", record_close)

    @durable_execution
    def waiter(event: dict, context: DurableContext) -> dict:
        context.wait(Duration.from_days(1))
        return process_distributed_map_items(context, event, lambda d, item, i: item)

    @durable_execution
    def parent(event: Any, context: DurableContext) -> dict:
        summary = context.distributed_map(
            [1],
            DistributedMapProcessor.report_item_outcomes("waiter"),
            max_concurrency=1,
            name="map",
            config=DistributedMapConfig(timeout=Duration.from_seconds(3600)),
        )
        return {"status": summary.status.value}

    with DurableFunctionTestRunner(handler=parent) as runner:
        runner.register_durable_function("waiter", waiter)
        result = runner.run(input="{}", execution_timeout=60)

    assert json.loads(result.result or "") == {"status": "SUCCEEDED"}
    assert run_skipped == [0.0]
