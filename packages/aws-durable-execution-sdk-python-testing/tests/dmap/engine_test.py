"""Tests for the distributed map run engine, driven event by event."""

from __future__ import annotations

import dataclasses

import datetime
import json
import logging
import threading
import time
from concurrent.futures import Executor, Future, ThreadPoolExecutor
from collections.abc import Iterator
from typing import Any
from unittest.mock import patch

import pytest
from aws_durable_execution_sdk_python.config import DistributedMapItemStatus
from aws_durable_execution_sdk_python.lambda_service import (
    DistributedMapCompletionConfig,
    DistributedMapResultItem,
    ErrorObject,
    OperationStatus,
)

from aws_durable_execution_sdk_python_testing.dmap.activities import (
    ReaderChunk,
    ReaderExecutionEnd,
    ReaderPageFailure,
)
from aws_durable_execution_sdk_python_testing.dmap.engine import (
    DISTRIBUTED_MAP_RUN_ID_LENGTH,
    DistributedMapRun,
    inline_result_size_bytes,
)
from aws_durable_execution_sdk_python_testing.dmap.events import (
    ChunkDone,
    DrainOver,
    GroupDone,
    ParentEnded,
    PreflightDone,
    RetryDue,
    Start,
    TimedOut,
)
from aws_durable_execution_sdk_python_testing.dmap.invoker import (
    DistributedMapCallFunctionError,
    DistributedMapCallInfrastructureError,
    DistributedMapCallRejected,
    DistributedMapCallResult,
    DistributedMapCallServiceError,
    DistributedMapCallSucceeded,
    FunctionCall,
    InvokeFailureCause,
)
from aws_durable_execution_sdk_python_testing.dmap import engine as engine_module
from aws_durable_execution_sdk_python_testing.dmap.registry import InboxEntry
from aws_durable_execution_sdk_python_testing.dmap.actions import (
    DRAIN_WINDOW_SECONDS,
    ArmRetryTimer,
)
from aws_durable_execution_sdk_python_testing.dmap.requests import SourceItem
from aws_durable_execution_sdk_python_testing.dmap.responses import error_size_bytes
from aws_durable_execution_sdk_python_testing.dmap.state import (
    BatchAttempt,
    DistributedMapErrorType,
    DistributedMapRunOutcome,
    FunctionPreflight,
    ReaderRetry,
    RunStatus,
    TerminalCause,
)
from aws_durable_execution_sdk_python_testing.exceptions import (
    InvalidParameterValueException,
)
from aws_durable_execution_sdk_python_testing.threads import DaemonThreadPool
from tests.dmap.engine_driver import (
    BOOM,
    MAX_STEPS,
    NO_FAILURE_LIMIT,
    OUTCOMES,
    PARENT,
    RUN_ARN,
    START,
    EngineDriver,
    FakeFunction,
    FakeFunctions,
    HeldExecutor,
    InlineExecutor,
    error_type,
    options,
    pages,
    reader_source,
)


ENGINE_LOGGER = "aws_durable_execution_sdk_python_testing.dmap.engine"
THROTTLE = ErrorObject(
    message="Rate exceeded",
    type="TooManyRequestsException",
    data=None,
    stack_trace=None,
)
SOURCE_FAILED_REASON = DistributedMapErrorType.SOURCE_FAILED
# The service's values, written out so a changed runner constant fails a test.
INTERNAL_ERROR_MESSAGE = "We encountered an internal error. Please try again."
ITEM_STOPPED_ERROR = ErrorObject(
    message="The distributed map run ended before the item completed.",
    type="ItemStoppedByDistributedMap",
    data=None,
    stack_trace=None,
)
INVALID_PROCESSOR_RESPONSE_ERROR = ErrorObject(
    message="The processor function returned invalid batchItemFailures or batchItemResults.",
    type="ProcessorResponseInvalid",
    data=None,
    stack_trace=None,
)
INLINE_RESULT_LIMIT_MESSAGE = (
    "The distributed map run's inline results are larger than 1048576 bytes."
)
BREACH_MESSAGE = (
    "The distributed map run failed because more items failed than its failure "
    "tolerance allows. "
)
TIMED_OUT_ERROR = ErrorObject(
    message="The distributed map run timed out after 10 seconds.",
    type="DistributedMapRunTimedOut",
    data=None,
    stack_trace=None,
)
PROCESSOR_NOT_FOUND_MESSAGE = (
    "The distributed map run could not invoke the processor function: "
    "ResourceNotFoundException: Function not found: "
    "arn:aws:lambda:us-east-1:123456789012:function:processor"
)


def _fail_ids(ids: set[str], error: dict[str, Any] | None = None) -> Any:
    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        failures = []
        for record in request["records"]:
            if record["itemId"] in ids:
                entry: dict[str, Any] = {"itemIdentifier": record["itemId"]}
                if error is not None:
                    entry["error"] = error
                failures.append(entry)
        return DistributedMapCallSucceeded(json.dumps({"batchItemFailures": failures}))

    return respond


def _echo_outputs(request: dict[str, Any]) -> DistributedMapCallResult:
    results = [
        {"itemIdentifier": r["itemId"], "output": r["body"]} for r in request["records"]
    ]
    return DistributedMapCallSucceeded(json.dumps({"batchItemResults": results}))


def _always_error(request: dict[str, Any]) -> DistributedMapCallResult:
    return DistributedMapCallFunctionError(BOOM)


def _results(*results: DistributedMapCallResult) -> Any:
    remaining = list(results)
    return lambda request: remaining.pop(0)


def _run(opts: Any, **kwargs: Any) -> tuple[DistributedMapRunOutcome, EngineDriver]:
    driver = EngineDriver(opts, **kwargs)
    return driver.run_until_closed(), driver


def _errors_logged(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [
        r
        for r in caplog.records
        if r.name == ENGINE_LOGGER and r.levelno >= logging.ERROR
    ]


# region Success, envelopes, batching


def test_all_items_succeed_in_batch_mode() -> None:
    outcome, driver = _run(options(['"a"', '"b"', '"c"']))

    assert outcome.status is OperationStatus.SUCCEEDED
    details = outcome.details
    assert details.distributed_map_run_arn == RUN_ARN
    assert details.source_exhausted is True
    assert details.error is None
    assert (details.total_count, details.success_count) == (3, 3)
    assert (details.failure_count, details.read_count) == (0, 3)
    assert details.results is None
    assert driver.processor.names == ["processor"] * 3
    assert driver.processor.requests[0] == {
        "distributedMapRunArn": RUN_ARN,
        "records": [{"itemId": "item-0", "body": '"a"'}],
    }
    assert driver.processor.item_ids == [["item-0"], ["item-1"], ["item-2"]]


def test_batch_size_groups_items_in_read_order() -> None:
    _, driver = _run(options(["1", "2", "3", "4", "5"], batch_size=2))

    assert driver.processor.item_ids == [
        ["item-0", "item-1"],
        ["item-2", "item-3"],
        ["item-4"],
    ]


def test_a_run_without_a_batch_size_packs_up_to_100_items_per_batch() -> None:
    _, driver = _run(options([str(i) for i in range(150)], batch_size=None))

    assert [len(ids) for ids in driver.processor.item_ids] == [100, 50]


def test_empty_inline_source_succeeds_without_invoking() -> None:
    outcome, driver = _run(options([], inline_results=True))

    assert outcome.status is OperationStatus.SUCCEEDED
    assert outcome.details.total_count == 0
    assert outcome.details.source_exhausted is True
    assert outcome.details.results == []
    assert driver.processor.requests == []


def test_inline_source_over_200_batches_dispatches_every_batch() -> None:
    # 450 one-item batches take three INLINE chunks of at most 200 batches.
    outcome, driver = _run(options([str(i) for i in range(450)], max_concurrency=50))

    assert outcome.status is OperationStatus.SUCCEEDED
    assert outcome.details.success_count == 450
    assert driver.processor.item_ids[-1] == ["item-449"]
    chunks = [e for e in driver.handled if isinstance(e, ChunkDone)]
    assert len(chunks) == 3


def test_each_inline_chunk_is_applied_by_a_later_lane_task() -> None:
    driver = EngineDriver(options([str(i) for i in range(250)], max_concurrency=1))
    driver.start()
    driver.step()  # Start arms the timeout and starts preflight
    driver.step()  # PreflightDone builds the first chunk and posts its ChunkDone
    # The chunk is built but not applied in the task that built it.
    assert driver.state.items_read == 0
    assert driver.state.chunk is not None
    driver.step()  # ChunkDone applies 200 batches and builds the next chunk
    assert driver.state.items_read == 200
    driver.run_until_idle()
    assert driver.state.closed


def test_item_limit_below_the_source_reports_item_limit_reached() -> None:
    outcome, driver = _run(options(["1", "2", "3"], max_items=2))

    assert outcome.status is OperationStatus.SUCCEEDED
    assert outcome.details.source_exhausted is False
    assert outcome.details.total_count == 2
    assert driver.processor.item_ids == [["item-0"], ["item-1"]]


def test_item_limit_equal_to_the_source_is_all_completed() -> None:
    outcome, _ = _run(options(["1", "2"], max_items=2))

    assert outcome.details.source_exhausted is True


# region INLINE counts


def test_succeeded_inline_run_reports_the_capped_item_count() -> None:
    outcome, _ = _run(options(["1", "2", "3"], max_items=2))

    assert outcome.status is OperationStatus.SUCCEEDED
    assert (outcome.details.total_count, outcome.details.read_count) == (2, 2)


def test_an_inline_run_that_fails_preflight_reads_no_item() -> None:
    outcome, _ = _run(
        options(["1", "2", "3"], max_items=2),
        preflight=FunctionPreflight.NOT_INVOCABLE,
    )

    assert outcome.status is OperationStatus.FAILED
    assert (outcome.details.total_count, outcome.details.read_count) == (2, 0)


@pytest.mark.parametrize(
    ("stop", "status"),
    [("timeout", OperationStatus.TIMED_OUT), ("parent", OperationStatus.STOPPED)],
)
def test_stopped_inline_run_before_its_first_chunk_counts_every_item(
    stop: str, status: OperationStatus
) -> None:
    # 250 one-item batches take two chunks. MaxItemsToRead caps them at 240.
    driver = EngineDriver(options([str(i) for i in range(250)], max_items=240))
    driver.start()
    driver.step()  # Start
    driver.step()  # PreflightDone builds the first chunk and does not apply it
    assert driver.state.items_read == 0
    if stop == "timeout":
        (timer_id,) = driver.state.timers
        driver.handle(TimedOut(timer_id))
    else:
        driver.handle(ParentEnded())
    outcome = driver.run_until_closed()

    assert outcome.status is status
    assert driver.processor.requests == []
    assert (outcome.details.total_count, outcome.details.read_count) == (240, 240)


# endregion INLINE counts


def test_oversized_item_fails_the_run_as_source_failed() -> None:
    # Built directly, because START validation bounds the whole inline source to 1 MiB.
    outcome, driver = _run(options(["1", "x" * 1_048_577]))

    assert outcome.status is OperationStatus.FAILED
    assert outcome.details.error == ErrorObject(
        message="The distributed map run could not read its source: a source item "
        "is larger than 1048576 bytes.",
        type="SourceReadFailed",
        data=None,
        stack_trace=None,
    )
    # The failing chunk contributes no batches. An INLINE run that passed
    # preflight counts every item as read.
    assert driver.processor.requests == []
    assert outcome.details.read_count == 2
    assert outcome.details.total_count == 2
    assert outcome.details.source_exhausted is False


# endregion

# region Processor responses and inline results


def test_item_outcomes_report_outputs_and_failures_in_results() -> None:
    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        (record,) = request["records"]
        if record["itemId"] == "item-1":
            return _fail_ids({"item-1"}, {"errorType": "E", "errorMessage": "m"})(
                request
            )
        return _echo_outputs(request)

    outcome, _ = _run(
        options(
            ["10", "11", "12"],
            response_types=OUTCOMES,
            max_retry_attempts=0,
            completion=NO_FAILURE_LIMIT,
            inline_results=True,
        ),
        processor=FakeFunction(respond),
    )

    assert outcome.status is OperationStatus.SUCCEEDED
    assert (outcome.details.success_count, outcome.details.failure_count) == (2, 1)
    assert outcome.details.results == [
        DistributedMapResultItem("item-0", DistributedMapItemStatus.SUCCEEDED, "10"),
        DistributedMapResultItem(
            "item-1",
            DistributedMapItemStatus.FAILED,
            error=ErrorObject(message="m", type="E", data=None, stack_trace=None),
        ),
        DistributedMapResultItem("item-2", DistributedMapItemStatus.SUCCEEDED, "12"),
    ]


def test_batch_mode_records_no_output() -> None:
    outcome, _ = _run(
        options(["1"], inline_results=True), processor=FakeFunction(_echo_outputs)
    )

    assert outcome.details.results == [
        DistributedMapResultItem("item-0", DistributedMapItemStatus.SUCCEEDED)
    ]


def test_invalid_response_fails_every_item_of_the_batch() -> None:
    outcome, _ = _run(
        options(
            ["1", "2"],
            batch_size=2,
            response_types=OUTCOMES,
            max_retry_attempts=0,
            inline_results=True,
            completion=NO_FAILURE_LIMIT,
        ),
        processor=FakeFunction(lambda r: DistributedMapCallSucceeded("not json")),
    )

    assert outcome.details.failure_count == 2
    assert outcome.details.results is not None
    assert {r.error for r in outcome.details.results} == {
        INVALID_PROCESSOR_RESPONSE_ERROR
    }


def test_results_are_sorted_by_item_position() -> None:
    attempts: dict[str, int] = {}

    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        item_id = request["records"][0]["itemId"]
        attempts[item_id] = attempts.get(item_id, 0) + 1
        if item_id == "item-0" and attempts[item_id] == 1:
            return DistributedMapCallFunctionError(BOOM)
        return DistributedMapCallSucceeded(None)

    outcome, driver = _run(
        options(["a", "b"], max_concurrency=2, inline_results=True),
        processor=FakeFunction(respond),
    )

    assert driver.processor.item_ids == [["item-0"], ["item-1"], ["item-0"]]
    assert outcome.details.results is not None
    assert [r.item_id for r in outcome.details.results] == ["item-0", "item-1"]


# endregion

# region INLINE result limit


def test_inline_result_byte_count_is_the_compact_json_length_plus_one() -> None:
    error = ErrorObject(message="m", type="E", data="d", stack_trace=["s"])
    item = DistributedMapResultItem(
        "item-7", DistributedMapItemStatus.FAILED, output="😀", error=error
    )
    expected = (
        '{"itemId":"item-7","status":"FAILED","output":"😀",'
        '"error":{"errorType":"E","errorMessage":"m","errorData":"d","stackTrace":["s"]}}'
    )

    # The emoji counts 4 bytes. One byte is the separator.
    assert inline_result_size_bytes(item) == len(expected.encode()) + 1


def test_inline_result_leaves_out_an_error_with_no_member() -> None:
    empty = ErrorObject(message=None, type=None, data=None, stack_trace=None)
    item = DistributedMapResultItem(
        "item-0", DistributedMapItemStatus.FAILED, error=empty
    )

    assert (
        inline_result_size_bytes(item)
        == len(b'{"itemId":"item-0","status":"FAILED"}') + 1
    )


def test_running_run_past_the_limit_fails_with_no_results_and_counts_rise() -> None:
    big = "x" * 400_000
    outcome, _ = _run(
        options([big, big, big, big], response_types=OUTCOMES, inline_results=True),
        processor=FakeFunction(_echo_outputs),
    )

    assert outcome.status is OperationStatus.FAILED
    assert outcome.details.error == ErrorObject(
        message=INLINE_RESULT_LIMIT_MESSAGE,
        type="InlineResultSizeExceeded",
        data=None,
        stack_trace=None,
    )
    assert outcome.details.results is None
    # The third success passed the limit and still counts.
    assert outcome.details.success_count == 3
    assert outcome.details.read_count == 4


def test_timed_out_run_past_the_limit_while_stopping_keeps_its_status() -> None:
    big = "x" * 600_000
    pool = HeldExecutor()
    driver = EngineDriver(
        options(
            [big, big],
            max_concurrency=2,
            response_types=OUTCOMES,
            inline_results=True,
            timeout=10,
        ),
        processor=FakeFunction(_echo_outputs),
        processor_pool=pool,
    )
    driver.start()
    driver.run_until_idle(max_steps=3)  # Start, PreflightDone, ChunkDone
    assert len(pool.held) == 2
    # The timeout fires while both batches are in flight.
    driver.run_until_idle(max_steps=2)  # the timer posts TimedOut, which applies
    assert driver.state.status.value == "TIMED_OUT"
    pool.run(0)
    pool.run(1)
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.TIMED_OUT
    assert outcome.details.error == TIMED_OUT_ERROR
    assert outcome.details.results is None
    assert outcome.details.success_count == 2


def test_inline_results_of_exactly_1_mib_succeed_and_one_byte_more_fails() -> None:
    empty = DistributedMapResultItem(
        "item-0", DistributedMapItemStatus.SUCCEEDED, output=""
    )
    # The total is the 13-byte envelope plus the one item.
    fits = "x" * (1_048_576 - 13 - inline_result_size_bytes(empty))
    within, _ = _run(
        options([fits], response_types=OUTCOMES, inline_results=True),
        processor=FakeFunction(_echo_outputs),
    )
    over, _ = _run(
        options([fits + "x"], response_types=OUTCOMES, inline_results=True),
        processor=FakeFunction(_echo_outputs),
    )

    assert within.status is OperationStatus.SUCCEEDED
    assert within.details.results == [
        DistributedMapResultItem("item-0", DistributedMapItemStatus.SUCCEEDED, fits)
    ]
    assert over.status is OperationStatus.FAILED
    assert over.details.results is None


# endregion

# region Retries


def test_failed_item_retries_only_the_failed_subset_after_backoff() -> None:
    calls = {"n": 0}

    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        calls["n"] += 1
        if calls["n"] == 1:
            return _fail_ids({"item-1"})(request)
        return DistributedMapCallSucceeded(None)

    outcome, driver = _run(
        options(["a", "b", "c"], batch_size=3, response_types=OUTCOMES),
        processor=FakeFunction(respond),
    )

    assert driver.processor.item_ids == [["item-0", "item-1", "item-2"], ["item-1"]]
    assert outcome.details.success_count == 3
    assert driver.clock.elapsed >= 2


def test_default_retries_allow_three_attempts_and_keep_the_last_error() -> None:
    errors = iter(
        ErrorObject(message=f"m{n}", type="E", data=None, stack_trace=None)
        for n in range(3)
    )
    outcome, driver = _run(
        options(["a"], completion=NO_FAILURE_LIMIT, inline_results=True),
        processor=FakeFunction(lambda r: DistributedMapCallFunctionError(next(errors))),
    )

    assert len(driver.processor.requests) == 3
    assert outcome.status is OperationStatus.SUCCEEDED
    assert outcome.details.failure_count == 1
    assert outcome.details.results is not None
    assert outcome.details.results[0].error == ErrorObject(
        message="m2", type="E", data=None, stack_trace=None
    )


def test_zero_retry_attempts_fail_after_one_attempt() -> None:
    _, driver = _run(
        options(["a"], max_retry_attempts=0), processor=FakeFunction(_always_error)
    )

    assert len(driver.processor.requests) == 1


def test_unbounded_attempts_stop_at_the_retry_duration() -> None:
    outcome, driver = _run(
        options(["a"], max_retry_attempts=-1, max_retry_duration=60),
        processor=FakeFunction(_always_error),
    )

    assert outcome.details.failure_count == 1
    assert len(driver.processor.requests) > 3
    assert driver.clock.elapsed < 60


def test_rejected_invocation_is_not_retried() -> None:
    outcome, driver = _run(
        options(["a"]),
        processor=FakeFunction(lambda r: DistributedMapCallRejected(BOOM)),
    )

    assert len(driver.processor.requests) == 1
    assert outcome.details.failure_count == 1


def test_infrastructure_error_retries_with_zero_retry_attempts() -> None:
    outcome, driver = _run(
        options(["a"], max_retry_attempts=0),
        processor=FakeFunction(
            _results(
                DistributedMapCallInfrastructureError(
                    THROTTLE, InvokeFailureCause.CUSTOMER
                ),
                DistributedMapCallSucceeded(None),
            )
        ),
    )

    assert len(driver.processor.requests) == 2
    assert outcome.details.success_count == 1
    assert driver.clock.elapsed >= 2


def test_infrastructure_error_does_not_use_an_attempt() -> None:
    outcome, driver = _run(
        options(["a"], max_retry_attempts=2),
        processor=FakeFunction(
            _results(
                DistributedMapCallFunctionError(BOOM),
                DistributedMapCallInfrastructureError(
                    THROTTLE, InvokeFailureCause.CUSTOMER
                ),
                DistributedMapCallFunctionError(BOOM),
                DistributedMapCallSucceeded(None),
            )
        ),
    )

    assert len(driver.processor.requests) == 4
    assert outcome.details.success_count == 1


def test_infrastructure_errors_stop_at_the_retry_duration() -> None:
    outcome, driver = _run(
        options(
            ["a"],
            max_retry_attempts=0,
            max_retry_duration=60,
            completion=NO_FAILURE_LIMIT,
            inline_results=True,
        ),
        processor=FakeFunction(
            lambda r: DistributedMapCallInfrastructureError(
                THROTTLE, InvokeFailureCause.CUSTOMER
            )
        ),
    )

    assert outcome.status is OperationStatus.SUCCEEDED
    assert outcome.details.failure_count == 1
    assert outcome.details.results is not None
    assert outcome.details.results[0].error == THROTTLE
    assert len(driver.processor.requests) > 1
    assert driver.clock.elapsed < 60


def test_a_service_caused_infrastructure_error_fails_each_item_internal() -> None:
    service = ErrorObject(
        message=None, type="ServiceException", data=None, stack_trace=None
    )
    outcome, _ = _run(
        options(
            ["a"],
            max_retry_duration=60,
            completion=NO_FAILURE_LIMIT,
            inline_results=True,
        ),
        processor=FakeFunction(
            lambda r: DistributedMapCallInfrastructureError(
                service, InvokeFailureCause.SERVICE
            )
        ),
    )

    assert outcome.details.results is not None
    assert outcome.details.results[0].error == ErrorObject(
        message=INTERNAL_ERROR_MESSAGE,
        type="InternalError",
        data=None,
        stack_trace=None,
    )


def test_service_error_fails_the_run_and_leaves_the_batch_unprocessed() -> None:
    outcome, driver = _run(
        options(["a", "b", "c"]),
        processor=FakeFunction(
            _results(
                DistributedMapCallSucceeded(None), DistributedMapCallServiceError(BOOM)
            )
        ),
    )

    assert outcome.status is OperationStatus.FAILED
    assert error_type(outcome) == "InternalError"
    assert outcome.details.error is not None
    assert outcome.details.error.message == INTERNAL_ERROR_MESSAGE
    assert len(driver.processor.requests) == 2
    assert outcome.details.success_count == 1
    assert outcome.details.failure_count == 0
    assert outcome.details.read_count == 3


def test_ready_retries_dispatch_before_fresh_batches() -> None:
    seen: list[str] = []
    holder: dict[str, EngineDriver] = {}

    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        item_id = request["records"][0]["itemId"]
        seen.append(item_id)
        if seen == ["item-0"]:
            return DistributedMapCallFunctionError(BOOM)
        # The second batch outlasts the first batch's backoff.
        holder["driver"].clock.advance(10)
        return DistributedMapCallSucceeded(None)

    driver = EngineDriver(
        options(["a", "b", "c"]), processor=FakeFunction(respond), skip=False
    )
    holder["driver"] = driver
    driver.run_until_closed()

    assert seen == ["item-0", "item-1", "item-0", "item-2"]


# endregion

# region Concurrency


def test_max_concurrency_bounds_in_flight_batches() -> None:
    lock = threading.Lock()
    counts = {"in_flight": 0, "peak": 0}
    # Each wave of three calls waits for all three, so the calls overlap.
    barrier = threading.Barrier(3)

    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        with lock:
            counts["in_flight"] += 1
            counts["peak"] = max(counts["peak"], counts["in_flight"])
        barrier.wait(5)
        with lock:
            counts["in_flight"] -= 1
        return DistributedMapCallSucceeded(None)

    with ThreadPoolExecutor(max_workers=8) as pool:
        outcome, _ = _run(
            options([str(i) for i in range(12)], max_concurrency=3),
            processor=FakeFunction(respond),
            processor_pool=pool,
            wait_for_threads=True,
        )

    assert outcome.details.success_count == 12
    assert counts["peak"] == 3


def test_group_callbacks_finishing_together_post_one_group_done() -> None:
    # Ten one-item batches form one group. Each batch task finishes on its own
    # pool thread at the same moment.
    barrier = threading.Barrier(10)

    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        barrier.wait(5)
        return DistributedMapCallSucceeded(None)

    try:
        with ThreadPoolExecutor(max_workers=10) as pool:
            outcome, driver = _run(
                options([str(i) for i in range(10)], max_concurrency=10),
                processor=FakeFunction(respond),
                processor_pool=pool,
                wait_for_threads=True,
            )
    finally:
        barrier.abort()

    done = [e for e in driver.handled if isinstance(e, GroupDone)]
    assert len(done) == 1
    assert len(done[0].outcomes) == 10
    assert outcome.details.success_count == 10


def _zero_concurrency_run() -> tuple[EngineDriver, HeldExecutor]:
    pool = HeldExecutor()
    driver = EngineDriver(
        options(["a", "b"], max_concurrency=0, timeout=60), processor_pool=pool
    )
    driver.start()
    driver.run_until_idle(max_steps=3)  # Start, PreflightDone, ChunkDone
    assert not driver.state.closed
    return driver, pool


def test_max_concurrency_0_starts_no_batch_until_the_run_timeout() -> None:
    driver, pool = _zero_concurrency_run()
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.TIMED_OUT
    assert pool.held == []
    assert driver.processor.requests == []
    assert (outcome.details.success_count, outcome.details.failure_count) == (0, 0)


def test_max_concurrency_0_starts_no_batch_until_the_parent_ends() -> None:
    driver, pool = _zero_concurrency_run()
    driver.post(ParentEnded())
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.STOPPED
    assert outcome.details.error == PARENT_ENDED_ERROR
    assert pool.held == []
    assert driver.processor.requests == []


# endregion

# region Failure tolerance


def test_no_completion_config_fails_on_the_first_item_failure() -> None:
    opts = options(
        ["a", "b", "c"],
        response_types=OUTCOMES,
        max_retry_attempts=0,
        inline_results=True,
    )
    outcome, driver = _run(opts, processor=FakeFunction(_fail_ids({"item-0"})))

    assert outcome.status is OperationStatus.FAILED
    assert error_type(outcome) == "FailureToleranceExceeded"
    assert driver.processor.item_ids == [["item-0"]]
    assert outcome.details.failure_count == 1
    assert outcome.details.read_count == 3
    # The failed close keeps the retained item outcome.
    assert outcome.details.results is not None
    assert [r.item_id for r in outcome.details.results] == ["item-0"]


def test_one_item_that_fails_with_tolerance_zero_never_closes_succeeded() -> None:
    outcome, _ = _run(
        options(["a"], max_retry_attempts=0), processor=FakeFunction(_always_error)
    )

    assert outcome.status is OperationStatus.FAILED
    assert error_type(outcome) == "FailureToleranceExceeded"


def test_count_tolerance_breach_fails_and_stops_dispatching() -> None:
    outcome, driver = _run(
        options(
            ["a", "b", "c"],
            response_types=OUTCOMES,
            max_retry_attempts=0,
            completion=DistributedMapCompletionConfig(tolerated_failure_count=0),
        ),
        processor=FakeFunction(_fail_ids({"item-0"})),
    )

    assert outcome.status is OperationStatus.FAILED
    assert outcome.details.error == ErrorObject(
        message=BREACH_MESSAGE + "Failed items: 1. ToleratedFailureCount: 0.",
        type="FailureToleranceExceeded",
        data=None,
        stack_trace=None,
    )
    assert driver.processor.item_ids == [["item-0"]]
    assert outcome.details.total_count == 3


def test_percentage_tolerance_at_the_threshold_still_succeeds() -> None:
    outcome, _ = _run(
        options(
            [str(i) for i in range(10)],
            response_types=OUTCOMES,
            max_retry_attempts=0,
            completion=DistributedMapCompletionConfig(tolerated_failure_percentage=20),
        ),
        processor=FakeFunction(_fail_ids({"item-0", "item-1"})),
    )

    assert outcome.status is OperationStatus.SUCCEEDED


def test_inline_percentage_divides_by_the_known_total_from_the_first_completion() -> (
    None
):
    # Two failures of a known total of 10 breach 10% at the second failure,
    # although the default minimum sample size of 100 is far away.
    outcome, driver = _run(
        options(
            [str(i) for i in range(10)],
            response_types=OUTCOMES,
            max_retry_attempts=0,
            completion=DistributedMapCompletionConfig(tolerated_failure_percentage=10),
        ),
        processor=FakeFunction(_fail_ids({"item-0", "item-1"})),
    )

    assert error_type(outcome) == "FailureToleranceExceeded"
    assert driver.processor.item_ids == [["item-0"], ["item-1"]]


def test_inline_percentage_ignores_the_minimum_sample_size() -> None:
    outcome, driver = _run(
        options(
            [str(i) for i in range(10)],
            response_types=OUTCOMES,
            max_retry_attempts=0,
            completion=DistributedMapCompletionConfig(
                tolerated_failure_percentage=5, minimum_sample_size=50
            ),
        ),
        processor=FakeFunction(_fail_ids({"item-0"})),
    )

    assert error_type(outcome) == "FailureToleranceExceeded"
    assert driver.processor.item_ids == [["item-0"]]


def test_invalid_completion_config_raises_before_reading() -> None:
    with pytest.raises(InvalidParameterValueException):
        EngineDriver(options(["a"], completion=DistributedMapCompletionConfig()))


# endregion

# region Run timeout and drain


def test_each_run_arms_one_real_timer_for_its_timeout() -> None:
    driver = EngineDriver(options(["a"], timeout=30))
    driver.start()
    driver.step()

    timeouts = [t for t in driver.timers if t.due == 30]
    assert len(timeouts) == 1
    # The callback only posts TimedOut. It applies no rule itself.
    status_before = driver.state.status
    timeouts[0].callback()
    assert driver.state.status is status_before
    driver.step()
    assert isinstance(driver.handled[-1], (PreflightDone, TimedOut))


def test_timeout_while_on_backoff_fails_the_retry_with_its_earlier_error() -> None:
    outcome, driver = _run(
        options(["a"], max_retry_attempts=-1, timeout=10, inline_results=True),
        processor=FakeFunction(_always_error),
        skip=False,
    )

    assert outcome.status is OperationStatus.TIMED_OUT
    assert outcome.details.error == TIMED_OUT_ERROR
    assert outcome.details.failure_count == 1
    assert outcome.details.results is not None
    # The stopped retry fails with its earlier attempt's error.
    assert outcome.details.results[0].error == BOOM
    assert driver.now_seconds == 10


@pytest.mark.parametrize("timeout", [None, 2_000_000])
def test_a_timeout_at_the_maximum_run_duration_reports_the_maximum(
    timeout: int | None,
) -> None:
    driver, _ = _held_run(options(["a"], timeout=timeout))
    driver.handle(TimedOut(driver.state.run_timeout_timer_id or ""))

    assert driver.state.cause is not None
    assert driver.state.cause.to_error() == ErrorObject(
        message="The distributed map run timed out after reaching the account's "
        "maximum run duration of 1296000 seconds.",
        type="DistributedMapRunTimedOut",
        data=None,
        stack_trace=None,
    )


def test_a_breaching_group_done_before_a_timed_out_in_one_pass_closes_failed() -> None:
    pool = HeldExecutor()
    driver = EngineDriver(
        options(["a"], max_retry_attempts=0, timeout=10),
        processor=FakeFunction(_always_error),
        processor_pool=pool,
    )
    driver.start()
    driver.run_until_idle(max_steps=3)  # Start, PreflightDone, ChunkDone
    timer_id = driver.state.run_timeout_timer_id or ""
    pool.run(0)
    _, _, entry = driver._queue.get_nowait()  # noqa: SLF001
    assert isinstance(entry.event, GroupDone)
    driver.engine.handle([entry, InboxEntry(TimedOut(timer_id), entry.point)])
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.FAILED
    assert outcome.details.error == ErrorObject(
        message=BREACH_MESSAGE + "Failed items: 1. ToleratedFailureCount: 0.",
        type="FailureToleranceExceeded",
        data=None,
        stack_trace=None,
    )


def test_timeout_lets_in_flight_batches_finish() -> None:
    holder: dict[str, EngineDriver] = {}

    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        holder["driver"].clock.advance(100)
        return DistributedMapCallSucceeded(None)

    driver = EngineDriver(
        options(["a", "b", "c"], timeout=50), processor=FakeFunction(respond)
    )
    holder["driver"] = driver
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.TIMED_OUT
    assert outcome.details.success_count == 1
    assert outcome.details.read_count == 3
    assert outcome.details.total_count == 3


def test_timed_out_on_a_failed_run_keeps_failed() -> None:
    pool = HeldExecutor()
    # 201 one-item batches take two chunks, so a group of 200 fails and a group of 1 is in flight.
    driver = EngineDriver(
        options(
            [str(i) for i in range(201)],
            max_concurrency=201,
            max_retry_attempts=0,
            timeout=10,
        ),
        processor=FakeFunction(_always_error),
        processor_pool=pool,
    )
    driver.start()
    driver.run_until_idle(max_steps=4)
    for i in range(200):
        pool.run(i)
    driver.step()
    assert driver.state.status.value == "FAILED"
    driver.run_until_idle(max_steps=2)  # the run timeout fires and applies
    assert isinstance(driver.handled[-1], TimedOut)
    assert driver.state.status.value == "FAILED"
    pool.run(200)
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.FAILED
    assert error_type(outcome) == "FailureToleranceExceeded"


def test_a_breach_after_the_timeout_leaves_the_run_timed_out() -> None:
    pool = HeldExecutor()
    driver = EngineDriver(
        options(["a"], max_retry_attempts=0, timeout=10),
        processor=FakeFunction(_always_error),
        processor_pool=pool,
    )
    driver.start()
    driver.run_until_idle(max_steps=3)
    driver.run_until_idle(max_steps=2)  # the run timeout fires and applies
    assert driver.state.status.value == "TIMED_OUT"
    pool.run(0)
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.TIMED_OUT
    assert outcome.details.failure_count == 1


def test_drain_timer_is_real_and_only_posts_drain_over() -> None:
    pool = HeldExecutor()
    driver = EngineDriver(options(["a"], timeout=10), processor_pool=pool)
    driver.start()
    driver.run_until_idle(max_steps=5)  # through the timeout
    drain = [t for t in driver.timers if t.due == 10 + DRAIN_WINDOW_SECONDS]
    assert len(drain) == 1
    drain[0].callback()
    assert driver.state.drain_window_closed is False


def test_drain_over_for_another_timer_changes_nothing() -> None:
    pool = HeldExecutor()
    driver = EngineDriver(options(["a"], timeout=10), processor_pool=pool)
    driver.start()
    driver.run_until_idle(max_steps=5)
    assert driver.state.drain_timer_id is not None
    driver.handle(DrainOver("not-the-drain-timer"))

    assert driver.state.drain_window_closed is False
    assert not driver.state.closed


def test_stopping_run_with_nothing_in_flight_closes_without_a_drain_timer() -> None:
    outcome, driver = _run(
        options(["a"], max_retry_attempts=0), processor=FakeFunction(_always_error)
    )

    assert outcome.status is OperationStatus.FAILED
    assert driver.state.drain_timer_id is None
    # CloseDrainWindow closed the window before Close ran.
    assert driver.state.drain_window_closed is True


def test_the_last_group_finishing_in_an_open_window_closes_on_that_pass() -> None:
    pool = HeldExecutor()
    driver = EngineDriver(options(["a"], timeout=10), processor_pool=pool)
    driver.start()
    driver.run_until_idle(max_steps=5)  # through the timeout
    drain_id = driver.state.drain_timer_id
    drain: Any = driver.state.timers[drain_id or ""]
    carried: list[tuple[str, bool, bool]] = []
    carry_out = driver.engine._carry_out  # noqa: SLF001

    def spy(action: Any) -> bool:
        again = carry_out(action)
        carried.append(
            (type(action).__name__, driver.state.drain_window_closed, drain.cancelled)
        )
        return again

    driver.engine._carry_out = spy  # type: ignore[method-assign]  # noqa: SLF001
    pool.run(0)
    driver.step()

    # CloseDrainWindow closes the window and cancels no timer. The next
    # schedule call on the same pass returns Close, which cancels the timer.
    assert carried == [("CloseDrainWindow", True, False), ("Close", True, True)]
    assert driver.state.closed
    driver.handle(DrainOver(drain_id or ""))
    assert len(driver.built) == 1
    assert driver.built[0].status is OperationStatus.TIMED_OUT
    assert driver.built[0].details.success_count == 1


def test_drain_window_close_fails_unfinished_batches_of_an_open_group() -> None:
    # One group of 3 batches of 2 items. One batch finished. Two are blocked.
    pool = HeldExecutor()
    driver = EngineDriver(
        options(
            [str(i) for i in range(6)],
            batch_size=2,
            max_concurrency=3,
            inline_results=True,
            timeout=10,
            completion=NO_FAILURE_LIMIT,
        ),
        processor_pool=pool,
    )
    driver.start()
    driver.run_until_idle(max_steps=3)
    assert len(pool.held) == 3
    pool.run(0)
    pool.mark_running(1)  # started, so Python cannot interrupt it
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.TIMED_OUT
    assert outcome.details.success_count == 2
    assert outcome.details.failure_count == 4
    assert outcome.details.results is not None
    failed = [r for r in outcome.details.results if r.error is not None]
    assert [r.item_id for r in failed] == ["item-2", "item-3", "item-4", "item-5"]
    assert {r.error for r in failed} == {ITEM_STOPPED_ERROR}
    assert driver.now_seconds == 10 + DRAIN_WINDOW_SECONDS
    # The batch that waited in the pool queue was cancelled and never ran.
    assert pool.held[2][0].cancelled()


def test_queued_batch_task_of_a_closed_run_never_enters_the_handler() -> None:
    entered: list[str] = []
    first_entered = threading.Event()
    release = threading.Event()

    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        entered.append(request["records"][0]["itemId"])
        first_entered.set()
        release.wait(5)
        return DistributedMapCallSucceeded(None)

    # A one-thread pool. The first batch blocks it, and the second waits in its queue.
    pool = DaemonThreadPool(max_workers=1, thread_name_prefix="test-dmap")
    driver = EngineDriver(
        options(["a", "b"], max_concurrency=2, timeout=10),
        processor=FakeFunction(respond),
        processor_pool=pool,
    )
    try:
        driver.start()
        driver.run_until_idle(max_steps=3)
        assert first_entered.wait(5)
        outcome = driver.run_until_closed()
        release.set()
        # The pool runs tasks in FIFO order. So the queued batch task has run
        # or been cancelled once a task submitted after it is done.
        pool.submit(lambda: None).result(timeout=5)
    finally:
        release.set()
        pool.shutdown()
        for thread in pool._threads:  # noqa: SLF001
            thread.join(5)

    assert outcome.status is OperationStatus.TIMED_OUT
    assert entered == ["item-0"]


def test_pending_retry_fails_its_items_with_their_earlier_errors() -> None:
    first = {"done": False}

    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        if not first["done"]:
            first["done"] = True
            return DistributedMapCallSucceeded(
                json.dumps(
                    {
                        "batchItemFailures": [
                            {"itemIdentifier": "item-0", "error": {"errorType": "A"}},
                            {"itemIdentifier": "item-1", "error": {"errorType": "B"}},
                        ]
                    }
                )
            )
        return DistributedMapCallSucceeded(None)

    outcome, _ = _run(
        options(
            ["a", "b"],
            batch_size=2,
            response_types=OUTCOMES,
            inline_results=True,
            timeout=1,
            completion=NO_FAILURE_LIMIT,
        ),
        processor=FakeFunction(respond),
        skip=False,
    )

    assert outcome.status is OperationStatus.TIMED_OUT
    assert outcome.details.results is not None
    assert [
        (r.item_id, r.error.type if r.error else None) for r in outcome.details.results
    ] == [
        ("item-0", "A"),
        ("item-1", "B"),
    ]


def test_a_batch_that_fails_during_the_drain_fails_with_its_own_error() -> None:
    pool = HeldExecutor()
    driver = EngineDriver(
        options(["a"], timeout=10, inline_results=True, completion=NO_FAILURE_LIMIT),
        processor=FakeFunction(_always_error),
        processor_pool=pool,
    )
    driver.start()
    driver.run_until_idle(max_steps=5)  # through the run timeout
    assert driver.state.status.value == "TIMED_OUT"
    pool.run(0)
    outcome = driver.run_until_closed()

    # Its retry is pending when the next drain step runs, so the item fails
    # with the error of the attempt that ran.
    assert outcome.status is OperationStatus.TIMED_OUT
    assert outcome.details.failure_count == 1
    assert outcome.details.results is not None
    assert outcome.details.results[0].error == BOOM


# endregion

# region Parent end

PARENT_ENDED_ERROR = ErrorObject(
    message="The distributed map run stopped because its parent durable execution "
    "ended.",
    type="ParentExecutionEnded",
    data=None,
    stack_trace=None,
)


def _held_run(opts: Any) -> tuple[EngineDriver, HeldExecutor]:
    """A started run whose first group waits in a held pool."""
    pool = HeldExecutor()
    driver = EngineDriver(opts, processor_pool=pool)
    driver.start()
    driver.run_until_idle(max_steps=3)
    assert len(pool.held) == 1
    return driver, pool


def _step_until(driver: EngineDriver, event_type: type) -> None:
    for _ in range(100):
        if driver.handled and isinstance(driver.handled[-1], event_type):
            return
        assert driver.step()
    msg = f"{event_type.__name__} was never handled"
    raise AssertionError(msg)


def test_parent_end_checks_the_threshold_before_it_stops() -> None:
    driver, _ = _held_run(options(["a", "b"]))
    # A hand-built breach. schedule would have failed the run after the
    # event that caused it, so only the rule's own check can see it.
    driver.state.failed = 1
    driver.handle(ParentEnded())

    assert driver.state.status is RunStatus.FAILED
    assert driver.state.cause == TerminalCause.failed(
        DistributedMapErrorType.FAILURE_TOLERANCE_EXCEEDED,
        BREACH_MESSAGE + "Failed items: 1. ToleratedFailureCount: 0.",
    )


def test_parent_end_stops_a_running_run_with_the_parent_ended_error() -> None:
    driver, pool = _held_run(options(["a", "b"]))
    driver.handle(ParentEnded())

    assert driver.state.parent_ended
    assert driver.state.status is RunStatus.STOPPED
    assert driver.state.stopping
    assert not driver.state.closed
    pool.run(0)
    outcome = driver.run_until_closed()

    # The second item was never dispatched, so the stop changed an outcome.
    assert outcome.status is OperationStatus.STOPPED
    assert outcome.details.error == PARENT_ENDED_ERROR
    assert outcome.details.success_count == 1
    assert driver.processor.item_ids == [["item-0"]]
    assert driver.outcomes == []


def test_stop_in_flight_work_removes_a_queued_preflight_so_the_run_closes() -> None:
    reader_pool = HeldExecutor()
    driver = EngineDriver(options(["a"]), reader_pool=reader_pool)
    driver.start()
    driver.step()  # Start queues preflight on the held pool
    assert len(reader_pool.held) == 1
    driver.handle(ParentEnded())
    outcome = driver.run_until_closed()

    assert reader_pool.held[0][0].cancelled()
    assert outcome.status is OperationStatus.STOPPED


def test_a_second_stop_keeps_the_first_stops_status_and_error() -> None:
    driver, _ = _held_run(options(["a"], timeout=10))
    _step_until(driver, TimedOut)
    assert driver.state.status is RunStatus.TIMED_OUT
    cause = driver.state.cause
    driver.handle(ParentEnded())

    assert driver.state.parent_ended
    assert driver.state.status is RunStatus.TIMED_OUT
    assert driver.state.cause is cause


def test_a_second_parent_end_keeps_the_first_error() -> None:
    driver, _ = _held_run(options(["a"]))
    driver.handle(ParentEnded())
    cause = driver.state.cause
    driver.handle(ParentEnded())

    assert driver.state.cause is cause


def test_a_parent_end_after_the_run_closed_does_nothing() -> None:
    driver = EngineDriver(options(["a"]))
    outcome = driver.run_until_closed()
    driver.handle(ParentEnded())

    assert outcome.status is OperationStatus.SUCCEEDED
    assert not driver.state.parent_ended
    assert driver.outcomes == [outcome]


def test_parent_end_after_the_last_item_closes_succeeded_and_drops_it() -> None:
    driver, pool = _held_run(options(["a"]))
    driver.handle(ParentEnded())
    pool.run(0)
    outcome = driver.run_until_closed()

    # The stop prevented nothing.
    assert outcome.status is OperationStatus.SUCCEEDED
    assert outcome.details.error is None
    assert driver.outcomes == []


def test_a_timeout_after_a_parent_end_moves_the_run_to_timed_out() -> None:
    driver, pool = _held_run(options(["a", "b"], timeout=10))
    driver.handle(ParentEnded())
    _step_until(driver, TimedOut)

    assert driver.state.status is RunStatus.TIMED_OUT
    assert not driver.state.closed
    pool.run(0)
    outcome = driver.run_until_closed()

    # The timeout error replaces the stop error.
    assert outcome.status is OperationStatus.TIMED_OUT
    assert outcome.details.error == TIMED_OUT_ERROR
    assert outcome.details.success_count == 1
    assert driver.outcomes == []


def test_parent_end_with_a_blocked_batch_closes_at_the_drain_window() -> None:
    driver, pool = _held_run(
        options(["a"], inline_results=True, completion=NO_FAILURE_LIMIT)
    )
    pool.mark_running(0)  # started, so Python cannot interrupt it
    driver.handle(ParentEnded())
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.STOPPED
    assert driver.now_seconds == DRAIN_WINDOW_SECONDS
    assert outcome.details.results is not None
    assert [r.error for r in outcome.details.results] == [ITEM_STOPPED_ERROR]


def test_parent_end_fails_a_pending_retry_with_its_earlier_error() -> None:
    driver = EngineDriver(
        options(["a"], inline_results=True, completion=NO_FAILURE_LIMIT),
        processor=FakeFunction(_always_error),
        skip=False,
    )
    driver.start()
    _step_until(driver, GroupDone)
    assert driver.state.retries
    assert not driver.state.work_in_flight
    driver.handle(ParentEnded())
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.STOPPED
    assert outcome.details.failure_count == 1
    assert outcome.details.results is not None
    assert outcome.details.results[0].error == BOOM
    assert driver.now_seconds == 0
    assert len(driver.processor.requests) == 1


def test_failed_run_fails_a_pending_retry_with_its_earlier_error() -> None:
    rejected = ErrorObject(message="no", type="Rejected", data=None, stack_trace=None)

    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        if request["records"][0]["itemId"] == "item-0":
            return DistributedMapCallFunctionError(BOOM)
        return DistributedMapCallRejected(rejected)

    # In one group, item-0 waits for a retry, and item-1 fails for good and breaches
    # the tolerance with nothing in flight.
    outcome, driver = _run(
        options(["a", "b"], max_concurrency=2, inline_results=True),
        processor=FakeFunction(respond),
        skip=False,
    )

    assert outcome.status is OperationStatus.FAILED
    assert error_type(outcome) == "FailureToleranceExceeded"
    assert outcome.details.failure_count == 2
    assert outcome.details.results is not None
    assert [r.error for r in outcome.details.results] == [BOOM, rejected]
    # The retry of item-0 never ran.
    assert driver.processor.item_ids == [["item-0"], ["item-1"]]


def test_a_queued_parent_end_stops_the_run_before_a_later_chunk_dispatches() -> None:
    pool = HeldExecutor()
    items = [str(i) for i in range(250)]
    driver = EngineDriver(options(items, max_concurrency=300), processor_pool=pool)
    driver.start()
    _step_until(driver, Start)
    _step_until(driver, PreflightDone)
    # That task built the first chunk and posted its ChunkDone.
    driver.post(ParentEnded())
    driver.run_until_idle(max_steps=3)

    assert driver.state.status is RunStatus.STOPPED
    # Only the first chunk's 200 batches started.
    assert len(pool.held) == 200
    assert driver.state.items_read == 250
    for index in range(200):
        pool.run(index)
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.STOPPED
    assert outcome.details.success_count == 200
    assert max(int(ids[0].split("-")[1]) for ids in driver.processor.item_ids) == 199


# endregion

# region Preflight


def test_a_missing_processor_fails_with_lambdas_not_found_error(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.WARNING, logger=ENGINE_LOGGER):
        outcome, driver = _run(
            options(["a"]), preflight=FunctionPreflight.NOT_INVOCABLE
        )

    assert outcome.status is OperationStatus.FAILED
    assert outcome.details.error == ErrorObject(
        message=PROCESSOR_NOT_FOUND_MESSAGE,
        type="ProcessorInvocationFailed",
        data=None,
        stack_trace=None,
    )
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert "processor" in warnings[0].getMessage()
    assert outcome.details.source_exhausted is False
    assert outcome.details.total_count == 1
    assert driver.processor.requests == []


def test_run_without_a_function_adapter_fails_as_a_missing_processor() -> None:
    outcome, _ = _run(options(["a"]), no_functions=True)

    assert error_type(outcome) == "ProcessorInvocationFailed"
    assert outcome.details.error is not None
    assert outcome.details.error.message == PROCESSOR_NOT_FOUND_MESSAGE


def test_close_leaves_the_given_pools_running() -> None:
    threads: list[str] = []

    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        threads.append(threading.current_thread().name)
        return DistributedMapCallSucceeded(None)

    reader_pool = DaemonThreadPool(thread_name_prefix="test-dmap-reader")
    processor_pool = DaemonThreadPool(thread_name_prefix="test-dmap-processor")
    try:
        driver = EngineDriver(
            options(["a", "b", "c"], max_concurrency=3),
            processor=FakeFunction(respond),
            reader_pool=reader_pool,
            processor_pool=processor_pool,
            wait_for_threads=True,
        )
        outcome = driver.run_until_closed()

        assert outcome.status is OperationStatus.SUCCEEDED
        assert len(threads) == 3
        assert all(t.startswith("test-dmap-processor") for t in threads)
        # Both pools still accept work after the run closed.
        assert reader_pool.submit(lambda: "reader").result(timeout=5) == "reader"
        assert processor_pool.submit(lambda: "other").result(timeout=5) == "other"
    finally:
        reader_pool.shutdown()
        processor_pool.shutdown()


def test_a_stop_cancels_only_the_runs_own_queued_calls() -> None:
    # One pool for the run and for other work, as the executor shares it.
    pool = HeldExecutor()
    other = pool.submit(lambda: "other")
    driver = EngineDriver(
        options(["a"], timeout=10), reader_pool=pool, processor_pool=pool
    )
    driver.start()
    driver.step()
    pool.run(1)  # the preflight
    driver.run_until_idle(max_steps=2)
    assert len(pool.held) == 3

    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.TIMED_OUT
    assert pool.held[2][0].cancelled()
    assert driver.processor.item_ids == []
    assert not other.cancelled()
    pool.run(0)
    assert other.result(timeout=0) == "other"


def test_a_run_whose_first_event_is_parent_ended_submits_no_work() -> None:
    reader_pool = HeldExecutor()
    processor_pool = HeldExecutor()
    driver = EngineDriver(
        options(["a"]), reader_pool=reader_pool, processor_pool=processor_pool
    )
    driver.started = True
    driver.post(ParentEnded())
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.STOPPED
    assert reader_pool.held == []
    assert processor_pool.held == []


def test_every_function_call_carries_the_runs_account_region_and_parent() -> None:
    calls: list[FunctionCall] = []
    driver = EngineDriver(
        options(source=reader_source()),
        reader=FakeFunction(pages({"items": ["1"]})),
    )
    functions = driver.functions
    assert isinstance(functions, FakeFunctions)
    original = functions.call

    def record(call: FunctionCall) -> Any:
        calls.append(call)
        return original(call)

    functions.call = record  # type: ignore[method-assign]
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.SUCCEEDED
    assert [c.target.name for c in calls] == ["reader", "processor"]
    # The region is the one the run ARN names.
    assert {(c.account_id, c.region, c.parent_execution_arn) for c in calls} == {
        ("123456789012", "us-east-1", PARENT)
    }


def test_preflight_runs_on_the_reader_pool() -> None:
    reader_pool = HeldExecutor()
    processor_pool = HeldExecutor()
    driver = EngineDriver(
        options(["a"]), reader_pool=reader_pool, processor_pool=processor_pool
    )
    driver.start()
    driver.step()

    assert len(reader_pool.held) == 1
    assert processor_pool.held == []
    reader_pool.run(0)
    driver.run_until_idle(max_steps=2)
    assert len(processor_pool.held) == 1


# endregion

# region Event rules


def test_events_with_an_unknown_activity_id_change_nothing() -> None:
    pool = HeldExecutor()
    driver = EngineDriver(options(["a"]), processor_pool=pool)
    driver.start()
    driver.run_until_idle(max_steps=3)
    before = (dict(driver.state.groups), driver.state.preflight, driver.state.succeeded)

    driver.handle(GroupDone("unknown", {}))
    driver.handle(PreflightDone("unknown"))

    assert (
        dict(driver.state.groups),
        driver.state.preflight,
        driver.state.succeeded,
    ) == before
    assert not driver.state.closed


def test_every_rule_does_nothing_while_the_runner_closes() -> None:
    driver = EngineDriver(options(["a"]))
    driver.closing = True
    driver.start()
    driver.run_until_idle()

    assert driver.state.preflight.value == "NOT_STARTED"
    assert driver.timers == []
    assert driver.outcomes == []


# endregion

# region Internal errors


def test_raising_preflight_fails_the_run_internal_error(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class Broken:
        def resolve(self, target: Any) -> Any:
            msg = "resolve bug"
            raise RuntimeError(msg)

    with caplog.at_level(logging.ERROR, logger=ENGINE_LOGGER):
        outcome, _ = _run(options(["a"]), functions=Broken())

    assert outcome.details.error == ErrorObject(
        message=INTERNAL_ERROR_MESSAGE,
        type="InternalError",
        data=None,
        stack_trace=None,
    )
    (record,) = _errors_logged(caplog)
    assert record.getMessage() == f"Distributed map run {RUN_ARN} preflight failed"


def test_processor_call_exception_is_logged_and_fails_the_run(
    caplog: pytest.LogCaptureFixture,
) -> None:
    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        msg = "processor bug"
        raise RuntimeError(msg)

    with caplog.at_level(logging.ERROR, logger=ENGINE_LOGGER):
        outcome, _ = _run(options(["a"]), processor=FakeFunction(respond))

    assert error_type(outcome) == "InternalError"
    (record,) = _errors_logged(caplog)
    assert record.getMessage() == f"Distributed map run {RUN_ARN} processor call failed"
    assert record.exc_info is not None
    assert str(record.exc_info[1]) == "processor bug"


def test_internal_error_waits_for_another_group_in_flight() -> None:
    pool = HeldExecutor()

    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        if request["records"][0]["itemId"] == "item-0":
            msg = "bug"
            raise RuntimeError(msg)
        return DistributedMapCallSucceeded(None)

    # 201 one-item batches take two chunks, so they make a group of 200 and a group of 1.
    driver = EngineDriver(
        options([str(i) for i in range(201)], max_concurrency=201),
        processor=FakeFunction(respond),
        processor_pool=pool,
    )
    driver.start()
    driver.run_until_idle(max_steps=4)
    assert len(driver.state.groups) == 2
    for i in range(200):
        pool.run(i)
    driver.step()
    assert driver.state.status.value == "FAILED"
    assert not driver.state.closed
    pool.run(200)
    outcome = driver.run_until_closed()

    assert error_type(outcome) == "InternalError"
    # The second group's outcome applied before the close.
    assert outcome.details.success_count == 200


def test_an_internal_error_recorded_before_the_drain_close_fails_the_run(
    caplog: pytest.LogCaptureFixture,
) -> None:
    pool = HeldExecutor()

    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        if request["records"][0]["itemId"] == "item-0":
            msg = "bug"
            raise RuntimeError(msg)
        return DistributedMapCallSucceeded(None)

    driver = EngineDriver(
        options(["a", "b"], max_concurrency=2, timeout=10),
        processor=FakeFunction(respond),
        processor_pool=pool,
    )
    driver.start()
    driver.run_until_idle(max_steps=3)
    # The first batch records its internal error. The second batch is still
    # running when the drain window closes.
    pool.run(0)
    pool.mark_running(1)
    with caplog.at_level(logging.ERROR, logger=ENGINE_LOGGER):
        outcome = driver.run_until_closed()

    assert error_type(outcome) == "InternalError"
    assert [r.getMessage() for r in _errors_logged(caplog)] == [
        f"Distributed map run {RUN_ARN} processor call failed"
    ]


def test_a_cancelled_processor_call_fails_the_run(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class CancellingExecutor(Executor):
        def submit(self, fn: Any, /, *args: Any, **kwargs: Any) -> Future[Any]:
            future: Future[Any] = Future()
            future.cancel()
            future.set_running_or_notify_cancel()
            return future

    with caplog.at_level(logging.ERROR, logger=ENGINE_LOGGER):
        outcome, _ = _run(options(["a"]), processor_pool=CancellingExecutor())

    assert error_type(outcome) == "InternalError"
    (record,) = _errors_logged(caplog)
    assert (
        record.getMessage()
        == f"Distributed map run {RUN_ARN} processor call was cancelled"
    )


def test_a_raising_rule_takes_the_forced_close(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    pool = HeldExecutor()
    driver = EngineDriver(
        options(["a", "b", "c"], max_concurrency=2, inline_results=True),
        processor_pool=pool,
    )

    driver.start()
    driver.run_until_idle(max_steps=3)
    # Two batches are in an open group when a rule raises. No rule knows
    # this event, so its pass raises TypeError.
    with caplog.at_level(logging.ERROR, logger=ENGINE_LOGGER):
        driver.handle(object())

    assert driver.state.closed
    (outcome,) = driver.outcomes
    assert outcome.details.error == ErrorObject(
        message=INTERNAL_ERROR_MESSAGE,
        type="InternalError",
        data=None,
        stack_trace=None,
    )
    assert outcome.details.failure_count == 2
    assert outcome.details.results is not None
    assert {r.error for r in outcome.details.results} == {ITEM_STOPPED_ERROR}
    (record,) = _errors_logged(caplog)
    assert record.getMessage() == f"Distributed map run {RUN_ARN} failed. Closing it."
    assert record.exc_info is not None


def test_a_failure_after_the_close_does_not_close_the_run_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    driver = EngineDriver(options(["a"]))
    remove = driver.engine._remove  # noqa: SLF001

    def remove_then_fail() -> None:
        remove()
        msg = "defect"
        raise RuntimeError(msg)

    monkeypatch.setattr(driver.engine, "_remove", remove_then_fail)
    driver.start()
    driver.run_until_idle()

    assert driver.state.closed
    (outcome,) = driver.outcomes
    assert outcome.status.value == "SUCCEEDED"


def test_a_failing_finish_still_removes_the_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    driver = EngineDriver(options(["a"]))

    def fail(outcome: Any) -> None:
        msg = "defect"
        raise RuntimeError(msg)

    monkeypatch.setattr(driver.engine, "_finish", fail)
    driver.start()
    driver.run_until_idle()

    assert driver.state.closed
    assert driver.removed


def test_the_forced_close_stops_a_running_reader_chunk() -> None:
    driver, reader_pool = _open_reader_chunk()
    reader_pool.mark_running(1)
    chunk = driver.state.chunk
    assert chunk is not None

    # No rule knows this event, so its pass raises and takes the forced close.
    driver.handle(object())

    assert driver.state.closed
    assert chunk.stop_flag.is_set()


def test_a_rule_failure_keeps_the_confirmed_counts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    driver = EngineDriver(options(["a", "b"]))
    apply_attempt = driver.engine._apply_attempt_outcome  # noqa: SLF001

    def apply_then_fail(*args: Any) -> None:
        apply_attempt(*args)
        msg = "defect"
        raise RuntimeError(msg)

    monkeypatch.setattr(driver.engine, "_apply_attempt_outcome", apply_then_fail)
    outcome = driver.run_until_closed()

    assert error_type(outcome) == "InternalError"
    assert outcome.details.success_count == 1
    assert outcome.details.read_count == 2
    assert outcome.details.source_exhausted is True


def test_batch_size_zero_takes_the_forced_close() -> None:
    outcome, _ = _run(options(["a"], batch_size=0))

    assert outcome.status is OperationStatus.FAILED
    assert error_type(outcome) == "InternalError"


def test_batch_size_zero_with_a_reader_source_takes_the_forced_close() -> None:
    outcome, _ = _run(options(source=reader_source(), batch_size=0, timeout=3600))

    assert outcome.status is OperationStatus.FAILED
    assert error_type(outcome) == "InternalError"


# endregion

# region Reader function source

SOURCE_PREFIX = "The distributed map run could not read its source: "
INVALID_PAGE = (
    SOURCE_PREFIX + "the reader function's response is not a valid page of items."
)
TOO_MANY_ITEMS = (
    SOURCE_PREFIX
    + "the reader function returned more items than the requested maxItemsPerPage."
)
STATE_TOO_LARGE = (
    SOURCE_PREFIX + "the reader function returned a nextState larger than 32768 bytes."
)
STATE_NOT_ADVANCED = (
    SOURCE_PREFIX + "the reader function returned a nextState equal to its input state."
)
ITEM_TOO_LARGE = SOURCE_PREFIX + "a source item is larger than 1048576 bytes."
READER_INVOKE_PREFIX = "The distributed map run could not invoke the reader function: "
READER_FAILED_PREFIX = SOURCE_PREFIX + "the reader function failed with "
RESPONSE_TOO_LARGE = ErrorObject(
    message="Response payload size exceeded maximum allowed payload size.",
    type="Function.ResponseSizeTooLarge",
    data=None,
    stack_trace=None,
)
SERVICE_INFRA = DistributedMapCallInfrastructureError(
    ErrorObject(message=None, type="ServiceException", data=None, stack_trace=None),
    InvokeFailureCause.SERVICE,
)
CUSTOMER_INFRA = DistributedMapCallInfrastructureError(
    THROTTLE, InvokeFailureCause.CUSTOMER
)


def _source_failed(message: str | None) -> ErrorObject:
    return ErrorObject(
        message=message, type="SourceReadFailed", data=None, stack_trace=None
    )


class _CeilingRng:
    """An RNG whose jitter is always the ceiling. It records each ceiling in ms."""

    def __init__(self) -> None:
        self.ceilings: list[int] = []

    def randint(self, low: int, high: int) -> int:
        self.ceilings.append(high)
        return high


def _reader_run(
    respond: Any, opts: Any = None, **kwargs: Any
) -> tuple[DistributedMapRunOutcome, EngineDriver]:
    driver = EngineDriver(
        opts or options(source=reader_source()), reader=FakeFunction(respond), **kwargs
    )
    return driver.run_until_closed(), driver


def _open_reader_chunk() -> tuple[EngineDriver, HeldExecutor]:
    """A run whose first reader chunk is submitted but not run."""
    reader_pool = HeldExecutor()
    driver = EngineDriver(options(source=reader_source()), reader_pool=reader_pool)
    driver.start()
    driver.step()
    reader_pool.run(0)
    driver.step()
    assert driver.state.chunk is not None
    return driver, reader_pool


def _chunk_dones(driver: EngineDriver) -> int:
    return sum(isinstance(e, ChunkDone) for e in driver.handled)


def test_reader_pages_feed_items_and_carry_the_state() -> None:
    outcome, driver = _reader_run(
        pages(
            {"items": ['"a"', '"b"'], "nextState": "s1"},
            {"items": [], "nextState": "s2"},
            {"items": ['"c"']},
        ),
        options(source=reader_source("s0"), batch_size=2),
    )

    assert outcome.status is OperationStatus.SUCCEEDED
    assert outcome.details.total_count == 3
    assert outcome.details.read_count == 3
    assert outcome.details.source_exhausted is True
    assert driver.reader.names == ["reader"] * 3
    assert driver.reader.requests == [
        {"distributedMapRunArn": RUN_ARN, "state": "s0", "maxItemsPerPage": 400},
        {"distributedMapRunArn": RUN_ARN, "state": "s1", "maxItemsPerPage": 398},
        {"distributedMapRunArn": RUN_ARN, "state": "s2", "maxItemsPerPage": 398},
    ]
    assert driver.processor.item_ids == [["item-0", "item-1"], ["item-2"]]
    assert driver.processor.requests[1]["records"][0]["body"] == '"c"'


def test_reader_without_initial_state_omits_state() -> None:
    _, driver = _reader_run(pages({"items": []}))

    assert "state" not in driver.reader.requests[0]


def test_reader_page_size_is_capped_at_ten_thousand() -> None:
    _, driver = _reader_run(
        pages({"items": []}), options(source=reader_source(), batch_size=1000)
    )

    assert driver.reader.requests[0]["maxItemsPerPage"] == 10_000


def test_reader_stops_at_the_item_limit() -> None:
    outcome, driver = _reader_run(
        pages(
            {"items": ["1", "2"], "nextState": "a"},
            {"items": ["3"], "nextState": "b"},
        ),
        options(source=reader_source(max_items=3)),
    )

    assert [r["maxItemsPerPage"] for r in driver.reader.requests] == [3, 1]
    assert outcome.details.source_exhausted is False
    assert outcome.details.total_count == 3


def test_reader_that_ends_exactly_at_the_limit_is_all_completed() -> None:
    outcome, _ = _reader_run(
        pages({"items": ["1", "2"]}), options(source=reader_source(max_items=2))
    )

    assert outcome.details.source_exhausted is True


def test_reader_reads_the_next_chunk_after_two_hundred_batches() -> None:
    outcome, driver = _reader_run(
        pages({"items": ["1"] * 200, "nextState": "a"}, {"items": ["2"]}),
        options(source=reader_source(), max_concurrency=50),
    )

    assert [r["maxItemsPerPage"] for r in driver.reader.requests] == [200, 200]
    assert _chunk_dones(driver) == 2
    assert outcome.details.success_count == 201


def _slow_pages(seconds: float) -> tuple[dict[str, EngineDriver], Any]:
    holder: dict[str, EngineDriver] = {}

    def read(request: dict[str, Any]) -> DistributedMapCallResult:
        holder["driver"].clock.advance(seconds)
        if request.get("state") is None:
            return DistributedMapCallSucceeded('{"items":["1"],"nextState":"a"}')
        return DistributedMapCallSucceeded('{"items":["2"]}')

    return holder, read


def test_reader_chunk_starts_no_page_call_after_the_page_window() -> None:
    holder, read = _slow_pages(121)
    driver = EngineDriver(
        options(source=reader_source(), timeout=3600), reader=FakeFunction(read)
    )
    holder["driver"] = driver
    outcome = driver.run_until_closed()

    # Each page call took 121 s, so each chunk made one call.
    assert _chunk_dones(driver) == 2
    assert outcome.status is OperationStatus.SUCCEEDED
    assert outcome.details.success_count == 2


def test_reader_chunk_at_exactly_the_page_window_still_calls() -> None:
    holder, read = _slow_pages(120)
    driver = EngineDriver(
        options(source=reader_source(), timeout=3600), reader=FakeFunction(read)
    )
    holder["driver"] = driver
    driver.run_until_closed()

    # The window has passed only after more than 120 s.
    assert _chunk_dones(driver) == 1


@pytest.mark.parametrize(
    ("page", "message"),
    [
        ("not json", INVALID_PAGE),
        ({"items": [None]}, INVALID_PAGE),
        ({"items": [{"a": 1}]}, INVALID_PAGE),
        ({"items": [[1]]}, INVALID_PAGE),
        ({"items": [], "nextState": {"a": 1}}, INVALID_PAGE),
        ({"items": [], "nextState": [1]}, INVALID_PAGE),
        ({"items": [1.5]}, INVALID_PAGE),
        ({"items": [True]}, INVALID_PAGE),
        ({"items": [], "nextState": 7}, INVALID_PAGE),
        ({"items": [], "nextState": False}, INVALID_PAGE),
        ({"items": ["1", "2", "3"], "nextState": "x"}, TOO_MANY_ITEMS),
        ({"items": [], "nextState": "x" * 32_769}, STATE_TOO_LARGE),
        ({"items": [], "nextState": "s0"}, STATE_NOT_ADVANCED),
        ({"items": ["x" * 1_048_577]}, ITEM_TOO_LARGE),
    ],
)
def test_a_discarded_page_fails_the_run_with_source_failed(
    page: Any, message: str
) -> None:
    body = page if isinstance(page, str) else json.dumps(page)
    outcome, driver = _reader_run(
        lambda request: DistributedMapCallSucceeded(body),
        options(source=reader_source("s0", max_items=2)),
    )

    assert outcome.details.error == _source_failed(message)
    assert len(driver.reader.requests) == 1


def test_a_rejected_reader_fails_at_once_with_lambdas_message() -> None:
    rejected = ErrorObject(
        message="denied", type="AccessDeniedException", data=None, stack_trace=None
    )
    outcome, driver = _reader_run(lambda r: DistributedMapCallRejected(rejected))

    assert len(driver.reader.requests) == 1
    assert outcome.details.error == _source_failed(
        READER_INVOKE_PREFIX + "AccessDeniedException: denied"
    )


def test_a_discarded_error_over_the_run_error_limit_is_shortened() -> None:
    rejected = ErrorObject(
        message="m" * 1_100_000,
        type="AccessDeniedException",
        data=None,
        stack_trace=None,
    )
    outcome, _ = _reader_run(lambda r: DistributedMapCallRejected(rejected))

    error = outcome.details.error
    assert error is not None
    assert error.type == "SourceReadFailed"
    assert error.message is not None
    # The limit applies after the type is set, so the error fits exactly.
    assert 0 < error_size_bytes(error) <= 1_048_576
    full = READER_INVOKE_PREFIX + "AccessDeniedException: " + "m" * 1_100_000
    assert full.startswith(error.message)
    assert (
        error_size_bytes(
            ErrorObject(
                message=error.message + "m",
                type=error.type,
                data=None,
                stack_trace=None,
            )
        )
        > 1_048_576
    )


def test_a_reader_service_error_fails_the_run_internal_error() -> None:
    outcome, driver = _reader_run(lambda r: DistributedMapCallServiceError(BOOM))

    assert len(driver.reader.requests) == 1
    assert outcome.details.error == ErrorObject(
        message=INTERNAL_ERROR_MESSAGE,
        type="InternalError",
        data=None,
        stack_trace=None,
    )


def test_a_reader_function_error_after_two_more_attempts_keeps_the_last_error() -> None:
    errors = iter(
        ErrorObject(
            message=f"boom {n}", type="ValueError", data=f"d{n}", stack_trace=[f"t{n}"]
        )
        for n in range(3)
    )
    outcome, driver = _reader_run(
        lambda r: DistributedMapCallFunctionError(next(errors))
    )

    assert len(driver.reader.requests) == 3
    assert outcome.details.error == ErrorObject(
        message=READER_FAILED_PREFIX + "ValueError: boom 2",
        type="SourceReadFailed",
        data="d2",
        stack_trace=["t2"],
    )


def test_a_reader_function_error_over_the_run_error_limit_is_shortened() -> None:
    big = ErrorObject(
        message="boom", type="ValueError", data="d", stack_trace=["x" * 1_048_576]
    )
    outcome, _ = _reader_run(lambda r: DistributedMapCallFunctionError(big))

    # The stack trace goes first.
    assert outcome.details.error == ErrorObject(
        message=READER_FAILED_PREFIX + "ValueError: boom",
        type="SourceReadFailed",
        data="d",
        stack_trace=None,
    )


def test_a_customer_infrastructure_error_exhausts_as_source_read_failed() -> None:
    outcome, driver = _reader_run(lambda r: CUSTOMER_INFRA)

    assert outcome.details.error == _source_failed(
        READER_INVOKE_PREFIX + "TooManyRequestsException: Rate exceeded"
    )
    assert len(driver.reader.requests) > 3
    assert driver.now_seconds == 0


def test_a_service_infrastructure_error_exhausts_as_internal_error() -> None:
    outcome, _ = _reader_run(lambda r: SERVICE_INFRA)

    assert error_type(outcome) == "InternalError"
    assert outcome.details.error is not None
    assert outcome.details.error.message == INTERNAL_ERROR_MESSAGE


def test_an_infrastructure_error_after_function_errors_ends_by_its_cause() -> None:
    results = iter([DistributedMapCallFunctionError(BOOM)] * 2)
    outcome, _ = _reader_run(lambda r: next(results, SERVICE_INFRA))

    assert error_type(outcome) == "InternalError"


def test_a_reader_function_error_then_success_continues() -> None:
    outcome, _ = _reader_run(
        _results(
            DistributedMapCallFunctionError(BOOM),
            DistributedMapCallSucceeded('{"items":["1"]}'),
        )
    )

    assert outcome.status is OperationStatus.SUCCEEDED
    assert outcome.details.success_count == 1


def test_a_reader_infrastructure_error_is_retried_after_backoff() -> None:
    outcome, driver = _reader_run(
        _results(CUSTOMER_INFRA, DistributedMapCallSucceeded('{"items":["1"]}'))
    )

    assert len(driver.reader.requests) == 2
    assert outcome.status is OperationStatus.SUCCEEDED
    assert driver.clock.elapsed >= 2


def _ceiling_run(*results: DistributedMapCallResult) -> tuple[Any, EngineDriver, Any]:
    rng = _CeilingRng()
    driver = EngineDriver(
        options(source=reader_source()), reader=FakeFunction(_results(*results))
    )
    driver.engine._rng = rng  # type: ignore[assignment]  # noqa: SLF001
    return driver.run_until_closed(), driver, rng


def test_reader_backoff_counts_both_kinds_at_the_page() -> None:
    outcome, driver, rng = _ceiling_run(
        CUSTOMER_INFRA,
        DistributedMapCallFunctionError(BOOM),
        CUSTOMER_INFRA,
        DistributedMapCallSucceeded('{"items":[]}'),
    )

    assert outcome.status is OperationStatus.SUCCEEDED
    # One count k drives the backoff ceiling 2 s * 2^(k-1).
    assert rng.ceilings == [2_000, 4_000, 8_000]
    assert driver.clock.virtual_offset == 2 + 4 + 8


def test_reader_counts_restart_after_a_successful_page() -> None:
    error = DistributedMapCallFunctionError(BOOM)
    outcome, _, rng = _ceiling_run(
        error,
        error,
        DistributedMapCallSucceeded('{"items":["1"],"nextState":"a"}'),
        error,
        error,
        DistributedMapCallSucceeded('{"items":["2"]}'),
    )

    # Four function errors, but never a third at one page.
    assert outcome.status is OperationStatus.SUCCEEDED
    assert rng.ceilings == [2_000, 4_000, 2_000, 4_000]


def test_page_halving_requests_half_the_failed_count() -> None:
    outcome, driver = _reader_run(
        _results(
            DistributedMapCallFunctionError(RESPONSE_TOO_LARGE),
            DistributedMapCallSucceeded('{"items":["1"]}'),
        )
    )

    assert outcome.status is OperationStatus.SUCCEEDED
    assert [r["maxItemsPerPage"] for r in driver.reader.requests] == [200, 100]
    # The halved page is called again in the same chunk, with no retry.
    assert _chunk_dones(driver) == 1
    assert not any(isinstance(e, RetryDue) for e in driver.handled)


def _chunked_reader(
    *responses: DistributedMapCallResult, **opts: Any
) -> tuple[DistributedMapRunOutcome, EngineDriver]:
    """A reader run whose successful pages each end their chunk at the page window."""
    holder: dict[str, EngineDriver] = {}
    remaining = iter(responses)

    def read(request: dict[str, Any]) -> DistributedMapCallResult:
        result = next(remaining)
        if isinstance(result, DistributedMapCallSucceeded):
            holder["driver"].clock.advance(121)
        return result

    driver = EngineDriver(
        options(source=reader_source(max_items=opts.pop("max_items", None)), **opts),
        reader=FakeFunction(read),
    )
    holder["driver"] = driver
    return driver.run_until_closed(), driver


def test_the_halved_ceiling_persists_and_a_later_chunk_doubles_it() -> None:
    outcome, driver = _chunked_reader(
        DistributedMapCallFunctionError(RESPONSE_TOO_LARGE),
        DistributedMapCallSucceeded('{"items":["1"],"nextState":"a"}'),
        DistributedMapCallSucceeded('{"items":["2"],"nextState":"b"}'),
        DistributedMapCallSucceeded('{"items":["3"]}'),
        batch_size=1000,
        timeout=3600,
    )

    assert outcome.status is OperationStatus.SUCCEEDED
    # The small page after the halving does not double the ceiling in its chunk.
    assert [r["maxItemsPerPage"] for r in driver.reader.requests] == [
        10_000,
        5_000,
        5_000,
        10_000,
    ]
    assert _chunk_dones(driver) == 3


def test_a_page_whose_request_was_capped_does_not_double_the_ceiling() -> None:
    holder: dict[str, EngineDriver] = {}
    responses: Iterator[DistributedMapCallResult] = iter(
        [
            DistributedMapCallFunctionError(RESPONSE_TOO_LARGE),
            DistributedMapCallSucceeded(
                json.dumps({"items": ["1"] * 5_000, "nextState": "a"})
            ),
            DistributedMapCallSucceeded(
                json.dumps({"items": ["2"] * 2_000, "nextState": "b"})
            ),
            DistributedMapCallSucceeded('{"items":["3"]}'),
        ]
    )

    def read(request: dict[str, Any]) -> DistributedMapCallResult:
        # The third call ends the first chunk at the page window.
        if request.get("state") == "a":
            holder["driver"].clock.advance(121)
        return next(responses)

    driver = EngineDriver(
        options(source=reader_source(max_items=10_000), batch_size=1000, timeout=3600),
        reader=FakeFunction(read),
    )
    holder["driver"] = driver
    driver.run_until_closed()

    # The item limit caps the second chunk's request below the ceiling.
    assert [r["maxItemsPerPage"] for r in driver.reader.requests] == [
        10_000,
        5_000,
        5_000,
        3_000,
    ]
    assert driver.state.max_items_per_page == 5_000


def test_a_page_response_over_half_the_response_limit_does_not_double() -> None:
    padded = json.dumps({"items": ["2"], "pad": "x" * 3_145_729})
    _, driver = _chunked_reader(
        DistributedMapCallFunctionError(RESPONSE_TOO_LARGE),
        DistributedMapCallSucceeded('{"items":["1"],"nextState":"a"}'),
        DistributedMapCallSucceeded(padded),
        batch_size=1000,
        timeout=3600,
    )

    assert [r["maxItemsPerPage"] for r in driver.reader.requests] == [
        10_000,
        5_000,
        5_000,
    ]
    assert driver.state.max_items_per_page == 5_000


def test_the_ceiling_never_exceeds_10000() -> None:
    _, driver = _chunked_reader(
        DistributedMapCallSucceeded('{"items":["1"],"nextState":"a"}'),
        DistributedMapCallSucceeded('{"items":["2"]}'),
        batch_size=1000,
        timeout=3600,
    )

    assert [r["maxItemsPerPage"] for r in driver.reader.requests] == [10_000, 10_000]


def test_page_halving_continues_in_the_chunk_down_to_one_item() -> None:
    outcome, driver = _reader_run(
        lambda r: DistributedMapCallFunctionError(RESPONSE_TOO_LARGE),
        options(source=reader_source(), batch_size=1000),
    )

    assert [r["maxItemsPerPage"] for r in driver.reader.requests] == [
        10_000,
        5_000,
        2_500,
        1_250,
        625,
        312,
        156,
        78,
        39,
        19,
        9,
        4,
        2,
        1,
    ]
    assert _chunk_dones(driver) == 1
    assert outcome.details.error == _source_failed(
        SOURCE_PREFIX
        + "the reader function's response is too large: "
        + (RESPONSE_TOO_LARGE.message or "")
    )


def test_an_oversized_one_item_page_fails_at_once() -> None:
    outcome, driver = _reader_run(
        lambda r: DistributedMapCallFunctionError(RESPONSE_TOO_LARGE),
        options(source=reader_source(max_items=1)),
    )

    assert len(driver.reader.requests) == 1
    assert outcome.details.error == _source_failed(
        SOURCE_PREFIX
        + "the reader function's response is too large: "
        + (RESPONSE_TOO_LARGE.message or "")
    )


def test_a_kept_failure_closes_the_partial_batch() -> None:
    outcome, driver = _reader_run(
        _results(
            DistributedMapCallSucceeded('{"items":["1"],"nextState":"a"}'),
            DistributedMapCallFunctionError(BOOM),
            DistributedMapCallSucceeded('{"items":["2"]}'),
        ),
        options(source=reader_source(), batch_size=2),
    )

    assert outcome.status is OperationStatus.SUCCEEDED
    # The next chunk starts a new batch at the failed page.
    assert driver.processor.item_ids == [["item-0"], ["item-1"]]
    assert driver.reader.requests[2]["state"] == "a"


def test_a_discarded_chunk_counts_none_of_its_earlier_pages() -> None:
    outcome, driver = _reader_run(
        _results(
            DistributedMapCallSucceeded('{"items":["1"],"nextState":"a"}'),
            DistributedMapCallSucceeded("not json"),
        )
    )

    assert outcome.details.read_count == 0
    assert outcome.details.success_count == 0
    assert driver.processor.requests == []


def test_kept_batches_are_dispatched_while_the_reader_waits() -> None:
    calls: list[str] = []
    reader_results: Iterator[DistributedMapCallResult] = iter(
        [
            DistributedMapCallSucceeded('{"items":["1"],"nextState":"a"}'),
            DistributedMapCallFunctionError(BOOM),
            DistributedMapCallSucceeded('{"items":["2"]}'),
        ]
    )

    def read(request: dict[str, Any]) -> DistributedMapCallResult:
        calls.append("reader")
        return next(reader_results)

    def process(request: dict[str, Any]) -> DistributedMapCallResult:
        calls.append("processor")
        return DistributedMapCallSucceeded(None)

    _reader_run(read, processor=FakeFunction(process))

    assert calls == ["reader", "reader", "processor", "reader", "processor"]


def test_reader_exhaustion_leaves_the_total_unknown() -> None:
    results = iter([DistributedMapCallSucceeded('{"items":["1"],"nextState":"a"}')])
    outcome, _ = _reader_run(
        lambda r: next(results, DistributedMapCallFunctionError(BOOM))
    )

    assert error_type(outcome) == "SourceReadFailed"
    assert outcome.details.total_count is None
    assert outcome.details.read_count == 1


def test_a_stopping_run_keeps_a_failed_chunks_pages_and_arms_no_retry() -> None:
    driver, reader_pool = _open_reader_chunk()
    chunk = driver.state.chunk
    assert chunk is not None
    reader_pool.mark_running(1)
    (timer_id,) = driver.state.timers
    driver.handle(TimedOut(timer_id))
    assert chunk.stop_flag.is_set()
    # Two function errors are already counted, so a third would fail the run.
    driver.state.reader_retry = ReaderRetry(attempt=2, function_errors=2)
    driver.handle(
        ChunkDone(
            chunk.activity_id,
            ReaderChunk(
                batches=[[SourceItem(0, "1")]],
                items_read=1,
                reader_state="a",
                max_items_per_page=200,
                exhausted=False,
                advanced=False,
                failure=ReaderPageFailure(BOOM, None),
            ),
        )
    )

    (outcome,) = driver.outcomes
    assert outcome.status is OperationStatus.TIMED_OUT
    assert outcome.details.read_count == 1
    assert driver.processor.requests == []


def test_a_stop_cancels_a_chunk_that_has_not_started() -> None:
    driver, reader_pool = _open_reader_chunk()
    (timer_id,) = driver.state.timers
    driver.handle(TimedOut(timer_id))

    (outcome,) = driver.outcomes
    assert outcome.status is OperationStatus.TIMED_OUT
    assert reader_pool.held[1][0].cancelled()
    assert driver.reader.requests == []


def test_a_stopped_chunk_makes_no_further_page_call() -> None:
    driver, reader_pool = _open_reader_chunk()
    reader_pool.mark_running(1)
    (timer_id,) = driver.state.timers
    driver.handle(TimedOut(timer_id))
    future, task, args = reader_pool.held[1]
    future.set_result(task(*args))
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.TIMED_OUT
    assert driver.reader.requests == []


def test_a_page_returned_after_the_timeout_is_kept_and_not_dispatched() -> None:
    holder: dict[str, EngineDriver] = {}

    def read(request: dict[str, Any]) -> DistributedMapCallResult:
        holder["driver"].clock.advance(10)
        return DistributedMapCallSucceeded('{"items":["1"]}')

    driver = EngineDriver(
        options(source=reader_source(), timeout=5), reader=FakeFunction(read)
    )
    holder["driver"] = driver
    outcome = driver.run_until_closed()

    # A stopped reader keeps its pages.
    assert outcome.status is OperationStatus.TIMED_OUT
    assert outcome.details.read_count == 1
    assert driver.processor.requests == []


@pytest.mark.parametrize(
    ("reader_preflight", "message"),
    [
        (
            FunctionPreflight.NOT_INVOCABLE,
            READER_INVOKE_PREFIX + "ResourceNotFoundException: Function not found: "
            "arn:aws:lambda:us-east-1:123456789012:function:reader",
        ),
        (
            FunctionPreflight.DURABLE,
            READER_INVOKE_PREFIX + "InvalidParameterValueException: You cannot invoke "
            "a durable function using an unqualified ARN.",
        ),
    ],
)
def test_a_missing_or_durable_reader_fails_before_any_page_call(
    reader_preflight: FunctionPreflight, message: str
) -> None:
    outcome, driver = _reader_run(
        pages({"items": []}), reader_preflight=reader_preflight
    )

    assert outcome.details.error == _source_failed(message)
    assert driver.reader.requests == []


def test_a_failing_processor_wins_over_a_failing_reader() -> None:
    outcome, _ = _reader_run(
        pages({"items": []}),
        preflight=FunctionPreflight.NOT_INVOCABLE,
        reader_preflight=FunctionPreflight.NOT_INVOCABLE,
    )

    assert error_type(outcome) == "ProcessorInvocationFailed"


def test_a_chunk_done_with_an_unknown_activity_id_changes_nothing() -> None:
    driver, _ = _open_reader_chunk()
    driver.handle(ChunkDone("unknown", TerminalCause(SOURCE_FAILED_REASON, "x")))

    assert driver.state.chunk is not None
    assert not driver.state.stopping


def test_a_raising_read_chunk_fails_the_run_internal_error(
    caplog: pytest.LogCaptureFixture,
) -> None:
    def read(request: dict[str, Any]) -> DistributedMapCallResult:
        msg = "reader bug"
        raise RuntimeError(msg)

    with caplog.at_level(logging.ERROR, logger=ENGINE_LOGGER):
        outcome, _ = _reader_run(read)

    assert outcome.details.error == ErrorObject(
        message=INTERNAL_ERROR_MESSAGE,
        type="InternalError",
        data=None,
        stack_trace=None,
    )
    (record,) = _errors_logged(caplog)
    assert record.getMessage() == f"Distributed map run {RUN_ARN} chunk failed"
    assert record.exc_info is not None
    assert str(record.exc_info[1]) == "reader bug"


def test_reader_progress_while_every_processor_thread_is_busy() -> None:
    release = threading.Event()
    processor_pool = DaemonThreadPool(max_workers=1)
    reader_pool = DaemonThreadPool(max_workers=1)

    def process(request: dict[str, Any]) -> DistributedMapCallResult:
        release.wait(10)
        return DistributedMapCallSucceeded(None)

    driver = EngineDriver(
        options(source=reader_source(), timeout=3600),
        processor=FakeFunction(process),
        # The first page fills a chunk with 200 batches, so a second chunk reads.
        reader=FakeFunction(
            pages({"items": ["1"] * 200, "nextState": "a"}, {"items": ["2"]})
        ),
        reader_pool=reader_pool,
        processor_pool=processor_pool,
        wait_for_threads=True,
    )
    try:
        driver.start()
        for _ in range(MAX_STEPS):
            if _chunk_dones(driver) >= 2:
                break
            assert driver.step()
        else:
            pytest.fail(
                f"two ChunkDone events were not handled within {MAX_STEPS} steps"
            )
        # The second chunk applied while the one processor thread is held.
        assert not release.is_set()
        assert driver.state.items_read == 201
        release.set()
        outcome = driver.run_until_closed()
    finally:
        release.set()
        processor_pool.shutdown(wait=True)
        reader_pool.shutdown(wait=True)

    assert outcome.status is OperationStatus.SUCCEEDED
    assert outcome.details.success_count == 201


def test_retry_times_are_whole_seconds() -> None:
    holder: dict[str, EngineDriver] = {}
    invoked_at: list[float] = []

    def respond(request: dict[str, Any]) -> DistributedMapCallResult:
        invoked_at.append(holder["driver"].clock.elapsed)
        holder["driver"].clock.advance(0.9)
        if len(invoked_at) == 1:
            return DistributedMapCallFunctionError(BOOM)
        return DistributedMapCallSucceeded(None)

    driver = EngineDriver(options(["a"]), processor=FakeFunction(respond))
    holder["driver"] = driver
    outcome = driver.run_until_closed()

    # A failure at 0.9 s counts as 0 s, so the 2 s backoff makes it ready at 2 s.
    assert invoked_at == [0.0, 2.0]
    assert outcome.details.success_count == 1


# endregion


# region Durable processors

DURABLE = FunctionPreflight.DURABLE
CHILD_FAILED = ErrorObject(
    message="child failed", type="ChildError", data="d", stack_trace=["s"]
)
NOT_FOUND_ERROR = ErrorObject(
    message="Function not found: arn:aws:lambda:us-east-1:123456789012:function:processor",
    type="ResourceNotFoundException",
    data=None,
    stack_trace=None,
)
REPLACED_ERROR = ErrorObject(
    message="The processor function was deleted and recreated after the distributed map run started.",
    type="ProcessorFunctionReplaced",
    data=None,
    stack_trace=None,
)
NOT_DURABLE_ERROR = ErrorObject(
    message="The processor reference resolves to a function version that is not durable.",
    type="ProcessorNotDurable",
    data=None,
    stack_trace=None,
)


def _expected_child_name(prefix: str, run_id: str, batch: int, attempt: int) -> str:
    import hashlib

    digest = hashlib.sha256(f"{run_id}/{batch}/{attempt}".encode()).hexdigest()
    return f"{prefix}_{digest[:27]}"


def _settle(driver: EngineDriver) -> None:
    """Run every posted event, but fire no timer."""
    for _ in range(MAX_STEPS):
        if not driver.step_event():
            return
    pytest.fail(f"events remained after {MAX_STEPS} steps")


def _durable(opts: Any, **kwargs: Any) -> EngineDriver:
    driver = EngineDriver(opts, preflight=DURABLE, **kwargs)
    driver.start()
    _settle(driver)
    return driver


def _fakes(driver: EngineDriver) -> FakeFunctions:
    assert isinstance(driver.functions, FakeFunctions)
    return driver.functions


def _batch_resolutions(driver: EngineDriver, *resolutions: Any) -> None:
    """Answer each per-batch ``resolve`` in turn, after preflight's own call."""
    functions = _fakes(driver)
    remaining = list(resolutions)
    original = functions.resolve

    def resolve(target: Any) -> Any:
        if functions.resolve_calls == 0:
            return original(target)
        functions.resolve_calls += 1
        return remaining.pop(0)

    functions.resolve = resolve  # type: ignore[method-assign]


def test_durable_processor_starts_one_child_per_batch() -> None:
    driver = _durable(options(["a", "b", "c"], max_concurrency=3, batch_size=2))

    starts = driver.children.starts
    assert [(s.batch, s.attempt) for s in starts] == [(0, 1), (1, 1)]
    assert [s.execution_name for s in starts] == [
        _expected_child_name("abc", "abc", 0, 1),
        _expected_child_name("abc", "abc", 1, 1),
    ]
    # The child input is the plain processor payload.
    assert [
        [r["itemId"] for r in json.loads(s.payload)["records"]] for s in starts
    ] == [["item-0", "item-1"], ["item-2"]]
    assert all(json.loads(s.payload)["distributedMapRunArn"] == RUN_ARN for s in starts)
    assert all(s.target.name == "processor" for s in starts)
    assert all(s.account_id == "123456789012" for s in starts)
    assert all(s.config is _fakes(driver).resolved.config for s in starts)
    assert driver.processor.requests == []
    assert not driver.state.closed


def test_durable_child_name_uses_the_name_prefix() -> None:
    driver = _durable(options(["a"], name_prefix="orders"))

    (start,) = driver.children.starts
    assert start.execution_name == _expected_child_name("orders", "abc", 0, 1)


def test_durable_child_success_reads_its_output_as_a_processor_response() -> None:
    driver = _durable(
        options(
            ["a", "b"],
            max_concurrency=2,
            response_types=OUTCOMES,
            inline_results=True,
            max_retry_attempts=0,
            completion=NO_FAILURE_LIMIT,
        )
    )
    driver.children.complete(
        "child-0",
        "SUCCEEDED",
        json.dumps({"batchItemResults": [{"itemIdentifier": "item-0", "output": "A"}]}),
    )
    # An item the batch does not hold makes the report invalid.
    driver.children.complete(
        "child-1",
        "SUCCEEDED",
        json.dumps({"batchItemFailures": [{"itemIdentifier": "item-9"}]}),
    )
    outcome = driver.run_until_closed()

    assert outcome.details.results == [
        DistributedMapResultItem(
            item_id="item-0", status=DistributedMapItemStatus.SUCCEEDED, output="A"
        ),
        DistributedMapResultItem(
            item_id="item-1",
            status=DistributedMapItemStatus.FAILED,
            error=INVALID_PROCESSOR_RESPONSE_ERROR,
        ),
    ]


@pytest.mark.parametrize("status", ["FAILED", "TIMED_OUT"])
def test_failed_or_timed_out_child_is_a_function_error_and_retried(status: str) -> None:
    driver = _durable(
        options(
            ["a", "b"],
            max_concurrency=2,
            max_retry_attempts=1,
            completion=NO_FAILURE_LIMIT,
        )
    )
    driver.children.complete("child-0", "SUCCEEDED")
    driver.children.complete("child-1", status, error=CHILD_FAILED)
    _settle(driver)
    assert driver.state.retries
    _step_until(driver, RetryDue)
    _settle(driver)

    # The retry starts a third child for the same batch, attempt 2.
    assert [(s.batch, s.attempt) for s in driver.children.starts] == [
        (0, 1),
        (1, 1),
        (1, 2),
    ]
    assert driver.state.failed == 0
    driver.children.complete("child-2", status, error=CHILD_FAILED)
    outcome = driver.run_until_closed()

    assert outcome.details.failure_count == 1
    assert len(driver.children.starts) == 3


def test_failed_child_error_reaches_the_item_whole() -> None:
    driver = _durable(
        options(
            ["a"],
            max_retry_attempts=0,
            completion=NO_FAILURE_LIMIT,
            inline_results=True,
        )
    )
    driver.children.complete("child-0", "FAILED", error=CHILD_FAILED)
    outcome = driver.run_until_closed()

    (result,) = outcome.details.results or []
    assert result.error == CHILD_FAILED


@pytest.mark.parametrize("error", [CHILD_FAILED, None])
def test_stopped_child_fails_its_items_and_is_not_retried(
    error: ErrorObject | None,
) -> None:
    driver = _durable(
        options(
            ["a", "b"], batch_size=2, completion=NO_FAILURE_LIMIT, inline_results=True
        )
    )
    driver.children.complete("child-0", "STOPPED", error=error)
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.SUCCEEDED
    assert outcome.details.failure_count == 2
    assert len(driver.children.starts) == 1
    assert [r.error for r in outcome.details.results or []] == [error, error]


def test_durable_batch_holds_its_slot_until_its_child_ends() -> None:
    driver = _durable(options(["a", "b"], max_concurrency=1))

    assert len(driver.children.starts) == 1
    assert len(driver.state.in_flight) == 1
    assert not driver.state.groups
    driver.children.complete("child-0", "SUCCEEDED")
    _settle(driver)
    # The next batch, started by a later schedule call, is batch 1.
    assert [s.batch for s in driver.children.starts] == [0, 1]
    driver.children.complete("child-1", "SUCCEEDED")
    outcome = driver.run_until_closed()
    assert outcome.details.success_count == 2


def test_durable_batch_done_for_an_inactive_batch_attempt_is_dropped() -> None:
    from aws_durable_execution_sdk_python_testing.dmap.events import (
        DurableBatchDone,
    )

    driver = _durable(options(["a"]))
    driver.handle(DurableBatchDone(0, 2, "SUCCEEDED", None, None))
    driver.handle(DurableBatchDone(1, 1, "SUCCEEDED", None, None))

    assert driver.state.succeeded == 0
    assert len(driver.state.in_flight) == 1


def test_durable_batch_whose_child_was_not_launched_returns_no_result() -> None:
    from types import SimpleNamespace

    from aws_durable_execution_sdk_python_testing.dmap.activities import (
        DurableGroupCall,
        GroupCall,
        call_group,
    )
    from aws_durable_execution_sdk_python_testing.dmap.invoker import (
        ResolvedFunction,
    )
    from aws_durable_execution_sdk_python_testing.dmap.state import BatchAttempt
    from aws_durable_execution_sdk_python_testing.function_targets import (
        FunctionConfig,
    )

    recorded = ResolvedFunction(FunctionConfig(is_durable=True), object())
    call = GroupCall(
        functions=SimpleNamespace(resolve=lambda target: recorded),  # type: ignore[arg-type]
        processor_name="processor",
        run_arn=RUN_ARN,
        account_id="123456789012",
        region="us-east-1",
        parent_execution_arn="parent",
        response_types=None,
        retain_output=False,
        durable=DurableGroupCall(
            recorded=recorded,
            run_id="abc",
            name_prefix=None,
            start_child=lambda _: None,
        ),
    )
    attempt = BatchAttempt(items=[SourceItem(0, "1")], ready_at=START)

    outcomes: list[dict[str, Any]] = []
    collector = call_group(call, [attempt], InlineExecutor(), outcomes.append)

    # start_child returns None only after the run or the runner closed.
    assert collector.outcomes == {attempt.attempt_id: None}
    assert outcomes == [{attempt.attempt_id: None}]


def test_durable_group_whose_batches_all_fail_preflight_applies_them_together() -> None:
    driver = EngineDriver(
        options(["a", "b", "c"], max_concurrency=3), preflight=DURABLE
    )
    _batch_resolutions(driver, None, None, None)
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.FAILED
    assert error_type(outcome) == "FailureToleranceExceeded"
    # One GroupDone applied all three failures before the threshold check.
    assert len([e for e in driver.handled if isinstance(e, GroupDone)]) == 1
    assert outcome.details.failure_count == 3
    assert driver.children.starts == []


def test_durable_group_applies_a_failed_start_and_keeps_started_batches() -> None:
    driver = EngineDriver(
        options(["a", "b", "c"], max_concurrency=3, completion=NO_FAILURE_LIMIT),
        preflight=DURABLE,
    )
    resolved = _fakes(driver).resolved
    _batch_resolutions(driver, resolved, None, resolved)
    driver.start()
    _settle(driver)

    assert driver.state.failed == 1
    assert [s.batch for s in driver.children.starts] == [0, 2]
    assert sorted(a.batch_seq for a in driver.state.in_flight.values()) == [0, 2]
    assert not driver.state.groups
    driver.children.complete("child-0", "SUCCEEDED")
    driver.children.complete("child-1", "SUCCEEDED")
    outcome = driver.run_until_closed()
    assert (outcome.details.success_count, outcome.details.failure_count) == (2, 1)


def test_child_that_ends_before_its_group_done_is_applied_once() -> None:
    pool = HeldExecutor()
    driver = _durable(options(["a", "b"], max_concurrency=2), processor_pool=pool)
    pool.run(0)
    driver.children.complete("child-0", "SUCCEEDED")
    _settle(driver)
    assert driver.state.succeeded == 1
    pool.run(1)
    _settle(driver)

    # The group's later "child started" for batch 0 is ignored.
    assert driver.state.succeeded == 1
    assert [a.batch_seq for a in driver.state.in_flight.values()] == [1]
    driver.children.complete("child-1", "SUCCEEDED")
    outcome = driver.run_until_closed()
    assert outcome.details.success_count == 2


def test_a_durable_run_closes_batches_at_the_1_mib_request_target() -> None:
    items = ["x" * 300_000 for _ in range(4)]
    _, plain = _run(options(items, batch_size=10))
    durable = _durable(options(items, batch_size=10))

    # Four 300,000-byte items fit one 6 MiB request, but not one 1 MiB request.
    assert plain.processor.item_ids == [["item-0", "item-1", "item-2", "item-3"]]
    assert [
        [r["itemId"] for r in json.loads(s.payload)["records"]]
        for s in durable.children.starts
    ] == [["item-0", "item-1", "item-2"]]
    durable.children.complete("child-0", "SUCCEEDED")
    _settle(durable)
    assert [
        [r["itemId"] for r in json.loads(s.payload)["records"]]
        for s in durable.children.starts
    ] == [["item-0", "item-1", "item-2"], ["item-3"]]


def test_a_durable_run_with_a_reader_closes_batches_at_the_1_mib_target() -> None:
    driver = EngineDriver(
        options(source=reader_source(), batch_size=10, max_concurrency=2),
        preflight=DURABLE,
        reader=FakeFunction(pages({"items": ["x" * 300_000] * 4})),
    )
    driver.start()
    _settle(driver)

    assert [
        [r["itemId"] for r in json.loads(s.payload)["records"]]
        for s in driver.children.starts
    ] == [["item-0", "item-1", "item-2"], ["item-3"]]


def test_one_durable_item_over_the_1_mib_request_target_forms_one_batch() -> None:
    # The item is within the 1,048,576-byte item limit. Its request is not.
    driver = _durable(options(["x" * 1_048_576], batch_size=10))

    (start,) = driver.children.starts
    assert len(start.payload.encode()) > 1_048_576
    assert [r["itemId"] for r in json.loads(start.payload)["records"]] == ["item-0"]


def test_per_batch_preflight_resolves_once_per_batch() -> None:
    driver = _durable(options(["a", "b", "c"], max_concurrency=3))

    # One call at run preflight, then one per batch.
    assert _fakes(driver).resolve_calls == 4


def test_per_batch_not_found_names_the_account_and_region_of_the_target() -> None:
    opts = options(["a"], completion=NO_FAILURE_LIMIT, inline_results=True)
    opts = dataclasses.replace(
        opts,
        processor=dataclasses.replace(
            opts.processor,
            function_name="arn:aws:lambda:eu-west-1:111122223333:function:processor:prod",
        ),
    )
    driver = EngineDriver(opts, preflight=DURABLE)
    _batch_resolutions(driver, None)
    outcome = driver.run_until_closed()

    (result,) = outcome.details.results or []
    assert result.error is not None
    assert result.error.message == (
        "Function not found: arn:aws:lambda:eu-west-1:111122223333:function:processor:prod"
    )


@pytest.mark.parametrize(
    ("resolution", "expected"),
    [
        ("missing", NOT_FOUND_ERROR),
        ("plain", NOT_DURABLE_ERROR),
        ("replaced", REPLACED_ERROR),
    ],
)
def test_per_batch_preflight_failure_is_customer_terminal(
    resolution: str, expected: ErrorObject
) -> None:
    from aws_durable_execution_sdk_python_testing.dmap.invoker import (
        ResolvedFunction,
    )
    from aws_durable_execution_sdk_python_testing.function_targets import (
        FunctionConfig,
    )

    driver = EngineDriver(
        options(
            ["a"],
            max_retry_attempts=2,
            completion=NO_FAILURE_LIMIT,
            inline_results=True,
        ),
        preflight=DURABLE,
    )
    recorded = _fakes(driver).resolved
    answer = {
        "missing": None,
        "plain": ResolvedFunction(FunctionConfig(is_durable=False), recorded.identity),
        "replaced": ResolvedFunction(FunctionConfig(is_durable=True), object()),
    }[resolution]
    _batch_resolutions(driver, answer)
    outcome = driver.run_until_closed()

    (result,) = outcome.details.results or []
    assert result.error == expected
    assert outcome.details.failure_count == 1
    assert driver.children.starts == []
    # The failure is not retried. The function is resolved once for the run
    # and once for the batch.
    assert _fakes(driver).resolve_calls == 2


def test_durable_processor_logs_no_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.WARNING, logger=ENGINE_LOGGER):
        _durable(options(["a"]))

    assert [r for r in caplog.records if r.name == ENGINE_LOGGER] == []


def _three_durable_batches_stopped() -> EngineDriver:
    """A STOPPED run with three durable batches of two items each in flight."""
    driver = _durable(
        options(
            ["a", "b", "c", "d", "e", "f"],
            max_concurrency=3,
            batch_size=2,
            inline_results=True,
        )
    )
    assert len(driver.state.in_flight) == 3
    driver.handle(ParentEnded())
    return driver


def _close_drain_window_with_children(driver: EngineDriver) -> None:
    """Fire the drain timer. The run stops its children and stays open."""
    _step_until(driver, DrainOver)
    _settle(driver)


def test_drain_window_close_stops_each_child_once_and_waits_for_all() -> None:
    driver = _three_durable_batches_stopped()
    failed_before = driver.state.failed
    _close_drain_window_with_children(driver)

    assert sorted(driver.children.stops) == [
        (f"child-{i}", ITEM_STOPPED_ERROR) for i in range(3)
    ]
    # A stop keeps the links and the attempts.
    assert sorted(driver.children.links) == ["child-0", "child-1", "child-2"]
    assert len(driver.state.in_flight) == 3
    assert driver.state.children_stopped
    assert not driver.state.closed
    # A second StopInFlightWork changes nothing.
    counts = (
        driver.state.failed,
        list(driver.state.results),
        dict(driver.children.links),
        len(driver.state.in_flight),
    )
    driver.engine._stop_in_flight_work()  # noqa: SLF001
    assert (
        driver.state.failed,
        driver.state.results,
        driver.children.links,
        len(driver.state.in_flight),
    ) == counts
    for i in range(3):
        assert not driver.state.closed
        driver.children.complete(f"child-{i}", "STOPPED", error=ITEM_STOPPED_ERROR)
        _settle(driver)

    assert driver.state.closed
    outcome = driver.built[0]
    assert outcome.status is OperationStatus.STOPPED
    assert outcome.details.failure_count == failed_before + 6
    results = outcome.details.results or []
    assert len(results) == 6
    assert all(r.error == ITEM_STOPPED_ERROR for r in results)
    assert driver.state.stop_failed_item
    assert len(driver.children.stops) == 3


def test_a_child_stopped_before_the_drain_window_closes_fails_no_item_for_the_stop() -> (
    None
):
    driver = _durable(options(["a", "b"], batch_size=2, completion=NO_FAILURE_LIMIT))
    driver.handle(ParentEnded())
    driver.children.complete("child-0", "STOPPED", error=ITEM_STOPPED_ERROR)
    _settle(driver)

    assert not driver.state.stop_failed_item
    assert driver.state.closed
    # The stop changed no item's outcome, so the run succeeds.
    assert driver.built[0].status is OperationStatus.SUCCEEDED
    assert driver.built[0].details.failure_count == 2


def test_a_child_that_ends_before_its_stop_applies_keeps_its_outcome() -> None:
    driver = _three_durable_batches_stopped()
    failed_before = driver.state.failed
    _close_drain_window_with_children(driver)
    # child-0's handler returned before its stop applied.
    driver.children.complete("child-0", "SUCCEEDED")
    driver.children.complete("child-1", "STOPPED", error=ITEM_STOPPED_ERROR)
    driver.children.complete("child-2", "STOPPED", error=ITEM_STOPPED_ERROR)
    _settle(driver)

    assert driver.state.closed
    outcome = driver.built[0]
    assert outcome.details.success_count == 2
    assert outcome.details.failure_count == failed_before + 4
    assert [r.status for r in outcome.details.results or []] == [
        DistributedMapItemStatus.SUCCEEDED,
        DistributedMapItemStatus.SUCCEEDED,
        DistributedMapItemStatus.FAILED,
        DistributedMapItemStatus.FAILED,
        DistributedMapItemStatus.FAILED,
        DistributedMapItemStatus.FAILED,
    ]


def test_child_completion_timer_fails_the_waiting_child_and_closes_the_run() -> None:
    from aws_durable_execution_sdk_python_testing.dmap.events import (
        ChildCompletionTimedOut,
    )

    driver = _three_durable_batches_stopped()
    _close_drain_window_with_children(driver)
    driver.children.complete("child-0", "STOPPED", error=ITEM_STOPPED_ERROR)
    driver.children.complete("child-1", "STOPPED", error=ITEM_STOPPED_ERROR)
    _settle(driver)
    assert not driver.state.closed
    assert driver.state.failed == 4
    # A stale timer id changes nothing.
    driver.handle(ChildCompletionTimedOut("stale"))
    assert (driver.state.failed, driver.state.closed) == (4, False)
    assert list(driver.children.links) == ["child-2"]
    # The real 60-second timer, armed when the stops were submitted.
    timer = driver.state.timers[driver.state.child_completion_timer_id or ""]
    assert timer.due == DRAIN_WINDOW_SECONDS + 60  # type: ignore[attr-defined]
    removes: list[bool] = []
    remove = driver.children.remove

    def record_remove() -> list[str]:
        removes.append(driver.state.closed)
        return remove()

    driver.children.remove = record_remove  # type: ignore[method-assign]
    _step_until(driver, ChildCompletionTimedOut)

    assert driver.state.closed
    assert driver.children.links == {}
    # The rule removes the links before Close does.
    assert removes == [False, True]
    outcome = driver.built[0]
    assert outcome.details.failure_count == 6
    assert [r.error for r in outcome.details.results or []][4:] == [
        ITEM_STOPPED_ERROR,
        ITEM_STOPPED_ERROR,
    ]
    # The waiting child's later completion posts nothing.
    driver.children.complete("child-2", "SUCCEEDED")
    _settle(driver)
    assert driver.built[0].details.failure_count == 6
    assert len(driver.built) == 1


def test_drain_window_close_lets_running_durable_tasks_finish_their_group() -> None:
    pool = HeldExecutor()
    driver = _durable(
        options(["a", "b"], max_concurrency=2, inline_results=True),
        processor_pool=pool,
    )
    pool.mark_running(0)
    driver.handle(ParentEnded())
    _step_until(driver, DrainOver)
    _settle(driver)

    # The unstarted task was cancelled. The group waits for the running one.
    assert pool.held[1][0].cancelled()
    assert len(driver.state.groups) == 1
    assert driver.children.stops == []
    assert not driver.state.closed
    pool.finish(0)
    _settle(driver)

    # The group applied. Batch 0 started its child, and batch 1 did not start.
    assert not driver.state.groups
    assert [a.batch_seq for a in driver.state.in_flight.values()] == [0]
    assert driver.state.retries == []
    assert driver.children.stops == [("child-0", ITEM_STOPPED_ERROR)]
    driver.children.complete("child-0", "STOPPED", error=ITEM_STOPPED_ERROR)
    _settle(driver)

    outcome = driver.built[0]
    assert outcome.status is OperationStatus.STOPPED
    # A not-started first attempt leaves its items with no outcome.
    assert (outcome.details.success_count, outcome.details.failure_count) == (0, 1)
    assert [r.item_id for r in outcome.details.results or []] == ["item-0"]


def test_a_not_started_retry_fails_with_its_earlier_errors_at_drain_close() -> None:
    pool = HeldExecutor()
    driver = _durable(
        options(
            ["a"],
            max_retry_attempts=1,
            inline_results=True,
            completion=NO_FAILURE_LIMIT,
        ),
        processor_pool=pool,
    )
    pool.run(0)
    _settle(driver)
    driver.children.complete("child-0", "FAILED", error=CHILD_FAILED)
    _step_until(driver, RetryDue)
    _settle(driver)
    # The retry's batch task waits in the pool.
    assert len(pool.held) == 2
    driver.handle(ParentEnded())
    _step_until(driver, DrainOver)
    _settle(driver)

    assert pool.held[1][0].cancelled()
    assert driver.state.closed
    outcome = driver.built[0]
    assert outcome.status is OperationStatus.STOPPED
    (result,) = outcome.details.results or []
    assert result.error == CHILD_FAILED
    assert len(driver.children.starts) == 1


def test_stop_in_flight_work_does_not_fail_an_applied_child_of_an_open_group_again() -> (
    None
):
    pool = HeldExecutor()
    driver = _durable(
        options(["a", "b"], max_concurrency=2, inline_results=True),
        processor_pool=pool,
    )
    pool.run(0)
    driver.children.complete("child-0", "SUCCEEDED")
    _settle(driver)
    pool.mark_running(1)
    driver.handle(ParentEnded())
    _step_until(driver, DrainOver)
    pool.finish(1)
    _settle(driver)
    driver.children.complete("child-1", "STOPPED", error=ITEM_STOPPED_ERROR)
    _settle(driver)

    # Batch 0 succeeded through its child. Only batch 1's child was stopped.
    outcome = driver.built[0]
    assert (outcome.details.success_count, outcome.details.failure_count) == (1, 1)
    assert driver.children.stops == [("child-1", ITEM_STOPPED_ERROR)]


def test_a_raising_rule_with_a_durable_child_in_flight_stops_the_child_once() -> None:
    driver = _durable(options(["a"], inline_results=True))
    before_close: list[Any] = []
    close = driver.engine._close  # noqa: SLF001

    def record_close(status: Any) -> None:
        before_close.append(
            (
                dict(driver.state.in_flight),
                driver.state.failed,
                [entry for _, entry in driver.state.results],
                list(driver.children.stops),
            )
        )
        close(status)

    driver.engine._close = record_close  # type: ignore[method-assign]  # noqa: SLF001
    driver.handle(object())  # type: ignore[arg-type]

    ((in_flight, failed, results, stops),) = before_close
    assert in_flight == {}
    assert failed == 1
    assert [r.error for r in results] == [ITEM_STOPPED_ERROR]
    # Close stops the linked child.
    assert stops == []
    assert driver.children.stops == [("child-0", ITEM_STOPPED_ERROR)]
    assert driver.state.closed
    assert driver.built[0].status is OperationStatus.FAILED
    assert error_type(driver.built[0]) == "InternalError"
    outcome = driver.built[0]
    # A late child completion changes nothing.
    driver.children.complete("child-0", "SUCCEEDED")
    _settle(driver)
    assert driver.state.failed == 1
    assert [entry.error for _, entry in driver.state.results] == [ITEM_STOPPED_ERROR]
    assert driver.built == [outcome]


# endregion


# region Run identity


def test_start_failure_has_no_run_and_a_request_id() -> None:
    outcome = DistributedMapRunOutcome.start_failure()

    assert outcome.status is OperationStatus.FAILED
    assert outcome.details.distributed_map_run_arn is None
    assert outcome.details.error is not None
    assert outcome.details.error.type == "InternalError"
    assert outcome.details.error.message is not None
    assert outcome.details.error.message.startswith(
        f"{INTERNAL_ERROR_MESSAGE} (RequestId: "
    )


def _map_run(run_id: str | None = None) -> DistributedMapRun:
    def create() -> DistributedMapRun:
        return DistributedMapRun.create(
            execution_arn="local-arn",
            parent_arn="arn-parent",
            account_id="123456789012",
            started_at=START,
        )

    if run_id is None:
        return create()
    with patch.object(DistributedMapRun, "new_run_id", return_value=run_id):
        return create()


def test_run_id_is_24_lowercase_alphanumerics() -> None:
    run_id = DistributedMapRun.new_run_id()

    assert len(run_id) == DISTRIBUTED_MAP_RUN_ID_LENGTH == 24
    assert run_id.isalnum() and run_id == run_id.lower()
    assert DistributedMapRun.new_run_id() != run_id


def test_run_arn_appends_the_run_id_to_the_parent_arn() -> None:
    assert _map_run("abc123").run_arn == "arn-parent/distributed-map-run/abc123"
    assert _map_run("abc123").run_id == "abc123"


def test_create_keeps_the_parent_identity() -> None:
    run = _map_run("abc")

    assert run.execution_arn == "local-arn"
    assert run.account_id == "123456789012"


# endregion


# region Run registry


class _Engine:
    def __init__(self) -> None:
        self.events: list[Any] = []
        self.ran = threading.Event()
        self.passes: list[list[Any]] = []
        self.point = 0.0

    def run_point(self) -> float:
        return self.point

    def handle(self, entries: list[Any]) -> None:
        self.passes.append(list(entries))
        self.events.extend(entry.event for entry in entries)
        self.ran.set()


def test_runs_start_posts_no_event_on_a_named_lane() -> None:
    from aws_durable_execution_sdk_python_testing.dmap.events import Start
    from aws_durable_execution_sdk_python_testing.dmap.registry import (
        DistributedMapRuns,
    )

    runs = DistributedMapRuns()
    engine = _Engine()
    try:
        assert runs.start("parent", "r1", engine)  # type: ignore[arg-type]
        lane = runs._runs[("parent", "r1")].lane  # noqa: SLF001
        assert lane._thread.name == "durable-distributed-map-r1"  # noqa: SLF001
        # The executor posts the first event.
        runs.post("parent", "r1", Start())
        assert engine.ran.wait(5)
    finally:
        runs.shutdown()
    assert engine.events == [Start()]


def test_a_post_for_an_unknown_run_never_calls_handle() -> None:
    from aws_durable_execution_sdk_python_testing.dmap.registry import (
        DistributedMapRuns,
    )

    # Runs are keyed by the parent's local execution ARN, so the
    # durable-execution-format ARN of the same parent finds no run.
    local_arn = "3f1c2a7e-0000-4000-8000-000000000000/inv-1"
    durable_arn = (
        "arn:aws:lambda:us-east-1:123456789012:function:parent:$LATEST"
        "/durable-execution/e/inv-1"
    )
    runs = DistributedMapRuns()
    engine = _Engine()
    try:
        runs.start(local_arn, "r1", engine)  # type: ignore[arg-type]

        runs.post(durable_arn, "r1", "durable")  # type: ignore[arg-type]
        runs.post_to_parent(durable_arn, "ended")  # type: ignore[arg-type]
        runs.post(local_arn, "r2", "unknown run id")  # type: ignore[arg-type]
        runs.post(local_arn, "r1", "known")  # type: ignore[arg-type]
        assert engine.ran.wait(5)
    finally:
        runs.shutdown()

    assert engine.events == ["known"]


def test_runs_start_after_shutdown_creates_no_lane() -> None:
    from aws_durable_execution_sdk_python_testing.dmap.registry import (
        DistributedMapRuns,
    )

    runs = DistributedMapRuns()
    runs.shutdown()
    engine = _Engine()

    assert runs.start("parent", "r1", engine) is False  # type: ignore[arg-type]
    assert runs._runs == {}  # noqa: SLF001
    assert engine.events == []


def test_a_post_to_a_removed_or_stopped_run_is_dropped() -> None:
    from aws_durable_execution_sdk_python_testing.dmap.registry import (
        DistributedMapRuns,
    )

    runs = DistributedMapRuns()
    engine = _Engine()
    runs.start("parent", "r1", engine)  # type: ignore[arg-type]
    lane = runs._runs[("parent", "r1")].lane  # noqa: SLF001
    try:
        runs.post("parent", "r1", "first")  # type: ignore[arg-type]
        assert engine.ran.wait(5)
        lane.stop()
        runs.post("parent", "r1", "late")  # type: ignore[arg-type]
        runs.remove("parent", "r1")
        runs.post("parent", "r1", "later")  # type: ignore[arg-type]
        runs.post("other", "r9", "unknown")  # type: ignore[arg-type]
    finally:
        runs.shutdown()
        lane.stop()
        lane._thread.join(5)  # noqa: SLF001

    assert engine.events == ["first"]


def test_post_to_parent_reaches_every_run_of_that_parent() -> None:
    from aws_durable_execution_sdk_python_testing.dmap.events import ParentEnded
    from aws_durable_execution_sdk_python_testing.dmap.registry import (
        DistributedMapRuns,
    )

    runs = DistributedMapRuns()
    first, second, other = _Engine(), _Engine(), _Engine()
    try:
        runs.start("parent", "r1", first)  # type: ignore[arg-type]
        runs.start("parent", "r2", second)  # type: ignore[arg-type]
        runs.start("other", "r3", other)  # type: ignore[arg-type]
        runs.post_to_parent("parent", ParentEnded())
        assert first.ran.wait(5)
        assert second.ran.wait(5)
    finally:
        runs.shutdown()

    assert first.events == [ParentEnded()]
    assert second.events == [ParentEnded()]
    assert other.events == []


def _runs_with_child() -> tuple[Any, _Engine]:
    from aws_durable_execution_sdk_python_testing.dmap.registry import (
        DistributedMapRuns,
    )

    runs = DistributedMapRuns()
    engine = _Engine()
    runs.start("parent", "r1", engine)  # type: ignore[arg-type]
    assert runs.register_child("child", "parent", "r1", 3, 2)
    return runs, engine


def _wait_for_events(engine: _Engine, count: int) -> None:
    deadline = time.monotonic() + 5
    while len(engine.events) < count and time.monotonic() < deadline:
        time.sleep(0.01)


def test_complete_child_removes_the_link_and_posts_durable_batch_done() -> None:
    from aws_durable_execution_sdk_python_testing.dmap.events import (
        DurableBatchDone,
    )

    runs, engine = _runs_with_child()
    try:
        assert runs.is_child("child")
        assert runs.complete_child("child", "SUCCEEDED", "out", None)
        assert not runs.is_child("child")
        _wait_for_events(engine, 1)

        assert engine.events == [DurableBatchDone(3, 2, "SUCCEEDED", "out", None)]
        # A later completion finds no link and posts nothing.
        assert runs.complete_child("child", "SUCCEEDED", "out", None) is False
    finally:
        runs.shutdown()
    assert len(engine.events) == 1


def test_a_run_close_removes_its_child_links() -> None:
    runs, engine = _runs_with_child()
    lane = runs._runs[("parent", "r1")].lane  # noqa: SLF001
    try:
        runs.register_child("other-run-child", "parent", "r1", 4, 1)

        assert sorted(runs.remove("parent", "r1")) == ["child", "other-run-child"]
        assert runs.complete_child("child", "SUCCEEDED", None, None) is False
        assert runs.register_child("late", "parent", "r1", 5, 1) is False
        assert engine.events == []
    finally:
        runs.shutdown()
        lane.stop()
        lane._thread.join(5)  # noqa: SLF001


def test_remove_run_children_removes_only_that_runs_links() -> None:
    runs, _ = _runs_with_child()
    try:
        runs.start("parent", "r2", _Engine())  # type: ignore[arg-type]
        runs.register_child("r2-child", "parent", "r2", 0, 1)

        assert runs.remove_run_children("parent", "r1") == ["child"]
        assert runs.remove_run_children("parent", "r1") == []
        assert runs._links == {"r2-child": ("parent", "r2", 0, 1)}  # noqa: SLF001
    finally:
        runs.shutdown()


def test_run_children_returns_one_runs_children_and_keeps_the_links() -> None:
    from aws_durable_execution_sdk_python_testing.dmap.events import (
        DurableBatchDone,
    )

    runs, engine = _runs_with_child()
    try:
        runs.start("parent", "r2", _Engine())  # type: ignore[arg-type]
        runs.register_child("r2-child", "parent", "r2", 0, 1)

        assert runs.run_children("parent", "r1") == ["child"]
        assert runs.run_children("parent", "r1") == ["child"]
        # The link stays, so the child's completion still posts.
        assert runs.complete_child("child", "STOPPED", None, None)
        _wait_for_events(engine, 1)
        assert engine.events == [DurableBatchDone(3, 2, "STOPPED", None, None)]
    finally:
        runs.shutdown()


def test_shutdown_removes_every_child_link() -> None:
    runs, engine = _runs_with_child()
    runs.shutdown()

    assert runs.complete_child("child", "SUCCEEDED", None, None) is False
    assert runs.register_child("late", "parent", "r1", 5, 1) is False
    assert engine.events == []


# endregion


# region Inbox event handling


def test_two_group_dones_of_one_pass_apply_before_the_threshold_check(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # 201 one-item batches take two chunks, so they make a group of 200 and a group of 1.
    pool = HeldExecutor()
    driver = EngineDriver(
        options(
            [str(i) for i in range(201)], max_concurrency=201, max_retry_attempts=0
        ),
        processor=FakeFunction(_always_error),
        processor_pool=pool,
    )
    driver.start()
    driver.run_until_idle(max_steps=4)  # Start, PreflightDone, ChunkDone, ChunkDone
    assert len(driver.state.groups) == 2
    for i in range(201):
        pool.run(i)
    driver._drain_queue()  # noqa: SLF001
    entries = [entry for _, _, entry in driver._pending]  # noqa: SLF001
    driver._pending.clear()  # noqa: SLF001
    assert [type(e.event) for e in entries] == [GroupDone, GroupDone]
    seen: list[int] = []
    original = engine_module.schedule

    def spy(state: Any, now: Any) -> Any:
        seen.append(state.failed)
        return original(state, now)

    monkeypatch.setattr(engine_module, "schedule", spy)
    driver.engine.handle(entries)

    # The first threshold check sees both groups' failures.
    assert seen[0] == 201
    assert set(seen) == {201}
    assert driver.state.status is RunStatus.FAILED
    assert driver.state.cause is not None
    assert (
        driver.state.cause.error_type
        is DistributedMapErrorType.FAILURE_TOLERANCE_EXCEEDED
    )


def test_a_pass_with_two_entries_calls_schedule_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    driver = EngineDriver(options(["a"]))
    driver.start()
    driver.step()  # Start
    calls: list[int] = []
    original = engine_module.schedule

    def spy(state: Any, now: Any) -> Any:
        calls.append(1)
        return original(state, now)

    monkeypatch.setattr(engine_module, "schedule", spy)
    driver.engine.handle(
        [InboxEntry(GroupDone("unknown"), 0.0), InboxEntry(DrainOver("x"), 0.0)]
    )

    assert calls == [1]


def test_a_raising_rule_in_a_pass_of_three_takes_the_forced_close_once() -> None:
    driver = EngineDriver(options(["a"]))
    driver.start()
    driver.step()  # Start
    applied: list[Any] = []
    forced: list[int] = []
    forced_close = driver.engine._forced_close  # noqa: SLF001

    class RaisingGroups(dict[str, Any]):
        # The GroupDone rule pops its group first, so the second pop raises
        # inside the second rule.
        def pop(self, key: str, *default: Any) -> Any:
            applied.append(key)
            if len(applied) == 2:
                msg = "rule failed"
                raise RuntimeError(msg)
            return super().pop(key, *default)

    def count() -> None:
        forced.append(1)
        forced_close()

    driver.state.groups = RaisingGroups()
    driver.engine._forced_close = count  # type: ignore[method-assign]  # noqa: SLF001
    events = [GroupDone("a"), GroupDone("b"), GroupDone("c")]
    driver.engine.handle([InboxEntry(event, 0.0) for event in events])

    assert forced == [1]
    assert applied == [event.activity_id for event in events[:2]]
    assert driver.state.closed
    assert error_type(driver.built[0]) == "InternalError"


def test_one_pass_takes_every_queued_entry_and_a_later_pass_does_nothing() -> None:
    from aws_durable_execution_sdk_python_testing.dmap.registry import (
        DistributedMapRuns,
    )

    runs = DistributedMapRuns()
    engine = _Engine()
    runs.start("parent", "r1", engine)  # type: ignore[arg-type]
    lane = runs._runs[("parent", "r1")].lane  # noqa: SLF001
    release = threading.Event()
    try:
        lane.submit(lambda: release.wait(5))
        runs.post("parent", "r1", "a")  # type: ignore[arg-type]
        runs.post("parent", "r1", "b")  # type: ignore[arg-type]
        release.set()
        runs.shutdown()
    finally:
        release.set()
        runs.shutdown()

    # Two posts submitted two passes. The first took both entries.
    assert [[entry.event for entry in p] for p in engine.passes] == [["a", "b"]]


def test_an_event_posted_during_a_pass_applies_in_the_next_pass() -> None:
    from aws_durable_execution_sdk_python_testing.dmap.registry import (
        DistributedMapRuns,
    )

    runs = DistributedMapRuns()
    engine = _Engine()
    handle = engine.handle

    def posting(entries: list[Any]) -> None:
        handle(entries)
        if len(engine.passes) == 1:
            runs.post("parent", "r1", "posted in the pass")  # type: ignore[arg-type]

    engine.handle = posting  # type: ignore[method-assign]
    try:
        runs.start("parent", "r1", engine)  # type: ignore[arg-type]
        runs.post("parent", "r1", "first")  # type: ignore[arg-type]
        _wait_for_events(engine, 2)
    finally:
        runs.shutdown()

    assert [[entry.event for entry in p] for p in engine.passes] == [
        ["first"],
        ["posted in the pass"],
    ]


def test_a_post_records_the_engines_run_timeline_point() -> None:
    from aws_durable_execution_sdk_python_testing.dmap.registry import (
        DistributedMapRuns,
    )

    driver = EngineDriver(options(["a"], timeout=100))
    runs = DistributedMapRuns()
    runs.start("parent", "r1", driver.engine)
    run = runs._runs[("parent", "r1")]  # noqa: SLF001
    release = threading.Event()
    try:
        run.lane.submit(lambda: release.wait(5))

        # Before Start applies, the point is 0.
        runs.post("parent", "r1", GroupDone("before"))
        driver.start()
        driver.step()  # Start
        driver.engine._raise_run_timeline(30)  # noqa: SLF001
        runs.post("parent", "r1", GroupDone("after"))

        assert list(run.inbox) == [
            InboxEntry(GroupDone("before"), 0.0),
            InboxEntry(GroupDone("after"), 30.0),
        ]
        release.set()
        runs.shutdown()
    finally:
        release.set()
        runs.shutdown()


def test_an_armed_retry_timer_takes_its_ready_point_from_the_records() -> None:
    driver = EngineDriver(options(["a"]))
    driver.start()
    driver.step()  # Start
    state = driver.state
    ready_at = START + datetime.timedelta(seconds=5)
    state.retries.append(
        BatchAttempt([SourceItem(0, "a")], ready_at=ready_at, attempt=2, ready_point=42)
    )
    # Another arm moved the shared clock past ready_at.
    driver.clock.virtual_offset = 60

    driver.engine._carry_out(ArmRetryTimer(ready_at))  # noqa: SLF001

    assert list(state.retry_timer_ready_ats.values()) == [(ready_at, 42)]


# endregion


# region Qualified durable reader

QUALIFIED_READER = "reader:1"


def _reader_end(
    status: str, result: Any = None, error: ErrorObject | None = None
) -> ReaderExecutionEnd:
    return ReaderExecutionEnd(
        status=status,
        result=None if result is None else json.dumps(result),
        error=error,
    )


def _durable_reader(
    *ends: ReaderExecutionEnd | None, name: str = QUALIFIED_READER, **kwargs: Any
) -> EngineDriver:
    driver = EngineDriver(
        options(source=reader_source('"ok"', name=name)),
        reader_preflight=DURABLE,
        **kwargs,
    )
    driver.readers.ends = list(ends)
    return driver


def test_a_bare_durable_reader_fails_at_preflight_without_a_reader_execution() -> None:
    driver = _durable_reader(_reader_end("SUCCEEDED", {"items": []}), name="reader")
    outcome = driver.run_until_closed()

    assert outcome.details.error == _source_failed(
        READER_INVOKE_PREFIX + "InvalidParameterValueException: You cannot invoke "
        "a durable function using an unqualified ARN."
    )
    assert driver.readers.starts == []


def test_a_qualified_durable_reader_reads_through_reader_executions() -> None:
    driver = _durable_reader(
        _reader_end("SUCCEEDED", {"items": ["a"], "nextState": "s2"}),
        _reader_end("SUCCEEDED", {"items": ["b"]}),
    )
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.SUCCEEDED
    assert (outcome.details.read_count, outcome.details.success_count) == (2, 2)
    assert driver.state.reader_preflight is DURABLE
    assert driver.reader.requests == []
    recorded = _fakes(driver).resolved_reader
    first, second = driver.readers.starts
    assert first.config is recorded.config
    assert first.target.qualifier == "1"
    assert first.account_id == "123456789012"
    # The payload is the plain reader's, with the state as stored.
    assert json.loads(first.payload) == {
        "distributedMapRunArn": RUN_ARN,
        "state": '"ok"',
        "maxItemsPerPage": json.loads(first.payload)["maxItemsPerPage"],
    }
    assert json.loads(second.payload)["state"] == "s2"


@pytest.mark.parametrize(
    ("status", "error", "message"),
    [
        (
            "FAILED",
            ErrorObject(
                message="reader failure", type="ValueError", data="d", stack_trace=["s"]
            ),
            READER_FAILED_PREFIX + "ValueError: reader failure",
        ),
        (
            "TIMED_OUT",
            ErrorObject.from_message("Execution timed out after 900 seconds."),
            READER_FAILED_PREFIX + "Unhandled: Execution timed out after 900 seconds.",
        ),
        (
            "STOPPED",
            ErrorObject.from_message("Execution stopped by user request"),
            READER_FAILED_PREFIX + "Unhandled.",
        ),
    ],
)
def test_an_unsuccessful_reader_execution_is_retried_then_fails_the_source(
    status: str, error: ErrorObject, message: str
) -> None:
    end = _reader_end(status, error=error)
    driver = _durable_reader(end, end, end)
    outcome = driver.run_until_closed()

    assert len(driver.readers.starts) == 3
    # Only the type and the message are kept. An error without a type is Unhandled.
    assert outcome.details.error == _source_failed(message)
    assert outcome.details.read_count == 0


def test_a_reader_execution_that_fails_once_is_retried_and_reads() -> None:
    driver = _durable_reader(
        _reader_end("FAILED", error=ErrorObject.from_message("once")),
        _reader_end("SUCCEEDED", {"items": ["a"]}),
    )
    outcome = driver.run_until_closed()

    assert outcome.status is OperationStatus.SUCCEEDED
    assert outcome.details.read_count == 1
    assert len(driver.readers.starts) == 2


def test_a_reader_execution_wait_ended_by_the_stop_flag_posts_no_failure() -> None:
    driver = _durable_reader(None)

    def parent_ends(stop_flag: threading.Event) -> None:
        # What StopChunk does while the page call waits.
        driver.post(ParentEnded())
        stop_flag.set()

    driver.readers.on_run = parent_ends
    outcome = driver.run_until_closed()

    assert driver.readers.stop_flags_seen == [True]
    assert outcome.details.read_count == 0
    assert driver.state.reader_retry is None
    assert outcome.status is OperationStatus.STOPPED


# endregion


# region Child name held


def test_a_child_name_held_by_another_execution_fails_the_batch_without_retry() -> None:
    driver = EngineDriver(
        options(
            ["a", "b"],
            max_retry_attempts=3,
            completion=NO_FAILURE_LIMIT,
            inline_results=True,
        ),
        preflight=DURABLE,
    )
    driver.children.holder = "holder-arn"
    outcome = driver.run_until_closed()

    # One start per batch, because neither batch retries.
    assert [(s.batch, s.attempt) for s in driver.children.starts] == [(0, 1), (1, 1)]
    assert outcome.details.failure_count == 2
    assert driver.state.retries == []
    held = ErrorObject(
        message="Execution already started: holder-arn",
        type="DurableExecutionAlreadyStartedException",
        data=None,
        stack_trace=None,
    )
    assert [item.error for item in outcome.details.results or []] == [held, held]


# endregion
