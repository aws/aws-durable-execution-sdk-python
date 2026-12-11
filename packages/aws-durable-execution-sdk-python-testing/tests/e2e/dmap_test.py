"""End-to-end tests for distributed map through the in-process runner."""

import json
import threading
import time
from threading import Lock
from typing import Any

import pytest
from aws_durable_execution_sdk_python.config import (
    DistributedMapCompletionConfig,
    DistributedMapConfig,
    DistributedMapDestination,
    DistributedMapDestinationConfig,
    DistributedMapItemStatus,
    DistributedMapProcessor,
    DistributedMapProcessorRetryConfig,
    DistributedMapResultConfig,
    DistributedMapSource,
    Duration,
)
from aws_durable_execution_sdk_python.context import DurableContext
from aws_durable_execution_sdk_python import (
    ReaderPage,
    process_distributed_map_batch,
    process_distributed_map_items,
    read_distributed_map_page,
)
from aws_durable_execution_sdk_python.dmap.models import (
    DistributedMapResult,
    DistributedMapRunArn,
    DistributedMapSummary,
)
from aws_durable_execution_sdk_python.exceptions import (
    DistributedMapError,
)
from aws_durable_execution_sdk_python.execution import (
    InvocationStatus,
    durable_execution,
)
from aws_durable_execution_sdk_python.lambda_service import (
    ErrorObject,
    OperationStatus,
    OperationType,
)

from aws_durable_execution_sdk_python_testing.dmap.events import DrainOver
from aws_durable_execution_sdk_python_testing.executor import Executor
from aws_durable_execution_sdk_python_testing.model import (
    GetDurableExecutionHistoryResponse,
    events_to_operations,
)
from aws_durable_execution_sdk_python_testing.runner import (
    DurableFunctionTestResult,
    DurableFunctionTestRunner,
)
from aws_durable_execution_sdk_python_testing.threads import DaemonThreadPool


# Each Lambda handler below calls the SDK's dmap helper, which runs the
# function once per item or batch and returns the response the runner reads.
def doubler(event: dict, context: Any) -> dict:
    return process_distributed_map_items(event, lambda item, item_ctx: item * 2)


def _reject_odd(item: int, item_ctx: Any) -> int:
    if item % 2:
        msg: str = f"odd item {item}"
        raise ValueError(msg)
    return item


def odd_rejecter(event: dict, context: Any) -> dict:
    return process_distributed_map_items(event, _reject_odd)


def _fail_batch(items: list[int], batch_ctx: Any) -> None:
    msg: str = "batch failed"
    raise RuntimeError(msg)


def batch_failer(event: dict, context: Any) -> None:
    return process_distributed_map_batch(event, _fail_batch)


@durable_execution
def durable_doubler(event: dict, context: DurableContext) -> dict:
    return process_distributed_map_items(
        context, event, lambda durable_ctx, item, item_ctx: item * 2
    )


class BatchRecorder:
    """Batch processor that records each batch it receives."""

    def __init__(self, failures_before_success: int = 0) -> None:
        self._lock = Lock()
        self._failures_left = failures_before_success
        self.batches: list[list[int]] = []

    def handler(self, event: dict, context: Any) -> None:
        return process_distributed_map_batch(event, self._process)

    def _process(self, items: list[int], batch_ctx: Any) -> None:
        with self._lock:
            self.batches.append(items)
            if self._failures_left > 0:
                self._failures_left -= 1
                msg: str = "transient failure"
                raise RuntimeError(msg)


def summary_of(summary: DistributedMapSummary) -> dict[str, Any]:
    return {
        "status": summary.status.value,
        "success": summary.success_count,
        "failure": summary.failure_count,
        "read": summary.read_count,
        "total": summary.total_count,
        "exhausted": summary.source_exhausted,
        "error_type": summary.error.type if summary.error else None,
        "error_message": summary.error.message if summary.error else None,
    }


def _release_after_timeout(monkeypatch: pytest.MonkeyPatch) -> threading.Event:
    """Return an event that is set once a run applies its timeout rule."""
    from aws_durable_execution_sdk_python_testing.dmap.engine import (
        DistributedMapEngine,
    )

    timed_out = threading.Event()
    original = DistributedMapEngine._apply_timed_out  # noqa: SLF001

    def apply_timed_out(self: Any) -> None:
        original(self)
        timed_out.set()

    monkeypatch.setattr(DistributedMapEngine, "_apply_timed_out", apply_timed_out)
    return timed_out


def _release_after_stop(monkeypatch: pytest.MonkeyPatch) -> threading.Event:
    """Return an event that is set once a run starts to stop."""
    from aws_durable_execution_sdk_python_testing.dmap.engine import (
        DistributedMapEngine,
    )

    stopping = threading.Event()
    original = DistributedMapEngine._begin_stop  # noqa: SLF001

    def begin_stop(self: Any, *args: Any, **kwargs: Any) -> bool:
        changed = original(self, *args, **kwargs)
        stopping.set()
        return changed

    monkeypatch.setattr(DistributedMapEngine, "_begin_stop", begin_stop)
    return stopping


def run_parent(
    parent: Any,
    functions: dict[str, Any],
    durable_functions: dict[str, Any] | None = None,
    **runner_kwargs: Any,
) -> DurableFunctionTestResult:
    with DurableFunctionTestRunner(handler=parent, **runner_kwargs) as runner:
        for name, handler in functions.items():
            runner.register_function(name, handler)
        for name, handler in (durable_functions or {}).items():
            runner.register_durable_function(name, handler)
        return runner.run(input=json.dumps({}), execution_timeout=60)


def test_inline_source_collects_outputs_in_item_order() -> None:
    @durable_execution
    def parent(event: Any, context: DurableContext) -> dict:
        result: DistributedMapResult = context.distributed_map(
            [1, 2, 3, 4],
            DistributedMapProcessor.report_item_outcomes("doubler"),
            max_concurrency=4,
            name="double",
            config=DistributedMapResultConfig(),
        )
        return {
            "summary": summary_of(result),
            "ids": [item.item_id for item in result.all],
            "results": result.get_results(),
        }

    result = run_parent(parent, {"doubler": doubler})

    assert result.status is InvocationStatus.SUCCEEDED
    assert json.loads(result.result or "") == {
        "summary": {
            "status": "SUCCEEDED",
            "success": 4,
            "failure": 0,
            "read": 4,
            "total": 4,
            "exhausted": True,
            "error_type": None,
            "error_message": None,
        },
        "ids": ["item-0", "item-1", "item-2", "item-3"],
        "results": [2, 4, 6, 8],
    }


def test_inline_source_without_result_collection_returns_counts_only() -> None:
    @durable_execution
    def parent(event: Any, context: DurableContext) -> dict:
        summary = context.distributed_map(
            ["a", "b", "c"],
            DistributedMapProcessor.report_batch_outcome("recorder"),
            max_concurrency=1,
            name="no-results",
        )
        return {"type": type(summary).__name__, **summary_of(summary)}

    recorder = BatchRecorder()
    result = run_parent(parent, {"recorder": recorder.handler})

    assert json.loads(result.result or "") == {
        "type": "DistributedMapSummary",
        "status": "SUCCEEDED",
        "success": 3,
        "failure": 0,
        "read": 3,
        "total": 3,
        "exhausted": True,
        "error_type": None,
        "error_message": None,
    }
    assert result.get_distributed_map("no-results").results is None


def test_batch_size_groups_items_into_batches() -> None:
    @durable_execution
    def parent(event: Any, context: DurableContext) -> int:
        summary = context.distributed_map(
            list(range(7)),
            DistributedMapProcessor.report_batch_outcome("recorder", batch_size=3),
            max_concurrency=1,
            name="batched",
        )
        return summary.success_count

    recorder = BatchRecorder()
    result = run_parent(parent, {"recorder": recorder.handler})

    assert result.result == "7"
    assert sorted(recorder.batches) == [[0, 1, 2], [3, 4, 5], [6]]


def test_item_outcomes_report_each_item_within_tolerance() -> None:
    @durable_execution
    def parent(event: Any, context: DurableContext) -> dict:
        result: DistributedMapResult = context.distributed_map(
            [1, 2, 3, 4],
            DistributedMapProcessor.report_item_outcomes("odd-rejecter", batch_size=4),
            max_concurrency=1,
            name="outcomes",
            config=DistributedMapResultConfig(
                completion_config=DistributedMapCompletionConfig.failure_count(2)
            ),
        )
        return {
            "summary": summary_of(result),
            "statuses": [item.status.value for item in result.all],
            "results": result.get_results(),
            "errors": [(e.type, e.message) for e in result.get_errors() if e],
        }

    result = run_parent(parent, {"odd-rejecter": odd_rejecter})

    body = json.loads(result.result or "")
    assert body["summary"]["status"] == "SUCCEEDED"
    assert body["summary"]["success"] == 2
    assert body["summary"]["failure"] == 2
    assert body["statuses"] == ["FAILED", "SUCCEEDED", "FAILED", "SUCCEEDED"]
    assert body["results"] == [2, 4]
    assert body["errors"] == [
        ["ValueError", "odd item 1"],
        ["ValueError", "odd item 3"],
    ]


def test_failures_beyond_tolerance_fail_the_run_and_throw_if_error_raises() -> None:
    @durable_execution
    def parent(event: Any, context: DurableContext) -> dict:
        summary = context.distributed_map(
            [1, 2, 3],
            DistributedMapProcessor.report_batch_outcome(
                "batch-failer",
                batch_size=1,
                retry=DistributedMapProcessorRetryConfig(max_retry_attempts=0),
            ),
            max_concurrency=1,
            name="intolerant",
            config=DistributedMapConfig(
                completion_config=DistributedMapCompletionConfig.failure_count(0)
            ),
        )
        try:
            summary.throw_if_error()
        except DistributedMapError as err:
            return {"summary": summary_of(summary), "raised": str(err)}
        return {"summary": summary_of(summary), "raised": None}

    result = run_parent(parent, {"batch-failer": batch_failer})

    body = json.loads(result.result or "")
    assert body["summary"]["status"] == "FAILED"
    assert body["summary"]["failure"] == 1
    assert body["summary"]["error_type"] == "FailureToleranceExceeded"
    assert body["raised"] == (
        "Map run ended FAILED: The distributed map run failed because more items "
        "failed than its failure tolerance allows. Failed items: 1. "
        "ToleratedFailureCount: 0."
    )
    assert result.get_distributed_map("intolerant").status is OperationStatus.FAILED


def test_failed_batch_is_retried_then_succeeds() -> None:
    @durable_execution
    def parent(event: Any, context: DurableContext) -> dict:
        summary = context.distributed_map(
            [1, 2],
            DistributedMapProcessor.report_batch_outcome(
                "flaky",
                batch_size=2,
                retry=DistributedMapProcessorRetryConfig(max_retry_attempts=3),
            ),
            max_concurrency=1,
            name="retried",
        )
        return summary_of(summary)

    recorder = BatchRecorder(failures_before_success=2)
    result = run_parent(parent, {"flaky": recorder.handler})

    body = json.loads(result.result or "")
    assert body["status"] == "SUCCEEDED"
    assert body["success"] == 2
    assert body["failure"] == 0
    assert recorder.batches == [[1, 2], [1, 2], [1, 2]]


def test_reader_function_pages_from_initial_state() -> None:
    pages: dict[int, list[str]] = {0: ["a", "b"], 1: ["c"], 2: ["d", "e"]}
    seen_states: list[Any] = []

    def read_page(state: Any, max_items: int, reader_ctx: Any) -> ReaderPage:
        seen_states.append(state)
        page: int = state["page"]
        next_state = {"page": page + 1} if page + 1 in pages else None
        return ReaderPage(items=pages[page], next_state=next_state)

    def reader(event: dict, context: Any) -> dict:
        return read_distributed_map_page(event, read_page)

    def upper(event: dict, context: Any) -> dict:
        return process_distributed_map_items(event, lambda item, item_ctx: item.upper())

    @durable_execution
    def parent(event: Any, context: DurableContext) -> dict:
        result: DistributedMapResult = context.distributed_map(
            DistributedMapSource.reader_function("reader", initial_state={"page": 0}),
            DistributedMapProcessor.report_item_outcomes("upper"),
            max_concurrency=2,
            name="paged",
            config=DistributedMapResultConfig(),
        )
        return {"summary": summary_of(result), "results": result.get_results()}

    result = run_parent(parent, {"reader": reader, "upper": upper})

    body = json.loads(result.result or "")
    assert body["summary"]["status"] == "SUCCEEDED"
    assert body["summary"]["total"] == 5
    assert body["summary"]["exhausted"] is True
    assert body["results"] == ["A", "B", "C", "D", "E"]
    assert seen_states == [{"page": 0}, {"page": 1}, {"page": 2}]


def test_max_items_stops_reading_at_the_limit() -> None:
    @durable_execution
    def parent(event: Any, context: DurableContext) -> dict:
        summary = context.distributed_map(
            DistributedMapSource.inline([1, 2, 3, 4, 5], max_items=3),
            DistributedMapProcessor.report_batch_outcome("recorder", batch_size=1),
            max_concurrency=1,
            name="limited",
        )
        return summary_of(summary)

    recorder = BatchRecorder()
    result = run_parent(parent, {"recorder": recorder.handler})

    body = json.loads(result.result or "")
    assert body["status"] == "SUCCEEDED"
    assert body["success"] == 3
    assert body["total"] == 3
    # The run reached the item limit, so the source was not read to its end.
    assert body["exhausted"] is False
    assert sorted(recorder.batches) == [[1], [2], [3]]


def test_timeout_ends_the_run_timed_out(monkeypatch: pytest.MonkeyPatch) -> None:
    # The run timeout is a real timer. So a processor that returns only after
    # the timeout rule applied outlasts a 1-second timeout even in skip mode.
    release = _release_after_timeout(monkeypatch)

    def slow(event: dict, context: Any) -> dict:
        assert release.wait(10)
        return process_distributed_map_items(event, lambda item, item_ctx: item)

    @durable_execution
    def parent(event: Any, context: DurableContext) -> dict:
        summary = context.distributed_map(
            [1],
            DistributedMapProcessor.report_item_outcomes("slow"),
            max_concurrency=1,
            name="slow",
            config=DistributedMapConfig(timeout=Duration.from_seconds(1)),
        )
        return summary_of(summary)

    result = run_parent(parent, {"slow": slow})

    body = json.loads(result.result or "")
    assert body["status"] == "TIMED_OUT"
    assert result.get_distributed_map("slow").status is OperationStatus.TIMED_OUT


def test_unknown_processor_fails_the_run() -> None:
    @durable_execution
    def parent(event: Any, context: DurableContext) -> dict:
        summary = context.distributed_map(
            [1, 2],
            DistributedMapProcessor.report_batch_outcome("nowhere-to-be-found"),
            max_concurrency=1,
            name="missing",
        )
        return summary_of(summary)

    result = run_parent(parent, {})

    body = json.loads(result.result or "")
    assert body["status"] == "FAILED"
    assert body["error_type"] == "ProcessorInvocationFailed"
    assert body["error_message"] == (
        "The distributed map run could not invoke the processor function: "
        "ResourceNotFoundException: Function not found: "
        "arn:aws:lambda:us-west-2:123456789012:function:nowhere-to-be-found"
    )
    assert body["success"] == 0


@pytest.mark.parametrize(
    ("reader_name", "durable", "lambda_error"),
    [
        (
            "missing",
            False,
            "ResourceNotFoundException: Function not found: "
            "arn:aws:lambda:us-west-2:123456789012:function:missing",
        ),
        (
            "reader",
            True,
            "InvalidParameterValueException: You cannot invoke a durable function "
            "using an unqualified ARN.",
        ),
    ],
    ids=["missing", "bare-durable"],
)
def test_a_missing_or_bare_durable_reader_fails_source_failed_before_any_call(
    reader_name: str, durable: bool, lambda_error: str
) -> None:
    # A qualified durable reader reads.
    calls: list[str] = []

    @durable_execution
    def reader(event: dict, context: DurableContext) -> dict:
        calls.append("reader")
        return {}

    def processor(event: dict, context: Any) -> dict:
        calls.append("processor")
        return doubler(event, context)

    @durable_execution
    def parent(event: Any, context: DurableContext) -> dict:
        summary = context.distributed_map(
            DistributedMapSource.reader_function(reader_name, initial_state={}),
            DistributedMapProcessor.report_item_outcomes("processor"),
            max_concurrency=1,
            name="read",
        )
        return summary_of(summary)

    result = run_parent(
        parent,
        {"processor": processor},
        durable_functions={"reader": reader} if durable else None,
    )

    body = json.loads(result.result or "")
    assert body["status"] == "FAILED"
    assert body["error_type"] == "SourceReadFailed"
    assert body["error_message"] == (
        "The distributed map run could not invoke the reader function: " + lambda_error
    )
    assert (body["success"], body["read"]) == (0, 0)
    assert calls == []


def test_failure_before_the_run_exists_reports_zero_counts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail_to_start(*_: Any) -> None:
        msg: str = "run could not be created"
        raise RuntimeError(msg)

    monkeypatch.setattr(Executor, "_create_distributed_map_run", fail_to_start)

    @durable_execution
    def parent(event: Any, context: DurableContext) -> dict:
        summary = context.distributed_map(
            [1, 2],
            DistributedMapProcessor.report_item_outcomes("doubler"),
            max_concurrency=1,
            name="unstarted",
        )
        return {**summary_of(summary), "run_arn": summary.distributed_map_run_arn}

    with DurableFunctionTestRunner(handler=parent) as runner:
        runner.register_function("doubler", doubler)
        arn: str = runner.run_async(input=json.dumps({}), execution_timeout=60)
        result = runner.wait_for_result(execution_arn=arn, timeout=60)
        history = runner.get_execution_history(arn, include_execution_data=True)

    body = json.loads(result.result or "")
    assert body["status"] == "FAILED"
    assert body["error_type"] == "InternalError"
    assert (body["error_message"] or "").startswith(
        "We encountered an internal error. Please try again. (RequestId: "
    )
    assert (body["success"], body["failure"], body["read"]) == (0, 0, 0)
    assert body["total"] is None
    assert body["exhausted"] is None
    assert body["run_arn"] is None
    failed = [e for e in history.events if e.event_type == "DistributedMapFailed"]
    assert len(failed) == 1
    details = failed[0].distributed_map_failed_details
    assert details is not None
    wire = details.to_dict()
    assert (wire["SuccessCount"], wire["FailureCount"], wire["ReadCount"]) == (
        0,
        0,
        0,
    )
    assert "TotalCount" not in wire
    assert "SourceExhausted" not in wire
    assert "DistributedMapRunArn" not in wire


@pytest.mark.parametrize(
    ("source", "processor_name", "expected_message"),
    [
        (
            DistributedMapSource.s3_json_lines("s3://bucket/items.jsonl"),
            "doubler",
            "Distributed map S3 sources are not implemented in the local runner.",
        ),
        (
            DistributedMapSource.inline([1]),
            "arn:aws:lambda:eu-west-1:123456789012:function:doubler",
            "Processor.FunctionName: Functions from 'eu-west-1' are not reachable "
            "in this region ('us-west-2')",
        ),
    ],
    ids=["s3-source", "processor-in-other-region"],
)
def test_invalid_options_are_rejected_at_checkpoint(
    source: DistributedMapSource,
    processor_name: str,
    expected_message: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The checkpoint error is retried five times. No backoff keeps the test fast.
    monkeypatch.setattr(Executor, "RETRY_BACKOFF_SECONDS", 0)

    @durable_execution
    def parent(event: Any, context: DurableContext) -> str:
        context.distributed_map(
            source,
            DistributedMapProcessor.report_item_outcomes(processor_name),
            max_concurrency=1,
            name="rejected",
        )
        return "not-reached"

    result = run_parent(parent, {"doubler": doubler})

    # The in-process client raises the service exception from the checkpoint
    # call, so the execution fails with the service message.
    assert result.error is not None
    assert result.error.message == expected_message
    assert result.error.type == (
        "aws_durable_execution_sdk_python_testing.exceptions."
        "InvalidParameterValueException"
    )
    assert result.operations == []


def test_s3_destination_is_rejected_at_checkpoint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # The checkpoint error is retried five times. No backoff keeps the test fast.
    monkeypatch.setattr(Executor, "RETRY_BACKOFF_SECONDS", 0)

    @durable_execution
    def parent(event: Any, context: DurableContext) -> str:
        context.distributed_map(
            [1],
            DistributedMapProcessor.report_item_outcomes("doubler"),
            max_concurrency=1,
            name="rejected",
            config=DistributedMapConfig(
                destination=DistributedMapDestinationConfig(
                    on_failure=DistributedMapDestination.s3_failures(
                        "s3://bucket/errors/"
                    )
                )
            ),
        )
        return "not-reached"

    result = run_parent(parent, {"doubler": doubler})

    assert result.status is InvocationStatus.FAILED
    assert result.error is not None
    assert result.error.message == (
        "Distributed map S3 destinations are not implemented in the local runner."
    )
    assert result.error.type == (
        "aws_durable_execution_sdk_python_testing.exceptions."
        "InvalidParameterValueException"
    )
    assert result.operations == []


def test_history_records_started_and_terminal_events() -> None:
    @durable_execution
    def parent(event: Any, context: DurableContext) -> int:
        summary = context.distributed_map(
            ["x", "y"],
            DistributedMapProcessor.report_item_outcomes("doubler"),
            max_concurrency=2,
            name="tracked",
        )
        return summary.success_count

    with DurableFunctionTestRunner(handler=parent) as runner:
        runner.register_function("doubler", doubler)
        arn: str = runner.run_async(input=json.dumps({}), execution_timeout=60)
        result = runner.wait_for_result(execution_arn=arn, timeout=60)
        history = runner.get_execution_history(arn, include_execution_data=True)

    assert result.result == "2"
    dmap_events = [
        e for e in history.events if e.event_type.startswith("DistributedMap")
    ]
    assert [e.event_type for e in dmap_events] == [
        "DistributedMapStarted",
        "DistributedMapSucceeded",
    ]
    started = dmap_events[0].distributed_map_started_details
    succeeded = dmap_events[1].distributed_map_succeeded_details
    assert started is not None
    assert succeeded is not None
    assert started.max_concurrency == 2
    assert started.processor.function_name == "doubler"
    assert started.source.inline_source_config is not None
    assert started.source.inline_source_config.items.payload == ['"x"', '"y"']
    assert started.distributed_map_run_arn is not None
    parsed = DistributedMapRunArn.from_arn(started.distributed_map_run_arn)
    assert parsed is not None
    assert parsed.durable_execution_arn.endswith(f"/{arn.rpartition('/')[2]}")
    assert succeeded.distributed_map_run_arn == started.distributed_map_run_arn
    assert succeeded.success_count == 2
    assert succeeded.source_exhausted is True


def test_history_of_a_failed_inline_run_carries_its_results() -> None:
    @durable_execution
    def parent(event: Any, context: DurableContext) -> str:
        summary: DistributedMapResult = context.distributed_map(
            [2, 3, 4],
            DistributedMapProcessor.report_item_outcomes(
                "odd-rejecter",
                batch_size=1,
                retry=DistributedMapProcessorRetryConfig(max_retry_attempts=0),
            ),
            max_concurrency=1,
            name="failing",
            config=DistributedMapResultConfig(),
        )
        return summary.status.value

    with DurableFunctionTestRunner(handler=parent) as runner:
        runner.register_function("odd-rejecter", odd_rejecter)
        arn: str = runner.run_async(input=json.dumps({}), execution_timeout=60)
        result = runner.wait_for_result(execution_arn=arn, timeout=60)
        included = runner.get_execution_history(arn, include_execution_data=True)
        redacted = runner.get_execution_history(arn, include_execution_data=False)

    assert result.result == '"FAILED"'
    (failed,) = [e for e in included.events if e.event_type == "DistributedMapFailed"]
    details = failed.distributed_map_failed_details
    assert details is not None
    # Item 3 breaches the tolerance, so item 4 never runs.
    assert (details.total_count, details.read_count) == (3, 3)
    assert details.results is not None
    assert details.results.truncated is False
    assert [(r.item_id, r.status, r.output) for r in details.results.payload or []] == [
        ("item-0", DistributedMapItemStatus.SUCCEEDED, "2"),
        ("item-1", DistributedMapItemStatus.FAILED, None),
    ]
    (redacted_failed,) = [
        e for e in redacted.events if e.event_type == "DistributedMapFailed"
    ]
    assert redacted_failed.to_dict()["DistributedMapFailedDetails"]["Results"] == {
        "Truncated": True
    }
    # The runner's own history route parses its response back.
    parsed = GetDurableExecutionHistoryResponse.from_dict(included.to_dict())
    assert parsed.events == included.events
    (operation,) = [
        op
        for op in events_to_operations(parsed.events)
        if op.operation_type is OperationType.DISTRIBUTED_MAP
    ]
    assert operation.distributed_map_details is not None
    assert operation.distributed_map_details.results == details.results.payload


def test_get_distributed_map_exposes_operation_details() -> None:
    @durable_execution
    def parent(event: Any, context: DurableContext) -> None:
        context.distributed_map(
            [3, 4],
            DistributedMapProcessor.report_item_outcomes("doubler"),
            max_concurrency=1,
            name="inspected",
            config=DistributedMapResultConfig(),
        )

    result = run_parent(parent, {"doubler": doubler})

    dmap = result.get_distributed_map("inspected")
    assert dmap.status is OperationStatus.SUCCEEDED
    assert dmap.success_count == 2
    assert dmap.total_count == 2
    assert dmap.source_exhausted is True
    assert dmap.distributed_map_run_arn is not None
    assert dmap.results is not None
    assert [(r.item_id, r.status, r.output) for r in dmap.results] == [
        ("item-0", DistributedMapItemStatus.SUCCEEDED, "6"),
        ("item-1", DistributedMapItemStatus.SUCCEEDED, "8"),
    ]


def test_a_paused_parent_keeps_the_map_completion_until_resumed() -> None:
    import threading

    from aws_durable_execution_sdk_python.config import StepConfig
    from aws_durable_execution_sdk_python.lambda_service import OperationType
    from aws_durable_execution_sdk_python.retries import RetryDecision

    proceed = threading.Event()
    attempts: list[int] = []

    def blocking(event: dict, context: Any) -> dict:
        # The processor waits until the other branch has paused the parent.
        assert proceed.wait(10)
        return process_distributed_map_items(event, lambda item, item_ctx: item)

    def flaky(step_context: Any) -> str:
        attempts.append(step_context.attempt)
        if step_context.attempt == 1:
            msg = "first attempt fails"
            raise RuntimeError(msg)
        return "ok"

    def pause_on_failure(_error: Exception, _attempt: int) -> RetryDecision:
        return RetryDecision.retry(Duration.from_seconds(1), pause=True)

    def map_branch(ctx: DurableContext) -> Any:
        summary = ctx.distributed_map(
            [1, 2],
            DistributedMapProcessor.report_item_outcomes("blocking", batch_size=1),
            max_concurrency=1,
            name="map",
        )
        return summary.status.value

    def step_branch(ctx: DurableContext) -> Any:
        return ctx.step(
            flaky, name="flaky", config=StepConfig(retry_strategy=pause_on_failure)
        )

    @durable_execution
    def parent(event: Any, context: DurableContext) -> list:
        return context.parallel([map_branch, step_branch], name="both").get_results()

    with DurableFunctionTestRunner(handler=parent, execution_timeout=30) as runner:
        try:
            runner.register_function("blocking", blocking)
            executor: Executor = runner._executor  # noqa: SLF001

            def map_status(execution_arn: str) -> OperationStatus | None:
                ops = executor.get_execution(execution_arn).operations
                found = [
                    o for o in ops if o.operation_type == OperationType.DISTRIBUTED_MAP
                ]
                return found[0].status if found else None

            # The map status each parent invocation attempt saw, and whether the attempt started.
            begins: list[tuple[OperationStatus | None, bool]] = []
            begin_invocation = executor._begin_invocation  # noqa: SLF001

            def record_begin(execution_arn: str) -> Any:
                status = map_status(execution_arn)
                begun = begin_invocation(execution_arn)
                begins.append((status, begun is not None))
                return begun

            executor._begin_invocation = record_begin  # type: ignore[method-assign]  # noqa: SLF001
            arn = runner.run_async(input="{}")

            _wait_until(lambda: executor.get_execution(arn).is_paused)
            paused_at = len(begins)
            proceed.set()
            # The run keeps going while the parent is paused, and its completion
            # is stored, but no parent invocation starts.
            _wait_until(
                lambda: any(
                    s is OperationStatus.SUCCEEDED for s, _ in list(begins)[paused_at:]
                )
            )
            assert not any(begun for _, begun in list(begins)[paused_at:])
            assert attempts == [1]
            assert executor.get_execution(arn).is_paused

            runner.resume_execution(arn)
            result = runner.wait_for_result(arn)
        finally:
            proceed.set()

    assert attempts == [1, 2]
    assert json.loads(result.result or "") == ["SUCCEEDED", "ok"]


# region Lifecycle


def _wait_until(predicate: Any, timeout: float = 10) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline and not predicate():
        time.sleep(0.01)
    assert predicate()


def test_a_timed_out_run_waits_for_its_in_flight_batches_and_counts_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    release = _release_after_timeout(monkeypatch)

    def slow(event: dict, context: Any) -> dict:
        assert release.wait(10)
        return process_distributed_map_items(event, lambda item, item_ctx: item)

    @durable_execution
    def parent(event: Any, context: DurableContext) -> dict:
        summary = context.distributed_map(
            [1, 2],
            DistributedMapProcessor.report_item_outcomes("slow"),
            max_concurrency=2,
            name="slow",
            config=DistributedMapConfig(timeout=Duration.from_seconds(1)),
        )
        return summary_of(summary)

    result = run_parent(parent, {"slow": slow})

    body = json.loads(result.result or "")
    assert (body["status"], body["success"], body["failure"]) == ("TIMED_OUT", 2, 0)


def test_a_failed_run_waits_for_its_in_flight_batches_and_counts_them(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    finished: list[int] = []
    release = _release_after_stop(monkeypatch)

    def read_page(state: Any, max_items: int, reader_ctx: Any) -> ReaderPage:
        if state["page"] == 0:
            return ReaderPage(items=[1], next_state={"page": 1})
        msg = "the second page is broken"
        raise RuntimeError(msg)

    def reader(event: dict, context: Any) -> dict:
        return read_distributed_map_page(event, read_page)

    def slow(event: dict, context: Any) -> dict:
        # The reader fails the run while this call is in flight.
        assert release.wait(10)
        finished.append(1)
        return process_distributed_map_items(event, lambda item, item_ctx: item)

    @durable_execution
    def parent(event: Any, context: DurableContext) -> dict:
        summary = context.distributed_map(
            DistributedMapSource.reader_function("reader", initial_state={"page": 0}),
            DistributedMapProcessor.report_item_outcomes("slow"),
            max_concurrency=1,
            name="broken-reader",
        )
        return summary_of(summary)

    result = run_parent(parent, {"reader": reader, "slow": slow})

    body = json.loads(result.result or "")
    assert (body["status"], body["success"], body["read"]) == ("FAILED", 1, 1)
    assert body["error_message"] == (
        "The distributed map run could not read its source: the reader function "
        "failed with RuntimeError: the second page is broken"
    )
    assert finished == [1]


def test_a_parent_timeout_stops_its_run_and_leaves_the_operation_started() -> None:
    entered, release = threading.Event(), threading.Event()
    finished = threading.Event()
    processed: list[int] = []

    def block_item(item: int, item_ctx: Any) -> int:
        try:
            entered.set()
            assert release.wait(10)
            processed.append(item)
        finally:
            finished.set()
        return item

    def blocking(event: dict, context: Any) -> dict:
        return process_distributed_map_items(event, block_item)

    @durable_execution
    def parent(event: Any, context: DurableContext) -> str:
        context.distributed_map(
            [1, 2],
            DistributedMapProcessor.report_item_outcomes("blocking", batch_size=1),
            max_concurrency=1,
            name="map",
        )
        return "not-reached"

    with DurableFunctionTestRunner(handler=parent) as runner:
        try:
            runner.register_function("blocking", blocking)
            arn = runner.run_async(input="{}", execution_timeout=1)
            assert entered.wait(10)
            runs = runner._executor._distributed_map_runs  # noqa: SLF001
            (run,) = runs._runs.values()  # noqa: SLF001
            lane, engine = run.lane, run.engine
            result = runner.wait_for_result(arn, timeout=10)
            _wait_until(lambda: engine.state.parent_ended)
            release.set()
            _wait_until(lambda: engine.state.closed)
            history = runner.get_execution_history(arn, include_execution_data=True)
        finally:
            release.set()
    assert finished.wait(10)

    assert result.error is not None
    assert result.error.message == "Execution timed out after 1 seconds."
    assert processed == [1]
    assert engine.state.cause is not None
    assert engine.state.cause.error_type == "ParentExecutionEnded"
    assert result.get_distributed_map("map").status is OperationStatus.STARTED
    assert [
        e.event_type
        for e in history.events
        if e.event_type.startswith("DistributedMap")
    ] == ["DistributedMapStarted"]
    lane._thread.join(5)  # noqa: SLF001
    assert not lane.is_running()


def _end_parent(executor: Executor, arn: str, how: str) -> None:
    # Each path ends in Executor._complete_events, as a terminal checkpoint does.
    from aws_durable_execution_sdk_python_testing.worker.checkpoint_tasks import (
        CallableTask,
    )

    if how == "stopped":
        executor.stop_execution(arn)
        return
    if how == "succeeded":
        end = lambda: executor.complete_execution(arn, '"done"')  # noqa: E731
    else:
        error = ErrorObject(message="boom", type="Boom", data=None, stack_trace=None)
        end = lambda: executor.fail_execution(arn, error)  # noqa: E731
    executor._registry.submit(arn, CallableTask(end)).result()  # noqa: SLF001


@pytest.mark.parametrize(
    ("how", "items", "run_status"),
    [
        ("succeeded", [1, 2], "STOPPED"),
        ("failed", [1, 2], "STOPPED"),
        ("stopped", [1, 2], "STOPPED"),
        # The stop prevents nothing when the only item is already in flight.
        ("stopped", [1], "SUCCEEDED"),
    ],
    ids=["succeeded", "failed", "stopped", "stopped-nothing-prevented"],
)
def test_a_parent_end_during_a_run_stops_it_and_leaves_the_operation_started(
    how: str, items: list[int], run_status: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from aws_durable_execution_sdk_python_testing.dmap.engine import (
        DistributedMapEngine,
    )

    closes: list[OperationStatus] = []
    close = DistributedMapEngine._close  # noqa: SLF001

    def record_close(self: DistributedMapEngine, status: OperationStatus) -> None:
        closes.append(status)
        close(self, status)

    monkeypatch.setattr(DistributedMapEngine, "_close", record_close)
    entered, release = threading.Event(), threading.Event()
    processed: list[int] = []

    def block_item(item: int, item_ctx: Any) -> int:
        entered.set()
        assert release.wait(10)
        processed.append(item)
        return item

    def blocking(event: dict, context: Any) -> dict:
        return process_distributed_map_items(event, block_item)

    @durable_execution
    def parent(event: Any, context: DurableContext) -> str:
        context.distributed_map(
            items,
            DistributedMapProcessor.report_item_outcomes("blocking", batch_size=1),
            max_concurrency=1,
            name="map",
        )
        return "not-reached"

    with DurableFunctionTestRunner(handler=parent) as runner:
        try:
            runner.register_function("blocking", blocking)
            arn = runner.run_async(input="{}", execution_timeout=60)
            assert entered.wait(10)
            runs = runner._executor._distributed_map_runs  # noqa: SLF001
            (run,) = runs._runs.values()  # noqa: SLF001
            lane, engine = run.lane, run.engine
            _end_parent(runner._executor, arn, how)  # noqa: SLF001
            result = runner.wait_for_result(arn, timeout=10)
            _wait_until(lambda: engine.state.parent_ended)
            release.set()
            _wait_until(lambda: engine.state.closed)
            history = runner.get_execution_history(arn, include_execution_data=True)
        finally:
            release.set()

    # Item 2 never starts, because no processor call starts after the parent end.
    assert processed == [1]
    assert closes == [OperationStatus[run_status]]
    assert engine.state.cause is not None
    assert engine.state.cause.error_type == "ParentExecutionEnded"
    assert result.get_distributed_map("map").status is OperationStatus.STARTED
    assert [
        e.event_type
        for e in history.events
        if e.event_type.startswith("DistributedMap")
    ] == ["DistributedMapStarted"]
    lane._thread.join(5)  # noqa: SLF001
    assert not lane.is_running()


def test_a_parent_that_ends_before_its_run_registers_stops_the_run(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from aws_durable_execution_sdk_python_testing.dmap.engine import (
        DistributedMapEngine,
    )
    from aws_durable_execution_sdk_python_testing.dmap.registry import (
        DistributedMapRuns,
    )

    from aws_durable_execution_sdk_python_testing.dmap.actions import (
        StartChunk,
        StartGroup,
        StartPreflight,
    )

    started: list[str] = []
    original_carry_out = DistributedMapEngine._carry_out  # noqa: SLF001

    def record(self: DistributedMapEngine, action: Any) -> bool:
        if isinstance(action, StartPreflight | StartChunk | StartGroup):
            started.append(type(action).__name__)
        return original_carry_out(self, action)

    monkeypatch.setattr(DistributedMapEngine, "_carry_out", record)
    engines: list[DistributedMapEngine] = []
    original_register = DistributedMapRuns.start

    def register(self: DistributedMapRuns, *args: Any) -> bool:
        engines.append(args[2])
        return original_register(self, *args)

    monkeypatch.setattr(DistributedMapRuns, "start", register)
    original_start_engine = Executor._start_distributed_map_engine  # noqa: SLF001

    def end_parent_then_start(self: Executor, run: Any, *args: Any) -> None:
        # The run exists and its operation is STARTED, but it is not registered.
        self.stop_execution(run.execution_arn)
        original_start_engine(self, run, *args)

    monkeypatch.setattr(
        Executor, "_start_distributed_map_engine", end_parent_then_start
    )
    calls: list[dict] = []

    def counting(event: dict, context: Any) -> dict:
        calls.append(event)
        return doubler(event, context)

    @durable_execution
    def parent(event: Any, context: DurableContext) -> str:
        context.distributed_map(
            [1, 2],
            DistributedMapProcessor.report_item_outcomes("counting"),
            max_concurrency=1,
            name="map",
        )
        return "not-reached"

    with DurableFunctionTestRunner(handler=parent) as runner:
        runner.register_function("counting", counting)
        arn = runner.run_async(input="{}", execution_timeout=60)
        result = runner.wait_for_result(arn, timeout=20)
        _wait_until(lambda: bool(engines) and engines[0].state.closed)

    (engine,) = engines
    assert result.status is InvocationStatus.FAILED
    assert started == []
    assert calls == []
    assert engine.state.status.name == "STOPPED"
    assert engine.state.cause is not None
    assert engine.state.cause.error_type == "ParentExecutionEnded"


def test_a_replay_while_the_run_is_active_sees_the_operation_started() -> None:
    invocations: list[int] = []
    seen: list[OperationStatus | None] = []
    holder: dict[str, Any] = {}

    def map_status() -> OperationStatus | None:
        from aws_durable_execution_sdk_python.lambda_service import OperationType

        operations = holder["executor"].get_execution(holder["arn"]).operations
        found = [
            o for o in operations if o.operation_type == OperationType.DISTRIBUTED_MAP
        ]
        return found[0].status if found else None

    def wait_for_replay(item: int, item_ctx: Any) -> int:
        # The wait branch's re-invocation replays the map while this call runs.
        _wait_until(lambda: "arn" in holder and len(invocations) >= 2)
        seen.append(map_status())
        return item

    def blocking(event: dict, context: Any) -> dict:
        return process_distributed_map_items(event, wait_for_replay)

    def map_branch(ctx: DurableContext) -> Any:
        summary = ctx.distributed_map(
            [1],
            DistributedMapProcessor.report_item_outcomes("blocking", batch_size=1),
            max_concurrency=1,
            name="map",
        )
        return summary.status.value

    def wait_branch(ctx: DurableContext) -> Any:
        ctx.wait(Duration.from_seconds(1))
        return "waited"

    @durable_execution
    def parent(event: Any, context: DurableContext) -> list:
        invocations.append(1)
        return context.parallel([map_branch, wait_branch], name="both").get_results()

    with DurableFunctionTestRunner(handler=parent) as runner:
        runner.register_function("blocking", blocking)
        holder["executor"] = runner._executor  # noqa: SLF001
        arn = runner.run_async(input="{}", execution_timeout=30)
        holder["arn"] = arn
        result = runner.wait_for_result(arn, timeout=30)
        history = runner.get_execution_history(arn, include_execution_data=True)

    assert json.loads(result.result or "") == ["SUCCEEDED", "waited"]
    assert seen == [OperationStatus.STARTED]
    assert len(invocations) >= 3
    # The replay started no second run.
    assert [
        e.event_type
        for e in history.events
        if e.event_type.startswith("DistributedMap")
    ] == ["DistributedMapStarted", "DistributedMapSucceeded"]


def test_closing_the_runner_during_a_run_stops_it_and_applies_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from aws_durable_execution_sdk_python_testing.dmap.engine import (
        DistributedMapEngine,
    )
    from aws_durable_execution_sdk_python_testing.dmap.events import TimedOut

    rules: list[Any] = []
    applied: list[Any] = []
    pass_events = DistributedMapEngine._pass_events  # noqa: SLF001

    def record_rule(self: DistributedMapEngine, entries: Any) -> Any:
        # Each event is recorded as the pass reaches it, before its rule applies.
        for event in pass_events(self, entries):
            if not self.state.closed:
                rules.append(event)
            yield event

    monkeypatch.setattr(DistributedMapEngine, "_pass_events", record_rule)
    monkeypatch.setattr(
        Executor,
        "_apply_distributed_map_completion",
        lambda self, *args: applied.append(args),
    )
    entered, release = threading.Event(), threading.Event()
    finished = threading.Event()

    def block_item(item: int, item_ctx: Any) -> int:
        try:
            entered.set()
            assert release.wait(10)
        finally:
            finished.set()
        return item

    def blocking(event: dict, context: Any) -> dict:
        return process_distributed_map_items(event, block_item)

    @durable_execution
    def parent(event: Any, context: DurableContext) -> str:
        context.distributed_map(
            [1, 2],
            DistributedMapProcessor.report_item_outcomes("blocking", batch_size=1),
            max_concurrency=1,
            name="map",
        )
        return "not-reached"

    runner = DurableFunctionTestRunner(handler=parent)
    runner.register_function("blocking", blocking)
    try:
        runner.run_async(input="{}", execution_timeout=60)
        assert entered.wait(10)
        runs = runner._executor._distributed_map_runs  # noqa: SLF001
        (run,) = runs._runs.values()  # noqa: SLF001
        lane, engine = run.lane, run.engine
        (timeout_id,) = engine.state.timers
        runner.close()
        rules_at_close = len(rules)
        # The closed runner stopped the lane. So no pass can run after this join.
        lane._thread.join(5)  # noqa: SLF001
        assert not lane.is_running()

        release.set()
        # What the run timeout's callback does when it fires.
        engine._post(TimedOut(timeout_id))  # noqa: SLF001
    finally:
        release.set()
        runner.close()
    assert finished.wait(10)

    assert len(rules) == rules_at_close
    assert not engine.state.closed
    assert applied == []


# region Durable processors

DURABLE_PROCESSOR = "durable-doubler"
# The item-stopped error, also the stop error of every durable child.
ITEM_STOPPED_ERROR = ErrorObject(
    message="The distributed map run ended before the item completed.",
    type="ItemStoppedByDistributedMap",
    data=None,
    stack_trace=None,
)


def _children(runner: DurableFunctionTestRunner, name: str) -> list[Any]:
    """The persisted child executions of the durable processor ``name``, oldest first."""
    store = runner._store  # noqa: SLF001
    found = [e for e in store.list_all() if e.start_input.function_name == name]
    return sorted(
        found, key=lambda e: e.get_operation_execution_started().start_timestamp
    )


def _child_name(prefix: str, run_id: str, batch: int, attempt: int) -> str:
    import hashlib

    digest = hashlib.sha256(f"{run_id}/{batch}/{attempt}".encode()).hexdigest()
    return f"{prefix}_{digest[:27]}"


def _map_parent(
    processor: DistributedMapProcessor,
    items: list[int],
    *,
    max_concurrency: int = 1,
    config: DistributedMapConfig | None = None,
) -> Any:
    @durable_execution
    def parent(event: Any, context: DurableContext) -> dict:
        summary = context.distributed_map(
            items,
            processor,
            max_concurrency=max_concurrency,
            name="durable",
            config=config or DistributedMapResultConfig(),
        )
        errors = [
            item.error.type if item.error else None
            for item in getattr(summary, "all", [])
        ]
        messages = [
            item.error.message if item.error else None
            for item in getattr(summary, "all", [])
        ]
        return {**summary_of(summary), "errors": errors, "messages": messages}

    return parent


def _run_with_runner(
    parent: Any, durable: dict[str, Any], **register: Any
) -> tuple[DurableFunctionTestResult, DurableFunctionTestRunner]:
    runner = DurableFunctionTestRunner(handler=parent)
    for name, handler in durable.items():
        runner.register_durable_function(name, handler, **register)
    try:
        result = runner.run(input=json.dumps({}), execution_timeout=60)
    finally:
        runner.close()
    return result, runner


def test_durable_processor_run_succeeds_through_one_child_per_batch() -> None:
    parent = _map_parent(
        DistributedMapProcessor.report_item_outcomes(DURABLE_PROCESSOR, batch_size=1),
        [1, 2, 3],
    )
    result, runner = _run_with_runner(parent, {DURABLE_PROCESSOR: durable_doubler})

    body = json.loads(result.result or "")
    assert (body["status"], body["success"]) == ("SUCCEEDED", 3)
    run_arn = result.get_distributed_map("durable").distributed_map_run_arn or ""
    run_id = run_arn.rpartition("/distributed-map-run/")[2]
    children = _children(runner, DURABLE_PROCESSOR)
    assert [c.start_input.execution_name for c in children] == [
        _child_name(run_id, run_id, batch, 1) for batch in range(3)
    ]
    assert all(c.current_status().value == "SUCCEEDED" for c in children)
    # A distributed map child is no chained-invoke child.
    assert all(c.parent_execution_arn is None for c in children)
    # With MaxConcurrency 1, each child starts only after the child before it ended.
    ops = [c.get_operation_execution_started() for c in children]
    for earlier, later in zip(ops, ops[1:], strict=False):
        assert earlier.end_timestamp is not None
        assert later.start_timestamp >= earlier.end_timestamp


def test_durable_child_output_has_no_chained_invoke_cap() -> None:
    big = "x" * 1_100_000

    @durable_execution
    def big_output(event: dict, context: DurableContext) -> dict:
        process_distributed_map_items(context, event, lambda d, item, i: item)
        return {"pad": big}

    parent = _map_parent(DistributedMapProcessor.report_batch_outcome("big"), [1])
    result, runner = _run_with_runner(parent, {"big": big_output})

    assert json.loads(result.result or "")["status"] == "SUCCEEDED"
    (child,) = _children(runner, "big")
    assert child.current_status().value == "SUCCEEDED"


def test_failed_durable_child_fails_its_items_with_the_child_error() -> None:
    @durable_execution
    def failing(event: dict, context: DurableContext) -> dict:
        msg = "child broke"
        raise RuntimeError(msg)

    parent = _map_parent(
        DistributedMapProcessor.report_item_outcomes(
            "failing", retry=DistributedMapProcessorRetryConfig(max_retry_attempts=1)
        ),
        [1],
        config=DistributedMapResultConfig(
            completion_config=DistributedMapCompletionConfig.failure_percentage(100)
        ),
    )
    result, runner = _run_with_runner(parent, {"failing": failing})

    body = json.loads(result.result or "")
    assert (body["failure"], body["messages"]) == (1, ["child broke"])
    # One retry gives two children, the second with attempt 2.
    assert len(_children(runner, "failing")) == 2


def test_timed_out_durable_child_fails_its_items() -> None:
    release = threading.Event()
    finished = threading.Event()

    @durable_execution
    def slow(event: dict, context: DurableContext) -> dict:
        # The invocation outlives the child's 1-second execution timeout.
        try:
            release.wait(5)
        finally:
            finished.set()
        return {}

    parent = _map_parent(
        DistributedMapProcessor.report_item_outcomes(
            "slow", retry=DistributedMapProcessorRetryConfig(max_retry_attempts=0)
        ),
        [1],
        config=DistributedMapResultConfig(
            completion_config=DistributedMapCompletionConfig.failure_percentage(100)
        ),
    )
    try:
        result, runner = _run_with_runner(parent, {"slow": slow}, execution_timeout=1)
    finally:
        release.set()
    assert finished.wait(5)

    body = json.loads(result.result or "")
    assert (body["failure"], body["messages"]) == (
        1,
        ["Execution timed out after 1 seconds."],
    )
    (child,) = _children(runner, "slow")
    assert child.current_status().value == "TIMED_OUT"


def test_stopped_durable_child_fails_its_items_and_is_not_retried() -> None:
    entered, release = threading.Event(), threading.Event()
    finished = threading.Event()

    @durable_execution
    def blocking(event: dict, context: DurableContext) -> dict:
        try:
            entered.set()
            release.wait(10)
        finally:
            finished.set()
        return {}

    parent = _map_parent(
        DistributedMapProcessor.report_item_outcomes(
            "blocking", retry=DistributedMapProcessorRetryConfig(max_retry_attempts=3)
        ),
        [1],
        config=DistributedMapResultConfig(
            completion_config=DistributedMapCompletionConfig.failure_percentage(100)
        ),
    )
    stop_error = ErrorObject(
        message="stopped by test", type="Test", data=None, stack_trace=None
    )
    with DurableFunctionTestRunner(handler=parent) as runner:
        try:
            runner.register_durable_function("blocking", blocking)
            arn = runner.run_async(input="{}", execution_timeout=60)
            assert entered.wait(10)
            (child,) = _children(runner, "blocking")
            runner._executor.stop_execution(child.durable_execution_arn, stop_error)  # noqa: SLF001
            result = runner.wait_for_result(arn, timeout=20)
            release.set()
            children = _children(runner, "blocking")
        finally:
            release.set()
    assert finished.wait(10)

    body = json.loads(result.result or "")
    assert (body["failure"], body["errors"]) == (1, ["Test"])
    assert len(children) == 1


def test_processor_registered_again_fails_the_next_batch_as_replaced() -> None:
    holder: dict[str, Any] = {}

    @durable_execution
    def replacing(event: dict, context: DurableContext) -> dict:
        # Registering the name again makes a new registration.
        holder["runner"].register_durable_function("replacing", replacing)
        return process_distributed_map_items(context, event, lambda d, item, i: item)

    parent = _map_parent(
        DistributedMapProcessor.report_item_outcomes("replacing", batch_size=1),
        [1, 2],
        config=DistributedMapResultConfig(
            completion_config=DistributedMapCompletionConfig.failure_percentage(100)
        ),
    )
    with DurableFunctionTestRunner(handler=parent) as runner:
        holder["runner"] = runner
        runner.register_durable_function("replacing", replacing)
        result = runner.run(input="{}", execution_timeout=60)

    body = json.loads(result.result or "")
    assert (body["success"], body["failure"]) == (1, 1)
    assert body["errors"] == [None, "ProcessorFunctionReplaced"]
    assert body["messages"][1] == (
        "The processor function was deleted and recreated after the distributed map run started."
    )


def _pausing_processor(attempts: list[int]) -> Any:
    from aws_durable_execution_sdk_python.config import StepConfig
    from aws_durable_execution_sdk_python.retries import RetryDecision

    def flaky(step_context: Any) -> str:
        attempts.append(step_context.attempt)
        if step_context.attempt == 1:
            msg = "first attempt fails"
            raise RuntimeError(msg)
        return "ok"

    def pause_on_failure(_error: Exception, _attempt: int) -> RetryDecision:
        return RetryDecision.retry(Duration.from_seconds(1), pause=True)

    @durable_execution
    def pausing(event: dict, context: DurableContext) -> dict:
        return process_distributed_map_items(
            context,
            event,
            lambda d, item, i: d.step(
                flaky, name="flaky", config=StepConfig(retry_strategy=pause_on_failure)
            ),
        )

    return pausing


def _drain_lanes(runner: DurableFunctionTestRunner, child_arn: str) -> None:
    """Wait until the child's lane and every run lane finish their queued tasks."""
    from aws_durable_execution_sdk_python_testing.worker.checkpoint_tasks import (
        CallableTask,
    )

    executor = runner._executor  # noqa: SLF001
    executor._registry.submit(child_arn, CallableTask(lambda: None)).result(10)  # noqa: SLF001
    _drain_run_lanes(runner)


def _drain_run_lanes(runner: DurableFunctionTestRunner) -> None:
    """Wait until every running run lane finishes its queued tasks."""
    runs = runner._executor._distributed_map_runs  # noqa: SLF001
    with runs._lock:  # noqa: SLF001
        lanes = [run.lane for run in runs._runs.values()]  # noqa: SLF001
    for lane in lanes:
        if lane.is_running():
            lane.submit(lambda: None).result(10)


def _engine_of(runner: DurableFunctionTestRunner) -> Any:
    runs = runner._executor._distributed_map_runs  # noqa: SLF001
    _wait_until(lambda: len(runs._runs) == 1)  # noqa: SLF001
    (run,) = runs._runs.values()  # noqa: SLF001
    engine = run.engine
    return engine


def test_a_paused_durable_child_holds_its_slot_until_resumed() -> None:
    attempts: list[int] = []
    parent = _map_parent(DistributedMapProcessor.report_item_outcomes("pausing"), [1])
    with DurableFunctionTestRunner(handler=parent) as runner:
        runner.register_durable_function("pausing", _pausing_processor(attempts))
        arn = runner.run_async(input="{}", execution_timeout=60)
        engine = _engine_of(runner)
        _wait_until(lambda: any(c.is_paused for c in _children(runner, "pausing")))
        (child,) = _children(runner, "pausing")
        _drain_lanes(runner, child.durable_execution_arn)
        assert len(engine.state.in_flight) == 1
        assert not engine.state.closed
        runner.resume_execution(child.durable_execution_arn)
        result = runner.wait_for_result(arn, timeout=20)

    body = json.loads(result.result or "")
    assert (body["status"], body["success"]) == ("SUCCEEDED", 1)
    assert attempts == [1, 2]


def test_a_paused_durable_child_is_stopped_when_the_run_times_out() -> None:
    attempts: list[int] = []
    parent = _map_parent(
        DistributedMapProcessor.report_item_outcomes("pausing"),
        [1],
        config=DistributedMapResultConfig(timeout=Duration.from_seconds(1)),
    )
    with DurableFunctionTestRunner(handler=parent) as runner:
        runner.register_durable_function("pausing", _pausing_processor(attempts))
        arn = runner.run_async(input="{}", execution_timeout=60)
        engine = _engine_of(runner)
        _wait_until(lambda: engine.state.drain_timer_id is not None)
        (child,) = _children(runner, "pausing")
        assert child.is_paused
        # What the 900-second drain timer posts when it fires.
        engine._post(DrainOver(engine.state.drain_timer_id))  # noqa: SLF001
        result = runner.wait_for_result(arn, timeout=20)
        _wait_until(lambda: _children(runner, "pausing")[0].is_complete)
        (child,) = _children(runner, "pausing")

    body = json.loads(result.result or "")
    assert (body["status"], body["failure"]) == ("TIMED_OUT", 1)
    assert body["errors"] == ["ItemStoppedByDistributedMap"]
    assert child.current_status().value == "STOPPED"
    assert child.result.error.type == "ItemStoppedByDistributedMap"


def _blocking_processor() -> tuple[
    Any, threading.Event, threading.Event, threading.Event
]:
    """A durable processor that blocks until released.

    It returns the handler and its ``entered``, ``release`` and ``finished``
    events.
    """
    entered, release = threading.Event(), threading.Event()
    finished = threading.Event()

    @durable_execution
    def blocking(event: dict, context: DurableContext) -> dict:
        try:
            entered.set()
            release.wait(10)
        finally:
            finished.set()
        return process_distributed_map_items(context, event, lambda d, item, i: item)

    return blocking, entered, release, finished


def test_a_parent_end_during_a_durable_batch_stops_the_run_and_its_children() -> None:
    blocking, entered, release, finished = _blocking_processor()
    parent = _map_parent(
        DistributedMapProcessor.report_item_outcomes("blocking", batch_size=1), [1]
    )
    with DurableFunctionTestRunner(handler=parent) as runner:
        try:
            runner.register_durable_function("blocking", blocking)
            arn = runner.run_async(input="{}", execution_timeout=60)
            assert entered.wait(10)
            engine = _engine_of(runner)
            _end_parent(runner._executor, arn, "stopped")  # noqa: SLF001
            _wait_until(lambda: engine.state.drain_timer_id is not None)
            engine._post(DrainOver(engine.state.drain_timer_id))  # noqa: SLF001
            _wait_until(lambda: engine.state.closed)
            (child,) = _children(runner, "blocking")
            release.set()
        finally:
            release.set()
    assert finished.wait(10)

    assert engine.state.status.value == "STOPPED"
    assert engine.state.cause is not None
    assert engine.state.cause.error_type == "ParentExecutionEnded"
    assert child.current_status().value == "STOPPED"
    assert child.result.error == ITEM_STOPPED_ERROR
    assert engine.state.failed == 1


def test_close_stops_a_child_launched_during_the_forced_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A hold keeps the batch task in the gate while the forced close
    # runs. Before Close, the task registers and launches its child.
    hold = _Hold()
    returned = _hold_register(monkeypatch, hold)
    launched = _record_launches(monkeypatch)
    blocking, entered, release, finished = _blocking_processor()
    parent = _map_parent(
        DistributedMapProcessor.report_item_outcomes("blocking", batch_size=1), [1]
    )
    with DurableFunctionTestRunner(handler=parent) as runner:
        try:
            runner.register_durable_function("blocking", blocking)
            arn = runner.run_async(input="{}", execution_timeout=60)
            assert hold.reached.wait(10)
            engine = _engine_of(runner)
            close = engine._close  # noqa: SLF001
            at_close: list[tuple[int, int]] = []

            def launch_then_close(status: Any) -> None:
                hold.release.set()
                _wait_until(
                    lambda: any(
                        c.durable_execution_arn in launched
                        for c in _children(runner, "blocking")
                    )
                )
                at_close.append((engine.state.succeeded, engine.state.failed))
                close(status)

            engine._close = launch_then_close  # noqa: SLF001
            engine._post(object())  # noqa: SLF001
            result = runner.wait_for_result(arn, timeout=20)
            _wait_until(lambda: _children(runner, "blocking")[0].is_complete)
            (child,) = _children(runner, "blocking")
            _drain_lanes(runner, child.durable_execution_arn)
            counts = (engine.state.succeeded, engine.state.failed)
            release.set()
        finally:
            hold.release.set()
            release.set()
    # The child can stop before its handler runs.
    assert not entered.is_set() or finished.wait(10)

    assert returned == [True]
    assert child.current_status().value == "STOPPED"
    assert child.result.error == ITEM_STOPPED_ERROR
    # The child's completion found no link and posted nothing.
    assert at_close == [counts] == [(0, 1)]
    body = json.loads(result.result or "")
    assert (body["status"], body["error_type"]) == ("FAILED", "InternalError")


# Child-start gate. A hook holds one batch task after _create_execution and
# before register_child.


class _Hold:
    def __init__(self) -> None:
        self.reached = threading.Event()
        self.release = threading.Event()


def _hold_register(monkeypatch: pytest.MonkeyPatch, hold: _Hold) -> list[bool]:
    from aws_durable_execution_sdk_python_testing.dmap.registry import (
        DistributedMapRuns,
    )

    original = DistributedMapRuns.register_child
    returned: list[bool] = []

    def register(self: Any, *args: Any) -> bool:
        hold.reached.set()
        assert hold.release.wait(10)
        returned.append(original(self, *args))
        return returned[-1]

    monkeypatch.setattr(DistributedMapRuns, "register_child", register)
    return returned


def _record_launches(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    original = Executor._launch_execution  # noqa: SLF001
    launched: list[str] = []

    def launch(self: Executor, execution: Any, timeout: int) -> None:
        launched.append(execution.durable_execution_arn)
        original(self, execution, timeout)

    monkeypatch.setattr(Executor, "_launch_execution", launch)
    return launched


def _assert_children_launched_or_terminal(
    runner: DurableFunctionTestRunner,
    launched: list[str],
    name: str = DURABLE_PROCESSOR,
) -> None:
    for child in _children(runner, name):
        assert child.is_complete or child.durable_execution_arn in launched


def _timed_out_parent(name: str = DURABLE_PROCESSOR) -> Any:
    return _map_parent(
        DistributedMapProcessor.report_item_outcomes(name),
        [1],
        config=DistributedMapResultConfig(timeout=Duration.from_seconds(1)),
    )


def _force_close(runner: DurableFunctionTestRunner) -> Any:
    """Make a rule raise, so the run takes the forced close."""
    engine = _engine_of(runner)
    engine._post(object())  # noqa: SLF001
    _wait_until(lambda: engine.state.closed)
    return engine


def test_gate_a_child_registered_after_a_forced_close_is_stopped_unlaunched(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hold = _Hold()
    returned = _hold_register(monkeypatch, hold)
    launched = _record_launches(monkeypatch)
    parent = _map_parent(
        DistributedMapProcessor.report_item_outcomes(DURABLE_PROCESSOR), [1]
    )
    with DurableFunctionTestRunner(handler=parent) as runner:
        try:
            runner.register_durable_function(DURABLE_PROCESSOR, durable_doubler)
            arn = runner.run_async(input="{}", execution_timeout=60)
            assert hold.reached.wait(10)
            engine = _force_close(runner)
            counts = (engine.state.succeeded, engine.state.failed)
            handled: list[Any] = []
            original_handle = engine.handle

            def handle(entries: Any) -> None:
                handled.extend(entries)
                original_handle(entries)

            engine.handle = handle
            hold.release.set()
            result = runner.wait_for_result(arn, timeout=20)
            _wait_until(lambda: _children(runner, DURABLE_PROCESSOR)[0].is_complete)
            (child,) = _children(runner, DURABLE_PROCESSOR)
            _drain_lanes(runner, child.durable_execution_arn)

            assert returned == [False]
            assert child.durable_execution_arn not in launched
            assert child.current_status().value == "STOPPED"
            assert child.result.error == ITEM_STOPPED_ERROR
            assert handled == []
            assert (engine.state.succeeded, engine.state.failed) == counts
            _assert_children_launched_or_terminal(runner, launched)
        finally:
            hold.release.set()
    body = json.loads(result.result or "")
    assert (body["status"], body["error_type"], body["errors"]) == (
        "FAILED",
        "InternalError",
        ["ItemStoppedByDistributedMap"],
    )


def test_gate_a_drain_window_close_waits_for_a_child_start_in_the_gate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hold = _Hold()
    returned = _hold_register(monkeypatch, hold)
    launched = _record_launches(monkeypatch)
    stops: list[str] = []
    original_stop = Executor._stop_distributed_map_child  # noqa: SLF001

    def stop(self: Executor, arn: str, error: Any) -> None:
        stops.append(arn)
        original_stop(self, arn, error)

    monkeypatch.setattr(Executor, "_stop_distributed_map_child", stop)
    blocking, entered, release, finished = _blocking_processor()
    with DurableFunctionTestRunner(handler=_timed_out_parent("blocking")) as runner:
        try:
            runner.register_durable_function("blocking", blocking)
            arn = runner.run_async(input="{}", execution_timeout=60)
            assert hold.reached.wait(10)
            engine = _engine_of(runner)
            _wait_until(lambda: engine.state.drain_timer_id is not None)
            engine._post(DrainOver(engine.state.drain_timer_id))  # noqa: SLF001
            _wait_until(lambda: engine.state.in_flight_work_stopped)
            _drain_run_lanes(runner)
            # The open group can still start a child. So the run neither closes nor stops.
            assert not engine.state.closed
            assert not engine.state.children_stopped
            assert stops == []
            hold.release.set()
            result = runner.wait_for_result(arn, timeout=20)
            (child,) = _children(runner, "blocking")
            release.set()

            assert returned == [True]
            assert child.durable_execution_arn in launched
            assert stops == [child.durable_execution_arn]
            assert child.current_status().value == "STOPPED"
            _assert_children_launched_or_terminal(runner, launched, "blocking")
        finally:
            hold.release.set()
            release.set()
    # The child can stop before its handler runs.
    assert not entered.is_set() or finished.wait(10)
    body = json.loads(result.result or "")
    assert (body["status"], body["errors"]) == (
        "TIMED_OUT",
        ["ItemStoppedByDistributedMap"],
    )


def test_gate_shutdown_waits_for_a_child_start_to_finish(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hold = _Hold()
    returned = _hold_register(monkeypatch, hold)
    launched = _record_launches(monkeypatch)
    parent = _map_parent(
        DistributedMapProcessor.report_item_outcomes(DURABLE_PROCESSOR), [1]
    )
    runner = DurableFunctionTestRunner(handler=parent)
    try:
        runner.register_durable_function(DURABLE_PROCESSOR, durable_doubler)
        runner.run_async(input="{}", execution_timeout=60)
        assert hold.reached.wait(10)
        runs = runner._executor._distributed_map_runs  # noqa: SLF001
        starts_at_shutdown_end: list[list[bool]] = []

        def shut_down() -> None:
            runner._executor.shutdown()  # noqa: SLF001
            starts_at_shutdown_end.append(list(returned))

        shutdown = threading.Thread(target=shut_down)
        try:
            shutdown.start()
            _wait_until(lambda: runner._executor._closing)  # noqa: SLF001
            shutdown.join(0.5)
            assert shutdown.is_alive()
            hold.release.set()
            shutdown.join(10)
        finally:
            hold.release.set()
            if shutdown.ident is not None:
                shutdown.join(10)

        # Shutdown ended only after the held child start returned.
        assert starts_at_shutdown_end == [[True]]

        assert not shutdown.is_alive()
        assert returned == [True]
        (child,) = _children(runner, DURABLE_PROCESSOR)
        assert child.durable_execution_arn in launched
        assert runs._links == {}  # noqa: SLF001
        _assert_children_launched_or_terminal(runner, launched)
    finally:
        hold.release.set()
        runner.close()


def test_gate_a_child_start_after_shutdown_creates_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from aws_durable_execution_sdk_python_testing.dmap.activities import ChildStart
    from aws_durable_execution_sdk_python_testing.function_targets import (
        FunctionConfig,
        FunctionTarget,
    )

    created: list[Any] = []
    monkeypatch.setattr(
        Executor,
        "_create_execution",
        lambda self, *args, **kwargs: created.append(args),
    )
    with DurableFunctionTestRunner(handler=durable_doubler) as runner:
        executor = runner._executor  # noqa: SLF001
        executor.shutdown()
        started = executor._start_distributed_map_child(  # noqa: SLF001
            "parent",
            "run",
            ChildStart(
                target=FunctionTarget(DURABLE_PROCESSOR, None, None, None),
                config=FunctionConfig(is_durable=True),
                execution_name="name",
                payload="{}",
                account_id="123456789012",
                batch=0,
                attempt=1,
            ),
        )

    assert started is None
    assert created == []


def test_gate_shutdown_waits_for_the_stop_of_an_unlaunched_child(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    hold = _Hold()
    _hold_register(monkeypatch, hold)
    launched = _record_launches(monkeypatch)
    stop_hold = _Hold()
    original_stop = Executor._apply_stop  # noqa: SLF001

    order: list[str] = []

    def apply_stop(self: Executor, arn: str, error: Any) -> Any:
        if error != ITEM_STOPPED_ERROR:
            return original_stop(self, arn, error)
        stop_hold.reached.set()
        assert stop_hold.release.wait(10)
        result = original_stop(self, arn, error)
        order.append("stop")
        return result

    monkeypatch.setattr(Executor, "_apply_stop", apply_stop)
    parent = _map_parent(
        DistributedMapProcessor.report_item_outcomes(DURABLE_PROCESSOR), [1]
    )
    runner = DurableFunctionTestRunner(handler=parent)
    try:
        runner.register_durable_function(DURABLE_PROCESSOR, durable_doubler)
        runner.run_async(input="{}", execution_timeout=60)
        assert hold.reached.wait(10)
        _force_close(runner)
        hold.release.set()
        assert stop_hold.reached.wait(10)

        def shut_down() -> None:
            runner._executor.shutdown()  # noqa: SLF001
            order.append("shutdown")

        shutdown = threading.Thread(target=shut_down)
        try:
            shutdown.start()
            _wait_until(lambda: runner._executor._closing)  # noqa: SLF001
            shutdown.join(0.5)
            assert shutdown.is_alive()
            stop_hold.release.set()
            shutdown.join(10)
        finally:
            stop_hold.release.set()
            if shutdown.ident is not None:
                shutdown.join(10)

        # Shutdown ended only after the held stop finished.
        assert order == ["stop", "shutdown"]

        assert not shutdown.is_alive()
        (child,) = _children(runner, DURABLE_PROCESSOR)
        assert child.current_status().value == "STOPPED"
        _assert_children_launched_or_terminal(runner, launched)
    finally:
        hold.release.set()
        stop_hold.release.set()
        runner.close()


# endregion


# region Qualified durable reader

QUALIFIED_READER = "reader:1"


def _reader_parent() -> Any:
    @durable_execution
    def parent(event: Any, context: DurableContext) -> dict:
        result: DistributedMapResult = context.distributed_map(
            DistributedMapSource.reader_function(QUALIFIED_READER, initial_state="ok"),
            DistributedMapProcessor.report_item_outcomes("upper"),
            max_concurrency=1,
            name="durable-read",
            config=DistributedMapResultConfig(),
        )
        return {"summary": summary_of(result), "results": result.get_results()}

    return parent


def _upper(event: dict, context: Any) -> dict:
    return process_distributed_map_items(event, lambda item, item_ctx: item.upper())


def _reader_runner(reader: Any, **register: Any) -> DurableFunctionTestRunner:
    runner = DurableFunctionTestRunner(handler=_reader_parent())
    runner.register_function("upper", _upper)
    runner.register_durable_function("reader", reader, **register)
    return runner


def _run_reader_parent(reader: Any, **register: Any) -> tuple[dict, list[Any]]:
    with _reader_runner(reader, **register) as runner:
        result = runner.run(input=json.dumps({}), execution_timeout=60)
        executions = _children(runner, "reader")
    return json.loads(result.result or ""), executions


def _callback_reader(event: dict, context: DurableContext) -> dict:
    context.create_callback(name="never").result()
    return {}


def test_a_qualified_durable_reader_reads_pages_from_its_executions() -> None:
    events: list[dict] = []

    @durable_execution
    def reader(event: dict, context: DurableContext) -> dict:
        events.append(dict(event))

        def read_page(state: Any, max_items: int, reader_ctx: Any) -> ReaderPage:
            if state == "ok":
                return ReaderPage(items=["a", "b"], next_state="p2")
            return ReaderPage(items=["c"], next_state=None)

        return read_distributed_map_page(event, read_page)

    body, executions = _run_reader_parent(reader)

    assert body["summary"]["status"] == "SUCCEEDED"
    assert body["results"] == ["A", "B", "C"]
    # One reader execution per page call, each with its own generated name.
    assert len(executions) == 2
    assert len({e.start_input.execution_name for e in executions}) == 2
    assert all(e.start_input.function_qualifier == "1" for e in executions)
    # The state reaches the reader JSON-encoded, as the service sends it.
    assert events[0]["state"] == '"ok"'


READER_FAILED_PREFIX = "The distributed map run could not read its source: the reader function failed with "


def test_a_failing_durable_reader_is_retried_then_fails_the_source() -> None:
    @durable_execution
    def reader(event: dict, context: DurableContext) -> dict:
        msg = "durable reader failure"
        raise ValueError(msg)

    body, executions = _run_reader_parent(reader)

    assert [e.current_status().value for e in executions] == ["FAILED"] * 3
    assert body["summary"]["status"] == "FAILED"
    assert body["summary"]["error_type"] == "SourceReadFailed"
    assert body["summary"]["error_message"] == (
        READER_FAILED_PREFIX + "ValueError: durable reader failure"
    )
    assert body["summary"]["read"] == 0


def test_a_timed_out_durable_reader_fails_the_source_with_the_timeout_message() -> None:
    body, executions = _run_reader_parent(
        durable_execution(_callback_reader), execution_timeout=1
    )

    assert [e.current_status().value for e in executions] == ["TIMED_OUT"] * 3
    assert body["summary"]["error_type"] == "SourceReadFailed"
    assert body["summary"]["error_message"] == (
        READER_FAILED_PREFIX + "Unhandled: Execution timed out after 1 seconds."
    )


def test_a_stopped_durable_reader_fails_the_source_as_unhandled() -> None:
    with _reader_runner(durable_execution(_callback_reader)) as runner:
        arn = runner.run_async(input="{}", execution_timeout=60)
        for count in range(1, 4):
            _wait_until(lambda n=count: len(_children(runner, "reader")) == n)
            execution = _children(runner, "reader")[-1]
            runner._executor.stop_execution(execution.durable_execution_arn)  # noqa: SLF001
        result = runner.wait_for_result(arn, timeout=20)
        executions = _children(runner, "reader")

    body = json.loads(result.result or "")
    assert [e.current_status().value for e in executions] == ["STOPPED"] * 3
    assert body["summary"]["error_type"] == "SourceReadFailed"
    # A stopped reader execution keeps no message.
    assert body["summary"]["error_message"] == READER_FAILED_PREFIX + "Unhandled."


def test_a_durable_reader_that_waits_past_15_minutes_reads_its_page() -> None:
    @durable_execution
    def reader(event: dict, context: DurableContext) -> dict:
        # Skipped in skip mode. The reader's 1,800-second timeout is the limit.
        context.wait(Duration.from_seconds(1000))
        return read_distributed_map_page(
            event, lambda state, n, ctx: ReaderPage(items=["w1"], next_state=None)
        )

    body, executions = _run_reader_parent(reader, execution_timeout=1800)

    assert body["summary"]["status"] == "SUCCEEDED"
    assert body["results"] == ["W1"]
    assert [e.current_status().value for e in executions] == ["SUCCEEDED"]


def test_more_durable_reader_runs_than_target_pool_workers_all_complete() -> None:
    runs = 3

    @durable_execution
    def reader(event: dict, context: DurableContext) -> dict:
        item: str = context.invoke("tag", {}, name="tag")
        return read_distributed_map_page(
            event, lambda state, n, ctx: ReaderPage(items=[item], next_state=None)
        )

    with _reader_runner(reader) as runner:

        def tag(event: Any, context: Any) -> str:
            # Every run's page call waits on its reader execution at once.
            _wait_until(lambda: len(_children(runner, "reader")) == runs)
            return "x"

        runner.register_function("tag", tag)
        executor = runner._executor  # noqa: SLF001
        executor._target_pool.shutdown()  # noqa: SLF001
        executor._target_pool = DaemonThreadPool(  # noqa: SLF001
            max_workers=runs - 1, thread_name_prefix="durable-chained-invoke-target"
        )
        arns = [
            runner.run_async(
                input="{}", execution_timeout=60, execution_name=f"parent-{i}"
            )
            for i in range(runs)
        ]
        results = [runner.wait_for_result(arn, timeout=20) for arn in arns]

    for result in results:
        body = json.loads(result.result or "")
        assert body["summary"]["status"] == "SUCCEEDED"
        assert body["results"] == ["X"]


def test_a_parent_end_closes_the_run_and_leaves_the_reader_execution_running() -> None:
    with _reader_runner(durable_execution(_callback_reader)) as runner:
        arn = runner.run_async(input="{}", execution_timeout=60)
        _wait_until(lambda: len(_children(runner, "reader")) == 1)
        engine = _engine_of(runner)
        _end_parent(runner._executor, arn, "stopped")  # noqa: SLF001
        _wait_until(lambda: engine.state.closed)
        (execution,) = _children(runner, "reader")
        status = runner._executor.get_execution(  # noqa: SLF001
            execution.durable_execution_arn
        ).current_status()

    assert engine.state.status.value == "STOPPED"
    # The run stops only processor children, so the reader execution keeps running.
    assert status.value == "RUNNING"


# endregion


# region Child name held


def test_a_customer_execution_holding_a_child_name_fails_that_batch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from aws_durable_execution_sdk_python_testing.dmap.engine import (
        DistributedMapRun,
    )
    from aws_durable_execution_sdk_python_testing.model import (
        StartDurableExecutionInput,
    )

    run_id = "fixedrunid0000000000000a"
    monkeypatch.setattr(DistributedMapRun, "new_run_id", staticmethod(lambda: run_id))
    parent = _map_parent(
        DistributedMapProcessor.report_item_outcomes(
            DURABLE_PROCESSOR,
            batch_size=1,
            retry=DistributedMapProcessorRetryConfig(max_retry_attempts=3),
        ),
        [1, 2, 3],
        config=DistributedMapResultConfig(
            completion_config=DistributedMapCompletionConfig.failure_percentage(100)
        ),
    )
    with DurableFunctionTestRunner(handler=parent) as runner:
        runner.register_durable_function(DURABLE_PROCESSOR, durable_doubler)
        holder = runner._executor.start_execution(  # noqa: SLF001
            StartDurableExecutionInput(
                account_id="123456789012",
                function_name=DURABLE_PROCESSOR,
                function_qualifier="$LATEST",
                execution_name=_child_name(run_id, run_id, 0, 1),
                execution_timeout_seconds=60,
                execution_retention_period_days=1,
                input=json.dumps({}),
            )
        ).execution_arn
        result = runner.run(input=json.dumps({}), execution_timeout=60)
        children = _children(runner, DURABLE_PROCESSOR)

    body = json.loads(result.result or "")
    assert (body["success"], body["failure"]) == (2, 1)
    assert body["errors"] == ["DurableExecutionAlreadyStartedException", None, None]
    assert body["messages"] == [f"Execution already started: {holder}", None, None]
    # The holder and one child per other batch. Batch 0 never retries.
    assert len(children) == 3


# endregion
