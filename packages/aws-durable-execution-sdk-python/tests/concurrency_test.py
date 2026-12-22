"""Tests for the concurrency module."""

import contextvars
import hashlib
import json
import queue
import random
import threading
import time
from collections.abc import Callable
from functools import partial
from itertools import combinations
from unittest.mock import Mock, patch

import pytest

from aws_durable_execution_sdk_python.concurrency.executor import (
    ConcurrentExecutor,
)
from aws_durable_execution_sdk_python.concurrency.models import (
    BatchCompletionError,
    BatchItem,
    BatchItemStatus,
    BatchResult,
    Branch,
    BranchEventKind,
    BranchStatus,
    CompletionPolicy,
    CompletionRecord,
    CompletionReason,
    Executable,
    envelope_summary_generator,
)
from aws_durable_execution_sdk_python.config import (
    ChildConfig,
    CompletionConfig,
    CompletionDecision,
    CompletionItemStatus,
    CompletionOutcome,
    CompletionStatus,
    complete_batch,
    continue_batch,
    MapConfig,
    ParallelBranch,
    ParallelConfig,
    NestingType,
)
from tests.test_helpers import plugin_factory, plugin_invocation

from aws_durable_execution_sdk_python.context import (
    DurableContext,
    ExecutionContext,
)
from aws_durable_execution_sdk_python.exceptions import (
    BackgroundThreadError,
    ChildContextError,
    DurableOperationError,
    RetryableSerDesError,
    SerDesError,
    ValidationError,
    InvalidStateError,
    NonDeterministicExecutionError,
    OrphanedChildException,
    SuspendExecution,
    TimedSuspendExecution,
)
from aws_durable_execution_sdk_python.lambda_service import (
    DurableServiceClient,
    ErrorObject,
    Operation,
    OperationStatus,
    OperationSubType,
    OperationType,
)
from aws_durable_execution_sdk_python.identifier import (
    OperationIdentifier,
    OperationIdNamespace,
)
from aws_durable_execution_sdk_python.operation.child import child_handler
from aws_durable_execution_sdk_python.operation.map import MapExecutor
from aws_durable_execution_sdk_python.operation.parallel import (
    ParallelExecutor,
)
from aws_durable_execution_sdk_python.plugin import (
    DurableInstrumentationPlugin,
    PluginExecutor,
)
from aws_durable_execution_sdk_python.serdes import ExtendedTypeSerDes
from aws_durable_execution_sdk_python.state import (
    CheckpointedResult,
    ExecutionState,
)


class _StubNamespace(OperationIdNamespace):
    """Test namespace producing readable ids matching checkpoint fixtures."""

    def create_id_for_step(self, step: int) -> str:
        return f"op_{step}"


def test_batch_item_status_enum():
    """Test BatchItemStatus enum values."""
    assert BatchItemStatus.SUCCEEDED.value == "SUCCEEDED"
    assert BatchItemStatus.FAILED.value == "FAILED"
    assert BatchItemStatus.STARTED.value == "STARTED"


def test_completion_reason_enum():
    """Test CompletionReason enum values."""
    assert CompletionReason.ALL_COMPLETED.value == "ALL_COMPLETED"
    assert CompletionReason.MIN_SUCCESSFUL_REACHED.value == "MIN_SUCCESSFUL_REACHED"
    assert (
        CompletionReason.FAILURE_TOLERANCE_EXCEEDED.value
        == "FAILURE_TOLERANCE_EXCEEDED"
    )


def test_branch_status_enum():
    """Test BranchStatus enum values."""
    assert BranchStatus.PENDING.value == "pending"
    assert BranchStatus.RUNNING.value == "running"
    assert BranchStatus.COMPLETED.value == "completed"
    assert BranchStatus.SUSPENDED.value == "suspended"
    assert BranchStatus.SUSPENDED_WITH_TIMEOUT.value == "suspended_with_timeout"
    assert BranchStatus.FAILED.value == "failed"


def test_batch_item_creation():
    """Test BatchItem creation and properties."""
    item = BatchItem(index=0, status=BatchItemStatus.SUCCEEDED, result="test_result")
    assert item.index == 0
    assert item.status == BatchItemStatus.SUCCEEDED
    assert item.result == "test_result"
    assert item.error is None


def test_batch_item_to_dict():
    """Test BatchItem to_dict method."""
    error = ErrorObject(
        message="test message", type="TestError", data=None, stack_trace=None
    )
    item = BatchItem(index=1, status=BatchItemStatus.FAILED, error=error)

    result = item.to_dict()
    expected = {
        "index": 1,
        "status": "FAILED",
        "result": None,
        "error": error.to_dict(),
    }
    assert result == expected


def test_batch_item_from_dict():
    """Test BatchItem from_dict method."""
    data = {
        "index": 2,
        "status": "SUCCEEDED",
        "result": "success_result",
        "error": None,
    }

    item = BatchItem.from_dict(data)
    assert item.index == 2
    assert item.status == BatchItemStatus.SUCCEEDED
    assert item.result == "success_result"
    assert item.error is None


def test_batch_result_creation():
    """Test BatchResult creation."""
    items = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, "result1"),
        BatchItem(
            1, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        ),
    ]
    result = BatchResult(items, CompletionReason.ALL_COMPLETED)

    assert len(result.all) == 2
    assert result.completion_reason == CompletionReason.ALL_COMPLETED


def test_batch_result_succeeded():
    """Test BatchResult succeeded method."""
    items = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, "result1"),
        BatchItem(
            1, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        ),
        BatchItem(2, BatchItemStatus.SUCCEEDED, "result2"),
    ]
    result = BatchResult(items, CompletionReason.ALL_COMPLETED)

    succeeded = result.succeeded()
    assert len(succeeded) == 2
    assert succeeded[0].result == "result1"
    assert succeeded[1].result == "result2"


def test_batch_result_failed():
    """Test BatchResult failed method."""
    error = ErrorObject("test message", "TestError", None, None)
    items = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, "result1"),
        BatchItem(1, BatchItemStatus.FAILED, error=error),
    ]
    result = BatchResult(items, CompletionReason.ALL_COMPLETED)

    failed = result.failed()
    assert len(failed) == 1
    assert failed[0].error == error


def test_batch_result_started():
    """Test BatchResult started method."""
    items = [
        BatchItem(0, BatchItemStatus.STARTED),
        BatchItem(1, BatchItemStatus.SUCCEEDED, "result1"),
    ]
    result = BatchResult(items, CompletionReason.ALL_COMPLETED)

    started = result.started()
    assert len(started) == 1
    assert started[0].status == BatchItemStatus.STARTED


def test_batch_result_status():
    """Test BatchResult status property."""
    # No failures
    items = [BatchItem(0, BatchItemStatus.SUCCEEDED, "result1")]
    result = BatchResult(items, CompletionReason.ALL_COMPLETED)
    assert result.status == BatchItemStatus.SUCCEEDED

    # Has failures
    items = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, "result1"),
        BatchItem(
            1, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        ),
    ]
    result = BatchResult(items, CompletionReason.ALL_COMPLETED)
    assert result.status == BatchItemStatus.FAILED


def test_batch_result_has_failure():
    """Test BatchResult has_failure property."""
    # No failures
    items = [BatchItem(0, BatchItemStatus.SUCCEEDED, "result1")]
    result = BatchResult(items, CompletionReason.ALL_COMPLETED)
    assert not result.has_failure

    # Has failures
    items = [
        BatchItem(
            0, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        )
    ]
    result = BatchResult(items, CompletionReason.ALL_COMPLETED)
    assert result.has_failure


def test_batch_result_throw_if_error():
    """Test BatchResult throw_if_error method."""
    # No errors
    items = [BatchItem(0, BatchItemStatus.SUCCEEDED, "result1")]
    result = BatchResult(items, CompletionReason.ALL_COMPLETED)
    result.throw_if_error()  # Should not raise

    # Has error - reconstructs the typed operation error from its discriminator
    error = ErrorObject(
        "test message",
        "aws_durable_execution_sdk_python.exceptions.ChildContextError",
        None,
        None,
    )
    items = [BatchItem(0, BatchItemStatus.FAILED, error=error)]
    result = BatchResult(items, CompletionReason.ALL_COMPLETED)

    with pytest.raises(ChildContextError, match="test message"):
        result.throw_if_error()


def test_batch_result_get_results():
    """Test BatchResult get_results method."""
    items = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, "result1"),
        BatchItem(
            1, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        ),
        BatchItem(2, BatchItemStatus.SUCCEEDED, "result2"),
    ]
    result = BatchResult(items, CompletionReason.ALL_COMPLETED)

    results = result.get_results()
    assert results == ["result1", "result2"]


def test_batch_result_get_errors():
    """Test BatchResult get_errors method."""
    error1 = ErrorObject("msg1", "Error1", None, None)
    error2 = ErrorObject("msg2", "Error2", None, None)
    items = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, "result1"),
        BatchItem(1, BatchItemStatus.FAILED, error=error1),
        BatchItem(2, BatchItemStatus.FAILED, error=error2),
    ]
    result = BatchResult(items, CompletionReason.ALL_COMPLETED)

    errors = result.get_errors()
    assert len(errors) == 2
    assert error1 in errors
    assert error2 in errors


def test_batch_result_preserves_missing_errors_through_serdes():
    """Deserialization preserves one optional error per FAILED item."""
    real_error = ErrorObject("real error", "RealError", "data", ["line"])
    wire = {
        "all": [
            {"index": 2, "status": "FAILED", "result": None, "error": None},
            {
                "index": 5,
                "status": "FAILED",
                "result": None,
                "error": real_error.to_dict(),
            },
        ],
        "completionReason": "ALL_COMPLETED",
    }

    restored = BatchResult.from_dict(wire)
    assert restored.get_errors() == [None, real_error]
    assert len(restored.get_errors()) == restored.failure_count == 2

    serdes = ExtendedTypeSerDes()
    round_tripped = serdes.deserialize(serdes.serialize(restored))

    assert isinstance(round_tripped, BatchResult)
    assert round_tripped.get_errors() == [None, real_error]
    assert len(round_tripped.get_errors()) == round_tripped.failure_count == 2


def test_batch_result_throw_if_error_without_error_uses_item_index():
    """A FAILED item without an ErrorObject raises a deterministic error."""
    result = BatchResult(
        [BatchItem(7, BatchItemStatus.FAILED)],
        CompletionReason.ALL_COMPLETED,
    )

    with pytest.raises(ChildContextError) as exc_info:
        result.throw_if_error()

    assert exc_info.value.message == "Batch item 7 failed without an ErrorObject."
    assert exc_info.value.error_type == (
        "aws_durable_execution_sdk_python.exceptions.ChildContextError"
    )
    assert exc_info.value.__cause__ is None


def test_batch_result_throw_if_error_uses_first_failed_item():
    """A later real error does not replace the first FAILED item."""
    later_error = ErrorObject("later error", "LaterError", None, None)
    result = BatchResult(
        [
            BatchItem(3, BatchItemStatus.FAILED),
            BatchItem(4, BatchItemStatus.FAILED, error=later_error),
        ],
        CompletionReason.ALL_COMPLETED,
    )

    assert result.get_errors() == [None, later_error]
    with pytest.raises(
        ChildContextError,
        match=r"Batch item 3 failed without an ErrorObject\.",
    ):
        result.throw_if_error()


def test_batch_result_throw_if_error_preserves_real_first_error():
    """A real error on the first FAILED item retains all error fields."""
    first_error = ErrorObject(
        "first error",
        "OriginalError",
        "error data",
        ["stack line"],
    )
    result = BatchResult(
        [
            BatchItem(3, BatchItemStatus.FAILED, error=first_error),
            BatchItem(4, BatchItemStatus.FAILED),
        ],
        CompletionReason.ALL_COMPLETED,
    )

    assert result.get_errors()[0] is first_error
    with pytest.raises(ChildContextError) as exc_info:
        result.throw_if_error()

    assert exc_info.value.message == first_error.message
    assert exc_info.value.error_type == first_error.type
    assert exc_info.value.data == first_error.data
    assert exc_info.value.stack_trace == first_error.stack_trace


def test_batch_result_keeps_succeeded_items_with_none_result():
    """A branch that returns None still counts as succeeded."""
    items = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, None),
        BatchItem(1, BatchItemStatus.SUCCEEDED, 10),
        BatchItem(
            2, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        ),
        BatchItem(3, BatchItemStatus.SUCCEEDED, None),
    ]
    result = BatchResult(items, CompletionReason.ALL_COMPLETED)

    assert [item.index for item in result.succeeded()] == [0, 1, 3]
    assert len(result.succeeded()) == result.success_count
    assert result.get_results() == [None, 10, None]


def test_batch_result_counts():
    """Test BatchResult count properties."""
    items = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, "result1"),
        BatchItem(
            1, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        ),
        BatchItem(2, BatchItemStatus.STARTED),
        BatchItem(3, BatchItemStatus.SUCCEEDED, "result2"),
    ]
    result = BatchResult(items, CompletionReason.ALL_COMPLETED)

    assert result.success_count == 2
    assert result.failure_count == 1
    assert result.started_count == 1
    assert result.total_count == 4


def test_batch_result_to_dict():
    """Test BatchResult to_dict method."""
    items = [BatchItem(0, BatchItemStatus.SUCCEEDED, "result1")]
    result = BatchResult(items, CompletionReason.ALL_COMPLETED)

    result_dict = result.to_dict()
    expected = {
        "all": [
            {"index": 0, "status": "SUCCEEDED", "result": "result1", "error": None}
        ],
        "completionReason": "ALL_COMPLETED",
    }
    assert result_dict == expected


def test_batch_result_from_dict():
    """Test BatchResult from_dict method."""
    data = {
        "all": [
            {"index": 0, "status": "SUCCEEDED", "result": "result1", "error": None}
        ],
        "completionReason": "ALL_COMPLETED",
    }

    result = BatchResult.from_dict(data)
    assert len(result.all) == 1
    assert result.all[0].index == 0
    assert result.all[0].status == BatchItemStatus.SUCCEEDED
    assert result.completion_reason == CompletionReason.ALL_COMPLETED


def test_batch_result_from_dict_default_completion_reason():
    """Test BatchResult from_dict with default completion reason."""
    data = {
        "all": [
            {"index": 0, "status": "SUCCEEDED", "result": "result1", "error": None}
        ],
        # No completionReason provided
    }

    with patch(
        "aws_durable_execution_sdk_python.concurrency.models.logger"
    ) as mock_logger:
        result = BatchResult.from_dict(data)
        assert result.completion_reason == CompletionReason.ALL_COMPLETED
        # Verify warning was logged
        mock_logger.warning.assert_called_once()
        assert "Missing completionReason" in mock_logger.warning.call_args[0][0]


def test_batch_result_from_dict_infer_all_completed_all_succeeded():
    """Test BatchResult from_dict infers ALL_COMPLETED when all items succeeded."""
    data = {
        "all": [
            {"index": 0, "status": "SUCCEEDED", "result": "result1", "error": None},
            {"index": 1, "status": "SUCCEEDED", "result": "result2", "error": None},
        ],
        # No completionReason provided
    }

    with patch(
        "aws_durable_execution_sdk_python.concurrency.models.logger"
    ) as mock_logger:
        result = BatchResult.from_dict(data)
        assert result.completion_reason == CompletionReason.ALL_COMPLETED
        mock_logger.warning.assert_called_once()


def test_batch_result_from_dict_infer_failure_tolerance_exceeded_all_failed():
    """Test BatchResult from_dict infers completion reason when all items failed."""
    error_data = {
        "message": "Test error",
        "type": "TestError",
        "data": None,
        "stackTrace": None,
    }
    data = {
        "all": [
            {"index": 0, "status": "FAILED", "result": None, "error": error_data},
            {"index": 1, "status": "FAILED", "result": None, "error": error_data},
        ],
        # No completionReason provided
    }

    # With no completion config and failures, should fail-fast
    with patch(
        "aws_durable_execution_sdk_python.concurrency.models.logger"
    ) as mock_logger:
        result = BatchResult.from_dict(data)
        assert result.completion_reason == CompletionReason.FAILURE_TOLERANCE_EXCEEDED
        mock_logger.warning.assert_called_once()


def test_batch_result_from_dict_infer_all_completed_mixed_success_failure():
    """Test BatchResult from_dict infers completion reason with mix of success/failure."""
    error_data = {
        "message": "Test error",
        "type": "TestError",
        "data": None,
        "stackTrace": None,
    }
    data = {
        "all": [
            {"index": 0, "status": "SUCCEEDED", "result": "result1", "error": None},
            {"index": 1, "status": "FAILED", "result": None, "error": error_data},
            {"index": 2, "status": "SUCCEEDED", "result": "result2", "error": None},
        ],
        # No completionReason provided
    }

    # With no config and with failures, fail-fast
    with patch(
        "aws_durable_execution_sdk_python.concurrency.models.logger"
    ) as mock_logger:
        result = BatchResult.from_dict(data)
        assert result.completion_reason == CompletionReason.FAILURE_TOLERANCE_EXCEEDED
        mock_logger.warning.assert_called_once()


def test_batch_result_from_dict_infer_min_successful_reached_has_started():
    """Test BatchResult from_dict infers MIN_SUCCESSFUL_REACHED when items are still started."""
    data = {
        "all": [
            {"index": 0, "status": "SUCCEEDED", "result": "result1", "error": None},
            {"index": 1, "status": "STARTED", "result": None, "error": None},
            {"index": 2, "status": "SUCCEEDED", "result": "result2", "error": None},
        ],
        # No completionReason provided
    }

    with patch(
        "aws_durable_execution_sdk_python.concurrency.models.logger"
    ) as mock_logger:
        result = BatchResult.from_dict(data, CompletionConfig(1))
        assert result.completion_reason == CompletionReason.MIN_SUCCESSFUL_REACHED
        mock_logger.warning.assert_called_once()


def test_batch_result_from_dict_infer_empty_items():
    """Test BatchResult from_dict infers ALL_COMPLETED for empty items."""
    data = {
        "all": [],
        # No completionReason provided
    }

    with patch(
        "aws_durable_execution_sdk_python.concurrency.models.logger"
    ) as mock_logger:
        result = BatchResult.from_dict(data)
        assert result.completion_reason == CompletionReason.ALL_COMPLETED
        mock_logger.warning.assert_called_once()


def test_batch_result_from_dict_with_explicit_completion_reason():
    """Test BatchResult from_dict uses explicit completionReason when provided."""
    data = {
        "all": [
            {"index": 0, "status": "SUCCEEDED", "result": "result1", "error": None}
        ],
        "completionReason": "MIN_SUCCESSFUL_REACHED",
    }

    with patch(
        "aws_durable_execution_sdk_python.concurrency.models.logger"
    ) as mock_logger:
        result = BatchResult.from_dict(data)
        assert result.completion_reason == CompletionReason.MIN_SUCCESSFUL_REACHED
        # No warning should be logged when completionReason is provided
        mock_logger.warning.assert_not_called()


def test_batch_result_infer_completion_reason_edge_cases():
    """Test _infer_completion_reason method with various edge cases."""
    # Test with min_successful reached while other items are still started
    started_items = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, result="ok").to_dict(),
        BatchItem(1, BatchItemStatus.STARTED).to_dict(),
    ]
    items = {"all": started_items}
    batch = BatchResult.from_dict(items, CompletionConfig(1))  # SLF001
    # With min_successful=1 and one success, should be MIN_SUCCESSFUL_REACHED
    assert batch.completion_reason == CompletionReason.MIN_SUCCESSFUL_REACHED

    # Test with only started items and no config
    started_items = [
        BatchItem(0, BatchItemStatus.STARTED).to_dict(),
        BatchItem(1, BatchItemStatus.STARTED).to_dict(),
    ]
    items = {"all": started_items}
    batch = BatchResult.from_dict(items)  # SLF001
    # With no config and no completed items, defaults to ALL_COMPLETED
    assert batch.completion_reason == CompletionReason.ALL_COMPLETED

    # Test with only failed items
    failed_items = [
        BatchItem(
            0, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        ).to_dict(),
        BatchItem(
            1, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        ).to_dict(),
    ]
    failed_items = {"all": failed_items}
    batch = BatchResult.from_dict(failed_items)  # SLF001
    # With no config and failures, should fail-fast
    assert batch.completion_reason == CompletionReason.FAILURE_TOLERANCE_EXCEEDED

    # Test with only succeeded items
    succeeded_items = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, "result1").to_dict(),
        BatchItem(1, BatchItemStatus.SUCCEEDED, "result2").to_dict(),
    ]
    succeeded_items = {"all": succeeded_items}
    batch = BatchResult.from_dict(succeeded_items)  # SLF001
    assert batch.completion_reason == CompletionReason.ALL_COMPLETED

    # Test with mixed but no started (all completed) with tolerance
    mixed_items = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, "result1"),
        BatchItem(
            1, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        ),
    ]

    batch = BatchResult.from_items(
        mixed_items, CompletionConfig(tolerated_failure_count=1)
    )  # SLF001
    assert batch.completion_reason == CompletionReason.ALL_COMPLETED


def test_batch_result_get_results_empty():
    """Test BatchResult get_results with no successful items."""
    items = [
        BatchItem(
            0, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        ),
        BatchItem(1, BatchItemStatus.STARTED),
    ]
    result = BatchResult(items, CompletionReason.FAILURE_TOLERANCE_EXCEEDED)

    results = result.get_results()
    assert results == []


def test_batch_result_get_errors_empty():
    """Test BatchResult get_errors with no failed items."""
    items = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, "result1"),
        BatchItem(1, BatchItemStatus.STARTED),
    ]
    result = BatchResult(items, CompletionReason.ALL_COMPLETED)

    errors = result.get_errors()
    assert errors == []


def test_executable_creation():
    """Test Executable creation."""

    def test_func():
        return "test"

    executable = Executable(index=5, func=test_func)
    assert executable.index == 5
    assert executable.func == test_func


def test_concurrent_executor_nesting_type_parameter():
    """Test ConcurrentExecutor nesting_type parameter."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            return f"result_{executable.index}"

    executables = [Executable(0, lambda: "test")]
    completion_config = CompletionConfig(min_successful=1)

    # Test with NESTED (default)
    executor_nested = TestExecutor(
        executables=executables,
        max_concurrency=1,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        nesting_type=NestingType.NESTED,
        operation_id_namespace=_StubNamespace(),
    )
    assert executor_nested.nesting_type is NestingType.NESTED

    # Test with FLAT
    executor_flat = TestExecutor(
        executables=executables,
        max_concurrency=1,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        nesting_type=NestingType.FLAT,
        operation_id_namespace=_StubNamespace(),
    )
    assert executor_flat.nesting_type is NestingType.FLAT


def test_concurrent_executor_default_nesting_type():
    """Test ConcurrentExecutor uses NESTED as default nesting_type."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            return f"result_{executable.index}"

    executables = [Executable(0, lambda: "test")]
    completion_config = CompletionConfig(min_successful=1)

    executor = TestExecutor(
        executables=executables,
        max_concurrency=1,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )
    assert executor.nesting_type is NestingType.NESTED


def test_concurrent_executor_full_execution_path():
    """Test ConcurrentExecutor full execution."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            return f"result_{executable.index}"

    executables = [Executable(0, lambda: "test"), Executable(1, lambda: "test2")]
    completion_config = CompletionConfig(
        min_successful=2,
        tolerated_failure_count=None,
        tolerated_failure_percentage=None,
    )
    executor = TestExecutor(
        executables=executables,
        max_concurrency=2,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = Mock()
    execution_state.create_checkpoint = Mock()

    # Mock ChildConfig from the config module
    with patch(
        "aws_durable_execution_sdk_python.config.ChildConfig"
    ) as mock_child_config:
        mock_child_config.return_value = Mock()

        def mock_run_in_child_context(func, name, config):
            return func(Mock())

        result = executor.execute(execution_state, mock_run_in_child_context)
        assert len(result.all) >= 1
        # The pool is registered so ExecutionState.close() joins branches
        # still running after early completion at invocation end.
        execution_state.register_branch_pool.assert_called_once()


def test_concurrent_executor_create_result_with_early_exit():
    """Test ConcurrentExecutor with failed branches using public execute method."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            if executable.index == 0:
                return f"result_{executable.index}"
            msg = "Test error"
            # giving space to terminate early with
            time.sleep(0.5)
            raise ValueError(msg)

    def success_callable():
        return "test"

    def failure_callable():
        return "test2"

    executables = [Executable(0, success_callable), Executable(1, failure_callable)]
    completion_config = CompletionConfig(
        # setting min successful to None to execute all children and avoid early stopping
        min_successful=None,
        tolerated_failure_count=None,
        tolerated_failure_percentage=None,
    )

    executor = TestExecutor(
        executables=executables,
        max_concurrency=2,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = Mock()
    execution_state.create_checkpoint = Mock()

    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    result = executor.execute(execution_state, executor_context)

    assert len(result.all) == 2
    assert result.all[0].status == BatchItemStatus.SUCCEEDED
    assert result.all[1].status == BatchItemStatus.FAILED
    # NEW BEHAVIOR: With empty completion config (no criteria) and failures,
    # should fail-fast and return FAILURE_TOLERANCE_EXCEEDED
    assert result.completion_reason == CompletionReason.FAILURE_TOLERANCE_EXCEEDED


def test_concurrent_executor_execute_item_in_child_context():
    """Test ConcurrentExecutor _execute_item_in_child_context."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            return f"result_{executable.index}"

    executables = [Executable(0, lambda: "test")]
    completion_config = CompletionConfig(
        min_successful=1,
        tolerated_failure_count=None,
        tolerated_failure_percentage=None,
    )

    executor = TestExecutor(
        executables=executables,
        max_concurrency=1,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    result = executor._execute_item_in_child_context(  # noqa: SLF001
        executor_context, executables[0]
    )
    assert result == "result_0"


def test_execute_item_brand_new_branch_during_replay_starts_new():
    """A brand-new branch during a map/parallel replay must start in NEW status.

    The branch container op is resolved via child_handler, bypassing the
    parent's _replay_aware existence flip. _execute_item_in_child_context must
    replicate that flip so logs before the branch's first inner op are not
    wrongly de-duplicated.
    """

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            return f"result_{executable.index}"

    executables = [Executable(0, lambda: "test")]
    executor = TestExecutor(
        executables=executables,
        max_concurrency=1,
        completion_config=CompletionConfig(
            min_successful=1,
            tolerated_failure_count=None,
            tolerated_failure_percentage=None,
        ),
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        nesting_type=NestingType.NESTED,
        operation_id_namespace=_StubNamespace(),
    )

    # Parent (executor) context is replaying.
    executor_context = Mock()
    executor_context.is_replaying = lambda: True
    executor_context._create_step_id_for_logical_step = lambda *args: "branch-1"
    executor_context._parent_id = "parent"  # noqa: SLF001

    # Brand-new branch: no checkpoint for the branch op.
    not_found = CheckpointedResult.create_not_found()
    child_context = Mock()
    child_context.state.get_checkpoint_result = lambda _id: not_found
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    executor._execute_item_in_child_context(executor_context, executables[0])  # noqa: SLF001

    # The brand-new branch's child context was flipped to NEW.
    child_context._set_replay_status_new.assert_called_once()  # noqa: SLF001


def test_execute_item_replayed_branch_emits_replay_hook():
    """A branch that already has a checkpoint emits the replay hook (once)."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            return f"result_{executable.index}"

    executables = [Executable(0, lambda: "test")]
    executor = TestExecutor(
        executables=executables,
        max_concurrency=1,
        completion_config=CompletionConfig(
            min_successful=1,
            tolerated_failure_count=None,
            tolerated_failure_percentage=None,
        ),
        sub_type_top="TOP",
        sub_type_iteration=OperationSubType.PARALLEL_BRANCH,
        name_prefix="test_",
        serdes=None,
        nesting_type=NestingType.NESTED,
        operation_id_namespace=_StubNamespace(),
    )

    executor_context = Mock()
    executor_context.is_replaying = lambda: True
    executor_context._create_step_id_for_logical_step = lambda *args: "branch-1"
    executor_context._parent_id = "parent"  # noqa: SLF001

    # Replayed branch: a terminal checkpoint exists for the branch op.
    branch_op = Operation(
        operation_id="branch-1",
        operation_type=OperationType.CONTEXT,
        status=OperationStatus.SUCCEEDED,
        parent_id="parent",
        sub_type=OperationSubType.PARALLEL_BRANCH,
        name="test_0",
    )
    existing = CheckpointedResult.create_from_operation(branch_op)
    child_context = Mock()
    child_context.state.get_checkpoint_result = lambda _id: existing
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    executor._execute_item_in_child_context(executor_context, executables[0])  # noqa: SLF001

    child_context.state.emit_operation_replay_hook.assert_called_once_with(branch_op)
    child_context._set_replay_status_new.assert_not_called()  # noqa: SLF001


def test_execute_item_virtual_branch_skips_replay_status_handling():
    """A normal FLAT replay verifies branch-container checkpoint absence."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            return f"result_{executable.index}"

    executables = [Executable(0, lambda: "test")]
    executor = TestExecutor(
        executables=executables,
        max_concurrency=1,
        completion_config=CompletionConfig(
            min_successful=1,
            tolerated_failure_count=None,
            tolerated_failure_percentage=None,
        ),
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        nesting_type=NestingType.FLAT,
        operation_id_namespace=_StubNamespace(),
    )

    executor_context = Mock()
    executor_context.is_replaying = lambda: True
    executor_context._create_step_id_for_logical_step = lambda *args: "branch-1"
    executor_context._parent_id = "parent"  # noqa: SLF001

    child_context = Mock()
    child_context.is_replaying.return_value = True
    child_context.state.get_checkpoint_result.return_value = (
        CheckpointedResult.create_not_found()
    )
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    executor._execute_item_in_child_context(executor_context, executables[0])  # noqa: SLF001

    assert child_context.state.get_checkpoint_result.call_count == 2
    child_context.state.get_checkpoint_result.assert_called_with("op_0")
    child_context.state.emit_operation_replay_hook.assert_not_called()
    child_context._set_replay_status_new.assert_not_called()  # noqa: SLF001


def test_execute_item_flat_branch_rejects_nested_container_checkpoint():
    """FLAT replay rejects a branch container left by NESTED history."""

    executor = _RecordingExecutor(
        executables=[Executable(0, lambda: "must-not-run")],
        max_concurrency=1,
        completion_config=CompletionConfig(min_successful=1),
        sub_type_top=OperationSubType.PARALLEL,
        sub_type_iteration=OperationSubType.PARALLEL_BRANCH,
        name_prefix="parallel-branch-",
        serdes=None,
        nesting_type=NestingType.FLAT,
        operation_id_namespace=_StubNamespace(),
    )
    executor_context = Mock()
    executor_context._parent_id = "parallel-op"  # noqa: SLF001
    child_context = Mock()
    child_context.is_replaying.return_value = True
    child_context.state.get_checkpoint_result.return_value = (
        CheckpointedResult.create_from_operation(
            Operation(
                operation_id="op_0",
                operation_type=OperationType.CONTEXT,
                status=OperationStatus.SUCCEEDED,
                parent_id="parallel-op",
                sub_type=OperationSubType.PARALLEL_BRANCH,
                name="parallel-branch-0",
            )
        )
    )
    executor_context.create_child_context.return_value = child_context

    with pytest.raises(NonDeterministicExecutionError, match="nesting is FLAT"):
        executor._execute_item_in_child_context(  # noqa: SLF001
            executor_context, executor.executables[0]
        )

    child_context.state.wrap_user_function.assert_not_called()


@pytest.mark.parametrize("replay_path", ["recorded-terminal", "fallback"])
def test_flat_replay_rejects_failed_nested_container_checkpoint(replay_path):
    """Every FLAT reconstruction path rejects a failed NESTED container."""
    executor = _RecordingExecutor(
        executables=[Executable(0, lambda: "must-not-run")],
        max_concurrency=1,
        completion_config=CompletionConfig(tolerated_failure_count=1),
        sub_type_top=OperationSubType.PARALLEL,
        sub_type_iteration=OperationSubType.PARALLEL_BRANCH,
        name_prefix="parallel-branch-",
        serdes=None,
        nesting_type=NestingType.FLAT,
        operation_id_namespace=_StubNamespace(),
    )
    executor_context = Mock()
    executor_context._parent_id = "parallel-op"  # noqa: SLF001
    execution_state = Mock()
    execution_state.get_checkpoint_result.return_value = (
        CheckpointedResult.create_from_operation(
            Operation(
                operation_id="op_0",
                operation_type=OperationType.CONTEXT,
                status=OperationStatus.FAILED,
                parent_id="parallel-op",
                sub_type=OperationSubType.PARALLEL_BRANCH,
                name="parallel-branch-0",
            )
        )
    )

    with pytest.raises(NonDeterministicExecutionError, match="nesting is FLAT"):
        if replay_path == "recorded-terminal":
            executor._replay_terminal_item(  # noqa: SLF001
                execution_state, executor_context, executor.executables[0]
            )
        else:
            executor._replay_from_checkpoints(  # noqa: SLF001
                execution_state, executor_context
            )

    executor_context.create_child_context.assert_not_called()


@pytest.mark.parametrize("replay_path", ["recorded-terminal", "fallback"])
def test_replay_failed_checkpoint_without_error_keeps_none(replay_path):
    """A FAILED branch checkpoint may carry no error; the item keeps None.

    Replay stores the checkpoint error as recorded. The item stays FAILED,
    get_errors() keeps its position, and throw_if_error() still raises.
    """
    executor = _RecordingExecutor(
        executables=[Executable(0, lambda: "must-not-run")],
        max_concurrency=1,
        completion_config=CompletionConfig(tolerated_failure_count=1),
        sub_type_top=OperationSubType.PARALLEL,
        sub_type_iteration=OperationSubType.PARALLEL_BRANCH,
        name_prefix="parallel-branch-",
        serdes=None,
        nesting_type=NestingType.NESTED,
        operation_id_namespace=_StubNamespace(),
    )
    executor_context = Mock()
    executor_context._parent_id = "parallel-op"  # noqa: SLF001
    execution_state = Mock()
    execution_state.get_checkpoint_result.return_value = (
        CheckpointedResult.create_from_operation(
            Operation(
                operation_id="op_0",
                operation_type=OperationType.CONTEXT,
                status=OperationStatus.FAILED,
                parent_id="parallel-op",
                sub_type=OperationSubType.PARALLEL_BRANCH,
                name="parallel-branch-0",
            )
        )
    )

    if replay_path == "recorded-terminal":
        item = executor._replay_terminal_item(  # noqa: SLF001
            execution_state, executor_context, executor.executables[0]
        )
        result = BatchResult([item], CompletionReason.ALL_COMPLETED)
    else:
        result = executor._replay_from_checkpoints(  # noqa: SLF001
            execution_state, executor_context
        )

    assert [item.index for item in result.failed()] == [0]
    assert result.failed()[0].error is None
    assert result.get_errors() == [None]
    assert result.has_failure

    with pytest.raises(ChildContextError, match="without an ErrorObject") as exc_info:
        result.throw_if_error()

    assert exc_info.value.__cause__ is None


@pytest.mark.parametrize(
    ("nesting_type", "checkpoint_name", "mismatch"),
    [
        (NestingType.FLAT, "parallel-branch-0", "nesting is FLAT"),
        (NestingType.NESTED, "old-branch-name", "name"),
    ],
)
def test_replay_started_branch_validates_existing_checkpoint(
    nesting_type, checkpoint_name, mismatch
):
    """Recorded STARTED branches still validate nesting and identity."""
    executor = _RecordingExecutor(
        executables=[Executable(0, lambda: "must-not-run")],
        max_concurrency=1,
        completion_config=CompletionConfig(min_successful=1),
        sub_type_top=OperationSubType.PARALLEL,
        sub_type_iteration=OperationSubType.PARALLEL_BRANCH,
        name_prefix="parallel-branch-",
        serdes=None,
        nesting_type=nesting_type,
        operation_id_namespace=_StubNamespace(),
    )
    executor_context = Mock()
    executor_context._parent_id = "parallel-op"  # noqa: SLF001
    execution_state = Mock()
    execution_state.get_checkpoint_result.return_value = (
        CheckpointedResult.create_from_operation(
            Operation(
                operation_id="op_0",
                operation_type=OperationType.CONTEXT,
                status=OperationStatus.STARTED,
                parent_id="parallel-op",
                sub_type=OperationSubType.PARALLEL_BRANCH,
                name=checkpoint_name,
            )
        )
    )
    parent_checkpoint = CheckpointedResult(
        result=json.dumps(
            {
                "totalCount": 1,
                "completionReason": "ALL_COMPLETED",
                "startedIndexes": [0],
            }
        )
    )

    with pytest.raises(NonDeterministicExecutionError, match=mismatch):
        executor.replay(execution_state, executor_context, parent_checkpoint)


def test_replay_started_nested_branch_allows_missing_checkpoint():
    """A submitted NESTED branch may not have written its START checkpoint yet."""
    executor = _RecordingExecutor(
        executables=[Executable(0, lambda: "must-not-run")],
        max_concurrency=1,
        completion_config=CompletionConfig(min_successful=1),
        sub_type_top=OperationSubType.PARALLEL,
        sub_type_iteration=OperationSubType.PARALLEL_BRANCH,
        name_prefix="parallel-branch-",
        serdes=None,
        nesting_type=NestingType.NESTED,
        operation_id_namespace=_StubNamespace(),
    )
    executor_context = Mock()
    executor_context._parent_id = "parallel-op"  # noqa: SLF001
    execution_state = Mock()
    execution_state.get_checkpoint_result.return_value = (
        CheckpointedResult.create_not_found()
    )
    parent_checkpoint = CheckpointedResult(
        result=json.dumps(
            {
                "totalCount": 1,
                "completionReason": "ALL_COMPLETED",
                "startedIndexes": [0],
            }
        )
    )

    result = executor.replay(execution_state, executor_context, parent_checkpoint)

    assert result.all[0].status is BatchItemStatus.STARTED


@pytest.mark.parametrize("history_shape", ["deep-virtual-child", "shifted-direct"])
def test_replay_started_nested_branch_preserves_ambiguous_missing_container(
    history_shape,
):
    """Ambiguous missing-container history stays STARTED without map scans."""
    executor = _RecordingExecutor(
        executables=[Executable(0, lambda: "must-not-run")],
        max_concurrency=1,
        completion_config=CompletionConfig(min_successful=1),
        sub_type_top=OperationSubType.PARALLEL,
        sub_type_iteration=OperationSubType.PARALLEL_BRANCH,
        name_prefix="parallel-branch-",
        serdes=None,
        nesting_type=NestingType.NESTED,
        operation_id_namespace=_StubNamespace(),
    )
    executor_context = Mock()
    executor_context._parent_id = "parallel-op"  # noqa: SLF001
    branch_operation_id = "op_0"
    if history_shape == "deep-virtual-child":
        virtual_child_id = OperationIdNamespace(branch_operation_id).create_id_for_step(
            1
        )
        inner_operation_id = OperationIdNamespace(virtual_child_id).create_id_for_step(
            1
        )
    else:
        inner_operation_id = OperationIdNamespace(
            branch_operation_id
        ).create_id_for_step(10)

    class AmbiguousState:
        operations_reads = 0

        def get_checkpoint_result(self, operation_id):  # noqa: ARG002
            return CheckpointedResult.create_not_found()

        @property
        def operations(self):
            self.operations_reads += 1
            return {
                inner_operation_id: Operation(
                    operation_id=inner_operation_id,
                    operation_type=OperationType.STEP,
                    status=OperationStatus.STARTED,
                    parent_id="parallel-op",
                    sub_type=OperationSubType.STEP,
                    name="inner-step",
                )
            }

    execution_state = AmbiguousState()
    parent_checkpoint = CheckpointedResult(
        result=json.dumps(
            {
                "totalCount": 1,
                "completionReason": "ALL_COMPLETED",
                "startedIndexes": [0],
            }
        )
    )

    result = executor.replay(execution_state, executor_context, parent_checkpoint)

    assert result.all[0].status is BatchItemStatus.STARTED
    assert execution_state.operations_reads == 0


def test_concurrent_executor_create_result_failure_tolerance_exceeded():
    """Test ConcurrentExecutor with failure tolerance exceeded using public execute method."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            msg = "Task failed"
            raise ValueError(msg)

    def failure_callable():
        return "test"

    executables = [Executable(0, failure_callable)]
    completion_config = CompletionConfig(
        min_successful=1,
        tolerated_failure_count=0,
        tolerated_failure_percentage=None,
    )

    executor = TestExecutor(
        executables=executables,
        max_concurrency=1,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = Mock()
    execution_state.create_checkpoint = Mock()

    def mock_run_in_child_context(func, name, config):
        return func(Mock())

    result = executor.execute(execution_state, mock_run_in_child_context)
    # NEW BEHAVIOR: With tolerated_failure_count=0 and 1 failure,
    # tolerance is exceeded, so FAILURE_TOLERANCE_EXCEEDED
    assert result.completion_reason == CompletionReason.FAILURE_TOLERANCE_EXCEEDED


def test_single_task_suspend_bubbles_up():
    """Test that single task suspend bubbles up the exception."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            msg = "test"
            raise TimedSuspendExecution(msg, time.time() + 1)  # Future time

    executables = [Executable(0, lambda: "test")]
    completion_config = CompletionConfig(
        min_successful=1,
        tolerated_failure_count=None,
        tolerated_failure_percentage=None,
    )

    executor = TestExecutor(
        executables=executables,
        max_concurrency=1,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = Mock()
    execution_state.create_checkpoint = Mock()

    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    # Should raise TimedSuspendExecution since no other tasks running
    with pytest.raises(TimedSuspendExecution):
        executor.execute(execution_state, executor_context)


def test_multiple_tasks_one_suspends_execution_continues():
    """Test that when one task suspends but others are running, execution continues."""

    class TestExecutor(ConcurrentExecutor):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.task_a_suspended = threading.Event()
            self.task_b_completed = False

        def execute_item(self, child_context, executable):
            if executable.index == 0:  # Task A
                self.task_a_suspended.set()
                msg = "test"
                raise TimedSuspendExecution(msg, time.time() + 1)  # Future time
            # Task B
            # Wait for Task A to suspend first
            self.task_a_suspended.wait(timeout=2.0)
            time.sleep(0.1)  # Ensure A has suspended
            self.task_b_completed = True
            return f"result_{executable.index}"

    executables = [Executable(0, lambda: "testA"), Executable(1, lambda: "testB")]
    completion_config = CompletionConfig.all_completed()

    executor = TestExecutor(
        executables=executables,
        max_concurrency=2,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = Mock()
    execution_state.create_checkpoint = Mock()

    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    # Should raise TimedSuspendExecution after Task B completes
    with pytest.raises(TimedSuspendExecution):
        executor.execute(execution_state, executor_context)

    # Assert that Task B did complete before suspension
    assert executor.task_b_completed


def test_concurrent_executor_with_single_task_resubmit():
    """Test single task suspend bubbles up immediately."""

    class TestExecutor(ConcurrentExecutor):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.call_count = 0

        def execute_item(self, child_context, executable):
            self.call_count += 1
            msg = "test"
            raise TimedSuspendExecution(msg, time.time() + 10)  # Future time

    executables = [Executable(0, lambda: "test")]
    completion_config = CompletionConfig(
        min_successful=1,
        tolerated_failure_count=None,
        tolerated_failure_percentage=None,
    )

    executor = TestExecutor(
        executables=executables,
        max_concurrency=1,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = Mock()
    execution_state.create_checkpoint = Mock()

    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    # Should raise TimedSuspendExecution since single task suspends
    with pytest.raises(TimedSuspendExecution):
        executor.execute(execution_state, executor_context)


def test_concurrent_executor_resume_checkpoint_failure_propagates():
    """A resume-time checkpoint refresh failure propagates out of execute().

    Regression guard: the timer resubmit does a blocking checkpoint refresh.
    That refresh only raises when the checkpoint subsystem has failed, which
    is terminal. execute() must re-raise it (so the invocation fails and the
    backend retries from the last durable checkpoint) rather than leave the
    wave PENDING forever - the completion wait has no timeout, so a stranded
    PENDING branch would hang the whole map.
    """

    class TestExecutor(ConcurrentExecutor):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.calls: dict[int, int] = {}
            self.long_runner_release = threading.Event()

        def execute_item(self, child_context, executable):
            task_id = executable.index
            self.calls[task_id] = self.calls.get(task_id, 0) + 1
            if task_id == 0:
                # Long-runner keeps the map alive so task 1 resumes in-process.
                self.long_runner_release.wait(timeout=5)
                return "result_A"
            # Task 1 suspends with a past timestamp -> immediate in-process resume.
            msg = "resume-me"
            raise TimedSuspendExecution(msg, time.time() - 1)

    executables = [Executable(0, lambda: "task_A"), Executable(1, lambda: "task_B")]
    completion_config = CompletionConfig(
        min_successful=2,
        tolerated_failure_count=None,
        tolerated_failure_percentage=None,
    )

    executor = TestExecutor(
        executables=executables,
        max_concurrency=2,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = Mock()

    # The coordinator requests the refresh when task 1 suspends and waits on
    # the returned event when task 1 is due. Fail the wait. The branches' own
    # checkpoints stay no-ops.
    failing_refresh = Mock()
    failing_refresh.wait = Mock(side_effect=RuntimeError("resume refresh failed"))
    execution_state.schedule_refresh = Mock(return_value=failing_refresh)

    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    # Must re-raise (not hang): the resume failure surfaces as the original error.
    with pytest.raises(RuntimeError, match="resume refresh failed"):
        executor.execute(execution_state, executor_context)
    executor.long_runner_release.set()


def test_concurrent_executor_with_timed_resubmit_while_other_task_running():
    """Test timed resubmission while other tasks are still running."""

    class TestExecutor(ConcurrentExecutor):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.call_counts = {}
            self.task_a_started = threading.Event()
            self.task_b_can_complete = threading.Event()
            self.task_b_completed = threading.Event()

        def execute_item(self, child_context, executable):
            task_id = executable.index
            self.call_counts[task_id] = self.call_counts.get(task_id, 0) + 1

            if task_id == 0:  # Task A - runs long
                self.task_a_started.set()
                # Wait for task B to complete before finishing
                self.task_b_can_complete.wait(timeout=5)
                self.task_b_completed.wait(timeout=1)
                return "result_A"

            if task_id == 1:  # Task B - suspends and resubmits
                call_count = self.call_counts[task_id]

                if call_count == 1:
                    # First call: immediate resubmit (past timestamp)
                    msg = "immediate"
                    raise TimedSuspendExecution(msg, time.time() - 1)
                if call_count == 2:
                    # Second call: short delay resubmit
                    msg = "short_delay"
                    raise TimedSuspendExecution(msg, time.time() + 0.2)
                # Third call: complete successfully
                result = "result_B"
                self.task_b_can_complete.set()
                self.task_b_completed.set()
                return result

            return None

    executables = [
        Executable(0, lambda: "task_A"),  # Long running task
        Executable(1, lambda: "task_B"),  # Suspending/resubmitting task
    ]
    completion_config = CompletionConfig(
        min_successful=2,
        tolerated_failure_count=None,
        tolerated_failure_percentage=None,
    )

    executor = TestExecutor(
        executables=executables,
        max_concurrency=2,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = Mock()
    execution_state.create_checkpoint = Mock()

    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    # Should complete successfully after B resubmits and both tasks finish
    result = executor.execute(execution_state, executor_context)

    # Verify results
    assert len(result.all) == 2
    assert all(item.status == BatchItemStatus.SUCCEEDED for item in result.all)
    assert result.completion_reason == CompletionReason.ALL_COMPLETED

    # Verify task B was called 3 times (initial + 2 resubmits)
    assert executor.call_counts[1] == 3
    # Verify task A was called only once
    assert executor.call_counts[0] == 1


def test_concurrent_executor_create_result_with_failed_status():
    """Test with failed executable status using public execute method."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            msg = "Test error"
            raise ValueError(msg)

    def failure_callable():
        return "test"

    executables = [Executable(0, failure_callable)]
    completion_config = CompletionConfig(
        min_successful=1,
        tolerated_failure_count=0,
        tolerated_failure_percentage=None,
    )

    executor = TestExecutor(
        executables=executables,
        max_concurrency=1,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = Mock()
    execution_state.create_checkpoint = Mock()

    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    result = executor.execute(execution_state, executor_context)

    assert len(result.all) == 1
    assert result.all[0].status == BatchItemStatus.FAILED
    assert result.all[0].error is not None
    assert result.all[0].error.message == "Test error"


def test_failed_branch_error_type_matches_across_execute_and_replay():
    """A failed branch's error_type must be identical on first run and replay.

    First run builds the item error in _create_result; replay reads the branch's
    FAIL checkpoint (which records the raw escaping type). Both must surface the
    raw type ("ValueError"), not the ChildContextError wrapper class name.
    """

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            msg = "Test error"
            raise ValueError(msg)

    completion_config = CompletionConfig(
        min_successful=1,
        tolerated_failure_count=0,
        tolerated_failure_percentage=None,
    )

    def make_executor():
        return TestExecutor(
            executables=[Executable(0, lambda: "test")],
            max_concurrency=1,
            completion_config=completion_config,
            sub_type_top="TOP",
            sub_type_iteration="ITER",
            name_prefix="test_",
            serdes=None,
            operation_id_namespace=_StubNamespace(),
        )

    # First run: execute() runs the branch and builds the result live.
    execution_state = Mock()
    execution_state.create_checkpoint = Mock()
    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    live_error = make_executor().execute(execution_state, executor_context).all[0].error
    assert live_error is not None

    # Replay: replay() reads the child's FAIL checkpoint, which stored the raw type.
    failed_checkpoint = Mock()
    failed_checkpoint.is_succeeded.return_value = False
    failed_checkpoint.is_failed.return_value = True
    failed_checkpoint.error = ErrorObject(
        message="Test error", type="ValueError", data=None, stack_trace=None
    )
    replay_state = Mock()
    replay_state.get_checkpoint_result = Mock(return_value=failed_checkpoint)
    replay_context = Mock()
    replay_context._create_step_id_for_logical_step = lambda *args: "1"

    replay_error = make_executor().replay(replay_state, replay_context).all[0].error
    assert replay_error is not None

    # Both paths must carry the same raw error_type.
    assert replay_error.type == "ValueError"
    assert live_error.type == replay_error.type


def test_concurrent_executor_execute_with_failing_task():
    """Test execute() with a task that fails using public execute method."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            msg = "Task failed"
            raise ValueError(msg)

    def failure_callable():
        return "test"

    executables = [Executable(0, failure_callable)]
    completion_config = CompletionConfig(
        min_successful=1, tolerated_failure_count=0, tolerated_failure_percentage=None
    )

    executor = TestExecutor(
        executables=executables,
        max_concurrency=1,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = Mock()
    execution_state.create_checkpoint = Mock()

    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    result = executor.execute(execution_state, executor_context)

    assert len(result.all) == 1
    assert result.all[0].status == BatchItemStatus.FAILED
    assert result.all[0].error.message == "Task failed"


def test_create_result_no_failed_executables():
    """Test when no executables are failed using public execute method."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            return f"result_{executable.index}"

    def success_callable():
        return "test"

    executables = [Executable(0, success_callable)]
    completion_config = CompletionConfig(
        min_successful=1,
        tolerated_failure_count=None,
        tolerated_failure_percentage=None,
    )

    executor = TestExecutor(
        executables=executables,
        max_concurrency=1,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = Mock()
    execution_state.create_checkpoint = Mock()

    # wrap_user_function must return the real function so the branch result is
    # the (serializable) "result_N" string that the child round-trips.
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *a, **k: func

    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    # Return the configured child_context so its pass-through wrap_user_function
    # is used and the branch result is the serializable "result_N" string.
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    result = executor.execute(execution_state, executor_context)

    assert len(result.all) == 1
    assert result.all[0].status == BatchItemStatus.SUCCEEDED
    assert result.completion_reason == CompletionReason.ALL_COMPLETED


def _serdes_branch_test_context() -> tuple[Mock, Mock]:
    """Build (execution_state, executor_context) mocks for a single-branch run."""
    execution_state: Mock = Mock()
    execution_state.create_checkpoint = Mock()
    child_context: Mock = Mock()
    child_context.is_replaying.return_value = False
    child_context.state.wrap_user_function = lambda func, *a, **k: func
    executor_context: Mock = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    executor_context.create_child_context = lambda *args, **kwargs: child_context
    return execution_state, executor_context


@pytest.mark.parametrize("nesting_type", [NestingType.NESTED, NestingType.FLAT])
def test_execute_permanent_serdes_error_in_branch_is_failed_item(nesting_type):
    """A permanent serdes failure in a branch is recorded as a failed item.

    SerDesError is a per-operation failure, so a single bad item is recorded in
    the BatchResult rather than failing the invocation.
    """

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            raise SerDesError("permanent serdes")

    executor = TestExecutor(
        executables=[Executable(0, lambda: "x")],
        max_concurrency=1,
        completion_config=CompletionConfig(
            min_successful=None,
            tolerated_failure_count=None,
            tolerated_failure_percentage=None,
        ),
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        nesting_type=nesting_type,
        operation_id_namespace=_StubNamespace(),
    )
    execution_state, executor_context = _serdes_branch_test_context()

    result = executor.execute(execution_state, executor_context)

    assert len(result.all) == 1
    assert result.all[0].status is BatchItemStatus.FAILED
    assert (
        result.all[0].error.type
        == f"{SerDesError.__module__}.{SerDesError.__qualname__}"
    )


@pytest.mark.parametrize("nesting_type", [NestingType.NESTED, NestingType.FLAT])
def test_execute_retryable_serdes_error_in_branch_escapes_batch(nesting_type):
    """A retryable serdes failure escapes the batch and fails the invocation.

    execute() re-raises it for a backend retry rather than recording a
    permanent failed item that no retry could repair.
    """

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            raise RetryableSerDesError("transient serdes")

    executor = TestExecutor(
        executables=[Executable(0, lambda: "x")],
        max_concurrency=1,
        completion_config=CompletionConfig(
            min_successful=None,
            tolerated_failure_count=None,
            tolerated_failure_percentage=None,
        ),
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        nesting_type=nesting_type,
        operation_id_namespace=_StubNamespace(),
    )
    execution_state, executor_context = _serdes_branch_test_context()

    with pytest.raises(RetryableSerDesError):
        executor.execute(execution_state, executor_context)


def test_replay_flat_branch_retryable_serdes_error_escapes_batch():
    """During FLAT replay, a retryable serdes failure re-executing a branch
    escapes the batch (re-raises) instead of becoming a failed item."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            raise RetryableSerDesError("transient serdes")

    executor = TestExecutor(
        executables=[Executable(0, lambda: "x")],
        max_concurrency=1,
        completion_config=CompletionConfig(min_successful=1),
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        nesting_type=NestingType.FLAT,
        operation_id_namespace=_StubNamespace(),
    )
    executor._execute_item_in_child_context = Mock(
        side_effect=RetryableSerDesError("transient serdes")
    )

    # A non-terminal checkpoint (neither succeeded nor failed) makes the FLAT
    # replay path re-execute the branch body.
    checkpoint: Mock = Mock()
    checkpoint.is_existent.return_value = False
    checkpoint.is_succeeded.return_value = False
    checkpoint.is_failed.return_value = False
    execution_state: Mock = Mock()
    execution_state.get_checkpoint_result = Mock(return_value=checkpoint)
    executor_context: Mock = Mock()

    with pytest.raises(RetryableSerDesError):
        executor._replay_terminal_item(
            execution_state, executor_context, Executable(0, lambda: "x")
        )


def test_replay_flat_branch_nondeterminism_escapes_batch():
    """FLAT replay must not convert nondeterminism into a failed batch item."""
    executor = _RecordingExecutor(
        executables=[Executable(0, lambda: "x")],
        max_concurrency=1,
        completion_config=CompletionConfig(tolerated_failure_count=1),
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        nesting_type=NestingType.FLAT,
        operation_id_namespace=_StubNamespace(),
    )
    executor._execute_item_in_child_context = Mock(
        side_effect=NonDeterministicExecutionError("branch history drift")
    )

    checkpoint: Mock = Mock()
    checkpoint.operation = None
    checkpoint.is_existent.return_value = False
    checkpoint.is_succeeded.return_value = False
    checkpoint.is_failed.return_value = False
    execution_state: Mock = Mock()
    execution_state.get_checkpoint_result.return_value = checkpoint
    executor_context: Mock = Mock()

    with pytest.raises(NonDeterministicExecutionError, match="branch history drift"):
        executor._replay_terminal_item(
            execution_state, executor_context, Executable(0, lambda: "x")
        )


def test_create_result_with_suspended_executable():
    """Test with suspended executable using public execute method."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            msg = "Test suspend"
            raise SuspendExecution(msg)

    def suspend_callable():
        return "test"

    executables = [Executable(0, suspend_callable)]
    completion_config = CompletionConfig(
        min_successful=1,
        tolerated_failure_count=None,
        tolerated_failure_percentage=None,
    )

    executor = TestExecutor(
        executables=executables,
        max_concurrency=1,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = Mock()
    execution_state.create_checkpoint = Mock()

    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    # Should raise SuspendExecution since single task suspends
    with pytest.raises(SuspendExecution):
        executor.execute(execution_state, executor_context)


def test_retryable_error_takes_priority_over_suspension():
    """A retryable branch error is raised even when other branches are suspended.

    Without priority, the coordinator would raise SuspendExecution (returning
    PENDING) instead of failing the invocation for a backend retry.
    """
    import threading

    barrier: threading.Barrier = threading.Barrier(2)

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            # Both branches synchronize so the coordinator sees both events.
            barrier.wait(timeout=5)
            if executable.index == 0:
                raise RetryableSerDesError("transient serdes")
            msg = "waiting for callback"
            raise SuspendExecution(msg)

    executor = TestExecutor(
        executables=[Executable(0, lambda: "a"), Executable(1, lambda: "b")],
        max_concurrency=2,
        completion_config=CompletionConfig(
            min_successful=None,
            tolerated_failure_count=None,
            tolerated_failure_percentage=None,
        ),
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        nesting_type=NestingType.NESTED,
        operation_id_namespace=_StubNamespace(),
    )
    execution_state, executor_context = _serdes_branch_test_context()

    with pytest.raises(RetryableSerDesError):
        executor.execute(execution_state, executor_context)


# Tests for _create_result method match statement branches
def test_batch_result_from_dict_with_completion_config():
    """Test BatchResult from_dict with completion config parameter."""
    data = {
        "all": [
            {"index": 0, "status": "SUCCEEDED", "result": "result1", "error": None},
            {"index": 1, "status": "STARTED", "result": None, "error": None},
        ],
        # No completionReason provided
    }

    # With started items, should infer MIN_SUCCESSFUL_REACHED
    completion_config = CompletionConfig(min_successful=1)

    with patch(
        "aws_durable_execution_sdk_python.concurrency.models.logger"
    ) as mock_logger:
        result = BatchResult.from_dict(data, completion_config)
        assert result.completion_reason == CompletionReason.MIN_SUCCESSFUL_REACHED
        mock_logger.warning.assert_called_once()


def test_batch_result_from_dict_all_completed():
    """Test BatchResult from_dict infers completion reason when all items are completed."""
    data = {
        "all": [
            {"index": 0, "status": "SUCCEEDED", "result": "result1", "error": None},
            {
                "index": 1,
                "status": "FAILED",
                "result": None,
                "error": {
                    "message": "error",
                    "type": "Error",
                    "data": None,
                    "stackTrace": None,
                },
            },
        ],
        # No completionReason provided
    }

    # With no config and failures, fail-fast
    with patch(
        "aws_durable_execution_sdk_python.concurrency.models.logger"
    ) as mock_logger:
        result = BatchResult.from_dict(data)
        assert result.completion_reason == CompletionReason.FAILURE_TOLERANCE_EXCEEDED
        mock_logger.warning.assert_called_once()


def test_batch_result_from_dict_backward_compatibility():
    """Test BatchResult from_dict maintains backward compatibility when no completion_config provided."""
    data = {
        "all": [
            {"index": 0, "status": "SUCCEEDED", "result": "result1", "error": None}
        ],
        "completionReason": "MIN_SUCCESSFUL_REACHED",
    }

    # Should work without completion_config parameter
    result = BatchResult.from_dict(data)
    assert result.completion_reason == CompletionReason.MIN_SUCCESSFUL_REACHED

    # Should also work with None completion_config
    result2 = BatchResult.from_dict(data, None)
    assert result2.completion_reason == CompletionReason.MIN_SUCCESSFUL_REACHED


def test_batch_result_infer_completion_reason_basic_cases():
    """Test _infer_completion_reason method with basic scenarios."""
    # Test with started items - should be MIN_SUCCESSFUL_REACHED
    items = {
        "all": [
            BatchItem(0, BatchItemStatus.SUCCEEDED, "result1").to_dict(),
            BatchItem(1, BatchItemStatus.STARTED).to_dict(),
        ]
    }
    batch = BatchResult.from_dict(items, CompletionConfig(1))
    assert batch.completion_reason == CompletionReason.MIN_SUCCESSFUL_REACHED

    # Test with all completed items - should be ALL_COMPLETED
    completed_items = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, "result1").to_dict(),
        BatchItem(
            1, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        ).to_dict(),
    ]
    completed_items = {"all": completed_items}
    batch = BatchResult.from_dict(completed_items, CompletionConfig(1))
    assert batch.completion_reason == CompletionReason.ALL_COMPLETED

    # Test empty items - should be ALL_COMPLETED
    batch = BatchResult.from_dict({"all": []}, CompletionConfig(1))
    assert batch.completion_reason == CompletionReason.ALL_COMPLETED


def test_operation_id_determinism_across_shuffles():
    """Test that operation_id depends on Executable.index, not execution order."""

    def index_based_function(index, ctx):
        """Function that returns a result based on the executable index."""
        return f"result_for_index_{index}"

    class TestExecutor(ConcurrentExecutor):
        """Custom executor for testing operation_id determinism."""

        def execute_item(self, child_context, executable):
            return executable.func(child_context)

    # Create executables with specific indices using partial
    num_executables = 50
    funcs = [partial(index_based_function, i) for i in range(num_executables)]

    # Track operation_id -> result associations
    captured_associations = []

    def patched_child_handler(
        func,
        execution_state,
        operation_identifier,
        config: ChildConfig,
        replay_status=None,
    ):
        """Patched child handler that captures operation_id -> result mapping."""
        assert config.is_virtual
        assert operation_identifier.sub_type == "TEST_ITER"
        result = func()  # Execute the function
        captured_associations.append((operation_identifier.operation_id, result))
        return result

    execution_state = Mock()
    execution_state.create_checkpoint = Mock()

    completion_config = CompletionConfig(min_successful=num_executables)

    # Run multiple times with different shuffle orders
    associations_per_run = []

    for run in range(10):  # Test 10 different shuffle orders
        captured_associations.clear()

        # Create executables from shuffled functions
        executables = [Executable(index=i, func=func) for i, func in enumerate(funcs)]
        random.seed(run)  # Different seed for each run
        random.shuffle(executables)

        executor = TestExecutor(
            executables=executables,
            max_concurrency=2,
            completion_config=completion_config,
            sub_type_top="TEST",
            sub_type_iteration="TEST_ITER",
            name_prefix="test_",
            serdes=None,
            nesting_type=NestingType.FLAT,
            operation_id_namespace=_StubNamespace(),
        )

        # Create executor context mock
        executor_context = Mock()
        executor_context._parent_id = "parent_123"  # noqa SLF001

        def create_step_id(index):
            return f"step_{index}"

        executor_context._create_step_id_for_logical_step = create_step_id

        def create_child_context(
            operation_id, *, is_virtual=False, logical_operation_id=None
        ):
            child_ctx = Mock()
            child_ctx.is_replaying.return_value = False
            child_ctx.state = execution_state
            return child_ctx

        executor_context.create_child_context = create_child_context

        with patch(
            "aws_durable_execution_sdk_python.concurrency.executor.child_handler",
            patched_child_handler,
        ):
            executor.execute(execution_state, executor_context)

        associations_per_run.append(captured_associations.copy())

    # first we will verify the validity of the test by ensuring that there exist at least 2 runs with different ordering
    assert any(
        assoc1 != assoc2 for assoc1, assoc2 in combinations(associations_per_run, 2)
    )
    # then we will verify the invariant of association between step_id and result
    associations_per_run = [dict(assoc) for assoc in associations_per_run]
    assert all(
        assoc1 == assoc2 for assoc1, assoc2 in combinations(associations_per_run, 2)
    )


def test_concurrent_executor_replay_with_succeeded_operations():
    """Test ConcurrentExecutor replay method with succeeded operations."""

    def func1(ctx, item, idx, items):
        return f"result_{item}"

    items = ["a", "b"]
    config = MapConfig()

    executor = MapExecutor.from_items(
        items=items,
        func=func1,
        config=config,
        operation_id_namespace=_StubNamespace(),
    )

    # Mock execution state with succeeded operations
    mock_execution_state = Mock()
    mock_execution_state.durable_execution_arn = (
        "arn:aws:durable:us-east-1:123456789012:execution/test"
    )

    def mock_get_checkpoint_result(operation_id):
        mock_result = Mock()
        mock_result.is_succeeded.return_value = True
        mock_result.is_failed.return_value = False
        mock_result.is_replay_children.return_value = False
        mock_result.is_existent.return_value = True
        # Provide properly serialized JSON data
        mock_result.result = f'"cached_result_{operation_id}"'  # JSON string
        return mock_result

    mock_execution_state.get_checkpoint_result = mock_get_checkpoint_result

    def mock_create_step_id_for_logical_step(step):
        return f"op_{step}"

    # Mock executor context
    mock_executor_context = Mock()
    mock_executor_context._create_step_id_for_logical_step = (  # noqa
        mock_create_step_id_for_logical_step
    )

    # Mock child context that has the same execution state
    mock_child_context = Mock()
    mock_child_context.state = mock_execution_state
    mock_executor_context.create_child_context = Mock(return_value=mock_child_context)
    mock_executor_context._parent_id = "parent_id"  # noqa

    result = executor.replay(mock_execution_state, mock_executor_context)

    assert isinstance(result, BatchResult)
    assert len(result.all) == 2
    assert result.all[0].status == BatchItemStatus.SUCCEEDED
    assert result.all[0].result == "cached_result_op_0"
    assert result.all[1].status == BatchItemStatus.SUCCEEDED
    assert result.all[1].result == "cached_result_op_1"


def test_concurrent_executor_replay_with_failed_operations():
    """Test ConcurrentExecutor replay method with failed operations."""

    def func1(ctx, item, idx, items):
        return f"result_{item}"

    items = ["a"]
    config = MapConfig()

    executor = MapExecutor.from_items(
        items=items,
        func=func1,
        config=config,
        operation_id_namespace=_StubNamespace(),
    )

    # Mock execution state with failed operation
    mock_execution_state = Mock()

    def mock_get_checkpoint_result(operation_id):
        mock_result = Mock()
        mock_result.is_succeeded.return_value = False
        mock_result.is_failed.return_value = True
        mock_result.error = Exception("Test error")
        return mock_result

    mock_execution_state.get_checkpoint_result = mock_get_checkpoint_result

    # Mock executor context
    mock_executor_context = Mock()
    mock_executor_context._create_step_id_for_logical_step = Mock(return_value="op_1")

    result = executor.replay(mock_execution_state, mock_executor_context)

    assert isinstance(result, BatchResult)
    assert len(result.all) == 1
    assert result.all[0].status == BatchItemStatus.FAILED
    assert result.all[0].error is not None


def test_concurrent_executor_replay_with_replay_children():
    """Test ConcurrentExecutor replay method when children need re-execution."""

    def func1(ctx, item, idx, items):
        return f"result_{item}"

    items = ["a"]
    config = MapConfig()

    executor = MapExecutor.from_items(
        items=items,
        func=func1,
        config=config,
        operation_id_namespace=_StubNamespace(),
    )

    # Mock execution state with succeeded operation that needs replay
    mock_execution_state = Mock()

    def mock_get_checkpoint_result(operation_id):
        mock_result = Mock()
        mock_result.is_succeeded.return_value = True
        mock_result.is_failed.return_value = False
        mock_result.is_replay_children.return_value = True
        return mock_result

    mock_execution_state.get_checkpoint_result = mock_get_checkpoint_result

    # Mock executor context
    mock_executor_context = Mock()
    mock_executor_context._create_step_id_for_logical_step = Mock(return_value="op_1")

    # Mock _execute_item_in_child_context to return a result
    with patch.object(
        executor, "_execute_item_in_child_context", return_value="re_executed_result"
    ):
        result = executor.replay(mock_execution_state, mock_executor_context)

        assert isinstance(result, BatchResult)
        assert len(result.all) == 1
        assert result.all[0].status == BatchItemStatus.SUCCEEDED
        assert result.all[0].result == "re_executed_result"


def test_batch_item_from_dict_with_error():
    """Test BatchItem.from_dict() with error."""
    data = {
        "index": 3,
        "status": "FAILED",
        "result": None,
        "error": {
            "ErrorType": "ValueError",
            "ErrorMessage": "bad value",
            "StackTrace": [],
        },
    }

    item = BatchItem.from_dict(data)

    assert item.index == 3
    assert item.status == BatchItemStatus.FAILED
    assert item.error.type == "ValueError"
    assert item.error.message == "bad value"


def test_batch_result_with_mixed_statuses():
    """Test BatchResult serialization with mixed item statuses."""
    result = BatchResult(
        all=[
            BatchItem(0, BatchItemStatus.SUCCEEDED, result="success"),
            BatchItem(
                1,
                BatchItemStatus.FAILED,
                error=ErrorObject(message="msg", type="E", data=None, stack_trace=[]),
            ),
            BatchItem(2, BatchItemStatus.STARTED),
        ],
        completion_reason=CompletionReason.FAILURE_TOLERANCE_EXCEEDED,
    )

    serialized = json.dumps(result.to_dict())
    deserialized = BatchResult.from_dict(json.loads(serialized))

    assert len(deserialized.all) == 3
    assert deserialized.all[0].status == BatchItemStatus.SUCCEEDED
    assert deserialized.all[1].status == BatchItemStatus.FAILED
    assert deserialized.all[2].status == BatchItemStatus.STARTED
    assert deserialized.completion_reason == CompletionReason.FAILURE_TOLERANCE_EXCEEDED


def test_batch_result_empty_list():
    """Test BatchResult serialization with empty items list."""
    result = BatchResult(all=[], completion_reason=CompletionReason.ALL_COMPLETED)

    serialized = json.dumps(result.to_dict())
    deserialized = BatchResult.from_dict(json.loads(serialized))

    assert len(deserialized.all) == 0
    assert deserialized.completion_reason == CompletionReason.ALL_COMPLETED


def test_batch_result_complex_nested_data():
    """Test BatchResult with complex nested data structures."""
    complex_result = {
        "users": [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}],
        "metadata": {"count": 2, "timestamp": "2025-10-31"},
    }

    result = BatchResult(
        all=[BatchItem(0, BatchItemStatus.SUCCEEDED, result=complex_result)],
        completion_reason=CompletionReason.ALL_COMPLETED,
    )

    serialized = json.dumps(result.to_dict())
    deserialized = BatchResult.from_dict(json.loads(serialized))

    assert deserialized.all[0].result == complex_result
    assert deserialized.all[0].result["users"][0]["name"] == "Alice"


def test_executor_does_not_deadlock_when_all_tasks_terminal_but_completion_config_allows_failures():
    """Ensure executor returns when all tasks are terminal even if completion rules are confusing."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            if executable.index == 0:
                # fail one task
                raise Exception("boom")  # noqa EM101 TRY002
            return f"ok_{executable.index}"

    # Two tasks, min_successful=2 but tolerated failure_count set to 1.
    # After one fail + one success, counters.is_complete() should return true,
    # should_continue() should return false. counters.is_complete was failing to
    # stop early, which caused map to hang.
    executables = [Executable(0, lambda: "a"), Executable(1, lambda: "b")]
    completion_config = CompletionConfig(
        min_successful=2,
        tolerated_failure_count=1,
        tolerated_failure_percentage=None,
    )

    executor = TestExecutor(
        executables=executables,
        max_concurrency=2,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = Mock()
    execution_state.create_checkpoint = Mock()
    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    # Should return (not hang) and batch should reflect one FAILED and one SUCCEEDED
    result = executor.execute(execution_state, executor_context)
    statuses = {item.index: item.status for item in result.all}
    assert statuses[0] == BatchItemStatus.FAILED
    assert statuses[1] == BatchItemStatus.SUCCEEDED


def test_executor_terminates_quickly_when_impossible_to_succeed():
    """Test that executor terminates when min_successful becomes impossible."""
    executed_count = {"value": 0}

    def task_func(ctx, item, idx, items):
        executed_count["value"] += 1
        if idx < 2:
            raise Exception(f"fail_{idx}")  # noqa EM102 TRY002
        time.sleep(0.05)
        return f"ok_{idx}"

    items = list(range(100))
    config = MapConfig(
        max_concurrency=10,
        completion_config=CompletionConfig(
            min_successful=99, tolerated_failure_count=1
        ),
    )

    executor = MapExecutor.from_items(
        items=items,
        func=task_func,
        config=config,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = Mock()
    execution_state.create_checkpoint = Mock()
    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    result = executor.execute(execution_state, executor_context)

    # With tolerated_failure_count=1, executor stops when failure_count > 1 (at 2 failures)
    # Executor terminates early rather than executing all 100 tasks
    assert executed_count["value"] < 100
    assert result.completion_reason == CompletionReason.FAILURE_TOLERANCE_EXCEEDED, (
        executed_count
    )
    assert sum(1 for item in result.all if item.status == BatchItemStatus.FAILED) == 2
    assert (
        sum(1 for item in result.all if item.status == BatchItemStatus.SUCCEEDED) < 98
    )


def test_executor_exits_early_with_min_successful():
    """Test that parallel exits immediately when min_successful is reached without waiting for other branches."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            return executable.func()

    execution_times = []

    def fast_branch():
        execution_times.append(("fast", time.time()))
        return "fast_result"

    def slow_branch():
        execution_times.append(("slow_start", time.time()))
        time.sleep(2)  # Long sleep
        execution_times.append(("slow_end", time.time()))
        return "slow_result"

    executables = [
        Executable(0, fast_branch),
        Executable(1, slow_branch),
    ]

    completion_config = CompletionConfig(min_successful=1)

    executor = TestExecutor(
        executables=executables,
        max_concurrency=2,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = Mock()
    execution_state.create_checkpoint = Mock()
    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda idx: f"step_{idx}"
    executor_context._parent_id = "parent"  # noqa: SLF001

    def create_child_context(op_id, *, is_virtual=False, logical_operation_id=None):
        child = Mock()
        child.state = execution_state
        child.state.wrap_user_function = lambda func, *args, **kwargs: func
        return child

    executor_context.create_child_context = create_child_context

    start_time = time.time()
    result = executor.execute(execution_state, executor_context)
    elapsed_time = time.time() - start_time

    # Should complete in less than 1.5 second (not wait for 2-second sleep)
    assert elapsed_time < 1.5, f"Took {elapsed_time}s, expected < 1.5s"

    # Result should show MIN_SUCCESSFUL_REACHED
    assert result.completion_reason == CompletionReason.MIN_SUCCESSFUL_REACHED

    # Fast branch should succeed
    assert result.all[0].status == BatchItemStatus.SUCCEEDED
    assert result.all[0].result == "fast_result"

    # Slow branch should be marked as STARTED (incomplete)
    assert result.all[1].status == BatchItemStatus.STARTED

    # Verify counts
    assert result.success_count == 1
    assert result.failure_count == 0
    assert result.started_count == 1
    assert result.total_count == 2


def test_executor_returns_with_incomplete_branches():
    """Test that executor returns when min_successful is reached, leaving other branches incomplete."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            return executable.func()

    operation_tracker = Mock()

    def fast_branch():
        operation_tracker.fast_executed()
        return "fast_result"

    def slow_branch():
        operation_tracker.slow_started()
        time.sleep(2)  # Long sleep
        operation_tracker.slow_completed()
        return "slow_result"

    executables = [
        Executable(0, fast_branch),
        Executable(1, slow_branch),
    ]

    completion_config = CompletionConfig(min_successful=1)

    executor = TestExecutor(
        executables=executables,
        max_concurrency=2,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = Mock()
    execution_state.create_checkpoint = Mock()
    execution_state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda idx: f"step_{idx}"
    executor_context._parent_id = "parent"  # noqa: SLF001
    executor_context.create_child_context = (
        lambda op_id, *, is_virtual=False, logical_operation_id=None: Mock(
            state=execution_state
        )
    )

    result = executor.execute(execution_state, executor_context)

    # Verify fast branch executed
    assert operation_tracker.fast_executed.call_count == 1

    # Slow branch may or may not have started (depends on thread scheduling)
    # but it definitely should not have completed
    assert operation_tracker.slow_completed.call_count == 0, (
        "Executor should return before slow branch completes"
    )

    # Result should show MIN_SUCCESSFUL_REACHED
    assert result.completion_reason == CompletionReason.MIN_SUCCESSFUL_REACHED

    # Verify counts - one succeeded, one incomplete
    assert result.success_count == 1
    assert result.failure_count == 0
    assert result.started_count == 1
    assert result.total_count == 2


def test_executor_returns_before_slow_branch_completes():
    """Test that executor returns immediately when min_successful is reached, not waiting for slow branches."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            return executable.func()

    slow_branch_mock = Mock()

    def fast_func():
        return "fast"

    def slow_func():
        time.sleep(3)  # Sleep
        slow_branch_mock.completed()  # Should not be called before executor returns
        return "slow"

    executables = [Executable(0, fast_func), Executable(1, slow_func)]
    completion_config = CompletionConfig(min_successful=1)

    executor = TestExecutor(
        executables=executables,
        max_concurrency=2,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = Mock()
    execution_state.create_checkpoint = Mock()
    execution_state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda idx: f"step_{idx}"
    executor_context._parent_id = "parent"  # noqa: SLF001
    executor_context.create_child_context = (
        lambda op_id, *, is_virtual=False, logical_operation_id=None: Mock(
            state=execution_state
        )
    )

    result = executor.execute(execution_state, executor_context)

    # Executor should have returned before slow branch completed
    assert not slow_branch_mock.completed.called, (
        "Executor should return before slow branch completes"
    )

    # Result should show MIN_SUCCESSFUL_REACHED
    assert result.completion_reason == CompletionReason.MIN_SUCCESSFUL_REACHED

    # Verify counts
    assert result.success_count == 1
    assert result.failure_count == 0
    assert result.started_count == 1
    assert result.total_count == 2


def test_from_items_no_config_with_failures():
    """Validates: Requirements 2.4 - Fail-fast with no config."""
    items = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, result="ok"),
        BatchItem(
            1, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        ),
    ]
    result = BatchResult.from_items(items, completion_config=None)
    assert result.completion_reason == CompletionReason.FAILURE_TOLERANCE_EXCEEDED


def test_from_items_empty_config_with_failures():
    """Validates: Requirements 2.5 - Fail-fast with empty config."""
    items = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, result="ok"),
        BatchItem(
            1, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        ),
    ]
    config = CompletionConfig()  # All fields None
    result = BatchResult.from_items(items, completion_config=config)
    assert result.completion_reason == CompletionReason.FAILURE_TOLERANCE_EXCEEDED


def test_from_items_tolerance_checked_before_all_completed():
    """Validates: Requirements 2.1, 2.2 - Tolerance priority."""
    items = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, result="ok"),
        BatchItem(
            1, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        ),
        BatchItem(
            2, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        ),
    ]
    config = CompletionConfig(tolerated_failure_count=1)
    result = BatchResult.from_items(items, completion_config=config)
    # All completed but tolerance exceeded - should return TOLERANCE_EXCEEDED
    assert result.completion_reason == CompletionReason.FAILURE_TOLERANCE_EXCEEDED


def test_from_items_all_completed_within_tolerance():
    """Validates: Requirements 1.1 - All completed."""
    items = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, result="ok"),
        BatchItem(
            1, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        ),
    ]
    config = CompletionConfig(tolerated_failure_count=1)
    result = BatchResult.from_items(items, completion_config=config)
    assert result.completion_reason == CompletionReason.ALL_COMPLETED


def test_from_items_min_successful_reached():
    """Validates: Requirements 1.3 - Min successful."""
    items = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, result="ok"),
        BatchItem(1, BatchItemStatus.SUCCEEDED, result="ok"),
        BatchItem(2, BatchItemStatus.STARTED),
    ]
    config = CompletionConfig(min_successful=2)
    result = BatchResult.from_items(items, completion_config=config)
    assert result.completion_reason == CompletionReason.MIN_SUCCESSFUL_REACHED


def test_from_items_tolerance_count_exceeded():
    """Validates: Requirements 1.2 - Tolerance count."""
    items = [
        BatchItem(
            0, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        ),
        BatchItem(
            1, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        ),
        BatchItem(2, BatchItemStatus.STARTED),
    ]
    config = CompletionConfig(tolerated_failure_count=1)
    result = BatchResult.from_items(items, completion_config=config)
    assert result.completion_reason == CompletionReason.FAILURE_TOLERANCE_EXCEEDED


def test_from_items_tolerance_percentage_exceeded():
    """Validates: Requirements 1.2 - Tolerance percentage."""
    items = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, result="ok"),
        BatchItem(
            1, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        ),
        BatchItem(
            2, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        ),
        BatchItem(
            3, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        ),
    ]
    config = CompletionConfig(tolerated_failure_percentage=50.0)
    # 3 failures out of 4 = 75% > 50%
    result = BatchResult.from_items(items, completion_config=config)
    assert result.completion_reason == CompletionReason.FAILURE_TOLERANCE_EXCEEDED


def test_from_items_tolerance_priority_over_min_successful():
    """Validates: Requirements 2.3 - Tolerance takes precedence."""
    items = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, result="ok"),
        BatchItem(1, BatchItemStatus.SUCCEEDED, result="ok"),
        BatchItem(
            2, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        ),
        BatchItem(
            3, BatchItemStatus.FAILED, error=ErrorObject("msg", "Error", None, None)
        ),
    ]
    config = CompletionConfig(min_successful=2, tolerated_failure_count=1)
    # Min successful reached (2) but tolerance exceeded (2 > 1)
    result = BatchResult.from_items(items, completion_config=config)
    assert result.completion_reason == CompletionReason.FAILURE_TOLERANCE_EXCEEDED


def test_from_items_empty_array():
    """Validates: Edge case - empty items."""
    items = []
    result = BatchResult.from_items(items, completion_config=None)
    assert result.completion_reason == CompletionReason.ALL_COMPLETED
    assert result.total_count == 0


def test_from_items_all_succeeded():
    """Validates: All items succeeded."""
    items = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, result="ok1"),
        BatchItem(1, BatchItemStatus.SUCCEEDED, result="ok2"),
    ]
    result = BatchResult.from_items(items, completion_config=None)
    assert result.completion_reason == CompletionReason.ALL_COMPLETED
    assert result.success_count == 2


# endregion Completion Reason Inference Tests

# region Virtual-context wire-format tests


def test_flat_mode_stamps_grandparent_as_inner_op_parent_id():
    """In FLAT mode, inner operations in a branch stamp the map/parallel op id as parent_id.

    This is the core FLAT-mode invariant. Inner operations must not
    stamp the branch's own operation id (that would reproduce the
    NESTED hierarchy) — they must stamp the enclosing map/parallel op
    id, so the branch is collapsed out of the observable hierarchy
    even though it still exists as a logical scope for concurrency
    and step-id prefixing.

    The test drives `_execute_item_in_child_context` with a real
    non-virtual executor context, captures the child context the
    executor builds for the branch, and asserts the branch's
    `_parent_id` equals the executor_context's own `_parent_id`.
    """

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            # Record the child context we receive so the assertions below can
            # inspect its identity fields.
            self.last_child_context = child_context
            return executable.func(child_context)

    execution_state = Mock()
    execution_state.create_checkpoint = Mock()
    execution_state.wrap_user_function = lambda func, *args, **kwargs: func

    # Mock out the checkpoint so the real child_handler reports "not
    # existent" (non-existent checkpoint -> normal execution path).
    mock_checkpoint = Mock()
    mock_checkpoint.is_succeeded.return_value = False
    mock_checkpoint.is_failed.return_value = False
    mock_checkpoint.is_existent.return_value = False
    mock_checkpoint.is_replay_children.return_value = False
    execution_state.get_checkpoint_result.return_value = mock_checkpoint

    # Build a real DurableContext that represents the map/parallel op.
    map_op_id = "map-op-id"
    execution_context = ExecutionContext(
        durable_execution_arn="arn:aws:durable:us-east-1:0:execution/test"
    )
    executor_context = DurableContext(
        state=execution_state,
        execution_context=execution_context,
        parent_id=map_op_id,  # This context *is* the map/parallel op.
    )

    executables = [Executable(index=0, func=lambda ctx: "ok")]
    executor = TestExecutor(
        executables=executables,
        max_concurrency=1,
        completion_config=CompletionConfig(min_successful=1),
        sub_type_top="MAP",
        sub_type_iteration="MAP_ITER",
        name_prefix="branch-",
        serdes=None,
        nesting_type=NestingType.FLAT,
        operation_id_namespace=_StubNamespace(),
    )

    executor._execute_item_in_child_context(executor_context, executables[0])  # noqa: SLF001

    # The branch's child context must be virtual AND propagate the
    # map/parallel op id as its _parent_id. Inner operations stamping
    # self._parent_id will therefore report to the map/parallel op.
    branch_ctx = executor.last_child_context
    assert branch_ctx.is_virtual is True
    assert branch_ctx._parent_id == map_op_id  # noqa: SLF001
    # The step-id prefix is the branch's own operation id (stable replay id).
    assert branch_ctx._step_id_prefix != map_op_id  # noqa: SLF001


def test_nested_mode_stamps_branch_op_as_inner_op_parent_id():
    """In NESTED mode, inner operations in a branch stamp the branch's own operation id as parent_id."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            self.last_child_context = child_context
            return executable.func(child_context)

    execution_state = Mock()
    execution_state.create_checkpoint = Mock()
    execution_state.wrap_user_function = lambda func, *args, **kwargs: func

    mock_checkpoint = Mock()
    mock_checkpoint.is_succeeded.return_value = False
    mock_checkpoint.is_failed.return_value = False
    mock_checkpoint.is_existent.return_value = False
    mock_checkpoint.is_replay_children.return_value = False
    execution_state.get_checkpoint_result.return_value = mock_checkpoint

    map_op_id = "map-op-id"
    execution_context = ExecutionContext(
        durable_execution_arn="arn:aws:durable:us-east-1:0:execution/test"
    )
    executor_context = DurableContext(
        state=execution_state,
        execution_context=execution_context,
        parent_id=map_op_id,
    )

    executables = [Executable(index=0, func=lambda ctx: "ok")]
    executor = TestExecutor(
        executables=executables,
        max_concurrency=1,
        completion_config=CompletionConfig(min_successful=1),
        sub_type_top="MAP",
        sub_type_iteration="MAP_ITER",
        name_prefix="branch-",
        serdes=None,
        nesting_type=NestingType.NESTED,
        operation_id_namespace=_StubNamespace(),
    )

    executor._execute_item_in_child_context(executor_context, executables[0])  # noqa: SLF001

    # In NESTED mode, the branch is a regular child — its _parent_id is
    # its own operation id, not the grandparent.
    branch_ctx = executor.last_child_context
    assert branch_ctx.is_virtual is False
    assert branch_ctx._parent_id == branch_ctx._step_id_prefix  # noqa: SLF001
    assert branch_ctx._parent_id != map_op_id  # noqa: SLF001


# endregion Virtual-context wire-format tests


def test_flat_mode_produces_deterministic_step_ids_across_runs():
    """Step ids and inner parent_ids must be deterministic under FLAT mode.

    Replay depends on regenerating the same operation ids for the same
    logical inputs. This test runs the same executor twice against
    fresh executor contexts and asserts that the resulting set of
    (step_id_prefix, parent_id) pairs is identical. Any source of
    non-determinism (e.g. step prefixes that depend on thread
    completion order, or parent-id propagation that's different on
    the second run) would show up here as a mismatch and would cause
    `NonDeterministicExecutionException` at replay time in production.
    """

    class TestExecutor(ConcurrentExecutor):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.captured = []

        def execute_item(self, child_context, executable):
            self.captured.append(
                (
                    child_context._step_id_prefix,  # noqa: SLF001
                    child_context._parent_id,  # noqa: SLF001
                )
            )
            return executable.func(child_context)

    def make_run():
        execution_state = Mock()
        execution_state.create_checkpoint = Mock()

        mock_checkpoint = Mock()
        mock_checkpoint.is_succeeded.return_value = False
        mock_checkpoint.is_failed.return_value = False
        mock_checkpoint.is_existent.return_value = False
        mock_checkpoint.is_replay_children.return_value = False
        execution_state.get_checkpoint_result.return_value = mock_checkpoint

        execution_context = ExecutionContext(
            durable_execution_arn="arn:aws:durable:us-east-1:0:execution/test"
        )
        executor_context = DurableContext(
            state=execution_state,
            execution_context=execution_context,
            parent_id="map-op-id",
        )

        executables = [
            Executable(index=i, func=lambda ctx, i=i: f"r{i}") for i in range(3)
        ]
        executor = TestExecutor(
            executables=executables,
            max_concurrency=3,
            completion_config=CompletionConfig(min_successful=3),
            sub_type_top="MAP",
            sub_type_iteration="MAP_ITER",
            name_prefix="branch-",
            serdes=None,
            nesting_type=NestingType.FLAT,
            operation_id_namespace=_StubNamespace(),
        )
        executor.execute(execution_state, executor_context)
        return executor.captured

    run_a = make_run()
    run_b = make_run()

    # Ordering of captured items is non-deterministic because branches run
    # on a ThreadPoolExecutor. What matters is that the SET of (prefix,
    # parent_id) pairs is identical across runs — i.e. replay reconstructs
    # the same branch identity regardless of completion order.
    assert sorted(run_a) == sorted(run_b), (
        "FLAT-mode branch step-id prefixes and parent_ids must be identical "
        f"across runs. Run A: {run_a!r}; Run B: {run_b!r}"
    )
    # Sanity: all branches reported grandparent (map op id) as their parent.
    assert all(parent_id == "map-op-id" for _prefix, parent_id in run_a)


# region Branch state transitions


def test_branch_initial_state():
    branch = Branch(Executable(3, lambda: "test"))
    assert branch.status is BranchStatus.PENDING
    assert branch.index == 3
    assert branch.result is None
    assert branch.error is None
    assert branch.resume_at is None


def test_branch_start_clears_resume_at():
    branch = Branch(Executable(0, lambda: "test"))
    branch.suspend_until(123.0)
    assert branch.status is BranchStatus.SUSPENDED_WITH_TIMEOUT
    assert branch.resume_at == 123.0
    branch.start()
    assert branch.status is BranchStatus.RUNNING
    assert branch.resume_at is None


def test_branch_complete_stores_result():
    branch = Branch(Executable(0, lambda: "test"))
    branch.start()
    branch.complete("result")
    assert branch.status is BranchStatus.COMPLETED
    assert branch.result == "result"


def test_branch_fail_stores_error():
    branch = Branch(Executable(0, lambda: "test"))
    branch.start()
    error = ValueError("boom")
    branch.fail(error)
    assert branch.status is BranchStatus.FAILED
    assert branch.error is error


def test_branch_suspend_not_terminal():
    branch = Branch(Executable(0, lambda: "test"))
    branch.start()
    branch.suspend()
    assert branch.status is BranchStatus.SUSPENDED
    assert branch.resume_at is None


def test_branch_suspend_until_not_terminal():
    branch = Branch(Executable(0, lambda: "test"))
    branch.start()
    branch.suspend_until(456.0)
    assert branch.status is BranchStatus.SUSPENDED_WITH_TIMEOUT
    assert branch.resume_at == 456.0


def test_branch_start_rejects_invalid_source_states():
    branch = Branch(Executable(0, lambda: "test"))
    branch.start()
    branch.complete("done")
    with pytest.raises(InvalidStateError, match="Cannot start branch 0"):
        branch.start()

    suspended = Branch(Executable(1, lambda: "test"))
    suspended.start()
    suspended.suspend()
    with pytest.raises(InvalidStateError, match="Cannot start branch 1"):
        suspended.start()


def test_branch_start_allows_timed_resume():
    branch = Branch(Executable(0, lambda: "test"))
    branch.start()
    branch.suspend_until(123.0)
    branch.start()
    assert branch.status is BranchStatus.RUNNING


def test_create_result_raises_on_failed_branch_without_error():
    executables = [Executable(0, lambda: "test")]
    executor = _make_executor(executables, max_concurrency=1)
    branch = Branch(executables[0])
    branch.status = BranchStatus.FAILED
    executor.branches = [branch]
    with pytest.raises(InvalidStateError, match="unexpected state"):
        executor._create_result()  # noqa: SLF001


# endregion Branch state transitions


# region CompletionPolicy


def test_completion_policy_from_config_none():
    policy = CompletionPolicy.from_config(5, None)
    assert policy.total == 5
    assert policy.min_successful is None
    assert policy.tolerated_failure_count is None
    assert policy.tolerated_failure_percentage is None
    assert not policy.has_criteria


def test_completion_policy_from_config_copies_fields():
    config = CompletionConfig(
        min_successful=2,
        tolerated_failure_count=3,
        tolerated_failure_percentage=50.0,
    )
    policy = CompletionPolicy.from_config(10, config)
    assert policy.total == 10
    assert policy.min_successful == 2
    assert policy.tolerated_failure_count == 3
    assert policy.tolerated_failure_percentage == 50.0
    assert policy.has_criteria


def test_completion_policy_fail_fast_without_criteria():
    policy = CompletionPolicy.from_config(5, CompletionConfig())
    assert policy.should_continue(failed=0)
    assert not policy.should_continue(failed=1)
    assert policy.is_tolerance_exceeded(failed=1)


def test_completion_policy_min_successful_only_does_not_fail_fast():
    policy = CompletionPolicy.from_config(5, CompletionConfig(min_successful=2))
    assert policy.should_continue(failed=1)
    assert policy.should_continue(failed=4)


def test_completion_policy_tolerated_failure_count_boundary():
    policy = CompletionPolicy.from_config(
        10, CompletionConfig(tolerated_failure_count=2)
    )
    assert policy.should_continue(failed=2)
    assert not policy.should_continue(failed=3)


def test_completion_policy_tolerated_failure_percentage_boundary():
    policy = CompletionPolicy.from_config(
        10, CompletionConfig(tolerated_failure_percentage=30)
    )
    assert policy.should_continue(failed=3)
    assert not policy.should_continue(failed=4)


def test_completion_policy_percentage_with_zero_total():
    policy = CompletionPolicy.from_config(
        0, CompletionConfig(tolerated_failure_percentage=30)
    )
    assert not policy.is_tolerance_exceeded(failed=0)


def test_completion_policy_is_complete_all_done():
    policy = CompletionPolicy.from_config(3, CompletionConfig())
    assert not policy.is_complete(succeeded=1, failed=1)
    assert policy.is_complete(succeeded=2, failed=1)


def test_completion_policy_is_complete_min_successful():
    policy = CompletionPolicy.from_config(5, CompletionConfig(min_successful=2))
    assert not policy.is_complete(succeeded=1, failed=0)
    assert policy.is_complete(succeeded=2, failed=0)


def test_completion_policy_reason_tolerance_checked_first():
    policy = CompletionPolicy.from_config(
        2, CompletionConfig(tolerated_failure_count=0)
    )
    assert (
        policy.reason(succeeded=1, failed=1)
        is CompletionReason.FAILURE_TOLERANCE_EXCEEDED
    )


def test_completion_policy_reason_all_completed():
    policy = CompletionPolicy.from_config(
        2, CompletionConfig(tolerated_failure_count=1)
    )
    assert policy.reason(succeeded=1, failed=1) is CompletionReason.ALL_COMPLETED


def test_completion_policy_reason_min_successful():
    policy = CompletionPolicy.from_config(5, CompletionConfig(min_successful=2))
    assert (
        policy.reason(succeeded=2, failed=0) is CompletionReason.MIN_SUCCESSFUL_REACHED
    )


def test_completion_policy_reason_defaults_to_all_completed():
    policy = CompletionPolicy.from_config(5, CompletionConfig(min_successful=3))
    assert policy.reason(succeeded=1, failed=0) is CompletionReason.ALL_COMPLETED


def test_completion_policy_from_config_copies_should_complete():
    def predicate(s: CompletionStatus) -> CompletionDecision:
        return complete_batch() if s.success_count >= 2 else continue_batch()

    config: CompletionConfig = CompletionConfig(should_complete=predicate)
    policy: CompletionPolicy = CompletionPolicy.from_config(5, config)
    assert policy.should_complete is predicate
    assert policy.min_successful is None


def test_completion_policy_should_complete_disables_tolerance():
    """When a predicate is active, tolerance checking is disabled."""

    def predicate(s: CompletionStatus) -> CompletionDecision:
        return complete_batch() if s.success_count >= 3 else continue_batch()

    policy: CompletionPolicy = CompletionPolicy(
        total=5,
        should_complete=predicate,
    )
    # Tolerance is disabled when predicate is active
    assert not policy.is_tolerance_exceeded(failed=5)
    assert policy.should_continue(failed=5)


def test_completion_policy_should_complete_is_complete_true():
    """Predicate returns True when success threshold is met."""

    def predicate(s: CompletionStatus) -> CompletionDecision:
        return complete_batch() if s.success_count >= 2 else continue_batch()

    policy: CompletionPolicy = CompletionPolicy.from_config(
        5, CompletionConfig(should_complete=predicate)
    )
    assert not policy.is_complete(succeeded=1, failed=0)
    assert policy.is_complete(succeeded=2, failed=0)
    assert policy.is_complete(succeeded=2, failed=1)


def test_completion_policy_should_complete_is_complete_all_done():
    """Batch completes when all items finish regardless of predicate."""

    def predicate(s: CompletionStatus) -> CompletionDecision:
        return continue_batch()

    policy: CompletionPolicy = CompletionPolicy.from_config(
        3, CompletionConfig(should_complete=predicate)
    )
    assert not policy.is_complete(succeeded=1, failed=1)
    assert policy.is_complete(succeeded=2, failed=1)


def test_completion_policy_should_complete_reason_custom():
    """Reason is CUSTOM_COMPLETION when predicate triggers early exit."""

    def predicate(s: CompletionStatus) -> CompletionDecision:
        return complete_batch() if s.success_count >= 2 else continue_batch()

    policy: CompletionPolicy = CompletionPolicy.from_config(
        5, CompletionConfig(should_complete=predicate)
    )
    assert (
        policy.reason(succeeded=2, failed=0)
        is CompletionReason.CUSTOM_COMPLETION_SUCCEEDED
    )


def test_completion_policy_should_complete_reason_all_completed():
    """Reason is ALL_COMPLETED when all items finish without predicate firing."""

    def predicate(s: CompletionStatus) -> CompletionDecision:
        return complete_batch() if s.success_count >= 10 else continue_batch()

    policy: CompletionPolicy = CompletionPolicy.from_config(
        3, CompletionConfig(should_complete=predicate)
    )
    assert policy.reason(succeeded=2, failed=1) is CompletionReason.ALL_COMPLETED


def test_completion_policy_should_complete_receives_correct_status():
    """Predicate receives a CompletionStatus with correct counts."""
    received: list[CompletionStatus] = []

    def capture(status: CompletionStatus) -> CompletionDecision:
        received.append(status)
        return complete_batch() if status.success_count >= 2 else continue_batch()

    policy: CompletionPolicy = CompletionPolicy.from_config(
        5, CompletionConfig(should_complete=capture)
    )
    result: bool = policy.is_complete(succeeded=1, failed=1)
    assert not result
    assert len(received) == 1
    assert received[0].success_count == 1
    assert received[0].failure_count == 1
    assert received[0].completed_count == 2
    assert received[0].total_count == 5


def test_completion_config_should_complete_mutually_exclusive_with_thresholds():
    """should_complete cannot be combined with threshold fields."""

    def predicate(s: CompletionStatus) -> CompletionDecision:
        return complete_batch() if s.success_count >= 3 else continue_batch()

    with pytest.raises(ValidationError):
        CompletionConfig(
            min_successful=1,
            should_complete=predicate,
        )
    with pytest.raises(ValidationError):
        CompletionConfig(
            tolerated_failure_count=0,
            should_complete=predicate,
        )
    with pytest.raises(ValidationError):
        CompletionConfig(
            tolerated_failure_percentage=50,
            should_complete=predicate,
        )


# endregion CompletionPolicy


# region In-flight window semantics


def _make_executor_mocks():
    """Build the execution_state / executor_context mock pair used by executor tests."""
    execution_state = Mock()
    execution_state.create_checkpoint = Mock()
    execution_state.wrap_user_function = lambda func, *args, **kwargs: func
    # Default: no branch has a prior checkpoint (fresh run).
    _absent = Mock()
    _absent.is_succeeded.return_value = False
    _absent.is_failed.return_value = False
    execution_state.get_checkpoint_result = Mock(return_value=_absent)
    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda idx: f"step_{idx}"
    executor_context._parent_id = "parent"  # noqa: SLF001

    def create_child_context(op_id, *, is_virtual=False, logical_operation_id=None):
        child_context = Mock(state=execution_state)
        child_context.is_replaying.return_value = False
        return child_context

    executor_context.create_child_context = create_child_context
    return execution_state, executor_context


class _RecordingExecutor(ConcurrentExecutor):
    """Executor whose items delegate to the Executable's own callable."""

    def execute_item(self, child_context, executable):
        return executable.func()


def _make_executor(executables, max_concurrency, completion_config=None):
    return _RecordingExecutor(
        executables=executables,
        max_concurrency=max_concurrency,
        completion_config=completion_config or CompletionConfig(),
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )


def test_max_concurrency_bounds_simultaneous_execution():
    """At most max_concurrency items execute simultaneously."""
    lock = threading.Lock()
    active = 0
    peak = 0

    def tracked():
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
        time.sleep(0.05)
        with lock:
            active -= 1
        return "ok"

    executables = [Executable(i, tracked) for i in range(6)]
    executor = _make_executor(executables, max_concurrency=2)
    execution_state, executor_context = _make_executor_mocks()

    result = executor.execute(execution_state, executor_context)

    assert peak <= 2
    assert result.success_count == 6
    assert result.completion_reason is CompletionReason.ALL_COMPLETED


def test_suspended_branch_holds_concurrency_slot():
    """A suspended branch keeps its slot: pending items must not start (issue #279)."""
    started: list[int] = []

    def suspending(index: int):
        started.append(index)
        msg = "awaiting callback"
        raise SuspendExecution(msg)

    executables = [
        Executable(0, partial(suspending, 0)),
        Executable(1, partial(suspending, 1)),
        Executable(2, partial(suspending, 2)),
    ]
    executor = _make_executor(executables, max_concurrency=2)
    execution_state, executor_context = _make_executor_mocks()

    with pytest.raises(SuspendExecution):
        executor.execute(execution_state, executor_context)

    assert sorted(started) == [0, 1]


def test_slot_freed_on_completion_admits_next_item():
    """A terminal completion frees a slot; a suspension does not."""
    started: list[int] = []

    def completing(index: int):
        started.append(index)
        return f"result_{index}"

    def suspending(index: int):
        started.append(index)
        msg = "awaiting callback"
        raise SuspendExecution(msg)

    executables = [
        Executable(0, partial(completing, 0)),
        Executable(1, partial(suspending, 1)),
        Executable(2, partial(completing, 2)),
    ]
    executor = _make_executor(executables, max_concurrency=2)
    execution_state, executor_context = _make_executor_mocks()

    with pytest.raises(SuspendExecution):
        executor.execute(execution_state, executor_context)

    assert sorted(started) == [0, 1, 2]


def test_branches_start_in_index_order():
    started: list[int] = []

    def record(index: int):
        started.append(index)
        return index

    executables = [Executable(i, partial(record, i)) for i in range(4)]
    executor = _make_executor(executables, max_concurrency=1)
    execution_state, executor_context = _make_executor_mocks()

    result = executor.execute(execution_state, executor_context)

    assert started == [0, 1, 2, 3]
    assert result.success_count == 4


def test_timed_suspend_resumes_in_process_while_sibling_runs():
    """A due timed suspend is resumed in-process while another branch is running."""
    resumed = threading.Event()
    call_counts = {0: 0}

    def timed_then_ok():
        call_counts[0] += 1
        if call_counts[0] == 1:
            msg = "retry shortly"
            raise TimedSuspendExecution(msg, time.time() + 0.3)
        resumed.set()
        return "ok_after_resume"

    def slow_sibling():
        resumed.wait(timeout=5.0)
        return "sibling"

    executables = [Executable(0, timed_then_ok), Executable(1, slow_sibling)]
    executor = _make_executor(executables, max_concurrency=2)
    execution_state, executor_context = _make_executor_mocks()

    result = executor.execute(execution_state, executor_context)

    assert call_counts[0] == 2
    assert result.success_count == 2
    assert result.completion_reason is CompletionReason.ALL_COMPLETED
    # One refresh is requested for the resume time and waited on before the
    # wave is resubmitted.
    execution_state.schedule_refresh.assert_called_once()
    execution_state.schedule_refresh.return_value.wait.assert_called_once()


def test_branches_sharing_a_resume_time_request_one_refresh():
    """Two branches suspend until the same time while a sibling runs. The
    coordinator requests one refresh for that time and waits on it once."""
    # In the future, so both suspensions are recorded before the wave is due.
    resume_at = time.time() + 0.3
    release = threading.Event()
    call_counts: dict[int, int] = {}

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            index = executable.index
            call_counts[index] = call_counts.get(index, 0) + 1
            if index == 0:
                assert release.wait(timeout=5)
                return "long"
            if call_counts[index] == 1:
                msg = "wait"
                raise TimedSuspendExecution(msg, resume_at)
            if all(call_counts.get(i) == 2 for i in (1, 2)):
                release.set()
            return f"resumed{index}"

    executor = TestExecutor(
        executables=[Executable(i, lambda: None) for i in range(3)],
        max_concurrency=3,
        completion_config=CompletionConfig(
            min_successful=3,
            tolerated_failure_count=None,
            tolerated_failure_percentage=None,
        ),
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )
    execution_state = Mock()
    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    result = executor.execute(execution_state, executor_context)

    assert result.success_count == 3
    execution_state.schedule_refresh.assert_called_once_with(resume_at)
    execution_state.schedule_refresh.return_value.wait.assert_called_once()


def test_wave_resumes_branches_in_index_order():
    """Branch 2 suspends before branch 1, both until the same time. The wave
    resumes them as 1 then 2, not in the order their suspensions arrived."""
    resume_at = time.time() + 0.3
    release_long = threading.Event()
    resumed: list[int] = []  # start() calls on suspended branches, coordinator order
    call_counts: dict[int, int] = {}
    original_start = Branch.start

    def recording_start(branch):
        if branch.status is BranchStatus.SUSPENDED_WITH_TIMEOUT:
            resumed.append(branch.index)
        original_start(branch)

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            index = executable.index
            call_counts[index] = call_counts.get(index, 0) + 1
            if index == 0:
                assert release_long.wait(timeout=5)
                return "long"
            if call_counts[index] == 1:
                if index == 1:
                    # Raise only once the coordinator has recorded branch 2's
                    # suspension, so the two events arrive as 2 then 1.
                    deadline = time.monotonic() + 5
                    while (
                        self.branches[2].status
                        is not BranchStatus.SUSPENDED_WITH_TIMEOUT
                    ):
                        assert time.monotonic() < deadline
                        time.sleep(0.001)
                msg = "wait"
                raise TimedSuspendExecution(msg, resume_at)
            if call_counts.get(1) == 2 and call_counts.get(2) == 2:
                release_long.set()
            return f"resumed{index}"

    executor = TestExecutor(
        executables=[Executable(i, lambda: None) for i in range(3)],
        max_concurrency=3,
        completion_config=CompletionConfig(
            min_successful=3,
            tolerated_failure_count=None,
            tolerated_failure_percentage=None,
        ),
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )
    execution_state = Mock()
    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    with patch.object(Branch, "start", recording_start):
        result = executor.execute(execution_state, executor_context)

    assert result.success_count == 3
    assert resumed == [1, 2]


def test_early_completion_cancels_unused_refresh():
    """min_successful is met while another branch waits on a far timed resume.
    The coordinator will never wait for that refresh, so it cancels it. Sending
    it later would waste a request."""

    refresh_requested = threading.Event()

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            if executable.index == 0:
                # Complete only after the coordinator has requested the refresh
                # for branch 1, so the cancel path is always exercised.
                assert refresh_requested.wait(timeout=5)
                return "fast"
            msg = "far away"
            raise TimedSuspendExecution(msg, time.time() + 3600)

    executor = TestExecutor(
        executables=[Executable(0, lambda: "a"), Executable(1, lambda: "b")],
        max_concurrency=2,
        completion_config=CompletionConfig(
            min_successful=1,
            tolerated_failure_count=None,
            tolerated_failure_percentage=None,
        ),
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = Mock()
    refresh = Mock()

    def schedule_refresh(_resume_at):
        refresh_requested.set()
        return refresh

    execution_state.schedule_refresh = Mock(side_effect=schedule_refresh)
    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    result = executor.execute(execution_state, executor_context)

    assert result.success_count == 1
    execution_state.schedule_refresh.assert_called_once()
    refresh.cancel.assert_called_once()
    refresh.wait.assert_not_called()


def test_all_timed_suspended_parent_suspends_with_earliest_timestamp():
    earliest = time.time() + 100
    latest = time.time() + 200

    def suspend_at(timestamp: float):
        msg = "retry later"
        raise TimedSuspendExecution(msg, timestamp)

    executables = [
        Executable(0, partial(suspend_at, latest)),
        Executable(1, partial(suspend_at, earliest)),
    ]
    executor = _make_executor(executables, max_concurrency=2)
    execution_state, executor_context = _make_executor_mocks()

    with pytest.raises(TimedSuspendExecution) as exc_info:
        executor.execute(execution_state, executor_context)

    assert exc_info.value.scheduled_timestamp == earliest


def test_never_started_branches_omitted_from_result():
    """Branches that never started are omitted from the batch result (JS parity)."""
    release = threading.Event()

    def fast():
        return "fast"

    def slow():
        release.wait(timeout=5.0)
        return "slow"

    executables = [
        Executable(0, fast),
        Executable(1, slow),
        Executable(2, fast),
        Executable(3, fast),
    ]
    executor = _make_executor(
        executables,
        max_concurrency=2,
        completion_config=CompletionConfig(min_successful=1),
    )
    execution_state, executor_context = _make_executor_mocks()

    try:
        result = executor.execute(execution_state, executor_context)
    finally:
        release.set()

    assert result.completion_reason is CompletionReason.MIN_SUCCESSFUL_REACHED
    assert result.success_count == 1
    assert result.started_count == 1
    assert result.total_count == 2
    indexes = {item.index for item in result.all}
    assert indexes == {0, 1}


def test_tolerance_breach_stops_submission_of_pending_items():
    """Fail-fast: a failure with no completion criteria stops further submissions."""
    started: list[int] = []

    def failing(index: int):
        started.append(index)
        msg = "boom"
        raise ValueError(msg)

    executables = [Executable(i, partial(failing, i)) for i in range(4)]
    executor = _make_executor(executables, max_concurrency=1)
    execution_state, executor_context = _make_executor_mocks()

    result = executor.execute(execution_state, executor_context)

    assert started == [0]
    assert result.completion_reason is CompletionReason.FAILURE_TOLERANCE_EXCEEDED
    assert result.failure_count == 1
    assert result.total_count == 1


def test_orphaned_branch_stops_scheduling():
    """An orphaned branch means an ancestor completed: stop starting new work."""
    started: list[int] = []

    def orphaned(index: int):
        started.append(index)
        msg = "parent done"
        raise OrphanedChildException(msg, operation_id=f"step_{index}")

    executables = [Executable(i, partial(orphaned, i)) for i in range(4)]
    executor = _make_executor(executables, max_concurrency=1)
    execution_state, executor_context = _make_executor_mocks()

    result = executor.execute(execution_state, executor_context)

    assert started == [0]
    assert result.started_count == 1
    assert result.total_count == 1


def test_branch_worker_maps_outcomes_to_events():
    """_branch_worker converts each branch outcome into the matching event."""
    outcomes: dict[int, Callable] = {
        0: lambda: "done",
        1: lambda: (_ for _ in ()).throw(ValueError("boom")),
        2: lambda: (_ for _ in ()).throw(SuspendExecution("cb")),
        3: lambda: (_ for _ in ()).throw(TimedSuspendExecution("retry", 1234.5)),
        4: lambda: (_ for _ in ()).throw(
            OrphanedChildException("parent done", operation_id="step_4")
        ),
    }

    class OutcomeExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            return outcomes[executable.index]()

    executables = [Executable(i, outcomes[i]) for i in range(5)]
    execution_state, executor_context = _make_executor_mocks()
    executor = OutcomeExecutor(
        executables=executables,
        max_concurrency=5,
        completion_config=CompletionConfig(),
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    events: queue.Queue = queue.Queue()
    for executable in executables:
        executor._branch_worker(  # noqa: SLF001
            execution_state, executor_context, events, executable
        )

    collected = {}
    while not events.empty():
        event = events.get_nowait()
        collected[event.index] = event

    assert collected[0].kind is BranchEventKind.COMPLETED
    assert collected[0].result == "done"
    assert collected[1].kind is BranchEventKind.FAILED
    # child_handler wraps user exceptions in ChildContextError before
    # they reach the worker.
    assert isinstance(collected[1].error, ChildContextError)
    assert collected[2].kind is BranchEventKind.SUSPENDED
    assert collected[3].kind is BranchEventKind.SUSPENDED_UNTIL
    assert collected[3].resume_at == 1234.5
    assert collected[4].kind is BranchEventKind.ORPHANED


# region Completion record and replay reconstruction


def test_completion_record_from_summary_payload_started_indexes():
    payload = json.dumps(
        {
            "totalCount": 3,
            "completionReason": "MIN_SUCCESSFUL_REACHED",
            "startedIndexes": [1],
        }
    )
    record = CompletionRecord.from_summary_payload(payload)
    assert record is not None
    assert record.completion_reason is CompletionReason.MIN_SUCCESSFUL_REACHED
    assert record.started_total == 3
    assert record.started_indexes == frozenset({1})


def test_completion_record_from_summary_payload_completed_indexes():
    payload = json.dumps(
        {
            "totalCount": 4,
            "completionReason": "ALL_COMPLETED",
            "completedIndexes": [0, 2],
        }
    )
    record = CompletionRecord.from_summary_payload(payload)
    assert record is not None
    assert record.started_indexes == frozenset({1, 3})


@pytest.mark.parametrize(
    "payload",
    [
        None,
        "",
        "not json",
        '"a json string"',
        json.dumps({"totalCount": 3, "completionReason": "MIN_SUCCESSFUL_REACHED"}),
        json.dumps({"totalCount": 3, "startedIndexes": [1]}),
        json.dumps(
            {
                "totalCount": 3,
                "completionReason": "SOME_FUTURE_REASON",
                "startedIndexes": [1],
            }
        ),
        json.dumps(
            {
                "totalCount": "3",
                "completionReason": "ALL_COMPLETED",
                "startedIndexes": [1],
            }
        ),
    ],
)
def test_completion_record_rejects_payloads_without_record(payload):
    assert CompletionRecord.from_summary_payload(payload) is None


def test_summary_index_fields_records_smaller_side():
    few_started = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, result="a"),
        BatchItem(1, BatchItemStatus.STARTED),
        BatchItem(2, BatchItemStatus.SUCCEEDED, result="b"),
    ]
    assert CompletionRecord.summary_index_fields(few_started) == {"startedIndexes": [1]}

    few_completed = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, result="a"),
        BatchItem(1, BatchItemStatus.STARTED),
        BatchItem(2, BatchItemStatus.STARTED),
    ]
    assert CompletionRecord.summary_index_fields(few_completed) == {
        "completedIndexes": [0]
    }


def _make_replay_mocks(branch_checkpoints: dict):
    """Mocks for replay: op id 'op_{index}', checkpoints per index."""
    execution_state = Mock()
    execution_state.durable_execution_arn = (
        "arn:aws:durable:us-east-1:123456789012:execution/test"
    )

    def get_checkpoint_result(operation_id: str):
        checkpoint = branch_checkpoints.get(operation_id)
        if checkpoint is not None:
            return checkpoint
        absent = Mock()
        absent.is_succeeded.return_value = False
        absent.is_failed.return_value = False
        absent.is_existent.return_value = False
        absent.is_replay_children.return_value = False
        return absent

    execution_state.get_checkpoint_result = get_checkpoint_result
    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda idx: f"op_{idx}"
    executor_context._parent_id = "parent"  # noqa: SLF001
    child_context = Mock()
    child_context.state = execution_state
    executor_context.create_child_context = Mock(return_value=child_context)
    return execution_state, executor_context


def _succeeded_checkpoint(serialized_result: str):
    checkpoint = Mock()
    checkpoint.is_succeeded.return_value = True
    checkpoint.is_failed.return_value = False
    checkpoint.is_existent.return_value = True
    checkpoint.is_replay_children.return_value = False
    checkpoint.result = serialized_result
    return checkpoint


def test_replay_round_trip_matches_live_result():
    """execute() -> summary -> replay() reconstructs the exact live result."""

    def succeed(index: int):
        return f"live_{index}"

    def suspend():
        msg = "awaiting callback"
        raise SuspendExecution(msg)

    executables = [
        Executable(0, partial(succeed, 0)),
        Executable(1, suspend),
        Executable(2, partial(succeed, 2)),
        Executable(3, partial(succeed, 3)),
    ]
    executor = _make_executor(
        executables,
        max_concurrency=2,
        completion_config=CompletionConfig(min_successful=2),
    )
    execution_state, executor_context = _make_executor_mocks()
    live: BatchResult = executor.execute(execution_state, executor_context)

    assert [(i.index, i.status) for i in live.all] == [
        (0, BatchItemStatus.SUCCEEDED),
        (1, BatchItemStatus.STARTED),
        (2, BatchItemStatus.SUCCEEDED),
    ]
    assert live.completion_reason is CompletionReason.MIN_SUCCESSFUL_REACHED

    summary: str = envelope_summary_generator("MapResult", None)(live)
    top_checkpoint = Mock()
    top_checkpoint.result = summary

    # Branch 1's checkpoint claims SUCCEEDED: the recorded STARTED must win
    # (a terminal checkpoint can land after the completion decision).
    replay_state, replay_context = _make_replay_mocks(
        {
            "op_0": _succeeded_checkpoint("null"),
            "op_1": _succeeded_checkpoint('"raced_1"'),
            "op_2": _succeeded_checkpoint('"replayed_2"'),
        }
    )
    replay_executor = _make_executor(
        executables,
        max_concurrency=2,
        completion_config=CompletionConfig(min_successful=2),
    )
    replayed: BatchResult = replay_executor.replay(
        replay_state, replay_context, top_checkpoint
    )

    assert [(i.index, i.status) for i in replayed.all] == [
        (i.index, i.status) for i in live.all
    ]
    assert replayed.completion_reason is live.completion_reason
    assert replayed.all[0].result is None
    assert replayed.all[1].result is None
    assert replayed.all[2].result == "replayed_2"
    assert replayed.success_count == 2
    assert [item.index for item in replayed.succeeded()] == [0, 2]
    assert replayed.get_results() == [None, "replayed_2"]


def test_execute_keeps_branches_that_return_none():
    """Branches returning None appear in succeeded() and get_results()."""
    executables = [
        Executable(index, partial(lambda value: value, value))
        for index, value in enumerate([None, 10, None, 30])
    ]
    executor = _make_executor(executables, max_concurrency=2)
    execution_state, executor_context = _make_executor_mocks()

    result: BatchResult = executor.execute(execution_state, executor_context)

    assert result.success_count == 4
    assert len(result.succeeded()) == 4
    assert result.get_results() == [None, 10, None, 30]


def test_replay_without_record_falls_back_to_checkpoint_derivation():
    """No record: every executable is represented, old-style."""
    executables = [Executable(i, lambda: "x") for i in range(3)]
    executor = _make_executor(executables, max_concurrency=2)
    replay_state, replay_context = _make_replay_mocks(
        {"op_0": _succeeded_checkpoint('"done_0"')}
    )

    replayed: BatchResult = executor.replay(replay_state, replay_context)

    assert [(i.index, i.status) for i in replayed.all] == [
        (0, BatchItemStatus.SUCCEEDED),
        (1, BatchItemStatus.STARTED),
        (2, BatchItemStatus.STARTED),
    ]


def test_replay_summary_without_index_keys_falls_back():
    """Summaries written before the record existed derive from checkpoints."""
    executables = [Executable(i, lambda: "x") for i in range(2)]
    executor = _make_executor(executables, max_concurrency=2)
    top_checkpoint = Mock()
    top_checkpoint.result = json.dumps(
        {
            "totalCount": 2,
            "successCount": 2,
            "failureCount": 0,
            "completionReason": "ALL_COMPLETED",
            "status": "SUCCEEDED",
            "type": "MapResult",
        }
    )
    replay_state, replay_context = _make_replay_mocks(
        {
            "op_0": _succeeded_checkpoint('"done_0"'),
            "op_1": _succeeded_checkpoint('"done_1"'),
        }
    )

    replayed: BatchResult = executor.replay(
        replay_state, replay_context, top_checkpoint
    )

    assert [(i.index, i.status) for i in replayed.all] == [
        (0, BatchItemStatus.SUCCEEDED),
        (1, BatchItemStatus.SUCCEEDED),
    ]


def test_replay_recorded_terminal_with_missing_checkpoint_is_started():
    """Nested branch recorded terminal but checkpoint absent: conservative STARTED."""
    executables = [Executable(0, lambda: "x")]
    executor = _make_executor(executables, max_concurrency=1)
    top_checkpoint = Mock()
    top_checkpoint.result = json.dumps(
        {
            "totalCount": 1,
            "completionReason": "ALL_COMPLETED",
            "startedIndexes": [],
        }
    )
    replay_state, replay_context = _make_replay_mocks({})

    replayed: BatchResult = executor.replay(
        replay_state, replay_context, top_checkpoint
    )

    assert [(i.index, i.status) for i in replayed.all] == [(0, BatchItemStatus.STARTED)]
    assert replayed.completion_reason is CompletionReason.ALL_COMPLETED


def test_replay_flat_reconstructs_terminal_statuses_by_reexecution():
    """FLAT branches have no checkpoints: re-execution discriminates outcomes."""

    def succeed():
        return "flat_ok"

    def fail():
        msg = "flat boom"
        raise ValueError(msg)

    executables = [Executable(0, succeed), Executable(1, fail)]
    executor = _RecordingExecutor(
        executables=executables,
        max_concurrency=2,
        completion_config=CompletionConfig(
            tolerated_failure_count=1,
        ),
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        nesting_type=NestingType.FLAT,
        operation_id_namespace=_StubNamespace(),
    )
    top_checkpoint = Mock()
    top_checkpoint.result = json.dumps(
        {
            "totalCount": 2,
            "completionReason": "ALL_COMPLETED",
            "startedIndexes": [],
        }
    )
    replay_state, replay_context = _make_replay_mocks({})
    replay_state.wrap_user_function = lambda func, *args, **kwargs: func

    replayed: BatchResult = executor.replay(
        replay_state, replay_context, top_checkpoint
    )

    assert [(i.index, i.status) for i in replayed.all] == [
        (0, BatchItemStatus.SUCCEEDED),
        (1, BatchItemStatus.FAILED),
    ]
    assert replayed.all[0].result == "flat_ok"
    assert replayed.all[1].error is not None
    assert replayed.all[1].error.type == "ValueError"
    assert replayed.completion_reason is CompletionReason.ALL_COMPLETED


# endregion Completion record and replay reconstruction


def test_create_result_uses_captured_completion_reason():
    """The reason captured at the completion decision wins over recount."""
    executables = [Executable(0, lambda: "x"), Executable(1, lambda: "y")]
    executor = _make_executor(executables, max_concurrency=2)
    completed = Branch(executables[0])
    completed.start()
    completed.complete("done")
    failed = Branch(executables[1])
    failed.start()
    failed.fail(ValueError("boom"))
    executor.branches = [completed, failed]

    result: BatchResult = executor._create_result(  # noqa: SLF001
        CompletionReason.MIN_SUCCESSFUL_REACHED
    )

    assert result.completion_reason is CompletionReason.MIN_SUCCESSFUL_REACHED


def test_branch_base_exception_propagates_to_caller():
    """A BaseException in a branch propagates from execute(): no hang, no conversion."""

    def exits():
        raise SystemExit(3)

    executables = [Executable(0, exits)]
    executor = _make_executor(executables, max_concurrency=1)
    execution_state, executor_context = _make_executor_mocks()

    with pytest.raises(SystemExit):
        executor.execute(execution_state, executor_context)


def test_background_thread_error_propagates_to_caller():
    """A fatal checkpoint-subsystem failure in a branch reaches the calling thread.

    BackgroundThreadError must not be recorded as an ordinary branch failure:
    tolerance logic must not absorb it and the parent must not attempt
    further checkpoints.
    """

    def checkpoint_dead():
        msg = "background checkpoint thread failed"
        raise BackgroundThreadError(msg, RuntimeError("worker died"))

    executables = [Executable(0, checkpoint_dead), Executable(1, lambda: "ok")]
    executor = _make_executor(
        executables,
        max_concurrency=2,
        completion_config=CompletionConfig(tolerated_failure_count=5),
    )
    execution_state, executor_context = _make_executor_mocks()

    with pytest.raises(BackgroundThreadError):
        executor.execute(execution_state, executor_context)


@pytest.mark.parametrize("nesting_type", [NestingType.NESTED, NestingType.FLAT])
def test_nondeterminism_in_branch_escapes_batch(nesting_type):
    """Branch completion policies cannot downgrade nondeterminism to failure."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            raise NonDeterministicExecutionError("branch history drift")

    executor = TestExecutor(
        executables=[Executable(0, lambda: "x")],
        max_concurrency=1,
        completion_config=CompletionConfig(tolerated_failure_count=1),
        sub_type_top="TOP",
        sub_type_iteration=OperationSubType.PARALLEL_BRANCH,
        name_prefix="test_",
        serdes=None,
        nesting_type=nesting_type,
        operation_id_namespace=_StubNamespace(),
    )
    execution_state, executor_context = _serdes_branch_test_context()

    with pytest.raises(NonDeterministicExecutionError, match="branch history drift"):
        executor.execute(execution_state, executor_context)


def test_late_nondeterminism_blocks_early_completion_checkpoint():
    """A fatal branch race is retained until the parent terminal checkpoint."""
    barrier = threading.Barrier(2, timeout=5.0)
    release_fatal = threading.Event()
    fatal_recorded = threading.Event()

    def fast_branch() -> str:
        barrier.wait()
        return "fast"

    def late_fatal_branch() -> str:
        barrier.wait()
        assert release_fatal.wait(timeout=5.0)
        raise NonDeterministicExecutionError("late branch history drift")

    class LateFatalExecutor(_RecordingExecutor):
        def _create_result(
            self, completion_reason: CompletionReason | None = None
        ) -> BatchResult:
            # execute() has already made its early-completion decision and
            # drained the event queue. Let the straggler report afterward.
            release_fatal.set()
            assert fatal_recorded.wait(timeout=5.0)
            return super()._create_result(completion_reason)

    parent_id = "parallel-op"
    state = ExecutionState(
        durable_execution_arn="arn:test:execution/exec1",
        initial_checkpoint_token="token",  # noqa: S106
        operations={},
        service_client=Mock(spec=DurableServiceClient),
        plugin_executor=PluginExecutor(plugins=None),
    )
    executor_context = DurableContext(
        state=state,
        execution_context=ExecutionContext(
            durable_execution_arn=state.durable_execution_arn
        ),
        parent_id=parent_id,
    )
    executor = LateFatalExecutor(
        executables=[
            Executable(0, fast_branch),
            Executable(1, late_fatal_branch),
        ],
        max_concurrency=2,
        completion_config=CompletionConfig(min_successful=1),
        sub_type_top=OperationSubType.PARALLEL,
        sub_type_iteration=OperationSubType.PARALLEL_BRANCH,
        name_prefix="parallel-branch-",
        serdes=None,
        nesting_type=NestingType.FLAT,
        operation_id_namespace=_StubNamespace(),
    )
    original_record = state.record_branch_fatal_error

    def record_fatal(parent_operation_id: str, error: BaseException) -> bool:
        accepted = original_record(parent_operation_id, error)
        fatal_recorded.set()
        return accepted

    try:
        with (
            patch.object(
                state,
                "record_branch_fatal_error",
                side_effect=record_fatal,
            ),
            pytest.raises(
                NonDeterministicExecutionError,
                match="late branch history drift",
            ),
        ):
            child_handler(
                lambda: executor.execute(state, executor_context),
                state,
                OperationIdentifier(
                    operation_id=parent_id,
                    sub_type=OperationSubType.PARALLEL,
                    name="parallel",
                    operation_type=OperationType.CONTEXT,
                ),
                ChildConfig(sub_type=OperationSubType.PARALLEL),
            )
    finally:
        state.close()

    state._service_client.checkpoint.assert_not_called()  # noqa: SLF001


def test_unlimited_concurrency_starts_all_items():
    """max_concurrency=None keeps the previous start-everything behavior."""
    barrier = threading.Barrier(3, timeout=5.0)

    def synchronized():
        barrier.wait()
        return "ok"

    executables = [Executable(i, synchronized) for i in range(3)]
    executor = _make_executor(executables, max_concurrency=None)
    execution_state, executor_context = _make_executor_mocks()

    result = executor.execute(execution_state, executor_context)

    assert result.success_count == 3


# endregion In-flight window semantics


# region summary envelope


def _live_result_for_envelope() -> BatchResult:
    return BatchResult(
        [
            BatchItem(0, BatchItemStatus.SUCCEEDED, "r0"),
            BatchItem(1, BatchItemStatus.STARTED),
        ],
        CompletionReason.MIN_SUCCESSFUL_REACHED,
    )


def test_envelope_default_fields_and_order():
    """Without a custom generator the envelope has record + view fields, no summary."""
    payload = envelope_summary_generator("MapResult", None)(_live_result_for_envelope())
    data = json.loads(payload)
    assert data == {
        "type": "MapResult",
        "totalCount": 2,
        "completionReason": "MIN_SUCCESSFUL_REACHED",
        "startedIndexes": [1],
        "startedCount": 1,
        "successCount": 1,
        "failureCount": 0,
        "status": "SUCCEEDED",
    }
    assert list(data.keys())[:3] == ["type", "totalCount", "completionReason"]


def test_envelope_preserves_custom_summary_verbatim():
    """The customer generator output is stored verbatim under 'summary'."""
    custom = "plain text, not JSON: 100% <done>"
    payload = envelope_summary_generator("ParallelResult", lambda _r: custom)(
        _live_result_for_envelope()
    )
    data = json.loads(payload)
    assert data["summary"] == custom
    assert data["type"] == "ParallelResult"
    record = CompletionRecord.from_summary_payload(payload)
    assert record is not None
    assert record.started_total == 2
    assert record.started_indexes == frozenset({1})


def test_envelope_coerces_non_string_summary():
    """A generator returning a non-str is coerced so the payload stays a flat envelope."""
    payload = envelope_summary_generator("MapResult", lambda _r: {"not": "a str"})(
        _live_result_for_envelope()
    )
    data = json.loads(payload)
    assert isinstance(data["summary"], str)


def test_envelope_propagates_raising_generator():
    """An exception from the customer generator propagates to the caller."""

    def boom(_result):
        msg = "customer bug"
        raise ValueError(msg)

    with pytest.raises(ValueError, match="customer bug"):
        envelope_summary_generator("MapResult", boom)(_live_result_for_envelope())


def test_envelope_never_truncates_summary():
    """The customer summary is checkpointed as provided regardless of size."""
    big = "x" * 500_000
    payload = envelope_summary_generator("MapResult", lambda _r: big)(
        _live_result_for_envelope()
    )
    data = json.loads(payload)
    assert data["summary"] == big


def test_replay_reads_record_from_envelope_with_custom_summary():
    """Replay obeys the record even when a custom summary is present."""
    executables = [Executable(0, lambda: "x"), Executable(1, lambda: "x")]
    live = _live_result_for_envelope()
    payload = envelope_summary_generator("MapResult", lambda _r: "digest")(live)
    top_checkpoint = Mock()
    top_checkpoint.result = payload

    replay_state, replay_context = _make_replay_mocks(
        {"op_0": _succeeded_checkpoint('"replayed_0"')}
    )
    replayed = _make_executor(
        executables,
        max_concurrency=2,
        completion_config=CompletionConfig(min_successful=1),
    ).replay(replay_state, replay_context, top_checkpoint)

    assert [(i.index, i.status) for i in replayed.all] == [
        (0, BatchItemStatus.SUCCEEDED),
        (1, BatchItemStatus.STARTED),
    ]
    assert replayed.completion_reason is CompletionReason.MIN_SUCCESSFUL_REACHED


def test_record_parses_pre_envelope_flat_format():
    """Payloads written before the envelope (record keys at top level) still parse."""
    flat = json.dumps(
        {
            "totalCount": 3,
            "successCount": 2,
            "failureCount": 0,
            "completionReason": "MIN_SUCCESSFUL_REACHED",
            "status": "SUCCEEDED",
            "type": "MapResult",
            "startedIndexes": [2],
        }
    )
    record = CompletionRecord.from_summary_payload(flat)
    assert record is not None
    assert record.started_total == 3
    assert record.started_indexes == frozenset({2})


@pytest.mark.parametrize(
    "payload",
    [
        '{"totalCount": 3, "completionReason": "ALL_COMPLETED", "startedIndexes": [[]]}',
        '{"totalCount": 3, "completionReason": "ALL_COMPLETED", "startedIndexes": ["1"]}',
        '{"totalCount": 3, "completionReason": "ALL_COMPLETED", "startedIndexes": [true]}',
        '{"totalCount": 3, "completionReason": "ALL_COMPLETED", "startedIndexes": [3]}',
        '{"totalCount": 3, "completionReason": "ALL_COMPLETED", "startedIndexes": [-1]}',
        '{"totalCount": 3, "completionReason": "ALL_COMPLETED", "completedIndexes": [null]}',
        '{"totalCount": true, "completionReason": "ALL_COMPLETED", "startedIndexes": []}',
        '{"totalCount": -1, "completionReason": "ALL_COMPLETED", "startedIndexes": []}',
    ],
)
def test_record_rejects_malformed_index_fields(payload):
    """Malformed or out-of-range index fields return None instead of raising."""
    assert CompletionRecord.from_summary_payload(payload) is None


# endregion summary envelope


def test_flat_replay_preserves_failed_item_error_type():
    """A failed FLAT branch carries the same error type live and on replay.

    Live construction records the raw escaping type (for example ValueError)
    from the ChildContextError wrapper. FLAT replay re-executes the virtual
    branch and must record the identical discriminator, not the wrapper
    class name.
    """

    def fails():
        msg = "boom"
        raise ValueError(msg)

    def succeed():
        return "big" * 1

    executables = [Executable(0, succeed), Executable(1, fails)]

    def make_flat_executor():
        return _RecordingExecutor(
            executables=executables,
            max_concurrency=2,
            completion_config=CompletionConfig(tolerated_failure_count=1),
            sub_type_top="TOP",
            sub_type_iteration="ITER",
            name_prefix="test_",
            serdes=None,
            nesting_type=NestingType.FLAT,
            operation_id_namespace=_StubNamespace(),
        )

    execution_state, executor_context = _make_executor_mocks()
    live: BatchResult = make_flat_executor().execute(execution_state, executor_context)
    live_failed = next(i for i in live.all if i.status is BatchItemStatus.FAILED)
    assert live_failed.error is not None

    payload = envelope_summary_generator("MapResult", None)(live)
    top_checkpoint = Mock()
    top_checkpoint.result = payload

    replay_state, replay_context = _make_replay_mocks({})
    replay_state.wrap_user_function = lambda func, *args, **kwargs: func
    replayed: BatchResult = make_flat_executor().replay(
        replay_state, replay_context, top_checkpoint
    )
    replayed_failed = next(
        i for i in replayed.all if i.status is BatchItemStatus.FAILED
    )
    assert replayed_failed.error is not None
    assert replayed_failed.error.type == live_failed.error.type
    assert replayed_failed.error.type == "ValueError"
    assert replayed_failed.error.message == live_failed.error.message


def test_all_completed_runs_every_branch_through_failures():
    """all_completed() tolerates failures: every branch runs, reason ALL_COMPLETED."""

    def fails():
        msg = "boom"
        raise ValueError(msg)

    executables = [Executable(0, fails), Executable(1, lambda: "ok")]
    executor = _make_executor(
        executables,
        max_concurrency=1,
        completion_config=CompletionConfig.all_completed(),
    )
    execution_state, executor_context = _make_executor_mocks()

    result: BatchResult = executor.execute(execution_state, executor_context)

    assert [(i.index, i.status) for i in result.all] == [
        (0, BatchItemStatus.FAILED),
        (1, BatchItemStatus.SUCCEEDED),
    ]
    assert result.completion_reason is CompletionReason.ALL_COMPLETED


def test_map_min_successful_greater_than_total_raises():
    """min_successful exceeding the total is rejected before the child context.

    The check lives on CompletionConfig and is called by context.map() /
    context.parallel() before child_handler, so it surfaces as a bare
    ValidationError with no STARTED/FAILED operation in history (matching
    wait and wait_for_condition validation, and Java's constructor throw).
    """
    with pytest.raises(ValidationError, match="min_successful cannot be greater"):
        CompletionConfig(min_successful=3)._validate_for_total(2)


def test_parallel_min_successful_greater_than_total_raises():
    """min_successful exceeding the branch count is rejected pre-context."""
    with pytest.raises(ValidationError, match="min_successful cannot be greater"):
        CompletionConfig(min_successful=2)._validate_for_total(1)


def test_validate_for_total_accepts_min_successful_equal_to_total():
    """min_successful equal to the total is valid."""
    CompletionConfig(min_successful=2)._validate_for_total(2)


def test_validate_for_total_accepts_none_min_successful():
    """A config without min_successful passes any total."""
    CompletionConfig()._validate_for_total(0)


def test_map_item_namer_empty_string_is_preserved():
    """An item_namer returning "" is honored, not replaced by the default."""
    executor: MapExecutor[str, str] = MapExecutor.from_items(
        items=["a"],
        func=lambda ctx, item, idx, items: item,
        config=MapConfig(item_namer=lambda item, index: ""),
        operation_id_namespace=OperationIdNamespace("test-prefix"),
    )
    assert executor.get_iteration_name(0) == ""


def test_parallel_branch_empty_name_is_preserved():
    """A ParallelBranch with name="" is honored, not replaced by the default."""
    executor: ParallelExecutor[int] = ParallelExecutor.from_callables(
        [ParallelBranch(func=lambda ctx: 1, name="")],
        ParallelConfig(),
        operation_id_namespace=OperationIdNamespace("test-prefix"),
    )
    assert executor.get_iteration_name(0) == ""


def test_item_namer_called_eagerly_for_unscheduled_items():
    """item_namer runs for every input at map start, including items that
    never get scheduled because of early completion."""
    named: list[int] = []

    def namer(item: int, index: int) -> str:
        named.append(index)
        return f"n-{index}"

    executor: MapExecutor[int, int] = MapExecutor.from_items(
        items=[10, 20, 30],
        func=lambda ctx, item, idx, items: item,
        config=MapConfig(
            max_concurrency=1,
            completion_config=CompletionConfig(min_successful=1),
            item_namer=namer,
        ),
        operation_id_namespace=OperationIdNamespace("test-prefix"),
    )

    assert named == [0, 1, 2]
    assert len(executor.executables) == 3


def test_operation_id_namespace_derivation_is_stable():
    """The id scheme is pinned: prefix-step hashed with blake2b, 64 hex chars.

    Checkpointed executions depend on this derivation staying byte-identical
    across releases.
    """
    expected: str = hashlib.blake2b(b"some-operation-id-7").hexdigest()[:64]
    assert OperationIdNamespace("some-operation-id").create_id_for_step(7) == expected

    expected_no_prefix: str = hashlib.blake2b(b"7").hexdigest()[:64]
    assert OperationIdNamespace(None).create_id_for_step(7) == expected_no_prefix


# region Custom completion predicate (should_complete) integration tests


def _fresh_execution_state():
    """Mock execution_state for fresh runs (no prior checkpoints)."""
    execution_state = Mock()
    execution_state.create_checkpoint = Mock()
    _absent = Mock()
    _absent.is_succeeded.return_value = False
    _absent.is_failed.return_value = False
    execution_state.get_checkpoint_result = Mock(return_value=_absent)
    return execution_state


def test_executor_should_complete_early_exit_on_success_count():
    """Executor completes early when should_complete predicate returns True."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            return f"result_{executable.index}"

    def predicate(s: CompletionStatus) -> CompletionDecision:
        return complete_batch() if s.success_count >= 2 else continue_batch()

    completion_config: CompletionConfig = CompletionConfig(should_complete=predicate)

    executables: list[Executable] = [
        Executable(0, lambda: None),
        Executable(1, lambda: None),
        Executable(2, lambda: None),
        Executable(3, lambda: None),
        Executable(4, lambda: None),
    ]

    executor: TestExecutor = TestExecutor(
        executables=executables,
        max_concurrency=1,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = _fresh_execution_state()

    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    result: BatchResult = executor.execute(execution_state, executor_context)

    assert result.completion_reason is CompletionReason.CUSTOM_COMPLETION_SUCCEEDED
    # With max_concurrency=1 and sequential execution, exactly 2 should succeed
    assert result.success_count == 2
    # Remaining items were never started (or still STARTED if raced)
    assert result.started_count + result.success_count + result.failure_count <= 5


def test_executor_should_complete_all_finish_when_predicate_never_fires():
    """Batch completes normally when predicate never returns True."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            return f"result_{executable.index}"

    # Predicate requires 100 successes - never reachable with 3 items
    def predicate(s: CompletionStatus) -> CompletionDecision:
        return complete_batch() if s.success_count >= 100 else continue_batch()

    completion_config: CompletionConfig = CompletionConfig(should_complete=predicate)

    executables: list[Executable] = [
        Executable(0, lambda: None),
        Executable(1, lambda: None),
        Executable(2, lambda: None),
    ]

    executor: TestExecutor = TestExecutor(
        executables=executables,
        max_concurrency=3,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = _fresh_execution_state()

    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    result: BatchResult = executor.execute(execution_state, executor_context)

    assert result.completion_reason is CompletionReason.ALL_COMPLETED
    assert result.success_count == 3
    assert result.total_count == 3


def test_executor_should_complete_with_mixed_success_and_failure():
    """Predicate can inspect both success and failure counts."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            if executable.index % 2 == 0:
                return f"result_{executable.index}"
            msg: str = f"error_{executable.index}"
            raise ValueError(msg)

    # Complete when we have at least 1 success AND 1 failure
    def predicate(s: CompletionStatus) -> CompletionDecision:
        return (
            complete_batch()
            if s.success_count >= 1 and s.failure_count >= 1
            else continue_batch()
        )

    completion_config: CompletionConfig = CompletionConfig(should_complete=predicate)

    executables: list[Executable] = [
        Executable(0, lambda: None),
        Executable(1, lambda: None),
        Executable(2, lambda: None),
        Executable(3, lambda: None),
    ]

    executor: TestExecutor = TestExecutor(
        executables=executables,
        max_concurrency=1,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = _fresh_execution_state()

    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    result: BatchResult = executor.execute(execution_state, executor_context)

    assert result.completion_reason is CompletionReason.CUSTOM_COMPLETION_SUCCEEDED
    assert result.success_count >= 1
    assert result.failure_count >= 1


def test_batch_result_from_dict_custom_completion_reason():
    """BatchResult deserializes CUSTOM_COMPLETION reason correctly."""
    data: dict = {
        "all": [
            {"index": 0, "status": "SUCCEEDED", "result": "ok", "error": None},
            {"index": 1, "status": "SUCCEEDED", "result": "ok", "error": None},
            {"index": 2, "status": "STARTED", "result": None, "error": None},
        ],
        "completionReason": "CUSTOM_COMPLETION_SUCCEEDED",
    }
    result: BatchResult = BatchResult.from_dict(data)
    assert result.completion_reason is CompletionReason.CUSTOM_COMPLETION_SUCCEEDED
    assert result.success_count == 2
    assert result.started_count == 1


def test_completion_record_custom_completion_round_trip():
    """CompletionRecord correctly parses CUSTOM_COMPLETION from a summary payload."""
    payload: str = json.dumps(
        {
            "type": "MAP",
            "totalCount": 5,
            "completionReason": "CUSTOM_COMPLETION_SUCCEEDED",
            "startedIndexes": [3, 4],
            "startedCount": 2,
            "successCount": 2,
            "failureCount": 1,
            "status": "SUCCEEDED",
        }
    )
    record: CompletionRecord | None = CompletionRecord.from_summary_payload(payload)
    assert record is not None
    assert record.completion_reason is CompletionReason.CUSTOM_COMPLETION_SUCCEEDED
    assert record.started_total == 5
    assert record.started_indexes == frozenset({3, 4})


def test_executor_should_complete_no_hang_guard():
    """Predicate fires before any branch runs on a fresh invocation (no checkpoints).

    An always-true predicate stops the batch immediately with an empty
    result. On fresh runs restored_terminal_target is 0 so the gate is
    open from the start.
    """

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            return f"result_{executable.index}"

    # Predicate always fires
    def predicate(s: CompletionStatus) -> CompletionDecision:
        return complete_batch()

    completion_config: CompletionConfig = CompletionConfig(should_complete=predicate)

    executables: list[Executable] = [
        Executable(0, lambda: None),
        Executable(1, lambda: None),
        Executable(2, lambda: None),
    ]

    executor: TestExecutor = TestExecutor(
        executables=executables,
        max_concurrency=1,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = _fresh_execution_state()

    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    executor_context.create_child_context = lambda *args, **kwargs: Mock()

    result: BatchResult = executor.execute(execution_state, executor_context)

    # Predicate fired immediately — no items were started or completed
    assert result.completion_reason is CompletionReason.CUSTOM_COMPLETION_SUCCEEDED
    assert result.success_count == 0
    assert result.failure_count == 0


def test_should_complete_allowed_with_flat_nesting():
    """should_complete may be combined with NestingType.FLAT."""

    def predicate(s: CompletionStatus) -> CompletionDecision:
        return complete_batch() if s.success_count >= 2 else continue_batch()

    parallel_config: ParallelConfig = ParallelConfig(
        completion_config=CompletionConfig(should_complete=predicate),
        nesting_type=NestingType.FLAT,
    )
    assert parallel_config.nesting_type is NestingType.FLAT

    map_config: MapConfig = MapConfig(
        completion_config=CompletionConfig(should_complete=predicate),
        nesting_type=NestingType.FLAT,
    )
    assert map_config.nesting_type is NestingType.FLAT


def test_executor_should_complete_index_based_quorum():
    """Predicate can inspect per-item status for quorum rules.

    Quorum rule: complete when branch 0 succeeds OR (branches 1 AND 2 both succeed).
    Branch 0 fails, branches 1 and 2 succeed, triggering the quorum.
    """

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            if executable.index == 0:
                msg: str = "branch 0 fails"
                raise ValueError(msg)
            return f"result_{executable.index}"

    def quorum_predicate(s: CompletionStatus) -> CompletionDecision:
        # Branch 0 succeeds OR (branches 1 AND 2 both succeed)
        if len(s.items) == 0:
            return continue_batch()
        branch_0_ok: bool = (
            len(s.items) > 0 and s.items[0].status is BatchItemStatus.SUCCEEDED
        )
        branch_1_ok: bool = (
            len(s.items) > 1 and s.items[1].status is BatchItemStatus.SUCCEEDED
        )
        branch_2_ok: bool = (
            len(s.items) > 2 and s.items[2].status is BatchItemStatus.SUCCEEDED
        )
        return (
            complete_batch()
            if branch_0_ok or (branch_1_ok and branch_2_ok)
            else continue_batch()
        )

    completion_config: CompletionConfig = CompletionConfig(
        should_complete=quorum_predicate
    )

    executables: list[Executable] = [
        Executable(0, lambda: None),
        Executable(1, lambda: None),
        Executable(2, lambda: None),
        Executable(3, lambda: None),
    ]

    executor: TestExecutor = TestExecutor(
        executables=executables,
        max_concurrency=1,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = _fresh_execution_state()

    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    result: BatchResult = executor.execute(execution_state, executor_context)

    # Branch 0 failed, branches 1+2 succeeded -> quorum met
    assert result.completion_reason is CompletionReason.CUSTOM_COMPLETION_SUCCEEDED
    assert result.failure_count == 1
    assert result.success_count == 2


def test_executor_should_complete_predicate_raises_propagates():
    """A predicate that raises propagates the exception to the caller.

    Documents the current behavior: the predicate must not raise. If it
    does, the exception escapes the coordinator loop unmodified.
    """

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            return f"result_{executable.index}"

    def bad_predicate(s: CompletionStatus) -> CompletionDecision:
        msg: str = "predicate bug"
        raise RuntimeError(msg)

    completion_config: CompletionConfig = CompletionConfig(
        should_complete=bad_predicate
    )

    executables: list[Executable] = [
        Executable(0, lambda: None),
        Executable(1, lambda: None),
    ]

    executor: TestExecutor = TestExecutor(
        executables=executables,
        max_concurrency=1,
        completion_config=completion_config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = _fresh_execution_state()

    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    with pytest.raises(RuntimeError, match="predicate bug"):
        executor.execute(execution_state, executor_context)


def test_validate_for_total_raises_without_should_complete():
    """_validate_for_total raises when min_successful > total without predicate."""
    config: CompletionConfig = CompletionConfig(min_successful=10)
    with pytest.raises(ValidationError):
        config._validate_for_total(5)


def test_replay_round_trip_custom_completion_without_reinvoking_predicate():
    """Replay reconstructs a CUSTOM_COMPLETION batch from the checkpointed record.

    The predicate must NOT be re-invoked during replay. This test proves
    that by using a predicate that would give a different answer if called
    during replay (it counts invocations), yet the replayed result matches
    the live result exactly.
    """
    call_count: list[int] = [0]

    def counting_predicate(s: CompletionStatus) -> CompletionDecision:
        call_count[0] += 1
        return complete_batch() if s.success_count >= 2 else continue_batch()

    executables: list[Executable] = [
        Executable(0, partial(lambda i: f"live_{i}", 0)),
        Executable(1, partial(lambda i: f"live_{i}", 1)),
        Executable(2, partial(lambda i: f"live_{i}", 2)),
        Executable(3, partial(lambda i: f"live_{i}", 3)),
    ]
    executor = _make_executor(
        executables,
        max_concurrency=1,
        completion_config=CompletionConfig(should_complete=counting_predicate),
    )
    execution_state, executor_context = _make_executor_mocks()
    live: BatchResult = executor.execute(execution_state, executor_context)

    # Live run should have completed early at 2 successes
    assert live.completion_reason is CompletionReason.CUSTOM_COMPLETION_SUCCEEDED
    assert live.success_count == 2
    live_calls: int = call_count[0]
    assert live_calls > 0

    # Build the summary envelope (as would be checkpointed)
    summary: str = envelope_summary_generator("MapResult", None)(live)
    top_checkpoint = Mock()
    top_checkpoint.result = summary

    # Replay: set up branch checkpoints for the terminal items
    replay_state, replay_context = _make_replay_mocks(
        {
            "op_0": _succeeded_checkpoint('"replayed_0"'),
            "op_1": _succeeded_checkpoint('"replayed_1"'),
        }
    )
    replay_executor = _make_executor(
        executables,
        max_concurrency=1,
        completion_config=CompletionConfig(should_complete=counting_predicate),
    )

    # Reset call count to detect any predicate calls during replay
    call_count[0] = 0
    replayed: BatchResult = replay_executor.replay(
        replay_state, replay_context, top_checkpoint
    )

    # Predicate was NOT called during replay
    assert call_count[0] == 0

    # Replayed result matches live result structure
    assert replayed.completion_reason is CompletionReason.CUSTOM_COMPLETION_SUCCEEDED
    assert replayed.success_count == live.success_count
    assert [(i.index, i.status) for i in replayed.all] == [
        (i.index, i.status) for i in live.all
    ]


def test_suspend_resume_mid_batch_with_should_complete():
    """Predicate fires on a later invocation after a branch suspends and resumes.

    Branch 0 suspends (timed), branch 1 succeeds, and after the timed
    resume branch 0 succeeds - predicate fires at 2 successes.
    """
    call_counts: dict[int, int] = {0: 0}

    def timed_then_ok():
        call_counts[0] += 1
        if call_counts[0] == 1:
            msg: str = "retry shortly"
            raise TimedSuspendExecution(msg, time.time() + 0.1)
        return "branch_0_done"

    def predicate(s: CompletionStatus) -> CompletionDecision:
        return complete_batch() if s.success_count >= 2 else continue_batch()

    executables: list[Executable] = [
        Executable(0, timed_then_ok),
        Executable(1, lambda: "branch_1_done"),
        Executable(2, lambda: "branch_2_done"),
        Executable(3, lambda: "branch_3_done"),
    ]
    executor = _make_executor(
        executables,
        max_concurrency=2,
        completion_config=CompletionConfig(should_complete=predicate),
    )
    execution_state, executor_context = _make_executor_mocks()

    result: BatchResult = executor.execute(execution_state, executor_context)

    # Branch 0 suspended then resumed; the predicate fired at 2 successes
    assert result.completion_reason is CompletionReason.CUSTOM_COMPLETION_SUCCEEDED
    assert result.success_count >= 2


def test_executor_should_complete_items_reflect_started_status():
    """Predicate sees STARTED (not None) for submitted branches and SUCCEEDED
    for completed branches after a terminal event triggers a snapshot rebuild.
    """
    observed_items: list[tuple] = []

    def inspecting_predicate(s: CompletionStatus) -> CompletionDecision:
        # Only capture after at least one branch has completed
        if not observed_items and s.success_count >= 1 and s.items:
            for item in s.items:
                observed_items.append((item.index, item.status))
        return complete_batch() if s.success_count >= 2 else continue_batch()

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            return f"result_{executable.index}"

    executables: list[Executable] = [
        Executable(0, lambda: None),
        Executable(1, lambda: None),
        Executable(2, lambda: None),
        Executable(3, lambda: None),
    ]

    executor: TestExecutor = TestExecutor(
        executables=executables,
        max_concurrency=2,
        completion_config=CompletionConfig(should_complete=inspecting_predicate),
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = _fresh_execution_state()

    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    result: BatchResult = executor.execute(execution_state, executor_context)

    assert result.completion_reason is CompletionReason.CUSTOM_COMPLETION_SUCCEEDED

    # After a terminal event the snapshot was rebuilt from live branch state.
    # Verify predicate observed correct statuses:
    assert len(observed_items) == 4
    statuses: set = {status for _, status in observed_items}

    # At least one SUCCEEDED branch must be visible
    assert BatchItemStatus.SUCCEEDED in statuses
    # Branches not yet submitted should be None (PENDING internally)
    assert None in statuses


def test_batch_result_status_honors_custom_completion_failed():
    """complete_batch(FAILED) marks batch status FAILED even with no item failures."""
    items: list[BatchItem] = [
        BatchItem(0, BatchItemStatus.SUCCEEDED, result="ok"),
        BatchItem(1, BatchItemStatus.SUCCEEDED, result="ok"),
    ]
    result: BatchResult = BatchResult(items, CompletionReason.CUSTOM_COMPLETION_FAILED)
    assert result.status is BatchItemStatus.FAILED
    # has_failure is item-level: no individual item failed here.
    assert not result.has_failure
    assert result.get_errors() == []
    with pytest.raises(BatchCompletionError) as exc_info:
        result.throw_if_error()
    assert exc_info.value.completion_reason is CompletionReason.CUSTOM_COMPLETION_FAILED


def test_batch_completion_error_reconstructs_across_boundary():
    """BatchCompletionError round-trips through error-field reconstruction.

    Serializing then rebuilding (the path used when the error crosses a
    child/map/parallel boundary) yields a BatchCompletionError again, not the
    base DurableOperationError, so callers can catch it consistently.
    """
    original: BatchCompletionError = BatchCompletionError(
        CompletionReason.CUSTOM_COMPLETION_FAILED
    )
    wire: ErrorObject = ErrorObject.from_exception(original)
    reconstructed: DurableOperationError = wire.to_durable_operation_error()

    assert isinstance(reconstructed, BatchCompletionError)
    assert reconstructed.completion_reason is CompletionReason.CUSTOM_COMPLETION_FAILED
    assert reconstructed.message == original.message


def test_batch_result_status_honors_custom_completion_succeeded():
    """complete_batch(SUCCEEDED) marks batch status SUCCEEDED even with item failures."""
    items: list[BatchItem] = [
        BatchItem(
            0,
            BatchItemStatus.FAILED,
            error=ErrorObject("msg", "Error", None, None),
        ),
        BatchItem(1, BatchItemStatus.SUCCEEDED, result="ok"),
    ]
    result: BatchResult = BatchResult(
        items, CompletionReason.CUSTOM_COMPLETION_SUCCEEDED
    )
    assert result.status is BatchItemStatus.SUCCEEDED
    assert result.has_failure  # individual item did fail


def test_executor_should_complete_with_failed_outcome():
    """complete_batch(FAILED) produces CUSTOM_COMPLETION_FAILED and fails the batch."""

    class TestExecutor(ConcurrentExecutor):
        def execute_item(self, child_context, executable):
            return f"result_{executable.index}"

    def predicate(s: CompletionStatus) -> CompletionDecision:
        # After 2 successes, declare failure (quorum can't be met)
        if s.success_count >= 2:
            return complete_batch(CompletionOutcome.FAILED)
        return continue_batch()

    executables: list[Executable] = [
        Executable(0, lambda: None),
        Executable(1, lambda: None),
        Executable(2, lambda: None),
    ]

    executor: TestExecutor = TestExecutor(
        executables=executables,
        max_concurrency=1,
        completion_config=CompletionConfig(should_complete=predicate),
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state = _fresh_execution_state()

    executor_context = Mock()
    executor_context._create_step_id_for_logical_step = lambda *args: "1"
    child_context = Mock()
    child_context.state.wrap_user_function = lambda func, *args, **kwargs: func
    executor_context.create_child_context = lambda *args, **kwargs: child_context

    result: BatchResult = executor.execute(execution_state, executor_context)

    assert result.completion_reason is CompletionReason.CUSTOM_COMPLETION_FAILED
    assert result.status is BatchItemStatus.FAILED
    # No item failed; has_failure is item-level, but the batch outcome is FAILED.
    assert not result.has_failure
    with pytest.raises(BatchCompletionError):
        result.throw_if_error()


# endregion Custom completion predicate (should_complete) integration tests


def test_instrumented_executor_isolates_bindings_on_a_reused_worker() -> None:
    """Exercise actual admission/worker execution independently of durable I/O."""
    binding = contextvars.ContextVar("executor-unit-binding", default="empty")
    seen: list[tuple[str, int]] = []

    class RecordingExecutor(ConcurrentExecutor[Callable[[], str], str]):
        def _execute_item_in_child_context(
            self,
            executor_context: DurableContext,
            executable: Executable[Callable[[], str]],
        ) -> str:
            seen.append((binding.get(), threading.get_ident()))
            binding.set(f"branch-{executable.index}")
            return executable.func()

    executor = RecordingExecutor(
        executables=[Executable(index, lambda: "ok") for index in range(2)],
        max_concurrency=1,
        completion_config=CompletionConfig(min_successful=2),
        sub_type_top=OperationSubType.PARALLEL,
        sub_type_iteration=OperationSubType.PARALLEL_BRANCH,
        name_prefix="branch-",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )
    state = Mock(spec=ExecutionState)
    state._plugin_executor = PluginExecutor(
        [plugin_factory(DurableInstrumentationPlugin())]
    )
    token = binding.set("coordinator")
    try:
        with plugin_invocation(state._plugin_executor):
            result = executor.execute(state, Mock(spec=DurableContext))
        assert result.get_results() == ["ok", "ok"]
        assert binding.get() == "coordinator"
        assert [value for value, _thread in seen] == ["coordinator", "coordinator"]
        assert seen[0][1] == seen[1][1] != threading.get_ident()
    finally:
        for call in state.register_branch_pool.call_args_list:
            call.args[0].shutdown(wait=True)
        binding.reset(token)
    assert binding.get() == "empty"


def test_resumed_batch_settles_recorded_terminal_items_before_completing() -> None:
    """Recorded terminal items settle before the batch decides completion.

    Items 0 and 1 are recorded SUCCEEDED, item 2 FAILED and item 3 STARTED. The
    recorded outcomes replay on worker threads in thread-completion order, so
    item 2's recorded failure can arrive after the second success has already
    met min_successful. The result must still carry the recorded failure, and
    item 3 (not a terminal outcome) must not be started.
    """
    recorded: dict[str, OperationStatus] = {
        "op_0": OperationStatus.SUCCEEDED,
        "op_1": OperationStatus.SUCCEEDED,
        "op_2": OperationStatus.FAILED,
        "op_3": OperationStatus.STARTED,
    }
    started: list[int] = []
    # Item 2 fails only after the coordinator has applied both recorded
    # successes, the point where the batch would complete without the fix.
    both_successes_applied: threading.Event = threading.Event()
    original_evaluate = CompletionPolicy.evaluate

    def evaluate_and_signal(
        self: CompletionPolicy,
        succeeded: int,
        failed: int,
        items: tuple[CompletionItemStatus, ...] = (),
    ) -> CompletionDecision | None:
        if succeeded >= 2:
            both_successes_applied.set()
        return original_evaluate(self, succeeded, failed, items)

    class RecordedExecutor(ConcurrentExecutor[Callable[[], str], str]):
        def _execute_item_in_child_context(
            self,
            executor_context: DurableContext,
            executable: Executable[Callable[[], str]],
        ) -> str:
            started.append(executable.index)
            if executable.index == 2:
                both_successes_applied.wait(timeout=5.0)
                msg = "recorded failure"
                raise ValueError(msg)
            return f"result_{executable.index}"

    executor = RecordedExecutor(
        executables=[Executable(i, lambda: "unused") for i in range(4)],
        max_concurrency=2,
        completion_config=CompletionConfig(min_successful=2),
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )

    execution_state: Mock = Mock()
    execution_state.get_checkpoint_result.side_effect = lambda operation_id: (
        CheckpointedResult.create_from_operation(
            Operation(
                operation_id=operation_id,
                operation_type=OperationType.CONTEXT,
                status=recorded[operation_id],
            )
        )
    )
    executor_context: Mock = Mock()
    executor_context._parent_id = "batch"  # noqa: SLF001

    with patch.object(CompletionPolicy, "evaluate", evaluate_and_signal):
        result: BatchResult[str] = executor.execute(execution_state, executor_context)

    assert [item.status for item in result.all] == [
        BatchItemStatus.SUCCEEDED,
        BatchItemStatus.SUCCEEDED,
        BatchItemStatus.FAILED,
    ]
    assert result.success_count == 2
    assert result.failure_count == 1
    assert result.completion_reason is CompletionReason.MIN_SUCCESSFUL_REACHED
    assert 3 not in started


@pytest.mark.parametrize("tolerance", [None, 0])
def test_replay_reconciles_recorded_outcomes_after_failure(
    tolerance: int | None,
) -> None:
    """A stop condition must not prevent replay of later terminal records."""
    statuses = [
        OperationStatus.FAILED,
        OperationStatus.SUCCEEDED,
        OperationStatus.SUCCEEDED,
        OperationStatus.STARTED,
        OperationStatus.SUCCEEDED,
    ]
    started: list[int] = []
    failure_applied = threading.Event()
    original_evaluate = CompletionPolicy.evaluate

    def evaluate_and_signal(
        self: CompletionPolicy,
        succeeded: int,
        failed: int,
        items: tuple[CompletionItemStatus, ...] = (),
    ) -> CompletionDecision | None:
        if failed:
            failure_applied.set()
        return original_evaluate(self, succeeded, failed, items)

    class RecordedExecutor(ConcurrentExecutor[Callable[[], str], str]):
        def _execute_item_in_child_context(
            self,
            executor_context: DurableContext,
            executable: Executable[Callable[[], str]],
        ) -> str:
            started.append(executable.index)
            if executable.index == 0:
                raise ValueError("recorded failure")
            if executable.index in (1, 2):
                assert failure_applied.wait(timeout=5)
            return "success"

    config = CompletionConfig(tolerated_failure_count=tolerance)
    executor = RecordedExecutor(
        executables=[Executable(i, lambda: "unused") for i in range(5)],
        max_concurrency=3,
        completion_config=config,
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )
    execution_state = Mock()
    execution_state.get_checkpoint_result.side_effect = lambda op: (
        CheckpointedResult.create_from_operation(
            Operation(
                operation_id=op,
                operation_type=OperationType.CONTEXT,
                status=statuses[int(op.split("_")[-1])],
            )
        )
    )
    context = Mock()
    context._parent_id = "batch"
    with patch.object(CompletionPolicy, "evaluate", evaluate_and_signal):
        result = executor.execute(execution_state, context)
    assert sorted(started) == [0, 1, 2, 4]
    assert [item.status for item in result.all] == [
        BatchItemStatus.FAILED,
        BatchItemStatus.SUCCEEDED,
        BatchItemStatus.SUCCEEDED,
        BatchItemStatus.SUCCEEDED,
    ]
    assert result.completion_reason is CompletionReason.FAILURE_TOLERANCE_EXCEEDED


def test_replay_keeps_first_custom_completion_decision() -> None:
    """Later replayed outcomes must not overwrite the original decision."""
    success_applied = threading.Event()

    def predicate(status: CompletionStatus) -> CompletionDecision:
        if status.failure_count:
            return complete_batch(CompletionOutcome.FAILED)
        if status.success_count:
            success_applied.set()
            return complete_batch()
        return continue_batch()

    class RecordedExecutor(ConcurrentExecutor[Callable[[], str], str]):
        def _execute_item_in_child_context(
            self,
            executor_context: DurableContext,
            executable: Executable[Callable[[], str]],
        ) -> str:
            if executable.index == 1:
                assert success_applied.wait(timeout=5)
                raise ValueError("recorded failure")
            return "success"

    executor = RecordedExecutor(
        executables=[Executable(i, lambda: "unused") for i in range(2)],
        max_concurrency=2,
        completion_config=CompletionConfig(should_complete=predicate),
        sub_type_top="TOP",
        sub_type_iteration="ITER",
        name_prefix="test_",
        serdes=None,
        operation_id_namespace=_StubNamespace(),
    )
    execution_state = Mock()
    execution_state.get_checkpoint_result.side_effect = lambda op: (
        CheckpointedResult.create_from_operation(
            Operation(
                operation_id=op,
                operation_type=OperationType.CONTEXT,
                status=OperationStatus.SUCCEEDED
                if op == "op_0"
                else OperationStatus.FAILED,
            )
        )
    )
    context = Mock()
    context._parent_id = "batch"
    result = executor.execute(execution_state, context)
    assert result.completion_reason is CompletionReason.CUSTOM_COMPLETION_SUCCEEDED
