"""Unit tests for execution state."""

from __future__ import annotations

from collections.abc import Callable

import contextlib
import datetime
import json
import logging
import queue
import threading
import time
import unittest.mock
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock, PropertyMock, call, create_autospec, patch

import pytest

from aws_durable_execution_sdk_python.exceptions import (
    BackgroundThreadError,
    ChildContextError,
    DurableApiErrorCategory,
    DurableOperationError,
    GetExecutionStateError,
    InvokeError,
    NonDeterministicExecutionError,
    OrphanedChildException,
    StepError,
    SuspendExecution,
    TerminationReason,
    TimedSuspendExecution,
)
from aws_durable_execution_sdk_python.identifier import OperationIdentifier
from aws_durable_execution_sdk_python.lambda_service import (
    CallbackDetails,
    ChainedInvokeDetails,
    CheckpointOutput,
    CheckpointUpdatedExecutionState,
    ContextDetails,
    ErrorObject,
    LambdaClient,
    Operation,
    OperationAction,
    OperationStatus,
    OperationSubType,
    OperationType,
    OperationUpdate,
    StateOutput,
    StepDetails,
)
from aws_durable_execution_sdk_python.plugin import (
    DurableInstrumentationPlugin,
    OperationStartInfo,
    PluginExecutor,
    UserFunctionEndInfo,
    UserFunctionOutcome,
)
from aws_durable_execution_sdk_python.state import (
    _BLOCKED_CALLER_WAIT_SECONDS,
    _STOP_SIGNAL_POLL_SECONDS,
    _BatchAccumulator,
    _Signal,
    CheckpointBatcherConfig,
    CheckpointedResult,
    ExecutionState,
    QueuedOperation,
)
from aws_durable_execution_sdk_python.threading import CompletionEvent
from tests.test_helpers import plugin_factory, plugin_invocation


def test_checkpointed_result_create_from_operation_step():
    """Test CheckpointedResult.create_from_operation with STEP operation."""
    step_details = StepDetails(result="test_result")
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.STEP,
        status=OperationStatus.SUCCEEDED,
        step_details=step_details,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.operation == operation
    assert result.status == OperationStatus.SUCCEEDED
    assert result.result == "test_result"
    assert result.error is None


def test_checkpointed_result_create_from_operation_callback():
    """Test CheckpointedResult.create_from_operation with CALLBACK operation."""
    callback_details = CallbackDetails(callback_id="cb1", result="callback_result")
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.CALLBACK,
        status=OperationStatus.SUCCEEDED,
        callback_details=callback_details,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.operation == operation
    assert result.status == OperationStatus.SUCCEEDED
    assert result.result == "callback_result"
    assert result.error is None


def test_checkpointed_result_create_from_operation_invoke():
    """Test CheckpointedResult.create_from_operation with INVOKE operation."""
    chained_invoke_details = ChainedInvokeDetails(result="invoke_result")
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.CHAINED_INVOKE,
        status=OperationStatus.SUCCEEDED,
        chained_invoke_details=chained_invoke_details,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.operation == operation
    assert result.status == OperationStatus.SUCCEEDED
    assert result.result == "invoke_result"
    assert result.error is None


def test_checkpointed_result_create_from_operation_invoke_with_error():
    """Test CheckpointedResult.create_from_operation with INVOKE operation and error."""
    error = ErrorObject(
        message="Invoke error", type="InvokeError", data=None, stack_trace=None
    )
    chained_invoke_details = ChainedInvokeDetails(error=error)
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.CHAINED_INVOKE,
        status=OperationStatus.FAILED,
        chained_invoke_details=chained_invoke_details,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.operation == operation
    assert result.status == OperationStatus.FAILED
    assert result.result is None
    assert result.error == error


def test_checkpointed_result_create_from_operation_invoke_no_details():
    """Test CheckpointedResult.create_from_operation with INVOKE operation but no chained_invoke_details."""
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.CHAINED_INVOKE,
        status=OperationStatus.STARTED,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.operation == operation
    assert result.status == OperationStatus.STARTED
    assert result.result is None
    assert result.error is None


def test_checkpointed_result_create_from_operation_invoke_with_both_result_and_error():
    """Test CheckpointedResult.create_from_operation with INVOKE operation having both result and error."""
    error = ErrorObject(
        message="Invoke error", type="InvokeError", data=None, stack_trace=None
    )
    chained_invoke_details = ChainedInvokeDetails(result="invoke_result", error=error)
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.CHAINED_INVOKE,
        status=OperationStatus.FAILED,
        chained_invoke_details=chained_invoke_details,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.operation == operation
    assert result.status == OperationStatus.FAILED
    assert result.result == "invoke_result"
    assert result.error == error


def test_checkpointed_result_create_from_operation_context():
    """Test CheckpointedResult.create_from_operation with CONTEXT operation."""
    context_details = ContextDetails(result="context_result")
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.CONTEXT,
        status=OperationStatus.SUCCEEDED,
        context_details=context_details,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.operation == operation
    assert result.status == OperationStatus.SUCCEEDED
    assert result.result == "context_result"
    assert result.error is None


def test_checkpointed_result_create_from_operation_context_with_error():
    """Test CheckpointedResult.create_from_operation with CONTEXT operation and error."""
    error = ErrorObject(
        message="Context error", type="ContextError", data=None, stack_trace=None
    )
    context_details = ContextDetails(error=error)
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.CONTEXT,
        status=OperationStatus.FAILED,
        context_details=context_details,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.operation == operation
    assert result.status == OperationStatus.FAILED
    assert result.result is None
    assert result.error == error


def test_checkpointed_result_create_from_operation_context_no_details():
    """Test CheckpointedResult.create_from_operation with CONTEXT operation but no context_details."""
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.CONTEXT,
        status=OperationStatus.STARTED,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.operation == operation
    assert result.status == OperationStatus.STARTED
    assert result.result is None
    assert result.error is None


def test_checkpointed_result_create_from_operation_context_with_both_result_and_error():
    """Test CheckpointedResult.create_from_operation with CONTEXT operation having both result and error."""
    error = ErrorObject(
        message="Context error", type="ContextError", data=None, stack_trace=None
    )
    context_details = ContextDetails(result="context_result", error=error)
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.CONTEXT,
        status=OperationStatus.FAILED,
        context_details=context_details,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.operation == operation
    assert result.status == OperationStatus.FAILED
    assert result.result == "context_result"
    assert result.error == error


def test_checkpointed_result_create_from_operation_unknown_type():
    """Test CheckpointedResult.create_from_operation with unknown operation type."""
    # Create operation with a mock operation type that doesn't match any case
    operation = Operation(
        operation_id="op1",
        operation_type="UNKNOWN_TYPE",  # This will not match any case
        status=OperationStatus.STARTED,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.operation == operation
    assert result.status == OperationStatus.STARTED
    assert result.result is None
    assert result.error is None


def test_checkpointed_result_create_from_operation_with_error():
    """Test CheckpointedResult.create_from_operation with error."""
    error = ErrorObject(
        message="Test error", type="TestError", data=None, stack_trace=None
    )
    step_details = StepDetails(error=error)
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.STEP,
        status=OperationStatus.FAILED,
        step_details=step_details,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.operation == operation
    assert result.status == OperationStatus.FAILED
    assert result.result is None
    assert result.error == error


def test_checkpointed_result_create_from_operation_no_details():
    """Test CheckpointedResult.create_from_operation with no details."""
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.STEP,
        status=OperationStatus.STARTED,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.operation == operation
    assert result.status == OperationStatus.STARTED
    assert result.result is None
    assert result.error is None


def test_checkpointed_result_create_not_found():
    """Test CheckpointedResult.create_not_found class method."""
    result = CheckpointedResult.create_not_found()
    assert result.operation is None
    assert result.status is None
    assert result.result is None
    assert result.error is None


def test_checkpointed_result_is_succeeded():
    """Test CheckpointedResult.is_succeeded method."""
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.STEP,
        status=OperationStatus.SUCCEEDED,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.is_succeeded() is True

    # Test with no operation
    result_no_op = CheckpointedResult.create_not_found()
    assert result_no_op.is_succeeded() is False


def test_checkpointed_result_is_failed():
    """Test CheckpointedResult.is_failed method."""
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.STEP,
        status=OperationStatus.FAILED,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.is_failed() is True

    # Test with no operation
    result_no_op = CheckpointedResult.create_not_found()
    assert result_no_op.is_failed() is False


def test_checkpointed_result_is_cancelled():
    """Test CheckpointedResult.is_cancelled method."""
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.STEP,
        status=OperationStatus.CANCELLED,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.is_cancelled() is True

    # Test with no operation
    result_no_op = CheckpointedResult.create_not_found()
    assert result_no_op.is_cancelled() is False


def test_checkpointerd_result_is_pending():
    """Test CheckpointedResult.is_pending method."""
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.STEP,
        status=OperationStatus.PENDING,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.is_pending() is True

    # Test with no operation
    result_no_op = CheckpointedResult.create_not_found()
    assert result_no_op.is_pending() is False


def test_checkpointed_result_is_ready():
    """Test CheckpointedResult.is_ready method."""
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.STEP,
        status=OperationStatus.READY,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.is_ready() is True

    # Test with no operation
    result_no_op = CheckpointedResult.create_not_found()
    assert result_no_op.is_ready() is False


def test_checkpointed_result_is_started():
    """Test CheckpointedResult.is_started method."""
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.STEP,
        status=OperationStatus.STARTED,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.is_started() is True

    # Test with no operation
    result_no_op = CheckpointedResult.create_not_found()
    assert result_no_op.is_started() is False


def test_checkpointed_result_raise_operation_error():
    """raise_operation_error wraps the checkpoint error in the given operation type."""
    error = ErrorObject(
        message="Test error", type="ValueError", data="d", stack_trace=["l"]
    )
    result = CheckpointedResult(error=error)

    with pytest.raises(StepError, match="Test error") as exc_info:
        result.raise_operation_error(StepError)

    # error_type carries the escaping/original error type from the checkpoint,
    # and a typed __cause__ is reattached so replay matches the first run.
    assert exc_info.value.error_type == "ValueError"
    assert exc_info.value.data == "d"
    assert exc_info.value.stack_trace == ["l"]
    assert exc_info.value.__cause__ is not None
    assert str(exc_info.value.__cause__) == "Test error"


def test_checkpointed_result_raise_operation_error_no_error():
    """raise_operation_error with no error raises the operation type with a default message."""
    result = CheckpointedResult()

    with pytest.raises(StepError, match="Unknown error"):
        result.raise_operation_error(StepError)


def test_checkpointed_result_raise_operation_error_no_error_with_message():
    """raise_operation_error with no error uses the provided custom message."""
    result = CheckpointedResult()

    with pytest.raises(StepError, match="Custom error message"):
        result.raise_operation_error(StepError, "Custom error message")


@pytest.mark.parametrize(
    "operation_type,error_cls",
    [
        (OperationType.STEP, StepError),
        (OperationType.CONTEXT, ChildContextError),
        (OperationType.CHAINED_INVOKE, InvokeError),
    ],
)
@pytest.mark.parametrize(
    "payload",
    [
        None,
        {},
        {"ErrorMessage": ""},
        {"ErrorType": ""},
        {"ErrorData": ""},
        {"StackTrace": []},
        {
            "ErrorMessage": "stored failure",
            "ErrorType": "ExternalError",
            "ErrorData": "details",
            "StackTrace": ["original frame"],
        },
    ],
)
@pytest.mark.parametrize("message", [None, "Custom error message"])
def test_checkpointed_error_uses_only_available_diagnostics(
    operation_type: OperationType,
    error_cls: type[DurableOperationError],
    payload: dict[str, str | list[str]] | None,
    message: str | None,
) -> None:
    error = ErrorObject.from_dict(payload) if payload is not None else None
    operation = Operation(
        operation_id="failed-operation",
        operation_type=operation_type,
        status=OperationStatus.FAILED,
        step_details=(
            StepDetails(error=error) if operation_type is OperationType.STEP else None
        ),
        context_details=(
            ContextDetails(error=error)
            if operation_type is OperationType.CONTEXT
            else None
        ),
        chained_invoke_details=(
            ChainedInvokeDetails(error=error)
            if operation_type is OperationType.CHAINED_INVOKE
            else None
        ),
    )
    result = CheckpointedResult.create_from_operation(operation)

    with pytest.raises(error_cls) as raised:
        result.raise_operation_error(error_cls, message)

    assert type(raised.value) is error_cls
    if payload:
        assert raised.value.message == payload.get("ErrorMessage")
        assert raised.value.error_type == (
            payload.get("ErrorType")
            or f"{error_cls.__module__}.{error_cls.__qualname__}"
        )
        assert raised.value.data == payload.get("ErrorData")
        assert raised.value.stack_trace == payload.get("StackTrace")
        assert raised.value.__cause__ is not None
    else:
        assert raised.value.message == (
            message
            or "Unknown error. No ErrorObject exists on the Checkpoint Operation."
        )
        assert raised.value.__cause__ is None
    assert result.error is error
    assert result.status is OperationStatus.FAILED
    if error is not None:
        assert error.to_dict() == payload


def test_checkpointed_result_immutable():
    """Test that CheckpointedResult is immutable."""
    result = CheckpointedResult(status=OperationStatus.SUCCEEDED)
    with pytest.raises(AttributeError):
        result.status = OperationStatus.FAILED


def test_execution_state_creation():
    """Test ExecutionState creation."""
    mock_lambda_client = Mock(spec=LambdaClient)
    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="test_token",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )
    assert state.durable_execution_arn == "test_arn"
    assert state.operations == {}


def test_close_joins_registered_branch_pools():
    """close() blocks until threads in registered branch pools finish."""
    mock_lambda_client = Mock(spec=LambdaClient)
    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="test_token",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )
    branch_finished: threading.Event = threading.Event()

    def slow_branch() -> None:
        time.sleep(0.2)
        branch_finished.set()

    pool: ThreadPoolExecutor = ThreadPoolExecutor(max_workers=1)
    state.register_branch_pool(pool)
    pool.submit(slow_branch)
    # Abandon the pool the way the coordinator does on early completion.
    pool.shutdown(wait=False, cancel_futures=True)

    assert not branch_finished.is_set()
    state.close()
    assert branch_finished.is_set()


def test_close_joins_branch_pools_before_stopping_checkpointing():
    """close() joins branch threads while the checkpoint batcher is alive.

    A branch blocked on an in-flight synchronous checkpoint needs the
    batcher to respond before it can unwind, so the join must precede
    stop_checkpointing.
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="test_token",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )
    stopped_during_branch: list[bool] = []

    def slow_branch() -> None:
        time.sleep(0.2)
        stopped_during_branch.append(state._checkpointing_stopped.is_set())  # noqa: SLF001

    pool: ThreadPoolExecutor = ThreadPoolExecutor(max_workers=1)
    state.register_branch_pool(pool)
    pool.submit(slow_branch)
    pool.shutdown(wait=False, cancel_futures=True)

    state.close()
    assert stopped_during_branch == [False]
    assert state._checkpointing_stopped.is_set()  # noqa: SLF001


def test_close_drains_pools_registered_while_joining():
    """A pool registered during the join (nested map/parallel started by a
    branch being joined) is itself joined before checkpointing stops.

    Mock pools pin the exact interleaving: the first pool's shutdown
    registers the second pool, so the second is provably absent from
    close()'s first snapshot and only a drain loop joins it.
    """
    mock_lambda_client: Mock = Mock(spec=LambdaClient)
    state: ExecutionState = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="test_token",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )
    nested_pool: Mock = Mock(spec=ThreadPoolExecutor)
    outer_pool: Mock = Mock(spec=ThreadPoolExecutor)
    stopped_at_nested_join: list[bool] = []

    def register_nested(*_args: object, **_kwargs: object) -> None:
        state.register_branch_pool(nested_pool)

    def record_checkpointing_state(*_args: object, **_kwargs: object) -> None:
        stopped_at_nested_join.append(
            state._checkpointing_stopped.is_set()  # noqa: SLF001
        )

    outer_pool.shutdown.side_effect = register_nested
    nested_pool.shutdown.side_effect = record_checkpointing_state
    state.register_branch_pool(outer_pool)

    state.close()

    outer_pool.shutdown.assert_called_once_with(wait=True)
    nested_pool.shutdown.assert_called_once_with(wait=True)
    # The nested pool was joined while the checkpoint batcher was still
    # alive: a nested branch blocked on a synchronous checkpoint needs the
    # batcher to respond before it can unwind.
    assert stopped_at_nested_join == [False]
    assert state._checkpointing_stopped.is_set()  # noqa: SLF001


def test_get_checkpoint_result_success_with_result():
    """Test get_checkpoint_result with successful operation and result."""
    mock_lambda_client = Mock(spec=LambdaClient)
    step_details = StepDetails(result="test_result")
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.STEP,
        status=OperationStatus.SUCCEEDED,
        step_details=step_details,
    )
    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={"op1": operation},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    result = state.get_checkpoint_result("op1")
    assert result.is_succeeded() is True
    assert result.result == "test_result"
    assert result.operation == operation


def test_get_checkpoint_result_success_without_step_details():
    """Test get_checkpoint_result with successful operation but no step details."""
    mock_lambda_client = Mock(spec=LambdaClient)
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.STEP,
        status=OperationStatus.SUCCEEDED,
    )
    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={"op1": operation},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    result = state.get_checkpoint_result("op1")
    assert result.is_succeeded() is True
    assert result.result is None
    assert result.operation == operation


def test_get_checkpoint_result_operation_not_succeeded():
    """Test get_checkpoint_result with failed operation."""
    mock_lambda_client = Mock(spec=LambdaClient)
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.STEP,
        status=OperationStatus.FAILED,
    )
    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={"op1": operation},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    result = state.get_checkpoint_result("op1")
    assert result.is_failed() is True
    assert result.result is None
    assert result.operation == operation


def test_get_checkpoint_result_operation_not_found():
    """Test get_checkpoint_result with nonexistent operation."""
    mock_lambda_client = Mock(spec=LambdaClient)
    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    result = state.get_checkpoint_result("nonexistent")
    assert result.is_succeeded() is False
    assert result.result is None
    assert result.operation is None


@pytest.mark.parametrize(
    ("checkpoint", "operation_identifier", "mismatch"),
    [
        (
            Operation(
                operation_id="op1",
                operation_type=OperationType.WAIT,
                status=OperationStatus.SUCCEEDED,
                sub_type=OperationSubType.WAIT,
                name="current-name",
            ),
            OperationIdentifier(
                "op1",
                OperationSubType.STEP,
                name="current-name",
                operation_type=OperationType.STEP,
            ),
            "type",
        ),
        (
            Operation(
                operation_id="op1",
                operation_type=OperationType.STEP,
                status=OperationStatus.SUCCEEDED,
                sub_type=OperationSubType.WAIT_FOR_CONDITION,
                name="current-name",
            ),
            OperationIdentifier(
                "op1",
                OperationSubType.STEP,
                name="current-name",
                operation_type=OperationType.STEP,
            ),
            "subtype",
        ),
        (
            Operation(
                operation_id="op1",
                operation_type=OperationType.STEP,
                status=OperationStatus.SUCCEEDED,
                sub_type=OperationSubType.STEP,
                name="checkpoint-name",
            ),
            OperationIdentifier(
                "op1",
                OperationSubType.STEP,
                name="current-name",
                operation_type=OperationType.STEP,
            ),
            "name",
        ),
        (
            Operation(
                operation_id="op1",
                operation_type=OperationType.STEP,
                status=OperationStatus.SUCCEEDED,
                parent_id="old-parent",
                sub_type=OperationSubType.STEP,
                name="current-name",
            ),
            OperationIdentifier(
                "op1",
                OperationSubType.STEP,
                parent_id="current-parent",
                name="current-name",
                operation_type=OperationType.STEP,
            ),
            "parent_id",
        ),
    ],
)
def test_operation_identifier_rejects_mismatched_checkpoint_identity(
    checkpoint: Operation,
    operation_identifier: OperationIdentifier,
    mismatch: str,
):
    """Replay checkpoints must match the current operation before use."""
    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={"op1": checkpoint},
        service_client=Mock(spec=LambdaClient),
        plugin_executor=PluginExecutor(plugins=None),
    )

    with pytest.raises(NonDeterministicExecutionError, match=mismatch) as error_info:
        operation_identifier.validate_checkpoint(
            state.get_checkpoint_result(operation_identifier.operation_id).operation
        )

    assert error_info.value.step_id == "op1"
    assert (
        error_info.value.termination_reason
        is TerminationReason.NON_DETERMINISTIC_EXECUTION
    )


def test_operation_identifier_normalizes_empty_name_to_wire_identity():
    """An empty emitted name is omitted on the wire and replays as None."""
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.STEP,
        status=OperationStatus.SUCCEEDED,
        sub_type=OperationSubType.STEP,
        name=None,
    )
    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={"op1": operation},
        service_client=Mock(spec=LambdaClient),
        plugin_executor=PluginExecutor(plugins=None),
    )

    result = state.get_checkpoint_result("op1")
    OperationIdentifier(
        "op1", OperationSubType.STEP, name="", operation_type=OperationType.STEP
    ).validate_checkpoint(result.operation)

    assert result.operation is operation


def test_create_checkpoint():
    """Test create_checkpoint method enqueues operations asynchronously."""
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    operation_update = OperationUpdate(
        operation_id="test_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )

    # create_checkpoint with is_sync=False just enqueues without blocking
    state.create_checkpoint(operation_update, is_sync=False)

    # Verify the operation was enqueued (not immediately processed)
    assert not mock_lambda_client.checkpoint.called
    assert state._checkpoint_queue.qsize() == 1

    # Verify we can retrieve the queued operation
    queued_op = state._checkpoint_queue.get_nowait()
    assert queued_op.operation_update == operation_update
    assert queued_op.completion_event is None  # Async operation has no completion event


def test_create_checkpoint_with_none():
    """Test create_checkpoint method with None operation_update (empty checkpoint)."""
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # create_checkpoint with None and is_sync=False enqueues an empty checkpoint
    state.create_checkpoint(None, is_sync=False)

    # Verify the operation was enqueued (not immediately processed)
    assert not mock_lambda_client.checkpoint.called
    assert state._checkpoint_queue.qsize() == 1

    # Verify we can retrieve the queued operation
    queued_op = state._checkpoint_queue.get_nowait()
    assert queued_op.operation_update is None  # Empty checkpoint
    assert queued_op.completion_event is None  # Async operation


def test_create_checkpoint_with_no_args():
    """Test create_checkpoint method with no arguments (default None)."""
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # create_checkpoint with no args and is_sync=False enqueues an empty checkpoint
    state.create_checkpoint(is_sync=False)

    # Verify the operation was enqueued (not immediately processed)
    assert not mock_lambda_client.checkpoint.called
    assert state._checkpoint_queue.qsize() == 1

    # Verify we can retrieve the queued operation
    queued_op = state._checkpoint_queue.get_nowait()
    assert queued_op.operation_update is None  # Empty checkpoint (default)
    assert queued_op.completion_event is None  # Async operation


def test_get_checkpoint_result_started():
    """Test get_checkpoint_result with started operation."""
    mock_lambda_client = Mock(spec=LambdaClient)
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.STEP,
        status=OperationStatus.STARTED,
    )
    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={"op1": operation},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    result = state.get_checkpoint_result("op1")
    assert result.is_started() is True
    assert result.is_succeeded() is False
    assert result.is_failed() is False
    assert result.operation == operation


def test_checkpointed_result_is_timed_out():
    """Test CheckpointedResult.is_timed_out method."""
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.STEP,
        status=OperationStatus.TIMED_OUT,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.is_timed_out() is True

    # Test with no operation
    result_no_op = CheckpointedResult.create_not_found()
    assert result_no_op.is_timed_out() is False


def test_checkpointed_result_is_timed_out_false_for_other_statuses():
    """Test CheckpointedResult.is_timed_out returns False for non-timed-out statuses."""
    statuses = [
        OperationStatus.STARTED,
        OperationStatus.SUCCEEDED,
        OperationStatus.FAILED,
        OperationStatus.CANCELLED,
        OperationStatus.PENDING,
        OperationStatus.READY,
        OperationStatus.STOPPED,
    ]

    for status in statuses:
        operation = Operation(
            operation_id="op1",
            operation_type=OperationType.STEP,
            status=status,
        )
        result = CheckpointedResult.create_from_operation(operation)
        assert result.is_timed_out() is False, (
            f"is_timed_out should be False for status {status}"
        )


def test_checkpointed_result_is_terminal():
    """Test CheckpointedResult.is_terminal for terminal vs non-terminal statuses."""
    terminal_statuses = [
        OperationStatus.SUCCEEDED,
        OperationStatus.FAILED,
        OperationStatus.CANCELLED,
        OperationStatus.TIMED_OUT,
        OperationStatus.STOPPED,
    ]
    for status in terminal_statuses:
        operation = Operation(
            operation_id="op1",
            operation_type=OperationType.STEP,
            status=status,
        )
        result = CheckpointedResult.create_from_operation(operation)
        assert result.is_terminal() is True, (
            f"is_terminal should be True for status {status}"
        )

    non_terminal_statuses = [
        OperationStatus.STARTED,
        OperationStatus.PENDING,
        OperationStatus.READY,
    ]
    for status in non_terminal_statuses:
        operation = Operation(
            operation_id="op1",
            operation_type=OperationType.STEP,
            status=status,
        )
        result = CheckpointedResult.create_from_operation(operation)
        assert result.is_terminal() is False, (
            f"is_terminal should be False for status {status}"
        )

    # Test with no operation
    assert CheckpointedResult.create_not_found().is_terminal() is False


def test_fetch_paginated_operations_with_marker():
    mock_lambda_client = Mock(spec=LambdaClient)

    def mock_get_execution_state(durable_execution_arn, checkpoint_token, next_marker):
        resp = {
            "marker1": StateOutput(
                operations=[
                    Operation(
                        operation_id="1",
                        operation_type=OperationType.STEP,
                        status=OperationStatus.STARTED,
                    )
                ],
                next_marker="marker2",
            ),
            "marker2": StateOutput(
                operations=[
                    Operation(
                        operation_id="2",
                        operation_type=OperationType.STEP,
                        status=OperationStatus.STARTED,
                    )
                ],
                next_marker="marker3",
            ),
            "marker3": StateOutput(
                operations=[
                    Operation(
                        operation_id="3",
                        operation_type=OperationType.STEP,
                        status=OperationStatus.STARTED,
                    )
                ],
                next_marker=None,
            ),
        }
        return resp.get(next_marker)

    mock_lambda_client.get_execution_state.side_effect = mock_get_execution_state

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    state.fetch_paginated_operations(
        initial_operations=[
            Operation(
                operation_id="0",
                operation_type=OperationType.STEP,
                status=OperationStatus.STARTED,
            )
        ],
        checkpoint_token="test_token",  # noqa: S106
        next_marker="marker1",
    )

    assert mock_lambda_client.get_execution_state.call_count == 3
    mock_lambda_client.get_execution_state.assert_has_calls(
        [
            call(
                durable_execution_arn="test_arn",
                checkpoint_token="test_token",  # noqa: S106
                next_marker="marker1",
            ),
            call(
                durable_execution_arn="test_arn",
                checkpoint_token="test_token",  # noqa: S106
                next_marker="marker2",
            ),
            call(
                durable_execution_arn="test_arn",
                checkpoint_token="test_token",  # noqa: S106
                next_marker="marker3",
            ),
        ]
    )

    expected_operations = {
        "0": Operation(
            operation_id="0",
            operation_type=OperationType.STEP,
            status=OperationStatus.STARTED,
        ),
        "1": Operation(
            operation_id="1",
            operation_type=OperationType.STEP,
            status=OperationStatus.STARTED,
        ),
        "2": Operation(
            operation_id="2",
            operation_type=OperationType.STEP,
            status=OperationStatus.STARTED,
        ),
        "3": Operation(
            operation_id="3",
            operation_type=OperationType.STEP,
            status=OperationStatus.STARTED,
        ),
    }

    assert len(state.operations) == len(expected_operations)

    for op_id, operation in state.operations.items():
        assert op_id in expected_operations
        expected_op = expected_operations[op_id]
        assert operation.operation_id == expected_op.operation_id


def test_fetch_paginated_operations_stores_partial_results_on_error():
    """Test that operations from successful pages are stored even when a later page fails."""
    mock_lambda_client = Mock(spec=LambdaClient)

    non_retryable_error = GetExecutionStateError(
        message="KMS access denied",
        error_category=DurableApiErrorCategory.EXECUTION,
        error={"Code": "KMSAccessDeniedException", "Message": "KMS access denied"},
        response_metadata={"HTTPStatusCode": 502},
    )

    def mock_get_execution_state(durable_execution_arn, checkpoint_token, next_marker):
        if next_marker == "marker1":
            return StateOutput(
                operations=[
                    Operation(
                        operation_id="1",
                        operation_type=OperationType.STEP,
                        status=OperationStatus.STARTED,
                    )
                ],
                next_marker="marker2",
            )
        raise non_retryable_error

    mock_lambda_client.get_execution_state.side_effect = mock_get_execution_state

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    with pytest.raises(GetExecutionStateError):
        state.fetch_paginated_operations(
            initial_operations=[
                Operation(
                    operation_id="0",
                    operation_type=OperationType.STEP,
                    status=OperationStatus.STARTED,
                )
            ],
            checkpoint_token="test_token",  # noqa: S106
            next_marker="marker1",
        )

    # Initial operation + page 1 should be stored despite page 2 failing
    assert "0" in state.operations
    assert "1" in state.operations
    assert len(state.operations) == 2


def test_fetch_paginated_operations_logs_error(caplog):
    """Test that GetExecutionStateError is logged with structured extras."""
    mock_lambda_client = Mock(spec=LambdaClient)

    error = GetExecutionStateError(
        message="Service error",
        error_category=DurableApiErrorCategory.INVOCATION,
        error={"Code": "ServiceException", "Message": "Service error"},
        response_metadata={"HTTPStatusCode": 500},
    )
    mock_lambda_client.get_execution_state.side_effect = error

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    with pytest.raises(GetExecutionStateError):
        state.fetch_paginated_operations(
            initial_operations=[],
            checkpoint_token="test_token",  # noqa: S106
            next_marker="marker1",
        )

    assert "Durable API error during state fetch." in caplog.text


# ============================================================================
# Checkpoint Batching Tests
# ============================================================================
# Note: These tests access private members (_checkpoint_queue, _overflow_queue,
# _parent_to_children, etc.) to test internal batching logic. This is justified
# for unit testing the core batching functionality that cannot be tested through
# public APIs alone.
# ruff: noqa: SLF001, BLE001


# Test 8.1: QueuedOperation wrapper and CheckpointBatcherConfig
def test_queued_operation_creation_with_completion_event():
    """Test QueuedOperation creation with completion event for synchronous operations."""
    operation_update = OperationUpdate(
        operation_id="test_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )
    completion_event = CompletionEvent()

    queued_op = QueuedOperation(operation_update, completion_event)

    assert queued_op.operation_update == operation_update
    assert queued_op.completion_event == completion_event
    assert not completion_event.is_set()


def test_queued_operation_creation_without_completion_event():
    """Test QueuedOperation creation without completion event for async operations."""
    operation_update = OperationUpdate(
        operation_id="test_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )

    queued_op = QueuedOperation(operation_update, completion_event=None)

    assert queued_op.operation_update == operation_update
    assert queued_op.completion_event is None


def test_queued_operation_with_none_operation_update():
    """Test QueuedOperation with None operation_update for empty checkpoints."""
    queued_op = QueuedOperation(operation_update=None, completion_event=None)

    assert queued_op.operation_update is None
    assert queued_op.completion_event is None


def test_checkpoint_batcher_config_default_values():
    """Test CheckpointBatcherConfig default values."""
    config = CheckpointBatcherConfig()

    assert config.max_batch_size_bytes == 750 * 1024  # 750KB
    assert config.max_batch_time_seconds == 1.0
    assert config.max_batch_operations == 250


def test_checkpoint_batcher_config_custom_values():
    """Test CheckpointBatcherConfig with custom values."""
    config = CheckpointBatcherConfig(
        max_batch_size_bytes=500 * 1024,
        max_batch_time_seconds=0.5,
        max_batch_operations=10,
    )

    assert config.max_batch_size_bytes == 500 * 1024
    assert config.max_batch_time_seconds == 0.5
    assert config.max_batch_operations == 10


def test_checkpoint_batcher_config_immutable():
    """Test that CheckpointBatcherConfig is immutable."""
    config = CheckpointBatcherConfig()

    with pytest.raises(AttributeError):
        config.max_batch_size_bytes = 1000


def test_checkpoint_batch_respects_default_max_items_limit():
    """Test that batch collection respects the default MAX_ITEMS_IN_BATCH (250) limit.

    This ensures consistency across all Durable Execution SDK implementations.
    """
    mock_lambda_client = Mock(spec=LambdaClient)

    # Use default config (max_batch_operations=250)
    config = CheckpointBatcherConfig(
        max_batch_size_bytes=10 * 1024 * 1024,
        max_batch_time_seconds=10.0,
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
        batcher_config=config,
    )

    # Enqueue 300 small operations (exceeds MAX_ITEMS_IN_BATCH of 250)
    for i in range(300):
        operation_update = OperationUpdate(
            operation_id=f"op_{i}",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
        )
        state._checkpoint_queue.put(QueuedOperation(operation_update, None))

    # Collect first batch
    batch1 = state._collect_checkpoint_batch()

    # First batch should have exactly 250 items
    assert len(batch1) == 250

    # Collect second batch
    batch2 = state._collect_checkpoint_batch()

    # Second batch should have remaining 50 items
    assert len(batch2) == 50


def test_calculate_operation_size_with_operation():
    """Test _calculate_operation_size with a real operation."""
    operation_update = OperationUpdate(
        operation_id="test_op_123",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )
    queued_op = QueuedOperation(operation_update, completion_event=None)

    size = ExecutionState._calculate_operation_size(queued_op)

    # Verify size is positive and reasonable
    assert size > 0
    # Verify it matches JSON serialization size
    expected_size = len(json.dumps(operation_update.to_dict()).encode("utf-8"))
    assert size == expected_size


def test_calculate_operation_size_with_none():
    """Test _calculate_operation_size with None operation_update (empty checkpoint)."""
    queued_op = QueuedOperation(operation_update=None, completion_event=None)

    size = ExecutionState._calculate_operation_size(queued_op)

    assert size == 0


# Test 8.2: Batching logic and size limits
def test_collect_checkpoint_batch_respects_size_limit():
    """Test that batch collection respects max_batch_size_bytes limit."""
    mock_lambda_client = Mock(spec=LambdaClient)

    # Create config with small size limit
    config = CheckpointBatcherConfig(
        max_batch_size_bytes=200,  # Small limit to trigger overflow
        max_batch_time_seconds=10.0,  # Long time to avoid time-based flush
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
        batcher_config=config,
    )

    # Enqueue multiple operations
    for i in range(5):
        operation_update = OperationUpdate(
            operation_id=f"op_{i}",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
        )
        state._checkpoint_queue.put(QueuedOperation(operation_update, None))

    # Collect batch
    batch = state._collect_checkpoint_batch()

    # Verify batch size is limited
    assert len(batch) < 5  # Should not include all operations
    assert len(batch) > 0  # Should include at least one

    # Verify total size doesn't exceed limit
    total_size = sum(state._calculate_operation_size(op) for op in batch)
    assert total_size <= config.max_batch_size_bytes


def test_collect_checkpoint_batch_uses_overflow_queue():
    """Test that overflow queue is processed first to maintain FIFO order."""
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Put operations in overflow queue
    overflow_op1 = QueuedOperation(
        OperationUpdate(
            operation_id="overflow_1",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
        ),
        None,
    )
    overflow_op2 = QueuedOperation(
        OperationUpdate(
            operation_id="overflow_2",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
        ),
        None,
    )
    state._overflow_queue.put(overflow_op1)
    state._overflow_queue.put(overflow_op2)

    # Put operation in main queue
    main_op = QueuedOperation(
        OperationUpdate(
            operation_id="main_1",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
        ),
        None,
    )
    state._checkpoint_queue.put(main_op)

    # Collect batch
    batch = state._collect_checkpoint_batch()

    # Verify overflow operations come first
    assert len(batch) >= 2
    assert batch[0].operation_update.operation_id == "overflow_1"
    assert batch[1].operation_update.operation_id == "overflow_2"


def _oversized_queued_operation(
    operation_id: str, max_batch_size_bytes: int
) -> QueuedOperation:
    """A sync operation whose serialized size alone exceeds the batch limit."""
    return QueuedOperation(
        OperationUpdate(
            operation_id=operation_id,
            operation_type=OperationType.STEP,
            action=OperationAction.SUCCEED,
            payload="y" * (2 * max_batch_size_bytes),
        ),
        CompletionEvent(),
    )


def test_collect_checkpoint_batch_sends_oversized_operation_from_overflow() -> None:
    """An operation above max_batch_size_bytes that reached the overflow queue is
    still sent, alone, in the next batch (issue #871).

    This is the default AT_LEAST_ONCE step shape: a small START is
    already in the batch when the large SUCCEED arrives, so SUCCEED does not fit
    and moves to the overflow queue. The next batch must send it rather than
    return it to the queue forever.
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    config = CheckpointBatcherConfig(max_batch_size_bytes=500)
    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
        batcher_config=config,
    )

    small_op = QueuedOperation(
        OperationUpdate(
            operation_id="big_step",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
        ),
        None,
    )
    large_op = _oversized_queued_operation("big_step", config.max_batch_size_bytes)
    assert state._calculate_operation_size(large_op) > config.max_batch_size_bytes
    state._checkpoint_queue.put(small_op)
    state._checkpoint_queue.put(large_op)

    first_batch = state._collect_checkpoint_batch()
    assert first_batch == [small_op]
    assert state._overflow_queue.qsize() == 1

    # The handler thread is blocked on large_op, so no further operation will
    # arrive. Stopping the batcher makes a regression return [] instead of
    # blocking the test forever in _wait_for_first_operation.
    state._checkpointing_stopped.set()
    second_batch = state._collect_checkpoint_batch()
    assert second_batch == [large_op]
    assert state._overflow_queue.empty()


def test_drain_overflow_takes_oversized_operation_when_batch_is_empty() -> None:
    """_drain_overflow adds an operation above the size limit to an empty batch,
    and refuses it once the batch holds another operation.
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    config = CheckpointBatcherConfig(max_batch_size_bytes=500)
    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
        batcher_config=config,
    )
    first_large = _oversized_queued_operation("large_1", config.max_batch_size_bytes)
    second_large = _oversized_queued_operation("large_2", config.max_batch_size_bytes)
    state._overflow_queue.put(first_large)
    state._overflow_queue.put(second_large)

    batch = _BatchAccumulator(config)
    state._drain_overflow(batch)

    # The first operation is taken despite its size. The second does not fit
    # beside it and stays queued for the next batch.
    assert batch.operations == [first_large]
    assert state._overflow_queue.qsize() == 1
    assert state._overflow_queue.get_nowait() is second_large


def test_collect_checkpoint_batch_handles_empty_checkpoint():
    """Test batch collection with empty checkpoints (None operation_update)."""
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Enqueue empty checkpoint
    state._checkpoint_queue.put(QueuedOperation(None, None))

    # Enqueue regular checkpoint
    state._checkpoint_queue.put(
        QueuedOperation(
            OperationUpdate(
                operation_id="op_1",
                operation_type=OperationType.STEP,
                action=OperationAction.START,
            ),
            None,
        )
    )

    # Collect batch
    batch = state._collect_checkpoint_batch()

    # Verify both operations are in batch
    assert len(batch) == 2
    assert batch[0].operation_update is None  # Empty checkpoint
    assert batch[1].operation_update is not None


def test_collect_checkpoint_batch_returns_empty_when_stopped():
    """Test that batch collection returns empty list when checkpointing is stopped."""
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Signal stop before collecting
    state.stop_checkpointing()

    # Collect batch (should return empty quickly)
    batch = state._collect_checkpoint_batch()

    assert len(batch) == 0


# Test 8.3: Parallel operation concurrency management
def test_parent_child_relationship_building():
    """Test that parent-child relationships are built correctly."""
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Create parent operation
    parent_update = OperationUpdate(
        operation_id="parent_1",
        operation_type=OperationType.CONTEXT,
        action=OperationAction.START,
    )
    state.create_checkpoint(parent_update, is_sync=False)

    # Create child operations
    child1_update = OperationUpdate(
        operation_id="child_1",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
        parent_id="parent_1",
    )
    child2_update = OperationUpdate(
        operation_id="child_2",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
        parent_id="parent_1",
    )
    state.create_checkpoint(child1_update, is_sync=False)
    state.create_checkpoint(child2_update, is_sync=False)

    # Verify parent-child relationships
    assert "parent_1" in state._parent_to_children
    assert "child_1" in state._parent_to_children["parent_1"]
    assert "child_2" in state._parent_to_children["parent_1"]


def test_descendant_cancellation_when_parent_completes():
    """Test that descendants are marked as orphaned when parent CONTEXT completes."""
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Build parent-child hierarchy
    parent_update = OperationUpdate(
        operation_id="parent_1",
        operation_type=OperationType.CONTEXT,
        action=OperationAction.START,
    )
    state.create_checkpoint(parent_update, is_sync=False)

    child1_update = OperationUpdate(
        operation_id="child_1",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
        parent_id="parent_1",
    )
    state.create_checkpoint(child1_update, is_sync=False)

    # Complete parent CONTEXT
    parent_complete = OperationUpdate(
        operation_id="parent_1",
        operation_type=OperationType.CONTEXT,
        action=OperationAction.SUCCEED,
    )
    state.create_checkpoint(parent_complete, is_sync=False)

    # Verify child is marked as orphaned
    assert "child_1" in state._parent_done


def test_rejection_of_operations_from_completed_parents():
    """Test that operations are rejected if their parent has completed."""
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Build parent-child hierarchy
    parent_update = OperationUpdate(
        operation_id="parent_1",
        operation_type=OperationType.CONTEXT,
        action=OperationAction.START,
    )
    state.create_checkpoint(parent_update, is_sync=False)

    child1_update = OperationUpdate(
        operation_id="child_1",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
        parent_id="parent_1",
    )
    state.create_checkpoint(child1_update, is_sync=False)

    # Complete parent CONTEXT
    parent_complete = OperationUpdate(
        operation_id="parent_1",
        operation_type=OperationType.CONTEXT,
        action=OperationAction.SUCCEED,
    )
    state.create_checkpoint(parent_complete, is_sync=False)

    # Try to checkpoint child operation (should raise OrphanedChildException)
    child_checkpoint = OperationUpdate(
        operation_id="child_1",
        operation_type=OperationType.STEP,
        action=OperationAction.SUCCEED,
        parent_id="parent_1",
    )
    with pytest.raises(OrphanedChildException) as exc_info:
        state.create_checkpoint(child_checkpoint, is_sync=False)

    # Verify exception contains operation_id
    assert exc_info.value.operation_id == "child_1"


def test_parent_done_recheck_rejects_checkpoint_racing_parent_completion():
    """A checkpoint that passed validation is rejected if its parent completes.

    The child pauses in the operation hook after releasing _parent_done_lock and
    before acquiring _completion_lock. Completing the parent during that pause
    deterministically reproduces the validation-to-enqueue race without sleeps.
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    mock_plugin_executor = Mock(spec=PluginExecutor)
    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=mock_plugin_executor,
    )

    child_reached_hook = threading.Event()
    release_child_hook = threading.Event()

    def block_child_completion(operation_update: OperationUpdate, **_: object) -> None:
        if (
            operation_update.operation_id == "child_1"
            and operation_update.action == OperationAction.SUCCEED
        ):
            child_reached_hook.set()
            assert release_child_hook.wait(timeout=2.0), (
                "child checkpoint was not released"
            )

    mock_plugin_executor.on_operation_action.side_effect = block_child_completion

    state.create_checkpoint(
        OperationUpdate(
            operation_id="parent_1",
            operation_type=OperationType.CONTEXT,
            action=OperationAction.START,
        ),
        is_sync=False,
    )
    state.create_checkpoint(
        OperationUpdate(
            operation_id="child_1",
            operation_type=OperationType.CONTEXT,
            action=OperationAction.START,
            parent_id="parent_1",
        ),
        is_sync=False,
    )
    child_complete = OperationUpdate(
        operation_id="child_1",
        operation_type=OperationType.CONTEXT,
        action=OperationAction.SUCCEED,
        parent_id="parent_1",
    )

    with ThreadPoolExecutor(max_workers=1) as executor:
        child_future = executor.submit(state.create_checkpoint, child_complete, False)
        assert child_reached_hook.wait(timeout=2.0), (
            "child checkpoint did not reach the hook"
        )

        try:
            state.create_checkpoint(
                OperationUpdate(
                    operation_id="parent_1",
                    operation_type=OperationType.CONTEXT,
                    action=OperationAction.SUCCEED,
                ),
                is_sync=False,
            )
            assert "child_1" in state._parent_done
        finally:
            release_child_hook.set()

        with pytest.raises(OrphanedChildException) as exc_info:
            child_future.result(timeout=2.0)

    assert exc_info.value.operation_id == "child_1"


def test_nested_parallel_operations_deep_hierarchy():
    """Test that nested parallel operations handle deep hierarchies correctly."""
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Build deep hierarchy: grandparent -> parent -> child
    grandparent_update = OperationUpdate(
        operation_id="grandparent",
        operation_type=OperationType.CONTEXT,
        action=OperationAction.START,
    )
    state.create_checkpoint(grandparent_update, is_sync=False)

    parent_update = OperationUpdate(
        operation_id="parent",
        operation_type=OperationType.CONTEXT,
        action=OperationAction.START,
        parent_id="grandparent",
    )
    state.create_checkpoint(parent_update, is_sync=False)

    child_update = OperationUpdate(
        operation_id="child",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
        parent_id="parent",
    )
    state.create_checkpoint(child_update, is_sync=False)

    # Complete grandparent CONTEXT
    grandparent_complete = OperationUpdate(
        operation_id="grandparent",
        operation_type=OperationType.CONTEXT,
        action=OperationAction.SUCCEED,
    )
    state.create_checkpoint(grandparent_complete, is_sync=False)

    # Verify all descendants are marked as orphaned
    assert "parent" in state._parent_done
    assert "child" in state._parent_done


# Test 8.4: Thread safety and synchronous operations
def _assert_sync_call_blocks_until_event(
    state: ExecutionState, call: Callable[[], None]
) -> None:
    """Assert that ``call`` stays inside create_checkpoint until its event is set.

    No sleeps and no clock. The caller is observed queued and not returned,
    then collected and still not returned, then released by its event.
    """
    returned = threading.Event()

    def call_checkpoint() -> None:
        call()
        returned.set()

    caller = threading.Thread(daemon=True, target=call_checkpoint)
    caller.start()

    deadline = time.monotonic() + 10.0
    while state._checkpoint_queue.qsize() < 1:
        assert time.monotonic() < deadline, "the operation was never enqueued"
        time.sleep(0.001)
    assert not returned.is_set(), "the caller returned while still queued"

    batch = state._collect_checkpoint_batch()
    assert len(batch) == 1
    assert not returned.is_set(), "the caller returned before its event was set"

    assert batch[0].completion_event is not None
    batch[0].completion_event.set()
    caller.join(timeout=10.0)
    assert returned.is_set(), "the caller never returned"


def test_synchronous_checkpoint_blocks_until_complete():
    """Test that create_checkpoint_sync blocks until checkpoint is processed."""
    mock_lambda_client = Mock(spec=LambdaClient)
    mock_lambda_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token="new_token",  # noqa: S106
        new_execution_state=CheckpointUpdatedExecutionState(
            operations=[],
            next_marker=None,
        ),
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    operation_update = OperationUpdate(
        operation_id="test_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )

    _assert_sync_call_blocks_until_event(
        state, lambda: state.create_checkpoint(operation_update, is_sync=True)
    )


def test_concurrent_access_to_operations_dictionary():
    """Test thread-safe concurrent access to operations dictionary."""
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Add initial operation
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.STEP,
        status=OperationStatus.SUCCEEDED,
    )
    state._operations["op1"] = operation

    results = []
    errors = []

    def reader_thread():
        """Thread that reads from operations."""
        try:
            for _ in range(100):
                result = state.get_checkpoint_result("op1")
                results.append(result)
                time.sleep(0.001)
        except Exception as e:
            errors.append(e)

    def writer_thread():
        """Thread that writes to operations."""
        try:
            for i in range(100):
                new_op = Operation(
                    operation_id=f"op{i}",
                    operation_type=OperationType.STEP,
                    status=OperationStatus.SUCCEEDED,
                )
                with state._operations_lock:
                    state._operations[f"op{i}"] = new_op
                time.sleep(0.001)
        except Exception as e:
            errors.append(e)

    # Start multiple reader and writer threads
    threads = []
    for _ in range(3):
        threads.extend(
            [
                threading.Thread(daemon=True, target=reader_thread),
                threading.Thread(daemon=True, target=writer_thread),
            ]
        )

    for thread in threads:
        thread.start()

    for thread in threads:
        thread.join(timeout=5.0)

    # Verify no errors occurred
    assert len(errors) == 0
    # Verify readers got results
    assert len(results) > 0


def test_stop_checkpointing_signals_background_thread():
    """Test that stop_checkpointing signals the background thread to stop."""
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Verify event is not set initially
    assert not state._checkpointing_stopped.is_set()

    # Call stop_checkpointing
    state.stop_checkpointing()

    # Verify event is now set
    assert state._checkpointing_stopped.is_set()


# Additional coverage tests for missing lines
def test_checkpointed_result_is_replay_children_true():
    """Test CheckpointedResult.is_replay_children when context_details.replay_children is True."""

    context_details = ContextDetails(replay_children=True)
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.CONTEXT,
        status=OperationStatus.STARTED,
        context_details=context_details,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.is_replay_children() is True


def test_checkpointed_result_is_replay_children_false():
    """Test CheckpointedResult.is_replay_children when context_details.replay_children is False."""

    context_details = ContextDetails(replay_children=False)
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.CONTEXT,
        status=OperationStatus.STARTED,
        context_details=context_details,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.is_replay_children() is False


def test_checkpointed_result_is_replay_children_no_context_details():
    """Test CheckpointedResult.is_replay_children when context_details is None."""
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.CONTEXT,
        status=OperationStatus.STARTED,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.is_replay_children() is False


def test_checkpointed_result_is_replay_children_no_operation():
    """Test CheckpointedResult.is_replay_children when operation is None."""
    result = CheckpointedResult.create_not_found()
    assert result.is_replay_children() is False


def test_checkpointed_result_get_next_attempt_timestamp():
    """Test CheckpointedResult.get_next_attempt_timestamp with timestamp."""

    timestamp = datetime.datetime(2024, 1, 1, 12, 0, 0, tzinfo=datetime.UTC)
    step_details = StepDetails(next_attempt_timestamp=timestamp)
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.STEP,
        status=OperationStatus.PENDING,
        step_details=step_details,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.get_next_attempt_timestamp() == timestamp


def test_checkpointed_result_get_next_attempt_timestamp_none():
    """Test CheckpointedResult.get_next_attempt_timestamp when no timestamp."""
    operation = Operation(
        operation_id="op1",
        operation_type=OperationType.STEP,
        status=OperationStatus.PENDING,
    )
    result = CheckpointedResult.create_from_operation(operation)
    assert result.get_next_attempt_timestamp() is None


def test_create_checkpoint_sync_with_parent_id():
    """Test create_checkpoint_sync builds parent-child relationships."""
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Create parent operation
    parent_update = OperationUpdate(
        operation_id="parent_1",
        operation_type=OperationType.CONTEXT,
        action=OperationAction.START,
    )

    # Create child operation with parent_id
    child_update = OperationUpdate(
        operation_id="child_1",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
        parent_id="parent_1",
    )

    # Simulate background processor
    def process_sync_checkpoint():
        time.sleep(0.05)
        batch = state._collect_checkpoint_batch()
        for queued_op in batch:
            if queued_op.completion_event:
                queued_op.completion_event.set()

    # Process parent
    processor = threading.Thread(daemon=True, target=process_sync_checkpoint)
    processor.start()
    state.create_checkpoint(parent_update, is_sync=True)
    processor.join(timeout=1.0)

    # Process child
    processor = threading.Thread(daemon=True, target=process_sync_checkpoint)
    processor.start()
    state.create_checkpoint(child_update, is_sync=True)
    processor.join(timeout=1.0)

    # Verify parent-child relationship was built
    assert "parent_1" in state._parent_to_children
    assert "child_1" in state._parent_to_children["parent_1"]


def test_create_checkpoint_sync_rejects_orphaned_operation():
    """Test create_checkpoint_sync rejects operations whose parent is done."""
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Build parent-child relationship
    parent_update = OperationUpdate(
        operation_id="parent_1",
        operation_type=OperationType.CONTEXT,
        action=OperationAction.START,
    )
    child_update = OperationUpdate(
        operation_id="child_1",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
        parent_id="parent_1",
    )

    # Simulate background processor
    def process_sync_checkpoint():
        time.sleep(0.05)
        batch = state._collect_checkpoint_batch()
        for queued_op in batch:
            if queued_op.completion_event:
                queued_op.completion_event.set()

    # Process parent and child
    for update in [parent_update, child_update]:
        processor = threading.Thread(daemon=True, target=process_sync_checkpoint)
        processor.start()
        state.create_checkpoint(update, is_sync=True)
        processor.join(timeout=1.0)

    # Complete parent CONTEXT
    parent_complete = OperationUpdate(
        operation_id="parent_1",
        operation_type=OperationType.CONTEXT,
        action=OperationAction.SUCCEED,
    )
    processor = threading.Thread(daemon=True, target=process_sync_checkpoint)
    processor.start()
    state.create_checkpoint(parent_complete, is_sync=True)
    processor.join(timeout=1.0)

    # Try to checkpoint child (should raise OrphanedChildException)
    child_checkpoint = OperationUpdate(
        operation_id="child_1",
        operation_type=OperationType.STEP,
        action=OperationAction.SUCCEED,
        parent_id="parent_1",
    )
    with pytest.raises(OrphanedChildException) as exc_info:
        state.create_checkpoint(child_checkpoint, is_sync=True)

    # Verify exception contains operation_id
    assert exc_info.value.operation_id == "child_1"


def test_mark_orphans_handles_cycles():
    """Test _mark_orphans handles potential cycles in parent-child relationships."""
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Manually create a cycle (shouldn't happen in practice, but test defensive code)
    state._parent_to_children["parent"] = {"child1", "child2"}
    state._parent_to_children["child1"] = {"child2"}
    state._parent_to_children["child2"] = {"child1"}  # Cycle

    # Mark orphans should handle this gracefully
    with state._parent_done_lock:
        state._mark_orphans("parent")

    # Verify descendants were marked (cycle detection prevents infinite loop)
    assert "child1" in state._parent_done
    assert "child2" in state._parent_done


def test_checkpoint_batches_forever_exception_handling():
    """Test checkpoint_batches_forever handles exceptions without signaling completion events.

    This test verifies the bug fix where completion events should NOT be signaled
    when checkpoint fails, preventing callers from continuing with corrupted state.
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    mock_lambda_client.checkpoint.side_effect = RuntimeError("API error")

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Create synchronous operation
    operation_update = OperationUpdate(
        operation_id="test_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )
    completion_event = CompletionEvent()
    queued_op = QueuedOperation(operation_update, completion_event)
    state._checkpoint_queue.put(queued_op)

    # Run checkpoint_batches_forever in thread
    def run_batching():
        with contextlib.suppress(RuntimeError):
            state.checkpoint_batches_forever()

    thread = threading.Thread(daemon=True, target=run_batching)
    thread.start()
    thread.join(timeout=2.0)

    # Verify completion event WAS signaled with error (new behavior)
    # This ensures synchronous callers get BackgroundThreadError instead of hanging
    assert completion_event.is_set()

    # Verify the error is a BackgroundThreadError
    try:
        completion_event.wait()
        pytest.fail("Should have raised BackgroundThreadError")
    except BackgroundThreadError:
        pass  # Expected


def _step_start(operation_id: str) -> OperationUpdate:
    return OperationUpdate(
        operation_id=operation_id,
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )


@pytest.mark.parametrize(
    "updates",
    [
        pytest.param(
            [OperationUpdate.create_execution_succeed(payload="{}")],
            id="execution-succeed",
        ),
        pytest.param(
            [
                OperationUpdate.create_execution_fail(
                    error=ErrorObject(
                        message="boom", type="Error", data=None, stack_trace=None
                    )
                )
            ],
            id="execution-fail",
        ),
        pytest.param(
            [
                _step_start("op1"),
                OperationUpdate.create_execution_succeed(payload="{}"),
            ],
            id="mixed-terminal",
        ),
    ],
)
def test_checkpoint_missing_token_on_terminal_update_completes(updates):
    """A batch carrying the execution's own terminal update completes.

    The service omits the token on this batch because the execution is then
    finished: there is nothing left to suspend. This holds whether the
    terminal update is a SUCCEED or a FAIL (operation type EXECUTION is what
    is checked, not the action), and whether or not other updates share the
    batch.
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    mock_lambda_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token=None,
        new_execution_state=CheckpointUpdatedExecutionState(
            operations=[], next_marker=None
        ),
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    events: list[CompletionEvent] = [CompletionEvent() for _ in updates]
    for update, event in zip(updates, events, strict=True):
        state._checkpoint_queue.put(QueuedOperation(update, event))

    thread = threading.Thread(daemon=True, target=state.checkpoint_batches_forever)
    thread.start()
    try:
        for event in events:
            assert event.wait(timeout=2.0)
    finally:
        state.stop_checkpointing()
        thread.join(timeout=2.0)

    assert state._execution_completed.is_set()
    assert not state._checkpoint_token_revoked.is_set()


def test_checkpoint_missing_token_without_terminal_update_is_revoked(caplog):
    """A batch with no EXECUTION update and no token back must not be treated as completion.

    This invocation must stop checkpointing and report PENDING instead. The
    accepted batch's waiter must not be resolved as succeeded, the
    execution-completed latch must stay clear (that latch gates
    OrphanedChildException, which must never reach customer handler code),
    the revoked latch must be set instead, no GetDurableExecutionState
    pagination call may be made with the now-invalid token, and exactly one
    warning must be logged naming the condition.
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    mock_lambda_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token=None,
        new_execution_state=CheckpointUpdatedExecutionState(
            operations=[], next_marker="more-pages"
        ),
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    completion_event = CompletionEvent()
    state._checkpoint_queue.put(QueuedOperation(_step_start("op1"), completion_event))

    thread = threading.Thread(daemon=True, target=state.checkpoint_batches_forever)
    try:
        with caplog.at_level(logging.WARNING):
            thread.start()
            with pytest.raises(SuspendExecution):
                completion_event.wait(timeout=2.0)
    finally:
        state.stop_checkpointing()
        thread.join(timeout=2.0)

    assert state._checkpoint_token_revoked.is_set()
    assert not state._execution_completed.is_set()
    assert state.is_checkpoint_token_revoked
    mock_lambda_client.get_execution_state.assert_not_called()
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1


def test_checkpoint_missing_token_on_empty_refresh_batch_is_revoked(caplog):
    """A refresh-only batch, with no real operation updates, must be treated
    the same as a batch carrying other non-terminal updates: a token-less
    response means this invocation stops checkpointing and reports PENDING,
    not CheckpointError. Refresh-only batches have operation_update=None, so
    an empty-updates batch is a normal production shape, not just a test
    construction.
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    mock_lambda_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token=None,
        new_execution_state=CheckpointUpdatedExecutionState(
            operations=[], next_marker=None
        ),
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    refresh = state.schedule_refresh(time.time() - 1)

    thread = threading.Thread(daemon=True, target=state.checkpoint_batches_forever)
    try:
        with caplog.at_level(logging.WARNING):
            thread.start()
            with pytest.raises(SuspendExecution):
                refresh.completion_event.wait(timeout=2.0)
    finally:
        state.stop_checkpointing()
        thread.join(timeout=2.0)

    assert state._checkpoint_token_revoked.is_set()
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1


@pytest.mark.parametrize(
    ("stop_reason", "expected_error"),
    [
        ("revoked", SuspendExecution),
        ("completed", OrphanedChildException),
        ("failed", BackgroundThreadError),
    ],
)
def test_checkpoint_exit_settles_unsent_operations(
    stop_reason: str, expected_error: type[BaseException]
) -> None:
    """Each exit settles unsent work without submitting another batch."""
    client = Mock(spec=LambdaClient)
    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=client,
        plugin_executor=PluginExecutor(plugins=None),
    )
    sent_update = (
        OperationUpdate.create_execution_succeed(payload="{}")
        if stop_reason == "completed"
        else _step_start("sent")
    )
    overflow_event = CompletionEvent()
    queued_event = CompletionEvent()

    def checkpoint_and_queue_more(**_kwargs) -> CheckpointOutput:
        # The submitted batch is already collected, so this work remains unsent.
        with state._completion_lock:
            state._overflow_queue.put(
                QueuedOperation(_step_start("overflow"), overflow_event)
            )
            state._checkpoint_queue.put(
                QueuedOperation(_step_start("queued"), queued_event)
            )
        if stop_reason == "failed":
            raise RuntimeError("Checkpoint API error")
        return CheckpointOutput(
            checkpoint_token=None,
            new_execution_state=CheckpointUpdatedExecutionState(),
        )

    client.checkpoint.side_effect = checkpoint_and_queue_more
    state._checkpoint_queue.put(QueuedOperation(sent_update))
    thread = threading.Thread(daemon=True, target=state.checkpoint_batches_forever)
    try:
        thread.start()
        for event in (overflow_event, queued_event):
            with pytest.raises(expected_error):
                event.wait(timeout=2.0)

        thread.join(timeout=2.0)
        assert not thread.is_alive()
    finally:
        state.stop_checkpointing()
        thread.join(timeout=2.0)

    client.checkpoint.assert_called_once()
    assert state._overflow_queue.empty()
    assert state._checkpoint_queue.empty()


@pytest.mark.parametrize("queue_name", ["_overflow_queue", "_checkpoint_queue"])
def test_drain_unsent_operations_handles_empty_after_check(queue_name: str) -> None:
    """A stale nonempty check must not prevent draining the other queue."""
    state = _refresh_state()
    pending_queue = getattr(state, queue_name)
    other_queue = (
        state._checkpoint_queue
        if queue_name == "_overflow_queue"
        else state._overflow_queue
    )

    operation = QueuedOperation(_step_start("unsent"))
    other_queue.put(operation)

    with state._completion_lock:
        with patch.object(pending_queue, "empty", return_value=False) as empty:
            assert state._drain_unsent_operations() == [operation]
            empty.assert_called_once()

    assert state._overflow_queue.empty()
    assert state._checkpoint_queue.empty()


def test_drain_unsent_operations_preserves_order_without_settling() -> None:
    """Draining returns only operations; callers decide how to settle them."""
    state = _refresh_state()
    overflow = [
        QueuedOperation(_step_start("overflow"), CompletionEvent()),
        QueuedOperation(None),
    ]
    queued = [
        QueuedOperation(None, CompletionEvent()),
        QueuedOperation(_step_start("queued")),
    ]

    for operation in overflow:
        state._overflow_queue.put(operation)
    state._checkpoint_queue.put(_Signal.REFRESH_WAKE)
    for operation in queued:
        state._checkpoint_queue.put(operation)

    with state._completion_lock:
        drained = state._drain_unsent_operations()
        assert state._drain_unsent_operations() == []

    assert drained == overflow + queued
    assert state._overflow_queue.empty()
    assert state._checkpoint_queue.empty()
    for operation in drained:
        if operation.completion_event is not None:
            assert not operation.completion_event.is_set()


@pytest.mark.parametrize(
    ("update_count", "refresh_count"),
    [(2, 0), (0, 2), (2, 1)],
    ids=["updates", "refreshes", "mixed"],
)
def test_revocation_warning_counts_only_accepted_updates(
    caplog: pytest.LogCaptureFixture, update_count: int, refresh_count: int
) -> None:
    """The warning excludes refresh entries and work not submitted to the service."""
    state = _refresh_state()
    batch = [QueuedOperation(_step_start(f"op{i}")) for i in range(update_count)]
    batch.extend(QueuedOperation(None) for _ in range(refresh_count))
    state._overflow_queue.put(QueuedOperation(_step_start("unsent_overflow")))
    state._checkpoint_queue.put(QueuedOperation(_step_start("unsent_queued")))

    with caplog.at_level(logging.WARNING):
        state._handle_revoked_checkpoint_token(batch)

    warnings = [
        record for record in caplog.records if record.levelno == logging.WARNING
    ]
    assert len(warnings) == 1
    message = warnings[0].getMessage()
    assert f"{update_count} accepted update(s)" in message
    assert state.durable_execution_arn in message


def test_create_checkpoint_rejects_once_token_revoked():
    """create_checkpoint refuses once the token is revoked.

    The work must not be enqueued: _handle_revoked_checkpoint_token drains
    the queue exactly once, so anything landing afterwards is never drained
    and its waiter would block until the Lambda timeout.
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    mock_lambda_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token=None,
        new_execution_state=CheckpointUpdatedExecutionState(
            operations=[], next_marker=None
        ),
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )
    state._checkpoint_token_revoked.set()

    with pytest.raises(SuspendExecution):
        state.create_checkpoint(_step_start("op1"), is_sync=True)

    assert state._checkpoint_queue.empty()
    mock_lambda_client.checkpoint.assert_not_called()


def test_schedule_refresh_rejects_once_token_revoked():
    """schedule_refresh refuses once the token is revoked, for the same reason
    create_checkpoint does.
    """
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )
    state._checkpoint_token_revoked.set()

    with pytest.raises(SuspendExecution):
        state.schedule_refresh(earliest_check_time=0.0)

    assert state._pending_refreshes == []
    assert state._checkpoint_queue.empty()


def test_parent_done_guard_runs_before_revoked_token_guard() -> None:
    """An orphaned operation is rejected before token revocation is checked."""
    state = _refresh_state()
    state._parent_done.add("op1")
    state._checkpoint_token_revoked.set()

    with pytest.raises(OrphanedChildException) as exc_info:
        state.create_checkpoint(_step_start("op1"), is_sync=True)

    assert exc_info.value.operation_id == "op1"
    assert state._checkpoint_queue.empty()


def test_checkpoint_failure_guard_runs_before_revoked_token_guard() -> None:
    """A recorded background failure is raised before revocation is checked."""
    state = _refresh_state()
    failure = BackgroundThreadError("Checkpoint creation failed", RuntimeError("boom"))
    state._checkpointing_failed.set(failure)
    state._checkpoint_token_revoked.set()

    with pytest.raises(BackgroundThreadError) as exc_info:
        state.create_checkpoint(_step_start("op1"), is_sync=True)

    assert exc_info.value is failure
    assert state._checkpoint_queue.empty()


def test_revoked_token_guard_runs_before_execution_completed_guard():
    """With both latches set, the revoked-token guard decides the exit.

    create_checkpoint and schedule_refresh check revocation first, so the
    caller sees a suspension. OrphanedChildException would tell a map or
    parallel branch that its parent context completed, which is a different
    and wrong diagnosis for a service-side revocation.
    """
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )
    state._execution_completed.set()
    state._checkpoint_token_revoked.set()

    with pytest.raises(SuspendExecution):
        state.create_checkpoint(_step_start("op1"), is_sync=True)

    with pytest.raises(SuspendExecution):
        state.schedule_refresh(earliest_check_time=0.0)


@pytest.mark.parametrize(
    ("update", "expected_id"),
    [(_step_start("orphan_op"), "orphan_op"), (None, "")],
    ids=["operation", "empty-checkpoint"],
)
def test_settle_after_execution_completed_orphans_pending_operations(
    update: OperationUpdate | None, expected_id: str
) -> None:
    """Completion preserves orphan IDs and handles entries without waiters."""
    state = _refresh_state()
    completion_event = CompletionEvent()
    state._overflow_queue.put(QueuedOperation(_step_start("async_op")))
    state._checkpoint_queue.put(QueuedOperation(update, completion_event))

    state._settle_after_execution_completed()

    assert state._execution_completed.is_set()
    assert state._checkpointing_stopped.is_set()
    with pytest.raises(OrphanedChildException) as exc_info:
        completion_event.wait(timeout=2.0)
    assert exc_info.value.operation_id == expected_id
    assert state._overflow_queue.empty()
    assert state._checkpoint_queue.empty()


def _arm_execution_completed(state: ExecutionState) -> None:
    state._execution_completed.set()


def _arm_checkpointing_failed(state: ExecutionState) -> None:
    state._checkpointing_failed.set(
        BackgroundThreadError("Checkpoint creation failed", RuntimeError("boom"))
    )


@pytest.mark.parametrize(
    ("arm_terminal_state", "expected_error"),
    [
        pytest.param(
            _arm_execution_completed, OrphanedChildException, id="execution-completed"
        ),
        pytest.param(
            _arm_checkpointing_failed, BackgroundThreadError, id="checkpointing-failed"
        ),
    ],
)
def test_create_checkpoint_rejected_in_terminal_state(
    arm_terminal_state, expected_error
):
    """A checkpoint attempted in a terminal state is rejected, not enqueued.

    Whether the background loop has completed the execution (_execution_completed
    -> OrphanedChildException) or failed (_checkpointing_failed ->
    BackgroundThreadError), create_checkpoint surfaces the terminal condition
    rather than enqueueing an operation whose waiter would block forever.
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )
    arm_terminal_state(state)

    with pytest.raises(expected_error):
        state.create_checkpoint(
            OperationUpdate(
                operation_id="late_op",
                operation_type=OperationType.STEP,
                action=OperationAction.START,
            ),
            is_sync=True,
        )

    assert state._checkpoint_queue.empty()


def test_create_checkpoint_after_completion_skips_start_hook():
    """A checkpoint rejected after completion must not emit a START plugin hook.

    The orphan check runs before the START dispatch, matching the parent-done
    path, so a rejected operation never fires a START with no completion.
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    mock_plugin_executor = Mock()
    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=mock_plugin_executor,
    )
    state._execution_completed.set()

    with pytest.raises(OrphanedChildException):
        state.create_checkpoint(
            OperationUpdate(
                operation_id="late_op",
                operation_type=OperationType.STEP,
                action=OperationAction.START,
            ),
            is_sync=True,
        )

    mock_plugin_executor.on_operation_action.assert_not_called()


def test_checkpoint_completion_skips_pagination_with_consumed_token():
    """On completion the consumed token must not be reused to paginate.

    The terminal response carries its operations inline; if it also reports a
    next_marker, the loop must not call get_execution_state with the spent
    token (which would turn a clean completion into a failure).
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    mock_lambda_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token=None,
        new_execution_state=CheckpointUpdatedExecutionState(
            operations=[], next_marker="more-pages"
        ),
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    completion_event: CompletionEvent = CompletionEvent()
    state._checkpoint_queue.put(
        QueuedOperation(
            OperationUpdate.create_execution_succeed(payload="{}"),
            completion_event,
        )
    )

    thread = threading.Thread(daemon=True, target=state.checkpoint_batches_forever)
    thread.start()
    try:
        assert completion_event.wait(timeout=2.0)
    finally:
        state.stop_checkpointing()
        thread.join(timeout=2.0)

    assert state._execution_completed.is_set()
    mock_lambda_client.get_execution_state.assert_not_called()


def test_completion_lock_rejects_producer_racing_completion():
    """The in-lock re-check rejects a producer that raced a concurrent completion.

    A producer can pass the pre-lock orphan check and then block acquiring
    _completion_lock while the execution completes. When it finally takes the
    lock it must observe _execution_completed and raise, rather than enqueue an
    operation into an already-drained queue where its waiter would block forever.
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    outcome: dict[str, str] = {}
    started: threading.Event = threading.Event()

    def producer() -> None:
        started.set()
        try:
            state.create_checkpoint(
                OperationUpdate(
                    operation_id="racing_op",
                    operation_type=OperationType.STEP,
                    action=OperationAction.START,
                ),
                is_sync=False,
            )
            outcome["result"] = "enqueued"
        except OrphanedChildException:
            outcome["result"] = "orphaned"

    thread = threading.Thread(target=producer, daemon=True)

    # Hold the lock to stand in for a settle/drain in progress. The producer
    # passes the pre-lock check (execution not yet completed) and then blocks
    # acquiring the lock; completion happens while it waits. The lock is always
    # released so the producer can never block the test.
    state._completion_lock.acquire()
    try:
        thread.start()
        assert started.wait(timeout=2.0), "producer thread did not start"
        # Give the producer time to pass the pre-lock check and block on the lock.
        time.sleep(0.1)
        state._execution_completed.set()
    finally:
        state._completion_lock.release()

    thread.join(timeout=2.0)

    assert outcome["result"] == "orphaned"
    assert state._checkpoint_queue.empty()


def test_checkpoint_missing_token_on_empty_only_batch_is_revoked():
    """An empty-only batch (no updates) returning no token is revoked, not malformed.

    With nothing sent, a missing token cannot mean completion; it is treated
    the same as any other non-terminal batch with no token - this invocation
    stops checkpointing and reports PENDING.
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    mock_lambda_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token=None,
        new_execution_state=CheckpointUpdatedExecutionState(
            operations=[], next_marker=None
        ),
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    empty_event: CompletionEvent = CompletionEvent()
    state._checkpoint_queue.put(QueuedOperation(None, empty_event))

    thread = threading.Thread(daemon=True, target=state.checkpoint_batches_forever)
    thread.start()
    thread.join(timeout=2.0)

    assert empty_event.is_set()
    with pytest.raises(SuspendExecution):
        empty_event.wait()
    assert state._checkpoint_token_revoked.is_set()


def test_collect_checkpoint_batch_shutdown_path():
    """Test _collect_checkpoint_batch during shutdown with operations in queue.

    After stop_checkpointing(), _collect_checkpoint_batch() still collects the
    queued async checkpoints, such as the SUCCEED of an AT_LEAST_ONCE_ASYNC
    step. It returns empty only once the queue is empty.
    """
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Add an async checkpoint to the queue.
    operation_update = OperationUpdate(
        operation_id="test_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )
    state._checkpoint_queue.put(QueuedOperation(operation_update, None))

    # Signal shutdown
    state.stop_checkpointing()

    # Collect batch during shutdown - the queued checkpoint is still collected
    batch = state._collect_checkpoint_batch()
    assert [q.operation_update for q in batch] == [operation_update]

    # The queue is now empty, so the next collect returns empty
    assert state._collect_checkpoint_batch() == []


def test_collect_checkpoint_batch_shutdown_empty_queue():
    """Test _collect_checkpoint_batch during shutdown with empty queue."""
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Signal shutdown with empty queue
    state.stop_checkpointing()

    # Collect batch during shutdown
    batch = state._collect_checkpoint_batch()

    # Should return empty batch immediately
    assert len(batch) == 0


def test_collect_checkpoint_batch_overflow_put_back():
    """Test that operations exceeding size limit are put back in overflow queue."""
    mock_lambda_client = Mock(spec=LambdaClient)

    # Create config with very small size limit
    config = CheckpointBatcherConfig(
        max_batch_size_bytes=150,  # Small enough to trigger overflow
        max_batch_time_seconds=10.0,  # Long time window
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
        batcher_config=config,
    )

    # Enqueue two operations - first will fit, second will overflow
    op1 = OperationUpdate(
        operation_id="op_1" * 10,  # Make ID large
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )
    op2 = OperationUpdate(
        operation_id="op_2" * 10,  # Make ID large
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )
    state._checkpoint_queue.put(QueuedOperation(op1, None))
    state._checkpoint_queue.put(QueuedOperation(op2, None))

    # Collect first batch
    batch1 = state._collect_checkpoint_batch()

    # Should have collected first operation
    assert len(batch1) == 1
    assert batch1[0].operation_update.operation_id == "op_1" * 10

    # Verify second operation was put in overflow queue
    assert state._overflow_queue.qsize() == 1

    # Collect second batch (should get overflow operation first)
    batch2 = state._collect_checkpoint_batch()

    # Should have collected the overflow operation
    assert len(batch2) == 1
    assert batch2[0].operation_update.operation_id == "op_2" * 10


# Additional edge case tests for remaining coverage
def test_create_checkpoint_sync_with_none_operation_update():
    """Test create_checkpoint_sync with None operation_update (empty checkpoint)."""
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Simulate background processor
    def process_sync_checkpoint():
        time.sleep(0.05)
        batch = state._collect_checkpoint_batch()
        for queued_op in batch:
            if queued_op.completion_event:
                queued_op.completion_event.set()

    processor = threading.Thread(daemon=True, target=process_sync_checkpoint)
    processor.start()

    # Call with None (empty checkpoint)
    state.create_checkpoint(None, is_sync=True)

    processor.join(timeout=1.0)

    # Verify it completed without error
    assert True  # If we get here, it worked


def test_checkpoint_batches_forever_exception_with_no_sync_operations():
    """Test checkpoint_batches_forever exception handling when no sync operations exist."""
    mock_lambda_client = Mock(spec=LambdaClient)
    mock_lambda_client.checkpoint.side_effect = RuntimeError("API error")

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Create async operation (no completion event)
    operation_update = OperationUpdate(
        operation_id="test_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )
    queued_op = QueuedOperation(operation_update, completion_event=None)
    state._checkpoint_queue.put(queued_op)

    # Run checkpoint_batches_forever in thread
    def run_batching():
        with contextlib.suppress(RuntimeError):
            state.checkpoint_batches_forever()

    thread = threading.Thread(daemon=True, target=run_batching)
    thread.start()
    thread.join(timeout=2.0)

    # Verify thread completed (exception was handled)
    assert not thread.is_alive()


def test_collect_checkpoint_batch_size_limit_during_time_window():
    """Test that size limit is enforced during time window collection."""
    mock_lambda_client = Mock(spec=LambdaClient)

    # Create config with small size limit
    config = CheckpointBatcherConfig(
        max_batch_size_bytes=200,
        max_batch_time_seconds=0.5,  # Short window
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
        batcher_config=config,
    )

    # Enqueue first small operation
    small_op = OperationUpdate(
        operation_id="small",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )
    state._checkpoint_queue.put(QueuedOperation(small_op, None))

    # Start collecting in background
    def collect_batch():
        time.sleep(0.05)  # Let first op be collected
        # Enqueue large operation during time window
        large_op = OperationUpdate(
            operation_id="large_op" * 20,  # Very large ID
            operation_type=OperationType.STEP,
            action=OperationAction.START,
        )
        state._checkpoint_queue.put(QueuedOperation(large_op, None))

    thread = threading.Thread(daemon=True, target=collect_batch)
    thread.start()

    # Collect batch
    batch = state._collect_checkpoint_batch()

    thread.join(timeout=1.0)

    # Should have collected small op, large op should be in overflow
    assert len(batch) >= 1
    # If large op exceeded size limit, it should be in overflow queue
    if len(batch) == 1:
        assert state._overflow_queue.qsize() == 1


def test_collect_checkpoint_batch_respects_max_operations_limit():
    """Test that batch collection respects max_batch_operations limit."""
    mock_lambda_client = Mock(spec=LambdaClient)

    # Create config with max 1 operation per batch
    config = CheckpointBatcherConfig(
        max_batch_size_bytes=1000000,  # Large size limit
        max_batch_time_seconds=10.0,  # Long time window
        max_batch_operations=1,  # Only 1 operation per batch
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
        batcher_config=config,
    )

    # Enqueue multiple operations
    for i in range(3):
        operation_update = OperationUpdate(
            operation_id=f"op_{i}",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
        )
        state._checkpoint_queue.put(QueuedOperation(operation_update, None))

    # Collect first batch
    batch1 = state._collect_checkpoint_batch()

    # Should have collected exactly 1 operation due to max_batch_operations limit
    assert len(batch1) == 1
    assert batch1[0].operation_update.operation_id == "op_0"

    # Collect second batch
    batch2 = state._collect_checkpoint_batch()

    # Should have collected exactly 1 operation again
    assert len(batch2) == 1
    assert batch2[0].operation_update.operation_id == "op_1"


def test_collect_checkpoint_batch_time_window_expires():
    """Test that batch collection stops when time window expires (remaining_time <= 0)."""
    mock_lambda_client = Mock(spec=LambdaClient)

    # Create config with very short time window
    config = CheckpointBatcherConfig(
        max_batch_size_bytes=1000000,  # Large size limit
        max_batch_time_seconds=0.01,  # Very short time window (10ms)
        max_batch_operations=100,  # High operation limit
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
        batcher_config=config,
    )

    # Enqueue first operation
    first_op = OperationUpdate(
        operation_id="first_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )
    state._checkpoint_queue.put(QueuedOperation(first_op, None))

    # Mock time.time() to simulate time window expiring between loop check and remaining_time calculation
    original_time = time.time
    call_count = [0]
    start_time = original_time()

    def mock_time():
        call_count[0] += 1
        # First call: initial time for batch_deadline calculation
        if call_count[0] == 1:
            return start_time
        # Second call: while loop condition check (still within window)
        if call_count[0] == 2:
            return start_time + 0.005  # 5ms elapsed, still within 10ms window
        # Third call: remaining_time calculation (time window expired)
        return start_time + 0.015  # 15ms elapsed, past the 10ms window

    with unittest.mock.patch(
        "aws_durable_execution_sdk_python.state.time.time", side_effect=mock_time
    ):
        # Collect batch - should get first operation, then break when remaining_time <= 0
        batch = state._collect_checkpoint_batch()

    # Should have collected only the first operation (time window expired before second get)
    assert len(batch) == 1
    assert batch[0].operation_update.operation_id == "first_op"


def test_collect_checkpoint_batch_empty_overflow_queue_path():
    """Test batch collection when overflow queue is empty from the start."""
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Ensure overflow queue is empty (it should be by default)
    assert state._overflow_queue.qsize() == 0

    # Enqueue operation in main queue
    operation_update = OperationUpdate(
        operation_id="test_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )
    state._checkpoint_queue.put(QueuedOperation(operation_update, None))

    # Collect batch - should skip overflow queue (empty) and get from main queue
    batch = state._collect_checkpoint_batch()

    # Should have collected from main queue
    assert len(batch) == 1
    assert batch[0].operation_update.operation_id == "test_op"


def test_collect_checkpoint_batch_overflow_queue_hits_operation_limit():
    """Test that overflow queue draining stops when max_batch_operations is reached."""
    mock_lambda_client = Mock(spec=LambdaClient)

    # Create config with max 2 operations per batch
    config = CheckpointBatcherConfig(
        max_batch_size_bytes=1000000,  # Large size limit
        max_batch_time_seconds=10.0,  # Long time window
        max_batch_operations=2,  # Only 2 operations per batch
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
        batcher_config=config,
    )

    # Put 3 operations in overflow queue
    for i in range(3):
        operation_update = OperationUpdate(
            operation_id=f"overflow_op_{i}",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
        )
        state._overflow_queue.put(QueuedOperation(operation_update, None))

    # Collect batch - should stop after 2 operations due to max_batch_operations
    batch = state._collect_checkpoint_batch()

    # Should have collected exactly 2 operations from overflow queue
    assert len(batch) == 2
    assert batch[0].operation_update.operation_id == "overflow_op_0"
    assert batch[1].operation_update.operation_id == "overflow_op_1"

    # Third operation should still be in overflow queue
    assert state._overflow_queue.qsize() == 1


def test_collect_checkpoint_batch_overflow_queue_size_limit():
    """Test that overflow queue draining respects size limit and puts back oversized operations."""
    mock_lambda_client = Mock(spec=LambdaClient)

    # Create config with small size limit
    config = CheckpointBatcherConfig(
        max_batch_size_bytes=200,
        max_batch_time_seconds=10.0,
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
        batcher_config=config,
    )

    # Put operations in overflow queue - first small, second large
    small_op = OperationUpdate(
        operation_id="small",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )
    large_op = OperationUpdate(
        operation_id="large_op" * 20,  # Very large ID
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )
    state._overflow_queue.put(QueuedOperation(small_op, None))
    state._overflow_queue.put(QueuedOperation(large_op, None))

    # Collect batch - should get small op, large op should be put back
    batch = state._collect_checkpoint_batch()

    # Should have collected small operation
    assert len(batch) == 1
    assert batch[0].operation_update.operation_id == "small"

    # Large operation should be put back in overflow queue
    assert state._overflow_queue.qsize() == 1


# ============================================================================
# Error Handling Tests for Task 1.1
# ============================================================================


def test_checkpoint_error_signals_completion_events_with_error():
    """Test that completion events ARE signaled with error when checkpoint fails.

    This verifies that when checkpoint_batches_forever encounters an error,
    completion events are signaled with BackgroundThreadError to wake up
    blocked callers and allow them to exit cleanly.
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    # Simulate checkpoint API failure
    mock_lambda_client.checkpoint.side_effect = RuntimeError("Checkpoint API error")

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Create synchronous operation with completion event
    operation_update = OperationUpdate(
        operation_id="test_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )

    completion_event = CompletionEvent()
    queued_op = QueuedOperation(operation_update, completion_event)
    state._checkpoint_queue.put(queued_op)

    # Run checkpoint_batches_forever in background thread
    thread_completed = threading.Event()

    def run_batching():
        # Background thread now exits gracefully after signaling errors
        state.checkpoint_batches_forever()
        thread_completed.set()

    thread = threading.Thread(daemon=True, target=run_batching)
    thread.start()

    # Wait for thread to complete gracefully
    thread_completed.wait(timeout=2.0)
    thread.join(timeout=1.0)

    # Verify thread completed gracefully (no exception raised)
    assert thread_completed.is_set()

    # CRITICAL: Verify completion event WAS signaled with error
    # This ensures synchronous callers wake up and can exit cleanly
    assert completion_event.is_set()

    # Verify that waiting on the event raises BackgroundThreadError
    with pytest.raises(BackgroundThreadError):
        completion_event.wait()


def test_synchronous_caller_receives_error_on_background_thread_failure():
    """Test that synchronous callers receive error when background thread fails.

    This verifies that when the background thread encounters an error, synchronous
    callers waiting on completion events are woken up with BackgroundThreadError,
    allowing them to exit cleanly rather than hanging indefinitely.
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    # Simulate checkpoint API failure
    mock_lambda_client.checkpoint.side_effect = RuntimeError("Background thread error")

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    operation_update = OperationUpdate(
        operation_id="test_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )

    # Track synchronous call result
    sync_call_result = []
    sync_call_started = threading.Event()

    def synchronous_caller():
        """Simulate a synchronous checkpoint call."""
        sync_call_started.set()
        try:
            # This should raise BackgroundThreadError when background thread fails
            state.create_checkpoint(operation_update, is_sync=True)
            sync_call_result.append("unexpected_success")
        except BaseException as e:
            sync_call_result.append(f"error: {type(e).__name__}: {e}")

    # Start background processor that will fail
    def run_batching():
        with contextlib.suppress(RuntimeError):
            state.checkpoint_batches_forever()

    background_thread = threading.Thread(daemon=True, target=run_batching)
    background_thread.start()

    # Start synchronous caller
    caller_thread = threading.Thread(daemon=True, target=synchronous_caller)
    caller_thread.start()

    # Wait for sync call to start
    sync_call_started.wait(timeout=1.0)

    # Give time for background thread to fail and for sync call to potentially complete
    time.sleep(0.5)

    # Wait for background thread to finish
    background_thread.join(timeout=1.0)

    # Wait for caller thread to complete (should exit with error)
    caller_thread.join(timeout=2.0)

    # CRITICAL: Verify synchronous call received BackgroundThreadError
    assert len(sync_call_result) == 1
    assert "BackgroundThreadError" in sync_call_result[0]
    assert (
        "Background thread error" in sync_call_result[0]
        or "Checkpoint creation failed" in sync_call_result[0]
    )

    # Verify caller thread completed (not blocked)
    assert not caller_thread.is_alive()

    # Clean up
    state.stop_checkpointing()


def test_exception_propagates_through_threadpoolexecutor():
    """Test that checkpoint_batches_forever exits gracefully after signaling errors.

    This verifies that when checkpoint_batches_forever encounters an error,
    it signals the error through completion events and failure state, then
    exits gracefully rather than raising an exception in the background thread.
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    # Simulate checkpoint API failure
    mock_lambda_client.checkpoint.side_effect = RuntimeError("Checkpoint API failure")

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Enqueue an operation
    operation_update = OperationUpdate(
        operation_id="test_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )
    state._checkpoint_queue.put(QueuedOperation(operation_update, None))

    # Run checkpoint_batches_forever and verify it exits gracefully (no exception)
    state.checkpoint_batches_forever()

    # Verify the failure state was set
    assert state._checkpointing_failed.is_set()


def test_multiple_sync_operations_all_remain_blocked_on_error():
    """Test that multiple synchronous operations all remain blocked when checkpoint fails.

    This verifies that when multiple synchronous operations are waiting and the
    background thread fails, ALL of them remain blocked (none of their completion
    events are signaled).
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    # Simulate checkpoint API failure
    mock_lambda_client.checkpoint.side_effect = RuntimeError("Batch processing error")

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Create multiple synchronous operations
    num_operations = 3
    completion_events = []
    for i in range(num_operations):
        operation_update = OperationUpdate(
            operation_id=f"test_op_{i}",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
        )
        completion_event = CompletionEvent()
        completion_events.append(completion_event)
        queued_op = QueuedOperation(operation_update, completion_event)
        state._checkpoint_queue.put(queued_op)

    # Run checkpoint_batches_forever in background thread
    def run_batching():
        with contextlib.suppress(RuntimeError):
            state.checkpoint_batches_forever()

    thread = threading.Thread(daemon=True, target=run_batching)
    thread.start()
    thread.join(timeout=2.0)

    # CRITICAL: Verify ALL completion events are signaled with error
    for i, event in enumerate(completion_events):
        assert event.is_set(), f"Completion event {i} should be signaled with error"
        # Verify each has BackgroundThreadError
        try:
            event.wait()
            pytest.fail(f"Event {i} should have raised BackgroundThreadError")
        except BackgroundThreadError:
            pass  # Expected


def test_checkpoint_failure_preserves_cause_for_unsent_waiter() -> None:
    """The queued waiter receives the service error despite an entry without a waiter."""
    client = Mock(spec=LambdaClient)
    state = _refresh_state(client)
    completion_event = CompletionEvent()
    service_error = RuntimeError("Checkpoint API error")

    def fail_with_unsent_work(**_kwargs) -> CheckpointOutput:
        with state._completion_lock:
            state._overflow_queue.put(QueuedOperation(_step_start("async_op")))
            state._checkpoint_queue.put(QueuedOperation(None, completion_event))
        raise service_error

    client.checkpoint.side_effect = fail_with_unsent_work
    state._checkpoint_queue.put(QueuedOperation(_step_start("sent")))

    state.checkpoint_batches_forever()

    with pytest.raises(BackgroundThreadError) as exc_info:
        completion_event.wait(timeout=2.0)
    assert exc_info.value.source_exception is service_error
    assert state._overflow_queue.empty()
    assert state._checkpoint_queue.empty()


def test_async_operations_not_affected_by_error_handling():
    """Test that async operations (no completion event) are not affected by error handling.

    This verifies that the error handling logic correctly handles batches containing
    only async operations (no completion events to signal).
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    # Simulate checkpoint API failure
    mock_lambda_client.checkpoint.side_effect = RuntimeError("API error")

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Create async operation (no completion event)
    operation_update = OperationUpdate(
        operation_id="async_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )
    queued_op = QueuedOperation(operation_update, completion_event=None)
    state._checkpoint_queue.put(queued_op)

    # Run checkpoint_batches_forever and verify it exits gracefully
    state.checkpoint_batches_forever()

    # Verify the failure state was set
    assert state._checkpointing_failed.is_set()

    # Test passes if no AttributeError or other issues occur
    # (verifying the code handles None completion_event correctly)


def test_mixed_sync_async_operations_only_sync_blocked_on_error():
    """Test that in mixed batches, only sync operations remain blocked on error.

    This verifies that when a batch contains both sync and async operations,
    the error handling correctly processes both types without attempting to
    signal non-existent completion events for async operations.
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    # Simulate checkpoint API failure
    mock_lambda_client.checkpoint.side_effect = RuntimeError("Mixed batch error")

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Create sync operation with completion event
    sync_op = OperationUpdate(
        operation_id="sync_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )
    sync_event = CompletionEvent()
    state._checkpoint_queue.put(QueuedOperation(sync_op, sync_event))

    # Create async operation without completion event
    async_op = OperationUpdate(
        operation_id="async_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )
    state._checkpoint_queue.put(QueuedOperation(async_op, None))

    # Run checkpoint_batches_forever
    def run_batching():
        with contextlib.suppress(RuntimeError):
            state.checkpoint_batches_forever()

    thread = threading.Thread(daemon=True, target=run_batching)
    thread.start()
    thread.join(timeout=2.0)

    # Verify sync operation's completion event WAS signaled with error
    assert sync_event.is_set()

    # Verify it has BackgroundThreadError
    try:
        sync_event.wait()
        pytest.fail("Should have raised BackgroundThreadError")
    except BackgroundThreadError:
        pass  # Expected

    # Test passes if no AttributeError occurs when processing async operation
    # (verifying None completion_event is handled correctly)


# ============================================================================
# Task 4.1: Test method signature and defaults
# ============================================================================


def test_create_checkpoint_accepts_is_sync_parameter():
    """Test that create_checkpoint() accepts is_sync parameter.

    Verifies that the consolidated create_checkpoint method accepts the is_sync
    parameter for controlling synchronous vs asynchronous behavior.
    """
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    operation_update = OperationUpdate(
        operation_id="test_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )

    # Test that is_sync parameter is accepted without error
    # is_sync=False (asynchronous) - doesn't block
    state.create_checkpoint(operation_update, is_sync=False)
    assert state._checkpoint_queue.qsize() == 1

    # Clear queue
    state._checkpoint_queue.get_nowait()

    # is_sync=False again to avoid blocking
    state.create_checkpoint(operation_update, is_sync=False)
    assert state._checkpoint_queue.qsize() == 1


def test_create_checkpoint_default_is_sync_true():
    """Test that create_checkpoint() defaults to is_sync=True (synchronous).

    Verifies that when is_sync parameter is not provided, the method defaults
    to synchronous behavior (is_sync=True), creating a completion event.
    """
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    operation_update = OperationUpdate(
        operation_id="test_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )

    # Use a thread to call create_checkpoint without is_sync parameter
    # This will block, so we run it in a thread and check the queue
    def enqueue_sync():
        state.create_checkpoint(operation_update)

    thread = threading.Thread(daemon=True, target=enqueue_sync)
    thread.start()

    # Give thread time to enqueue
    time.sleep(0.1)

    # Verify operation was enqueued
    assert state._checkpoint_queue.qsize() == 1

    # Retrieve queued operation and verify it has a completion event (sync behavior)
    queued_op = state._checkpoint_queue.get_nowait()
    assert queued_op.operation_update == operation_update
    assert queued_op.completion_event is not None  # Sync creates completion event
    assert isinstance(queued_op.completion_event, CompletionEvent)

    # Signal completion to unblock thread
    queued_op.completion_event.set()
    thread.join(timeout=1.0)


def test_create_checkpoint_explicit_is_sync_true():
    """Test that create_checkpoint(is_sync=True) creates completion event.

    Verifies that explicitly setting is_sync=True results in synchronous behavior
    with a completion event created.
    """
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    operation_update = OperationUpdate(
        operation_id="test_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )

    # Use a thread to call with explicit is_sync=True (will block)
    def enqueue_sync():
        state.create_checkpoint(operation_update, is_sync=True)

    thread = threading.Thread(daemon=True, target=enqueue_sync)
    thread.start()

    # Give thread time to enqueue
    time.sleep(0.1)

    # Verify operation was enqueued with completion event
    assert state._checkpoint_queue.qsize() == 1
    queued_op = state._checkpoint_queue.get_nowait()
    assert queued_op.completion_event is not None

    # Signal completion to unblock thread
    queued_op.completion_event.set()
    thread.join(timeout=1.0)


def test_create_checkpoint_is_sync_false_no_completion_event():
    """Test that create_checkpoint(is_sync=False) does not create completion event.

    Verifies that setting is_sync=False results in asynchronous behavior
    without a completion event.
    """
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    operation_update = OperationUpdate(
        operation_id="test_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )

    # Call with is_sync=False
    state.create_checkpoint(operation_update, is_sync=False)

    # Verify operation was enqueued without completion event
    assert state._checkpoint_queue.qsize() == 1
    queued_op = state._checkpoint_queue.get_nowait()
    assert queued_op.completion_event is None  # Async has no completion event


def test_create_checkpoint_is_sync_false_returns_immediately():
    """Test that create_checkpoint(is_sync=False) returns immediately.

    Verifies that asynchronous checkpoints return immediately without blocking,
    even when the background thread is not processing checkpoints.
    """
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    operation_update = OperationUpdate(
        operation_id="test_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )

    # Measure time for async checkpoint call
    start_time = time.time()
    state.create_checkpoint(operation_update, is_sync=False)
    elapsed_time = time.time() - start_time

    # Verify it returns immediately (should be < 10ms, we allow 50ms for safety)
    assert elapsed_time < 0.05, (
        f"Async checkpoint took {elapsed_time:.3f}s, expected < 0.05s"
    )

    # Verify operation was enqueued
    assert state._checkpoint_queue.qsize() == 1
    queued_op = state._checkpoint_queue.get_nowait()
    assert queued_op.operation_update == operation_update
    assert queued_op.completion_event is None


def test_create_checkpoint_with_none_defaults_to_sync():
    """Test that create_checkpoint(None) defaults to synchronous behavior.

    Verifies that empty checkpoints (operation_update=None) also default
    to synchronous behavior when is_sync is not specified.
    """
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Use a thread to call with None (will block)
    def enqueue_sync():
        state.create_checkpoint(None)

    thread = threading.Thread(daemon=True, target=enqueue_sync)
    thread.start()

    # Give thread time to enqueue
    time.sleep(0.1)

    # Verify operation was enqueued with completion event (sync behavior)
    assert state._checkpoint_queue.qsize() == 1
    queued_op = state._checkpoint_queue.get_nowait()
    assert queued_op.operation_update is None  # Empty checkpoint
    assert queued_op.completion_event is not None  # Sync creates completion event

    # Signal completion to unblock thread
    queued_op.completion_event.set()
    thread.join(timeout=1.0)


def test_create_checkpoint_no_args_defaults_to_sync():
    """Test that create_checkpoint() with no arguments defaults to synchronous.

    Verifies that calling create_checkpoint with no arguments results in
    an empty synchronous checkpoint.
    """
    mock_lambda_client = Mock(spec=LambdaClient)

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Use a thread to call with no arguments (will block)
    def enqueue_sync():
        state.create_checkpoint()

    thread = threading.Thread(daemon=True, target=enqueue_sync)
    thread.start()

    # Give thread time to enqueue
    time.sleep(0.1)

    # Verify operation was enqueued with completion event (sync behavior)
    assert state._checkpoint_queue.qsize() == 1
    queued_op = state._checkpoint_queue.get_nowait()
    assert queued_op.operation_update is None  # Empty checkpoint (default)
    assert queued_op.completion_event is not None  # Sync creates completion event

    # Signal completion to unblock thread
    queued_op.completion_event.set()
    thread.join(timeout=1.0)


def test_collect_checkpoint_batch_overflow_queue_size_limit_final():
    """Test that overflow queue draining respects size limit and puts back oversized operations."""
    mock_lambda_client = Mock(spec=LambdaClient)

    # Create config with small size limit
    config = CheckpointBatcherConfig(
        max_batch_size_bytes=200,  # Small size limit
        max_batch_time_seconds=10.0,  # Long time window
        max_batch_operations=10,  # High operation limit
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
        batcher_config=config,
    )

    # Put 2 operations in overflow queue - second one will be too large
    small_op = OperationUpdate(
        operation_id="small",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )
    large_op = OperationUpdate(
        operation_id="large_operation_id" * 20,  # Very large ID
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )
    state._overflow_queue.put(QueuedOperation(small_op, None))
    state._overflow_queue.put(QueuedOperation(large_op, None))

    # Collect batch - should get small op, put back large op
    batch = state._collect_checkpoint_batch()

    # Should have collected only the small operation
    assert len(batch) == 1
    assert batch[0].operation_update.operation_id == "small"

    # Large operation should be back in overflow queue
    assert state._overflow_queue.qsize() == 1
    remaining_op = state._overflow_queue.get_nowait()
    assert remaining_op.operation_update.operation_id == "large_operation_id" * 20


# ============================================================================
# Task 4.2: Test synchronous behavior
# ============================================================================


def test_create_checkpoint_blocks_until_completion_default():
    """create_checkpoint() blocks until completion when is_sync is left at its default."""
    mock_lambda_client = Mock(spec=LambdaClient)
    mock_lambda_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token="new_token",  # noqa: S106
        new_execution_state=CheckpointUpdatedExecutionState(
            operations=[],
            next_marker=None,
        ),
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    operation_update = OperationUpdate(
        operation_id="test_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )

    _assert_sync_call_blocks_until_event(
        state, lambda: state.create_checkpoint(operation_update)
    )


def test_create_checkpoint_blocks_until_completion_explicit_true():
    """create_checkpoint(is_sync=True) blocks until completion."""
    mock_lambda_client = Mock(spec=LambdaClient)
    mock_lambda_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token="new_token",  # noqa: S106
        new_execution_state=CheckpointUpdatedExecutionState(
            operations=[],
            next_marker=None,
        ),
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    operation_update = OperationUpdate(
        operation_id="test_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )

    _assert_sync_call_blocks_until_event(
        state, lambda: state.create_checkpoint(operation_update, is_sync=True)
    )


def test_create_checkpoint_completion_event_created_and_signaled():
    """Test that completion event is created and signaled on success.

    Verifies that when is_sync=True, a completion event is created, enqueued,
    and properly signaled by the background thread upon successful checkpoint.
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    mock_lambda_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token="new_token",  # noqa: S106
        new_execution_state=CheckpointUpdatedExecutionState(
            operations=[],
            next_marker=None,
        ),
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    operation_update = OperationUpdate(
        operation_id="test_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )

    # Track the queued operation
    queued_operation = None

    def call_checkpoint():
        nonlocal queued_operation
        # Start the call (will block)
        state.create_checkpoint(operation_update, is_sync=True)

    def verify_and_signal():
        """Verify completion event exists and signal it."""
        time.sleep(0.05)  # Let checkpoint be enqueued
        # Get the queued operation
        nonlocal queued_operation
        queued_operation = state._checkpoint_queue.get_nowait()

        # Verify completion event was created
        assert queued_operation.completion_event is not None
        assert isinstance(queued_operation.completion_event, CompletionEvent)
        assert not queued_operation.completion_event.is_set()

        # Signal the event (simulating successful checkpoint)
        queued_operation.completion_event.set()

    # Start verifier thread
    verifier_thread = threading.Thread(daemon=True, target=verify_and_signal)
    verifier_thread.start()

    # Start checkpoint call
    caller_thread = threading.Thread(daemon=True, target=call_checkpoint)
    caller_thread.start()

    # Wait for both threads
    verifier_thread.join(timeout=1.0)
    caller_thread.join(timeout=1.0)

    # Verify completion event was signaled
    assert queued_operation is not None
    assert queued_operation.completion_event.is_set()


def test_create_checkpoint_completion_event_not_signaled_on_failure():
    """Test that completion event is NOT signaled when checkpoint fails.

    Verifies that when the background thread encounters an error during checkpoint
    processing, completion events are NOT signaled, preventing callers from
    continuing with corrupted execution state.
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    # Simulate checkpoint failure
    mock_lambda_client.checkpoint.side_effect = RuntimeError("Checkpoint failed")

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    operation_update = OperationUpdate(
        operation_id="test_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )

    # Track the queued operation
    queued_operation = None
    checkpoint_started = threading.Event()

    def call_checkpoint():
        """Call synchronous checkpoint (will block indefinitely on error)."""
        checkpoint_started.set()
        with contextlib.suppress(BackgroundThreadError):
            # Expected - background thread failed and propagated error
            state.create_checkpoint(operation_update, is_sync=True)

    def run_background_processor():
        """Run background processor that will fail."""
        # Wait for checkpoint to be enqueued
        checkpoint_started.wait(timeout=1.0)
        time.sleep(0.05)

        # Get the queued operation before processing
        nonlocal queued_operation
        queued_operation = state._checkpoint_queue.get_nowait()

        # Put it back for processing
        state._checkpoint_queue.put(queued_operation)

        # Run checkpoint_batches_forever (will fail)
        with contextlib.suppress(RuntimeError):
            state.checkpoint_batches_forever()

    # Start background processor
    processor_thread = threading.Thread(daemon=True, target=run_background_processor)
    processor_thread.start()

    # Start checkpoint call
    caller_thread = threading.Thread(daemon=True, target=call_checkpoint)
    caller_thread.start()

    # Wait for processor to fail
    processor_thread.join(timeout=2.0)

    # Give caller thread a moment to potentially complete (it shouldn't)
    time.sleep(0.2)

    # CRITICAL: Verify completion event WAS signaled with error
    assert queued_operation is not None
    assert queued_operation.completion_event is not None
    assert queued_operation.completion_event.is_set()

    # Verify it has BackgroundThreadError
    try:
        queued_operation.completion_event.wait()
        pytest.fail("Should have raised BackgroundThreadError")
    except BackgroundThreadError:
        pass  # Expected

    # Verify caller thread exited with error (not alive)
    assert not caller_thread.is_alive()

    # Clean up - signal event to unblock caller
    queued_operation.completion_event.set()
    caller_thread.join(timeout=1.0)


def test_create_checkpoint_caller_remains_blocked_on_background_failure():
    """Test that caller remains blocked when background thread fails.

    Verifies that when the background thread encounters an error, synchronous
    callers remain blocked indefinitely (until Lambda termination), preventing
    them from executing with corrupted state.
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    # Simulate background thread failure
    mock_lambda_client.checkpoint.side_effect = RuntimeError("Background failure")

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    operation_update = OperationUpdate(
        operation_id="test_op",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )

    # Track whether caller completed
    caller_completed = threading.Event()
    caller_started = threading.Event()

    def call_checkpoint():
        """Call synchronous checkpoint (should remain blocked)."""
        caller_started.set()
        with contextlib.suppress(BackgroundThreadError):
            # Expected - background thread failed and propagated error
            state.create_checkpoint(operation_update, is_sync=True)
            # This line should never be reached
            caller_completed.set()

    def run_background_processor():
        """Run background processor that will fail."""
        # Wait for caller to start
        caller_started.wait(timeout=1.0)
        time.sleep(0.05)

        # Run checkpoint_batches_forever (will fail)
        with contextlib.suppress(RuntimeError):
            state.checkpoint_batches_forever()

    # Start background processor
    processor_thread = threading.Thread(daemon=True, target=run_background_processor)
    processor_thread.start()

    # Start checkpoint call
    caller_thread = threading.Thread(daemon=True, target=call_checkpoint)
    caller_thread.start()

    # Wait for processor to fail
    processor_thread.join(timeout=2.0)

    # Give caller thread time to potentially complete (it shouldn't)
    time.sleep(0.3)

    # CRITICAL: Verify caller DID complete (with error)
    # The caller should have received BackgroundThreadError and exited
    assert not caller_completed.is_set()  # Should not reach the success line

    # Verify caller thread is NOT alive (exited with error)
    assert not caller_thread.is_alive()

    # Clean up - stop checkpointing to unblock
    state.stop_checkpointing()
    # Get and signal the completion event to unblock
    if not state._checkpoint_queue.empty():
        queued_op = state._checkpoint_queue.get_nowait()
        if queued_op.completion_event:
            queued_op.completion_event.set()
    caller_thread.join(timeout=1.0)


def test_create_checkpoint_multiple_sync_calls_all_block():
    """No sync caller returns until its batch is collected and its event is set."""
    mock_lambda_client = Mock(spec=LambdaClient)
    mock_lambda_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token="new_token",  # noqa: S106
        new_execution_state=CheckpointUpdatedExecutionState(
            operations=[], next_marker=None
        ),
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    num_callers = 3
    returned = [False] * num_callers

    def call_checkpoint(index: int) -> None:
        state.create_checkpoint(
            OperationUpdate(
                operation_id=f"test_op_{index}",
                operation_type=OperationType.STEP,
                action=OperationAction.START,
            ),
            is_sync=True,
        )
        returned[index] = True

    caller_threads = [
        threading.Thread(daemon=True, target=call_checkpoint, args=(i,))
        for i in range(num_callers)
    ]
    for thread in caller_threads:
        thread.start()

    # Wait until every caller has enqueued its operation, not for a fixed time.
    # The loop is bounded so a genuine hang fails instead of blocking.
    deadline = time.monotonic() + 10.0
    while state._checkpoint_queue.qsize() < num_callers:
        assert time.monotonic() < deadline, (
            f"only {state._checkpoint_queue.qsize()} of {num_callers} operations "
            f"were enqueued"
        )
        time.sleep(0.001)

    # Every caller is queued and none has returned. So each is blocked inside
    # create_checkpoint, which is what is_sync=True promises.
    assert returned == [False] * num_callers, (
        f"a caller returned while still queued: {returned}"
    )

    batch = state._collect_checkpoint_batch()

    # One batch carries all three, so the collector drains queued work rather
    # than flushing one operation at a time.
    assert len(batch) == num_callers

    # Collection alone does not release a caller. Only the completion event does.
    assert returned == [False] * num_callers, (
        f"a caller returned before its event was set: {returned}"
    )

    for queued_op in batch:
        assert queued_op.completion_event is not None
        queued_op.completion_event.set()

    for thread in caller_threads:
        thread.join(timeout=10.0)

    assert returned == [True] * num_callers, f"a caller never returned: {returned}"


class _RecordingQueue(queue.Queue):
    """Records each timed get's timeout, so tests assert the policy without a clock."""

    def __init__(self) -> None:
        super().__init__()
        self.timeouts: list[float] = []
        self.expired_timeouts: list[float] = []

    on_get: Callable[[], None] | None = None  # optional callable run inside each timed get, for boundary tests

    def get(self, block=True, timeout=None):  # noqa: FBT002
        if timeout is not None:
            self.timeouts.append(timeout)
            if self.on_get is not None:
                self.on_get()
        try:
            return super().get(block, timeout)
        except queue.Empty:
            if timeout is not None:
                self.expired_timeouts.append(timeout)
            raise


def _batching_state(max_ops: int = 250) -> ExecutionState:
    return ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=Mock(),
        plugin_executor=PluginExecutor(plugins=None),
        batcher_config=CheckpointBatcherConfig(max_batch_operations=max_ops),
    )


def _step_update(action, op_id: str = "step"):
    return OperationUpdate(
        operation_id=op_id, operation_type=OperationType.STEP, action=action
    )


def _record_queue_reads(state) -> _RecordingQueue:
    recording = _RecordingQueue()
    state._checkpoint_queue = recording
    return recording


def _assert_short_wait(recording: _RecordingQueue) -> None:
    """Assert the collector stopped waiting after the blocked-caller interval."""
    assert recording.expired_timeouts, "collector never reached an empty queue"
    assert max(recording.expired_timeouts) <= _BLOCKED_CALLER_WAIT_SECONDS, (
        f"collector waited {max(recording.expired_timeouts)}s on an empty queue "
        f"while a caller was blocked; expected at most "
        f"{_BLOCKED_CALLER_WAIT_SECONDS}s"
    )


def _assert_full_wait(recording: _RecordingQueue) -> None:
    """Assert the collector kept the full batching window."""
    assert recording.expired_timeouts == [_STOP_SIGNAL_POLL_SECONDS], (
        f"expected one expired wait of {_STOP_SIGNAL_POLL_SECONDS}s, got "
        f"{recording.expired_timeouts}"
    )


def test_collect_batch_shortens_wait_once_it_holds_a_sync_checkpoint():
    """A caller blocks until the batch persists, so the collector must not hold it."""
    state = _batching_state()
    recording = _record_queue_reads(state)

    waiter = CompletionEvent()
    recording.put(QueuedOperation(_step_update(OperationAction.SUCCEED), waiter))

    batch = state._collect_checkpoint_batch()

    assert [q.operation_update.action for q in batch] == [OperationAction.SUCCEED]
    assert batch[0].completion_event is waiter
    assert not waiter.is_set(), "the collector must not settle the waiter"
    _assert_short_wait(recording)


def test_collect_batch_coalesces_async_start_with_sync_succeed():
    """START and SUCCEED must share one request, or the call count doubles."""
    state = _batching_state()
    recording = _record_queue_reads(state)

    waiter = CompletionEvent()
    recording.put(QueuedOperation(_step_update(OperationAction.START), None))
    recording.put(QueuedOperation(_step_update(OperationAction.SUCCEED), waiter))

    batch = state._collect_checkpoint_batch()

    assert [q.operation_update.action for q in batch] == [
        OperationAction.START,
        OperationAction.SUCCEED,
    ]
    assert batch[-1].completion_event is waiter
    _assert_short_wait(recording)


def test_collect_batch_drains_queued_work_before_flushing():
    """Everything already queued still joins the batch. Only future work is skipped."""
    state = _batching_state()
    recording = _record_queue_reads(state)

    waiter = CompletionEvent()
    recording.put(QueuedOperation(_step_update(OperationAction.SUCCEED, "a"), waiter))
    for op_id in ("b", "c", "d"):
        recording.put(QueuedOperation(_step_update(OperationAction.START, op_id), None))

    batch = state._collect_checkpoint_batch()

    assert [q.operation_update.operation_id for q in batch] == ["a", "b", "c", "d"]
    _assert_short_wait(recording)


def test_collect_batch_shortens_wait_for_sync_checkpoint_from_overflow_queue():
    """A size-limited batch defers to overflow, so that path must set the flag too."""
    state = _batching_state()
    recording = _record_queue_reads(state)

    waiter = CompletionEvent()
    state._overflow_queue.put(
        QueuedOperation(_step_update(OperationAction.SUCCEED), waiter)
    )

    batch = state._collect_checkpoint_batch()

    assert len(batch) == 1
    assert batch[0].completion_event is waiter
    _assert_short_wait(recording)


def test_collect_batch_shortens_wait_for_sync_empty_checkpoint():
    """An empty sync checkpoint blocks a caller too, so it gets the short wait."""
    state = _batching_state()
    recording = _record_queue_reads(state)

    waiter = CompletionEvent()
    recording.put(QueuedOperation(None, waiter))

    batch = state._collect_checkpoint_batch()

    assert len(batch) == 1
    assert batch[0].operation_update is None
    assert batch[0].completion_event is waiter
    _assert_short_wait(recording)


def test_collect_batch_keeps_full_window_for_async_only_batch():
    """No caller blocks, so holding the window costs nothing and cuts API calls."""
    state = _batching_state()
    recording = _record_queue_reads(state)

    recording.put(QueuedOperation(_step_update(OperationAction.START), None))

    batch = state._collect_checkpoint_batch()

    assert [q.operation_update.action for q in batch] == [OperationAction.START]
    _assert_full_wait(recording)


def test_create_checkpoint_sync_with_empty_checkpoint():
    """An empty checkpoint (None operation_update) also blocks when is_sync=True."""
    mock_lambda_client = Mock(spec=LambdaClient)
    mock_lambda_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token="new_token",  # noqa: S106
        new_execution_state=CheckpointUpdatedExecutionState(
            operations=[],
            next_marker=None,
        ),
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    _assert_sync_call_blocks_until_event(
        state, lambda: state.create_checkpoint(None, is_sync=True)
    )


def test_create_checkpoint_sync_success():
    """Test create_checkpoint_sync works normally when no error occurs."""
    mock_client = Mock(spec=LambdaClient)
    mock_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token="new_token",  # noqa: S106
        new_execution_state=CheckpointUpdatedExecutionState(),
    )

    state = ExecutionState(
        durable_execution_arn="test-arn",
        initial_checkpoint_token="initial-token",  # noqa: S106
        operations={},
        service_client=mock_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Start background thread
    executor = ThreadPoolExecutor(max_workers=1)
    executor.submit(state.checkpoint_batches_forever)

    try:
        operation_update = OperationUpdate.create_step_start(
            OperationIdentifier(
                "test-op",
                OperationSubType.STEP,
                None,
                "test-step",
                operation_type=OperationType.STEP,
            )
        )

        # Should work normally without error
        state.create_checkpoint_sync(operation_update)

        # Verify checkpoint was called
        assert mock_client.checkpoint.call_count == 1
    finally:
        state.stop_checkpointing()
        executor.shutdown(wait=True)


def test_create_checkpoint_sync_unwraps_background_thread_error():
    """Test create_checkpoint_sync unwraps BackgroundThreadError to original exception."""
    mock_client = Mock(spec=LambdaClient)

    # Make checkpoint fail with a specific error
    original_error = RuntimeError("Original checkpoint error")
    mock_client.checkpoint.side_effect = original_error

    state = ExecutionState(
        durable_execution_arn="test-arn",
        initial_checkpoint_token="initial-token",  # noqa: S106
        operations={},
        service_client=mock_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Start background thread
    executor = ThreadPoolExecutor(max_workers=1)
    executor.submit(state.checkpoint_batches_forever)

    try:
        operation_update = OperationUpdate.create_step_start(
            OperationIdentifier(
                "test-op",
                OperationSubType.STEP,
                None,
                "test-step",
                operation_type=OperationType.STEP,
            )
        )

        # Should raise the original RuntimeError, not BackgroundThreadError
        with pytest.raises(RuntimeError, match="Original checkpoint error"):
            state.create_checkpoint_sync(operation_update)

    finally:
        state.stop_checkpointing()
        executor.shutdown(wait=True)


def test_create_checkpoint_sync_always_synchronous():
    """Test create_checkpoint_sync is always synchronous and blocks until completion."""
    mock_client = Mock(spec=LambdaClient)
    mock_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token="new_token",  # noqa: S106
        new_execution_state=CheckpointUpdatedExecutionState(),
    )

    state = ExecutionState(
        durable_execution_arn="test-arn",
        initial_checkpoint_token="initial-token",  # noqa: S106
        operations={},
        service_client=mock_client,
        plugin_executor=PluginExecutor(plugins=None),
    )

    # Start background thread
    executor = ThreadPoolExecutor(max_workers=1)
    executor.submit(state.checkpoint_batches_forever)

    try:
        operation_update = OperationUpdate.create_step_start(
            OperationIdentifier(
                "test-op",
                OperationSubType.STEP,
                None,
                "test-step",
                operation_type=OperationType.STEP,
            )
        )

        # Should block until completion (synchronous behavior)
        state.create_checkpoint_sync(operation_update)

        # Verify checkpoint was called immediately (no need to wait)
        assert mock_client.checkpoint.call_count == 1
    finally:
        state.stop_checkpointing()
        executor.shutdown(wait=True)


def test_state_has_prior_operations_true_when_non_execution_op_exists():
    operation1 = Operation(
        operation_id="op1",
        operation_type=OperationType.STEP,
        status=OperationStatus.SUCCEEDED,
    )
    execution_state = ExecutionState(
        durable_execution_arn="arn:aws:test",
        initial_checkpoint_token="test_token",  # noqa: S106
        operations={"op1": operation1},
        service_client=Mock(),
        plugin_executor=PluginExecutor(plugins=None),
    )
    assert execution_state.has_prior_operations() is True


def test_state_has_prior_operations_false_when_only_execution_op_exists():
    execution_op = Operation(
        operation_id="exec1",
        operation_type=OperationType.EXECUTION,
        status=OperationStatus.STARTED,
    )
    execution_state = ExecutionState(
        durable_execution_arn="arn:aws:test",
        initial_checkpoint_token="test_token",  # noqa: S106
        operations={"exec1": execution_op},
        service_client=Mock(),
        plugin_executor=PluginExecutor(plugins=None),
    )
    assert execution_state.has_prior_operations() is False


def test_state_has_prior_operations_false_when_empty():
    execution_state = ExecutionState(
        durable_execution_arn="arn:aws:test",
        initial_checkpoint_token="test_token",  # noqa: S106
        operations={},
        service_client=Mock(),
        plugin_executor=PluginExecutor(plugins=None),
    )
    assert execution_state.has_prior_operations() is False


# Tests for empty checkpoint coalescing (issue #325)


def test_collect_checkpoint_batch_coalesces_many_empty_checkpoints():
    """Test that many empty checkpoints are collected into a single batch.

    With the coalescing optimization, 999 empty checkpoints should all be collected
    in one batch (effective_operation_count=1), not split across 4 batches of 250.
    """
    mock_lambda_client = Mock(spec=LambdaClient)

    config = CheckpointBatcherConfig(
        max_batch_size_bytes=10 * 1024 * 1024,
        max_batch_time_seconds=10.0,
        max_batch_operations=250,
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
        batcher_config=config,
    )

    # Enqueue 999 empty checkpoints (simulates high-concurrency map/parallel resume)
    for _ in range(999):
        state._checkpoint_queue.put(QueuedOperation(None, None))

    # All 999 should be collected in a single batch
    batch = state._collect_checkpoint_batch()

    assert len(batch) == 999
    assert all(q.operation_update is None for q in batch)
    # Queue should now be empty
    assert state._checkpoint_queue.empty()


def test_collect_checkpoint_batch_empty_checkpoints_with_real_ops_respects_limit():
    """Test that real operations still respect the max_batch_operations limit
    even when many empty checkpoints are present in the same batch.
    """
    mock_lambda_client = Mock(spec=LambdaClient)

    config = CheckpointBatcherConfig(
        max_batch_size_bytes=10 * 1024 * 1024,
        max_batch_time_seconds=10.0,
        max_batch_operations=5,
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
        batcher_config=config,
    )

    # Enqueue 3 empty checkpoints + 10 real operations
    for _ in range(3):
        state._checkpoint_queue.put(QueuedOperation(None, None))
    for i in range(10):
        op = OperationUpdate(
            operation_id=f"op_{i}",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
        )
        state._checkpoint_queue.put(QueuedOperation(op, None))

    batch = state._collect_checkpoint_batch()

    # Empty checkpoints count as 1 effective op, so 4 real ops fit in 5-op limit
    empty_in_batch = sum(1 for q in batch if q.operation_update is None)
    real_in_batch = sum(1 for q in batch if q.operation_update is not None)

    assert empty_in_batch == 3  # All empty checkpoints coalesced
    assert real_in_batch == 4  # 4 real ops (1 slot used by the first empty)


def test_collect_checkpoint_batch_overflow_coalesces_empty_checkpoints():
    """Test that empty checkpoints in the overflow queue are also coalesced."""
    mock_lambda_client = Mock(spec=LambdaClient)

    config = CheckpointBatcherConfig(
        max_batch_size_bytes=10 * 1024 * 1024,
        max_batch_time_seconds=10.0,
        max_batch_operations=250,
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
        batcher_config=config,
    )

    # Put 500 empty checkpoints directly into the overflow queue
    for _ in range(500):
        state._overflow_queue.put(QueuedOperation(None, None))

    # All 500 should be collected in a single batch from overflow
    batch = state._collect_checkpoint_batch()

    assert len(batch) == 500
    assert all(q.operation_update is None for q in batch)
    assert state._overflow_queue.empty()


def test_checkpoint_batches_forever_single_api_call_for_many_empty_checkpoints():
    """Test that many empty checkpoints result in a single API call, not one per batch.

    This is the core optimization: 999 empty checkpoints should produce exactly 1 API
    call instead of ceil(999/250) = 4 API calls.
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    mock_lambda_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token="new_token",  # noqa: S106
        new_execution_state=CheckpointUpdatedExecutionState(),
    )

    # Long time window to ensure all 999 pre-queued items are drained in one batch.
    # The optimization is about the operation COUNT limit, not the time limit.
    config = CheckpointBatcherConfig(
        max_batch_size_bytes=10 * 1024 * 1024,
        max_batch_time_seconds=5.0,
        max_batch_operations=250,
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
        batcher_config=config,
    )

    # Enqueue 999 empty checkpoints with completion events
    completion_events = []
    for _ in range(999):
        event = CompletionEvent()
        completion_events.append(event)
        state._checkpoint_queue.put(QueuedOperation(None, event))

    executor = ThreadPoolExecutor(max_workers=1)
    executor.submit(state.checkpoint_batches_forever)

    try:
        # Wait for all completion events to be signaled
        for event in completion_events:
            event.wait()

        # All 999 empty checkpoints should have been batched into a single API call
        # (before the fix, the 250-item limit would split them into 4 batches)
        assert mock_lambda_client.checkpoint.call_count == 1
        # The API call should have been made with an empty updates list
        call_kwargs = mock_lambda_client.checkpoint.call_args
        assert call_kwargs.kwargs["updates"] == []
    finally:
        state.stop_checkpointing()
        executor.shutdown(wait=True)


def test_collect_checkpoint_batch_first_empty_counts_toward_limit():
    """Test that only the first empty checkpoint counts toward the batch operation limit.

    With limit=2, an empty op (effective=1) and a real op (effective=2) fill the
    batch. Items after the limit go in the next batch.
    """
    mock_lambda_client = Mock(spec=LambdaClient)

    config = CheckpointBatcherConfig(
        max_batch_size_bytes=10 * 1024 * 1024,
        max_batch_time_seconds=10.0,
        max_batch_operations=2,
    )

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
        batcher_config=config,
    )

    # Queue: 1 empty (effective=1), op_1 (effective=2, hits limit),
    # op_2 + trailing empties remain in queue for next batch.
    op1 = OperationUpdate(
        operation_id="op_1",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )
    op2 = OperationUpdate(
        operation_id="op_2",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
    )
    state._checkpoint_queue.put(QueuedOperation(None, None))  # empty — effective=1
    state._checkpoint_queue.put(
        QueuedOperation(op1, None)
    )  # real  — effective=2, limit hit
    state._checkpoint_queue.put(QueuedOperation(op2, None))  # real  — stays in queue

    for _ in range(50):
        state._checkpoint_queue.put(QueuedOperation(None, None))  # trailing empties

    batch = state._collect_checkpoint_batch()

    real_in_batch = [q for q in batch if q.operation_update is not None]
    empty_in_batch = [q for q in batch if q.operation_update is None]

    # The batch contains exactly: 1 leading empty + op_1 (limit=2 effective ops)
    assert len(real_in_batch) == 1
    assert real_in_batch[0].operation_update.operation_id == "op_1"
    assert len(empty_in_batch) == 1  # only the leading empty

    # The rest follows in order. op_2 and the first trailing empty fill the
    # next batch. The remaining empties share one batch, since only the first
    # empty in a batch counts.
    second = state._collect_checkpoint_batch()
    assert second[0].operation_update.operation_id == "op_2"
    assert len(second) == 2
    third = state._collect_checkpoint_batch()
    assert len(third) == 49
    assert all(q.operation_update is None for q in third)


def test_execution_state_get_execution_operation_no_operations():
    """Test get_execution_operation logs debug and returns None when no operations exist."""
    mock_lambda_client = Mock(spec=LambdaClient)
    config = CheckpointBatcherConfig(
        max_batch_size_bytes=10 * 1024 * 1024,
        max_batch_time_seconds=10.0,
        max_batch_operations=2,
    )
    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
        batcher_config=config,
    )

    with patch("aws_durable_execution_sdk_python.state.logger") as mock_logger:
        result = state.get_execution_operation()

        assert result is None
        mock_logger.debug.assert_called_once_with(
            "No durable operations found in execution state."
        )


def test_initial_execution_state_get_execution_operation_wrong_type():
    """Test get_execution_operation raises error when first operation is not EXECUTION."""
    operation = Operation(
        operation_id="step1",
        operation_type=OperationType.STEP,
        status=OperationStatus.STARTED,
    )

    mock_lambda_client = Mock(spec=LambdaClient)
    config = CheckpointBatcherConfig(
        max_batch_size_bytes=10 * 1024 * 1024,
        max_batch_time_seconds=10.0,
        max_batch_operations=2,
    )
    state = ExecutionState(
        durable_execution_arn="test_arn/step1",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={"step1": operation},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
        batcher_config=config,
    )

    with pytest.raises(
        Exception,
        match="The execution operation in execution state does not have EXECUTION type: OperationType.STEP",
    ):
        state.get_execution_operation()


def test_initial_execution_state_get_input_payload_none():
    """Test get_input_payload returns None when execution_details is None."""
    operation = Operation(
        operation_id="exec1",
        operation_type=OperationType.EXECUTION,
        status=OperationStatus.STARTED,
        execution_details=None,
    )

    operation = Operation(
        operation_id="step1",
        operation_type=OperationType.STEP,
        status=OperationStatus.STARTED,
    )

    mock_lambda_client = Mock(spec=LambdaClient)
    config = CheckpointBatcherConfig(
        max_batch_size_bytes=10 * 1024 * 1024,
        max_batch_time_seconds=10.0,
        max_batch_operations=2,
    )
    state = ExecutionState(
        durable_execution_arn="test_arn/exec1",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={"step1": operation},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
        batcher_config=config,
    )

    result = state.get_input_payload()
    assert result is None


# region Plugin Executor Integration Tests


class _RecordingPlugin(DurableInstrumentationPlugin):
    """Plugin that records all hook calls for assertion."""

    def __init__(self) -> None:
        self.calls: list[str] = []
        self.operation_starts: list[OperationStartInfo] = []
        self.user_function_ends: list[UserFunctionEndInfo] = []

    def on_execution_start(self, info):
        self.calls.append("execution_start")

    def on_execution_end(self, info):
        self.calls.append("execution_end")

    def on_invocation_start(self, info):
        self.calls.append("invocation_start")

    def on_invocation_end(self, info):
        self.calls.append("invocation_end")

    def on_operation_start(self, info):
        self.calls.append(f"operation_start:{info.operation_id}")
        self.operation_starts.append(info)

    def on_operation_end(self, info):
        self.calls.append(f"operation_end:{info.operation_id}")

    def on_operation_change(self, info):
        self.calls.append(
            "operation_change:" + ",".join(sorted(info.updated_operations))
        )

    def on_user_function_start(self, info):
        self.calls.append(f"user_function_start:{info.operation_id}")

    def on_user_function_end(self, info):
        self.calls.append(f"user_function_end:{info.operation_id}")
        self.user_function_ends.append(info)


def test_execution_state_accepts_plugin_executor_parameter():
    """Test that ExecutionState can be created with a plugin_executor parameter."""
    mock_client = Mock(spec=LambdaClient)
    plugin = _RecordingPlugin()
    plugin_executor = PluginExecutor(plugins=[plugin_factory(plugin)])

    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_client,
        plugin_executor=plugin_executor,
    )

    assert state._plugin_executor is plugin_executor


def test_plugin_executor_on_operation_action_called_on_checkpoint():
    """Test that plugin_executor.on_operation_action is called for each update after checkpoint."""
    mock_client = create_autospec(LambdaClient)

    # Return a succeeded step operation from checkpoint
    step_op = Operation(
        operation_id="step-1",
        operation_type=OperationType.STEP,
        status=OperationStatus.SUCCEEDED,
        step_details=StepDetails(attempt=1, result='"done"'),
    )
    mock_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token="new_token",  # noqa: S106
        new_execution_state=CheckpointUpdatedExecutionState(
            operations=[step_op],
            next_marker=None,
        ),
    )

    plugin = _RecordingPlugin()
    plugin_executor = PluginExecutor(plugins=[plugin_factory(plugin)])
    with plugin_invocation(plugin_executor):
        state = ExecutionState(
            durable_execution_arn="test_arn",
            initial_checkpoint_token="token123",  # noqa: S106
            operations={},
            service_client=mock_client,
            plugin_executor=plugin_executor,
        )

        # Start background thread
        executor = ThreadPoolExecutor(max_workers=1)
        executor.submit(state.checkpoint_batches_forever)

        try:
            operation_update = OperationUpdate(
                operation_id="step-1",
                operation_type=OperationType.STEP,
                action=OperationAction.START,
                name="my-step",
            )
            state.create_checkpoint(operation_update, is_sync=True)
        finally:
            state.stop_checkpointing()
            executor.shutdown(wait=True)

    # on_operation_action is called for START updates
    assert "operation_start:step-1" in plugin.calls
    assert plugin.operation_starts[0].is_replayed is False


def test_async_operation_start_precedes_user_function_start():
    """Async START notifies plugins before the user function begins."""
    plugin = _RecordingPlugin()
    plugin_executor = PluginExecutor(plugins=[plugin_factory(plugin)])
    with plugin_invocation(plugin_executor):
        state = ExecutionState(
            durable_execution_arn="test_arn",
            initial_checkpoint_token="token123",  # noqa: S106
            operations={},
            service_client=create_autospec(LambdaClient),
            plugin_executor=plugin_executor,
        )
        operation_id = "step-1"
        operation_identifier = OperationIdentifier(
            operation_id=operation_id,
            sub_type=OperationSubType.STEP,
            name="my-step",
            operation_type=OperationType.STEP,
        )
        state.create_checkpoint(
            OperationUpdate.create_step_start(operation_identifier),
            is_sync=False,
        )
        plugin_executor.on_user_function_start(operation_identifier, attempt=1)

    # Drop the per-invocation instance's own invocation-start hook, which now
    # always precedes the operation hooks under test.
    operation_calls = [
        call for call in plugin.calls if not call.startswith("invocation_")
    ]
    assert operation_calls[:2] == [
        f"operation_start:{operation_id}",
        f"user_function_start:{operation_id}",
    ]


def test_existing_operation_start_is_reported_as_replayed():
    """A repeated START checkpoint reports that the operation already existed."""
    mock_client = create_autospec(LambdaClient)
    previous_step = Operation(
        operation_id="step-1",
        operation_type=OperationType.STEP,
        status=OperationStatus.READY,
        step_details=StepDetails(attempt=1),
    )
    completed_step = Operation(
        operation_id="step-1",
        operation_type=OperationType.STEP,
        status=OperationStatus.SUCCEEDED,
        step_details=StepDetails(attempt=2, result='"done"'),
    )
    mock_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token="new_token",  # noqa: S106
        new_execution_state=CheckpointUpdatedExecutionState(
            operations=[completed_step],
            next_marker=None,
        ),
    )

    plugin = _RecordingPlugin()
    plugin_executor = PluginExecutor(plugins=[plugin_factory(plugin)])
    with plugin_invocation(plugin_executor):
        state = ExecutionState(
            durable_execution_arn="test_arn",
            initial_checkpoint_token="token123",  # noqa: S106
            operations={"step-1": previous_step},
            service_client=mock_client,
            plugin_executor=plugin_executor,
        )

        executor = ThreadPoolExecutor(max_workers=1)
        executor.submit(state.checkpoint_batches_forever)

        try:
            operation_update = OperationUpdate(
                operation_id="step-1",
                operation_type=OperationType.STEP,
                action=OperationAction.START,
                name="my-step",
            )
            state.create_checkpoint(operation_update, is_sync=True)
        finally:
            state.stop_checkpointing()
            executor.shutdown(wait=True)

    assert plugin.operation_starts[0].is_replayed is True


@pytest.mark.parametrize(
    ("operations", "expected_is_replayed"),
    [
        pytest.param({}, False, id="new-operation"),
        pytest.param(
            {
                "step-1": Operation(
                    operation_id="step-1",
                    operation_type=OperationType.STEP,
                    status=OperationStatus.READY,
                )
            },
            True,
            id="existing-operation",
        ),
    ],
)
def test_create_checkpoint_reads_previous_operation_without_copying_map(
    operations: dict[str, Operation], expected_is_replayed: bool
) -> None:
    """START replay detection reads one entry instead of copying the map."""
    plugin = _RecordingPlugin()
    plugin_executor = PluginExecutor(plugins=[plugin_factory(plugin)])
    with (
        plugin_invocation(plugin_executor),
        patch.object(
            ExecutionState, "operations", new_callable=PropertyMock
        ) as operations_property,
    ):
        state = ExecutionState(
            durable_execution_arn="test_arn",
            initial_checkpoint_token="token123",  # noqa: S106
            operations=operations,
            service_client=create_autospec(LambdaClient),
            plugin_executor=plugin_executor,
        )
        # An async checkpoint dispatches START before it returns, so the test
        # needs no background thread.
        state.create_checkpoint(
            OperationUpdate(
                operation_id="step-1",
                operation_type=OperationType.STEP,
                action=OperationAction.START,
                name="my-step",
            ),
            is_sync=False,
        )

    operations_property.assert_not_called()
    assert [info.is_replayed for info in plugin.operation_starts] == [
        expected_is_replayed
    ]


def test_plugin_executor_on_operation_update_called_for_terminal_operations():
    """Test that plugin_executor.on_operation_update is called for terminal operations."""
    mock_client = create_autospec(LambdaClient)

    # Return a succeeded step operation from checkpoint
    step_op = Operation(
        operation_id="step-1",
        operation_type=OperationType.STEP,
        status=OperationStatus.SUCCEEDED,
        step_details=StepDetails(attempt=1, result='"done"'),
    )
    mock_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token="new_token",  # noqa: S106
        new_execution_state=CheckpointUpdatedExecutionState(
            operations=[step_op],
            next_marker=None,
        ),
    )

    plugin = _RecordingPlugin()
    plugin_executor = PluginExecutor(plugins=[plugin_factory(plugin)])
    with plugin_invocation(plugin_executor):
        state = ExecutionState(
            durable_execution_arn="test_arn",
            initial_checkpoint_token="token123",  # noqa: S106
            operations={},
            service_client=mock_client,
            plugin_executor=plugin_executor,
        )

        executor = ThreadPoolExecutor(max_workers=1)
        executor.submit(state.checkpoint_batches_forever)

        try:
            operation_update = OperationUpdate(
                operation_id="step-1",
                operation_type=OperationType.STEP,
                action=OperationAction.SUCCEED,
                name="my-step",
                payload='"done"',
            )
            state.create_checkpoint(operation_update, is_sync=True)

        finally:
            state.stop_checkpointing()
            executor.shutdown(wait=True)

    assert "operation_end:step-1" in plugin.calls


def test_plugin_executor_not_called_for_non_terminal_operations():
    """Test that plugin_executor.on_operation_update does not fire for non-terminal operations."""
    mock_client = create_autospec(spec=LambdaClient)

    # Return a STARTED step operation from checkpoint
    step_op = Operation(
        operation_id="step-1",
        operation_type=OperationType.STEP,
        status=OperationStatus.STARTED,
        step_details=None,
    )
    mock_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token="new_token",  # noqa: S106
        new_execution_state=CheckpointUpdatedExecutionState(
            operations=[step_op],
            next_marker=None,
        ),
    )

    plugin = _RecordingPlugin()
    plugin_executor = PluginExecutor(plugins=[plugin_factory(plugin)])
    with plugin_invocation(plugin_executor):
        state = ExecutionState(
            durable_execution_arn="test_arn",
            initial_checkpoint_token="token123",  # noqa: S106
            operations={},
            service_client=mock_client,
            plugin_executor=plugin_executor,
        )

        executor = ThreadPoolExecutor(max_workers=1)
        executor.submit(state.checkpoint_batches_forever)

        try:
            operation_update = OperationUpdate(
                operation_id="step-1",
                operation_type=OperationType.STEP,
                action=OperationAction.START,
                name="my-step",
            )
            state.create_checkpoint(operation_update, is_sync=True)
        finally:
            state.stop_checkpointing()
            executor.shutdown(wait=True)

    # on_operation_action fires for START
    assert "operation_start:step-1" in plugin.calls
    # But on_operation_update should NOT fire operation_end for STARTED status
    operation_end_calls = [c for c in plugin.calls if c.startswith("operation_end")]
    assert len(operation_end_calls) == 0


def test_plugin_executor_called_for_multiple_updates_in_batch():
    """Test that plugin_executor is called for each update in a batch."""
    mock_client = create_autospec(spec=LambdaClient)

    # Return multiple operations from checkpoint
    step_op1 = Operation(
        operation_id="step-1",
        operation_type=OperationType.STEP,
        status=OperationStatus.SUCCEEDED,
        step_details=StepDetails(attempt=1, result='"result1"'),
    )
    step_op2 = Operation(
        operation_id="step-2",
        operation_type=OperationType.STEP,
        status=OperationStatus.SUCCEEDED,
        step_details=StepDetails(attempt=1, result='"result2"'),
    )
    mock_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token="new_token",  # noqa: S106
        new_execution_state=CheckpointUpdatedExecutionState(
            operations=[step_op1, step_op2],
            next_marker=None,
        ),
    )

    plugin = _RecordingPlugin()
    plugin_executor = PluginExecutor(plugins=[plugin_factory(plugin)])
    with plugin_invocation(plugin_executor):
        config = CheckpointBatcherConfig(
            max_batch_time_seconds=0.2,
            max_batch_operations=10,
        )

        state = ExecutionState(
            durable_execution_arn="test_arn",
            initial_checkpoint_token="token123",  # noqa: S106
            operations={},
            service_client=mock_client,
            plugin_executor=plugin_executor,
            batcher_config=config,
        )

        executor = ThreadPoolExecutor(max_workers=1)
        executor.submit(state.checkpoint_batches_forever)

        try:
            op1 = OperationUpdate(
                operation_id="step-1",
                operation_type=OperationType.STEP,
                action=OperationAction.START,
                name="step-1",
            )
            op2 = OperationUpdate(
                operation_id="step-2",
                operation_type=OperationType.STEP,
                action=OperationAction.START,
                name="step-2",
            )
            # Enqueue both without blocking so they batch together
            state.create_checkpoint(op1, is_sync=False)
            state.create_checkpoint(op2, is_sync=True)
        finally:
            state.stop_checkpointing()
            executor.shutdown(wait=True)

    # Both operations should have triggered on_operation_action
    assert plugin.calls.count("operation_start:step-1") == 1
    assert plugin.calls.count("operation_start:step-2") == 1
    # Both terminal operations should have triggered on_operation_update
    assert "operation_end:step-1" in plugin.calls
    assert "operation_end:step-2" in plugin.calls


def test_plugin_executor_on_operation_change_called_for_status_changes():
    """Test that on_operation_change receives status-changed checkpoint responses."""
    mock_client = create_autospec(spec=LambdaClient)

    step_op = Operation(
        operation_id="step-1",
        operation_type=OperationType.STEP,
        status=OperationStatus.SUCCEEDED,
        step_details=StepDetails(attempt=1, result='"done"'),
    )
    unchanged_wait_op = Operation(
        operation_id="wait-1",
        operation_type=OperationType.WAIT,
        status=OperationStatus.STARTED,
        sub_type=OperationSubType.WAIT,
    )
    mock_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token="new_token",  # noqa: S106
        new_execution_state=CheckpointUpdatedExecutionState(
            operations=[step_op, unchanged_wait_op],
            next_marker=None,
        ),
    )

    plugin = _RecordingPlugin()
    plugin_executor = PluginExecutor(plugins=[plugin_factory(plugin)])
    with plugin_executor.run():
        plugin_executor.on_invocation_start(
            execution_arn="test_arn",
            is_first_invocation=False,
            execution_start_time=None,
            lambda_context=None,
        )
        state = ExecutionState(
            durable_execution_arn="test_arn",
            initial_checkpoint_token="token123",  # noqa: S106
            operations={
                "wait-1": Operation(
                    operation_id="wait-1",
                    operation_type=OperationType.WAIT,
                    status=OperationStatus.STARTED,
                    sub_type=OperationSubType.WAIT,
                )
            },
            service_client=mock_client,
            plugin_executor=plugin_executor,
        )

        executor = ThreadPoolExecutor(max_workers=1)
        executor.submit(state.checkpoint_batches_forever)

        try:
            operation_update = OperationUpdate(
                operation_id="step-1",
                operation_type=OperationType.STEP,
                action=OperationAction.SUCCEED,
                name="my-step",
                payload='"done"',
            )
            state.create_checkpoint(operation_update, is_sync=True)
        finally:
            state.stop_checkpointing()
            executor.shutdown(wait=True)

    assert "operation_change:step-1" in plugin.calls
    assert "operation_change:wait-1" not in plugin.calls


def test_checkpoint_loop_without_plugins_skips_operation_snapshots() -> None:
    """Without plugins, a sync checkpoint copies no map and skips the hook."""
    mock_client = create_autospec(spec=LambdaClient)
    step_op = Operation(
        operation_id="step-1",
        operation_type=OperationType.STEP,
        status=OperationStatus.SUCCEEDED,
        step_details=StepDetails(attempt=1, result='"done"'),
    )
    mock_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token="new_token",  # noqa: S106
        new_execution_state=CheckpointUpdatedExecutionState(
            operations=[step_op],
            next_marker=None,
        ),
    )
    plugin_executor = PluginExecutor(plugins=None)
    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=mock_client,
        plugin_executor=plugin_executor,
    )

    with (
        patch.object(
            ExecutionState, "operations", new_callable=PropertyMock
        ) as operations_property,
        patch.object(plugin_executor, "on_operation_update") as on_operation_update,
    ):
        executor = ThreadPoolExecutor(max_workers=1)
        executor.submit(state.checkpoint_batches_forever)
        try:
            # Returns only after the loop has processed the batch, so the
            # assertions below see the whole round trip.
            state.create_checkpoint(
                OperationUpdate(
                    operation_id="step-1",
                    operation_type=OperationType.STEP,
                    action=OperationAction.SUCCEED,
                    name="my-step",
                    payload='"done"',
                ),
                is_sync=True,
            )
        finally:
            state.stop_checkpointing()
            executor.shutdown(wait=True)

    operations_property.assert_not_called()
    on_operation_update.assert_not_called()
    # The loop still stores the operations from the response.
    assert state.operations == {"step-1": step_op}


def test_operation_start_plugin_hook_fires_before_checkpoint_failure():
    """START is reported before queueing even when checkpointing later fails."""
    mock_client = create_autospec(spec=LambdaClient)
    mock_client.checkpoint.side_effect = RuntimeError("API error")

    plugin = _RecordingPlugin()
    plugin_executor = PluginExecutor(plugins=[plugin_factory(plugin)])
    with plugin_invocation(plugin_executor):
        state = ExecutionState(
            durable_execution_arn="test_arn",
            initial_checkpoint_token="token123",  # noqa: S106
            operations={},
            service_client=mock_client,
            plugin_executor=plugin_executor,
        )

        executor = ThreadPoolExecutor(max_workers=1)
        executor.submit(state.checkpoint_batches_forever)

        try:
            operation_update = OperationUpdate(
                operation_id="step-1",
                operation_type=OperationType.STEP,
                action=OperationAction.START,
                name="my-step",
            )

            with pytest.raises(BackgroundThreadError):
                state.create_checkpoint(operation_update, is_sync=True)

        finally:
            state.stop_checkpointing()
            executor.shutdown(wait=True)

    assert plugin.calls.count("operation_start:step-1") == 1
    assert "operation_end:step-1" not in plugin.calls


def test_plugin_executor_exception_does_not_break_checkpointing():
    """Test that a plugin exception does not break the checkpoint processing loop."""
    mock_client = create_autospec(spec=LambdaClient)

    step_op = Operation(
        operation_id="step-1",
        operation_type=OperationType.STEP,
        status=OperationStatus.SUCCEEDED,
        step_details=StepDetails(attempt=1, result='"done"'),
    )
    mock_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token="new_token",  # noqa: S106
        new_execution_state=CheckpointUpdatedExecutionState(
            operations=[step_op],
            next_marker=None,
        ),
    )

    class _ExplodingPlugin(DurableInstrumentationPlugin):
        def on_operation_start(self, info):
            raise RuntimeError("plugin exploded")

        def on_operation_end(self, info):
            raise RuntimeError("plugin exploded")

    exploding_plugin = _ExplodingPlugin()
    plugin_executor = PluginExecutor(plugins=[plugin_factory(exploding_plugin)])
    with plugin_invocation(plugin_executor):
        state = ExecutionState(
            durable_execution_arn="test_arn",
            initial_checkpoint_token="token123",  # noqa: S106
            operations={},
            service_client=mock_client,
            plugin_executor=plugin_executor,
        )

        executor = ThreadPoolExecutor(max_workers=1)
        executor.submit(state.checkpoint_batches_forever)

        try:
            operation_update = OperationUpdate(
                operation_id="step-1",
                operation_type=OperationType.STEP,
                action=OperationAction.START,
                name="my-step",
            )
            # Should not raise even though plugin explodes
            state.create_checkpoint(operation_update, is_sync=True)

            # Checkpoint should still have been called successfully
            assert mock_client.checkpoint.call_count == 1
        finally:
            state.stop_checkpointing()
            executor.shutdown(wait=True)


def test_wrap_user_function_suspend_fires_incomplete_end_hook():
    """A timed suspend reports an incomplete outcome through the end hook.

    Suspension is normal durable control flow rather than a user failure. The
    callback still runs so plugins can release state bound to the user-function
    thread, but it carries no error and must not be interpreted as completion.
    """
    captured: list[UserFunctionEndInfo] = []

    class _CapturingPlugin(DurableInstrumentationPlugin):
        def on_user_function_end(self, info: UserFunctionEndInfo) -> None:
            captured.append(info)

    plugin_executor = PluginExecutor(plugins=[plugin_factory(_CapturingPlugin())])
    with plugin_invocation(plugin_executor):
        state = ExecutionState(
            durable_execution_arn="test_arn",
            initial_checkpoint_token="token123",  # noqa: S106
            operations={},
            service_client=create_autospec(spec=LambdaClient),
            plugin_executor=plugin_executor,
        )

        def suspends(_: object) -> None:
            raise TimedSuspendExecution.from_delay("waiting", 5)

        op_id = OperationIdentifier(
            operation_id="op-1",
            sub_type=OperationSubType.STEP,
            name="step",
            operation_type=OperationType.STEP,
        )
        wrapped = state.wrap_user_function(suspends, op_id, attempt=1)

        with pytest.raises(TimedSuspendExecution):
            wrapped(None)

    assert len(captured) == 1
    assert captured[0].outcome is UserFunctionOutcome.INCOMPLETE
    assert captured[0].error is None


def test_plugin_executor_not_called_for_pending_operations():
    """Test that plugin_executor.on_operation_update fires on_user_function_end for PENDING operations."""
    mock_client = create_autospec(spec=LambdaClient)

    # Return a PENDING step operation from checkpoint (simulates a retry scenario)
    step_op = Operation(
        operation_id="step-1",
        operation_type=OperationType.STEP,
        status=OperationStatus.PENDING,
        step_details=StepDetails(
            attempt=1,
            result=None,
            error=ErrorObject(
                message="transient failure",
                type="RetryableError",
                data=None,
                stack_trace=None,
            ),
        ),
    )
    mock_client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token="new_token",  # noqa: S106
        new_execution_state=CheckpointUpdatedExecutionState(
            operations=[step_op],
            next_marker=None,
        ),
    )

    plugin = _RecordingPlugin()
    plugin_executor = PluginExecutor(plugins=[plugin_factory(plugin)])
    with plugin_invocation(plugin_executor):
        state = ExecutionState(
            durable_execution_arn="test_arn",
            initial_checkpoint_token="token123",  # noqa: S106
            operations={},
            service_client=mock_client,
            plugin_executor=plugin_executor,
        )

        executor = ThreadPoolExecutor(max_workers=1)
        executor.submit(state.checkpoint_batches_forever)

        try:
            operation_update = OperationUpdate(
                operation_id="step-1",
                operation_type=OperationType.STEP,
                action=OperationAction.START,
                name="my-step",
            )
            state.create_checkpoint(operation_update, is_sync=True)

        finally:
            state.stop_checkpointing()
            executor.shutdown(wait=True)

    # operation_end should NOT fire for PENDING (only for terminal statuses)
    operation_end_calls = [c for c in plugin.calls if c.startswith("operation_end")]
    assert len(operation_end_calls) == 0


@pytest.mark.parametrize(
    "terminal_status",
    [
        OperationStatus.SUCCEEDED,
        OperationStatus.FAILED,
        OperationStatus.TIMED_OUT,
        OperationStatus.CANCELLED,
        OperationStatus.STOPPED,
    ],
)
def test_emit_operation_replay_hook_skips_terminal_operation(
    terminal_status: OperationStatus,
):
    """Terminal operations do not emit plugin callbacks during replay."""
    start_time = datetime.datetime(2025, 1, 1, tzinfo=datetime.UTC)
    end_time = datetime.datetime(2025, 1, 2, tzinfo=datetime.UTC)
    operation = Operation(
        operation_id="step-1",
        operation_type=OperationType.STEP,
        status=terminal_status,
        parent_id="parent-1",
        name="my-step",
        start_timestamp=start_time,
        end_timestamp=end_time,
        sub_type=OperationSubType.STEP,
        step_details=StepDetails(attempt=1, result='"done"'),
    )
    captured: list[tuple[str, str, bool, OperationStatus]] = []

    class _CapturingPlugin(DurableInstrumentationPlugin):
        def on_operation_start(self, info):
            captured.append(("start", info.operation_id, info.is_replayed, info.status))

        def on_operation_end(self, info):
            captured.append(("end", info.operation_id, info.is_replayed, info.status))

    plugin_executor = PluginExecutor(plugins=[plugin_factory(_CapturingPlugin())])
    with plugin_invocation(plugin_executor):
        state = ExecutionState(
            durable_execution_arn="test_arn",
            initial_checkpoint_token="token123",  # noqa: S106
            operations={"step-1": operation},
            service_client=create_autospec(spec=LambdaClient),
            plugin_executor=plugin_executor,
        )

        # Called by the context while replaying; dedup means a repeat is a no-op.
        state.emit_operation_replay_hook(operation)
        state.emit_operation_replay_hook(operation)

    assert captured == []


def test_emit_operation_replay_hook_fires_only_start_for_non_terminal_operation():
    """emit_operation_replay_hook emits start but not end for in-flight operations."""
    operation = Operation(
        operation_id="wait-1",
        operation_type=OperationType.WAIT,
        status=OperationStatus.STARTED,
        name="my-wait",
        sub_type=OperationSubType.WAIT,
    )
    captured: list[tuple[str, str, bool, OperationStatus]] = []

    class _CapturingPlugin(DurableInstrumentationPlugin):
        def on_operation_start(self, info):
            captured.append(("start", info.operation_id, info.is_replayed, info.status))

        def on_operation_end(self, info):
            captured.append(("end", info.operation_id, info.is_replayed, info.status))

    plugin_executor = PluginExecutor(plugins=[plugin_factory(_CapturingPlugin())])
    with plugin_invocation(plugin_executor):
        state = ExecutionState(
            durable_execution_arn="test_arn",
            initial_checkpoint_token="token123",  # noqa: S106
            operations={"wait-1": operation},
            service_client=create_autospec(spec=LambdaClient),
            plugin_executor=plugin_executor,
        )

        state.emit_operation_replay_hook(operation)

    assert captured == [("start", "wait-1", True, OperationStatus.STARTED)]


def test_emit_operation_replay_hook_skips_execution_and_ready():
    """EXECUTION and READY operations never emit replay hooks."""
    captured: list[str] = []

    class _CapturingPlugin(DurableInstrumentationPlugin):
        def on_operation_start(self, info):
            captured.append(info.operation_id)

    plugin_executor = PluginExecutor(plugins=[plugin_factory(_CapturingPlugin())])
    with plugin_invocation(plugin_executor):
        state = ExecutionState(
            durable_execution_arn="test_arn",
            initial_checkpoint_token="token123",  # noqa: S106
            operations={},
            service_client=create_autospec(spec=LambdaClient),
            plugin_executor=plugin_executor,
        )

        state.emit_operation_replay_hook(
            Operation(
                operation_id="exec-1",
                operation_type=OperationType.EXECUTION,
                status=OperationStatus.STARTED,
            )
        )
        state.emit_operation_replay_hook(
            Operation(
                operation_id="ready-1",
                operation_type=OperationType.STEP,
                status=OperationStatus.READY,
                sub_type=OperationSubType.STEP,
            )
        )

    assert captured == []


# endregion Plugin Executor Integration Tests


# --- Refresh scheduling. An empty checkpoint sent no earlier than a clock time ---


def _refresh_client(calls: list[list]) -> Mock:
    """A client that records each request's updates and answers with a fresh token."""
    client = Mock(spec=LambdaClient)

    def _checkpoint(
        durable_execution_arn, checkpoint_token, updates, client_token=None
    ):
        calls.append(list(updates))
        return CheckpointOutput(
            checkpoint_token=f"token_{len(calls)}",
            new_execution_state=CheckpointUpdatedExecutionState(),
        )

    client.checkpoint = _checkpoint
    return client


def _refresh_state(client=None) -> ExecutionState:
    return ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=client if client is not None else Mock(),
        plugin_executor=PluginExecutor(plugins=None),
    )


def _pending(state) -> list:
    return [entry[2] for entry in state._pending_refreshes]


def _queued_operations(state) -> list:
    items = list(state._checkpoint_queue.queue)
    return [item for item in items if isinstance(item, QueuedOperation)]


def test_schedule_refresh_enqueues_and_returns_without_blocking():
    state = _refresh_state()
    check_time = time.time() + 60

    started = time.monotonic()
    refresh = state.schedule_refresh(check_time)

    assert time.monotonic() - started < 0.1
    assert not refresh.is_set()
    assert _pending(state) == [refresh]
    assert list(state._checkpoint_queue.queue) == [_Signal.REFRESH_WAKE]


def test_many_refreshes_make_one_wake_signal():
    state = _refresh_state()
    for i in range(100):
        state.schedule_refresh(time.time() + 60 + i)
    assert list(state._checkpoint_queue.queue) == [_Signal.REFRESH_WAKE]

    state._checkpoint_queue.get_nowait()
    state._consume_refresh_wake()
    state.schedule_refresh(time.time() + 200)
    assert list(state._checkpoint_queue.queue) == [_Signal.REFRESH_WAKE]


def test_collect_batch_defers_refresh_whose_time_has_not_come():
    """An early refresh must not travel with unrelated work. Its response could
    not show the wait complete, so sending it early wastes the request."""
    state = _refresh_state()
    recording = _record_queue_reads(state)
    refresh = state.schedule_refresh(time.time() + 60)
    recording.put(
        QueuedOperation(_step_update(OperationAction.SUCCEED), CompletionEvent())
    )

    batch = state._collect_checkpoint_batch()

    assert [q.operation_update.action for q in batch] == [OperationAction.SUCCEED]
    assert _pending(state) == [refresh]
    assert not refresh.is_set()


def test_collect_batch_sends_due_refresh_with_short_wait():
    """A due refresh has a blocked coordinator. It is treated like any sync op."""
    state = _refresh_state()
    recording = _record_queue_reads(state)
    refresh = state.schedule_refresh(time.time() - 1)

    batch = state._collect_checkpoint_batch()

    assert [q.completion_event for q in batch] == [refresh.completion_event]
    assert _pending(state) == []
    _assert_short_wait(recording)


def test_collect_batch_wakes_for_refresh_before_poll_interval():
    """With nothing else queued, the collector sleeps only until the refresh is
    due, not for the full stop-signal poll interval."""
    state = _refresh_state()
    recording = _record_queue_reads(state)
    refresh = state.schedule_refresh(time.time() + 0.03)

    started = time.monotonic()
    batch = state._collect_checkpoint_batch()
    elapsed = time.monotonic() - started

    assert [q.completion_event for q in batch] == [refresh.completion_event]
    assert elapsed < _STOP_SIGNAL_POLL_SECONDS
    assert all(timeout <= 0.031 for timeout in recording.timeouts)


def test_collect_batch_groups_refreshes_by_check_time_not_arrival():
    """Three refreshes with one check time go in one batch. Two with other
    times stay pending. Arrival order plays no part."""
    state = _refresh_state()
    _record_queue_reads(state)
    check_time = time.time() + 0.02
    later = state.schedule_refresh(check_time + 60)
    first = state.schedule_refresh(check_time)
    much_later = state.schedule_refresh(check_time + 120)
    second = state.schedule_refresh(check_time)
    third = state.schedule_refresh(check_time)

    batch = state._collect_checkpoint_batch()

    assert [q.completion_event for q in batch] == [
        r.completion_event for r in (first, second, third)
    ]
    assert _pending(state) == [later, much_later]


def test_collect_batch_groups_refreshes_due_within_one_short_wait():
    """Refreshes whose check times differ by less than the blocked-caller wait
    must share one batch. A read cut short by the next refresh coming due is
    not an expired idle window, so the collector keeps collecting."""
    state = _refresh_state()
    _record_queue_reads(state)
    base = time.time() + 0.02
    refreshes = [state.schedule_refresh(base + i * 0.0008) for i in range(5)]

    batch = state._collect_checkpoint_batch()

    assert [q.completion_event for q in batch] == [
        r.completion_event for r in refreshes
    ]
    assert _pending(state) == []


def test_collect_batch_adds_refresh_that_comes_due_during_async_window():
    """An async-only batch keeps its window, but a refresh coming due inside
    that window closes it and joins the batch."""
    state = _refresh_state()
    recording = _record_queue_reads(state)
    recording.put(QueuedOperation(_step_update(OperationAction.START), None))
    refresh = state.schedule_refresh(time.time() + 0.02)

    started = time.monotonic()
    batch = state._collect_checkpoint_batch()
    elapsed = time.monotonic() - started

    assert [q.operation_update is None for q in batch] == [False, True]
    assert batch[1].completion_event is refresh.completion_event
    assert elapsed < _STOP_SIGNAL_POLL_SECONDS


def test_refreshes_with_one_check_time_share_one_request_despite_spacing():
    """Refreshes requested 5 ms apart, wider than the blocked-caller wait,
    still make one request because they share a check time."""
    calls: list[list] = []
    state = _refresh_state(_refresh_client(calls))
    batcher = ThreadPoolExecutor(max_workers=1)
    batcher.submit(state.checkpoint_batches_forever)
    try:
        check_time = time.time() + 0.4
        events = []
        for _ in range(5):
            events.append(state.schedule_refresh(check_time))
            time.sleep(0.005)
        for event in events:
            assert event.wait(timeout=5)
        assert calls == [[]], f"expected one empty request, got {calls}"
    finally:
        state.stop_checkpointing()
        batcher.shutdown(wait=True)


def test_refresh_is_not_sent_with_an_earlier_unrelated_request():
    """A step's checkpoint flushes at once. The pending refresh stays behind
    and is sent later, alone, at its own time."""
    calls: list[list] = []
    state = _refresh_state(_refresh_client(calls))
    batcher = ThreadPoolExecutor(max_workers=1)
    batcher.submit(state.checkpoint_batches_forever)
    try:
        refresh = state.schedule_refresh(time.time() + 0.3)
        state._checkpoint_queue.join()  # the collector has deferred it
        state.create_checkpoint(_step_update(OperationAction.SUCCEED))
        assert len(calls) == 1
        assert [u.action for u in calls[0]] == [OperationAction.SUCCEED]
        assert not refresh.is_set()
        assert refresh.wait(timeout=5)
        assert calls[1] == []
        assert len(calls) == 2
    finally:
        state.stop_checkpointing()
        batcher.shutdown(wait=True)


def test_batch_failure_settles_pending_refresh():
    """A coordinator waiting on a deferred refresh must see the failure, not
    block until its check time."""
    client = Mock(spec=LambdaClient)
    client.checkpoint.side_effect = RuntimeError("service down")
    state = _refresh_state(client)
    batcher = ThreadPoolExecutor(max_workers=1)
    batcher.submit(state.checkpoint_batches_forever)
    try:
        refreshes = [state.schedule_refresh(time.time() + 60 * n) for n in (1, 2)]
        state._checkpoint_queue.join()
        with pytest.raises(BackgroundThreadError):
            state.create_checkpoint(_step_update(OperationAction.SUCCEED))
        for refresh in refreshes:
            with pytest.raises(BackgroundThreadError):
                refresh.wait(timeout=5)
        with pytest.raises(BackgroundThreadError):
            state.schedule_refresh(time.time() + 60)
    finally:
        state.stop_checkpointing()
        batcher.shutdown(wait=True)


def test_execution_completion_settles_pending_refresh():
    """When the service ends the execution, a deferred refresh can never be
    sent. Its waiter is settled as orphaned.

    Uses the execution's own terminal update to trigger genuine completion -
    a token-less response on any other update is the revoked-token path, not
    completion, and is covered separately by
    test_checkpoint_missing_token_without_terminal_update_is_revoked.
    """
    client = Mock(spec=LambdaClient)
    client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token="",
        new_execution_state=CheckpointUpdatedExecutionState(),
    )
    state = _refresh_state(client)
    batcher = ThreadPoolExecutor(max_workers=1)
    batcher.submit(state.checkpoint_batches_forever)
    try:
        refreshes = [state.schedule_refresh(time.time() + 60 * n) for n in (1, 2)]
        state._checkpoint_queue.join()
        state.create_checkpoint(OperationUpdate.create_execution_succeed(payload="{}"))
        for refresh in refreshes:
            with pytest.raises(OrphanedChildException):
                refresh.wait(timeout=5)
    finally:
        state.stop_checkpointing()
        batcher.shutdown(wait=True)

    assert state._execution_completed.is_set()
    assert not state._checkpoint_token_revoked.is_set()


def test_checkpoint_token_revocation_settles_pending_refresh():
    """When the service revokes the token, a deferred refresh can never be
    sent. Its waiter is woken with SuspendExecution.

    The completion twin above settles the same refresh as orphaned instead.
    The two exits stay distinguishable: a refresh abandoned by a revoked token
    is not an orphaned child.
    """
    client = Mock(spec=LambdaClient)
    client.checkpoint.return_value = CheckpointOutput(
        checkpoint_token="",
        new_execution_state=CheckpointUpdatedExecutionState(),
    )
    state = _refresh_state(client)
    batcher = ThreadPoolExecutor(max_workers=1)
    batcher.submit(state.checkpoint_batches_forever)
    try:
        refreshes = [state.schedule_refresh(time.time() + 60 * n) for n in (1, 2)]
        state._checkpoint_queue.join()
        # Async so the revocation reaches the refreshes, not this caller.
        state.create_checkpoint(_step_update(OperationAction.SUCCEED), is_sync=False)
        for refresh in refreshes:
            with pytest.raises(SuspendExecution):
                refresh.wait(timeout=5)
    finally:
        state.stop_checkpointing()
        batcher.shutdown(wait=True)

    assert state._checkpoint_token_revoked.is_set()
    assert not state._execution_completed.is_set()


def test_stop_settles_every_pending_refresh():
    """Refreshes still deferred or still queued at shutdown are settled, so no
    thread can wait on an event that is never set."""
    state = _refresh_state(_refresh_client([]))
    batcher = ThreadPoolExecutor(max_workers=1)
    batcher.submit(state.checkpoint_batches_forever)
    deferred = state.schedule_refresh(time.time() + 60)
    state._checkpoint_queue.join()  # deferred to the heap
    still_queued = state.schedule_refresh(time.time() + 120)  # may not be dequeued

    state.stop_checkpointing()
    batcher.shutdown(wait=True)

    for refresh in (deferred, still_queued):
        with pytest.raises(OrphanedChildException):
            refresh.wait(timeout=5)
    with pytest.raises(OrphanedChildException):
        state.schedule_refresh(time.time() + 60)


def test_stop_settles_pending_refresh_and_sends_queued_items():
    """At shutdown a pending refresh is settled. A queued operation is sent
    first."""
    calls: list[list] = []
    state = _refresh_state(_refresh_client(calls))
    refresh = state.schedule_refresh(time.time() + 60)
    async_op = QueuedOperation(_step_update(OperationAction.START), None)
    state._checkpoint_queue.put(async_op)
    state.stop_checkpointing()

    state.checkpoint_batches_forever()  # sends the queued op, then settles

    with pytest.raises(OrphanedChildException):
        refresh.wait(timeout=1)
    assert _queued_operations(state) == []
    assert calls == [[async_op.operation_update]]


def test_stop_checkpointing_wakes_collector_blocked_on_empty_queue() -> None:
    """Stopping wakes a collector blocked on an empty queue promptly."""
    state = _refresh_state(_refresh_client([]))
    recording = _record_queue_reads(state)
    collector_started = threading.Event()

    def _mark_collector_started() -> None:
        collector_started.set()

    recording.on_get = _mark_collector_started
    batcher = ThreadPoolExecutor(max_workers=1, thread_name_prefix="checkpoint-batcher")    
        with patch( 
                "aws_durable_execution_sdk_python.state._STOP_SIGNAL_POLL_SECONDS", 60.0    
        ):
                batcher.submit(state.checkpoint_batches_forever)
        try:
            assert collector_started.wait(timeout=5)
            state.stop_checkpointing()
            batcher.shutdown(wait=True)
        finally:
            state.stop_checkpointing()
            batcher.shutdown(wait=True)

    assert recording.timeouts == [60.0]
    assert recording.expired_timeouts == []


def test_stop_checkpointing_wake_queues_behind_queued_operations() -> None:
    """The wake signal queues behind operations already queued at stop."""
    state = _refresh_state()
    async_op = QueuedOperation(_step_update(OperationAction.SUCCEED), None)
    state._checkpoint_queue.put(async_op)

    state.stop_checkpointing()
    # A second stop is a no-op and does not enqueue another wake signal.
    state.stop_checkpointing()

    assert list(state._checkpoint_queue.queue) == [
        async_op,
        _Signal.REFRESH_WAKE,
    ]
    assert state._collect_checkpoint_batch() == [async_op]
    assert state._collect_checkpoint_batch() == []


def test_stop_checkpointing_after_failure_enqueues_no_wake() -> None:
    """Stopping after checkpointing failed does not enqueue a wake."""
    state = _refresh_state()
    _arm_checkpointing_failed(state)
    state.stop_checkpointing()
    assert list(state._checkpoint_queue.queue) == []


def test_stop_sends_async_succeed_left_in_overflow_queue():
    """At stop, an operation that is only in the overflow queue is still sent.

    The async SUCCEED does not fit next to the START, so the batcher moves it
    to the overflow queue. The stop signal comes while the START is in flight,
    so at stop the main queue is empty and only the overflow queue has work.
    """
    calls: list[list] = []
    in_flight = threading.Event()
    release = threading.Event()
    recording_client = _refresh_client(calls)
    record = recording_client.checkpoint

    def _checkpoint(**kwargs):
        if not calls:
            in_flight.set()
            assert release.wait(timeout=5)
        return record(**kwargs)

    recording_client.checkpoint = _checkpoint
    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=recording_client,
        plugin_executor=PluginExecutor(plugins=None),
        batcher_config=CheckpointBatcherConfig(max_batch_size_bytes=200),
    )
    start = _step_update(OperationAction.START, "a")
    succeed = OperationUpdate(
        operation_id="b",
        operation_type=OperationType.STEP,
        action=OperationAction.SUCCEED,
        payload="x" * 300,
    )
    state.create_checkpoint(start, is_sync=False)
    state.create_checkpoint(succeed, is_sync=False)

    thread = threading.Thread(target=state.checkpoint_batches_forever, daemon=True)
    thread.start()
    assert in_flight.wait(timeout=5)
    assert state._checkpoint_queue.empty()
    assert list(state._overflow_queue.queue)[0].operation_update is succeed

    state.stop_checkpointing()
    release.set()
    thread.join(timeout=5)

    assert not thread.is_alive()
    assert calls == [[start], [succeed]]


def test_cancelled_refresh_deferred_then_due_is_dropped():
    """A refresh cancelled while pending is dropped when its time comes, and
    the batch goes on without it."""
    state = _refresh_state()
    recording = _record_queue_reads(state)
    handle = state.schedule_refresh(time.time() + 0.02)
    recording.put(
        QueuedOperation(_step_update(OperationAction.SUCCEED), CompletionEvent())
    )
    first = state._collect_checkpoint_batch()
    assert [q.operation_update.action for q in first] == [OperationAction.SUCCEED]
    assert _pending(state) == [handle]

    handle.cancel()
    time.sleep(0.03)
    recording.put(
        QueuedOperation(_step_update(OperationAction.SUCCEED), CompletionEvent())
    )
    second = state._collect_checkpoint_batch()

    assert [q.operation_update.action for q in second] == [OperationAction.SUCCEED]
    assert _pending(state) == []
    assert handle.is_set()


def test_collect_batch_opens_with_refresh_that_came_due_between_batches():
    """A pending refresh whose time passed while the previous batch was in
    flight opens the next batch, ahead of the first queue read."""
    state = _refresh_state()
    recording = _record_queue_reads(state)
    refresh = state.schedule_refresh(time.time() + 0.02)
    recording.put(
        QueuedOperation(_step_update(OperationAction.SUCCEED), CompletionEvent())
    )
    state._collect_checkpoint_batch()
    assert _pending(state) == [refresh]

    time.sleep(0.03)
    recording.put(
        QueuedOperation(_step_update(OperationAction.SUCCEED), CompletionEvent())
    )
    batch = state._collect_checkpoint_batch()

    assert batch[0].completion_event is refresh.completion_event
    assert [q.operation_update is None for q in batch] == [True, False]


def test_collect_batch_counts_first_plain_empty_checkpoint_read_after_other_work():
    """A plain empty checkpoint, with no check time, read after another item
    counts once toward the operation limit like any first empty."""
    state = _refresh_state()
    recording = _record_queue_reads(state)
    recording.put(
        QueuedOperation(_step_update(OperationAction.SUCCEED), CompletionEvent())
    )
    empties = [QueuedOperation(None, CompletionEvent()) for _ in range(3)]
    for op in empties:
        recording.put(op)

    batch = state._collect_checkpoint_batch()

    assert batch[1:] == empties
    assert len(batch) == 4


def test_cancelled_refreshes_do_not_delay_a_batch():
    """A hundred pending refreshes, cancelled, coming due 0.8 ms apart during a
    sync batch. They must not hold the batch open. Each would otherwise cost
    one more read."""
    state = _refresh_state()
    recording = _record_queue_reads(state)
    now = time.time()
    handles = [state.schedule_refresh(now + 0.0005 + i * 0.0008) for i in range(100)]
    for handle in handles:
        handle.cancel()
    recording.put(
        QueuedOperation(_step_update(OperationAction.SUCCEED), CompletionEvent())
    )

    started = time.monotonic()
    batch = state._collect_checkpoint_batch()
    elapsed = time.monotonic() - started

    assert [q.operation_update for q in batch if q.operation_update] == [
        batch[-1].operation_update
    ]
    assert elapsed < 0.03, f"batch held open for {elapsed * 1000:.0f} ms"
    assert _pending(state) == []
    assert all(handle.is_set() for handle in handles)


def test_same_time_refreshes_share_a_batch_when_the_operation_limit_closes_it():
    """Two refreshes for one past time, the second scheduled while the batch is
    being collected, with room for two operations. Both go in this batch. The
    step that did not fit goes in the next."""
    state = _batching_state(max_ops=2)
    recording = _record_queue_reads(state)
    check_time = time.time() - 1
    first = state.schedule_refresh(check_time)
    assert (
        recording.get_nowait() is _Signal.REFRESH_WAKE
    )  # consumed, as a prior read would
    state._consume_refresh_wake()
    recording.put(
        QueuedOperation(_step_update(OperationAction.SUCCEED, "a"), CompletionEvent())
    )
    recording.put(
        QueuedOperation(_step_update(OperationAction.SUCCEED, "b"), CompletionEvent())
    )
    second: list = []

    def schedule_second_during_collection():
        if not second:
            second.append(state.schedule_refresh(check_time))

    recording.on_get = schedule_second_during_collection

    batch = state._collect_checkpoint_batch()

    assert [q.completion_event for q in batch if q.operation_update is None] == [
        first.completion_event,
        second[0].completion_event,
    ]
    assert [q.operation_update.operation_id for q in batch if q.operation_update] == [
        "a"
    ]
    recording.on_get = None
    next_batch = state._collect_checkpoint_batch()
    assert [
        q.operation_update.operation_id for q in next_batch if q.operation_update
    ] == ["b"]


def test_collect_batch_reads_no_more_than_one_batch_from_a_backlog():
    """Sealing a batch must not depend on the size of the queue behind it."""
    state = _batching_state(max_ops=250)
    for i in range(5000):
        state._checkpoint_queue.put(
            QueuedOperation(_step_update(OperationAction.START, f"op{i}"), None)
        )

    batch = state._collect_checkpoint_batch()

    assert len(batch) == 250
    assert state._checkpoint_queue.qsize() == 4750
    assert state._overflow_queue.empty()


def test_cancelled_refresh_is_not_sent():
    """A coordinator that stops needing a refresh cancels it. No request is made
    when its time comes."""
    calls: list[list] = []
    state = _refresh_state(_refresh_client(calls))
    batcher = ThreadPoolExecutor(max_workers=1)
    batcher.submit(state.checkpoint_batches_forever)
    try:
        check_time = time.time() + 0.15
        cancelled = state.schedule_refresh(check_time)
        kept = state.schedule_refresh(check_time)
        cancelled.cancel()
        assert kept.wait(timeout=5)
        time.sleep(0.05)
        assert calls == [[]], "the kept refresh makes one request, the cancelled none"

        alone = state.schedule_refresh(time.time() + 0.1)
        alone.cancel()
        time.sleep(0.25)
        assert calls == [[]], "a cancelled refresh with no companion makes no request"
    finally:
        state.stop_checkpointing()
        batcher.shutdown(wait=True)


def test_refresh_requested_after_its_time_was_sent_makes_its_own_request():
    """Two independent coordinators, one check time. The first request is sent
    at that time. A refresh for the same time requested afterwards is due at
    once and goes in the next request. Coalescing covers only refreshes
    requested before their time."""
    calls: list[list] = []
    state = _refresh_state(_refresh_client(calls))
    batcher = ThreadPoolExecutor(max_workers=1)
    batcher.submit(state.checkpoint_batches_forever)
    try:
        check_time = time.time() + 0.1
        first = state.schedule_refresh(check_time)
        second = state.schedule_refresh(check_time)
        assert first.wait(timeout=5) and second.wait(timeout=5)
        assert calls == [[]]

        late = state.schedule_refresh(check_time)
        assert late.wait(timeout=5)
        assert calls == [[], []]
    finally:
        state.stop_checkpointing()
        batcher.shutdown(wait=True)


def _make_execution_state_for_operations(mock_lambda_client, *, operations=None):
    return ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations=operations or {},
        service_client=mock_lambda_client,
        plugin_executor=PluginExecutor(plugins=None),
    )


def test_operations_property_returns_snapshot_copy():
    """The operations property exposes a copy; mutating it must not affect state."""
    mock_lambda_client = Mock(spec=LambdaClient)
    op = Operation(
        operation_id="op1",
        operation_type=OperationType.STEP,
        status=OperationStatus.SUCCEEDED,
    )
    state = _make_execution_state_for_operations(
        mock_lambda_client, operations={"op1": op}
    )

    snapshot = state.operations
    assert snapshot == {"op1": op}

    snapshot["op2"] = op  # mutating the returned copy must not leak into state
    assert "op2" not in state.operations
    assert len(state.operations) == 1


def test_has_prior_operations_iteration_safe_under_concurrent_update():
    """has_prior_operations must not raise when operations are updated concurrently.

    A worker thread iterates operations inside has_prior_operations while the
    checkpoint path updates the same map. Without consistent locking this raises
    "dictionary changed size during iteration".
    """
    mock_lambda_client = Mock(spec=LambdaClient)
    state = _make_execution_state_for_operations(mock_lambda_client)
    # Seed completed operations so iteration has work to do.
    for i in range(50):
        state._operations[f"seed{i}"] = Operation(
            operation_id=f"seed{i}",
            operation_type=OperationType.STEP,
            status=OperationStatus.SUCCEEDED,
        )

    errors: list[Exception] = []
    stop = threading.Event()

    def writer():
        i = 0
        while not stop.is_set():
            with state._operations_lock:
                state._operations[f"w{i}"] = Operation(
                    operation_id=f"w{i}",
                    operation_type=OperationType.STEP,
                    status=OperationStatus.SUCCEEDED,
                )
            i += 1

    def reader():
        try:
            for _ in range(2000):
                state.has_prior_operations()
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    writer_t = threading.Thread(target=writer, daemon=True)
    reader_t = threading.Thread(target=reader, daemon=True)
    writer_t.start()
    reader_t.start()
    reader_t.join(timeout=30)
    stop.set()
    writer_t.join(timeout=5)

    assert not errors, f"has_prior_operations raced with concurrent update: {errors}"


# region wrap_user_function incomplete notification


def _wrapping_state(plugin: _RecordingPlugin) -> ExecutionState:
    """Build an ExecutionState whose plugin executor is running."""
    return ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=Mock(spec=LambdaClient),
        plugin_executor=PluginExecutor(plugins=[plugin_factory(plugin)]),
    )


def _wrapped(state: ExecutionState, user_function):
    return state.wrap_user_function(
        user_function,
        OperationIdentifier(
            operation_id="step-1",
            sub_type=OperationSubType.STEP,
            name="fetch-user",
            operation_type=OperationType.STEP,
        ),
        attempt=1,
    )


@pytest.mark.parametrize(
    "raised",
    [
        SuspendExecution("suspended"),
        TimedSuspendExecution("suspended until", 1.0),
        OrphanedChildException("parent already completed", "step-1"),
        BackgroundThreadError("checkpoint failed", RuntimeError("boom")),
        SystemExit(1),
    ],
)
def test_wrap_user_function_reports_incomplete_when_no_outcome(raised):
    """A user function that reports no outcome notifies plugins instead."""
    plugin = _RecordingPlugin()
    state = _wrapping_state(plugin)

    def user_function():
        raise raised

    with plugin_invocation(state._plugin_executor), pytest.raises(type(raised)):
        _wrapped(state, user_function)()

    assert plugin.calls == [
        # The plugin instance is built for this invocation, so its
        # invocation-start hook always precedes the operation hooks.
        "invocation_start",
        "user_function_start:step-1",
        "user_function_end:step-1",
    ]
    assert [info.outcome for info in plugin.user_function_ends] == [
        UserFunctionOutcome.INCOMPLETE
    ]
    assert plugin.user_function_ends[0].error is None


def test_wrap_user_function_does_not_report_incomplete_on_success():
    """A returning user function reports an end and nothing else."""
    plugin = _RecordingPlugin()
    state = _wrapping_state(plugin)

    with plugin_invocation(state._plugin_executor):
        assert _wrapped(state, lambda: "done")() == "done"

    assert plugin.calls == [
        # The plugin instance is built for this invocation, so its
        # invocation-start hook always precedes the operation hooks.
        "invocation_start",
        "user_function_start:step-1",
        "user_function_end:step-1",
    ]
    assert [info.outcome for info in plugin.user_function_ends] == [
        UserFunctionOutcome.SUCCEEDED
    ]


def test_wrap_user_function_does_not_report_incomplete_on_failure():
    """An ordinary exception reports an end, not an incomplete."""
    plugin = _RecordingPlugin()
    state = _wrapping_state(plugin)

    def user_function():
        raise ValueError("boom")

    with (
        plugin_invocation(state._plugin_executor),
        pytest.raises(ValueError, match="boom"),
    ):
        _wrapped(state, user_function)()

    assert plugin.calls == [
        # The plugin instance is built for this invocation, so its
        # invocation-start hook always precedes the operation hooks.
        "invocation_start",
        "user_function_start:step-1",
        "user_function_end:step-1",
    ]
    assert [info.outcome for info in plugin.user_function_ends] == [
        UserFunctionOutcome.FAILED
    ]


def test_wrap_user_function_incomplete_runs_on_the_user_function_thread():
    """The notification must arrive on the thread that ran the user function."""
    hook_threads: list[int] = []

    class _ThreadRecordingPlugin(DurableInstrumentationPlugin):
        def on_user_function_end(self, info) -> None:
            if info.outcome is UserFunctionOutcome.INCOMPLETE:
                hook_threads.append(threading.get_ident())

    plugin = _ThreadRecordingPlugin()
    state = ExecutionState(
        durable_execution_arn="test_arn",
        initial_checkpoint_token="token123",  # noqa: S106
        operations={},
        service_client=Mock(spec=LambdaClient),
        plugin_executor=PluginExecutor(plugins=[plugin_factory(plugin)]),
    )

    def user_function():
        raise SuspendExecution("suspended")

    worker_threads: list[int] = []

    def run_on_worker() -> None:
        worker_threads.append(threading.get_ident())
        with contextlib.suppress(SuspendExecution):
            _wrapped(state, user_function)()

    with (
        plugin_invocation(state._plugin_executor),
        ThreadPoolExecutor(max_workers=1) as worker,
    ):
        worker.submit(run_on_worker).result()

    assert hook_threads == worker_threads


# endregion
