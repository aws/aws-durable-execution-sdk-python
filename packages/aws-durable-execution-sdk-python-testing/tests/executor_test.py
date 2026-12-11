"""Unit tests for executor module."""

import asyncio
import re
import threading
import time
from dataclasses import replace
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import ANY, Mock, patch

import pytest

from aws_durable_execution_sdk_python.execution import (
    DurableExecutionInvocationOutput,
    InvocationStatus,
)
from aws_durable_execution_sdk_python.lambda_service import (
    CallbackOptions,
    OperationUpdate,
    OperationAction,
    OperationType,
    Operation,
    OperationStatus,
    CallbackDetails,
)
from aws_durable_execution_sdk_python.lambda_service import (
    ErrorObject,
    ExecutionDetails,
)
from aws_durable_execution_sdk_python.lambda_service import (
    DistributedMapCompletionConfig,
    DistributedMapDetails,
    DistributedMapFunctionResponseType,
    DistributedMapInlineSourceConfig,
    DistributedMapOptions,
    DistributedMapProcessorConfig,
    DistributedMapResultCollectionConfig,
    DistributedMapResultCollectionMode,
    DistributedMapResultItem,
    DistributedMapSourceConfig,
    DistributedMapSourceType,
)
from aws_durable_execution_sdk_python.config import DistributedMapItemStatus
from aws_durable_execution_sdk_python import (
    process_distributed_map_items,
)
from aws_durable_execution_sdk_python.dmap.models import DistributedMapRunArn
from aws_durable_execution_sdk_python_testing.exceptions import (
    IllegalStateException,
    InvalidParameterValueException,
    ResourceNotFoundException,
)
from aws_durable_execution_sdk_python_testing.child_dispatcher import KnownOutcome
from aws_durable_execution_sdk_python_testing.child_dispatcher import (
    FunctionRegistry,
)
from aws_durable_execution_sdk_python_testing.clock import RealClock, SkipClock
from aws_durable_execution_sdk_python_testing.dmap import engine as engine_module
from aws_durable_execution_sdk_python_testing.dmap.engine import (
    DistributedMapEngine,
)
from aws_durable_execution_sdk_python_testing.dmap.state import INTERNAL_ERROR_MESSAGE
from aws_durable_execution_sdk_python_testing.dmap.invoker import (
    InProcessDistributedMapFunctions,
)
from aws_durable_execution_sdk_python_testing.execution import (
    ExecutionStatus,
    Execution,
)
from aws_durable_execution_sdk_python_testing.executor import (
    Executor,
    InvocationState,
)
from aws_durable_execution_sdk_python_testing.invoker import InvokeResponse
from aws_durable_execution_sdk_python_testing.model import (
    EventResults,
    ListDurableExecutionsResponse,
    SendDurableExecutionCallbackFailureResponse,
    SendDurableExecutionCallbackHeartbeatResponse,
    SendDurableExecutionCallbackSuccessResponse,
    StartDurableExecutionInput,
    StopDurableExecutionResponse,
)
from aws_durable_execution_sdk_python_testing.observer import (
    ExecutionObserver,
)
from aws_durable_execution_sdk_python_testing.stores.filesystem import (
    FileSystemExecutionStore,
)
from aws_durable_execution_sdk_python_testing.stores.memory import (
    InMemoryExecutionStore,
)
from aws_durable_execution_sdk_python_testing.token import (
    CallbackToken,
    CheckpointToken,
)
from aws_durable_execution_sdk_python_testing.worker.checkpoint_tasks import (
    CallableTask,
)


class MockExecutionObserver(ExecutionObserver):
    """Mock observer to capture execution events through public callbacks."""

    def __init__(self):
        self.completed_executions = {}
        self.failed_executions = {}
        self.wait_timers = {}
        self.retry_schedules = {}
        self.callback_creations = {}
        self.chained_invoke_starts = {}
        self.distributed_map_starts = {}

    def on_completed(self, execution_arn: str, result: str | None = None) -> None:
        """Capture completion events."""
        self.completed_executions[execution_arn] = result

    def on_failed(self, execution_arn: str, error: ErrorObject | None) -> None:
        """Capture failure events."""
        self.failed_executions[execution_arn] = error

    def on_callback_created(
        self,
        execution_arn: str,
        operation_id: str,
        callback_options: CallbackOptions | None,
        callback_token: CallbackToken,
    ) -> None:
        """Capture callback creation events."""
        self.callback_creations[execution_arn] = {
            "operation_id": operation_id,
            "callback_id": callback_token.to_str(),
        }

    def on_chained_invoke_started(
        self,
        execution_arn: str,
        operation_id: str,
        function_name: str,
        tenant_id: str | None,
        payload: str | None,
    ) -> None:
        """Capture chained invoke dispatch events."""
        self.chained_invoke_starts[execution_arn] = {
            "operation_id": operation_id,
            "function_name": function_name,
            "tenant_id": tenant_id,
            "payload": payload,
        }

    def on_distributed_map_started(
        self,
        execution_arn: str,
        operation_id: str,
        options: DistributedMapOptions,
    ) -> None:
        """Capture distributed map start events."""
        self.distributed_map_starts[execution_arn] = {
            "operation_id": operation_id,
            "options": options,
        }

    def on_callback_completed(
        self, execution_arn: str, operation_id: str, callback_id: str
    ) -> None:
        """Capture callback completion events."""
        pass  # Not needed for current tests

    def on_timed_out(self, execution_arn: str, error: ErrorObject) -> None:
        """Capture timeout events."""
        pass  # Not needed for current tests

    def on_stopped(self, execution_arn: str, error: ErrorObject) -> None:
        """Capture stop events."""
        pass  # Not needed for current tests


@pytest.fixture
def test_observer():
    return MockExecutionObserver()


@pytest.fixture
def mock_store():
    return Mock()


@pytest.fixture
def mock_scheduler():
    return Mock()


@pytest.fixture
def mock_invoker():
    return Mock()


@pytest.fixture
def mock_checkpoint_processor():
    return Mock()


@pytest.fixture
def executor(mock_store, mock_scheduler, mock_invoker, mock_checkpoint_processor):
    return Executor(mock_store, mock_scheduler, mock_invoker, mock_checkpoint_processor)


@pytest.fixture
def start_input():
    return StartDurableExecutionInput(
        account_id="123456789012",
        function_name="test-function",
        function_qualifier="$LATEST",
        execution_name="test-execution",
        execution_timeout_seconds=300,
        execution_retention_period_days=7,
    )


@pytest.fixture
def mock_execution():
    execution = Mock(spec=Execution)
    execution.is_paused = False
    execution.durable_execution_arn = "arn:aws:lambda:us-east-1:123456789012:function:test-function:execution:test-execution"
    execution.is_complete = False
    execution.consecutive_failed_invocation_attempts = 0
    execution.start_input = Mock()
    execution.start_input.function_name = "test-function"
    return execution


def _invalid_output_error(message: str) -> ErrorObject:
    """The error the service fails an execution with for an invalid output."""
    return ErrorObject(
        message=message,
        type="InvalidParameterValueException",
        data=None,
        stack_trace=None,
    )


def test_init(mock_store, mock_scheduler, mock_invoker, mock_checkpoint_processor):
    # Test that Executor can be constructed with dependencies
    # Dependency injection is implementation detail - test behavior instead
    executor = Executor(
        mock_store, mock_scheduler, mock_invoker, mock_checkpoint_processor
    )

    # Verify executor is properly initialized by testing it can perform basic operations
    assert executor is not None

    # Test that the executor uses the injected dependencies by verifying behavior
    # This will be covered by other tests that exercise the executor's functionality


@patch("aws_durable_execution_sdk_python_testing.executor.Execution")
def test_start_execution(
    mock_execution_class, executor, start_input, mock_store, mock_scheduler
):
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution_class.new.return_value = mock_execution
    mock_event = Mock()
    mock_scheduler.create_event.return_value = mock_event

    with patch.object(executor, "_invoke_execution") as mock_invoke:
        result = executor.start_execution(start_input)

    # Test observable behavior through public API
    # The executor should generate an invocation_id if not provided
    call_args = mock_execution_class.new.call_args
    actual_input = call_args.kwargs["input"]

    # Verify all fields match except invocation_id should be generated
    assert actual_input.account_id == start_input.account_id
    assert actual_input.function_name == start_input.function_name
    assert actual_input.function_qualifier == start_input.function_qualifier
    assert actual_input.execution_name == start_input.execution_name
    assert (
        actual_input.execution_timeout_seconds == start_input.execution_timeout_seconds
    )
    assert (
        actual_input.execution_retention_period_days
        == start_input.execution_retention_period_days
    )
    assert actual_input.invocation_id is not None  # Should be generated
    assert actual_input.trace_fields == start_input.trace_fields
    assert actual_input.tenant_id == start_input.tenant_id
    assert actual_input.input == start_input.input
    mock_execution.start.assert_called_once()
    mock_store.save.assert_called_once_with(mock_execution)
    mock_scheduler.create_event.assert_called_once()

    # Verify execution timeout was scheduled
    assert mock_scheduler.call_later.called
    timeout_call = mock_scheduler.call_later.call_args
    assert timeout_call.kwargs["delay"] == start_input.execution_timeout_seconds
    assert timeout_call.kwargs["completion_event"] == mock_event

    mock_invoke.assert_called_once_with("test-arn")
    assert result.execution_arn == "test-arn"

    # Test that completion event was created by verifying wait_until_complete works
    # This tests the same functionality without accessing private members
    mock_event.wait.return_value = True
    wait_result = executor.wait_until_complete("test-arn", timeout=1)
    assert wait_result is True
    mock_event.wait.assert_called_once_with(1)


@patch("aws_durable_execution_sdk_python_testing.executor.Execution")
def test_start_execution_with_provided_invocation_id(
    mock_execution_class, executor, mock_store, mock_scheduler
):
    # Create input with invocation_id already provided
    provided_invocation_id = "user-provided-id-123"
    start_input = StartDurableExecutionInput(
        account_id="123456789012",
        function_name="test-function",
        function_qualifier="$LATEST",
        execution_name="test-execution",
        execution_timeout_seconds=300,
        execution_retention_period_days=7,
        invocation_id=provided_invocation_id,
    )

    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution_class.new.return_value = mock_execution
    mock_event = Mock()
    mock_scheduler.create_event.return_value = mock_event

    with patch.object(executor, "_invoke_execution") as mock_invoke:
        result = executor.start_execution(start_input)

    # Should use the provided invocation_id unchanged
    mock_execution_class.new.assert_called_once_with(input=start_input)
    mock_execution.start.assert_called_once()
    mock_store.save.assert_called_once_with(mock_execution)
    mock_scheduler.create_event.assert_called_once()
    mock_invoke.assert_called_once_with("test-arn")
    assert result.execution_arn == "test-arn"

    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_store.load.return_value = mock_execution

    result = executor.get_execution("test-arn")

    mock_store.load.assert_any_call("test-arn")
    assert result == mock_execution


def test_should_complete_workflow_with_error_when_invocation_fails(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """Test that failed invocation responses trigger workflow completion with error."""
    # Arrange
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = False
    mock_execution.start_input = start_input
    mock_execution.consecutive_failed_invocation_attempts = 0

    # Mock invoker to return failed response
    mock_invocation_input = Mock()
    mock_invoker.create_invocation_input.return_value = mock_invocation_input
    failed_response = DurableExecutionInvocationOutput(
        status=InvocationStatus.FAILED, error=ErrorObject.from_message("Test error")
    )
    mock_invoker.invoke.return_value = InvokeResponse(
        invocation_output=failed_response, request_id="test-request-id"
    )

    # Mock execution creation and store behavior
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution
        mock_store.load.return_value = mock_execution

        # Mock the workflow completion methods
        with patch.object(executor, "fail_execution") as mock_fail:
            # Act - trigger invocation through public start_execution method
            executor.start_execution(start_input)

            # Get the handler that was passed to the scheduler and execute it manually
            assert mock_scheduler.call_later.call_count >= 1
            handler = mock_scheduler.call_later.call_args_list[-1][0][0]

            # Execute the handler to trigger the invocation logic
            import asyncio

            asyncio.run(handler())

        # Assert - verify workflow was completed with error
        mock_fail.assert_called_once_with("test-arn", failed_response.error)


def test_validate_invocation_response_failed_without_error_still_fails():
    """FAILED without an error must fail (not succeed), preserving the null error."""

    store = InMemoryExecutionStore()
    executor = Executor(store, Mock(), Mock(), Mock())

    start_input = StartDurableExecutionInput(
        account_id="123456789012",
        function_name="test-function",
        function_qualifier="$LATEST",
        execution_name="test-execution",
        execution_timeout_seconds=300,
        execution_retention_period_days=7,
        invocation_id="test-invocation-id",
    )
    execution = Execution.new(start_input)
    execution.start()
    store.save(execution)

    response = DurableExecutionInvocationOutput(
        status=InvocationStatus.FAILED, error=None
    )

    executor._validate_invocation_response_and_store(  # noqa: SLF001
        execution.durable_execution_arn, response, execution
    )

    stored = store.load(execution.durable_execution_arn)
    assert stored.is_complete is True
    assert stored.close_status is not None
    assert stored.close_status is ExecutionStatus.FAILED
    assert stored.result is not None
    assert stored.result.status is InvocationStatus.FAILED
    assert stored.result.error is None


def test_should_complete_workflow_with_result_when_invocation_succeeds(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """Test that successful invocation responses trigger workflow completion with result."""
    # Arrange
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = False
    mock_execution.start_input = start_input
    mock_execution.consecutive_failed_invocation_attempts = 0

    # Mock invoker to return successful response
    mock_invocation_input = Mock()
    mock_invoker.create_invocation_input.return_value = mock_invocation_input
    success_response = DurableExecutionInvocationOutput(
        status=InvocationStatus.SUCCEEDED, result="success result"
    )
    mock_invoker.invoke.return_value = InvokeResponse(
        invocation_output=success_response, request_id="test-request-id"
    )

    # Mock execution creation and store behavior
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution
        mock_store.load.return_value = mock_execution

        # Mock the workflow completion methods
        with patch.object(executor, "complete_execution") as mock_complete:
            # Act - trigger invocation through public start_execution method
            executor.start_execution(start_input)

            # Get the handler that was passed to the scheduler and execute it manually
            assert mock_scheduler.call_later.call_count >= 1
            handler = mock_scheduler.call_later.call_args_list[-1][0][0]

            # Execute the handler to trigger the invocation logic
            import asyncio

            asyncio.run(handler())

        # Assert - verify workflow was completed with result
        mock_complete.assert_called_once_with("test-arn", "success result")


def test_should_handle_pending_status_when_operations_exist(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """Test that pending invocation responses are handled when operations exist."""
    # Arrange
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.has_deferred_invocation = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = False
    mock_execution.start_input = start_input
    mock_execution.consecutive_failed_invocation_attempts = 0
    mock_execution.has_pending_operations.return_value = True

    # Mock invoker to return pending response
    mock_invocation_input = Mock()
    mock_invoker.create_invocation_input.return_value = mock_invocation_input
    pending_response = DurableExecutionInvocationOutput(status=InvocationStatus.PENDING)
    mock_invoker.invoke.return_value = InvokeResponse(
        invocation_output=pending_response, request_id="test-request-id"
    )

    # Mock execution creation and store behavior
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution
        mock_store.load.return_value = mock_execution

        # Act - trigger invocation through public start_execution method
        executor.start_execution(start_input)

        # Get the handler that was passed to the scheduler and execute it manually
        assert mock_scheduler.call_later.call_count >= 1
        handler = mock_scheduler.call_later.call_args_list[-1][0][0]

        # Execute the handler to trigger the invocation logic
        import asyncio

        asyncio.run(handler())

    # Assert - verify pending operations were checked
    mock_execution.has_pending_operations.assert_called_once_with(mock_execution)


def test_should_ignore_response_when_execution_already_complete(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """Test that responses are ignored when execution is already complete."""
    # Arrange
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = True  # Already complete
    mock_execution.start_input = start_input

    # Mock invoker - this shouldn't be called since execution is complete
    mock_invoker.create_invocation_input.return_value = Mock()
    mock_invoker.invoke.return_value = (
        DurableExecutionInvocationOutput(status=InvocationStatus.SUCCEEDED),
        "test-request-id",
    )

    # Mock execution creation and store behavior
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution
        mock_store.load.return_value = mock_execution

        # Act - trigger invocation through public start_execution method
        executor.start_execution(start_input)

        # Get the handler that was passed to the scheduler and execute it manually
        assert mock_scheduler.call_later.call_count >= 1
        handler = mock_scheduler.call_later.call_args_list[-1][0][0]

        # Execute the handler to trigger the invocation logic
        import asyncio

        asyncio.run(handler())

    # Assert - verify invoker was not called since execution was already complete
    mock_invoker.create_invocation_input.assert_not_called()
    mock_invoker.invoke.assert_not_called()


def test_should_fail_when_response_has_no_status(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """Test that invocation responses without status fail the execution without a retry."""
    # Arrange
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = False
    mock_execution.start_input = start_input
    mock_execution.consecutive_failed_invocation_attempts = 0

    # Mock invoker to return response without status
    mock_invocation_input = Mock()
    mock_invoker.create_invocation_input.return_value = mock_invocation_input
    no_status_response = DurableExecutionInvocationOutput(status=None)
    mock_invoker.invoke.return_value = InvokeResponse(
        invocation_output=no_status_response, request_id="test-request-id"
    )

    # Mock execution creation and store behavior
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution
        mock_store.load.return_value = mock_execution

        with patch.object(executor, "fail_execution") as mock_fail:
            # Act - trigger invocation through public start_execution method
            executor.start_execution(start_input)

            # Get the handler that was passed to the scheduler and execute it manually
            assert mock_scheduler.call_later.call_count >= 1
            handler = mock_scheduler.call_later.call_args_list[-1][0][0]

            # Execute the handler to trigger the invocation logic
            asyncio.run(handler())

        # Assert - verify the execution failed at once, as the service does
        mock_fail.assert_called_once_with(
            "test-arn", _invalid_output_error("Response status is required")
        )
        assert mock_execution.consecutive_failed_invocation_attempts == 0
        # Verify no retry was scheduled (call_later is called 2 times: timeout + initial)
        assert mock_scheduler.call_later.call_count == 2


def test_should_fail_when_failed_response_has_result(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """Test that failed responses with result fail the execution without a retry."""
    # Arrange
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = False
    mock_execution.start_input = start_input
    mock_execution.consecutive_failed_invocation_attempts = 0

    # Mock invoker to return invalid failed response (with result)
    mock_invocation_input = Mock()
    mock_invoker.create_invocation_input.return_value = mock_invocation_input
    invalid_response = DurableExecutionInvocationOutput(
        status=InvocationStatus.FAILED, result="should not have result"
    )
    mock_invoker.invoke.return_value = InvokeResponse(
        invocation_output=invalid_response, request_id="test-request-id"
    )

    # Mock execution creation and store behavior
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution
        mock_store.load.return_value = mock_execution

        with patch.object(executor, "fail_execution") as mock_fail:
            # Act - trigger invocation through public start_execution method
            executor.start_execution(start_input)

            # Get the handler that was passed to the scheduler and execute it manually
            assert mock_scheduler.call_later.call_count >= 1
            handler = mock_scheduler.call_later.call_args_list[-1][0][0]

            # Execute the handler to trigger the invocation logic
            asyncio.run(handler())

        # Assert - verify the execution failed at once, as the service does
        mock_fail.assert_called_once_with(
            "test-arn",
            _invalid_output_error("Cannot provide a Result for FAILED status."),
        )
        assert mock_execution.consecutive_failed_invocation_attempts == 0
        # Verify no retry was scheduled (call_later is called 2 times: timeout + initial)
        assert mock_scheduler.call_later.call_count == 2


def test_should_fail_when_success_response_has_error(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """Test that successful responses with error fail the execution without a retry."""
    # Arrange
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = False
    mock_execution.start_input = start_input
    mock_execution.consecutive_failed_invocation_attempts = 0

    # Mock invoker to return invalid success response (with error)
    mock_invocation_input = Mock()
    mock_invoker.create_invocation_input.return_value = mock_invocation_input
    invalid_response = DurableExecutionInvocationOutput(
        status=InvocationStatus.SUCCEEDED,
        error=ErrorObject.from_message("should not have error"),
    )
    mock_invoker.invoke.return_value = InvokeResponse(
        invocation_output=invalid_response, request_id="test-request-id"
    )

    # Mock execution creation and store behavior
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution
        mock_store.load.return_value = mock_execution

        with patch.object(executor, "fail_execution") as mock_fail:
            # Act - trigger invocation through public start_execution method
            executor.start_execution(start_input)

            # Get the handler that was passed to the scheduler and execute it manually
            assert mock_scheduler.call_later.call_count >= 1
            handler = mock_scheduler.call_later.call_args_list[-1][0][0]

            # Execute the handler to trigger the invocation logic
            asyncio.run(handler())

        # Assert - verify the execution failed at once, as the service does
        mock_fail.assert_called_once_with(
            "test-arn",
            _invalid_output_error("Cannot provide an Error for SUCCEEDED status."),
        )
        assert mock_execution.consecutive_failed_invocation_attempts == 0
        # Verify no retry was scheduled (call_later is called 2 times: timeout + initial)
        assert mock_scheduler.call_later.call_count == 2


def test_should_retry_when_pending_response_has_no_operations(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """Test that pending responses without operations trigger retry logic."""
    # Arrange
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.has_deferred_invocation = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = False
    mock_execution.start_input = start_input
    mock_execution.consecutive_failed_invocation_attempts = 0
    mock_execution.seq_counter = 0
    mock_execution.has_pending_operations.return_value = False  # No pending operations
    mock_execution.handler_seen_seq = 0
    mock_execution.has_unseen_changes.return_value = False

    # Mock invoker to return pending response
    mock_invocation_input = Mock()
    mock_invoker.create_invocation_input.return_value = mock_invocation_input
    pending_response = DurableExecutionInvocationOutput(status=InvocationStatus.PENDING)
    mock_invoker.invoke.return_value = InvokeResponse(
        invocation_output=pending_response, request_id="test-request-id"
    )

    # Mock execution creation and store behavior
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution
        mock_store.load.return_value = mock_execution

        # Act - trigger invocation through public start_execution method
        executor.start_execution(start_input)

        # Get the handler that was passed to the scheduler and execute it manually
        assert mock_scheduler.call_later.call_count >= 1
        handler = mock_scheduler.call_later.call_args_list[-1][0][0]

        # Execute the handler to trigger the invocation logic
        asyncio.run(handler())

        # Assert - verify retry was triggered due to validation error
        assert mock_execution.consecutive_failed_invocation_attempts == 1
        mock_store.save.assert_called_with(mock_execution)
        # Verify retry was scheduled (call_later should be called 3 times: timeout + initial + retry)
        assert mock_scheduler.call_later.call_count == 3


def test_pending_response_is_valid_when_an_operation_completed_after_the_handler_saw_it(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """An operation that completes between the handler's return and the
    response check leaves no pending operation, but a change after the
    invocation's input was built: PENDING is accepted and the execution
    is re-invoked instead of counted as a failed attempt."""
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.has_deferred_invocation = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = False
    mock_execution.start_input = start_input
    mock_execution.consecutive_failed_invocation_attempts = 0
    mock_execution.has_pending_operations.return_value = False
    mock_execution.has_unseen_changes.return_value = True
    mock_execution.needs_reinvoke = True

    mock_invoker.create_invocation_input.return_value = Mock()
    mock_invoker.invoke.return_value = InvokeResponse(
        invocation_output=DurableExecutionInvocationOutput(
            status=InvocationStatus.PENDING
        ),
        request_id="test-request-id",
    )

    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution
        mock_store.load.return_value = mock_execution

        executor.start_execution(start_input)
        handler = mock_scheduler.call_later.call_args_list[-1][0][0]
        asyncio.run(handler())

        mock_execution.record_successful_invocation.assert_called_once_with()
        assert mock_execution.consecutive_failed_invocation_attempts == 0
        # timeout + initial invocation + the re-invoke, with no retry delay
        assert mock_scheduler.call_later.call_count == 3
        assert mock_scheduler.call_later.call_args_list[-1].kwargs["delay"] == 0


def test_begin_invocation_watermark_predates_a_completion_queued_behind_it(
    executor, mock_store, mock_invoker, start_input
):
    """Building the input sets the handler's watermark to the counter. A
    completion applied to the same object afterward lies past it."""
    execution = Execution.new(start_input)
    execution.operations.append(
        Operation(
            operation_id="invoke-1",
            operation_type=OperationType.CHAINED_INVOKE,
            status=OperationStatus.STARTED,
        )
    )
    mock_store.load.return_value = execution
    mock_invoker.create_invocation_input.return_value = Mock()

    claim = executor._begin_invocation(execution.durable_execution_arn)  # noqa: SLF001
    assert claim is not None
    watermark = execution.handler_seen_seq
    assert watermark == execution.seq_counter
    assert not execution.has_unseen_changes()

    execution.complete_chained_invoke("invoke-1", OperationStatus.SUCCEEDED, result="1")
    assert execution.handler_seen_seq == watermark
    assert execution.has_unseen_changes()


def test_pending_response_with_only_input_time_state_is_still_an_error(
    executor, mock_store, start_input
):
    """Operations the invocation input already delivered are covered by the
    watermark the input set, so a no-pending PENDING is rejected rather than
    accepted without a re-invoke."""
    execution = Execution.new(start_input)
    execution.operations.append(
        Operation(
            operation_id="invoke-1",
            operation_type=OperationType.CHAINED_INVOKE,
            status=OperationStatus.STARTED,
        )
    )
    execution.complete_chained_invoke("invoke-1", OperationStatus.SUCCEEDED, result="1")
    assert execution.has_unseen_changes()
    execution.mark_state_delivered()

    with pytest.raises(
        InvalidParameterValueException,
        match="no pending operations",
    ):
        executor._validate_invocation_response_and_store(  # noqa: SLF001
            execution.durable_execution_arn,
            DurableExecutionInvocationOutput(status=InvocationStatus.PENDING),
            execution,
        )


def test_pending_response_is_an_error_when_the_handler_saw_the_completion(
    executor, mock_store, start_input
):
    """A completion after the input that a checkpoint response already
    delivered leaves nothing to re-invoke for, so PENDING is rejected."""
    execution = Execution.new(start_input)
    execution.operations.append(
        Operation(
            operation_id="invoke-1",
            operation_type=OperationType.CHAINED_INVOKE,
            status=OperationStatus.STARTED,
        )
    )
    execution.mark_state_delivered()
    execution.complete_chained_invoke("invoke-1", OperationStatus.SUCCEEDED, result="1")
    execution.handler_seen_seq = execution.seq_counter

    with pytest.raises(
        InvalidParameterValueException,
        match="no pending operations",
    ):
        executor._validate_invocation_response_and_store(  # noqa: SLF001
            execution.durable_execution_arn,
            DurableExecutionInvocationOutput(status=InvocationStatus.PENDING),
            execution,
        )


def test_invoke_handler_success(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """Test successful invocation through public API."""
    # Arrange
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = False
    mock_execution.start_input = start_input
    mock_execution.region = "us-west-2"

    mock_invocation_input = Mock()
    mock_invoker.create_invocation_input.return_value = mock_invocation_input
    mock_response = DurableExecutionInvocationOutput(
        status=InvocationStatus.SUCCEEDED, result="test"
    )
    mock_invoker.invoke.return_value = InvokeResponse(
        invocation_output=mock_response, request_id="test-request-id"
    )

    # Mock execution creation and store behavior
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution
        mock_store.load.return_value = mock_execution

        # Act - trigger invocation through public start_execution method
        executor.start_execution(start_input)

        # Get the handler that was passed to the scheduler and execute it manually
        assert mock_scheduler.call_later.call_count >= 1
        handler = mock_scheduler.call_later.call_args_list[-1][0][0]

        # Execute the handler to trigger the invocation logic
        asyncio.run(handler())

    # Verify the invocation process was executed
    mock_invoker.create_invocation_input.assert_called_once_with(
        execution=mock_execution
    )
    mock_invoker.invoke.assert_called_once_with(
        "test-function",
        mock_invocation_input,
        None,
        tenant_id=None,
        account_id="123456789012",
        region_name="us-west-2",
    )


def test_invoke_handler_execution_already_complete(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """Test that completed executions are handled properly through public API."""
    # Arrange
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = True
    mock_execution.start_input = start_input

    # Mock execution creation and store behavior
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution
        mock_store.load.return_value = mock_execution

        # Act - trigger invocation through public start_execution method
        executor.start_execution(start_input)

        # Get the handler that was passed to the scheduler and execute it manually
        assert mock_scheduler.call_later.call_count >= 1
        handler = mock_scheduler.call_later.call_args_list[-1][0][0]

        # Execute the handler to trigger the invocation logic
        asyncio.run(handler())

    # Verify store was accessed to check execution status
    mock_store.load.assert_called_with("test-arn")


def test_invoke_handler_execution_completed_during_invocation(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """Test execution completing during invocation through public API."""
    # Arrange
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = False
    mock_execution.start_input = start_input

    mock_invocation_input = Mock()
    mock_invoker.create_invocation_input.return_value = mock_invocation_input
    mock_response = Mock()
    mock_invoker.invoke.return_value = InvokeResponse(
        invocation_output=mock_response, request_id="test-request-id"
    )

    # Create a completed execution mock
    completed_execution = Mock()
    completed_execution.is_paused = False
    completed_execution.durable_execution_arn = "test-arn"
    completed_execution.is_complete = True
    completed_execution.start_input = start_input

    # Invoke loads the store several times (begin, status refresh, finish):
    # return incomplete first then completed, and never let the side_effect
    # iterator exhaust. An exhausted side_effect raises StopIteration, which
    # cannot cross an asyncio future and hangs the run under Python 3.11.
    _loads = iter([mock_execution])
    mock_store.load.side_effect = lambda *a, **k: next(_loads, completed_execution)

    # Mock execution creation
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution

        # Act - trigger invocation through public start_execution method
        executor.start_execution(start_input)

        # Get the handler that was passed to the scheduler and execute it manually
        assert mock_scheduler.call_later.call_count >= 1
        handler = mock_scheduler.call_later.call_args_list[-1][0][0]

        # Execute the handler to trigger the invocation logic
        asyncio.run(handler())

    # Verify the execution was checked for completion
    assert mock_store.load.call_count >= 2


def test_invoke_handler_resource_not_found(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """Test resource not found handling causes workflow failure through public API."""
    # Arrange
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = False
    mock_execution.start_input = start_input

    mock_invoker.create_invocation_input.side_effect = ResourceNotFoundException(
        "Function not found"
    )

    # Mock execution creation and store behavior
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution
        mock_store.load.return_value = mock_execution

        # Mock the public fail_execution method to verify it gets called
        with patch.object(executor, "fail_execution") as mock_fail:
            # Act - trigger invocation through public start_execution method
            executor.start_execution(start_input)

            # Get the handler that was passed to the scheduler and execute it manually
            assert mock_scheduler.call_later.call_count >= 1
            handler = mock_scheduler.call_later.call_args_list[-1][0][0]

            # Execute the handler to trigger the invocation logic
            asyncio.run(handler())

        # Assert - verify workflow failure was triggered through public API
        mock_fail.assert_called_once()
        # Verify the error keeps the Lambda API error code and message, so a
        # parent chained invoke sees ResourceNotFoundException.
        call_args = mock_fail.call_args
        assert call_args[0][0] == "test-arn"  # execution_arn is first positional arg
        error = call_args[0][1]
        assert error.type == "ResourceNotFoundException"
        assert error.message == "Function not found"


def test_invoke_handler_general_exception(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """Test general exception handling triggers retry through public API."""
    # Arrange
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = False
    mock_execution.start_input = start_input
    mock_execution.consecutive_failed_invocation_attempts = 0

    # Configure invoker to fail
    mock_invoker.create_invocation_input.side_effect = Exception("General error")

    # Mock execution creation and store behavior
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution
        mock_store.load.return_value = mock_execution

        # Act - trigger invocation through public start_execution method
        executor.start_execution(start_input)

        # Get the handler that was passed to the scheduler and execute it manually
        assert mock_scheduler.call_later.call_count >= 1
        handler = mock_scheduler.call_later.call_args_list[-1][0][0]

        # Execute the handler to trigger the invocation logic
        asyncio.run(handler())

        # Assert - verify retry was scheduled through observable behavior
        assert mock_execution.consecutive_failed_invocation_attempts == 1
        mock_store.save.assert_called_with(mock_execution)
        # Verify retry was scheduled (call_later should be called 3 times: timeout + initial + retry)
        assert mock_scheduler.call_later.call_count == 3


def test_invoke_execution_through_start_execution(
    executor, mock_scheduler, start_input
):
    """Test execution invocation behavior through public start_execution method."""
    mock_event = Mock()
    mock_scheduler.create_event.return_value = mock_event

    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution = Mock()
        mock_execution.is_paused = False
        mock_execution.durable_execution_arn = "test-arn"
        mock_execution_class.new.return_value = mock_execution

        # Start execution which internally calls _invoke_execution
        executor.start_execution(start_input)

    # Verify scheduler was called with the completion event
    mock_scheduler.call_later.assert_called()
    args = mock_scheduler.call_later.call_args
    assert args[1]["delay"] == 0  # Initial invocation has no delay
    assert args[1]["completion_event"] == mock_event


def test_should_complete_workflow_successfully_through_public_api(
    executor, mock_store, mock_execution
):
    """Test workflow completion through public complete_execution method."""
    # Arrange
    mock_execution.result = "test result"  # Mock result after completion
    mock_store.load.return_value = mock_execution

    with patch.object(executor, "_complete_events") as mock_complete_events:
        # Act - Use public API to complete workflow
        executor.complete_execution("test-arn", "result")

    # Assert - Verify final execution status and stored results
    mock_store.load.assert_any_call(execution_arn="test-arn")
    mock_execution.complete_success.assert_called_once_with(result="result", now=ANY)
    mock_store.update.assert_called_once_with(mock_execution)
    mock_complete_events.assert_called_once_with(execution_arn="test-arn")


def test_should_complete_workflow_with_failure_through_public_api(
    executor, mock_store, mock_execution
):
    """Test workflow failure completion through public fail_execution method."""
    # Arrange
    error = ErrorObject.from_message("test error")
    mock_execution.result = "error result"  # Mock result after failure
    mock_store.load.return_value = mock_execution

    with patch.object(executor, "_complete_events") as mock_complete_events:
        # Act - Use public API to fail workflow
        executor.fail_execution("test-arn", error)

    # Assert - Verify final execution status and stored error
    mock_store.load.assert_any_call(execution_arn="test-arn")
    mock_execution.complete_fail.assert_called_once_with(error=error, now=ANY)
    mock_store.update.assert_called_once_with(mock_execution)
    mock_complete_events.assert_called_once_with(execution_arn="test-arn")


def test_should_handle_workflow_completion_state_through_public_api(
    executor, mock_store, mock_execution
):
    """Test workflow completion behavior and state management through public API."""
    # Arrange
    mock_execution.result = "final result"  # Mock result after completion
    mock_store.load.return_value = mock_execution

    with patch.object(executor, "_complete_events") as mock_complete_events:
        # Act - Complete workflow through public API
        executor.complete_execution("test-arn", "result")

    # Assert - Verify completion was processed and observer notifications sent
    mock_store.load.assert_any_call(execution_arn="test-arn")
    mock_execution.complete_success.assert_called_once_with(result="result", now=ANY)
    mock_store.update.assert_called_once_with(mock_execution)
    mock_complete_events.assert_called_once_with(execution_arn="test-arn")


def test_should_fail_execution_when_function_not_found(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """Test that workflow fails when function is not found during invocation."""
    # Arrange
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = False
    mock_execution.start_input = start_input
    mock_execution.consecutive_failed_invocation_attempts = 0

    # Mock invoker to raise function not found error
    mock_invoker.create_invocation_input.side_effect = ResourceNotFoundException(
        "Function not found: test_function"
    )

    # Mock execution creation and store behavior
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution
        mock_store.load.return_value = mock_execution

        with patch.object(executor, "fail_execution") as mock_fail:
            # Act - trigger invocation through public start_execution method
            executor.start_execution(start_input)

            # Get the handler that was passed to the scheduler and execute it manually
            assert mock_scheduler.call_later.call_count >= 1
            handler = mock_scheduler.call_later.call_args_list[-1][0][0]

            # Execute the handler to trigger the invocation logic
            import asyncio

            asyncio.run(handler())

        # Assert - verify failure was triggered with correct error
        mock_fail.assert_called_once()
        call_args = mock_fail.call_args
        assert call_args[0][0] == "test-arn"  # execution_arn
        assert "Function not found" in call_args[0][1].message  # error message


def test_should_fail_execution_when_retries_exhausted(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """Test that workflow fails when maximum retry attempts are exhausted."""
    # Arrange
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = False
    mock_execution.start_input = start_input
    mock_execution.consecutive_failed_invocation_attempts = (
        executor.MAX_CONSECUTIVE_FAILED_ATTEMPTS + 1
    )

    # Mock invoker to raise exception (simulating network/invocation failure)
    mock_invoker.create_invocation_input.side_effect = Exception("Network error")

    # Mock execution creation and store behavior
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution
        mock_store.load.return_value = mock_execution

        with patch.object(executor, "fail_execution") as mock_fail:
            # Act - trigger invocation through public start_execution method
            # This will cause an exception during invocation, which triggers retry logic
            executor.start_execution(start_input)

            # Get the handler that was passed to the scheduler and execute it manually
            assert mock_scheduler.call_later.call_count >= 1
            handler = mock_scheduler.call_later.call_args_list[-1][0][0]

            # Execute the handler to trigger the invocation logic
            import asyncio

            asyncio.run(handler())

        # Assert - verify failure was triggered when retries exhausted
        mock_fail.assert_called_once()
        call_args = mock_fail.call_args
        assert call_args[0][0] == "test-arn"  # execution_arn


def test_should_prevent_multiple_workflow_failures_on_complete_execution(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """Test that attempting to fail an already completed execution raises an exception."""
    # Arrange - execution starts incomplete but becomes complete during processing
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = False  # Initially incomplete
    mock_execution.start_input = start_input
    mock_execution.consecutive_failed_invocation_attempts = 0

    # Create a completed execution for the _fail_workflow call
    completed_execution = Mock()
    completed_execution.is_paused = False
    completed_execution.is_complete = True

    # Mock invoker to raise ResourceNotFoundException (triggers _fail_workflow)
    mock_invoker.create_invocation_input.side_effect = ResourceNotFoundException(
        "Function not found"
    )

    # Mock execution creation and store behavior
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution
        # First load returns incomplete, second load (in _fail_workflow) returns complete
        mock_store.load.side_effect = [mock_execution, completed_execution]

        # Act & Assert - triggering workflow failure on completed execution should raise exception
        executor.start_execution(start_input)
        handler = mock_scheduler.call_later.call_args_list[-1][0][0]

        # Execute the handler to trigger the invocation logic - this should raise the exception
        with pytest.raises(
            IllegalStateException, match="Cannot make multiple close workflow decisions"
        ):
            asyncio.run(handler())


def test_should_retry_invocation_when_under_limit_through_public_api(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """Test that invocation retries when under limit through public API with final outcome verification."""
    # Configure invoker to fail initially with validation error, then succeed on retry
    mock_invocation_input = Mock()
    mock_invoker.create_invocation_input.return_value = mock_invocation_input

    # First invocation: invalid response triggers retry
    invalid_response = DurableExecutionInvocationOutput(
        status=InvocationStatus.PENDING,  # Invalid: PENDING with nothing pending
    )
    # Second invocation: valid success response
    success_response = DurableExecutionInvocationOutput(
        status=InvocationStatus.SUCCEEDED, result="final success"
    )
    mock_invoker.invoke.side_effect = [
        InvokeResponse(
            invocation_output=invalid_response, request_id="test-request-id-1"
        ),
        InvokeResponse(
            invocation_output=success_response, request_id="test-request-id-2"
        ),
    ]

    # Start a real execution so pause flags and completion follow its lifecycle.
    executor.start_execution(start_input)
    execution: Execution = mock_store.save.call_args.args[0]
    # Under limit (3 is max for PENDING with no pending operations)
    execution.consecutive_failed_invocation_attempts = 1
    mock_store.load.return_value = execution

    # Simulate scheduler executing the initial invocation handler
    initial_handler = mock_scheduler.call_later.call_args_list[-1][0][0]
    asyncio.run(initial_handler())

    # Verify retry was scheduled due to validation error
    assert execution.consecutive_failed_invocation_attempts == 2
    assert not execution.is_complete
    mock_invoker.invoke.assert_called_once()
    assert mock_scheduler.call_later.call_count == 3  # timeout + initial + retry
    retry_call = mock_scheduler.call_later.call_args_list[2]
    retry_handler = retry_call[0][0]
    retry_delay = retry_call[1]["delay"]
    assert retry_delay == Executor.RETRY_BACKOFF_SECONDS

    # Execute the retry handler to complete the scenario
    asyncio.run(retry_handler())

    # A clean second invocation resets previous failures and completes execution.
    assert execution.consecutive_failed_invocation_attempts == 0
    assert execution.is_complete
    assert execution.current_status() is ExecutionStatus.SUCCEEDED
    assert execution.result == success_response
    mock_store.save.assert_called_with(execution)  # Execution state saved
    assert mock_invoker.invoke.call_count == 2  # Initial + retry invocation
    assert mock_scheduler.call_later.call_count == 3  # No retry after success


def test_should_fail_workflow_when_retry_limit_exceeded(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """Test that workflow fails when retry limit is exceeded through public API."""
    # Arrange
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = False
    mock_execution.start_input = start_input
    mock_execution.consecutive_failed_invocation_attempts = 6  # Over limit

    # Mock invoker to consistently fail
    mock_invoker.create_invocation_input.side_effect = Exception("Persistent error")
    mock_store.load.return_value = mock_execution

    # Mock execution creation
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution

        # Mock the public fail_execution method to verify it gets called
        with patch.object(executor, "fail_execution") as mock_fail:
            # Act - trigger execution that will exceed retry limit
            executor.start_execution(start_input)

            # Get the handler that was passed to the scheduler and execute it manually
            assert mock_scheduler.call_later.call_count >= 1
            handler = mock_scheduler.call_later.call_args_list[-1][0][0]

            # Execute the handler to trigger the invocation logic
            asyncio.run(handler())

        # Assert - verify workflow failed due to retry limit exceeded
        mock_fail.assert_called_once()
        # Verify the error contains the expected message
        call_args = mock_fail.call_args
        assert call_args[0][0] == "test-arn"  # execution_arn is first positional arg
        assert "Persistent error" in str(
            call_args[0][1]
        )  # error is second positional arg


def test_complete_events_through_complete_execution(
    executor, mock_store, mock_scheduler
):
    """Test completion event behavior through public complete_execution method."""
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.result = "test result"
    mock_store.load.return_value = mock_execution
    mock_execution.parent_execution_arn = None  # top-level: no parent to notify

    # Set up completion event through start_execution
    mock_event = Mock()
    mock_scheduler.create_event.return_value = mock_event

    # Mock the timeout future that will be created
    mock_timeout_future = Mock()
    mock_scheduler.call_later.return_value = mock_timeout_future

    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_exec = Mock()
        mock_exec.durable_execution_arn = "test-arn"
        mock_execution_class.new.return_value = mock_exec

        start_input = Mock()
        start_input.execution_timeout_seconds = 300
        executor.start_execution(start_input)

    # Now complete the execution - this should trigger event.set() and cancel timeout
    executor.complete_execution("test-arn", "result")

    # Verify the event was set and timeout was cancelled
    mock_event.set.assert_called_once()
    mock_timeout_future.cancel.assert_called_once()


def test_complete_events_no_event_through_public_api(executor, mock_store):
    """Test that completing non-existent execution handles missing events gracefully."""
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.result = "test result"
    mock_store.load.return_value = mock_execution
    mock_execution.parent_execution_arn = None  # top-level: no parent to notify

    # Complete execution without setting up completion event first
    # Should not raise exception when event doesn't exist
    executor.complete_execution("nonexistent-arn", "result")


def test_wait_until_complete_success(executor, mock_scheduler):
    """Test wait until complete success through public API."""
    mock_event = Mock()
    mock_event.wait.return_value = True
    mock_scheduler.create_event.return_value = mock_event

    # Set up completion event through start_execution
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution = Mock()
        mock_execution.is_paused = False
        mock_execution.durable_execution_arn = "test-arn"
        mock_execution_class.new.return_value = mock_execution

        start_input = Mock()
        start_input.execution_timeout_seconds = 0
        executor.start_execution(start_input)

    result = executor.wait_until_complete("test-arn", timeout=10)

    assert result is True
    mock_event.wait.assert_called_once_with(10)


def test_wait_until_complete_timeout(executor, mock_scheduler):
    """Test wait until complete timeout through public API."""
    mock_event = Mock()
    mock_event.wait.return_value = False
    mock_scheduler.create_event.return_value = mock_event

    # Set up completion event through start_execution
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution = Mock()
        mock_execution.is_paused = False
        mock_execution.durable_execution_arn = "test-arn"
        mock_execution_class.new.return_value = mock_execution

        start_input = Mock()
        start_input.execution_timeout_seconds = 0
        executor.start_execution(start_input)

    result = executor.wait_until_complete("test-arn", timeout=10)

    assert result is False


def test_wait_until_complete_no_event(executor):
    with pytest.raises(ResourceNotFoundException, match="execution does not exist"):
        executor.wait_until_complete("nonexistent-arn")


def test_complete_execution(executor, mock_store, mock_execution):
    mock_execution.result = "test result"
    mock_store.load.return_value = mock_execution

    with patch.object(executor, "_complete_events") as mock_complete_events:
        executor.complete_execution("test-arn", "result")

    mock_store.load.assert_any_call(execution_arn="test-arn")
    mock_execution.complete_success.assert_called_once_with(result="result", now=ANY)
    mock_store.update.assert_called_once_with(mock_execution)
    mock_complete_events.assert_called_once_with(execution_arn="test-arn")


def test_fail_execution(executor, mock_store, mock_execution):
    error = ErrorObject.from_message("test error")
    mock_execution.result = "error result"
    mock_store.load.return_value = mock_execution

    with patch.object(executor, "_complete_events") as mock_complete_events:
        executor.fail_execution("test-arn", error)

    mock_store.load.assert_any_call(execution_arn="test-arn")
    mock_execution.complete_fail.assert_called_once_with(error=error, now=ANY)
    mock_store.update.assert_called_once_with(mock_execution)
    mock_complete_events.assert_called_once_with(execution_arn="test-arn")


def test_should_ignore_wait_completion_for_completed_execution(
    executor, mock_store, mock_execution
):
    """Test that wait completion logic correctly handles completed executions."""
    # Arrange
    mock_execution.is_complete = True
    mock_store.load.return_value = mock_execution

    # Act - simulate the wait completion logic for a completed execution
    execution = mock_store.load("test-arn")

    # The logic should check if execution is complete before attempting to complete wait
    if not execution.is_complete:
        execution.complete_wait(operation_id="op-123")
        mock_store.update(execution)

    # Assert - verify that complete_wait was not called for completed execution
    mock_execution.complete_wait.assert_not_called()
    mock_store.update.assert_not_called()


def test_should_handle_wait_completion_exception_gracefully(
    executor, mock_store, mock_execution
):
    """Test that wait completion exceptions are handled through error handling."""
    # Arrange
    mock_store.load.return_value = mock_execution
    mock_execution.is_complete = False
    mock_execution.complete_wait.side_effect = Exception("test error")

    # Act & Assert - test that exception handling works correctly
    # This tests the error handling logic without scheduler timing dependencies
    execution = mock_store.load("test-arn")

    with pytest.raises(Exception, match="test error"):
        execution.complete_wait(operation_id="op-123")


def test_on_completed(executor):
    with patch.object(executor, "complete_execution") as mock_complete:
        executor.on_completed("test-arn", "result")

    mock_complete.assert_called_once_with("test-arn", "result")


def test_on_failed(executor):
    error = ErrorObject.from_message("test error")

    with patch.object(executor, "fail_execution") as mock_fail:
        executor.on_failed("test-arn", error)

    mock_fail.assert_called_once_with("test-arn", error)


def test_should_fail_when_response_has_unexpected_status(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """Test that responses with unexpected status fail the execution without a retry."""
    # Arrange
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = False
    mock_execution.start_input = start_input
    mock_execution.consecutive_failed_invocation_attempts = 0

    # Mock invoker to return response with unexpected status
    mock_invocation_input = Mock()
    mock_invoker.create_invocation_input.return_value = mock_invocation_input
    unexpected_response = Mock()
    unexpected_response.status = "UNKNOWN_STATUS"
    mock_invoker.invoke.return_value = InvokeResponse(
        invocation_output=unexpected_response, request_id="test-request-id"
    )

    # Mock execution creation and store behavior
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution
        mock_store.load.return_value = mock_execution

        with patch.object(executor, "fail_execution") as mock_fail:
            # Act - trigger invocation through public start_execution method
            executor.start_execution(start_input)

            # Get the handler that was passed to the scheduler and execute it manually
            assert mock_scheduler.call_later.call_count >= 1
            handler = mock_scheduler.call_later.call_args_list[-1][0][0]

            # Execute the handler to trigger the invocation logic
            asyncio.run(handler())

        # Assert - verify the execution failed at once, as the service does
        mock_fail.assert_called_once_with(
            "test-arn",
            _invalid_output_error("Unexpected invocation status: UNKNOWN_STATUS"),
        )
        assert mock_execution.consecutive_failed_invocation_attempts == 0
        # Verify no retry was scheduled (call_later is called 2 times: timeout + initial)
        assert mock_scheduler.call_later.call_count == 2


def test_invoke_handler_fails_execution_when_output_cannot_be_parsed(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """An output the invoker cannot parse fails the execution at once,
    without a retry, and the invocation is still recorded."""
    from aws_durable_execution_sdk_python_testing.exceptions import (
        InvalidInvocationOutputError,
    )

    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = False
    mock_execution.start_input = start_input
    mock_execution.consecutive_failed_invocation_attempts = 0

    mock_invoker.create_invocation_input.return_value = Mock()
    mock_invoker.invoke.side_effect = InvalidInvocationOutputError(
        "Invalid invocation output: Expecting value: line 1 column 1 (char 0)"
    )

    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution
        mock_store.load.return_value = mock_execution

        with patch.object(executor, "fail_execution") as mock_fail:
            executor.start_execution(start_input)
            handler = mock_scheduler.call_later.call_args_list[-1][0][0]
            asyncio.run(handler())

        mock_fail.assert_called_once_with(
            "test-arn",
            _invalid_output_error(
                "Invalid invocation output: Expecting value: line 1 column 1 (char 0)"
            ),
        )
        mock_invoker.invoke.assert_called_once()
        mock_execution.record_invocation_completion.assert_called_once()
        assert mock_execution.consecutive_failed_invocation_attempts == 0
        # timeout + initial invocation, no retry
        assert mock_scheduler.call_later.call_count == 2


def test_invoke_handler_unparsed_output_leaves_a_stop_during_invocation(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """A stop that lands while the handler runs stands when its output
    cannot be parsed: the execution is not failed over it."""
    from aws_durable_execution_sdk_python_testing.exceptions import (
        InvalidInvocationOutputError,
    )

    incomplete_execution = Mock(spec=Execution)
    incomplete_execution.is_paused = False
    incomplete_execution.is_complete = False
    incomplete_execution.start_input = start_input
    incomplete_execution.consecutive_failed_invocation_attempts = 0
    incomplete_execution.durable_execution_arn = "test-arn"
    incomplete_execution.seq_counter = 0

    stopped_execution = Mock(spec=Execution)
    stopped_execution.is_complete = True

    # Never let the side_effect iterator exhaust: see
    # test_invoke_handler_execution_completed_during_invocation_async.
    _loads = iter([incomplete_execution])
    mock_store.load.side_effect = lambda *a, **k: next(_loads, stopped_execution)

    mock_invoker.create_invocation_input.return_value = Mock()
    mock_invoker.invoke.side_effect = InvalidInvocationOutputError(
        "Invalid invocation output: 'str' object has no attribute 'get'"
    )

    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = incomplete_execution

        with patch.object(executor, "fail_execution") as mock_fail:
            executor.start_execution(start_input)
            handler = mock_scheduler.call_later.call_args_list[-1][0][0]
            asyncio.run(handler())

    mock_fail.assert_not_called()
    mock_invoker.invoke.assert_called_once()
    stopped_execution.record_invocation_completion.assert_called_once()
    # No retry is scheduled either: timeout + initial invocation only.
    assert mock_scheduler.call_later.call_count == 2


def test_invoke_handler_execution_completed_during_invocation_async(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """Test execution completing during invocation through public API."""
    # First call returns incomplete execution, second call returns completed execution
    incomplete_execution = Mock(spec=Execution)
    incomplete_execution.is_paused = False
    incomplete_execution.is_complete = False
    incomplete_execution.start_input = start_input
    incomplete_execution.consecutive_failed_invocation_attempts = 0
    incomplete_execution.durable_execution_arn = "test-arn"
    incomplete_execution.seq_counter = 0

    completed_execution = Mock(spec=Execution)
    completed_execution.is_paused = False
    completed_execution.is_complete = True

    # Never let the side_effect iterator exhaust (see the sync twin): an
    # exhausted side_effect raises StopIteration, which cannot cross an
    # asyncio future and hangs the run under Python 3.11.
    _loads = iter([incomplete_execution])
    mock_store.load.side_effect = lambda *a, **k: next(_loads, completed_execution)

    mock_invocation_input = Mock()
    mock_invoker.create_invocation_input.return_value = mock_invocation_input
    mock_response = Mock()
    mock_invoker.invoke.return_value = InvokeResponse(
        invocation_output=mock_response, request_id="test-request-id"
    )

    # Mock execution creation
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = incomplete_execution

        # Act - trigger invocation through public start_execution method
        executor.start_execution(start_input)

        # Get the handler that was passed to the scheduler and execute it manually
        assert mock_scheduler.call_later.call_count >= 1
        handler = mock_scheduler.call_later.call_args_list[-1][0][0]

        # Execute the handler to trigger the invocation logic
        asyncio.run(handler())

    # Verify the execution was loaded multiple times (before and after invocation)
    assert mock_store.load.call_count >= 2


def test_invoke_handler_resource_not_found_async(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """Test resource not found handling causes workflow failure through public API (async version)."""
    # Arrange
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = False
    mock_execution.start_input = start_input

    mock_invoker.create_invocation_input.side_effect = ResourceNotFoundException(
        "Function not found"
    )

    # Mock execution creation and store behavior
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution
        mock_store.load.return_value = mock_execution

        # Mock the public fail_execution method to verify it gets called
        with patch.object(executor, "fail_execution") as mock_fail:
            # Act - trigger invocation through public start_execution method
            executor.start_execution(start_input)

            # Get the handler that was passed to the scheduler and execute it manually
            assert mock_scheduler.call_later.call_count >= 1
            handler = mock_scheduler.call_later.call_args_list[-1][0][0]

            # Execute the handler to trigger the invocation logic
            asyncio.run(handler())

        # Assert - verify workflow failure was triggered through public API
        mock_fail.assert_called_once()
        # Verify the error contains the expected message
        call_args = mock_fail.call_args
        assert call_args[0][0] == "test-arn"  # execution_arn is first positional arg
        assert "Function not found" in str(
            call_args[0][1]
        )  # error is second positional arg


def test_invoke_handler_general_exception_async(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """Test general exception handling triggers retry through public API (async version)."""
    # Arrange
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = False
    mock_execution.start_input = start_input
    mock_execution.consecutive_failed_invocation_attempts = 0

    # Configure invoker to fail initially, then succeed on retry
    mock_invoker.create_invocation_input.side_effect = [
        Exception("General error"),  # First call fails
        Mock(),  # Second call succeeds (returns invocation input)
    ]

    # Mock successful response for retry
    success_response = DurableExecutionInvocationOutput(
        status=InvocationStatus.SUCCEEDED, result="success"
    )
    mock_invoker.invoke.return_value = InvokeResponse(
        invocation_output=success_response, request_id="test-request-id"
    )

    # Mock execution creation and store behavior
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution
        mock_store.load.return_value = mock_execution

        # Act - trigger invocation through public start_execution method
        executor.start_execution(start_input)

        # Get the handler that was passed to the scheduler and execute it manually
        assert mock_scheduler.call_later.call_count >= 1
        handler = mock_scheduler.call_later.call_args_list[-1][0][0]

        # Execute the handler to trigger the invocation logic
        asyncio.run(handler())

        # Assert - verify retry was scheduled through observable behavior
        assert mock_execution.consecutive_failed_invocation_attempts == 1
        mock_store.save.assert_called_with(mock_execution)
        # Verify retry was scheduled (call_later should be called 3 times: timeout + initial + retry)
        assert mock_scheduler.call_later.call_count == 3


def test_invoke_execution_no_delay_through_start_execution(executor, mock_scheduler):
    """Test execution invocation with no delay through start_execution."""
    mock_event = Mock()
    mock_scheduler.create_event.return_value = mock_event

    # Test no delay behavior through start_execution
    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution = Mock()
        mock_execution.is_paused = False
        mock_execution.durable_execution_arn = "test-arn"
        mock_execution_class.new.return_value = mock_execution

        start_input = Mock()
        start_input.execution_timeout_seconds = 0
        executor.start_execution(start_input)

    # Verify scheduler was called with no delay for initial execution
    initial_call = mock_scheduler.call_later.call_args_list[
        0
    ]  # First call is for initial execution
    assert initial_call[1]["delay"] == 0


def test_get_execution_details(executor, mock_store):
    """Test get_execution_details method."""

    # Create real execution instance with mocked start_input
    mock_start_input = Mock()
    mock_start_input.execution_name = "test-execution"
    mock_start_input.function_name = "test-function"

    execution = Execution(
        durable_execution_arn="test-arn", start_input=mock_start_input, operations=[]
    )
    execution.is_complete = True

    # Create mock result
    mock_result = DurableExecutionInvocationOutput(
        status=InvocationStatus.SUCCEEDED, result="test-result"
    )
    execution.result = mock_result
    execution.close_status = ExecutionStatus.SUCCEEDED

    # Create mock operation and add to execution
    mock_operation = Operation(
        operation_id="op-1",
        parent_id=None,
        name="test-execution",
        start_timestamp=datetime.now(UTC),
        end_timestamp=datetime.now(UTC),
        operation_type=OperationType.EXECUTION,
        status=OperationStatus.SUCCEEDED,
        execution_details=ExecutionDetails(input_payload='{"test": "data"}'),
    )
    execution.operations = [mock_operation]

    mock_store.load.return_value = execution

    result = executor.get_execution_details("test-arn")

    assert result.durable_execution_arn == "test-arn"
    assert result.durable_execution_name == "test-execution"
    assert result.status == "SUCCEEDED"
    assert result.result == "test-result"
    assert result.error is None
    mock_store.load.assert_any_call("test-arn")


def test_get_execution_details_not_found(executor, mock_store):
    """Test get_execution_details with non-existent execution."""
    mock_store.load.side_effect = KeyError("Execution not found")

    with pytest.raises(
        ResourceNotFoundException, match="^Durable Execution does not exist$"
    ):
        executor.get_execution_details("test-arn")


def test_get_execution_details_failed_execution(executor, mock_store):
    """Test get_execution_details with failed execution."""

    # Create real execution instance with mocked start_input
    mock_start_input = Mock()
    mock_start_input.execution_name = "test-execution"
    mock_start_input.function_name = "test-function"

    execution = Execution(
        durable_execution_arn="test-arn", start_input=mock_start_input, operations=[]
    )
    execution.is_complete = True

    error = ErrorObject.from_message("Test error")
    mock_result = DurableExecutionInvocationOutput(
        status=InvocationStatus.FAILED, error=error
    )
    execution.result = mock_result

    # Create mock operation and add to execution
    mock_operation = Operation(
        operation_id="op-1",
        parent_id=None,
        name="test-execution",
        start_timestamp=datetime.now(UTC),
        operation_type=OperationType.EXECUTION,
        status=OperationStatus.FAILED,
        execution_details=ExecutionDetails(input_payload='{"test": "data"}'),
    )
    execution.operations = [mock_operation]

    mock_store.load.return_value = execution
    with pytest.raises(
        IllegalStateException,
        match="close_status must be set when execution is complete",
    ):
        executor.get_execution_details("test-arn")
    execution.close_status = ExecutionStatus.FAILED
    result = executor.get_execution_details("test-arn")
    assert result.status == "FAILED"
    assert result.result is None
    assert result.error == error


def test_list_executions_empty(executor, mock_store):
    """Test list_executions with no executions."""
    query_result = ([], None)
    mock_store.query.return_value = query_result

    result = executor.list_executions()

    assert result.durable_executions == []
    assert result.next_marker is None
    mock_store.query.assert_called_once()


def test_list_executions_with_filtering(executor, mock_store):
    """Test list_executions with function name filtering."""
    # Create real execution instance
    mock_start_input = Mock()
    mock_start_input.execution_name = "exec1"
    mock_start_input.function_name = "function1"

    execution1 = Execution(
        durable_execution_arn="arn1", start_input=mock_start_input, operations=[]
    )
    execution1.is_complete = False
    execution1.result = None

    # Create mock operations
    op1 = Operation(
        operation_id="op-1",
        parent_id=None,
        name="exec1",
        start_timestamp=datetime.now(UTC),
        operation_type=OperationType.EXECUTION,
        status=OperationStatus.STARTED,
        execution_details=ExecutionDetails(input_payload="{}"),
    )
    execution1.operations = [op1]

    # Mock the query method to return filtered results
    query_result = ([execution1], "1")
    mock_store.query.return_value = query_result

    # Test filtering by function name
    result = executor.list_executions(function_name="function1")

    assert len(result.durable_executions) == 1
    assert result.durable_executions[0].durable_execution_arn == "arn1"
    assert result.durable_executions[0].status == "RUNNING"


def test_list_executions_with_pagination(executor, mock_store):
    """Test list_executions with pagination."""
    # Create multiple mock executions for first page
    executions_page1 = []
    for i in range(2):
        execution = Mock()
        execution.is_paused = False
        execution.durable_execution_arn = f"arn{i}"
        execution.start_input.execution_name = f"exec{i}"
        execution.start_input.function_name = "test-function"
        execution.is_complete = False
        execution.result = None

        op = Operation(
            operation_id=f"op-{i}",
            parent_id=None,
            name=f"exec{i}",
            start_timestamp=datetime.now(UTC),
            operation_type=OperationType.EXECUTION,
            status=OperationStatus.STARTED,
            execution_details=ExecutionDetails(input_payload="{}"),
        )
        execution.get_operation_execution_started.return_value = op
        executions_page1.append(execution)

    # Create executions for second page
    executions_page2 = []
    for i in range(2, 4):
        execution = Mock()
        execution.is_paused = False
        execution.durable_execution_arn = f"arn{i}"
        execution.start_input.execution_name = f"exec{i}"
        execution.start_input.function_name = "test-function"
        execution.is_complete = False
        execution.result = None

        op = Operation(
            operation_id=f"op-{i}",
            parent_id=None,
            name=f"exec{i}",
            start_timestamp=datetime.now(UTC),
            operation_type=OperationType.EXECUTION,
            status=OperationStatus.STARTED,
            execution_details=ExecutionDetails(input_payload="{}"),
        )
        execution.get_operation_execution_started.return_value = op
        executions_page2.append(execution)

    # Mock query responses for pagination
    query_result1 = (executions_page1, "2")

    query_result2 = (executions_page2, "4")

    mock_store.query.side_effect = [query_result1, query_result2]

    # Test pagination with max_items=2
    result = executor.list_executions(max_items=2)

    assert len(result.durable_executions) == 2
    assert result.next_marker == "2"

    # Test second page
    result2 = executor.list_executions(max_items=2, marker="2")

    assert len(result2.durable_executions) == 2
    assert result2.next_marker == "4"


def test_list_executions_by_function(executor):
    """Test list_executions_by_function delegates to list_executions."""
    with patch.object(executor, "list_executions") as mock_list:
        mock_response = ListDurableExecutionsResponse(
            durable_executions=[], next_marker=None
        )
        mock_list.return_value = mock_response

        result = executor.list_executions_by_function(
            "test-function", status_filter="RUNNING"
        )

        mock_list.assert_called_once_with(
            function_name="test-function",
            execution_name=None,
            status_filter="RUNNING",
            started_after=None,
            started_before=None,
            marker=None,
            max_items=None,
            reverse_order=False,
        )
        assert result.durable_executions == []
        assert result.next_marker is None


def test_stop_execution(executor, mock_store):
    """Test stop_execution method."""
    # Create real execution instance with mocked start_input
    mock_start_input = Mock()
    mock_start_input.execution_name = "test-execution"
    mock_start_input.function_name = "test-function"

    execution = Execution(
        durable_execution_arn="test-arn",
        start_input=mock_start_input,
        operations=[Mock()],
    )
    execution.is_complete = False
    mock_store.load.return_value = execution

    result = executor.stop_execution("test-arn")

    mock_store.load.assert_any_call("test-arn")
    mock_store.update.assert_called_once_with(execution)
    assert result.stop_timestamp is not None
    assert execution.is_complete is True
    assert execution.close_status == ExecutionStatus.STOPPED


def test_stop_execution_already_complete(executor, mock_store):
    """Test stop_execution with already completed execution returns idempotent response."""
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.is_complete = True
    mock_execution.durable_execution_arn = "test-arn"

    # Mock the execution operation with end_timestamp
    mock_execution_op = Mock()
    mock_execution_op.end_timestamp = datetime(2023, 1, 1, 0, 1, 0, tzinfo=UTC)
    mock_execution.get_operation_execution_started.return_value = mock_execution_op

    mock_store.load.return_value = mock_execution

    result = executor.stop_execution("test-arn")

    assert isinstance(result, StopDurableExecutionResponse)
    assert result.stop_timestamp == datetime(2023, 1, 1, 0, 1, 0, tzinfo=UTC)


def test_stop_execution_with_custom_error(executor, mock_store):
    """Test stop_execution with custom error."""
    # Create real execution instance with mocked start_input
    mock_start_input = Mock()
    mock_start_input.execution_name = "test-execution"
    mock_start_input.function_name = "test-function"

    execution = Execution(
        durable_execution_arn="test-arn",
        start_input=mock_start_input,
        operations=[Mock()],
    )
    execution.is_complete = False
    mock_store.load.return_value = execution

    custom_error = ErrorObject.from_message("Custom stop error")

    executor.stop_execution("test-arn", error=custom_error)

    mock_store.load.assert_any_call("test-arn")
    mock_store.update.assert_called_once_with(execution)
    assert execution.is_complete is True
    assert execution.close_status == ExecutionStatus.STOPPED
    assert execution.result.error == custom_error


def test_get_execution_not_found(executor, mock_store):
    mock_store.load.side_effect = KeyError("not found")

    with pytest.raises(
        ResourceNotFoundException, match="^Durable Execution does not exist$"
    ):
        executor.get_execution("test-arn")


@pytest.mark.parametrize("blank_arn", ["", "   ", None])
def test_get_execution_rejects_blank_arn(executor, mock_store, blank_arn):
    with pytest.raises(InvalidParameterValueException):
        executor.get_execution(blank_arn)

    mock_store.load.assert_not_called()


@pytest.mark.parametrize("blank_arn", ["", "   ", None])
def test_stop_execution_rejects_blank_arn(executor, mock_store, blank_arn):
    """A blank ARN must be rejected before it reaches the registry, so it
    never creates a permanent phantom worker for an execution that was
    never going to exist."""
    with pytest.raises(InvalidParameterValueException):
        executor.stop_execution(blank_arn)

    mock_store.load.assert_not_called()
    assert executor._registry.active_count() == 0  # noqa: SLF001


@pytest.mark.parametrize("blank_arn", ["", "   ", None])
def test_get_execution_state_rejects_blank_arn(executor, mock_store, blank_arn):
    with pytest.raises(InvalidParameterValueException):
        executor.get_execution_state(blank_arn, checkpoint_token="token")

    mock_store.load.assert_not_called()
    assert executor._registry.active_count() == 0  # noqa: SLF001


@pytest.mark.parametrize("blank_arn", ["", "   ", None])
def test_checkpoint_execution_rejects_blank_arn(executor, mock_store, blank_arn):
    with pytest.raises(InvalidParameterValueException):
        executor.checkpoint_execution(blank_arn, checkpoint_token="token")

    mock_store.load.assert_not_called()
    assert executor._registry.active_count() == 0  # noqa: SLF001


def test_get_execution_state(mock_scheduler, mock_invoker, mock_checkpoint_processor):
    """GetDurableExecutionState is a pure read from the pinned
    snapshot, bounded by the configured byte cap. Uses a real store
    because the new flow requires INVOKING + a real token_sequence.
    """
    store = InMemoryExecutionStore()
    executor = Executor(store, mock_scheduler, mock_invoker, mock_checkpoint_processor)

    start_input_val = StartDurableExecutionInput(
        account_id="123456789012",
        function_name="test-function",
        function_qualifier="$LATEST",
        execution_name="test-execution",
        execution_timeout_seconds=300,
        execution_retention_period_days=7,
        invocation_id="test-inv-id",
    )
    execution = Execution.new(start_input_val)
    execution.start()
    store.save(execution)
    arn = execution.durable_execution_arn

    # Seed with two more ops alongside the initial EXECUTION op.
    execution.operations.extend(
        [
            Operation(
                operation_id="op-1",
                parent_id=None,
                name="step1",
                start_timestamp=datetime.now(UTC),
                operation_type=OperationType.STEP,
                status=OperationStatus.SUCCEEDED,
            ),
            Operation(
                operation_id="op-2",
                parent_id=None,
                name="step2",
                start_timestamp=datetime.now(UTC),
                operation_type=OperationType.STEP,
                status=OperationStatus.STARTED,
            ),
        ]
    )
    store.update(execution)

    # Gate open + valid token.
    executor._set_invocation_gate(arn, InvocationState.INVOKING)  # noqa: SLF001
    token = CheckpointToken(execution_arn=arn, token_sequence=0).to_str()

    result = executor.get_execution_state(arn, checkpoint_token=token)

    # Snapshot contains the initial EXECUTION op + op-1 + op-2.
    assert len(result.operations) == 3
    assert result.next_marker is None


def test_get_execution_state_invalid_token(
    mock_scheduler, mock_invoker, mock_checkpoint_processor
):
    """A GetDurableExecutionState call with a garbage token is
    rejected with InvalidParameterValueException('Invalid checkpoint
    token')."""
    store = InMemoryExecutionStore()
    executor = Executor(store, mock_scheduler, mock_invoker, mock_checkpoint_processor)

    start_input_val = StartDurableExecutionInput(
        account_id="123456789012",
        function_name="test-function",
        function_qualifier="$LATEST",
        execution_name="test-execution",
        execution_timeout_seconds=300,
        execution_retention_period_days=7,
        invocation_id="test-inv-id",
    )
    execution = Execution.new(start_input_val)
    execution.start()
    store.save(execution)
    arn = execution.durable_execution_arn
    executor._set_invocation_gate(arn, InvocationState.INVOKING)  # noqa: SLF001

    with pytest.raises(
        InvalidParameterValueException, match="Invalid checkpoint token"
    ):
        executor.get_execution_state(arn, checkpoint_token="invalid-token")  # noqa: S106


def test_get_execution_history(executor, mock_store):
    """Test get_execution_history method."""
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.operations = []  # Empty operations list
    mock_execution.updates = []
    mock_execution.update_timestamps = []
    mock_execution.invocation_completions = []
    mock_execution.durable_execution_arn = ""
    mock_execution.start_input = Mock()
    mock_execution.result = Mock()

    mock_store.load.return_value = mock_execution

    result = executor.get_execution_history("test-arn")

    assert result.events == []
    assert result.next_marker is None
    mock_store.load.assert_any_call("test-arn")


def test_get_execution_history_with_events(executor, mock_store):
    """Test get_execution_history with actual events."""
    from aws_durable_execution_sdk_python.lambda_service import StepDetails

    # Create operations that will generate events
    op1 = Operation(
        operation_id="op-1",
        operation_type=OperationType.STEP,
        status=OperationStatus.SUCCEEDED,
        start_timestamp=datetime.now(UTC),
        end_timestamp=datetime.now(UTC),
        step_details=StepDetails(result="test_result"),
    )
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.operations = [op1]
    mock_execution.updates = []
    mock_execution.update_timestamps = []
    mock_execution.update_timestamps = []
    mock_execution.invocation_completions = []
    mock_execution.durable_execution_arn = ""
    mock_execution.start_input = Mock()
    mock_execution.result = Mock()
    mock_store.load.return_value = mock_execution

    result = executor.get_execution_history("test-arn", include_execution_data=True)

    assert len(result.events) == 2  # Started + Succeeded events
    assert result.events[0].event_type == "StepStarted"
    assert result.events[1].event_type == "StepSucceeded"


def _dmap_history_execution(
    *, with_updates: bool
) -> tuple[Mock, list[DistributedMapResultItem]]:
    """An execution whose INLINE map run SUCCEEDED with one result."""
    results = [
        DistributedMapResultItem("item-0", DistributedMapItemStatus.SUCCEEDED, "1")
    ]
    now = datetime.now(UTC)
    operation = Operation(
        operation_id="dmap-1",
        operation_type=OperationType.DISTRIBUTED_MAP,
        status=OperationStatus.SUCCEEDED,
        start_timestamp=now,
        end_timestamp=now,
        distributed_map_details=DistributedMapDetails(
            distributed_map_run_arn="arn-parent/distributed-map-run/abc",
            success_count=1,
            failure_count=0,
            read_count=1,
            results=results,
        ),
    )
    start = OperationUpdate(
        operation_id="dmap-1",
        operation_type=OperationType.DISTRIBUTED_MAP,
        action=OperationAction.START,
        distributed_map_options=DistributedMapOptions(
            max_concurrency=1,
            source=DistributedMapSourceConfig.create_inline(["1"]),
            processor=DistributedMapProcessorConfig(function_name="proc"),
            result_collection=DistributedMapResultCollectionConfig(
                DistributedMapResultCollectionMode.INLINE
            ),
        ),
    )
    execution = Mock()
    execution.operations = [operation]
    execution.updates = [start] if with_updates else []
    execution.update_timestamps = [now] if with_updates else []
    execution.invocation_completions = []
    execution.durable_execution_arn = ""
    execution.distributed_map_started_at = {}
    execution.chained_invoke_children = {}
    return execution, results


def test_get_execution_history_gives_a_map_terminal_event_its_results(
    executor, mock_store
):
    execution, results = _dmap_history_execution(with_updates=True)
    mock_store.load.return_value = execution

    events = executor.get_execution_history("arn", include_execution_data=True).events

    assert [e.event_type for e in events] == [
        "DistributedMapStarted",
        "DistributedMapSucceeded",
    ]
    details = events[1].distributed_map_succeeded_details
    assert details is not None
    assert details.results == EventResults(payload=results, truncated=False)


def test_get_execution_history_without_a_start_update_omits_map_results(
    executor, mock_store
):
    execution, _ = _dmap_history_execution(with_updates=False)
    mock_store.load.return_value = execution

    events = executor.get_execution_history("arn", include_execution_data=True).events

    assert [e.event_type for e in events] == ["DistributedMapSucceeded"]
    details = events[0].distributed_map_succeeded_details
    assert details is not None
    assert details.results is None


def test_get_execution_history_reverse_order(executor, mock_store):
    """Test get_execution_history with reverse order."""
    op1 = Operation(
        operation_id="op-1",
        operation_type=OperationType.STEP,
        status=OperationStatus.SUCCEEDED,
        start_timestamp=datetime.now(UTC),
        end_timestamp=datetime.now(UTC),
    )

    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.operations = [op1]
    mock_execution.updates = []
    mock_execution.update_timestamps = []
    mock_execution.invocation_completions = []
    mock_execution.durable_execution_arn = ""
    mock_execution.start_input = Mock()
    mock_execution.result = Mock()
    mock_store.load.return_value = mock_execution

    result = executor.get_execution_history("test-arn", reverse_order=True)

    assert len(result.events) == 2
    # In reverse order, succeeded event should come first
    assert result.events[0].event_type == "StepSucceeded"
    assert result.events[1].event_type == "StepStarted"


def test_get_execution_history_pagination(executor, mock_store):
    """Test get_execution_history with pagination."""
    # Create multiple operations to generate many events
    operations = []
    for i in range(3):
        op = Operation(
            operation_id=f"op-{i}",
            operation_type=OperationType.STEP,
            status=OperationStatus.SUCCEEDED,
            start_timestamp=datetime.now(UTC),
            end_timestamp=datetime.now(UTC),
        )
        operations.append(op)

    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.operations = operations
    mock_execution.updates = []
    mock_execution.update_timestamps = []
    mock_execution.invocation_completions = []
    mock_execution.durable_execution_arn = ""
    mock_execution.start_input = Mock()
    mock_execution.result = Mock()
    mock_store.load.return_value = mock_execution

    # Test with max_items=2
    result = executor.get_execution_history("test-arn", max_items=2)

    assert len(result.events) == 2
    assert result.next_marker == "3"  # Next event_id


def test_get_execution_history_pagination_with_marker(executor, mock_store):
    """Test get_execution_history pagination with marker."""
    operations = []
    for i in range(3):
        op = Operation(
            operation_id=f"op-{i}",
            operation_type=OperationType.STEP,
            status=OperationStatus.SUCCEEDED,
            start_timestamp=datetime.now(UTC),
            end_timestamp=datetime.now(UTC),
        )
        operations.append(op)

    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.operations = operations
    mock_execution.updates = []
    mock_execution.update_timestamps = []
    mock_execution.invocation_completions = []
    mock_execution.durable_execution_arn = ""
    mock_execution.start_input = Mock()
    mock_execution.result = Mock()
    mock_store.load.return_value = mock_execution

    # Test with marker (start from event_id 3)
    result = executor.get_execution_history("test-arn", marker="3", max_items=2)

    assert len(result.events) == 2
    # Should get events with event_id >= 3


def test_get_execution_history_invalid_marker(executor, mock_store):
    """Test get_execution_history with invalid marker."""
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.operations = []
    mock_execution.updates = []
    mock_execution.update_timestamps = []
    mock_execution.invocation_completions = []
    mock_execution.durable_execution_arn = ""
    mock_execution.start_input = Mock()
    mock_execution.result = Mock()
    mock_store.load.return_value = mock_execution

    # Invalid marker should default to 1
    result = executor.get_execution_history("test-arn", marker="invalid")

    assert result.events == []
    assert result.next_marker is None


def _history_executor(mock_scheduler, mock_invoker, mock_checkpoint_processor):
    store = InMemoryExecutionStore()
    executor = Executor(store, mock_scheduler, mock_invoker, mock_checkpoint_processor)
    execution = Execution.new(
        StartDurableExecutionInput(
            account_id="123456789012",
            function_name="test-function",
            function_qualifier="$LATEST",
            execution_name="test-execution",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
            invocation_id="test-inv-id",
        )
    )
    execution.start()
    store.save(execution)
    return executor, execution.durable_execution_arn


@pytest.mark.parametrize("include", [True, False])
def test_get_execution_history_wait_cancelled_has_no_error(
    mock_scheduler, mock_invoker, mock_checkpoint_processor, include
):
    from aws_durable_execution_sdk_python.lambda_service import WaitOptions

    executor, arn = _history_executor(
        mock_scheduler, mock_invoker, mock_checkpoint_processor
    )
    executor._set_invocation_gate(arn, InvocationState.INVOKING)  # noqa: SLF001
    token = CheckpointToken(execution_arn=arn, token_sequence=0).to_str()
    token = executor.checkpoint_execution(
        arn,
        token,
        [
            OperationUpdate(
                operation_id="wait-1",
                operation_type=OperationType.WAIT,
                action=OperationAction.START,
                wait_options=WaitOptions(wait_seconds=60),
            )
        ],
    ).checkpoint_token
    executor.checkpoint_execution(
        arn,
        token,
        [
            OperationUpdate(
                operation_id="wait-1",
                operation_type=OperationType.WAIT,
                action=OperationAction.CANCEL,
                error=ErrorObject.from_message("boom"),
            )
        ],
    )

    events = executor.get_execution_history(arn, include_execution_data=include).events

    cancelled = [e for e in events if e.event_type == "WaitCancelled"]
    assert len(cancelled) == 1
    assert cancelled[0].wait_cancelled_details is not None
    assert cancelled[0].wait_cancelled_details.error is None


@pytest.mark.parametrize("include", [True, False])
def test_get_execution_history_redacts_execution_result_unless_included(
    mock_scheduler, mock_invoker, mock_checkpoint_processor, include
):
    executor, arn = _history_executor(
        mock_scheduler, mock_invoker, mock_checkpoint_processor
    )
    executor.complete_execution(arn, "ok")

    events = executor.get_execution_history(arn, include_execution_data=include).events

    succeeded = [e for e in events if e.event_type == "ExecutionSucceeded"]
    assert len(succeeded) == 1
    details = succeeded[0].execution_succeeded_details
    assert details is not None
    assert details.result is not None
    assert details.result.payload == ("ok" if include else None)
    assert details.result.truncated is (not include)


@pytest.mark.parametrize("include", [True, False])
def test_get_execution_history_redacts_execution_error_unless_included(
    mock_scheduler, mock_invoker, mock_checkpoint_processor, include
):
    executor, arn = _history_executor(
        mock_scheduler, mock_invoker, mock_checkpoint_processor
    )
    executor.fail_execution(arn, ErrorObject.from_message("boom"))

    events = executor.get_execution_history(arn, include_execution_data=include).events

    failed = [e for e in events if e.event_type == "ExecutionFailed"]
    assert len(failed) == 1
    details = failed[0].execution_failed_details
    assert details is not None
    assert details.error is not None
    assert details.error.truncated is (not include)
    if include:
        assert details.error.payload is not None
        assert details.error.payload.message == "boom"
    else:
        assert details.error.payload is None


def test_checkpoint_execution(mock_scheduler, mock_invoker, mock_checkpoint_processor):
    """Checkpoint with an empty update list returns a non-null
    new_execution_state with an empty operations list and a freshly
    advanced token. Uses a real store and
    Execution because the new flow consults token_sequence on the
    Execution, which a Mock can't reasonably stand in for.
    """
    store = InMemoryExecutionStore()
    real_executor = Executor(
        store, mock_scheduler, mock_invoker, mock_checkpoint_processor
    )

    start_input_val = StartDurableExecutionInput(
        account_id="123456789012",
        function_name="test-function",
        function_qualifier="$LATEST",
        execution_name="test-execution",
        execution_timeout_seconds=300,
        execution_retention_period_days=7,
        invocation_id="test-inv-id",
    )
    execution = Execution.new(start_input_val)
    execution.start()
    store.save(execution)
    arn = execution.durable_execution_arn

    # Simulate an active invocation so the invocation-state gate lets
    # the checkpoint through. _invoke_handler wires this
    # automatically.
    real_executor._set_invocation_gate(arn, InvocationState.INVOKING)  # noqa: SLF001

    initial_token = CheckpointToken(execution_arn=arn, token_sequence=0).to_str()

    result = real_executor.checkpoint_execution(arn, initial_token)

    assert result.checkpoint_token != initial_token
    assert result.new_execution_state is not None
    assert result.new_execution_state.operations == []
    assert result.new_execution_state.next_marker is None


def test_checkpoint_execution_invalid_token(
    mock_scheduler, mock_invoker, mock_checkpoint_processor
):
    """A checkpoint token whose token_sequence does not match the
    execution's current value is rejected with
    InvalidParameterValueException('Invalid checkpoint token').
    """
    store = InMemoryExecutionStore()
    real_executor = Executor(
        store, mock_scheduler, mock_invoker, mock_checkpoint_processor
    )

    start_input_val = StartDurableExecutionInput(
        account_id="123456789012",
        function_name="test-function",
        function_qualifier="$LATEST",
        execution_name="test-execution",
        execution_timeout_seconds=300,
        execution_retention_period_days=7,
        invocation_id="test-inv-id",
    )
    execution = Execution.new(start_input_val)
    execution.start()
    store.save(execution)

    with pytest.raises(
        InvalidParameterValueException, match="Invalid checkpoint token"
    ):
        real_executor.checkpoint_execution(
            execution.durable_execution_arn, "not-a-real-token"
        )


# Callback method tests


def test_send_callback_success(executor, mock_store):
    """Test send_callback_success method."""
    from aws_durable_execution_sdk_python_testing.token import CallbackToken

    # Create valid callback token
    callback_token = CallbackToken(execution_arn="test-arn", operation_id="op-123")
    callback_id = callback_token.to_str()

    # Create mock execution with callback operation
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.find_callback_operation.return_value = (0, Mock())
    mock_execution.complete_callback_success.return_value = Mock()
    mock_store.load.return_value = mock_execution

    with patch.object(executor, "_invoke_execution") as mock_invoke:
        result = executor.send_callback_success(callback_id, b"success-result")

    assert isinstance(result, SendDurableExecutionCallbackSuccessResponse)
    mock_store.load.assert_any_call("test-arn")
    mock_execution.complete_callback_success.assert_called_once_with(
        callback_id, b"success-result", now=ANY
    )
    mock_store.update.assert_called_once_with(mock_execution)
    # Verify execution is invoked after callback success
    mock_invoke.assert_called_once_with("test-arn")


def test_send_callback_success_empty_callback_id(executor):
    """Test send_callback_success with empty callback_id."""
    with pytest.raises(InvalidParameterValueException, match="callback_id is required"):
        executor.send_callback_success("")


def test_send_callback_success_none_callback_id(executor):
    """Test send_callback_success with None callback_id."""
    with pytest.raises(InvalidParameterValueException, match="callback_id is required"):
        executor.send_callback_success(None)


def test_send_callback_success_with_result(executor, mock_store):
    """Test send_callback_success with result data."""
    from aws_durable_execution_sdk_python_testing.token import CallbackToken

    # Create valid callback token
    callback_token = CallbackToken(execution_arn="test-arn", operation_id="op-123")
    callback_id = callback_token.to_str()

    # Create mock execution with callback operation
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.find_callback_operation.return_value = (0, Mock())
    mock_execution.complete_callback_success.return_value = Mock()
    mock_store.load.return_value = mock_execution

    with patch.object(executor, "_invoke_execution") as mock_invoke:
        result = executor.send_callback_success(callback_id, b"test-result")

    assert isinstance(result, SendDurableExecutionCallbackSuccessResponse)
    mock_execution.complete_callback_success.assert_called_once_with(
        callback_id, b"test-result", now=ANY
    )
    # Verify execution is invoked after callback success
    mock_invoke.assert_called_once_with("test-arn")


def test_send_callback_failure(executor, mock_store):
    """Test send_callback_failure method."""
    from aws_durable_execution_sdk_python_testing.token import CallbackToken

    # Create valid callback token
    callback_token = CallbackToken(execution_arn="test-arn", operation_id="op-123")
    callback_id = callback_token.to_str()

    # Create mock execution with callback operation
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.find_callback_operation.return_value = (0, Mock())
    mock_execution.complete_callback_failure.return_value = Mock()
    mock_store.load.return_value = mock_execution

    with patch.object(executor, "_invoke_execution") as mock_invoke:
        result = executor.send_callback_failure(callback_id)

    assert isinstance(result, SendDurableExecutionCallbackFailureResponse)
    mock_store.load.assert_any_call("test-arn")
    mock_store.update.assert_called_once_with(mock_execution)
    # Verify execution is invoked after callback failure
    mock_invoke.assert_called_once_with("test-arn")


def test_send_callback_failure_empty_callback_id(executor):
    """Test send_callback_failure with empty callback_id."""
    with pytest.raises(InvalidParameterValueException, match="callback_id is required"):
        executor.send_callback_failure("")


def test_send_callback_failure_none_callback_id(executor):
    """Test send_callback_failure with None callback_id."""
    with pytest.raises(InvalidParameterValueException, match="callback_id is required"):
        executor.send_callback_failure(None)


def test_send_callback_failure_with_error(executor, mock_store):
    """Test send_callback_failure with error object."""
    # Create valid callback token
    callback_token = CallbackToken(execution_arn="test-arn", operation_id="op-123")
    callback_id = callback_token.to_str()

    # Create mock execution with callback operation
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.find_callback_operation.return_value = (0, Mock())
    mock_execution.complete_callback_failure.return_value = Mock()
    mock_store.load.return_value = mock_execution

    error = ErrorObject.from_message("Test callback error")
    with patch.object(executor, "_invoke_execution") as mock_invoke:
        result = executor.send_callback_failure(callback_id, error)

    assert isinstance(result, SendDurableExecutionCallbackFailureResponse)
    mock_execution.complete_callback_failure.assert_called_once_with(
        callback_id, error, now=ANY
    )
    # Verify execution is invoked after callback failure
    mock_invoke.assert_called_once_with("test-arn")


def test_send_callback_heartbeat(executor, mock_store):
    """Test send_callback_heartbeat method."""
    # Create valid callback token
    callback_token = CallbackToken(execution_arn="test-arn", operation_id="op-123")
    callback_id = callback_token.to_str()

    # Create mock execution with callback operation
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_operation = Mock()
    mock_operation.status = OperationStatus.STARTED
    mock_execution.find_callback_operation.return_value = (0, mock_operation)
    mock_execution.updates = []
    mock_execution.update_timestamps = []  # No callback options to reset timeout
    mock_execution.invocation_completions = []
    mock_store.load.return_value = mock_execution

    result = executor.send_callback_heartbeat(callback_id)

    assert isinstance(result, SendDurableExecutionCallbackHeartbeatResponse)
    # Called twice: once in get_execution, once in _reset_callback_heartbeat_timeout
    # get_execution + _reset_callback_heartbeat_timeout, plus the
    # worker's completion-reload after the lane task.
    assert mock_store.load.call_count >= 2
    mock_execution.find_callback_operation.assert_called_once_with(callback_id)


def test_send_callback_heartbeat_empty_callback_id(executor):
    """Test send_callback_heartbeat with empty callback_id."""
    with pytest.raises(InvalidParameterValueException, match="callback_id is required"):
        executor.send_callback_heartbeat("")


def test_send_callback_heartbeat_none_callback_id(executor):
    """Test send_callback_heartbeat with None callback_id."""
    with pytest.raises(InvalidParameterValueException, match="callback_id is required"):
        executor.send_callback_heartbeat(None)


def test_complete_execution_no_result(mock_store, executor):
    """Test complete_execution when execution has no result after completion."""
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.result = None  # No result after completion
    mock_store.load.return_value = mock_execution

    with patch.object(executor, "_complete_events"):
        with pytest.raises(IllegalStateException, match="Execution result is required"):
            executor.complete_execution("test-arn", "result")


def test_fail_execution_no_result(mock_store, executor):
    """Test fail_execution when execution has no result after failure."""
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.result = None  # No result after failure
    mock_store.load.return_value = mock_execution
    error = ErrorObject.from_message("test error")

    with patch.object(executor, "_complete_events"):
        with pytest.raises(IllegalStateException, match="Execution result is required"):
            executor.fail_execution("test-arn", error)


def test_send_callback_heartbeat_inactive_callback(mock_store, executor):
    """Test send_callback_heartbeat with inactive callback."""

    # Create valid callback token
    callback_token = CallbackToken(execution_arn="test-arn", operation_id="op-123")
    callback_id = callback_token.to_str()

    # Create mock execution with inactive callback operation
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_operation = Mock()
    mock_operation.status = OperationStatus.SUCCEEDED  # Not STARTED
    mock_execution.find_callback_operation.return_value = (0, mock_operation)
    mock_store.load.return_value = mock_execution

    with pytest.raises(ResourceNotFoundException, match="Callback .* is not active"):
        executor.send_callback_heartbeat(callback_id)


def test_send_callback_success_invalid_token(executor):
    """Test send_callback_success with invalid token format."""
    with pytest.raises(
        ResourceNotFoundException, match="Failed to process callback success"
    ):
        executor.send_callback_success("invalid-token")


def test_send_callback_failure_invalid_token(executor):
    """Test send_callback_failure with invalid token format."""
    with pytest.raises(
        ResourceNotFoundException, match="Failed to process callback failure"
    ):
        executor.send_callback_failure("invalid-token")


def test_send_callback_heartbeat_invalid_token(executor):
    """Test send_callback_heartbeat with invalid token format."""
    with pytest.raises(
        ResourceNotFoundException, match="Failed to process callback heartbeat"
    ):
        executor.send_callback_heartbeat("invalid-token")


def test_complete_events_no_event(executor):
    """Test _complete_events when no event exists."""
    executor._store.load.return_value.parent_execution_arn = None  # top-level
    # Should not raise exception when event doesn't exist
    executor._complete_events("nonexistent-arn")  # Should handle gracefully


# Tests for callback timeout functionality


def test_callback_timeout_scheduling(executor, mock_store, mock_scheduler):
    """Test that callback timeouts are scheduled when callback is created."""
    # Create callback options with both timeouts
    callback_options = CallbackOptions(timeout_seconds=60, heartbeat_timeout_seconds=30)

    # Set up completion event
    executor._completion_events["test-arn"] = Mock()

    # Test the timeout scheduling directly with correct parameters
    executor._schedule_callback_timeouts("test-arn", callback_options, "callback-id")

    # Verify scheduler was called for both timeouts
    assert mock_scheduler.call_later.call_count == 2  # main timeout + heartbeat timeout


def test_callback_timeout_cleanup(executor, mock_store):
    """Test that callback timeouts are cleaned up when callback completes."""
    # Create mock timeout events
    timeout_event = Mock()
    heartbeat_event = Mock()

    executor._callback_timeouts["callback-id"] = timeout_event
    executor._callback_heartbeats["callback-id"] = heartbeat_event

    # Trigger cleanup
    executor._cleanup_callback_timeouts("callback-id")

    # Verify events were cancelled and removed
    timeout_event.cancel.assert_called_once()
    heartbeat_event.cancel.assert_called_once()
    assert "callback-id" not in executor._callback_timeouts
    assert "callback-id" not in executor._callback_heartbeats


def test_callback_heartbeat_timeout_reset(executor, mock_store, mock_scheduler):
    """Test that heartbeat timeout is reset when heartbeat is received."""

    # Create callback token
    callback_token = CallbackToken(execution_arn="test-arn", operation_id="op-123")
    callback_id = callback_token.to_str()

    # Create mock execution with callback options
    mock_execution = Mock()
    mock_execution.is_paused = False
    callback_options = CallbackOptions(heartbeat_timeout_seconds=30)
    update = OperationUpdate(
        operation_id="op-123",
        operation_type=OperationType.CALLBACK,
        action=OperationAction.START,
        callback_options=callback_options,
    )
    mock_execution.updates = [update]

    mock_store.load.return_value = mock_execution
    mock_scheduler.create_event.return_value = Mock()

    # Set up existing heartbeat event
    old_event = Mock()
    executor._callback_heartbeats[callback_id] = old_event

    # Reset heartbeat timeout
    executor._reset_callback_heartbeat_timeout(callback_id, "test-arn")

    # Verify old event was cancelled and new one scheduled
    old_event.cancel.assert_called_once()
    mock_scheduler.call_later.assert_called()


def test_callback_timeout_handlers(executor, mock_store):
    """Test callback timeout and heartbeat timeout handlers."""
    # Create callback token
    callback_token = CallbackToken(execution_arn="test-arn", operation_id="op-123")
    callback_id = callback_token.to_str()

    # Create mock execution
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.is_complete = False
    mock_store.load.return_value = mock_execution

    # Test main timeout handler
    executor._on_callback_timeout("test-arn", callback_id)

    # Verify callback was failed with timeout error
    mock_execution.complete_callback_timeout.assert_called()
    timeout_error = mock_execution.complete_callback_timeout.call_args[0][1]
    assert timeout_error.message == "Callback timed out"
    assert timeout_error.type == "Callback.Timeout"

    # Reset mocks for heartbeat test
    mock_execution.reset_mock()

    # Test heartbeat timeout handler
    executor._on_callback_heartbeat_timeout("test-arn", callback_id)

    # Verify callback was failed with heartbeat timeout error
    mock_execution.complete_callback_timeout.assert_called()
    heartbeat_error = mock_execution.complete_callback_timeout.call_args[0][1]
    assert heartbeat_error.message == "Callback timed out on heartbeat"
    assert heartbeat_error.type == "Callback.Heartbeat"


def test_callback_timeout_completed_execution(executor, mock_store):
    """Test that timeout handlers ignore completed executions."""

    # Create callback token
    callback_token = CallbackToken(execution_arn="test-arn", operation_id="op-123")
    callback_id = callback_token.to_str()

    # Create completed execution
    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.is_complete = True
    mock_store.load.return_value = mock_execution

    # Test timeout handlers with completed execution
    executor._on_callback_timeout("test-arn", callback_id)
    executor._on_callback_heartbeat_timeout("test-arn", callback_id)

    # Verify no callback operations were performed
    mock_execution.complete_callback_timeout.assert_not_called()
    mock_store.update.assert_not_called()


def test_schedule_callback_timeouts_no_callback_details(executor, mock_store):
    """Test _schedule_callback_timeouts when operation has no callback details."""

    # Create operation without callback details
    operation = Operation(
        operation_id="op-123",
        operation_type=OperationType.CALLBACK,
        status=OperationStatus.STARTED,
        callback_details=None,
    )

    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.find_operation.return_value = (0, operation)
    mock_store.load.return_value = mock_execution

    # Should return early without scheduling
    executor._schedule_callback_timeouts("test-arn", "op-123", "callback-id")

    # No scheduler calls should be made
    assert len(executor._callback_timeouts) == 0
    assert len(executor._callback_heartbeats) == 0


def test_schedule_callback_timeouts_no_callback_options(executor, mock_store):
    """Test _schedule_callback_timeouts when no callback options are found."""

    # Create operation with callback details but no matching updates
    operation = Operation(
        operation_id="op-123",
        operation_type=OperationType.CALLBACK,
        status=OperationStatus.STARTED,
        callback_details=CallbackDetails(callback_id="callback-id"),
    )

    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.find_operation.return_value = (0, operation)
    mock_execution.updates = []
    mock_execution.update_timestamps = []  # No updates with callback options
    mock_execution.invocation_completions = []
    mock_store.load.return_value = mock_execution

    # Should return early without scheduling
    executor._schedule_callback_timeouts("test-arn", "op-123", "callback-id")

    # No scheduler calls should be made
    assert len(executor._callback_timeouts) == 0
    assert len(executor._callback_heartbeats) == 0


def test_schedule_callback_timeouts_zero_timeouts(executor, mock_store, mock_scheduler):
    """Test _schedule_callback_timeouts with zero timeout values."""
    # Create operation with callback details
    operation = Operation(
        operation_id="op-123",
        operation_type=OperationType.CALLBACK,
        status=OperationStatus.STARTED,
        callback_details=CallbackDetails(callback_id="callback-id"),
    )

    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.find_operation.return_value = (0, operation)

    # Create update with zero timeouts (disabled)
    callback_options = CallbackOptions(timeout_seconds=0, heartbeat_timeout_seconds=0)
    update = OperationUpdate(
        operation_id="op-123",
        operation_type=OperationType.CALLBACK,
        action=OperationAction.START,
        callback_options=callback_options,
    )
    mock_execution.updates = [update]

    mock_store.load.return_value = mock_execution
    executor._completion_events["test-arn"] = Mock()

    # Should not schedule any timeouts
    executor._schedule_callback_timeouts("test-arn", "op-123", "callback-id")

    # No scheduler calls should be made
    mock_scheduler.call_later.assert_not_called()
    assert len(executor._callback_timeouts) == 0
    assert len(executor._callback_heartbeats) == 0


def test_schedule_callback_timeouts_only_main_timeout(
    executor, mock_store, mock_scheduler
):
    """Test _schedule_callback_timeouts with only main timeout configured."""

    # Create callback options with only main timeout
    callback_options = CallbackOptions(timeout_seconds=60, heartbeat_timeout_seconds=0)

    executor._completion_events["test-arn"] = Mock()

    executor._schedule_callback_timeouts("test-arn", callback_options, "callback-id")

    # Only main timeout should be scheduled
    assert mock_scheduler.call_later.call_count == 1
    assert len(executor._callback_timeouts) == 1
    assert len(executor._callback_heartbeats) == 0


def test_schedule_callback_timeouts_only_heartbeat_timeout(
    executor, mock_store, mock_scheduler
):
    """Test _schedule_callback_timeouts with only heartbeat timeout configured."""
    # Create callback options with only heartbeat timeout
    callback_options = CallbackOptions(timeout_seconds=0, heartbeat_timeout_seconds=30)

    executor._completion_events["test-arn"] = Mock()

    executor._schedule_callback_timeouts("test-arn", callback_options, "callback-id")

    # Only heartbeat timeout should be scheduled
    assert mock_scheduler.call_later.call_count == 1
    assert len(executor._callback_timeouts) == 0
    assert len(executor._callback_heartbeats) == 1


def test_schedule_callback_timeouts_exception_handling(executor, mock_store):
    """Test _schedule_callback_timeouts handles exceptions gracefully."""
    # Make get_execution raise an exception
    mock_store.load.side_effect = Exception("Test error")

    # Should not raise exception
    executor._schedule_callback_timeouts("test-arn", "op-123", "callback-id")

    # No timeouts should be scheduled
    assert len(executor._callback_timeouts) == 0
    assert len(executor._callback_heartbeats) == 0


def test_on_timed_out(executor, mock_store):
    """Test on_timed_out method."""
    # Create real execution instance
    mock_start_input = Mock()
    mock_start_input.execution_name = "test-execution"
    mock_start_input.function_name = "test-function"

    execution = Execution(
        durable_execution_arn="test-arn",
        start_input=mock_start_input,
        operations=[Mock()],
    )
    execution.is_complete = False
    mock_store.load.return_value = execution

    error = ErrorObject.from_message("Execution timeout")

    with patch.object(executor, "_complete_events") as mock_complete_events:
        executor.on_timed_out("test-arn", error)

    mock_store.load.assert_any_call(execution_arn="test-arn")
    mock_store.update.assert_called_once_with(execution)
    mock_complete_events.assert_called_once_with(execution_arn="test-arn")
    assert execution.is_complete is True
    assert execution.close_status == ExecutionStatus.TIMED_OUT
    assert execution.result.error == error


def test_on_stopped(executor):
    """Test on_stopped method."""
    error = ErrorObject.from_message("Execution stopped")

    with patch.object(executor, "fail_execution") as mock_fail:
        executor.on_stopped("test-arn", error)

    mock_fail.assert_called_once_with("test-arn", error)


def test_resolve_dispatch_rejects_a_malformed_target_it_was_handed(
    executor, mock_store, start_input
):
    """Checkpoint validation normally rejects a malformed target first; a
    dispatch that bypassed it still fails with the service's message."""
    parent = Mock()
    parent.is_complete = False
    parent.start_input = start_input
    mock_store.load.return_value = parent
    executor._child_dispatcher = Mock()  # noqa: SLF001

    result = executor._resolve_dispatch(  # noqa: SLF001
        "parent-arn", "op-1", "not a function", None, None
    )

    assert isinstance(result, KnownOutcome)
    assert result.outcome.error is not None
    assert result.outcome.error.message == "Invalid function ARN 'not a function'"
    executor._child_dispatcher.dispatch.assert_not_called()  # noqa: SLF001


def test_resolve_dispatch_carries_name_and_qualifier_separately(
    executor, mock_store, start_input
):
    parent = Mock()
    parent.is_complete = False
    parent.start_input = start_input
    mock_store.load.return_value = parent
    executor._child_dispatcher = Mock()  # noqa: SLF001

    executor._resolve_dispatch(  # noqa: SLF001
        "parent-arn",
        "op-1",
        "arn:aws:lambda:us-west-2:123456789012:function:child:prod",
        None,
        "{}",
    )

    request = executor._child_dispatcher.dispatch.call_args.args[0]  # noqa: SLF001
    assert (request.function_name, request.qualifier) == ("child", "prod")
    assert request.lookup_keys() == ("child:prod", "child")


# region Chained invoke preflight


def test_preflight_without_a_dispatcher_fails_the_target(executor):
    """A runner with no dispatcher cannot dispatch anything, so the target
    fails in the checkpoint response with the same message dispatch gives."""
    executor._child_dispatcher = None  # noqa: SLF001

    error = executor.preflight_chained_invoke("child")

    assert error is not None
    assert error.message == "This runner has no chained-invoke dispatcher configured."
    assert error.type is None


def test_preflight_rejects_a_malformed_target(executor):
    executor._child_dispatcher = Mock()  # noqa: SLF001

    error = executor.preflight_chained_invoke("not a function name!")

    assert error is not None
    assert "not a function name!" in (error.message or "")
    executor._child_dispatcher.preflight.assert_not_called()  # noqa: SLF001


def test_preflight_asks_the_dispatcher_with_the_parsed_target(executor):
    from aws_durable_execution_sdk_python_testing.child_dispatcher import (
        ChildOutcome,
        FunctionTarget,
    )

    dispatcher = Mock()
    dispatcher.preflight.return_value = None
    executor._child_dispatcher = dispatcher  # noqa: SLF001

    assert executor.preflight_chained_invoke("child:prod") is None
    dispatcher.preflight.assert_called_once_with(
        FunctionTarget(name="child", qualifier="prod", account_id=None, region=None)
    )

    error = ErrorObject.from_message("Function not found: child.")
    dispatcher.preflight.return_value = ChildOutcome(error=error)
    assert executor.preflight_chained_invoke("child") is error


# endregion


def _linked_parent_and_child(
    store,
    parent_name: str = "parent",
    child_name: str = "child",
    *,
    child_terminal: bool = True,
) -> tuple[Execution, Execution]:
    """Persist a parent with a STARTED chained invoke and its linked child.

    Both halves of the link are stored: the parent lists the child under
    the operation id, and the child names its parent. The child has
    succeeded unless ``child_terminal`` is False, in which case it is
    still running.
    """
    parent = Execution.new(
        StartDurableExecutionInput(
            account_id="123456789012",
            function_name=parent_name,
            function_qualifier="$LATEST",
            execution_name="parent-exec",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
            invocation_id="parent-inv",
        )
    )
    parent.start()
    parent.operations.append(
        Operation(
            operation_id="invoke-1",
            operation_type=OperationType.CHAINED_INVOKE,
            status=OperationStatus.STARTED,
        )
    )
    child = Execution.new(
        StartDurableExecutionInput(
            account_id="123456789012",
            function_name=child_name,
            function_qualifier="$LATEST",
            execution_name="child-exec",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
            invocation_id="child-inv",
        )
    )
    child.parent_execution_arn = parent.durable_execution_arn
    parent.record_chained_invoke_child("invoke-1", child.durable_execution_arn)
    child.start()
    if child_terminal:
        child.complete_success('{"squared": 16}')
    store.save(parent)
    store.save(child)
    return parent, child


def test_terminal_child_reaches_its_parent_after_a_restart(
    tmp_path, mock_scheduler, mock_invoker, mock_checkpoint_processor
):
    """A fresh executor over the same store has no memory link for the
    child. The child is then stopped through the public API, as a
    StopDurableExecution call would after a restart. The persisted halves
    of the link are enough: the parent's operation completes with the
    stop error and the parent is re-invoked.
    """
    store = FileSystemExecutionStore(tmp_path)
    parent, child = _linked_parent_and_child(store, child_terminal=False)
    restarted = Executor(store, mock_scheduler, mock_invoker, mock_checkpoint_processor)
    assert restarted._chained_invoke_links == {}  # noqa: SLF001

    restarted.stop_execution(
        child.durable_execution_arn,
        error=ErrorObject.from_message("operator stopped the child"),
    )
    # The parent-side transition runs on the parent's lane, in FIFO
    # order; a no-op behind it is a barrier.
    restarted._registry.submit(  # noqa: SLF001
        parent.durable_execution_arn, CallableTask(lambda: None)
    ).result(timeout=5)

    _, operation = store.load(parent.durable_execution_arn).find_operation("invoke-1")
    assert operation.status is OperationStatus.STOPPED
    assert (
        operation.chained_invoke_details.error.message == "operator stopped the child"
    )
    assert (
        store.load(child.durable_execution_arn).current_status()
        is ExecutionStatus.STOPPED
    )
    # The parent is re-invoked to observe the completion.
    assert mock_scheduler.call_later.call_count >= 1


def test_persisted_link_completes_the_parent_when_the_child_already_succeeded(
    tmp_path, mock_scheduler, mock_invoker, mock_checkpoint_processor
):
    """The fallback itself, with a child that succeeded: the parent's
    operation takes the child's result."""
    store = FileSystemExecutionStore(tmp_path)
    parent, child = _linked_parent_and_child(store)
    restarted = Executor(store, mock_scheduler, mock_invoker, mock_checkpoint_processor)

    restarted._notify_parent_of_terminal_child(child.durable_execution_arn)  # noqa: SLF001
    restarted._registry.submit(  # noqa: SLF001
        parent.durable_execution_arn, CallableTask(lambda: None)
    ).result(timeout=5)

    _, operation = store.load(parent.durable_execution_arn).find_operation("invoke-1")
    assert operation.status is OperationStatus.SUCCEEDED
    assert operation.chained_invoke_details.result == '{"squared": 16}'


def test_terminal_execution_without_a_parent_notifies_nobody(
    mock_scheduler, mock_invoker, mock_checkpoint_processor
):
    store = InMemoryExecutionStore()
    parent, child = _linked_parent_and_child(store)
    child.parent_execution_arn = None
    store.save(child)
    fresh = Executor(store, mock_scheduler, mock_invoker, mock_checkpoint_processor)

    fresh._notify_parent_of_terminal_child(child.durable_execution_arn)  # noqa: SLF001

    _, operation = store.load(parent.durable_execution_arn).find_operation("invoke-1")
    assert operation.status is OperationStatus.STARTED
    mock_scheduler.call_later.assert_not_called()


def test_persisted_link_ignores_a_parent_that_does_not_list_the_child(
    mock_scheduler, mock_invoker, mock_checkpoint_processor
):
    store = InMemoryExecutionStore()
    parent, child = _linked_parent_and_child(store)
    parent.chained_invoke_children.clear()
    store.save(parent)
    fresh = Executor(store, mock_scheduler, mock_invoker, mock_checkpoint_processor)

    assert fresh._persisted_link(child) is None  # noqa: SLF001
    assert fresh._persisted_link(None) is None  # noqa: SLF001


@pytest.mark.parametrize(
    ("qualifier", "arn_suffix", "version"),
    [
        ("$LATEST", "child:$LATEST", "$LATEST"),
        ("3", "child:3", "3"),
        ("prod", "child:$LATEST", "$LATEST"),
        ("$LATEST.PUBLISHED", "child:$LATEST.PUBLISHED", "$LATEST.PUBLISHED"),
    ],
)
def test_get_execution_details_reports_the_qualified_identity(
    mock_scheduler,
    mock_invoker,
    mock_checkpoint_processor,
    qualifier,
    arn_suffix,
    version,
):
    """FunctionArn is qualified with the executed version and Version
    carries the same value, as the service reports them; both come from
    the execution's own region."""
    store = InMemoryExecutionStore()
    real_executor = Executor(
        store,
        mock_scheduler,
        mock_invoker,
        mock_checkpoint_processor,
        region="us-west-2",
    )
    output = real_executor.start_execution(
        StartDurableExecutionInput(
            account_id="123456789012",
            function_name="child",
            function_qualifier=qualifier,
            execution_name="child-run",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
            invocation_id="inv-1",
        )
    )

    details = real_executor.get_execution_details(output.execution_arn)

    assert (
        details.function_arn
        == f"arn:aws:lambda:us-west-2:123456789012:function:{arn_suffix}"
    )
    assert details.version == version
    assert real_executor.region == "us-west-2"


def _run_dispatch_with_blocked_target(
    executor, *, shutdown_before_result: bool, block_in: str = "invocation"
):
    """Drive one dispatch that blocks until released, in target resolution
    or in the plain-target invoke.

    Returns the number of completions applied to the parent.
    """
    import threading

    from aws_durable_execution_sdk_python_testing.child_dispatcher import (
        ChildOutcome,
        RunInvocation,
    )

    release = threading.Event()
    applied: list[ChildOutcome] = []

    def invocation() -> ChildOutcome:
        if block_in == "invocation":
            release.wait(5)
        return ChildOutcome(result="42")

    def resolve(*_args) -> RunInvocation:
        if block_in == "resolve":
            release.wait(5)
        return RunInvocation(invocation=invocation)

    async def record(_arn: str, _op: str, outcome: ChildOutcome) -> None:
        applied.append(outcome)

    executor._resolve_dispatch = resolve  # noqa: SLF001
    executor._finish_from_outcome = record  # noqa: SLF001
    dispatch = executor._dispatch_chained_invoke(  # noqa: SLF001
        "parent-arn", "invoke-1", "child", None, None
    )

    async def main() -> None:
        task = asyncio.ensure_future(dispatch())
        await asyncio.sleep(0.1)  # the blocking thread is now waiting
        if shutdown_before_result:
            executor.shutdown()
        release.set()
        await task

    asyncio.run(main())
    return len(applied)


def test_a_target_result_that_lands_after_shutdown_is_dropped(executor):
    """The blocked target thread returns after shutdown. Its result must
    not be applied to the parent, whose store may already be closed."""
    assert _run_dispatch_with_blocked_target(executor, shutdown_before_result=True) == 0


def test_a_target_resolved_after_shutdown_is_not_dispatched(executor):
    """Shutdown while the target is still being resolved: nothing is
    invoked and nothing is applied."""
    assert (
        _run_dispatch_with_blocked_target(
            executor, shutdown_before_result=True, block_in="resolve"
        )
        == 0
    )


def test_a_target_result_before_shutdown_is_applied(executor):
    """Positive control for the tests above: without shutdown the same
    result completes the parent's operation once."""
    assert (
        _run_dispatch_with_blocked_target(executor, shutdown_before_result=False) == 1
    )


def test_a_handler_response_that_lands_after_shutdown_is_not_recorded(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """The handler invocation returns after shutdown. Its response is
    dropped instead of being recorded on the execution."""
    import threading

    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = False
    mock_execution.start_input = start_input
    mock_execution.region = "us-west-2"
    mock_invoker.create_invocation_input.return_value = Mock()
    release = threading.Event()

    def blocked_invoke(*_args, **_kwargs) -> InvokeResponse:
        release.wait(5)
        return InvokeResponse(
            invocation_output=DurableExecutionInvocationOutput(
                status=InvocationStatus.SUCCEEDED, result="late"
            ),
            request_id="late-request",
        )

    mock_invoker.invoke.side_effect = blocked_invoke
    executor._finish_invocation = Mock()  # noqa: SLF001

    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution
        mock_store.load.return_value = mock_execution
        executor.start_execution(start_input)
        handler = mock_scheduler.call_later.call_args_list[-1][0][0]

        async def main() -> None:
            task = asyncio.ensure_future(handler())
            await asyncio.sleep(0.1)  # the invoke thread is now blocked
            executor.shutdown()
            release.set()
            await task

        asyncio.run(main())

    mock_invoker.invoke.assert_called_once()
    executor._finish_invocation.assert_not_called()  # noqa: SLF001


def test_a_child_whose_record_cannot_be_read_fails_the_parent_operation(
    mock_scheduler, mock_invoker, mock_checkpoint_processor
):
    """The memory link names the parent, but the child cannot be loaded.
    The parent's operation still completes, as FAILED, so the parent is
    never left waiting on a child the runner cannot read."""
    store = InMemoryExecutionStore()
    parent, child = _linked_parent_and_child(store)
    real_executor = Executor(
        store, mock_scheduler, mock_invoker, mock_checkpoint_processor
    )
    real_executor._chained_invoke_links[child.durable_execution_arn] = (  # noqa: SLF001
        parent.durable_execution_arn,
        "invoke-1",
    )
    store._store.pop(child.durable_execution_arn)  # noqa: SLF001

    real_executor._notify_parent_of_terminal_child(child.durable_execution_arn)  # noqa: SLF001
    real_executor._registry.submit(  # noqa: SLF001
        parent.durable_execution_arn, CallableTask(lambda: None)
    ).result(timeout=5)

    _, operation = store.load(parent.durable_execution_arn).find_operation("invoke-1")
    assert operation.status is OperationStatus.FAILED
    assert "could not be read" in operation.chained_invoke_details.error.message


def test_a_child_start_that_runs_into_shutdown_persists_and_launches_nothing(
    mock_scheduler, mock_invoker, mock_checkpoint_processor
):
    """Shutdown begins while the child-start task is already running.
    Nothing is persisted and nothing is scheduled: a child created now
    would never be invoked."""
    store = InMemoryExecutionStore()
    parent, _ = _linked_parent_and_child(store)
    real_executor = Executor(
        store, mock_scheduler, mock_invoker, mock_checkpoint_processor
    )
    child_start = StartDurableExecutionInput(
        account_id="123456789012",
        function_name="child",
        function_qualifier="$LATEST",
        execution_name="late-child",
        execution_timeout_seconds=300,
        execution_retention_period_days=7,
    )
    real_executor.shutdown()

    real_executor._start_child_execution(  # noqa: SLF001
        parent.durable_execution_arn, "invoke-2", child_start
    )

    assert len(store.list_all()) == 2  # parent and the original child only
    mock_scheduler.call_later.assert_not_called()


def test_a_completion_during_the_invocation_reaches_the_next_input(
    mock_scheduler, mock_invoker, mock_checkpoint_processor
):
    """A chained target completes while the parent handler is still
    running, and no checkpoint response delivers it. The service lists it
    in the next invocation's UpdatedOperationIds, because the handler never
    observed it. So must the runner."""
    store = InMemoryExecutionStore()
    parent, _child = _linked_parent_and_child(store)
    real_executor = Executor(
        store, mock_scheduler, mock_invoker, mock_checkpoint_processor
    )
    arn = parent.durable_execution_arn
    now = datetime.now(UTC)

    # The parent's input is built, then the child's completion lands.
    running = store.load(arn)
    running.mark_state_delivered()
    store.save(running)
    real_executor._apply_chained_invoke_completion(  # noqa: SLF001
        arn, "invoke-1", OperationStatus.SUCCEEDED, '{"squared": 16}', None
    )

    # Then the current invocation returns successfully.
    finished = store.load(arn)
    finished.record_invocation_completion(now, now, "request-1")
    finished.record_successful_invocation()
    store.save(finished)

    # The next input lists the completion.
    assert store.load(arn).updated_operation_ids == ["invoke-1"]


def test_a_target_exception_that_lands_after_shutdown_is_dropped(executor):
    """The target raises after shutdown, or the pool refuses it. The
    exception path must not complete the parent's operation either."""
    import threading

    from aws_durable_execution_sdk_python_testing.child_dispatcher import (
        ChildOutcome,
        RunInvocation,
    )

    release = threading.Event()
    applied: list[ChildOutcome] = []

    def invocation() -> ChildOutcome:
        release.wait(5)
        msg = "target exploded after shutdown"
        raise RuntimeError(msg)

    async def record(_arn: str, _op: str, outcome: ChildOutcome) -> None:
        applied.append(outcome)

    executor._resolve_dispatch = Mock(  # noqa: SLF001
        return_value=RunInvocation(invocation=invocation)
    )
    executor._finish_from_outcome = record  # noqa: SLF001
    dispatch = executor._dispatch_chained_invoke(  # noqa: SLF001
        "parent-arn", "invoke-1", "child", None, None
    )

    async def main() -> None:
        task = asyncio.ensure_future(dispatch())
        await asyncio.sleep(0.1)
        executor.shutdown()
        release.set()
        await task

    asyncio.run(main())
    assert applied == []


def test_a_handler_error_that_lands_after_shutdown_is_not_retried(
    executor, mock_store, mock_scheduler, mock_invoker, start_input
):
    """The handler invocation raises after shutdown. No retry is recorded
    and nothing is rescheduled."""
    import threading

    mock_execution = Mock()
    mock_execution.is_paused = False
    mock_execution.durable_execution_arn = "test-arn"
    mock_execution.is_complete = False
    mock_execution.start_input = start_input
    mock_execution.region = "us-west-2"
    mock_invoker.create_invocation_input.return_value = Mock()
    release = threading.Event()

    def failing_invoke(*_args, **_kwargs) -> InvokeResponse:
        release.wait(5)
        msg = "connection reset"
        raise ConnectionError(msg)

    mock_invoker.invoke.side_effect = failing_invoke
    executor._retry_after_error = Mock()  # noqa: SLF001

    with patch(
        "aws_durable_execution_sdk_python_testing.executor.Execution"
    ) as mock_execution_class:
        mock_execution_class.new.return_value = mock_execution
        mock_store.load.return_value = mock_execution
        executor.start_execution(start_input)
        handler = mock_scheduler.call_later.call_args_list[-1][0][0]

        async def main() -> None:
            task = asyncio.ensure_future(handler())
            await asyncio.sleep(0.1)
            executor.shutdown()
            release.set()
            await task

        asyncio.run(main())

    executor._retry_after_error.assert_not_called()  # noqa: SLF001


def test_shutdown_waits_for_a_child_start_already_past_its_check(
    mock_scheduler, mock_invoker, mock_checkpoint_processor
):
    """Shutdown begins while a child start is blocked inside
    _create_execution, after its check. Shutdown waits for that start,
    so the child is created, linked and launched as one unit, and no
    half-made child is left in the store."""
    import threading

    store = InMemoryExecutionStore()
    parent, _ = _linked_parent_and_child(store)
    real_executor = Executor(
        store, mock_scheduler, mock_invoker, mock_checkpoint_processor
    )
    child_start = StartDurableExecutionInput(
        account_id="123456789012",
        function_name="child",
        function_qualifier="$LATEST",
        execution_name="racing-child",
        execution_timeout_seconds=300,
        execution_retention_period_days=7,
    )
    inside_create = threading.Event()
    release_create = threading.Event()
    original_create = real_executor._create_execution  # noqa: SLF001

    def blocked_create(*args, **kwargs):
        inside_create.set()
        release_create.wait(5)
        return original_create(*args, **kwargs)

    real_executor._create_execution = blocked_create  # noqa: SLF001

    starter = threading.Thread(
        target=real_executor._start_child_execution,  # noqa: SLF001
        args=(parent.durable_execution_arn, "invoke-2", child_start),
    )
    starter.start()
    assert inside_create.wait(5)

    shutdown_done = threading.Event()
    threading.Thread(
        target=lambda: (real_executor.shutdown(), shutdown_done.set())
    ).start()
    time.sleep(0.2)
    assert not shutdown_done.is_set()  # shutdown is waiting for the start

    release_create.set()
    starter.join(5)
    assert shutdown_done.wait(5)

    children = [
        e for e in store.list_all() if e.start_input.execution_name == "racing-child"
    ]
    assert len(children) == 1
    assert (
        store.load(parent.durable_execution_arn).chained_invoke_children["invoke-2"]
        == children[0].durable_execution_arn
    )
    # The child was launched: its timeout and its first invocation are scheduled.
    assert mock_scheduler.call_later.call_count == 2


# region Distributed map


def _dmap_options(
    processor: str = "square",
    items: tuple[str, ...] = ("1", "2"),
    *,
    completion: DistributedMapCompletionConfig | None = None,
    max_concurrency: int = 1,
    max_items: int | None = None,
) -> DistributedMapOptions:
    return DistributedMapOptions(
        max_concurrency=max_concurrency,
        source=DistributedMapSourceConfig(
            source_type=DistributedMapSourceType.INLINE,
            max_items=max_items,
            inline_source_config=DistributedMapInlineSourceConfig(items=list(items)),
        ),
        processor=DistributedMapProcessorConfig(
            function_name=processor,
            function_response_types=[
                DistributedMapFunctionResponseType.REPORT_BATCH_ITEM_OUTCOMES
            ],
            # One item per batch.
            batch_size=1,
            max_retry_attempts=0,
        ),
        completion_config=completion,
        result_collection=DistributedMapResultCollectionConfig(
            DistributedMapResultCollectionMode.INLINE
        ),
    )


def _square(event: dict, context: Any) -> dict:
    return process_distributed_map_items(event, lambda item, item_ctx: item * item)


def _fail_item(item: int, item_ctx: Any) -> int:
    msg = f"bad {item}"
    raise ValueError(msg)


def _always_fails(event: dict, context: Any) -> dict:
    return process_distributed_map_items(event, _fail_item)


def _scheduled_run(
    executor: Executor,
    execution_arn: str,
    operation_id: str,
    options: DistributedMapOptions,
) -> Any:
    """Return the async function that on_distributed_map_started passes to call_later."""
    with patch.object(executor, "_scheduler") as scheduler:
        executor.on_distributed_map_started(execution_arn, operation_id, options)
    return scheduler.call_later.call_args.args[0]


class _DmapRunner:
    """A real executor and scheduler for distributed map runs, with the parent re-invoke recorded."""

    def __init__(
        self,
        functions: dict[str, Any] | None = None,
        *,
        with_adapter: bool = True,
    ) -> None:
        from aws_durable_execution_sdk_python_testing.scheduler import Scheduler

        self.registry = FunctionRegistry()
        for name, handler in (functions or {"square": _square}).items():
            self.registry.register(name, handler, is_durable=False)
        self.store = InMemoryExecutionStore()
        self.scheduler = Scheduler()
        self.scheduler.start()
        self.executor = Executor(
            self.store,
            self.scheduler,
            Mock(),
            Mock(),
            clock=SkipClock(),
            distributed_map_functions=InProcessDistributedMapFunctions(
                self.registry,
                lambda _call: SimpleNamespace(aws_request_id="req"),
                5,
                RealClock(),
            )
            if with_adapter
            else None,
            distributed_map_skip_backoffs=True,
        )
        self.reinvoked: list[str] = []

        def record(execution_arn: str, *args: Any, **kwargs: Any) -> None:
            self.reinvoked.append(execution_arn)

        self.executor._invoke_execution = record  # type: ignore[method-assign]  # noqa: SLF001
        self._finished: set[str] = set()
        self._finished_cond = threading.Condition()
        finish = self.executor._finish_distributed_map  # noqa: SLF001

        async def record_finish(execution_arn: str, *args: Any) -> None:
            try:
                await finish(execution_arn, *args)
            finally:
                with self._finished_cond:
                    self._finished.add(execution_arn)
                    self._finished_cond.notify_all()

        self.executor._finish_distributed_map = record_finish  # type: ignore[method-assign, assignment]  # noqa: SLF001

    def close(self) -> None:
        self.executor.shutdown()
        self.scheduler.stop()

    def run(self, parent: Execution, options: DistributedMapOptions) -> None:
        """Start the run as on_distributed_map_started does, and wait for its end."""
        start = _scheduled_run(
            self.executor, parent.durable_execution_arn, "dmap-1", options
        )

        async def drive() -> None:
            await start()

        asyncio.run(drive())
        self.wait_until_closed(parent)

    def wait_until_closed(self, parent: Execution, timeout: float = 10) -> None:
        """Wait until the run of ``parent`` is removed and its outcome handled."""
        arn = parent.durable_execution_arn
        with self._finished_cond:
            finished = self._finished_cond.wait_for(
                lambda: arn in self._finished, timeout
            )
        assert finished, "the map run did not close"
        executor = self.executor
        runs = executor._distributed_map_runs  # noqa: SLF001
        deadline = time.monotonic() + timeout
        # The run lane removes the run after it schedules the outcome.
        while True:
            with runs._lock:  # noqa: SLF001
                keys = list(runs._runs)  # noqa: SLF001
            with executor._closing_cond:  # noqa: SLF001
                keys += list(executor._distributed_map_reader_pools)  # noqa: SLF001
            if all(key[0] != arn for key in keys):
                return
            assert time.monotonic() < deadline, "the map run was not removed"
            time.sleep(0.01)


@pytest.fixture
def dmap_runner():
    runners: list[_DmapRunner] = []

    def make(*args: Any, **kwargs: Any) -> _DmapRunner:
        runner = _DmapRunner(*args, **kwargs)
        runners.append(runner)
        return runner

    yield make
    for runner in runners:
        runner.close()


DMAP_CHECKPOINT_TIME = datetime(2024, 1, 1, tzinfo=UTC)
# The parent from _parent_with_dmap in durable execution ARN form, in the executor's default region.
PARENT_DURABLE_EXECUTION_ARN = (
    "arn:aws:lambda:us-west-2:123456789012:function:parent:$LATEST"
    "/durable-execution/parent-exec/parent-inv"
)


def _parent_with_dmap(
    store, options: DistributedMapOptions, invocation_id: str = "parent-inv"
) -> Execution:
    """Persist a running parent with a PENDING map and its START update."""
    parent = Execution.new(
        StartDurableExecutionInput(
            account_id="123456789012",
            function_name="parent",
            function_qualifier="$LATEST",
            execution_name="parent-exec",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
            invocation_id=invocation_id,
        )
    )
    parent.start()
    parent.operations.append(
        Operation(
            operation_id="dmap-1",
            operation_type=OperationType.DISTRIBUTED_MAP,
            status=OperationStatus.PENDING,
            name="map",
            start_timestamp=DMAP_CHECKPOINT_TIME,
        )
    )
    parent.updates.append(
        OperationUpdate(
            operation_id="dmap-1",
            operation_type=OperationType.DISTRIBUTED_MAP,
            action=OperationAction.START,
            name="map",
            distributed_map_options=options,
        )
    )
    parent.update_timestamps.append(DMAP_CHECKPOINT_TIME)
    store.save(parent)
    return parent


def _dmap_operation(store, parent: Execution) -> Operation:
    return store.load(parent.durable_execution_arn).find_operation("dmap-1")[1]


def _dmap_event_types(executor: Executor, parent: Execution) -> list[str]:
    history = executor.get_execution_history(parent.durable_execution_arn)
    return [e.event_type for e in history.events if "DistributedMap" in e.event_type]


def test_on_distributed_map_started_only_schedules(
    executor, mock_scheduler, mock_store
):
    executor.on_distributed_map_started("arn", "dmap-1", _dmap_options())

    mock_scheduler.call_later.assert_called_once_with(ANY, completion_event=None)
    mock_store.load.assert_not_called()


def test_distributed_map_run_arn_parses_as_a_run_arn_of_the_parent(dmap_runner):
    runner = dmap_runner()
    parent = _parent_with_dmap(runner.store, _dmap_options())

    run = runner.executor._create_distributed_map_run(  # noqa: SLF001
        parent.durable_execution_arn, "dmap-1"
    )

    assert run is not None
    assert run.execution_arn == parent.durable_execution_arn
    parsed = DistributedMapRunArn.from_arn(run.run_arn)
    assert parsed is not None
    assert parsed.durable_execution_arn == PARENT_DURABLE_EXECUTION_ARN
    assert parsed.run_id == run.run_arn.rpartition("/")[2]
    assert parsed.to_arn() == run.run_arn


def test_distributed_map_run_arn_keeps_the_execution_qualifier(dmap_runner):
    runner = dmap_runner()
    parent = _parent_with_dmap(runner.store, _dmap_options())
    parent.start_input = replace(parent.start_input, function_qualifier="prod")
    runner.store.save(parent)

    run = runner.executor._create_distributed_map_run(  # noqa: SLF001
        parent.durable_execution_arn, "dmap-1"
    )

    assert run is not None
    parsed = DistributedMapRunArn.from_arn(run.run_arn)
    assert parsed is not None
    assert parsed.durable_execution_arn.startswith(
        f"{parent.function_arn('us-west-2')}/durable-execution/"
    )


def test_distributed_map_run_succeeds_and_reinvokes_the_parent(dmap_runner):
    runner = dmap_runner()
    options = _dmap_options()
    parent = _parent_with_dmap(runner.store, options)
    assert _dmap_event_types(runner.executor, parent) == []

    runner.run(parent, options)

    operation = _dmap_operation(runner.store, parent)
    assert operation.status is OperationStatus.SUCCEEDED
    details = operation.distributed_map_details
    assert details.distributed_map_run_arn.startswith(
        f"{PARENT_DURABLE_EXECUTION_ARN}/distributed-map-run/"
    )
    assert (details.success_count, details.failure_count) == (2, 0)
    assert details.source_exhausted is True
    assert [item.output for item in details.results] == ["1", "4"]
    assert runner.reinvoked == [parent.durable_execution_arn]
    assert _dmap_event_types(runner.executor, parent) == [
        "DistributedMapStarted",
        "DistributedMapSucceeded",
    ]


def test_the_run_closes_before_the_parents_lane_applies_the_completion(dmap_runner):
    in_call = threading.Event()
    release_call = threading.Event()
    release_lane = threading.Event()

    def item(value: int, item_ctx: Any) -> int:
        in_call.set()
        release_call.wait(5)
        return value

    runner = dmap_runner(
        {"square": lambda e, c: process_distributed_map_items(e, item)}
    )
    options = _dmap_options(items=("1",))
    parent = _parent_with_dmap(runner.store, options)
    arn = parent.durable_execution_arn
    try:
        asyncio.run(_scheduled_run(runner.executor, arn, "dmap-1", options)())
        assert in_call.wait(5)
        # Hold the parent's lane, so the completion waits behind this task.
        runner.executor._registry.submit(  # noqa: SLF001
            arn, CallableTask(lambda: release_lane.wait(5))
        )
        release_call.set()

        runs = runner.executor._distributed_map_runs  # noqa: SLF001
        deadline = time.monotonic() + 5
        while runs._runs and time.monotonic() < deadline:  # noqa: SLF001
            time.sleep(0.01)
        # The run closed and removed its lane. The completion is not applied yet.
        assert not runs._runs  # noqa: SLF001
        assert _dmap_operation(runner.store, parent).status is OperationStatus.STARTED
        assert runner.reinvoked == []

        release_lane.set()
        runner.wait_until_closed(parent)
    finally:
        release_call.set()
        release_lane.set()

    assert _dmap_operation(runner.store, parent).status is OperationStatus.SUCCEEDED
    assert runner.reinvoked == [arn]


def _dmap_started_details(executor: Executor, parent: Execution):
    history = executor.get_execution_history(
        parent.durable_execution_arn, include_execution_data=True
    )
    return next(
        e.distributed_map_started_details
        for e in history.events
        if e.event_type == "DistributedMapStarted"
    )


def test_distributed_map_started_reports_requested_values_without_local_runner_caps(
    dmap_runner,
):
    runner = dmap_runner()
    options = _dmap_options(items=("1", "2", "3"), max_concurrency=8)
    parent = _parent_with_dmap(runner.store, options)
    runner.run(parent, options)

    started = _dmap_started_details(runner.executor, parent)

    assert started.max_concurrency == 8
    assert started.source.max_items_to_read is None
    assert "MaxItemsToRead" not in started.to_dict()["Source"]


def test_distributed_map_started_renders_before_the_run_ends(dmap_runner):
    runner = dmap_runner()
    parent = _parent_with_dmap(runner.store, _dmap_options())

    run = runner.executor._create_distributed_map_run(  # noqa: SLF001
        parent.durable_execution_arn, "dmap-1"
    )

    assert run is not None
    operation = _dmap_operation(runner.store, parent)
    assert operation.status is OperationStatus.STARTED
    assert operation.start_timestamp == DMAP_CHECKPOINT_TIME
    assert run.started_at > DMAP_CHECKPOINT_TIME
    history = runner.executor.get_execution_history(parent.durable_execution_arn)
    [started] = [e for e in history.events if e.event_type == "DistributedMapStarted"]
    assert started.event_timestamp == run.started_at


def test_distributed_map_start_error_before_the_run_fails_without_a_run(dmap_runner):
    runner = dmap_runner()
    options = _dmap_options()
    parent = _parent_with_dmap(runner.store, options)

    with patch.object(
        runner.executor,
        "_create_distributed_map_run",
        side_effect=RuntimeError("store defect"),
    ):
        asyncio.run(
            _scheduled_run(
                runner.executor, parent.durable_execution_arn, "dmap-1", options
            )()
        )

    operation = _dmap_operation(runner.store, parent)
    details = operation.distributed_map_details
    assert operation.status is OperationStatus.FAILED
    assert details.distributed_map_run_arn is None
    assert details.source_exhausted is None
    assert details.total_count is None
    assert (details.success_count, details.failure_count) == (0, 0)
    assert details.read_count == 0
    assert details.error.type == "InternalError"
    assert re.fullmatch(
        re.escape(INTERNAL_ERROR_MESSAGE) + r" \(RequestId: [0-9a-f-]{36}\)",
        details.error.message,
    )
    assert runner.reinvoked == [parent.durable_execution_arn]


def test_distributed_map_engine_start_error_fails_as_internal_error(dmap_runner):
    runner = dmap_runner()
    options = _dmap_options()
    parent = _parent_with_dmap(runner.store, options)
    reader_pools: list[Any] = []
    run_arns: list[str] = []

    def failing_engine(*args: Any, **kwargs: Any) -> Any:
        reader_pools.append(kwargs["reader_pool"])
        run_arns.append(args[0].run.run_arn)
        msg = "engine defect"
        raise RuntimeError(msg)

    with patch(
        "aws_durable_execution_sdk_python_testing.executor.DistributedMapEngine",
        side_effect=failing_engine,
    ):
        runner.run(parent, options)

    operation = _dmap_operation(runner.store, parent)
    details = operation.distributed_map_details
    assert operation.status is OperationStatus.FAILED
    assert details.error.type == "InternalError"
    assert re.fullmatch(
        re.escape(INTERNAL_ERROR_MESSAGE) + r" \(RequestId: [0-9a-f-]{36}\)",
        details.error.message,
    )
    (run_arn,) = run_arns
    assert details.distributed_map_run_arn
    assert details.distributed_map_run_arn == run_arn
    assert runner.reinvoked == [parent.durable_execution_arn]
    assert not runner.executor._distributed_map_runs._runs  # noqa: SLF001
    assert not runner.executor._distributed_map_reader_pools  # noqa: SLF001
    (reader_pool,) = reader_pools
    assert _is_shut_down(reader_pool)


def test_distributed_map_completion_error_is_not_retried(dmap_runner):
    runner = dmap_runner()
    options = _dmap_options()
    parent = _parent_with_dmap(runner.store, options)
    calls: list[str] = []

    def fail(*args: Any) -> bool:
        calls.append("apply")
        msg = "store defect"
        raise RuntimeError(msg)

    with patch.object(runner.executor, "_apply_distributed_map_completion", fail):
        runner.run(parent, options)

    assert calls == ["apply"]
    assert _dmap_operation(runner.store, parent).status is OperationStatus.STARTED
    assert runner.reinvoked == []


def test_distributed_map_run_fails_on_failure_tolerance(dmap_runner):
    runner = dmap_runner({"square": _always_fails})
    options = _dmap_options(
        completion=DistributedMapCompletionConfig(tolerated_failure_count=0)
    )
    parent = _parent_with_dmap(runner.store, options)

    runner.run(parent, options)

    operation = _dmap_operation(runner.store, parent)
    assert operation.status is OperationStatus.FAILED
    assert operation.distributed_map_details.error.type == "FailureToleranceExceeded"
    assert operation.distributed_map_details.distributed_map_run_arn is not None
    assert runner.reinvoked == [parent.durable_execution_arn]
    assert _dmap_event_types(runner.executor, parent) == [
        "DistributedMapStarted",
        "DistributedMapFailed",
    ]


@pytest.mark.parametrize("with_adapter", [True, False])
def test_distributed_map_unknown_processor_fails_with_lambdas_not_found_error(
    dmap_runner, with_adapter
):
    runner = dmap_runner(with_adapter=with_adapter)
    options = _dmap_options(processor="missing")
    parent = _parent_with_dmap(runner.store, options)

    runner.run(parent, options)

    operation = _dmap_operation(runner.store, parent)
    assert operation.status is OperationStatus.FAILED
    assert operation.distributed_map_details.error.type == "ProcessorInvocationFailed"
    assert operation.distributed_map_details.error.message == (
        "The distributed map run could not invoke the processor function: "
        "ResourceNotFoundException: Function not found: "
        "arn:aws:lambda:us-west-2:123456789012:function:missing"
    )


def test_distributed_map_unexpected_engine_error_fails_as_internal_error(dmap_runner):
    runner = dmap_runner()
    options = _dmap_options()
    parent = _parent_with_dmap(runner.store, options)

    with patch.object(
        DistributedMapEngine, "_pass_events", side_effect=RuntimeError("engine defect")
    ):
        runner.run(parent, options)

    operation = _dmap_operation(runner.store, parent)
    details = operation.distributed_map_details
    assert operation.status is OperationStatus.FAILED
    assert details.error == ErrorObject(
        message=INTERNAL_ERROR_MESSAGE,
        type="InternalError",
        data=None,
        stack_trace=None,
    )
    assert details.distributed_map_run_arn is not None
    assert details.source_exhausted is False


def test_distributed_map_is_not_started_for_a_completed_parent(dmap_runner):
    calls: list[Any] = []
    runner = dmap_runner({"square": lambda e, c: calls.append(e)})
    options = _dmap_options()
    parent = _parent_with_dmap(runner.store, options)
    parent.complete_success("done")
    runner.store.save(parent)

    asyncio.run(
        _scheduled_run(
            runner.executor, parent.durable_execution_arn, "dmap-1", options
        )()
    )

    assert _dmap_operation(runner.store, parent).status is OperationStatus.PENDING
    assert calls == []
    assert runner.reinvoked == []


_PARENT_ENDS: dict[str, Any] = {
    "succeeds": lambda executor, arn: executor.complete_execution(arn, "done"),
    "fails": lambda executor, arn: executor.fail_execution(
        arn, ErrorObject.from_message("parent failed")
    ),
    "times_out": lambda executor, arn: executor.on_timed_out(
        arn, ErrorObject.from_message("parent timed out")
    ),
    "is_stopped": lambda executor, arn: executor.stop_execution(arn),
}


def _blocking_processor(entered: threading.Event, release: threading.Event):
    processed: list[int] = []

    def block_item(item: int, item_ctx: Any) -> int:
        entered.set()
        assert release.wait(5)
        processed.append(item)
        return item

    def blocking(event: dict, context: Any) -> dict:
        return process_distributed_map_items(event, block_item)

    return blocking, processed


def _record_outcomes(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """Record every outcome a run's Close builds, delivered or dropped."""
    from aws_durable_execution_sdk_python_testing.dmap import engine as engine_module

    built: list[Any] = []
    build = engine_module.DistributedMapRunOutcome

    def record(*args: Any, **kwargs: Any) -> Any:
        outcome = build(*args, **kwargs)
        built.append(outcome)
        return outcome

    monkeypatch.setattr(engine_module, "DistributedMapRunOutcome", record)
    return built


@pytest.mark.parametrize("end_parent", _PARENT_ENDS.values(), ids=_PARENT_ENDS.keys())
@pytest.mark.parametrize(
    ("items", "expected"),
    [(("1", "2"), OperationStatus.STOPPED), (("1",), OperationStatus.SUCCEEDED)],
    ids=["stopped", "nothing-prevented"],
)
def test_parent_end_stops_its_map_run_and_drops_the_outcome(
    dmap_runner, monkeypatch, end_parent, items, expected
):
    built = _record_outcomes(monkeypatch)
    entered, release = threading.Event(), threading.Event()
    blocking, processed = _blocking_processor(entered, release)
    runner = dmap_runner({"square": blocking})
    options = _dmap_options(items=items)
    parent = _parent_with_dmap(runner.store, options)
    try:
        asyncio.run(
            _scheduled_run(
                runner.executor, parent.durable_execution_arn, "dmap-1", options
            )()
        )
        assert entered.wait(5)
        runs = runner.executor._distributed_map_runs  # noqa: SLF001
        (run,) = runs._runs.values()  # noqa: SLF001
        lane, engine = run.lane, run.engine

        end_parent(runner.executor, parent.durable_execution_arn)
        deadline = time.monotonic() + 5
        while not engine.state.parent_ended and time.monotonic() < deadline:
            time.sleep(0.01)
        assert engine.state.parent_ended
        release.set()
        # A run of an ended parent closes without a finish, so the test joins its lane.
        lane._thread.join(5)  # noqa: SLF001 - the lane stops without waiting
    finally:
        release.set()
    assert not lane.is_running()

    # The call in flight finished. The second item never started.
    assert processed == [1]
    assert [o.status for o in built] == [expected]
    error = built[0].details.error
    if expected is OperationStatus.STOPPED:
        assert (error.type, error.message) == (
            "ParentExecutionEnded",
            "The distributed map run stopped because its parent durable execution "
            "ended.",
        )
    else:
        assert error is None
    # The parent is closed, so the outcome was dropped.
    assert _dmap_operation(runner.store, parent).status is OperationStatus.STARTED
    assert _dmap_event_types(runner.executor, parent) == ["DistributedMapStarted"]
    assert runner.reinvoked == []


def test_shutdown_stops_a_map_run_and_applies_nothing(dmap_runner):
    entered = threading.Event()
    release = threading.Event()

    def block_item(item: int, item_ctx: Any) -> int:
        entered.set()
        release.wait(5)
        return item

    def blocking(event: dict, context: Any) -> dict:
        return process_distributed_map_items(event, block_item)

    runner = dmap_runner({"square": blocking})
    options = _dmap_options()
    parent = _parent_with_dmap(runner.store, options)
    asyncio.run(
        _scheduled_run(
            runner.executor, parent.durable_execution_arn, "dmap-1", options
        )()
    )
    assert entered.wait(5)
    runs = runner.executor._distributed_map_runs  # noqa: SLF001
    (run,) = runs._runs.values()  # noqa: SLF001
    engine = run.engine
    posted = threading.Event()
    post = engine._post  # noqa: SLF001

    def record_post(event: Any) -> None:
        post(event)
        posted.set()

    engine._post = record_post  # noqa: SLF001
    try:
        runner.executor.shutdown()
        release.set()
        # The finished call posts its group outcome to the stopped lane.
        assert posted.wait(5)
    finally:
        release.set()

    assert _dmap_operation(runner.store, parent).status is OperationStatus.STARTED
    assert runner.reinvoked == []


def test_map_run_coroutine_after_shutdown_leaves_the_operation_pending(dmap_runner):
    calls: list[Any] = []
    runner = dmap_runner({"square": lambda e, c: calls.append(e)})
    options = _dmap_options()
    parent = _parent_with_dmap(runner.store, options)

    runner.executor.shutdown()
    asyncio.run(
        _scheduled_run(
            runner.executor, parent.durable_execution_arn, "dmap-1", options
        )()
    )

    operation = _dmap_operation(runner.store, parent)
    assert operation.status is OperationStatus.PENDING
    assert operation.distributed_map_details is None
    assert calls == []
    assert not runner.executor._distributed_map_runs._runs  # noqa: SLF001


def test_an_engine_start_after_shutdown_creates_no_lane(dmap_runner):
    runner = dmap_runner()
    options = _dmap_options()
    parent = _parent_with_dmap(runner.store, options)
    run = runner.executor._create_distributed_map_run(  # noqa: SLF001
        parent.durable_execution_arn, "dmap-1"
    )
    assert run is not None
    runner.executor.shutdown()

    runner.executor._start_distributed_map_engine(run, "dmap-1", options)  # noqa: SLF001

    assert not runner.executor._distributed_map_runs._runs  # noqa: SLF001
    assert not runner.executor._distributed_map_reader_pools  # noqa: SLF001


def test_a_shutdown_after_the_reader_pool_is_registered_leaves_no_lane(
    dmap_runner, monkeypatch
):
    runner = dmap_runner()
    executor = runner.executor
    options = _dmap_options()
    parent = _parent_with_dmap(runner.store, options)
    run = executor._create_distributed_map_run(  # noqa: SLF001
        parent.durable_execution_arn, "dmap-1"
    )
    assert run is not None
    runs = executor._distributed_map_runs  # noqa: SLF001
    real_start = runs.start
    paused = threading.Event()
    release = threading.Event()
    captured: list[Any] = []
    started: list[bool] = []

    def paused_start(*args: Any) -> bool:
        captured.extend(executor._distributed_map_reader_pools.values())  # noqa: SLF001
        paused.set()
        assert release.wait(5)
        started.append(real_start(*args))
        return started[-1]

    monkeypatch.setattr(runs, "start", paused_start)
    starter = threading.Thread(
        target=executor._start_distributed_map_engine,  # noqa: SLF001
        args=(run, "dmap-1", options),
    )
    stopper = threading.Thread(target=executor.shutdown)
    starter.start()
    try:
        assert paused.wait(5)
        stopper.start()
        stopper.join(5)
        assert not stopper.is_alive()
    finally:
        # Release the paused start even when an assertion failed.
        release.set()
        starter.join(5)
        if stopper.ident is not None:
            stopper.join(5)
    assert not starter.is_alive()

    assert started == [False]
    assert not runs._runs  # noqa: SLF001
    assert not executor._distributed_map_reader_pools  # noqa: SLF001
    (reader_pool,) = captured
    assert _is_shut_down(reader_pool)


# region Pools


def _run_engines(runner) -> list[Any]:
    runs = runner.executor._distributed_map_runs  # noqa: SLF001
    with runs._lock:  # noqa: SLF001
        return [run.engine for run in runs._runs.values()]  # noqa: SLF001


def _record_engines(runner, seen: list[Any]) -> None:
    for engine in _run_engines(runner):
        if all(engine is not known for known in seen):
            seen.append(engine)


def _uses_target_pool(runner, engine: Any) -> bool:
    """True when processor calls use the target pool and reads use a run's own pool."""
    target_pool = runner.executor._target_pool  # noqa: SLF001
    reader_pool = engine._reader_pool  # noqa: SLF001
    return (
        engine._processor_pool is target_pool  # noqa: SLF001
        and reader_pool is not target_pool
        and reader_pool.max_workers == 1
    )


def _is_shut_down(pool: Any) -> bool:
    try:
        pool.submit(lambda: None)
    except RuntimeError:
        return True
    return False


def _recording_square(runner, seen: list[Any]):
    def processor(event: dict, context: Any) -> dict:
        _record_engines(runner, seen)
        return _square(event, context)

    return processor


def _barrier_processor(runner, barrier: threading.Barrier, seen: list[Any]):
    """A processor whose items wait on ``barrier``. It records the open run engines."""

    def item(value: int, item_ctx: Any) -> int:
        _record_engines(runner, seen)
        barrier.wait()
        return value

    def processor(event: dict, context: Any) -> dict:
        return process_distributed_map_items(event, item)

    return processor


def _start(runner, parent: Execution, options: DistributedMapOptions) -> None:
    asyncio.run(
        _scheduled_run(
            runner.executor, parent.durable_execution_arn, "dmap-1", options
        )()
    )


def test_a_run_uses_max_concurrency_calls_at_once_up_to_the_target_pool_cap(
    dmap_runner,
):
    runner = dmap_runner()
    cap = runner.executor._target_pool.max_workers  # noqa: SLF001
    barrier = threading.Barrier(cap, timeout=4)
    seen: list[Any] = []
    runner.registry.register(
        "square", _barrier_processor(runner, barrier, seen), is_durable=False
    )
    options = _dmap_options(
        items=tuple(str(i) for i in range(cap)), max_concurrency=cap
    )
    parent = _parent_with_dmap(runner.store, options)

    try:
        _start(runner, parent, options)
        runner.wait_until_closed(parent, timeout=20)
        broken = barrier.broken
    finally:
        barrier.abort()

    details = _dmap_operation(runner.store, parent).distributed_map_details
    assert (details.success_count, details.failure_count) == (cap, 0)
    assert not broken
    (engine,) = seen
    assert _uses_target_pool(runner, engine)
    # Close leaves the executor's pool running.
    assert runner.executor._target_pool.submit(lambda: 1).result(timeout=5) == 1  # noqa: SLF001


def test_in_process_batch_calls_run_on_the_handler_thread(dmap_runner):
    threads: list[str] = []

    def record(event: dict, context: Any) -> dict:
        threads.append(threading.current_thread().name)
        return _square(event, context)

    runner = dmap_runner({"square": record})
    options = _dmap_options()
    parent = _parent_with_dmap(runner.store, options)

    runner.run(parent, options)

    # The in-process handler runs on its own thread, started by a pool worker.
    assert all(name == "durable-distributed-map-function" for name in threads)
    assert _dmap_operation(runner.store, parent).status is OperationStatus.SUCCEEDED


def test_two_runs_on_one_executor_share_its_target_pool(dmap_runner):
    # Two runs of 2 pass one barrier of 4, so both ran at once on one pool.
    barrier = threading.Barrier(4, timeout=4)
    seen: list[Any] = []
    runner = dmap_runner()
    runner.registry.register(
        "square", _barrier_processor(runner, barrier, seen), is_durable=False
    )
    options = _dmap_options(items=("1", "2"), max_concurrency=2)
    parents = [
        _parent_with_dmap(runner.store, options, invocation_id=f"inv-{i}")
        for i in range(2)
    ]
    try:
        for parent in parents:
            _start(runner, parent, options)
        for parent in parents:
            runner.wait_until_closed(parent, timeout=30)
        broken = barrier.broken
    finally:
        barrier.abort()

    assert not broken
    assert len(seen) == 2
    assert all(_uses_target_pool(runner, engine) for engine in seen)
    assert seen[0]._reader_pool is not seen[1]._reader_pool  # noqa: SLF001
    for parent in parents:
        operation = _dmap_operation(runner.store, parent)
        assert operation.status is OperationStatus.SUCCEEDED
        details = operation.distributed_map_details
        assert (details.success_count, details.failure_count) == (2, 0)


def test_a_runs_reader_pool_is_shut_down_when_the_run_closes(dmap_runner):
    seen: list[Any] = []
    runner = dmap_runner()
    runner.registry.register(
        "square", _recording_square(runner, seen), is_durable=False
    )
    options = _dmap_options()
    parent = _parent_with_dmap(runner.store, options)

    runner.run(parent, options)

    assert _dmap_operation(runner.store, parent).status is OperationStatus.SUCCEEDED
    (engine,) = seen
    assert _is_shut_down(engine._reader_pool)  # noqa: SLF001
    assert not runner.executor._distributed_map_reader_pools  # noqa: SLF001
    assert not _is_shut_down(runner.executor._target_pool)  # noqa: SLF001


def test_shutdown_shuts_down_the_reader_pool_of_an_open_run(dmap_runner):
    entered = threading.Event()
    release = threading.Event()
    seen: list[Any] = []
    runner = dmap_runner()

    def block_item(item: int, item_ctx: Any) -> int:
        _record_engines(runner, seen)
        entered.set()
        release.wait(5)
        return item

    runner.registry.register(
        "square",
        lambda event, context: process_distributed_map_items(event, block_item),
        is_durable=False,
    )
    options = _dmap_options()
    parent = _parent_with_dmap(runner.store, options)
    try:
        _start(runner, parent, options)
        assert entered.wait(5)
        (engine,) = seen
        assert not _is_shut_down(engine._reader_pool)  # noqa: SLF001

        runner.executor.shutdown()
        release.set()
    finally:
        release.set()

    assert _is_shut_down(engine._reader_pool)  # noqa: SLF001
    assert not runner.executor._distributed_map_reader_pools  # noqa: SLF001


def test_preflight_runs_while_every_target_pool_worker_is_busy(dmap_runner):
    runner = dmap_runner()
    target_pool = runner.executor._target_pool  # noqa: SLF001
    started = threading.Semaphore(0)
    release = threading.Event()

    def hold_worker() -> None:
        started.release()
        release.wait(10)

    preflight_threads: list[str] = []
    preflight_ran = threading.Event()
    real_preflight = engine_module.run_preflight

    def recording_preflight(*args: Any) -> Any:
        preflight_threads.append(threading.current_thread().name)
        preflight_ran.set()
        return real_preflight(*args)

    options = _dmap_options()
    parent = _parent_with_dmap(runner.store, options)
    try:
        for _ in range(target_pool.max_workers):
            target_pool.submit(hold_worker)
        for _ in range(target_pool.max_workers):
            assert started.acquire(timeout=5)
        with patch.object(engine_module, "run_preflight", recording_preflight):
            _start(runner, parent, options)
            assert preflight_ran.wait(5)
    finally:
        release.set()
    runner.wait_until_closed(parent)

    assert preflight_threads == ["durable-distributed-map-reader_0"]
    assert _dmap_operation(runner.store, parent).status is OperationStatus.SUCCEEDED


# endregion

# endregion


# region Distributed map reader executions and child name holders


def _dmap_executor() -> Executor:
    return Executor(InMemoryExecutionStore(), Mock(), Mock(), Mock())


def _reader_start() -> Any:
    from aws_durable_execution_sdk_python_testing.dmap.activities import ReaderStart
    from aws_durable_execution_sdk_python_testing.function_targets import (
        FunctionConfig,
        parse_function_target,
    )

    return ReaderStart(
        target=parse_function_target("reader:1"),
        config=FunctionConfig(is_durable=True, execution_timeout_seconds=900),
        payload='{"maxItemsPerPage":1}',
        account_id="123456789012",
    )


class _SetEvent:
    def __init__(self) -> None:
        self.removed = False

    def wait(self, timeout: float | None = None, *, clear_on_set: bool = True) -> bool:
        assert clear_on_set is False
        return True

    def remove(self) -> None:
        self.removed = True


def test_a_reader_execution_after_shutdown_creates_nothing() -> None:
    executor = _dmap_executor()
    executor.shutdown()

    end = executor._run_distributed_map_reader(  # noqa: SLF001
        "parent", _reader_start(), threading.Event()
    )
    assert end is None
    assert executor._store.list_all() == []  # noqa: SLF001


def test_a_reader_execution_is_pinned_to_the_parent_endpoint_and_launched(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    invoker = Mock()
    executor = Executor(InMemoryExecutionStore(), Mock(), invoker, Mock())
    launched: list[tuple[str, int]] = []
    events: dict[str, Any] = executor._completion_events  # noqa: SLF001
    event = _SetEvent()

    def launch(execution: Execution, timeout: int) -> None:
        launched.append((execution.durable_execution_arn, timeout))
        events[execution.durable_execution_arn] = event

    monkeypatch.setattr(executor, "_launch_execution", launch)
    end = executor._run_distributed_map_reader(  # noqa: SLF001
        "parent", _reader_start(), threading.Event()
    )

    (reader,) = executor._store.list_all()  # noqa: SLF001
    arn = reader.durable_execution_arn
    assert launched == [(arn, 900)]
    invoker.inherit_endpoint.assert_called_once_with(arn, "parent")
    assert reader.start_input.function_qualifier == "1"
    assert reader.parent_execution_arn is None
    assert end is not None
    assert end.status == "RUNNING"
    # The ended reader's event leaves the scheduler.
    assert event.removed


def test_a_reader_execution_wait_returns_none_once_the_stop_flag_is_set(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    executor = _dmap_executor()
    stop_flag = threading.Event()
    events: dict[str, Any] = executor._completion_events  # noqa: SLF001

    class _NeverSet:
        def wait(
            self, timeout: float | None = None, *, clear_on_set: bool = True
        ) -> bool:
            stop_flag.set()
            return False

    def launch(execution: Execution, timeout: int) -> None:
        events[execution.durable_execution_arn] = _NeverSet()

    monkeypatch.setattr(executor, "_launch_execution", launch)

    end = executor._run_distributed_map_reader(  # noqa: SLF001
        "parent", _reader_start(), stop_flag
    )
    assert end is None


def test_a_reader_execution_wait_returns_none_once_the_runner_is_closing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    executor = _dmap_executor()
    events: dict[str, Any] = executor._completion_events  # noqa: SLF001

    waits: list[float | None] = []

    class _NeverSet:
        def wait(
            self, timeout: float | None = None, *, clear_on_set: bool = True
        ) -> bool:
            # The runner starts closing while the reader execution runs.
            waits.append(timeout)
            assert len(waits) == 1, "the wait did not end once the runner was closing"
            executor._closing = True  # noqa: SLF001
            return False

    def launch(execution: Execution, timeout: int) -> None:
        events[execution.durable_execution_arn] = _NeverSet()

    monkeypatch.setattr(executor, "_launch_execution", launch)

    end = executor._run_distributed_map_reader(  # noqa: SLF001
        "parent", _reader_start(), threading.Event()
    )
    assert end is None


def _child_start(name: str = "child-name") -> Any:
    from aws_durable_execution_sdk_python_testing.dmap.activities import ChildStart
    from aws_durable_execution_sdk_python_testing.function_targets import (
        FunctionConfig,
        parse_function_target,
    )

    return ChildStart(
        target=parse_function_target("processor"),
        config=FunctionConfig(is_durable=True),
        execution_name=name,
        payload="{}",
        account_id="123456789012",
        batch=0,
        attempt=1,
    )


def _holder(executor: Executor, function_name: str, name: str) -> str:
    return executor._create_execution(  # noqa: SLF001
        StartDurableExecutionInput(
            account_id="123456789012",
            function_name=function_name,
            function_qualifier="$LATEST",
            execution_name=name,
            execution_timeout_seconds=60,
            execution_retention_period_days=1,
        )
    ).durable_execution_arn


def test_a_child_name_held_by_another_execution_is_reported_and_nothing_created() -> (
    None
):
    from aws_durable_execution_sdk_python_testing.dmap.activities import ChildNameHeld

    executor = _dmap_executor()
    holder = _holder(executor, "processor", "child-name")

    result = executor._start_distributed_map_child("parent", "run", _child_start())  # noqa: SLF001

    assert result == ChildNameHeld(holder)
    assert len(executor._store.list_all()) == 1  # noqa: SLF001


def test_a_child_name_held_by_this_attempts_own_child_counts_as_started() -> None:
    from aws_durable_execution_sdk_python_testing.dmap.activities import ChildStarted

    executor = _dmap_executor()
    holder = _holder(executor, "processor", "child-name")
    executor._distributed_map_runs._runs[("parent", "run")] = Mock()  # noqa: SLF001
    assert executor._distributed_map_runs.register_child(holder, "parent", "run", 0, 1)  # noqa: SLF001

    result = executor._start_distributed_map_child("parent", "run", _child_start())  # noqa: SLF001

    assert result == ChildStarted()
    assert len(executor._store.list_all()) == 1  # noqa: SLF001


def test_a_child_name_of_another_function_does_not_hold_the_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from aws_durable_execution_sdk_python_testing.dmap.activities import ChildStarted

    executor = _dmap_executor()
    _holder(executor, "other-function", "child-name")
    executor._distributed_map_runs._runs[("parent", "run")] = Mock()  # noqa: SLF001
    monkeypatch.setattr(executor, "_launch_execution", Mock())

    result = executor._start_distributed_map_child("parent", "run", _child_start())  # noqa: SLF001

    assert isinstance(result, ChildStarted)
    assert len(executor._store.list_all()) == 2  # noqa: SLF001


# endregion
