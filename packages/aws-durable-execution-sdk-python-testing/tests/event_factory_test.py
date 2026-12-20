"""Tests for Event factory methods.

This module tests all the event creation factory methods in the Event class.
"""

from dataclasses import replace
from datetime import UTC, datetime
from unittest.mock import Mock

import pytest
from aws_durable_execution_sdk_python.config import DistributedMapItemStatus
from aws_durable_execution_sdk_python.lambda_service import (
    ChainedInvokeOptions,
    DistributedMapCompletionConfig,
    DistributedMapDetails,
    DistributedMapOptions,
    DistributedMapProcessorConfig,
    DistributedMapReaderFunctionSourceConfig,
    DistributedMapResultCollectionConfig,
    DistributedMapResultCollectionMode,
    DistributedMapResultItem,
    DistributedMapSourceConfig,
    DistributedMapSourceType,
    ErrorObject,
    Operation,
    OperationStatus,
    OperationType,
    StepDetails,
    OperationUpdate,
    OperationSubType,
    OperationAction,
    StepOptions,
)

from aws_durable_execution_sdk_python_testing.exceptions import (
    IllegalStateException,
    InvalidParameterValueException,
)
from aws_durable_execution_sdk_python_testing.model import (
    CheckpointDurableExecutionRequest,
    ErrorResponse,
    Event,
    EventCreationContext,
    EventError,
    EventInput,
    EventResult,
    Execution,
    ExecutionStartedDetails,
    LambdaContext,
    StartDurableExecutionInput,
)


# Helper function to create mock operations
def create_mock_operation(
    operation_id: str = "op-1",
    name: str = "test_op",
    parent_id=None,
    status: OperationStatus = OperationStatus.STARTED,
):
    from unittest.mock import Mock

    op = Mock()
    op.operation_id = operation_id
    op.name = name
    op.parent_id = parent_id
    op.status = status
    return op


# region execution-tests
def test_create_execution_started():
    from unittest.mock import Mock
    from aws_durable_execution_sdk_python.lambda_service import ExecutionDetails

    operation = Mock()
    operation.operation_id = "op-1"
    operation.name = "test_execution"
    operation.parent_id = None
    operation.status = OperationStatus.STARTED
    operation.start_timestamp = datetime.now(UTC)
    operation.operation_type = OperationType.EXECUTION
    operation.sub_type = None
    operation.execution_details = ExecutionDetails(input_payload='{"test": "data"}')

    context = EventCreationContext.create(
        operation=operation,
        event_id=1,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        include_execution_data=True,
    )
    event = Event.create_execution_event(context)

    assert event.event_type == "ExecutionStarted"
    assert event.operation_id == "op-1"
    assert event.name == "test_execution"
    assert event.execution_started_details.input.payload == '{"test": "data"}'
    assert event.execution_started_details.execution_timeout == 300


def test_create_execution_succeeded():
    from aws_durable_execution_sdk_python.execution import (
        DurableExecutionInvocationOutput,
        InvocationStatus,
    )

    operation = create_mock_operation("op-1", status=OperationStatus.SUCCEEDED)
    operation.end_timestamp = datetime.now(UTC)

    result = DurableExecutionInvocationOutput(
        status=InvocationStatus.SUCCEEDED, result='{"result": "success"}'
    )
    context = EventCreationContext.create(
        operation=operation,
        event_id=2,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        result=result,
        include_execution_data=True,
    )
    event = Event.create_execution_event(context)

    assert event.event_type == "ExecutionSucceeded"
    assert event.execution_succeeded_details.result.payload == '{"result": "success"}'


def test_create_execution_failed():
    from aws_durable_execution_sdk_python.execution import (
        DurableExecutionInvocationOutput,
        InvocationStatus,
    )

    operation = create_mock_operation("op-1", status=OperationStatus.FAILED)
    operation.end_timestamp = datetime.now(UTC)

    error_result = DurableExecutionInvocationOutput(
        status=InvocationStatus.FAILED,
        error=ErrorObject.from_message("Execution failed"),
    )
    context = EventCreationContext.create(
        operation=operation,
        event_id=3,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        result=error_result,
        include_execution_data=True,
    )
    event = Event.create_execution_event(context)

    assert event.event_type == "ExecutionFailed"
    assert event.execution_failed_details.error.payload.message == "Execution failed"


def test_create_execution_failed_without_error_payload():
    from aws_durable_execution_sdk_python.execution import (
        DurableExecutionInvocationOutput,
        InvocationStatus,
    )

    operation = create_mock_operation("op-1", status=OperationStatus.FAILED)
    operation.end_timestamp = datetime.now(UTC)

    error_result = DurableExecutionInvocationOutput(
        status=InvocationStatus.FAILED,
        error=None,
    )
    context = EventCreationContext.create(
        operation=operation,
        event_id=3,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        result=error_result,
        include_execution_data=True,
    )
    event = Event.create_execution_event(context)

    assert event.event_type == "ExecutionFailed"
    assert event.execution_failed_details.error is not None
    assert event.execution_failed_details.error.payload is None


def test_create_execution_timed_out():
    from aws_durable_execution_sdk_python.execution import (
        DurableExecutionInvocationOutput,
        InvocationStatus,
    )

    operation = create_mock_operation("op-1", status=OperationStatus.TIMED_OUT)
    operation.end_timestamp = datetime.now(UTC)

    error_result = DurableExecutionInvocationOutput(
        status=InvocationStatus.FAILED,
        error=ErrorObject.from_message("Execution timed out"),
    )
    context = EventCreationContext.create(
        operation=operation,
        event_id=4,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        result=error_result,
        include_execution_data=True,
    )
    event = Event.create_execution_event(context)

    assert event.event_type == "ExecutionTimedOut"
    assert (
        event.execution_timed_out_details.error.payload.message == "Execution timed out"
    )


def test_create_execution_stopped():
    from aws_durable_execution_sdk_python.execution import (
        DurableExecutionInvocationOutput,
        InvocationStatus,
    )

    operation = create_mock_operation("op-1", status=OperationStatus.STOPPED)
    operation.end_timestamp = datetime.now(UTC)

    error_result = DurableExecutionInvocationOutput(
        status=InvocationStatus.FAILED,
        error=ErrorObject.from_message("Execution stopped"),
    )
    context = EventCreationContext.create(
        operation=operation,
        event_id=5,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        result=error_result,
        include_execution_data=True,
    )
    event = Event.create_execution_event(context)

    assert event.event_type == "ExecutionStopped"
    assert event.execution_stopped_details.error.payload.message == "Execution stopped"


def test_create_execution_invalid_status():
    operation = create_mock_operation("op-1", status=OperationStatus.CANCELLED)
    context = EventCreationContext.create(
        operation=operation,
        event_id=1,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
    )
    with pytest.raises(
        InvalidParameterValueException,
        match="Operation status .* is not valid for execution operations",
    ):
        Event.create_execution_event(context)


# endregion execution-tests


# region context-tests
def test_create_context_started():
    operation = create_mock_operation(
        "ctx-1", "test_context", status=OperationStatus.STARTED
    )
    context = EventCreationContext.create(
        operation=operation,
        event_id=1,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
    )
    event = Event.create_context_event(context)

    assert event.event_type == "ContextStarted"
    assert event.operation_id == "ctx-1"
    assert event.name == "test_context"
    assert event.context_started_details is not None


def test_create_context_succeeded():
    operation = create_mock_operation("ctx-1", status=OperationStatus.SUCCEEDED)
    operation.context_details = type(
        "MockDetails", (), {"result": '{"context": "result"}', "error": None}
    )()
    context = EventCreationContext.create(
        operation=operation,
        event_id=2,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        include_execution_data=True,
    )
    event = Event.create_context_event(context)

    assert event.event_type == "ContextSucceeded"
    assert event.context_succeeded_details.result.payload == '{"context": "result"}'


def test_create_context_failed():
    operation = create_mock_operation("ctx-1", status=OperationStatus.FAILED)
    error_obj = ErrorObject.from_message("Context failed")
    operation.context_details = type(
        "MockDetails", (), {"result": None, "error": error_obj}
    )()
    context = EventCreationContext.create(
        operation=operation,
        event_id=3,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        include_execution_data=True,
    )
    event = Event.create_context_event(context)

    assert event.event_type == "ContextFailed"
    assert event.context_failed_details.error.payload.message == "Context failed"


def test_create_context_invalid_status():
    operation = create_mock_operation("ctx-1", status=OperationStatus.TIMED_OUT)
    context = EventCreationContext.create(
        operation=operation,
        event_id=1,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
    )
    with pytest.raises(
        InvalidParameterValueException,
        match="Operation status .* is not valid for context operations",
    ):
        Event.create_context_event(context)


# endregion context-tests


# region wait-tests
def test_create_wait_started():
    operation = create_mock_operation("wait-1", status=OperationStatus.STARTED)
    operation.start_timestamp = datetime.fromisoformat("2024-01-01T12:00:00Z")
    operation.wait_details = type(
        "MockDetails",
        (),
        {"scheduled_end_timestamp": datetime.fromisoformat("2024-01-01T12:05:00Z")},
    )()
    context = EventCreationContext.create(
        operation=operation,
        event_id=1,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
    )
    event = Event.create_wait_event(context)

    assert event.event_type == "WaitStarted"
    assert event.wait_started_details.duration == 300
    assert event.wait_started_details.scheduled_end_timestamp == datetime.fromisoformat(
        "2024-01-01T12:05:00Z"
    )


def test_create_wait_succeeded():
    operation = create_mock_operation("wait-1", status=OperationStatus.SUCCEEDED)
    operation.start_timestamp = datetime.fromisoformat("2024-01-01T12:00:00Z")
    operation.wait_details = type(
        "MockDetails",
        (),
        {"scheduled_end_timestamp": datetime.fromisoformat("2024-01-01T12:05:00Z")},
    )()
    context = EventCreationContext.create(
        operation=operation,
        event_id=2,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
    )
    event = Event.create_wait_event(context)

    assert event.event_type == "WaitSucceeded"
    assert event.wait_succeeded_details.duration == 300


def test_create_wait_cancelled():
    operation = create_mock_operation("wait-1", status=OperationStatus.CANCELLED)
    operation.wait_details = None
    mock_operation_update = Mock()
    mock_operation_update.operation_type = OperationType.WAIT
    mock_operation_update.operation_update.action = OperationAction.CANCEL
    context = EventCreationContext.create(
        operation=operation,
        event_id=3,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        operation_update=mock_operation_update,
    )
    event = Event.create_wait_event(context)

    assert event.event_type == "WaitCancelled"
    assert event.wait_cancelled_details is not None


def test_create_wait_invalid_status():
    operation = create_mock_operation("wait-1", status=OperationStatus.FAILED)
    operation.wait_details.scheduled_end_timestamp = operation.start_timestamp = (
        datetime.fromisoformat("2024-01-01T12:00:00Z")
    )
    context = EventCreationContext.create(
        operation=operation,
        event_id=1,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
    )
    with pytest.raises(
        InvalidParameterValueException,
        match="Operation status .* is not valid for wait operations",
    ):
        Event.create_wait_event(context)


# endregion wait-tests


# region step-tests
def test_create_step_started():
    operation = create_mock_operation(
        "step-1", "test_step", status=OperationStatus.STARTED
    )
    context = EventCreationContext.create(
        operation=operation,
        event_id=1,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
    )
    event = Event.create_step_event(context)

    assert event.event_type == "StepStarted"
    assert event.operation_id == "step-1"
    assert event.name == "test_step"
    assert event.step_started_details is not None


def test_create_step_succeeded():
    operation = create_mock_operation("step-1", status=OperationStatus.SUCCEEDED)
    operation.step_details = type(
        "MockDetails", (), {"result": '{"step": "result"}', "error": None}
    )()
    context = EventCreationContext.create(
        operation=operation,
        event_id=2,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        include_execution_data=True,
    )
    event = Event.create_step_event(context)

    assert event.event_type == "StepSucceeded"
    assert event.step_succeeded_details.result.payload == '{"step": "result"}'


def test_create_step_failed():
    operation = create_mock_operation("step-1", status=OperationStatus.FAILED)
    error_obj = ErrorObject.from_message("Step failed")
    operation.step_details = type(
        "MockDetails", (), {"result": None, "error": error_obj}
    )()
    context = EventCreationContext.create(
        operation=operation,
        event_id=3,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        include_execution_data=True,
    )
    event = Event.create_step_event(context)

    assert event.event_type == "StepFailed"
    assert event.step_failed_details.error.payload.message == "Step failed"


def test_create_step_invalid_status():
    operation = create_mock_operation("step-1", status=OperationStatus.TIMED_OUT)
    context = EventCreationContext.create(
        operation=operation,
        event_id=1,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
    )
    with pytest.raises(
        InvalidParameterValueException,
        match="Operation status .* is not valid for step operations",
    ):
        Event.create_step_event(context)


# endregion step-tests


# region chained_invoke
def test_create_chained_invoke_started():
    operation = create_mock_operation(
        "invoke-1", "test_invoke", status=OperationStatus.STARTED
    )
    context = EventCreationContext.create(
        operation=operation,
        event_id=1,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
    )
    event = Event.create_chained_invoke_event(context)

    assert event.event_type == "ChainedInvokeStarted"
    assert event.operation_id == "invoke-1"
    assert event.name == "test_invoke"
    assert event.chained_invoke_started_details is not None


# endregion callback


# endregion helpers-test


def test_create_chained_invoke_succeeded():
    operation = create_mock_operation("invoke-1", status=OperationStatus.SUCCEEDED)
    operation.chained_invoke_details = type(
        "MockDetails", (), {"result": '{"invoke": "result"}', "error": None}
    )()
    context = EventCreationContext.create(
        operation=operation,
        event_id=2,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        include_execution_data=True,
    )
    event = Event.create_chained_invoke_event(context)

    assert event.event_type == "ChainedInvokeSucceeded"
    assert (
        event.chained_invoke_succeeded_details.result.payload == '{"invoke": "result"}'
    )


def test_create_chained_invoke_failed():
    operation = create_mock_operation("invoke-1", status=OperationStatus.FAILED)
    error_obj = ErrorObject.from_message("Invoke failed")
    operation.chained_invoke_details = type(
        "MockDetails", (), {"result": None, "error": error_obj}
    )()
    context = EventCreationContext.create(
        operation=operation,
        event_id=3,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        include_execution_data=True,
    )
    event = Event.create_chained_invoke_event(context)

    assert event.event_type == "ChainedInvokeFailed"
    assert event.chained_invoke_failed_details.error.payload.message == "Invoke failed"


def test_create_chained_invoke_timed_out():
    operation = create_mock_operation("invoke-1", status=OperationStatus.TIMED_OUT)
    error_obj = ErrorObject.from_message("Invoke timed out")
    operation.chained_invoke_details = type(
        "MockDetails", (), {"result": None, "error": error_obj}
    )()
    context = EventCreationContext.create(
        operation=operation,
        event_id=4,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        include_execution_data=True,
    )
    event = Event.create_chained_invoke_event(context)

    assert event.event_type == "ChainedInvokeTimedOut"
    assert (
        event.chained_invoke_timed_out_details.error.payload.message
        == "Invoke timed out"
    )


def test_create_chained_invoke_stopped():
    operation = create_mock_operation("invoke-1", status=OperationStatus.STOPPED)
    error_obj = ErrorObject.from_message("Invoke stopped")
    operation.chained_invoke_details = type(
        "MockDetails", (), {"result": None, "error": error_obj}
    )()
    context = EventCreationContext.create(
        operation=operation,
        event_id=5,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        include_execution_data=True,
    )
    event = Event.create_chained_invoke_event(context)

    assert event.event_type == "ChainedInvokeStopped"
    assert (
        event.chained_invoke_stopped_details.error.payload.message == "Invoke stopped"
    )


def test_create_chained_invoke_invalid_status():
    operation = create_mock_operation("invoke-1", status=OperationStatus.CANCELLED)
    context = EventCreationContext.create(
        operation=operation,
        event_id=1,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
    )
    with pytest.raises(
        InvalidParameterValueException,
        match="Operation status .* is not valid for chained invoke operations",
    ):
        Event.create_chained_invoke_event(context)


# endregion chained_invoke


# region callback-tests
def test_create_callback_started():
    operation = create_mock_operation(
        "callback-1", "test_callback", status=OperationStatus.STARTED
    )
    operation.callback_details = type(
        "MockDetails", (), {"callback_id": "cb-123", "result": None, "error": None}
    )()
    context = EventCreationContext.create(
        operation=operation,
        event_id=1,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
    )
    event = Event.create_callback_event(context)

    assert event.event_type == "CallbackStarted"
    assert event.operation_id == "callback-1"
    assert event.name == "test_callback"
    assert event.callback_started_details.callback_id == "cb-123"


def test_create_callback_succeeded():
    operation = create_mock_operation("callback-1", status=OperationStatus.SUCCEEDED)
    operation.callback_details = type(
        "MockDetails",
        (),
        {"callback_id": None, "result": '{"callback": "result"}', "error": None},
    )()
    context = EventCreationContext.create(
        operation=operation,
        event_id=2,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        include_execution_data=True,
    )
    event = Event.create_callback_event(context)

    assert event.event_type == "CallbackSucceeded"
    assert event.callback_succeeded_details.result.payload == '{"callback": "result"}'


def test_create_callback_failed():
    operation = create_mock_operation("callback-1", status=OperationStatus.FAILED)
    error_obj = ErrorObject.from_message("Callback failed")
    operation.callback_details = type(
        "MockDetails", (), {"callback_id": None, "result": None, "error": error_obj}
    )()
    context = EventCreationContext.create(
        operation=operation,
        event_id=3,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        include_execution_data=True,
    )
    event = Event.create_callback_event(context)

    assert event.event_type == "CallbackFailed"
    assert event.callback_failed_details.error.payload.message == "Callback failed"


def test_create_callback_timed_out():
    operation = create_mock_operation("callback-1", status=OperationStatus.TIMED_OUT)
    error_obj = ErrorObject.from_message("Callback timed out")
    operation.callback_details = type(
        "MockDetails", (), {"callback_id": None, "result": None, "error": error_obj}
    )()
    context = EventCreationContext.create(
        operation=operation,
        event_id=4,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        include_execution_data=True,
    )
    event = Event.create_callback_event(context)

    assert event.event_type == "CallbackTimedOut"
    assert (
        event.callback_timed_out_details.error.payload.message == "Callback timed out"
    )


def test_create_callback_invalid_status():
    operation = create_mock_operation("callback-1", status=OperationStatus.STOPPED)
    context = EventCreationContext.create(
        operation=operation,
        event_id=1,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
    )
    with pytest.raises(
        InvalidParameterValueException,
        match="Operation status .* is not valid for callback operations",
    ):
        Event.create_callback_event(context)


# endregion callback-tests


# region model-tests
def test_lambda_context():
    context = LambdaContext(aws_request_id="test-123")
    assert context.aws_request_id == "test-123"
    assert context.get_remaining_time_in_millis() == 900000
    context.log("test message")  # Should not raise


def test_start_durable_execution_input_missing_field():
    with pytest.raises(
        InvalidParameterValueException, match="Missing required field: AccountId"
    ):
        StartDurableExecutionInput.from_dict({})


def test_start_durable_execution_input_to_dict_with_optionals():
    input_obj = StartDurableExecutionInput(
        account_id="123456789",
        function_name="test-func",
        function_qualifier="$LATEST",
        execution_name="test-exec",
        execution_timeout_seconds=300,
        execution_retention_period_days=7,
        invocation_id="inv-123",
        trace_fields={"key": "value"},
        tenant_id="tenant-123",
        input='{"test": "data"}',
    )
    result = input_obj.to_dict()
    assert result["InvocationId"] == "inv-123"
    assert result["TraceFields"] == {"key": "value"}
    assert result["TenantId"] == "tenant-123"
    assert result["Input"] == '{"test": "data"}'


def test_execution_from_dict_empty_function_arn():
    data = {
        "DurableExecutionArn": "arn:aws:lambda:us-east-1:123456789:function:test",
        "DurableExecutionName": "test-exec",
        "Status": "SUCCEEDED",
        "StartTimestamp": 1640995200.0,
    }
    execution = Execution.from_dict(data)
    assert execution.function_arn == ""


def test_execution_to_dict_with_function_arn():
    execution = Execution(
        durable_execution_arn="arn:aws:lambda:us-east-1:123456789:function:test",
        durable_execution_name="test-exec",
        function_arn="arn:aws:lambda:us-east-1:123456789:function:test",
        status="SUCCEEDED",
        start_timestamp=1640995200.0,
    )
    result = execution.to_dict()
    assert "FunctionArn" in result


def test_event_input_from_details():
    from aws_durable_execution_sdk_python.lambda_service import ExecutionDetails

    details = ExecutionDetails(input_payload='{"test": "data"}')
    event_input = EventInput.from_details(details, include=True)
    assert event_input.payload == '{"test": "data"}'
    assert not event_input.truncated

    event_input_truncated = EventInput.from_details(details, include=False)
    assert event_input_truncated.payload is None
    assert event_input_truncated.truncated


def test_event_result_from_details():
    from aws_durable_execution_sdk_python.lambda_service import StepDetails

    details = StepDetails(result='{"result": "success"}')
    event_result = EventResult.from_details(details, include=True)
    assert event_result.payload == '{"result": "success"}'
    assert not event_result.truncated


def test_event_error_from_details():
    from aws_durable_execution_sdk_python.lambda_service import StepDetails

    error_obj = ErrorObject.from_message("Test error")
    details = StepDetails(error=error_obj)
    event_error = EventError.from_details(details, include=True)
    assert event_error.payload.message == "Test error"


def test_event_from_dict_with_all_details():
    data = {
        "EventType": "ExecutionStarted",
        "EventTimestamp": datetime.fromisoformat("2024-01-01T12:00:00Z"),
        "EventId": 1,
        "Id": "op-1",
        "Name": "test",
        "ParentId": "parent-1",
        "SubType": "test-subtype",
        "ExecutionStartedDetails": {
            "Input": {"Payload": '{"test": "data"}', "Truncated": False},
            "ExecutionTimeout": 300,
        },
    }
    event = Event.from_dict(data)
    assert event.sub_type == "test-subtype"
    assert event.parent_id == "parent-1"


def test_event_to_dict_with_all_details():
    event = Event(
        event_type="ExecutionStarted",
        event_timestamp=datetime.fromisoformat("2024-01-01T12:00:00Z"),
        event_id=1,
        operation_id="op-1",
        name="test",
        parent_id="parent-1",
        sub_type="test-subtype",
        execution_started_details=ExecutionStartedDetails(
            input=EventInput(payload='{"test": "data"}', truncated=False),
            execution_timeout=300,
        ),
    )
    result = event.to_dict()
    assert result["SubType"] == "test-subtype"
    assert result["ParentId"] == "parent-1"
    assert result["ExecutionStartedDetails"]["ExecutionTimeout"] == 300


def test_error_response_from_dict_nested():
    data = {
        "error": {
            "type": "ValidationError",
            "message": "Invalid input",
            "code": "400",
            "requestId": "req-123",
        }
    }
    error_response = ErrorResponse.from_dict(data)
    assert error_response.error_type == "ValidationError"
    assert error_response.error_message == "Invalid input"
    assert error_response.error_code == "400"
    assert error_response.request_id == "req-123"


def test_error_response_from_dict_flat():
    data = {"type": "ValidationError", "message": "Invalid input"}
    error_response = ErrorResponse.from_dict(data)
    assert error_response.error_type == "ValidationError"
    assert error_response.error_message == "Invalid input"


def test_checkpoint_durable_execution_request_from_dict():
    token: str = "token-123"
    data = {
        "CheckpointToken": token,
        "Updates": [
            {"Id": "op-1", "Type": "STEP", "Action": "START", "SubType": "Step"}
        ],
    }
    request = CheckpointDurableExecutionRequest.from_dict(data, "arn:test")
    assert request.checkpoint_token == token
    assert len(request.updates) == 1
    assert request.updates[0].operation_id == "op-1"


# endregion model-tests


# region from_operation_started_tests
class TestFromOperationStarted:
    """Tests for Event.from_operation_started method."""

    def test_from_operation_started_execution(self):
        """Test converting execution operation to started event."""
        operation = Mock()
        operation.operation_id = "exec-123"
        operation.name = "test_execution"
        operation.parent_id = "parent-123"
        operation.operation_type = OperationType.EXECUTION
        operation.start_timestamp = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)

        execution_details = Mock()
        execution_details.input_payload = '{"test": "data"}'
        operation.execution_details = execution_details

        context = EventCreationContext.create(
            operation=operation,
            event_id=1,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
            include_execution_data=True,
        )
        event = Event.create_event_started(context)

        assert event.event_type == "ExecutionStarted"
        assert event.operation_id == "exec-123"
        assert event.name == "test_execution"
        assert event.parent_id == "parent-123"
        assert event.execution_started_details.input.payload == '{"test": "data"}'
        assert not event.execution_started_details.input.truncated

    def test_from_operation_started_execution_no_data(self):
        """Test execution operation with include_execution_data=False."""
        operation = Mock()
        operation.operation_id = "exec-123"
        operation.name = "test_execution"
        operation.parent_id = "parent-123"
        operation.operation_type = OperationType.EXECUTION
        operation.start_timestamp = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)

        execution_details = Mock()
        execution_details.input_payload = '{"test": "data"}'
        operation.execution_details = execution_details

        context = EventCreationContext.create(
            operation=operation,
            event_id=1,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
            include_execution_data=False,
        )
        event = Event.create_event_started(context)

        assert event.event_type == "ExecutionStarted"
        assert event.execution_started_details.input.payload is None
        assert event.execution_started_details.input.truncated

    def test_from_operation_started_step(self):
        """Test converting step operation to started event."""
        operation = Mock()
        operation.operation_id = "step-123"
        operation.name = "test_step"
        operation.parent_id = "parent-123"
        operation.operation_type = OperationType.STEP
        operation.start_timestamp = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)

        context = EventCreationContext.create(
            operation=operation,
            event_id=2,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
        )
        event = Event.create_event_started(context)

        assert event.event_type == "StepStarted"
        assert event.operation_id == "step-123"
        assert event.name == "test_step"
        assert event.parent_id == "parent-123"
        assert event.step_started_details is not None

    def test_from_operation_started_wait(self):
        """Test converting wait operation to started event."""
        operation = Mock()
        operation.operation_id = "wait-123"
        operation.name = "test_wait"
        operation.parent_id = "parent-123"
        operation.operation_type = OperationType.WAIT
        operation.start_timestamp = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)

        wait_details = Mock()
        wait_details.scheduled_end_timestamp = datetime(
            2024, 1, 1, 12, 5, 0, tzinfo=UTC
        )
        operation.wait_details = wait_details

        context = EventCreationContext.create(
            operation=operation,
            event_id=3,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
        )
        event = Event.create_event_started(context)

        assert event.event_type == "WaitStarted"
        assert event.operation_id == "wait-123"
        assert event.name == "test_wait"
        assert event.parent_id == "parent-123"
        assert event.wait_started_details.duration == 300
        assert (
            event.wait_started_details.scheduled_end_timestamp
            == datetime.fromisoformat("2024-01-01T12:05:00+00:00")
        )

    def test_from_operation_started_callback(self):
        """Test converting callback operation to started event."""
        operation = Mock()
        operation.operation_id = "callback-123"
        operation.name = "test_callback"
        operation.parent_id = "parent-123"
        operation.operation_type = OperationType.CALLBACK
        operation.start_timestamp = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)

        callback_details = Mock()
        callback_details.callback_id = "cb-456"
        operation.callback_details = callback_details

        context = EventCreationContext.create(
            operation=operation,
            event_id=4,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
        )
        event = Event.create_event_started(context)

        assert event.event_type == "CallbackStarted"
        assert event.operation_id == "callback-123"
        assert event.name == "test_callback"
        assert event.parent_id == "parent-123"
        assert event.callback_started_details.callback_id == "cb-456"

    def test_from_operation_started_chained_invoke(self):
        """Test converting chained invoke operation to started event."""
        operation = Mock()
        operation.operation_id = "invoke-123"
        operation.name = "test_invoke"
        operation.parent_id = "parent-123"
        operation.operation_type = OperationType.CHAINED_INVOKE
        operation.start_timestamp = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)

        context = EventCreationContext.create(
            operation=operation,
            event_id=5,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
        )
        event = Event.create_event_started(context)

        assert event.event_type == "ChainedInvokeStarted"
        assert event.operation_id == "invoke-123"
        assert event.name == "test_invoke"
        assert event.parent_id == "parent-123"
        assert event.chained_invoke_started_details is not None

    def test_from_operation_started_context(self):
        """Test converting context operation to started event."""
        operation = Mock()
        operation.operation_id = "context-123"
        operation.name = "test_context"
        operation.parent_id = "parent-123"
        operation.operation_type = OperationType.CONTEXT
        operation.start_timestamp = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)

        context = EventCreationContext.create(
            operation=operation,
            event_id=6,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
        )
        event = Event.create_event_started(context)

        assert event.event_type == "ContextStarted"
        assert event.operation_id == "context-123"
        assert event.name == "test_context"
        assert event.parent_id == "parent-123"
        assert event.context_started_details is not None

    def test_from_operation_started_no_timestamp(self):
        """Test error when operation has no start timestamp."""
        operation = Mock()
        operation.start_timestamp = None

        context = EventCreationContext.create(
            operation=operation,
            event_id=1,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
        )
        with pytest.raises(
            InvalidParameterValueException,
            match="Operation start timestamp cannot be None",
        ):
            Event.create_event_started(context)

    def test_from_operation_started_unknown_type(self):
        """Test error with unknown operation type."""
        operation = Mock()
        operation.operation_type = "UNKNOWN_TYPE"
        operation.start_timestamp = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)

        context = EventCreationContext.create(
            operation=operation,
            event_id=1,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
        )
        with pytest.raises(
            InvalidParameterValueException, match="Unknown operation type: UNKNOWN_TYPE"
        ):
            Event.create_event_started(context)


# endregion from_operation_started_tests


# region from_operation_finished_tests
class TestFromOperationFinished:
    """Tests for Event.from_operation_finished method."""

    def test_from_operation_finished_execution_succeeded(self):
        """Test converting succeeded execution operation to finished event."""
        operation = Mock()
        operation.operation_id = "exec-123"
        operation.name = "test_execution"
        operation.parent_id = "parent-123"
        operation.operation_type = OperationType.EXECUTION
        operation.status = OperationStatus.SUCCEEDED
        operation.end_timestamp = datetime(2024, 1, 1, 12, 5, 0, tzinfo=UTC)

        context = EventCreationContext.create(
            operation=operation,
            event_id=1,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
        )
        event = Event.create_event_terminated(context)

        assert event.event_type == "ExecutionSucceeded"
        assert event.operation_id == "exec-123"
        assert event.name == "test_execution"
        assert event.parent_id == "parent-123"

    def test_from_operation_finished_execution_failed(self):
        """Test converting failed execution operation to finished event."""
        operation = Mock()
        operation.operation_id = "exec-123"
        operation.name = "test_execution"
        operation.parent_id = "parent-123"
        operation.operation_type = OperationType.EXECUTION
        operation.status = OperationStatus.FAILED
        operation.end_timestamp = datetime(2024, 1, 1, 12, 5, 0, tzinfo=UTC)

        context = EventCreationContext.create(
            operation=operation,
            event_id=1,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
        )
        event = Event.create_event_terminated(context)

        assert event.event_type == "ExecutionFailed"
        assert event.operation_id == "exec-123"

    def test_from_operation_finished_step_with_result(self):
        """Test converting succeeded step operation with result."""
        operation = Mock()
        operation.operation_id = "step-123"
        operation.name = "test_step"
        operation.parent_id = "parent-123"
        operation.operation_type = OperationType.STEP
        operation.status = OperationStatus.SUCCEEDED
        operation.end_timestamp = datetime(2024, 1, 1, 12, 5, 0, tzinfo=UTC)

        step_details = Mock()
        step_details.result = '{"result": "success"}'
        step_details.error = None
        operation.step_details = step_details

        context = EventCreationContext.create(
            operation=operation,
            event_id=2,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
            include_execution_data=True,
        )
        event = Event.create_event_terminated(context)

        assert event.event_type == "StepSucceeded"
        assert event.operation_id == "step-123"
        assert event.step_succeeded_details.result.payload == '{"result": "success"}'

    def test_from_operation_finished_step_with_error(self):
        """Test converting failed step operation with error."""
        operation = Mock()
        operation.operation_id = "step-123"
        operation.name = "test_step"
        operation.parent_id = "parent-123"
        operation.operation_type = OperationType.STEP
        operation.status = OperationStatus.FAILED
        operation.end_timestamp = datetime(2024, 1, 1, 12, 5, 0, tzinfo=UTC)

        step_details = Mock()
        step_details.result = None
        step_details.error = ErrorObject.from_message("Step failed")
        operation.step_details = step_details

        context = EventCreationContext.create(
            operation=operation,
            event_id=2,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
            include_execution_data=True,
        )
        event = Event.create_event_terminated(context)

        assert event.event_type == "StepFailed"
        assert event.step_failed_details.error.payload.message == "Step failed"

    def test_from_operation_finished_wait_succeeded(self):
        """Test converting succeeded wait operation."""
        operation = Mock()
        operation.operation_id = "wait-123"
        operation.name = "test_wait"
        operation.parent_id = "parent-123"
        operation.operation_type = OperationType.WAIT
        operation.status = OperationStatus.SUCCEEDED
        operation.start_timestamp = datetime(2024, 1, 1, 12, 0, 0, tzinfo=UTC)
        operation.end_timestamp = datetime(2024, 1, 1, 12, 5, 0, tzinfo=UTC)

        wait_details = Mock()
        wait_details.scheduled_end_timestamp = datetime(
            2024, 1, 1, 12, 5, 0, tzinfo=UTC
        )
        operation.wait_details = wait_details

        context = EventCreationContext.create(
            operation=operation,
            event_id=3,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
        )
        event = Event.create_event_terminated(context)

        assert event.event_type == "WaitSucceeded"
        assert event.wait_succeeded_details.duration == 300

    def test_from_operation_finished_wait_cancelled(self):
        """Test converting cancelled wait operation."""
        operation = Mock()
        operation.operation_id = "wait-123"
        operation.name = "test_wait"
        operation.parent_id = "parent-123"
        operation.operation_type = OperationType.WAIT
        operation.status = OperationStatus.CANCELLED
        operation.end_timestamp = datetime(2024, 1, 1, 12, 3, 0, tzinfo=UTC)
        operation.wait_details = None

        context = EventCreationContext.create(
            operation=operation,
            event_id=3,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
        )
        event = Event.create_event_terminated(context)

        assert event.event_type == "WaitCancelled"
        assert event.wait_cancelled_details is not None

    def test_from_operation_finished_callback_succeeded(self):
        """Test converting succeeded callback operation."""
        operation = Mock()
        operation.operation_id = "callback-123"
        operation.name = "test_callback"
        operation.parent_id = "parent-123"
        operation.operation_type = OperationType.CALLBACK
        operation.status = OperationStatus.SUCCEEDED
        operation.end_timestamp = datetime(2024, 1, 1, 12, 5, 0, tzinfo=UTC)

        callback_details = Mock()
        callback_details.result = '{"callback": "result"}'
        callback_details.error = None
        operation.callback_details = callback_details

        context = EventCreationContext.create(
            operation=operation,
            event_id=4,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
            include_execution_data=True,
        )
        event = Event.create_event_terminated(context)

        assert event.event_type == "CallbackSucceeded"
        assert (
            event.callback_succeeded_details.result.payload == '{"callback": "result"}'
        )

    def test_from_operation_finished_callback_timed_out(self):
        """Test converting timed out callback operation."""
        operation = Mock()
        operation.operation_id = "callback-123"
        operation.name = "test_callback"
        operation.parent_id = "parent-123"
        operation.operation_type = OperationType.CALLBACK
        operation.status = OperationStatus.TIMED_OUT
        operation.end_timestamp = datetime(2024, 1, 1, 12, 5, 0, tzinfo=UTC)

        callback_details = Mock()
        callback_details.result = None
        callback_details.error = ErrorObject.from_message("Callback timed out")
        operation.callback_details = callback_details

        context = EventCreationContext.create(
            operation=operation,
            event_id=4,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
            include_execution_data=True,
        )
        event = Event.create_event_terminated(context)

        assert event.event_type == "CallbackTimedOut"
        assert (
            event.callback_timed_out_details.error.payload.message
            == "Callback timed out"
        )

    def test_from_operation_finished_chained_invoke_succeeded(self):
        """Test converting succeeded chained invoke operation."""
        operation = Mock()
        operation.operation_id = "invoke-123"
        operation.name = "test_invoke"
        operation.parent_id = "parent-123"
        operation.operation_type = OperationType.CHAINED_INVOKE
        operation.status = OperationStatus.SUCCEEDED
        operation.end_timestamp = datetime(2024, 1, 1, 12, 5, 0, tzinfo=UTC)

        chained_invoke_details = Mock()
        chained_invoke_details.result = '{"invoke": "result"}'
        chained_invoke_details.error = None
        operation.chained_invoke_details = chained_invoke_details

        context = EventCreationContext.create(
            operation=operation,
            event_id=5,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
            include_execution_data=True,
        )
        event = Event.create_event_terminated(context)

        assert event.event_type == "ChainedInvokeSucceeded"
        assert (
            event.chained_invoke_succeeded_details.result.payload
            == '{"invoke": "result"}'
        )

    def test_from_operation_finished_chained_invoke_stopped(self):
        """Test converting stopped chained invoke operation."""
        operation = Mock()
        operation.operation_id = "invoke-123"
        operation.name = "test_invoke"
        operation.parent_id = "parent-123"
        operation.operation_type = OperationType.CHAINED_INVOKE
        operation.status = OperationStatus.STOPPED
        operation.end_timestamp = datetime(2024, 1, 1, 12, 5, 0, tzinfo=UTC)

        chained_invoke_details = Mock()
        chained_invoke_details.result = None
        chained_invoke_details.error = ErrorObject.from_message("Invoke stopped")
        operation.chained_invoke_details = chained_invoke_details

        context = EventCreationContext.create(
            operation=operation,
            event_id=5,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
            include_execution_data=True,
        )
        event = Event.create_event_terminated(context)

        assert event.event_type == "ChainedInvokeStopped"
        assert (
            event.chained_invoke_stopped_details.error.payload.message
            == "Invoke stopped"
        )

    def test_from_operation_finished_context_succeeded(self):
        """Test converting succeeded context operation."""
        operation = Mock()
        operation.operation_id = "context-123"
        operation.name = "test_context"
        operation.parent_id = "parent-123"
        operation.operation_type = OperationType.CONTEXT
        operation.status = OperationStatus.SUCCEEDED
        operation.end_timestamp = datetime(2024, 1, 1, 12, 5, 0, tzinfo=UTC)

        context_details = Mock()
        context_details.result = '{"context": "result"}'
        context_details.error = None
        operation.context_details = context_details
        operation.result = None
        operation.error = None

        context = EventCreationContext.create(
            operation=operation,
            event_id=6,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
            include_execution_data=True,
        )
        event = Event.create_event_terminated(context)

        assert event.event_type == "ContextSucceeded"
        assert event.context_succeeded_details.result.payload == '{"context": "result"}'

    def test_from_operation_finished_context_failed(self):
        """Test converting failed context operation."""
        operation = Mock()
        operation.operation_id = "context-123"
        operation.name = "test_context"
        operation.parent_id = "parent-123"
        operation.operation_type = OperationType.CONTEXT
        operation.status = OperationStatus.FAILED
        operation.end_timestamp = datetime(2024, 1, 1, 12, 5, 0, tzinfo=UTC)

        context_details = Mock()
        context_details.result = None
        context_details.error = ErrorObject.from_message("Context failed")
        operation.context_details = context_details
        operation.result = None
        operation.error = None

        context = EventCreationContext.create(
            operation=operation,
            event_id=6,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
            include_execution_data=True,
        )
        event = Event.create_event_terminated(context)

        assert event.event_type == "ContextFailed"
        assert event.context_failed_details.error.payload.message == "Context failed"

    def test_from_operation_finished_no_end_timestamp(self):
        """Test error when operation has no end timestamp."""
        operation = Mock()
        operation.end_timestamp = None

        context = EventCreationContext.create(
            operation=operation,
            event_id=1,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
        )
        with pytest.raises(
            InvalidParameterValueException,
            match="Operation end timestamp cannot be None",
        ):
            Event.create_event_terminated(context)

    def test_from_operation_finished_invalid_status(self):
        """Test error with invalid operation status."""
        operation = Mock()
        operation.status = OperationStatus.STARTED
        operation.end_timestamp = datetime(2024, 1, 1, 12, 5, 0, tzinfo=UTC)

        context = EventCreationContext.create(
            operation=operation,
            event_id=1,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
        )
        with pytest.raises(
            InvalidParameterValueException,
            match="Operation status must be one of SUCCEEDED, FAILED, TIMED_OUT, STOPPED, or CANCELLED",
        ):
            Event.create_event_terminated(context)

    def test_from_operation_finished_unknown_type(self):
        """Test error with unknown operation type."""
        operation = Mock()
        operation.operation_type = "UNKNOWN_TYPE"
        operation.status = OperationStatus.SUCCEEDED
        operation.end_timestamp = datetime(2024, 1, 1, 12, 5, 0, tzinfo=UTC)

        context = EventCreationContext.create(
            operation=operation,
            event_id=1,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
        )
        with pytest.raises(
            InvalidParameterValueException, match="Unknown operation type: UNKNOWN_TYPE"
        ):
            Event.create_event_terminated(context)

    def test_from_operation_finished_no_details(self):
        """Test operations with no detail objects."""
        operation = Mock()
        operation.operation_id = "step-123"
        operation.name = "test_step"
        operation.parent_id = "parent-123"
        operation.operation_type = OperationType.STEP
        operation.status = OperationStatus.SUCCEEDED
        operation.end_timestamp = datetime(2024, 1, 1, 12, 5, 0, tzinfo=UTC)
        operation.step_details = None

        context = EventCreationContext.create(
            operation=operation,
            event_id=2,
            durable_execution_arn="arn:test",
            start_input=StartDurableExecutionInput(
                account_id="123",
                function_name="test",
                function_qualifier="$LATEST",
                execution_name="test",
                execution_timeout_seconds=300,
                execution_retention_period_days=7,
            ),
        )
        event = Event.create_event_terminated(context)

        assert event.event_type == "StepSucceeded"
        assert event.step_succeeded_details.result is None


# endregion from_operation_finished_tests


def test_chained_invoke_started_details_full_from_dict():
    """Test ChainedInvokeStartedDetails parsing in Event.from_dict."""
    data = {
        "EventType": "ChainedInvokeStarted",
        "EventTimestamp": datetime.now(UTC),
        "ChainedInvokeStartedDetails": {
            "FunctionName": "test-function",
            "Input": {"Payload": "test-input", "Truncated": False},
            "DurableExecutionArn": "child-arn",
        },
    }

    event = Event.from_dict(data)
    assert event.chained_invoke_started_details is not None
    assert event.chained_invoke_started_details.function_name == "test-function"
    assert event.chained_invoke_started_details.input.payload == "test-input"
    assert event.chained_invoke_started_details.durable_execution_arn == "child-arn"


def test_event_creation_context_sub_type_property():
    """Test EventCreationContext.sub_type property with and without sub_type."""
    # Test with sub_type
    operation = Mock()
    operation.sub_type = OperationSubType.STEP

    context = EventCreationContext.create(
        operation=operation,
        event_id=1,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
    )

    assert context.sub_type == "Step"

    # Test without sub_type
    operation.sub_type = None
    context = EventCreationContext.create(
        operation=operation,
        event_id=1,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
    )

    assert context.sub_type is None


def test_event_creation_context_get_retry_details():
    """Test EventCreationContext.get_retry_details method."""
    operation = Mock()
    operation.step_details = StepDetails(attempt=2)

    operation_update = OperationUpdate(
        operation_id="step-1",
        operation_type=OperationType.STEP,
        action=OperationAction.SUCCEED,
        step_options=StepOptions(next_attempt_delay_seconds=30),
    )

    context = EventCreationContext.create(
        operation=operation,
        event_id=1,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        operation_update=operation_update,
    )

    retry_details = context.get_retry_details()
    assert retry_details is not None
    assert retry_details.current_attempt == 2
    assert retry_details.next_attempt_delay_seconds == 30

    # Test with no step_details
    operation.step_details = None
    context = EventCreationContext.create(
        operation=operation,
        event_id=1,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        operation_update=operation_update,
    )

    retry_details = context.get_retry_details()
    assert retry_details is None

    # Test with no operation_update
    operation.step_details = StepDetails(attempt=2)
    context = EventCreationContext.create(
        operation=operation,
        event_id=1,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
    )

    retry_details = context.get_retry_details()
    assert retry_details is None


def test_create_chained_invoke_event_started_from_start_update():
    """Test Event.create_chained_invoke_event_started with a START update."""
    operation = Mock()
    operation.operation_id = "invoke-1"
    operation.name = "test_invoke"
    operation.parent_id = None
    operation.status = OperationStatus.PENDING
    operation.start_timestamp = datetime.now(UTC)
    operation.sub_type = None

    update = OperationUpdate(
        operation_id="invoke-1",
        operation_type=OperationType.CHAINED_INVOKE,
        action=OperationAction.START,
        payload='{"n": 1}',
        chained_invoke_options=ChainedInvokeOptions(
            function_name="child-function", tenant_id=None
        ),
    )

    context = EventCreationContext.create(
        operation=operation,
        event_id=1,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        operation_update=update,
        include_execution_data=True,
    )
    context = replace(context, child_execution_arn="child-arn")

    event = Event.create_chained_invoke_event_started(context)

    assert event.event_type == "ChainedInvokeStarted"
    assert event.operation_id == "invoke-1"
    assert event.name == "test_invoke"
    assert event.chained_invoke_started_details is not None
    assert event.chained_invoke_started_details.function_name == "child-function"
    assert event.chained_invoke_started_details.input.payload == '{"n": 1}'
    assert event.chained_invoke_started_details.durable_execution_arn == "child-arn"


def test_create_chained_invoke_event_started_omits_the_tenant_id():
    """The service's history does not return TenantId for this event, so
    the runner omits it too: a history assertion written locally must hold
    against the service."""
    operation = Mock()
    operation.operation_id = "invoke-1"
    operation.name = "test_invoke"
    operation.parent_id = None
    operation.status = OperationStatus.PENDING
    operation.start_timestamp = datetime.now(UTC)
    operation.sub_type = None

    update = OperationUpdate(
        operation_id="invoke-1",
        operation_type=OperationType.CHAINED_INVOKE,
        action=OperationAction.START,
        payload="{}",
        chained_invoke_options=ChainedInvokeOptions(
            function_name="child-function", tenant_id="tenant-a"
        ),
    )
    context = EventCreationContext.create(
        operation=operation,
        event_id=1,
        durable_execution_arn="arn:test",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        operation_update=update,
        include_execution_data=True,
    )

    event = Event.create_chained_invoke_event_started(context)

    assert event.chained_invoke_started_details is not None
    assert event.chained_invoke_started_details.tenant_id is None
    assert "TenantId" not in event.to_dict()["ChainedInvokeStartedDetails"]


# region error-redaction-tests
_REDACTION_START_INPUT = StartDurableExecutionInput(
    account_id="123",
    function_name="test",
    function_qualifier="$LATEST",
    execution_name="test",
    execution_timeout_seconds=300,
    execution_retention_period_days=7,
)

_OPERATION_ERROR_CASES = [
    (OperationType.STEP, OperationStatus.FAILED, "step_details", "step_failed_details"),
    (
        OperationType.CONTEXT,
        OperationStatus.FAILED,
        "context_details",
        "context_failed_details",
    ),
    (
        OperationType.CHAINED_INVOKE,
        OperationStatus.FAILED,
        "chained_invoke_details",
        "chained_invoke_failed_details",
    ),
    (
        OperationType.CHAINED_INVOKE,
        OperationStatus.TIMED_OUT,
        "chained_invoke_details",
        "chained_invoke_timed_out_details",
    ),
    (
        OperationType.CHAINED_INVOKE,
        OperationStatus.STOPPED,
        "chained_invoke_details",
        "chained_invoke_stopped_details",
    ),
    (
        OperationType.CALLBACK,
        OperationStatus.FAILED,
        "callback_details",
        "callback_failed_details",
    ),
    (
        OperationType.CALLBACK,
        OperationStatus.TIMED_OUT,
        "callback_details",
        "callback_timed_out_details",
    ),
]


def _assert_error_redaction(error: EventError | None, include: bool) -> None:
    """Assert the payload is present only when execution data is included."""
    assert error is not None
    assert error.truncated is (not include)
    if include:
        assert error.payload is not None
        assert error.payload.message == "boom"
    else:
        assert error.payload is None
        assert "Payload" not in error.to_dict()


@pytest.mark.parametrize("include", [True, False])
@pytest.mark.parametrize(
    ("operation_type", "status", "details_attr", "event_details_attr"),
    _OPERATION_ERROR_CASES,
)
def test_operation_error_event_redacts_payload_unless_included(
    operation_type, status, details_attr, event_details_attr, include
):
    operation = create_mock_operation("op-1", status=status)
    operation.operation_type = operation_type
    operation.end_timestamp = datetime.now(UTC)
    details = Mock()
    details.result = None
    details.error = ErrorObject.from_message("boom")
    setattr(operation, details_attr, details)
    context = EventCreationContext.create(
        operation=operation,
        event_id=1,
        durable_execution_arn="arn:test",
        start_input=_REDACTION_START_INPUT,
        include_execution_data=include,
    )

    event = Event.create_event_terminated(context)

    _assert_error_redaction(getattr(event, event_details_attr).error, include)


@pytest.mark.parametrize("include", [True, False])
@pytest.mark.parametrize(
    ("status", "event_details_attr"),
    [
        (OperationStatus.FAILED, "execution_failed_details"),
        (OperationStatus.TIMED_OUT, "execution_timed_out_details"),
        (OperationStatus.STOPPED, "execution_stopped_details"),
    ],
)
def test_execution_error_event_redacts_payload_unless_included(
    status, event_details_attr, include
):
    from aws_durable_execution_sdk_python.execution import (
        DurableExecutionInvocationOutput,
        InvocationStatus,
    )

    operation = create_mock_operation("exec-1", status=status)
    operation.end_timestamp = datetime.now(UTC)
    context = EventCreationContext.create(
        operation=operation,
        event_id=1,
        durable_execution_arn="arn:test",
        start_input=_REDACTION_START_INPUT,
        result=DurableExecutionInvocationOutput(
            status=InvocationStatus.FAILED, error=ErrorObject.from_message("boom")
        ),
        include_execution_data=include,
    )

    event = Event.create_execution_event(context)

    _assert_error_redaction(getattr(event, event_details_attr).error, include)


@pytest.mark.parametrize("include", [True, False])
def test_event_error_factories_redact_payload_unless_included(include):
    from aws_durable_execution_sdk_python.execution import (
        DurableExecutionInvocationOutput,
        InvocationStatus,
    )

    error = ErrorObject.from_message("boom")
    output = DurableExecutionInvocationOutput(
        status=InvocationStatus.FAILED, error=error
    )

    for event_error in (
        EventError.from_details(StepDetails(error=error), include=include),
        EventError.from_durable_execution_invocation_output(output, include=include),
    ):
        _assert_error_redaction(event_error, include)


@pytest.mark.parametrize("include", [True, False])
def test_event_result_factory_redacts_payload_unless_included(include):
    from aws_durable_execution_sdk_python.execution import (
        DurableExecutionInvocationOutput,
        InvocationStatus,
    )

    output = DurableExecutionInvocationOutput(
        status=InvocationStatus.SUCCEEDED, result="ok"
    )

    result = EventResult.from_durable_execution_invocation_output(
        output, include=include
    )

    assert result.payload == ("ok" if include else None)
    assert result.truncated is (not include)


@pytest.mark.parametrize("include", [True, False])
def test_event_input_factory_redacts_payload_unless_included(include):
    start_input = StartDurableExecutionInput(
        account_id="123",
        function_name="test",
        function_qualifier="$LATEST",
        execution_name="test",
        execution_timeout_seconds=300,
        execution_retention_period_days=7,
        input='{"test": "data"}',
    )

    event_input = EventInput.from_start_durable_execution_input(
        start_input, include=include
    )

    assert event_input.payload == ('{"test": "data"}' if include else None)
    assert event_input.truncated is (not include)


# endregion error-redaction-tests


# region distributed_map
DMAP_RUN_ARN = "arn-parent/distributed-map-run/abc"
DMAP_STARTED_AT = datetime(2024, 1, 1, tzinfo=UTC)
DMAP_ENDED_AT = datetime(2024, 1, 1, 0, 5, tzinfo=UTC)
DMAP_OPTIONS = DistributedMapOptions(
    max_concurrency=5,
    source=DistributedMapSourceConfig.create_inline(['"a"', '"b"', '"ü"'], max_items=3),
    processor=DistributedMapProcessorConfig(function_name="proc", batch_size=2),
    completion_config=DistributedMapCompletionConfig(tolerated_failure_count=1),
    result_collection=DistributedMapResultCollectionConfig(
        mode=DistributedMapResultCollectionMode.INLINE
    ),
    timeout_seconds=300,
)


def _dmap_operation(
    status: OperationStatus, details: DistributedMapDetails | None
) -> Operation:
    return Operation(
        operation_id="dmap-1",
        operation_type=OperationType.DISTRIBUTED_MAP,
        status=status,
        name="my-map",
        parent_id="ctx-1",
        sub_type=OperationSubType.DISTRIBUTED_MAP,
        start_timestamp=DMAP_STARTED_AT,
        end_timestamp=DMAP_ENDED_AT if status is not OperationStatus.STARTED else None,
        distributed_map_details=details,
    )


def _dmap_start_update(
    options: DistributedMapOptions = DMAP_OPTIONS,
) -> OperationUpdate:
    return OperationUpdate(
        operation_id="dmap-1",
        operation_type=OperationType.DISTRIBUTED_MAP,
        sub_type=OperationSubType.DISTRIBUTED_MAP,
        action=OperationAction.START,
        name="my-map",
        parent_id="ctx-1",
        distributed_map_options=options,
    )


def _dmap_context(
    operation: Operation,
    update: OperationUpdate | None = None,
    include: bool = True,  # noqa: FBT001, FBT002
) -> EventCreationContext:
    return EventCreationContext.create(
        operation=operation,
        event_id=7,
        durable_execution_arn="arn-parent",
        start_input=StartDurableExecutionInput(
            account_id="123",
            function_name="test",
            function_qualifier="$LATEST",
            execution_name="test",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        ),
        operation_update=update,
        include_execution_data=include,
    )


def test_create_distributed_map_started_renders_the_start_options():
    operation = _dmap_operation(
        OperationStatus.STARTED,
        DistributedMapDetails(distributed_map_run_arn=DMAP_RUN_ARN),
    )

    event = Event.create_event_started(_dmap_context(operation, _dmap_start_update()))

    assert event.to_dict() == {
        "EventType": "DistributedMapStarted",
        "EventTimestamp": DMAP_STARTED_AT,
        "EventId": 7,
        "SubType": "DistributedMap",
        "Id": "dmap-1",
        "Name": "my-map",
        "ParentId": "ctx-1",
        "DistributedMapStartedDetails": {
            "DistributedMapRunArn": DMAP_RUN_ARN,
            "MaxConcurrency": 5,
            "Source": {
                "Type": "INLINE",
                "MaxItemsToRead": 3,
                "InlineSourceConfig": {
                    # A list of item bodies.
                    "Items": {
                        "Payload": ['"a"', '"b"', '"ü"'],
                        "Truncated": False,
                    }
                },
            },
            "Processor": {"FunctionName": "proc", "BatchSize": 2},
            "CompletionConfig": {"ToleratedFailureCount": 1},
            "ResultCollection": {"Mode": "INLINE"},
            "TimeoutSeconds": 300,
        },
    }


def test_create_distributed_map_started_redacts_customer_data():
    reader_options = DistributedMapOptions(
        max_concurrency=1,
        source=DistributedMapSourceConfig(
            source_type=DistributedMapSourceType.READER_FUNCTION,
            reader_config=DistributedMapReaderFunctionSourceConfig(
                function_name="reader", initial_state='{"page": 0}'
            ),
        ),
        processor=DistributedMapProcessorConfig(function_name="proc"),
    )
    operation = _dmap_operation(
        OperationStatus.STARTED,
        DistributedMapDetails(distributed_map_run_arn=DMAP_RUN_ARN),
    )

    redacted = Event.create_distributed_map_event_started(
        _dmap_context(operation, _dmap_start_update(), include=False)
    ).to_dict()["DistributedMapStartedDetails"]["Source"]
    reader_included = Event.create_distributed_map_event_started(
        _dmap_context(operation, _dmap_start_update(reader_options))
    ).to_dict()["DistributedMapStartedDetails"]["Source"]
    reader_redacted = Event.create_distributed_map_event_started(
        _dmap_context(operation, _dmap_start_update(reader_options), include=False)
    ).to_dict()["DistributedMapStartedDetails"]["Source"]

    assert redacted["InlineSourceConfig"] == {"Items": {"Truncated": True}}
    assert reader_included == {
        "Type": "READER_FUNCTION",
        "ReaderFunctionSourceConfig": {
            "FunctionName": "reader",
            "InitialState": {"Payload": '{"page": 0}', "Truncated": False},
        },
    }
    assert reader_redacted["ReaderFunctionSourceConfig"]["InitialState"] == {
        "Truncated": True
    }


def test_create_distributed_map_started_requires_the_start_update():
    operation = _dmap_operation(
        OperationStatus.STARTED,
        DistributedMapDetails(distributed_map_run_arn=DMAP_RUN_ARN),
    )

    with pytest.raises(InvalidParameterValueException, match="START update"):
        Event.create_distributed_map_event_started(_dmap_context(operation))


def test_create_distributed_map_succeeded_has_no_error_or_results():
    operation = _dmap_operation(
        OperationStatus.SUCCEEDED,
        DistributedMapDetails(
            distributed_map_run_arn=DMAP_RUN_ARN,
            source_exhausted=True,
            error=ErrorObject.from_message("ignored"),
            total_count=3,
            success_count=2,
            failure_count=1,
            results=[],
        ),
    )

    event = Event.create_event_terminated(_dmap_context(operation))

    assert event.event_type == "DistributedMapSucceeded"
    assert event.event_timestamp == DMAP_ENDED_AT
    assert event.to_dict()["DistributedMapSucceededDetails"] == {
        "DistributedMapRunArn": DMAP_RUN_ARN,
        "SourceExhausted": True,
        "TotalCount": 3,
        "SuccessCount": 2,
        "FailureCount": 1,
    }


@pytest.mark.parametrize(
    ("status", "event_type", "details_key"),
    [
        (OperationStatus.FAILED, "DistributedMapFailed", "DistributedMapFailedDetails"),
        (
            OperationStatus.TIMED_OUT,
            "DistributedMapTimedOut",
            "DistributedMapTimedOutDetails",
        ),
        (
            OperationStatus.STOPPED,
            "DistributedMapStopped",
            "DistributedMapStoppedDetails",
        ),
    ],
)
def test_create_distributed_map_unsuccessful_events_wrap_the_error(
    status: OperationStatus, event_type: str, details_key: str
):
    error = ErrorObject(
        message=None, type="FAILURE_TOLERANCE_EXCEEDED", data=None, stack_trace=None
    )
    operation = _dmap_operation(
        status,
        DistributedMapDetails(
            distributed_map_run_arn=DMAP_RUN_ARN,
            source_exhausted=False,
            error=error,
            total_count=3,
            success_count=0,
            failure_count=2,
            read_count=3,
        ),
    )

    included = Event.create_event_terminated(_dmap_context(operation))
    redacted = Event.create_event_terminated(_dmap_context(operation, include=False))

    assert included.event_type == event_type
    assert included.to_dict()[details_key] == {
        "DistributedMapRunArn": DMAP_RUN_ARN,
        "SourceExhausted": False,
        "Error": {
            "Payload": {"ErrorType": "FAILURE_TOLERANCE_EXCEEDED"},
            "Truncated": False,
        },
        "TotalCount": 3,
        "SuccessCount": 0,
        "FailureCount": 2,
        "ReadCount": 3,
    }
    assert redacted.to_dict()[details_key]["Error"] == {"Truncated": True}


def test_create_distributed_map_failed_before_a_run_exists():
    operation = _dmap_operation(OperationStatus.FAILED, DistributedMapDetails())

    event = Event.create_distributed_map_event(_dmap_context(operation))

    # With no run there is no ARN, no SourceExhausted, no counts and an empty Error wrapper.
    assert event.to_dict()["DistributedMapFailedDetails"] == {
        "Error": {"Truncated": False},
    }


@pytest.mark.parametrize(
    "status",
    [
        OperationStatus.STARTED,
        OperationStatus.SUCCEEDED,
        OperationStatus.FAILED,
        OperationStatus.TIMED_OUT,
        OperationStatus.STOPPED,
    ],
)
def test_create_distributed_map_event_rejects_missing_details(
    status: OperationStatus,
):
    operation = _dmap_operation(status, None)

    with pytest.raises(IllegalStateException, match="dmap-1 has no details"):
        Event.create_distributed_map_event(
            _dmap_context(operation, _dmap_start_update())
        )


def test_create_distributed_map_event_rejects_pending():
    operation = _dmap_operation(OperationStatus.PENDING, DistributedMapDetails())

    with pytest.raises(InvalidParameterValueException, match="PENDING"):
        Event.create_distributed_map_event(_dmap_context(operation))


# Inline results with one succeeded and one failed item.
DMAP_RESULTS = [
    DistributedMapResultItem("item-0", DistributedMapItemStatus.SUCCEEDED, '"a"'),
    DistributedMapResultItem(
        "item-1",
        DistributedMapItemStatus.FAILED,
        error=ErrorObject(message=None, type="Boom", data=None, stack_trace=None),
    ),
]
DMAP_RESULTS_WIRE = [
    {"ItemId": "item-0", "Status": "SUCCEEDED", "Output": '"a"'},
    {"ItemId": "item-1", "Status": "FAILED", "Error": {"ErrorType": "Boom"}},
]
DMAP_TERMINAL = [
    (OperationStatus.SUCCEEDED, "DistributedMapSucceededDetails"),
    (OperationStatus.FAILED, "DistributedMapFailedDetails"),
    (OperationStatus.TIMED_OUT, "DistributedMapTimedOutDetails"),
    (OperationStatus.STOPPED, "DistributedMapStoppedDetails"),
]
DMAP_UNSUCCESSFUL = DMAP_TERMINAL[1:]


def _dmap_terminal_results(
    status: OperationStatus,
    details_key: str,
    *,
    results: list[DistributedMapResultItem] | None = DMAP_RESULTS,
    run_arn: str | None = DMAP_RUN_ARN,
    update: OperationUpdate | None = None,
    include: bool = True,
) -> object:
    """The Results member of a terminal event, or "absent"."""
    operation = _dmap_operation(
        status,
        DistributedMapDetails(
            distributed_map_run_arn=run_arn,
            success_count=1,
            failure_count=1,
            read_count=2,
            results=results,
        ),
    )
    context = _dmap_context(operation, update or _dmap_start_update(), include)
    return (
        Event.create_event_terminated(context)
        .to_dict()[details_key]
        .get("Results", "absent")
    )


@pytest.mark.parametrize(("status", "details_key"), DMAP_TERMINAL)
def test_distributed_map_terminal_event_lists_inline_results(
    status: OperationStatus, details_key: str
):
    assert _dmap_terminal_results(status, details_key) == {
        "Payload": DMAP_RESULTS_WIRE,
        "Truncated": False,
    }


@pytest.mark.parametrize(("status", "details_key"), DMAP_TERMINAL)
def test_distributed_map_terminal_event_without_execution_data_truncates_results(
    status: OperationStatus, details_key: str
):
    assert _dmap_terminal_results(status, details_key, include=False) == {
        "Truncated": True
    }


@pytest.mark.parametrize(("status", "details_key"), DMAP_UNSUCCESSFUL)
def test_distributed_map_close_with_no_retained_outcome_omits_results(
    status: OperationStatus, details_key: str
):
    assert _dmap_terminal_results(status, details_key, results=None) == "absent"


def test_distributed_map_inline_run_with_no_items_lists_no_results():
    assert _dmap_terminal_results(
        OperationStatus.SUCCEEDED, "DistributedMapSucceededDetails", results=[]
    ) == {"Payload": [], "Truncated": False}


@pytest.mark.parametrize("include", [True, False])
def test_distributed_map_failure_before_the_run_exists_omits_results(include: bool):
    assert (
        _dmap_terminal_results(
            OperationStatus.FAILED,
            "DistributedMapFailedDetails",
            run_arn=None,
            include=include,
        )
        == "absent"
    )


@pytest.mark.parametrize(
    "result_collection",
    [
        None,
        DistributedMapResultCollectionConfig(DistributedMapResultCollectionMode.NONE),
        # A START whose ResultCollection has no Mode.
        DistributedMapResultCollectionConfig.from_dict({}),
    ],
    ids=["no-result-collection", "mode-none", "mode-absent"],
)
@pytest.mark.parametrize(("status", "details_key"), DMAP_TERMINAL)
def test_distributed_map_run_without_inline_mode_omits_results(
    result_collection: DistributedMapResultCollectionConfig | None,
    status: OperationStatus,
    details_key: str,
):
    update = _dmap_start_update(
        replace(DMAP_OPTIONS, result_collection=result_collection)
    )

    assert _dmap_terminal_results(status, details_key, update=update) == "absent"


@pytest.mark.parametrize(("status", "details_key"), DMAP_TERMINAL)
def test_distributed_map_terminal_event_without_the_start_update_omits_results(
    status: OperationStatus, details_key: str
):
    operation = _dmap_operation(
        status,
        DistributedMapDetails(
            distributed_map_run_arn=DMAP_RUN_ARN, results=DMAP_RESULTS
        ),
    )

    event = Event.create_event_terminated(_dmap_context(operation))

    assert "Results" not in event.to_dict()[details_key]


@pytest.mark.parametrize(("status", "details_key"), DMAP_TERMINAL)
def test_distributed_map_terminal_event_restores_results_into_the_details(
    status: OperationStatus, details_key: str
):
    operation = _dmap_operation(
        status,
        DistributedMapDetails(
            distributed_map_run_arn=DMAP_RUN_ARN, results=DMAP_RESULTS
        ),
    )
    event = Event.create_event_terminated(
        _dmap_context(operation, _dmap_start_update())
    )

    restored = Event.from_dict(event.to_dict()).get_distributed_map_details()

    assert restored is not None
    assert restored.results == DMAP_RESULTS


# Sample distributed map history events.
FIXTURE_RUN_ARN = (
    "arn:aws:lambda:us-east-1:123123123123:function:fn:$LATEST/durable-execution/"
    "exec1/invoke1/distributed-map-run/fixture-run-failed"
)
FIXTURE_OPTIONS = DistributedMapOptions(
    max_concurrency=5,
    source=DistributedMapSourceConfig.create_inline(["a", "b", "c"]),
    processor=DistributedMapProcessorConfig(function_name="dmap-item-processor"),
)
FIXTURE_STARTED = {
    True: {
        "DistributedMapRunArn": FIXTURE_RUN_ARN,
        "MaxConcurrency": 5,
        "Source": {
            "Type": "INLINE",
            "InlineSourceConfig": {
                "Items": {"Payload": ["a", "b", "c"], "Truncated": False}
            },
        },
        "Processor": {"FunctionName": "dmap-item-processor"},
    },
    False: {
        "DistributedMapRunArn": FIXTURE_RUN_ARN,
        "MaxConcurrency": 5,
        "Source": {
            "Type": "INLINE",
            "InlineSourceConfig": {"Items": {"Truncated": True}},
        },
        "Processor": {"FunctionName": "dmap-item-processor"},
    },
}
FIXTURE_FAILED = {
    True: {
        "DistributedMapRunArn": FIXTURE_RUN_ARN,
        "SourceExhausted": True,
        "Error": {
            "Payload": {"ErrorType": "FAILURE_TOLERANCE_EXCEEDED"},
            "Truncated": False,
        },
        "TotalCount": 3,
        "SuccessCount": 0,
        "FailureCount": 3,
        "ReadCount": 3,
    },
    False: {
        "DistributedMapRunArn": FIXTURE_RUN_ARN,
        "SourceExhausted": True,
        "Error": {"Truncated": True},
        "TotalCount": 3,
        "SuccessCount": 0,
        "FailureCount": 3,
        "ReadCount": 3,
    },
}


@pytest.mark.parametrize("include", [True, False])
def test_distributed_map_events_match_the_run_failed_fixture(include: bool):
    started = _dmap_operation(
        OperationStatus.STARTED,
        DistributedMapDetails(distributed_map_run_arn=FIXTURE_RUN_ARN),
    )
    failed = _dmap_operation(
        OperationStatus.FAILED,
        DistributedMapDetails(
            distributed_map_run_arn=FIXTURE_RUN_ARN,
            source_exhausted=True,
            error=ErrorObject(
                message=None,
                type="FAILURE_TOLERANCE_EXCEEDED",
                data=None,
                stack_trace=None,
            ),
            total_count=3,
            success_count=0,
            failure_count=3,
            read_count=3,
        ),
    )
    update = _dmap_start_update(FIXTURE_OPTIONS)

    started_event = Event.create_event_started(_dmap_context(started, update, include))
    failed_event = Event.create_event_terminated(_dmap_context(failed, update, include))

    started_details = started_event.to_dict()["DistributedMapStartedDetails"]
    failed_details = failed_event.to_dict()["DistributedMapFailedDetails"]
    assert started_details == FIXTURE_STARTED[include]
    assert failed_details == FIXTURE_FAILED[include]
    assert Event.from_dict(started_event.to_dict()) == started_event


def _all_dmap_events() -> list[Event]:
    started = _dmap_operation(
        OperationStatus.STARTED,
        DistributedMapDetails(distributed_map_run_arn=DMAP_RUN_ARN),
    )
    terminal_details = DistributedMapDetails(
        distributed_map_run_arn=DMAP_RUN_ARN,
        source_exhausted=True,
        error=ErrorObject.from_message("boom"),
        total_count=2,
        success_count=1,
        failure_count=1,
        results=DMAP_RESULTS,
    )
    events = [Event.create_event_started(_dmap_context(started, _dmap_start_update()))]
    for status in (
        OperationStatus.SUCCEEDED,
        OperationStatus.FAILED,
        OperationStatus.TIMED_OUT,
        OperationStatus.STOPPED,
    ):
        events.append(
            Event.create_event_terminated(
                _dmap_context(
                    _dmap_operation(status, terminal_details), _dmap_start_update()
                )
            )
        )
    return events


@pytest.mark.parametrize("event", _all_dmap_events(), ids=lambda e: e.event_type)
def test_distributed_map_events_round_trip_through_dict(event: Event):
    assert Event.from_dict(event.to_dict()) == event
    assert Event.from_event_with_id(event, 42) == replace(event, event_id=42)


# endregion distributed_map
