"""Unit tests for checkpoint validator."""

import json

import pytest
from aws_durable_execution_sdk_python.lambda_service import (
    ChainedInvokeOptions,
    DistributedMapOptions,
    DistributedMapProcessorConfig,
    DistributedMapSourceConfig,
    ErrorObject,
    Operation,
    OperationAction,
    OperationStatus,
    OperationType,
    OperationUpdate,
)

from aws_durable_execution_sdk_python_testing.checkpoint.validators.checkpoint import (
    MAX_ERROR_PAYLOAD_SIZE_BYTES,
    CheckpointValidator,
)
from aws_durable_execution_sdk_python_testing.child_dispatcher import (
    MAX_CHAINED_INVOKE_PAYLOAD_BYTES,
    payload_size_bytes,
)
from aws_durable_execution_sdk_python_testing.exceptions import (
    InvalidParameterValueException,
)
from aws_durable_execution_sdk_python_testing.execution import Execution
from aws_durable_execution_sdk_python_testing.model import StartDurableExecutionInput


def _create_test_execution() -> Execution:
    """Create a test execution with basic setup."""
    start_input = StartDurableExecutionInput(
        account_id="123456789012",
        function_name="test-function",
        function_qualifier="$LATEST",
        execution_name="test-execution",
        execution_timeout_seconds=900,
        execution_retention_period_days=7,
        input=json.dumps({"test": "data"}),
        invocation_id="test-invocation-id",
    )
    execution = Execution.new(start_input)
    execution.start()
    return execution


def test_validate_input_empty_updates():
    """Test validation with empty updates list."""
    execution = _create_test_execution()
    CheckpointValidator.validate_input([], execution)


def test_validate_input_single_valid_update():
    """Test validation with single valid update."""
    execution = _create_test_execution()
    updates = [
        OperationUpdate(
            operation_id="test-step-id",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
        )
    ]
    CheckpointValidator.validate_input(updates, execution)


def test_validate_conflicting_execution_update_multiple():
    """Test validation fails with multiple execution updates."""
    execution = _create_test_execution()
    updates = [
        OperationUpdate(
            operation_id="exec-1",
            operation_type=OperationType.EXECUTION,
            action=OperationAction.SUCCEED,
        ),
        OperationUpdate(
            operation_id="exec-2",
            operation_type=OperationType.EXECUTION,
            action=OperationAction.FAIL,
        ),
    ]

    with pytest.raises(
        InvalidParameterValueException,
        match="Cannot checkpoint multiple EXECUTION updates",
    ):
        CheckpointValidator.validate_input(updates, execution)


def test_validate_conflicting_execution_update_not_last():
    """Test validation fails when execution update is not last."""
    execution = _create_test_execution()
    updates = [
        OperationUpdate(
            operation_id="exec-1",
            operation_type=OperationType.EXECUTION,
            action=OperationAction.SUCCEED,
        ),
        OperationUpdate(
            operation_id="step-1",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
        ),
    ]

    with pytest.raises(
        InvalidParameterValueException,
        match="EXECUTION checkpoint must be the last update",
    ):
        CheckpointValidator.validate_input(updates, execution)


def test_validate_execution_update_as_last():
    """Test validation passes when execution update is last."""
    execution = _create_test_execution()
    updates = [
        OperationUpdate(
            operation_id="step-1",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
        ),
        OperationUpdate(
            operation_id="exec-1",
            operation_type=OperationType.EXECUTION,
            action=OperationAction.SUCCEED,
        ),
    ]
    CheckpointValidator.validate_input(updates, execution)


_ERROR_LIMIT_BYTES = 1048576
_STEP_FAIL_ENVELOPE = (
    '{"Id":"step-1","Type":"STEP","Action":"FAIL","Error":{"ErrorMessage":""}}'
)
_ERROR_TOO_LARGE_MESSAGE = (
    f"Error object size must be less than or equal to {_ERROR_LIMIT_BYTES} bytes."
)


def _step_fail(message: str, name: str | None = None) -> OperationUpdate:
    return OperationUpdate(
        operation_id="step-1",
        operation_type=OperationType.STEP,
        action=OperationAction.FAIL,
        name=name,
        error=ErrorObject.from_message(message),
    )


def test_error_size_limit_is_one_mebibyte():
    assert MAX_ERROR_PAYLOAD_SIZE_BYTES == _ERROR_LIMIT_BYTES


def test_validate_payload_sizes_error_at_limit_is_accepted():
    """The whole update, serialized compactly, may be exactly the limit."""
    execution = _create_test_execution()
    message = "x" * (_ERROR_LIMIT_BYTES - len(_STEP_FAIL_ENVELOPE))
    CheckpointValidator.validate_input([_step_fail(message)], execution)


def test_validate_payload_sizes_error_over_limit_is_rejected():
    execution = _create_test_execution()
    message = "x" * (_ERROR_LIMIT_BYTES - len(_STEP_FAIL_ENVELOPE) + 1)
    with pytest.raises(InvalidParameterValueException) as exc_info:
        CheckpointValidator.validate_input([_step_fail(message)], execution)
    assert str(exc_info.value) == _ERROR_TOO_LARGE_MESSAGE


def test_validate_payload_sizes_error_multibyte_at_limit_is_accepted():
    """Non-ASCII is counted as raw UTF-8 bytes, not as escaped characters."""
    execution = _create_test_execution()
    remaining = _ERROR_LIMIT_BYTES - len(_STEP_FAIL_ENVELOPE)
    message = "\u00e9" * (remaining // 2) + "x" * (remaining % 2)
    assert len(message.encode("utf-8")) == remaining
    CheckpointValidator.validate_input([_step_fail(message)], execution)


def test_validate_payload_sizes_error_multibyte_over_limit_is_rejected():
    """A message under the limit in characters is rejected when over it in bytes."""
    execution = _create_test_execution()
    remaining = _ERROR_LIMIT_BYTES - len(_STEP_FAIL_ENVELOPE)
    message = "\u00e9" * (remaining // 2 + 1)
    assert len(message) < remaining
    with pytest.raises(InvalidParameterValueException) as exc_info:
        CheckpointValidator.validate_input([_step_fail(message)], execution)
    assert str(exc_info.value) == _ERROR_TOO_LARGE_MESSAGE


def test_validate_payload_sizes_error_unpaired_surrogate_is_accepted():
    """A lone surrogate counts as one byte instead of failing to encode."""
    execution = _create_test_execution()
    CheckpointValidator.validate_input([_step_fail("No such file: \udcff")], execution)
    assert payload_size_bytes("\udcff") == 1


def test_validate_payload_sizes_error_counts_whole_update():
    """Fields outside the Error object count toward the limit."""
    execution = _create_test_execution()
    name_field = ',"Name":""'
    name = "n" * (_ERROR_LIMIT_BYTES - len(_STEP_FAIL_ENVELOPE))
    with pytest.raises(InvalidParameterValueException) as exc_info:
        CheckpointValidator.validate_input([_step_fail("", name=name)], execution)
    assert str(exc_info.value) == _ERROR_TOO_LARGE_MESSAGE

    within = name[: -len(name_field)]
    CheckpointValidator.validate_input(
        [_step_fail("", name=within)], _create_test_execution()
    )


@pytest.mark.parametrize(
    ("operation_type", "action"),
    [
        (OperationType.STEP, OperationAction.RETRY),
        (OperationType.CONTEXT, OperationAction.FAIL),
        (OperationType.WAIT, OperationAction.CANCEL),
        (OperationType.CALLBACK, OperationAction.START),
        (OperationType.CHAINED_INVOKE, OperationAction.START),
        (OperationType.EXECUTION, OperationAction.FAIL),
    ],
)
def test_validate_payload_sizes_error_limit_applies_to_every_type(
    operation_type, action
):
    execution = _create_test_execution()
    update = OperationUpdate(
        operation_id="op-1",
        operation_type=operation_type,
        action=action,
        error=ErrorObject.from_message("x" * _ERROR_LIMIT_BYTES),
    )
    with pytest.raises(InvalidParameterValueException) as exc_info:
        CheckpointValidator.validate_input([update], execution)
    assert str(exc_info.value) == _ERROR_TOO_LARGE_MESSAGE


def test_validate_payload_sizes_error_within_limit():
    """Test validation passes when error payload is within limit."""
    execution = _create_test_execution()

    small_error = ErrorObject(
        message="Small error", type="TestError", data=None, stack_trace=None
    )
    updates = [
        OperationUpdate(
            operation_id="step-1",
            operation_type=OperationType.STEP,
            action=OperationAction.FAIL,
            error=small_error,
        )
    ]
    CheckpointValidator.validate_input(updates, execution)


def _chained_invoke_start(payload: str) -> OperationUpdate:
    return OperationUpdate(
        operation_id="invoke-1",
        operation_type=OperationType.CHAINED_INVOKE,
        action=OperationAction.START,
        payload=payload,
        chained_invoke_options=ChainedInvokeOptions(
            function_name="child", tenant_id=None
        ),
    )


def test_chained_invoke_input_at_the_limit_is_accepted():
    execution = _create_test_execution()
    CheckpointValidator.validate_input(
        [_chained_invoke_start("x" * MAX_CHAINED_INVOKE_PAYLOAD_BYTES)], execution
    )


def test_chained_invoke_input_over_the_limit_is_rejected():
    """The input limit counts UTF-8 bytes, so a multi-byte payload trips it sooner."""
    execution = _create_test_execution()
    over_by_chars = "x" * (MAX_CHAINED_INVOKE_PAYLOAD_BYTES + 1)
    over_by_bytes = "\u00e9" * (MAX_CHAINED_INVOKE_PAYLOAD_BYTES // 2 + 1)
    for payload in (over_by_chars, over_by_bytes):
        with pytest.raises(InvalidParameterValueException) as exc_info:
            CheckpointValidator.validate_input(
                [_chained_invoke_start(payload)], execution
            )
        assert str(exc_info.value) == (
            "CHAINED_INVOKE input payload size must be less than or equal to "
            "1048576 bytes."
        )


def _execution_succeed(payload: str) -> OperationUpdate:
    return OperationUpdate(
        operation_id="exec-1",
        operation_type=OperationType.EXECUTION,
        action=OperationAction.SUCCEED,
        payload=payload,
    )


def test_child_execution_output_over_the_limit_is_rejected():
    """A child of a chained invoke returns at most 1 MiB to its parent."""
    execution = _create_test_execution()
    execution.parent_execution_arn = "parent-arn"
    with pytest.raises(InvalidParameterValueException) as exc_info:
        CheckpointValidator.validate_input(
            [_execution_succeed("x" * (MAX_CHAINED_INVOKE_PAYLOAD_BYTES + 1))],
            execution,
        )
    assert str(exc_info.value) == (
        "Execution output payload size must be less than or equal to 1048576 bytes."
    )


def test_top_level_execution_output_is_not_bound_by_the_chained_invoke_limit():
    execution = _create_test_execution()
    CheckpointValidator.validate_input(
        [_execution_succeed("x" * (MAX_CHAINED_INVOKE_PAYLOAD_BYTES + 1))], execution
    )


def test_validate_duplicate_operation_ids():
    """Test validation allows duplicate operation IDs in same batch.

    With background batching, the SDK can send multiple updates for the same
    operation in a single batch (e.g., START followed by SUCCEED). This is
    valid behavior and should be allowed.
    """
    execution = _create_test_execution()
    updates = [
        OperationUpdate(
            operation_id="duplicate-id",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
        ),
        OperationUpdate(
            operation_id="duplicate-id",
            operation_type=OperationType.STEP,
            action=OperationAction.SUCCEED,
        ),
    ]

    # Should not raise - duplicate operation IDs are allowed in batches
    CheckpointValidator.validate_input(updates, execution)


def test_validate_valid_parent_id_in_execution():
    """Test validation passes with valid parent ID from execution."""
    execution = _create_test_execution()

    context_op = Operation(
        operation_id="context-1",
        operation_type=OperationType.CONTEXT,
        status=OperationStatus.STARTED,
    )
    execution.operations.append(context_op)

    updates = [
        OperationUpdate(
            operation_id="step-1",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
            parent_id="context-1",
        )
    ]
    CheckpointValidator.validate_input(updates, execution)


def test_validate_valid_parent_id_in_updates():
    """Test validation passes with valid parent ID from updates."""
    execution = _create_test_execution()
    updates = [
        OperationUpdate(
            operation_id="context-1",
            operation_type=OperationType.CONTEXT,
            action=OperationAction.START,
        ),
        OperationUpdate(
            operation_id="step-1",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
            parent_id="context-1",
        ),
    ]
    CheckpointValidator.validate_input(updates, execution)


def test_validate_invalid_parent_id_wrong_type():
    """Test validation fails with parent ID of wrong operation type."""
    execution = _create_test_execution()

    step_op = Operation(
        operation_id="step-parent",
        operation_type=OperationType.STEP,
        status=OperationStatus.STARTED,
    )
    execution.operations.append(step_op)

    updates = [
        OperationUpdate(
            operation_id="step-1",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
            parent_id="step-parent",
        )
    ]

    with pytest.raises(
        InvalidParameterValueException, match="Invalid parent operation id"
    ):
        CheckpointValidator.validate_input(updates, execution)


def test_validate_invalid_parent_id_not_found():
    """Test validation fails with parent ID that doesn't exist."""
    execution = _create_test_execution()
    updates = [
        OperationUpdate(
            operation_id="step-1",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
            parent_id="non-existent-parent",
        )
    ]

    with pytest.raises(
        InvalidParameterValueException, match="Invalid parent operation id"
    ):
        CheckpointValidator.validate_input(updates, execution)


def test_validate_no_parent_id():
    """Test validation passes with no parent ID."""
    execution = _create_test_execution()
    updates = [
        OperationUpdate(
            operation_id="step-1",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
            parent_id=None,
        )
    ]
    CheckpointValidator.validate_input(updates, execution)


def test_validate_operation_status_transition_step():
    """Test validation calls step validator for STEP operations."""
    execution = _create_test_execution()

    step_op = Operation(
        operation_id="step-1",
        operation_type=OperationType.STEP,
        status=OperationStatus.READY,
    )
    execution.operations.append(step_op)

    updates = [
        OperationUpdate(
            operation_id="step-1",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
        )
    ]
    CheckpointValidator.validate_input(updates, execution)


def test_validate_operation_status_transition_context():
    """Test validation calls context validator for CONTEXT operations."""
    execution = _create_test_execution()

    context_op = Operation(
        operation_id="context-1",
        operation_type=OperationType.CONTEXT,
        status=OperationStatus.STARTED,
    )
    execution.operations.append(context_op)

    updates = [
        OperationUpdate(
            operation_id="context-1",
            operation_type=OperationType.CONTEXT,
            action=OperationAction.SUCCEED,
        )
    ]
    CheckpointValidator.validate_input(updates, execution)


def test_validate_operation_status_transition_wait():
    """Test validation calls wait validator for WAIT operations."""
    execution = _create_test_execution()

    wait_op = Operation(
        operation_id="wait-1",
        operation_type=OperationType.WAIT,
        status=OperationStatus.STARTED,
    )
    execution.operations.append(wait_op)

    updates = [
        OperationUpdate(
            operation_id="wait-1",
            operation_type=OperationType.WAIT,
            action=OperationAction.CANCEL,
        )
    ]
    CheckpointValidator.validate_input(updates, execution)


def test_validate_operation_status_transition_invoke():
    """Test validation calls invoke validator for INVOKE operations."""
    execution = _create_test_execution()

    invoke_op = Operation(
        operation_id="invoke-1",
        operation_type=OperationType.CHAINED_INVOKE,
        status=OperationStatus.STARTED,
    )
    execution.operations.append(invoke_op)

    updates = [
        OperationUpdate(
            operation_id="invoke-1",
            operation_type=OperationType.CHAINED_INVOKE,
            action=OperationAction.CANCEL,
        )
    ]
    with pytest.raises(InvalidParameterValueException):
        CheckpointValidator.validate_input(updates, execution)


def test_validate_operation_status_transition_execution():
    """Test validation calls execution validator for EXECUTION operations."""
    execution = _create_test_execution()
    updates = [
        OperationUpdate(
            operation_id="exec-1",
            operation_type=OperationType.EXECUTION,
            action=OperationAction.SUCCEED,
        )
    ]
    CheckpointValidator.validate_input(updates, execution)


def test_validate_inconsistent_operation_type():
    """Test validation fails when operation type is inconsistent."""
    execution = _create_test_execution()

    # Add existing operation
    step_op = Operation(
        operation_id="op-1",
        operation_type=OperationType.STEP,
        status=OperationStatus.STARTED,
    )
    execution.operations.append(step_op)

    # Try to update with different type
    updates = [
        OperationUpdate(
            operation_id="op-1",
            operation_type=OperationType.CONTEXT,
            action=OperationAction.SUCCEED,
        )
    ]

    with pytest.raises(
        InvalidParameterValueException, match="Inconsistent operation type"
    ):
        CheckpointValidator.validate_input(updates, execution)


def test_validate_inconsistent_operation_subtype():
    """Test validation fails when operation subtype is inconsistent."""
    execution = _create_test_execution()

    # Add existing operation with subtype
    from aws_durable_execution_sdk_python.lambda_service import OperationSubType

    context_op = Operation(
        operation_id="op-1",
        operation_type=OperationType.CONTEXT,
        status=OperationStatus.STARTED,
        sub_type=OperationSubType.PARALLEL,
    )
    execution.operations.append(context_op)

    # Try to update with different subtype
    updates = [
        OperationUpdate(
            operation_id="op-1",
            operation_type=OperationType.CONTEXT,
            action=OperationAction.SUCCEED,
            sub_type=OperationSubType.MAP,
        )
    ]

    with pytest.raises(
        InvalidParameterValueException, match="Inconsistent operation subtype"
    ):
        CheckpointValidator.validate_input(updates, execution)


def test_validate_inconsistent_operation_name():
    """Test validation fails when operation name is inconsistent."""
    execution = _create_test_execution()

    # Add existing operation with name
    step_op = Operation(
        operation_id="op-1",
        operation_type=OperationType.STEP,
        status=OperationStatus.STARTED,
        name="original_name",
    )
    execution.operations.append(step_op)

    # Try to update with different name
    updates = [
        OperationUpdate(
            operation_id="op-1",
            operation_type=OperationType.STEP,
            action=OperationAction.SUCCEED,
            name="different_name",
        )
    ]

    with pytest.raises(
        InvalidParameterValueException, match="Inconsistent operation name"
    ):
        CheckpointValidator.validate_input(updates, execution)


def test_validate_inconsistent_parent_operation_id():
    """Test validation fails when parent operation ID is inconsistent."""
    execution = _create_test_execution()

    # Add TWO context operations
    context_op1 = Operation(
        operation_id="context-1",
        operation_type=OperationType.CONTEXT,
        status=OperationStatus.STARTED,
    )
    execution.operations.append(context_op1)

    context_op2 = Operation(
        operation_id="context-2",
        operation_type=OperationType.CONTEXT,
        status=OperationStatus.STARTED,
    )
    execution.operations.append(context_op2)

    # Add existing step with parent context-1
    step_op = Operation(
        operation_id="step-1",
        operation_type=OperationType.STEP,
        status=OperationStatus.STARTED,
        parent_id="context-1",
    )
    execution.operations.append(step_op)

    # Try to update with different parent context-2 (which exists, so passes parent validation)
    updates = [
        OperationUpdate(
            operation_id="step-1",
            operation_type=OperationType.STEP,
            action=OperationAction.SUCCEED,
            parent_id="context-2",
        )
    ]

    with pytest.raises(
        InvalidParameterValueException, match="Inconsistent parent operation id"
    ):
        CheckpointValidator.validate_input(updates, execution)


def test_validate_invalid_duplicate_wait_operations():
    """Test validation fails with duplicate WAIT operations."""
    execution = _create_test_execution()

    # WAIT operations cannot have duplicate updates in same batch
    updates = [
        OperationUpdate(
            operation_id="wait-1",
            operation_type=OperationType.WAIT,
            action=OperationAction.START,
        ),
        OperationUpdate(
            operation_id="wait-1",
            operation_type=OperationType.WAIT,
            action=OperationAction.CANCEL,
        ),
    ]

    with pytest.raises(
        InvalidParameterValueException,
        match="Cannot checkpoint multiple operations with the same ID",
    ):
        CheckpointValidator.validate_input(updates, execution)


def test_validate_invalid_duplicate_callback_operations():
    """Test validation fails with duplicate CALLBACK operations."""
    execution = _create_test_execution()

    # CALLBACK operations cannot have duplicate updates in same batch
    updates = [
        OperationUpdate(
            operation_id="callback-1",
            operation_type=OperationType.CALLBACK,
            action=OperationAction.START,
        ),
        OperationUpdate(
            operation_id="callback-1",
            operation_type=OperationType.CALLBACK,
            action=OperationAction.SUCCEED,
        ),
    ]

    with pytest.raises(
        InvalidParameterValueException,
        match="Cannot checkpoint multiple operations with the same ID",
    ):
        CheckpointValidator.validate_input(updates, execution)


def test_validate_invalid_duplicate_invoke_operations():
    """Test validation fails with duplicate CHAINED_INVOKE operations."""
    execution = _create_test_execution()

    # CHAINED_INVOKE operations cannot have duplicate updates in same batch
    updates = [
        OperationUpdate(
            operation_id="invoke-1",
            operation_type=OperationType.CHAINED_INVOKE,
            action=OperationAction.START,
        ),
        OperationUpdate(
            operation_id="invoke-1",
            operation_type=OperationType.CHAINED_INVOKE,
            action=OperationAction.SUCCEED,
        ),
    ]

    with pytest.raises(
        InvalidParameterValueException,
        match="Cannot checkpoint multiple operations with the same ID",
    ):
        CheckpointValidator.validate_input(updates, execution)


def test_validate_invalid_duplicate_execution_operations():
    """Test validation fails with duplicate EXECUTION operations."""
    execution = _create_test_execution()

    # EXECUTION operations cannot have duplicate updates in same batch
    # (though this is also caught by _validate_conflicting_execution_update)
    updates = [
        OperationUpdate(
            operation_id="exec-1",
            operation_type=OperationType.EXECUTION,
            action=OperationAction.SUCCEED,
        ),
        OperationUpdate(
            operation_id="exec-1",
            operation_type=OperationType.EXECUTION,
            action=OperationAction.SUCCEED,
        ),
    ]

    with pytest.raises(InvalidParameterValueException):
        CheckpointValidator.validate_input(updates, execution)


def test_validate_duplicate_context_start_then_succeed():
    """Test validation allows CONTEXT START followed by SUCCEED."""
    execution = _create_test_execution()

    # CONTEXT operations can have START + non-START in same batch
    updates = [
        OperationUpdate(
            operation_id="context-1",
            operation_type=OperationType.CONTEXT,
            action=OperationAction.START,
        ),
        OperationUpdate(
            operation_id="context-1",
            operation_type=OperationType.CONTEXT,
            action=OperationAction.SUCCEED,
        ),
    ]

    # Should not raise
    CheckpointValidator.validate_input(updates, execution)


def test_validate_invalid_duplicate_context_non_start():
    """Test validation fails with duplicate CONTEXT non-START operations."""
    execution = _create_test_execution()

    # CONTEXT operations cannot have duplicate non-START updates
    updates = [
        OperationUpdate(
            operation_id="context-1",
            operation_type=OperationType.CONTEXT,
            action=OperationAction.SUCCEED,
        ),
        OperationUpdate(
            operation_id="context-1",
            operation_type=OperationType.CONTEXT,
            action=OperationAction.SUCCEED,
        ),
    ]

    with pytest.raises(
        InvalidParameterValueException,
        match="Cannot checkpoint multiple operations with the same ID",
    ):
        CheckpointValidator.validate_input(updates, execution)


def test_validate_invalid_duplicate_step_non_start():
    """Test validation fails with duplicate STEP non-START operations."""
    execution = _create_test_execution()

    # STEP operations cannot have duplicate non-START updates
    updates = [
        OperationUpdate(
            operation_id="step-1",
            operation_type=OperationType.STEP,
            action=OperationAction.SUCCEED,
        ),
        OperationUpdate(
            operation_id="step-1",
            operation_type=OperationType.STEP,
            action=OperationAction.SUCCEED,
        ),
    ]

    with pytest.raises(
        InvalidParameterValueException,
        match="Cannot checkpoint multiple operations with the same ID",
    ):
        CheckpointValidator.validate_input(updates, execution)


def _distributed_map_start(
    operation_id: str = "map-1",
    error: ErrorObject | None = None,
) -> OperationUpdate:
    return OperationUpdate(
        operation_id=operation_id,
        operation_type=OperationType.DISTRIBUTED_MAP,
        action=OperationAction.START,
        error=error,
        distributed_map_options=DistributedMapOptions(
            max_concurrency=2,
            source=DistributedMapSourceConfig.create_inline(['"a"']),
            processor=DistributedMapProcessorConfig(function_name="proc"),
        ),
    )


def test_validate_distributed_map_start_accepted():
    CheckpointValidator.validate_input(
        [_distributed_map_start()], _create_test_execution()
    )


def test_distributed_map_field_rules_apply_only_to_distributed_map_updates():
    update = OperationUpdate(
        operation_id="step-1",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
        distributed_map_options=DistributedMapOptions(
            max_concurrency=2,
            source=DistributedMapSourceConfig.create_inline(["x" * 1_048_577]),
            processor=DistributedMapProcessorConfig(function_name="proc"),
        ),
    )
    CheckpointValidator.validate_input([update], _create_test_execution())


def test_distributed_map_twice_in_one_request_rejected():
    updates = [_distributed_map_start(), _distributed_map_start()]
    with pytest.raises(
        InvalidParameterValueException,
        match="Cannot checkpoint multiple operations with the same ID",
    ):
        CheckpointValidator.validate_input(updates, _create_test_execution())


def test_distributed_map_error_bounds_the_whole_update():
    update = _distributed_map_start(
        error=ErrorObject(
            message="x" * MAX_ERROR_PAYLOAD_SIZE_BYTES,
            type="TestError",
            data=None,
            stack_trace=None,
        )
    )
    with pytest.raises(InvalidParameterValueException) as exc:
        CheckpointValidator.validate_input([update], _create_test_execution())
    assert exc.value.message == (
        "Error object size must be less than or equal to 1048576 bytes."
    )
