"""Main checkpoint input validator."""

from __future__ import annotations

import json
import re
from typing import TYPE_CHECKING, ClassVar

from aws_durable_execution_sdk_python.lambda_service import (
    OperationAction,
    OperationType,
    OperationUpdate,
)

from aws_durable_execution_sdk_python_testing.checkpoint.validators.operations.callback import (
    CallbackOperationValidator,
    VALID_ACTIONS_FOR_CALLBACK,
)
from aws_durable_execution_sdk_python_testing.checkpoint.validators.operations.context import (
    ContextOperationValidator,
    VALID_ACTIONS_FOR_CONTEXT,
)
from aws_durable_execution_sdk_python_testing.checkpoint.validators.operations.execution import (
    ExecutionOperationValidator,
    VALID_ACTIONS_FOR_EXECUTION,
)
from aws_durable_execution_sdk_python_testing.checkpoint.validators.operations.invoke import (
    ChainedInvokeOperationValidator,
    VALID_ACTIONS_FOR_INVOKE,
)
from aws_durable_execution_sdk_python_testing.checkpoint.validators.operations.step import (
    StepOperationValidator,
    VALID_ACTIONS_FOR_STEP,
)
from aws_durable_execution_sdk_python_testing.checkpoint.validators.operations.wait import (
    WaitOperationValidator,
    VALID_ACTIONS_FOR_WAIT,
)
from aws_durable_execution_sdk_python_testing.child_dispatcher import (
    CHAINED_INVOKE_INPUT_TOO_LARGE_MESSAGE,
    CHILD_EXECUTION_OUTPUT_TOO_LARGE_MESSAGE,
    MAX_CHAINED_INVOKE_PAYLOAD_BYTES,
    payload_size_bytes,
)
from aws_durable_execution_sdk_python_testing.exceptions import (
    InvalidParameterValueException,
    ValidationException,
)


if TYPE_CHECKING:
    from collections.abc import MutableMapping

    from aws_durable_execution_sdk_python_testing.execution import Execution

MAX_ERROR_PAYLOAD_SIZE_BYTES = 1048576
MAX_SUB_TYPE_LENGTH = 32
SUB_TYPE_PATTERN = r"[a-zA-Z0-9-_]+"


class CheckpointValidator:
    """Validates checkpoint input based on current state."""

    _VALID_ACTIONS_BY_OPERATION_TYPE: ClassVar[
        dict[OperationType, frozenset[OperationAction]]
    ] = {
        OperationType.STEP: VALID_ACTIONS_FOR_STEP,
        OperationType.CONTEXT: VALID_ACTIONS_FOR_CONTEXT,
        OperationType.WAIT: VALID_ACTIONS_FOR_WAIT,
        OperationType.CALLBACK: VALID_ACTIONS_FOR_CALLBACK,
        OperationType.CHAINED_INVOKE: VALID_ACTIONS_FOR_INVOKE,
        OperationType.EXECUTION: VALID_ACTIONS_FOR_EXECUTION,
    }

    @staticmethod
    def validate_input(updates: list[OperationUpdate], execution: Execution) -> None:
        """Perform validation on the given input based on the current state."""
        if not updates:
            return

        CheckpointValidator._validate_sub_types(updates)
        CheckpointValidator._validate_conflicting_execution_update(updates)
        CheckpointValidator._validate_parent_id_and_duplicate_id(updates, execution)

        for update in updates:
            CheckpointValidator._validate_operation_update(update, execution)

    @staticmethod
    def _validate_sub_types(updates: list[OperationUpdate]) -> None:
        errors = []
        for index, update in enumerate(updates, start=1):
            value = update.sub_type
            if value is None:
                continue
            if not value:
                constraint = "have length greater than or equal to 1"
            elif len(value) > MAX_SUB_TYPE_LENGTH:
                constraint = f"have length less than or equal to {MAX_SUB_TYPE_LENGTH}"
            elif not re.fullmatch(SUB_TYPE_PATTERN, value):
                constraint = f"satisfy regular expression pattern: {SUB_TYPE_PATTERN}"
            else:
                continue
            errors.append(
                f"Value '{value}' at 'updates.{index}.member.subType' failed to "
                f"satisfy constraint: Member must {constraint}"
            )
        if errors:
            plural = "s" if len(errors) > 1 else ""
            message = f"{len(errors)} validation error{plural} detected: " + "; ".join(
                errors
            )
            raise ValidationException(message)

    @staticmethod
    def _validate_conflicting_execution_update(updates: list[OperationUpdate]) -> None:
        """Validate that there are no conflicting execution updates."""
        execution_updates = [
            update
            for update in updates
            if update.operation_type == OperationType.EXECUTION
        ]

        if len(execution_updates) > 1:
            msg_multiple_exec: str = "Cannot checkpoint multiple EXECUTION updates."

            raise InvalidParameterValueException(msg_multiple_exec)

        if execution_updates and updates[-1].operation_type != OperationType.EXECUTION:
            msg_exec_last: str = "EXECUTION checkpoint must be the last update."

            raise InvalidParameterValueException(msg_exec_last)

    @staticmethod
    def _validate_operation_update(
        update: OperationUpdate, execution: Execution
    ) -> None:
        """Validate a single operation update."""
        CheckpointValidator._validate_inconsistent_operation_metadata(update, execution)
        CheckpointValidator._validate_payload_sizes(update, execution)
        CheckpointValidator._validate_valid_action_for_type(
            update.operation_type, update.action
        )
        CheckpointValidator._validate_operation_status_transition(update, execution)

    @staticmethod
    def _validate_payload_sizes(update: OperationUpdate, execution: Execution) -> None:
        """Validate that operation payload sizes are not too large.

        Besides the error-object bound, two chained-invoke bounds apply:
        the input a parent sends to a target, and the result a child
        execution returns to its parent, are each capped at 1 MiB.
        """
        if update.error is not None:
            payload = json.dumps(
                update.to_dict(), separators=(",", ":"), ensure_ascii=False
            )
            if payload_size_bytes(payload) > MAX_ERROR_PAYLOAD_SIZE_BYTES:
                msg: str = f"Error object size must be less than or equal to {MAX_ERROR_PAYLOAD_SIZE_BYTES} bytes."
                raise InvalidParameterValueException(msg)
        if update.payload is None:
            return
        if (
            update.operation_type == OperationType.CHAINED_INVOKE
            and payload_size_bytes(update.payload) > MAX_CHAINED_INVOKE_PAYLOAD_BYTES
        ):
            raise InvalidParameterValueException(CHAINED_INVOKE_INPUT_TOO_LARGE_MESSAGE)
        if (
            update.operation_type == OperationType.EXECUTION
            and execution.parent_execution_arn is not None
            and payload_size_bytes(update.payload) > MAX_CHAINED_INVOKE_PAYLOAD_BYTES
        ):
            raise InvalidParameterValueException(
                CHILD_EXECUTION_OUTPUT_TOO_LARGE_MESSAGE
            )

    @staticmethod
    def _validate_valid_action_for_type(
        operation_type: OperationType, action: OperationAction
    ) -> None:
        """Reject the checkpoint if the action is not valid for the type."""
        valid_actions: frozenset[OperationAction] | None = (
            CheckpointValidator._VALID_ACTIONS_BY_OPERATION_TYPE.get(operation_type)
        )
        if valid_actions is None:
            msg_unknown_op: str = "Unknown operation type."
            raise InvalidParameterValueException(msg_unknown_op)
        if action not in valid_actions:
            msg_invalid_action: str = "Invalid action for the given operation type."
            raise InvalidParameterValueException(msg_invalid_action)

    @staticmethod
    def _validate_operation_status_transition(
        update: OperationUpdate, execution: Execution
    ) -> None:
        """Validate that the operation status transition is valid."""
        current_state = None
        for operation in execution.operations:
            if operation.operation_id == update.operation_id:
                current_state = operation
                break

        match update.operation_type:
            case OperationType.STEP:
                StepOperationValidator.validate(current_state, update)
            case OperationType.CONTEXT:
                ContextOperationValidator.validate(current_state, update)
            case OperationType.WAIT:
                WaitOperationValidator.validate(current_state, update)
            case OperationType.CALLBACK:
                CallbackOperationValidator.validate(current_state, update)
            case OperationType.CHAINED_INVOKE:
                ChainedInvokeOperationValidator.validate(
                    current_state, update, execution
                )
            case OperationType.EXECUTION:
                ExecutionOperationValidator.validate(update)
            case _:  # pragma: no cover
                msg: str = "Invalid operation type."

                raise InvalidParameterValueException(msg)

    @staticmethod
    def _validate_inconsistent_operation_metadata(
        update: OperationUpdate, execution: Execution
    ) -> None:
        """Validate that operation metadata is consistent with existing operation."""
        current_state = None
        for operation in execution.operations:
            if operation.operation_id == update.operation_id:
                current_state = operation
                break

        if current_state is not None:
            if (
                update.operation_type is not None
                and update.operation_type != current_state.operation_type
            ):
                msg: str = "Inconsistent operation type."
                raise InvalidParameterValueException(msg)

            if (
                update.sub_type is not None
                and update.sub_type != current_state.sub_type
            ):
                msg_subtype: str = "Inconsistent operation subtype."
                raise InvalidParameterValueException(msg_subtype)

            if update.name is not None and update.name != current_state.name:
                msg_name: str = "Inconsistent operation name."
                raise InvalidParameterValueException(msg_name)

            if (
                update.parent_id is not None
                and update.parent_id != current_state.parent_id
            ):
                msg_parent: str = "Inconsistent parent operation id."
                raise InvalidParameterValueException(msg_parent)

    @staticmethod
    def _validate_parent_id_and_duplicate_id(
        updates: list[OperationUpdate], execution: Execution
    ) -> None:
        """Validate parent IDs and check for duplicate operation IDs.

        Validate that any provided parentId is valid, and also validate no duplicate operation is being
        updated at the same time (unless it is a STEP/CONTEXT starting + performing one more non-START action).
        """
        operations_started: MutableMapping[str, OperationUpdate] = {}
        last_updates_seen: MutableMapping[str, OperationUpdate] = {}

        for update in updates:
            if CheckpointValidator._is_invalid_duplicate_update(
                update, last_updates_seen
            ):
                msg_duplicate: str = (
                    "Cannot checkpoint multiple operations with the same ID."
                )
                raise InvalidParameterValueException(msg_duplicate)

            if not CheckpointValidator._is_valid_parent_for_update(
                execution, update, operations_started
            ):
                msg_parent: str = "Invalid parent operation id."
                raise InvalidParameterValueException(msg_parent)

            if update.action == OperationAction.START:
                operations_started[update.operation_id] = update

            last_updates_seen[update.operation_id] = update

    @staticmethod
    def _is_invalid_duplicate_update(
        update: OperationUpdate, last_updates_seen: MutableMapping[str, OperationUpdate]
    ) -> bool:
        """Check if this is an invalid duplicate update."""
        last_update = last_updates_seen.get(update.operation_id)
        if last_update is None:
            return False

        if last_update.operation_type in (OperationType.STEP, OperationType.CONTEXT):
            # Allow duplicate for STEP/CONTEXT if last was START and current is not START
            allow_duplicate = (
                last_update.action == OperationAction.START
                and update.action != OperationAction.START
            )
            return not allow_duplicate

        return True

    @staticmethod
    def _is_valid_parent_for_update(
        execution: Execution,
        update: OperationUpdate,
        operations_started: MutableMapping[str, OperationUpdate],
    ) -> bool:
        """Check if the parent ID is valid for the update."""
        parent_id = update.parent_id

        if parent_id is None:
            return True

        # Check if parent is in operations started in this batch
        if parent_id in operations_started:
            parent_update = operations_started[parent_id]
            return parent_update.operation_type == OperationType.CONTEXT

        # Check if parent exists in current execution state
        for operation in execution.operations:
            if operation.operation_id == parent_id:
                return operation.operation_type == OperationType.CONTEXT

        return False
