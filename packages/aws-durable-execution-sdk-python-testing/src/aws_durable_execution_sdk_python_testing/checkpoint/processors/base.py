"""Base processor class for operation transformations."""

from __future__ import annotations

import datetime
from datetime import timedelta
from typing import TYPE_CHECKING

from aws_durable_execution_sdk_python.lambda_service import (
    CallbackDetails,
    ChainedInvokeDetails,
    ContextDetails,
    ExecutionDetails,
    Operation,
    OperationAction,
    OperationStatus,
    OperationType,
    OperationUpdate,
    StepDetails,
    WaitDetails,
)


if TYPE_CHECKING:
    from aws_durable_execution_sdk_python_testing.observer import ExecutionNotifier


class OperationProcessor:
    """Base class for processing OperationUpdate to Operation transformations."""

    def process(
        self,
        update: OperationUpdate,
        current_op: Operation | None,
        notifier: ExecutionNotifier,
        execution_arn: str,
        now: datetime.datetime,
    ) -> Operation | None:
        """Process an operation update and return the transformed operation.

        ``now`` is the checkpoint's single source of "now", resolved from
        the execution's clock so timestamps advance with modeled time
        under a skip clock and match wall-clock under a real clock.
        """
        raise NotImplementedError

    def stored_update(
        self,
        update: OperationUpdate,
        current_op: Operation | None,  # noqa: ARG002
        updated_op: Operation,  # noqa: ARG002
    ) -> OperationUpdate:
        """The update to keep in the execution's record for history.

        Most processors keep the update as sent. A processor overrides
        this when the service keeps less than it was sent.
        """
        return update

    def _get_start_time(
        self, current_operation: Operation | None, now: datetime.datetime
    ) -> datetime.datetime | None:
        start_time: datetime.datetime | None = (
            current_operation.start_timestamp if current_operation else now
        )
        return start_time

    def _get_end_time(
        self,
        current_operation: Operation | None,
        status: OperationStatus,
        now: datetime.datetime,
    ) -> datetime.datetime | None:
        """Get end timestamp for operation based on current state and status."""
        if current_operation and current_operation.end_timestamp:
            return current_operation.end_timestamp
        if status in {
            OperationStatus.SUCCEEDED,
            OperationStatus.FAILED,
            OperationStatus.CANCELLED,
            OperationStatus.TIMED_OUT,
            OperationStatus.STOPPED,
        }:
            return now
        return None

    def _create_execution_details(
        self, update: OperationUpdate
    ) -> ExecutionDetails | None:
        """Create ExecutionDetails from OperationUpdate."""
        return (
            ExecutionDetails(input_payload=update.payload)
            if update.operation_type == OperationType.EXECUTION
            else None
        )

    def _create_context_details(self, update: OperationUpdate) -> ContextDetails | None:
        """Create ContextDetails from OperationUpdate.

        Only the update that closes a context decides whether its children
        are kept, and only by asking for it explicitly. START decides nothing.
        """
        return (
            ContextDetails(
                result=update.payload,
                error=update.error,
                replay_children=update.action is not OperationAction.START
                and update.context_options is not None
                and update.context_options.replay_children is True,
            )
            if update.operation_type == OperationType.CONTEXT
            else None
        )

    def _create_step_details(
        self,
        update: OperationUpdate,
        current_operation: Operation | None = None,
    ) -> StepDetails | None:
        """Create StepDetails from OperationUpdate.

        Automatically increments attempt count for RETRY, SUCCEED, and FAIL actions.
        """

        attempt: int = 0
        next_attempt_timestamp: datetime.datetime | None = None

        if update.operation_type is OperationType.STEP:
            if current_operation and current_operation.step_details:
                attempt = current_operation.step_details.attempt
                next_attempt_timestamp = (
                    current_operation.step_details.next_attempt_timestamp
                )
            # Increment attempt for RETRY, SUCCEED, and FAIL actions
            if update.action in {
                OperationAction.RETRY,
                OperationAction.SUCCEED,
                OperationAction.FAIL,
            }:
                attempt += 1
            return StepDetails(
                attempt=attempt,
                next_attempt_timestamp=next_attempt_timestamp,
                result=update.payload,
                error=update.error,
            )

        return None

    def _create_callback_details(
        self, update: OperationUpdate
    ) -> CallbackDetails | None:
        """Create CallbackDetails from OperationUpdate."""
        return (
            CallbackDetails(
                callback_id="placeholder", result=update.payload, error=update.error
            )
            if update.operation_type == OperationType.CALLBACK
            else None
        )

    def _create_invoke_details(
        self, update: OperationUpdate
    ) -> ChainedInvokeDetails | None:
        """Create ChainedInvokeDetails from OperationUpdate."""
        if (
            update.operation_type == OperationType.CHAINED_INVOKE
            and update.chained_invoke_options
        ):
            return ChainedInvokeDetails(result=update.payload, error=update.error)
        return None

    def _translate_update_to_operation(
        self,
        update: OperationUpdate,
        current_operation: Operation | None,
        status: OperationStatus,
        now: datetime.datetime,
    ) -> Operation:
        """Transform OperationUpdate to Operation, always creating new Operation.

        The first update that creates an operation fixes its ID, type,
        subtype, name, parent and start time. A later update changes none
        of them, whatever identity it carries.
        """
        identity: Operation | OperationUpdate = current_operation or update
        start_time: datetime.datetime | None = self._get_start_time(
            current_operation, now
        )
        end_time: datetime.datetime | None = self._get_end_time(
            current_operation, status, now
        )

        execution_details = self._create_execution_details(update)
        context_details = self._create_context_details(update)
        step_details = self._create_step_details(update, current_operation)
        callback_details = self._create_callback_details(update)
        invoke_details = self._create_invoke_details(update)
        wait_details = self._create_wait_details(update, current_operation, now)

        return Operation(
            operation_id=identity.operation_id,
            parent_id=identity.parent_id,
            name=identity.name,
            start_timestamp=start_time,
            end_timestamp=end_time,
            operation_type=identity.operation_type,
            status=status,
            sub_type=identity.sub_type,
            execution_details=execution_details,
            context_details=context_details,
            step_details=step_details,
            callback_details=callback_details,
            chained_invoke_details=invoke_details,
            wait_details=wait_details,
        )

    def _create_wait_details(
        self,
        update: OperationUpdate,
        current_operation: Operation | None,
        now: datetime.datetime,
    ) -> WaitDetails | None:
        """Create WaitDetails from OperationUpdate."""
        if update.operation_type == OperationType.WAIT and update.wait_options:
            if current_operation and current_operation.wait_details:
                scheduled_end_timestamp = (
                    current_operation.wait_details.scheduled_end_timestamp
                )
            else:
                scheduled_end_timestamp = now + timedelta(
                    seconds=update.wait_options.wait_seconds
                )
            return WaitDetails(scheduled_end_timestamp=scheduled_end_timestamp)
        return None
