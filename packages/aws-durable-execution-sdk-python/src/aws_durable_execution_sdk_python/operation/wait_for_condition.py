"""Implement the durable wait_for_condition operation."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, TypeVar

from aws_durable_execution_sdk_python.exceptions import (
    ExecutionError,
    InvocationError,
    WaitForConditionError,
)
from aws_durable_execution_sdk_python.lambda_service import (
    ErrorObject,
    OperationUpdate,
)
from aws_durable_execution_sdk_python.logger import LogInfo
from aws_durable_execution_sdk_python.operation.base import (
    CheckResult,
    OperationExecutor,
)
from aws_durable_execution_sdk_python.serdes import deserialize, serialize
from aws_durable_execution_sdk_python.state import ReplayStatus
from aws_durable_execution_sdk_python.suspend import (
    suspend_with_optional_resume_delay,
    suspend_with_optional_resume_timestamp,
)
from aws_durable_execution_sdk_python.types import WaitForConditionCheckContext

if TYPE_CHECKING:
    from collections.abc import Callable

    from aws_durable_execution_sdk_python.identifier import OperationIdentifier
    from aws_durable_execution_sdk_python.logger import Logger
    from aws_durable_execution_sdk_python.state import (
        CheckpointedResult,
        ExecutionState,
    )
    from aws_durable_execution_sdk_python.waits import (
        WaitForConditionConfig,
        WaitForConditionDecision,
    )


T = TypeVar("T")

logger = logging.getLogger(__name__)


class WaitForConditionOperationExecutor(OperationExecutor[T]):
    """Executor for wait_for_condition operations.

    Checks operation status after creating START checkpoints to handle operations
    that complete synchronously, avoiding unnecessary execution or suspension.
    """

    def __init__(
        self,
        check: Callable[[T, WaitForConditionCheckContext], T],
        config: WaitForConditionConfig[T],
        state: ExecutionState,
        operation_identifier: OperationIdentifier,
        context_logger: Logger,
        replay_status: ReplayStatus | None = None,
    ):
        """Initialize the wait_for_condition executor.

        Args:
            check: The check function to evaluate the condition
            config: Configuration for the wait_for_condition operation
            state: The execution state
            operation_identifier: The operation identifier
            context_logger: Logger for the operation context
            replay_status: The replay status of this operation, derived from
                its own checkpoint. The logger uses it to suppress replay logs.
        """
        self.check = check
        self.config = config
        self.state = state
        self.operation_identifier = operation_identifier
        self.replay_status = replay_status
        self.context_logger = (
            context_logger.with_is_replaying(
                lambda: replay_status is ReplayStatus.REPLAY
            )
            if replay_status is not None
            else context_logger
        )

    def _serialize(self, value: T) -> str:
        """Serialize a value with this operation's serdes and identifiers."""
        return serialize(
            serdes=self.config.serdes,
            value=value,
            operation_id=self.operation_identifier.operation_id,
            durable_execution_arn=self.state.durable_execution_arn,
        )

    def _deserialize(self, data: str | None) -> T:
        """Deserialize a payload with this operation's serdes; None maps to None."""
        if data is None:
            return None  # type: ignore[return-value]
        return deserialize(
            serdes=self.config.serdes,
            data=data,
            operation_id=self.operation_identifier.operation_id,
            durable_execution_arn=self.state.durable_execution_arn,
        )

    def check_result_status(self) -> CheckResult[T]:
        """Check operation status and create START checkpoint if needed.

        Called twice by process() when creating synchronous checkpoints: once before
        and once after, to detect if the operation completed immediately.

        Returns:
            CheckResult indicating the next action to take

        Raises:
            WaitForConditionError: For FAILED operations
            SuspendExecution: For PENDING operations waiting for retry
        """
        checkpointed_result = self._get_checkpoint_result()

        # Check if already completed
        if checkpointed_result.is_succeeded():
            logger.debug(
                "wait_for_condition already completed for id: %s, name: %s",
                self.operation_identifier.operation_id,
                self.operation_identifier.name,
            )
            result = self._deserialize(checkpointed_result.result)
            return CheckResult.create_completed(result)

        # Terminal failure
        if checkpointed_result.is_failed():
            checkpointed_result.raise_operation_error(WaitForConditionError)

        # Pending retry
        if checkpointed_result.is_pending():
            scheduled_timestamp = checkpointed_result.get_next_attempt_timestamp()
            suspend_with_optional_resume_timestamp(
                msg=f"wait_for_condition {self.operation_identifier.name or self.operation_identifier.operation_id} will retry at timestamp {scheduled_timestamp}",
                datetime_timestamp=scheduled_timestamp,
            )

        # Create START checkpoint if not started
        if not checkpointed_result.is_started():
            start_operation = OperationUpdate.create_wait_for_condition_start(
                identifier=self.operation_identifier,
            )
            # Checkpoint wait_for_condition START with non-blocking (is_sync=False).
            # This is purely for observability - we don't need to wait for persistence before
            # executing the check function. The START checkpoint just records that polling began.
            self.state.create_checkpoint(
                operation_update=start_operation, is_sync=False
            )
            # For async checkpoint, no immediate response possible
            # Proceed directly to execute with current checkpoint data

        # Ready to execute check function
        return CheckResult.create_is_ready_to_execute(checkpointed_result)

    def execute(self, checkpointed_result: CheckpointedResult) -> T:
        """Execute check function and handle decision.

        Args:
            checkpointed_result: The checkpoint data

        Returns:
            The final state when condition is met

        Raises:
            Suspends if condition not met
            Raises error if check function fails
        """
        try:
            # Determine the state passed to the check function.
            if checkpointed_result.is_started_or_ready() and checkpointed_result.result:
                # Resuming: restore the state checkpointed by the previous poll.
                current_state = self._deserialize(checkpointed_result.result)
            else:
                # First poll (or a retry with no stored state): round-trip
                # initial_state through the serdes so the check sees the same
                # shape it gets on later polls, which come from the checkpoint.
                current_state = self._deserialize(
                    self._serialize(self.config.initial_state)
                )

            # Get attempt number - current attempt is checkpointed attempts + 1.
            # The checkpoint stores completed attempts, so the current attempt
            # being executed is one more.
            attempt: int = 1
            if (
                checkpointed_result.operation
                and checkpointed_result.operation.step_details
            ):
                attempt = checkpointed_result.operation.step_details.attempt + 1

            # Execute the check function with the injected logger
            check_context = WaitForConditionCheckContext(
                logger=self.context_logger.with_log_info(
                    LogInfo.from_operation_identifier(
                        execution_state=self.state,
                        op_id=self.operation_identifier,
                        attempt=attempt,
                    )
                ),
                attempt=attempt,
            )

            wrapped_user_func = self.state.wrap_user_function(
                self.check,
                self.operation_identifier,
                False,
                attempt,
            )
            new_state = wrapped_user_func(current_state, check_context)

            serialized_state = self._serialize(new_state)

            # Round-trip before the wait strategy so it evaluates the
            # reconstructable state, matching replay. None round-trips as None;
            # a permanent failure fails before any checkpoint.
            round_tripped_state: T = self._deserialize(serialized_state)

            # Check if condition is met with the wait strategy
            decision: WaitForConditionDecision = self.config.wait_strategy(
                round_tripped_state, attempt
            )

            logger.debug(
                "wait_for_condition check completed: %s, name: %s, attempt: %s",
                self.operation_identifier.operation_id,
                self.operation_identifier.name,
                attempt,
            )

            if not decision.should_continue:
                # Condition met - return a fresh round-trip of the checkpointed
                # state so a mutating strategy cannot change the returned value;
                # it equals what replay reconstructs from the checkpoint.
                return_value: T = self._deserialize(serialized_state)
                success_operation = OperationUpdate.create_wait_for_condition_succeed(
                    identifier=self.operation_identifier,
                    payload=serialized_state,
                )
                # Checkpoint SUCCEED operation with blocking (is_sync=True, default).
                # Must ensure the final state is persisted before returning to the caller.
                # This guarantees the condition result is durable and won't be re-evaluated on replay.
                self.state.create_checkpoint(operation_update=success_operation)

                logger.debug(
                    "✅ wait_for_condition completed for id: %s, name: %s",
                    self.operation_identifier.operation_id,
                    self.operation_identifier.name,
                )
                return return_value

            # Condition not met - schedule retry
            # We enforce a minimum delay second of 1, to match model behaviour.
            delay_seconds = decision.delay_seconds
            if delay_seconds is not None and delay_seconds < 1:
                logger.warning(
                    (
                        "wait_for_condition delay_seconds for id: %s, name: %s,"
                        "is %d < 1. Setting to minimum of 1 seconds."
                    ),
                    self.operation_identifier.operation_id,
                    self.operation_identifier.name,
                    delay_seconds,
                )
                delay_seconds = 1

            retry_operation = OperationUpdate.create_wait_for_condition_retry(
                identifier=self.operation_identifier,
                payload=serialized_state,
                next_attempt_delay_seconds=delay_seconds,
            )

            # Checkpoint RETRY operation with blocking (is_sync=True, default).
            # Must ensure the current state and next attempt timestamp are persisted before suspending.
            # This guarantees the polling state is durable and will resume correctly on the next invocation.
            self.state.create_checkpoint(operation_update=retry_operation)

            suspend_with_optional_resume_delay(
                msg=f"wait_for_condition {self.operation_identifier.name or self.operation_identifier.operation_id} will retry in {decision.delay_seconds} seconds",
                delay_seconds=decision.delay_seconds,
            )

        except Exception as e:
            # Retryable InvocationError: re-raise with no FAIL checkpoint so the
            # backend retry re-runs. Non-retryable falls through to FAIL + wrap.
            if isinstance(e, InvocationError) and e.is_retryable():
                logger.warning(
                    "wait_for_condition invocation error for id: %s, name: %s; re-raising for retry",
                    self.operation_identifier.operation_id,
                    self.operation_identifier.name,
                )
                raise

            # Any other error is terminal: persist FAIL, then surface as
            # WaitForConditionError (original type kept on error_type/__cause__).
            logger.exception(
                "❌ wait_for_condition failed for id: %s, name: %s",
                self.operation_identifier.operation_id,
                self.operation_identifier.name,
            )
            error_object = ErrorObject.from_exception(e)
            fail_operation = OperationUpdate.create_wait_for_condition_fail(
                identifier=self.operation_identifier,
                error=error_object,
            )
            self.state.create_checkpoint(operation_update=fail_operation)
            error_object.raise_as_operation_error(WaitForConditionError)

        msg: str = (
            "wait_for_condition should never reach this point"  # pragma: no cover
        )
        raise ExecutionError(msg)  # pragma: no cover
