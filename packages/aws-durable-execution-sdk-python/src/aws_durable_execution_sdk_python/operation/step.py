"""Implement the Durable step operation."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, TypeVar

from botocore.exceptions import ClientError

from aws_durable_execution_sdk_python.config import (
    StepConfig,
    StepPauseInfo,
    StepSemantics,
)
from aws_durable_execution_sdk_python.exceptions import (
    ExecutionError,
    InvalidStateError,
    RetryableSerDesError,
    SerDesError,
    StepError,
    StepInterruptedError,
)
from aws_durable_execution_sdk_python.lambda_service import (
    ErrorObject,
    OperationUpdate,
    PauseExecutionRequest,
)
from aws_durable_execution_sdk_python.logger import Logger, LogInfo
from aws_durable_execution_sdk_python.operation.base import (
    CheckResult,
    OperationExecutor,
)
from aws_durable_execution_sdk_python.retries import RetryDecision, RetryPresets
from aws_durable_execution_sdk_python.serdes import deserialize, serialize
from aws_durable_execution_sdk_python.state import ReplayStatus
from aws_durable_execution_sdk_python.suspend import (
    suspend_with_optional_resume_delay,
    suspend_with_optional_resume_timestamp,
)
from aws_durable_execution_sdk_python.types import StepContext

if TYPE_CHECKING:
    from collections.abc import Callable

    from aws_durable_execution_sdk_python.identifier import OperationIdentifier
    from aws_durable_execution_sdk_python.state import (
        CheckpointedResult,
        ExecutionState,
    )

logger = logging.getLogger(__name__)

T = TypeVar("T")


class StepOperationExecutor(OperationExecutor[T]):
    """Executor for step operations.

    Checks operation status after creating START checkpoints to handle operations
    that complete synchronously, avoiding unnecessary execution or suspension.
    """

    def __init__(
        self,
        func: Callable[[StepContext], T],
        config: StepConfig,
        state: ExecutionState,
        operation_identifier: OperationIdentifier,
        context_logger: Logger,
        replay_status: ReplayStatus | None = None,
    ):
        """Initialize the step operation executor.

        Args:
            func: The step function to execute
            config: The step configuration
            state: The execution state
            operation_identifier: The operation identifier
            context_logger: The logger for the step context
            replay_status: The replay status of this operation, derived from
                its own checkpoint. The logger uses it to suppress replay logs.
        """
        self.func = func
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
        self._checkpoint_created = False  # Track if we created the checkpoint

    def check_result_status(self) -> CheckResult[T]:
        """Check operation status and create START checkpoint if needed.

        Called twice by process() when creating synchronous checkpoints: once before
        and once after, to detect if the operation completed immediately.

        Returns:
            CheckResult indicating the next action to take

        Raises:
            StepError: For FAILED operations
            StepInterruptedError: For interrupted AT_MOST_ONCE operations
            SuspendExecution: For PENDING operations waiting for retry
        """
        checkpointed_result = self._get_checkpoint_result()

        # Terminal success - deserialize and return
        if checkpointed_result.is_succeeded():
            logger.debug(
                "Step already completed, skipping execution for id: %s, name: %s",
                self.operation_identifier.operation_id,
                self.operation_identifier.name,
            )
            if checkpointed_result.result is None:
                return CheckResult.create_completed(None)  # type: ignore

            result: T = deserialize(
                serdes=self.config.serdes,
                data=checkpointed_result.result,
                operation_id=self.operation_identifier.operation_id,
                durable_execution_arn=self.state.durable_execution_arn,
            )
            return CheckResult.create_completed(result)

        # Terminal failure
        if checkpointed_result.is_failed():
            # Have to throw the exact same error on replay as the checkpointed failure
            checkpointed_result.raise_operation_error(StepError)

        # Pending retry
        if checkpointed_result.is_pending():
            scheduled_timestamp = checkpointed_result.get_next_attempt_timestamp()
            # Normally, we'd ensure that a suspension here would be for > 0 seconds;
            # however, this is coming from a checkpoint, and we can trust that it is a correct target timestamp.
            suspend_with_optional_resume_timestamp(
                msg=f"Retry scheduled for {self.operation_identifier.name or self.operation_identifier.operation_id} will retry at timestamp {scheduled_timestamp}",
                datetime_timestamp=scheduled_timestamp,
            )

        # Handle interrupted AT_MOST_ONCE (replay scenario only)
        # This check only applies on REPLAY when a new Lambda invocation starts after interruption.
        # A STARTED checkpoint with AT_MOST_ONCE on entry means the previous invocation
        # was interrupted and it should NOT re-execute.
        #
        # This check is skipped on fresh executions because:
        #   - First call (fresh): checkpoint doesn't exist → is_started() returns False → skip this check
        #   - After creating sync checkpoint and refreshing: if status is STARTED, we return
        #     ready_to_execute directly, so process() never calls check_result_status() again
        if (
            checkpointed_result.is_started()
            and self.config.step_semantics is StepSemantics.AT_MOST_ONCE
        ):
            # Step was previously interrupted in a prior invocation - handle retry
            msg: str = f"Step operation_id={self.operation_identifier.operation_id} name={self.operation_identifier.name} was previously interrupted"
            self.retry_handler(StepInterruptedError(msg), checkpointed_result)
            checkpointed_result.raise_operation_error(StepError)

        # Ready to execute if STARTED + AT_LEAST_ONCE (with or without ASYNC).
        # An interrupted AT_MOST_ONCE attempt raised above.
        if checkpointed_result.is_started():
            return CheckResult.create_is_ready_to_execute(checkpointed_result)

        # Create START checkpoint if nonexistent or READY
        if not checkpointed_result.is_existent() or checkpointed_result.is_ready():
            start_operation: OperationUpdate = OperationUpdate.create_step_start(
                identifier=self.operation_identifier,
            )
            # Checkpoint START operation with appropriate synchronization:
            # - AT_MOST_ONCE: Use blocking checkpoint (is_sync=True) to prevent duplicate execution.
            #   The step must not execute until the START checkpoint is persisted, ensuring exactly-once semantics.
            # - AT_LEAST_ONCE: Use non-blocking checkpoint (is_sync=False) for performance optimization.
            #   The step can execute immediately without waiting for checkpoint persistence, allowing at-least-once semantics.
            is_sync: bool = self.config.step_semantics is StepSemantics.AT_MOST_ONCE
            self.state.create_checkpoint(
                operation_update=start_operation, is_sync=is_sync
            )

            # After creating sync checkpoint, check the status
            if is_sync:
                # Refresh checkpoint result to check for immediate response
                refreshed_result = self._get_checkpoint_result()

                # START checkpoint only returns STARTED status
                # Any errors would be thrown as runtime exceptions during checkpoint creation
                if not refreshed_result.is_started():
                    # This should never happen - defensive check
                    error_msg: str = f"Unexpected status after START checkpoint: {refreshed_result.status}"
                    raise InvalidStateError(error_msg)

                # If we reach here, status must be STARTED - ready to execute
                return CheckResult.create_is_ready_to_execute(refreshed_result)

        # Ready to execute
        return CheckResult.create_is_ready_to_execute(checkpointed_result)

    def execute(self, checkpointed_result: CheckpointedResult) -> T:
        """Execute step function with error handling and retry logic.

        Args:
            checkpointed_result: The checkpoint data containing operation state

        Returns:
            The result of executing the step function

        Raises:
            ExecutionError: For fatal errors that should not be retried
            May raise other exceptions that will be handled by retry_handler
        """
        # Get current attempt - checkpointed attempts + 1
        attempt: int = 1
        if checkpointed_result.operation and checkpointed_result.operation.step_details:
            attempt = checkpointed_result.operation.step_details.attempt + 1

        step_context: StepContext = StepContext(
            logger=self.context_logger.with_log_info(
                LogInfo.from_operation_identifier(
                    execution_state=self.state,
                    op_id=self.operation_identifier,
                    attempt=attempt,
                )
            ),
            attempt=attempt,
        )

        try:
            # This is the actual code provided by the caller to execute durably inside the step
            wrapped_user_func = self.state.wrap_user_function(
                self.func,
                self.operation_identifier,
                False,
                attempt,
            )
            raw_result: T = wrapped_user_func(step_context)

            # A custom serdes may serialize to None, which is handled below.
            serialized_result: str | None = serialize(
                serdes=self.config.serdes,
                value=raw_result,
                operation_id=self.operation_identifier.operation_id,
                durable_execution_arn=self.state.durable_execution_arn,
            )

            # Round-trip before the SUCCEED checkpoint so a SUCCEEDED step is
            # always reconstructable and the first run matches replay. A None
            # payload is returned as-is, mirroring the replay path. A permanent
            # serdes failure here fails before any SUCCEED is written.
            return_value: T = (
                None  # type: ignore[assignment]
                if serialized_result is None
                else deserialize(
                    serdes=self.config.serdes,
                    data=serialized_result,
                    operation_id=self.operation_identifier.operation_id,
                    durable_execution_arn=self.state.durable_execution_arn,
                )
            )

            success_operation: OperationUpdate = OperationUpdate.create_step_succeed(
                identifier=self.operation_identifier,
                payload=serialized_result,
            )

            # Checkpoint SUCCEED with blocking (is_sync=True), so the result is
            # durable before the step returns. AT_LEAST_ONCE_ASYNC does not wait.
            # Checkpoints are sent in queue order, and the batcher sends the
            # queued ones before the invocation returns. A failed batch fails
            # the invocation, so the step runs again on replay.
            self.state.create_checkpoint(
                operation_update=success_operation,
                is_sync=(
                    self.config.step_semantics is not StepSemantics.AT_LEAST_ONCE_ASYNC
                ),
            )

            logger.debug(
                "✅ Successfully completed step for id: %s, name: %s",
                self.operation_identifier.operation_id,
                self.operation_identifier.name,
            )
            return return_value
        except RetryableSerDesError:
            # Transient serdes failure: fail the invocation for backend retry,
            # bypassing the step retry strategy. For AT_MOST_ONCE steps the
            # START checkpoint remains, so the next invocation surfaces
            # StepInterruptedError (the step body already ran and its side
            # effects are not re-run).
            raise
        except SerDesError as e:
            # Permanent serdes failure: terminal FAIL surfaced as SerDesError,
            # without the step retry strategy.
            logger.exception(
                "❌ serdes failed for step id: %s, name: %s",
                self.operation_identifier.operation_id,
                self.operation_identifier.name,
            )
            error_object: ErrorObject = ErrorObject.from_exception(e)
            fail_operation: OperationUpdate = OperationUpdate.create_step_fail(
                identifier=self.operation_identifier, error=error_object
            )
            self.state.create_checkpoint(operation_update=fail_operation)
            error_object.raise_as_operation_error(StepError)
        except Exception as e:
            if isinstance(e, ExecutionError):
                # No retry on fatal - e.g checkpoint exception
                logger.debug(
                    "💥 Fatal error for id: %s, name: %s",
                    self.operation_identifier.operation_id,
                    self.operation_identifier.name,
                )
                # This bubbles up to execution.durable_execution, where it will exit with FAILED
                raise

            logger.exception(
                "❌ failed step for id: %s, name: %s",
                self.operation_identifier.operation_id,
                self.operation_identifier.name,
            )

            self.retry_handler(e, checkpointed_result, may_pause=True)
            # If we've failed to raise an exception from the retry_handler, then we are in a
            # weird state, and should crash terminate the execution
            msg = "retry handler should have raised an exception, but did not."
            raise ExecutionError(msg) from None

    def retry_handler(
        self,
        error: Exception,
        checkpointed_result: CheckpointedResult,
        *,
        may_pause: bool = False,
    ):
        """Checkpoint and suspend for replay if retry required, otherwise raise error.

        Args:
            error: The exception that occurred during step execution
            checkpointed_result: The checkpoint data containing operation state
            may_pause: True when the step function raised in this invocation.
                Only then does RetryDecision.pause apply.

        Raises:
            SuspendExecution: If retry is scheduled
            StepError: If retry is exhausted or the error is not retryable
                (including an exhausted StepInterruptedError)
        """
        # Checkpoint the raw escaping error (records its own type, e.g.
        # "ValueError"); the StepError wrapper is what we raise, and it is
        # recorded one level up by whoever catches it.
        error_object = ErrorObject.from_exception(error)

        retry_strategy = self.config.retry_strategy or RetryPresets.default()

        retry_attempt: int = (
            checkpointed_result.operation.step_details.attempt
            if (
                checkpointed_result.operation
                and checkpointed_result.operation.step_details
            )
            else 0
        )
        retry_decision: RetryDecision = retry_strategy(error, retry_attempt + 1)

        if retry_decision.should_retry:
            logger.debug(
                "Retrying step for id: %s, name: %s, attempt: %s",
                self.operation_identifier.operation_id,
                self.operation_identifier.name,
                retry_attempt + 1,
            )

            # because we are issuing a retry and create an OperationUpdate
            # we enforce a minimum delay second of 1, to match model behaviour.
            # we localize enforcement and keep it outside suspension methods as:
            # a) those are used throughout the codebase, e.g. in wait(..) <- enforcement is done in context
            # b) they shouldn't know model specific details <- enforcement is done above
            # and c) this "issue" arises from retry-decision and we shouldn't push it down
            delay_seconds = retry_decision.delay_seconds
            if delay_seconds < 1:
                logger.warning(
                    (
                        "Retry delay_seconds step for id: %s, name: %s,"
                        "attempt: %s is %d < 1. Setting to minimum of 1 seconds."
                    ),
                    self.operation_identifier.operation_id,
                    self.operation_identifier.name,
                    retry_attempt + 1,
                    delay_seconds,
                )
                delay_seconds = 1

            retry_operation: OperationUpdate = OperationUpdate.create_step_retry(
                identifier=self.operation_identifier,
                error=error_object,
                next_attempt_delay_seconds=delay_seconds,
            )

            # Checkpoint RETRY operation with blocking (is_sync=True, default).
            # Must ensure retry state is persisted before suspending execution.
            # This guarantees the retry attempt count and next attempt timestamp are durable.
            # The batcher sends updates in queue order, so this also sends
            # this step's earlier asynchronous START. If the response has no
            # checkpoint token (the execution is already pausing), this call
            # raises SuspendExecution and no pause is requested.
            self.state.create_checkpoint(operation_update=retry_operation)

            # Request the pause only after Lambda accepted the RETRY. So no
            # checkpoint of this invocation can be saved without a token
            # before this step's RETRY is saved.
            paused: bool = (
                may_pause
                and retry_decision.pause
                and self._request_pause(retry_attempt + 1)
            )

            if paused:
                if self.config.on_pause is not None:
                    self._call_on_pause(self.config.on_pause, error, retry_attempt + 1)
                # Suspend without a resume time. The next attempt runs after
                # the execution is resumed, in a new invocation.
                suspend_with_optional_resume_delay(
                    msg=(
                        f"Paused execution after attempt {retry_attempt + 1} of "
                        f"step {self.operation_identifier.operation_id}"
                    ),
                    delay_seconds=None,
                )

            suspend_with_optional_resume_delay(
                msg=(
                    f"Retry scheduled for {self.operation_identifier.operation_id}"
                    f"in {retry_decision.delay_seconds} seconds"
                ),
                delay_seconds=delay_seconds,
            )

        # no retry
        fail_operation: OperationUpdate = OperationUpdate.create_step_fail(
            identifier=self.operation_identifier, error=error_object
        )

        # Checkpoint FAIL operation with blocking (is_sync=True, default).
        # Must ensure the failure state is persisted before raising the exception.
        # This guarantees the error is durable and the step won't be retried on replay.
        self.state.create_checkpoint(operation_update=fail_operation)

        # Surface as a StepError reconstructed from the checkpointed error, the
        # same path replay uses, so first run and replay are identical. (An
        # exhausted StepInterruptedError surfaces the same way as any other
        # step failure.)
        error_object.raise_as_operation_error(StepError)

    def _request_pause(self, attempt: int) -> bool:
        """Request a pause of the durable execution after a failed attempt.

        Args:
            attempt: The 1-based attempt that just failed.

        Returns:
            True if the pause request was sent. False if the service client
            cannot pause or the request failed.
        """
        request: PauseExecutionRequest = PauseExecutionRequest.create_for_step_attempt(
            self.operation_identifier,
            attempt,
            durable_execution_arn=self.state.durable_execution_arn,
        )
        try:
            return self.state.pause_execution(request)
        except Exception as e:  # noqa: BLE001 - a failed pause falls back to a normal retry
            error_name: str = _pause_error_name(e)
            hint: str = (
                "The execution has closed (for example, stopped) or is already paused."
                if error_name == "ResourceConflictException"
                else "A missing lambda:PauseDurableExecution permission on the "
                "execution role is one possible cause."
            )
            self.context_logger.warning(
                "Could not pause the execution after attempt %s of step %s. "
                "Retrying as usual. Error: %s: %s. %s",
                attempt,
                self.operation_identifier.name
                or self.operation_identifier.operation_id,
                error_name,
                e,
                hint,
            )
            return False

    def _call_on_pause(
        self,
        on_pause: Callable[[StepPauseInfo], None],
        error: Exception,
        attempt: int,
    ) -> None:
        """Call StepConfig.on_pause after a successful pause.

        An error from on_pause is logged. The execution stays paused.
        """
        try:
            on_pause(
                StepPauseInfo(
                    durable_execution_arn=self.state.durable_execution_arn,
                    step_id=self.operation_identifier.operation_id,
                    step_name=self.operation_identifier.name,
                    attempt=attempt,
                    error=error,
                )
            )
        except Exception as e:  # noqa: BLE001 - the execution is already paused
            self.context_logger.warning(
                "on_pause raised after the execution paused on attempt %s of "
                "step %s. The execution stays paused. Error: %s: %s",
                attempt,
                self.operation_identifier.name
                or self.operation_identifier.operation_id,
                type(e).__name__,
                e,
            )


def _pause_error_name(error: Exception) -> str:
    """Return the service error code of a botocore ClientError, else the type name."""
    if isinstance(error, ClientError):
        code: str | None = error.response.get("Error", {}).get("Code")
        if code:
            return code
    return type(error).__name__
