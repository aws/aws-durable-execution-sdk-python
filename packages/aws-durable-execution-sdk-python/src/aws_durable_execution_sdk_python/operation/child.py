"""Implementation for run_in_child_context."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, TypeVar

from aws_durable_execution_sdk_python.config import ChildConfig
from aws_durable_execution_sdk_python.exceptions import (
    ChildContextError,
    ExecutionError,
    InvocationError,
    NonDeterministicExecutionError,
    SuspendExecution,
)
from aws_durable_execution_sdk_python.lambda_service import (
    ContextOptions,
    ErrorObject,
    Operation,
    OperationStatus,
    OperationUpdate,
)
from aws_durable_execution_sdk_python.constants import CHECKPOINT_SIZE_LIMIT_BYTES
from aws_durable_execution_sdk_python.operation.base import (
    CheckResult,
    OperationExecutor,
)
from aws_durable_execution_sdk_python.serdes import deserialize, serialize
from aws_durable_execution_sdk_python.state import ReplayStatus

if TYPE_CHECKING:
    from collections.abc import Callable

    from aws_durable_execution_sdk_python.identifier import OperationIdentifier
    from aws_durable_execution_sdk_python.state import (
        CheckpointedResult,
        ExecutionState,
    )

logger = logging.getLogger(__name__)

T = TypeVar("T")


class ChildOperationExecutor(OperationExecutor[T]):
    """Executor for child context operations.

    Checks operation status after creating START checkpoints to handle operations
    that complete synchronously, avoiding unnecessary execution or suspension.

    Handles large payload scenarios with ReplayChildren mode.
    """

    def __init__(
        self,
        func: Callable[[], T],
        state: ExecutionState,
        operation_identifier: OperationIdentifier,
        config: ChildConfig,
    ):
        """Initialize the child operation executor.

        Args:
            func: The child context function to execute
            state: The execution state
            operation_identifier: The operation identifier
            config: The child configuration
        """
        self.func = func
        self.state = state
        self.operation_identifier = operation_identifier
        self.config = config
        self.is_virtual: bool = config.is_virtual

    def process_with_replay_status(self, replay_status: ReplayStatus | None) -> T:
        """Process the child with the replay status of this operation.

        The status is passed into the execution path as an argument. It is not
        stored on the executor, so concurrent operations cannot share it.
        """
        return self._process(
            lambda checkpointed_result: self.execute(checkpointed_result, replay_status)
        )

    @staticmethod
    def _is_replayed(
        checkpointed_result: CheckpointedResult,
        replay_status: ReplayStatus | None,
    ) -> bool:
        if replay_status is not None:
            return replay_status is ReplayStatus.REPLAY
        return checkpointed_result.is_existent()

    @staticmethod
    def validate_virtual_checkpoint(
        operation_identifier: OperationIdentifier,
        checkpoint: Operation | None,
    ) -> None:
        """Reject a checkpoint at the operation id of a virtual child context.

        A virtual child never checkpoints itself, so a checkpoint at its id was
        written by a non-virtual child in an earlier invocation. Consuming it
        would skip the virtual body and leave its inner operations unvalidated.
        """
        if not isinstance(checkpoint, Operation):
            return
        msg = (
            "Non-deterministic child context at "
            f"id={operation_identifier.operation_id!r}: checkpoint contains a "
            "non-virtual child context but current child context is virtual"
        )
        raise NonDeterministicExecutionError(
            msg, step_id=operation_identifier.operation_id
        )

    def check_result_status(self) -> CheckResult[T]:
        """Check operation status and create START checkpoint if needed.

        Called twice by process() when creating synchronous checkpoints: once before
        and once after, to detect if the operation completed immediately.

        Returns:
            CheckResult indicating the next action to take

        Raises:
            ChildContextError: For FAILED operations
            NonDeterministicExecutionError: For a virtual child whose operation
                id already has a checkpoint
        """
        checkpointed_result = self._get_checkpoint_result()
        if self.is_virtual:
            self.validate_virtual_checkpoint(
                self.operation_identifier, checkpointed_result.operation
            )

        # Terminal success without replay_children - deserialize and return
        if (
            checkpointed_result.is_succeeded()
            and not checkpointed_result.is_replay_children()
        ):
            logger.debug(
                "Child context already completed, skipping execution for id: %s, name: %s",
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

        # Terminal success with replay_children - re-execute
        if (
            checkpointed_result.is_succeeded()
            and checkpointed_result.is_replay_children()
        ):
            return CheckResult.create_is_ready_to_execute(checkpointed_result)

        # Terminal failure
        if checkpointed_result.is_failed():
            checkpointed_result.raise_operation_error(ChildContextError)

        # Create START checkpoint if not exists
        if not checkpointed_result.is_existent() and not self.is_virtual:
            start_operation: OperationUpdate = OperationUpdate.create_context_start(
                identifier=self.operation_identifier,
            )
            # Checkpoint child context START with non-blocking (is_sync=False).
            # This is a fire-and-forget operation for performance - we don't need to wait for
            # persistence before executing the child context. The START checkpoint is purely
            # for observability and tracking the operation hierarchy.
            self.state.create_checkpoint(
                operation_update=start_operation, is_sync=False
            )

        # Ready to execute (checkpoint exists or was just created)
        return CheckResult.create_is_ready_to_execute(checkpointed_result)

    def _deserialize_payload(self, serialized: str | None) -> T:
        """Return the round-tripped value, so the first run matches replay.

        A None payload is returned as-is.
        """
        if serialized is None:
            return None  # type: ignore[return-value]
        return deserialize(
            serdes=self.config.serdes,
            data=serialized,
            operation_id=self.operation_identifier.operation_id,
            durable_execution_arn=self.state.durable_execution_arn,
        )

    def execute(
        self,
        checkpointed_result: CheckpointedResult,
        replay_status: ReplayStatus | None = None,
    ) -> T:
        """Execute child context function with error handling and large payload support.

        Args:
            checkpointed_result: The checkpoint data containing operation state
            replay_status: The replay status of this operation, derived from
                its own checkpoint. Only explicit-ID operations pass it.

        Returns:
            The result of executing the child context function

        Raises:
            SuspendExecution: Re-raised without checkpointing
            InvocationError: Re-raised after checkpointing FAIL
            ChildContextError: Raised for other exceptions after checkpointing FAIL
        """
        logger.debug(
            "▶️ Executing child context for id: %s, name: %s",
            self.operation_identifier.operation_id,
            self.operation_identifier.name,
        )
        try:
            # todo: fix attempt (checkpointed_result.is_existent is always True)
            wrapped_user_func = self.state.wrap_user_function(
                self.func,
                self.operation_identifier,
                checkpointed_result.is_replay_children(),
                attempt=None if checkpointed_result.is_existent() else 1,
            )
            raw_result: T = wrapped_user_func()

            # Serialize once: used as the round-tripped return value in every
            # mode, and as the checkpoint payload on the normal path. A custom
            # serdes may serialize to None, which is handled below.
            serialized_result: str | None = serialize(
                serdes=self.config.serdes,
                value=raw_result,
                operation_id=self.operation_identifier.operation_id,
                durable_execution_arn=self.state.durable_execution_arn,
            )

            # Round-trip before any SUCCEED checkpoint so a SUCCEEDED context is
            # always reconstructable and the first run matches replay in every
            # mode. A permanent serdes failure here fails before any SUCCEED is
            # written.
            return_value: T = self._deserialize_payload(serialized_result)

            if self.is_virtual:
                logger.debug(
                    "Virtual context: Exiting child context without creating another checkpoint. id: %s, name: %s",
                    self.operation_identifier.operation_id,
                    self.operation_identifier.name,
                )
                self.state.emit_child_context_end_hook(
                    self.operation_identifier,
                    OperationStatus.SUCCEEDED,
                    is_replayed=self._is_replayed(checkpointed_result, replay_status),
                )
                # Virtual contexts never checkpoint and re-execute on replay.
                return return_value

            # If in replay_children mode, return without checkpointing
            if checkpointed_result.is_replay_children():
                logger.debug(
                    "ReplayChildren mode: Executed child context again on replay due to large payload. Exiting child context without creating another checkpoint. id: %s, name: %s",
                    self.operation_identifier.operation_id,
                    self.operation_identifier.name,
                )
                self.state.emit_child_context_end_hook(
                    self.operation_identifier,
                    OperationStatus.SUCCEEDED,
                    is_replayed=True,
                )
                # Large payloads re-execute on replay; the checkpoint stays
                # small (summary only).
                return return_value

            # Large results checkpoint a compact summary and use ReplayChildren
            # so replay re-executes instead of deserializing. The returned value
            # always uses the full serialized_result, never the summary.
            payload_to_checkpoint: str | None = serialized_result
            replay_children: bool = False
            if (
                serialized_result is not None
                and len(serialized_result) > CHECKPOINT_SIZE_LIMIT_BYTES
            ):
                logger.debug(
                    "Large payload detected, using ReplayChildren mode: id: %s, name: %s, payload_size: %d, limit: %d",
                    self.operation_identifier.operation_id,
                    self.operation_identifier.name,
                    len(serialized_result),
                    CHECKPOINT_SIZE_LIMIT_BYTES,
                )
                replay_children = True
                # Summarize the raw result, not the round-tripped value: the
                # summary is an opaque checkpoint payload, never returned.
                payload_to_checkpoint = (
                    self.config.summary_generator(raw_result)
                    if self.config.summary_generator
                    else ""
                )

            # Checkpoint SUCCEED
            success_operation: OperationUpdate = OperationUpdate.create_context_succeed(
                identifier=self.operation_identifier,
                payload=payload_to_checkpoint,
                context_options=ContextOptions(replay_children=replay_children),
            )
            # Checkpoint child context SUCCEED with blocking (is_sync=True, default).
            # Must ensure the child context result is persisted before returning to the parent.
            # This guarantees the result is durable and child operations won't be re-executed on replay
            # (unless replay_children=True for large payloads).
            self.state.create_checkpoint(operation_update=success_operation)

            logger.debug(
                "✅ Successfully completed child context for id: %s, name: %s",
                self.operation_identifier.operation_id,
                self.operation_identifier.name,
            )
            return return_value  # noqa: TRY300
        except SuspendExecution:
            # Don't checkpoint SuspendExecution - let it bubble up
            raise
        except ExecutionError:
            # Execution-terminal SDK errors (including nondeterminism) must
            # escape unchanged without mutating history or being wrapped as a
            # child failure.
            raise
        except Exception as e:
            # Retryable InvocationError: re-raise with no FAIL checkpoint so the
            # backend retry re-runs. Non-retryable falls through to FAIL + wrap.
            if isinstance(e, InvocationError) and e.is_retryable():
                raise

            # Any other error is terminal: persist FAIL, then surface as
            # ChildContextError (original type kept on error_type/__cause__).
            error_object = ErrorObject.from_exception(e)
            # Virtual deliberately does not write checkpoints, but exception still propagates below
            if not self.is_virtual:
                fail_operation: OperationUpdate = OperationUpdate.create_context_fail(
                    identifier=self.operation_identifier,
                    error=error_object,
                )
                # Checkpoint child context FAIL with blocking (is_sync=True, default).
                # Must ensure the failure state is persisted before raising the exception.
                # This guarantees the error is durable and child operations won't be re-executed on replay.
                self.state.create_checkpoint(operation_update=fail_operation)
            else:
                self.state.emit_child_context_end_hook(
                    self.operation_identifier,
                    OperationStatus.FAILED,
                    error=error_object,
                    is_replayed=self._is_replayed(checkpointed_result, replay_status),
                )

            # Reconstruct from the checkpointed error (same path as replay) so
            # first run and replay surface an identical ChildContextError.
            error_object.raise_as_operation_error(ChildContextError)


def child_handler(
    func: Callable[[], T],
    state: ExecutionState,
    operation_identifier: OperationIdentifier,
    config: ChildConfig | None,
    replay_status: ReplayStatus | None = None,
) -> T:
    """Run a function in a child context.

    Create a ChildOperationExecutor and delegates to its process() method.

    Args:
        func: The child context function to execute.
        state: The execution state.
        operation_identifier: The operation identifier for this child context.
        config: The child configuration (optional). When `config.is_virtual`
            is True, the child context does not checkpoint (START, SUCCEED, FAIL)
                        for itself.
        replay_status: The replay status of this operation, derived from its
            own checkpoint.

    Returns:
        The result of executing the child context.

    Raises:
        May raise operation-specific errors during execution.
    """
    executor = ChildOperationExecutor(
        func,
        state,
        operation_identifier,
        config or ChildConfig(),
    )
    if replay_status is not None:
        return executor.process_with_replay_status(replay_status)
    return executor.process()
