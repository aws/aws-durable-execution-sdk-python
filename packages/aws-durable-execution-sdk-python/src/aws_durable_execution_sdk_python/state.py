"""Model for execution state."""

from __future__ import annotations

import functools
import heapq
import itertools
import json
import logging
import queue
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from enum import Enum
from threading import Lock
from typing import TYPE_CHECKING, Callable, NoReturn

from aws_durable_execution_sdk_python.config import StepSemantics
from aws_durable_execution_sdk_python.exceptions import (
    BackgroundThreadError,
    DurableExecutionsError,
    DurableOperationError,
    GetExecutionStateError,
    OrphanedChildException,
    SuspendExecution,
)
from aws_durable_execution_sdk_python.identifier import OperationIdentifier
from aws_durable_execution_sdk_python.lambda_service import (
    CheckpointOutput,
    DurableServiceClient,
    ErrorObject,
    Operation,
    OperationAction,
    OperationStatus,
    OperationType,
    OperationUpdate,
    PausableDurableServiceClient,
    PauseExecutionRequest,
    StateOutput,
)
from aws_durable_execution_sdk_python.plugin import (
    PluginExecutor,
    PropagationInput,
    PropagationMetadata,
    UserFunctionOutcome,
)
from aws_durable_execution_sdk_python.threading import CompletionEvent


if TYPE_CHECKING:
    import datetime
    from collections.abc import MutableMapping

    from aws_durable_execution_sdk_python.plugin import _EndHookClaim
    from aws_durable_execution_sdk_python.retries import RetryDecision

logger = logging.getLogger(__name__)

# Longest wait on an empty queue before re-checking the shutdown signal.
_STOP_SIGNAL_POLL_SECONDS = 0.1

# Longest wait on an empty queue when a caller is already blocked on the batch.
# Long enough for sibling branch threads to arrive. Short enough that the
# blocked caller stays fast.
_BLOCKED_CALLER_WAIT_SECONDS = 0.001


@dataclass(frozen=True)
class CheckpointBatcherConfig:
    """Configuration for checkpoint batching behavior.

    Attributes:
        max_batch_size_bytes: Maximum batch size in bytes (default: 750KB)
        max_batch_time_seconds: Longest a batch keeps accumulating (default:
            1.0 second). The collector flushes as soon as a wait on the queue
            finds it empty. So this value only matters while operations keep
            arriving.
        max_batch_operations: Maximum number of operations per batch (default: 250)
    """

    max_batch_size_bytes: int = 750 * 1024  # 750KB
    max_batch_time_seconds: float = 1.0
    max_batch_operations: int = 250


@dataclass(frozen=True)
class QueuedOperation:
    """Wrapper for operations in the checkpoint queue.

    Attributes:
        operation_update: The operation update to be checkpointed, or None for empty checkpoints
        completion_event: CompletionEvent for synchronous operations, or None for async operations
    """

    operation_update: OperationUpdate | None
    completion_event: CompletionEvent | None = None


class _Signal(Enum):
    """Control items that travel through the checkpoint queue, never sent."""

    # A refresh was scheduled. The collector re-reads the heap and its timeout.
    REFRESH_WAKE = "refresh_wake"


@dataclass(frozen=True)
class ScheduledRefresh:
    """Handle for a delayed empty checkpoint from ExecutionState.schedule_refresh.

    Internal to the SDK. Not part of the public API.

    A response fetched before earliest_check_time cannot show the wait complete,
    so the collector holds the checkpoint until then. wait() blocks until it has
    been sent and the operations reloaded, or raises the error that stopped
    checkpointing. cancel() drops it if it has not been sent yet. One already in
    flight completes normally.
    """

    earliest_check_time: float
    completion_event: CompletionEvent
    cancelled: threading.Event = field(default_factory=threading.Event)

    def wait(self, timeout: float | None = None) -> bool:
        return self.completion_event.wait(timeout)

    def is_set(self) -> bool:
        return self.completion_event.is_set()

    def is_cancelled(self) -> bool:
        return self.cancelled.is_set()

    def cancel(self) -> None:
        self.cancelled.set()


class _BatchCollectionError(Exception):
    """Collecting a batch failed after operations were taken off the queues."""

    def __init__(self, error: Exception, operations: list[QueuedOperation]) -> None:
        super().__init__(str(error))
        self.error = error
        self.operations = operations


class _BatchAccumulator:
    """The operations of one checkpoint request, with the limit accounting.

    Empty checkpoints carry no bytes. The first one counts toward the operation
    limit and later ones do not, so a resume wave of any width fits one request.
    """

    def __init__(self, config: CheckpointBatcherConfig) -> None:
        self._config = config
        self.operations: list[QueuedOperation] = []
        self.total_size = 0
        self.effective_count = 0
        self.has_empty = False
        # A sync checkpoint's caller is blocked until the batch persists, so it
        # cannot queue more work. Waiting long for more work is then pointless.
        self.has_blocked_caller = False

    def is_empty(self) -> bool:
        return not self.operations

    def is_full(self) -> bool:
        return self.effective_count >= self._config.max_batch_operations

    def fits(self, size: int) -> bool:
        # An empty batch accepts an operation of any size. An operation above
        # the limit can only ever be sent alone, so refusing it here would
        # return it to its queue on every pass, and its sync caller would block
        # forever. The service, not the batcher, enforces the per-operation limit.
        if self.is_empty():
            return True
        return self.total_size + size <= self._config.max_batch_size_bytes

    def add(self, op: QueuedOperation, size: int = 0) -> None:
        self.operations.append(op)
        if op.completion_event is not None:
            self.has_blocked_caller = True
        if op.operation_update is None:
            if not self.has_empty:
                self.effective_count += 1
                self.has_empty = True
            return
        self.total_size += size
        self.effective_count += 1


# Statuses indicating an operation has finished and will not change on a later
# replay. Includes TIMED_OUT/CANCELLED/STOPPED in addition to SUCCEEDED/FAILED
_TERMINAL_OPERATION_STATUSES: frozenset[OperationStatus] = frozenset(
    {
        OperationStatus.SUCCEEDED,
        OperationStatus.FAILED,
        OperationStatus.CANCELLED,
        OperationStatus.TIMED_OUT,
        OperationStatus.STOPPED,
    }
)


@dataclass(frozen=True)
class CheckpointedResult:
    """Result of a checkpointed operation.

    Set by ExecutionState.get_checkpoint_result. This is a convenience wrapper around
    Operation.

    Attributes:
        operation (Operation): The wrapped operation for the checkpoint result.
        status (OperationStatus): The status of the operation.
        result (str): the result of the operation.
        error (ErrorObject): the error of the operation.
    """

    operation: Operation | None = None
    status: OperationStatus | None = None
    result: str | None = None
    error: ErrorObject | None = None

    @classmethod
    def create_from_operation(cls, operation: Operation) -> CheckpointedResult:
        """Create a result from an operation."""
        result: str | None = None
        error: ErrorObject | None = None
        match operation.operation_type:
            case OperationType.STEP:
                step_details = operation.step_details
                result = step_details.result if step_details else None
                error = step_details.error if step_details else None

            case OperationType.CALLBACK:
                callback_details = operation.callback_details
                result = callback_details.result if callback_details else None
                error = callback_details.error if callback_details else None

            case OperationType.CHAINED_INVOKE:
                invoke_details = operation.chained_invoke_details
                result = invoke_details.result if invoke_details else None
                error = invoke_details.error if invoke_details else None

            case OperationType.CONTEXT:
                context_details = operation.context_details
                result = context_details.result if context_details else None
                error = context_details.error if context_details else None

        return cls(
            operation=operation, status=operation.status, result=result, error=error
        )

    @classmethod
    def create_not_found(cls) -> CheckpointedResult:
        """Create a result when the checkpoint was not found."""
        return cls(operation=None)

    def is_existent(self) -> bool:
        """Return true if a checkpoint of any type exists."""
        return self.operation is not None

    def is_succeeded(self) -> bool:
        """Return True if the checkpointed operation is SUCCEEDED."""
        op = self.operation
        if not op:
            return False

        return op.status is OperationStatus.SUCCEEDED

    def is_cancelled(self) -> bool:
        if op := self.operation:
            return op.status is OperationStatus.CANCELLED
        return False

    def is_failed(self) -> bool:
        """Return True if the checkpointed operation is FAILED."""
        op = self.operation
        if not op:
            return False

        return op.status is OperationStatus.FAILED

    def is_stopped(self) -> bool:
        """Return True if the checkpointed operation is STOPPED"""
        op = self.operation
        if not op:
            return False

        return op.status is OperationStatus.STOPPED

    def is_started(self) -> bool:
        """Return True if the checkpointed operation is STARTED."""
        op = self.operation
        if not op:
            return False
        return op.status is OperationStatus.STARTED

    def is_started_or_ready(self) -> bool:
        """Return True if the checkpointed operation is STARTED or READY."""
        op = self.operation
        if not op:
            return False
        return op.status in {OperationStatus.STARTED, OperationStatus.READY}

    def is_pending(self) -> bool:
        """Return True if the checkpointed operation is PENDING."""
        op = self.operation
        if not op:
            return False
        return op.status is OperationStatus.PENDING

    def is_ready(self) -> bool:
        """Return True if the checkpointed operation is READY."""
        op = self.operation
        if not op:
            return False
        return op.status is OperationStatus.READY

    def is_timed_out(self) -> bool:
        """Return True if the checkpointed operation is TIMED_OUT."""
        op = self.operation
        if not op:
            return False
        return op.status is OperationStatus.TIMED_OUT

    def is_terminal(self) -> bool:
        """Return True if the checkpointed operation is in any terminal status."""
        op = self.operation
        if not op:
            return False
        return op.status in _TERMINAL_OPERATION_STATUSES

    def is_replay_children(self) -> bool:
        op = self.operation
        if not op:
            return False
        return op.context_details.replay_children if op.context_details else False

    def raise_operation_error(
        self,
        operation_error_cls: type[DurableOperationError],
        msg: str | None = None,
    ) -> NoReturn:
        """Reconstruct and raise the typed operation error for a FAILED checkpoint.

        The concrete error type is dictated by the operation being replayed and
        supplied by the calling executor (e.g. ``StepError`` for a step). This
        ensures async operations whose checkpoint carries a downstream error type
        (invoke/callback) still surface as the correct per-operation error.
        """
        if self.error is None or not self.error.to_dict():
            err_msg: str = (
                msg
                or "Unknown error. No ErrorObject exists on the Checkpoint Operation."
            )
            raise operation_error_cls(message=err_msg)

        # Reconstruct from the checkpointed ErrorObject. This is the same path the
        # handlers use on the first-run failure, so first run and replay surface
        # an identical error.
        self.error.raise_as_operation_error(operation_error_cls)

    def get_next_attempt_timestamp(self) -> datetime.datetime | None:
        if self.operation and self.operation.step_details:
            return self.operation.step_details.next_attempt_timestamp
        return None


# shared so don't need to create an instance for each not found check
CHECKPOINT_NOT_FOUND = CheckpointedResult.create_not_found()


class ReplayStatus(Enum):
    """Status indicating whether execution is replaying or executing new operations."""

    REPLAY = "replay"
    NEW = "new"


class ExecutionState:
    """Get, set and maintain execution state. This is mutable. Create and check checkpoints.

    Internal to the SDK. Not part of the public API.
    """

    # The semantics of every step whose StepConfig sets none.
    default_step_semantics: StepSemantics = StepSemantics.AT_LEAST_ONCE
    # The retry strategy of every step whose StepConfig sets none.
    # Annotation only, with no class value: an ExecutionState always sets it
    # in __init__. Tests use Mock(spec=ExecutionState), which then has no
    # invented strategy to pass to steps.
    default_retry_strategy: Callable[[Exception, int], RetryDecision] | None

    def __init__(
        self,
        durable_execution_arn: str,
        initial_checkpoint_token: str,
        operations: MutableMapping[str, Operation],
        service_client: DurableServiceClient,
        plugin_executor: PluginExecutor,
        batcher_config: CheckpointBatcherConfig | None = None,
        updated_operation_ids: list[str] | None = None,
        default_step_semantics: StepSemantics = StepSemantics.AT_LEAST_ONCE,
        default_retry_strategy: Callable[[Exception, int], RetryDecision] | None = None,
    ):
        self.durable_execution_arn: str = durable_execution_arn
        self.default_step_semantics = default_step_semantics
        self.default_retry_strategy = default_retry_strategy
        self._current_checkpoint_token: str = initial_checkpoint_token
        self._operations: dict[str, Operation] = dict(operations)
        self._service_client: DurableServiceClient = service_client
        # Invocation-scoped, like this state object itself: PluginHost builds one
        # executor per invocation, so holding it here cannot make one
        # invocation's plugin instances visible to another.
        self._plugin_executor: PluginExecutor = plugin_executor
        self._operations_lock: Lock = Lock()

        # Checkpoint batching configuration
        self._batcher_config: CheckpointBatcherConfig = (
            batcher_config or CheckpointBatcherConfig()
        )

        # Checkpoint batching components
        self._checkpoint_queue: queue.Queue[QueuedOperation | _Signal] = queue.Queue()
        self._overflow_queue: queue.Queue[QueuedOperation] = queue.Queue()
        # Refreshes not yet sent, ordered by earliest_check_time. Producers push
        # and the collector pops, so every access holds _completion_lock.
        self._pending_refreshes: list[tuple[float, int, ScheduledRefresh]] = []
        self._pending_refresh_seq = itertools.count()
        # True while a REFRESH_WAKE is in the queue, so many refreshes make one.
        self._refresh_wake_enqueued = False
        self._checkpointing_stopped: threading.Event = threading.Event()
        self._checkpointing_failed: CompletionEvent = CompletionEvent()
        # Set when a batch carrying the execution's terminal update receives
        # a response with no token. No further checkpoint can succeed afterward.
        self._execution_completed: threading.Event = threading.Event()
        # Set once a checkpoint response omits the token without carrying the
        # execution's own terminal update: this invocation must stop
        # checkpointing and report PENDING.
        self._checkpoint_token_revoked: threading.Event = threading.Event()
        # Serializes the execution-completed check with enqueueing so a checkpoint
        # is never enqueued after _settle_after_execution_completed drains the queue.
        self._completion_lock: Lock = Lock()

        # Concurrency management for parallel operations: parent_id -> {child_operation_ids}
        self._parent_to_children: dict[str, set[str]] = {}

        # Operations whose parent has completed
        self._parent_done: set[str] = set()
        # Map/parallel contexts whose terminal checkpoint has started. Fatal
        # branch errors race terminal parent checkpoints under
        # _parent_done_lock so a detected replay mismatch cannot be lost.
        self._terminal_contexts: set[str] = set()
        self._branch_fatal_errors: dict[str, BaseException] = {}
        self._execution_fatal_error: BaseException | None = None

        # Protects parent_to_children and parent_done. When both state locks are
        # required, acquire _completion_lock before _parent_done_lock.
        self._parent_done_lock: Lock = Lock()

        # Branch thread pools created by concurrency coordinators. A pool
        # abandoned on early completion can still have branches running user
        # code; close() joins every registered pool so no SDK-created thread
        # outlives the invocation (a thread still running at handler return
        # is frozen with the execution environment and resumes mid-flight
        # during the next warm invocation).
        self._branch_pools: list[ThreadPoolExecutor] = []
        self._branch_pools_lock: Lock = Lock()

        # Dedup set so each operation's replay plugin hook fires at most once.
        # Replay status itself is tracked per-context on DurableContext; the
        # context decides WHEN to emit (only while replaying) and calls
        # emit_operation_replay_hook. This set is the firing mechanism only.
        self._replayed_operation_hooks: set[str] = set()
        self._replayed_operation_hooks_lock: Lock = Lock()

        # Operations changed by the backend since the last successful
        # invocation, such as waits, callbacks, invokes, or retry timers that
        # completed while the Lambda was suspended. These are not "replayed"
        # completions: plugins should observe them as operation updates when the
        # replay reaches the operation.
        self._updated_operation_ids: set[str] = set(updated_operation_ids or [])

    @property
    def operations(self) -> dict[str, Operation]:
        """Return a point-in-time snapshot copy of the operations map.

        The returned dict is a copy, so mutating it does not affect execution
        state and iterating it is safe against concurrent updates.
        """
        with self._operations_lock:
            return dict(self._operations)

    def fetch_paginated_operations(
        self,
        initial_operations: list[Operation],
        checkpoint_token: str,
        next_marker: str | None,
        before_publish: Callable[[list[Operation]], None] | None = None,
    ) -> list[Operation]:
        """Add initial operations and fetch all paginated operations from the Durable Functions API. This method is thread_safe.

        The checkpoint_token is passed explicitly as a parameter rather than using the instance variable to ensure thread safety.

        Args:
            initial_operations: initial operations to be added to ExecutionState
            checkpoint_token: checkpoint token used to call Durable Functions API.
            next_marker: a marker indicates that there are paginated operations.
            before_publish: called with the fetched operations right before
                they become readable through get_checkpoint_result. The
                checkpoint loop records the operations' plugin end hooks here,
                so a thread that reads a terminal operation always finds its
                hook recorded.
        Returns:
            List of all operations fetched from the Durable Functions API

        Raises:
            GetExecutionStateError: If the API call fails. The error is logged
                with structured extras before re-raising. Callers are responsible
                for deciding whether to fail the execution or allow Lambda retry
                based on is_retryable().
        """
        all_operations: list[Operation] = (
            initial_operations.copy() if initial_operations else []
        )
        try:
            while next_marker:
                output: StateOutput = self._service_client.get_execution_state(
                    durable_execution_arn=self.durable_execution_arn,
                    checkpoint_token=checkpoint_token,
                    next_marker=next_marker,
                )
                all_operations.extend(output.operations)
                next_marker = output.next_marker
        except GetExecutionStateError as e:
            logger.exception(
                "Durable API error during state fetch.",
                extra=e.build_logger_extras(),
            )
            raise
        finally:
            # Always store whatever operations we successfully fetched
            if all_operations:
                if before_publish is not None:
                    before_publish(all_operations)
                with self._operations_lock:
                    self._operations.update(
                        {op.operation_id: op for op in all_operations}
                    )
        return all_operations

    def get_input_payload(self) -> str | None:
        # It is possible that backend will not provide an execution operation
        # for the initial page of results.
        if not (operations := self.get_execution_operation()):
            return None
        if not (execution_details := operations.execution_details):
            return None
        return execution_details.input_payload

    def get_execution_operation(self) -> Operation | None:
        # invocation id is id of execution operation
        invocation_id = self.durable_execution_arn.split("/")[-1]
        with self._operations_lock:
            candidate = self._operations.get(invocation_id)
        if not candidate:
            # Due to payload size limitations we may have an empty operations list.
            # This will only happen when loading the initial page of results and is
            # expected behaviour. We don't fail, but instead return None
            # as the execution operation does not exist
            msg: str = "No durable operations found in execution state."
            logger.debug(msg)
            return None
        if candidate.operation_type is not OperationType.EXECUTION:
            msg = f"The execution operation in execution state does not have EXECUTION type: {candidate.operation_type}"
            raise DurableExecutionsError(msg)

        return candidate

    def has_prior_operations(self) -> bool:
        """Return True if any non-execution operation already exists.

        Used at execution setup to decide whether this invocation is a replay
        (prior operations were checkpointed in an earlier invocation) versus a
        first invocation. Per-operation replay status is tracked per-context on
        DurableContext, not here.
        """
        with self._operations_lock:
            return any(
                op.operation_type is not OperationType.EXECUTION
                for op in self._operations.values()
            )

    def get_checkpoint_result(
        self, checkpoint_id: str, *, claim_end_hook: bool = True
    ) -> CheckpointedResult:
        """Get checkpoint result.

        Note this does not invoke the Durable Functions API. It only checks
        against the checkpoints currently saved in ExecutionState. The current
        saved checkpoints are from InitialExecutionState as retrieved
        at the start of the current execution/replay (see execution.durable_execution),
        and from each create_checkpoint response.

        Args:
            checkpoint_id: str - id for checkpoint to retrieve.
            claim_end_hook: With plugins, a read of a terminal operation also
                runs, or waits for, the end hook a checkpoint response recorded
                for it during this invocation (see the comment in the body).
                The default. A read that only inspects a checkpoint passes
                False: DurableContext reads the next operation's checkpoint to
                place the replay boundary, and an operation's identity before
                it runs. Neither read consumes the result, so neither takes the
                hook; the read that consumes it does.

        Returns:
            CheckpointedResult with is_succeeded True if the checkpoint exists and its
                status is SUCCEEDED. If the checkpoint exists but its status is not
                SUCCEEDED, or if the checkpoint doesn't exist, then return
                CheckpointedResult with is_succeeded=False,result=None.
        """
        if not self._plugin_executor.has_plugins or not claim_end_hook:
            # checking status are deliberately under a lighter non-serialized lock
            with self._operations_lock:
                checkpoint = self._operations.get(checkpoint_id)
        else:
            # Every thread that consumes a result it did not checkpoint itself
            # reads it here: the operation executors through
            # OperationExecutor._get_checkpoint_result, Callback.result, and
            # the map and parallel coordinators for their branches. So this is
            # where such a thread takes the end hook of an operation a
            # checkpoint response completed during this invocation, to run it
            # before it acts on the result, or to wait for it if another
            # thread owns it. The replay-boundary reads in DurableContext pass
            # claim_end_hook=False and take the branch above: they inspect the
            # checkpoint without consuming the result, so the hook stays for
            # the read that does, on the thread that does. The checkpoint
            # loop records the hook before it publishes the operation, so a
            # reader that sees the terminal state finds the hook. The read and
            # the decision happen under the plugin executor's claim lock,
            # which every claim takes, so no other thread's claim is decided
            # between the two. Only a terminal read takes a hook: a read of
            # the older, non-terminal state did not see the completion. The
            # hook itself runs below, outside every lock.
            claim: _EndHookClaim | None = None
            with self._plugin_executor.claim_lock:
                with self._operations_lock:
                    checkpoint = self._operations.get(checkpoint_id)
                if checkpoint and checkpoint.status in _TERMINAL_OPERATION_STATUSES:
                    claim = self._plugin_executor.take_end_hook(checkpoint_id)
            if claim is not None:
                claim.run()

        if checkpoint:
            return CheckpointedResult.create_from_operation(checkpoint)

        return CHECKPOINT_NOT_FOUND

    def emit_operation_replay_hook(self, operation: Operation) -> None:
        """Fire the replay plugin hook at most once for an operation.

        This is the firing *mechanism* only. The caller (DurableContext) decides
        *when* to call it — i.e. only while that context is replaying — since
        replay status is tracked per-context, not globally on ExecutionState.

        EXECUTION and READY operations never emit. The first call for a given
        operation id fires `on_operation_replay`; subsequent calls are no-ops.
        """
        if operation.operation_type is OperationType.EXECUTION:
            return
        if operation.status is OperationStatus.READY:
            return

        with self._replayed_operation_hooks_lock:
            if operation.operation_id in self._replayed_operation_hooks:
                return
            self._replayed_operation_hooks.add(operation.operation_id)

        self._plugin_executor.on_operation_replay(operation)

    def provide_propagation_metadata(
        self, identifier: OperationIdentifier, target_function_name: str
    ) -> PropagationMetadata:
        """Collect metadata for a new operation before its START is checkpointed."""
        return self._plugin_executor.provide_propagation_metadata(
            PropagationInput(
                execution_arn=self.durable_execution_arn,
                operation_id=identifier.operation_id,
                parent_operation_id=identifier.parent_id,
                target_function_name=target_function_name,
            )
        )

    def emit_child_context_end_hook(
        self,
        operation_identifier: OperationIdentifier,
        status: OperationStatus,
        *,
        error: ErrorObject | None = None,
        is_replayed: bool = False,
    ) -> None:
        """Fire a terminal hook for a child context completed without a checkpoint."""
        self._plugin_executor.on_child_context_end(
            operation_identifier,
            status,
            error=error,
            is_replayed=is_replayed,
        )

    def is_operation_updated_since_last_invocation(self, operation_id: str) -> bool:
        """Return True if the invocation input lists the operation as updated.

        ``UpdatedOperationIds`` names the operations that changed since the
        last successful invocation.
        """
        return operation_id in self._updated_operation_ids

    def emit_operation_update_hook(self, operation: Operation) -> None:
        """Fire the plugin update hook for an operation the input lists as updated.

        This method is safe to call for any operation. It emits only for
        operations listed in UpdatedOperationIds.
        """
        if not self.is_operation_updated_since_last_invocation(operation.operation_id):
            return
        if operation.operation_type is OperationType.EXECUTION:
            return

        self._plugin_executor.on_operation_update(operation)

    def _reject_if_execution_completed(
        self, operation_update: OperationUpdate | None
    ) -> None:
        """Raise OrphanedChildException when the execution has already completed.

        Called before dispatching the START hook and again inside
        _completion_lock: the first keeps an orphaned operation from emitting a
        START with no matching completion, the second closes the race with a
        concurrent completion.
        """
        if not self._execution_completed.is_set():
            return
        operation_id: str = (
            operation_update.operation_id if operation_update is not None else ""
        )
        raise OrphanedChildException(
            "Execution already completed; checkpoint will not be processed.",
            operation_id=operation_id,
        )

    def _reject_if_parent_done(self, operation_update: OperationUpdate) -> None:
        """Raise OrphanedChildException when the operation is orphaned.

        Must be called while holding _parent_done_lock so the check can be
        linearized with parent completion and, at the final call site, enqueue.
        """
        if operation_update.operation_id not in self._parent_done:
            return
        logger.debug(
            "Rejecting checkpoint for operation %s - parent is done",
            operation_update.operation_id,
        )
        raise OrphanedChildException(
            "Parent context completed, child operation cannot checkpoint",
            operation_id=operation_update.operation_id,
        )

    @property
    def is_checkpoint_token_revoked(self) -> bool:
        """Return whether the service has withdrawn this invocation's checkpoint token."""
        return self._checkpoint_token_revoked.is_set()

    def raise_if_checkpointing_failed(self) -> None:
        """Raise the BackgroundThreadError of a failed checkpoint batch, if any."""
        if self._checkpointing_failed.is_set():
            self._checkpointing_failed.wait()

    def pause_execution(self, request: PauseExecutionRequest) -> bool:
        """Ask the service to pause this durable execution.

        Experimental; may change or be removed in a future release.

        Returns:
            True if the service client sent the request. False if the client
            does not support pausing.

        Raises:
            Exception: Any error from the service client, unchanged.
        """
        client = self._service_client
        if not isinstance(client, PausableDurableServiceClient):
            return False
        client.pause_durable_execution(self.durable_execution_arn, request)
        return True

    def _reject_if_checkpoint_token_revoked(self) -> None:
        """Raise SuspendExecution if the checkpoint token is gone."""
        if not self._checkpoint_token_revoked.is_set():
            return
        raise SuspendExecution(
            "Checkpoint token revoked by the service; ending invocation with PENDING."
        )

    def create_checkpoint(
        self,
        operation_update: OperationUpdate | None = None,
        is_sync: bool = True,  # noqa: FBT001, FBT002
    ) -> None:
        """Create a checkpoint with optional synchronous behavior.

        This method enqueues a checkpoint operation for processing by the background
        batching thread. By default, the operation is synchronous (blocking) to ensure
        the checkpoint is persisted before continuing. For performance-critical paths
        where immediate confirmation is not required, set is_sync=False.

        Synchronous checkpoints (is_sync=True, default):
        - Block the caller until the checkpoint is processed by the background thread
        - Ensure the checkpoint is persisted before continuing
        - Safe default for correctness
        - Use cases: Most operations requiring confirmation before proceeding

        Asynchronous checkpoints (is_sync=False, opt-in):
        - Return immediately without waiting for the checkpoint to complete
        - Performance optimization for specific use cases
        - Use cases: observability checkpoints, fire-and-forget operations

        When to use synchronous checkpoints (is_sync=True, default):
        1. Step START with AT_MOST_ONCE semantics - prevents duplicate execution
        2. Operation completion (SUCCEED/FAIL) - ensures state persisted before returning
        3. Retry operations - ensures retry state recorded before continuing
        4. Callback START - must wait for API to generate callback ID
        5. Invoke START - ensures chained invoke recorded before proceeding
        6. Child context results - ensures results persisted before returning
        7. Large results - ensures results saved before returning to caller
        8. Wait for condition completion - ensures state recorded before proceeding
        9. Most operations - safe default

        When to use asynchronous checkpoints (is_sync=False, opt-in):
        1. Step START with AT_LEAST_ONCE semantics - performance optimization
        2. Child context START - fire-and-forget for performance
        3. Wait for condition START - observability only, no blocking needed
        4. Any checkpoint where immediate confirmation is not required AND performance matters

        Args:
            operation_update: The checkpoint to create. If None, creates an empty
                            checkpoint to get a fresh checkpoint token and updated
                            operations list.
            is_sync: If True (default), blocks until the checkpoint is processed.
                    If False, returns immediately without blocking for performance.

        Raises:
            OrphanedChildException: If the operation's parent context has already
                completed, or the execution itself has already completed, so the
                checkpoint cannot be processed.
            BackgroundThreadError: If background checkpoint processing has failed;
                the stored failure is re-raised to the caller. For a synchronous
                checkpoint, a later background failure also surfaces here through
                the completion event.
            SuspendExecution: If a checkpoint response did not include a
                checkpoint token and this invocation must stop and answer PENDING.

        Examples:
            # Synchronous checkpoint (default, safe)
            execution_state.create_checkpoint(operation_update)

            # Explicit synchronous checkpoint
            execution_state.create_checkpoint(operation_update, is_sync=True)

            # Asynchronous checkpoint (opt-in for performance)
            execution_state.create_checkpoint(operation_update, is_sync=False)

            # Empty checkpoint (sync by default)
            execution_state.create_checkpoint()

            # Empty checkpoint (async for performance)
            execution_state.create_checkpoint(is_sync=False)
        """
        # if this is CONTEXT complete, mark incomplete descendants as orphans so the children can't complete after the parent
        if operation_update is not None:
            # Use single lock to coordinate completion and checkpoint validation
            with self._parent_done_lock:
                # Build parent-to-children map as operations are created
                if operation_update.parent_id:
                    if operation_update.parent_id not in self._parent_to_children:
                        self._parent_to_children[operation_update.parent_id] = set()
                    self._parent_to_children[operation_update.parent_id].add(
                        operation_update.operation_id
                    )

                # Handle CONTEXT completion - mark descendants while holding lock
                if (
                    operation_update.operation_type == OperationType.CONTEXT
                    and operation_update.action
                    in {OperationAction.SUCCEED, OperationAction.FAIL}
                ):
                    if fatal_error := self._branch_fatal_errors.get(
                        operation_update.operation_id
                    ):
                        raise fatal_error
                    self._terminal_contexts.add(operation_update.operation_id)
                    self._mark_orphans(operation_update.operation_id)

                # Check if this operation's parent is done
                self._reject_if_parent_done(operation_update)

        # Check if background checkpointing has failed
        if self._checkpointing_failed.is_set():
            # This will raise the stored BackgroundThreadError
            self._checkpointing_failed.wait()

        # Reject a late checkpoint before dispatching the START hook, so an
        # orphaned operation does not emit a START with no matching completion
        # (mirrors the parent-done check above). The _completion_lock block below
        # re-checks to close the race with a concurrent completion.
        #
        # Check token revocation before execution completion. Parent completion
        # and background checkpoint failure have already been checked above.
        self._reject_if_checkpoint_token_revoked()
        self._reject_if_execution_completed(operation_update)

        # Conditionally create completion event based on is_sync parameter
        completion_event: CompletionEvent | None = (
            CompletionEvent() if is_sync else None
        )

        if operation_update is not None:
            # Read the one entry under the lock. self.operations would copy the
            # whole map on every checkpoint to look up a single operation.
            with self._operations_lock:
                previous_operation = self._operations.get(operation_update.operation_id)
            # Dispatch before queueing so START strictly precedes any user
            # function attempt, regardless of checkpoint synchronization mode.
            self._plugin_executor.on_operation_action(
                operation_update,
                previous_operation=previous_operation,
            )

        # Create wrapper object for queue
        queued_op = QueuedOperation(operation_update, completion_event)

        # Enqueue under the same lock the background loop holds while it stops and
        # drains the queue - on completion via _settle_after_execution_completed, or
        # on failure in the exception handler. Re-check both terminal conditions
        # inside the lock so a checkpoint is never enqueued after a drain and left
        # with a waiter that blocks forever. Acquire _parent_done_lock inside
        # _completion_lock and hold both through queue insertion so parent completion
        # cannot mark the operation orphaned between the final check and enqueue.
        with self._completion_lock:
            if self._checkpointing_failed.is_set():
                # Raises the stored BackgroundThreadError.
                self._checkpointing_failed.wait()
            self._reject_if_checkpoint_token_revoked()
            self._reject_if_execution_completed(operation_update)
            if operation_update is None:
                self._checkpoint_queue.put(queued_op)
            else:
                with self._parent_done_lock:
                    self._reject_if_parent_done(operation_update)
                    self._checkpoint_queue.put(queued_op)

        # Conditionally wait for completion based on is_sync parameter
        if is_sync:
            logger.debug("Enqueued checkpoint operation for synchronous processing")
            if completion_event is None:  # pragma: no cover
                # this shouldn't ever be possible
                msg: str = "completion_event must be set for synchronous execution"
                raise DurableExecutionsError(msg)

            # Wait for completion - will raise BackgroundThreadError if background thread fails
            try:
                completion_event.wait()
            finally:
                # This thread now observes the operation's result, so it runs
                # the operation's end hook, if the response recorded one,
                # before the operation returns or raises to user code. The
                # hook therefore follows this operation's user-function hooks
                # and precedes this thread's next operation. A wait that
                # raises was woken by a failed, revoked or settled batch. A
                # revoked or settled batch records nothing. A failed batch
                # records nothing either, except when the failure is in
                # fetching a later page: the pages already fetched are
                # recorded and published, so a hook can run here while the
                # BackgroundThreadError propagates, which is the order the
                # hook would have had on a successful batch.
                if operation_update is not None:
                    self._plugin_executor.claim_end_hook(
                        operation_update.operation_id, waiter=True
                    )
        else:
            logger.debug("Enqueued checkpoint operation for asynchronous processing")

    def schedule_refresh(self, earliest_check_time: float) -> ScheduledRefresh:
        """Enqueue a delayed empty checkpoint and return at once.

        The collector holds it until earliest_check_time, then sends it with
        every other one due at that time in one request, however far apart they
        were requested. One requested after its time joins the next batch. The
        caller waits on the handle when it needs the refreshed operations, and
        cancels it if it stops needing them.

        Raises:
            SuspendExecution: If a checkpoint response did not include a
                checkpoint token and this invocation must stop and answer PENDING.
        """
        refresh = ScheduledRefresh(earliest_check_time, CompletionEvent())
        with self._completion_lock:
            if self._checkpointing_failed.is_set():
                self._checkpointing_failed.wait()
            self._reject_if_checkpoint_token_revoked()
            self._reject_if_execution_completed(None)
            if self._checkpointing_stopped.is_set():
                raise OrphanedChildException(
                    "Checkpointing stopped. The refresh will not be processed.",
                    operation_id="",
                )
            heapq.heappush(
                self._pending_refreshes,
                (earliest_check_time, next(self._pending_refresh_seq), refresh),
            )
            if not self._refresh_wake_enqueued:
                self._refresh_wake_enqueued = True
                self._checkpoint_queue.put(_Signal.REFRESH_WAKE)
        return refresh

    def _consume_refresh_wake(self) -> None:
        with self._completion_lock:
            self._refresh_wake_enqueued = False

    @staticmethod
    def _settle_cancelled_refresh(refresh: ScheduledRefresh) -> None:
        # Nobody waits on a cancelled refresh by contract. Setting the event
        # keeps a waiter that broke the contract from blocking forever.
        refresh.completion_event.set()

    def _seconds_until_next_refresh(self, now: float) -> float | None:
        # A cancelled refresh must not set the wake time. Each needless wake
        # would extend the collection by one more read.
        with self._completion_lock:
            while (
                self._pending_refreshes and self._pending_refreshes[0][2].is_cancelled()
            ):
                self._settle_cancelled_refresh(
                    heapq.heappop(self._pending_refreshes)[2]
                )
            if not self._pending_refreshes:
                return None
            return self._pending_refreshes[0][0] - now

    def _add_due_refreshes(self, batch: _BatchAccumulator, now: float) -> int:
        """Move every refresh whose time has come into the batch. Returns how many."""
        added = 0
        with self._completion_lock:
            while self._pending_refreshes and self._pending_refreshes[0][0] <= now:
                refresh = heapq.heappop(self._pending_refreshes)[2]
                if refresh.is_cancelled():
                    self._settle_cancelled_refresh(refresh)
                    continue
                batch.add(QueuedOperation(None, refresh.completion_event))
                added += 1
        return added

    def _drain_pending_refreshes(self) -> list[ScheduledRefresh]:
        """Take every unsent refresh. The caller holds _completion_lock."""
        drained = [entry[2] for entry in self._pending_refreshes]
        self._pending_refreshes.clear()
        return drained

    def create_checkpoint_sync(
        self,
        operation_update: OperationUpdate | None = None,
    ) -> None:
        """Create a synchronous checkpoint that raises original errors instead of BackgroundThreadError.

        This method is identical to create_checkpoint(is_sync=True) except that if the background
        checkpoint processing fails, it raises the original exception directly instead of wrapping
        it in a BackgroundThreadError.

        This is useful in execution contexts where you want the original checkpoint error to
        propagate (e.g., CheckpointError, RuntimeError) rather than the wrapped BackgroundThreadError.
        The method always blocks until the checkpoint is processed.

        Args:
            operation_update: The checkpoint to create. If None, creates an empty checkpoint.

        Raises:
            The original exception from the background checkpoint processing if it fails,
            unwrapped from BackgroundThreadError (e.g., CheckpointError, RuntimeError).

        Example:
            # Instead of getting BackgroundThreadError wrapping a CheckpointError:
            execution_state.create_checkpoint_sync(operation_update)
            # Raises CheckpointError directly
        """
        try:
            self.create_checkpoint(operation_update, is_sync=True)
        except BackgroundThreadError as bg_error:
            # Background checkpoint system failed - unwrap the original error
            logger.exception("Checkpoint processing failed - unwrapping original error")
            self.stop_checkpointing()
            # Raise the original exception unwrapped
            raise bg_error.source_exception from bg_error

    def _mark_orphans(self, context_id: str) -> None:
        """Mark all descendants (direct and transitive) as orphaned.

        This method uses BFS (Breadth-First Search) to recursively collect all
        descendants of the given context operation and marks them as orphaned.
        Once marked, these operations will be rejected if they attempt to checkpoint.

        Must be called while holding _parent_done_lock.

        Args:
            context_id: The operation ID of the CONTEXT that has completed
        """
        # Collect all descendants recursively using BFS
        all_descendants = set()
        # Start with root
        to_process: set[str] = {context_id}

        while to_process:
            current_id = to_process.pop()

            # Skip if already processed (avoid cycles, though shouldn't happen)
            if current_id in all_descendants:
                continue

            all_descendants.add(current_id)

            # Add all direct children to processing queue
            direct_children = self._parent_to_children.get(current_id, set())
            to_process.update(direct_children)

        # Remove the root itself (we only want descendants)
        all_descendants.discard(context_id)

        # Mark all descendants as orphaned
        self._parent_done.update(all_descendants)
        logger.debug(
            "Marked %d descendants as parent-done for context %s",
            len(all_descendants),
            context_id,
        )

    def checkpoint_batches_forever(self) -> None:
        """Single background thread that batches operations and processes results.

        Collects queued operations into batches, persists each batch with one API
        call, refreshes execution state from the response, and wakes the batch's
        waiters. The checkpoint token is held locally and advanced after each
        successful batch.

        The loop stops when shutdown is signaled (stop_checkpointing), the
        execution completes, the checkpoint token is revoked, or a batch fails.

        A response without a token means completion only when the submitted
        batch carries the execution's terminal update. Otherwise, it means
        token revocation, and this invocation must report PENDING.

        Completion, revocation, and failure drain remaining queued operations.
        Their waiters receive OrphanedChildException on completion,
        SuspendExecution on revocation, or BackgroundThreadError on failure.

        On a plain shutdown signal the loop first sends the operations still
        queued. These are asynchronous checkpoints, since the main thread
        blocks on every synchronous one. One of them can be the SUCCEED of an
        AT_LEAST_ONCE_ASYNC step, which must be saved before the invocation
        returns.
        """
        # Keep checkpoint token as local variable in the loop
        current_checkpoint_token: str = self._current_checkpoint_token

        while not self._is_shut_down():
            # Collect operations into a batch
            try:
                batch: list[QueuedOperation] = self._collect_checkpoint_batch()
            except _BatchCollectionError as e:
                logger.exception("Checkpoint batch collection failed")
                self._fail_checkpointing(e.error, e.operations)
                break

            if batch:
                # Extract OperationUpdates, excluding empty checkpoints from API call
                updates: list[OperationUpdate] = []
                empty_count = 0

                for q in batch:
                    if q.operation_update is not None:
                        updates.append(q.operation_update)
                    else:
                        empty_count += 1

                logger.debug(
                    "Sending %d OperationUpdates out of %d operations, excluding %d empty checkpoints",
                    len(updates),
                    len(batch),
                    empty_count,
                )

                try:
                    # Make API call with batched operations
                    output: CheckpointOutput = self._service_client.checkpoint(
                        durable_execution_arn=self.durable_execution_arn,
                        checkpoint_token=current_checkpoint_token,
                        updates=updates,
                        client_token=None,
                    )

                    logger.debug("Checkpoint batch processed successfully")

                    # A checkpoint response can omit the token for several reasons.
                    # 1. If the accepted batch carries the execution's own terminal update (operation type
                    #   EXECUTION), the execution is already finished.
                    # 2. The execution failed because a quota limit was exceeded. The invocation
                    #   will harmlessly report PENDING and the execution will remain FAILED.
                    # 3. Otherwise, the missing token means this invocation
                    #   must stop checkpointing and report PENDING instead.
                    #   This applies whether the batch carries other, non-terminal updates or none
                    #   at all (e.g. an all-refresh batch).
                    execution_completed: bool = False
                    if output.checkpoint_token:
                        current_checkpoint_token = output.checkpoint_token
                    elif any(
                        update.operation_type is OperationType.EXECUTION
                        for update in updates
                    ):
                        execution_completed = True
                    else:
                        self._handle_revoked_checkpoint_token(batch)
                        break

                    # Each read of self.operations copies the whole map, and only
                    # plugins use these copies. So take the snapshots, and call
                    # the hook, only when a plugin is registered.
                    has_plugins = self._plugin_executor.has_plugins
                    previous_operations = self.operations if has_plugins else None

                    # Fetch new operations from the API before unblocking sync
                    # waiters. On completion the token is consumed, so skip
                    # pagination (which would reuse the spent token) and record
                    # only the operations the terminal response carries inline.
                    fetch_marker: str | None = (
                        None
                        if execution_completed
                        else output.new_execution_state.next_marker
                    )
                    # No plugin hook runs on this thread. The response's end
                    # hooks are recorded before its operations become readable,
                    # so the thread that observes a terminal result (the waiter
                    # woken below, or a later reader in get_checkpoint_result)
                    # finds the hook and runs it before it acts on the result.
                    # A hook whose operation has a waiter in this batch is
                    # reserved for that waiter.
                    waited_for = {
                        queued_op.operation_update.operation_id
                        for queued_op in batch
                        if queued_op.operation_update is not None
                        and queued_op.completion_event is not None
                    }
                    updated_operations = self.fetch_paginated_operations(
                        output.new_execution_state.operations,
                        current_checkpoint_token,
                        fetch_marker,
                        before_publish=(
                            functools.partial(
                                self._plugin_executor.record_end_hooks,
                                waited_for=waited_for,
                            )
                            if has_plugins
                            else None
                        ),
                    )
                    if previous_operations is not None:
                        # The change hook describes the whole response, so it
                        # goes to the plugin change thread; it is submitted
                        # before the waiters wake so that it is pending before
                        # the invocation can end.
                        self._plugin_executor.record_change(
                            updated_operations,
                            self.operations,
                            previous_operations,
                        )

                    # Signal completion for any synchronous operations
                    for queued_op in batch:
                        if queued_op.completion_event is not None:
                            queued_op.completion_event.set()

                    if execution_completed:
                        # The execution is complete; no further checkpoint can
                        # succeed. Stop the loop and settle any still-queued
                        # operations (e.g. from orphaned concurrent branches) so
                        # their waiters do not block and no further checkpoint
                        # request is issued with the consumed token.
                        self._settle_after_execution_completed()
                        break
                except Exception as e:
                    logger.exception("Checkpoint batch processing failed")
                    self._fail_checkpointing(e, batch)
                    # Exit the loop - error has been signaled to main thread via completion events
                    break

        # A refresh still pending at shutdown will never be sent. Its caller, if
        # one is waiting, must not block forever. Settle it as orphaned. The lock
        # orders this against schedule_refresh, which refuses once stopped.
        with self._completion_lock:
            unsent_refreshes = self._drain_pending_refreshes()
        for refresh in unsent_refreshes:
            refresh.completion_event.set(
                OrphanedChildException(
                    "Checkpointing stopped before the refresh time.",
                    operation_id="",
                )
            )

        logger.debug("Background checkpoint processing stopped")

    def _fail_checkpointing(
        self, error: Exception, batch: list[QueuedOperation]
    ) -> None:
        """Wake all blocked threads with the error and stop future checkpoints.

        The batch is already dequeued, so no producer can race its events.
        """
        bg_error: BackgroundThreadError = BackgroundThreadError(
            "Checkpoint creation failed", error
        )
        for queued_op in batch:
            if queued_op.completion_event is not None:
                queued_op.completion_event.set(bg_error)

        # Drain the queues and set the failure flag under the completion
        # lock so a concurrent create_checkpoint either observes the
        # failure and raises, or has its operation drained here - never
        # enqueued after the drain and left blocked.
        with self._completion_lock:
            for queued_op in self._drain_unsent_operations():
                if queued_op.completion_event is not None:
                    queued_op.completion_event.set(bg_error)

            for refresh in self._drain_pending_refreshes():
                refresh.completion_event.set(bg_error)

            # Future checkpoint attempts fail immediately.
            self._checkpointing_failed.set(bg_error)

    def _drain_unsent_operations(self) -> list[QueuedOperation]:
        """Take queued operations, overflow first. The caller holds _completion_lock."""
        unsent: list[QueuedOperation] = []
        for pending_queue in (self._overflow_queue, self._checkpoint_queue):
            while not pending_queue.empty():
                try:
                    item = pending_queue.get_nowait()
                except queue.Empty:
                    break
                if isinstance(item, QueuedOperation):
                    unsent.append(item)
        return unsent

    def _settle_after_execution_completed(self) -> None:
        """Stop checkpointing and settle queued operations after the execution ends.

        Called when a checkpoint response omits the token on a terminal batch,
        which the service does only when it completes the execution. Any operation
        still queued belongs to work that can no longer be checkpointed (typically
        an orphaned concurrent branch), so its waiter is settled with
        OrphanedChildException rather than left blocking or sent with the consumed
        token.
        """
        with self._completion_lock:
            self._execution_completed.set()
            self._checkpointing_stopped.set()

            orphaned = OrphanedChildException(
                "Execution already completed; checkpoint will not be processed.",
                operation_id="",
            )
            for refresh in self._drain_pending_refreshes():
                refresh.completion_event.set(orphaned)
            for queued_op in self._drain_unsent_operations():
                if queued_op.completion_event is not None:
                    operation_id: str = (
                        queued_op.operation_update.operation_id
                        if queued_op.operation_update is not None
                        else ""
                    )
                    queued_op.completion_event.set(
                        OrphanedChildException(
                            "Execution already completed; checkpoint will not be processed.",
                            operation_id=operation_id,
                        )
                    )

    def _handle_revoked_checkpoint_token(self, batch: list[QueuedOperation]) -> None:
        """Stop checkpointing after a checkpoint response omits the token.

        Called when a checkpoint response omits the token on a batch that does
        not carry the execution's own terminal update: this invocation must
        stop checkpointing and report PENDING rather than treat the missing
        token as completion.
        """
        logger.warning(
            "Checkpoint token revoked by the service mid-invocation for %s. Ending "
            "this invocation with PENDING; %d accepted update(s) in this batch "
            "remain durable, unsent work is abandoned.",
            self.durable_execution_arn,
            sum(1 for queued_op in batch if queued_op.operation_update is not None),
        )
        with self._completion_lock:
            self._checkpoint_token_revoked.set()
            self._checkpointing_stopped.set()

            suspend = SuspendExecution(
                "Checkpoint token revoked by the service; ending invocation "
                "with PENDING."
            )

            for refresh in self._drain_pending_refreshes():
                refresh.completion_event.set(suspend)

            unsent = self._drain_unsent_operations()
            for queued_op in [*batch, *unsent]:
                if queued_op.completion_event is not None:
                    queued_op.completion_event.set(suspend)

    def stop_checkpointing(self) -> None:
        """Signal background thread to stop checkpointing.

        This method sets the checkpointing stopped event, which signals the background
        thread to exit. The thread first sends the async checkpoints still in the queue,
        such as the SUCCEED of an AT_LEAST_ONCE_ASYNC step. All synchronous checkpoints
        will have already completed before this is called.
        """
        logger.debug("Signaling background thread to stop checkpointing")
        self._checkpointing_stopped.set()

    def _is_shut_down(self) -> bool:
        """Return True once shutdown is signaled and no queued operation is left."""
        return (
            self._checkpointing_stopped.is_set()
            and self._checkpoint_queue.empty()
            and self._overflow_queue.empty()
        )

    def register_branch_pool(self, pool: ThreadPoolExecutor) -> None:
        """Register a branch thread pool for joining at invocation end.

        Concurrency coordinators register their pool on creation. close()
        joins every registered pool before stopping the checkpoint batcher,
        so branches abandoned by early completion finish (or unwind on
        OrphanedChildException at their next checkpoint attempt) before the
        invocation returns.
        """
        with self._branch_pools_lock:
            self._branch_pools.append(pool)

    @property
    def execution_fatal_error(self) -> BaseException | None:
        """The first error recorded to fail the execution, or ``None``."""
        return self._execution_fatal_error

    def record_execution_fatal_error(self, error: BaseException) -> None:
        """Record an error that fails the execution even if user code catches it.

        The first error wins. The invocation raises it after the handler
        returns, so the execution ends FAILED instead of SUCCEEDED.
        """
        if self._execution_fatal_error is None:
            self._execution_fatal_error = error

    def record_branch_fatal_error(
        self, parent_operation_id: str, error: BaseException
    ) -> bool:
        """Retain a fatal branch error until its parent context checkpoints.

        Returns False when the parent terminal checkpoint already won the
        race, making the reporting branch an orphan. Otherwise the first fatal
        error is retained and raised before the parent can checkpoint a
        terminal result.
        """
        with self._parent_done_lock:
            if parent_operation_id in self._terminal_contexts:
                return False
            self._branch_fatal_errors.setdefault(parent_operation_id, error)
            return True

    def _collect_checkpoint_batch(self) -> list[QueuedOperation]:
        """Collect the operations for one checkpoint request.

        Intake order is the overflow queue, then refreshes whose time has come,
        then the main queue. The first read blocks until an operation arrives, a
        refresh comes due, or shutdown is signalled. Later reads wait
        _BLOCKED_CALLER_WAIT_SECONDS once the batch holds a sync checkpoint,
        because that caller is blocked and cannot add work, and otherwise up to
        max_batch_time_seconds.

        A refresh waits in the heap until its earliest_check_time, so refreshes
        due at the same time share one request. The final due check seals the
        batch. A refresh scheduled after it joins the next batch.

        Returns the operations for the request, or an empty list at shutdown.
        """
        batch = _BatchAccumulator(self._batcher_config)
        self._drain_overflow(batch)
        self._add_due_refreshes(batch, time.time())

        if batch.is_empty() and not self._wait_for_first_operation(batch):
            return []

        deadline = time.time() + self._batcher_config.max_batch_time_seconds
        while not batch.is_full() and not self._is_shut_down():
            now = time.time()
            self._add_due_refreshes(batch, now)
            timeout = self._read_timeout(batch, now, deadline)
            if timeout <= 0:
                break
            try:
                item = self._checkpoint_queue.get(timeout=timeout)
            except queue.Empty:
                # A due refresh can end the read early. Keep collecting only if one
                # joined, so refreshes due within one wait share the batch.
                if self._add_due_refreshes(batch, time.time()):
                    continue
                break
            self._checkpoint_queue.task_done()
            if isinstance(item, _Signal):
                self._consume_refresh_wake()
                continue
            size = self._operation_size(item, batch)
            if not batch.fits(size):
                self._overflow_queue.put(item)
                logger.debug(
                    "Batch size limit reached, moving operation to overflow queue"
                )
                break
            batch.add(item, size)

        self._add_due_refreshes(batch, time.time())

        empty_count = sum(1 for q in batch.operations if q.operation_update is None)
        logger.debug(
            "Collected batch of %d operations (%d effective, %d non-empty, %d empty), total size: %d bytes",
            len(batch.operations),
            batch.effective_count,
            len(batch.operations) - empty_count,
            empty_count,
            batch.total_size,
        )
        return batch.operations

    def _drain_overflow(self, batch: _BatchAccumulator) -> None:
        """Take operations left over from earlier batches, oldest first."""
        try:
            while not batch.is_full():
                op = self._overflow_queue.get_nowait()
                size = self._operation_size(op, batch)
                if not batch.fits(size):
                    self._overflow_queue.put(op)
                    break
                batch.add(op, size)
        except queue.Empty:
            pass

    def _wait_for_first_operation(self, batch: _BatchAccumulator) -> bool:
        """Block until the batch has an operation. Returns False at shutdown."""
        while not self._is_shut_down():
            now = time.time()
            timeout = _STOP_SIGNAL_POLL_SECONDS
            until_refresh = self._seconds_until_next_refresh(now)
            if until_refresh is not None:
                timeout = max(0.0, min(timeout, until_refresh))
            try:
                item = self._checkpoint_queue.get(timeout=timeout)
            except queue.Empty:
                if self._add_due_refreshes(batch, time.time()):
                    return True
                continue
            self._checkpoint_queue.task_done()
            if isinstance(item, _Signal):
                self._consume_refresh_wake()
                continue
            # The first operation is never refused for size; see fits().
            batch.add(item, self._operation_size(item, batch))
            return True
        return False

    def _read_timeout(
        self, batch: _BatchAccumulator, now: float, deadline: float
    ) -> float:
        timeout = min(deadline - now, _STOP_SIGNAL_POLL_SECONDS)
        until_refresh = self._seconds_until_next_refresh(now)
        if until_refresh is not None:
            timeout = min(timeout, until_refresh)
        if batch.has_blocked_caller:
            timeout = min(timeout, _BLOCKED_CALLER_WAIT_SECONDS)
        return timeout

    def _operation_size(self, item: QueuedOperation, batch: _BatchAccumulator) -> int:
        """Size an operation taken off a queue for the batch.

        A sizing error is raised as _BatchCollectionError with the item and the
        batch so far. These are already dequeued, so the caller must fail them.
        """
        try:
            return self._calculate_operation_size(item)
        except Exception as e:
            raise _BatchCollectionError(e, [*batch.operations, item]) from e

    @staticmethod
    def _calculate_operation_size(queued_op: QueuedOperation) -> int:
        """Calculate the serialized size of a queued operation for batching limits.

        Uses JSON serialization to estimate the size of the operation update. Empty
        checkpoints (None operation_update) have zero size.

        Args:
            queued_op: The queued operation to calculate size for

        Returns:
            Size in bytes of the serialized operation, or 0 for empty checkpoints
        """
        # Empty checkpoints have no size
        if queued_op.operation_update is None:
            return 0

        # Use JSON serialization to estimate size
        serialized = json.dumps(queued_op.operation_update.to_dict()).encode("utf-8")
        return len(serialized)

    def close(self):
        """Release invocation-scoped resources.

        Joins still-running branch threads BEFORE stopping the checkpoint
        batcher: a branch blocked on an in-flight synchronous checkpoint
        needs the batcher alive to receive its response (a rejection for an
        orphaned branch) and unwind. Stopping the batcher first would
        deadlock that branch until the Lambda timeout.

        Drains registrations until no pools remain: a branch joined in one
        batch can start a nested map or parallel operation, whose
        coordinator registers a new pool mid-join. The lock is never held
        across shutdown(wait=True), so those registrations do not block.
        """
        while True:
            with self._branch_pools_lock:
                pools: list[ThreadPoolExecutor] = list(self._branch_pools)
                self._branch_pools.clear()
            if not pools:
                break
            for pool in pools:
                pool.shutdown(wait=True)
        self.stop_checkpointing()

    def wrap_user_function(
        self,
        user_function: Callable,
        operation_identifier: OperationIdentifier,
        is_replay_children: bool = False,
        attempt: int | None = None,
    ):
        @functools.wraps(user_function)
        def wrapper(*args, **kwargs):
            start_info = self._plugin_executor.on_user_function_start(
                operation_identifier, is_replay_children, attempt
            )
            outcome = UserFunctionOutcome.INCOMPLETE
            error = None
            try:
                result = user_function(*args, **kwargs)
            except Exception as exception:
                outcome = UserFunctionOutcome.FAILED
                error = ErrorObject.from_exception(exception)
                raise
            else:
                outcome = UserFunctionOutcome.SUCCEEDED
                return result
            finally:
                # Runs on the thread that executed the user function, which is
                # the only thread that can release state bound to it.
                self._plugin_executor.on_user_function_end(
                    start_info, error, outcome=outcome
                )

        return wrapper
