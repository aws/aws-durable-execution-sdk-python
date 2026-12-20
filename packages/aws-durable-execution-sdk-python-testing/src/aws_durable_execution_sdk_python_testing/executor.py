"""Execution life-cycle logic."""

from __future__ import annotations

import asyncio
import logging
import math
import threading
import time
import uuid
from concurrent.futures import wait
from dataclasses import replace
from datetime import datetime
from typing import TYPE_CHECKING, assert_never

from aws_durable_execution_sdk_python.execution import (
    DurableExecutionInvocationInput,
    DurableExecutionInvocationOutput,
    InvocationStatus,
)
from aws_durable_execution_sdk_python.lambda_service import (
    ErrorObject,
    Operation,
    OperationAction,
    OperationUpdate,
    OperationStatus,
    OperationType,
    CallbackOptions,
    CallbackTimeoutType,
    DistributedMapDetails,
    DistributedMapOptions,
    StepDetails,
)

from aws_durable_execution_sdk_python_testing.checkpoint.core import CheckpointCore
from aws_durable_execution_sdk_python_testing.checkpoint.processor import (
    DEFAULT_MAX_INVOCATION_PAGE_BYTES,
)
from aws_durable_execution_sdk_python_testing.child_dispatcher import (
    CHILD_EXECUTION_OUTPUT_TOO_LARGE_MESSAGE,
    FUNCTION_NOT_FOUND_ERROR_TYPE,
    INVALID_FUNCTION_ARN_MESSAGE_FORMAT,
    MAX_CHAINED_INVOKE_PAYLOAD_BYTES,
    ChainedInvokeRequest,
    ChildOutcome,
    DispatchResult,
    FunctionTarget,
    KnownOutcome,
    RunInvocation,
    StartChild,
    chained_invoke_timeout_error,
    failed_to_start,
    invoke_identifier,
    parse_function_target,
    payload_size_bytes,
)
from aws_durable_execution_sdk_python_testing.clock import Clock, RealClock
from aws_durable_execution_sdk_python_testing.checkpoint.transformer import (
    CheckpointRequestDispatcher,
)
from aws_durable_execution_sdk_python_testing.dmap.activities import (
    ChildNameHeld,
    ChildStarted,
    ReaderExecutionEnd,
)
from aws_durable_execution_sdk_python_testing.dmap.engine import (
    DistributedMapEngine,
    DistributedMapRun,
)
from aws_durable_execution_sdk_python_testing.dmap.events import ParentEnded, Start
from aws_durable_execution_sdk_python_testing.dmap.policy import (
    CompletionTolerance,
    RetryPolicy,
    RunLimits,
)
from aws_durable_execution_sdk_python_testing.dmap.registry import DistributedMapRuns
from aws_durable_execution_sdk_python_testing.dmap.state import (
    ITEM_STOPPED_ERROR,
    DistributedMapRunOutcome,
    DistributedMapState,
)
from aws_durable_execution_sdk_python_testing.exceptions import (
    IllegalStateException,
    InvalidInvocationOutputError,
    InvalidParameterValueException,
    ResourceNotFoundException,
)
from aws_durable_execution_sdk_python_testing.execution import (
    Execution,
    ExecutionStatus,
    OperationPaginatorState,
)
from aws_durable_execution_sdk_python_testing.model import (
    CheckpointDurableExecutionResponse,
    CheckpointUpdatedExecutionState,
    EventCreationContext,
    GetDurableExecutionHistoryResponse,
    GetDurableExecutionResponse,
    GetDurableExecutionStateResponse,
    ListDurableExecutionsByFunctionResponse,
    ListDurableExecutionsResponse,
    SendDurableExecutionCallbackFailureResponse,
    SendDurableExecutionCallbackHeartbeatResponse,
    SendDurableExecutionCallbackSuccessResponse,
    StartDurableExecutionInput,
    StartDurableExecutionOutput,
    StopDurableExecutionResponse,
    TERMINAL_STATUSES,
)
from aws_durable_execution_sdk_python_testing.model import (
    Event as HistoryEvent,
)
from aws_durable_execution_sdk_python_testing.model import (
    Execution as ExecutionSummary,
)
from aws_durable_execution_sdk_python_testing.observer import (
    ExecutionObserver,
    apply_effects,
)
from aws_durable_execution_sdk_python_testing.threads import DaemonThreadPool
from aws_durable_execution_sdk_python_testing.token import (
    CallbackToken,
    CheckpointToken,
)
from aws_durable_execution_sdk_python_testing.worker.checkpoint_tasks import (
    CallableTask,
)
from aws_durable_execution_sdk_python_testing.worker.registry import ExecutionRegistry
from aws_durable_execution_sdk_python_testing.worker.status import InvocationState


if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable
    from concurrent.futures import Future

    from aws_durable_execution_sdk_python_testing.dmap.activities import (
        ChildStart,
        ChildStartResult,
        ReaderStart,
    )
    from aws_durable_execution_sdk_python_testing.dmap.invoker import (
        DistributedMapFunctions,
    )

    from aws_durable_execution_sdk_python_testing.checkpoint.processor import (
        CheckpointProcessor,
    )
    from aws_durable_execution_sdk_python_testing.child_dispatcher import (
        ChildDispatcher,
    )
    from aws_durable_execution_sdk_python_testing.invoker import (
        Invoker,
        InvokeResponse,
    )
    from aws_durable_execution_sdk_python_testing.scheduler import Event, Scheduler
    from aws_durable_execution_sdk_python_testing.stores.base import ExecutionStore

logger = logging.getLogger(__name__)

# How often a reader page call rechecks its stop flag while it waits for
# the reader execution.
DISTRIBUTED_MAP_READER_POLL_SECONDS = 1.0


def _distributed_map_execution_input(
    start: ChildStart | ReaderStart, execution_name: str
) -> StartDurableExecutionInput:
    """The start input of a durable batch's child or a durable reader's execution."""
    return StartDurableExecutionInput(
        account_id=start.account_id,
        function_name=start.target.name,
        function_qualifier=start.target.qualifier
        if start.target.qualifier is not None
        else "$LATEST",
        execution_name=execution_name,
        execution_timeout_seconds=start.config.execution_timeout_seconds,
        execution_retention_period_days=start.config.retention_period_days,
        input=start.payload,
    )


class Executor(ExecutionObserver):
    # Workers for the quick half of chained-invoke dispatch: resolving a
    # target and creating a durable child. Each takes milliseconds.
    QUICK_DISPATCH_WORKERS: int = 8
    MAX_CONSECUTIVE_FAILED_ATTEMPTS: int = 5
    # The service fails an execution on an invalid invocation output at
    # once, except PENDING with no pending operations. An SDK race that
    # resolves on replay can produce that one, so it gets this many
    # consecutive attempts.
    MAX_CONSECUTIVE_INVALID_PENDING_ATTEMPTS: int = 3
    RETRY_BACKOFF_SECONDS: int = 5
    # GetDurableExecutionState page-count bounds, mirroring the service
    # (default 100, hard cap 1000 operations per page).
    DEFAULT_STATE_PAGE_MAX_ITEMS: int = 100
    MAX_STATE_PAGE_MAX_ITEMS: int = 1000

    def __init__(
        self,
        store: ExecutionStore,
        scheduler: Scheduler,
        invoker: Invoker,
        checkpoint_processor: CheckpointProcessor,
        max_invocation_page_bytes: int | None = None,
        invocation_timeout_seconds: int = 900,
        registry: ExecutionRegistry | None = None,
        clock: Clock | None = None,
        child_dispatcher: ChildDispatcher | None = None,
        region: str = "us-west-2",
        distributed_map_functions: DistributedMapFunctions | None = None,
        distributed_map_skip_backoffs: bool = False,  # noqa: FBT001, FBT002
    ):
        self._store = store
        self._distributed_map_functions = distributed_map_functions
        # True when the runner skips time, so a batch's skipped backoffs count
        # toward its own retry budget.
        self._distributed_map_skip_backoffs = distributed_map_skip_backoffs
        # The region this runner stands in for. Executions record it, so a
        # chained-invoke target ARN in another region is rejected as the
        # service rejects one.
        self._region = region
        self._scheduler = scheduler
        self._invoker = invoker
        self._checkpoint_processor = checkpoint_processor
        self._registry = (
            registry if registry is not None else ExecutionRegistry(store, scheduler)
        )
        self._clock: Clock = clock if clock is not None else RealClock()
        self._invocation_timeout_seconds = invocation_timeout_seconds
        self._dispatcher = CheckpointRequestDispatcher(
            chained_invoke_preflight=self.preflight_chained_invoke
        )
        self._child_dispatcher = child_dispatcher
        self._max_invocation_page_bytes = (
            max_invocation_page_bytes
            if max_invocation_page_bytes is not None
            else DEFAULT_MAX_INVOCATION_PAGE_BYTES
        )
        # Guards the pending-wakeup map below so concurrent callers
        # re-arming the earliest-pending timer can't leak a Future
        # into the dict.
        self._pending_wakeup_lock: threading.Lock = threading.Lock()
        # Single earliest-pending wake-up timer per execution: wait
        # timers and step retries share one timer that fires at their
        # earliest aggregate moment. Entries are cancelled on terminal
        # transitions and never persisted.
        self._pending_wakeup: dict[str, Future] = {}
        self._completion_events: dict[str, Event] = {}
        self._callback_timeouts: dict[str, Future] = {}
        self._callback_heartbeats: dict[str, Future] = {}
        self._execution_timeouts: dict[str, Future] = {}
        # Chained-invoke linkage: child execution ARN -> (parent
        # execution ARN, operation id). Consulted on every terminal
        # transition to complete the parent's CHAINED_INVOKE operation.
        self._chained_invoke_links: dict[str, tuple[str, str]] = {}
        self._links_lock: threading.Lock = threading.Lock()
        # Dedicated pool for chained-invoke dispatch. Dispatching a
        # non-durable target blocks for one invocation of it, so these
        # calls stay off the scheduler's default executor, whose single
        # thread every handler invocation depends on. Dispatching a
        # durable target does not block: the child is launched and its
        # terminal transition completes the parent's operation.
        # Two pools, because the work has two durations. Resolving a
        # target and creating a durable child take milliseconds. The
        # Invoke of a plain target blocks until the target returns, up
        # to the read timeout. Sharing one cap would let a wall of long
        # Invokes delay a child start, which the service never does.
        self._dispatch_pool: DaemonThreadPool = DaemonThreadPool(
            max_workers=self.QUICK_DISPATCH_WORKERS,
            thread_name_prefix="durable-chained-invoke",
        )
        self._target_pool: DaemonThreadPool = DaemonThreadPool(
            thread_name_prefix="durable-chained-invoke-target",
        )
        # Dedicated pool for handler invocations, so concurrent
        # executions (a parent and its chained children, or parallel
        # web-driven executions) invoke their handlers in parallel.
        self._invocation_pool: DaemonThreadPool = DaemonThreadPool(
            thread_name_prefix="durable-invocation"
        )
        # Each distributed map run has one lane. Every run's processor calls
        # and child starts share the target pool. Each run reads on its own
        # reader pool, keyed by (parent ARN, run id) and guarded by
        # _closing_cond.
        self._distributed_map_runs: DistributedMapRuns = DistributedMapRuns()
        self._distributed_map_reader_pools: dict[tuple[str, str], DaemonThreadPool] = {}
        # Set by shutdown(). A blocking call that returns after it
        # must not touch the store or re-invoke anything. Child starts
        # are counted under the condition, so shutdown can wait for the
        # ones already running (milliseconds each) before it returns.
        self._closing: bool = False
        self._closing_cond = threading.Condition()
        self._child_starts_in_flight: int = 0

    def shutdown(self) -> None:
        """Release executor-owned resources without waiting for blocked calls.

        Python cannot interrupt a thread blocked in a socket read. So a
        handler invocation or plain-target Invoke in flight is left to
        run until its endpoint answers or its read timeout expires. The
        pools' workers are daemon threads, so neither this call nor
        process exit waits for them. Queued work is cancelled and never
        starts. A result that lands after this call is dropped by the
        coroutine that awaited it. Inside a process that keeps running,
        such a thread idles until its read timeout, holding one thread
        and one socket.
        """
        with self._closing_cond:
            self._closing = True
            # A child start already past its check finishes under the
            # same condition; a new one sees the flag and does nothing.
            while self._child_starts_in_flight > 0:
                self._closing_cond.wait(timeout=5)
        # Queued run tasks see _closing and do nothing. Stopped lanes drop
        # every later post.
        self._distributed_map_runs.shutdown()
        with self._closing_cond:
            reader_pools = list(self._distributed_map_reader_pools.values())
            self._distributed_map_reader_pools.clear()
        for reader_pool in reader_pools:
            reader_pool.shutdown(wait=False, cancel_futures=True)
        self._dispatch_pool.shutdown(wait=False, cancel_futures=True)
        self._target_pool.shutdown(wait=False, cancel_futures=True)
        self._invocation_pool.shutdown(wait=False, cancel_futures=True)

    @property
    def region(self) -> str:
        """The one region this runner emulates.

        A function has one region for its life, so the region is fixed
        when the runner starts. Every execution is created in it and
        reports it.
        """
        return self._region

    def start_execution(
        self,
        input: StartDurableExecutionInput,  # noqa: A002
    ) -> StartDurableExecutionOutput:
        execution = self._create_execution(input)
        self._launch_execution(execution, input.execution_timeout_seconds)
        return StartDurableExecutionOutput(
            execution_arn=execution.durable_execution_arn
        )

    def _create_execution(
        self,
        input: StartDurableExecutionInput,  # noqa: A002
        parent_execution_arn: str | None = None,
    ) -> Execution:
        """Create and persist a new execution without launching it.

        ``parent_execution_arn`` marks a child started by a chained
        invoke; the child's output limit depends on it.
        """
        # Generate invocation_id if not provided
        if input.invocation_id is None:
            input = StartDurableExecutionInput(  # noqa: A001
                account_id=input.account_id,
                function_name=input.function_name,
                function_qualifier=input.function_qualifier,
                execution_name=input.execution_name,
                execution_timeout_seconds=input.execution_timeout_seconds,
                execution_retention_period_days=input.execution_retention_period_days,
                invocation_id=str(uuid.uuid4()),
                trace_fields=input.trace_fields,
                tenant_id=input.tenant_id,
                input=input.input,
                lambda_endpoint=input.lambda_endpoint,
            )

        execution = Execution.new(input=input)
        execution.region = self._region
        execution.parent_execution_arn = parent_execution_arn
        execution.start(now=self._clock.now())
        self._store.save(execution)
        logger.debug("Created execution with ARN: %s", execution.durable_execution_arn)
        return execution

    def _launch_execution(self, execution: Execution, timeout_seconds: int) -> None:
        """Arm the execution's timeout and schedule its first invocation."""
        arn: str = execution.durable_execution_arn
        completion_event = self._scheduler.create_event()
        self._completion_events[arn] = completion_event

        # Schedule execution timeout
        if timeout_seconds > 0:

            def timeout_handler():
                error = ErrorObject.from_message(
                    f"Execution timed out after {timeout_seconds} seconds."
                )
                self.on_timed_out(arn, error)

            self._execution_timeouts[arn] = self._scheduler.call_later(
                timeout_handler,
                delay=timeout_seconds,
                completion_event=completion_event,
            )

        # Schedule initial invocation to run immediately
        self._invoke_execution(arn)

    @staticmethod
    def _validate_execution_arn(execution_arn: str) -> None:
        """Reject a blank or non-string execution ARN before it reaches the registry or store.

        This runner's execution ARNs are opaque local identifiers, not
        real AWS ARNs (see ``Execution.new``), so this only rules out
        empty/malformed input rather than checking AWS ARN shape.

        Raises:
            InvalidParameterValueException: If the ARN is not a
                non-empty string.
        """
        if not isinstance(execution_arn, str) or not execution_arn.strip():
            msg: str = "Invalid Durable Execution ARN"
            raise InvalidParameterValueException(msg)

    def get_execution(self, execution_arn: str) -> Execution:
        """Get execution by ARN.

        Args:
            execution_arn: The execution ARN to retrieve

        Returns:
            Execution: The execution object

        Raises:
            InvalidParameterValueException: If the ARN is blank.
            ResourceNotFoundException: If execution does not exist
        """
        self._validate_execution_arn(execution_arn)
        try:
            return self._store.load(execution_arn)
        except KeyError as e:
            msg: str = "Durable Execution does not exist"
            raise ResourceNotFoundException(msg) from e

    def get_execution_details(self, execution_arn: str) -> GetDurableExecutionResponse:
        """Get detailed execution information for web API response.

        Args:
            execution_arn: The execution ARN to retrieve

        Returns:
            GetDurableExecutionResponse: Detailed execution information

        Raises:
            ResourceNotFoundException: If execution does not exist
        """
        execution = self.get_execution(execution_arn)

        # Extract execution details from the first operation (EXECUTION type)
        execution_op = execution.get_operation_execution_started()
        status = execution.current_status().value

        # Extract result and error from execution result
        result = None
        error = None
        if execution.result:
            if execution.result.status == InvocationStatus.SUCCEEDED:
                result = execution.result.result
            elif execution.result.status == InvocationStatus.FAILED:
                error = execution.result.error

        return GetDurableExecutionResponse(
            durable_execution_arn=execution.durable_execution_arn,
            durable_execution_name=execution.start_input.execution_name,
            function_arn=execution.function_arn(self._region),
            status=status,
            start_timestamp=execution_op.start_timestamp
            if execution_op.start_timestamp
            else self._clock.now(),
            input_payload=execution_op.execution_details.input_payload
            if execution_op.execution_details
            else None,
            result=result,
            error=error,
            end_timestamp=execution_op.end_timestamp
            if execution_op.end_timestamp
            else None,
            version=execution.executed_version(),
        )

    def list_executions(
        self,
        function_name: str | None = None,
        function_version: str | None = None,  # noqa: ARG002
        execution_name: str | None = None,
        status_filter: str | None = None,
        started_after: str | None = None,
        started_before: str | None = None,
        marker: str | None = None,
        max_items: int | None = None,
        reverse_order: bool = False,  # noqa: FBT001, FBT002
    ) -> ListDurableExecutionsResponse:
        """List executions with filtering and pagination.

        Args:
            function_name: Filter by function name
            function_version: Filter by function version
            execution_name: Filter by execution name
            status_filter: Filter by status (RUNNING, SUCCEEDED, FAILED)
            started_after: Filter executions started after this time
            started_before: Filter executions started before this time
            marker: Pagination marker
            max_items: Maximum items to return (default 50)
            reverse_order: Return results in reverse chronological order

        Returns:
            ListDurableExecutionsResponse: List of executions with pagination
        """
        # Convert marker to offset
        offset: int = 0
        if marker:
            try:
                offset = int(marker)
            except ValueError:
                offset = 0

        # Query store directly with parameters
        executions, next_marker = self._store.query(
            function_name=function_name,
            execution_name=execution_name,
            status_filter=status_filter,
            started_after=started_after,
            started_before=started_before,
            limit=max_items or 50,
            offset=offset,
            reverse_order=reverse_order,
        )

        # Convert to ExecutionSummary objects
        execution_summaries: list[ExecutionSummary] = [
            ExecutionSummary.from_execution(
                execution, execution.current_status().value, self._region
            )
            for execution in executions
        ]

        return ListDurableExecutionsResponse(
            durable_executions=execution_summaries, next_marker=next_marker
        )

    def list_executions_by_function(
        self,
        function_name: str,
        qualifier: str | None = None,  # noqa: ARG002
        execution_name: str | None = None,
        status_filter: str | None = None,
        started_after: str | None = None,
        started_before: str | None = None,
        marker: str | None = None,
        max_items: int | None = None,
        reverse_order: bool = False,  # noqa: FBT001, FBT002
    ) -> ListDurableExecutionsByFunctionResponse:
        """List executions for a specific function.

        Args:
            function_name: The function name to filter by
            qualifier: Function qualifier/version
            execution_name: Filter by execution name
            status_filter: Filter by status (RUNNING, SUCCEEDED, FAILED)
            started_after: Filter executions started after this time
            started_before: Filter executions started before this time
            marker: Pagination marker
            max_items: Maximum items to return (default 50)
            reverse_order: Return results in reverse chronological order

        Returns:
            ListDurableExecutionsByFunctionResponse: List of executions for the function
        """
        # Use the general list_executions method with function_name filter
        list_response = self.list_executions(
            function_name=function_name,
            execution_name=execution_name,
            status_filter=status_filter,
            started_after=started_after,
            started_before=started_before,
            marker=marker,
            max_items=max_items,
            reverse_order=reverse_order,
        )

        return ListDurableExecutionsByFunctionResponse(
            durable_executions=list_response.durable_executions,
            next_marker=list_response.next_marker,
        )

    def stop_execution(
        self, execution_arn: str, error: ErrorObject | None = None
    ) -> StopDurableExecutionResponse:
        """Stop a running execution.

        Args:
            execution_arn: The execution ARN to stop
            error: Optional error to use when stopping the execution

        Returns:
            StopDurableExecutionResponse: Response containing end timestamp

        Raises:
            InvalidParameterValueException: If the ARN is blank.
            ResourceNotFoundException: If execution does not exist
        """
        self._validate_execution_arn(execution_arn)
        return self._registry.submit(
            execution_arn,
            CallableTask(lambda: self._apply_stop(execution_arn, error)),
        ).result()

    def _apply_stop(
        self, execution_arn: str, error: ErrorObject | None
    ) -> StopDurableExecutionResponse:
        execution = self.get_execution(execution_arn)

        if execution.is_complete:
            # Idempotent: return the existing stop timestamp
            execution_op = execution.get_operation_execution_started()
            stop_timestamp = execution_op.end_timestamp or self._clock.now()
            return StopDurableExecutionResponse(stop_timestamp=stop_timestamp)

        # Use provided error or create a default one
        stop_error = error or ErrorObject.from_message(
            "Execution stopped by user request"
        )

        # Stop sets TERMINATED close status (different from fail)
        logger.info("[%s] Stopping execution.", execution_arn)
        stop_time: datetime = self._clock.now()
        execution.complete_stopped(error=stop_error, now=stop_time)
        self._store.update(execution)
        self._complete_events(execution_arn=execution_arn)

        return StopDurableExecutionResponse(stop_timestamp=stop_time)

    def get_execution_state(
        self,
        execution_arn: str,
        checkpoint_token: str | None = None,
        marker: str | None = None,
        max_items: int | None = None,
    ) -> GetDurableExecutionStateResponse:
        """Return a page of operations, serialized on the execution's worker.

        Raises:
            InvalidParameterValueException: If the ARN is blank.
        """
        self._validate_execution_arn(execution_arn)
        return self._registry.submit(
            execution_arn,
            CallableTask(
                lambda: self._get_execution_state(
                    execution_arn, checkpoint_token, marker, max_items
                )
            ),
        ).result()

    def _get_execution_state(
        self,
        execution_arn: str,
        checkpoint_token: str | None = None,
        marker: str | None = None,
        max_items: int | None = None,
    ) -> GetDurableExecutionStateResponse:
        """Return a page of operations from the pinned snapshot.

        Valid only while the execution is ``INVOKING``. The
        call is a pure read: no ``handler_seen_seq`` advance,
        no ``token_sequence`` bump, no idempotency mutation.

        The page is bounded by both the invocation byte budget and
        ``max_items`` (clamped to the service's per-page count bounds),
        matching the service's dual byte-and-count paging.

        Raises:
            ResourceNotFoundException: execution does not exist.
            InvalidParameterValueException: when the invocation gate
                is not ``INVOKING``, the token is stale, or the
                marker does not resolve against the pinned sequence.
        """
        execution = self.get_execution(execution_arn)

        # Invocation gate: reads are valid only while INVOKING.
        if self._invocation_gate(execution_arn) is not InvocationState.INVOKING:
            msg = "Invalid checkpoint token"
            raise InvalidParameterValueException(msg)

        # Token check: reject a stale or superseded checkpoint token.
        if not self._is_current_token(execution, checkpoint_token):
            msg = "Invalid checkpoint token"
            raise InvalidParameterValueException(msg)

        resolved_max_items: int = (
            self.DEFAULT_STATE_PAGE_MAX_ITEMS
            if max_items is None
            else max(1, min(max_items, self.MAX_STATE_PAGE_MAX_ITEMS))
        )
        paginator = OperationPaginatorState.pin(execution)
        ops, next_marker = paginator.page(
            marker, self._max_invocation_page_bytes, resolved_max_items
        )

        return GetDurableExecutionStateResponse(operations=ops, next_marker=next_marker)

    def get_execution_history(
        self,
        execution_arn: str,
        include_execution_data: bool = False,  # noqa: FBT001, FBT002
        reverse_order: bool = False,  # noqa: FBT001, FBT002
        marker: str | None = None,
        max_items: int | None = None,
    ) -> GetDurableExecutionHistoryResponse:
        """Get execution history with events.

        Args:
            execution_arn: The execution ARN
            include_execution_data: Whether to include execution data in events
            reverse_order: Return events in reverse chronological order
            marker: Pagination marker (event_id)
            max_items: Maximum items to return

        Returns:
            GetDurableExecutionHistoryResponse: Execution history with events

        Raises:
            ResourceNotFoundException: If execution does not exist
        """
        execution: Execution = self.get_execution(execution_arn)

        # Generate events
        all_events: list[HistoryEvent] = []
        durable_execution_arn: str = execution.durable_execution_arn

        # Add InvocationCompleted events
        for completion in execution.invocation_completions:
            invocation_event = HistoryEvent.create_invocation_completed(
                event_id=0,  # Temporary, will be reassigned
                event_timestamp=completion.end_timestamp,
                start_timestamp=completion.start_timestamp,
                end_timestamp=completion.end_timestamp,
                request_id=completion.request_id,
            )
            all_events.append(invocation_event)

        # Generate events from update history (one event per update).
        # Each checkpoint update increments the history event counter,
        updates: list[OperationUpdate] = execution.updates
        timestamps: list[datetime] = execution.update_timestamps
        # Track cumulative step_details per operation for retry details
        op_step_attempt: dict[str, int] = {}

        if updates:
            # Build set of operation IDs covered by updates
            update_op_ids: set[str] = {u.operation_id for u in updates}

            # For operations NOT covered by updates (e.g., EXECUTION
            # created by start_execution, WAITs completed via
            # complete_wait, callbacks completed async), generate events
            # from the final operation snapshot.
            for op in execution.operations:
                if op.operation_id in update_op_ids:
                    continue
                if op.start_timestamp is not None:
                    context = EventCreationContext(
                        op,
                        0,
                        durable_execution_arn,
                        execution.start_input,
                        execution.result,
                        None,
                        include_execution_data,
                    )
                    all_events.append(HistoryEvent.create_event_started(context))
                if op.end_timestamp is not None and op.status in TERMINAL_STATUSES:
                    context = EventCreationContext(
                        op,
                        0,
                        durable_execution_arn,
                        execution.start_input,
                        execution.result,
                        None,
                        include_execution_data,
                    )
                    all_events.append(HistoryEvent.create_event_terminated(context))

            # For operations WITH updates, generate one event per update
            # (captures retry cycles faithfully). Use the real operation
            # (which has all details like callback_id, wait_details, etc.)
            # but override status/timestamps per update action.
            ops_by_id: dict[str, Operation] = {
                op.operation_id: op for op in execution.operations
            }
            for idx, update in enumerate(updates):
                ts: datetime = (
                    timestamps[idx] if idx < len(timestamps) else self._clock.now()
                )

                real_op: Operation | None = ops_by_id.get(update.operation_id)
                if real_op is None:
                    continue

                if update.operation_type == OperationType.DISTRIBUTED_MAP:
                    # The START itself renders nothing. DistributedMapStarted
                    # appears once the run exists, stamped with the time the
                    # run was created. The terminal event comes from the
                    # operation state below.
                    if (
                        update.action == OperationAction.START
                        and real_op.distributed_map_details is not None
                        and real_op.distributed_map_details.distributed_map_run_arn
                        is not None
                    ):
                        started_event: HistoryEvent = (
                            HistoryEvent.create_distributed_map_event_started(
                                EventCreationContext(
                                    real_op,
                                    0,
                                    durable_execution_arn,
                                    execution.start_input,
                                    execution.result,
                                    update,
                                    include_execution_data,
                                )
                            )
                        )
                        run_started_at: datetime | None = (
                            execution.distributed_map_started_at.get(
                                update.operation_id
                            )
                        )
                        if run_started_at is not None:
                            started_event = replace(
                                started_event, event_timestamp=run_started_at
                            )
                        all_events.append(started_event)
                    continue
                status: OperationStatus
                start_ts: datetime | None = real_op.start_timestamp or ts
                end_ts: datetime | None = None
                step_details: StepDetails | None = real_op.step_details

                match update.action:
                    case OperationAction.START:
                        status = OperationStatus.STARTED
                        start_ts = ts
                        op_step_attempt.setdefault(update.operation_id, 0)
                        op_step_attempt[update.operation_id] += 1
                    case OperationAction.RETRY:
                        # Match JS getRetryHistoryEventDetail: RETRY with
                        # error → StepFailed, without error → StepSucceeded
                        status = (
                            OperationStatus.FAILED
                            if update.error
                            else OperationStatus.SUCCEEDED
                        )
                        end_ts = ts
                        attempt: int = op_step_attempt.get(update.operation_id, 1)
                        step_details = StepDetails(
                            attempt=attempt,
                            error=update.error,
                        )
                    case OperationAction.SUCCEED:
                        status = OperationStatus.SUCCEEDED
                        end_ts = ts
                    case OperationAction.FAIL:
                        status = OperationStatus.FAILED
                        end_ts = ts
                        if update.operation_type == OperationType.STEP:
                            attempt = op_step_attempt.get(update.operation_id, 1)
                            step_details = StepDetails(
                                attempt=attempt,
                                error=update.error,
                            )
                    case _:
                        continue

                # Create a copy of the real operation with overridden
                # status and timestamps for this specific transition.
                event_op: Operation = Operation(
                    operation_id=real_op.operation_id,
                    operation_type=real_op.operation_type,
                    status=status,
                    parent_id=real_op.parent_id,
                    name=real_op.name,
                    start_timestamp=start_ts,
                    end_timestamp=end_ts,
                    sub_type=real_op.sub_type,
                    step_details=step_details,
                    callback_details=real_op.callback_details,
                    wait_details=real_op.wait_details,
                    context_details=real_op.context_details,
                    execution_details=real_op.execution_details,
                    chained_invoke_details=real_op.chained_invoke_details,
                )

                op_update_ref: OperationUpdate | None = (
                    update
                    if update.action in (OperationAction.RETRY, OperationAction.FAIL)
                    or (
                        update.action == OperationAction.START
                        and update.operation_type == OperationType.CHAINED_INVOKE
                    )
                    else None
                )

                context = EventCreationContext(
                    event_op,
                    0,
                    durable_execution_arn,
                    execution.start_input,
                    execution.result,
                    op_update_ref,
                    include_execution_data,
                    child_execution_arn=execution.chained_invoke_children.get(
                        update.operation_id
                    ),
                )

                if update.action == OperationAction.START:
                    if update.operation_type == OperationType.CHAINED_INVOKE:
                        all_events.append(
                            HistoryEvent.create_chained_invoke_event_started(context)
                        )
                    else:
                        all_events.append(HistoryEvent.create_event_started(context))
                else:
                    all_events.append(HistoryEvent.create_event_terminated(context))

            # Operations started via checkpoint but completed async (WAITs
            # by timer, CALLBACKs by external call) have their terminal
            # transition only in the operation state, not in updates.
            last_update_action: dict[str, OperationAction] = {}
            # A distributed map terminal event reads its result mode from the
            # START update, the only update a distributed map accepts.
            distributed_map_starts: dict[str, OperationUpdate] = {}
            for u in updates:
                last_update_action[u.operation_id] = u.action
                if u.operation_type == OperationType.DISTRIBUTED_MAP:
                    distributed_map_starts[u.operation_id] = u
            for op in execution.operations:
                if op.operation_id not in update_op_ids:
                    continue
                if (
                    last_update_action.get(op.operation_id)
                    not in (OperationAction.SUCCEED, OperationAction.FAIL)
                    and op.end_timestamp is not None
                    and op.status in TERMINAL_STATUSES
                ):
                    context = EventCreationContext(
                        op,
                        0,
                        durable_execution_arn,
                        execution.start_input,
                        execution.result,
                        distributed_map_starts.get(op.operation_id),
                        include_execution_data,
                    )
                    all_events.append(HistoryEvent.create_event_terminated(context))
        else:
            # Fallback: generate events from final operation state (legacy
            # path for tests that set up operations directly without going
            # through the checkpoint pipeline).
            ops: list[Operation] = execution.operations
            for op in ops:
                if op.status is OperationStatus.PENDING:
                    if (
                        op.operation_type is not OperationType.CHAINED_INVOKE
                        or op.start_timestamp is None
                    ):
                        continue
                    context = EventCreationContext(
                        op,
                        0,
                        durable_execution_arn,
                        execution.start_input,
                        execution.result,
                        None,
                        include_execution_data,
                        child_execution_arn=execution.chained_invoke_children.get(
                            op.operation_id
                        ),
                    )
                    all_events.append(
                        HistoryEvent.create_chained_invoke_event_started(context)
                    )
                # A distributed map's started event needs its START update.
                if (
                    op.start_timestamp is not None
                    and op.operation_type is not OperationType.DISTRIBUTED_MAP
                ):
                    context = EventCreationContext(
                        op,
                        0,
                        durable_execution_arn,
                        execution.start_input,
                        execution.result,
                        None,
                        include_execution_data,
                    )
                    all_events.append(HistoryEvent.create_event_started(context))
                if op.end_timestamp is not None and op.status in TERMINAL_STATUSES:
                    context = EventCreationContext(
                        op,
                        0,
                        durable_execution_arn,
                        execution.start_input,
                        execution.result,
                        None,
                        include_execution_data,
                    )
                    all_events.append(HistoryEvent.create_event_terminated(context))

        # Sort events by timestamp to get correct chronological order
        all_events.sort(key=lambda event: event.event_timestamp)

        # Reassign event IDs based on chronological order
        all_events = [
            HistoryEvent.from_event_with_id(event, i)
            for i, event in enumerate(all_events, 1)
        ]

        # Apply cursor-based pagination
        if max_items is None:
            max_items = 100

        # Handle pagination marker
        if reverse_order:
            all_events.reverse()
        start_index: int = 0
        if marker:
            try:
                marker_event_id: int = int(marker)
                # Find the index of the first event with event_id >= marker
                start_index = len(all_events)
                for i, e in enumerate(all_events):
                    is_valid_page_start: bool = (
                        e.event_id < marker_event_id
                        if reverse_order
                        else e.event_id >= marker_event_id
                    )
                    if is_valid_page_start:
                        start_index = i
                        break
            except ValueError:
                start_index = 0

        # Get paginated events
        end_index: int = start_index + max_items
        paginated_events: list[HistoryEvent] = all_events[start_index:end_index]

        # Generate next marker
        next_marker: str | None = None
        if end_index < len(all_events):
            if reverse_order:
                # Next marker is the event_id of the last returned event
                next_marker = (
                    str(paginated_events[-1].event_id) if paginated_events else None
                )
            else:
                # Next marker is the event_id of the next event after the last returned
                next_marker = (
                    str(all_events[end_index].event_id)
                    if end_index < len(all_events)
                    else None
                )

        return GetDurableExecutionHistoryResponse(
            events=paginated_events, next_marker=next_marker
        )

    def checkpoint_execution(
        self,
        execution_arn: str,
        checkpoint_token: str,
        updates: list[OperationUpdate] | None = None,
        client_token: str | None = None,
    ) -> CheckpointDurableExecutionResponse:
        """Process a checkpoint, serializing it on the execution's worker.

        Routes through the per-execution worker so checkpoints for one
        execution never overlap.

        Raises:
            InvalidParameterValueException: If the ARN is blank.
        """
        self._validate_execution_arn(execution_arn)
        return self._registry.submit(
            execution_arn,
            CallableTask(
                lambda: self._checkpoint_execution(
                    execution_arn, checkpoint_token, updates, client_token
                )
            ),
        ).result()

    def _checkpoint_execution(
        self,
        execution_arn: str,
        checkpoint_token: str,
        updates: list[OperationUpdate] | None = None,
        client_token: str | None = None,
    ) -> CheckpointDurableExecutionResponse:
        """Process a checkpoint request for an execution.

        Applies ``updates`` in place, advances ``token_sequence`` once,
        computes the delta of operations the handler has not yet seen,
        truncates to one page, and advances ``handler_seen_seq`` only
        for the ops actually returned.

        Runs on the execution's worker lane, so concurrent callers
        against the same execution can never read a half-applied
        mutation.

        Raises:
            ResourceNotFoundException: If the execution does not exist.
            InvalidParameterValueException: If the checkpoint token is
                invalid (wrong ``token_sequence`` or the execution is
                already complete).
        """
        execution = self.get_execution(execution_arn)

        # Idempotency first. A caller retrying a previously-
        # successful checkpoint is entitled to the cached response
        # even if the execution has since moved on (though in
        # practice it won't — the SDK waits for a response before
        # advancing). Idempotency check runs before the token check.
        cached = self._maybe_replay_cached(execution, checkpoint_token, client_token)
        if cached is not None:
            return cached

        # Invocation-state gate: reject stale checkpoints from
        # handler processes that died or timed out and came back after
        # the worker tore down.
        if self._invocation_gate(execution_arn) is not InvocationState.INVOKING:
            msg = "Invalid checkpoint token"
            raise InvalidParameterValueException(msg)

        if not self._is_current_token(execution, checkpoint_token):
            msg = "Invalid checkpoint token"
            raise InvalidParameterValueException(msg)

        now = self._clock.now()
        result = CheckpointCore.apply(
            execution,
            checkpoint_token,
            updates or [],
            client_token,
            self._dispatcher,
            now,
        )

        self._store.update(execution)

        response = CheckpointDurableExecutionResponse(
            checkpoint_token=result.checkpoint_token,
            new_execution_state=CheckpointUpdatedExecutionState(
                operations=result.operations,
                next_marker=None,
            ),
        )

        # Apply lifecycle effects after the write, not mid-apply:
        # completion and failure submit follow-up work onto this
        # execution's lane, which a running lane task cannot re-enter.
        apply_effects(result.effects, self)

        # Re-arm the earliest-pending wake-up so the next
        # scheduler-driven completion fires at the minimum pending
        # timestamp across Wait / Step ops.
        self._schedule_earliest_pending(execution_arn)

        return response

    def _maybe_replay_cached(
        self,
        execution: Execution,
        checkpoint_token: str,
        client_token: str | None,
    ) -> CheckpointDurableExecutionResponse | None:
        """Replay the cached response for a retried checkpoint call.

        Returns ``None`` unless the last checkpoint matches the incoming
        ``(client_token, checkpoint_token)`` pair. A match is a
        byte-identical replay; no state is mutated.
        """
        cached = CheckpointCore.match_cached(execution, checkpoint_token, client_token)
        if cached is None:
            return None
        return CheckpointDurableExecutionResponse(
            checkpoint_token=cached.outbound_checkpoint_token,
            new_execution_state=CheckpointUpdatedExecutionState(
                operations=list(cached.operations),
                next_marker=cached.next_marker,
            ),
        )

    def _is_current_token(
        self,
        execution: Execution,
        checkpoint_token: str | None,
    ) -> bool:
        """Check that ``checkpoint_token`` parses cleanly and matches the
        execution's current ``token_sequence`` and invocation identity.
        Terminal executions reject all tokens."""
        if checkpoint_token is None:
            return False
        try:
            parsed = CheckpointToken.from_str(checkpoint_token)
        except (ValueError, KeyError):
            return False
        return (
            not execution.is_complete
            and parsed.token_sequence == execution.token_sequence
            and parsed.invocation_id == execution.current_invocation_id
        )

    def _invocation_gate(self, arn: str) -> InvocationState:
        """Read the invocation gate from the execution's worker.

        Absent worker means no invocation has started, i.e. PRE_INVOKE.
        """
        worker = self._registry.get(arn)
        return worker.status if worker is not None else InvocationState.PRE_INVOKE

    def _set_invocation_gate(self, arn: str, status: InvocationState) -> None:
        """Set the invocation gate on the execution's worker."""
        self._registry.get_or_create(arn).set_status(status)

    @staticmethod
    def _earliest_pending_timestamp(execution: Execution) -> datetime | None:
        """Minimum wake-up timestamp across scheduler-driven pending
        completions. Returns None if none exist.

        Sources:

        * ``wait.scheduled_end_timestamp`` for ``STARTED`` Wait ops

        * ``step.next_attempt_timestamp`` for ``PENDING`` Step ops


        Callback timeouts are deliberately excluded: they
        keep their existing per-callback timers and would
        double-fire if folded in here.
        """
        candidates: list[datetime] = []
        for op in execution.operations:
            if (
                op.operation_type == OperationType.WAIT
                and op.status == OperationStatus.STARTED
                and op.wait_details is not None
                and op.wait_details.scheduled_end_timestamp is not None
            ):
                candidates.append(op.wait_details.scheduled_end_timestamp)
            elif (
                op.operation_type == OperationType.STEP
                and op.status == OperationStatus.PENDING
                and op.step_details is not None
                and op.step_details.next_attempt_timestamp is not None
            ):
                candidates.append(op.step_details.next_attempt_timestamp)
        if not candidates:
            return None
        return min(candidates)

    def _schedule_earliest_pending(self, execution_arn: str) -> None:
        """Arm a single wake-up timer at the earliest pending
        completion moment for ``execution_arn``. Cancels any
        previously armed wake-up first, so each re-invocation or
        checkpoint commit re-computes the horizon fresh.

        Thread-safe: the pop+scheduler-call+put sequence runs under
        the supervisor lock so two concurrent callers (e.g. HTTP
        thread post-checkpoint + scheduler thread post-invoke) can't
        both leak a Future into the dict.
        """
        try:
            execution = self._store.load(execution_arn)
        except Exception:  # noqa: BLE001 — defensive; store may be torn down
            return

        if execution.is_complete:
            # Drop any stale wake-up without re-arming.
            with self._pending_wakeup_lock:
                existing = self._pending_wakeup.pop(execution_arn, None)
            if existing is not None and not existing.done():
                existing.cancel()
            return

        earliest = self._earliest_pending_timestamp(execution)
        if earliest is None:
            with self._pending_wakeup_lock:
                existing = self._pending_wakeup.pop(execution_arn, None)
            if existing is not None and not existing.done():
                existing.cancel()
            return

        delay = self._clock.arm(earliest)

        completion_event = self._completion_events.get(execution_arn)
        # Cancel-then-arm atomically under the supervisor lock so
        # concurrent callers can't leave orphan Futures in the dict.
        with self._pending_wakeup_lock:
            existing = self._pending_wakeup.pop(execution_arn, None)
            future = self._scheduler.call_later(
                self._fire_due_and_invoke_handler(execution_arn),
                delay=delay,
                completion_event=completion_event,
            )
            self._pending_wakeup[execution_arn] = future
        if existing is not None and not existing.done():
            existing.cancel()

    def _fire_due_operations(self, execution_arn: str) -> bool:
        """Complete any Wait/Step ops whose scheduled moment has passed.

        Returns True if at least one operation completed (so the caller
        re-invokes the handler).
        """
        try:
            execution = self._store.load(execution_arn)
        except Exception:  # noqa: BLE001
            return False

        if execution.is_complete:
            return False

        completed_any = execution.complete_due_operations(self._clock.now())
        if completed_any:
            self._store.update(execution)
        return completed_any

    def _fire_due_and_invoke_handler(
        self, execution_arn: str
    ) -> Callable[[], Awaitable[None]]:
        """Build the coroutine armed by ``_schedule_earliest_pending``.

        Walks every Wait/Step op whose scheduled moment has passed
        by ``now``, transitions them via
        :meth:`Execution.complete_wait` / :meth:`complete_retry`
        (both of which call ``touch_operation``), then routes through
        the normal ``_invoke_execution`` path so the same
        invariants apply to the resulting handler call.
        """

        async def fire_due() -> None:
            # Await the lane future on the scheduler loop via wrap_future
            # rather than asyncio.to_thread(...result()). The scheduler's
            # executor thread is occupied by the in-flight blocking invoke,
            # and an invocation that force-checkpoints depends on this timer
            # to complete the wait or retry it is blocked on. Bridging
            # through the executor would deadlock.
            future = self._registry.submit(
                execution_arn,
                CallableTask(lambda: self._fire_due_operations(execution_arn)),
            )
            completed_any = await asyncio.wrap_future(future)
            # Outside the lane: invoke and arm the next wake-up.
            if completed_any:
                self._invoke_execution(execution_arn)
            self._schedule_earliest_pending(execution_arn)

        return fire_due

    def send_callback_success(
        self,
        callback_id: str,
        result: bytes | None = None,
    ) -> SendDurableExecutionCallbackSuccessResponse:
        """Send callback success response.

        Args:
            callback_id: The callback ID to respond to
            result: Optional result data for the callback

        Returns:
            SendDurableExecutionCallbackSuccessResponse: Empty response

        Raises:
            InvalidParameterValueException: If callback_id is invalid
            ResourceNotFoundException: If callback does not exist
        """
        if not callback_id:
            msg: str = "callback_id is required"
            raise InvalidParameterValueException(msg)

        try:
            callback_token = CallbackToken.from_str(callback_id)
            arn = callback_token.execution_arn
            self._registry.submit(
                arn,
                CallableTask(
                    lambda: self._complete_callback_success(callback_id, result)
                ),
            ).result()
            self._invoke_execution(arn)
            logger.info("Callback success completed for callback_id: %s", callback_id)
        except Exception as e:
            msg = f"Failed to process callback success: {e}"
            raise ResourceNotFoundException(msg) from e

        return SendDurableExecutionCallbackSuccessResponse()

    def _complete_callback_success(
        self, callback_id: str, result: bytes | None
    ) -> None:
        callback_token = CallbackToken.from_str(callback_id)
        execution = self.get_execution(callback_token.execution_arn)
        execution.complete_callback_success(callback_id, result, now=self._clock.now())
        self._store.update(execution)
        self._cleanup_callback_timeouts(callback_id)

    def send_callback_failure(
        self,
        callback_id: str,
        error: ErrorObject | None = None,
    ) -> SendDurableExecutionCallbackFailureResponse:
        """Send callback failure response.

        Args:
            callback_id: The callback ID to respond to
            error: Optional error object for the callback failure

        Returns:
            SendDurableExecutionCallbackFailureResponse: Empty response

        Raises:
            InvalidParameterValueException: If callback_id is invalid
            ResourceNotFoundException: If callback does not exist
        """
        if not callback_id:
            msg: str = "callback_id is required"
            raise InvalidParameterValueException(msg)

        # A callback failure sent with no error payload must leave the
        # error fields absent, not synthesize an empty
        # ErrorMessage. ErrorObject.to_dict() omits None fields, so an all-None
        # error serializes to {} and the SDK surfaces undefined fields.
        callback_error: ErrorObject = error or ErrorObject(
            message=None, type=None, data=None, stack_trace=None
        )

        try:
            callback_token: CallbackToken = CallbackToken.from_str(callback_id)
            arn = callback_token.execution_arn
            self._registry.submit(
                arn,
                CallableTask(
                    lambda: self._complete_callback_failure(callback_id, callback_error)
                ),
            ).result()
            self._invoke_execution(arn)
            logger.info("Callback failure completed for callback_id: %s", callback_id)
        except Exception as e:
            msg = f"Failed to process callback failure: {e}"
            raise ResourceNotFoundException(msg) from e

        return SendDurableExecutionCallbackFailureResponse()

    def _complete_callback_failure(
        self, callback_id: str, callback_error: ErrorObject
    ) -> None:
        callback_token = CallbackToken.from_str(callback_id)
        execution = self.get_execution(callback_token.execution_arn)
        execution.complete_callback_failure(
            callback_id, callback_error, now=self._clock.now()
        )
        self._store.update(execution)
        self._cleanup_callback_timeouts(callback_id)

    def send_callback_heartbeat(
        self, callback_id: str
    ) -> SendDurableExecutionCallbackHeartbeatResponse:
        """Send callback heartbeat to keep callback alive.

        Args:
            callback_id: The callback ID to send heartbeat for

        Returns:
            SendDurableExecutionCallbackHeartbeatResponse: Empty response

        Raises:
            InvalidParameterValueException: If callback_id is invalid
            ResourceNotFoundException: If callback does not exist
        """
        if not callback_id:
            msg: str = "callback_id is required"
            raise InvalidParameterValueException(msg)

        try:
            callback_token: CallbackToken = CallbackToken.from_str(callback_id)
            arn = callback_token.execution_arn
            self._registry.submit(
                arn,
                CallableTask(lambda: self._process_callback_heartbeat(callback_id)),
            ).result()
            logger.info("Callback heartbeat processed for callback_id: %s", callback_id)
        except Exception as e:
            msg = f"Failed to process callback heartbeat: {e}"
            raise ResourceNotFoundException(msg) from e

        return SendDurableExecutionCallbackHeartbeatResponse()

    def _process_callback_heartbeat(self, callback_id: str) -> None:
        callback_token = CallbackToken.from_str(callback_id)
        execution = self.get_execution(callback_token.execution_arn)

        # Verify the callback operation exists and is active.
        _, operation = execution.find_callback_operation(callback_id)
        if operation.status != OperationStatus.STARTED:
            msg = f"Callback {callback_id} is not active"
            raise ResourceNotFoundException(msg)

        self._reset_callback_heartbeat_timeout(
            callback_id, execution.durable_execution_arn
        )

    def _validate_invocation_response_and_store(
        self,
        execution_arn: str,
        response: DurableExecutionInvocationOutput,
        execution: Execution,
    ):
        """Validate response status and save it to the store if fine.

        Raises:
            InvalidParameterValueException: If the response status is invalid.
            IllegalStateException: If the response status is valid but the execution is already completed.
        """
        if execution.is_complete:
            msg_already_complete: str = "Execution already completed, ignoring result"

            raise IllegalStateException(msg_already_complete)

        if response.status is None:
            msg_status_required: str = "Response status is required"

            raise InvalidParameterValueException(msg_status_required)

        match response.status:
            case InvocationStatus.FAILED:
                if response.result is not None:
                    msg_failed_result: str = (
                        "Cannot provide a Result for FAILED status."
                    )
                    raise InvalidParameterValueException(msg_failed_result)
                logger.info("[%s] Execution failed", execution_arn)
                self._fail_workflow(execution_arn, response.error)

            case InvocationStatus.SUCCEEDED:
                if response.error is not None:
                    msg_success_error: str = (
                        "Cannot provide an Error for SUCCEEDED status."
                    )
                    raise InvalidParameterValueException(msg_success_error)
                if (
                    execution.parent_execution_arn is not None
                    and response.result is not None
                    and payload_size_bytes(response.result)
                    > MAX_CHAINED_INVOKE_PAYLOAD_BYTES
                ):
                    # A child returns its result to the parent's chained
                    # invoke, which caps it; the service applies the same
                    # bound to the invocation output as to a checkpoint.
                    logger.info("[%s] Child result exceeds the limit", execution_arn)
                    self._fail_workflow(
                        execution_arn,
                        ErrorObject.from_message(
                            CHILD_EXECUTION_OUTPUT_TOO_LARGE_MESSAGE
                        ),
                    )
                    return
                logger.info("[%s] Execution succeeded", execution_arn)
                self._complete_workflow(
                    execution_arn, result=response.result, error=None
                )

            case InvocationStatus.PENDING:
                # A paused execution answers the running invocation's
                # checkpoint without a token and defers its next invocation;
                # that invocation must stop as PENDING even with nothing
                # pending, and resume re-invokes it. Any other PENDING needs
                # pending operations or a change the handler has not seen
                # since its input was built. The unseen-change case happens
                # when an operation completes after this invocation's input
                # was built but before this response is validated.
                if (
                    not execution.has_deferred_invocation
                    and not execution.has_pending_operations(execution)
                    and not execution.has_unseen_changes()
                ):
                    msg_pending_ops: str = (
                        "Cannot return PENDING status with no pending operations."
                    )
                    raise InvalidParameterValueException(msg_pending_ops)
                logger.info("[%s] Execution pending async work", execution_arn)

            case _:
                msg_unexpected_status: str = (
                    f"Unexpected invocation status: {response.status}"
                )
                raise IllegalStateException(msg_unexpected_status)

    def _begin_invocation(
        self, execution_arn: str
    ) -> tuple[Execution, DurableExecutionInvocationInput] | None:
        """Claim the invocation gate and build the handler input.

        Returns the execution and its invocation input when this call
        claims the gate (PRE_INVOKE -> INVOKING); returns None when the
        execution is already complete, the gate is COMPLETED, or another
        invocation is in flight (recording a deferred re-invoke).

        Building the input records, on the execution's serial lane, the
        sequence the handler has now observed. A completion queued behind
        this call is touched after it, so it counts as unseen.
        """
        execution = self._store.load(execution_arn)

        if execution.is_complete:
            logger.info(
                "[%s] Execution already completed, ignoring invoke",
                execution_arn,
            )
            self._set_invocation_gate(execution_arn, InvocationState.COMPLETED)
            return None

        current_state = self._invocation_gate(execution_arn)
        if current_state is InvocationState.COMPLETED:
            logger.info(
                "[%s] Invocation state already COMPLETED, not re-invoking",
                execution_arn,
            )
            return None
        if current_state is InvocationState.INVOKING:
            # Another invocation is in flight. Record the
            # re-invoke intent; the in-flight handler's post-invoke
            # hook consults needs_reinvoke and schedules a follow-up.
            execution.needs_reinvoke = True
            self._store.save(execution)
            logger.info(
                "[%s] Handler already INVOKING; deferring re-invoke",
                execution_arn,
            )
            return None

        if execution.is_paused:
            execution.defer_invocation()
            self._store.save(execution)
            logger.debug(
                "[%s] Holding back scheduled invocation while paused",
                execution_arn,
            )
            return None

        # Claim the gate: at most one handler invocation per
        # execution in flight.
        self._set_invocation_gate(execution_arn, InvocationState.INVOKING)
        execution.begin_new_invocation()
        invocation_input = self._invoker.create_invocation_input(execution=execution)
        execution.mark_state_delivered()
        self._store.save(execution)
        return execution, invocation_input

    def _finish_invocation(
        self,
        execution_arn: str,
        invoke_response: InvokeResponse,
        invocation_start: datetime,
        invocation_end: datetime,
    ) -> None:
        """Apply a completed handler invocation.

        Records the attempt, validates the response (completing, failing
        or retrying), resets the retry counter on a clean run, and releases
        the gate to PRE_INVOKE (re-invoking if a trigger was deferred) or
        COMPLETED.
        """
        execution = self._store.load(execution_arn)

        execution.record_invocation_completion(
            invocation_start,
            invocation_end,
            invoke_response.request_id,
        )
        self._store.save(execution)

        if execution.is_complete:
            # A stop / timeout landed while we were invoking — the
            # terminal state is authoritative; the handler's
            # response does not overwrite it.
            logger.info(
                "[%s] Execution completed during invocation, ignoring result",
                execution_arn,
            )
            self._set_invocation_gate(execution_arn, InvocationState.COMPLETED)
            return

        response = invoke_response.invocation_output
        try:
            self._validate_invocation_response_and_store(
                execution_arn, response, execution
            )
        except (InvalidParameterValueException, IllegalStateException) as e:
            logger.warning(
                "[%s] Lambda output validation failure: %s", execution_arn, e
            )
            error_obj = self._invalid_output_error(str(e))
            # Release the gate before retry scheduling so the retry's
            # invoke finds PRE_INVOKE.
            self._set_invocation_gate(execution_arn, InvocationState.PRE_INVOKE)
            # Only PENDING with no pending operations is retried; every
            # other invalid output fails the execution at once.
            if response.status is InvocationStatus.PENDING:
                self._retry_invocation(
                    execution,
                    error_obj,
                    max_attempts=self.MAX_CONSECUTIVE_INVALID_PENDING_ATTEMPTS,
                )
            else:
                self._fail_workflow(execution_arn, error_obj)
            return

        # A clean invocation resets the retry counter and saves the
        # handler's watermark for the next input's updated operations.
        reset_target = self._store.load(execution_arn)
        reset_target.record_successful_invocation()
        self._store.save(reset_target)

        # Release the gate: terminal -> COMPLETED, otherwise PRE_INVOKE
        # (re-invoking if a trigger was deferred mid-invocation).
        reloaded = self._store.load(execution_arn)
        if reloaded.is_complete:
            self._set_invocation_gate(execution_arn, InvocationState.COMPLETED)
            should_reinvoke = False
        else:
            self._set_invocation_gate(execution_arn, InvocationState.PRE_INVOKE)
            # A deferred trigger is only actionable if something
            # changed that the in-flight handler did not already
            # observe through a checkpoint response. A completion the
            # handler consumed mid-invocation earns no extra
            # invocation.
            should_reinvoke = reloaded.needs_reinvoke and reloaded.has_unseen_changes()
            if reloaded.needs_reinvoke:
                reloaded.needs_reinvoke = False
                self._store.save(reloaded)

        if should_reinvoke:
            self._invoke_execution(execution_arn)
        else:
            # Arm the earliest-pending wake-up.
            self._schedule_earliest_pending(execution_arn)

    def _fail_invocation_not_found(
        self, execution_arn: str, error: ErrorObject
    ) -> None:
        self._set_invocation_gate(execution_arn, InvocationState.PRE_INVOKE)
        self._fail_workflow(execution_arn, error)

    @staticmethod
    def _invalid_output_error(message: str) -> ErrorObject:
        """The error the service fails an execution with for an invalid output."""
        return ErrorObject(
            message=message,
            type="InvalidParameterValueException",
            data=None,
            stack_trace=None,
        )

    def _fail_after_invalid_output(
        self,
        execution_arn: str,
        error: ErrorObject,
        invocation_start: datetime,
        invocation_end: datetime,
        request_id: str | None,
    ) -> None:
        """Fail the execution for an output the invoker could not parse."""
        execution = self._store.load(execution_arn)
        execution.record_invocation_completion(
            invocation_start, invocation_end, request_id or str(uuid.uuid4())
        )
        self._store.save(execution)
        if execution.is_complete:
            # A stop or timeout landed during the invocation and stands.
            self._set_invocation_gate(execution_arn, InvocationState.COMPLETED)
            return
        self._set_invocation_gate(execution_arn, InvocationState.PRE_INVOKE)
        self._fail_workflow(execution_arn, error)

    def _retry_after_timeout(
        self,
        execution_arn: str,
        error: ErrorObject,
        invocation_start: datetime,
        invocation_end: datetime,
    ) -> None:
        execution = self._store.load(execution_arn)
        execution.record_invocation_completion(
            invocation_start, invocation_end, str(uuid.uuid4())
        )
        self._store.save(execution)
        self._set_invocation_gate(execution_arn, InvocationState.PRE_INVOKE)
        self._retry_invocation(execution, error)

    def _retry_after_error(self, execution_arn: str, error: ErrorObject) -> None:
        self._set_invocation_gate(execution_arn, InvocationState.PRE_INVOKE)
        try:
            execution = self._store.load(execution_arn)
        except Exception:  # noqa: BLE001
            return
        self._retry_invocation(execution, error)

    def _invoke_handler(self, execution_arn: str) -> Callable[[], Awaitable[None]]:
        """Create a parameterless callable that captures execution arn for the scheduler."""

        async def invoke() -> None:
            # The gate claim, the blocking Lambda invoke, and the
            # post-invoke processing run as separate steps: the two
            # state-mutation windows run on the execution's worker lane
            # (serialized with checkpoints), while the blocking invoke
            # runs on the invocation pool so concurrent executions
            # (for example a chained child alongside its parent) invoke
            # in parallel instead of queueing on one thread.
            loop = asyncio.get_running_loop()
            try:
                claim = await asyncio.wrap_future(
                    self._registry.submit(
                        execution_arn,
                        CallableTask(lambda: self._begin_invocation(execution_arn)),
                    )
                )
                if claim is None:
                    return
                execution, invocation_input = claim

                invocation_start = self._clock.now()
                invoke_response = await asyncio.wait_for(
                    loop.run_in_executor(
                        self._invocation_pool,
                        lambda: self._invoker.invoke(
                            invoke_identifier(
                                execution.start_input.function_name,
                                execution.start_input.function_qualifier,
                            ),
                            invocation_input,
                            execution.start_input.lambda_endpoint,
                            tenant_id=execution.start_input.tenant_id,
                            account_id=execution.start_input.account_id,
                            region_name=execution.region,
                        ),
                    ),
                    timeout=self._invocation_timeout_seconds,
                )
                if self._closing:
                    return
                invocation_end = self._clock.now()
                await asyncio.wrap_future(
                    self._registry.submit(
                        execution_arn,
                        CallableTask(
                            lambda: self._finish_invocation(
                                execution_arn,
                                invoke_response,
                                invocation_start,
                                invocation_end,
                            )
                        ),
                    )
                )

            except ResourceNotFoundException as err:
                if self._closing:
                    return
                logger.warning("[%s] Function No longer exists", execution_arn)
                # Keep the Lambda API error code, so a parent chained
                # invoke sees ResourceNotFoundException on its operation.
                error_obj = ErrorObject(
                    message=str(err) or "Function not found",
                    type=FUNCTION_NOT_FOUND_ERROR_TYPE,
                    data=None,
                    stack_trace=None,
                )
                await asyncio.wrap_future(
                    self._registry.submit(
                        execution_arn,
                        CallableTask(
                            lambda: self._fail_invocation_not_found(
                                execution_arn, error_obj
                            )
                        ),
                    )
                )

            except InvalidInvocationOutputError as err:
                if self._closing:
                    return
                # The handler ran, but the service cannot parse its output,
                # so it fails the execution without invoking it again.
                invocation_end = self._clock.now()
                logger.warning(
                    "[%s] Lambda output validation failure: %s", execution_arn, err
                )
                error_obj = self._invalid_output_error(str(err))
                request_id = err.request_id
                await asyncio.wrap_future(
                    self._registry.submit(
                        execution_arn,
                        CallableTask(
                            lambda: self._fail_after_invalid_output(
                                execution_arn,
                                error_obj,
                                invocation_start,
                                invocation_end,
                                request_id,
                            )
                        ),
                    )
                )

            except asyncio.TimeoutError:
                if self._closing:
                    return
                # Invocation killed by Lambda timeout. Step operations
                # stay in their current state (STARTED) — no checkpoint
                # was sent. Record the failed invocation and re-invoke.
                invocation_end = self._clock.now()
                logger.warning(
                    "[%s] Invocation timed out after %ds",
                    execution_arn,
                    self._invocation_timeout_seconds,
                )
                error_obj = ErrorObject.from_message(
                    message=f"Function timed out after {self._invocation_timeout_seconds} seconds"
                )
                await asyncio.wrap_future(
                    self._registry.submit(
                        execution_arn,
                        CallableTask(
                            lambda: self._retry_after_timeout(
                                execution_arn,
                                error_obj,
                                invocation_start,
                                invocation_end,
                            )
                        ),
                    )
                )

            except Exception as e:  # noqa: BLE001
                if self._closing:
                    return
                # Handle invocation errors (network, function not found, etc.)
                logger.warning("[%s] Invocation failed: %s", execution_arn, e)
                error_obj = ErrorObject.from_exception(e)
                await asyncio.wrap_future(
                    self._registry.submit(
                        execution_arn,
                        CallableTask(
                            lambda: self._retry_after_error(execution_arn, error_obj)
                        ),
                    )
                )

        return invoke

    def _invoke_execution(self, execution_arn: str, delay: float = 0) -> None:
        """Invoke execution after delay in seconds."""
        completion_event = self._completion_events.get(execution_arn)
        self._scheduler.call_later(
            self._invoke_handler(execution_arn),
            delay=delay,
            completion_event=completion_event,
        )

    def pause_execution(self, execution_arn: str, timeout: float = 60) -> None:
        """Experimental; may change or be removed in a future release.

        Pause an execution and wait for its current invocation to stop.

        If a running invocation sends another checkpoint after the pause is
        applied, its updates are accepted and saved. The response omits the
        checkpoint token, causing the SDK to end the invocation with PENDING.
        Further checkpoints from that invocation are rejected.

        Returns once the pause request is applied and no invocation is running.
        A running step is not interrupted.

        Repeated calls leave an existing pause unchanged and wait again for
        the running invocation to stop. Completed executions are unchanged.

        If this call times out, the pause request is not cancelled.

        Args:
            execution_arn: Execution to pause.
            timeout: Maximum wait in real seconds. Must be finite and positive.

        Raises:
            InvalidParameterValueException: If the ARN is blank.
            ResourceNotFoundException: If the execution does not exist.
            ValueError: If timeout is not finite and positive.
            TimeoutError: If the pause wait times out.
        """

        if not math.isfinite(timeout) or timeout <= 0:
            msg = "timeout must be finite and positive"
            raise ValueError(msg)
        deadline = time.monotonic() + timeout

        self._validate_execution_arn(execution_arn)
        pause = self._registry.submit(
            execution_arn,
            CallableTask(lambda: self._set_paused(execution_arn)),
        )

        timeout_message = (
            f"Execution {execution_arn} did not become idle within {timeout:g} seconds "
            "of requesting pause. The pause request has not been cancelled."
        )

        done, _ = wait([pause], timeout=max(0, deadline - time.monotonic()))
        if not done:
            raise TimeoutError(timeout_message)
        pause.result()

        self._wait_until_idle(execution_arn, deadline, timeout_message)

    def resume_execution(self, execution_arn: str) -> None:
        """Experimental; may change or be removed in a future release.

        Make the local checkpoint server answer this execution's
        checkpoints with a token again.

        Starts the invocation that pause_execution(arn) held back, if any.

        Repeated calls leave an execution that is not paused unchanged.
        Completed executions are unchanged.

        Raises:
            InvalidParameterValueException: If the ARN is blank.
            ResourceNotFoundException: If the execution does not exist.
        """
        self._validate_execution_arn(execution_arn)
        self._registry.submit(
            execution_arn,
            CallableTask(lambda: self._resume_execution(execution_arn)),
        ).result()

    def _set_paused(self, execution_arn: str) -> None:
        execution = self.get_execution(execution_arn)
        if execution.is_complete or execution.is_paused:
            return
        execution.pause()
        self._store.save(execution)

    def _resume_execution(self, execution_arn: str) -> None:
        execution = self.get_execution(execution_arn)
        if execution.is_complete or not execution.is_paused:
            return

        deferred = execution.resume()

        self._store.save(execution)
        if deferred:
            self._invoke_execution(execution_arn)

    def _wait_until_idle(
        self, execution_arn: str, deadline: float, timeout_message: str
    ) -> None:
        """Wait for no invocation to be running. Raise at the deadline."""
        while self._invocation_gate(execution_arn) is InvocationState.INVOKING:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(timeout_message)
            time.sleep(min(0.005, remaining))

    def _complete_workflow(
        self, execution_arn: str, result: str | None, error: ErrorObject | None
    ):
        """Complete workflow - handles both success and failure with terminal state validation."""
        execution = self._store.load(execution_arn)

        if execution.is_complete:
            msg: str = "Cannot make multiple close workflow decisions."

            raise IllegalStateException(msg)

        if error is not None:
            self.fail_execution(execution_arn, error)
        else:
            self.complete_execution(execution_arn, result)

    def _fail_workflow(self, execution_arn: str, error: ErrorObject | None):
        """Fail workflow with terminal state validation."""
        execution = self._store.load(execution_arn)

        if execution.is_complete:
            msg: str = "Cannot make multiple close workflow decisions."

            raise IllegalStateException(msg)

        self.fail_execution(execution_arn, error)

    def _retry_invocation(
        self,
        execution: Execution,
        error: ErrorObject,
        max_attempts: int | None = None,
    ) -> None:
        """Handle retry logic or fail execution if retries exhausted.

        Budget: ``max_attempts`` attempts, by default
        ``MAX_CONSECUTIVE_FAILED_ATTEMPTS``, per ``RETRY_BACKOFF_SECONDS``
        backoff. Increments the counter BEFORE the threshold check so an
        attempt-N failure that reaches the ceiling fails the execution
        rather than scheduling a pointless retry.
        """
        if max_attempts is None:
            max_attempts = self.MAX_CONSECUTIVE_FAILED_ATTEMPTS
        execution.consecutive_failed_invocation_attempts += 1
        self._store.save(execution)

        if execution.consecutive_failed_invocation_attempts >= max_attempts:
            # Budget exhausted — fail the execution with the last
            # observed error.
            self._fail_workflow(
                execution_arn=execution.durable_execution_arn, error=error
            )
            return

        # Schedule retry with backoff via the same _invoke_execution
        # entry point, so the at-most-one-invocation guarantee still
        # applies.
        self._invoke_execution(
            execution_arn=execution.durable_execution_arn,
            delay=self.RETRY_BACKOFF_SECONDS,
        )

    def _complete_events(self, execution_arn: str):
        # complete doesn't actually checkpoint explicitly
        if event := self._completion_events.get(execution_arn):
            event.set()
        if timeout_future := self._execution_timeouts.pop(execution_arn, None):
            timeout_future.cancel()
        # A terminal parent stops its map runs. The post does not wait.
        self._distributed_map_runs.post_to_parent(execution_arn, ParentEnded())
        self._complete_distributed_map_child(execution_arn)
        self._notify_parent_of_terminal_child(execution_arn)

    def _notify_parent_of_terminal_child(self, child_arn: str) -> None:
        """Complete the parent's CHAINED_INVOKE operation for a terminal child.

        The link from a child to its parent operation is looked up in
        memory first. A runner restart empties that map. Both halves of
        the link are persisted: the child's parent ARN and the parent's
        map of operation id to child ARN. So a miss falls back to the
        store, and a child that completes after a restart still reaches
        its parent. No-op for an execution without a parent. The
        parent-side transition runs on the parent's worker lane and the
        parent is re-invoked to observe it.
        """
        with self._links_lock:
            link: tuple[str, str] | None = self._chained_invoke_links.pop(
                child_arn, None
            )
        child: Execution | None = None
        try:
            child = self._store.load(child_arn)
        except Exception:  # noqa: BLE001 — never let linkage failure kill the child's terminal path
            logger.exception("[%s] Failed to read terminal execution", child_arn)
        if link is None:
            link = self._persisted_link(child)
        if link is None:
            return
        parent_arn, operation_id = link

        if child is None:
            status: OperationStatus = OperationStatus.FAILED
            result: str | None = None
            error: ErrorObject | None = ErrorObject.from_message(
                "Chained invoke target completed but its outcome could not be read."
            )
        else:
            status, result, error = self._child_terminal_to_completion(child)

        self._registry.submit(
            parent_arn,
            CallableTask(
                lambda: self._apply_chained_invoke_completion(
                    parent_arn, operation_id, status, result, error
                )
            ),
        )
        self._invoke_execution(parent_arn)

    def _persisted_link(self, child: Execution | None) -> tuple[str, str] | None:
        """Rebuild a child's link to its parent operation from the store.

        Returns None when the child has no parent, when the parent cannot
        be read, or when the parent no longer lists the child.
        """
        if child is None or child.parent_execution_arn is None:
            return None
        try:
            parent: Execution = self._store.load(child.parent_execution_arn)
        except Exception:  # noqa: BLE001 — a missing parent must not kill the child's terminal path
            logger.exception(
                "[%s] Failed to read parent %s",
                child.durable_execution_arn,
                child.parent_execution_arn,
            )
            return None
        for operation_id, child_arn in parent.chained_invoke_children.items():
            if child_arn == child.durable_execution_arn:
                return (parent.durable_execution_arn, operation_id)
        return None

    @staticmethod
    def _child_terminal_to_completion(
        child: Execution,
    ) -> tuple[OperationStatus, str | None, ErrorObject | None]:
        """Map a terminal child execution to the parent operation outcome."""
        result_output = child.result
        status: ExecutionStatus = child.current_status()
        match status:
            case ExecutionStatus.SUCCEEDED:
                return (
                    OperationStatus.SUCCEEDED,
                    result_output.result if result_output else None,
                    None,
                )
            case ExecutionStatus.TIMED_OUT:
                # A timed-out child carries no payload; the service reports
                # a fixed error type and the child's execution timeout.
                return (
                    OperationStatus.TIMED_OUT,
                    None,
                    chained_invoke_timeout_error(
                        child.start_input.execution_timeout_seconds
                    ),
                )
            case ExecutionStatus.STOPPED:
                # A stopped child surfaces the error object that the stop
                # request carried, as the service does.
                return (
                    OperationStatus.STOPPED,
                    None,
                    result_output.error if result_output else None,
                )
            case ExecutionStatus.FAILED:
                error = (
                    result_output.error
                    if result_output and result_output.error
                    else ErrorObject.from_message("Chained invoke failed.")
                )
                return (OperationStatus.FAILED, None, error)
            case ExecutionStatus.RUNNING:
                msg: str = (
                    f"Child execution {child.durable_execution_arn} has not "
                    "reached a terminal state."
                )
                raise IllegalStateException(msg)
            case _:
                assert_never(status)

    def _apply_chained_invoke_completion(
        self,
        parent_arn: str,
        operation_id: str,
        status: OperationStatus,
        result: str | None,
        error: ErrorObject | None,
    ) -> None:
        """Stamp a chained-invoke outcome onto the parent operation.

        Runs on the parent's worker lane. Drops the outcome when the
        parent is already terminal (its terminal state is authoritative)
        or when the operation already completed.
        """
        try:
            execution = self.get_execution(parent_arn)
        except ResourceNotFoundException:
            logger.warning(
                "[%s] Parent not found for chained invoke %s", parent_arn, operation_id
            )
            return
        if execution.is_complete:
            return
        _, operation = execution.find_operation(operation_id)
        # Must agree with Execution.complete_chained_invoke, which
        # accepts only STARTED; a raise here would land in a lane
        # future nobody awaits.
        if operation.status is not OperationStatus.STARTED:
            return
        execution.complete_chained_invoke(
            operation_id,
            status,
            result=result,
            error=error,
            now=self._clock.now(),
        )
        self._store.update(execution)

    def wait_until_complete(
        self, execution_arn: str, timeout: float | None = None
    ) -> bool:
        """Block until execution completion. Don't do this unless you actually want to block.

        Args
            timeout (int|float|None): Wait for event to set until this timeout.

        Returns:
            True when set. False if the event timed out without being set.
        """
        if event := self._completion_events.get(execution_arn):
            return event.wait(timeout)

        # this really shouldn't happen - implies execution timed out?
        msg: str = "execution does not exist."

        raise ResourceNotFoundException(msg)

    def complete_execution(self, execution_arn: str, result: str | None = None) -> None:
        """Complete execution successfully (COMPLETE_WORKFLOW_EXECUTION decision)."""
        logger.debug("[%s] Completing execution with result: %s", execution_arn, result)
        execution: Execution = self._store.load(execution_arn=execution_arn)
        execution.complete_success(result=result, now=self._clock.now())
        self._store.update(execution)
        if execution.result is None:
            msg: str = "Execution result is required"
            raise IllegalStateException(msg)
        self._complete_events(execution_arn=execution_arn)

    def fail_execution(self, execution_arn: str, error: ErrorObject | None) -> None:
        """Fail execution with optional error (FAIL_WORKFLOW_EXECUTION decision)."""
        logger.error("[%s] Completing execution with error: %s", execution_arn, error)
        execution: Execution = self._store.load(execution_arn=execution_arn)
        execution.complete_fail(error=error, now=self._clock.now())
        self._store.update(execution)
        # set by complete_fail
        if execution.result is None:
            msg: str = "Execution result is required"
            raise IllegalStateException(msg)
        self._complete_events(execution_arn=execution_arn)

    # region ExecutionObserver
    def on_completed(self, execution_arn: str, result: str | None = None) -> None:
        """Complete execution successfully. Observer method triggered by notifier."""
        self.complete_execution(execution_arn, result)

    def on_failed(self, execution_arn: str, error: ErrorObject | None) -> None:
        """Fail execution. Observer method triggered by notifier."""
        self.fail_execution(execution_arn, error)

    def on_timed_out(self, execution_arn: str, error: ErrorObject) -> None:
        """Handle execution timeout (workflow timeout)."""
        logger.warning("[%s] Execution timed out.", execution_arn)
        self._registry.submit(
            execution_arn,
            CallableTask(lambda: self._apply_timeout(execution_arn, error)),
        ).result()
        self._complete_events(execution_arn=execution_arn)

    def _apply_timeout(self, execution_arn: str, error: ErrorObject) -> None:
        execution = self._store.load(execution_arn=execution_arn)
        execution.complete_timeout(error=error, now=self._clock.now())
        self._store.update(execution)

    def on_stopped(self, execution_arn: str, error: ErrorObject) -> None:
        """Handle execution stop."""
        # This should not be called directly - stop_execution handles termination
        self.fail_execution(execution_arn, error)

    def on_callback_created(
        self,
        execution_arn: str,
        operation_id: str,
        callback_options: CallbackOptions | None,
        callback_token: CallbackToken,
    ) -> None:
        """Handle callback creation. Observer method triggered by notifier."""
        callback_id = callback_token.to_str()
        logger.debug(
            "[%s] Callback created for operation %s with callback_id: %s",
            execution_arn,
            operation_id,
            callback_id,
        )

        # Schedule callback timeouts if configured
        self._schedule_callback_timeouts(execution_arn, callback_options, callback_id)

    def on_chained_invoke_started(
        self,
        execution_arn: str,
        operation_id: str,
        function_name: str,
        tenant_id: str | None,
        payload: str | None,
    ) -> None:
        """Dispatch a chained-invoke target. Observer method triggered by notifier.

        Scheduling only: the dispatch itself runs off the caller's
        worker lane so the checkpoint that raised the effect returns
        without waiting on the target.
        """
        completion_event = self._completion_events.get(execution_arn)
        self._scheduler.call_later(
            self._dispatch_chained_invoke(
                execution_arn, operation_id, function_name, tenant_id, payload
            ),
            completion_event=completion_event,
        )

    def on_distributed_map_started(
        self,
        execution_arn: str,
        operation_id: str,
        options: DistributedMapOptions,
    ) -> None:
        """Schedule a distributed map run off the caller's worker lane."""

        async def run() -> None:
            # After shutdown no run starts, so the operation stays PENDING.
            if self._closing:
                return
            try:
                started: DistributedMapRun | None = await asyncio.wrap_future(
                    self._registry.submit(
                        execution_arn,
                        CallableTask(
                            lambda: self._create_distributed_map_run(
                                execution_arn, operation_id
                            )
                        ),
                    )
                )
            except Exception:  # noqa: BLE001  # a start failure fails the operation
                if self._closing:
                    return
                logger.exception(
                    "[%s] Distributed map run failed to start for %s",
                    execution_arn,
                    operation_id,
                )
                outcome = DistributedMapRunOutcome.start_failure()
                await self._finish_distributed_map(
                    execution_arn, operation_id, outcome.status, outcome.details
                )
                return
            if started is None or self._closing:
                return
            try:
                self._start_distributed_map_engine(started, operation_id, options)
            except Exception:  # noqa: BLE001  # a start failure fails the operation
                self._distributed_map_runs.remove(execution_arn, started.run_id)
                self._close_distributed_map_reader_pool(execution_arn, started.run_id)
                if self._closing:
                    return
                logger.exception(
                    "[%s] Distributed map engine failed to start for %s",
                    execution_arn,
                    operation_id,
                )
                outcome = DistributedMapRunOutcome.start_failure()
                await self._finish_distributed_map(
                    execution_arn, operation_id, outcome.status, outcome.details
                )

        self._scheduler.call_later(
            run, completion_event=self._completion_events.get(execution_arn)
        )

    # endregion ExecutionObserver

    # region Chained invoke
    def _dispatch_chained_invoke(
        self,
        execution_arn: str,
        operation_id: str,
        function_name: str,
        tenant_id: str | None,
        payload: str | None,
    ) -> Callable[[], Awaitable[None]]:
        """Build the dispatch coroutine for a chained-invoke operation."""

        async def dispatch() -> None:
            loop = asyncio.get_running_loop()
            try:
                result: DispatchResult = await loop.run_in_executor(
                    self._dispatch_pool,
                    lambda: self._resolve_dispatch(
                        execution_arn,
                        operation_id,
                        function_name,
                        tenant_id,
                        payload,
                    ),
                )
                if self._closing:
                    return

                match result:
                    case StartChild(child_start=child_start):
                        await loop.run_in_executor(
                            self._dispatch_pool,
                            lambda: self._start_child_execution(
                                execution_arn, operation_id, child_start
                            ),
                        )
                    case RunInvocation(invocation=invocation):
                        invocation_result: ChildOutcome = await loop.run_in_executor(
                            self._target_pool, invocation
                        )
                        if self._closing:
                            return
                        await self._finish_from_outcome(
                            execution_arn, operation_id, invocation_result
                        )
                    case KnownOutcome(outcome=outcome):
                        await self._finish_from_outcome(
                            execution_arn, operation_id, outcome
                        )
                    case _:
                        assert_never(result)
            except Exception:
                if self._closing:
                    # The pools refuse work after shutdown, and a target
                    # may raise after it. Neither outcome is applied.
                    return
                logger.exception(
                    "[%s] Chained invoke dispatch failed for %s",
                    execution_arn,
                    operation_id,
                )
                # An unexpected dispatch failure has no Lambda API error
                # code, so the error carries a message only.
                error = ErrorObject(
                    message="Chained invoke could not be dispatched.",
                    type=None,
                    data=None,
                    stack_trace=None,
                )
                await self._finish_from_outcome(
                    execution_arn, operation_id, ChildOutcome(error=error)
                )

        return dispatch

    def preflight_chained_invoke(self, function_name: str) -> ErrorObject | None:
        """Resolve a chained-invoke target at checkpoint time.

        Returns the error that fails the operation in the checkpoint
        response, or ``None`` when the target can be dispatched. Runs on
        the parent's worker lane inside the checkpoint, so it must not
        block: the dispatcher answers from what it already holds.
        """
        if self._child_dispatcher is None:
            return failed_to_start(
                "This runner has no chained-invoke dispatcher configured."
            ).outcome.error
        try:
            target: FunctionTarget = parse_function_target(function_name)
        except ValueError:
            return failed_to_start(
                INVALID_FUNCTION_ARN_MESSAGE_FORMAT.format(function_name)
            ).outcome.error
        outcome: ChildOutcome | None = self._child_dispatcher.preflight(target)
        return outcome.error if outcome is not None else None

    def _resolve_dispatch(
        self,
        execution_arn: str,
        operation_id: str,  # noqa: ARG002 — part of the request identity in logs
        function_name: str,
        tenant_id: str | None,
        payload: str | None,
    ) -> DispatchResult:
        """Resolve the dispatch result for a chained-invoke request."""
        if self._child_dispatcher is None:
            return failed_to_start(
                "This runner has no chained-invoke dispatcher configured."
            )
        parent: Execution = self._store.load(execution_arn)
        if parent.is_complete:
            # The parent reached a terminal state between the checkpoint
            # and this dispatch; its terminal state is authoritative.
            return KnownOutcome(outcome=ChildOutcome())
        # Checkpoint validation already rejected a malformed target; this
        # guards a dispatch that bypassed it.
        try:
            target: FunctionTarget = parse_function_target(function_name)
        except ValueError:
            return failed_to_start(
                INVALID_FUNCTION_ARN_MESSAGE_FORMAT.format(function_name)
            )
        request = ChainedInvokeRequest(
            parent_execution_arn=execution_arn,
            operation_id=operation_id,
            function_name=target.name,
            qualifier=target.qualifier,
            tenant_id=tenant_id,
            # An invoke without a payload delivers an empty JSON object
            # to the target, matching the Lambda Invoke API.
            payload=payload if payload is not None else "{}",
            account_id=parent.start_input.account_id,
            trace_fields=parent.start_input.trace_fields,
        )
        return self._child_dispatcher.dispatch(request)

    async def _finish_from_outcome(
        self, execution_arn: str, operation_id: str, outcome: ChildOutcome
    ) -> None:
        """Complete the operation from a known outcome and re-invoke."""
        status: OperationStatus
        if outcome.timed_out:
            status = OperationStatus.TIMED_OUT
        elif outcome.error is None:
            status = OperationStatus.SUCCEEDED
        else:
            status = OperationStatus.FAILED
        await asyncio.wrap_future(
            self._registry.submit(
                execution_arn,
                CallableTask(
                    lambda: self._apply_chained_invoke_completion(
                        execution_arn,
                        operation_id,
                        status,
                        outcome.result,
                        outcome.error,
                    )
                ),
            )
        )
        self._invoke_execution(execution_arn)

    def _start_child_execution(
        self,
        parent_arn: str,
        operation_id: str,
        child_start: StartDurableExecutionInput,
    ) -> None:
        """Create, link, and launch a child durable execution.

        The linkage is registered and recorded on the parent before the
        child's first invocation is scheduled, so a child that
        completes immediately still finds its link. The child is pinned
        to its parent's endpoint before that first invocation, so it is
        invoked where the parent's chained targets go.
        """
        # Shutdown can begin while this task runs. The check and the
        # count are one step under the condition, and shutdown waits for
        # the count to reach zero. So nothing is persisted or scheduled
        # after shutdown: a child created then would never be invoked.
        with self._closing_cond:
            if self._closing:
                return
            self._child_starts_in_flight += 1
        try:
            child: Execution = self._create_execution(
                child_start, parent_execution_arn=parent_arn
            )
            child_arn: str = child.durable_execution_arn
            self._invoker.inherit_endpoint(child_arn, parent_arn)
            with self._links_lock:
                self._chained_invoke_links[child_arn] = (parent_arn, operation_id)
            self._registry.submit(
                parent_arn,
                CallableTask(
                    lambda: self._record_child_on_parent(
                        parent_arn, operation_id, child_arn
                    )
                ),
            ).result()
            self._launch_execution(child, child_start.execution_timeout_seconds)
        finally:
            with self._closing_cond:
                self._child_starts_in_flight -= 1
                self._closing_cond.notify_all()

    def _record_child_on_parent(
        self, parent_arn: str, operation_id: str, child_arn: str
    ) -> None:
        """Record a child execution ARN on the parent's operation.

        Runs on the parent's worker lane. No-op when the parent is
        already terminal.
        """
        try:
            execution = self.get_execution(parent_arn)
        except ResourceNotFoundException:
            return
        if execution.is_complete:
            return
        execution.record_chained_invoke_child(operation_id, child_arn)
        self._store.update(execution)

    # endregion Chained invoke

    # region Distributed map
    def _create_distributed_map_run(
        self, execution_arn: str, operation_id: str
    ) -> DistributedMapRun | None:
        """Create the run and move the operation to STARTED. None when it does not apply."""
        try:
            execution = self.get_execution(execution_arn)
        except ResourceNotFoundException:
            return None
        if execution.is_complete:
            return None
        _, operation = execution.find_operation(operation_id)
        if operation.status is not OperationStatus.PENDING:
            return None
        # The local execution ARN is ``<uuid>/<invocation id>``, which the SDK does
        # not accept as a run ARN parent. So the run ARN extends the execution's
        # ARN in durable execution form.
        invocation_id = execution.durable_execution_arn.rpartition("/")[2]
        run = DistributedMapRun.create(
            execution_arn=execution_arn,
            parent_arn=(
                f"{execution.function_arn(self._region)}/durable-execution/"
                f"{execution.start_input.execution_name}/{invocation_id}"
            ),
            account_id=execution.start_input.account_id,
            started_at=self._clock.now(),
        )
        execution.mark_distributed_map_started(
            operation_id, run.run_arn, now=run.started_at
        )
        self._store.update(execution)
        return run

    def _start_distributed_map_engine(
        self,
        run: DistributedMapRun,
        operation_id: str,
        options: DistributedMapOptions,
    ) -> None:
        """Build the run's state and engine and start its lane."""
        reader = options.source.reader_config
        state = DistributedMapState(
            run=run,
            operation_id=operation_id,
            options=options,
            skip_backoffs=self._distributed_map_skip_backoffs,
            limits=RunLimits.from_options(options),
            retry_policy=RetryPolicy.from_processor_config(options.processor),
            tolerance=CompletionTolerance.create(options.completion_config),
            reader_state=reader.initial_state if reader is not None else None,
        )
        runs = self._distributed_map_runs
        parent_arn = run.execution_arn
        run_id = run.run_id

        def finish(outcome: DistributedMapRunOutcome) -> None:
            # call_later awaits func() only when func is a coroutine function,
            # so the closure must be async def. A lambda returning the
            # coroutine would never run it.
            async def complete() -> None:
                await self._finish_distributed_map(
                    parent_arn, operation_id, outcome.status, outcome.details
                )

            self._scheduler.call_later(
                complete, completion_event=self._completion_events.get(parent_arn)
            )

        def remove() -> None:
            children = runs.remove(parent_arn, run_id)
            self._close_distributed_map_reader_pool(parent_arn, run_id)
            # Only a forced close gets here with children linked.
            for child_arn in children:
                self._stop_distributed_map_child(child_arn, ITEM_STOPPED_ERROR)

        # A durable reader's page waits for its reader execution, which can
        # call targets on the target pool. So reader calls run on a pool of
        # their own, and never hold a target pool worker. One worker is
        # enough, because a run reads one page at a time.
        reader_pool = DaemonThreadPool(
            max_workers=1, thread_name_prefix="durable-distributed-map-reader"
        )
        try:
            engine = DistributedMapEngine(
                state,
                functions=self._distributed_map_functions,
                reader_pool=reader_pool,
                processor_pool=self._target_pool,
                post=lambda event: runs.post(parent_arn, run_id, event),
                call_later=lambda delay, callback: self._scheduler.call_later(
                    callback, delay=delay
                ),
                clock=self._clock,
                finish=finish,
                remove=remove,
                is_closing=lambda: self._closing,
                start_child=lambda start: self._start_distributed_map_child(
                    parent_arn, run_id, start
                ),
                run_reader=lambda start, stop_flag: self._run_distributed_map_reader(
                    parent_arn, start, stop_flag
                ),
                stop_child=self._stop_distributed_map_child,
                run_children=lambda: runs.run_children(parent_arn, run_id),
                remove_children=lambda: runs.remove_run_children(parent_arn, run_id),
            )
        except BaseException:  # noqa: BLE001  # close the reader pool before re-raising
            reader_pool.shutdown(wait=False, cancel_futures=True)
            raise

        with self._closing_cond:
            if self._closing:
                reader_pool.shutdown(wait=False, cancel_futures=True)
                return
            self._distributed_map_reader_pools[(parent_arn, run_id)] = reader_pool
        # The lane is registered before the first event is posted.
        if not runs.start(parent_arn, run_id, engine):
            self._close_distributed_map_reader_pool(parent_arn, run_id)
            return
        # The parent can end before the run is registered. Its ParentEnded
        # post then found no run, so the run is stopped here instead. A
        # parent that ends after this read posts to the registered run.
        try:
            ended = self.get_execution(parent_arn).is_complete
        except ResourceNotFoundException:
            ended = True
        runs.post(parent_arn, run_id, ParentEnded() if ended else Start())

    def _close_distributed_map_reader_pool(self, parent_arn: str, run_id: str) -> None:
        """Shut down one run's reader pool without waiting. No-op when it is gone."""
        with self._closing_cond:
            reader_pool = self._distributed_map_reader_pools.pop(
                (parent_arn, run_id), None
            )
        if reader_pool is not None:
            reader_pool.shutdown(wait=False, cancel_futures=True)

    def _start_distributed_map_child(
        self, parent_arn: str, run_id: str, start: ChildStart
    ) -> ChildStartResult:
        """Create, link and launch one durable batch's child. None when not launched.

        This runs on a processor-pool thread inside the child-start gate
        that chained invoke uses. So shutdown waits for it, and leaves no
        persisted child that is neither launched nor terminal. An execution
        of the processor that already has the child's name is reported
        instead.
        """
        with self._closing_cond:
            if self._closing:
                return None
            self._child_starts_in_flight += 1
        try:
            # A name stays held after its execution ends, so any status matches.
            holders, _ = self._store.query(
                function_name=start.target.name,
                execution_name=start.execution_name,
                limit=1,
            )
            if holders:
                holder_arn: str = holders[0].durable_execution_arn
                # This attempt's own child counts as started.
                own = (parent_arn, run_id, start.batch, start.attempt)
                if self._distributed_map_runs.child_link(holder_arn) == own:
                    return ChildStarted()
                return ChildNameHeld(holder_arn)
            # No parent ARN marks a chained-invoke child, with its output cap.
            child = self._create_execution(
                _distributed_map_execution_input(start, start.execution_name),
                parent_execution_arn=None,
            )
            child_arn: str = child.durable_execution_arn
            self._invoker.inherit_endpoint(child_arn, parent_arn)
            if not self._distributed_map_runs.register_child(
                child_arn, parent_arn, run_id, start.batch, start.attempt
            ):
                # Only a forced close gets here. Registry shutdown does not wait
                # for queued work, so the stop is waited for inside the gate.
                self._registry.submit(
                    child_arn,
                    CallableTask(
                        lambda: self._apply_stop(child_arn, ITEM_STOPPED_ERROR)
                    ),
                ).result()
                return None
            self._launch_execution(child, start.config.execution_timeout_seconds)
            return ChildStarted()
        finally:
            with self._closing_cond:
                self._child_starts_in_flight -= 1
                self._closing_cond.notify_all()

    def _run_distributed_map_reader(
        self, parent_arn: str, start: ReaderStart, stop_flag: threading.Event
    ) -> ReaderExecutionEnd | None:
        """Run one page call's reader execution and wait for its end.

        The start runs inside the child-start gate, so shutdown leaves no
        persisted reader execution that is neither launched nor terminal.
        The wait runs outside the gate, so shutdown never waits for it.
        Returns None when the stop flag is set or the runner is closing
        before the execution ends. The run never stops the execution.
        """
        with self._closing_cond:
            if self._closing:
                return None
            self._child_starts_in_flight += 1
        try:
            # A page call has no execution name, so each one gets a generated name.
            execution = self._create_execution(
                _distributed_map_execution_input(start, str(uuid.uuid4())),
                parent_execution_arn=None,
            )
            reader_arn: str = execution.durable_execution_arn
            self._invoker.inherit_endpoint(reader_arn, parent_arn)
            self._launch_execution(execution, start.config.execution_timeout_seconds)
        finally:
            with self._closing_cond:
                self._child_starts_in_flight -= 1
                self._closing_cond.notify_all()
        event = self._completion_events[reader_arn]
        # The default clear_on_set removes the event even on a timeout, and a
        # removed event never reports set.
        while not event.wait(DISTRIBUTED_MAP_READER_POLL_SECONDS, clear_on_set=False):
            if stop_flag.is_set() or self._closing:
                return None
        event.remove()
        ended = self._store.load(reader_arn)
        result = ended.result
        return ReaderExecutionEnd(
            status=ended.current_status().value,
            result=result.result if result is not None else None,
            error=result.error if result is not None else None,
        )

    def _stop_distributed_map_child(self, child_arn: str, error: ErrorObject) -> None:
        """Stop a child on its own lane without waiting. A run lane never waits on another."""
        self._registry.submit(
            child_arn, CallableTask(lambda: self._apply_stop(child_arn, error))
        )

    def _complete_distributed_map_child(self, execution_arn: str) -> None:
        """Report a terminal execution to its run when it is a durable batch's child."""
        # Only a linked child is read, so other executions' terminal paths do no
        # distributed map work.
        if not self._distributed_map_runs.is_child(execution_arn):
            return
        execution = self._store.load(execution_arn)
        result = execution.result
        self._distributed_map_runs.complete_child(
            execution_arn,
            execution.current_status().value,
            result.result if result is not None else None,
            result.error if result is not None else None,
        )

    async def _finish_distributed_map(
        self,
        execution_arn: str,
        operation_id: str,
        status: OperationStatus,
        details: DistributedMapDetails,
    ) -> None:
        """Complete the operation on the parent's lane and re-invoke the parent."""
        if self._closing:
            return
        try:
            applied: bool = await asyncio.wrap_future(
                self._registry.submit(
                    execution_arn,
                    CallableTask(
                        lambda: self._apply_distributed_map_completion(
                            execution_arn, operation_id, status, details
                        )
                    ),
                )
            )
        except Exception:  # noqa: BLE001  # a completion failure is not retried
            if not self._closing:
                logger.exception(
                    "[%s] Distributed map completion failed for %s",
                    execution_arn,
                    operation_id,
                )
            return
        if applied:
            self._invoke_execution(execution_arn)

    def _apply_distributed_map_completion(
        self,
        execution_arn: str,
        operation_id: str,
        status: OperationStatus,
        details: DistributedMapDetails,
    ) -> bool:
        """Apply a run outcome unless the parent or operation already ended."""
        try:
            execution = self.get_execution(execution_arn)
        except ResourceNotFoundException:
            return False
        if execution.is_complete:
            return False
        _, operation = execution.find_operation(operation_id)
        if operation.status not in (OperationStatus.PENDING, OperationStatus.STARTED):
            return False
        execution.complete_distributed_map(
            operation_id, status, details, now=self._clock.now()
        )
        self._store.update(execution)
        return True

    # endregion Distributed map

    # region Callback Timeouts
    def _schedule_callback_timeouts(
        self,
        execution_arn: str,
        callback_options: CallbackOptions | None,
        callback_id: str,
    ) -> None:
        """Schedule callback timeout and heartbeat timeout if configured."""
        try:
            if not callback_options:
                return

            completion_event = self._completion_events.get(execution_arn)

            # Schedule main timeout if configured
            if callback_options.timeout_seconds > 0:

                def timeout_handler():
                    self._on_callback_timeout(execution_arn, callback_id)

                timeout_future = self._scheduler.call_later(
                    timeout_handler,
                    delay=callback_options.timeout_seconds,
                    completion_event=completion_event,
                )
                self._callback_timeouts[callback_id] = timeout_future

            # Schedule heartbeat timeout if configured
            if callback_options.heartbeat_timeout_seconds > 0:

                def heartbeat_timeout_handler():
                    self._on_callback_heartbeat_timeout(execution_arn, callback_id)

                heartbeat_future = self._scheduler.call_later(
                    heartbeat_timeout_handler,
                    delay=callback_options.heartbeat_timeout_seconds,
                    completion_event=completion_event,
                )
                self._callback_heartbeats[callback_id] = heartbeat_future

        except Exception:
            logger.exception(
                "[%s] Error scheduling callback timeouts for %s",
                execution_arn,
                callback_id,
            )

    def _reset_callback_heartbeat_timeout(
        self, callback_id: str, execution_arn: str
    ) -> None:
        """Reset the heartbeat timeout for a callback."""
        # Cancel existing heartbeat timeout
        if heartbeat_future := self._callback_heartbeats.pop(callback_id, None):
            heartbeat_future.cancel()

        # Find callback options to reschedule heartbeat timeout
        try:
            callback_token = CallbackToken.from_str(callback_id)
            execution = self.get_execution(callback_token.execution_arn)

            callback_options = None
            for update in execution.updates:
                if (
                    update.operation_id == callback_token.operation_id
                    and update.callback_options
                    and update.action.value == "START"
                ):
                    callback_options = update.callback_options
                    break

            if callback_options and callback_options.heartbeat_timeout_seconds > 0:

                def heartbeat_timeout_handler():
                    self._on_callback_heartbeat_timeout(execution_arn, callback_id)

                completion_event = self._completion_events.get(execution_arn)

                heartbeat_future = self._scheduler.call_later(
                    heartbeat_timeout_handler,
                    delay=callback_options.heartbeat_timeout_seconds,
                    completion_event=completion_event,
                )
                self._callback_heartbeats[callback_id] = heartbeat_future

        except Exception:
            logger.exception(
                "[%s] Error resetting callback heartbeat timeout for %s",
                execution_arn,
                callback_id,
            )

    def _cleanup_callback_timeouts(self, callback_id: str) -> None:
        """Clean up timeout events for a completed callback."""
        # Clean up main timeout
        if timeout_future := self._callback_timeouts.pop(callback_id, None):
            timeout_future.cancel()

        # Clean up heartbeat timeout
        if heartbeat_future := self._callback_heartbeats.pop(callback_id, None):
            heartbeat_future.cancel()

    def _apply_callback_timeout(self, callback_id: str, error: ErrorObject) -> None:
        callback_token = CallbackToken.from_str(callback_id)
        execution = self.get_execution(callback_token.execution_arn)
        if execution.is_complete:
            return
        execution.complete_callback_timeout(callback_id, error, now=self._clock.now())
        self._store.update(execution)

    def _on_callback_timeout(self, execution_arn: str, callback_id: str) -> None:
        """Handle callback timeout."""
        try:
            callback_token = CallbackToken.from_str(callback_id)
            arn = callback_token.execution_arn
            timeout_error = ErrorObject(
                message="Callback timed out",
                type=CallbackTimeoutType.TIMEOUT.value,
                data=None,
                stack_trace=None,
            )
            self._registry.submit(
                arn,
                CallableTask(
                    lambda: self._apply_callback_timeout(callback_id, timeout_error)
                ),
            ).result()
            logger.warning("[%s] Callback %s timed out", execution_arn, callback_id)
            self._invoke_execution(arn)
        except Exception:
            logger.exception(
                "[%s] Error processing callback timeout for %s",
                execution_arn,
                callback_id,
            )

    def _on_callback_heartbeat_timeout(
        self, execution_arn: str, callback_id: str
    ) -> None:
        """Handle callback heartbeat timeout."""
        try:
            callback_token = CallbackToken.from_str(callback_id)
            arn = callback_token.execution_arn
            heartbeat_error = ErrorObject(
                message="Callback timed out on heartbeat",
                type=CallbackTimeoutType.HEARTBEAT.value,
                data=None,
                stack_trace=None,
            )
            self._registry.submit(
                arn,
                CallableTask(
                    lambda: self._apply_callback_timeout(callback_id, heartbeat_error)
                ),
            ).result()
            logger.warning(
                "[%s] Callback %s heartbeat timed out", execution_arn, callback_id
            )
            self._invoke_execution(arn)
        except Exception:
            logger.exception(
                "[%s] Error processing callback heartbeat timeout for %s",
                execution_arn,
                callback_id,
            )

    # endregion Callback Timeouts
