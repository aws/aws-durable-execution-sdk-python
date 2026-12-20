from __future__ import annotations

import json
import logging
import time
import warnings
from dataclasses import dataclass, field
from typing import (
    TYPE_CHECKING,
    Any,
    Concatenate,
    ParamSpec,
    Protocol,
    Self,
    TypeVar,
    cast,
)

import boto3  # type: ignore
from botocore.exceptions import ClientError  # type: ignore
from aws_durable_execution_sdk_python.execution import (
    InvocationStatus,
    durable_execution,
)
from aws_durable_execution_sdk_python.lambda_service import (
    DistributedMapDetails,
    DistributedMapResultItem,
    ErrorObject,
    OperationPayload,
    OperationStatus,
    OperationType,
)
from aws_durable_execution_sdk_python.lambda_service import Operation as SvcOperation

from aws_durable_execution_sdk_python_testing.checkpoint.processor import (
    CheckpointProcessor,
    DEFAULT_MAX_INVOCATION_PAGE_BYTES,
)
from aws_durable_execution_sdk_python_testing.client import InMemoryServiceClient
from aws_durable_execution_sdk_python_testing.clock import Clock, RealClock, SkipClock
from aws_durable_execution_sdk_python_testing.worker.registry import ExecutionRegistry
from aws_durable_execution_sdk_python_testing.exceptions import (
    DurableFunctionsLocalRunnerError,
    DurableFunctionsTestError,
    InvalidParameterValueException,
    ResourceNotFoundException,
)
from aws_durable_execution_sdk_python_testing.child_dispatcher import (
    DEFAULT_CHILD_EXECUTION_TIMEOUT_SECONDS,
    DEFAULT_CHILD_RETENTION_PERIOD_DAYS,
    ChildDispatcher,
    EndpointChildDispatcher,
    FunctionConfigs,
    FunctionRegistry,
    InProcessChildDispatcher,
    UnconfiguredChildDispatcher,
)
from aws_durable_execution_sdk_python_testing.dmap.invoker import (
    DistributedMapFunctions,
    EndpointDistributedMapFunctions,
    FunctionCall,
    InProcessDistributedMapFunctions,
)
from aws_durable_execution_sdk_python_testing.executor import Executor
from aws_durable_execution_sdk_python_testing.execution import ExecutionStatus
from aws_durable_execution_sdk_python_testing.invoker import (
    InProcessInvoker,
    LambdaInvoker,
    create_lambda_client,
    create_test_lambda_context,
    read_timeout_for,
)
from aws_durable_execution_sdk_python_testing.model import (
    GetDurableExecutionHistoryResponse,
    GetDurableExecutionResponse,
    StartDurableExecutionInput,
    StartDurableExecutionOutput,
    events_to_operations,
)
from aws_durable_execution_sdk_python_testing.scheduler import Scheduler
from aws_durable_execution_sdk_python_testing.stores.base import (
    ExecutionStore,
    StoreType,
)
from aws_durable_execution_sdk_python_testing.stores.filesystem import (
    FileSystemExecutionStore,
)
from aws_durable_execution_sdk_python_testing.stores.memory import (
    InMemoryExecutionStore,
)
from aws_durable_execution_sdk_python_testing.stores.sqlite import SQLiteExecutionStore
from aws_durable_execution_sdk_python_testing.web.server import WebServer


if TYPE_CHECKING:
    import datetime
    from collections.abc import Callable, MutableMapping

    from aws_durable_execution_sdk_python.context import DurableContext
    from aws_durable_execution_sdk_python.execution import InvocationStatus

    from aws_durable_execution_sdk_python_testing.execution import Execution
    from aws_durable_execution_sdk_python_testing.web.server import WebServiceConfig
    from aws_durable_execution_sdk_python_testing.model import Event


logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class WebRunnerConfig:
    """Configuration for the WebRunner using composition pattern.

    This configuration class encapsulates all settings needed to run the web server
    for durable functions testing, including HTTP server configuration and Lambda
    service configuration.
    """

    # HTTP server configuration (existing WebServiceConfig)
    web_service: WebServiceConfig

    # Lambda service configuration (web runner specific)
    lambda_endpoint: str = "http://127.0.0.1:3001"
    local_runner_endpoint: str = "http://0.0.0.0:5000"
    local_runner_region: str = "us-west-2"
    local_runner_mode: str = "local"

    # Store configuration
    store_type: StoreType = StoreType.MEMORY
    store_path: str | None = None  # Path for filesystem store

    # Emulated Lambda function timeout, applied to each handler
    # invocation. Also bounds how long the runner waits on any Invoke it
    # sends (see invoker.read_timeout_for).
    invocation_timeout_seconds: int = 900

    # Skip durable timer wall-clock waits (waits and step retries complete
    # on the next scheduler turn while history keeps the real modeled
    # durations). Defaults False so the server emulates real cloud timing;
    # set True to opt into fast skip.
    skip_time: bool = False

    # Invocation-input pagination cap (bytes). Handler receives pages
    # up to this size; larger state is served via
    # GetDurableExecutionState. None falls back to Executor default
    # (5 MB).
    max_invocation_page_bytes: int | None = None
    # The functions a durable function may invoke, by name. Required for
    # chained invokes: the runner cannot learn a target's durability from
    # the Lambda endpoint. See FunctionConfigs.from_value for the input.
    # Last, so positional construction from before it exists is unchanged.
    function_configs: FunctionConfigs | None = None


@dataclass(frozen=True)
class Operation:
    operation_id: str
    operation_type: OperationType
    status: OperationStatus
    parent_id: str | None = field(default=None, kw_only=True)
    name: str | None = field(default=None, kw_only=True)
    sub_type: str | None = field(default=None, kw_only=True)
    start_timestamp: datetime.datetime | None = field(default=None, kw_only=True)
    end_timestamp: datetime.datetime | None = field(default=None, kw_only=True)


T = TypeVar("T", bound=Operation)
P = ParamSpec("P")


class OperationFactory(Protocol):
    @staticmethod
    def from_svc_operation(
        operation: SvcOperation, all_operations: list[SvcOperation] | None = None
    ) -> Operation: ...


@dataclass(frozen=True)
class ExecutionOperation(Operation):
    input_payload: str | None = None

    @staticmethod
    def from_svc_operation(
        operation: SvcOperation,
        all_operations: list[SvcOperation] | None = None,  # noqa: ARG004
    ) -> ExecutionOperation:
        if operation.operation_type != OperationType.EXECUTION:
            msg: str = f"Expected EXECUTION operation, got {operation.operation_type}"
            raise InvalidParameterValueException(msg)
        return ExecutionOperation(
            operation_id=operation.operation_id,
            operation_type=operation.operation_type,
            status=operation.status,
            parent_id=operation.parent_id,
            name=operation.name,
            sub_type=operation.sub_type,
            start_timestamp=operation.start_timestamp,
            end_timestamp=operation.end_timestamp,
            input_payload=(
                operation.execution_details.input_payload
                if operation.execution_details
                else None
            ),
        )


@dataclass(frozen=True)
class ContextOperation(Operation):
    child_operations: list[Operation]
    result: OperationPayload | None = None
    error: ErrorObject | None = None

    @staticmethod
    def from_svc_operation(
        operation: SvcOperation, all_operations: list[SvcOperation] | None = None
    ) -> ContextOperation:
        if operation.operation_type != OperationType.CONTEXT:
            msg: str = f"Expected CONTEXT operation, got {operation.operation_type}"
            raise InvalidParameterValueException(msg)

        child_operations = []
        if all_operations:
            child_operations = [
                create_operation(op, all_operations)
                for op in all_operations
                if op.parent_id == operation.operation_id
            ]

        return ContextOperation(
            operation_id=operation.operation_id,
            operation_type=operation.operation_type,
            status=operation.status,
            parent_id=operation.parent_id,
            name=operation.name,
            sub_type=operation.sub_type,
            start_timestamp=operation.start_timestamp,
            end_timestamp=operation.end_timestamp,
            child_operations=child_operations,
            result=operation.context_details.result
            if operation.context_details
            else None,
            error=operation.context_details.error
            if operation.context_details
            else None,
        )

    def get_operation_by_name(self, name: str) -> Operation:
        for operation in self.child_operations:
            if operation.name == name:
                return operation
        msg: str = f"Child Operation with name '{name}' not found"
        raise DurableFunctionsTestError(msg)

    def get_step(self, name: str) -> StepOperation:
        return cast(StepOperation, self.get_operation_by_name(name))

    def get_wait(self, name: str) -> WaitOperation:
        return cast(WaitOperation, self.get_operation_by_name(name))

    def get_context(self, name: str) -> ContextOperation:
        return cast(ContextOperation, self.get_operation_by_name(name))

    def get_callback(self, name: str) -> CallbackOperation:
        return cast(CallbackOperation, self.get_operation_by_name(name))

    def get_invoke(self, name: str) -> InvokeOperation:
        return cast(InvokeOperation, self.get_operation_by_name(name))

    def get_distributed_map(self, name: str) -> DistributedMapOperation:
        return cast(DistributedMapOperation, self.get_operation_by_name(name))

    def get_execution(self, name: str) -> ExecutionOperation:
        return cast(ExecutionOperation, self.get_operation_by_name(name))


@dataclass(frozen=True)
class StepOperation(ContextOperation):
    attempt: int = 0
    next_attempt_timestamp: datetime.datetime | None = None
    result: OperationPayload | None = None
    error: ErrorObject | None = None

    @staticmethod
    def from_svc_operation(
        operation: SvcOperation, all_operations: list[SvcOperation] | None = None
    ) -> StepOperation:
        if operation.operation_type != OperationType.STEP:
            msg: str = f"Expected STEP operation, got {operation.operation_type}"
            raise InvalidParameterValueException(msg)

        child_operations = []
        if all_operations:
            child_operations = [
                create_operation(op, all_operations)
                for op in all_operations
                if op.parent_id == operation.operation_id
            ]

        return StepOperation(
            operation_id=operation.operation_id,
            operation_type=operation.operation_type,
            status=operation.status,
            parent_id=operation.parent_id,
            name=operation.name,
            sub_type=operation.sub_type,
            start_timestamp=operation.start_timestamp,
            end_timestamp=operation.end_timestamp,
            child_operations=child_operations,
            attempt=operation.step_details.attempt if operation.step_details else 0,
            next_attempt_timestamp=(
                operation.step_details.next_attempt_timestamp
                if operation.step_details
                else None
            ),
            result=operation.step_details.result if operation.step_details else None,
            error=operation.step_details.error if operation.step_details else None,
        )


@dataclass(frozen=True)
class WaitOperation(Operation):
    scheduled_end_timestamp: datetime.datetime | None = None

    @staticmethod
    def from_svc_operation(
        operation: SvcOperation,
        all_operations: list[SvcOperation] | None = None,  # noqa: ARG004
    ) -> WaitOperation:
        if operation.operation_type != OperationType.WAIT:
            msg: str = f"Expected WAIT operation, got {operation.operation_type}"
            raise InvalidParameterValueException(msg)
        return WaitOperation(
            operation_id=operation.operation_id,
            operation_type=operation.operation_type,
            status=operation.status,
            parent_id=operation.parent_id,
            name=operation.name,
            sub_type=operation.sub_type,
            start_timestamp=operation.start_timestamp,
            end_timestamp=operation.end_timestamp,
            scheduled_end_timestamp=(
                operation.wait_details.scheduled_end_timestamp
                if operation.wait_details
                else None
            ),
        )


@dataclass(frozen=True)
class CallbackOperation(ContextOperation):
    callback_id: str | None = None
    result: OperationPayload | None = None
    error: ErrorObject | None = None

    @staticmethod
    def from_svc_operation(
        operation: SvcOperation, all_operations: list[SvcOperation] | None = None
    ) -> CallbackOperation:
        if operation.operation_type != OperationType.CALLBACK:
            msg: str = f"Expected CALLBACK operation, got {operation.operation_type}"
            raise InvalidParameterValueException(msg)

        child_operations = []
        if all_operations:
            child_operations = [
                create_operation(op, all_operations)
                for op in all_operations
                if op.parent_id == operation.operation_id
            ]

        return CallbackOperation(
            operation_id=operation.operation_id,
            operation_type=operation.operation_type,
            status=operation.status,
            parent_id=operation.parent_id,
            name=operation.name,
            sub_type=operation.sub_type,
            start_timestamp=operation.start_timestamp,
            end_timestamp=operation.end_timestamp,
            child_operations=child_operations,
            callback_id=(
                operation.callback_details.callback_id
                if operation.callback_details
                else None
            ),
            result=operation.callback_details.result
            if operation.callback_details
            else None,
            error=operation.callback_details.error
            if operation.callback_details
            else None,
        )


@dataclass(frozen=True)
class InvokeOperation(Operation):
    result: OperationPayload | None = None
    error: ErrorObject | None = None

    @staticmethod
    def from_svc_operation(
        operation: SvcOperation,
        all_operations: list[SvcOperation] | None = None,  # noqa: ARG004
    ) -> InvokeOperation:
        if operation.operation_type != OperationType.CHAINED_INVOKE:
            msg: str = f"Expected INVOKE operation, got {operation.operation_type}"
            raise InvalidParameterValueException(msg)
        return InvokeOperation(
            operation_id=operation.operation_id,
            operation_type=operation.operation_type,
            status=operation.status,
            parent_id=operation.parent_id,
            name=operation.name,
            sub_type=operation.sub_type,
            start_timestamp=operation.start_timestamp,
            end_timestamp=operation.end_timestamp,
            result=operation.chained_invoke_details.result
            if operation.chained_invoke_details
            else None,
            error=operation.chained_invoke_details.error
            if operation.chained_invoke_details
            else None,
        )


@dataclass(frozen=True)
class DistributedMapOperation(Operation):
    distributed_map_run_arn: str | None = None
    source_exhausted: bool | None = None
    total_count: int | None = None
    success_count: int | None = None
    failure_count: int | None = None
    read_count: int | None = None
    error: ErrorObject | None = None
    results: list[DistributedMapResultItem] | None = None

    @staticmethod
    def from_svc_operation(
        operation: SvcOperation,
        all_operations: list[SvcOperation] | None = None,  # noqa: ARG004
    ) -> DistributedMapOperation:
        if operation.operation_type != OperationType.DISTRIBUTED_MAP:
            msg: str = (
                f"Expected DISTRIBUTED_MAP operation, got {operation.operation_type}"
            )
            raise InvalidParameterValueException(msg)
        details: DistributedMapDetails = (
            operation.distributed_map_details or DistributedMapDetails()
        )
        return DistributedMapOperation(
            operation_id=operation.operation_id,
            operation_type=operation.operation_type,
            status=operation.status,
            parent_id=operation.parent_id,
            name=operation.name,
            sub_type=operation.sub_type,
            start_timestamp=operation.start_timestamp,
            end_timestamp=operation.end_timestamp,
            distributed_map_run_arn=details.distributed_map_run_arn,
            source_exhausted=details.source_exhausted,
            total_count=details.total_count,
            success_count=details.success_count,
            failure_count=details.failure_count,
            read_count=details.read_count,
            error=details.error,
            results=details.results,
        )


OPERATION_FACTORIES: MutableMapping[OperationType, type[OperationFactory]] = {
    OperationType.EXECUTION: ExecutionOperation,
    OperationType.CONTEXT: ContextOperation,
    OperationType.STEP: StepOperation,
    OperationType.WAIT: WaitOperation,
    OperationType.CHAINED_INVOKE: InvokeOperation,
    OperationType.CALLBACK: CallbackOperation,
    OperationType.DISTRIBUTED_MAP: DistributedMapOperation,
}


def create_operation(
    svc_operation: SvcOperation, all_operations: list[SvcOperation] | None = None
) -> Operation:
    operation_class: type[OperationFactory] | None = OPERATION_FACTORIES.get(
        svc_operation.operation_type
    )
    if not operation_class:
        msg: str = f"Unknown operation type: {svc_operation.operation_type}"
        raise DurableFunctionsTestError(msg)
    return operation_class.from_svc_operation(svc_operation, all_operations)


def _is_callback_ready_for_response(
    events: list[Event], callback_started_event: Event
) -> bool:
    """Return True once the invocation that created the callback has settled."""
    for event in events[events.index(callback_started_event) + 1 :]:
        if event.event_type == "InvocationCompleted":
            return True
    return False


def _get_callback_id_from_events(
    events: list[Event], name: str | None = None
) -> str | None:
    """
    Get callback ID from execution history for callbacks that haven't completed.

    Args:
        execution_arn: The ARN of the execution to query.
        name: Optional callback name to search for. If not provided, returns the latest callback.

    Returns:
        The callback ID string for a non-completed callback whose creating
        invocation has completed, or None if not found.

    Raises:
        DurableFunctionsTestError: If the named callback has already succeeded/failed/timed out.
    """
    callback_started_events = [
        event for event in events if event.event_type == "CallbackStarted"
    ]

    if not callback_started_events:
        return None

    completed_callback_ids = {
        event.event_id
        for event in events
        if event.event_type
        in ["CallbackSucceeded", "CallbackFailed", "CallbackTimedOut"]
    }

    if name is not None:
        for event in callback_started_events:
            if event.name == name:
                callback_id = event.event_id
                if callback_id in completed_callback_ids:
                    raise DurableFunctionsTestError(
                        f"Callback {name} has already completed (succeeded/failed/timed out)"
                    )
                if not _is_callback_ready_for_response(events, event):
                    return None
                return (
                    event.callback_started_details.callback_id
                    if event.callback_started_details
                    else None
                )
        return None

    # If name is not provided, find the latest non-completed callback event
    active_callbacks = [
        event
        for event in callback_started_events
        if event.event_id not in completed_callback_ids
        and _is_callback_ready_for_response(events, event)
    ]

    if not active_callbacks:
        return None

    latest_event = active_callbacks[-1]
    return (
        latest_event.callback_started_details.callback_id
        if latest_event.callback_started_details
        else None
    )


@dataclass(frozen=True)
class DurableFunctionTestResult:
    status: InvocationStatus
    operations: list[Operation]
    result: OperationPayload | None = None
    error: ErrorObject | None = None
    execution_status: ExecutionStatus | None = None

    @classmethod
    def create(cls, execution: Execution) -> DurableFunctionTestResult:
        operations = []
        for operation in execution.operations:
            if operation.operation_type is OperationType.EXECUTION:
                # don't want the EXECUTION operations in the list test code asserts against
                continue

            if operation.parent_id is None:
                operations.append(create_operation(operation, execution.operations))

        if execution.result is None:
            msg: str = "Execution result must exist to create test result."
            raise DurableFunctionsTestError(msg)
        if execution.close_status is None:
            msg_status: str = "Execution close status must exist to create test result."
            raise DurableFunctionsTestError(msg_status)

        return cls(
            status=execution.result.status,
            operations=operations,
            result=execution.result.result,
            error=execution.result.error,
            execution_status=execution.close_status,
        )

    @classmethod
    def from_execution_history(
        cls,
        execution_response: GetDurableExecutionResponse,
        history_response: GetDurableExecutionHistoryResponse,
    ) -> DurableFunctionTestResult:
        """Create test result from execution history responses.

        Factory method for cloud runner that builds DurableFunctionTestResult
        from GetDurableExecution and GetDurableExecutionHistory API responses.
        """
        # Map status string to InvocationStatus enum
        try:
            status = InvocationStatus[execution_response.status]
        except KeyError:
            logger.warning(
                "Unknown status: %s, defaulting to FAILED", execution_response.status
            )
            status = InvocationStatus.FAILED

        # Map overall execution status string separately from invocation status.
        try:
            execution_status = ExecutionStatus[execution_response.status]
        except KeyError:
            logger.warning(
                "Unknown execution status: %s, defaulting to FAILED",
                execution_response.status,
            )
            execution_status = ExecutionStatus.FAILED

        # Convert Events to Operations - group by operation_id and merge
        try:
            svc_operations = events_to_operations(history_response.events)
        except Exception as e:
            logger.warning("Failed to convert events to operations: %s", e)
            svc_operations = []

        # Build operation tree (exclude EXECUTION type from top level)
        operations = []
        for svc_op in svc_operations:
            if svc_op.operation_type == OperationType.EXECUTION:
                continue
            if svc_op.parent_id is None:
                operations.append(create_operation(svc_op, svc_operations))

        return cls(
            status=status,
            operations=operations,
            result=execution_response.result,
            error=execution_response.error,
            execution_status=execution_status,
        )

    def get_operation_by_name(self, name: str) -> Operation:
        for operation in self.operations:
            if operation.name == name:
                return operation
        msg: str = f"Operation with name '{name}' not found"
        raise DurableFunctionsTestError(msg)

    def get_step(self, name: str) -> StepOperation:
        return cast(StepOperation, self.get_operation_by_name(name))

    def get_wait(self, name: str) -> WaitOperation:
        return cast(WaitOperation, self.get_operation_by_name(name))

    def get_context(self, name: str) -> ContextOperation:
        return cast(ContextOperation, self.get_operation_by_name(name))

    def get_callback(self, name: str) -> CallbackOperation:
        return cast(CallbackOperation, self.get_operation_by_name(name))

    def get_invoke(self, name: str) -> InvokeOperation:
        return cast(InvokeOperation, self.get_operation_by_name(name))

    def get_distributed_map(self, name: str) -> DistributedMapOperation:
        return cast(DistributedMapOperation, self.get_operation_by_name(name))

    def get_execution(self, name: str) -> ExecutionOperation:
        return cast(ExecutionOperation, self.get_operation_by_name(name))

    def get_all_operations(self) -> list[Operation]:
        """Recursively get all operations including nested ones."""
        all_ops = []
        stack = list(self.operations)
        while stack:
            op = stack.pop()
            all_ops.append(op)
            # Add child operations to stack (if they exist)
            if hasattr(op, "child_operations") and op.child_operations:
                stack.extend(op.child_operations)
        return all_ops


class DurableFunctionTestRunner:
    def __init__(
        self,
        handler: Callable,
        poll_interval: float = 1.0,
        max_invocation_page_bytes: int | None = None,
        execution_timeout: int = 300,
        invocation_timeout: int = 900,
        store: ExecutionStore | None = None,
        skip_time: bool = True,  # noqa: FBT001, FBT002
        region: str = "us-west-2",
    ):
        self._execution_timeout = execution_timeout
        self._invocation_timeout = invocation_timeout
        # Region the runner stands in for: reported in Lambda contexts and
        # used to reject chained-invoke targets in another region.
        self._region = region
        self._max_invocation_page_bytes = (
            max_invocation_page_bytes
            if max_invocation_page_bytes is not None
            else DEFAULT_MAX_INVOCATION_PAGE_BYTES
        )
        self._scheduler: Scheduler = Scheduler()
        self._scheduler.start()
        # Defaults to the in-memory store. Pass a filesystem or sqlite
        # store to run the in-process lifecycle on a disk-backed store.
        self._store: ExecutionStore = (
            store if store is not None else InMemoryExecutionStore()
        )
        self.poll_interval = poll_interval
        self._clock: Clock = SkipClock() if skip_time else RealClock()
        self._registry = ExecutionRegistry(self._store, self._scheduler)
        self._checkpoint_processor = CheckpointProcessor(
            store=self._store,
            scheduler=self._scheduler,
            clock=self._clock,
        )
        self._service_client = InMemoryServiceClient(
            self._checkpoint_processor, self._registry
        )
        self._invoker = InProcessInvoker(
            handler,
            self._service_client,
            max_page_bytes=self._max_invocation_page_bytes,
            region=region,
        )
        self._function_registry = FunctionRegistry()

        def distributed_map_context(call: FunctionCall) -> Any:
            # The identifier as the parent wrote it, as for chained invoke.
            target = call.target
            identifier = (
                target.name
                if target.qualifier is None
                else f"{target.name}:{target.qualifier}"
            )
            return create_test_lambda_context(
                region=region,
                account_id=call.account_id,
                function_name=identifier,
                tenant_id=None,
            )

        distributed_map_functions = InProcessDistributedMapFunctions(
            self._function_registry,
            distributed_map_context,
            invocation_timeout_seconds=invocation_timeout,
            clock=self._clock,
        )
        self._executor = Executor(
            store=self._store,
            scheduler=self._scheduler,
            invoker=self._invoker,
            checkpoint_processor=self._checkpoint_processor,
            max_invocation_page_bytes=self._max_invocation_page_bytes,
            invocation_timeout_seconds=invocation_timeout,
            registry=self._registry,
            clock=self._clock,
            child_dispatcher=InProcessChildDispatcher(
                self._function_registry,
                lambda request: create_test_lambda_context(
                    region=region,
                    account_id=request.account_id,
                    function_name=request.invoke_identifier(),
                    tenant_id=request.tenant_id,
                ),
                invocation_timeout_seconds=invocation_timeout,
                clock=self._clock,
            ),
            region=region,
            distributed_map_functions=distributed_map_functions,
            distributed_map_skip_backoffs=skip_time,
        )

        # Wire up observer pattern - CheckpointProcessor uses this to notify executor of state changes
        self._checkpoint_processor.add_execution_observer(self._executor)
        # A chained-invoke target the runner cannot resolve fails in the
        # checkpoint response, as it does at the service.
        self._checkpoint_processor.set_chained_invoke_preflight(
            self._executor.preflight_chained_invoke
        )

    def register_durable_function(
        self,
        function_name: str,
        handler: Callable,
        execution_timeout: int = DEFAULT_CHILD_EXECUTION_TIMEOUT_SECONDS,
        retention_period_days: int = DEFAULT_CHILD_RETENTION_PERIOD_DAYS,
    ) -> DurableFunctionTestRunner:
        """Register a durable function as a chained-invoke target.

        A ``ctx.invoke`` of ``function_name`` runs ``handler`` as its
        own durable execution with the given timeout and retention.
        Returns the runner for chaining.
        """
        self._invoker.register(function_name, handler)
        self._function_registry.register(
            function_name,
            handler,
            is_durable=True,
            execution_timeout_seconds=execution_timeout,
            retention_period_days=retention_period_days,
        )
        return self

    def register_function(
        self, function_name: str, handler: Callable
    ) -> DurableFunctionTestRunner:
        """Register a non-durable function as a chained-invoke target.

        A ``ctx.invoke`` of ``function_name`` calls ``handler`` once
        with the deserialized payload and a test Lambda context.
        Returns the runner for chaining.
        """
        self._function_registry.register(function_name, handler, is_durable=False)
        return self

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def close(self):
        self._executor.shutdown()
        self._registry.shutdown()
        self._scheduler.stop()

    def run(
        self,
        input: str | None = None,  # noqa: A002
        execution_timeout: int | None = None,
        timeout: int | None = None,
        function_name: str = "test-function",
        execution_name: str = "execution-name",
        account_id: str = "123456789012",
        tenant_id: str | None = None,
    ) -> DurableFunctionTestResult:
        if timeout is not None and execution_timeout is None:
            warnings.warn(
                "timeout on run() is deprecated. Use execution_timeout instead.",
                DeprecationWarning,
                stacklevel=2,
            )
            execution_timeout = timeout
        effective_timeout: int = (
            execution_timeout
            if execution_timeout is not None
            else self._execution_timeout
        )
        execution_arn = self.run_async(
            input=input,
            execution_timeout=effective_timeout,
            function_name=function_name,
            execution_name=execution_name,
            account_id=account_id,
            tenant_id=tenant_id,
        )

        return self.wait_for_result(
            execution_arn=execution_arn, timeout=effective_timeout
        )

    def send_callback_success(
        self, callback_id: str, result: bytes | None = None
    ) -> None:
        self._executor.send_callback_success(callback_id=callback_id, result=result)

    def send_callback_failure(
        self, callback_id: str, error: ErrorObject | None = None
    ) -> None:
        self._executor.send_callback_failure(callback_id=callback_id, error=error)

    def send_callback_heartbeat(self, callback_id: str) -> None:
        self._executor.send_callback_heartbeat(callback_id=callback_id)

    def get_execution_history(
        self,
        execution_arn: str,
        include_execution_data: bool = False,  # noqa: FBT001, FBT002
    ) -> GetDurableExecutionHistoryResponse:
        """Return the event history for an execution.

        Works for the execution under test and for any chained child
        execution (the child's ARN is on the parent's
        ChainedInvokeStarted event).
        """
        return self._executor.get_execution_history(
            execution_arn, include_execution_data=include_execution_data
        )

    def run_async(
        self,
        input: str | None = None,  # noqa: A002
        execution_timeout: int | None = None,
        timeout: int | None = None,
        function_name: str = "test-function",
        execution_name: str = "execution-name",
        account_id: str = "123456789012",
        tenant_id: str | None = None,
    ) -> str:
        if timeout is not None and execution_timeout is None:
            execution_timeout = timeout
        effective_timeout: int = (
            execution_timeout
            if execution_timeout is not None
            else self._execution_timeout
        )
        start_input = StartDurableExecutionInput(
            account_id=account_id,
            function_name=function_name,
            function_qualifier="$LATEST",
            execution_name=execution_name,
            execution_timeout_seconds=effective_timeout,
            execution_retention_period_days=7,
            invocation_id="inv-12345678-1234-1234-1234-123456789012",
            trace_fields={"trace_id": "abc123", "span_id": "def456"},
            tenant_id=tenant_id,
            input=input,
        )

        output: StartDurableExecutionOutput = self._executor.start_execution(
            start_input
        )

        if output.execution_arn is None:
            msg_arn: str = "Execution ARN must exist to run test."
            raise DurableFunctionsTestError(msg_arn)
        return output.execution_arn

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
        self._executor.pause_execution(execution_arn, timeout=timeout)

    def resume_execution(self, execution_arn: str) -> None:
        """Experimental; may change or be removed in a future release.

        Make the local checkpoint server answer this execution's
        checkpoints with a token again.

        Starts the invocation pause_execution(arn) held back, if any.

        Repeated calls leave an execution that is not paused unchanged.
        Completed executions are unchanged.

        Raises:
            InvalidParameterValueException: If the ARN is blank.
            ResourceNotFoundException: If the execution does not exist.
        """
        self._executor.resume_execution(execution_arn)

    def wait_for_result(
        self, execution_arn: str, timeout: int = 60
    ) -> DurableFunctionTestResult:
        # Block until completion
        completed = self._executor.wait_until_complete(execution_arn, timeout)

        if not completed:
            msg_timeout: str = "Execution did not complete within timeout"

            raise TimeoutError(msg_timeout)

        execution: Execution = self._store.load(execution_arn)
        return DurableFunctionTestResult.create(execution=execution)

    def wait_for_callback(
        self, execution_arn: str, name: str | None = None, timeout: int = 60
    ) -> str:
        start_time = time.time()

        while time.time() - start_time < timeout:
            try:
                history_response = self._executor.get_execution_history(execution_arn)
                callback_id = _get_callback_id_from_events(
                    events=history_response.events, name=name
                )
                if callback_id:
                    return callback_id
            except ResourceNotFoundException:
                # Execution may not be visible yet during async invoke.
                pass
            except Exception as e:
                msg = f"Failed to fetch execution history: {e}"
                raise DurableFunctionsTestError(msg) from e

            # Wait before next poll
            time.sleep(self.poll_interval)

        # Timeout reached
        elapsed = time.time() - start_time
        msg = f"Callback did not become available within {timeout}s (elapsed: {elapsed:.1f}s)."
        raise TimeoutError(msg)


class DurableChildContextTestRunner(DurableFunctionTestRunner):
    """Test a durable block, annotated with @durable_with_child_context, in isolation."""

    def __init__(
        self,
        context_function: Callable[Concatenate[DurableContext, P], Any],
        *args,
        skip_time: bool = True,
        **kwargs,
    ):
        # wrap the durable context around a durable execution handler as a convenience to run directly
        @durable_execution
        def handler(event: Any, context: DurableContext):  # noqa: ARG001
            return context_function(*args, **kwargs)(context)

        super().__init__(handler, skip_time=skip_time)


class WebRunner:
    """Web server runner for durable functions testing with HTTP API endpoints.

    Handlers run at the Lambda endpoint (``WebRunnerConfig.lambda_endpoint``);
    the runner drives each execution by invoking its handler there.

    Chained invokes (``context.invoke``) need ``WebRunnerConfig.function_configs``,
    the targets by name (:class:`FunctionConfigs`). Without it every
    chained invoke fails with an error naming the option. A durable
    target runs as a child execution the runner drives; a plain target is
    one RequestResponse Invoke at the endpoint, bounded by the invocation
    timeout, whose function error fails the operation. Every handler
    invocation the runner sends carries ``X-Dex-Handler-Invoke: true``
    (:data:`invoker.INVOCATION_MARKER_HEADER`), so an endpoint that starts
    an execution on Invoke of a durable function runs the handler once
    instead; plain targets are sent without it.
    """

    def __init__(self, config: WebRunnerConfig) -> None:
        """Initialize WebRunner with configuration.

        Args:
            config: WebRunnerConfig containing server and Lambda service settings
        """
        self._config = config
        self._server: WebServer | None = None
        self._scheduler: Scheduler | None = None
        self._store: ExecutionStore | None = None
        self._invoker: LambdaInvoker | None = None
        self._executor: Executor | None = None
        self._registry: ExecutionRegistry | None = None

    def __enter__(self) -> Self:
        """Context manager entry point.

        Returns:
            WebRunner: Self for use in with statement
        """
        self.start()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        """Context manager exit point with cleanup.

        Args:
            exc_type: Exception type if an exception occurred
            exc_val: Exception value if an exception occurred
            exc_tb: Exception traceback if an exception occurred
        """
        self.stop()

    def start(self) -> None:
        """Start the server and initialize all dependencies.

        Creates and configures all required components including scheduler,
        store, invoker, executor, and web server. It does not however start
        serving web requests, for that you need serve_forever.

        Raises:
            DurableFunctionsLocalRunnerError: If server is already started
        """
        if self._server is not None:
            msg = "Server is already running"
            raise DurableFunctionsLocalRunnerError(msg)

        # Create dependencies and server
        if self._config.store_type == StoreType.SQLITE:
            store_path = self._config.store_path
            self._store = SQLiteExecutionStore.create_and_initialize(store_path)
        elif self._config.store_type == StoreType.FILESYSTEM:
            store_path = self._config.store_path or ".durable_executions"
            self._store = FileSystemExecutionStore.create(store_path)
        else:
            self._store = InMemoryExecutionStore()
        self._scheduler = Scheduler()
        resolved_max_page_bytes: int = (
            self._config.max_invocation_page_bytes
            if self._config.max_invocation_page_bytes is not None
            else DEFAULT_MAX_INVOCATION_PAGE_BYTES
        )
        read_timeout_seconds: int = read_timeout_for(
            self._config.invocation_timeout_seconds
        )
        lambda_client: Any = self._create_boto3_client(read_timeout_seconds)
        self._invoker = LambdaInvoker(
            lambda_client,
            max_page_bytes=resolved_max_page_bytes,
            read_timeout_seconds=read_timeout_seconds,
            endpoint_url=self._config.lambda_endpoint,
            region_name=self._config.local_runner_region,
        )

        # Create shared CheckpointProcessor
        clock: Clock = SkipClock() if self._config.skip_time else RealClock()
        self._clock = clock
        self._registry = ExecutionRegistry(self._store, self._scheduler)
        checkpoint_processor = CheckpointProcessor(
            self._store,
            self._scheduler,
            clock=clock,
        )

        # Non-durable targets are invoked with the invoker's unmarked client
        # for the parent's endpoint, so the endpoint runs them as any
        # caller's Invoke and they go where the parent's invocations go.
        child_dispatcher: ChildDispatcher
        if self._config.function_configs is not None:
            child_dispatcher = EndpointChildDispatcher(
                self._config.function_configs,
                self._invoker.unmarked_client_for,
                invocation_timeout_seconds=self._config.invocation_timeout_seconds,
            )
        else:
            child_dispatcher = UnconfiguredChildDispatcher()
        distributed_map_functions: DistributedMapFunctions | None = None
        if self._config.function_configs is not None:
            distributed_map_functions = EndpointDistributedMapFunctions(
                self._config.function_configs, self._invoker.unmarked_client_for
            )

        # Create executor with all dependencies including checkpoint processor
        self._executor = Executor(
            store=self._store,
            scheduler=self._scheduler,
            invoker=self._invoker,
            checkpoint_processor=checkpoint_processor,
            max_invocation_page_bytes=resolved_max_page_bytes,
            invocation_timeout_seconds=self._config.invocation_timeout_seconds,
            registry=self._registry,
            clock=clock,
            child_dispatcher=child_dispatcher,
            region=self._config.local_runner_region,
            distributed_map_functions=distributed_map_functions,
            distributed_map_skip_backoffs=self._config.skip_time,
        )

        # Add executor as observer to the checkpoint processor
        checkpoint_processor.add_execution_observer(self._executor)
        checkpoint_processor.set_chained_invoke_preflight(
            self._executor.preflight_chained_invoke
        )

        # Start the scheduler
        self._scheduler.start()

        # Create web server with configuration and executor
        self._server = WebServer(
            config=self._config.web_service, executor=self._executor
        )

    def serve_forever(self) -> None:
        """Start serving HTTP requests indefinitely.

        Delegates to the underlying WebServer.serve_forever() method.
        This method blocks until the server is stopped.

        Raises:
            DurableFunctionsLocalRunnerError: If server has not been started
        """
        if self._server is None:
            msg = "Server not started"
            raise DurableFunctionsLocalRunnerError(msg)

        # This blocks until KeyboardInterrupt - let caller handle the exception
        self._server.serve_forever()

    def stop(self) -> None:
        """Stop the web server and cleanup resources.

        Gracefully shuts down the server, scheduler, and cleans up
        all allocated resources. Safe to call multiple times.
        Handles cleanup exceptions gracefully to ensure all resources
        are cleaned up even if some fail.
        """
        if self._server is not None:
            try:
                self._server.server_close()
            except Exception:
                # Log the exception but continue cleanup
                logger.exception("error closing web server")

            self._server = None

        if self._executor is not None:
            try:
                self._executor.shutdown()
            except Exception:
                logger.exception("error shutting down executor")

        if self._registry is not None:
            try:
                self._registry.shutdown()
            except Exception:
                logger.exception("error stopping execution registry")
            self._registry = None

        if self._scheduler is not None:
            try:
                self._scheduler.stop()
            except Exception:
                logger.exception("error stopping scheduler")
            self._scheduler = None

        self._store = None
        self._invoker = None
        self._executor = None

    def _create_boto3_client(self, read_timeout_seconds: int) -> Any:
        """Create boto3 client for Lambda service.

        Creates a boto3 client with the local runner endpoint and region from
        configuration. ``read_timeout_seconds`` is passed through to
        :func:`create_lambda_client`.

        Returns:
            Configured boto3 client for Lambda service

        Raises:
            Exception: If client creation fails - exceptions propagate naturally
                      for CLI to handle as general Exception
        """
        return create_lambda_client(
            endpoint_url=self._config.lambda_endpoint,
            region_name=self._config.local_runner_region,
            read_timeout_seconds=read_timeout_seconds,
        )


class DurableFunctionCloudTestRunner:
    """Test runner that executes durable functions against the deployed service.

    This runner invokes deployed Lambda functions and polls for execution completion,
    providing the same interface as DurableFunctionTestRunner for seamless test
    compatibility between local and cloud modes.

    Example:
        >>> runner = DurableFunctionCloudTestRunner(
        ...     function_name="HelloWorld-Python-PR-123", region="us-west-2"
        ... )
        >>> with runner:
        ...     result = runner.run(input={"name": "World"}, timeout=60)
        >>> assert result.current_status == InvocationStatus.SUCCEEDED
    """

    def __init__(
        self,
        function_name: str,
        region: str = "us-west-2",
        lambda_endpoint: str | None = None,
        poll_interval: float = 1.0,
    ):
        """Initialize cloud test runner."""
        self.function_name = function_name
        self.region = region
        self.lambda_endpoint = lambda_endpoint
        self.poll_interval = poll_interval

        client_config = boto3.session.Config(parameter_validation=False)
        self.lambda_client = boto3.client(
            "lambda",
            endpoint_url=lambda_endpoint,
            region_name=region,
            config=client_config,
        )

    def run(
        self,
        input: str | None = None,  # noqa: A002
        timeout: int = 60,
    ) -> DurableFunctionTestResult:
        """Execute function on AWS Lambda and wait for completion."""
        logger.info(
            "Invoking Lambda function: %s (timeout: %ds)", self.function_name, timeout
        )

        # JSON encode input
        payload = json.dumps(input)

        # Invoke Lambda function
        try:
            response = self.lambda_client.invoke(
                FunctionName=self.function_name,
                InvocationType="RequestResponse",
                Payload=payload,
            )
        except Exception as e:
            msg = f"Failed to invoke Lambda function {self.function_name}: {e}"
            raise DurableFunctionsTestError(msg) from e

        # Check HTTP status code, 200 for RequestResponse
        status_code = response.get("StatusCode")
        if status_code != 200:
            error_payload = response["Payload"].read().decode("utf-8")
            msg = f"Lambda invocation failed with status {status_code}: {error_payload}"
            raise DurableFunctionsTestError(msg)

        # Check for function errors, we want to return function error for testing purpose
        if "FunctionError" in response:
            error_payload = response["Payload"].read().decode("utf-8")
            logger.warning("Lambda function failed: %s", error_payload)

        result_payload = response["Payload"].read().decode("utf-8")
        logger.info(
            "Lambda invocation completed, response: %s",
            result_payload,
        )

        # Extract durable execution ARN from response headers
        # The InvocationResponse includes X-Amz-Durable-Execution-Arn header
        execution_arn = response.get("DurableExecutionArn")
        if not execution_arn:
            msg = (
                f"No DurableExecutionArn in response for function {self.function_name}"
            )
            raise DurableFunctionsTestError(msg)

        return self.wait_for_result(execution_arn=execution_arn, timeout=timeout)

    def run_async(
        self,
        input: str | None = None,  # noqa: A002
        timeout: int = 60,
    ) -> str:
        """Execute function on AWS Lambda asynchronously"""
        logger.info(
            "Invoking Lambda function: %s (timeout: %ds)", self.function_name, timeout
        )
        payload = json.dumps(input)
        try:
            response = self.lambda_client.invoke(
                FunctionName=self.function_name,
                InvocationType="Event",
                Payload=payload,
            )
        except Exception as e:
            msg = f"Failed to invoke Lambda function {self.function_name}: {e}"
            raise DurableFunctionsTestError(msg) from e

        # Check HTTP status code, 202 for Event
        status_code = response.get("StatusCode")
        if status_code != 202:
            error_payload = response["Payload"].read().decode("utf-8")
            msg = f"Lambda invocation failed with status {status_code}: {error_payload}"
            raise DurableFunctionsTestError(msg)

        return response.get("DurableExecutionArn")

    def pause_execution(self, execution_arn: str, timeout: float = 60) -> None:
        """Experimental; may change or be removed in a future release.

        Cloud pause is not implemented; use DurableFunctionTestRunner instead.

        Raises:
            NotImplementedError: Always. No service request is sent.
        """
        msg = "pause_execution() is not implemented for DurableFunctionCloudTestRunner"
        raise NotImplementedError(msg)

    def resume_execution(self, execution_arn: str) -> None:
        """Experimental; may change or be removed in a future release.

        Cloud resume is not implemented; use DurableFunctionTestRunner instead.

        Raises:
            NotImplementedError: Always. No service request is sent.
        """
        msg = "resume_execution() is not implemented for DurableFunctionCloudTestRunner"
        raise NotImplementedError(msg)

    def send_callback_success(
        self, callback_id: str, result: bytes | None = None
    ) -> None:
        try:
            self.lambda_client.send_durable_execution_callback_success(
                CallbackId=callback_id, Result=result
            )
        except Exception as e:
            msg = f"Failed to send callback success for {self.function_name}, callback_id {callback_id}: {e}"
            raise DurableFunctionsTestError(msg) from e

    def send_callback_failure(
        self, callback_id: str, error: ErrorObject | None = None
    ) -> None:
        try:
            self.lambda_client.send_durable_execution_callback_failure(
                CallbackId=callback_id, Error=error.to_dict() if error else None
            )
        except Exception as e:
            msg = f"Failed to send callback failure for {self.function_name}, callback_id {callback_id}: {e}"
            raise DurableFunctionsTestError(msg) from e

    def send_callback_heartbeat(self, callback_id: str) -> None:
        try:
            self.lambda_client.send_durable_execution_callback_heartbeat(
                CallbackId=callback_id
            )
        except Exception as e:
            msg = f"Failed to send callback heartbeat for {self.function_name}, callback_id {callback_id}: {e}"
            raise DurableFunctionsTestError(msg) from e

    def _wait_for_completion(
        self, execution_arn: str, timeout: int
    ) -> GetDurableExecutionResponse:
        """Poll execution status until completion or timeout.

        Args:
            execution_arn: ARN of the durable execution
            timeout: Maximum seconds to wait

        Returns:
            GetDurableExecutionResponse with typed execution details

        Raises:
            TimeoutError: If execution doesn't complete within timeout
            DurableFunctionsTestError: If status check fails
        """
        start_time = time.time()
        last_status = None

        while time.time() - start_time < timeout:
            try:
                execution_dict = self.lambda_client.get_durable_execution(
                    DurableExecutionArn=execution_arn
                )
                execution = GetDurableExecutionResponse.from_dict(execution_dict)
            except ClientError as e:
                error_code = e.response.get("Error", {}).get("Code")
                # Retry while the asynchronous invoke's durable execution record is
                # still becoming visible to GetDurableExecution.
                if error_code == "ResourceNotFoundException":
                    logger.info("Execution status not available yet; retrying")
                    time.sleep(self.poll_interval)
                    continue

                msg = f"Failed to get execution status: {e}"
                raise DurableFunctionsTestError(msg) from e
            except Exception as e:
                msg = f"Failed to get execution status: {e}"
                raise DurableFunctionsTestError(msg) from e

            # Log status changes
            if execution.status != last_status:
                logger.info("Execution status: %s", execution.status)
                last_status = execution.status

            # Check if execution completed
            if execution.status == "SUCCEEDED":
                logger.info("Execution succeeded")
                return execution
            if execution.status == "FAILED":
                logger.warning("Execution failed")
                return execution
            if execution.status in ["TIMED_OUT", "STOPPED"]:
                logger.warning("Execution terminated: %s", execution.status)
                return execution

            # Wait before next poll
            time.sleep(self.poll_interval)

        # Timeout reached
        elapsed = time.time() - start_time
        msg = (
            f"Execution did not complete within {timeout}s "
            f"(elapsed: {elapsed:.1f}s, last status: {last_status})"
        )
        raise TimeoutError(msg)

    def wait_for_result(
        self, execution_arn: str, timeout: int = 60
    ) -> DurableFunctionTestResult:
        # Poll for completion
        execution_response = self._wait_for_completion(execution_arn, timeout)

        try:
            history_response = self._fetch_execution_history(execution_arn)
        except Exception as e:
            msg = f"Failed to fetch execution history: {e}"
            raise DurableFunctionsTestError(msg) from e

        # Build test result from execution history
        return DurableFunctionTestResult.from_execution_history(
            execution_response, history_response
        )

    def wait_for_callback(
        self, execution_arn: str, name: str | None = None, timeout: int = 60
    ) -> str:
        """
        Wait for and retrieve a callback ID from a Step Functions execution.

        Polls the execution history at regular intervals until a callback ID is found
        or the timeout is reached.

        Args:
            execution_arn: Execution Arn
            name: Specific callback name, default to None
            timeout: Maximum time in seconds to wait for callback. Defaults to 60.

        Returns:
            str: The callback ID/token retrieved from the execution history

        Raises:
            TimeoutError: If callback is not found within the specified timeout period
            DurableFunctionsTestError: If there's an error fetching execution history
                (excluding retryable errors)
        """
        start_time = time.time()

        while time.time() - start_time < timeout:
            try:
                history_response = self._fetch_execution_history(execution_arn)
                callback_id = _get_callback_id_from_events(
                    events=history_response.events, name=name
                )
                if callback_id:
                    return callback_id
            except ClientError as e:
                error_code = e.response["Error"]["Code"]
                # retryable error, the execution may not start yet in async invoke situation
                if error_code in ["ResourceNotFoundException"]:
                    pass
                else:
                    msg = f"Failed to fetch execution history: {e}"
                    raise DurableFunctionsTestError(msg) from e
            except DurableFunctionsTestError as e:
                raise e
            except Exception as e:
                msg = f"Failed to fetch execution history: {e}"
                raise DurableFunctionsTestError(msg) from e

            # Wait before next poll
            time.sleep(self.poll_interval)

        # Timeout reached
        elapsed = time.time() - start_time
        msg = f"Callback did not become available within {timeout}s (elapsed: {elapsed:.1f}s)."
        raise TimeoutError(msg)

    def _fetch_execution_history(
        self, execution_arn: str
    ) -> GetDurableExecutionHistoryResponse:
        """Retrieve execution history from Lambda service.

        Args:
            execution_arn: ARN of the durable execution

        Returns:
            GetDurableExecutionHistoryResponse with typed Event objects

        Raises:
            ClientError: If lambda client encounter error
        """
        events: list[Event] = []
        next_marker: str | None = None

        while True:
            request = {
                "DurableExecutionArn": execution_arn,
                "IncludeExecutionData": True,
            }
            if next_marker:
                request["Marker"] = next_marker

            history_dict = self.lambda_client.get_durable_execution_history(**request)
            history_response = GetDurableExecutionHistoryResponse.from_dict(
                history_dict
            )
            events.extend(history_response.events)

            next_marker = history_response.next_marker
            if not next_marker:
                break

        history_response = GetDurableExecutionHistoryResponse(events=events)

        logger.info("Retrieved %d events from history", len(history_response.events))

        return history_response
