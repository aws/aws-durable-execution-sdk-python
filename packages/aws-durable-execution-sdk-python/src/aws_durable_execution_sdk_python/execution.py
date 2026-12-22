from __future__ import annotations

import contextlib
import contextvars
import functools
import json
import logging
from concurrent.futures import Future, ThreadPoolExecutor, wait
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, overload

from aws_durable_execution_sdk_python.config import StepSemantics
from aws_durable_execution_sdk_python.context import DurableContext
from aws_durable_execution_sdk_python.exceptions import (
    BackgroundThreadError,
    BotoClientError,
    CheckpointError,
    ExecutionError,
    InvocationError,
    SuspendExecution,
)
from aws_durable_execution_sdk_python.lambda_service import (
    DurableExecutionInvocationOutput,
    DurableServiceClient,
    ErrorObject,
    InvocationStatus,
    LambdaClient,
    Operation,
    OperationUpdate,
)
from aws_durable_execution_sdk_python.plugin import (
    DurableInstrumentationPluginFactory,
    PluginExecutor,
)
from aws_durable_execution_sdk_python.plugin_discovery import (
    load_configured_plugins,
)
from aws_durable_execution_sdk_python.state import ExecutionState, ReplayStatus


if TYPE_CHECKING:
    from collections.abc import Callable, MutableMapping

    from mypy_boto3_lambda import LambdaClient as Boto3LambdaClient

    from aws_durable_execution_sdk_python.retries import RetryDecision

    from aws_durable_execution_sdk_python.types import LambdaContext


logger = logging.getLogger(__name__)

# 6MB in bytes, minus 50 bytes for envelope
LAMBDA_RESPONSE_SIZE_LIMIT = 6 * 1024 * 1024 - 50


# region Invocation models
@dataclass(frozen=True)
class InitialExecutionState:
    operations: list[Operation]
    next_marker: str

    @staticmethod
    def from_dict(input_dict: MutableMapping[str, Any]) -> InitialExecutionState:
        operations = []
        if input_operations := input_dict.get("Operations"):
            operations = [Operation.from_dict(op) for op in input_operations]
        return InitialExecutionState(
            operations=operations,
            next_marker=input_dict.get("NextMarker", ""),
        )

    @staticmethod
    def from_json_dict(input_dict: MutableMapping[str, Any]) -> InitialExecutionState:
        operations = []
        if input_operations := input_dict.get("Operations"):
            operations = [Operation.from_json_dict(op) for op in input_operations]
        return InitialExecutionState(
            operations=operations,
            next_marker=input_dict.get("NextMarker", ""),
        )

    def to_dict(self) -> MutableMapping[str, Any]:
        return {
            "Operations": [op.to_dict() for op in self.operations],
            "NextMarker": self.next_marker,
        }

    def to_json_dict(self) -> MutableMapping[str, Any]:
        return {
            "Operations": [op.to_json_dict() for op in self.operations],
            "NextMarker": self.next_marker,
        }


@dataclass(frozen=True)
class DurableExecutionInvocationInput:
    durable_execution_arn: str
    checkpoint_token: str
    initial_execution_state: InitialExecutionState
    updated_operation_ids: list[str] = field(default_factory=list, kw_only=True)

    @staticmethod
    def from_dict(
        input_dict: MutableMapping[str, Any],
    ) -> DurableExecutionInvocationInput:
        return DurableExecutionInvocationInput(
            durable_execution_arn=input_dict["DurableExecutionArn"],
            checkpoint_token=input_dict["CheckpointToken"],
            initial_execution_state=InitialExecutionState.from_dict(
                input_dict.get("InitialExecutionState", {})
            ),
            updated_operation_ids=list(input_dict.get("UpdatedOperationIds", [])),
        )

    @staticmethod
    def from_json_dict(
        input_dict: MutableMapping[str, Any],
    ) -> DurableExecutionInvocationInput:
        return DurableExecutionInvocationInput(
            durable_execution_arn=input_dict["DurableExecutionArn"],
            checkpoint_token=input_dict["CheckpointToken"],
            initial_execution_state=InitialExecutionState.from_json_dict(
                input_dict.get("InitialExecutionState", {})
            ),
            updated_operation_ids=list(input_dict.get("UpdatedOperationIds", [])),
        )

    def to_dict(self) -> MutableMapping[str, Any]:
        return {
            "DurableExecutionArn": self.durable_execution_arn,
            "CheckpointToken": self.checkpoint_token,
            "InitialExecutionState": self.initial_execution_state.to_dict(),
            "UpdatedOperationIds": self.updated_operation_ids,
        }

    def to_json_dict(self) -> MutableMapping[str, Any]:
        return {
            "DurableExecutionArn": self.durable_execution_arn,
            "CheckpointToken": self.checkpoint_token,
            "InitialExecutionState": self.initial_execution_state.to_json_dict(),
            "UpdatedOperationIds": self.updated_operation_ids,
        }


@dataclass(frozen=True)
class DurableExecutionInvocationInputWithClient(DurableExecutionInvocationInput):
    """Invocation input with Lambda boto client injected.

    This is useful for testing scenarios where you want to inject a mock client.
    """

    service_client: DurableServiceClient

    @staticmethod
    def from_durable_execution_invocation_input(
        invocation_input: DurableExecutionInvocationInput,
        service_client: DurableServiceClient,
    ):
        return DurableExecutionInvocationInputWithClient(
            durable_execution_arn=invocation_input.durable_execution_arn,
            checkpoint_token=invocation_input.checkpoint_token,
            initial_execution_state=invocation_input.initial_execution_state,
            updated_operation_ids=invocation_input.updated_operation_ids,
            service_client=service_client,
        )


# endregion Invocation models


@overload
def durable_execution(
    func: Callable[[Any, DurableContext], Any],
    *,
    boto3_client: Boto3LambdaClient | None = None,
    plugins: list[DurableInstrumentationPluginFactory] | None = None,
    default_step_semantics: StepSemantics = StepSemantics.AT_LEAST_ONCE,
    default_retry_strategy: Callable[[Exception, int], RetryDecision] | None = None,
) -> Callable[[Any, LambdaContext], Any]: ...


@overload
def durable_execution(
    func: None = None,
    *,
    boto3_client: Boto3LambdaClient | None = None,
    plugins: list[DurableInstrumentationPluginFactory] | None = None,
    default_step_semantics: StepSemantics = StepSemantics.AT_LEAST_ONCE,
    default_retry_strategy: Callable[[Exception, int], RetryDecision] | None = None,
) -> Callable[
    [Callable[[Any, DurableContext], Any]],
    Callable[[Any, LambdaContext], Any],
]: ...


def durable_execution(
    func: Callable[[Any, DurableContext], Any] | None = None,
    *,
    boto3_client: Boto3LambdaClient | None = None,
    plugins: list[DurableInstrumentationPluginFactory] | None = None,
    default_step_semantics: StepSemantics = StepSemantics.AT_LEAST_ONCE,
    default_retry_strategy: Callable[[Exception, int], RetryDecision] | None = None,
) -> (
    Callable[[Any, LambdaContext], Any]
    | Callable[
        [Callable[[Any, DurableContext], Any]],
        Callable[[Any, LambdaContext], Any],
    ]
):
    """
    Decorator to create a durable execution handler.

    Args:
        func: The user function to decorate
        boto3_client: Optional boto3 Lambda client to use
        plugins: Optional list of instrumentation plugin factories. Each
            factory's ``create_plugin`` is called once per invocation with that
            invocation's ``InvocationStartInfo``, and the instance it returns
            serves only that invocation.
        default_step_semantics: The semantics of every step whose StepConfig
            sets none. It applies to the steps of every context in the
            execution, including child contexts, map items and parallel
            branches. It also applies to the steps that SDK extensions create,
            unless the extension sets step_semantics itself. A step's own
            step_semantics wins. Before you set AT_LEAST_ONCE_ASYNC here, read
            StepSemantics: a step whose result becomes an idempotency key for
            a later step needs its own AT_LEAST_ONCE.
        default_retry_strategy: The retry strategy of every step whose
            StepConfig.retry_strategy is None. It applies to the steps of
            every context in the execution, including child contexts, map
            items and parallel branches. It also applies to the steps that
            SDK extensions create, unless the extension sets retry_strategy
            itself. A step's own retry_strategy wins. The default is the SDK
            retry strategy, RetryPresets.default().
    """
    # Decorator called with parameters
    if func is None:
        logger.debug("Decorator called with parameters")
        return functools.partial(
            durable_execution,
            boto3_client=boto3_client,
            plugins=plugins,
            default_step_semantics=default_step_semantics,
            default_retry_strategy=default_retry_strategy,
        )

    logger.debug("Starting durable execution handler...")

    configured_plugins = load_configured_plugins(plugins)

    @functools.wraps(func)
    def wrapper(event: Any, context: LambdaContext) -> MutableMapping[str, Any]:
        # Only the factory list outlives an invocation. The worker below owns
        # this fresh executor and all plugin lifecycle hooks.
        plugin_executor = PluginExecutor(configured_plugins)
        invocation_input: DurableExecutionInvocationInput
        service_client: DurableServiceClient

        # event likely only to be DurableExecutionInvocationInputWithClient when directly injected by test framework
        if isinstance(event, DurableExecutionInvocationInputWithClient):
            logger.debug("durableExecutionArn: %s", event.durable_execution_arn)
            invocation_input = event
            service_client = invocation_input.service_client
        else:
            try:
                logger.debug(
                    "durableExecutionArn: %s", event.get("DurableExecutionArn")
                )
                invocation_input = DurableExecutionInvocationInput.from_json_dict(event)
            except (KeyError, TypeError, AttributeError) as e:
                msg = (
                    "Unexpected payload provided to start the durable execution. "
                    "Check your resource configurations to confirm the durability is set."
                )
                raise ExecutionError(msg) from e

            # Use custom client if provided, otherwise initialize from environment
            service_client = (
                LambdaClient(client=boto3_client)
                if boto3_client is not None
                else LambdaClient.initialize_client()
            )

        execution_state: ExecutionState = ExecutionState(
            durable_execution_arn=invocation_input.durable_execution_arn,
            initial_checkpoint_token=invocation_input.checkpoint_token,
            operations={},
            service_client=service_client,
            plugin_executor=plugin_executor,
            updated_operation_ids=invocation_input.updated_operation_ids,
            default_step_semantics=default_step_semantics,
            default_retry_strategy=default_retry_strategy,
        )

        try:
            execution_state.fetch_paginated_operations(
                invocation_input.initial_execution_state.operations,
                invocation_input.checkpoint_token,
                invocation_input.initial_execution_state.next_marker,
            )
        except BotoClientError as e:
            # Non-retryable Durable API errors (e.g., customer configuration issues,
            # 4xx client errors) will never succeed on retry — fail the execution immediately.
            if not e.is_retryable():
                logger.exception(
                    "Non-retryable Durable API error during initial state fetch. Must fail execution "
                    "without retry.",
                    extra=e.build_logger_extras(),
                )
                return DurableExecutionInvocationOutput(
                    status=InvocationStatus.FAILED,
                    error=ErrorObject.from_exception(e),
                ).to_dict()
            raise

        # Determine whether this is a replay (prior operations exist) at the
        # execution level. This seeds the root context's replay status and the
        # plugin's is_first_invocation flag. Replay status itself is then
        # tracked per-context as execution proceeds.
        has_prior_operations: bool = execution_state.has_prior_operations()

        raw_input_payload: str | None = execution_state.get_input_payload()

        # Python RIC LambdaMarshaller just uses standard json deserialization for event
        # https://github.com/aws/aws-lambda-python-runtime-interface-client/blob/main/awslambdaric/lambda_runtime_marshaller.py#L46
        input_event: MutableMapping[str, Any] = {}
        if raw_input_payload and raw_input_payload.strip():
            try:
                input_event = json.loads(raw_input_payload)
            except json.JSONDecodeError:
                logger.exception(
                    "Failed to parse input payload as JSON: payload: %r",
                    raw_input_payload,
                )
                raise

        durable_context: DurableContext = DurableContext.from_lambda_context(
            state=execution_state,
            lambda_context=context,
            replay_status=(
                ReplayStatus.REPLAY if has_prior_operations else ReplayStatus.NEW
            ),
        )

        def invoke_handler() -> MutableMapping[str, Any]:
            output: MutableMapping[str, Any]

            logger.debug(
                "%s entering user-space...", invocation_input.durable_execution_arn
            )
            try:
                # Background checkpointing errors will propagate through CompletionEvent.wait() as BackgroundThreadError
                result = func(input_event, durable_context)

                # done with userland
                logger.debug(
                    "%s exiting user-space...",
                    invocation_input.durable_execution_arn,
                )

                # An error recorded as execution-fatal fails the execution even
                # when user code caught it.
                fatal_error: BaseException | None = (
                    execution_state.execution_fatal_error
                )
                if isinstance(fatal_error, BaseException):
                    raise fatal_error

                # The handler may finish while background checkpoint work is
                # still running for async operations it did not await, such as
                # early-completing map or parallel branches. If one of those
                # checkpoint responses omitted the next checkpoint token, this
                # invocation can no longer record anything else with the
                # service, including the handler's final result.
                #
                # In that case, return PENDING instead of SUCCEEDED. The next
                # invocation will replay from the last durable checkpoint and
                # produce the result again. This check catches revocation
                # already observed before we build the terminal response; the
                # post-with check below catches revocation discovered during
                # cleanup of in-flight checkpoint work.
                if execution_state.is_checkpoint_token_revoked:
                    logger.debug(
                        "Checkpoint token revoked; ending invocation with "
                        "PENDING instead of SUCCEEDED."
                    )
                    output = DurableExecutionInvocationOutput.create_pending().to_dict()
                else:
                    serialized_result = json.dumps(result)
                    # large response handling here. Remember if checkpointing to complete, NOT to include
                    # payload in response
                    if (
                        serialized_result
                        and len(serialized_result) > LAMBDA_RESPONSE_SIZE_LIMIT
                    ):
                        logger.debug(
                            "Response size (%s bytes) exceeds Lambda limit (%s) bytes). Checkpointing result.",
                            len(serialized_result),
                            LAMBDA_RESPONSE_SIZE_LIMIT,
                        )
                        success_operation = OperationUpdate.create_execution_succeed(
                            payload=serialized_result
                        )
                        # Checkpoint large result with blocking (is_sync=True, default).
                        # Must ensure the result is persisted before returning to Lambda.
                        # Large results exceed Lambda response limits and must be stored durably
                        # before the execution completes.
                        try:
                            execution_state.create_checkpoint(
                                success_operation, is_sync=True
                            )
                        except CheckpointError as e:
                            output = handle_checkpoint_error(e).to_dict()
                        else:
                            output = DurableExecutionInvocationOutput.create_succeeded(
                                result=""
                            ).to_dict()
                    else:
                        output = DurableExecutionInvocationOutput.create_succeeded(
                            result=serialized_result
                        ).to_dict()

            except BackgroundThreadError as bg_error:
                # Background checkpoint system failed - propagated through CompletionEvent
                # Do not attempt to checkpoint anything, just terminate immediately
                if isinstance(bg_error.source_exception, BotoClientError):
                    logger.exception(
                        "Checkpoint processing failed",
                        extra=bg_error.source_exception.build_logger_extras(),
                    )
                    # Non-retryable Durable API errors (e.g., customer configuration issues,
                    # 4xx client errors) will never succeed on retry — fail the execution immediately.
                    if not bg_error.source_exception.is_retryable():
                        logger.exception(
                            "Non-retryable Durable API error from background thread. Must fail execution "
                            "without retry.",
                            extra=bg_error.source_exception.build_logger_extras(),
                        )
                        output = DurableExecutionInvocationOutput(
                            status=InvocationStatus.FAILED,
                            error=ErrorObject.from_exception(bg_error.source_exception),
                        ).to_dict()
                    else:
                        raise bg_error.source_exception from bg_error
                else:
                    logger.exception("Checkpoint processing failed")
                    raise bg_error.source_exception from bg_error

            except SuspendExecution:
                # User code suspended - stop background checkpointing thread.
                # An error recorded as execution-fatal still fails the
                # execution, even when user code caught it.
                logger.debug("Suspending execution...")
                suspend_fatal_error: BaseException | None = (
                    execution_state.execution_fatal_error
                )
                if isinstance(suspend_fatal_error, BaseException):
                    output = DurableExecutionInvocationOutput(
                        status=InvocationStatus.FAILED,
                        error=ErrorObject.from_exception(suspend_fatal_error),
                    ).to_dict()
                else:
                    output = DurableExecutionInvocationOutput.create_pending().to_dict()

            except CheckpointError as e:
                # Checkpoint system is broken - stop background thread and exit immediately.
                if execution_state.is_checkpoint_token_revoked:
                    output = DurableExecutionInvocationOutput.create_pending().to_dict()
                else:
                    logger.exception(
                        "Checkpoint system failed",
                        extra=e.build_logger_extras(),
                    )
                    output = handle_checkpoint_error(e).to_dict()
            except InvocationError as e:
                if execution_state.is_checkpoint_token_revoked:
                    output = DurableExecutionInvocationOutput.create_pending().to_dict()
                else:
                    # Non-retryable Durable API errors (e.g., customer configuration issues,
                    # 4xx client errors) will never succeed on retry — fail the execution immediately.
                    if not e.is_retryable():
                        logger.exception(
                            "Non-retryable Durable API error. Must fail execution without retry.",
                            extra=e.build_logger_extras(),  # type: ignore[attr-defined]
                        )
                        output = DurableExecutionInvocationOutput(
                            status=InvocationStatus.FAILED,
                            error=ErrorObject.from_exception(e),
                        ).to_dict()
                    else:
                        logger.exception("Invocation error. Must terminate.")
                        # Throw the error to trigger Lambda retry
                        raise
            except ExecutionError as e:
                if execution_state.is_checkpoint_token_revoked:
                    output = DurableExecutionInvocationOutput.create_pending().to_dict()
                else:
                    logger.exception(
                        "Execution error. Must fail execution without retry."
                    )
                    output = DurableExecutionInvocationOutput(
                        status=InvocationStatus.FAILED,
                        error=ErrorObject.from_exception(e),
                    ).to_dict()
            except Exception as e:
                # all user-space errors go here
                if execution_state.is_checkpoint_token_revoked:
                    output = DurableExecutionInvocationOutput.create_pending().to_dict()
                else:
                    logger.exception("Execution failed")

                    result = DurableExecutionInvocationOutput(
                        status=InvocationStatus.FAILED,
                        error=ErrorObject.from_exception(e),
                    ).to_dict()

                    serialized_result = json.dumps(result)

                    if (
                        serialized_result
                        and len(serialized_result) > LAMBDA_RESPONSE_SIZE_LIMIT
                    ):
                        logger.debug(
                            "Response size (%s bytes) exceeds Lambda limit (%s) bytes). Checkpointing result.",
                            len(serialized_result),
                            LAMBDA_RESPONSE_SIZE_LIMIT,
                        )
                        failed_operation = OperationUpdate.create_execution_fail(
                            error=ErrorObject.from_exception(e)
                        )

                        # Checkpoint large result with blocking (is_sync=True, default).
                        # Must ensure the result is persisted before returning to Lambda.
                        # Large results exceed Lambda response limits and must be stored durably
                        # before the execution completes.
                        try:
                            execution_state.create_checkpoint_sync(failed_operation)
                        except SuspendExecution:
                            # Revocation can occur after the check at the top of this handler and
                            # before this checkpoint. In that case create_checkpoint_sync raises
                            # SuspendExecution. So return PENDING instead of FAILED.
                            output = DurableExecutionInvocationOutput.create_pending().to_dict()
                        except CheckpointError as checkpoint_error:
                            output = handle_checkpoint_error(checkpoint_error).to_dict()
                        else:
                            output = DurableExecutionInvocationOutput(
                                status=InvocationStatus.FAILED
                            ).to_dict()
                    else:
                        output = result

            return output

        def invoke_worker() -> MutableMapping[str, Any]:
            # This task owns Start, user cleanup, output preparation, resource
            # cleanup and End. The caller owns the executor that runs this task.
            with plugin_executor.run():
                checkpoint_future: Future[None] | None = None

                def wait_for_checkpoint() -> None:
                    if checkpoint_future is not None:
                        # Match the former executor join: observed checkpoint
                        # errors retain their existing classification paths.
                        wait((checkpoint_future,))

                try:
                    with contextlib.ExitStack() as resources:
                        # LIFO cleanup: branches join with checkpointing alive;
                        # then close stops checkpointing and the wait completes.
                        resources.callback(wait_for_checkpoint)
                        resources.callback(execution_state.close)
                        execution_operation = execution_state.get_execution_operation()

                        # execute the plugins
                        plugin_executor.on_invocation_start(
                            execution_arn=invocation_input.durable_execution_arn,
                            lambda_context=context,
                            execution_start_time=(
                                execution_operation.start_timestamp
                                if execution_operation is not None
                                else None
                            ),
                            is_first_invocation=not has_prior_operations,
                            execution_input=input_event,
                            # Read the map through a callable rather than snapshotting it
                            # here: the invocation-end hook needs the state as of the end of
                            # the invocation, and neither hook pays for the conversion until
                            # a plugin actually reads it.
                            operations_provider=lambda: execution_state.operations,
                            updated_operation_ids=invocation_input.updated_operation_ids,
                        )
                        # No checkpoint work starts until all Start hooks finish.
                        checkpoint_future = executor.submit(
                            execution_state.checkpoint_batches_forever
                        )
                        output = invoke_handler()
                    # The ExitStack has now closed execution_state and joined the
                    # checkpoint thread. So any revocation observed while draining
                    # in-flight checkpoint work is visible here. A terminal status
                    # built before that point can no longer be recorded with the
                    # service. So report PENDING instead; the next invocation
                    # replays from the last durable checkpoint.
                    if (
                        output.get("Status")
                        in {
                            InvocationStatus.SUCCEEDED.value,
                            InvocationStatus.FAILED.value,
                        }
                        and execution_state.is_checkpoint_token_revoked
                    ):
                        logger.debug(
                            "Checkpoint token revoked during invocation cleanup; ending "
                            "invocation with PENDING instead of terminal status."
                        )
                        output = (
                            DurableExecutionInvocationOutput.create_pending().to_dict()
                        )
                    output = _apply_late_checkpoint_failure(output, execution_state)
                    completed = DurableExecutionInvocationOutput.from_dict(output)
                except BaseException as error:
                    # Every started plugin gets its End hook, including when
                    # cancellation or a thread-control exception escapes. The
                    # handler's original failure wins over an End-hook failure.
                    try:
                        plugin_executor.on_invocation_end(
                            DurableExecutionInvocationOutput.create_retry(
                                ErrorObject.from_exception(error)
                            )
                        )
                    except BaseException:  # noqa: BLE001 - preserve the original failure
                        logger.exception(
                            "Plugin invocation-end hook failed while the invocation "
                            "was already failing; the original failure is raised"
                        )
                    raise
                # End must run only once; its own failure is not a handler failure.
                plugin_executor.on_invocation_end(completed)
                return output

        with ThreadPoolExecutor(
            max_workers=2, thread_name_prefix="dex-handler"
        ) as executor:
            if configured_plugins:
                invocation_future = executor.submit(
                    contextvars.copy_context().run, invoke_worker
                )
            else:
                # Preserve the original fresh-worker context without plugins.
                invocation_future = executor.submit(invoke_worker)
            return invocation_future.result()

    return wrapper


def _apply_late_checkpoint_failure(
    output: MutableMapping[str, Any], execution_state: ExecutionState
) -> MutableMapping[str, Any]:
    """Classify a checkpoint batch that failed without the handler seeing it.

    An example is the SUCCEED of an AT_LEAST_ONCE_ASYNC step, sent after the
    handler returned or raised. That result is not saved. An invocation-scope
    failure raises, so Lambda retries the invocation and the step runs again.
    An execution-scope failure answers FAILED, as it does when the handler
    sees it. A handler error keeps its own FAILED answer then.

    A PENDING answer is checked too: a handler can suspend while the SUCCEED
    is still queued, for example on a replayed wait.
    """
    try:
        execution_state.raise_if_checkpointing_failed()
    except BackgroundThreadError as bg_error:
        source = bg_error.source_exception
        if isinstance(source, BotoClientError) and not source.is_retryable():
            if output.get("Status") == InvocationStatus.FAILED.value:
                return output
            return DurableExecutionInvocationOutput(
                status=InvocationStatus.FAILED,
                error=ErrorObject.from_exception(source),
            ).to_dict()
        raise source from bg_error
    return output


def handle_checkpoint_error(error: CheckpointError) -> DurableExecutionInvocationOutput:
    if error.is_retryable():
        raise error from None  # Terminate Lambda immediately and have it be retried
    return DurableExecutionInvocationOutput(
        status=InvocationStatus.FAILED, error=ErrorObject.from_exception(error)
    )
