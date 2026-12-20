"""Dispatch of chained-invoke targets.

A CHAINED_INVOKE operation names a function to invoke. The in-process
runner resolves the name from registered handlers; the web runner
resolves it from a function configuration file and invokes at a
Lambda-compatible endpoint. A :class:`ChildDispatcher` owns that
difference and reports one of three results:

* ``StartChild``: a durable target; the executor creates, links, and
  launches a child durable execution;
* ``RunInvocation``: a non-durable target; one invocation whose return
  value is the outcome;
* ``KnownOutcome``: the target could not be dispatched.

A child execution completes the parent's operation through the
executor's terminal-transition hook; no dispatcher waits for it.
"""

from __future__ import annotations

import json
import logging
import pathlib as pathlib
import re
import threading as threading
import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final, Protocol

# Re-exported so imports of these names from child_dispatcher keep working.
from botocore.exceptions import (  # type: ignore
    ClientError as ClientError,
    ReadTimeoutError as ReadTimeoutError,
)

from aws_durable_execution_sdk_python.lambda_service import ErrorObject

# Names chained invoke shares with distributed map live in
# function_targets. Re-exported so imports from child_dispatcher keep working.
from aws_durable_execution_sdk_python_testing.function_targets import (
    _FUNCTION_NAME_PATTERN as _FUNCTION_NAME_PATTERN,
    DEFAULT_DURABLE_EXECUTION_TIMEOUT_SECONDS as _DEFAULT_DURABLE_EXECUTION_TIMEOUT_SECONDS,
    DEFAULT_DURABLE_RETENTION_PERIOD_DAYS as _DEFAULT_DURABLE_RETENTION_PERIOD_DAYS,
    FILE_URL_PREFIX as FILE_URL_PREFIX,
    FUNCTION_TIMEOUT_ERROR_TYPE as FUNCTION_TIMEOUT_ERROR_TYPE,
    INVALID_FUNCTION_ARN_MESSAGE_FORMAT as INVALID_FUNCTION_ARN_MESSAGE_FORMAT,
    MAX_FUNCTION_NAME_LENGTH as MAX_FUNCTION_NAME_LENGTH,
    FunctionConfig as FunctionConfig,
    FunctionConfigs as FunctionConfigs,
    FunctionRegistry as FunctionRegistry,
    FunctionTarget as FunctionTarget,
    RawApiError as _RawApiError,
    RawFunctionError as _RawFunctionError,
    RawSucceeded as _RawSucceeded,
    RawTimedOut as _RawTimedOut,
    RawTransportError as _RawTransportError,
    RegisteredFunction as RegisteredFunction,
    _function_timeout_message,
    _invoke_lambda,
    _malformed as _malformed,
    _positive_int as _positive_int,
    _run_handler,
    invoke_identifier as invoke_identifier,
    parse_function_target as parse_function_target,
    payload_size_bytes as payload_size_bytes,
    target_lookup_keys as target_lookup_keys,
)
from aws_durable_execution_sdk_python_testing.model import (
    StartDurableExecutionInput,
)

if TYPE_CHECKING:
    from collections.abc import Callable
    from datetime import datetime

    from aws_durable_execution_sdk_python_testing.clock import Clock

logger = logging.getLogger(__name__)

# Default execution settings for a chained child execution when the
# registration does not specify them. Aliases of the shared defaults.
DEFAULT_CHILD_EXECUTION_TIMEOUT_SECONDS = _DEFAULT_DURABLE_EXECUTION_TIMEOUT_SECONDS
DEFAULT_CHILD_RETENTION_PERIOD_DAYS = _DEFAULT_DURABLE_RETENTION_PERIOD_DAYS

# Error surfaced on a CHAINED_INVOKE operation that timed out: a durable
# child whose execution timed out, or a plain target whose single
# invocation ran past the invocation timeout. The service reports this
# fixed type; a stopped or failed child instead surfaces its own error
# object, and a target that could not be invoked surfaces the Lambda
# API error code.
CHAINED_INVOKE_TIMEOUT_ERROR_TYPE: Final[str] = "ChainedInvoke.Timeout"
# Lambda API error code for an Invoke of a function that does not exist.
FUNCTION_NOT_FOUND_ERROR_TYPE: Final[str] = "ResourceNotFoundException"

# Chained-invoke payload limits, as the service enforces them: the
# input a parent sends, the result a durable child returns, and the
# result a plain target returns are each capped at 1 MiB.
MAX_CHAINED_INVOKE_PAYLOAD_BYTES: Final[int] = 1_048_576
CHAINED_INVOKE_INPUT_TOO_LARGE_MESSAGE: Final[str] = (
    "CHAINED_INVOKE input payload size must be less than or equal to "
    f"{MAX_CHAINED_INVOKE_PAYLOAD_BYTES} bytes."
)
CHAINED_INVOKE_OUTPUT_TOO_LARGE_MESSAGE: Final[str] = (
    "CHAINED_INVOKE output payload size must be less than or equal to "
    f"{MAX_CHAINED_INVOKE_PAYLOAD_BYTES} bytes."
)
CHILD_EXECUTION_OUTPUT_TOO_LARGE_MESSAGE: Final[str] = (
    "Execution output payload size must be less than or equal to "
    f"{MAX_CHAINED_INVOKE_PAYLOAD_BYTES} bytes."
)
CHAINED_INVOKE_UTF8_DECODING_MESSAGE: Final[str] = (
    "CHAINED_INVOKE response could not be decoded as UTF-8."
)

# ChainedInvokeOptions.TenantId: 1 to 256 characters from this set.
MAX_TENANT_ID_LENGTH: Final[int] = 256
_TENANT_ID_PATTERN: Final[re.Pattern[str]] = re.compile(r"[a-zA-Z0-9\._:\/=+\-@ ]+")
INVALID_TENANT_ID_MESSAGE: Final[str] = (
    "TenantId must be 1 to 256 characters matching [a-zA-Z0-9._:/=+-@ ]."
)


def is_valid_tenant_id(tenant_id: str) -> bool:
    """Whether ``tenant_id`` satisfies the ChainedInvokeOptions.TenantId constraint."""
    return (
        0 < len(tenant_id) <= MAX_TENANT_ID_LENGTH
        and _TENANT_ID_PATTERN.fullmatch(tenant_id) is not None
    )


CHAINED_INVOKE_DIFFERENT_ACCOUNT_MESSAGE: Final[str] = (
    "Cannot start a CHAINED_INVOKE on a function in another account."
)
CHAINED_INVOKE_DIFFERENT_REGION_MESSAGE: Final[str] = (
    "Cannot start a CHAINED_INVOKE on a function in another region."
)


def chained_invoke_timeout_message(timeout_seconds: int) -> str:
    """The service's message for a chained invoke that timed out."""
    return f"CHAINED_INVOKE timed out after {timeout_seconds} seconds."


def chained_invoke_timeout_error(timeout_seconds: int) -> ErrorObject:
    """The error a timed-out CHAINED_INVOKE operation carries."""
    return ErrorObject(
        message=chained_invoke_timeout_message(timeout_seconds),
        type=CHAINED_INVOKE_TIMEOUT_ERROR_TYPE,
        data=None,
        stack_trace=None,
    )


@dataclass(frozen=True)
class ChainedInvokeRequest:
    """A chained-invoke dispatch request in wire form.

    ``function_name`` is the target's bare name and ``qualifier`` its
    alias or version, if the parent gave one.
    """

    parent_execution_arn: str
    operation_id: str
    function_name: str
    tenant_id: str | None
    payload: str | None
    account_id: str
    trace_fields: dict | None = None
    qualifier: str | None = None

    def lookup_keys(self) -> tuple[str, ...]:
        """Keys the target's registration or configuration may sit under,
        most specific first. See :func:`target_lookup_keys`."""
        return target_lookup_keys(self.function_name, self.qualifier)

    def child_qualifier(self) -> str:
        """Qualifier the child execution records."""
        return self.qualifier if self.qualifier is not None else "$LATEST"

    def invoke_identifier(self) -> str:  # noqa: F811  # the module re-exports the shared function of the same name
        """The function identifier to invoke, exactly as the parent wrote
        it: ``name``, or ``name:qualifier`` including an explicit $LATEST."""
        if self.qualifier is None:
            return self.function_name
        return f"{self.function_name}:{self.qualifier}"


@dataclass(frozen=True)
class ChildOutcome:
    """Terminal outcome of a single-invocation chained target.

    ``timed_out`` marks an Invoke the endpoint did not answer within the
    invocation timeout; ``error`` then carries the service's timeout
    error and the operation ends TIMED_OUT rather than FAILED.
    """

    result: str | None = None
    error: ErrorObject | None = None
    timed_out: bool = False


def timed_out_outcome(timeout_seconds: int) -> ChildOutcome:
    """Outcome of a plain target the endpoint did not answer for within ``timeout_seconds``."""
    return ChildOutcome(
        error=chained_invoke_timeout_error(timeout_seconds), timed_out=True
    )


def function_timeout_outcome(
    timeout_seconds: int, request_id: str, now: datetime
) -> ChildOutcome:
    """Outcome of a plain target that ran past its function timeout.

    Lambda ends the function and answers the Invoke with a function
    error, so the operation ends FAILED with that error, as it does at
    the service. The message follows Lambda's own.
    """
    return ChildOutcome(
        error=ErrorObject(
            message=_function_timeout_message(timeout_seconds, request_id, now),
            type=FUNCTION_TIMEOUT_ERROR_TYPE,
            data=None,
            stack_trace=None,
        )
    )


def result_outcome(result: str | None) -> ChildOutcome:
    """Outcome of a plain target that returned ``result``, size-checked."""
    if (
        result is not None
        and payload_size_bytes(result) > MAX_CHAINED_INVOKE_PAYLOAD_BYTES
    ):
        return ChildOutcome(
            error=ErrorObject.from_message(CHAINED_INVOKE_OUTPUT_TOO_LARGE_MESSAGE)
        )
    return ChildOutcome(result=result)


@dataclass(frozen=True)
class StartChild:
    """Start a new child durable execution.

    ``child_start.lambda_endpoint`` is ``None``. A per-execution endpoint
    serves one function alone, and the child is another function, so
    the parent's own endpoint is not the child's. The executor pins the
    child to the endpoint the parent's chained targets go to
    (``Invoker.inherit_endpoint``).
    """

    child_start: StartDurableExecutionInput


@dataclass(frozen=True)
class RunInvocation:
    """Run the target as a single invocation off the worker lanes.

    The callable blocks for at most one invocation of a non-durable
    target and returns that invocation's outcome.
    """

    invocation: Callable[[], ChildOutcome]


@dataclass(frozen=True)
class KnownOutcome:
    """The terminal outcome is already known."""

    outcome: ChildOutcome


DispatchResult = StartChild | RunInvocation | KnownOutcome


def failed_to_start(message: str, error_type: str | None = None) -> KnownOutcome:
    """Build the outcome for a target that could not be dispatched.

    ``error_type`` is the Lambda API error code when one applies (for
    example ``ResourceNotFoundException``); a dispatch failure with no
    API counterpart carries a message only, as the service does.
    """
    return KnownOutcome(
        outcome=ChildOutcome(
            error=ErrorObject(
                message=message,
                type=error_type,
                data=None,
                stack_trace=None,
            )
        )
    )


def function_not_found(function_name: str, hint: str = "") -> KnownOutcome:
    """Build the outcome for a target that is not a known function."""
    return failed_to_start(
        f"Function not found: {function_name}.{hint}",
        error_type=FUNCTION_NOT_FOUND_ERROR_TYPE,
    )


def invoke_function(
    lambda_client: Any,
    function_name: str,
    payload: str | None,
    tenant_id: str | None,
    invocation_timeout_seconds: int,
) -> ChildOutcome:
    """Invoke non-durable ``function_name`` once at a Lambda-compatible endpoint.

    The response payload (or function error) is the outcome. An Invoke
    API error fails the operation with that error's code and message,
    as the service reports it. A read timeout means the target ran past
    ``invocation_timeout_seconds``, which the service reports as a
    chained-invoke timeout.
    """
    raw = _invoke_lambda(
        lambda_client,
        function_name,
        payload if payload is not None else "{}",
        tenant_id,
        logger=logger,
        label="Chained invoke",
    )
    if isinstance(raw, _RawTimedOut):
        return timed_out_outcome(invocation_timeout_seconds)
    if isinstance(raw, _RawApiError):
        return ChildOutcome(
            error=ErrorObject(
                message=raw.message or raw.error_text,
                type=raw.code,
                data=None,
                stack_trace=None,
            )
        )
    if isinstance(raw, _RawTransportError):
        return ChildOutcome(
            error=ErrorObject(
                message=f"Failed to invoke {function_name}: {raw.message}",
                type=None,
                data=None,
                stack_trace=None,
            )
        )
    try:
        body: str = raw.body.decode("utf-8")
    except UnicodeDecodeError:
        return ChildOutcome(
            error=ErrorObject.from_message(CHAINED_INVOKE_UTF8_DECODING_MESSAGE)
        )
    if isinstance(raw, _RawFunctionError):
        return ChildOutcome(error=_error_from_invoke_body(body))
    return result_outcome(body if body else None)


class ChildDispatcher(Protocol):
    """Dispatches a chained-invoke target for one environment."""

    def preflight(self, target: FunctionTarget) -> ChildOutcome | None:
        """The outcome of ``target`` known before anything is dispatched,
        or ``None`` when dispatch may proceed.

        The service resolves a target before it schedules anything. A
        target it cannot resolve comes back FAILED in the checkpoint
        response itself, so the handler learns of it without
        suspending. This is the runner's counterpart. It consults only
        what the runner already holds (registrations or configurations)
        and never the endpoint, so it returns at once.
        """
        ...

    def dispatch(self, request: ChainedInvokeRequest) -> DispatchResult:
        """Dispatch ``request`` and report how it will complete.

        Runs off the parent execution's worker lane. May block for the
        duration of a single invocation of a non-durable target, but
        must not block on a durable child reaching a terminal state.
        """
        ...


class InProcessChildDispatcher:
    """Resolves chained-invoke targets from registered handlers.

    A durable registration becomes a child durable execution start; a
    non-durable registration runs as a single handler call whose
    payload and result cross the seam in serialized form; an unknown
    name fails to start.
    """

    def __init__(
        self,
        registry: FunctionRegistry,
        context_factory: Callable[[ChainedInvokeRequest], Any],
        invocation_timeout_seconds: int,
        clock: Clock,
    ) -> None:
        """``context_factory`` builds the Lambda context a plain target
        receives; ``clock`` stamps a function-timeout error."""
        self._registry = registry
        self._context_factory = context_factory
        self._invocation_timeout_seconds = invocation_timeout_seconds
        self._clock = clock

    def _find_registration(
        self, function_name: str, qualifier: str | None
    ) -> RegisteredFunction | None:
        for key in target_lookup_keys(function_name, qualifier):
            registration: RegisteredFunction | None = self._registry.get(key)
            if registration is not None:
                return registration
        return None

    @staticmethod
    def _not_found(function_name: str) -> KnownOutcome:
        return function_not_found(
            function_name,
            hint=" Register it with register_durable_function or register_function.",
        )

    def preflight(self, target: FunctionTarget) -> ChildOutcome | None:
        """Fail a target no handler is registered for."""
        if self._find_registration(target.name, target.qualifier) is None:
            return self._not_found(target.name).outcome
        return None

    def dispatch(self, request: ChainedInvokeRequest) -> DispatchResult:
        """Dispatch ``request`` against the registered functions."""
        registration: RegisteredFunction | None = self._find_registration(
            request.function_name, request.qualifier
        )
        if registration is None:
            return self._not_found(request.function_name)

        if registration.is_durable:
            return StartChild(
                child_start=StartDurableExecutionInput(
                    account_id=request.account_id,
                    function_name=request.function_name,
                    function_qualifier=request.child_qualifier(),
                    execution_name=str(uuid.uuid4()),
                    execution_timeout_seconds=registration.execution_timeout_seconds,
                    execution_retention_period_days=registration.retention_period_days,
                    invocation_id=None,
                    trace_fields=request.trace_fields,
                    tenant_id=request.tenant_id,
                    input=request.payload,
                    lambda_endpoint=None,
                )
            )

        handler: Callable[..., Any] = registration.handler
        return RunInvocation(
            invocation=lambda: self._run_single_invocation(handler, request)
        )

    def _run_single_invocation(
        self, handler: Callable[..., Any], request: ChainedInvokeRequest
    ) -> ChildOutcome:
        """Run ``handler`` once, bounded by the invocation timeout.

        The handler runs on its own thread so the bound can be enforced.
        A handler still running at the deadline is abandoned and the
        outcome is Lambda's function-timeout error, as the runner does
        for a handler invocation that exceeds the timeout. Python cannot
        terminate a thread, so the abandoned handler keeps running until
        it returns and its result is discarded. Lambda stops the sandbox
        at the timeout; the in-process runner cannot, for this handler
        as for its durable handlers.
        """
        context: Any = self._context_factory(request)
        raw: _RawSucceeded | _RawFunctionError = _run_handler(
            handler,
            request.payload,
            context,
            timeout_seconds=self._invocation_timeout_seconds,
            clock=self._clock,
            thread_name="durable-chained-invoke-target",
            logger=logger,
            label="Chained invoke target",
        )
        if isinstance(raw, _RawFunctionError):
            return ChildOutcome(error=_error_from_invoke_body(raw.body.decode("utf-8")))
        return result_outcome(raw.body.decode("utf-8"))


def _error_from_invoke_body(body: str) -> ErrorObject:
    """Build an ErrorObject from a function-error invoke response body."""
    try:
        data: dict[str, Any] = json.loads(body)
    except (json.JSONDecodeError, TypeError):
        return ErrorObject.from_message(body or "Chained invoke failed.")
    return ErrorObject(
        message=data.get("errorMessage"),
        type=data.get("errorType"),
        data=data.get("errorData"),
        stack_trace=data.get("stackTrace"),
    )


class UnconfiguredChildDispatcher:
    """Fails every chained invoke because no function configuration was given.

    The web runner cannot learn a target's durability from the endpoint,
    so without the configuration it cannot dispatch; the error names the
    option.
    """

    def preflight(self, target: FunctionTarget) -> ChildOutcome | None:
        """Every target fails: the runner cannot resolve any."""
        return self._unconfigured(target.name).outcome

    def dispatch(self, request: ChainedInvokeRequest) -> DispatchResult:
        """Fail ``request`` with a message naming the missing option."""
        return self._unconfigured(request.function_name)

    @staticmethod
    def _unconfigured(function_name: str) -> KnownOutcome:
        return failed_to_start(
            f"Cannot invoke {function_name}: the local runner has no "
            "function configurations. Start it with --function-configs "
            "mapping each function name to its configuration."
        )


class EndpointChildDispatcher:
    """Resolves chained-invoke targets against configured functions served
    by a Lambda-compatible endpoint.

    A durable target becomes a child durable execution start: this
    runner creates the child and invokes its handler at the endpoint by
    function name through the normal invocation path. A non-durable
    target runs as one RequestResponse invoke at the endpoint. An
    unknown name fails to start with ``ResourceNotFoundException``.
    """

    def __init__(
        self,
        function_configs: FunctionConfigs,
        client_provider: Callable[[str], Any],
        invocation_timeout_seconds: int,
    ) -> None:
        """``client_provider`` maps a parent execution ARN to the Lambda
        client its non-durable targets are invoked with, so a target goes
        to the endpoint the parent is invoked at."""
        self._function_configs = function_configs
        self._client_provider = client_provider
        self._invocation_timeout_seconds = invocation_timeout_seconds

    def preflight(self, target: FunctionTarget) -> ChildOutcome | None:
        """Fail a target no configuration names."""
        if self._function_configs.lookup(target.name, target.qualifier) is None:
            return function_not_found(target.name).outcome
        return None

    def dispatch(self, request: ChainedInvokeRequest) -> DispatchResult:
        """Dispatch ``request`` against the configured functions."""
        config: FunctionConfig | None = self._function_configs.resolve(request)
        if config is None:
            return function_not_found(request.function_name)

        if config.is_durable:
            return StartChild(
                child_start=StartDurableExecutionInput(
                    account_id=request.account_id,
                    function_name=request.function_name,
                    function_qualifier=request.child_qualifier(),
                    execution_name=str(uuid.uuid4()),
                    execution_timeout_seconds=config.execution_timeout_seconds,
                    execution_retention_period_days=config.retention_period_days,
                    invocation_id=None,
                    trace_fields=request.trace_fields,
                    tenant_id=request.tenant_id,
                    input=request.payload,
                    lambda_endpoint=None,
                )
            )

        client: Any = self._client_provider(request.parent_execution_arn)
        function_name: str = request.invoke_identifier()
        payload: str | None = request.payload
        tenant_id: str | None = request.tenant_id
        timeout_seconds: int = self._invocation_timeout_seconds
        return RunInvocation(
            invocation=lambda: invoke_function(
                client, function_name, payload, tenant_id, timeout_seconds
            )
        )
