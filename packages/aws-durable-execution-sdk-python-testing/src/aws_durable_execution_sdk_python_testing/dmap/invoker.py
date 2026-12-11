"""How a distributed map run finds and calls its processor and reader.

The adapters resolve a function and call it once through the shared
helpers of ``function_targets``. ``to_call_result`` classifies the raw
result and builds its error.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING, Any, Final, Protocol

from aws_durable_execution_sdk_python.lambda_service import ErrorObject

from aws_durable_execution_sdk_python_testing.function_targets import (
    FunctionConfig,
    FunctionConfigs,
    FunctionRegistry,
    FunctionTarget,
    RawApiError,
    RawCallResult,
    RawFunctionError,
    RawSucceeded,
    RawTimedOut,
    RawTransportError,
    RegisteredFunction,
    _invoke_lambda,
    _run_handler,
    target_lookup_keys,
)


if TYPE_CHECKING:
    from collections.abc import Callable

    from aws_durable_execution_sdk_python_testing.clock import Clock


logger = logging.getLogger(__name__)

# Lambda's limit on a synchronous invocation's response, and the error it
# returns in place of a larger response.
MAX_SYNC_RESPONSE_BYTES: Final[int] = 6_291_556
RESPONSE_SIZE_TOO_LARGE_ERROR_TYPE: Final[str] = "Function.ResponseSizeTooLarge"
RESPONSE_SIZE_TOO_LARGE_MESSAGE: Final[str] = (
    "Response payload size exceeded maximum allowed payload size "
    f"({MAX_SYNC_RESPONSE_BYTES} bytes)."
)

# Invoke rejections of a request the runner built, so a retry cannot help.
_INVALID_INVOKE_REQUEST_CODES: Final[frozenset[str]] = frozenset(
    {
        "InvalidRequestContentException",
        "ModeNotSupportedException",
        "RequestTooLargeException",
    }
)
# 502 rejections caused by the function's configuration.
_CUSTOMER_TERMINAL_502_CODES: Final[frozenset[str]] = frozenset(
    {
        "EC2AccessDeniedException",
        "InvalidRuntimeException",
        "InvalidSecurityGroupIDException",
        "InvalidSubnetIDException",
        "InvalidZipFileException",
        "KMSAccessDeniedException",
        "KMSDisabledException",
        "KMSInvalidStateException",
        "KMSNotFoundException",
    }
)
# 502 failures the customer's setup causes but that clear on a retry.
_CUSTOMER_RETRYABLE_502_CODES: Final[frozenset[str]] = frozenset(
    {
        "EC2ThrottledException",
        "EC2UnexpectedException",
        "ENILimitReachedException",
        "ResourceNotReadyException",
        "SubnetIPAddressLimitReachedException",
    }
)
# 4xx rejections that clear without a customer change.
_TRANSIENT_INVOKE_CODES: Final[frozenset[str]] = frozenset(
    {
        "CodeArtifactUserPendingException",
        "EFSMountTimeoutException",
        "S3FilesMountTimeoutException",
        "SnapStartNotReadyException",
    }
)
_THROTTLING_CODES: Final[frozenset[str]] = frozenset(
    {"TooManyRequestsException", "ThrottlingException", "Throttling"}
)
_HTTP_TOO_MANY_REQUESTS: Final[int] = 429
_HTTP_BAD_GATEWAY: Final[int] = 502


class InvokeFailureCause(Enum):
    """Who caused an infrastructure failure. The reader retry budget's close reason depends on it."""

    CUSTOMER = "CUSTOMER"
    SERVICE = "SERVICE"


@dataclass(frozen=True)
class DistributedMapCallSucceeded:
    """The function returned. ``payload`` is its serialized response, if any."""

    payload: str | None


@dataclass(frozen=True)
class DistributedMapCallFunctionError:
    """The function ran and raised. ``error`` is what it reported."""

    error: ErrorObject


@dataclass(frozen=True)
class DistributedMapCallRejected:
    """The function could not be invoked for a cause only a customer change clears."""

    error: ErrorObject


@dataclass(frozen=True)
class DistributedMapCallInfrastructureError:
    """The invocation failed for a transient cause outside the function."""

    error: ErrorObject
    cause: InvokeFailureCause


@dataclass(frozen=True)
class DistributedMapCallServiceError:
    """The invocation failed for a cause that neither a retry nor the customer clears."""

    error: ErrorObject


DistributedMapCallResult = (
    DistributedMapCallSucceeded
    | DistributedMapCallFunctionError
    | DistributedMapCallRejected
    | DistributedMapCallInfrastructureError
    | DistributedMapCallServiceError
)


@dataclass(frozen=True)
class ResolvedFunction:
    """A function's configuration and the registration it came from.

    ``identity`` is compared with ``is``. It changes when the function's
    registration is replaced.
    """

    config: FunctionConfig
    identity: object


@dataclass(frozen=True)
class FunctionCall:
    """One call of a processor or reader."""

    target: FunctionTarget
    payload: str
    account_id: str
    region: str  # the region of DistributedMapRun.run_arn
    parent_execution_arn: str


class DistributedMapFunctions(Protocol):
    """Finds and calls distributed map processors and readers."""

    def resolve(self, target: FunctionTarget) -> ResolvedFunction | None:
        """The function ``target`` names, or ``None`` when the runner has none."""
        ...

    def call(self, call: FunctionCall) -> RawCallResult:
        """Call the function once and return what it returned."""
        ...


class InProcessDistributedMapFunctions:
    """Resolves and runs registered handlers in process."""

    def __init__(
        self,
        registry: FunctionRegistry,
        context_factory: Callable[[FunctionCall], Any],
        invocation_timeout_seconds: int,
        clock: Clock,
    ) -> None:
        self._registry = registry
        self._context_factory = context_factory
        self._invocation_timeout_seconds = invocation_timeout_seconds
        self._clock = clock

    def _registration(self, target: FunctionTarget) -> RegisteredFunction | None:
        for key in target_lookup_keys(target.name, target.qualifier):
            registration: RegisteredFunction | None = self._registry.get(key)
            if registration is not None:
                return registration
        return None

    def resolve(self, target: FunctionTarget) -> ResolvedFunction | None:
        """The registration for ``target``. The registration object is the identity."""
        registration = self._registration(target)
        if registration is None:
            return None
        return ResolvedFunction(
            config=FunctionConfig(
                is_durable=registration.is_durable,
                execution_timeout_seconds=registration.execution_timeout_seconds,
                retention_period_days=registration.retention_period_days,
            ),
            identity=registration,
        )

    def call(self, call: FunctionCall) -> RawCallResult:
        """Run the registered handler once."""
        # The target is resolved again on every call, so the function current
        # at this call runs, as Lambda runs it.
        registration = self._registration(call.target)
        if registration is None:
            # Lambda's answer for a missing function.
            message = function_not_found_message(
                call.target, call.account_id, call.region
            )
            return RawApiError(
                status=404,
                code="ResourceNotFoundException",
                message=message,
                exception_type="ResourceNotFoundException",
                error_text=message,
            )
        return _run_handler(
            registration.handler,
            call.payload,
            self._context_factory(call),
            timeout_seconds=self._invocation_timeout_seconds,
            clock=self._clock,
            thread_name="durable-distributed-map-function",
            logger=logger,
            label="Distributed map function",
        )


def function_not_found_message(
    target: FunctionTarget, account_id: str, region: str
) -> str:
    """Lambda's message for a missing function, with the ARN as requested."""
    qualifier = "" if target.qualifier is None else f":{target.qualifier}"
    return (
        f"Function not found: arn:aws:lambda:{target.region or region}:"
        f"{target.account_id or account_id}:function:{target.name}{qualifier}"
    )


class EndpointDistributedMapFunctions:
    """Resolves configured functions and invokes them at a Lambda-compatible endpoint."""

    def __init__(
        self,
        function_configs: FunctionConfigs,
        client_provider: Callable[[str], Any],
    ) -> None:
        """``client_provider`` maps a parent execution ARN to the Lambda client of its endpoint."""
        self._function_configs = function_configs
        self._client_provider = client_provider

    def resolve(self, target: FunctionTarget) -> ResolvedFunction | None:
        """The configuration for ``target``. The configuration object is the identity."""
        config = self._function_configs.lookup(target.name, target.qualifier)
        if config is None:
            return None
        return ResolvedFunction(config=config, identity=config)

    def call(self, call: FunctionCall) -> RawCallResult:
        """Make one RequestResponse Invoke at the parent's endpoint."""
        client: Any = self._client_provider(call.parent_execution_arn)
        target = call.target
        return _invoke_lambda(
            client,
            # The identifier as the parent wrote it, an explicit $LATEST kept.
            target.name
            if target.qualifier is None
            else f"{target.name}:{target.qualifier}",
            call.payload,
            None,
            logger=logger,
            label="Distributed map call",
        )


def _infrastructure_error(
    code: str, cause: InvokeFailureCause, message: str | None
) -> DistributedMapCallInfrastructureError:
    """A retryable invoke failure with its error code and message."""
    return DistributedMapCallInfrastructureError(
        ErrorObject(message=message, type=code, data=None, stack_trace=None), cause
    )


def _reject_json_constant(name: str) -> Any:
    msg = f"{name} is not valid JSON"
    raise ValueError(msg)


def parse_function_json(text: str) -> Any:
    """Parse a function response as the service's JSON reader does.

    The service reads the first JSON value and ignores any text after it. It
    rejects NaN and Infinity, which ``json.loads`` accepts.
    """
    decoder = json.JSONDecoder(parse_constant=_reject_json_constant)
    value, _ = decoder.raw_decode(text.lstrip(" \t\n\r"))
    return value


def to_call_result(raw: RawCallResult, function_name: str) -> DistributedMapCallResult:
    """Classify one raw call result and build its error."""
    result: DistributedMapCallResult
    if isinstance(raw, (RawSucceeded, RawFunctionError)):
        if len(raw.body) > MAX_SYNC_RESPONSE_BYTES:
            # Lambda answers an oversized response with its own function error.
            logger.info(
                "Distributed map call of %s returned %d bytes. Classified as %s.",
                function_name,
                len(raw.body),
                RESPONSE_SIZE_TOO_LARGE_ERROR_TYPE,
            )
            return DistributedMapCallFunctionError(
                ErrorObject(
                    message=RESPONSE_SIZE_TOO_LARGE_MESSAGE,
                    type=RESPONSE_SIZE_TOO_LARGE_ERROR_TYPE,
                    data=None,
                    stack_trace=None,
                )
            )
        body: str = raw.body.decode("utf-8", errors="replace")
        if not isinstance(raw, RawFunctionError):
            return DistributedMapCallSucceeded(body if body else None)
        # The function error the body reports.
        function_error = raw.function_error
        if not body:
            return DistributedMapCallFunctionError(
                ErrorObject(
                    message=None, type=function_error, data=None, stack_trace=None
                )
            )
        try:
            parsed: Any = parse_function_json(body)
        except (ValueError, RecursionError):
            parsed = None
        if not isinstance(parsed, dict):
            return DistributedMapCallFunctionError(
                ErrorObject(
                    message=body, type=function_error, data=None, stack_trace=None
                )
            )

        def string(key: str) -> str | None:
            value = parsed.get(key)
            return value if isinstance(value, str) else None

        stack_trace: Any = parsed.get("stackTrace")
        if not (
            isinstance(stack_trace, list)
            and all(isinstance(s, str) for s in stack_trace)
        ):
            stack_trace = None
        error_type = string("errorType")
        return DistributedMapCallFunctionError(
            ErrorObject(
                message=string("errorMessage"),
                type=function_error if error_type is None else error_type,
                data=string("errorData"),
                stack_trace=stack_trace,
            )
        )
    if isinstance(raw, RawApiError):
        # Classify the Invoke API error, checking the rules in this order.
        code: str = raw.code or raw.exception_type
        status: int = raw.status
        customer_error = ErrorObject(
            message=raw.message, type=code, data=None, stack_trace=None
        )
        if code in _INVALID_INVOKE_REQUEST_CODES:
            result = DistributedMapCallServiceError(customer_error)
        elif status == _HTTP_BAD_GATEWAY and code in _CUSTOMER_TERMINAL_502_CODES:
            result = DistributedMapCallRejected(customer_error)
        elif status == _HTTP_BAD_GATEWAY and code in _CUSTOMER_RETRYABLE_502_CODES:
            result = _infrastructure_error(
                code, InvokeFailureCause.CUSTOMER, raw.message
            )
        elif 500 <= status < 600:  # noqa: PLR2004
            result = _infrastructure_error(code, InvokeFailureCause.SERVICE, None)
        elif (
            status == _HTTP_TOO_MANY_REQUESTS
            or code in _THROTTLING_CODES
            or code in _TRANSIENT_INVOKE_CODES
        ):
            result = _infrastructure_error(
                code, InvokeFailureCause.CUSTOMER, raw.message
            )
        elif 400 <= status < 500:  # noqa: PLR2004
            result = DistributedMapCallRejected(customer_error)
        else:
            result = _infrastructure_error(code, InvokeFailureCause.SERVICE, None)
        logger.info(
            "Distributed map call of %s failed with %s (HTTP %s), classified as %s",
            function_name,
            raw.code or raw.exception_type,
            raw.status,
            type(result).__name__,
        )
        return result
    if isinstance(raw, RawTimedOut):
        return _infrastructure_error(
            "ReadTimeoutError", InvokeFailureCause.SERVICE, None
        )
    if isinstance(raw, RawTransportError):
        return _infrastructure_error(
            raw.exception_type, InvokeFailureCause.SERVICE, None
        )
    msg = f"Unknown raw call result {raw!r}"
    raise TypeError(msg)
