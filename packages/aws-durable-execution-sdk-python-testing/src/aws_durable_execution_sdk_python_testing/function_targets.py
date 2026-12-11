"""What chained invoke and distributed map share about functions.

Both features look up, configure and call functions the same way. They
parse a function name, find its registration or configuration, and run
it once in process or invoke it once at a Lambda-compatible endpoint.
This module holds that shared part. Its two call helpers return a raw
result and convert nothing, because each feature converts results with
its own rule.

The module imports no other package module at run time, so neither
feature depends on the other through it.
"""

from __future__ import annotations

import json
import logging
import pathlib
import re
import threading
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

from botocore.exceptions import ClientError, ReadTimeoutError  # type: ignore

from aws_durable_execution_sdk_python.lambda_service import ErrorObject

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping
    from datetime import datetime

    from aws_durable_execution_sdk_python_testing.child_dispatcher import (
        ChainedInvokeRequest,
    )
    from aws_durable_execution_sdk_python_testing.clock import Clock

# Default execution settings for a durable execution of a registered or
# configured function when the registration or configuration does not
# specify them.
DEFAULT_DURABLE_EXECUTION_TIMEOUT_SECONDS = 120
DEFAULT_DURABLE_RETENTION_PERIOD_DAYS = 1

# Error type Lambda reports for a function that ran past its timeout.
FUNCTION_TIMEOUT_ERROR_TYPE: Final[str] = "Sandbox.Timedout"

# A function target is a Lambda function name in any form Invoke
# accepts: bare name, name with qualifier, partial ARN, or full ARN.
# Grammar and length are those of ChainedInvokeOptions.FunctionName.
MAX_FUNCTION_NAME_LENGTH: Final[int] = 256
_FUNCTION_NAME_PATTERN: Final[re.Pattern[str]] = re.compile(
    r"(?P<arn_prefix>arn:(aws[a-zA-Z-]*)?:lambda:)?"
    r"((?P<region>(eusc-)?[a-z]{2}((-gov)|(-iso([a-z]?)))?-[a-z]+-\d{1}):)?"
    r"((?P<account_id>\d{12}):)?"
    r"(function:)?"
    r"(?P<name>[a-zA-Z0-9-_\.]+)"
    r"(:(?P<qualifier>\$LATEST(\.PUBLISHED)?|[a-zA-Z0-9-_]+))?"
)
INVALID_FUNCTION_ARN_MESSAGE_FORMAT: Final[str] = "Invalid function ARN '{}'"


def payload_size_bytes(payload: str) -> int:
    """Size of ``payload`` as the service measures it: UTF-8 bytes."""
    return len(payload.encode("utf-8", errors="replace"))


@dataclass(frozen=True)
class FunctionTarget:
    """A parsed function target."""

    name: str
    qualifier: str | None
    account_id: str | None
    region: str | None


def parse_function_target(function_name: str) -> FunctionTarget:
    """Parse a Lambda function name into its parts.

    Accepts the four forms Invoke accepts (bare name, name with
    qualifier, partial ARN, full ARN). Raises ``ValueError`` for any
    other string, including a full ARN missing its region or account.
    """
    match = (
        _FUNCTION_NAME_PATTERN.fullmatch(function_name)
        if 0 < len(function_name) <= MAX_FUNCTION_NAME_LENGTH
        else None
    )
    if match is None:
        raise ValueError(function_name)
    region: str | None = match.group("region")
    account_id: str | None = match.group("account_id")
    if match.group("arn_prefix") and (region is None or account_id is None):
        raise ValueError(function_name)
    return FunctionTarget(
        name=match.group("name"),
        qualifier=match.group("qualifier"),
        account_id=account_id,
        region=region,
    )


def target_lookup_keys(function_name: str, qualifier: str | None) -> tuple[str, ...]:
    """Keys a target's registration or configuration may sit under, most
    specific first.

    The runner has one registration per key, not versions: a qualified
    key wins when present, otherwise the bare name serves every
    qualifier. The key selects the registration only; what is invoked
    is the identifier as the parent wrote it.
    """
    if qualifier is None:
        return (function_name,)
    return (f"{function_name}:{qualifier}", function_name)


def invoke_identifier(function_name: str, qualifier: str) -> str:
    """The identifier a durable execution's handler is invoked by:
    ``name`` for $LATEST, else ``name:qualifier``."""
    if qualifier == "$LATEST":
        return function_name
    return f"{function_name}:{qualifier}"


@dataclass(frozen=True)
class RegisteredFunction:
    """A function registered with the in-process runner."""

    handler: Callable[..., Any]
    is_durable: bool
    execution_timeout_seconds: int = DEFAULT_DURABLE_EXECUTION_TIMEOUT_SECONDS
    retention_period_days: int = DEFAULT_DURABLE_RETENTION_PERIOD_DAYS


class FunctionRegistry:
    """Name-to-handler registry for the in-process runner."""

    def __init__(self) -> None:
        self._functions: dict[str, RegisteredFunction] = {}

    def register(
        self,
        function_name: str,
        handler: Callable[..., Any],
        *,
        is_durable: bool,
        execution_timeout_seconds: int = DEFAULT_DURABLE_EXECUTION_TIMEOUT_SECONDS,
        retention_period_days: int = DEFAULT_DURABLE_RETENTION_PERIOD_DAYS,
    ) -> None:
        """Register ``handler`` under ``function_name``."""
        self._functions[function_name] = RegisteredFunction(
            handler=handler,
            is_durable=is_durable,
            execution_timeout_seconds=execution_timeout_seconds,
            retention_period_days=retention_period_days,
        )

    def get(self, function_name: str) -> RegisteredFunction | None:
        """Return the registration for ``function_name`` if present."""
        return self._functions.get(function_name)


@dataclass(frozen=True)
class FunctionConfig:
    """Durability configuration for a function.

    Mirrors the Lambda function configuration: a function is durable
    when it carries a ``DurableConfig``, whose ``ExecutionTimeout`` and
    ``RetentionPeriodInDays`` bound its executions. A function without
    one is a plain function.
    """

    is_durable: bool
    execution_timeout_seconds: int = DEFAULT_DURABLE_EXECUTION_TIMEOUT_SECONDS
    retention_period_days: int = DEFAULT_DURABLE_RETENTION_PERIOD_DAYS

    @classmethod
    def from_dict(cls, data: Any, name: str | None = None) -> FunctionConfig:
        """Build from one entry of the function configurations.

        ``{}`` or ``null`` is a plain function. ``{"DurableConfig": {...}}``
        is a durable function; fields the ``DurableConfig`` omits take
        the runner defaults. Any other shape raises ``ValueError`` naming
        ``name``. A malformed entry must not turn a durable function
        plain or fail with a bare traceback.
        """
        if data is None:
            return cls(is_durable=False)
        if not isinstance(data, dict):
            raise ValueError(
                _malformed(name, "the entry must be a JSON object or null")
            )
        durable_config: Any = data.get("DurableConfig")
        if durable_config is None:
            return cls(is_durable=False)
        if not isinstance(durable_config, dict):
            raise ValueError(_malformed(name, "DurableConfig must be a JSON object"))
        return cls(
            is_durable=True,
            execution_timeout_seconds=_positive_int(
                durable_config,
                "ExecutionTimeout",
                DEFAULT_DURABLE_EXECUTION_TIMEOUT_SECONDS,
                name,
            ),
            retention_period_days=_positive_int(
                durable_config,
                "RetentionPeriodInDays",
                DEFAULT_DURABLE_RETENTION_PERIOD_DAYS,
                name,
            ),
        )


def _malformed(name: str | None, detail: str) -> str:
    """Message for a malformed function configuration entry."""
    subject = (
        f"Function configuration for {name!r}" if name else "Function configuration"
    )
    return f"{subject}: {detail}."


def _positive_int(
    config: dict[str, Any], field: str, default: int, name: str | None
) -> int:
    """``config[field]`` as a positive integer, or ``default`` when absent."""
    value: Any = config.get(field, default)
    # bool is an int subclass; true/false are not durations.
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        msg = _malformed(name, f"DurableConfig.{field} must be a positive integer")
        raise ValueError(msg)
    return value


FILE_URL_PREFIX: Final[str] = "file://"


@dataclass(frozen=True)
class FunctionConfigs:
    """The functions the web runner may call, by name.

    Each key is a function name. Each value is that function's
    :class:`FunctionConfig`. Built from the ``--function-configs`` value
    with :meth:`from_value`, or from an already parsed mapping with
    :meth:`from_dict`.
    """

    by_name: Mapping[str, FunctionConfig]

    @classmethod
    def from_value(cls, value: str) -> FunctionConfigs:
        """Parse the ``--function-configs`` value.

        ``value`` is a JSON object mapping function names to entries in
        the shape :meth:`FunctionConfig.from_dict` reads, or
        ``file://<path>`` naming a file that holds one. Raises
        ``ValueError`` for malformed JSON or a non-object, and ``OSError``
        for an unreadable file.
        """
        text: str = value
        if value.startswith(FILE_URL_PREFIX):
            text = pathlib.Path(value[len(FILE_URL_PREFIX) :]).read_text(
                encoding="utf-8"
            )
        raw: Any = json.loads(text)
        if not isinstance(raw, dict):
            msg = "--function-configs must be a JSON object mapping function names to configurations."
            raise ValueError(msg)
        return cls.from_dict(raw)

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> FunctionConfigs:
        """Build from a parsed name-to-entry mapping; a malformed entry raises ``ValueError``."""
        return cls(
            {name: FunctionConfig.from_dict(entry, name) for name, entry in raw.items()}
        )

    def resolve(self, request: ChainedInvokeRequest) -> FunctionConfig | None:
        """The configuration for ``request``'s target, if any."""
        return self.lookup(request.function_name, request.qualifier)

    def lookup(
        self, function_name: str, qualifier: str | None
    ) -> FunctionConfig | None:
        """The configuration for a target, if any.

        The entry under the qualified identifier wins; otherwise the
        bare name's entry serves every qualifier.
        """
        for key in target_lookup_keys(function_name, qualifier):
            config: FunctionConfig | None = self.by_name.get(key)
            if config is not None:
                return config
        return None


# Raw results of one call. They record what the handler or Lambda
# returned. Each feature converts them with its own rule.


@dataclass(frozen=True)
class RawSucceeded:
    """The function returned ``body``."""

    body: bytes


@dataclass(frozen=True)
class RawFunctionError:
    """The function ran and failed. ``body`` is its error response."""

    body: bytes
    function_error: str


@dataclass(frozen=True)
class RawApiError:
    """The Invoke API returned an error."""

    status: int
    code: str | None
    message: str | None
    exception_type: str
    error_text: str


@dataclass(frozen=True)
class RawTimedOut:
    """The endpoint did not answer within the client's read timeout."""


@dataclass(frozen=True)
class RawTransportError:
    """The Invoke failed before Lambda answered."""

    exception_type: str
    message: str


RawCallResult = (
    RawSucceeded | RawFunctionError | RawApiError | RawTimedOut | RawTransportError
)


def _function_timeout_message(
    timeout_seconds: int, request_id: str, now: datetime
) -> str:
    """Lambda's message for a function that ran past its timeout."""
    stamp: str = now.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    return f"{stamp} {request_id} Task timed out after {timeout_seconds:.2f} seconds"


def _run_handler(
    handler: Callable[..., Any],
    payload: str | None,
    context: Any,
    *,
    timeout_seconds: int,
    clock: Clock,
    thread_name: str,
    logger: logging.Logger,
    label: str,
) -> RawSucceeded | RawFunctionError:
    """Run ``handler`` once in process, bounded by ``timeout_seconds``.

    The handler runs on its own thread so the bound can be enforced.
    Python cannot stop a thread, so a handler still running at the
    deadline keeps running and its result is discarded. The result is
    Lambda's function-timeout error.
    """
    recorded: list[RawSucceeded | RawFunctionError] = []

    def error_body(error: ErrorObject) -> bytes:
        # A Lambda function-error body that keeps every member of the error.
        return json.dumps(
            {
                "errorType": error.type,
                "errorMessage": error.message,
                "errorData": error.data,
                "stackTrace": error.stack_trace,
            }
        ).encode()

    def run() -> None:
        try:
            event: Any = json.loads(payload) if payload else None
            result: Any = handler(event, context)
            recorded.append(RawSucceeded(json.dumps(result).encode()))
        except Exception as err:  # noqa: BLE001  # the raw result carries the error
            logger.info("%s raised: %s", label, err)
            recorded.append(
                RawFunctionError(
                    error_body(ErrorObject.from_exception(err)), "Unhandled"
                )
            )

    thread = threading.Thread(target=run, name=thread_name, daemon=True)
    thread.start()
    thread.join(timeout_seconds)
    if thread.is_alive():
        logger.info("%s exceeded the invocation timeout", label)
        message: str = _function_timeout_message(
            timeout_seconds, str(getattr(context, "aws_request_id", "")), clock.now()
        )
        error = ErrorObject(
            message=message,
            type=FUNCTION_TIMEOUT_ERROR_TYPE,
            data=None,
            stack_trace=None,
        )
        return RawFunctionError(error_body(error), "Unhandled")
    return recorded[0]


def _invoke_lambda(
    client: Any,
    function_name: str,
    payload: str,
    tenant_id: str | None,
    *,
    logger: logging.Logger,
    label: str,
) -> RawCallResult:
    """Make one Lambda RequestResponse Invoke of ``function_name``.

    The body is returned undecoded, because each feature decodes it with
    its own rule.
    """
    try:
        kwargs: dict[str, Any] = {
            "FunctionName": function_name,
            "InvocationType": "RequestResponse",
            "Payload": payload,
        }
        if tenant_id is not None:
            kwargs["TenantId"] = tenant_id
        response: dict[str, Any] = client.invoke(**kwargs)
        # The response headers arrive when the function returns. The body
        # streams after them and can time out on its own.
        body: bytes = response["Payload"].read()
    except ReadTimeoutError:
        logger.info("%s of %s timed out", label, function_name)
        return RawTimedOut()
    except ClientError as err:
        logger.info("%s of %s failed to start: %s", label, function_name, err)
        api_error: dict[str, Any] = err.response.get("Error", {})
        return RawApiError(
            status=err.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0),
            code=api_error.get("Code"),
            message=api_error.get("Message"),
            exception_type=type(err).__name__,
            error_text=str(err),
        )
    except Exception as err:  # noqa: BLE001  # the raw result carries the error
        logger.info("%s of %s failed to start: %s", label, function_name, err)
        return RawTransportError(exception_type=type(err).__name__, message=str(err))
    if "FunctionError" in response:
        return RawFunctionError(body, response["FunctionError"])
    return RawSucceeded(body)
