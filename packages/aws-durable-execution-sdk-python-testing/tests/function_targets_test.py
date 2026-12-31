"""Tests of function_targets and the names child_dispatcher re-exports."""

from __future__ import annotations

import ast
import datetime
import inspect
import io
import json
import logging
import pathlib
import subprocess
import sys
import threading
from types import SimpleNamespace
from typing import Any

import pytest
from aws_durable_execution_sdk_python.exceptions import DurableOperationError
from botocore.exceptions import ClientError, ReadTimeoutError  # type: ignore

from aws_durable_execution_sdk_python_testing import child_dispatcher, function_targets
from aws_durable_execution_sdk_python_testing.child_dispatcher import (
    ChainedInvokeRequest,
    ChildOutcome,
    FunctionRegistry,
    InProcessChildDispatcher,
    RunInvocation,
)
from aws_durable_execution_sdk_python_testing.function_targets import (
    RawApiError,
    RawFunctionError,
    RawSucceeded,
    RawTimedOut,
    RawTransportError,
    _invoke_lambda,
    _run_handler,
)


NOW = datetime.datetime(2026, 1, 2, 3, 4, 5, 678000, tzinfo=datetime.UTC)
LOGGER = logging.getLogger("test.function_targets")

# Every public child_dispatcher name, that is, every name without a leading
# underscore. Each name must import from child_dispatcher.
CHILD_DISPATCHER_PUBLIC_NAMES = [
    "Any", "CHAINED_INVOKE_DIFFERENT_ACCOUNT_MESSAGE", "CHAINED_INVOKE_DIFFERENT_REGION_MESSAGE",
    "CHAINED_INVOKE_INPUT_TOO_LARGE_MESSAGE", "CHAINED_INVOKE_OUTPUT_TOO_LARGE_MESSAGE",
    "CHAINED_INVOKE_TIMEOUT_ERROR_TYPE", "CHAINED_INVOKE_UTF8_DECODING_MESSAGE",
    "CHILD_EXECUTION_OUTPUT_TOO_LARGE_MESSAGE", "ChainedInvokeRequest", "ChildDispatcher",
    "ChildOutcome", "ClientError", "DEFAULT_CHILD_EXECUTION_TIMEOUT_SECONDS",
    "DEFAULT_CHILD_RETENTION_PERIOD_DAYS", "DispatchResult", "EndpointChildDispatcher",
    "ErrorObject", "FILE_URL_PREFIX", "FUNCTION_NOT_FOUND_ERROR_TYPE",
    "FUNCTION_TIMEOUT_ERROR_TYPE", "Final", "FunctionConfig", "FunctionConfigs",
    "FunctionRegistry", "FunctionTarget", "INVALID_FUNCTION_ARN_MESSAGE_FORMAT",
    "INVALID_TENANT_ID_MESSAGE", "InProcessChildDispatcher", "KnownOutcome",
    "MAX_CHAINED_INVOKE_PAYLOAD_BYTES", "MAX_FUNCTION_NAME_LENGTH", "MAX_TENANT_ID_LENGTH",
    "Protocol", "ReadTimeoutError", "RegisteredFunction", "RunInvocation", "StartChild",
    "StartDurableExecutionInput", "TYPE_CHECKING", "UnconfiguredChildDispatcher",
    "annotations", "chained_invoke_timeout_error", "chained_invoke_timeout_message",
    "dataclass", "failed_to_start", "function_not_found", "function_timeout_outcome",
    "invoke_function", "invoke_identifier", "is_valid_tenant_id", "json", "logger",
    "logging", "parse_function_target", "pathlib", "payload_size_bytes", "re",
    "result_outcome", "target_lookup_keys", "threading", "timed_out_outcome", "uuid",
]  # fmt: skip

REEXPORTED_NAMES = [
    "FunctionTarget", "parse_function_target", "target_lookup_keys", "invoke_identifier",
    "FunctionConfig", "FunctionConfigs", "RegisteredFunction", "FunctionRegistry",
    "payload_size_bytes", "FUNCTION_TIMEOUT_ERROR_TYPE", "MAX_FUNCTION_NAME_LENGTH",
    "INVALID_FUNCTION_ARN_MESSAGE_FORMAT", "_FUNCTION_NAME_PATTERN", "FILE_URL_PREFIX",
    "_malformed", "_positive_int",
]  # fmt: skip


class _Clock:
    def now(self) -> datetime.datetime:
        return NOW

    def arm(self, wake: datetime.datetime) -> float:  # noqa: ARG002
        return 0.0


def _run(
    handler: Any, payload: str | None = '{"n": 1}', timeout: int = 5, label: str = "L"
) -> Any:
    return _run_handler(
        handler,
        payload,
        SimpleNamespace(aws_request_id="req-1"),
        timeout_seconds=timeout,
        clock=_Clock(),
        thread_name="test-thread",
        logger=LOGGER,
        label=label,
    )


# region _run_handler


def test_run_handler_returns_the_serialized_result() -> None:
    assert _run(lambda e, c: {"x": e}) == RawSucceeded(b'{"x": {"n": 1}}')


def test_run_handler_raise_keeps_every_error_member() -> None:
    err = DurableOperationError(
        message="m", error_type="T", data="d", stack_trace=["s1"]
    )

    def handler(event: Any, context: Any) -> Any:
        raise err

    raw = _run(handler)

    assert isinstance(raw, RawFunctionError)
    assert raw.function_error == "Unhandled"
    assert json.loads(raw.body) == {
        "errorType": "aws_durable_execution_sdk_python.exceptions.DurableOperationError",
        "errorMessage": "m",
        "errorData": "d",
        "stackTrace": ["s1"],
    }


@pytest.mark.parametrize(
    ("handler", "payload", "error_type"),
    [
        (lambda e, c: object(), "{}", "TypeError"),
        (lambda e, c: e, "{oops", "json.decoder.JSONDecodeError"),
    ],
    ids=["unserializable", "unparseable"],
)
def test_run_handler_conversion_failures_are_function_errors(
    handler: Any, payload: str, error_type: str
) -> None:
    raw = _run(handler, payload)

    assert isinstance(raw, RawFunctionError)
    assert set(json.loads(raw.body)) == {
        "errorType",
        "errorMessage",
        "errorData",
        "stackTrace",
    }
    assert json.loads(raw.body)["errorType"] == error_type


def test_run_handler_timeout_uses_the_clock_and_the_request_id(
    caplog: pytest.LogCaptureFixture,
) -> None:
    release = threading.Event()
    finished = threading.Event()

    def slow(event: Any, context: Any) -> Any:
        try:
            release.wait(5)
        finally:
            finished.set()

    with caplog.at_level(logging.INFO, logger=LOGGER.name):
        try:
            raw = _run(slow, timeout=1, label="Label")
        finally:
            release.set()
    assert finished.wait(5)

    assert isinstance(raw, RawFunctionError)
    assert json.loads(raw.body) == {
        "errorType": "Sandbox.Timedout",
        "errorMessage": "2026-01-02T03:04:05.678Z req-1 Task timed out after 1.00 seconds",
        "errorData": None,
        "stackTrace": None,
    }
    assert [r.getMessage() for r in caplog.records if r.name == LOGGER.name] == [
        "Label exceeded the invocation timeout"
    ]


def test_run_handler_uses_the_callers_thread_name_logger_and_label(
    caplog: pytest.LogCaptureFixture,
) -> None:
    names: list[str] = []

    def handler(event: Any, context: Any) -> Any:
        names.append(threading.current_thread().name)
        msg = "bad"
        raise ValueError(msg)

    with caplog.at_level(logging.INFO, logger=LOGGER.name):
        _run(handler, label="Label")

    assert names == ["test-thread"]
    (record,) = [r for r in caplog.records if r.name == LOGGER.name]
    assert record.getMessage() == "Label raised: bad"
    assert record.threadName == "test-thread"


# endregion

# region _invoke_lambda


class _Client:
    def __init__(self, response: Any = None, error: Exception | None = None) -> None:
        self.response = response
        self.error = error
        self.calls: list[dict[str, Any]] = []

    def invoke(self, **kwargs: Any) -> Any:
        self.calls.append(kwargs)
        if self.error is not None:
            raise self.error
        return self.response


class _TimingOutBody:
    def read(self) -> bytes:
        raise ReadTimeoutError(endpoint_url="x")


def _invoke(client: _Client, tenant_id: str | None = None) -> Any:
    return _invoke_lambda(client, "fn:v1", "{}", tenant_id, logger=LOGGER, label="Call")


def test_invoke_lambda_request_fields() -> None:
    client = _Client(response={"Payload": io.BytesIO(b"")})
    _invoke(client)
    _invoke(client, tenant_id="t-1")

    assert client.calls == [
        {"FunctionName": "fn:v1", "InvocationType": "RequestResponse", "Payload": "{}"},
        {
            "FunctionName": "fn:v1",
            "InvocationType": "RequestResponse",
            "Payload": "{}",
            "TenantId": "t-1",
        },
    ]


def test_invoke_lambda_timeouts(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.INFO, logger=LOGGER.name):
        at_invoke = _invoke(_Client(error=ReadTimeoutError(endpoint_url="x")))
        at_read = _invoke(_Client(response={"Payload": _TimingOutBody()}))

    assert at_invoke == at_read == RawTimedOut()
    assert [r.getMessage() for r in caplog.records if r.name == LOGGER.name] == [
        "Call of fn:v1 timed out"
    ] * 2


def test_invoke_lambda_api_error_keeps_every_field() -> None:
    err = ClientError(
        {
            "Error": {"Code": "ResourceNotFoundException", "Message": "nope"},
            "ResponseMetadata": {"HTTPStatusCode": 404},
        },
        "Invoke",
    )

    assert _invoke(_Client(error=err)) == RawApiError(
        status=404,
        code="ResourceNotFoundException",
        message="nope",
        exception_type="ClientError",
        error_text=str(err),
    )


def test_invoke_lambda_transport_error(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.INFO, logger=LOGGER.name):
        raw = _invoke(_Client(error=ConnectionError("refused")))

    assert raw == RawTransportError(exception_type="ConnectionError", message="refused")
    assert [r.getMessage() for r in caplog.records if r.name == LOGGER.name] == [
        "Call of fn:v1 failed to start: refused"
    ]


def test_invoke_lambda_leaves_the_body_undecoded() -> None:
    assert _invoke(_Client(response={"Payload": io.BytesIO(b"\xff")})) == RawSucceeded(
        b"\xff"
    )
    assert _invoke(
        _Client(response={"Payload": io.BytesIO(b"\xfe"), "FunctionError": "Unhandled"})
    ) == RawFunctionError(b"\xfe", "Unhandled")


# endregion

# region Names child_dispatcher re-exports


@pytest.mark.parametrize("name", REEXPORTED_NAMES)
def test_reexported_names_are_the_same_objects(name: str) -> None:
    assert getattr(child_dispatcher, name) is getattr(function_targets, name)


def test_default_aliases_keep_their_values() -> None:
    assert (
        child_dispatcher.DEFAULT_CHILD_EXECUTION_TIMEOUT_SECONDS
        == function_targets.DEFAULT_DURABLE_EXECUTION_TIMEOUT_SECONDS
        == 120
    )
    assert (
        child_dispatcher.DEFAULT_CHILD_RETENTION_PERIOD_DAYS
        == function_targets.DEFAULT_DURABLE_RETENTION_PERIOD_DAYS
        == 1
    )


def _runtime_imports(tree: ast.Module) -> list[ast.stmt]:
    found: list[ast.stmt] = []

    def visit(nodes: list[ast.stmt]) -> None:
        for node in nodes:
            if (
                isinstance(node, ast.If)
                and getattr(node.test, "id", None) == "TYPE_CHECKING"
            ):
                continue
            if isinstance(node, (ast.Import, ast.ImportFrom)):
                found.append(node)
            for field in ("body", "orelse", "handlers", "finalbody"):
                visit(getattr(node, field, []) or [])

    visit(tree.body)
    return found


def test_function_targets_imports_no_package_module_at_run_time() -> None:
    tree = ast.parse(pathlib.Path(function_targets.__file__).read_text())
    for node in _runtime_imports(tree):
        if isinstance(node, ast.ImportFrom):
            assert node.level == 0
            assert not (node.module or "").startswith(
                "aws_durable_execution_sdk_python_testing"
            )
        elif isinstance(node, ast.Import):
            assert not any(
                a.name.startswith("aws_durable_execution_sdk_python_testing")
                for a in node.names
            )


def test_the_modules_import_in_a_fresh_interpreter() -> None:
    code = (
        "import aws_durable_execution_sdk_python_testing\n"
        "import aws_durable_execution_sdk_python_testing.function_targets\n"
        "import aws_durable_execution_sdk_python_testing.child_dispatcher\n"
    )
    subprocess.run([sys.executable, "-c", code], check=True, timeout=60)


@pytest.mark.parametrize("name", CHILD_DISPATCHER_PUBLIC_NAMES)
def test_every_public_child_dispatcher_name_imports_from_child_dispatcher(
    name: str,
) -> None:
    assert name in dir(child_dispatcher)
    namespace: dict[str, Any] = {}
    exec(  # noqa: S102
        f"from aws_durable_execution_sdk_python_testing.child_dispatcher import {name}",
        namespace,
    )
    assert name in namespace


@pytest.mark.parametrize(
    "name",
    [
        "DEFAULT_DURABLE_EXECUTION_TIMEOUT_SECONDS",
        "DEFAULT_DURABLE_RETENTION_PERIOD_DAYS",
        "RawApiError",
        "RawFunctionError",
        "RawSucceeded",
        "RawTimedOut",
        "RawTransportError",
    ],
)
def test_function_targets_internal_names_are_not_public_in_child_dispatcher(
    name: str,
) -> None:
    assert name not in dir(child_dispatcher)


def test_function_configs_resolve_keeps_its_signature() -> None:
    assert str(inspect.signature(function_targets.FunctionConfigs.resolve)) == (
        "(self, request: 'ChainedInvokeRequest') -> 'FunctionConfig | None'"
    )


def test_chained_invoke_request_builds_positionally() -> None:
    # The positional field order is parent ARN, operation id, function name, tenant
    # id, payload, account id, trace fields and qualifier.
    request = ChainedInvokeRequest(
        "parent-arn", "op-1", "target", None, '{"n": 2}', "123456789012", None, None
    )
    registry = FunctionRegistry()
    registry.register("target", lambda event, context: event["n"] * 2, is_durable=False)
    dispatcher = InProcessChildDispatcher(
        registry, lambda r: SimpleNamespace(aws_request_id="r"), 5, _Clock()
    )

    dispatched = dispatcher.dispatch(request)

    assert isinstance(dispatched, RunInvocation)
    assert dispatched.invocation() == ChildOutcome(result="4")


# endregion
