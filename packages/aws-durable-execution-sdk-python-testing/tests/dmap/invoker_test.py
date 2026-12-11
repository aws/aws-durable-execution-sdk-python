"""Tests of the distributed map function adapter and preflight."""

from __future__ import annotations

import ast
import datetime
import io
import json
import logging
import pathlib
import threading
from types import SimpleNamespace
from typing import Any

import pytest
from aws_durable_execution_sdk_python.lambda_service import ErrorObject
from botocore.exceptions import ReadTimeoutError  # type: ignore

from aws_durable_execution_sdk_python_testing.dmap import invoker as invoker_module
from aws_durable_execution_sdk_python_testing.dmap.activities import run_preflight
from aws_durable_execution_sdk_python_testing.dmap.invoker import (
    DistributedMapCallFunctionError,
    DistributedMapCallInfrastructureError,
    DistributedMapCallRejected,
    DistributedMapCallServiceError,
    DistributedMapCallSucceeded,
    EndpointDistributedMapFunctions,
    FunctionCall,
    InProcessDistributedMapFunctions,
    InvokeFailureCause,
    to_call_result,
)
from aws_durable_execution_sdk_python_testing.dmap.state import FunctionPreflight
from aws_durable_execution_sdk_python_testing.function_targets import (
    FunctionConfig,
    FunctionConfigs,
    FunctionRegistry,
    RawApiError,
    RawFunctionError,
    RawSucceeded,
    RawTimedOut,
    RawTransportError,
    parse_function_target,
)


LOGGER = "aws_durable_execution_sdk_python_testing.dmap.invoker"
NOW = datetime.datetime(2026, 1, 2, 3, 4, 5, 678000, tzinfo=datetime.UTC)


class _Clock:
    def now(self) -> datetime.datetime:
        return NOW

    def arm(self, wake: datetime.datetime) -> float:  # noqa: ARG002
        return 0.0


def _call(name: str = "fn", payload: str = '{"n": 1}') -> FunctionCall:
    return FunctionCall(
        target=parse_function_target(name),
        payload=payload,
        account_id="123456789012",
        region="us-west-2",
        parent_execution_arn="parent-arn",
    )


def _in_process(
    handler: Any, *, timeout: int = 5, name: str = "fn"
) -> InProcessDistributedMapFunctions:
    registry = FunctionRegistry()
    registry.register(name, handler, is_durable=False)
    return InProcessDistributedMapFunctions(
        registry,
        lambda call: SimpleNamespace(aws_request_id="req-9"),
        timeout,
        _Clock(),
    )


# region resolve


def test_in_process_resolve_finds_the_qualified_registration_first() -> None:
    registry = FunctionRegistry()
    registry.register("fn", lambda e, c: None, is_durable=False)
    registry.register(
        "fn:prod", lambda e, c: None, is_durable=True, execution_timeout_seconds=7
    )
    functions = InProcessDistributedMapFunctions(registry, lambda c: None, 5, _Clock())

    resolved = functions.resolve(parse_function_target("fn:prod"))

    assert resolved is not None
    assert resolved.config == FunctionConfig(
        is_durable=True, execution_timeout_seconds=7, retention_period_days=1
    )
    assert resolved.identity is registry.get("fn:prod")
    assert functions.resolve(parse_function_target("missing")) is None


def test_in_process_identity_changes_when_the_registration_is_replaced() -> None:
    registry = FunctionRegistry()
    registry.register("fn", lambda e, c: None, is_durable=False)
    functions = InProcessDistributedMapFunctions(registry, lambda c: None, 5, _Clock())
    first = functions.resolve(parse_function_target("fn"))
    registry.register("fn", lambda e, c: None, is_durable=False)
    second = functions.resolve(parse_function_target("fn"))

    assert first is not None and second is not None
    assert first.identity is not second.identity


def test_endpoint_resolve_uses_the_configuration_object_as_identity() -> None:
    configs = FunctionConfigs.from_dict({"fn": None, "fn:prod": {"DurableConfig": {}}})
    functions = EndpointDistributedMapFunctions(configs, lambda arn: None)

    first = functions.resolve(parse_function_target("fn:prod"))
    second = functions.resolve(parse_function_target("fn:prod"))

    assert first is not None and second is not None
    assert first.config.is_durable is True
    assert first.identity is first.config is configs.by_name["fn:prod"]
    assert first.identity is second.identity
    assert functions.resolve(parse_function_target("missing")) is None


# endregion

# region in-process call
# function_targets_test.py tests _run_handler's result, error, conversion and
# timeout rules. These tests check only what the adapter passes to it.


def test_in_process_call_passes_the_payload_context_and_thread() -> None:
    seen: list[tuple[str, str]] = []

    def handler(event: Any, context: Any) -> Any:
        seen.append((threading.current_thread().name, context.aws_request_id))
        return {"got": event}

    raw = _in_process(handler).call(_call())

    assert raw == RawSucceeded(b'{"got": {"n": 1}}')
    assert seen == [("durable-distributed-map-function", "req-9")]


def test_in_process_call_logs_with_the_distributed_map_logger_and_label(
    caplog: pytest.LogCaptureFixture,
) -> None:
    def handler(event: Any, context: Any) -> Any:
        msg = "boom"
        raise ValueError(msg)

    with caplog.at_level(logging.INFO, logger=LOGGER):
        _in_process(handler).call(_call())

    (record,) = [r for r in caplog.records if r.name == LOGGER]
    assert record.getMessage() == "Distributed map function raised: boom"


def test_in_process_call_passes_the_invocation_timeout() -> None:
    release = threading.Event()
    finished = threading.Event()

    def slow(event: Any, context: Any) -> Any:
        try:
            release.wait(5)
        finally:
            finished.set()

    try:
        raw = _in_process(slow, timeout=1).call(_call())
    finally:
        release.set()
    assert finished.wait(5)

    assert isinstance(raw, RawFunctionError)
    assert json.loads(raw.body)["errorMessage"] == (
        "2026-01-02T03:04:05.678Z req-9 Task timed out after 1.00 seconds"
    )


def test_in_process_call_runs_the_handler_registered_at_that_call() -> None:
    registry = FunctionRegistry()
    registry.register("fn", lambda e, c: "old", is_durable=False)
    functions = InProcessDistributedMapFunctions(
        registry, lambda c: SimpleNamespace(aws_request_id="r"), 5, _Clock()
    )
    assert functions.call(_call()) == RawSucceeded(b'"old"')

    registry.register("fn", lambda e, c: "new", is_durable=False)

    assert functions.call(_call()) == RawSucceeded(b'"new"')


def test_in_process_call_of_a_missing_function_is_lambdas_not_found_error() -> None:
    ran: list[str] = []
    functions = _in_process(lambda e, c: ran.append("ran"), name="fn")
    message = "Function not found: arn:aws:lambda:us-west-2:123456789012:function:gone"

    raw = functions.call(_call("gone"))

    assert raw == RawApiError(
        status=404,
        code="ResourceNotFoundException",
        message=message,
        exception_type="ResourceNotFoundException",
        error_text=message,
    )
    assert ran == []
    assert to_call_result(raw, "gone") == DistributedMapCallRejected(
        ErrorObject(
            message=message,
            type="ResourceNotFoundException",
            data=None,
            stack_trace=None,
        )
    )


def test_a_missing_function_keeps_the_region_account_and_qualifier_its_target_names() -> (
    None
):
    functions = _in_process(lambda e, c: None, name="fn")

    raw = functions.call(
        _call("arn:aws:lambda:eu-west-1:111122223333:function:gone:prod")
    )

    assert isinstance(raw, RawApiError)
    assert raw.message == (
        "Function not found: arn:aws:lambda:eu-west-1:111122223333:function:gone:prod"
    )


# endregion

# region endpoint call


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


def test_endpoint_call_sends_request_response_to_the_parents_client() -> None:
    client = _Client(response={"Payload": io.BytesIO(b"{}")})
    arns: list[str] = []

    def provider(arn: str) -> Any:
        arns.append(arn)
        return client

    functions = EndpointDistributedMapFunctions(FunctionConfigs({}), provider)
    raw = functions.call(_call("fn:$LATEST"))

    assert raw == RawSucceeded(b"{}")
    assert arns == ["parent-arn"]
    assert client.calls == [
        {
            "FunctionName": "fn:$LATEST",
            "InvocationType": "RequestResponse",
            "Payload": '{"n": 1}',
        }
    ]


def test_endpoint_call_lets_a_provider_exception_propagate() -> None:
    def provider(arn: str) -> Any:
        msg = "no endpoint"
        raise RuntimeError(msg)

    functions = EndpointDistributedMapFunctions(FunctionConfigs({}), provider)
    with pytest.raises(RuntimeError, match="no endpoint"):
        functions.call(_call())


@pytest.mark.parametrize(
    ("client", "expected"),
    [
        (_Client(error=ReadTimeoutError(endpoint_url="x")), RawTimedOut()),
        (
            _Client(error=ConnectionError("refused")),
            RawTransportError("ConnectionError", "refused"),
        ),
        (
            _Client(response={"Payload": io.BytesIO(b"e"), "FunctionError": "Handled"}),
            RawFunctionError(b"e", "Handled"),
        ),
    ],
    ids=["timeout", "transport", "function-error"],
)
def test_endpoint_call_returns_each_raw_variant(client: _Client, expected: Any) -> None:
    functions = EndpointDistributedMapFunctions(FunctionConfigs({}), lambda arn: client)

    assert functions.call(_call()) == expected


# endregion

# region to_call_result


def _api(status: int, code: str | None, message: str | None = "m") -> RawApiError:
    return RawApiError(status, code, message, "ClientError", "text")


def _infra(
    code: str, cause: InvokeFailureCause, message: str | None = None
) -> DistributedMapCallInfrastructureError:
    return DistributedMapCallInfrastructureError(
        ErrorObject(message=message, type=code, data=None, stack_trace=None), cause
    )


def _err(code: str, message: str | None = "m") -> ErrorObject:
    return ErrorObject(message=message, type=code, data=None, stack_trace=None)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (
            _api(400, "InvalidRequestContentException"),
            DistributedMapCallServiceError(_err("InvalidRequestContentException")),
        ),
        (
            _api(413, "RequestTooLargeException"),
            DistributedMapCallServiceError(_err("RequestTooLargeException")),
        ),
        (
            _api(502, "KMSDisabledException"),
            DistributedMapCallRejected(_err("KMSDisabledException")),
        ),
        (
            _api(502, "EC2ThrottledException"),
            _infra("EC2ThrottledException", InvokeFailureCause.CUSTOMER, "m"),
        ),
        (
            _api(502, "SubnetIPAddressLimitReachedException"),
            _infra(
                "SubnetIPAddressLimitReachedException", InvokeFailureCause.CUSTOMER, "m"
            ),
        ),
        (
            _api(502, "OtherException"),
            _infra("OtherException", InvokeFailureCause.SERVICE),
        ),
        (
            _api(500, "ServiceException"),
            _infra("ServiceException", InvokeFailureCause.SERVICE),
        ),
        (
            _api(503, "TooManyRequestsException"),
            _infra("TooManyRequestsException", InvokeFailureCause.SERVICE),
        ),
        (
            _api(429, "TooManyRequestsException"),
            _infra("TooManyRequestsException", InvokeFailureCause.CUSTOMER, "m"),
        ),
        (
            _api(400, "ThrottlingException"),
            _infra("ThrottlingException", InvokeFailureCause.CUSTOMER, "m"),
        ),
        (
            _api(409, "SnapStartNotReadyException"),
            _infra("SnapStartNotReadyException", InvokeFailureCause.CUSTOMER, "m"),
        ),
        (
            _api(404, "ResourceNotFoundException"),
            DistributedMapCallRejected(_err("ResourceNotFoundException")),
        ),
        (_api(302, "Moved"), _infra("Moved", InvokeFailureCause.SERVICE)),
        (_api(404, None), DistributedMapCallRejected(_err("ClientError"))),
        (RawTimedOut(), _infra("ReadTimeoutError", InvokeFailureCause.SERVICE)),
        (
            RawTransportError("ConnectionError", "refused"),
            _infra("ConnectionError", InvokeFailureCause.SERVICE),
        ),
        (RawSucceeded(b'{"a": 1}'), DistributedMapCallSucceeded('{"a": 1}')),
        (RawSucceeded(b""), DistributedMapCallSucceeded(None)),
        (RawSucceeded(b"\xff"), DistributedMapCallSucceeded("\ufffd")),
    ],
)
def test_to_call_result_classifies_as_lambda_invoker(raw: Any, expected: Any) -> None:
    assert to_call_result(raw, "fn") == expected


def test_a_rejected_call_without_a_message_keeps_none() -> None:
    assert to_call_result(_api(404, "ResourceNotFoundException", None), "fn") == (
        DistributedMapCallRejected(_err("ResourceNotFoundException", None))
    )


@pytest.mark.parametrize(
    "raw",
    [
        RawSucceeded(b"x" * 6_291_557),
        RawFunctionError(b"x" * 6_291_557, "Unhandled"),
    ],
)
def test_an_oversized_body_is_lambdas_response_size_error(raw: Any) -> None:
    result = to_call_result(raw, "fn")

    assert isinstance(result, DistributedMapCallFunctionError)
    assert result.error.type == "Function.ResponseSizeTooLarge"
    assert result.error.message == (
        "Response payload size exceeded maximum allowed payload size (6291556 bytes)."
    )
    assert to_call_result(RawSucceeded(b"x" * 6_291_556), "fn") == (
        DistributedMapCallSucceeded("x" * 6_291_556)
    )


@pytest.mark.parametrize(
    ("body", "expected"),
    [
        (b"", ErrorObject(message=None, type="Unhandled", data=None, stack_trace=None)),
        (
            b"not json",
            ErrorObject(
                message="not json", type="Unhandled", data=None, stack_trace=None
            ),
        ),
        (
            b"null",
            ErrorObject(message="null", type="Unhandled", data=None, stack_trace=None),
        ),
        (
            b'"text"',
            ErrorObject(
                message='"text"', type="Unhandled", data=None, stack_trace=None
            ),
        ),
        (
            b"[1]",
            ErrorObject(message="[1]", type="Unhandled", data=None, stack_trace=None),
        ),
        (
            b'{"errorType": "E", "errorMessage": "m", "errorData": "d", "stackTrace": ["a", "b"]}',
            ErrorObject(message="m", type="E", data="d", stack_trace=["a", "b"]),
        ),
        (
            b'{"errorType": 1, "errorMessage": 2, "errorData": {}, "stackTrace": ["a", 3]}',
            ErrorObject(message=None, type="Unhandled", data=None, stack_trace=None),
        ),
        (
            b'{"errorType": ""}',
            ErrorObject(message=None, type="", data=None, stack_trace=None),
        ),
        (
            b"[" * 100_000,
            ErrorObject(
                message="[" * 100_000, type="Unhandled", data=None, stack_trace=None
            ),
        ),
        (
            b'{"errorType": "E"} trailing',
            ErrorObject(message=None, type="E", data=None, stack_trace=None),
        ),
        (
            b'{"errorType": "E", "x": NaN}',
            ErrorObject(
                message='{"errorType": "E", "x": NaN}',
                type="Unhandled",
                data=None,
                stack_trace=None,
            ),
        ),
    ],
    ids=[
        "empty",
        "not-json",
        "null",
        "string",
        "array",
        "object",
        "wrong-types",
        "empty-error-type",
        "too-deep",
        "trailing-text",
        "nan",
    ],
)
def test_function_error_body_rule(body: bytes, expected: ErrorObject) -> None:
    assert to_call_result(RawFunctionError(body, "Unhandled"), "fn") == (
        DistributedMapCallFunctionError(expected)
    )


def test_invoker_module_imports_no_child_dispatcher_name() -> None:
    tree = ast.parse(pathlib.Path(invoker_module.__file__).read_text())
    imports = [
        ast.unparse(node)
        for node in tree.body
        if isinstance(node, ast.Import | ast.ImportFrom)
    ]
    assert imports
    assert all("child_dispatcher" not in statement for statement in imports)


# endregion

# region preflight


class _Functions:
    def __init__(self, configs: dict[str, FunctionConfig]) -> None:
        self.configs = configs
        self.calls: list[str] = []

    def resolve(self, target: Any) -> Any:
        self.calls.append(target.name)
        config = self.configs.get(target.name)
        return (
            None if config is None else SimpleNamespace(config=config, identity=config)
        )


NOT_FOUND = "ResourceNotFoundException"


@pytest.mark.parametrize(
    ("name", "expected", "error"),
    [
        ("plain", FunctionPreflight.READY, None),
        ("durable", FunctionPreflight.DURABLE, None),
        (
            "missing",
            FunctionPreflight.NOT_INVOCABLE,
            ErrorObject(
                message="Function not found: "
                "arn:aws:lambda:us-west-2:123456789012:function:missing",
                type=NOT_FOUND,
                data=None,
                stack_trace=None,
            ),
        ),
        (
            "missing:prod",
            FunctionPreflight.NOT_INVOCABLE,
            ErrorObject(
                message="Function not found: "
                "arn:aws:lambda:us-west-2:123456789012:function:missing:prod",
                type=NOT_FOUND,
                data=None,
                stack_trace=None,
            ),
        ),
    ],
)
def test_preflight_classifies_the_processor(
    name: str, expected: FunctionPreflight, error: ErrorObject | None
) -> None:
    functions = _Functions(
        {
            "plain": FunctionConfig(is_durable=False),
            "durable": FunctionConfig(is_durable=True),
        }
    )

    result = run_preflight("p", functions, name, None, "123456789012", "us-west-2")  # type: ignore[arg-type]

    assert result.processor is expected
    assert result.processor_error == error


def test_preflight_of_an_unparseable_name_raises() -> None:
    with pytest.raises(ValueError):
        run_preflight("p", _Functions({}), "not a function name!", None, "1", "r")  # type: ignore[arg-type]


def test_preflight_without_an_adapter_is_not_invocable() -> None:
    result = run_preflight("p", None, "plain", "reader", "123456789012", "us-west-2")

    assert result.processor is FunctionPreflight.NOT_INVOCABLE
    assert result.reader is FunctionPreflight.NOT_INVOCABLE
    assert result.resolved_processor is None
    assert result.processor_error is not None
    assert result.processor_error.message == (
        "Function not found: arn:aws:lambda:us-west-2:123456789012:function:plain"
    )
    assert result.reader_error is not None
    assert result.reader_error.message == (
        "Function not found: arn:aws:lambda:us-west-2:123456789012:function:reader"
    )


def test_preflight_resolves_each_function_once_and_returns_the_processor() -> None:
    plain = FunctionConfig(is_durable=False)
    functions = _Functions({"plain": plain, "reader": plain})

    result = run_preflight("p", functions, "plain", "reader", "1", "r")  # type: ignore[arg-type]

    assert functions.calls == ["plain", "reader"]
    assert result.resolved_processor is not None
    assert result.resolved_processor.config is plain
    assert result.reader is FunctionPreflight.READY
    assert result.reader_error is None


def test_preflight_returns_no_resolution_for_an_uninvocable_processor() -> None:
    result = run_preflight("p", _Functions({}), "missing", None, "1", "r")  # type: ignore[arg-type]

    assert result.resolved_processor is None
    assert result.reader is None
    assert result.reader_error is None


# endregion
