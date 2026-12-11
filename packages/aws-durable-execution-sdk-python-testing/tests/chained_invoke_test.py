"""Tests of chained invoke outcomes and log lines.

The tests use only the public chained-invoke names in child_dispatcher.
"""

from __future__ import annotations

import datetime
import io
import json
import logging
import threading
from types import SimpleNamespace
from typing import Any

import pytest
from botocore.exceptions import ClientError, ReadTimeoutError  # type: ignore

from aws_durable_execution_sdk_python.exceptions import DurableOperationError
from aws_durable_execution_sdk_python.lambda_service import ErrorObject

from aws_durable_execution_sdk_python_testing.child_dispatcher import (
    ChainedInvokeRequest,
    ChildOutcome,
    FunctionRegistry,
    InProcessChildDispatcher,
    RunInvocation,
    invoke_function,
)

LOGGER_NAME = "aws_durable_execution_sdk_python_testing.child_dispatcher"
TIMEOUT = 5
NOW = datetime.datetime(2026, 1, 2, 3, 4, 5, 678000, tzinfo=datetime.UTC)

# The chained invoke payload limit and messages, written out so a change to the
# code under test cannot change the expectation with it.
MAX_PAYLOAD_BYTES = 1_048_576
OUTPUT_TOO_LARGE_MESSAGE = (
    "CHAINED_INVOKE output payload size must be less than or equal to 1048576 bytes."
)
UTF8_DECODING_MESSAGE = "CHAINED_INVOKE response could not be decoded as UTF-8."
TIMED_OUT_OUTCOME = ChildOutcome(
    error=ErrorObject(
        message=f"CHAINED_INVOKE timed out after {TIMEOUT} seconds.",
        type="ChainedInvoke.Timeout",
        data=None,
        stack_trace=None,
    ),
    timed_out=True,
)


class _FixedClock:
    def now(self) -> datetime.datetime:
        return NOW

    def arm(self, wake: datetime.datetime) -> float:  # noqa: ARG002
        return 0.0


def _context(request: Any = None) -> Any:  # noqa: ARG001
    return SimpleNamespace(aws_request_id="req-42")


def _request(payload: str | None) -> ChainedInvokeRequest:
    return ChainedInvokeRequest(
        parent_execution_arn="parent-arn",
        operation_id="op-1",
        function_name="target",
        tenant_id=None,
        payload=payload,
        account_id="123456789012",
    )


def _run_in_process(
    handler: Any, payload: str | None = '{"n": 1}', timeout: int = TIMEOUT
) -> ChildOutcome:
    registry = FunctionRegistry()
    registry.register("target", handler, is_durable=False)
    dispatcher = InProcessChildDispatcher(registry, _context, timeout, _FixedClock())
    dispatched = dispatcher.dispatch(_request(payload))
    assert isinstance(dispatched, RunInvocation)
    return dispatched.invocation()


def _records(caplog: pytest.LogCaptureFixture) -> list[logging.LogRecord]:
    return [r for r in caplog.records if r.name == LOGGER_NAME]


# region in process


def test_in_process_handler_that_returns():
    assert _run_in_process(lambda event, context: {"got": event}) == ChildOutcome(  # noqa: ARG005
        result='{"got": {"n": 1}}'
    )


def test_in_process_result_over_one_mib():
    outcome = _run_in_process(
        lambda event, context: "x" * MAX_PAYLOAD_BYTES  # noqa: ARG005
    )
    assert outcome == ChildOutcome(
        error=ErrorObject.from_message(OUTPUT_TOO_LARGE_MESSAGE)
    )


def test_in_process_handler_that_raises_a_plain_exception():
    def handler(event: Any, context: Any) -> Any:  # noqa: ARG001
        msg = "boom"
        raise ValueError(msg)

    assert _run_in_process(handler) == ChildOutcome(
        error=ErrorObject.from_exception(ValueError("boom"))
    )


def test_in_process_error_data_and_stack_trace_survive():
    err = DurableOperationError(
        message="typed", error_type="Custom", data='{"k": 1}', stack_trace=["a", "b"]
    )

    def handler(event: Any, context: Any) -> Any:  # noqa: ARG001
        raise err

    outcome = _run_in_process(handler)
    assert outcome.error is not None
    assert outcome.error.data == '{"k": 1}'
    assert outcome.error.stack_trace == ["a", "b"]
    assert outcome == ChildOutcome(error=ErrorObject.from_exception(err))


def test_in_process_unserializable_result():
    outcome = _run_in_process(lambda event, context: object())  # noqa: ARG005
    assert outcome.error is not None
    assert outcome.error.type == "TypeError"
    assert outcome.result is None


def test_in_process_unparseable_payload():
    outcome = _run_in_process(lambda event, context: event, payload="{not json")  # noqa: ARG005
    assert outcome.error is not None
    assert outcome.error.type == "json.decoder.JSONDecodeError"


def test_in_process_empty_payload_reaches_the_handler_as_none():
    seen: list[Any] = []

    def handler(event: Any, context: Any) -> Any:  # noqa: ARG001
        seen.append(event)
        return 1

    assert _run_in_process(handler, payload="") == ChildOutcome(result="1")
    assert _run_in_process(handler, payload=None) == ChildOutcome(result="1")
    assert seen == [None, None]


def test_in_process_handler_past_the_invocation_timeout():
    release = threading.Event()
    finished = threading.Event()

    def slow(event: Any, context: Any) -> Any:  # noqa: ARG001
        try:
            release.wait(5)
        finally:
            finished.set()
        return "late"

    try:
        outcome = _run_in_process(slow, timeout=1)
    finally:
        release.set()
    assert finished.wait(5)
    assert outcome == ChildOutcome(
        error=ErrorObject(
            message="2026-01-02T03:04:05.678Z req-42 Task timed out after 1.00 seconds",
            type="Sandbox.Timedout",
            data=None,
            stack_trace=None,
        )
    )


def test_in_process_handler_runs_on_the_chained_invoke_thread():
    names: list[str] = []

    def handler(event: Any, context: Any) -> Any:  # noqa: ARG001
        names.append(threading.current_thread().name)
        return None

    _run_in_process(handler)
    assert names == ["durable-chained-invoke-target"]


# endregion

# region at an endpoint


class _Client:
    def __init__(
        self,
        response: dict[str, Any] | None = None,
        error: Exception | None = None,
    ) -> None:
        self.response = response
        self.error = error
        self.calls: list[dict[str, Any]] = []

    def invoke(self, **kwargs: Any) -> dict[str, Any]:
        self.calls.append(kwargs)
        if self.error is not None:
            raise self.error
        assert self.response is not None
        return self.response


class _TimingOutBody:
    def read(self) -> bytes:
        raise ReadTimeoutError(endpoint_url="http://local")


def _response(body: bytes, function_error: str | None = None) -> dict[str, Any]:
    response: dict[str, Any] = {"StatusCode": 200, "Payload": io.BytesIO(body)}
    if function_error is not None:
        response["FunctionError"] = function_error
    return response


def _client_error(message: str | None) -> ClientError:
    error: dict[str, Any] = {"Code": "ResourceNotFoundException"}
    if message is not None:
        error["Message"] = message
    return ClientError(
        {"Error": error, "ResponseMetadata": {"HTTPStatusCode": 404}}, "Invoke"
    )


def test_endpoint_request_fields():
    client = _Client(response=_response(b'"ok"'))
    invoke_function(client, "target:prod", '{"a": 1}', None, TIMEOUT)
    invoke_function(client, "target", None, "tenant-1", TIMEOUT)
    assert client.calls == [
        {
            "FunctionName": "target:prod",
            "InvocationType": "RequestResponse",
            "Payload": '{"a": 1}',
        },
        {
            "FunctionName": "target",
            "InvocationType": "RequestResponse",
            "Payload": "{}",
            "TenantId": "tenant-1",
        },
    ]


def test_endpoint_success_body():
    client = _Client(response=_response(b'{"total": 5}'))
    assert invoke_function(client, "target", "{}", None, TIMEOUT) == ChildOutcome(
        result='{"total": 5}'
    )


def test_endpoint_empty_body_is_no_result():
    client = _Client(response=_response(b""))
    assert invoke_function(client, "target", "{}", None, TIMEOUT) == ChildOutcome()


def test_endpoint_body_over_one_mib():
    body = b'"' + b"x" * MAX_PAYLOAD_BYTES + b'"'
    client = _Client(response=_response(body))
    assert invoke_function(client, "target", "{}", None, TIMEOUT) == ChildOutcome(
        error=ErrorObject.from_message(OUTPUT_TOO_LARGE_MESSAGE)
    )


def test_endpoint_function_error_keeps_every_member():
    body = json.dumps(
        {
            "errorType": "Custom",
            "errorMessage": "bad",
            "errorData": "data",
            "stackTrace": ["l1"],
        }
    ).encode()
    client = _Client(response=_response(body, "Unhandled"))
    assert invoke_function(client, "target", "{}", None, TIMEOUT) == ChildOutcome(
        error=ErrorObject(message="bad", type="Custom", data="data", stack_trace=["l1"])
    )


def test_endpoint_unparseable_function_error_body():
    client = _Client(response=_response(b"not json", "Unhandled"))
    assert invoke_function(client, "target", "{}", None, TIMEOUT) == ChildOutcome(
        error=ErrorObject.from_message("not json")
    )


def test_endpoint_empty_function_error_body():
    client = _Client(response=_response(b"", "Unhandled"))
    assert invoke_function(client, "target", "{}", None, TIMEOUT) == ChildOutcome(
        error=ErrorObject.from_message("Chained invoke failed.")
    )


@pytest.mark.parametrize("function_error", [None, "Unhandled"])
def test_endpoint_non_utf8_body(function_error: str | None):
    client = _Client(response=_response(b"\xff\xfe", function_error))
    assert invoke_function(client, "target", "{}", None, TIMEOUT) == ChildOutcome(
        error=ErrorObject.from_message(UTF8_DECODING_MESSAGE)
    )


def test_endpoint_read_timeout_at_invoke():
    client = _Client(error=ReadTimeoutError(endpoint_url="http://local"))
    assert invoke_function(client, "target", "{}", None, TIMEOUT) == TIMED_OUT_OUTCOME


def test_endpoint_read_timeout_at_the_body_read():
    client = _Client(response={"StatusCode": 200, "Payload": _TimingOutBody()})
    assert invoke_function(client, "target", "{}", None, TIMEOUT) == TIMED_OUT_OUTCOME


def test_endpoint_client_error_with_message():
    client = _Client(error=_client_error("Function not found: target"))
    assert invoke_function(client, "target", "{}", None, TIMEOUT) == ChildOutcome(
        error=ErrorObject(
            message="Function not found: target",
            type="ResourceNotFoundException",
            data=None,
            stack_trace=None,
        )
    )


def test_endpoint_client_error_without_message():
    err = _client_error(None)
    client = _Client(error=err)
    assert invoke_function(client, "target", "{}", None, TIMEOUT) == ChildOutcome(
        error=ErrorObject(
            message=str(err),
            type="ResourceNotFoundException",
            data=None,
            stack_trace=None,
        )
    )


def test_endpoint_other_exception():
    client = _Client(error=ConnectionError("refused"))
    assert invoke_function(client, "target", "{}", None, TIMEOUT) == ChildOutcome(
        error=ErrorObject(
            message="Failed to invoke target: refused",
            type=None,
            data=None,
            stack_trace=None,
        )
    )


# endregion

# region log lines


def _single(caplog: pytest.LogCaptureFixture) -> logging.LogRecord:
    records = _records(caplog)
    assert len(records) == 1
    assert records[0].levelno == logging.INFO
    return records[0]


def test_log_endpoint_timed_out(caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.INFO, logger=LOGGER_NAME)
    invoke_function(
        _Client(error=ReadTimeoutError(endpoint_url="http://local")),
        "target",
        "{}",
        None,
        TIMEOUT,
    )
    assert _single(caplog).getMessage() == "Chained invoke of target timed out"


def test_log_endpoint_client_error(caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.INFO, logger=LOGGER_NAME)
    err = _client_error("nope")
    invoke_function(_Client(error=err), "target", "{}", None, TIMEOUT)
    assert (
        _single(caplog).getMessage()
        == f"Chained invoke of target failed to start: {err}"
    )


def test_log_endpoint_other_exception(caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.INFO, logger=LOGGER_NAME)
    invoke_function(
        _Client(error=ConnectionError("refused")), "target", "{}", None, TIMEOUT
    )
    assert (
        _single(caplog).getMessage()
        == "Chained invoke of target failed to start: refused"
    )


def test_log_in_process_raised(caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.INFO, logger=LOGGER_NAME)

    def handler(event: Any, context: Any) -> Any:  # noqa: ARG001
        msg = "boom"
        raise ValueError(msg)

    _run_in_process(handler)
    record = _single(caplog)
    assert record.getMessage() == "Chained invoke target raised: boom"
    assert record.threadName == "durable-chained-invoke-target"


def test_log_in_process_timeout(caplog: pytest.LogCaptureFixture):
    caplog.set_level(logging.INFO, logger=LOGGER_NAME)
    release = threading.Event()
    finished = threading.Event()

    def slow(event: Any, context: Any) -> Any:  # noqa: ARG001
        try:
            release.wait(5)
        finally:
            finished.set()

    try:
        _run_in_process(slow, timeout=1)
    finally:
        release.set()
    assert finished.wait(5)
    assert (
        _single(caplog).getMessage()
        == "Chained invoke target exceeded the invocation timeout"
    )


# endregion
