"""Tests for the step_with_on_pause example.

The local runner pauses the execution when the step asks it to, and the SDK
then calls on_pause. The test replaces the SQS and Lambda clients with mocks
and resumes the execution like the queue consumer would.
"""

import json
import threading
import time
from unittest.mock import Mock

import pytest
from aws_durable_execution_sdk_python_testing.runner import (
    DurableFunctionTestRunner,
)

from aws_durable_execution_sdk_python.execution import InvocationStatus
from src.step import step_with_on_pause
from test.conftest import deserialize_operation_payload


def _count_events(runner: DurableFunctionTestRunner, arn: str, event_type: str) -> int:
    return sum(
        1
        for event in runner.get_execution_history(arn).events
        if event.event_type == event_type
    )


def _wait_for_event(
    runner: DurableFunctionTestRunner, arn: str, event_type: str
) -> None:
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline and _count_events(runner, arn, event_type) == 0:
        threading.Event().wait(0.01)
    assert _count_events(runner, arn, event_type) >= 1


def _wait_for_message(sqs: Mock) -> None:
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline and not sqs.send_message.called:
        threading.Event().wait(0.01)
    assert sqs.send_message.called


def test_step_with_on_pause_sends_arn_then_resumes(monkeypatch: pytest.MonkeyPatch):
    """on_pause sends the ARN once, and resuming with it finishes the execution."""
    sqs = Mock()
    lambda_client = Mock()
    clients = {"sqs": sqs, "lambda": lambda_client}
    monkeypatch.setattr(step_with_on_pause.boto3, "client", clients.__getitem__)
    monkeypatch.setenv("PAUSED_QUEUE_URL", "https://sqs.example/paused")

    with DurableFunctionTestRunner(
        handler=step_with_on_pause.handler, execution_timeout=30
    ) as runner:
        arn = runner.run_async(input="{}")

        _wait_for_message(sqs)
        kwargs = sqs.send_message.call_args.kwargs
        assert kwargs["QueueUrl"] == "https://sqs.example/paused"
        message = json.loads(kwargs["MessageBody"])
        assert message == {
            "durableExecutionArn": arn,
            "stepName": "call_partner_api",
            "attempt": 1,
            "error": "Partner API unavailable on attempt 1",
        }

        # Paused: the first invocation ends, and attempt 2 does not start
        # until the execution is resumed.
        _wait_for_event(runner, arn, "InvocationCompleted")
        assert _count_events(runner, arn, "StepFailed") == 1
        assert _count_events(runner, arn, "ExecutionSucceeded") == 0

        step_with_on_pause.resume_handler(
            {"Records": [{"body": kwargs["MessageBody"]}]}, None
        )
        lambda_client.resume_durable_execution.assert_called_once_with(
            DurableExecutionArn=arn
        )
        runner.resume_execution(arn)
        result = runner.wait_for_result(arn)

    assert result.status is InvocationStatus.SUCCEEDED
    assert deserialize_operation_payload(result.result) == "Partner API answered"
    assert result.get_step("call_partner_api").attempt == 2
    # The replay after resume does not call on_pause again.
    sqs.send_message.assert_called_once()
