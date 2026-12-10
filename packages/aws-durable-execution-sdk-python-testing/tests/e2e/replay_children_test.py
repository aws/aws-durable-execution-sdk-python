"""End-to-end coverage for replaying child contexts after suspension."""

import json
from io import BytesIO
from typing import Any
from unittest.mock import Mock

import pytest

from aws_durable_execution_sdk_python.config import Duration
from aws_durable_execution_sdk_python.constants import CHECKPOINT_SIZE_LIMIT_BYTES
from aws_durable_execution_sdk_python.context import (
    DurableContext,
    durable_with_child_context,
)
from aws_durable_execution_sdk_python.execution import (
    DurableExecutionInvocationInput,
    DurableExecutionInvocationInputWithClient,
    InvocationStatus,
    durable_execution,
)

from aws_durable_execution_sdk_python_testing.invoker import (
    LambdaInvoker,
    create_test_lambda_context,
)
from aws_durable_execution_sdk_python_testing.runner import DurableFunctionTestRunner


@pytest.mark.parametrize(
    "serialized_invocation", [False, True], ids=["in-process", "lambda-wire"]
)
def test_public_child_context_replays_large_result_after_wait(
    serialized_invocation: bool,
) -> None:
    payload = "x" * CHECKPOINT_SIZE_LIMIT_BYTES
    child_calls = 0
    small_child_calls = 0

    @durable_with_child_context
    def small_child(context: DurableContext) -> str:
        nonlocal small_child_calls
        small_child_calls += 1
        return "small"

    @durable_with_child_context
    def child(context: DurableContext) -> str:
        nonlocal child_calls
        child_calls += 1
        return payload

    @durable_execution
    def workflow(_event: object, context: DurableContext) -> int:
        assert context.run_in_child_context(small_child()) == "small"
        result = context.run_in_child_context(child())
        context.wait(Duration.from_seconds(1))
        return len(result)

    with DurableFunctionTestRunner(handler=workflow, execution_timeout=10) as runner:
        wire_inputs: list[dict[str, Any]] = []
        if serialized_invocation:

            def invoke(**kwargs: Any) -> dict[str, Any]:
                event = json.loads(kwargs["Payload"])
                wire_inputs.append(event)
                parsed = DurableExecutionInvocationInput.from_json_dict(event)
                injected = DurableExecutionInvocationInputWithClient.from_durable_execution_invocation_input(
                    parsed, runner._service_client
                )
                output = workflow(injected, create_test_lambda_context())
                return {
                    "StatusCode": 200,
                    "Payload": BytesIO(json.dumps(output).encode()),
                    "ResponseMetadata": {"HTTPHeaders": {}},
                }

            client = Mock()
            client.invoke.side_effect = invoke
            runner._executor._invoker = LambdaInvoker(client)
        result = runner.run(input=None)

    assert result.status is InvocationStatus.SUCCEEDED
    assert result.result == json.dumps(len(payload))
    assert child_calls == 2
    assert small_child_calls == 1
    if serialized_invocation:
        assert any(
            op.get("ContextDetails", {}).get("ReplayChildren") is True
            for event in wire_inputs
            for op in event["InitialExecutionState"]["Operations"]
        )
        assert any(
            op.get("ContextDetails", {}).get("ReplayChildren") is False
            for event in wire_inputs
            for op in event["InitialExecutionState"]["Operations"]
        )
