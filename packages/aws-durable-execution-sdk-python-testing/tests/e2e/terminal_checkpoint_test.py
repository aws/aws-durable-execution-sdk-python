"""Terminal checkpoints finish the local invocation without replay."""

import pytest
from aws_durable_execution_sdk_python.execution import (
    InvocationStatus,
    durable_execution,
)

from aws_durable_execution_sdk_python_testing.runner import DurableFunctionTestRunner


@pytest.mark.parametrize("succeed", [True, False])
def test_checkpointed_handler_output_finishes_once(monkeypatch, succeed):
    monkeypatch.setattr(
        "aws_durable_execution_sdk_python.execution.LAMBDA_RESPONSE_SIZE_LIMIT", 10
    )
    calls = []
    payload = "larger than the response limit"

    @durable_execution
    def handler(event, context):
        calls.append(event)
        if succeed:
            return payload
        raise ValueError(payload)

    with DurableFunctionTestRunner(handler=handler, execution_timeout=15) as runner:
        result = runner.run(input="{}")

    assert len(calls) == 1
    if succeed:
        assert result.status is InvocationStatus.SUCCEEDED
        assert result.result == f'"{payload}"'
    else:
        assert result.status is InvocationStatus.FAILED
        assert result.error.message == payload
