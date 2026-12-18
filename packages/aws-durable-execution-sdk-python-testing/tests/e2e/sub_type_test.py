"""Local checkpoint validation through the durable runner."""

from aws_durable_execution_sdk_python.config import StepConfig
from aws_durable_execution_sdk_python.context import DurableContext
from aws_durable_execution_sdk_python.execution import (
    InvocationStatus,
    durable_execution,
)

from aws_durable_execution_sdk_python_testing.runner import DurableFunctionTestRunner


def test_invalid_step_sub_type_fails_execution(monkeypatch):
    # Simulate a client predating SDK-side subtype validation.
    monkeypatch.setattr(
        "aws_durable_execution_sdk_python.config._validate_sub_type", lambda _: None
    )

    @durable_execution
    def handler(event, context: DurableContext):
        return context.step(
            lambda _: "done", config=StepConfig(sub_type="order charge")
        )

    with DurableFunctionTestRunner(handler=handler, execution_timeout=15) as runner:
        result = runner.run(input="{}")

    assert result.status is InvocationStatus.FAILED
    assert result.error is not None
    assert "checkpoint" in str(result.error).lower()
