"""Tests for the step_default_retry_strategy example."""

import pytest
from aws_durable_execution_sdk_python.execution import InvocationStatus
from aws_durable_execution_sdk_python.lambda_service import (
    OperationStatus,
    OperationType,
)

from src.step import step_default_retry_strategy
from test.conftest import deserialize_operation_payload


@pytest.mark.example
@pytest.mark.durable_execution(
    handler=step_default_retry_strategy.handler,
    lambda_function_name="step default retry strategy",
)
def test_step_default_retry_strategy(durable_runner):
    """The default disables retries, and the step's own strategy retries once."""
    with durable_runner:
        result = durable_runner.run(input="test", timeout=30)

    assert result.status is InvocationStatus.SUCCEEDED
    assert deserialize_operation_payload(result.result) == {
        "default_failure": "failed-without-retry",
        "attempts": 2,
    }
    steps = {
        op.name: op
        for op in result.operations
        if op.operation_type is OperationType.STEP
    }
    assert steps["no-retry-by-default"].status is OperationStatus.FAILED
    assert steps["no-retry-by-default"].attempt == 1
    assert steps["retry-override"].status is OperationStatus.SUCCEEDED
    assert steps["retry-override"].attempt == 2
