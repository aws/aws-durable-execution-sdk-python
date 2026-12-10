"""Handler-level default_retry_strategy through the local test runner.

The default reaches steps in the root context, child contexts, map items,
parallel branches, and the submitter step of wait_for_callback. A step's own
retry_strategy wins.
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from aws_durable_execution_sdk_python import DurableContext, durable_execution
from aws_durable_execution_sdk_python.config import (
    Duration,
    StepConfig,
)
from aws_durable_execution_sdk_python.exceptions import (
    CallbackSubmitterError,
    StepError,
)
from aws_durable_execution_sdk_python.execution import InvocationStatus
from aws_durable_execution_sdk_python.lambda_service import (
    OperationStatus,
    OperationType,
)
from aws_durable_execution_sdk_python.retries import (
    RetryDecision,
    RetryPresets,
)
from aws_durable_execution_sdk_python_testing.runner import DurableFunctionTestRunner


def _raise_step_error(_step_context: Any) -> None:
    msg = "step failed"
    raise RuntimeError(msg)


def _fail_once(step_context: Any) -> str:
    # The durable attempt number survives replay. A local counter does not.
    if step_context.attempt == 1:
        msg = "try again"
        raise RuntimeError(msg)
    return "ok"


def _catch_step_error(context: DurableContext, name: str) -> str:
    try:
        context.step(_raise_step_error, name=name)
    except StepError:
        return name
    msg = f"{name} did not fail"
    raise AssertionError(msg)


def _retry_once(error: Exception, attempt: int) -> RetryDecision:
    if attempt < 2:  # noqa: PLR2004
        return RetryDecision.retry(Duration.from_seconds(1))
    return RetryDecision.no_retry()


@durable_execution(default_retry_strategy=RetryPresets.none())
def _all_contexts_handler(_event: Any, context: DurableContext) -> dict[str, Any]:
    return {
        "root": _catch_step_error(context, "root"),
        "child": context.run_in_child_context(
            lambda child: _catch_step_error(child, "child"), name="child-context"
        ),
        "map": context.map(
            ["a", "b"],
            lambda item_context, item, _index, _items: _catch_step_error(
                item_context, f"map-{item}"
            ),
            name="map",
        ).get_results(),
        "parallel": context.parallel(
            [
                lambda branch: _catch_step_error(branch, "parallel-0"),
                lambda branch: _catch_step_error(branch, "parallel-1"),
            ],
            name="parallel",
        ).get_results(),
    }


@durable_execution(default_retry_strategy=RetryPresets.none())
def _override_handler(_event: Any, context: DurableContext) -> str:
    return context.step(
        _fail_once,
        name="override",
        config=StepConfig(retry_strategy=_retry_once),
    )


@durable_execution(default_retry_strategy=RetryPresets.none())
def _submitter_handler(_event: Any, context: DurableContext) -> str:
    def submitter(_callback_id: str, _context: Any) -> None:
        msg = "submitter failed"
        raise RuntimeError(msg)

    try:
        context.wait_for_callback(submitter, name="callback")
    except CallbackSubmitterError:
        return "caught"
    msg = "the submitter did not fail"
    raise AssertionError(msg)


def _run(handler: Any) -> Any:
    with DurableFunctionTestRunner(handler=handler) as runner:
        return runner.run(input="{}", execution_timeout=30)


def _steps(result: Any) -> dict[str | None, Any]:
    return {
        operation.name: operation
        for operation in result.get_all_operations()
        if operation.operation_type is OperationType.STEP
    }


def test_default_retry_strategy_reaches_every_context() -> None:
    result = _run(_all_contexts_handler)

    assert result.status is InvocationStatus.SUCCEEDED
    assert json.loads(result.result) == {
        "root": "root",
        "child": "child",
        "map": ["map-a", "map-b"],
        "parallel": ["parallel-0", "parallel-1"],
    }
    steps = _steps(result)
    assert set(steps) == {
        "root",
        "child",
        "map-a",
        "map-b",
        "parallel-0",
        "parallel-1",
    }
    for step in steps.values():
        assert step.status is OperationStatus.FAILED
        assert step.attempt == 1


def test_step_retry_strategy_wins_over_the_handler_default() -> None:
    result = _run(_override_handler)

    assert result.status is InvocationStatus.SUCCEEDED
    assert json.loads(result.result) == "ok"
    [step] = _steps(result).values()
    assert step.status is OperationStatus.SUCCEEDED
    assert step.attempt == 2  # noqa: PLR2004


def test_default_retry_strategy_applies_to_the_callback_submitter() -> None:
    result = _run(_submitter_handler)

    assert result.status is InvocationStatus.SUCCEEDED
    assert json.loads(result.result) == "caught"
    [submitter] = _steps(result).values()
    assert submitter.status is OperationStatus.FAILED
    assert submitter.attempt == 1


@pytest.mark.parametrize("strategy", [None, RetryPresets.default()])
def test_unconfigured_steps_keep_the_sdk_default(strategy: Any) -> None:
    """No handler default means the existing SDK default is used."""

    @durable_execution(default_retry_strategy=strategy)
    def handler(_event: Any, context: DurableContext) -> str:
        return context.step(_fail_once, name="default")

    result = _run(handler)

    assert result.status is InvocationStatus.SUCCEEDED
    assert json.loads(result.result) == "ok"
    [step] = _steps(result).values()
    assert step.attempt == 2  # noqa: PLR2004
