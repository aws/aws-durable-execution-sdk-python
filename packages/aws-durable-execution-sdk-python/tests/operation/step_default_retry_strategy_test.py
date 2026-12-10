"""default_retry_strategy through DurableContext.step and the step executor."""

from __future__ import annotations

from typing import Any
from unittest.mock import Mock

import pytest

from aws_durable_execution_sdk_python.config import (
    Duration,
    StepConfig,
    StepSemantics,
    WaitForCallbackConfig,
)
from aws_durable_execution_sdk_python.context import DurableContext, ExecutionContext
from aws_durable_execution_sdk_python.exceptions import (
    StepError,
    TimedSuspendExecution,
)
from aws_durable_execution_sdk_python.lambda_service import (
    Operation,
    OperationAction,
    OperationStatus,
    OperationSubType,
    OperationType,
    StepDetails,
)
from aws_durable_execution_sdk_python.operation.callback import (
    wait_for_callback_handler,
)
from aws_durable_execution_sdk_python.retries import RetryDecision, RetryPresets
from aws_durable_execution_sdk_python.state import CheckpointedResult, ExecutionState


def _state(
    default_retry_strategy: Any,
    checkpoint: CheckpointedResult | None = None,
) -> Mock:
    state = Mock(spec=ExecutionState)
    state.durable_execution_arn = "test_arn"
    state.default_step_semantics = StepSemantics.AT_LEAST_ONCE
    state.default_retry_strategy = default_retry_strategy
    state.get_checkpoint_result.return_value = (
        checkpoint or CheckpointedResult.create_not_found()
    )
    state.is_operation_updated_since_last_invocation.return_value = False
    state.wrap_user_function.side_effect = lambda func, *_args: func
    state.pause_execution.return_value = False
    return state


def _context(state: Mock) -> DurableContext:
    return DurableContext(
        state=state,
        execution_context=ExecutionContext(durable_execution_arn="test_arn"),
    )


def _actions(state: Mock) -> list[OperationAction]:
    return [
        call.kwargs["operation_update"].action
        for call in state.create_checkpoint.call_args_list
    ]


def _boom(_step_context: Any) -> str:
    msg = "boom"
    raise RuntimeError(msg)


def test_default_strategy_is_used_for_a_failed_step():
    strategy = Mock(return_value=RetryDecision.no_retry())
    state = _state(strategy)

    with pytest.raises(StepError):
        _context(state).step(_boom, name="s")

    strategy.assert_called_once()
    assert isinstance(strategy.call_args.args[0], RuntimeError)
    assert strategy.call_args.args[1] == 1
    assert _actions(state) == [OperationAction.START, OperationAction.FAIL]


def test_step_strategy_wins_over_the_default():
    default = Mock(return_value=RetryDecision.retry(Duration.from_seconds(5)))
    own = Mock(return_value=RetryDecision.no_retry())
    state = _state(default)

    with pytest.raises(StepError):
        _context(state).step(_boom, name="s", config=StepConfig(retry_strategy=own))

    own.assert_called_once()
    default.assert_not_called()
    assert _actions(state) == [OperationAction.START, OperationAction.FAIL]


def test_without_a_default_the_sdk_retry_default_applies():
    state = _state(None)

    with pytest.raises(TimedSuspendExecution):
        _context(state).step(_boom, name="s")

    assert _actions(state) == [OperationAction.START, OperationAction.RETRY]


def test_default_strategy_is_used_for_an_interrupted_at_most_once_step():
    """A STARTED AT_MOST_ONCE checkpoint is an interrupted attempt."""
    strategy = Mock(return_value=RetryDecision.no_retry())
    started = CheckpointedResult.create_from_operation(
        Operation(
            operation_id="x",
            operation_type=OperationType.STEP,
            sub_type=OperationSubType.STEP,
            name="s",
            status=OperationStatus.STARTED,
            step_details=StepDetails(attempt=0),
        )
    )
    state = _state(strategy, started)
    body = Mock()

    with pytest.raises(StepError) as exc_info:
        _context(state).step(
            body,
            name="s",
            config=StepConfig(step_semantics=StepSemantics.AT_MOST_ONCE),
        )

    body.assert_not_called()
    strategy.assert_called_once()
    assert type(strategy.call_args.args[0]).__name__ == "StepInterruptedError"
    assert strategy.call_args.args[1] == 1
    assert _actions(state) == [OperationAction.FAIL]
    assert exc_info.value.error_type.endswith("StepInterruptedError")


def test_default_strategy_reaches_the_callback_submitter_step():
    """wait_for_callback builds its step config without a strategy."""
    strategy = Mock(return_value=RetryDecision.no_retry())
    context = Mock()
    context.create_callback.return_value = Mock(callback_id="cb")

    wait_for_callback_handler(
        context, lambda _id, _ctx: None, "n", WaitForCallbackConfig()
    )

    step_config = context.step.call_args.kwargs["config"]
    assert step_config.retry_strategy is None
    # The context resolves None to the execution default.
    state = _state(strategy)
    with pytest.raises(StepError):
        _context(state).step(_boom, name="n submitter", config=step_config)
    strategy.assert_called_once()


def test_sdk_default_preset_is_not_replaced_when_strategy_is_none():
    assert callable(RetryPresets.default())
