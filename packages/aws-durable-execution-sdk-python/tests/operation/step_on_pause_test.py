"""Unit tests for StepConfig.on_pause."""

from __future__ import annotations

from unittest.mock import Mock

import pytest

from aws_durable_execution_sdk_python.config import (
    Duration,
    StepConfig,
    StepPauseInfo,
    WaitForCallbackConfig,
)
from aws_durable_execution_sdk_python.exceptions import (
    StepError,
    SuspendExecution,
    TimedSuspendExecution,
)
from aws_durable_execution_sdk_python.identifier import OperationIdentifier
from aws_durable_execution_sdk_python.lambda_service import (
    Operation,
    OperationStatus,
    OperationSubType,
    OperationType,
    StepDetails,
)
from aws_durable_execution_sdk_python.logger import Logger
from aws_durable_execution_sdk_python.operation.callback import (
    wait_for_callback_handler,
)
from aws_durable_execution_sdk_python.operation.step import StepOperationExecutor
from aws_durable_execution_sdk_python.retries import RetryDecision
from aws_durable_execution_sdk_python.state import CheckpointedResult, ExecutionState


_OPERATION_ID = "b" * 64
_ERROR = RuntimeError("boom")


def _identifier(name: str | None = "charge") -> OperationIdentifier:
    return OperationIdentifier(
        _OPERATION_ID,
        OperationSubType.STEP,
        None,
        name,
        operation_type=OperationType.STEP,
    )


def _checkpoint(
    status: OperationStatus, previous_attempts: int = 0
) -> CheckpointedResult:
    return CheckpointedResult.create_from_operation(
        Operation(
            operation_id=_OPERATION_ID,
            operation_type=OperationType.STEP,
            sub_type=OperationSubType.STEP,
            name="charge",
            status=status,
            step_details=StepDetails(attempt=previous_attempts, result='"done"'),
        )
    )


def _state(checkpoint: CheckpointedResult) -> Mock:
    state = Mock(spec=ExecutionState)
    state.durable_execution_arn = "test_arn"
    state.get_checkpoint_result.return_value = checkpoint
    state.wrap_user_function.side_effect = lambda func, *_args: func
    state.pause_execution.return_value = True
    return state


def _logger() -> Mock:
    logger = Mock(spec=Logger)
    logger.with_log_info.return_value = logger
    return logger


def _pause(_error: Exception, _attempt: int) -> RetryDecision:
    return RetryDecision.retry(Duration.from_seconds(5), pause=True)


def _failing_step(_ctx: object) -> str:
    raise _ERROR


def _run(
    state: Mock,
    config: StepConfig,
    logger: Mock | None = None,
    identifier: OperationIdentifier | None = None,
) -> object:
    return StepOperationExecutor(
        func=_failing_step,
        config=config,
        state=state,
        operation_identifier=identifier or _identifier(),
        context_logger=logger or _logger(),
    ).process()


def test_on_pause_runs_with_info_after_successful_pause():
    """on_pause gets the ARN, step id, name, attempt and error after the pause."""
    state = _state(_checkpoint(OperationStatus.READY, previous_attempts=2))
    order = Mock()
    on_pause = Mock()
    order.attach_mock(state.pause_execution, "pause")
    order.attach_mock(on_pause, "on_pause")

    with pytest.raises(SuspendExecution) as exc_info:
        _run(state, StepConfig(retry_strategy=_pause, on_pause=on_pause))

    assert not isinstance(exc_info.value, TimedSuspendExecution)
    on_pause.assert_called_once_with(
        StepPauseInfo(
            durable_execution_arn="test_arn",
            step_id=_OPERATION_ID,
            step_name="charge",
            attempt=3,
            error=_ERROR,
        )
    )
    assert [c[0] for c in order.mock_calls] == ["pause", "on_pause"]


def test_pause_without_on_pause_logs_no_warning():
    """A successful pause without on_pause suspends untimed and logs nothing."""
    state = _state(_checkpoint(OperationStatus.READY))
    logger = _logger()

    with pytest.raises(SuspendExecution) as exc_info:
        _run(state, StepConfig(retry_strategy=_pause), logger)

    assert not isinstance(exc_info.value, TimedSuspendExecution)
    logger.warning.assert_not_called()


def test_on_pause_step_name_is_none_without_name():
    state = _state(CheckpointedResult.create_not_found())
    on_pause = Mock()

    with pytest.raises(SuspendExecution):
        _run(
            state,
            StepConfig(retry_strategy=_pause, on_pause=on_pause),
            identifier=_identifier(name=None),
        )

    assert on_pause.call_args.args[0].step_name is None


def test_on_pause_not_called_when_pause_fails():
    state = _state(_checkpoint(OperationStatus.READY))
    state.pause_execution.side_effect = RuntimeError("AccessDeniedException")
    on_pause = Mock()

    with pytest.raises(TimedSuspendExecution):
        _run(state, StepConfig(retry_strategy=_pause, on_pause=on_pause))

    on_pause.assert_not_called()


def test_on_pause_not_called_when_client_cannot_pause():
    state = _state(_checkpoint(OperationStatus.READY))
    state.pause_execution.return_value = False
    on_pause = Mock()

    with pytest.raises(TimedSuspendExecution):
        _run(state, StepConfig(retry_strategy=_pause, on_pause=on_pause))

    on_pause.assert_not_called()


def test_on_pause_not_called_without_pause():
    state = _state(_checkpoint(OperationStatus.READY))
    on_pause = Mock()

    def retry(_error: Exception, _attempt: int) -> RetryDecision:
        return RetryDecision.retry(Duration.from_seconds(5))

    with pytest.raises(TimedSuspendExecution):
        _run(state, StepConfig(retry_strategy=retry, on_pause=on_pause))

    state.pause_execution.assert_not_called()
    on_pause.assert_not_called()


def test_on_pause_not_called_when_should_retry_is_false():
    state = _state(_checkpoint(OperationStatus.READY))
    on_pause = Mock()

    def stop_and_pause(_error: Exception, _attempt: int) -> RetryDecision:
        return RetryDecision(should_retry=False, delay=Duration(), pause=True)

    with pytest.raises(StepError):
        _run(state, StepConfig(retry_strategy=stop_and_pause, on_pause=on_pause))

    on_pause.assert_not_called()


def test_on_pause_error_is_logged_and_execution_stays_paused():
    state = _state(_checkpoint(OperationStatus.READY))
    on_pause = Mock(side_effect=ValueError("queue down"))
    logger = _logger()

    with pytest.raises(SuspendExecution) as exc_info:
        _run(state, StepConfig(retry_strategy=_pause, on_pause=on_pause), logger)

    assert not isinstance(exc_info.value, TimedSuspendExecution)
    on_pause.assert_called_once()
    logger.warning.assert_called_once()
    warning_args = logger.warning.call_args.args
    message = warning_args[0] % warning_args[1:]
    assert "on_pause raised" in message
    assert "attempt 1 of step charge" in message
    assert "Error: ValueError: queue down" in message


def test_on_pause_error_warning_names_operation_id_without_name():
    state = _state(CheckpointedResult.create_not_found())
    on_pause = Mock(side_effect=ValueError("queue down"))
    logger = _logger()

    with pytest.raises(SuspendExecution):
        _run(
            state,
            StepConfig(retry_strategy=_pause, on_pause=on_pause),
            logger,
            identifier=_identifier(name=None),
        )

    warning_args = logger.warning.call_args.args
    message = warning_args[0] % warning_args[1:]
    assert f"attempt 1 of step {_OPERATION_ID}." in message


@pytest.mark.parametrize("status", [OperationStatus.PENDING, OperationStatus.SUCCEEDED])
def test_on_pause_not_called_on_replay(status: OperationStatus):
    """Replay of the paused step (pending retry, or done after resume) skips on_pause."""
    state = _state(_checkpoint(status, previous_attempts=1))
    on_pause = Mock()
    config = StepConfig(retry_strategy=_pause, on_pause=on_pause)

    if status is OperationStatus.PENDING:
        with pytest.raises(SuspendExecution):
            _run(state, config)
    else:
        assert _run(state, config) == "done"

    on_pause.assert_not_called()
    state.pause_execution.assert_not_called()


def test_wait_for_callback_passes_on_pause_to_submitter_step():
    context = Mock()
    on_pause = Mock()

    wait_for_callback_handler(
        context,
        Mock(),
        name="approve",
        config=WaitForCallbackConfig(retry_strategy=_pause, on_pause=on_pause),
    )

    step_config = context.step.call_args.kwargs["config"]
    assert step_config.on_pause is on_pause
    assert step_config.retry_strategy is _pause
