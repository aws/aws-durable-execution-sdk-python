"""ReplayChildren lifecycle and wire representation of the local service."""

import json
from dataclasses import replace
from datetime import UTC, datetime
from io import BytesIO
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest
from aws_durable_execution_sdk_python.execution import (
    DurableExecutionInvocationInput,
    InitialExecutionState,
)
from aws_durable_execution_sdk_python.lambda_service import (
    ContextOptions,
    Operation,
    OperationAction,
    OperationType,
    OperationUpdate,
)

from aws_durable_execution_sdk_python_testing.checkpoint.processors.context import (
    ContextProcessor,
)
from aws_durable_execution_sdk_python_testing.execution import Execution
from aws_durable_execution_sdk_python_testing.invoker import (
    LambdaInvoker,
)
from aws_durable_execution_sdk_python_testing.model import (
    CheckpointUpdatedExecutionState,
    GetDurableExecutionStateResponse,
    StartDurableExecutionInput,
)
from aws_durable_execution_sdk_python_testing.observer import ExecutionNotifier
from aws_durable_execution_sdk_python_testing.stores.filesystem import (
    FileSystemExecutionStore,
)
from aws_durable_execution_sdk_python_testing.stores.memory import (
    InMemoryExecutionStore,
)


NOW = datetime(2026, 1, 1, tzinfo=UTC)


def _process(action: OperationAction, options: ContextOptions | None) -> Operation:
    update = OperationUpdate(
        operation_id="ctx",
        operation_type=OperationType.CONTEXT,
        action=action,
        payload="p",
        context_options=options,
    )
    return ContextProcessor().process(update, None, ExecutionNotifier(), "arn", NOW)


def _context_details(wire: dict[str, Any]) -> dict[str, Any]:
    return wire["Operations"][0]["ContextDetails"]


@pytest.mark.parametrize("action", [OperationAction.SUCCEED, OperationAction.FAIL])
@pytest.mark.parametrize(
    ("options", "expected"),
    [
        (None, False),
        (ContextOptions(), False),
        (ContextOptions(replay_children=False), False),
        (ContextOptions(replay_children=True), True),
    ],
)
def test_replay_children_is_recorded_only_by_closing_update(
    action: OperationAction, options: ContextOptions | None, expected: bool
) -> None:
    operation = _process(action, options)

    assert operation.context_details is not None
    assert operation.context_details.replay_children is expected


def test_start_does_not_retain_replay_children() -> None:
    operation = _process(OperationAction.START, ContextOptions(replay_children=True))

    assert operation.context_details is not None
    assert operation.context_details.replay_children is False


@pytest.mark.parametrize("retained", [True, False])
def test_state_and_checkpoint_responses_send_explicit_boolean_when_completed(
    retained: bool,
) -> None:
    operation = _process(
        OperationAction.SUCCEED, ContextOptions(replay_children=retained)
    )

    for response in (
        GetDurableExecutionStateResponse(operations=[operation]),
        CheckpointUpdatedExecutionState(operations=[operation]),
    ):
        assert _context_details(response.to_dict())["ReplayChildren"] is retained


def test_started_context_omits_replay_children_in_state_and_checkpoint() -> None:
    started = _process(OperationAction.START, ContextOptions(replay_children=True))

    state = GetDurableExecutionStateResponse(operations=[started]).to_dict()
    checkpoint = CheckpointUpdatedExecutionState(operations=[started]).to_dict()

    assert "ReplayChildren" not in _context_details(state)
    assert "ReplayChildren" not in _context_details(checkpoint)


@pytest.mark.parametrize("use_filesystem", [False, True], ids=["memory", "filesystem"])
def test_replay_children_survives_execution_store_round_trip(
    tmp_path: Path, use_filesystem: bool
) -> None:
    execution = Execution.new(
        StartDurableExecutionInput(
            account_id="123456789012",
            function_name="test-function",
            function_qualifier="$LATEST",
            execution_name="test-execution",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
        )
    )
    execution.operations.extend(
        [
            _process(OperationAction.START, ContextOptions(replay_children=True)),
            replace(_process(OperationAction.SUCCEED, None), operation_id="closed"),
            replace(
                _process(OperationAction.SUCCEED, ContextOptions(replay_children=True)),
                operation_id="retained",
            ),
        ]
    )
    store = (
        FileSystemExecutionStore.create(tmp_path)
        if use_filesystem
        else InMemoryExecutionStore()
    )
    store.save(execution)
    if use_filesystem:
        store = FileSystemExecutionStore.create(tmp_path)
    loaded = store.load(execution.durable_execution_arn)

    for operation, expected in zip(
        loaded.operations, (False, False, True), strict=True
    ):
        assert operation.context_details is not None
        assert operation.context_details.replay_children is expected

    response = GetDurableExecutionStateResponse(operations=loaded.operations).to_dict()
    started, closed, retained = response["Operations"]
    assert "ReplayChildren" not in started["ContextDetails"]
    assert closed["ContextDetails"]["ReplayChildren"] is False
    assert retained["ContextDetails"]["ReplayChildren"] is True


def test_lambda_invoker_sends_replay_children_in_request_payload() -> None:
    started = _process(OperationAction.START, ContextOptions(replay_children=True))
    closed = replace(_process(OperationAction.SUCCEED, None), operation_id="closed")
    retained = replace(
        _process(OperationAction.SUCCEED, ContextOptions(replay_children=True)),
        operation_id="retained",
    )
    step = Operation.from_dict(
        {"Id": "s", "Type": "STEP", "Status": "STARTED", "StepDetails": {"Attempt": 1}}
    )
    original = closed.to_dict()
    invocation = DurableExecutionInvocationInput(
        durable_execution_arn="arn",
        checkpoint_token="t",
        initial_execution_state=InitialExecutionState(
            operations=[started, closed, retained, step], next_marker=""
        ),
    )
    client = Mock()
    client.invoke.return_value = {
        "StatusCode": 200,
        "Payload": BytesIO(b'{"Status": "SUCCEEDED"}'),
        "ResponseMetadata": {"HTTPHeaders": {}},
    }

    LambdaInvoker(client).invoke("child", invocation)

    client.invoke.assert_called_once()
    payload = json.loads(client.invoke.call_args.kwargs["Payload"])
    operations = payload["InitialExecutionState"]["Operations"]
    assert "ReplayChildren" not in operations[0]["ContextDetails"]
    assert operations[1]["ContextDetails"]["ReplayChildren"] is False
    assert operations[2]["ContextDetails"]["ReplayChildren"] is True
    assert operations[3] == json.loads(json.dumps(step.to_json_dict()))
    assert closed.to_dict() == original
