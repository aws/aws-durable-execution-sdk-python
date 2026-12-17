"""Tests for the internal explicit-ID operation path."""

from __future__ import annotations

import hashlib
import json
import logging
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from unittest.mock import Mock, patch

import pytest

from aws_durable_execution_sdk_python.config import (
    ChildConfig,
    Duration,
    MapConfig,
    NestingType,
    ParallelConfig,
    StepConfig,
    WaitForCallbackConfig,
)
from aws_durable_execution_sdk_python.context import (
    DurableContext,
    ExecutionContext,
)
from aws_durable_execution_sdk_python.exceptions import (
    NonDeterministicExecutionError,
)
from aws_durable_execution_sdk_python.execution import durable_execution
from aws_durable_execution_sdk_python.identifier import OperationIdNamespace
from aws_durable_execution_sdk_python.lambda_service import (
    ErrorObject,
    Operation,
    OperationStatus,
    OperationSubType,
    OperationType,
    StepDetails,
)
from aws_durable_execution_sdk_python.plugin import (
    DurableInstrumentationPlugin,
    InvocationStartInfo,
    OperationChangeInfo,
    OperationEndInfo,
    OperationStartInfo,
    PluginExecutor,
)
from aws_durable_execution_sdk_python.state import ExecutionState, ReplayStatus
from aws_durable_execution_sdk_python.waits import (
    WaitForConditionConfig,
    WaitForConditionDecision,
)
from aws_durable_execution_sdk_python_testing.runner import (
    DurableFunctionTestRunner,
)
from tests.serdes_test import CustomDictSerDes, PermanentDeserializeSerDes
from tests.test_helpers import plugin_factory


def _hashed(logical_id: str) -> str:
    return hashlib.blake2b(logical_id.encode()).hexdigest()[:64]


def _child_id(container_id: str, step: int) -> str:
    return OperationIdNamespace(container_id).create_id_for_step(step)


def _by_name(result: Any, name: str) -> Any:
    return next(op for op in result.get_all_operations() if op.name == name)


def _by_id(result: Any, operation_id: str) -> Any:
    return next(
        op for op in result.get_all_operations() if op.operation_id == operation_id
    )


def _context_with_operation(
    operation: Operation, replay_status: ReplayStatus = ReplayStatus.REPLAY
) -> DurableContext:
    state = ExecutionState(
        durable_execution_arn="arn",
        initial_checkpoint_token="token",  # noqa: S106
        operations={operation.operation_id: operation},
        service_client=Mock(),
        plugin_executor=PluginExecutor(plugins=None),
    )
    return DurableContext(
        state=state,
        execution_context=ExecutionContext(durable_execution_arn="arn"),
        replay_status=replay_status,
    )


def test_step_runs_under_explicit_id_and_replays_without_body() -> None:
    body_calls: list[str] = []

    def step_body(_step_context: Any) -> str:
        body_calls.append("step")
        return "step-result"

    def handler(_event: Any, context: DurableContext) -> str:
        result = context._step_with_explicit_id(  # noqa: SLF001
            "dag-node-step", step_body, name="step"
        )
        context.wait(Duration.from_seconds(1), name="tail")
        return result

    with DurableFunctionTestRunner(handler=durable_execution(handler)) as runner:
        result = runner.run(input="{}")

    assert result.status.value == "SUCCEEDED"
    assert json.loads(result.result or "") == "step-result"
    assert body_calls == ["step"]

    step = _by_name(result, "step")
    assert step.operation_id == _hashed("dag-node-step")
    assert step.operation_type is OperationType.STEP
    assert step.parent_id is None

    # The explicit-id step does not consume a counter id.
    tail = _by_name(result, "tail")
    assert tail.operation_id == _hashed("1")


def test_wait_runs_under_explicit_id() -> None:
    def handler(_event: Any, context: DurableContext) -> str:
        context._wait_with_explicit_id(  # noqa: SLF001
            "dag-node-wait", Duration.from_seconds(1), name="wait"
        )
        return "done"

    with DurableFunctionTestRunner(handler=durable_execution(handler)) as runner:
        result = runner.run(input="{}")

    assert result.status.value == "SUCCEEDED"
    wait = _by_name(result, "wait")
    assert wait.operation_id == _hashed("dag-node-wait")
    assert wait.operation_type is OperationType.WAIT
    assert wait.sub_type == OperationSubType.WAIT
    assert wait.status is OperationStatus.SUCCEEDED


def test_invoke_runs_under_explicit_id_and_replays_without_invoking_again() -> None:
    invocations: list[dict[str, int]] = []

    def target(event: dict[str, int], _context: Any) -> dict[str, int]:
        invocations.append(event)
        return event

    def handler(_event: Any, context: DurableContext) -> dict[str, int]:
        result: dict[str, int] = context._invoke_with_explicit_id(  # noqa: SLF001
            "dag-node-invoke", "echo", {"value": 1}, name="invoke"
        )
        context.wait(Duration.from_seconds(1), name="tail")
        return result

    with DurableFunctionTestRunner(handler=durable_execution(handler)) as runner:
        runner.register_function("echo", target)
        result = runner.run(input="{}")

    assert result.status.value == "SUCCEEDED"
    assert json.loads(result.result or "") == {"value": 1}
    assert invocations == [{"value": 1}]

    invoke = _by_name(result, "invoke")
    assert invoke.operation_id == _hashed("dag-node-invoke")
    assert invoke.operation_type is OperationType.CHAINED_INVOKE
    assert invoke.sub_type == OperationSubType.CHAINED_INVOKE


def test_wait_for_condition_runs_under_explicit_id_and_replays_without_check() -> None:
    checks: list[int] = []

    def check(state: int, _check_context: Any) -> int:
        checks.append(state)
        return state + 1

    def handler(_event: Any, context: DurableContext) -> int:
        result = context._wait_for_condition_with_explicit_id(  # noqa: SLF001
            "dag-node-condition",
            check,
            WaitForConditionConfig(
                wait_strategy=lambda _state, _attempt: (
                    WaitForConditionDecision.stop_polling()
                ),
                initial_state=0,
            ),
            name="condition",
        )
        context.wait(Duration.from_seconds(1), name="tail")
        return result

    with DurableFunctionTestRunner(handler=durable_execution(handler)) as runner:
        result = runner.run(input="{}")

    assert result.status.value == "SUCCEEDED"
    assert json.loads(result.result or "") == 1
    assert checks == [0]

    condition = _by_name(result, "condition")
    assert condition.operation_id == _hashed("dag-node-condition")
    assert condition.operation_type is OperationType.STEP
    assert condition.sub_type == OperationSubType.WAIT_FOR_CONDITION


def test_child_context_runs_under_explicit_id_and_replays_without_body() -> None:
    body_calls: list[str] = []

    def child(child_context: DurableContext) -> str:
        body_calls.append("child")
        return child_context.step(lambda _step_context: "inner", name="inner")

    def handler(_event: Any, context: DurableContext) -> str:
        result = context._run_in_child_context_with_explicit_id(  # noqa: SLF001
            "dag-node-child", child, name="child"
        )
        context.wait(Duration.from_seconds(1), name="tail")
        return result

    with DurableFunctionTestRunner(handler=durable_execution(handler)) as runner:
        result = runner.run(input="{}")

    assert result.status.value == "SUCCEEDED"
    assert json.loads(result.result or "") == "inner"
    assert body_calls == ["child"]

    child_operation = _by_name(result, "child")
    assert child_operation.operation_id == _hashed("dag-node-child")
    assert child_operation.operation_type is OperationType.CONTEXT
    assert child_operation.sub_type == OperationSubType.RUN_IN_CHILD_CONTEXT
    assert child_operation.parent_id is None

    inner = _by_name(result, "inner")
    assert inner.operation_id == _child_id(child_operation.operation_id, 1)
    assert inner.parent_id == child_operation.operation_id


def test_map_container_uses_explicit_id_and_items_keep_counter_ids() -> None:
    item_calls: list[int] = []

    def map_func(
        child_context: DurableContext,
        item: int,
        index: int,
        _items: Any,
    ) -> int:
        item_calls.append(index)
        return child_context.step(lambda _step_context: item * 10, name=f"item-{index}")

    def handler(_event: Any, context: DurableContext) -> str:
        context._map_with_explicit_id(  # noqa: SLF001
            "dag-node-map", [1, 2], map_func, name="map"
        )
        context.wait(Duration.from_seconds(1), name="tail")
        return "done"

    with DurableFunctionTestRunner(handler=durable_execution(handler)) as runner:
        result = runner.run(input="{}")

    assert result.status.value == "SUCCEEDED"
    assert sorted(item_calls) == [0, 1]

    container = _by_name(result, "map")
    assert container.operation_id == _hashed("dag-node-map")
    assert container.sub_type == OperationSubType.MAP
    assert container.parent_id is None

    for index in (0, 1):
        iteration = _by_name(result, f"map-item-{index}")
        assert iteration.operation_id == _child_id(container.operation_id, index)
        assert iteration.parent_id == container.operation_id
        step = _by_name(result, f"item-{index}")
        assert step.parent_id == iteration.operation_id

    tail = _by_name(result, "tail")
    assert tail.operation_id == _hashed("1")


def test_parallel_container_uses_explicit_id_and_branches_keep_counter_ids() -> None:
    branch_calls: list[str] = []

    def branch_a(child_context: DurableContext) -> str:
        branch_calls.append("a")
        return child_context.step(lambda _step_context: "a", name="a-step")

    def branch_b(child_context: DurableContext) -> str:
        branch_calls.append("b")
        return child_context.step(lambda _step_context: "b", name="b-step")

    def handler(_event: Any, context: DurableContext) -> str:
        context._parallel_with_explicit_id(  # noqa: SLF001
            "dag-node-parallel", [branch_a, branch_b], name="parallel"
        )
        context.wait(Duration.from_seconds(1), name="tail")
        return "done"

    with DurableFunctionTestRunner(handler=durable_execution(handler)) as runner:
        result = runner.run(input="{}")

    assert result.status.value == "SUCCEEDED"
    assert sorted(branch_calls) == ["a", "b"]

    container = _by_name(result, "parallel")
    assert container.operation_id == _hashed("dag-node-parallel")
    assert container.sub_type == OperationSubType.PARALLEL
    assert container.parent_id is None

    for index in (0, 1):
        branch = _by_name(result, f"parallel-branch-{index}")
        assert branch.operation_id == _child_id(container.operation_id, index)
        assert branch.parent_id == container.operation_id

    assert (
        _by_name(result, "a-step").parent_id
        == _by_name(result, "parallel-branch-0").operation_id
    )
    assert (
        _by_name(result, "b-step").parent_id
        == _by_name(result, "parallel-branch-1").operation_id
    )


def test_create_callback_runs_under_explicit_id_and_replays_callback_id() -> None:
    invocations: list[int] = []
    callback_ids: list[str] = []

    def handler(_event: Any, context: DurableContext) -> str:
        invocations.append(1)
        callback = context._create_callback_with_explicit_id(  # noqa: SLF001
            "dag-node-callback-op", name="callback"
        )
        callback_ids.append(callback.callback_id)
        result = callback.result()
        return f"{callback.callback_id}:{result}"

    with DurableFunctionTestRunner(handler=durable_execution(handler)) as runner:
        arn = runner.run_async(input="{}")
        callback_id = runner.wait_for_callback(arn, name="callback", timeout=60)
        runner.send_callback_success(callback_id, b'"done"')
        result = runner.wait_for_result(execution_arn=arn, timeout=120)

    assert result.status.value == "SUCCEEDED"
    assert len(invocations) == 2
    assert callback_ids == [callback_id, callback_id]
    assert json.loads(result.result or "") == f'{callback_id}:"done"'

    callback = _by_name(result, "callback")
    assert callback.operation_id == _hashed("dag-node-callback-op")
    assert callback.operation_type is OperationType.CALLBACK
    assert callback.sub_type == OperationSubType.CALLBACK


def test_wait_for_callback_uses_explicit_id_on_its_child_context() -> None:
    submitter_calls: list[str] = []

    def submitter(_callback_id: str, _context: Any) -> None:
        submitter_calls.append("submitter")

    def handler(_event: Any, context: DurableContext) -> str:
        result = context._wait_for_callback_with_explicit_id(  # noqa: SLF001
            "dag-node-callback", submitter, name="approval"
        )
        context.wait(Duration.from_seconds(1), name="tail")
        return result

    with DurableFunctionTestRunner(handler=durable_execution(handler)) as runner:
        arn = runner.run_async(input="{}")
        callback_id = runner.wait_for_callback(
            arn, name="approval create callback id", timeout=60
        )
        runner.send_callback_success(callback_id, b'"approved"')
        result = runner.wait_for_result(execution_arn=arn, timeout=120)

    assert result.status.value == "SUCCEEDED"
    assert json.loads(result.result or "") == '"approved"'
    assert submitter_calls == ["submitter"]

    wait_for_callback = _by_id(result, _hashed("dag-node-callback"))
    assert wait_for_callback.operation_type is OperationType.CONTEXT
    assert wait_for_callback.sub_type == OperationSubType.WAIT_FOR_CALLBACK
    assert wait_for_callback.name == "approval"
    assert wait_for_callback.parent_id is None

    callback = _by_id(result, _child_id(wait_for_callback.operation_id, 1))
    assert callback.operation_type is OperationType.CALLBACK
    assert callback.parent_id == wait_for_callback.operation_id

    submitter_step = _by_id(result, _child_id(wait_for_callback.operation_id, 2))
    assert submitter_step.operation_type is OperationType.STEP
    assert submitter_step.parent_id == wait_for_callback.operation_id

    assert not any(
        op.operation_type is OperationType.CONTEXT
        and op.sub_type == OperationSubType.CALLBACK
        for op in result.get_all_operations()
    )

    tail = _by_name(result, "tail")
    assert tail.operation_id == _hashed("1")


def test_explicit_callback_translates_submitter_failure() -> None:
    def submitter(_callback_id: str, _context: Any) -> None:
        msg = "submitter failed"
        raise ValueError(msg)

    def handler(_event: Any, context: DurableContext) -> Any:
        return context._wait_for_callback_with_explicit_id(  # noqa: SLF001
            "dag-node-callback-error", submitter, name="approval"
        )

    with DurableFunctionTestRunner(handler=durable_execution(handler)) as runner:
        result = runner.run(input="{}")

    assert result.status.value == "FAILED"
    assert result.error is not None
    assert result.error.type is not None
    assert result.error.type.endswith("CallbackSubmitterError")


def test_explicit_id_operations_keep_identity_when_completion_order_changes() -> None:
    invocation = {"count": 0}
    completion_order: list[str] = []
    body_calls: list[str] = []

    def handler(_event: Any, context: DurableContext) -> list[str]:
        invocation["count"] += 1
        if invocation["count"] == 1:
            release_a = threading.Event()

            def body_a(_step_context: Any) -> str:
                assert release_a.wait(timeout=5)
                completion_order.append("a")
                body_calls.append("a")
                return "A"

            def body_b(_step_context: Any) -> str:
                completion_order.append("b")
                body_calls.append("b")
                release_a.set()
                return "B"

            with ThreadPoolExecutor(max_workers=2) as pool:
                future_a = pool.submit(
                    context._step_with_explicit_id,  # noqa: SLF001
                    "task-a",
                    body_a,
                    name="a",
                )
                future_b = pool.submit(
                    context._step_with_explicit_id,  # noqa: SLF001
                    "task-b",
                    body_b,
                    name="b",
                )
                a = future_a.result()
                b = future_b.result()
        else:

            def unexpected(_step_context: Any) -> str:
                msg = "step body re-ran on replay"
                raise AssertionError(msg)

            b = context._step_with_explicit_id(  # noqa: SLF001
                "task-b", unexpected, name="b"
            )
            a = context._step_with_explicit_id(  # noqa: SLF001
                "task-a", unexpected, name="a"
            )

        context.wait(Duration.from_seconds(1), name="tail")
        return [a, b]

    with DurableFunctionTestRunner(handler=durable_execution(handler)) as runner:
        result = runner.run(input="{}")

    assert result.status.value == "SUCCEEDED"
    assert json.loads(result.result or "") == ["A", "B"]
    assert completion_order == ["b", "a"]
    assert sorted(body_calls) == ["a", "b"]

    assert _by_name(result, "a").operation_id == _hashed("task-a")
    assert _by_name(result, "b").operation_id == _hashed("task-b")


def test_explicit_id_does_not_change_later_counter_ids() -> None:
    def run(with_explicit: bool) -> dict[str, str]:
        def handler(_event: Any, context: DurableContext) -> str:
            context.step(lambda _step_context: "first", name="first")
            if with_explicit:
                context._step_with_explicit_id(  # noqa: SLF001
                    "task", lambda _step_context: "task", name="task"
                )
            context.step(lambda _step_context: "second", name="second")
            return "done"

        with DurableFunctionTestRunner(handler=durable_execution(handler)) as runner:
            result = runner.run(input="{}")
        return {
            op.name: op.operation_id
            for op in result.get_all_operations()
            if op.name is not None
        }

    without_explicit = run(with_explicit=False)
    with_explicit = run(with_explicit=True)

    assert with_explicit["task"] == _hashed("task")
    assert with_explicit["first"] == without_explicit["first"]
    assert with_explicit["second"] == without_explicit["second"]


def test_explicit_id_keeps_plugin_hooks() -> None:
    class RecordingPlugin(DurableInstrumentationPlugin):
        def __init__(self) -> None:
            self.starts: list[OperationStartInfo] = []
            self.ends: list[OperationEndInfo] = []
            self.invocation_starts: list[InvocationStartInfo] = []

        def on_invocation_start(self, info: InvocationStartInfo) -> None:
            self.invocation_starts.append(info)

        def on_operation_start(self, info: OperationStartInfo) -> None:
            self.starts.append(info)

        def on_operation_end(self, info: OperationEndInfo) -> None:
            self.ends.append(info)

    plugin = RecordingPlugin()

    def handler(_event: Any, context: DurableContext) -> str:
        return context._step_with_explicit_id(  # noqa: SLF001
            "dag-node-plugin", lambda _step_context: "x", name="step"
        )

    wrapped = durable_execution(handler, plugins=[plugin_factory(plugin)])
    with DurableFunctionTestRunner(handler=wrapped) as runner:
        result = runner.run(input="{}")

    assert result.status.value == "SUCCEEDED"
    assert [info.operation_id for info in plugin.starts] == [_hashed("dag-node-plugin")]
    assert [info.operation_id for info in plugin.ends] == [_hashed("dag-node-plugin")]


def test_explicit_step_uses_configured_serdes() -> None:
    def handler(_event: Any, context: DurableContext) -> dict[str, Any]:
        return context._step_with_explicit_id(  # noqa: SLF001
            "dag-node-serdes",
            lambda _step_context: {"name": "Alice", "count": 2},
            name="step",
            config=StepConfig(serdes=CustomDictSerDes()),
        )

    with DurableFunctionTestRunner(handler=durable_execution(handler)) as runner:
        result = runner.run(input="{}")

    assert result.status.value == "SUCCEEDED"
    assert json.loads(result.result or "") == {"name": "alice", "count": 2}


def test_explicit_id_skips_counter_replay_lookahead() -> None:
    operation_id = _hashed("logical")
    operation = Operation(
        operation_id=operation_id,
        operation_type=OperationType.STEP,
        sub_type=OperationSubType.STEP,
        name="step",
        status=OperationStatus.SUCCEEDED,
        step_details=StepDetails(result=json.dumps("saved")),
    )
    state = ExecutionState(
        durable_execution_arn="arn",
        initial_checkpoint_token="token",  # noqa: S106
        operations={operation_id: operation},
        service_client=Mock(),
        plugin_executor=PluginExecutor(plugins=None),
    )
    context = DurableContext(
        state=state,
        execution_context=ExecutionContext(durable_execution_arn="arn"),
        replay_status=ReplayStatus.REPLAY,
    )

    with (
        patch.object(
            context,
            "_next_operation_exists",
            side_effect=AssertionError("counter look-ahead ran"),
        ),
        patch.object(
            context,
            "_peek_next_operation_id",
            side_effect=AssertionError("counter peek ran"),
        ),
    ):
        result = context._step_with_explicit_id(  # noqa: SLF001
            "logical",
            Mock(side_effect=AssertionError("body ran")),
            name="step",
        )

    assert result == "saved"
    assert context._step_counter.get_current() == 0  # noqa: SLF001
    assert context.is_replaying() is True


@pytest.mark.parametrize(
    ("operation_type", "sub_type", "name"),
    [
        (OperationType.WAIT, OperationSubType.WAIT, "step"),
        (OperationType.STEP, "OtherSubType", "step"),
        (OperationType.STEP, OperationSubType.STEP, "other"),
    ],
)
@pytest.mark.parametrize("replay_status", [ReplayStatus.NEW, ReplayStatus.REPLAY])
def test_explicit_id_replay_checks_identity(
    operation_type: OperationType,
    sub_type: str,
    name: str,
    replay_status: ReplayStatus,
) -> None:
    operation_id = _hashed("logical")
    operation = Operation(
        operation_id=operation_id,
        operation_type=operation_type,
        sub_type=sub_type,
        name=name,
        status=OperationStatus.SUCCEEDED,
    )
    context = _context_with_operation(operation, replay_status)

    with pytest.raises(NonDeterministicExecutionError):
        context._step_with_explicit_id(  # noqa: SLF001
            "logical", lambda _step_context: "x", name="step"
        )


class _ReplayRecorder(DurableInstrumentationPlugin):
    def __init__(self) -> None:
        self.invocation_starts: list[bool] = []
        self.starts: list[tuple[str | None, bool]] = []
        self.ends: list[tuple[str | None, bool]] = []
        self.changes: list[list[str | None]] = []

    def on_invocation_start(self, info: InvocationStartInfo) -> None:
        self.invocation_starts.append(info.is_first_invocation)

    def on_operation_start(self, info: OperationStartInfo) -> None:
        self.starts.append((info.name, info.is_replayed))

    def on_operation_end(self, info: OperationEndInfo) -> None:
        self.ends.append((info.name, info.is_replayed))

    def on_operation_change(self, info: OperationChangeInfo) -> None:
        self.changes.append(
            [operation.name for operation in info.updated_operations.values()]
        )


def test_explicit_wait_keeps_its_update_hook_after_a_normal_operation() -> None:
    plugin = _ReplayRecorder()

    def handler(_event: Any, context: DurableContext) -> str:
        context.step(lambda _step_context: "a", name="a")
        context._wait_with_explicit_id(  # noqa: SLF001
            "task-e", Duration.from_seconds(1), name="e"
        )
        context.wait(Duration.from_seconds(1), name="tail")
        return "done"

    wrapped = durable_execution(handler, plugins=[plugin_factory(plugin)])
    with DurableFunctionTestRunner(handler=wrapped) as runner:
        result = runner.run(input="{}")

    assert result.status.value == "SUCCEEDED"
    assert ("e", False) in plugin.ends
    assert any("e" in change for change in plugin.changes)


def test_new_explicit_operation_preserves_normal_replay_state() -> None:
    invocation = {"count": 0}
    plugin = _ReplayRecorder()

    def handler(_event: Any, context: DurableContext) -> str:
        invocation["count"] += 1
        if invocation["count"] > 1:
            context._step_with_explicit_id(  # noqa: SLF001
                "task-new", lambda _step_context: "new", name="new"
            )
        context.wait(Duration.from_seconds(1), name="n")
        context.wait(Duration.from_seconds(1), name="tail")
        return "done"

    wrapped = durable_execution(handler, plugins=[plugin_factory(plugin)])
    with DurableFunctionTestRunner(handler=wrapped) as runner:
        result = runner.run(input="{}")

    assert result.status.value == "SUCCEEDED"
    assert ("n", False) in plugin.ends


def test_normal_operation_after_explicit_is_new_then_checkpointed() -> None:
    before_normal: list[bool] = []
    inside_normal: list[bool] = []
    body_calls: list[str] = []

    def handler(_event: Any, context: DurableContext) -> str:
        callback = context._create_callback_with_explicit_id(  # noqa: SLF001
            "cb-explicit", name="cb"
        )
        callback.result()
        before_normal.append(context.is_replaying())

        def body(_step_context: Any) -> str:
            body_calls.append("normal")
            inside_normal.append(context.is_replaying())
            return "normal-result"

        context.step(body, name="normal")
        context.wait(Duration.from_seconds(1), name="tail")
        return "done"

    with DurableFunctionTestRunner(handler=durable_execution(handler)) as runner:
        arn = runner.run_async(input="{}")
        callback_id = runner.wait_for_callback(arn, name="cb", timeout=60)
        runner.send_callback_success(callback_id, b'"ok"')
        result = runner.wait_for_result(execution_arn=arn, timeout=120)

    assert result.status.value == "SUCCEEDED"
    assert before_normal == [True, True]
    assert inside_normal == [False]
    assert body_calls == ["normal"]


def test_explicit_only_context_stays_in_replay_mode(
    caplog: pytest.LogCaptureFixture,
) -> None:
    invocations = {"count": 0}
    statuses: list[tuple[int, bool]] = []
    body_calls: list[str] = []
    plugin = _ReplayRecorder()

    def handler(_event: Any, context: DurableContext) -> str:
        invocations["count"] += 1
        statuses.append((invocations["count"], context.is_replaying()))
        context.logger.info("explicit-only-before-wait")

        def body(_step_context: Any) -> str:
            body_calls.append("step")
            return "saved"

        context._step_with_explicit_id("only-step", body, name="step")  # noqa: SLF001
        context._wait_with_explicit_id(  # noqa: SLF001
            "only-wait", Duration.from_seconds(1), name="wait"
        )
        statuses.append((invocations["count"], context.is_replaying()))
        context.logger.info("explicit-only-after-wait")
        return "done"

    wrapped = durable_execution(handler, plugins=[plugin_factory(plugin)])
    with caplog.at_level(logging.INFO):
        with DurableFunctionTestRunner(handler=wrapped) as runner:
            result = runner.run(input="{}")

    assert result.status.value == "SUCCEEDED"
    assert invocations["count"] == 2
    assert statuses == [(1, False), (2, True), (2, True)]
    assert body_calls == ["step"]
    assert plugin.invocation_starts == [True, False]
    assert "wait" in [name for name, _is_replayed in plugin.ends]

    messages = [record.getMessage() for record in caplog.records]
    assert messages.count("explicit-only-before-wait") == 1
    assert messages.count("explicit-only-after-wait") == 0


def _run_callback_error_case(
    *,
    kind: str,
    complete_before_result: bool,
    explicit: bool,
) -> tuple[list[str], list[tuple[str, str] | None], str]:
    observed: list[str] = []
    causes: list[tuple[str, str] | None] = []
    runner_box: list[DurableFunctionTestRunner] = []
    config = WaitForCallbackConfig(
        timeout=Duration.from_seconds(1 if kind == "timeout" else 0),
        serdes=PermanentDeserializeSerDes() if kind == "deserialize" else None,
    )

    def submitter(callback_id: str, _context: Any) -> None:
        if kind == "submitter":
            msg = "submitter failed"
            raise ValueError(msg)
        if not complete_before_result:
            return
        if kind == "external":
            runner_box[0].send_callback_failure(
                callback_id, ErrorObject.from_message("external failed")
            )
        elif kind == "deserialize":
            runner_box[0].send_callback_success(callback_id, b'"ok"')
        elif kind == "timeout":
            time.sleep(2)

    def handler(_event: Any, context: DurableContext) -> str:
        try:
            if explicit:
                context._wait_for_callback_with_explicit_id(  # noqa: SLF001
                    "callback-error",
                    submitter,
                    name="approval",
                    config=config,
                )
            else:
                context.wait_for_callback(
                    submitter,
                    name="approval",
                    config=config,
                )
        except Exception as exc:  # noqa: BLE001
            observed.append(type(exc).__name__)
            cause = exc.__cause__
            causes.append(
                (type(cause).__name__, str(cause)) if cause is not None else None
            )
            context.wait(Duration.from_seconds(1), name="tail")
            return type(exc).__name__
        msg = "callback did not fail"
        raise AssertionError(msg)

    with DurableFunctionTestRunner(
        handler=durable_execution(handler),
        skip_time=kind != "timeout",
        poll_interval=0.01,
        execution_timeout=20,
    ) as runner:
        runner_box.append(runner)
        arn = runner.run_async(input="{}")
        if not complete_before_result and kind in {"external", "deserialize"}:
            callback_id = runner.wait_for_callback(
                arn, name="approval create callback id", timeout=30
            )
            if kind == "external":
                runner.send_callback_failure(
                    callback_id, ErrorObject.from_message("external failed")
                )
            else:
                runner.send_callback_success(callback_id, b'"ok"')
        result = runner.wait_for_result(execution_arn=arn, timeout=60)

    assert result.status.value == "SUCCEEDED"
    return observed, causes, json.loads(result.result or '""')


@pytest.mark.parametrize(
    ("kind", "expected_type"),
    [
        ("external", "CallbackExternalError"),
        ("timeout", "CallbackTimeoutError"),
        ("submitter", "CallbackSubmitterError"),
        ("deserialize", "SerDesError"),
    ],
)
@pytest.mark.parametrize("complete_before_result", [False, True])
def test_explicit_callback_error_matches_native_on_live_and_replay(
    kind: str, expected_type: str, complete_before_result: bool
) -> None:
    native, native_causes, native_result = _run_callback_error_case(
        kind=kind,
        complete_before_result=complete_before_result,
        explicit=False,
    )
    explicit, explicit_causes, explicit_result = _run_callback_error_case(
        kind=kind,
        complete_before_result=complete_before_result,
        explicit=True,
    )

    assert explicit == native
    assert explicit_result == expected_type
    assert len(explicit) >= 2
    assert set(explicit) == {expected_type}
    if kind == "submitter":
        # The explicit path keeps the submitter's StepError as the cause,
        # on the live invocation and on replay.
        assert explicit_causes == native_causes
        assert set(explicit_causes) == {("StepError", "submitter failed")}


@pytest.mark.parametrize(
    ("operation_type", "sub_type", "invoke"),
    [
        (
            OperationType.STEP,
            OperationSubType.STEP,
            lambda context: context._step_with_explicit_id(  # noqa: SLF001
                "logical", lambda _step_context: "x", name="current"
            ),
        ),
        (
            OperationType.WAIT,
            OperationSubType.WAIT,
            lambda context: context._wait_with_explicit_id(  # noqa: SLF001
                "logical", Duration.from_seconds(1), name="current"
            ),
        ),
        (
            OperationType.CHAINED_INVOKE,
            OperationSubType.CHAINED_INVOKE,
            lambda context: context._invoke_with_explicit_id(  # noqa: SLF001
                "logical", "target", {"value": 1}, name="current"
            ),
        ),
        (
            OperationType.STEP,
            OperationSubType.WAIT_FOR_CONDITION,
            lambda context: context._wait_for_condition_with_explicit_id(  # noqa: SLF001
                "logical",
                lambda state, _check_context: state,
                WaitForConditionConfig(
                    wait_strategy=lambda _state, _attempt: (
                        WaitForConditionDecision.stop_polling()
                    ),
                    initial_state=0,
                ),
                name="current",
            ),
        ),
        (
            OperationType.CONTEXT,
            OperationSubType.RUN_IN_CHILD_CONTEXT,
            lambda context: context._run_in_child_context_with_explicit_id(  # noqa: SLF001
                "logical", lambda _child_context: "x", name="current"
            ),
        ),
        (
            OperationType.CONTEXT,
            OperationSubType.MAP,
            lambda context: context._map_with_explicit_id(  # noqa: SLF001
                "logical",
                [1],
                lambda _child_context, item, _index, _items: item,
                name="current",
            ),
        ),
        (
            OperationType.CONTEXT,
            OperationSubType.PARALLEL,
            lambda context: context._parallel_with_explicit_id(  # noqa: SLF001
                "logical",
                [lambda _child_context: "x"],
                name="current",
            ),
        ),
        (
            OperationType.CALLBACK,
            OperationSubType.CALLBACK,
            lambda context: context._create_callback_with_explicit_id(  # noqa: SLF001
                "logical", name="current"
            ),
        ),
        (
            OperationType.CONTEXT,
            OperationSubType.WAIT_FOR_CALLBACK,
            lambda context: context._wait_for_callback_with_explicit_id(  # noqa: SLF001
                "logical",
                lambda _callback_id, _context: None,
                name="current",
            ),
        ),
    ],
    ids=[
        "step",
        "wait",
        "invoke",
        "wait-for-condition",
        "child-context",
        "map",
        "parallel",
        "create-callback",
        "wait-for-callback",
    ],
)
def test_explicit_id_name_mismatch_is_checked_for_every_operation(
    operation_type: OperationType,
    sub_type: str,
    invoke: Callable[[DurableContext], Any],
) -> None:
    operation = Operation(
        operation_id=_hashed("logical"),
        operation_type=operation_type,
        sub_type=sub_type,
        name="checkpoint-name",
        status=OperationStatus.SUCCEEDED,
    )
    context = _context_with_operation(operation, ReplayStatus.NEW)

    with pytest.raises(NonDeterministicExecutionError, match="name"):
        invoke(context)


class _InvocationReplayRecorder(DurableInstrumentationPlugin):
    """Record plugin replay flags per runner invocation."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.invocations = 0
        self.starts: dict[int, list[tuple[str | None, bool]]] = {}
        self.ends: dict[int, list[tuple[str | None, bool]]] = {}

    def on_invocation_start(self, info: InvocationStartInfo) -> None:
        with self._lock:
            self.invocations += 1

    def on_operation_start(self, info: OperationStartInfo) -> None:
        with self._lock:
            self.starts.setdefault(self.invocations, []).append(
                (info.name, info.is_replayed)
            )

    def on_operation_end(self, info: OperationEndInfo) -> None:
        with self._lock:
            self.ends.setdefault(self.invocations, []).append(
                (info.name, info.is_replayed)
            )


@pytest.mark.parametrize("kind", ["map", "parallel"])
@pytest.mark.parametrize("nesting_type", [NestingType.FLAT, NestingType.NESTED])
def test_native_batch_replay_flags_match_main(
    kind: str, nesting_type: NestingType
) -> None:
    """Native map/parallel hook flags match main in every replay phase.

    The scenario runs three invocations: new work, a resume while branches are
    in flight, and a completed replay. Branch containers are virtual in FLAT
    mode, so their replay flags must come from checkpoint existence, not from
    the container's replay status.
    """
    plugin = _InvocationReplayRecorder()

    def branch(child_context: DurableContext, index: int) -> int:
        child_context.step(lambda _step_context: index, name=f"item-step-{index}")
        child_context.wait(Duration.from_seconds(1), name=f"item-wait-{index}")
        return index

    def handler(_event: Any, context: DurableContext) -> list[int]:
        batch: Any
        if kind == "map":
            batch = context.map(
                [0, 1],
                lambda child, item, index, _items: branch(child, index),
                name="batch",
                config=MapConfig(nesting_type=nesting_type, max_concurrency=2),
            )
        else:
            batch = context.parallel(
                [
                    lambda child: branch(child, 0),
                    lambda child: branch(child, 1),
                ],
                name="batch",
                config=ParallelConfig(nesting_type=nesting_type, max_concurrency=2),
            )
        context.wait(Duration.from_seconds(1), name="tail")
        return batch.get_results()

    wrapped = durable_execution(handler, plugins=[plugin_factory(plugin)])
    with DurableFunctionTestRunner(handler=wrapped) as runner:
        result = runner.run(input="{}")

    assert result.status.value == "SUCCEEDED"
    assert json.loads(result.result or "") == [0, 1]

    container_prefix = "map-item" if kind == "map" else "parallel-branch"
    containers = [f"{container_prefix}-{index}" for index in (0, 1)]

    all_ends = [hook for hooks in plugin.ends.values() for hook in hooks]

    def named(
        hooks: list[tuple[str | None, bool]], names: set[str]
    ) -> list[tuple[str | None, bool]]:
        return sorted(hook for hook in hooks if hook[0] in names)

    container_names = set(containers)
    batch_names = {"batch"}

    # New work: the container starts in the first invocation are new. FLAT
    # containers are virtual and emit no start hook.
    first_starts = plugin.starts.get(1, [])
    expected_new_containers = (
        [(name, False) for name in containers]
        if nesting_type is NestingType.NESTED
        else []
    )
    assert named(first_starts, container_names) == sorted(expected_new_containers)
    assert named(first_starts, batch_names) == [("batch", False)]

    # Resumed in flight: NESTED containers start again as replayed. FLAT
    # containers stay virtual and emit no start hook.
    resumed_starts = [
        hook
        for invocation, hooks in plugin.starts.items()
        if invocation > 1
        for hook in hooks
    ]
    expected_replayed_containers = (
        [(name, True) for name in containers]
        if nesting_type is NestingType.NESTED
        else []
    )
    assert named(resumed_starts, container_names) == sorted(
        expected_replayed_containers
    )
    assert named(resumed_starts, batch_names) == [("batch", True)]

    # The branch end hooks use checkpoint existence. A FLAT branch is virtual,
    # so it has no checkpoint and must report is_replayed=False here, matching
    # main. A shared replay-status field would make it True.
    assert named(all_ends, container_names) == [(name, False) for name in containers]
    assert named(all_ends, batch_names) == [("batch", False)]

    # Completed replay: the final invocation runs no container or batch hooks.
    assert plugin.invocations >= 3
    final_starts = plugin.starts.get(plugin.invocations, [])
    final_ends = plugin.ends.get(plugin.invocations, [])
    assert named(final_starts, container_names | batch_names) == []
    assert named(final_ends, container_names | batch_names) == []


def test_explicit_virtual_child_emits_inner_update_and_replay_hooks(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Explicit-ID virtual children dispatch inner replay and update hooks.

    The virtual child itself has no checkpoint and stays live
    (is_replaying() == False, direct logs un-deduplicated), while its inner
    operations emit replay/update hooks from their own checkpoints.
    """
    plugin = _InvocationReplayRecorder()
    changes: list[list[str | None]] = []
    invocation_two_ended = threading.Event()

    def capture_change(info: OperationChangeInfo) -> None:
        changes.append([op.name for op in info.updated_operations.values()])

    def capture_invocation_end(_info: Any) -> None:
        if plugin.invocations >= 2:
            invocation_two_ended.set()

    plugin.on_operation_change = capture_change  # type: ignore[method-assign]
    plugin.on_invocation_end = capture_invocation_end  # type: ignore[method-assign]
    child_replaying: list[bool] = []

    def child(child_context: DurableContext) -> str:
        child_replaying.append(child_context.is_replaying())
        child_context.logger.info("direct-child-log")
        cb = child_context.create_callback(name="inner-cb")
        child_context.wait(Duration.from_seconds(1), name="inner-wait")
        return str(cb.result())

    def handler(_event: Any, context: DurableContext) -> str:
        return context._run_in_child_context_with_explicit_id(  # noqa: SLF001
            "explicit-vchild",
            child,
            name="explicit-vchild",
            config=ChildConfig(is_virtual=True),
        )

    wrapped = durable_execution(handler, plugins=[plugin_factory(plugin)])
    with caplog.at_level(logging.INFO):
        with DurableFunctionTestRunner(handler=wrapped) as runner:
            arn = runner.run_async(input="{}")
            callback_id = runner.wait_for_callback(arn, name="inner-cb", timeout=60)
            assert invocation_two_ended.wait(timeout=30)
            runner.send_callback_success(callback_id, b'"ok"')
            result = runner.wait_for_result(execution_arn=arn, timeout=60)

    assert result.status.value == "SUCCEEDED"
    assert json.loads(result.result or "") == '"ok"'

    # Operation IDs and parentage preserved for virtual child.
    vchild_id = _hashed("explicit-vchild")
    assert all(op.operation_id != vchild_id for op in result.get_all_operations())
    inner_cb = _by_name(result, "inner-cb")
    inner_wait = _by_name(result, "inner-wait")
    assert inner_cb.operation_id == _child_id(vchild_id, 1)
    assert inner_wait.operation_id == _child_id(vchild_id, 2)
    assert inner_cb.parent_id is None
    assert inner_wait.parent_id is None

    # Virtual child remained live across invocations.
    assert len(child_replaying) >= 3
    assert all(value is False for value in child_replaying)
    messages = [record.getMessage() for record in caplog.records]
    assert messages.count("direct-child-log") == len(child_replaying)

    # Inner wait updated between invocations emitted its end hook once and change hook.
    all_ends = [hook for hooks in plugin.ends.values() for hook in hooks]
    assert all_ends.count(("inner-wait", False)) == 1
    assert any("inner-wait" in names for names in changes)

    # Inner callback emitted its replay start hook on invocation 2 and end hook once on completion.
    assert ("inner-cb", True) in plugin.starts.get(2, [])
    assert all_ends.count(("inner-cb", False)) == 1
    assert any("inner-cb" in names for names in changes)
