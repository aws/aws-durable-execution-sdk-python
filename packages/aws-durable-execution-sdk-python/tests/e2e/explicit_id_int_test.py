"""Tests for the internal explicit-ID operation path."""

from __future__ import annotations

import hashlib
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from unittest.mock import Mock, patch

import pytest

from aws_durable_execution_sdk_python.config import Duration, StepConfig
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
    Operation,
    OperationStatus,
    OperationSubType,
    OperationType,
    StepDetails,
)
from aws_durable_execution_sdk_python.plugin import (
    DurableInstrumentationPlugin,
    InvocationStartInfo,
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
from tests.serdes_test import CustomDictSerDes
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


def test_create_callback_runs_under_explicit_id() -> None:
    def handler(_event: Any, context: DurableContext) -> str:
        callback = context._create_callback_with_explicit_id(  # noqa: SLF001
            "dag-node-callback-op", name="callback"
        )
        return callback.callback_id

    with DurableFunctionTestRunner(handler=durable_execution(handler)) as runner:
        result = runner.run(input="{}")

    assert result.status.value == "SUCCEEDED"
    callback = _by_name(result, "callback")
    assert callback.operation_id == _hashed("dag-node-callback-op")
    assert callback.operation_type is OperationType.CALLBACK
    assert callback.sub_type == OperationSubType.CALLBACK


def test_callback_outer_container_uses_explicit_id_and_native_inner_shape() -> None:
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

    outer = _by_id(result, _hashed("dag-node-callback"))
    assert outer.operation_type is OperationType.CONTEXT
    assert outer.sub_type == OperationSubType.CALLBACK
    assert outer.name == "approval"
    assert outer.parent_id is None

    inner = _by_id(result, _child_id(outer.operation_id, 1))
    assert inner.sub_type == OperationSubType.WAIT_FOR_CALLBACK
    assert inner.name == "approval"
    assert inner.parent_id == outer.operation_id

    callback = _by_id(result, _child_id(inner.operation_id, 1))
    assert callback.operation_type is OperationType.CALLBACK
    assert callback.parent_id == inner.operation_id

    submitter_step = _by_id(result, _child_id(inner.operation_id, 2))
    assert submitter_step.operation_type is OperationType.STEP
    assert submitter_step.parent_id == inner.operation_id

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
def test_explicit_id_replay_checks_identity(
    operation_type: OperationType, sub_type: str, name: str
) -> None:
    operation_id = _hashed("logical")
    operation = Operation(
        operation_id=operation_id,
        operation_type=operation_type,
        sub_type=sub_type,
        name=name,
        status=OperationStatus.SUCCEEDED,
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

    with pytest.raises(NonDeterministicExecutionError):
        context._step_with_explicit_id(  # noqa: SLF001
            "logical", lambda _step_context: "x", name="step"
        )
