"""Integration tests for DAG registration through a full execution."""

from __future__ import annotations

import hashlib
from types import SimpleNamespace
from typing import Any

import pytest

from aws_durable_execution_sdk_python.config import (
    Duration,
    MapConfig,
    NestingType,
    ParallelConfig,
    StepConfig,
)
from aws_durable_execution_sdk_python.context import DurableContext
from aws_durable_execution_sdk_python.dag import (
    DagConfig,
    DagContext,
    TaskHandle,
    TriggerRule,
    _DagNotImplementedError,
    dag,
)
from aws_durable_execution_sdk_python.exceptions import (
    ChildContextError,
    DagCycleError,
    DagDuplicateTaskError,
    DagForeignDependencyError,
    DagInvalidTaskNameError,
    DagInvalidTriggerRuleError,
    DagRegistrationClosedError,
    DurableOperationError,
)
from aws_durable_execution_sdk_python.execution import durable_execution
from aws_durable_execution_sdk_python.lambda_service import (
    InvocationStatus,
    OperationSubType,
    OperationType,
)
from aws_durable_execution_sdk_python_testing.runner import (
    DurableFunctionTestRunner,
)


def _hashed(logical_id: str) -> str:
    return hashlib.blake2b(logical_id.encode()).hexdigest()[:64]


def _run(handler: Any) -> Any:
    with DurableFunctionTestRunner(handler=durable_execution(handler)) as runner:
        return runner.run(input="{}")


def _assert_registration_reached_scheduler(exc_info: Any) -> None:
    cause = exc_info.value.__cause__
    assert type(cause) is DurableOperationError
    assert getattr(cause, "error_type", None) == (
        f"{_DagNotImplementedError.__module__}.{_DagNotImplementedError.__qualname__}"
    )
    assert getattr(cause, "message", None) == "DAG execution is not implemented yet."


def _open_dag() -> DagContext:
    return DagContext(
        SimpleNamespace(_logical_operation_id="1"),  # type: ignore[arg-type]
        name="test_dag",
        config=DagConfig(),
    )


def _foreign_handle() -> TaskHandle[Any]:
    return TaskHandle(
        name="foreign",
        task_id="foreign",
        logical_id="foreign",
        dag=_open_dag(),
    )


def _invalid_name_registration(d: DagContext) -> None:
    d.step(lambda _deps, _ctx: 1, name="bad-name")


def _too_long_name_registration(d: DagContext) -> None:
    d.step(lambda _deps, _ctx: 1, name="a" * 101)


def _reserved_marker_name_registration(d: DagContext) -> None:
    d.step(lambda _deps, _ctx: 1, name="badDAG_NODE_T_name")


def _duplicate_name_registration(d: DagContext) -> None:
    d.step(lambda _deps, _ctx: 1, name="same")
    d.step(lambda _deps, _ctx: 2, name="same")


def _foreign_dependency_registration(d: DagContext) -> None:
    d.step(lambda _deps, _ctx: 1, name="task", deps=[_foreign_handle()])


def _cycle_registration(d: DagContext) -> None:
    a = d.step(lambda _deps, _ctx: 1, name="a")
    b = d.step(lambda _deps, _ctx: 2, name="b", deps=[a])
    a.after(b)


def _unsupported_trigger_rule_registration(d: DagContext) -> None:
    d.step(lambda _deps, _ctx: 1, name="a").trigger_rule(TriggerRule.ALL_DONE)


def _caught_duplicate_registration(d: DagContext) -> None:
    d.step(lambda _deps, _ctx: 1, name="same")
    try:
        d.step(lambda _deps, _ctx: 2, name="same")
    except DagDuplicateTaskError:
        pass


@pytest.mark.parametrize(
    ("register", "error_type"),
    [
        (_invalid_name_registration, DagInvalidTaskNameError),
        (_too_long_name_registration, DagInvalidTaskNameError),
        (_reserved_marker_name_registration, DagInvalidTaskNameError),
        (_duplicate_name_registration, DagDuplicateTaskError),
        (_foreign_dependency_registration, DagForeignDependencyError),
        (_cycle_registration, DagCycleError),
        (_unsupported_trigger_rule_registration, DagInvalidTriggerRuleError),
    ],
)
def test_registration_error_fails_dag_without_task_events(
    register: Any,
    error_type: type[DurableOperationError],
) -> None:
    def handler(_event: Any, context: Any) -> None:
        dag(context, register, name="test_dag")

    result = _run(handler)

    assert result.status is InvocationStatus.FAILED
    assert len(result.operations) == 1
    dag_operation = result.operations[0]
    assert dag_operation.operation_type is OperationType.CONTEXT
    assert dag_operation.sub_type == OperationSubType.DAG
    assert dag_operation.child_operations == []
    assert dag_operation.error is not None
    rebuilt = dag_operation.error.to_durable_operation_error()
    assert type(rebuilt) is error_type


@pytest.mark.parametrize(
    ("register", "error_type"),
    [
        (_invalid_name_registration, DagInvalidTaskNameError),
        (_too_long_name_registration, DagInvalidTaskNameError),
        (_reserved_marker_name_registration, DagInvalidTaskNameError),
        (_duplicate_name_registration, DagDuplicateTaskError),
        (_foreign_dependency_registration, DagForeignDependencyError),
        (_cycle_registration, DagCycleError),
        (_unsupported_trigger_rule_registration, DagInvalidTriggerRuleError),
    ],
)
def test_registration_error_type_is_rebuilt_on_replay(
    register: Any,
    error_type: type[DurableOperationError],
) -> None:
    seen: list[type[BaseException]] = []

    def handler(_event: Any, context: Any) -> str:
        with pytest.raises(error_type) as exc_info:
            dag(context, register, name="test_dag")
        seen.append(type(exc_info.value))
        # The wait suspends the first invocation. The second invocation
        # replays the failed DAG from its checkpoint.
        context.wait(Duration.from_seconds(1), name="tail")
        return "done"

    result = _run(handler)

    assert result.status is InvocationStatus.SUCCEEDED
    assert seen == [error_type, error_type]


def test_caught_registration_error_fails_dag_without_task_events() -> None:
    def handler(_event: Any, context: Any) -> None:
        dag(context, _caught_duplicate_registration, name="test_dag")

    result = _run(handler)

    assert result.status is InvocationStatus.FAILED
    assert len(result.operations) == 1
    dag_operation = result.operations[0]
    assert dag_operation.operation_type is OperationType.CONTEXT
    assert dag_operation.sub_type == OperationSubType.DAG
    assert dag_operation.child_operations == []
    assert dag_operation.error is not None
    rebuilt = dag_operation.error.to_durable_operation_error()
    assert type(rebuilt) is DagDuplicateTaskError


def test_caught_registration_error_type_is_rebuilt_on_replay() -> None:
    seen: list[type[BaseException]] = []

    def handler(_event: Any, context: Any) -> str:
        with pytest.raises(DagDuplicateTaskError) as exc_info:
            dag(context, _caught_duplicate_registration, name="test_dag")
        seen.append(type(exc_info.value))
        context.wait(Duration.from_seconds(1), name="tail")
        return "done"

    result = _run(handler)

    assert result.status is InvocationStatus.SUCCEEDED
    assert seen == [DagDuplicateTaskError, DagDuplicateTaskError]


def test_100_character_task_name_is_accepted() -> None:
    captured: dict[str, Any] = {}
    name = "a" * 100

    def register(d: DagContext) -> None:
        captured["handle"] = d.step(lambda _deps, _ctx: 1, name=name)

    def handler(_event: Any, context: Any) -> None:
        with pytest.raises(ChildContextError) as exc_info:
            dag(context, register, name="test_dag")
        _assert_registration_reached_scheduler(exc_info)

    result = _run(handler)

    assert result.status is InvocationStatus.SUCCEEDED
    assert captured["handle"].name == name


def test_acyclic_dependency_edge_is_accepted() -> None:
    captured: dict[str, Any] = {}

    def register(d: DagContext) -> None:
        first = d.step(lambda _deps, _ctx: 1, name="first")
        captured["first"] = first
        captured["second"] = d.step(
            lambda _deps, _ctx: 2,
            name="second",
            deps=[first],
        )

    def handler(_event: Any, context: Any) -> None:
        with pytest.raises(ChildContextError) as exc_info:
            dag(context, register, name="test_dag")
        _assert_registration_reached_scheduler(exc_info)

    result = _run(handler)

    assert result.status is InvocationStatus.SUCCEEDED
    assert captured["second"]._deps == (captured["first"],)  # noqa: SLF001


def test_diamond_dependency_graph_is_accepted() -> None:
    captured: dict[str, TaskHandle[Any]] = {}

    def register(d: DagContext) -> None:
        a = d.step(lambda _deps, _ctx: 1, name="a")
        captured["b"] = d.step(lambda _deps, _ctx: 2, name="b", deps=[a])
        captured["c"] = d.step(lambda _deps, _ctx: 3, name="c", deps=[a])
        captured["d"] = d.step(
            lambda _deps, _ctx: 4,
            name="d",
            deps=[captured["b"], captured["c"]],
        )

    def handler(_event: Any, context: Any) -> None:
        with pytest.raises(ChildContextError) as exc_info:
            dag(context, register, name="test_dag")
        _assert_registration_reached_scheduler(exc_info)

    result = _run(handler)

    assert result.status is InvocationStatus.SUCCEEDED
    assert captured["d"]._deps == (captured["b"], captured["c"])  # noqa: SLF001


def test_acyclic_after_edge_is_accepted() -> None:
    captured: dict[str, Any] = {}

    def register(d: DagContext) -> None:
        captured["first"] = d.step(lambda _deps, _ctx: 1, name="first")
        captured["second"] = d.step(lambda _deps, _ctx: 2, name="second").after(
            captured["first"]
        )

    def handler(_event: Any, context: Any) -> None:
        with pytest.raises(ChildContextError) as exc_info:
            dag(context, register, name="test_dag")
        _assert_registration_reached_scheduler(exc_info)

    result = _run(handler)

    assert result.status is InvocationStatus.SUCCEEDED
    assert captured["second"]._after == (captured["first"],)  # noqa: SLF001


def test_late_registration_error_type_is_rebuilt_on_replay() -> None:
    captured: dict[str, Any] = {}
    seen: list[type[BaseException]] = []

    def register(d: DagContext) -> None:
        captured["d"] = d

    def late(_child: Any) -> None:
        captured["d"].step(lambda _deps, _ctx: 1, name="late")

    def handler(_event: Any, context: Any) -> str:
        with pytest.raises(ChildContextError) as exc_info:
            dag(context, register, name="test_dag")
        _assert_registration_reached_scheduler(exc_info)
        with pytest.raises(ChildContextError) as exc_info:
            context.run_in_child_context(late, name="late_caller")
        assert exc_info.value.__cause__ is not None
        seen.append(type(exc_info.value.__cause__))
        context.wait(Duration.from_seconds(1), name="tail")
        return "done"

    result = _run(handler)

    assert result.status is InvocationStatus.FAILED
    assert seen == [DagRegistrationClosedError]
    assert result.error is not None
    assert type(result.error.to_durable_operation_error()) is DagRegistrationClosedError


def test_late_registration_from_stored_reference_fails_live() -> None:
    captured: dict[str, Any] = {}

    def register(d: DagContext) -> None:
        captured["d"] = d
        d.step(lambda _deps, _ctx: 1, name="a")

    def handler(_event: Any, context: Any) -> None:
        with pytest.raises(ChildContextError) as exc_info:
            dag(context, register, name="test_dag")
        _assert_registration_reached_scheduler(exc_info)
        captured["d"].step(lambda _deps, _ctx: 2, name="late")

    result = _run(handler)

    assert result.status is InvocationStatus.FAILED
    assert result.error is not None
    rebuilt = result.error.to_durable_operation_error()
    assert type(rebuilt) is DagRegistrationClosedError


def test_late_registration_from_stored_reference_fails_on_replay() -> None:
    captured: dict[str, Any] = {}
    seen: list[type[BaseException]] = []

    def register(d: DagContext) -> None:
        captured["d"] = d
        d.step(lambda _deps, _ctx: 1, name="a")

    def handler(_event: Any, context: Any) -> str:
        with pytest.raises(ChildContextError) as exc_info:
            dag(context, register, name="test_dag")
        _assert_registration_reached_scheduler(exc_info)
        with pytest.raises(DagRegistrationClosedError) as closed_exc_info:
            captured["d"].step(lambda _deps, _ctx: 2, name="late")
        seen.append(type(closed_exc_info.value))
        context.wait(Duration.from_seconds(1), name="tail")
        return "done"

    result = _run(handler)

    assert result.status is InvocationStatus.FAILED
    assert seen == [DagRegistrationClosedError]
    assert result.error is not None
    assert type(result.error.to_durable_operation_error()) is DagRegistrationClosedError


def test_caught_late_registration_error_still_fails_execution() -> None:
    captured: dict[str, Any] = {}
    seen: list[str] = []

    def register(d: DagContext) -> None:
        captured["d"] = d
        d.step(lambda _deps, _ctx: 1, name="a")

    def handler(_event: Any, context: Any) -> str:
        with pytest.raises(ChildContextError):
            dag(context, register, name="test_dag")
        try:
            captured["d"].step(lambda _deps, _ctx: 2, name="late")
        except DagRegistrationClosedError:
            seen.append("caught")
        return "done"

    result = _run(handler)

    assert seen == ["caught"]
    assert result.status is InvocationStatus.FAILED
    assert result.error is not None
    assert type(result.error.to_durable_operation_error()) is DagRegistrationClosedError


def test_caught_late_registration_error_fails_when_invocation_suspends() -> None:
    captured: dict[str, Any] = {}
    seen: list[str] = []

    def register(d: DagContext) -> None:
        captured["d"] = d
        d.step(lambda _deps, _ctx: 1, name="a")

    def handler(_event: Any, context: Any) -> str:
        with pytest.raises(ChildContextError):
            dag(context, register, name="test_dag")
        try:
            captured["d"].step(lambda _deps, _ctx: 2, name="late")
        except DagRegistrationClosedError:
            seen.append("caught")
        context.wait(Duration.from_seconds(1), name="tail")
        return "done"

    result = _run(handler)

    assert seen == ["caught"]
    assert result.status is InvocationStatus.FAILED
    assert result.error is not None
    assert type(result.error.to_durable_operation_error()) is DagRegistrationClosedError


def test_registration_closed_error_from_register_reaches_caller_on_replay() -> None:
    seen: list[type[BaseException]] = []

    def register(_d: DagContext) -> None:
        msg = "closed"
        raise DagRegistrationClosedError(msg)

    def handler(_event: Any, context: Any) -> str:
        with pytest.raises(DagRegistrationClosedError) as exc_info:
            dag(context, register, name="test_dag")
        seen.append(type(exc_info.value))
        context.wait(Duration.from_seconds(1), name="tail")
        return "done"

    result = _run(handler)

    assert result.status is InvocationStatus.SUCCEEDED
    assert seen == [DagRegistrationClosedError, DagRegistrationClosedError]


def _nested_task_ids(
    inner_dag: Any,
) -> tuple[dict[str, Any], Any]:
    captured: dict[str, Any] = {}

    def register(d: DagContext) -> None:
        captured["d"] = d
        captured["handle"] = d.step(lambda _deps, _ctx: 1, name="a")

    def handler(_event: Any, context: Any) -> None:
        inner_dag(context, register, captured)
        handle = captured["handle"]
        handle._start(context, handle.logical_id, {})  # noqa: SLF001

    return captured, _run(handler)


def test_dag_in_child_context_uses_unhashed_logical_chain() -> None:
    def inner(context: Any, register: Any, _captured: dict[str, Any]) -> None:
        def body(child: Any) -> None:
            with pytest.raises(ChildContextError):
                dag(child, register, name="inner")

        context.run_in_child_context(body, name="outer")

    captured, result = _nested_task_ids(inner)

    handle = captured["handle"]
    assert captured["d"]._logical_dag_id == "1-1"  # noqa: SLF001
    assert handle.logical_id == "1-1-DAG_NODE_T_a"
    assert handle.task_id == _hashed("1-1-DAG_NODE_T_a")
    started = next(op for op in result.operations if op.name == "a")
    assert started.operation_id == handle.task_id


def test_dag_in_dag_uses_unhashed_logical_chain() -> None:
    def inner(context: Any, register: Any, _captured: dict[str, Any]) -> None:
        def outer_register(outer: DagContext) -> None:
            with pytest.raises(ChildContextError):
                dag(outer._context, register, name="inner")  # noqa: SLF001

        with pytest.raises(ChildContextError):
            dag(context, outer_register, name="outer")

    captured, result = _nested_task_ids(inner)

    handle = captured["handle"]
    assert captured["d"]._logical_dag_id == "1-1"  # noqa: SLF001
    assert handle.logical_id == "1-1-DAG_NODE_T_a"
    assert handle.task_id == _hashed("1-1-DAG_NODE_T_a")
    started = next(op for op in result.operations if op.name == "a")
    assert started.operation_id == handle.task_id


def _register_container_task(captured: dict[str, Any]) -> Any:
    def register(d: DagContext) -> None:
        captured["d"] = d
        captured["handle"] = d.step(lambda _deps, _ctx: 1, name="a")

    return register


def _assert_container_dag_ids(
    captured: dict[str, Any],
    logical_container_id: str,
    operation_container_id: str,
) -> None:
    branch_operation_id = _hashed(f"{operation_container_id}-0")
    assert captured["branch_step_prefix"] == branch_operation_id
    assert captured["dag_step_prefix"] == _hashed(f"{branch_operation_id}-1")
    assert captured["d"]._logical_dag_id == f"{logical_container_id}-0-1"  # noqa: SLF001
    handle = captured["handle"]
    assert handle.logical_id == f"{logical_container_id}-0-1-DAG_NODE_T_a"
    assert handle.task_id == _hashed(f"{logical_container_id}-0-1-DAG_NODE_T_a")


@pytest.mark.parametrize("nesting_type", [NestingType.NESTED, NestingType.FLAT])
def test_dag_in_map_uses_unhashed_logical_chain(
    nesting_type: NestingType,
) -> None:
    captured: dict[str, Any] = {}

    def run_item(child: Any, _item: Any, _index: int, _items: Any) -> int:
        captured["branch_step_prefix"] = child._step_id_prefix  # noqa: SLF001
        with pytest.raises(ChildContextError):
            dag(child, _register_container_task(captured), name="inner")
        captured["dag_step_prefix"] = captured["d"]._context._step_id_prefix  # noqa: SLF001
        return 1

    def handler(_event: Any, context: Any) -> str:
        context.map([0], run_item, config=MapConfig(nesting_type=nesting_type))
        return "done"

    result = _run(handler)

    assert result.status is InvocationStatus.SUCCEEDED
    _assert_container_dag_ids(captured, "1", _hashed("1"))


@pytest.mark.parametrize("nesting_type", [NestingType.NESTED, NestingType.FLAT])
def test_dag_in_parallel_uses_unhashed_logical_chain(
    nesting_type: NestingType,
) -> None:
    captured: dict[str, Any] = {}

    def run_branch(child: Any) -> int:
        captured["branch_step_prefix"] = child._step_id_prefix  # noqa: SLF001
        with pytest.raises(ChildContextError):
            dag(child, _register_container_task(captured), name="inner")
        captured["dag_step_prefix"] = captured["d"]._context._step_id_prefix  # noqa: SLF001
        return 1

    def handler(_event: Any, context: Any) -> str:
        context.parallel([run_branch], config=ParallelConfig(nesting_type=nesting_type))
        return "done"

    result = _run(handler)

    assert result.status is InvocationStatus.SUCCEEDED
    _assert_container_dag_ids(captured, "1", _hashed("1"))


@pytest.mark.parametrize("operation", ["map", "parallel"])
def test_container_context_carries_logical_id(
    operation: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    created: dict[str, str | None] = {}
    original = DurableContext.create_child_context

    def spy(self: DurableContext, operation_id: str, **kwargs: Any) -> Any:
        created[operation_id] = kwargs.get("logical_operation_id")
        return original(self, operation_id, **kwargs)

    monkeypatch.setattr(DurableContext, "create_child_context", spy)

    def handler(_event: Any, context: Any) -> str:
        if operation == "map":
            context.map([0], lambda _c, _i, _x, _y: 1)
        else:
            context.parallel([lambda _c: 1])
        return "done"

    result = _run(handler)

    assert result.status is InvocationStatus.SUCCEEDED
    assert created[_hashed("1")] == "1"
    assert created[_hashed(f"{_hashed('1')}-0")] == "1-0"


def test_dag_in_explicit_id_map_uses_caller_logical_chain() -> None:
    captured: dict[str, Any] = {}

    def run_item(child: Any, _item: Any, _index: int, _items: Any) -> int:
        captured["branch_step_prefix"] = child._step_id_prefix  # noqa: SLF001
        with pytest.raises(ChildContextError):
            dag(child, _register_container_task(captured), name="inner")
        captured["dag_step_prefix"] = captured["d"]._context._step_id_prefix  # noqa: SLF001
        return 1

    def handler(_event: Any, context: Any) -> str:
        context._map_with_explicit_id(  # noqa: SLF001
            "container", [0], run_item, name="map"
        )
        return "done"

    result = _run(handler)

    assert result.status is InvocationStatus.SUCCEEDED
    _assert_container_dag_ids(captured, "container", _hashed("container"))


def test_dag_in_explicit_id_parallel_uses_caller_logical_chain() -> None:
    captured: dict[str, Any] = {}

    def run_branch(child: Any) -> int:
        captured["branch_step_prefix"] = child._step_id_prefix  # noqa: SLF001
        with pytest.raises(ChildContextError):
            dag(child, _register_container_task(captured), name="inner")
        captured["dag_step_prefix"] = captured["d"]._context._step_id_prefix  # noqa: SLF001
        return 1

    def handler(_event: Any, context: Any) -> str:
        context._parallel_with_explicit_id(  # noqa: SLF001
            "container", [run_branch], name="parallel"
        )
        return "done"

    result = _run(handler)

    assert result.status is InvocationStatus.SUCCEEDED
    _assert_container_dag_ids(captured, "container", _hashed("container"))


def test_retained_handle_mutations_fail_after_registration_closes() -> None:
    captured: dict[str, Any] = {}
    seen: list[str] = []

    def register(d: DagContext) -> None:
        captured["first"] = d.step(lambda _deps, _ctx: 1, name="first")
        captured["second"] = d.step(lambda _deps, _ctx: 2, name="second")

    def handler(_event: Any, context: Any) -> None:
        with pytest.raises(ChildContextError) as exc_info:
            dag(context, register, name="test_dag")
        _assert_registration_reached_scheduler(exc_info)
        try:
            captured["first"].after(captured["second"])
        except DagRegistrationClosedError:
            seen.append("after")
        try:
            captured["first"].trigger_rule(TriggerRule.ALL_SUCCESS)
        except DagRegistrationClosedError:
            seen.append("trigger_rule")

    result = _run(handler)

    # The caller caught both errors, and the execution still fails.
    assert result.status is InvocationStatus.FAILED
    assert result.error is not None
    assert type(result.error.to_durable_operation_error()) is DagRegistrationClosedError
    assert seen == ["after", "trigger_rule"]
    assert captured["first"]._after == ()  # noqa: SLF001
    assert captured["first"]._trigger_rule is TriggerRule.ALL_SUCCESS  # noqa: SLF001


def test_task_ids_are_name_scoped_and_hashed() -> None:
    captured: dict[str, Any] = {}

    def register(d: DagContext) -> None:
        captured["d"] = d
        captured["first"] = d.step(lambda _deps, _ctx: 1, name="first")
        captured["second"] = d.step(lambda _deps, _ctx: 2, name="second")

    def handler(_event: Any, context: Any) -> None:
        with pytest.raises(ChildContextError) as exc_info:
            dag(context, register, name="test_dag")
        _assert_registration_reached_scheduler(exc_info)

    result = _run(handler)

    assert result.status is InvocationStatus.SUCCEEDED
    dag_id = captured["d"]._logical_dag_id  # noqa: SLF001
    assert dag_id == "1"
    assert captured["first"].logical_id == f"{dag_id}-DAG_NODE_T_first"
    assert captured["first"].task_id == _hashed(f"{dag_id}-DAG_NODE_T_first")
    assert captured["second"].task_id == _hashed(f"{dag_id}-DAG_NODE_T_second")
    assert captured["first"].task_id != captured["second"].task_id


def test_start_runs_operation_under_handle_task_id() -> None:
    captured: dict[str, Any] = {}

    def register(d: DagContext) -> None:
        upstream = d.step(lambda _deps, _ctx: 1, name="upstream")
        captured["upstream"] = upstream

        def consume(deps: Any, _ctx: Any) -> int:
            captured["received"] = deps[upstream]
            return deps[upstream]

        captured["handle"] = d.step(
            consume,
            name="a",
            deps=[upstream],
            config=StepConfig(sub_type="DagStep"),
        )

    def handler(_event: Any, context: Any) -> str:
        with pytest.raises(ChildContextError) as exc_info:
            dag(context, register, name="test_dag")
        _assert_registration_reached_scheduler(exc_info)
        handle = captured["handle"]
        start = handle._start  # noqa: SLF001
        assert start is not None
        start(context, handle.logical_id, {captured["upstream"]: 41})
        return "done"

    result = _run(handler)

    handle = captured["handle"]
    assert handle.logical_id == "1-DAG_NODE_T_a"
    assert handle.task_id == _hashed("1-DAG_NODE_T_a")
    assert captured["received"] == 41
    started = next(op for op in result.operations if op.name == "a")
    assert started.operation_id == handle.task_id
    assert started.sub_type == "DagStep"


def test_after_rejects_foreign_handle() -> None:
    def register(d: DagContext) -> None:
        a = d.step(lambda _deps, _ctx: 1, name="a")
        a.after(_foreign_handle())

    def handler(_event: Any, context: Any) -> None:
        dag(context, register, name="test_dag")

    result = _run(handler)

    assert result.status is InvocationStatus.FAILED
    dag_operation = result.operations[0]
    assert dag_operation.error is not None
    rebuilt = dag_operation.error.to_durable_operation_error()
    assert type(rebuilt) is DagForeignDependencyError


def test_unsupported_default_trigger_rule_fails_registration() -> None:
    def register(d: DagContext) -> None:
        d.step(lambda _deps, _ctx: 1, name="a")

    def handler(_event: Any, context: Any) -> None:
        dag(
            context,
            register,
            name="test_dag",
            config=DagConfig(default_trigger_rule=TriggerRule.ALL_DONE),
        )

    result = _run(handler)

    assert result.status is InvocationStatus.FAILED
    dag_operation = result.operations[0]
    assert dag_operation.child_operations == []
    assert dag_operation.error is not None
    assert dag_operation.error.type == (
        f"{DagInvalidTriggerRuleError.__module__}."
        f"{DagInvalidTriggerRuleError.__qualname__}"
    )
