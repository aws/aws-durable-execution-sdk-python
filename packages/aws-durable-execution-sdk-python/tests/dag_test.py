"""Tests for the internal DAG registration path."""

from __future__ import annotations

import hashlib
from types import SimpleNamespace
from typing import Any, cast

import pytest

import aws_durable_execution_sdk_python as sdk
from aws_durable_execution_sdk_python.config import Duration
from aws_durable_execution_sdk_python.dag import (
    DagConfig,
    DagContext,
    Deps,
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
    DagRegistrationClosedError,
    DurableOperationError,
    ValidationError,
)
from aws_durable_execution_sdk_python.execution import durable_execution
from aws_durable_execution_sdk_python.lambda_service import (
    ErrorObject,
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


@pytest.mark.parametrize(
    ("register", "error_type"),
    [
        (_invalid_name_registration, DagInvalidTaskNameError),
        (_too_long_name_registration, DagInvalidTaskNameError),
        (_reserved_marker_name_registration, DagInvalidTaskNameError),
        (_duplicate_name_registration, DagDuplicateTaskError),
        (_foreign_dependency_registration, DagForeignDependencyError),
        (_cycle_registration, DagCycleError),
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
    ],
)
def test_registration_error_type_is_rebuilt_on_replay(
    register: Any,
    error_type: type[DurableOperationError],
) -> None:
    seen: list[type[BaseException]] = []

    def handler(_event: Any, context: Any) -> str:
        with pytest.raises(ChildContextError) as exc_info:
            dag(context, register, name="test_dag")
        assert exc_info.value.__cause__ is not None
        seen.append(type(exc_info.value.__cause__))
        # The wait suspends the first invocation. The second invocation
        # replays the failed DAG from its checkpoint.
        context.wait(Duration.from_seconds(1), name="tail")
        return "done"

    result = _run(handler)

    assert result.status is InvocationStatus.SUCCEEDED
    assert seen == [error_type, error_type]


def test_non_string_task_name_is_rejected() -> None:
    d = _open_dag()

    with pytest.raises(DagInvalidTaskNameError, match="Invalid DAG task name"):
        d.step(lambda _deps, _ctx: 1, name=cast(Any, 123))


def test_non_task_handle_dependency_is_rejected() -> None:
    d = _open_dag()

    with pytest.raises(
        DagForeignDependencyError,
        match="was not created by this DAG's registration",
    ):
        d.step(
            lambda _deps, _ctx: 1,
            name="task",
            deps=cast(Any, [["not", "a", "task", "handle"]]),
        )


def test_unregistered_handle_from_current_dag_is_rejected() -> None:
    d = _open_dag()
    d.step(lambda _deps, _ctx: 1, name="a")
    unregistered: TaskHandle[Any] = TaskHandle(
        name="unregistered",
        task_id="unregistered",
        logical_id="unregistered",
        dag=d,
    )

    with pytest.raises(
        DagForeignDependencyError,
        match="was not created by this DAG's registration",
    ):
        d.step(lambda _deps, _ctx: 2, name="task", deps=[unregistered])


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

    assert result.status is InvocationStatus.SUCCEEDED
    assert seen == [DagRegistrationClosedError, DagRegistrationClosedError]


@pytest.mark.parametrize(
    "error_type",
    [
        DagInvalidTaskNameError,
        DagDuplicateTaskError,
        DagForeignDependencyError,
        DagCycleError,
        DagRegistrationClosedError,
    ],
)
def test_dag_errors_reconstruct_from_checkpoint_error_fields(
    error_type: type[DurableOperationError],
) -> None:
    original = error_type("boom")

    error = ErrorObject.from_exception(original)
    rebuilt = error.to_durable_operation_error()

    assert type(rebuilt) is error_type
    assert rebuilt.message == "boom"
    assert error.type == f"{error_type.__module__}.{error_type.__qualname__}"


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

    assert result.status is InvocationStatus.SUCCEEDED
    assert seen == [DagRegistrationClosedError, DagRegistrationClosedError]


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

    assert result.status is InvocationStatus.SUCCEEDED
    assert seen == ["after", "trigger_rule"]
    assert captured["first"]._after == ()  # noqa: SLF001
    assert captured["first"]._trigger_rule is TriggerRule.ALL_SUCCESS  # noqa: SLF001


def test_late_registration_error_reconstructs_from_checkpoint() -> None:
    error = ErrorObject.from_exception(DagRegistrationClosedError("closed"))

    rebuilt = error.to_durable_operation_error()

    assert type(rebuilt) is DagRegistrationClosedError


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
        captured["handle"] = d.step(lambda _deps, _ctx: 1, name="a")

    def handler(_event: Any, context: Any) -> str:
        with pytest.raises(ChildContextError) as exc_info:
            dag(context, register, name="test_dag")
        _assert_registration_reached_scheduler(exc_info)
        handle = captured["handle"]
        start = handle._start  # noqa: SLF001
        assert start is not None
        start(context, handle.logical_id, {})
        return "done"

    result = _run(handler)

    handle = captured["handle"]
    assert handle.logical_id == "1-DAG_NODE_T_a"
    assert handle.task_id == _hashed("1-DAG_NODE_T_a")
    started = next(op for op in result.operations if op.name == "a")
    assert started.operation_id == handle.task_id


def test_step_callback_receives_deps_accessor() -> None:
    handle: TaskHandle[int] = TaskHandle(
        name="a",
        task_id="a",
        logical_id="a",
        dag=_open_dag(),
    )
    deps = Deps({handle: 42})

    assert deps[handle] == 42
    with pytest.raises(KeyError):
        _ = Deps()[handle]


def test_only_all_success_trigger_rule_is_accepted() -> None:
    handle: TaskHandle[int] = TaskHandle(
        name="a",
        task_id="a",
        logical_id="a",
        dag=_open_dag(),
    )

    assert handle.trigger_rule(TriggerRule.ALL_SUCCESS) is handle
    with pytest.raises(ValidationError):
        handle.trigger_rule(TriggerRule.ALL_DONE)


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


def test_dag_internals_are_not_public() -> None:
    for name in (
        "task",
        "DagContext",
        "TaskHandle",
        "DagConfig",
        "Deps",
        "TriggerRule",
        "DagRegistrationClosedError",
        "DagInvalidTaskNameError",
        "DagDuplicateTaskError",
        "DagForeignDependencyError",
        "DagCycleError",
    ):
        assert not hasattr(sdk, name), name
    # Importing the internal module sets a package attribute, but the entry
    # point must not bind the function or list it in __all__.
    assert "dag" not in sdk.__all__
    assert not callable(getattr(sdk, "dag", None))
    assert not hasattr(sdk.DurableContext, "dag")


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
        f"{ValidationError.__module__}.{ValidationError.__qualname__}"
    )


def test_dag_config_defaults() -> None:
    config = DagConfig()

    assert config.max_concurrency is None
    assert config.default_trigger_rule is TriggerRule.ALL_SUCCESS
