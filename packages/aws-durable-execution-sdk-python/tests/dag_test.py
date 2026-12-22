"""Unit tests for the internal DAG registration path."""

from __future__ import annotations

import hashlib
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import Mock

import pytest

import aws_durable_execution_sdk_python as sdk
import aws_durable_execution_sdk_python.dag as dag_module
from aws_durable_execution_sdk_python.dag import (
    DagConfig,
    DagContext,
    Deps,
    TaskHandle,
    TriggerRule,
    _DagNotImplementedError,
)
from aws_durable_execution_sdk_python.exceptions import (
    DagCycleError,
    DagDuplicateTaskError,
    DagForeignDependencyError,
    DagInvalidTaskNameError,
    DagInvalidTriggerRuleError,
    DagRegistrationClosedError,
    DurableOperationError,
)
from aws_durable_execution_sdk_python.execution import durable_execution
from aws_durable_execution_sdk_python.identifier import OperationIdNamespace
from aws_durable_execution_sdk_python.lambda_service import (
    ErrorObject,
    OperationSubType,
)
from aws_durable_execution_sdk_python.plugin import PluginExecutor
from aws_durable_execution_sdk_python.state import ExecutionState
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
        SimpleNamespace(  # type: ignore[arg-type]
            _logical_operation_id="1",
            state=SimpleNamespace(record_execution_fatal_error=lambda _error: None),
        ),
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


@pytest.mark.parametrize(
    "error_type",
    [
        DagInvalidTaskNameError,
        DagDuplicateTaskError,
        DagForeignDependencyError,
        DagCycleError,
        DagInvalidTriggerRuleError,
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


def test_late_registration_error_reconstructs_from_checkpoint() -> None:
    error = ErrorObject.from_exception(DagRegistrationClosedError("closed"))

    rebuilt = error.to_durable_operation_error()

    assert type(rebuilt) is DagRegistrationClosedError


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
    with pytest.raises(DagInvalidTriggerRuleError):
        handle.trigger_rule(TriggerRule.ALL_DONE)
    with pytest.raises(DagInvalidTriggerRuleError):
        handle.trigger_rule(cast(Any, "NOT_A_RULE"))


def test_task_rejects_registration_after_close() -> None:
    recorded: list[BaseException] = []
    d = DagContext(
        SimpleNamespace(  # type: ignore[arg-type]
            _logical_operation_id="1",
            state=SimpleNamespace(record_execution_fatal_error=recorded.append),
        ),
        name="test_dag",
        config=DagConfig(),
    )
    d._closed = True  # noqa: SLF001

    with pytest.raises(DagRegistrationClosedError):
        dag_module._task(  # noqa: SLF001
            d, "late", (), None, lambda _context, _logical_id, _resolved: 1
        )

    assert [type(error) for error in recorded] == [DagRegistrationClosedError]
    assert d._handles == []  # noqa: SLF001


def test_nested_logical_id_does_not_contain_hashed_ancestor() -> None:
    root = OperationIdNamespace()
    child = OperationIdNamespace(root.create_id_for_step(1), "1")

    assert child.create_logical_id_for_step(1) == "1-1"
    assert child.create_id_for_step(1) == _hashed(f"{root.create_id_for_step(1)}-1")


def test_execution_fatal_error_keeps_the_first_error() -> None:
    state = ExecutionState(
        durable_execution_arn="arn:test:execution/exec1",
        initial_checkpoint_token="token",  # noqa: S106
        operations={},
        service_client=Mock(),
        plugin_executor=PluginExecutor(plugins=None),
    )
    first = DagRegistrationClosedError("first")
    second = DagCycleError("second")

    state.record_execution_fatal_error(first)
    state.record_execution_fatal_error(second)

    assert state.execution_fatal_error is first


def test_first_registration_error_is_raised_at_validation() -> None:
    d = _open_dag()
    d.step(lambda _deps, _ctx: 1, name="same")
    with pytest.raises(DagDuplicateTaskError):
        d.step(lambda _deps, _ctx: 2, name="same")
    with pytest.raises(DagInvalidTaskNameError):
        d.step(lambda _deps, _ctx: 3, name="bad-name")

    with pytest.raises(DagDuplicateTaskError):
        d._validate_registration()  # noqa: SLF001


def test_dag_operation_subtype_is_marked_experimental() -> None:
    assert OperationSubType.DAG.value == "Dag"
    assert "DAG: Experimental; may change or be removed in a future release." in (
        OperationSubType.__doc__ or ""
    )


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
        "DagInvalidTriggerRuleError",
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
    assert not hasattr(dag_module, "task")
    assert callable(dag_module._task)  # noqa: SLF001


def test_dag_config_defaults() -> None:
    config = DagConfig()

    assert config.max_concurrency is None
    assert config.default_trigger_rule is TriggerRule.ALL_SUCCESS
