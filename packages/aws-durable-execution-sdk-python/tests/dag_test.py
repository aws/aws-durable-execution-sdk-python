"""Unit tests for the internal DAG registration path."""

from __future__ import annotations

import hashlib
from types import SimpleNamespace
from typing import Any, cast

import pytest

import aws_durable_execution_sdk_python as sdk
import aws_durable_execution_sdk_python.dag as dag_module
from aws_durable_execution_sdk_python.dag import (
    DagConfig,
    DagContext,
    Deps,
    TaskHandle,
    _DagNotImplementedError,
)
from aws_durable_execution_sdk_python.exceptions import (
    DagCycleError,
    DagDuplicateTaskError,
    DagForeignDependencyError,
    DagInvalidTaskNameError,
    DagRegistrationClosedError,
    DurableOperationError,
)
from aws_durable_execution_sdk_python.execution import durable_execution
from aws_durable_execution_sdk_python.identifier import OperationIdNamespace
from aws_durable_execution_sdk_python.lambda_service import (
    ErrorObject,
    OperationSubType,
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


def test_task_rejects_registration_after_close() -> None:
    d = _open_dag()
    d._closed = True  # noqa: SLF001

    with pytest.raises(DagRegistrationClosedError):
        dag_module._task(  # noqa: SLF001
            d, "late", (), None, lambda _context, _logical_id, _resolved: 1
        )

    assert d._handles == []  # noqa: SLF001


def _raise_in_register(d: DagContext) -> None:
    d.step(lambda _deps, _ctx: 1, name="a")
    msg = "register failed"
    raise ValueError(msg)


def _cycle_in_register(d: DagContext) -> None:
    a = d.step(lambda _deps, _ctx: 1, name="a")
    a.after(a)


@pytest.mark.parametrize(
    ("register", "error_type"),
    [(_raise_in_register, ValueError), (_cycle_in_register, DagCycleError)],
)
def test_registration_closes_when_register_or_cycle_check_raises(
    register: Any,
    error_type: type[Exception],
) -> None:
    captured: dict[str, DagContext] = {}

    def capture(d: DagContext) -> None:
        captured["d"] = d
        register(d)

    child = SimpleNamespace(_logical_operation_id="1")
    context = SimpleNamespace(
        _run_in_child_context=lambda body, *_args: body(child),
    )

    with pytest.raises(error_type):
        dag_module.dag(context, capture, name="test_dag")  # type: ignore[arg-type]

    with pytest.raises(DagRegistrationClosedError):
        captured["d"].step(lambda _deps, _ctx: 2, name="late")


def test_registration_is_closed_when_cycle_check_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    closed_during_check: list[bool] = []

    def record_closed(self: DagContext) -> None:
        closed_during_check.append(self._closed)  # noqa: SLF001

    monkeypatch.setattr(DagContext, "_validate_acyclic", record_closed)
    child = SimpleNamespace(_logical_operation_id="1")
    context = SimpleNamespace(
        _run_in_child_context=lambda body, *_args: body(child),
    )

    with pytest.raises(_DagNotImplementedError):
        dag_module.dag(
            context,  # type: ignore[arg-type]
            lambda d: d.step(lambda _deps, _ctx: 1, name="a"),
            name="test_dag",
        )

    assert closed_during_check == [True]


def test_step_stores_run_if_on_handle() -> None:
    def run_if(_deps: Deps) -> bool:
        return True

    handle = _open_dag().step(lambda _deps, _ctx: 1, name="task", run_if=run_if)

    assert handle._run_if is run_if  # noqa: SLF001


def test_nested_logical_id_does_not_contain_hashed_ancestor() -> None:
    root = OperationIdNamespace()
    child = OperationIdNamespace(root.create_id_for_step(1), "1")

    assert child.create_logical_id_for_step(1) == "1-1"
    assert child.create_id_for_step(1) == _hashed(f"{root.create_id_for_step(1)}-1")


def test_caught_registration_error_does_not_stop_registration() -> None:
    d = _open_dag()
    d.step(lambda _deps, _ctx: 1, name="same")
    with pytest.raises(DagDuplicateTaskError):
        d.step(lambda _deps, _ctx: 2, name="same")

    d._validate_acyclic()  # noqa: SLF001

    assert len(d._handles) == 1  # noqa: SLF001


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
    assert not hasattr(dag_module, "task")
    assert callable(dag_module._task)  # noqa: SLF001


def test_dag_config_defaults() -> None:
    config = DagConfig()

    assert config.max_concurrency is None
