"""Internal DAG registration path.

Experimental; may change or be removed in a future release.

This module is not exported from the package entry point yet. It registers
and validates tasks only; no task runs.
"""

from __future__ import annotations

import re
from collections import deque
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Generic, NoReturn, TypeVar, cast

from aws_durable_execution_sdk_python.config import (
    CompletionConfig,
    NestingType,
    StepConfig,
)
from aws_durable_execution_sdk_python.context import DurableContext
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
from aws_durable_execution_sdk_python.identifier import OperationIdNamespace
from aws_durable_execution_sdk_python.lambda_service import OperationSubType
from aws_durable_execution_sdk_python.types import StepContext


if TYPE_CHECKING:
    from collections.abc import Callable, Mapping, Sequence

T = TypeVar("T")

_TASK_NAME_PATTERN = re.compile(r"^[a-zA-Z0-9_]+$")
_TASK_NAME_MAX_LENGTH = 100
_DAG_NODE_MARKER = "DAG_NODE_T_"
_DAG_ERROR_TYPES: tuple[type[DurableOperationError], ...] = (
    DagInvalidTaskNameError,
    DagDuplicateTaskError,
    DagForeignDependencyError,
    DagCycleError,
    DagInvalidTriggerRuleError,
    DagRegistrationClosedError,
)


class TriggerRule(StrEnum):
    """Trigger rules for DAG tasks.

    Experimental; may change or be removed in a future release.
    """

    ALL_SUCCESS = "ALL_SUCCESS"
    ALL_FAILED = "ALL_FAILED"
    ALL_DONE = "ALL_DONE"
    ANY_SUCCESS = "ANY_SUCCESS"
    ANY_FAILED = "ANY_FAILED"
    NONE_FAILED = "NONE_FAILED"


@dataclass(frozen=True)
class DagConfig:
    """Configuration for a DAG.

    Experimental; may change or be removed in a future release.

    Args:
        max_concurrency: Maximum number of task operations running at once.
            Defaults to 40 when omitted. Values below 1 are invalid.
        completion_config: Early-completion rules.
        default_trigger_rule: Default rule for tasks without an explicit rule.
        nesting: Default nesting for map and parallel tasks.
    """

    max_concurrency: int | None = None
    completion_config: CompletionConfig = field(default_factory=CompletionConfig)
    default_trigger_rule: TriggerRule = TriggerRule.ALL_SUCCESS
    nesting: NestingType = NestingType.NESTED


class TaskHandle(Generic[T]):
    """A registered DAG task.

    Experimental; may change or be removed in a future release.
    """

    def __init__(
        self,
        *,
        name: str,
        task_id: str,
        logical_id: str,
        dag: DagContext,
        deps: tuple[TaskHandle[Any], ...] = (),
        run_if: Callable[[Deps], bool] | None = None,
        start: Callable[[DurableContext, str, Mapping[TaskHandle[Any], Any]], T]
        | None = None,
    ) -> None:
        self.name: str = name
        self.task_id: str = task_id
        self.logical_id: str = logical_id
        self._dag: DagContext = dag
        self._deps: tuple[TaskHandle[Any], ...] = deps
        self._after: tuple[TaskHandle[Any], ...] = ()
        self._trigger_rule: TriggerRule = TriggerRule.ALL_SUCCESS
        self._run_if: Callable[[Deps], bool] | None = run_if
        self._start: (
            Callable[[DurableContext, str, Mapping[TaskHandle[Any], Any]], T] | None
        ) = start

    def after(self, *deps: TaskHandle[Any]) -> TaskHandle[T]:
        """Add ordering-only dependencies and return this handle.

        Experimental; may change or be removed in a future release.
        """
        self._dag._require_open()  # noqa: SLF001
        self._after = (*self._after, *deps)
        return self

    def trigger_rule(self, rule: TriggerRule) -> TaskHandle[T]:
        """Set the trigger rule.

        Experimental; may change or be removed in a future release.

        Only ``ALL_SUCCESS`` is accepted until the scheduler supports the other
        rules.
        """
        self._dag._require_open()  # noqa: SLF001
        if rule is not TriggerRule.ALL_SUCCESS:
            msg = (
                f"Unsupported trigger rule {rule!r} for DAG task "
                f"{self.name!r}. Only ALL_SUCCESS is supported in this release."
            )
            self._dag._raise_registration_error(  # noqa: SLF001
                DagInvalidTriggerRuleError(msg)
            )
        self._trigger_rule = rule
        return self


class Deps:
    """Read-only, handle-keyed view of successful dependency results.

    Experimental; may change or be removed in a future release.

    A ``FAILED`` or ``SKIPPED`` dependency has no entry, so reading it raises
    ``KeyError``.
    """

    def __init__(self, values: Mapping[TaskHandle[Any], Any] | None = None) -> None:
        self._values: dict[TaskHandle[Any], Any] = dict(values or {})

    def __getitem__(self, handle: TaskHandle[T]) -> T:
        """Return a successful dependency's value.

        Experimental; may change or be removed in a future release.

        A missing or unsuccessful dependency raises ``KeyError``.
        """
        return self._values[handle]


class DagContext:
    """The registration context passed to a DAG's ``register`` callback.

    Experimental; may change or be removed in a future release.

    Inside ``register`` and inside a task, use only ``d`` and the context that
    the task receives. An operation on an outer context is a developer error.
    The SDK does not check for it.
    """

    def __init__(
        self,
        context: DurableContext,
        *,
        name: str,
        config: DagConfig,
    ) -> None:
        self._context: DurableContext = context
        self._name: str = name
        self._config: DagConfig = config
        self._closed: bool = False
        self._handles: list[TaskHandle[Any]] = []
        self._handle_set: set[TaskHandle[Any]] = set()
        self._names: set[str] = set()
        self._first_error: DurableOperationError | None = None
        # The DAG runs as a child context, which always carries its logical id.
        self._logical_dag_id: str = cast(
            str,
            context._logical_operation_id,  # noqa: SLF001
        )

    def _raise_registration_error(self, error: DurableOperationError) -> NoReturn:
        if self._first_error is None:
            self._first_error = error
        raise error

    def _require_open(self) -> None:
        if self._closed:
            msg = (
                f"DAG {self._name!r} registration is closed. Call task methods "
                "on the DAG context only while register is running."
            )
            error = DagRegistrationClosedError(msg)
            # A caller can catch this error. Record it so the execution still
            # fails.
            self._context.state.record_execution_fatal_error(error)
            raise error

    def _task_ids(self, name: str) -> tuple[str, str]:
        logical_id: str = f"{self._logical_dag_id}-{_DAG_NODE_MARKER}{name}"
        operation_id: str = (
            OperationIdNamespace()._create_id_for_explicit_id(logical_id)  # noqa: SLF001
        )
        return logical_id, operation_id

    def _validate_dependency(self, dep: TaskHandle[Any]) -> None:
        if not isinstance(dep, TaskHandle) or dep not in self._handle_set:
            msg = (
                f"DAG {self._name!r} task dependency {dep!r} was not created by "
                "this DAG's registration."
            )
            self._raise_registration_error(DagForeignDependencyError(msg))

    def _validate_task_name(self, name: str) -> None:
        if (
            not isinstance(name, str)
            or len(name) > _TASK_NAME_MAX_LENGTH
            or _TASK_NAME_PATTERN.fullmatch(name) is None
            or _DAG_NODE_MARKER in name
        ):
            msg = (
                f"Invalid DAG task name {name!r}. A task name must be 1 to "
                f"{_TASK_NAME_MAX_LENGTH} characters, match ^[a-zA-Z0-9_]+$, and "
                f"not contain {_DAG_NODE_MARKER!r}."
            )
            self._raise_registration_error(DagInvalidTaskNameError(msg))

    def step(
        self,
        func: Callable[[Deps, StepContext], T],
        *,
        name: str,
        deps: Sequence[TaskHandle[Any]] = (),
        config: StepConfig | None = None,
        run_if: Callable[[Deps], bool] | None = None,
    ) -> TaskHandle[T]:
        """Register one step task.

        Experimental; may change or be removed in a future release.
        """
        deps_tuple: tuple[TaskHandle[Any], ...] = tuple(deps)

        def start(
            context: DurableContext,
            logical_id: str,
            resolved: Mapping[TaskHandle[Any], Any],
        ) -> T:
            return context._step_with_explicit_id(  # noqa: SLF001
                logical_id,
                lambda step_context: func(Deps(resolved), step_context),
                name=name,
                config=config,
            )

        return _task(
            self,
            name,
            deps_tuple,
            config,
            start,
            run_if=run_if,
        )

    def _validate_registration(self) -> None:
        if self._first_error is not None:
            raise self._first_error
        for handle in self._handles:
            for dep in handle._after:  # noqa: SLF001
                self._validate_dependency(dep)

        self._validate_acyclic()

    def _validate_acyclic(self) -> None:
        indegree: dict[TaskHandle[Any], int] = dict.fromkeys(self._handles, 0)
        dependents: dict[TaskHandle[Any], list[TaskHandle[Any]]] = {
            handle: [] for handle in self._handles
        }
        for handle in self._handles:
            upstream: set[TaskHandle[Any]] = {
                *handle._deps,  # noqa: SLF001
                *handle._after,  # noqa: SLF001
            }
            indegree[handle] = len(upstream)
            for dep in upstream:
                dependents[dep].append(handle)

        ready: deque[TaskHandle[Any]] = deque(
            handle for handle in self._handles if indegree[handle] == 0
        )
        visited: int = 0
        while ready:
            current: TaskHandle[Any] = ready.popleft()
            visited += 1
            for dependent in dependents[current]:
                indegree[dependent] -= 1
                if indegree[dependent] == 0:
                    ready.append(dependent)

        if visited != len(self._handles):
            msg = f"DAG {self._name!r} contains a dependency cycle."
            self._raise_registration_error(DagCycleError(msg))


def _task(
    d: DagContext,
    name: str,
    deps: Sequence[TaskHandle[Any]],
    config: StepConfig | None,
    start: Callable[[DurableContext, str, Mapping[TaskHandle[Any], Any]], T],
    *,
    run_if: Callable[[Deps], bool] | None = None,
) -> TaskHandle[T]:
    """Register one task through the shared internal path.

    ``start`` receives the logical task ID and runs the native operation under
    it through the explicit-ID path. The scheduler calls
    ``start(context, handle.logical_id, resolved)`` at execution time. It never
    runs during registration.
    """
    d._require_open()  # noqa: SLF001
    d._validate_task_name(name)  # noqa: SLF001
    if name in d._names:  # noqa: SLF001
        msg = f"Duplicate task name {name!r} in DAG {d._name!r}."  # noqa: SLF001
        d._raise_registration_error(DagDuplicateTaskError(msg))  # noqa: SLF001
    for dep in deps:
        d._validate_dependency(dep)  # noqa: SLF001
    if (
        d._config.default_trigger_rule is not TriggerRule.ALL_SUCCESS  # noqa: SLF001
    ):
        msg = (
            f"Unsupported default trigger rule "
            f"{d._config.default_trigger_rule!r} for DAG {d._name!r}. "  # noqa: SLF001
            "Only ALL_SUCCESS is supported in this release."
        )
        d._raise_registration_error(  # noqa: SLF001
            DagInvalidTriggerRuleError(msg)
        )

    logical_id, task_id = d._task_ids(name)  # noqa: SLF001
    handle: TaskHandle[T] = TaskHandle(
        name=name,
        task_id=task_id,
        logical_id=logical_id,
        dag=d,
        deps=tuple(deps),
        run_if=run_if,
        start=start,
    )
    d._handles.append(handle)  # noqa: SLF001
    d._handle_set.add(handle)  # noqa: SLF001
    d._names.add(name)  # noqa: SLF001
    return handle


class _DagNotImplementedError(NotImplementedError):
    """Placeholder until the scheduler is implemented."""


def dag(
    context: DurableContext,
    register: Callable[[DagContext], object | None],
    *,
    name: str,
    config: DagConfig | None = None,
) -> Any:
    """Register and validate a DAG, then fail because the scheduler is not implemented yet.

    Experimental; may change or be removed in a future release.

    The DAG runs as a child context with subtype ``Dag``. Registration closes
    when ``register`` returns. Inside ``register`` and inside a task, use only
    ``d`` and the context that the task receives. An operation on an outer
    context is a developer error. The SDK does not check for it.
    """
    dag_config: DagConfig = config or DagConfig()

    def body(child_context: DurableContext) -> NoReturn:
        d = DagContext(child_context, name=name, config=dag_config)
        try:
            register(d)
            d._validate_registration()  # noqa: SLF001
        finally:
            d._closed = True  # noqa: SLF001
        msg = "DAG execution is not implemented yet."
        raise _DagNotImplementedError(msg)

    # run_in_child_context is generic and raises ChildContextError with the
    # inner failure on __cause__; translate DAG failures here, at the call
    # site, so the DAG type re-fires identically on replay. Other failures keep
    # the native ChildContextError wrapper.
    try:
        return context._run_in_child_context(  # noqa: SLF001
            body,
            name,
            None,
            OperationSubType.DAG.value,
        )
    except ChildContextError as e:
        inner: BaseException | None = e.__cause__
        if isinstance(inner, _DAG_ERROR_TYPES):
            raise inner
        raise
