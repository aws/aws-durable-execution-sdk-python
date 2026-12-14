"""End-to-end regression tests for terminal STEP replay telemetry suppression."""

from __future__ import annotations

import json
import threading
from typing import Any

import pytest
from aws_durable_execution_sdk_python import DurableContext, durable_execution
from aws_durable_execution_sdk_python.config import (
    CallbackConfig,
    Duration,
    StepConfig,
)
from aws_durable_execution_sdk_python.exceptions import InvocationError, StepError
from aws_durable_execution_sdk_python.execution import InvocationStatus
from aws_durable_execution_sdk_python.lambda_service import OperationStatus
from aws_durable_execution_sdk_python.plugin import (
    DurableInstrumentationPlugin,
    InvocationStartInfo,
    OperationEndInfo,
    OperationType,
)
from aws_durable_execution_sdk_python.retries import RetryPresets
from aws_durable_execution_sdk_python_testing.executor import Executor
from aws_durable_execution_sdk_python_testing.runner import DurableFunctionTestRunner
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import StatusCode

from aws_durable_execution_sdk_python_otel import (
    ExecutionOtelPluginFactory,
    InvocationOtelPluginFactory,
    OtelPluginConfig,
)


@pytest.fixture(autouse=True)
def _no_retry_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(Executor, "RETRY_BACKOFF_SECONDS", 0)
    monkeypatch.delenv("DURABLE_EXECUTION_PLUGINS", raising=False)


def _otel_setup(
    view: type[ExecutionOtelPluginFactory] | type[InvocationOtelPluginFactory],
):
    provider = TracerProvider()
    exporter = InMemorySpanExporter()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    factory = view(
        OtelPluginConfig(
            tracer_provider=provider,
            enrich_logger=False,
            context_extractor=lambda _: None,
        )
    )
    return provider, exporter, factory


def _step_spans(spans: tuple[ReadableSpan, ...] | list[ReadableSpan], name: str):
    return [
        span
        for span in spans
        if span.name == name
        and span.attributes is not None
        and span.attributes.get("durable.operation.type") == OperationType.STEP.value
    ]


def _attempt_spans(spans: tuple[ReadableSpan, ...] | list[ReadableSpan], name: str):
    return [span for span in spans if span.name.startswith(f"{name} attempt ")]


@pytest.mark.parametrize(
    "view", [ExecutionOtelPluginFactory, InvocationOtelPluginFactory]
)
def test_succeeded_step_not_reexported_on_invocation_retry(
    view: type[ExecutionOtelPluginFactory] | type[InvocationOtelPluginFactory],
) -> None:
    provider, exporter, factory = _otel_setup(view)
    step_runs: list[str] = []
    attempts: list[int] = []
    start_updated_names: list[set[str]] = []
    end_events: list[tuple[str, OperationStatus]] = []

    class Observer(DurableInstrumentationPlugin):
        def on_invocation_start(self, info: InvocationStartInfo) -> None:
            start_updated_names.append(
                {op.name or op.operation_id for op in info.updated_operations.values()}
            )

        def on_operation_end(self, info: OperationEndInfo) -> None:
            if info.name:
                end_events.append((info.name, info.status))

    class ObserverFactory:
        def create_plugin(self, _info: InvocationStartInfo) -> Observer:
            return Observer()

    def step_a(_ctx: Any) -> str:
        step_runs.append("A")
        return "value-a"

    def handler(_event: Any, context: DurableContext) -> str:
        attempts.append(1)
        value = context.step(step_a, name="step-a")
        if len(attempts) == 1:
            raise InvocationError("transient invocation failure")
        return value

    try:
        with DurableFunctionTestRunner(
            handler=durable_execution(handler, plugins=[factory, ObserverFactory()]),
            poll_interval=0.01,
        ) as runner:
            result = runner.run(input="{}", execution_timeout=15)

        assert result.status is InvocationStatus.SUCCEEDED
        assert result.result is not None and json.loads(result.result) == "value-a"
        assert step_runs == ["A"]
        assert len(attempts) == 2
        # Invocation 2 received step-a in UpdatedOperationIds and generic
        # plugins still received its terminal update notification.
        assert "step-a" in start_updated_names[1]
        assert end_events.count(("step-a", OperationStatus.SUCCEEDED)) == 2

        spans = exporter.get_finished_spans()
        assert len(_step_spans(spans, "step-a")) == 1
        assert len(_attempt_spans(spans, "step-a")) == 1
        invocations = [s for s in spans if s.name == "Invocation"]
        assert [
            s.attributes.get("durable.invocation.status")
            for s in invocations
            if s.attributes
        ] == [
            "RETRYING",
            "SUCCEEDED",
        ]
        (workflow,) = [s for s in spans if s.name == "Workflow"]
        assert workflow.status.status_code is StatusCode.OK
    finally:
        provider.shutdown()


@pytest.mark.parametrize(
    "view", [ExecutionOtelPluginFactory, InvocationOtelPluginFactory]
)
def test_failed_step_not_reexported_on_invocation_retry(
    view: type[ExecutionOtelPluginFactory] | type[InvocationOtelPluginFactory],
) -> None:
    provider, exporter, factory = _otel_setup(view)
    step_runs: list[str] = []
    attempts: list[int] = []
    caught_messages: list[str] = []

    def failing_step(_ctx: Any) -> str:
        step_runs.append("A")
        raise ValueError("permanent step error")

    def handler(_event: Any, context: DurableContext) -> str:
        attempts.append(1)
        try:
            context.step(
                failing_step,
                name="failed-step",
                config=StepConfig(retry_strategy=RetryPresets.none()),
            )
        except StepError as err:
            caught_messages.append(str(err))
        if len(attempts) == 1:
            raise InvocationError("retry after caught step failure")
        return "recovered"

    try:
        with DurableFunctionTestRunner(
            handler=durable_execution(handler, plugins=[factory]),
            poll_interval=0.01,
        ) as runner:
            result = runner.run(input="{}", execution_timeout=15)

        assert result.status is InvocationStatus.SUCCEEDED
        assert result.result is not None and json.loads(result.result) == "recovered"
        assert step_runs == ["A"]
        assert len(caught_messages) == 2

        spans = exporter.get_finished_spans()
        failed_spans = _step_spans(spans, "failed-step")
        assert len(failed_spans) == 1
        assert failed_spans[0].status.status_code is StatusCode.ERROR
        assert len(_attempt_spans(spans, "failed-step")) == 1
    finally:
        provider.shutdown()


@pytest.mark.parametrize(
    "view", [ExecutionOtelPluginFactory, InvocationOtelPluginFactory]
)
def test_custom_subtype_step_not_reexported_on_invocation_retry(
    view: type[ExecutionOtelPluginFactory] | type[InvocationOtelPluginFactory],
) -> None:
    provider, exporter, factory = _otel_setup(view)
    step_runs: list[str] = []
    attempts: list[int] = []

    def custom_step(_ctx: Any) -> str:
        step_runs.append("custom")
        return "ok"

    def handler(_event: Any, context: DurableContext) -> str:
        attempts.append(1)
        value = context.step(
            custom_step,
            name="custom-step",
            config=StepConfig(sub_type="CustomStepSubtype"),
        )
        if len(attempts) == 1:
            raise InvocationError("retry after custom step")
        return value

    try:
        with DurableFunctionTestRunner(
            handler=durable_execution(handler, plugins=[factory]),
            poll_interval=0.01,
        ) as runner:
            result = runner.run(input="{}", execution_timeout=15)

        assert result.status is InvocationStatus.SUCCEEDED
        assert step_runs == ["custom"]
        spans = exporter.get_finished_spans()
        custom_spans = _step_spans(spans, "custom-step")
        assert len(custom_spans) == 1
        assert (
            custom_spans[0].attributes is not None
            and custom_spans[0].attributes.get("durable.operation.subtype")
            == "CustomStepSubtype"
        )
        assert len(_attempt_spans(spans, "custom-step")) == 1
    finally:
        provider.shutdown()


@pytest.mark.parametrize(
    "view", [ExecutionOtelPluginFactory, InvocationOtelPluginFactory]
)
def test_nonterminal_step_retry_still_exports_completion_span(
    view: type[ExecutionOtelPluginFactory] | type[InvocationOtelPluginFactory],
) -> None:
    provider, exporter, factory = _otel_setup(view)
    step_attempts = 0

    def flaky_step(_ctx: Any) -> str:
        nonlocal step_attempts
        step_attempts += 1
        if step_attempts == 1:
            raise RuntimeError("transient step failure")
        return "step-ok"

    def handler(_event: Any, context: DurableContext) -> str:
        return context.step(
            flaky_step,
            name="flaky-step",
            config=StepConfig(retry_strategy=RetryPresets.default()),
        )

    try:
        with DurableFunctionTestRunner(
            handler=durable_execution(handler, plugins=[factory]),
            poll_interval=0.01,
        ) as runner:
            result = runner.run(input="{}", execution_timeout=15)

        assert result.status is InvocationStatus.SUCCEEDED
        assert result.result is not None and json.loads(result.result) == "step-ok"
        assert step_attempts == 2

        spans = exporter.get_finished_spans()
        step_spans = _step_spans(spans, "flaky-step")
        assert len(step_spans) >= 1
        assert any(
            s.attributes is not None
            and s.attributes.get("durable.operation.status") == "SUCCEEDED"
            for s in step_spans
        )
        attempt_spans = _attempt_spans(spans, "flaky-step")
        assert len(attempt_spans) == 2
    finally:
        provider.shutdown()


@pytest.mark.parametrize(
    "view", [ExecutionOtelPluginFactory, InvocationOtelPluginFactory]
)
def test_three_invocation_wait_resume_and_retry_control(
    view: type[ExecutionOtelPluginFactory] | type[InvocationOtelPluginFactory],
) -> None:
    provider, exporter, factory = _otel_setup(view)
    ran: list[str] = []
    attempts: list[int] = []
    start_updated_names: list[set[str]] = []

    class UpdateObserver(DurableInstrumentationPlugin):
        def on_invocation_start(self, info: InvocationStartInfo) -> None:
            start_updated_names.append(
                {op.name or op.operation_id for op in info.updated_operations.values()}
            )

    class UpdateObserverFactory:
        def create_plugin(self, _info: InvocationStartInfo) -> UpdateObserver:
            return UpdateObserver()

    def step_a(_ctx: Any) -> str:
        ran.append("A")
        return "a"

    def step_b(_ctx: Any) -> str:
        ran.append("B")
        return "b"

    def handler(_event: Any, context: DurableContext) -> str:
        attempts.append(1)
        a = context.step(step_a, name="step-a")
        context.wait(Duration.from_seconds(1), name="mid-wait")
        b = context.step(step_b, name="step-b")
        if len(attempts) == 2:
            raise InvocationError("fail after B on resume")
        return f"{a}-{b}"

    try:
        with DurableFunctionTestRunner(
            handler=durable_execution(
                handler, plugins=[factory, UpdateObserverFactory()]
            ),
            poll_interval=0.01,
        ) as runner:
            result = runner.run(input="{}", execution_timeout=15)

        assert result.status is InvocationStatus.SUCCEEDED
        assert result.result is not None and json.loads(result.result) == "a-b"
        assert ran == ["A", "B"]
        assert len(attempts) == 3
        # Invocation 3 replays step-a via the ordinary replay path (not listed in
        # UpdatedOperationIds) while step-b is listed in UpdatedOperationIds.
        assert "step-a" not in start_updated_names[2]
        assert "step-b" in start_updated_names[2]

        spans = exporter.get_finished_spans()
        assert len(_step_spans(spans, "step-a")) == 1
        assert len(_step_spans(spans, "step-b")) == 1
        assert len(_attempt_spans(spans, "step-a")) == 1
        assert len(_attempt_spans(spans, "step-b")) == 1
        wait_spans = [s for s in spans if s.name == "mid-wait"]
        assert any(
            s.attributes is not None
            and s.attributes.get("durable.operation.status") == "SUCCEEDED"
            for s in wait_spans
        )
        (workflow,) = [s for s in spans if s.name == "Workflow"]
        assert workflow.status.status_code is StatusCode.OK
    finally:
        provider.shutdown()


@pytest.mark.parametrize(
    "view", [ExecutionOtelPluginFactory, InvocationOtelPluginFactory]
)
def test_non_step_completions_on_resume_export_spans(
    view: type[ExecutionOtelPluginFactory] | type[InvocationOtelPluginFactory],
) -> None:
    provider, exporter, factory = _otel_setup(view)
    first_invocation_ended = threading.Event()
    callback_holder: list[str] = []

    class InvocationEndObserver(DurableInstrumentationPlugin):
        def on_invocation_end(self, _info: Any) -> None:
            if callback_holder:
                first_invocation_ended.set()

    class ObserverFactory:
        def create_plugin(self, _info: InvocationStartInfo) -> InvocationEndObserver:
            return InvocationEndObserver()

    def target(_event: Any, _context: Any) -> str:
        return "invoked"

    def handler(_event: Any, context: DurableContext) -> dict[str, Any]:
        cb = context.create_callback(name="ext-callback", config=CallbackConfig())
        if not callback_holder:
            callback_holder.append(cb.callback_id)
        cb_result = cb.result()
        invoked: Any = context.invoke("target-fn", {}, name="chained-op")
        return {"cb": cb_result, "invoked": invoked}

    try:
        with DurableFunctionTestRunner(
            handler=durable_execution(handler, plugins=[factory, ObserverFactory()]),
            poll_interval=0.01,
        ) as runner:
            runner.register_function("target-fn", target)
            arn = runner.run_async(input="{}")
            assert first_invocation_ended.wait(timeout=5)
            runner.send_callback_success(callback_holder[0], b"cb-done")
            result = runner.wait_for_result(arn, timeout=15)

        assert result.status is InvocationStatus.SUCCEEDED
        assert result.result is not None
        assert json.loads(result.result) == {"cb": "cb-done", "invoked": "invoked"}

        spans = exporter.get_finished_spans()
        cb_spans = [
            s
            for s in spans
            if s.name == "ext-callback"
            and s.attributes is not None
            and s.attributes.get("durable.operation.status") == "SUCCEEDED"
        ]
        invoke_spans = [
            s
            for s in spans
            if s.name == "chained-op"
            and s.attributes is not None
            and s.attributes.get("durable.operation.status") == "SUCCEEDED"
        ]
        assert len(cb_spans) >= 1
        assert len(invoke_spans) >= 1
    finally:
        provider.shutdown()
