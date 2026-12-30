"""Tests for the execution-view OpenTelemetry plugin (Workflow-rooted trace)."""

from __future__ import annotations

import logging
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import opentelemetry.context as otel_context
import pytest
from aws_durable_execution_sdk_python.lambda_service import (
    ErrorObject,
    OperationStatus,
    OperationSubType,
)
from aws_durable_execution_sdk_python.plugin import (
    InvocationEndInfo,
    InvocationStatus,
    InvocationStartInfo,
    OperationEndInfo,
    OperationInfo,
    OperationStartInfo,
    OperationType,
    UserFunctionEndInfo,
    UserFunctionOutcome,
    UserFunctionStartInfo,
)
from opentelemetry import baggage, trace
from opentelemetry.context import Context
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.sampling import ALWAYS_ON, ALWAYS_OFF, Sampler
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import (
    NonRecordingSpan,
    Span,
    SpanContext,
    SpanKind,
    TraceFlags,
    TraceState,
)

from aws_durable_execution_sdk_python_otel.deterministic_id_generator import (
    _to_otel_trace_id,
    derive_execution_root_span_id,
    derive_workflow_span_id,
    operation_id_to_span_id,
)
from aws_durable_execution_sdk_python_otel.execution_plugin import ExecutionOtelPlugin
from aws_durable_execution_sdk_python_otel.durable_parent_span import (
    DurableParentSpan,
)
from aws_durable_execution_sdk_python_otel.log_filter import OtelContextLogFilter
from aws_durable_execution_sdk_python_otel.otel_plugin_config import OtelPluginConfig


START_TIME = datetime(2024, 1, 2, 3, 4, 5, tzinfo=UTC)
END_TIME = datetime(2024, 1, 2, 3, 4, 6, tzinfo=UTC)
EXECUTION_ARN = "arn:aws:lambda:us-west-2:123456789012:function:workflow:$LATEST"


@pytest.fixture(autouse=True)
def _assert_otel_context_balanced():
    """Assert each test leaves the OTel thread-local context as it found it.

    The plugin pairs every context.attach() with a context.detach(), so no
    global reset is needed to keep tests isolated. Asserting the invariant here
    turns a plugin lifecycle leak into a test failure instead of hiding it.
    """
    before = otel_context.get_current()
    yield
    assert otel_context.get_current() == before, (
        "test leaked OTel context state: an attach() was not detached"
    )


def _create_plugin(
    context_extractor=lambda _: None,
    exporter: InMemorySpanExporter | None = None,
) -> tuple[ExecutionOtelPlugin, InMemorySpanExporter]:
    """Create an ExecutionOtelPlugin wired to an in-memory exporter.

    One plugin instance serves exactly one invocation, so a test that spans
    invocations creates a plugin per invocation and passes the same ``exporter``
    to each -- the way the SDK's factory hands successive invocations distinct
    instances that publish to one provider.
    """
    exporter = exporter if exporter is not None else InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    plugin = ExecutionOtelPlugin(
        OtelPluginConfig(
            tracer_provider=provider,
            context_extractor=context_extractor,
            enrich_logger=False,
        )
    )
    return plugin, exporter


def _invocation_start_info() -> InvocationStartInfo:
    return InvocationStartInfo(
        request_id="request-1",
        execution_arn=EXECUTION_ARN,
        execution_start_time=START_TIME,
        is_first_invocation=True,
    )


def _invocation_end_info(
    status: InvocationStatus = InvocationStatus.SUCCEEDED,
) -> InvocationEndInfo:
    return InvocationEndInfo(
        request_id="request-1",
        execution_arn=EXECUTION_ARN,
        execution_start_time=START_TIME,
        is_first_invocation=True,
        status=status,
        error=None,
    )


def test_operation_attributes_use_structural_user_function_marker():
    plugin, _ = _create_plugin()

    operation_attributes = plugin._operation_attributes(
        SimpleNamespace(
            operation_type=OperationType.STEP,
            status=OperationStatus.STARTED,
        )
    )
    assert (
        operation_attributes["durable.operation.status"]
        == OperationStatus.STARTED.value
    )

    user_function_attributes = plugin._operation_attributes(
        SimpleNamespace(
            operation_type=OperationType.STEP,
            status=OperationStatus.STARTED,
            is_replay_children=False,
        )
    )
    assert "durable.operation.status" not in user_function_attributes


@pytest.mark.parametrize(
    ("sub_type", "expected"),
    [
        (OperationSubType.STEP, "Step"),
        ("OrderCharge", "OrderCharge"),
        (None, None),
    ],
    ids=["sdk-subtype", "custom-subtype", "no-subtype"],
)
def test_operation_attributes_record_subtype(sub_type, expected):
    """A subtype is a str: an SDK member or a caller-defined string."""
    plugin, _ = _create_plugin()

    attributes = plugin._operation_attributes(
        SimpleNamespace(
            operation_id="op-1",
            operation_type=OperationType.STEP,
            sub_type=sub_type,
            status=OperationStatus.STARTED,
        )
    )

    if expected is None:
        assert "durable.operation.subtype" not in attributes
    else:
        assert attributes["durable.operation.subtype"] == expected


# ---------------------------------------------------------------------------
# derive_workflow_span_id
# ---------------------------------------------------------------------------
def test_derive_workflow_span_id_is_deterministic():
    assert derive_workflow_span_id(EXECUTION_ARN) == derive_workflow_span_id(
        EXECUTION_ARN
    )


def test_derive_workflow_span_id_differs_by_arn():
    assert derive_workflow_span_id(EXECUTION_ARN) != derive_workflow_span_id(
        EXECUTION_ARN + "-other"
    )


def test_derive_workflow_span_id_is_64_bit():
    span_id = derive_workflow_span_id(EXECUTION_ARN)
    assert 0 < span_id < 2**64


def test_derive_workflow_span_id_rejects_empty_arn():
    with pytest.raises(ValueError, match="execution ARN is required"):
        derive_workflow_span_id("")


# ---------------------------------------------------------------------------
# Workflow + invocation span hierarchy
# ---------------------------------------------------------------------------
def test_workflow_and_invocation_share_execution_trace_without_ambient_parent():
    plugin, exporter = _create_plugin()

    plugin.on_invocation_start(_invocation_start_info())
    plugin.on_invocation_end(_invocation_end_info())

    spans = {s.name: s for s in exporter.get_finished_spans()}
    assert "Workflow" in spans
    assert "Invocation" in spans

    workflow = spans["Workflow"]
    invocation = spans["Invocation"]

    # Workflow is parented to the synthetic execution root with a deterministic
    # Workflow span ID.
    assert workflow.parent is not None
    assert workflow.context.span_id == derive_workflow_span_id(EXECUTION_ARN)
    assert workflow.parent.span_id == derive_execution_root_span_id(EXECUTION_ARN)
    assert workflow.attributes["durable.execution.arn"] == EXECUTION_ARN
    assert (
        workflow.attributes["durable.execution.status"]
        == InvocationStatus.SUCCEEDED.value
    )

    # Without extracted context, Invocation shares the synthetic execution root.
    assert invocation.parent is not None
    assert invocation.context.trace_id == workflow.context.trace_id
    assert invocation.parent.span_id == workflow.parent.span_id


def test_invocation_start_without_execution_start_time_disables_tracing(
    caplog: pytest.LogCaptureFixture,
) -> None:
    plugin, exporter = _create_plugin()
    info = InvocationStartInfo(
        request_id="request-1",
        execution_arn=EXECUTION_ARN,
        execution_start_time=None,
        is_first_invocation=True,
    )

    plugin.on_invocation_start(info)
    plugin.on_invocation_end(_invocation_end_info())

    assert "requires InvocationStartInfo.execution_start_time" in caplog.text
    assert exporter.get_finished_spans() == ()


def test_invocation_start_without_execution_arn_disables_tracing(
    caplog: pytest.LogCaptureFixture,
) -> None:
    plugin, exporter = _create_plugin()
    info = InvocationStartInfo(
        request_id="request-1",
        execution_arn=None,
        execution_start_time=START_TIME,
        is_first_invocation=True,
    )

    plugin.on_invocation_start(info)
    plugin.on_operation_start(
        OperationStartInfo(
            operation_id="after-rejected-start",
            operation_type=OperationType.WAIT,
            sub_type=OperationSubType.WAIT,
            name="after rejected start",
            parent_id=None,
            start_time=START_TIME,
            is_replayed=False,
            status=OperationStatus.STARTED,
        )
    )
    plugin.on_invocation_end(_invocation_end_info())

    assert "requires InvocationStartInfo.execution_arn" in caplog.text
    assert exporter.get_finished_spans() == ()


def test_invocation_start_without_sampler_disables_tracing(
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    plugin, exporter = _create_plugin()

    def bind_without_sampler() -> bool:
        plugin._sampling_delegate = None
        return True

    monkeypatch.setattr(plugin, "_bind_sdk_tracer", bind_without_sampler)

    plugin.on_invocation_start(_invocation_start_info())
    plugin.on_operation_start(
        OperationStartInfo(
            operation_id="after-rejected-start",
            operation_type=OperationType.WAIT,
            sub_type=OperationSubType.WAIT,
            name="after rejected start",
            parent_id=None,
            start_time=START_TIME,
            is_replayed=False,
            status=OperationStatus.STARTED,
        )
    )
    plugin.on_invocation_end(_invocation_end_info())

    assert "No sampler available" in caplog.text
    assert exporter.get_finished_spans() == ()


def test_explicit_mode_invocation_span_ignores_different_trace_ambient_span():
    plugin, exporter = _create_plugin()

    ambient = plugin._provider.get_tracer("ambient").start_span("lambda-invocation")
    token = otel_context.attach(trace.set_span_in_context(ambient))
    try:
        plugin.on_invocation_start(_invocation_start_info())
        plugin.on_invocation_end(_invocation_end_info())
    finally:
        otel_context.detach(token)
        ambient.end()

    spans = {s.name: s for s in exporter.get_finished_spans()}
    workflow = spans["Workflow"]
    invocation = spans["Invocation"]
    assert invocation.parent is not None
    assert workflow.parent is not None
    assert invocation.parent.span_id != ambient.get_span_context().span_id
    assert invocation.context.trace_id != ambient.get_span_context().trace_id
    assert invocation.context.trace_id == workflow.context.trace_id
    assert invocation.parent.span_id == workflow.parent.span_id


def test_workflow_span_not_exported_on_non_terminal_status():
    plugin, exporter = _create_plugin()

    plugin.on_invocation_start(_invocation_start_info())
    plugin.on_invocation_end(_invocation_end_info(status=InvocationStatus.PENDING))

    names = [s.name for s in exporter.get_finished_spans()]
    # Invocation span is always ended/exported. The Workflow span is a
    # non-recording placeholder during the invocation and is only materialized
    # (created + ended) on a terminal status, so it is not exported here.
    assert "Invocation" in names
    assert "Workflow" not in names


def test_workflow_placeholder_exposes_vendor_parent_span_fields():
    plugin, _ = _create_plugin()

    plugin.on_invocation_start(_invocation_start_info())

    placeholder = plugin._workflow_span
    assert isinstance(placeholder, DurableParentSpan)
    assert not placeholder.is_recording()
    assert placeholder.kind is SpanKind.INTERNAL
    assert placeholder.attributes.get("durable.execution.arn") is None

    plugin.on_invocation_end(_invocation_end_info(status=InvocationStatus.PENDING))


def test_durable_parent_span_implements_current_span_interface():
    span_context = SpanContext(
        trace_id=1,
        span_id=1,
        is_remote=False,
        trace_flags=TraceFlags(TraceFlags.SAMPLED),
        trace_state=TraceState(),
    )

    placeholder = DurableParentSpan(span_context)
    placeholder.add_link(span_context)

    assert placeholder.get_span_context() == span_context
    assert not placeholder.is_recording()


def test_deferred_operation_encloses_attempt_timestamps():
    """A materialized operation must contain attempts emitted before its end."""
    plugin, exporter = _create_plugin()
    operation_start_time = START_TIME + timedelta(seconds=1)

    plugin.on_invocation_start(_invocation_start_info())
    plugin.on_operation_start(
        OperationStartInfo(
            operation_id="step-1",
            operation_type=OperationType.STEP,
            sub_type=OperationSubType.STEP,
            name="step-1",
            parent_id=None,
            start_time=operation_start_time,
            is_replayed=False,
            status=OperationStatus.STARTED,
        )
    )
    plugin.on_user_function_start(_step_start_info("step-1"))
    plugin.on_user_function_end(_step_end_info("step-1"))
    plugin.on_operation_end(
        OperationEndInfo(
            operation_id="step-1",
            operation_type=OperationType.STEP,
            sub_type=OperationSubType.STEP,
            name="step-1",
            parent_id=None,
            start_time=operation_start_time,
            is_replayed=False,
            status=OperationStatus.SUCCEEDED,
            end_time=END_TIME,
            error=None,
        )
    )
    plugin.on_invocation_end(_invocation_end_info())

    spans = {span.name: span for span in exporter.get_finished_spans()}
    operation = spans["step-1"]
    attempt = spans["step-1 attempt 1"]
    assert operation.start_time <= attempt.start_time
    assert operation.end_time >= attempt.end_time


def test_deferred_parent_timestamps_are_thread_safe():
    plugin, _ = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())

    parent = plugin._workflow_span
    assert isinstance(parent, DurableParentSpan)

    start_times = [START_TIME + timedelta(seconds=offset) for offset in (3, 1, 2, 4)]
    end_times = [END_TIME + timedelta(seconds=offset) for offset in (2, 4, 1, 3)]
    with ThreadPoolExecutor(max_workers=4) as executor:
        list(executor.map(parent.note_start_time, start_times))
        list(executor.map(parent.note_end_time, end_times))

    assert parent.normalized_start_time(None) == START_TIME
    assert parent.normalized_end_time(END_TIME) == END_TIME + timedelta(seconds=4)

    plugin.on_invocation_end(_invocation_end_info(status=InvocationStatus.PENDING))


def test_operation_parented_under_workflow_and_linked_to_invocation():
    plugin, exporter = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())

    operation_id = "wait-1"
    plugin.on_operation_start(
        OperationStartInfo(
            operation_id=operation_id,
            operation_type=OperationType.WAIT,
            sub_type=OperationSubType.WAIT,
            name="wait-for-signal",
            parent_id=None,
            start_time=START_TIME,
            is_replayed=False,
            status=OperationStatus.STARTED,
        )
    )
    plugin.on_operation_end(
        OperationEndInfo(
            operation_id=operation_id,
            operation_type=OperationType.WAIT,
            sub_type=OperationSubType.WAIT,
            name="wait-for-signal",
            parent_id=None,
            start_time=START_TIME,
            is_replayed=False,
            status=OperationStatus.SUCCEEDED,
            end_time=END_TIME,
            error=None,
        )
    )
    plugin.on_invocation_end(_invocation_end_info())

    spans = {s.name: s for s in exporter.get_finished_spans()}
    workflow = spans["Workflow"]
    invocation = spans["Invocation"]
    operation = spans["wait-for-signal"]

    # Parented under the Workflow span (no parentId => Workflow fallback).
    assert operation.parent is not None
    assert operation.parent.span_id == workflow.context.span_id

    # Linked (not parented) to the invocation span.
    linked_span_ids = {link.context.span_id for link in operation.links}
    assert invocation.context.span_id in linked_span_ids


def test_cross_invocation_operation_end_uses_deterministic_span_id():
    """An operation completing in a later invocation exports one deterministic span."""
    plugin, exporter = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())

    # Backend-updated completion for an operation started in a prior invocation.
    plugin.on_operation_end(
        OperationEndInfo(
            operation_id="step-earlier",
            operation_type=OperationType.STEP,
            sub_type=None,
            name="earlier-step",
            parent_id=None,
            start_time=START_TIME,
            is_replayed=False,
            status=OperationStatus.SUCCEEDED,
            end_time=END_TIME,
            error=None,
        )
    )
    plugin.on_invocation_end(_invocation_end_info())

    matching = [s for s in exporter.get_finished_spans() if s.name == "earlier-step"]
    # Exported once, using the deterministic operation span ID.
    assert len(matching) == 1
    assert matching[0].context.span_id == operation_id_to_span_id(
        EXECUTION_ARN, "step-earlier"
    )


@pytest.mark.parametrize(
    ("outcome", "terminal_status", "error", "expected_span_status"),
    [
        (
            UserFunctionOutcome.SUCCEEDED,
            OperationStatus.SUCCEEDED,
            None,
            trace.StatusCode.OK,
        ),
        (
            UserFunctionOutcome.SUCCEEDED,
            OperationStatus.FAILED,
            ErrorObject(
                message="serialization failed",
                type="SerializationError",
                data=None,
                stack_trace=None,
            ),
            trace.StatusCode.ERROR,
        ),
    ],
)
def test_context_span_waits_for_terminal_operation_status(
    outcome,
    terminal_status,
    error,
    expected_span_status,
):
    plugin, exporter = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())
    operation_id = "context-1"

    plugin.on_user_function_start(
        UserFunctionStartInfo(
            operation_id=operation_id,
            operation_type=OperationType.CONTEXT,
            sub_type=OperationSubType.RUN_IN_CHILD_CONTEXT,
            name="book-trip",
            parent_id=None,
            start_time=START_TIME,
            is_replayed=False,
            status=OperationStatus.STARTED,
            is_replay_children=False,
            attempt=1,
        )
    )
    # The open child context is held as a non-recording placeholder until
    # on_operation_end materializes its recording span.
    active_span = plugin._get_span(operation_id)
    assert active_span is not None
    assert not active_span.is_recording()

    plugin.on_user_function_end(
        UserFunctionEndInfo(
            operation_id=operation_id,
            operation_type=OperationType.CONTEXT,
            sub_type=OperationSubType.RUN_IN_CHILD_CONTEXT,
            name="book-trip",
            parent_id=None,
            start_time=START_TIME,
            is_replayed=False,
            status=OperationStatus.STARTED,
            is_replay_children=False,
            attempt=1,
            outcome=outcome,
            end_time=END_TIME,
            error=None,
        )
    )

    # Still a placeholder, still not exported, until the terminal operation end.
    assert plugin._get_span(operation_id) is active_span
    assert not active_span.is_recording()
    assert {s.name for s in exporter.get_finished_spans()} == {"DurableExecutionRoot"}

    plugin.on_operation_end(
        OperationEndInfo(
            operation_id=operation_id,
            operation_type=OperationType.CONTEXT,
            sub_type=OperationSubType.RUN_IN_CHILD_CONTEXT,
            name="book-trip",
            parent_id=None,
            start_time=START_TIME,
            is_replayed=False,
            status=terminal_status,
            end_time=END_TIME,
            error=error,
        )
    )

    span = next(
        s for s in exporter.get_finished_spans() if s.name != "DurableExecutionRoot"
    )
    assert span.attributes["durable.operation.status"] == terminal_status.value
    assert span.status.status_code is expected_span_status

    plugin.on_invocation_end(_invocation_end_info())


def test_step_attempt_span_omits_operation_status():
    plugin, exporter = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())
    operation_id = "step-1"

    plugin.on_user_function_start(
        UserFunctionStartInfo(
            operation_id=operation_id,
            operation_type=OperationType.STEP,
            sub_type=OperationSubType.STEP,
            name="fetch-user",
            parent_id=None,
            start_time=START_TIME,
            is_replayed=False,
            status=OperationStatus.STARTED,
            is_replay_children=False,
            attempt=1,
        )
    )
    active_span = plugin._get_span("step-1:attempt:1")
    assert active_span is not None
    assert "durable.operation.status" not in active_span.attributes

    plugin.on_user_function_end(
        UserFunctionEndInfo(
            operation_id=operation_id,
            operation_type=OperationType.STEP,
            sub_type=OperationSubType.STEP,
            name="fetch-user",
            parent_id=None,
            start_time=START_TIME,
            is_replayed=False,
            status=OperationStatus.STARTED,
            is_replay_children=False,
            attempt=1,
            outcome=UserFunctionOutcome.SUCCEEDED,
            end_time=END_TIME,
            error=None,
        )
    )

    span = next(
        s for s in exporter.get_finished_spans() if s.name != "DurableExecutionRoot"
    )
    assert (
        span.attributes["durable.attempt.outcome"]
        == UserFunctionOutcome.SUCCEEDED.value
    )
    assert "durable.operation.status" not in span.attributes

    plugin.on_invocation_end(_invocation_end_info())


# ---------------------------------------------------------------------------
# Default-provider mode: invocation span
# ---------------------------------------------------------------------------
def _create_default_mode_plugin(
    monkeypatch,
) -> tuple[ExecutionOtelPlugin, InMemorySpanExporter]:
    """ExecutionOtelPlugin in global (ADOT) mode wired to an in-memory exporter.

    The capture provider is installed as the global provider so
    the default configuration resolves to it, letting the test assert spans while
    exercising the ambient-parenting path.
    """
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    monkeypatch.setattr(trace, "get_tracer_provider", lambda: provider)
    plugin = ExecutionOtelPlugin(
        OtelPluginConfig(
            context_extractor=lambda _: None,
            enrich_logger=False,
        )
    )
    return plugin, exporter


def test_default_mode_creates_invocation_span(monkeypatch):
    plugin, exporter = _create_default_mode_plugin(monkeypatch)

    plugin.on_invocation_start(_invocation_start_info())
    plugin.on_invocation_end(_invocation_end_info())

    spans = {s.name: s for s in exporter.get_finished_spans()}
    # The invocation span is now created even in default-provider mode.
    assert "Invocation" in spans
    invocation = spans["Invocation"]
    assert invocation.attributes["durable.execution.arn"] == EXECUTION_ARN
    assert invocation.attributes["durable.invocation.first"] is True
    assert invocation.parent is not None
    assert spans["Workflow"].parent is not None
    assert invocation.context.trace_id == spans["Workflow"].context.trace_id
    assert invocation.parent.span_id == spans["Workflow"].parent.span_id


def test_default_mode_invocation_span_ignores_different_trace_ambient_span(monkeypatch):
    plugin, exporter = _create_default_mode_plugin(monkeypatch)

    # Simulate the ambient Lambda invocation span from the ADOT layer.
    ambient = plugin._provider.get_tracer("ambient").start_span("lambda-invocation")
    token = otel_context.attach(trace.set_span_in_context(ambient))
    try:
        plugin.on_invocation_start(_invocation_start_info())
        plugin.on_invocation_end(_invocation_end_info())
    finally:
        otel_context.detach(token)
        ambient.end()

    invocation = {s.name: s for s in exporter.get_finished_spans()}["Invocation"]
    assert invocation.parent is not None
    assert invocation.parent.span_id != ambient.get_span_context().span_id
    assert invocation.context.trace_id != ambient.get_span_context().trace_id


def test_suspended_operation_held_as_non_recording_placeholder():
    """A suspended operation is a non-recording placeholder, not exported."""
    plugin, exporter = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())

    plugin.on_operation_start(
        OperationStartInfo(
            operation_id="wait-1",
            operation_type=OperationType.WAIT,
            sub_type=OperationSubType.WAIT,
            name="wait-for-signal",
            parent_id=None,
            start_time=START_TIME,
            is_replayed=False,
            status=OperationStatus.STARTED,
        )
    )
    # The registered span is a non-recording placeholder on the deterministic ID.
    placeholder = plugin._get_span("wait-1")
    assert placeholder is not None
    assert not placeholder.is_recording()
    assert placeholder.get_span_context().span_id == operation_id_to_span_id(
        EXECUTION_ARN, "wait-1"
    )

    # No on_operation_end: the operation suspended.
    plugin.on_invocation_end(_invocation_end_info(status=InvocationStatus.PENDING))

    # Nothing is exported for the suspended operation.
    exported = {s.name for s in exporter.get_finished_spans()}
    assert "wait-for-signal" not in exported


def test_suspend_then_resume_operation_exports_one_deterministic_span():
    """An operation spanning invocations exports one deterministic span.

    Each invocation gets its own plugin instance, so nothing about the operation
    is carried in memory from one invocation to the next: the single exported
    span and its ID come from the deterministic derivation off the execution ARN,
    and the replay guard is the hook's own ``is_replayed`` flag.
    """
    plugin, exporter = _create_plugin()
    operation_id = "wait-across-invocations"

    # Invocation N: operation starts and suspends (non-terminal invocation end).
    plugin.on_invocation_start(_invocation_start_info())
    plugin.on_operation_start(
        OperationStartInfo(
            operation_id=operation_id,
            operation_type=OperationType.WAIT,
            sub_type=OperationSubType.WAIT,
            name="long-wait",
            parent_id=None,
            start_time=START_TIME,
            is_replayed=False,
            status=OperationStatus.STARTED,
        )
    )
    plugin.on_invocation_end(_invocation_end_info(status=InvocationStatus.PENDING))

    # Nothing exported for the operation at the non-terminal boundary.
    assert not [s for s in exporter.get_finished_spans() if s.name == "long-wait"]

    # Invocation N+1: the still-open operation is replayed, then completes.
    plugin, _ = _create_plugin(exporter=exporter)
    plugin.on_invocation_start(_invocation_start_info())
    plugin.on_operation_start(
        OperationStartInfo(
            operation_id=operation_id,
            operation_type=OperationType.WAIT,
            sub_type=OperationSubType.WAIT,
            name="long-wait",
            parent_id=None,
            start_time=START_TIME,
            is_replayed=True,
            status=OperationStatus.STARTED,
        )
    )
    plugin.on_operation_end(
        OperationEndInfo(
            operation_id=operation_id,
            operation_type=OperationType.WAIT,
            sub_type=OperationSubType.WAIT,
            name="long-wait",
            parent_id=None,
            start_time=START_TIME,
            is_replayed=False,
            status=OperationStatus.SUCCEEDED,
            end_time=END_TIME,
            error=None,
        )
    )
    plugin.on_invocation_end(_invocation_end_info(status=InvocationStatus.SUCCEEDED))

    operation_spans = [
        s for s in exporter.get_finished_spans() if s.name == "long-wait"
    ]
    # Exported exactly once, using the deterministic operation span ID.
    assert len(operation_spans) == 1
    assert operation_spans[0].context.span_id == operation_id_to_span_id(
        EXECUTION_ARN, operation_id
    )

    # ReplayChildren/virtual child completion callbacks are replay-only and
    # must not re-export the terminal deterministic span in a later invocation.
    plugin, _ = _create_plugin(exporter=exporter)
    plugin.on_invocation_start(_invocation_start_info())
    plugin.on_operation_end(
        OperationEndInfo(
            operation_id=operation_id,
            operation_type=OperationType.WAIT,
            sub_type=OperationSubType.WAIT,
            name="long-wait",
            parent_id=None,
            start_time=START_TIME,
            is_replayed=True,
            status=OperationStatus.SUCCEEDED,
            end_time=END_TIME,
            error=None,
        )
    )
    plugin.on_invocation_end(_invocation_end_info(status=InvocationStatus.PENDING))

    operation_spans = [
        s for s in exporter.get_finished_spans() if s.name == "long-wait"
    ]
    assert len(operation_spans) == 1


def test_suspended_child_context_exports_one_span_on_replay():
    """A child context that suspends then replays exports a single span."""
    plugin, exporter = _create_plugin()
    context_id = "ctx-1"

    # Invocation 1: the child context starts and suspends (no end hook).
    plugin.on_invocation_start(_invocation_start_info())
    plugin.on_operation_start(
        OperationStartInfo(
            operation_id=context_id,
            operation_type=OperationType.CONTEXT,
            sub_type=OperationSubType.RUN_IN_CHILD_CONTEXT,
            name=context_id,
            parent_id=None,
            start_time=START_TIME,
            is_replayed=False,
            status=OperationStatus.STARTED,
        )
    )
    plugin.on_user_function_start(_context_start_info(context_id))
    placeholder = plugin._get_span(context_id)
    assert placeholder is not None
    assert not placeholder.is_recording()
    plugin.on_invocation_end(_invocation_end_info(status=InvocationStatus.PENDING))

    # Nothing exported for the suspended context.
    assert not [s for s in exporter.get_finished_spans() if s.name == context_id]

    # Invocation 2: the context replays and completes, in a fresh plugin instance.
    plugin, _ = _create_plugin(exporter=exporter)
    plugin.on_invocation_start(_invocation_start_info())
    plugin.on_operation_start(
        OperationStartInfo(
            operation_id=context_id,
            operation_type=OperationType.CONTEXT,
            sub_type=OperationSubType.RUN_IN_CHILD_CONTEXT,
            name=context_id,
            parent_id=None,
            start_time=START_TIME,
            is_replayed=True,
            status=OperationStatus.STARTED,
        )
    )
    plugin.on_user_function_start(_context_start_info(context_id))
    plugin.on_user_function_end(_context_end_info(context_id))
    plugin.on_operation_end(
        OperationEndInfo(
            operation_id=context_id,
            operation_type=OperationType.CONTEXT,
            sub_type=OperationSubType.RUN_IN_CHILD_CONTEXT,
            name=context_id,
            parent_id=None,
            start_time=START_TIME,
            is_replayed=False,
            status=OperationStatus.SUCCEEDED,
            end_time=END_TIME,
            error=None,
        )
    )
    plugin.on_invocation_end(_invocation_end_info())

    contexts = [s for s in exporter.get_finished_spans() if s.name == context_id]
    assert len(contexts) == 1
    assert contexts[0].context.span_id == operation_id_to_span_id(
        EXECUTION_ARN, context_id
    )


def test_checkpointless_context_end_uses_a_non_negative_duration():
    plugin, exporter = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())

    plugin.on_operation_end(
        OperationEndInfo(
            operation_id="virtual-context",
            operation_type=OperationType.CONTEXT,
            sub_type=OperationSubType.RUN_IN_CHILD_CONTEXT,
            name="virtual-context",
            parent_id=None,
            start_time=None,
            is_replayed=False,
            status=OperationStatus.SUCCEEDED,
            end_time=END_TIME,
            error=None,
        )
    )
    plugin.on_invocation_end(_invocation_end_info())

    span = next(
        span for span in exporter.get_finished_spans() if span.name == "virtual-context"
    )
    assert span.start_time == int(END_TIME.timestamp() * 1_000_000_000)
    assert span.end_time > span.start_time


def test_virtual_context_replay_uses_unique_linked_segments():
    exporter = InMemorySpanExporter()
    context_id = "flat-branch"

    for _ in range(2):
        # Each invocation is served by its own plugin instance.
        plugin, _ = _create_plugin(exporter=exporter)
        plugin.on_invocation_start(_invocation_start_info())
        # Virtual contexts have no durable START hook.
        plugin.on_user_function_start(_context_start_info(context_id))
        plugin.on_user_function_end(_context_end_info(context_id))
        plugin.on_operation_end(
            OperationEndInfo(
                operation_id=context_id,
                operation_type=OperationType.CONTEXT,
                sub_type=OperationSubType.PARALLEL,
                name=context_id,
                parent_id=None,
                start_time=None,
                is_replayed=False,
                status=OperationStatus.SUCCEEDED,
                end_time=END_TIME,
                error=None,
            )
        )
        plugin.on_invocation_end(_invocation_end_info(status=InvocationStatus.PENDING))

    contexts = [
        span for span in exporter.get_finished_spans() if span.name == context_id
    ]
    invocation_ids = {
        span.context.span_id
        for span in exporter.get_finished_spans()
        if span.name == "Invocation"
    }
    assert len(contexts) == 2
    assert len({span.context.span_id for span in contexts}) == 2
    assert all(
        len(span.links) == 1 and span.links[0].context.span_id in invocation_ids
        for span in contexts
    )


def test_incomplete_attempt_is_marked_when_invocation_ends():
    plugin, exporter = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())
    plugin.on_user_function_start(_step_start_info("step-suspends"))
    plugin.on_user_function_end(_step_incomplete_info("step-suspends"))

    plugin.on_invocation_end(_invocation_end_info(status=InvocationStatus.PENDING))

    attempt = next(
        span
        for span in exporter.get_finished_spans()
        if span.name == "step-suspends attempt 1"
    )
    assert attempt.attributes["durable.span.truncated_at_invocation_boundary"] is True


def test_duplicate_operation_end_exports_span_once():
    """A repeated on_operation_end for one operation exports a single span."""
    plugin, exporter = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())

    end_info = OperationEndInfo(
        operation_id="wait-1",
        operation_type=OperationType.WAIT,
        sub_type=OperationSubType.WAIT,
        name="otel-long-wait",
        parent_id=None,
        start_time=START_TIME,
        is_replayed=False,
        status=OperationStatus.SUCCEEDED,
        end_time=END_TIME,
        error=None,
    )
    plugin.on_operation_end(end_info)
    plugin.on_operation_end(end_info)
    plugin.on_invocation_end(_invocation_end_info())

    waits = [s for s in exporter.get_finished_spans() if s.name == "otel-long-wait"]
    assert len(waits) == 1
    assert waits[0].context.span_id == operation_id_to_span_id(EXECUTION_ARN, "wait-1")


def test_pre_terminal_placeholder_preserves_same_trace_tracestate():
    """Placeholder and operation spans carry a same-trace ambient tracestate."""
    plugin, exporter = _create_plugin()
    canonical = _to_otel_trace_id(EXECUTION_ARN, START_TIME)
    trace_state = TraceState([("vendor", "opaque")])
    ambient_context = SpanContext(
        trace_id=canonical,
        span_id=int("1234567890abcdef", 16),
        is_remote=False,
        trace_flags=TraceFlags(TraceFlags.SAMPLED),
        trace_state=trace_state,
    )
    ambient = NonRecordingSpan(ambient_context)
    token = otel_context.attach(trace.set_span_in_context(ambient, Context()))
    try:
        plugin.on_invocation_start(_invocation_start_info())
        assert plugin._workflow_span is not None
        assert plugin._workflow_span.get_span_context().trace_state == trace_state
        plugin.on_operation_end(
            OperationEndInfo(
                operation_id="wait-existing",
                operation_type=OperationType.WAIT,
                sub_type=OperationSubType.WAIT,
                name="existing-wait",
                parent_id=None,
                start_time=START_TIME,
                is_replayed=False,
                status=OperationStatus.SUCCEEDED,
                end_time=END_TIME,
                error=None,
            )
        )
        plugin.on_invocation_end(_invocation_end_info(status=InvocationStatus.PENDING))
    finally:
        otel_context.detach(token)

    span = next(s for s in exporter.get_finished_spans() if s.name == "existing-wait")
    assert span.context.trace_state == trace_state


@pytest.mark.parametrize(
    ("status", "expected_code"),
    [
        (InvocationStatus.SUCCEEDED, trace.StatusCode.OK),
        (InvocationStatus.FAILED, trace.StatusCode.ERROR),
    ],
)
def test_workflow_span_exported_once_on_terminal(status, expected_code):
    """A terminal invocation materializes and ends the Workflow span exactly once."""
    plugin, exporter = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())
    plugin.on_invocation_end(_invocation_end_info(status=status))

    workflows = [s for s in exporter.get_finished_spans() if s.name == "Workflow"]
    assert len(workflows) == 1
    workflow = workflows[0]
    # Shared execution trace: the Workflow span is parented to the synthetic
    # execution root, not a parentless root.
    assert workflow.parent is not None
    assert workflow.parent.span_id == derive_execution_root_span_id(EXECUTION_ARN)
    assert workflow.kind is trace.SpanKind.INTERNAL
    assert workflow.context.span_id == derive_workflow_span_id(EXECUTION_ARN)
    assert workflow.attributes["durable.execution.status"] == status.value
    assert workflow.status.status_code is expected_code
    # Anchored to the execution start time.
    assert workflow.start_time == int(START_TIME.timestamp() * 1_000_000_000)


@pytest.mark.parametrize(
    "status",
    [
        InvocationStatus.PENDING,
        InvocationStatus.RETRY,
        InvocationStatus.SUCCEEDED,
        InvocationStatus.FAILED,
    ],
)
def test_workflow_reference_is_non_recording_after_cleanup(status):
    """The retained Workflow span reference is never a recording span.

    During the invocation it is a non-recording deterministic placeholder, so
    invocation cleanup on any status leaves no recording span abandoned.
    """
    plugin, _ = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())
    workflow_reference = plugin._workflow_span
    assert workflow_reference is not None
    assert not workflow_reference.is_recording()

    plugin.on_invocation_end(_invocation_end_info(status=status))

    assert not workflow_reference.is_recording()


@pytest.mark.parametrize("status", [InvocationStatus.PENDING, InvocationStatus.RETRY])
def test_open_operation_reference_is_non_recording_after_non_terminal(status):
    """A suspended operation's retained span reference is a non-recording placeholder."""
    plugin, _ = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())
    plugin.on_operation_start(
        OperationStartInfo(
            operation_id="wait-1",
            operation_type=OperationType.WAIT,
            sub_type=OperationSubType.WAIT,
            name="wait-for-signal",
            parent_id=None,
            start_time=START_TIME,
            is_replayed=False,
            status=OperationStatus.STARTED,
        )
    )
    operation_reference = plugin._get_span("wait-1")
    assert operation_reference is not None

    plugin.on_invocation_end(_invocation_end_info(status=status))

    assert not operation_reference.is_recording()


@pytest.mark.parametrize(
    ("status", "expected_code"),
    [
        (InvocationStatus.PENDING, trace.StatusCode.OK),
        (InvocationStatus.SUCCEEDED, trace.StatusCode.OK),
        (InvocationStatus.RETRY, trace.StatusCode.UNSET),
        (InvocationStatus.FAILED, trace.StatusCode.ERROR),
    ],
)
def test_invocation_span_status_kind_and_attributes(status, expected_code):
    """Invocation span is INTERNAL, carries status/first; SUCCEEDED/PENDING are
    OK, FAILED is ERROR, and RETRY is UNSET (STOPPED/TIMED_OUT indistinguishable)."""
    plugin, exporter = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())
    plugin.on_invocation_end(_invocation_end_info(status=status))

    invocation = {s.name: s for s in exporter.get_finished_spans()}["Invocation"]
    assert invocation.kind is trace.SpanKind.INTERNAL
    assert invocation.attributes is not None
    assert invocation.attributes["durable.invocation.status"] == (
        "RETRYING" if status is InvocationStatus.RETRY else status.value
    )
    assert invocation.attributes["durable.invocation.first"] is True
    assert invocation.status.status_code is expected_code


# ---------------------------------------------------------------------------
# Context attach/detach balance across the plugin lifecycle
# ---------------------------------------------------------------------------
def _step_start_info(
    operation_id: str,
    parent_id: str | None = None,
    attempt: int = 1,
) -> UserFunctionStartInfo:
    return UserFunctionStartInfo(
        operation_id=operation_id,
        operation_type=OperationType.STEP,
        sub_type=OperationSubType.STEP,
        name=operation_id,
        parent_id=parent_id,
        start_time=START_TIME,
        is_replayed=False,
        status=OperationStatus.STARTED,
        is_replay_children=False,
        attempt=attempt,
    )


def _step_end_info(
    operation_id: str,
    parent_id: str | None = None,
    attempt: int = 1,
    outcome: UserFunctionOutcome = UserFunctionOutcome.SUCCEEDED,
) -> UserFunctionEndInfo:
    return UserFunctionEndInfo(
        operation_id=operation_id,
        operation_type=OperationType.STEP,
        sub_type=OperationSubType.STEP,
        name=operation_id,
        parent_id=parent_id,
        start_time=START_TIME,
        is_replayed=False,
        status=OperationStatus.STARTED,
        is_replay_children=False,
        attempt=attempt,
        outcome=outcome,
        end_time=END_TIME,
        error=None,
    )


def _step_incomplete_info(
    operation_id: str,
    parent_id: str | None = None,
    attempt: int = 1,
) -> UserFunctionEndInfo:
    return UserFunctionEndInfo(
        operation_id=operation_id,
        operation_type=OperationType.STEP,
        sub_type=OperationSubType.STEP,
        name=operation_id,
        parent_id=parent_id,
        start_time=START_TIME,
        is_replayed=False,
        status=OperationStatus.STARTED,
        is_replay_children=False,
        attempt=attempt,
        outcome=UserFunctionOutcome.INCOMPLETE,
        end_time=END_TIME,
        error=None,
    )


def _context_incomplete_info(
    operation_id: str, parent_id: str | None = None
) -> UserFunctionEndInfo:
    return UserFunctionEndInfo(
        operation_id=operation_id,
        operation_type=OperationType.CONTEXT,
        sub_type=OperationSubType.RUN_IN_CHILD_CONTEXT,
        name=operation_id,
        parent_id=parent_id,
        start_time=START_TIME,
        is_replayed=False,
        status=OperationStatus.STARTED,
        is_replay_children=False,
        attempt=1,
        outcome=UserFunctionOutcome.INCOMPLETE,
        end_time=END_TIME,
        error=None,
    )


def _context_start_info(
    operation_id: str,
    parent_id: str | None = None,
    start_time: datetime = START_TIME,
) -> UserFunctionStartInfo:
    return UserFunctionStartInfo(
        operation_id=operation_id,
        operation_type=OperationType.CONTEXT,
        sub_type=OperationSubType.RUN_IN_CHILD_CONTEXT,
        name=operation_id,
        parent_id=parent_id,
        start_time=start_time,
        is_replayed=False,
        status=OperationStatus.STARTED,
        is_replay_children=False,
        attempt=1,
    )


def _context_end_info(
    operation_id: str, parent_id: str | None = None
) -> UserFunctionEndInfo:
    return UserFunctionEndInfo(
        operation_id=operation_id,
        operation_type=OperationType.CONTEXT,
        sub_type=OperationSubType.RUN_IN_CHILD_CONTEXT,
        name=operation_id,
        parent_id=parent_id,
        start_time=START_TIME,
        is_replayed=False,
        status=OperationStatus.STARTED,
        is_replay_children=False,
        attempt=1,
        outcome=UserFunctionOutcome.SUCCEEDED,
        end_time=END_TIME,
        error=None,
    )


def test_workflow_span_is_current_during_the_invocation():
    """Verify the Workflow span is the active span while the invocation runs."""
    plugin, _ = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())

    assert (
        trace.get_current_span().get_span_context().span_id
        == plugin._workflow_span.get_span_context().span_id
    )

    plugin.on_invocation_end(_invocation_end_info())


@pytest.mark.parametrize(
    "status",
    [InvocationStatus.PENDING, InvocationStatus.SUCCEEDED, InvocationStatus.FAILED],
)
def test_invocation_end_restores_context_from_before_invocation_start(status):
    """Verify invocation cleanup leaves no plugin span current.

    A non-terminal invocation used to leave the Workflow span attached, so work
    after cleanup was parented to a span that had not ended.
    """
    plugin, _ = _create_plugin()
    before_context = otel_context.get_current()

    plugin.on_invocation_start(_invocation_start_info())
    plugin.on_invocation_end(_invocation_end_info(status=status))

    assert otel_context.get_current() == before_context
    assert not trace.get_current_span().get_span_context().is_valid
    assert plugin._context_tokens == {}


@pytest.mark.parametrize(
    "outcome", [UserFunctionOutcome.SUCCEEDED, UserFunctionOutcome.FAILED]
)
def test_step_scope_is_released_at_user_function_end(outcome):
    """Verify a finished step restores the context that enclosed it."""
    plugin, _ = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())
    enclosing_context = otel_context.get_current()

    plugin.on_user_function_start(_step_start_info("step-1"))
    attempt_span = plugin._get_span("step-1:attempt:1")
    assert attempt_span is not None
    assert (
        trace.get_current_span().get_span_context().span_id
        == attempt_span.get_span_context().span_id
    )

    plugin.on_user_function_end(_step_end_info("step-1", outcome=outcome))

    assert otel_context.get_current() == enclosing_context
    # Only the invocation-level scope remains open.
    assert set(plugin._context_tokens) == {"__invocation_context__"}

    plugin.on_invocation_end(_invocation_end_info())
    assert plugin._context_tokens == {}


def test_user_function_start_preserves_baggage_in_current_context():
    plugin, _ = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())
    baggage_context = baggage.set_baggage(
        "durable-test-key", "durable-test-value", otel_context.get_current()
    )
    token = otel_context.attach(baggage_context)
    try:
        plugin.on_user_function_start(_step_start_info("step-baggage"))

        assert baggage.get_baggage("durable-test-key") == "durable-test-value"

        plugin.on_user_function_end(_step_end_info("step-baggage"))
    finally:
        otel_context.detach(token)
        plugin.on_invocation_end(_invocation_end_info())


def test_sequential_steps_do_not_accumulate_scopes():
    """Verify repeated steps unwind to the same enclosing context each time."""
    plugin, _ = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())
    enclosing_context = otel_context.get_current()

    for index in range(3):
        operation_id = f"step-{index}"
        plugin.on_user_function_start(_step_start_info(operation_id))
        plugin.on_user_function_end(_step_end_info(operation_id))
        assert otel_context.get_current() == enclosing_context
        assert set(plugin._context_tokens) == {"__invocation_context__"}

    plugin.on_invocation_end(_invocation_end_info())
    assert plugin._context_tokens == {}


def test_nested_scopes_are_released_without_accumulating():
    """Verify a child context and its inner step unwind to their entry contexts."""
    plugin, _ = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())
    before_context = otel_context.get_current()

    context_id = "ctx-1"
    plugin.on_user_function_start(_context_start_info(context_id))
    inside_context = otel_context.get_current()
    context_span = plugin._get_span(context_id)
    assert context_span is not None

    plugin.on_user_function_start(_step_start_info("ctx-1-step", parent_id=context_id))
    plugin.on_user_function_end(_step_end_info("ctx-1-step", parent_id=context_id))

    # The inner step restored the child-context scope, not a copy of it.
    assert otel_context.get_current() == inside_context
    assert (
        trace.get_current_span().get_span_context().span_id
        == context_span.get_span_context().span_id
    )
    assert set(plugin._context_tokens) == {"__invocation_context__", context_id}

    plugin.on_user_function_end(_context_end_info(context_id))

    assert otel_context.get_current() == before_context
    assert set(plugin._context_tokens) == {"__invocation_context__"}

    plugin.on_invocation_end(_invocation_end_info())
    assert plugin._context_tokens == {}


def test_invocation_end_releases_scope_of_suspended_user_function():
    """Verify a user function that never ends does not leak its scope.

    A suspending user function raises before ``on_user_function_end`` runs, so
    invocation cleanup is what releases the scope it attached.
    """
    plugin, _ = _create_plugin()
    before_context = otel_context.get_current()
    plugin.on_invocation_start(_invocation_start_info())

    plugin.on_user_function_start(_step_start_info("step-suspends"))
    assert plugin._context_tokens

    plugin.on_invocation_end(_invocation_end_info(status=InvocationStatus.PENDING))

    assert otel_context.get_current() == before_context
    assert plugin._context_tokens == {}


def test_successive_invocations_restore_ambient_span_each_time():
    """Verify each invocation's own plugin leaves the ambient Lambda span current.

    The SDK builds a plugin per invocation, so this drives three invocations
    through three instances against one warm environment. What is asserted is
    that no instance leaves a context attached behind it -- state carried in the
    instance is irrelevant, because the instance is gone.
    """
    ambient_provider = TracerProvider()
    ambient = ambient_provider.get_tracer("ambient").start_span("AmbientLambda")
    token = otel_context.attach(trace.set_span_in_context(ambient))
    try:
        warm_context = otel_context.get_current()
        for index in range(3):
            plugin, _ = _create_plugin()
            plugin.on_invocation_start(_invocation_start_info())
            operation_id = f"step-{index}"
            plugin.on_user_function_start(_step_start_info(operation_id))
            plugin.on_user_function_end(_step_end_info(operation_id))
            plugin.on_invocation_end(_invocation_end_info())

            assert otel_context.get_current() == warm_context
            assert (
                trace.get_current_span().get_span_context().span_id
                == ambient.get_span_context().span_id
            )
            assert plugin._context_tokens == {}
    finally:
        otel_context.detach(token)
        ambient.end()


def test_detach_ignores_token_attached_on_another_thread():
    """Verify a scope attached on another thread is dropped, not reset here.

    A context token can only be reset on the thread that created it, so the
    plugin drops foreign tokens instead of asking OpenTelemetry to fail.
    """
    plugin, _ = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())
    before_context = otel_context.get_current()

    with ThreadPoolExecutor(max_workers=1) as executor:
        executor.submit(
            plugin.on_user_function_start, _step_start_info("step-1")
        ).result()

    plugin._detach_context("step-1:attempt:1")

    assert "step-1:attempt:1" not in plugin._context_tokens
    assert otel_context.get_current() == before_context

    plugin.on_invocation_end(_invocation_end_info())


# ---------------------------------------------------------------------------
# Re-entering an operation whose scope was never released
# ---------------------------------------------------------------------------
def test_reentered_child_context_does_not_leave_abandoned_span_current():
    """Verify a timed in-process resume unwinds the abandoned scope.

    A suspended child context never reaches on_user_function_end, and the
    map/parallel coordinator can resume that branch in-process, re-entering the
    same operation ID on the same thread. Without releasing the first scope, the
    second scope's detach would restore the abandoned span and leave it current.
    """
    plugin, _ = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())
    before_context = otel_context.get_current()
    context_id = "ctx-1"

    # First run: the child context suspends, so no end hook fires.
    plugin.on_user_function_start(_context_start_info(context_id))
    suspended_span = plugin._get_span(context_id)
    assert suspended_span is not None

    # Timed in-process resume re-enters the same operation.
    plugin.on_user_function_start(
        _context_start_info(
            context_id,
            start_time=START_TIME + timedelta(seconds=1),
        )
    )
    assert len([key for key in plugin._context_tokens if key == context_id]) == 1
    assert plugin._get_span(context_id) is suspended_span
    assert suspended_span.normalized_start_time(None) == START_TIME

    plugin.on_user_function_end(_context_end_info(context_id))

    assert otel_context.get_current() == before_context
    assert context_id not in plugin._context_tokens
    assert (
        trace.get_current_span().get_span_context().span_id
        != suspended_span.get_span_context().span_id
    )

    plugin.on_invocation_end(_invocation_end_info())


def test_reentered_step_attempt_releases_the_previous_scope():
    """Verify re-entering the same attempt key unwinds the previous scope."""
    plugin, _ = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())
    before_context = otel_context.get_current()

    plugin.on_user_function_start(_step_start_info("step-1"))
    first_attempt = plugin._get_span("step-1:attempt:1")
    assert first_attempt is not None

    plugin.on_user_function_start(_step_start_info("step-1"))
    assert not first_attempt.is_recording()

    plugin.on_user_function_end(_step_end_info("step-1"))

    assert otel_context.get_current() == before_context
    assert set(plugin._context_tokens) == {"__invocation_context__"}

    plugin.on_invocation_end(_invocation_end_info())
    assert plugin._context_tokens == {}


def test_suspension_releases_the_scope_on_the_originating_worker():
    """Verify the suspending worker releases its own scope.

    A suspended user function reports no outcome, so the SDK fires
    on_user_function_end with INCOMPLETE on the thread that ran it -- the only thread that
    can reset its context token. The worker is kept alive and probed to prove it
    is left clean even though the resume lands on a different thread.
    """
    plugin, exporter = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())
    before_context = otel_context.get_current()
    span_key = "step-1:attempt:1"

    with ThreadPoolExecutor(max_workers=1) as worker:

        def suspend_on_worker() -> tuple[int, bool]:
            plugin.on_user_function_start(_step_start_info("step-1"))
            attached_span_id = trace.get_current_span().get_span_context().span_id
            plugin.on_user_function_end(_step_incomplete_info("step-1"))
            return (
                attached_span_id,
                trace.get_current_span().get_span_context().is_valid,
            )

        attached_span_id, span_still_current = worker.submit(suspend_on_worker).result()
        suspended_span = plugin._get_span(span_key)

        # The scope was released on the worker, and its span is left open.
        assert attached_span_id != 0
        assert span_still_current is False
        assert span_key not in plugin._context_tokens
        assert suspended_span is not None
        assert {s.name for s in exporter.get_finished_spans()} == {
            "DurableExecutionRoot"
        }

        # The timed resume lands on this thread, with nothing stale to unwind.
        plugin.on_user_function_start(_step_start_info("step-1"))
        assert plugin._context_tokens[span_key][0] == threading.get_ident()
        plugin.on_user_function_end(_step_end_info("step-1"))
        assert otel_context.get_current() == before_context

        # The originating worker is still clean.
        worker_span_valid = worker.submit(
            lambda: trace.get_current_span().get_span_context().is_valid
        ).result()
        assert worker_span_valid is False

    plugin.on_invocation_end(_invocation_end_info())


def test_nested_suspension_unwinds_scopes_in_reverse_order():
    """Verify nested suspends release inner-first and resume without stale scopes.

    The INCOMPLETE end callback fires as the exception propagates outward, so the inner
    context's scope is released before its enclosing one. On resume, ending the
    inner operation restores the resumed outer scope rather than the one captured
    for the suspended run.
    """
    plugin, exporter = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())
    before_context = otel_context.get_current()

    plugin.on_user_function_start(_context_start_info("ctx-outer"))
    suspended_outer = plugin._get_span("ctx-outer")
    plugin.on_user_function_start(
        _context_start_info("ctx-inner", parent_id="ctx-outer")
    )
    assert suspended_outer is not None

    # Both contexts suspend: the inner one unwinds first.
    plugin.on_user_function_end(
        _context_incomplete_info("ctx-inner", parent_id="ctx-outer")
    )
    assert trace.get_current_span() is suspended_outer

    plugin.on_user_function_end(_context_incomplete_info("ctx-outer"))
    assert otel_context.get_current() == before_context
    assert set(plugin._context_tokens) == {"__invocation_context__"}
    # Neither span is ended: both operations are still in flight.
    assert {s.name for s in exporter.get_finished_spans()} == {"DurableExecutionRoot"}

    # The timed in-process resume replays both contexts, outer first.
    plugin.on_user_function_start(_context_start_info("ctx-outer"))
    resumed_outer = plugin._get_span("ctx-outer")
    plugin.on_user_function_start(
        _context_start_info("ctx-inner", parent_id="ctx-outer")
    )
    resumed_inner = plugin._get_span("ctx-inner")
    assert resumed_outer is not None
    # Re-entry reuses the deferred placeholder so timestamps from the
    # suspended run remain available when the context eventually completes.
    assert resumed_outer is suspended_outer
    assert trace.get_current_span() is resumed_inner

    plugin.on_user_function_end(_context_end_info("ctx-inner", parent_id="ctx-outer"))

    # The resumed outer scope is restored, not the one from the suspended run.
    assert trace.get_current_span() is resumed_outer

    plugin.on_user_function_end(_context_end_info("ctx-outer"))
    assert otel_context.get_current() == before_context
    assert set(plugin._context_tokens) == {"__invocation_context__"}

    plugin.on_invocation_end(_invocation_end_info())
    assert plugin._context_tokens == {}


# ---------------------------------------------------------------------------
# Log correlation
# ---------------------------------------------------------------------------
def _stamped_span_id() -> str:
    """Return the span ID the log filter stamps on a record emitted right here."""
    record = logging.LogRecord(
        name="test",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="message",
        args=(),
        exc_info=None,
    )
    OtelContextLogFilter().filter(record)
    return str(getattr(record, "spanId", None))


def _span_id_hex(span: Span) -> str:
    """Return a span's ID in the hex form the log filter stamps."""
    return format(span.get_span_context().span_id, "016x")


def test_top_level_log_names_the_workflow_span():
    """A top-level handler record names the Workflow span.

    This plugin makes the Workflow span current at invocation start, and the SDK
    carries the invocation thread's context into the thread that runs the
    handler body. The Workflow span has a stable identity across invocations,
    so top-level records before a wait and after resume carry the same span ID.
    """
    plugin, _ = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())
    try:
        assert plugin._invocation_span is not None
        assert plugin._workflow_span is not None
        # Confirm the shape under test: the Workflow span is the current span.
        assert trace.get_current_span() is plugin._workflow_span

        stamped = _stamped_span_id()

        assert stamped == _span_id_hex(plugin._workflow_span)
        assert stamped != _span_id_hex(plugin._invocation_span)
    finally:
        plugin.on_invocation_end(_invocation_end_info())


def test_step_log_names_the_step_operation_span_across_attempts():
    """A record inside a step names the Step operation span, not the attempt span.

    The attempt span stays current so tracing topology is unchanged; only the
    stamped span ID maps to the Step operation, which is the same for every
    attempt. Leaving the step restores the Workflow span.
    """
    plugin, _ = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())
    try:
        assert plugin._workflow_span is not None
        operation_span_id = format(
            operation_id_to_span_id(EXECUTION_ARN, "step-1"), "016x"
        )
        stamped_by_attempt = []
        for attempt in (1, 2):
            plugin.on_user_function_start(_step_start_info("step-1", attempt=attempt))
            attempt_span = plugin._get_span(f"step-1:attempt:{attempt}")
            assert attempt_span is not None
            assert trace.get_current_span() is attempt_span
            stamped_by_attempt.append(_stamped_span_id())
            assert stamped_by_attempt[-1] != _span_id_hex(attempt_span)
            plugin.on_user_function_end(_step_end_info("step-1", attempt=attempt))
            assert _stamped_span_id() == _span_id_hex(plugin._workflow_span)

        assert stamped_by_attempt == [operation_span_id, operation_span_id]
    finally:
        plugin.on_invocation_end(_invocation_end_info())


def test_nested_step_log_names_its_own_operation_span_and_restores_child():
    """A step inside a child context logs its own operation span; leaving it
    restores the Child operation span."""
    plugin, _ = _create_plugin()
    plugin.on_invocation_start(_invocation_start_info())
    try:
        plugin.on_user_function_start(_context_start_info("ctx-1"))
        child_span_id = _stamped_span_id()
        child_span = plugin._get_span("ctx-1")
        assert child_span is not None
        assert child_span_id == _span_id_hex(child_span)
        plugin.on_user_function_start(_step_start_info("step-1", parent_id="ctx-1"))
        assert _stamped_span_id() == format(
            operation_id_to_span_id(EXECUTION_ARN, "step-1"), "016x"
        )
        plugin.on_user_function_end(_step_end_info("step-1"))
        assert _stamped_span_id() == child_span_id
    finally:
        plugin.on_invocation_end(_invocation_end_info())


@pytest.mark.parametrize("ambient_kind", ["same", "unrelated", "absent"])
@pytest.mark.parametrize("raises", [False, True])
@pytest.mark.parametrize("sampler", [ALWAYS_ON, ALWAYS_OFF])
def test_invocation_hooks_bind_parent_and_restore_baggage(
    ambient_kind: str, raises: bool, sampler: Sampler
) -> None:
    provider = TracerProvider(sampler=sampler)
    plugin = ExecutionOtelPlugin(
        OtelPluginConfig(
            tracer_provider=provider,
            context_extractor=lambda _: None,
            enrich_logger=False,
        )
    )
    caller = baggage.set_baggage("tenant", "hook-test", Context())
    ambient = None
    if ambient_kind != "absent":
        ambient = SpanContext(
            trace_id=_to_otel_trace_id(EXECUTION_ARN, START_TIME)
            if ambient_kind == "same"
            else 1,
            span_id=0x42,
            is_remote=False,
            trace_flags=TraceFlags(1),
        )
        caller = trace.set_span_in_context(NonRecordingSpan(ambient), caller)
    token = otel_context.attach(caller)
    error = ValueError("handler error")
    try:
        plugin.on_invocation_start(_invocation_start_info())
        expected = trace.get_current_span().get_span_context()
        assert expected.trace_id == _to_otel_trace_id(EXECUTION_ARN, START_TIME)
        assert expected.span_id == derive_workflow_span_id(EXECUTION_ARN)

        def body() -> None:
            active = trace.get_current_span().get_span_context()
            assert active == expected
            assert active.is_valid
            assert baggage.get_baggage("tenant") == "hook-test"
            if raises:
                raise error

        try:
            if raises:
                with pytest.raises(ValueError) as caught:
                    body()
                assert caught.value is error
            else:
                body()
        finally:
            plugin.on_invocation_end(
                _invocation_end_info(
                    InvocationStatus.FAILED if raises else InvocationStatus.SUCCEEDED
                )
            )
        assert plugin._context_tokens == {}
        assert otel_context.get_current() is caller
        assert baggage.get_baggage("tenant") == "hook-test"
    finally:
        otel_context.detach(token)
        provider.shutdown()


@pytest.mark.parametrize(
    "terminal_status", [OperationStatus.SUCCEEDED, OperationStatus.FAILED]
)
def test_preexisting_terminal_step_update_does_not_reexport_span(
    terminal_status: OperationStatus,
) -> None:
    plugin, exporter = _create_plugin()
    step_id = "step-already-terminal"
    error = (
        ErrorObject(message="boom", type="ValueError", data=None, stack_trace=None)
        if terminal_status is OperationStatus.FAILED
        else None
    )
    plugin.on_invocation_start(
        InvocationStartInfo(
            request_id="request-2",
            execution_arn=EXECUTION_ARN,
            execution_start_time=START_TIME,
            is_first_invocation=False,
            operations={
                step_id: OperationInfo(
                    operation_id=step_id,
                    operation_type=OperationType.STEP,
                    sub_type="Step",
                    name="completed-step",
                    parent_id=None,
                    start_time=START_TIME,
                    end_time=END_TIME,
                    is_replayed=False,
                    status=terminal_status,
                    error=error,
                )
            },
        )
    )
    plugin.on_operation_end(
        OperationEndInfo(
            operation_id=step_id,
            operation_type=OperationType.STEP,
            sub_type="Step",
            name="completed-step",
            parent_id=None,
            start_time=START_TIME,
            end_time=END_TIME,
            is_replayed=False,
            status=terminal_status,
            error=error,
        )
    )
    plugin.on_invocation_end(_invocation_end_info())

    assert [
        s for s in exporter.get_finished_spans() if s.name == "completed-step"
    ] == []


def test_preexisting_nonterminal_step_and_terminal_wait_still_export_spans() -> None:
    plugin, exporter = _create_plugin()
    step_id = "step-pending"
    wait_id = "wait-completed"
    plugin.on_invocation_start(
        InvocationStartInfo(
            request_id="request-2",
            execution_arn=EXECUTION_ARN,
            execution_start_time=START_TIME,
            is_first_invocation=False,
            operations={
                step_id: OperationInfo(
                    operation_id=step_id,
                    operation_type=OperationType.STEP,
                    sub_type="Step",
                    name="retrying-step",
                    parent_id=None,
                    start_time=START_TIME,
                    is_replayed=False,
                    status=OperationStatus.PENDING,
                ),
                wait_id: OperationInfo(
                    operation_id=wait_id,
                    operation_type=OperationType.WAIT,
                    sub_type=OperationSubType.WAIT,
                    name="resumed-wait",
                    parent_id=None,
                    start_time=START_TIME,
                    end_time=END_TIME,
                    is_replayed=False,
                    status=OperationStatus.SUCCEEDED,
                ),
            },
        )
    )
    plugin.on_operation_end(
        OperationEndInfo(
            operation_id=wait_id,
            operation_type=OperationType.WAIT,
            sub_type=OperationSubType.WAIT,
            name="resumed-wait",
            parent_id=None,
            start_time=START_TIME,
            end_time=END_TIME,
            is_replayed=False,
            status=OperationStatus.SUCCEEDED,
        )
    )
    plugin.on_operation_end(
        OperationEndInfo(
            operation_id=step_id,
            operation_type=OperationType.STEP,
            sub_type="Step",
            name="retrying-step",
            parent_id=None,
            start_time=START_TIME,
            end_time=END_TIME,
            is_replayed=False,
            status=OperationStatus.SUCCEEDED,
        )
    )
    plugin.on_invocation_end(_invocation_end_info())

    names = [s.name for s in exporter.get_finished_spans()]
    assert "resumed-wait" in names
    assert "retrying-step" in names
