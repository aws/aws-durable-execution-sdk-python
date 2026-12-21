"""Unit tests for CheckpointProcessor."""

from copy import deepcopy
from datetime import UTC, datetime, timedelta
from unittest.mock import Mock, patch

import pytest
from aws_durable_execution_sdk_python.lambda_service import (
    CheckpointOutput,
    CheckpointUpdatedExecutionState,
    Operation,
    OperationAction,
    OperationStatus,
    OperationType,
    OperationUpdate,
    StateOutput,
    WaitDetails,
)

from aws_durable_execution_sdk_python_testing.checkpoint.processor import (
    CheckpointProcessor,
)
from aws_durable_execution_sdk_python_testing.exceptions import (
    InvalidParameterValueException,
)
from aws_durable_execution_sdk_python_testing.execution import (
    Execution,
    ExecutionStatus,
)
from aws_durable_execution_sdk_python_testing.executor import Executor
from aws_durable_execution_sdk_python_testing.invoker import InProcessInvoker
from aws_durable_execution_sdk_python_testing.model import (
    StartDurableExecutionInput,
)
from aws_durable_execution_sdk_python_testing.scheduler import Scheduler
from aws_durable_execution_sdk_python_testing.stores.base import ExecutionStore
from aws_durable_execution_sdk_python_testing.stores.memory import (
    InMemoryExecutionStore,
)
from aws_durable_execution_sdk_python_testing.token import CheckpointToken


def _make_processor_with_started_execution() -> tuple[
    CheckpointProcessor, InMemoryExecutionStore, Execution, str
]:
    store = InMemoryExecutionStore()
    processor = CheckpointProcessor(store, Mock(spec=Scheduler))
    execution = Execution.new(
        StartDurableExecutionInput(
            account_id="123456789012",
            function_name="test-function",
            function_qualifier="$LATEST",
            execution_name="test-execution",
            execution_timeout_seconds=300,
            execution_retention_period_days=7,
            invocation_id="test-inv-id",
        )
    )
    execution.start()
    store.save(execution)
    token = execution.get_new_checkpoint_token()
    return processor, store, execution, token


def test_init():
    """Test CheckpointProcessor initialization."""
    store = Mock(spec=ExecutionStore)
    scheduler = Mock(spec=Scheduler)

    processor = CheckpointProcessor(store, scheduler)

    # Test that processor was created successfully by calling a public method
    # This indirectly verifies that internal components were initialized
    assert processor is not None

    # Test that we can add observers (verifies notifier is initialized)
    observer = Mock()
    processor.add_execution_observer(observer)  # Should not raise an exception


def test_add_execution_observer():
    """Test adding execution observer."""
    store = Mock(spec=ExecutionStore)
    scheduler = Mock(spec=Scheduler)

    processor = CheckpointProcessor(store, scheduler)
    observer = Mock()

    processor.add_execution_observer(observer)

    assert observer in processor._observers  # noqa: SLF001


def test_process_checkpoint_success():
    """End-to-end successful checkpoint through CheckpointProcessor.

    Uses real Execution + InMemoryExecutionStore; no mocks on internal
    dispatch because flow goes pin -> delta -> advance, which
    is meaningless against Mock state.
    """
    store = InMemoryExecutionStore()
    scheduler = Mock(spec=Scheduler)
    processor = CheckpointProcessor(store, scheduler)

    start_input = StartDurableExecutionInput(
        account_id="123456789012",
        function_name="test-function",
        function_qualifier="$LATEST",
        execution_name="test-execution",
        execution_timeout_seconds=300,
        execution_retention_period_days=7,
        invocation_id="test-inv-id",
    )
    execution = Execution.new(start_input)
    execution.start()
    store.save(execution)

    token = CheckpointToken(
        execution_arn=execution.durable_execution_arn, token_sequence=0
    ).to_str()

    updates = [
        OperationUpdate(
            operation_id="step-A",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
            name="step-A",
        )
    ]

    result = processor.process_checkpoint(token, updates, "client-token")

    assert isinstance(result, CheckpointOutput)
    assert isinstance(result.new_execution_state, CheckpointUpdatedExecutionState)
    # The freshly-started STEP op is the delta.
    assert any(
        op.operation_id == "step-A" for op in result.new_execution_state.operations
    )


@patch("aws_durable_execution_sdk_python_testing.checkpoint.core.CheckpointValidator")
def test_process_checkpoint_invalid_token_complete_execution(mock_validator):
    """Test checkpoint processing with complete execution."""
    store = Mock(spec=ExecutionStore)
    scheduler = Mock(spec=Scheduler)
    processor = CheckpointProcessor(store, scheduler)

    # Mock execution as complete
    execution = Mock(spec=Execution)
    execution.is_complete = True
    execution.token_sequence = 1
    execution.last_checkpoint = None  # no cached replay

    store.load.return_value = execution

    checkpoint_token = "test-token"  # noqa: S105
    updates = []

    with patch.object(CheckpointToken, "from_str") as mock_from_str:
        mock_token = Mock()
        mock_token.execution_arn = "arn:test"
        mock_token.token_sequence = 1
        mock_from_str.return_value = mock_token

        with pytest.raises(
            InvalidParameterValueException, match="Invalid checkpoint token"
        ):
            processor.process_checkpoint(checkpoint_token, updates, "client-token")


@patch("aws_durable_execution_sdk_python_testing.checkpoint.core.CheckpointValidator")
def test_process_checkpoint_invalid_token_sequence(mock_validator):
    """Test checkpoint processing with invalid token sequence."""
    store = Mock(spec=ExecutionStore)
    scheduler = Mock(spec=Scheduler)
    processor = CheckpointProcessor(store, scheduler)

    # Mock execution with different token sequence
    execution = Mock(spec=Execution)
    execution.is_complete = False
    execution.token_sequence = 2
    execution.last_checkpoint = None

    store.load.return_value = execution

    checkpoint_token = "test-token"  # noqa: S105
    updates = []

    with patch.object(CheckpointToken, "from_str") as mock_from_str:
        mock_token = Mock()
        mock_token.execution_arn = "arn:test"
        mock_token.token_sequence = 1  # Different from execution
        mock_from_str.return_value = mock_token

        with pytest.raises(
            InvalidParameterValueException, match="Invalid checkpoint token"
        ):
            processor.process_checkpoint(checkpoint_token, updates, "client-token")


def test_process_checkpoint_updates_execution_state():
    """Test that checkpoint processing applies updates and advances
    token_sequence. Uses real state because mocking the dispatcher
    internals no longer tracks the delta semantics."""
    store = InMemoryExecutionStore()
    scheduler = Mock(spec=Scheduler)
    processor = CheckpointProcessor(store, scheduler)

    start_input = StartDurableExecutionInput(
        account_id="123456789012",
        function_name="test-function",
        function_qualifier="$LATEST",
        execution_name="test-execution",
        execution_timeout_seconds=300,
        execution_retention_period_days=7,
        invocation_id="test-inv-id",
    )
    execution = Execution.new(start_input)
    execution.start()
    store.save(execution)

    token = CheckpointToken(
        execution_arn=execution.durable_execution_arn, token_sequence=0
    ).to_str()

    updates = [
        OperationUpdate(
            operation_id="test-id",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
            name="test-id",
        )
    ]

    processor.process_checkpoint(token, updates, "client-token")

    refreshed = store.load(execution.durable_execution_arn)
    assert refreshed.token_sequence == 1
    assert any(op.operation_id == "test-id" for op in refreshed.operations)


def _context_update(
    operation_id: str,
    action: OperationAction,
    parent_id: str | None = None,
    name: str | None = None,
    sub_type: str | None = None,
) -> OperationUpdate:
    return OperationUpdate(
        operation_id=operation_id,
        operation_type=OperationType.CONTEXT,
        action=action,
        parent_id=parent_id,
        name=name,
        sub_type=sub_type,
    )


def _step_update(
    operation_id: str, action: OperationAction, parent_id: str | None = None
) -> OperationUpdate:
    return OperationUpdate(
        operation_id=operation_id,
        operation_type=OperationType.STEP,
        action=action,
        parent_id=parent_id,
        name=operation_id,
    )


def test_get_execution_state_pages_replay_state_from_a_marker():
    """The in-process state read continues from a marker, honours MaxItems,
    and leaves out the descendants of a context that closed without them."""
    processor, store, execution, token = _make_processor_with_started_execution()
    processor.process_checkpoint(
        token,
        [
            _step_update("before", OperationAction.START),
            _context_update("closed", OperationAction.START),
            _step_update("hidden", OperationAction.START, parent_id="closed"),
            _context_update("closed", OperationAction.SUCCEED),
            _step_update("after-1", OperationAction.START),
            _step_update("after-2", OperationAction.START),
        ],
        None,
    )
    execution = store.load(execution.durable_execution_arn)
    token = execution.get_new_checkpoint_token()
    sequence = execution.token_sequence

    first = processor.get_execution_state(token, f"{sequence}:1", 2)
    second = processor.get_execution_state(token, first.next_marker, 2)

    assert isinstance(first, StateOutput)
    assert [op.operation_id for op in first.operations] == ["before", "closed"]
    assert [op.operation_id for op in second.operations] == ["after-1", "after-2"]
    assert second.next_marker is None
    assert "hidden" in [op.operation_id for op in execution.operations]


def test_get_execution_state_continues_an_invocation_marker_within_15_mib():
    """The invocation input holds 5 MiB of operations. The in-process state
    read that continues its marker holds 15 MiB."""
    processor, store, execution, token = _make_processor_with_started_execution()
    processor.process_checkpoint(
        token,
        [_step_update(f"op-{i}", OperationAction.START) for i in range(5)],
        None,
    )
    execution = store.load(execution.durable_execution_arn)
    for i in range(5):
        execution.operation_size_bytes[f"op-{i}"] = 4 * 1024 * 1024

    invocation_input = InProcessInvoker(Mock(), Mock()).create_invocation_input(
        execution
    )
    initial_state = invocation_input.initial_execution_state
    second_page = processor.get_execution_state(
        invocation_input.checkpoint_token, initial_state.next_marker
    )
    third_page = processor.get_execution_state(
        invocation_input.checkpoint_token, second_page.next_marker
    )

    assert [op.operation_id for op in initial_state.operations[1:]] == ["op-0"]
    assert [op.operation_id for op in second_page.operations] == [
        "op-1",
        "op-2",
        "op-3",
    ]
    assert [op.operation_id for op in third_page.operations] == ["op-4"]
    assert third_page.next_marker is None


def test_get_execution_state_without_max_items_returns_100_operations():
    """A state read that names no MaxItems gets the default page."""
    processor, store, execution, token = _make_processor_with_started_execution()
    processor.process_checkpoint(
        token,
        [_step_update(f"op-{i}", OperationAction.START) for i in range(104)],
        None,
    )
    execution = store.load(execution.durable_execution_arn)
    token = execution.get_new_checkpoint_token()

    # EXECUTION and 104 steps: 105 visible operations.
    first = processor.get_execution_state(token, f"{execution.token_sequence}:0")
    second = processor.get_execution_state(token, first.next_marker)

    assert first.operations == execution.operations[:100]
    assert first.next_marker == f"{execution.token_sequence}:100"
    assert second.operations == execution.operations[100:]
    assert second.next_marker is None


def test_get_execution_state_rejects_a_marker_past_the_visible_operations():
    processor, store, execution, token = _make_processor_with_started_execution()
    processor.process_checkpoint(
        token,
        [
            _context_update("closed", OperationAction.START),
            _step_update("hidden", OperationAction.START, parent_id="closed"),
            _context_update("closed", OperationAction.SUCCEED),
        ],
        None,
    )
    execution = store.load(execution.durable_execution_arn)

    # Three operations are stored, two are visible: EXECUTION and "closed".
    with pytest.raises(InvalidParameterValueException, match="Invalid marker"):
        processor.get_execution_state(
            execution.get_new_checkpoint_token(), f"{execution.token_sequence}:2"
        )


def test_checkpoint_response_returns_descendants_that_replay_state_omits():
    """A checkpoint response is the complete delta, never the replay view."""
    processor, _store, _execution, token = _make_processor_with_started_execution()

    output = processor.process_checkpoint(
        token,
        [
            _context_update("closed", OperationAction.START),
            _step_update("hidden", OperationAction.START, parent_id="closed"),
            _step_update("hidden", OperationAction.SUCCEED, parent_id="closed"),
            _context_update("closed", OperationAction.SUCCEED),
        ],
        None,
    )

    returned = {op.operation_id: op for op in output.new_execution_state.operations}
    assert returned["hidden"].status is OperationStatus.SUCCEEDED
    assert returned["closed"].to_dict()["ContextDetails"]["ReplayChildren"] is False


def test_closing_update_cannot_move_a_context_under_its_own_child():
    """One batch starts A, starts B under A, then closes A naming B as its
    parent. A keeps the parent its START recorded, so no cycle forms."""
    processor, store, execution, token = _make_processor_with_started_execution()
    output = processor.process_checkpoint(
        token, [_context_update("root", OperationAction.START)], None
    )

    processor.process_checkpoint(
        output.checkpoint_token,
        [
            _context_update("A", OperationAction.START, parent_id="root"),
            _context_update("B", OperationAction.START, parent_id="A"),
            _context_update("A", OperationAction.SUCCEED, parent_id="B"),
        ],
        None,
    )

    stored = {
        op.operation_id: op
        for op in store.load(execution.durable_execution_arn).operations
    }
    assert stored["A"].parent_id == "root"
    assert stored["A"].status is OperationStatus.SUCCEEDED
    assert stored["B"].parent_id == "A"


@pytest.mark.parametrize(
    ("started_as", "closed_as", "action"),
    [
        (OperationType.CONTEXT, OperationType.STEP, OperationAction.SUCCEED),
        (OperationType.CONTEXT, OperationType.STEP, OperationAction.FAIL),
        (OperationType.CONTEXT, OperationType.STEP, OperationAction.RETRY),
        (OperationType.STEP, OperationType.CONTEXT, OperationAction.SUCCEED),
        (OperationType.STEP, OperationType.CONTEXT, OperationAction.FAIL),
    ],
    ids=[
        "context-then-step-succeed",
        "context-then-step-fail",
        "context-then-step-retry",
        "step-then-context-succeed",
        "step-then-context-fail",
    ],
)
def test_update_after_start_in_one_request_cannot_change_the_type(
    started_as: OperationType, closed_as: OperationType, action: OperationAction
):
    """A request may START a step or context and close it, or retry the
    step, in a second update. That update must name the same type.
    Otherwise the whole request is rejected and nothing of it is stored."""
    processor, store, execution, token = _make_processor_with_started_execution()
    before = deepcopy(store.load(execution.durable_execution_arn).to_json_dict())

    with pytest.raises(
        InvalidParameterValueException, match="Inconsistent operation type."
    ):
        processor.process_checkpoint(
            token,
            [
                _step_update("other", OperationAction.START),
                OperationUpdate(
                    operation_id="mixed",
                    operation_type=started_as,
                    action=OperationAction.START,
                ),
                OperationUpdate(
                    operation_id="mixed",
                    operation_type=closed_as,
                    action=action,
                ),
            ],
            None,
        )

    assert store.load(execution.durable_execution_arn).to_json_dict() == before


@pytest.mark.parametrize(
    ("started_as", "action", "close_status"),
    [
        (OperationType.STEP, OperationAction.SUCCEED, ExecutionStatus.SUCCEEDED),
        (OperationType.CONTEXT, OperationAction.FAIL, ExecutionStatus.FAILED),
    ],
    ids=["step-then-execution-succeed", "context-then-execution-fail"],
)
def test_execution_update_may_share_the_id_of_an_operation_started_before_it(
    started_as: OperationType, action: OperationAction, close_status: ExecutionStatus
):
    """The EXECUTION update ends the request. It closes the execution and
    leaves the operation started under the same ID as that START stored it."""
    processor, store, execution, token = _make_processor_with_started_execution()
    executor = Executor(store, Mock(spec=Scheduler), Mock(), processor)
    processor.add_execution_observer(executor)

    processor.process_checkpoint(
        token,
        [
            OperationUpdate(
                operation_id="shared",
                operation_type=started_as,
                action=OperationAction.START,
                name="shared",
            ),
            OperationUpdate(
                operation_id="shared",
                operation_type=OperationType.EXECUTION,
                action=action,
                payload="done" if action is OperationAction.SUCCEED else None,
            ),
        ],
        None,
    )

    stored = store.load(execution.durable_execution_arn)
    assert stored.close_status is close_status
    shared = next(op for op in stored.operations if op.operation_id == "shared")
    assert shared.operation_type is started_as
    assert shared.status is OperationStatus.STARTED
    assert shared.to_dict() == {
        "Id": "shared",
        "Type": started_as.value,
        "Status": "STARTED",
        "Name": "shared",
        "StartTimestamp": shared.start_timestamp,
        **(
            {"StepDetails": {"Attempt": 0}}
            if started_as is OperationType.STEP
            else {"ContextDetails": {"Result": None}}
        ),
    }


@pytest.mark.parametrize(
    ("started_as", "updated_as", "action"),
    [
        (OperationType.STEP, OperationType.CONTEXT, OperationAction.RETRY),
        (OperationType.CONTEXT, OperationType.STEP, OperationAction.CANCEL),
    ],
    ids=["step-then-context-retry", "context-then-step-cancel"],
)
def test_update_after_start_with_an_action_its_type_lacks_is_invalid(
    started_as: OperationType, updated_as: OperationType, action: OperationAction
):
    """A second update whose type has no such action fails as an invalid
    action, not as a type change, and nothing of the request is stored."""
    processor, store, execution, token = _make_processor_with_started_execution()
    before = deepcopy(store.load(execution.durable_execution_arn).to_json_dict())

    with pytest.raises(
        InvalidParameterValueException,
        match="Invalid action for the given operation type.",
    ):
        processor.process_checkpoint(
            token,
            [
                OperationUpdate(
                    operation_id="mixed",
                    operation_type=started_as,
                    action=OperationAction.START,
                ),
                OperationUpdate(
                    operation_id="mixed",
                    operation_type=updated_as,
                    action=action,
                ),
            ],
            None,
        )

    assert store.load(execution.durable_execution_arn).to_json_dict() == before


def test_wait_cancel_after_a_step_start_reports_the_wait_state_error():
    """A WAIT CANCEL for an ID the same request started as a STEP fails
    as a cancel of a wait that does not exist, not as a type change."""
    processor, store, execution, token = _make_processor_with_started_execution()
    before = deepcopy(store.load(execution.durable_execution_arn).to_json_dict())

    with pytest.raises(
        InvalidParameterValueException,
        match="Cannot cancel a WAIT that does not exist or has already completed.",
    ):
        processor.process_checkpoint(
            token,
            [
                _step_update("shared", OperationAction.START),
                OperationUpdate(
                    operation_id="shared",
                    operation_type=OperationType.WAIT,
                    action=OperationAction.CANCEL,
                ),
            ],
            None,
        )

    assert store.load(execution.durable_execution_arn).to_json_dict() == before


def test_closing_update_without_identity_keeps_the_stored_identity():
    """An existing operation that closes with only its ID and type keeps the
    name, subtype, parent and start time its START recorded."""
    processor, store, execution, token = _make_processor_with_started_execution()
    output = processor.process_checkpoint(
        token,
        [
            _context_update("root", OperationAction.START),
            _context_update(
                "child",
                OperationAction.START,
                parent_id="root",
                name="load-order",
                sub_type="RunInChildContext",
            ),
        ],
        None,
    )
    started = store.load(execution.durable_execution_arn).operations[-1]

    processor.process_checkpoint(
        output.checkpoint_token,
        [_context_update("child", OperationAction.SUCCEED)],
        None,
    )

    closed = store.load(execution.durable_execution_arn).operations[-1]
    assert closed.status is OperationStatus.SUCCEEDED
    assert closed.operation_id == "child"
    assert closed.operation_type is OperationType.CONTEXT
    assert closed.sub_type == "RunInChildContext"
    assert closed.name == "load-order"
    assert closed.parent_id == "root"
    assert closed.start_timestamp == started.start_timestamp


def test_process_checkpoint_idempotent_replay():
    """Covers the in-process _maybe_replay_cached path. Two calls with
    the same (client_token, inbound_checkpoint_token) return the same
    outbound token and operations list."""
    store = InMemoryExecutionStore()
    scheduler = Mock(spec=Scheduler)
    processor = CheckpointProcessor(store, scheduler)

    start_input = StartDurableExecutionInput(
        account_id="123456789012",
        function_name="test-function",
        function_qualifier="$LATEST",
        execution_name="test-execution",
        execution_timeout_seconds=300,
        execution_retention_period_days=7,
        invocation_id="inv-idem",
    )
    execution = Execution.new(start_input)
    execution.start()
    store.save(execution)

    inbound = CheckpointToken(
        execution_arn=execution.durable_execution_arn, token_sequence=0
    ).to_str()
    updates = [
        OperationUpdate(
            operation_id="step-A",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
            name="step-A",
        )
    ]

    r1 = processor.process_checkpoint(inbound, updates, "c1")
    r2 = processor.process_checkpoint(inbound, updates, "c1")

    assert r1.checkpoint_token == r2.checkpoint_token
    # token_sequence didn't double-advance: replay returned the
    # cached response without applying updates again.
    assert store.load(execution.durable_execution_arn).token_sequence == 1


def test_checkpoint_from_superseded_invocation_is_rejected():
    """A checkpoint carrying a prior invocation's token is rejected once
    a new invocation has been dispatched.

    Reproduces the case where a handler outlives its deadline: the
    runner dispatches a fresh invocation, and the earlier invocation
    that is still running must not be able to checkpoint against the
    live execution.
    """
    store = InMemoryExecutionStore()
    scheduler = Mock(spec=Scheduler)
    processor = CheckpointProcessor(store, scheduler)

    start_input = StartDurableExecutionInput(
        account_id="123456789012",
        function_name="test-function",
        function_qualifier="$LATEST",
        execution_name="test-execution",
        execution_timeout_seconds=300,
        execution_retention_period_days=7,
        invocation_id="test-inv-id",
    )
    execution = Execution.new(start_input)
    execution.start()

    # First invocation is dispatched; capture the token handed to it.
    execution.begin_new_invocation()
    store.save(execution)
    stale_token = execution.get_new_checkpoint_token()

    # A new invocation supersedes the first (e.g. after a timeout).
    execution.begin_new_invocation()
    store.save(execution)
    current_token = execution.get_new_checkpoint_token()

    updates = [
        OperationUpdate(
            operation_id="step-A",
            operation_type=OperationType.STEP,
            action=OperationAction.START,
            name="step-A",
        )
    ]

    # The superseded invocation's checkpoint is rejected.
    with pytest.raises(InvalidParameterValueException):
        processor.process_checkpoint(stale_token, updates, "client-token")

    # The current invocation's checkpoint is accepted.
    result = processor.process_checkpoint(current_token, updates, "client-token")
    assert isinstance(result, CheckpointOutput)


def test_process_checkpoint_delivers_due_wait_completion() -> None:
    """A wait whose scheduled end has passed is completed by the
    checkpoint and returned in the same response delta."""
    store = InMemoryExecutionStore()
    scheduler = Mock(spec=Scheduler)
    processor = CheckpointProcessor(store, scheduler)

    start_input = StartDurableExecutionInput(
        account_id="123456789012",
        function_name="test-function",
        function_qualifier="$LATEST",
        execution_name="test-execution",
        execution_timeout_seconds=300,
        execution_retention_period_days=7,
        invocation_id="test-inv-id",
    )
    execution = Execution.new(start_input)
    execution.start()

    past: datetime = datetime.now(UTC) - timedelta(seconds=5)
    execution.operations.append(
        Operation(
            operation_id="wait-1",
            parent_id=None,
            name="due-wait",
            start_timestamp=past,
            operation_type=OperationType.WAIT,
            status=OperationStatus.STARTED,
            wait_details=WaitDetails(scheduled_end_timestamp=past),
        )
    )
    store.save(execution)

    token: str = CheckpointToken(
        execution_arn=execution.durable_execution_arn, token_sequence=0
    ).to_str()

    result: CheckpointOutput = processor.process_checkpoint(token, [], None)

    returned = {op.operation_id: op for op in result.new_execution_state.operations}
    assert "wait-1" in returned
    assert returned["wait-1"].status is OperationStatus.SUCCEEDED

    persisted = store.load(execution.durable_execution_arn)
    persisted_wait = next(
        op for op in persisted.operations if op.operation_id == "wait-1"
    )
    assert persisted_wait.status is OperationStatus.SUCCEEDED


def test_paused_checkpoint_returns_no_token() -> None:
    processor, store, execution, token = _make_processor_with_started_execution()
    execution.pause()
    store.save(execution)

    response = processor.process_checkpoint(token, [], "c1")

    assert response.checkpoint_token is None


def test_paused_checkpoint_persists_step_update_without_returning_state() -> None:
    processor, store, execution, token = _make_processor_with_started_execution()
    execution.pause()
    store.save(execution)
    update = OperationUpdate(
        operation_id="step-A",
        operation_type=OperationType.STEP,
        action=OperationAction.START,
        name="step-A",
    )

    response = processor.process_checkpoint(token, [update], "c1")

    assert response.checkpoint_token is None
    assert response.new_execution_state.operations == []
    persisted = store.load(execution.durable_execution_arn)
    assert persisted.handler_seen_seq == 0
    assert [
        op.operation_id
        for op in persisted.get_navigable_operations()
        if op.operation_type is OperationType.STEP
    ] == ["step-A"]


def test_empty_paused_checkpoint_advances_token_sequence_once() -> None:
    processor, store, execution, token = _make_processor_with_started_execution()
    previous_sequence = execution.token_sequence

    execution.pause()
    store.save(execution)
    processor.process_checkpoint(token, [], "c1")

    assert (
        store.load(execution.durable_execution_arn).token_sequence
        == previous_sequence + 1
    )


def test_paused_checkpoint_does_not_create_idempotency_record() -> None:
    processor, store, execution, token = _make_processor_with_started_execution()
    assert execution.last_checkpoint is None
    execution.pause()
    store.save(execution)

    processor.process_checkpoint(token, [], "c1")

    assert store.load(execution.durable_execution_arn).last_checkpoint is None


@pytest.mark.parametrize("retry_client_token", ["c1", None, "different-client-token"])
def test_paused_checkpoint_retry_is_rejected_while_paused(
    retry_client_token: str | None,
) -> None:
    processor, store, execution, token = _make_processor_with_started_execution()
    arn = execution.durable_execution_arn

    execution.pause()
    store.save(execution)
    processor.process_checkpoint(token, [], "c1")

    assert store.load(arn).is_paused is True

    before_retry = deepcopy(store.load(arn).to_json_dict())

    with pytest.raises(
        InvalidParameterValueException, match="^Invalid checkpoint token$"
    ):
        processor.process_checkpoint(token, [], retry_client_token)
    assert store.load(arn).to_json_dict() == before_retry


@pytest.mark.parametrize("retry_client_token", ["c1", None, "different-client-token"])
def test_paused_checkpoint_retry_is_rejected_even_after_resume(
    retry_client_token: str | None,
) -> None:
    processor, store, execution, token = _make_processor_with_started_execution()
    arn = execution.durable_execution_arn

    execution.pause()
    store.save(execution)
    processor.process_checkpoint(token, [], "c1")
    execution.resume()
    store.save(execution)

    assert store.load(arn).is_paused is False

    before_retry = deepcopy(store.load(arn).to_json_dict())

    with pytest.raises(
        InvalidParameterValueException, match="^Invalid checkpoint token$"
    ):
        processor.process_checkpoint(token, [], retry_client_token)
    assert store.load(arn).to_json_dict() == before_retry


def test_pause_execution_answers_next_checkpoint_without_token() -> None:
    processor, store, execution, token = _make_processor_with_started_execution()

    processor.pause_execution(execution.durable_execution_arn)

    assert store.load(execution.durable_execution_arn).is_paused
    assert processor.process_checkpoint(token, [], "c1").checkpoint_token is None


def test_pause_execution_leaves_existing_pause_unchanged() -> None:
    processor, store, execution, _token = _make_processor_with_started_execution()
    execution.pause()
    execution.defer_invocation()
    store.save(execution)

    processor.pause_execution(execution.durable_execution_arn)

    assert store.load(execution.durable_execution_arn).has_deferred_invocation


def test_pause_execution_leaves_completed_execution_unchanged() -> None:
    processor, store, execution, _token = _make_processor_with_started_execution()
    execution.complete_success(result=None)
    store.save(execution)

    processor.pause_execution(execution.durable_execution_arn)

    assert not store.load(execution.durable_execution_arn).is_paused
