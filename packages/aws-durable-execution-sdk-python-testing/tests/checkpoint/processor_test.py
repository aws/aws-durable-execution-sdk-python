"""Unit tests for CheckpointProcessor."""

import threading
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from unittest.mock import Mock, patch

import pytest
from aws_durable_execution_sdk_python.lambda_service import (
    CheckpointOutput,
    CheckpointUpdatedExecutionState,
    ContextOptions,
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
from aws_durable_execution_sdk_python_testing.execution import Execution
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
    op_id: str,
    action: OperationAction,
    parent_id: str | None = None,
    context_options: ContextOptions | None = None,
) -> OperationUpdate:
    return OperationUpdate(
        operation_id=op_id,
        operation_type=OperationType.CONTEXT,
        action=action,
        parent_id=parent_id,
        name=op_id,
        context_options=context_options,
    )


def _step_update(op_id: str, parent_id: str | None = None) -> OperationUpdate:
    return OperationUpdate(
        operation_id=op_id,
        operation_type=OperationType.STEP,
        action=OperationAction.START,
        parent_id=parent_id,
        name=op_id,
    )


# A completed context that does not retain its children, between two
# top-level steps. Replay state omits "child-1" and "child-2".
_COMPLETED_CONTEXT_UPDATES: list[OperationUpdate] = [
    _step_update("before"),
    _context_update("context", OperationAction.START),
    _step_update("child-1", parent_id="context"),
    _step_update("child-2", parent_id="context"),
    _context_update("context", OperationAction.SUCCEED),
    _step_update("after"),
]
_ALL_IDS: list[str] = ["before", "context", "child-1", "child-2", "after"]
_REPLAY_IDS: list[str] = ["before", "context", "after"]


def _ids(operations: list[Operation]) -> list[str]:
    return [
        op.operation_id
        for op in operations
        if op.operation_type is not OperationType.EXECUTION
    ]


def _checkpoint_completed_context(
    max_invocation_page_bytes: int | None = None,
) -> tuple[CheckpointProcessor, InMemoryExecutionStore, CheckpointOutput]:
    """Checkpoint ``_COMPLETED_CONTEXT_UPDATES`` on a started execution.

    The processor keeps its default page byte budget unless one is given.
    """
    store = InMemoryExecutionStore()
    scheduler = Mock(spec=Scheduler)
    processor = (
        CheckpointProcessor(store, scheduler)
        if max_invocation_page_bytes is None
        else CheckpointProcessor(
            store, scheduler, max_invocation_page_bytes=max_invocation_page_bytes
        )
    )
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
    output = processor.process_checkpoint(
        execution.get_new_checkpoint_token(), _COMPLETED_CONTEXT_UPDATES, "client"
    )
    return processor, store, output


def test_get_execution_state_returns_replay_state() -> None:
    """The in-process read omits the children of the completed context and
    returns everything else in one page under the default bounds."""
    processor, _store, output = _checkpoint_completed_context()
    assert output.checkpoint_token is not None

    result = processor.get_execution_state(output.checkpoint_token, "")

    assert isinstance(result, StateOutput)
    assert result.operations[0].operation_type is OperationType.EXECUTION
    assert _ids(result.operations) == _REPLAY_IDS
    assert result.next_marker is None


def test_get_execution_state_pages_replay_state_by_byte_budget() -> None:
    """The in-process read honours the invocation page byte budget, and its
    markers continue until every visible operation was returned once."""
    # Each operation here has the floor size of one byte.
    processor, _store, output = _checkpoint_completed_context(
        max_invocation_page_bytes=2
    )
    assert output.checkpoint_token is not None

    pages: list[list[Operation]] = []
    marker: str | None = ""
    while marker is not None:
        result = processor.get_execution_state(output.checkpoint_token, marker)
        pages.append(result.operations)
        marker = result.next_marker

    assert [len(page) for page in pages] == [2, 2]
    assert _ids([op for page in pages for op in page]) == _REPLAY_IDS


def test_get_execution_state_bounds_page_by_max_items() -> None:
    processor, _store, output = _checkpoint_completed_context()
    assert output.checkpoint_token is not None

    first = processor.get_execution_state(output.checkpoint_token, "", 3)
    assert first.next_marker is not None
    second = processor.get_execution_state(
        output.checkpoint_token, first.next_marker, 3
    )

    assert len(first.operations) == 3
    assert _ids(first.operations + second.operations) == _REPLAY_IDS
    assert second.next_marker is None


def test_get_execution_state_rejects_marker_past_replay_state() -> None:
    """A marker indexes the visible operations, not the stored ones."""
    processor, store, output = _checkpoint_completed_context()
    assert output.checkpoint_token is not None
    token = CheckpointToken.from_str(output.checkpoint_token)
    stored_count = len(store.load(token.execution_arn).operations)

    with pytest.raises(InvalidParameterValueException, match="Invalid marker"):
        processor.get_execution_state(
            output.checkpoint_token, f"{token.token_sequence}:{stored_count}"
        )


def test_checkpoint_delta_and_store_keep_operations_omitted_from_replay_state() -> None:
    """The checkpoint response, its idempotent replay and the stored
    execution keep the children that replay state omits."""
    processor, store, output = _checkpoint_completed_context()
    assert output.new_execution_state is not None
    assert output.checkpoint_token is not None
    arn = CheckpointToken.from_str(output.checkpoint_token).execution_arn
    inbound = CheckpointToken(execution_arn=arn, token_sequence=0).to_str()

    replayed = processor.process_checkpoint(
        inbound, _COMPLETED_CONTEXT_UPDATES, "client"
    )

    assert _ids(output.new_execution_state.operations) == _ALL_IDS
    assert replayed.new_execution_state is not None
    assert _ids(replayed.new_execution_state.operations) == _ALL_IDS
    assert _ids(store.load(arn).operations) == _ALL_IDS
    state = processor.get_execution_state(output.checkpoint_token, "")
    assert _ids(state.operations) == _REPLAY_IDS


_RETAIN_CHILDREN = ContextOptions(replay_children=True)


@pytest.mark.parametrize(
    ("updates", "replay_ids"),
    [
        (
            [
                _context_update("x", OperationAction.START),
                _context_update(
                    "x",
                    OperationAction.SUCCEED,
                    parent_id="x",
                    context_options=_RETAIN_CHILDREN,
                ),
                _step_update("child", parent_id="x"),
            ],
            ["x", "child"],
        ),
        (
            [
                _context_update("a", OperationAction.START),
                _context_update("b", OperationAction.START, parent_id="a"),
                _context_update(
                    "a",
                    OperationAction.SUCCEED,
                    parent_id="b",
                    context_options=_RETAIN_CHILDREN,
                ),
                _step_update("child", parent_id="b"),
            ],
            ["a", "b", "child"],
        ),
        (
            [
                _context_update("a", OperationAction.START),
                _context_update("b", OperationAction.START, parent_id="a"),
                _context_update("a", OperationAction.SUCCEED, parent_id="b"),
                _step_update("child", parent_id="b"),
            ],
            [],
        ),
    ],
    ids=["own-parent", "two-contexts", "two-contexts-without-replay-children"],
)
def test_get_execution_state_returns_when_stored_parents_form_a_cycle(
    updates: list[OperationUpdate], replay_ids: list[str]
) -> None:
    """A checkpoint can close a context under a parent that leads back to
    it, because a batch may name a parent that it started itself. The state
    read still returns. It keeps the operations on the cycle and under it,
    unless a context on the cycle completed without ReplayChildren."""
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
    output = processor.process_checkpoint(
        execution.get_new_checkpoint_token(), updates, "client"
    )
    token = output.checkpoint_token
    assert token is not None
    stored = store.load(execution.durable_execution_arn).operations
    assert _ids(stored) == list(dict.fromkeys(u.operation_id for u in updates))

    # Read on another thread, so that a read that never returns fails this
    # test instead of blocking the run.
    pages: list[StateOutput] = []
    reader = threading.Thread(
        target=lambda: pages.append(processor.get_execution_state(token, "")),
        daemon=True,
    )
    reader.start()
    reader.join(timeout=5)

    assert pages, "GetDurableExecutionState did not return"
    assert _ids(pages[0].operations) == replay_ids
    assert pages[0].next_marker is None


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
