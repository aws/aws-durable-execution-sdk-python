"""The cloud runner fails a distributed map instead of hiding it.

The testing library does not model distributed maps yet, so
events_to_operations rejects a DistributedMapStarted event. Before this
behaviour, from_execution_history caught that rejection, dropped every
operation, and still reported the execution's own status. A caller then saw a
succeeded execution with no distributed map operation in it.
"""

from datetime import UTC, datetime

import pytest

from aws_durable_execution_sdk_python_testing.exceptions import (
    DurableFunctionsTestError,
    InvalidParameterValueException,
)
from aws_durable_execution_sdk_python_testing.model import (
    Event,
    GetDurableExecutionHistoryResponse,
    GetDurableExecutionResponse,
    events_to_operations,
)
from aws_durable_execution_sdk_python_testing.runner import DurableFunctionTestResult

_TIMESTAMP = datetime(2026, 11, 30, tzinfo=UTC)


def _history(event_type: str) -> GetDurableExecutionHistoryResponse:
    return GetDurableExecutionHistoryResponse(
        events=[
            Event(
                event_type=event_type,
                event_id=1,
                event_timestamp=_TIMESTAMP,
                operation_id="operation",
                name="a-map-run",
            )
        ]
    )


def _succeeded_execution() -> GetDurableExecutionResponse:
    return GetDurableExecutionResponse(
        durable_execution_arn="arn:execution",
        durable_execution_name="execution",
        function_arn="arn:function",
        status="SUCCEEDED",
        start_timestamp=_TIMESTAMP,
    )


def test_events_to_operations_rejects_a_distributed_map_event():
    """The rejection itself is expected: the library does not model the event."""
    with pytest.raises(InvalidParameterValueException, match="Unknown event type"):
        events_to_operations(_history("DistributedMapStarted").events)


def test_from_execution_history_fails_on_a_distributed_map_event():
    """The rejection surfaces as a clear error, not a succeeded empty result."""
    with pytest.raises(
        DurableFunctionsTestError,
        match="Distributed map is not supported by the testing library yet",
    ):
        DurableFunctionTestResult.from_execution_history(
            _succeeded_execution(), _history("DistributedMapStarted")
        )


def test_from_execution_history_still_tolerates_another_unknown_event():
    """Only the distributed map case became a hard error."""
    result = DurableFunctionTestResult.from_execution_history(
        _succeeded_execution(), _history("SomeFutureEventType")
    )
    assert result.operations == []
