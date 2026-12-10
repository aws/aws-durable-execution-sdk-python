"""Unit tests for the distributed map reader helper."""

from __future__ import annotations

import json
import threading
from typing import Any

import pytest

from aws_durable_execution_sdk_python import (
    DistributedMapReaderContext,
)
from aws_durable_execution_sdk_python.dmap.processor import (
    process_distributed_map_batch,
)
from aws_durable_execution_sdk_python.dmap.reader import (
    ReaderPage,
    read_distributed_map_page,
)
from aws_durable_execution_sdk_python.exceptions import (
    ValidationError,
)
from aws_durable_execution_sdk_python.filesystem_serdes import FileSystemSerDes
from aws_durable_execution_sdk_python.serdes import SerDes, SerDesContext


_RUN_ARN = (
    "arn:aws:lambda:us-east-1:123456789012:function:fn:$LATEST"
    "/durable-execution/exec1/invoke1/distributed-map-run/abc"
)


class _PrefixSerDes(SerDes[Any]):
    """A serdes whose prefix shows which of a helper's serdes options ran."""

    def __init__(self, prefix: str) -> None:
        self.prefix = prefix

    def serialize(self, value: Any, _serdes_context: SerDesContext) -> str:
        return self.prefix + json.dumps(value)

    def deserialize(self, data: str, _serdes_context: SerDesContext) -> Any:
        return json.loads(data.removeprefix(self.prefix))


def _processor_event(records: list[dict[str, Any]]) -> dict[str, Any]:
    return {"distributedMapRunArn": _RUN_ARN, "records": records}


def _reader_event(
    state: str | None = None, max_items_per_page: int = 10
) -> dict[str, Any]:
    return {
        "distributedMapRunArn": _RUN_ARN,
        "state": state,
        "maxItemsPerPage": max_items_per_page,
    }


def test_reader_returns_items_and_next_state_then_exhausts():
    def read(state, max_items_per_page, _ctx):
        if state is None:
            return ReaderPage(items=[1, 2][:max_items_per_page], next_state={"page": 1})
        return ReaderPage(items=[3])

    first = read_distributed_map_page(_reader_event(), read)
    assert first["items"] == ["1", "2"]
    assert first["nextState"] == '{"page": 1}'

    second = read_distributed_map_page(_reader_event(state='{"page": 1}'), read)
    assert second["items"] == ["3"]
    assert "nextState" not in second


def test_reader_serializes_items_with_the_item_serdes():
    """An item serdes encodes each item, so the processor's can decode it."""

    class _UpperSerDes(SerDes[Any]):
        def serialize(self, value: Any, _serdes_context: SerDesContext) -> str:
            return json.dumps(value.upper())

        def deserialize(self, data: str, _serdes_context: SerDesContext) -> Any:
            return json.loads(data).lower()

    serdes = _UpperSerDes()
    page = read_distributed_map_page(
        _reader_event(),
        lambda _s, _max, _ctx: ReaderPage(items=["a", "b"]),
        item_serdes=serdes,
    )
    assert page["items"] == ['"A"', '"B"']

    seen = []
    process_distributed_map_batch(
        _processor_event(
            [{"itemId": str(i), "body": body} for i, body in enumerate(page["items"])]
        ),
        lambda items, _ctx: seen.extend(items),
        item_serdes=serdes,
    )
    assert seen == ["a", "b"]


def test_reader_item_serdes_is_separate_from_the_state_serdes():
    """Items use the item serdes and next_state uses the state serdes."""
    page = read_distributed_map_page(
        _reader_event(state='state:"in"'),
        lambda state, _max, _ctx: ReaderPage(items=[state], next_state="s"),
        item_serdes=_PrefixSerDes("item:"),
        state_serdes=_PrefixSerDes("state:"),
    )
    assert page["items"] == ['item:"in"']
    assert page["nextState"] == 'state:"s"'


def test_reader_receives_the_page_bound():
    """The page bound reaches func, so a reader can page to it."""
    page = read_distributed_map_page(
        _reader_event(max_items_per_page=3),
        lambda _s, max_items_per_page, _ctx: ReaderPage(
            items=list(range(max_items_per_page))
        ),
    )
    assert page["items"] == ["0", "1", "2"]


def test_reader_rejects_page_over_max_items_per_page():
    with pytest.raises(ValidationError, match="exceeding maxItemsPerPage"):
        read_distributed_map_page(
            _reader_event(max_items_per_page=2),
            lambda _s, _max, _ctx: ReaderPage(items=[1, 2, 3]),
        )


@pytest.mark.parametrize("items", [[1], []], ids=["with_items", "empty_page"])
def test_reader_rejects_an_unchanged_next_state(items):
    """The service fails the run over this, so the helper rejects it at the source."""
    with pytest.raises(ValidationError, match="must differ from the state"):
        read_distributed_map_page(
            _reader_event(state='{"page": 1}'),
            lambda s, _max, _ctx: ReaderPage(items=items, next_state=s),
        )


def test_reader_allows_an_advanced_next_state():
    page = read_distributed_map_page(
        _reader_event(state='{"page": 1}'),
        lambda _s, _max, _ctx: ReaderPage(items=[], next_state={"page": 2}),
    )
    assert page == {"items": [], "nextState": '{"page": 2}'}


def test_reader_rejects_non_reader_envelope():
    with pytest.raises(ValidationError, match="reader envelope"):
        read_distributed_map_page(
            {"distributedMapRunArn": _RUN_ARN, "state": None},
            lambda _state, _max, _ctx: ReaderPage(items=[]),
        )


class _RecordingSerDes(SerDes[Any]):
    """A JSON serdes that records every context it is called with."""

    def __init__(self) -> None:
        self.contexts: list[SerDesContext] = []
        self._lock = threading.Lock()

    def serialize(self, value: Any, serdes_context: SerDesContext) -> str:
        with self._lock:
            self.contexts.append(serdes_context)
        return json.dumps(value)

    def deserialize(self, data: str, serdes_context: SerDesContext) -> Any:
        with self._lock:
            self.contexts.append(serdes_context)
        return json.loads(data)


def _read(fs: FileSystemSerDes, data: str) -> Any:
    return fs.deserialize(data, SerDesContext())


def test_reader_stores_items_and_next_state_under_their_own_keys(tmp_path):
    fs = FileSystemSerDes(str(tmp_path))

    def read(state, _max, _ctx):
        page = 0 if state is None else state["page"]
        return ReaderPage(
            items=[f"r{page}-0", f"r{page}-1"], next_state={"page": page + 1}
        )

    first = read_distributed_map_page(
        {"distributedMapRunArn": _RUN_ARN, "maxItemsPerPage": 10},
        read,
        item_serdes=fs,
        state_serdes=fs,
    )
    assert len({*first["items"], first["nextState"]}) == 3
    assert [_read(fs, i) for i in first["items"]] == ["r0-0", "r0-1"]
    assert _read(fs, first["nextState"]) == {"page": 1}

    second = read_distributed_map_page(
        _reader_event(state=first["nextState"]),
        read,
        item_serdes=fs,
        state_serdes=fs,
    )
    assert [_read(fs, i) for i in second["items"]] == ["r1-0", "r1-1"]
    assert _read(fs, second["nextState"]) == {"page": 2}
    # Page 2 leaves page 1's items and state in place.
    assert [_read(fs, i) for i in first["items"]] == ["r0-0", "r0-1"]
    assert _read(fs, first["nextState"]) == {"page": 1}


def test_reader_reads_and_writes_each_value_under_its_own_context():
    serdes = _RecordingSerDes()
    read_distributed_map_page(
        _reader_event(state='"in"'),
        lambda _s, _max, _ctx: ReaderPage(items=[1, 2], next_state="next"),
        item_serdes=serdes,
        state_serdes=serdes,
    )
    keys = {(c.durable_execution_arn, c.operation_id) for c in serdes.contexts}
    assert len(keys) == len(serdes.contexts) == 4


def test_reader_state_is_read_under_a_different_context_than_it_was_written():
    """next_state is written as one call's output and read as the next call's input.

    So the write context and the read context always differ. Pins the context
    requirement documented in the serdes module.
    """
    serdes = _RecordingSerDes()

    # The next state has to advance, or the helper rejects it for repeating
    # the position it was called with.
    def read(state, _max, _ctx):
        return ReaderPage(items=[], next_state="page-2" if state else "page-1")

    first = read_distributed_map_page(
        {"distributedMapRunArn": _RUN_ARN, "maxItemsPerPage": 10},
        read,
        state_serdes=serdes,
    )
    # No input state on the first call, so the only context is the write.
    assert len(serdes.contexts) == 1
    wrote = serdes.contexts[0]

    serdes.contexts.clear()
    read_distributed_map_page(
        _reader_event(state=first["nextState"]), read, state_serdes=serdes
    )
    # The input state is deserialized before anything else is written.
    read_context = serdes.contexts[0]

    assert read_context.durable_execution_arn == wrote.durable_execution_arn
    assert read_context.operation_id != wrote.operation_id


def test_reader_passes_its_run_arn() -> None:
    seen: list[DistributedMapReaderContext] = []

    def read(_state: Any, _max: int, ctx: DistributedMapReaderContext) -> ReaderPage:
        seen.append(ctx)
        return ReaderPage()

    read_distributed_map_page(_reader_event(), read)
    ((ctx,),) = [seen]
    assert ctx.distributed_map_run_arn == _RUN_ARN
