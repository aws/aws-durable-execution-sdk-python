"""Tests for distributed map source items, request payloads and item batching."""

from __future__ import annotations

import json

import pytest

from aws_durable_execution_sdk_python_testing.dmap.requests import (
    MAX_BATCHES_PER_CHUNK,
    MAX_ITEM_BODY_BYTES,
    MAX_SYNC_INVOKE_INPUT_SIZE_BYTES,
    ChunkBuilder,
    ProcessorRequest,
    ReaderRequest,
    SourceItem,
)
from aws_durable_execution_sdk_python_testing.exceptions import ItemTooLargeError


RUN_ARN = "arn:aws:lambda:us-east-1:123456789012:function:f:$LATEST/durable-execution/e/i/distributed-map-run/r"


def test_item_id_is_unpadded_position() -> None:
    assert SourceItem(0, "a").item_id == "item-0"
    assert SourceItem(17, "a").item_id == "item-17"


def test_item_record_names_the_item() -> None:
    assert SourceItem(3, "b").to_record() == {"itemId": "item-3", "body": "b"}


def test_item_record_size_counts_utf8_bytes() -> None:
    assert SourceItem(0, "é").record_size_bytes() == len(
        '{"itemId":"item-0","body":"é"}'.encode()
    )


def test_processor_request_is_the_exact_envelope() -> None:
    items = [SourceItem(0, '"a"'), SourceItem(1, "é")]

    payload = ProcessorRequest(RUN_ARN, items).to_json()

    assert payload == (
        '{"distributedMapRunArn":"' + RUN_ARN + '","records":['
        '{"itemId":"item-0","body":"\\"a\\""},{"itemId":"item-1","body":"é"}]}'
    )


def test_processor_request_size_counts_utf8_bytes() -> None:
    request = ProcessorRequest(RUN_ARN, [SourceItem(0, "é")])

    assert request.size_bytes() == len(request.to_json().encode())


def test_reader_request_omits_an_absent_state() -> None:
    assert ReaderRequest("arn", None, 5).to_json() == (
        '{"distributedMapRunArn":"arn","maxItemsPerPage":5}'
    )
    assert ReaderRequest("arn", "s", 5).to_json() == (
        '{"distributedMapRunArn":"arn","state":"s","maxItemsPerPage":5}'
    )


def _builder(*, batch_size: int = 1, max_items_to_read: int = 1000) -> ChunkBuilder:
    return ChunkBuilder(
        next_item_index=0,
        batch_size=batch_size,
        max_items_to_read=max_items_to_read,
        run_arn=RUN_ARN,
    )


def test_batches_close_at_batch_size_and_keep_order() -> None:
    builder = _builder(batch_size=2)
    for body in ["a", "b", "c"]:
        assert builder.append_item(body)

    batches = builder.finish()

    assert [[i.body for i in b] for b in batches] == [["a", "b"], ["c"]]
    assert [i.index for i in batches[1]] == [2]
    assert builder.items_read == 3


def test_batches_close_before_the_request_byte_target() -> None:
    # Six 1 MB items fit in a 6 MiB request. A seventh does not.
    builder = _builder(batch_size=10)
    for _ in range(13):
        builder.append_item("x" * 1_000_000)

    batches = builder.finish()

    assert [len(b) for b in batches] == [6, 6, 1]
    for batch in batches:
        assert (
            ProcessorRequest(RUN_ARN, batch).size_bytes()
            <= MAX_SYNC_INVOKE_INPUT_SIZE_BYTES
        )


def test_item_over_the_size_limit_raises() -> None:
    builder = _builder()

    with pytest.raises(ItemTooLargeError) as raised:
        builder.append_item("x" * (MAX_ITEM_BODY_BYTES + 1))

    assert raised.value.message == (
        "The distributed map run could not read its source: a source item is larger "
        "than 1048576 bytes."
    )


def test_item_size_counts_utf8_bytes() -> None:
    builder = _builder()

    with pytest.raises(ItemTooLargeError):
        builder.append_item("é" * (MAX_ITEM_BODY_BYTES // 2 + 1))


def test_append_item_stops_at_the_item_cap() -> None:
    builder = _builder(max_items_to_read=2)

    assert builder.append_item("a")
    assert builder.append_item("b")
    assert not builder.append_item("c")
    assert builder.items_read == 2


def test_append_item_stops_after_the_chunk_batch_cap() -> None:
    builder = _builder()
    accepted = 0
    for _ in range(MAX_BATCHES_PER_CHUNK + 1):
        if not builder.append_item("a"):
            break
        accepted += 1

    assert accepted == MAX_BATCHES_PER_CHUNK
    assert len(builder.finish()) == MAX_BATCHES_PER_CHUNK


def test_append_page_takes_the_whole_page_past_the_batch_cap() -> None:
    builder = _builder()

    builder.append_page(["a"] * (MAX_BATCHES_PER_CHUNK + 5))

    assert len(builder.finish()) == MAX_BATCHES_PER_CHUNK + 5
    assert builder.items_that_fit() == 0


def test_items_that_fit_is_bounded_by_batches_and_item_cap() -> None:
    assert _builder(batch_size=3).items_that_fit() == MAX_BATCHES_PER_CHUNK * 3
    assert _builder(max_items_to_read=7).items_that_fit() == 7

    builder = _builder(batch_size=3)
    builder.append_page(["a", "b"])
    assert builder.items_that_fit() == MAX_BATCHES_PER_CHUNK * 3 - 2


def test_chunk_continues_numbering_from_its_start() -> None:
    builder = ChunkBuilder(
        next_item_index=5,
        batch_size=1,
        max_items_to_read=100,
        run_arn=RUN_ARN,
    )
    builder.append_item("a")

    (batch,) = builder.finish()

    assert batch[0].item_id == "item-5"
    assert json.loads(ProcessorRequest(RUN_ARN, batch).to_json())["records"] == [
        {"itemId": "item-5", "body": "a"}
    ]
