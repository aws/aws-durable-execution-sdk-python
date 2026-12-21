"""Calls into the distributed map surface that mypy must reject.

This file is not part of any checked package. ``scripts/check_typing_rejections.py``
runs mypy on it and requires each line ending in ``# case: <name>`` to report
the error codes listed for that name in the script. Keep each bad call on one
line, because mypy reports the line of the argument it rejects.
"""

# fmt: off
# ruff: noqa
from __future__ import annotations

from typing import Any, Sequence

from aws_durable_execution_sdk_python.config import DistributedMapSource, DistributedMapSourceFormat, S3ListedObjectsSource, ToleratedFailureCount
from aws_durable_execution_sdk_python.context import DurableContext
from aws_durable_execution_sdk_python.dmap.processor import (
    process_distributed_map_batch,
    process_distributed_map_items,
)
from aws_durable_execution_sdk_python.dmap.reader import (
    ReaderPage,
    read_distributed_map_page,
)
from aws_durable_execution_sdk_python.serdes import SerDes, SerDesContext
from aws_durable_execution_sdk_python.types import (
    DistributedMapBatchContext,
    DistributedMapItemContext,
    DistributedMapReaderContext,
)


class _IntSerDes(SerDes[int]):
    def serialize(self, value: int, _serdes_context: SerDesContext) -> str:
        return str(value)

    def deserialize(self, data: str, _serdes_context: SerDesContext) -> int:
        return int(data)


class _PlainLambdaContext:
    """A Lambda context object that is not a DurableContext."""

    function_name: str = "processor"


_EVENT: dict[str, Any] = {}
_STRINGS: Sequence[str] = ["a"]


def _str_to_str(item: str, item_ctx: DistributedMapItemContext) -> str:
    return item


def _durable_str_to_str(ctx: DurableContext, item: str, item_ctx: DistributedMapItemContext) -> str:
    return item


def _str_batch(items: list[str], batch_ctx: DistributedMapBatchContext) -> None:
    return None


def _str_page(state: str | None, max_items: int, reader_ctx: DistributedMapReaderContext) -> ReaderPage[str, str]:
    return ReaderPage(items=["a"], next_state="s")


def reject_all(durable: DurableContext) -> None:
    DistributedMapSource.inline(_STRINGS, serdes=_IntSerDes())  # case: inline-item-serdes
    DistributedMapSource.reader_function("reader", initial_state="s", state_serdes=_IntSerDes())  # case: reader-state-serdes

    process_distributed_map_items(_EVENT, _str_to_str, item_serdes=_IntSerDes())  # case: items-non-durable-item-serdes
    process_distributed_map_items(_EVENT, _str_to_str, result_serdes=_IntSerDes())  # case: items-non-durable-result-serdes

    process_distributed_map_items(durable, _EVENT, _durable_str_to_str, item_serdes=_IntSerDes())  # case: items-durable-item-serdes
    process_distributed_map_items(durable, _EVENT, _durable_str_to_str, result_serdes=_IntSerDes())  # case: items-durable-result-serdes
    process_distributed_map_items(_PlainLambdaContext(), _EVENT, _durable_str_to_str)  # case: items-durable-plain-context

    process_distributed_map_batch(_EVENT, _str_batch, item_serdes=_IntSerDes())  # case: batch-item-serdes

    read_distributed_map_page(_EVENT, _str_page, item_serdes=_IntSerDes())  # case: reader-page-item-serdes
    read_distributed_map_page(_EVENT, _str_page, state_serdes=_IntSerDes())  # case: reader-page-state-serdes

    ToleratedFailureCount(tolerated_failure_count=1, minimum_sample_size=5)  # case: count-with-sample-size
    S3ListedObjectsSource(bucket="b", key_prefix="p/", fmt=DistributedMapSourceFormat.JSON_LINES, key="k")  # case: listed-objects-key
