"""Source items, processor and reader request payloads, and item batching."""

from __future__ import annotations

import json
from dataclasses import dataclass

from aws_durable_execution_sdk_python_testing.exceptions import ItemTooLargeError
from aws_durable_execution_sdk_python_testing.function_targets import (
    payload_size_bytes,
)


@dataclass(frozen=True)
class SourceItem:
    """One read item with its 0-based source position and its body string."""

    index: int
    body: str

    @property
    def item_id(self) -> str:
        """Return the item identifier the processor and the results see."""
        return f"item-{self.index}"

    def to_record(self) -> dict[str, str]:
        """Return the item as one processor request record."""
        return {"itemId": self.item_id, "body": self.body}

    def record_size_bytes(self) -> int:
        """Return the UTF-8 size of the serialized record."""
        record = json.dumps(self.to_record(), ensure_ascii=False, separators=(",", ":"))
        return payload_size_bytes(record)


@dataclass(frozen=True)
class ProcessorRequest:
    """The request payload for one processor invocation."""

    run_arn: str
    items: list[SourceItem]

    def to_json(self) -> str:
        """Return the payload as compact JSON with non-ASCII text left unescaped."""
        return json.dumps(
            {
                "distributedMapRunArn": self.run_arn,
                "records": [item.to_record() for item in self.items],
            },
            ensure_ascii=False,
            separators=(",", ":"),
        )

    def size_bytes(self) -> int:
        """Return the UTF-8 size of the payload."""
        return payload_size_bytes(self.to_json())


@dataclass(frozen=True)
class ReaderRequest:
    """A reader request with the configured initial state or the prior page's next state."""

    run_arn: str
    state: str | None
    max_items_per_page: int

    def to_json(self) -> str:
        """Return the payload as compact JSON with non-ASCII text left unescaped."""
        request: dict[str, str | int] = {"distributedMapRunArn": self.run_arn}
        if self.state is not None:
            request["state"] = self.state
        request["maxItemsPerPage"] = self.max_items_per_page
        return json.dumps(request, ensure_ascii=False, separators=(",", ":"))


MAX_ITEM_BODY_BYTES = 1_048_576
ITEM_TOO_LARGE_MESSAGE = (
    "The distributed map run could not read its source: a source item is larger "
    "than 1048576 bytes."
)
# The request size target of a plain and of a durable processor.
MAX_SYNC_INVOKE_INPUT_SIZE_BYTES = 6_291_456
MAX_ASYNC_INVOKE_INPUT_SIZE_BYTES = 1_048_576
MAX_BATCHES_PER_CHUNK = 200


class ChunkBuilder:
    """Group the items of one bounded read chunk into batches."""

    def __init__(
        self,
        *,
        next_item_index: int,
        batch_size: int,
        max_items_to_read: int,
        run_arn: str,
        request_size_target: int = MAX_SYNC_INVOKE_INPUT_SIZE_BYTES,
    ) -> None:
        self._request_size_target = request_size_target
        self._first_item_index = next_item_index
        self._next_item_index = next_item_index
        self._batch_size = batch_size
        self._max_items_to_read = max_items_to_read
        self._empty_request_bytes = ProcessorRequest(run_arn, []).size_bytes()
        self._batches: list[list[SourceItem]] = []
        self._current: list[SourceItem] = []
        self._current_bytes = self._empty_request_bytes

    @property
    def items_read(self) -> int:
        return self._next_item_index - self._first_item_index

    def append_item(self, body: str) -> bool:
        """Accept one item, or return False when this chunk is full."""
        if self._next_item_index == self._max_items_to_read:
            return False
        item = self._next_item(body)
        record_bytes = item.record_size_bytes()
        if self._is_full_for(record_bytes):
            self._finish_batch()
            if len(self._batches) >= MAX_BATCHES_PER_CHUNK:
                return False
        self._add(item, record_bytes)
        return True

    def append_page(self, bodies: list[str]) -> None:
        """Accept every item of one reader page."""
        for body in bodies:
            item = self._next_item(body)
            record_bytes = item.record_size_bytes()
            if self._is_full_for(record_bytes):
                self._finish_batch()
            self._add(item, record_bytes)

    def items_that_fit(self) -> int:
        """Return how many more items this chunk may request from a reader."""
        until_item_cap = self._max_items_to_read - self._next_item_index
        until_batch_cap = (
            MAX_BATCHES_PER_CHUNK - len(self._batches)
        ) * self._batch_size - len(self._current)
        return max(0, min(until_item_cap, until_batch_cap))

    def finish(self) -> list[list[SourceItem]]:
        """Finish the current batch and return this chunk's batches."""
        if self._current:
            self._finish_batch()
        return list(self._batches)

    def _next_item(self, body: str) -> SourceItem:
        if payload_size_bytes(body) > MAX_ITEM_BODY_BYTES:
            raise ItemTooLargeError(ITEM_TOO_LARGE_MESSAGE)
        return SourceItem(self._next_item_index, body)

    def _is_full_for(self, record_bytes: int) -> bool:
        if not self._current:
            return False
        # Every record after the first is preceded by one comma.
        fits = self._current_bytes + 1 + record_bytes <= self._request_size_target
        return len(self._current) >= self._batch_size or not fits

    def _add(self, item: SourceItem, record_bytes: int) -> None:
        separator = 1 if self._current else 0
        self._current.append(item)
        self._current_bytes += separator + record_bytes
        self._next_item_index += 1

    def _finish_batch(self) -> None:
        self._batches.append(list(self._current))
        self._current = []
        self._current_bytes = self._empty_request_bytes
