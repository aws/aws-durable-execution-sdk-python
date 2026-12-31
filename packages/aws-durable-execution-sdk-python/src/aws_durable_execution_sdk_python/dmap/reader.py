"""Authoring helper for distributed map reader Lambda functions.

The customer calls it inside their own Lambda handler to read one page of the
source. Exported from the package root.

The helper deserializes the state under a different context than the one it
was serialized with, so the serdes must satisfy the context requirement
documented in ``aws_durable_execution_sdk_python.serdes``.
"""

from __future__ import annotations

import logging
from collections.abc import MutableMapping
from dataclasses import dataclass, field
from typing import Any, Callable, Generic, TypeVar

from aws_durable_execution_sdk_python.dmap.models import DistributedMapRunArn
from aws_durable_execution_sdk_python.exceptions import ValidationError
from aws_durable_execution_sdk_python.logger import Logger
from aws_durable_execution_sdk_python.serdes import DEFAULT_JSON_SERDES, SerDes
from aws_durable_execution_sdk_python.types import DistributedMapReaderContext


ItemT = TypeVar("ItemT")
StateT = TypeVar("StateT")


@dataclass(frozen=True)
class ReaderPage(Generic[ItemT, StateT]):
    """A page returned by a reader function: its items and the next state."""

    items: list[ItemT] = field(default_factory=list)
    next_state: StateT | None = None


@dataclass(frozen=True)
class DistributedMapReaderEvent:
    """The event the service sends to a reader Lambda.

    ``distributed_map_run_arn`` is the ARN of the distributed map run.
    ``state`` is the serialized state, absent on the first call and the previous
    call's next state afterwards. ``max_items_per_page`` is the maximum number
    of items the page may contain.
    """

    distributed_map_run_arn: DistributedMapRunArn
    max_items_per_page: int
    state: str | None = None

    @classmethod
    def from_dict(cls, data: MutableMapping[str, Any]) -> DistributedMapReaderEvent:
        max_items_per_page = data.get("maxItemsPerPage")
        if not isinstance(max_items_per_page, int):
            msg = (
                "expected a distributed map reader envelope with an integer "
                "'maxItemsPerPage'"
            )
            raise ValidationError(msg)
        return cls(
            distributed_map_run_arn=DistributedMapRunArn.from_envelope(data),
            max_items_per_page=max_items_per_page,
            state=data.get("state"),
        )


@dataclass(frozen=True)
class ReaderResponse:
    """What a reader function returns. A None ``next_state`` exhausts the source."""

    items: list[str] = field(default_factory=list)
    next_state: str | None = None

    def to_dict(self) -> MutableMapping[str, Any]:
        result: MutableMapping[str, Any] = {"items": self.items}
        if self.next_state is not None:
            result["nextState"] = self.next_state
        return result


class _Reader:
    """Parses one reader event and turns the function's page into a response."""

    def __init__(
        self,
        event: MutableMapping[str, Any],
        item_serdes: SerDes[Any] | None,
        state_serdes: SerDes[Any] | None,
    ) -> None:
        self.event = DistributedMapReaderEvent.from_dict(event)
        self.run_arn = self.event.distributed_map_run_arn
        self.item_serdes = item_serdes or DEFAULT_JSON_SERDES
        self.state_serdes = state_serdes or DEFAULT_JSON_SERDES

    def deserialize_state(self) -> Any:
        if self.event.state is None:
            return None
        return self.state_serdes.deserialize(
            self.event.state, self.run_arn.serdes_context("state", self.event.state)
        )

    def context(self) -> DistributedMapReaderContext:
        """Build the context for one reader page.

        The logger adds the map run's identifier to every line it writes, so the
        customer function never has to carry the run ARN into its own log calls.
        It is built on the root logger, which always logs.
        """
        run = self.run_arn.to_arn()
        return DistributedMapReaderContext(
            logger=Logger(
                logger=logging.getLogger(), default_extra={"distributedMapRunArn": run}
            ),
            distributed_map_run_arn=run,
        )

    def validate_page(self, page: ReaderPage[Any, Any]) -> None:
        if len(page.items) > self.event.max_items_per_page:
            msg = (
                f"reader returned {len(page.items)} items, exceeding "
                f"maxItemsPerPage {self.event.max_items_per_page}"
            )
            raise ValidationError(msg)

    def serialize_items(self, page: ReaderPage[Any, Any]) -> list[str]:
        return [
            self.item_serdes.serialize(
                item, self.run_arn.serdes_context("item", self.event.state, index)
            )
            for index, item in enumerate(page.items)
        ]

    def serialize_next_state(self, page: ReaderPage[Any, Any]) -> str | None:
        if page.next_state is None:
            return None
        next_state = self.state_serdes.serialize(
            page.next_state,
            self.run_arn.serdes_context("next-state", self.event.state),
        )
        # next_state becomes the next call's input state, so returning the
        # input state repeats the same position instead of advancing. The
        # service rejects this as a source failure, empty page included.
        # This check and the service compare the serialized strings. A
        # serdes that returns a pointer, such as FileSystemSerDes, writes
        # each state under its own key. So a repeated state gets a new
        # pointer, and neither this check nor the service detects it.
        if next_state == self.event.state:
            msg = (
                "reader next_state must differ from the state it was called "
                "with, or the next page repeats the same position"
            )
            raise ValidationError(msg)
        return next_state


def read_distributed_map_page(
    event: MutableMapping[str, Any],
    func: Callable[
        [StateT | None, int, DistributedMapReaderContext], ReaderPage[ItemT, StateT]
    ],
    *,
    item_serdes: SerDes[ItemT] | None = None,
    state_serdes: SerDes[StateT] | None = None,
) -> dict[str, Any]:
    """Read one page of a distributed map source and return it in service format.

    Call this inside the handler of a reader Lambda. Pass that Lambda's name to
    ``DistributedMapSource.reader_function`` in the parent's ``ctx.distributed_map`` call.

    The handler must return the result of this function. The service reads the
    page from the handler's return value.

    ``func`` receives ``(state, max_items_per_page, DistributedMapReaderContext)``
    and returns a ``ReaderPage``. A ``next_state`` of ``None`` signals the source
    is exhausted.

    ``item_serdes`` serializes each item of the page. It must be the same serdes
    the processor is configured with, because the processor deserializes every
    item body with its own ``item_serdes``. Neither it nor ``state_serdes`` may
    depend on getting back the context it wrote under.

    Args:
        event: The event the Lambda was invoked with.
        func: Called once per page.
        item_serdes: Serializes each item of the page. Defaults to JSON.
        state_serdes: Serializes and deserializes the paging state. Defaults to
            JSON.

    Example:
        def handler(event, context):
            return read_distributed_map_page(
                event,
                lambda state, max_items, reader_ctx: ReaderPage(
                    items=fetch(state, max_items), next_state=None
                ),
            )
    """
    reader = _Reader(event, item_serdes, state_serdes)
    page = func(
        reader.deserialize_state(), reader.event.max_items_per_page, reader.context()
    )
    reader.validate_page(page)
    items = reader.serialize_items(page)
    next_state = reader.serialize_next_state(page)
    return dict(ReaderResponse(items=items, next_state=next_state).to_dict())
