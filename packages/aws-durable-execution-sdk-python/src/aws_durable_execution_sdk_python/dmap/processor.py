"""Authoring helpers for distributed map processor Lambda functions.

The customer calls one inside their own Lambda handler to process the items of
a batch. Exported from the package root.

These helpers deserialize values under a different context than the one they
were serialized with, so the serdes must satisfy the context requirement
documented in ``aws_durable_execution_sdk_python.serdes``.
"""

from __future__ import annotations

import logging
from collections.abc import MutableMapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Callable, TypeVar, overload

from aws_durable_execution_sdk_python.config import (
    BatchItemStatus,
    CompletionConfig,
    MapConfig,
    NestingType,
)
from aws_durable_execution_sdk_python.dmap.models import DistributedMapRunArn
from aws_durable_execution_sdk_python.exceptions import ValidationError
from aws_durable_execution_sdk_python.lambda_service import ErrorObject
from aws_durable_execution_sdk_python.logger import Logger
from aws_durable_execution_sdk_python.serdes import DEFAULT_JSON_SERDES, SerDes
from aws_durable_execution_sdk_python.types import (
    DistributedMapBatchContext,
    DistributedMapItemContext,
)


if TYPE_CHECKING:
    from aws_durable_execution_sdk_python.context import DurableContext
    from aws_durable_execution_sdk_python.types import LoggerInterface


ItemT = TypeVar("ItemT")
ResultT = TypeVar("ResultT")


@dataclass(frozen=True)
class DistributedMapProcessorRecord:
    """One item in a processor event's batch.

    ``item_id`` is the service-assigned id of the item. ``body`` is the item's
    serialized body.
    """

    item_id: str
    body: str

    @classmethod
    def from_dict(cls, data: MutableMapping[str, Any]) -> DistributedMapProcessorRecord:
        item_id = data.get("itemId")
        # The helpers copy this id onto every outcome they report, so the
        # service matches each outcome back to its item by it. An empty id
        # would report the outcome against no item at all.
        if not isinstance(item_id, str) or not item_id:
            msg = (
                "expected each distributed map processor record to have a "
                "string 'itemId'"
            )
            raise ValidationError(msg)
        body = data.get("body")
        if not isinstance(body, str):
            msg = (
                "expected each distributed map processor record to have a string 'body'"
            )
            raise ValidationError(msg)
        return cls(item_id=item_id, body=body)


@dataclass(frozen=True)
class DistributedMapProcessorEvent:
    """The event the service sends to a processor Lambda.

    ``distributed_map_run_arn`` is the ARN of the distributed map run.
    ``records`` is the batch of items to process.
    """

    distributed_map_run_arn: DistributedMapRunArn
    records: list[DistributedMapProcessorRecord] = field(default_factory=list)

    @classmethod
    def from_dict(cls, data: MutableMapping[str, Any]) -> DistributedMapProcessorEvent:
        records = data.get("records")
        if not isinstance(records, list):
            msg = "expected a distributed map processor envelope with a 'records' list"
            raise ValidationError(msg)
        return cls(
            distributed_map_run_arn=DistributedMapRunArn.from_envelope(data),
            records=[DistributedMapProcessorRecord.from_dict(r) for r in records],
        )


@dataclass(frozen=True)
class ItemResult:
    """One item's output, reported by an item_outcomes processor."""

    item_identifier: str
    output: str | None = None

    def to_dict(self) -> MutableMapping[str, Any]:
        result: MutableMapping[str, Any] = {"itemIdentifier": self.item_identifier}
        if self.output is not None:
            result["output"] = self.output
        return result


@dataclass(frozen=True)
class ItemFailure:
    """One item's failure, reported by an item_outcomes processor."""

    item_identifier: str
    error: ErrorObject | None = None

    @classmethod
    def from_exception(cls, item_identifier: str, exc: Exception) -> ItemFailure:
        return cls(
            item_identifier=item_identifier, error=ErrorObject.from_exception(exc)
        )

    def _error_fields(self) -> MutableMapping[str, Any]:
        """The error's camelCase wire fields, used in the response.

        The processor response envelope is camelCase, so ErrorObject.to_dict cannot
        be reused. Every member is optional, so an absent member is omitted. All
        four are written because the model accepts them, but the service keeps only
        the type and the message for the parent.
        """
        if self.error is None:
            return {}
        fields: MutableMapping[str, Any] = {}
        if self.error.type is not None:
            fields["errorType"] = self.error.type
        if self.error.message is not None:
            fields["errorMessage"] = self.error.message
        if self.error.data is not None:
            fields["errorData"] = self.error.data
        if self.error.stack_trace is not None:
            fields["stackTrace"] = self.error.stack_trace
        return fields

    def to_dict(self) -> MutableMapping[str, Any]:
        result: MutableMapping[str, Any] = {"itemIdentifier": self.item_identifier}
        error = self._error_fields()
        if error:
            result["error"] = error
        return result


@dataclass(frozen=True)
class ItemHandlerResponse:
    """What an item handler returns: a failure or a result for each item."""

    failures: list[ItemFailure] = field(default_factory=list)
    results: list[ItemResult] = field(default_factory=list)

    def to_dict(self) -> MutableMapping[str, Any]:
        return {
            "batchItemFailures": [f.to_dict() for f in self.failures],
            "batchItemResults": [r.to_dict() for r in self.results],
        }


class _Processor:
    """Parses one processor event and runs its items or its batch."""

    def __init__(
        self,
        event: MutableMapping[str, Any],
        item_serdes: SerDes[Any] | None,
        result_serdes: SerDes[Any] | None = None,
    ) -> None:
        processor_event = DistributedMapProcessorEvent.from_dict(event)
        self.run_arn = processor_event.distributed_map_run_arn
        self.records = processor_event.records
        self.item_serdes = item_serdes or DEFAULT_JSON_SERDES
        self.result_serdes = result_serdes or DEFAULT_JSON_SERDES

    @staticmethod
    def validate_concurrency(concurrency: int) -> None:
        if isinstance(concurrency, bool):
            msg = f"concurrency must be a number, not a bool, got: {concurrency!r}"
            raise ValidationError(msg)
        if concurrency < 1:
            msg = f"concurrency must be at least 1, got: {concurrency}"
            raise ValidationError(msg)

    def _to_item(self, body: str, item_id: str) -> Any:
        """Recover a typed item from a record body."""
        return self.item_serdes.deserialize(
            body, self.run_arn.serdes_context("body", item_id)
        )

    def _to_output(self, value: Any, item_id: str) -> str | None:
        """Serialize an item's output, or None when the handler returned nothing."""
        if value is None:
            return None
        return self.result_serdes.serialize(
            value, self.run_arn.serdes_context("output", item_id)
        )

    def _item_context(
        self, item_id: str, base: LoggerInterface | None = None
    ) -> DistributedMapItemContext:
        """Build the context for one item of a processor batch.

        The logger adds the map run's identifiers to every line it writes, so
        the customer function never has to carry the run ARN or item id into
        its own log calls. A durable helper passes its branch logger as the
        base, so that logger's own fields and replay de-duplication are kept.
        A non-durable helper has no owning context and passes the root logger,
        which always logs.
        """
        run = self.run_arn.to_arn()
        return DistributedMapItemContext(
            logger=Logger(
                logger=base if base is not None else logging.getLogger(),
                default_extra={"distributedMapRunArn": run, "itemId": item_id},
            ),
            distributed_map_run_arn=run,
            item_id=item_id,
        )

    def _batch_context(
        self, base: LoggerInterface | None = None
    ) -> DistributedMapBatchContext:
        """Build the context for a whole processor batch.

        The ids are index-aligned with the items the function receives.
        """
        run = self.run_arn.to_arn()
        return DistributedMapBatchContext(
            logger=Logger(
                logger=base if base is not None else logging.getLogger(),
                default_extra={"distributedMapRunArn": run},
            ),
            distributed_map_run_arn=run,
            item_ids=tuple(record.item_id for record in self.records),
        )

    def _item_failure_message(self, item_id: str, error: ErrorObject | None) -> str:
        """The failure line's text.

        Lambda's text log format prints only a record's message and drops every
        extra field. So the message repeats all four fields as name=value pairs,
        under the same names the record carries, and one query reads them from
        either log format. itemErrorMessage is last because an error message can
        contain a comma or a quote, so only a match that runs to the end of the
        value is correct for it.
        """
        kind = error.type if error is not None and error.type is not None else "unknown"
        detail = (
            error.message
            if error is not None and error.message is not None
            else "no detail"
        )
        return (
            f"distributed map item failed: distributedMapRunArn={self.run_arn.to_arn()}, "
            f"itemId={item_id}, itemErrorType={kind}, itemErrorMessage={detail}"
        )

    @staticmethod
    def _item_failure_log_fields(error: ErrorObject | None) -> MutableMapping[str, Any]:
        """The error's fields for a log record.

        Lambda's JSON log formatter writes errorType, errorMessage and stackTrace
        itself and ignores those keys when a record carries them in its extra. So
        the wire names that ItemFailure._error_fields produces cannot be reused
        for a log record, or the error is dropped from the JSON output. These keys
        are the same values under names the formatter leaves alone.
        """
        if error is None:
            return {}
        fields: MutableMapping[str, Any] = {}
        if error.type is not None:
            fields["itemErrorType"] = error.type
        if error.message is not None:
            fields["itemErrorMessage"] = error.message
        return fields

    def run_items(
        self,
        func: Callable[[Any, DistributedMapItemContext], Any],
        concurrency: int,
    ) -> dict[str, Any]:
        records = self.records

        def run(record: DistributedMapProcessorRecord) -> str | None:
            item = self._to_item(record.body, record.item_id)
            # Serializing here, not after the loop, keeps a serialization
            # failure on the one item whose output could not be serialized.
            return self._to_output(
                func(item, self._item_context(record.item_id)), record.item_id
            )

        outputs: list[str | None] = [None] * len(records)
        errors: list[Exception | None] = [None] * len(records)
        with ThreadPoolExecutor(max_workers=concurrency) as pool:
            futures = {pool.submit(run, r): i for i, r in enumerate(records)}
            for future, i in futures.items():
                try:
                    outputs[i] = future.result()
                except Exception as exc:  # noqa: BLE001
                    errors[i] = exc

        results: list[ItemResult] = []
        failures: list[ItemFailure] = []
        for i, record in enumerate(records):
            err = errors[i]
            if err is not None:
                failure = ItemFailure.from_exception(record.item_id, err)
                self._item_context(record.item_id).logger.error(
                    self._item_failure_message(record.item_id, failure.error),
                    extra=self._item_failure_log_fields(failure.error),
                )
                failures.append(failure)
            else:
                results.append(
                    ItemResult(item_identifier=record.item_id, output=outputs[i])
                )

        response = ItemHandlerResponse(failures=failures, results=results)
        return dict(response.to_dict())

    def run_items_durable(
        self,
        context: Any,
        func: Callable[[Any, Any, DistributedMapItemContext], Any],
        concurrency: int,
        nesting_type: NestingType,
    ) -> dict[str, Any]:
        records = self.records

        def per_item(inner_ctx: Any, body: Any, index: int, _inputs: Any) -> str | None:
            item_id = records[index].item_id
            item = self._to_item(body, item_id)
            # Serializing here, not after the batch, keeps a serialization
            # failure on the one item whose output could not be serialized.
            return self._to_output(
                func(
                    inner_ctx,
                    item,
                    self._item_context(item_id, inner_ctx.logger),
                ),
                item_id,
            )

        batch = context.map(
            [record.body for record in records],
            per_item,
            config=MapConfig(
                max_concurrency=concurrency,
                nesting_type=nesting_type,
                completion_config=CompletionConfig.all_completed(),
            ),
        )

        results: list[ItemResult] = []
        failures: list[ItemFailure] = []
        for bi in batch.all:
            item_id = records[bi.index].item_id
            if bi.status is BatchItemStatus.SUCCEEDED:
                results.append(ItemResult(item_identifier=item_id, output=bi.result))
            else:
                self._item_context(item_id, context.logger).logger.error(
                    self._item_failure_message(item_id, bi.error),
                    extra=self._item_failure_log_fields(bi.error),
                )
                failures.append(ItemFailure(item_identifier=item_id, error=bi.error))

        response = ItemHandlerResponse(failures=failures, results=results)
        return dict(response.to_dict())

    def run_batch(
        self,
        func: Callable[[list[Any], DistributedMapBatchContext], None],
        base: LoggerInterface | None,
    ) -> None:
        func(
            [self._to_item(record.body, record.item_id) for record in self.records],
            self._batch_context(base),
        )


_NO_FUNC: Any = object()


@overload
def process_distributed_map_items(
    event: MutableMapping[str, Any],
    func: Callable[[ItemT, DistributedMapItemContext], ResultT],
    /,
    *,
    item_serdes: SerDes[ItemT] | None = None,
    result_serdes: SerDes[ResultT] | None = None,
    concurrency: int = 1,
) -> dict[str, Any]:
    """Process the items of a distributed map batch in a non-durable processor.

    Call this inside the handler of a non-durable processor Lambda. Pass that
    Lambda's name to ``DistributedMapProcessor.report_item_outcomes`` in the
    parent's ``ctx.distributed_map`` call.

    The handler must return the result of this function. The service reads each
    item's outcome from the handler's return value. A handler that returns
    nothing makes the service mark every item succeeded, including the items
    whose ``func`` raised.

    For each failed item, this function logs one error line through the item's
    logger.

    ``func`` receives ``(item, DistributedMapItemContext)`` and returns the
    item's output or raises. The context names the run and the item. An item
    whose ``func`` returns ``None`` succeeds with no output. Items in a batch
    are processed one at a time. Raise ``concurrency`` to run that many items
    at once, which requires ``func``, ``item_serdes`` and ``result_serdes`` to
    be safe to call from several threads.

    Args:
        event: The event the Lambda was invoked with.
        func: Called once per item.
        item_serdes: Deserializes each item. Defaults to JSON.
        result_serdes: Serializes each item's output. Defaults to JSON.
        concurrency: Maximum number of items to process concurrently.

    Example:
        def handler(event, context):
            return process_distributed_map_items(
                event, lambda item, item_ctx: item["id"], concurrency=5
            )
    """


@overload
def process_distributed_map_items(
    context: DurableContext,
    event: MutableMapping[str, Any],
    func: Callable[[DurableContext, ItemT, DistributedMapItemContext], ResultT],
    /,
    *,
    item_serdes: SerDes[ItemT] | None = None,
    result_serdes: SerDes[ResultT] | None = None,
    concurrency: int = 1,
    nesting_type: NestingType = NestingType.FLAT,
) -> dict[str, Any]:
    """Process the items of a distributed map batch in a durable processor.

    Call this inside the ``@durable_execution`` handler of a durable processor
    Lambda, passing the handler's ``DurableContext`` first. Pass that Lambda's
    name to ``DistributedMapProcessor.report_item_outcomes`` in the parent's
    ``ctx.distributed_map`` call.

    The handler must return the result of this function. The service reads each
    item's outcome from the handler's return value. A handler that returns
    nothing makes the service mark every item succeeded, including the items
    whose ``func`` raised.

    For each failed item, this function logs one error line through the item's
    logger.

    ``func`` receives ``(durable_context, item, DistributedMapItemContext)`` and
    returns the item's output or raises. Each item runs through ``context.map``,
    so ``durable_context`` is the item's own context. An item whose ``func``
    returns ``None`` succeeds with no output. Items in a batch are processed
    one at a time. Raise ``concurrency`` to run that many items at once, which
    requires ``func``, ``item_serdes`` and ``result_serdes`` to be safe to call
    from several threads.

    Args:
        context: The handler's ``DurableContext``.
        event: The event the Lambda was invoked with.
        func: Called once per item.
        item_serdes: Deserializes each item. Defaults to JSON.
        result_serdes: Serializes each item's output. Defaults to JSON.
        concurrency: Maximum number of items to process concurrently.
        nesting_type: How child operations should inherit context from their
            parent.
            - NESTED: Each item runs in its own isolated context
            - FLAT: All items share the same parent context (default)

    Example:
        @durable_execution
        def handler(event, context):
            return process_distributed_map_items(
                context,
                event,
                lambda ctx, item, item_ctx: ctx.step(
                    lambda _: item["id"], name="read-id"
                ),
                nesting_type=NestingType.NESTED,
            )
    """


def process_distributed_map_items(
    first: Any,
    second: Any,
    third: Any = _NO_FUNC,
    /,
    *,
    item_serdes: SerDes[Any] | None = None,
    result_serdes: SerDes[Any] | None = None,
    concurrency: int = 1,
    nesting_type: NestingType | None = None,
) -> dict[str, Any]:
    # The durable form is the one whose third positional parameter was supplied.
    _Processor.validate_concurrency(concurrency)
    if third is _NO_FUNC:
        if nesting_type is not None:
            msg = (
                "process_distributed_map_items() got an unexpected keyword "
                "argument 'nesting_type' for a non-durable processor"
            )
            raise TypeError(msg)
        return _Processor(first, item_serdes, result_serdes).run_items(
            second, concurrency
        )
    return _Processor(second, item_serdes, result_serdes).run_items_durable(
        first, third, concurrency, nesting_type or NestingType.FLAT
    )


@overload
def process_distributed_map_batch(
    event: MutableMapping[str, Any],
    func: Callable[[list[ItemT], DistributedMapBatchContext], None],
    /,
    *,
    item_serdes: SerDes[ItemT] | None = None,
) -> None:
    """Process a whole distributed map batch with one call to ``func``.

    Call this inside the handler of a non-durable batch processor Lambda. Pass
    that Lambda's name to ``DistributedMapProcessor.report_batch_outcome`` in
    the parent's ``ctx.distributed_map`` call.

    The service reads the batch outcome from the handler's return value and from
    any error the handler raises, so the handler must return the result of this
    function. The result is ``None``.

    ``func`` receives ``(items, DistributedMapBatchContext)``, where the
    context's ``item_ids`` are index-aligned with the items. Returning succeeds
    every item. Raising fails every item.

    In Python, an exception raised by ``func`` propagates out of this function
    and fails the invocation, whether or not the handler returns the result.

    A batch processor reports no per-item outcome, so it records no output. Use
    ``process_distributed_map_items`` to report an output per item.

    Args:
        event: The event the Lambda was invoked with.
        func: Called once with every item of the batch.
        item_serdes: Deserializes each item. Defaults to JSON.

    Example:
        def handler(event, context):
            return process_distributed_map_batch(
                event, lambda items, batch_ctx: save_all(items)
            )
    """


@overload
def process_distributed_map_batch(
    context: DurableContext,
    event: MutableMapping[str, Any],
    func: Callable[[list[ItemT], DistributedMapBatchContext], None],
    /,
    *,
    item_serdes: SerDes[ItemT] | None = None,
) -> None:
    """Process a whole distributed map batch in a durable batch processor.

    Call this inside the ``@durable_execution`` handler of a durable batch
    processor Lambda, passing the handler's ``DurableContext`` first. Pass that
    Lambda's name to ``DistributedMapProcessor.report_batch_outcome`` in the
    parent's ``ctx.distributed_map`` call.

    The service reads the batch outcome from the handler's return value and from
    any error the handler raises, so the handler must return the result of this
    function. The result is ``None``.

    ``func`` receives ``(items, DistributedMapBatchContext)``, where the
    context's ``item_ids`` are index-aligned with the items. Returning succeeds
    every item. Raising fails every item. A batch is one call with no branches,
    so this function does not pass a durable context to ``func``. Use the
    handler's own ``DurableContext`` inside ``func``. The batch context's logger
    is built on ``context.logger``, so a line logged through it is not repeated
    when the handler replays.

    In Python, an exception raised by ``func`` propagates out of this function
    and fails the invocation, whether or not the handler returns the result.

    A batch processor reports no per-item outcome, so it records no output. Use
    ``process_distributed_map_items`` to report an output per item.

    Args:
        context: The handler's ``DurableContext``.
        event: The event the Lambda was invoked with.
        func: Called once with every item of the batch.
        item_serdes: Deserializes each item. Defaults to JSON.

    Example:
        @durable_execution
        def handler(event, context):
            return process_distributed_map_batch(
                context, event, lambda items, batch_ctx: save_all(items)
            )
    """


def process_distributed_map_batch(
    first: Any,
    second: Any,
    third: Any = _NO_FUNC,
    /,
    *,
    item_serdes: SerDes[Any] | None = None,
) -> None:
    # The durable form is the one whose third positional parameter was supplied.
    if third is _NO_FUNC:
        _Processor(first, item_serdes).run_batch(second, None)
    else:
        _Processor(second, item_serdes).run_batch(third, first.logger)
