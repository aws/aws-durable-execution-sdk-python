# SPDX-FileCopyrightText: 2026-present Amazon.com, Inc. or its affiliates.
#
# SPDX-License-Identifier: Apache-2.0
"""DynamoDB Durable Execution Telemetry exporter."""

from __future__ import annotations

import decimal
import json
from typing import Any

from aws_durable_execution_sdk_python_telemetry_exporter.exporters._common import (
    compact_dumps,
)
from aws_durable_execution_sdk_python_telemetry_exporter.operations_index import (
    with_operations_by_name,
)


class DynamoDBExporter:
    """Writes ``operationsByName`` records to a DynamoDB table with PutItem.

    Numbers DynamoDB cannot store (more than 38 significant digits, a
    magnitude outside 1E-130 to 9.99...E+125, NaN or Infinity) are written as
    their JSON text in a string attribute, so such a value never drops the
    record. A field can therefore be a number in one item and a string in
    another. An integer with more than 38 digits but at most 38 significant
    ones (for example ``10**38``) is stored as a number.

    The partition key holds ``executionArn``. With the default sort key
    (``sk`` = ``emittedAt``) every export adds a new item, keeping the full
    history. With ``sort_key=None`` later exports overwrite the item.

    ``max_record_size_bytes`` (default 400,000) limits the DynamoDB item
    size of the written item, key attributes included, computed with the
    rules in the DynamoDB guide's "DynamoDB item sizes and formats":
    ``measure`` returns that size. It can differ from the size of the
    record's JSON in either direction, for example a list element costs one
    byte more than its JSON comma.
    """

    def __init__(
        self,
        table_name: str,
        partition_key: str = "pk",
        sort_key: str | None = "sk",
        region: str | None = None,
        max_record_size_bytes: int | None = None,
        client: Any = None,
    ) -> None:
        self.table_name = table_name
        self.partition_key = partition_key
        # ``None`` and ``""`` both disable the sort key.
        self.sort_key = sort_key or None
        self.max_record_size_bytes: int | None = (
            400_000 if max_record_size_bytes is None else max_record_size_bytes
        )
        if client is not None:
            self._client = client
        else:
            import boto3  # deferred: boto3 is provided by the Lambda runtime

            self._client = (
                boto3.client("dynamodb", region_name=region)
                if region
                else boto3.client("dynamodb")
            )
        # deferred, same reason
        from boto3.dynamodb.types import DYNAMODB_CONTEXT, TypeSerializer

        self._serializer = TypeSerializer()
        self._context = DYNAMODB_CONTEXT

    def render(self, record: dict[str, Any]) -> dict[str, Any]:
        return with_operations_by_name(record)

    def measure(self, rendered: Any) -> int | None:
        """Return the DynamoDB item size of the item written for ``rendered``.

        ``None`` when a string has no UTF-8 encoding (a lone surrogate).

        ``export`` takes the key values from the record, which this hook does
        not receive. It reads them from ``rendered``, where ``render`` copies
        them unchanged. A subclass whose ``render`` leaves out
        ``executionArn`` or ``emittedAt`` still has its records measured and
        written, but the missing key values count as empty strings, so the
        size is short by their length. Such a subclass, or one that changes
        the item ``export`` writes in another way, should define its own
        ``measure``.
        """
        try:
            item = self._item(
                rendered,
                rendered.get("executionArn", ""),
                rendered.get("emittedAt", ""),
            )
            return sum(
                _utf8_size(name) + _value_size(value) for name, value in item.items()
            )
        except UnicodeEncodeError:
            return None

    def export(self, record: dict[str, Any]) -> None:
        item = self._item(
            self.render(record),
            record["executionArn"],
            record["emittedAt"] if self.sort_key else None,
        )
        self._client.put_item(TableName=self.table_name, Item=item)

    def flush(self) -> None:
        return None

    def _number(self, text: str) -> decimal.Decimal | str:
        # TypeSerializer checks numbers with DYNAMODB_CONTEXT, which traps any
        # inexact, rounded, overflowing or underflowing value. Check the same
        # way, plus DynamoDB's own magnitude range (1E-130 to 9.99...E+125),
        # and keep a number either would reject as its JSON text.
        try:
            number = self._context.create_decimal(text)
        except decimal.DecimalException:
            # An integer with trailing zeros, such as 10**38, has more than 38
            # digits but few significant ones; its normalized form fits.
            digits = text.removeprefix("-")
            significant = digits.rstrip("0")
            if not digits.isdigit() or len(significant) > 38:
                return text
            sign = text[: len(text) - len(digits)]
            exponent = len(digits) - len(significant)
            number = decimal.Decimal(f"{sign}{significant}E{exponent}")
            return number if number.adjusted() <= 125 else text
        if number and not -130 <= number.adjusted() <= 125:
            return text
        return decimal.Decimal(text)

    def _item(
        self, rendered: dict[str, Any], execution_arn: Any, emitted_at: Any
    ) -> dict[str, Any]:
        item = dict(rendered)
        item[self.partition_key] = execution_arn
        if self.sort_key:
            item[self.sort_key] = emitted_at
        return self._marshal(item)

    def _marshal(self, item: dict[str, Any]) -> dict[str, Any]:
        # DynamoDB numbers must be ``Decimal``; a JSON round trip converts every
        # number and leaves the rest of the record untouched.
        plain = json.loads(
            compact_dumps(item),
            parse_float=self._number,
            parse_int=self._number,
            parse_constant=str,
        )
        return {key: self._serializer.serialize(value) for key, value in plain.items()}


def _utf8_size(text: str) -> int:
    return len(text.encode("utf-8"))


def _value_size(value: dict[str, Any]) -> int:
    """Return the size of a marshalled attribute value, without its name.

    ``_marshal`` produces only the S, N, BOOL, NULL, L and M types. A list or
    map costs 3 bytes plus 1 byte per element, and a map element also counts
    its key. A number costs 1 byte per two significant digits plus 1 byte.
    """
    ((kind, data),) = value.items()
    if kind == "S":
        return _utf8_size(data)
    if kind == "N":
        digits = "".join(map(str, decimal.Decimal(data).as_tuple().digits))
        return (len(digits.strip("0")) + 1) // 2 + 1
    if kind == "L":
        return 3 + sum(1 + _value_size(element) for element in data)
    if kind == "M":
        return 3 + sum(
            1 + _utf8_size(key) + _value_size(element) for key, element in data.items()
        )
    return 1  # BOOL or NULL
