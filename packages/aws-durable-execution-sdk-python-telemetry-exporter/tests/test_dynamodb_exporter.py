# SPDX-FileCopyrightText: 2026-present Amazon.com, Inc. or its affiliates.
#
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for ``DynamoDBExporter`` (fake client, no AWS)."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from aws_durable_execution_sdk_python_telemetry_exporter import DynamoDBExporter
from aws_durable_execution_sdk_python_telemetry_exporter.exporters.dynamodb_exporter import (
    DynamoDBExporter as DynamoDBExporterFromModule,
)
from aws_durable_execution_sdk_python_telemetry_exporter.truncation import (
    truncate_record,
)


def _record(**overrides: Any) -> dict[str, Any]:
    """A complete SUCCEEDED record; keyword arguments override fields."""
    record: dict[str, Any] = {
        "recordType": "DurableExecutionTelemetry",
        "schemaVersion": "1.0",
        "emittedAt": "2026-07-15T12:00:00.000Z",
        "executionArn": (
            "arn:aws:lambda:us-east-1:123456789012:function:fn:$LATEST"
            "/durable-execution/my-exec/inv-1"
        ),
        "executionName": "my-exec",
        "functionName": "fn",
        "functionQualifier": "$LATEST",
        "region": "us-east-1",
        "accountId": "123456789012",
        "status": "SUCCEEDED",
        "startTime": "2026-07-15T11:59:58.000Z",
        "endTime": "2026-07-15T12:00:00.000Z",
        "durationMs": 2000,
        "operations": [
            {
                "id": "op-1",
                "name": "fetch-user",
                "type": "STEP",
                "subType": "Step",
                "status": "SUCCEEDED",
                "durationMs": 12,
            }
        ],
    }
    record.update(overrides)
    return record


class FakeDynamoDBClient:
    def __init__(self) -> None:
        self.puts: list[dict[str, Any]] = []

    def put_item(self, **kwargs: Any) -> None:
        self.puts.append(kwargs)


class RenderWithoutKeyFields(DynamoDBExporter):
    """A subclass whose ``render`` leaves out ``executionArn`` and ``emittedAt``."""

    def render(self, record: dict[str, Any]) -> dict[str, Any]:
        rendered = super().render(record)
        del rendered["executionArn"]
        del rendered["emittedAt"]
        return rendered


def test_public_import_path() -> None:
    assert DynamoDBExporter is DynamoDBExporterFromModule


def test_defaults_and_render_is_operations_by_name() -> None:
    exporter = DynamoDBExporter(table_name="telemetry", client=FakeDynamoDBClient())
    assert exporter.max_record_size_bytes == 400_000
    assert exporter.partition_key == "pk"
    assert exporter.sort_key == "sk"
    shaped = exporter.render(_record())
    assert "operations" not in shaped
    assert shaped["operationsByName"]["fetch-user"]["count"] == 1
    exporter.flush()  # no buffering: a no-op


def test_export_writes_history_item_keyed_by_arn_and_emitted_at() -> None:
    client = FakeDynamoDBClient()
    record = _record()
    DynamoDBExporter(table_name="telemetry", client=client).export(record)

    assert len(client.puts) == 1
    put = client.puts[0]
    assert put["TableName"] == "telemetry"
    item = put["Item"]
    assert item["pk"] == {"S": record["executionArn"]}
    assert item["sk"] == {"S": "2026-07-15T12:00:00.000Z"}
    assert "operations" not in item
    assert item["durationMs"] == {"N": "2000"}
    summary = item["operationsByName"]["M"]["fetch-user"]["M"]
    assert summary["count"] == {"N": "1"}
    assert summary["type"] == {"S": "STEP"}


def test_export_upserts_without_sort_key_and_custom_partition_key() -> None:
    client = FakeDynamoDBClient()
    exporter = DynamoDBExporter(
        table_name="telemetry",
        partition_key="executionArnKey",
        sort_key="",
        client=client,
    )
    assert exporter.sort_key is None
    record = _record()
    exporter.export(record)
    item = client.puts[0]["Item"]
    assert item["executionArnKey"] == {"S": record["executionArn"]}
    assert "sk" not in item


def test_export_marshals_floats_as_numbers() -> None:
    client = FakeDynamoDBClient()
    DynamoDBExporter(table_name="telemetry", client=client).export(
        _record(output={"ratio": 0.25, "n": 3, "ok": True, "none": None})
    )
    output = client.puts[0]["Item"]["output"]["M"]
    assert output["ratio"] == {"N": "0.25"}
    assert Decimal(output["ratio"]["N"]) == Decimal("0.25")
    assert output["n"] == {"N": "3"}
    assert output["ok"] == {"BOOL": True}
    assert output["none"] == {"NULL": True}


def test_measure_returns_the_dynamodb_item_size() -> None:
    # Sizes follow the DynamoDB guide's "DynamoDB item sizes and formats".
    rendered = {
        "executionArn": "arn",  # 12 + 3 = 15
        "emittedAt": "t1",  # 9 + 2 = 11
        "s": "é",  # 1 + 2 UTF-8 bytes = 3
        "n": -1230.0,  # 1 + (3 significant digits: 2 bytes) + 1 = 4
        "z": 0,  # 1 + (no significant digits) + 1 = 2
        "ok": True,  # 2 + 1 = 3
        "none": None,  # 4 + 1 = 5
        "l": [],  # 1 + 3 = 4
        # 1 + 3 + one element (1 + "k" 1 + list 3 + one element (1 + 2)) = 12
        "m": {"k": [1]},
    }
    with_sort_key = DynamoDBExporter(table_name="t", client=FakeDynamoDBClient())
    # The key attributes count too: pk 2 + 3 = 5 and sk 2 + 2 = 4.
    assert with_sort_key.measure(rendered) == 68
    without_sort_key = DynamoDBExporter(
        table_name="t", sort_key=None, client=FakeDynamoDBClient()
    )
    assert without_sort_key.measure(rendered) == 64


def test_measure_returns_none_for_a_value_without_utf8_encoding() -> None:
    exporter = DynamoDBExporter(table_name="t", client=FakeDynamoDBClient())
    rendered = {"executionArn": "arn", "emittedAt": "t1", "s": "a\ud800b"}
    assert exporter.measure(rendered) is None


def test_export_takes_the_keys_from_the_record() -> None:
    client = FakeDynamoDBClient()
    record = _record()
    RenderWithoutKeyFields(table_name="telemetry", client=client).export(record)
    item = client.puts[0]["Item"]
    assert item["pk"] == {"S": record["executionArn"]}
    assert item["sk"] == {"S": record["emittedAt"]}
    assert "executionArn" not in item


def test_measure_and_export_do_not_need_the_key_fields_in_the_render() -> None:
    client = FakeDynamoDBClient()
    exporter = RenderWithoutKeyFields(table_name="telemetry", client=client)
    # The key values are not in the rendered value, so they count as empty:
    # "s" 1 + 2 = 3, pk 2 + 0 = 2 and sk 2 + 0 = 2.
    assert exporter.measure({"s": "é"}) == 7
    record = _record(input="x" * 2_000)
    shaped = truncate_record(record, 1_000, exporter.render, exporter.measure)
    assert shaped["droppedInput"] is True
    exporter.export(shaped)
    assert client.puts[0]["Item"]["pk"] == {"S": record["executionArn"]}
