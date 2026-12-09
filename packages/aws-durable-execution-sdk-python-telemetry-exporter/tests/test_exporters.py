# SPDX-FileCopyrightText: 2026-present Amazon.com, Inc. or its affiliates.
#
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for the first-party exporters (no AWS; a fake S3 client is used).

These lock the behavior preserved when ``exporters.py`` was split into the
``exporters`` package (one module per destination). Imports are exercised via
both the public re-export path and the concrete submodules.
"""

from __future__ import annotations

import datetime
import json
import re
from typing import Any

import pytest

from aws_durable_execution_sdk_python_telemetry_exporter import (
    LambdaLogExporter,
    S3Exporter,
    S3Partitioning,
)
from aws_durable_execution_sdk_python_telemetry_exporter.exporters import (
    LambdaLogExporter as LambdaLogExporterFromPkg,
)
from aws_durable_execution_sdk_python_telemetry_exporter.exporters import (
    S3Partitioning as S3PartitioningFromPkg,
)
from aws_durable_execution_sdk_python_telemetry_exporter.exporters.s3_exporter import (
    S3Exporter as S3ExporterFromModule,
)
from aws_durable_execution_sdk_python_telemetry_exporter.exporters.s3_exporter import (
    S3Partitioning as S3PartitioningFromModule,
)
from aws_durable_execution_sdk_python_telemetry_exporter.operations_index import (
    with_operations_by_name,
)


def _record(**kw: Any) -> dict[str, Any]:
    base = {
        "recordType": "DurableExecutionTelemetry",
        "schemaVersion": "1.0",
        "executionArn": "arn:aws:lambda:us-west-2:123456789012:function:my-fn:$LATEST/durable-execution/exec-1/inv-1",
        "executionName": "exec-1",
        "functionName": "my-fn",
        "status": "SUCCEEDED",
        "startTime": "2026-01-01T00:00:00.000Z",
        "operations": [
            {
                "id": "a",
                "name": "greet",
                "type": "STEP",
                "subType": "Step",
                "status": "SUCCEEDED",
            }
        ],
    }
    base.update(kw)
    return base


class FakeS3Client:
    def __init__(self) -> None:
        self.puts: list[dict[str, Any]] = []

    def put_object(self, **kwargs: Any) -> None:
        self.puts.append(kwargs)


# -- re-export compatibility --------------------------------------------------


def test_public_import_paths_resolve_same_classes():
    assert LambdaLogExporter is LambdaLogExporterFromPkg
    assert S3Exporter is S3ExporterFromModule
    assert S3Partitioning is S3PartitioningFromPkg
    assert S3Partitioning is S3PartitioningFromModule


def test_every_exporter_is_re_exported_from_the_package_root():
    import aws_durable_execution_sdk_python_telemetry_exporter as pkg
    from aws_durable_execution_sdk_python_telemetry_exporter import exporters

    assert set(exporters.__all__) <= set(pkg.__all__)
    for name in exporters.__all__:
        assert getattr(pkg, name) is getattr(exporters, name)
    assert exporters.__all__ == sorted(exporters.__all__)


# -- LambdaLogExporter --------------------------------------------------------


def test_lambda_log_default_size_and_render_is_the_envelope():
    exporter = LambdaLogExporter()
    assert exporter.max_record_size_bytes == 256_000
    envelope = exporter.render(_record())
    # render returns the printed envelope, so truncation measures the line.
    assert list(envelope) == ["timestamp", "level", "message"]
    shaped = json.loads(envelope["message"])
    assert "operations" not in shaped
    assert shaped["operationsByName"]["greet"]["count"] == 1


def test_lambda_log_export_prints_one_envelope_line(capsys):
    exporter = LambdaLogExporter()
    before = datetime.datetime.now(datetime.UTC)
    exporter.export(_record())
    after = datetime.datetime.now(datetime.UTC)
    out = capsys.readouterr().out
    assert out.endswith("\n") and out.count("\n") == 1
    line = out.rstrip("\n")
    # single compact JSON line, no whitespace separators
    assert ", " not in line and '": ' not in line
    envelope = json.loads(line)
    assert list(envelope) == ["timestamp", "level", "message"]
    assert envelope["level"] == "INFO"
    # message parses back to exactly the rendered record
    assert isinstance(envelope["message"], str)
    expected = with_operations_by_name(_record())
    assert json.loads(envelope["message"]) == expected
    assert envelope["message"] == json.dumps(
        expected, separators=(",", ":"), ensure_ascii=False
    )
    assert envelope["message"] == exporter.render(_record())["message"]
    # UTC, millisecond precision, Z suffix
    ts = envelope["timestamp"]
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z", ts)
    parsed_ts = datetime.datetime.fromisoformat(ts.replace("Z", "+00:00"))
    assert parsed_ts.utcoffset() == datetime.timedelta(0)
    assert before.replace(microsecond=before.microsecond // 1000 * 1000) <= parsed_ts
    assert parsed_ts <= after


def test_lambda_log_custom_size_and_flush_noop():
    exporter = LambdaLogExporter(max_record_size_bytes=1234)
    assert exporter.max_record_size_bytes == 1234
    assert exporter.flush() is None


# -- S3Exporter ---------------------------------------------------------------


def test_s3_render_is_identity_and_body_is_compact():
    client = FakeS3Client()
    exporter = S3Exporter(bucket="b", client=client)
    rec = _record()
    assert exporter.render(rec) is rec
    exporter.export(rec)
    assert len(client.puts) == 1
    put = client.puts[0]
    assert put["Bucket"] == "b"
    assert put["ContentType"] == "application/json"
    body = put["Body"].decode("utf-8")
    assert ", " not in body and '": ' not in body
    assert json.loads(body)["executionName"] == "exec-1"


def test_s3_default_size_and_date_partition_key():
    client = FakeS3Client()
    S3Exporter(bucket="b", client=client).export(_record())
    key = client.puts[0]["Key"]
    assert key == "durable-execution-telemetry/year=2026/month=01/day=01/exec-1.json"
    assert S3Exporter(bucket="b", client=client).max_record_size_bytes == 5_000_000


def test_s3_function_name_partition_and_sanitization():
    client = FakeS3Client()
    exporter = S3Exporter(
        bucket="b", partitioning="function-name", prefix="wi/", client=client
    )
    exporter.export(_record(functionName="fn/weird name", executionName="exec/1"))
    key = client.puts[0]["Key"]
    assert key == "wi/function=fn_weird_name/exec_1.json"


def test_s3_key_falls_back_to_arn_then_record():
    client = FakeS3Client()
    exporter = S3Exporter(bucket="b", partitioning="none", client=client)
    rec = _record()
    del rec["executionName"]
    exporter.export(rec)
    # falls back to the (sanitized) executionArn
    assert client.puts[0]["Key"].endswith(".json")
    assert "arn_aws_lambda" in client.puts[0]["Key"]


# -- S3Partitioning -----------------------------------------------------------


def test_s3_partitioning_enum_values():
    # values are the exact JS-compatible strings, and StrEnum members compare
    # equal to those strings
    assert S3Partitioning.DATE == "date"
    assert S3Partitioning.FUNCTION_NAME == "function-name"
    assert S3Partitioning.NONE == "none"
    assert {p.value for p in S3Partitioning} == {"date", "function-name", "none"}


def test_s3_partitioning_accepts_enum_member_input():
    client = FakeS3Client()
    exporter = S3Exporter(
        bucket="b", partitioning=S3Partitioning.FUNCTION_NAME, client=client
    )
    assert exporter.partitioning is S3Partitioning.FUNCTION_NAME
    exporter.export(_record())
    assert (
        client.puts[0]["Key"]
        == "durable-execution-telemetry/function=my-fn/exec-1.json"
    )


def test_s3_partitioning_normalizes_valid_string_inputs():
    # existing API-compatible string inputs still work and normalize to members
    for value, member in (
        ("date", S3Partitioning.DATE),
        ("function-name", S3Partitioning.FUNCTION_NAME),
        ("none", S3Partitioning.NONE),
    ):
        exporter = S3Exporter(bucket="b", partitioning=value, client=FakeS3Client())
        assert exporter.partitioning is member


def test_s3_partitioning_default_is_date():
    exporter = S3Exporter(bucket="b", client=FakeS3Client())
    assert exporter.partitioning is S3Partitioning.DATE


def test_s3_partitioning_date_key_layout():
    client = FakeS3Client()
    S3Exporter(bucket="b", partitioning="date", client=client).export(_record())
    assert (
        client.puts[0]["Key"]
        == "durable-execution-telemetry/year=2026/month=01/day=01/exec-1.json"
    )


def test_s3_partitioning_function_name_key_layout():
    client = FakeS3Client()
    S3Exporter(
        bucket="b", partitioning="function-name", prefix="wi/", client=client
    ).export(_record(functionName="fn/weird name", executionName="exec/1"))
    assert client.puts[0]["Key"] == "wi/function=fn_weird_name/exec_1.json"


def test_s3_partitioning_none_key_layout_has_no_prefix_segment():
    client = FakeS3Client()
    S3Exporter(bucket="b", partitioning="none", client=client).export(_record())
    assert client.puts[0]["Key"] == "durable-execution-telemetry/exec-1.json"


def test_s3_partitioning_invalid_string_raises_value_error():
    # a dynamic invalid value (e.g. underscore variant) fails at construction
    with pytest.raises(ValueError):
        S3Exporter(bucket="b", partitioning="function_name", client=FakeS3Client())
    with pytest.raises(ValueError):
        S3Exporter(bucket="b", partitioning="bogus", client=FakeS3Client())


def test_every_exporter_satisfies_the_telemetry_exporter_protocol() -> None:
    # Annotated on purpose so mypy checks this body: each first-party exporter
    # must be assignable to the protocol the plugin config is typed against.
    from aws_durable_execution_sdk_python_telemetry_exporter import (
        AuroraExporter,
        CloudWatchLogsExporter,
        DynamoDBExporter,
        ElasticExporter,
        EventBridgeExporter,
        FileExporter,
        FirehoseExporter,
        HttpExporter,
        TelemetryExporter,
        OpenSearchExporter,
        OTelExporter,
        RedshiftExporter,
        SQSExporter,
    )

    fake = FakeS3Client()
    exporters: list[TelemetryExporter] = [
        LambdaLogExporter(),
        S3Exporter(bucket="b", client=fake),
        DynamoDBExporter(table_name="t", client=fake),
        AuroraExporter(
            resource_arn="r", secret_arn="s", database="d", engine="mysql", client=fake
        ),
        CloudWatchLogsExporter(log_group_name="/g", client=fake),
        OTelExporter(endpoint="http://127.0.0.1:1/"),
        FirehoseExporter(delivery_stream_name="s", client=fake),
        EventBridgeExporter(client=fake),
        RedshiftExporter(database="d", workgroup_name="w", client=fake),
        OpenSearchExporter(endpoint="http://127.0.0.1:1", region="us-east-1"),
        ElasticExporter(endpoint="http://127.0.0.1:1", api_key="k"),
        SQSExporter(queue_url="https://sqs.us-east-1.amazonaws.com/1/q", client=fake),
        HttpExporter(url="http://127.0.0.1:1/"),
        FileExporter(directory="/tmp/telemetry-protocol-check"),
    ]
    assert len(exporters) == 14
    for exporter in exporters:
        assert exporter.max_record_size_bytes is None or isinstance(
            exporter.max_record_size_bytes, int
        )
