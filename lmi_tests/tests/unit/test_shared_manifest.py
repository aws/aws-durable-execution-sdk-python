# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Plans pin the shared matrix and immutable SDK/deployment inputs."""

import json
from unittest.mock import patch

import pytest

from aws_durable_execution_conformance_tests.lmi.app import load_manifest
from lmi_tests.shared import make_manifest, verify_checkout
from lmi_tests.runtime import RUNTIME
from lmi_tests.shared_contract import CONFORMANCE_REVISION


def deployment():
    return {
        "run": "run-1",
        "stack": "stack",
        "region": "us-west-2",
        "account": "123456789012",
        "runtime": "python3.14",
        "role": "arn:role",
        "bucket": "private",
        "commit": "sdk-commit",
        "provider": "arn:aws:lambda:us-west-2:123456789012:capacity-provider:provider",
        "codeSha256": "bundle-sha",
        "invocationTimeout": 60,
        "executionTimeout": 240,
        "driverTimeout": 120,
        "concurrencies": {"c1": 1, "c2": 2},
        "functions": {
            "c1": "arn:function:c1:$LATEST.PUBLISHED",
            "c2": "arn:function:c2:$LATEST.PUBLISHED",
        },
        "wheels": {
            "aws_durable_execution_sdk_python-3.0.0.whl": "core-sha",
        },
        # The shared deployment records the runtime and its fixture binding.
        **RUNTIME.to_manifest(),
    }


def test_generated_manifest_covers_the_seven_shared_scenarios(tmp_path):
    from aws_durable_execution_conformance_tests.lmi.app import coverage_inventory

    source = deployment()
    plan = make_manifest(source, "standard", tmp_path)
    assert len(plan["scenarios"]) == 7
    assert "lease" not in plan["sdk"]
    assert "sharedLease" not in plan["sdk"]["deployment"]
    assert {c["requirement_id"] for c in plan["scenarios"]} == {
        f"lmi-lifecycle-{i}" for i in range(1, 8)
    }
    assert {c["profile_id"] for c in plan["scenarios"]} == {"c1", "c2"}
    assert all(
        "otel_view" not in c and "export_mode" not in c for c in plan["scenarios"]
    )
    assert plan["sdk"]["deployment"]["conformanceRevision"] == CONFORMANCE_REVISION
    path = tmp_path / "plan.json"
    path.write_text(json.dumps(plan))
    assert load_manifest(path) == plan
    assert coverage_inventory(plan)["missing"] == []
    assert (
        next(c for c in plan["scenarios"] if c["scenario"] == "normal-failure")[
            "requirement_id"
        ]
        == "lmi-lifecycle-7"
    )
    plan["sdk"]["deployment"]["commit"] = "mutated"
    assert source["commit"] == "sdk-commit"


def test_no_unidentified_artifact_can_be_planned(tmp_path):
    source = deployment()
    source["wheels"] = {}
    with pytest.raises(ValueError, match="wheel"):
        make_manifest(source, "standard", tmp_path)


def test_planned_configuration_identity_covers_bundle_and_binding(tmp_path):
    def identities(source, name):
        plan = make_manifest(source, "standard", tmp_path / name)
        return {p["profile_id"]: p["configuration_id"] for p in plan["profiles"]}

    original = identities(deployment(), "original")
    assert original["c1"] != original["c2"]
    rebuilt = deployment()
    rebuilt["codeSha256"] = "other-bundle"
    assert identities(rebuilt, "rebuilt")["c1"] != original["c1"]
    rebound = deployment()
    rebound["fixtureBinding"]["failureErrorType"] = "TypeError"
    assert identities(rebound, "rebound")["c1"] != original["c1"]


def test_only_the_exact_clean_shared_revision_is_accepted(tmp_path):
    with patch("lmi_tests.shared.subprocess.check_output", side_effect=["wrong\n"]):
        with pytest.raises(ValueError, match="pinned"):
            verify_checkout(tmp_path)
    with patch(
        "lmi_tests.shared.subprocess.check_output",
        side_effect=[CONFORMANCE_REVISION + "\n", " M packages/validator.py\n"],
    ):
        with pytest.raises(ValueError, match="local changes"):
            verify_checkout(tmp_path)
    with patch(
        "lmi_tests.shared.subprocess.check_output",
        side_effect=[CONFORMANCE_REVISION + "\n", ""],
    ):
        verify_checkout(tmp_path)


def test_shared_run_writes_reports_without_an_external_lock(monkeypatch, tmp_path):
    from unittest.mock import Mock
    from lmi_tests import shared
    from aws_durable_execution_conformance_tests.lmi import app

    async def results(plan, *, audit_dir):
        assert "lease" not in plan["sdk"]
        return [
            {
                "case_id": case["case_id"],
                "requirement_id": case["requirement_id"],
                "profile_id": case["profile_id"],
                "status": "PASSED",
                "errors": [],
            }
            for case in plan["scenarios"]
        ]

    client = Mock(
        side_effect=AssertionError("Run orchestration must not acquire an AWS lock")
    )
    from aws_durable_execution_conformance_tests.lmi import runner

    monkeypatch.setattr(runner, "client", client)
    monkeypatch.setattr(app, "collect_and_adjudicate", results)
    output = tmp_path / "run"
    assert shared.run(deployment(), output) == 0
    report = json.loads((output / "standard/report.json").read_text())
    assert report["summary"]["passed"] == 7
    client.assert_not_called()
