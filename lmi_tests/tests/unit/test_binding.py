# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""The data-only binding maps the shared catalog onto real fixture entry points."""

from aws_durable_execution_conformance_tests.lmi.runtime import CATALOG_SCENARIOS

from lmi_tests import fixture
from lmi_tests.runtime import BINDING, RUNTIME


def test_binding_maps_every_catalog_scenario_and_role_to_a_fixture():
    assert set(BINDING.fixtures) == {*CATALOG_SCENARIOS, "peer", "recovery", "warm"}
    assert set(BINDING.fixtures.values()) <= fixture.FIXTURES
    assert RUNTIME.binding is BINDING
    assert RUNTIME.to_manifest()["fixtureBinding"] == BINDING.to_manifest()
