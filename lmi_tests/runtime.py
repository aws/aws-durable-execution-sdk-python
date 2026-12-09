# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
# SPDX-License-Identifier: Apache-2.0
"""Python fixture configuration for the shared LMI harness."""

from pathlib import Path

from aws_durable_execution_conformance_tests.lmi.runtime import (
    FixtureBinding,
    RuntimeDefinition,
)

# Data-only mapping of the deployed fixture onto the shared catalog. The shared
# driver derives expected outcomes, worker identity and replay effects from it.
BINDING = FixtureBinding.load(Path(__file__).with_name("binding.json"))
RUNTIME = RuntimeDefinition("python", "lmi_tests.fixture.handler", binding=BINDING)
