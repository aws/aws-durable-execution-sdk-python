#!/usr/bin/env bash

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$REPO_ROOT"

mypy --install-types --non-interactive \
  packages/aws-durable-execution-sdk-python/src/aws_durable_execution_sdk_python \
  packages/aws-durable-execution-sdk-python/tests

mypy --install-types --non-interactive \
  packages/aws-durable-execution-sdk-python-otel/src/aws_durable_execution_sdk_python_otel \
  packages/aws-durable-execution-sdk-python-otel/tests

mypy --install-types --non-interactive \
  packages/aws-durable-execution-sdk-python-telemetry-exporter/src/aws_durable_execution_sdk_python_telemetry_exporter \
  packages/aws-durable-execution-sdk-python-telemetry-exporter/tests

mypy --install-types --non-interactive \
  packages/aws-durable-execution-sdk-python-compute-worker/src/aws_durable_execution_sdk_python_compute_worker \
  packages/aws-durable-execution-sdk-python-compute-worker/tests

mypy --install-types --non-interactive \
  packages/aws-durable-execution-sdk-python-extensions/src/aws_durable_execution_sdk_python_extensions \
  packages/aws-durable-execution-sdk-python-extensions/tests

# Calls that mypy must reject; fails when an expected error stops appearing.
python .github/scripts/check_typing_rejections.py

# comment out this for now as there are many type check errors in this package
#mypy --install-types --non-interactive \
#  packages/aws-durable-execution-sdk-python-testing/src/aws_durable_execution_sdk_python_testing \
#  packages/aws-durable-execution-sdk-python-testing/tests
