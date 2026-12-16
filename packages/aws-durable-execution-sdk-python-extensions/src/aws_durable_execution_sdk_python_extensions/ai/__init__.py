# SPDX-FileCopyrightText: 2026-present Amazon.com, Inc. or its affiliates.
#
# SPDX-License-Identifier: Apache-2.0
"""Durable operations that ask a decision model or a large language model.

This module is experimental. Every export can change or be removed in any
release.

The exports match ``@aws/durable-execution-sdk-js-extensions/ai``:

- :func:`decider` returns ``check``, ``classify``, ``label``, and ``score``.
  Each one asks a Strands Decider one typed question in one step.
- :func:`llm` returns ``ask``, which asks a model one question in one step
  and returns its reply as text. A transport reaches the model. The default
  is :func:`bedrock_transport`.
- :func:`agentcore_transport`, :func:`sagemaker_transport`, and
  :func:`lambda_transport` reach a Strands Decider on AWS.
- :func:`gateway_transport` sends an ``llm`` request through Amazon Bedrock
  Gateway.
"""

from aws_durable_execution_sdk_python_extensions.ai.decider import Decider, decider
from aws_durable_execution_sdk_python_extensions.ai.errors import (
    AiError,
    DeciderError,
    DeciderInvalidResponseError,
    LlmGatewayBudgetExceededError,
    LlmGatewayError,
    LlmMaxTokensError,
    LlmStoppedError,
)
from aws_durable_execution_sdk_python_extensions.ai.llm import (
    DEFAULT_LLM_MODEL_ID,
    BedrockConfig,
    BedrockGuardrail,
    Llm,
    LlmReply,
    LlmRequest,
    LlmTransport,
    bedrock_transport,
    llm,
)
from aws_durable_execution_sdk_python_extensions.ai.gateway import (
    GatewayConfig,
    gateway_transport,
)
from aws_durable_execution_sdk_python_extensions.ai.subtypes import AiOperationSubType
from aws_durable_execution_sdk_python_extensions.ai.transports import (
    DeciderRequest,
    DeciderTransport,
    agentcore_transport,
    lambda_transport,
    sagemaker_transport,
)


__all__ = [
    "DEFAULT_LLM_MODEL_ID",
    "AiError",
    "AiOperationSubType",
    "BedrockConfig",
    "BedrockGuardrail",
    "Decider",
    "DeciderError",
    "DeciderInvalidResponseError",
    "DeciderRequest",
    "DeciderTransport",
    "GatewayConfig",
    "Llm",
    "LlmGatewayBudgetExceededError",
    "LlmGatewayError",
    "LlmMaxTokensError",
    "LlmReply",
    "LlmRequest",
    "LlmStoppedError",
    "LlmTransport",
    "agentcore_transport",
    "bedrock_transport",
    "decider",
    "gateway_transport",
    "lambda_transport",
    "llm",
    "sagemaker_transport",
]
