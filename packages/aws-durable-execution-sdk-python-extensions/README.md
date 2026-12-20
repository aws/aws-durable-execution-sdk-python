# AWS Durable Execution SDK for Python: extensions

> **Experimental.** Every API in this package is experimental. It can change or be removed in any release.

Ready-made durable operations for the [AWS Durable Execution SDK for Python](https://github.com/aws/aws-durable-execution-sdk-python/tree/main/packages/aws-durable-execution-sdk-python). The package has three parts:

| Module | Operations | Use it to |
|---|---|---|
| `compute.microvm` | `microvm`, `microvm_session` | Run jobs in [AWS Lambda MicroVMs](https://docs.aws.amazon.com/lambda/latest/dg/lambda-microvms-guide.html). Use one MicroVM for one job, or share one MicroVM across several jobs. |
| `compute.agentcore` | `agentcore`, `agentcore_session` | Run jobs in an [Amazon Bedrock AgentCore Runtime](https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/agents-tools-runtime.html) agent. Use one session for one job, or share one session across several jobs. |
| `ai` | `decider()`, `llm()` | Ask a decision model or a large language model one question in one durable step. |

All operations checkpoint their results. A replay returns the saved result without running the job or calling the model again. The function invocation can end while a job runs, so Lambda does not bill function compute during the wait.

## Install

```console
pip install aws-durable-execution-sdk-python-extensions
```

The package needs `aws-durable-execution-sdk-python` 3.0.0 or later, below 4. It depends on `boto3` 1.43.35 or later, which has the `lambda-microvms` and `bedrock-agentcore` clients. Every feature uses boto3, so no feature needs another package in the durable function. The one exception is the inline decider transport, which needs ONNX Runtime and `tokenizers`:

```console
pip install "aws-durable-execution-sdk-python-extensions[inline]"
```

| Feature | AWS permissions |
|---|---|
| Lambda MicroVMs | Lambda MicroVM actions and `iam:PassRole`. See the [MicroVM permissions](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-extensions/docs/microvm.md#permissions). |
| AgentCore Runtime | `bedrock-agentcore:InvokeAgentRuntime` and `bedrock-agentcore:StopRuntimeSession`. See the [AgentCore permissions](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-extensions/docs/agentcore.md#permissions). |
| `llm()` with `bedrock_transport()` | `bedrock:InvokeModel`, and `bedrock:ApplyGuardrail` with a guardrail. See the [AI permissions](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-extensions/docs/ai.md#permissions). |
| `decider()` with an AWS transport | The permission of the transport that you use. See the [`decider()` hosts](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-extensions/docs/ai.md#where-the-model-runs). |
| `decider()` with `inline_transport` | None. |

The code in a MicroVM or an agent runtime uses [`aws-durable-execution-sdk-python-compute-worker`](https://github.com/aws/aws-durable-execution-sdk-python/tree/main/packages/aws-durable-execution-sdk-python-compute-worker). Install it in that image or deployment package.

## MicroVM quick start

`microvm` launches a MicroVM, sends it one job, waits for the result, and terminates the MicroVM:

```python
import os

from aws_durable_execution_sdk_python.config import Duration
from aws_durable_execution_sdk_python.context import DurableContext
from aws_durable_execution_sdk_python.execution import durable_execution
from aws_durable_execution_sdk_python_extensions.compute.microvm import MicrovmConfig, microvm

CONFIG = MicrovmConfig(
    image_identifier=os.environ["MICROVM_IMAGE_ARN"],
    execution_role_arn=os.environ["MICROVM_ROLE_ARN"],
    timeout=Duration.from_hours(1),
    heartbeat_timeout=Duration.from_minutes(5),
)


@durable_execution
def handler(event: dict, context: DurableContext) -> dict:
    return microvm(context, "build", job_input={"repo": event["repo"]}, config=CONFIG)
```

`job_input` and `config` are keyword-only.

The MicroVM operations also provide:

- `microvm_session`, which runs several jobs against the same files and processes.
- The `run` lifecycle hook for small inputs and HTTP delivery for larger inputs or a named route.
- Parallel jobs through `map` and `parallel`.
- `auto_suspend_on_idle` and `suspend_after`, with service-managed resume.
- Two retry tiers, heartbeat timeouts, and typed errors.

The [MicroVM operations guide](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-extensions/docs/microvm.md) covers configuration, delivery, sessions, suspending, retries, errors, limits, permissions, and examples.

## AgentCore quick start

`agentcore` sends one job to a new session of an agent runtime, waits for the result, and stops the session:

```python
import os

from aws_durable_execution_sdk_python.config import Duration
from aws_durable_execution_sdk_python.context import DurableContext
from aws_durable_execution_sdk_python.execution import durable_execution
from aws_durable_execution_sdk_python_extensions.compute.agentcore import (
    AgentcoreConfig,
    agentcore,
)

AGENT = AgentcoreConfig(
    agent_runtime_arn=os.environ["AGENT_RUNTIME_ARN"],
    qualifier="DEFAULT",
    timeout=Duration.from_hours(1),
    heartbeat_timeout=Duration.from_minutes(5),
)


@durable_execution
def handler(event: dict, context: DurableContext) -> bool:
    review = agentcore(context, "review", job_input={"pr": event["pr"]}, config=AGENT)
    return review["approved"]
```

The agent runtime runs the worker:

```python
from aws_durable_execution_sdk_python_compute_worker.agentcore import (
    AgentcoreJobContext,
    start_agentcore_worker,
)


def review(job_input: dict, context: AgentcoreJobContext) -> dict:
    return {"approved": True, "comments": []}


if __name__ == "__main__":
    start_agentcore_worker(handler=review).wait()
```

`agentcore_session` sends several jobs to one runtime session ID. Jobs can share memory and files while the same runtime instance serves that session. The operation stops the session after your handler returns or raises.

The [AgentCore operations guide](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-extensions/docs/agentcore.md) covers configuration, sessions, instance lifetime, delivery, retries, errors, limits, permissions, and examples.

## AI quick start

The `ai` module has two factories. Each call is one durable step:

| Factory | Operations | Model |
|---|---|---|
| `decider()` | `check` (yes or no), `classify` (one choice), `label` (every choice that applies), `score` (0 to 1) | A decision model that you deploy, such as [Strands Decider](https://github.com/strands-labs/strands-decider) |
| `llm()` | `ask` (text) | A large language model on Amazon Bedrock, or anywhere through your own transport |

```python
from aws_durable_execution_sdk_python.context import DurableContext
from aws_durable_execution_sdk_python.execution import durable_execution
from aws_durable_execution_sdk_python_extensions.ai import decider, llm, sagemaker_transport

decide = decider(transport=sagemaker_transport("strands-decider-2b-qwen3-5-v1-2610"))
model = llm()


@durable_execution
def handler(ticket: dict, context: DurableContext) -> dict:
    if decide.check(context, "Is the customer asking for a human?", ticket["body"]):
        return {"escalate": True}
    team = decide.classify(context, "Which team?", ["returns", "billing"], ticket["body"])
    summary = model.ask(context, "Summarize in one sentence.", ticket["body"])
    return {"team": team, "summary": summary}
```

The decision model can run on any HTTP server, SageMaker, Lambda, AgentCore Runtime, or in the same function. `inline_transport("/opt/model")` runs a pointer-head ONNX model with no model server and no AWS permission. It needs the `inline` extra, a model folder with `strands_decider_config.json`, `tokenizer.json`, `calibration.json`, and the ONNX file. The state plus each question must fit the folder's `max_length`; the transport never truncates. A layer or zip must fit the Lambda 250 MB unzipped limit, so use a container image for a large model. The first request loads one tokenizer and one ONNX session, and the process keeps them in memory.

The [AI operations guide](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-extensions/docs/ai.md) covers every operation, host, config option, transport, limit, error, permission, and testing approach.

## Rules for every operation

- Pass the context that the call runs in. Inside a `map` item or another child context, pass that context, not the outer function context.
- Invoke the durable function through a published version or an alias, not `$LATEST`. Every replay then uses the same code and environment.
- Keep inputs and results JSON-serializable. Keep them the same on every replay.
- Set a heartbeat timeout when the MicroVM or agent worker can stop reporting. Use at least 30 seconds for AgentCore jobs.
- Leave time for the delivery call. MicroVM HTTP delivery and AgentCore request and stop calls need at least 11 seconds left in the invocation when their step starts.
- Use the typed errors from the same module. `MicrovmError`, `AgentcoreError`, and `AiError` keep their classes on replay when the call raises directly in the context that made it. The guides explain when an error that crosses a child context becomes `ChildContextError`. When such an error ends the execution, its error type is the fully-qualified class name, while the JavaScript SDK reports the short name. So a `Catch` rule or a metric filter that serves both SDKs must match both forms. See the [MicroVM errors](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-extensions/docs/microvm.md#errors).

## Documentation and examples

| Guide | What it covers |
|---|---|
| [MicroVM operations](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-extensions/docs/microvm.md) | `microvm`, `microvm_session`, all config options, delivery, operation trees, retries, errors, suspend and resume, limits, permissions, the worker contract, and best practices. |
| [AgentCore operations](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-extensions/docs/agentcore.md) | `agentcore`, `agentcore_session`, all config options, operation trees, subtypes, runtime sessions and instances, retries, errors, limits, permissions, and best practices. |
| [AI operations](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-extensions/docs/ai.md) | `decider()`, `llm()`, all config options, model hosts, custom transports, limits, errors, retries, permissions, and testing. |
| [Compute worker](https://github.com/aws/aws-durable-execution-sdk-python/tree/main/packages/aws-durable-execution-sdk-python-compute-worker) | The code that runs in a MicroVM or an AgentCore Runtime agent. |

Examples in the [examples package](https://github.com/aws/aws-durable-execution-sdk-python/tree/main/packages/aws-durable-execution-sdk-python-examples/src):

- MicroVM: [one job](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-examples/src/microvm/microvm_run_job.py), [a session](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-examples/src/microvm/microvm_session.py), [suspend when idle](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-examples/src/microvm/microvm_session_suspend.py), and [suspend after a job](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-examples/src/microvm/microvm_session_suspend_after.py).
- AgentCore: [one job](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-examples/src/agentcore/agentcore_run_job.py) and [a session](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-examples/src/agentcore/agentcore_session.py).

Source: [`compute/microvm`](https://github.com/aws/aws-durable-execution-sdk-python/tree/main/packages/aws-durable-execution-sdk-python-extensions/src/aws_durable_execution_sdk_python_extensions/compute/microvm), [`compute/agentcore`](https://github.com/aws/aws-durable-execution-sdk-python/tree/main/packages/aws-durable-execution-sdk-python-extensions/src/aws_durable_execution_sdk_python_extensions/compute/agentcore), and [`ai`](https://github.com/aws/aws-durable-execution-sdk-python/tree/main/packages/aws-durable-execution-sdk-python-extensions/src/aws_durable_execution_sdk_python_extensions/ai). The options are documented in docstrings: in `config.py` for `compute/microvm` and `compute/agentcore`, and in `decider.py`, `llm.py`, and `transports.py` for `ai`.

The JavaScript counterpart is [`@aws/durable-execution-sdk-js-extensions`](https://github.com/aws/aws-durable-execution-sdk-js/tree/main/packages/aws-durable-execution-sdk-js-extensions).

## License

This project is licensed under the [Apache-2.0 License](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/LICENSE).
