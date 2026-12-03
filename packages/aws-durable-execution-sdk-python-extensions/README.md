# AWS Durable Execution SDK for Python: extensions

> This package is experimental. Its API can change in any release.

Run jobs from a durable function in AWS Lambda MicroVMs, with the `microvm` and `microvm_session` operations. Run a job in an Amazon Bedrock AgentCore Runtime session with the `agentcore` operation. Ask a decision model or a large language model in a durable step, with the `decider` and `llm` operations ([docs/ai.md](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-extensions/docs/ai.md)).

## Install

```console
pip install aws-durable-execution-sdk-python-extensions
```

## Quick start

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

`microvm` launches a [Lambda MicroVM](https://docs.aws.amazon.com/lambda/latest/dg/lambda-microvms-guide.html), sends it the job, waits for the result, and terminates the MicroVM. The function invocation ends while the MicroVM works. So no Lambda compute is billed during the wait.

`job_input` and `config` are keyword-only. Inside a child context or a `map` item, pass that context as the first argument.

The image runs the [MicroVM worker](https://github.com/aws/aws-durable-execution-sdk-python/tree/main/packages/aws-durable-execution-sdk-python-compute-worker). The worker receives the job and reports its result.

## Common uses

### Run several jobs in one MicroVM

A session keeps one MicroVM for several jobs. A later job can use the files that an earlier job wrote. The session terminates the MicroVM when its handler returns or raises.

```python
import os
from typing import Any

from aws_durable_execution_sdk_python.config import Duration
from aws_durable_execution_sdk_python.context import DurableContext
from aws_durable_execution_sdk_python.execution import durable_execution
from aws_durable_execution_sdk_python_extensions.compute.microvm import (
    MicrovmInvokeOptions,
    MicrovmSession,
    MicrovmSessionConfig,
    microvm_session,
)

SESSION = MicrovmSessionConfig(
    image_identifier=os.environ["MICROVM_IMAGE_ARN"],
    execution_role_arn=os.environ["MICROVM_ROLE_ARN"],
    timeout=Duration.from_hours(1),
)


def pipeline(vm: MicrovmSession, ctx: DurableContext) -> Any:
    build = vm.invoke(
        ctx,
        "build",
        job_input={"repo": "org/app"},
        options=MicrovmInvokeOptions(
            timeout=Duration.from_minutes(15),
            heartbeat_timeout=Duration.from_minutes(2),
        ),
    )
    return vm.invoke(
        ctx,
        "test",
        job_input=build,
        options=MicrovmInvokeOptions(
            timeout=Duration.from_minutes(10),
            heartbeat_timeout=Duration.from_minutes(2),
        ),
    )


@durable_execution
def handler(event: dict, context: DurableContext) -> Any:
    return microvm_session(context, "pipeline", config=SESSION, handler=pipeline)
```

Pass `vm.invoke` the context that the session handler receives, or a context nested in it. Set a `heartbeat_timeout` on every job. A job that still runs when the MicroVM ends then fails at its heartbeat timeout.

### Send a job to a named route

This code runs inside the quick start's `handler`:

```python
import dataclasses

from aws_durable_execution_sdk_python_extensions.compute.microvm import MicrovmRequestConfig

config = dataclasses.replace(CONFIG, request=MicrovmRequestConfig(path="/clone-build"))
result = microvm(context, "build", job_input={"repo": "org/app"}, config=config)
```

In a session, set `MicrovmInvokeOptions(path="/clone-build", ...)` instead. Register the same path in the worker's `routes`.

### Handle a failed job

Every MicroVM failure is a `MicrovmError`, and every `MicrovmError` is a `ComputeError`. Catch `ComputeError` for a failure of any compute type, or a subclass for one kind of failure. This code runs inside the quick start's `handler`:

```python
from aws_durable_execution_sdk_python_extensions.compute.microvm import (
    MicrovmError,
    MicrovmJobFailedError,
    MicrovmTimeoutError,
)

try:
    result = microvm(context, "build", job_input={"repo": "org/app"}, config=CONFIG)
except MicrovmJobFailedError:
    ...  # The job handler in the MicroVM raised an error.
except MicrovmTimeoutError:
    ...  # No result or no heartbeat in time. A crashed MicroVM ends this way.
except MicrovmError:
    ...  # The launch or the delivery failed.
```

A `microvm` call inside your own child context, `map` item, or `parallel` item reaches the code around it as `ChildContextError`. Its `__cause__` is the MicroVM error.

## Advanced

### Suspend an idle MicroVM

A suspended MicroVM pays only for snapshot storage, and keeps its memory and files. Suspending is off by default.

The SDK never calls `ResumeMicrovm`. The service resumes a suspended MicroVM on the next request, but only if the MicroVM's idle policy sets `autoResumeEnabled`. Setting the idle policy is your job. So every session that suspends must set `idle_policy` with `"autoResumeEnabled": True`. Without it, every job after a suspend fails with `MicrovmDeliveryError`.

```python
SESSION = MicrovmSessionConfig(
    image_identifier=os.environ["MICROVM_IMAGE_ARN"],
    execution_role_arn=os.environ["MICROVM_ROLE_ARN"],
    timeout=Duration.from_hours(1),
    auto_suspend_on_idle=True,
    idle_policy={
        "autoResumeEnabled": True,
        # Above maximumDurationInSeconds: the 1-hour timeout plus 5 minutes.
        "maxIdleDurationSeconds": 4 * 3600,
        "suspendedDurationSeconds": 3600,
    },
)
```

- `auto_suspend_on_idle=True` makes the worker suspend its MicroVM after 60 seconds without a job. `auto_suspend_idle_time` changes the time.
- Set `maxIdleDurationSeconds` above the MicroVM's `maximumDurationInSeconds`, which is the session `timeout` plus 5 minutes. A shorter value can suspend a running job.
- The idle policy needs all three fields. `maxIdleDurationSeconds` must be at least 60.
- Enable the `suspend` and `resume` hooks in the image.

### Suspend after a job

`MicrovmInvokeOptions(suspend_after=True)` makes the durable function suspend the MicroVM after that job. Use it on the job before a long wait, such as a callback. This code runs inside a session handler, such as `pipeline` above:

```python
build = vm.invoke(
    ctx,
    "build",
    job_input=event,
    options=MicrovmInvokeOptions(
        timeout=Duration.from_minutes(15),
        heartbeat_timeout=Duration.from_seconds(30),
        suspend_after=True,
    ),
)
approval = ctx.create_callback(name="approval").result()  # A long wait.
vm.invoke(
    ctx,
    "deploy",
    job_input=build,
    options=MicrovmInvokeOptions(
        timeout=Duration.from_minutes(10),
        heartbeat_timeout=Duration.from_seconds(120),
    ),
)
```

- The session needs the same `idle_policy` with `"autoResumeEnabled": True`.
- The suspend is not a durable operation, and the session adds no guard around it. So parallel operations on the same session are your responsibility. A job that runs next to the suspended job (`map`, `parallel`) freezes with the MicroVM and can reach its heartbeat timeout.
- Give the next job a `heartbeat_timeout` of at least its `retry_window` plus 30 seconds.
- The function's role needs `lambda:SuspendMicrovm` on the image.
- Change `suspend_after` only through a new function version.

### Retries

The operations retry throttling, server errors, and network errors with `default_microvm_retry_strategy`. Set `retry_strategy` in the config to replace it. In a custom strategy, match an AWS error by `error.response["Error"]["Code"]`, not by its message.

### Limits and timeouts

- `timeout` is between 1 second and 8 hours. The MicroVM lives at most `timeout` plus 5 minutes.
- `job_input` must be JSON-serializable and at most `MAX_JOB_INPUT_BYTES` (6 MiB minus 8 KiB) as UTF-8 JSON. Pass larger data by reference, for example as an S3 key.
- A small `microvm` job goes in the `RunMicrovm` request. A large job, a job with `request.path`, and every session job go over HTTP. A job over HTTP needs a function timeout of at least `retry_window` plus 11 seconds: 71 seconds by default.
- `heartbeat_timeout` starts before the launch. So it must cover the launch, the boot, and the delivery.

### Deploys

Invoke the durable function through a published version or an alias, not `$LATEST`. An execution on `$LATEST` replays on new code after a deploy. A launch that retries on new code can fail and leave a MicroVM running until its maximum duration.

### Permissions

The function's execution role needs:

- `lambda:RunMicrovm` and `lambda:TerminateMicrovm` on the MicroVM image.
- `lambda:CreateMicrovmAuthToken` and `lambda:GetMicrovm`, for jobs over HTTP.
- `lambda:PassNetworkConnector` on the network connectors, and `iam:PassRole` on the MicroVM role.
- `lambda:SuspendMicrovm` on the image, for `suspend_after`.

The function's role does not need `lambda:ResumeMicrovm`.

The MicroVM's execution role needs `lambda:SendDurableExecutionCallbackSuccess`, `lambda:SendDurableExecutionCallbackFailure`, and `lambda:SendDurableExecutionCallbackHeartbeat` on the function ARN. With `auto_suspend_on_idle`, it also needs `lambda:SuspendMicrovm` on the image.

## Run a job in AgentCore Runtime

> The `compute.agentcore` module is experimental. Its API can change in any release.

`agentcore` sends one job to a new [Amazon Bedrock AgentCore Runtime](https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/agents-tools-runtime.html) session, waits for the result, and stops the session. The function invocation ends while the agent works. So no Lambda compute is billed during the wait.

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

The agent runtime runs the [AgentCore worker](https://github.com/aws/aws-durable-execution-sdk-python/tree/main/packages/aws-durable-execution-sdk-python-compute-worker#run-a-job-in-agentcore-runtime):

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

The operation records `review.session`, `review.callback`, `review.request`, and `review.stop` in one child context named `review`. Each operation records a subtype from `AgentcoreOperationSubType`: `Agentcore` on the child context, then `AgentcoreSessionId`, `AgentcoreCallback`, `AgentcoreRequest`, and `AgentcoreStop`, the same values as the JavaScript SDK. Execution history and plugins can filter on them. `review.stop` calls `StopRuntimeSession` after success, failure, and timeout alike. A failed stop is logged, and does not hide the job's result or error.

Each `InvokeAgentRuntime` and `StopRuntimeSession` call must end 10 seconds before the Lambda invocation times out, as the MicroVM calls must. A Lambda timeout during a step attempt records no outcome for the attempt. So a call that has not ended by then fails its attempt with a `TimeoutError`, and the default retry strategy retries it in a later invocation. A step attempt with less than 11 seconds left makes no call. It fails with a message that asks for a longer function timeout.

While a job runs, the worker answers `/ping` with `HealthyBusy`, so the agent runtime's idle timeout (`idleRuntimeSessionTimeout`) does not end the job. After the idle timeout with no running job, the session's instance ends. A later request with the same session ID then gets a new instance (microVM) without an error, and without the memory and files of the old one. The `agentcore` operation sends one job per session, so this loss cannot affect a job.

Delivery is at-least-once, so make the job handler's side effects idempotent:

1. `InvokeAgentRuntime` has no idempotency token. So a retried request step can deliver the same job twice.
2. The worker ignores a second delivery of a job that it already accepted. It remembers the callback IDs only in its process memory. So the worker runs a job once per process.
3. An answer can be lost after the job finished. The retry can then arrive after the idle timeout replaced the session's process. The new process runs the same job again.

### Run several jobs in one AgentCore session

`agentcore_session` sends several jobs to one AgentCore Runtime session. A later job can use the memory and files that an earlier job left, as long as the session keeps the same instance. AgentCore uses three terms:

- The agent runtime is the agent that you deploy. It sets the idle timeout (`idleRuntimeSessionTimeout`) and `maxLifetime`.
- The session is the work under one runtime session ID. It stays valid until the durable function stops it or the agent runtime is deleted.
- The instance is the microVM that runs the session now. The idle timeout and `maxLifetime` end the instance, not the session. The next request with the same session ID gets a new instance, without the memory and files of the old one.

```python
import os
from typing import Any

from aws_durable_execution_sdk_python.config import Duration
from aws_durable_execution_sdk_python.context import DurableContext
from aws_durable_execution_sdk_python.execution import durable_execution
from aws_durable_execution_sdk_python_extensions.compute.agentcore import (
    AgentcoreInvokeOptions,
    AgentcoreSession,
    AgentcoreSessionConfig,
    agentcore_session,
)

SESSION = AgentcoreSessionConfig(
    agent_runtime_arn=os.environ["AGENT_RUNTIME_ARN"],
    qualifier="DEFAULT",
)

JOB = AgentcoreInvokeOptions(
    timeout=Duration.from_minutes(30),
    heartbeat_timeout=Duration.from_minutes(2),
)


def review(session: AgentcoreSession, ctx: DurableContext) -> Any:
    draft = session.invoke(ctx, "draft", job_input={"pr": 42}, options=JOB)
    ctx.wait(Duration.from_minutes(5), name="pause")
    return session.invoke(ctx, "revise", job_input=draft, options=JOB)


@durable_execution
def handler(event: dict, context: DurableContext) -> Any:
    return agentcore_session(context, "review", config=SESSION, handler=review)
```

Pass `session.invoke` the context that the session handler receives, or a context nested in it. `session.invoke` raises `TypeError` for the context that `agentcore_session` was called with. The session has no timeout of its own. Each job has its own `timeout` and `heartbeat_timeout`.

Rules for an AgentCore session:

- Set the agent runtime's idle timeout longer than any wait between two jobs. The `pause` wait above runs with no job, so the idle timeout counts during it.
- The idle timeout and `maxLifetime` end the instance, not the session. The next job gets a new instance, without the memory and files of the old one.
- A job that runs when the instance stops fails at its heartbeat timeout or its job timeout, with `AgentcoreTimeoutError`.
- Parallel `invoke` calls on one session run in the same instance. Your job handlers must allow that.
- The session stops when its handler returns or raises. A wait in the handler does not stop the session.
- A failed `invoke` raises in the handler and does not stop the session. The handler can catch the error and send the next job.

The operation records these operations, each with a subtype from `AgentcoreOperationSubType`:

- `review`, the child context of the session, with the subtype `AgentcoreSession`.
- `review.session`, the step that generates and checkpoints the runtime session ID, with the subtype `AgentcoreSessionId`.
- For each job, such as `draft`: a child context `draft` with the subtype `AgentcoreSessionJob`, a callback `draft.callback` with the subtype `AgentcoreCallback`, and a step `draft.request` with the subtype `AgentcoreRequest`.
- `review.stop`, the step that calls `StopRuntimeSession` after the handler, with the subtype `AgentcoreStop`. A failed stop is logged, and does not hide the handler's result or error.

A failed job raises `AgentcoreDeliveryError`, `AgentcoreJobFailedError`, or `AgentcoreTimeoutError`, as from `agentcore`. An AgentCore error that the handler raises itself reaches the caller with its own class. An AgentCore error that crosses a child context that the handler created reaches the caller as `ChildContextError`, with its message but not its class. Any other error from the handler reaches the caller as `ChildContextError`.

### Rules for AgentCore jobs

1. Set `heartbeat_timeout`. It ends the job when the worker crashes or stops reporting. The first heartbeat period starts when the callback is created, before the job is delivered. So it must cover the request step with its retries and a cold session start, which took 1.4 to 3.1 seconds in a live test. 30 seconds or more is a safe value.
2. `timeout` must fit the agent runtime's configured `maxLifetime`.
3. A job can run more than once when AgentCore replaces the worker process. Make handler side effects safe to repeat.
4. Your logger must not throw.
5. The runtime's idle timeout applies only while no job is running. One `agentcore()` call runs one job, so it does not lose state between jobs. To run several jobs in one session, use `agentcore_session`.
6. Give the durable function a timeout of at least 11 seconds. Each AgentCore call needs the 10-second invocation reserve and 1 second for the call.

Every AgentCore failure is an `AgentcoreError`, and every `AgentcoreError` is a `ComputeError`. The subclasses are `AgentcoreDeliveryError`, `AgentcoreJobFailedError`, and `AgentcoreTimeoutError`.

Permissions:

- The function's execution role needs `bedrock-agentcore:InvokeAgentRuntime` and `bedrock-agentcore:StopRuntimeSession` on two resources: the agent runtime ARN, and `<runtime ARN>/runtime-endpoint/*`. Without the endpoint resource, both calls are denied on `<runtime ARN>/runtime-endpoint/DEFAULT`. To allow one endpoint only, name the endpoint of `qualifier` instead of `*`.
- The agent runtime's execution role needs `lambda:SendDurableExecutionCallbackSuccess`, `lambda:SendDurableExecutionCallbackFailure`, and `lambda:SendDurableExecutionCallbackHeartbeat` on the function ARN.

## Ask a model in a step

> The `ai` module is experimental, like `compute.microvm`. Its API can change in any release.

The `ai` module has two factories. Each call is one durable step. A replay returns the checkpointed answer and does not call the model again.

| Factory | Operations | Model |
|---|---|---|
| `decider()` | `check` (yes or no), `classify` (one choice), `label` (every choice that applies), `score` (0 to 1) | A decision model that you deploy, such as [Strands Decider](https://github.com/strands-labs/strands-decider) |
| `llm()` | `ask` (text) | A large language model, through a transport. The default is `bedrock_transport()`, on Amazon Bedrock |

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

- The decision model can run on any server (`endpoint=`), or on SageMaker, Lambda, or AgentCore Runtime (`sagemaker_transport`, `lambda_transport`, `agentcore_transport`). The transports use boto3, which this package already depends on.
- `llm()` with its default `bedrock_transport()` needs `bedrock:InvokeModel` on the model, and on the inference profile when the model ID names one. The default model ID names a global inference profile.
- A reply that is not usable fails the step with an `AiError` subclass, such as `DeciderInvalidResponseError`. The step uses the core SDK's default retry strategy. Pass `retry_strategy=` to choose which errors to retry.

The [AI operations reference](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-extensions/docs/ai.md) covers every host, the errors, and the permissions.

## Reference

- [docs/microvm.md](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-extensions/docs/microvm.md): job delivery, the durable operations each call records, all errors, the retry tiers, the state check, every permission, and best practices.
- [docs/ai.md](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-extensions/docs/ai.md): `decider` and `llm`, where the decision model can run, model limits, errors, retries, and permissions.
- [MicroVM worker](https://github.com/aws/aws-durable-execution-sdk-python/tree/main/packages/aws-durable-execution-sdk-python-compute-worker): the code that runs in the MicroVM.
- [Source](https://github.com/aws/aws-durable-execution-sdk-python/tree/main/packages/aws-durable-execution-sdk-python-extensions/src/aws_durable_execution_sdk_python_extensions/compute/microvm): config fields and docstrings.
- [`@aws/durable-execution-sdk-js-extras`](https://github.com/aws/aws-durable-execution-sdk-js/tree/main/packages/aws-durable-execution-sdk-js-extras): the JavaScript counterpart.
- [Lambda MicroVMs guide](https://docs.aws.amazon.com/lambda/latest/dg/lambda-microvms-guide.html).

## License

This project is licensed under the [Apache-2.0 License](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/LICENSE).
