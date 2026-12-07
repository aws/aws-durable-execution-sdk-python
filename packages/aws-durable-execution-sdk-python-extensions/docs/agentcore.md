# AgentCore operations: reference

> **Experimental.** Every API in this module is experimental. It can change or be removed in any release.

`agentcore` and `agentcore_session` in `aws_durable_execution_sdk_python_extensions.compute.agentcore` run jobs in an [Amazon Bedrock AgentCore Runtime](https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/agents-tools-runtime.html) agent. You deploy the agent runtime outside the durable function. The agent runs [`aws_durable_execution_sdk_python_compute_worker.agentcore`](../../aws-durable-execution-sdk-python-compute-worker/README.md#run-a-job-in-agentcore-runtime), which accepts each job and reports its result through a durable callback.

For a quick start, see the [AgentCore section of the package README](../README.md#agentcore-quick-start).

## Which operation to use

| Operation | Runtime sessions | Use it when |
|---|---|---|
| `agentcore` | One new session for the call. The operation stops it after the job. | One job needs its own session. |
| `agentcore_session` | One session for the handler. Each `session.invoke` sends a job to it. The operation stops it after the handler returns or raises. | Several jobs must share the session's memory and files, or you need to choose when to stop the session. |

Both operations checkpoint their results. The function invocation ends while the agent works, so Lambda does not bill function compute during the wait. Both use the boto3 `bedrock-agentcore` client, so they need no package beyond this one.

## `agentcore`: run one job in a new session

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

The first argument is the context that the call runs in. Inside a `map` item or another child context, pass that context. `job_input` and `config` are keyword-only.

The agent runtime runs this worker:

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

The worker answers `{"accepted": true}` and runs the handler in the background. It sends heartbeats while the handler runs, then completes the durable callback with the result or the error.

### What `agentcore` does

The operation creates its durable operations in one child context:

```text
review                  Context (Agentcore)
├── review.session      Step (AgentcoreSessionId): generates and checkpoints a UUID
├── review.callback     Callback (AgentcoreCallback): waits for the job result
├── review.request      Step (AgentcoreRequest): calls InvokeAgentRuntime
└── review.stop         Step (AgentcoreStop): calls StopRuntimeSession
```

1. `review.session` generates the runtime session ID. Every retry and replay uses the same ID.
2. `review.callback` creates the callback and its timeout. The job document carries the callback ID and the heartbeat timeout.
3. `review.request` sends the job document with `InvokeAgentRuntime`. The agent must answer `{"accepted": true}` at once.
4. The child context waits for the callback. The Lambda invocation ends while it waits.
5. `review.stop` calls `StopRuntimeSession` after success, failure, and timeout, and after a failed request. A stop failure is logged and does not replace the job outcome.

The operation sends one job per session. A later job cannot reach a replacement instance of that session.

### `AgentcoreConfig`

`AgentcoreConfig` is a frozen dataclass with keyword-only fields:

| Field | Required | Default | Meaning |
|---|---|---|---|
| `agent_runtime_arn` | Yes | None | ARN of the agent runtime. The default client uses the Region in this ARN. |
| `timeout` | Yes | None | Longest time to wait for the job result. It must be at least 1 second. It must fit the runtime's `maxLifetime`. |
| `qualifier` | No | `None`, the runtime's default endpoint | Endpoint qualifier, such as `DEFAULT`. The operation sends it to both API calls. |
| `heartbeat_timeout` | No | `None`, no heartbeat timeout | Longest time between heartbeats. It must be at least 1 second. Use 30 seconds or more. |
| `retry_strategy` | No | `default_agentcore_retry_strategy` | Retry strategy for the request and stop steps. The default allows 5 attempts. |
| `client` | No | One boto3 `bedrock-agentcore` client per Region | Client for the AgentCore data plane API. The default has a 5-second connect timeout, a 60-second read timeout, and 3 attempts in botocore's standard retry mode. A client that you pass keeps its own settings. |

The job document also carries the function's Region, so the agent can call the callback APIs there. The operation reads it from the durable execution ARN, or from `AWS_REGION`. When neither has a Region, the call raises `ValidationError` before any durable operation starts.

### Delivery and retries

The request and stop steps retry in two tiers:

1. The boto3 client retries short service failures inside one step attempt.
2. When those retries give up, the step retry strategy retries the step in a later invocation.

`default_agentcore_retry_strategy` allows 5 attempts, with a delay of 2 to the power of the attempt number in seconds, at most 60 seconds. It retries these errors:

- A service error whose code is `ThrottlingException`, `InternalServerException`, `RetryableConflictException`, `RequestTimeout`, `RequestTimeoutException`, or `PriorRequestNotComplete`.
- A service error with HTTP status 429, or 500 and above.
- A connection failure or a timeout, including botocore's connection and HTTP client errors.
- `MicrovmEndpointUnavailableError`, which the step raises when the invocation has too little time left. A custom strategy imports it from `aws_durable_execution_sdk_python_extensions.compute.microvm`.

Every other error fails the step at once. `retry_strategy` replaces the default.

Both API calls stop 10 seconds before the Lambda invocation times out. A later attempt runs in a new invocation. Each call needs at least 11 seconds left in the invocation when its step starts. Earlier work in the same invocation uses part of the function timeout. So set the function timeout to 11 seconds plus the time of the work before the request and stop steps. With less time left, the step makes no call and fails with a retryable error whose message asks for a longer function timeout.

`InvokeAgentRuntime` has no idempotency token. A retried request step can deliver the same job again. The worker remembers the last 1,000 callback IDs in its process, so it does not run a repeated job. It forgets the oldest ID when a newer job arrives after that. A new process does not know any earlier IDs. So a repeated delivery can run the job again after at least 1,000 newer jobs, or after the worker or runtime instance is replaced. So make job side effects safe to repeat.

The agent must answer `{"accepted": true}` at once and run the job in the background. Any other answer raises `AgentcoreNotAcceptedError` in the request step. Only a step `retry_strategy` sees it, and a custom strategy imports it from `compute.agentcore`. It is not an `AgentcoreError`. The default strategy does not retry it, so the caller gets `AgentcoreDeliveryError`. The step reads at most 64 KiB of the answer.

### Heartbeat and instance lifetime

The job timeout covers the whole wait for the result. The heartbeat timeout ends the job earlier when the worker stops reporting. The first heartbeat period starts when the callback is created, before delivery. So it must cover the request step with its retries and a cold session start. A cold start took 1.4 to 3.1 seconds in a live test. Use 30 seconds or more.

Three AgentCore terms affect an operation:

- **Agent runtime:** the deployed agent. Its settings include the idle timeout (`idleRuntimeSessionTimeout`) and `maxLifetime`.
- **Session:** the work under one runtime session ID. It stays valid until the durable function stops it or the agent runtime is deleted.
- **Instance:** the microVM that runs a session at one time. The idle timeout and `maxLifetime` end the instance, not the session.

The next request with the same session ID after an instance ends gets a new instance. The new instance has no memory or files from the old one. For `agentcore`, this cannot affect a later job because the operation uses one session for one job. The worker answers `/ping` with `HealthyBusy` while the job runs. A live run kept a session through a 180-second job with an idle timeout of 60 seconds. So the idle timeout does not end a running job. A job that runs when its instance reaches `maxLifetime` fails at its heartbeat timeout or its job timeout.

`maxLifetime` is at most 8 hours for a microVM runtime and up to 14 days on Instances. The operation cannot read it. It checks only that `timeout` is at least 1 second. Set `timeout` to fit the runtime's configured `maxLifetime`.

## `agentcore_session`: run several jobs in one session

`agentcore_session` creates one runtime session ID and calls your handler. The handler sends jobs with `session.invoke`. Every job goes to the same session. The operation stops the session when the handler returns or raises, and returns the handler's value.

A durable wait in the handler does not stop the session. The SDK suspends the invocation during a wait, and the session continues in the next invocation. Two SDK errors also skip the stop:

- A retryable `InvocationError` makes Lambda retry the invocation. The handler runs again and reaches the same session.
- An `ExecutionError` fails the execution without a retry. The session is not stopped, so its instance ends at the runtime's idle timeout.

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
    timeout=Duration.from_minutes(15),
    heartbeat_timeout=Duration.from_seconds(30),
)


def pipeline(session: AgentcoreSession, ctx: DurableContext) -> Any:
    build = session.invoke(ctx, "build", job_input={"repo": "org/app"}, options=JOB)
    ctx.wait(Duration.from_minutes(5), name="pause")
    tests = session.invoke(ctx, "test", job_input={"build": build}, options=JOB)
    return {"build": build, "tests": tests, "session_id": session.runtime_session_id}


@durable_execution
def handler(event: dict, context: DurableContext) -> Any:
    return agentcore_session(context, "pipeline", config=SESSION, handler=pipeline)
```

The session has no timeout of its own. Each job has its own `timeout` and `heartbeat_timeout`. The handler's return value is checkpointed, so it must be JSON-serializable.

Pass `session.invoke` the context that the call runs in: the handler's `ctx`, or a nested context such as a `map` item's context. `session.invoke` raises `TypeError` when it receives the context that `agentcore_session` was called with. A job created there would land outside the session's child context, and the next replay would fail.

### `AgentcoreSessionConfig` and `AgentcoreInvokeOptions`

`agentcore_session` takes `AgentcoreSessionConfig`:

| Field | Required | Default | Meaning |
|---|---|---|---|
| `agent_runtime_arn` | Yes | None | ARN of the agent runtime. |
| `qualifier` | No | `None`, the runtime's default endpoint | Endpoint qualifier. |
| `retry_strategy` | No | `default_agentcore_retry_strategy` | Retry strategy for job request steps and the stop step. |
| `client` | No | One client per Region, as for `AgentcoreConfig` | Client for the AgentCore data plane API. |

Each `session.invoke(context, name, *, job_input, options)` takes `AgentcoreInvokeOptions`:

| Field | Required | Default | Meaning |
|---|---|---|---|
| `timeout` | Yes | None | Longest time to wait for this job's result. It must be at least 1 second. |
| `heartbeat_timeout` | No | `None`, no heartbeat timeout | Longest time between heartbeats for this job. It must be at least 1 second. Use 30 seconds or more. |

The session handle also exposes `runtime_session_id`, the ID that all of its jobs use.

### What `agentcore_session` does

```text
pipeline                  Context (AgentcoreSession)
├── pipeline.session      Step (AgentcoreSessionId): generates and checkpoints a UUID
├── build                 Context (AgentcoreSessionJob)
│   ├── build.callback    Callback (AgentcoreCallback)
│   └── build.request     Step (AgentcoreRequest): InvokeAgentRuntime
├── pause                 Wait
├── test                  Context (AgentcoreSessionJob)
│   ├── test.callback     Callback (AgentcoreCallback)
│   └── test.request      Step (AgentcoreRequest): InvokeAgentRuntime
└── pipeline.stop         Step (AgentcoreStop): StopRuntimeSession
```

`session.invoke` creates the same callback and request shape as `agentcore`, without a session ID step and a stop step. The session owns those operations. A stop failure is logged and does not replace the handler's outcome.

A failed `session.invoke` raises in the handler and does not stop the session. The handler can catch the error and send another job. An error that leaves the handler ends the session:

- An AgentCore error that the handler raises itself, such as from `session.invoke` called with the handler's context, reaches the caller with its own class.
- An AgentCore error that crosses a child context that the handler created, such as a `map` item, reaches the caller as `ChildContextError`. It keeps its message but not its class.
- Any other error from the handler reaches the caller as `ChildContextError`.

### State between jobs

Jobs with the same runtime session ID reach the same instance while that instance lives. They can share memory and files, such as a module-level cache. This state ends when the instance ends:

- The runtime's idle timeout passes while no job runs.
- The runtime's `maxLifetime` ends.
- The durable function stops the session.
- The agent runtime is deleted.

The next job with the same session ID then gets a new instance without the earlier memory or files. Set the runtime's idle timeout longer than every wait between jobs. The `pause` wait above runs with no job, so the idle timeout counts during it. The durable function cannot change the runtime's idle timeout.

Parallel `session.invoke` calls reach the same instance at the same time. The worker starts each job as it arrives. Keep shared state safe for parallel jobs, or send jobs one at a time.

## Operation subtypes

`AgentcoreOperationSubType`, a `StrEnum` exported from `compute.agentcore`, records the operation kind in execution history. The values match the JavaScript SDK:

| Member | Value | Operation |
|---|---|---|
| `AGENTCORE` | `Agentcore` | Child context of `agentcore`. |
| `SESSION` | `AgentcoreSession` | Child context of `agentcore_session`. |
| `SESSION_JOB` | `AgentcoreSessionJob` | Child context of one `session.invoke`. |
| `SESSION_ID` | `AgentcoreSessionId` | Step that generates and checkpoints the runtime session ID. |
| `CALLBACK` | `AgentcoreCallback` | Callback that waits for a job result. |
| `REQUEST` | `AgentcoreRequest` | Step that calls `InvokeAgentRuntime`. |
| `STOP` | `AgentcoreStop` | Step that calls `StopRuntimeSession`. |

Replay compares each subtype with the checkpoint. These values are fixed.

## Errors

Every AgentCore job failure is an `AgentcoreError`, which extends `ComputeError`. Catch `ComputeError` for any compute type, `AgentcoreError` for every AgentCore failure, or a subclass for one kind.

```text
DurableOperationError            (core SDK)
└── ComputeError                  (any compute type)
    └── AgentcoreError
        ├── AgentcoreDeliveryError
        ├── AgentcoreJobFailedError
        └── AgentcoreTimeoutError
```

| Error | When |
|---|---|
| `AgentcoreDeliveryError` | `InvokeAgentRuntime` failed after all retries, or the agent did not answer `{"accepted": true}`. |
| `AgentcoreJobFailedError` | The agent reported a failure through `SendDurableExecutionCallbackFailure`, or sent a result that is not valid JSON. The message includes the job's error type when that type is not `Error`. |
| `AgentcoreTimeoutError` | No result arrived within `timeout`, or no heartbeat arrived within `heartbeat_timeout`. A job whose instance stopped during the job ends this way. |

```python
from aws_durable_execution_sdk_python_extensions.compute.agentcore import (
    AgentcoreError,
    AgentcoreJobFailedError,
    AgentcoreTimeoutError,
)

try:
    review = agentcore(context, "review", job_input=job_input, config=AGENT)
except AgentcoreJobFailedError:
    ...  # The handler in the agent failed.
except AgentcoreTimeoutError:
    ...  # The job or its heartbeat timed out.
except AgentcoreError:
    ...  # Delivery failed.
```

The error classes are restored from checkpoints on replay. An `agentcore` call inside your own child context, or inside a `map` or `parallel` item, reaches the code around that context as the SDK's `ChildContextError`. Its `__cause__` is the AgentCore error, so check `isinstance(error.__cause__, AgentcoreTimeoutError)` there.

These errors are raised before any durable operation starts:

- For `agentcore`: `ValidationError` for an empty name, a timeout or heartbeat timeout under 1 second, or no Region; `TypeError` for an input that is not JSON-serializable; `ValueError` for an input over `MAX_JOB_INPUT_BYTES`.
- For `agentcore_session`: `ValidationError` for an empty name. The session checks nothing else before it starts. Each `session.invoke` checks its own name, timeouts, input, and Region, and raises inside the handler before its job's durable operations start. A call with the context and the name swapped raises `ValidationError`, because the name check runs first. Any other first argument that is not a durable context, as in `session.invoke("build", "build", ...)`, raises `AttributeError`.

The operation does not check `agent_runtime_arn` or `qualifier`. boto3 and the service reject a value that is not valid. The request step then fails, and the operation raises `AgentcoreDeliveryError`.

## Inputs, results, and limits

- Job input must be JSON-serializable and the same on every replay. The agent receives what `json.dumps` writes: a tuple arrives as a list, and a dict key that is not a string arrives as a string.
- The JSON form of a job input can have at most `MAX_JOB_INPUT_BYTES` UTF-8 bytes: 6,283,264 bytes, 6 MiB minus 8 KiB. The worker accepts a job body of at most 6 MiB. Pass larger data by reference, for example as an S3 key.
- `timeout` and `heartbeat_timeout` must be at least 1 second.
- `timeout` must fit the agent runtime's `maxLifetime`.
- The agent's result must be JSON-serializable and fit the durable callback checkpoint limit.
- The session handler's return value must be JSON-serializable and fit the child context checkpoint limit.
- At least 11 seconds must be left in the invocation when each request or stop step starts.
- The worker accepts a job only when its document matches the AgentCore worker contract. See the [compute worker documentation](../../aws-durable-execution-sdk-python-compute-worker/README.md#run-a-job-in-agentcore-runtime).

## Permissions

The durable function's execution role needs:

- `bedrock-agentcore:InvokeAgentRuntime`
- `bedrock-agentcore:StopRuntimeSession`

Grant both actions on the agent runtime ARN and on `<runtime ARN>/runtime-endpoint/*`. Without the endpoint resource, the service denies both calls on `<runtime ARN>/runtime-endpoint/DEFAULT`. To allow one endpoint only, name the endpoint of `qualifier` instead of `*`.

The agent runtime's execution role needs these actions on the durable function ARN (`arn:aws:lambda:<region>:<account>:function:<name>:*`):

- `lambda:SendDurableExecutionCallbackSuccess`
- `lambda:SendDurableExecutionCallbackFailure`
- `lambda:SendDurableExecutionCallbackHeartbeat`

A missing `StopRuntimeSession` permission does not fail the operation. The operation logs an error, and the session's instance ends at the runtime's idle timeout or `maxLifetime`. Alarm on this log line when prompt termination matters.

## Best practices

1. Set `heartbeat_timeout` on every job. Use at least 30 seconds so it covers request retries and a cold session start.
2. Leave at least 11 seconds in the invocation when each request or stop step starts. Set the function timeout to 11 seconds plus the time of the work before those steps. On a compute other than Lambda, or in a test, the steps read the time left from `context.lambda_context`, as the [MicroVM function timeout rules](microvm.md#function-timeout) describe.
3. Set each job's `timeout` within the runtime's `maxLifetime`.
4. Invoke the durable function through a published version or an alias, not `$LATEST`. Every replay then uses the same code and environment.
5. Keep job input and handler results JSON-serializable and the same on every replay.
6. Make job side effects safe to repeat. `InvokeAgentRuntime` has no idempotency token, and a worker remembers only its last 1,000 callback IDs in its own process.
7. For `agentcore_session`, set the runtime's idle timeout longer than every wait between jobs. Otherwise the next job gets a new instance without the earlier state.
8. Keep shared state safe for parallel jobs, or send jobs one at a time.
9. Pass the context that each call runs in, not an outer context.
10. Keep the default retry strategy unless you need another policy. Grant `StopRuntimeSession` and monitor its failure log line.
11. Make sure the logger does not raise. The worker uses it to report job and callback failures.

## Examples

- [Run one job](../../aws-durable-execution-sdk-python-examples/src/agentcore/agentcore_run_job.py): `agentcore` with a timeout and heartbeat timeout.
- [Run several jobs in one session](../../aws-durable-execution-sdk-python-examples/src/agentcore/agentcore_session.py): `agentcore_session`, two `session.invoke` calls, and a durable wait.
- [The agent](../../aws-durable-execution-sdk-python-examples/agentcore-agent/app.py): the worker that the examples' agent runtime runs.
- [AgentCore worker](../../aws-durable-execution-sdk-python-compute-worker/README.md#run-a-job-in-agentcore-runtime): the HTTP contract, health checks, duplicate callback IDs, state, and handler rules.

Source: [`compute/agentcore`](../src/aws_durable_execution_sdk_python_extensions/compute/agentcore), with option documentation in [`config.py`](../src/aws_durable_execution_sdk_python_extensions/compute/agentcore/config.py).
