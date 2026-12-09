# MicroVM operations: reference

> **Experimental.** Every API in this module is experimental. It can change or be removed in any release.

This file describes in detail what `microvm` and `microvm_session` in `aws_durable_execution_sdk_python_extensions.compute.microvm` do. For a quick start, see the [MicroVM section of the package README](../README.md#microvm-quick-start).

## `microvm`: run a job in an AWS Lambda MicroVM

`microvm` launches a new [Lambda MicroVM](https://docs.aws.amazon.com/lambda/latest/dg/lambda-microvms-guide.html), delivers the job to it, waits for the job's result, and terminates the MicroVM. The function invocation ends while the MicroVM works, so no Lambda compute is billed during the wait.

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

The first argument is the context that the call runs in. Inside a child context or a `map` item, pass that context, so the operation's steps belong to it. `job_input` and `config` are keyword-only. A job can be a string, and so is the name. So positional arguments in the wrong order would pass validation and run the wrong job.

The code in the MicroVM receives the job and reports its result. The worker package [`aws-durable-execution-sdk-python-compute-worker`](../../aws-durable-execution-sdk-python-compute-worker) does this, and so does the JavaScript worker. The job document is the same in every SDK language.

### Which operation to use

- One job: use `microvm`.
- Several jobs that share one MicroVM's files and processes: use `microvm_session` (below).

### Configuration

The calls have these shapes. The arguments after `name` are keyword-only:

```text
microvm(context, name, *, job_input, config: MicrovmConfig)
microvm_session(context, name, *, config: MicrovmSessionConfig, handler)
vm.invoke(context, name, *, job_input, options: MicrovmInvokeOptions)
```

Every config class is a frozen dataclass with keyword-only fields.

#### Shared fields

`MicrovmBaseConfig` is the common part of `MicrovmConfig` and `MicrovmSessionConfig`:

| Field | Required | Default | Meaning |
|---|---|---|---|
| `image_identifier` | Yes | None | ARN or ID of the MicroVM image. The image must enable the `run` and `ready` hooks. |
| `execution_role_arn` | Yes | None | IAM role that the MicroVM assumes. It must be able to complete durable callbacks. |
| `image_version` | No | The latest active version | Image version to run. |
| `ingress_network_connectors` | No | `NO_INGRESS` for `run` hook delivery, `ALL_INGRESS` for HTTP delivery and sessions | Ingress network connector ARNs, as a tuple. An empty tuple sends no connector. Custom connectors must allow ingress for every job that can use HTTP delivery. |
| `egress_network_connectors` | No | `INTERNET_EGRESS` | Egress network connector ARNs, as a tuple. The MicroVM needs a route to the Lambda callback APIs. An empty tuple sends no connector. |
| `logging` | No | The service default | The `logging` member of `RunMicrovm`. |
| `retry_strategy` | No | `default_microvm_retry_strategy` | Retry strategy for launch, request, and terminate steps. The default allows 5 attempts. |
| `opener` | No | An opener that ignores proxy settings and follows no redirect | `urllib.request.OpenerDirector` for HTTP delivery. Pass one with a `ProxyHandler` when the MicroVM endpoint is reachable only through a proxy. |
| `client` | No | One boto3 `lambda-microvms` client per Region | Client for the Lambda MicroVMs API. The default has a 5-second connect timeout, a 30-second read timeout, and 3 attempts in botocore's standard retry mode. The Region comes from the durable execution ARN. |

#### `MicrovmConfig`

`microvm` takes the shared fields plus:

| Field | Required | Default | Meaning |
|---|---|---|---|
| `timeout` | Yes | None | Longest time to wait for the result, from 1 second to 8 hours. |
| `heartbeat_timeout` | No | `None`, no heartbeat timeout | Longest time between heartbeats. It must be at least 1 second. The first period starts before launch, so it must cover launch, retries, boot, and delivery. |
| `request` | No | `None`, automatic delivery | HTTP delivery settings. The operation selects `run` hook or HTTP delivery from the input size and `request.path`. |

`request` is a `MicrovmRequestConfig`:

| Field | Default | Meaning |
|---|---|---|
| `path` | `None`, which sends to `DEFAULT_MICROVM_JOB_PATH` | Route path. Setting it selects HTTP delivery for every input size. The path must start with `/` and have no `.` or `..` segment. |
| `port` | `None`, which uses `DEFAULT_MICROVM_PORT` (8080) | Port of the route in the MicroVM, from 1 to 65535. For `microvm`, it applies only to HTTP delivery. |
| `retry_window` | `None`, which means 60 seconds | How long the request step retries inside one attempt, from 1 second to 10 minutes. |

#### `MicrovmSessionConfig`

`microvm_session` takes the shared fields plus:

| Field | Required | Default | Meaning |
|---|---|---|---|
| `timeout` | Yes | None | Lifetime of the session's MicroVM, from 1 second to 8 hours. It does not limit the handler or its jobs. The service ends the MicroVM at this timeout plus 5 minutes, at most 8 hours. |
| `idle_policy` | No | `None` | The `idlePolicy` member of `RunMicrovm`. A session that suspends needs all three members and `"autoResumeEnabled": True`. |
| `auto_suspend_on_idle` | No | `False` | Whether the worker suspends the MicroVM after no job has run for `auto_suspend_idle_time`. |
| `auto_suspend_idle_time` | No | `None`, which means `DEFAULT_AUTO_SUSPEND_IDLE_SECONDS` (60 seconds), or the session `timeout` when shorter. A session whose `timeout` is under 10 seconds then does not suspend. | Idle time before the worker suspends. It must be at least 10 seconds and at most the session `timeout`. Set it only when `auto_suspend_on_idle` is `True`. |

#### `MicrovmInvokeOptions`

Each `vm.invoke` takes the `MicrovmRequestConfig` fields plus:

| Field | Required | Default | Meaning |
|---|---|---|---|
| `timeout` | Yes | None | Longest time to wait for this job, from 1 second to 8 hours. It starts before delivery and includes a resume. |
| `heartbeat_timeout` | No | `None`, no heartbeat timeout | Longest time between heartbeats for this job. It must be at least 1 second. Set it on every job. |
| `suspend_after` | No | `False` | Whether the durable function suspends the MicroVM after this job's result arrives. Use it only on the job before a long wait. |

The session handle also exposes `microvm_id`, the ID of the session's MicroVM.

### Examples

- [Run one job](../../aws-durable-execution-sdk-python-examples/src/microvm/microvm_run_job.py).
- [Run several jobs in one session](../../aws-durable-execution-sdk-python-examples/src/microvm/microvm_session.py).
- [Suspend when idle](../../aws-durable-execution-sdk-python-examples/src/microvm/microvm_session_suspend.py).
- [Suspend after one job and resume for a later job](../../aws-durable-execution-sdk-python-examples/src/microvm/microvm_session_suspend_after.py).
- [The MicroVM image](../../aws-durable-execution-sdk-python-examples/microvm-image/app.py) that the examples run.

### How the job reaches the MicroVM

The operation picks the delivery from the input size and the config:

1. A `microvm` job goes in the `RunMicrovm` request when its `run` hook payload fits in `MAX_RUN_HOOK_PAYLOAD_LENGTH` (4,096) Unicode code points and its config sets no `request.path`. The payload holds the input, the callback ID, and a few other fields. Lambda passes the payload to the worker's `run` lifecycle hook. The MicroVM gets the `NO_INGRESS` connector, so nothing can reach it.
2. Every other job goes over HTTP:
   - A `microvm` job whose `run` hook payload is over 4,096 code points.
   - A `microvm` job whose config sets `request.path`, whatever its size.
   - Every session job.

   The launch request carries no job, and a request step POSTs the job to the MicroVM's endpoint after it starts. The Python worker accepts a request body of at most 6 MiB. The MicroVM gets the `ALL_INGRESS` connector, and every request carries a short-lived auth token that the operation creates.

The worker package runs its `handler` for both deliveries. So the code in the MicroVM does not change with the input size.

The HTTP delivery waits inside the Lambda invocation until the MicroVM's endpoint accepts the job, usually one to two seconds. The `run` hook delivery adds no Lambda time for the boot.

An application that already serves HTTP routes can receive every job on its own route:

```python
import dataclasses

from aws_durable_execution_sdk_python_extensions.compute.microvm import MicrovmRequestConfig

config = dataclasses.replace(CONFIG, request=MicrovmRequestConfig(path="/clone-build"))
microvm(context, "build", job_input=job_input, config=config)
```

A `path` sends every job over HTTP, whatever its size. The route must answer with a 2xx status at once and run the job in the background. `port` names a port other than 8080. `retry_window` sets how long the request step retries inside one attempt, 60 seconds by default.

The same job can arrive again, also after it ended, so ignore a second request for a callback ID that you already ran. The worker package does this. A route served without it must do it itself. A job arrives again in these cases:

1. A request reaches the route, and its answer is lost.
2. The request step stops waiting for a request after at most 10 seconds, but the request keeps running in its thread and reaches the route. The next attempt sends the job again.
3. The invocation ends after the route accepted the job, and before the request step checkpointed its success. The step then runs again in the next invocation.

The path must be an RFC 3986 path without a `.` or `..` segment, and the operation sends it exactly as written. A dot segment is rejected also when the dot is written as `%2e`, because the JavaScript SDK's `fetch` resolves such a segment, and a proxy or server can too. So both SDKs accept the same paths. Percent-encode any other character, for example a space as `%20`. The workers match the raw request path, so register the same string as the worker's route. An invalid path raises `ValidationError` before any durable operation starts.

### What it does

The operation runs its durable operations in one child context named after the second argument:

1. `<name>.callback` creates a durable callback. The service generates the callback ID, and the SDK checkpoints it. So the ID is unique to this call and stays the same on replay.
2. `<name>.launch` calls `RunMicrovm`. The client token is the SHA-256 hex digest of the callback ID. So a retried or replayed launch returns the same MicroVM instead of starting a second one. With `run` hook delivery, the launch request contains the job. The step checkpoints plain JSON, `{"microvmId": "...", "endpoint": "...", "delivery": "http"}`, as the JavaScript operation does. The `endpoint` is present only for HTTP delivery. So a reader of the execution history finds the MicroVM ID there.
3. With HTTP delivery, `<name>.request` creates an auth token and POSTs the job.
4. The child context waits for the MicroVM to complete the callback.
5. `<name>.terminate` calls `TerminateMicrovm`. It runs after success, failure, and timeout alike, and after a failed delivery.

Replay follows the delivery that the launch checkpointed, not a new choice. A deploy between the launch and a replay can change the input or the config. The launch result comes from the checkpoint, so the job still goes the way the MicroVM was launched for.

A terminate failure does not fail the operation. The job's outcome is already recorded at that point. So the operation logs an error instead of raising. The MicroVM then keeps running, and is billed, until the platform ends it at its maximum duration: the operation timeout plus 5 minutes, at most 8 hours.

The terminate step runs only when the operation sees the job's outcome. In these cases it never does, and the MicroVM also runs until its maximum duration:

- A `map` or `parallel` completes early, for example with `min_successful`, while an item still waits for its MicroVM. The SDK never runs that item again.
- The execution fails, times out, or is stopped while the operation waits.
- A launch attempt that timed out or lost its connection can still have created a MicroVM. When the launch step still fails, the operation never learns that MicroVM's ID. So it cannot terminate that MicroVM.

### Errors

Every MicroVM failure is a `MicrovmError`, and every `MicrovmError` is a `ComputeError`. Catch `ComputeError` for a failure of any compute type, `MicrovmError` for every MicroVM failure, or a subclass for one kind:

```text
DurableOperationError            (core SDK)
└── ComputeError                  (any compute type)
    └── MicrovmError
        ├── MicrovmLaunchError
        ├── MicrovmDeliveryError
        │   └── MicrovmNotRunningError
        ├── MicrovmJobFailedError
        └── MicrovmTimeoutError
```

| Error | When |
|---|---|
| `MicrovmLaunchError` | `RunMicrovm` failed after all retries, or the launch request was not valid, for example with an empty `image_identifier` or `execution_role_arn`. A MicroVM can still run the job. The list below the table says when. |
| `MicrovmDeliveryError` | HTTP delivery failed after all retries, or the route answered a 4xx status such as 404, or a redirect, or GetMicrovm was denied (the message names the permission). A job after a suspend fails this way after its retries when the session's `idle_policy` does not set `autoResumeEnabled`. |
| `MicrovmNotRunningError` | A `MicrovmDeliveryError`: the MicroVM is terminating, terminated, or removed. It is not retried. Any job over HTTP, from `microvm` or a session, reports it after an HTTP 502 with `x-aws-proxy-error: MICROVM_CONNECT_FAILED` or a request without an answer: the request step then calls `GetMicrovm` after each such answer, at most once per 2 seconds. The endpoint of a terminated MicroVM answers that 502, measured in us-east-1. The message names the state, the `stateReason`, and the `GetMicrovm` request ID. Any job over HTTP also reports it when `CreateMicrovmAuthToken` reports the MicroVM removed. A job in the `run` hook has no request step, so a MicroVM that ends before the job runs fails it with `MicrovmTimeoutError`. See [The state check](#the-state-check). |
| `MicrovmJobFailedError` | The job handler in the MicroVM failed, or the MicroVM sent a result that is not valid JSON. The message includes the error type that the MicroVM reported when that type is not `Error`. |
| `MicrovmTimeoutError` | No result arrived within `timeout`, or no heartbeat within `heartbeat_timeout`. A MicroVM that crashed ends this way. |

After `MicrovmLaunchError`, the delivery decides whether a MicroVM runs the job:

1. With `run` hook delivery, the launch request contains the job. A launch attempt that timed out or lost its connection can still have created a MicroVM. That MicroVM then runs the job. So running the job again after this error can run it twice.
2. With HTTP delivery, the launch request contains no job. The request step starts only after a successful launch. So when you invoke through a version or an alias, no MicroVM runs the job after an HTTP launch fails.

```python
from aws_durable_execution_sdk_python_extensions.compute.microvm import (
    MicrovmError,
    MicrovmTimeoutError,
)

try:
    result = microvm(context, "build", job_input=job_input, config=CONFIG)
except MicrovmTimeoutError:
    ...  # The MicroVM crashed, or took too long.
except MicrovmError:
    ...  # Any other MicroVM failure.
```

The class is the same on the first run and on every replay, so code that branches on it stays deterministic. A `microvm` call inside your own child context, or inside a `map` or `parallel` item, reaches the code around that context as the SDK's `ChildContextError`. Its `__cause__` is the MicroVM error, so check `isinstance(error.__cause__, MicrovmTimeoutError)` there. The operation raises three errors before any durable operation starts. An invalid name or config raises the SDK's `ValidationError`. An input that is not JSON-serializable raises `TypeError`. An input over `MAX_JOB_INPUT_BYTES` raises `ValueError`. `Duration` raises the same `ValidationError` for a negative value. The operation does not check `image_identifier` and `execution_role_arn` before it starts. boto3 checks them against the API model before it sends `RunMicrovm`, and the service checks them again. So an invalid value fails the launch step at once with `MicrovmLaunchError`, after the callback step.

A failed AWS call keeps its request ID in the error message, in the form `<Operation> request ID: <id>.`, for example `RunMicrovm request ID: <id>.`. A support case can quote it. This applies to `RunMicrovm`, `GetMicrovm`, `CreateMicrovmAuthToken`, and `TerminateMicrovm`. The SDK checkpoints the message of a failed step, and not its `__cause__`. So the request ID is in the message, the handler sees it on the first run and on replay, and the execution history keeps it. A failed `TerminateMicrovm` call does not fail the operation. So a `TerminateMicrovm` request ID appears only in the terminate log entry and in the terminate step record. A message has no request ID when the answer carries none, for example after a connection failure. A message also has no request ID when the error is not the answer of the Lambda MicroVMs call. For example, a `client` with role-assuming credentials calls STS `AssumeRole` inside each call, and an STS error carries the request ID of STS. The operation recognizes such an error by its `operation_name`. The step raises a copy of the botocore error, of the same class, with the same `response`, and with the request ID in its message. So `default_microvm_retry_strategy` decides as before. A custom `retry_strategy` receives the error that botocore raised, without the request ID. So a strategy that matches the message, such as `create_retry_strategy(RetryStrategyConfig(retryable_errors=[...]))`, decides on the message of the service. A `ResourceNotFoundException` from `GetMicrovm` or `CreateMicrovmAuthToken` is the exception. It means that the MicroVM no longer exists. So the operation raises `MicrovmStateError` instead, and the strategy receives that error. A custom strategy imports it from `aws_durable_execution_sdk_python_extensions.compute.microvm.lifecycle`. Its `__cause__` is the botocore error. An error that the operation creates itself, such as `MicrovmStateError` or "RunMicrovm returned no microvmId", has the request ID in its message when the strategy receives it. A custom client can raise one error object for several calls. Each step message then names only its own call, and the object keeps its message.

When the error escapes the handler, the execution's error type is the class's fully-qualified name, such as `aws_durable_execution_sdk_python_extensions.compute.microvm.errors.MicrovmJobFailedError`. The SDK uses that name to rebuild the class on replay. The JavaScript operation reports the short name, `MicrovmJobFailedError`. So a rule that matches the error type of both SDKs, such as a Step Functions `Catch` or a metric filter, must match both forms. For example, match on the suffix.

### Retries in two tiers

A step retry costs one durable operation and one more Lambda invocation. Most failures here are short, so the steps retry in two tiers:

1. **Inside one step attempt.** The boto3 client retries throttling and server errors of `RunMicrovm`, `CreateMicrovmAuthToken`, and `TerminateMicrovm`. The request step retries the POST itself: connection errors, timeouts, 429, and 5xx, with a delay from 250 milliseconds to 4 seconds. It retries one 401 or 403 with a new auth token. The endpoint answers this way until the MicroVM's `run` hook returns. This tier ends after `retry_window`, or 10 seconds before the invocation times out, whichever comes first.
2. **The step retry strategy.** When the first tier gives up, the step retries after a longer delay, outside the invocation. `default_microvm_retry_strategy` is the default, unless the config sets `retry_strategy`. It retries for at most 5 attempts, with a delay of 2, 4, 8, and 16 seconds. It retries these errors:

- A service error whose code is `ThrottlingException`, `TooManyRequestsException`, `InternalServerException`, `ServiceException`, `ServiceUnavailableException`, `ConflictException` (another transition of the same MicroVM is in progress), `RequestTimeout`, `RequestTimeoutException`, or `PriorRequestNotComplete`.
- A service error with HTTP status 429, or 500 and above, except `InsufficientCapacityException`.
- A connection failure or a timeout, including botocore's connection and HTTP client errors.
- `MicrovmEndpointUnavailableError` and `MicrovmRequestUnauthorizedError` from the request step.

Every other error, such as `ValidationException`, `AccessDeniedException`, or `InsufficientCapacityException`, fails the step at once.

A route that answers another 4xx status fails the operation without a retry, with `MicrovmDeliveryError`. So does a redirect, 3xx. The operation does not follow redirects. The execution history stores the error message. A query in the `Location` can hold a secret. So the message names the path, and the status of a 3xx answer. It omits the `Location`, and the URL that a followed redirect reached. Set the path that the route serves, for example with its trailing slash. The JavaScript operation also fails every 3xx at once, with `MicrovmDeliveryError`.

Inside the request step, a custom `retry_strategy` sees these errors. When the step fails, the caller gets `MicrovmDeliveryError` or `MicrovmNotRunningError`.

| Error | Import from | When | Default strategy |
|---|---|---|---|
| `MicrovmRequestRejectedError` | `compute.microvm` | The route answered a 4xx status other than 401, 403, or 429, or a redirect. | Not retried |
| `MicrovmRequestUnauthorizedError` | `compute.microvm` | The route answered 401 or 403 after a new auth token. | Retried |
| `MicrovmEndpointUnavailableError` | `compute.microvm` | The first retry tier ended without an accepted request, or the invocation had too little time left. | Retried |
| `MicrovmStateError` | `compute.microvm.lifecycle` | The MicroVM is terminating, terminated, or removed. See [The state check](#the-state-check). | Not retried |
| `MicrovmPermissionDeniedError` | `compute.microvm.lifecycle` | `GetMicrovm` was denied in the state check. The message names the permission. | Not retried |

The POST ignores the proxy settings in the environment, as the JavaScript SDK's `fetch` does. boto3 reads `HTTPS_PROXY`. So in a network that reaches the MicroVM endpoint only through a proxy, the launch succeeds and every POST fails. Pass an `opener` in the config for that network, for example `urllib.request.build_opener(urllib.request.ProxyHandler({"https": "http://proxy.internal:3128"}))`. When an opener follows a redirect, the delivery still fails at once with `MicrovmDeliveryError`. The followed request carries no auth token, because the operation adds its headers as unredirected headers.

The 10-second reserve keeps time for the step to record its failure. A Lambda timeout during a step attempt records no outcome for the attempt. So every call of the first tier must end before the reserve. boto3 cannot cancel a call, so a `CreateMicrovmAuthToken` call runs in a separate thread, and the step stops waiting for it at the reserve. Each POST runs in a separate thread too, and the step waits for it at most 10 seconds, or until the reserve. A socket timeout alone would not bound it, because each byte received starts the socket timeout again.

### Defaults and limits

- `timeout` must be between 1 second and 8 hours, because a MicroVM lives at most 8 hours (`MAX_MICROVM_DURATION_SECONDS`, 28,800). The MicroVM's `maximumDurationInSeconds` is `timeout` plus 5 minutes, at most 8 hours. So a timeout above 7 hours 55 minutes leaves the MicroVM less than 5 minutes beyond the callback's timeout.
- `job_input` is sent as JSON. So the MicroVM receives what `json.dumps` writes: a tuple arrives as a list, and a dict key that is not a string arrives as a string.
- The worker accepts a job request body of at most 6 MiB. The body holds the JSON of `job_input` and a few job fields. The job fields take less than 3 KiB. So `job_input` can be at most `MAX_JOB_INPUT_BYTES`, 6 MiB minus 8 KiB, as UTF-8 JSON. A larger input raises `ValueError` from `microvm` or `vm.invoke` before any durable operation starts.
- The MicroVM gets the `INTERNET_EGRESS` connector, because it needs egress to reach the Lambda callback APIs. For ingress, it gets `NO_INGRESS` with `run` hook delivery and `ALL_INGRESS` with HTTP delivery. If you set `ingress_network_connectors`, allow ingress for every job that goes over HTTP. A `microvm` job goes over HTTP when its `run` hook payload is over 4,096 code points, or when its config sets `request.path`. Every session job goes over HTTP. An empty tuple sends no connector.
- `heartbeat_timeout` starts when the callback is created, before the launch. The worker sends its first heartbeat when the job arrives. So the first period must cover the launch, the boot, and, for HTTP delivery, the request step, each with its retries. A throttled launch can take several minutes, and the request step retries for up to `retry_window` in each attempt. With a shorter heartbeat timeout, the operation fails with `MicrovmTimeoutError` before the MicroVM sends its first heartbeat.
- The request step needs at least 11 seconds left in the invocation when it starts. It keeps a 10-second reserve before the invocation times out, and it starts a call only with at least 1 second left before the reserve. The launch step can run earlier in the same invocation, so the function timeout must cover it too. A function timeout of `retry_window` plus 11 seconds, 71 seconds by default, leaves the first retry tier about its whole window. With less than 11 seconds left, every attempt fails with `MicrovmEndpointUnavailableError`, and the message of the final `MicrovmDeliveryError` names the function timeout. The Lambda default timeout is 3 seconds. With it, `microvm` runs small jobs in the `run` hook and fails every job that goes over HTTP: a job too large for the hook, and a job with `request.path`.
- The Region comes from the durable execution ARN, or from `AWS_REGION`. When neither has a Region, the call raises `ValidationError` before any durable operation starts.
- `microvm` sets no idle policy. The idle policy counts only inbound endpoint traffic. A job receives none after its delivery, so an idle policy would suspend the MicroVM during the job. A session sets `idle_policy` only when you pass one.
- Without a `client`, the operation creates one `lambda-microvms` client per Region, on first use. It has a 5-second connect timeout, a 30-second read timeout, and 3 attempts in botocore's standard retry mode. So one launch or terminate attempt takes at most about 2 minutes. A call that runs past the function's timeout records no outcome for its step attempt, and the step runs again. The launch is idempotent through its client token, so it is repeated, not doubled.

### Permissions

The function's execution role needs:

- `lambda:RunMicrovm` and `lambda:TerminateMicrovm` on the MicroVM image. Without `lambda:TerminateMicrovm`, every operation still returns its result, but every MicroVM runs until its timeout plus 5 minutes, at most 8 hours. The only sign is an error in the function's log.
- `lambda:CreateMicrovmAuthToken`, for HTTP delivery. Grant it unless every input is small and no config sets a `path`.
- `lambda:PassNetworkConnector` on the connectors that the MicroVM uses. `RunMicrovm` authorizes each connector separately. With the defaults, that is `arn:aws:lambda:<region>:aws:network-connector:aws-network-connector:*`.
- `iam:PassRole` on the MicroVM execution role.
- `lambda:GetMicrovm`, for HTTP delivery, from `microvm` and from a session. A job over HTTP checks the MicroVM state after an HTTP 502 with `x-aws-proxy-error: MICROVM_CONNECT_FAILED` or a request without an answer. Without `lambda:GetMicrovm`, a job whose request gets that answer, or no answer, fails at once with `MicrovmDeliveryError`, and the message names `lambda:GetMicrovm`. A role without `lambda:GetMicrovm` fails a job whose request gets no answer, even when the MicroVM runs, for example a worker that takes more than 10 seconds to listen. See [The state check](#the-state-check).
- `lambda:SuspendMicrovm` on the MicroVM image, for a session job with `suspend_after`. The function calls it after the job. See [Suspending after a job](#suspending-after-a-job).

The function's role does not need `lambda:ResumeMicrovm`. The SDK does not resume a MicroVM. The service resumes it on the next request.

The MicroVM execution role (`execution_role_arn`) needs `lambda:SendDurableExecutionCallbackSuccess`, `lambda:SendDurableExecutionCallbackFailure`, and `lambda:SendDurableExecutionCallbackHeartbeat` on the function ARN (`arn:aws:lambda:<region>:<account>:function:<name>:*`). For a session with `auto_suspend_on_idle`, it also needs `lambda:SuspendMicrovm` on the MicroVM image. See [Suspending an idle MicroVM](#suspending-an-idle-microvm).

### The contract with the code in the MicroVM

[`aws-durable-execution-sdk-python-compute-worker`](../../aws-durable-execution-sdk-python-compute-worker) implements this contract. Use it, or implement the steps below yourself. The job documents are the same in every SDK language, so the JavaScript worker also works.

The image must enable the `run` lifecycle hook. The service then also requires the `ready` image hook. With `run` hook delivery, the `run` hook body carries a `runHookPayload` JSON string with `version`, `region`, and the `job`. With HTTP delivery, the job arrives as the body of a POST to `DEFAULT_MICROVM_JOB_PATH` (`/durable-execution/v1/job`), or to `request.path` when you set one. That body has the job fields at the top level, with `version`, `region`, and an optional `microvmId`. The worker reference describes both [job documents](../../aws-durable-execution-sdk-python-compute-worker/docs/worker.md#the-job-documents).

The code in the MicroVM must:

1. Return HTTP 200 from the `run` hook within the hook timeout, at most 60 seconds. A failed or timed-out `run` hook can send the MicroVM straight to `TERMINATING`.
2. Answer a job request with a 2xx status at once, and run the job in the background. Ignore a second request for a callback ID that it already ran.
3. Run a job request without waiting for the `run` hook. The endpoint can accept requests before Lambda sends the hook. So the job request body carries the MicroVM ID too.
4. Ignore fields that it does not know, in the job request and in the `run` hook payload.
5. Create its AWS clients after the `run` hook or the first job request arrives, not at image build. Lambda snapshots the running process at build time, and every MicroVM from the image shares that state.
6. When `heartbeatTimeoutSeconds` is set, call `SendDurableExecutionCallbackHeartbeat` more often than that interval, for example every third of it.
7. When the job ends, call `SendDurableExecutionCallbackSuccess` with a JSON result of at most 256 KB, or `SendDurableExecutionCallbackFailure` with an error.

## `microvm_session`: run several jobs in one MicroVM

`microvm_session` launches one MicroVM and runs a handler that sends jobs to it. The jobs share the MicroVM's files and processes. So a later job can use what an earlier job wrote. The MicroVM is terminated when the handler returns or raises.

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
        "clone-build",
        job_input={"repo": "org/app"},
        options=MicrovmInvokeOptions(
            path="/clone-build",
            timeout=Duration.from_minutes(15),
            heartbeat_timeout=Duration.from_minutes(2),
        ),
    )
    ctx.wait(Duration.from_minutes(5), name="cool-down")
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

The operation runs its durable operations in one child context named `name`:

```
pipeline                       child context
├── pipeline.session           step: generates the session ID
├── pipeline.launch            step: RunMicrovm
├── clone-build                child context, one per job
│   ├── clone-build.callback   callback
│   └── clone-build.request    step: POSTs the job
├── cool-down                  wait
├── test
│   ├── test.callback
│   └── test.request
└── pipeline.terminate         step: TerminateMicrovm
```

- The client token of the launch is the SHA-256 hex digest of the session ID. The session ID is random, and it is checkpointed. So a retried or replayed launch returns the same MicroVM.
- Every job goes over HTTP. The MicroVM gets the `ALL_INGRESS` connector. A job without a `path` goes to the worker's `handler`.
- The first job is sent right after the launch. The MicroVM endpoint refuses requests until the `run` hook returns, and the request step retries a refused request inside its attempt. So the session needs no separate readiness wait.
- `vm.invoke` takes the context that the call runs in, as `microvm` does. Inside a `map` or `parallel` item, pass the item's context. A job must be created inside the session's child context. A job created in the context that `microvm_session` was called with runs, and the next replay then fails the execution with `NonDeterministicExecutionError`. So `vm.invoke` raises `TypeError` for that context. The core SDK does not check other contexts outside the session.
- `config.timeout` bounds the MicroVM's lifetime: it ends at `timeout` plus 5 minutes, at most 8 hours. Each job waits for its own `timeout`. So set a `heartbeat_timeout` on every job. A job still running when the MicroVM ends then fails at its heartbeat timeout.

A failed `vm.invoke` raises its MicroVM error inside the handler. The handler can catch it and send another job to the same MicroVM. An error that leaves the handler ends the session:

1. A MicroVM error that the handler raises itself reaches the caller with its own class, such as `MicrovmJobFailedError`.
2. Any other error reaches the caller as the SDK's `ChildContextError`, as from `run_in_child_context`. This includes a MicroVM error that leaves a child context that the handler created: that child context records `ChildContextError` as its error type. The caller then gets the MicroVM error's message, but not its class. Inside the handler, the `ChildContextError` of that child context has the MicroVM error as its `__cause__`. An SDK error that leaves the handler, such as the `StepError` of a failed step, also reaches the caller as `ChildContextError`, with the SDK error as its `__cause__`. This rule matches `run_in_child_context`. The JavaScript operation differs here: it passes an SDK error to the caller with its own class.

An invalid job raises `ValidationError`, `TypeError`, or `ValueError` from `vm.invoke`, before the job's durable operations start. The handler can catch it too. A call without the context, `vm.invoke("build", job_input=..., options=...)`, raises Python's `TypeError`. A first argument that is not a durable context, as in `vm.invoke("build", "build", ...)`, raises `AttributeError`.

The handler's return value is checkpointed as the session's result. So it must be serializable by the SDK, and it counts toward the checkpoint size limit.

### Suspending an idle MicroVM

A running MicroVM pays compute charges. A suspended MicroVM pays only for snapshot storage, and it keeps its memory and files. A session can suspend its MicroVM between jobs in two ways:

1. `auto_suspend_on_idle=True` asks the worker in the MicroVM to suspend its own MicroVM when no job has run for `auto_suspend_idle_time`. The default idle time is 60 seconds, or the session `timeout` if that is shorter. The idle time must be at least 10 seconds. So a session whose `timeout` is under 10 seconds does not suspend by default, even with `auto_suspend_on_idle=True`.
2. `suspend_after=True` on a job makes the durable function suspend the MicroVM after that job. See [Suspending after a job](#suspending-after-a-job).

To suspend a MicroVM, set `idle_policy` with `"autoResumeEnabled": True`. The SDK does not resume a MicroVM; the service resumes it on the next request:

```python
config = MicrovmSessionConfig(
    image_identifier=IMAGE,
    execution_role_arn=ROLE,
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

- Set `maxIdleDurationSeconds` above `maximumDurationInSeconds` (the session `timeout` plus 5 minutes). The idle timer counts only inbound requests, so a shorter value suspends a running job.
- Without `autoResumeEnabled`, a job after a suspend fails after its retries with `MicrovmDeliveryError`. With the default retry strategy, that takes about 6 minutes.
- Set `suspendedDurationSeconds` to the session `timeout` or more. What happens to a job when that time ends is not verified.
- A job that arrives more than about 5 seconds after a suspend takes about 1 s longer. A job sent right after a suspend can take up to about 10 seconds, as in the next list.
- The idle policy needs all three fields, and `maxIdleDurationSeconds` must be at least 60. `RunMicrovm` rejects any other policy, and the launch fails with `MicrovmLaunchError`. The session does not check the policy itself.

A job reaches a suspended MicroVM this way:

1. For about 5 seconds after a suspend, the endpoint answers a request with HTTP 502 and `x-aws-proxy-error: MICROVM_CONNECT_FAILED`. That request does not resume the MicroVM. The request step retries it, after 250 milliseconds at first, doubling up to 4 seconds. Its 5th retry starts 7.75 seconds after the first request, so the retries reach past that window. With a `retry_window` under about 9 seconds, the step retry strategy covers the rest of that window, at the cost of one or two more step attempts. A job sent right after a suspend can take up to about 10 seconds.
2. After that window, a request resumes the MicroVM. The endpoint holds the request for about 750 milliseconds, and then the worker answers it.
3. After each 502 with `MICROVM_CONNECT_FAILED`, the request step checks the state, at most once per 2 seconds. A `SUSPENDING` or `SUSPENDED` MicroVM keeps the job retrying. See [The state check](#the-state-check).
4. A request that arrives while the MicroVM suspends can get no answer. That request reaches the worker after the next resume. The worker ignores a second request for a callback ID that runs or recently ended. So the job runs once.

The worker reads its idle time once, from the run hook payload of the launch. `RunMicrovm` sets the idle policy once, at the launch. So a deploy that changes `auto_suspend_on_idle` or `idle_policy` does not change what a running MicroVM does.

An earlier release resumed a suspended MicroVM itself, and recorded `resumeBeforeDelivery` in the launch checkpoint. An execution in flight that launched with that release replays its launch checkpoint with `resumeBeforeDelivery: true`. This release ignores the field. So the next job of that execution no longer resumes the MicroVM. That job works only if the MicroVM was launched with `autoResumeEnabled: True`. A session that suspended its MicroVM with `suspend_after` and has no `idle_policy` is affected too: its next job after the suspend no longer resumes the MicroVM and fails after its retries with `MicrovmDeliveryError`.

A MicroVM lives at most its `timeout` plus 5 minutes, and never longer than 8 hours. Every job over HTTP, of a session or of `microvm`, reports a MicroVM that ended:

- A terminated MicroVM's endpoint answers HTTP 502 with `x-aws-proxy-error: MICROVM_CONNECT_FAILED`, measured in us-east-1. After that answer, [the state check](#the-state-check) reports the state, and the job fails with `MicrovmNotRunningError`, a subclass of `MicrovmDeliveryError`, after one request. A retry finds the same state, so the job is not retried. The message ends with the request ID of the call that reported the state, for example `GetMicrovm request ID: <id>.`.
- Every session, and every `microvm` job over HTTP, calls `CreateMicrovmAuthToken` before the first request, and again after a 401 or 403. The API model lists `ResourceNotFoundException` for that call. That answer fails the job at once with `MicrovmNotRunningError`, whose message ends with `CreateMicrovmAuthToken request ID: <id>.`. For a terminated MicroVM whose record still exists, the call issues a token, measured in us-east-1. The live service's answer for a removed MicroVM is not verified.

Suspending is off by default, because it needs more settings and changes what the MicroVM does between jobs:

- `idle_policy` must set `autoResumeEnabled: True`, as above.
- With `auto_suspend_on_idle`, the MicroVM's role needs `lambda:SuspendMicrovm` on the image. That permission lets code in any MicroVM of the image suspend any other. So use one image per trust boundary.
- Background processes that an earlier job started stop while the MicroVM is suspended. The worker counts only its running jobs.

The worker must support `auto_suspend_on_idle`. The JavaScript worker [`@aws/durable-execution-sdk-js-compute-worker`](https://github.com/aws/aws-durable-execution-sdk-js/tree/main/packages/aws-durable-execution-sdk-js-compute-worker) and the Python worker [`aws-durable-execution-sdk-python-compute-worker`](../../aws-durable-execution-sdk-python-compute-worker) both do. Enable the `suspend` and `resume` hooks in the image. The worker then refuses jobs while the MicroVM freezes, and accepts them again as soon as it resumes. Without the `resume` hook, the first job after a resume can wait a little over 30 seconds, until the worker's refusal ends and the request step delivers again.

### Suspending after a job

`MicrovmInvokeOptions(suspend_after=True)` makes the durable function suspend the MicroVM after this job. It is an option of one job, not of the session. `MicrovmConfig` has no `suspend_after` field, because `microvm` terminates its MicroVM after its one job. Only `vm.invoke` takes it. A `MicrovmInvokeOptions` with `suspend_after=True` passed as `MicrovmConfig.request` raises `ValidationError`. A value that is not a `bool` raises `ValidationError` too, before the job's durable operations start.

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
approval = ctx.create_callback(name="approval").result()  # a long wait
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

What happens:

1. The session calls `SuspendMicrovm` with the session's MicroVM ID when the job's callback result arrives, whether the job succeeded or failed. The call runs inside the job's child context, before the child context returns. A wait for the callback does not suspend the MicroVM.
2. It adds no step and no checkpoint. The child context's own completion checkpoint covers it. On replay, a completed child context does not run again, so the session sends no second suspend.
3. A failed `SuspendMicrovm` call logs a warning and does not fail the job. The MicroVM then keeps running until the idle suspend or the end of the session.
4. The job request carries no field for it, and the worker does nothing for it. The worker needs no change, and the MicroVM's role needs no suspend permission.
5. The next job's first request gets HTTP 502, and the service resumes the MicroVM on a later request. So the session needs the `idle_policy` of [Suspending an idle MicroVM](#suspending-an-idle-microvm), with `autoResumeEnabled: True`.

The setting works with or without `auto_suspend_on_idle`. With both, the function suspends right after the job, and the worker's idle time applies after each resume.

The call is not a durable operation, so these rules are yours to follow. The session adds no guard for them:

1. Do not use it on a job that runs next to other jobs of the session (`map`, `parallel`). Those jobs freeze until a later request makes the service resume the MicroVM, and can hit their heartbeat timeout.
2. The suspend runs inside the job's child context, so it follows the child context replay rules. A result larger than the child context checkpoint limit makes the child context run again on replay, and each run suspends again.
3. A retry after the Lambda invocation fails can send the suspend again. The invocation can also end while the call runs, when other operations wait. The call is then sent again. Suspending a suspended MicroVM succeeds.
4. Adding or removing `suspend_after` changes what the session does on replay. Change it only through a new function version.

Use `suspend_after` only on the job before a long wait, such as a durable wait or a callback:

- Not on back-to-back jobs. Each suspend writes a snapshot, and each resume adds about 1 second before the next job, or up to about 10 seconds when the job is sent right after the suspend.
- Not on `map` items or other jobs that run at the same time. The suspend freezes the jobs that still run.
- Not on the last job. The session terminates the MicroVM after its handler returns, so the snapshot is wasted.

It needs:

1. The `resume` hook in the image. Without it, the worker refuses the next job with HTTP 503 for up to 30 seconds after the suspend.
2. A `heartbeat_timeout` on the next job of at least its `retry_window` plus 30 seconds. The heartbeat timeout starts before delivery, so it includes the resume and the refusal.
3. An `idle_policy` with `autoResumeEnabled: True`, as in [Suspending an idle MicroVM](#suspending-an-idle-microvm).
4. `lambda:SuspendMicrovm` on the image in the function's role. The MicroVM's role needs `lambda:SuspendMicrovm` only for `auto_suspend_on_idle`.

The suspend runs after a job timeout or a heartbeat timeout too, so a job that still runs in the MicroVM is frozen, not stopped.

The call ends at the invocation reserve, like the other calls of the session. A failed suspend, or a call that does not end in time, is not retried. The MicroVM may then still be running until the idle suspend or the end of the session. The warning names `lambda:SuspendMicrovm` for a missing permission.

### The state check

Every job over HTTP, of a session or of `microvm`, checks the MicroVM state after a sign that the MicroVM does not run. The check finds a MicroVM that ended. It does not resume a MicroVM.

1. The sign is an HTTP 502 with `x-aws-proxy-error: MICROVM_CONNECT_FAILED`, or a request without an answer. A booting MicroVM's endpoint holds the request until the worker listens. A boot gives no such sign, unless the worker takes more than 10 seconds to start listening. Then the first delivery gets no answer, and the operation makes one GetMicrovm call.
2. The request step calls `GetMicrovm` after each such answer, at most once per 2 seconds. The call runs first, before the `retry_window` and the backoff are checked, and only the invocation reserve limits it. So a delayed answer that uses up the window still gets the check. With less than 1 second left before the reserve, no call starts, and the attempt ends with `MicrovmEndpointUnavailableError`, which the default retry strategy retries.
3. `TERMINATING`, `TERMINATED`, or not found fails the job at once with `MicrovmNotRunningError`.
4. `RUNNING`, `PENDING`, `SUSPENDING`, or `SUSPENDED` keeps the job retrying. The service resumes a suspended MicroVM on a request, when its idle policy sets `autoResumeEnabled`.
5. A denied `GetMicrovm` fails the job at once with `MicrovmDeliveryError`. A retry is denied the same way, so the default retry strategy does not retry it. The message names `lambda:GetMicrovm` and ends with the `GetMicrovm` request ID.
6. Any other failed `GetMicrovm`, such as throttling, a 5xx answer, a timeout, or a connection error, logs one warning per step attempt, so up to 5 with the default retry strategy: `GetMicrovm failed, so the operation could not check whether the MicroVM has ended. The request step keeps sending the job.` The request step then keeps sending the job.

### Session permissions

A session needs the [permissions](#permissions) of `microvm` with HTTP delivery, including `lambda:GetMicrovm`, and the `lambda:SuspendMicrovm` grants listed there when it suspends. It does not need `lambda:ResumeMicrovm`.

### Subtypes

The JavaScript operations record MicroVM subtypes, such as `Microvm` on the child context, `MicrovmSession` on a session, and `MicrovmLaunch` on the launch step. The core SDK accepts a custom `sub_type` on `StepConfig`, `ChildConfig`, and `CallbackConfig`. The MicroVM operations do not set it yet, so they record the SDK's default subtypes. The AgentCore and AI operations of this package do record their own subtypes: see [Operation subtypes](agentcore.md#operation-subtypes) and `AiOperationSubType` in the [AI guide](ai.md#what-a-call-does).

On replay, the SDK compares the subtype of each operation with its checkpoint. A mismatch fails the execution with `NonDeterministicExecutionError`. So a release that changes the subtypes fails every execution that waits on a MicroVM during the deploy. A later release that adds MicroVM subtypes will fail replay of executions that started before it. So let those executions end before you deploy that release, or invoke through a published version or an alias.

## Best practices for MicroVM operations

The MicroVM operations handle the network, the service, and the worker lifecycle. They do not check every setting. This section lists what your code and your deploy must do. Each rule states what happens if you break it.

### Deploys and versions

1. Invoke the durable function through a published version or an alias, not `$LATEST`.
   - An execution started through a version or an alias is pinned to that version. Every replay runs the same code and the same configuration, including the environment variables.
   - An execution started through `$LATEST` is not pinned. After a deploy, it resumes on the new code. See [Invoking durable Lambda functions](https://docs.aws.amazon.com/lambda/latest/dg/durable-invoking.html).
   - So under `$LATEST`, a launch step that retries after a deploy can fail with `MicrovmLaunchError`. A MicroVM that an earlier attempt of that step created can then keep running, and be billed, until its maximum duration: the operation timeout plus 5 minutes, at most 8 hours.
2. Do not read MicroVM settings from a source that can change during an execution, such as an SSM parameter, AppConfig, or an S3 object. Code outside a step runs again on every replay. So it reads the value again. A value that changes between two attempts of a launch step can fail the launch, as in rule 1. Read such a value inside a step. A replay then uses the checkpointed value.
3. The MicroVM packages are experimental. A release can change the durable operations that the MicroVM operations record. [Subtypes](#subtypes) describes one such change. An execution that replays its history on such a release fails with `NonDeterministicExecutionError`. So let executions that started on an earlier build end on that build. Under rule 1, this needs no extra step: a new version starts only new executions, and running executions continue on their own version. Under `$LATEST`, let the running executions end before you deploy a new build.

### Function timeout

1. Set the function timeout so that each request step starts with at least 11 seconds left in the invocation. With less time left, the step attempt fails at once. A function timeout under 11 seconds fails every attempt. So every job over HTTP fails with `MicrovmDeliveryError`, and its message says to raise the function timeout. Every session job goes over HTTP. [Defaults and limits](#defaults-and-limits) explains the 11 seconds and gives the recommended timeout.
2. On a compute other than Lambda, or in a test, give the durable context a `lambda_context` whose `get_remaining_time_in_millis()` returns the time left, or no `lambda_context` at all. The operations read the remaining time from `context.lambda_context`.
   - Without a `lambda_context`, the request step assumes no deadline. It keeps no 10-second reserve, and only `retry_window` limits the first retry tier.
   - A `get_remaining_time_in_millis()` that raises fails the step attempt with its error. The AgentCore request and stop steps read the time the same way.

### Job inputs

1. Pass a JSON-serializable input with finite numbers. Any other input raises `TypeError` before any durable operation starts. See [Errors](#errors).
2. Keep the job input's JSON at or under `MAX_JOB_INPUT_BYTES`, 6 MiB minus 8 KiB, in UTF-8. Pass larger data by reference, for example as an S3 key.
   - The Python worker reads a job request body of at most 6 MiB. The body holds the input's JSON and a few job fields.
   - `microvm` and `vm.invoke` measure the input's JSON before any durable operation starts. A larger input raises `ValueError`. So `microvm` launches no MicroVM for it.
3. Expect a job to go over HTTP in three cases:
   - The `run` hook payload of a `microvm` job is over 4,096 code points. The payload holds the input, the callback ID, and a few other fields.
   - The `microvm` config sets `request.path`. The job then goes over HTTP for any input size.
   - The job is a session job. Every session job goes over HTTP.

   A job over HTTP needs four things that a `run` hook job does not:
   - `lambda:CreateMicrovmAuthToken` in the function's role. Without it, the job fails with `MicrovmDeliveryError`. See [Permissions](#permissions).
   - The function timeout of [Function timeout](#function-timeout). With a shorter timeout, the job fails with `MicrovmDeliveryError`.
   - Ingress to the MicroVM. The operation gives such a MicroVM the `ALL_INGRESS` connector. If you set `ingress_network_connectors`, include a connector that allows ingress. Without ingress, the request step cannot reach the MicroVM's endpoint. So the job fails.
   - `lambda:PassNetworkConnector` on the `ALL_INGRESS` connector in the function's role. Its ARN is `arn:aws:lambda:<region>:aws:network-connector:aws-network-connector:ALL_INGRESS`. `RunMicrovm` authorizes each connector separately. So a role that allows `NO_INGRESS` and `INTERNET_EGRESS`, but not `ALL_INGRESS`, fails every HTTP launch with `MicrovmLaunchError`.

   A `microvm` job whose payload fits the `run` hook, and whose config has no `request.path`, needs none of these four. So a function that passed its tests with such jobs can fail every job over HTTP. See [How the job reaches the MicroVM](#how-the-job-reaches-the-microvm).

### Job handlers

1. Follow [Best practices for job handlers](../../aws-durable-execution-sdk-python-compute-worker/docs/worker.md#best-practices-for-job-handlers) in the worker reference for the code that runs each job in the MicroVM.
2. Make the side effects of a job safe to repeat.
   - The worker ignores a second delivery of a callback ID. It remembers the callback IDs of its last 1,000 finished jobs, and it forgets them when its process restarts.
   - Each `microvm` call and each `vm.invoke` creates a new callback ID. So when your code runs a job again after a failure, the worker runs it again, also in the same MicroVM.
   - A failure can follow a run that already changed something. After `MicrovmLaunchError` with `run` hook delivery, the MicroVM can still run the job. An HTTP launch request contains no job. The request step starts only after the launch succeeds. So when you invoke through a version or an alias, no MicroVM runs the job after `MicrovmLaunchError` with HTTP delivery. After `MicrovmTimeoutError`, the job can have done part of its work. See [Errors](#errors).

### The HTTP job route

1. Answer the job request itself with a 2xx status at once, and run the job in the background. The worker package does this for its routes.
   - The request step waits at most 10 seconds for an answer, and then sends the job again. So a route that answers only when a longer job ends receives the job again and again. The delivery then fails with `MicrovmDeliveryError`, after the retries of both tiers.
   - The operation does not follow redirects. It fails the job at once with `MicrovmDeliveryError` for a 3xx answer, and for a 4xx answer other than 401, 403, and 429. A proxy in front of the route that redirects, for example to add a trailing slash, causes the same failure. See [Retries in two tiers](#retries-in-two-tiers).
2. Ignore a second request for a callback ID that the route already ran. The same job can arrive more than once. A route served without the worker package must do this itself, or it runs the job again. See [How the job reaches the MicroVM](#how-the-job-reaches-the-microvm).
3. Give `path` a value that follows the path rules in [How the job reaches the MicroVM](#how-the-job-reaches-the-microvm). The same check rejects a query, a fragment, and a path that starts with `/aws/lambda-microvms/`, where Lambda sends the lifecycle hooks. An invalid path raises `ValidationError` when `microvm` or `vm.invoke` is called, before its durable operations start. Register the same string as the worker's route. The worker answers a path that it does not serve with HTTP 404, and the operation then fails the job at once with `MicrovmDeliveryError`.

### Sessions

1. Call `vm.invoke(ctx, name, job_input=..., options=...)` with the context that the session handler receives, or a context nested in it. A job created in another context runs, and the next replay fails the execution with `NonDeterministicExecutionError`. `vm.invoke` raises `TypeError` only for the context that `microvm_session` was called with. It does not detect any other wrong context. See [`microvm_session`](#microvm_session-run-several-jobs-in-one-microvm).
2. Pass a function as `handler`. `microvm_session` does not check it before it starts. A value that is not callable raises Python's `TypeError` when the session calls it, after the launch. The session then terminates the MicroVM, and the caller receives `ChildContextError`. So the mistake costs one MicroVM boot. mypy reports it before that.
3. If you set `auto_suspend_idle_time`, meet three conditions:
   - `auto_suspend_on_idle` is `True`.
   - The idle time is at least 10 seconds.
   - The idle time is at most the session `timeout`.

   A value that breaks any one condition raises `ValidationError` when `microvm_session` is called, before any durable operation starts. See [Suspending an idle MicroVM](#suspending-an-idle-microvm).
4. Set `suspend_after` only on the job before a long wait. Never set it on a job that runs next to other jobs of the session. Add `lambda:SuspendMicrovm` to the function's role, set an `idle_policy` with `autoResumeEnabled: True`, and change `suspend_after` only through a new function version. Give the next job a `heartbeat_timeout` of at least its `retry_window` plus 30 seconds. On back-to-back jobs, each suspend and resume adds latency and a snapshot. A shorter heartbeat timeout can fail the next job with `MicrovmTimeoutError` while the MicroVM resumes. See [Suspending after a job](#suspending-after-a-job).
5. A session that suspends its MicroVM, with `auto_suspend_on_idle` or `suspend_after`, needs an `idle_policy` with `autoResumeEnabled: True` and a `maxIdleDurationSeconds` above the session `timeout` plus 5 minutes. Without `autoResumeEnabled`, every job after a suspend fails with `MicrovmDeliveryError`. A shorter `maxIdleDurationSeconds` suspends a running job. Change `auto_suspend_on_idle` or `idle_policy` only through a new version, as in [Deploys and versions](#deploys-and-versions). The launch sets both, so a deploy changes them only for sessions that launch after it. See [Suspending an idle MicroVM](#suspending-an-idle-microvm).

### Retry strategies

1. Keep `default_microvm_retry_strategy` unless you need another policy. It decides by the error class, the error code, and the HTTP status. A strategy that retries less fails a job on a throttle or a network error. A strategy that retries more repeats errors that a retry cannot change, such as `AccessDeniedException`, and the job fails later. See [Retries in two tiers](#retries-in-two-tiers).
2. In a custom `retry_strategy`, match an AWS error by its code, `error.response["Error"]["Code"]`. Match an error of the operation by its class, such as `MicrovmEndpointUnavailableError`. The API model names each error code. It defines each message only as a string. So the service can change a message without an API change. A strategy that matches the message then decides differently, and nothing reports the change.

### Custom clients and tests

1. A `client` that you pass must behave as a boto3 `lambda-microvms` client.
   - It is used as it is and keeps its own user agent.
   - It returns outputs in the boto3 shape, with `ResponseMetadata`. A `RunMicrovm` output without `microvmId`, or without `endpoint` for HTTP delivery, fails the launch with `MicrovmLaunchError`. An output without `ResponseMetadata.RequestId` gives error messages without a request ID.
   - It raises botocore `ClientError` with a `response` that holds `Error.Code` and `ResponseMetadata.HTTPStatusCode`. The default strategy reads both. It fails the step at once for an error of any other class, unless the error is a timeout or a connection failure.
   - It keeps client retries on, such as the 3 attempts in botocore's standard retry mode of the default client. With client retries turned off, each throttle or server error ends the step attempt. The step retry strategy then allows 5 attempts in all, with 2 to 16 seconds between them. So a short burst of throttling can use up the 5 attempts and fail the step.
   - It sets connect and read timeouts, such as the 5 and 30 seconds of the default client. botocore's own defaults are 60 seconds each. A `RunMicrovm` or `TerminateMicrovm` call that runs past the function timeout records no outcome for its step attempt. So the step runs again. A `CreateMicrovmAuthToken` or `GetMicrovm` call that reaches the invocation reserve fails its attempt. Its thread keeps running until the call returns. So the call can still reach the service after the step stopped waiting for it.
2. Pass an `opener` when the network reaches the MicroVM endpoint only through a proxy. The default opener ignores the proxy settings in the environment. So without an `opener`, the launch succeeds, and every POST fails. The job then fails with `MicrovmDeliveryError`, after the retries of both tiers. See [Retries in two tiers](#retries-in-two-tiers).
3. In tests, wrap a real `lambda-microvms` client in botocore's `Stubber`. `Stubber` checks each stubbed output against the API model. Its `add_client_error` raises `ClientError` with `Error.Code` and `ResponseMetadata.HTTPStatusCode`. So the operation and the default strategy read the same fields as from the service. A fake with another shape tests paths that the service never produces. Add `ResponseMetadata` with a `RequestId` to a stubbed output, or pass `response_meta` to `add_client_error`, to test the request IDs in messages. moto has no `lambda-microvms` backend, as of moto 5.2.4.

### Permissions and monitoring

1. Give the function's execution role every permission in [Permissions](#permissions), including `lambda:TerminateMicrovm`. Without it, every operation still returns its result, and every MicroVM runs, and is billed, until its maximum duration.
2. Create an alarm on the log line that starts with `MicroVM "<name>": terminate failed for <id>`, for example with a CloudWatch Logs metric filter that matches `terminate failed for`. A failed terminate does not fail the operation. The operation logs this error instead. The MicroVM then keeps running, and is billed, until its maximum duration: the operation timeout plus 5 minutes, at most 8 hours. This line is the only sign. In the cases that [What it does](#what-it-does) lists, the terminate step never runs, and no log line appears. So the alarm does not cover a MicroVM that those cases leave running.
