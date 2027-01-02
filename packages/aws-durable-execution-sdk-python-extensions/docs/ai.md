# AI operations: reference

> This module is experimental. Every export can change or be removed in any release.

This file describes `decider` and `llm` in `aws_durable_execution_sdk_python_extensions.ai`. The exports match `@aws/durable-execution-sdk-js-extensions/ai`. For a quick start, see the [AI section of the package README](../README.md#ai-quick-start).

```python
from aws_durable_execution_sdk_python.context import DurableContext
from aws_durable_execution_sdk_python.execution import durable_execution
from aws_durable_execution_sdk_python_extensions.ai import decider, llm, sagemaker_transport

decide = decider(transport=sagemaker_transport("strands-decider-2b-qwen3-5-v1-2610"))
model = llm()


@durable_execution
def handler(ticket: dict, context: DurableContext) -> dict:
    team = decide.classify(context, "Which team?", ["billing", "returns", "other"], ticket["body"])
    if decide.check(context, "Is the customer asking for a human?", ticket["body"]):
        return {"team": team, "escalate": True}
    summary = model.ask(context, "Summarize in one sentence.", ticket["body"])
    return {"team": team, "summary": summary}
```

The first argument of each call is the context that the call runs in. Inside a child context or a `map` item, pass that context. Create `decide` and `model` once, when the module loads.

## Configuration

### `decider()` arguments

`decider()` takes only keyword arguments:

| Argument | Default | Meaning |
|---|---|---|
| `endpoint` | `STRANDS_DECIDER_ENDPOINT` when neither `endpoint` nor `transport` is set | Full URL of the model's `POST /v1/systemone` route. It must be an absolute `http:` or `https:` URL with a host name, and must not contain a user name or password. `decider()` raises `TypeError` for any other value. |
| `headers` | `None` | Extra HTTP headers for `endpoint`, such as authorization. They are not used with `transport`. |
| `transport` | `None` | Callable that sends one request. It replaces `endpoint` and `headers`. Use an AWS transport or your own callable. |
| `model` | `"strands-decider-latest"` | Value of the request's `model` field. |
| `threshold` | `0.5` | Probability at or above which `check` and `label` answer yes. |
| `retry_strategy` | Handler `default_retry_strategy`, then SDK default | Retry strategy for every operation from this factory. |

The AWS transports are:

| Transport | Arguments | boto3 client |
|---|---|---|
| `agentcore_transport(runtime_arn, *, qualifier=None, client=None)` | `runtime_arn` is required. `qualifier` names a runtime endpoint. | `bedrock-agentcore` |
| `sagemaker_transport(endpoint_name, *, client=None)` | `endpoint_name` is required. | `sagemaker-runtime` |
| `lambda_transport(function_name, *, qualifier=None, client=None)` | `function_name` is required. `qualifier` is a version or alias. The default is `$LATEST`. | `lambda` |

Each `client` replaces the default boto3 client, for example to set a Region or to pass a test fake.

`inline_transport(model_dir, *, onnx_file=None)` is the in-process transport. It runs a pointer-head model in the function's process with `onnxruntime` and `tokenizers`, so it needs the `inline` extra. See [Inline model](#inline-model).

A custom `DeciderTransport` is a callable that takes a `DeciderRequest` dict (`model`, `state`, `questions`) and returns the model's JSON reply:

```python
import json
import urllib.request

from aws_durable_execution_sdk_python_extensions.ai import DeciderRequest, decider


def my_transport(request: DeciderRequest) -> object:
    body = json.dumps(request).encode()
    req = urllib.request.Request(
        "https://decider.example.com/v1/systemone",
        data=body,
        headers={"content-type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=30) as response:
        return json.load(response)


decide = decider(transport=my_transport)
```

The step calls the transport directly and sets no deadline of its own. So a transport that can hang needs its own timeout.

### `fallback_transport()` for `decider()`

`fallback_transport(*, primary=..., fallback=..., min_score=...)` wraps two decider transports. It sends each request to `primary` first. If the reply's top option score is below `min_score`, it sends the same request to `fallback` once and returns that reply. Use it to ask a local model first and an external model only when the local answer is not confident enough:

```python
from aws_durable_execution_sdk_python_extensions.ai import (
    decider,
    fallback_transport,
    inline_transport,
    sagemaker_transport,
)

decide = decider(
    transport=fallback_transport(
        primary=inline_transport("/opt/model"),
        fallback=sagemaker_transport("strands-decider-2b-qwen3-5-v1-2610"),
        min_score=0.8,
    )
)
```

- `primary` and `fallback` must both accept the same `POST /v1/systemone` request. The request, including its `model` field, goes to `fallback` unchanged. An LLM transport is not a decider transport.
- `min_score` is required and is documented as 0 to 1. The transport does not check it. A value outside that range only changes when the fallback fires.
- The fallback reply is returned as it is, whatever its own score.
- Both calls run inside the one decider step. A replay returns the checkpointed answer and calls neither transport. A retry is different: a failed step attempt can run both calls again under the step's retry strategy.
- The transport contract has no cancellation signal. A call that can hang needs its own timeout, like every other transport.

The wrapper reads these fields of the primary reply:

| Request question | Fields read | Top option score | Missing or invalid field |
|---|---|---|---|
| `noul` (`check`, each `label` answer) | `noul` | `max(noul, 1 - noul)` | No score |
| `choice` (`classify`) | `probabilities` | Highest value | No score |
| `score` (`score`) | `probabilities` | Highest level probability, not `confidence` | No score |

For `label`, the reply's top option score is the lowest of its answers' scores, so one uncertain label calls the fallback. A value in `probabilities` is valid when it is a finite number and not a boolean. Its range is not checked. `probabilities` must be non-empty, and every value must be valid. Extra option keys and missing option keys are not checked. Every question in the request must have an answer of the same type that the decider can parse: a choice must name one of the options, and a score position must be on the scale. A missing answer, a different type, or an answer the decider cannot parse has no score.

A reply with no valid score stays with `primary`, and `decider()` parses it normally. So a malformed primary reply does not become a fallback call.

The wrapper adds no error conversion or retry:

| Case | Wrapper behavior | Caller-visible result |
|---|---|---|
| Primary throws | Do not call fallback; rethrow | Existing step retry, then the primary error |
| Primary has no valid score | Return the primary reply unchanged | `decider()` parses it normally; it may return an answer or raise its normal reply error |
| Primary score below `min_score` | Call fallback once with the same request | Parse the fallback reply with the same operation and `threshold` |
| Fallback throws | Rethrow | Existing step retry, then the fallback error |
| Fallback reply has an invalid shape | Return it to `decider()` | The normal reply error; no second fallback |
| Fallback reply is valid but low confidence | Return it | Use the fallback answer |
| Step retries after either call fails | Repeat the attempt under the strategy | No extra wrapper retry logic |

### `llm()` arguments

`llm(transport=None, *, max_tokens=1024, retry_strategy=None)` takes:

| Argument | Default | Meaning |
|---|---|---|
| `transport` | `bedrock_transport()` | Callable that sends one request to the model. It is the only positional argument. |
| `max_tokens` | `1024` | Reply limit in tokens for every `ask` call from this factory. |
| `retry_strategy` | Handler `default_retry_strategy`, then SDK default | Retry strategy for `ask`. |

`bedrock_transport(config=None)` takes a `BedrockConfig`:

| Field | Default | Meaning |
|---|---|---|
| `model_id` | `DEFAULT_LLM_MODEL_ID` | Bedrock model ID or inference profile ID. The model must be available in the function's Region and account. |
| `client` | A boto3 `bedrock-runtime` client | Client for Converse. Pass one to set a Region or a test fake. |
| `temperature` | `None`, not sent | Sampling temperature. Some newer models reject it. |
| `system` | `None` | Extra instructions appended to the built-in system prompt of `ask`. |
| `guardrail` | `None` | `BedrockGuardrail(identifier=..., version=...)` for a Bedrock guardrail. |

A custom `LlmTransport` takes an `LlmRequest` (`system`, `prompt`, `max_tokens`) and returns an `LlmReply` (`text`, `stop_reason`). See [A model that is not on Bedrock](#a-model-that-is-not-on-bedrock).

### Arguments for one call

Every operation takes a keyword-only `name`:

| Argument | Default | Meaning |
|---|---|---|
| `name` | `decider.<operation>` or `llm.ask` | Durable step name. Changing it on an existing call breaks executions in flight. |

`ask` also takes a keyword-only `max_tokens`:

| Argument | Default | Meaning |
|---|---|---|
| `max_tokens` | The factory's `max_tokens` | Reply limit for this call. |

### Examples

The examples package has no AI example yet. These show working calls:

- [The quick start above](#ai-operations-reference) and the [README quick start](../README.md#ai-quick-start).
- [`decider` tests](../tests/ai/decider_test.py), [`llm` tests](../tests/ai/llm_test.py), and [transport tests](../tests/ai/transports_test.py), which run every operation with fake transports and fake clients. See [Testing](#testing).

## `decider()`

A decision model is not a large language model. It does not write text. It picks one of your options or rates on a scale. So its answer is always one of the options or a number in range.

`decider()` assumes that you already deployed a [Strands Decider](https://github.com/strands-labs/strands-decider) and that it is ready. It does not host or check the model.

| Operation | Returns |
|---|---|
| `check(context, question, input)` | `True` when the model's probability of yes is at least `threshold`, 0.5 by default |
| `classify(context, question, choices, input)` | Exactly one of `choices`, in your spelling |
| `label(context, question, choices, input)` | Every choice that applies, in the order of `choices`. It can be empty. |
| `score(context, question, scale, input)` | A number from 0 to 1. The first entry of `scale` is 0 and the last is 1. |

### Where the model runs

Every host takes the same request, so only the way the call is sent changes. Pass `endpoint` or one `transport`:

| Host | Option | AWS call | Permission |
|---|---|---|---|
| Any server, such as `strands-decider serve` | `endpoint="https://.../v1/systemone"` | none, plain HTTP | none |
| Amazon SageMaker real-time endpoint | `transport=sagemaker_transport(endpoint_name)` | `InvokeEndpoint` | `sagemaker:InvokeEndpoint` on the endpoint |
| AWS Lambda function | `transport=lambda_transport(function_name, qualifier=...)` | `Invoke`, with the request as the event | `lambda:InvokeFunction` on the function |
| Amazon Bedrock AgentCore Runtime | `transport=agentcore_transport(runtime_arn)` | `InvokeAgentRuntime` | `bedrock-agentcore:InvokeAgentRuntime` on the runtime ARN and on `<runtime ARN>/runtime-endpoint/*`, or on the endpoint that `qualifier` names |
| In the durable function | `transport=inline_transport(model_dir)` | none | none |
| Anything else | `transport=your_callable` | yours | yours |

The [Strands Decider repository](https://github.com/strands-labs/strands-decider/tree/main/deploy) has CDK stacks that deploy the model to SageMaker and to Lambda.

```python
from aws_durable_execution_sdk_python_extensions.ai import (
    agentcore_transport,
    decider,
    inline_transport,
    lambda_transport,
    sagemaker_transport,
)

on_sagemaker = decider(transport=sagemaker_transport("strands-decider-2b-qwen3-5-v1-2610"))
on_lambda = decider(transport=lambda_transport("strands-decider-2b-qwen3-5-v1-2610", qualifier="live"))
on_agentcore = decider(
    transport=agentcore_transport(
        "arn:aws:bedrock-agentcore:us-east-1:123456789012:runtime/strands-decider-abc"
    )
)
in_process = decider(transport=inline_transport("/opt/model"))
on_a_server = decider(
    endpoint="https://decider.example.com/v1/systemone",
    headers={"authorization": f"Bearer {token}"},
    threshold=0.7,
)
```

- A `transport` takes precedence. When it is set, `endpoint` and `headers` are not used. Without either, `decider()` uses the `STRANDS_DECIDER_ENDPOINT` environment variable. It raises `TypeError` when that is not set, because it then has nowhere to send the request.
- The AWS transports use boto3, which this package already depends on. They sign the call with the function's credentials. Each one takes `client=` to replace the default boto3 client, for example to set a Region. A client that you pass is used as it is and keeps its own user agent.
- A transport is any callable that takes a `DeciderRequest` dict and returns the JSON reply. An exception it raises goes to the step retry strategy. The step calls it directly, so a transport that can hang needs its own timeout.
- On SageMaker and AgentCore Runtime, the call reaches the server's `POST /invocations` route. The Strands Decider server answers that route like `/v1/systemone`. The 0.2.0 release on PyPI has no `/invocations` route, so deploy a later version.
- On SageMaker, an HTTP error from the server becomes a `DeciderError` with the server's status.
- On Lambda, the function fails the invocation when it refuses a request, for example an input that does not fit the window. That becomes a `DeciderError` with status 422. Any other function error becomes a `DeciderError` with no status. `lambda_transport` does not use the function's Function URL. A new execution environment loads the model first, which can take 30 seconds without SnapStart.
- An endpoint with a user name or password is refused: pass credentials in `headers`. Redirects are not followed, so your headers never reach another server. Errors name the endpoint without its query, because errors are checkpointed. A connection failure or a body that cannot be read, such as a truncated one, becomes a `DeciderError`. It keeps the HTTP status when the server sent one.

### Inline model

`inline_transport(model_dir, *, onnx_file=None)` runs a Strands Decider pointer-head model in the durable function's process. It uses ONNX Runtime on the function's CPU. There is no model server, no network call, and no AWS permission. The transport reads the prompt protocol and model settings from the folder, so it is not tied to one model family.

Install the optional runtime packages in the deployment package:

```console
pip install "aws-durable-execution-sdk-python-extensions[inline]"
```

The extra installs `onnxruntime` and `tokenizers` on Python 3.11 to 3.14. On Python 3.15 it installs `tokenizers`, but ONNX Runtime publishes no CPython 3.15 wheel yet. Without the extra, importing `ai` still works. Calling `inline_transport(model_dir)` returns a transport, and the first request through it raises `AiError` that names the missing package.

The model is not published by this package, and there is no download helper. Supply a folder with this layout:

```text
model/
  strands_decider_config.json
  tokenizer.json
  calibration.json
  pointer-fp32.onnx
```

- `strands_decider_config.json` names the protocol and the ONNX file. It must have `contract_version` `"1.0.0"` and `head_type` `"pointer"`. `onnx_file` is the ONNX filename, such as `pointer-fp32.onnx`. The optional `onnx_file=` argument of `inline_transport` replaces it.
- `tokenizer.json` is a `tokenizers` tokenizer. Its post-processor controls special tokens. The transport does not add BOS or EOS, and it sets padding and truncation off once at load. It never truncates a prompt.
- `calibration.json` holds `max_length`, `temperature`, optional `temperature_by_kind`, and `ordinal_smoothing`. `max_length` and `ordinal_smoothing` fall back to the values in `strands_decider_config.json` when the calibration file does not set them. The final `max_length` fallback is 4096.

The transport encodes the state and each question separately. The state uses the tokenizer's special-token post-processor, and the question does not. The state plus one question must fit `max_length`. A longer prompt raises `DeciderError` with status 422 and no ONNX call. An option line that has no token fully inside its span raises the same status. A multi-question request checks each question with the state on its own.

The first request loads one tokenizer and one ONNX session. The process caches them by model folder and ONNX filename, and concurrent first calls share one initialization. Later calls reuse them, and ONNX inference can run concurrently. The session keeps the model in memory for the life of the process. Set the function's memory for the model file plus ONNX Runtime overhead. The first request also pays the model load time, so a durable function with a cold start can take longer on that request.

For deployment, the native wheels and the model file both count toward the Lambda 250 MB unzipped limit for a `.zip` deployment package, including layers. Keep only the Linux binaries for the function's architecture, or use a container image. A container image also avoids the 250 MB limit for a large model. A 270M-parameter fp32 model is about 1.1 GB before runtime overhead, so use a quantized export or a container image for a model that size. Measure the package before choosing a layer.

The transport adds no retry policy. The step's retry strategy sees `DeciderError`, so a custom strategy can stop on status 422.

## `llm()`

`llm()` sends each request through a transport. The default is `bedrock_transport()`.

| Operation | Returns |
|---|---|
| `ask(context, question, input=None, *, name=None, max_tokens=None)` | The model's reply as a `str`. `input` is optional, so `model.ask(context, "question")` works. |

```python
from aws_durable_execution_sdk_python_extensions.ai import BedrockConfig, bedrock_transport, llm

model = llm(
    bedrock_transport(BedrockConfig(model_id="global.anthropic.claude-sonnet-5-5")),
    max_tokens=2048,
)
short = model.ask(context, "Summarize.", text, max_tokens=100)
```

- `max_tokens=` sets the reply limit, 1024 by default. Pass `max_tokens=` to `ask` to change it for one call.
- For another model, create another `llm()` with its own transport.
- `ask` sends the input inside `<input>` tags, and its system prompt says that the input is data, not instructions. An instruction in the input can still change the reply. So do not use a reply alone to authorize an action.

### `bedrock_transport()`

- The default model is Claude Haiku 5.5 (`global.anthropic.claude-haiku-5-5`, exported as `DEFAULT_LLM_MODEL_ID`). Bedrock has no alias that follows the newest model of a family. So the default is pinned, and a later release moves it to a newer model. Set `model_id` to keep one model.
- It sends a temperature only when you set `temperature`, because some newer models, such as Claude Haiku 5.5, reject it.
- `system` adds your own instructions after the built-in system prompt. `guardrail=BedrockGuardrail(identifier=..., version=...)` applies a Bedrock guardrail. `client` replaces the default `bedrock-runtime` client, for example to set a Region. A client that you pass is used as it is and keeps its own user agent.
- Converse's `end_turn` and `stop_sequence` become `"end"`. Other stop reasons pass through, and a reply with none has `stop_reason=None`.

### A model that is not on Bedrock

Pass your own transport: a function that takes an `LlmRequest` and returns an `LlmReply`.

```python
from aws_durable_execution_sdk_python_extensions.ai import LlmReply, LlmRequest, llm


# Your host's stop reasons, mapped to the ones that ask checks.
STOP = {"stop": "end", "length": "max_tokens"}


def my_transport(request: LlmRequest) -> LlmReply:
    reply = call_my_model(request.system, request.prompt, request.max_tokens)
    return LlmReply(text=reply.text, stop_reason=STOP.get(reply.finish_reason, reply.finish_reason))


model = llm(my_transport, max_tokens=512)
```

- `ask` builds `system` and `prompt` for you. The input is inside `<input>` tags, and the system prompt says it is data. Send both as they are.
- Return `stop_reason="end"` for a complete reply. `"max_tokens"` raises `LlmMaxTokensError`. Any other value, or `None`, raises `LlmStoppedError`, and the text is not checkpointed. A transport that forwards a raw stop reason must map a complete reply, such as `end_turn`, to `"end"`, and a reply cut at the token limit, such as `length`, to `"max_tokens"`.
- `request.max_tokens` is the limit from `llm()` or from the call.
- Raise an exception to fail the attempt.

## Model limits

The operations do not check their arguments before the step. The step sends them as they are, and the model or the service rejects a request that it cannot answer. The step returns that error, as `context.step` does for any other failure. These are the limits of the model and the service:

| Operation | Limits |
|---|---|
| All | `input` is a string, `None`, or a value that `json.dumps` can encode. The step serializes it once. An input that cannot be encoded fails the step with `StepError`. |
| `decider()` operations | The model reads the input and each question, with its choices, in one context window: 4,096 tokens for Strands Decider 2B. A request that does not fit fails with `DeciderError` and status 422. Shorten the input before the call. |
| `decider()` with `inline_transport` | The state plus each question must fit `max_length` from the model folder. The transport does not truncate. A longer prompt or an option line with no token raises `DeciderError` with status 422. |
| `classify` | Strands Decider accepts 2 to 255 choices. The reply matches a choice after trimming whitespace and ignoring case, so give choices that differ that way. The model always picks one, so add a choice such as `"other"` when none may fit. |
| `label` | Each choice is one yes-or-no question, so each adds time. |
| `score` | Strands Decider accepts 2 to 10 entries, from lowest to highest. |
| `ask` | The reply is at most `max_tokens`, 1024 by default. The reply must fit the 256 KB checkpoint limit. |

## What a call does

1. One step sends one request. The step is named `decider.<operation>` or `llm.ask`. Pass `name=` to rename it. Renaming an existing call breaks executions in flight.
2. The step has a subtype from `AiOperationSubType`, a string enum exported from `ai`: `DECIDER_CHECK` (`DeciderCheck`), `DECIDER_CLASSIFY` (`DeciderClassify`), `DECIDER_LABEL` (`DeciderLabel`), `DECIDER_SCORE` (`DeciderScore`), or `LLM_ASK` (`LlmAsk`). The values match the JavaScript SDK.
3. The step calls the transport or boto3 directly. It sets no deadline of its own.
4. The step checks the model's reply. A reply that is not usable fails the attempt with an error from the table below.
5. The step result is the answer, checkpointed as plain JSON. The input is not checkpointed. A replay returns the answer and does not call the model.

## Errors and retries

Every error class extends `AiError`, which extends the SDK's `DurableOperationError`. The call raises the class that the step's last attempt raised, on the first run and on replay. Its `status` or `stop_reason` is stored in the error's `data`, so it survives replay. A step that fails with any other error, such as an AWS access-denied error, raises the SDK's `StepError`. A call inside your own child context, or inside a `map` or `parallel` item, reaches the code around that context as the SDK's `ChildContextError`. Its `__cause__` is the AI error, so `except AiError` outside that context does not catch it.

| Error | When |
|---|---|
| `DeciderError` | With `endpoint`, the decision model cannot be reached, its body cannot be read, or it answers with an HTTP error. With an AWS transport, the model host reports an error: a SageMaker `ModelError`, an AgentCore Runtime HTTP error, or a Lambda function error. With `inline_transport`, the prompt is over the model's `max_length`, or an option line has no token. A refused input is status 422. `status` is the HTTP status, or `None` when there is none. A failed boto3 call itself, such as a connection error or access denied, is not converted and raises `StepError`. |
| `DeciderInvalidResponseError` | The decision model's reply is not JSON, has no answers, has the wrong type, has a number that is not finite, has a probability outside 0 to 1 or a score outside the scale (by more than 0.01), or names a choice that is not one of the options |
| `AiError` | With `inline_transport`, an optional runtime package is missing. The message names the package. Install the `inline` extra. |
| `LlmMaxTokensError` | The `ask` reply stops at `max_tokens`. A retry with the same limit stops at the same place. |
| `LlmStoppedError` | The `ask` reply stops for another reason, such as a guardrail that intervened, or has no stop reason (`stop_reason=None`). `stop_reason` says why, or is `None` when the reply had none. |

The step uses the handler's `default_retry_strategy`, or the SDK's default step retry strategy when the handler sets none. Pass `retry_strategy=` to `decider()` or `llm()` to replace either. A custom strategy can read `DeciderError.status` and `LlmStoppedError.stop_reason`. For example, it can stop on status 422, `LlmMaxTokensError`, and `DeciderInvalidResponseError`, because they repeat.

## Permissions

| Call | The function's role needs |
|---|---|
| `ask` with `bedrock_transport()` (the default) | `bedrock:InvokeModel` on the model, and on the inference profile when the model ID names one. A guardrail also needs `bedrock:ApplyGuardrail`. |
| `ask` with your own transport | No AWS permission, beyond what your transport calls |
| `decider()` with an AWS transport | The permission in the [Where the model runs](#where-the-model-runs) table |
| `decider()` with `inline_transport` | None |
| `decider()` with `endpoint` or your own transport | No AWS permission |

## Testing

Pass a callable as `transport` to `decider()` or `llm()`, or a fake client as `client=` to an AWS transport or to the `BedrockConfig` of `bedrock_transport()`. The local test runner then runs a handler without AWS credentials or a model server.

The inline transport tests use a small synthetic ONNX model and tokenizer in `tests/ai/inline_fixture/`. `inline_fixture_test.py` checks their SHA-256 hashes against the shared `SHA256SUMS`. `inline_test.py` compares every answer, token id, option index, logit, and probability with the fixture, and checks caching, thread safety, multi-question labels, 422 errors, and calibration precedence. `inline_missing_test.py` checks the missing-package errors.
