# AWS Durable Execution Testing SDK for Python

[![PyPI - Version](https://img.shields.io/pypi/v/aws-durable-execution-sdk-python-testing.svg)](https://pypi.org/project/aws-durable-execution-sdk-python-testing)
[![PyPI - Python Version](https://img.shields.io/pypi/pyversions/aws-durable-execution-sdk-python-testing.svg)](https://pypi.org/project/aws-durable-execution-sdk-python-testing)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/aws/aws-durable-execution-sdk-python-testing/badge)](https://scorecard.dev/viewer/?uri=github.com/aws/aws-durable-execution-sdk-python-testing)

Test Python durable functions locally, before you deploy them.

## Install

```console
pip install aws-durable-execution-sdk-python-testing
```

Requires Core SDK 3.0.2 or later, which preserves empty errors when saved
execution state is reloaded.

## Quick start

```python
from aws_durable_execution_sdk_python import (
    DurableContext,
    StepContext,
    durable_execution,
    durable_step,
)
from aws_durable_execution_sdk_python.config import Duration
from aws_durable_execution_sdk_python.execution import InvocationStatus
from aws_durable_execution_sdk_python_testing.runner import DurableFunctionTestRunner


@durable_step
def greet(step_ctx: StepContext, name: str) -> str:
    return f"Hello, {name}"


@durable_execution
def handler(event: dict, context: DurableContext) -> str:
    greeting = context.step(greet(event["name"]))
    context.wait(Duration.from_hours(1), name="cool-down")
    return greeting


def test_handler():
    with DurableFunctionTestRunner(handler=handler) as runner:
        result = runner.run(input='{"name": "Jane"}', execution_timeout=10)

    assert result.status is InvocationStatus.SUCCEEDED
    assert result.result == '"Hello, Jane"'
    assert result.get_step("greet").result == '"Hello, Jane"'
```

The runner skips waits by default, so the 1-hour wait ends at once. Pass `skip_time=False` to `DurableFunctionTestRunner` to wait in real time.

`result.result` and each operation's `result` hold the serialized value. `get_step`, `get_wait`, `get_context`, `get_callback`, and `get_invoke` find an operation by name.

## Common uses

### Complete a callback

Start the execution with `run_async`, then send the callback result:

```python
from aws_durable_execution_sdk_python import DurableContext, durable_execution
from aws_durable_execution_sdk_python.execution import InvocationStatus
from aws_durable_execution_sdk_python_testing.runner import DurableFunctionTestRunner


def notify(callback_id: str, context) -> None:
    ...  # Send callback_id to the approver.


@durable_execution
def approval(event: dict, context: DurableContext) -> dict:
    decision = context.wait_for_callback(notify, name="approval")
    return {"decision": decision}


def test_approval():
    with DurableFunctionTestRunner(handler=approval) as runner:
        execution_arn = runner.run_async(input="{}", execution_timeout=10)
        callback_id = runner.wait_for_callback(execution_arn)
        runner.send_callback_success(callback_id, b"approved")
        result = runner.wait_for_result(execution_arn, timeout=10)

    assert result.status is InvocationStatus.SUCCEEDED
    assert result.result == '{"decision": "approved"}'
```

### Test functions that invoke other functions

Register each `context.invoke` target with the runner. `register_durable_function` registers a durable target, which runs as a child durable execution. `register_function` registers a plain function, which runs once. An unregistered target fails the invoke with `ResourceNotFoundException`.

```python
from aws_durable_execution_sdk_python import DurableContext, durable_execution
from aws_durable_execution_sdk_python_testing.runner import DurableFunctionTestRunner


@durable_execution
def process_payment(event: dict, context: DurableContext) -> dict:
    return {"charged": event["amount"]}


def lookup_price(event: dict, context) -> dict:
    return {"price": 25}


@durable_execution
def place_order(event: dict, context: DurableContext) -> dict:
    price = context.invoke("lookup-price", {"sku": event["sku"]}, name="price")
    payment = context.invoke(
        "process-payment", {"amount": price["price"]}, name="payment"
    )
    return {"sku": event["sku"], "charged": payment["charged"]}


def test_place_order():
    with DurableFunctionTestRunner(handler=place_order) as runner:
        runner.register_durable_function(
            "process-payment", process_payment, execution_timeout=60
        )
        runner.register_function("lookup-price", lookup_price)
        result = runner.run(input='{"sku": "book-1"}')

    assert result.result == '{"sku": "book-1", "charged": 25}'
    assert result.get_invoke("payment").status.value == "SUCCEEDED"
```

The runner matches a target by name, not by version. An invoke of `child:prod` runs the handler registered as `child:prod` if there is one, and otherwise the one registered as `child`.

### Test distributed maps

The runner runs a `context.distributed_map` call itself. It reads the source, calls the processor with batches of items, applies concurrency, retries, failure tolerance, the item limit and the timeout, and then resumes the parent with the map's summary.

The runner supports inline sources, reader-function sources, plain processors that report a batch outcome or item outcomes, and inline result collection or none. A processor registered as a durable function runs one child durable execution per batch. A processor the runner cannot find fails the map with `ProcessorInvocationFailed`.

Not supported in the local runner:

- S3 sources.
- S3 destinations.
- The distributed map run management APIs: `GetDistributedMapRun`, `ListDistributedMapRuns`, `UpdateDistributedMapRun`, `PauseDistributedMapRun`, `ResumeDistributedMapRun` and `StopDistributedMapRun`. Check a map's results through `get_distributed_map`.

A map with an S3 source or an S3 destination is rejected at checkpoint with `InvalidParameterValueException`. S3 needs AWS access, so run the function in AWS with `DurableFunctionCloudTestRunner` to use S3.

Register plain processors and readers with `register_function`. Register durable processors and durable readers with `register_durable_function`. Name a durable reader with a qualifier in the source, for example `DistributedMapSource.reader_function("reader:1")` for a reader registered as `"reader"`. A durable reader named without a qualifier fails the map with `SourceReadFailed`. In each handler, call `process_distributed_map_items`, `process_distributed_map_batch` or `read_distributed_map_page` from the Core SDK and return the result. Read the map's operation with `get_distributed_map`.

```python
from aws_durable_execution_sdk_python import (
    DurableContext,
    durable_execution,
    process_distributed_map_items,
)
from aws_durable_execution_sdk_python.config import (
    DistributedMapProcessor,
    DistributedMapResultConfig,
)
from aws_durable_execution_sdk_python_testing.runner import DurableFunctionTestRunner


def price_item(event: dict, context) -> dict:
    return process_distributed_map_items(
        event, lambda item, item_ctx: item["quantity"] * 25
    )


@durable_execution
def price_order(event: dict, context: DurableContext) -> list:
    result = context.distributed_map(
        event["items"],
        DistributedMapProcessor.report_item_outcomes("price-item"),
        max_concurrency=4,
        name="prices",
        config=DistributedMapResultConfig(),
    )
    result.throw_if_error()
    return result.get_results()


def test_price_order():
    with DurableFunctionTestRunner(handler=price_order) as runner:
        runner.register_function("price-item", price_item)
        result = runner.run(input='{"items": [{"quantity": 1}, {"quantity": 2}]}')

    assert result.result == "[25, 50]"
    assert result.get_distributed_map("prices").success_count == 2
```

## Advanced

- `DurableFunctionCloudTestRunner(function_name=..., region=...)` runs a test against a deployed function. It returns the same `DurableFunctionTestResult`.
- The local runner returns errors in the same JSON format as the AWS service, so boto3 error handling works the same way. See [docs/error-responses.md](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-testing/docs/error-responses.md).

## Reference

- [Testing guide](https://docs.aws.amazon.com/durable-execution/testing/) in the AWS Durable Execution documentation.
- [docs/architecture.md](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-testing/docs/architecture.md): the components, the worker model, the checkpoint flow, and a map of the code.
- [docs/error-responses.md](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/packages/aws-durable-execution-sdk-python-testing/docs/error-responses.md): error formats, and how callback failures without diagnostics are stored.
- [Source](https://github.com/aws/aws-durable-execution-sdk-python/tree/main/packages/aws-durable-execution-sdk-python-testing/src/aws_durable_execution_sdk_python_testing).
- [Contributing guide](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/CONTRIBUTING.md): the test commands. The repo uses `hatch` to manage virtual environments.

## License

This project is licensed under the [Apache-2.0 License](https://github.com/aws/aws-durable-execution-sdk-python/blob/main/LICENSE).
