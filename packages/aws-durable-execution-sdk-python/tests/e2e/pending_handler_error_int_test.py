"""Handler errors remain visible to plugins across suspension."""

from aws_durable_execution_sdk_python.config import Duration
from aws_durable_execution_sdk_python.exceptions import SuspendExecution
from aws_durable_execution_sdk_python.execution import durable_execution
from aws_durable_execution_sdk_python.plugin import DurableInstrumentationPlugin
from aws_durable_execution_sdk_python_testing.runner import DurableFunctionTestRunner
from tests.test_helpers import plugin_factory


def test_pending_handler_failure_then_resume():
    ends = []

    class Recorder(DurableInstrumentationPlugin):
        def on_invocation_end(self, info):
            ends.append(info)

    @durable_execution(plugins=[plugin_factory(Recorder())])
    def handler(event, context):
        try:
            context.wait(Duration.from_seconds(1))
        except SuspendExecution as exc:
            # Simulate withdrawal after the wait was persisted.
            context.state._checkpoint_token_revoked.set()  # noqa: SLF001
            msg = "handler failed"
            raise ValueError(msg) from exc
        return "resumed"

    with DurableFunctionTestRunner(handler=handler, execution_timeout=15) as runner:
        result = runner.run(input="{}")

    assert result.result == '"resumed"'
    pending, resumed = ends
    assert pending.status.value == "PENDING"
    assert pending.error.type == "ValueError"
    assert pending.error.message == "handler failed"
    assert resumed.status.value == "SUCCEEDED"
    assert resumed.error is None
