"""The registry of distributed map run lanes.

``ExecutionRegistry`` cannot hold a run. Its tasks load the next status
from the store, and a run key is no execution. So each run gets its own
``SerialTaskLane`` here, keyed by (parent execution ARN, run id).
"""

from __future__ import annotations

import threading
from collections import deque
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, NamedTuple

from aws_durable_execution_sdk_python_testing.dmap.events import DurableBatchDone
from aws_durable_execution_sdk_python_testing.worker.lane import SerialTaskLane


if TYPE_CHECKING:
    from aws_durable_execution_sdk_python.lambda_service import ErrorObject

    from aws_durable_execution_sdk_python_testing.dmap.engine import (
        DistributedMapEngine,
    )
    from aws_durable_execution_sdk_python_testing.dmap.events import Event


class InboxEntry(NamedTuple):
    """One posted event and the run-timeline point of its post."""

    event: Event
    point: float


@dataclass
class _Run:
    """The lane, the engine and the inbox of posted events of one run."""

    lane: SerialTaskLane
    engine: DistributedMapEngine
    inbox: deque[InboxEntry] = field(default_factory=deque)
    inbox_lock: threading.Lock = field(default_factory=threading.Lock)


class DistributedMapRuns:
    """Owns one serial lane per run and the links of the runs' durable children."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._runs: dict[tuple[str, str], _Run] = {}
        # Durable child ARN -> (parent ARN, run id, batch, attempt).
        self._links: dict[str, tuple[str, str, int, int]] = {}
        self._shut_down = False

    def start(
        self, execution_arn: str, run_id: str, engine: DistributedMapEngine
    ) -> bool:
        """Create the run's lane and post no event. False after ``shutdown``.

        The executor posts the first event. The lock covers a shutdown
        that runs between the executor's closing check and this call. A
        lane created after shutdown would never be stopped.
        """
        with self._lock:
            if self._shut_down:
                return False
            lane = SerialTaskLane.create(f"durable-distributed-map-{run_id}")
            self._runs[(execution_arn, run_id)] = _Run(lane, engine)
        return True

    def post(self, execution_arn: str, run_id: str, event: Event) -> None:
        """Add ``event`` to the run's inbox and submit one pass. Drop it when the run is gone."""
        with self._lock:
            run = self._runs.get((execution_arn, run_id))
        if run is None:
            return
        with run.inbox_lock:
            run.inbox.append(InboxEntry(event, run.engine.run_point()))
        try:
            run.lane.submit(lambda: self._run_pass(run))
        except RuntimeError:
            # The lane is stopped, so no pass takes the entry.
            return

    @staticmethod
    def _run_pass(run: _Run) -> None:
        """Take every inbox entry and apply them in one decision pass."""
        with run.inbox_lock:
            entries = list(run.inbox)
            run.inbox.clear()
        if not entries:
            return
        run.engine.handle(entries)

    def post_to_parent(self, execution_arn: str, event: Event) -> None:
        """Post ``event`` to every run of ``execution_arn``."""
        with self._lock:
            run_ids = [rid for (parent, rid) in self._runs if parent == execution_arn]
        for run_id in run_ids:
            self.post(execution_arn, run_id, event)

    def remove(self, execution_arn: str, run_id: str) -> list[str]:
        """Forget the run, remove its child links and stop its lane without waiting.

        The engine calls this from its own lane at close, so it must not
        wait for the lane. Returns the child ARNs whose links it removed.
        """
        with self._lock:
            run = self._runs.pop((execution_arn, run_id), None)
        children = self.remove_run_children(execution_arn, run_id)
        if run is not None:
            run.lane.stop(wait=False)
        return children

    def register_child(
        self, child_arn: str, execution_arn: str, run_id: str, batch: int, attempt: int
    ) -> bool:
        """Link a durable child to its run. False when the run is gone.

        Shutdown forgets every run, so this also returns False after it.
        """
        with self._lock:
            if (execution_arn, run_id) not in self._runs:
                return False
            self._links[child_arn] = (execution_arn, run_id, batch, attempt)
            return True

    def is_child(self, child_arn: str) -> bool:
        """True while ``child_arn`` has a link."""
        with self._lock:
            return child_arn in self._links

    def child_link(self, child_arn: str) -> tuple[str, str, int, int] | None:
        """The link's (parent ARN, run id, batch, attempt), or None without a link."""
        with self._lock:
            return self._links.get(child_arn)

    def complete_child(
        self,
        child_arn: str,
        status: str,
        output: str | None,
        error: ErrorObject | None,
    ) -> bool:
        """Remove the child's link and post ``DurableBatchDone``. False without a link."""
        with self._lock:
            link = self._links.pop(child_arn, None)
        if link is None:
            return False
        execution_arn, run_id, batch, attempt = link
        self.post(
            execution_arn,
            run_id,
            DurableBatchDone(batch, attempt, status, output, error),
        )
        return True

    def run_children(self, execution_arn: str, run_id: str) -> list[str]:
        """Return the child ARNs of every link of one run. The links stay."""
        with self._lock:
            return [
                arn
                for arn, (parent, rid, _, _) in self._links.items()
                if (parent, rid) == (execution_arn, run_id)
            ]

    def remove_run_children(self, execution_arn: str, run_id: str) -> list[str]:
        """Remove every child link of one run and return the child ARNs."""
        with self._lock:
            children = [
                arn
                for arn, (parent, rid, _, _) in self._links.items()
                if (parent, rid) == (execution_arn, run_id)
            ]
            for arn in children:
                del self._links[arn]
        return children

    def shutdown(self) -> None:
        """Remove every child link, stop every lane and wait. Later posts are dropped."""
        with self._lock:
            self._shut_down = True
            self._links.clear()
            runs = list(self._runs.values())
            self._runs.clear()
        for run in runs:
            run.lane.stop(wait=True)
