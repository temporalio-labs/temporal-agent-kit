"""The console's metrics page: ask a worker for its event sink's report.

The sink belongs to the workers (``AgentKitPlugin(event_sink=...)``), and so do its credentials.
The server never opens it: it runs the plugin's ``read_metrics`` Activity as a standalone Activity,
as the file viewer does for a mount, on the one task queue the registry names for metrics.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Annotated, Literal

from pydantic import Field
from temporalio.client import ActivityFailureError, Client
from temporalio.common import ActivityIDConflictPolicy, RetryPolicy
from temporalio.exceptions import ApplicationError, TimeoutError, TimeoutType
from temporalio.service import RPCError, RPCStatusCode

from temporal_agent_kit.event_export.metrics import (
    MetricsAnswerModel,
    MetricsReport,
    MetricsUnreadable,
    MetricsWindow,
)
from temporal_agent_kit.event_export.metrics_activity import (
    READ_METRICS_ACTIVITY,
    ReadMetricsInput,
)

# A worker that polls picks the Activity up at once, unless all its slots are busy.
_START_TIMEOUT = timedelta(seconds=5)
# A backstop: a DuckLake sink gives up sooner, and says why.
_READ_TIMEOUT = timedelta(seconds=15)


class MetricsNotConfigured(MetricsAnswerModel):
    """The registry names no task queue to read metrics on."""

    status: Literal["not_configured"] = "not_configured"


class MetricsNoWorker(MetricsAnswerModel):
    """No worker on the metrics task queue took the request."""

    status: Literal["no_worker"] = "no_worker"
    task_queue: str


MetricsAnswer = Annotated[
    MetricsReport | MetricsNotConfigured | MetricsNoWorker, Field(discriminator="status")
]


async def read_metrics(
    client: Client, task_queue: str | None, window: MetricsWindow
) -> MetricsAnswer:
    """The report a worker on ``task_queue`` reads from its sink, or why there is none.

    Requests for the same window while its report is being read share it, so the workers read at
    most one report per window at a time, however many people have the page open."""
    if task_queue is None:
        return MetricsNotConfigured()
    source = f"task queue {task_queue}"
    try:
        return await client.execute_activity(
            READ_METRICS_ACTIVITY,
            ReadMetricsInput(window=window),
            id=f"read-metrics-{task_queue}-{window}",
            id_conflict_policy=ActivityIDConflictPolicy.USE_EXISTING,
            task_queue=task_queue,
            result_type=MetricsReport,  # type: ignore[arg-type]  # a union, which pydantic decodes
            schedule_to_start_timeout=_START_TIMEOUT,
            start_to_close_timeout=_READ_TIMEOUT,
            retry_policy=RetryPolicy(maximum_attempts=1),
        )
    except RPCError as e:
        if e.status == RPCStatusCode.UNIMPLEMENTED:
            return MetricsUnreadable(
                source=source, error="This Temporal server can't run standalone activities."
            )
        raise
    except ActivityFailureError as e:
        cause = e.cause
        if isinstance(cause, TimeoutError):
            if cause.type == TimeoutType.SCHEDULE_TO_START:
                return MetricsNoWorker(task_queue=task_queue)
            return MetricsUnreadable(source=source, error="The worker didn't answer in time.")
        message = cause.message if isinstance(cause, ApplicationError) else str(cause)
        return MetricsUnreadable(source=source, error=message)
