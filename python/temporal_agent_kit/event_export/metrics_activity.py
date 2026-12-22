"""The ``read_metrics`` Activity: the console's metrics page, answered from the worker's sink.

The web server runs it as a standalone Activity on an agent's task queue, so the sink is only ever
read where it is written, with the worker's credentials, and the server needs neither.
"""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict
from temporalio import activity

from temporal_agent_kit.event_export.metrics import MetricsReport, MetricsWindow
from temporal_agent_kit.event_export.sink import EventSink

READ_METRICS_ACTIVITY = "agentkit.read_metrics"


class ReadMetricsInput(BaseModel):
    """What the console asks for."""

    model_config = ConfigDict(frozen=True)

    window: MetricsWindow


class MetricsActivities:
    """The ``read_metrics`` Activity, bound to the sink the worker exports to."""

    def __init__(self, sink: EventSink) -> None:
        self._sink = sink

    @activity.defn(name=READ_METRICS_ACTIVITY)
    async def read_metrics(self, input: ReadMetricsInput) -> MetricsReport:
        return await self._sink.read_metrics(input.window)
