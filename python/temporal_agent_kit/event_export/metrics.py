"""The metrics report an event sink can answer with, for the console's metrics page.

Sessions are the root agents' streams: a stream no ``subagent_started`` names. A subagent's turns
count toward the session whose tree they sit in, so a session's tokens and tool calls include its
subagents'. Spans are counted in the window they started in. Token counts follow
:func:`~temporal_agent_kit.evals.trial_usage.model_tokens`: input includes cached tokens, and
reasoning is billed beyond output only when the provider reports it apart from output.
"""

from __future__ import annotations

from enum import StrEnum
from typing import Annotated, Literal

from pydantic import BaseModel, Field


class MetricsWindow(StrEnum):
    """How far back the report looks."""

    HOUR = "1h"
    DAY = "24h"
    WEEK = "7d"
    MONTH = "30d"


class TokenCounts(BaseModel):
    """Tokens of completed model calls, by what they were billed as."""

    uncached: int
    """Input tokens not read from the provider's prompt cache."""
    cached: int
    """Input tokens read from the prompt cache."""
    output: int
    """Output tokens as reported, reasoning included where the provider counts it in output."""
    reasoning: int
    """Reasoning tokens the provider reported apart from output, billed on top of it."""


class Percentiles(BaseModel):
    """A duration's distribution, in seconds."""

    p50: float
    p95: float
    max: float


class BucketModel(BaseModel):
    """One model's calls that started in a bucket."""

    model: str | None
    calls: int
    tokens: int
    """Every token of its completed calls: input with cached, output with billed reasoning."""
    cost_usd: float | None


class BucketTurns(BaseModel):
    """One agent type's turns that started in a bucket and have ended."""

    agent_type: str
    turns: int
    duration: Percentiles
    """From the first message that opened the turn (its wait in the queue included) to the turn's
    end, in seconds."""


class ActivityBucket(BaseModel):
    """What started in one stretch of the window."""

    start: float
    """The bucket's start, in seconds since the epoch; it lasts ``bucket_seconds``."""
    sessions: int
    """Sessions whose first turn started in the bucket."""
    turns: int
    """Root agents' turns: subagent turns are part of the turn that dispatched them."""
    model_calls: int
    tool_calls: int
    tool_errors: int
    tokens: TokenCounts
    cost_usd: float | None
    """``None`` when none of the bucket's tokens could be priced."""
    models: list[BucketModel]
    """The bucket's model calls by model, in no order; models it had no call to are absent."""
    turn_durations: list[BucketTurns]
    """How long the bucket's turns took, by agent type (subagents' included), in no order."""


class ApprovalMetrics(BaseModel):
    """Tool calls that waited for an approval decision."""

    requested: int
    approved: int
    denied: int
    cancelled: int
    waiting: int
    """Still waiting for a decision."""
    wait: Percentiles | None
    """How long a decision took; ``None`` when none was made."""


class MetricsTotals(BaseModel):
    """The window at a glance."""

    sessions: int
    """Sessions that did anything in the window, whenever they started."""
    turns: int
    running_turns: int
    """Of ``turns``, those that have not ended (or whose end is not exported yet). A terminated
    agent's turn never records an end, so turns from before the window are left out: they would
    otherwise count as running forever."""
    subagent_turns: int
    messages: int
    message_errors: int
    model_calls: int
    unreported_calls: int
    """Model calls that ended without reporting their token usage."""
    tokens: TokenCounts
    tool_calls: int
    tool_errors: int
    tool_cancelled: int
    cost_usd: float | None
    """What the priced models cost; ``None`` when no model could be priced."""
    turn_duration: Percentiles | None
    max_depth: int
    """The deepest subagent nesting: 0 when no session used a subagent."""
    approvals: ApprovalMetrics


class ModelMetrics(BaseModel):
    """Every call to one model."""

    model: str | None
    """``None`` for calls no event named a model for."""
    calls: int
    unreported_calls: int
    tokens: TokenCounts
    latency: Percentiles | None
    cost_usd: float | None
    price_error: str | None
    """Why the model's tokens could not be priced."""


class ToolMetrics(BaseModel):
    """Every call to one tool."""

    tool_name: str
    calls: int
    ok: int
    errors: int
    cancelled: int
    latency: Percentiles | None
    top_error: str | None
    """The error this tool raised most often."""


class AgentMetrics(BaseModel):
    """One agent type, whether it ran as a session's root agent or as a subagent."""

    agent_type: str
    sessions: int
    """Sessions it was the root agent of that did anything in the window."""
    subagent_runs: int
    """Times it ran as a subagent in the window: one per subagent workflow."""
    turns: int
    """Turns that started in the window."""
    turn_duration: Percentiles | None
    messages: int
    message_errors: int
    model_calls: int
    tokens: int
    tool_calls: int
    tool_errors: int


class DurationBin(BaseModel):
    """Root turns that took at most ``upper_seconds`` (and more than the bin before's)."""

    upper_seconds: float | None
    """``None`` for the last bin, which is open."""
    turns: int


class SessionMetrics(BaseModel):
    """One session's work in the window, its subagents' included."""

    workflow_id: str
    agent_type: str
    started_at: float
    """When the first turn it worked on in the window started, which can be before the window."""
    last_at: float
    """When the last one started."""
    turns: int
    """The root agent's turns it worked on in the window."""
    subagents: int
    model_calls: int
    tokens: int
    tool_calls: int
    tool_errors: int
    cost_usd: float | None


class TurnMetrics(BaseModel):
    """One root turn, with the work of every subagent turn it dispatched."""

    workflow_id: str
    agent_type: str
    turn_number: int
    started_at: float
    duration_seconds: float
    subagent_turns: int
    model_calls: int
    tool_calls: int


class MetricsAnswerModel(BaseModel):
    """One of the answers to a metrics request, told apart by its ``status``."""

    def model_post_init(self, _context: object, /) -> None:
        # A worker's payload converter may leave out fields that were not set explicitly (the
        # OpenAI Agents plugin's does), and an answer without its status cannot be read.
        self.model_fields_set.add("status")


class MetricsReady(MetricsAnswerModel):
    """The deployment's metrics for the window."""

    status: Literal["ready"] = "ready"
    window: MetricsWindow
    since: float
    """The window's start, in seconds since the epoch."""
    until: float
    bucket_seconds: int
    pricing: str | None
    """The pricing data's source, such as ``genai-prices 0.0.40``; ``None`` when nothing could
    be priced because genai-prices is not installed."""
    totals: MetricsTotals
    activity: list[ActivityBucket]
    models: list[ModelMetrics]
    tools: list[ToolMetrics]
    agents: list[AgentMetrics]
    turn_durations: list[DurationBin]
    top_sessions: list[SessionMetrics]
    """The sessions that used the most tokens, most first."""
    slowest_turns: list[TurnMetrics]


class MetricsNoEvents(MetricsAnswerModel):
    """No worker has exported to the sink yet."""

    status: Literal["no_events"] = "no_events"
    source: str
    """The sink, named without credentials."""


class MetricsSchemaMismatch(MetricsAnswerModel):
    """The sink's tables are in another sink schema version's layout, so they are not read."""

    status: Literal["schema_mismatch"] = "schema_mismatch"
    source: str
    stored_version: str
    worker_version: str


class MetricsUnreadable(MetricsAnswerModel):
    """The sink could not be read."""

    status: Literal["unreadable"] = "unreadable"
    source: str
    error: str


class MetricsUnsupported(MetricsAnswerModel):
    """The worker exports to a sink that cannot report metrics."""

    status: Literal["unsupported"] = "unsupported"
    source: str


MetricsReport = Annotated[
    MetricsReady | MetricsNoEvents | MetricsSchemaMismatch | MetricsUnreadable | MetricsUnsupported,
    Field(discriminator="status"),
]
"""What :meth:`EventSink.read_metrics` answers: the metrics, or why there are none."""
