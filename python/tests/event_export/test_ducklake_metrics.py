# ABOUTME: Tests for the metrics report a DuckLake sink answers with: what a hand-built session adds
# up to, pricing per call, reading beside an open writer, with the sink's own setup and without
# showing its credentials, and the answers of a lake that is missing, in another schema version or
# broken, and of a sink that can't report.

from __future__ import annotations

import asyncio
import threading
import time
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from pathlib import Path
from typing import Any

import duckdb
import genai_prices
import pytest

from temporal_agent_kit.agent_protocol import (
    AgentEvent,
    AgentStreamItem,
    MessageAccepted,
    MessageDisposition,
    MessageHandlerEnd,
    MessageHandlerError,
    MessageHandlerStart,
    ModelInteractionEnded,
    ModelInteractionStarted,
    SubagentMessageSent,
    SubagentReplyReceived,
    SubagentStarted,
    TokenUsage,
    ToolApprovalRequested,
    ToolApprovalResolved,
    ToolEndEvent,
    ToolErrorEvent,
    ToolRequested,
    ToolStartEvent,
    TurnEnded,
    TurnStarted,
)
from temporal_agent_kit.event_export import (
    DuckLakeEventSink,
    ExportedStream,
    NullEventSink,
    StreamItem,
    StreamKey,
    ducklake,
    ducklake_metrics,
)
from temporal_agent_kit.event_export.metrics import (
    MetricsNoEvents,
    MetricsReady,
    MetricsSchemaMismatch,
    MetricsUnreadable,
    MetricsUnsupported,
    MetricsWindow,
)
from tests.web.metrics_lake import seed_metrics_lake

NOW = 1_800_000_000.0
HOUR = 3_600.0
MODEL = "openai/gpt-4o-mini"


class Stream:
    """One agent's stream, each event at the time given."""

    def __init__(self, workflow_id: str, agent_type: str, agent_id: str) -> None:
        self.exported = ExportedStream(
            key=StreamKey(
                namespace="default",
                workflow_id=workflow_id,
                first_execution_run_id=f"{workflow_id}-run",
            ),
            agent_type=agent_type,
        )
        self.agent_id = agent_id
        self.items: list[StreamItem] = []

    def at(
        self, ts: float, payload: AgentStreamItem, *, turn: int, message_id: str | None = "m"
    ) -> Stream:
        self.items.append(
            StreamItem(
                event=AgentEvent(
                    agent_id=self.agent_id,
                    turn_id=f"{self.exported.key.workflow_id}-t{turn}",
                    turn_number=turn,
                    message_id=f"{message_id}{turn}" if message_id else None,
                    timestamp=ts,
                    event=payload,
                ),
                position=len(self.items),
            )
        )
        return self


def write(directory: Path, streams: Sequence[Stream]) -> None:
    async def append() -> None:
        sink = DuckLakeEventSink.local(directory)
        try:
            for stream in streams:
                await sink.append(stream.exported, 0, stream.items)
        finally:
            sink.close()

    asyncio.run(append())


def usage(input_tokens: int, output: int, cached: int = 0) -> TokenUsage:
    return TokenUsage(
        input_tokens=input_tokens,
        output_tokens=output,
        cached_tokens=cached,
        total_tokens=input_tokens + output,
    )


def session(t0: float) -> list[Stream]:
    """A support session two hours before NOW: a 40s turn that calls the model twice, runs a
    tool that errors, waits 10s for an approval that is denied, and asks a subagent, whose own
    model call counts toward the session; then a 3s turn whose message fails."""
    root = Stream("support-1", "SupportAgent", "a1")
    child = Stream("support-1-reader", "WebReader", "a1-c1")
    (
        root.at(
            t0,
            MessageAccepted(handler="ask", payload={}, disposition=MessageDisposition.OPENED),
            turn=1,
        )
        .at(t0, TurnStarted(), turn=1, message_id=None)
        .at(t0, MessageHandlerStart(), turn=1)
        .at(t0, ModelInteractionStarted(model_interaction_id="c1", model=MODEL), turn=1)
        .at(
            t0 + 2,
            ModelInteractionEnded(model_interaction_id="c1", model=MODEL, usage=usage(1_000, 100)),
            turn=1,
        )
        .at(
            t0 + 2,
            ToolRequested(
                model_interaction_id="c1", tool_id="x1", tool_name="lookup", tool_input={}
            ),
            turn=1,
        )
        .at(t0 + 2, ToolStartEvent(tool_id="x1", tool_name="lookup", tool_input={}), turn=1)
        .at(t0 + 3, ToolErrorEvent(tool_id="x1", tool_name="lookup", message="not found"), turn=1)
        .at(
            t0 + 3,
            ToolRequested(
                model_interaction_id="c1", tool_id="x2", tool_name="refund", tool_input={}
            ),
            turn=1,
        )
        .at(t0 + 3, ToolApprovalRequested(tool_id="x2", tool_name="refund", tool_input={}), turn=1)
        .at(
            t0 + 13,
            ToolApprovalResolved(tool_id="x2", tool_name="refund", approved=False),
            turn=1,
            message_id=None,
        )
        .at(
            t0 + 13,
            SubagentStarted(
                subagent_id="a1-c1", agent_key="reader", workflow_id="support-1-reader"
            ),
            turn=1,
        )
        .at(
            t0 + 13,
            SubagentMessageSent(
                subagent_id="a1-c1",
                agent_key="reader",
                workflow_id="support-1-reader",
                handler="read",
                subagent_turn=1,
                from_offset=0,
            ),
            turn=1,
        )
        .at(
            t0 + 30,
            SubagentReplyReceived(
                subagent_id="a1-c1",
                agent_key="reader",
                workflow_id="support-1-reader",
                handler="read",
                subagent_turn=1,
                outcome="ok",
            ),
            turn=1,
        )
        .at(t0 + 30, ModelInteractionStarted(model_interaction_id="c2", model=MODEL), turn=1)
        .at(
            t0 + 40,
            ModelInteractionEnded(
                model_interaction_id="c2", model=MODEL, usage=usage(2_000, 200, cached=1_500)
            ),
            turn=1,
        )
        .at(t0 + 40, MessageHandlerEnd(output={}), turn=1)
        .at(t0 + 40, TurnEnded(), turn=1, message_id=None)
        .at(
            t0 + 100,
            MessageAccepted(handler="ask", payload={}, disposition=MessageDisposition.OPENED),
            turn=2,
        )
        .at(t0 + 100, TurnStarted(), turn=2, message_id=None)
        .at(t0 + 100, MessageHandlerStart(), turn=2)
        .at(t0 + 103, MessageHandlerError(message="boom"), turn=2)
        .at(t0 + 103, TurnEnded(), turn=2, message_id=None)
    )
    (
        child.at(
            t0 + 14,
            MessageAccepted(handler="read", payload={}, disposition=MessageDisposition.OPENED),
            turn=1,
        )
        .at(t0 + 14, TurnStarted(), turn=1, message_id=None)
        .at(t0 + 14, MessageHandlerStart(), turn=1)
        .at(t0 + 15, ModelInteractionStarted(model_interaction_id="r1", model=MODEL), turn=1)
        .at(
            t0 + 20,
            ModelInteractionEnded(model_interaction_id="r1", model=MODEL, usage=usage(500, 50)),
            turn=1,
        )
        .at(t0 + 20, ToolStartEvent(tool_id="y1", tool_name="lookup", tool_input={}), turn=1)
        .at(t0 + 22, ToolEndEvent(tool_id="y1", tool_name="lookup", tool_output={}), turn=1)
        .at(t0 + 29, MessageHandlerEnd(output={}), turn=1)
        .at(t0 + 29, TurnEnded(), turn=1, message_id=None)
    )
    return [root, child]


@pytest.fixture
def lake(tmp_path: Path) -> Path:
    directory = tmp_path / "lake"
    # An old session outside the 24h window, which only longer windows count.
    old = Stream("old-1", "SupportAgent", "a1")
    (
        old.at(NOW - 3 * 86_400, TurnStarted(), turn=1, message_id=None).at(
            NOW - 3 * 86_400 + 5, TurnEnded(), turn=1, message_id=None
        )
    )
    write(directory, [*session(NOW - 2 * HOUR), old])
    return directory


def test_a_session_adds_up_with_its_subagents_work(lake):
    report = DuckLakeEventSink.local(lake)._read_metrics(MetricsWindow.DAY, NOW)
    assert isinstance(report, MetricsReady)
    totals = report.totals

    assert (totals.sessions, totals.turns, totals.subagent_turns, totals.running_turns) == (
        1,
        2,
        1,
        0,
    )
    assert (totals.messages, totals.message_errors) == (3, 1)
    assert totals.model_calls == 3
    assert totals.tokens.model_dump() == {
        "uncached": 1_000 + 500 + 500,
        "cached": 1_500,
        "output": 350,
        "reasoning": 0,
    }
    assert (totals.tool_calls, totals.tool_errors) == (3, 1)
    assert totals.max_depth == 1
    assert totals.turn_duration is not None and totals.turn_duration.max == 40
    approvals = totals.approvals
    assert (approvals.requested, approvals.denied, approvals.approved) == (1, 1, 0)
    assert approvals.wait is not None and approvals.wait.p50 == 10

    [lookup, refund] = report.tools
    assert (lookup.tool_name, lookup.calls, lookup.ok, lookup.errors, lookup.top_error) == (
        "lookup",
        2,
        1,
        1,
        "not found",
    )
    # Denied, so it never ran: neither ok nor an error.
    assert (refund.tool_name, refund.calls, refund.ok, refund.errors) == ("refund", 1, 0, 0)

    agents = {a.agent_type: a for a in report.agents}
    assert (agents["SupportAgent"].sessions, agents["SupportAgent"].turns) == (1, 2)
    assert (agents["WebReader"].sessions, agents["WebReader"].subagent_runs) == (0, 1)

    [top] = report.top_sessions
    assert (top.workflow_id, top.turns, top.subagents, top.model_calls, top.tool_calls) == (
        "support-1",
        2,
        1,
        3,
        3,
    )
    assert top.tokens == 1_100 + 2_200 + 550

    [slowest, quick] = report.slowest_turns
    assert (slowest.turn_number, slowest.duration_seconds, slowest.subagent_turns) == (1, 40, 1)
    assert (slowest.model_calls, slowest.tool_calls) == (3, 3)
    assert (quick.turn_number, quick.duration_seconds) == (2, 3)

    bins = {b.upper_seconds: b.turns for b in report.turn_durations}
    assert bins[5.0] == 1 and bins[60.0] == 1 and sum(bins.values()) == 2

    # 24 hourly buckets, the session's in the one two hours back.
    assert report.bucket_seconds == 3_600 and len(report.activity) in (24, 25)
    # Timed from each turn's opening message to its end, by agent type, the subagent's included.
    timed = [d for b in report.activity for d in b.turn_durations]
    support = [d for d in timed if d.agent_type == "SupportAgent"]
    assert [(d.turns, d.duration.p50, d.duration.max) for d in support] == [(2, 21.5, 40)]
    assert [(d.agent_type, d.turns, d.duration.p50) for d in timed if d not in support] == [
        ("WebReader", 1, 15)
    ]
    busy = [b for b in report.activity if b.turns]
    assert [(b.sessions, b.turns, b.model_calls, b.tool_calls) for b in busy] == [(1, 2, 3, 3)]
    assert busy[0].start <= NOW - 2 * HOUR < busy[0].start + 3_600


def test_a_longer_window_counts_what_started_before_the_last_day(lake):
    week = DuckLakeEventSink.local(lake)._read_metrics(MetricsWindow.WEEK, NOW)
    assert isinstance(week, MetricsReady)
    assert (week.totals.sessions, week.totals.turns) == (2, 3)
    assert week.bucket_seconds == 6 * 3_600


def test_the_last_hour_counts_by_the_minute(lake):
    hour = DuckLakeEventSink.local(lake)._read_metrics(MetricsWindow.HOUR, NOW)
    assert isinstance(hour, MetricsReady)
    # The session two hours back is outside it.
    assert (hour.totals.sessions, hour.totals.turns) == (0, 0)
    assert hour.bucket_seconds == 60 and len(hour.activity) in (60, 61)
    late = DuckLakeEventSink.local(lake)._read_metrics(MetricsWindow.HOUR, NOW - 2 * HOUR + 30 * 60)
    assert isinstance(late, MetricsReady)
    assert (late.totals.sessions, late.totals.turns) == (1, 2)


def test_a_turn_from_before_the_window_counts_for_the_work_it_does_in_it(tmp_path):
    """Two hours into a turn that is still running, the last hour holds its session, and the
    calls it started in that hour only."""
    since = NOW - HOUR
    root = Stream("long-1", "SupportAgent", "a1")
    (
        root.at(NOW - 2 * HOUR, TurnStarted(), turn=1, message_id=None)
        .at(NOW - 2 * HOUR, ModelInteractionStarted(model_interaction_id="c1", model=MODEL), turn=1)
        .at(
            since + 60,
            ModelInteractionEnded(model_interaction_id="c1", model=MODEL, usage=usage(9_000, 900)),
            turn=1,
        )
        .at(
            since - 60,
            ToolRequested(
                model_interaction_id="c1", tool_id="x1", tool_name="refund", tool_input={}
            ),
            turn=1,
        )
        .at(
            since - 60,
            ToolApprovalRequested(tool_id="x1", tool_name="refund", tool_input={}),
            turn=1,
        )
        # Requested before the window, so running it in the window doesn't count it there.
        .at(since + 120, ToolStartEvent(tool_id="x1", tool_name="refund", tool_input={}), turn=1)
        .at(since + 121, ToolEndEvent(tool_id="x1", tool_name="refund", tool_output={}), turn=1)
        .at(since + 200, ModelInteractionStarted(model_interaction_id="c2", model=MODEL), turn=1)
        .at(
            since + 210,
            ModelInteractionEnded(model_interaction_id="c2", model=MODEL, usage=usage(1_000, 100)),
            turn=1,
        )
    )
    write(tmp_path, [root])
    hour = DuckLakeEventSink.local(tmp_path)._read_metrics(MetricsWindow.HOUR, NOW)
    assert isinstance(hour, MetricsReady)
    totals = hour.totals
    assert (totals.sessions, totals.turns, totals.running_turns) == (1, 0, 0)
    assert (totals.model_calls, totals.tool_calls, totals.approvals.requested) == (1, 0, 0)
    assert sum(b.sessions for b in hour.activity) == 0
    [agent] = hour.agents
    assert (agent.sessions, agent.turns, agent.turn_duration) == (1, 0, None)
    [top] = hour.top_sessions
    assert (top.turns, top.model_calls, top.tokens) == (1, 1, 1_100)
    assert top.started_at == NOW - 2 * HOUR
    assert top.cost_usd == totals.cost_usd is not None


def test_a_session_waiting_for_its_subagent_counts_while_the_subagent_works(tmp_path):
    root = Stream("parent-1", "SupportAgent", "a1")
    child = Stream("parent-1-reader", "WebReader", "a1-c1")
    names = {"subagent_id": "a1-c1", "agent_key": "reader", "workflow_id": "parent-1-reader"}
    (
        root.at(NOW - 2 * HOUR, TurnStarted(), turn=1, message_id=None)
        .at(NOW - 2 * HOUR, SubagentStarted(**names), turn=1)
        .at(
            NOW - 2 * HOUR,
            SubagentMessageSent(**names, handler="read", subagent_turn=1, from_offset=0),
            turn=1,
        )
    )
    (
        child.at(NOW - 2 * HOUR, TurnStarted(), turn=1, message_id=None).at(
            NOW - 600, ToolStartEvent(tool_id="y1", tool_name="lookup", tool_input={}), turn=1
        )
    )
    # A terminated agent's turn never ends, and must not count in every window from then on.
    terminated = Stream("terminated-1", "SupportAgent", "a1")
    terminated.at(NOW - 3 * HOUR, TurnStarted(), turn=1, message_id=None)
    write(tmp_path, [root, child, terminated])

    hour = DuckLakeEventSink.local(tmp_path)._read_metrics(MetricsWindow.HOUR, NOW)
    assert isinstance(hour, MetricsReady)
    assert (hour.totals.sessions, hour.totals.running_turns, hour.totals.max_depth) == (1, 0, 1)
    [top] = hour.top_sessions
    assert (top.workflow_id, top.agent_type) == ("parent-1", "SupportAgent")
    assert (top.turns, top.subagents, top.tool_calls) == (1, 1, 1)


def test_a_turn_queued_before_the_window_is_timed_from_its_message(tmp_path):
    since = NOW - HOUR
    stream = Stream("queued-1", "SupportAgent", "a1")
    (
        stream.at(since - 600, TurnStarted(), turn=1, message_id=None)
        .at(
            since - 30,
            MessageAccepted(handler="ask", payload={}, disposition=MessageDisposition.QUEUED),
            turn=2,
        )
        .at(since - 1, TurnEnded(), turn=1, message_id=None)
        .at(since + 10, TurnStarted(), turn=2, message_id=None)
        .at(since + 15, TurnEnded(), turn=2, message_id=None)
    )
    write(tmp_path, [stream])
    hour = DuckLakeEventSink.local(tmp_path)._read_metrics(MetricsWindow.HOUR, NOW)
    assert isinstance(hour, MetricsReady)
    assert (hour.totals.turns, hour.totals.messages) == (1, 0)
    # The session's first turn was earlier, so the window has no new session.
    assert sum(b.sessions for b in hour.activity) == 0
    [timed] = [d for b in hour.activity for d in b.turn_durations]
    assert timed.duration.max == 45


def test_cost_is_priced_call_by_call_not_on_the_window_total(lake):
    report = DuckLakeEventSink.local(lake)._read_metrics(MetricsWindow.DAY, NOW)
    assert isinstance(report, MetricsReady)

    def price(u: TokenUsage) -> float:
        return float(
            genai_prices.calc_price(
                genai_prices.Usage(
                    input_tokens=u.input_tokens,
                    cache_read_tokens=u.cached_tokens,
                    output_tokens=u.output_tokens,
                ),
                "gpt-4o-mini",
                provider_id="openai",
            ).total_price
        )

    expected = (
        price(usage(1_000, 100)) + price(usage(2_000, 200, cached=1_500)) + price(usage(500, 50))
    )
    [model] = report.models
    # Calls in one band are priced as their mean call, rounded to whole tokens: these calls are
    # small, so the rounding shows.
    assert model.cost_usd == pytest.approx(expected, rel=1e-2)
    assert report.totals.cost_usd == model.cost_usd
    assert report.top_sessions[0].cost_usd == pytest.approx(expected, rel=1e-2)
    assert sum(b.cost_usd or 0 for b in report.activity) == pytest.approx(expected, rel=1e-2)
    assert report.pricing is not None and report.pricing.startswith("genai-prices")


def test_a_lake_in_another_schema_version_is_not_read(lake):
    with duckdb.connect() as con:
        con.execute(f"ATTACH 'ducklake:sqlite:{lake / 'catalog.sqlite'}' AS l")
        con.execute("UPDATE l.agentkit_schema SET version = 'older'")

    report = DuckLakeEventSink.local(lake)._read_metrics(MetricsWindow.WEEK, NOW)
    assert isinstance(report, MetricsSchemaMismatch)
    assert report.stored_version == "older"


def test_a_lake_that_cannot_be_attached_says_why(tmp_path):
    (tmp_path / "catalog.sqlite").write_text("not a database")
    report = DuckLakeEventSink.local(tmp_path)._read_metrics(MetricsWindow.WEEK, NOW)
    assert isinstance(report, MetricsUnreadable)
    assert report.error


def test_the_seeded_demo_lake_fills_every_section_consistently(tmp_path):
    seed_metrics_lake(tmp_path / "lake", now=NOW, sessions=8, recent=4, seed=3)
    report = DuckLakeEventSink.local(tmp_path / "lake")._read_metrics(MetricsWindow.MONTH, NOW)
    assert isinstance(report, MetricsReady)

    assert report.totals.sessions == 8 + 4
    assert len(report.activity) in (30, 31)
    assert sum(b.turns for b in report.activity) == report.totals.turns
    assert sum(b.model_calls for b in report.activity) == report.totals.model_calls
    assert sum(b.tool_calls for b in report.activity) == report.totals.tool_calls
    assert (
        sum(b.turns for b in report.turn_durations) + report.totals.running_turns
        == report.totals.turns
    )
    assert sum(m.calls for m in report.models) == report.totals.model_calls
    assert sum(t.calls for t in report.tools) == report.totals.tool_calls
    assert report.top_sessions and report.slowest_turns and report.agents
    for bucket in report.activity:
        assert sum(m.calls for m in bucket.models) == bucket.model_calls
        assert sum(m.tokens for m in bucket.models) == (
            bucket.tokens.uncached
            + bucket.tokens.cached
            + bucket.tokens.output
            + bucket.tokens.reasoning
        )
        costs = [m.cost_usd for m in bucket.models if m.cost_usd is not None]
        assert (sum(costs) if costs else None) == pytest.approx(bucket.cost_usd)
    assert all(m.cost_usd for m in report.models)


def test_a_lake_no_worker_has_written_has_no_events_and_is_not_created(tmp_path):
    missing = tmp_path / "missing"
    report = DuckLakeEventSink.local(missing)._read_metrics(MetricsWindow.WEEK, NOW)
    assert report == MetricsNoEvents(source=str(missing))
    assert not missing.exists()


async def test_a_sink_reads_its_metrics_while_it_is_open_for_writing(tmp_path):
    sink = DuckLakeEventSink.local(tmp_path / "lake")
    try:
        for stream in session(time.time() - 600):
            await sink.append(stream.exported, 0, stream.items)
        report = await sink.read_metrics(MetricsWindow.HOUR)
        assert isinstance(report, MetricsReady)
        assert report.totals.turns == 2
        # And still writes afterwards.
        [root, _child] = session(time.time() - 300)
        root.exported = Stream("support-2", "SupportAgent", "a1").exported
        await sink.append(root.exported, 0, root.items)
        report = await sink.read_metrics(MetricsWindow.HOUR)
        assert isinstance(report, MetricsReady) and report.totals.sessions == 2
    finally:
        sink.close()


def test_metrics_are_read_with_the_sinks_own_setup(lake):
    """Setup creates the bucket's secret, so a read that skipped it would fail in production."""
    sink = DuckLakeEventSink(
        f"ducklake:sqlite:{lake / 'catalog.sqlite'}", setup=["SELECT error('setup ran')"]
    )
    report = sink._read_metrics(MetricsWindow.WEEK, NOW)
    assert isinstance(report, MetricsUnreadable) and "setup ran" in report.error


def test_a_catalog_that_cannot_be_reached_never_shows_its_password():
    sink = DuckLakeEventSink(
        "ducklake:nosuchdb:dbname=events password=hunter2", data_path="s3://bucket/"
    )
    report = sink._read_metrics(MetricsWindow.WEEK, NOW)
    assert isinstance(report, MetricsUnreadable)
    assert report.source == "ducklake:nosuchdb:…"
    assert "hunter2" not in report.model_dump_json()


async def test_a_sink_that_does_not_report_says_so():
    assert await NullEventSink().read_metrics(MetricsWindow.DAY) == MetricsUnsupported(
        source="NullEventSink"
    )


HOSTILE = " ".join(
    [
        "'); DROP TABLE events; --",
        "' OR '1'='1",
        '"; DELETE FROM turn_links; --',
        "\\'; ATTACH 'x.db' AS x; --",
        "$since $sessions $limit ? {x} %s $$",
        "*/ UNION SELECT * FROM agentkit_schema /*\n;",
    ]
)
"""Ways out of a quoted string, an identifier, a comment, a named parameter and a format string."""


class RecordingConnection:
    """Runs statements on ``con``, keeping each one's text."""

    def __init__(self, con: duckdb.DuckDBPyConnection, statements: list[str]) -> None:
        self._con = con
        self._statements = statements

    def execute(self, sql: str, params: object = None) -> duckdb.DuckDBPyConnection:
        self._statements.append(sql)
        return self._con.execute(sql) if params is None else self._con.execute(sql, params)

    def close(self) -> None:
        self._con.close()


def with_suffix(streams: Sequence[Stream], suffix: str) -> list[Stream]:
    """``streams`` with ``suffix`` on every string an agent, a model, a tool or a user chooses:
    ids, names, messages, inputs and outputs, keys of free-form JSON included."""
    fixed = {"type", "disposition", "outcome"}

    def rewrite(value: Any, key: str | None = None) -> Any:
        if isinstance(value, dict):
            free_form = key in ("payload", "tool_input", "tool_output", "output")
            return {k + suffix if free_form else k: rewrite(v, k) for k, v in value.items()}
        if isinstance(value, list):
            return [rewrite(v) for v in value]
        return value + suffix if isinstance(value, str) and key not in fixed else value

    result = []
    for stream in streams:
        key = stream.exported.key
        rewritten = Stream("unused", "unused", stream.agent_id)
        rewritten.exported = ExportedStream(
            key=StreamKey(**{k: v + suffix for k, v in key.model_dump().items()}),
            agent_type=stream.exported.agent_type + suffix,
        )
        rewritten.items = [
            StreamItem(
                event=AgentEvent.model_validate(rewrite(item.event.model_dump(mode="json"))),
                position=item.position,
            )
            for item in stream.items
        ]
        result.append(rewritten)
    return result


def test_a_report_is_the_same_each_time_it_is_read(tmp_path):
    seed_metrics_lake(tmp_path / "lake", now=NOW, sessions=20, recent=2)
    sink = DuckLakeEventSink.local(tmp_path / "lake")
    first, second = (sink._read_metrics(MetricsWindow.MONTH, NOW) for _ in range(2))
    assert isinstance(first, MetricsReady) and isinstance(second, MetricsReady)
    assert [b.models for b in first.activity] == [b.models for b in second.activity]
    assert first == second


async def test_a_report_stuck_opening_the_lake_holds_up_nothing_else(lake, monkeypatch):
    asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(max_workers=1))
    monkeypatch.setattr(ducklake, "READ_METRICS_TIMEOUT", timedelta(seconds=0.5))
    sink = DuckLakeEventSink.local(lake)
    open_lake, release = sink._open, threading.Event()

    def stall(location, options):
        if "READ_ONLY" in options:
            release.wait()
        return open_lake(location, options)

    monkeypatch.setattr(sink, "_open", stall)
    try:
        reports = asyncio.gather(*(sink.read_metrics(MetricsWindow.MONTH) for _ in range(2)))
        async with asyncio.timeout(10):
            assert await asyncio.to_thread(lambda: "ran") == "ran"
            [root, _child] = session(NOW)
            root.exported = Stream("support-2", "SupportAgent", "a1").exported
            await sink.append(root.exported, 0, root.items)
            stuck, queued = await reports
        assert isinstance(stuck, MetricsUnreadable) and "longer than 0.5 seconds" in stuck.error
        assert isinstance(queued, MetricsUnreadable) and "busy" in queued.error
    finally:
        release.set()
    monkeypatch.undo()
    assert isinstance(await sink.read_metrics(MetricsWindow.MONTH), MetricsReady)
    sink.close()


async def test_a_report_that_takes_too_long_is_interrupted(lake, monkeypatch):
    monkeypatch.setattr(ducklake, "READ_METRICS_TIMEOUT", timedelta(seconds=0.5))
    ended = threading.Event()

    def slow_report(con, *_args):
        try:
            con.execute("SELECT sum(a.range * b.range) FROM range(10000000) a, range(10000000) b")
        finally:
            ended.set()

    monkeypatch.setattr(ducklake_metrics, "read_report", slow_report)
    sink = DuckLakeEventSink.local(lake)
    async with asyncio.timeout(10):
        report = await sink.read_metrics(MetricsWindow.MONTH)
    assert isinstance(report, MetricsUnreadable) and "longer than" in report.error
    assert ended.is_set()
    sink.close()


def test_a_report_spills_to_a_directory_that_is_deleted_after_it(lake, monkeypatch):
    spilled: list[Path] = []

    def spilling_report(con, *_args):
        con.execute("SET memory_limit = '20MB'")
        con.execute(
            "CREATE TEMP TABLE big AS SELECT range AS n, hash(range) AS h FROM range(5000000)"
        )
        [directory] = con.execute("SELECT current_setting('temp_directory')").fetchone()
        spilled.extend(Path(directory).iterdir())
        return MetricsNoEvents(source="")

    monkeypatch.setattr(ducklake_metrics, "read_report", spilling_report)
    report = DuckLakeEventSink.local(lake)._read_metrics(MetricsWindow.MONTH, NOW)
    assert isinstance(report, MetricsNoEvents), report
    assert spilled and not any(file.parent.exists() for file in spilled)


def test_no_stored_string_reaches_the_text_of_a_statement(tmp_path, monkeypatch):
    """Exporting and reporting run the same SQL whatever the events say: strings are only ever
    bound as parameters, so none can be run as SQL."""
    open_lake = DuckLakeEventSink._open
    statements: list[str] = []
    monkeypatch.setattr(
        DuckLakeEventSink,
        "_open",
        lambda self, *args: RecordingConnection(open_lake(self, *args), statements),
    )

    def run(directory: Path, suffix: str) -> tuple[list[str], MetricsReady]:
        statements.clear()
        events = [
            stream.at(NOW - 2 * HOUR + 200, MessageHandlerEnd(output={"k": "v"}), turn=1)
            for stream in session(NOW - 2 * HOUR)
        ]
        write(directory, with_suffix(events, suffix))
        # Every window runs the same queries.
        report = DuckLakeEventSink.local(directory)._read_metrics(MetricsWindow.MONTH, NOW)
        assert isinstance(report, MetricsReady)
        return list(statements), report

    harmless_sql, harmless = run(tmp_path / "harmless", "-harmless")
    hostile_sql, attacked = run(tmp_path / "hostile", HOSTILE)

    assert len(hostile_sql) > 50
    assert hostile_sql == harmless_sql
    assert not any(HOSTILE in sql or "-harmless" in sql for sql in [*hostile_sql, *harmless_sql])
    # Every table is intact, and the strings come back as they were written.
    unpriced = {"cost_usd"}
    assert attacked.totals.model_dump(exclude=unpriced) == harmless.totals.model_dump(
        exclude=unpriced
    )
    assert [s.workflow_id for s in attacked.top_sessions] == ["support-1" + HOSTILE]
    assert {t.tool_name for t in attacked.tools} == {"lookup" + HOSTILE, "refund" + HOSTILE}
    assert {a.agent_type for a in attacked.agents} == {
        "SupportAgent" + HOSTILE,
        "WebReader" + HOSTILE,
    }
    assert [m.model for m in attacked.models] == [MODEL + HOSTILE]
    assert attacked.tools[0].top_error == "not found" + HOSTILE


def test_a_lake_path_with_quotes_stays_a_path(tmp_path):
    directory = tmp_path / "it's'); DROP TABLE events; --"
    write(directory, session(NOW - 2 * HOUR))
    report = DuckLakeEventSink.local(directory)._read_metrics(MetricsWindow.DAY, NOW)
    assert isinstance(report, MetricsReady) and report.totals.sessions == 1
