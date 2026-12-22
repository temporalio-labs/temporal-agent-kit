# ABOUTME: Tests for the DuckLake event sink: per-type rows, idempotent appends, turn links, the
# span views over a hand-built session, comments in the catalog, and how the default lake and an
# explicitly configured one treat a lake written in another sink schema version's layout.

from __future__ import annotations

import asyncio
import json
import threading
from collections.abc import Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import duckdb
import pytest

from temporal_agent_kit.agent_protocol import (
    AgentEvent,
    AgentStateSnapshot,
    AgentStreamItem,
    MessageAccepted,
    MessageDisposition,
    MessageHandlerEnd,
    MessageHandlerError,
    MessageHandlerStart,
    ModelInteractionEnded,
    ModelInteractionStarted,
    SteeringDropped,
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
    EVENTS_DIR_ENV,
    DuckLakeEventSink,
    ExportedStream,
    StreamItem,
    StreamKey,
)
from temporal_agent_kit.event_export.sink_schema import SCHEMA_VERSION_TABLE

NAMESPACE = "default"


def stream(workflow_id: str, run: str = "run-1", agent_type: str = "ProbeAgent") -> ExportedStream:
    return ExportedStream(
        key=StreamKey(namespace=NAMESPACE, workflow_id=workflow_id, first_execution_run_id=run),
        agent_type=agent_type,
    )


class Events:
    """Builds one agent's stream: each event gets the next position and a later timestamp."""

    def __init__(self, agent_id: str) -> None:
        self.agent_id = agent_id
        self.items: list[StreamItem] = []

    def add(
        self, payload: AgentStreamItem, *, turn: int = 1, message_id: str | None = "msg-1"
    ) -> Events:
        position = len(self.items)
        event = AgentEvent(
            agent_id=self.agent_id,
            turn_id=f"{self.agent_id}-turn-{turn}" if turn else "",
            turn_number=turn,
            message_id=message_id,
            timestamp=1_700_000_000 + position,
            event=payload,
        )
        self.items.append(StreamItem(event=event, position=position))
        return self


@pytest.fixture
def lake_dir(tmp_path: Path) -> Path:
    return tmp_path / "lake"


@pytest.fixture
def sink(lake_dir: Path) -> Iterator[DuckLakeEventSink]:
    sink = DuckLakeEventSink.local(lake_dir)
    yield sink
    sink.close()


def query(lake_dir: Path, sql: str, params: Sequence[Any] = ()) -> list[tuple[Any, ...]]:
    """Run ``sql`` against the lake in ``lake_dir`` from a reader of its own."""
    with duckdb.connect() as con:
        con.execute(
            f"ATTACH 'ducklake:sqlite:{lake_dir / 'catalog.sqlite'}' AS lake (READ_ONLY)"
        )
        con.execute("USE lake")
        return con.execute(sql, list(params)).fetchall()


def one_turn(agent_id: str = "a1") -> Events:
    return (
        Events(agent_id)
        .add(AgentStateSnapshot(state_id="plan", version=1, value={"goal": None}), turn=0, message_id=None)
        .add(
            MessageAccepted(
                handler="ask", payload={"text": "hi"}, disposition=MessageDisposition.OPENED
            )
        )
        .add(TurnStarted(), message_id=None)
        .add(MessageHandlerStart())
        .add(ToolStartEvent(tool_id="t1", tool_name="lookup", tool_input={"q": "x"}))
        .add(ToolEndEvent(tool_id="t1", tool_name="lookup", tool_output={"answer": 42}))
        .add(MessageHandlerEnd(output={"text": "done"}))
        .add(TurnEnded(), message_id=None)
    )


async def test_a_page_lands_in_events_and_in_each_event_types_table(sink, lake_dir):
    events = one_turn()
    await sink.append(stream("wf-1"), 0, events.items)
    sink.close()

    assert query(lake_dir, "SELECT seq, position, type FROM events ORDER BY seq") == [
        (0, 0, "state_snapshot"),
        (1, 1, "message_accepted"),
        (2, 2, "turn_started"),
        (3, 3, "message_handler_start"),
        (4, 4, "tool_start"),
        (5, 5, "tool_end"),
        (6, 6, "message_handler_end"),
        (7, 7, "turn_end"),
    ]
    [tool_end] = query(
        lake_dir,
        "SELECT namespace, workflow_id, first_execution_run_id, agent_id, agent_type, turn_id, "
        "turn_number, message_id, tool_id, tool_name, tool_output FROM tool_end",
    )
    assert tool_end[:10] == (
        NAMESPACE, "wf-1", "run-1", "a1", "ProbeAgent", "a1-turn-1", 1, "msg-1", "t1", "lookup",
    )
    assert json.loads(tool_end[10]) == {"answer": 42}
    # An event published outside any turn has no turn, rather than turn "" number 0.
    assert query(lake_dir, "SELECT turn_id, turn_number, state_id FROM state_snapshot") == [
        (None, None, "plan")
    ]


async def test_appending_a_range_again_stores_only_what_was_missing(sink, lake_dir):
    events = one_turn()
    await sink.append(stream("wf-1"), 0, events.items[:5])
    await sink.append(stream("wf-1"), 0, events.items[:5])
    # A retry that overlaps what is stored and carries on past it.
    await sink.append(stream("wf-1"), 3, events.items[3:])
    # The same seqs in another stream are other events.
    await sink.append(stream("wf-1", run="run-2"), 0, events.items[:2])
    sink.close()

    assert query(
        lake_dir,
        "SELECT first_execution_run_id, count(*), count(DISTINCT seq) FROM events "
        "GROUP BY ALL ORDER BY ALL",
    ) == [("run-1", 8, 8), ("run-2", 2, 2)]
    assert query(lake_dir, "SELECT count(*) FROM tool_start") == [(1,)]


async def test_a_subagent_turn_keeps_the_link_of_its_first_dispatch(sink, lake_dir):
    sent = SubagentMessageSent(
        subagent_id="a1-c1",
        agent_key="child",
        workflow_id="child-wf",
        handler="ask",
        subagent_turn=1,
        from_offset=0,
    )
    events = Events("a1").add(TurnStarted(), message_id=None).add(sent).add(sent)
    await sink.append(stream("wf-1"), 0, events.items)
    sink.close()

    assert query(lake_dir, "SELECT count(*) FROM subagent_message_sent") == [(2,)]
    assert query(
        lake_dir,
        "SELECT child_workflow_id, child_agent_id, child_turn_number, parent_workflow_id, "
        "parent_agent_id, parent_turn_id, parent_turn_number, parent_seq FROM turn_links",
    ) == [("child-wf", "a1-c1", 1, "wf-1", "a1", "a1-turn-1", 1, 1)]
    assert query(lake_dir, "SELECT count(*) FROM subagent_turns") == [(1,)]


async def test_the_span_views_pair_the_events_of_each_span(sink, lake_dir):
    usage = TokenUsage(input_tokens=10, output_tokens=5, total_tokens=15)
    root = (
        Events("a1")
        .add(MessageAccepted(handler="ask", payload={}, disposition=MessageDisposition.OPENED))
        .add(TurnStarted(), message_id=None)
        .add(MessageHandlerStart())
        .add(ModelInteractionStarted(model_interaction_id="m1", model="gpt"))
        .add(ToolRequested(model_interaction_id="m1", tool_id="t1", tool_name="refund", tool_input={"n": 1}))
        .add(ModelInteractionEnded(model_interaction_id="m1", model="gpt", usage=usage))
        .add(ToolApprovalRequested(tool_id="t1", tool_name="refund", tool_input={"n": 1}))
        .add(
            ToolApprovalResolved(tool_id="t1", tool_name="refund", approved=True, reason="ok"),
            message_id=None,
        )
        .add(ToolStartEvent(tool_id="t1", tool_name="refund", tool_input={"n": 1}))
        .add(ToolEndEvent(tool_id="t1", tool_name="refund", tool_output="refunded"))
        .add(ToolStartEvent(tool_id="t2", tool_name="echo", tool_input={}))
        .add(ToolErrorEvent(tool_id="t2", tool_name="echo", message="boom"))
        .add(SubagentStarted(subagent_id="a1-c1", agent_key="child", workflow_id="child-wf"))
        .add(
            SubagentMessageSent(
                subagent_id="a1-c1", agent_key="child", workflow_id="child-wf",
                handler="ask", subagent_turn=1, from_offset=0,
            )
        )
        .add(
            SubagentReplyReceived(
                subagent_id="a1-c1", agent_key="child", workflow_id="child-wf",
                handler="ask", subagent_turn=1, outcome="ok",
            )
        )
        .add(MessageHandlerEnd(output={"text": "done"}))
        .add(TurnEnded(), message_id=None)
    )
    child = (
        Events("a1-c1")
        .add(MessageAccepted(handler="ask", payload={}, disposition=MessageDisposition.OPENED))
        .add(TurnStarted(), message_id=None)
        .add(MessageHandlerStart())
        .add(SubagentStarted(subagent_id="a1-c1-g1", agent_key="grandchild", workflow_id="grandchild-wf"))
        .add(
            SubagentMessageSent(
                subagent_id="a1-c1-g1", agent_key="grandchild", workflow_id="grandchild-wf",
                handler="ask", subagent_turn=1, from_offset=0,
            )
        )
        .add(MessageHandlerError(message="child failed"))
        .add(TurnEnded(), message_id=None)
    )
    grandchild = Events("a1-c1-g1").add(TurnStarted(), message_id=None).add(TurnEnded(), message_id=None)
    # A subagent whose parent's dispatch is not in the sink yet.
    orphan = Events("a1-c2").add(TurnStarted(), message_id=None)
    await sink.append(stream("wf-1"), 0, root.items)
    await sink.append(stream("child-wf", run="child-run"), 0, child.items)
    await sink.append(stream("grandchild-wf", run="gc-run"), 0, grandchild.items)
    await sink.append(stream("orphan-wf", run="o-run"), 0, orphan.items)
    await sink.append(
        stream("wf-1"),
        len(root.items),
        [
            StreamItem(
                event=AgentEvent(
                    agent_id="a1", turn_id="a1-turn-2", turn_number=2, message_id="msg-2",
                    timestamp=1_700_000_100,
                    event=SubagentStarted(subagent_id="a1-c2", agent_key="child", workflow_id="orphan-wf"),
                ),
                position=len(root.items),
            )
        ],
    )
    sink.close()

    assert query(
        lake_dir,
        "SELECT workflow_id, turn_number, end_seq IS NOT NULL, epoch(duration) FROM turns ORDER BY ALL",
    ) == [
        ("child-wf", 1, True, 5.0),
        ("grandchild-wf", 1, True, 1.0),
        ("orphan-wf", 1, False, None),
        ("wf-1", 1, True, 15.0),
    ]
    assert query(lake_dir, "SELECT workflow_id, handler, outcome, error FROM messages ORDER BY ALL") == [
        ("child-wf", "ask", "error", "child failed"),
        ("wf-1", "ask", "ok", None),
    ]
    assert query(
        lake_dir,
        "SELECT model_interaction_id, model, outcome, usage_input_tokens, usage_total_tokens "
        "FROM model_calls",
    ) == [("m1", "gpt", "ended", 10, 15)]
    assert query(
        lake_dir,
        "SELECT tool_id, tool_name, model_interaction_id, outcome, tool_output, error, "
        "requested_at IS NOT NULL FROM tool_calls ORDER BY tool_id",
    ) == [
        ("t1", "refund", "m1", "ok", '"refunded"', None, True),
        ("t2", "echo", None, "error", None, "boom", False),
    ]
    assert query(lake_dir, "SELECT tool_id, outcome, reason FROM approvals") == [("t1", "approved", "ok")]
    assert query(
        lake_dir,
        "SELECT parent_workflow_id, subagent_workflow_id, subagent_turn, outcome, "
        "subagent_turn_id, subagent_first_execution_run_id FROM subagent_turns ORDER BY ALL",
    ) == [
        ("child-wf", "grandchild-wf", 1, None, "a1-c1-g1-turn-1", "gc-run"),
        ("wf-1", "child-wf", 1, "ok", "a1-c1-turn-1", "child-run"),
    ]
    assert query(
        lake_dir,
        "SELECT workflow_id, turn_id, session_workflow_id, session_first_execution_run_id, "
        "root_turn_id, ancestor_turn_ids, depth FROM turn_ancestry ORDER BY workflow_id",
    ) == [
        ("child-wf", "a1-c1-turn-1", "wf-1", "run-1", "a1-turn-1", ["a1-turn-1"], 1),
        (
            "grandchild-wf", "a1-c1-g1-turn-1", "wf-1", "run-1", "a1-turn-1",
            ["a1-turn-1", "a1-c1-turn-1"], 2,
        ),
        ("orphan-wf", "a1-c2-turn-1", None, None, None, None, None),
        ("wf-1", "a1-turn-1", "wf-1", "run-1", "a1-turn-1", [], 0),
    ]


async def test_the_catalog_documents_every_table_and_column(sink, lake_dir):
    await sink.append(stream("wf-1"), 0, one_turn().items)
    sink.close()

    [(table_comment,)] = query(
        lake_dir, "SELECT comment FROM duckdb_tables() WHERE table_name = 'tool_end'"
    )
    assert table_comment
    undocumented = query(
        lake_dir,
        "SELECT table_name, column_name FROM duckdb_columns() "
        "WHERE database_name = 'lake' AND (comment IS NULL OR comment = '') "
        "AND table_name NOT IN (SELECT view_name FROM duckdb_views())",
    )
    assert undocumented == []
    assert query(lake_dir, "SELECT count(*) FROM duckdb_views() WHERE comment IS NULL AND database_name = 'lake'") == [(0,)]


@pytest.mark.parametrize("inlining_row_limit", [1000, 0], ids=["in_the_catalog", "in_parquet"])
async def test_text_that_looks_like_sql_is_stored_as_text(tmp_path, inlining_row_limit):
    # DuckLake writes small appends into its catalog with SQL of its own, so this covers its
    # quoting as well as the sink's.
    hostile = [
        "'); DROP TABLE events; --",
        "' || (SELECT 1) || '",
        "\\'",
        "\\",
        '"',
        "$$?$1",
        "/*",
        "a\x00b'; DROP TABLE events; --",
    ]
    directory = tmp_path / "it's a \"lake\"; --"
    sink = DuckLakeEventSink.local(directory, inlining_row_limit=inlining_row_limit)
    for text in hostile:
        events = (
            Events(text)
            .add(
                MessageAccepted(
                    handler=text, payload={text: text}, disposition=MessageDisposition.OPENED
                ),
                message_id=text,
            )
            .add(ToolErrorEvent(tool_id=text, tool_name=text, message=text))
            .add(SteeringDropped(steering_ids=[text, "other"]))
        )
        await sink.append(stream(text, run=text, agent_type=text), 0, events.items)
    # Read back through the sink's own connection: a reader's ATTACH is not under test.
    con = sink._connect()

    def by_workflow(columns: str, table: str) -> dict[str, tuple[Any, ...]]:
        rows = con.execute(f"SELECT workflow_id, {columns} FROM {table}").fetchall()
        assert len(rows) == len(hostile)
        return {row[0]: row[1:] for row in rows}

    accepted = by_workflow("agent_id, agent_type, message_id, handler, payload", "message_accepted")
    errors = by_workflow("tool_id, tool_name, message", "tool_error")
    dropped = by_workflow("steering_ids", "steering_dropped")
    for text in hostile:
        assert accepted[text][:4] == (text,) * 4
        assert json.loads(accepted[text][4]) == {text: text}
        assert errors[text] == (text,) * 3
        assert dropped[text] == ([text, "other"],)
    sink.close()


async def test_several_writers_share_one_new_lake(lake_dir):
    # Each sink has a connection of its own, as each worker process does: they race to create
    # the tables and then to append, and the SQLite catalog lets one write at a time.
    sinks = [DuckLakeEventSink.local(lake_dir) for _ in range(4)]

    async def write(n: int, sink: DuckLakeEventSink) -> None:
        for i in range(5):
            await sink.append(stream(f"wf-{n}-{i}"), 0, one_turn().items)

    await asyncio.gather(*(write(n, sink) for n, sink in enumerate(sinks)))
    for sink in sinks:
        sink.close()

    assert query(lake_dir, "SELECT count(*), count(DISTINCT workflow_id) FROM events") == [
        (4 * 5 * len(one_turn().items), 4 * 5)
    ]
    assert query(lake_dir, f"SELECT count(*) FROM {SCHEMA_VERSION_TABLE}") == [(1,)]


async def test_a_stalled_lake_leaves_the_event_loops_threads_free(sink, lake_dir, monkeypatch):
    asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(max_workers=1))
    stalled, release = threading.Event(), threading.Event()
    connect = sink._connect

    def stall() -> duckdb.DuckDBPyConnection:
        stalled.set()
        release.wait()
        return connect()

    monkeypatch.setattr(sink, "_connect", stall)
    appends = [
        asyncio.create_task(sink.append(stream(f"wf-{n}"), 0, one_turn().items)) for n in range(3)
    ]
    try:
        async with asyncio.timeout(10):
            while not stalled.is_set():
                await asyncio.sleep(0.01)
            assert await asyncio.to_thread(lambda: "ran") == "ran"
    finally:
        release.set()
    await asyncio.gather(*appends)

    assert query(lake_dir, "SELECT count(DISTINCT workflow_id) FROM events") == [(3,)]


def _set_version(lake_dir: Path, version: str) -> None:
    with duckdb.connect() as con:
        con.execute(f"ATTACH 'ducklake:sqlite:{lake_dir / 'catalog.sqlite'}' AS lake")
        con.execute(f"UPDATE lake.{SCHEMA_VERSION_TABLE} SET version = ?", [version])
        con.execute("ALTER TABLE lake.tool_end DROP COLUMN tool_output")


async def test_the_default_lake_starts_again_when_written_in_another_layout(tmp_path, monkeypatch):
    monkeypatch.setenv(EVENTS_DIR_ENV, str(tmp_path / "default"))
    first = DuckLakeEventSink.default()
    await first.append(stream("wf-1"), 0, one_turn().items)
    first.close()
    _set_version(tmp_path / "default", "an-older-layout")

    second = DuckLakeEventSink.default()
    await second.append(stream("wf-2"), 0, one_turn().items[:2])
    second.close()

    assert query(tmp_path / "default", "SELECT DISTINCT workflow_id FROM events") == [("wf-2",)]
    assert ("tool_output",) in query(
        tmp_path / "default",
        "SELECT column_name FROM duckdb_columns() WHERE table_name = 'tool_end'",
    )


async def test_a_lake_given_explicitly_keeps_its_rows_and_gains_missing_columns(lake_dir):
    first = DuckLakeEventSink.local(lake_dir)
    await first.append(stream("wf-1"), 0, one_turn().items)
    first.close()
    _set_version(lake_dir, "an-older-layout")

    second = DuckLakeEventSink.local(lake_dir)
    await second.append(stream("wf-2"), 0, one_turn().items)
    second.close()

    assert query(lake_dir, "SELECT workflow_id, tool_output FROM tool_end ORDER BY ALL") == [
        ("wf-1", None),
        ("wf-2", '{"answer":42}'),
    ]
