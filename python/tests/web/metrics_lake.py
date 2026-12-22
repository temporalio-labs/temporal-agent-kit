# ABOUTME: Fills a local event lake with a month of made-up sessions (agents, models, tools,
# approvals, subagents, errors) for the metrics tests and for looking at the metrics page.
"""Seed a local event lake with synthetic sessions.

Run it to see the console's metrics page with data, then run any agent's worker, which reads the
page from its sink, with the same directory:

    bazel run //python/tests/web:seed_metrics_lake -- /tmp/agent-kit-demo-lake
    AGENT_KIT_EVENTS_DIR=/tmp/agent-kit-demo-lake just worker

The sessions are deterministic for a given seed and ``now``.
"""

from __future__ import annotations

import argparse
import asyncio
import random
import time
from dataclasses import dataclass, field
from pathlib import Path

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
    StreamItem,
    StreamKey,
)
from tests.duckdb_extensions import install_pinned_duckdb_extensions

NAMESPACE = "default"
DAY = 86_400.0


@dataclass(frozen=True)
class _Tool:
    name: str
    latency: tuple[float, float]
    error_rate: float
    errors: tuple[str, ...] = ()
    approval: bool = False


@dataclass(frozen=True)
class _Agent:
    agent_type: str
    handler: str
    model: str
    tools: tuple[_Tool, ...]
    weight: float
    subagent: str | None = None


_SEARCH = _Tool("search_docs", (0.2, 1.5), 0.02, ("index timeout",))
_ORDER = _Tool("lookup_order", (0.1, 0.6), 0.05, ("order not found", "upstream 503"))
_REFUND = _Tool("issue_refund", (0.5, 2.0), 0.08, ("refund limit exceeded",), approval=True)
_FETCH = _Tool("fetch_url", (0.4, 6.0), 0.12, ("HTTP 404", "connection reset", "HTTP 404"))
_SQL = _Tool("run_sql", (0.3, 4.0), 0.15, ("syntax error at or near", "relation does not exist"))
_SHELL = _Tool(
    "run_tests", (5.0, 40.0), 0.2, ("3 tests failed", "timeout after 30s"), approval=True
)

_AGENTS = {
    "SupportAgent": _Agent(
        "SupportAgent", "ask", "openai/gpt-4o-mini", (_SEARCH, _ORDER, _REFUND), 0.45
    ),
    "ResearchAgent": _Agent(
        "ResearchAgent",
        "research",
        "anthropic/claude-sonnet-4-5",
        (_SEARCH, _FETCH),
        0.25,
        subagent="WebReader",
    ),
    "AnalystAgent": _Agent(
        "AnalystAgent", "analyze", "google/gemini-2.5-pro", (_SQL, _SEARCH), 0.18
    ),
    "CodeReviewer": _Agent(
        "CodeReviewer",
        "review",
        "anthropic/claude-sonnet-4-5",
        (_SHELL, _SEARCH),
        0.12,
        subagent="WebReader",
    ),
    "WebReader": _Agent("WebReader", "read", "openai/gpt-4o-mini", (_FETCH,), 0.0),
}


@dataclass
class _Stream:
    key: StreamKey
    agent: _Agent
    agent_id: str
    items: list[StreamItem] = field(default_factory=list)
    turns: int = 0
    subagents: dict[str, _Stream] = field(default_factory=dict)

    def add(
        self, payload: AgentStreamItem, at: float, *, turn: int | None, message_id: str | None
    ) -> None:
        event = AgentEvent(
            agent_id=self.agent_id,
            turn_id=f"{self.key.workflow_id}-turn-{turn}" if turn else "",
            turn_number=turn or 0,
            message_id=message_id,
            timestamp=at,
            event=payload,
        )
        self.items.append(StreamItem(event=event, position=len(self.items)))


class _Seeder:
    def __init__(self, rng: random.Random) -> None:
        self.rng = rng
        self.streams: list[_Stream] = []
        self.ids = 0

    def next_id(self, prefix: str) -> str:
        self.ids += 1
        return f"{prefix}-{self.ids:05d}"

    def session(self, agent: _Agent, opened_at: float) -> None:
        workflow_id = self.next_id(agent.agent_type.lower())
        root = _Stream(
            key=StreamKey(
                namespace=NAMESPACE,
                workflow_id=workflow_id,
                first_execution_run_id=f"{workflow_id}-run",
            ),
            agent=agent,
            agent_id="a1",
        )
        self.streams.append(root)
        at = opened_at
        for _ in range(self.rng.choice((1, 1, 2, 2, 3, 4, 6))):
            at = self.turn(root, at) + self.rng.uniform(20, 900)

    def turn(self, stream: _Stream, at: float) -> float:
        """Run one turn of ``stream`` from ``at``; return when it ended."""
        rng = self.rng
        stream.turns += 1
        turn = stream.turns
        message_id = f"{stream.key.workflow_id}-msg-{turn}"
        agent = stream.agent
        stream.add(
            MessageAccepted(
                handler=agent.handler,
                payload={"text": "…"},
                disposition=MessageDisposition.OPENED,
            ),
            at,
            turn=turn,
            message_id=message_id,
        )
        stream.add(TurnStarted(), at, turn=turn, message_id=None)
        at += rng.uniform(0.01, 0.3)
        stream.add(MessageHandlerStart(), at, turn=turn, message_id=message_id)
        context = rng.randint(1_500, 6_000)
        calls = rng.choice((1, 2, 2, 3, 3, 4, 5, 7))
        failed = False
        for call in range(calls):
            interaction = f"{message_id}-m{call}"
            stream.add(
                ModelInteractionStarted(model_interaction_id=interaction, model=agent.model),
                at,
                turn=turn,
                message_id=message_id,
            )
            at += rng.lognormvariate(0.6, 0.6)
            output = rng.randint(80, 900)
            cached = int(context * rng.uniform(0.3, 0.85)) if call > 0 else 0
            thought = rng.randint(100, 1_500) if "gemini" in agent.model else None
            usage = (
                None
                if rng.random() < 0.01
                else TokenUsage(
                    input_tokens=context,
                    output_tokens=output,
                    cached_tokens=cached,
                    thought_tokens=thought,
                    total_tokens=context + output + (thought or 0),
                )
            )
            stream.add(
                ModelInteractionEnded(
                    model_interaction_id=interaction, model=agent.model, usage=usage
                ),
                at,
                turn=turn,
                message_id=message_id,
            )
            context += output + rng.randint(200, 1_200)
            if call == calls - 1:
                break
            for k in range(rng.choice((1, 1, 1, 2, 3))):
                at = self.tool_call(
                    stream,
                    rng.choice(agent.tools),
                    f"{interaction}-t{k}",
                    interaction,
                    at,
                    turn,
                    message_id,
                )
            if agent.subagent and rng.random() < 0.35:
                at = self.dispatch(stream, _AGENTS[agent.subagent], at, turn, message_id)
        if rng.random() < 0.03:
            failed = True
        at += rng.uniform(0.01, 0.2)
        stream.add(
            MessageHandlerError(message="model returned no reply")
            if failed
            else MessageHandlerEnd(output={"text": "done"}),
            at,
            turn=turn,
            message_id=message_id,
        )
        stream.add(TurnEnded(), at, turn=turn, message_id=None)
        return at

    def tool_call(
        self,
        stream: _Stream,
        tool: _Tool,
        tool_id: str,
        interaction: str,
        at: float,
        turn: int,
        message_id: str,
    ) -> float:
        rng = self.rng
        tool_input = {"q": "…"}
        stream.add(
            ToolRequested(
                model_interaction_id=interaction,
                tool_id=tool_id,
                tool_name=tool.name,
                tool_input=tool_input,
            ),
            at,
            turn=turn,
            message_id=message_id,
        )
        if tool.approval:
            stream.add(
                ToolApprovalRequested(tool_id=tool_id, tool_name=tool.name, tool_input=tool_input),
                at,
                turn=turn,
                message_id=message_id,
            )
            at += rng.lognormvariate(2.5, 1.0)
            approved = rng.random() > 0.15
            stream.add(
                ToolApprovalResolved(
                    tool_id=tool_id,
                    tool_name=tool.name,
                    approved=approved,
                    reason=None if approved else "not this one",
                ),
                at,
                turn=turn,
                message_id=None,
            )
            if not approved:
                return at
        stream.add(
            ToolStartEvent(tool_id=tool_id, tool_name=tool.name, tool_input=tool_input),
            at,
            turn=turn,
            message_id=message_id,
        )
        at += rng.uniform(*tool.latency) * rng.lognormvariate(0, 0.4)
        stream.add(
            ToolErrorEvent(tool_id=tool_id, tool_name=tool.name, message=rng.choice(tool.errors))
            if tool.errors and rng.random() < tool.error_rate
            else ToolEndEvent(tool_id=tool_id, tool_name=tool.name, tool_output={"ok": True}),
            at,
            turn=turn,
            message_id=message_id,
        )
        return at

    def dispatch(
        self, parent: _Stream, agent: _Agent, at: float, turn: int, message_id: str
    ) -> float:
        rng = self.rng
        if parent.subagents and rng.random() < 0.5:
            child = rng.choice(list(parent.subagents.values()))
        else:
            workflow_id = self.next_id(f"{parent.key.workflow_id}-{agent.agent_type.lower()}")
            child = _Stream(
                key=StreamKey(
                    namespace=NAMESPACE,
                    workflow_id=workflow_id,
                    first_execution_run_id=f"{workflow_id}-run",
                ),
                agent=agent,
                agent_id=f"{parent.agent_id}-c{len(parent.subagents) + 1}",
            )
            parent.subagents[workflow_id] = child
            self.streams.append(child)
            parent.add(
                SubagentStarted(
                    subagent_id=child.agent_id, agent_key=agent.agent_type, workflow_id=workflow_id
                ),
                at,
                turn=turn,
                message_id=message_id,
            )
        common = {
            "subagent_id": child.agent_id,
            "agent_key": agent.agent_type,
            "workflow_id": child.key.workflow_id,
            "handler": agent.handler,
            "subagent_turn": child.turns + 1,
        }
        parent.add(
            SubagentMessageSent(**common, from_offset=len(child.items)),
            at,
            turn=turn,
            message_id=message_id,
        )
        ended = self.turn(child, at + rng.uniform(0.05, 0.4))
        at = ended + rng.uniform(0.05, 0.4)
        parent.add(
            SubagentReplyReceived(**common, outcome="ok"), at, turn=turn, message_id=message_id
        )
        return at


def seed_metrics_lake(
    directory: Path, *, now: float, sessions: int = 160, recent: int = 12, seed: int = 7
) -> None:
    """Write ``sessions`` sessions opened over the 30 days before ``now`` into the local lake in
    ``directory``, busier on weekdays and in working hours, and ``recent`` more opened in the last
    hour, as a burst from an experiment would be. Turns that would end after ``now`` are still
    running."""
    rng = random.Random(seed)
    seeder = _Seeder(rng)
    agents = [a for a in _AGENTS.values() if a.weight > 0]
    opened: list[float] = []
    while len(opened) < sessions:
        at = now - rng.uniform(0.02, 30) * DAY
        hour = (at % DAY) / 3_600
        weekday = int(at // DAY + 4) % 7 < 5
        busy = (0.35 + 0.65 * (9 <= hour <= 19)) * (1.0 if weekday else 0.4)
        # Busier toward now, as a deployment that is being adopted is.
        if rng.random() < busy * (0.45 + 0.55 * (1 - (now - at) / (30 * DAY))):
            opened.append(at)
    opened += [now - rng.uniform(60, 3_600) for _ in range(recent)]
    for at in sorted(opened):
        agent = rng.choices(agents, weights=[a.weight for a in agents])[0]
        seeder.session(agent, at)
    # Keep the made-up history in the past; a turn still running is one with no end yet.
    last = seeder.streams[-1]
    while last.items and last.items[-1].event.event.type == "turn_end":
        last.items.pop()

    async def write() -> None:
        sink = DuckLakeEventSink.local(directory)
        try:
            for stream in seeder.streams:
                kept = [item for item in stream.items if item.event.timestamp <= now]
                exported = ExportedStream(key=stream.key, agent_type=stream.agent.agent_type)
                for start in range(0, len(kept), 500):
                    await sink.append(exported, start, kept[start : start + 500])
        finally:
            sink.close()

    asyncio.run(write())


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("directory", type=Path, help="The lake's directory; created if missing.")
    parser.add_argument("--sessions", type=int, default=160)
    parser.add_argument("--recent", type=int, default=12, help="More sessions in the last hour.")
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args()
    install_pinned_duckdb_extensions()
    seed_metrics_lake(
        args.directory, now=time.time(), sessions=args.sessions, recent=args.recent, seed=args.seed
    )
    print(f"Seeded {args.sessions} sessions into {args.directory}")


if __name__ == "__main__":
    main()
