"""What an agent keeps about the boards it is on, published as its ``board_links`` state.

The toolset reads it for what the model never has to handle: its cursors.
"""

from __future__ import annotations

from pydantic import Field
from temporalio import workflow

from temporal_agent_kit.state import AgentState

with workflow.unsafe.imports_passed_through():
    from temporal_agent_kit.boards.models import BoardFilter, EventKind

BOARD_LINKS_STATE = "board_links"


class WatchedEvents(AgentState):
    """Which events an agent asked for. ``kinds`` is ``None`` for a read, which shows every kind;
    a filter that matched is one it has seen everything for, up to the match."""

    task_id: str | None = None
    labels: dict[str, str] = Field(default_factory=dict)
    kinds: list[EventKind] | None = None
    include_own: bool = True

    @classmethod
    def of(cls, filter: BoardFilter) -> WatchedEvents:
        return cls(
            task_id=filter.task_id,
            labels=dict(filter.labels),
            kinds=sorted(filter.matched_kinds),
            include_own=filter.include_own,
        )

    def covers(self, other: WatchedEvents) -> bool:
        """Whether every event ``other`` matches is one this matches too."""
        if self.task_id is not None and self.task_id != other.task_id:
            return False
        if self.kinds is not None and (
            other.kinds is None or not set(other.kinds) <= set(self.kinds)
        ):
            return False
        return (self.include_own or not other.include_own) and (
            self.labels.items() <= other.labels.items()
        )


class SeenUpTo(AgentState):
    events: WatchedEvents
    seq: int


class OutstandingWait(AgentState):
    """A wait whose turn has ended. The agent's handler gets its result."""

    wait_id: str
    events: WatchedEvents


class BoardLink(AgentState):
    """One board an agent is on. ``identity`` is ``None`` if it is closed, so that the agent can
    read it but isn't on it."""

    identity: str | None = None
    seen: list[SeenUpTo] = Field(default_factory=list)
    waits: list[OutstandingWait] = Field(default_factory=list)


class BoardLinks(AgentState):
    """Every board an agent is on, by board id."""

    boards: dict[str, BoardLink] = Field(default_factory=dict)


def seen_up_to(link: BoardLink, events: WatchedEvents) -> int:
    """The last ``seq`` by which the agent has seen everything ``events`` matches."""
    return max((seen.seq for seen in link.seen if seen.events.covers(events)), default=0)


def with_seen(link: BoardLink, events: WatchedEvents, seq: int) -> list[SeenUpTo]:
    """``link.seen`` once the agent has seen everything ``events`` matches up to ``seq``, less
    what that makes redundant."""
    if seq <= seen_up_to(link, events):
        return list(link.seen)
    kept = [s for s in link.seen if s.seq > seq or not events.covers(s.events)]
    return [*kept, SeenUpTo(events=events, seq=seq)]
