"""How far an agent has read a board, which its model never has to keep track of."""

from __future__ import annotations

from collections.abc import Sequence

from pydantic import BaseModel, ConfigDict, Field
from temporalio import workflow

with workflow.unsafe.imports_passed_through():
    from temporal_agent_kit.boards.models import BoardFilter, EventKind


class WatchedEvents(BaseModel):
    """Which events an agent asked for. ``kinds`` is ``None`` for a read, which shows every kind;
    a filter that matched is one it has seen everything for, up to the match."""

    model_config = ConfigDict(frozen=True)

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


class SeenUpTo(BaseModel):
    model_config = ConfigDict(frozen=True)

    events: WatchedEvents
    seq: int


def seen_up_to(seen: Sequence[SeenUpTo], events: WatchedEvents) -> int:
    """The last ``seq`` by which the agent has seen everything ``events`` matches."""
    return max((s.seq for s in seen if s.events.covers(events)), default=0)


def with_seen(seen: Sequence[SeenUpTo], events: WatchedEvents, seq: int) -> list[SeenUpTo]:
    """``seen`` once the agent has seen everything ``events`` matches up to ``seq``, less what
    that makes redundant."""
    if seq <= seen_up_to(seen, events):
        return list(seen)
    kept = [s for s in seen if s.seq > seq or not events.covers(s.events)]
    return [*kept, SeenUpTo(events=events, seq=seq)]
