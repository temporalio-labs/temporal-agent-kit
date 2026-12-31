# ABOUTME: Writes conformance/boards/fold.jsonl: a made-up board's log, a line for each event as the
# console gets it, with the board as Python's fold has it after that event. The console works a
# board out from its log in TypeScript, and its tests compare it with these.

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, get_args

from temporal_agent_kit.boards.fold import BoardState, apply_event
from temporal_agent_kit.boards.models import (
    Author,
    BoardCaller,
    BoardClosed,
    BoardCreated,
    BoardFilter,
    BoardReopened,
    CommentPosted,
    EventBody,
    EventKind,
    LabelChange,
    LabelsChanged,
    LogEvent,
    MemberJoined,
    Retention,
    Source,
    TaskAssigned,
    TaskBlocked,
    TaskCanceled,
    TaskCreated,
    TaskFinished,
    TaskReady,
    TaskUpdated,
    WaitExpired,
    WaitResolved,
    WaitStarted,
)
from temporal_agent_kit.boards.views import ViewedEvent

START = datetime(2026, 1, 5, 9, tzinfo=UTC)
CODE = Author(source=Source.CODE, identity="code")
SYSTEM = Author(source=Source.SYSTEM, identity="system")


def agent(name: str, parent: str | None = None) -> Author:
    caller = BoardCaller(
        namespace="default",
        workflow_id=f"wf-{name}",
        first_execution_run_id=f"run-{name}",
        agent_id=name,
        agent_type="Member",
        parent_workflow_id=parent,
    )
    return Author(source=Source.AGENT, identity=name, agent=caller)


ANA, BEN = agent("ana"), agent("ben", parent="wf-ana")

LOG: list[tuple[Author, Any]] = [
    (ANA, BoardCreated(retention=Retention())),
    (ANA, MemberJoined()),
    (BEN, MemberJoined()),
    (ANA, TaskCreated(task_id="t1", title="Find it", description="Why?", labels={"area": "api"})),
    (SYSTEM, TaskReady(task_id="t1")),
    (ANA, TaskCreated(task_id="t2", title="Fix it", description="", needs=("t1",))),
    (ANA, WaitStarted(wait_id="w1", filter=BoardFilter(task_id="t1"), after=6)),
    (
        ANA,
        WaitStarted(
            wait_id="w2",
            filter=BoardFilter(kinds=(EventKind.TASK_FINISHED,), labels={"area": "api"}),
            after=6,
        ),
    ),
    (BEN, TaskAssigned(task_id="t1", previous=None, assignee="ben")),
    (SYSTEM, WaitResolved(wait_id="w1", event_seq=9)),
    (ANA, WaitStarted(wait_id="w3", filter=BoardFilter(task_id="t1"), after=9, notify=True)),
    (BEN, CommentPosted(task_id="t1", comment_id="c12", text="Looking")),
    (BEN, TaskAssigned(task_id="t1", previous="ben", assignee="ana")),
    (ANA, TaskAssigned(task_id="t1", previous="ana", assignee=None)),
    (SYSTEM, TaskReady(task_id="t1")),
    (
        CODE,
        LabelsChanged(
            task_id="t1",
            changes={
                "area": LabelChange(old="api", new=None),
                "size": LabelChange(old=None, new="s"),
            },
        ),
    ),
    (BEN, TaskAssigned(task_id="t1", previous=None, assignee="ben")),
    (BEN, TaskFinished(task_id="t1", outcome="failed", summary="No access")),
    (SYSTEM, TaskBlocked(task_id="t2", blocked_by="t1")),
    (SYSTEM, WaitExpired(wait_id="w2")),
    (
        ANA,
        TaskUpdated(
            task_id="t2", title="Fix it anyway", description="Guess", needs=(), reason="t1 failed"
        ),
    ),
    (SYSTEM, TaskReady(task_id="t2")),
    (ANA, TaskCreated(task_id="t3", title="Ship it", description="")),
    (ANA, TaskAssigned(task_id="t3", previous=None, assignee="ana")),
    (ANA, TaskFinished(task_id="t3", outcome="done", summary="Shipped")),
    (
        ANA,
        TaskUpdated(
            task_id="t2",
            title="Fix it anyway",
            description="Guess",
            needs=("t4",),
            reason="Wait for t4",
            waiting=True,
        ),
    ),
    (CODE, TaskCanceled(task_id="t2", reason="Not needed")),
    (CODE, BoardClosed(reason="Shipped")),
    (CODE, BoardReopened()),
]


def seen(state: BoardState) -> dict[str, Any]:
    """The parts of a board the console shows."""
    assert state.board is not None
    waits = [wait for wait in state.waits.values() if wait.outstanding]
    task_fields = {"title", "description", "assignee", "comments", "needs", "labels"} | {
        "task_id",
        "state",
        "blocked_by",
        "result",
    }
    member_fields = {"identity", "agent_type", "parent_workflow_id"}
    return {
        "open": state.board.open,
        "tasks": [
            task.model_dump(mode="json", include=task_fields) for task in state.tasks.values()
        ],
        "members": [
            member.model_dump(mode="json", include=member_fields)
            | {"workflow_id": member.session.workflow_id}
            for member in state.members.values()
        ],
        "waits": [
            wait.model_dump(mode="json", include={"identity", "filter", "started_at", "notify"})
            for wait in waits
        ],
    }


def golden() -> str:
    missing = set(get_args(get_args(EventBody)[0])) - {type(body) for _, body in LOG}
    assert not missing, f"the log has no {missing}"
    state = BoardState()
    lines: list[str] = []
    for seq, (author, body) in enumerate(LOG, start=1):
        event = LogEvent(seq=seq, ts=START + timedelta(minutes=seq), author=author, body=body)
        apply_event(state, event)
        viewed = ViewedEvent.of(event).model_dump(mode="json")
        lines.append(json.dumps({"event": viewed, "board": seen(state)}, sort_keys=True) + "\n")
    return "".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path)
    parser.parse_args().output.write_text(golden())


if __name__ == "__main__":
    main()
