"""Checks that a :class:`~temporal_agent_kit.boards.store.BoardStore` keeps boards correctly.

Run it from any test framework, against a store on a database you can write to::

    report = await run_store_conformance(MyBoardStore(...))
    assert not report.failed, report

Every check uses a new board with a random id, and leaves it behind.
"""

from __future__ import annotations

import asyncio
import traceback
import uuid
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from temporal_agent_kit.boards.core import CODE, BoardError, Boards
from temporal_agent_kit.boards.fold import TaskState, WaitState, replay
from temporal_agent_kit.boards.models import (
    BoardCaller,
    BoardFilter,
    CallbackSpec,
    EventKind,
    LabelsChanged,
    NotificationReason,
    Retention,
    TaskAssigned,
)
from temporal_agent_kit.boards.operations import (
    AgentCall,
    CommentInput,
    FinishWaitInput,
    LabelInput,
    ReadInput,
    RegisterWaitInput,
    TaskAssignInput,
    TaskChange,
    TaskClaimInput,
    TaskCreateInput,
    TaskFinishInput,
    TaskUpdateInput,
)
from temporal_agent_kit.boards.store import BoardStore, EventQuery

_RACERS = 8


@dataclass
class FailedCheck:
    name: str
    error: str


@dataclass
class ConformanceReport:
    passed: list[str] = field(default_factory=list)
    failed: list[FailedCheck] = field(default_factory=list)

    def __str__(self) -> str:
        lines = [f"{len(self.passed)} checks passed, {len(self.failed)} failed"]
        return "\n\n".join(lines + [f"{check.name}:\n{check.error}" for check in self.failed])


class _Crash(Exception):
    """Stands in for a worker dying."""


class _Agent:
    """One agent session's calls to one board."""

    def __init__(self, bench: _Bench, name: str, callback: CallbackSpec | None = None) -> None:
        self.bench = bench
        self.identity = name
        self.callback = callback
        self.workflow_id = f"{name}-{uuid.uuid4().hex[:8]}"

    @property
    def call(self) -> dict[str, object]:
        return {
            "board_id": self.bench.board_id,
            "identity": self.identity,
            "callback": self.callback,
            "caller": BoardCaller(
                namespace="default",
                workflow_id=self.workflow_id,
                first_execution_run_id="run",
                agent_id=self.workflow_id[-8:],
                agent_type="Conformance",
                turn_id="turn",
                turn_number=1,
                message_id="message",
                tool_id="tool",
            ),
        }

    async def join(self) -> str | None:
        return (await self.boards.join(AgentCall.model_validate(self.call), _key())).identity

    @property
    def boards(self) -> Boards:
        return self.bench.boards

    async def comment(
        self, task_id: str, text: str = "hello", *, key: str | None = None, after: int | None = None
    ):
        call = CommentInput.model_validate(
            {**self.call, "task_id": task_id, "text": text, "after": after}
        )
        return await self.boards.comment(call, key or _key())

    async def create_task(self, title: str = "a task", *needs: str, **more: object) -> str:
        call = TaskCreateInput.model_validate({**self.call, "title": title, "needs": needs, **more})
        return (await self.boards.create_task(call, _key())).task.task_id

    async def update(self, task_id: str, **changes: object):
        change = TaskChange.model_validate({"task_id": task_id, "reason": "rethought", **changes})
        call = TaskUpdateInput.model_validate({**self.call, "change": change})
        return await self.boards.update_task(call, _key())

    async def claim(self, task_id: str | None = None, *, key: str | None = None):
        call = TaskClaimInput.model_validate({**self.call, "task_id": task_id})
        return (await self.boards.claim_task(call, key or _key())).task

    async def assign(self, task_id: str, to: str | None):
        call = TaskAssignInput.model_validate({**self.call, "task_id": task_id, "to": to})
        return await self.boards.assign_task(call, _key())

    async def finish(self, task_id: str, *, action: str = "complete", after: int | None = None):
        call = TaskFinishInput.model_validate(
            {
                **self.call,
                "task_id": task_id,
                "action": action,
                "summary": "how it went",
                "after": after,
            }
        )
        return await self.boards.finish_task(call, _key())

    async def wait(
        self,
        *,
        after: int = 0,
        timeout: timedelta | None = timedelta(hours=1),
        notify: bool = False,
        **filter: object,
    ):
        call = RegisterWaitInput.model_validate(
            {
                **self.call,
                "filter": BoardFilter.model_validate(filter),
                "after": after,
                "timeout": timeout,
                "notify": notify,
            }
        )
        return await self.boards.register_wait(call, _key())

    async def finish_wait(self, wait_id: str):
        call = FinishWaitInput.model_validate({**self.call, "wait_id": wait_id})
        return await self.boards.finish_wait(call, _key())


class _Bench:
    """One board on the store being checked."""

    def __init__(self, store: BoardStore) -> None:
        self.store = store
        self.board_id = f"conformance-{uuid.uuid4().hex}"
        self.now = datetime.now(UTC)
        self.signals = 0
        self.on_signal: Callable[[], None] = lambda: None
        self.boards = Boards(store, self._signal, clock=lambda: self.now)

    async def _signal(self, board_id: str) -> None:
        assert board_id == self.board_id
        self.on_signal()
        self.signals += 1

    def agent(self, name: str, callback: CallbackSpec | None = None) -> _Agent:
        return _Agent(self, name, callback)

    async def log(self, **query: object):
        async with self.store.reader(self.board_id) as reader:
            return await reader.events(EventQuery(**query))  # type: ignore[arg-type]

    async def deliveries(self):
        return (await self.boards.process_due(self.board_id, self.now)).deliveries

    async def told(self) -> dict[str, list[tuple[NotificationReason, int]]]:
        """Deliver what callbacks are owed. By identity: why, and the event."""
        told: dict[str, list[tuple[NotificationReason, int]]] = {}
        for batch in await self.deliveries():
            found = await self.boards.batch_to_deliver(self.board_id, batch.id)
            assert found is not None
            told[found[0].identity] = [(i.reason, i.event.seq) for i in found[1] if i.event]
            await self.boards.batch_delivered(self.board_id, batch.id, agent_gone=False)
        return told


def _key() -> str:
    return uuid.uuid4().hex


async def _refused(write: Awaitable[object], code: str) -> BoardError:
    try:
        await write
    except BoardError as e:
        assert e.code == code, e.code
        return e
    raise AssertionError(f"the board did not refuse with {code!r}")


_FOR_ME = CallbackSpec(handler="on_event", filter=BoardFilter.for_me())


def _outcomes(results: Sequence[object], code: str) -> int:
    """How many of ``results`` succeeded, given that every other one is a ``code`` refusal."""
    refused = [r for r in results if isinstance(r, BoardError) and r.code == code]
    others = [r for r in results if isinstance(r, BaseException) and r not in refused]
    if others:
        raise others[0]
    return len(results) - len(refused)


# ---------------------------------------------------------------------------
# Checks
# ---------------------------------------------------------------------------


async def seq_never_repeats_or_skips(b: _Bench) -> None:
    task = await b.agent("author").create_task()
    agents = [b.agent(f"agent-{n}") for n in range(_RACERS)]
    await asyncio.gather(*(agent.comment(task, str(n)) for agent in agents for n in range(3)))
    seqs = [event.seq for event in await b.log()]
    assert seqs == list(range(1, len(seqs) + 1)), seqs
    assert len(await b.log(types=("comment_posted",))) == 3 * _RACERS


async def one_conditional_label_write_wins(b: _Bench) -> None:
    task = await b.agent("author").create_task()

    async def take(agent: _Agent):
        only_if, labels = {"area": None}, {"area": agent.identity}
        call = LabelInput.model_validate(
            {**agent.call, "task_id": task, "set": labels, "only_if": only_if}
        )
        return await b.boards.label(call, _key())

    racers = [b.agent(f"agent-{n}") for n in range(_RACERS)]
    results = await asyncio.gather(*map(take, racers), return_exceptions=True)
    assert _outcomes(results, "label_conflict") == 1


async def one_claim_wins(b: _Bench) -> None:
    author = b.agent("author")
    await author.create_task()
    claims = await asyncio.gather(*(b.agent(f"agent-{n}").claim() for n in range(_RACERS)))
    assert len([claim for claim in claims if claim is not None]) == 1
    named = await author.create_task()
    racers = [b.agent(f"racer-{n}") for n in range(_RACERS)]
    results = await asyncio.gather(*(r.claim(named) for r in racers), return_exceptions=True)
    assert _outcomes(results, "task_taken") == 1
    (winner,) = [result for result in results if not isinstance(result, BaseException)]
    assert winner is not None and winner.assignee is not None
    refusal = await _refused(author.claim(named), "task_taken")
    assert winner.assignee in str(refusal)


async def one_conditional_comment_wins(b: _Bench) -> None:
    task = await b.agent("author").create_task()
    seen = len(await b.log())
    racers = [b.agent(f"agent-{n}") for n in range(_RACERS)]
    results = await asyncio.gather(
        *(racer.comment(task, after=seen) for racer in racers), return_exceptions=True
    )
    assert _outcomes(results, "task_moved_on") == 1


async def a_repeated_write_changes_nothing(b: _Bench) -> None:
    agent = b.agent("agent")
    task = await agent.create_task("one")
    assert await agent.comment(task, key="comment") == await agent.comment(task, key="comment")
    await agent.create_task("two")
    first = await agent.claim(key="claim")
    length = len(await b.log())
    assert await agent.claim(key="claim") == first
    assert len(await b.log()) == length


async def paging_repeats_and_skips_nothing(b: _Bench) -> None:
    agent = b.agent("agent")
    task = await agent.create_task()
    for n in range(7):
        await agent.comment(task, str(n))
    after, seen = 0, []
    while True:
        call = ReadInput.model_validate({**agent.call, "after": after, "limit": 3})
        page = await b.boards.read(call)
        seen += [event.seq for event in page.events]
        after = page.next_after
        if not page.more:
            break
    assert seen == [event.seq for event in await b.log()], seen


async def queries_filter_events(b: _Bench) -> None:
    agent = b.agent("agent")
    one = await agent.create_task("one")
    two = await agent.create_task("two")
    comment = await agent.comment(one)
    types = [event.body.type for event in await b.log(task_id=one)]
    assert types == ["task_created", "task_ready", "comment_posted"], types
    assert len(await b.log(task_id=two)) == 2
    everything = [e.seq for e in await b.log()]
    assert [e.seq for e in await b.log(limit=2, latest=True)] == everything[-2:]
    assert [e.seq for e in await b.log(limit=2)] == everything[:2]
    assert await b.log(workflow_id="nobody") == []
    assert not await b.log(exclude_types=("comment_posted",), after=comment.seq - 1)


async def tasks_become_ready_when_their_needs_are_done(b: _Bench) -> None:
    agent, other = b.agent("agent"), b.agent("other")
    await other.join()
    first = await agent.create_task("first")
    second = await agent.create_task("second", first)
    claimed = await agent.claim()
    assert claimed is not None and claimed.task_id == first
    assert await agent.claim() is None
    # Nobody can have a task before its needs are done, however they ask.
    await _refused(agent.claim(second), "task_not_ready")
    await _refused(agent.assign(second, "other"), "task_not_ready")
    length = len(await b.log())
    await _refused(agent.create_task("third", first, claim=True), "task_not_ready")
    assert len(await b.log()) == length
    await agent.finish(first)
    claimed = await agent.claim()
    assert claimed is not None and claimed.task_id == second


async def a_failed_need_blocks_until_needs_change(b: _Bench) -> None:
    agent = b.agent("agent")
    first = await agent.create_task("first")
    second = await agent.create_task("second", first)
    # What the creator is told even though it was waiting for something else.
    waiting = await agent.wait(after=len(await b.log()))
    await agent.finish(first, action="fail")
    async with b.store.reader(b.board_id) as reader:
        blocked = await reader.task(second)
        assert blocked is not None and blocked.state is TaskState.BLOCKED
        assert blocked.blocked_by == first
    assert [d.id for d in await b.deliveries()] == [waiting.wait_id]
    assert (await agent.update(second, needs=())).task.state is TaskState.READY


async def a_task_created_and_claimed_is_never_ready(b: _Bench) -> None:
    ready = CallbackSpec(handler="on_event", filter=BoardFilter(kinds=(EventKind.TASK_READY,)))
    await b.agent("worker", ready).join()
    author = b.agent("author")
    task = await author.create_task(claim=True)
    assert await b.log(types=("task_ready",)) == [] and await b.told() == {}
    async with b.store.reader(b.board_id) as reader:
        row = await reader.task(task)
        assert row is not None
        assert (row.state, row.assignee) == (TaskState.IN_PROGRESS, "author")
    put_back = await author.assign(task, None)
    assert (put_back.task.state, put_back.task.assignee) == (TaskState.READY, None)
    assert [reason for reason, _ in (await b.told())["worker"]] == [NotificationReason.EVENT]


async def a_handover_notifies_whoever_gets_the_task(b: _Bench) -> None:
    writer, editor = b.agent("writer", _FOR_ME), b.agent("editor", _FOR_ME)
    await editor.join()
    task = await writer.create_task(claim=True)
    assert await b.told() == {}
    # The callback is called even though the same event ends a wait.
    wait = await editor.wait(after=len(await b.log()), task_id=task)
    given = await writer.assign(task, "Editor")
    assert given.task.assignee == "editor"
    assert wait.wait_id is not None
    await b.boards.wait_delivered(b.board_id, wait.wait_id, agent_gone=False)
    async with b.store.reader(b.board_id) as reader:
        row = await reader.wait(wait.wait_id)
        assert row is not None and row[0].event_seq == given.task.last_seq
    assigned = NotificationReason.ASSIGNED
    assert await b.told() == {"editor": [(assigned, given.task.last_seq)]}
    back = await editor.assign(task, "writer")
    assert await b.told() == {"writer": [(assigned, back.task.last_seq)]}
    # An agent that takes a task needs no telling.
    await editor.assign(task, "editor")
    assert await b.told() == {}
    await _refused(editor.assign(task, "editor"), "already_assigned")
    await _refused(editor.assign(task, "nobody-here"), "unknown_agent")
    handovers = [e.body for e in await b.log(types=("task_assigned",))]
    hands = [(e.previous, e.assignee) for e in handovers if isinstance(e, TaskAssigned)]
    assert hands == [
        (None, "writer"),
        ("writer", "editor"),
        ("editor", "writer"),
        ("writer", "editor"),
    ], hands


async def mentions_in_a_task_notify_once(b: _Bench) -> None:
    author, reader = b.agent("author"), b.agent("reader", _FOR_ME)
    await reader.join()
    task = await author.create_task("For @reader", description="and @late")
    mention = NotificationReason.MENTION
    created = (await b.log(types=("task_created",)))[0].seq
    assert await b.told() == {"reader": [(mention, created)]}
    # Only a name that the change adds is news.
    await author.update(task, description="and @late, soon")
    assert await b.told() == {}
    await author.update(task, title="For anyone")
    again = await author.update(task, title="For @reader after all")
    assert again.mentions_not_on_board == ["late"] and "reader" in again.on_board
    assert await b.told() == {"reader": [(mention, again.task.last_seq)]}
    await b.agent("late", _FOR_ME).join()
    assert await b.told() == {"late": [(mention, created)]}


async def finishing_respects_what_happened_meanwhile(b: _Bench) -> None:
    agent, other = b.agent("agent"), b.agent("other")
    task = await agent.create_task(claim=True)
    seen = len(await b.log())
    comment = await other.comment(task, "wait, there is more")
    await _refused(agent.finish(task, after=seen), "task_moved_on")
    # Anyone can finish it, whoever has it.
    done = await other.finish(task, after=comment.seq)
    assert (done.task.state, done.task.assignee) == (TaskState.DONE, None)
    refusal = await _refused(agent.finish(task), "task_ended")
    assert "done" in str(refusal) and "how it went" in str(refusal)
    late = await agent.comment(task, "thanks")
    assert late.note is not None and "done" in late.note
    async with b.store.reader(b.board_id) as reader:
        row = await reader.task(task)
        assert row is not None and (row.state, row.comments) == (TaskState.DONE, 2)


async def rows_keep_their_caller_ids(b: _Bench) -> None:
    one, two = b.agent("one"), b.agent("two")
    waits = [await one.wait(kinds=("label",)), await two.wait(kinds=("label",))]
    await one.create_task()
    async with b.store.reader(b.board_id) as reader:
        for agent, wait in zip((one, two), waits, strict=True):
            assert wait.wait_id is not None
            row = await reader.wait(wait.wait_id)
            assert row is not None and row[0].caller == agent.call["caller"]
        for event in await reader.events(EventQuery(workflow_id=one.workflow_id)):
            assert event.author.agent == one.call["caller"]


async def identities_are_unique_and_kept(b: _Bench) -> None:
    agents = [b.agent("reviewer" if n % 2 else "Reviewer") for n in range(_RACERS)]
    given = await asyncio.gather(*(agent.join() for agent in agents))
    assert len({name.casefold() for name in given if name}) == _RACERS, given
    assert await asyncio.gather(*(agent.join() for agent in agents)) == given


async def callbacks_are_owed_each_event_once(b: _Bench) -> None:
    called, author = b.agent("called", _FOR_ME), b.agent("author")
    task = await author.create_task()
    early = await author.comment(task, "@called, before you joined")
    await called.join()
    late = await author.comment(task, "@Called, after")
    await author.comment(task, "called, not a mention")
    await called.comment(task, "a note to @called itself")
    batch = await b.deliveries()
    assert len(batch) == 1 and batch == await b.deliveries()
    found = await b.boards.batch_to_deliver(b.board_id, batch[0].id)
    assert found is not None
    assert [item.event.seq for item in found[1] if item.event] == [early.seq, late.seq]
    # What arrives while a batch is being sent goes in the next one.
    third = await author.comment(task, "@called again")
    assert await b.deliveries() == batch
    await b.boards.batch_delivered(b.board_id, batch[0].id, agent_gone=False)
    assert await b.told() == {"called": [(NotificationReason.MENTION, third.seq)]}
    assert await b.deliveries() == []


async def a_wait_resolves_with_the_write_that_matches(b: _Bench) -> None:
    waiter, author = b.agent("waiter"), b.agent("author")
    task, other = await author.create_task(), await author.create_task()
    wait = await waiter.wait(after=len(await b.log()), task_id=task)
    assert wait.wait_id is not None and wait.event is None
    call = ReadInput.model_validate({**author.call, "show": "tasks"})
    waiting = {t.task_id: t.waiting for t in (await b.boards.read(call)).tasks}
    assert waiting == {task: ["waiter"], other: []}, waiting
    await waiter.comment(task, "its own comment")
    await author.comment(other)
    assert await b.deliveries() == []
    before = b.signals
    # Without kinds, a wait on a task is for anything that happens to it.
    claimed = await author.claim(task)
    assert claimed is not None and claimed.waiting == []
    assert b.signals == before + 1
    async with b.store.reader(b.board_id) as reader:
        row = await reader.wait(wait.wait_id)
    assert row is not None and row[0].event_seq == claimed.last_seq
    assert [d.id for d in await b.deliveries()] == [wait.wait_id]
    await b.boards.wait_delivered(b.board_id, wait.wait_id, agent_gone=False)
    assert await b.deliveries() == []
    # The same event is there for a wait from an earlier cursor, at once.
    again = await waiter.wait(after=claimed.last_seq - 1, task_id=task)
    assert again.event is not None and again.event.seq == claimed.last_seq


async def a_request_to_be_notified_reaches_the_callback_once(b: _Bench) -> None:
    asker, author = b.agent("asker", _FOR_ME), b.agent("author")
    task = await author.create_task()
    first = await asker.wait(notify=True, timeout=None)
    # Asking again for the same thing replaces the first request; waiting for it doesn't.
    second = await asker.wait(notify=True, timeout=None)
    await asker.finish_wait((await asker.wait()).wait_id or "")
    async with b.store.reader(b.board_id) as reader:
        assert [row.wait_id for row, _ in await reader.open_waits()] == [second.wait_id]
        replaced = await reader.wait(first.wait_id or "")
        assert replaced is not None and replaced[0].state is WaitState.EXPIRED
    comment = await author.comment(task)
    await author.comment(task, "another")
    (batch,) = await b.deliveries()
    found = await b.boards.batch_to_deliver(b.board_id, batch.id)
    assert found is not None
    (item,) = found[1]
    assert (item.reason, item.wait_id) == (NotificationReason.WAIT_FINISHED, second.wait_id)
    assert item.event is not None and item.event.seq == comment.seq
    await b.boards.batch_delivered(b.board_id, batch.id, agent_gone=False)
    # What already happened needs no notification.
    at_once = await asker.wait(notify=True, timeout=None)
    assert at_once.event is not None and at_once.event.seq == comment.seq
    assert await b.deliveries() == []


async def a_wait_that_runs_out_still_finds_what_it_was_owed(b: _Bench) -> None:
    waiter, author = b.agent("waiter"), b.agent("author")
    task = await author.create_task()
    owed = await waiter.wait()
    comment = await author.comment(task)
    found = await waiter.finish_wait(owed.wait_id or "")
    assert found.event is not None and found.event.seq == comment.seq
    assert await b.deliveries() == []
    empty = await waiter.wait(after=comment.seq)
    assert (await waiter.finish_wait(empty.wait_id or "")).event is None
    await author.comment(task)
    assert await b.deliveries() == []


async def closing_wakes_waits_and_ends_writes(b: _Bench) -> None:
    agent = b.agent("agent")
    task_id = await agent.create_task(claim=True)
    wait = await agent.wait(kinds=("label",))
    await b.boards.close(b.board_id, CODE, "all done", _key())
    assert [d.id for d in await b.deliveries()] == [wait.wait_id]
    await _refused(agent.comment(task_id), "board_closed")
    late = await b.agent("late").wait()
    assert late.wait_id is None and late.event is not None
    assert late.event.body.type == "board_closed"
    async with b.store.reader(b.board_id) as reader:
        task = await reader.task(task_id)
        assert task is not None
        assert (task.state, task.assignee) == (TaskState.CANCELED, None)
        assert len(await reader.members()) == 1
    await b.boards.reopen(b.board_id, CODE, None, _key())
    await agent.comment(task_id)


async def an_idle_board_closes(b: _Bench) -> None:
    agent = b.agent("agent")
    call = {**agent.call, "retention": Retention(idle_timeout=timedelta(days=1))}
    await b.boards.join(AgentCall.model_validate(call), _key())
    due = await b.boards.process_due(b.board_id, b.now)
    assert due.next_due_in == timedelta(days=1), due
    wait = await agent.wait(timeout=timedelta(days=2))
    b.now += timedelta(days=1, hours=1)
    assert b.board_id not in await b.store.boards_with_pending_work(b.now)
    await b.boards.process_due(b.board_id, b.now)
    b.now += timedelta(days=1)
    # Its wait has run out, so nobody is on it any more.
    assert b.board_id in await b.store.boards_with_pending_work(b.now)
    due = await b.boards.process_due(b.board_id, b.now)
    async with b.store.reader(b.board_id) as reader:
        board = await reader.board()
        assert board is not None and not board.open
        assert wait.wait_id is not None
        row = await reader.wait(wait.wait_id)
        assert row is not None and row[0].state is WaitState.EXPIRED
    assert due.next_due_in is None and due.deliveries == []


async def replay_gives_the_current_state(b: _Bench) -> None:
    callback = CallbackSpec(
        handler="on_event", filter=BoardFilter(kinds=(EventKind.TASK_READY, EventKind.COMMENT))
    )
    one, two = b.agent("one"), b.agent("two", callback)
    first = await one.create_task("first", labels={"status": "open"}, description="@two, a start")
    await one.create_task("second", first)
    await two.comment(first, "fine")
    label = {**two.call, "task_id": first, "set": {"area": "docs"}, "unset": ("status",)}
    await b.boards.label(LabelInput.model_validate(label), _key())
    await one.wait(after=len(await b.log()), kinds=("task_finished",), notify=True)
    await two.claim()
    await two.assign(first, "one")
    await one.assign(first, None)
    await one.update(first, title="the first")
    await two.claim(first)
    await two.finish(first)
    await one.wait(timeout=timedelta(minutes=1), after=len(await b.log()))
    b.now += timedelta(hours=1)
    await b.deliveries()
    await b.boards.close(b.board_id, CODE, None, _key())
    await b.boards.reopen(b.board_id, CODE, None, _key())
    log = await b.log()
    replayed = replay(log)
    async with b.store.reader(b.board_id) as reader:
        assert replayed.board == await reader.board()
        assert list(replayed.tasks.values()) == await reader.tasks()
        assert list(replayed.members.values()) == [row for row, _ in await reader.members()]
        assert [c.text for c in replayed.comments.values()] == ["fine"]
        for comment in replayed.comments.values():
            assert comment == await reader.comment(comment.comment_id)
        for row in replayed.waits.values():
            stored = await reader.wait(row.wait_id)
            assert stored is not None and stored[0] == row
    midway = next(e.seq for e in log if isinstance(e.body, LabelsChanged)) - 1
    assert replay(log, until=midway).tasks[first].labels == {"status": "open"}
    handed_over = next(
        e.seq for e in log if isinstance(e.body, TaskAssigned) and e.body.assignee == "one"
    )
    assert replay(log, until=handed_over - 1).tasks[first].assignee == "two"
    assert replay(log, until=handed_over).tasks[first].assignee == "one"


async def a_crash_loses_and_repeats_nothing(b: _Bench) -> None:
    waiter, author = b.agent("waiter"), b.agent("author")
    task = await author.create_task()
    wait = await waiter.wait()
    length = len(await b.log())

    def crash() -> None:
        raise _Crash

    # Before Temporal accepted the signal, and then after it did but before the commit: the
    # write is the same to the store either way, and must leave nothing behind.
    b.on_signal = crash
    for _ in range(2):
        try:
            await author.comment(task, key="comment")
        except _Crash:
            pass
        else:
            raise AssertionError("the write went through without its signal")
        assert len(await b.log()) == length
        assert await b.deliveries() == []
    b.on_signal = lambda: None
    comment = await author.comment(task, key="comment")
    # After the commit, before the worker reported it: the retry must not comment again.
    assert await author.comment(task, key="comment") == comment
    assert [d.id for d in await b.deliveries()] == [wait.wait_id]
    assert len(await b.log(types=("comment_posted",))) == 1
    # The notifier died before it recorded the delivery: it is still owed.
    assert [d.id for d in await b.deliveries()] == [wait.wait_id]
    assert b.board_id in await b.store.boards_with_pending_work(b.now)


async def boards_are_listed_newest_first(b: _Bench) -> None:
    ids = []
    for n in range(3):
        other = _Bench(b.store)
        other.now = b.now + timedelta(seconds=n)
        await other.agent("agent").create_task()
        ids.insert(0, other.board_id)
    # Among whatever other boards the store has.
    listed, token = [], None
    while not listed or token is not None:
        page = await b.store.list_boards(limit=2, page_token=token)
        assert len(page.boards) <= 2
        listed, token = listed + page.boards, page.next_page_token
    assert len({board.board_id for board in listed}) == len(listed)
    times = [board.board.last_activity_at for board in listed]
    assert times == sorted(times, reverse=True)
    mine = [board for board in listed if board.board_id in ids]
    assert [board.board_id for board in mine] == ids
    assert [(board.members, board.open_tasks) for board in mine] == [(1, 1)] * 3
    try:
        await b.store.list_boards(limit=1, page_token="nonsense")
    except ValueError:
        return
    raise AssertionError("a page token the store never gave out was accepted")


_CHECKS: tuple[Callable[[_Bench], Awaitable[None]], ...] = (
    seq_never_repeats_or_skips,
    one_conditional_label_write_wins,
    one_claim_wins,
    one_conditional_comment_wins,
    a_repeated_write_changes_nothing,
    paging_repeats_and_skips_nothing,
    queries_filter_events,
    tasks_become_ready_when_their_needs_are_done,
    a_failed_need_blocks_until_needs_change,
    a_task_created_and_claimed_is_never_ready,
    a_handover_notifies_whoever_gets_the_task,
    mentions_in_a_task_notify_once,
    finishing_respects_what_happened_meanwhile,
    rows_keep_their_caller_ids,
    identities_are_unique_and_kept,
    callbacks_are_owed_each_event_once,
    a_wait_resolves_with_the_write_that_matches,
    a_request_to_be_notified_reaches_the_callback_once,
    a_wait_that_runs_out_still_finds_what_it_was_owed,
    closing_wakes_waits_and_ends_writes,
    an_idle_board_closes,
    replay_gives_the_current_state,
    a_crash_loses_and_repeats_nothing,
    boards_are_listed_newest_first,
)


async def run_store_conformance(
    store: BoardStore, *, check_timeout: timedelta = timedelta(seconds=30)
) -> ConformanceReport:
    """Run every check against ``store``, and report which passed."""
    report = ConformanceReport()
    await store.open()
    for check in _CHECKS:
        try:
            async with asyncio.timeout(check_timeout.total_seconds()):
                await check(_Bench(store))
        except Exception:  # noqa: BLE001 — whatever a store gets wrong is what this reports
            report.failed.append(FailedCheck(check.__name__, traceback.format_exc()))
        else:
            report.passed.append(check.__name__)
    return report
