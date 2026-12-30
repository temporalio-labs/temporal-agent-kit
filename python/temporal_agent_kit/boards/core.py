"""What each board operation does, whichever store keeps the board.

Every operation runs in one transaction that holds the board's lock, records what changed as
events, and updates the tables only by applying those events (:func:`.fold.apply_event`).

The signal to the board's notifier is sent inside the transaction, just before it commits, so
nothing commits unless Temporal has accepted the signal. The notifier takes the same lock before
it reads, so a signal that beats its commit still finds the result. A crash at any point is
either rolled back or found by the retry, through the result saved with each write's key.
"""

from __future__ import annotations

import hashlib
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import TypeVar

from pydantic import BaseModel, JsonValue

from temporal_agent_kit.boards.fold import (
    ENDED,
    BoardRow,
    BoardState,
    MemberRow,
    TaskRow,
    TaskState,
    WaitRow,
    WaitState,
    apply_event,
    task_of,
    wait_of,
)
from temporal_agent_kit.boards.mentions import find_mentions
from temporal_agent_kit.boards.models import (
    CODE_IDENTITY,
    SYSTEM_IDENTITY,
    WAIT_EVENT_TYPES,
    Author,
    BoardClosed,
    BoardCreated,
    BoardEvent,
    BoardFilter,
    BoardReopened,
    CommentPosted,
    EventBody,
    EventKind,
    LabelChange,
    LabelsChanged,
    LogEvent,
    MemberJoined,
    NotificationItem,
    NotificationReason,
    Retention,
    SessionKey,
    Source,
    TaskAssigned,
    TaskBlocked,
    TaskCanceled,
    TaskCreated,
    TaskFinished,
    TaskReady,
    TaskUpdated,
    WaitContinued,
    WaitExpired,
    WaitResolved,
    WaitStarted,
    identity_from_agent_type,
    valid_identity,
)
from temporal_agent_kit.boards.operations import (
    AgentCall,
    AgentCloseInput,
    BoardClosedResult,
    BoardRead,
    ClaimResult,
    Commented,
    CommentInput,
    DeliverInput,
    Due,
    FinishedWait,
    FinishWaitInput,
    Joined,
    Labeled,
    LabelInput,
    MemberView,
    ReadInput,
    RegisteredWait,
    RegisterWaitInput,
    TaskAssignInput,
    TaskChange,
    TaskClaimInput,
    TaskCreateInput,
    TaskFinishInput,
    TaskSaved,
    TaskUpdateInput,
    TaskView,
)
from temporal_agent_kit.boards.store import (
    BoardStore,
    BoardTxn,
    CallbackState,
    Delivery,
    EventQuery,
    MemberStatus,
    NotificationRow,
)

_Result = TypeVar("_Result", bound=BaseModel)

Signal = Callable[[str], Awaitable[None]]
"""Has the board's notifier look at the board, starting it if it isn't running."""

WAIT_GRACE = timedelta(minutes=1)
"""How long after a turn's own timeout its wait is still expected to finish itself."""

_SCAN_PAGE = 200

SYSTEM = Author(source=Source.SYSTEM, identity=SYSTEM_IDENTITY)
CODE = Author(source=Source.CODE, identity=CODE_IDENTITY)

_KINDS = {
    "comment_posted": EventKind.COMMENT,
    "labels_changed": EventKind.LABEL,
    "task_ready": EventKind.TASK_READY,
    "task_blocked": EventKind.TASK_BLOCKED,
    "task_assigned": EventKind.TASK_ASSIGNED,
    "task_finished": EventKind.TASK_FINISHED,
    "task_canceled": EventKind.TASK_FINISHED,
    "board_closed": EventKind.BOARD_CLOSED,
}

# Consequences of a change, not the change itself: an agent that finishes a task still wants to
# hear that this made another one ready.
_NEVER_OWN = frozenset({EventKind.TASK_READY, EventKind.TASK_BLOCKED})


class BoardError(Exception):
    """An operation the board refused. ``code`` is one of the names in this module, and the
    message is for whoever asked: usually a model."""

    def __init__(
        self, code: str, message: str, details: dict[str, JsonValue] | None = None
    ) -> None:
        super().__init__(message)
        self.code = code
        self.details = details or {}


_MENTIONING = ("comment_posted", "task_created", "task_updated")


def _mentioned(event: LogEvent) -> tuple[str, ...]:
    """Who an event tells that they are mentioned."""
    body = event.body
    if isinstance(body, TaskUpdated):
        return body.new_mentions
    if isinstance(body, CommentPosted | TaskCreated):
        return body.mentions
    return ()


def _is_own(event: LogEvent, session: SessionKey) -> bool:
    return event.author.agent is not None and event.author.agent.session == session


def _why_for(event: LogEvent, identity: str, session: SessionKey) -> NotificationReason | None:
    """Why an event is for this agent in particular, if it is."""
    body = event.body
    if isinstance(body, TaskAssigned) and body.assignee == identity and not _is_own(event, session):
        return NotificationReason.ASSIGNED
    if identity.casefold() in {name.casefold() for name in _mentioned(event)}:
        return NotificationReason.MENTION
    return None


def matches(
    filter: BoardFilter,
    event: LogEvent,
    *,
    task: TaskRow | None,
    identity: str,
    session: SessionKey,
) -> bool:
    """Whether ``event``, on ``task``, is one the agent asked for with ``filter``."""
    kind = _KINDS.get(event.body.type)
    if filter.only_for_me and _why_for(event, identity, session) is None:
        return False
    # Text in a new or changed task has no kind of its own, only whoever it mentions.
    any_kind = filter.only_for_me and filter.kinds is None
    if not any_kind and kind not in filter.matched_kinds:
        return False
    if _is_own(event, session) and not filter.include_own and kind not in _NEVER_OWN:
        return False
    if filter.task_id is not None and task_of(event) != filter.task_id:
        return False
    labels = task.labels if task is not None else {}
    return all(labels.get(key) == value for key, value in filter.labels.items())


def _text(value: str, what: str) -> str:
    if not value.strip():
        raise BoardError("empty_text", f"The {what} is empty")
    return value


class _Operation:
    """One transaction on one board, and what has happened in it so far."""

    def __init__(self, txn: BoardTxn, board_id: str, now: datetime) -> None:
        self.txn = txn
        self.board_id = board_id
        self.now = now
        # The rows read or changed so far, as in a replay.
        self.state = BoardState()
        # Whether an agent is now owed something the notifier has to deliver.
        self.owes = False
        self._waits: dict[str, tuple[WaitRow, Delivery]] | None = None
        self._members: list[tuple[MemberRow, MemberStatus]] | None = None

    # -- rows ---------------------------------------------------------------

    async def load(self) -> None:
        self.state.board = await self.txn.board()

    async def task(self, task_id: str) -> TaskRow:
        if task_id not in self.state.tasks:
            row = await self.txn.task(task_id)
            if row is None:
                raise BoardError("unknown_task", f"There is no task {task_id!r} on this board")
            self.state.tasks[task_id] = row
        return self.state.tasks[task_id]

    async def tasks(self, *states: TaskState) -> list[TaskRow]:
        return [await self.task(row.task_id) for row in await self.txn.tasks(states)]

    async def members(self) -> list[tuple[MemberRow, MemberStatus]]:
        if self._members is None:
            self._members = await self.txn.members()
        return self._members

    async def waits(self) -> dict[str, tuple[WaitRow, Delivery]]:
        if self._waits is None:
            self._waits = {row.wait_id: (row, d) for row, d in await self.txn.open_waits()}
            self.state.waits.update({key: row for key, (row, _) in self._waits.items()})
        return self._waits

    async def save_wait(self, wait_id: str, delivery: Delivery) -> None:
        row = self.state.waits[wait_id]
        (await self.waits())[wait_id] = (row, delivery)
        await self.txn.put_wait(row, delivery)

    # -- the log ------------------------------------------------------------

    @property
    def next_seq(self) -> int:
        return 1 if self.state.board is None else self.state.board.last_seq + 1

    async def record(self, body: EventBody, author: Author) -> LogEvent:
        """Append an event, apply it to the rows it is about, and work out who it wakes."""
        board = self.state.board
        event = LogEvent(
            seq=self.next_seq,
            ts=self.now if board is None else max(self.now, board.last_ts),
            author=author,
            body=body,
        )
        task_id, wait_id = task_of(event), wait_of(event)
        if not isinstance(body, TaskCreated | WaitStarted):
            if task_id is not None:
                await self.task(task_id)
            if wait_id is not None and wait_id not in self.state.waits:
                await self.waits()
        apply_event(self.state, event)
        await self.txn.append(event)
        assert self.state.board is not None
        await self.txn.put_board(self.state.board)
        if task_id is not None:
            await self.txn.put_task(self.state.tasks[task_id])
        if isinstance(body, CommentPosted):
            await self.txn.put_comment(self.state.comments[body.comment_id])
        if body.type in _KINDS or _mentioned(event):
            await self._wake(event)
        return event

    async def _wake(self, event: LogEvent) -> None:
        """Resolve the waits this event matches, and record what callbacks are owed about it."""
        task_id = task_of(event)
        task = self.state.tasks[task_id] if task_id is not None else None
        satisfied: set[SessionKey] = set()
        for row, delivery in list((await self.waits()).values()):
            if row.outstanding and self._wait_matches(row, event, task):
                satisfied.add(row.caller.session)
                await self.resolve_wait(row, delivery, event)
        for member, status in await self.members():
            if member.callback is None or status.callback is not CallbackState.ACTIVE:
                continue
            why = _why_for(event, member.identity, member.session)
            if member.session in satisfied and why is None:
                continue
            if matches(
                member.callback.filter,
                event,
                task=task,
                identity=member.identity,
                session=member.session,
            ):
                await self.owe(
                    member.session,
                    NotificationItem(
                        reason=why or NotificationReason.EVENT, event=BoardEvent.of(event)
                    ),
                    seq=event.seq,
                )

    def _wait_matches(self, row: WaitRow, event: LogEvent, task: TaskRow | None) -> bool:
        if isinstance(event.body, BoardClosed) or self._blocks_own_task(row, event):
            return True
        return matches(
            row.filter, event, task=task, identity=row.identity, session=row.caller.session
        )

    def _blocks_own_task(self, row: WaitRow, event: LogEvent) -> bool:
        """Whether a task the waiting agent created can't proceed: it is told whatever it is
        waiting for, since otherwise it might wait forever."""
        if not isinstance(event.body, TaskBlocked):
            return False
        creator = self.state.tasks[event.body.task_id].created_by.agent
        return creator is not None and creator.session == row.caller.session

    async def resolve_wait(
        self, row: WaitRow, delivery: Delivery, event: LogEvent, *, delivered: bool = False
    ) -> None:
        continued = row.state is WaitState.CONTINUED
        await self.record(WaitResolved(wait_id=row.wait_id, event_seq=event.seq), SYSTEM)
        # A wait that outlasted its turn has no tool call to answer: its result goes the way
        # callbacks do.
        await self.save_wait(
            row.wait_id, delivery.model_copy(update={"delivered": delivered or continued})
        )
        if continued:
            await self.owe(
                row.caller.session,
                NotificationItem(
                    reason=NotificationReason.WAIT_FINISHED,
                    event=BoardEvent.of(event),
                    wait_id=row.wait_id,
                    waited_for=row.filter,
                ),
                seq=event.seq,
            )
        elif not delivered:
            self.owes = True

    async def expire_wait(self, row: WaitRow, delivery: Delivery, reason: str) -> None:
        continued = row.state is WaitState.CONTINUED
        event = await self.record(
            WaitExpired.model_validate({"wait_id": row.wait_id, "reason": reason}), SYSTEM
        )
        await self.save_wait(row.wait_id, delivery.model_copy(update={"delivered": True}))
        if continued and reason == "timed_out":
            await self.owe(
                row.caller.session,
                NotificationItem(
                    reason=NotificationReason.WAIT_TIMED_OUT,
                    wait_id=row.wait_id,
                    waited_for=row.filter,
                ),
                seq=event.seq,
            )

    async def owe(self, session: SessionKey, item: NotificationItem, *, seq: int) -> None:
        key = [session.namespace, session.workflow_id, session.first_execution_run_id, item.reason]
        await self.txn.put_notification(
            NotificationRow(
                notification_id=_digest(*key, str(seq), item.wait_id or ""),
                session=session,
                seq=seq,
                item=item,
            )
        )
        self.owes = True

    # -- membership -----------------------------------------------------------

    async def join(self, call: AgentCall, default_retention: Retention) -> Author:
        """The author an agent's changes carry, joining it to the board first if it hasn't.

        No two agents get the same identity: a taken one gets the next free number."""
        session = call.caller.session
        for member, status in await self.members():
            if member.session == session:
                await self.txn.put_member(member, status.model_copy(update={"last_seen": self.now}))
                return Author(source=Source.AGENT, identity=member.identity, agent=call.caller)
        wanted = (
            identity_from_agent_type(call.caller.agent_type)
            if call.identity is None
            else valid_identity(call.identity)
        )
        taken = {member.identity.casefold() for member, _ in await self.members()}
        identity, number = wanted, 2
        while identity.casefold() in taken:
            identity, number = f"{wanted}-{number}", number + 1
        author = Author(source=Source.AGENT, identity=identity, agent=call.caller)
        if self.state.board is None:
            await self.record(BoardCreated(retention=call.retention or default_retention), author)
        await self.record(MemberJoined(callback=call.callback), author)
        row = self.state.members[identity]
        status = MemberStatus(
            last_seen=self.now, callback=CallbackState.ACTIVE if call.callback else None
        )
        await self.txn.put_member(row, status)
        (await self.members()).append((row, status))
        if call.callback is not None and call.callback.filter.only_for_me:
            await self._owe_earlier_mentions(row)
        return author

    async def _owe_earlier_mentions(self, member: MemberRow) -> None:
        """Mentions of this identity from before anyone had it are for the agent that gets it."""
        assert member.callback is not None
        after = 0
        while page := await self.txn.events(
            EventQuery(after=after, limit=_SCAN_PAGE, types=_MENTIONING)
        ):
            after = page[-1].seq
            for event in page:
                if _why_for(event, member.identity, member.session) is None:
                    continue
                task_id = task_of(event)
                assert task_id is not None
                if matches(
                    member.callback.filter,
                    event,
                    task=await self.task(task_id),
                    identity=member.identity,
                    session=member.session,
                ):
                    item = NotificationItem(
                        reason=NotificationReason.MENTION, event=BoardEvent.of(event)
                    )
                    await self.owe(member.session, item, seq=event.seq)

    # -- tasks ----------------------------------------------------------------

    async def settle_readiness(self, task: TaskRow, author: Author) -> None:
        """Move a task nobody has to ready or blocked, if its needs say so."""
        if task.state not in (TaskState.WAITING, TaskState.BLOCKED, TaskState.READY):
            return
        needs = [await self.task(task_id) for task_id in task.needs]
        ended_badly = [n for n in needs if n.state in (TaskState.FAILED, TaskState.CANCELED)]
        if ended_badly:
            if task.state is not TaskState.BLOCKED or task.blocked_by != ended_badly[0].task_id:
                await self.record(
                    TaskBlocked(task_id=task.task_id, blocked_by=ended_badly[0].task_id), author
                )
        elif all(need.state is TaskState.DONE for need in needs):
            if task.state is not TaskState.READY:
                await self.record(TaskReady(task_id=task.task_id), author)

    async def settle_dependents(self, task: TaskRow, author: Author) -> None:
        for other in await self.tasks(TaskState.WAITING, TaskState.BLOCKED):
            if task.task_id in other.needs:
                await self.settle_readiness(other, author)

    async def view(self, task: TaskRow) -> TaskView:
        waiting = [
            row.identity
            for row, _ in (await self.waits()).values()
            if row.outstanding and row.filter.task_id == task.task_id
        ]
        return TaskView(
            task_id=task.task_id,
            title=task.title,
            description=task.description,
            state=task.state,
            assignee=task.assignee,
            waiting=list(dict.fromkeys(waiting)),
            comments=task.comments,
            needs=list(task.needs),
            labels=task.labels,
            blocked_by=task.blocked_by,
            result=task.result,
            last_seq=task.last_seq,
        )

    async def missing(self, mentions: tuple[str, ...]) -> dict[str, list[str]]:
        """What a write says about the names it mentions that aren't on the board."""
        identities = [member.identity for member, _ in await self.members()]
        known = {identity.casefold() for identity in identities}
        missing = [name for name in mentions if name.casefold() not in known]
        return {"mentions_not_on_board": missing, "on_board": identities} if missing else {}

    async def saved(
        self, task: TaskRow, author: Author, mentions: tuple[str, ...] = ()
    ) -> TaskSaved:
        return TaskSaved(
            task=await self.view(task),
            your_identity=author.identity,
            **await self.missing(mentions),
        )

    async def assign(self, author: Author, task: TaskRow, to: str | None) -> TaskSaved:
        """Record who has the task now. Nobody can be given one whose needs aren't done."""
        if to is not None:
            for need in [await self.task(task_id) for task_id in task.needs]:
                if need.state is not TaskState.DONE:
                    raise BoardError(
                        "task_not_ready",
                        f"Nobody can have a task until everything it needs is done, and "
                        f"{need.task_id!r} is {need.state.value}",
                    )
        await self.record(
            TaskAssigned(
                task_id=task.task_id,
                previous=task.assignee,
                assignee=to,
            ),
            author,
        )
        await self.settle_readiness(task, author)
        return await self.saved(task, author)

    async def check_needs(
        self, needs: tuple[str, ...], *, of: str | None = None
    ) -> tuple[str, ...]:
        """``needs`` without repeats, refusing tasks that don't exist or that wait on ``of``."""
        unique = tuple(dict.fromkeys(needs))
        seen: set[str] = set()
        queue = list(unique)
        while queue:
            task_id = queue.pop()
            if task_id == of:
                raise BoardError("circular_needs", f"Task {of!r} would end up needing itself")
            if task_id not in seen:
                seen.add(task_id)
                queue.extend((await self.task(task_id)).needs)
        return unique

    async def create_task(self, author: Author, call: TaskCreateInput) -> TaskSaved:
        needs = await self.check_needs(call.needs)
        mentions = find_mentions(call.title, call.description)
        task_id = f"t{self.next_seq}"
        await self.record(
            TaskCreated(
                task_id=task_id,
                title=_text(call.title, "title"),
                description=call.description,
                needs=needs,
                labels=call.labels,
                mentions=mentions,
            ),
            author,
        )
        task = self.state.tasks[task_id]
        if call.claim:
            # Before it is ever ready, so that nobody is woken to claim it.
            await self.assign(author, task, author.identity)
        else:
            await self.settle_readiness(task, author)
        return await self.saved(task, author, mentions)

    async def update_task(self, author: Author, change: TaskChange) -> TaskSaved:
        task = await self.task(change.task_id)
        _require_unended(task)
        needs = task.needs
        if change.needs is not None:
            needs = await self.check_needs(change.needs, of=task.task_id)
        states = [(await self.task(task_id)).state for task_id in needs]
        settled = all(s is TaskState.DONE for s in states) or any(
            s in (TaskState.FAILED, TaskState.CANCELED) for s in states
        )
        title = task.title if change.title is None else _text(change.title, "title")
        description = task.description if change.description is None else change.description
        mentions = find_mentions(title, description)
        before = {name.casefold() for name in find_mentions(task.title, task.description)}
        await self.record(
            TaskUpdated(
                task_id=task.task_id,
                title=title,
                description=description,
                needs=needs,
                reason=_text(change.reason, "reason"),
                waiting=not settled and task.state in (TaskState.READY, TaskState.BLOCKED),
                mentions=mentions,
                new_mentions=tuple(name for name in mentions if name.casefold() not in before),
            ),
            author,
        )
        await self.settle_readiness(task, author)
        return await self.saved(task, author, mentions)

    async def comment(self, author: Author, call: CommentInput) -> Commented:
        task = await self.task(call.task_id)
        _require_unmoved(task, call.after)
        mentions = find_mentions(_text(call.text, "comment"))
        comment_id = f"c{self.next_seq}"
        event = await self.record(
            CommentPosted(
                task_id=task.task_id, comment_id=comment_id, text=call.text, mentions=mentions
            ),
            author,
        )
        note = None
        if task.state in ENDED:
            note = (
                f"{_how_it_ended(task)}\nCommenting doesn't reopen it: more work needs a new task."
            )
        return Commented(
            comment_id=comment_id,
            task_id=task.task_id,
            seq=event.seq,
            your_identity=author.identity,
            note=note,
            **await self.missing(mentions),
        )

    # -- lifecycle --------------------------------------------------------------

    async def close(self, author: Author, reason: str | None) -> BoardClosedResult:
        """Close the board: tasks that haven't ended are canceled, and every wait resolves."""
        unfinished = await self.tasks(
            TaskState.WAITING, TaskState.BLOCKED, TaskState.READY, TaskState.IN_PROGRESS
        )
        closed = await self.record(BoardClosed(reason=reason), author)
        for task in unfinished:
            await self.record(
                TaskCanceled(task_id=task.task_id, reason="The board was closed"), author
            )
        return BoardClosedResult(seq=closed.seq, canceled_tasks=len(unfinished))


def _digest(*parts: str) -> str:
    return hashlib.sha256("\0".join(parts).encode()).hexdigest()[:32]


class Boards:
    """Every operation on the boards of one store."""

    def __init__(
        self,
        store: BoardStore,
        signal: Signal,
        *,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.store = store
        self._signal = signal
        self._clock = clock

    @asynccontextmanager
    async def _operation(
        self, board_id: str, *, now: datetime | None = None, notify: bool = True
    ) -> AsyncIterator[_Operation]:
        async with self.store.transaction(board_id) as txn:
            clock = self._clock()
            op = _Operation(txn, board_id, clock if now is None else max(now, clock))
            await op.load()
            before = await txn.next_deadline()
            yield op
            if not notify:
                return
            after = await txn.next_deadline()
            if op.owes or (after is not None and (before is None or after < before)):
                await self._signal(board_id)

    async def _write(
        self,
        board_id: str,
        write_key: str,
        result_type: type[_Result],
        change: Callable[[_Operation], Awaitable[_Result]],
    ) -> _Result:
        """Run ``change`` once for ``write_key``, however often it is retried."""
        async with self._operation(board_id) as op:
            if (saved := await op.txn.saved_write(write_key)) is not None:
                return result_type.model_validate(saved)
            result = await change(op)
            await op.txn.save_write(write_key, result.model_dump(mode="json"))
            return result

    async def _agent_write(
        self,
        call: AgentCall,
        write_key: str,
        result_type: type[_Result],
        change: Callable[[_Operation, Author], Awaitable[_Result]],
    ) -> _Result:
        async def run(op: _Operation) -> _Result:
            _require_open(op)
            return await change(op, await op.join(call, self.store.retention))

        return await self._write(call.board_id, write_key, result_type, run)

    # -- agents -------------------------------------------------------------------

    async def join(self, call: AgentCall, write_key: str) -> Joined:
        async def change(op: _Operation) -> Joined:
            if op.state.board is not None and not op.state.board.open:
                return Joined(identity=None, last_seq=op.state.board.last_seq)
            author = await op.join(call, self.store.retention)
            assert op.state.board is not None
            return Joined(identity=author.identity, last_seq=op.state.board.last_seq)

        return await self._write(call.board_id, write_key, Joined, change)

    async def comment(self, call: CommentInput, write_key: str) -> Commented:
        return await self._agent_write(
            call, write_key, Commented, lambda op, author: op.comment(author, call)
        )

    async def label(self, call: LabelInput, write_key: str) -> Labeled:
        async def change(op: _Operation, author: Author) -> Labeled:
            task = await op.task(call.task_id)
            current = dict(task.labels)
            if any(current.get(key) != value for key, value in call.only_if.items()):
                raise BoardError(
                    "label_conflict",
                    f"Nothing was changed: the labels of {task.task_id!r} are now {current}",
                    {"labels": {**current}},
                )
            wanted: dict[str, str | None] = {**{key: None for key in call.unset}, **call.set}
            changes = {
                key: LabelChange(old=current.get(key), new=value)
                for key, value in wanted.items()
                if current.get(key) != value
            }
            if changes:
                await op.record(LabelsChanged(task_id=task.task_id, changes=changes), author)
            return Labeled(task_id=task.task_id, labels=task.labels, seq=task.last_seq)

        return await self._agent_write(call, write_key, Labeled, change)

    async def create_task(self, call: TaskCreateInput, write_key: str) -> TaskSaved:
        return await self._agent_write(
            call, write_key, TaskSaved, lambda op, author: op.create_task(author, call)
        )

    async def update_task(self, call: TaskUpdateInput, write_key: str) -> TaskSaved:
        return await self._agent_write(
            call, write_key, TaskSaved, lambda op, author: op.update_task(author, call.change)
        )

    async def claim_task(self, call: TaskClaimInput, write_key: str) -> ClaimResult:
        async def change(op: _Operation, author: Author) -> ClaimResult:
            if call.task_id is not None:
                task = await op.task(call.task_id)
                _require_unended(task)
                if task.assignee == author.identity:
                    return ClaimResult(task=await op.view(task))
                if task.assignee is not None:
                    raise BoardError("task_taken", f"{task.assignee} has task {task.task_id!r}")
            else:
                ready = [
                    task
                    for task in await op.tasks(TaskState.READY)
                    if all(task.labels.get(k) == v for k, v in call.labels.items())
                ]
                if not ready:
                    return ClaimResult(task=None)
                task = ready[0]
            return ClaimResult(task=(await op.assign(author, task, author.identity)).task)

        return await self._agent_write(call, write_key, ClaimResult, change)

    async def assign_task(self, call: TaskAssignInput, write_key: str) -> TaskSaved:
        async def change(op: _Operation, author: Author) -> TaskSaved:
            task = await op.task(call.task_id)
            _require_unended(task)
            to = None
            if call.to is not None:
                wanted = call.to.strip().removeprefix("@")
                identities = [member.identity for member, _ in await op.members()]
                to = next((i for i in identities if i.casefold() == wanted.casefold()), None)
                if to is None:
                    raise BoardError(
                        "unknown_agent",
                        f"Nobody on the board is called {wanted!r}. On it are: "
                        f"{', '.join(identities)}",
                    )
            if to == task.assignee:
                raise BoardError(
                    "already_assigned", f"{to or 'Nobody'} already has task {task.task_id!r}"
                )
            return await op.assign(author, task, to)

        return await self._agent_write(call, write_key, TaskSaved, change)

    async def finish_task(self, call: TaskFinishInput, write_key: str) -> TaskSaved:
        async def change(op: _Operation, author: Author) -> TaskSaved:
            task = await op.task(call.task_id)
            _require_unended(task)
            _require_unmoved(task, call.after)
            await op.record(
                TaskFinished(
                    task_id=task.task_id,
                    outcome="done" if call.action == "complete" else "failed",
                    summary=_text(call.summary, "summary"),
                ),
                author,
            )
            await op.settle_dependents(task, author)
            return await op.saved(task, author)

        return await self._agent_write(call, write_key, TaskSaved, change)

    async def close_by_agent(self, call: AgentCloseInput, write_key: str) -> BoardClosedResult:
        return await self._agent_write(
            call, write_key, BoardClosedResult, lambda op, author: op.close(author, call.reason)
        )

    async def read(self, call: ReadInput) -> BoardRead:
        """A page of the board. It changes nothing but when the reader was last seen."""
        async with self._operation(call.board_id) as op:
            if op.state.board is None or op.state.board.open:
                await op.join(call, self.store.retention)
            board = op.state.board
            assert board is not None
            members = [member for member, _ in await op.members()]
            you = next((m.identity for m in members if m.session == call.caller.session), None)
            page = BoardRead(
                board_open=board.open,
                your_identity=you,
                members=[MemberView(identity=m.identity, agent_type=m.agent_type) for m in members],
                next_after=board.last_seq,
            )
            if call.labels and (call.show != "tasks" or call.task_id is not None):
                raise BoardError("invalid_read", "Labels only narrow show='tasks'")
            if call.task_id is not None:
                page.tasks = [await op.view(await op.task(call.task_id))]
            elif call.show == "tasks":
                page.tasks = [
                    await op.view(task)
                    for task in await op.tasks(*(s for s in TaskState if s not in ENDED))
                    if all(task.labels.get(k) == v for k, v in call.labels.items())
                ]
            if call.show == "tasks":
                return page
            found = await op.txn.events(
                EventQuery(
                    after=call.after or 0,
                    # One more than asked for, to tell whether there is more.
                    limit=call.limit + 1,
                    latest=call.after is None,
                    task_id=call.task_id,
                    exclude_types=() if call.show == "full_history" else WAIT_EVENT_TYPES,
                )
            )
            extra = len(found) > call.limit
            if call.after is None:
                page.earlier, found = extra, found[-call.limit :]
            else:
                page.more, found = extra, found[: call.limit]
                if extra:
                    page.next_after = found[-1].seq
            page.events = [BoardEvent.of(event) for event in found]
            return page

    # -- waits ----------------------------------------------------------------------

    async def register_wait(self, call: RegisterWaitInput, write_key: str) -> RegisteredWait:
        async def change(op: _Operation) -> RegisteredWait:
            if op.state.board is not None and not op.state.board.open:
                closed = await op.txn.events(
                    EventQuery(types=("board_closed",), latest=True, limit=1)
                )
                return RegisteredWait(wait_id=None, event=BoardEvent.of(closed[0]))
            author = await op.join(call, self.store.retention)
            session = call.caller.session
            for row, delivery in list((await op.waits()).values()):
                if (
                    row.state is WaitState.CONTINUED
                    and row.caller.session == session
                    and row.filter == call.filter
                ):
                    await op.expire_wait(row, delivery, "replaced")
            wait_id = f"w{op.next_seq}"
            await op.waits()
            await op.record(
                WaitStarted(wait_id=wait_id, filter=call.filter, after=call.after), author
            )
            delivery = Delivery(expires_at=op.now + call.timeout + WAIT_GRACE)
            await op.save_wait(wait_id, delivery)
            row = op.state.waits[wait_id]
            if (event := await self._already_happened(op, row)) is None:
                return RegisteredWait(wait_id=wait_id)
            await op.resolve_wait(row, delivery, event, delivered=True)
            return RegisteredWait(wait_id=wait_id, event=BoardEvent.of(event))

        return await self._write(call.board_id, write_key, RegisteredWait, change)

    async def _already_happened(self, op: _Operation, row: WaitRow) -> LogEvent | None:
        """The first event past the wait's cursor that it matches and that still holds: a task
        someone has since claimed is no longer one to be told is ready."""
        wanted = row.filter.matched_kinds
        types = {name for name, kind in _KINDS.items() if kind in wanted} | {"task_blocked"}
        types.discard("board_closed")
        after = row.after
        while page := await op.txn.events(EventQuery(after=after, limit=_SCAN_PAGE, types=types)):
            after = page[-1].seq
            for event in page:
                task_id = task_of(event)
                assert task_id is not None
                task = await op.task(task_id)
                if isinstance(event.body, TaskReady) and task.state is not TaskState.READY:
                    continue
                if isinstance(event.body, TaskBlocked) and task.state is not TaskState.BLOCKED:
                    continue
                if op._wait_matches(row, event, task):
                    return event
        return None

    async def finish_wait(self, call: FinishWaitInput, write_key: str) -> FinishedWait:
        async def change(op: _Operation) -> FinishedWait:
            found = await op.txn.wait(call.wait_id)
            if found is None:
                raise BoardError("unknown_wait", f"There is no wait {call.wait_id!r}")
            row, delivery = found
            op.state.waits[row.wait_id] = row
            if row.state is WaitState.RESOLVED:
                assert row.event_seq is not None
                await op.save_wait(row.wait_id, delivery.model_copy(update={"delivered": True}))
                page = await op.txn.events(EventQuery(after=row.event_seq - 1, limit=1))
                return FinishedWait(event=BoardEvent.of(page[0]))
            if row.state is not WaitState.PENDING:
                return FinishedWait()
            if not call.continues:
                await op.expire_wait(row, delivery, "timed_out")
                return FinishedWait()
            author = Author(source=Source.AGENT, identity=row.identity, agent=call.caller)
            await op.record(WaitContinued(wait_id=row.wait_id), author)
            until = None if call.remaining is None else op.now + call.remaining
            await op.save_wait(row.wait_id, Delivery(expires_at=until))
            return FinishedWait(continued=True)

        return await self._write(call.board_id, write_key, FinishedWait, change)

    # -- the developer's code ----------------------------------------------------------------

    async def close(
        self, board_id: str, author: Author, reason: str | None, write_key: str
    ) -> BoardClosedResult:
        """Close a board. Closing one that is already closed changes nothing."""

        async def change(op: _Operation) -> BoardClosedResult:
            board = _require_existing(op)
            if not board.open:
                return BoardClosedResult(seq=board.last_seq, canceled_tasks=0)
            return await op.close(author, reason)

        return await self._write(board_id, write_key, BoardClosedResult, change)

    async def reopen(
        self, board_id: str, author: Author, reason: str | None, write_key: str
    ) -> Joined:
        """Reopen a closed board. Tasks its closing canceled stay canceled."""

        async def change(op: _Operation) -> Joined:
            board = _require_existing(op)
            if not board.open:
                await op.record(BoardReopened(reason=reason), author)
            return Joined(identity=author.identity, last_seq=board.last_seq)

        return await self._write(board_id, write_key, Joined, change)

    # -- the notifier ---------------------------------------------------------------------

    async def process_due(self, board_id: str, now: datetime) -> Due:
        """Do whatever has fallen due on the board, and say what to deliver.

        ``now`` is the notifier's own clock. Whichever clock is ahead counts, so a deadline the
        notifier slept until has passed here too."""
        async with self._operation(board_id, now=now, notify=False) as op:
            if op.state.board is None:
                return Due(deliveries=[], next_due_in=None)
            for row, delivery in list((await op.waits()).values()):
                due = delivery.expires_at is not None and delivery.expires_at <= op.now
                if row.outstanding and due:
                    await op.expire_wait(row, delivery, "timed_out")
            board = op.state.board
            if (
                board.open
                and board.retention.idle_timeout is not None
                and board.last_activity_at + board.retention.idle_timeout <= op.now
                and not any(row.outstanding for row, _ in (await op.waits()).values())
            ):
                await op.close(SYSTEM, "Nobody had written to it for its idle timeout")
            deliveries = [
                DeliverInput(board_id=board_id, kind="wait", id=row.wait_id)
                for row, delivery in (await op.waits()).values()
                if row.state is WaitState.RESOLVED and not delivery.delivered
            ]
            for batch_id in await self._batches(op):
                deliveries.append(DeliverInput(board_id=board_id, kind="batch", id=batch_id))
            deadline = await op.txn.next_deadline()
            left = None if deadline is None else max(deadline - op.now, timedelta(0))
            return Due(deliveries=deliveries, next_due_in=left)

    async def _batches(self, op: _Operation) -> list[str]:
        """One batch for each agent owed something. Its contents are fixed here, before it is
        sent, and later notifications wait for it."""
        by_session: dict[SessionKey, list[NotificationRow]] = {}
        for row in await op.txn.undelivered_notifications():
            by_session.setdefault(row.session, []).append(row)
        batches: list[str] = []
        for rows in by_session.values():
            sending = next((row.batch_id for row in rows if row.batch_id is not None), None)
            if sending is None:
                sending = _digest(*(row.notification_id for row in rows))
                for row in rows:
                    await op.txn.put_notification(row.model_copy(update={"batch_id": sending}))
            batches.append(sending)
        return batches

    async def wait_to_deliver(
        self, board_id: str, wait_id: str
    ) -> tuple[WaitRow, BoardEvent] | None:
        """A resolved wait and its event, or ``None`` if its agent already has them."""
        async with self.store.reader(board_id) as reader:
            found = await reader.wait(wait_id)
            if found is None or found[1].delivered or found[0].event_seq is None:
                return None
            events = await reader.events(EventQuery(after=found[0].event_seq - 1, limit=1))
            return found[0], BoardEvent.of(events[0])

    async def wait_delivered(self, board_id: str, wait_id: str, *, agent_gone: bool) -> None:
        async with self._operation(board_id, notify=False) as op:
            found = await op.txn.wait(wait_id)
            if found is None or found[1].delivered:
                return
            row, delivery = found
            op.state.waits[wait_id] = row
            if agent_gone:
                await op.expire_wait(row, delivery, "agent_gone")
            else:
                await op.save_wait(wait_id, delivery.model_copy(update={"delivered": True}))

    async def batch_to_deliver(
        self, board_id: str, batch_id: str
    ) -> tuple[MemberRow, list[NotificationItem]] | None:
        """A batch and who it is for, or ``None`` if it has been delivered."""
        async with self.store.reader(board_id) as reader:
            rows = [r for r in await reader.undelivered_notifications() if r.batch_id == batch_id]
            if not rows:
                return None
            member = next(m for m, _ in await reader.members() if m.session == rows[0].session)
            return member, [row.item for row in rows]

    async def batch_delivered(self, board_id: str, batch_id: str, *, agent_gone: bool) -> None:
        """Record that a batch was delivered. If its agent has ended, so has its callback, and
        whatever else it was owed or waiting for."""
        async with self._operation(board_id, notify=False) as op:
            rows = await op.txn.undelivered_notifications()
            sent = [row for row in rows if row.batch_id == batch_id]
            if not sent:
                return
            session = sent[0].session
            for row in rows:
                if row.batch_id == batch_id or (agent_gone and row.session == session):
                    await op.txn.put_notification(row.model_copy(update={"delivered": True}))
            if not agent_gone:
                return
            for member, status in await op.members():
                if member.session == session:
                    ended = status.model_copy(update={"callback": CallbackState.ENDED})
                    await op.txn.put_member(member, ended)
            for wait, delivery in list((await op.waits()).values()):
                if wait.state is WaitState.CONTINUED and wait.caller.session == session:
                    await op.expire_wait(wait, delivery, "agent_gone")


def _how_it_ended(task: TaskRow) -> str:
    result = f": {task.result}" if task.result else ""
    return f"Task {task.task_id!r} has already ended as {task.state.value}{result}"


def _require_unended(task: TaskRow) -> None:
    if task.state in ENDED:
        raise BoardError("task_ended", _how_it_ended(task))


def _require_unmoved(task: TaskRow, after: int | None) -> None:
    if after is not None and task.last_seq > after:
        raise BoardError(
            "task_moved_on",
            f"Task {task.task_id!r} has changed since #{after}, so nothing was done: its latest "
            f"event is #{task.last_seq}. Read it, then decide what still fits.",
            {"last_seq": task.last_seq},
        )


def _require_open(op: _Operation) -> None:
    if op.state.board is not None and not op.state.board.open:
        raise BoardError("board_closed", "This board is closed: it can be read, not written to")


def _require_existing(op: _Operation) -> BoardRow:
    if op.state.board is None:
        raise BoardError("unknown_board", f"There is no board {op.board_id!r}")
    return op.state.board
