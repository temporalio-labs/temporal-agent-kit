"""The tables and queries the SQLite and Postgres stores share.

Each row is kept as JSON beside the columns that queries need. Queries are written once with
``?`` placeholders, and a :class:`Connection` turns them into its database's.
"""

from __future__ import annotations

import base64
import binascii
import json
from abc import ABC, abstractmethod
from collections.abc import Collection, Sequence
from datetime import datetime
from typing import Any, TypeVar

from pydantic import BaseModel, JsonValue

from temporal_agent_kit.boards.fold import (
    ENDED,
    BoardRow,
    CommentRow,
    MemberRow,
    TaskRow,
    TaskState,
    WaitRow,
    WaitState,
    task_of,
)
from temporal_agent_kit.boards.models import BoardCaller, LogEvent, SessionKey
from temporal_agent_kit.boards.store import (
    BoardListPage,
    BoardReader,
    BoardSummary,
    BoardTxn,
    Delivery,
    EventQuery,
    MemberStatus,
    NotificationRow,
)

SCHEMA_VERSION = 2

# Named as the exported event tables name them (contract/event-sink.sql), so the two join.
_CALLER = (
    "namespace",
    "workflow_id",
    "first_execution_run_id",
    "agent_id",
    "agent_type",
    "turn_id",
    "turn_number",
    "message_id",
    "tool_id",
)
_CALLER_COLUMNS = """
    namespace TEXT, workflow_id TEXT, first_execution_run_id TEXT, agent_id TEXT,
    agent_type TEXT, turn_id TEXT, turn_number INTEGER, message_id TEXT, tool_id TEXT"""

_TABLES = (
    """CREATE TABLE IF NOT EXISTS boards (
    board_id TEXT PRIMARY KEY, is_open BOOLEAN NOT NULL, last_activity_at {time} NOT NULL,
    idle_at {time}, data {json} NOT NULL)""",
    "CREATE INDEX IF NOT EXISTS boards_by_activity ON boards (last_activity_at, board_id)",
    f"""CREATE TABLE IF NOT EXISTS events (
    board_id TEXT NOT NULL, seq BIGINT NOT NULL, ts {{time}} NOT NULL, type TEXT NOT NULL,
    source TEXT NOT NULL, identity TEXT NOT NULL,{_CALLER_COLUMNS},
    task_id TEXT, data {{json}} NOT NULL,
    PRIMARY KEY (board_id, seq))""",
    "CREATE INDEX IF NOT EXISTS events_by_task ON events (board_id, task_id, seq)",
    "CREATE INDEX IF NOT EXISTS events_by_session ON events (workflow_id, board_id)",
    """CREATE TABLE IF NOT EXISTS comments (
    board_id TEXT NOT NULL, comment_id TEXT NOT NULL, task_id TEXT NOT NULL,
    seq BIGINT NOT NULL, data {json} NOT NULL,
    PRIMARY KEY (board_id, comment_id))""",
    """CREATE TABLE IF NOT EXISTS tasks (
    board_id TEXT NOT NULL, task_id TEXT NOT NULL, state TEXT NOT NULL,
    created_seq BIGINT NOT NULL, last_seq BIGINT NOT NULL, assignee TEXT,
    data {json} NOT NULL,
    PRIMARY KEY (board_id, task_id))""",
    """CREATE TABLE IF NOT EXISTS members (
    board_id TEXT NOT NULL, namespace TEXT NOT NULL, workflow_id TEXT NOT NULL,
    first_execution_run_id TEXT NOT NULL, identity TEXT NOT NULL, identity_key TEXT NOT NULL,
    joined_seq BIGINT NOT NULL, data {json} NOT NULL, status {json} NOT NULL,
    PRIMARY KEY (board_id, namespace, workflow_id, first_execution_run_id),
    UNIQUE (board_id, identity_key))""",
    f"""CREATE TABLE IF NOT EXISTS waits (
    board_id TEXT NOT NULL, wait_id TEXT NOT NULL, state TEXT NOT NULL,
    source TEXT NOT NULL, identity TEXT NOT NULL,{_CALLER_COLUMNS},
    started_seq BIGINT NOT NULL, expires_at {{time}}, delivered BOOLEAN NOT NULL,
    data {{json}} NOT NULL,
    PRIMARY KEY (board_id, wait_id))""",
    """CREATE TABLE IF NOT EXISTS notifications (
    board_id TEXT NOT NULL, notification_id TEXT NOT NULL, seq BIGINT NOT NULL,
    delivered BOOLEAN NOT NULL, data {json} NOT NULL,
    PRIMARY KEY (board_id, notification_id))""",
    """CREATE TABLE IF NOT EXISTS writes (
    board_id TEXT NOT NULL, write_key TEXT NOT NULL, result {json} NOT NULL,
    PRIMARY KEY (board_id, write_key))""",
)

_EVENT_COLUMNS = ("type", "source", "identity", *_CALLER, "task_id")


def schema(*, time: str, json: str, field: str) -> list[str]:
    """The statements that create the tables. ``field`` reads the text of ``{key}`` from an
    event's JSON body."""
    fields = (
        "title",
        "description",
        "needs",
        "reason",
        "previous",
        "assignee",
        "summary",
    )
    view = f"""CREATE VIEW task_history AS
    SELECT board_id, task_id, seq, ts, {", ".join(_EVENT_COLUMNS[:-1])},
        {", ".join(f"{field.format(key=key)} AS {key}" for key in fields)}
    FROM events WHERE task_id IS NOT NULL AND type <> 'comment_posted'"""
    return [t.format(time=time, json=json) for t in _TABLES] + [
        "DROP VIEW IF EXISTS task_history",
        view,
    ]


class Connection(ABC):
    """One database connection inside a transaction."""

    @abstractmethod
    async def run(self, sql: str, params: Sequence[Any] = ()) -> list[Sequence[Any]]: ...

    @abstractmethod
    def time(self, value: datetime | None) -> Any:
        """``value`` as a parameter for a timestamp column."""

    @abstractmethod
    def read_time(self, value: Any) -> datetime | None: ...


_Row = TypeVar("_Row", bound=BaseModel)


def _load(model: type[_Row], data: Any) -> _Row:
    # Postgres returns JSON parsed; SQLite returns its text.
    return model.model_validate_json(data) if isinstance(data, str) else model.model_validate(data)


def _marks(values: Collection[Any]) -> str:
    return ", ".join("?" * len(values))


def _session(key: SessionKey) -> tuple[str, str, str]:
    return key.namespace, key.workflow_id, key.first_execution_run_id


def _caller(caller: BoardCaller | None) -> list[Any]:
    return [None if caller is None else getattr(caller, name) for name in _CALLER]


_OUTSTANDING = f"state IN ('{WaitState.PENDING.value}', '{WaitState.CONTINUED.value}')"
_UNDELIVERED = f"(state = '{WaitState.RESOLVED.value}' AND NOT delivered)"
_NO_WAITS = f"""NOT EXISTS (SELECT 1 FROM waits
    WHERE waits.board_id = boards.board_id AND {_OUTSTANDING})"""


class SqlReader(BoardReader):
    def __init__(self, connection: Connection, board_id: str) -> None:
        self._db = connection
        self._board_id = board_id

    async def _all(self, model: type[_Row], sql: str, params: Sequence[Any] = ()) -> list[_Row]:
        return [_load(model, row[0]) for row in await self._db.run(sql, (self._board_id, *params))]

    async def _one(self, model: type[_Row], sql: str, params: Sequence[Any] = ()) -> _Row | None:
        rows = await self._all(model, sql, params)
        return rows[0] if rows else None

    async def board(self) -> BoardRow | None:
        return await self._one(BoardRow, "SELECT data FROM boards WHERE board_id = ?")

    async def events(self, query: EventQuery) -> list[LogEvent]:
        where = ["board_id = ?", "seq > ?"]
        params: list[Any] = [query.after]
        for column in ("task_id", "workflow_id"):
            if (value := getattr(query, column)) is not None:
                where.append(f"{column} = ?")
                params.append(value)
        if query.types is not None:
            if not query.types:
                return []
            where.append(f"type IN ({_marks(query.types)})")
            params += query.types
        if query.exclude_types:
            where.append(f"type NOT IN ({_marks(query.exclude_types)})")
            params += query.exclude_types
        sql = f"SELECT data FROM events WHERE {' AND '.join(where)} ORDER BY seq"
        if query.latest:
            sql += " DESC"
        if query.limit is not None:
            sql += " LIMIT ?"
            params.append(query.limit)
        found = await self._all(LogEvent, sql, params)
        return found[::-1] if query.latest else found

    async def comment(self, comment_id: str) -> CommentRow | None:
        return await self._one(
            CommentRow,
            "SELECT data FROM comments WHERE board_id = ? AND comment_id = ?",
            (comment_id,),
        )

    async def task(self, task_id: str) -> TaskRow | None:
        return await self._one(
            TaskRow, "SELECT data FROM tasks WHERE board_id = ? AND task_id = ?", (task_id,)
        )

    async def tasks(self, states: Collection[TaskState] | None = None) -> list[TaskRow]:
        if states is None:
            states = list(TaskState)
        if not states:
            return []
        return await self._all(
            TaskRow,
            f"SELECT data FROM tasks WHERE board_id = ? AND state IN ({_marks(states)}) "
            f"ORDER BY created_seq",
            [state.value for state in states],
        )

    async def members(self) -> list[tuple[MemberRow, MemberStatus]]:
        rows = await self._db.run(
            "SELECT data, status FROM members WHERE board_id = ? ORDER BY joined_seq",
            (self._board_id,),
        )
        return [(_load(MemberRow, row[0]), _load(MemberStatus, row[1])) for row in rows]

    async def _waits(
        self, where: str, params: Sequence[Any] = ()
    ) -> list[tuple[WaitRow, Delivery]]:
        rows = await self._db.run(
            f"SELECT data, expires_at, delivered FROM waits WHERE board_id = ? AND {where} "
            f"ORDER BY started_seq",
            (self._board_id, *params),
        )
        return [
            (
                _load(WaitRow, row[0]),
                Delivery(expires_at=self._db.read_time(row[1]), delivered=bool(row[2])),
            )
            for row in rows
        ]

    async def wait(self, wait_id: str) -> tuple[WaitRow, Delivery] | None:
        rows = await self._waits("wait_id = ?", (wait_id,))
        return rows[0] if rows else None

    async def open_waits(self) -> list[tuple[WaitRow, Delivery]]:
        return await self._waits(f"({_OUTSTANDING} OR {_UNDELIVERED})")

    async def undelivered_notifications(self) -> list[NotificationRow]:
        return await self._all(
            NotificationRow,
            "SELECT data FROM notifications WHERE board_id = ? AND NOT delivered "
            "ORDER BY seq, notification_id",
        )

    async def next_deadline(self) -> datetime | None:
        rows = await self._db.run(
            f"""SELECT min(due) FROM (
            SELECT expires_at AS due FROM waits WHERE board_id = ? AND {_OUTSTANDING}
            UNION ALL SELECT idle_at FROM boards WHERE board_id = ? AND {_NO_WAITS}
            ) AS deadlines""",
            [self._board_id] * 2,
        )
        return self._db.read_time(rows[0][0])


class SqlTxn(SqlReader, BoardTxn):
    async def _put(self, table: str, keys: dict[str, Any], values: dict[str, Any]) -> None:
        row = {"board_id": self._board_id, **keys, **values}
        await self._db.run(
            f"INSERT INTO {table} ({', '.join(row)}) VALUES ({_marks(row)}) "
            f"ON CONFLICT ({', '.join(['board_id', *keys])}) DO UPDATE SET "
            + ", ".join(f"{column} = excluded.{column}" for column in values),
            list(row.values()),
        )

    async def put_board(self, row: BoardRow) -> None:
        idle = row.retention.idle_timeout
        await self._put(
            "boards",
            {},
            {
                "is_open": row.open,
                "last_activity_at": self._db.time(row.last_activity_at),
                "idle_at": self._db.time(
                    row.last_activity_at + idle if row.open and idle is not None else None
                ),
                "data": row.model_dump_json(),
            },
        )

    async def append(self, event: LogEvent) -> None:
        columns = ("board_id", "seq", "ts", *_EVENT_COLUMNS, "data")
        await self._db.run(
            f"INSERT INTO events ({', '.join(columns)}) VALUES ({_marks(columns)})",
            [
                self._board_id,
                event.seq,
                self._db.time(event.ts),
                event.body.type,
                event.author.source.value,
                event.author.identity,
                *_caller(event.author.agent),
                task_of(event),
                event.model_dump_json(),
            ],
        )

    async def put_comment(self, row: CommentRow) -> None:
        await self._put(
            "comments",
            {"comment_id": row.comment_id},
            {"task_id": row.task_id, "seq": row.seq, "data": row.model_dump_json()},
        )

    async def put_task(self, row: TaskRow) -> None:
        await self._put(
            "tasks",
            {"task_id": row.task_id},
            {
                "state": row.state.value,
                "created_seq": row.created_seq,
                "last_seq": row.last_seq,
                "assignee": row.assignee,
                "data": row.model_dump_json(),
            },
        )

    async def put_member(self, row: MemberRow, status: MemberStatus) -> None:
        await self._put(
            "members",
            dict(zip(_CALLER[:3], _session(row.session), strict=True)),
            {
                "identity": row.identity,
                "identity_key": row.identity.casefold(),
                "joined_seq": row.joined_seq,
                "data": row.model_dump_json(),
                "status": status.model_dump_json(),
            },
        )

    async def put_wait(self, row: WaitRow, delivery: Delivery) -> None:
        await self._put(
            "waits",
            {"wait_id": row.wait_id},
            {
                "state": row.state.value,
                "source": "agent",
                "identity": row.identity,
                **dict(zip(_CALLER, _caller(row.caller), strict=True)),
                "started_seq": row.started_seq,
                "expires_at": self._db.time(delivery.expires_at),
                "delivered": delivery.delivered,
                "data": row.model_dump_json(),
            },
        )

    async def put_notification(self, row: NotificationRow) -> None:
        await self._put(
            "notifications",
            {"notification_id": row.notification_id},
            {"seq": row.seq, "delivered": row.delivered, "data": row.model_dump_json()},
        )

    async def saved_write(self, write_key: str) -> JsonValue | None:
        rows = await self._db.run(
            "SELECT result FROM writes WHERE board_id = ? AND write_key = ?",
            (self._board_id, write_key),
        )
        if not rows:
            return None
        return json.loads(rows[0][0]) if isinstance(rows[0][0], str) else rows[0][0]

    async def save_write(self, write_key: str, result: JsonValue) -> None:
        await self._db.run(
            "INSERT INTO writes (board_id, write_key, result) VALUES (?, ?, ?)",
            (self._board_id, write_key, json.dumps(result)),
        )


async def list_boards(db: Connection, *, limit: int, page_token: str | None) -> BoardListPage:
    where, params = "", []
    if page_token is not None:
        try:
            at, after = json.loads(base64.urlsafe_b64decode(page_token))
            last = db.time(datetime.fromisoformat(at))
        except (binascii.Error, ValueError, TypeError) as e:
            raise ValueError(f"not a page token: {page_token!r}") from e
        where = "WHERE last_activity_at < ? OR (last_activity_at = ? AND board_id > ?)"
        params = [last, last, after]
    ended = ", ".join(f"'{state.value}'" for state in sorted(ENDED))
    rows = await db.run(
        f"""SELECT board_id, data,
            (SELECT count(*) FROM members WHERE members.board_id = boards.board_id),
            (SELECT count(*) FROM tasks
             WHERE tasks.board_id = boards.board_id AND state NOT IN ({ended}))
        FROM boards {where} ORDER BY last_activity_at DESC, board_id LIMIT ?""",
        [*params, limit + 1],
    )
    boards = [
        BoardSummary(board_id=r[0], board=_load(BoardRow, r[1]), members=r[2], open_tasks=r[3])
        for r in rows[:limit]
    ]
    token = None
    if len(rows) > limit:
        end = boards[-1]
        position = json.dumps([end.board.last_activity_at.isoformat(), end.board_id])
        token = base64.urlsafe_b64encode(position.encode()).decode()
    return BoardListPage(boards=boards, next_page_token=token)


async def boards_with_pending_work(db: Connection, now: datetime) -> list[str]:
    due = db.time(now)
    rows = await db.run(
        f"""SELECT board_id FROM notifications WHERE NOT delivered
        UNION SELECT board_id FROM waits
            WHERE {_UNDELIVERED} OR ({_OUTSTANDING} AND expires_at <= ?)
        UNION SELECT board_id FROM boards WHERE idle_at <= ? AND {_NO_WAITS}
        ORDER BY board_id""",
        [due] * 2,
    )
    return [row[0] for row in rows]


def must_create_tables(found: int | None, where: str) -> bool:
    """Whether there are no tables yet, given the schema version found in ``where``. Raises if
    they are another version's: Agent Kit doesn't convert boards between versions."""
    if found is None or found == SCHEMA_VERSION:
        return found is None
    raise RuntimeError(
        f"the boards in {where} were written by another version of Agent Kit (schema version "
        f"{found}; this one uses {SCHEMA_VERSION}). Move them away or delete them, or keep "
        f"boards somewhere else"
    )
