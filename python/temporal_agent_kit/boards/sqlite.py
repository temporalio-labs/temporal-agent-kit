"""Boards in SQLite: a file for one host, or memory for tests."""

from __future__ import annotations

import asyncio
import random
import sqlite3
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from temporal_agent_kit.boards import _sql
from temporal_agent_kit.boards.models import Retention
from temporal_agent_kit.boards.store import BoardListPage, BoardReader, BoardStore, BoardTxn

_POLL = 0.02


class _Connection(_sql.Connection):
    def __init__(self, db: sqlite3.Connection) -> None:
        self.db = db

    async def run(self, sql: str, params: Sequence[Any] = ()) -> list[Sequence[Any]]:
        return self.db.execute(sql, params).fetchall()

    def time(self, value: datetime | None) -> str | None:
        # One width and one zone, so that text sorts in time order.
        return None if value is None else value.astimezone(UTC).isoformat(timespec="microseconds")

    def read_time(self, value: str | None) -> datetime | None:
        return None if value is None else datetime.fromisoformat(value)


def _is_busy(error: sqlite3.OperationalError) -> bool:
    return error.sqlite_errorcode & 0xFF in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)


async def _retry_while_busy(db: sqlite3.Connection, sql: str) -> None:
    # SQLite's own busy timeout would block the event loop, and with it the operation in this
    # process that holds the lock.
    while True:
        try:
            db.execute(sql)
            return
        except sqlite3.OperationalError as e:
            if not _is_busy(e):
                raise
        await asyncio.sleep(_POLL * (0.5 + random.random()))


class SqliteBoardStore(BoardStore):
    """Boards in a SQLite file, for any number of worker processes on one host."""

    def __init__(
        self,
        path: Path | str,
        *,
        notifier_task_queue: str | None = None,
        retention: Retention = Retention(),
    ) -> None:
        super().__init__(notifier_task_queue=notifier_task_queue, retention=retention)
        self._path = Path(path).expanduser()
        self._created = False

    @classmethod
    def local(
        cls, *, notifier_task_queue: str | None = None, retention: Retention = Retention()
    ) -> SqliteBoardStore:
        """The boards of this user on this machine, for local development."""
        return cls(
            Path("~/.temporal-agent-kit/boards/boards.sqlite"),
            notifier_task_queue=notifier_task_queue,
            retention=retention,
        )

    async def open(self) -> None:
        self._path.parent.mkdir(parents=True, exist_ok=True)
        db = self._connect()
        try:
            await _retry_while_busy(db, "PRAGMA journal_mode = WAL")
            await _retry_while_busy(db, "BEGIN IMMEDIATE")
            _create_tables(db, str(self._path))
            db.execute("COMMIT")
        finally:
            db.close()
        self._created = True

    def _connect(self) -> sqlite3.Connection:
        return sqlite3.connect(self._path, timeout=0, isolation_level=None)

    @asynccontextmanager
    async def _session(self, begin: str) -> AsyncIterator[_Connection]:
        if not self._created:
            await self.open()
        db = self._connect()
        try:
            await _retry_while_busy(db, begin)
            yield _Connection(db)
            db.execute("COMMIT")
        finally:
            # Closing rolls back whatever was not committed.
            db.close()

    @asynccontextmanager
    async def transaction(self, board_id: str) -> AsyncIterator[BoardTxn]:
        async with self._session("BEGIN IMMEDIATE") as db:
            yield _sql.SqlTxn(db, board_id)

    @asynccontextmanager
    async def reader(self, board_id: str) -> AsyncIterator[BoardReader]:
        async with self._session("BEGIN") as db:
            yield _sql.SqlReader(db, board_id)

    async def list_boards(self, *, limit: int, page_token: str | None = None) -> BoardListPage:
        async with self._session("BEGIN") as db:
            return await _sql.list_boards(db, limit=limit, page_token=page_token)

    async def boards_with_pending_work(self, now: datetime) -> list[str]:
        async with self._session("BEGIN") as db:
            return await _sql.boards_with_pending_work(db, now)


class MemoryBoardStore(SqliteBoardStore):
    """Boards in this process's memory, for tests. They are gone when it exits, and agents in
    other processes don't see them."""

    def __init__(
        self, *, notifier_task_queue: str | None = None, retention: Retention = Retention()
    ) -> None:
        super().__init__(":memory:", notifier_task_queue=notifier_task_queue, retention=retention)
        # The database lasts as long as its one connection, which operations take turns on.
        self._db = sqlite3.connect(":memory:", isolation_level=None, check_same_thread=False)
        _create_tables(self._db, "memory")
        self._turn = asyncio.Lock()

    async def open(self) -> None:
        pass

    @asynccontextmanager
    async def _session(self, begin: str) -> AsyncIterator[_Connection]:
        async with self._turn:
            self._db.execute(begin)
            try:
                yield _Connection(self._db)
            except BaseException:
                self._db.execute("ROLLBACK")
                raise
            self._db.execute("COMMIT")


def _create_tables(db: sqlite3.Connection, where: str) -> None:
    # SQLite's own default is 0.
    found = db.execute("PRAGMA user_version").fetchone()[0] or None
    if _sql.must_create_tables(found, where):
        for statement in _sql.schema(
            time="TEXT", json="TEXT", field="json_extract(data, '$.body.{key}')"
        ):
            db.execute(statement)
        db.execute(f"PRAGMA user_version = {_sql.SCHEMA_VERSION}")
