"""Boards in Postgres, for workers on any number of hosts."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from datetime import datetime
from typing import TYPE_CHECKING, Any

from temporal_agent_kit.boards import _sql
from temporal_agent_kit.boards.models import Retention
from temporal_agent_kit.boards.store import BoardListPage, BoardReader, BoardStore, BoardTxn

if TYPE_CHECKING:
    from psycopg import AsyncConnection
    from psycopg_pool import AsyncConnectionPool

SCHEMA = "agentkit_boards"

_LOCK = f"SELECT pg_advisory_xact_lock(hashtextextended('{SCHEMA}:' || %s, 0))"
_SNAPSHOT = "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"


class _Connection(_sql.Connection):
    def __init__(self, connection: AsyncConnection[Any]) -> None:
        self._connection = connection

    async def run(self, sql: str, params: Sequence[Any] = ()) -> list[Sequence[Any]]:
        cursor = await self._connection.execute(sql.replace("?", "%s").encode(), params)
        return await cursor.fetchall() if cursor.description else []

    def time(self, value: datetime | None) -> datetime | None:
        return value

    def read_time(self, value: datetime | None) -> datetime | None:
        return value


class PostgresBoardStore(BoardStore):
    """Boards in a Postgres database, in tables of their own schema, ``agentkit_boards``.

    Needs the ``boards-postgres`` extra. ``notifier_task_queue`` has no default here: workers on
    several queues can share the database, and only you know which of them should wake agents.
    The agents' own queue will do.
    """

    def __init__(
        self,
        connection_string: str,
        *,
        notifier_task_queue: str,
        retention: Retention = Retention(),
        max_connections: int = 10,
    ) -> None:
        super().__init__(notifier_task_queue=notifier_task_queue, retention=retention)
        try:
            import psycopg_pool  # noqa: F401
        except ImportError as e:
            raise ImportError(
                "PostgresBoardStore needs a Postgres driver: "
                "pip install 'temporal-agent-kit[boards-postgres]'"
            ) from e
        self._connection_string = connection_string
        self._max_connections = max_connections
        self._pool: AsyncConnectionPool[Any] | None = None
        self._opening = asyncio.Lock()

    async def open(self) -> None:
        async with self._opening:
            if self._pool is None:
                self._pool = await self._open_pool()

    async def _open_pool(self) -> AsyncConnectionPool[Any]:
        from psycopg_pool import AsyncConnectionPool

        async def configure(connection: AsyncConnection[Any]) -> None:
            await connection.execute(f"SET search_path TO {SCHEMA}")
            # Frees a board's lock if a worker hangs while holding it.
            await connection.execute("SET idle_in_transaction_session_timeout = '30s'")
            await connection.commit()

        pool = AsyncConnectionPool(
            self._connection_string,
            min_size=1,
            max_size=self._max_connections,
            configure=configure,
            check=AsyncConnectionPool.check_connection,
            open=False,
        )
        try:
            await pool.open(wait=True)
            async with pool.connection() as connection:
                await _create_tables(connection)
        except BaseException:
            await pool.close()
            raise
        return pool

    async def close(self) -> None:
        async with self._opening:
            pool, self._pool = self._pool, None
            if pool is not None:
                await pool.close()

    @asynccontextmanager
    async def _session(self, begin: str, params: Sequence[Any] = ()) -> AsyncIterator[_Connection]:
        if self._pool is None:
            await self.open()
        assert self._pool is not None
        # The pool commits on a normal exit and rolls back on an exception.
        async with self._pool.connection() as connection:
            await connection.execute(begin.encode(), params)
            yield _Connection(connection)

    @asynccontextmanager
    async def transaction(self, board_id: str) -> AsyncIterator[BoardTxn]:
        # READ COMMITTED, Postgres's default, reads what the lock's last holder committed. The
        # lock is advisory because a board's first write has no row to lock yet.
        async with self._session(_LOCK, (board_id,)) as db:
            yield _sql.SqlTxn(db, board_id)

    @asynccontextmanager
    async def reader(self, board_id: str) -> AsyncIterator[BoardReader]:
        async with self._session(_SNAPSHOT) as db:
            yield _sql.SqlReader(db, board_id)

    async def list_boards(self, *, limit: int, page_token: str | None = None) -> BoardListPage:
        async with self._session(_SNAPSHOT) as db:
            return await _sql.list_boards(db, limit=limit, page_token=page_token)

    async def boards_with_pending_work(self, now: datetime) -> list[str]:
        async with self._session(_SNAPSHOT) as db:
            return await _sql.boards_with_pending_work(db, now)


async def _create_tables(connection: AsyncConnection[Any]) -> None:
    await connection.execute(_LOCK.encode(), ("",))
    cursor = await connection.execute(
        "SELECT to_regnamespace(%s) IS NOT NULL, to_regclass(%s) IS NOT NULL",
        (SCHEMA, f"{SCHEMA}.schema_version"),
    )
    row = await cursor.fetchone()
    assert row is not None
    has_schema, has_version = row
    # Asked for only when it's missing: a user without the right to create it can still use one an
    # admin made.
    if not has_schema:
        await connection.execute(f"CREATE SCHEMA {SCHEMA}")
    found = None
    if has_version:
        cursor = await connection.execute("SELECT max(version) FROM schema_version")
        found = (await cursor.fetchone() or (None,))[0]
    if not _sql.must_create_tables(found, f"the {SCHEMA!r} schema"):
        return
    for statement in _sql.schema(
        time="TIMESTAMPTZ", json="JSONB", field="(data -> 'body' ->> '{key}')"
    ):
        await connection.execute(statement.encode())
    await connection.execute("CREATE TABLE IF NOT EXISTS schema_version (version INTEGER NOT NULL)")
    await connection.execute("INSERT INTO schema_version VALUES (%s)", (_sql.SCHEMA_VERSION,))
