"""The built-in stores pass the conformance suite, and the suite catches stores that don't.

Set ``BOARDS_TEST_POSTGRES`` to a connection string to check ``PostgresBoardStore`` too.
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path

import pytest

from temporal_agent_kit.boards import MemoryBoardStore, SqliteBoardStore, _sql
from temporal_agent_kit.boards.conformance import run_store_conformance
from temporal_agent_kit.boards.fold import TaskRow, WaitRow
from temporal_agent_kit.boards.store import BoardTxn, Delivery


async def test_the_memory_store_conforms():
    report = await run_store_conformance(MemoryBoardStore())
    assert not report.failed, report


async def test_the_sqlite_store_conforms(tmp_path: Path):
    report = await run_store_conformance(SqliteBoardStore(tmp_path / "boards" / "boards.sqlite"))
    assert not report.failed, report


@pytest.mark.skipif("BOARDS_TEST_POSTGRES" not in os.environ, reason="needs a Postgres server")
async def test_the_postgres_store_conforms():
    from temporal_agent_kit.boards import PostgresBoardStore

    store = PostgresBoardStore(os.environ["BOARDS_TEST_POSTGRES"], notifier_task_queue="agents")
    try:
        report = await run_store_conformance(store)
        assert not report.failed, report
    finally:
        await store.close()


class _KeepsWhatFailed(MemoryBoardStore):
    """Commits an operation that raised."""

    @asynccontextmanager
    async def transaction(self, board_id: str) -> AsyncIterator[BoardTxn]:
        failure: BaseException | None = None
        async with super().transaction(board_id) as txn:
            try:
                yield txn
            except BaseException as e:  # noqa: BLE001
                failure = e
        if failure is not None:
            raise failure


class _ForgetfulTxn(_sql.SqlTxn):
    async def saved_write(self, write_key: str) -> None:
        return None

    async def put_wait(self, row: WaitRow, delivery: Delivery) -> None:
        anonymous = row.caller.model_copy(update={"tool_id": None})
        await super().put_wait(row.model_copy(update={"caller": anonymous}), delivery)

    async def put_task(self, row: TaskRow) -> None:
        await super().put_task(row.model_copy(update={"labels": {}, "blocked_by": None}))


class _Forgets(MemoryBoardStore):
    """Loses saved writes, a wait's tool call and what blocks a task."""

    @asynccontextmanager
    async def transaction(self, board_id: str) -> AsyncIterator[BoardTxn]:
        async with self._session("BEGIN") as db:
            yield _ForgetfulTxn(db, board_id)


class _LocksTooLate(SqliteBoardStore):
    """Takes the lock at an operation's first write, not before its first read."""

    @asynccontextmanager
    async def transaction(self, board_id: str) -> AsyncIterator[BoardTxn]:
        async with self._session("BEGIN") as db:
            txn = _sql.SqlTxn(db, board_id)
            await txn.board()
            await asyncio.sleep(0)
            yield txn


async def test_the_suite_catches_a_store_that_keeps_failed_operations():
    failed = {c.name for c in (await run_store_conformance(_KeepsWhatFailed())).failed}
    assert failed == {
        "a_crash_loses_and_repeats_nothing",
        "tasks_become_ready_when_their_needs_are_done",
    }


async def test_the_suite_catches_a_store_that_loses_what_it_was_given():
    failed = {c.name for c in (await run_store_conformance(_Forgets())).failed}
    assert failed >= {
        "a_repeated_write_changes_nothing",
        "a_failed_need_blocks_until_needs_change",
        "rows_keep_their_caller_ids",
        "a_crash_loses_and_repeats_nothing",
    }


async def test_the_suite_catches_a_store_that_does_not_serialize_a_boards_writes(tmp_path: Path):
    failed = {
        c.name for c in (await run_store_conformance(_LocksTooLate(tmp_path / "b.sqlite"))).failed
    }
    assert failed >= {"seq_never_repeats_or_skips", "one_claim_wins"}


@pytest.mark.parametrize("version", [1, 99])
async def test_a_file_from_another_version_is_refused_and_left_alone(tmp_path: Path, version: int):
    path = tmp_path / "boards.sqlite"
    store = SqliteBoardStore(path)
    await store.open()
    db = store._connect()
    db.execute(f"PRAGMA user_version = {version}")
    db.close()
    with pytest.raises(RuntimeError, match="another version of Agent Kit"):
        await SqliteBoardStore(path).boards_with_pending_work(datetime.now(UTC))
