"""The DuckLake event sink, and the local lake every worker and server use by default.

DuckLake keeps a lake's catalog in a SQL database (Postgres in production, a SQLite file
locally) and its data in Parquet files (a bucket, or a local directory), with small writes
stored as rows in the catalog until a checkpoint flushes them. This module only opens DuckDB,
attaches the lake and runs SQL; the ``ducklake`` DuckDB extension does the rest. ``duckdb`` is
imported only when a sink first connects, so a worker with its own sink never loads it.
"""

from __future__ import annotations

import asyncio
import os
import shutil
import tempfile
import time
from collections.abc import Callable, Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, TypeVar

from temporal_agent_kit.event_export.metrics import (
    MetricsNoEvents,
    MetricsReport,
    MetricsUnreadable,
    MetricsWindow,
)
from temporal_agent_kit.event_export.sink import EventSink
from temporal_agent_kit.event_export.stream import ExportedStream, StreamItem

if TYPE_CHECKING:
    import duckdb

    from temporal_agent_kit.event_export.sink_schema import Row, SinkRows, Table

EVENTS_DIR_ENV = "AGENT_KIT_EVENTS_DIR"
"""Overrides where the default local lake lives, for workers and the server alike."""

DEFAULT_EVENTS_DIR = Path("~/.temporal-agent-kit/events")

DEFAULT_INLINING_ROW_LIMIT = 1000
"""Writes of at most this many rows to one table are stored in the catalog, not as a Parquet
file, until a checkpoint flushes them. DuckLake's own default (10) is below a typical page."""

READ_METRICS_TIMEOUT = timedelta(seconds=10)
"""How long a metrics report may take, counting its wait for the reports ahead of it."""

_READ_THREADS = 4
"""The most cores one report uses, so reading a large lake leaves the worker the rest."""

_READ_MEMORY = "512MB"
"""The most memory DuckDB uses for one report; past it, a report spills to temporary files."""

_ALIAS = "agentkit_lake"
_INSERT_CHUNK_ROWS = 200
# Backing off from 50ms, the last retry comes about 6s after the first try.
_CONFLICT_RETRIES = 8

_T = TypeVar("_T")


def default_events_dir() -> Path:
    """Where the default local lake lives: ``$AGENT_KIT_EVENTS_DIR``, else
    ``~/.temporal-agent-kit/events``."""
    configured = os.environ.get(EVENTS_DIR_ENV)
    return Path(configured) if configured else DEFAULT_EVENTS_DIR.expanduser()


@dataclass(frozen=True)
class _Location:
    lake: str
    data_path: str | None
    directory: Path | None = None
    """For a local lake: the directory holding its catalog and data."""
    recreate: bool = False
    """Whether to delete ``directory`` and start again when the lake's tables are in another
    sink schema version's layout."""


def _local_location(directory: Path, *, recreate: bool) -> _Location:
    return _Location(
        lake=f"ducklake:sqlite:{directory / 'catalog.sqlite'}",
        data_path=f"{directory / 'data'}/",
        directory=directory,
        recreate=recreate,
    )


def _sql_string(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


class DuckLakeEventSink(EventSink):
    """An :class:`~temporal_agent_kit.event_export.EventSink` that writes to a DuckLake.

    ``lake`` is a DuckLake attach string, e.g. ``ducklake:postgres:dbname=events host=…`` or
    ``ducklake:sqlite:/var/lib/events/catalog.sqlite``. ``data_path`` is where the lake keeps
    its Parquet files (``s3://bucket/events/``, a local directory), needed when the lake is
    first created. ``setup`` runs on the DuckDB connection before attaching, for what the
    catalog and the bucket need, e.g. ``CREATE SECRET (TYPE s3, PROVIDER credential_chain)``.

    On first use the sink creates any table or column the lake lacks and recreates the span
    views. It never deletes data, and nothing in it runs a checkpoint: schedule
    :meth:`checkpoint` yourself (one Temporal Schedule for the deployment, not one per worker).
    """

    def __init__(
        self,
        lake: str,
        *,
        data_path: str | None = None,
        setup: Sequence[str] = (),
        inlining_row_limit: int = DEFAULT_INLINING_ROW_LIMIT,
    ) -> None:
        if not lake.startswith("ducklake:"):
            raise ValueError(f"expected a DuckLake attach string (ducklake:…), got {lake!r}")
        self._init(
            lambda: _Location(lake=lake, data_path=data_path),
            setup=setup,
            inlining_row_limit=inlining_row_limit,
        )

    def _init(
        self,
        location: Callable[[], _Location],
        *,
        setup: Sequence[str],
        inlining_row_limit: int,
    ) -> None:
        self._location = location
        self._setup = tuple(setup)
        self._inlining_row_limit = inlining_row_limit
        # One thread, which runs everything that touches the connection. DuckDB's calls block,
        # so on the event loop's default executor a slow lake would hold the threads the rest
        # of the worker needs (DNS lookups among them). Made on first use: the workflow
        # sandbox re-imports this module for the default sink and never connects.
        self._executor: ThreadPoolExecutor | None = None
        # Reports have one thread of their own, so an export never waits for one. More wouldn't
        # answer sooner: a report over a large lake already uses several cores.
        self._read_executor: ThreadPoolExecutor | None = None
        self._connection: duckdb.DuckDBPyConnection | None = None

    @classmethod
    def local(
        cls, directory: Path, *, inlining_row_limit: int = DEFAULT_INLINING_ROW_LIMIT
    ) -> DuckLakeEventSink:
        """A lake in ``directory`` on this machine: a SQLite catalog, which several local
        processes can share, and Parquet files beside it. It keeps its data across versions."""
        sink = cls.__new__(cls)
        sink._init(
            lambda: _local_location(directory, recreate=False),
            setup=(),
            inlining_row_limit=inlining_row_limit,
        )
        return sink

    @classmethod
    def default(cls) -> DuckLakeEventSink:
        """The default local lake, in :func:`default_events_dir` (read when it first connects).

        Unlike other lakes it starts again, empty, whenever it was written in another sink
        schema version's layout, so an upgrade never leaves it with tables nobody reads."""
        sink = cls.__new__(cls)
        sink._init(
            lambda: _local_location(default_events_dir(), recreate=True),
            setup=(),
            inlining_row_limit=DEFAULT_INLINING_ROW_LIMIT,
        )
        return sink

    async def append(
        self, stream: ExportedStream, first_seq: int, items: Sequence[StreamItem]
    ) -> None:
        if not items:
            return
        await self._run(lambda con: _append(con, stream, first_seq, items))

    async def read_metrics(self, window: MetricsWindow) -> MetricsReport:
        """The report, or why there is none after ``READ_METRICS_TIMEOUT``. A report nobody
        waits for any more is stopped, or never started."""
        if self._read_executor is None:
            self._read_executor = ThreadPoolExecutor(
                max_workers=1, thread_name_prefix="ducklake-sink-read"
            )
        read = _Read()
        report = self._read_executor.submit(self._read_metrics, window, time.time(), read)
        limit = READ_METRICS_TIMEOUT.total_seconds()
        try:
            done, _ = await asyncio.wait([asyncio.wrap_future(report)], timeout=limit)
            if done:
                return report.result()
            return MetricsUnreadable(
                source=_source_label(self._location()),
                error=(
                    f"The report took longer than {limit:g} seconds."
                    if read.started
                    else "The worker is busy with other reports. Try again in a moment."
                ),
            )
        finally:
            await _stop(report, read)

    def _read_metrics(
        self, window: MetricsWindow, now: float, read: _Read | None = None
    ) -> MetricsReport:
        """Read on a read-only connection of its own, so a report never waits for an export, or
        an export for a report, and reading never creates or recreates a lake."""
        import duckdb

        from temporal_agent_kit.event_export.ducklake_metrics import read_report

        read = read or _Read()
        read.started = True
        location = self._location()
        source = _source_label(location)
        if location.directory is not None and not (location.directory / "catalog.sqlite").exists():
            return MetricsNoEvents(source=source)
        try:
            with tempfile.TemporaryDirectory(prefix="ducklake-sink-read-") as spill:
                con = self._open(location, ["READ_ONLY"])
                read.connection = con
                try:
                    con.execute(f"SET threads = {min(_READ_THREADS, os.cpu_count() or 1)}")
                    con.execute(f"SET memory_limit = {_sql_string(_READ_MEMORY)}")
                    con.execute("SET temp_directory = ?", [spill])
                    return read_report(con, source, window, now)
                finally:
                    con.close()
        except duckdb.Error as e:
            return MetricsUnreadable(source=source, error=_without_options(str(e), location))

    async def checkpoint(self) -> None:
        """Flush rows stored in the catalog into Parquet files, merge small files, expire old
        snapshots and delete files nothing references. Queries are correct without it; they
        get slower the longer it doesn't run."""
        await self._run(lambda con: con.execute(f"CHECKPOINT {_ALIAS}"))

    def close(self) -> None:
        executor = self._connection_thread()
        executor.submit(self._disconnect).result()
        executor.shutdown()
        self._executor = None
        if self._read_executor is not None:
            self._read_executor.shutdown()
            self._read_executor = None

    def _disconnect(self) -> None:
        if self._connection is not None:
            self._connection.close()
            self._connection = None

    def _connection_thread(self) -> ThreadPoolExecutor:
        if self._executor is None:
            self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="ducklake-sink")
        return self._executor

    async def _run(self, work: Callable[[duckdb.DuckDBPyConnection], object]) -> None:
        await asyncio.get_running_loop().run_in_executor(
            self._connection_thread(), lambda: _retry_conflicts(lambda: work(self._connect()))
        )

    def _connect(self) -> duckdb.DuckDBPyConnection:
        if self._connection is None:
            location = self._location()
            con = self._attach(location)
            if (
                location.recreate
                and location.directory is not None
                and _stored_version(con) not in (None, _current_version())
            ):
                con.close()
                shutil.rmtree(location.directory)
                con = self._attach(location)
            try:
                _retry_conflicts(lambda: _ensure_schema(con))
            except BaseException:
                con.close()
                raise
            self._connection = con
        return self._connection

    def _attach(self, location: _Location) -> duckdb.DuckDBPyConnection:
        if location.directory is not None:
            (location.directory / "data").mkdir(parents=True, exist_ok=True)
        return self._open(location, [f"DATA_INLINING_ROW_LIMIT {self._inlining_row_limit}"])

    def _open(self, location: _Location, options: Sequence[str]) -> duckdb.DuckDBPyConnection:
        import duckdb

        con = duckdb.connect()
        try:
            for statement in self._setup:
                con.execute(statement)
            con.execute("INSTALL ducklake")
            con.execute("LOAD ducklake")
            options = [*options]
            if location.data_path is not None:
                options.append(f"DATA_PATH {_sql_string(location.data_path)}")
            con.execute(f"ATTACH {_sql_string(location.lake)} AS {_ALIAS} ({', '.join(options)})")
            con.execute(f"USE {_ALIAS}")
        except BaseException:
            con.close()
            raise
        return con


@dataclass
class _Read:
    """What a report being read on the read thread has got to."""

    started: bool = False
    connection: duckdb.DuckDBPyConnection | None = None


async def _stop(report: Future[MetricsReport], read: _Read) -> None:
    """Take ``report`` off the queue, or interrupt the query it is running."""
    if report.done() or report.cancel():
        return
    # An interrupt between two of the report's queries does nothing, so repeat it. Give up after
    # a second: a call that is waiting on the network can't be interrupted.
    for _ in range(20):
        if read.connection is not None:
            read.connection.interrupt()
        await asyncio.sleep(0.05)
        if report.done():
            return


def _catalog_options(location: _Location) -> str | None:
    """The attach string's connection options, which can hold a password; ``None`` for a catalog
    that is a file."""
    kind, _, rest = location.lake.removeprefix("ducklake:").partition(":")
    return None if kind in ("sqlite", "duckdb") or not rest else rest


def _source_label(location: _Location) -> str:
    """What to call the lake where anyone can read it: never its connection options."""
    if location.directory is not None:
        return str(location.directory)
    options = _catalog_options(location)
    return location.lake if options is None else location.lake.removesuffix(options) + "…"


def _without_options(message: str, location: _Location) -> str:
    """``message`` with the connection options it may quote left out."""
    options = _catalog_options(location)
    return message if options is None else message.replace(options, "…")


DEFAULT_EVENT_SINK = DuckLakeEventSink.default()
"""The sink ``AgentKitPlugin`` exports to unless given another: the default local lake."""


def _current_version() -> str:
    from temporal_agent_kit.event_export.sink_schema import sink_schema_version

    return sink_schema_version()


def _lost_to_another_writer(error: Exception) -> bool:
    """Whether ``error`` means another writer got there first: a DuckLake write conflict, or a
    SQLite catalog that another process holds locked."""
    import duckdb

    return isinstance(error, duckdb.TransactionException) or (
        isinstance(error, duckdb.Error) and "database is locked" in str(error)
    )


def _retry_conflicts(work: Callable[[], _T]) -> _T:
    """Run ``work``, again while it loses to another writer of the lake."""
    for attempt in range(_CONFLICT_RETRIES):
        try:
            return work()
        except Exception as e:
            if attempt == _CONFLICT_RETRIES - 1 or not _lost_to_another_writer(e):
                raise
            time.sleep(0.05 * 2**attempt)
    raise AssertionError("unreachable")


def _transaction(con: duckdb.DuckDBPyConnection, work: Callable[[], None]) -> None:
    con.execute("BEGIN TRANSACTION")
    try:
        work()
    except BaseException:
        con.execute("ROLLBACK")
        raise
    con.execute("COMMIT")


def _table_columns(con: duckdb.DuckDBPyConnection) -> dict[str, set[str]]:
    rows = con.execute(
        "SELECT table_name, column_name FROM duckdb_columns() WHERE database_name = ?",
        [_ALIAS],
    ).fetchall()
    columns: dict[str, set[str]] = {}
    for table, column in rows:
        columns.setdefault(table, set()).add(column)
    return columns


def _stored_version(con: duckdb.DuckDBPyConnection) -> str | None:
    from temporal_agent_kit.event_export.sink_schema import SCHEMA_VERSION_TABLE

    if SCHEMA_VERSION_TABLE not in _table_columns(con):
        return None
    row = con.execute(f"SELECT max(version) FROM {SCHEMA_VERSION_TABLE}").fetchone()
    return None if row is None else row[0]


def _ensure_schema(con: duckdb.DuckDBPyConnection) -> None:
    """Bring the lake's tables and views to this version's layout, adding what is missing."""
    from temporal_agent_kit.event_export.sink_schema import (
        EVENTS_TABLE,
        SCHEMA_VERSION_TABLE,
        sink_schema,
        views_sql,
    )

    version = _current_version()
    if _stored_version(con) == version:
        return

    def ensure() -> None:
        existing = _table_columns(con)
        schema = sink_schema()
        partitioned = {EVENTS_TABLE, *(t.name for t in schema.event_tables)}
        for table in schema.tables:
            have = existing.get(table.name)
            if have is None:
                for statement in table.statements():
                    con.execute(statement)
                if table.name in partitioned:
                    # Files hold one day of one stream's events in order, so a query for a
                    # session or a time range reads only the files it needs.
                    con.execute(
                        f"ALTER TABLE {table.name} SET PARTITIONED BY (year(ts), month(ts), day(ts))"
                    )
                    con.execute(
                        f"ALTER TABLE {table.name} SET SORTED BY "
                        "(namespace, workflow_id, first_execution_run_id, seq)"
                    )
                continue
            for column in table.columns:
                if column.name not in have:
                    # Rows written before the column existed have no value for it.
                    con.execute(f"ALTER TABLE {table.name} ADD COLUMN {column.name} {column.type}")
                con.execute(
                    f"COMMENT ON COLUMN {table.name}.{column.name} IS "
                    f"{_sql_string(column.description)}"
                )
            con.execute(f"COMMENT ON TABLE {table.name} IS {_sql_string(table.description)}")
        con.execute(views_sql())
        con.execute(f"DELETE FROM {SCHEMA_VERSION_TABLE}")
        con.execute(f"INSERT INTO {SCHEMA_VERSION_TABLE} VALUES (?)", [version])

    _transaction(con, ensure)


def _insert(con: duckdb.DuckDBPyConnection, table: Table, rows: Sequence[Row]) -> None:
    names = ", ".join(c.name for c in table.columns)
    placeholders = "(" + ", ".join("?" for _ in table.columns) + ")"
    for start in range(0, len(rows), _INSERT_CHUNK_ROWS):
        chunk = rows[start : start + _INSERT_CHUNK_ROWS]
        con.execute(
            f"INSERT INTO {table.name} ({names}) VALUES {', '.join(placeholders for _ in chunk)}",
            [value for row in chunk for value in row],
        )


_SEQ = 3  # an envelope row's seq column


def _append(
    con: duckdb.DuckDBPyConnection,
    stream: ExportedStream,
    first_seq: int,
    items: Sequence[StreamItem],
) -> None:
    from temporal_agent_kit.event_export.sink_schema import flatten, sink_schema

    schema = sink_schema()
    rows: SinkRows = flatten(stream, first_seq, items, datetime.now(UTC))
    key = stream.key

    def write() -> None:
        # DuckLake has no unique constraints: skip what an earlier attempt already stored.
        stored = {
            seq
            for (seq,) in con.execute(
                "SELECT seq FROM events WHERE namespace = ? AND workflow_id = ? "
                "AND first_execution_run_id = ? AND seq BETWEEN ? AND ?",
                [
                    key.namespace,
                    key.workflow_id,
                    key.first_execution_run_id,
                    first_seq,
                    first_seq + len(items) - 1,
                ],
            ).fetchall()
        }
        _insert(con, schema.events, [r for r in rows.events if r[_SEQ] not in stored])
        for table in schema.event_tables:
            table_rows = rows.by_table.get(table.name, [])
            _insert(con, table, [r for r in table_rows if r[_SEQ] not in stored])
        _insert(con, schema.turn_links, _new_links(con, rows.turn_links))

    _transaction(con, write)


def _new_links(con: duckdb.DuckDBPyConnection, links: Sequence[Row]) -> list[Row]:
    """The links in ``links`` to subagent turns no link is stored for yet, first one first."""
    if not links:
        return []
    child_workflows = sorted({str(link[1]) for link in links})
    taken = {
        (namespace, workflow_id, turn)
        for namespace, workflow_id, turn in con.execute(
            "SELECT namespace, child_workflow_id, child_turn_number FROM turn_links "
            "WHERE list_contains(?, child_workflow_id)",
            [child_workflows],
        ).fetchall()
    }
    new: list[Row] = []
    for link in links:
        link_key = (link[0], link[1], link[3])
        if link_key not in taken:
            taken.add(link_key)
            new.append(link)
    return new
