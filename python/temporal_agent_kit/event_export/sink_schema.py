"""The sink's tables, generated from the event protocol, and the flattener that turns exported
events into their rows.

Every event type gets its own table, named after the type, holding the envelope columns and
one typed column per payload field. ``events`` holds the envelope and ``type`` of every event,
in stream order, and ``turn_links`` holds one row per subagent dispatch. The span views over
them are hand-written (``views.sql``, a copy of ``contract/event-sink-views.sql``).

Both SDKs derive the tables from ``contract/protocol.schema.json`` the same way, so their sinks
write identical rows; :func:`dump_sink_schema` is ``contract/event-sink.sql``. The sink schema
version, a hash of the tables and the views, says whether a lake was written in this layout.
"""

from __future__ import annotations

import functools
import hashlib
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from importlib import resources
from typing import Any, cast

from pydantic import JsonValue

from temporal_agent_kit.agent_protocol.events import AgentEventType
from temporal_agent_kit.agent_schema import protocol_schema
from temporal_agent_kit.event_export.stream import ExportedStream, StreamItem

EVENTS_TABLE = "events"
TURN_LINKS_TABLE = "turn_links"
SCHEMA_VERSION_TABLE = "agentkit_schema"

# A payload field whose name an envelope column already has is stored under another name.
_RENAMED_PAYLOAD_FIELDS = {"workflow_id": "subagent_workflow_id"}


class SqlType(StrEnum):
    VARCHAR = "VARCHAR"
    VARCHAR_LIST = "VARCHAR[]"
    INTEGER = "INTEGER"
    BIGINT = "BIGINT"
    DOUBLE = "DOUBLE"
    BOOLEAN = "BOOLEAN"
    JSON = "JSON"
    TIMESTAMPTZ = "TIMESTAMPTZ"


@dataclass(frozen=True)
class Column:
    name: str
    type: SqlType
    nullable: bool
    description: str
    path: tuple[str, ...] = ()
    """For a payload column, where its value sits in the payload's JSON."""

    def ddl(self) -> str:
        return f"{self.name} {self.type}" + ("" if self.nullable else " NOT NULL")


@dataclass(frozen=True)
class Table:
    name: str
    description: str
    columns: tuple[Column, ...]
    event_type: AgentEventType | None = None
    """The event type whose events this table holds, for a per-type table."""

    @property
    def payload_columns(self) -> tuple[Column, ...]:
        return tuple(c for c in self.columns if c.path)

    def statements(self) -> list[str]:
        body = ",\n".join(f"    {c.ddl()}" for c in self.columns)
        return [
            f"CREATE TABLE IF NOT EXISTS {self.name} (\n{body}\n)",
            f"COMMENT ON TABLE {self.name} IS {_sql_string(self.description)}",
            *(
                f"COMMENT ON COLUMN {self.name}.{c.name} IS {_sql_string(c.description)}"
                for c in self.columns
            ),
        ]


ENVELOPE_COLUMNS: tuple[Column, ...] = (
    Column("namespace", SqlType.VARCHAR, False, "The Temporal namespace of the agent's workflow."),
    Column("workflow_id", SqlType.VARCHAR, False, "The agent's workflow id."),
    Column(
        "first_execution_run_id",
        SqlType.VARCHAR,
        False,
        "The run id of the first run of the agent's workflow. With namespace and workflow_id it "
        "identifies the stream: it stays the same across Continue-As-New and changes when a "
        "closed workflow id is reused for a new session.",
    ),
    Column(
        "seq",
        SqlType.BIGINT,
        False,
        "The event's ordinal in its stream, from 0, assigned by the exporter. Unique per stream "
        "key; the order of the stream.",
    ),
    Column(
        "position",
        SqlType.BIGINT,
        False,
        "The event's position in its stream as the stream backend numbers it (a workflow "
        "stream's global offset). subagent_message_sent.from_offset refers to it.",
    ),
    Column(
        "agent_id",
        SqlType.VARCHAR,
        False,
        "The short id the agent stamps on its events, unique within one subagent tree only. A "
        "label: join on the stream key instead.",
    ),
    Column("agent_type", SqlType.VARCHAR, False, "The agent's registered workflow type."),
    Column(
        "turn_id",
        SqlType.VARCHAR,
        True,
        "The turn the event belongs to; NULL for an event published outside any turn.",
    ),
    Column(
        "turn_number",
        SqlType.INTEGER,
        True,
        "The turn's number within its stream, from 1; NULL for an event published outside any "
        "turn.",
    ),
    Column(
        "message_id",
        SqlType.VARCHAR,
        True,
        "The inbound message whose dispatch produced the event; NULL for events about no one "
        "message (turn_started, turn_end, resolutions published from an update handler).",
    ),
    Column("ts", SqlType.TIMESTAMPTZ, False, "When the agent published the event."),
    Column("exported_at", SqlType.TIMESTAMPTZ, False, "When the exporter wrote the row."),
)

_ENVELOPE_NAMES = frozenset(c.name for c in ENVELOPE_COLUMNS)

TURN_LINKS_COLUMNS: tuple[Column, ...] = (
    Column("namespace", SqlType.VARCHAR, False, "The namespace of both agents."),
    Column(
        "child_workflow_id",
        SqlType.VARCHAR,
        False,
        "The subagent's workflow id (never reused: it embeds a fresh UUID).",
    ),
    Column("child_agent_id", SqlType.VARCHAR, False, "The subagent's agent_id."),
    Column(
        "child_turn_number",
        SqlType.INTEGER,
        False,
        "The subagent's turn the dispatch opened, its turn_number.",
    ),
    Column("parent_workflow_id", SqlType.VARCHAR, False, "The dispatching agent's workflow id."),
    Column(
        "parent_first_execution_run_id",
        SqlType.VARCHAR,
        False,
        "The dispatching agent's first_execution_run_id.",
    ),
    Column("parent_agent_id", SqlType.VARCHAR, False, "The dispatching agent's agent_id."),
    Column("parent_turn_id", SqlType.VARCHAR, False, "The dispatching agent's turn."),
    Column("parent_turn_number", SqlType.INTEGER, False, "That turn's turn_number."),
    Column(
        "parent_seq",
        SqlType.BIGINT,
        False,
        "The seq of the subagent_message_sent event in the dispatching agent's stream.",
    ),
)


def _sql_string(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


class _Columns:
    """Flattens one event type's payload schema into typed columns."""

    def __init__(self, defs: Mapping[str, Any]) -> None:
        self._defs = defs

    def _ref(self, schema: Mapping[str, Any]) -> tuple[str, Mapping[str, Any]] | None:
        ref = schema.get("$ref")
        if ref is None:
            return None
        name = cast(str, ref).rsplit("/", 1)[1]
        return name, self._defs[name]

    def of_model(
        self, model: Mapping[str, Any], prefix: str, path: tuple[str, ...], nullable: bool
    ) -> list[Column]:
        required = set(model.get("required", ()))
        columns: list[Column] = []
        for name, schema in model["properties"].items():
            if not path and name == "type":
                continue
            columns.extend(
                self.of_field(
                    schema,
                    prefix + name,
                    (*path, name),
                    nullable or name not in required,
                )
            )
        return columns

    def of_field(
        self, schema: Mapping[str, Any], name: str, path: tuple[str, ...], nullable: bool
    ) -> list[Column]:
        description = cast(str, schema.get("description", ""))
        variants = schema.get("anyOf")
        if variants is not None:
            present = [v for v in variants if v.get("type") != "null"]
            nullable = nullable or len(present) < len(variants)
            if len(present) != 1:
                return [Column(name, SqlType.JSON, True, description, path)]
            schema = {**present[0], **({"description": description} if description else {})}
        resolved = self._ref(schema)
        if resolved is not None:
            ref_name, target = resolved
            description = description or cast(str, target.get("description", ""))
            if ref_name == "JsonValue":
                return [Column(name, SqlType.JSON, True, description, path)]
            if "properties" in target:
                return self.of_model(target, f"{name}_", path, nullable)
            schema = {**target, "description": description}
        if "enum" in schema or "const" in schema:
            return [Column(name, SqlType.VARCHAR, nullable, description, path)]
        match schema.get("type"):
            case "string":
                sql_type = SqlType.VARCHAR
            case "integer":
                sql_type = SqlType.BIGINT
            case "number":
                sql_type = SqlType.DOUBLE
            case "boolean":
                sql_type = SqlType.BOOLEAN
            case "object":
                sql_type = SqlType.JSON
            case "array" if schema.get("items", {}).get("type") == "string":
                sql_type = SqlType.VARCHAR_LIST
            case "array":
                sql_type = SqlType.JSON
            case other:
                raise ValueError(f"no sink column type for {name!r} (JSON Schema type {other!r})")
        return [Column(name, sql_type, nullable, description, path)]


def _event_table(defs: Mapping[str, Any], model: Mapping[str, Any]) -> Table:
    event_type = AgentEventType(model["properties"]["type"]["const"])
    payload = _Columns(defs).of_model(model, "", (), False)
    columns: list[Column] = []
    for column in payload:
        if column.name in _ENVELOPE_NAMES:
            renamed = _RENAMED_PAYLOAD_FIELDS.get(column.name)
            if renamed is None:
                raise ValueError(
                    f"{event_type}.{column.name} has the name of an envelope column; give it "
                    "another column name in _RENAMED_PAYLOAD_FIELDS"
                )
            column = Column(renamed, column.type, column.nullable, column.description, column.path)
        columns.append(column)
    names = [c.name for c in columns]
    if len(set(names)) != len(names):
        raise ValueError(f"{event_type} flattens to duplicate column names: {names}")
    return Table(
        name=event_type.value,
        description=cast(str, model.get("description", "")),
        columns=(*ENVELOPE_COLUMNS, *columns),
        event_type=event_type,
    )


@dataclass(frozen=True)
class SinkSchema:
    """Every table the sink writes, in the order they are created."""

    events: Table
    turn_links: Table
    schema_version: Table
    event_tables: tuple[Table, ...]
    by_type: Mapping[AgentEventType, Table] = field(repr=False)

    @property
    def tables(self) -> tuple[Table, ...]:
        return (self.schema_version, self.events, self.turn_links, *self.event_tables)


@functools.cache
def sink_schema() -> SinkSchema:
    """The sink's tables, from the protocol's JSON Schema."""
    protocol = protocol_schema()
    defs = protocol["$defs"]
    event_tables = tuple(
        _event_table(defs, defs[item["$ref"].rsplit("/", 1)[1]])
        for item in protocol["stream_items"]
    )
    events = Table(
        name=EVENTS_TABLE,
        description="Every exported event's envelope and type, one row per event in stream order. "
        "Join to the event's own table, named after its type, on the stream key and seq.",
        columns=(
            *ENVELOPE_COLUMNS,
            Column("type", SqlType.VARCHAR, False, "The event type: the name of its own table."),
        ),
    )
    turn_links = Table(
        name=TURN_LINKS_TABLE,
        description="One row per subagent dispatch (subagent_message_sent): the subagent turn it "
        "opened and the turn that opened it. The first dispatch of a subagent turn wins.",
        columns=TURN_LINKS_COLUMNS,
    )
    schema_version = Table(
        name=SCHEMA_VERSION_TABLE,
        description="The sink schema version the tables were created in: a hash of their "
        "definitions and the span views.",
        columns=(Column("version", SqlType.VARCHAR, False, "The sink schema version."),),
    )
    return SinkSchema(
        events=events,
        turn_links=turn_links,
        schema_version=schema_version,
        event_tables=event_tables,
        by_type={t.event_type: t for t in event_tables if t.event_type is not None},
    )


def dump_sink_schema() -> str:
    """The sink's table definitions and comments, as SQL: ``contract/event-sink.sql``."""
    statements = [s for table in sink_schema().tables for s in table.statements()]
    header = (
        "-- The tables an event sink writes, generated from protocol.schema.json by\n"
        "-- `temporal-agent-kit schema --event-sink`. The span views over them are in\n"
        "-- event-sink-views.sql.\n\n"
    )
    return header + "".join(f"{s};\n\n" for s in statements).rstrip("\n") + "\n"


@functools.cache
def views_sql() -> str:
    """The hand-written span views (``contract/event-sink-views.sql``)."""
    return resources.files(__package__).joinpath("views.sql").read_text(encoding="utf-8")


@functools.cache
def sink_schema_version() -> str:
    """A hash of the table definitions and the span views: equal exactly when the layout is."""
    digest = hashlib.sha256()
    digest.update(dump_sink_schema().encode())
    digest.update(views_sql().encode())
    return digest.hexdigest()[:16]


Row = tuple[object, ...]


@dataclass
class SinkRows:
    """One page's rows, per table, in each table's column order."""

    events: list[Row] = field(default_factory=list)
    turn_links: list[Row] = field(default_factory=list)
    by_table: dict[str, list[Row]] = field(default_factory=dict)


def _payload_value(payload: Mapping[str, JsonValue], column: Column) -> object:
    value: JsonValue = cast(JsonValue, payload)
    for key in column.path:
        if not isinstance(value, dict):
            return None
        value = value.get(key)
    if value is None:
        return None
    if column.type is SqlType.JSON:
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    return value


def flatten(
    stream: ExportedStream,
    first_seq: int,
    items: Sequence[StreamItem],
    exported_at: datetime,
) -> SinkRows:
    """The rows for ``items``, whose ``seq`` start at ``first_seq``."""
    schema = sink_schema()
    rows = SinkRows()
    key = stream.key
    for seq, item in enumerate(items, start=first_seq):
        envelope = item.event
        in_turn = envelope.turn_id != ""
        envelope_row: Row = (
            key.namespace,
            key.workflow_id,
            key.first_execution_run_id,
            seq,
            item.position,
            envelope.agent_id,
            stream.agent_type,
            envelope.turn_id if in_turn else None,
            envelope.turn_number if in_turn else None,
            envelope.message_id,
            datetime.fromtimestamp(envelope.timestamp, tz=UTC),
            exported_at,
        )
        event = envelope.event
        table = schema.by_type[event.type]
        payload = cast(Mapping[str, JsonValue], event.model_dump(mode="json"))
        rows.events.append((*envelope_row, table.name))
        rows.by_table.setdefault(table.name, []).append(
            (*envelope_row, *(_payload_value(payload, c) for c in table.payload_columns))
        )
        if event.type == AgentEventType.SUBAGENT_MESSAGE_SENT and in_turn:
            rows.turn_links.append(
                (
                    key.namespace,
                    payload["workflow_id"],
                    payload["subagent_id"],
                    payload["subagent_turn"],
                    key.workflow_id,
                    key.first_execution_run_id,
                    envelope.agent_id,
                    envelope.turn_id,
                    envelope.turn_number,
                    seq,
                )
            )
    return rows
