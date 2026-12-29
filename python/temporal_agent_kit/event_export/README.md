# `event_export` — every agent session's events, in tables you can query

An agent publishes everything it does (messages, model calls, tool calls, approvals, subagent turns)
as events on its own `WorkflowStream`. That stream lives in the agent's workflow, so it answers
questions about one session, and only while the workflow's history is retained. This package copies
every agent's stream to an **event sink**, where one query can cover every session.

The stream stays the source of truth. The sink is a copy that follows it, usually by a few seconds.
Live UIs should keep reading the stream; the sink is for history, metrics and evals.

- [Query the events](#query-the-events)
- [Choose a sink](#choose-a-sink)
- [Metrics for the console](#metrics-for-the-console)
- [What the sink holds](#what-the-sink-holds)
- [How export works](#how-export-works)
- [Operating a lake](#operating-a-lake)
- [Changing this package](#changing-this-package)

## Query the events

A worker with `AgentKitPlugin` exports already; there is nothing to turn on. By default the events
go to a [DuckLake](https://ducklake.select) on the worker's machine, in `~/.temporal-agent-kit/events`
or the directory `$AGENT_KIT_EVENTS_DIR` names. Open it with DuckDB, read-only:

```python
import duckdb

from temporal_agent_kit.event_export import default_events_dir

con = duckdb.connect()
catalog = default_events_dir() / "catalog.sqlite"
con.execute(f"ATTACH 'ducklake:sqlite:{catalog}' AS lake (READ_ONLY)")
con.execute("USE lake")
con.sql("SELECT * FROM turns ORDER BY started_at DESC LIMIT 20").show()
```

DuckDB does not expand `~` in an attach string, so give it the full path. The lake exists once a
worker has exported something.

Start with the views, which have one row per turn, model call, tool call and so on.

Tokens by agent and model:

```sql
SELECT agent_type, model, count(*) AS calls, sum(usage_total_tokens) AS tokens
FROM model_calls
GROUP BY ALL
ORDER BY tokens DESC;
```

Tools that fail most:

```sql
SELECT tool_name, count(*) AS calls, count(*) FILTER (outcome = 'error') AS errors
FROM tool_calls
GROUP BY ALL
ORDER BY errors DESC;
```

Tokens a root turn cost, including every subagent turn under it:

```sql
SELECT a.session_workflow_id, a.root_turn_id, sum(m.usage_total_tokens) AS tokens
FROM turn_ancestry a
JOIN model_calls m USING (namespace, workflow_id, first_execution_run_id, turn_id)
GROUP BY ALL
ORDER BY tokens DESC;
```

A field inside a free-form payload, which is stored as JSON:

```sql
SELECT started_at, tool_input->>'$.city' AS city
FROM tool_calls
WHERE tool_name = 'get_weather';
```

Everything one agent did, in order:

```sql
SELECT seq, ts, turn_number, type
FROM events
WHERE workflow_id = 'my-session'
ORDER BY first_execution_run_id, seq;
```

Every table, column and view carries a description, so the catalog documents itself:

```sql
SELECT column_name, data_type, comment
FROM duckdb_columns()
WHERE database_name = 'lake' AND table_name = 'tool_end';
```

## Choose a sink

The sink is an option of the plugin, one per worker:

| Sink | Use it for | Across an upgrade that changes the tables |
| --- | --- | --- |
| `DEFAULT_EVENT_SINK` | Local development. The plugin's default. | **Deleted and started again, empty** |
| `DuckLakeEventSink.local(directory)` | A lake on one machine that you want to keep | Keeps its rows, gains the new columns |
| `DuckLakeEventSink(lake, ...)` | Production: a Postgres catalog and a bucket | Keeps its rows, gains the new columns |
| `NullEventSink()` | Exporting nothing, for tests or compliance | |
| Your own `EventSink` subclass | A warehouse, a queue, an internal pipeline | Up to you |

### A shared lake

```python
from temporal_agent_kit.event_export import DuckLakeEventSink
from temporal_agent_kit.plugin import AgentKitPlugin

plugin = AgentKitPlugin(
    tools=MY_TOOLS,
    event_sink=DuckLakeEventSink(
        "ducklake:postgres:dbname=events host=db.internal",
        data_path="s3://my-bucket/events/",
        setup=["INSTALL httpfs", "CREATE SECRET (TYPE s3, PROVIDER credential_chain)"],
    ),
)
```

The first argument is a DuckLake attach string naming the catalog. `data_path` is where the Parquet
files go, needed when the lake is first created. `setup` is SQL run on the DuckDB connection before
attaching, for credentials and extensions.

DuckDB downloads its `ducklake` extension, and the one for the catalog's database, the first time a
sink connects. A worker without network access needs them installed beforehand
(`INSTALL '/path/to/ducklake.duckdb_extension.gz'`), from the build that matches its DuckDB version.

### Your own sink

Subclass `EventSink` and implement `append`:

```python
from collections.abc import Sequence

from temporal_agent_kit.event_export import EventSink, ExportedStream, StreamItem


class PrintingSink(EventSink):
    async def append(
        self, stream: ExportedStream, first_seq: int, items: Sequence[StreamItem]
    ) -> None:
        for seq, item in enumerate(items, start=first_seq):
            print(stream.key.workflow_id, seq, item.event.event.type)
```

`append` must be **idempotent on `(stream.key, seq)`**, because a retried export appends the same
events again under the same `seq`. Raise to have the export retried. A SQL sink can reuse
`sink_schema.flatten`, which turns a page into rows for the tables below, and check itself against
[`conformance/goldens/*.rows.jsonl`](../../../conformance/README.md).

## Metrics for the console

The console's metrics page is an `EventSink.read_metrics` call. The plugin registers it as the
`agentkit.read_metrics` Activity, and the web server runs that as a standalone Activity on the one
task queue the registry names in `agents.toml`:

```toml
[metrics]
task_queue = "my-agent"
```

An agent's own queue will do, since its worker has the Activity already. The query therefore runs on the worker, with the connection and credentials the
sink already has, and the server never opens the sink.

- **A DuckLake sink** answers it on a read-only connection and thread of its own, so reading never
  blocks an export. It reads one report at a time, on up to 4 cores and with up to 512 MB of
  memory for DuckDB (a larger report spills to temporary files), and stops one that isn't ready after
  10 seconds, counting the wait for those ahead of it.
- **Long turns count while they work.** A turn, message, model call or tool call counts in the window
  it started in; a session counts in every window it did anything in. A DuckLake report reads only the
  turns that did something in its window, so a short window stays fast as history grows.
- **Requests share reports.** While a window's report is being read, everyone who asks for that
  window gets it. The next request after that reads a new one.
- **Your own sink** answers "unsupported" until you override it. Return a `MetricsReady` built from
  your store:

  ```python
  from temporal_agent_kit.event_export import EventSink
  from temporal_agent_kit.event_export.metrics import MetricsReport, MetricsWindow


  class WarehouseSink(EventSink):
      ...  # append, as above

      async def read_metrics(self, window: MetricsWindow) -> MetricsReport: ...
  ```

- **The page covers that worker's sink.** Agents that export to another sink aren't in it, and no
  other queue is asked when that worker is down.

To see the page with data, seed a lake with a month of made-up sessions and run any agent's worker
over it:

```bash
bazel run //python/tests/web:seed_metrics_lake -- /tmp/agent-kit-demo-lake
AGENT_KIT_EVENTS_DIR=/tmp/agent-kit-demo-lake just worker
```

## What the sink holds

The full definitions are in [`contract/event-sink.sql`](../../../contract/event-sink.sql) and
[`contract/event-sink-views.sql`](../../../contract/event-sink-views.sql).

**One table per event type**, named after it (`tool_end`, `model_interaction_ended`, …). Each has
these envelope columns, then a typed column per field of the event:

| Column | Meaning |
| --- | --- |
| `namespace`, `workflow_id`, `first_execution_run_id` | The **stream key**: which session. The run id tells apart sessions that reused a workflow id. |
| `seq` | The event's place in its stream, from 0, assigned by the exporter |
| `position` | Its offset in the workflow stream, which `subagent_message_sent.from_offset` refers to |
| `agent_id`, `agent_type` | The agent's short id, and its workflow type |
| `turn_id`, `turn_number`, `message_id` | What the event belongs to. The turn is NULL for events outside any turn, such as the first `state_snapshot`. |
| `ts`, `exported_at` | When it was published, and when it was written here |

Nested objects are flattened with a prefix (`usage` becomes `usage_input_tokens`, …). Fields with no
fixed shape, such as `tool_input` and `tool_output`, are `JSON`. An event's own `workflow_id`, which
only subagent events have, is stored as `subagent_workflow_id`.

**`events`** has the envelope and `type` of every event. Join it to an event's own table on the stream
key and `seq`.

**`turn_links`** has one row per subagent turn: which turn of which agent dispatched it.

**The views** pair up the events that open and close a span:

| View | One row per | `outcome`, NULL while unfinished |
| --- | --- | --- |
| `turns` | Turn | |
| `messages` | Inbound message | `ok`, `error` |
| `model_calls` | Model call, with token usage | `ended`, `cancelled` |
| `tool_calls` | Tool call | `ok`, `error`, `cancelled` (also NULL if it never ran) |
| `approvals` | Tool call that waited for approval | `approved`, `denied`, `cancelled` |
| `subagent_turns` | Message sent to a subagent, joined to the turn it opened | `ok`, `error` |
| `turn_ancestry` | Turn, placed in its session's subagent tree | |

Two things to know when writing queries:

- **Join on the whole stream key, never on `agent_id` or a tool id alone.** An `agent_id` is unique
  only within one subagent tree, and tool ids come from the model.
- **The tables mirror the stream, repeats included; the views keep the first event per span.** A
  retried Activity can publish an event twice. Count from the views unless you want the repeats.

A subagent and its parent export separately, so a subagent's turn can arrive before the link to its
parent does. Until then its `turn_ancestry` row has a NULL `root_turn_id`.

## How export works

```
agent workflow                          worker                              sink
──────────────                          ──────                              ────
EventExporter ── schedules ──▶ export_events Activity
  watermark, until                │  read a page ──▶ StreamReader
                                  │    (poll Query back to the agent)
                                  │  append it ────────────────────▶ EventSink.append
  watermark ◀──── returns ────────┘  one page at a time, until `until`
```

The agent keeps a **watermark**: how far export has got, and the next `seq` to assign. It exports
everything after the watermark when any of these happens:

- a turn ends;
- 30 seconds after a running turn publishes something new. A turn that is only waiting, for an approval say, starts no timers, so it can wait for days without filling its history;
- 1,000 events have been published since the last export;
- it is closing. The export runs alongside `@agent.teardown`; once that returns, the agent exports what is left, with one prompt retry, and closes whether or not that works, after 30 seconds at most.

One export runs at a time, in the background, and triggers that arrive meanwhile merge into the next.
An idle agent schedules nothing.

The choices behind it:

- **The Activity copies what the stream has committed**, rather than publishers writing to both. A
  second write would have no order relative to other publishers and no key to spot a repeat by, and it
  could disagree with the stream.
- **It reads with a Query**, so event payloads are not copied into the workflow's history.
- **An export fails fast.** An attempt gets 10 seconds, so a sink that hangs doesn't hold the Activity slots
  that tools and model calls need. Retries wait 1 minute, then twice as long each time, up to 10.
- **`until` is the stream's offset when the export was scheduled.** A Query can see events of a
  workflow task that hasn't completed; everything before `until` is committed.
- **A retry doesn't store events twice.** The same range gets the same `seq`, and the sink
  skips what is already stored. `DuckLakeEventSink` has one gap, below.

### When something is wrong

| Situation | What happens |
| --- | --- |
| The sink is unreachable | Turns carry on. The events wait in the stream, and the export is retried after 1 minute, 2, 4, 8, then every 10, even while the agent is idle. Events published meanwhile follow once it succeeds. |
| It is still unreachable when the agent closes | The agent logs how many events it didn't export and closes. They stay readable in the stream while the closed workflow's history is retained, but nothing exports them later. |
| The worker doesn't register `export_events` | The same as an unreachable sink. Use `AgentKitPlugin`, or register `EventExportActivities(client, sink).export_events`. |

## Operating a lake

**Checkpoint a production lake.** A write of up to 1,000 rows (`inlining_row_limit`) is kept as rows in
the catalog, not as a Parquet file. `await sink.checkpoint()` flushes them to Parquet, merges small
files and expires old snapshots. Queries are correct without it but slow down over time. Nothing calls
it for you: run it from one Temporal Schedule for the whole deployment, not from every worker. The
default local lake doesn't need it.

**Back up the catalog.** Without it, the Parquet files can't be read as tables. Don't edit its tables.

**Several processes can share a local lake.** SQLite lets one write at a time, so the sink retries with
a short backoff when it finds the catalog locked.

**Upgrades.** The lake records a schema version, a hash of the table definitions and views. When it
differs, a worker adds the missing tables and columns and recreates the views, or, for the default lake
only, starts it again.

## Changing this package

| File | Role |
| --- | --- |
| `stream.py` | The types that pass between the parts, and the `StreamReader` base class |
| `exporter.py` | **Workflow code.** The watermark and when to export |
| `activity.py` | `export_events`: read a page and append it |
| `workflow_stream_reader.py` | The `StreamReader` for workflow streams. The only part that knows the stream backend |
| `sink.py` | The `EventSink` base class and `NullEventSink` |
| `ducklake.py` | `DuckLakeEventSink` and the default lake |
| `sink_schema.py` | The tables, generated from the event protocol, and `flatten` |
| `views.sql` | A copy of `contract/event-sink-views.sql`. Edit that one |

`agent_workflow.py` imports this package, so it loads inside the workflow sandbox. Import `duckdb` and
`sink_schema` inside functions, as `ducklake.py` does, and create nothing like a lock at import.

After changing the event protocol or the views, regenerate what derives from them:

```bash
bazel run //contract:event_sink_update                                # the tables
bazel run //python/temporal_agent_kit/event_export:views_update       # the packaged views
bazel run //python/tests/conformance:goldens_update                   # the expected rows
```

A payload field that collides with an envelope column fails generation until it is given a name in
`_RENAMED_PAYLOAD_FIELDS`.

Tests: `bazel test //python/tests/event_export/... //python/tests/conformance:test_goldens`.

### Known gaps

- **Overlapping attempts can store a page twice.** DuckLake has no unique constraints, so
  `DuckLakeEventSink` looks for stored rows before it inserts, and can't see what another worker has
  not committed. It
  takes a write that outlasts the Activity's 10-second timeout, or a worker that loses contact with
  Temporal in the middle of one, and then commits while another worker repeats the page. The repeats have the same `seq`; the
  views count them once, `events` and the per-type tables don't. (Making every append conflict with
  its repeat isn't an option: DuckLake finds conflicts per table, so unrelated streams' appends would
  conflict too.)
- **TypeScript agents don't export yet; they must.** Both SDKs are to export the same way: the same
  Activity contract, watermark, `seq`, tables and views, checked against the same conformance rows. What
  TypeScript needs first is the poll Query, which `@temporalio/workflow-streams` doesn't have yet. The
  shared pieces, `contract/event-sink.sql`, `contract/event-sink-views.sql` and the
  `conformance/goldens/*.rows.jsonl` rows, are in place for it.
- **The Agent Kit server doesn't read the lake.** Query it with DuckDB.
