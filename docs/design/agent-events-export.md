# Queryable event history for every agent session — export design
 
Follows [`duckdb-evaluator-input.md`](duckdb-evaluator-input.md). Repo: `temporalio-labs/temporal-agent-kit` @ `c5094d1`.
The repo has no Redis stream backend yet (no branch either), so this design depends only on what
any stream backend has to provide.
 
**Position:** yes, export every session. Do it as a **projection of the stream**, not as a second
write in `publish()`. The stream remains the log, and it decides the order. The store is a derived
copy, written by one export Activity that the agent schedules and that reads committed ranges by
cursor, the same on every stream backend. The runner/publisher owns the
**policy and the watermark** (when to export, and how far it has got). The **data path** is
"read a range from the stream, append it to the sink". An appendable store is not a problem:
appending immutable Parquet segments is how lakehouses append, and DuckLake 1.0 (a SQL catalog
plus Parquet, with small inserts stored in the catalog) does this without a small-file problem.
It still needs a periodic `CHECKPOINT` (see "Operating the lake"). The store holds **flat,
strongly typed rows in one table per event type**, not a JSON blob (see "Sink rows"). DuckLake
is the **recommended** sink for running this at scale, but the store sits behind a pluggable
`EventSink`, and users can bring their own (see "Sink implementations").
 
---
 
## 1. Why not write to the store from `publish()`
 
Agent Kit publishes from two places today:
- **Workflow side:** `AgentWorkflowRunner._pub` → `WorkflowTopicHandle.publish`. This is workflow
  code, so it can do no I/O. Every write to a store would need an Activity, and that Activity's
  input would copy the events into history a second time.
- **Activity side:** `TurnEventPublisher` (from `publisher_from_activity`) →
  `WorkflowStreamClient.from_within_activity`, which sends batches as Signals every 50ms by
  default. Those events reach the workflow's stream only when the Signal lands.
 
A dual write from either place:
- **Has no total order.** An Activity writing directly to the store doesn't know the stream
  position of its events relative to the workflow's events.
- **Has no idempotency key.** A retried Activity republishes its events, and without a stream
  position the store can't tell a duplicate from a new event.
- **Drifts.** Two writes without atomicity let the store and the stream disagree.
- **Couples latency.** A slow or failing sink would slow model streaming.
 
Every one of these goes away if the store copies **what the stream has committed, keyed by stream
position**.
 
## 2. Design
 
### Interfaces (independent of the backend)
 
```python
class StreamCursor:  # opaque; totally ordered within one stream
    ...  # workflow streams: int offset · Redis: entry ID "ms-seq"
 
class StreamReader(ABC):  # the only backend-specific part of export
    @abstractmethod
    async def read(
        self, stream: StreamRef, after: StreamCursor | None, until: StreamCursor | None, limit: int
    ) -> StreamBatch: ...
    # StreamBatch: items (AgentEvent + cursor), next_cursor, caught_up: bool
    # never returns an item past `until`; until=None only where every visible item is committed
 
class EventSink(ABC):  # configured on the plugin, runs in-process on the worker
    @abstractmethod
    async def append(self, stream: ExportedStream, first_seq: int, items: Sequence[StreamItem]) -> None: ...
    # ExportedStream: the stream key plus agent_type; StreamItem: AgentEvent + its position
    # idempotent on (stream key, seq): re-appending a range already stored is a no-op
```
 
`seq` is an ordinal within one stream that the exporter assigns contiguously from the watermark.
Because the stream only grows, a retried export assigns the same `seq` to the same events. The
backend's own position is never the idempotency key, so the sink's identity never depends on the
backend.

The position is still stored on every row, as a typed, comparable column (`position`), because
the protocol refers to it. `subagent_message_sent.from_offset` is the offset in the child's own
stream where the dispatched turn's events begin. Joining it to the child's `position` is how the
sink rebuilds the parent-and-child merge without the live streams, by the same brackets the
client stream merge uses. For workflow streams `position` is the global offset (`BIGINT`). A
Redis backend has to decide what `from_offset` holds (the protocol types it as an integer) before
this join works there.

**Offsets are continuous across Continue-As-New (decision 2026-12-21).** Agent Kit doesn't
Continue-As-New yet. When it does, it carries `WorkflowStreamState` (which holds `base_offset`)
and the export watermark into the next run, so offsets keep counting and no subscriber, exporter
or sink query ever sees a reset. A stream is therefore identified by `(namespace, workflow_id,
first_execution_run_id)`, the **stream key**. `first_execution_run_id` is Temporal's id for the
first run of the chain. It stays the same across Continue-As-New and changes only when a closed
workflow id is reused for a new session, which starts a new stream at offset 0. Both SDKs expose
it to workflow code (`workflow.info().first_execution_run_id`, `workflowInfo().firstExecutionRunId`).
 
### One exporter for every backend: an Activity the agent schedules (revised 2026-12-21)

**The shape.** At an export point the runner schedules a regular `export_events` Activity with a
small input: the stream key, the agent's type (its registered workflow type, stamped on every row
as `agent_type`), the watermark (`cursor`, `next_seq`), and an optional `until` cursor.
The Activity reads `(cursor, until]` through the backend's `StreamReader`, page by page, assigns
`seq` from `next_seq`, appends to the `EventSink`, and returns the new watermark. The Activity,
the policy, the watermark, `seq` and idempotency are the same on every backend. **Only the
`StreamReader` differs.**

**`until` is what makes a read safe, and it is a rule on every `StreamReader`.** A reader never
returns an item past `until`. A reader may take `until=None` (read to the end) only if everything
it can see is already committed. Redis qualifies, because an entry is committed once `XADD`
returns. Workflow streams don't: a Query can be answered from workflow state that includes events
from a workflow task that hasn't completed yet. So the workflow-stream reader requires `until`, and
the runner always sets it to the stream's offset when it schedules the export. The server sees
that command only after the workflow task that published those events completed, so everything
before `until` is committed. The reader Queries by workflow id with no run id, so a read that
straddles a Continue-As-New reaches the new run, whose offsets continue.

These properties hold on every backend:
- **The agent never waits on the sink.** A regular Activity doesn't hold the workflow task open,
  so Signals (Activity deltas) and Updates (polls, new messages) keep being processed while an
  export runs, and a turn never waits for one.
- **Cost:** the Activity's few history events per export, with no event payloads in them, as long
  as the reader adds no history itself.
- **Retries are safe.** A retried Activity reads the same range and assigns the same `seq`, so the
  sink's `(stream key, seq)` idempotency absorbs the repeat.
- **No gaps.** Nothing trims the stream (see "The stream is never trimmed"), so every range the
  Activity reads is complete.
- **One page and one sink transaction per Activity.** An export schedules the Activity page by page
  until it reaches the end it fixed when it started. Each page is written in one transaction, to
  `events` and every type table the page touches, and moves the watermark, so a backlog drains
  however long it is and a failure repeats at most a page.
- **An export fails fast (decision 2026-12-22).** Storing a page takes well under a second, so the
  Activity gets 10 seconds per attempt: a sink that hangs must not hold the Activity slots that
  tools and model calls need. Retries back off from 1 minute to 10, so an idle agent's last turn
  still arrives once the sink is back. A closing agent doesn't wait for a retry: it cancels it and
  makes a last export with two attempts.

**The readers:**

| Backend | `StreamReader` | `until` |
| --- | --- | --- |
| Workflow streams | The poll **Query** (`__temporal_workflow_stream_poll`) on the agent's workflow id (no run id), filtered to `turn_events`, following `more_ready` across pages of about 1 MB | Required: the stream's offset when the runner scheduled the export |
| Redis | `XRANGE` on the agent's stream | None: reads to the end |

**Why the Query for workflow streams.** Workflow-stream events live only in the agent's memory,
and the Query is the only way out that neither copies their payloads into history nor makes the
agent wait:

| Read path | Payloads copied into history? | Agent waits on the sink? |
| --- | --- | --- |
| Activity whose input is the events | Yes, in its scheduled event | No |
| Activity that reads through the poll Update | Yes, in the Update's completed event | No |
| Local Activity whose input is the events | No | Yes: it holds the workflow task open |
| **Activity that reads through the poll Query** | **No** | **No** |

**Prerequisite: TypeScript needs the poll Query.** Python's `temporalio.contrib.workflow_streams`
has registered it since 1.35. No `@temporalio/workflow-streams` release has it yet (the latest
checked, 1.28.0, registers only the publish Signal, the poll Update and the offset Query). Porting
it upstream is a parity change, and it is the priority. **Python ships the Query reader now.**
**TypeScript doesn't export until it has the Query (decision 2026-12-21).** There is no interim
that passes events in the Activity's input. That would cost an extra copy of every exported event
in history, on exactly the eternal agents this design is meant to help, and it would need
chunking to stay under payload and gRPC size limits.

**Agent Kit may provide the Query itself while the upstream change is pending**, written as the
upstream contribution:
- **Same name and shape.** The TS agent workflow registers a Query named
  `__temporal_workflow_stream_poll`, taking `PollInput` and returning `PollResult`. Queries and
  Updates have separate handler tables, so it sits beside the stream's poll Update. Readers can't
  tell it from the upstream Query, so the export Activity is the same in both SDKs.
- **Built on public API only.** The handler reads `WorkflowStream.getState()`, which returns the
  retained log and `base_offset` without changing the stream. It slices from `from_offset`,
  filters by topic and caps the page at about 1 MB, as the poll Update does. `getState()` encodes
  payloads with `encodePayloadWire`, the same encoding the poll path returns. Nothing reaches the
  stream's private fields.
- **Cost:** `getState()` encodes the whole log on every call, so each page costs time
  proportional to everything the session has published, and the stream is never trimmed. That
  is acceptable for a temporary handler. The upstream version reads the log directly and avoids
  it.
- **Removed when upstream ships.** Agent Kit raises its `@temporalio/workflow-streams` floor to
  the release with the Query and deletes its own handler.

Either way the two SDKs share one approach: the same Activity contract, watermark, `seq` and sink.

**Rejected:**
- **A local Activity handed the in-memory slice (2026-12-21).** It adds only one marker per export,
  but it holds the workflow task open while it runs, so a slow sink delays the agent, the coupling
  §1 rejects. The spike measures how long.
- **A child or companion workflow that watches the agent.** A Query can't wait for new items, so it
  would have to poll every agent on a cadence or be told when to read, which is a Signal in some
  history. Only the agent knows its export points.
- **A separate exporter design for Redis.** An earlier draft gave Redis an external exporter (a
  companion workflow or a consumer-group service), because the exporter then lived inside the
  workflow and couldn't read Redis. With the Activity design nothing about Redis needs a different
  owner. A shared consumer-group exporter, which costs agents no history at all, can come later as
  a Redis optimization. It would replace who triggers exports, not the sink path.

For scale: export is O(1) per turn. What grows the agent's history is publishing itself (one
Signal per Activity batch; Agent Kit's default batch interval is 50ms, against the upstream
default of 2s) and subscriber poll Updates. Eternal agents must Continue-As-New
whatever happens.

### Policy (in the runner/publisher)
 
The runner keeps `ExportWatermark{cursor, next_seq}` in workflow state and carries it through
Continue-As-New, along with the stream state. It exports when any of these happens:
- **`turn_end`**: the turn becomes queryable soon after it ends.
- **Volume:** N events or B bytes published since the last export. This works only where the
  agent sees every event: on workflow streams, where Activity-published events arrive as Signals.
  With Redis, Activities write to Redis directly, so the other triggers cover it.
- **A timer while busy:** T seconds after an active turn publishes something no export has tried to
  copy, so a long turn is not invisible until it ends. With nothing new there is no timer: one that
  re-armed for as long as the turn is active would add about 14,400 history events a day, and a turn
  waiting on an approval would reach Temporal's 51,200-event limit in under four days.
- **At close,** with a timeout. The agent exports the end of the session while its teardown hook
  runs, then waits for a final export, up to the timeout, and closes anyway. Anything not exported stays in the stream, which the Query can still read while
  the closed run's history is retained.

**Continue-As-New never waits for an export.** Waiting for a sink that is down
would only delay it, and nothing needs the wait: the stream state and the watermark already carry the
unexported tail into the next run. So the runner cancels or abandons any in-flight export, carries
the watermark from before it, and the next run exports from there. If the abandoned Activity
stored its page anyway, idempotency makes the rerun a no-op.
 
At most one export runs at a time, and new triggers merge into the next export. Export runs as a
background task: a turn **never waits** for it, and an idle agent costs nothing. Eternal agents
are covered without a shutdown step.
 
### The stream is never trimmed (decision 2026-12-21)

Export doesn't trim the stream, and nothing else does either. The stream stays the complete log,
and the sink is a copy of it. If the sink is down, the agent keeps running and the unexported
events wait in the stream.

Trimming may come later, if its complexity turns out to be worth it. It would trim only below the
export watermark, and only once every client handles a trimmed stream transparently, for example
a console that replays a session from offset 0 reading the trimmed part from the sink. Nothing in
this design depends on it.
 
### Subagents need no coordination: ancestry lives in the sink, not the envelope (revised 2026-12-20)
 
Each agent exports its own stream. Without extra fields, the turn tree can be derived with a
recursive CTE over `subagent_message_sent` (checked against the goldens). Recursion isn't
expensive: its depth is the nesting depth, and it runs over a tiny edge set. Three things still
make it a poor foundation for the sink:
- **Export lag splits the tree.** Agents export independently, so a child's events can reach the
  sink before the parent's `subagent_message_sent`. Until then, tree queries leave the child out
  without any error, and turn cost is undercounted.
- **No filter to push down.** Nothing on a child's rows says which session or root turn they
  belong to, so the sink can't prune by it without first resolving the tree.
- **Every query author has to get the recursion right**, including LLM judges writing SQL.
 
**Decision (2026-12-20): the event protocol does not change. The export path and the store
handle ancestry.** (An earlier draft stamped `ancestor_turn_ids` on the envelope; rejected.)
 
1. **Links table, written by the exporter.** Whenever an exporter appends a
   `subagent_message_sent`, it also writes one row to `turn_links(child_workflow_id,
   child_agent_id, child_turn_number, parent_workflow_id, parent_first_execution_run_id,
   parent_agent_id, parent_turn_id)`. It comes from the parent's own stream, so every backend and
   every backend's export Activity can produce it with no runtime plumbing. There is
   one row per subagent dispatch, which makes it tiny.
   **Links are unique on `(child_workflow_id, child_turn_number)`, and the first one wins.** The
   same marker can reach the stream twice: `run_subagent_turn` publishes it after the send, and a
   crash before the Activity's first heartbeat makes the retry send and publish again. The send is
   deduplicated, but the second marker gets its own stream position, so `(stream key, seq)`
   idempotency doesn't catch it. The link table's own key does, by the same rule the span views
   use (see "Duplicates" under "Sink rows").
   `subagent_started` gives an agent-level link as well (child workflow → parent workflow),
   which places a child in its session before any of its turns is linked.
   **How long a link can be missing:** a child turn always ends inside the parent's turn, and
   the parent exports at `turn_end` and on the in-turn timer. A child turn can therefore sit
   unlinked for at most the timer interval T. Only queries about a turn still in progress can
   see that. Evals wait for every watermark, finished turns are fully linked, and live views read
   the stream. Tune T if that ever matters.
   **Rejected (2026-12-20):** an export flush at subagent start or dispatch. `subagent_started`
   has no turn, and a flush scheduled at dispatch runs before `subagent_message_sent` reaches the
   parent's stream, because the `run_subagent_turn` Activity publishes that event after its send.
   **Also rejected:** having `run_subagent_turn` write the link row straight to the sink. It
   would close the gap of up to T, which only in-progress queries see, at the cost of a second
   write path and an exception to "the sink only copies what the stream committed".
2. **Ancestry is a view, so nobody writes recursion.** `turn_ancestry(session_workflow_id,
   session_first_execution_run_id, agent_id, turn_number, turn_id, root_turn_id,
   ancestor_turn_ids, depth)` recurses **over `turn_links` only**, which is a few levels deep and
   a few rows per turn, then joins to `events` once, without recursion. The session columns are
   the root agent's stream key, found by walking the links to the root workflow. Both are needed:
   `agent_id` segments are only unique within a tree, and a root workflow id can be reused.
   Queries are plain filters on the view: `root_turn_id = R`, or
   `list_contains(ancestor_turn_ids, T)`.
3. **Materialize it if pruning is needed.** The closure is small, so the sink can keep
   `turn_ancestry` as a table, recomputed for the affected session after each export that
   writes links. That gives filterable columns without touching the protocol.
4. **Export lag is explicit.** A child turn whose link hasn't been exported yet is shown as
   unlinked (`root_turn_id IS NULL`), not dropped. Eval capture waits until every agent's
   watermark covers the tree's `turn_end`s.
 
Not adopted, but possible later: the parent could pass its ancestry as a Temporal header on the
subagent message (outside the event protocol), and the child's own export Activity could stamp
ancestry columns directly. It isn't the baseline because it needs runtime plumbing that
`turn_links` doesn't.
 
The merge still relies only on the brackets. Interleaving across agents matters only for showing
a narrative, and an approximate order by `ts` is enough there.
 
### Sink rows: one typed table per event type (decision 2026-12-20)
 
**The point of the sink is flat, strongly typed rows** that people and agents can query
directly. Every protocol field gets its own typed column, and there is no `body JSON` blob. A field
inside JSON forces a parse on every row, and Parquet can't prune on it or read only the columns a
query needs.
 
**One table per event type, not one wide table.** The rejected alternative was a single `events`
table with about 50 nullable columns. At `c5094d1` the 41 event types share 36 field names. A
few differ in shape (`reason` is an enum on one event, a nullable string on others, a constant on
another), but every shape maps to the same SQL type, so that table would work mechanically. It is
hard for an agent to read correctly, though. Some names mean different things on different
events: `outcome` on `callback_resolved` is not `outcome` on `subagent_reply_received`, and the
same goes for `reason` and `message`. `WHERE outcome = 'error'` over a wide table returns a
plausible wrong answer, and nothing in its schema says which columns apply to which type.
Per-type tables make the schema the documentation: `DESCRIBE tool_end` shows exactly what a tool
end has, and non-null columns really are non-null. Performance is the same or better, since most
metrics read one or two types (tokens come only from `model_interaction_ended`, tool errors only
from `tool_error`).
 
Three layers, all generated from `contract/protocol.schema.json` except the span views:
 
1. **Per-type tables, the source of truth.** Each is named after its event type
   (`tool_start`, `model_interaction_ended`, …) and repeats the envelope columns, so a
   single-type query needs no join.
   - **Envelope:** `namespace`, `workflow_id`, `first_execution_run_id`, `seq BIGINT`, `position`
     (backend-native and comparable, joined by `from_offset`), `agent_id`, `agent_type` (stamped by the exporter),
     `turn_id`, `turn_number INT`, `message_id`, `ts TIMESTAMPTZ`, `exported_at`.
   - **Events outside any turn have NULL `turn_id` and `turn_number`.** The stream stamps them
     with `turn_id: ""` and `turn_number: 0`, for example the initial `state_snapshot`. The
     flattener stores NULL for both, so a turn join never matches them by accident.
   - **Payload:** each field as a SQL-typed column, `NOT NULL` where the protocol requires it.
     Nested objects flatten with a prefix: `usage` becomes `usage_input_tokens` …
     `usage_total_tokens` (`BIGINT`). Arrays become lists (`steering_ids VARCHAR[]`).
   - **Free-form by nature, kept as JSON:** `tool_input`, `tool_output`, `payload`, `output`,
     `output_schema`, `details`, `value`, `ops`, `delta`. These carry user or model data with no
     fixed schema in the protocol. Typing them further from a known tool or handler schema is
     later work.
   - **Delta events are kept raw (decision 2026-12-21).** `reply_delta`, `thought_summary`,
     `text_annotation` and `tool_progress_delta` get one row per event, like every other type. An
     agent that turned model deltas off (`stream_model_deltas`) never publishes them, so the sink
     has none either. Filtering or collapsing them at export can come later if volume calls for it.
   - **Offloaded payloads keep their claim (decision 2026-12-21).** When a payload reaches the
     exporter as an external-storage claim, the sink stores the claim reference and size, not the
     resolved bytes. Resolving claims at export can come later. The spike confirms where claims
     appear on the Query read path.
   - A payload field that collides with an envelope column gets a prefix. Today that's only
     `workflow_id` on the subagent events, which becomes `subagent_workflow_id`.
2. **`events`, a thin table:** the envelope plus `type`, one row per event, no payload. It holds
   the total order for narrative and "everything in this turn" queries, which join out to the
   type tables on `(namespace, workflow_id, first_execution_run_id, seq)`.
3. **Span views, the layer agents mostly query:** `turns`, `messages`, `model_calls`,
   `tool_calls`, `approvals`, `subagent_turns`, `turn_ancestry`. Each is a self-join on typed
   columns (schema sketch in the evaluator doc, §6). They are hand-written in `contract/` as SQL.

**Every span key starts with the stream key.** The evaluator doc's bracket keys assume one
trajectory. The sink holds every session, where neither of its scoping ids is unique: `agent_id`
is unique only within one subagent tree (a root's id is six random hex characters, so two
sessions sharing one is likely after a few thousand sessions), and `tool_id`
comes from the model. So each span view joins on the stream key `(namespace, workflow_id,
first_execution_run_id)` plus the bracket key, and `agent_id` is a label, never part of a join:

| Span | Join key |
| --- | --- |
| Turn | stream key, `turn_id` |
| Message | stream key, `message_id` |
| Model call | stream key, `model_interaction_id` |
| Tool call, approval | stream key, `turn_id`, `tool_id` |
| Auto-approval evaluation | stream key, `evaluation_id` |
| Steering | stream key, `steering_id` (∈ `steering_ids` on the close) |
| State | stream key, `state_id`, `version` |
| Subagent turn | parent: stream key, `subagent_workflow_id`, `subagent_turn` · child: `namespace`, `workflow_id` = `subagent_workflow_id`, `turn_number` = `subagent_turn` |

**Duplicates: tables mirror the stream, and views keep the first (decision 2026-12-21).** The
per-type tables and `events` hold exactly what the stream holds, duplicates included, so the sink
never disagrees with the stream. Every span view, and `turn_links`, keeps one row per span key: the
first by `seq`. For example, a duplicated `subagent_message_sent` stays in its type table, but
`subagent_turns` and `turn_links` each show the dispatch once. A retried Activity that republishes
under the same span key is absorbed the same way. If it mints a new id (a new
`model_interaction_id`, say), it really is a second call and appears as one.

`turn_id` is in the tool-call key because nothing guarantees a model never reuses a call id in a
later turn of the same stream. Every event of one tool call carries the call's own turn,
including approval resolutions published from an update handler. The subagent row crosses
streams by the child's workflow id, as `turn_links` does, never by `subagent_id`. The child side
needs no `first_execution_run_id`: a subagent's workflow id embeds a fresh `uuid4`, so it is never
reused.
 
**Self-describing.** The generator emits `COMMENT ON` for every table and column from the
protocol's descriptions, and the span views get hand-written comments, so an agent can read the
docs straight from the catalog (`duckdb_tables()`, `duckdb_columns()`). Check that DuckLake keeps
comments. If it doesn't, generate a `schema_docs` table instead.
 
**Writes.** Each page of an export writes its rows to `events` and to every type table it touches
in one transaction. Idempotency on `(stream key, seq)` holds per table. Rare types produce small files
until a checkpoint merges them.
 
**Generated and conformance-tested.** The DDL, the comments and the event-to-row flattener are
generated the same way `protocol.ts` is, so Python and TypeScript sinks produce identical rows.
Expected rows per golden are committed as conformance.
 
**Schema evolution is additive.** A new event type becomes a new table. A new field becomes a new
nullable column, which the sink adds (`ALTER TABLE … ADD COLUMN`) when it starts, and rows from
older workers leave it null. A rename or type change is a protocol break.
 
Sort each table by `(namespace, workflow_id, first_execution_run_id, seq)` and partition by day.
**No per-turn rollup table is planned.** Add one only if a dashboard query measures slow.
 
### Sink implementations
 
**`EventSink` is the extension point, and DuckLake is not required.** Nothing above depends on
DuckLake. A user can plug in their own sink (their warehouse, ClickHouse, Iceberg, an internal
pipeline) by implementing `append` with `(stream_key, seq)` idempotency. The export policy,
watermark, `seq` assignment and `turn_links` rules stay the same. Any SQL sink can reuse the
generated per-type schema and flattener, and a non-SQL sink can ignore them. A custom sink can
check itself against the conformance rows committed for each golden. A sink is always an
in-process object on the worker, in each SDK's own language. There is no Nexus contract for sinks.
 
**Why DuckLake is the recommended sink rather than plain Postgres.** This workload is immutable
events written in appends and read analytically (aggregates over many rows, a few columns each).
That suits a columnar store, not a row store.
- **Aggregates read only the columns they need.** Postgres stores whole rows together, so "tokens
  by agent type per day" reads every column of every row it scans. Past tens of millions of rows,
  it needs per-query indexes, partitioning and vacuum tuning to stay fast. DuckDB over Parquet
  handles this without any of that.
- **Storage is smaller and cheaper.** Event columns (`agent_type`, `tool_name`, `model`, envelope
  IDs) repeat heavily and compress well. The files sit in object storage, which costs several
  times less per GB than database disk and needs no capacity planning.
- **Queries don't load the database the writers depend on.** Compute runs wherever DuckDB runs (an
  eval Activity, the web server, a laptop), so dashboards and LLM judges never compete with export
  writes. Postgres holds only the catalog.
- **Open files and snapshots.** The data is standard Parquet that other tools can read, and
  snapshots give time travel for reproducible evals.
- **It's roughly "Postgres plus a bucket."** DuckLake can use a Postgres the developer already
  runs as its catalog.
 
**What plain Postgres does better, and only at small scale:** it has one piece fewer to set up (no
bucket, no checkpoint job, one set of credentials). Point lookups are faster, though that matters
less here because live views read the stream, not the sink. It's also more mature; DuckLake 1.0
shipped in April 2026.
 
**At scale the trade flips: Postgres becomes the harder system to set up and operate.** Keeping it
fast means per-query indexes, which also slow the append path, plus table partitioning, vacuum
tuning, ever-larger instances and disks, and read replicas so dashboards stop competing with
export writes. DuckLake's operating cost barely moves with volume: the bucket grows by itself,
the checkpoint keeps running on its schedule, and query compute scales with whoever runs DuckDB.
Illustrative sizing: a few hundred thousand events a day sits comfortably in Postgres for a long
time. At tens of millions a day, Postgres turns into an ongoing tuning and capacity project
within weeks. Eternal agents that stream `reply_delta` get there quickly. **This is the main
reason DuckLake is the recommended sink.**
 
**Shipped sinks in v1: DuckLake and `NullEventSink` (decision 2026-12-21).**
- **DuckLake**, as the default local lake and as a configured production sink. The catalog lives
  in Postgres in production or in a local SQLite file, and the Parquet in S3 or on local disk.
  Data inlining absorbs small per-turn batches. DuckLake is an open format and an MIT-licensed DuckDB extension, not a service, so Agent Kit
  requires no hosted or paid product. MotherDuck sells a hosted DuckLake, but it's only one
  optional place to run it. See "Operating the lake" below.
- **`NullEventSink`**, which stores nothing, for turning export off (see "Configuration and
  dependencies").

**Not in v1: a Postgres-tables sink.** It would add a second sink implementation and a second
read path for the metrics page, and nothing in v1 needs it. If it comes later, it would use the
same per-type typed schema (`JSONB` only for the free-form fields), so moving between it and
DuckLake would be a copy job, not a redesign. It is simpler to run only for small deployments (no
bucket and no checkpoint job); at scale it is the harder one (see above).
 
### Configuration and dependencies (decision 2026-12-21)

**Every worker always has a sink.** The sink is a plugin option, in both SDKs from the first
release, because export is a core capability:

```python
AgentKitPlugin(event_sink=...)  # defaults to DEFAULT_EVENT_SINK, never None
```

The plugin registers the `export_events` Activity. Like `large_payload_offload`, the default is
local, so a developer can run agents without provisioning anything. **To turn export off**, for
tests or compliance, pass `NullEventSink()` explicitly. It accepts every append and stores nothing.
There is still always a sink, so the runner never branches on whether export is on.

**The default is a local-filesystem DuckLake at a fixed path.** Workers and the Agent Kit server
both default to the same directory (proposed: `~/.temporal-agent-kit/events`), so the server's
metrics page finds the lake with no setup. An environment variable (proposed:
`AGENT_KIT_EVENTS_DIR`) overrides it for both. Production deployments pass a DuckLake sink over
Postgres and a bucket, or their own `EventSink`.

**The default lake is recreated whenever its schema version changes (decision 2026-12-21).**
Agent Kit is experimental and keeps no backward compatibility, so a lake that outlived an upgrade
would hold tables in an old layout, and users would have to know to delete it. Nobody should have
to. A worker that opens the default lake first reads its `agentkit_schema` row, which records the
**sink schema version** (see "Schema maintenance"). If that differs from the worker's own, the
worker deletes the lake and creates a fresh one. An upgrade that changes the layout therefore
always starts clean, however the previous version stopped. Otherwise the lake persists across
restarts and upgrades. Nothing clears it on shutdown.

- **Keyed on the sink schema version, not the Agent Kit version.** Python and TypeScript release
  separately, so a TypeScript worker and the Python server can carry different package versions
  while writing identical tables. Both SDKs generate the same sink schema from `contract/`, so
  they agree on its version, and the lake is recreated exactly when its layout changes.
- **Only workers recreate it; the server never deletes it.** The server can easily run a
  different version from the workers. TypeScript users run it through `uvx` at whatever version
  is current, and a central server may serve workers on mixed versions. A server that recreated
  the lake would wipe the workers' data each time it opened it. So the server opens every lake
  read-only, and on a mismatch the metrics page says the lake was written with a different sink
  schema version instead of showing anything.

This applies only to the default sink. A sink passed explicitly keeps its data across versions,
like any configured store.

**The server finds the sink through its own option, not `agents.toml` (decision 2026-12-21).**
`agents.toml` lists agents and eval suites. It is generated per package, and `serve` merges
several of them, so a sink setting there would conflict between files and be overwritten on
regeneration. The sink is deployment configuration, one per deployment, like the settings `serve`
already takes as flags (`--temporal-address`, `--registry-store-endpoint`).
- **`temporal-agent-kit serve --events-lake <DuckLake attach string>`**, or the environment variable
  `AGENT_KIT_EVENTS_LAKE`. The string names the catalog and the data path, for example
  `ducklake:postgres:dbname=…` with a bucket `DATA_PATH`. Credentials for the catalog and the
  bucket come from the environment, as for any DuckDB secret.
- **Unset, the server reads the default lake:** the fixed path, or `AGENT_KIT_EVENTS_DIR` when it
  is set, the same rule the workers use.
- **The server only reads lakes it can query.** That means DuckLake. With a custom `EventSink` (a warehouse, ClickHouse, an internal pipeline),
  the metrics page isn't available unless the user also exposes the data as a DuckLake.

**The local catalog must allow several processes.** Several local workers write, and the server
reads, at the same time. A DuckDB database file can be open read-write in only one process, so
the default catalog should be SQLite (`ducklake:sqlite:…`), which DuckLake supports for several
local clients. The spike confirms this under concurrent writers.

**DuckDB and DuckLake are dependencies, not extras.** Every worker writes through the default
sink, and the server queries the sink for the metrics page: `duckdb` in the Python package and
`@duckdb/node-api` in the TypeScript package. Both SDKs import them lazily, only when the default
sink is constructed, so a worker with its own sink never loads them. (Whether TypeScript declares
`@duckdb/node-api` as a required or an optional peer dependency is an open question, in §5.) DuckDB
installs extensions such as `ducklake` from its extension repository on first use. The spike
checks whether workers without network access need it bundled or preinstalled.

**TypeScript is in scope from the start.** Both SDKs build the export Activity, the default sink
and the generated flattener, checked against the same conformance rows. TypeScript exports once it
has the poll Query (see "Prerequisite: TypeScript needs the poll Query").

### Operating the lake
 
**DuckLake is a spec plus an extension, and we write neither.** The `ducklake` DuckDB extension
(MIT-licensed, maintained by the DuckDB team) runs as a library inside whichever process loads
DuckDB. Our sink opens a DuckDB connection, `ATTACH`es the lake and runs plain SQL: `CREATE`,
`ALTER`, `INSERT`, and `CALL` for maintenance. The extension, running in our process, turns each
statement into a catalog transaction in Postgres plus Parquet writes. TypeScript loads the same
extension through `@duckdb/node-api`, so no SDK reimplements the format.
 
**Who does what:**
- **Our code (sink and runner) decides what and when:** which tables and columns exist, which rows
  go in each batch, when to export, when to checkpoint, and how long to keep snapshots.
- **The extension handles how:** catalog bookkeeping, snapshot isolation, conflict detection,
  whether a write is inlined or becomes a Parquet file, file layout and per-file stats.
- **The developer provides the infrastructure:** the Postgres catalog and the bucket, credentials
  for both, and backups of Postgres.
 
**How an event moves:**
1. **Stream → lake (ours).** The export Activity writes one transaction per page, to `events`
   and every type table the page touches. The rows are durable once it commits.
2. **Inlined or Parquet (the extension's).** A write at or under the inlining row limit goes into
   the catalog as rows, and no file is created. A larger write becomes a new Parquet file.
3. **Consolidation (ours to schedule, the extension's to perform).** `CHECKPOINT` flushes inlined
   rows into properly sized Parquet files, merges small files, expires snapshots past retention,
   and deletes files that nothing references anymore. Queries are correct before it runs; they
   just get slower if it never does.
 
**Our knobs:**
- **Inlining row limit.** Size it to a typical export batch. The default of 10 rows is too low for
  per-turn batches.
- **Checkpoint interval.** One Temporal Schedule runs one checkpoint Activity on the developer's
  worker. Exporters never flush on their own, because many writers would compete for the same
  flush. (A developer can use their own cron instead.) This is specific to the DuckLake sink,
  not a hook on `EventSink`. A general maintenance hook can come when a second sink needs one.
  **The local default runs no checkpoint (decision 2026-12-21).** Without it, small writes stay
  as rows in the local catalog. Queries stay correct and only slow down at volumes local
  development doesn't reach.
- **Snapshot retention.** This limits how far back time travel goes and keeps the catalog small.
  Privacy deletes go through the same path.
 
**Schema maintenance.** At startup, the sink runs an idempotent "ensure schema" step from the
generated DDL. It creates any missing type tables, adds any missing columns, and recreates the span
views and comments. When several workers start at once, optimistic concurrency makes the losers
retry, and on retry they find the work already done. A one-row `agentkit_schema` table records the
**sink schema version**: a hash of the generated DDL and the span views in `contract/`, which both
SDKs share. A worker skips the step when the version hasn't changed. The default lake also uses
it to decide when to recreate itself (see "Configuration and dependencies").
 
**The catalog.** Use Postgres in production, where many workers write. Locally, SQLite is
enough, and the default lake uses it (see "The local catalog must allow several processes"):
`ATTACH 'ducklake:sqlite:agentkit.sqlite' AS lake (DATA_PATH 'data/')`. Never read or write catalog
tables directly; they hold DuckLake's bookkeeping, not events. Back the catalog up. It's small
(metadata plus not-yet-flushed rows), but without it the Parquet files can't be read as tables.
 
**Reading.** Anyone with DuckDB and credentials for both the catalog and the bucket can `ATTACH`
and query the span views from the CLI, Python, the Agent Kit web server (configured with
`--events-lake`) or an agent's SQL tool.
Snapshots give time travel (`… AT (VERSION => n)`), which lets an eval rerun against exactly the
data it first saw. Who holds those credentials is the zero-trust question in §5.
 
## 3. What a Redis backend changes
 
1. **Events no longer meet in the workflow; they meet in Redis.** With workflow streams, every
   event, Activity deltas included (they arrive as Signals), passes through the workflow, so the
   runner can count volume. With Redis, Activities presumably write straight to Redis and the
   workflow never sees them. Volume triggers then stop working, and export relies on turn
   boundaries and the timer. The design keeps working as long as the trigger needs no knowledge
   of the events themselves.
2. **Durability matters more, not less.** Redis is bounded by memory, so a Redis backend will
   want to trim, and then the sink becomes the durable record. That is the same future decision
   as trimming workflow streams: only below the export watermark, and only once clients handle it
   transparently.
3. **Positions differ.** Entry IDs are strings, not int offsets. Hence the opaque `StreamCursor`
   and an exporter-assigned `seq`.
4. **The exporter stays the same.** The agent schedules the same `export_events` Activity at the
   same export points. Only the `StreamReader` changes, to `XRANGE`. See "One exporter for every
   backend" above.
 
Rule: the export path touches only `StreamReader`, `StreamCursor` and `EventSink`. It never
touches Signals, offsets as ints, or `WorkflowStream` internals.
 
## 4. What this unlocks
 
- **Evals:** capture reads the sink once the watermark has passed `turn_end` for every agent in
  the tree, instead of merging live streams. The evaluators' `TrajectoryRef` becomes a predicate
  (stream keys and seq ranges) over the sink instead of a file. Experiments query across trials
  directly.
- **Console:** session history after a closed agent's workflow history has expired under the
  namespace's retention period. Deployment metrics (agent runs, tokens
  over time, turns per session, tool usage and errors) become SQL over the sink. **This could
  replace a separate pluggable metrics store.**
- **Freshness:** the sink lags by seconds. Live UI stays on the stream. A query that has to
  include the latest events reads the sink plus the stream after the watermark.
 
## 5. Open questions
 
- **Zero trust:** export runs on the developer's worker with their credentials, which is good. But
  a hosted console that queries the sink would need those credentials. Should queries run on the
  developer's worker instead, as a Nexus or Activity "query service"?
- **TypeScript's DuckDB dependency.** Importing lazily keeps `@duckdb/node-api` out of a worker
  with its own sink at runtime, but a required dependency still installs its native binary for
  every TypeScript user. An optional peer dependency avoids that, but then the default sink needs
  an explicit install, which costs the zero-setup default. Python's `duckdb` stays required either
  way, because the server queries the sink.
- **Retention and deletion:** a privacy policy for the sink (DuckLake supports deletes).
 
## 6. Spike
 
1. Generate the per-type DDL, comments and flattener from `protocol.schema.json`. Add
   a `StreamReader` over the workflow-stream poll Query, the `export_events` Activity, the
   default local DuckLake `EventSink`, and watermark plus triggers in the runner, in Python and
   TypeScript. TypeScript exports only once it has the poll Query: from an
   `@temporalio/workflow-streams` release, or from Agent Kit's own handler written as the
   upstream contribution.
2. Run the conformance scenarios with export on. Assert the sink rows equal the committed
   expected rows per golden (minus timestamps), and that the span views give the same answers as
   the evaluator doc's queries.
3. Measure history events added per turn, export lag, and DuckLake append latency with inlining.
   Compare the Query-based Activity with a local Activity, including how long the local Activity
   holds the workflow task open. In TypeScript, measure the `getState()`-based Query's cost per
   page against the retained log size. Exercise a large backlog, a failure
   partway through it, and Continue-As-New with the sink down.
4. Confirm the open points above: whether a retried model Activity reuses its
   `model_interaction_id`, where external-storage claims appear on the Query read path,
   concurrent local writers on a SQLite catalog, and whether the `ducklake` extension needs
   bundling.
5. Settle how the DuckLake sink makes `append` idempotent on `(stream key, seq)`. DuckLake is
   not expected to enforce primary key or unique constraints (confirm), so each page's
   transaction has to skip rows already stored itself: an insert that anti-joins against the
   stored keys, or `MERGE` if DuckLake supports it. Measure its cost per page, including on a
   retry that rewrites pages already stored.
 