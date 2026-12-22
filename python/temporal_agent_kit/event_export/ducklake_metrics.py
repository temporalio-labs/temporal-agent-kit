"""The metrics report over a DuckLake sink's span views: one aggregate query per section.

A turn, message, model call or tool call counts in the window it started in. A session counts in
every window it did anything in, so one long turn keeps its session in the report. Only the turns
that did something in the window are read, each of them whole, however long ago it started.

A lake in another sink schema version's layout is reported as such rather than read, because its
tables may not mean what these queries assume.
"""

from __future__ import annotations

import math
from collections import defaultdict
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING

from temporal_agent_kit.evals.trial_usage import ModelTokens, price_models
from temporal_agent_kit.event_export.metrics import (
    ActivityBucket,
    AgentMetrics,
    ApprovalMetrics,
    BucketModel,
    BucketTurns,
    DurationBin,
    MetricsNoEvents,
    MetricsReady,
    MetricsReport,
    MetricsSchemaMismatch,
    MetricsTotals,
    MetricsWindow,
    ModelMetrics,
    Percentiles,
    SessionMetrics,
    TokenCounts,
    ToolMetrics,
    TurnMetrics,
)
from temporal_agent_kit.event_export.sink_schema import (
    SCHEMA_VERSION_TABLE,
    sink_schema,
    sink_schema_version,
    views_sql,
)

if TYPE_CHECKING:
    import duckdb

_WINDOW_SECONDS = {
    MetricsWindow.HOUR: 3_600,
    MetricsWindow.DAY: 86_400,
    MetricsWindow.WEEK: 7 * 86_400,
    MetricsWindow.MONTH: 30 * 86_400,
}
_BUCKET_SECONDS = {
    MetricsWindow.HOUR: 60,
    MetricsWindow.DAY: 3_600,
    MetricsWindow.WEEK: 6 * 3_600,
    MetricsWindow.MONTH: 86_400,
}

# The upper edges of the turn duration histogram's bins, in seconds; the last bin is open.
TURN_DURATION_EDGES = (1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 900.0)

_TOP_SESSIONS = 8
_SLOWEST_TURNS = 6


def read_report(
    con: duckdb.DuckDBPyConnection, source: str, window: MetricsWindow, now: float
) -> MetricsReport:
    """The report for ``window`` up to ``now``, from the lake ``con`` uses, named ``source``."""
    tables = con.execute(
        "SELECT count(*) FROM duckdb_tables() "
        "WHERE database_name = current_database() AND table_name = ?",
        [SCHEMA_VERSION_TABLE],
    ).fetchone()
    if tables is None or tables[0] == 0:
        return MetricsNoEvents(source=source)
    row = con.execute(f"SELECT max(version) FROM {SCHEMA_VERSION_TABLE}").fetchone()
    stored = None if row is None else row[0]
    if stored is None:
        return MetricsNoEvents(source=source)
    if stored != sink_schema_version():
        return MetricsSchemaMismatch(
            source=source, stored_version=stored, worker_version=sink_schema_version()
        )
    return _report(con, window, now)


# Shared CTEs. `$since` bounds every span by when it started: `turns` also holds the active turns
# that started before it.
_SUBAGENT_WORKFLOWS = """
subagent_workflows AS (
    SELECT DISTINCT namespace, subagent_workflow_id AS workflow_id FROM subagent_started
)"""

# A completed call's tokens by what they were billed as; NULLs for a call with no usage.
_CALL_TOKENS = """
calls AS (
    SELECT
        *,
        usage_input_tokens IS NOT NULL AND usage_output_tokens IS NOT NULL AS reported,
        CASE
            WHEN usage_thought_tokens > 0 AND usage_total_tokens IS NOT NULL
                AND usage_total_tokens
                    >= usage_input_tokens + usage_output_tokens + usage_thought_tokens
            THEN usage_thought_tokens ELSE 0
        END AS reasoning_tokens,
        coalesce(usage_cached_tokens, 0) AS cached_tokens
    FROM model_calls
    WHERE started_at >= to_timestamp($since)
)"""

_TOKEN_SUMS = """
    coalesce(sum(usage_input_tokens - cached_tokens) FILTER (reported), 0) AS uncached,
    coalesce(sum(cached_tokens) FILTER (reported), 0) AS cached,
    coalesce(sum(usage_output_tokens) FILTER (reported), 0) AS output,
    coalesce(sum(reasoning_tokens) FILTER (reported), 0) AS reasoning"""

_PERCENTILES = """
    quantile_cont({x}, 0.5) AS {name}_p50,
    quantile_cont({x}, 0.95) AS {name}_p95,
    max({x}) AS {name}_max"""


def _percentiles(x: str, name: str) -> str:
    return _PERCENTILES.format(x=x, name=name)


def _percentiles_of(p50: float | None, p95: float | None, top: float | None) -> Percentiles | None:
    if p50 is None or p95 is None or top is None:
        return None
    return Percentiles(p50=p50, p95=p95, max=top)


def _tokens(uncached: int, cached: int, output: int, reasoning: int) -> TokenCounts:
    return TokenCounts(
        uncached=int(uncached), cached=int(cached), output=int(output), reasoning=int(reasoning)
    )


def _total(tokens: TokenCounts) -> int:
    return tokens.uncached + tokens.cached + tokens.output + tokens.reasoning


class _Query:
    """Runs the report's SQL with the window's parameters bound by name."""

    def __init__(self, con: duckdb.DuckDBPyConnection, since: float) -> None:
        self._con = con
        self._since = since

    def rows(self, sql: str, **params: object) -> list[tuple]:
        named = {"since": self._since, **params}
        used = {name: value for name, value in named.items() if f"${name}" in sql}
        return self._con.execute(sql, used).fetchall()

    def one(self, sql: str, **params: object) -> tuple:
        [row] = self.rows(sql, **params)
        return row


def _window(window: MetricsWindow, now: float) -> tuple[int, int]:
    """The window's start and its bucket size."""
    bucket = _BUCKET_SECONDS[window]
    # Whole buckets, so a bucket means the same hours from one load to the next.
    return math.floor((now - _WINDOW_SECONDS[window]) / bucket) * bucket, bucket


_TURN_KEY = "namespace, workflow_id, first_execution_run_id, turn_id"

# The turns with an event since {since}, and the turns above them in their subagent trees: an
# agent waiting for its subagent is at work, though it publishes nothing.
_ACTIVE_TURNS = f"""
CREATE OR REPLACE TEMP TABLE active_turns AS
WITH RECURSIVE active AS (
    SELECT {_TURN_KEY}, turn_number FROM events
    WHERE ts >= to_timestamp({{since}}) AND turn_id IS NOT NULL
    UNION
    SELECT l.namespace, l.parent_workflow_id, l.parent_first_execution_run_id, l.parent_turn_id,
        l.parent_turn_number
    FROM active a
    JOIN turn_links l ON l.namespace = a.namespace AND l.child_workflow_id = a.workflow_id
        AND l.child_turn_number = a.turn_number
)
SELECT DISTINCT {_TURN_KEY} FROM active
"""

# Read whole, whatever the window: which workflows are subagents, and who dispatched each of their turns.
_WHOLE_TABLES = ("subagent_started", "turn_links")

# The events a turn can have from before it started: a queued message's admission.
_BEFORE_THE_TURN = ("message_accepted",)

# The views the report reads more than once, and their columns that hold content, which it never
# reads and which can be large.
_VIEWS = {
    "turns": (),
    "turn_ancestry": (),
    "messages": ("payload", "output"),
    "model_calls": (),
    "tool_calls": ("tool_input", "tool_output"),
}

_REPORT_DATABASE = "memory"
"""The connection's own in-memory database, which holds the report's views."""


def _load_active_turns(con: duckdb.DuckDBPyConnection, since: int) -> None:
    """Make the names of the lake's event tables and span views mean the active turns' events
    and spans, for the rest of the connection.

    ``_VIEWS`` are stored, because pairing up a span's events is most of a report's work and
    would otherwise be done again for every query.
    """
    [lake] = con.execute("SELECT current_database()").fetchone() or [None]
    con.execute(_ACTIVE_TURNS.format(since=since))
    row = con.execute(
        f"SELECT epoch(min(ts)) FROM turn_started SEMI JOIN active_turns USING ({_TURN_KEY})"
    ).fetchone()
    # Lets the lake skip the files of days before any active turn.
    oldest = since if row is None or row[0] is None else min(since, math.floor(row[0]))
    con.execute(f"USE {_REPORT_DATABASE}")
    schema = sink_schema()
    for table in (schema.turn_links, *schema.event_tables):
        source = f"SELECT * FROM {lake}.main.{table.name}"
        if table.name not in _WHOLE_TABLES:
            earlier = f"ts < to_timestamp({since})"
            if table.name not in _BEFORE_THE_TURN:
                earlier += f" AND ts >= to_timestamp({oldest})"
            source = (
                f"{source} WHERE ts >= to_timestamp({since}) UNION ALL "
                f"{source} SEMI JOIN active_turns USING ({_TURN_KEY}) WHERE {earlier}"
            )
        con.execute(f"CREATE OR REPLACE VIEW {table.name} AS {source}")
    con.execute(views_sql())
    for view, content in _VIEWS.items():
        exclude = f"EXCLUDE ({', '.join(content)}) " if content else ""
        con.execute(
            f"CREATE OR REPLACE TEMP TABLE {view} AS "
            f"SELECT * {exclude}FROM {_REPORT_DATABASE}.main.{view}"
        )


def _report(con: duckdb.DuckDBPyConnection, window: MetricsWindow, now: float) -> MetricsReady:
    since, bucket = _window(window, now)
    _load_active_turns(con, since)
    q = _Query(con, since)
    model_costs, pricing = _price_calls(q, [])
    models = _models(q, model_costs)
    return MetricsReady(
        window=window,
        since=since,
        until=now,
        bucket_seconds=bucket,
        pricing=pricing,
        totals=_totals(q, _sum_costs(m.cost_usd for m in models)),
        activity=_activity(q, since, bucket, now),
        models=models,
        tools=_tools(q),
        agents=_agents(q),
        turn_durations=_turn_durations(q),
        top_sessions=_top_sessions(q),
        slowest_turns=_slowest_turns(q),
    )


def _sum_costs(costs: Iterable[float | None]) -> float | None:
    known = [c for c in costs if c is not None]
    return sum(known) if known else None


@dataclass(frozen=True)
class _Priced:
    cost_usd: float | None
    price_error: str | None


# Providers price by the input of each request, in tiers that step at round numbers of tokens
# (128k, 200k): calls in one band of this many input tokens are in one tier.
_PRICE_BAND = 10_000


def _price_calls(
    q: _Query,
    keys: Sequence[str],
    *,
    ctes: str = "",
    joins: str = "",
    where: str = "",
    **params: object,
) -> tuple[dict[tuple, _Priced], str | None]:
    """What the completed calls cost, grouped by the SQL expressions ``keys`` over ``calls c``
    (and ``joins``) and by model: one entry per key values and model, the model last.

    Pricing a group's summed tokens as one request would put it in a provider's long-context
    tier, so each band of calls with similar input is priced as its mean call times its count.
    """
    key_columns = "".join(f"{key} AS k{i}, " for i, key in enumerate(keys))
    rows = q.rows(
        f"""
        WITH {_CALL_TOKENS}{ctes}
        SELECT {key_columns}c.model,
            CAST(floor(c.usage_input_tokens / {_PRICE_BAND}) AS BIGINT) AS band,
            count(*),
            sum(c.usage_input_tokens), sum(c.cached_tokens),
            sum(c.usage_output_tokens + c.reasoning_tokens), sum(c.reasoning_tokens)
        FROM calls c {joins}
        WHERE c.outcome = 'ended' AND c.reported {where}
        GROUP BY ALL
        """,
        **params,
    )
    means = []
    for row in rows:
        n, total_input, cached, output, reasoning = row[-5:]
        means.append(
            ModelTokens(
                model=row[len(keys)],
                calls=1,
                input_tokens=round(total_input / n),
                cached_tokens=round(cached / n),
                output_tokens=round(output / n),
                thought_tokens=round(reasoning / n),
                unreported_calls=0,
            )
        )
    priced = price_models(means)
    costs: dict[tuple, list[float]] = defaultdict(list)
    errors: dict[tuple, str] = {}
    for row, usage in zip(rows, priced.models, strict=True):
        key = tuple(row[: len(keys) + 1])
        if usage.cost_usd is None:
            errors.setdefault(key, usage.price_error or "Not priced")
        else:
            costs[key].append(usage.cost_usd * row[-5])
    return (
        {
            key: _Priced(
                cost_usd=sum(costs[key]) if costs[key] else None, price_error=errors.get(key)
            )
            for key in {*costs, *errors}
        },
        priced.pricing,
    )


def _models(q: _Query, costs: dict[tuple, _Priced]) -> list[ModelMetrics]:
    rows = q.rows(
        f"""
        WITH {_CALL_TOKENS}
        SELECT
            model,
            count(*) AS calls,
            count(*) FILTER (outcome = 'ended' AND NOT reported) AS unreported,
            {_TOKEN_SUMS},
            {_percentiles("epoch(duration)", "latency")}
        FROM calls
        GROUP BY model
        """
    )
    models = []
    for model, calls, unreported, uncached, cached, output, reasoning, p50, p95, top in rows:
        priced = costs.get((model,))
        models.append(
            ModelMetrics(
                model=model,
                calls=int(calls),
                unreported_calls=int(unreported),
                tokens=_tokens(uncached, cached, output, reasoning),
                latency=_percentiles_of(p50, p95, top),
                cost_usd=None if priced is None else priced.cost_usd,
                price_error=(
                    ("No event named the model" if model is None else "No call reported its usage")
                    if priced is None
                    else priced.price_error
                ),
            )
        )
    models.sort(key=lambda m: (-_total(m.tokens), -m.calls, m.model or "\uffff"))
    return models


def _totals(q: _Query, cost_usd: float | None) -> MetricsTotals:
    sessions, turns, running, subagent_turns, p50, p95, top = q.one(
        f"""
        WITH {_SUBAGENT_WORKFLOWS},
        placed AS (
            SELECT t.*, s.workflow_id IS NOT NULL AS is_subagent,
                t.started_at >= to_timestamp($since) AS started
            FROM turns t
            LEFT JOIN subagent_workflows s USING (namespace, workflow_id)
        )
        SELECT
            count(DISTINCT (namespace, workflow_id, first_execution_run_id))
                FILTER (NOT is_subagent),
            count(*) FILTER (started AND NOT is_subagent),
            count(*) FILTER (started AND NOT is_subagent AND ended_at IS NULL),
            count(*) FILTER (started AND is_subagent),
            -- A root turn's duration already spans its subagents' turns.
            quantile_cont(epoch(duration), 0.5) FILTER (started AND NOT is_subagent),
            quantile_cont(epoch(duration), 0.95) FILTER (started AND NOT is_subagent),
            max(epoch(duration)) FILTER (started AND NOT is_subagent)
        FROM placed
        """
    )
    messages, message_errors = q.one(
        "SELECT count(*), count(*) FILTER (outcome = 'error') FROM messages "
        "WHERE accepted_at >= to_timestamp($since)"
    )
    model_calls, unreported, uncached, cached, output, reasoning = q.one(
        f"""
        WITH {_CALL_TOKENS}
        SELECT
            count(*),
            count(*) FILTER (outcome = 'ended' AND NOT reported),
            {_TOKEN_SUMS}
        FROM calls
        """
    )
    tool_calls, tool_errors, tool_cancelled = q.one(
        "SELECT count(*), count(*) FILTER (outcome = 'error'), "
        "count(*) FILTER (outcome = 'cancelled') FROM tool_calls "
        "WHERE coalesce(requested_at, started_at) >= to_timestamp($since)"
    )
    (max_depth,) = q.one("SELECT coalesce(max(depth), 0) FROM turn_ancestry")
    return MetricsTotals(
        sessions=int(sessions),
        turns=int(turns),
        running_turns=int(running),
        subagent_turns=int(subagent_turns),
        messages=int(messages),
        message_errors=int(message_errors),
        model_calls=int(model_calls),
        unreported_calls=int(unreported),
        tokens=_tokens(uncached, cached, output, reasoning),
        tool_calls=int(tool_calls),
        tool_errors=int(tool_errors),
        tool_cancelled=int(tool_cancelled),
        cost_usd=cost_usd,
        turn_duration=_percentiles_of(p50, p95, top),
        max_depth=int(max_depth),
        approvals=_approvals(q),
    )


def _approvals(q: _Query) -> ApprovalMetrics:
    requested, approved, denied, cancelled, waiting, p50, p95, top = q.one(
        f"""
        SELECT
            count(*),
            count(*) FILTER (outcome = 'approved'),
            count(*) FILTER (outcome = 'denied'),
            count(*) FILTER (outcome = 'cancelled'),
            count(*) FILTER (outcome IS NULL),
            {_percentiles("epoch(waited)", "wait")}
        FROM approvals
        WHERE requested_at >= to_timestamp($since)
        """
    )
    return ApprovalMetrics(
        requested=int(requested),
        approved=int(approved),
        denied=int(denied),
        cancelled=int(cancelled),
        waiting=int(waiting),
        wait=_percentiles_of(p50, p95, top),
    )


def _activity(q: _Query, since: float, bucket: int, now: float) -> list[ActivityBucket]:
    count = max(1, math.ceil((now - since) / bucket))

    def index(column: str) -> str:
        return f"CAST(floor((epoch({column}) - $since) / $bucket) AS BIGINT)"

    starts: dict[int, tuple[int, int]] = defaultdict(lambda: (0, 0))
    for i, sessions, turns in q.rows(
        f"""
        WITH {_SUBAGENT_WORKFLOWS},
        roots AS (
            SELECT t.*, turn_number = 1 AS opens_session
            FROM turns t
            LEFT JOIN subagent_workflows s USING (namespace, workflow_id)
            WHERE s.workflow_id IS NULL
        )
        SELECT {index("started_at")} AS i, count(*) FILTER (opens_session), count(*)
        FROM roots WHERE started_at >= to_timestamp($since)
        GROUP BY i
        """,
        bucket=bucket,
    ):
        starts[int(i)] = (int(sessions), int(turns))

    calls: dict[int, int] = {}
    tokens: dict[int, TokenCounts] = {}
    by_model: dict[int, list[tuple[str | None, int, TokenCounts]]] = defaultdict(list)
    for i, model, n, uncached, cached, output, reasoning in q.rows(
        f"""
        WITH {_CALL_TOKENS}
        SELECT {index("started_at")} AS i, model, count(*), {_TOKEN_SUMS}
        FROM calls GROUP BY i, model ORDER BY i, model
        """,
        bucket=bucket,
    ):
        i = int(i)
        counts = _tokens(uncached, cached, output, reasoning)
        by_model[i].append((model, int(n), counts))
        calls[i] = calls.get(i, 0) + int(n)
        so_far = tokens.get(i, _tokens(0, 0, 0, 0))
        tokens[i] = _tokens(
            so_far.uncached + counts.uncached,
            so_far.cached + counts.cached,
            so_far.output + counts.output,
            so_far.reasoning + counts.reasoning,
        )
    priced, _ = _price_calls(q, [index("c.started_at")], bucket=bucket)
    model_costs = {(int(i), model): usage.cost_usd for (i, model), usage in priced.items()}

    tools: dict[int, tuple[int, int]] = defaultdict(lambda: (0, 0))
    for i, n, errors in q.rows(
        f"""
        SELECT {index("coalesce(requested_at, started_at)")} AS i, count(*),
            count(*) FILTER (outcome = 'error')
        FROM tool_calls WHERE coalesce(requested_at, started_at) >= to_timestamp($since)
        GROUP BY i
        """,
        bucket=bucket,
    ):
        tools[int(i)] = (int(n), int(errors))

    durations: dict[int, list[BucketTurns]] = defaultdict(list)
    for i, agent_type, n, p50, p95, top in q.rows(
        f"""
        WITH openers AS (
            SELECT namespace, workflow_id, first_execution_run_id, turn_id, min(ts) AS opened_at
            FROM message_accepted
            WHERE disposition IN ('opened', 'queued') AND turn_id IS NOT NULL
            GROUP BY ALL
        ),
        timed AS (
            SELECT t.started_at, t.agent_type,
                epoch(t.ended_at - least(coalesce(o.opened_at, t.started_at), t.started_at))
                    AS seconds
            FROM turns t
            LEFT JOIN openers o USING (namespace, workflow_id, first_execution_run_id, turn_id)
            WHERE t.started_at >= to_timestamp($since) AND t.ended_at IS NOT NULL
        )
        SELECT {index("started_at")} AS i, agent_type, count(*),
            {_percentiles("seconds", "turn")}
        FROM timed GROUP BY i, agent_type ORDER BY i, agent_type
        """,
        bucket=bucket,
    ):
        durations[int(i)].append(
            BucketTurns(
                agent_type=agent_type,
                turns=int(n),
                duration=Percentiles(p50=p50, p95=p95, max=top),
            )
        )

    empty = _tokens(0, 0, 0, 0)
    return [
        ActivityBucket(
            start=since + i * bucket,
            sessions=starts[i][0],
            turns=starts[i][1],
            model_calls=calls.get(i, 0),
            tool_calls=tools[i][0],
            tool_errors=tools[i][1],
            tokens=tokens.get(i, empty),
            cost_usd=_sum_costs(model_costs.get((i, model)) for model, _, _ in by_model[i]),
            models=[
                BucketModel(
                    model=model,
                    calls=n,
                    tokens=_total(counts),
                    cost_usd=model_costs.get((i, model)),
                )
                for model, n, counts in by_model[i]
            ],
            turn_durations=durations[i],
        )
        for i in range(count)
    ]


def _tools(q: _Query) -> list[ToolMetrics]:
    rows = q.rows(
        f"""
        SELECT
            tool_name,
            count(*) AS calls,
            count(*) FILTER (outcome = 'ok'),
            count(*) FILTER (outcome = 'error'),
            count(*) FILTER (outcome = 'cancelled'),
            {_percentiles("epoch(duration)", "latency")},
            mode(error ORDER BY error) FILTER (outcome = 'error')
        FROM tool_calls
        WHERE coalesce(requested_at, started_at) >= to_timestamp($since)
        GROUP BY tool_name
        ORDER BY calls DESC, tool_name
        """
    )
    return [
        ToolMetrics(
            tool_name=name,
            calls=int(calls),
            ok=int(ok),
            errors=int(errors),
            cancelled=int(cancelled),
            latency=_percentiles_of(p50, p95, top),
            top_error=top_error,
        )
        for name, calls, ok, errors, cancelled, p50, p95, top, top_error in rows
    ]


def _agents(q: _Query) -> list[AgentMetrics]:
    started_duration = "CASE WHEN t.started_at >= to_timestamp($since) THEN epoch(t.duration) END"
    rows = q.rows(
        f"""
        WITH {_SUBAGENT_WORKFLOWS}, {_CALL_TOKENS},
        runs AS (
            SELECT t.agent_type,
                count(DISTINCT (t.namespace, t.workflow_id, t.first_execution_run_id))
                    FILTER (s.workflow_id IS NULL) AS sessions,
                count(DISTINCT (t.namespace, t.workflow_id, t.first_execution_run_id))
                    FILTER (s.workflow_id IS NOT NULL) AS subagent_runs,
                count(*) FILTER (t.started_at >= to_timestamp($since)) AS turns,
                {_percentiles(started_duration, "turn")}
            FROM turns t
            LEFT JOIN subagent_workflows s USING (namespace, workflow_id)
            GROUP BY t.agent_type
        ),
        msgs AS (
            SELECT agent_type, count(*) AS messages,
                count(*) FILTER (outcome = 'error') AS message_errors
            FROM messages WHERE accepted_at >= to_timestamp($since)
            GROUP BY agent_type
        ),
        model AS (
            SELECT agent_type, count(*) AS model_calls,
                coalesce(sum(usage_input_tokens + usage_output_tokens + reasoning_tokens)
                    FILTER (reported), 0) AS tokens
            FROM calls GROUP BY agent_type
        ),
        tool AS (
            SELECT agent_type, count(*) AS tool_calls,
                count(*) FILTER (outcome = 'error') AS tool_errors
            FROM tool_calls
            WHERE coalesce(requested_at, started_at) >= to_timestamp($since)
            GROUP BY agent_type
        )
        SELECT agent_type, sessions, subagent_runs, turns, turn_p50, turn_p95, turn_max,
            coalesce(messages, 0), coalesce(message_errors, 0),
            coalesce(model_calls, 0), coalesce(tokens, 0),
            coalesce(tool_calls, 0), coalesce(tool_errors, 0)
        FROM runs
        LEFT JOIN msgs USING (agent_type)
        LEFT JOIN model USING (agent_type)
        LEFT JOIN tool USING (agent_type)
        ORDER BY sessions DESC, turns DESC, agent_type
        """
    )
    return [
        AgentMetrics(
            agent_type=agent_type,
            sessions=int(sessions),
            subagent_runs=int(subagent_runs),
            turns=int(turns),
            turn_duration=_percentiles_of(p50, p95, top),
            messages=int(messages),
            message_errors=int(message_errors),
            model_calls=int(model_calls),
            tokens=int(tokens),
            tool_calls=int(tool_calls),
            tool_errors=int(tool_errors),
        )
        for (
            agent_type,
            sessions,
            subagent_runs,
            turns,
            p50,
            p95,
            top,
            messages,
            message_errors,
            model_calls,
            tokens,
            tool_calls,
            tool_errors,
        ) in rows
    ]


def _turn_durations(q: _Query) -> list[DurationBin]:
    counts = dict(
        q.rows(
            f"""
            WITH {_SUBAGENT_WORKFLOWS}
            SELECT
                -- The bin a duration falls in: how many upper edges lie below it.
                len(list_filter($edges, lambda e: e < epoch(t.duration))) AS bin,
                count(*)
            FROM turns t
            LEFT JOIN subagent_workflows s USING (namespace, workflow_id)
            WHERE t.started_at >= to_timestamp($since) AND s.workflow_id IS NULL
                AND t.duration IS NOT NULL
            GROUP BY bin
            """,
            edges=list(TURN_DURATION_EDGES),
        )
    )
    return [
        DurationBin(upper_seconds=edge, turns=int(counts.get(k, 0)))
        for k, edge in enumerate(TURN_DURATION_EDGES)
    ] + [DurationBin(upper_seconds=None, turns=int(counts.get(len(TURN_DURATION_EDGES), 0)))]


# Each turn's session, with the root agent's own turns placed in their own session.
_PLACED_TURNS = """
placed AS (
    SELECT a.namespace, a.workflow_id, a.first_execution_run_id, a.turn_id,
        a.session_workflow_id, a.session_first_execution_run_id, a.root_turn_id,
        t.started_at
    FROM turn_ancestry a
    JOIN turns t USING (namespace, workflow_id, first_execution_run_id, turn_id)
    WHERE a.session_workflow_id IS NOT NULL
)"""


def _top_sessions(q: _Query) -> list[SessionMetrics]:
    rows = q.rows(
        f"""
        WITH {_CALL_TOKENS}, {_PLACED_TURNS},
        session_turns AS (
            SELECT p.namespace, session_workflow_id, session_first_execution_run_id,
                min(started_at) FILTER (p.workflow_id = session_workflow_id) AS started_at,
                max(started_at) FILTER (p.workflow_id = session_workflow_id) AS last_at,
                count(*) FILTER (p.workflow_id = session_workflow_id) AS turns,
                count(DISTINCT p.workflow_id) - 1 AS subagents
            FROM placed p
            GROUP BY ALL
        ),
        session_calls AS (
            SELECT p.namespace, session_workflow_id, session_first_execution_run_id,
                count(*) AS model_calls,
                coalesce(sum(usage_input_tokens + usage_output_tokens + reasoning_tokens)
                    FILTER (reported), 0) AS tokens
            FROM calls c
            JOIN placed p USING (namespace, workflow_id, first_execution_run_id, turn_id)
            GROUP BY ALL
        ),
        session_tools AS (
            SELECT p.namespace, session_workflow_id, session_first_execution_run_id,
                count(*) AS tool_calls, count(*) FILTER (outcome = 'error') AS tool_errors
            FROM tool_calls c
            JOIN placed p USING (namespace, workflow_id, first_execution_run_id, turn_id)
            WHERE coalesce(requested_at, c.started_at) >= to_timestamp($since)
            GROUP BY ALL
        ),
        roots AS (
            SELECT DISTINCT namespace, workflow_id, first_execution_run_id, agent_type FROM turns
        )
        SELECT s.namespace, s.session_workflow_id, s.session_first_execution_run_id,
            r.agent_type, epoch(s.started_at), epoch(s.last_at), s.turns, s.subagents,
            coalesce(c.model_calls, 0), coalesce(c.tokens, 0),
            coalesce(t.tool_calls, 0), coalesce(t.tool_errors, 0)
        FROM session_turns s
        JOIN roots r ON r.namespace = s.namespace AND r.workflow_id = s.session_workflow_id
            AND r.first_execution_run_id = s.session_first_execution_run_id
        LEFT JOIN session_calls c ON c.namespace = s.namespace
            AND c.session_workflow_id = s.session_workflow_id
            AND c.session_first_execution_run_id = s.session_first_execution_run_id
        LEFT JOIN session_tools t ON t.namespace = s.namespace
            AND t.session_workflow_id = s.session_workflow_id
            AND t.session_first_execution_run_id = s.session_first_execution_run_id
        WHERE s.turns > 0
        ORDER BY coalesce(c.tokens, 0) DESC, s.started_at DESC, s.session_workflow_id
        LIMIT $limit
        """,
        limit=_TOP_SESSIONS,
    )
    costs = _session_costs(q, [(r[0], r[1], r[2]) for r in rows])
    return [
        SessionMetrics(
            workflow_id=workflow_id,
            agent_type=agent_type,
            started_at=float(started_at),
            last_at=float(last_at),
            turns=int(turns),
            subagents=int(subagents),
            model_calls=int(model_calls),
            tokens=int(tokens),
            tool_calls=int(tool_calls),
            tool_errors=int(tool_errors),
            cost_usd=costs.get((namespace, workflow_id, run_id)),
        )
        for (
            namespace,
            workflow_id,
            run_id,
            agent_type,
            started_at,
            last_at,
            turns,
            subagents,
            model_calls,
            tokens,
            tool_calls,
            tool_errors,
        ) in rows
    ]


def _session_costs(
    q: _Query, sessions: list[tuple[str, str, str]]
) -> dict[tuple[str, str, str], float | None]:
    if not sessions:
        return {}
    priced, _ = _price_calls(
        q,
        ["p.namespace", "p.session_workflow_id", "p.session_first_execution_run_id"],
        ctes=f", {_PLACED_TURNS}",
        joins="JOIN placed p USING (namespace, workflow_id, first_execution_run_id, turn_id)",
        where="AND list_contains($sessions, {'n': p.namespace, 'w': p.session_workflow_id, "
        "'r': p.session_first_execution_run_id})",
        sessions=[{"n": n, "w": w, "r": r} for n, w, r in sessions],
    )
    costs: dict[tuple[str, str, str], list[float | None]] = defaultdict(list)
    for (namespace, workflow_id, run_id, _model), usage in priced.items():
        costs[(namespace, workflow_id, run_id)].append(usage.cost_usd)
    return {key: _sum_costs(values) for key, values in costs.items()}


def _slowest_turns(q: _Query) -> list[TurnMetrics]:
    rows = q.rows(
        f"""
        WITH {_SUBAGENT_WORKFLOWS}, {_PLACED_TURNS},
        slowest AS (
            SELECT t.* FROM turns t
            LEFT JOIN subagent_workflows s USING (namespace, workflow_id)
            WHERE t.started_at >= to_timestamp($since) AND s.workflow_id IS NULL
                AND t.duration IS NOT NULL
            ORDER BY t.duration DESC, t.workflow_id, t.turn_number
            LIMIT $limit
        ),
        tree AS (
            SELECT p.root_turn_id, p.namespace, p.session_workflow_id,
                p.session_first_execution_run_id, p.workflow_id, p.first_execution_run_id,
                p.turn_id
            FROM placed p
            JOIN slowest s ON s.namespace = p.namespace
                AND s.workflow_id = p.session_workflow_id
                AND s.first_execution_run_id = p.session_first_execution_run_id
                AND s.turn_id = p.root_turn_id
        ),
        work AS (
            SELECT tree.namespace, tree.session_workflow_id, tree.session_first_execution_run_id,
                tree.root_turn_id,
                count(*) FILTER (tree.turn_id <> tree.root_turn_id) AS subagent_turns
            FROM tree GROUP BY ALL
        ),
        calls AS (
            SELECT tree.namespace, tree.session_workflow_id, tree.session_first_execution_run_id,
                tree.root_turn_id, count(*) AS model_calls
            FROM tree JOIN model_calls m
                USING (namespace, workflow_id, first_execution_run_id, turn_id)
            GROUP BY ALL
        ),
        tools AS (
            SELECT tree.namespace, tree.session_workflow_id, tree.session_first_execution_run_id,
                tree.root_turn_id, count(*) AS tool_calls
            FROM tree JOIN tool_calls c
                USING (namespace, workflow_id, first_execution_run_id, turn_id)
            GROUP BY ALL
        )
        SELECT s.workflow_id, s.agent_type, s.turn_number, epoch(s.started_at),
            epoch(s.duration), coalesce(w.subagent_turns, 0), coalesce(c.model_calls, 0),
            coalesce(t.tool_calls, 0)
        FROM slowest s
        LEFT JOIN work w ON w.namespace = s.namespace AND w.session_workflow_id = s.workflow_id
            AND w.session_first_execution_run_id = s.first_execution_run_id
            AND w.root_turn_id = s.turn_id
        LEFT JOIN calls c ON c.namespace = s.namespace AND c.session_workflow_id = s.workflow_id
            AND c.session_first_execution_run_id = s.first_execution_run_id
            AND c.root_turn_id = s.turn_id
        LEFT JOIN tools t ON t.namespace = s.namespace AND t.session_workflow_id = s.workflow_id
            AND t.session_first_execution_run_id = s.first_execution_run_id
            AND t.root_turn_id = s.turn_id
        ORDER BY s.duration DESC, s.workflow_id, s.turn_number
        """,
        limit=_SLOWEST_TURNS,
    )
    return [
        TurnMetrics(
            workflow_id=workflow_id,
            agent_type=agent_type,
            turn_number=int(turn_number),
            started_at=float(started_at),
            duration_seconds=float(duration),
            subagent_turns=int(subagent_turns),
            model_calls=int(model_calls),
            tool_calls=int(tool_calls),
        )
        for (
            workflow_id,
            agent_type,
            turn_number,
            started_at,
            duration,
            subagent_turns,
            model_calls,
            tool_calls,
        ) in rows
    ]
