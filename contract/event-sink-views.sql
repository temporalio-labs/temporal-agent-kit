-- The span views over the tables in event-sink.sql: one row per span (a turn, a message, a model
-- call, a tool call, an approval, a subagent turn), built by joining the events that open and
-- close it. Hand-written; both SDKs' sinks create them as they are here.
--
-- Every span key starts with the stream key (namespace, workflow_id, first_execution_run_id):
-- agent_id is unique only within one subagent tree, and tool ids come from the model. A view
-- keeps the first event of each kind per span key, by seq, so an event the stream holds twice
-- (a retried Activity republishing it) counts once.

CREATE OR REPLACE VIEW turns AS
WITH turn_starts AS (
    SELECT * FROM turn_started
    QUALIFY row_number() OVER (
        PARTITION BY namespace, workflow_id, first_execution_run_id, turn_id ORDER BY seq
    ) = 1
),
turn_ends AS (
    SELECT * FROM turn_end
    QUALIFY row_number() OVER (
        PARTITION BY namespace, workflow_id, first_execution_run_id, turn_id ORDER BY seq
    ) = 1
)
SELECT
    s.namespace,
    s.workflow_id,
    s.first_execution_run_id,
    s.agent_id,
    s.agent_type,
    s.turn_id,
    s.turn_number,
    s.seq AS start_seq,
    e.seq AS end_seq,
    s.ts AS started_at,
    e.ts AS ended_at,
    e.ts - s.ts AS duration
FROM turn_starts s
LEFT JOIN turn_ends e USING (namespace, workflow_id, first_execution_run_id, turn_id);

COMMENT ON VIEW turns IS 'One row per turn: the interval an agent was busy, from turn_started to turn_end (NULL end_seq, ended_at and duration while it runs). Key: stream key, turn_id.';

CREATE OR REPLACE VIEW messages AS
WITH accepted AS (
    SELECT * FROM message_accepted
    QUALIFY row_number() OVER (
        PARTITION BY namespace, workflow_id, first_execution_run_id, message_id ORDER BY seq
    ) = 1
),
handler_starts AS (
    SELECT * FROM message_handler_start
    QUALIFY row_number() OVER (
        PARTITION BY namespace, workflow_id, first_execution_run_id, message_id ORDER BY seq
    ) = 1
),
handler_ends AS (
    SELECT * FROM message_handler_end
    QUALIFY row_number() OVER (
        PARTITION BY namespace, workflow_id, first_execution_run_id, message_id ORDER BY seq
    ) = 1
),
handler_errors AS (
    SELECT * FROM message_handler_error
    QUALIFY row_number() OVER (
        PARTITION BY namespace, workflow_id, first_execution_run_id, message_id ORDER BY seq
    ) = 1
)
SELECT
    a.namespace,
    a.workflow_id,
    a.first_execution_run_id,
    a.agent_id,
    a.agent_type,
    a.message_id,
    a.turn_id,
    a.turn_number,
    a.handler,
    a.disposition,
    a.payload,
    CASE
        WHEN e.seq IS NOT NULL AND (f.seq IS NULL OR e.seq < f.seq) THEN 'ok'
        WHEN f.seq IS NOT NULL THEN 'error'
    END AS outcome,
    e.output,
    f.message AS error,
    a.ts AS accepted_at,
    s.ts AS started_at,
    coalesce(e.ts, f.ts) AS ended_at,
    s.ts - a.ts AS queued_for,
    coalesce(e.ts, f.ts) - s.ts AS duration
FROM accepted a
LEFT JOIN handler_starts s USING (namespace, workflow_id, first_execution_run_id, message_id)
LEFT JOIN handler_ends e USING (namespace, workflow_id, first_execution_run_id, message_id)
LEFT JOIN handler_errors f USING (namespace, workflow_id, first_execution_run_id, message_id);

COMMENT ON VIEW messages IS 'One row per inbound message: admission (message_accepted), the handler running (message_handler_start) and its end. outcome is ok (output holds the reply), error (error holds the message) or NULL while it is queued or running; queued_for is the wait between admission and the handler starting. Key: stream key, message_id.';

CREATE OR REPLACE VIEW model_calls AS
WITH call_starts AS (
    SELECT * FROM model_interaction_started
    QUALIFY row_number() OVER (
        PARTITION BY namespace, workflow_id, first_execution_run_id, model_interaction_id
        ORDER BY seq
    ) = 1
),
call_ends AS (
    SELECT * FROM model_interaction_ended
    QUALIFY row_number() OVER (
        PARTITION BY namespace, workflow_id, first_execution_run_id, model_interaction_id
        ORDER BY seq
    ) = 1
),
call_cancellations AS (
    SELECT * FROM model_interaction_cancelled
    QUALIFY row_number() OVER (
        PARTITION BY namespace, workflow_id, first_execution_run_id, model_interaction_id
        ORDER BY seq
    ) = 1
)
SELECT
    s.namespace,
    s.workflow_id,
    s.first_execution_run_id,
    s.agent_id,
    s.agent_type,
    s.turn_id,
    s.turn_number,
    s.message_id,
    s.model_interaction_id,
    coalesce(e.model, s.model) AS model,
    CASE WHEN e.seq IS NOT NULL THEN 'ended' WHEN c.seq IS NOT NULL THEN 'cancelled' END
        AS outcome,
    e.usage_input_tokens,
    e.usage_output_tokens,
    e.usage_thought_tokens,
    e.usage_cached_tokens,
    e.usage_tool_use_tokens,
    e.usage_total_tokens,
    s.ts AS started_at,
    coalesce(e.ts, c.ts) AS ended_at,
    coalesce(e.ts, c.ts) - s.ts AS duration
FROM call_starts s
LEFT JOIN call_ends e
    USING (namespace, workflow_id, first_execution_run_id, model_interaction_id)
LEFT JOIN call_cancellations c
    USING (namespace, workflow_id, first_execution_run_id, model_interaction_id);

COMMENT ON VIEW model_calls IS 'One row per model call, from model_interaction_started to model_interaction_ended (outcome ended, with the token usage the provider reported) or model_interaction_cancelled (outcome cancelled); NULL outcome while it runs. Key: stream key, model_interaction_id.';

CREATE OR REPLACE VIEW tool_calls AS
WITH requests AS (
    SELECT * FROM tool_requested
    QUALIFY row_number() OVER (
        PARTITION BY namespace, workflow_id, first_execution_run_id, turn_id, tool_id ORDER BY seq
    ) = 1
),
starts AS (
    SELECT * FROM tool_start
    QUALIFY row_number() OVER (
        PARTITION BY namespace, workflow_id, first_execution_run_id, turn_id, tool_id ORDER BY seq
    ) = 1
),
ends AS (
    SELECT * FROM tool_end
    QUALIFY row_number() OVER (
        PARTITION BY namespace, workflow_id, first_execution_run_id, turn_id, tool_id ORDER BY seq
    ) = 1
),
errors AS (
    SELECT * FROM tool_error
    QUALIFY row_number() OVER (
        PARTITION BY namespace, workflow_id, first_execution_run_id, turn_id, tool_id ORDER BY seq
    ) = 1
),
cancellations AS (
    SELECT * FROM tool_cancelled
    QUALIFY row_number() OVER (
        PARTITION BY namespace, workflow_id, first_execution_run_id, turn_id, tool_id ORDER BY seq
    ) = 1
),
calls AS (
    SELECT DISTINCT namespace, workflow_id, first_execution_run_id, turn_id, tool_id
    FROM (
        SELECT namespace, workflow_id, first_execution_run_id, turn_id, tool_id FROM requests
        UNION ALL
        SELECT namespace, workflow_id, first_execution_run_id, turn_id, tool_id FROM starts
    )
),
closes AS (
    SELECT
        namespace, workflow_id, first_execution_run_id, turn_id, tool_id,
        arg_min(outcome, seq) AS outcome,
        min(ts) AS ts
    FROM (
        SELECT namespace, workflow_id, first_execution_run_id, turn_id, tool_id, seq, ts,
            'ok' AS outcome
        FROM ends
        UNION ALL
        SELECT namespace, workflow_id, first_execution_run_id, turn_id, tool_id, seq, ts,
            'error' AS outcome
        FROM errors
        UNION ALL
        SELECT namespace, workflow_id, first_execution_run_id, turn_id, tool_id, seq, ts,
            'cancelled' AS outcome
        FROM cancellations
    )
    GROUP BY ALL
)
SELECT
    k.namespace,
    k.workflow_id,
    k.first_execution_run_id,
    coalesce(r.agent_id, s.agent_id) AS agent_id,
    coalesce(r.agent_type, s.agent_type) AS agent_type,
    k.turn_id,
    coalesce(r.turn_number, s.turn_number) AS turn_number,
    coalesce(r.message_id, s.message_id) AS message_id,
    k.tool_id,
    coalesce(s.tool_name, r.tool_name) AS tool_name,
    r.model_interaction_id,
    coalesce(s.tool_input, r.tool_input) AS tool_input,
    x.outcome,
    e.tool_output,
    f.message AS error,
    r.ts AS requested_at,
    s.ts AS started_at,
    x.ts AS ended_at,
    x.ts - s.ts AS duration
FROM calls k
LEFT JOIN requests r USING (namespace, workflow_id, first_execution_run_id, turn_id, tool_id)
LEFT JOIN starts s USING (namespace, workflow_id, first_execution_run_id, turn_id, tool_id)
LEFT JOIN ends e USING (namespace, workflow_id, first_execution_run_id, turn_id, tool_id)
LEFT JOIN errors f USING (namespace, workflow_id, first_execution_run_id, turn_id, tool_id)
LEFT JOIN closes x USING (namespace, workflow_id, first_execution_run_id, turn_id, tool_id);

COMMENT ON VIEW tool_calls IS 'One row per tool call, whether the model requested it (tool_requested, with model_interaction_id) or the agent ran it directly (tool_start only). outcome is ok (tool_output holds the result), error (error holds the message), cancelled, or NULL for a call that has not finished or never ran (denied, or waiting for approval: see approvals). Key: stream key, turn_id, tool_id.';

CREATE OR REPLACE VIEW approvals AS
WITH requests AS (
    SELECT * FROM tool_approval_requested
    QUALIFY row_number() OVER (
        PARTITION BY namespace, workflow_id, first_execution_run_id, turn_id, tool_id ORDER BY seq
    ) = 1
),
resolutions AS (
    SELECT * FROM tool_approval_resolved
    QUALIFY row_number() OVER (
        PARTITION BY namespace, workflow_id, first_execution_run_id, turn_id, tool_id ORDER BY seq
    ) = 1
),
cancellations AS (
    SELECT * FROM tool_approval_request_cancelled
    QUALIFY row_number() OVER (
        PARTITION BY namespace, workflow_id, first_execution_run_id, turn_id, tool_id ORDER BY seq
    ) = 1
)
SELECT
    q.namespace,
    q.workflow_id,
    q.first_execution_run_id,
    q.agent_id,
    q.agent_type,
    q.turn_id,
    q.turn_number,
    q.message_id,
    q.tool_id,
    q.tool_name,
    q.tool_input,
    CASE
        WHEN r.seq IS NOT NULL AND (c.seq IS NULL OR r.seq < c.seq)
            THEN CASE WHEN r.approved THEN 'approved' ELSE 'denied' END
        WHEN c.seq IS NOT NULL THEN 'cancelled'
    END AS outcome,
    r.reason,
    r.remember,
    q.ts AS requested_at,
    coalesce(r.ts, c.ts) AS resolved_at,
    coalesce(r.ts, c.ts) - q.ts AS waited
FROM requests q
LEFT JOIN resolutions r USING (namespace, workflow_id, first_execution_run_id, turn_id, tool_id)
LEFT JOIN cancellations c USING (namespace, workflow_id, first_execution_run_id, turn_id, tool_id);

COMMENT ON VIEW approvals IS 'One row per tool call that waited for an approval decision, from tool_approval_requested to tool_approval_resolved (outcome approved or denied, with reason and remember) or tool_approval_request_cancelled (outcome cancelled); NULL outcome while it waits. Key: stream key, turn_id, tool_id.';

CREATE OR REPLACE VIEW subagent_turns AS
WITH sends AS (
    SELECT * FROM subagent_message_sent
    QUALIFY row_number() OVER (
        PARTITION BY namespace, workflow_id, first_execution_run_id, subagent_workflow_id,
            subagent_turn
        ORDER BY seq
    ) = 1
),
replies AS (
    SELECT * FROM subagent_reply_received
    QUALIFY row_number() OVER (
        PARTITION BY namespace, workflow_id, first_execution_run_id, subagent_workflow_id,
            subagent_turn
        ORDER BY seq
    ) = 1
)
SELECT
    s.namespace,
    s.workflow_id AS parent_workflow_id,
    s.first_execution_run_id AS parent_first_execution_run_id,
    s.agent_id AS parent_agent_id,
    s.agent_type AS parent_agent_type,
    s.turn_id AS parent_turn_id,
    s.turn_number AS parent_turn_number,
    s.message_id AS parent_message_id,
    s.subagent_id,
    s.agent_key,
    s.subagent_workflow_id,
    t.first_execution_run_id AS subagent_first_execution_run_id,
    t.agent_type AS subagent_agent_type,
    s.subagent_turn,
    t.turn_id AS subagent_turn_id,
    s.handler,
    s.from_offset,
    r.outcome,
    s.ts AS sent_at,
    r.ts AS replied_at,
    r.ts - s.ts AS duration
FROM sends s
LEFT JOIN replies r
    USING (namespace, workflow_id, first_execution_run_id, subagent_workflow_id, subagent_turn)
LEFT JOIN turns t
    ON t.namespace = s.namespace
    AND t.workflow_id = s.subagent_workflow_id
    AND t.turn_number = s.subagent_turn;

COMMENT ON VIEW subagent_turns IS 'One row per message an agent sent a subagent, from the parent''s subagent_message_sent to its subagent_reply_received (outcome ok or error; NULL while the subagent works), joined to the subagent turn it opened (subagent_turn_id is NULL until that turn is exported). from_offset is the subagent stream''s position where that turn''s events begin. Key: parent stream key, subagent_workflow_id, subagent_turn.';

CREATE OR REPLACE VIEW turn_ancestry AS
WITH RECURSIVE links AS (
    SELECT * FROM turn_links
    QUALIFY row_number() OVER (
        PARTITION BY namespace, child_workflow_id, child_turn_number ORDER BY parent_seq
    ) = 1
),
chains AS (
    SELECT
        namespace,
        child_workflow_id,
        child_turn_number,
        parent_workflow_id AS top_workflow_id,
        parent_first_execution_run_id AS top_first_execution_run_id,
        parent_turn_number AS top_turn_number,
        parent_turn_id AS top_turn_id,
        [parent_turn_id] AS ancestor_turn_ids,
        1 AS depth
    FROM links
    UNION ALL
    SELECT
        c.namespace,
        c.child_workflow_id,
        c.child_turn_number,
        l.parent_workflow_id,
        l.parent_first_execution_run_id,
        l.parent_turn_number,
        l.parent_turn_id,
        list_prepend(l.parent_turn_id, c.ancestor_turn_ids),
        c.depth + 1
    FROM chains c
    JOIN links l
        ON l.namespace = c.namespace
        AND l.child_workflow_id = c.top_workflow_id
        AND l.child_turn_number = c.top_turn_number
),
full_chains AS (
    SELECT * FROM chains
    QUALIFY row_number() OVER (
        PARTITION BY namespace, child_workflow_id, child_turn_number ORDER BY depth DESC
    ) = 1
),
subagent_workflows AS (
    SELECT DISTINCT namespace, subagent_workflow_id AS workflow_id FROM subagent_started
),
placed AS (
    SELECT
        t.*,
        c.child_workflow_id IS NOT NULL AS linked,
        coalesce(c.top_workflow_id, t.workflow_id) AS top_workflow_id,
        coalesce(c.top_first_execution_run_id, t.first_execution_run_id)
            AS top_first_execution_run_id,
        coalesce(c.top_turn_id, t.turn_id) AS top_turn_id,
        coalesce(c.ancestor_turn_ids, []::VARCHAR[]) AS chain_turn_ids,
        coalesce(c.depth, 0) AS chain_depth
    FROM turns t
    LEFT JOIN full_chains c
        ON c.namespace = t.namespace
        AND c.child_workflow_id = t.workflow_id
        AND c.child_turn_number = t.turn_number
)
SELECT
    p.namespace,
    p.workflow_id,
    p.first_execution_run_id,
    p.agent_id,
    p.turn_number,
    p.turn_id,
    CASE WHEN s.workflow_id IS NULL THEN p.top_workflow_id END AS session_workflow_id,
    CASE WHEN s.workflow_id IS NULL THEN p.top_first_execution_run_id END
        AS session_first_execution_run_id,
    CASE WHEN s.workflow_id IS NULL THEN p.top_turn_id END AS root_turn_id,
    CASE WHEN s.workflow_id IS NULL THEN p.chain_turn_ids END AS ancestor_turn_ids,
    CASE WHEN s.workflow_id IS NULL THEN p.chain_depth END AS depth
FROM placed p
LEFT JOIN subagent_workflows s
    ON s.namespace = p.namespace AND s.workflow_id = p.top_workflow_id;

COMMENT ON VIEW turn_ancestry IS 'Every turn placed in its session''s subagent tree: the session''s root agent (session_workflow_id, session_first_execution_run_id), the root turn, every ancestor turn root first (ancestor_turn_ids, empty for a root turn) and depth (0 for a root turn). Filter a tree with root_turn_id = R, or everything under turn T with list_contains(ancestor_turn_ids, T). A subagent turn whose link to its parent has not been exported yet is unlinked: those columns are NULL. Key: stream key, turn_id.';
