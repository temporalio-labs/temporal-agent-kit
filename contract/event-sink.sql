-- The tables an event sink writes, generated from protocol.schema.json by
-- `temporal-agent-kit schema --event-sink`. The span views over them are in
-- event-sink-views.sql.

CREATE TABLE IF NOT EXISTS agentkit_schema (
    version VARCHAR NOT NULL
);

COMMENT ON TABLE agentkit_schema IS 'The sink schema version the tables were created in: a hash of their definitions and the span views.';

COMMENT ON COLUMN agentkit_schema.version IS 'The sink schema version.';

CREATE TABLE IF NOT EXISTS events (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    type VARCHAR NOT NULL
);

COMMENT ON TABLE events IS 'Every exported event''s envelope and type, one row per event in stream order. Join to the event''s own table, named after its type, on the stream key and seq.';

COMMENT ON COLUMN events.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN events.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN events.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN events.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN events.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN events.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN events.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN events.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN events.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN events.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN events.ts IS 'When the agent published the event.';

COMMENT ON COLUMN events.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN events.type IS 'The event type: the name of its own table.';

CREATE TABLE IF NOT EXISTS turn_links (
    namespace VARCHAR NOT NULL,
    child_workflow_id VARCHAR NOT NULL,
    child_agent_id VARCHAR NOT NULL,
    child_turn_number INTEGER NOT NULL,
    parent_workflow_id VARCHAR NOT NULL,
    parent_first_execution_run_id VARCHAR NOT NULL,
    parent_agent_id VARCHAR NOT NULL,
    parent_turn_id VARCHAR NOT NULL,
    parent_turn_number INTEGER NOT NULL,
    parent_seq BIGINT NOT NULL
);

COMMENT ON TABLE turn_links IS 'One row per subagent dispatch (subagent_message_sent): the subagent turn it opened and the turn that opened it. The first dispatch of a subagent turn wins.';

COMMENT ON COLUMN turn_links.namespace IS 'The namespace of both agents.';

COMMENT ON COLUMN turn_links.child_workflow_id IS 'The subagent''s workflow id (never reused: it embeds a fresh UUID).';

COMMENT ON COLUMN turn_links.child_agent_id IS 'The subagent''s agent_id.';

COMMENT ON COLUMN turn_links.child_turn_number IS 'The subagent''s turn the dispatch opened, its turn_number.';

COMMENT ON COLUMN turn_links.parent_workflow_id IS 'The dispatching agent''s workflow id.';

COMMENT ON COLUMN turn_links.parent_first_execution_run_id IS 'The dispatching agent''s first_execution_run_id.';

COMMENT ON COLUMN turn_links.parent_agent_id IS 'The dispatching agent''s agent_id.';

COMMENT ON COLUMN turn_links.parent_turn_id IS 'The dispatching agent''s turn.';

COMMENT ON COLUMN turn_links.parent_turn_number IS 'That turn''s turn_number.';

COMMENT ON COLUMN turn_links.parent_seq IS 'The seq of the subagent_message_sent event in the dispatching agent''s stream.';

CREATE TABLE IF NOT EXISTS message_accepted (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    handler VARCHAR NOT NULL,
    payload JSON NOT NULL,
    disposition VARCHAR NOT NULL
);

COMMENT ON TABLE message_accepted IS 'One inbound message passed admission — what was sent, and what it did to the turn.

The first event of a message''s life, published from the synchronous admission prologue
of ``send_agent_message``. It is the ONLY event carrying the message''s content, which is
why it is standalone rather than folded into :class:`TurnStarted`: a message that JOINS
an open turn starts no turn of its own, so there would be nothing to fold it into.';

COMMENT ON COLUMN message_accepted.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN message_accepted.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN message_accepted.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN message_accepted.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN message_accepted.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN message_accepted.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN message_accepted.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN message_accepted.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN message_accepted.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN message_accepted.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN message_accepted.ts IS 'When the agent published the event.';

COMMENT ON COLUMN message_accepted.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN message_accepted.handler IS 'Which ``@agent.accepts`` handler the message is addressed to — the ``AgentMessage.type`` envelope field, named for what it actually is.';

COMMENT ON COLUMN message_accepted.payload IS 'The message''s payload as sent — the JSON of the handler''s input model. Carried structurally rather than pre-rendered so a consumer can display it however it likes (and validate it against the handler''s ``parameters`` schema).';

COMMENT ON COLUMN message_accepted.disposition IS 'What this message did to the agent''s turn: OPENED a new one, JOINED the turn already open, or QUEUED behind it. The envelope''s ``turn_id`` / ``turn_number`` name the turn in question — already running for JOINED, still to start for the other two.';

CREATE TABLE IF NOT EXISTS message_handler_start (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL
);

COMMENT ON TABLE message_handler_start IS 'This message''s ``@agent.accepts`` handler has begun running.

Empty by design: everything about the message was already published on
:class:`MessageAccepted`, and the envelope''s ``message_id`` pairs the two. The gap
between them is the message''s queue latency.';

COMMENT ON COLUMN message_handler_start.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN message_handler_start.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN message_handler_start.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN message_handler_start.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN message_handler_start.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN message_handler_start.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN message_handler_start.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN message_handler_start.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN message_handler_start.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN message_handler_start.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN message_handler_start.ts IS 'When the agent published the event.';

COMMENT ON COLUMN message_handler_start.exported_at IS 'When the exporter wrote the row.';

CREATE TABLE IF NOT EXISTS message_handler_end (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    output JSON NOT NULL
);

COMMENT ON TABLE message_handler_end IS 'One message''s handler returned — its reply. Terminal for the MESSAGE.

Not necessarily terminal for the turn: with several participants sharing a turn there is
one of these per message, all under the same ``turn_id``, and :class:`TurnEnded` follows
only the last. A consumer pairing a reply with the message that produced it MUST use the
envelope''s ``message_id``; ``turn_id`` no longer distinguishes them, and reply order is
not a workaround (nothing guarantees the turn''s opening message replies last).';

COMMENT ON COLUMN message_handler_end.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN message_handler_end.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN message_handler_end.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN message_handler_end.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN message_handler_end.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN message_handler_end.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN message_handler_end.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN message_handler_end.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN message_handler_end.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN message_handler_end.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN message_handler_end.ts IS 'When the agent published the event.';

COMMENT ON COLUMN message_handler_end.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN message_handler_end.output IS 'The handler''s return model serialized to JSON (Agent Kit publishes ``result.model_dump(mode="json")``). Carrying a plain dict keeps the reply trivially round-trippable on the stream regardless of the concrete output type; a consumer that knows the expected type (e.g. from ``agent_interface``) re-validates the dict into it.';

CREATE TABLE IF NOT EXISTS message_handler_error (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    message VARCHAR NOT NULL
);

COMMENT ON TABLE message_handler_error IS 'One message''s handler raised. Terminal for the MESSAGE, never for the session.

The error half of the :class:`MessageHandlerEnd` pair (exactly as ``tool_error`` is to
``tool_end``). It ends only this message: sibling participants of the same turn keep
running, and :class:`TurnEnded` still follows once the last of them leaves. Attribute it
by the envelope''s ``message_id`` — treating it as "the turn failed" would blame work that
is still in flight.';

COMMENT ON COLUMN message_handler_error.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN message_handler_error.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN message_handler_error.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN message_handler_error.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN message_handler_error.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN message_handler_error.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN message_handler_error.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN message_handler_error.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN message_handler_error.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN message_handler_error.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN message_handler_error.ts IS 'When the agent published the event.';

COMMENT ON COLUMN message_handler_error.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN message_handler_error.message IS 'A description of the error the message''s handler raised.';

CREATE TABLE IF NOT EXISTS steering_enqueued (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    steering_id VARCHAR NOT NULL,
    text VARCHAR NOT NULL
);

COMMENT ON TABLE steering_enqueued IS 'A message handler queued steering text for the model.

The envelope''s ``message_id`` is the message whose handler called ``runner.steer``. The
``steering_id`` names this one piece of steering, which a handler that steers twice needs:
the later :class:`SteeringClaimed` or :class:`SteeringDropped` lists it.';

COMMENT ON COLUMN steering_enqueued.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN steering_enqueued.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN steering_enqueued.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN steering_enqueued.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN steering_enqueued.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN steering_enqueued.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN steering_enqueued.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN steering_enqueued.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN steering_enqueued.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN steering_enqueued.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN steering_enqueued.ts IS 'When the agent published the event.';

COMMENT ON COLUMN steering_enqueued.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN steering_enqueued.steering_id IS 'Minted by Agent Kit for this steering; exactly one later ``steering_claimed`` or ``steering_dropped`` lists it in its ``steering_ids``.';

COMMENT ON COLUMN steering_enqueued.text IS 'The steering text, as the model will see it once claimed.';

CREATE TABLE IF NOT EXISTS steering_claimed (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    steering_ids VARCHAR[] NOT NULL,
    tool_id VARCHAR
);

COMMENT ON TABLE steering_claimed IS 'Queued steering was taken by code building model input.

The envelope''s ``message_id`` is the CLAIMING participant — the message whose handler runs
the model loop. What it claimed is ``steering_ids``, named explicitly so a consumer never
infers it from what was enqueued before this event.';

COMMENT ON COLUMN steering_claimed.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN steering_claimed.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN steering_claimed.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN steering_claimed.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN steering_claimed.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN steering_claimed.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN steering_claimed.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN steering_claimed.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN steering_claimed.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN steering_claimed.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN steering_claimed.ts IS 'When the agent published the event.';

COMMENT ON COLUMN steering_claimed.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN steering_claimed.steering_ids IS 'The ``steering_id`` of each ``steering_enqueued`` claimed, in the order they were enqueued.';

COMMENT ON COLUMN steering_claimed.tool_id IS 'The tool call whose result carries the steering, so a consumer can show it with that call''s ``tool_start`` / ``tool_end``. ``None`` when it went to the model some other way, e.g. as user input in a hand-written model loop. ``tool_end.tool_output`` never includes the steering: it is published before the steering is attached.';

CREATE TABLE IF NOT EXISTS steering_dropped (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    steering_ids VARCHAR[] NOT NULL
);

COMMENT ON TABLE steering_dropped IS 'The turn ended with steering still queued, and Agent Kit discarded it.

It never reached the model: no outermost tool call resolved after it was queued, or the
handler running the model loop returned first. Steering does not carry into the next turn,
because it is about the work that just finished. A client should tell the user and offer to
resubmit the text as a new message. The envelope''s ``message_id`` is ``None``, like
:class:`TurnEnded`''s, which follows it.';

COMMENT ON COLUMN steering_dropped.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN steering_dropped.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN steering_dropped.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN steering_dropped.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN steering_dropped.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN steering_dropped.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN steering_dropped.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN steering_dropped.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN steering_dropped.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN steering_dropped.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN steering_dropped.ts IS 'When the agent published the event.';

COMMENT ON COLUMN steering_dropped.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN steering_dropped.steering_ids IS 'The ``steering_id`` of each ``steering_enqueued`` dropped, in the order they were enqueued.';

CREATE TABLE IF NOT EXISTS turn_started (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL
);

COMMENT ON TABLE turn_started IS 'A turn has begun — the agent went from idle to busy. A pure lifecycle bracket.

Carries no message: a turn is the interval the agent is non-idle, not the span of one
message, and several messages can share it. The message that opened this turn is the
:class:`MessageAccepted` published just before it with the same ``turn_id``.';

COMMENT ON COLUMN turn_started.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN turn_started.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN turn_started.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN turn_started.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN turn_started.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN turn_started.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN turn_started.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN turn_started.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN turn_started.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN turn_started.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN turn_started.ts IS 'When the agent published the event.';

COMMENT ON COLUMN turn_started.exported_at IS 'When the exporter wrote the row.';

CREATE TABLE IF NOT EXISTS turn_end (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL
);

COMMENT ON TABLE turn_end IS 'A turn has fully completed and the agent is idle, awaiting the next message.

Closes the bracket opened by :class:`TurnStarted`. Published for EVERY turn, when its
LAST participant leaves — after that participant''s :class:`MessageHandlerEnd` or
:class:`MessageHandlerError` — so it is the agent''s true quiescence signal and the
single reliable point a consumer can disconnect on. The envelope''s ``turn_id`` /
``turn_number`` identify which turn ended; its ``message_id`` is ``None``, since the
turn belongs to no single message.';

COMMENT ON COLUMN turn_end.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN turn_end.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN turn_end.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN turn_end.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN turn_end.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN turn_end.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN turn_end.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN turn_end.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN turn_end.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN turn_end.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN turn_end.ts IS 'When the agent published the event.';

COMMENT ON COLUMN turn_end.exported_at IS 'When the exporter wrote the row.';

CREATE TABLE IF NOT EXISTS agent_closed (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    reason VARCHAR NOT NULL
);

COMMENT ON TABLE agent_closed IS 'The agent closed: it admits no more messages, and its workflow completes once
``@agent.teardown`` (if any) returns.

``AgentStatus.close_reason`` carries the same reason for a client that queries instead.';

COMMENT ON COLUMN agent_closed.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN agent_closed.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN agent_closed.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN agent_closed.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN agent_closed.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN agent_closed.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN agent_closed.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN agent_closed.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN agent_closed.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN agent_closed.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN agent_closed.ts IS 'When the agent published the event.';

COMMENT ON COLUMN agent_closed.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN agent_closed.reason IS 'Why the agent closed: REQUESTED for a ``close`` signal, IDLE_TIMEOUT_EXPIRED when ``close_after_idle`` ran out.';

CREATE TABLE IF NOT EXISTS model_interaction_started (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    model_interaction_id VARCHAR NOT NULL,
    model VARCHAR
);

COMMENT ON TABLE model_interaction_started IS 'One streaming model call has begun — opening a span of MODEL work.

The envelope''s ``turn_id`` / ``turn_number`` say which turn it belongs to; within a
turn there may be many.';

COMMENT ON COLUMN model_interaction_started.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN model_interaction_started.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN model_interaction_started.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN model_interaction_started.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN model_interaction_started.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN model_interaction_started.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN model_interaction_started.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN model_interaction_started.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN model_interaction_started.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN model_interaction_started.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN model_interaction_started.ts IS 'When the agent published the event.';

COMMENT ON COLUMN model_interaction_started.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN model_interaction_started.model_interaction_id IS 'Identifier for this model interaction.';

COMMENT ON COLUMN model_interaction_started.model IS 'The model the call was issued against (the requested id), when the producer knows it — None otherwise.';

CREATE TABLE IF NOT EXISTS model_interaction_ended (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    model_interaction_id VARCHAR NOT NULL,
    model VARCHAR,
    usage_input_tokens BIGINT,
    usage_output_tokens BIGINT,
    usage_thought_tokens BIGINT,
    usage_cached_tokens BIGINT,
    usage_tool_use_tokens BIGINT,
    usage_total_tokens BIGINT
);

COMMENT ON TABLE model_interaction_ended IS 'One streaming model call has ended, closing a MODEL_INTERACTION_STARTED.';

COMMENT ON COLUMN model_interaction_ended.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN model_interaction_ended.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN model_interaction_ended.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN model_interaction_ended.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN model_interaction_ended.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN model_interaction_ended.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN model_interaction_ended.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN model_interaction_ended.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN model_interaction_ended.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN model_interaction_ended.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN model_interaction_ended.ts IS 'When the agent published the event.';

COMMENT ON COLUMN model_interaction_ended.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN model_interaction_ended.model_interaction_id IS 'Identifier for this model interaction.';

COMMENT ON COLUMN model_interaction_ended.model IS 'The model the call was issued against (the same id as on the matching ModelInteractionStarted), or None if the producer didn''t report it.';

COMMENT ON COLUMN model_interaction_ended.usage_input_tokens IS 'Tokens in the prompt/input to the model, or None if unreported.';

COMMENT ON COLUMN model_interaction_ended.usage_output_tokens IS 'Tokens the model generated as output, or None if unreported.';

COMMENT ON COLUMN model_interaction_ended.usage_thought_tokens IS 'Tokens spent on the model''s reasoning/thinking, or None if unreported.';

COMMENT ON COLUMN model_interaction_ended.usage_cached_tokens IS 'Input tokens served from the provider''s prompt cache, or None if unreported.';

COMMENT ON COLUMN model_interaction_ended.usage_tool_use_tokens IS 'Tokens attributed to tool use, or None if unreported.';

COMMENT ON COLUMN model_interaction_ended.usage_total_tokens IS 'The provider''s own grand total when given (not necessarily the sum of the parts, since providers count cached/tool-use tokens differently), or None if unreported.';

CREATE TABLE IF NOT EXISTS model_interaction_cancellation_requested (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    model_interaction_id VARCHAR NOT NULL,
    reason VARCHAR NOT NULL
);

COMMENT ON TABLE model_interaction_cancellation_requested IS 'A request to cancel a model interaction, with its reason.';

COMMENT ON COLUMN model_interaction_cancellation_requested.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN model_interaction_cancellation_requested.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN model_interaction_cancellation_requested.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN model_interaction_cancellation_requested.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN model_interaction_cancellation_requested.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN model_interaction_cancellation_requested.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN model_interaction_cancellation_requested.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN model_interaction_cancellation_requested.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN model_interaction_cancellation_requested.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN model_interaction_cancellation_requested.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN model_interaction_cancellation_requested.ts IS 'When the agent published the event.';

COMMENT ON COLUMN model_interaction_cancellation_requested.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN model_interaction_cancellation_requested.model_interaction_id IS 'Identifier for this model interaction.';

COMMENT ON COLUMN model_interaction_cancellation_requested.reason IS 'The agent went down, and its retry may not make the same call.';

CREATE TABLE IF NOT EXISTS model_interaction_cancelled (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    model_interaction_id VARCHAR NOT NULL
);

COMMENT ON TABLE model_interaction_cancelled IS 'A model interaction was cancelled, closing a MODEL_INTERACTION_STARTED.';

COMMENT ON COLUMN model_interaction_cancelled.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN model_interaction_cancelled.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN model_interaction_cancelled.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN model_interaction_cancelled.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN model_interaction_cancelled.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN model_interaction_cancelled.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN model_interaction_cancelled.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN model_interaction_cancelled.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN model_interaction_cancelled.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN model_interaction_cancelled.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN model_interaction_cancelled.ts IS 'When the agent published the event.';

COMMENT ON COLUMN model_interaction_cancelled.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN model_interaction_cancelled.model_interaction_id IS 'Identifier for this model interaction.';

CREATE TABLE IF NOT EXISTS tool_requested (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    model_interaction_id VARCHAR NOT NULL,
    tool_id VARCHAR NOT NULL,
    tool_name VARCHAR NOT NULL,
    tool_input JSON NOT NULL
);

COMMENT ON TABLE tool_requested IS 'The model has requested a tool call that has not begun executing yet.

Precedes :class:`ToolStartEvent` in the tool lifecycle (requested → start →
end/error). Carries the same ``tool_id`` + ``tool_name`` as the eventual start,
so a UI can render the pending call and a future approval policy can evaluate it
before it runs.';

COMMENT ON COLUMN tool_requested.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN tool_requested.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN tool_requested.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN tool_requested.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN tool_requested.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN tool_requested.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN tool_requested.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN tool_requested.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN tool_requested.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN tool_requested.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN tool_requested.ts IS 'When the agent published the event.';

COMMENT ON COLUMN tool_requested.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN tool_requested.model_interaction_id IS 'Identifier for this model interaction.';

COMMENT ON COLUMN tool_requested.tool_id IS 'Stable correlation id chosen once when the call is requested and echoed by every later event of the SAME tool invocation (requested → start → progress → end/error).';

COMMENT ON COLUMN tool_requested.tool_name IS 'The name of the invoked tool. Cannot ALONE disambiguate two parallel calls to the same tool, hence the separate tool_id.';

COMMENT ON COLUMN tool_requested.tool_input IS 'The full arguments of the requested call, so a UI can render the pending call and a future approval policy can evaluate it before it runs.';

CREATE TABLE IF NOT EXISTS tool_approval_requested (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    tool_id VARCHAR NOT NULL,
    tool_name VARCHAR NOT NULL,
    tool_input JSON NOT NULL
);

COMMENT ON TABLE tool_approval_requested IS 'A gated tool call is awaiting a human approval decision.

Sits between :class:`ToolRequested` and :class:`ToolStartEvent`, sharing their
``tool_id`` + ``tool_name``.';

COMMENT ON COLUMN tool_approval_requested.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN tool_approval_requested.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN tool_approval_requested.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN tool_approval_requested.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN tool_approval_requested.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN tool_approval_requested.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN tool_approval_requested.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN tool_approval_requested.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN tool_approval_requested.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN tool_approval_requested.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN tool_approval_requested.ts IS 'When the agent published the event.';

COMMENT ON COLUMN tool_approval_requested.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN tool_approval_requested.tool_id IS 'Stable correlation id chosen once when the call is requested and echoed by every later event of the SAME tool invocation (requested → start → progress → end/error).';

COMMENT ON COLUMN tool_approval_requested.tool_name IS 'The name of the invoked tool. Cannot ALONE disambiguate two parallel calls to the same tool, hence the separate tool_id.';

COMMENT ON COLUMN tool_approval_requested.tool_input IS 'The model-facing arguments of the gated call (injected parameters are excluded — they are not the model''s choice) so an approver sees exactly what the model asked for.';

CREATE TABLE IF NOT EXISTS auto_approval_evaluation_started (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    tool_id VARCHAR NOT NULL,
    tool_name VARCHAR NOT NULL,
    evaluation_id VARCHAR NOT NULL,
    evaluator VARCHAR NOT NULL
);

COMMENT ON TABLE auto_approval_evaluation_started IS 'An automatic approval evaluator has begun judging a gated call.

Deliberately carries no judgment: it is published before the evaluator is invoked, so
there is nothing for it to carry. Its value is the opening of the bracket — see
:data:`AgentEventType.AUTO_APPROVAL_EVALUATION_STARTED`.';

COMMENT ON COLUMN auto_approval_evaluation_started.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN auto_approval_evaluation_started.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN auto_approval_evaluation_started.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN auto_approval_evaluation_started.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN auto_approval_evaluation_started.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN auto_approval_evaluation_started.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN auto_approval_evaluation_started.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN auto_approval_evaluation_started.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN auto_approval_evaluation_started.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN auto_approval_evaluation_started.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN auto_approval_evaluation_started.ts IS 'When the agent published the event.';

COMMENT ON COLUMN auto_approval_evaluation_started.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN auto_approval_evaluation_started.tool_id IS 'Stable correlation id chosen once when the call is requested and echoed by every later event of the SAME tool invocation (requested → start → progress → end/error).';

COMMENT ON COLUMN auto_approval_evaluation_started.tool_name IS 'The name of the invoked tool. Cannot ALONE disambiguate two parallel calls to the same tool, hence the separate tool_id.';

COMMENT ON COLUMN auto_approval_evaluation_started.evaluation_id IS 'Correlates this evaluation''s started event with its ended/error event. ``tool_id`` is NOT enough: an agent may chain several evaluators over one gated call (a cheap check, then an expensive one), and two evaluations of the same call would be indistinguishable without this.';

COMMENT ON COLUMN auto_approval_evaluation_started.evaluator IS 'What is doing the judging — ``jev_evaluator`` for the builtin AI approver, otherwise the evaluator callable''s qualified name. Read off the CALLABLE (its ``__auto_mode_evaluator__`` attribute) rather than off a returned decision, so the started event and the error event can both name it — neither has a decision to read it from.';

CREATE TABLE IF NOT EXISTS auto_approval_evaluation_ended (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    tool_id VARCHAR NOT NULL,
    tool_name VARCHAR NOT NULL,
    evaluation_id VARCHAR NOT NULL,
    evaluator VARCHAR NOT NULL,
    verdict VARCHAR NOT NULL,
    reason VARCHAR,
    details JSON NOT NULL
);

COMMENT ON TABLE auto_approval_evaluation_ended IS 'An automatic approval evaluator returned a verdict, closing its bracket.';

COMMENT ON COLUMN auto_approval_evaluation_ended.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN auto_approval_evaluation_ended.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN auto_approval_evaluation_ended.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN auto_approval_evaluation_ended.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN auto_approval_evaluation_ended.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN auto_approval_evaluation_ended.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN auto_approval_evaluation_ended.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN auto_approval_evaluation_ended.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN auto_approval_evaluation_ended.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN auto_approval_evaluation_ended.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN auto_approval_evaluation_ended.ts IS 'When the agent published the event.';

COMMENT ON COLUMN auto_approval_evaluation_ended.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN auto_approval_evaluation_ended.tool_id IS 'Stable correlation id chosen once when the call is requested and echoed by every later event of the SAME tool invocation (requested → start → progress → end/error).';

COMMENT ON COLUMN auto_approval_evaluation_ended.tool_name IS 'The name of the invoked tool. Cannot ALONE disambiguate two parallel calls to the same tool, hence the separate tool_id.';

COMMENT ON COLUMN auto_approval_evaluation_ended.evaluation_id IS 'Correlates this evaluation''s started event with its ended/error event. ``tool_id`` is NOT enough: an agent may chain several evaluators over one gated call (a cheap check, then an expensive one), and two evaluations of the same call would be indistinguishable without this.';

COMMENT ON COLUMN auto_approval_evaluation_ended.evaluator IS 'What is doing the judging — ``jev_evaluator`` for the builtin AI approver, otherwise the evaluator callable''s qualified name. Read off the CALLABLE (its ``__auto_mode_evaluator__`` attribute) rather than off a returned decision, so the started event and the error event can both name it — neither has a decision to read it from.';

COMMENT ON COLUMN auto_approval_evaluation_ended.verdict IS 'What the evaluator SAID — approve, deny, or escalate to a human. This is the evaluator''s answer, not necessarily the call''s outcome: see ``applied``.';

COMMENT ON COLUMN auto_approval_evaluation_ended.reason IS 'The evaluator''s one-line summary. On an approve or deny this is also the reason published on the resulting ToolApprovalResolved (and, on a deny, the error the model receives); on an escalate this event is the ONLY place it appears, because an escalate resolves nothing.';

COMMENT ON COLUMN auto_approval_evaluation_ended.details IS 'The evaluator''s own structured reasoning, free-form by design so an evaluator can record whatever makes its decision reviewable. The builtin Jev approver records the model id and request id, the verdict''s confidence and full probability distribution, the irreversibility judgment, token usage, and the thresholds applied — the thresholds being what lets a stored decision be replayed against different ones without re-running inference. Empty when the evaluator recorded none.';

CREATE TABLE IF NOT EXISTS auto_approval_evaluation_error (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    tool_id VARCHAR NOT NULL,
    tool_name VARCHAR NOT NULL,
    evaluation_id VARCHAR NOT NULL,
    evaluator VARCHAR NOT NULL,
    message VARCHAR NOT NULL
);

COMMENT ON TABLE auto_approval_evaluation_error IS 'An automatic approval evaluator raised instead of returning a verdict.';

COMMENT ON COLUMN auto_approval_evaluation_error.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN auto_approval_evaluation_error.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN auto_approval_evaluation_error.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN auto_approval_evaluation_error.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN auto_approval_evaluation_error.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN auto_approval_evaluation_error.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN auto_approval_evaluation_error.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN auto_approval_evaluation_error.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN auto_approval_evaluation_error.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN auto_approval_evaluation_error.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN auto_approval_evaluation_error.ts IS 'When the agent published the event.';

COMMENT ON COLUMN auto_approval_evaluation_error.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN auto_approval_evaluation_error.tool_id IS 'Stable correlation id chosen once when the call is requested and echoed by every later event of the SAME tool invocation (requested → start → progress → end/error).';

COMMENT ON COLUMN auto_approval_evaluation_error.tool_name IS 'The name of the invoked tool. Cannot ALONE disambiguate two parallel calls to the same tool, hence the separate tool_id.';

COMMENT ON COLUMN auto_approval_evaluation_error.evaluation_id IS 'Correlates this evaluation''s started event with its ended/error event. ``tool_id`` is NOT enough: an agent may chain several evaluators over one gated call (a cheap check, then an expensive one), and two evaluations of the same call would be indistinguishable without this.';

COMMENT ON COLUMN auto_approval_evaluation_error.evaluator IS 'What is doing the judging — ``jev_evaluator`` for the builtin AI approver, otherwise the evaluator callable''s qualified name. Read off the CALLABLE (its ``__auto_mode_evaluator__`` attribute) rather than off a returned decision, so the started event and the error event can both name it — neither has a decision to read it from.';

COMMENT ON COLUMN auto_approval_evaluation_error.message IS 'The failure, as text. Agent Kit substitutes an escalate, so the call falls through to the human gate rather than being approved or failing the turn.';

CREATE TABLE IF NOT EXISTS auto_approval_evaluation_cancellation_requested (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    tool_id VARCHAR NOT NULL,
    tool_name VARCHAR NOT NULL,
    evaluation_id VARCHAR NOT NULL,
    evaluator VARCHAR NOT NULL,
    reason VARCHAR NOT NULL
);

COMMENT ON TABLE auto_approval_evaluation_cancellation_requested IS 'A request to cancel an automatic approval evaluation, with its reason.';

COMMENT ON COLUMN auto_approval_evaluation_cancellation_requested.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN auto_approval_evaluation_cancellation_requested.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN auto_approval_evaluation_cancellation_requested.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN auto_approval_evaluation_cancellation_requested.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN auto_approval_evaluation_cancellation_requested.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN auto_approval_evaluation_cancellation_requested.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN auto_approval_evaluation_cancellation_requested.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN auto_approval_evaluation_cancellation_requested.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN auto_approval_evaluation_cancellation_requested.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN auto_approval_evaluation_cancellation_requested.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN auto_approval_evaluation_cancellation_requested.ts IS 'When the agent published the event.';

COMMENT ON COLUMN auto_approval_evaluation_cancellation_requested.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN auto_approval_evaluation_cancellation_requested.tool_id IS 'Stable correlation id chosen once when the call is requested and echoed by every later event of the SAME tool invocation (requested → start → progress → end/error).';

COMMENT ON COLUMN auto_approval_evaluation_cancellation_requested.tool_name IS 'The name of the invoked tool. Cannot ALONE disambiguate two parallel calls to the same tool, hence the separate tool_id.';

COMMENT ON COLUMN auto_approval_evaluation_cancellation_requested.evaluation_id IS 'Correlates this evaluation''s started event with its ended/error event. ``tool_id`` is NOT enough: an agent may chain several evaluators over one gated call (a cheap check, then an expensive one), and two evaluations of the same call would be indistinguishable without this.';

COMMENT ON COLUMN auto_approval_evaluation_cancellation_requested.evaluator IS 'What is doing the judging — ``jev_evaluator`` for the builtin AI approver, otherwise the evaluator callable''s qualified name. Read off the CALLABLE (its ``__auto_mode_evaluator__`` attribute) rather than off a returned decision, so the started event and the error event can both name it — neither has a decision to read it from.';

COMMENT ON COLUMN auto_approval_evaluation_cancellation_requested.reason IS 'Someone else settled the gate first.';

CREATE TABLE IF NOT EXISTS auto_approval_evaluation_cancelled (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    tool_id VARCHAR NOT NULL,
    tool_name VARCHAR NOT NULL,
    evaluation_id VARCHAR NOT NULL,
    evaluator VARCHAR NOT NULL,
    verdict VARCHAR
);

COMMENT ON TABLE auto_approval_evaluation_cancelled IS 'An automatic approval evaluator was cancelled, closing its bracket.';

COMMENT ON COLUMN auto_approval_evaluation_cancelled.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN auto_approval_evaluation_cancelled.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN auto_approval_evaluation_cancelled.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN auto_approval_evaluation_cancelled.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN auto_approval_evaluation_cancelled.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN auto_approval_evaluation_cancelled.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN auto_approval_evaluation_cancelled.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN auto_approval_evaluation_cancelled.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN auto_approval_evaluation_cancelled.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN auto_approval_evaluation_cancelled.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN auto_approval_evaluation_cancelled.ts IS 'When the agent published the event.';

COMMENT ON COLUMN auto_approval_evaluation_cancelled.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN auto_approval_evaluation_cancelled.tool_id IS 'Stable correlation id chosen once when the call is requested and echoed by every later event of the SAME tool invocation (requested → start → progress → end/error).';

COMMENT ON COLUMN auto_approval_evaluation_cancelled.tool_name IS 'The name of the invoked tool. Cannot ALONE disambiguate two parallel calls to the same tool, hence the separate tool_id.';

COMMENT ON COLUMN auto_approval_evaluation_cancelled.evaluation_id IS 'Correlates this evaluation''s started event with its ended/error event. ``tool_id`` is NOT enough: an agent may chain several evaluators over one gated call (a cheap check, then an expensive one), and two evaluations of the same call would be indistinguishable without this.';

COMMENT ON COLUMN auto_approval_evaluation_cancelled.evaluator IS 'What is doing the judging — ``jev_evaluator`` for the builtin AI approver, otherwise the evaluator callable''s qualified name. Read off the CALLABLE (its ``__auto_mode_evaluator__`` attribute) rather than off a returned decision, so the started event and the error event can both name it — neither has a decision to read it from.';

COMMENT ON COLUMN auto_approval_evaluation_cancelled.verdict IS 'What the evaluator had concluded before it was cancelled, in the narrow race where its answer arrived in the same workflow activation as the decision that beat it. Never acted on. Normally None: a cancelled evaluator rarely reaches a verdict.';

CREATE TABLE IF NOT EXISTS tool_approval_resolved (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    tool_id VARCHAR NOT NULL,
    tool_name VARCHAR NOT NULL,
    approved BOOLEAN NOT NULL,
    reason VARCHAR,
    remember BOOLEAN NOT NULL
);

COMMENT ON TABLE tool_approval_resolved IS 'A pending tool approval was resolved — approved or denied.';

COMMENT ON COLUMN tool_approval_resolved.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN tool_approval_resolved.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN tool_approval_resolved.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN tool_approval_resolved.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN tool_approval_resolved.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN tool_approval_resolved.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN tool_approval_resolved.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN tool_approval_resolved.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN tool_approval_resolved.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN tool_approval_resolved.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN tool_approval_resolved.ts IS 'When the agent published the event.';

COMMENT ON COLUMN tool_approval_resolved.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN tool_approval_resolved.tool_id IS 'Stable correlation id chosen once when the call is requested and echoed by every later event of the SAME tool invocation (requested → start → progress → end/error).';

COMMENT ON COLUMN tool_approval_resolved.tool_name IS 'The name of the invoked tool. Cannot ALONE disambiguate two parallel calls to the same tool, hence the separate tool_id.';

COMMENT ON COLUMN tool_approval_resolved.approved IS 'True if the call is approved (it will now execute), False if denied (it ends here without ever executing and the model receives an error result).';

COMMENT ON COLUMN tool_approval_resolved.reason IS 'An optional human-supplied note, also set to the auto-denial reason when the agent closes while the approval is still pending.';

COMMENT ON COLUMN tool_approval_resolved.remember IS 'Whether THIS decision asked to be remembered — i.e. an ''approve, and stop asking me about this tool'' decision that allow-lists the tool on the live ToolApprovalPolicy. False for a one-off decision and for a call swept up by a policy change (e.g. the cascade that auto-approves other pending calls of a now-allow-listed tool, whose reason is the auto-approval note).';

CREATE TABLE IF NOT EXISTS tool_approval_request_cancelled (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    tool_id VARCHAR NOT NULL,
    tool_name VARCHAR NOT NULL
);

COMMENT ON TABLE tool_approval_request_cancelled IS 'A pending tool approval was cancelled before anyone resolved it.';

COMMENT ON COLUMN tool_approval_request_cancelled.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN tool_approval_request_cancelled.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN tool_approval_request_cancelled.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN tool_approval_request_cancelled.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN tool_approval_request_cancelled.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN tool_approval_request_cancelled.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN tool_approval_request_cancelled.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN tool_approval_request_cancelled.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN tool_approval_request_cancelled.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN tool_approval_request_cancelled.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN tool_approval_request_cancelled.ts IS 'When the agent published the event.';

COMMENT ON COLUMN tool_approval_request_cancelled.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN tool_approval_request_cancelled.tool_id IS 'Stable correlation id chosen once when the call is requested and echoed by every later event of the SAME tool invocation (requested → start → progress → end/error).';

COMMENT ON COLUMN tool_approval_request_cancelled.tool_name IS 'The name of the invoked tool. Cannot ALONE disambiguate two parallel calls to the same tool, hence the separate tool_id.';

CREATE TABLE IF NOT EXISTS tool_start (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    tool_id VARCHAR NOT NULL,
    tool_name VARCHAR NOT NULL,
    tool_input JSON NOT NULL
);

COMMENT ON TABLE tool_start IS 'A tool invocation has begun executing.';

COMMENT ON COLUMN tool_start.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN tool_start.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN tool_start.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN tool_start.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN tool_start.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN tool_start.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN tool_start.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN tool_start.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN tool_start.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN tool_start.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN tool_start.ts IS 'When the agent published the event.';

COMMENT ON COLUMN tool_start.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN tool_start.tool_id IS 'Stable correlation id chosen once when the call is requested and echoed by every later event of the SAME tool invocation (requested → start → progress → end/error).';

COMMENT ON COLUMN tool_start.tool_name IS 'The name of the invoked tool. Cannot ALONE disambiguate two parallel calls to the same tool, hence the separate tool_id.';

COMMENT ON COLUMN tool_start.tool_input IS 'The full arguments the tool began executing with.';

CREATE TABLE IF NOT EXISTS tool_end (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    tool_id VARCHAR NOT NULL,
    tool_name VARCHAR NOT NULL,
    tool_output JSON
);

COMMENT ON TABLE tool_end IS 'A tool invocation has completed.';

COMMENT ON COLUMN tool_end.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN tool_end.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN tool_end.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN tool_end.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN tool_end.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN tool_end.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN tool_end.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN tool_end.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN tool_end.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN tool_end.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN tool_end.ts IS 'When the agent published the event.';

COMMENT ON COLUMN tool_end.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN tool_end.tool_id IS 'Stable correlation id chosen once when the call is requested and echoed by every later event of the SAME tool invocation (requested → start → progress → end/error).';

COMMENT ON COLUMN tool_end.tool_name IS 'The name of the invoked tool. Cannot ALONE disambiguate two parallel calls to the same tool, hence the separate tool_id.';

COMMENT ON COLUMN tool_end.tool_output IS 'The tool''s final, single result, as JSON: the value as the worker''s data converter encodes it. A string result is a JSON string; a tool with no result gives null.';

CREATE TABLE IF NOT EXISTS tool_progress_delta (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    tool_id VARCHAR NOT NULL,
    tool_name VARCHAR NOT NULL,
    progress_delta VARCHAR NOT NULL
);

COMMENT ON TABLE tool_progress_delta IS 'An intermediate progress chunk emitted by a tool mid-execution.

Distinct from :class:`ToolEndEvent`''s final payload: this is for tools doing
genuine multi-step work (e.g. a custom tool that connects to a service,
issues several requests, then returns) that want to report progress as they
go. Whether a tool streams these is a property of the tool''s semantics, not
of how a transport happens to chunk its output. No tool emits this yet; see
the producer note in ``google_genai_plugin/_interactions_activity.py``.';

COMMENT ON COLUMN tool_progress_delta.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN tool_progress_delta.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN tool_progress_delta.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN tool_progress_delta.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN tool_progress_delta.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN tool_progress_delta.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN tool_progress_delta.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN tool_progress_delta.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN tool_progress_delta.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN tool_progress_delta.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN tool_progress_delta.ts IS 'When the agent published the event.';

COMMENT ON COLUMN tool_progress_delta.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN tool_progress_delta.tool_id IS 'Stable correlation id chosen once when the call is requested and echoed by every later event of the SAME tool invocation (requested → start → progress → end/error).';

COMMENT ON COLUMN tool_progress_delta.tool_name IS 'The name of the invoked tool. Cannot ALONE disambiguate two parallel calls to the same tool, hence the separate tool_id.';

COMMENT ON COLUMN tool_progress_delta.progress_delta IS 'One intermediate progress chunk emitted mid-execution, before the terminal TOOL_END payload.';

CREATE TABLE IF NOT EXISTS tool_error (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    tool_id VARCHAR NOT NULL,
    tool_name VARCHAR NOT NULL,
    message VARCHAR NOT NULL
);

COMMENT ON TABLE tool_error IS 'A tool invocation has failed.

Terminal for that specific tool call — the UI can resolve the card out of its
"running" state. The turn itself may continue if the caller (e.g. Gemini AFC)
decides to retry or surface the failure back to the model.';

COMMENT ON COLUMN tool_error.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN tool_error.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN tool_error.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN tool_error.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN tool_error.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN tool_error.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN tool_error.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN tool_error.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN tool_error.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN tool_error.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN tool_error.ts IS 'When the agent published the event.';

COMMENT ON COLUMN tool_error.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN tool_error.tool_id IS 'Stable correlation id chosen once when the call is requested and echoed by every later event of the SAME tool invocation (requested → start → progress → end/error).';

COMMENT ON COLUMN tool_error.tool_name IS 'The name of the invoked tool. Cannot ALONE disambiguate two parallel calls to the same tool, hence the separate tool_id.';

COMMENT ON COLUMN tool_error.message IS 'A description of why the tool invocation failed.';

CREATE TABLE IF NOT EXISTS tool_cancellation_requested (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    tool_id VARCHAR NOT NULL,
    tool_name VARCHAR NOT NULL,
    reason VARCHAR NOT NULL
);

COMMENT ON TABLE tool_cancellation_requested IS 'A request to cancel a tool call, running or awaiting approval, with its reason.';

COMMENT ON COLUMN tool_cancellation_requested.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN tool_cancellation_requested.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN tool_cancellation_requested.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN tool_cancellation_requested.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN tool_cancellation_requested.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN tool_cancellation_requested.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN tool_cancellation_requested.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN tool_cancellation_requested.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN tool_cancellation_requested.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN tool_cancellation_requested.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN tool_cancellation_requested.ts IS 'When the agent published the event.';

COMMENT ON COLUMN tool_cancellation_requested.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN tool_cancellation_requested.tool_id IS 'Stable correlation id chosen once when the call is requested and echoed by every later event of the SAME tool invocation (requested → start → progress → end/error).';

COMMENT ON COLUMN tool_cancellation_requested.tool_name IS 'The name of the invoked tool. Cannot ALONE disambiguate two parallel calls to the same tool, hence the separate tool_id.';

COMMENT ON COLUMN tool_cancellation_requested.reason IS 'The agent went down, and its retry may not make the same call.';

CREATE TABLE IF NOT EXISTS tool_cancelled (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    tool_id VARCHAR NOT NULL,
    tool_name VARCHAR NOT NULL
);

COMMENT ON TABLE tool_cancelled IS 'A tool invocation was cancelled before it finished.';

COMMENT ON COLUMN tool_cancelled.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN tool_cancelled.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN tool_cancelled.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN tool_cancelled.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN tool_cancelled.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN tool_cancelled.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN tool_cancelled.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN tool_cancelled.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN tool_cancelled.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN tool_cancelled.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN tool_cancelled.ts IS 'When the agent published the event.';

COMMENT ON COLUMN tool_cancelled.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN tool_cancelled.tool_id IS 'Stable correlation id chosen once when the call is requested and echoed by every later event of the SAME tool invocation (requested → start → progress → end/error).';

COMMENT ON COLUMN tool_cancelled.tool_name IS 'The name of the invoked tool. Cannot ALONE disambiguate two parallel calls to the same tool, hence the separate tool_id.';

CREATE TABLE IF NOT EXISTS callback_requested (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    tool_id VARCHAR NOT NULL,
    tool_name VARCHAR NOT NULL,
    tool_input JSON NOT NULL,
    output_schema JSON NOT NULL
);

COMMENT ON TABLE callback_requested IS 'A callback tool call is awaiting a result from an external client.

Sits between :class:`ToolStartEvent` and :class:`ToolEndEvent` for the same call, sharing
their ``tool_id`` + ``tool_name``. The tool has no worker-side body: an attached client
fulfills it on its own machine and returns the result via a ``provide_callback_result``
update keyed on ``tool_id``.';

COMMENT ON COLUMN callback_requested.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN callback_requested.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN callback_requested.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN callback_requested.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN callback_requested.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN callback_requested.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN callback_requested.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN callback_requested.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN callback_requested.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN callback_requested.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN callback_requested.ts IS 'When the agent published the event.';

COMMENT ON COLUMN callback_requested.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN callback_requested.tool_id IS 'Stable correlation id chosen once when the call is requested and echoed by every later event of the SAME tool invocation (requested → start → progress → end/error).';

COMMENT ON COLUMN callback_requested.tool_name IS 'The name of the invoked tool. Cannot ALONE disambiguate two parallel calls to the same tool, hence the separate tool_id.';

COMMENT ON COLUMN callback_requested.tool_input IS 'The model-facing arguments of the callback call (injected parameters excluded), so the fulfilling client sees exactly what the model asked for.';

COMMENT ON COLUMN callback_requested.output_schema IS 'JSON schema of the result the client must return — derived from the callback tool''s declared output type. The client''s result is validated against this before it resolves the call.';

CREATE TABLE IF NOT EXISTS callback_resolved (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    tool_id VARCHAR NOT NULL,
    tool_name VARCHAR NOT NULL,
    outcome VARCHAR NOT NULL,
    error VARCHAR
);

COMMENT ON TABLE callback_resolved IS 'A pending callback tool call was resolved — result returned, error, or timeout.';

COMMENT ON COLUMN callback_resolved.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN callback_resolved.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN callback_resolved.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN callback_resolved.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN callback_resolved.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN callback_resolved.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN callback_resolved.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN callback_resolved.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN callback_resolved.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN callback_resolved.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN callback_resolved.ts IS 'When the agent published the event.';

COMMENT ON COLUMN callback_resolved.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN callback_resolved.tool_id IS 'Stable correlation id chosen once when the call is requested and echoed by every later event of the SAME tool invocation (requested → start → progress → end/error).';

COMMENT ON COLUMN callback_resolved.tool_name IS 'The name of the invoked tool. Cannot ALONE disambiguate two parallel calls to the same tool, hence the separate tool_id.';

COMMENT ON COLUMN callback_resolved.outcome IS '''ok'' if the client returned a result (validated against the tool''s output type) — TOOL_END follows; ''error'' if the client reported a failure fulfilling the call; ''timeout'' if the wait elapsed (or the agent closed) before any result arrived. On ''error''/''timeout'' the call fails and TOOL_ERROR follows.';

COMMENT ON COLUMN callback_resolved.error IS 'The client-reported failure message (''error''), the timeout/close note (''timeout''), or None on ''ok''.';

CREATE TABLE IF NOT EXISTS subagent_started (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    subagent_id VARCHAR NOT NULL,
    agent_key VARCHAR NOT NULL,
    subagent_workflow_id VARCHAR NOT NULL
);

COMMENT ON TABLE subagent_started IS 'This agent started a subagent (a child agent it drives).';

COMMENT ON COLUMN subagent_started.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN subagent_started.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN subagent_started.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN subagent_started.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN subagent_started.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN subagent_started.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN subagent_started.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN subagent_started.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN subagent_started.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN subagent_started.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN subagent_started.ts IS 'When the agent published the event.';

COMMENT ON COLUMN subagent_started.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN subagent_started.subagent_id IS 'The short id of the SUBAGENT this event is about — the id the parent references it by AND the ``agent_id`` the subagent stamps on its own events (the parent pushes it down as the child''s id). Distinct from the enclosing envelope''s ``agent_id``, which is THIS (the parent) agent.';

COMMENT ON COLUMN subagent_started.agent_key IS 'Which wired agent type this subagent is.';

COMMENT ON COLUMN subagent_started.subagent_workflow_id IS 'The subagent''s real child workflow id — what a consumer uses to dynamically mount the subagent''s OWN event stream for a consolidated view (subagent streams are never mirrored onto this one).';

CREATE TABLE IF NOT EXISTS subagent_stopped (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    subagent_id VARCHAR NOT NULL,
    agent_key VARCHAR NOT NULL,
    subagent_workflow_id VARCHAR NOT NULL
);

COMMENT ON TABLE subagent_stopped IS 'This agent stopped a subagent it was driving (signalled ``close`` + dropped it), or
dropped one that something else had closed or ended.';

COMMENT ON COLUMN subagent_stopped.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN subagent_stopped.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN subagent_stopped.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN subagent_stopped.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN subagent_stopped.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN subagent_stopped.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN subagent_stopped.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN subagent_stopped.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN subagent_stopped.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN subagent_stopped.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN subagent_stopped.ts IS 'When the agent published the event.';

COMMENT ON COLUMN subagent_stopped.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN subagent_stopped.subagent_id IS 'The short id of the stopped SUBAGENT (matches the prior SubagentStarted). Distinct from the envelope''s ``agent_id`` (this parent agent).';

COMMENT ON COLUMN subagent_stopped.agent_key IS 'Which wired agent type the stopped subagent was.';

COMMENT ON COLUMN subagent_stopped.subagent_workflow_id IS 'The stopped subagent''s real child workflow id — what a consumer uses to unmount the subagent''s event stream (matches the prior SubagentStarted).';

CREATE TABLE IF NOT EXISTS subagent_message_sent (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    subagent_id VARCHAR NOT NULL,
    agent_key VARCHAR NOT NULL,
    subagent_workflow_id VARCHAR NOT NULL,
    handler VARCHAR NOT NULL,
    subagent_turn BIGINT NOT NULL,
    from_offset BIGINT NOT NULL
);

COMMENT ON TABLE subagent_message_sent IS 'This agent dispatched one message (a turn) to a subagent it is driving.';

COMMENT ON COLUMN subagent_message_sent.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN subagent_message_sent.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN subagent_message_sent.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN subagent_message_sent.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN subagent_message_sent.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN subagent_message_sent.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN subagent_message_sent.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN subagent_message_sent.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN subagent_message_sent.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN subagent_message_sent.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN subagent_message_sent.ts IS 'When the agent published the event.';

COMMENT ON COLUMN subagent_message_sent.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN subagent_message_sent.subagent_id IS 'The short id of the SUBAGENT being messaged (matches its SubagentStarted, and the ``agent_id`` on that subagent''s own events). Distinct from the envelope''s ``agent_id`` (this parent agent).';

COMMENT ON COLUMN subagent_message_sent.agent_key IS 'Which wired agent type the messaged subagent is.';

COMMENT ON COLUMN subagent_message_sent.subagent_workflow_id IS 'The messaged subagent''s real child workflow id — what a consumer uses to correlate this dispatch with the matching turn on the subagent''s OWN event stream (mounted via SubagentStarted; subagent streams are never mirrored onto this one).';

COMMENT ON COLUMN subagent_message_sent.handler IS 'The ``@agent.accepts`` handler this message is addressed to on the subagent (the send_agent_message envelope ''type'' — which of the subagent''s accepted messages it is).';

COMMENT ON COLUMN subagent_message_sent.subagent_turn IS 'The turn number ON THE SUBAGENT that this dispatch starts — distinct from the enclosing AgentEvent''s `turn_number`, which is THIS agent''s (the parent''s) turn. Several dispatches in one parent turn share that envelope turn_number but get distinct subagent_turn values; pairs with the turn_number on the subagent''s OWN stream events.';

COMMENT ON COLUMN subagent_message_sent.from_offset IS 'The offset in the SUBAGENT''s OWN stream at which this turn''s events begin (the child stream position the parent resumes consumption from for this turn). A client merging the parent + subagent streams positions the child cursor here the first time it mounts the child — so a merge that starts mid-session (resuming at a parent turn that is not the child''s first) skips the child''s pre-resume history, whose own message_sent markers are not on the merged stream and could otherwise never be ordered. Unrelated address space from the parent stream''s offsets.';

CREATE TABLE IF NOT EXISTS subagent_reply_received (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    subagent_id VARCHAR NOT NULL,
    agent_key VARCHAR NOT NULL,
    subagent_workflow_id VARCHAR NOT NULL,
    handler VARCHAR NOT NULL,
    subagent_turn BIGINT NOT NULL,
    outcome VARCHAR NOT NULL
);

COMMENT ON TABLE subagent_reply_received IS 'This agent received a subagent''s reply for one turn it dispatched.

The CLOSE marker of the ``[subagent_message_sent … subagent_reply_received]`` bracket
(mirrors :class:`SubagentMessageSent`''s correlation fields), published in-workflow by the
parent''s ``run_subagent_turn`` once the activity returns and the agent (workflow) actually
holds the reply — for EVERY accepted child turn (``outcome`` distinguishes success from an
accepted-but-errored turn, which still emitted its own ``turn_end``), but never for a
pre-acceptance rejection. Carries no reply payload (that rides the child''s own
``message_handler_end`` event + the send-tool''s ``tool_end``); it is a thin
close/correlation signal a stream-merge uses to order a subagent''s whole turn ahead of
the parent observing its reply.';

COMMENT ON COLUMN subagent_reply_received.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN subagent_reply_received.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN subagent_reply_received.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN subagent_reply_received.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN subagent_reply_received.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN subagent_reply_received.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN subagent_reply_received.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN subagent_reply_received.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN subagent_reply_received.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN subagent_reply_received.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN subagent_reply_received.ts IS 'When the agent published the event.';

COMMENT ON COLUMN subagent_reply_received.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN subagent_reply_received.subagent_id IS 'The short id of the SUBAGENT that replied (matches its SubagentMessageSent, and the ``agent_id`` on that subagent''s own events). Distinct from the envelope''s ``agent_id`` (this parent agent).';

COMMENT ON COLUMN subagent_reply_received.agent_key IS 'Which wired agent type the replying subagent is.';

COMMENT ON COLUMN subagent_reply_received.subagent_workflow_id IS 'The replying subagent''s real child workflow id (matches the opening SubagentMessageSent) — the close-gate key a stream-merge correlates against.';

COMMENT ON COLUMN subagent_reply_received.handler IS 'The handler this reply answers (the same send_agent_message envelope ''type'' as the opening SubagentMessageSent).';

COMMENT ON COLUMN subagent_reply_received.subagent_turn IS 'The turn number ON THE SUBAGENT this reply closes — pairs with the opening SubagentMessageSent''s subagent_turn, NOT the enclosing envelope''s (parent''s) turn_number.';

COMMENT ON COLUMN subagent_reply_received.outcome IS '''ok'' if the child turn produced a reply; ''error'' if it was accepted but then errored / produced no reply (it still emitted its own turn_end, so the bracket closes either way). Never published for a pre-acceptance rejection.';

CREATE TABLE IF NOT EXISTS subagent_stream_unavailable (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    subagent_id VARCHAR NOT NULL,
    subagent_workflow_id VARCHAR NOT NULL,
    reason VARCHAR NOT NULL
);

COMMENT ON TABLE subagent_stream_unavailable IS 'The stream merge gave up obtaining a subagent''s events; its DETAIL is degraded (non-fatal).

SYNTHESIZED CLIENT-SIDE by the merge (never workflow-published) and injected into the merged
logical stream when a mounted subagent stream is unreadable/stalled. The merge stamps the
enclosing :class:`AgentEvent`''s ``agent_id`` with this same ``subagent_id`` — so a UI that
groups events by ``agent_id`` routes this straight to the affected subagent''s view, and a
root-only consumer (which filters to the root ``agent_id``) ignores it. The parent stream is
unaffected; only the subagent''s own turn detail is missing. No retry — a fresh attach recovers.';

COMMENT ON COLUMN subagent_stream_unavailable.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN subagent_stream_unavailable.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN subagent_stream_unavailable.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN subagent_stream_unavailable.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN subagent_stream_unavailable.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN subagent_stream_unavailable.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN subagent_stream_unavailable.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN subagent_stream_unavailable.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN subagent_stream_unavailable.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN subagent_stream_unavailable.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN subagent_stream_unavailable.ts IS 'When the agent published the event.';

COMMENT ON COLUMN subagent_stream_unavailable.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN subagent_stream_unavailable.subagent_id IS 'The short id of the subagent whose events couldn''t be obtained (matches the ``subagent_id`` on the parent''s SubagentStarted/SubagentMessageSent, and the ``agent_id`` that subagent stamps on its own events).';

COMMENT ON COLUMN subagent_stream_unavailable.subagent_workflow_id IS 'The subagent''s real child workflow id (the stream the merge couldn''t read).';

COMMENT ON COLUMN subagent_stream_unavailable.reason IS 'A short, human-facing note on why the subagent''s events were unavailable (e.g. the child workflow has completed and its stream isn''t yet replayable).';

CREATE TABLE IF NOT EXISTS reply_delta (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    model_interaction_id VARCHAR NOT NULL,
    text VARCHAR NOT NULL
);

COMMENT ON TABLE reply_delta IS 'An incremental text chunk of the agent''s reply.';

COMMENT ON COLUMN reply_delta.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN reply_delta.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN reply_delta.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN reply_delta.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN reply_delta.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN reply_delta.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN reply_delta.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN reply_delta.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN reply_delta.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN reply_delta.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN reply_delta.ts IS 'When the agent published the event.';

COMMENT ON COLUMN reply_delta.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN reply_delta.model_interaction_id IS 'Identifier for this model interaction.';

COMMENT ON COLUMN reply_delta.text IS 'One incremental text chunk (word/token) of the agent''s reply.';

CREATE TABLE IF NOT EXISTS thought_summary (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    model_interaction_id VARCHAR NOT NULL,
    delta JSON NOT NULL
);

COMMENT ON TABLE thought_summary IS 'A streamed thought-summary chunk from the model.';

COMMENT ON COLUMN thought_summary.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN thought_summary.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN thought_summary.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN thought_summary.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN thought_summary.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN thought_summary.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN thought_summary.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN thought_summary.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN thought_summary.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN thought_summary.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN thought_summary.ts IS 'When the agent published the event.';

COMMENT ON COLUMN thought_summary.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN thought_summary.model_interaction_id IS 'Identifier for this model interaction.';

COMMENT ON COLUMN thought_summary.delta IS 'The raw ``DeltaThoughtSummary`` payload dumped to a dict.';

CREATE TABLE IF NOT EXISTS text_annotation (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    model_interaction_id VARCHAR NOT NULL,
    delta JSON NOT NULL
);

COMMENT ON TABLE text_annotation IS 'A streamed annotation/citation delta interleaved with reply text.';

COMMENT ON COLUMN text_annotation.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN text_annotation.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN text_annotation.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN text_annotation.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN text_annotation.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN text_annotation.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN text_annotation.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN text_annotation.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN text_annotation.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN text_annotation.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN text_annotation.ts IS 'When the agent published the event.';

COMMENT ON COLUMN text_annotation.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN text_annotation.model_interaction_id IS 'Identifier for this model interaction.';

COMMENT ON COLUMN text_annotation.delta IS 'The raw ``DeltaTextAnnotationDelta`` payload dumped to a dict so consumers can position citations next to the surrounding ``ReplyDelta`` chunks.';

CREATE TABLE IF NOT EXISTS state_snapshot (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    state_id VARCHAR NOT NULL,
    version BIGINT NOT NULL,
    value JSON NOT NULL
);

COMMENT ON TABLE state_snapshot IS 'The full value of one piece of observable agent state.

Published when the author registers the state, and again on nothing else — the
``version`` here is the base every subsequent :class:`AgentStatePatch` for the
same ``state_id`` builds on.';

COMMENT ON COLUMN state_snapshot.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN state_snapshot.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN state_snapshot.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN state_snapshot.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN state_snapshot.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN state_snapshot.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN state_snapshot.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN state_snapshot.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN state_snapshot.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN state_snapshot.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN state_snapshot.ts IS 'When the agent published the event.';

COMMENT ON COLUMN state_snapshot.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN state_snapshot.state_id IS 'The name the workflow author registered this state under. Unique per agent; a consumer keys its local copy by it.';

COMMENT ON COLUMN state_snapshot.version IS 'The state''s version at the moment of the snapshot. Patches carry strictly increasing versions from here.';

COMMENT ON COLUMN state_snapshot.value IS 'The whole state, as ``model_dump(mode=''json'')`` — the same serialization the patch ops'' values use, so pointers line up.';

CREATE TABLE IF NOT EXISTS state_patch (
    namespace VARCHAR NOT NULL,
    workflow_id VARCHAR NOT NULL,
    first_execution_run_id VARCHAR NOT NULL,
    seq BIGINT NOT NULL,
    position BIGINT NOT NULL,
    agent_id VARCHAR NOT NULL,
    agent_type VARCHAR NOT NULL,
    turn_id VARCHAR,
    turn_number INTEGER,
    message_id VARCHAR,
    ts TIMESTAMPTZ NOT NULL,
    exported_at TIMESTAMPTZ NOT NULL,
    state_id VARCHAR NOT NULL,
    version BIGINT NOT NULL,
    ops JSON NOT NULL
);

COMMENT ON TABLE state_patch IS 'What one committed ``mutate()`` block changed, as RFC 6902 ops.

Agent Kit derives these; nothing in the author''s workflow code builds or sees
them. Ops are applied in order, and a version is produced only by a block that
actually touched something — a no-op ``mutate()`` publishes nothing at all.';

COMMENT ON COLUMN state_patch.namespace IS 'The Temporal namespace of the agent''s workflow.';

COMMENT ON COLUMN state_patch.workflow_id IS 'The agent''s workflow id.';

COMMENT ON COLUMN state_patch.first_execution_run_id IS 'The run id of the first run of the agent''s workflow. With namespace and workflow_id it identifies the stream: it stays the same across Continue-As-New and changes when a closed workflow id is reused for a new session.';

COMMENT ON COLUMN state_patch.seq IS 'The event''s ordinal in its stream, from 0, assigned by the exporter. Unique per stream key; the order of the stream.';

COMMENT ON COLUMN state_patch.position IS 'The event''s position in its stream as the stream backend numbers it (a workflow stream''s global offset). subagent_message_sent.from_offset refers to it.';

COMMENT ON COLUMN state_patch.agent_id IS 'The short id the agent stamps on its events, unique within one subagent tree only. A label: join on the stream key instead.';

COMMENT ON COLUMN state_patch.agent_type IS 'The agent''s registered workflow type.';

COMMENT ON COLUMN state_patch.turn_id IS 'The turn the event belongs to; NULL for an event published outside any turn.';

COMMENT ON COLUMN state_patch.turn_number IS 'The turn''s number within its stream, from 1; NULL for an event published outside any turn.';

COMMENT ON COLUMN state_patch.message_id IS 'The inbound message whose dispatch produced the event; NULL for events about no one message (turn_started, turn_end, resolutions published from an update handler).';

COMMENT ON COLUMN state_patch.ts IS 'When the agent published the event.';

COMMENT ON COLUMN state_patch.exported_at IS 'When the exporter wrote the row.';

COMMENT ON COLUMN state_patch.state_id IS 'Which registered state these ops apply to.';

COMMENT ON COLUMN state_patch.version IS 'The version this patch produces.';

COMMENT ON COLUMN state_patch.ops IS 'RFC 6902 operations, applied in order to the `version - 1` document. Agent Kit only ever emits ``add`` / ``replace`` / ``remove``.';
