import type * as Protocol from "../../../../../packages/client/src/protocol";

export type UnixEpochSeconds = number;
export type ResumeOffset = number;
export type StreamOffset = ResumeOffset;

/**
 * One event's own offset in the log of the agent that published it. With the
 * tree-unique `agent_id` this IDENTIFIES the event — it is stable across
 * redeliveries and distinct between two events of the same agent, neither of
 * which is true of `resume_offset` (that one is a root-stream resume cursor and
 * stands still for the whole of a subagent's turn, so every event in that turn
 * reports the same value).
 *
 * `SYNTHESIZED` when the server made the event up rather than reading it off a
 * log, so it has no durable coordinate to report. Absent entirely from mock
 * fixtures and from any server predating the field, which is why it is optional
 * on the envelope and every reader has to cope with it missing.
 */
export type EventOffset = number;

/** An event the server synthesized, which therefore has no `event_offset`. */
export const SYNTHESIZED: EventOffset = -1;
export type WorkflowId = string;
export type TurnId = string;
/**
 * Identifies ONE inbound message for its whole life — returned when it is submitted, and
 * stamped on the envelope of every event its dispatch produces.
 *
 * Not interchangeable with `TurnId`. A turn is the interval the agent is non-idle and is
 * refcounted, so a `mid_turn: "accept"` message joins the turn already running and several
 * messages then publish under one `turn_id`. Anything that pairs a reply with what asked for
 * it, or attributes a streamed delta, keys on this.
 */
export type MessageId = string;
export type ToolId = string;
export type AgentWorkflowType = string;

export type JsonPrimitive = string | number | boolean | null;
export type JsonValue = JsonPrimitive | JsonValue[] | { [key: string]: JsonValue };
export type JsonRecord = Record<string, unknown>;

// ---------------------------------------------------------------------------
// Agent registry and sessions
// ---------------------------------------------------------------------------

/**
 * Whether a worker is actually polling an agent's task queue, as of the last look.
 *
 * `ready` is the whole answer, not a hedge: Temporal requires every worker on a task
 * queue to register the same workflow types, so in a supported configuration a poller
 * on the queue serves every agent declared for it. `unknown` is only ever the server
 * failing to ask — never the server asking and being unsure.
 */
export type AgentWorkerStatus = "ready" | "no_worker" | "unknown";

export interface AgentWorker {
  status: AgentWorkerStatus;
  task_queue: string;
  poller_count: number;
  /** Most recent poll across live pollers, epoch seconds. Null when there are none. */
  last_seen: UnixEpochSeconds | null;
  /** Populated only for `unknown` — why the describe call failed. */
  error: string | null;
}

/** The init data an agent's `@agent.init` takes, as `GET /api/agents` describes it. */
export interface AgentInitData {
  /** Whether a session cannot start without it. */
  required: boolean;
  /** The data model's JSON Schema, self-contained (its own `$defs`). */
  schema: JsonRecord;
}

export interface AgentDescriptor {
  key: string;
  workflow_type: AgentWorkflowType;
  task_queue: string;
  label: string;
  description: string;
  /** Where the agent's class is defined, from its registry entry. */
  agent?: string | null;
  /** `null` when the agent takes none, or its registry entry does not name its class. Absent
   *  from older servers. */
  init_data?: AgentInitData | null;
  /** Absent from older servers, and from fixtures that predate worker readiness. */
  worker?: AgentWorker;
  /** The message handlers its schema document declares, in name order. Not yet served by
   *  `/api/agents`, which reads only the init data from that document; absent until it does,
   *  and `null` when the registry entry names no schema. */
  handlers?: AgentHandler[] | null;
  /** The ids of the states its schema document declares (`agent.state(...)`). Same caveat. */
  states?: string[] | null;
  /** A retired agent starts no sessions, but its sessions are still listed. */
  retired?: boolean;
}

/** One agent to register, as `POST /api/agents` takes it and the CLI sends it. */
export interface AgentRegistration {
  key: string;
  workflow_type: AgentWorkflowType;
  /** Without the server's TASK_QUEUE_PREFIX, which the server adds. */
  task_queue: string;
  label: string;
  description: string;
  /** The agent's schema document (`temporal-agent-kit schema`), or null for none. */
  schema?: JsonRecord | null;
}

export interface RegisterAgentsResponse {
  agents: AgentDescriptor[];
}

/** One handler an agent accepts messages on, from its schema document. */
export interface AgentHandler {
  name: string;
  /** Markdown, from the handler's docstring. */
  description: string;
  /** What a message does while a turn is running: queued, taken at once, or refused. */
  mid_turn?: "enqueue" | "accept" | "reject" | null;
  /** Its input model's JSON Schema, self-contained (its own `$defs`). */
  input?: JsonRecord | null;
}

export interface AgentRegistryResponse {
  agents: AgentDescriptor[];
}

export interface Session {
  workflow_id: WorkflowId;
  created_at: UnixEpochSeconds;
  /** The agent's label from the server's registry. */
  label: string;
  agent_workflow_type: AgentWorkflowType;
  /** The agent's title (by default its first message); null before it has one. */
  title?: string | null;
  execution_status?: string | null;
  closed?: boolean;
  /** The Temporal Web UI's workflows page for the session's namespace, e.g.
   *  `http://localhost:8233/namespaces/default/workflows`; absent from servers that do not
   *  report it. */
  temporal_workflows_url?: string | null;
}

/** One page of sessions, newest first. */
export interface SessionsPage {
  sessions: Session[];
  /** Where the next, older page starts; null on the last page. */
  next_page_token: string | null;
}

/** One eval suite, as `GET /api/eval-suites` lists it: its evaluators by role, in declaration order. */
export interface EvalSuite {
  key: string;
  workflow_type: string;
  task_queue: string;
  label: string;
  description: string;
  /** Evaluators whose results the suite's rules pass or fail. */
  checks: string[];
  /** Evaluators whose results it reports without judging them. */
  observations: string[];
  retired: boolean;
  /** Whether a worker polls the suite's task queue, as for an agent. */
  worker?: AgentWorker;
}

export interface EvalSuitesResponse {
  eval_suites: EvalSuite[];
}

/** One evaluator's outcome, as the Python Agent Kit's `EvaluatorResult` serializes. `value` is the
    evaluator's own typed value as JSON: a number, a string, or a structured model. */
export interface EvaluatorResult {
  status: "completed" | "skipped" | "error";
  value: JsonValue | null;
  reasoning: string | null;
  error_kind: "reported" | "execution" | null;
}

/** The resolved criterion applied to a check. */
export type CheckCriterion =
  | { operator: "lte"; value: number }
  | { operator: "eq"; value: JsonValue }
  | { operator: "custom"; name: string; description: string | null };

/** A check's outcome: the suite's rule applied to its evaluator's result. */
export interface CheckResult {
  outcome: "pass" | "fail" | "skipped" | "error";
  result: EvaluatorResult;
  criterion: CheckCriterion;
  /** Why the rule itself failed, when it raised. */
  error: string | null;
}

/** The session turn a run evaluates. */
export interface AgentTurn {
  workflow_id: WorkflowId;
  run_id: string;
  turn_number: number;
}

/** A suite run's return value, as `EvalSuiteResult` serializes. */
export interface EvalSuiteResult {
  schema_version: number;
  source: AgentTurn;
  checks: Record<string, CheckResult>;
  params: JsonRecord;
  observations: Record<string, EvaluatorResult>;
  verdict: "pass" | "fail" | "incomplete" | "unscored";
  /** The agent's model usage on the evaluated turn, subagents included, from the events the
      suite captured; null when it couldn't be read. */
  usage?: ModelTokens[] | null;
}

/** One model's calls and tokens on a turn, unpriced. `input_tokens` includes `cached_tokens`;
    `output_tokens` is billed output, thinking included where the provider counts it apart. */
export interface ModelTokens {
  model: string | null;
  calls: number;
  input_tokens: number;
  cached_tokens: number;
  output_tokens: number;
  thought_tokens: number;
  unreported_calls: number;
}

/** What `POST /api/evals` takes: a suite by key, on one turn of a session's current run. */
export interface StartEvalRunRequest {
  suite: string;
  session_id: WorkflowId;
  turn_number: number;
}

/** One eval, as `GET /api/evals` lists it and `POST /api/evals` returns it. */
export interface EvalRunSummary {
  workflow_id: WorkflowId;
  run_id: string;
  workflow_type: string;
  /** The suite's key in the registry. */
  suite: string;
  created_at: UnixEpochSeconds;
  closed_at: UnixEpochSeconds | null;
  execution_status: string;
  closed: boolean;
  /** The turn it evaluates, which every run records itself; null until it has. */
  source: AgentTurn | null;
  /** The suite's verdict, which a run records as it completes; null until then. */
  verdict: EvalSuiteResult["verdict"] | null;
}

export interface EvalRunsPage {
  evals: EvalRunSummary[];
  next_page_token: string | null;
}

/** Why a run failed before returning results: the suite's own error type and message. */
export interface EvalRunFailure {
  type: string;
  message: string;
}

/** One run with its outcome, as `GET /api/evals/{id}` returns it: both null while it runs. */
export interface EvalRunDetail {
  run: EvalRunSummary;
  result: EvalSuiteResult | null;
  failure: EvalRunFailure | null;
}

/** One input to an agent handler: the message a trial's fresh agent starts with. */
export interface ExperimentTask {
  id: string;
  handler: string;
  payload: JsonRecord;
  eval_suite?: string | null;
  eval_params?: JsonRecord | null;
}

/** One agent to compare: its workflow type and task queue, and its complete init data; none
    starts it as a session starts. */
export interface ExperimentVariant {
  id: string;
  agent: string;
  agent_task_queue: string;
  start_data?: JsonRecord | null;
}

/** What an experiment runs, as `AgentExperimentInput` serializes. Workflow types and queues,
    not registry keys. */
export interface AgentExperimentInput {
  default_eval_suite: string | null;
  tasks: ExperimentTask[];
  variants: ExperimentVariant[];
  repetitions: number;
  max_concurrency: number;
  trial_timeout_seconds: number;
  /** Whether trial agents stream model text deltas; off unless an evaluator reads them. */
  stream_model_deltas?: boolean;
}

/** An exact Temporal workflow execution. */
export interface WorkflowExecutionRef {
  workflow_id: WorkflowId;
  run_id: string;
}

/** The genai-prices entry a model's calls were priced by. */
export interface ModelPriceRef {
  provider: string;
  model: string;
  /** Its rates as genai-prices describes them, per million tokens. */
  rates: string;
}

/** One model's calls in a trial, across the agent and its subagents. `input_tokens` includes
    `cached_tokens`; `output_tokens` is billed output, thinking included where the provider counts
    it apart. Calls that reported no usage are counted in `unreported_calls` only. */
export interface ModelUsage {
  model: string | null;
  calls: number;
  input_tokens: number;
  cached_tokens: number;
  output_tokens: number;
  thought_tokens: number;
  unreported_calls: number;
  /** USD at the prices the experiment read when the trial ran; null when no call was priced. */
  cost_usd: number | null;
  price: ModelPriceRef | null;
  price_error: string | null;
}

/** A trial's model usage, read from its event stream after the agent closed. */
export interface TrialUsage {
  models: ModelUsage[];
  /** The price table it was priced with, e.g. "genai-prices 0.1.13"; null when none was. */
  pricing: string | null;
}

/** Which trial in the matrix. */
export interface TrialRef {
  /** One-based position in the result, as in the trial's child workflow IDs. */
  index: number;
  task_id: string;
  variant_id: string;
  /** One-based. */
  repetition: number;
  /** A UUID generated for this trial; replaces "{{AGENT_KIT_TRIAL_UUID}}" in its start data and eval params. */
  trial_uuid: string;
}

/** The trial had not started when the experiment stopped. */
export interface TrialNotRun {
  status: "not_run";
}

/** The agent failed or ran past the trial's timeout, so nothing was scored. */
export interface TrialAgentFailed {
  status: "agent_failed";
  /** null when the agent never started. */
  agent: WorkflowExecutionRef | null;
  error: string;
}

/** The agent completed its turn, but the eval suite failed or ran past the trial's timeout. */
export interface TrialEvalFailed {
  status: "eval_failed";
  agent: WorkflowExecutionRef;
  /** null when the suite never started. */
  eval: WorkflowExecutionRef | null;
  error: string;
}

/** The suite scored the agent's turn, `result.source`. */
export interface TrialScored {
  status: "scored";
  agent: WorkflowExecutionRef;
  eval: WorkflowExecutionRef;
  result: EvalSuiteResult;
  /** null with `usage_error` when it could not be priced or the suite reported none. */
  usage: TrialUsage | null;
  usage_error: string | null;
}

/** The experiment stopped while the trial's agent or eval suite ran, and cancelled it. */
export interface TrialStopped {
  status: "stopped";
  agent: WorkflowExecutionRef;
  /** Set when the stop came while the suite was starting or running. */
  eval: WorkflowExecutionRef | null;
}

export type TrialOutcome = TrialNotRun | TrialAgentFailed | TrialEvalFailed | TrialScored | TrialStopped;

/** One trial and how it ended. */
export interface ExperimentTrialResult {
  trial: TrialRef;
  outcome: TrialOutcome;
}

/** A request to stop an experiment, as the experiment recorded it. */
export interface ExperimentStop {
  reason: string | null;
  /** ISO 8601. */
  requested_at: string;
}

export interface AgentExperimentResult {
  experiment_id: WorkflowId;
  experiment_run_id: string;
  /** Every trial in the matrix, in task, variant, then repetition order. */
  trials: ExperimentTrialResult[];
  /** null when the experiment ran every trial. */
  stop: ExperimentStop | null;
}

/** What an experiment records about itself as it starts, so a list shows it without its input. */
export interface ExperimentSummary {
  /** Each agent's workflow type once, in variant order. */
  agents: string[];
  eval_suite: string | null;
  tasks: number;
  variants: number;
  repetitions: number;
}

/** One experiment, as `GET /api/experiments` lists it and `POST /api/experiments` returns it. */
export interface ExperimentRun {
  workflow_id: WorkflowId;
  run_id: string;
  created_at: UnixEpochSeconds;
  closed_at: UnixEpochSeconds | null;
  execution_status: string;
  closed: boolean;
  /** Null until the experiment's first workflow task records it. */
  summary: ExperimentSummary | null;
  /** Who stopped it and why, from its memo; null unless it was stopped. */
  stop: ExperimentStop | null;
}

export interface ExperimentRunsPage {
  experiments: ExperimentRun[];
  next_page_token: string | null;
}

/** One experiment with what it ran and its outcome; result and failure are null while it runs. */
export interface ExperimentDetail {
  experiment: ExperimentRun;
  input: AgentExperimentInput | null;
  result: AgentExperimentResult | null;
  failure: EvalRunFailure | null;
}

/** How many trials a stop found running and not yet started, as the experiment acknowledged it. */
export interface StopExperimentAck {
  /** The experiment was already stopping; the first stop's reason stands. */
  already_stopping: boolean;
  in_flight: number;
  not_started: number;
}

export interface ExperimentStarted {
  type: "experiment_started";
  trials: number;
  max_concurrency: number;
}

export interface TrialAgentStarted {
  type: "trial_agent_started";
  trial: TrialRef;
  agent_execution: WorkflowExecutionRef;
}

/** The trial's agent completed its turn, or failed. A stopped agent publishes none. */
export interface TrialAgentEnded {
  type: "trial_agent_ended";
  trial: TrialRef;
  /** The trial's `TrialAgentFailed.error` when the agent failed. */
  error: string | null;
}

export interface TrialEvalStarted {
  type: "trial_eval_started";
  trial: TrialRef;
  eval_execution: WorkflowExecutionRef;
}

/** A trial ended, or was stopped. A trial that never ran publishes nothing. */
export interface TrialEnded {
  type: "trial_ended";
  trial: TrialRef;
  outcome: TrialOutcome;
}

export interface ExperimentStopping {
  type: "experiment_stopping";
  stop: ExperimentStop;
  in_flight: number;
  not_started: number;
}

export interface ExperimentEnded {
  type: "experiment_ended";
  outcome: "completed" | "stopped";
}

export type ExperimentEventBody =
  | ExperimentStarted
  | TrialAgentStarted
  | TrialAgentEnded
  | TrialEvalStarted
  | TrialEnded
  | ExperimentStopping
  | ExperimentEnded;

/** One event of `GET /api/experiments/{workflow_id}/events`: the event, when the experiment
    published it, and the offset to read from to resume after it. */
export type ExperimentEventFrame = ExperimentEventBody & {
  /** ISO 8601, the experiment's workflow time. */
  timestamp: string;
  resume_offset: number;
};

/** What `POST /api/experiments` takes: a default suite and each variant's agent, by
    registry key. */
export interface StartExperimentRequest {
  default_eval_suite: string;
  tasks: Omit<ExperimentTask, "eval_suite" | "eval_params">[];
  /** `agent` is a registry key; the server fills in its task queue. */
  variants: Omit<ExperimentVariant, "agent_task_queue">[];
  repetitions: number;
  max_concurrency: number;
  trial_timeout_seconds: number;
  experiment_id?: string | null;
}

export interface WorkflowExecutionState {
  workflow_id: WorkflowId;
  execution_status: string;
  closed: boolean;
}

export interface CreateSessionRequest {
  agent_workflow_type: AgentWorkflowType;
  /** The agent's init data; the server rejects it (422) if it does not fit. */
  data?: JsonRecord;
}

export type CreateSessionResponse = Session;

// ---------------------------------------------------------------------------
// Accepted inbound messages
// ---------------------------------------------------------------------------

/**
 * What happens to a message that arrives while the agent already has a turn open.
 * Declared per handler by the agent author, so the UI can tell the user whether sending
 * will queue behind the current work, join it, or be refused.
 */
export type MidTurn = "enqueue" | "reject" | "accept";

/**
 * What an admitted message actually DID to the turn — the outcome half of `MidTurn`'s
 * declaration, reported both on the submit response and on the `message_accepted` event.
 *
 * An idle agent gives every mode the same answer (`"opened"`), so what a handler declares
 * only decides the busy case: `"enqueue"` → `"queued"`, `"accept"` → `"joined"`.
 */
export type MessageDisposition = Protocol.MessageDisposition;

/**
 * One `@agent.accepts` handler, as returned by the `agent_interface` discovery query.
 *
 * This is the ONLY thing the UI knows about an agent's inbound surface. Every handler the
 * agent declares appears here, and `parameters` (a JSON Schema of the handler's input model)
 * fully describes the payload — so the composer can render an arbitrary agent without any
 * hardcoded handler name or field name.
 *
 * `model_callable` is the author's hint that a parent agent's model may drive this handler.
 * It is advisory (a parent's own policy decides), and the UI shows it only as a label.
 */
export interface AgentInterfaceFunction {
  name: string;
  description: string;
  parameters: JsonRecord;
  output: JsonRecord;
  mid_turn: MidTurn;
  model_callable: boolean;
}

export interface AgentMessageObject {
  type: string;
  [key: string]: unknown;
}

export type AgentInboundMessage = string | AgentMessageObject;

/**
 * A message addressed to a named handler. There are no per-agent message types in the UI:
 * the handler name comes from `agent_interface` and the payload is built from its schema.
 */
export interface HandlerMessage extends AgentMessageObject {
  type: string;
  payload: JsonRecord;
}

// ---------------------------------------------------------------------------
// Chat, attach, approval, and status endpoints
// ---------------------------------------------------------------------------

export interface ChatRequest {
  session_id: WorkflowId;
  message: AgentInboundMessage;
}

export interface SubmitMessageResponse {
  turn_number: number;
  turn_id: TurnId;
  /** Correlates this message with its own events on the stream — see {@link MessageId}. */
  message_id: MessageId;
  accepted_offset: StreamOffset;
  disposition: MessageDisposition;
}

export interface ToolApprovalRequest {
  session_id: WorkflowId;
  tool_id: ToolId;
  approved: boolean;
  reason?: string | null;
  remember?: boolean;
}

export interface ToolApprovalResponse {
  tool_id: ToolId;
  accepted: true;
}

/** Exactly one of `result` / `error` is meaningful; the server validates `result` against the
 *  callback tool's declared output type. */
export interface CallbackResultRequest {
  session_id: WorkflowId;
  tool_id: ToolId;
  result?: unknown;
  error?: string | null;
}

export interface CallbackResultResponse {
  tool_id: ToolId;
  accepted: true;
}

/** Where an activity-backed mount's files can be read: its `FileIndex.source`. */
export interface FileSource {
  filesystem: string;
  /** The filesystem's config, sent back as is. */
  config: Record<string, JsonValue>;
  task_queue: string;
}

export interface FileViewRequest {
  source: FileSource;
  path: string;
  offset?: number;
}

/** One page of a file, as it is in its store right now. */
export interface FileChunk {
  content: string;
  encoding: "utf-8" | "base64";
  offset: number;
  /** The whole file's size in bytes. */
  size: number;
  mtime: number;
}

export interface OKFGraphRequest {
  source: FileSource;
}

/** One OKF concept, from its frontmatter. `problem` explains missing or broken frontmatter. */
export interface OKFConcept {
  id: string;
  /** Mount-relative path of the concept's file. */
  path: string;
  type: string;
  title: string;
  description: string;
  tags: string[];
  status: string;
  trust_tier: "unverified" | "machine-confirmed" | "human-reviewed";
  stale: boolean;
  size: number;
  problem: string | null;
}

export interface OKFLink {
  source: string;
  target: string;
  /** No concept in the bundle has the target id. */
  dangling: boolean;
}

/** An OKF bundle's concepts and links, walked from its store right now. */
export interface OKFGraph {
  concepts: OKFConcept[];
  links: OKFLink[];
  truncated: boolean;
  walked_at: number;
}

export interface PendingTurn {
  turn_number: number;
  turn_id: TurnId;
  message_id: MessageId;
  message: string;
}

export interface PendingApproval {
  tool_id: ToolId;
  tool_name: string;
  tool_input: JsonRecord;
  turn_number: number;
  /**
   * Short session-unique alias for `tool_id`, for surfaces that must round-trip the identity
   * through a length-capped field (chat-platform button payloads). Unused by this UI, which
   * carries the full `tool_id`.
   */
  short_id: string;
}

export interface ToolApprovalPolicy {
  dangerously_skip_all_approvals: boolean;
  auto_approve_inherently_safe: boolean;
  auto_approve_tools: string[];
  /**
   * Auto mode: the third way a call can be allow-listed, and the dynamic one — an
   * evaluator judges each call's arguments rather than only its name. Whatever it
   * declines to approve still goes to a human, so this only ever reduces how many
   * approvals a person sees. Not rendered yet; carried so a client can.
   */
  auto_mode_enabled: boolean;
}

export interface SubagentInfo {
  subagent_id: string;
  agent_key: string;
  workflow_id: string;
}

export interface AgentStatusResponse {
  current_turn: number;
  turn_active: boolean;
  pending_turns: PendingTurn[];
  /** Messages running inside the open turn — >1 when `accept` handlers have joined it. */
  turn_participants: number;
  pending_approvals: PendingApproval[];
  subagents: SubagentInfo[];
  approval_policy: ToolApprovalPolicy;
  has_auto_approval_evaluator: boolean;
}

export interface ApiErrorResponse {
  error: string;
  message: string;
}

export interface FastApiValidationErrorResponse {
  detail: unknown;
}

// ---------------------------------------------------------------------------
// SSE stream events
// ---------------------------------------------------------------------------
//
// Every payload is the generated protocol type for its `type`, flattened together with the
// envelope fields `web/app.py` adds to it. A field added to an event in `events.py` reaches
// these types by regenerating `typescript/packages/client/src/protocol.ts`. The only hand-written
// parts are what the wire leaves open: the envelope fields below, the few payload fields
// narrowed in `Narrowed`, and `stream_error`, which no agent publishes.

export type AgentEventType = Protocol.AgentEventType;
export type TokenUsage = Protocol.TokenUsage;

export interface AgentEventMetadata extends Omit<Protocol.AgentEvent, "event"> {
  resume_offset: ResumeOffset;
  event_offset?: EventOffset;
  /**
   * This event was already durable when the stream opened, so its delivery is
   * catching this client up rather than showing it something happening now.
   *
   * On the wire only when true, so absent means live — which is also what a
   * server predating the field means, and what the per-turn chat path means by
   * never being a catch-up. Read it as `=== true` and no version check is
   * needed.
   */
  replay?: true;
}

type Payload<TType extends AgentEventType> = Extract<Protocol.AgentStreamItem, { type: TType }>;

/** Payload fields the wire types as an open JSON object, given the shape they carry. */
interface Narrowed {
  text_annotation: { delta: TextAnnotationDelta };
  state_patch: { ops: JsonPatchOp[] };
  subagent_stream_unavailable: { reason_code?: SubagentUnavailableCode };
  /** JSON parsed from the wire never holds `undefined`, which the generated type allows. */
  tool_end: { tool_output: JsonValue };
}

/**
 * Why the merge gave up on a subagent's stream, as a code a client can branch on. Not on the
 * wire yet: `reason` is one free-text sentence for every cause, so this is optional and read
 * only when present.
 */
export type SubagentUnavailableCode =
  | "closed_not_replayable"
  | "read_failed"
  | "ended_mid_turn"
  | "stalled";

/** The flattened SSE `data` of one event type. */
export type AgentEventData<TType extends AgentEventType> = (TType extends keyof Narrowed
  ? Omit<Payload<TType>, keyof Narrowed[TType]> & Narrowed[TType]
  : Payload<TType>) &
  AgentEventMetadata;

export interface TextAnnotationDelta {
  annotations?: TextAnnotation[];
  [key: string]: unknown;
}

export type TextAnnotation = FileCitationAnnotation | JsonRecord;

export interface FileCitationAnnotation {
  type: "file_citation";
  start_index?: number;
  end_index?: number;
  file_name?: string;
  document_uri?: string;
  custom_metadata?: CitationMetadata;
  [key: string]: unknown;
}

export interface CitationMetadata {
  deep_url?: string;
  page_url?: string;
  anchor?: string;
  heading?: string;
  section_path?: string[];
  section_index?: number;
  section_count?: number;
  title?: string;
  path?: string;
  [key: string]: unknown;
}

/**
 * One RFC 6902 operation off an agent's observable state.
 *
 * The harness derives these — nothing in a workflow author's code builds one —
 * and its own docs promise it emits only these three kinds, never `move`,
 * `copy` or `test`. Typed to that promise rather than to the whole of RFC 6902,
 * so a reader of this file learns what actually arrives; the applier still
 * refuses an op it does not recognize rather than trusting the annotation.
 */
export interface JsonPatchOp {
  op: "add" | "replace" | "remove";
  /** RFC 6901 pointer. `""` is the whole document; a trailing `/-` appends. */
  path: string;
  /** Absent on `remove`, and only on `remove`. */
  value?: JsonValue;
}

// Emitted by POST /api/chat for a client-side timeout, or for this turn's own
// message_handler_error surfaced as the caller's failure. Not an agent event: nothing
// published it on the stream, so it carries no type or turn/message metadata.
export interface ClientSideStreamErrorEvent {
  kind: "timeout" | "agent";
  message: string;
  resume_offset: ResumeOffset;
}

export type AgentSseEventMap = { [TType in AgentEventType]: AgentEventData<TType> } & {
  stream_error: ClientSideStreamErrorEvent;
};

export type AgentStreamEventData =
  AgentSseEventMap[keyof AgentSseEventMap];

export type AgentSseFrame = {
  [TType in keyof AgentSseEventMap]: {
    event: TType;
    data: AgentSseEventMap[TType];
  };
}[keyof AgentSseEventMap];

export type NormalAgentStreamEventData = Exclude<
  AgentStreamEventData,
  ClientSideStreamErrorEvent
>;

export function isClientSideStreamError(
  event: AgentStreamEventData,
): event is ClientSideStreamErrorEvent {
  return "kind" in event && !("type" in event);
}

/** How far back `GET /api/metrics` looks. */
export type MetricsWindow = "1h" | "24h" | "7d" | "30d";

/** Tokens of completed model calls, by what they were billed as. Input is uncached + cached. */
export interface MetricsTokenCounts {
  uncached: number;
  cached: number;
  /** As reported, reasoning included where the provider counts it in output. */
  output: number;
  /** Reasoning the provider reported apart from output, billed on top of it. */
  reasoning: number;
}

/** A duration's distribution, in seconds. */
export interface MetricsPercentiles {
  p50: number;
  p95: number;
  max: number;
}

/** One model's calls that started in a bucket. */
export interface MetricsBucketModel {
  model: string | null;
  calls: number;
  /** Every token of its completed calls: input with cached, output with billed reasoning. */
  tokens: number;
  cost_usd: number | null;
}

/** One agent type's turns that started in a bucket and have ended. */
export interface MetricsBucketTurns {
  agent_type: string;
  turns: number;
  /** From the first message that opened the turn (its wait in the queue included) to its end. */
  duration: MetricsPercentiles;
}

/** What started in one stretch of the window: `bucket_seconds` from `start`. */
export interface MetricsActivityBucket {
  start: UnixEpochSeconds;
  sessions: number;
  /** Root agents' turns: a subagent's turns are part of the turn that dispatched them. */
  turns: number;
  model_calls: number;
  tool_calls: number;
  tool_errors: number;
  tokens: MetricsTokenCounts;
  /** Null when none of the bucket's tokens could be priced. */
  cost_usd: number | null;
  /** The bucket's model calls by model; a model it had no call to is absent. */
  models: MetricsBucketModel[];
  /** How long the bucket's turns took, by agent type (subagents' included). */
  turn_durations: MetricsBucketTurns[];
}

export interface MetricsApprovals {
  requested: number;
  approved: number;
  denied: number;
  cancelled: number;
  /** Still waiting for a decision. */
  waiting: number;
  wait: MetricsPercentiles | null;
}

export interface MetricsTotals {
  /** Sessions that did anything in the window, whenever they started. */
  sessions: number;
  /** Root agents' turns that started in the window. */
  turns: number;
  /** Of `turns`, those that have not ended. */
  running_turns: number;
  subagent_turns: number;
  messages: number;
  message_errors: number;
  model_calls: number;
  /** Calls that ended without reporting their token usage. */
  unreported_calls: number;
  tokens: MetricsTokenCounts;
  tool_calls: number;
  tool_errors: number;
  tool_cancelled: number;
  /** What the priced models cost; null when no model could be priced. */
  cost_usd: number | null;
  turn_duration: MetricsPercentiles | null;
  /** The deepest subagent nesting: 0 when no session used a subagent. */
  max_depth: number;
  approvals: MetricsApprovals;
}

export interface MetricsModel {
  /** Null for calls no event named a model for. */
  model: string | null;
  calls: number;
  unreported_calls: number;
  tokens: MetricsTokenCounts;
  latency: MetricsPercentiles | null;
  cost_usd: number | null;
  /** Why the model's tokens could not be priced. */
  price_error: string | null;
}

export interface MetricsTool {
  tool_name: string;
  /** Every call, including those denied or still waiting, which are neither ok nor an error. */
  calls: number;
  ok: number;
  errors: number;
  cancelled: number;
  latency: MetricsPercentiles | null;
  /** The error this tool raised most often. */
  top_error: string | null;
}

export interface MetricsAgent {
  agent_type: string;
  /** Sessions it was the root agent of that did anything in the window. */
  sessions: number;
  /** Subagent workflows it ran as in the window. */
  subagent_runs: number;
  /** Turns that started in the window. */
  turns: number;
  turn_duration: MetricsPercentiles | null;
  messages: number;
  message_errors: number;
  model_calls: number;
  tokens: number;
  tool_calls: number;
  tool_errors: number;
}

/** Root turns that took at most `upper_seconds`, and more than the bin before's. */
export interface MetricsDurationBin {
  /** Null for the last, open bin. */
  upper_seconds: number | null;
  turns: number;
}

/** One session's work in the window, its subagents' included. */
export interface MetricsSession {
  workflow_id: WorkflowId;
  agent_type: string;
  /** When the first turn it worked on in the window started, which can be before the window. */
  started_at: UnixEpochSeconds;
  /** When the last one started. */
  last_at: UnixEpochSeconds;
  /** The root agent's turns it worked on in the window. */
  turns: number;
  subagents: number;
  model_calls: number;
  tokens: number;
  tool_calls: number;
  tool_errors: number;
  cost_usd: number | null;
}

/** One root turn, with the work of every subagent turn it dispatched. */
export interface MetricsTurn {
  workflow_id: WorkflowId;
  agent_type: string;
  turn_number: number;
  started_at: UnixEpochSeconds;
  duration_seconds: number;
  subagent_turns: number;
  model_calls: number;
  tool_calls: number;
}

export interface MetricsReady {
  status: "ready";
  window: MetricsWindow;
  since: UnixEpochSeconds;
  until: UnixEpochSeconds;
  bucket_seconds: number;
  /** The pricing data's source; null when genai-prices is not installed on the worker. */
  pricing: string | null;
  totals: MetricsTotals;
  activity: MetricsActivityBucket[];
  models: MetricsModel[];
  tools: MetricsTool[];
  agents: MetricsAgent[];
  turn_durations: MetricsDurationBin[];
  /** The sessions that used the most tokens, most first. */
  top_sessions: MetricsSession[];
  slowest_turns: MetricsTurn[];
}

/** `GET /api/metrics`: the report, or why there is none. */
export type MetricsReport =
  | MetricsReady
  | { status: "no_events"; source: string }
  | { status: "schema_mismatch"; source: string; stored_version: string; worker_version: string }
  | { status: "unreadable"; source: string; error: string }
  /** The worker's event sink has no metrics to give. */
  | { status: "unsupported"; source: string }
  /** The registry names no task queue to read them on. */
  | { status: "not_configured" }
  /** No worker on the registry's metrics task queue answered. */
  | { status: "no_worker"; task_queue: string };

/* --- Boards ------------------------------------------------------------------------------- */

/** Why there are no boards to show. */
export type BoardsUnavailable =
  /** The registry names no task queue to read them on. */
  | { status: "not_configured" }
  /** No worker on the registry's boards task queue answered. */
  | { status: "no_worker"; task_queue: string }
  /** The worker that answered has no board store. */
  | { status: "no_store"; task_queue: string }
  | { status: "unreadable"; error: string };

export interface BoardListItem {
  board_id: string;
  open: boolean;
  last_activity_at: string;
  open_tasks: number;
  members: number;
}

export interface BoardListReady {
  status: "ready";
  /** The most recently active first. */
  boards: BoardListItem[];
  more: boolean;
}

/** `GET /api/boards`. */
export type BoardListAnswer = BoardListReady | BoardsUnavailable;

export type BoardEventKind = "comment" | "label" | "task_ready" | "task_blocked" | "task_assigned" | "task_finished" | "board_closed";

export interface BoardFilter {
  task_id: string | null;
  labels: Record<string, string>;
  /** Null for every kind on the filter's task, or comments when it names none. */
  kinds: BoardEventKind[] | null;
}

/** One entry of a board's log. */
export type BoardEventBody =
  | { type: "board_created" }
  | { type: "board_closed"; reason: string | null }
  | { type: "board_reopened"; reason: string | null }
  | { type: "member_joined" }
  | BoardTaskEventBody
  /** The agent's turn waits for something, or with `notify` it is sent a message when it happens. */
  | { type: "wait_started"; wait_id: string; filter: BoardFilter; notify: boolean }
  | { type: "wait_resolved"; wait_id: string; event_seq: number }
  | { type: "wait_expired"; wait_id: string; reason: "timed_out" | "replaced" | "agent_gone" };

/** What happened to a task. */
export type BoardTaskEventBody = { task_id: string } & (
  | { type: "comment_posted"; comment_id: string; text: string }
  | { type: "labels_changed"; changes: Record<string, { old: string | null; new: string | null }> }
  | { type: "task_created"; title: string; description: string; needs: string[]; labels: Record<string, string> }
  /** `waiting` when its new needs send it back to waiting. */
  | { type: "task_updated"; title: string; description: string; needs: string[]; reason: string; waiting: boolean }
  | { type: "task_ready" }
  | { type: "task_blocked"; blocked_by: string }
  /** Claimed, handed to another agent, or put back for anyone to claim. */
  | { type: "task_assigned"; previous: string | null; assignee: string | null }
  | { type: "task_canceled"; reason: string | null }
  | { type: "task_finished"; outcome: "done" | "failed"; summary: string }
);

export interface BoardEvent<Body = BoardEventBody> {
  /** Its place in the log, from 1. */
  seq: number;
  ts: string;
  /** Who made the change: an agent, the developer's code, or the board itself. */
  source: "agent" | "code" | "system";
  identity: string;
  /** Set exactly when `source` is `agent`. */
  agent: { agent_type: string; workflow_id: string; parent_workflow_id: string | null } | null;
  body: Body;
}

/** A stretch of a board's log, oldest first. */
export interface BoardEventsReady {
  status: "ready";
  board_id: string;
  /** Tells a board from a later one with the same ID. */
  created_at: string;
  /** When the log was read, on the worker's clock. */
  as_of: string;
  events: BoardEvent[];
  more: boolean;
}

/** `GET /api/boards/{board_id}/events`. */
export type BoardEventsAnswer = BoardEventsReady | { status: "not_found"; board_id: string } | BoardsUnavailable;

/* --- Schedules ---------------------------------------------------------------------------- */

/** When a schedule runs, as the form can set it. */
export type FormTiming =
  | { kind: "interval"; every_seconds: number; offset_seconds: number }
  /** At `HH:MM` on some days of the week, 0 being Sunday. */
  | { kind: "days"; days: number[]; time: string }
  | { kind: "cron"; expression: string };

/** `other` is a timing the form can't set, such as several calendars at once. */
export type ScheduleTiming = FormTiming | { kind: "other" };

/** One session a schedule started. */
export interface ScheduledRun {
  session_id: WorkflowId;
  /** When it was due, or when someone pressed "Run now". */
  due_at: UnixEpochSeconds;
  /** Null while it is open. */
  closed_at: UnixEpochSeconds | null;
  outcome: "open" | "finished" | "failed" | "stopped";
}

export type ScheduleStatus =
  | { kind: "scheduled" }
  | { kind: "running" }
  /** An open run is keeping later ones from starting. */
  | { kind: "skipping"; open_run: ScheduledRun; missed: number }
  | { kind: "failed" }
  | { kind: "paused"; note: string | null }
  | { kind: "ended" };

export interface ScheduleSummary {
  schedule_id: string;
  /** The agent's registry key, and its label. */
  agent: string;
  agent_label: string;
  timing: ScheduleTiming;
  time_zone: string;
  status: ScheduleStatus;
  /** Null while paused, or once ended. */
  next_run_at: UnixEpochSeconds | null;
  /** The last week's runs, newest first: the newest hundred, and when the oldest of all was due. */
  past: { runs: ScheduledRun[]; since: UnixEpochSeconds | null };
  /** The next week's times, soonest first: the first hundred, and the last of all. */
  upcoming: { times: UnixEpochSeconds[]; until: UnixEpochSeconds | null };
}

/** `GET /api/schedules`. */
export interface ScheduleList {
  schedules: ScheduleSummary[];
  read_at: UnixEpochSeconds;
  /** The namespace holds more schedules than are read, so some may be missing. */
  truncated: boolean;
  /** Set when there were too many runs to read: earlier ones aren't listed. */
  runs_since: UnixEpochSeconds | null;
}

export interface FirstMessage {
  handler: string;
  payload: JsonRecord;
}

/** What a run does when the one before it is still open. */
export type ScheduleOverlap = "skip" | "buffer_one" | "buffer_all" | "cancel_other" | "terminate_other" | "allow_all";

/** `GET /api/schedules/{schedule_id}`. */
export interface ScheduleDetail extends ScheduleSummary {
  task_queue: string;
  /** What each run is sent; `unreadable` when it isn't an agent's config and init data. */
  start:
    | { kind: "readable"; init_data: JsonRecord | null; first_message: FirstMessage | null; close_after_idle_seconds: number | null }
    | { kind: "unreadable" };
  overlap: ScheduleOverlap;
  created_at: UnixEpochSeconds;
  changed_at: UnixEpochSeconds | null;
  ends_at: UnixEpochSeconds | null;
  /** Set when it ends after a number of runs, with about when it starts the last. */
  runs_left: number | null;
  last_run_at: UnixEpochSeconds | null;
  /** About when Temporal removes it, once it has ended. */
  removed_at: UnixEpochSeconds | null;
  next_runs: UnixEpochSeconds[];
  recent_runs: ScheduledRun[];
}

export type ScheduleEnds = { kind: "never" } | { kind: "date"; last_day: string } | { kind: "runs"; runs: number };

/** What a schedule starts. */
export interface ScheduledStart {
  /** The agent's registry key. */
  agent: string;
  init_data: JsonRecord | null;
  first_message: FirstMessage | null;
  overlap: ScheduleOverlap;
  /** Null leaves it to the agent, and 0 never closes an idle run. */
  close_after_idle_seconds: number | null;
}

export interface CreateScheduleRequest extends ScheduledStart {
  schedule_id: string;
  timing: FormTiming;
  time_zone: string;
  ends: ScheduleEnds;
}

/** `when` and `ends` are null to stay as they are. */
export interface EditScheduleRequest extends ScheduledStart {
  when: { timing: FormTiming; time_zone: string } | null;
  ends: ScheduleEnds | null;
}

export interface SchedulePreviewRequest {
  timing: FormTiming;
  time_zone: string;
  ends: ScheduleEnds;
}

export interface SchedulePreview {
  /** The first few times. */
  next_runs: UnixEpochSeconds[];
  /** Whether those are all of them. */
  complete: boolean;
  /** Times a week, not counting an end. */
  runs_a_week: number;
}
