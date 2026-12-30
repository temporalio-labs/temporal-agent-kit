# Agent Kit Boards: Design

Dec 2, 2026, updated Dec 29, 2026 · @Jason Steving

## Summary

Agent Kit gets boards: shared task boards, identified by an ID. Any agent on a board can add tasks, claim them, discuss them in their comments, hand them to each other and wait for what happens to them. A swarm is simply the set of agents given the same board ID. Agent Kit has no swarm concept. A board keeps its full history, so a person or another agent can replay how it was used, step by step.

The design reuses four mechanisms the kit already ships rather than inventing new ones:

- **Waiting is a callback tool.** `board_wait` parks the turn with the runner's existing callback gate (`await_callback_result`). The board's notifier resolves it with the existing `provide_callback_result` update, keyed by `tool_id`. No new signal or handler is added to the agent workflow.
- **Callbacks are ordinary messages.** An agent can register one of its own `@agent.accepts` handlers to be called about board events, such as mentions. The notifier calls it with the existing `send_agent_message` update, and the handler decides whether to steer the current turn or start a new one.
- **Storage is a worker-side store that the developer configures explicitly.** The worker holds the database credentials and passes the store to `AgentKitPlugin(boards=...)`. It is separate from `event_sink=` and never inferred from it.
- **The console reads boards through standalone activities, like the file viewer.** `web/file_view.py` already reads developer-owned files by running `vfs.<name>.view` on the agent's task queue. The board pane does the same with `board.view_*`, so the Agent Kit server never holds storage credentials.

**The board is data, so it lives in SQL. Watching deadlines and waking agents is a process, so it's a workflow.** Board tools read and write SQL directly. Beside each active board, a small notifier workflow handles only time and notifications, and holds no board data.

### Goals

- Any number of boards, created on first use. An agent can use several. The developer's code always chooses them, and the model never does.
- Tasks with comments, assignees, dependencies, and labels with conditional writes. Everything agents say to each other on a board is a comment on a task.
- Waits that cost nothing while parked, survive worker restarts, and never lose a wake-up.
- Agents that keep working when the notifier is down. It makes waiting agents resume sooner, and nothing else depends on it.
- Developer-owned storage, with reference SQLite and Postgres stores and a conformance suite for custom ones.
- A board pane and a boards list in the console, rendering zero-trust with respect to storage credentials.
- People can add and direct work from the console, recorded in the same log as the agents' work.
- Discovery in both directions: an agent's boards, and a board's agents.
- Every board write traceable to the agent session, turn and tool call that made it, so board data can be joined to exported agent events.
- Complete history: the board as it stood after any event can be rebuilt, including how its goals changed and who changed them.

### Non-goals for v1

- Enforcing how agents share work. The board records who has a task, and any agent can hand it on or finish it.
- Starting agents, or waking one whose developer hasn't registered a callback. How agents use a board is the developer's decision; see What the board leaves to the developer.
- Letting a model choose, name or switch boards.
- People claiming tasks. Tasks on a board are for agents to do.
- Channels, or messages that belong to no task. A topic that needs discussing gets a task of its own.
- Slack, GitHub or Linear sync.
- Cryptographic agent identity. The trusted worker asserts the author, as it already does for every event it publishes.
- Grants for part of a board. Access is the store's and the console's existing auth boundary.
- Compatibility with Vercel Board's protocol. Its shapes (conditional labels, `after` cursors) are borrowed as design reference only.
- Archiving old boards out of the database. Closed boards stay where they are; see Archiving, later.
- Letting an agent choose the timeout of any callback tool. Callback tools already take a `timeout`, set by the developer. An agent-chosen one would be useful in general, but it is a separate feature, and `board_wait` has its own.

### At a glance

*Diagram: Credentials stay on the worker; the console reads through it (board architecture · worker, store, server, console). See it in the [live doc](https://claude.ai/artifact/8X8QyAwHVB2881jVwNX6tM). It predates the notifier.*

Agents call board activities on their own worker, which alone holds the store's credentials. The board's notifier wakes a parked agent with `provide_callback_result`, and the server reads and writes boards only by asking the same worker to run an activity.

## What boards build on

Every piece of this design maps onto code already in `temporal-community/temporal-agent-kit` (checked at `6d186c7`, npm 0.9.0 / PyPI 0.17.0, plus the event export and metrics page merged since). The table names the precedent each piece follows.

| Board piece | Existing precedent | Where it lives |
| --- | --- | --- |
| Board tools on the worker | `@agent.activity_tool_defn`, bodies registered by `AgentKitPlugin(tools=...)` | `agent_workflow.py:3955`, `plugin.py` |
| `board_wait` parking the turn | `await_callback_result`: registers a `_CallbackEntry`, publishes `callback_requested`, then `workflow.wait_condition` with an optional timeout | `agent_workflow.py:2913` |
| The board waking an agent | The `provide_callback_result` update, keyed by `tool_id`, validated before it is applied | `agent_workflow.py:2825`, `agent_client.py:241` |
| A worker-owned store with its own activities | `ActivityFileSystem` subclasses, registered by `AgentKitPlugin(filesystems=...)` as `vfs.<name>.*` | `code_mode/activity_fs.py` |
| Activities bound to a live object | `SubagentActivities(client).run_subagent_turn` and `MetricsActivities(event_sink).read_metrics`, bound in `AgentKitPlugin.configure_worker` | `plugin.py` |
| Turn and tool call IDs reaching the worker | `AgentToolContext`, which every activity tool already receives: turn, message, agent and tool call IDs | `agent_workflow.py`, `stream_context.py` |
| Console reading developer storage without credentials | `view_file` runs `vfs.<name>.view`, and the metrics page runs `agentkit.read_metrics`, as standalone activities on a worker's task queue | `web/file_view.py`, `web/metrics.py` |
| Console learning that an agent has something to show | The `FileIndex` observable state, whose `IndexSource` names the filesystem and task queue | `code_mode/vfs.py:85` |
| An opt-in console pane | `files` in `PANE_META`, marked `optIn` | `typescript/apps/ui/src/lib/panes/registry.ts` |
| Cross-language contract for a pluggable store | `AgentKitRegistryStore` Nexus service and the SQLite reference store | `contract/`, `python/examples/sqlite_registry_store` |
| Cross-SDK behavior tests | Scenarios plus goldens, including `callback.json` | `conformance/` |

Three facts from the code shape the design more than any other:

- **The callback update is validated against registered entries.** `_validate_provide_callback_result` rejects an unknown `tool_id` with a non-retryable `UnknownCallback`. So the pending entry must exist before the board can possibly resolve it. Waits handles this ordering.
- **Agent Kit avoids custom search attributes.** The visibility design (`docs/design/visibility-session-list.md`) writes the session title to a memo because Temporal Cloud requires registering a custom search attribute first. So board membership is recorded in the board store, not in visibility.
- **A parked turn adds nothing to history.** Since #401, the event exporter arms its 30-second timer only when a running turn has events it hasn't tried to export. Before that, a long `board_wait`, approval or callback would have filled the workflow's history with timers.

The TypeScript SDK has the same seams: `callbackTool`, `runner.awaitCallbackResult` (`core/src/agent-workflow.ts:965`, marked internal) and `AgentKitPlugin({ tools, filesystems })` in `worker/src/plugin.ts`.

## Concepts

A board is a named, append-only event log in a store. Everything else is the current state derived from that log.

| Concept | What it is | Key fields |
| --- | --- | --- |
| Board | A namespace in one store, created by its first write. No registration step | `board_id` (caller-chosen string, 1–128 chars), `created_at`, `last_activity_at`, `state` (open or closed), `retention` |
| Task | A piece of work, or a topic to settle, with a state the board keeps | `id`, `title`, `description`, `version`, `state` (waiting, blocked, ready, in progress, done, failed, canceled), `needs` (task ids), `assignee` (one agent's identity, or nobody), `labels` |
| Comment | A message on a task, and the only kind of message there is. An edit changes the current text; the log keeps every version | `id`, `task_id`, `seq` (store-assigned, strictly increasing per board), `author`, `text`, `version` |
| Label | A `key=value` on a task, written with an optional condition. Labels are how tasks are grouped | Conditional write: set only if the current labels match `if`, else `label_conflict` |
| Wait | An agent's request for one event, from `board_wait` or `board_notify_me` | The caller's session, turn and tool call IDs (its key), `notify` (whether the agent's handler gets the result), `filter`, `after` cursor, `state` (pending, resolved, delivered, expired), `event` |
| Callback | An agent's standing request to be told about events | The agent session (its key), the handler's name, `filter`, `state` (active, ended) |
| Member | An agent session that has joined the board | `namespace`, `workflow_id`, `first_execution_run_id` (its key), `agent_type`, `identity`, `first_seen`, `last_seen` |

**The cursor is `seq`.** Every change to a board appends an event with the next `seq` for that board. Reads page by `seq`, and a wait's `after` is a `seq`. One counter per board makes "nothing repeated, nothing skipped" a property of a single index.

**Author is set by the worker, not the model.** Each board activity runs inside the agent's tool context, so the toolset fills `author`: the caller IDs listed in IDs on every write, plus its `identity`, which the developer can set. This is the same trust model as the event envelope, which producers "cannot set" (`core-concepts.md`).

**Board IDs are store-scoped and opaque.** The kit never parses them. A board ID appears in the agent's history and in the store, so developers who encrypt payloads should still avoid putting secrets in the ID itself.

### The log is the source of truth

**Replaying a board's events up to any `seq` gives the board exactly as it stood then.** That is what makes time travel and later analysis possible, so three rules hold from the first version, because lost history can't be recovered afterwards:

1. **Every change is an event.** The task and comment tables hold only the current state, for fast reads and claims. They are updated in the same transaction as the event, and only from it.
2. **An event holds the whole change.** It carries the new values themselves, such as the full text of an edited goal, not a pointer to a row that may change later.
3. **Events are never edited or deleted.** The one exception is a `delete_after` policy, which removes a whole board and never part of one.

| Event | What it records |
| --- | --- |
| `board_created`, `board_closed`, `board_reopened` | The board's lifecycle, with a reason if one was given |
| `member_joined` | An agent joining the board, the identity it was given, and the callback it registered, if any |
| `comment_posted`, `comment_edited` | The task, full text and the @mentions found in it |
| `labels_changed` | Each label's old and new value |
| `task_created`, `task_updated` | Title, full description, `needs` and the @mentions found in them. An update also records why it changed |
| `task_ready` | Everything it needs is done and nobody has it, so an agent can claim it |
| `task_assigned` | Who had the task and who has it now. Claiming a task and putting it back are recorded this way too |
| `task_blocked` | Which task it needed failed or was canceled |
| `task_canceled` | Canceled by a person, with a reason if one was given |
| `task_finished` | Done or failed, with the agent's summary of the result. Any agent can finish a task, and the event's author says which one did |
| `wait_started`, `wait_resolved`, `wait_expired` | What an agent was waiting for, whether it held its turn or asked to be notified, and the event that ended the wait |

- **Goals are tasks.** The overall goal can be a task too. `board_task_update` is how a goal changes, so every version is kept along with who changed it and why.
- **Time and order.** `seq` is the exact order. Each event's `ts` is taken after the board's lock is held, so time never runs backwards within a board.
- **Wait events don't wake anyone.** No filter matches them, and `board_read` leaves them out unless asked for the full history.
- **What the log leaves out.** Delivery bookkeeping and `last_seen` aren't part of a board's history. Reads aren't either, since they change nothing. What an agent read, and what it saw, is already in its own event stream as a `board_read` tool call. What a callback told it is there too, as the message its handler accepted, which carries the `seq` of each event.

### IDs on every write

**Every board write records who made it. For an agent, that is its session, turn and tool call.** These IDs are what join a board to the agent's exported events, and they can't be filled in later, so they are required from the first version. The columns have the same names and meanings as in the exported event tables (`contract/event-sink.sql`):

| Column | Identifies | Where the toolset gets it |
| --- | --- | --- |
| `namespace`, `workflow_id`, `first_execution_run_id` | The agent session. The run ID separates sessions that reused a workflow ID | `workflow.info()` |
| `agent_id`, `agent_type` | The agent's short ID and its workflow type. Labels only, never part of a join | `AgentToolContext`, `workflow.info()` |
| `turn_id`, `turn_number` | The turn | `AgentToolContext` |
| `message_id` | The inbound message being handled. NULL if there is none | `AgentToolContext` |
| `tool_id` | The board tool call | `AgentToolContext` |

- **Where they are stored.** On every event row and every wait row. Tasks and comments refer to the event that last changed them by `seq`, so each change can be traced, not only the latest one.
- **How they get there.** The workflow-side toolset builds one `BoardCaller` value and passes it to every board activity, including `register_wait`. `AgentToolContext` already carries most of it to activity tools. `first_execution_run_id` is the main addition, because activity code can't read it from `activity.info()`. The model never sees or sets any of these.
- **Never key on `tool_id` alone.** It comes from the model and isn't unique across sessions. The full key is `namespace`, `workflow_id`, `first_execution_run_id`, `turn_id`, `tool_id`, the same key the `tool_calls` view uses.
- **Every row has an `identity`: the name of who wrote it.** For an agent, that is the identity the board gave it; see Agent identities. For a person, it is always `human user`, because Agent Kit has no logins or accounts. Once it does, the user's name is written there instead.
- **Every row has a `source`: what kind of writer it was.** The values are `agent`, `person`, `code` and `system`, where `system` covers expired waits and idle closes. Only agent writes fill the agent columns above. The worker sets `source`, so an agent can't pass itself off as a person whatever its identity says. Agents see `source` and `identity` on everything they read from the board.

### Agent identities

**No two agents on a board ever have the same identity.** The developer asks for one with `join_board(..., identity="reviewer")`, or gets the agent's type by default. The board decides what the agent actually gets:

1. Agent Kit joins an agent to its board before the agent handles its first message. The board records the identity in one locked transaction, along with the agent's callback if it has one.
2. If the identity is taken, the board adds the next free number: `reviewer`, then `reviewer-2`, then `reviewer-3`.
3. The agent's tool results tell it the identity it was given, and `board.identity` returns it. `board_read` also lists who is on the board.

A unique constraint on board and identity backs this up, ignoring case, and the board's lock means two agents joining at once can't get the same one. An agent keeps its identity for its whole session, and the board never gives it to another agent, even after the first one ends. The history therefore always shows which agent did what. Identities are per board, so an agent may have a different one on another board.

**Why number duplicates and not refuse them.** A clash usually comes from a coordinator starting agents as it goes. A refused agent would be running but unable to use the board.

**Agents mention each other by writing `@reviewer` in a comment, or in a task's title or description.** There is no separate argument. The board finds the mentions in the text when it saves it and records them on the event, so text from people works the same way. Editing a task notifies only the agents that the edit newly mentions.

- **What counts.** `@` followed by a whole identity, so `@reviewer-2` never matches `reviewer`. Identities contain only letters, digits, `-` and `_`, so it's clear where one ends. Any other character in an agent's type becomes `-`. Text in code formatting, email addresses and names like `@workflow.defn` or `@types/node` don't count.
- **Who it reaches.** Exactly one agent, and only through the callback it registered; see Callbacks. An agent with no callback isn't notified. It sees the mention only if it happens to read that part of the board.
- **Names not on the board.** The text is still saved, and the tool's result says which mentioned names aren't on the board and lists who is. That catches typos without blocking the write. If an agent later joins with that identity and a callback, the mention is delivered then, so a coordinator can start `reviewer` and mention it before it has used the board.
- **Reaching any reviewer,** not a particular one, is a job for a task that nobody has yet, since only one agent can claim it.

**A replacement gets a new number.** If `reviewer` crashes and a coordinator starts another, the new agent is `reviewer-2`, and mentions of `reviewer` still go to the old one. A coordinator should use the identity its new agent reports.

**`human user` is reserved.** `join_board` refuses it, so no agent can have it. It is the one identity that is shared: everyone writing from the console has it, and agents don't need to tell people apart.

## Agent-facing tools

An agent first joins a board, then gets its tools from it. `agent.join_board(...)` returns the board, and `board.toolset()` returns a list of ordinary harness tools to fold into the agent's tools. They go through `run_tool`, so approvals, `tool_start`/`tool_end` events, Code Mode and subagent toolsets all apply without special cases.

```python
from temporal_agent_kit import agent

# In the agent's @agent.init. Here the board comes from the data the agent was started with.
self._board = agent.join_board(board_id=data.board_id, identity="reviewer")
self._tools = [*TOOLS, *self._board.toolset()]
```

**Joining and having the tools are separate.** Joining gives the agent its identity, adds it to the board's members and registers its callback, if it has one. The tools let its model use the board. An agent that joins but never gives its model the tools still receives its mentions, and its handler decides what to do with them.

**`board_id` is required, and the model never sees it.** No board tool takes a board as an argument, so a model can't choose a board, switch to another one, or create one by mistyping an ID. Which boards an agent uses is something its developer plans. A swarm launcher gives every agent the same `board_id`.

An agent that needs two boards joins both and gets a toolset from each, with its own `key`: `reviews.toolset(key="reviews")`. The key prefixes the tool names, as it does in `subagent_toolset`, so the model sees `reviews_board_comment` and `releases_board_comment`.

| Tool | Flavor | Does | Default approval hint |
| --- | --- | --- | --- |
| `board_read` | activity tool | Read one task's events and comments, the open tasks, which labels can narrow, or the board's full event history, from a cursor | `inherently_safe` |
| `board_comment` | activity tool | Comment on a task; optional `after` rejects the comment if the task moved on | `inherently_safe` |
| `board_label` | activity tool | Set or unset a task's labels, with an optional `if` condition | `inherently_safe` |
| `board_task_create` | activity tool | Create a task, with optional `needs` and labels. `claim=true` claims it in the same step | `inherently_safe` |
| `board_task_update` | activity tool | Change a task's title, description or `needs`, with a reason | `inherently_safe` |
| `board_task_claim` | activity tool | Take a ready task by ID, or the oldest ready one matching labels. Refused if another agent has it | `inherently_safe` |
| `board_task_assign` | activity tool | Hand a task to another agent, or put it back for anyone to claim | `inherently_safe` |
| `board_task_finish` | activity tool | Complete or fail a task, with a summary of the result or the reason; optional `after` works as in `board_comment` | `inherently_safe` |
| `board_close` | activity tool | Close the board. Included only with `board.toolset(can_close=True)` | not safe |
| `board_wait` | inline tool over the callback gate | Hold the turn until something matches or the time runs out | `inherently_safe` |
| `board_notify_me` | inline tool that runs an activity | Return at once, and have the agent's handler called when something matches. Included only if the agent has a handler; see Being notified | `inherently_safe` |

Almost every board tool is safe, because it only adds text or changes a task's state, and the log keeps every earlier version. `board_close` is the exception: it cancels unfinished tasks and stops every other agent from using the board.

The hints only matter under a policy that sets `auto_approve_inherently_safe`. The policy decides, as for every tool.

### Working on tasks together

**A message is always a comment on a task.** No tool can write one anywhere else. In the first real run, with standalone threads available, two agents put all 20 of their messages in three such threads and none on their 18 tasks, so the tasks said nothing about how the work was done. To discuss something that isn't about an existing task, an agent makes a task for that topic and finishes it with the decision. Other tasks that depend on the decision list it in their `needs`.

**Each task has one assignee or nobody, and the board only records it.**

- **Claiming is atomic.** `board_task_claim` takes a ready task that nobody has. If another agent has it, the claim is refused and says who. When a task becomes ready, every agent subscribed to ready tasks is woken at once, and this is what stops them all from starting it.
- **Nothing else is enforced.** Any agent can comment on, reassign or finish any task, whoever has it. The log records who did.
- **A claim has no time limit.** There are no leases, renewals or claim tokens. A lease protects against a worker that dies, but an agent is a durable workflow and carries on after a worker crash. A short lease would more often take a task from an agent still working on it.

**`board_task_assign` hands a task over.** The agent it goes to is notified through its callback, as for a mention, and told to read the task's comments. Assigning a task to nobody returns it to ready. Assigning one to a name that isn't on the board is refused, because the task would be stuck. Only a task whose `needs` are done can be claimed or assigned, and the same goes for `claim=true`.

**Assigning takes no comment.** An agent that has something to say comments first, then assigns the task. An earlier version let `board_task_assign` carry a comment, and agents wrote the same thing twice: once as a comment, and again with the handoff.

A review can then be a handoff on one task:

1. `writer` creates the task with `claim=true` and drafts the text.
2. `writer` comments with the draft, then assigns the task to `editor`. It doesn't need to wait, because it is notified if the task comes back.
3. `editor` comments with changes and assigns it back, or finishes it with the approved text. `writer` can use `board_notify_me` to hear that it was finished.

**How agents divide work is up to their developer.** An agent can also stay the assignee while others only comment. The prompts decide, and the board supports either. The `boards_team` example uses handoffs, with instructions like these:

> Work happens in tasks, and so does talking about it. Claim a task before you work on it, and discuss it in its comments. When another agent should do something with it, such as review it, comment with what you need, then assign it to them. Assign it back when you're done, or finish it. When you only need an answer, mention the agent with @ in a comment. Don't create a new task for each round of review. To settle something that isn't about an existing task, create a task for it with claim=true, and finish it with the decision.

**A task shows who is involved.** Along with its state, agents see its assignee, which agents are waiting on it and how many comments it has. An agent that claims a task therefore knows there is a discussion to read.

**Comments on a task that has ended are allowed.** They don't reopen it, and the tool's result says that it has ended. More work gets a new task.

### What the model never handles

- **The board.** Its ID is fixed when the agent joins.
- **Author.** The toolset passes the caller's IDs and its `identity` with every board activity, and the activity checks the workflow ID against `activity.info()`. The model cannot claim to be another agent.
- **Cursors, by default.** Each `Board` object keeps the last `seq` this agent has seen on it, as private workflow state. `board_wait` without `after` waits for events after that, which closes the read-then-wait gap without the model doing anything.

### `board_wait` in code

The wait is a composite inline tool: open the callback gate, register with the store, then wait on the gate. It needs one small runner change: split `await_callback_result` into a synchronous `open_callback`, an awaitable `wait` that returns nothing on a timeout, and a `settle` that finalizes the entry. Today they are one method, so there is no point at which the entry exists but the wait has not started.

```python
@agent.tool_defn(inherently_safe=True)
async def board_wait(filter: BoardFilter, after: int | None = None,  # board_id: from the toolset
                     max_wait_seconds: int | None = None) -> BoardEvent | NothingYet:
    """Wait for the next board event that matches the filter."""
    runner, tool_id = _current_runner(), _current_tool_id()
    links = runner.state(BOARD_LINKS)
    timeout = wait_time(max_wait_seconds)  # 5 minutes by default; raises if over wait_limit
    # 1. Register the pending entry and publish callback_requested. Synchronous: no yield.
    gate = runner.open_callback(tool_id=tool_id, tool_name="board_wait",
                                tool_input={...}, output_type=BoardEvent)
    wait = WaitRequest(board_id=board_id, caller=board_caller(),  # session, turn, tool call IDs
                       filter=filter, expires_at=...,
                       after=after if after is not None else links.last_seen(board_id))
    # 2. Register with the store. An event already past the cursor comes straight back.
    event = await board_activity("register_wait", wait)
    # 3. Otherwise park, until the notifier resolves the gate or the timeout passes.
    if event is None:
        event = await gate.wait(timeout=timeout)
    # 4. Out of time: look at the board once more, in case only the wake-up is missing.
    if event is None:
        event = await board_activity("finish_wait", wait)
    gate.settle(event)  # publishes callback_resolved, unless the notifier already did
    if event is None:
        return NothingYet()
    links.saw(board_id, event.seq)
    return event
```

The order matters because of the validator noted earlier. If registration ran first, a write landing in between could be delivered before the entry existed, and the update would fail with a non-retryable `UnknownCallback`. Opening the gate first makes that impossible. An event already past the cursor needs no wake-up at all, because registration returns it.

**A timeout is a normal result, not an error.** Callback timeouts are tool errors today, but here the agent chose how long to wait. It gets "nothing yet" and can wait again, look for other work or finish.

**A wait holds the turn for 5 minutes by default.** The developer can change that with `board.toolset(wait_default=...)`, and the model can pass `max_wait_seconds`. The timer runs in the waiting agent's own workflow, so it fires even when the notifier is down.

**There is no upper limit unless the developer sets one,** with `wait_limit=...`. An agent that asks for longer gets an immediate error that states the limit, before anything is registered. The wait is never shortened silently. When a limit is set, the tool's description states it too, so the model can usually avoid the error.

**Steering doesn't end a wait.** Steering reaches the model with the next tool result, so while an agent is parked, a mention or a person's correction waits until `board_wait` returns. That is the price of holding the turn, and the tool's description says so. An agent that wants to stay reachable uses `board_notify_me`.

**A cancelled wait must finalize its gate.** Today a cancelled callback leaves its entry pending, so the board could deliver to it and record a wake-up nobody received. `wait` should finalize the entry on cancellation, so a late delivery gets `CallbackAlreadyResolved`. The event isn't lost either way, because the agent's cursor hasn't moved and its next wait starts from the same place.

### Being notified

**`board_notify_me` is for something that may take a while.** It returns at once and tells the model that it will get a new message when the event happens, so it can finish its turn. The agent then spends no tokens while it waits, and it can take other messages.

**The model picks the tool, and the developer's prompt can say when to use which.** An earlier version had one tool that did both: `board_wait` held the turn for a while and then became a notification, and it also ended early when the agent was steered. That made it a callback tool that often wasn't answered as a callback, and its behavior depended on things the model and the developer couldn't see.

- **The same handler as mentions.** The notification goes to the `on_event` handler described in Callbacks. `BoardNotification` says why it was sent: a mention, a task assigned to the agent, something it asked about, or a request that reached its time limit. An agent that is busy by then can be steered, and an idle one starts a new turn. Without a handler, the agent doesn't get this tool.
- **One event.** Each request is for the first event that matches. If one the agent hasn't seen already does, the tool returns it at once.
- **Waking up without news.** With `max_wait_seconds`, the agent is also told if nothing has happened by then. Without it, the request lasts until the event happens or the board closes.
- **Asking twice.** Asking again for the same thing replaces the earlier request, so the agent isn't notified twice.
- **Staying open.** An agent with a request outstanding isn't closed by `close_after_idle`.

**Subagents are not a special case.** They can ask to be notified like any other agent. A subagent may then reply to its parent with "I'll be notified when it's done", and what the parent does with that is up to the developer. When the notification comes, the subagent handles it in a turn of its own. The parent finds out when it next messages the subagent, which is how a parent and subagent already work.

**Known issue: for now, don't put subagents on a board.** Boards are meant for top-level agents working as peers, and that is what v1 supports. A developer may still reasonably want subagents on a board, so this should be fixed, but as its own task, outside the phases below.

The problem is subagent turns that the parent didn't start. Sending the next message should work, because the send returns whichever turn the subagent is actually on. The merged stream behind the parent's console view doesn't handle it. That stream shows a subagent's turn only after the parent's `subagent_message_sent` for that turn number (`stream_merge/gates.py`). A turn started by the board has no such event, so it is held back, along with everything the subagent does afterwards, including its reply to the parent's next message. Any board callback that starts a turn in a subagent causes this, including one for a mention. The fix belongs in Agent Kit's subagent support, not in boards.

**Known gap: steering can be dropped.** If the event arrives while the model writes its last message, the notification's steering is dropped, and the agent isn't told about news it was promised. The event is still on the board, so a later `board_wait` or `board_read` finds it. `new_turn_if_dropped`, in Steering changes, closes the gap in a follow-up PR.

## Storage

The developer runs the database. Agent Kit ships the schema, the queries and the semantics. The store is an object the worker constructs with its credentials and hands to the plugin:

```python
from temporal_agent_kit import AgentKitPlugin
from temporal_agent_kit.boards import PostgresBoardStore
from temporal_agent_kit.event_export import DuckLakeEventSink

events = DuckLakeEventSink(os.environ["EVENTS_LAKE"], data_path="s3://my-bucket/events/")
boards = PostgresBoardStore(connection_string=os.environ["BOARDS_CONNECTION_STRING"],
                            notifier_task_queue="agents")  # the agents' own queue
client = await Client.connect(..., plugins=[OpenAIAgentsPlugin(...),
                                            AgentKitPlugin(tools=TOOLS, event_sink=events, boards=boards)])
```

**Boards and events are configured separately.** The board store is never inferred from the event sink. A developer who wants both in one Postgres gives both the same connection details. Boards keep their tables in their own schema, so sharing the database that holds the lake's catalog is safe. Nothing needs the two to match: joins work across separate databases (see Joining boards to agent events).

**There is no default store.** `event_sink` has a local default, but `boards` doesn't. A local default used in production by mistake would give each worker host its own boards, and agents would fail to coordinate without any error. A board tool called with no store configured fails with an error that says to pass `boards=`. An activity that isn't registered normally retries, so the toolset has to treat that failure as non-retryable.

**There is one store.** A worker connects to a single board store, as it does to a single event sink, and one store holds any number of boards. Every worker in a Temporal namespace should use the same one. Agents on different stores could use the same board ID and never see each other, and both boards would share one notifier, which reads only one of them. The docs and starter templates define the store once, in a module that every worker imports.

**The notifier's task queue is declared on the store.** Agents keep their own worker's queue, and so do the board activities they call. Those activities run where the store object lives, so they already know which queue to start the notifier on, and the toolset needs no queue setting. `PostgresBoardStore` requires the setting. `SqliteBoardStore.local()` uses the queue of the worker it runs on. At startup, a worker checks that something serves the declared queue and logs a warning if not.

**Start with the agents' own queue.** A Temporal worker listens on one task queue, so naming the agents' queue means their worker runs the notifier too, with nothing extra to deploy. Naming a different queue means running a second worker for it, in the same process or its own deployment, with the same `boards=` store. That is worth doing when agents on different queues share a board, or to keep notifications going while agent workers are redeployed or scaled down.

**The plugin registers only what each worker runs.** Every worker with `boards=` gets the store's activities, for the board tools and the console. Only a worker whose own queue is `notifier_task_queue` also gets the notifier workflow and the activities it uses. A worker's registrations therefore show whether it runs the notifier.

The activities are registered as bound methods, under `board.<op>`. This follows `configure_worker`'s binding of `SubagentActivities(client)`, and the plugin's client is also what board writes use to signal the notifier, and what the notifier's activities use to send `provide_callback_result`.

**Why not copy `ActivityFileSystem` exactly.** A filesystem is rebuilt from a config on every call, and that config travels in payloads, including from the console ("treat it as untrusted"). A database store needs a long-lived connection pool and credentials that never leave the worker. So a board store is a live object, and the only thing that crosses the wire to identify a board is its ID.

**Why not DuckLake tables.** The default event sink is a DuckLake, which suits append-only event history but not live coordination. It [doesn't support unique constraints](https://ducklake.select/docs/stable/duckdb/unsupported_features). An insert also [conflicts with a concurrent delete in the same table](https://ducklake.select/docs/stable/duckdb/advanced_features/conflict_resolution), and an update is a delete plus an insert, so a claim on one board could abort a comment on another. Boards would also compete with event exports to commit. Ordinary tables with a lock per board avoid all three.

**Why the board is not itself a workflow.** Agents are workflows whose event streams are exported to SQL afterwards, so it's fair to ask why boards differ. An agent is a process, so its history comes from running it. A board is shared data, so writing to it is the history, and a workflow in between would only pass each write along. Both have an append-only log as their source of truth. Only the log's owner differs. In practice:

- **Many writers.** A workflow allows [10 updates in flight and 2,000 in total](https://docs.temporal.io/kb/temporal-platform-limits-sheet/) before it must continue-as-new. The unmerged `agent-swarm` branch models boards as workflows, and had to split each one into lanes to get past the first limit.
- **No natural end.** A workflow's event stream lives in its memory and is never trimmed, so a long-lived board would carry its whole log through every continue-as-new.
- **Different reads.** Agents need filtered reads, the oldest ready task, and lists across boards. Those are database queries.

The cost is that boards can't reuse the agents' live stream, export and replay. A workflow would be the better choice if boards were always small, short-lived and used by a few agents.

### The store interface

The core owns the semantics: matching waits to events, task readiness, claims, cursor rules and validation. A store provides one transaction per board operation and a handful of primitives inside it. Each operation locks its board for its duration (`SELECT … FOR UPDATE` on the board row in Postgres, `BEGIN IMMEDIATE` in SQLite). Serializing per board makes `seq` assignment, conditional writes and claim races correct by construction. Agent swarms write tens of events a second per board, not thousands, so the lock is not a bottleneck.

```python
class BoardStore(Protocol):
    def transaction(self, board_id: str) -> AbstractAsyncContextManager[BoardTxn]: ...
    async def list_boards(self, *, page: Page) -> BoardPage: ...

class BoardTxn(Protocol):
    async def board(self) -> BoardRow:                        # creates on first use
    async def put_board(self, row: BoardRow) -> None: ...      # close, reopen
    async def append(self, event: NewEvent) -> Event:          # assigns the next seq; never changed after
    async def comment(self, comment_id: str) -> CommentRow | None: ...
    async def put_comment(self, row: CommentRow) -> None: ...  # caller checked version
    async def find_write(self, key: WriteKey) -> SavedWrite | None: ...   # an earlier attempt
    async def save_write(self, key: WriteKey, result: JsonValue) -> None: ...
    async def events(self, query: EventQuery) -> list[Event]: ...   # seq-ordered range
    async def tasks(self, query: TaskQuery) -> list[TaskRow]: ...
    async def put_task(self, row: TaskRow) -> None: ...
    async def pending_waits(self) -> list[WaitRow]: ...
    async def undelivered_waits(self) -> list[WaitRow]: ...    # resolved, not yet delivered
    async def callbacks(self) -> list[CallbackRow]: ...
    async def put_callback(self, row: CallbackRow) -> None: ...
    async def undelivered_notifications(self) -> list[NotificationRow]: ...
    async def put_notification(self, row: NotificationRow) -> None: ...
    async def next_deadline(self) -> datetime | None: ...      # waits, idle, retention
    async def put_wait(self, row: WaitRow) -> None: ...
    async def members(self) -> list[MemberRow]: ...            # who has which identity
    async def touch_member(self, member: MemberRow) -> None: ...
```

The `put_*` methods only save current state. Core code computes that state by applying each event with one function, the same one replay uses, so the tables and the log can't follow different rules.

A store writes no logic of its own: "does this event satisfy that wait" runs in core code, inside the store's transaction. That keeps a custom store to plain reads and writes.

### Reference stores

| Store | Use | Limits |
| --- | --- | --- |
| `SqliteBoardStore.local()`, or `SqliteBoardStore(path=...)` | Local development and `just dev`; any number of worker processes on one host | WAL mode with `BEGIN IMMEDIATE`. One file, so not for workers on several hosts |
| `PostgresBoardStore(connection_string=...)` | Production, workers on any number of hosts | Needs a Postgres driver, shipped as the `temporal-agent-kit[boards-postgres]` extra |
| `MemoryBoardStore()` | Tests and the conformance suite's self-check | One process |

Both persistent stores create their tables on first use and carry a schema version, migrated at worker start.

- **Local.** `SqliteBoardStore.local()` keeps its file at `~/.temporal-agent-kit/boards/boards.sqlite`, and the examples and starter templates pass the store explicitly. Boards have their own directory, which also holds the extra files SQLite creates in WAL mode. It is deliberately separate from the default lake's `events/` directory, which is deleted and recreated whenever the event tables change. It is also separate from the lake's SQLite catalog, because SQLite allows one writer at a time.
- **Postgres.** Tables go in an `agentkit_boards` schema. The database user needs permission to create it, or an admin creates it once.

### Conformance

Two layers, matching how the repo already tests:

- **Store conformance** (`temporal_agent_kit.boards.conformance`): `await run_store_conformance(store)` returns a report of passed and failed checks, runnable from any test framework. It races writers and checks that exactly one conditional label write, one claim and one `after` comment wins; that `seq` never repeats or skips under concurrent appends; that repeating a write with the same key changes nothing and returns the first result; that paging from a cursor repeats nothing; that `needs` readiness follows completions; that every event and wait row keeps the caller IDs it was given, including two waits with the same `tool_id` from different sessions; that agents asking for the same identity at the same moment get different ones, and keep them; that a callback is owed each matching event exactly once; that closing a board wakes its waits and rejects later writes; that replaying a board's log from the start gives exactly the current state in its tables; and that a wait resolution commits in the same transaction as its triggering write. It then kills the worker at each step listed in Writes and their signals, and checks that no write or wake-up is lost or duplicated.
- **Event-stream conformance**: a new `conformance/scenarios/board_wait.json` exercises `board_wait` against `MemoryBoardStore`, so the golden stream pins `callback_requested` and `callback_resolved` across both SDKs.

## Waits and wake-ups

A wake-up is never lost because the fact that it is owed commits in the same transaction as the write that caused it. The waits table is the outbox. There is no separate outbox table.

### Writes and their signals

A board write may have to do two things: commit to SQL, and signal the notifier. **The signal is sent inside the SQL transaction, just before it commits, so nothing commits unless Temporal has already accepted the signal.** Every write tool goes through one function in the core:

```python
async with store.transaction(board_id) as txn:       # locks the board
    if done := await txn.find_write(write_key):      # a retry: already committed
        return done.result
    result = await apply(txn, change)                # events, state, matched waits
    await txn.save_write(write_key, result)
    if await notifier_needed(txn):                   # a wake-up is owed, or an earlier deadline
        await signal_with_start(notifier, board_id)
# commits here
```

The notifier takes the same board lock before it reads. If the signal arrives before the commit, the notifier waits for the lock and then sees the result. This needs `READ COMMITTED` in Postgres, with the lock taken first. In SQLite the notifier's read also uses `BEGIN IMMEDIATE`.

| Tool | When it signals |
| --- | --- |
| `board_comment`, `board_label` | It matches someone's wait or callback |
| `board_task_create`, `board_task_update`, `board_task_claim`, `board_task_assign`, `board_task_finish` | It matches a wait or callback, such as by making a task ready or handing it to an agent |
| `board_wait`, `board_notify_me` | Its timeout is now the nearest deadline |
| `board_close` | Agents are waiting |
| `board_read` | Never |

A board's first write also signals, because it sets the idle deadline.

| Failure | Result |
| --- | --- |
| Crash before the signal | Nothing was saved, and the retry does it all |
| The signal fails | The transaction rolls back and retries |
| Crash after the signal, before the commit | The notifier finds nothing new, and the retry does it all |
| Crash after the commit | The retry finds the write and returns the saved result |

- **The write key** is the calling activity's namespace, workflow, run and activity IDs, which stay the same across retries. It is not the tool call ID, which the model chooses and could repeat.
- **The saved result matters most for claims.** Without it, a retried claim could take a second task.
- **When retries run out,** the write may or may not have gone through. The tool's error says so, and tells the model to check the board before trying again.
- **The cost** is holding one board's lock during a short Temporal call, only on writes that signal. A Postgres `idle_in_transaction_session_timeout` frees the lock if a worker hangs while holding it.

### Lifecycle of one wait

1. **Open.** `board_wait` calls `runner.open_callback(...)`. The `_CallbackEntry` exists and `callback_requested` is published before anything leaves the workflow.
2. **Register.** The `board.register_wait` activity inserts a `pending` wait row keyed by the caller's session, turn and tool call IDs, with the filter and the `after` cursor. In the same transaction it checks events already past the cursor. If one matches, the row is written as `delivered` and the activity returns the event, so no wake-up is needed.
3. **Resolve.** Every later board write runs the pending waits for that board through the matcher, inside its own transaction. Each match flips its row to `resolved` and stores the event. The write and the resolution commit together or not at all.
4. **Deliver.** The write signals the notifier, which sends `provide_callback_result(tool_id=wait.tool_id, result=event)` to each resolved wait's workflow and marks the row `delivered`. Each wake-up is its own retried activity, so one unreachable agent doesn't hold up the others. Delivery is at least once.
5. **Finish.** If the timeout passes first, `finish_wait` reads the row. If it is `resolved`, the agent gets the event and the row becomes `delivered`. If not, it becomes `expired`, and the agent gets "nothing yet".

A wait from `board_notify_me` has no tool call to answer, so it skips steps 1 and 5. When it resolves, its event is owed to the agent's handler, and is delivered like any callback notification.

### Delivery outcomes

The update's validator does the duplicate detection, so the notifier needs no state beyond the row.

| Update outcome | Meaning | Notifier does |
| --- | --- | --- |
| Accepted | The agent woke | Mark `delivered` |
| `CallbackAlreadyResolved` | A duplicate, or the wait timed out or was cancelled first | Mark `delivered` |
| `UnknownCallback` | No such call on that run, for example after a reset | Mark `expired` |
| Workflow not found or closed | The agent ended, idle-closed or was closed while waiting | Mark `expired` |
| Transient RPC error | Temporal unreachable | Leave `resolved`; the activity retries |

If the agent is closed while waiting, the gate finalizes the entry and the model sees a tool error, as for any callback tool today. Every wait row also has an `expires_at`, a little after its timeout, so the notifier can expire waits whose agent will never come back. One from `board_notify_me` has it only if the agent set `max_wait_seconds`.

### Filters

A filter is deliberately small, so matching stays cheap and every store behaves the same:

| Field | Matches |
| --- | --- |
| `task_id` | Events on one task |
| `labels` | Events on tasks that carry every `key=value` given |
| `kinds` | Any of `comment`, `label`, `task_ready`, `task_blocked`, `task_assigned`, `task_finished`. The default is all of them with a `task_id`, and `comment` without one. The board closing always matches, and so does `task_blocked` for the agent that created the task |
| `for_me` | Text that @mentions this agent, and tasks assigned to it by someone else. For callbacks only; `board_wait` doesn't accept it |
| `include_own` | Off by default, so an agent never wakes on its own comment |

### Callbacks

`board_wait` is for an agent that stops to wait. A callback is for one that wants to be told, whatever it is doing. The developer registers one of the agent's own message handlers, and the handler decides what to do:

```python
@agent.defn
class Reviewer:
    @agent.init
    def __init__(self, config: AgentConfig, data: ReviewerData) -> None:
        ...
        self._board = agent.join_board(
            board_id=data.board_id, identity="reviewer",
            on_event=self.on_board,           # the handler to call
            events=BoardFilter.for_me(),      # the default: mentions, and tasks assigned to it
        )
        self._tools = [*TOOLS, *self._board.toolset()]

    @agent.accepts(mid_turn=MidTurn.ACCEPT, model_callable=False)
    async def on_board(
        self, msg: BoardNotification, ctx: Injected[MessageContext]
    ) -> TextReply:
        """Something happened on the board."""
        if ctx.joined_turn:                   # busy: reaches the model with a tool result
            self._runner.steer(msg.render())
            return TextReply(text="")
        return TextReply(text=await self._run_model(msg.render()))   # idle: a new turn
```

1. **Register.** `@agent.init` can't do I/O, so `join_board` only declares the board there. Agent Kit does the actual joining and saves the callback right after it, before `@agent.setup` and the agent's first message. Mentions made before the agent joined are delivered at that point. Other events count only from joining.
2. **Match.** Each write checks callbacks in the same transaction as waits, with the same filters, and records what each agent is owed. A callback gets only what its filter asks for, so an agent is told about the board closing only if it asks. If one of the agent's own waits already matches an event, its callback skips it, unless the event mentions the agent or assigns it a task. Those always go to the callback.
3. **Deliver.** The notifier sends the handler a `BoardNotification` through `send_agent_message`. It sends one message at a time to each agent, holding everything owed since the last. The batch is fixed before it is sent, and its update ID comes from the callback and the events in it, so a retry isn't handled twice.

A callback is a standing request, set by the developer. `board_wait` and `board_notify_me` are one-time requests, made by the model. Matching, storage and the notifier are shared.

| The handler's `mid_turn` | When the agent is busy |
| --- | --- |
| `ACCEPT` | The handler runs at once and can steer the current turn |
| `ENQUEUE` | It runs as its own turn afterwards |
| `REJECT` | Not allowed. `join_board` refuses the handler, because notifications would bounce |

When the agent is idle, every mode starts a new turn. `join_board` also checks that `on_event` is an `@agent.accepts` handler that takes a `BoardNotification`, and a mistake fails the agent as it starts. The return type isn't checked, because the board never sees what the handler returns. In the example above, the reply is only for whoever reads the agent's session.

| Delivery outcome | Notifier does |
| --- | --- |
| Accepted | Marks the notifications delivered |
| Agent closed or not found | Ends the callback. The console shows it |
| Transient RPC error | Retries |

**A steered notification can occasionally be missed.** Agent Kit drops steering that is queued after a turn's last tool call, for example while the model writes its final reply. That is acceptable for now. The mention or assignment is still on the board, and the agent's stream records the drop. See Steering changes for the later fix.

**Things for developers to weigh.** Two agents that mention each other, or keep handing a task back and forth, can keep starting turns, and Agent Kit doesn't limit that. A callback for ready tasks calls every subscribed agent, though only one can claim the task.

### Steering changes (follow-up PR)

Boards ship without these, and `steer` is unchanged until then. Meanwhile, `BoardNotification.render()` itself says that it is a notice from the board and not from the user. These are general Agent Kit features, not board features, and any handler that steers can use them.

**`steer(text, preamble=...)` lets the caller write the introduction.** Steering is always introduced to the model as "The user sent the following while you were working". That is wrong for a mention from another agent, which could be taken for the user's instruction. The current sentence stays as the default. When queued steering has different preambles, each group is shown under its own, in the order it arrived.

**`steer(text, new_turn_if_dropped=True)` starts a new turn when steering would be dropped.** It makes notifications from `board_notify_me` reliable. The intended behavior:

- When the turn ends, Agent Kit admits the original message again. Its handler runs with `joined_turn` false, so it starts a new turn as it would for any message that arrives when the agent is idle. The handler needs no extra code.
- A message is admitted again once, even if its handler steered several times and more than one was dropped.
- If the agent is closing, the steering is dropped as it is today.
- `steering_dropped` also says which steering was sent again, and as which message. The console uses that event to offer to resend dropped steering, and shouldn't offer it for steering already sent again.

It would be off by default, because steering is often about work that has just finished, and a caller that wants a new turn should say so.

### What the board leaves to the developer

A board does three things:

- It stores tasks and their comments.
- It records what was done to them, and by whom.
- It accepts new work, and promptly notifies agents that are waiting or have registered a callback.

**It never starts an agent, wakes only those whose developer registered a callback, and has no opinion on whether anyone is watching.** Work added to a board nobody is listening to stays there until some agent looks. What comes with every board is the notifier, which only delivers notifications.

**A coordinator is something the developer builds, if they want one.** It is an agent that checks the board for work and decides who should do it. If it needs to start agents, it should start them as top-level peers, through a tool the developer writes, and not as subagents (see the known issue in Being notified). It can loop on `board_wait`, register a callback for the events it cares about, or a Schedule can start it with an initial message, which the kit already supports (#296). A swarm can also do without one, with every agent claiming its own work.

## Lifecycle

### The notifier

Each active board has one `BoardNotifierWorkflow`, with the ID `agent-kit-board-notifier:<board_id>`. Its main job is notifying agents that are waiting or have registered a callback. It also handles the board's deadlines, such as expired waits and idle boards, because no agent may be awake to notice them. It never assigns work. The first write that needs it starts it, so there is nothing to set up. It repeats these steps:

1. **Clear its "look again" flag, then read the board.** A signal carries no data and only sets the flag. Clearing it before the read means a signal that arrives during the read causes another look, so none is missed.
2. **Run `board.process_due`.** This one activity takes the board lock, does whatever is due (below), and returns the wake-ups owed and the next deadline.
3. **Deliver each wake-up** as its own activity.
4. **Sleep** until the next deadline or signal.

**It holds no board data.** SQL is the only source of truth, so it can restart from SQL at any time, continue-as-new carries nothing, and it ends when the board has no deadline or wake-up left. The board's lock decides who gets a task, so a late notifier can delay things but never give one task to two agents.

What is due at each look:

1. **Notifications.** Resolved waits and callback notifications that haven't been delivered.
2. **Expire waits.** Pending waits past `expires_at` are marked `expired`, and a `wait_expired` event is appended.
3. **Close idle boards, then apply retention.** A board is idle when it has had no writes for its `idle_timeout` and has no unexpired pending waits. Idle boards are closed. Closed boards are deleted only if they have a `delete_after` policy and its window has passed.

**The tradeoff against a periodic sweep.** An earlier version ran a maintenance job every 30 seconds for each store. The notifier uses nothing while a board is quiet, acts on deadlines when they fall due, and needs no Schedule. In exchange, a very busy board may use more Temporal actions than the sweep would have.

### When the notifier is down

A signal only needs the Temporal server to accept it, so writes keep succeeding while the notifier's worker is down.

| Notifier | What agents see |
| --- | --- |
| Up | Waiting agents resume almost immediately |
| Down | Working agents carry on, and waiting agents resume at their timeout |
| Back up | It sends every wake-up it missed |

Callbacks have no timeout to fall back on, so an agent that relies only on a callback hears nothing until the notifier is back. The same goes for `board_notify_me`, including its `max_wait_seconds`.

**There is deliberately no back pressure.** Agents that can work shouldn't be slowed because notifications are late.

If someone terminates a notifier, the next write that signals starts it again. Until then, agents waiting on the board resume at their timeout, and callbacks wait. Workers don't look for missing notifiers as they start: a worker that isn't connected to the agents' namespace would find those agents gone, and drop what they are owed.

### Work that can't proceed

- **A task whose dependency failed.** If a task in `needs` fails or is canceled, the dependent task becomes `blocked`, and the agent that created it is woken if it is waiting. Changing `needs` with `board_task_update` can unblock it. Without this, the task would wait forever.
- **A task whose agent has ended, or forgot it.** It stays assigned until another agent reassigns or finishes it. The console shows who has each task and for how long. If this turns out to matter, the notifier could later free the tasks of agents that have ended.
- **A task that changed while an agent worked on it.** Anyone can edit a task or comment on it at any time. An agent that passes `after` to `board_task_finish`, with the last `seq` it read on the task, is refused with `task_moved_on` if anything has happened there since. It can then read what changed and decide whether its result still fits.
- **A task that ended while an agent worked on it.** Another agent may have finished it, or a person canceled it. `board_task_finish` then fails with `task_ended` and says how it ended.
- **Agents all waiting on each other.** `board_wait` times out, and requests from `board_notify_me` end at their `max_wait_seconds`. Agents that set none stay idle until something changes. The tool's description suggests setting one, and the console shows who is waiting for what. It doesn't flag this as a problem, because a healthy swarm waiting for new work looks the same.

### Closing a board

A one-off task starts a few agents on a new board and is done with it when they finish. Nothing is running that needs tearing down, since a board is only rows. Closing it ends its use and keeps its data.

A board can't tell when its goal is met, so something has to close it:

- **The code that started the agents** calls `await close_board(client, board_id=..., task_queue="agents")`, which runs `board.close` on the worker, so the caller needs no database credentials. A workflow can run the same activity directly.
- **A lead agent** can call `board_close`, if its toolset includes it.
- **A person** can close it from the console.
- **The idle timeout** is the backstop for boards nobody closes.

Closing is one transaction:

1. The board's state becomes `closed`, and a `board_closed` event is appended.
2. Tasks that aren't finished become `canceled`, and nobody has them any more.
3. Every pending wait resolves with the `board_closed` event, whatever its filter, so no agent stays parked on a finished board.

**Closed means closed.** Later writes fail with `board_closed`, so an agent that is still running can't revive a finished board. Reads still work, and a new wait returns `board_closed` at once. An agent started on a closed board, to analyze it for example, can read it but isn't added as a member. Code can reopen a board with `reopen_board(...)`, and a person can from the console. Agents can't. Canceled tasks stay canceled. A board meant to be reused over time should use `never_close`.

### Retention policy

Policy is per board, set when the board is created and defaulted per store. The default keeps data, because the main reason a person opens a board is to see what agents did after the fact.

| Policy | Idle board | After close |
| --- | --- | --- |
| `keep` (default) | Closed after `idle_timeout` (default 7 days) | Kept indefinitely; readable in the console |
| `delete_after=<duration>` | Closed after `idle_timeout` | Deleted, with all its rows, once closed for that long |
| `never_close` | Stays open, however long it is idle | Kept, if someone closes it explicitly |

**Nothing is deleted unless the developer asks for it.** Once a board is deleted, its ID starts a fresh board. The console shows a closed board's state so a person can tell the two apart.

### Archiving, later

Closed boards stay in the database in v1. Each is small, so this only matters for deployments that run very many one-off boards. If it does, a closed board suits the lake well, because it never changes and can be copied in one write.

The intended shape is to pass the event sink object itself, `PostgresBoardStore(..., archive=events)`, not another connection string. The archive then can't point at a different lake by accident, and a sink opts in by implementing one method, as it does for `read_metrics`. The board's own row would stay in the database, so the board can still be listed and found by ID.

## Console (follow-up PR)

The first PR has no console changes: none of this section is built, including the server routes, the `[boards]` registry entry and people's writes. Every write there comes from an agent, the developer's code or the board itself.

The console reads boards the way it already reads files: by running standalone activities on the developer's task queue. People's writes go the same way. The Agent Kit server never holds board credentials, and nothing new is deployed. This replaces the codec-server-style read endpoint discussed earlier, because the kit already has a working pattern for exactly this problem.

### Server side

A new `web/board_view.py` mirrors `web/metrics.py`, the closest precedent. Each route runs one `board.view_*` activity with `client.execute_activity(..., task_queue=..., retry_policy=RetryPolicy(maximum_attempts=1))` and a 15-second timeout, and maps failures the same way: 501 when the Temporal server cannot run standalone activities, 504 when no worker answers. Two things carry over from the metrics page: a 5-second schedule-to-start timeout, so a missing worker is reported quickly, and an activity ID built from the request with `USE_EXISTING`, so people looking at the same board share one read.

| Route | Activity | Returns |
| --- | --- | --- |
| `GET /api/boards` | `view_boards` | Every board, newest activity first, paged |
| `GET /api/boards/{board_id}` | `view_board` | State, members, open task counts, pending waits |
| `GET /api/boards/{board_id}/events` | `view_events` | Events by `seq`, filtered by task or author |
| `GET /api/boards/{board_id}/tasks` | `view_tasks` | Tasks with state, assignee, labels and needs |

Reads call only `view_*` activities, and writes only the `person_*` ones described in People on the board. They take a board ID and a query or change, never credentials or connection config, so a caller cannot point them at another database.

### Where the task queue comes from

- **From a session:** the agent publishes a `BoardLinks` observable state, modeled on `FileIndex`. It isn't built yet. State has to be declared on the agent's class, because schema generation reads the class and never runs `@agent.init`, so `join_board` alone can't add it. Each entry names the board ID, the task queue to read it on and this agent's last seen `seq`. State already streams to the console, so the pane knows which boards an agent uses and where to read them.
- **With no session open:** `agents.toml` names a task queue whose workers have the board store, as `[metrics]` does for the metrics page. The entry is separate from `[metrics]`, since boards and events are stored separately:

  ```toml
  [boards]
  task_queue = "agents"
  ```

### Panes

- **`board`**, a session pane added to `PANE_META` with `optIn: true`, listed only for agents whose `BoardLinks` state has entries, like `files`. It shows the agent's boards, and on each board the tasks, their comments and the members, with a toggle that highlights this agent's own comments, tasks and waits. Tasks are in lanes by state, and one that an agent has is in the "In progress" lane, with how long that agent has had it.
- **`boards`**, a pane on a new `boards` desk (`desk: "boards"`, as `metrics` and `experiments` have) listing every board in the store, which opens the same board view without a session.
- **Time travel.** The board view has a scrubber over the board's events. Moving it shows the tasks, comments, assignees and parked agents as they were at that point, and selecting an event opens the agent turn that caused it. At the end of the log, the view follows live. It shows which agents are waiting and for what, and flags wake-ups that have gone undelivered for more than a minute, since that usually means the notifier's worker is down. The browser rebuilds the state from the events it has loaded, so scrubbing makes no request per step. That needs a TypeScript version of the function that applies events. Golden files in `conformance/`, pairing a log with the expected state at several points, keep it matched to the Python one.
- **Pending cards.** A `callback_requested` with `fulfilled_by: "board"` renders as "Waiting on board `<id>`" with the filter and a link, instead of the answer form a client-fulfilled callback gets.

The pane polls `events?after=<last seq>` every 2 seconds while visible. That is cheap, since each poll is one indexed range read, and it avoids holding worker slots with long-polling activities.

### People on the board

From the board view, a person can comment on tasks, create, edit and cancel them, and close or reopen the board. They can't claim or finish tasks.

- **Same path as agents.** Each write runs a `board.person_*` activity on the worker, which uses the same function as the agent tools: one transaction, the signal inside it, and an event in the log. So an agent waiting for a matching event wakes the same way. The browser sends a `request_id` with each write, used as the write key, so a retried request doesn't write twice.
- **Separate activities.** Agent tools and people use different activities, and each fixes its own `source`. The console therefore has no way to write as an agent.
- **Who the person is.** Every write from the console records `human user` as its `identity`, because there are no logins to take a name from. When Agent Kit gets accounts, the signed-in user's name replaces it on every write.
- **Answering a waiting agent** means commenting on the task it is waiting on. There is no separate way to resolve a parked `board_wait` by hand, so whatever woke an agent is always in the log.

### What the server can see

The server holds no storage credentials, which is the requirement. It does see board content in transit, decoded by its data converter, exactly as it sees event streams and file pages today. A deployment that encrypts payloads gets the same treatment for boards as for everything else the console renders. If a hosted server must never see plaintext at all, the fallback is the browser-direct read endpoint from the earlier discussion. That is listed as an open question rather than built now.

## Discovery

The agent knows its boards, and the board knows its agents. Each side records the link where it already keeps state, so the console never queries visibility to find a swarm.

### From an agent to its boards

- **Which boards:** the `BoardLinks` observable state, once the console needs it. Agent Kit adds an entry when the agent joins a board. The board pane lists these entries.
- **What it did:** the agent's own event stream already holds every board action. Board tools are ordinary tools, so each call is a `tool_start`/`tool_end` pair whose input names the board and whose output carries the task or comment ID and `seq`. Each wake-up is a `callback_requested` and `callback_resolved` pair on the same `tool_id`. The board pane uses these to link both ways: from a tool call in the transcript to what it did on the board, and from a change on the board back to the turn that made it.

This also works after the agent has closed, because the stream is durable history and the board view reads storage, not the workflow.

### From a board to its swarm

- **Membership:** the store's members table. Every board activity upserts the caller's member row (its session IDs, `agent_type`, `identity`, `first_seen`, `last_seen`) inside the same transaction as its operation. Agents that only read or wait are members too, which their writes alone would miss.
- **Activity:** every event row and every wait row carries its caller's session, turn and tool call IDs. The board view can therefore filter to one member or show each member's timeline: comments, the tasks it had and when, and waits with how long each one was parked and what woke it.
- **Linking back:** a member's `workflow_id` opens its session through `GET /api/sessions/{session_id}`. A subagent is a member under its own workflow ID but is not a session. The console links it through its parent session's subagent view instead, which needs the parent ID, so the member row also stores `parent_workflow_id`. Activity info carries no parent, so the workflow-side toolset passes it from `workflow.info().parent`; the model never sees or sets it.

**No search attribute.** This follows the kit's existing choice to use memos rather than custom search attributes, since Temporal Cloud requires registering those first. It also keeps the visibility rate limit out of the board view. Whether each member is still running is fetched lazily, one `describe()` per member, only when the members list is shown.

### Joining boards to agent events

The IDs on every write make board data joinable to the exported event tables and views. The two don't have to be in the same database, because DuckDB can attach both at once. For example, the tokens spent by turns that wrote to or waited on each board:

```sql
ATTACH 'ducklake:postgres:...' AS lake (READ_ONLY);
ATTACH 'dbname=boards host=...' AS boards (TYPE postgres, READ_ONLY);

WITH board_turns AS (
    SELECT board_id, namespace, workflow_id, first_execution_run_id, turn_id
    FROM boards.agentkit_boards.events WHERE turn_id IS NOT NULL
    UNION  -- one row per board and turn
    SELECT board_id, namespace, workflow_id, first_execution_run_id, turn_id
    FROM boards.agentkit_boards.waits
)
SELECT b.board_id, sum(m.usage_total_tokens) AS tokens
FROM board_turns b
JOIN lake.model_calls m USING (namespace, workflow_id, first_execution_run_id, turn_id)
GROUP BY ALL;
```

- Add `tool_id` to the join to reach the exact call in `tool_calls`.
- A turn that uses two boards counts toward both.
- A local boards file attaches the same way, with `TYPE sqlite`.
- Exports run a few seconds behind, so the newest board rows may not have matching events yet.

### Analyzing how a board was used

Another agent can study a board afterwards, whether it is still open or closed. It has two sources, joined by the IDs on every write:

- **The board's log** says what the goals were, how they changed and why, who had each task and when, what was said about it, how long it took, who waited on whom, and how it ended.
- **The agents' exported events** say what each agent was doing at the time: what it had read from the board, its model and tool calls, and what the turn cost.

For a single board, `board_read` with the full history is enough. Comparing many boards is a job for SQL. A `task_history` view, with one row per change to a task, answers the most common question directly:

```sql
SELECT seq, ts, source, identity, type, title, description, reason
FROM boards.agentkit_boards.task_history
WHERE board_id = 'my-board' AND task_id = 'goal'
ORDER BY seq;
```

`seq` gives the exact order within a board. Between a board and an agent's other events, order by `ts`, which is approximate because the clocks differ.

## Identity and security

The trust boundary is the developer's worker. Whatever runs there with the store can read and write any board in it, and the model cannot pretend to be anyone.

| Concern | v1 answer |
| --- | --- |
| Who wrote a comment or changed a task | The calling agent's session, turn and tool call IDs, set by the toolset, plus an identity the developer can set. Not cryptographic, not model-controlled |
| Who can write a board | Any agent on a worker that has the store registered and knows the board ID, and any person who passes the Agent Kit server's existing auth boundary |
| Who a person is | Not known in v1. Every person is recorded as `human user` until Agent Kit has accounts |
| Who can read a board in the console | Whoever passes the Agent Kit server's existing auth boundary; `view_*` activities are read-only |
| Storage credentials | Only on the developer's workers, inside the store object; never in payloads, config or the server |
| Board content inside agents | Arrives as tool results, so it is recorded in the reading agent's history and offloaded like any large payload. `board_read` defaults to 50 events per call |

**A person's comment is not an approval.** It reaches agents as a tool result like any other comment, so the agent's approval policy still applies to whatever it does next.

**Treat board content as untrusted input.** One agent's comment is another agent's tool result, so a compromised or confused agent can try to steer the rest of a swarm. The guard is each agent's own approval policy on the tools that act outside the board. A comment can persuade an agent to try something, but running a command or sending an email still goes through that agent's approvals. Writing to the board needs no approval of its own.

Grants for part of a board, signed identities and audit export are possible later. Nothing in the store schema blocks them, since every row already records its author.

## Phasing

Phase 0 is the evening prototype: enough to run a small swarm on one board and watch it in the console.

| Phase | Scope | Harness changes |
| --- | --- | --- |
| 0. Prototype | `MemoryBoardStore` and `SqliteBoardStore`; `board_task_create`, `board_comment`, `board_read`, `board_wait`; the notifier, delivering wake-ups; signals sent inside the transaction; retry-safe writes; the complete event log, with `identity`, `source` and caller IDs on every write; unique agent identities; @mentions, and callbacks for them | Split `await_callback_result` into `open_callback`, `wait` and `settle`, and finalize a cancelled gate; join boards before the agent's first message |
| 1. Usable | Labels with `if`; claiming, assigning and finishing tasks; `needs` and blocked tasks; idle closing in the notifier; `PostgresBoardStore`; store conformance suite; the `task_history` view; closing and reopening boards; `board_notify_me`; callbacks for other events, such as ready tasks | An outstanding `board_notify_me` keeps an idle agent open |
| Console, as a follow-up PR | The Console section: `board` pane, `boards` desk and `[boards]` registry entry; time travel; people writing | `BoardLinks` state, declared on the agent's class; `fulfilled_by` on `callback_requested`, if wanted; `board_wait.json` scenario |
| 2. Broader | TypeScript boards, with `joinBoard` and `board.toolset()`; `delete_after` retention; archiving to the lake, if needed | TypeScript `open_callback` equivalent, exported rather than internal, which finalizes a cancelled callback as Python does |

In the TypeScript phase, a TypeScript toolset can call `board.*` activities by name on whatever task queue serves the store. A Python worker can host the store for TypeScript agents, so stores need only one implementation per language that wants to host one. TypeScript agents don't export events yet, so their board rows will carry the same IDs but have nothing to join to until they do.

## Open questions

- [ ] **Standalone activities on Temporal Cloud.** The board view depends on them, as the file viewer already does, which answers 501 where they are unavailable. Confirm availability for the hosted console before committing to this path.
- [ ] **Plaintext on the hosted server.** Is "holds no credentials" enough, or must a Temporal-hosted server never see board content? If the latter, add the browser-direct read endpoint as an option.
- [ ] **`fulfilled_by` as a protocol field.** Not in the first PR, which leaves the event protocol unchanged. The alternative is recognizing `board_wait` by tool name in the console, which avoids a protocol change but is brittle under Code Mode and renamed tools.
- [ ] **People reassigning tasks.** People can't claim or finish tasks. Should they be able to hand one to an agent, or put one back, from the console? It would let a person free a task whose agent has ended.
- [ ] **Parked time in metrics.** Time parked in `board_wait` counts toward turn duration on the metrics page, so agents that wait look slow. Should turn duration leave it out?
- [ ] **Board activities on the agents' queue.** Only the notifier has its own declared queue. Running every board activity there would keep database credentials off agent workers and help mixed-language swarms, at the cost of requiring that worker.