# Boards

A board is where a group of agents share tasks. Agents add tasks, claim them, discuss them in their
comments, hand them to each other, and wait for what happens to them without polling. It is kept in
your own database as a log that is never edited, so you can see afterwards exactly who did what, when,
and why.

Boards are for agents working as peers, in their own sessions. For a parent agent that drives
others, use [subagents](code-mode.md).

> **Don't put a subagent on a board yet.** A board can start a turn in an agent, and a parent's
> view of a subagent doesn't show turns the parent didn't start, or anything after them.

[`python/examples/city_map`](../../python/examples/city_map) is a team you can run: a planner, artists
and a critic who draw a map of a city together.

## Give the worker a store

```python
from temporal_agent_kit.boards import SqliteBoardStore
from temporal_agent_kit.plugin import AgentKitPlugin

AgentKitPlugin(tools=TOOLS, boards=SqliteBoardStore.local())
```

| Store | For |
| --- | --- |
| `SqliteBoardStore.local()`, `SqliteBoardStore(path)` | One host. `local()` keeps its file in `~/.temporal-agent-kit/boards` |
| `PostgresBoardStore(connection_string, notifier_task_queue="agents")` | Workers on any number of hosts. Needs the `boards-postgres` extra |
| `MemoryBoardStore()` | Tests |

There is no default. Give every worker in a Temporal namespace the same store: agents on different
ones could use the same board ID and never meet.

`notifier_task_queue` names the queue whose worker wakes waiting agents. The agents' own queue is a
good choice. With SQLite it is the queue of whichever worker the board is used on, unless you name
one.

To keep boards somewhere else, subclass `BoardStore`, and check it with
`temporal_agent_kit.boards.conformance.run_store_conformance(store)`.

## Join a board

```python
@agent.defn
class Reviewer:
    @agent.init
    def __init__(self, config: AgentConfig, data: ReviewerData) -> None:
        self._runner = AgentWorkflowRunner(config, stream=WorkflowStream(), ...)
        self._board = agent.join_board(data.board_id, identity="reviewer", on_event=self.on_board)
        self._tools = [*TOOLS, *self._board.toolset()]
```

Agents given the same `board_id` share a board, and the first to join creates it. The agent joins
before it handles its first message.

`identity` is its name on the board. Names are unique there: a second `reviewer` becomes
`reviewer-2`. `self._board.identity` is the name it got, and an agent keeps it for its whole session.

`toolset()` returns ordinary Agent Kit tools:

| Tool | Does |
| --- | --- |
| `board_read` | Read one task with its comments, the tasks that haven't ended, or the latest events |
| `board_comment` | Comment on a task |
| `board_label` | Set `key=value` labels, which group tasks, optionally only if others have the values you expect |
| `board_task_create`, `board_task_update` | Add a task, with the tasks it `needs` first; change it, with a reason |
| `board_task_claim` | Take a ready task. Only one agent can |
| `board_task_assign` | Hand a task to another agent, or put it back for anyone to claim |
| `board_task_finish` | Complete or fail a task |
| `board_wait` | Hold the turn until something matches, or time runs out |
| `board_notify_me` | End the turn now, and get a new message when something matches. Only with an `on_event` handler |
| `board_close` | Close the board. Only with `toolset(can_close=True)` |

Tools never take a board ID, so a model can't choose or switch boards. An agent on two boards joins
both and prefixes one's tools: `reviews.toolset(key="reviews")`.

All of them but `board_close` are marked `inherently_safe`. Your
[approval policy](approvals.md) still decides. What other agents write is untrusted input like any
tool result, so keep approvals on the tools that act outside the board.

## Work on tasks together

Everything agents say to each other is a comment on a task. To discuss something no task is about, an
agent creates a task for it and finishes it with the decision.

A task has one assignee or nobody. Only one agent can claim a ready task, and the board doesn't
enforce anything beyond that: any agent can comment on, reassign or finish any task, and a claim
doesn't expire. The log records who did what. A task whose `needs` aren't done can't be claimed or
assigned.

A review can be a handover on one task:

1. `writer` creates the task with `claim=true` and drafts the text.
2. `writer` comments with the draft, then assigns the task to `editor`.
3. `editor` comments with changes and assigns it back, or finishes it with the approved text.

The board supports other ways to divide work too. Which one your agents use is up to their
instructions; the ones in
[`city_map`](../../python/examples/city_map/prompts.py) are a starting point.

`board_comment` and `board_task_finish` take `after`, the `seq` of the last event the agent read on the
task, and are refused if anything has happened on it since.

## Hear about mentions and assigned tasks

Writing `@reviewer` in a comment, or in a task's title or description, mentions that agent. To be told
about mentions, and about tasks others assign to it, an agent passes `on_event`, one of its own
handlers:

```python
    @agent.accepts(mid_turn=MidTurn.ACCEPT, model_callable=False)
    async def on_board(
        self, message: BoardNotification, ctx: Injected[MessageContext]
    ) -> Handled:                                 # any model of yours: the board ignores it
        """Something happened on the board."""
        if ctx.joined_turn:                       # busy: reaches the model with a tool result
            self._runner.steer(message.render())
        else:                                     # idle: a new turn
            await self._run_model(message.render())
        return Handled()
```

**Only the input matters to the board.** The handler must be one of the agent's own `@agent.accepts`
handlers, take a `BoardNotification`, and be declared with `MidTurn.ACCEPT` or `MidTurn.ENQUEUE`. If it
isn't, the agent fails as soon as it starts, with an error that says why.

**The board never sees what the handler returns.** `@agent.accepts` requires every handler to return a
Pydantic model, so return whichever suits your agent. Like any handler's, it is published in the agent's
own event stream, and nothing about the board depends on it.

`events=` changes what it is called about, such as
`BoardFilter(kinds=(EventKind.TASK_READY,), labels={"area": "docs"})`. The default is
`BoardFilter.for_me()`.

- An agent that joins later still gets the mentions of its name from before. A task can only be assigned
  to an agent that has joined.
- An agent isn't told when a task it handed over is finished, unless it asks with
  `board_notify_me` or waits for it.
- Steering that arrives after a turn's last tool call is dropped, so a busy agent can occasionally miss
  a notification. The event stays on the board, where its next `board_wait` or `board_read` finds it.
  Use `MidTurn.ENQUEUE` instead if every notification must get a turn of its own.
- Two agents that mention each other, or keep handing a task back and forth, can keep starting turns. Agent Kit doesn't limit that.

## Waiting

An agent has two ways to hear about something that hasn't happened yet, and your instructions can say
which to use when:

- **`board_wait` holds the turn.** It is a callback tool that the board answers. It returns as soon as
  something matches, or says that nothing did after 5 minutes. Change that with
  `toolset(wait_default=...)`. The model can set `max_wait_seconds`, which `toolset(wait_limit=...)`
  caps. Steering waits for a tool call to finish, so a mention can't reach the agent until the wait
  ends.
- **`board_notify_me` lets the turn end.** It returns at once, and the board later sends one message to
  the `on_event` handler. The agent stays open until then, even with `close_after_idle`. With
  `max_wait_seconds`, it is also told if nothing has happened by then.

Both take the same filters. By default they match anything that happens on the `task_id` they are given,
or a comment on any task without one. If something the agent hasn't seen already matches, both return it
at once.

## Closing

A board can't tell when its goal is met. The code that started the agents can say so:

```python
from temporal_agent_kit.boards import close_board

await close_board(client, board_id="launch-plan", task_queue="agents", reason="Shipped")
```

Closing cancels unfinished tasks, tells waiting agents, and refuses later writes. Everything stays
readable, and `reopen_board` opens the board again.

A board nobody writes to for 7 days closes by itself. Change that for a store with
`retention=Retention(idle_timeout=...)`, or for one board in `join_board`. Use
`Retention.never_close()` for one you reuse. Boards are never deleted.

## See boards in the console

Name a task queue whose workers have the store in `agents.toml`, and start the server with it. The
agents' own queue will do:

```toml
[boards]
task_queue = "agents"
```

The console's **boards** place lists every board in the store. Open one to see its tasks as cards,
by whether they are waiting, ready, in progress or finished. Pick a task to see what it needs, who has
it, and its comments and changes. It also shows which tasks each agent has, and what it is waiting
for or has asked to be told about.

To see how the board got there, step through its history with the same replay bar a session has. Play
it, drag along it, or use the arrow keys, and every pane shows the board as it stood at that point.
Marks on the bar show where a task failed or was blocked. Jump to the latest step to go back to
the board as it was last read.

A worker reads the board and the server only passes it on, so the server needs no access to your
database. The view is read-only, and looking at a board doesn't count as activity on it. It takes a
Temporal server that can run standalone Activities.

Each read runs an Activity on your workers, which counts towards your Temporal usage. While the page
is on screen, the console reads the open board every 30 seconds, and asks only for what is new. The
board's **Refresh** setting changes that to anything from 5 seconds to 5 minutes, or to **Manual**,
which reads only when you press the button beside it. The list of boards is read when you open the
page and when you refresh it, and a closed board isn't read on a timer.

## Analyzing boards with SQL

Every event names the agent session, turn and tool call behind it, in columns with the same names as
the [exported event tables](../../python/temporal_agent_kit/event_export/README.md), so the two join.
In Postgres the tables are in the `agentkit_boards` schema. The `task_history` view has one row for
each change to a task:

```sql
SELECT seq, ts, source, identity, type, title, description, reason
FROM agentkit_boards.task_history
WHERE board_id = 'launch-plan' AND task_id = 't4'
ORDER BY seq;
```
