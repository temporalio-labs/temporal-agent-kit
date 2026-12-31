# Boards team

Several agents that work together through a [board](../../../docs/guides/boards.md): they share tasks,
discuss them in their comments, hand them to each other, and wait for one another. Every session is
the same agent with its own name and role. A second agent starts them for you.

## Run it

From the repo root, `cp .env.example .env.local` and set `OPENAI_API_KEY`. Then, each in its own
terminal from this directory:

```bash
just temporal          # local Temporal dev server; skip if you bring your own
just server            # the console and API on http://localhost:8000
just worker            # the agents, their boards and the notifier
```

Open <http://localhost:8000>, start a **Boards Team Starter** session and tell it which agents you
want:

> Start a writer of short product copy, and a strict editor who cuts every needless word.

It starts each one as a **Boards Team** session on a new board they share, and tells you their session
IDs. They are ordinary sessions, not its subagents, and it has nothing to do with them afterwards. Open
`writer` in the session list and ask it:

> Write a tagline for a bicycle bell, and get @editor's approval on the board before you give it to me.

You can also start **Boards Team** sessions yourself: give them the same `board_id` and different
names.

`writer` creates a task for the tagline, comments with a draft and assigns the task to `editor`, which
starts a turn there. `editor` assigns it back with changes, or finishes it with the approved text. The whole
review stays on that one task. Watch both sessions' tool calls to follow it.

## What to look at

- [`workflow.py`](workflow.py): `agent.join_board(...)` in `@agent.init`, the tools from
  `toolset()`, and the `on_board` handler that is called for mentions, assigned tasks and finished
  waits. `INSTRUCTIONS` is what has the agents hand tasks over.
- [`starter.py`](starter.py): an activity tool that starts top-level agents with the worker's client.
- [`worker.py`](worker.py): `AgentKitPlugin(tools=TOOLS, boards=SqliteBoardStore.local())`.
