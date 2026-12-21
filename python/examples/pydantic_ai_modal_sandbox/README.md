# Pydantic AI agent with a Modal sandbox

This example gives a Pydantic AI coding agent a Modal sandbox as its workspace.
The agent creates the sandbox at startup and uses its `read_file` and `write_file`
tools to work with files inside it. Modal expires the sandbox after ten minutes.

## Run the agent

If needed, copy `.env.example` to `.env.local` at the repository root. Set
`OPENAI_API_KEY` in `.env.local`. Use an existing Modal SDK profile, or set
`MODAL_TOKEN_ID` and `MODAL_TOKEN_SECRET` in `.env.local`. The agent creates
the `temporal-agent-harness-sandbox` app if needed.

From the repository root, start Temporal with `just temporal`. Then run
`just dev pydantic_ai_modal_sandbox` in another terminal. Open
<http://localhost:8000> and select **Pydantic AI Modal Sandbox**. Try asking the
agent to write a small Python function to a file in its sandbox.

## Run the evals

The evals ask the agent to write `/root/slugify.py`, a Python helper that turns
page titles into URL slugs. After the agent closes, the evaluator reopens the
same sandbox by name, copies in `check_slugify.py`, and runs it against the
file the agent wrote.

With Temporal running and the same credentials configured, start the live
evals explicitly from the repository root.

```sh
cd python/examples/pydantic_ai_modal_sandbox
just evals
```

The evals pass when the module handles capitalization, separators, digits,
and empty input. For example, `slugify("Nightly Build #42")` should return
`"nightly-build-42"`. A missing file, invalid Python, or incorrect result fails
the check.
