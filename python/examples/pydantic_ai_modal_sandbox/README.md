# Pydantic AI agent with a Modal sandbox

This example gives a Pydantic AI coding agent a Modal sandbox as its workspace.
The agent creates the sandbox at startup and uses its `read_file` and `write_file`
tools to work with files inside it. Modal expires the sandbox after ten minutes.

## Run the evals

The evals ask the agent to write `/root/slugify.py`, a Python helper that turns
page titles into URL slugs. After the agent closes, the evaluator reopens the
same sandbox by name, copies in `check_slugify.py`, and runs it against the
file the agent wrote.

Start a local Temporal server with `just temporal` from the repository root.
Set `OPENAI_API_KEY` and configure the Modal SDK with credentials for your Modal
workspace. The agent creates the `temporal-agent-harness-sandbox` app if needed.

From the repository root, run the evals with the optional Modal SDK.

```sh
cd python
uv run --no-default-groups --group examples --extra experiments --with modal \
  python -m examples.pydantic_ai_modal_sandbox.run
```

The evals pass when the module handles capitalization, separators, digits,
and empty input. For example, `slugify("Nightly Build #42")` should return
`"nightly-build-42"`. A missing file, invalid Python, or incorrect result fails
the check.
