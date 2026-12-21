# Evaluate a Pydantic AI agent in its Modal sandbox

This example follows the Modal coding-agent trial described in
[#389](https://github.com/temporalio-labs/temporal-agent-kit/pull/389).
The agent writes `/root/slugify.py`, a Python helper that turns page titles
into URL slugs. The evaluator runs its tests in the same sandbox before the
experiment calls an Activity to terminate it.

## Run the experiment

Start a local Temporal server with `just temporal` from the repository root.
Set `OPENAI_API_KEY` and configure the Modal SDK with credentials for your Modal
workspace. The agent creates the `temporal-agent-harness-sandbox` app if needed.

From the repository root, run the standalone example with its optional Modal SDK.

```sh
cd python
uv run --no-default-groups --group examples --extra experiments --with modal \
  python -m examples.pydantic_ai_modal_sandbox.run
```

The trial passes when the module handles capitalization, separators, digits,
and empty input. For example, `slugify("Nightly Build #42")` should return
`"nightly-build-42"`. A missing file, invalid Python, or incorrect result fails
the check.

In Workflow history, the eval child completes before
`release_modal_trial_workspace` is scheduled. The release Activity treats an
already-absent sandbox as a success. The sandbox also has a ten-minute lifetime
as a bound if the experiment cannot run cleanup.

The agent generates a sandbox name when startup data is omitted. By default,
the agent's teardown terminates the sandbox. The experiment passes
`{"sandbox_id": TRIAL_UUID, "workspace_cleanup": "caller"}` as the variant's
startup data so the agent leaves the sandbox available for grading. The
experiment uses `workspace_cleanup_activity` to terminate it after grading.
