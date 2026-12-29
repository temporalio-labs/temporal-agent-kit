# Terminal-Bench prompt comparison

The baseline uses CodingAgent's original system prompt. The candidate adds instructions for resolving conflicts between limits and planning targets, preserving the output fields, and checking the resulting plan. Both variants use the same Claude model, benchmark task, and verifier. The experiment runs one repetition per variant, on Cargo Flight Dispatch unless you pass another task with `--task`.

`cargo-experiment` loads the task and coordinates the trials. `cargo-agent` provisions a fresh Modal sandbox for each trial and runs the coding agent. `cargo-verifier` runs `RunTaskTests` in the same sandbox and reports the reward and each test. The runner terminates each sandbox when the experiment finishes. Modal also applies a sandbox lifetime limit of 40 minutes.

The GitHub loader reads one task from a pinned commit of [Terminal-Bench](https://github.com/harbor-framework/terminal-bench/tree/4070d6cef56a7d20cb5dc98d5e10ada88a6b9440/tasks).

## One sandbox, two containers

Terminal-Bench tasks set `environment_mode = "separate"`: the tests run in an image of their own and see only the files listed in `artifacts`. This example keeps both in the trial's sandbox, as two containers:

1. The agent works in a container built from the task's `environment/Dockerfile`.
2. To score the trial, `open_agent_sandbox` adds a container built from the task's `tests/Dockerfile`, copies the `artifacts` into it, and runs the tests there.

The second container is a Modal sidecar, which Modal still marks as experimental.

A task that needs Docker Compose or a GPU is reported as unsupported before the agent runs. A task with `[[verifier.collect]]` commands or `artifacts` with options fails when it is scored.

## Run locally

Install `git`, authenticate with Modal, and set `ANTHROPIC_API_KEY` or configure an Anthropic-compatible gateway with `ANTHROPIC_BASE_URL` and `ANTHROPIC_AUTH_TOKEN`. Use `--model` if your provider exposes a different model ID.

Start a local Temporal server in one terminal. A database file retains the experiment after the workers exit.

```sh
temporal server start-dev --ip 127.0.0.1 --port 17233 --ui-port 18233 --db-filename /tmp/cargo-temporal.db
```

Serve the Agent Kit console in another terminal. Include `cargo-experiment` because the coordinator runs on a different queue from the registered verifier.

```sh
bazel run //python/temporal_agent_kit/web:cli -- serve \
  --host 127.0.0.1 --port 18080 --temporal-address localhost:17233 \
  --experiment-task-queue cargo-experiment \
  python/examples/terminal_bench/agents.toml
```

Run the experiment, adding `--task <folder name>` for another task, and open **Evals → Experiments** in the console.

```sh
bazel run //python/examples/terminal_bench:run -- --address localhost:17233
```

The runner prints the experiment Workflow ID and the completed trial results. The console provides the results matrix, links to the agent sessions, and each scored check's output. Define or change the dataset's variants in `run.py`.
