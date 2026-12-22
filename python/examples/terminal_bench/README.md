# Cargo Flight Dispatch prompt comparison

The baseline uses CodingAgent's original system prompt. The candidate adds instructions for resolving conflicts between limits and planning targets, preserving the output fields, and checking the resulting plan. Both variants use the same Claude model, benchmark task, and verifier. The experiment runs one repetition per variant.

`cargo-experiment` loads the dataset and coordinates the trials. `cargo-agent` provisions a fresh Modal sandbox for each trial and runs the coding agent. `cargo-verifier` validates the registered suite before execution and grades the agent's submitted files in that same sandbox. The evaluator terminates its sandbox after grading. Modal also applies a sandbox lifetime limit.

The task and adapted verifier checks are from [Terminal-Bench](https://github.com/harbor-framework/terminal-bench/tree/main/tasks/cargo-flight-dispatch) under the [upstream license](TERMINAL-BENCH-LICENSE). This example runs the checks in the agent's sandbox once per trial and reports each pytest case as a separate check. The suite verdict is the overall trial result.

## Run locally

Authenticate with Modal and set `ANTHROPIC_API_KEY` or configure an Anthropic-compatible gateway with `ANTHROPIC_BASE_URL` and `ANTHROPIC_AUTH_TOKEN`. Use `--model` if your provider exposes a different model ID.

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

Run the experiment and open **Evals → Experiments** in the console.

```sh
bazel run //python/examples/terminal_bench:run -- --address localhost:17233
```

The runner prints the experiment Workflow ID and the completed trial results. The console provides the results matrix, links to the agent sessions, and each scored check's output. Define or change the dataset's variants in `run.py`.
