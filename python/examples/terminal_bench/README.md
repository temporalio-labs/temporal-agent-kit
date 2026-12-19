# Terminal-Bench dataset experiment

Run the `CodingAgent` on Cargo Flight Dispatch from a pinned Terminal-Bench
commit with two Claude model variants. The worker loads the original task through
`GitHubDatasetLoader`. `ExperimentBuilder.from_dataset` maps its `instruction.md`
into the agent's typed input. `CargoFlightDispatchEvals` registers for the task's
Harbor name.

The agent creates a named Modal sandbox from `AgentConfig.task_setup`. Pydantic
AI runs on the worker and its shell tool executes in that sandbox. The model
credentials stay on the worker. The experiment gives the agent and its
evaluator the same per-trial UUID. Agent Kit applies the setup, agent, and grading
deadlines from `task.toml`. The agent also stops after 60 model requests.

After the agent workflow closes, the evaluator attaches to that sandbox,
restores the reference input data and reruns the submitted planner. It grades
the output against the converted upstream checks. The evaluator returns the
binary reward and grading output. The suite passes when the reward is 1, and
the evaluator terminates the sandbox after scoring. Modal expires a sandbox if its trial ends before grading.
The [converted checks and fixtures](cargo_flight_dispatch/) come from
Terminal-Bench under the [upstream license](TERMINAL-BENCH-LICENSE).

The pinned reference selects one task because this example ships one converted
suite. Additional tasks need their own suite. This example uses a
single-container Modal workspace. The grader shares the workspace and network
policy with the agent. It installs pytest and any dependencies declared by the
submission. For official Terminal-Bench scores, use the upstream verifier.

## Run the example

Install the Temporal CLI, authenticate with Modal, and set
`ANTHROPIC_API_KEY`. For an Anthropic-compatible gateway, set
`ANTHROPIC_BASE_URL` and `ANTHROPIC_AUTH_TOKEN` on the worker.

From the repository root:

```sh
bazel run //python/examples/terminal_bench:run
```

The command starts a local Temporal server and prints the experiment result as JSON.
The worker uses a named Modal app, `tak-terminal-bench` by default. Set
`TAK_TERMINAL_BENCH_MODAL_APP` to use a different app.
