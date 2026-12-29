# Datasets for agent experiments

> Status: **built** in the SDK and the experiment workflow. The console opens a dataset experiment
> and reads an unsupported trial as not run, but shows neither the dataset nor the reason. That, and
> starting one from the console or `POST /api/experiments`, is a follow-up. Builds on
> [`parameterized-eval-suites.md`](parameterized-eval-suites.md) and
> [`experiment-progress-stream.md`](experiment-progress-stream.md).

An experiment can run the tasks of a dataset kept in a folder or a GitHub repository. The
experiment names the dataset; the experiment's worker loads it.

## The problem

Tasks written with `ExperimentBuilder.task(...)` live in the experiment's code. A benchmark such as
Terminal-Bench is a repository of task folders, each with a prompt, a sandbox to build and time
limits of its own. Copying those into Python loses the link to the version they came from, and every
agent that runs them needs its own copy.

## Goals and anti-goals

Goals:

- **One dataset, any agent.** A dataset says what each task asks and what running it takes. It names
  no agent and no handler.
- **Harbor's task folders load unchanged.** `instruction.md`, `task.toml` and `environment/` mean
  what they mean there. A prompt-only task is a folder with an `instruction.md`.
- **Catch a dataset's mistakes before the first trial, all at once.** The error names each broken
  task.
- **Run what the agent can run.** A task that needs a GPU doesn't stop an agent without one from
  running the others.

Anti-goals, ruled out on purpose:

- **No picking tasks from a dataset.** A subset is a new dataset with its own name, so two results
  that name the same dataset cover the same tasks.
- **No mixing a dataset with inline tasks.** `DatasetExperimentBuilder` has no `task()`.
- **No provisioning.** The agent creates its own sandbox. The experiment passes it the task's
  settings and the trial's UUID.

## Design overview

```python
request = (
    DatasetExperimentBuilder(
        DatasetRef(uri="github://acme/agent-evals@<full commit SHA>/support"),
        agent=SupportAgent,
        handler=SupportAgent.ask,
        agent_task_queue="support",
        default_eval_suite=ShortAnswerEvals,
        default_eval_task_queue="support-evals",  # optional
    )
    .variant(AgentVariant(id="baseline"))
    .build()
)

# On the experiment's worker
AgentKitPlugin(dataset_loader=GitHubDatasetLoader())
```

`build()` returns the same `AgentExperimentInput` that inline tasks do:

```json
{
  "agent": "SupportAgent",
  "agent_task_queue": "support",
  "tasks": {
    "dataset": {"uri": "github://acme/agent-evals@<full commit SHA>/support"},
    "handler": "ask",
    "instruction_field": "text",
    "init_data_fields": []
  },
  "default_eval_suite": "ShortAnswerEvals",
  "default_eval_task_queue": "support-evals",
  "variants": [{"id": "baseline"}]
}
```

- **`tasks` is a list of tasks, or a dataset to load them from.** One field holds either, so a
  request can't have both or neither. With a dataset it also says how this agent takes each task,
  which the builder reads from the agent class: the handler, the one string field of its input, and
  the fields of its init data.
- **A task's sandbox reaches the agent in its init data**, in a field named `sandbox`. It is a
  `SandboxConfig` with the task's `[environment]`. The `user`, `network_mode` and `allowed_hosts` in
  `[agent]` describe the sandbox too, so they go in it, and replace the `[environment]`'s as they do
  in Harbor. A production agent takes its sandbox the same way.
- **A dataset's other `[agent]` fields fill the agent's init data by name.** An agent built for
  production needs no field that only an experiment sets. A field the agent doesn't have is ignored,
  so the dataset still runs with any agent. One that a variant also sets is an error.
- **The agent decides which settings matter.** It applies, ignores or refuses each one. The
  experiment itself enforces only the time limits.
- **The handler is typed.** A type checker rejects a handler from another agent class, and the
  builder rejects one that isn't an `@agent.accepts` method with a single string field.
- **The experiment picks the suite, and a task can override it.** A dataset made elsewhere names no
  suite of ours, so the builder takes a `default_eval_suite`, as `ExperimentBuilder` does. A task's
  `[eval]` can name another, and holds the params that differ from task to task.
- **A `Task` has the shape of `task.toml`.** Its `eval`, `environment`, `agent` and `verifier` are
  the file's tables, so the file is validated as a `Task` and an error names the field as its
  author wrote it. Harbor's other tables and `[verifier]` fields are ignored. An unknown field in
  `[eval]`, which is ours, is an error: a misspelled one would score the task the wrong way.
- **The loader is registered on the plugin**, like tools and evaluators. A worker has one.

## Preparation

`AgentExperiment` prepares a dataset before its first trial:

1. `agentkit.eval.read_dataset` returns the manifest: the dataset's name and version, and a
   reference to each task.
2. `agentkit.eval.load_dataset_task` loads each task, up to `max_concurrency` at a time.
3. `agentkit.eval.validate_suite` checks the params of a suite's tasks, once per suite, on the queue
   that suite's worker polls. Only that worker has the suite's code.

Any mistake these steps find fails the experiment with one non-retryable
`DatasetPreparationFailed`:

```text
2 of 7 tasks cannot run
Task 'bad-params': eval suite 'ShortAnswerEvals': max_words: Input should be a valid integer
Task 'no-text': InvalidExperimentTask: instruction.md must contain an instruction
```

A loader raises `ValueError` or `FileNotFoundError` for something a retry can't fix. Anything else
is tried up to three times, each limited by `load_timeout_seconds`. A stop is accepted while the
dataset is being prepared.

The agent isn't asked about a task until its trial runs. An instruction its handler rejects, or an
`[agent]` value of the wrong type, ends that trial as `agent_failed`.

### What history holds

The manifest, and each loaded `Task` once: its instruction, params, sandbox settings and limits.
Files in `environment/` never enter history; `SandboxConfig.sandbox_files_uri` names their folder.

An earlier plan kept only task IDs and digests in history and loaded each task again in its trials.
Loading once is simpler and records what each trial was asked, even for a folder that changes
later. The cost is each task's text in history, which inline tasks already pay in the experiment's
input. The plugin's large-payload storage offloads the big ones.

## Tasks the agent cannot run

A valid task can need something this agent doesn't have. That isn't a mistake in the
dataset and says nothing about the agent's quality, so its trials end as `unsupported` with a
`reason`, count neither as passes nor failures, and cost nothing. Only the agent
decides it, by raising `UnsupportedSandbox` in `@agent.setup`, or in an Activity setup calls.

Any other setup error is `agent_failed`, which counts as a failure. An agent that ignores a sandbox it
was asked for isn't detected: it runs the task without one, and is scored on the result.

A task's separate verifier environment is ignored. The agent can't refuse it, since it doesn't see
`[verifier]`, and evaluators open the agent's sandbox.

## Results

`AgentExperimentResult.dataset` and the experiment's memo hold a `DatasetIdentity`: the `uri`,
`name` and `version`. A GitHub `uri` holds the commit SHA, so the result alone says what ran. A
folder's doesn't pin its contents; see [Open questions](#open-questions).

## Alternatives considered

| Alternative | Why not |
| --- | --- |
| `ExperimentBuilder.from_dataset(...)` | A constructor on one class that returns another. `ExperimentBuilder` is generic over the default suite's params, which type its `task()` calls. A dataset experiment has none. |
| Loading tasks in `build()` | The caller may not have the dataset, or the loader. A reference also works unchanged from any client. |
| Loading each task at its first trial | A broken task shows up partway through a run that has already cost money. |
| The handler in the dataset | Ties the dataset to one agent's method names. |
| Failing the experiment on a task the agent can't run | One GPU task would keep every agent without a GPU from running the rest. |
| Scoring such a task as a failure | Mixes what the agent can't be given with what it got wrong. |
| The sandbox and `[agent]` settings on `AgentConfig` | `AgentConfig` holds only what every agent supports, and many have no sandbox. The cost of init data is that an agent has to name its field `sandbox`. |
| Telling the agent its `timeout_sec` | It can read `workflow.info().execution_timeout`, which Temporal enforces. |
| All of `[agent]` in one init data field | A production agent would carry a field that only experiments set. |
| A default suite in `dataset.toml` | Datasets made elsewhere don't have one, so the builder needs a default anyway. The cost is that two experiments can score one dataset differently; each one's input records its default suite. |

## Compatibility and migration

| Change | Who is affected | Migration |
| --- | --- | --- |
| `AgentExperimentInput.tasks` is a list of tasks or a `DatasetTasks` | Code that reads an experiment's input | Check which one it holds |
| `TrialOutcome` gains `unsupported` | Code that matches every outcome | Handle it, and leave it out of pass rates |
| `experiment_preparing` can come before `experiment_started` | Readers of the event stream | Ignore it, or show that the dataset is being prepared |
| `ExperimentSummary.tasks` is 0 until a dataset is prepared | Readers of the memo | Treat 0 as not known yet |
| Suites are checked by `agentkit.eval.validate_suite` | Workers that run only suites | Upgrade them before running a dataset that uses their suites |

## Open questions

- **Scoring with a task's own tests.** Harbor keeps each task's checks in its `tests/` folder. A suite
  isn't told which task it scores or where that folder is, so one suite can't run them for a whole
  dataset such as Terminal-Bench.
- **A digest for folders.** Two results from the same folder can't be told apart when its files
  changed in between. History holds the instructions but not the contents of `environment/`. A
  digest over the task folders would close this for every loader.
- **An agent per variant.** How the agent takes a task would move to the variant with `agent`, and a
  task could be unsupported for one variant and not another.
- **Sandbox teardown.** Evaluators open the sandbox after the agent closes, so the agent can't stop
  it. [#389](https://github.com/temporalio-labs/temporal-agent-kit/pull/389) proposes a hook that
  runs once a trial is scored.
- **Very large datasets.** An experiment holds every trial in one workflow. A set of thousands of
  tasks may need to continue as new.

## Files

- `python/temporal_agent_kit/evals/datasets/`: `DatasetRef`, `DatasetManifest`, `TaskRef`, `Task`,
  the `DatasetLoader` interface, and the folder and GitHub loaders.
- `python/temporal_agent_kit/evals/dataset_activities.py`: the Activities that call the loader.
- `python/temporal_agent_kit/evals/eval_suite_activities.py`: the Activity that checks a suite's
  params.
- `python/temporal_agent_kit/evals/experiment_builder.py`: `DatasetExperimentBuilder`.
- `python/temporal_agent_kit/evals/agent_experiment.py`: the wire input, preparation, and trials.
- `python/temporal_agent_kit/sandbox.py`: `SandboxConfig` and `UnsupportedSandbox`.
- Tests: `python/tests/plugin/test_dataset_experiments.py`, `test_dataset_folders.py`,
  `test_dataset_github.py`.
