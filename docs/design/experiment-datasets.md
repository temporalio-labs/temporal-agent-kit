# Datasets for agent experiments

> Status: **built** in the SDK and the experiment workflow. Starting a dataset experiment from the
> console or `POST /api/experiments` is a follow-up, and so is showing the dataset and the reason a
> task is unsupported in the console. Builds on
> [`parameterized-eval-suites.md`](parameterized-eval-suites.md) and
> [`experiment-progress-stream.md`](experiment-progress-stream.md).

An experiment can run the tasks of a dataset kept in a folder or a GitHub repository. The
experiment names the dataset, and the experiment's worker loads it.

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

`build()` returns the same `AgentExperimentInput` that inline tasks do. Its `tasks` field holds
either a list of tasks or a dataset to load them from:

```json
"tasks": {
  "dataset": {"uri": "github://acme/agent-evals@<full commit SHA>/support"},
  "handler": "ask",
  "instruction_field": "text",
  "init_data_fields": []
}
```

- **The builder works out how the agent takes a task.** It reads the handler, the one string field
  of its input, and the fields of the agent's init data from the agent class.
- **The handler is typed.** A type checker rejects a handler from another agent class, and the
  builder rejects one that isn't an `@agent.accepts` method with a single string field.
- **The experiment picks the suite, and a task can override it.** A dataset made elsewhere names no
  suite of ours, so the builder takes a `default_eval_suite`, as `ExperimentBuilder` does.
- **The loader is registered on the plugin**, like tools and evaluators. A worker has one.

### Every task becomes an `ExperimentTask`

A dataset's tasks are turned into `ExperimentTask`s, the type inline tasks have. From then on the
experiment treats both alike. The type gains three optional fields, `start_data`,
`agent_timeout_seconds` and `eval_timeout_seconds`, so an inline task can set what a dataset's task
can:

```python
experiment.task(
    "travel",
    handler="ask",
    payload={"text": "Plan a trip to Lisbon."},
    start_data={"tone": "formal"},
    agent_timeout_seconds=120,
)
```

A dataset's task fills the same fields from its files:

| In the task's files | In `ExperimentTask` |
| --- | --- |
| `instruction.md` | `payload`, in the handler's one field |
| `[eval]` `suite` and `params` | `eval_suite` and `eval_params` |
| `[environment]`, the `environment/` folder, and `[agent]` `user`, `network_mode` and `allowed_hosts` | `start_data["sandbox"]`, a `SandboxConfig`, if the agent's init data has that field |
| Other `[agent]` fields | The `start_data` field of the same name, if the agent's init data has one |
| `[agent]` `timeout_sec` and `[environment]` `build_timeout_sec` | `agent_timeout_seconds` |
| `[verifier]` `timeout_sec` | `eval_timeout_seconds` |

- **A production agent needs nothing that only an experiment sets.** It takes its sandbox and
  settings as init data either way. A task's field that the agent doesn't have is ignored, so the
  dataset still runs with any agent.
- **The agent decides which settings matter.** It applies, ignores or refuses each one. The
  experiment itself enforces only the time limits.
- **A task and a variant can't set the same `start_data` field.** If the task's value won, the
  variants would no longer differ. If the variant's won, the task wouldn't run as written.
- **`[agent]` sandbox fields replace the `[environment]`'s**, as they do in Harbor.
- **Harbor's other tables and `[verifier]` fields are ignored.** An unknown field in `[eval]`, which
  is ours, is an error: a misspelled one would score the task the wrong way.

### Time limits

A trial is the agent's run and then the eval suite's. Each has its own limit: the task's, or else
the experiment's `default_agent_timeout_seconds` or `default_eval_timeout_seconds`, 300 s each. One
limit for the whole trial would let a slow agent use up the suite's time.

| The task sets | Agent limit | Eval suite limit |
| --- | --- | --- |
| Nothing | 300 s | 300 s |
| `agent_timeout_seconds=120` | 120 s | 300 s |
| `task.toml`: `[agent]` 600 s, `[environment]` build 120 s | 720 s | 300 s |
| `task.toml`: only `[environment]` build 120 s | 420 s | 300 s |

The agent builds its sandbox inside its own run, so the build and the agent share one limit. Time
the build doesn't use is left for the agent.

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

History holds the manifest, and each loaded task once: its instruction, params, sandbox settings and
limits. Loading a task once records what each trial was asked, even for a folder that changes later.
The cost is each task's text in history, which inline tasks already pay in the experiment's input.
The plugin's large-payload storage offloads the big ones.

Files in `environment/` never enter history. `SandboxConfig.sandbox_files_uri` names their folder.

## Tasks the agent cannot run

A valid task can need something an agent doesn't have. That isn't a mistake in the dataset, and it
says nothing about the agent's quality. Its trials end as `unsupported` with a `reason`, count
neither as passes nor failures, and cost nothing. Only the agent decides it, by raising
`UnsupportedSandbox` in `@agent.setup`, or in an Activity setup calls.

Any other setup error is `agent_failed`, which counts as a failure. An agent that ignores a sandbox
it was asked for isn't detected: it runs the task without one, and is scored on the result.

A task's separate verifier environment is ignored. The agent can't refuse it, since it doesn't see
`[verifier]`, and evaluators open the agent's sandbox.

## Results

`AgentExperimentResult.dataset` and the experiment's memo hold a `DatasetIdentity`: the `uri`,
`name` and `version`. A GitHub `uri` holds the commit SHA, so the result alone says what ran. A
folder's doesn't pin its contents; see [Deferred](#deferred).

## Alternatives considered

| Alternative | Why not |
| --- | --- |
| `ExperimentBuilder.from_dataset(...)` | A constructor on one class that returns another. `ExperimentBuilder` is generic over the default suite's params, which type its `task()` calls. A dataset experiment has none. |
| Loading tasks in `build()` | The caller may not have the dataset, or the loader. A reference also works unchanged from any client. |
| Loading each task at its first trial | A broken task shows up partway through a run that has already cost money. |
| The sandbox and `[agent]` settings on `AgentConfig` | `AgentConfig` holds only what every agent supports, and many have no sandbox. The cost of init data is that an agent has to name its field `sandbox`. |
| All of `[agent]` in one init data field | A production agent would carry a field that only experiments set. |
| A default suite in `dataset.toml` | Datasets made elsewhere don't have one, so the builder needs a default anyway. The cost is that two experiments can score one dataset differently; each one's input records its default suite. |

## Deferred

- **Scoring with a task's own tests.** Harbor keeps each task's checks in its `tests/` folder. A
  suite isn't told which task it scores or where that folder is, so one suite can't run them for a
  whole dataset such as Terminal-Bench.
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
