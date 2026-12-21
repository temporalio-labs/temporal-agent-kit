"""Read dataset task references and load their inputs on the experiment worker."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from temporalio import activity
from temporalio.exceptions import ApplicationError

from temporal_agent_kit.evals.agent_experiment import (
    ExperimentDataset,
    ExperimentTask,
    LoadedTask,
    TrialSettings,
)
from temporal_agent_kit.evals.datasets import (
    LOAD_DATASET_TASK_ACTIVITY,
    READ_DATASET_ACTIVITY,
    DatasetLoader,
    DatasetManifest,
    DatasetRef,
    TaskRef,
)
from temporal_agent_kit.evals.eval_workflow import EvalSuite, _resolve_suite_checks, _suite_spec
from temporal_agent_kit.evals.suite_params import _decode_params


class DatasetActivities:
    def __init__(self, loader: DatasetLoader, suites: list[type[EvalSuite[Any]]]) -> None:
        self._loader = loader
        self._suites = dict(_suite_spec(suite) for suite in suites)

    @activity.defn(name=READ_DATASET_ACTIVITY)
    async def read(self, ref: DatasetRef) -> DatasetManifest:
        async with _loading("InvalidExperimentDataset"):
            manifest = await self._loader.read_dataset(ref)
            if not manifest.tasks or len({task.id for task in manifest.tasks}) != len(manifest.tasks):
                raise ValueError("Dataset must contain a nonempty list of unique task IDs")
            return manifest

    @activity.defn(name=LOAD_DATASET_TASK_ACTIVITY)
    async def load_task(
        self, dataset: ExperimentDataset, ref: TaskRef, default_suite: str | None
    ) -> LoadedTask:
        async with _loading("InvalidExperimentTask", prefix=f"Task {ref.id!r}: "):
            task = await self._loader.load_task(ref)
            if task.id != ref.id:
                raise ValueError(f"loader returned task {task.id!r}")
            suite = task.eval_suite or default_suite
            if suite is None:
                raise ValueError("no eval suite selected")
            if suite not in self._suites:
                raise ValueError(f"eval suite {suite!r} is not registered on this worker")
            declaration = self._suites[suite]
            _resolve_suite_checks(declaration, _decode_params(declaration.params, task.eval_params))
            return LoadedTask(
                task=ExperimentTask(
                    id=ref.id,
                    handler=dataset.handler,
                    payload={dataset.instruction_field: task.instruction},
                    eval_suite=suite,
                    eval_params=task.eval_params,
                ),
                settings=TrialSettings(
                    sandbox=task.sandbox,
                    agent_timeout=task.agent_timeout,
                    verifier_timeout=task.verifier_timeout,
                ),
            )


@asynccontextmanager
async def _loading(error_type: str, prefix: str = "") -> AsyncIterator[None]:
    async def heartbeat() -> None:
        while True:
            activity.heartbeat()
            await asyncio.sleep(10)

    timer = asyncio.create_task(heartbeat())
    try:
        yield
    except (FileNotFoundError, ValueError, OverflowError) as exc:
        raise ApplicationError(f"{prefix}{exc}", type=error_type, non_retryable=True) from exc
    finally:
        timer.cancel()
        await asyncio.gather(timer, return_exceptions=True)
