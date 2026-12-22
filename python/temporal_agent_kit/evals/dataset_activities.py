"""Read dataset task references and load their inputs on the experiment worker."""

from inspect import signature
from typing import Any, get_type_hints

from pydantic import JsonValue, TypeAdapter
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


class DatasetActivities:
    def __init__(self, loader: DatasetLoader[Any]) -> None:
        self._loader = loader
        [parameter, *_] = signature(loader.load_task).parameters
        annotations = get_type_hints(loader.load_task)
        self._task_ref = TypeAdapter(annotations.get(parameter, TaskRef[JsonValue]))

    @activity.defn(name=READ_DATASET_ACTIVITY)
    async def read(self, ref: DatasetRef) -> DatasetManifest[Any]:
        try:
            manifest = await self._loader.read_dataset(ref)
            if not manifest.tasks or len({task.id for task in manifest.tasks}) != len(manifest.tasks):
                raise ValueError("Dataset must contain a nonempty list of unique task IDs")
            return manifest
        except (FileNotFoundError, ValueError, OverflowError) as exc:
            raise ApplicationError(str(exc), type="InvalidExperimentDataset", non_retryable=True) from exc

    @activity.defn(name=LOAD_DATASET_TASK_ACTIVITY)
    async def load_task(
        self, dataset: ExperimentDataset, ref: TaskRef[JsonValue], default_suite: str | None
    ) -> LoadedTask:
        try:
            task = await self._loader.load_task(self._task_ref.validate_json(ref.model_dump_json()))
            if task.id != ref.id:
                raise ValueError(f"loader returned task {task.id!r}")
            suite = task.eval_suite or default_suite
            if suite is None:
                raise ValueError("no eval suite selected")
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
        except (FileNotFoundError, ValueError, OverflowError) as exc:
            raise ApplicationError(
                f"Task {ref.id!r}: {exc}", type="InvalidExperimentTask", non_retryable=True
            ) from exc
