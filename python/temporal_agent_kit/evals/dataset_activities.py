"""Read datasets and load their tasks through a ``DatasetLoader``, on the experiment's worker."""

from collections import Counter
from inspect import signature
from typing import Any, get_type_hints

from pydantic import JsonValue, TypeAdapter
from temporalio import activity
from temporalio.exceptions import ApplicationError

from temporal_agent_kit.evals.datasets import (
    DatasetLoader,
    DatasetManifest,
    DatasetRef,
    Task,
    TaskRef,
)
from temporal_agent_kit.evals.eval_workflow import _value_error_message

READ_DATASET_ACTIVITY = "agentkit.eval.read_dataset"
"""The Activity an experiment runs once, on its own task queue, to list a dataset's tasks."""

LOAD_DATASET_TASK_ACTIVITY = "agentkit.eval.load_dataset_task"
"""The Activity an experiment runs for each task, on its own task queue, before any trial."""

# What a loader raises for a dataset or task that is wrong, which a retry cannot fix.
_INVALID = (FileNotFoundError, ValueError)


class DatasetActivities:
    """The Activities that call one worker's ``DatasetLoader``."""

    def __init__(self, loader: DatasetLoader[Any]) -> None:
        self._loader = loader
        [parameter, *_] = signature(loader.load_task).parameters
        annotations = get_type_hints(loader.load_task)
        self._task_ref = TypeAdapter(annotations.get(parameter, TaskRef[JsonValue]))

    @activity.defn(name=READ_DATASET_ACTIVITY)
    async def read(self, ref: DatasetRef) -> DatasetManifest[Any]:
        """The dataset's manifest, which must list at least one task and repeat no task ID."""
        try:
            manifest = await self._loader.read_dataset(ref)
            if not manifest.tasks:
                raise ValueError(f"{ref.uri} has no tasks")
            counts = Counter(task.id for task in manifest.tasks)
            if repeated := [task_id for task_id, count in counts.items() if count > 1]:
                raise ValueError(f"{ref.uri} repeats task IDs: {', '.join(repeated)}")
            return manifest
        except _INVALID as exc:
            raise _invalid(exc, "InvalidExperimentDataset") from exc

    @activity.defn(name=LOAD_DATASET_TASK_ACTIVITY)
    async def load_task(self, ref: TaskRef[JsonValue]) -> Task:
        """The task ``ref`` names, loaded with ``ref.loader_data`` as the type the loader takes."""
        try:
            task = await self._loader.load_task(self._task_ref.validate_json(ref.model_dump_json()))
            if task.id != ref.id:
                raise ValueError(f"the loader returned task {task.id!r}")
            return task
        except _INVALID as exc:
            raise _invalid(exc, "InvalidExperimentTask") from exc


def _invalid(exc: Exception, error_type: str) -> ApplicationError:
    message = _value_error_message(exc) if isinstance(exc, ValueError) else str(exc)
    return ApplicationError(message, type=error_type, non_retryable=True)
