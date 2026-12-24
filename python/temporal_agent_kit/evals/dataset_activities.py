"""Read datasets and load their tasks through a ``DatasetLoader``, on the experiment's worker."""

from collections import Counter
from collections.abc import Callable
from inspect import signature
from typing import Any, get_type_hints

from pydantic import JsonValue, TypeAdapter
from temporalio import activity
from temporalio.exceptions import ApplicationError

from temporal_agent_kit.evals.datasets import (
    LOAD_DATASET_TASK_ACTIVITY,
    READ_DATASET_ACTIVITY,
    DatasetLoader,
    DatasetManifest,
    DatasetRef,
    Task,
    TaskRef,
)
from temporal_agent_kit.evals.eval_workflow import _value_error_message

# What a loader raises for a dataset or task that is wrong, which a retry cannot fix.
_INVALID = (FileNotFoundError, ValueError, OverflowError)


class DatasetActivities:
    """The Activities that call one worker's ``DatasetLoader``."""

    def __init__(self, loader: DatasetLoader[Any]) -> None:
        self._loader = loader
        self._task_ref = _task_ref_type(loader.load_task)

    @activity.defn(name=READ_DATASET_ACTIVITY)
    async def read(self, ref: DatasetRef) -> DatasetManifest[Any]:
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
        try:
            task = await self._loader.load_task(self._task_ref.validate_json(ref.model_dump_json()))
            if task.id != ref.id:
                raise ValueError(f"the loader returned task {task.id!r}")
            return task
        except _INVALID as exc:
            raise _invalid(exc, "InvalidExperimentTask") from exc


def _task_ref_type(method: Callable[..., Any]) -> TypeAdapter[TaskRef[Any]]:
    """The ``TaskRef`` that a loader's method annotates its first parameter with."""
    [parameter, *_] = signature(method).parameters
    return TypeAdapter(get_type_hints(method).get(parameter, TaskRef[JsonValue]))


def _invalid(exc: Exception, error_type: str) -> ApplicationError:
    message = _value_error_message(exc) if isinstance(exc, ValueError) else str(exc)
    return ApplicationError(message, type=error_type, non_retryable=True)
