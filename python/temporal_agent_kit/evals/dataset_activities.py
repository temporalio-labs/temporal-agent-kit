"""Read dataset task references and load their inputs on the experiment worker."""

from collections.abc import Iterator
from contextlib import contextmanager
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
        self._task_ref = TypeAdapter(_task_ref_type(loader))

    @activity.defn(name=READ_DATASET_ACTIVITY)
    async def read(self, ref: DatasetRef) -> DatasetManifest[Any]:
        with _loading("InvalidExperimentDataset"):
            manifest = await self._loader.read_dataset(ref)
            if not manifest.tasks or len({task.id for task in manifest.tasks}) != len(manifest.tasks):
                raise ValueError("Dataset must contain a nonempty list of unique task IDs")
            return manifest

    @activity.defn(name=LOAD_DATASET_TASK_ACTIVITY)
    async def load_task(
        self, dataset: ExperimentDataset, ref: TaskRef[JsonValue], default_suite: str | None
    ) -> LoadedTask:
        with _loading("InvalidExperimentTask", prefix=f"Task {ref.id!r}: "):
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


def _task_ref_type(loader: DatasetLoader[Any]) -> Any:
    """The type ``loader.load_task`` declares for its reference; any JSON data when it has none."""
    [parameter, *_] = signature(loader.load_task).parameters
    return get_type_hints(loader.load_task).get(parameter, TaskRef[JsonValue])


@contextmanager
def _loading(error_type: str, prefix: str = "") -> Iterator[None]:
    try:
        yield
    except (FileNotFoundError, ValueError, OverflowError) as exc:
        raise ApplicationError(f"{prefix}{exc}", type=error_type, non_retryable=True) from exc
