"""Dataset loader interface and model exports."""

from typing import Protocol

from temporal_agent_kit.evals.datasets.models import (
    DatasetManifest,
    DatasetRef,
    LoaderData,
    Task,
    TaskRef,
)

READ_DATASET_ACTIVITY = "agentkit.eval.read_dataset"
LOAD_DATASET_TASK_ACTIVITY = "agentkit.eval.load_dataset_task"

__all__ = [
    "DatasetLoader", "DatasetManifest", "DatasetRef", "Task", "TaskRef",
    "LOAD_DATASET_TASK_ACTIVITY", "READ_DATASET_ACTIVITY",
]


class DatasetLoader(Protocol[LoaderData]):
    """Reads a dataset's task references, then loads each task from its reference.

    The worker validates a reference's ``loader_data`` as the type ``load_task`` annotates its
    parameter with, as in ``ref: TaskRef[MyTaskData]``.
    """

    async def read_dataset(self, ref: DatasetRef) -> DatasetManifest[LoaderData]: ...

    async def load_task(self, ref: TaskRef[LoaderData]) -> Task: ...
