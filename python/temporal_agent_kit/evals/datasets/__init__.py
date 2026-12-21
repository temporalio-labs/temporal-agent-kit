"""Dataset loader interface and model exports."""

from typing import Protocol

from temporal_agent_kit.evals.datasets.models import DatasetManifest, DatasetRef, Task, TaskRef

READ_DATASET_ACTIVITY = "agentkit.eval.read_dataset"
LOAD_DATASET_TASK_ACTIVITY = "agentkit.eval.load_dataset_task"

__all__ = [
    "DatasetLoader", "DatasetManifest", "DatasetRef", "Task", "TaskRef",
    "LOAD_DATASET_TASK_ACTIVITY", "READ_DATASET_ACTIVITY",
]


class DatasetLoader(Protocol):
    async def read_dataset(self, ref: DatasetRef) -> DatasetManifest: ...

    async def load_task(self, ref: TaskRef) -> Task: ...
