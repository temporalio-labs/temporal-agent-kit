"""Dataset loader interface and model exports."""

from temporal_agent_kit.evals.datasets.loader import DatasetLoader
from temporal_agent_kit.evals.datasets.models import (
    UNSUPPORTED_TASK_ERROR,
    AgentTaskSettings,
    DatasetManifest,
    DatasetRef,
    Task,
    TaskEval,
    TaskRef,
    UnsupportedTask,
    VerifierTaskSettings,
)

READ_DATASET_ACTIVITY = "agentkit.eval.read_dataset"
"""The Activity an experiment runs once, on its own task queue, to list a dataset's tasks."""

LOAD_DATASET_TASK_ACTIVITY = "agentkit.eval.load_dataset_task"
"""The Activity an experiment runs for each task, on its own task queue, before any trial."""

__all__ = [
    "LOAD_DATASET_TASK_ACTIVITY",
    "READ_DATASET_ACTIVITY",
    "UNSUPPORTED_TASK_ERROR",
    "AgentTaskSettings",
    "DatasetLoader",
    "DatasetManifest",
    "DatasetRef",
    "Task",
    "TaskEval",
    "TaskRef",
    "UnsupportedTask",
    "VerifierTaskSettings",
]
