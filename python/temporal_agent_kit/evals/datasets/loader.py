"""Interface for loading experiment datasets."""

from pathlib import Path
from typing import Protocol, runtime_checkable

from temporal_agent_kit.evals.datasets.models import (
    DatasetManifest,
    DatasetRef,
    LoaderData,
    Task,
    TaskRef,
)


class DatasetLoader(Protocol[LoaderData]):
    """Reads a dataset's task references, then loads each task from its reference.

    The worker validates a reference's ``loader_data`` as the type ``load_task`` annotates its
    parameter with, as in ``ref: TaskRef[MyTaskData]``.

    Raise ``ValueError``, ``FileNotFoundError`` or ``OverflowError`` for a dataset or task that is
    wrong: it is not retried, and the experiment stops before its first trial. Any other error is
    retried.
    """

    async def read_dataset(self, ref: DatasetRef) -> DatasetManifest[LoaderData]: ...

    async def load_task(self, ref: TaskRef[LoaderData]) -> Task: ...


@runtime_checkable
class TaskTestsLoader(DatasetLoader[LoaderData], Protocol[LoaderData]):
    """A ``DatasetLoader`` that can also fetch the tests ``RunTaskTests`` runs, for tasks it loads
    with ``has_tests`` set."""

    async def download_task(self, ref: TaskRef[LoaderData], folder: Path) -> None:
        """Write the task's ``task.toml``, if it has one, and its ``tests/`` into ``folder``, which
        exists and is empty. Raise as ``load_task`` does."""
        ...
