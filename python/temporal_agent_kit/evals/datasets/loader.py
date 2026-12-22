"""Interface for loading experiment datasets."""

from typing import Protocol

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
    wrong: it is not retried, and the experiment stops before its first trial. Raise
    ``UnsupportedTask`` from ``load_task`` for a valid task that cannot run here. Any other error
    is retried.
    """

    async def read_dataset(self, ref: DatasetRef) -> DatasetManifest[LoaderData]: ...

    async def load_task(self, ref: TaskRef[LoaderData]) -> Task: ...
