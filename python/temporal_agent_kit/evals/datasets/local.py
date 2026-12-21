"""Load experiment datasets from absolute file URIs."""

import asyncio
from pathlib import Path
from urllib.parse import unquote, urlsplit

from temporal_agent_kit.evals.datasets import DatasetManifest, DatasetRef, Task, TaskRef
from temporal_agent_kit.evals.datasets.dataset_format import read_folder_dataset, read_folder_task


class FolderDatasetLoader:
    """Read task folders on a worker that trusts callers to select local datasets."""

    async def read_dataset(self, ref: DatasetRef) -> DatasetManifest:
        return await asyncio.to_thread(read_folder_dataset, _file_path(ref.uri))

    async def load_task(self, ref: TaskRef) -> Task:
        return await asyncio.to_thread(read_folder_task, ref, _file_path(ref.uri))


def _file_path(address: str) -> Path:
    uri = urlsplit(address)
    path = Path(unquote(uri.path))
    if uri.scheme != "file" or uri.netloc or uri.query or uri.fragment or not path.is_absolute():
        raise ValueError("Dataset reference must be an absolute file URI")
    return path
