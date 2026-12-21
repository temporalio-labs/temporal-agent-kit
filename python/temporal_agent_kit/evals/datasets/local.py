"""Load experiment datasets from absolute file URIs."""

import asyncio
from contextlib import AbstractAsyncContextManager, nullcontext
from pathlib import Path
from urllib.parse import unquote, urlsplit

from temporal_agent_kit.evals.datasets import DatasetManifest, DatasetRef, Task
from temporal_agent_kit.evals.datasets._task_files import read_dataset, stage_build_files
from temporal_agent_kit.sandbox import BuildContextRef


class FolderDatasetLoader:
    """Read task folders on a worker that trusts callers to select local datasets."""

    async def load_dataset(self, ref: DatasetRef) -> tuple[DatasetManifest, list[Task]]:
        return await asyncio.to_thread(read_dataset, _file_path(ref.uri), Path.as_uri)

    def stage_build_context(self, context: BuildContextRef) -> AbstractAsyncContextManager[Path]:
        return stage_build_files(context, nullcontext(_file_path(context.task_uri)))


def _file_path(address: str) -> Path:
    uri = urlsplit(address)
    path = Path(unquote(uri.path))
    if uri.scheme != "file" or uri.netloc or uri.query or uri.fragment or not path.is_absolute():
        raise ValueError("Dataset reference must be an absolute file URI")
    return path
