"""Load experiment datasets from absolute file URIs."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import unquote, urlsplit

from temporal_agent_kit.evals.datasets import DatasetManifest, DatasetRef, DatasetTask
from temporal_agent_kit.evals.datasets._task_files import read_manifest, read_task, stage_build_files
from temporal_agent_kit.sandbox import BuildContextRef


class FolderDatasetLoader:
    """Read task folders on a worker that trusts callers to select local datasets."""

    async def read_dataset(self, ref: DatasetRef) -> DatasetManifest:
        return await asyncio.to_thread(read_manifest, _file_path(ref))

    async def load_task(self, ref: DatasetRef, task_id: str) -> DatasetTask:
        return await asyncio.to_thread(read_task, _file_path(ref), ref, task_id)

    @asynccontextmanager
    async def stage_build_context(self, context: BuildContextRef) -> AsyncIterator[Path]:
        async with stage_build_files(_file_path(context.dataset), context) as path:
            yield path


def _file_path(ref: DatasetRef) -> Path:
    uri = urlsplit(ref.uri)
    path = Path(unquote(uri.path))
    if uri.scheme != "file" or uri.netloc or uri.query or uri.fragment or not path.is_absolute():
        raise ValueError("Dataset reference must be an absolute file URI")
    return path
