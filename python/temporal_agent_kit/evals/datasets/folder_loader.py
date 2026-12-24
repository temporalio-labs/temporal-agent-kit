"""Load experiment datasets from folders, named by absolute file URIs."""

import asyncio
import shutil
from pathlib import Path
from urllib.parse import unquote, urlsplit

from temporal_agent_kit.evals.datasets import DatasetManifest, DatasetRef, Task, TaskRef
from temporal_agent_kit.evals.datasets.dataset_format import parse_dataset, parse_task


class FolderDatasetLoader:
    """Read task folders on a worker that trusts callers to select local datasets."""

    async def read_dataset(self, ref: DatasetRef) -> DatasetManifest:
        return await asyncio.to_thread(_read_dataset, ref.uri)

    async def load_task(self, ref: TaskRef) -> Task:
        return await asyncio.to_thread(_load_task, ref)

    async def download_task(self, ref: TaskRef, folder: Path) -> None:
        source = _path(ref.uri)
        if (source / "task.toml").exists():
            await asyncio.to_thread(shutil.copy, source / "task.toml", folder)
        await asyncio.to_thread(shutil.copytree, source / "tests", folder / "tests")


def _path(uri: str) -> Path:
    location = urlsplit(uri)
    path = Path(unquote(location.path))
    if (
        location.scheme != "file"
        or location.netloc
        or location.query
        or location.fragment
        or not path.is_absolute()
    ):
        raise ValueError(f"Expected an absolute file URI, got {uri!r}")
    return path


def _read_dataset(uri: str) -> DatasetManifest:
    root = _path(uri).resolve(strict=True)
    if not root.is_dir():
        raise ValueError(f"{root} must be a dataset directory")

    manifest_path = root / "dataset.toml"
    manifest_bytes = manifest_path.read_bytes() if manifest_path.exists() else b""
    settings = parse_dataset(manifest_bytes, str(manifest_path))
    if settings.tasks:
        folders = [(task.name, root / task.folder) for task in settings.tasks]
    elif (root / "instruction.md").exists() or (root / "task.toml").exists():
        folders = [(root.name, root)]
    else:
        folders = [
            (folder.name, folder)
            for folder in sorted(root.iterdir())
            if folder.is_dir()
            and ((folder / "instruction.md").exists() or (folder / "task.toml").exists())
        ]
    return DatasetManifest(
        name=settings.dataset.name or root.name,
        version=settings.dataset.version,
        tasks=tuple(TaskRef(id=task_id, uri=folder.as_uri()) for task_id, folder in folders),
    )


def _load_task(ref: TaskRef) -> Task:
    folder = _path(ref.uri)
    if not folder.is_dir():
        raise ValueError(f"{folder} must be a task directory")
    instruction = folder / "instruction.md"
    if not instruction.is_file():
        raise ValueError("instruction.md is missing")
    environment = folder / "environment"
    sandbox_files_uri = None
    if environment.exists():
        if not environment.is_dir():
            raise ValueError("environment must be a directory")
        sandbox_files_uri = environment.as_uri()
    settings_path = folder / "task.toml"
    settings = settings_path.read_bytes() if settings_path.exists() else b""
    return parse_task(
        ref.id,
        instruction.read_bytes(),
        settings,
        sandbox_files_uri=sandbox_files_uri,
        has_tests=(folder / "tests" / "test.sh").is_file(),
    )
