"""Load experiment datasets from folders, named by absolute file URIs."""

import asyncio
import shutil
from pathlib import Path, PurePosixPath
from urllib.parse import unquote, urlsplit

from temporal_agent_kit.evals.datasets import DatasetManifest, DatasetRef, Task, TaskRef
from temporal_agent_kit.evals.datasets.dataset_format import parse_manifest, parse_task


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
    path = _path(uri)
    if path.name == "dataset.toml" and path.is_file():
        path = path.parent
    root = path.resolve(strict=True)
    if not root.is_dir():
        raise ValueError(f"{root} must be a dataset directory")

    manifest_path = root / "dataset.toml"
    manifest_bytes = b""
    if manifest_path.exists():
        if not manifest_path.is_file():
            raise ValueError(f"{manifest_path} must be a regular file")
        manifest_bytes = manifest_path.read_bytes()
    manifest = parse_manifest(manifest_bytes, str(manifest_path), root.name)
    if manifest.tasks:
        tasks = tuple(
            TaskRef(id=ref.id, uri=(root / PurePosixPath(ref.uri)).as_uri())
            for ref in manifest.tasks
        )
    elif (root / "instruction.md").exists() or (root / "task.toml").exists():
        tasks = (TaskRef(id=root.name, uri=root.as_uri()),)
    else:
        tasks = tuple(
            TaskRef(id=folder.name, uri=folder.as_uri())
            for folder in sorted(root.iterdir())
            if folder.is_dir()
            and ((folder / "instruction.md").exists() or (folder / "task.toml").exists())
        )
    return manifest.model_copy(update={"tasks": tasks})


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
    settings = b""
    if settings_path.exists():
        if not settings_path.is_file():
            raise ValueError(f"{settings_path} must be a regular file")
        settings = settings_path.read_bytes()
    return parse_task(
        ref.id,
        instruction.read_bytes(),
        settings,
        sandbox_files_uri=sandbox_files_uri,
        has_tests=(folder / "tests" / "test.sh").is_file(),
    )
