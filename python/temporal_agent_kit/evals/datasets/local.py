"""Load experiment datasets from absolute file URIs."""

import asyncio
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


def _read_dataset(address: str) -> DatasetManifest:
    uri = urlsplit(address)
    path = Path(unquote(uri.path))
    if uri.scheme != "file" or uri.netloc or uri.query or uri.fragment or not path.is_absolute():
        raise ValueError("Dataset reference must be an absolute file URI")
    if path.name == "dataset.toml" and path.is_file():
        path = path.parent
    root = path.resolve(strict=True)
    if not root.is_dir():
        raise ValueError(f"{root} must be a dataset directory")

    manifest_path = root / "dataset.toml"
    manifest_bytes = b""
    if manifest_path.exists() or manifest_path.is_symlink():
        if manifest_path.resolve() != manifest_path or not manifest_path.is_file():
            raise ValueError(f"{manifest_path} must be a regular file without symlinks")
        manifest_bytes = manifest_path.read_bytes()
    manifest, paths = parse_manifest(manifest_bytes, str(manifest_path), root.name)
    if paths is None:
        if (root / "instruction.md").exists() or (root / "task.toml").exists():
            paths = {root.name: PurePosixPath()}
        else:
            paths = {
                folder.name: PurePosixPath(folder.name)
                for folder in sorted(root.iterdir())
                if folder.is_dir()
                and not folder.is_symlink()
                and ((folder / "instruction.md").exists() or (folder / "task.toml").exists())
            }
    tasks = tuple(TaskRef(id=task_id, uri=(root / folder).as_uri()) for task_id, folder in paths.items())
    return manifest.model_copy(update={"tasks": tasks})


def _load_task(ref: TaskRef) -> Task:
    uri = urlsplit(ref.uri)
    folder = Path(unquote(uri.path))
    if uri.scheme != "file" or uri.netloc or uri.query or uri.fragment or not folder.is_absolute():
        raise ValueError("Task reference must be an absolute file URI")
    if folder.resolve() != folder or not folder.is_dir():
        raise ValueError(f"{folder} must be a task directory without symlinks")
    if (folder / "steps").exists():
        raise ValueError("multi-step tasks are unsupported")
    instruction = folder / "instruction.md"
    if instruction.resolve() != instruction or not instruction.is_file():
        raise ValueError("instruction.md must be a regular file without symlinks")
    environment = folder / "environment"
    sandbox_files_uri = None
    if environment.exists() or environment.is_symlink():
        if environment.resolve() != environment or not environment.is_dir():
            raise ValueError("environment must be a directory without symlinks")
        sandbox_files_uri = environment.as_uri()
    settings_path = folder / "task.toml"
    settings = b""
    if settings_path.exists() or settings_path.is_symlink():
        if settings_path.resolve() != settings_path or not settings_path.is_file():
            raise ValueError(f"{settings_path} must be a regular file without symlinks")
        settings = settings_path.read_bytes()
    return parse_task(ref.id, instruction.read_bytes(), settings, sandbox_files_uri=sandbox_files_uri)
