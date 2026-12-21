"""Load task files from public GitHub repositories pinned to a commit SHA."""

import asyncio
import hashlib
import json
import re
from io import BytesIO
from pathlib import PurePosixPath
from typing import Any, BinaryIO
from urllib.error import HTTPError
from urllib.parse import quote, unquote, urlsplit
from urllib.request import urlopen

from temporal_agent_kit.evals.datasets import DatasetManifest, DatasetRef, Task, TaskRef
from temporal_agent_kit.evals.datasets.dataset_format import parse_manifest, parse_task

_OWNER = re.compile(r"[A-Za-z0-9-]+")
_REPOSITORY = re.compile(r"([A-Za-z0-9_.-]+)@([a-fA-F0-9]{40})")


class GitHubDatasetLoader:
    async def read_dataset(self, ref: DatasetRef) -> DatasetManifest:
        return await asyncio.to_thread(_read_dataset, ref.uri)

    async def load_task(self, ref: TaskRef) -> Task:
        return await asyncio.to_thread(_load_task, ref)


def _read_dataset(uri: str) -> DatasetManifest:
    repository, revision, root = _location(uri)
    if root.name == "dataset.toml":
        root = root.parent
    default_name = root.name or repository.rsplit("/", 1)[-1]
    manifest_path = root / "dataset.toml"
    try:
        with urlopen(_raw_url(repository, revision, manifest_path), timeout=30) as response:
            raw = response.read()
    except HTTPError as exc:
        if exc.code != 404:
            raise
        raw = None

    entries = _read_directory(repository, revision, root)
    manifest_file = entries.get("dataset.toml")
    expected = _file_digest(manifest_file, manifest_path) if manifest_file is not None else None
    actual = _git_blob_digest(BytesIO(raw), len(raw)) if raw is not None else None
    if actual != expected:
        raise ValueError(f"{manifest_path} differs from the pinned commit")
    manifest, paths = parse_manifest(raw or b"", uri, default_name)

    if paths is None:
        markers = {"instruction.md", "task.toml"}
        if markers.intersection(entries):
            paths = {default_name: PurePosixPath()}
        else:
            paths = {
                name: PurePosixPath(name)
                for name, entry in sorted(entries.items())
                if entry["type"] == "dir"
                and markers.intersection(_read_directory(repository, revision, root / name))
            }

    tasks = tuple(
        TaskRef(
            id=task_id,
            uri=f"github://{repository}@{revision}/{quote((root / path).as_posix())}",
        )
        for task_id, path in paths.items()
    )
    return manifest.model_copy(update={"source_revision": revision, "tasks": tasks})


def _read_directory(
    repository: str, revision: str, folder: PurePosixPath
) -> dict[str, dict[str, Any]]:
    path = quote(folder.as_posix()) if folder.parts else ""
    url = f"https://api.github.com/repos/{repository}/contents/{path}?ref={revision}"
    try:
        with urlopen(url, timeout=30) as response:
            entries = json.load(response)
    except HTTPError as exc:
        if exc.code in {404, 410}:
            raise ValueError(f"GitHub directory was not found: {repository}@{revision}/{folder}") from exc
        raise
    if not isinstance(entries, list):
        raise ValueError(f"{folder} must be a directory")
    if len(entries) >= 1000:
        raise ValueError(f"GitHub directory listing may be incomplete: {folder}")
    return {entry["name"]: entry for entry in entries}


def _load_task(ref: TaskRef) -> Task:
    repository, revision, folder = _location(ref.uri)
    files = _read_directory(repository, revision, folder)
    if "steps" in files:
        raise ValueError("multi-step tasks are unsupported")
    if "instruction.md" not in files:
        raise ValueError("instruction.md is missing")

    def read_file(name: str) -> bytes:
        expected = _file_digest(files[name], folder / name)
        with urlopen(_raw_url(repository, revision, folder / name), timeout=30) as response:
            data = response.read()
        if _git_blob_digest(BytesIO(data), len(data)) != expected:
            raise ValueError(f"GitHub file {name!r} differs from the pinned commit")
        return data

    environment = files.get("environment")
    sandbox_files_uri = None
    if environment is not None:
        if environment["type"] != "dir":
            raise ValueError("environment must be a directory without symlinks")
        path = quote((folder / "environment").as_posix())
        sandbox_files_uri = f"github://{repository}@{revision}/{path}"

    instruction = read_file("instruction.md")
    settings = read_file("task.toml") if "task.toml" in files else b""
    return parse_task(ref.id, instruction, settings, sandbox_files_uri=sandbox_files_uri)


def _file_digest(entry: dict[str, Any], path: PurePosixPath) -> str:
    if entry["type"] != "file" or "submodule_git_url" in entry:
        raise ValueError(f"{path} must be a regular file without symlinks")
    return entry["sha"]


def _git_blob_digest(source: BinaryIO, size: int) -> str:
    digest = hashlib.sha1(f"blob {size}\0".encode("ascii"))
    return hashlib.file_digest(source, lambda: digest).hexdigest()


def _raw_url(repository: str, revision: str, path: PurePosixPath) -> str:
    return f"https://raw.githubusercontent.com/{repository}/{revision}/{quote(path.as_posix())}"


def _location(uri: str) -> tuple[str, str, PurePosixPath]:
    location = urlsplit(uri)
    repository, _, path = unquote(location.path.removeprefix("/")).partition("/")
    match = _REPOSITORY.fullmatch(repository)
    if (
        location.scheme != "github"
        or not _OWNER.fullmatch(location.netloc)
        or match is None
        or match[1] in {".", ".."}
        or location.query
        or location.fragment
        or path.startswith("/")
        or ".." in PurePosixPath(path).parts
    ):
        raise ValueError("Expected github://owner/repo@<full commit SHA>/path")
    return f"{location.netloc}/{match[1]}", match[2].lower(), PurePosixPath(path)
