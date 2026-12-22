"""Load task files from public GitHub repositories pinned to a commit SHA."""

import asyncio
import hashlib
import json
import re
from pathlib import PurePosixPath
from typing import Literal
from urllib.error import HTTPError
from urllib.parse import quote, unquote, urlsplit
from urllib.request import urlopen

from pydantic import BaseModel, ConfigDict

from temporal_agent_kit.evals.datasets import DatasetManifest, DatasetRef, Task, TaskRef
from temporal_agent_kit.evals.datasets.dataset_format import parse_manifest, parse_task

_OWNER = re.compile(r"[A-Za-z0-9-]+")
_REPOSITORY = re.compile(r"([A-Za-z0-9_.-]+)@([a-fA-F0-9]{40})")


# The names a dataset or task is read from; a listing keeps only these entries.
_LISTED_NAMES = {"dataset.toml", "instruction.md", "task.toml", "environment"}


class GitEntry(BaseModel):
    """A file or folder in a Git tree."""

    model_config = ConfigDict(frozen=True)

    type: Literal["blob", "tree", "commit"]
    sha: str
    mode: str


class GitHubTaskFiles(BaseModel):
    """What a task's folder holds at the pinned commit; ``None`` for what it lacks."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    instruction: GitEntry | None = None
    settings: GitEntry | None = None
    environment: GitEntry | None = None


class GitHubDatasetLoader:
    """Load public GitHub datasets and carry task file metadata in their references."""

    async def read_dataset(self, ref: DatasetRef) -> DatasetManifest[GitHubTaskFiles]:
        return await asyncio.to_thread(_read_dataset, ref.uri)

    async def load_task(self, ref: TaskRef[GitHubTaskFiles]) -> Task:
        return await asyncio.to_thread(_load_task, ref)


def _read_dataset(uri: str) -> DatasetManifest[GitHubTaskFiles]:
    location = urlsplit(uri)
    repository_part, _, path = unquote(location.path.removeprefix("/")).partition("/")
    match = _REPOSITORY.fullmatch(repository_part)
    root = PurePosixPath(path)
    if (
        location.scheme != "github"
        or not _OWNER.fullmatch(location.netloc)
        or match is None
        or match[1] in {".", ".."}
        or location.query
        or location.fragment
        or root.is_absolute()
        or ".." in root.parts
    ):
        raise ValueError("Expected github://owner/repo@<full commit SHA>/path")
    repository = f"{location.netloc}/{match[1]}"
    revision = match[2].lower()
    if root.name == "dataset.toml":
        root = root.parent
    default_name = root.name or repository.rsplit("/", 1)[-1]
    manifest_path = root / "dataset.toml"
    manifest_url = (
        f"https://raw.githubusercontent.com/{repository}/{revision}/{quote(manifest_path.as_posix())}"
    )
    try:
        with urlopen(manifest_url, timeout=30) as response:
            raw = response.read()
    except HTTPError as exc:
        if exc.code != 404:
            raise
        raw = None

    entries = _list_folder(repository, revision, root)
    if (manifest_path in entries) != (raw is not None):
        raise ValueError(f"{manifest_path} differs from the pinned commit")
    if raw is not None:
        _read_file(repository, revision, manifest_path, entries[manifest_path], data=raw)
    manifest = parse_manifest(raw or b"", uri, default_name)

    refs = manifest.tasks
    if not refs:
        if root / "instruction.md" in entries or root / "task.toml" in entries:
            refs = (TaskRef(id=default_name, uri="."),)
        else:
            refs = tuple(
                TaskRef(id=folder.name, uri=folder.name)
                for folder, entry in sorted(entries.items())
                if folder.parent == root
                and entry.type == "tree"
                and (folder / "instruction.md" in entries or folder / "task.toml" in entries)
            )

    tasks = []
    for ref in refs:
        folder = root / ref.uri
        tasks.append(
            TaskRef[GitHubTaskFiles](
                id=ref.id,
                uri=f"github://{repository}@{revision}/{quote(folder.as_posix())}",
                loader_data=GitHubTaskFiles(
                    instruction=entries.get(folder / "instruction.md"),
                    settings=entries.get(folder / "task.toml"),
                    environment=entries.get(folder / "environment"),
                ),
            )
        )
    return DatasetManifest[GitHubTaskFiles](
        name=manifest.name,
        version=manifest.version,
        source_revision=revision,
        default_eval_suite=manifest.default_eval_suite,
        tasks=tuple(tasks),
    )


def _load_task(ref: TaskRef[GitHubTaskFiles]) -> Task:
    location = urlsplit(ref.uri)
    repository_part, _, path = unquote(location.path.removeprefix("/")).partition("/")
    match = _REPOSITORY.fullmatch(repository_part)
    folder = PurePosixPath(path)
    if (
        location.scheme != "github"
        or not _OWNER.fullmatch(location.netloc)
        or match is None
        or match[1] in {".", ".."}
        or location.query
        or location.fragment
        or folder.is_absolute()
        or ".." in folder.parts
    ):
        raise ValueError("Expected github://owner/repo@<full commit SHA>/path")
    repository = f"{location.netloc}/{match[1]}"
    revision = match[2].lower()
    files = ref.loader_data
    if files.instruction is None:
        raise ValueError("instruction.md is missing")

    sandbox_files_uri = None
    if files.environment is not None:
        if files.environment.type != "tree":
            raise ValueError("environment must be a directory")
        path = quote((folder / "environment").as_posix())
        sandbox_files_uri = f"github://{repository}@{revision}/{path}"

    instruction = _read_file(repository, revision, folder / "instruction.md", files.instruction)
    settings = b""
    if files.settings is not None:
        settings = _read_file(repository, revision, folder / "task.toml", files.settings)
    return parse_task(ref.id, instruction, settings, sandbox_files_uri=sandbox_files_uri)


def _list_folder(
    repository: str, revision: str, root: PurePosixPath
) -> dict[PurePosixPath, GitEntry]:
    tree = f"{revision}:{quote(root.as_posix())}" if root.parts else revision
    url = f"https://api.github.com/repos/{repository}/git/trees/{tree}?recursive=1"
    try:
        with urlopen(url, timeout=30) as response:
            body = json.load(response)
    except HTTPError as exc:
        # 422 is a path that names a file.
        if exc.code in {404, 410, 422}:
            raise ValueError(
                f"GitHub directory was not found: {repository}@{revision}/{root}"
            ) from exc
        raise
    if body["truncated"]:
        raise ValueError(f"GitHub returned a truncated directory listing for {repository}@{revision}/{root}")
    entries = {}
    for entry in body["tree"]:
        path = PurePosixPath(entry["path"])
        if path.name in _LISTED_NAMES or (len(path.parts) == 1 and entry["type"] == "tree"):
            entries[root / path] = GitEntry.model_validate(entry)
    return entries


def _read_file(
    repository: str, revision: str, path: PurePosixPath, entry: GitEntry, *, data: bytes | None = None
) -> bytes:
    if entry.mode not in {"100644", "100755"}:
        raise ValueError(f"{path} must be a regular file")
    if data is None:
        url = f"https://raw.githubusercontent.com/{repository}/{revision}/{quote(path.as_posix())}"
        with urlopen(url, timeout=30) as response:
            data = response.read()
    if hashlib.sha1(f"blob {len(data)}\0".encode("ascii") + data).hexdigest() != entry.sha:
        raise ValueError(f"{path} differs from the pinned commit")
    return data
