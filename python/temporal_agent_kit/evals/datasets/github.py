"""Load task files from public GitHub repositories pinned to a commit SHA."""

import asyncio
import hashlib
import json
import re
import stat
from io import BytesIO
from pathlib import PurePosixPath
from typing import BinaryIO
from urllib.error import HTTPError
from urllib.parse import quote, unquote, urlsplit
from urllib.request import urlopen

from temporal_agent_kit.evals.datasets import DatasetManifest, DatasetRef, Task, TaskRef
from temporal_agent_kit.evals.datasets.dataset_format import parse_manifest, parse_task
from temporal_agent_kit.sandbox import BuildContextRef, BuildFile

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

    api = f"https://api.github.com/repos/{repository}/git"
    try:
        with urlopen(f"{api}/commits/{revision}", timeout=30) as response:
            tree_id = json.load(response)["tree"]["sha"]
        for part in root.parts:
            children = _read_tree(api, tree_id)
            child = children.get(PurePosixPath(part))
            if child is None or not stat.S_ISDIR(child.mode):
                raise ValueError(f"{root} must be a dataset directory")
            tree_id = child.digest.removeprefix("git:")
        entries = _read_tree(api, tree_id, recursive=True)
    except HTTPError as exc:
        if exc.code in {404, 410}:
            raise ValueError(f"GitHub revision was not found: {repository}@{revision}") from exc
        raise
    manifest_file = entries.get(PurePosixPath("dataset.toml"))
    if manifest_file is not None and not stat.S_ISREG(manifest_file.mode):
        raise ValueError(f"{manifest_path} must be a regular file without symlinks")
    expected = manifest_file.digest if manifest_file is not None else None
    actual = _git_blob_digest(BytesIO(raw), len(raw)) if raw is not None else None
    if actual != expected:
        raise ValueError(f"{manifest_path} differs from the pinned commit")
    manifest, paths = parse_manifest(raw or b"", uri, default_name)

    if paths is None:
        markers = ("instruction.md", "task.toml")
        if any(PurePosixPath(name) in entries for name in markers):
            paths = {default_name: PurePosixPath()}
        else:
            paths = {
                path.name: PurePosixPath(path.name)
                for path, entry in sorted(entries.items())
                if len(path.parts) == 1 and stat.S_ISDIR(entry.mode)
                and any(path / name in entries for name in markers)
            }

    task_files: dict[PurePosixPath, list[BuildFile]] = {path: [] for path in paths.values()}
    for name, entry in entries.items():
        for folder in name.parents:
            if folder not in task_files:
                continue
            relative = name.relative_to(folder)
            if relative.parts[0] == "environment" or relative.as_posix() in {
                "instruction.md", "task.toml", "steps"
            }:
                task_files[folder].append(entry.model_copy(update={"path": relative.as_posix()}))
    tasks = tuple(
        TaskRef(
            id=task_id,
            uri=f"github://{repository}@{revision}/{quote((root / path).as_posix())}",
            files=tuple(task_files[path]),
        )
        for task_id, path in paths.items()
    )
    return manifest.model_copy(update={"source_revision": revision, "tasks": tasks})


def _read_tree(api: str, tree_id: str, *, recursive: bool = False) -> dict[PurePosixPath, BuildFile]:
    query = "?recursive=1" if recursive else ""
    with urlopen(f"{api}/trees/{tree_id}{query}", timeout=30) as response:
        tree = json.load(response)
    if tree["truncated"]:
        raise ValueError(f"GitHub file listing is too large for tree {tree_id}")
    return {
        PurePosixPath(entry["path"]): BuildFile(
            path=entry["path"], digest="git:" + entry["sha"], mode=int(entry["mode"], 8)
        )
        for entry in tree["tree"]
    }


def _load_task(ref: TaskRef) -> Task:
    repository, revision, folder = _location(ref.uri)
    files = {file.path: file for file in ref.files}
    if "steps" in files:
        raise ValueError("multi-step tasks are unsupported")
    if "instruction.md" not in files:
        raise ValueError("instruction.md is missing")

    def read_file(file: BuildFile) -> bytes:
        if not stat.S_ISREG(file.mode):
            raise ValueError(f"{file.path} must be a regular file without symlinks")
        with urlopen(_raw_url(repository, revision, folder / file.path), timeout=30) as response:
            data = response.read()
        if _git_blob_digest(BytesIO(data), len(data)) != file.digest:
            raise ValueError(f"GitHub file {file.path!r} differs from the pinned commit")
        return data

    environment = files.get("environment")
    build_context = None
    if environment is not None:
        if not stat.S_ISDIR(environment.mode):
            raise ValueError("environment must be a directory without symlinks")
        build_files = []
        for path, file in sorted(files.items()):
            if not path.startswith("environment/") or stat.S_ISDIR(file.mode):
                continue
            if not stat.S_ISREG(file.mode):
                raise ValueError(f"{path} must be a regular file without symlinks")
            build_files.append(file.model_copy(update={
                "path": path.removeprefix("environment/"), "mode": stat.S_IMODE(file.mode)
            }))
        build_context = BuildContextRef(task_uri=ref.uri, files=tuple(build_files))

    instruction = read_file(files["instruction.md"])
    settings = read_file(files["task.toml"]) if "task.toml" in files else b""
    return parse_task(ref.id, instruction, settings, build_context)


def _git_blob_digest(source: BinaryIO, size: int) -> str:
    digest = hashlib.sha1(f"blob {size}\0".encode("ascii"))
    return "git:" + hashlib.file_digest(source, lambda: digest).hexdigest()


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
