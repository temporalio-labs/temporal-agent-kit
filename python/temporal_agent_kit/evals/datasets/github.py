"""Load task files from public GitHub repositories pinned to a commit SHA."""

import asyncio
import hashlib
import json
import re
import threading
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Any
from urllib.error import HTTPError
from urllib.parse import quote, unquote, urlsplit
from urllib.request import urlopen

from temporal_agent_kit.evals.datasets import DatasetManifest, DatasetRef, Task, TaskRef
from temporal_agent_kit.evals.datasets.dataset_format import parse_manifest, parse_task

_OWNER = re.compile(r"[A-Za-z0-9-]+")
_REPOSITORY = re.compile(r"([A-Za-z0-9_.-]+)@([a-fA-F0-9]{40})")


# The names a dataset or task is read from; a listing keeps only these entries.
_LISTED_NAMES = {"dataset.toml", "instruction.md", "task.toml", "environment", "steps"}
_KEPT_LISTINGS = 8

@dataclass(frozen=True)
class _Listing:
    entries: dict[PurePosixPath, dict[str, Any]]
    recursive: bool


class GitHubDatasetLoader:
    """Load datasets from public GitHub repositories.

    Keep a bounded cache of listings at pinned commits to reduce API calls. When GitHub
    truncates a recursive listing, use shallow listings of the directories needed for loading.
    """

    def __init__(self) -> None:
        self._listings: dict[tuple[str, str, PurePosixPath], _Listing] = {}
        # Held while listing, so tasks loading at once share one request.
        self._lock = threading.Lock()

    async def read_dataset(self, ref: DatasetRef) -> DatasetManifest:
        return await asyncio.to_thread(self._read_dataset, ref.uri)

    async def load_task(self, ref: TaskRef) -> Task:
        return await asyncio.to_thread(self._load_task, ref)

    def _read_dataset(self, uri: str) -> DatasetManifest:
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

        listing = self._listing(repository, revision, root)
        if (manifest_path in listing.entries) != (raw is not None):
            raise ValueError(f"{manifest_path} differs from the pinned commit")
        if raw is not None:
            _read_file(repository, revision, manifest_path, listing.entries[manifest_path], data=raw)
        manifest, paths = parse_manifest(raw or b"", uri, default_name)

        if paths is None:
            if _is_task(root, listing):
                paths = {default_name: PurePosixPath()}
            else:
                paths = {}
                for folder, entry in sorted(listing.entries.items()):
                    if folder.parent != root or entry["type"] != "tree":
                        continue
                    task_listing = listing if listing.recursive else self._listing(
                        repository, revision, folder, recursive=False
                    )
                    if _is_task(folder, task_listing):
                        paths[folder.name] = PurePosixPath(folder.name)

        tasks = tuple(
            TaskRef(
                id=task_id,
                uri=f"github://{repository}@{revision}/{quote((root / path).as_posix())}",
            )
            for task_id, path in paths.items()
        )
        return manifest.model_copy(update={"source_revision": revision, "tasks": tasks})

    def _load_task(self, ref: TaskRef) -> Task:
        repository, revision, folder = _location(ref.uri)
        # A worker that did not read the dataset lists the task's siblings with it, as they are
        # likely to be loaded next.
        listing = self._listing(repository, revision, folder, prefer=folder.parent).entries
        if folder / "steps" in listing:
            raise ValueError("multi-step tasks are unsupported")
        if folder / "instruction.md" not in listing:
            raise ValueError("instruction.md is missing")

        environment = folder / "environment"
        sandbox_files_uri = None
        if environment in listing:
            if listing[environment]["type"] != "tree":
                raise ValueError("environment must be a directory")
            sandbox_files_uri = f"github://{repository}@{revision}/{quote(environment.as_posix())}"

        instruction_path = folder / "instruction.md"
        instruction = _read_file(repository, revision, instruction_path, listing[instruction_path])
        settings = b""
        settings_path = folder / "task.toml"
        if settings_path in listing:
            settings = _read_file(repository, revision, settings_path, listing[settings_path])
        return parse_task(ref.id, instruction, settings, sandbox_files_uri=sandbox_files_uri)

    def _listing(
        self,
        repository: str,
        revision: str,
        folder: PurePosixPath,
        *,
        prefer: PurePosixPath | None = None,
        recursive: bool = True,
    ) -> _Listing:
        """Return a cached or new listing that covers the requested folder."""
        with self._lock:
            for covering in (folder, *folder.parents):
                kept = self._listings.get((repository, revision, covering))
                if kept is not None and (covering == folder or kept.recursive):
                    return kept
            for candidate in dict.fromkeys((prefer or folder, folder)):
                key = repository, revision, candidate
                listing = self._listings.get(key)
                if listing is None:
                    listing = _list_folder(repository, revision, candidate, recursive=recursive)
                    if listing is None and recursive:
                        listing = _list_folder(repository, revision, candidate, recursive=False)
                    if listing is None:
                        recursive = False
                        continue
                    if len(self._listings) >= _KEPT_LISTINGS:
                        self._listings.pop(next(iter(self._listings)))
                    self._listings[key] = listing
                if candidate == folder or listing.recursive:
                    return listing
                recursive = False
        raise ValueError(f"GitHub cannot list all of {folder}: it has too many files")


def _is_task(folder: PurePosixPath, listing: _Listing) -> bool:
    return any(folder / marker in listing.entries for marker in ("instruction.md", "task.toml"))


def _list_folder(
    repository: str, revision: str, folder: PurePosixPath, *, recursive: bool
) -> _Listing | None:
    tree = f"{revision}:{quote(folder.as_posix())}" if folder.parts else revision
    url = f"https://api.github.com/repos/{repository}/git/trees/{tree}"
    if recursive:
        url += "?recursive=1"
    try:
        with urlopen(url, timeout=30) as response:
            body = json.load(response)
    except HTTPError as exc:
        # 422 is a path that names a file.
        if exc.code in {404, 410, 422}:
            raise ValueError(
                f"GitHub directory was not found: {repository}@{revision}/{folder}"
            ) from exc
        raise
    if body["truncated"]:
        return None
    entries = ((PurePosixPath(entry["path"]), entry) for entry in body["tree"])
    return _Listing(
        entries={
            folder / path: entry
            for path, entry in entries
            if path.name in _LISTED_NAMES or (len(path.parts) == 1 and entry["type"] == "tree")
        },
        recursive=recursive,
    )


def _read_file(
    repository: str,
    revision: str,
    path: PurePosixPath,
    entry: dict[str, Any],
    *,
    data: bytes | None = None,
) -> bytes:
    if entry["mode"] not in {"100644", "100755"}:
        raise ValueError(f"{path} must be a regular file")
    if data is None:
        with urlopen(_raw_url(repository, revision, path), timeout=30) as response:
            data = response.read()
    digest = hashlib.sha1(f"blob {len(data)}\0".encode("ascii"))
    digest.update(data)
    if digest.hexdigest() != entry["sha"]:
        raise ValueError(f"{path} differs from the pinned commit")
    return data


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
