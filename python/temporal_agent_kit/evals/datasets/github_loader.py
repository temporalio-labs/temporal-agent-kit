"""Load task files from public GitHub repositories pinned to a commit SHA."""

import asyncio
import hashlib
import json
import re
import shutil
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from typing import Literal
from urllib.error import HTTPError
from urllib.parse import quote, unquote, urlsplit
from urllib.request import urlopen

from pydantic import BaseModel, ConfigDict

from temporal_agent_kit.evals.datasets import DatasetManifest, DatasetRef, Task, TaskRef
from temporal_agent_kit.evals.datasets.dataset_format import parse_manifest, parse_task

_OWNER = re.compile(r"[A-Za-z0-9-]+")
_REPOSITORY = re.compile(r"([A-Za-z0-9_.-]+)@([a-fA-F0-9]{40})")
_REQUEST_TIMEOUT_SECONDS = 30
_DOWNLOADS_AT_ONCE = 8

# The names a dataset or task is read from; a listing keeps only these entries.
_LISTED_NAMES = {"dataset.toml", "instruction.md", "task.toml", "environment", "tests", "test.sh"}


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
    # Only a folder with a ``test.sh``.
    tests: GitEntry | None = None


class GitHubDatasetLoader:
    """Load public GitHub datasets and carry task file metadata in their references.

    Each ``tests/`` folder it downloads is kept until the process ends, because every trial needs one
    and listing a folder counts against GitHub's API rate limit."""

    def __init__(self) -> None:
        self._tests = TemporaryDirectory(prefix="agent-kit-task-tests-")
        self._tests_locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)

    async def read_dataset(self, ref: DatasetRef) -> DatasetManifest[GitHubTaskFiles]:
        return await asyncio.to_thread(_read_dataset, ref.uri)

    async def load_task(self, ref: TaskRef[GitHubTaskFiles]) -> Task:
        return await asyncio.to_thread(_load_task, ref)

    async def download_task(self, ref: TaskRef[GitHubTaskFiles], folder: Path) -> None:
        repository, revision, path = _parse_uri(ref.uri)
        files = ref.loader_data
        if files.tests is None:
            raise ValueError("tests/test.sh is missing")
        if files.settings is not None:
            settings = await asyncio.to_thread(
                _read_file, repository, revision, path / "task.toml", files.settings
            )
            (folder / "task.toml").write_bytes(settings)
        tests = Path(self._tests.name) / files.tests.sha
        async with self._tests_locks[files.tests.sha]:
            if not tests.exists():
                await asyncio.to_thread(
                    _download_folder, repository, revision, path / "tests", files.tests, tests
                )
        await asyncio.to_thread(shutil.copytree, tests, folder / "tests")


def _parse_uri(uri: str) -> tuple[str, str, PurePosixPath]:
    """The ``owner/repo``, commit SHA, and path that ``uri`` names."""
    location = urlsplit(uri)
    repository_part, _, path_part = unquote(location.path.removeprefix("/")).partition("/")
    match = _REPOSITORY.fullmatch(repository_part)
    path = PurePosixPath(path_part)
    if (
        location.scheme != "github"
        or not _OWNER.fullmatch(location.netloc)
        or match is None
        or match[1] in {".", ".."}
        or location.query
        or location.fragment
        or path.is_absolute()
        or ".." in path.parts
    ):
        raise ValueError(f"Expected github://owner/repo@<full commit SHA>/path, got {uri!r}")
    return f"{location.netloc}/{match[1]}", match[2].lower(), path


def _read_dataset(uri: str) -> DatasetManifest[GitHubTaskFiles]:
    repository, revision, root = _parse_uri(uri)
    names_manifest = root.name == "dataset.toml"
    if names_manifest:
        root = root.parent

    tree = f"{revision}:{quote(root.as_posix())}" if root.parts else revision
    url = f"https://api.github.com/repos/{repository}/git/trees/{tree}?recursive=1"
    try:
        with urlopen(url, timeout=_REQUEST_TIMEOUT_SECONDS) as response:
            listing = json.load(response)
    except HTTPError as exc:
        # 422 is a path that names a file.
        if exc.code in {404, 410, 422}:
            raise ValueError(
                f"GitHub directory was not found: {repository}@{revision}/{root}"
            ) from exc
        raise
    if listing["truncated"]:
        raise ValueError(
            f"GitHub returned a truncated directory listing for {repository}@{revision}/{root}"
        )
    entries = {}
    for entry in listing["tree"]:
        path = PurePosixPath(entry["path"])
        if path.name in _LISTED_NAMES or (len(path.parts) == 1 and entry["type"] == "tree"):
            entries[root / path] = GitEntry.model_validate(entry)

    manifest_path = root / "dataset.toml"
    raw = b""
    if manifest_path in entries:
        raw = _read_file(repository, revision, manifest_path, entries[manifest_path])
    elif names_manifest:
        raise ValueError(f"GitHub file was not found: {repository}@{revision}/{manifest_path}")
    default_name = root.name or repository.rsplit("/", 1)[-1]
    manifest = parse_manifest(raw, uri, default_name)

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
                    tests=(
                        entries.get(folder / "tests")
                        if folder / "tests" / "test.sh" in entries
                        else None
                    ),
                ),
            )
        )
    return DatasetManifest[GitHubTaskFiles](
        name=manifest.name,
        version=manifest.version,
        source_revision=revision,
        tasks=tuple(tasks),
    )


def _load_task(ref: TaskRef[GitHubTaskFiles]) -> Task:
    repository, revision, folder = _parse_uri(ref.uri)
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
    return parse_task(
        ref.id,
        instruction,
        settings,
        sandbox_files_uri=sandbox_files_uri,
        has_tests=files.tests is not None,
    )


def _download_folder(
    repository: str, revision: str, path: PurePosixPath, entry: GitEntry, target: Path
) -> None:
    """Write a folder's files to ``target``, which appears only once it holds all of them."""
    url = f"https://api.github.com/repos/{repository}/git/trees/{entry.sha}?recursive=1"
    with urlopen(url, timeout=_REQUEST_TIMEOUT_SECONDS) as response:
        listing = json.load(response)
    if listing["truncated"]:
        raise ValueError(f"GitHub returned a truncated directory listing for {path}")
    with TemporaryDirectory(dir=target.parent) as partial:
        root = Path(partial) / target.name
        root.mkdir()

        def download(item: dict[str, str]) -> None:
            relative = PurePosixPath(item["path"])
            if relative.is_absolute() or ".." in relative.parts:
                raise ValueError(f"{path} lists a file outside it")
            file = GitEntry.model_validate(item)
            data = _read_file(repository, revision, path / relative, file)
            destination = root / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(data)
            if file.mode == "100755":
                destination.chmod(0o755)

        with ThreadPoolExecutor(_DOWNLOADS_AT_ONCE) as pool:
            list(pool.map(download, (item for item in listing["tree"] if item["type"] != "tree")))
        root.rename(target)


def _read_file(repository: str, revision: str, path: PurePosixPath, entry: GitEntry) -> bytes:
    if entry.mode not in {"100644", "100755"}:
        raise ValueError(f"{path} must be a regular file")
    url = f"https://raw.githubusercontent.com/{repository}/{revision}/{quote(path.as_posix())}"
    with urlopen(url, timeout=_REQUEST_TIMEOUT_SECONDS) as response:
        data = response.read()
    if hashlib.sha1(f"blob {len(data)}\0".encode("ascii") + data).hexdigest() != entry.sha:
        raise ValueError(f"{path} differs from the pinned commit")
    return data
