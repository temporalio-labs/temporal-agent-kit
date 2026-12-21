"""Load datasets from public GitHub repositories pinned to a commit SHA."""

import asyncio
import re
import shutil
import tarfile
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from threading import Lock
from urllib.error import HTTPError
from urllib.parse import unquote, urlsplit
from urllib.request import urlopen

from temporal_agent_kit.evals.dataset_folders import FolderDatasetLoader
from temporal_agent_kit.evals.datasets import BuildContextRef, DatasetManifest, DatasetRef, DatasetTask

_OWNER = re.compile(r"[A-Za-z0-9-]+")
_REPOSITORY = re.compile(r"([A-Za-z0-9_.-]+)@([a-fA-F0-9]{40})")
_MAX_ARCHIVE_BYTES = 1 << 30


class GitHubDatasetLoader:
    """Cache immutable repository archives for the lifetime of the worker."""

    def __init__(self) -> None:
        self._cache = TemporaryDirectory(prefix="agent-kit-datasets-")
        self._lock = Lock()
        self._folders = FolderDatasetLoader()

    async def read_dataset(self, ref: DatasetRef) -> DatasetManifest:
        local, revision = await asyncio.to_thread(self._local_ref, ref)
        manifest = await self._folders.read_dataset(local)
        return manifest.model_copy(update={"source_revision": revision})

    async def load_task(self, ref: DatasetRef, task_id: str) -> DatasetTask:
        local, _ = await asyncio.to_thread(self._local_ref, ref)
        task = await self._folders.load_task(local, task_id)
        if task.workspace is None or task.workspace.build_context is None:
            return task
        context = task.workspace.build_context.model_copy(update={"dataset": ref})
        return task.model_copy(
            update={"workspace": task.workspace.model_copy(update={"build_context": context})}
        )

    @asynccontextmanager
    async def stage_build_context(self, context: BuildContextRef) -> AsyncIterator[Path]:
        local, _ = await asyncio.to_thread(self._local_ref, context.dataset)
        async with self._folders.stage_build_context(
            context.model_copy(update={"dataset": local})
        ) as path:
            yield path

    def _local_ref(self, ref: DatasetRef) -> tuple[DatasetRef, str]:
        uri = urlsplit(ref.uri)
        repository, _, dataset_path = unquote(uri.path.removeprefix("/")).partition("/")
        match = _REPOSITORY.fullmatch(repository)
        if (
            uri.scheme != "github"
            or not _OWNER.fullmatch(uri.netloc)
            or match is None
            or match[1] in {".", ".."}
            or uri.query
            or uri.fragment
            or dataset_path.startswith("/")
            or ".." in PurePosixPath(dataset_path).parts
        ):
            raise ValueError("Expected github://owner/repo@<full commit SHA>/path")
        owner, repo, revision = uri.netloc, match[1], match[2].lower()
        root = Path(self._cache.name) / owner / repo / revision
        with self._lock:
            if not root.exists():
                root.parent.mkdir(parents=True, exist_ok=True)
                url = f"https://codeload.github.com/{owner}/{repo}/tar.gz/{revision}"
                with TemporaryDirectory(dir=root.parent) as temporary:
                    contents = Path(temporary) / "archive"
                    contents.mkdir()
                    try:
                        with urlopen(url, timeout=30) as response:
                            with tarfile.open(fileobj=response, mode="r|gz") as archive:
                                _extract(archive, contents)
                    except HTTPError as exc:
                        if exc.code in {404, 410}:
                            raise ValueError(f"GitHub revision was not found: {owner}/{repo}@{revision}") from exc
                        raise
                    contents.rename(root)
        return DatasetRef(uri=(root / dataset_path).as_uri(), digest=ref.digest), revision


def _extract(archive: tarfile.TarFile, target: Path) -> None:
    size = 0
    wrapper = None
    for entry in archive:
        parts = PurePosixPath(entry.name).parts
        if not parts or parts[0] == "/" or ".." in parts:
            raise ValueError(f"Invalid repository archive path {entry.name!r}")
        if wrapper is None:
            wrapper = parts[0]
        if parts[0] != wrapper or not (entry.isdir() or entry.isfile()):
            raise ValueError(f"Unsupported repository archive entry {entry.name!r}")
        if len(parts) == 1 and not entry.isdir():
            raise ValueError("Expected archive entries inside the repository folder")
        size += entry.size
        if size > _MAX_ARCHIVE_BYTES:
            raise ValueError("GitHub repository archive exceeds the extraction limit")
        destination = target.joinpath(*parts[1:])
        if entry.isdir():
            destination.mkdir(parents=True, exist_ok=True)
            continue
        destination.parent.mkdir(parents=True, exist_ok=True)
        source = archive.extractfile(entry)
        assert source is not None
        with source, destination.open("xb") as output:
            shutil.copyfileobj(source, output)
        destination.chmod(entry.mode & 0o777)
    if wrapper is None:
        raise ValueError("GitHub repository archive is empty")
