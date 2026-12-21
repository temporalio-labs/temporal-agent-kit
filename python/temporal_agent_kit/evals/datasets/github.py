"""Load datasets from public GitHub repositories pinned to a commit SHA."""

import asyncio
import re
import shutil
import tarfile
from collections.abc import Iterator
from contextlib import AbstractAsyncContextManager, contextmanager
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from urllib.error import HTTPError
from urllib.parse import quote, unquote, urlsplit
from urllib.request import urlopen

from temporal_agent_kit.evals.datasets import DatasetManifest, DatasetRef, Task
from temporal_agent_kit.evals.datasets._task_files import read_dataset, stage_build_files
from temporal_agent_kit.sandbox import BuildContextRef

_OWNER = re.compile(r"[A-Za-z0-9-]+")
_REPOSITORY = re.compile(r"([A-Za-z0-9_.-]+)@([a-fA-F0-9]{40})")
_MAX_ARCHIVE_BYTES = 1 << 30


class GitHubDatasetLoader:
    async def load_dataset(self, ref: DatasetRef) -> tuple[DatasetManifest, list[Task]]:
        return await asyncio.to_thread(_load_dataset, ref.uri)

    def stage_build_context(self, context: BuildContextRef) -> AbstractAsyncContextManager[Path]:
        repository, revision, path = _location(context.task_uri)
        return stage_build_files(context, _checkout(repository, revision, path))


def _load_dataset(uri: str) -> tuple[DatasetManifest, list[Task]]:
    repository, revision, path = _location(uri)
    with _checkout(repository, revision) as root:
        def task_uri(folder: Path) -> str:
            relative = quote(folder.relative_to(root).as_posix())
            return f"github://{repository}@{revision}/{relative}"

        manifest, tasks = read_dataset(root / path, task_uri)
    return manifest.model_copy(update={"source_revision": revision}), tasks


def _location(uri: str) -> tuple[str, str, Path]:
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
    return f"{location.netloc}/{match[1]}", match[2].lower(), Path(path)


@contextmanager
def _checkout(repository: str, revision: str, path: Path = Path()) -> Iterator[Path]:
    url = f"https://codeload.github.com/{repository}/tar.gz/{revision}"
    with TemporaryDirectory(prefix="agent-kit-dataset-") as temporary:
        root = Path(temporary).resolve()
        try:
            with urlopen(url, timeout=30) as response:
                with tarfile.open(fileobj=response, mode="r|gz") as archive:
                    _extract(archive, root)
        except HTTPError as exc:
            if exc.code in {404, 410}:
                raise ValueError(f"GitHub revision was not found: {repository}@{revision}") from exc
            raise
        yield root / path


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
