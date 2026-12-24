"""Tests for loading experiment datasets from GitHub, against a stand-in for its two hosts."""

import asyncio
import hashlib
import io
import json
from urllib.error import HTTPError
from urllib.parse import unquote

import pytest

from temporal_agent_kit.evals.datasets import DatasetRef, Task, TaskRef
from temporal_agent_kit.evals.datasets import github_loader
from temporal_agent_kit.evals.datasets.github_loader import GitHubDatasetLoader, GitHubTaskFiles

REVISION = "a" * 40
REPOSITORY = f"github://example/datasets@{REVISION}"
API = f"https://api.github.com/repos/example/datasets/git/trees/{REVISION}"
RAW = f"https://raw.githubusercontent.com/example/datasets/{REVISION}/"


class GitHub:
    """A repository's files by path, served as GitHub's tree API and raw file host do."""

    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}
        # Folders the API lists only in part.
        self.truncated: set[str] = set()
        # What the raw host serves instead of a file's committed contents.
        self.served: dict[str, bytes] = {}
        self.modes: dict[str, str] = {}
        self.listed: list[str] = []
        self.raw_reads: list[str] = []
        # Each listed folder's path, by the SHA it was listed with.
        self.folders: dict[str, str] = {}

    def urlopen(self, url: str, timeout: float) -> io.BytesIO:
        if url.startswith(RAW):
            path = unquote(url.removeprefix(RAW))
            self.raw_reads.append(path)
            data = self.served.get(path, self.files.get(path))
            if data is None:
                raise HTTPError(url, 404, "Not Found", {}, None)  # type: ignore[arg-type]
            return io.BytesIO(data)
        assert url.endswith("?recursive=1")
        tree = url.removesuffix("?recursive=1")
        if tree.startswith(API):
            folder = unquote(tree.removeprefix(API).removeprefix(":"))
        else:
            folder = self.folders[tree.removeprefix(API.removesuffix(REVISION))]
        self.listed.append(folder)
        prefix = f"{folder}/" if folder else ""
        entries: dict[str, dict[str, str]] = {}
        for path, body in self.files.items():
            if not path.startswith(prefix):
                continue
            relative = path.removeprefix(prefix)
            parts = relative.split("/")
            for depth in range(1, len(parts)):
                parent = "/".join(parts[:depth])
                sha = hashlib.sha1(f"tree {prefix}{parent}".encode()).hexdigest()
                self.folders[sha] = f"{prefix}{parent}"
                entries[parent] = {"path": parent, "type": "tree", "mode": "040000", "sha": sha}
            sha = hashlib.sha1(f"blob {len(body)}\0".encode() + body).hexdigest()
            entries[relative] = {
                "path": relative, "type": "blob", "mode": self.modes.get(path, "100644"), "sha": sha
            }
        if not entries:
            raise HTTPError(url, 404, "Not Found", {}, None)  # type: ignore[arg-type]
        return io.BytesIO(
            json.dumps(
                {
                    "tree": list(entries.values()),
                    "truncated": folder in self.truncated,
                }
            ).encode()
        )


@pytest.fixture
def repository(monkeypatch):
    fake = GitHub()
    monkeypatch.setattr(github_loader, "urlopen", fake.urlopen)
    return fake


async def _load(ref: TaskRef[GitHubTaskFiles]) -> Task:
    recorded = TaskRef[GitHubTaskFiles].model_validate_json(ref.model_dump_json())
    return await GitHubDatasetLoader().load_task(recorded)


async def test_one_api_request_covers_a_dataset_and_its_tasks_across_workers(repository):
    names = [f"task-{n:03}" for n in range(100)]
    repository.files = {f"evals/{name}/instruction.md": name.encode() for name in names}
    manifest = await GitHubDatasetLoader().read_dataset(DatasetRef(uri=f"{REPOSITORY}/evals"))
    tasks = await asyncio.gather(*(_load(ref) for ref in manifest.tasks))

    assert manifest.source_revision == REVISION
    assert [task.id for task in tasks] == names
    assert [task.instruction for task in tasks] == names
    assert repository.listed == ["evals"]


async def test_truncated_tree_fails_dataset_preparation(repository):
    repository.files = {"evals/food/instruction.md": b"Hello."}
    repository.truncated = {"evals"}
    with pytest.raises(ValueError, match="truncated directory listing"):
        await GitHubDatasetLoader().read_dataset(DatasetRef(uri=f"{REPOSITORY}/evals"))


async def test_manifest_selects_tasks_and_their_settings(repository):
    repository.files = {
        "evals/dataset.toml": b'[[tasks]]\nname = "food"\npath = "group/food ideas"\n'
        b'[[tasks]]\nname = "travel"\n[[tasks]]\nname = "absent"\n',
        "evals/group/food ideas/instruction.md": b"Give me two options.\n",
        "evals/group/food ideas/task.toml": b"[agent]\ntimeout_sec = 30\n",
        "evals/group/food ideas/environment/Dockerfile": b"FROM alpine\n",
        "evals/group/food ideas/steps/one.md": b"Step one.\n",
        "evals/travel/instruction.md": b"Where to?\n",
        "evals/unlisted/instruction.md": b"Not in the manifest.\n",
    }
    loader = GitHubDatasetLoader()

    manifest = await loader.read_dataset(DatasetRef(uri=f"{REPOSITORY}/evals/dataset.toml"))
    assert repository.raw_reads == ["evals/dataset.toml"]
    food_ref, travel_ref, absent_ref = manifest.tasks
    food, travel = await _load(food_ref), await _load(travel_ref)

    assert (food.id, travel.id) == ("food", "travel")
    assert food.instruction == "Give me two options.\n"
    assert food.agent.timeout_sec == 30
    assert food.environment is not None
    assert food.environment.sandbox_files_uri == (
        f"{REPOSITORY}/evals/group/food%20ideas/environment"
    )
    assert travel.environment is None
    with pytest.raises(ValueError, match="instruction.md is missing"):
        await _load(absent_ref)
    assert repository.listed == ["evals"]
    assert set(repository.raw_reads) == {
        "evals/dataset.toml",
        "evals/group/food ideas/instruction.md",
        "evals/group/food ideas/task.toml",
        "evals/travel/instruction.md",
    }


@pytest.mark.parametrize("folder", ["", "evals"], ids=["repository-root", "folder"])
async def test_immediate_task_folders_are_discovered_in_name_order(repository, folder):
    prefix = f"{folder}/" if folder else ""
    repository.files = {
        f"{prefix}z-last/task.toml": b"",
        f"{prefix}a-first/instruction.md": b"Hello.",
        f"{prefix}other/nested/instruction.md": b"Too deep.",
        f"{prefix}README.md": b"Tasks.",
    }

    manifest = await GitHubDatasetLoader().read_dataset(DatasetRef(uri=f"{REPOSITORY}/{folder}"))

    assert [ref.id for ref in manifest.tasks] == ["a-first", "z-last"]


async def test_a_task_folder_is_a_dataset_of_one_task(repository):
    repository.files = {"instruction.md": b"Hello."}
    loader = GitHubDatasetLoader()

    manifest = await loader.read_dataset(DatasetRef(uri=REPOSITORY))
    [task_ref] = manifest.tasks
    task = await _load(task_ref)

    assert (task.id, task.instruction) == ("datasets", "Hello.")


@pytest.mark.parametrize(
    ("files", "message"),
    [
        ({"evals/food/task.toml": b""}, "instruction.md is missing"),
        (
            {"evals/food/instruction.md": b"Hi.", "evals/food/environment": b""},
            "environment must be a directory",
        ),
    ],
)
async def test_an_unusable_task_is_rejected(repository, files, message):
    repository.files = files
    manifest = await GitHubDatasetLoader().read_dataset(DatasetRef(uri=f"{REPOSITORY}/evals"))
    [ref] = manifest.tasks

    with pytest.raises(ValueError, match=message):
        await _load(ref)


async def test_contents_that_differ_from_the_commit_are_rejected(repository):
    repository.files = {"evals/food/instruction.md": b"Hello."}
    repository.served = {"evals/food/instruction.md": b"Something else."}
    manifest = await GitHubDatasetLoader().read_dataset(DatasetRef(uri=f"{REPOSITORY}/evals"))
    [ref] = manifest.tasks

    with pytest.raises(ValueError, match="differs from the pinned commit"):
        await _load(ref)


async def test_a_git_symlink_is_not_loaded_as_instruction_text(repository):
    path = "evals/food/instruction.md"
    repository.files = {path: b"../shared/instruction.md"}
    repository.modes = {path: "120000"}
    manifest = await GitHubDatasetLoader().read_dataset(DatasetRef(uri=f"{REPOSITORY}/evals"))
    [ref] = manifest.tasks

    with pytest.raises(ValueError, match="instruction.md must be a regular file"):
        await _load(ref)


async def test_a_missing_folder_is_reported(repository):
    with pytest.raises(ValueError, match="directory was not found"):
        await GitHubDatasetLoader().read_dataset(DatasetRef(uri=f"{REPOSITORY}/evals"))


async def test_a_missing_dataset_toml_is_reported_when_the_uri_names_it(repository):
    repository.files = {"evals/food/instruction.md": b"Hello."}
    with pytest.raises(ValueError, match="file was not found: .*/evals/dataset.toml"):
        await GitHubDatasetLoader().read_dataset(DatasetRef(uri=f"{REPOSITORY}/evals/dataset.toml"))


async def test_requires_a_pinned_revision():
    with pytest.raises(ValueError, match="full commit SHA"):
        await GitHubDatasetLoader().read_dataset(DatasetRef(uri="github://example/datasets@main/x"))


TASK_FILES = {
    "evals/food/instruction.md": b"Hello.",
    "evals/food/task.toml": b"[verifier]\ntimeout_sec = 9\n",
    "evals/food/tests/test.sh": b"#!/bin/sh\n",
    "evals/food/tests/data/odd name.json": b"{}",
    "evals/food/solution/solve.sh": b"SECRET",
}


async def test_a_tasks_tests_are_downloaded_once_for_all_its_trials(repository, tmp_path):
    repository.files = TASK_FILES
    repository.modes = {"evals/food/tests/test.sh": "100755"}
    loader = GitHubDatasetLoader()
    manifest = await loader.read_dataset(DatasetRef(uri=f"{REPOSITORY}/evals"))
    [ref] = manifest.tasks
    assert (await _load(ref)).has_tests
    folders = [tmp_path / str(n) for n in range(3)]
    for folder in folders:
        folder.mkdir()

    await asyncio.gather(*(loader.download_task(ref, folder) for folder in folders))

    for folder in folders:
        assert {
            path.relative_to(folder).as_posix(): path.read_bytes()
            for path in folder.rglob("*")
            if path.is_file()
        } == {
            path.removeprefix("evals/food/"): repository.files[path]
            for path in list(TASK_FILES)[1:4]
        }
        assert (folder / "tests" / "test.sh").stat().st_mode & 0o111
        assert not (folder / "tests" / "data" / "odd name.json").stat().st_mode & 0o111
    assert repository.listed == ["evals", "evals/food/tests"]
    assert repository.raw_reads.count("evals/food/tests/test.sh") == 1


async def test_a_failed_download_of_tests_leaves_no_partial_copy(repository, tmp_path):
    repository.files = TASK_FILES
    repository.served = {"evals/food/tests/data/odd name.json": b"Something else."}
    loader = GitHubDatasetLoader()
    manifest = await loader.read_dataset(DatasetRef(uri=f"{REPOSITORY}/evals"))
    [ref] = manifest.tasks

    with pytest.raises(ValueError, match="differs from the pinned commit"):
        await loader.download_task(ref, tmp_path)
    assert not (tmp_path / "tests").exists()

    repository.served = {}
    await loader.download_task(ref, tmp_path)
    assert (tmp_path / "tests" / "data" / "odd name.json").read_bytes() == b"{}"


async def test_a_task_without_a_test_script_has_no_tests(repository, tmp_path):
    repository.files = {
        "evals/food/instruction.md": b"Hello.",
        "evals/food/task.toml": b"has_tests = true\n",
        "evals/food/tests/README.md": b"",
    }
    loader = GitHubDatasetLoader()
    manifest = await loader.read_dataset(DatasetRef(uri=f"{REPOSITORY}/evals"))
    [ref] = manifest.tasks

    assert not (await _load(ref)).has_tests
    with pytest.raises(ValueError, match="tests/test.sh is missing"):
        await loader.download_task(ref, tmp_path)
