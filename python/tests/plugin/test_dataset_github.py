"""Tests for loading experiment datasets from GitHub, against a stand-in for its two hosts."""

import asyncio
import hashlib
import io
import json
from urllib.error import HTTPError
from urllib.parse import unquote

import pytest

from temporal_agent_kit.evals.datasets import DatasetRef, TaskRef
from temporal_agent_kit.evals.datasets import github
from temporal_agent_kit.evals.datasets.github import GitHubDatasetLoader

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

    def urlopen(self, url: str, timeout: float) -> io.BytesIO:
        if url.startswith(RAW):
            path = unquote(url.removeprefix(RAW))
            self.raw_reads.append(path)
            data = self.served.get(path, self.files.get(path))
            if data is None:
                raise HTTPError(url, 404, "Not Found", {}, None)  # type: ignore[arg-type]
            return io.BytesIO(data)
        assert url.startswith(API)
        recursive = url.endswith("?recursive=1")
        folder = unquote(url.removeprefix(API).removesuffix("?recursive=1").removeprefix(":"))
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
                entries[parent] = {"path": parent, "type": "tree", "mode": "040000", "sha": "tree"}
            sha = hashlib.sha1(f"blob {len(body)}\0".encode() + body).hexdigest()
            entries[relative] = {
                "path": relative, "type": "blob", "mode": self.modes.get(path, "100644"), "sha": sha
            }
        if not entries:
            raise HTTPError(url, 404, "Not Found", {}, None)  # type: ignore[arg-type]
        return io.BytesIO(
            json.dumps(
                {
                    "tree": [entry for name, entry in entries.items() if recursive or "/" not in name],
                    "truncated": recursive and folder in self.truncated,
                }
            ).encode()
        )


@pytest.fixture
def repository(monkeypatch):
    fake = GitHub()
    monkeypatch.setattr(github, "urlopen", fake.urlopen)
    return fake


async def test_one_listing_reads_the_dataset_and_loads_every_task(repository):
    names = [f"task-{n:03}" for n in range(100)]
    repository.files = {f"evals/{name}/instruction.md": name.encode() for name in names}
    loader = GitHubDatasetLoader()

    manifest = await loader.read_dataset(DatasetRef(uri=f"{REPOSITORY}/evals"))
    tasks = await asyncio.gather(*(loader.load_task(ref) for ref in manifest.tasks))

    assert manifest.source_revision == REVISION
    assert [task.id for task in tasks] == names
    assert [task.instruction for task in tasks] == names
    assert repository.listed == ["evals"]


async def test_a_worker_that_did_not_read_the_dataset_lists_sibling_tasks_once(repository):
    names = ["first", "second", "third"]
    repository.files = {f"evals/{name}/instruction.md": b"Hello." for name in names}
    loader = GitHubDatasetLoader()

    await asyncio.gather(
        *(loader.load_task(TaskRef(id=n, uri=f"{REPOSITORY}/evals/{n}")) for n in names)
    )

    assert repository.listed == ["evals"]


async def test_a_task_whose_siblings_cannot_all_be_listed_is_listed_alone(repository):
    repository.files = {"evals/food/instruction.md": b"Hello."}
    repository.truncated = {"evals"}

    task = await GitHubDatasetLoader().load_task(TaskRef(id="food", uri=f"{REPOSITORY}/evals/food"))

    assert task.instruction == "Hello."
    assert repository.listed.count("evals/food") == 1


@pytest.mark.parametrize("explicit_manifest", [False, True], ids=["discovered", "manifest"])
async def test_truncated_tree_uses_shallow_listings_of_the_task_folders(repository, explicit_manifest):
    repository.files = {
        "evals/food/instruction.md": b"Hello.",
        "evals/food/environment/deep/Dockerfile": b"FROM alpine",
        "evals/other/nested/instruction.md": b"Too deep.",
    }
    if explicit_manifest:
        repository.files["evals/dataset.toml"] = b'[[tasks]]\nname = "food"\n'
    repository.truncated = {"evals"}
    loader = GitHubDatasetLoader()

    manifest = await loader.read_dataset(DatasetRef(uri=f"{REPOSITORY}/evals"))
    [ref] = manifest.tasks
    task = await loader.load_task(ref)

    assert task.id == "food"
    assert task.instruction == "Hello."
    assert task.sandbox is not None
    assert task.sandbox.sandbox_files_uri == f"{REPOSITORY}/evals/food/environment"
    assert "evals/food/environment" not in repository.listed


async def test_manifest_selects_tasks_and_their_settings(repository):
    repository.files = {
        "evals/dataset.toml": b'[[tasks]]\nname = "food"\npath = "group/food ideas"\n'
        b'[[tasks]]\nname = "travel"\n',
        "evals/group/food ideas/instruction.md": b"Give me two options.\n",
        "evals/group/food ideas/task.toml": b"[agent]\ntimeout_sec = 30\n",
        "evals/group/food ideas/environment/Dockerfile": b"FROM alpine\n",
        "evals/travel/instruction.md": b"Where to?\n",
        "evals/unlisted/instruction.md": b"Not in the manifest.\n",
    }
    loader = GitHubDatasetLoader()

    manifest = await loader.read_dataset(DatasetRef(uri=f"{REPOSITORY}/evals/dataset.toml"))
    assert repository.raw_reads == ["evals/dataset.toml"]
    food, travel = [await loader.load_task(ref) for ref in manifest.tasks]

    assert (food.id, travel.id) == ("food", "travel")
    assert food.instruction == "Give me two options.\n"
    assert food.agent_timeout is not None and food.agent_timeout.total_seconds() == 30
    assert food.sandbox is not None
    assert food.sandbox.sandbox_files_uri == (
        f"{REPOSITORY}/evals/group/food%20ideas/environment"
    )
    assert travel.sandbox is None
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
    task = await loader.load_task(task_ref)

    assert (task.id, task.instruction) == ("datasets", "Hello.")


@pytest.mark.parametrize(
    ("files", "message"),
    [
        ({"evals/food/task.toml": b""}, "instruction.md is missing"),
        (
            {"evals/food/instruction.md": b"Hi.", "evals/food/steps/one.md": b""},
            "multi-step tasks are unsupported",
        ),
        (
            {"evals/food/instruction.md": b"Hi.", "evals/food/environment": b""},
            "environment must be a directory",
        ),
    ],
)
async def test_an_unusable_task_is_rejected(repository, files, message):
    repository.files = files

    with pytest.raises(ValueError, match=message):
        await GitHubDatasetLoader().load_task(TaskRef(id="food", uri=f"{REPOSITORY}/evals/food"))


async def test_contents_that_differ_from_the_commit_are_rejected(repository):
    repository.files = {"evals/food/instruction.md": b"Hello."}
    repository.served = {"evals/food/instruction.md": b"Something else."}

    with pytest.raises(ValueError, match="differs from the pinned commit"):
        await GitHubDatasetLoader().load_task(TaskRef(id="food", uri=f"{REPOSITORY}/evals/food"))


async def test_a_git_symlink_is_not_loaded_as_instruction_text(repository):
    path = "evals/food/instruction.md"
    repository.files = {path: b"../shared/instruction.md"}
    repository.modes = {path: "120000"}

    with pytest.raises(ValueError, match="instruction.md must be a regular file"):
        await GitHubDatasetLoader().load_task(TaskRef(id="food", uri=f"{REPOSITORY}/evals/food"))


async def test_a_missing_folder_is_reported(repository):
    with pytest.raises(ValueError, match="directory was not found"):
        await GitHubDatasetLoader().read_dataset(DatasetRef(uri=f"{REPOSITORY}/evals"))


async def test_requires_a_pinned_revision():
    with pytest.raises(ValueError, match="full commit SHA"):
        await GitHubDatasetLoader().read_dataset(DatasetRef(uri="github://example/datasets@main/x"))
