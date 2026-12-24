"""Tests for loading experiment datasets from local folders."""

import re

import pytest

from temporal_agent_kit.evals.datasets import DatasetRef, VerifierTaskSettings
from temporal_agent_kit.evals.datasets.folder_loader import FolderDatasetLoader


def _task(root, relative_path, instruction="Give me food options.\n", settings=None):
    folder = root / relative_path
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "instruction.md").write_text(instruction, encoding="utf-8")
    if settings is not None:
        (folder / "task.toml").write_text(settings, encoding="utf-8")
    return folder


async def _load_only_task(root):
    loader = FolderDatasetLoader()
    manifest = await loader.read_dataset(DatasetRef(uri=root.as_uri()))
    [task_ref] = manifest.tasks
    return await loader.load_task(task_ref)


async def test_task_folders_are_discovered_in_name_order(tmp_path):
    _task(tmp_path, "z-last")
    _task(tmp_path, "a-first")
    (tmp_path / "not-a-task").mkdir()

    manifest = await FolderDatasetLoader().read_dataset(DatasetRef(uri=tmp_path.as_uri()))

    assert [task.id for task in manifest.tasks] == ["a-first", "z-last"]


async def test_a_task_folder_is_a_dataset_of_one_task(tmp_path):
    folder = _task(tmp_path, "food")
    (folder / "steps").mkdir()
    (folder / "steps" / "one.md").write_text("Step one.\n", encoding="utf-8")
    task = await _load_only_task(folder)

    assert task.id == "food"
    assert task.instruction == "Give me food options.\n"
    assert task.environment is None


async def test_manifest_controls_order_and_membership(tmp_path):
    _task(tmp_path, "first")
    _task(tmp_path, "group/second")
    _task(tmp_path, "other/first")
    _task(tmp_path, "excluded")
    path = tmp_path / "dataset.toml"
    path.write_text(
        """
[dataset]
name = "org/evals"
version = "1"
[[tasks]]
name = "org/second"
path = "group/second"
[[tasks]]
name = "org/first"
digest = "upstream-digest"
[[tasks]]
name = "other/first"
path = "other/first"
[metadata.harbor.lint]
rules = ["../scripts/lint/rules"]
""",
        encoding="utf-8",
    )

    manifest = await FolderDatasetLoader().read_dataset(DatasetRef(uri=path.as_uri()))

    assert [task.id for task in manifest.tasks] == ["org/second", "org/first", "other/first"]
    assert [task.uri for task in manifest.tasks] == [
        (tmp_path / "group/second").as_uri(),
        (tmp_path / "first").as_uri(),
        (tmp_path / "other/first").as_uri(),
    ]
    assert manifest.name == "org/evals"
    assert manifest.version == "1"


@pytest.mark.parametrize(
    ("settings", "field"),
    [
        ("[dataset]\nname = 123\n", "dataset.name"),
        ("[[tasks]]\npath = 'food'\n", "tasks.0.name"),
        ("tasks = []\n", "tasks"),
    ],
)
async def test_invalid_manifest_fields_report_their_location(tmp_path, settings, field):
    (tmp_path / "dataset.toml").write_text(settings, encoding="utf-8")

    with pytest.raises(ValueError, match=rf"/dataset\.toml: {re.escape(field)}: "):
        await FolderDatasetLoader().read_dataset(DatasetRef(uri=tmp_path.as_uri()))


async def test_sandbox_eval_and_timeout_settings_are_normalized(tmp_path):
    _task(
        tmp_path,
        "sandbox",
        settings="""
[task]
description = "Descriptive source metadata."
[eval]
suite = "SandboxEvals"
params = { expected = "paris" }
[environment]
docker_image = "python:3.13-slim"
cpus = 2
memory_mb = 4096
storage_mb = 10240
gpus = 2
build_timeout_sec = 1200
sandbox_files_uri = "file:///elsewhere"
network = { mode = "none" }
[agent]
timeout_sec = 60.5
user = "analyst"
network_mode = "allowlist"
allowed_hosts = ["example.com"]
persona = "strict"
[verifier]
timeout_sec = 30
environment_mode = "shared"
""",
    )

    task = await _load_only_task(tmp_path)

    assert task.eval.suite == "SandboxEvals"
    assert task.eval.params == {"expected": "paris"}
    assert task.agent.timeout_sec == 60.5
    assert task.agent.user == "analyst"
    assert task.agent.network_mode == "allowlist"
    assert task.agent.allowed_hosts == ["example.com"]
    assert task.agent.model_extra == {"persona": "strict"}
    assert task.verifier.timeout_sec == 30
    sandbox = task.environment
    assert sandbox is not None
    assert (sandbox.cpus, sandbox.memory_mb, sandbox.storage_mb) == (2, 4096, 10240)
    assert sandbox.gpus == 2
    assert sandbox.docker_image == "python:3.13-slim"
    assert sandbox.build_timeout_sec == 1200
    assert sandbox.model_extra == {"network": {"mode": "none"}}
    assert sandbox.sandbox_files_uri is None


@pytest.mark.parametrize(
    ("settings", "field"),
    [
        ("eval = false\n", "eval"),
        ("[environment]\ngpus = -1\n", "environment.gpus"),
        ('[agent]\ntimeout_sec = "30"\n', "agent.timeout_sec"),
        ("[verifier]\ntimeout_sec = inf\n", "verifier.timeout_sec"),
        ("[eval]\nsuite = false\n", "eval.suite"),
        ("[eval]\ndefault_suite = 'SupportEvals'\n", "eval.default_suite"),
    ],
)
async def test_invalid_task_fields_report_their_location(tmp_path, settings, field):
    _task(tmp_path, "food", settings=settings)

    with pytest.raises(ValueError, match=rf"^task\.toml: {re.escape(field)}: "):
        await _load_only_task(tmp_path)


async def test_allowed_hosts_without_a_network_mode_is_rejected(tmp_path):
    _task(tmp_path, "food", settings='[agent]\nallowed_hosts = ["example.com"]\n')

    with pytest.raises(ValueError, match="^task.toml: agent: .*allowed_hosts requires a network_mode"):
        await _load_only_task(tmp_path)


@pytest.mark.parametrize(
    "settings",
    ['[verifier]\nenvironment_mode = "separate"\n', "[verifier.environment]\ncpus = 1\n"],
    ids=["mode", "environment"],
)
async def test_a_separate_verifier_environment_is_ignored(tmp_path, settings):
    _task(tmp_path, "food", settings=settings)

    task = await _load_only_task(tmp_path)

    assert task.verifier == VerifierTaskSettings()
    assert task.environment is None


async def test_a_manifest_path_outside_the_dataset_is_rejected(tmp_path):
    (tmp_path / "dataset.toml").write_text(
        '[[tasks]]\nname = "task"\npath = "../outside"\n', encoding="utf-8"
    )

    with pytest.raises(ValueError, match="path inside the dataset"):
        await FolderDatasetLoader().read_dataset(DatasetRef(uri=tmp_path.as_uri()))


async def test_linked_task_files_and_folders_load_like_any_other(tmp_path):
    shared = _task(tmp_path, "shared/source", settings="[agent]\ntimeout_sec = 30\n")
    (shared / "environment").mkdir()
    dataset = tmp_path / "dataset"
    linked_files = dataset / "linked-files"
    linked_files.mkdir(parents=True)
    for name in ("instruction.md", "task.toml", "environment"):
        (linked_files / name).symlink_to(shared / name)
    (dataset / "linked-folder").symlink_to(shared, target_is_directory=True)
    loader = FolderDatasetLoader()

    manifest = await loader.read_dataset(DatasetRef(uri=dataset.as_uri()))
    tasks = [await loader.load_task(ref) for ref in manifest.tasks]

    assert [task.id for task in tasks] == ["linked-files", "linked-folder"]
    for task in tasks:
        assert task.instruction == "Give me food options.\n"
        assert task.agent.timeout_sec == 30
        assert task.environment is not None
        assert task.environment.sandbox_files_uri == (dataset / task.id / "environment").as_uri()


async def test_task_settings_must_be_a_regular_file(tmp_path):
    folder = _task(tmp_path, "food")
    (folder / "task.toml").mkdir()

    with pytest.raises(ValueError, match="task.toml must be a regular file"):
        await _load_only_task(tmp_path)


async def test_only_a_tasks_settings_and_tests_are_downloaded(tmp_path):
    folder = _task(tmp_path / "dataset", "food", settings="[verifier]\ntimeout_sec = 9\n")
    (folder / "solution").mkdir()
    (folder / "tests" / "data").mkdir(parents=True)
    (folder / "tests" / "data" / "a.json").write_text("{}", encoding="utf-8")
    (folder / "tests" / "test.sh").write_text("#!/bin/sh\n", encoding="utf-8")
    (folder / "tests" / "test.sh").chmod(0o755)
    loader = FolderDatasetLoader()
    [ref] = (await loader.read_dataset(DatasetRef(uri=(tmp_path / "dataset").as_uri()))).tasks
    target = tmp_path / "target"
    target.mkdir()

    assert (await loader.load_task(ref)).has_tests
    await loader.download_task(ref, target)

    assert sorted(path.relative_to(target).as_posix() for path in target.rglob("*")) == [
        "task.toml", "tests", "tests/data", "tests/data/a.json", "tests/test.sh"
    ]
    assert (target / "tests" / "test.sh").stat().st_mode & 0o111


async def test_a_task_without_a_test_script_has_no_tests(tmp_path):
    folder = _task(tmp_path, "food", settings="has_tests = true\n")
    (folder / "tests").mkdir()

    assert not (await _load_only_task(tmp_path)).has_tests
