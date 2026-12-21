import hashlib
import unittest
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from temporal_agent_kit.evals.dataset_folders import FolderDatasetLoader
from temporal_agent_kit.evals.datasets import DatasetRef


class TestFolderDatasetLoader(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.ref = DatasetRef(uri=self.root.as_uri())
        self.loader = FolderDatasetLoader()

    def task(self, relative_path, instruction="Give me food options.\n"):
        folder = self.root / relative_path
        folder.mkdir(parents=True, exist_ok=True)
        (folder / "instruction.md").write_text(instruction, encoding="utf-8")
        return folder

    async def test_discovers_sorted_folders_and_accepts_single_task(self):
        self.task("z-last")
        folder = self.task("a-first")
        manifest = await self.loader.read_dataset(self.ref)
        self.assertEqual(manifest.task_ids, ("a-first", "z-last"))
        ref = DatasetRef(uri=folder.as_uri())
        self.assertEqual((await self.loader.read_dataset(ref)).task_ids, ("a-first",))
        self.assertEqual(
            (await self.loader.load_task(ref, "a-first")).instruction,
            "Give me food options.\n",
        )

    async def test_manifest_controls_order_and_membership(self):
        self.task("first")
        self.task("group/second")
        self.task("excluded")
        path = self.root / "dataset.toml"
        path.write_text(
            '''
[dataset]
name = "org/evals"
version = "1"
[eval]
default_suite = "DefaultEvals"
[[tasks]]
name = "org/second"
path = "group/second"
[[tasks]]
name = "org/first"
digest = "upstream-digest"
''',
            encoding="utf-8",
        )
        manifest = await self.loader.read_dataset(DatasetRef(uri=path.as_uri()))
        self.assertEqual(manifest.task_ids, ("second", "first"))
        self.assertEqual(manifest.name, "org/evals")
        self.assertEqual(manifest.version, "1")
        self.assertEqual(manifest.default_eval_suite, "DefaultEvals")
        with self.assertRaisesRegex(ValueError, "does not declare task 'excluded'"):
            await self.loader.load_task(self.ref, "excluded")

    async def test_normalizes_workspace_and_eval_settings(self):
        folder = self.task("workspace")
        (folder / "task.toml").write_text(
            '''
[task]
description = "Descriptive source metadata."
[eval]
suite = "WorkspaceEvals"
params = { expected = "paris" }
[environment]
cpus = 2
memory_mb = 4096
storage_mb = 10240
gpus = 0
build_timeout_sec = 1200
[agent]
timeout_sec = 60.5
[verifier]
timeout_sec = 30
environment_mode = "shared"
''',
            encoding="utf-8",
        )
        (folder / "environment").mkdir()
        (folder / "environment" / "Dockerfile").write_bytes(b"FROM alpine\n")
        task = await self.loader.load_task(self.ref, "workspace")
        self.assertEqual(task.eval_suite, "WorkspaceEvals")
        self.assertEqual(task.eval_params, {"expected": "paris"})
        self.assertEqual(task.agent_timeout, timedelta(seconds=60.5))
        self.assertEqual(task.verifier_timeout, timedelta(seconds=30))
        workspace = task.workspace
        self.assertEqual((workspace.cpus, workspace.memory_mb, workspace.storage_mb), (2, 4096, 10240))
        self.assertEqual(workspace.build_timeout, timedelta(seconds=1200))
        [build_file] = workspace.build_context.files
        self.assertEqual(build_file.path, "Dockerfile")
        self.assertEqual(build_file.sha256, hashlib.sha256(b"FROM alpine\n").hexdigest())

    async def test_reports_unsupported_requirements_with_task_name(self):
        folder = self.task("gpu")
        (folder / "task.toml").write_text("[environment]\ngpus = 1\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, r"(?s)Task 'gpu'.*environment.gpus"):
            await self.loader.load_task(self.ref, "gpu")

    async def test_verifier_environment_mode_does_not_change_the_normalized_task(self):
        folder = self.task("workspace")
        settings = folder / "task.toml"
        verifier_settings = "[verifier]\ntimeout_sec = 30\n"
        settings.write_text(verifier_settings, encoding="utf-8")
        task = await self.loader.load_task(self.ref, "workspace")

        settings.write_text(verifier_settings + 'environment_mode = "separate"\n', encoding="utf-8")

        self.assertEqual(await self.loader.load_task(self.ref, "workspace"), task)

    async def test_rejects_escaping_manifest_and_symlinked_instruction(self):
        folder = self.task("task")
        manifest = self.root / "dataset.toml"
        manifest.write_text('[[tasks]]\nname = "task"\npath = "../outside"\n', encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "path inside the dataset"):
            await self.loader.read_dataset(self.ref)
        manifest.unlink()
        instruction = folder / "instruction.md"
        instruction.unlink()
        instruction.symlink_to(self.task("source") / "instruction.md")
        with self.assertRaisesRegex(ValueError, "regular file without symlinks"):
            await self.loader.load_task(self.ref, "task")

    async def test_stage_verifies_prepared_build_context(self):
        folder = self.task("workspace")
        environment = folder / "environment"
        environment.mkdir()
        dockerfile = environment / "Dockerfile"
        dockerfile.write_text("FROM alpine\n", encoding="utf-8")
        task = await self.loader.load_task(self.ref, "workspace")
        assert task.workspace is not None
        context = task.workspace.build_context
        assert context is not None
        async with self.loader.stage_build_context(context) as staged:
            self.assertEqual((staged / "Dockerfile").read_bytes(), dockerfile.read_bytes())
        self.assertFalse(staged.exists())
        dockerfile.write_text("FROM busybox\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "changed after preparation"):
            async with self.loader.stage_build_context(context):
                self.fail("Changed build context was staged")
