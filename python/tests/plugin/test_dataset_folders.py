import hashlib
import unittest
from datetime import timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from temporal_agent_kit.evals.datasets import DatasetRef
from temporal_agent_kit.evals.datasets.local import FolderDatasetLoader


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

    async def test_normalizes_sandbox_and_eval_settings(self):
        folder = self.task("sandbox")
        (folder / "task.toml").write_text(
            '''
[task]
description = "Descriptive source metadata."
[eval]
suite = "SandboxEvals"
params = { expected = "paris" }
[environment]
cpus = 2
memory_mb = 4096
storage_mb = 10240
gpus = 2
build_timeout_sec = 1200
network = { mode = "none" }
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
        task = await self.loader.load_task(self.ref, "sandbox")
        self.assertEqual(task.eval_suite, "SandboxEvals")
        self.assertEqual(task.eval_params, {"expected": "paris"})
        self.assertEqual(task.agent_timeout, timedelta(seconds=60.5))
        self.assertEqual(task.verifier_timeout, timedelta(seconds=30))
        sandbox = task.sandbox
        assert sandbox is not None and sandbox.build_context is not None
        self.assertEqual((sandbox.cpus, sandbox.memory_mb, sandbox.storage_mb), (2, 4096, 10240))
        self.assertEqual(sandbox.gpus, 2)
        self.assertEqual(sandbox.build_timeout, timedelta(seconds=1200))
        self.assertEqual(sandbox.options, {"network": {"mode": "none"}})
        [build_file] = sandbox.build_context.files
        self.assertEqual(build_file.path, "Dockerfile")
        self.assertEqual(build_file.sha256, hashlib.sha256(b"FROM alpine\n").hexdigest())

    async def test_reports_invalid_sandbox_settings_with_task_name(self):
        folder = self.task("gpu")
        (folder / "task.toml").write_text("[environment]\ngpus = -1\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, r"(?s)Task 'gpu'.*environment.gpus"):
            await self.loader.load_task(self.ref, "gpu")

    async def test_verifier_environment_mode_does_not_change_the_normalized_task(self):
        folder = self.task("sandbox")
        settings = folder / "task.toml"
        verifier_settings = "[verifier]\ntimeout_sec = 30\n"
        settings.write_text(verifier_settings, encoding="utf-8")
        task = await self.loader.load_task(self.ref, "sandbox")

        settings.write_text(verifier_settings + 'environment_mode = "separate"\n', encoding="utf-8")

        self.assertEqual(await self.loader.load_task(self.ref, "sandbox"), task)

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
        folder = self.task("sandbox")
        environment = folder / "environment"
        environment.mkdir()
        compose = environment / "compose.yaml"
        compose.write_text("services:\n  app:\n    image: alpine\n", encoding="utf-8")
        task = await self.loader.load_task(self.ref, "sandbox")
        assert task.sandbox is not None
        context = task.sandbox.build_context
        assert context is not None
        async with self.loader.stage_build_context(context) as staged:
            self.assertEqual((staged / "compose.yaml").read_bytes(), compose.read_bytes())
        self.assertFalse(staged.exists())
        compose.write_text("services:\n  app:\n    image: busybox\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "changed after preparation"):
            async with self.loader.stage_build_context(context):
                self.fail("Changed build context was staged")
