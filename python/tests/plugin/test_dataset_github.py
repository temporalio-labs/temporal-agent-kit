import io
import tarfile
import unittest
from unittest.mock import patch

from temporal_agent_kit.evals.datasets import DatasetRef
from temporal_agent_kit.evals.datasets.github import GitHubDatasetLoader


class TestGitHubDatasetLoader(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        revision = "a" * 40
        self.ref = DatasetRef(uri=f"github://example/datasets@{revision}/tasks")
        self.loader = GitHubDatasetLoader()

    async def test_loads_pinned_tasks_and_stages_build_files_by_task_uri(self):
        archive_bytes = io.BytesIO()
        with tarfile.open(fileobj=archive_bytes, mode="w:gz") as archive:
            for path, body in (
                ("dataset.toml", b'[[tasks]]\nname = "food"\npath = "food ideas"\n[[tasks]]\nname = "travel"\n'),
                ("food ideas/instruction.md", b"Give me two options.\n"),
                ("food ideas/environment/Dockerfile", b"FROM alpine\n"),
                ("travel/instruction.md", b"Suggest two places.\n"),
            ):
                entry = tarfile.TarInfo(f"datasets-a/tasks/{path}")
                entry.size = len(body)
                archive.addfile(entry, io.BytesIO(body))
        with patch(
            "temporal_agent_kit.evals.datasets.github.urlopen",
            side_effect=lambda *args, **kwargs: io.BytesIO(archive_bytes.getvalue()),
        ) as fetch:
            manifest, [task, other_task] = await self.loader.load_dataset(self.ref)
            fetch.assert_called_once_with(
                f"https://codeload.github.com/example/datasets/tar.gz/{'a' * 40}", timeout=30
            )
            assert task.sandbox is not None and task.sandbox.build_context is not None
            context = task.sandbox.build_context
            self.assertEqual(context.task_uri, f"{self.ref.uri}/food%20ideas")
            async with GitHubDatasetLoader().stage_build_context(context) as staged:
                self.assertEqual((staged / "Dockerfile").read_bytes(), b"FROM alpine\n")
            self.assertEqual(fetch.call_count, 2)
        self.assertEqual(manifest.source_revision, "a" * 40)
        self.assertEqual((task.id, other_task.id), ("food", "travel"))
        self.assertEqual(task.instruction, "Give me two options.\n")

    async def test_requires_a_pinned_revision(self):
        with self.assertRaisesRegex(ValueError, "full commit SHA"):
            await self.loader.load_dataset(DatasetRef(uri="github://example/datasets@main/tasks"))
