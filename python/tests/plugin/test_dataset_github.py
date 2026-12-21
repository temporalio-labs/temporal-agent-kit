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

    async def test_pinned_archive_is_downloaded_once_and_reports_revision(self):
        archive_bytes = io.BytesIO()
        with tarfile.open(fileobj=archive_bytes, mode="w:gz") as archive:
            for path, body in (
                ("instruction.md", b"Give me two options.\n"),
                ("environment/Dockerfile", b"FROM alpine\n"),
            ):
                entry = tarfile.TarInfo(f"datasets-a/tasks/food/{path}")
                entry.size = len(body)
                archive.addfile(entry, io.BytesIO(body))
        with patch(
            "temporal_agent_kit.evals.datasets.github.urlopen",
            return_value=io.BytesIO(archive_bytes.getvalue()),
        ) as fetch:
            manifest = await self.loader.read_dataset(self.ref)
            task = await self.loader.load_task(self.ref, "food")
            assert task.sandbox is not None and task.sandbox.build_context is not None
            context = task.sandbox.build_context
            self.assertEqual(context.dataset, self.ref)
            async with self.loader.stage_build_context(context) as staged:
                self.assertEqual((staged / "Dockerfile").read_bytes(), b"FROM alpine\n")
        fetch.assert_called_once_with(
            f"https://codeload.github.com/example/datasets/tar.gz/{'a' * 40}", timeout=30
        )
        self.assertEqual(manifest.source_revision, "a" * 40)
        self.assertEqual(manifest.task_ids, ("food",))
        self.assertEqual(task.instruction, "Give me two options.\n")

    async def test_requires_a_pinned_revision(self):
        with self.assertRaisesRegex(ValueError, "full commit SHA"):
            await self.loader.read_dataset(DatasetRef(uri="github://example/datasets@main/tasks"))
