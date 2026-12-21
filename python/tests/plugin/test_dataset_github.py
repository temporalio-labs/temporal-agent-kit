import hashlib
import io
import json
import unittest
from unittest.mock import patch
from urllib.error import HTTPError

from temporal_agent_kit.evals.datasets import DatasetRef
from temporal_agent_kit.evals.datasets.github import GitHubDatasetLoader


def file_entry(name: str, body: bytes) -> dict[str, str]:
    return {
        "name": name,
        "type": "file",
        "sha": hashlib.sha1(f"blob {len(body)}\0".encode() + body).hexdigest(),
    }


class TestGitHubDatasetLoader(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.revision = "a" * 40
        self.ref = DatasetRef(uri=f"github://example/datasets@{self.revision}/tasks")
        self.raw = f"https://raw.githubusercontent.com/example/datasets/{self.revision}/tasks"
        self.api = "https://api.github.com/repos/example/datasets/contents/tasks"
        self.loader = GitHubDatasetLoader()

    def directory(self, path: str = "") -> str:
        return f"{self.api}{path}?ref={self.revision}"

    async def test_reads_manifest_before_loading_selected_tasks_on_demand(self):
        manifest_toml = (
            b'[[tasks]]\nname = "food"\npath = "food ideas"\n[[tasks]]\nname = "travel"\n'
        )
        instruction = b"Give me two options.\n"
        task_toml = b"[agent]\ntimeout_sec = 30\n"
        responses = {
            f"{self.raw}/dataset.toml": manifest_toml,
            self.directory(): json.dumps([
                file_entry("dataset.toml", manifest_toml),
                {"name": "food ideas", "type": "dir"},
                {"name": "travel", "type": "dir"},
            ]).encode(),
        }

        with patch(
            "temporal_agent_kit.evals.datasets.github.urlopen",
            side_effect=lambda url, **kwargs: io.BytesIO(responses[url]),
        ) as fetch:
            manifest = await self.loader.read_dataset(self.ref)
            self.assertEqual(fetch.call_args_list[0].args[0], f"{self.raw}/dataset.toml")
            self.assertEqual(manifest.source_revision, self.revision)
            self.assertEqual([ref.id for ref in manifest.tasks], ["food", "travel"])

            # Task responses become available only when the test starts loading that task.
            responses.update({
                self.directory("/food%20ideas"): json.dumps([
                    file_entry("instruction.md", instruction),
                    file_entry("task.toml", task_toml),
                    {"name": "environment", "type": "dir"},
                ]).encode(),
                f"{self.raw}/food%20ideas/instruction.md": instruction,
                f"{self.raw}/food%20ideas/task.toml": task_toml,
            })
            task = await self.loader.load_task(manifest.tasks[0])

        self.assertEqual(task.instruction, instruction.decode())
        self.assertEqual(task.agent_timeout.total_seconds(), 30)
        assert task.sandbox is not None
        self.assertEqual(task.sandbox.sandbox_files_uri, f"{self.ref.uri}/food%20ideas/environment")

    async def test_discovers_immediate_tasks_without_manifest(self):
        responses = {
            self.directory(): json.dumps([
                {"name": "z-last", "type": "dir"},
                {"name": "a-first", "type": "dir"},
                {"name": "other", "type": "dir"},
            ]).encode(),
            self.directory("/z-last"): json.dumps([file_entry("task.toml", b"")]).encode(),
            self.directory("/a-first"): json.dumps([
                file_entry("instruction.md", b"Give me two options.\n"),
                {"name": "environment", "type": "dir"},
            ]).encode(),
            self.directory("/other"): json.dumps([{"name": "nested", "type": "dir"}]).encode(),
        }

        def open_url(url, **kwargs):
            if url == f"{self.raw}/dataset.toml":
                raise HTTPError(url, 404, "Not found", {}, None)
            return io.BytesIO(responses[url])

        with patch("temporal_agent_kit.evals.datasets.github.urlopen", side_effect=open_url):
            manifest = await self.loader.read_dataset(self.ref)
        self.assertEqual([ref.id for ref in manifest.tasks], ["a-first", "z-last"])

    async def test_requires_a_pinned_revision(self):
        with self.assertRaisesRegex(ValueError, "full commit SHA"):
            await self.loader.read_dataset(DatasetRef(uri="github://example/datasets@main/tasks"))
