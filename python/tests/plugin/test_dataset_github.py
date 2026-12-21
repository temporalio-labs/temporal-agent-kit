import hashlib
import io
import json
import unittest
from unittest.mock import call, patch
from urllib.error import HTTPError

from temporal_agent_kit.evals.datasets import DatasetRef
from temporal_agent_kit.evals.datasets.github import GitHubDatasetLoader


class TestGitHubDatasetLoader(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.revision = "a" * 40
        self.tree_id = "b" * 40
        self.dataset_tree_id = "c" * 40
        self.ref = DatasetRef(uri=f"github://example/datasets@{self.revision}/tasks")
        self.raw = f"https://raw.githubusercontent.com/example/datasets/{self.revision}/tasks"
        self.commit = f"https://api.github.com/repos/example/datasets/git/commits/{self.revision}"
        self.root_tree = f"https://api.github.com/repos/example/datasets/git/trees/{self.tree_id}"
        self.tree = f"https://api.github.com/repos/example/datasets/git/trees/{self.dataset_tree_id}?recursive=1"
        self.root_listing = json.dumps({"truncated": False, "tree": [
            {"path": "tasks", "type": "tree", "mode": "040000", "sha": self.dataset_tree_id}
        ]}).encode()
        self.loader = GitHubDatasetLoader()

    async def test_loads_task_definition_and_references_build_files(self):
        manifest_toml = (
            b'[[tasks]]\nname = "food"\npath = "food ideas"\n[[tasks]]\nname = "travel"\n'
        )
        instruction = b"Give me two options.\n"
        task_toml = b"[environment]\ncpus = 1\n"
        dockerfile = b"FROM alpine\n"
        script = b"#!/bin/sh\nexit 0\n"
        entries = [
            {"path": path, "type": "tree", "mode": "040000", "sha": self.tree_id}
            for path in ("food ideas", "food ideas/environment", "travel")
        ]
        for path, body, mode in (
            ("dataset.toml", manifest_toml, "100644"),
            ("food ideas/instruction.md", instruction, "100644"),
            ("food ideas/task.toml", task_toml, "100644"),
            ("food ideas/environment/Dockerfile", dockerfile, "100644"),
            ("food ideas/environment/setup.sh", script, "100755"),
            ("travel/instruction.md", b"Suggest two places.\n", "100644"),
        ):
            digest = hashlib.sha1(f"blob {len(body)}\0".encode() + body).hexdigest()
            entries.append({"path": path, "type": "blob", "mode": mode, "sha": digest})
        responses = {
            f"{self.raw}/dataset.toml": manifest_toml,
            self.commit: json.dumps({"tree": {"sha": self.tree_id}}).encode(),
            self.root_tree: self.root_listing,
            self.tree: json.dumps({"truncated": False, "tree": entries}).encode(),
            f"{self.raw}/food%20ideas/instruction.md": instruction,
            f"{self.raw}/food%20ideas/task.toml": task_toml,
        }
        with patch(
            "temporal_agent_kit.evals.datasets.github.urlopen",
            side_effect=lambda url, **kwargs: io.BytesIO(responses[url]),
        ) as fetch:
            manifest = await self.loader.read_dataset(self.ref)
            self.assertEqual(manifest.source_revision, self.revision)
            self.assertEqual([ref.id for ref in manifest.tasks], ["food", "travel"])
            self.assertEqual(fetch.call_args_list, [
                call(f"{self.raw}/dataset.toml", timeout=30),
                call(self.commit, timeout=30),
                call(self.root_tree, timeout=30),
                call(self.tree, timeout=30),
            ])
            fetch.reset_mock()

            task = await self.loader.load_task(manifest.tasks[0])
            self.assertEqual(task.instruction, instruction.decode())
            assert task.sandbox is not None and task.sandbox.build_context is not None
            context = task.sandbox.build_context
            self.assertEqual(context.task_uri, f"{self.ref.uri}/food%20ideas")
            self.assertEqual(
                [(file.path, file.mode) for file in context.files],
                [("Dockerfile", 0o644), ("setup.sh", 0o755)],
            )
            source_digests = {entry["path"]: "git:" + entry["sha"] for entry in entries}
            for file in context.files:
                self.assertEqual(file.digest, source_digests[f"food ideas/environment/{file.path}"])
            self.assertEqual(fetch.call_args_list, [
                call(f"{self.raw}/food%20ideas/instruction.md", timeout=30),
                call(f"{self.raw}/food%20ideas/task.toml", timeout=30),
            ])

    async def test_discovers_tasks_without_manifest(self):
        entries = [
            {"path": path, "type": "tree", "mode": "040000", "sha": self.tree_id}
            for path in ("z-last", "a-first", "other")
        ]
        entries.extend(
            {"path": path, "type": "blob", "mode": "100644", "sha": self.revision}
            for path in ("z-last/task.toml", "a-first/instruction.md", "other/README.md")
        )
        with patch("temporal_agent_kit.evals.datasets.github.urlopen", side_effect=[
            HTTPError(f"{self.raw}/dataset.toml", 404, "Not found", {}, None),
            io.BytesIO(json.dumps({"tree": {"sha": self.tree_id}}).encode()),
            io.BytesIO(self.root_listing),
            io.BytesIO(json.dumps({"truncated": False, "tree": entries}).encode()),
        ]):
            manifest = await self.loader.read_dataset(self.ref)
        self.assertEqual([ref.id for ref in manifest.tasks], ["a-first", "z-last"])

    async def test_requires_a_pinned_revision(self):
        with self.assertRaisesRegex(ValueError, "full commit SHA"):
            await self.loader.read_dataset(DatasetRef(uri="github://example/datasets@main/tasks"))
