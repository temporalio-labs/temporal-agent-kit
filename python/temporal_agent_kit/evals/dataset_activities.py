"""Prepare dataset inputs once on the experiment worker."""

import asyncio
import hashlib
import json
import tarfile
from typing import Any

from temporalio import activity
from temporalio.exceptions import ApplicationError

from temporal_agent_kit.evals.agent_experiment import (
    ExperimentDataset,
    ExperimentTask,
    PreparedDataset,
    TrialSettings,
)
from temporal_agent_kit.evals.datasets import PREPARE_DATASET_ACTIVITY, DatasetLoader
from temporal_agent_kit.evals.eval_workflow import EvalSuite, _resolve_suite_checks, _suite_spec
from temporal_agent_kit.evals.suite_params import _decode_params


class DatasetActivities:
    def __init__(self, loader: DatasetLoader, suites: list[type[EvalSuite[Any]]]) -> None:
        self._loader = loader
        self._suites = dict(_suite_spec(suite) for suite in suites)

    @activity.defn(name=PREPARE_DATASET_ACTIVITY)
    async def prepare(self, dataset: ExperimentDataset) -> PreparedDataset:
        async def heartbeat() -> None:
            while True:
                activity.heartbeat()
                await asyncio.sleep(10)

        timer = asyncio.create_task(heartbeat())
        try:
            return await self._prepare(dataset)
        except (FileNotFoundError, ValueError, tarfile.TarError) as exc:
            raise ApplicationError(
                str(exc), type="InvalidExperimentDataset", non_retryable=True
            ) from exc
        finally:
            timer.cancel()
            await asyncio.gather(timer, return_exceptions=True)

    async def _prepare(self, dataset: ExperimentDataset) -> PreparedDataset:
        manifest, loaded_tasks = await self._loader.load_dataset(dataset.ref)
        if not loaded_tasks or len({task.id for task in loaded_tasks}) != len(loaded_tasks):
            raise ValueError("Dataset must contain a nonempty list of unique task IDs")
        tasks = []
        settings = {}
        problems = []
        for task in loaded_tasks:
            try:
                suite = task.eval_suite or manifest.default_eval_suite
                if suite is None:
                    raise ValueError("no eval suite selected")
                if suite not in self._suites:
                    raise ValueError(f"eval suite {suite!r} is not registered on this worker")
                declaration = self._suites[suite]
                _resolve_suite_checks(declaration, _decode_params(declaration.params, task.eval_params))
                tasks.append(
                    ExperimentTask(
                        id=task.id,
                        handler=dataset.handler,
                        payload={dataset.instruction_field: task.instruction},
                        eval_suite=suite,
                        eval_params=task.eval_params,
                    )
                )
                settings[task.id] = TrialSettings(
                    sandbox=task.sandbox,
                    agent_timeout=task.agent_timeout,
                    verifier_timeout=task.verifier_timeout,
                )
            except ValueError as exc:
                problems.append(f"{task.id}: {exc}")
        if problems:
            raise ValueError("Dataset preparation failed:\n" + "\n".join(problems))
        prepared = PreparedDataset(manifest=manifest, tasks=tasks, settings=settings, digest="")
        identity = prepared.model_dump(mode="json", exclude={"digest", "manifest"})
        for task_settings in identity["settings"].values():
            sandbox = task_settings["sandbox"]
            if sandbox is None:
                continue
            # Sandbox IDs are assigned per trial, independently of the prepared inputs.
            sandbox.pop("sandbox_id", None)
            if sandbox["build_context"] is not None:
                # Build-file identities are independent of the source reference.
                sandbox["build_context"].pop("task_uri")
        encoded = json.dumps(identity, sort_keys=True, separators=(",", ":"), allow_nan=False)
        digest = "sha256:" + hashlib.sha256(encoded.encode("utf-8")).hexdigest()
        if dataset.ref.digest is not None and dataset.ref.digest != digest:
            raise ValueError(f"Dataset digest mismatch: expected {dataset.ref.digest}, got {digest}")
        return prepared.model_copy(update={"digest": digest})
