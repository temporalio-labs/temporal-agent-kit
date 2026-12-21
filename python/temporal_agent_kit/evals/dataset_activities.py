"""Prepare dataset inputs once on the experiment worker."""

import asyncio
import hashlib
import json
import tarfile
from typing import Any

from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError
from referencing import Registry
from referencing.exceptions import Unresolvable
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
    """Bind dataset preparation to the loader and eval suites on this worker."""

    def __init__(self, loader: DatasetLoader, suites: list[type[EvalSuite[Any]]]) -> None:
        self._loader = loader
        self._suites = {}
        self._task_suites: dict[str, str] = {}
        for suite in suites:
            name, declaration = _suite_spec(suite)
            self._suites[name] = declaration
            if declaration.task is not None:
                if declaration.task in self._task_suites:
                    raise ValueError(f"Duplicate eval suites for task {declaration.task!r}")
                self._task_suites[declaration.task] = name

    @activity.defn(name=PREPARE_DATASET_ACTIVITY)
    async def prepare(
        self, dataset: ExperimentDataset, workspace_startup_field: str | None
    ) -> PreparedDataset:
        async def heartbeat() -> None:
            while True:
                activity.heartbeat()
                await asyncio.sleep(10)

        timer = asyncio.create_task(heartbeat())
        try:
            return await self._prepare(dataset, workspace_startup_field)
        except (FileNotFoundError, ValueError, SchemaError, Unresolvable, tarfile.TarError) as exc:
            raise ApplicationError(
                str(exc), type="InvalidExperimentDataset", non_retryable=True
            ) from exc
        finally:
            timer.cancel()
            await asyncio.gather(timer, return_exceptions=True)

    async def _prepare(
        self, dataset: ExperimentDataset, workspace_startup_field: str | None
    ) -> PreparedDataset:
        manifest = await self._loader.read_dataset(dataset.ref)
        if not manifest.task_ids or len(set(manifest.task_ids)) != len(manifest.task_ids):
            raise ValueError("Dataset must contain a nonempty list of unique task IDs")
        Draft202012Validator.check_schema(dataset.payload_schema)
        validator = Draft202012Validator(dataset.payload_schema, registry=Registry())
        tasks = []
        settings = {}
        problems = []
        for task_id in manifest.task_ids:
            try:
                task = await self._loader.load_task(dataset.ref, task_id)
                if task.id != task_id:
                    raise ValueError(f"loader returned task {task.id!r}")
                if task.workspace is not None and workspace_startup_field is None:
                    raise ValueError("requires a workspace startup field")
                payload = {dataset.instruction_field: task.instruction}
                error = next(validator.iter_errors(payload), None)
                if error is not None:
                    raise ValueError(f"invalid handler payload: {error.message}")
                suite = (
                    task.eval_suite
                    or self._task_suites.get(task.name or task.id)
                    or manifest.default_eval_suite
                )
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
                        payload=payload,
                        eval_suite=suite,
                        eval_params=task.eval_params,
                    )
                )
                settings[task.id] = TrialSettings(
                    workspace=task.workspace,
                    agent_timeout=task.agent_timeout,
                    verifier_timeout=task.verifier_timeout,
                )
            except (ValueError, Unresolvable) as exc:
                problems.append(f"{task_id}: {exc}")
        if problems:
            raise ValueError("Dataset preparation failed:\n" + "\n".join(problems))
        prepared = PreparedDataset(manifest=manifest, tasks=tasks, settings=settings, digest="")
        identity = prepared.model_dump(mode="json", exclude={"digest", "manifest"})
        for task_settings in identity["settings"].values():
            workspace = task_settings["workspace"]
            if workspace is not None and workspace["build_context"] is not None:
                # A source URI or digest pin does not affect the identity of the prepared bytes.
                workspace["build_context"].pop("dataset")
        encoded = json.dumps(identity, sort_keys=True, separators=(",", ":"), allow_nan=False)
        digest = "sha256:" + hashlib.sha256(encoded.encode("utf-8")).hexdigest()
        if dataset.ref.digest is not None and dataset.ref.digest != digest:
            raise ValueError(f"Dataset digest mismatch: expected {dataset.ref.digest}, got {digest}")
        return prepared.model_copy(update={"digest": digest})
