"""Read the reports a Harbor task's ``test.sh`` leaves in ``/logs/verifier``.

They come from a sandbox an agent has used, and can quote a benchmark's hidden tests. So nothing from
them but names and scores is returned, and no error quotes them.
"""

from collections.abc import Iterator, Mapping
from math import isfinite
from typing import Literal

from pydantic import BaseModel, ConfigDict, FiniteFloat, TypeAdapter, ValidationError

__all__ = ["TASK_TEST_REPORTS", "TaskTestScore", "read_task_test_reports"]

TASK_TEST_REPORTS = ("ctrf.json", "reward-details.json")
"""The reports that list a task's tests. The first one a script left is read, and the other ignored:
they describe the same tests under different names."""

_REWARD = "reward"
_REPORT = "report"
_MAX_TESTS = 1_000  # Keeps a suite's result under Temporal's payload limit, about 2 MB.
_MAX_NAME_LENGTH = 200


class TaskTestScore(BaseModel):
    """The score of the reward or of one test, or a note saying why there is none."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    score: FiniteFloat | None = None
    note: str | None = None


class _CtrfTest(BaseModel):
    name: str
    status: Literal["passed", "failed", "skipped", "pending", "other"]


class _CtrfResults(BaseModel):
    tests: list[_CtrfTest]


class _Ctrf(BaseModel):
    results: _CtrfResults


class _Criterion(BaseModel):
    name: str
    value: FiniteFloat


class _RewardDetail(BaseModel):
    """What Reward Kit writes for one reward: its criteria, or the rewards it combines."""

    criteria: list[_Criterion] = []
    components: list["_RewardComponent"] = []


class _RewardComponent(BaseModel):
    name: str
    detail: _RewardDetail


_REWARDS = TypeAdapter(dict[str, FiniteFloat])
_REWARD_DETAILS = TypeAdapter(dict[str, _RewardDetail])


def read_task_test_reports(
    files: Mapping[str, bytes], *, exit_code: int, expects_tests: bool
) -> dict[str, TaskTestScore]:
    """The score of the reward and of each test, by name, from the files a script left.

    ``expects_tests`` says the task's ``tests/`` mentions one of ``TASK_TEST_REPORTS``. A script that
    then lists no tests and gives a reward below 1 most likely never ran them.

    Raises ``ValueError`` when the reports say nothing about the agent's work.
    """
    reward = _read_reward(files, exit_code)
    scores = {_REWARD: TaskTestScore(score=reward)}

    report = next((name for name in TASK_TEST_REPORTS if name in files), None)
    tests: list[tuple[str, float | None]] = []
    if report is None:
        problem = "test.sh left no list of its tests"
    else:
        problem = f"{report} lists no tests"
        try:
            tests = _read_tests(report, files[report])
        except ValidationError:
            problem = f"{report} could not be read"
    if not tests:
        if reward >= 1:
            scores[_REPORT] = TaskTestScore(note=problem)
        elif expects_tests:
            raise ValueError(f"{problem}, and its reward is below 1 (exit code {exit_code})")
        return scores

    if len(tests) > _MAX_TESTS:
        scores[_REPORT] = TaskTestScore(
            note=f"Shows {_MAX_TESTS:,} of {len(tests):,} tests, failed ones first"
        )
        tests = sorted(tests, key=lambda test: 2 if test[1] is None else test[1] >= 1)[:_MAX_TESTS]
    # A test can have any name, so these two are never free for one to take.
    used = {_REWARD, _REPORT}
    repeats: dict[str, int] = {}
    for full_name, score in tests:
        name = base = full_name[:_MAX_NAME_LENGTH]
        while name in used:
            repeats[base] = repeats.get(base, 1) + 1
            name = f"{base} [{repeats[base]}]"
        used.add(name)
        scores[name] = TaskTestScore(
            score=score, note="Skipped by the task's tests" if score is None else None
        )
    return scores


def _read_reward(files: Mapping[str, bytes], exit_code: int) -> float:
    if "reward.json" in files:
        try:
            rewards = _REWARDS.validate_json(files["reward.json"], strict=True)
        except ValidationError:
            raise ValueError(
                f"reward.json does not hold numbers by name (exit code {exit_code})"
            ) from None
        # Without a ``reward`` of its own, the task has several, and each one must be 1.
        if rewards:
            return rewards[_REWARD] if _REWARD in rewards else min(rewards.values())
    elif "reward.txt" in files:
        try:
            reward = float(files["reward.txt"])
        except ValueError:
            reward = float("nan")
        if not isfinite(reward):
            raise ValueError(f"reward.txt does not hold a number (exit code {exit_code})")
        return reward
    raise ValueError(f"test.sh left no reward (exit code {exit_code})")


def _read_tests(report: str, raw: bytes) -> list[tuple[str, float | None]]:
    if report == "ctrf.json":
        scores = {"passed": 1.0, "failed": 0.0}
        return [
            (test.name, scores.get(test.status))
            for test in _Ctrf.model_validate_json(raw, strict=True).results.tests
        ]
    details = _REWARD_DETAILS.validate_json(raw, strict=True)
    return [test for name, detail in details.items() for test in _criteria(name, detail)]


def _criteria(group: str, detail: _RewardDetail) -> Iterator[tuple[str, float | None]]:
    """Each criterion under its group's name, because two groups can use the same one."""
    for criterion in detail.criteria:
        yield f"{group}/{criterion.name}", criterion.value
    for component in detail.components:
        yield from _criteria(f"{group}/{component.name}", component.detail)
