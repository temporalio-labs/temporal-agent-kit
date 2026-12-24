"""Tests for reading the reports a dataset task's test script leaves."""

import json

import pytest

from temporal_agent_kit.evals.task_test_reports import read_task_test_reports


def _ctrf(*tests):
    return json.dumps(
        {"results": {"tests": [{"name": name, "status": status} for name, status in tests]}}
    ).encode()


def _scores(files, *, exit_code=0, expects_tests=True):
    scores = read_task_test_reports(files, exit_code=exit_code, expects_tests=expects_tests)
    return {name: entry.score if entry.note is None else entry.note for name, entry in scores.items()}


def test_the_reward_and_each_ctrf_test_get_a_score():
    files = {
        "reward.txt": b"0\n",
        "ctrf.json": _ctrf(
            ("a.py::total", "passed"),
            ("a.py::refund", "failed"),
            ("a.py::windows", "skipped"),
            ("a.py::later", "pending"),
            ("a.py::flaky", "other"),
        ),
    }

    # The script often exits with pytest's own code, so that alone is not an error.
    assert _scores(files, exit_code=1) == {
        "reward": 0,
        "a.py::total": 1,
        "a.py::refund": 0,
        "a.py::windows": "Skipped by the task's tests",
        "a.py::later": "Skipped by the task's tests",
        "a.py::flaky": "Skipped by the task's tests",
    }


def test_reward_kit_criteria_keep_their_values_under_their_groups():
    files = {
        "reward.json": b'{"checks": 0.75, "quality": 1}',
        "reward-details.json": json.dumps(
            {
                "checks": {
                    "score": 0.75,
                    "criteria": [
                        {"name": "has_file", "value": 1.0, "raw": True, "weight": 1.0},
                        {"name": "partial", "value": 0.5, "reasoning": "SECRET"},
                    ],
                },
                "quality": {
                    "kind": "group",
                    "components": [
                        {
                            "name": "style",
                            "detail": {"criteria": [{"name": "has_file", "value": 1.0}]},
                        }
                    ],
                },
            }
        ).encode(),
    }

    assert _scores(files) == {
        "reward": 0.75,
        "checks/has_file": 1,
        "checks/partial": 0.5,
        "quality/style/has_file": 1,
    }


@pytest.mark.parametrize(
    ("files", "reward"),
    [
        ({"reward.json": b'{"reward": 1, "style": 0.2}'}, 1),
        ({"reward.json": b'{"tests": 1, "style": 0.2}'}, 0.2),
        ({"reward.json": b'{"reward": 0.5}', "reward.txt": b"1"}, 0.5),
        ({"reward.txt": b" 1.0\n"}, 1),
    ],
)
def test_the_reward_is_read_in_harbors_order(files, reward):
    assert _scores(files, expects_tests=False)["reward"] == reward


def test_ctrf_is_read_instead_of_reward_kits_details_and_never_merged_with_them():
    files = {
        "reward.txt": b"1",
        "ctrf.json": _ctrf(("total", "passed")),
        "reward-details.json": b'{"checks": {"criteria": [{"name": "total", "value": 0}]}}',
    }

    assert _scores(files) == {"reward": 1, "total": 1}


@pytest.mark.parametrize(
    ("files", "error"),
    [
        ({}, "test.sh left no reward (exit code 2)"),
        ({"ctrf.json": _ctrf(("total", "passed"))}, "test.sh left no reward (exit code 2)"),
        ({"reward.json": b"{}"}, "test.sh left no reward (exit code 2)"),
        ({"reward.json": b""}, "reward.json does not hold numbers by name (exit code 2)"),
        (
            {"reward.json": b'{"reward": "SECRET"}', "reward.txt": b"1"},
            "reward.json does not hold numbers by name (exit code 2)",
        ),
        ({"reward.json": b'{"reward": NaN}'}, "reward.json does not hold numbers by name (exit code 2)"),
        ({"reward.txt": b"SECRET"}, "reward.txt does not hold a number (exit code 2)"),
        ({"reward.txt": b"\xff"}, "reward.txt does not hold a number (exit code 2)"),
        ({"reward.txt": b""}, "reward.txt does not hold a number (exit code 2)"),
        ({"reward.txt": b"inf"}, "reward.txt does not hold a number (exit code 2)"),
    ],
)
def test_a_missing_or_unreadable_reward_is_an_error_that_quotes_no_file(files, error):
    with pytest.raises(ValueError) as raised:
        _scores(files, exit_code=2)

    assert str(raised.value) == error
    assert raised.value.__cause__ is None


_NO_TESTS = pytest.mark.parametrize(
    ("report", "problem"),
    [
        ({}, "test.sh left no list of its tests"),
        ({"ctrf.json": _ctrf()}, "ctrf.json lists no tests"),
        ({"ctrf.json": b'{"results": "SECRET"}'}, "ctrf.json could not be read"),
        ({"ctrf.json": _ctrf(("total", "SECRET"))}, "ctrf.json could not be read"),
        ({"reward-details.json": b"{}"}, "reward-details.json lists no tests"),
    ],
)


@_NO_TESTS
def test_a_full_reward_without_tests_keeps_the_reward_and_says_why(report, problem):
    assert _scores({"reward.txt": b"1", **report}) == {"reward": 1, "report": problem}


@_NO_TESTS
def test_a_lower_reward_without_the_tests_a_task_reports_is_an_error(report, problem):
    with pytest.raises(ValueError) as raised:
        _scores({"reward.txt": b"0", **report}, exit_code=127)

    assert str(raised.value) == f"{problem}, and its reward is below 1 (exit code 127)"


def test_a_lower_reward_is_a_score_when_the_task_never_reports_tests():
    assert _scores({"reward.txt": b"0"}, expects_tests=False) == {"reward": 0}


def test_repeated_and_reserved_names_are_numbered():
    files = {
        "reward.txt": b"1",
        "ctrf.json": _ctrf(
            ("param", "passed"),
            ("param [2]", "passed"),
            ("param", "failed"),
            ("param", "skipped"),
            ("reward", "failed"),
            ("report", "failed"),
        ),
    }

    assert _scores(files) == {
        "reward": 1,
        "param": 1,
        "param [2]": 1,
        "param [3]": 0,
        "param [4]": "Skipped by the task's tests",
        "reward [2]": 0,
        "report [2]": 0,
    }


def test_long_names_are_cut_and_stay_distinct():
    files = {
        "reward.txt": b"1",
        "ctrf.json": _ctrf(("x" * 5_000 + "a", "passed"), ("x" * 5_000 + "b", "failed")),
    }

    assert _scores(files) == {"reward": 1, "x" * 200: 1, "x" * 200 + " [2]": 0}


def test_failed_tests_are_kept_first_when_there_are_too_many():
    tests = [(f"pass-{index}", "passed") for index in range(1_200)]
    files = {"reward.txt": b"0", "ctrf.json": _ctrf(("skip", "skipped"), *tests, ("fail", "failed"))}

    scores = _scores(files)

    assert len(scores) == 1_002
    assert scores["report"] == "Shows 1,000 of 1,202 tests, failed ones first"
    assert scores["fail"] == 0
    assert "skip" not in scores
