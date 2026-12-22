from xml.etree import ElementTree

import pytest

from examples.terminal_bench.evaluators import CargoFlightDispatchEvals, _parse_pytest_report
from temporal_agent_kit.evals.eval_workflow import eval_suite_schema


def _report() -> tuple[list[str], ElementTree.Element]:
    names = eval_suite_schema(CargoFlightDispatchEvals)["checks"]
    suite = ElementTree.Element("testsuite")
    for name in names:
        group, test = name.split("::")
        ElementTree.SubElement(suite, "testcase", classname=f"test_cargo.{group}", name=test)
    return names, suite


def test_pytest_cases_become_separate_checks_with_their_own_details():
    names, suite = _report()
    ElementTree.SubElement(suite[1], "failure").text = "assert 2 == 1"
    ElementTree.SubElement(suite[2], "error", message="fixture failed")
    ElementTree.SubElement(suite[3], "skipped", message="not applicable")

    results = _parse_pytest_report(ElementTree.tostring(suite, encoding="unicode"))

    assert len(results) == 40
    assert list(results) == names
    assert results[names[0]].value is True
    assert results[names[1]].value is False
    assert results[names[1]].reasoning == "assert 2 == 1"
    assert results[names[2]].status == "error"
    assert results[names[2]].reasoning == "fixture failed"
    assert results[names[3]].status == "skipped"
    assert results[names[3]].reasoning == "not applicable"


def test_incomplete_pytest_report_cannot_pass_the_suite():
    _, suite = _report()
    suite.remove(suite[-1])

    with pytest.raises(ValueError, match="Missing"):
        _parse_pytest_report(ElementTree.tostring(suite, encoding="unicode"))
