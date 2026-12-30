"""Which ``@identity`` in what an agent writes mentions an agent."""

from __future__ import annotations

import pytest

from temporal_agent_kit.boards.mentions import find_mentions


@pytest.mark.parametrize(
    ("text", "found"),
    [
        ("@reviewer can you look?", ("reviewer",)),
        ("over to @reviewer.", ("reviewer",)),
        ("(@reviewer), @other: see @third!", ("reviewer", "other", "third")),
        ("@reviewer-2 not the first one", ("reviewer-2",)),
        ("@Reviewer and @reviewer", ("Reviewer",)),
        ("**@reviewer**", ("reviewer",)),
        ("mail me@example.com", ()),
        ("use @workflow.defn and @types/node", ()),
        ("`@reviewer` and ``x ` @reviewer``", ()),
        ("```\n@reviewer\n```\n@other", ("other",)),
        ("```\n@reviewer, never closed", ()),
        ("a lone ` before @reviewer", ("reviewer",)),
        ("@ nobody", ()),
    ],
)
def test_mentions_in_text(text: str, found: tuple[str, ...]):
    assert find_mentions(text) == found


def test_mentions_in_several_texts_are_found_once_and_code_ends_with_its_text():
    assert find_mentions("for @one ```", "and @One, @two") == ("one", "two")
