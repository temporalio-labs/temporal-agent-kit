"""Every AI SDK integration can offer the board tools to its model."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any
from unittest.mock import MagicMock

import pytest

from temporal_agent_kit.ai_sdks.google_genai_plugin import function_param
from temporal_agent_kit.ai_sdks.openai_agents import as_openai_agent_tools
from temporal_agent_kit.ai_sdks.pydantic_ai import as_pydantic_ai_tools
from temporal_agent_kit.ai_sdks.strands_agents import as_strands_tools
from temporal_agent_kit.boards.models import BoardFilter, CallbackSpec
from temporal_agent_kit.boards.toolset import Board
from temporal_agent_kit.code_mode.stubs import render_type_check_stubs

TOOLS = {
    "board_read": {"show", "task_id", "labels", "after", "limit"},
    "board_comment": {"task_id", "text", "after"},
    "board_label": {"task_id", "set", "unset", "only_if"},
    "board_task_create": {"title", "description", "needs", "labels", "claim"},
    "board_task_update": {"task_id", "reason", "title", "description", "needs"},
    "board_task_claim": {"task_id", "labels"},
    "board_task_assign": {"task_id", "to"},
    "board_task_finish": {"task_id", "action", "summary", "after"},
    "board_wait": {"kinds", "task_id", "labels", "include_own", "after", "max_wait_seconds"},
    "board_notify_me": {"kinds", "task_id", "labels", "include_own", "after", "max_wait_seconds"},
    "board_close": {"reason"},
}


@pytest.fixture(params=[None, "team"])
def key(request: pytest.FixtureRequest) -> str | None:
    return request.param


@pytest.fixture
def tools(key: str | None) -> list[Callable[..., Awaitable[Any]]]:
    callback = CallbackSpec(handler="on_board", filter=BoardFilter.for_me())
    board = Board(
        MagicMock(), MagicMock(), "board", identity="agent", callback=callback, retention=None
    )
    return board.toolset(key=key, can_close=True)


def _expected(key: str | None) -> dict[str, set[str]]:
    return {(f"{key}_{name}" if key else name): args for name, args in TOOLS.items()}


def test_openai_agents_offers_them_with_strict_schemas(tools: Any, key: str | None):
    offered: Any = as_openai_agent_tools(MagicMock(), tools)
    assert {t.name: set(t.params_json_schema["properties"]) for t in offered} == _expected(key)


def test_gemini_offers_them(tools: Any, key: str | None):
    offered: Any = [function_param(tool) for tool in tools]
    assert {t["name"]: set(t["parameters"]["properties"]) for t in offered} == _expected(key)


def test_pydantic_ai_offers_them(tools: Any, key: str | None):
    offered = [tool.tool_def for tool in as_pydantic_ai_tools(tools)]
    assert {t.name: set(t.parameters_json_schema["properties"]) for t in offered} == _expected(key)


def test_strands_offers_them(tools: Any, key: str | None):
    offered = [tool.tool_spec for tool in as_strands_tools(MagicMock(), tools)]
    assert {t["name"]: set(t["inputSchema"]["json"]["properties"]) for t in offered} == _expected(
        key
    )


def test_code_mode_types_them(tools: Any, key: str | None):
    stubs = str(render_type_check_stubs(tools))
    assert all(f"def {name}(" in stubs for name in _expected(key))
