"""The model activity rebuilds ShellTool for both local and hosted environments."""
from __future__ import annotations

from typing import Any

import pytest
from agents import ModelResponse, ModelSettings, ShellTool, Tool, Usage
from agents.tool import ShellToolEnvironment
from temporalio.testing import ActivityEnvironment

from temporal_agent_kit.ai_sdks.openai_agents._invoke_model_activity import (
    ActivityModelInput,
    ModelActivity,
    ModelTracingInput,
    ShellToolInput,
)
from temporal_agent_kit.ai_sdks.openai_agents.testing import TestModel, TestModelProvider


@pytest.mark.parametrize(
    "environment",
    [
        {"type": "local"},
        {"type": "container_auto", "skills": [{"type": "skill_reference", "skill_id": "skill_1"}]},
        {"type": "container_reference", "container_id": "container_1"},
    ],
    ids=["local", "container_auto", "container_reference"],
)
async def test_shell_tool_reaches_the_model(environment: ShellToolEnvironment) -> None:
    seen: list[Tool] = []

    class RecordingModel(TestModel):
        async def get_response(self, *args: Any, **kwargs: Any) -> ModelResponse:
            seen.extend(kwargs["tools"])
            return ModelResponse(output=[], usage=Usage(), response_id=None)

    activity = ModelActivity(model_provider=TestModelProvider(RecordingModel(lambda: None)))  # type: ignore[arg-type,return-value]

    await ActivityEnvironment().run(
        activity.invoke_model_activity,
        ActivityModelInput(
            input="hi",
            model_settings=ModelSettings(),
            tracing=ModelTracingInput.DISABLED,
            tools=[ShellToolInput(environment=environment)],
        ),
    )

    [tool] = seen
    assert isinstance(tool, ShellTool)
    assert tool.environment == environment
