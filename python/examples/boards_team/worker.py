"""Worker for the boards team.

    bazel run //python/examples/boards_team:worker

It keeps boards in this machine's local store (``~/.temporal-agent-kit/boards``), and runs the
notifier that wakes the agents. Env vars (set in .env.local; see .env.example):
    TEMPORAL_CONFIG_FILE / TEMPORAL_PROFILE   Temporal connection profile
    OPENAI_API_KEY                            required: the agents call the OpenAI API
    TASK_QUEUE_PREFIX                         put in front of the task queue's name, if set
"""

from __future__ import annotations

import asyncio
import logging
import os
import sys
from datetime import timedelta

from temporalio.client import Client
from temporalio.envconfig import ClientConfig
from temporalio.worker import Worker

from examples.boards_team.starter import TOOLS, BoardsTeamStarterWorkflow
from examples.boards_team.workflow import TASK_QUEUE, BoardsTeamAgentWorkflow
from temporal_agent_kit.ai_sdks.openai_agents import (
    ModelActivityParameters,
    OpenAIAgentsPlugin,
    kit_observer_factory,
    stream_to_provider,
)
from temporal_agent_kit.boards import SqliteBoardStore
from temporal_agent_kit.plugin import AgentKitPlugin
from temporal_agent_kit.utils.task_queue import task_queue_name


async def main() -> None:
    logging.basicConfig(level=logging.INFO)
    if not os.environ.get("OPENAI_API_KEY"):
        sys.exit("error: OPENAI_API_KEY env var not set")

    openai = OpenAIAgentsPlugin(
        model_params=ModelActivityParameters(
            start_to_close_timeout=timedelta(minutes=2),
            heartbeat_timeout=timedelta(seconds=30),
            stream_to_provider=stream_to_provider,
        ),
        observer_factory=kit_observer_factory,
    )
    client = await Client.connect(
        **ClientConfig.load_client_connect_config(),
        plugins=[openai, AgentKitPlugin(tools=TOOLS, boards=SqliteBoardStore.local())],
    )
    task_queue = task_queue_name(TASK_QUEUE)
    worker = Worker(
        client,
        task_queue=task_queue,
        workflows=[BoardsTeamAgentWorkflow, BoardsTeamStarterWorkflow],
    )
    print(f"Boards team worker ready: taskQueue={task_queue}", flush=True)
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
