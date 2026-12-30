"""Worker for the city map crew.

    bazel run //python/examples/city_map:worker

It keeps boards in ``~/.temporal-agent-kit/boards`` and maps in ``~/.temporal-agent-kit/city-map``.
Env vars (set in .env.local; see .env.example):
    TEMPORAL_CONFIG_FILE / TEMPORAL_PROFILE   Temporal connection profile
    GEMINI_API_KEY                            required: the agents call the Gemini API
    CITY_MAP_DIR                              where to keep the maps instead
    TASK_QUEUE_PREFIX                         put in front of the task queue's name, if set
"""

from __future__ import annotations

import asyncio
import logging
import os
import sys

from google.genai import Client as GeminiClient
from temporalio.client import Client
from temporalio.envconfig import ClientConfig
from temporalio.worker import Worker

from examples.city_map.tools import TOOLS, read_picture
from examples.city_map.workflow import (
    TASK_QUEUE,
    CityMapArtistWorkflow,
    CityMapPlannerWorkflow,
)
from temporal_agent_kit.ai_sdks.google_genai_plugin import GoogleGenAIPlugin
from temporal_agent_kit.boards import SqliteBoardStore
from temporal_agent_kit.plugin import AgentKitPlugin
from temporal_agent_kit.utils.task_queue import task_queue_name


async def main() -> None:
    logging.basicConfig(level=logging.INFO)
    api_key = os.environ.get("GEMINI_API_KEY")
    if not api_key:
        sys.exit("error: GEMINI_API_KEY env var not set")

    client = await Client.connect(
        **ClientConfig.load_client_connect_config(),
        plugins=[
            GoogleGenAIPlugin(GeminiClient(api_key=api_key)),
            AgentKitPlugin(tools=TOOLS, boards=SqliteBoardStore.local()),
        ],
    )
    task_queue = task_queue_name(TASK_QUEUE)
    worker = Worker(
        client,
        task_queue=task_queue,
        workflows=[CityMapPlannerWorkflow, CityMapArtistWorkflow],
        activities=[read_picture],
    )
    print(f"City map worker ready: taskQueue={task_queue}", flush=True)
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
