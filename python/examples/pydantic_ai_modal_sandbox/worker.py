"""Run the Pydantic AI Modal sandbox agent worker."""

import asyncio

from pydantic_ai.durable_exec.temporal import AgentPlugin, PydanticAIPlugin
from temporalio.client import Client
from temporalio.envconfig import ClientConfig
from temporalio.worker import Worker

from examples.pydantic_ai_modal_sandbox.sandbox import create_workspace
from examples.pydantic_ai_modal_sandbox.workflow import (
    TASK_QUEUE,
    PydanticAIModalSandboxAgent,
    modal_agent,
)
from temporal_agent_kit.plugin import AgentKitPlugin
from temporal_agent_kit.utils.task_queue import task_queue_name


async def main() -> None:
    queue = task_queue_name(TASK_QUEUE)
    client = await Client.connect(
        **ClientConfig.load_client_connect_config(),
        plugins=[PydanticAIPlugin(), AgentKitPlugin()],
    )
    worker = Worker(
        client,
        task_queue=queue,
        workflows=[PydanticAIModalSandboxAgent],
        activities=[create_workspace],
        plugins=[AgentPlugin(modal_agent)],
    )
    print(f"Pydantic AI Modal sandbox worker polling {queue}", flush=True)
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
