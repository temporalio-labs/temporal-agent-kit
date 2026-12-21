"""Modal operations used by the agent and its evaluator."""

import modal
from modal.exception import AlreadyExistsError, NotFoundError
from temporalio import activity

MODAL_APP = "temporal-agent-harness-sandbox"


async def open_workspace(sandbox_id: str) -> modal.Sandbox:
    """Reopen the workspace by its name within the Modal app."""
    return await modal.Sandbox.from_name.aio(MODAL_APP, sandbox_id)


@activity.defn
async def create_workspace(sandbox_id: str) -> None:
    """Create the agent workspace, reusing its name when setup is retried."""
    app = await modal.App.lookup.aio(MODAL_APP, create_if_missing=True)
    try:
        await modal.Sandbox.create.aio(app=app, name=sandbox_id, timeout=600, block_network=True)
    except AlreadyExistsError:
        return


@activity.defn
async def release_modal_trial_workspace(sandbox_id: str) -> None:
    """Terminate the workspace if it is still running."""
    try:
        workspace = await open_workspace(sandbox_id)
        await workspace.terminate.aio(wait=True)
    except NotFoundError:
        return
