"""The ``board.*`` activities, bound to a worker's store and client by ``AgentKitPlugin``."""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any

from temporalio import activity
from temporalio.client import Client, WorkflowUpdateFailedError
from temporalio.exceptions import ApplicationError
from temporalio.service import RPCError, RPCStatusCode

from temporal_agent_kit.agent_protocol import (
    PROVIDE_CALLBACK_RESULT_UPDATE,
    SEND_AGENT_MESSAGE_UPDATE,
    AgentMessage,
    CallbackResult,
)
from temporal_agent_kit.boards import operations as ops
from temporal_agent_kit.boards.core import CODE, BoardError, Boards
from temporal_agent_kit.boards.models import BoardNotification, SessionKey
from temporal_agent_kit.boards.store import BoardStore

logger = logging.getLogger(__name__)

# Short: a write holds its board's lock while it signals.
_SIGNAL_TIMEOUT = timedelta(seconds=5)
# Under the activity's own timeout, so that an agent whose worker is down fails this attempt and
# not the worker's slot.
_DELIVERY_TIMEOUT = timedelta(seconds=20)


async def signal_notifier(client: Client, board_id: str, task_queue: str) -> None:
    """Have the board's notifier look at it, starting the notifier if none is running."""
    await client.start_workflow(
        ops.NOTIFIER_WORKFLOW,
        board_id,
        id=ops.notifier_workflow_id(board_id),
        task_queue=task_queue,
        start_signal=ops.NOTIFIER_SIGNAL,
        rpc_timeout=_SIGNAL_TIMEOUT,
    )


@asynccontextmanager
async def _refusals() -> AsyncIterator[None]:
    """What the board refuses, it would refuse again."""
    try:
        yield
    except BoardError as e:
        raise ApplicationError(str(e), e.details, type=e.code, non_retryable=True) from e


def _write_key() -> str:
    # The same for every attempt, unlike the tool call's id, which the model chooses.
    info = activity.info()
    ids = (info.workflow_id, info.workflow_run_id or info.activity_run_id, info.activity_id)
    return "/".join([info.namespace, *(part or "" for part in ids)])


def _check_caller(call: ops.AgentCall) -> None:
    if call.caller.workflow_id != activity.info().workflow_id:
        raise ApplicationError(
            "The caller is not the workflow that ran this activity",
            type="caller_mismatch",
            non_retryable=True,
        )


class _BoundActivities:
    def __init__(self, client: Client, store: BoardStore) -> None:
        self._client = client
        self._store = store
        self._boards = Boards(store, self._signal)

    async def _signal(self, board_id: str) -> None:
        queue = self._store.notifier_task_queue or activity.info().task_queue
        await signal_notifier(self._client, board_id, queue)


class BoardActivities(_BoundActivities):
    """What agents, and code that closes boards, do to a board. On every worker with a store."""

    @property
    def all(self) -> list[Callable[..., Any]]:
        return [
            self.join,
            self.comment,
            self.read,
            self.label,
            self.task_create,
            self.task_update,
            self.task_claim,
            self.task_assign,
            self.task_finish,
            self.agent_close,
            self.register_wait,
            self.finish_wait,
            self.close,
            self.reopen,
        ]

    @activity.defn(name=ops.JOIN)
    async def join(self, call: ops.AgentCall) -> ops.Joined:
        _check_caller(call)
        async with _refusals():
            return await self._boards.join(call, _write_key())

    @activity.defn(name=ops.COMMENT)
    async def comment(self, call: ops.CommentInput) -> ops.Commented:
        _check_caller(call)
        async with _refusals():
            return await self._boards.comment(call, _write_key())

    @activity.defn(name=ops.READ)
    async def read(self, call: ops.ReadInput) -> ops.BoardRead:
        _check_caller(call)
        async with _refusals():
            return await self._boards.read(call)

    @activity.defn(name=ops.LABEL)
    async def label(self, call: ops.LabelInput) -> ops.Labeled:
        _check_caller(call)
        async with _refusals():
            return await self._boards.label(call, _write_key())

    @activity.defn(name=ops.TASK_CREATE)
    async def task_create(self, call: ops.TaskCreateInput) -> ops.TaskSaved:
        _check_caller(call)
        async with _refusals():
            return await self._boards.create_task(call, _write_key())

    @activity.defn(name=ops.TASK_UPDATE)
    async def task_update(self, call: ops.TaskUpdateInput) -> ops.TaskSaved:
        _check_caller(call)
        async with _refusals():
            return await self._boards.update_task(call, _write_key())

    @activity.defn(name=ops.TASK_CLAIM)
    async def task_claim(self, call: ops.TaskClaimInput) -> ops.ClaimResult:
        _check_caller(call)
        async with _refusals():
            return await self._boards.claim_task(call, _write_key())

    @activity.defn(name=ops.TASK_ASSIGN)
    async def task_assign(self, call: ops.TaskAssignInput) -> ops.TaskSaved:
        _check_caller(call)
        async with _refusals():
            return await self._boards.assign_task(call, _write_key())

    @activity.defn(name=ops.TASK_FINISH)
    async def task_finish(self, call: ops.TaskFinishInput) -> ops.TaskSaved:
        _check_caller(call)
        async with _refusals():
            return await self._boards.finish_task(call, _write_key())

    @activity.defn(name=ops.AGENT_CLOSE)
    async def agent_close(self, call: ops.AgentCloseInput) -> ops.BoardClosedResult:
        _check_caller(call)
        async with _refusals():
            return await self._boards.close_by_agent(call, _write_key())

    @activity.defn(name=ops.REGISTER_WAIT)
    async def register_wait(self, call: ops.RegisterWaitInput) -> ops.RegisteredWait:
        _check_caller(call)
        async with _refusals():
            return await self._boards.register_wait(call, _write_key())

    @activity.defn(name=ops.FINISH_WAIT)
    async def finish_wait(self, call: ops.FinishWaitInput) -> ops.FinishedWait:
        _check_caller(call)
        async with _refusals():
            return await self._boards.finish_wait(call, _write_key())

    @activity.defn(name=ops.CLOSE)
    async def close(self, call: ops.LifecycleInput) -> ops.BoardClosedResult:
        async with _refusals():
            return await self._boards.close(call.board_id, CODE, call.reason, _write_key())

    @activity.defn(name=ops.REOPEN)
    async def reopen(self, call: ops.LifecycleInput) -> ops.Joined:
        async with _refusals():
            return await self._boards.reopen(call.board_id, CODE, call.reason, _write_key())


class NotifierActivities(_BoundActivities):
    """What a board's notifier does. Only on workers whose queue is the store's notifier queue."""

    @property
    def all(self) -> list[Callable[..., Any]]:
        return [self.process_due, self.deliver]

    @activity.defn(name=ops.PROCESS_DUE)
    async def process_due(self, call: ops.ProcessDueInput) -> ops.Due:
        return await self._boards.process_due(call.board_id, call.now)

    @activity.defn(name=ops.DELIVER)
    async def deliver(self, call: ops.DeliverInput) -> None:
        """Deliver one wake-up, then record that it was. Repeating it is harmless: the agent
        refuses a second result, and the batch's id is its update's."""
        if call.kind == "wait":
            found = await self._boards.wait_to_deliver(call.board_id, call.id)
            if found is None:
                return
            wait, event = found
            assert wait.caller.tool_id is not None
            result = CallbackResult(
                tool_id=wait.caller.tool_id, result=event.model_dump(mode="json")
            )
            gone = await self._update(
                wait.caller, PROVIDE_CALLBACK_RESULT_UPDATE, result, f"{call.board_id}/{call.id}"
            )
            await self._boards.wait_delivered(call.board_id, call.id, agent_gone=gone)
            return
        batch = await self._boards.batch_to_deliver(call.board_id, call.id)
        if batch is None:
            return
        member, items = batch
        assert member.callback is not None
        notification = BoardNotification(board_id=call.board_id, items=items)
        message = AgentMessage(
            type=member.callback.handler, payload=notification.model_dump(mode="json")
        )
        gone = await self._update(member.session, SEND_AGENT_MESSAGE_UPDATE, message, call.id)
        await self._boards.batch_delivered(call.board_id, call.id, agent_gone=gone)

    async def _update(
        self, session: SessionKey, name: str, arg: AgentMessage | CallbackResult, update_id: str
    ) -> bool:
        """Send an agent an update. Returns whether the agent is gone, or no longer takes it."""
        handle = self._client.get_workflow_handle(
            session.workflow_id, first_execution_run_id=session.first_execution_run_id
        )
        try:
            await handle.execute_update(name, arg, id=update_id, rpc_timeout=_DELIVERY_TIMEOUT)
        except WorkflowUpdateFailedError as e:
            kind = e.cause.type if isinstance(e.cause, ApplicationError) else None
            if kind == "CallbackAlreadyResolved":
                return False
            logger.info("Agent %s refused %s from a board: %s", session.workflow_id, name, e.cause)
            return True
        except RPCError as e:
            if e.status is RPCStatusCode.NOT_FOUND:
                return True
            raise
        return False
