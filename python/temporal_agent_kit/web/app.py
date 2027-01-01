"""FastAPI app factory for the harness web UI/API."""

from __future__ import annotations

import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import asdict
from pathlib import Path
from typing import Annotated, Any

from fastapi import FastAPI, HTTPException, Query
from fastapi import Path as PathParam
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field, JsonValue, TypeAdapter, ValidationError
from temporalio.client import Client, WorkflowExecutionStatus
from temporalio.converter import ExternalStorage
from temporalio.envconfig import ClientConfig
from temporalio.service import RPCError, RPCStatusCode

from temporal_agent_kit.agent_client import (
    JoinedTurnError,
    MidTurnRejectedError,
    AgentClient,
    AgentStreamOutput,
    AgentTurnError,
    AgentTurnTimeout,
    CallbackResultError,
    ToolApprovalError,
)
from temporal_agent_kit.agent_protocol import AgentEvent, AgentStatus
from temporal_agent_kit.boards.views import MAX_BOARDS
from temporal_agent_kit.evals import ExperimentEvent, StopExperimentRequest
from temporal_agent_kit.event_export.metrics import MetricsWindow
from temporal_agent_kit.plugin import AgentKitPlugin
from temporal_agent_kit.ui import packaged_ui_dist
from temporal_agent_kit.utils.large_payload import DEFAULT_PAYLOAD_STORAGE
from temporal_agent_kit.web.agent_starts import (
    InvalidStartData,
    validated_start_data,
)
from temporal_agent_kit.web.board_view import (
    BoardEventsAnswer,
    BoardListAnswer,
    list_boards,
    view_events,
)
from temporal_agent_kit.web.evals import (
    EvalSuiteRetired,
    InvalidEvalParams,
    UnknownSession,
    get_eval_run,
    list_eval_runs,
    start_eval_run,
)
from temporal_agent_kit.web.experiments import (
    AgentRetired,
    ExperimentIdTaken,
    ExperimentNotRunning,
    EvalSuiteConflict,
    ExperimentStart,
    InvalidExperiment,
    experiment_events,
    get_experiment,
    list_experiments,
    start_experiment,
    stop_experiment,
)
from temporal_agent_kit.web.file_view import (
    FileViewError,
    FileViewRequest,
    OKFGraphRequest,
    okf_graph,
    view_file,
)
from temporal_agent_kit.web.metrics import MetricsAnswer, read_metrics
from temporal_agent_kit.web.nexus_registry_store import RegistryStoreError
from temporal_agent_kit.web.registry import (
    AgentDescriptor,
    AgentRegistration,
    AgentRegistry,
    EvalSuiteDescriptor,
    EvalSuiteRegistration,
    InvalidRegistration,
    Registrations,
    eval_suite_registration_of,
    registered_agent,
    registered_eval_suite,
    registration_of,
    registry_view,
)
from temporal_agent_kit.web.registry_changes import (
    RegistryBusy,
    RegistryConflict,
    UnknownAgent,
    UnknownEvalSuite,
    change_registry,
    deleted,
    deleted_eval_suite,
    registered,
    registered_eval_suites,
    retired,
    retired_eval_suite,
)
from temporal_agent_kit.web.registry_store import (
    AgentRegistryStore,
    RegistrySnapshot,
    RegistryStoreFactory,
)
from temporal_agent_kit.web.registry_workflow import workflow_registry_store
from temporal_agent_kit.web.schedule_times import InvalidTiming
from temporal_agent_kit.web.schedules import (
    CreateScheduleRequest,
    EditScheduleRequest,
    InvalidSchedule,
    PauseScheduleRequest,
    ScheduleDetail,
    ScheduledAgentRetired,
    ScheduleIdTaken,
    ScheduleListCache,
    SchedulePreviewRequest,
    UnknownSchedule,
    create_schedule,
    delete_schedule,
    edit_schedule,
    get_schedule,
    list_schedules,
    pause_schedule,
    preview_schedule,
    resume_schedule,
    run_schedule_now,
)
from temporal_agent_kit.web.sessions import (
    DEFAULT_PAGE_SIZE,
    MAX_PAGE_SIZE,
    InvalidPageToken,
    Session,
    SessionIdTaken,
    SessionPage,
    get_session,
    list_sessions,
    start_session,
)
from temporal_agent_kit.web.task_queue_status import describe_task_queue_workers
from temporal_agent_kit.web.temporal_ui import temporal_workflows_url

class RegisterAgentsRequestBody(BaseModel):
    """Agents to register together: all of them or none."""

    model_config = ConfigDict(extra="forbid")

    agents: list[AgentRegistration] = Field(min_length=1)


class RegisterEvalSuitesRequestBody(BaseModel):
    """Eval suites to register together: all of them or none."""

    model_config = ConfigDict(extra="forbid")

    eval_suites: list[EvalSuiteRegistration] = Field(min_length=1)


class StartEvalRunRequestBody(BaseModel):
    """A suite by key, to run on a session's current run up to and including a turn."""

    model_config = ConfigDict(extra="forbid")

    suite: str
    session_id: str
    turn_number: int = Field(ge=1)
    # The suite's params, checked against its published params schema. Its defaults when unset.
    params: dict[str, JsonValue] | None = None


class StartExperimentRequestBody(ExperimentStart):
    """A default eval suite by registry key, and the matrix to run. Each variant names its agent.
    Without a default suite, every task names its own."""

    model_config = ConfigDict(extra="forbid")

    default_eval_suite: str | None = None


class CreateSessionRequestBody(BaseModel):
    agent_workflow_type: str
    # Optional caller-chosen workflow id, instead of a minted ``agent-session-{uuid4}``. The UI
    # does not set it — a minted id is right when the session has no identity outside the
    # harness. An integration whose conversation identity comes from elsewhere (a Slack thread)
    # sets it so the session id is derivable from that identity instead of needing a mapping
    # table. Creation is idempotent while that session runs.
    session_id: str | None = None
    # The agent's init data, as JSON — see each agent's ``init_data`` in ``GET /api/agents``.
    data: dict[str, Any] | None = None


class ChatRequestBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    session_id: str
    message: str | dict[str, Any]
    # Optional idempotency key, forwarded as the update id. For a caller whose delivery can be
    # repeated — a chat-platform webhook is redelivered routinely — set this to the platform's
    # own event id and a redelivery re-issues the SAME update, getting the original acceptance
    # back rather than dispatching the message twice. The UI leaves it unset: a click is one
    # delivery, so every send should be its own dispatch.
    request_id: str | None = None


class ToolApprovalRequestBody(BaseModel):
    session_id: str
    tool_id: str
    approved: bool
    reason: str | None = None
    remember: bool = False


class CallbackResultRequestBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    session_id: str
    tool_id: str
    # Exactly one of result / error is meaningful: ``result`` is the JSON-native value the client
    # produced (validated server-side against the callback tool's declared output type); ``error``
    # reports that the client could not fulfill the call.
    result: Any = None
    error: str | None = None


def create_agent_kit_app(
    *,
    registry_store: RegistryStoreFactory = workflow_registry_store,
    registrations: Registrations | None = None,
    static_dir: Path | str | None = None,
    index_file: str = "index.html",
    states_file: str | None = None,
    large_payload_offload: ExternalStorage | None = DEFAULT_PAYLOAD_STORAGE,
) -> FastAPI:
    """Create the reusable harness web API.

    Args:
        registry_store: Builds the store the server keeps its agent registry in, from its
            Temporal client. The default keeps it in a Temporal workflow, served by a worker
            inside this app.
        registrations: Agents and eval suites to register when the app starts, all of them or
            none, as ``POST /api/agents`` and ``POST /api/eval-suites`` register them. A refused
            registration fails the startup.
        static_dir: Optional directory containing static UI assets. When omitted,
            the packaged Vite UI is served if it is present in the installed package.
        index_file: File in ``static_dir`` served from ``/``.
        states_file: Optional file in ``static_dir`` served from ``/states``.
        large_payload_offload: Where oversized payloads are offloaded, forwarded to
            ``AgentKitPlugin``. Must match what every agent worker uses, or this server can't
            read their payloads. The default is single-host only; build
            :func:`~temporal_agent_kit.utils.large_payload.s3_payload_storage` in your
            own async startup and pass it for a multi-host deploy.
    """

    static_path = Path(static_dir) if static_dir is not None else packaged_ui_dist()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        connect_config = ClientConfig.load_client_connect_config()
        # The harness plugin is where the data converter is DEFINED — the same one every agent
        # worker gets by adding the same plugin. An offloaded payload is only readable by a
        # process using the matching converter, so this app must not spell one out of its own.
        # The plugin's activity registration is a WORKER concern and this app hosts no worker,
        # so it simply doesn't apply here.
        app.state.temporal = await Client.connect(
            **connect_config,
            plugins=[AgentKitPlugin(large_payload_offload=large_payload_offload)],
        )
        app.state.temporal_workflows_url = temporal_workflows_url(
            connect_config.get("target_host"), connect_config.get("namespace")
        )

        async with registry_store(app.state.temporal) as store:
            app.state.registry_store = store
            if startup_agents or startup_suites or startup.metrics or startup.boards:
                await change_registry(store, register_at_startup)
            yield

    # Checked before the app is built, so a bad registration is reported before anything starts.
    startup = registrations or Registrations()
    startup_agents = [registered_agent(registration) for registration in startup.agents]
    startup_suites = [registered_eval_suite(registration) for registration in startup.eval_suites]

    def register_at_startup(snapshot: RegistrySnapshot) -> RegistrySnapshot:
        snapshot = registered_eval_suites(registered(snapshot, startup_agents), startup_suites)
        read_on = {"metrics": startup.metrics, "boards": startup.boards}
        return snapshot.model_copy(
            update={what: queue for what, queue in read_on.items() if queue is not None}
        )

    register_at_startup(RegistrySnapshot())

    async def current_registry() -> AgentRegistry:
        store: AgentRegistryStore = app.state.registry_store
        return registry_view((await store.read()).snapshot)

    app = FastAPI(lifespan=lifespan)
    # Filled at startup; None means the Temporal Web UI's address is unknown.
    app.state.temporal_workflows_url = None
    schedule_list_cache = ScheduleListCache()
    # Open CORS: this is a local dev server whose API is meant to be driven by any client,
    # including a standalone HTML page opened from disk (origin ``null``).
    # Nothing here is credentialed, so the wildcard is safe.
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )

    if static_path is not None:
        _mount_static_ui(
            app,
            static_path=static_path,
            index_file=index_file,
            states_file=states_file,
        )
    else:

        @app.get("/")
        async def index():
            return JSONResponse({"status": "ok", "service": "temporal-agent-kit"})

    @app.get("/api/agents")
    async def list_agents():
        """The launchable agents, each with whether a worker is actually polling its queue.

        The readiness half is live rather than registry-derived, so this is ``no-store`` and
        the UI refetches on every agent-picker open — a worker can come up or go down between
        one look and the next, and a cached "Ready" is the exact lie this endpoint exists to
        stop telling.
        """
        agents = (await current_registry()).agents
        workers = await describe_task_queue_workers(
            app.state.temporal,
            (agent.task_queue for agent in agents),
        )
        content = {
            "agents": [
                {
                    **_agent_content(agent),
                    "worker": asdict(workers.for_task_queue(agent.task_queue)),
                }
                for agent in agents
            ]
        }
        return JSONResponse(content=content, headers={"Cache-Control": "no-store"})

    @app.get("/api/agents/{key}/registration")
    async def agent_registration(key: str):
        """``key`` as it was registered: its task queue without TASK_QUEUE_PREFIX and its schema
        document, so sending it to ``POST /api/agents`` registers it again."""
        store: AgentRegistryStore = app.state.registry_store
        agent = (await store.read()).snapshot.agents.get(key)
        if agent is None:
            raise UnknownAgent(key)
        return JSONResponse(
            content=registration_of(agent).model_dump(mode="json", by_alias=True),
            headers={"Cache-Control": "no-store"},
        )

    @app.post("/api/agents")
    async def register_agents(req: RegisterAgentsRequestBody):
        """Register every agent in the body, or none of them. A registered key is replaced and
        made active again."""
        agents = [registered_agent(registration) for registration in req.agents]
        snapshot = await change_registry(
            app.state.registry_store, lambda current: registered(current, agents)
        )
        keys = {agent.key for agent in agents}
        view = registry_view(snapshot)
        return JSONResponse(
            content={"agents": [_agent_content(a) for a in view.agents if a.key in keys]},
            headers={"Cache-Control": "no-store"},
        )

    @app.post("/api/agents/{key}/retire")
    async def retire_agent(key: str):
        """Stop offering ``key`` for new sessions. Its sessions stay listed and usable."""
        await change_registry(app.state.registry_store, lambda current: retired(current, key))
        return JSONResponse(content={"ok": True}, headers={"Cache-Control": "no-store"})

    @app.delete("/api/agents/{key}")
    async def delete_agent(key: str):
        """Remove ``key`` from the registry. Its sessions leave the session list."""
        await change_registry(app.state.registry_store, lambda current: deleted(current, key))
        return JSONResponse(content={"ok": True}, headers={"Cache-Control": "no-store"})

    @app.get("/api/eval-suites")
    async def list_eval_suites():
        """The registered eval suites, each with its evaluators by role and whether a worker is
        polling its queue. ``no-store``, as ``GET /api/agents`` is."""
        suites = (await current_registry()).eval_suites
        workers = await describe_task_queue_workers(
            app.state.temporal,
            (suite.task_queue for suite in suites),
        )
        content = {
            "eval_suites": [
                {
                    **asdict(suite),
                    "worker": asdict(workers.for_task_queue(suite.task_queue)),
                }
                for suite in suites
            ]
        }
        return JSONResponse(content=content, headers={"Cache-Control": "no-store"})

    @app.get("/api/eval-suites/{key}/registration")
    async def eval_suite_registration(key: str):
        """``key`` as it was registered, so sending it to ``POST /api/eval-suites`` registers it
        again."""
        store: AgentRegistryStore = app.state.registry_store
        suite = (await store.read()).snapshot.eval_suites.get(key)
        if suite is None:
            raise UnknownEvalSuite(key)
        return JSONResponse(
            content=eval_suite_registration_of(suite).model_dump(mode="json", by_alias=True),
            headers={"Cache-Control": "no-store"},
        )

    @app.post("/api/eval-suites")
    async def register_eval_suites(req: RegisterEvalSuitesRequestBody):
        """Register every eval suite in the body, or none of them. A registered key is replaced
        and made active again."""
        suites = [registered_eval_suite(registration) for registration in req.eval_suites]
        snapshot = await change_registry(
            app.state.registry_store, lambda current: registered_eval_suites(current, suites)
        )
        keys = {suite.key for suite in suites}
        view = registry_view(snapshot)
        return JSONResponse(
            content={"eval_suites": [asdict(s) for s in view.eval_suites if s.key in keys]},
            headers={"Cache-Control": "no-store"},
        )

    @app.post("/api/eval-suites/{key}/retire")
    async def retire_eval_suite(key: str):
        """Stop offering ``key`` for new runs. Its runs stay listed."""
        await change_registry(
            app.state.registry_store, lambda current: retired_eval_suite(current, key)
        )
        return JSONResponse(content={"ok": True}, headers={"Cache-Control": "no-store"})

    @app.delete("/api/eval-suites/{key}")
    async def delete_eval_suite(key: str):
        """Remove ``key`` from the registry. Its runs leave the run list."""
        await change_registry(
            app.state.registry_store, lambda current: deleted_eval_suite(current, key)
        )
        return JSONResponse(content={"ok": True}, headers={"Cache-Control": "no-store"})

    @app.get("/api/evals")
    async def list_eval_runs_route(
        page_size: int = Query(DEFAULT_PAGE_SIZE, ge=1, le=MAX_PAGE_SIZE),
        page_token: str | None = None,
    ):
        """One page of the registered suites' runs, newest first, whoever started them. Pass
        ``next_page_token`` back as ``page_token`` for the next; it is ``null`` on the last
        page."""
        page = await list_eval_runs(
            app.state.temporal,
            await current_registry(),
            page_size=page_size,
            page_token=page_token,
        )
        return JSONResponse(
            content=page.model_dump(mode="json"), headers={"Cache-Control": "no-store"}
        )

    @app.post("/api/evals")
    async def start_eval_run_route(req: StartEvalRunRequestBody):
        """Start a registered suite on a session's current run, up to and including a turn."""
        registry = await current_registry()
        suite: EvalSuiteDescriptor | None = registry.eval_suite(req.suite)
        if suite is None:
            raise UnknownEvalSuite(req.suite)
        run = await start_eval_run(
            app.state.temporal,
            registry,
            suite,
            session_id=req.session_id,
            turn_number=req.turn_number,
            params=req.params,
        )
        return JSONResponse(
            content=run.model_dump(mode="json"), headers={"Cache-Control": "no-store"}
        )

    @app.get("/api/evals/{workflow_id:path}")
    async def get_eval_run_route(workflow_id: str, run_id: str | None = None):
        """One run with its result once it completes, or why it failed: ``run_id``'s, or the
        workflow ID's latest run."""
        detail = await get_eval_run(
            app.state.temporal, await current_registry(), workflow_id, run_id
        )
        if detail is None:
            raise HTTPException(status_code=404, detail=f"No eval run {workflow_id!r}.")
        return JSONResponse(
            content=detail.model_dump(mode="json"), headers={"Cache-Control": "no-store"}
        )

    @app.get("/api/experiments")
    async def list_experiments_route(
        page_size: int = Query(DEFAULT_PAGE_SIZE, ge=1, le=MAX_PAGE_SIZE),
        page_token: str | None = None,
    ):
        """One page of the experiments on the registered suites' task queues, newest first,
        whoever started them. Pass ``next_page_token`` back as ``page_token`` for the next; it
        is ``null`` on the last page."""
        page = await list_experiments(
            app.state.temporal,
            await current_registry(),
            page_size=page_size,
            page_token=page_token,
        )
        return JSONResponse(
            content=page.model_dump(mode="json"), headers={"Cache-Control": "no-store"}
        )

    @app.post("/api/experiments")
    async def start_experiment_route(req: StartExperimentRequestBody):
        """Start an experiment of each variant's registered agent, each task scored by a
        registered suite: its own or the request's default."""
        registry = await current_registry()
        suite = None
        if req.default_eval_suite is not None:
            suite = registry.eval_suite(req.default_eval_suite)
            if suite is None:
                raise UnknownEvalSuite(req.default_eval_suite)
        try:
            run = await start_experiment(app.state.temporal, registry, suite, req)
        except ValidationError as exc:
            raise RequestValidationError(exc.errors(include_url=False)) from exc
        return JSONResponse(
            content=run.model_dump(mode="json"), headers={"Cache-Control": "no-store"}
        )

    # Ahead of the detail route below, whose ``{workflow_id:path}`` would match these paths too.
    @app.get("/api/experiments/{workflow_id:path}/events")
    async def experiment_events_route(workflow_id: str, from_offset: int = Query(0, ge=0)):
        """The experiment's events as server-sent events, from ``from_offset`` on, each named by
        its type and carrying its ``timestamp`` and the ``resume_offset`` to reconnect from.
        Follows a running experiment until it ends; replays a closed one's and ends."""
        events = await experiment_events(
            app.state.temporal, await current_registry(), workflow_id, from_offset
        )
        if events is None:
            raise HTTPException(status_code=404, detail=f"No experiment {workflow_id!r}.")

        async def frames() -> AsyncIterator[bytes]:
            async for event, resume_offset in events:
                yield _experiment_sse(event, resume_offset)

        return StreamingResponse(frames(), media_type="text/event-stream", headers=_sse_headers())

    @app.post("/api/experiments/{workflow_id:path}/stop")
    async def stop_experiment_route(
        workflow_id: str, req: StopExperimentRequest | None = None
    ):
        """Stop a running experiment: no further trial starts, the trials in flight are
        cancelled, and it returns a result that lists every trial. Answers with how many trials
        were in flight and not started."""
        ack = await stop_experiment(
            app.state.temporal,
            await current_registry(),
            workflow_id,
            req or StopExperimentRequest(),
        )
        if ack is None:
            raise HTTPException(status_code=404, detail=f"No experiment {workflow_id!r}.")
        return JSONResponse(content=ack.model_dump(mode="json"), headers={"Cache-Control": "no-store"})

    @app.get("/api/experiments/{workflow_id:path}")
    async def get_experiment_route(workflow_id: str, run_id: str | None = None):
        """One experiment with its input, and its result once it completes or why it failed:
        ``run_id``'s, or the workflow ID's latest run."""
        detail = await get_experiment(
            app.state.temporal, await current_registry(), workflow_id, run_id
        )
        if detail is None:
            raise HTTPException(status_code=404, detail=f"No experiment {workflow_id!r}.")
        return JSONResponse(
            content=detail.model_dump(mode="json"), headers={"Cache-Control": "no-store"}
        )

    @app.get("/api/metrics")
    async def metrics_route(window: MetricsWindow = MetricsWindow.WEEK):
        """Deployment metrics over ``window`` (1h, 24h, 7d or 30d): sessions, turns, tokens
        and cost over time, and by model, tool and agent type. A worker on the registry's metrics
        task queue reads them from its event sink; otherwise the answer's ``status`` says why
        there are none."""
        task_queue = (await current_registry()).metrics_task_queue
        answer = await read_metrics(app.state.temporal, task_queue, window)
        return JSONResponse(
            content=_METRICS_ANSWER.dump_python(answer, mode="json"),
            headers={"Cache-Control": "no-store"},
        )

    @app.get("/api/boards")
    async def boards_route(limit: int = Query(100, ge=1, le=MAX_BOARDS)):
        """The deployment's boards, the most recently active first. A worker on the registry's
        boards task queue reads them from its store; otherwise the answer's ``status`` says why
        there are none."""
        task_queue = (await current_registry()).boards_task_queue
        answer = await list_boards(app.state.temporal, task_queue, limit=limit)
        return JSONResponse(
            content=_BOARD_LIST_ANSWER.dump_python(answer, mode="json"),
            headers={"Cache-Control": "no-store"},
        )

    # A board's id is any text its developer chose, slashes included.
    @app.get("/api/boards/{board_id:path}/events")
    async def board_events_route(
        board_id: Annotated[str, PathParam(min_length=1, max_length=128)],
        after: int = Query(0, ge=0),
    ):
        """What happened on one board, oldest first, a page at a time. Pass the last ``seq`` you
        have as ``after`` for what follows it, now if ``more`` is true or later to keep up."""
        task_queue = (await current_registry()).boards_task_queue
        answer = await view_events(app.state.temporal, task_queue, board_id, after=after)
        return JSONResponse(
            content=_BOARD_EVENTS_ANSWER.dump_python(answer, mode="json"),
            headers={"Cache-Control": "no-store"},
        )

    def schedule_response(detail: ScheduleDetail) -> JSONResponse:
        return JSONResponse(
            content=detail.model_dump(mode="json"), headers={"Cache-Control": "no-store"}
        )

    @app.get("/api/schedules")
    async def list_schedules_route():
        """The Temporal Schedules that start a registered agent, with each one's runs in the last
        week and the times it falls due in the next."""
        registry = await current_registry()
        listed = await schedule_list_cache.read(lambda: list_schedules(app.state.temporal, registry))
        return JSONResponse(
            content=listed.model_dump(mode="json"), headers={"Cache-Control": "no-store"}
        )

    @app.post("/api/schedules")
    async def create_schedule_route(req: CreateScheduleRequest):
        """Create a schedule that starts a registered agent with init data and a first message."""
        detail = await create_schedule(app.state.temporal, await current_registry(), req)
        schedule_list_cache.invalidate()
        return schedule_response(detail)

    @app.post("/api/schedules/preview")
    async def preview_schedule_route(req: SchedulePreviewRequest):
        """When a schedule would run, without creating it."""
        return JSONResponse(
            content=preview_schedule(req).model_dump(mode="json"),
            headers={"Cache-Control": "no-store"},
        )

    # A schedule's ID is any text, slashes included.
    @app.post("/api/schedules/{schedule_id:path}/pause")
    async def pause_schedule_route(schedule_id: str, req: PauseScheduleRequest | None = None):
        """Start no more runs until it is resumed. An open run carries on."""
        detail = await pause_schedule(
            app.state.temporal, await current_registry(), schedule_id, req.note if req else None
        )
        schedule_list_cache.invalidate()
        return schedule_response(detail)

    @app.post("/api/schedules/{schedule_id:path}/resume")
    async def resume_schedule_route(schedule_id: str):
        """Start runs again. The ones missed while it was paused are not caught up."""
        detail = await resume_schedule(app.state.temporal, await current_registry(), schedule_id)
        schedule_list_cache.invalidate()
        return schedule_response(detail)

    @app.post("/api/schedules/{schedule_id:path}/run")
    async def run_schedule_route(schedule_id: str):
        """Start a run now, even when it is paused or has ended."""
        detail = await run_schedule_now(app.state.temporal, await current_registry(), schedule_id)
        schedule_list_cache.invalidate()
        return schedule_response(detail)

    @app.get("/api/schedules/{schedule_id:path}")
    async def get_schedule_route(schedule_id: str):
        """One schedule: what it sends its agent, its settings, and its latest runs."""
        return schedule_response(
            await get_schedule(app.state.temporal, await current_registry(), schedule_id)
        )

    @app.put("/api/schedules/{schedule_id:path}")
    async def edit_schedule_route(schedule_id: str, req: EditScheduleRequest):
        """Change what a schedule starts from its next run on."""
        detail = await edit_schedule(
            app.state.temporal, await current_registry(), schedule_id, req
        )
        schedule_list_cache.invalidate()
        return schedule_response(detail)

    @app.delete("/api/schedules/{schedule_id:path}")
    async def delete_schedule_route(schedule_id: str):
        """Delete a schedule. Its open run carries on, and its sessions stay listed."""
        await delete_schedule(app.state.temporal, await current_registry(), schedule_id)
        schedule_list_cache.invalidate()
        return JSONResponse(content={"ok": True}, headers={"Cache-Control": "no-store"})

    @app.get("/api/sessions")
    async def list_sessions_route(
        page_size: int = Query(DEFAULT_PAGE_SIZE, ge=1, le=MAX_PAGE_SIZE),
        page_token: str | None = None,
    ):
        """One page of sessions, newest first. Pass ``next_page_token`` back as ``page_token``
        for the next; it is ``null`` on the last page."""
        page = await list_sessions(
            app.state.temporal,
            await current_registry(),
            page_size=page_size,
            page_token=page_token,
        )
        return JSONResponse(
            content=_session_page_content(page, app.state.temporal_workflows_url),
            headers={"Cache-Control": "no-store"},
        )

    @app.get("/api/sessions/{session_id:path}")
    async def get_session_route(session_id: str):
        """One session by id, for a session that is not on a page the caller has loaded."""
        session = await get_session(app.state.temporal, await current_registry(), session_id)
        if session is None:
            raise HTTPException(status_code=404, detail=f"No session {session_id!r}.")
        return JSONResponse(
            content=_session_content(session, app.state.temporal_workflows_url),
            headers={"Cache-Control": "no-store"},
        )

    @app.post("/api/sessions")
    async def create_session(req: CreateSessionRequestBody):
        registry = await current_registry()
        agent = registry.by_workflow_type(req.agent_workflow_type)
        if agent is None:
            known = [descriptor.workflow_type for descriptor in registry.agents]
            raise HTTPException(
                status_code=422,
                detail=f"Unknown agent type {req.agent_workflow_type!r}. Known agents: {known}",
            )
        if agent.retired:
            raise HTTPException(
                status_code=409,
                detail=f"{agent.key!r} is retired: its sessions can be used, but no new ones "
                "start. Register it again to start new sessions.",
            )
        data = validated_start_data(req.agent_workflow_type, agent.start, req.data)
        session = await start_session(
            app.state.temporal,
            agent,
            registry,
            data=data,
            session_id=req.session_id,
        )
        return _session_content(session, app.state.temporal_workflows_url)

    @app.get("/api/workflow-status/{workflow_id:path}")
    async def workflow_status(workflow_id: str):
        content = await _workflow_execution_state(app.state.temporal, workflow_id)
        return JSONResponse(content=content, headers={"Cache-Control": "no-store"})

    @app.get("/api/status/{session_id:path}")
    async def get_status(session_id: str):
        client = AgentClient(temporal=app.state.temporal, workflow_id=session_id)
        status = await client.get_status()
        content = TypeAdapter(AgentStatus).dump_python(status, mode="json")
        return JSONResponse(content=content, headers={"Cache-Control": "no-store"})

    @app.post("/api/sessions/{session_id:path}/close")
    async def close_session(session_id: str):
        """Gracefully stop the agent workflow via the harness ``close`` signal: it winds down its
        turn loop and auto-denies any pending approvals/callbacks. Lets a client implement abort
        (stop the durable agent), rather than only dropping its own stream."""
        handle = app.state.temporal.get_workflow_handle(session_id)
        await handle.signal("close")
        return JSONResponse(content={"ok": True}, headers={"Cache-Control": "no-store"})

    @app.get("/api/agent-interface/{session_id:path}")
    async def agent_interface(session_id: str):
        client = AgentClient(temporal=app.state.temporal, workflow_id=session_id)
        functions = await client.get_agent_interface()
        return JSONResponse(content=[fn.model_dump(mode="json") for fn in functions])

    @app.get("/api/attach")
    async def attach(session_id: str, from_offset: int = 0) -> StreamingResponse:
        client = AgentClient(temporal=app.state.temporal, workflow_id=session_id)
        return StreamingResponse(
            await client.attach(on_item=_yield_item, from_offset=from_offset),
            media_type="text/event-stream",
            headers=_sse_headers(),
        )

    @app.post("/api/approve")
    async def approve_tool(req: ToolApprovalRequestBody):
        client = AgentClient(temporal=app.state.temporal, workflow_id=req.session_id)
        result = await client.approve_tool(
            req.tool_id,
            approved=req.approved,
            reason=req.reason,
            remember=req.remember,
        )
        return JSONResponse(content=asdict(result), headers={"Cache-Control": "no-store"})

    @app.post("/api/callback-result")
    async def provide_callback_result(req: CallbackResultRequestBody):
        """Fulfill a pending callback tool call: a client that executed the tool on its own
        machine submits the result (or an error), keyed by the ``tool_id`` from the
        ``callback_requested`` event. Forwards to the workflow's ``provide_callback_result``
        update; the result is validated against the tool's declared output type there."""
        client = AgentClient(temporal=app.state.temporal, workflow_id=req.session_id)
        result = await client.provide_callback_result(
            req.tool_id, result=req.result, error=req.error
        )
        return JSONResponse(content=asdict(result), headers={"Cache-Control": "no-store"})

    @app.post("/api/files/view")
    async def view_mounted_file(req: FileViewRequest):
        """One page of a file in an activity-backed Code Mode mount, read from its store as it
        is now (not as it was at any point in the agent's history). The request carries the
        mount's ``FileIndex.source``; nothing about the agent's workflow is touched."""
        chunk = await view_file(app.state.temporal, req)
        return JSONResponse(
            content=chunk.model_dump(mode="json"), headers={"Cache-Control": "no-store"}
        )

    @app.post("/api/files/okf-graph")
    async def okf_bundle_graph(req: OKFGraphRequest):
        """An OKF bundle mount's concepts and the links between them, walked from its store as
        it is now. Like ``/api/files/view``, nothing about the agent's workflow is touched."""
        graph = await okf_graph(app.state.temporal, req)
        return JSONResponse(
            content=graph.model_dump(mode="json"), headers={"Cache-Control": "no-store"}
        )

    @app.post("/api/messages")
    async def submit_message(req: ChatRequestBody):
        client = AgentClient(temporal=app.state.temporal, workflow_id=req.session_id)
        if isinstance(req.message, str):
            msg_type, payload = "ask", {"text": req.message}
        else:
            msg_type, payload = req.message["type"], req.message.get("payload") or {}

        result = await client.submit_message(msg_type, payload, update_id=_update_id(req))
        return JSONResponse(content=asdict(result), headers={"Cache-Control": "no-store"})

    @app.post("/api/chat")
    async def chat(req: ChatRequestBody):
        def on_item(item: AgentStreamOutput, resume_offset: int) -> bytes:
            match item:
                case AgentTurnTimeout():
                    return _sse(
                        STREAM_ERROR_SSE_EVENT,
                        {"kind": "timeout", "message": str(item)},
                        resume_offset,
                    )
                case AgentTurnError():
                    return _sse(
                        STREAM_ERROR_SSE_EVENT,
                        {"kind": "agent", "message": str(item)},
                        resume_offset,
                    )
                case _:
                    return _yield_item(item, resume_offset)

        client = AgentClient(temporal=app.state.temporal, workflow_id=req.session_id)
        if isinstance(req.message, str):
            msg_type, payload = "ask", {"text": req.message}
        else:
            msg_type, payload = req.message["type"], req.message.get("payload") or {}

        return StreamingResponse(
            await client.send_message(
                msg_type, payload, on_item=on_item, update_id=_update_id(req)
            ),
            media_type="text/event-stream",
            headers=_sse_headers(),
        )

    @app.exception_handler(JoinedTurnError)
    async def joined_turn_handler(request, exc):
        # 409 like mid_turn_rejected, but it is NOT a rejection: the message was accepted and is
        # running inside the turn it joined. Only the per-turn STREAM is unavailable, so the
        # body carries the accepted reply — a caller that wants to watch the work attaches and
        # follows ``message_id``.
        return JSONResponse(
            status_code=409,
            content={
                "error": "joined_turn",
                "message": str(exc),
                "reply": asdict(exc.reply),
            },
        )

    @app.exception_handler(RegistryConflict)
    async def registry_conflict_handler(request, exc):
        return JSONResponse(
            status_code=409, content={"error": "registry_conflict", "message": str(exc)}
        )

    @app.exception_handler(UnknownAgent)
    async def unknown_agent_handler(request, exc):
        return JSONResponse(
            status_code=404, content={"error": "unknown_agent", "message": str(exc)}
        )

    @app.exception_handler(UnknownEvalSuite)
    async def unknown_eval_suite_handler(request, exc):
        return JSONResponse(
            status_code=404, content={"error": "unknown_eval_suite", "message": str(exc)}
        )

    @app.exception_handler(UnknownSession)
    async def unknown_session_handler(request, exc):
        return JSONResponse(
            status_code=404, content={"error": "unknown_session", "message": str(exc)}
        )

    @app.exception_handler(EvalSuiteRetired)
    async def eval_suite_retired_handler(request, exc):
        return JSONResponse(
            status_code=409, content={"error": "eval_suite_retired", "message": str(exc)}
        )

    @app.exception_handler(AgentRetired)
    async def agent_retired_handler(request, exc):
        return JSONResponse(
            status_code=409, content={"error": "agent_retired", "message": str(exc)}
        )

    @app.exception_handler(ExperimentNotRunning)
    async def experiment_not_running_handler(request, exc):
        return JSONResponse(
            status_code=409, content={"error": "experiment_not_running", "message": str(exc)}
        )

    @app.exception_handler(ExperimentIdTaken)
    async def experiment_id_taken_handler(request, exc):
        return JSONResponse(
            status_code=409, content={"error": "experiment_id_taken", "message": str(exc)}
        )

    @app.exception_handler(InvalidEvalParams)
    async def invalid_eval_params_handler(request, exc):
        # 422: the eval run was not started.
        return JSONResponse(
            status_code=422, content={"error": "invalid_eval_params", "message": str(exc)}
        )

    @app.exception_handler(InvalidExperiment)
    async def invalid_experiment_handler(request, exc):
        # 422: the experiment was not started.
        return JSONResponse(
            status_code=422, content={"error": "invalid_experiment", "message": str(exc)}
        )

    @app.exception_handler(EvalSuiteConflict)
    async def eval_suite_conflict_handler(request, exc):
        # 422: the experiment was not started.
        return JSONResponse(
            status_code=422, content={"error": "eval_suite_conflict", "message": str(exc)}
        )

    @app.exception_handler(UnknownSchedule)
    async def unknown_schedule_handler(request, exc):
        return JSONResponse(
            status_code=404, content={"error": "unknown_schedule", "message": str(exc)}
        )

    @app.exception_handler(ScheduleIdTaken)
    async def schedule_id_taken_handler(request, exc):
        return JSONResponse(
            status_code=409, content={"error": "schedule_id_taken", "message": str(exc)}
        )

    @app.exception_handler(ScheduledAgentRetired)
    async def scheduled_agent_retired_handler(request, exc):
        return JSONResponse(
            status_code=409, content={"error": "agent_retired", "message": str(exc)}
        )

    @app.exception_handler(InvalidTiming)
    @app.exception_handler(InvalidSchedule)
    async def invalid_schedule_handler(request, exc):
        # 422: the schedule was not created or changed.
        return JSONResponse(
            status_code=422, content={"error": "invalid_schedule", "message": str(exc)}
        )

    @app.exception_handler(InvalidRegistration)
    async def invalid_registration_handler(request, exc):
        return JSONResponse(
            status_code=422, content={"error": "invalid_registration", "message": str(exc)}
        )

    @app.exception_handler(RegistryStoreError)
    async def registry_store_error_handler(request, exc):
        # 502: the registry lives behind a Nexus endpoint, whose operation failed.
        return JSONResponse(
            status_code=502, content={"error": "registry_store_error", "message": str(exc)}
        )

    @app.exception_handler(RegistryBusy)
    async def registry_busy_handler(request, exc):
        return JSONResponse(
            status_code=503, content={"error": "registry_busy", "message": str(exc)}
        )

    @app.exception_handler(InvalidPageToken)
    async def invalid_page_token_handler(request, exc):
        return JSONResponse(status_code=400, content={"detail": str(exc)})

    @app.exception_handler(SessionIdTaken)
    async def session_id_taken_handler(request, exc):
        return JSONResponse(status_code=409, content={"detail": str(exc)})

    @app.exception_handler(InvalidStartData)
    async def invalid_start_data_handler(request, exc):
        # 422: the start was not attempted.
        return JSONResponse(
            status_code=422,
            content={"error": "invalid_init_data", "message": str(exc)},
        )

    @app.exception_handler(MidTurnRejectedError)
    async def mid_turn_rejected_handler(request, exc):
        # 409, not 429: the handler declared it must not run mid-turn, so this is a
        # conflict with current state rather than a rate limit — resending will not help
        # until the agent goes idle.
        return JSONResponse(
            status_code=409,
            content={"error": "mid_turn_rejected", "message": str(exc)},
        )

    @app.exception_handler(ToolApprovalError)
    async def tool_approval_handler(request, exc):
        return JSONResponse(
            status_code=409,
            content={
                "error": exc.error_type or "tool_approval_error",
                "message": str(exc),
            },
        )

    @app.exception_handler(FileViewError)
    async def file_view_handler(request, exc: FileViewError):
        return JSONResponse(
            status_code=exc.status,
            content={"error": exc.error, "message": str(exc)},
            headers={"Cache-Control": "no-store"},
        )

    @app.exception_handler(CallbackResultError)
    async def callback_result_handler(request, exc):
        return JSONResponse(
            status_code=409,
            content={
                "error": exc.error_type or "callback_result_error",
                "message": str(exc),
            },
        )

    return app


_METRICS_ANSWER: TypeAdapter[MetricsAnswer] = TypeAdapter(MetricsAnswer)
_BOARD_LIST_ANSWER: TypeAdapter[BoardListAnswer] = TypeAdapter(BoardListAnswer)
_BOARD_EVENTS_ANSWER: TypeAdapter[BoardEventsAnswer] = TypeAdapter(BoardEventsAnswer)


def _agent_content(agent: AgentDescriptor) -> dict[str, object]:
    content: dict[str, object] = asdict(agent)
    # {"required": bool, "schema": {...}}, or null when the agent takes no init data (or was
    # registered without a schema document).
    content["init_data"] = agent.start.init_data if agent.start is not None else None
    # ``handlers`` comes through asdict: [{"name", "description", "mid_turn", "input"}, ...] in
    # name order, or null without a schema document.
    return content


async def _workflow_execution_state(
    temporal: Client,
    workflow_id: str,
) -> dict[str, object]:
    handle = temporal.get_workflow_handle(workflow_id)
    try:
        desc = await handle.describe()
    except RPCError as exc:
        if exc.status != RPCStatusCode.NOT_FOUND:
            raise
        return {
            "workflow_id": workflow_id,
            "execution_status": "NOT_FOUND",
            "closed": True,
        }

    return {
        "workflow_id": workflow_id,
        "execution_status": desc.status.name,
        "closed": desc.status != WorkflowExecutionStatus.RUNNING,
    }


def _session_content(session: Session, temporal_workflows_url: str | None) -> dict[str, object]:
    content: dict[str, object] = asdict(session)
    if temporal_workflows_url is not None:
        content["temporal_workflows_url"] = temporal_workflows_url
    return content


def _session_page_content(page: SessionPage, temporal_workflows_url: str | None) -> dict[str, object]:
    return {
        "sessions": [_session_content(session, temporal_workflows_url) for session in page.sessions],
        "next_page_token": page.next_page_token,
    }


def _mount_static_ui(
    app: FastAPI,
    *,
    static_path: Path,
    index_file: str,
    states_file: str | None,
) -> None:
    if not static_path.exists():
        raise ValueError(f"Static UI directory does not exist: {static_path}")

    # follow_symlink: a dist installed as symlinks (e.g. Bazel runfiles) resolves outside its
    # directory, which StaticFiles otherwise answers with 404.
    assets_path = static_path / "assets"
    if assets_path.is_dir():
        app.mount("/assets", StaticFiles(directory=assets_path, follow_symlink=True), name="assets")
    app.mount("/static", StaticFiles(directory=static_path, follow_symlink=True), name="static")

    @app.get("/")
    async def index():
        return FileResponse(static_path / index_file)

    if states_file is not None:

        @app.get("/states")
        async def states():
            return FileResponse(static_path / states_file)

    @app.get("/{asset_name}")
    async def top_level_asset(asset_name: str):
        asset_path = static_path / asset_name
        if asset_path.is_file():
            return FileResponse(asset_path)
        raise HTTPException(status_code=404)


# SSE event name for a failure the CLIENT side of the stream produced — a turn timeout, or
# this turn's own ``message_handler_error`` surfaced as the caller's failure signal. Deliberately
# NOT an ``AgentEventType``: nothing published it on the agent's stream, and the frame carries no
# turn/message metadata, so a consumer must be able to tell it apart from a real agent event.
STREAM_ERROR_SSE_EVENT = "stream_error"


def _update_id(req: ChatRequestBody) -> str | None:
    """The update idempotency key for a message send, or ``None`` to let Temporal mint one.

    Namespaced so a caller's ``request_id`` can never collide with an update id the harness
    mints for its own purposes (``send-``/``approve-`` in the Nexus adapter, for instance).
    """
    return f"msg-{req.request_id}" if req.request_id else None


def _sse(event: str, data: dict, resume_offset: int | None = None) -> bytes:
    payload = {**data}
    if resume_offset is not None:
        payload["resume_offset"] = resume_offset
    return f"event: {event}\ndata: {json.dumps(payload)}\n\n".encode()


def _yield_item(item, resume_offset: int | None = None) -> bytes:
    if isinstance(item, AgentEvent):
        payload = item.event
        data = {
            **payload.model_dump(mode="json"),
            "agent_id": item.agent_id,
            "turn_id": item.turn_id,
            "turn_number": item.turn_number,
            # ``None`` for the events that belong to no single message (turn brackets) — sent
            # explicitly rather than omitted, so a consumer can tell "unattributed" from "an
            # older server that didn't say".
            "message_id": item.message_id,
            "timestamp": item.timestamp,
        }
        return _sse(payload.type, data, resume_offset)
    return b""


def _experiment_sse(event: ExperimentEvent, resume_offset: int) -> bytes:
    dumped = event.model_dump(mode="json")
    return _sse(event.event.type, {**dumped["event"], "timestamp": dumped["timestamp"]}, resume_offset)


def _sse_headers() -> dict[str, str]:
    return {
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
        "Connection": "keep-alive",
    }
