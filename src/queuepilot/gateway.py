import asyncio
import re
import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import cast

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from opentelemetry.sdk.trace.export import SpanExporter
from prometheus_client import CONTENT_TYPE_LATEST
from pydantic import BaseModel, ConfigDict, ValidationError
from starlette.requests import ClientDisconnect

from queuepilot.admission import AccessError, authorize, require_admin
from queuepilot.dispatch import complete as dispatch_completion
from queuepilot.dispatch import error_response, while_connected
from queuepilot.metadata import metadata_store
from queuepilot.metadata_api import add_metadata_routes
from queuepilot.protocol import BODY_LIMIT, ChatRequest, InferenceExperiment
from queuepilot.reliability import DecisionTrace, Outcome, RequestStats
from queuepilot.routing import RoutingConfig, Worker, WorkerRegistry
from queuepilot.telemetry import Telemetry

REQUEST_ID_PATTERN = re.compile(r"[A-Za-z0-9._-]{1,64}")


class DrainRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    draining: bool


async def probe_worker(
    client: httpx.AsyncClient, registry: WorkerRegistry, worker: Worker
) -> None:
    try:
        async with client.stream(
            "GET", f"{worker.config.endpoint}{worker.config.health_path}", timeout=1.0
        ) as response:
            healthy = response.status_code == 200
    except httpx.HTTPError:
        healthy = False
    registry.set_health(worker, healthy)


async def probe_all(client: httpx.AsyncClient, registry: WorkerRegistry) -> None:
    await asyncio.gather(
        *(probe_worker(client, registry, worker) for worker in registry.workers)
    )


async def monitor_workers(client: httpx.AsyncClient, registry: WorkerRegistry) -> None:
    while True:
        await asyncio.sleep(1)
        await probe_all(client, registry)


def create_app(
    worker_port: int = 8001,
    response_timeout: float = 30.0,
    *,
    routing: RoutingConfig | None = None,
    trace_endpoint: str | None = None,
    trace_exporter: SpanExporter | None = None,
    database_url: str | None = None,
    console_dir: Path | None = None,
    results_dir: Path | None = None,
    inspect: Callable[[], DecisionTrace] | None = None,
    experiment: InferenceExperiment | None = None,
) -> FastAPI:
    config = (
        routing if routing is not None else RoutingConfig.single_worker(worker_port)
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        registry = WorkerRegistry(config)
        async with (
            metadata_store(database_url) as store,
            httpx.AsyncClient(
                timeout=httpx.Timeout(response_timeout, connect=2.0),
                limits=httpx.Limits(
                    max_connections=sum(
                        worker.max_concurrency + 1 for worker in config.workers
                    ),
                    max_keepalive_connections=20,
                ),
                trust_env=False,
                follow_redirects=False,
            ) as client,
        ):
            telemetry = Telemetry(trace_endpoint, trace_exporter)
            app.state.worker_client = client
            app.state.registry = registry
            app.state.metadata = store
            app.state.telemetry = telemetry
            app.state.request_stats = RequestStats(
                observe=telemetry.begin, inspect=inspect
            )
            try:
                await probe_all(client, registry)
                monitor = asyncio.create_task(monitor_workers(client, registry))
                try:
                    yield
                finally:
                    monitor.cancel()
                    try:
                        await monitor
                    except asyncio.CancelledError:
                        pass
            finally:
                await asyncio.to_thread(telemetry.shutdown)

    app = FastAPI(title="QueuePilot", lifespan=lifespan)
    add_metadata_routes(app, config.access, results_dir)
    if console_dir is not None:
        app.mount(
            "/console", StaticFiles(directory=console_dir, html=True), name="console"
        )

    @app.get("/health/live")
    async def live() -> dict[str, str]:
        return {"status": "live"}

    @app.get("/health/ready")
    async def ready(request: Request) -> JSONResponse:
        registry = cast(WorkerRegistry, request.app.state.registry)
        if any(worker.eligible for worker in registry.workers):
            return JSONResponse({"status": "ready"})
        return JSONResponse({"status": "unavailable"}, status_code=503)

    @app.get("/metrics")
    async def metrics(request: Request) -> Response:
        registry = cast(WorkerRegistry, request.app.state.registry)
        telemetry = cast(Telemetry, request.app.state.telemetry)
        return Response(
            telemetry.render(registry), headers={"Content-Type": CONTENT_TYPE_LATEST}
        )

    @app.get("/api/v1/admin/status")
    async def admin_status(request: Request) -> JSONResponse:
        try:
            require_admin(config.access, request.headers.getlist("Authorization"))
        except AccessError as exc:
            return error_response(uuid.uuid4().hex, exc.status, exc.code, str(exc))
        registry = cast(WorkerRegistry, request.app.state.registry)
        stats = cast(RequestStats, request.app.state.request_stats)
        return JSONResponse(
            {
                "admitted": registry.admitted,
                "queue_depth": registry.queue_depth,
                "estimated_work": registry.estimated_work,
                "tenant_requests": registry.tenant_counts,
                "requests": stats.requests,
                "attempts": stats.attempts,
                "outcomes": stats.outcomes,
                "workers": [
                    {
                        "id": worker.config.id,
                        "healthy": worker.healthy,
                        "draining": worker.draining,
                        "circuit": worker.circuit.state.value,
                        "inflight": worker.inflight,
                    }
                    for worker in registry.workers
                ],
            }
        )

    @app.patch("/api/v1/admin/workers/{worker_id}/drain")
    async def drain(
        worker_id: str, body: DrainRequest, request: Request
    ) -> JSONResponse:
        try:
            require_admin(config.access, request.headers.getlist("Authorization"))
        except AccessError as exc:
            return error_response(uuid.uuid4().hex, exc.status, exc.code, str(exc))
        registry = cast(WorkerRegistry, request.app.state.registry)
        worker = next(
            (item for item in registry.workers if item.config.id == worker_id), None
        )
        if worker is None:
            return error_response(
                uuid.uuid4().hex, 404, "unknown_worker", "Unknown worker"
            )
        registry.drain(worker, body.draining)
        return JSONResponse({"id": worker_id, "draining": worker.draining})

    @app.post("/v1/chat/completions")
    async def complete(request: Request) -> Response:
        request_ids = request.headers.getlist("X-Request-ID")
        request_id = uuid.uuid4().hex
        trace = cast(RequestStats, request.app.state.request_stats).begin()

        def with_inspection(response: Response) -> Response:
            if trace.decision is not None:
                response.headers["X-QueuePilot-Trace"] = trace.decision.id
            return response

        def error(status: int, code: str, message: str) -> JSONResponse:
            trace.detail("request.denied", reason=code)
            trace.finish(Outcome.REJECTED)
            return cast(
                JSONResponse,
                with_inspection(error_response(request_id, status, code, message)),
            )

        if request_ids:
            if len(request_ids) != 1 or not REQUEST_ID_PATTERN.fullmatch(
                request_ids[0]
            ):
                return error(400, "invalid_request_id", "Invalid X-Request-ID")
            request_id = request_ids[0]

        try:
            principal = authorize(
                config.access,
                request.headers.getlist("Authorization"),
                request.headers.getlist("X-QueuePilot-Tenant"),
                request.headers.getlist("X-QueuePilot-SLO"),
            )
        except AccessError as exc:
            return error(exc.status, exc.code, str(exc))

        raw_body = bytearray()
        try:
            async for chunk in request.stream():
                if len(raw_body) + len(chunk) > BODY_LIMIT:
                    return error(413, "body_too_large", "Request body exceeds 64 KiB")
                raw_body.extend(chunk)
            body = ChatRequest.model_validate_json(raw_body)
        except ClientDisconnect:
            trace.finish(Outcome.CANCELLED)
            return Response(status_code=499)
        except asyncio.CancelledError:
            trace.finish(Outcome.CANCELLED)
            raise
        except ValidationError:
            return error(400, "invalid_request", "Invalid chat completion request")

        client = cast(httpx.AsyncClient, request.app.state.worker_client)
        registry = cast(WorkerRegistry, request.app.state.registry)
        response = await while_connected(
            request,
            dispatch_completion(
                client,
                registry,
                body,
                principal,
                response_timeout,
                request_id,
                trace,
                experiment=experiment,
            ),
            trace,
        )
        return with_inspection(response)

    return app


app = create_app()
