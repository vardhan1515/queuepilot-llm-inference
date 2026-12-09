import asyncio
import json
import re
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import cast

import httpx
from anyio import CancelScope
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import ValidationError
from starlette.requests import ClientDisconnect
from starlette.types import Receive, Scope, Send

from queuepilot.admission import AccessError, authorize, require_admin
from queuepilot.protocol import (
    BODY_LIMIT,
    DONE,
    RESPONSE_LIMIT,
    ChatRequest,
    Completion,
    StreamChunk,
    WorkerProtocolError,
    read_sse,
    sse,
)
from queuepilot.routing import (
    Reservation,
    RoutingConfig,
    RoutingError,
    Worker,
    WorkerRegistry,
)

REQUEST_ID_PATTERN = re.compile(r"[A-Za-z0-9._-]{1,64}")
WORKER_ERRORS = (httpx.HTTPError, TimeoutError, ValidationError, WorkerProtocolError)


def error_body(code: str, message: str, request_id: str) -> dict[str, dict[str, str]]:
    return {"error": {"code": code, "message": message, "request_id": request_id}}


def worker_error(exc: Exception) -> tuple[int, str, str]:
    if isinstance(exc, (httpx.TimeoutException, TimeoutError)):
        return 504, "worker_timeout", "The worker timed out"
    return 502, "worker_failure", "The worker did not return a valid completion"


async def close_worker_response(response: httpx.Response) -> None:
    with CancelScope(shield=True):
        await response.aclose()


class WorkerStream(StreamingResponse):
    def __init__(
        self,
        upstream: httpx.Response,
        events: AsyncIterator[bytes],
        initial_chunk: StreamChunk,
        request_id: str,
        deadline: float,
        reservation: Reservation,
        headers: dict[str, str],
    ) -> None:
        self.upstream = upstream
        self.reservation = reservation
        super().__init__(
            self.forward(events, initial_chunk, request_id, deadline),
            media_type="text/event-stream",
            headers={**headers, "Cache-Control": "no-cache"},
        )

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            try:
                await close_worker_response(self.upstream)
            finally:
                self.reservation.release()

    async def forward(
        self,
        events: AsyncIterator[bytes],
        initial_chunk: StreamChunk,
        request_id: str,
        deadline: float,
    ) -> AsyncIterator[bytes]:
        yield sse(initial_chunk.model_dump_json(exclude_unset=True).encode())
        try:
            while True:
                async with asyncio.timeout_at(deadline):
                    data = await anext(events, None)
                if data is None:
                    raise WorkerProtocolError("Missing terminal SSE event")
                if data == DONE:
                    self.reservation.succeed()
                    yield sse(DONE)
                    return
                chunk = StreamChunk.model_validate_json(data, strict=True)
                if chunk.id != initial_chunk.id or chunk.model != initial_chunk.model:
                    raise WorkerProtocolError(
                        "Stream changed its completion ID or model"
                    )
                yield sse(chunk.model_dump_json(exclude_unset=True).encode())
        except WORKER_ERRORS as exc:
            _, code, message = worker_error(exc)
            yield sse(json.dumps(error_body(code, message, request_id)).encode())


async def probe_worker(
    client: httpx.AsyncClient, registry: WorkerRegistry, worker: Worker
) -> None:
    try:
        async with client.stream(
            "GET", f"{worker.config.endpoint}/health/ready", timeout=1.0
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
) -> FastAPI:
    config = (
        routing if routing is not None else RoutingConfig.single_worker(worker_port)
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        registry = WorkerRegistry(config)
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(response_timeout, connect=2.0),
            limits=httpx.Limits(
                max_connections=sum(
                    worker.max_concurrency + 1 for worker in config.workers
                ),
                max_keepalive_connections=20,
            ),
            trust_env=False,
            follow_redirects=False,
        ) as client:
            app.state.worker_client = client
            app.state.registry = registry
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

    app = FastAPI(title="QueuePilot", lifespan=lifespan)

    @app.get("/health/live")
    async def live() -> dict[str, str]:
        return {"status": "live"}

    @app.get("/health/ready")
    async def ready(request: Request) -> JSONResponse:
        registry = cast(WorkerRegistry, request.app.state.registry)
        if any(worker.healthy for worker in registry.workers):
            return JSONResponse({"status": "ready"})
        return JSONResponse({"status": "unavailable"}, status_code=503)

    @app.get("/api/v1/admin/status")
    async def admin_status(request: Request) -> JSONResponse:
        try:
            require_admin(config.access, request.headers.getlist("Authorization"))
        except AccessError as exc:
            return JSONResponse(
                error_body(exc.code, str(exc), uuid.uuid4().hex),
                status_code=exc.status,
                headers={"WWW-Authenticate": "Bearer"} if exc.status == 401 else None,
            )
        registry = cast(WorkerRegistry, request.app.state.registry)
        return JSONResponse(
            {
                "admitted": registry.admitted,
                "estimated_work": registry.estimated_work,
                "tenant_requests": registry.tenant_counts,
                "workers": [
                    {
                        "id": worker.config.id,
                        "healthy": worker.healthy,
                        "inflight": worker.inflight,
                    }
                    for worker in registry.workers
                ],
            }
        )

    @app.post("/v1/chat/completions")
    async def complete(request: Request) -> Response:
        request_ids = request.headers.getlist("X-Request-ID")
        request_id = uuid.uuid4().hex

        def error(
            status: int, code: str, message: str, retry_after: int | None = None
        ) -> JSONResponse:
            headers = {"X-Request-ID": request_id}
            if status == 401:
                headers["WWW-Authenticate"] = "Bearer"
            if retry_after is not None:
                headers["Retry-After"] = str(retry_after)
            return JSONResponse(
                error_body(code, message, request_id),
                status_code=status,
                headers=headers,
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
        except (ClientDisconnect, ValidationError):
            return error(400, "invalid_request", "Invalid chat completion request")

        client = cast(httpx.AsyncClient, request.app.state.worker_client)
        registry = cast(WorkerRegistry, request.app.state.registry)
        reservation: Reservation | None = None
        upstream: httpx.Response | None = None
        try:
            reservation = await registry.acquire(
                body.model, body.estimated_work(), principal
            )
            worker = reservation.worker
            headers = {
                "X-Request-ID": request_id,
                "X-QueuePilot-Worker": worker.config.id,
                "X-QueuePilot-Routing-Policy": config.policy.value,
                "X-QueuePilot-Queue-Policy": config.queue_policy.value,
            }
            outbound = client.build_request(
                "POST",
                f"{worker.config.endpoint}/v1/chat/completions",
                json=body.model_dump(mode="json"),
                headers={"X-Request-ID": request_id},
            )
            deadline = asyncio.get_running_loop().time() + response_timeout
            if reservation.deadline is not None:
                deadline = min(deadline, reservation.deadline)
            async with asyncio.timeout_at(deadline):
                try:
                    upstream = await client.send(outbound, stream=True)
                except (httpx.ConnectError, httpx.ConnectTimeout):
                    registry.set_health(worker, False)
                    return error(
                        503, "worker_unavailable", "No compatible worker is available"
                    )
                upstream.raise_for_status()
                media_type = (
                    upstream.headers.get("content-type", "").split(";", 1)[0].lower()
                )
                if not body.stream:
                    if media_type != "application/json":
                        raise WorkerProtocolError("Expected a JSON completion")
                    result = bytearray()
                    async for chunk in upstream.aiter_bytes():
                        if len(result) + len(chunk) > RESPONSE_LIMIT:
                            raise WorkerProtocolError(
                                "Completion exceeded the response size limit"
                            )
                        result.extend(chunk)
                    completion = Completion.model_validate_json(result, strict=True)
                    if completion.model != body.model:
                        raise WorkerProtocolError("Worker returned the wrong model")
                    reservation.succeed()
                    return JSONResponse(
                        completion.model_dump(mode="json"), headers=headers
                    )

                if media_type != "text/event-stream":
                    raise WorkerProtocolError("Expected an SSE completion")
                events = read_sse(upstream.aiter_bytes())
                first = await anext(events, None)
                if first is None or first == DONE:
                    raise WorkerProtocolError("Missing initial SSE chunk")
                initial_chunk = StreamChunk.model_validate_json(first, strict=True)
                if initial_chunk.model != body.model:
                    raise WorkerProtocolError("Worker returned the wrong model")
                stream = WorkerStream(
                    upstream,
                    events,
                    initial_chunk,
                    request_id,
                    deadline,
                    reservation,
                    headers,
                )
                upstream = (
                    None  # The streaming response now owns the connection and slot.
                )
                reservation = None
                return stream
        except RoutingError as exc:
            return error(exc.status, exc.code, str(exc), exc.retry_after)
        except WORKER_ERRORS as exc:
            return error(*worker_error(exc))
        finally:
            try:
                if upstream is not None:
                    await close_worker_response(upstream)
            finally:
                if reservation is not None:
                    reservation.release()

    return app


app = create_app()
