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

from queuepilot.protocol import (
    BODY_LIMIT,
    DONE,
    MODEL,
    RESPONSE_LIMIT,
    ChatRequest,
    Completion,
    StreamChunk,
    WorkerProtocolError,
    read_sse,
    sse,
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
    ) -> None:
        self.upstream = upstream
        super().__init__(
            self.forward(events, initial_chunk, request_id, deadline),
            media_type="text/event-stream",
            headers={"X-Request-ID": request_id, "Cache-Control": "no-cache"},
        )

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            await close_worker_response(self.upstream)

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


def create_app(worker_port: int = 8001, response_timeout: float = 30.0) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{worker_port}",
            timeout=httpx.Timeout(response_timeout, connect=2.0),
            limits=httpx.Limits(max_connections=128, max_keepalive_connections=20),
            trust_env=False,
        ) as client:
            app.state.worker_client = client
            yield

    app = FastAPI(title="QueuePilot", lifespan=lifespan)

    @app.get("/health/live")
    async def live() -> dict[str, str]:
        return {"status": "live"}

    @app.get("/health/ready")
    async def ready(request: Request) -> JSONResponse:
        client = cast(httpx.AsyncClient, request.app.state.worker_client)
        try:
            async with client.stream("GET", "/health/ready", timeout=1.0) as health:
                if health.status_code == 200:
                    return JSONResponse({"status": "ready"})
        except httpx.HTTPError:
            pass
        return JSONResponse({"status": "unavailable"}, status_code=503)

    @app.post("/v1/chat/completions")
    async def complete(request: Request) -> Response:
        request_ids = request.headers.getlist("X-Request-ID")
        request_id = uuid.uuid4().hex

        def error(status: int, code: str, message: str) -> JSONResponse:
            return JSONResponse(
                error_body(code, message, request_id),
                status_code=status,
                headers={"X-Request-ID": request_id},
            )

        if request_ids:
            if len(request_ids) != 1 or not REQUEST_ID_PATTERN.fullmatch(
                request_ids[0]
            ):
                return error(400, "invalid_request_id", "Invalid X-Request-ID")
            request_id = request_ids[0]

        raw_body = bytearray()
        try:
            async for chunk in request.stream():
                if len(raw_body) + len(chunk) > BODY_LIMIT:
                    return error(413, "body_too_large", "Request body exceeds 64 KiB")
                raw_body.extend(chunk)
            body = ChatRequest.model_validate_json(raw_body)
        except (ClientDisconnect, ValidationError):
            return error(400, "invalid_request", "Invalid chat completion request")

        if body.model != MODEL:
            return error(404, "unknown_model", "Unknown model")

        client = cast(httpx.AsyncClient, request.app.state.worker_client)
        outbound = client.build_request(
            "POST",
            "/v1/chat/completions",
            json=body.model_dump(mode="json"),
            headers={"X-Request-ID": request_id},
        )
        upstream = None
        deadline = asyncio.get_running_loop().time() + response_timeout
        try:
            async with asyncio.timeout_at(deadline):
                try:
                    upstream = await client.send(outbound, stream=True)
                except (httpx.ConnectError, httpx.ConnectTimeout):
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
                    return JSONResponse(
                        completion.model_dump(mode="json"),
                        headers={"X-Request-ID": request_id},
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
                    upstream, events, initial_chunk, request_id, deadline
                )
                upstream = None  # The response owns the connection after handoff.
                return stream
        except WORKER_ERRORS as exc:
            return error(*worker_error(exc))
        finally:
            if upstream is not None:
                await close_worker_response(upstream)

    return app


app = create_app()
