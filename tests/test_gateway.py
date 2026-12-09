import asyncio
import json
import socket
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
import pytest
import uvicorn
from fastapi import FastAPI
from fastapi.responses import StreamingResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from queuepilot.gateway import create_app
from queuepilot.mock_worker import app as mock_app
from queuepilot.protocol import BODY_LIMIT, MODEL


@pytest.fixture
def anyio_backend() -> str:
    return "asyncio"


@asynccontextmanager
async def serve(app: ASGIApp) -> AsyncIterator[int]:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        server = uvicorn.Server(
            uvicorn.Config(
                app, log_level="warning", access_log=False, timeout_graceful_shutdown=2
            )
        )
        task = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            async with asyncio.timeout(5):
                while not server.started:
                    if task.done():
                        task.result()
                        raise RuntimeError("Server exited before startup")
                    await asyncio.sleep(0.01)
            yield port
        finally:
            server.should_exit = True
            await asyncio.wait_for(task, timeout=5)
            assert not server.server_state.connections
            assert not server.server_state.tasks


@asynccontextmanager
async def gateway(worker: ASGIApp = mock_app) -> AsyncIterator[httpx.AsyncClient]:
    async with serve(worker) as worker_port, serve(create_app(worker_port)) as port:
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{port}", trust_env=False
        ) as client:
            yield client


def payload(message: str = "hello world", stream: bool = False) -> dict[str, object]:
    return {
        "model": MODEL,
        "messages": [{"role": "user", "content": message}],
        "max_tokens": 8,
        "stream": stream,
    }


def events(text: str) -> list[str]:
    return [
        line.removeprefix("data: ")
        for line in text.splitlines()
        if line.startswith("data: ")
    ]


def content(frames: list[str]) -> str:
    return "".join(
        json.loads(frame)["choices"][0]["delta"].get("content", "") for frame in frames
    )


@pytest.mark.anyio
async def test_liveness_readiness_and_completion() -> None:
    with socket.socket() as unused:
        unused.bind(("127.0.0.1", 0))
        async with serve(create_app(unused.getsockname()[1])) as port:
            unused.close()
            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{port}", trust_env=False
            ) as client:
                assert (await client.get("/health/live")).json() == {"status": "live"}
                assert (await client.get("/health/ready")).status_code == 503
                assert (
                    await client.post("/v1/chat/completions", json=payload())
                ).status_code == 503

    async with gateway() as client:
        assert (await client.get("/health/ready")).json() == {"status": "ready"}
        response = await client.post(
            "/v1/chat/completions",
            json=payload(),
            headers={"X-Request-ID": "local-test.1"},
        )

    assert response.status_code == 200
    assert response.headers["X-Request-ID"] == "local-test.1"
    assert response.json()["object"] == "chat.completion"
    assert response.json()["choices"][0]["message"]["content"] == "mock: hello world"


@pytest.mark.anyio
async def test_validation_and_chunked_body_limit() -> None:
    async def oversized_body() -> AsyncIterator[bytes]:
        yield b"{" + b" " * (BODY_LIMIT // 2)
        yield b" " * (BODY_LIMIT // 2)

    async with gateway() as client:
        path = "/v1/chat/completions"
        responses = [
            (await client.post(path, content=b"{"), 400, "invalid_request"),
            (
                await client.post(path, json={**payload(), "tools": []}),
                400,
                "invalid_request",
            ),
            (
                await client.post(path, json={**payload(), "model": "missing"}),
                404,
                "unknown_model",
            ),
            (await client.post(path, content=oversized_body()), 413, "body_too_large"),
            (
                await client.post(
                    path, json=payload(), headers={"X-Request-ID": "bad value"}
                ),
                400,
                "invalid_request_id",
            ),
        ]
    for response, status, code in responses:
        assert response.status_code == status
        assert response.json()["error"]["code"] == code
        assert (
            response.json()["error"]["request_id"] == response.headers["X-Request-ID"]
        )


@pytest.mark.anyio
async def test_mock_stream_starts_with_metadata_and_finishes_once() -> None:
    async with gateway() as client:
        async with client.stream(
            "POST", "/v1/chat/completions", json=payload(stream=True)
        ) as reply:
            assert reply.status_code == 200
            assert reply.headers["content-type"].startswith("text/event-stream")
            assert reply.headers["X-Request-ID"]
            frames = [
                line.removeprefix("data: ")
                async for line in reply.aiter_lines()
                if line
            ]

    assert frames.count("[DONE]") == 1
    assert frames[-1] == "[DONE]"
    assert json.loads(frames[0])["choices"][0]["delta"] == {"role": "assistant"}
    assert content(frames[:-1]) == "mock: hello world"


def faulty_worker(fault: str) -> FastAPI:
    app = FastAPI()

    @app.post("/v1/chat/completions")
    async def stream() -> StreamingResponse:
        async def frames() -> AsyncIterator[bytes]:
            valid = json.dumps(
                {
                    "id": "fixture",
                    "model": MODEL,
                    "created": 1,
                    "object": "chat.completion.chunk",
                    "choices": [{"index": 0, "delta": {"content": "héllo"}}],
                },
                ensure_ascii=False,
            ).encode()
            if fault == "early":
                yield b"data: {\n\n"
                return
            frame = b"data: " + valid + b"\r\n\r\n"
            split = frame.index("é".encode()) + 1
            yield frame[:split]
            await asyncio.sleep(0.01)
            yield frame[split:]
            if fault == "late":
                yield b"data: {\n\n"
            elif fault == "none":
                yield b"data: [DONE]\r\n\r\n"

        return StreamingResponse(frames(), media_type="text/event-stream")

    return app


@pytest.mark.anyio
@pytest.mark.parametrize("fault", ["none", "early", "late", "missing_terminal"])
async def test_fragmented_or_failing_worker_stream(fault: str) -> None:
    async with gateway(faulty_worker(fault)) as client:
        response = await client.post("/v1/chat/completions", json=payload(stream=True))

    if fault == "early":
        assert response.status_code == 502
        assert response.json()["error"]["code"] == "worker_failure"
        return
    assert response.status_code == 200
    frames = events(response.text)
    assert content(frames[:1]) == "héllo"
    assert len(frames) == 2
    if fault == "none":
        assert frames[1] == "[DONE]"
    else:
        assert "[DONE]" not in frames
        assert (
            json.loads(frames[1])["error"]["request_id"]
            == response.headers["X-Request-ID"]
        )
        assert json.loads(frames[1])["error"]["code"] == "worker_failure"


@pytest.mark.anyio
async def test_100_overlapping_streams_complete_and_shutdown() -> None:
    count = 100
    opened = 0
    release = asyncio.Event()

    async def synchronized_worker(scope: Scope, receive: Receive, send: Send) -> None:
        first_body = True

        async def wait_for_peers(message: Message) -> None:
            nonlocal opened, first_body
            if (
                first_body
                and message["type"] == "http.response.body"
                and message.get("body")
            ):
                first_body = False
                opened += 1
                if opened == count:
                    release.set()
                await release.wait()
            await send(message)

        await mock_app(scope, receive, wait_for_peers)

    async with gateway(synchronized_worker) as client:

        async def complete(index: int) -> str:
            identifier = f"stream-{index}"
            async with client.stream(
                "POST",
                "/v1/chat/completions",
                json=payload(identifier, stream=True),
                headers={"X-Request-ID": identifier},
                timeout=20.0,
            ) as response:
                assert response.status_code == 200
                assert response.headers["X-Request-ID"] == identifier
                frames = events((await response.aread()).decode())
                assert frames.count("[DONE]") == 1
                assert frames[-1] == "[DONE]"
                assert content(frames[:-1]) == f"mock: {identifier}"
                return str(json.loads(frames[0])["id"])

        async with asyncio.timeout(20), asyncio.TaskGroup() as group:
            tasks = [group.create_task(complete(index)) for index in range(count)]

    assert opened == count
    assert len({task.result() for task in tasks}) == count


@pytest.mark.anyio
async def test_client_disconnect_closes_upstream_connection() -> None:
    closed = asyncio.Event()

    async def stopping_worker(scope: Scope, receive: Receive, send: Send) -> None:
        async def stop_after_first_body(message: Message) -> None:
            await send(message)
            if message["type"] == "http.response.body" and message.get("body"):
                try:
                    await asyncio.Event().wait()
                finally:
                    closed.set()

        await mock_app(scope, receive, stop_after_first_body)

    async with gateway(stopping_worker) as client:
        async with client.stream(
            "POST", "/v1/chat/completions", json=payload(stream=True)
        ) as reply:
            assert reply.status_code == 200
            first = await anext(reply.aiter_lines())
            assert json.loads(first.removeprefix("data: "))["choices"][0]["delta"] == {
                "role": "assistant"
            }
        await asyncio.wait_for(closed.wait(), timeout=5)
