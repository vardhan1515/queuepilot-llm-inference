import asyncio
import hashlib
import json
import os
import socket
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from uuid import uuid4

import asyncpg
import httpx
import pytest
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, RedirectResponse, StreamingResponse
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from queuepilot.admission import AccessConfig, SLOProfile, TenantConfig
from queuepilot.gateway import create_app
from queuepilot.metadata import MetadataError, load_stored_configuration
from queuepilot.migrate import migrate
from queuepilot.mock_worker import MockFault, create_mock_app
from queuepilot.mock_worker import app as mock_app
from queuepilot.protocol import (
    BODY_LIMIT,
    MODEL,
    InferenceExperiment,
    WorkerMeasurement,
    WorkEstimate,
    sse,
)
from queuepilot.replay import replay
from queuepilot.routing import RoutingConfig, RoutingPolicy, WorkerBackend, WorkerConfig
from queuepilot.scheduling import OverloadPolicy, QueuePolicy
from queuepilot.simulation import Workload, make_trace
from queuepilot.telemetry import LOGGER

CHAT_PATH = "/v1/chat/completions"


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
    async with serve(worker) as worker_port:
        app = create_app(worker_port)
        async with serve(app) as port:
            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{port}", trust_env=False
            ) as client:
                yield client
        assert all(
            worker.inflight == worker.estimated_work == 0
            for worker in app.state.registry.workers
        )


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
@pytest.mark.parametrize("duplicate_usage", [False, True])
async def test_cpu_experiment_records_usage_without_forwarding_metering_frames(
    duplicate_usage: bool,
) -> None:
    worker = FastAPI()

    @worker.get("/health")
    async def healthy() -> dict[str, str]:
        return {"status": "ready"}

    @worker.post(CHAT_PATH)
    async def complete(request: Request) -> StreamingResponse:
        body = await request.json()
        assert body["cache_prompt"] is False
        assert body["stream_options"] == {"include_usage": True}
        base = {"id": "completion", "model": MODEL, "created": 1}
        usage = sse(
            json.dumps(
                {
                    **base,
                    "choices": [],
                    "usage": {"prompt_tokens": 10, "completion_tokens": 1},
                    "timings": {"cache_n": 0, "prompt_ms": 15, "predicted_ms": 8},
                }
            ).encode()
        )

        async def frames() -> AsyncIterator[bytes]:
            yield sse(
                json.dumps(
                    {**base, "choices": [{"delta": {"content": "hello"}}]}
                ).encode()
            )
            yield usage
            if duplicate_usage:
                yield usage
            yield sse(b"[DONE]")

        return StreamingResponse(frames(), media_type="text/event-stream")

    observed: dict[str, WorkerMeasurement] = {}
    async with serve(worker) as worker_port:
        config = RoutingConfig(
            workers=(
                WorkerConfig(
                    id="cpu",
                    endpoint=f"http://127.0.0.1:{worker_port}",
                    model=MODEL,
                    backend=WorkerBackend.LLAMA_CPP,
                    context_tokens=32,
                ),
            )
        )
        app = create_app(
            routing=config,
            experiment=InferenceExperiment(
                lambda body: WorkEstimate(18, 0.02), observed.__setitem__
            ),
        )
        async with (
            serve(app) as port,
            httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{port}", trust_env=False
            ) as client,
        ):
            response = (
                await client.post(
                    CHAT_PATH,
                    json=payload(stream=True),
                    headers={"X-Request-ID": "measured"},
                )
            ).raise_for_status()
            assert '"usage"' not in response.text
            if duplicate_usage:
                assert (
                    "worker_failure" in response.text
                    and "[DONE]" not in response.text
                    and not observed
                )
            else:
                assert content(events(response.text)[:-1]) == "hello"
                assert events(response.text)[-1] == "[DONE]"
                assert observed["measured"].usage.prompt_tokens == 10
                assert observed["measured"].timings.service_seconds == pytest.approx(
                    0.023
                )
        assert app.state.registry.admitted == 0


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

    @app.get("/health/ready")
    async def ready() -> dict[str, str]:
        return {"status": "ready"}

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
        if scope["type"] != "http" or scope["path"] != CHAT_PATH:
            await mock_app(scope, receive, send)
            return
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
        if scope["type"] != "http" or scope["path"] != CHAT_PATH:
            await mock_app(scope, receive, send)
            return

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


class HeldWorker:
    """Count actual worker requests and hold streams open after their first event."""

    def __init__(self, release: asyncio.Event) -> None:
        self.release = release
        self.active = 0
        self.peak = 0

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["path"] != CHAT_PATH:
            await mock_app(scope, receive, send)
            return

        async def hold(message: Message) -> None:
            await send(message)
            if message["type"] == "http.response.body" and message.get("body"):
                await self.release.wait()

        self.active += 1
        self.peak = max(self.peak, self.active)
        try:
            await mock_app(scope, receive, hold)
        finally:
            self.active -= 1


@pytest.mark.anyio
async def test_deadline_fair_dispatches_viable_request_first_over_http() -> None:
    release = asyncio.Event()
    held = HeldWorker(release)
    accepted = []

    async def worker(scope: Scope, receive: Receive, send: Send) -> None:
        if scope.get("path") == CHAT_PATH:
            accepted.append(dict(scope["headers"])[b"x-request-id"])
        await held(scope, receive, send)

    key = "test-tenant"
    access = AccessConfig(
        admin_sha256=hashlib.sha256(b"test-admin").hexdigest(),
        profiles=(SLOProfile(id="test", deadline_seconds=4),),
        tenants=(
            TenantConfig(
                id="tenant",
                key_sha256=hashlib.sha256(key.encode()).hexdigest(),
                max_requests=3,
                profiles=("test",),
            ),
        ),
    )
    async with serve(worker) as upstream:
        app = create_app(
            routing=RoutingConfig(
                workers=(
                    WorkerConfig(
                        id="one",
                        endpoint=f"http://127.0.0.1:{upstream}",
                        model=MODEL,
                        max_concurrency=1,
                    ),
                ),
                access=access,
                queue_policy=QueuePolicy.DEADLINE_FAIR,
                deadline_fair_max_wait_seconds=3,
            ),
            experiment=InferenceExperiment(
                lambda body: WorkEstimate(
                    body.estimated_work(),
                    10.0 if body.messages[0].content == "predicted late" else 0.1,
                ),
                lambda *_: None,
            ),
        )
        async with (
            serve(app) as port,
            httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{port}",
                headers={"Authorization": f"Bearer {key}"},
                trust_env=False,
            ) as client,
            client.stream(
                "POST",
                CHAT_PATH,
                json=payload(stream=True),
                headers={"X-Request-ID": "active"},
            ) as first,
        ):
            assert first.status_code == 200
            requests = []
            try:
                async with asyncio.timeout(2):
                    for depth, (request_id, prompt) in enumerate(
                        [("late", "predicted late"), ("viable", "predicted viable")],
                        start=1,
                    ):
                        requests.append(
                            asyncio.create_task(
                                client.post(
                                    CHAT_PATH,
                                    json=payload(prompt, stream=True),
                                    headers={"X-Request-ID": request_id},
                                )
                            )
                        )
                        while app.state.registry.queue_depth < depth:
                            await asyncio.sleep(0.01)
                release.set()
                assert events((await first.aread()).decode())[-1] == "[DONE]"
                for response in await asyncio.gather(*requests):
                    assert (
                        response.headers["X-QueuePilot-Queue-Policy"] == "deadline-fair"
                    )
                    assert events(response.raise_for_status().text)[-1] == "[DONE]"
            finally:
                release.set()
                for request in requests:
                    request.cancel()
                await asyncio.gather(*requests, return_exceptions=True)
    assert accepted == [b"active", b"viable", b"late"]
    assert held.peak == 1
    assert app.state.registry.admitted == 0


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("policy", "expected"),
    [
        (RoutingPolicy.FIXED, ["a", "a", "b", "b", "c"]),
        (RoutingPolicy.ROUND_ROBIN, ["a", "b", "c", "a", "b"]),
        (RoutingPolicy.LEAST_INFLIGHT, ["a", "b", "c", "a", "b"]),
        (RoutingPolicy.LEAST_ESTIMATED_WORK, ["a", "b", "c", "b", "a"]),
    ],
)
async def test_three_worker_assignments_and_capacity(
    policy: RoutingPolicy, expected: list[str]
) -> None:
    capacities = (2, 2, 1)
    release = asyncio.Event()
    held = [HeldWorker(release) for _ in capacities]
    async with AsyncExitStack() as stack:
        ports = [await stack.enter_async_context(serve(worker)) for worker in held]
        workers = tuple(
            WorkerConfig(
                id=key,
                endpoint=f"http://127.0.0.1:{port}",
                model=MODEL,
                max_concurrency=slots,
            )
            for key, port, slots in zip("abc", ports, capacities, strict=True)
        )
        app = create_app(
            routing=RoutingConfig(workers=workers, policy=policy, queue_capacity=0)
        )
        port = await stack.enter_async_context(serve(app))
        client = await stack.enter_async_context(
            httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}", trust_env=False)
        )
        responses = []
        try:
            for output_cap in (20, 2, 8, 1, 4):
                body = {**payload("one", stream=True), "max_tokens": output_cap}
                reply = await stack.enter_async_context(
                    client.stream("POST", CHAT_PATH, json=body)
                )
                assert reply.status_code == 200
                assert reply.headers["X-QueuePilot-Routing-Policy"] == policy.value
                responses.append(reply)
            assert [
                reply.headers["X-QueuePilot-Worker"] for reply in responses
            ] == expected
            assert (await client.get("/health/ready")).status_code == 200
            overloaded = await client.post(CHAT_PATH, json=payload())
            assert overloaded.status_code == 429
            assert overloaded.json()["error"]["code"] == "queue_full"
            assert [worker.active for worker in held] == list(capacities)
        finally:
            release.set()
        for reply in responses:
            assert events((await reply.aread()).decode())[-1] == "[DONE]"
    assert [worker.peak for worker in held] == list(capacities)
    assert not any(worker.active for worker in held)
    assert all(
        worker.inflight == worker.estimated_work == 0
        for worker in app.state.registry.workers
    )


@pytest.mark.anyio
async def test_context_model_and_readiness_changes_over_http() -> None:
    enabled = asyncio.Event()
    alternate = FastAPI()

    @alternate.get("/health/ready")
    async def ready() -> JSONResponse:
        return JSONResponse({}, status_code=200 if enabled.is_set() else 503)

    alternate.mount("/", create_mock_app("alternate", context_tokens=10))
    async with (
        serve(alternate) as port,
        serve(create_mock_app(context_tokens=5)) as other,
    ):
        config = RoutingConfig(
            workers=(
                WorkerConfig(
                    id="small",
                    endpoint=f"http://127.0.0.1:{other}",
                    model=MODEL,
                    context_tokens=5,
                ),
                WorkerConfig(
                    id="alternate",
                    endpoint=f"http://127.0.0.1:{port}",
                    model="alternate",
                    context_tokens=10,
                ),
            )
        )
        async with serve(create_app(routing=config)) as gateway_port:
            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{gateway_port}", trust_env=False
            ) as client:
                small = await client.post(
                    CHAT_PATH, json={**payload(), "max_tokens": 3}
                )
                assert small.status_code == 200
                assert small.headers["X-QueuePilot-Worker"] == "small"
                over_context = await client.post(CHAT_PATH, json=payload())
                assert over_context.status_code == 400
                assert over_context.json()["error"]["code"] == "context_exceeded"
                alternate_body = {**payload(), "model": "alternate"}
                unavailable = await client.post(CHAT_PATH, json=alternate_body)
                assert unavailable.status_code == 503
                enabled.set()
                async with asyncio.timeout(5):
                    while (
                        response := await client.post(CHAT_PATH, json=alternate_body)
                    ).status_code == 503:
                        await asyncio.sleep(0.05)
                assert response.status_code == 200
                assert response.headers["X-QueuePilot-Worker"] == "alternate"


@pytest.mark.anyio
async def test_saturated_worker_queue_expires_and_recovers_over_http() -> None:
    release = asyncio.Event()
    held = HeldWorker(release)
    async with serve(held) as worker_port:
        worker = WorkerConfig(
            id="a",
            endpoint=f"http://127.0.0.1:{worker_port}",
            model=MODEL,
            max_concurrency=1,
        )
        app = create_app(
            routing=RoutingConfig(
                workers=(worker,), queue_capacity=1, queue_timeout=0.05
            )
        )
        async with serve(app) as port:
            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{port}", trust_env=False
            ) as client:
                async with client.stream(
                    "POST", CHAT_PATH, json=payload(stream=True)
                ) as first:
                    assert first.status_code == 200
                    for _ in range(2):
                        expired = await client.post(CHAT_PATH, json=payload())
                        assert expired.status_code == 504
                        assert expired.json()["error"]["code"] == "queue_expired"
                    release.set()
                    assert events((await first.aread()).decode())[-1] == "[DONE]"
                assert (await client.post(CHAT_PATH, json=payload())).status_code == 200
    assert held.peak == 1
    assert app.state.registry.workers[0].inflight == 0


@pytest.mark.anyio
async def test_gateway_does_not_follow_worker_redirects() -> None:
    target_requested = False
    target = FastAPI()

    @target.post("/unregistered")
    async def unregistered() -> dict[str, str]:
        nonlocal target_requested
        target_requested = True
        return {}

    async with serve(target) as unregistered_port:
        worker = FastAPI()

        @worker.get("/health/ready")
        async def ready() -> dict[str, str]:
            return {"status": "ready"}

        @worker.post(CHAT_PATH)
        async def redirect() -> RedirectResponse:
            return RedirectResponse(
                f"http://127.0.0.1:{unregistered_port}/unregistered"
            )

        async with gateway(worker) as client:
            reply = await client.post(CHAT_PATH, json=payload())
            assert reply.status_code == 502
            assert reply.json()["error"]["code"] == "worker_failure"
    assert not target_requested


@pytest.mark.anyio
async def test_authenticated_burst_respects_limits_and_redacts_worker_headers() -> None:
    release = asyncio.Event()
    held = HeldWorker(release)
    observed: list[tuple[bytes, bytes]] = []

    async def worker(scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and scope["path"] == CHAT_PATH:
            observed.extend(scope["headers"])
        await held(scope, receive, send)

    def key_digest(value: str) -> str:
        return hashlib.sha256(value.encode()).hexdigest()

    access = AccessConfig(
        admin_sha256=key_digest("fixture-admin"),
        profiles=(
            SLOProfile(id="interactive", deadline_seconds=20),
            SLOProfile(id="batch", deadline_seconds=20, background=True),
        ),
        tenants=(
            TenantConfig(
                id="a",
                key_sha256=key_digest("fixture-a"),
                max_requests=1,
                profiles=("interactive",),
            ),
            TenantConfig(
                id="b",
                key_sha256=key_digest("fixture-b"),
                max_requests=2,
                profiles=("batch", "interactive"),
            ),
        ),
    )
    a = {"Authorization": "Bearer fixture-a"}
    b = {"Authorization": "Bearer fixture-b"}
    admin = {"Authorization": "Bearer fixture-admin"}
    async with serve(worker) as upstream:
        config = RoutingConfig(
            workers=(
                WorkerConfig(
                    id="one",
                    endpoint=f"http://127.0.0.1:{upstream}",
                    model=MODEL,
                    max_concurrency=1,
                ),
            ),
            access=access,
            max_admitted=2,
            max_work=20,
            overload=OverloadPolicy.SHED_BACKGROUND,
            queue_policy=QueuePolicy.WEIGHTED_DRR,
        )
        async with serve(create_app(routing=config)) as port:
            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{port}", trust_env=False
            ) as client:
                status_path = "/api/v1/admin/status"
                missing = await client.post(CHAT_PATH, json=payload())
                assert missing.status_code == 401
                assert missing.headers["WWW-Authenticate"] == "Bearer"
                for headers, expected in [
                    (admin, 401),
                    ({**a, "X-QueuePilot-Tenant": "b"}, 403),
                    ({**a, "X-QueuePilot-SLO": "batch"}, 403),
                ]:
                    assert (
                        await client.post(CHAT_PATH, json=payload(), headers=headers)
                    ).status_code == expected
                assert (await client.get(status_path, headers=a)).status_code == 403

                async with client.stream(
                    "POST", CHAT_PATH, json=payload(stream=True), headers=a
                ) as first:
                    assert first.status_code == 200
                    assert first.headers["X-QueuePilot-Queue-Policy"] == "weighted-drr"
                    assert (
                        await client.post(CHAT_PATH, json=payload(), headers=a)
                    ).json()["error"]["code"] == "tenant_limit"
                    shed = await client.post(CHAT_PATH, json=payload(), headers=b)
                    assert shed.status_code == 429
                    assert shed.json()["error"]["code"] == "background_shed"
                    interactive_b = {**b, "X-QueuePilot-SLO": "interactive"}
                    waiting = asyncio.create_task(
                        client.post(CHAT_PATH, json=payload(), headers=interactive_b)
                    )
                    try:
                        async with asyncio.timeout(1):
                            while (
                                status := (
                                    await client.get(status_path, headers=admin)
                                ).json()
                            )["admitted"] != 2:
                                await asyncio.sleep(0.01)
                        assert status["estimated_work"] == 20
                        assert status["tenant_requests"] == {"a": 1, "b": 1}
                        extra = await client.post(
                            CHAT_PATH, json=payload(), headers=interactive_b
                        )
                        assert extra.status_code == 429
                        assert extra.json()["error"]["code"] == "request_budget"
                    finally:
                        release.set()
                        result = await waiting
                    assert events((await first.aread()).decode())[-1] == "[DONE]"
                    assert result.status_code == 200
                status = (await client.get(status_path, headers=admin)).json()
                assert status["admitted"] == status["estimated_work"] == 0
                assert status["tenant_requests"] == {}
    assert held.peak == 1
    assert not {b"authorization", b"x-queuepilot-tenant", b"x-queuepilot-slo"} & {
        name for name, _ in observed
    }


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("fault", "trusted", "expected_status", "attempts"),
    [
        (MockFault.OVERLOAD, True, 200, 2),
        (MockFault.OVERLOAD, False, 429, 1),
        (MockFault.ERROR, True, 502, 1),
        (MockFault.STALL, True, 504, 1),
        (MockFault.MALFORMED_STREAM, True, 200, 1),
    ],
)
async def test_replay_safety_over_http(
    fault: MockFault, trusted: bool, expected_status: int, attempts: int
) -> None:
    first = create_mock_app(
        fault=fault, chunk_delay=0.3 if fault == MockFault.STALL else 0
    )
    async with serve(first) as primary, serve(mock_app) as secondary:
        config = RoutingConfig(
            workers=(
                WorkerConfig(
                    id="primary",
                    endpoint=f"http://127.0.0.1:{primary}",
                    model=MODEL,
                    max_concurrency=1,
                    replay_safe_overload=trusted,
                ),
                WorkerConfig(
                    id="alternate",
                    endpoint=f"http://127.0.0.1:{secondary}",
                    model=MODEL,
                    max_concurrency=1,
                ),
            )
        )
        app = create_app(
            response_timeout=0.12 if fault == MockFault.STALL else 3, routing=config
        )
        async with serve(app) as port:
            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{port}", trust_env=False
            ) as client:
                response = await client.post(CHAT_PATH, json=payload(stream=True))
                assert response.status_code == expected_status
                if attempts == 2:
                    assert response.headers["X-QueuePilot-Worker"] == "alternate"
                    assert response.headers["X-QueuePilot-Attempts"] == "2"
                    assert events(response.text)[-1] == "[DONE]"
                if fault == MockFault.MALFORMED_STREAM:
                    assert response.headers["X-QueuePilot-Attempts"] == "1"
                    assert "[DONE]" not in events(response.text)
                    assert (
                        json.loads(events(response.text)[-1])["error"]["code"]
                        == "worker_failure"
                    )
        assert app.state.request_stats.attempts == attempts
        assert sum(app.state.request_stats.outcomes.values()) == 1
        assert app.state.registry.admitted == 0


@pytest.mark.anyio
async def test_queued_socket_disconnect_refunds_budget_without_dispatch() -> None:
    release = asyncio.Event()
    held = HeldWorker(release)
    async with serve(held) as upstream:
        config = RoutingConfig(
            workers=(
                WorkerConfig(
                    id="one",
                    endpoint=f"http://127.0.0.1:{upstream}",
                    model=MODEL,
                    max_concurrency=1,
                ),
            ),
            queue_timeout=4,
        )
        app = create_app(routing=config)
        async with serve(app) as port:
            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{port}", trust_env=False
            ) as client:
                async with client.stream(
                    "POST", CHAT_PATH, json=payload(stream=True)
                ) as first:
                    assert first.status_code == 200
                    pending = asyncio.create_task(
                        client.post(CHAT_PATH, json=payload())
                    )
                    try:
                        async with asyncio.timeout(2):
                            while app.state.registry.admitted != 2:
                                await asyncio.sleep(0.01)
                        pending.cancel()
                        with pytest.raises(asyncio.CancelledError):
                            await pending
                        async with asyncio.timeout(2):
                            while app.state.registry.admitted != 1:
                                await asyncio.sleep(0.01)
                        assert app.state.request_stats.outcomes["cancelled"] == 1
                        assert app.state.request_stats.attempts == 1
                    finally:
                        pending.cancel()
                        await asyncio.gather(pending, return_exceptions=True)
                        release.set()
                    assert events((await first.aread()).decode())[-1] == "[DONE]"
        assert app.state.registry.admitted == 0
        assert app.state.request_stats.outcomes == {"cancelled": 1, "completed": 1}


@pytest.mark.anyio
async def test_metrics_and_trace_reconstruct_lifecycle_without_request_data(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    exporter = InMemorySpanExporter()
    lines: list[str] = []
    monkeypatch.setattr(LOGGER, "info", lines.append)
    prompt = "synthetic-private-prompt"
    credential = "synthetic-private-key"
    async with serve(mock_app) as upstream:
        async with serve(create_app(upstream, trace_exporter=exporter)) as port:
            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{port}", trust_env=False
            ) as client:
                response = await client.post(
                    CHAT_PATH,
                    json=payload(prompt, stream=True),
                    headers={"Authorization": f"Bearer {credential}"},
                )
                assert response.status_code == 200
                assert events(response.text)[-1] == "[DONE]"
                assert (await client.post(CHAT_PATH, content=b"{")).status_code == 400
                metrics = (await client.get("/metrics")).raise_for_status().text
                spans = exporter.get_finished_spans()
                assert len(spans) == 2
    completed = next(
        span
        for span in spans
        if span.attributes and span.attributes["queuepilot.outcome"] == "completed"
    )
    assert [event.name for event in completed.events] == [
        "request.received",
        "queue.enter",
        "queue.acquired",
        "worker.dispatch",
        "response.first_content",
    ]
    assert all(
        previous.timestamp <= current.timestamp
        for previous, current in zip(completed.events, completed.events[1:])
    )
    assert 'queuepilot_outcomes_total{outcome="completed"} 1.0' in metrics
    assert 'queuepilot_outcomes_total{outcome="rejected"} 1.0' in metrics
    assert "queuepilot_requests_total 2.0" in metrics
    assert "queuepilot_attempts_total 1.0" in metrics
    assert "queuepilot_admitted_requests 0.0" in metrics
    observation = metrics + "".join(span.to_json() for span in spans) + "".join(lines)
    assert prompt not in observation and credential not in observation
    assert len(lines) == 2
    assert {json.loads(line)["outcome"] for line in lines} == {"completed", "rejected"}


def metadata_test_config(port: int) -> RoutingConfig:
    return RoutingConfig(
        workers=(
            WorkerConfig(id="one", endpoint=f"http://127.0.0.1:{port}", model=MODEL),
        ),
        access=AccessConfig(
            admin_sha256=hashlib.sha256(b"metadata-admin-fixture").hexdigest(),
            profiles=(SLOProfile(id="demo", deadline_seconds=10),),
            tenants=(
                TenantConfig(
                    id="demo",
                    key_sha256=hashlib.sha256(b"metadata-tenant-fixture").hexdigest(),
                    max_requests=2,
                    profiles=("demo",),
                ),
            ),
        ),
    )


METADATA_ADMIN = {"Authorization": "Bearer metadata-admin-fixture"}
METADATA_TENANT = {"Authorization": "Bearer metadata-tenant-fixture"}


@pytest.mark.anyio
async def test_postgres_unavailable_preserves_loaded_config_and_inference() -> None:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        unavailable = (
            f"postgresql://queuepilot@127.0.0.1:{listener.getsockname()[1]}/queuepilot"
        )
        async with serve(mock_app) as upstream:
            async with serve(
                create_app(
                    routing=metadata_test_config(upstream), database_url=unavailable
                )
            ) as port:
                async with httpx.AsyncClient(
                    base_url=f"http://127.0.0.1:{port}", trust_env=False
                ) as client:
                    response = await client.get(
                        "/api/v1/admin/experiments", headers=METADATA_ADMIN
                    )
                    assert response.status_code == 503
                    assert response.json()["error"]["code"] == "metadata_unavailable"
                    assert (await client.get("/health/ready")).status_code == 200
                    assert (
                        await client.post(
                            CHAT_PATH, json=payload(), headers=METADATA_TENANT
                        )
                    ).status_code == 200
        with pytest.raises(MetadataError, match="metadata is unavailable"):
            await load_stored_configuration(unavailable, "no-working-configuration")


@pytest.mark.anyio
async def test_postgres_migrations_and_experiment_roundtrip() -> None:
    url = os.getenv("QUEUEPILOT_TEST_DATABASE_URL")
    if url is None:
        pytest.skip(
            "Set QUEUEPILOT_TEST_DATABASE_URL to a fresh PostgreSQL database or run the PostgreSQL CI job"
        )

    await migrate(url, through=1)
    old_run = uuid4()
    connection = await asyncpg.connect(url)
    try:
        await connection.execute(
            "INSERT INTO experiment_runs (id, manifest) VALUES ($1, $2::jsonb)",
            old_run,
            '{"schema_version": 1}',
        )
    finally:
        await connection.close()
    await asyncio.gather(migrate(url), migrate(url))

    async with serve(mock_app) as upstream:
        app_config = metadata_test_config(upstream)
        async with serve(create_app(routing=app_config, database_url=url)) as port:
            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{port}", trust_env=False
            ) as client:
                runs = "/api/v1/admin/experiments"
                snapshots = "/api/v1/admin/configurations/initial"
                assert (
                    await client.get(runs, headers=METADATA_TENANT)
                ).status_code == 403
                old = (
                    (await client.get(f"{runs}/{old_run}", headers=METADATA_ADMIN))
                    .raise_for_status()
                    .json()
                )
                assert (
                    old["manifest"] == {"schema_version": 1}
                    and old["status"] == "queued"
                )

                saved = await client.put(
                    snapshots,
                    headers=METADATA_ADMIN,
                    json=app_config.model_dump(mode="json"),
                )
                assert saved.status_code == 200
                public_config = (
                    (await client.get(snapshots, headers=METADATA_ADMIN))
                    .raise_for_status()
                    .json()
                )
                assert "access" not in public_config["config"]
                loaded = await load_stored_configuration(url, "initial")
                assert loaded == app_config

                run_id = uuid4()
                endpoint = f"{runs}/{run_id}"
                manifest = {"manifest": {"seed": 41, "mode": "simulation"}}
                created = await asyncio.gather(
                    *(
                        client.put(endpoint, headers=METADATA_ADMIN, json=manifest)
                        for _ in range(2)
                    )
                )
                assert all(
                    reply.raise_for_status().json()["manifest"] == manifest["manifest"]
                    for reply in created
                )
                status = await client.put(
                    endpoint, headers=METADATA_ADMIN, json={"manifest": {"seed": 42}}
                )
                assert status.status_code == 409
                assert (
                    await client.patch(
                        endpoint,
                        headers=METADATA_ADMIN,
                        json={"status": "completed", "summary": {}},
                    )
                ).status_code == 409
                assert (
                    await client.patch(
                        endpoint, headers=METADATA_ADMIN, json={"status": "running"}
                    )
                ).status_code == 200
                terminal = {
                    "status": "completed",
                    "summary": {"offered": 3, "completed": 3},
                }
                assert (
                    await client.patch(endpoint, headers=METADATA_ADMIN, json=terminal)
                ).status_code == 200
                again = (
                    (
                        await client.patch(
                            endpoint, headers=METADATA_ADMIN, json=terminal
                        )
                    )
                    .raise_for_status()
                    .json()
                )
                assert again["summary"] == terminal["summary"]
                assert (
                    await client.patch(
                        endpoint, headers=METADATA_ADMIN, json={"status": "failed"}
                    )
                ).status_code == 409
                first = (
                    (
                        await client.get(
                            runs, headers=METADATA_ADMIN, params={"limit": 1}
                        )
                    )
                    .raise_for_status()
                    .json()
                )
                second = (
                    (
                        await client.get(
                            runs,
                            headers=METADATA_ADMIN,
                            params={"limit": 1, "after": first["next_after"]},
                        )
                    )
                    .raise_for_status()
                    .json()
                )
                assert len(first["runs"]) == len(second["runs"]) == 1
                assert first["runs"][0]["id"] != second["runs"][0]["id"]

        async with serve(create_app(routing=loaded, database_url=url)) as port:
            async with httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{port}", trust_env=False
            ) as client:
                assert (
                    await client.get(endpoint, headers=METADATA_ADMIN)
                ).raise_for_status().json()["summary"] == terminal["summary"]
                assert (
                    await client.post(
                        CHAT_PATH, json=payload(), headers=METADATA_TENANT
                    )
                ).status_code == 200


@pytest.mark.anyio
async def test_live_benchmark_replays_every_offer_over_local_sse() -> None:
    trace = make_trace(17, 4, 50, Workload.STEADY)
    async with serve(mock_app) as mock_port:
        async with serve(create_app(mock_port)) as port:
            records = await replay(trace, port, drain=1, keys={})
    assert [record.arrival for record in records] == trace
    assert all(
        record.status == "completed" and record.attempts == 1 for record in records
    )
    assert all(
        record.client_started is not None and record.first_content is not None
        for record in records
    )
    assert all(record.output == record.arrival.output for record in records)
