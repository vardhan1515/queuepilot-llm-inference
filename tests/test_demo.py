import asyncio
import socket
from contextlib import AsyncExitStack, asynccontextmanager

import pytest
import uvicorn
from fastapi import FastAPI

from queuepilot.demo import WorkerServer, bind_socket, serve_workers
from queuepilot.mock_worker import create_mock_app


@pytest.mark.anyio
async def test_partial_demo_startup_closes_listeners() -> None:
    healthy = WorkerServer(uvicorn.Config(create_mock_app(), log_level="error"))

    @asynccontextmanager
    async def failed_startup(app: FastAPI):
        await asyncio.sleep(0.02)
        raise RuntimeError("synthetic startup failure")
        yield

    failed = WorkerServer(
        uvicorn.Config(FastAPI(lifespan=failed_startup), log_level="critical")
    )
    async with AsyncExitStack() as stack:
        listeners = [stack.enter_context(bind_socket(0)) for _ in range(2)]
        ports = [listener.getsockname()[1] for listener in listeners]
        with pytest.raises(RuntimeError, match="worker stopped during startup"):
            async with serve_workers(
                list(zip((healthy, failed), listeners, strict=True))
            ):
                pytest.fail("Demo advertised readiness after a worker failed")
    for port in ports:
        with socket.socket() as probe:
            assert probe.connect_ex(("127.0.0.1", port)) != 0
