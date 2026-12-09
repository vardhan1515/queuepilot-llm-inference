import asyncio
import json
import socket
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path

import httpx
import pytest
import uvicorn
from fastapi import FastAPI
from pydantic import ValidationError

from queuepilot.demo import WorkerServer, bind_socket, serve_workers
from queuepilot.demo_api import EVENT_COUNT, TRACE_COUNT, TRACE_TTL, Inspector
from queuepilot.gateway import create_app
from queuepilot.mock_worker import create_mock_app
from queuepilot.scenario import MAX_FILE_BYTES, compare_preset, load_scenario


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


def test_inspector_bounded_history_and_event_count() -> None:
    inspector = Inspector("fifo")
    expired = inspector.begin()
    expired.started -= TRACE_TTL + 1
    inspector.expire()
    assert not inspector.recent
    for _ in range(TRACE_COUNT + 3):
        entry = inspector.begin()
        for _ in range(EVENT_COUNT + 3):
            entry.record("test")
        assert len(entry.events) == EVENT_COUNT
    assert len(inspector.recent) == TRACE_COUNT


def test_scenario_validates_file_and_trace_digest(tmp_path: Path) -> None:
    path = tmp_path / "input.json"
    scenario = compare_preset("burst")["scenario"]
    path.write_text(json.dumps(scenario), encoding="utf-8")
    assert load_scenario(path).workload_sha256 == scenario["workload_sha256"]
    for patch, message in (
        ({"schema_version": 999}, "schema_version"),
        ({"workload_sha256": "0" * 64}, "checksum"),
        ({"worker_profile": "http://127.0.0.1:12345"}, "worker_profile"),
    ):
        path.write_text(json.dumps({**scenario, **patch}), encoding="utf-8")
        with pytest.raises(ValidationError, match=message):
            load_scenario(path)
    path.write_bytes(b" " * (MAX_FILE_BYTES + 1))
    with pytest.raises(ValueError, match="bytes"):
        load_scenario(path)


@pytest.mark.anyio
async def test_normal_gateway_has_no_demo_routes() -> None:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=create_app()), base_url="http://local"
    ) as client:
        assert (await client.get("/demo/")).status_code == 404
        assert (await client.get("/demo/api/requests")).status_code == 404
