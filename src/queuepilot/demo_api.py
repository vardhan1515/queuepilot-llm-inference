"""Demo-only session, decision history, and bounded comparison endpoints."""

import secrets
import time
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Literal, cast

from anyio import CapacityLimiter, WouldBlock, to_thread
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from starlette.datastructures import Headers
from starlette.responses import PlainTextResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from queuepilot.reliability import CircuitBreaker, Outcome
from queuepilot.routing import WorkerRegistry
from queuepilot.scenario import Preset, compare_preset

TRACE_COUNT = 64
TRACE_TTL = 120
EVENT_COUNT = 24
FailurePreset = Literal["retry", "interrupt"]
FAILURE_MODELS: dict[FailurePreset, str] = {
    "retry": "queuepilot-demo-retry",
    "interrupt": "queuepilot-demo-interrupt",
}


class DemoOriginMiddleware:
    def __init__(self, app: ASGIApp, origin: str) -> None:
        self.app = app
        self.origin = origin

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and scope["method"] not in {"GET", "HEAD"}:
            headers = Headers(scope=scope)
            origins = headers.getlist("origin")
            if headers.get("sec-fetch-site") == "cross-site" or (
                origins and origins != [self.origin]
            ):
                response = PlainTextResponse(
                    "Use the demo from its localhost origin", 403
                )
                await response(scope, receive, send)
                return
        await self.app(scope, receive, send)


@dataclass(slots=True)
class DecisionEvent:
    name: str
    elapsed_ms: float
    worker: str | None
    reason: str | None


@dataclass(slots=True)
class Entry:
    policy: str
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    started: float = field(default_factory=time.perf_counter)
    events: list[DecisionEvent] = field(default_factory=list)
    outcome: Outcome | None = None
    attempts: int = 0

    def record(
        self, name: str, *, worker: str | None = None, reason: str | None = None
    ) -> None:
        if name == "worker.dispatch":
            self.attempts += 1
        if len(self.events) < EVENT_COUNT:
            self.events.append(
                DecisionEvent(
                    name,
                    round(1000 * (time.perf_counter() - self.started), 2),
                    worker,
                    reason,
                )
            )

    def end(self, outcome: Outcome) -> None:
        self.outcome = outcome
        self.record("request.finished", reason=outcome.value)


class Inspector:
    def __init__(self, policy: str) -> None:
        self.policy = policy
        self.recent: dict[str, Entry] = {}

    def expire(self) -> None:
        cutoff = time.perf_counter() - TRACE_TTL
        while self.recent:
            oldest = next(iter(self.recent.values()))
            if oldest.started >= cutoff:
                break
            del self.recent[oldest.id]

    def begin(self) -> Entry:
        self.expire()
        if len(self.recent) >= TRACE_COUNT:
            del self.recent[next(iter(self.recent))]
        entry = Entry(self.policy)
        entry.record("request.received")
        self.recent[entry.id] = entry
        return entry


def add_demo_routes(
    app: FastAPI, origin: str, assets: Path, inspector: Inspector
) -> None:
    session = secrets.token_urlsafe(32)
    cookie = f"queuepilot_demo_{origin.rsplit(':', 1)[1]}"
    limiter = CapacityLimiter(1)

    async def require_session(request: Request) -> None:
        if not secrets.compare_digest(
            request.cookies.get(cookie, "").encode(), session.encode()
        ):
            raise HTTPException(
                403, "Open the QueuePilot demo to start a local session"
            )
        if request.headers.get("sec-fetch-site") == "cross-site" or (
            request.method != "GET" and request.headers.getlist("origin") != [origin]
        ):
            raise HTTPException(403, "Use the demo from its localhost origin")

    @app.get("/demo/", include_in_schema=False)
    async def index() -> FileResponse:
        response = FileResponse(
            assets / "index.html", headers={"Cache-Control": "no-store"}
        )
        response.set_cookie(
            cookie, session, httponly=True, samesite="strict", path="/demo/"
        )
        return response

    @app.get(
        "/demo/api/requests",
        dependencies=[Depends(require_session)],
        include_in_schema=False,
    )
    async def recent() -> list[dict[str, Any]]:
        inspector.expire()
        return [
            {"id": entry.id, "outcome": entry.outcome, "attempts": entry.attempts}
            for entry in reversed(inspector.recent.values())
        ]

    @app.get(
        "/demo/api/requests/{trace_id}",
        dependencies=[Depends(require_session)],
        include_in_schema=False,
    )
    async def inspect(trace_id: str) -> dict[str, Any]:
        inspector.expire()
        if (entry := inspector.recent.get(trace_id)) is None:
            raise HTTPException(404, "Request trace is unavailable or expired")
        row = asdict(entry)
        del row["started"]
        return row

    @app.post(
        "/demo/api/prepare/{preset}",
        dependencies=[Depends(require_session)],
        include_in_schema=False,
    )
    async def prepare(preset: FailurePreset, request: Request) -> dict[str, str]:
        registry = cast(WorkerRegistry, request.app.state.registry)
        model = FAILURE_MODELS[preset]
        workers = [
            worker for worker in registry.workers if worker.config.model == model
        ]
        if any(worker.inflight for worker in workers):
            raise HTTPException(409, "Wait for the current failure scenario to finish")
        for worker in workers:
            worker.circuit = CircuitBreaker(
                registry.config.breaker_failures, registry.config.breaker_cooldown
            )
        return {"model": model}

    @app.post(
        "/demo/api/compare/{preset}",
        dependencies=[Depends(require_session)],
        include_in_schema=False,
    )
    async def compare(preset: Preset) -> dict[str, Any]:
        try:
            limiter.acquire_nowait()
        except WouldBlock as exc:
            raise HTTPException(409, "A simulation is already running") from exc
        try:
            return await to_thread.run_sync(compare_preset, preset)
        finally:
            limiter.release()

    app.mount("/demo", StaticFiles(directory=assets, html=True), name="demo")
