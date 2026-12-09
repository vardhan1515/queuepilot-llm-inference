import asyncio
from pathlib import Path as FilePath
from typing import Annotated, Any, Literal, Self, cast
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends, FastAPI, Path, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator

from queuepilot.admission import AccessConfig, AccessError, require_admin
from queuepilot.benchmark import (
    DRAIN,
    PROFILE_BY_NAME,
    routing,
    run_manifest,
    runtime,
    simulation_manifest,
    simulation_run,
    write_json,
    write_records,
)
from queuepilot.dispatch import error_response
from queuepilot.metadata import MetadataError, MetadataStore
from queuepilot.routing import RoutingConfig
from queuepilot.simulation import Workload, make_trace

SnapshotName = Annotated[str, Path(pattern=r"^[A-Za-z0-9._-]{1,64}$")]


class CreateRun(BaseModel):
    model_config = ConfigDict(extra="forbid")
    manifest: dict[str, JsonValue] = Field(min_length=1)


class UpdateRun(BaseModel):
    model_config = ConfigDict(extra="forbid")
    status: Literal["running", "completed", "failed"]
    summary: dict[str, JsonValue] | None = None

    @model_validator(mode="after")
    def validate_summary(self) -> Self:
        if self.status == "completed" and self.summary is None:
            raise ValueError("completed runs require a summary")
        if self.status == "running" and self.summary is not None:
            raise ValueError("running runs cannot have a summary")
        return self


class SimulateRun(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)
    profile: str = "fifo"
    workload: Workload = Workload.BURSTY
    seed: int = Field(default=11, strict=True)
    requests: int = Field(default=96, ge=1, le=512, strict=True)
    rate: float = Field(default=24, gt=0, le=500)


def add_metadata_routes(
    app: FastAPI, access: AccessConfig | None, results_dir: FilePath | None
) -> None:
    router = APIRouter(prefix="/api/v1/admin")
    capacity = asyncio.Semaphore(2)

    @app.exception_handler(MetadataError)
    async def metadata_error(_request: Request, exc: MetadataError) -> JSONResponse:
        return error_response(uuid4().hex, exc.status, exc.code, str(exc))

    def authorized_store(request: Request) -> MetadataStore:
        try:
            require_admin(access, request.headers.getlist("Authorization"))
        except AccessError as exc:
            raise MetadataError(exc.status, exc.code, str(exc)) from exc
        store = cast(MetadataStore | None, request.app.state.metadata)
        if store is None:
            raise MetadataError(
                503, "metadata_unavailable", "PostgreSQL metadata is unavailable"
            )
        return store

    @router.put("/configurations/{name}")
    async def save_config(
        name: SnapshotName,
        config: RoutingConfig,
        store: MetadataStore = Depends(authorized_store),
    ) -> dict[str, str]:
        await store.save_config(name, config)
        return {"name": name}

    @router.get("/configurations/{name}")
    async def get_config(
        name: SnapshotName, store: MetadataStore = Depends(authorized_store)
    ) -> dict[str, Any]:
        config = await store.load_config(name)
        return {
            "name": name,
            "config": config.model_dump(mode="json", exclude={"access"}),
        }

    @router.put("/experiments/{run_id}")
    async def create_run(
        run_id: UUID, body: CreateRun, store: MetadataStore = Depends(authorized_store)
    ) -> dict[str, Any]:
        return await store.create_run(run_id, body.manifest)

    @router.get("/experiments/{run_id}")
    async def get_run(
        run_id: UUID, store: MetadataStore = Depends(authorized_store)
    ) -> dict[str, Any]:
        return await store.get_run(run_id)

    @router.patch("/experiments/{run_id}")
    async def change_run(
        run_id: UUID, body: UpdateRun, store: MetadataStore = Depends(authorized_store)
    ) -> dict[str, Any]:
        return await store.update_run(run_id, body.status, body.summary)

    @router.post("/experiments/{run_id}/simulate")
    async def simulate_run(
        run_id: UUID,
        body: SimulateRun,
        store: MetadataStore = Depends(authorized_store),
    ) -> dict[str, Any]:
        profile = PROFILE_BY_NAME.get(body.profile)
        if profile is None:
            raise MetadataError(400, "unknown_policy", "Unknown simulation policy")
        if capacity.locked():
            raise MetadataError(
                429, "simulation_capacity", "Both local simulation slots are in use"
            )
        async with capacity:
            trace = make_trace(body.seed, body.requests, body.rate, body.workload)
            base = run_manifest(
                trace,
                body.seed,
                body.rate,
                body.workload,
                0,
                DRAIN,
                await asyncio.to_thread(runtime),
            )
            base["run_id"] = str(run_id)
            manifest = simulation_manifest(
                profile, trace, base, routing(profile, trace, DRAIN)
            )
            run = await store.create_run(run_id, manifest)
            if run["status"] != "queued" or not await store.claim_run(run_id):
                return await store.get_run(run_id)

            def execute() -> dict[str, JsonValue]:
                records, complete, summary = asyncio.run(
                    simulation_run(profile, trace, base)
                )
                if results_dir is not None:
                    folder = results_dir / str(run_id)
                    folder.mkdir(parents=True, exist_ok=False)
                    write_json(folder / "manifest.json", complete)
                    write_json(folder / "summary.json", summary)
                    write_records(folder / "events.jsonl", records)
                return summary

            try:
                summary = await asyncio.to_thread(execute)
            except (OSError, ValueError, RuntimeError, AssertionError) as exc:
                await store.update_run(run_id, "failed", None)
                raise MetadataError(
                    500, "simulation_failed", "The local simulation could not complete"
                ) from exc
            return await store.update_run(run_id, "completed", summary)

    @router.get("/experiments")
    async def list_runs(
        after: UUID | None = None,
        limit: Annotated[int, Query(ge=1, le=100)] = 20,
        store: MetadataStore = Depends(authorized_store),
    ) -> dict[str, Any]:
        return await store.list_runs(after, limit)

    app.include_router(router)
