from typing import Annotated, Any, Literal, Self, cast
from uuid import UUID, uuid4

from fastapi import APIRouter, Depends, FastAPI, Path, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field, JsonValue, model_validator

from queuepilot.admission import AccessConfig, AccessError, require_admin
from queuepilot.dispatch import error_response
from queuepilot.metadata import MetadataError, MetadataStore
from queuepilot.routing import RoutingConfig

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


def add_metadata_routes(app: FastAPI, access: AccessConfig | None) -> None:
    router = APIRouter(prefix="/api/v1/admin")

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

    @router.get("/experiments")
    async def list_runs(
        after: UUID | None = None,
        limit: Annotated[int, Query(ge=1, le=100)] = 20,
        store: MetadataStore = Depends(authorized_store),
    ) -> dict[str, Any]:
        return await store.list_runs(after, limit)

    app.include_router(router)
