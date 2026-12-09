import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID

import asyncpg
from pydantic import JsonValue

from queuepilot.routing import RoutingConfig


class MetadataError(Exception):
    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.code = code


def encode(value: JsonValue) -> str:
    try:
        return json.dumps(value, allow_nan=False)
    except ValueError as exc:
        raise MetadataError(
            400, "invalid_metadata", "Metadata must contain finite JSON values"
        ) from exc


def run_view(row: asyncpg.Record) -> dict[str, Any]:
    return {
        "id": row["id"],
        "manifest": json.loads(row["manifest"]),
        "status": row["status"],
        "summary": json.loads(row["summary"]) if row["summary"] is not None else None,
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


class MetadataStore:
    def __init__(self, pool: asyncpg.Pool) -> None:
        self.pool = pool

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[asyncpg.Connection]:
        try:
            async with self.pool.acquire(timeout=2) as connection:
                yield connection
        except (asyncpg.PostgresError, OSError, TimeoutError, ValueError) as exc:
            raise MetadataError(
                503, "metadata_unavailable", "PostgreSQL metadata is unavailable"
            ) from exc

    async def save_config(self, name: str, config: RoutingConfig) -> None:
        value = config.model_dump_json()
        async with self.connection() as connection, connection.transaction():
            await connection.execute(
                "INSERT INTO routing_snapshots (name, config) VALUES ($1, $2::jsonb) ON CONFLICT DO NOTHING",
                name,
                value,
            )
            same = await connection.fetchval(
                "SELECT config = $2::jsonb FROM routing_snapshots WHERE name = $1",
                name,
                value,
            )
            if not same:
                raise MetadataError(
                    409,
                    "config_exists",
                    "Use a new name for a different configuration snapshot",
                )

    async def load_config(self, name: str) -> RoutingConfig:
        async with self.connection() as connection:
            result = await connection.fetchval(
                "SELECT config FROM routing_snapshots WHERE name = $1", name
            )
        if result is None:
            raise MetadataError(
                404, "config_missing", "Configuration snapshot not found"
            )
        return RoutingConfig.model_validate_json(result)

    async def create_run(
        self, run_id: UUID, manifest: dict[str, JsonValue]
    ) -> dict[str, Any]:
        value = encode(manifest)
        async with self.connection() as connection, connection.transaction():
            await connection.execute(
                "INSERT INTO experiment_runs (id, manifest) VALUES ($1, $2::jsonb) ON CONFLICT DO NOTHING",
                run_id,
                value,
            )
            row = await connection.fetchrow(
                "SELECT *, manifest = $2::jsonb AS same FROM experiment_runs WHERE id = $1",
                run_id,
                value,
            )
            assert row is not None
            if not row["same"]:
                raise MetadataError(
                    409,
                    "experiment_exists",
                    "The run ID already has a different manifest",
                )
        return run_view(row)

    async def get_run(self, run_id: UUID) -> dict[str, Any]:
        async with self.connection() as connection:
            row = await connection.fetchrow(
                "SELECT * FROM experiment_runs WHERE id = $1", run_id
            )
        if row is None:
            raise MetadataError(404, "experiment_missing", "Experiment not found")
        return run_view(row)

    async def claim_run(self, run_id: UUID) -> bool:
        async with self.connection() as connection:
            changed = await connection.fetchval(
                """
                UPDATE experiment_runs SET status = 'running', updated_at = clock_timestamp()
                WHERE id = $1 AND status = 'queued' RETURNING true
            """,
                run_id,
            )
        return changed is True

    async def update_run(
        self, run_id: UUID, status: str, summary: dict[str, JsonValue] | None
    ) -> dict[str, Any]:
        value = encode(summary) if summary is not None else None
        async with self.connection() as connection, connection.transaction():
            row = await connection.fetchrow(
                """
                UPDATE experiment_runs
                SET status = $2, summary = $3::jsonb, updated_at = clock_timestamp()
                WHERE id = $1 AND (
                    (status = 'queued' AND $2 IN ('running', 'failed'))
                    OR (status = 'running' AND $2 IN ('completed', 'failed'))
                )
                RETURNING *
            """,
                run_id,
                status,
                value,
            )
            if row is None:
                row = await connection.fetchrow(
                    "SELECT *, summary IS NOT DISTINCT FROM $2::jsonb AS same FROM experiment_runs WHERE id = $1",
                    run_id,
                    value,
                )
                if row is None:
                    raise MetadataError(
                        404, "experiment_missing", "Experiment not found"
                    )
                if row["status"] != status or not row["same"]:
                    raise MetadataError(
                        409,
                        "invalid_transition",
                        "Experiment status or result conflicts with stored state",
                    )
        return run_view(row)

    async def list_runs(self, after: UUID | None, limit: int) -> dict[str, Any]:
        async with self.connection() as connection:
            rows = await connection.fetch(
                """
                SELECT * FROM experiment_runs WHERE ($1::uuid IS NULL OR id > $1)
                ORDER BY id LIMIT $2
            """,
                after,
                limit + 1,
            )
        page = rows[:limit]
        return {
            "runs": [run_view(row) for row in page],
            "next_after": page[-1]["id"] if len(rows) > limit else None,
        }


@asynccontextmanager
async def metadata_store(
    database_url: str | None,
) -> AsyncIterator[MetadataStore | None]:
    if database_url is None:
        yield None
        return
    # A zero-minimum pool defers PostgreSQL I/O until an admin metadata operation.
    async with asyncpg.create_pool(
        database_url, min_size=0, max_size=4, timeout=2, command_timeout=3
    ) as pool:
        yield MetadataStore(pool)


async def load_stored_configuration(
    database_url: str | None, name: str
) -> RoutingConfig:
    async with metadata_store(database_url) as store:
        if store is None:
            raise MetadataError(
                503,
                "metadata_unavailable",
                "Set QUEUEPILOT_DATABASE_URL to load a stored configuration",
            )
        return await store.load_config(name)
