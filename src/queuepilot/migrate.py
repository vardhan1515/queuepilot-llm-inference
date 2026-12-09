import asyncio
import hashlib
import os
from importlib.resources import files

import asyncpg

LOCK_ID = int.from_bytes(b"QueueP", "big")


async def migrate(database_url: str, *, through: int | None = None) -> None:
    connection = await asyncpg.connect(database_url, timeout=3, command_timeout=20)
    try:
        async with connection.transaction():
            await connection.execute(
                "SELECT pg_advisory_xact_lock($1::bigint)", LOCK_ID
            )
            await connection.execute("""
                CREATE TABLE IF NOT EXISTS queuepilot_migrations (
                    version integer PRIMARY KEY,
                    digest text NOT NULL
                )
            """)
            stored = {
                row["version"]: row["digest"]
                for row in await connection.fetch(
                    "SELECT version, digest FROM queuepilot_migrations"
                )
            }
            scripts = sorted(
                (
                    resource
                    for resource in files("queuepilot").joinpath("migrations").iterdir()
                    if resource.name.endswith(".sql")
                ),
                key=lambda resource: resource.name,
            )
            versions = {int(script.name.split("_", 1)[0]) for script in scripts}
            if stored.keys() - versions:
                raise RuntimeError(
                    "The database has migrations newer than this QueuePilot package"
                )
            for script in scripts:
                version = int(script.name.split("_", 1)[0])
                sql = script.read_bytes().replace(b"\r\n", b"\n")
                checksum = hashlib.sha256(sql).hexdigest()
                if version in stored:
                    if stored[version] != checksum:
                        raise RuntimeError(
                            f"Applied migration {version} differs from the packaged SQL"
                        )
                elif through is None or version <= through:
                    await connection.execute(sql.decode("utf-8"))
                    await connection.execute(
                        "INSERT INTO queuepilot_migrations (version, digest) VALUES ($1, $2)",
                        version,
                        checksum,
                    )
    finally:
        await connection.close()


def main() -> None:
    database_url = os.getenv("QUEUEPILOT_DATABASE_URL")
    if not database_url:
        raise SystemExit("Set QUEUEPILOT_DATABASE_URL before running migrations")
    try:
        asyncio.run(migrate(database_url))
    except (asyncpg.PostgresError, OSError, TimeoutError, ValueError):
        raise SystemExit(
            "Migration failed. Check PostgreSQL connectivity and permissions."
        ) from None
    print("QueuePilot migrations are current.")


if __name__ == "__main__":
    main()
