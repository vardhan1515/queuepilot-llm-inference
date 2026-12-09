"""Serve the compiled console with a disposable mock worker for browser checks."""

import asyncio
import hashlib
import os
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory

import uvicorn
from check_recovery import start

from queuepilot.admission import AccessConfig, SLOProfile, TenantConfig
from queuepilot.gateway import create_app
from queuepilot.migrate import migrate
from queuepilot.protocol import MODEL
from queuepilot.routing import RoutingConfig, WorkerConfig


def digest(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def main() -> None:
    database_url = os.environ["QUEUEPILOT_TEST_DATABASE_URL"]
    asyncio.run(migrate(database_url))
    config = RoutingConfig(
        workers=(
            WorkerConfig(id="mock", endpoint="http://127.0.0.1:8076", model=MODEL),
        ),
        access=AccessConfig(
            admin_sha256=digest("console-admin-fixture"),
            profiles=(SLOProfile(id="demo", deadline_seconds=10),),
            tenants=(
                TenantConfig(
                    id="demo",
                    key_sha256=digest("console-tenant-fixture"),
                    max_requests=4,
                    profiles=("demo",),
                ),
            ),
        ),
    )
    with (
        TemporaryDirectory(prefix="queuepilot-console-") as results,
        ExitStack() as stack,
    ):
        start(stack, "queuepilot.mock_worker", "--port", "8076")
        app = create_app(
            routing=config,
            database_url=database_url,
            results_dir=Path(results),
            console_dir=Path(__file__).resolve().parents[1] / "console" / "dist",
        )
        uvicorn.run(app, host="127.0.0.1", port=8077, timeout_graceful_shutdown=5)


if __name__ == "__main__":
    main()
