"""Start the authenticated gateway inside the localhost Compose stack."""

import asyncio
import hashlib
import os
import tomllib
from pathlib import Path

import uvicorn

from queuepilot.admission import AccessConfig, SLOProfile, TenantConfig
from queuepilot.gateway import create_app
from queuepilot.migrate import migrate
from queuepilot.routing import RoutingConfig


def environment_digest(name: str) -> str:
    return hashlib.sha256(os.environ[name].encode()).hexdigest()


def main() -> None:
    with Path("examples/three-workers.toml").open("rb") as file:
        config = tomllib.load(file)
    access = AccessConfig(
        admin_sha256=environment_digest("QUEUEPILOT_ADMIN_KEY"),
        profiles=(
            SLOProfile(id="interactive", deadline_seconds=4),
            SLOProfile(id="batch", deadline_seconds=12, background=True),
        ),
        tenants=(
            TenantConfig(
                id="interactive",
                key_sha256=environment_digest("QUEUEPILOT_INTERACTIVE_KEY"),
                weight=2,
                max_requests=3,
                profiles=("interactive",),
            ),
            TenantConfig(
                id="batch",
                key_sha256=environment_digest("QUEUEPILOT_BATCH_KEY"),
                max_requests=2,
                profiles=("batch", "interactive"),
            ),
        ),
    )
    routing = RoutingConfig.model_validate(
        {
            **config,
            "queue_policy": "slack-fair",
            "overload": "shed-background",
            "max_admitted": 5,
            "max_work": 512,
            "access": access,
        }
    )
    database = os.environ["QUEUEPILOT_DATABASE_URL"]
    asyncio.run(migrate(database))
    app = create_app(
        routing=routing,
        database_url=database,
        trace_endpoint=os.getenv("QUEUEPILOT_TRACE_ENDPOINT"),
        console_dir=Path("console/dist"),
        results_dir=Path("/results"),
    )
    uvicorn.run(app, host="0.0.0.0", port=8000, timeout_graceful_shutdown=5)


if __name__ == "__main__":
    main()
