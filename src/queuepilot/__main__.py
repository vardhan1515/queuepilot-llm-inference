import argparse
import asyncio
import os
import sys
import tomllib
from pathlib import Path

import uvicorn

from queuepilot.gateway import create_app
from queuepilot.metadata import MetadataError, load_stored_configuration
from queuepilot.routing import RoutingConfig, RoutingPolicy


def main() -> None:
    if sys.argv[1:2] == ["cpu-bench"]:
        from queuepilot.cpu_benchmark import main as cpu_bench

        cpu_bench(sys.argv[2:])
        return
    if sys.argv[1:2] == ["demo"]:
        from queuepilot.demo import main as demo

        demo(sys.argv[2:])
        return
    if sys.argv[1:2] == ["replay-scenario"]:
        from queuepilot.scenario import main as replay_scenario

        replay_scenario(sys.argv[2:])
        return

    parser = argparse.ArgumentParser(prog="queuepilot")
    parser.epilog = "See 'queuepilot demo --help', 'queuepilot replay-scenario --help', and 'queuepilot cpu-bench --help'."
    parser.add_argument("--port", type=int, default=8000)
    workers = parser.add_mutually_exclusive_group()
    workers.add_argument("--worker-port", type=int)
    workers.add_argument(
        "--stored-config", help="name of a configuration snapshot in PostgreSQL"
    )
    workers.add_argument(
        "--config", type=Path, help="path to a TOML worker configuration"
    )
    parser.add_argument("--policy", type=RoutingPolicy, choices=list(RoutingPolicy))
    parser.add_argument(
        "--otlp-http-endpoint", help="optional OTLP HTTP trace endpoint"
    )
    parser.add_argument(
        "--console-dir", type=Path, help="directory containing the built console"
    )
    parser.add_argument("--results-dir", type=Path, default=Path("benchmarks/runs"))
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error("port must be between 1 and 65535")
    if args.console_dir is not None and not (args.console_dir / "index.html").is_file():
        parser.error("the console directory must contain a built index.html")
    database_url = os.getenv("QUEUEPILOT_DATABASE_URL")
    try:
        if args.stored_config is not None:
            config = asyncio.run(
                load_stored_configuration(database_url, args.stored_config)
            )
        elif args.config is None:
            config = RoutingConfig.single_worker(
                args.worker_port if args.worker_port is not None else 8001
            )
        else:
            with args.config.open("rb") as file:
                config = RoutingConfig.model_validate(tomllib.load(file))
    except (MetadataError, OSError, ValueError) as exc:
        parser.error(str(exc))
    if args.policy is not None:
        config = config.model_copy(update={"policy": args.policy})
    uvicorn.run(
        create_app(
            routing=config,
            trace_endpoint=args.otlp_http_endpoint,
            database_url=database_url,
            console_dir=args.console_dir,
            results_dir=args.results_dir,
        ),
        host="127.0.0.1",
        port=args.port,
        timeout_graceful_shutdown=5,
    )


if __name__ == "__main__":
    main()
