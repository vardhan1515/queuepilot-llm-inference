"""Foreground, localhost-only launcher for the packaged QueuePilot demo."""

import argparse
import asyncio
import socket
import sys
import webbrowser
from collections.abc import AsyncIterator, Iterator
from contextlib import ExitStack, asynccontextmanager, contextmanager
from pathlib import Path

import uvicorn
from fastapi import FastAPI
from starlette.middleware.trustedhost import TrustedHostMiddleware

from queuepilot.demo_api import (
    FAILURE_MODELS,
    DemoOriginMiddleware,
    Inspector,
    add_demo_routes,
)
from queuepilot.gateway import create_app
from queuepilot.mock_worker import MockFault, create_mock_app
from queuepilot.protocol import MODEL
from queuepilot.routing import RoutingConfig, WorkerConfig

HOST = "127.0.0.1"
STARTUP_TIMEOUT = 8.0
SHUTDOWN_TIMEOUT = 3
ASSETS = Path(__file__).with_name("demo_assets")


def bind_socket(port: int) -> socket.socket:
    listener = socket.socket()
    try:
        if sys.platform == "win32":
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        else:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((HOST, port))
        return listener
    except OSError:
        listener.close()
        raise


class WorkerServer(uvicorn.Server):
    @contextmanager
    def capture_signals(self) -> Iterator[None]:
        # Only the foreground gateway owns OS signal handling.
        yield

    async def serve(self, sockets: list[socket.socket] | None = None) -> None:
        try:
            await super().serve(sockets=sockets)
        except SystemExit as exc:
            raise RuntimeError("A mock worker failed to start") from exc


@asynccontextmanager
async def serve_workers(
    workers: list[tuple[WorkerServer, socket.socket]],
) -> AsyncIterator[None]:
    tasks = [
        asyncio.create_task(server.serve(sockets=[sock])) for server, sock in workers
    ]
    try:
        async with asyncio.timeout(STARTUP_TIMEOUT):
            while not all(server.started for server, _ in workers):
                if any(task.done() for task in tasks):
                    raise RuntimeError("A demo worker stopped during startup")
                await asyncio.sleep(0.01)
        yield
    finally:
        for server, _ in workers:
            server.should_exit = True
        _, pending = await asyncio.wait(tasks, timeout=SHUTDOWN_TIMEOUT + 1)
        for task in pending:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


class DemoServer(uvicorn.Server):
    def __init__(self, app: FastAPI, url: str, open_browser: bool) -> None:
        super().__init__(
            uvicorn.Config(app, timeout_graceful_shutdown=SHUTDOWN_TIMEOUT)
        )
        self.url = url
        self.open_browser = open_browser

    async def startup(self, sockets: list[socket.socket] | None = None) -> None:
        await super().startup(sockets=sockets)
        if self.started and not self.should_exit:
            print(f"QueuePilot demo ready: {self.url} (Ctrl+C to stop)", flush=True)
            if self.open_browser:
                try:
                    opened = await asyncio.to_thread(webbrowser.open, self.url)
                except (OSError, webbrowser.Error):
                    opened = False
                if not opened:
                    print(f"Open {self.url} in your browser.", flush=True)


def run(port: int, open_browser: bool) -> None:
    if not (ASSETS / "index.html").is_file():
        raise RuntimeError("Demo assets are missing. Reinstall the QueuePilot wheel.")
    with ExitStack() as stack:
        try:
            gateway_socket = stack.enter_context(bind_socket(port))
        except OSError as exc:
            raise RuntimeError(f"Cannot bind demo port {port}: {exc}") from exc
        workers = []
        configs = []
        specs = (
            ("mock-1", MODEL, MockFault.NONE),
            ("mock-2", MODEL, MockFault.NONE),
            ("overload", FAILURE_MODELS["retry"], MockFault.OVERLOAD),
            ("retry-alternate", FAILURE_MODELS["retry"], MockFault.NONE),
            ("interrupted", FAILURE_MODELS["interrupt"], MockFault.TRUNCATED_STREAM),
            ("interrupt-alternate", FAILURE_MODELS["interrupt"], MockFault.NONE),
        )
        for worker_id, model, fault in specs:
            worker_socket = stack.enter_context(bind_socket(0))
            worker_port = worker_socket.getsockname()[1]
            mock = create_mock_app(model=model, chunk_delay=0.12, fault=fault)
            config = uvicorn.Config(
                mock, log_level="warning", timeout_graceful_shutdown=SHUTDOWN_TIMEOUT
            )
            workers.append((WorkerServer(config), worker_socket))
            configs.append(
                WorkerConfig(
                    id=worker_id,
                    endpoint=f"http://{HOST}:{worker_port}",
                    model=model,
                    max_concurrency=1,
                    replay_safe_overload=fault == MockFault.OVERLOAD,
                )
            )
        routing = RoutingConfig(workers=tuple(configs), queue_capacity=2)
        inspector = Inspector(routing.queue_policy.value)
        app = create_app(routing=routing, response_timeout=8, inspect=inspector.begin)
        app.add_middleware(TrustedHostMiddleware, allowed_hosts=[HOST])
        origin = f"http://{HOST}:{gateway_socket.getsockname()[1]}"
        app.add_middleware(DemoOriginMiddleware, origin=origin)
        add_demo_routes(app, origin, ASSETS, inspector)
        gateway_lifespan = app.router.lifespan_context

        @asynccontextmanager
        async def lifespan(app: FastAPI) -> AsyncIterator[None]:
            async with serve_workers(workers), gateway_lifespan(app):
                if not all(worker.healthy for worker in app.state.registry.workers):
                    raise RuntimeError("A demo worker failed its readiness check")
                yield

        app.router.lifespan_context = lifespan
        server = DemoServer(app, f"{origin}/demo/", open_browser)
        server.run(sockets=[gateway_socket])
        if not server.started:
            raise RuntimeError("The demo did not start. Check the error above.")


def main(argv: list[str]) -> None:
    parser = argparse.ArgumentParser(prog="queuepilot demo")
    parser.add_argument(
        "--port", type=int, default=8000, help="use 0 for an available port"
    )
    parser.add_argument(
        "--open", action="store_true", help="open the demo in a browser"
    )
    args = parser.parse_args(argv)
    if not 0 <= args.port <= 65535:
        parser.error("port must be between 0 and 65535")
    try:
        run(args.port, args.open)
    except KeyboardInterrupt:
        pass
    except (OSError, RuntimeError) as exc:
        parser.exit(1, f"queuepilot demo: {exc}\n")
