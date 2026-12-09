"""Verify QueuePilot's client and gateway against the pinned local CPU model."""

import argparse
import hashlib
import os
import subprocess
import time
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory

import httpx
from check_recovery import available_ports, start, stop

from queuepilot.client import QueuePilotClient, QueuePilotError
from queuepilot.protocol import ChatMessage, ChatRequest

WEIGHT_SHA256 = "74a4da8c9fdbcd15bd1f6d01d621410d31c6fc00986f5eb687824e7b93d7a9db"


def check(server: Path, model: Path) -> None:
    with model.open("rb") as file:
        if hashlib.file_digest(file, "sha256").hexdigest() != WEIGHT_SHA256:
            raise ValueError(
                "Model artifact does not match the documented Qwen revision"
            )
    version = subprocess.check_output(
        [str(server), "--version"], text=True, stderr=subprocess.STDOUT
    )
    if "build 13098" not in version:
        raise ValueError("Use the documented llama.cpp build 13098")
    worker_port, gateway_port, _ = available_ports()
    with (
        TemporaryDirectory(prefix="queuepilot-cpu-") as directory,
        ExitStack() as stack,
    ):
        path = Path(directory) / "routing.toml"
        path.write_text(
            f"""[[workers]]
id = "cpu-model"
endpoint = "http://127.0.0.1:{worker_port}"
model = "queuepilot-cpu"
backend = "llama.cpp"
context_tokens = 1024
max_concurrency = 1
""",
            encoding="utf-8",
        )
        with (Path(directory) / "worker.log").open("wb") as log:
            worker = subprocess.Popen(
                [
                    str(server),
                    "--model",
                    str(model),
                    "--host",
                    "127.0.0.1",
                    "--port",
                    str(worker_port),
                    "--ctx-size",
                    "1024",
                    "--alias",
                    "queuepilot-cpu",
                    "--gpu-layers",
                    "0",
                    "--threads",
                    "4",
                    "--parallel",
                    "1",
                ],
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=log,
                creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
            )
        stack.callback(stop, worker)
        gateway = start(
            stack, "queuepilot", "--port", str(gateway_port), "--config", str(path)
        )
        with httpx.Client(
            base_url=f"http://127.0.0.1:{gateway_port}", trust_env=False, timeout=2
        ) as health:
            deadline = time.monotonic() + 45
            while time.monotonic() < deadline:
                if worker.poll() is not None or gateway.poll() is not None:
                    lines = (
                        (Path(directory) / "worker.log")
                        .read_text(encoding="utf-8", errors="replace")
                        .splitlines()
                    )
                    raise RuntimeError(
                        "CPU worker or gateway exited during startup\n"
                        + "\n".join(lines[-16:])
                    )
                try:
                    if health.get("/health/ready").status_code == 200:
                        break
                except httpx.TransportError:
                    pass
                time.sleep(0.2)
            else:
                raise RuntimeError("CPU worker readiness timed out")

            request = ChatRequest(
                model="queuepilot-cpu",
                messages=[
                    ChatMessage(role="user", content="Say hello in one short sentence.")
                ],
                max_tokens=20,
                temperature=0.0,
            )
            with QueuePilotClient(port=gateway_port) as client:
                response = client.complete(request, request_id="cpu-json-check")
                assert (
                    response.model == "queuepilot-cpu"
                    and response.choices[0].message.content.strip()
                )
                with client.stream(request, request_id="cpu-stream-check") as chunks:
                    assert "".join(
                        chunk.choices[0].delta.content or "" for chunk in chunks
                    ).strip()

                long_request = request.model_copy(
                    update={
                        "max_tokens": 128,
                        "messages": [
                            ChatMessage(
                                role="user",
                                content="Write a long numbered list of animals, at least fifty items.",
                            )
                        ],
                    }
                )
                with client.stream(
                    long_request, request_id="cpu-cancel-check"
                ) as chunks:
                    first = next(chunks)
                    assert first.model == "queuepilot-cpu"
                assert client.complete(request).choices[0].message.content.strip()

                stop(worker)
                try:
                    client.complete(request)
                except QueuePilotError as exc:
                    assert exc.status == 503 and exc.code == "worker_unavailable"
                else:
                    raise AssertionError(
                        "Stopped worker unexpectedly completed a request"
                    )
    print(
        "CPU JSON, SSE terminal, interrupted stream cleanup and stopped-worker mapping passed."
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", type=Path, required=True)
    parser.add_argument("--model", type=Path, required=True)
    args = parser.parse_args()
    check(args.server.resolve(strict=True), args.model.resolve(strict=True))
