"""Pinned llama.cpp worker lifecycle and measurements for the CPU experiment."""

import asyncio
import hashlib
import subprocess
import sys
from collections.abc import AsyncIterator
from contextlib import ExitStack, asynccontextmanager
from pathlib import Path

import httpx

from queuepilot.demo import HOST, bind_socket
from queuepilot.protocol import BackendTiming, ChatRequest, TokenUsage

BUILD = "13098"
MODEL_SHA256 = "74a4da8c9fdbcd15bd1f6d01d621410d31c6fc00986f5eb687824e7b93d7a9db"
MODEL = "queuepilot-cpu"
CONTEXT = 1024

if sys.platform == "win32":
    CREATION_FLAGS = subprocess.CREATE_NO_WINDOW
else:
    CREATION_FLAGS = 0


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verify(server: Path, model: Path) -> dict[str, str]:
    if digest(model) != MODEL_SHA256:
        raise ValueError(
            "GGUF checksum does not match the pinned model in docs/cpu-model.md"
        )
    result = subprocess.run(
        [str(server), "--version"],
        capture_output=True,
        text=True,
        timeout=10,
        creationflags=CREATION_FLAGS,
    )
    version = (result.stdout + result.stderr).strip()
    if result.returncode != 0 or f"build {BUILD}," not in version:
        raise ValueError(f"Expected llama.cpp build {BUILD}; see docs/cpu-model.md")
    return {
        "llama_cpp": version,
        "server_sha256": digest(server),
        "model_sha256": MODEL_SHA256,
    }


def stop(process: subprocess.Popen[bytes]) -> None:
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


@asynccontextmanager
async def workers(
    server: Path, model: Path, threads: int, output: Path
) -> AsyncIterator[tuple[str, str]]:
    """Launch two owned local processes, or unwind both if either fails."""
    with ExitStack() as stack:
        listeners = [stack.enter_context(bind_socket(0)) for _ in range(2)]
        ports = tuple(listener.getsockname()[1] for listener in listeners)
        processes = []
        for index, (port, listener) in enumerate(
            zip(ports, listeners, strict=True), start=1
        ):
            listener.close()
            with (output / f"worker-{index}.log").open("wb") as log:
                process = subprocess.Popen(
                    [
                        str(server),
                        "--model",
                        str(model),
                        "--host",
                        HOST,
                        "--port",
                        str(port),
                        "--ctx-size",
                        str(CONTEXT),
                        "--alias",
                        MODEL,
                        "--threads",
                        str(threads),
                        "--threads-batch",
                        str(threads),
                        "--gpu-layers",
                        "0",
                        "--parallel",
                        "1",
                    ],
                    stdin=subprocess.DEVNULL,
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    creationflags=CREATION_FLAGS,
                )
            stack.callback(stop, process)
            processes.append(process)
        endpoints = (f"http://{HOST}:{ports[0]}", f"http://{HOST}:{ports[1]}")
        async with httpx.AsyncClient(trust_env=False, timeout=1) as client:
            try:
                async with asyncio.timeout(40):
                    while True:
                        if any(process.poll() is not None for process in processes):
                            raise ValueError(
                                "A CPU worker exited during startup; inspect worker logs"
                            )
                        try:
                            health = await asyncio.gather(
                                *(client.get(f"{url}/health") for url in endpoints)
                            )
                            if all(result.is_success for result in health):
                                break
                        except httpx.HTTPError:
                            pass
                        await asyncio.sleep(0.1)
            except TimeoutError as exc:
                raise ValueError(
                    "CPU worker startup timed out; inspect worker logs"
                ) from exc
        yield endpoints


async def tokenize(client: httpx.AsyncClient, endpoint: str, body: ChatRequest) -> int:
    rendered = await client.post(
        f"{endpoint}/apply-template",
        json={"messages": [msg.model_dump() for msg in body.messages]},
    )
    prompt = rendered.raise_for_status().json()["prompt"]
    response = await client.post(
        f"{endpoint}/tokenize",
        json={"content": prompt, "add_special": True, "parse_special": True},
    )
    tokens = response.raise_for_status().json()["tokens"]
    if (
        not isinstance(tokens, list)
        or not tokens
        or len(tokens) + body.max_tokens > CONTEXT
    ):
        raise ValueError(
            "Synthetic prompt and its output allowance must fit the pinned worker context"
        )
    return len(tokens)


async def direct_completion(
    client: httpx.AsyncClient,
    endpoint: str,
    body: ChatRequest,
) -> tuple[TokenUsage, BackendTiming]:
    response = await client.post(
        f"{endpoint}/v1/chat/completions",
        json={**body.model_dump(), "stream": False, "cache_prompt": False},
    )
    document = response.raise_for_status().json()
    usage = TokenUsage.model_validate(document["usage"], strict=True)
    timing = BackendTiming.model_validate(document["timings"], strict=True)
    if timing.cache_n or timing.service_seconds <= 0:
        raise ValueError("Calibration requires uncached, nonzero backend service times")
    return usage, timing
