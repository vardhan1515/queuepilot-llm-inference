"""Rehearse draining, process loss and recovery with disposable localhost workers."""

import hashlib
import json
import os
import secrets
import socket
import subprocess
import sys
import time
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory

import httpx


def available_ports() -> tuple[int, int, int]:
    with (
        socket.socket() as first,
        socket.socket() as second,
        socket.socket() as gateway,
    ):
        for listener in (first, second, gateway):
            listener.bind(("127.0.0.1", 0))
        return first.getsockname()[1], second.getsockname()[1], gateway.getsockname()[1]


def stop(process: subprocess.Popen[bytes]) -> None:
    if process.poll() is None:
        process.terminate()
    process.wait(timeout=5)


def start(stack: ExitStack, module: str, *arguments: str) -> subprocess.Popen[bytes]:
    process = subprocess.Popen(
        [sys.executable, "-m", module, *arguments],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
    )
    stack.callback(stop, process)
    return process


def bearer(key: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {key}"}


def digest(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


def configuration(primary: int, alternate: int, tenant: str, admin: str) -> str:
    return f'''breaker_cooldown = 0.5

[[workers]]
id = "primary"
endpoint = "http://127.0.0.1:{primary}"
model = "queuepilot-mock"
max_concurrency = 1

[[workers]]
id = "alternate"
endpoint = "http://127.0.0.1:{alternate}"
model = "queuepilot-mock"
max_concurrency = 1

[access]
admin_sha256 = "{digest(admin)}"

[[access.profiles]]
id = "demo"
deadline_seconds = 10

[[access.tenants]]
id = "demo"
key_sha256 = "{digest(tenant)}"
max_requests = 4
profiles = ["demo"]
'''


def wait_for_worker(client: httpx.Client, admin: str, worker_id: str) -> None:
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        try:
            status = client.get(
                "/api/v1/admin/status", headers=bearer(admin)
            ).raise_for_status()
        except httpx.TransportError:
            time.sleep(0.1)
            continue
        for worker in status.json()["workers"]:
            if (
                worker["id"] == worker_id
                and worker["healthy"]
                and worker["circuit"] != "open"
            ):
                return
        time.sleep(0.1)
    raise RuntimeError(f"{worker_id} did not become eligible")


def main() -> None:
    primary, alternate, gateway = available_ports()
    tenant, admin = secrets.token_urlsafe(32), secrets.token_urlsafe(32)
    path = "/v1/chat/completions"
    primary_drain = "/api/v1/admin/workers/primary/drain"
    body = {
        "model": "queuepilot-mock",
        "messages": [{"role": "user", "content": "one two three four"}],
        "max_tokens": 8,
    }
    with (
        ExitStack() as stack,
        TemporaryDirectory(prefix="queuepilot-recovery-") as directory,
    ):
        config = Path(directory) / "workers.toml"
        config.write_text(
            configuration(primary, alternate, tenant, admin), encoding="utf-8"
        )
        doomed = start(
            stack,
            "queuepilot.mock_worker",
            "--port",
            str(primary),
            "--chunk-delay-ms",
            "600",
        )
        start(stack, "queuepilot.mock_worker", "--port", str(alternate))
        start(stack, "queuepilot", "--port", str(gateway), "--config", str(config))
        with httpx.Client(
            base_url=f"http://127.0.0.1:{gateway}", timeout=8, trust_env=False
        ) as client:
            wait_for_worker(client, admin, "primary")
            wait_for_worker(client, admin, "alternate")
            with client.stream(
                "POST", path, json={**body, "stream": True}, headers=bearer(tenant)
            ) as stream:
                stream.raise_for_status()
                assert stream.headers["X-QueuePilot-Worker"] == "primary"
                frames = (
                    line.removeprefix("data: ")
                    for line in stream.iter_lines()
                    if line.startswith("data: ")
                )
                first, content = next(frames), next(frames)
                assert json.loads(first)["choices"][0]["delta"] == {"role": "assistant"}
                assert json.loads(content)["choices"][0]["delta"]["content"]
                client.patch(
                    primary_drain, json={"draining": True}, headers=bearer(admin)
                ).raise_for_status()
                routed = client.post(
                    path, json=body, headers=bearer(tenant)
                ).raise_for_status()
                assert routed.headers["X-QueuePilot-Worker"] == "alternate"
                client.patch(
                    primary_drain, json={"draining": False}, headers=bearer(admin)
                ).raise_for_status()
                # Simulate unexpected loss. SIGTERM on Unix drains existing requests.
                doomed.kill()
                doomed.wait(timeout=5)
                tail = list(frames)
                assert "[DONE]" not in tail
                assert json.loads(tail[-1])["error"]["code"] == "worker_failure"
                assert stream.headers["X-QueuePilot-Attempts"] == "1"

            failover = client.post(
                path, json=body, headers=bearer(tenant)
            ).raise_for_status()
            assert failover.headers["X-QueuePilot-Worker"] == "alternate"
            start(stack, "queuepilot.mock_worker", "--port", str(primary))
            wait_for_worker(client, admin, "primary")
            recovered = client.post(
                path, json=body, headers=bearer(tenant)
            ).raise_for_status()
            assert recovered.headers["X-QueuePilot-Worker"] == "primary"
            status = (
                client.get("/api/v1/admin/status", headers=bearer(admin))
                .raise_for_status()
                .json()
            )
            assert status["outcomes"] == {"completed": 3, "failed": 1}
            assert status["admitted"] == status["estimated_work"] == 0
            assert all(
                worker["inflight"] == 0 and worker["circuit"] == "closed"
                for worker in status["workers"]
            )
    print(
        "Draining, post-output worker loss, failover, restart and slot cleanup passed."
    )


if __name__ == "__main__":
    main()
