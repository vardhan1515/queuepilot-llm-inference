"""Verify the local Compose gateway, three workers, PostgreSQL and Prometheus."""

import argparse
import json
import time
from pathlib import Path
from uuid import uuid4

import httpx


def bearer(key: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {key}"}


def check(env_file: Path, gateway_port: int, prometheus_port: int) -> None:
    values = dict(
        line.split("=", 1)
        for line in env_file.read_text(encoding="utf-8").splitlines()
        if line and not line.startswith("#")
    )
    admin = bearer(values["QUEUEPILOT_ADMIN_KEY"])
    interactive = bearer(values["QUEUEPILOT_INTERACTIVE_KEY"])
    batch = bearer(values["QUEUEPILOT_BATCH_KEY"])
    request = {
        "model": "queuepilot-mock",
        "messages": [{"role": "user", "content": "hello QueuePilot"}],
        "max_tokens": 8,
    }
    path = "/v1/chat/completions"
    with httpx.Client(
        base_url=f"http://127.0.0.1:{gateway_port}", trust_env=False, timeout=5
    ) as gateway:
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            try:
                response = gateway.get("/api/v1/admin/status", headers=admin)
            except httpx.TransportError:
                time.sleep(0.5)
                continue
            status = response.raise_for_status().json()
            if len(status["workers"]) == 3 and all(
                item["healthy"] for item in status["workers"]
            ):
                break
            time.sleep(0.5)
        else:
            raise RuntimeError(
                "The Compose gateway and all three workers did not become ready"
            )

        result = gateway.post(
            path, headers=interactive, json=request
        ).raise_for_status()
        assert (
            result.json()["choices"][0]["message"]["content"]
            == "mock: hello QueuePilot"
        )
        assert result.headers["X-QueuePilot-Queue-Policy"] == "slack-fair"
        stream = gateway.post(
            path, headers=batch, json={**request, "stream": True}
        ).raise_for_status()
        assert stream.text.splitlines().count("data: [DONE]") == 1
        assert "QueuePilot Console" in gateway.get("/console/").raise_for_status().text
        notices = (
            gateway.get("/console/third-party-licenses.md").raise_for_status().text
        )
        assert "MIT" in notices and "react" in notices

        run_id = uuid4()
        endpoint = f"/api/v1/admin/experiments/{run_id}"
        simulation = (
            gateway.post(f"{endpoint}/simulate", headers=admin, json={"requests": 12})
            .raise_for_status()
            .json()
        )
        saved = gateway.get(endpoint, headers=admin).raise_for_status().json()
        assert simulation["status"] == saved["status"] == "completed"
        assert saved["summary"]["offered"] == 12
        assert (
            saved["manifest"]["trace_sha256"] == simulation["manifest"]["trace_sha256"]
        )
        assert (
            gateway.get("/api/v1/admin/status", headers=admin)
            .raise_for_status()
            .json()["admitted"]
            == 0
        )

    with httpx.Client(
        base_url=f"http://127.0.0.1:{prometheus_port}", trust_env=False, timeout=5
    ) as prometheus:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            try:
                response = prometheus.get(
                    "/api/v1/query", params={"query": "queuepilot_requests_total"}
                )
                metrics = json.loads(response.raise_for_status().content)["data"][
                    "result"
                ]
            except httpx.TransportError:
                metrics = []
            if metrics and float(metrics[0]["value"][1]) >= 2:
                break
            time.sleep(0.4)
        else:
            raise RuntimeError("Prometheus did not scrape the expected request count")
    print(
        "Three-worker Compose, two authenticated tenants, console, PostgreSQL, and Prometheus passed."
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--env-file", type=Path, default=Path(".env.queuepilot"))
    parser.add_argument("--gateway-port", type=int, default=8080)
    parser.add_argument("--prometheus-port", type=int, default=9090)
    args = parser.parse_args()
    check(args.env_file, args.gateway_port, args.prometheus_port)
