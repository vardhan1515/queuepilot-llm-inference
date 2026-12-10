"""Exercise the installed CLI over real localhost sockets from a scratch directory."""

import json
import os
import queue
import re
import signal
import socket
import subprocess
import sys
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

import httpx

READY = re.compile(r"QueuePilot demo ready: (http://127\.0\.0\.1:\d+)")
CLI = [sys.executable, "-m", "queuepilot"]
MODEL = "queuepilot-mock"


@contextmanager
def launched(port: int, directory: Path) -> Iterator[str]:
    process = subprocess.Popen(
        [*CLI, "demo", "--port", str(port)],
        cwd=directory,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
        creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0,
    )
    lines: queue.Queue[str | None] = queue.Queue()
    output: list[str] = []

    def collect() -> None:
        assert process.stdout is not None
        with process.stdout:
            for line in process.stdout:
                output.append(line)
                lines.put(line)
        lines.put(None)

    reader = threading.Thread(target=collect, daemon=True)
    reader.start()
    try:
        while (line := lines.get(timeout=15)) is not None:
            if match := READY.search(line):
                yield match[1]
                break
        else:
            raise AssertionError("Demo exited before readiness")
        process.send_signal(
            signal.CTRL_BREAK_EVENT if os.name == "nt" else signal.SIGINT
        )
        process.wait(timeout=12)
        reader.join(timeout=2)
        assert "Application shutdown complete" in "".join(output)
    except (OSError, queue.Empty, subprocess.TimeoutExpired) as exc:
        raise AssertionError(f"Demo lifecycle failure: {''.join(output)}") from exc
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)


def main() -> None:
    with TemporaryDirectory(prefix="queuepilot-demo-") as scratch:
        directory = Path(scratch)
        help_result = subprocess.run(
            [*CLI, "--help"], cwd=directory, check=True, capture_output=True, text=True
        )
        assert "--worker-port" in help_result.stdout
        assert "--console-dir" in help_result.stdout
        cpu_help = subprocess.run(
            [*CLI, "cpu-bench", "--help"],
            cwd=directory,
            check=True,
            capture_output=True,
            text=True,
        )
        assert all(
            option in cpu_help.stdout for option in ("--model", "--plan", "--report")
        )
        with (
            launched(0, directory) as origin,
            httpx.Client(base_url=origin, trust_env=False, timeout=8) as client,
        ):
            assert client.get("/health/ready").json() == {"status": "ready"}
            assert "QueuePilot" in client.get("/demo/").raise_for_status().text
            for asset in ("style.css", "demo.js"):
                client.get(f"/demo/{asset}").raise_for_status()
            assert (
                client.get("/demo/", headers={"Host": "elsewhere.example"}).status_code
                == 400
            )
            body = {
                "model": MODEL,
                "messages": [{"role": "user", "content": "Hello QueuePilot"}],
                "stream": True,
            }
            with client.stream("POST", "/v1/chat/completions", json=body) as response:
                response.raise_for_status()
                events = list(response.iter_lines())
                trace_id = response.headers["X-QueuePilot-Trace"]
            assert events.count("data: [DONE]") == 1
            assert any('"content":"mock:"' in line for line in events)
            trace = (
                client.get(f"/demo/api/requests/{trace_id}").raise_for_status().json()
            )
            assert trace["outcome"] == "completed" and trace["attempts"] == 1
            assert "Hello QueuePilot" not in json.dumps(trace)
            check_failures(client, origin, body)
            check_replay(client, origin, directory)

            port = int(origin.rsplit(":", 1)[1])
            collision = subprocess.run(
                [*CLI, "demo", "--port", str(port)],
                cwd=directory,
                capture_output=True,
                text=True,
                timeout=12,
            )
            assert (
                collision.returncode != 0
                and "Cannot bind demo port" in collision.stderr
            )
        with socket.socket() as probe:
            assert probe.connect_ex(("127.0.0.1", port)) != 0
        with (
            launched(port, directory) as origin,
            httpx.Client(trust_env=False) as client,
        ):
            client.get(f"{origin}/health/ready").raise_for_status()
    print(
        "Installed demo, SSE, inspector, failure presets, replay, interrupt, and restart passed."
    )


def check_failures(client: httpx.Client, origin: str, body: dict) -> None:
    assert (
        client.post(
            "/v1/chat/completions",
            headers={"Origin": "https://elsewhere.example"},
            json=body,
        ).status_code
        == 403
    )
    assert (
        client.post(
            "/demo/api/prepare/retry", headers={"Origin": "https://elsewhere.example"}
        ).status_code
        == 403
    )
    for preset, attempts, outcome in (
        ("retry", 2, "completed"),
        ("interrupt", 1, "failed"),
        ("retry", 2, "completed"),
    ):
        preparation = (
            client.post(f"/demo/api/prepare/{preset}", headers={"Origin": origin})
            .raise_for_status()
            .json()
        )
        response = client.post(
            "/v1/chat/completions", json={**body, **preparation}
        ).raise_for_status()
        trace = (
            client.get(f"/demo/api/requests/{response.headers['X-QueuePilot-Trace']}")
            .raise_for_status()
            .json()
        )
        assert trace["attempts"] == attempts and trace["outcome"] == outcome
        assert response.text.count("data: [DONE]") == (
            1 if outcome == "completed" else 0
        )
        assert response.text.count('"content":"mock:"') == 1
    ready = client.post("/v1/chat/completions", json=body).raise_for_status()
    assert "data: [DONE]" in ready.text


def check_replay(client: httpx.Client, origin: str, directory: Path) -> None:
    with httpx.Client(base_url=origin, trust_env=False) as no_session:
        assert no_session.get("/demo/api/requests").status_code == 403
    for preset in ("steady", "burst"):
        package = (
            client.post(f"/demo/api/compare/{preset}", headers={"Origin": origin})
            .raise_for_status()
            .json()
        )
        for summary in package["result"]["policies"].values():
            assert sum(summary["outcomes"].values()) == summary["offered"]
        path = directory / f"{preset}.json"
        path.write_text(json.dumps(package["scenario"]), encoding="utf-8")
        result = subprocess.run(
            [*CLI, "replay-scenario", str(path)],
            cwd=directory,
            check=True,
            capture_output=True,
            text=True,
            timeout=15,
        )
        assert json.loads(result.stdout) == package["result"]


if __name__ == "__main__":
    main()
