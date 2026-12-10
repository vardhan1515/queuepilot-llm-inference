import asyncio
import json
from collections.abc import Callable
from typing import Any

import httpx

from queuepilot.protocol import MODEL
from queuepilot.simulation import Arrival, Record


async def replay(
    trace: list[Arrival],
    port: int,
    drain: float,
    keys: dict[str, str],
    *,
    request_for: Callable[[Arrival], dict[str, Any]] | None = None,
) -> list[Record]:
    if not trace:
        return []
    clock = asyncio.get_running_loop()
    stop = trace[-1].time + drain
    async with httpx.AsyncClient(
        base_url=f"http://127.0.0.1:{port}", trust_env=False
    ) as client:
        (await client.get("/health/ready")).raise_for_status()
        started = clock.time() + 0.1

        async def offer(item: Arrival) -> Record:
            await asyncio.sleep(max(0.0, started + item.time - clock.time()))
            client_started = clock.time() - started
            first = last = None
            output = 0
            worker = None
            attempts = 0
            headers = {"X-Request-ID": f"queuepilot-replay-{item.id}"}
            if item.tenant in keys:
                headers["Authorization"] = f"Bearer {keys[item.tenant]}"
                headers["X-QueuePilot-SLO"] = (
                    "batch" if item.background else "interactive"
                )
            try:
                async with asyncio.timeout_at(started + stop):
                    body = (
                        request_for(item)
                        if request_for is not None
                        else {
                            "model": MODEL,
                            "messages": [
                                {"role": "user", "content": "word " * item.prompt}
                            ],
                            "max_tokens": item.output,
                            "stream": True,
                        }
                    )
                    async with client.stream(
                        "POST", "/v1/chat/completions", json=body, headers=headers
                    ) as response:
                        worker = response.headers.get("X-QueuePilot-Worker")
                        attempts = int(
                            response.headers.get("X-QueuePilot-Attempts", "0")
                        )
                        if response.status_code != 200:
                            result = json.loads(await response.aread())["error"]
                            status = (
                                "rejected"
                                if response.status_code
                                in (400, 401, 403, 404, 413, 429, 503)
                                else "expired"
                                if result["code"] == "queue_expired"
                                else "failed"
                            )
                            return Record(
                                item,
                                status,
                                clock.time() - started,
                                result["code"],
                                worker=worker,
                                attempts=attempts,
                                client_started=client_started,
                            )
                        async for line in response.aiter_lines():
                            if not line.startswith("data: "):
                                continue
                            value = line[6:]
                            if value == "[DONE]":
                                return Record(
                                    item,
                                    "completed",
                                    clock.time() - started,
                                    first_content=first,
                                    last_content=last,
                                    output=output,
                                    worker=worker,
                                    attempts=attempts,
                                    client_started=client_started,
                                )
                            frame = json.loads(value)
                            if "error" in frame:
                                return Record(
                                    item,
                                    "failed",
                                    clock.time() - started,
                                    frame["error"]["code"],
                                    first_content=first,
                                    last_content=last,
                                    output=output,
                                    worker=worker,
                                    attempts=attempts,
                                    client_started=client_started,
                                )
                            content = frame["choices"][0]["delta"].get("content")
                            if content:
                                last = clock.time() - started
                                if first is None:
                                    first = last
                                output += 1  # The mock emits exactly one generated word per content event.
                        return Record(
                            item,
                            "failed",
                            clock.time() - started,
                            "missing_done",
                            first_content=first,
                            last_content=last,
                            output=output,
                            worker=worker,
                            attempts=attempts,
                            client_started=client_started,
                        )
            except TimeoutError:
                return Record(
                    item,
                    "incomplete",
                    stop,
                    "drain_ended",
                    first_content=first,
                    last_content=last,
                    output=output,
                    worker=worker,
                    attempts=attempts,
                    client_started=client_started,
                )
            except (httpx.HTTPError, KeyError, ValueError, IndexError, TypeError):
                return Record(
                    item,
                    "failed",
                    clock.time() - started,
                    "protocol_or_transport",
                    first_content=first,
                    last_content=last,
                    output=output,
                    worker=worker,
                    attempts=attempts,
                    client_started=client_started,
                )

        return await asyncio.gather(*(offer(item) for item in trace))
