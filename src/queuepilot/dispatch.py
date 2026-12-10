import asyncio
import json
from collections.abc import AsyncIterator, Coroutine
from typing import Any

import httpx
from anyio import CancelScope
from fastapi import Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import ValidationError
from starlette.types import Receive, Scope, Send

from queuepilot.admission import Principal
from queuepilot.protocol import (
    DONE,
    RESPONSE_LIMIT,
    ChatRequest,
    Completion,
    InferenceExperiment,
    StreamChunk,
    UsageChunk,
    WorkerMeasurement,
    WorkerProtocolError,
    WorkEstimate,
    read_sse,
    sse,
)
from queuepilot.reliability import Outcome, RequestTrace
from queuepilot.routing import Reservation, RoutingError, WorkerBackend, WorkerRegistry
from queuepilot.scheduling import SchedulingTrace

WORKER_ERRORS = (httpx.HTTPError, TimeoutError, ValidationError, WorkerProtocolError)


def error_body(code: str, message: str, request_id: str) -> dict[str, dict[str, str]]:
    return {"error": {"code": code, "message": message, "request_id": request_id}}


def error_response(
    request_id: str,
    status: int,
    code: str,
    message: str,
    retry_after: int | None = None,
) -> JSONResponse:
    headers = {"X-Request-ID": request_id}
    if status == 401:
        headers["WWW-Authenticate"] = "Bearer"
    if retry_after is not None:
        headers["Retry-After"] = str(retry_after)
    return JSONResponse(
        error_body(code, message, request_id), status_code=status, headers=headers
    )


def worker_error(exc: Exception) -> tuple[int, str, str]:
    if isinstance(exc, (httpx.TimeoutException, TimeoutError)):
        return 504, "worker_timeout", "The worker timed out"
    return 502, "worker_failure", "The worker did not return a valid completion"


async def close_worker_response(response: httpx.Response) -> None:
    with CancelScope(shield=True):
        await response.aclose()


class WorkerStream(StreamingResponse):
    def __init__(
        self,
        upstream: httpx.Response,
        events: AsyncIterator[bytes],
        initial_chunk: StreamChunk,
        request_id: str,
        deadline: float,
        reservation: Reservation,
        trace: RequestTrace,
        headers: dict[str, str],
        experiment: InferenceExperiment | None = None,
        queued_at: float | None = None,
    ) -> None:
        self.upstream = upstream
        self.reservation = reservation
        self.trace = trace
        self.experiment = experiment
        self.queue_wait = (
            reservation.started - queued_at if queued_at is not None else 0.0
        )
        super().__init__(
            self.forward(events, initial_chunk, request_id, deadline),
            media_type="text/event-stream",
            headers={**headers, "Cache-Control": "no-cache"},
        )

    async def close(self) -> None:
        self.trace.finish(Outcome.CANCELLED)
        try:
            await close_worker_response(self.upstream)
        finally:
            self.reservation.release()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await super().__call__(scope, receive, send)
        except Exception:
            self.trace.finish(Outcome.FAILED)
            raise
        finally:
            await self.close()

    async def forward(
        self,
        events: AsyncIterator[bytes],
        first: StreamChunk,
        request_id: str,
        deadline: float,
    ) -> AsyncIterator[bytes]:
        self.trace.detail("response.stream_committed")
        if first.choices[0].delta.content:
            self.trace.first_content()
        yield sse(first.model_dump_json(exclude_unset=True).encode())
        usage = None
        try:
            while True:
                async with asyncio.timeout_at(deadline):
                    data = await anext(events, None)
                if data is None:
                    raise WorkerProtocolError("Missing terminal SSE event")
                if data == DONE:
                    if self.experiment is not None:
                        if usage is None:
                            raise WorkerProtocolError(
                                "CPU benchmark worker omitted its usage frame"
                            )
                        self.experiment.observe(
                            request_id,
                            WorkerMeasurement(
                                usage.usage, usage.timings, self.queue_wait
                            ),
                        )
                    yield sse(DONE)
                    self.reservation.succeed()
                    self.trace.finish(Outcome.COMPLETED)
                    return
                if self.experiment is not None:
                    try:
                        payload = json.loads(data)
                    except (ValueError, UnicodeError) as exc:
                        raise WorkerProtocolError(
                            "Invalid CPU worker stream frame"
                        ) from exc
                    if isinstance(payload, dict) and payload.get("choices") == []:
                        if usage is not None:
                            raise WorkerProtocolError(
                                "Duplicate CPU worker usage frame"
                            )
                        usage = UsageChunk.model_validate(payload, strict=True)
                        if usage.id != first.id or usage.model != first.model:
                            raise WorkerProtocolError(
                                "Usage frame identifies a different completion"
                            )
                        continue
                chunk = StreamChunk.model_validate_json(data, strict=True)
                if chunk.id != first.id or chunk.model != first.model:
                    raise WorkerProtocolError(
                        "Stream changed its completion ID or model"
                    )
                if chunk.choices[0].delta.content:
                    self.trace.first_content()
                yield sse(chunk.model_dump_json(exclude_unset=True).encode())
        except WORKER_ERRORS as exc:
            self.reservation.failed()
            _, code, message = worker_error(exc)
            self.trace.detail(
                "worker.failed", worker=self.reservation.worker.config.id, reason=code
            )
            self.trace.finish(Outcome.FAILED)
            yield sse(json.dumps(error_body(code, message, request_id)).encode())


async def wait_for_disconnect(request: Request) -> None:
    while (await request.receive())["type"] != "http.disconnect":
        pass


async def while_connected(
    request: Request, operation: Coroutine[Any, Any, Response], trace: RequestTrace
) -> Response:
    work = asyncio.create_task(operation)
    watcher = asyncio.create_task(wait_for_disconnect(request))
    response = None
    try:
        done, _ = await asyncio.wait(
            (work, watcher), return_when=asyncio.FIRST_COMPLETED
        )
        if watcher in done:
            watcher.result()
            trace.finish(Outcome.CANCELLED)
            return Response(status_code=499)
        response = work.result()
        return response
    except asyncio.CancelledError:
        trace.finish(Outcome.CANCELLED)
        raise
    except Exception:
        trace.finish(Outcome.FAILED)
        raise
    finally:
        watcher.cancel()
        if response is None:
            work.cancel()
        with CancelScope(shield=True):
            results = await asyncio.gather(work, watcher, return_exceptions=True)
            if response is None and isinstance(results[0], WorkerStream):
                await results[0].close()


async def read_completion(upstream: httpx.Response, model: str) -> Completion:
    result = bytearray()
    async for chunk in upstream.aiter_bytes():
        if len(result) + len(chunk) > RESPONSE_LIMIT:
            raise WorkerProtocolError("Completion exceeded the response size limit")
        result.extend(chunk)
    completion = Completion.model_validate_json(result, strict=True)
    if completion.model != model:
        raise WorkerProtocolError("Worker returned the wrong model")
    return completion


async def complete(
    client: httpx.AsyncClient,
    registry: WorkerRegistry,
    body: ChatRequest,
    who: Principal,
    response_timeout: float,
    request_id: str,
    trace: RequestTrace,
    *,
    experiment: InferenceExperiment | None = None,
) -> Response:
    reservation: Reservation | None = None
    upstream: httpx.Response | None = None
    loop = asyncio.get_running_loop()
    try:
        cost = (
            experiment.estimate(body)
            if experiment is not None
            else WorkEstimate(body.estimated_work())
        )
        scheduling = None
        if experiment is not None and experiment.observe_scheduling is not None:
            scheduling = SchedulingTrace()
            experiment.observe_scheduling(request_id, scheduling)
        queued_at = loop.time()
        trace.event("queue.enter")
        reservation = await registry.acquire(
            body.model,
            cost.units,
            who,
            on_queued=trace.queued if trace.decision is not None else None,
            predicted_seconds=cost.service_seconds,
            scheduling=scheduling,
        )
        trace.event("queue.acquired")
        deadline = loop.time() + response_timeout
        if reservation.deadline is not None and not (
            experiment is not None and experiment.allow_late_completion
        ):
            deadline = min(deadline, reservation.deadline)
        async with asyncio.timeout_at(deadline):
            for attempt in range(2):
                worker = reservation.worker
                document = body.model_dump(mode="json")
                measure_worker = (
                    experiment
                    if body.stream and worker.config.backend == WorkerBackend.LLAMA_CPP
                    else None
                )
                if measure_worker is not None:
                    document.update(
                        cache_prompt=False, stream_options={"include_usage": True}
                    )
                outbound = client.build_request(
                    "POST",
                    f"{worker.config.endpoint}/v1/chat/completions",
                    json=document,
                    headers={"X-Request-ID": request_id},
                )
                trace.attempt(
                    worker.config.id,
                    registry.config.policy.value
                    if attempt == 0
                    else "compatible_alternate",
                )
                try:
                    upstream = await client.send(outbound, stream=True)
                except (httpx.ConnectError, httpx.ConnectTimeout):
                    reservation.failed(unreachable=True)
                    status, code, message = (
                        503,
                        "worker_unavailable",
                        "No compatible worker is available",
                    )
                    replay_safe = True
                else:
                    if upstream.status_code != 429:
                        break
                    reservation.failed()
                    status, code, message = (
                        429,
                        "worker_overloaded",
                        "The worker rejected the request under load",
                    )
                    replay_safe = (
                        worker.config.replay_safe_overload
                        and upstream.headers.get_list("X-QueuePilot-Execution")
                        == ["not-started"]
                    )
                    await close_worker_response(upstream)
                    upstream = None
                trace.detail("worker.failed", worker=worker.config.id, reason=code)
                if (
                    attempt == 0
                    and replay_safe
                    and loop.time() < deadline
                    and (alternate := registry.retry(reservation)) is not None
                ):
                    trace.detail(
                        "worker.retry", worker=alternate.worker.config.id, reason=code
                    )
                    reservation = alternate
                    continue
                trace.finish(Outcome.FAILED)
                return error_response(request_id, status, code, message)

            assert upstream is not None
            upstream.raise_for_status()
            headers = {
                "X-Request-ID": request_id,
                "X-QueuePilot-Worker": reservation.worker.config.id,
                "X-QueuePilot-Routing-Policy": registry.config.policy.value,
                "X-QueuePilot-Queue-Policy": registry.config.queue_policy.value,
                "X-QueuePilot-Attempts": str(trace.attempts),
            }
            media_type = (
                upstream.headers.get("content-type", "").split(";", 1)[0].lower()
            )
            if not body.stream:
                if media_type != "application/json":
                    raise WorkerProtocolError("Expected a JSON completion")
                completion = await read_completion(upstream, body.model)
                trace.first_content()
                reservation.succeed()
                trace.finish(Outcome.COMPLETED)
                return JSONResponse(completion.model_dump(mode="json"), headers=headers)

            if media_type != "text/event-stream":
                raise WorkerProtocolError("Expected an SSE completion")
            events = read_sse(upstream.aiter_bytes())
            first = await anext(events, None)
            if first is None or first == DONE:
                raise WorkerProtocolError("Missing initial SSE chunk")
            initial_chunk = StreamChunk.model_validate_json(first, strict=True)
            if initial_chunk.model != body.model:
                raise WorkerProtocolError("Worker returned the wrong model")
            stream = WorkerStream(
                upstream,
                events,
                initial_chunk,
                request_id,
                deadline,
                reservation,
                trace,
                headers,
                measure_worker,
                queued_at,
            )
            upstream = None
            reservation = None
            return stream
    except RoutingError as exc:
        trace.detail("queue.denied", reason=exc.code)
        trace.finish(
            Outcome.EXPIRED if exc.code == "queue_expired" else Outcome.REJECTED
        )
        return error_response(
            request_id, exc.status, exc.code, str(exc), exc.retry_after
        )
    except WORKER_ERRORS as exc:
        if reservation is not None:
            reservation.failed()
        trace.detail("worker.failed", reason=worker_error(exc)[1])
        trace.finish(Outcome.FAILED)
        return error_response(request_id, *worker_error(exc))
    finally:
        try:
            if upstream is not None:
                await close_worker_response(upstream)
        finally:
            if reservation is not None:
                reservation.release()
