import asyncio
from collections import deque
from dataclasses import dataclass
from enum import StrEnum
from typing import Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from queuepilot.protocol import MOCK_CONTEXT_TOKENS, MODEL


class RoutingPolicy(StrEnum):
    FIXED = "fixed"
    ROUND_ROBIN = "round-robin"
    LEAST_INFLIGHT = "least-inflight"
    LEAST_ESTIMATED_WORK = "least-estimated-work"


class WorkerConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str = Field(pattern=r"^[A-Za-z0-9._-]{1,64}$")
    endpoint: str = Field(pattern=r"^http://127\.0\.0\.1:[1-9][0-9]{0,4}$")
    model: str = Field(min_length=1)
    context_tokens: int = Field(default=MOCK_CONTEXT_TOKENS, ge=1, strict=True)
    max_concurrency: int = Field(default=128, ge=1, strict=True)

    @field_validator("endpoint")
    @classmethod
    def validate_port(cls, endpoint: str) -> str:
        if int(endpoint.rsplit(":", 1)[1]) > 65535:
            raise ValueError("worker port must be between 1 and 65535")
        return endpoint


class RoutingConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    workers: tuple[WorkerConfig, ...] = Field(min_length=1)
    policy: RoutingPolicy = RoutingPolicy.FIXED
    queue_capacity: int = Field(default=32, ge=0, strict=True)
    queue_timeout: float = Field(default=2.0, gt=0)

    @model_validator(mode="after")
    def unique_workers(self) -> Self:
        if len({worker.id for worker in self.workers}) != len(self.workers):
            raise ValueError("worker IDs must be unique")
        if len({worker.endpoint for worker in self.workers}) != len(self.workers):
            raise ValueError("worker endpoints must be unique")
        return self

    @classmethod
    def single_worker(cls, port: int) -> Self:
        worker = WorkerConfig(
            id="mock", endpoint=f"http://127.0.0.1:{port}", model=MODEL
        )
        return cls(workers=(worker,))


class RoutingError(Exception):
    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status = status
        self.code = code


@dataclass(slots=True)
class Worker:
    config: WorkerConfig
    index: int
    healthy: bool = False
    inflight: int = 0
    estimated_work: int = 0


@dataclass(slots=True)
class Reservation:
    registry: "WorkerRegistry"
    worker: Worker
    work: int
    released: bool = False

    def release(self) -> None:
        if not self.released:
            self.released = True
            self.worker.inflight -= 1
            self.worker.estimated_work -= self.work
            self.registry.notify_change()


class WorkerRegistry:
    """Worker slot accounting and bounded FIFO dispatch on one asyncio event loop."""

    def __init__(self, config: RoutingConfig) -> None:
        self.config = config
        self.workers = tuple(
            Worker(worker, index) for index, worker in enumerate(config.workers)
        )
        self._round_robin = 0
        self._tickets: deque[object] = deque()
        self._changed = asyncio.Event()

    def set_health(self, worker: Worker, healthy: bool) -> None:
        if worker.healthy != healthy:
            worker.healthy = healthy
            self.notify_change()

    def notify_change(self) -> None:
        changed = self._changed
        self._changed = asyncio.Event()
        changed.set()

    def _reserve(self, workers: list[Worker], work: int) -> Reservation | None:
        candidates = [worker for worker in workers if worker.healthy]
        if not candidates:
            raise RoutingError(
                503, "worker_unavailable", "No compatible worker is available"
            )
        available = [
            worker
            for worker in candidates
            if worker.inflight < worker.config.max_concurrency
        ]
        if not available:
            return None

        match self.config.policy:
            case RoutingPolicy.ROUND_ROBIN:
                worker = min(
                    available,
                    key=lambda item: (
                        (item.index - self._round_robin) % len(self.workers)
                    ),
                )
                self._round_robin = (worker.index + 1) % len(self.workers)
            case RoutingPolicy.LEAST_INFLIGHT:
                worker = min(available, key=lambda item: item.inflight)
            case RoutingPolicy.LEAST_ESTIMATED_WORK:
                worker = min(available, key=lambda item: item.estimated_work)
            case RoutingPolicy.FIXED:
                worker = available[0]

        worker.inflight += 1
        worker.estimated_work += work
        return Reservation(self, worker, work)

    async def acquire(self, model: str, work: int) -> Reservation:
        matching = [worker for worker in self.workers if worker.config.model == model]
        if not matching:
            raise RoutingError(404, "unknown_model", "Unknown model")
        compatible = [
            worker for worker in matching if worker.config.context_tokens >= work
        ]
        if not compatible:
            raise RoutingError(
                400,
                "context_exceeded",
                "Estimated context exceeds all matching workers",
            )
        if not any(worker.healthy for worker in compatible):
            raise RoutingError(
                503, "worker_unavailable", "No compatible worker is available"
            )
        if not self._tickets:
            reservation = self._reserve(compatible, work)
            if reservation is not None:
                return reservation
        if len(self._tickets) >= self.config.queue_capacity:
            raise RoutingError(429, "queue_full", "The worker queue is full")

        ticket = object()
        self._tickets.append(ticket)
        try:
            async with asyncio.timeout(self.config.queue_timeout):
                while True:
                    if self._tickets[0] is ticket:
                        reservation = self._reserve(compatible, work)
                        if reservation is not None:
                            return reservation
                    await self._changed.wait()
        except TimeoutError as exc:
            raise RoutingError(
                504, "queue_expired", "The request expired in the worker queue"
            ) from exc
        finally:
            self._tickets.remove(ticket)
            self.notify_change()
