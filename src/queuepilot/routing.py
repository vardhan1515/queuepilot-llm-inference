import asyncio
import math
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Literal, Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from queuepilot.admission import AccessConfig, Principal
from queuepilot.protocol import MOCK_CONTEXT_TOKENS, MODEL
from queuepilot.reliability import CircuitBreaker, CircuitState
from queuepilot.scheduling import (
    Cost,
    DeficitRoundRobin,
    DispatchObservation,
    OverloadPolicy,
    QueueObservation,
    QueuePolicy,
    SchedulingTrace,
)


class RoutingPolicy(StrEnum):
    FIXED = "fixed"
    ROUND_ROBIN = "round-robin"
    LEAST_INFLIGHT = "least-inflight"
    LEAST_ESTIMATED_WORK = "least-estimated-work"


class WorkerBackend(StrEnum):
    MOCK = "mock"
    LLAMA_CPP = "llama.cpp"


class WorkerConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str = Field(pattern=r"^[A-Za-z0-9._-]{1,64}$")
    endpoint: str = Field(pattern=r"^http://127\.0\.0\.1:[1-9][0-9]{0,4}$")
    model: str = Field(min_length=1)
    backend: WorkerBackend = WorkerBackend.MOCK
    context_tokens: int = Field(default=MOCK_CONTEXT_TOKENS, ge=1, strict=True)
    max_concurrency: int = Field(default=128, ge=1, strict=True)
    replay_safe_overload: bool = False

    @property
    def health_path(self) -> str:
        return "/health" if self.backend == WorkerBackend.LLAMA_CPP else "/health/ready"

    @model_validator(mode="after")
    def validate_replay_contract(self) -> Self:
        if self.backend != WorkerBackend.MOCK and self.replay_safe_overload:
            raise ValueError(
                "explicit overload replay is supported by the QueuePilot mock only"
            )
        return self

    @field_validator("endpoint")
    @classmethod
    def validate_port(cls, endpoint: str) -> str:
        if int(endpoint.rsplit(":", 1)[1]) > 65535:
            raise ValueError("worker port must be between 1 and 65535")
        return endpoint


class RoutingConfig(BaseModel):
    model_config = ConfigDict(
        extra="forbid", frozen=True, allow_inf_nan=False, hide_input_in_errors=True
    )

    workers: tuple[WorkerConfig, ...] = Field(min_length=1)
    policy: RoutingPolicy = RoutingPolicy.FIXED
    queue_capacity: int = Field(default=32, ge=0, strict=True)
    queue_timeout: float = Field(default=2.0, gt=0)
    queue_policy: QueuePolicy = QueuePolicy.FIFO
    overload: OverloadPolicy = OverloadPolicy.DEFER
    max_admitted: int | None = Field(default=None, ge=1, strict=True)
    max_work: int | None = Field(default=None, ge=1, strict=True)
    deficit_quantum: int = Field(default=16, ge=1, strict=True)
    fairness_cost: Literal["estimated-work", "requests"] = "estimated-work"
    prediction_max_age: float = Field(default=30.0, gt=0)
    deadline_fair_max_wait_seconds: float = Field(default=1.0, gt=0)
    deadline_fair_uncertainty_seconds: float = Field(default=0.0, ge=0)
    reject_infeasible: bool = True
    breaker_failures: int = Field(default=2, ge=1, strict=True)
    breaker_cooldown: float = Field(default=1.0, gt=0)
    access: AccessConfig | None = None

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
    def __init__(
        self, status: int, code: str, message: str, retry_after: int | None = None
    ) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.retry_after = retry_after


@dataclass(slots=True)
class Worker:
    config: WorkerConfig
    index: int
    circuit: CircuitBreaker
    healthy: bool = False
    draining: bool = False
    inflight: int = 0
    estimated_work: int = 0
    seconds_per_unit: float | None = None
    measured_at: float = 0.0
    predicted_finishes: dict["Ticket", float] = field(default_factory=dict)

    @property
    def eligible(self) -> bool:
        return (
            self.healthy
            and not self.draining
            and self.circuit.state != CircuitState.OPEN
        )

    @property
    def available(self) -> bool:
        slots = (
            1
            if self.circuit.state == CircuitState.HALF_OPEN
            else self.config.max_concurrency
        )
        return self.eligible and self.inflight < slots

    def observe(self, work: int, duration: float, now: float) -> None:
        sample = duration / work
        prior = self.seconds_per_unit
        self.seconds_per_unit = (
            sample if prior is None else 0.25 * sample + 0.75 * prior
        )
        self.measured_at = now

    def predicted_wait(self, now: float) -> float | None:
        if self.available:
            return 0.0
        if self.predicted_finishes and len(self.predicted_finishes) == self.inflight:
            return max(0.0, min(self.predicted_finishes.values()) - now)
        return None


@dataclass(eq=False, slots=True)
class Ticket:
    who: Principal
    work: int
    compatible: list[Worker]
    deadline: float | None
    expires: float
    ready: asyncio.Future["Reservation | RoutingError"]
    predicted_seconds: float | None = None
    scheduling: SchedulingTrace | None = None
    enqueued_at: float | None = None

    def predicted_finish_margin(self, now: float, wait: float) -> float | None:
        if self.deadline is None or self.predicted_seconds is None:
            return None
        return self.deadline - now - wait - self.predicted_seconds


@dataclass(slots=True)
class Reservation:
    registry: "WorkerRegistry"
    worker: Worker
    ticket: Ticket
    started: float
    trial: bool
    released: bool = False

    @property
    def deadline(self) -> float | None:
        return self.ticket.deadline

    def succeed(self) -> None:
        now = self.registry.now()
        self.worker.observe(self.ticket.work, now - self.started, now)
        self.worker.circuit.succeeded(self.trial)

    def failed(self, *, unreachable: bool = False) -> None:
        was_eligible = self.worker.eligible
        self.worker.circuit.failed(self.registry.now(), force=unreachable)
        if unreachable:
            self.worker.healthy = False
        if self.worker.eligible != was_eligible:
            self.registry.dispatch()

    def release(self) -> None:
        if not self.released:
            self._release_slot()
            self.registry.refund(self.ticket)
            self.registry.dispatch()

    def _release_slot(self) -> None:
        self.released = True
        self.worker.inflight -= 1
        self.worker.estimated_work -= self.ticket.work
        if self.ticket.scheduling is not None:
            self.worker.predicted_finishes.pop(self.ticket, None)


class WorkerRegistry:
    """Admission, queue ordering, and worker slots owned by one asyncio event loop."""

    def __init__(
        self, config: RoutingConfig, clock: Callable[[], float] | None = None
    ) -> None:
        self.config = config
        self._clock = clock
        self.workers = tuple(
            Worker(
                worker,
                index,
                CircuitBreaker(config.breaker_failures, config.breaker_cooldown),
            )
            for index, worker in enumerate(config.workers)
        )
        self._round_robin = 0
        self._queued: list[Ticket] = []
        self._drr = DeficitRoundRobin(config.deficit_quantum)
        self.admitted = 0
        self.estimated_work = 0
        self.tenant_counts: dict[str, int] = {}

    @property
    def queue_depth(self) -> int:
        return len(self._queued)

    def now(self) -> float:
        return (
            self._clock()
            if self._clock is not None
            else asyncio.get_running_loop().time()
        )

    def set_health(self, worker: Worker, healthy: bool) -> None:
        before = worker.eligible
        worker.healthy = healthy
        worker.circuit.probe(healthy, self.now())
        if worker.eligible != before:
            self.dispatch()

    def drain(self, worker: Worker, value: bool) -> None:
        worker.draining = value
        self.dispatch()

    def retry(self, first: Reservation) -> Reservation | None:
        # An immediate replay must respect existing queue order and keep the admission charge.
        if self._queued:
            return None
        alternatives = [
            worker
            for worker in self._available(first.ticket)
            if worker is not first.worker
        ]
        if not alternatives:
            return None
        first._release_slot()
        return self._reserve(first.ticket, alternatives, self.now())

    def _reserve(
        self, ticket: Ticket, available: list[Worker], now: float
    ) -> Reservation:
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

        if ticket.scheduling is not None:
            if ticket.scheduling.dispatch is None:
                alternatives = (
                    margin
                    for other in self._queued
                    if other.who.tenant == ticket.who.tenant and self._available(other)
                    if (margin := other.predicted_finish_margin(now, 0)) is not None
                )
                ticket.scheduling.dispatch = DispatchObservation(
                    worker.config.id,
                    now - ticket.enqueued_at if ticket.enqueued_at is not None else 0.0,
                    ticket.predicted_finish_margin(now, 0),
                    max(alternatives, default=None),
                    ticket.enqueued_at is not None
                    and any(
                        other.who.tenant != ticket.who.tenant for other in self._queued
                    ),
                )
            if ticket.predicted_seconds is not None:
                worker.predicted_finishes[ticket] = now + ticket.predicted_seconds
        worker.inflight += 1
        worker.estimated_work += ticket.work
        return Reservation(
            self, worker, ticket, now, worker.circuit.state == CircuitState.HALF_OPEN
        )

    @staticmethod
    def _available(ticket: Ticket) -> list[Worker]:
        return [worker for worker in ticket.compatible if worker.available]

    def _predicted_duration(
        self, ticket: Ticket, workers: list[Worker], now: float
    ) -> float | None:
        if not workers:
            return None
        if ticket.predicted_seconds is not None:
            return ticket.predicted_seconds
        estimates = []
        for worker in workers:
            rate = worker.seconds_per_unit
            if (
                rate is None
                or now - worker.measured_at > self.config.prediction_max_age
            ):
                return None
            wait = (
                worker.estimated_work / worker.config.max_concurrency
                if worker.inflight >= worker.config.max_concurrency
                else 0
            )
            estimates.append(rate * (ticket.work + wait))
        return min(estimates)

    def _slack(self, ticket: Ticket, workers: list[Worker], now: float) -> float | None:
        if ticket.deadline is None:
            return None
        duration = self._predicted_duration(ticket, workers, now)
        return ticket.deadline - now - duration if duration is not None else None

    def _overloaded(
        self, code: str, message: str, workers: list[Worker], now: float
    ) -> RoutingError:
        estimates = [
            worker.seconds_per_unit
            * worker.estimated_work
            / worker.config.max_concurrency
            for worker in workers
            if worker.healthy
            and worker.estimated_work
            and worker.seconds_per_unit is not None
            and now - worker.measured_at <= self.config.prediction_max_age
        ]
        return RoutingError(
            429, code, message, max(1, math.ceil(min(estimates))) if estimates else None
        )

    def _charge(self, ticket: Ticket, now: float) -> None:
        count = self.tenant_counts.get(ticket.who.tenant, 0)
        if ticket.who.max_requests is not None and count >= ticket.who.max_requests:
            raise self._overloaded(
                "tenant_limit",
                "The tenant request budget is full",
                ticket.compatible,
                now,
            )
        if (
            self.config.max_admitted is not None
            and self.admitted >= self.config.max_admitted
        ):
            raise self._overloaded(
                "request_budget",
                "The global request budget is full",
                ticket.compatible,
                now,
            )
        if (
            self.config.max_work is not None
            and self.estimated_work + ticket.work > self.config.max_work
        ):
            raise self._overloaded(
                "work_budget",
                "The global estimated work budget would be exceeded",
                ticket.compatible,
                now,
            )
        self.admitted += 1
        self.estimated_work += ticket.work
        self.tenant_counts[ticket.who.tenant] = count + 1

    def refund(self, ticket: Ticket) -> None:
        self.admitted -= 1
        self.estimated_work -= ticket.work
        tenant = ticket.who.tenant
        count = self.tenant_counts[tenant]
        if count == 1:
            del self.tenant_counts[tenant]
        else:
            self.tenant_counts[tenant] = count - 1

    def _remove(self, ticket: Ticket) -> None:
        self._queued.remove(ticket)
        if not any(item.who.tenant == ticket.who.tenant for item in self._queued):
            self._drr.remove(ticket.who.tenant)

    def _global_deadline_candidate(
        self, now: float, policy: QueuePolicy
    ) -> Ticket | None:
        ranked = []
        for ticket in self._queued:
            if not (workers := self._available(ticket)):
                continue
            urgency = (
                ticket.deadline
                if policy == QueuePolicy.EDF
                else self._slack(ticket, workers, now)
            )
            ranked.append((math.inf if urgency is None else urgency, ticket))
        if ranked:
            return min(ranked, key=lambda item: item[0])[1]
        return None

    def _deadline_fair_candidate(
        self, available: list[tuple[Ticket, list[Worker]]], now: float
    ) -> Ticket:
        oldest = available[0][0]
        assert oldest.enqueued_at is not None
        if now - oldest.enqueued_at >= self.config.deadline_fair_max_wait_seconds:
            return oldest

        band = self.config.deadline_fair_uncertainty_seconds
        ranked = []
        for ticket, workers in available:
            service = self._predicted_duration(ticket, workers, now)
            if ticket.deadline is None or service is None:
                return oldest
            margin = ticket.deadline - now - service
            if margin >= band:
                tier = 0
            elif margin > -band:
                tier = 1
            else:
                tier = 2
            ranked.append((tier, margin / max(service, 1e-9), ticket))
        return min(ranked, key=lambda item: (item[0], item[1]))[2]

    def _next(self, now: float) -> Ticket | None:
        policy = self.config.queue_policy
        if policy == QueuePolicy.FIFO:
            return self._queued[0] if self._available(self._queued[0]) else None
        if policy in (QueuePolicy.EDF, QueuePolicy.LEAST_SLACK):
            return self._global_deadline_candidate(now, policy)

        tenants: dict[str, list[Ticket]] = {}
        for ticket in self._queued:
            tenants.setdefault(ticket.who.tenant, []).append(ticket)
        candidates = {}
        for tenant, tickets in tenants.items():
            if policy == QueuePolicy.WEIGHTED_DRR:
                if self._available(tickets[0]):
                    candidates[tenant] = tickets[0]
                continue
            available = [
                (ticket, workers)
                for ticket in tickets
                if (workers := self._available(ticket))
            ]
            if not available:
                continue
            if policy == QueuePolicy.DEADLINE_FAIR:
                candidates[tenant] = self._deadline_fair_candidate(available, now)
                continue
            ranked = [
                (ticket, self._slack(ticket, workers, now))
                for ticket, workers in available
            ]
            # Unknown samples retain arrival order for this tenant.
            candidates[tenant] = (
                ranked[0]
                if any(slack is None for _, slack in ranked)
                else min(
                    ranked,
                    key=lambda item: item[1] if item[1] is not None else math.inf,
                )
            )[0]
        chosen = self._drr.choose(
            {
                tenant: Cost(
                    ticket.work if self.config.fairness_cost == "estimated-work" else 1,
                    ticket.who.weight,
                )
                for tenant, ticket in candidates.items()
            }
        )
        return candidates[chosen] if chosen is not None else None

    def dispatch(self) -> None:
        if not self._queued:
            return
        now = self.now()
        for ticket in tuple(self._queued):
            error = None
            healthy = [worker for worker in ticket.compatible if worker.eligible]
            if now >= ticket.expires:
                error = RoutingError(
                    504, "queue_expired", "The request expired in the worker queue"
                )
            elif not healthy:
                error = RoutingError(
                    503, "worker_unavailable", "No compatible worker is available"
                )
            elif (
                self.config.reject_infeasible
                and self.config.queue_policy == QueuePolicy.SLACK_FAIR
            ):
                slack = self._slack(ticket, healthy, now)
                if slack is not None and slack < 0:
                    error = RoutingError(
                        429,
                        "deadline_infeasible",
                        "Estimated work exceeds remaining SLO slack",
                    )
            if error is not None:
                self._remove(ticket)
                ticket.ready.set_result(error)
        while self._queued and (selected := self._next(now)) is not None:
            self._remove(selected)
            selected.ready.set_result(
                self._reserve(selected, self._available(selected), now)
            )

    def submit(
        self,
        model: str,
        work: int,
        who: Principal = Principal(),
        *,
        on_queued: Callable[[], None] | None = None,
        predicted_seconds: float | None = None,
        scheduling: SchedulingTrace | None = None,
    ) -> Ticket:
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
        healthy = [worker for worker in compatible if worker.eligible]
        if not healthy:
            raise RoutingError(
                503, "worker_unavailable", "No compatible worker is available"
            )
        loop = asyncio.get_running_loop()
        now = self.now()
        deadline = now + who.profile.deadline_seconds if who.profile else None
        expires = now + self.config.queue_timeout
        if deadline is not None:
            expires = min(expires, deadline)
        ticket = Ticket(
            who,
            work,
            compatible,
            deadline,
            expires,
            loop.create_future(),
            predicted_seconds,
            scheduling,
        )
        if (
            self.config.reject_infeasible
            and self.config.queue_policy == QueuePolicy.SLACK_FAIR
        ):
            slack = self._slack(ticket, healthy, now)
            if slack is not None and slack < 0:
                raise RoutingError(
                    429,
                    "deadline_infeasible",
                    "Estimated work exceeds remaining SLO slack",
                )
        self._charge(ticket, now)
        try:
            if not self._queued and (available := self._available(ticket)):
                ticket.ready.set_result(self._reserve(ticket, available, now))
                return ticket
            if self.config.overload == OverloadPolicy.REJECT:
                raise self._overloaded(
                    "at_capacity", "No immediate dispatch capacity", compatible, now
                )
            if (
                self.config.overload == OverloadPolicy.SHED_BACKGROUND
                and who.profile
                and who.profile.background
            ):
                raise self._overloaded(
                    "background_shed",
                    "Background requests cannot wait under load",
                    compatible,
                    now,
                )
            if len(self._queued) >= self.config.queue_capacity:
                raise self._overloaded(
                    "queue_full", "The worker queue is full", compatible, now
                )
            ticket.enqueued_at = now
            if scheduling is not None:
                wait = min(
                    (
                        value
                        for worker in healthy
                        if (value := worker.predicted_wait(now)) is not None
                    ),
                    default=None,
                )
                scheduling.queued = QueueObservation(
                    wait,
                    ticket.predicted_finish_margin(now, wait)
                    if wait is not None
                    else None,
                )
            self._queued.append(ticket)
            if on_queued is not None:
                on_queued()
            self._drr.add(who.tenant)
            self.dispatch()
        except RoutingError:
            self.refund(ticket)
            raise
        return ticket

    def cancel(self, ticket: Ticket) -> None:
        if ticket in self._queued:
            self._remove(ticket)
        if ticket.ready.done() and isinstance(
            granted := ticket.ready.result(), Reservation
        ):
            granted.release()
        else:
            self.refund(ticket)
            self.dispatch()

    async def acquire(
        self,
        model: str,
        work: int,
        who: Principal = Principal(),
        *,
        on_queued: Callable[[], None] | None = None,
        predicted_seconds: float | None = None,
        scheduling: SchedulingTrace | None = None,
    ) -> Reservation:
        ticket = self.submit(
            model,
            work,
            who,
            on_queued=on_queued,
            predicted_seconds=predicted_seconds,
            scheduling=scheduling,
        )
        transferred = False
        try:
            async with asyncio.timeout_at(ticket.expires):
                result = await asyncio.shield(ticket.ready)
            if isinstance(result, RoutingError):
                raise result
            transferred = True
            return result
        except TimeoutError as exc:
            raise RoutingError(
                504, "queue_expired", "The request expired in the worker queue"
            ) from exc
        finally:
            if not transferred:
                self.cancel(ticket)
