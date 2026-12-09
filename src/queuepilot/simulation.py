import hashlib
import heapq
import json
import random
from dataclasses import asdict, dataclass, field
from enum import StrEnum
from itertools import count

from queuepilot.admission import Principal, SLOProfile
from queuepilot.protocol import MODEL
from queuepilot.routing import (
    Reservation,
    RoutingConfig,
    RoutingError,
    Ticket,
    WorkerRegistry,
)


class Workload(StrEnum):
    STEADY = "steady"
    BURSTY = "bursty"
    STEP = "step"
    SKEW = "skew"
    WORKER_LOSS = "worker-loss"


@dataclass(frozen=True, slots=True)
class Arrival:
    id: int
    time: float
    tenant: str
    workload: str
    prompt: int
    output: int
    deadline: float
    ttft: float
    background: bool


@dataclass(frozen=True, slots=True)
class WorkloadClass:
    name: str
    prompt: tuple[int, int]
    output: tuple[int, int]
    deadline: float
    ttft: float
    background: bool = False


CLASSES = (
    WorkloadClass("interactive-short", (10, 32), (5, 12), 0.25, 0.12),
    WorkloadClass("interactive-long", (48, 98), (14, 32), 0.45, 0.18),
    WorkloadClass("agent", (28, 90), (10, 28), 0.65, 0.24),
    WorkloadClass("batch", (60, 130), (20, 52), 1.2, 0.55, True),
)


def make_trace(
    seed: int, requests: int, rate: float, workload: Workload
) -> list[Arrival]:
    rng = random.Random(seed)
    trace = []
    now = 0.0
    for index in range(requests):
        if index:
            multiplier = 1.0
            if workload == Workload.BURSTY:
                multiplier = 0.25 if index % 16 < 12 else 3.25
            elif workload == Workload.STEP:
                multiplier = 1.5 if index < requests // 2 else 0.5
            spacing = 1.0 if workload == Workload.STEADY else rng.expovariate(1.0)
            now += spacing * multiplier / rate
        cls = CLASSES[rng.randrange(len(CLASSES))]
        if workload == Workload.SKEW:
            tenant = "a" if rng.random() < 0.85 else "b"
        else:
            tenant = "b" if cls.background else "a" if rng.random() < 0.7 else "b"
        trace.append(
            Arrival(
                index,
                round(now, 8),
                tenant,
                cls.name,
                rng.randint(*cls.prompt),
                rng.randint(*cls.output),
                cls.deadline,
                cls.ttft,
                cls.background,
            )
        )
    return trace


def trace_hash(trace: list[Arrival]) -> str:
    return hashlib.sha256(
        json.dumps(
            [asdict(item) for item in trace], sort_keys=True, separators=(",", ":")
        ).encode()
    ).hexdigest()


@dataclass(frozen=True, slots=True)
class Service:
    prefill_base: float
    prefill_per_word: float
    seconds_per_output: float


SERVICES = (
    Service(0.015, 0.0004, 0.0025),
    Service(0.01, 0.0007, 0.0035),
    Service(0.027, 0.0003, 0.0020),
)
TENANT_WEIGHTS = {"a": 2, "b": 1}


@dataclass(frozen=True, slots=True)
class Record:
    arrival: Arrival
    status: str
    terminal: float
    reason: str | None = None
    dispatch: float | None = None
    first_content: float | None = None
    last_content: float | None = None
    output: int = 0
    worker: str | None = None
    attempts: int = 0
    client_started: float | None = None


@dataclass(order=True, slots=True)
class Event:
    time: float
    priority: int
    order: int
    kind: str = field(compare=False)
    identifier: int = field(compare=False)


@dataclass(slots=True)
class Active:
    reservation: Reservation
    started: float
    first: float
    last: float
    spacing: float


async def simulate(
    trace: list[Arrival],
    config: RoutingConfig,
    *,
    drain: float,
    worker_loss: bool = False,
    enforce_slo: bool = True,
) -> list[Record]:
    # Asyncio futures carry scheduler decisions. All simulated time comes from the event heap.
    now = 0.0
    registry = WorkerRegistry(config, clock=lambda: now)
    for worker in registry.workers:
        registry.set_health(worker, True)
    if not trace:
        return []

    serial = count()
    events: list[Event] = []
    arrivals = {item.id: item for item in trace}
    queued: dict[int, Ticket] = {}
    active: dict[int, Active] = {}
    records: dict[int, Record] = {}
    stop = trace[-1].time + drain

    def schedule(time: float, priority: int, kind: str, identifier: int) -> None:
        heapq.heappush(events, Event(time, priority, next(serial), kind, identifier))

    for item in trace:
        schedule(item.time, 2, "arrival", item.id)
    if worker_loss:
        start = trace[-1].time / 2
        schedule(start, 1, "loss", 0)
        schedule(start + 0.25, 1, "recovery", 0)

    def start_ready() -> None:
        for identifier, ticket in tuple(queued.items()):
            if not ticket.ready.done():
                continue
            del queued[identifier]
            result = ticket.ready.result()
            item = arrivals[identifier]
            if isinstance(result, RoutingError):
                registry.cancel(ticket)
                records[identifier] = Record(
                    item,
                    "expired" if result.status == 504 else "rejected",
                    now,
                    result.code,
                )
                continue
            service = SERVICES[result.worker.index % len(SERVICES)]
            first = now + service.prefill_base + item.prompt * service.prefill_per_word
            last = first + (item.output - 1) * service.seconds_per_output
            active[identifier] = Active(
                result, now, first, last, service.seconds_per_output
            )
            deadline = result.deadline if result.deadline is not None else last
            schedule(min(last, deadline), 0, "completion", identifier)

    def finish(identifier: int, status: str, reason: str | None = None) -> None:
        run = active.pop(identifier)
        item = arrivals[identifier]
        delivered = (
            min(item.output, 1 + int((now - run.first) / run.spacing))
            if now >= run.first
            else 0
        )
        if status == "completed":
            delivered = item.output
            run.reservation.succeed()
        records[identifier] = Record(
            item,
            status,
            now,
            reason,
            run.started,
            run.first if delivered else None,
            run.first + (delivered - 1) * run.spacing if delivered else None,
            delivered,
            run.reservation.worker.config.id,
            1,
        )
        run.reservation.release()

    while events and events[0].time <= stop:
        event = heapq.heappop(events)
        now, identifier = event.time, event.identifier
        if event.kind == "arrival":
            item = arrivals[identifier]
            profile = (
                SLOProfile(
                    id=item.workload,
                    deadline_seconds=item.deadline,
                    background=item.background,
                )
                if enforce_slo
                else None
            )
            who = Principal(item.tenant, TENANT_WEIGHTS[item.tenant], profile=profile)
            try:
                ticket = registry.submit(MODEL, item.prompt + item.output, who)
            except RoutingError as exc:
                records[identifier] = Record(item, "rejected", now, exc.code)
            else:
                queued[identifier] = ticket
                if not ticket.ready.done():
                    schedule(ticket.expires, 1, "queue-tick", identifier)
        elif event.kind == "completion" and identifier in active:
            if now >= active[identifier].last:
                finish(identifier, "completed")
            else:
                finish(identifier, "expired", "slo_deadline")
        elif event.kind == "loss":
            worker = registry.workers[identifier]
            registry.set_health(worker, False)
            for key, run in tuple(active.items()):
                if run.reservation.worker is worker:
                    finish(key, "failed", "worker_loss")
        elif event.kind == "recovery":
            registry.set_health(registry.workers[identifier], True)
        elif event.kind == "queue-tick":
            registry.dispatch()
        start_ready()

    now = stop
    for identifier, ticket in queued.items():
        registry.cancel(ticket)
        records[identifier] = Record(
            arrivals[identifier], "incomplete", now, "drain_ended"
        )
    for identifier in tuple(active):
        finish(identifier, "incomplete", "drain_ended")
    assert registry.admitted == registry.estimated_work == registry.queue_depth == 0
    return [records[item.id] for item in trace]
