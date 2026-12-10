import asyncio

import pytest
from pydantic import ValidationError

from queuepilot.admission import Principal, SLOProfile
from queuepilot.routing import (
    RoutingConfig,
    RoutingError,
    RoutingPolicy,
    WorkerConfig,
    WorkerRegistry,
)
from queuepilot.scheduling import (
    DispatchObservation,
    QueueObservation,
    QueuePolicy,
    SchedulingTrace,
)


def config(*, capacity: int = 2, timeout: float = 1.0) -> RoutingConfig:
    return RoutingConfig(
        workers=(
            WorkerConfig(
                id="a",
                endpoint="http://127.0.0.1:8001",
                model="test",
                max_concurrency=1,
            ),
        ),
        queue_capacity=capacity,
        queue_timeout=timeout,
    )


@pytest.mark.parametrize(
    "endpoint",
    [
        "https://127.0.0.1:8001",
        "http://localhost:8001",
        "http://127.0.0.2:8001",
        "http://127.0.0.1:65536",
        "http://127.0.0.1:8001/path",
        "http://127.0.0.1:8001@localhost:8002",
        "http://127.0.0.1:8001?x=1",
        "http://127.0.0.1:8001\n",
    ],
)
def test_only_explicit_loopback_worker_endpoints_are_accepted(endpoint: str) -> None:
    with pytest.raises(ValidationError):
        WorkerConfig(id="a", endpoint=endpoint, model="test")


def test_worker_ids_endpoints_and_capacity_are_validated() -> None:
    first = config().workers[0]
    with pytest.raises(ValidationError, match="IDs must be unique"):
        RoutingConfig(
            workers=(
                first,
                first.model_copy(update={"endpoint": "http://127.0.0.1:8002"}),
            )
        )
    with pytest.raises(ValidationError, match="endpoints must be unique"):
        RoutingConfig(workers=(first, first.model_copy(update={"id": "b"})))
    with pytest.raises(ValidationError):
        WorkerConfig(id="a", endpoint=first.endpoint, model="test", max_concurrency=0)


def test_calibrated_slack_order_can_run_without_feasibility_rejection() -> None:
    async def run() -> None:
        policy = config().model_copy(update={"queue_policy": QueuePolicy.SLACK_FAIR})
        who = Principal(profile=SLOProfile(id="interactive", deadline_seconds=5))
        standard = WorkerRegistry(policy)
        standard.set_health(standard.workers[0], True)
        with pytest.raises(RoutingError) as error:
            standard.submit("test", 1, who, predicted_seconds=10)
        assert error.value.code == "deadline_infeasible"

        controlled = WorkerRegistry(
            policy.model_copy(update={"reject_infeasible": False})
        )
        controlled.set_health(controlled.workers[0], True)
        active = await controlled.acquire("test", 1, who, predicted_seconds=0.1)
        short = controlled.submit("test", 1, who, predicted_seconds=0.1)
        long = controlled.submit("test", 1, who, predicted_seconds=10)
        active.release()
        assert long.ready.done() and not short.ready.done()
        controlled.cancel(long)
        controlled.cancel(short)
        assert controlled.admitted == controlled.estimated_work == 0

    asyncio.run(run())


def test_scheduler_observes_bypassed_work_before_reserving_the_slot() -> None:
    now = 10.0

    async def run() -> None:
        nonlocal now
        policy = config(capacity=3).model_copy(
            update={"queue_policy": QueuePolicy.SLACK_FAIR, "reject_infeasible": False}
        )
        who = Principal(profile=SLOProfile(id="interactive", deadline_seconds=5))
        registry = WorkerRegistry(policy, clock=lambda: now)
        worker = registry.workers[0]
        registry.set_health(worker, True)

        active = registry.submit(
            "test", 1, who, predicted_seconds=0.75, scheduling=SchedulingTrace()
        )
        viable_trace, late_trace = SchedulingTrace(), SchedulingTrace()
        now += 0.25
        viable = registry.submit(
            "test", 1, who, predicted_seconds=1, scheduling=viable_trace
        )
        late = registry.submit(
            "test", 1, who, predicted_seconds=6, scheduling=late_trace
        )
        cancelled_trace = SchedulingTrace()
        cancelled = registry.submit(
            "test", 1, who, predicted_seconds=0.25, scheduling=cancelled_trace
        )
        registry.cancel(cancelled)
        assert cancelled_trace.queued is not None and cancelled_trace.dispatch is None
        assert late_trace.queued is not None
        assert late_trace.queued.predicted_worker_wait_seconds == 0.5
        assert late_trace.queued.predicted_finish_margin_seconds == -1.5
        assert late_trace.dispatch is None

        now += 0.5
        registry.cancel(active)
        assert late_trace.dispatch == DispatchObservation("a", 0.5, -1.5, 3.5, False)
        assert late.ready.done() and not viable.ready.done()

        # A pending ticket that expires receives no dispatch observation.
        now += 0.5
        registry.cancel(late)
        assert viable_trace.dispatch is None and viable_trace.queued is not None
        error = viable.ready.result()
        assert isinstance(error, RoutingError) and error.code == "queue_expired"
        registry.cancel(viable)
        assert registry.admitted == registry.estimated_work == worker.inflight == 0
        assert worker.predicted_finishes == {}

    asyncio.run(run())


def test_scheduler_trace_keeps_first_reservation_and_moves_retry_prediction() -> None:
    now = 10.0

    async def run() -> None:
        nonlocal now
        first = config().workers[0]
        second = first.model_copy(
            update={"id": "b", "endpoint": "http://127.0.0.1:8002"}
        )
        registry = WorkerRegistry(
            RoutingConfig(workers=(first, second)), clock=lambda: now
        )
        for worker in registry.workers:
            registry.set_health(worker, True)
        trace = SchedulingTrace()
        reservation = await registry.acquire(
            "test", 1, predicted_seconds=2, scheduling=trace
        )
        assert trace.dispatch == DispatchObservation("a", 0, None, None, False)
        now += 0.5
        alternate = registry.retry(reservation)
        assert alternate is not None and alternate.worker.config.id == "b"
        assert trace.dispatch == DispatchObservation("a", 0, None, None, False)
        assert reservation.worker.predicted_finishes == {}
        assert alternate.worker.predicted_wait(now) == 2
        reservation.release()
        assert registry.admitted == 1
        alternate.release()
        assert registry.admitted == 0
        assert alternate.worker.predicted_finishes == {}

    asyncio.run(run())


@pytest.mark.parametrize(
    ("policy", "order"),
    [
        (QueuePolicy.EDF, (1, 2, 0)),
        (QueuePolicy.LEAST_SLACK, (0, 1, 2)),
    ],
)
def test_global_deadline_policy_orders_across_tenants(
    policy: QueuePolicy, order: tuple[int, ...]
) -> None:
    async def run() -> None:
        registry = WorkerRegistry(
            config(capacity=3).model_copy(update={"queue_policy": policy}),
            clock=lambda: 10.0,
        )
        registry.set_health(registry.workers[0], True)
        active = registry.submit("test", 1)
        tickets = [
            registry.submit(
                "test",
                1,
                Principal(
                    tenant=tenant,
                    profile=SLOProfile(id="test", deadline_seconds=deadline),
                ),
                predicted_seconds=service,
            )
            for tenant, deadline, service in (
                ("a", 4.0, 3.5),
                ("b", 2.0, 1.0),
                ("a", 2.0, 1.0),
            )
        ]
        registry.cancel(active)
        for index in order:
            ticket = tickets[index]
            assert ticket.ready.done()
            registry.cancel(ticket)
        assert registry.admitted == registry.estimated_work == 0

    asyncio.run(run())


@pytest.mark.parametrize(
    ("older_service", "newer_service", "newer_deadline", "delay", "newer_first"),
    [
        (2.125, 1.75, 2.0, 0.0, True),  # The positive band boundary is feasible.
        (2.25, 2.125, 2.0, 0.0, True),  # The negative boundary is likely infeasible.
        (3.0, 1.0, 2.0, 0.0, True),  # Predicted-late work remains eligible.
        (3.0, 1.0, 2.0, 1.0, False),  # Aging wins while the oldest remains eligible.
        (2.0, None, 2.0, 0.0, False),  # Unknown service falls back to FIFO.
        (1.0, 1.0, 2.0, 0.0, False),  # Identical scores retain arrival order.
        (1.75, 3.0, 3.375, 0.0, True),  # Relative urgency ranks ahead of raw margin.
    ],
)
def test_deadline_fair_orders_tiers_with_aging_and_fallback(
    older_service: float,
    newer_service: float | None,
    newer_deadline: float,
    delay: float,
    newer_first: bool,
) -> None:
    now = 10.0

    async def run() -> None:
        nonlocal now
        routing = config(timeout=2.0).model_copy(
            update={
                "queue_policy": QueuePolicy.DEADLINE_FAIR,
                "deadline_fair_uncertainty_seconds": 0.25,
            }
        )
        who = Principal(profile=SLOProfile(id="test", deadline_seconds=2.0))
        registry = WorkerRegistry(routing, clock=lambda: now)
        registry.set_health(registry.workers[0], True)
        active = registry.submit("test", 1)
        older = registry.submit("test", 1, who, predicted_seconds=older_service)
        newer = registry.submit(
            "test",
            1,
            Principal(profile=SLOProfile(id="test", deadline_seconds=newer_deadline)),
            predicted_seconds=newer_service,
        )
        now += delay
        registry.cancel(active)
        chosen, waiting = (newer, older) if newer_first else (older, newer)
        assert chosen.ready.done() and not waiting.ready.done()
        registry.cancel(chosen)
        assert waiting.ready.done()
        registry.cancel(waiting)
        assert registry.admitted == registry.estimated_work == 0

    asyncio.run(run())


def test_deadline_fair_retains_weighted_tenant_rounds_during_aging() -> None:
    now = 10.0

    async def run() -> None:
        nonlocal now
        routing = config(capacity=9, timeout=3).model_copy(
            update={"queue_policy": QueuePolicy.DEADLINE_FAIR, "deficit_quantum": 4}
        )
        profile = SLOProfile(id="test", deadline_seconds=5)
        tenant_a, tenant_b = (
            Principal("a", 1, profile=profile),
            Principal("b", 2, profile=profile),
        )
        registry = WorkerRegistry(routing, clock=lambda: now)
        registry.set_health(registry.workers[0], True)
        active = registry.submit("test", 4)
        tickets = [
            registry.submit(
                "test", 4, tenant, predicted_seconds=1, scheduling=SchedulingTrace()
            )
            for tenant in (tenant_a, tenant_b, tenant_b) * 3
        ]
        now += 1.0
        registry.cancel(active)
        assert tickets[0].scheduling == SchedulingTrace(
            queued=QueueObservation(None, None),
            dispatch=DispatchObservation("a", 1.0, 3.0, 3.0, True),
        )
        for index, ticket in enumerate(tickets):
            assert ticket.ready.done()
            assert not any(other.ready.done() for other in tickets[index + 1 :])
            registry.cancel(ticket)
        assert registry.admitted == registry.estimated_work == 0

    asyncio.run(run())


def test_waiting_dispatch_is_bounded_and_fifo() -> None:
    async def check() -> None:
        registry = WorkerRegistry(config())
        worker = registry.workers[0]
        registry.set_health(worker, True)
        first = await registry.acquire("test", 10)
        older = asyncio.create_task(registry.acquire("test", 12))
        await asyncio.sleep(0)
        newer = asyncio.create_task(registry.acquire("test", 20))
        await asyncio.sleep(0)

        with pytest.raises(RoutingError) as rejected:
            await registry.acquire("test", 2)
        assert rejected.value.status == 429
        assert worker.inflight == 1
        first.release()
        older_lease = await older
        assert worker.estimated_work == 12
        assert not newer.done()
        older_lease.release()
        newer_lease = await newer
        assert worker.estimated_work == 20
        newer_lease.release()
        newer_lease.release()
        assert worker.inflight == worker.estimated_work == 0

    asyncio.run(check())


@pytest.mark.parametrize("policy", [QueuePolicy.FIFO, QueuePolicy.DEADLINE_FAIR])
def test_cancelled_and_expired_waiters_leave_queue_capacity(
    policy: QueuePolicy,
) -> None:
    async def check() -> None:
        registry = WorkerRegistry(
            config(capacity=1, timeout=0.01).model_copy(update={"queue_policy": policy})
        )
        registry.set_health(registry.workers[0], True)
        lease = await registry.acquire("test", 1)
        cancelled = asyncio.create_task(registry.acquire("test", 1))
        await asyncio.sleep(0)
        cancelled.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cancelled
        for _ in range(2):
            with pytest.raises(RoutingError) as expired:
                await registry.acquire("test", 1)
            assert expired.value.code == "queue_expired"
        lease.release()
        (await registry.acquire("test", 1)).release()
        assert registry.workers[0].inflight == 0

    asyncio.run(check())


def test_round_robin_advances_across_availability_changes() -> None:
    async def check() -> None:
        a = config().workers[0]
        b = a.model_copy(update={"id": "b", "endpoint": "http://127.0.0.1:8002"})
        c = a.model_copy(update={"id": "c", "endpoint": "http://127.0.0.1:8003"})
        registry = WorkerRegistry(
            RoutingConfig(workers=(a, b, c), policy=RoutingPolicy.ROUND_ROBIN)
        )
        for worker in registry.workers:
            registry.set_health(worker, True)
        for unavailable, expected in [(None, "a"), (1, "c"), (None, "a"), (None, "b")]:
            registry.set_health(registry.workers[1], unavailable is None)
            lease = await registry.acquire("test", 1)
            assert lease.worker.config.id == expected
            lease.release()

    asyncio.run(check())
