import asyncio
import hashlib

import pytest
from pydantic import ValidationError

from queuepilot.admission import (
    AccessConfig,
    AccessError,
    Principal,
    SLOProfile,
    TenantConfig,
    authorize,
)
from queuepilot.routing import RoutingConfig, RoutingError, WorkerConfig, WorkerRegistry
from queuepilot.scheduling import Cost, DeficitRoundRobin, OverloadPolicy, QueuePolicy


def digest(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def test_access_configuration_rejects_overlapping_credentials() -> None:
    key = digest("synthetic-fixture")
    tenant = TenantConfig(id="a", key_sha256=key, max_requests=2, profiles=("fast",))
    with pytest.raises(ValidationError, match="keys must be distinct"):
        AccessConfig(
            admin_sha256=key,
            tenants=(tenant,),
            profiles=(SLOProfile(id="fast", deadline_seconds=1),),
        )
    with pytest.raises(AccessError) as denied:
        authorize(None, [], ["some-tenant"], [])
    assert denied.value.status == 403


def registry(**settings: object) -> WorkerRegistry:
    config = RoutingConfig.model_validate(
        {
            "workers": (
                WorkerConfig(
                    id="mock",
                    endpoint="http://127.0.0.1:8001",
                    model="test",
                    max_concurrency=2,
                ),
            ),
            **settings,
        }
    )
    pool = WorkerRegistry(config)
    pool.set_health(pool.workers[0], True)
    return pool


def test_count_and_work_budgets_admit_exact_limits_and_refund() -> None:
    async def check() -> None:
        pool = registry(max_admitted=2, max_work=12)
        tenant = Principal("a", max_requests=1)
        first = await pool.acquire("test", 5, tenant)
        assert (pool.admitted, pool.estimated_work) == (1, 5)
        for who, work, expected in [
            (tenant, 1, "tenant_limit"),
            (Principal("b"), 8, "work_budget"),
        ]:
            with pytest.raises(RoutingError) as failure:
                await pool.acquire("test", work, who)
            assert failure.value.code == expected
        exact = await pool.acquire("test", 7, Principal("b"))
        assert (pool.admitted, pool.estimated_work) == (2, 12)
        with pytest.raises(RoutingError) as failure:
            await pool.acquire("test", 1, Principal("c"))
        assert failure.value.code == "request_budget"
        first.release()
        exact.release()
        assert (pool.admitted, pool.estimated_work, pool.tenant_counts) == (0, 0, {})

    asyncio.run(check())


@pytest.mark.parametrize(
    "overload", [OverloadPolicy.REJECT, OverloadPolicy.SHED_BACKGROUND]
)
def test_overload_policies_and_estimated_retry_after(overload: OverloadPolicy) -> None:
    async def check() -> None:
        pool = registry(overload=overload)
        head = await pool.acquire("test", 5)
        other = await pool.acquire("test", 5)
        worker = pool.workers[0]
        assert worker.seconds_per_unit is None
        worker.observe(5, 2, asyncio.get_running_loop().time())
        with pytest.raises(RoutingError) as failure:
            await pool.acquire(
                "test",
                1,
                Principal(
                    "b",
                    profile=SLOProfile(id="slow", deadline_seconds=20, background=True),
                ),
            )
        assert failure.value.code == (
            "at_capacity" if overload == OverloadPolicy.REJECT else "background_shed"
        )
        assert failure.value.retry_after == 2
        assert pool.admitted == 2
        head.release()
        other.release()
        assert pool.tenant_counts == {}

    asyncio.run(check())


def test_deficit_round_robin_weights_large_jobs_and_idle_reset() -> None:
    scheduler = DeficitRoundRobin(quantum=4)
    scheduler.add("a")
    scheduler.add("b")
    equal_cost = {"a": Cost(4, 1), "b": Cost(4, 2)}
    assert [scheduler.choose(equal_cost) for _ in range(9)] == ["a", "b", "b"] * 3
    mixed = {"a": Cost(23, 1), "b": Cost(3, 2)}
    chosen = [scheduler.choose(mixed) for _ in range(150)]
    served_a, served_b = chosen.count("a") * 23, chosen.count("b") * 3
    assert served_a > 0
    assert abs(served_b - 2 * served_a) <= 2 * 23
    assert all(value >= 0 for value in scheduler.deficits.values())
    scheduler.remove("a")
    scheduler.add("a")
    assert scheduler.deficits["a"] == 0
    assert scheduler.choose({"a": Cost(100_000, 1)}) == "a"


@pytest.mark.parametrize("fresh", [True, False])
def test_slack_order_and_stale_fallback(fresh: bool) -> None:
    async def check() -> None:
        pool = registry(queue_policy=QueuePolicy.SLACK_FAIR)
        first, second = await pool.acquire("test", 1), await pool.acquire("test", 1)
        now = asyncio.get_running_loop().time()
        pool.workers[0].observe(1, 0.01, now if fresh else now - 60)
        older = asyncio.create_task(
            pool.acquire(
                "test",
                1,
                Principal("a", profile=SLOProfile(id="loose", deadline_seconds=10)),
            )
        )
        await asyncio.sleep(0)
        urgent = asyncio.create_task(
            pool.acquire(
                "test",
                1,
                Principal("a", profile=SLOProfile(id="tight", deadline_seconds=5)),
            )
        )
        await asyncio.sleep(0)
        first.release()
        winner, other = (urgent, older) if fresh else (older, urgent)
        lease = await winner
        assert not other.done()
        lease.release()
        (await other).release()
        second.release()
        assert pool.admitted == pool.estimated_work == 0

    asyncio.run(check())


def test_slack_rejects_only_with_a_fresh_infeasible_prediction() -> None:
    async def check() -> None:
        pool = registry(queue_policy=QueuePolicy.SLACK_FAIR)
        principal = Principal("a", profile=SLOProfile(id="fast", deadline_seconds=1))
        cold = await pool.acquire("test", 2, principal)
        cold.release()
        worker = pool.workers[0]
        now = asyncio.get_running_loop().time()
        worker.observe(2, 4, now)
        worker.observe(2, 8, now)
        assert worker.seconds_per_unit == 2.5
        with pytest.raises(RoutingError) as failure:
            await pool.acquire("test", 2, principal)
        assert failure.value.code == "deadline_infeasible"
        assert pool.estimated_work == 0

    asyncio.run(check())
