import asyncio

import pytest

from queuepilot.reliability import CircuitBreaker, CircuitState, Outcome, RequestStats
from queuepilot.routing import RoutingConfig, RoutingError, WorkerConfig, WorkerRegistry


def test_circuit_cooldown_and_half_open_recovery_with_controlled_clock() -> None:
    circuit = CircuitBreaker(threshold=2, cooldown=5)
    circuit.failed(1)
    assert circuit.state == CircuitState.CLOSED
    circuit.failed(2)
    assert circuit.state == CircuitState.OPEN
    circuit.probe(True, 6.9)
    assert circuit.state == CircuitState.OPEN
    circuit.probe(True, 7)
    assert circuit.state == CircuitState.HALF_OPEN
    circuit.succeeded(trial=False)
    assert circuit.state == CircuitState.HALF_OPEN
    circuit.failed(8)
    assert circuit.retry_at == 13
    circuit.probe(True, 13)
    circuit.succeeded(trial=True)
    assert circuit.state == CircuitState.CLOSED
    assert circuit.failures == 0


def test_half_open_limits_inference_to_one_and_draining_preserves_lease() -> None:
    async def check() -> None:
        pool = WorkerRegistry(
            RoutingConfig(
                workers=(
                    WorkerConfig(
                        id="one",
                        endpoint="http://127.0.0.1:8001",
                        model="mock",
                        max_concurrency=4,
                    ),
                ),
                queue_capacity=0,
            )
        )
        worker = pool.workers[0]
        pool.set_health(worker, True)
        worker.circuit.failed(asyncio.get_running_loop().time() - 10, force=True)
        pool.set_health(worker, True)
        trial = await pool.acquire("mock", 2)
        assert trial.trial
        with pytest.raises(RoutingError) as overload:
            await pool.acquire("mock", 2)
        assert overload.value.status == 429
        pool.drain(worker, True)
        assert worker.inflight == 1
        with pytest.raises(RoutingError) as draining:
            await pool.acquire("mock", 1)
        assert draining.value.status == 503
        trial.succeed()
        trial.release()
        pool.drain(worker, False)
        (await pool.acquire("mock", 1)).release()
        assert worker.circuit.state == CircuitState.CLOSED
        assert pool.admitted == worker.inflight == 0

    asyncio.run(check())


def test_terminal_outcome_is_recorded_once() -> None:
    stats = RequestStats()
    trace = stats.begin()
    trace.attempt()
    trace.finish(Outcome.CANCELLED)
    trace.finish(Outcome.COMPLETED)
    assert stats.requests == stats.attempts == 1
    assert stats.outcomes == {Outcome.CANCELLED: 1}
