from collections import Counter
from dataclasses import dataclass, field
from enum import StrEnum


class CircuitState(StrEnum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half-open"


@dataclass(slots=True)
class CircuitBreaker:
    threshold: int
    cooldown: float
    state: CircuitState = CircuitState.CLOSED
    failures: int = 0
    retry_at: float = 0.0

    def failed(self, now: float, *, force: bool = False) -> None:
        if self.state == CircuitState.OPEN:
            return
        self.failures += 1
        if (
            force
            or self.state == CircuitState.HALF_OPEN
            or self.failures >= self.threshold
        ):
            self.state = CircuitState.OPEN
            self.retry_at = now + self.cooldown

    def probe(self, healthy: bool, now: float) -> None:
        if self.state == CircuitState.OPEN and healthy and now >= self.retry_at:
            self.state = CircuitState.HALF_OPEN
        elif self.state == CircuitState.HALF_OPEN and not healthy:
            self.failed(now)

    def succeeded(self, trial: bool) -> None:
        if self.state == CircuitState.CLOSED or (
            self.state == CircuitState.HALF_OPEN and trial
        ):
            self.state = CircuitState.CLOSED
            self.failures = 0


class Outcome(StrEnum):
    COMPLETED = "completed"
    REJECTED = "rejected"
    EXPIRED = "expired"
    FAILED = "failed"
    CANCELLED = "cancelled"


@dataclass(slots=True)
class RequestStats:
    requests: int = 0
    attempts: int = 0
    outcomes: Counter[Outcome] = field(default_factory=Counter)

    def begin(self) -> "RequestTrace":
        self.requests += 1
        return RequestTrace(self)


@dataclass(slots=True)
class RequestTrace:
    stats: RequestStats
    outcome: Outcome | None = None
    attempts: int = 0

    def attempt(self) -> None:
        self.attempts += 1
        self.stats.attempts += 1

    def finish(self, outcome: Outcome) -> None:
        if self.outcome is None:
            self.outcome = outcome
            self.stats.outcomes[outcome] += 1
