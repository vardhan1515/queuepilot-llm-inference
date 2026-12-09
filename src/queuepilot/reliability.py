from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Protocol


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


class Observation(Protocol):
    def event(self, name: str) -> None: ...

    def end(self, outcome: Outcome) -> None: ...


@dataclass(slots=True)
class RequestStats:
    requests: int = 0
    attempts: int = 0
    outcomes: Counter[Outcome] = field(default_factory=Counter)
    observe: Callable[[], Observation] | None = None

    def begin(self) -> "RequestTrace":
        self.requests += 1
        return RequestTrace(self, self.observe() if self.observe is not None else None)


@dataclass(slots=True)
class RequestTrace:
    stats: RequestStats
    observation: Observation | None
    outcome: Outcome | None = None
    attempts: int = 0
    content_seen: bool = False

    def event(self, name: str) -> None:
        if self.observation is not None:
            self.observation.event(name)

    def attempt(self) -> None:
        self.attempts += 1
        self.stats.attempts += 1
        self.event("worker.dispatch")

    def first_content(self) -> None:
        if not self.content_seen:
            self.content_seen = True
            self.event("response.first_content")

    def finish(self, outcome: Outcome) -> None:
        if self.outcome is None:
            self.outcome = outcome
            self.stats.outcomes[outcome] += 1
            if self.observation is not None:
                self.observation.end(outcome)
