from collections import deque
from dataclasses import dataclass
from enum import StrEnum


class QueuePolicy(StrEnum):
    FIFO = "fifo"
    WEIGHTED_DRR = "weighted-drr"
    SLACK_FAIR = "slack-fair"
    EDF = "edf"
    LEAST_SLACK = "least-slack"
    DEADLINE_FAIR = "deadline-fair"


class OverloadPolicy(StrEnum):
    DEFER = "defer"
    REJECT = "reject"
    SHED_BACKGROUND = "shed-background"


@dataclass(frozen=True, slots=True)
class QueueObservation:
    predicted_worker_wait_seconds: float | None
    predicted_finish_margin_seconds: float | None


@dataclass(frozen=True, slots=True)
class DispatchObservation:
    worker: str
    queue_wait_seconds: float
    predicted_finish_margin_seconds: float | None
    best_alternative_margin_seconds: float | None
    competing_tenants: bool | None = None


@dataclass(slots=True)
class SchedulingTrace:
    queued: QueueObservation | None = None
    dispatch: DispatchObservation | None = None


@dataclass(frozen=True, slots=True)
class Cost:
    work: int
    weight: int


class DeficitRoundRobin:
    def __init__(self, quantum: int) -> None:
        self.quantum = quantum
        self.deficits: dict[str, int] = {}
        self._active: deque[str] = deque()
        self._credited = False

    def add(self, tenant: str) -> None:
        if tenant not in self.deficits:
            self.deficits[tenant] = 0
            self._active.append(tenant)

    def remove(self, tenant: str) -> None:
        if self._active[0] == tenant:
            self._credited = False
        self._active.remove(tenant)
        del self.deficits[tenant]

    def _round(self, candidates: dict[str, Cost]) -> str | None:
        for _ in range(len(self._active)):
            tenant = self._active[0]
            candidate = candidates.get(tenant)
            if candidate is not None:
                if not self._credited:
                    self.deficits[tenant] += self.quantum * candidate.weight
                if self.deficits[tenant] >= candidate.work:
                    self.deficits[tenant] -= candidate.work
                    self._credited = True
                    return tenant
            self._active.rotate(-1)
            self._credited = False
        return None

    def choose(self, candidates: dict[str, Cost]) -> str | None:
        if not candidates:
            return None
        chosen = self._round(candidates)
        if chosen is not None:
            return chosen
        # Skip full rounds in which no eligible request could accumulate enough credit.
        skipped_rounds = min(
            (cost.work - self.deficits[tenant] - 1) // (self.quantum * cost.weight)
            for tenant, cost in candidates.items()
        )
        for tenant, cost in candidates.items():
            self.deficits[tenant] += skipped_rounds * self.quantum * cost.weight
        return self._round(candidates)
