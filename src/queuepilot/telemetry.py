import json
import logging
import time

from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import (
    BatchSpanProcessor,
    SimpleSpanProcessor,
    SpanExporter,
)
from opentelemetry.trace import Span, Status, StatusCode
from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)

from queuepilot.reliability import Outcome
from queuepilot.routing import WorkerRegistry

LOGGER = logging.getLogger("uvicorn.error.queuepilot")


class Telemetry:
    def __init__(
        self, endpoint: str | None = None, test_exporter: SpanExporter | None = None
    ) -> None:
        self.provider = TracerProvider(
            resource=Resource.create({"service.name": "queuepilot"})
        )
        if test_exporter is not None:
            self.provider.add_span_processor(SimpleSpanProcessor(test_exporter))
        elif endpoint is not None:
            self.provider.add_span_processor(
                BatchSpanProcessor(
                    OTLPSpanExporter(endpoint=endpoint, timeout=1),
                    max_queue_size=512,
                    max_export_batch_size=64,
                )
            )
        self.tracer = self.provider.get_tracer("queuepilot.gateway")
        self.registry = CollectorRegistry()
        self.requests = Counter(
            "queuepilot_requests",
            "Completion requests received",
            registry=self.registry,
        )
        self.attempts = Counter(
            "queuepilot_attempts", "Worker dispatch attempts", registry=self.registry
        )
        self.outcomes = Counter(
            "queuepilot_outcomes",
            "Terminal completion outcomes",
            ["outcome"],
            registry=self.registry,
        )
        self.duration = Histogram(
            "queuepilot_request_duration_seconds",
            "Completion duration",
            ["outcome"],
            registry=self.registry,
        )
        self.queue_wait = Histogram(
            "queuepilot_queue_wait_seconds",
            "Admitted request wait to dispatch",
            registry=self.registry,
        )
        self.admitted = Gauge(
            "queuepilot_admitted_requests",
            "Admitted requests including active requests",
            registry=self.registry,
        )
        self.work = Gauge(
            "queuepilot_admitted_estimated_work",
            "Estimated work of admitted requests",
            registry=self.registry,
        )
        self.eligible = Gauge(
            "queuepilot_eligible_workers", "Eligible workers", registry=self.registry
        )
        self.queue_depth = Gauge(
            "queuepilot_queue_depth",
            "Requests waiting for a worker",
            registry=self.registry,
        )

    def begin(self) -> "RequestObservation":
        self.requests.inc()
        return RequestObservation(self, self.tracer.start_span("queuepilot.completion"))

    def render(self, workers: WorkerRegistry) -> bytes:
        self.admitted.set(workers.admitted)
        self.work.set(workers.estimated_work)
        self.eligible.set(sum(worker.eligible for worker in workers.workers))
        self.queue_depth.set(workers.queue_depth)
        return generate_latest(self.registry)

    def shutdown(self) -> None:
        self.provider.shutdown()


class RequestObservation:
    def __init__(self, metrics: Telemetry, span: Span) -> None:
        self.metrics = metrics
        self.span = span
        self.started = time.monotonic()
        self.queued_at: float | None = None
        self.attempts = 0
        self.span.add_event("request.received")

    def event(self, name: str) -> None:
        self.span.add_event(name)
        if name == "queue.enter":
            self.queued_at = time.monotonic()
        if name == "worker.dispatch":
            if not self.attempts and self.queued_at is not None:
                self.metrics.queue_wait.observe(time.monotonic() - self.queued_at)
            self.attempts += 1
            self.metrics.attempts.inc()

    def end(self, outcome: Outcome) -> None:
        elapsed = time.monotonic() - self.started
        self.metrics.outcomes.labels(outcome.value).inc()
        self.metrics.duration.labels(outcome.value).observe(elapsed)
        self.span.set_attribute("queuepilot.outcome", outcome.value)
        self.span.set_attribute("queuepilot.attempts", self.attempts)
        if outcome == Outcome.FAILED:
            self.span.set_status(Status(StatusCode.ERROR))
        trace_id = format(self.span.get_span_context().trace_id, "032x")
        self.span.end()
        LOGGER.info(
            json.dumps(
                {
                    "event": "completion.finished",
                    "outcome": outcome.value,
                    "attempts": self.attempts,
                    "duration_ms": round(elapsed * 1000, 3),
                    "trace_id": trace_id,
                }
            )
        )
