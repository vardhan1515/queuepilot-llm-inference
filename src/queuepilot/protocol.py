from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from queuepilot.scheduling import SchedulingTrace

MODEL = "queuepilot-mock"
BODY_LIMIT = 64 * 1024
FRAME_LIMIT = 64 * 1024
RESPONSE_LIMIT = 8 * 1024 * 1024
MAX_OUTPUT_TOKENS = 4096
MOCK_CONTEXT_TOKENS = BODY_LIMIT + MAX_OUTPUT_TOKENS
DONE = b"[DONE]"


class ChatMessage(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    role: Literal["system", "user", "assistant"]
    content: str = Field(min_length=1)


class ChatRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)

    model: str = Field(min_length=1)
    messages: list[ChatMessage] = Field(min_length=1)
    max_tokens: int = Field(default=64, ge=1, le=MAX_OUTPUT_TOKENS)
    temperature: float = Field(default=1.0, ge=0, le=2)
    stream: bool = False

    def estimated_work(self) -> int:
        return (
            sum(max(1, len(message.content.split())) for message in self.messages)
            + self.max_tokens
        )


class CompletionMessage(BaseModel):
    role: Literal["assistant"]
    content: str


class CompletionChoice(BaseModel):
    index: Literal[0] = 0
    message: CompletionMessage
    finish_reason: str


class StreamDelta(BaseModel):
    role: Literal["assistant"] | None = None
    content: str | None = None


class StreamChoice(BaseModel):
    index: Literal[0] = 0
    delta: StreamDelta
    finish_reason: str | None = None


class Completion(BaseModel):
    id: str
    model: str
    created: int
    object: Literal["chat.completion"] = "chat.completion"
    choices: list[CompletionChoice] = Field(min_length=1, max_length=1)


class StreamChunk(BaseModel):
    id: str
    model: str
    created: int
    object: Literal["chat.completion.chunk"] = "chat.completion.chunk"
    choices: list[StreamChoice] = Field(min_length=1, max_length=1)


class TokenUsage(BaseModel):
    prompt_tokens: int = Field(ge=1)
    completion_tokens: int = Field(ge=0)


class BackendTiming(BaseModel):
    model_config = ConfigDict(allow_inf_nan=False)

    cache_n: int = Field(ge=0)
    prompt_ms: float = Field(ge=0)
    predicted_ms: float = Field(ge=0)

    @property
    def service_seconds(self) -> float:
        return (self.prompt_ms + self.predicted_ms) / 1000


class UsageChunk(BaseModel):
    id: str
    model: str
    choices: list[StreamChoice] = Field(max_length=0)
    usage: TokenUsage
    timings: BackendTiming


@dataclass(frozen=True, slots=True)
class WorkEstimate:
    units: int
    service_seconds: float | None = None


@dataclass(frozen=True, slots=True)
class WorkerMeasurement:
    usage: TokenUsage
    timings: BackendTiming
    queue_wait_seconds: float


@dataclass(frozen=True, slots=True)
class InferenceExperiment:
    estimate: Callable[[ChatRequest], WorkEstimate]
    observe: Callable[[str, WorkerMeasurement], None]
    allow_late_completion: bool = False
    observe_scheduling: Callable[[str, SchedulingTrace], None] | None = None


class WorkerProtocolError(ValueError):
    """The worker sent an invalid or oversized completion."""


def sse(data: bytes) -> bytes:
    return b"data: " + data + b"\n\n"


async def read_sse(chunks: AsyncIterator[bytes]) -> AsyncIterator[bytes]:
    """Read complete SSE data events across arbitrary HTTP byte boundaries."""
    pending = bytearray()
    data_lines: list[bytes] = []
    frame_bytes = 0
    total_bytes = 0
    async for chunk in chunks:
        total_bytes += len(chunk)
        if total_bytes > RESPONSE_LIMIT:
            raise WorkerProtocolError("Stream exceeded the response size limit")
        pending.extend(chunk)
        while (end := pending.find(b"\n")) >= 0:
            line = bytes(pending[:end]).removesuffix(b"\r")
            del pending[: end + 1]
            frame_bytes += end + 1
            if frame_bytes > FRAME_LIMIT:
                raise WorkerProtocolError("SSE frame exceeded the size limit")
            if not line:
                frame_bytes = 0
                if data_lines:
                    yield b"\n".join(data_lines)
                    data_lines.clear()
            elif line == b"data" or line.startswith(b"data:"):
                data_lines.append(line[5:].removeprefix(b" "))
        if frame_bytes + len(pending) > FRAME_LIMIT:
            raise WorkerProtocolError("SSE frame exceeded the size limit")
