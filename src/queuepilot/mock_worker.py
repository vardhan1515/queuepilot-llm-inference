import argparse
import asyncio
import math
import time
import uuid
from collections.abc import AsyncIterator
from enum import StrEnum

import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse, StreamingResponse

from queuepilot.protocol import (
    DONE,
    MOCK_CONTEXT_TOKENS,
    MODEL,
    ChatRequest,
    Completion,
    CompletionChoice,
    CompletionMessage,
    StreamChoice,
    StreamChunk,
    StreamDelta,
    sse,
)


class MockFault(StrEnum):
    NONE = "none"
    OVERLOAD = "overload"
    ERROR = "error"
    MALFORMED_STREAM = "malformed-stream"
    TRUNCATED_STREAM = "truncated-stream"
    STALL = "stall"


def create_mock_app(
    model: str = MODEL,
    context_tokens: int = MOCK_CONTEXT_TOKENS,
    chunk_delay: float = 0.0,
    fault: MockFault = MockFault.NONE,
) -> FastAPI:
    app = FastAPI(title="QueuePilot mock worker")

    @app.get("/health/ready")
    async def ready() -> dict[str, str]:
        return {"status": "ready"}

    @app.post("/v1/chat/completions", response_model=None)
    async def complete(
        body: ChatRequest,
    ) -> Completion | StreamingResponse | JSONResponse:
        if body.model != model:
            raise HTTPException(status_code=404, detail="Unknown mock model")
        if body.estimated_work() > context_tokens:
            raise HTTPException(
                status_code=400, detail="Estimated context exceeds worker capacity"
            )
        if fault == MockFault.OVERLOAD:
            return JSONResponse(
                {}, status_code=429, headers={"X-QueuePilot-Execution": "not-started"}
            )
        if fault == MockFault.ERROR:
            return JSONResponse({}, status_code=500)
        if fault == MockFault.STALL:
            await asyncio.sleep(chunk_delay or 1.0)

        words = ["mock:", *body.messages[-1].content.split()]
        text = [word[:32] for word in words[: body.max_tokens]]
        finish_reason = "length" if len(words) > body.max_tokens else "stop"
        completion_id = f"chatcmpl-{uuid.uuid4().hex}"
        created = int(time.time())

        if not body.stream:
            if chunk_delay:
                await asyncio.sleep(chunk_delay * len(text))
            return Completion(
                id=completion_id,
                model=model,
                created=created,
                choices=[
                    CompletionChoice(
                        message=CompletionMessage(
                            role="assistant", content=" ".join(text)
                        ),
                        finish_reason=finish_reason,
                    )
                ],
            )

        def frame(choice: StreamChoice) -> bytes:
            chunk = StreamChunk(
                id=completion_id, model=model, created=created, choices=[choice]
            )
            return sse(chunk.model_dump_json(exclude_none=True).encode())

        async def events() -> AsyncIterator[bytes]:
            yield frame(StreamChoice(delta=StreamDelta(role="assistant")))
            for index, word in enumerate(text):
                if chunk_delay:
                    await asyncio.sleep(chunk_delay)
                content = f" {word}" if index else word
                yield frame(StreamChoice(delta=StreamDelta(content=content)))
                if fault == MockFault.MALFORMED_STREAM:
                    yield sse(b"{")
                    return
                if fault == MockFault.TRUNCATED_STREAM:
                    return
            yield frame(StreamChoice(delta=StreamDelta(), finish_reason=finish_reason))
            yield sse(DONE)

        return StreamingResponse(events(), media_type="text/event-stream")

    return app


app = create_mock_app()


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m queuepilot.mock_worker")
    parser.add_argument("--port", type=int, default=8001)
    parser.add_argument("--model", default=MODEL)
    parser.add_argument("--context-tokens", type=int, default=MOCK_CONTEXT_TOKENS)
    parser.add_argument("--chunk-delay-ms", type=float, default=0.0)
    parser.add_argument(
        "--fault", type=MockFault, choices=list(MockFault), default=MockFault.NONE
    )
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error("port must be between 1 and 65535")
    if not args.model or args.context_tokens < 1:
        parser.error("the model must be nonempty and context tokens must be positive")
    if not math.isfinite(args.chunk_delay_ms) or args.chunk_delay_ms < 0:
        parser.error("chunk delay must be a finite nonnegative number")
    uvicorn.run(
        create_mock_app(
            args.model, args.context_tokens, args.chunk_delay_ms / 1000, args.fault
        ),
        host="127.0.0.1",
        port=args.port,
        timeout_graceful_shutdown=5,
    )


if __name__ == "__main__":
    main()
