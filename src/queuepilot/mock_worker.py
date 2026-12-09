import argparse
import time
import uuid
from collections.abc import AsyncIterator

import uvicorn
from fastapi import FastAPI, HTTPException
from fastapi.responses import StreamingResponse

from queuepilot.protocol import (
    DONE,
    MODEL,
    ChatMessage,
    ChatRequest,
    Completion,
    CompletionChoice,
    StreamChoice,
    StreamChunk,
    StreamDelta,
    sse,
)

app = FastAPI(title="QueuePilot mock worker")


@app.get("/health/ready")
async def ready() -> dict[str, str]:
    return {"status": "ready"}


@app.post("/v1/chat/completions", response_model=None)
async def complete(body: ChatRequest) -> Completion | StreamingResponse:
    if body.model != MODEL:
        raise HTTPException(status_code=404, detail="Unknown mock model")

    words = ["mock:", *body.messages[-1].content.split()]
    text = [word[:32] for word in words[: body.max_tokens]]
    finish_reason = "length" if len(words) > body.max_tokens else "stop"
    completion_id = f"chatcmpl-{uuid.uuid4().hex}"
    created = int(time.time())

    if not body.stream:
        return Completion(
            id=completion_id,
            model=MODEL,
            created=created,
            choices=[
                CompletionChoice(
                    message=ChatMessage(role="assistant", content=" ".join(text)),
                    finish_reason=finish_reason,
                )
            ],
        )

    def frame(choice: StreamChoice) -> bytes:
        chunk = StreamChunk(
            id=completion_id, model=MODEL, created=created, choices=[choice]
        )
        return sse(chunk.model_dump_json(exclude_none=True).encode())

    async def events() -> AsyncIterator[bytes]:
        yield frame(StreamChoice(delta=StreamDelta(role="assistant")))
        for index, word in enumerate(text):
            content = f" {word}" if index else word
            yield frame(StreamChoice(delta=StreamDelta(content=content)))
        yield frame(StreamChoice(delta=StreamDelta(), finish_reason=finish_reason))
        yield sse(DONE)

    return StreamingResponse(events(), media_type="text/event-stream")


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m queuepilot.mock_worker")
    parser.add_argument("--port", type=int, default=8001)
    args = parser.parse_args()
    if not 1 <= args.port <= 65535:
        parser.error("port must be between 1 and 65535")
    uvicorn.run(app, host="127.0.0.1", port=args.port, timeout_graceful_shutdown=5)


if __name__ == "__main__":
    main()
