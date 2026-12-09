from fastapi import FastAPI

app = FastAPI(title="QueuePilot")


@app.get("/health/live")
async def live() -> dict[str, str]:
    return {"status": "live"}
