import json
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Self

import httpx

from queuepilot.protocol import ChatRequest, Completion, StreamChunk


class QueuePilotError(Exception):
    def __init__(
        self, code: str, message: str, request_id: str | None, status: int
    ) -> None:
        super().__init__(message)
        self.code = code
        self.request_id = request_id
        self.status = status


class QueuePilotClient:
    def __init__(
        self, port: int = 8000, key: str | None = None, timeout: float = 30.0
    ) -> None:
        if not 1 <= port <= 65535:
            raise ValueError("gateway port must be between 1 and 65535")
        default_headers = (
            {"Authorization": f"Bearer {key}"} if key is not None else None
        )
        self._http = httpx.Client(
            base_url=f"http://127.0.0.1:{port}",
            headers=default_headers,
            timeout=timeout,
            trust_env=False,
        )

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def close(self) -> None:
        self._http.close()

    @staticmethod
    def _headers(profile: str | None, request_id: str | None) -> dict[str, str]:
        headers = {}
        if profile is not None:
            headers["X-QueuePilot-SLO"] = profile
        if request_id is not None:
            headers["X-Request-ID"] = request_id
        return headers

    @staticmethod
    def _error(response: httpx.Response, payload: object) -> QueuePilotError:
        error = payload.get("error") if isinstance(payload, dict) else None
        if not isinstance(error, dict):
            error = {}
        return QueuePilotError(
            str(error.get("code", "invalid_response")),
            str(error.get("message", "The gateway did not return a completion")),
            response.headers.get("X-Request-ID"),
            response.status_code,
        )

    @classmethod
    def _check_status(cls, response: httpx.Response) -> None:
        if not response.is_success:
            try:
                payload = json.loads(response.read())
            except ValueError:
                payload = None
            raise cls._error(response, payload)

    def complete(
        self,
        body: ChatRequest,
        *,
        profile: str | None = None,
        request_id: str | None = None,
    ) -> Completion:
        response = self._http.post(
            "/v1/chat/completions",
            headers=self._headers(profile, request_id),
            json=body.model_copy(update={"stream": False}).model_dump(mode="json"),
        )
        self._check_status(response)
        return Completion.model_validate_json(response.content, strict=True)

    @contextmanager
    def stream(
        self,
        body: ChatRequest,
        *,
        profile: str | None = None,
        request_id: str | None = None,
    ) -> Iterator[Iterator[StreamChunk]]:
        with self._http.stream(
            "POST",
            "/v1/chat/completions",
            headers=self._headers(profile, request_id),
            json=body.model_copy(update={"stream": True}).model_dump(mode="json"),
        ) as response:
            self._check_status(response)
            yield self._chunks(response)

    @classmethod
    def _chunks(cls, response: httpx.Response) -> Iterator[StreamChunk]:
        for line in response.iter_lines():
            if not line.startswith("data: "):
                continue
            payload = line[6:]
            if payload == "[DONE]":
                return
            value = json.loads(payload)
            if isinstance(value, dict) and "error" in value:
                raise cls._error(response, value)
            yield StreamChunk.model_validate(value, strict=True)
        raise cls._error(
            response,
            {
                "error": {
                    "code": "missing_done",
                    "message": "The stream closed before completion",
                }
            },
        )
