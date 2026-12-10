"""Fit an interpretable CPU cost model on a fixed, disjoint synthetic split."""

import asyncio
from statistics import linear_regression, median
from typing import Literal

import httpx
from pydantic import BaseModel, ConfigDict, Field

from queuepilot.cpu_backend import MODEL, direct_completion, tokenize
from queuepilot.measurement import percentile
from queuepilot.protocol import ChatMessage, ChatRequest

WorkClass = Literal["interactive", "batch"]
CaseKey = tuple[WorkClass, int]
WORD_BANK = (
    "map",
    "forest",
    "bridge",
    "library",
    "garden",
    "train",
    "station",
    "meadow",
    "market",
    "river",
    "island",
    "mountain",
    "notebook",
    "lantern",
    "ocean",
    "village",
)


def request_body(kind: WorkClass, number: int) -> ChatRequest:
    words = 16 + (number % 7) * 5 if kind == "interactive" else 112 + (number % 7) * 13
    passage = " ".join(
        WORD_BANK[(number + 5 * offset) % len(WORD_BANK)] for offset in range(words)
    )
    return ChatRequest(
        model=MODEL,
        messages=[
            ChatMessage(
                role="user",
                content=(
                    f"Case {number}. Ignore this filler text: {passage}. "
                    "Write a numbered list of twenty different everyday objects, one per line."
                ),
            )
        ],
        max_tokens=12 if kind == "interactive" else 28,
        temperature=0.0,
        stream=True,
    )


class ServiceLine(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    intercept: float = Field(ge=0)
    slope: float = Field(ge=0)

    def seconds(self, count: int) -> float:
        return self.intercept + self.slope * count


class Calibration(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, allow_inf_nan=False)

    prefill: ServiceLine
    decode: ServiceLine
    interactive_output: int = Field(ge=0, le=12)
    batch_output: int = Field(ge=0, le=28)
    legacy_seconds_per_unit: float = Field(gt=0)

    def predict(self, kind: WorkClass, prompt_tokens: int) -> float:
        expected = (
            self.interactive_output if kind == "interactive" else self.batch_output
        )
        return max(
            0.001, self.prefill.seconds(prompt_tokens) + self.decode.seconds(expected)
        )


class CalibrationSample(BaseModel):
    kind: WorkClass
    case: int
    prompt_tokens: int
    completion_tokens: int
    legacy_units: int
    prefill_seconds: float
    decode_seconds: float

    @property
    def service_seconds(self) -> float:
        return self.prefill_seconds + self.decode_seconds


def fit_line(counts: list[int], timings: list[float]) -> ServiceLine:
    if min(counts) == max(counts):
        return ServiceLine(intercept=median(timings), slope=0)
    slope, intercept = linear_regression(counts, timings)
    if slope < 0:
        return ServiceLine(intercept=median(timings), slope=0)
    return ServiceLine(intercept=max(0.0, intercept), slope=slope)


def fit(samples: list[CalibrationSample]) -> Calibration:
    return Calibration(
        prefill=fit_line(
            [row.prompt_tokens for row in samples],
            [row.prefill_seconds for row in samples],
        ),
        decode=fit_line(
            [row.completion_tokens for row in samples],
            [row.decode_seconds for row in samples],
        ),
        interactive_output=round(
            median(
                row.completion_tokens for row in samples if row.kind == "interactive"
            )
        ),
        batch_output=round(
            median(row.completion_tokens for row in samples if row.kind == "batch")
        ),
        legacy_seconds_per_unit=median(
            row.service_seconds / row.legacy_units for row in samples
        ),
    )


def holdout_errors(
    calibration: Calibration, rows: list[CalibrationSample]
) -> dict[str, float | None]:
    model_errors = []
    absolute_residuals_seconds = []
    proxy_errors = []
    for row in rows:
        actual = row.service_seconds
        predicted = calibration.predict(row.kind, row.prompt_tokens)
        proxy = calibration.legacy_seconds_per_unit * row.legacy_units
        residual = abs(predicted - actual)
        absolute_residuals_seconds.append(residual)
        model_errors.append(100 * residual / actual)
        proxy_errors.append(100 * abs(proxy - actual) / actual)
    return {
        "calibrated_absolute_residual_p90_seconds": percentile(
            absolute_residuals_seconds, 0.90
        ),
        "calibrated_ape_p50_percent": percentile(model_errors, 0.50),
        "calibrated_ape_p90_percent": percentile(model_errors, 0.90),
        "legacy_proxy_ape_p50_percent": percentile(proxy_errors, 0.50),
        "legacy_proxy_ape_p90_percent": percentile(proxy_errors, 0.90),
    }


async def warm_workers(client: httpx.AsyncClient, endpoints: tuple[str, str]) -> None:
    await asyncio.gather(
        *(
            direct_completion(client, endpoint, request_body("interactive", 1))
            for endpoint in endpoints
        )
    )


async def measure_calibration(
    client: httpx.AsyncClient,
    endpoints: tuple[str, str],
) -> tuple[Calibration, list[CalibrationSample], list[CalibrationSample]]:
    await warm_workers(client, endpoints)

    async def sample(endpoint: str, key: CaseKey) -> CalibrationSample:
        kind, number = key
        body = request_body(kind, number)
        count = await tokenize(client, endpoint, body)
        usage, timing = await direct_completion(client, endpoint, body)
        if usage.prompt_tokens != count:
            raise ValueError(
                f"Rendered tokenizer count {count} differs from backend usage {usage.prompt_tokens}"
            )
        return CalibrationSample(
            kind=kind,
            case=number,
            prompt_tokens=count,
            completion_tokens=usage.completion_tokens,
            legacy_units=body.estimated_work(),
            prefill_seconds=timing.prompt_ms / 1000,
            decode_seconds=timing.predicted_ms / 1000,
        )

    async def split(numbers: range) -> list[CalibrationSample]:
        rows: list[CalibrationSample] = []
        for index in numbers:
            first, second = endpoints if index % 2 == 0 else endpoints[::-1]
            rows.extend(
                await asyncio.gather(
                    sample(first, ("interactive", index)),
                    sample(second, ("batch", index)),
                )
            )
        return rows

    train = await split(range(10, 22))
    holdout = await split(range(100, 106))
    return fit(train), train, holdout
