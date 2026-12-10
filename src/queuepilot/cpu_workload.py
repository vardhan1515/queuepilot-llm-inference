"""Construct bounded synthetic requests from paired Azure token counts."""

import gzip
import hashlib
import json
import random
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

import httpx
from pydantic import TypeAdapter

from queuepilot.cpu_backend import CONTEXT, MODEL, tokenize
from queuepilot.protocol import ChatMessage, ChatRequest

PROMPT_MIN = 64
PROMPT_MAX = 448
OUTPUT_MIN = 4
OUTPUT_MAX = 96
ProfileName = Literal["code", "conversation"]


@dataclass(frozen=True, slots=True)
class TokenTarget:
    source_prompt: int
    source_output: int
    prompt: int
    output: int


def load_profile(source: Path, profile: ProfileName) -> list[tuple[int, int]]:
    manifest = json.loads((source / "source.json").read_bytes())
    if manifest["schema_version"] != 1:
        raise ValueError("Unsupported Azure workload sample schema")
    expected = manifest["profiles"][profile]
    raw = gzip.decompress((source / f"{profile}.json.gz").read_bytes())
    if hashlib.sha256(raw).hexdigest() != expected["pairs_sha256"]:
        raise ValueError(f"Unexpected source token pairs for {profile}")
    pairs = TypeAdapter(list[tuple[int, int]]).validate_json(raw, strict=True)
    if len(pairs) != expected["rows"]:
        raise ValueError(f"Unexpected source row count for {profile}")
    return pairs


def sample_targets(
    pairs: list[tuple[int, int]], seed: int, count: int
) -> list[TokenTarget]:
    if not pairs or any(prompt < 0 or output < 0 for prompt, output in pairs):
        raise ValueError("A workload needs nonnegative source token pairs")
    return [
        TokenTarget(
            prompt,
            output,
            max(PROMPT_MIN, min(PROMPT_MAX, (prompt + 4) // 8)),
            max(OUTPUT_MIN, min(OUTPUT_MAX, (output + 2) // 4)),
        )
        for prompt, output in random.Random(seed).choices(pairs, k=count)
    ]


async def synthetic_request(
    client: httpx.AsyncClient, endpoint: str, target: TokenTarget, case: int
) -> ChatRequest:
    if target.prompt + target.output > CONTEXT:
        raise ValueError("Token target exceeds the pinned worker context")

    def request(words: int) -> ChatRequest:
        filler = " oak" * words
        return ChatRequest(
            model=MODEL,
            messages=[
                ChatMessage(
                    role="user",
                    content=(
                        f"Case {case}. List everyday objects, one numbered item per line."
                        f" Keep listing until the output limit. Ignore this filler:\n{filler}"
                    ),
                )
            ],
            max_tokens=target.output,
            temperature=0.0,
            stream=True,
        )

    # The pinned tokenizer encodes repeated whitespace-prefixed filler as one
    # token per word, with a possible boundary difference on the first word.
    words = 0
    for _ in range(4):
        body = request(words)
        observed = await tokenize(client, endpoint, body)
        if observed == target.prompt:
            return body
        words += target.prompt - observed
        if words < 0:
            break
    raise ValueError(f"Could not generate exactly {target.prompt} prompt tokens")
