import gzip
import json
from pathlib import Path

import pytest

from scripts.run_cpu_load_pilot import Cell, cells, report, schedule

ROOT = Path(__file__).resolve().parents[1]


def test_load_matrix_and_tenant_demands_are_frozen() -> None:
    capacity = {
        "code": {"completions_per_second": 2.0},
        "conversation": {"completions_per_second": 3.0},
    }
    matrix = cells(capacity)
    assert len({cell.label for cell in matrix}) == 12
    assert {cell.rate for cell in matrix if cell.profile == "code"} == {
        1.2,
        1.7,
        2.0,
        2.4,
    }
    assert all(cell.load == "saturation" for cell in matrix if cell.mix != "balanced")
    heavy = Cell("code", "saturation", "heavy-hitter", 2.0)
    times, demand = schedule(heavy, 42)
    assert (times, demand) == schedule(heavy, 42)
    assert 0 <= min(times) < max(times) < 6
    assert demand.count("a") == 10 and demand.count("b") == 2


def test_load_report_checks_pairing_and_regenerates(tmp_path: Path) -> None:
    archive = ROOT / "benchmarks/cpu-deadline-pilot/trials.jsonl.gz"
    policies = ("weighted-drr", "deadline-fair")
    with gzip.open(archive, "rt", encoding="utf-8") as stream:
        paired = [
            row
            for line in stream
            if (row := json.loads(line))["condition"] == "steady"
            and row["policy"] in policies
        ]
    rate = paired[0]["offered_rate"]
    cell = "conversation/saturation/weighted"
    manifest = {
        "cells": [
            {
                "profile": "conversation",
                "load": "saturation",
                "mix": "weighted",
                "rate": rate,
            }
        ],
        "mixes": {"weighted": [6, {"a": 1, "b": 3}]},
        "policies": policies,
        "seeds": [700, 701],
        "offers_per_trial": 18,
        "launch_lag_p95_limit_seconds": 0.060,
    }
    (tmp_path / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    raw = tmp_path / "trials.jsonl"
    for trial in paired:
        trial["window_seconds"] = 18 / rate

    def write_trials() -> None:
        raw.write_text(
            "\n".join(json.dumps({"cell": cell, "trial": trial}) for trial in paired),
            encoding="utf-8",
        )

    write_trials()
    report(tmp_path)
    generated = tmp_path / "report.md"
    original = generated.read_bytes()
    report(tmp_path)
    assert original == generated.read_bytes()
    assert b"Saturation tenant SLO share" in original
    paired[0]["trace_sha256"] = "0" * 64
    write_trials()
    with pytest.raises(ValueError, match="Mismatched offers"):
        report(tmp_path)
