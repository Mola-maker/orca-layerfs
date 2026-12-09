#!/usr/bin/env python3
"""Benchmark bounded recent-bus reads used by every pixel HUD refresh.

Reproduce with:
    PYTHONPATH=src python3 benchmarks/bench_hud_tail.py --rows 200000 --trials 5

The legacy fixture represents an uncompacted recent.jsonl. Peak Python bytes are
measured with tracemalloc so a full-file splitlines() regression is visible even
on a fast host. No Arrow imports are needed on this read path.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import statistics
import sys
import tempfile
import time
import tracemalloc

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from orca_layerfs.bus import ArrowMessageBus  # noqa: E402


def legacy_read(path: Path) -> list[dict]:
    """Pre-optimization full-file read, retained for an apples-to-apples baseline."""
    return [json.loads(line) for line in path.read_bytes().splitlines()[-40:] if line.strip()][-20:][::-1]


def measure(fn, trials: int) -> tuple[list[float], list[int]]:
    timings, peaks = [], []
    for _ in range(trials):
        tracemalloc.start()
        started = time.perf_counter()
        recent = fn()
        timings.append((time.perf_counter() - started) * 1000)
        _current, peak = tracemalloc.get_traced_memory()
        tracemalloc.stop()
        peaks.append(peak)
        assert len(recent) == 20
    return timings, peaks


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=200000)
    parser.add_argument("--payload-bytes", type=int, default=256)
    parser.add_argument("--trials", type=int, default=5)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="orca-hud-bench-") as home:
        bus = ArrowMessageBus(home)
        row = json.dumps({"msg_id": "x" * 10, "body": "x" * args.payload_bytes}) + "\n"
        cache_path = bus._recent_shard_path("a:")
        with open(cache_path, "wb") as f:
            for _ in range(args.rows):
                f.write(row.encode())
        size = cache_path.stat().st_size
        before_timings, before_peaks = measure(lambda: legacy_read(cache_path), args.trials)
        after_timings, after_peaks = measure(bus.recent_fast, args.trials)
        recent = bus.recent_fast()
        print(json.dumps({
            "fixture_rows": args.rows,
            "fixture_bytes": size,
            "returned_rows": len(recent),
            "before": {
                "latency_ms_median": round(statistics.median(before_timings), 3),
                "peak_python_bytes": max(before_peaks),
                "peak_python_MiB": round(max(before_peaks) / 2**20, 3),
            },
            "after": {
                "latency_ms_median": round(statistics.median(after_timings), 3),
                "latency_ms_min": round(min(after_timings), 3),
                "latency_ms_max": round(max(after_timings), 3),
                "peak_python_bytes": max(after_peaks),
                "peak_python_MiB": round(max(after_peaks) / 2**20, 3),
            },
            "speedup": round(statistics.median(before_timings) / statistics.median(after_timings), 1),
            "peak_memory_reduction": round(max(before_peaks) / max(after_peaks), 1),
        }, indent=2))


if __name__ == "__main__":
    main()
