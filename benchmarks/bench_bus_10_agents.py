#!/usr/bin/env python3
"""Concurrent ArrowMessageBus benchmark: independent processes, one per agent.

Run from any directory:
    PYTHONPATH=src python benchmarks/bench_bus_10_agents.py --trials 3

Each trial creates an isolated temporary bus. Ten worker processes import PyArrow
before a common start barrier, post fixed-size messages through the real bus.post
API (including its lock, ring-cache rewrite, and normal compaction threshold),
then the parent validates archive + hot-log history through read_all. No bus
implementation details are mocked. JSON is printed to stdout for reproducibility.
"""

from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import os
from pathlib import Path
import statistics
import sys
import tempfile
import time

# Allow `python benchmarks/...` without requiring an editable install.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from orca_layerfs.bus import ArrowMessageBus  # noqa: E402


def worker(agent: int, count: int, body: str, home: str, barrier, results) -> None:
    # Import/setup cost is deliberately outside the measured interval.
    import pyarrow  # noqa: F401

    bus = ArrowMessageBus(home)
    barrier.wait()
    latencies = []
    for seq in range(count):
        started = time.perf_counter_ns()
        bus.post(
            sender=f"agent-{agent}",
            sender_agent=f"agent-{agent}",
            recipient=f"agent-{(agent + 1) % 10}",
            body=f"{agent}:{seq}:{body}",
            team_id="t-2e46",
            project="orca-layerfs",
            branch="bench",
        )
        latencies.append((time.perf_counter_ns() - started) / 1e6)
    results.put(
        {
            "agent": agent,
            "posts": count,
            "elapsed_ms": sum(latencies),
            "latencies_ms": latencies,
        }
    )


def percentile(values: list[float], q: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(q * len(ordered)))]


def trial(agents: int, count: int, body: str) -> dict:
    ctx = mp.get_context("fork" if "fork" in mp.get_all_start_methods() else "spawn")
    barrier = ctx.Barrier(agents + 1)
    results = ctx.Queue()
    with tempfile.TemporaryDirectory(prefix="orca-bus-bench-") as home:
        processes = [
            ctx.Process(target=worker, args=(i, count, body, home, barrier, results))
            for i in range(agents)
        ]
        for process in processes:
            process.start()
        started = time.perf_counter_ns()
        barrier.wait()  # all workers have imported PyArrow and opened the bus
        worker_results = [results.get(timeout=300) for _ in processes]
        for process in processes:
            process.join(timeout=300)
            if process.exitcode != 0:
                raise RuntimeError(f"worker exited with {process.exitcode}")
        wall_ms = (time.perf_counter_ns() - started) / 1e6

        latencies = [latency for result in worker_results for latency in result["latencies_ms"]]
        bus = ArrowMessageBus(home)
        read_started = time.perf_counter_ns()
        rows = bus.read_all(team_id="t-2e46", limit=agents * count)
        read_ms = (time.perf_counter_ns() - read_started) / 1e6
        expected = agents * count
        hot_bytes = bus.hot_ipc.stat().st_size if bus.hot_ipc.exists() else 0
        parquet_bytes = bus.parquet_path.stat().st_size if bus.parquet_path.exists() else 0
        return {
            "agents": agents,
            "posts_per_agent": count,
            "posts": expected,
            "payload_bytes_utf8": len(body.encode("utf-8")),
            "wall_ms": round(wall_ms, 3),
            "post_throughput_msg_s": round(expected / (wall_ms / 1000), 1),
            "post_throughput_MiB_s": round(
                expected * len(body.encode("utf-8")) / (wall_ms / 1000) / 2**20, 3
            ),
            "post_latency_p50_ms": round(percentile(latencies, 0.50), 3),
            "post_latency_p95_ms": round(percentile(latencies, 0.95), 3),
            "post_latency_p99_ms": round(percentile(latencies, 0.99), 3),
            "post_latency_max_ms": round(max(latencies), 3),
            "sum_worker_busy_ms": round(sum(r["elapsed_ms"] for r in worker_results), 3),
            "read_all_rows": len(rows),
            "read_all_expected": expected,
            "read_all_ms": round(read_ms, 3),
            "read_all_throughput_msg_s": round(expected / (read_ms / 1000), 1),
            "unique_msg_ids": len({row["msg_id"] for row in rows}),
            "hot_ipc_bytes": hot_bytes,
            "parquet_bytes": parquet_bytes,
            "compacted": bus.parquet_path.exists(),
        }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--agents", type=int, default=10)
    parser.add_argument("--posts-per-agent", type=int, default=100)
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--payload-bytes", type=int, default=256)
    args = parser.parse_args()
    body = "x" * args.payload_bytes
    trials = [trial(args.agents, args.posts_per_agent, body) for _ in range(args.trials)]
    output = {
        "python": sys.version.split()[0],
        "platform": sys.platform,
        "cpu_count": os.cpu_count(),
        "pyarrow": __import__("pyarrow").__version__,
        "bus_module": str(Path(__file__).resolve().parents[1] / "src/orca_layerfs/bus.py"),
        "trials": trials,
        "median_post_throughput_msg_s": statistics.median(
            t["post_throughput_msg_s"] for t in trials
        ),
    }
    print(json.dumps(output, indent=2))


if __name__ == "__main__":
    main()
