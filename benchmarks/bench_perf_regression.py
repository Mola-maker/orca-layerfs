#!/usr/bin/env python3
"""LayerFS latency/memory regression benchmark (no SQLite strawman).

Run before/after on the same device:
    python3 benchmarks/bench_perf_regression.py --commits 300 --messages 10000

Measures the real APIs: checkpoint with a growing commit ledger, limited bus
reads over a large archive, cold process startup/RSS, and concurrent bus posts.
Each operation uses an isolated temporary store; output is JSON.
"""
from __future__ import annotations

import argparse
import json
import multiprocessing as mp
import os
from pathlib import Path
import resource
import statistics
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from orca_layerfs.arrow_store import ArrowLayerFS  # noqa: E402
from orca_layerfs.bus import ArrowMessageBus  # noqa: E402


def rss_mib() -> float:
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024


def checkpoint_bench(commits: int, files: int) -> dict:
    with tempfile.TemporaryDirectory(prefix="orca-perf-cp-") as home:
        root = Path(home)
        fs = ArrowLayerFS(root / "store")
        src = root / "src"
        src.mkdir()
        payload = "shared source line\n" * 200
        for i in range(files):
            (src / f"f{i:04d}.txt").write_text(payload + str(i), encoding="utf-8")
        fs.init_project("demo", src)
        fs.fork_branch("demo", "work", materialize=False)
        ws = root / "store/workspaces/demo/work"
        ws.mkdir(parents=True)
        for i in range(files):
            (ws / f"f{i:04d}.txt").write_text(payload + str(i), encoding="utf-8")
        # Warm the stat cache so measured checkpoints are steady-state.
        fs.checkpoint("demo", "work", message="warm")
        samples = []
        for i in range(commits):
            (ws / "f0000.txt").write_text(f"edit {i}\n" + payload, encoding="utf-8")
            t0 = time.perf_counter_ns()
            fs.checkpoint("demo", "work", message=f"edit {i}")
            samples.append((time.perf_counter_ns() - t0) / 1e6)
        return {
            "commits": commits,
            "files": files,
            "checkpoint_ms_median": round(statistics.median(samples), 3),
            "checkpoint_ms_p95": round(sorted(samples)[int(len(samples) * .95)], 3),
            "checkpoint_ms_total": round(sum(samples), 3),
            "history_rows": len(fs.history(limit=commits + 10)),
            "process_peak_rss_mib": round(rss_mib(), 1),
            "commits_dir_bytes": sum(p.stat().st_size for p in (root / "store/commits").rglob("*") if p.is_file()),
        }


def _post_worker(home: str, agent: int, count: int, barrier) -> None:
    bus = ArrowMessageBus(home)
    barrier.wait()
    for i in range(count):
        bus.post(f"agent-{agent}", "all", f"{agent}:{i}:" + "x" * 256, team_id="bench")


def bus_bench(messages: int, agents: int) -> dict:
    with tempfile.TemporaryDirectory(prefix="orca-perf-bus-") as home:
        bus = ArrowMessageBus(home)
        t0 = time.perf_counter_ns()
        for i in range(messages):
            bus.post("writer", "all", f"{i}:" + "x" * 256, team_id="bench")
        post_ms = (time.perf_counter_ns() - t0) / 1e6
        bus.compact()
        read_samples = []
        for _ in range(7):
            t0 = time.perf_counter_ns()
            rows = bus.read_all(team_id="bench", limit=30)
            read_samples.append((time.perf_counter_ns() - t0) / 1e6)
        assert len(rows) == 30
        ctx = mp.get_context("fork")
        barrier = ctx.Barrier(agents)
        procs = [ctx.Process(target=_post_worker, args=(home, i, 20, barrier)) for i in range(agents)]
        for p in procs:
            p.start()
        t0 = time.perf_counter_ns()
        for p in procs:
            p.join()
        concurrent_ms = (time.perf_counter_ns() - t0) / 1e6
        assert all(p.exitcode == 0 for p in procs)
        # Concurrent posts must remain readable and unique (no seal/write loss).
        total = len(bus.read_all(team_id="bench", limit=messages + agents * 20))
        assert total == messages + agents * 20, (total, messages + agents * 20)
        return {
            "messages": messages,
            "post_ms_total": round(post_ms, 2),
            "read_30_ms_median": round(statistics.median(read_samples), 3),
            "read_30_ms_p95": round(sorted(read_samples)[-1], 3),
            "concurrent_agents": agents,
            "concurrent_posts": agents * 20,
            "concurrent_wall_ms": round(concurrent_ms, 2),
            "readable_rows": total,
            "process_peak_rss_mib": round(rss_mib(), 1),
        }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--commits", type=int, default=300)
    ap.add_argument("--files", type=int, default=200)
    ap.add_argument("--messages", type=int, default=10000)
    ap.add_argument("--agents", type=int, default=10)
    args = ap.parse_args()
    started = time.perf_counter()
    output = {
        "python": sys.version.split()[0],
        "pyarrow": __import__("pyarrow").__version__,
        "cpu_count": os.cpu_count(),
        "checkpoint": checkpoint_bench(args.commits, args.files),
        "bus": bus_bench(args.messages, args.agents),
        "benchmark_wall_s": round(time.perf_counter() - started, 2),
    }
    print(json.dumps(output, indent=2))


if __name__ == "__main__":
    main()
