#!/usr/bin/env python3
"""T5: group-commit Arrow IPC WAL + Parquet ZSTD tiering benchmark.

Uses the real ArrowTelemetry implementation for both the sequential baseline and
the grouped writer. The reference committer is benchmark code, not production
integration. Run from any directory:

    python benchmarks/bench_lsm_wal.py --json research/track-05-lsm-wal.json
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import queue
import sys
import tempfile
import threading
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import zstandard as zstd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from orca_layerfs.arrow_store import ArrowLayerFS  # noqa: E402
from orca_layerfs.telemetry import ArrowTelemetry  # noqa: E402


def percentile(values: list[float], p: float) -> float:
    """Nearest-rank percentile (explicit, no NumPy dependency)."""
    ordered = sorted(values)
    return ordered[max(0, min(len(ordered) - 1, int(len(ordered) * p + 0.999999) - 1))]


def physical_bytes(root: Path) -> int:
    return sum(p.stat().st_size for p in root.rglob("*") if p.is_file())


def row(index: int) -> dict:
    # Realistic multi-agent session state with repeated dictionary-friendly fields.
    return {
        "ts_ms": 1_700_000_000_000 + index,
        "session_id": f"session-{index % 40:03d}",
        "agent": f"agent-{index % 10}",
        "project": "orca-layerfs",
        "branch": f"agent-{index % 10}",
        "state": ("idle", "working", "waiting", "done")[index % 4],
        "rss_kb": 80_000 + (index % 40) * 3_000,
        "dirty_files": index % 17,
    }


def append_durable(tele: ArrowTelemetry, rows: list[dict]) -> int:
    """Same WAL append for both modes, with fsync before acknowledgement."""
    written = tele.append_batch(rows)
    if written and tele.hot_ipc.exists():
        with open(tele.hot_ipc, "ab") as fh:
            fh.flush()
            import os
            os.fsync(fh.fileno())
    return written


class GroupCommitter:
    """Single-writer reference: coalesce requests, fsync once, tier when large."""

    def __init__(self, root: Path, compact_bytes: int, group_rows: int, wait_s: float) -> None:
        self.tele = ArrowTelemetry(root)
        self.compact_bytes = compact_bytes
        self.group_rows = group_rows
        self.wait_s = wait_s
        self.requests: queue.Queue = queue.Queue()
        self.thread = threading.Thread(target=self._run, name="wal-committer", daemon=True)
        self.thread.start()

    def append(self, item: dict) -> None:
        event = threading.Event()
        self.requests.put((item, event))
        event.wait()

    def _run(self) -> None:
        while True:
            first = self.requests.get()
            if first is None:
                return
            group = [first]
            deadline = time.perf_counter() + self.wait_s
            while len(group) < self.group_rows:
                remaining = deadline - time.perf_counter()
                if remaining <= 0:
                    break
                try:
                    group.append(self.requests.get(timeout=remaining))
                except queue.Empty:
                    break
            # A single IPC frame and fsync acknowledge the entire group.
            append_durable(self.tele, [item for item, _ in group])
            for _, event in group:
                event.set()
            if self.tele.hot_ipc.exists() and self.tele.hot_ipc.stat().st_size >= self.compact_bytes:
                self.tele.compact()

    def close(self) -> None:
        self.requests.put(None)
        self.thread.join()
        self.tele.compact()


def run_telemetry(root: Path, rows: list[dict], agents: int, compact_bytes: int,
                  group_rows: int, wait_s: float, grouped: bool) -> tuple[dict, list[dict]]:
    """Track every physical growth event, including files later removed/replaced."""
    if grouped:
        writer = GroupCommitter(root, compact_bytes, group_rows, wait_s)
    else:
        writer = ArrowTelemetry(root)
        # Isolate automatic whole-log compaction from the explicit tiering comparison.
        import orca_layerfs.telemetry as telemetry_module
        old_threshold = telemetry_module.COMPACT_THRESHOLD_BYTES
        telemetry_module.COMPACT_THRESHOLD_BYTES = compact_bytes
    tele = writer.tele if grouped else writer
    physical_written = 0
    accounting_lock = threading.Lock()
    original_append = tele.append_batch
    original_compact = tele.compact

    def tracked_append(batch: list[dict]) -> int:
        nonlocal physical_written
        before = physical_bytes(root)
        result = original_append(batch)
        with accounting_lock:
            physical_written += physical_bytes(root) - before
        return result

    def tracked_compact() -> dict:
        nonlocal physical_written
        before = physical_bytes(root)
        result = original_compact()
        with accounting_lock:
            physical_written += physical_bytes(root) - before
        return result

    tele.append_batch = tracked_append
    tele.compact = tracked_compact
    latencies: list[float] = []
    lock = threading.Lock()
    baseline_lock = threading.Lock()

    def producer(agent: int) -> None:
        for index in range(agent, len(rows), agents):
            t0 = time.perf_counter()
            if grouped:
                writer.append(rows[index])
            else:
                # Sequential baseline means one writer, not racing append frames.
                with baseline_lock:
                    append_durable(writer, [rows[index]])
            elapsed = (time.perf_counter() - t0) * 1000.0
            with lock:
                latencies.append(elapsed)

    threads = [threading.Thread(target=producer, args=(i,)) for i in range(agents)]
    started = time.perf_counter()
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    if grouped:
        writer.close()
    else:
        tele.compact()
        telemetry_module.COMPACT_THRESHOLD_BYTES = old_threshold
    elapsed = time.perf_counter() - started
    after = physical_bytes(root)

    hot_rows = sum(t.num_rows for t in tele.read_hot_tables())
    tier_rows = pq.read_metadata(str(tele.parquet_path)).num_rows if tele.parquet_path.exists() else 0
    assert hot_rows + tier_rows == len(rows), (hot_rows, tier_rows, len(rows))
    # Verify a column predicate through the tiered Parquet representation.
    tier = pq.read_table(str(tele.parquet_path), filters=[("state", "=", "working")])
    expected = sum(item["state"] == "working" for item in rows)
    assert tier.num_rows == expected
    telemetry_bytes = sum((root / "telemetry" / name).stat().st_size
                          for name in ("hot.arrowlog", "sessions.parquet")
                          if (root / "telemetry" / name).exists())
    assert physical_written >= telemetry_bytes
    result = {
        "mode": "group_commit" if grouped else "sequential_durable",
        "requests": len(rows),
        "agents": agents,
        "compaction_threshold_bytes": compact_bytes,
        "physical_write_bytes": physical_written,
        "final_tree_bytes": after,
        "telemetry_bytes": telemetry_bytes,
        "write_amplification_x": physical_written / telemetry_bytes,
        "rows_per_second": len(rows) / elapsed,
        "p50_ack_ms": percentile(latencies, 0.50),
        "p95_ack_ms": percentile(latencies, 0.95),
        "p99_ack_ms": percentile(latencies, 0.99),
        "max_ack_ms": max(latencies),
        "tier_rows": tier_rows,
        "filtered_rows": tier.num_rows,
    }
    return result, rows


def run_checkpoints(root: Path, files: int, checkpoints: int) -> dict:
    """Real ArrowLayerFS: rewrite-on-every-checkpoint metadata write amplification."""
    source = root / "workspace"
    source.mkdir()
    for index in range(files):
        target = source / f"src/mod_{index // 50:02d}/file_{index:04d}.py"
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(f"# file {index}\nvalue = {index}\n" + "x = 1\n" * 32)
    store_home = root / "store"
    store = ArrowLayerFS(store_home)
    init = store.init_project("bench", source, author="T5")
    latencies: list[float] = []
    changed_files = 0
    for step in range(checkpoints):
        # One small file mutation per checkpoint; all manifests/index/ledger still rewrite.
        target = source / f"src/mod_{step % max(1, files // 50):02d}/file_{step:04d}.py"
        if target.exists():
            target.write_text(target.read_text() + f"# checkpoint {step}\n")
            changed_files += 1
        t0 = time.perf_counter()
        result = store.checkpoint("bench", "main", message=f"bench-{step}", author="T5")
        latencies.append((time.perf_counter() - t0) * 1000.0)
        assert not result.get("unchanged"), "benchmark mutation did not trigger a commit"
    manifests = list((store_home / "manifests").glob("*.arrow"))
    ledger = pq.read_table(str(store_home / "commits" / "commits.parquet"))
    immutable_bytes = sum(path.stat().st_size for path in manifests)
    return {
        "files": files,
        "checkpoints": checkpoints,
        "changed_files": changed_files,
        "initial_logical_bytes": init["logical_bytes"],
        "immutable_manifest_bytes": immutable_bytes,
        "commit_ledger_bytes": (store_home / "commits" / "commits.parquet").stat().st_size,
        "p50_checkpoint_ms": percentile(latencies, 0.50),
        "p95_checkpoint_ms": percentile(latencies, 0.95),
        "ledger_rows": ledger.num_rows,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=12_000)
    parser.add_argument("--agents", type=int, default=10)
    parser.add_argument("--group-rows", type=int, default=128)
    parser.add_argument("--wait-ms", type=float, default=2.0)
    parser.add_argument("--compact-bytes", type=int, default=256 * 1024)
    parser.add_argument("--files", type=int, default=2_000)
    parser.add_argument("--checkpoints", type=int, default=8)
    parser.add_argument("--json", type=Path, help="write machine-readable results")
    args = parser.parse_args()
    rows = [row(i) for i in range(args.rows)]
    with tempfile.TemporaryDirectory(prefix="orca-t5-wal-") as temp:
        root = Path(temp)
        baseline, _ = run_telemetry(root / "baseline", rows, args.agents,
                                    args.compact_bytes, args.group_rows, args.wait_ms / 1000, False)
        grouped, _ = run_telemetry(root / "grouped", rows, args.agents,
                                   args.compact_bytes, args.group_rows, args.wait_ms / 1000, True)
        checkpoints = run_checkpoints(root / "checkpoints", args.files, args.checkpoints)
    report = {
        "environment": {
            "python": platform.python_version(),
            "platform": platform.platform(),
            "machine": platform.machine(),
            "pyarrow": pa.__version__,
            "zstandard": zstandard.__version__,
        },
        "parameters": vars(args) | {"json": str(args.json) if args.json else None},
        "sequential_durable": baseline,
        "group_commit": grouped,
        "arrow_store_checkpoints": checkpoints,
        "latency_definition": "request start to WAL fsync acknowledgement, milliseconds",
        "write_amplification_definition": "(physical tree bytes after - before) / final telemetry bytes",
    }
    text = json.dumps(report, indent=2)
    print(text)
    if args.json:
        args.json.parent.mkdir(parents=True, exist_ok=True)
        args.json.write_text(text + "\n")


if __name__ == "__main__":
    main()
