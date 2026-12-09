#!/usr/bin/env python3
"""Reproducible benchmark: Naive SQLite row-by-row + loose files vs Apache Arrow IPC + ZSTD Packfile."""

from __future__ import annotations

import hashlib
import os
import shutil
import sqlite3
import tempfile
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.feather as feather
import pyarrow.parquet as pq
import zstandard as zstd


def bench_manifest_and_blobs(n_files: int = 2000, file_size: int = 1024) -> None:
    tmp = Path(tempfile.mkdtemp(prefix="orca-bench-"))
    try:
        # Prepare synthetic multi-agent workspace payload in memory
        payloads = [f"agent-workspace-file-{i}\n".encode() + (b"x" * (file_size - 28)) for i in range(n_files)]
        paths = [f"src/mod_{i // 50}/file_{i:04d}.ts" for i in range(n_files)]
        hashes = [hashlib.sha256(p).digest() for p in payloads]
        sizes = [len(p) for p in payloads]
        mtimes = [1700000000000000000 + i for i in range(n_files)]
        modes = [0o644] * n_files
        inodes = list(range(10000, 10000 + n_files))

        # 1) Naive baseline: row-by-row SQLite autocommit + loose blob files
        naive_dir = tmp / "naive"
        loose_dir = naive_dir / "blobs"
        loose_dir.mkdir(parents=True)
        db_path = naive_dir / "store.sqlite"
        conn = sqlite3.connect(str(db_path))
        conn.execute(
            "CREATE TABLE manifest (path TEXT PRIMARY KEY, sha256 BLOB, size INT, mtime_ns INT, mode INT, inode INT)"
        )
        t0 = time.perf_counter()
        for i in range(n_files):
            h = hashes[i].hex()
            bf = loose_dir / h
            if not bf.exists():
                bf.write_bytes(payloads[i])
            conn.execute(
                "INSERT OR REPLACE INTO manifest VALUES (?, ?, ?, ?, ?, ?)",
                (paths[i], hashes[i], sizes[i], mtimes[i], modes[i], inodes[i]),
            )
            conn.commit()
        naive_ms = (time.perf_counter() - t0) * 1000.0
        conn.close()

        # 2) Apache Arrow IPC (Feather V2 + ZSTD) + Single-Flush ZSTD Packfile
        arrow_dir = tmp / "arrow"
        arrow_dir.mkdir(parents=True)
        cctx = zstd.ZstdCompressor(level=3)
        t1 = time.perf_counter()
        chunks = [cctx.compress(p) for p in payloads]
        (arrow_dir / "pack-0001.zst").write_bytes(b"".join(chunks))
        tbl = pa.Table.from_pydict(
            {
                "path": paths,
                "sha256": hashes,
                "size": sizes,
                "mtime_ns": mtimes,
                "mode": modes,
                "inode": inodes,
            }
        )
        feather.write_feather(tbl, str(arrow_dir / "manifest.arrow"), compression="zstd")
        arrow_ms = (time.perf_counter() - t1) * 1000.0

        # 3) Zero-copy mmap manifest read benchmark
        t2 = time.perf_counter()
        rtbl = feather.read_table(str(arrow_dir / "manifest.arrow"), memory_map=True)
        _ = rtbl.num_rows
        mmap_read_ms = (time.perf_counter() - t2) * 1000.0

        # 4) Telemetry batch write: 10,000 rows naive SQLite vs Arrow Parquet
        n_rows = 10000
        t_db = tmp / "tele.sqlite"
        tconn = sqlite3.connect(str(t_db))
        tconn.execute("CREATE TABLE tele (ts INT, sid TEXT, agent TEXT, state TEXT, rss INT)")
        t3 = time.perf_counter()
        for i in range(n_rows):
            tconn.execute("INSERT INTO tele VALUES (?, ?, ?, ?, ?)", (1700000000 + i, f"s-{i%8}", "claude", "working", 42000 + i))
        tconn.commit()
        sql_tele_ms = (time.perf_counter() - t3) * 1000.0
        tconn.close()

        t4 = time.perf_counter()
        ptbl = pa.Table.from_pydict({
            "ts": list(range(1700000000, 1700000000 + n_rows)),
            "sid": [f"s-{i%8}" for i in range(n_rows)],
            "agent": ["claude"] * n_rows,
            "state": ["working"] * n_rows,
            "rss": list(range(42000, 42000 + n_rows)),
        })
        pq.write_table(ptbl, str(tmp / "tele.parquet"), compression="zstd")
        pq_tele_ms = (time.perf_counter() - t4) * 1000.0

        speedup = naive_ms / max(arrow_ms, 0.01)
        naive_bytes = db_path.stat().st_size + sum(f.stat().st_size for f in loose_dir.iterdir())
        arrow_bytes = (arrow_dir / "pack-0001.zst").stat().st_size + (arrow_dir / "manifest.arrow").stat().st_size

        print(f"=== Orca × LayerFS-Arrow Benchmark (PyArrow {pa.__version__}) ===")
        print(f"Files: {n_files} x {file_size} B")
        print(f"  Naive SQLite + loose blobs : {naive_ms:8.2f} ms  ({naive_bytes/1024:.1f} KiB)")
        print(f"  Arrow IPC + ZSTD packfile  : {arrow_ms:8.2f} ms  ({arrow_bytes/1024:.1f} KiB)")
        print(f"  Write speedup              : {speedup:8.1f}x faster!")
        print(f"  Storage compression        : {naive_bytes / max(arrow_bytes, 1):8.1f}x smaller!")
        print(f"  Arrow zero-copy mmap read  : {mmap_read_ms:8.2f} ms")
        print(f"Telemetry ({n_rows} rows):")
        print(f"  SQLite transaction insert  : {sql_tele_ms:8.2f} ms  ({t_db.stat().st_size/1024:.1f} KiB)")
        print(f"  Arrow Parquet ZSTD batch   : {pq_tele_ms:8.2f} ms  ({(tmp/'tele.parquet').stat().st_size/1024:.1f} KiB)")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    bench_manifest_and_blobs()
