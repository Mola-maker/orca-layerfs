"""Apache Arrow IPC + ZSTD Parquet Session Telemetry Logger.

Uses an LSM-style write path:
- Hot writes append length-prefixed Arrow IPC RecordBatches directly to a
  sequential log file (O(1) append, zero Parquet rewrite overhead).
- Compaction merges hot Arrow IPC batches into a ZSTD-compressed Apache Parquet
  file for columnar analytics & minimal storage footprint.
"""

from __future__ import annotations

import os
import struct
import time
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.ipc as ipc
import pyarrow.parquet as pq

TELEMETRY_SCHEMA = pa.schema([
    pa.field("ts_ms", pa.int64()),
    pa.field("session_id", pa.string()),
    pa.field("agent", pa.string()),
    pa.field("project", pa.string()),
    pa.field("branch", pa.string()),
    pa.field("state", pa.string()),
    pa.field("rss_kb", pa.int64()),
    pa.field("dirty_files", pa.int32()),
])

COMPACT_THRESHOLD_BYTES = 512 * 1024  # compact hot IPC log into Parquet every 512 KiB


class ArrowTelemetry:
    """High-throughput Apache Arrow IPC + Parquet telemetry writer for multi-agent sessions."""

    def __init__(self, root: Path) -> None:
        self.dir = root / "telemetry"
        self.dir.mkdir(parents=True, exist_ok=True)
        self.hot_ipc = self.dir / "hot.arrowlog"
        self.parquet_path = self.dir / "sessions.parquet"

    def append_batch(self, rows: list[dict[str, Any]]) -> int:
        """Append a batch of session snapshots as a single Arrow IPC RecordBatch frame."""
        if not rows:
            return 0
        ts = int(time.time() * 1000)
        batch = pa.RecordBatch.from_pydict(
            {
                "ts_ms": [r.get("ts_ms", ts) for r in rows],
                "session_id": [str(r.get("session_id", "")) for r in rows],
                "agent": [str(r.get("agent", "shell")) for r in rows],
                "project": [str(r.get("project", "")) for r in rows],
                "branch": [str(r.get("branch", "")) for r in rows],
                "state": [str(r.get("state", "idle")) for r in rows],
                "rss_kb": [int(r.get("rss_kb", 0)) for r in rows],
                "dirty_files": [int(r.get("dirty_files", 0)) for r in rows],
            },
            schema=TELEMETRY_SCHEMA,
        )
        sink = pa.BufferOutputStream()
        with ipc.new_stream(sink, TELEMETRY_SCHEMA) as writer:
            writer.write_batch(batch)
        frame = sink.getvalue().to_pybytes()
        with open(self.hot_ipc, "ab") as f:
            f.write(struct.pack("<I", len(frame)))
            f.write(frame)

        if self.hot_ipc.stat().st_size >= COMPACT_THRESHOLD_BYTES:
            self.compact()
        return len(rows)

    def read_hot_tables(self) -> list[pa.Table]:
        if not self.hot_ipc.exists():
            return []
        data = self.hot_ipc.read_bytes()
        pos = 0
        n = len(data)
        tables: list[pa.Table] = []
        while pos + 4 <= n:
            (flen,) = struct.unpack_from("<I", data, pos)
            pos += 4
            if pos + flen > n:
                break
            buf = pa.py_buffer(memoryview(data)[pos : pos + flen])
            pos += flen
            with ipc.open_stream(buf) as reader:
                tables.append(reader.read_all())
        return tables

    def compact(self) -> dict[str, Any]:
        """Merge hot Arrow IPC stream frames into ZSTD-compressed Apache Parquet."""
        tables: list[pa.Table] = []
        if self.parquet_path.exists():
            tables.append(pq.read_table(str(self.parquet_path)))
        tables.extend(self.read_hot_tables())
        if not tables:
            return {"ok": True, "rows": 0}
        merged = pa.concat_tables(tables)
        tmp = self.parquet_path.with_suffix(".parquet.tmp")
        pq.write_table(merged, str(tmp), compression="zstd", use_dictionary=True)
        os.replace(tmp, self.parquet_path)
        if self.hot_ipc.exists():
            self.hot_ipc.unlink()
        return {"ok": True, "rows": merged.num_rows, "bytes": self.parquet_path.stat().st_size}

    def stats(self) -> dict[str, Any]:
        hot_bytes = self.hot_ipc.stat().st_size if self.hot_ipc.exists() else 0
        pq_bytes = self.parquet_path.stat().st_size if self.parquet_path.exists() else 0
        pq_rows = pq.read_metadata(str(self.parquet_path)).num_rows if self.parquet_path.exists() else 0
        return {"hot_ipc_bytes": hot_bytes, "parquet_bytes": pq_bytes, "archived_rows": pq_rows}
