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

COMPACT_THRESHOLD_BYTES = 512 * 1024  # compact sealed WAL segments into Parquet every 512 KiB
WAL_SEGMENT_BYTES = 128 * 1024        # rotate immutable Arrow IPC WAL segments at 128 KiB (Track 05)


class ArrowTelemetry:
    """Segmented LSM Arrow IPC WAL + ZSTD Parquet telemetry writer (StepFun-5 Track 05)."""

    def __init__(self, root: Path) -> None:
        self.dir = root / "telemetry"
        self.wal_dir = self.dir / "wal"
        self.dir.mkdir(parents=True, exist_ok=True)
        self.wal_dir.mkdir(parents=True, exist_ok=True)
        self.hot_ipc = self.dir / "hot.arrowlog"
        self.parquet_path = self.dir / "sessions.parquet"

    def _active_wal_path(self) -> Path:
        segs = sorted(self.wal_dir.glob("seg-*.arrowlog"))
        if segs and segs[-1].stat().st_size < WAL_SEGMENT_BYTES:
            return segs[-1]
        next_idx = (int(segs[-1].stem.split("-")[1]) + 1) if segs else 1
        return self.wal_dir / f"seg-{next_idx:05d}.arrowlog"

    def _total_wal_bytes(self) -> int:
        total = self.hot_ipc.stat().st_size if self.hot_ipc.exists() else 0
        if self.wal_dir.is_dir():
            for p in self.wal_dir.glob("*.arrowlog"):
                try:
                    total += p.stat().st_size
                except OSError:
                    pass
        return total

    def append_batch(self, rows: list[dict[str, Any]]) -> int:
        """Append a group-commit batch of session snapshots as 1 Arrow IPC frame to the active WAL segment."""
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
        seg = self._active_wal_path()
        fd = os.open(str(seg), os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o644)
        try:
            os.write(fd, struct.pack("<I", len(frame)) + frame)
        finally:
            os.close(fd)

        if self._total_wal_bytes() >= COMPACT_THRESHOLD_BYTES:
            self.compact()
        return len(rows)

    def _decode_wal_file(self, path: Path) -> list[pa.Table]:
        if not path.exists():
            return []
        data = path.read_bytes()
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

    def read_hot_tables(self) -> list[pa.Table]:
        tables = self._decode_wal_file(self.hot_ipc)
        if self.wal_dir.is_dir():
            for seg in sorted(self.wal_dir.glob("*.arrowlog")):
                tables.extend(self._decode_wal_file(seg))
        return tables

    def compact(self) -> dict[str, Any]:
        """Merge segmented Arrow IPC WAL files into ZSTD-compressed Apache Parquet."""
        segs = sorted(self.wal_dir.glob("*.arrowlog")) if self.wal_dir.is_dir() else []
        tables: list[pa.Table] = []
        if self.parquet_path.exists():
            tables.append(pq.read_table(str(self.parquet_path)))
        tables.extend(self._decode_wal_file(self.hot_ipc))
        for seg in segs:
            tables.extend(self._decode_wal_file(seg))
        if not tables:
            return {"ok": True, "rows": 0}
        merged = pa.concat_tables(tables)
        tmp = self.parquet_path.with_suffix(".parquet.tmp")
        pq.write_table(merged, str(tmp), compression="zstd", use_dictionary=True)
        os.replace(tmp, self.parquet_path)
        if self.hot_ipc.exists():
            self.hot_ipc.unlink()
        for seg in segs:
            try:
                seg.unlink()
            except OSError:
                pass
        return {"ok": True, "rows": merged.num_rows, "bytes": self.parquet_path.stat().st_size}

    def stats(self) -> dict[str, Any]:
        hot_bytes = self._total_wal_bytes()
        pq_bytes = self.parquet_path.stat().st_size if self.parquet_path.exists() else 0
        pq_rows = pq.read_metadata(str(self.parquet_path)).num_rows if self.parquet_path.exists() else 0
        return {"hot_ipc_bytes": hot_bytes, "parquet_bytes": pq_bytes, "archived_rows": pq_rows}
