"""Bounded Mobile ARM64 Multi-Tier LRU Memory Cache & Persistent History Ledger.

Synthesized from StepFun-5 R1 (`r1-memory-cache.md`) for Android 15 proot ARM64:
- Tiered quotas: Manifests (32 MiB / 64 entries) + Decoded Blobs (96 MiB / 4096 entries,
  <= 2 MiB per blob), soft total 128 MiB.
- Generation-validated mmap Arrow Feather manifests (`st_dev, st_ino, st_size, st_mtime_ns`).
- Lock-free `O_APPEND` cache event ledger (`cache/events.jsonl`) + atomic summary snapshot
  (`cache/metrics.json`) + ZSTD Parquet compaction (`cache/events.parquet`) so coders and
  the desktop widget can inspect live hit rates, resident memory, and cache history.
"""

from __future__ import annotations

import json
import os
import threading
import time
from collections import OrderedDict
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from .arrow_store import _atomic_write_bytes, _now_ms

DEFAULT_MANIFEST_QUOTA_BYTES = 32 * 1024 * 1024
DEFAULT_BLOB_QUOTA_BYTES = 96 * 1024 * 1024
DEFAULT_MAX_BLOB_BYTES = 2 * 1024 * 1024
DEFAULT_MAX_MANIFESTS = 64
DEFAULT_MAX_BLOBS = 4096
EVENTS_COMPACT_BYTES = 512 * 1024
ENTRY_OVERHEAD_BYTES = 128

CACHE_EVENT_SCHEMA = pa.schema([
    pa.field("ts_ms", pa.int64()),
    pa.field("op", pa.string()),
    pa.field("kind", pa.string()),
    pa.field("key", pa.string()),
    pa.field("bytes", pa.int64()),
    pa.field("ns", pa.int64()),
    pa.field("pid", pa.int32()),
])


class LayerFSCache:
    """Bounded LRU memory cache for LayerFS manifests & blobs with observable event history."""

    def __init__(
        self,
        store_home: Path,
        manifest_quota_bytes: int = DEFAULT_MANIFEST_QUOTA_BYTES,
        blob_quota_bytes: int = DEFAULT_BLOB_QUOTA_BYTES,
        max_blob_bytes: int = DEFAULT_MAX_BLOB_BYTES,
        max_manifests: int = DEFAULT_MAX_MANIFESTS,
        max_blobs: int = DEFAULT_MAX_BLOBS,
    ) -> None:
        self.home = Path(store_home)
        self.dir = self.home / "cache"
        self.dir.mkdir(parents=True, exist_ok=True)
        self.events_jsonl = self.dir / "events.jsonl"
        self.events_parquet = self.dir / "events.parquet"
        self.metrics_path = self.dir / "metrics.json"

        self.manifest_quota_bytes = manifest_quota_bytes
        self.blob_quota_bytes = blob_quota_bytes
        self.max_blob_bytes = max_blob_bytes
        self.max_manifests = max_manifests
        self.max_blobs = max_blobs

        self._lock = threading.RLock()
        # key -> (value, gen_tuple, charged_bytes)
        self._manifests: OrderedDict[str, tuple[Any, tuple[int, ...], int]] = OrderedDict()
        self._blobs: OrderedDict[bytes, tuple[bytes, int]] = OrderedDict()
        self._manifest_bytes = 0
        self._blob_bytes = 0

        self._counters = {
            "manifest_hits": 0,
            "manifest_misses": 0,
            "blob_hits": 0,
            "blob_misses": 0,
            "evictions": 0,
            "rejects": 0,
            "clears": 0,
        }
        self._event_buf: list[bytes] = []
        self._last_flush_ms = _now_ms()
        self._pid = os.getpid()

    def _record_event(self, op: str, kind: str, key: str, size_bytes: int, elapsed_ns: int = 0) -> None:
        ev = {
            "ts_ms": _now_ms(),
            "op": op,
            "kind": kind,
            "key": key[:48],
            "bytes": int(size_bytes),
            "ns": int(elapsed_ns),
            "pid": self._pid,
        }
        self._event_buf.append((json.dumps(ev, separators=(",", ":")) + "\n").encode("utf-8"))
        now = ev["ts_ms"]
        if len(self._event_buf) >= 32 or (now - self._last_flush_ms) >= 150:
            self.flush_ledger()

    def flush_ledger(self) -> None:
        """Flush buffered cache history events via single O_APPEND syscall + update metrics.json."""
        with self._lock:
            buf = self._event_buf
            self._event_buf = []
            self._last_flush_ms = _now_ms()
            snap = self._build_metrics_unlocked()

        if buf:
            try:
                self.dir.mkdir(parents=True, exist_ok=True)
                fd = os.open(str(self.events_jsonl), os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o644)
                try:
                    os.write(fd, b"".join(buf))
                    cur_sz = os.fstat(fd).st_size
                finally:
                    os.close(fd)
                if cur_sz >= EVENTS_COMPACT_BYTES:
                    self.compact_ledger()
            except OSError:
                pass
        try:
            _atomic_write_bytes(self.metrics_path, json.dumps(snap, indent=2).encode("utf-8"))
        except OSError:
            pass

    def _build_metrics_unlocked(self) -> dict[str, Any]:
        hits = self._counters["manifest_hits"] + self._counters["blob_hits"]
        misses = self._counters["manifest_misses"] + self._counters["blob_misses"]
        total = hits + misses
        return {
            "updated_at_ms": _now_ms(),
            "hit_rate_pct": round((hits / total) * 100.0, 2) if total else 0.0,
            "hits": hits,
            "misses": misses,
            **self._counters,
            "manifest_entries": len(self._manifests),
            "manifest_bytes": self._manifest_bytes,
            "manifest_quota_bytes": self.manifest_quota_bytes,
            "blob_entries": len(self._blobs),
            "blob_bytes": self._blob_bytes,
            "blob_quota_bytes": self.blob_quota_bytes,
            "total_resident_bytes": self._manifest_bytes + self._blob_bytes,
            "total_quota_bytes": self.manifest_quota_bytes + self.blob_quota_bytes,
        }

    # ---- Manifest LRU --------------------------------------------------------

    def get_manifest(self, commit_id: str, gen: tuple[int, ...]) -> Any | None:
        t0 = time.perf_counter_ns()
        with self._lock:
            entry = self._manifests.get(commit_id)
            if entry is not None:
                tbl, saved_gen, charged = entry
                if saved_gen == gen:
                    self._manifests.move_to_end(commit_id)
                    self._counters["manifest_hits"] += 1
                    self._record_event("hit", "manifest", commit_id, charged, time.perf_counter_ns() - t0)
                    return tbl
                # Stale file generation -> evict immediately
                del self._manifests[commit_id]
                self._manifest_bytes = max(0, self._manifest_bytes - charged)
                self._counters["evictions"] += 1
                self._record_event("evict", "manifest", commit_id, charged)
            self._counters["manifest_misses"] += 1
            self._record_event("miss", "manifest", commit_id, 0, time.perf_counter_ns() - t0)
            return None

    def put_manifest(self, commit_id: str, tbl: Any, gen: tuple[int, ...], file_bytes: int) -> bool:
        charged = max(ENTRY_OVERHEAD_BYTES, int(file_bytes) + ENTRY_OVERHEAD_BYTES)
        if charged > self.manifest_quota_bytes:
            with self._lock:
                self._counters["rejects"] += 1
                self._record_event("reject", "manifest", commit_id, charged)
            return False
        with self._lock:
            if commit_id in self._manifests:
                _, _, old_c = self._manifests.pop(commit_id)
                self._manifest_bytes = max(0, self._manifest_bytes - old_c)
            while self._manifests and (
                self._manifest_bytes + charged > self.manifest_quota_bytes
                or len(self._manifests) >= self.max_manifests
            ):
                ek, (_, _, ec) = self._manifests.popitem(last=False)
                self._manifest_bytes = max(0, self._manifest_bytes - ec)
                self._counters["evictions"] += 1
                self._record_event("evict", "manifest", ek, ec)
            self._manifests[commit_id] = (tbl, gen, charged)
            self._manifest_bytes += charged
            self._record_event("put", "manifest", commit_id, charged)
            return True

    # ---- Blob LRU ------------------------------------------------------------

    def get_blob(self, sha: bytes) -> bytes | None:
        t0 = time.perf_counter_ns()
        with self._lock:
            entry = self._blobs.get(sha)
            if entry is not None:
                raw, charged = entry
                self._blobs.move_to_end(sha)
                self._counters["blob_hits"] += 1
                self._record_event("hit", "blob", sha.hex()[:12], charged, time.perf_counter_ns() - t0)
                return raw
            self._counters["blob_misses"] += 1
            self._record_event("miss", "blob", sha.hex()[:12], 0, time.perf_counter_ns() - t0)
            return None

    def put_blob(self, sha: bytes, raw: bytes) -> bool:
        if len(raw) > self.max_blob_bytes:
            with self._lock:
                self._counters["rejects"] += 1
                self._record_event("reject", "blob", sha.hex()[:12], len(raw))
            return False
        charged = len(raw) + ENTRY_OVERHEAD_BYTES
        if charged > self.blob_quota_bytes:
            with self._lock:
                self._counters["rejects"] += 1
                self._record_event("reject", "blob", sha.hex()[:12], charged)
            return False
        with self._lock:
            if sha in self._blobs:
                _, old_c = self._blobs.pop(sha)
                self._blob_bytes = max(0, self._blob_bytes - old_c)
            while self._blobs and (
                self._blob_bytes + charged > self.blob_quota_bytes
                or len(self._blobs) >= self.max_blobs
            ):
                ek, (_, ec) = self._blobs.popitem(last=False)
                self._blob_bytes = max(0, self._blob_bytes - ec)
                self._counters["evictions"] += 1
                self._record_event("evict", "blob", ek.hex()[:12], ec)
            self._blobs[sha] = (raw, charged)
            self._blob_bytes += charged
            self._record_event("put", "blob", sha.hex()[:12], charged)
            return True

    # ---- Observability, Compaction & Clear -----------------------------------

    def stats(self) -> dict[str, Any]:
        self.flush_ledger()
        with self._lock:
            m = self._build_metrics_unlocked()
        m["ledger_jsonl_bytes"] = self.events_jsonl.stat().st_size if self.events_jsonl.exists() else 0
        m["ledger_parquet_bytes"] = self.events_parquet.stat().st_size if self.events_parquet.exists() else 0
        return m

    def recent_events(self, limit: int = 30) -> list[dict[str, Any]]:
        """Read recent cache history events (sub-ms, newest first)."""
        self.flush_ledger()
        rows: list[dict[str, Any]] = []
        if self.events_jsonl.exists():
            try:
                lines = self.events_jsonl.read_bytes().splitlines()[-limit * 2 :]
                for ln in lines:
                    if not ln.strip():
                        continue
                    try:
                        r = json.loads(ln)
                        r["time"] = time.strftime("%H:%M:%S", time.localtime(r["ts_ms"] / 1000.0))
                        rows.append(r)
                    except Exception:
                        continue
            except OSError:
                pass
        return list(reversed(rows[-limit:]))

    def compact_ledger(self) -> dict[str, Any]:
        """Compact JSONL cache history into ZSTD-compressed Apache Parquet."""
        if not self.events_jsonl.exists():
            return {"ok": True, "rows": 0}
        rows: list[dict[str, Any]] = []
        try:
            for ln in self.events_jsonl.read_bytes().splitlines():
                if ln.strip():
                    try:
                        rows.append(json.loads(ln))
                    except Exception:
                        continue
        except OSError:
            return {"ok": True, "rows": 0}
        if not rows:
            return {"ok": True, "rows": 0}

        new_tbl = pa.Table.from_pydict(
            {
                "ts_ms": [int(r.get("ts_ms", 0)) for r in rows],
                "op": [str(r.get("op", "")) for r in rows],
                "kind": [str(r.get("kind", "")) for r in rows],
                "key": [str(r.get("key", "")) for r in rows],
                "bytes": [int(r.get("bytes", 0)) for r in rows],
                "ns": [int(r.get("ns", 0)) for r in rows],
                "pid": [int(r.get("pid", 0)) for r in rows],
            },
            schema=CACHE_EVENT_SCHEMA,
        )
        if self.events_parquet.exists():
            try:
                old_tbl = pq.read_table(str(self.events_parquet))
                merged = pa.concat_tables([old_tbl, new_tbl])
            except Exception:
                merged = new_tbl
        else:
            merged = new_tbl
        tmp = self.events_parquet.with_suffix(".parquet.tmp")
        pq.write_table(merged, str(tmp), compression="zstd", use_dictionary=True)
        os.replace(tmp, self.events_parquet)
        # Retain last 40 lines in JSONL for instant HUD tail
        tail_lines = [json.dumps(r, separators=(",", ":")) for r in rows[-40:]]
        _atomic_write_bytes(self.events_jsonl, ("\n".join(tail_lines) + "\n").encode("utf-8"))
        return {"ok": True, "rows": merged.num_rows, "bytes": self.events_parquet.stat().st_size}

    def clear(self) -> dict[str, Any]:
        with self._lock:
            freed = self._manifest_bytes + self._blob_bytes
            cnt = len(self._manifests) + len(self._blobs)
            self._manifests.clear()
            self._blobs.clear()
            self._manifest_bytes = 0
            self._blob_bytes = 0
            self._counters["clears"] += 1
            self._record_event("clear", "all", f"{cnt}_entries", freed)
        self.flush_ledger()
        return {"ok": True, "evicted_entries": cnt, "freed_bytes": freed}
