"""Apache Arrow IPC + ZSTD Parquet Inter-Agent Message Bus.

Enables real-time agent-to-agent collaboration across isolated tmux sessions and
LayerFS branches:
- Broadcast (`say`), direct message (`dm`), LayerFS commit `handoff`, and squad `plan`.
- LSM write path: O(1) length-prefixed Arrow IPC RecordBatch append (`bus/hot.arrowlog`)
  + atomic 40-message JSON ring cache (`bus/recent.json`) for sub-millisecond HUD reads
  + automatic ZSTD Parquet compaction (`bus/messages.parquet`).
- Smart wakeup: delivers inbox JSONL + non-intrusive tmux banner or direct prompt wakeup
  when target session is idle (or forced via --poke).
"""

from __future__ import annotations

import contextlib
import fcntl
import hashlib
import json
import os
import struct
import subprocess
import threading
import time
import uuid
from functools import lru_cache
from pathlib import Path
from typing import Any

from .arrow_store import DEFAULT_HOME, _atomic_write_bytes, _now_ms

COMPACT_THRESHOLD_BYTES = 256 * 1024
RECENT_CACHE_LIMIT = 40
NUM_SHARDS = 16
DEDUP_BLOB_MIN_BYTES = 512
BLOB_REF_PREFIX = "@blob:"
BUS_MSG_MAGIC = b"ORCABM1"


@lru_cache(maxsize=1)
def _bus_schema():
    import pyarrow as pa

    return pa.schema([
        pa.field("msg_id", pa.string()),
        pa.field("ts_ms", pa.int64()),
        pa.field("team_id", pa.string()),
        pa.field("sender", pa.string()),
        pa.field("sender_agent", pa.string()),
        pa.field("recipient", pa.string()),
        pa.field("kind", pa.string()),
        pa.field("body", pa.string()),
        pa.field("project", pa.string()),
        pa.field("branch", pa.string()),
        pa.field("commit_id", pa.string()),
    ])


def _fmt_clock(ts_ms: int) -> str:
    return time.strftime("%H:%M:%S", time.localtime(ts_ms / 1000.0))


class ArrowMessageBus:
    """High-throughput Apache Arrow IPC message bus for parallel coding agents."""

    def __init__(self, home: Path | str | None = None) -> None:
        self.home = Path(home) if home else DEFAULT_HOME
        self.dir = self.home / "bus"
        self.shards_dir = self.dir / "shards"
        self.blobs_dir = self.dir / "blobs"
        self.dir.mkdir(parents=True, exist_ok=True)
        self.shards_dir.mkdir(parents=True, exist_ok=True)
        self.blobs_dir.mkdir(parents=True, exist_ok=True)
        self.hot_ipc = self.dir / "hot.arrowlog"
        self.parquet_path = self.dir / "messages.parquet"
        self.recent_path = self.dir / "recent.json"
        self.recent_jsonl_path = self.dir / "recent.jsonl"
        self.lock_path = self.dir / "bus.lock"
        self._append_fds: dict[Path, int] = {}
        self._fd_lock = threading.Lock()

    def _shard_path(self, key: str) -> Path:
        h = hashlib.blake2b(key.encode("utf-8", errors="ignore"), digest_size=2).digest()
        sid = int.from_bytes(h, "little") % NUM_SHARDS
        return self.shards_dir / f"shard-{sid:02d}.arrowlog"

    def _maybe_dedup_body(self, body: str) -> str:
        """Content-address repeated large payloads (>=512B) into ZSTD blobs (Track 09)."""
        raw = body.encode("utf-8")
        if len(raw) < DEDUP_BLOB_MIN_BYTES or body.startswith(BLOB_REF_PREFIX):
            return body
        digest = hashlib.sha256(raw).hexdigest()[:16]
        bpath = self.blobs_dir / f"{digest}.zst"
        if not bpath.exists():
            import zstandard as zstd

            comp = zstd.ZstdCompressor(level=3).compress(raw)
            if len(comp) + 32 < len(raw):
                _atomic_write_bytes(bpath, comp)
            else:
                return body
        return f"{BLOB_REF_PREFIX}{digest}"

    def _resolve_body(self, body: str) -> str:
        if not body.startswith(BLOB_REF_PREFIX):
            return body
        digest = body[len(BLOB_REF_PREFIX) :].strip()
        bpath = self.blobs_dir / f"{digest}.zst"
        if not bpath.exists():
            return body
        try:
            import zstandard as zstd

            return zstd.ZstdDecompressor().decompress(bpath.read_bytes()).decode("utf-8", errors="replace")
        except Exception:
            return body

    def close(self) -> None:
        """Close cached O_APPEND descriptors safely."""
        with self._fd_lock:
            for fd in self._append_fds.values():
                try:
                    os.close(fd)
                except OSError:
                    pass
            self._append_fds.clear()

    def __del__(self):
        try:
            self.close()
        except Exception:
            pass

    def _cached_append_fd(self, path: Path) -> int:
        fd = self._append_fds.get(path)
        if fd is None:
            fd = os.open(str(path), os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o644)
            self._append_fds[path] = fd
        return fd

    def _drop_cached_fd(self, path: Path) -> None:
        fd = self._append_fds.pop(path, None)
        if fd is not None:
            try:
                os.close(fd)
            except OSError:
                pass

    @contextlib.contextmanager
    def _lock(self, exclusive: bool = True):
        self.dir.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(self.lock_path), os.O_CREAT | os.O_RDWR, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    def _read_recent_unlocked(self) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        if self.recent_jsonl_path.exists():
            try:
                raw_lines = self.recent_jsonl_path.read_bytes().splitlines()[-RECENT_CACHE_LIMIT * 2 :]
                for ln in raw_lines:
                    if not ln.strip():
                        continue
                    try:
                        rows.append(json.loads(ln))
                    except Exception:
                        continue
            except Exception:
                pass
        if not rows and self.recent_path.exists():
            try:
                data = json.loads(self.recent_path.read_text(encoding="utf-8"))
                if isinstance(data, list):
                    rows = data
            except Exception:
                pass
        return rows[-RECENT_CACHE_LIMIT:]

    def post(
        self,
        sender: str,
        recipient: str,
        body: str,
        kind: str = "chat",
        sender_agent: str = "",
        team_id: str = "",
        project: str = "",
        branch: str = "",
        commit_id: str = "",
    ) -> dict[str, Any]:
        """Lock-free sharded O_APPEND Arrow IPC post + O_APPEND recent tail (StepFun-5 Track 04+09)."""
        import pyarrow as pa
        import pyarrow.ipc as ipc

        ts = _now_ms()
        msg_id = uuid.uuid4().hex[:10]
        agent = (sender_agent or sender).strip().lower()
        clean_body = body.strip()
        stored_body = self._maybe_dedup_body(clean_body)
        row = {
            "msg_id": msg_id,
            "ts_ms": ts,
            "team_id": team_id or "",
            "sender": sender or "user",
            "sender_agent": agent,
            "recipient": recipient or "all",
            "kind": kind or "chat",
            "body": stored_body,
            "project": project or "",
            "branch": branch or "",
            "commit_id": commit_id or "",
        }

        schema = _bus_schema()
        batch = pa.RecordBatch.from_pydict({k: [v] for k, v in row.items()}, schema=schema)
        # Schemaless Arrow IPC RecordBatch frame (cached schema) -> ~4x faster serialization
        frame = BUS_MSG_MAGIC + batch.serialize().to_pybytes()
        packet = struct.pack("<I", len(frame)) + frame

        cache_row = dict(row)
        cache_row["body"] = clean_body
        cache_row["time"] = _fmt_clock(ts)
        line_bytes = (json.dumps(cache_row, ensure_ascii=False) + "\n").encode("utf-8")

        # Optimistic inode-verified cached O_APPEND write (zero global lock, safe across concurrent compaction)
        shard_path = self._shard_path(f"{sender}:{agent}")
        written_stat = None
        for _attempt in range(10):
            with self._fd_lock:
                fd = self._cached_append_fd(shard_path)
            try:
                os.write(fd, packet)
                written_stat = os.fstat(fd)
            except OSError:
                written_stat = None
            try:
                if written_stat is not None and os.stat(shard_path).st_ino == written_stat.st_ino:
                    break
            except FileNotFoundError:
                pass
            with self._fd_lock:
                self._drop_cached_fd(shard_path)
        else:
            raise RuntimeError("bus shard sealed repeatedly; retry post")
        shard_size = written_stat.st_size

        with self._fd_lock:
            rfd = self._cached_append_fd(self.recent_jsonl_path)
        try:
            try:
                if os.stat(self.recent_jsonl_path).st_ino != os.fstat(rfd).st_ino:
                    raise FileNotFoundError
            except FileNotFoundError:
                with self._fd_lock:
                    self._drop_cached_fd(self.recent_jsonl_path)
                    rfd = self._cached_append_fd(self.recent_jsonl_path)
            os.write(rfd, line_bytes)
        except OSError:
            with self._fd_lock:
                self._drop_cached_fd(self.recent_jsonl_path)

        # Non-blocking epoch seal & compact only when this shard crosses threshold
        if shard_size >= COMPACT_THRESHOLD_BYTES:
            try:
                self.compact()
            except Exception:
                pass

        return cache_row

    def recent_fast(self, limit: int = 20) -> list[dict[str, Any]]:
        """Zero-pyarrow sub-millisecond read of recent bus messages for HUD/widget."""
        rows = self._read_recent_unlocked()
        return list(reversed(rows[-limit:]))

    def _decode_ipc_file(self, path: Path) -> list[Any]:
        import pyarrow as pa
        import pyarrow.ipc as ipc

        if not path.exists():
            return []
        try:
            data = path.read_bytes()
        except OSError:
            return []
        out = []
        pos = 0
        n = len(data)
        while pos + 4 <= n:
            (flen,) = struct.unpack_from("<I", data, pos)
            pos += 4
            if pos + flen > n:
                break
            buf = pa.py_buffer(memoryview(data)[pos : pos + flen])
            pos += flen
            try:
                if bytes(buf[: len(BUS_MSG_MAGIC)]) == BUS_MSG_MAGIC:
                    msg = ipc.read_message(buf[len(BUS_MSG_MAGIC) :])
                    out.append(pa.Table.from_batches([ipc.read_record_batch(msg, _bus_schema())]))
                else:
                    with ipc.open_stream(buf) as reader:
                        out.append(reader.read_all())
            except Exception:
                continue
        return out

    def read_all(
        self,
        recipient: str | None = None,
        team_id: str | None = None,
        limit: int = 30,
        until_ts_ms: int | None = None,
    ) -> list[dict[str, Any]]:
        """Vectorized PyArrow read across Parquet archive + all sharded Arrow IPC streams."""
        import pyarrow as pa
        import pyarrow.compute as pc
        import pyarrow.parquet as pq

        tables: list[pa.Table] = []
        with self._lock(exclusive=False):
            if self.parquet_path.exists():
                filters = [("team_id", "=", team_id)] if team_id else None
                tables.append(pq.read_table(str(self.parquet_path), filters=filters))
            tables.extend(self._decode_ipc_file(self.hot_ipc))
            if self.shards_dir.is_dir():
                for sp in sorted(self.shards_dir.glob("*.arrowlog")):
                    tables.extend(self._decode_ipc_file(sp))
                for sp in sorted(self.shards_dir.glob("*.sealed")):
                    tables.extend(self._decode_ipc_file(sp))

        if not tables:
            return []
        merged = pa.concat_tables(tables)
        # Pushdown filters in Arrow C++ before converting to Python
        if until_ts_ms is not None:
            merged = merged.filter(pc.less_equal(merged["ts_ms"], until_ts_ms))
        if team_id:
            merged = merged.filter(pc.equal(merged["team_id"], team_id))
        if recipient:
            r_low = recipient.lower()
            rec_l = pc.utf8_lower(merged["recipient"])
            snd_l = pc.utf8_lower(merged["sender"])
            mask = pc.or_(pc.or_(pc.equal(rec_l, "all"), pc.equal(rec_l, r_low)), pc.equal(snd_l, r_low))
            merged = merged.filter(mask)
        if merged.num_rows == 0:
            return []

        # Idempotency dedup by msg_id (handles optimistic retry across seal/rename boundary)
        if merged.num_rows > 1:
            unique_ids = pc.unique(merged["msg_id"])
            if len(unique_ids) < merged.num_rows:
                seen: set[str] = set()
                keep = []
                for i, mid in enumerate(merged["msg_id"].to_pylist()):
                    if mid not in seen:
                        seen.add(mid)
                        keep.append(i)
                merged = merged.take(pa.array(keep, type=pa.int64()))
        # Single Arrow C++ sort + top-k slice
        if merged.num_rows > 1:
            idx = pc.array_sort_indices(merged["ts_ms"], order="descending")
            merged = merged.take(idx.slice(0, limit))
        else:
            merged = merged.slice(0, limit)

        out = merged.to_pylist()
        for r in out:
            r["body"] = self._resolve_body(r["body"])
            r["time"] = _fmt_clock(r["ts_ms"])
        return out

    def _compact_unlocked(self) -> dict[str, Any]:
        import pyarrow as pa
        import pyarrow.parquet as pq

        # Epoch-seal active shards via atomic rename so concurrent writers immediately open fresh shards
        sealed: list[Path] = []
        stamp = f"{_now_ms()}-{uuid.uuid4().hex[:4]}"
        if self.hot_ipc.exists() and self.hot_ipc.stat().st_size > 0:
            s_hot = self.shards_dir / f"legacy-{stamp}.sealed"
            try:
                os.replace(self.hot_ipc, s_hot)
                sealed.append(s_hot)
            except OSError:
                pass
        if self.shards_dir.is_dir():
            for sp in sorted(self.shards_dir.glob("*.arrowlog")):
                if sp.stat().st_size == 0:
                    continue
                target = sp.with_name(f"{sp.stem}-{stamp}.sealed")
                try:
                    os.replace(sp, target)
                    sealed.append(target)
                except OSError:
                    continue
            for sp in sorted(self.shards_dir.glob("*.sealed")):
                if sp not in sealed:
                    sealed.append(sp)

        tables: list[pa.Table] = []
        if self.parquet_path.exists():
            tables.append(pq.read_table(str(self.parquet_path)))
        for sp in sealed:
            tables.extend(self._decode_ipc_file(sp))
        if not tables:
            return {"ok": True, "rows": 0}

        merged = pa.concat_tables(tables)
        tmp = self.parquet_path.with_suffix(".parquet.tmp")
        pq.write_table(merged, str(tmp), compression="zstd", use_dictionary=True)
        os.replace(tmp, self.parquet_path)
        for sp in sealed:
            try:
                sp.unlink()
            except OSError:
                pass

        # Trim recent.jsonl ring to last RECENT_CACHE_LIMIT rows
        recent = self._read_recent_unlocked()
        if recent:
            _atomic_write_bytes(
                self.recent_jsonl_path,
                ("\n".join(json.dumps(r, ensure_ascii=False) for r in recent) + "\n").encode("utf-8"),
            )
            _atomic_write_bytes(self.recent_path, json.dumps(recent, ensure_ascii=False).encode("utf-8"))

        return {"ok": True, "rows": merged.num_rows, "bytes": self.parquet_path.stat().st_size}

    def compact(self) -> dict[str, Any]:
        with self._lock(exclusive=True):
            return self._compact_unlocked()

    def deliver_to_sessions(
        self,
        msg: dict[str, Any],
        sessions: list[dict[str, Any]],
        poke: bool = False,
    ) -> list[dict[str, Any]]:
        """Deliver message to matching active agent workspaces (.orca-inbox.jsonl) + tmux wakeup."""
        delivered: list[dict[str, Any]] = []
        rec = msg["recipient"].lower()
        sender = msg["sender"].lower()
        team = msg.get("team_id", "")

        for s in sessions:
            sid = s["id"]
            ag = s["agent"].lower()
            sbranch = (s.get("branch") or "").lower()
            msg_branch = (msg.get("branch") or "").lower()
            # Never echo back to the exact sending session; allow sibling sessions of the same agent (e.g. pi-1 -> pi-2)
            if sid.lower() == sender:
                continue
            if ag == sender and rec != sid.lower() and (not sbranch or sbranch == msg_branch):
                continue
            if team and s.get("team_id") and s.get("team_id") != team and rec == "all":
                continue
            matched = (
                rec == "all"
                or rec == sid.lower()
                or rec == ag
                or rec == sbranch
                or rec == f"@{ag}"
                or rec == f"@{sid.lower()}"
            )
            if not matched:
                continue

            # 1. Always append to workspace .orca-inbox.jsonl (lossless, zero TUI disruption)
            ws = s.get("workspace")
            if ws and Path(ws).is_dir():
                try:
                    with open(Path(ws) / ".orca-inbox.jsonl", "a", encoding="utf-8") as f:
                        f.write(json.dumps(msg, ensure_ascii=False) + "\n")
                except OSError:
                    pass

            # 2. Live tmux wakeup via reliable bracketed paste:
            #    - If session is idle (or --poke forced): paste + submit directly so agent wakes up!
            #    - If session is working: show non-intrusive tmux status banner.
            ref_tag = f" [{msg['branch']}@{msg['commit_id'][:7]}]" if msg.get("commit_id") else ""
            notice = f"[ORCA-BUS {msg['kind'].upper()} from @{msg['sender']}{ref_tag}]: {msg['body']}"
            method = "inbox"
            if poke or s.get("state") == "idle":
                try:
                    from .tuidrive import send_bracketed_paste

                    send_bracketed_paste(sid, notice, submit=True)
                    method = "tmux-wake"
                except Exception:
                    method = "inbox"
            else:
                try:
                    subprocess.run(["tmux", "display-message", "-t", sid, notice[:140]], capture_output=True, timeout=1.0)
                    method = "tmux-banner"
                except Exception:
                    method = "inbox"

            delivered.append({"session": sid, "agent": ag, "branch": sbranch, "method": method})
        return delivered
