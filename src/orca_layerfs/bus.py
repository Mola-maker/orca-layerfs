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
import json
import os
import struct
import subprocess
import time
import uuid
from pathlib import Path
from typing import Any

from .arrow_store import DEFAULT_HOME, _atomic_write_bytes, _now_ms

COMPACT_THRESHOLD_BYTES = 256 * 1024
RECENT_CACHE_LIMIT = 40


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
        self.dir.mkdir(parents=True, exist_ok=True)
        self.hot_ipc = self.dir / "hot.arrowlog"
        self.parquet_path = self.dir / "messages.parquet"
        self.recent_path = self.dir / "recent.json"
        self.lock_path = self.dir / "bus.lock"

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
        if not self.recent_path.exists():
            return []
        try:
            data = json.loads(self.recent_path.read_text(encoding="utf-8"))
            return data if isinstance(data, list) else []
        except Exception:
            return []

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
        """Append a message as an Apache Arrow IPC RecordBatch + update sub-ms ring cache."""
        import pyarrow as pa
        import pyarrow.ipc as ipc

        ts = _now_ms()
        msg_id = uuid.uuid4().hex[:10]
        agent = (sender_agent or sender).strip().lower()
        row = {
            "msg_id": msg_id,
            "ts_ms": ts,
            "team_id": team_id or "",
            "sender": sender or "user",
            "sender_agent": agent,
            "recipient": recipient or "all",
            "kind": kind or "chat",
            "body": body.strip(),
            "project": project or "",
            "branch": branch or "",
            "commit_id": commit_id or "",
        }

        schema = _bus_schema()
        batch = pa.RecordBatch.from_pydict({k: [v] for k, v in row.items()}, schema=schema)
        sink = pa.BufferOutputStream()
        with ipc.new_stream(sink, schema) as writer:
            writer.write_batch(batch)
        frame = sink.getvalue().to_pybytes()

        with self._lock(exclusive=True):
            with open(self.hot_ipc, "ab") as f:
                f.write(struct.pack("<I", len(frame)))
                f.write(frame)

            recent = self._read_recent_unlocked()
            cache_row = dict(row)
            cache_row["time"] = _fmt_clock(ts)
            recent.append(cache_row)
            if len(recent) > RECENT_CACHE_LIMIT:
                recent = recent[-RECENT_CACHE_LIMIT:]
            _atomic_write_bytes(self.recent_path, json.dumps(recent, ensure_ascii=False).encode("utf-8"))

            if self.hot_ipc.stat().st_size >= COMPACT_THRESHOLD_BYTES:
                self._compact_unlocked()

        return cache_row

    def recent_fast(self, limit: int = 20) -> list[dict[str, Any]]:
        """Zero-pyarrow sub-millisecond read of recent bus messages for HUD/widget."""
        rows = self._read_recent_unlocked()
        return list(reversed(rows[-limit:]))

    def read_all(
        self,
        recipient: str | None = None,
        team_id: str | None = None,
        limit: int = 30,
    ) -> list[dict[str, Any]]:
        """Read full history across ZSTD Parquet archive + hot Arrow IPC frames."""
        import pyarrow as pa
        import pyarrow.ipc as ipc
        import pyarrow.parquet as pq

        tables: list[pa.Table] = []
        with self._lock(exclusive=False):
            if self.parquet_path.exists():
                tables.append(pq.read_table(str(self.parquet_path)))
            if self.hot_ipc.exists():
                data = self.hot_ipc.read_bytes()
                pos = 0
                n = len(data)
                while pos + 4 <= n:
                    (flen,) = struct.unpack_from("<I", data, pos)
                    pos += 4
                    if pos + flen > n:
                        break
                    buf = pa.py_buffer(memoryview(data)[pos : pos + flen])
                    pos += flen
                    with ipc.open_stream(buf) as reader:
                        tables.append(reader.read_all())

        if not tables:
            return []
        merged = pa.concat_tables(tables)
        rows = merged.to_pylist()
        if team_id:
            rows = [r for r in rows if r["team_id"] == team_id]
        if recipient:
            r_low = recipient.lower()
            rows = [
                r
                for r in rows
                if r["recipient"].lower() in ("all", r_low)
                or r["sender"].lower() == r_low
            ]
        rows.sort(key=lambda r: r["ts_ms"], reverse=True)
        out = rows[:limit]
        for r in out:
            r["time"] = _fmt_clock(r["ts_ms"])
        return out

    def _compact_unlocked(self) -> dict[str, Any]:
        import pyarrow as pa
        import pyarrow.ipc as ipc
        import pyarrow.parquet as pq

        tables: list[pa.Table] = []
        if self.parquet_path.exists():
            tables.append(pq.read_table(str(self.parquet_path)))
        if self.hot_ipc.exists():
            data = self.hot_ipc.read_bytes()
            pos = 0
            n = len(data)
            while pos + 4 <= n:
                (flen,) = struct.unpack_from("<I", data, pos)
                pos += 4
                if pos + flen > n:
                    break
                buf = pa.py_buffer(memoryview(data)[pos : pos + flen])
                pos += flen
                with ipc.open_stream(buf) as reader:
                    tables.append(reader.read_all())
        if not tables:
            return {"ok": True, "rows": 0}
        merged = pa.concat_tables(tables)
        tmp = self.parquet_path.with_suffix(".parquet.tmp")
        pq.write_table(merged, str(tmp), compression="zstd", use_dictionary=True)
        os.replace(tmp, self.parquet_path)
        if self.hot_ipc.exists():
            self.hot_ipc.unlink()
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
            if sid.lower() == sender or ag == sender:
                continue
            if team and s.get("team_id") and s.get("team_id") != team and rec == "all":
                continue
            matched = (
                rec == "all"
                or rec == sid.lower()
                or rec == ag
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

            # 2. Live tmux wakeup:
            #    - If session is idle (or --poke forced): inject message directly so agent wakes up!
            #    - If session is working: show non-intrusive tmux status banner.
            ref_tag = f" [{msg['branch']}@{msg['commit_id'][:7]}]" if msg.get("commit_id") else ""
            notice = f"[ORCA-BUS {msg['kind'].upper()} from @{msg['sender']}{ref_tag}]: {msg['body']}"
            method = "inbox"
            if poke or s.get("state") == "idle":
                try:
                    subprocess.run(["tmux", "send-keys", "-t", sid, "-l", notice], capture_output=True, timeout=1.5)
                    subprocess.run(["tmux", "send-keys", "-t", sid, "Enter"], capture_output=True, timeout=1.5)
                    method = "tmux-wake"
                except Exception:
                    method = "inbox"
            else:
                try:
                    subprocess.run(["tmux", "display-message", "-t", sid, notice[:140]], capture_output=True, timeout=1.0)
                    method = "tmux-banner"
                except Exception:
                    method = "inbox"

            delivered.append({"session": sid, "agent": ag, "method": method})
        return delivered
