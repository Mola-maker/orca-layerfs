"""Apache Arrow IPC + Parquet DAG Task Board with Cumora-style Seen-Cursor Freshness Gate.

Provides:
- Structured multi-agent DAG plans (`depends_on`, `files_scope`, `wave`, `role`, `agent`).
- Monotonic `cursor` freshness gate (`seen_cursor`): prevents concurrent agents from
  double-claiming tasks or acting on stale squad decisions (returns `held: true` + fresh delta).
- Automatic topological wave unlocking: when an upstream task completes with a LayerFS
  commit, downstream dependent tasks become `ready` and carry the upstream commit list.
- LSM Apache Arrow IPC append journal (`board/hot.arrowlog`) + ZSTD Parquet archive
  (`board/events.parquet`) + atomic `board/state.json` for sub-ms HUD polling.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import struct
import time
from pathlib import Path
from typing import Any

from .arrow_store import DEFAULT_HOME, _atomic_write_bytes, _now_ms

COMPACT_THRESHOLD_BYTES = 256 * 1024


def _board_event_schema():
    import pyarrow as pa

    return pa.schema([
        pa.field("cursor", pa.int64()),
        pa.field("ts_ms", pa.int64()),
        pa.field("team_id", pa.string()),
        pa.field("task_id", pa.string()),
        pa.field("event", pa.string()),
        pa.field("actor", pa.string()),
        pa.field("status", pa.string()),
        pa.field("commit_id", pa.string()),
        pa.field("detail", pa.string()),
    ])


def compute_waves(tasks: list[dict[str, Any]]) -> dict[str, int]:
    """Topological wave assignment (1-based). Breaks any accidental cycle safely."""
    by_id = {t["task_id"]: t for t in tasks}
    memo: dict[str, int] = {}
    visiting: set[str] = set()

    def depth(tid: str) -> int:
        if tid in memo:
            return memo[tid]
        if tid in visiting or tid not in by_id:
            return 1
        visiting.add(tid)
        deps = [d for d in (by_id[tid].get("depends_on") or []) if d in by_id and d != tid]
        w = 1 if not deps else (max(depth(d) for d in deps) + 1)
        visiting.discard(tid)
        memo[tid] = w
        return w

    for t in tasks:
        depth(t["task_id"])
    return memo


class ArrowTaskBoard:
    """DAG Task Board with Cumora seen-cursor freshness gate and Apache Arrow event journal."""

    def __init__(self, home: Path | str | None = None) -> None:
        self.home = Path(home) if home else DEFAULT_HOME
        self.dir = self.home / "board"
        self.dir.mkdir(parents=True, exist_ok=True)
        self.state_path = self.dir / "state.json"
        self.hot_ipc = self.dir / "hot.arrowlog"
        self.parquet_path = self.dir / "events.parquet"
        self.lock_path = self.dir / "board.lock"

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

    def _read_state_unlocked(self) -> dict[str, Any]:
        if not self.state_path.exists():
            return {"cursor": 0, "teams": {}}
        try:
            data = json.loads(self.state_path.read_text(encoding="utf-8"))
            if isinstance(data, dict) and "teams" in data:
                return data
        except Exception:
            pass
        return {"cursor": 0, "teams": {}}

    def _write_state_unlocked(self, state: dict[str, Any]) -> None:
        _atomic_write_bytes(self.state_path, json.dumps(state, indent=2, ensure_ascii=False).encode("utf-8"))

    def _log_event_unlocked(
        self,
        cursor: int,
        team_id: str,
        task_id: str,
        event: str,
        actor: str,
        status: str,
        commit_id: str = "",
        detail: str = "",
    ) -> None:
        import pyarrow as pa
        import pyarrow.ipc as ipc

        schema = _board_event_schema()
        batch = pa.RecordBatch.from_pydict(
            {
                "cursor": [cursor],
                "ts_ms": [_now_ms()],
                "team_id": [team_id],
                "task_id": [task_id],
                "event": [event],
                "actor": [actor],
                "status": [status],
                "commit_id": [commit_id],
                "detail": [detail[:300]],
            },
            schema=schema,
        )
        sink = pa.BufferOutputStream()
        with ipc.new_stream(sink, schema) as writer:
            writer.write_batch(batch)
        frame = sink.getvalue().to_pybytes()
        with open(self.hot_ipc, "ab") as f:
            f.write(struct.pack("<I", len(frame)))
            f.write(frame)
        if self.hot_ipc.stat().st_size >= COMPACT_THRESHOLD_BYTES:
            self._compact_unlocked()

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
        return {"ok": True, "rows": merged.num_rows}

    def create_team_plan(
        self,
        team_id: str,
        goal: str,
        project: str,
        from_branch: str,
        tasks: list[dict[str, Any]],
        mode: str = "auto",
        orchestrator_cfg: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Register a DAG team plan on the Arrow Task Board."""
        waves = compute_waves(tasks)
        now = _now_ms()
        normalized: list[dict[str, Any]] = []
        for idx, t in enumerate(tasks):
            tid = t.get("task_id") or f"T{idx + 1}"
            deps = [d for d in (t.get("depends_on") or []) if d != tid]
            w = waves.get(tid, 1)
            normalized.append({
                "task_id": tid,
                "team_id": team_id,
                "agent": t["agent"],
                "role": t.get("role", "WORKER"),
                "title": t.get("title") or t["subtask"][:60],
                "subtask": t["subtask"],
                "branch": t.get("branch", ""),
                "depends_on": deps,
                "files_scope": t.get("files_scope") or [],
                "wave": w,
                "status": "ready" if not deps else "pending",
                "session_id": "",
                "claimed_by": "",
                "commit_id": "",
                "summary": "",
                "idle_since_ms": 0,
                "updated_at_ms": now,
                "last_cursor": 0,
            })

        with self._lock(exclusive=True):
            st = self._read_state_unlocked()
            st["cursor"] = int(st.get("cursor", 0)) + 1
            cur = st["cursor"]
            for t in normalized:
                t["last_cursor"] = cur
            team_obj: dict[str, Any] = {
                "team_id": team_id,
                "goal": goal,
                "project": project,
                "from_branch": from_branch,
                "mode": mode,
                "status": "planned" if mode == "plan_only" else "active",
                "created_at_ms": now,
                "cursor": cur,
                "tasks": normalized,
            }
            if orchestrator_cfg is not None:
                team_obj["orchestrator"] = dict(orchestrator_cfg)
            st["teams"][team_id] = team_obj
            self._write_state_unlocked(st)
            self._log_event_unlocked(cur, team_id, "*", "plan_created", "coordinator", team_obj["status"], detail=goal)
            return team_obj

    def mark_running(self, team_id: str, task_id: str, session_id: str, actor: str = "coordinator") -> dict[str, Any]:
        with self._lock(exclusive=True):
            st = self._read_state_unlocked()
            team = st["teams"].get(team_id)
            if not team:
                raise KeyError(f"team not found: {team_id}")
            task = next((t for t in team["tasks"] if t["task_id"] == task_id), None)
            if not task:
                raise KeyError(f"task not found: {team_id}/{task_id}")
            st["cursor"] = int(st.get("cursor", 0)) + 1
            cur = st["cursor"]
            task["status"] = "running"
            task["session_id"] = session_id
            task["claimed_by"] = actor
            task["updated_at_ms"] = _now_ms()
            task["last_cursor"] = cur
            team["status"] = "active"
            team["cursor"] = cur
            self._write_state_unlocked(st)
            self._log_event_unlocked(cur, team_id, task_id, "running", actor, "running", detail=session_id)
            return {"ok": True, "cursor": cur, "task": task}

    def claim_task(
        self,
        team_id: str,
        task_id: str,
        actor: str,
        seen_cursor: int | None = None,
    ) -> dict[str, Any]:
        """Claim a ready task, enforcing Cumora's seen-cursor freshness gate."""
        with self._lock(exclusive=True):
            st = self._read_state_unlocked()
            cur = int(st.get("cursor", 0))
            team = st["teams"].get(team_id)
            if not team:
                return {"ok": False, "error": f"team not found: {team_id}"}
            task = next((t for t in team["tasks"] if t["task_id"] == task_id), None)
            if not task:
                return {"ok": False, "error": f"task not found: {team_id}/{task_id}"}

            # Cumora seen-cursor freshness gate
            if seen_cursor is not None and seen_cursor < cur:
                changed = [t for t in team["tasks"] if t.get("last_cursor", 0) > seen_cursor]
                if changed:
                    return {
                        "ok": False,
                        "held": True,
                        "reason": "stale_cursor",
                        "seen_cursor": seen_cursor,
                        "current_cursor": cur,
                        "changed_tasks": [
                            {"task_id": t["task_id"], "status": t["status"], "claimed_by": t["claimed_by"]}
                            for t in changed
                        ],
                    }

            if task["status"] != "ready":
                return {
                    "ok": False,
                    "held": True,
                    "reason": (
                        "dependencies_not_satisfied"
                        if task["status"] == "pending"
                        else f"task already {task['status']} by {task.get('claimed_by') or 'another agent'}"
                    ),
                    "current_cursor": cur,
                }

            st["cursor"] = cur + 1
            new_cur = st["cursor"]
            task["status"] = "running"
            task["claimed_by"] = actor
            task["updated_at_ms"] = _now_ms()
            task["last_cursor"] = new_cur
            team["cursor"] = new_cur
            self._write_state_unlocked(st)
            self._log_event_unlocked(new_cur, team_id, task_id, "claimed", actor, "running")
            return {"ok": True, "cursor": new_cur, "task": task}

    def complete_task(
        self,
        team_id: str,
        task_id: str,
        actor: str,
        summary: str = "",
        commit_id: str = "",
        failed: bool = False,
        seen_cursor: int | None = None,
    ) -> dict[str, Any]:
        """Mark a task done/failed and automatically unlock any downstream DAG tasks whose dependencies are satisfied."""
        with self._lock(exclusive=True):
            st = self._read_state_unlocked()
            cur = int(st.get("cursor", 0))
            team = st["teams"].get(team_id)
            if not team:
                return {"ok": False, "error": f"team not found: {team_id}"}
            task = next((t for t in team["tasks"] if t["task_id"] == task_id), None)
            if not task:
                return {"ok": False, "error": f"task not found: {team_id}/{task_id}"}

            new_status = "failed" if failed else "done"
            # Idempotent repeat completion on an already-terminal task (checked BEFORE stale cursor!)
            if task["status"] in ("done", "failed"):
                return {
                    "ok": True,
                    "idempotent": True,
                    "cursor": cur,
                    "task": task,
                    "newly_ready": [],
                    "team_status": team["status"],
                }

            if seen_cursor is not None and seen_cursor < task.get("last_cursor", 0):
                return {
                    "ok": False,
                    "held": True,
                    "reason": "stale_cursor_on_task",
                    "current_cursor": cur,
                    "task_cursor": task.get("last_cursor", 0),
                }

            st["cursor"] = cur + 1
            new_cur = st["cursor"]
            task["status"] = new_status
            task["summary"] = summary
            if commit_id:
                task["commit_id"] = commit_id
            task["updated_at_ms"] = _now_ms()
            task["last_cursor"] = new_cur

            # Unlock downstream DAG tasks whose dependencies are ALL done
            done_ids = {t["task_id"] for t in team["tasks"] if t["status"] == "done"}
            newly_ready: list[dict[str, Any]] = []
            for t in team["tasks"]:
                if t["status"] == "pending":
                    deps = t.get("depends_on") or []
                    if all(d in done_ids for d in deps):
                        t["status"] = "ready"
                        t["last_cursor"] = new_cur
                        t["updated_at_ms"] = _now_ms()
                        newly_ready.append(t)

            if all(t["status"] in ("done", "failed") for t in team["tasks"]):
                team["status"] = "failed" if any(t["status"] == "failed" for t in team["tasks"]) else "completed"
            team["cursor"] = new_cur
            self._write_state_unlocked(st)
            self._log_event_unlocked(new_cur, team_id, task_id, new_status, actor, new_status, commit_id=commit_id, detail=summary)
            return {
                "ok": True,
                "cursor": new_cur,
                "task": task,
                "newly_ready": newly_ready,
                "team_status": team["status"],
            }

    def update_task_idle(self, team_id: str, task_id: str, idle_since_ms: int) -> None:
        """Persist idle_since_ms only when transitioning between active and idle (avoids extra disk writes)."""
        with self._lock(exclusive=True):
            st = self._read_state_unlocked()
            team = st["teams"].get(team_id)
            if not team:
                return
            task = next((t for t in team["tasks"] if t["task_id"] == task_id), None)
            if not task:
                return
            if int(task.get("idle_since_ms") or 0) == int(idle_since_ms):
                return
            task["idle_since_ms"] = int(idle_since_ms)
            self._write_state_unlocked(st)

    def update_team_report(
        self,
        team_id: str,
        report: dict[str, Any],
        status: str | None = None,
        orchestrator_patch: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Attach a synthesized orchestrator report & next-step actions to a team."""
        with self._lock(exclusive=True):
            st = self._read_state_unlocked()
            team = st["teams"].get(team_id)
            if not team:
                raise KeyError(f"team not found: {team_id}")
            st["cursor"] = int(st.get("cursor", 0)) + 1
            cur = st["cursor"]
            team["report"] = report
            if status:
                team["status"] = status
            if orchestrator_patch:
                orch = dict(team.get("orchestrator") or {})
                orch.update(orchestrator_patch)
                team["orchestrator"] = orch
            team["cursor"] = cur
            self._write_state_unlocked(st)
            self._log_event_unlocked(
                cur,
                team_id,
                "*",
                "report_ready",
                "orchestrator",
                team["status"],
                detail=str(report.get("headline", ""))[:240],
            )
            return team

    def get_team(self, team_id: str) -> dict[str, Any] | None:
        st = self._read_state_unlocked()
        return st["teams"].get(team_id)

    def fast_summary(self, limit_teams: int = 4) -> dict[str, Any]:
        """Zero-pyarrow sub-ms board snapshot for HUD widget."""
        st = self._read_state_unlocked()
        teams = sorted(st.get("teams", {}).values(), key=lambda t: t.get("created_at_ms", 0), reverse=True)
        latest = teams[0] if teams else None
        return {
            "cursor": int(st.get("cursor", 0)),
            "team_count": len(teams),
            "active_team": latest,
            "teams": teams[:limit_teams],
        }
