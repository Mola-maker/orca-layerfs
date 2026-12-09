"""Android-15-Safe Agent Lifecycle GC, Auto-Reaper & Session History Archiver.

Synthesized from StepFun-5 R2 (`r2-agent-reaper.md`):
- Dynamic `/proc` phantom-process budget calculator tailored to Android 15's
  `max_phantom_processes = 32` ceiling (prevents container kills during bursts).
- Safe session archival (`sessions_history/<session>/<stamp>-<id>/`) capturing
  metadata, tmux scrollback transcript, LayerFS commit head, and Arrow Bus context
  BEFORE cleaning up isolated agentenv or stopping tmux.
- Policy-driven GC (`reap_once`): auto-checkpoints dirty LayerFS branches,
  archives transcripts, cleans up isolated agentenvs (never following credential
  symlinks), reaps done/idle/dead/high-RSS managed sessions, and preserves full
  resume pointers so any coder can restart from that exact point.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import subprocess
import time
import uuid
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .arrow_store import _atomic_write_bytes, _now_ms

if TYPE_CHECKING:
    from .orchestrator import OrcaOrchestrator

ANDROID_PHANTOM_LIMIT = 32
DEFAULT_PHANTOM_BASE = 2
DEFAULT_PHANTOM_RESERVE = 4
DEFAULT_DONE_GRACE_MS = 90 * 1000         # 90s grace after done/error
DEFAULT_IDLE_REAP_MS = 10 * 60 * 1000     # 10m idle timeout
DEFAULT_RSS_BUDGET_MB = 2048              # 2 GiB total managed agent RSS soft budget
AUTO_REAP_INTERVAL_S = 25.0


def compute_phantom_budget(
    managed_sessions: list[dict[str, Any]] | None = None,
    hard_limit: int = ANDROID_PHANTOM_LIMIT,
    base_overhead: int | None = None,
    reserve: int | None = None,
    max_concurrent: int | None = None,
) -> dict[str, Any]:
    """Direct zero-fork `/proc` scan computing safe concurrent agent launch slots."""
    base = int(os.environ.get("ORCA_PHANTOM_BASE", str(DEFAULT_PHANTOM_BASE))) if base_overhead is None else base_overhead
    resv = int(os.environ.get("ORCA_PHANTOM_RESERVE", str(DEFAULT_PHANTOM_RESERVE))) if reserve is None else reserve
    max_c = int(os.environ.get("ORCA_MAX_CONCURRENT", "5")) if max_concurrent is None else max_concurrent

    visible_procs = 0
    zombies = 0
    try:
        for name in os.listdir("/proc"):
            if not name.isdigit():
                continue
            try:
                stat_txt = Path(f"/proc/{name}/stat").read_text(encoding="ascii", errors="ignore")
                rp = stat_txt.rfind(")")
                if rp > 0 and len(stat_txt) > rp + 2 and stat_txt[rp + 2] == "Z":
                    zombies += 1
                    continue
                visible_procs += 1
            except OSError:
                continue
    except OSError:
        visible_procs = 20

    live_agents = len(managed_sessions or [])
    free_procs = max(0, hard_limit - base - resv - visible_procs)
    # Charge 2 procs per lean agent (1 agent + 1 active bash/python subcommand headroom)
    safe_new_slots = min(max(0, max_c - live_agents), free_procs // 2)
    return {
        "ts_ms": _now_ms(),
        "hard_limit": hard_limit,
        "visible_procs": visible_procs,
        "zombies": zombies,
        "base_overhead": base,
        "reserve": resv,
        "free_procs": free_procs,
        "live_agents": live_agents,
        "max_concurrent": max_c,
        "safe_new_slots": safe_new_slots,
        "pressure": "critical" if free_procs <= 2 else "high" if free_procs <= 6 else "ok",
    }


class AgentReaper:
    """Lifecycle GC, safe session archiver, and history ledger for Orca agents."""

    def __init__(self, store_home: Path) -> None:
        self.home = Path(store_home)
        self.history_dir = self.home / "sessions_history"
        self.history_dir.mkdir(parents=True, exist_ok=True)
        self.index_jsonl = self.history_dir / "index.jsonl"
        self.phantom_path = self.home / "phantom.json"
        self.lock_path = self.home / "reaper.lock"
        self.auto_stamp_path = self.home / ".last_auto_reap"
        self.idle_track_path = self.home / "session_idle.json"

    def _read_idle_map(self) -> dict[str, int]:
        try:
            data = json.loads(self.idle_track_path.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return {str(k): int(v) for k, v in data.items()}
        except Exception:
            pass
        return {}

    def _write_idle_map(self, idle_map: dict[str, int]) -> None:
        try:
            _atomic_write_bytes(self.idle_track_path, json.dumps(idle_map, indent=2).encode("utf-8"))
        except OSError:
            pass

    def should_auto_reap(self, min_interval_s: float = AUTO_REAP_INTERVAL_S) -> bool:
        if os.environ.get("ORCA_AUTO_REAP", "1") == "0":
            return False
        try:
            if self.auto_stamp_path.exists():
                if (time.time() - self.auto_stamp_path.stat().st_mtime) < min_interval_s:
                    return False
        except OSError:
            pass
        try:
            self.auto_stamp_path.write_text(str(_now_ms()), encoding="utf-8")
        except OSError:
            pass
        return True

    @contextlib.contextmanager
    def _lock(self):
        self.home.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(self.lock_path), os.O_CREAT | os.O_RDWR, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    def _capture_full_transcript(self, session_id: str, lines: int = 300) -> str:
        try:
            r = subprocess.run(
                ["tmux", "capture-pane", "-p", "-t", session_id, "-S", f"-{lines}"],
                capture_output=True,
                text=True,
                timeout=2.0,
            )
            return r.stdout if r.returncode == 0 else ""
        except Exception:
            return ""

    def archive_session(
        self,
        orca: OrcaOrchestrator,
        session_id: str,
        smeta: dict[str, Any],
        state: str = "stopped",
        reason: str = "manual_stop",
        rss_mb: float = 0.0,
        commit_id: str = "",
        transcript_override: str | None = None,
    ) -> dict[str, Any]:
        """Atomically archive a session's metadata, transcript, commit head, and bus context."""
        ts_ms = _now_ms()
        utc_stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime(ts_ms / 1000.0))
        arch_id = f"{utc_stamp}-{uuid.uuid4().hex[:6]}"
        safe_sid = "".join(c if (c.isalnum() or c in "-_.") else "_" for c in session_id)[:48]
        final_dir = self.history_dir / safe_sid / arch_id
        tmp_dir = self.history_dir / safe_sid / f".tmp-{arch_id}"
        tmp_dir.mkdir(parents=True, exist_ok=True)

        transcript = transcript_override if transcript_override is not None else self._capture_full_transcript(session_id)
        project = smeta.get("project", "")
        branch = smeta.get("branch", "")
        team_id = smeta.get("team_id", "")
        agent = smeta.get("agent", "shell")

        # Resolve latest branch head commit if not provided
        if not commit_id and project and branch:
            try:
                refs = orca.store._read_refs()
                commit_id = refs.get("projects", {}).get(project, {}).get("branches", {}).get(branch, {}).get("head", "")
            except Exception:
                commit_id = ""

        # Snapshot recent bus context for this team/branch
        bus_ctx: list[dict[str, Any]] = []
        try:
            all_recent = orca.bus.recent_fast(limit=30)
            bus_ctx = [
                m for m in all_recent
                if (team_id and m.get("team_id") == team_id)
                or (branch and m.get("branch") == branch)
                or m.get("sender") == agent
            ][:10]
        except Exception:
            bus_ctx = []

        tail_lines = [ln.strip() for ln in transcript.splitlines() if ln.strip()][-6:]
        record = {
            "archive_id": arch_id,
            "session_id": session_id,
            "agent": agent,
            "project": project,
            "branch": branch,
            "commit_id": commit_id,
            "team_id": team_id,
            "task_id": smeta.get("task_id", ""),
            "role": smeta.get("role", ""),
            "task": (smeta.get("task") or "")[:240],
            "workspace": smeta.get("workspace", ""),
            "final_state": state,
            "reason": reason,
            "rss_mb": round(float(rss_mb), 1),
            "created_at_ms": int(smeta.get("created_at_ms") or ts_ms),
            "archived_at_ms": ts_ms,
            "time": time.strftime("%H:%M:%S", time.localtime(ts_ms / 1000.0)),
            "archive_path": str(final_dir),
            "transcript_lines": len(transcript.splitlines()),
            "last_line": tail_lines[-1][:96] if tail_lines else f"{reason} @{commit_id[:7]}",
            "bus_messages": len(bus_ctx),
        }

        (tmp_dir / "metadata.json").write_text(json.dumps(record, indent=2, ensure_ascii=False), encoding="utf-8")
        (tmp_dir / "transcript.txt").write_text(transcript, encoding="utf-8")
        (tmp_dir / "bus_context.json").write_text(json.dumps(bus_ctx, indent=2, ensure_ascii=False), encoding="utf-8")
        os.replace(tmp_dir, final_dir)

        # Single-syscall O_APPEND to sessions_history/index.jsonl for sub-ms HUD / coder lookup
        line = (json.dumps(record, ensure_ascii=False) + "\n").encode("utf-8")
        fd = os.open(str(self.index_jsonl), os.O_CREAT | os.O_WRONLY | os.O_APPEND, 0o644)
        try:
            os.write(fd, line)
        finally:
            os.close(fd)

        return record

    def list_history(self, limit: int = 25, project: str = "") -> list[dict[str, Any]]:
        """Sub-ms zero-pyarrow read of archived session history (newest first)."""
        if not self.index_jsonl.exists():
            return []
        rows: list[dict[str, Any]] = []
        try:
            for ln in self.index_jsonl.read_bytes().splitlines()[-200:]:
                if not ln.strip():
                    continue
                try:
                    r = json.loads(ln)
                    if project and r.get("project") != project:
                        continue
                    rows.append(r)
                except Exception:
                    continue
        except OSError:
            return []
        return list(reversed(rows[-limit:]))

    def get_archive(self, archive_or_session: str) -> dict[str, Any] | None:
        """Look up an archived session by archive_id or session_id."""
        for r in self.list_history(limit=200):
            if r.get("archive_id") == archive_or_session or r.get("session_id") == archive_or_session:
                return r
        return None

    def reap_once(
        self,
        orca: OrcaOrchestrator,
        dry_run: bool = False,
        idle_ms: int | None = None,
        done_grace_ms: int | None = None,
        rss_budget_mb: int = DEFAULT_RSS_BUDGET_MB,
        reap_all_idle: bool = False,
        target_free_slots: int = 0,
    ) -> dict[str, Any]:
        """Run one safe GC sweep over managed sessions + stale metadata + phantom budget diagnostics."""
        t0 = time.perf_counter()
        if idle_ms is None:
            idle_ms = int(os.environ.get("ORCA_IDLE_REAP_MINS", "10")) * 60 * 1000
        if done_grace_ms is None:
            done_grace_ms = int(os.environ.get("ORCA_DONE_REAP_SECS", "90")) * 1000
        with self._lock():
            now = _now_ms()
            meta = orca._read_meta()
            live_sessions = orca.list_sessions(include_dirty=False)
            live_by_id = {s["id"]: s for s in live_sessions}
            managed_live = [s for s in live_sessions if s["id"] in meta]

            budget = compute_phantom_budget(managed_live)
            try:
                _atomic_write_bytes(self.phantom_path, json.dumps(budget, indent=2).encode("utf-8"))
            except OSError:
                pass

            reaped: list[dict[str, Any]] = []
            deferred: list[dict[str, Any]] = []
            kept: list[str] = []

            # 1. Reap orphaned metadata entries whose tmux session already vanished (e.g. crash/restart)
            from .tmux_host import forget_live
            for sid, smeta in list(meta.items()):
                if sid not in live_by_id:
                    if dry_run:
                        reaped.append({"session": sid, "reason": "orphaned_dead_tmux", "dry_run": True})
                        continue
                    arch = self.archive_session(
                        orca, sid, smeta, state="stopped", reason="orphaned_dead_tmux", transcript_override=""
                    )
                    from .agentenv import cleanup_session_env
                    cleanup_session_env(orca.home, sid)
                    forget_live(sid)
                    with orca._meta_lock:
                        cur_m = orca._read_meta()
                        cur_m.pop(sid, None)
                        orca._write_meta(cur_m)
                    reaped.append({"session": sid, "reason": "orphaned_dead_tmux", "archive_id": arch["archive_id"], "commit": arch["commit_id"]})

            # 2. Evaluate live managed sessions (NEVER touch unmanaged shells or working/needs_you)
            idle_map = self._read_idle_map()
            idle_dirty = False
            for k in list(idle_map):
                if k not in live_by_id:
                    idle_map.pop(k, None)
                    idle_dirty = True

            total_rss_mb = sum(float(s.get("rss_mb", 0.0)) for s in managed_live)
            pressure_reap = total_rss_mb > rss_budget_mb or budget["pressure"] == "critical" or (
                target_free_slots > 0 and budget["safe_new_slots"] < target_free_slots
            )
            candidates: list[tuple[str, dict[str, Any], str]] = []
            for s in managed_live:
                sid = s["id"]
                st = s["state"]
                smeta = meta.get(sid, {})
                age_ms = max(0, now - int(smeta.get("created_at_ms") or now))
                if st in ("working", "needs_you"):
                    if sid in idle_map:
                        idle_map.pop(sid, None)
                        idle_dirty = True
                    kept.append(sid)
                    continue
                if sid not in idle_map:
                    idle_map[sid] = now
                    idle_dirty = True
                idle_dur_ms = max(0, now - idle_map[sid])

                if st in ("done", "error") and (idle_dur_ms >= done_grace_ms or pressure_reap):
                    candidates.append((sid, s, f"reap_{st}"))
                elif st == "idle" and (reap_all_idle or idle_dur_ms >= idle_ms or pressure_reap):
                    # When under pressure, ensure the session has lived at least 60s before auto-reaping
                    if reap_all_idle or idle_dur_ms >= idle_ms or age_ms >= 60_000:
                        candidates.append((sid, s, "reap_idle_pressure" if pressure_reap else "reap_idle"))
                    else:
                        kept.append(sid)
                else:
                    kept.append(sid)

            if idle_dirty and not dry_run:
                self._write_idle_map(idle_map)

            # Sort done/error first, then highest RSS when reclaiming memory/slots
            candidates.sort(key=lambda item: (0 if item[1].get("state") in ("done", "error") else 1, -float(item[1].get("rss_mb", 0.0))))

            for sid, s, reason in candidates:
                smeta = meta.get(sid, {})
                if dry_run:
                    reaped.append({"session": sid, "reason": reason, "rss_mb": s.get("rss_mb", 0.0), "dry_run": True})
                    continue

                # Auto-checkpoint dirty LayerFS branch BEFORE killing session
                commit_id = ""
                proj = smeta.get("project", "")
                br = smeta.get("branch", "")
                if proj and br:
                    try:
                        cp = orca.store.checkpoint(proj, br, message=f"auto-reaper ({reason})", author=smeta.get("agent", "agent"))
                        commit_id = cp.get("commit", "")
                    except Exception as exc:
                        deferred.append({"session": sid, "reason": f"checkpoint_failed: {exc}"})
                        continue

                arch = self.archive_session(
                    orca, sid, smeta, state=s["state"], reason=reason, rss_mb=float(s.get("rss_mb", 0.0)), commit_id=commit_id
                )
                subprocess.run(["tmux", "kill-session", "-t", sid], capture_output=True)
                from .agentenv import cleanup_session_env
                cleanup_session_env(orca.home, sid)
                forget_live(sid)
                idle_map.pop(sid, None)
                with orca._meta_lock:
                    cur_m = orca._read_meta()
                    cur_m.pop(sid, None)
                    orca._write_meta(cur_m)

                # Notify Arrow Bus so teammates know this branch was safely checkpointed & archived
                try:
                    orca.bus.post(
                        sender="reaper",
                        sender_agent="orca",
                        recipient="all",
                        kind="handoff",
                        body=f"Reaped {sid} ({reason}, {s.get('rss_mb', 0)}MB); archived={arch['archive_id']}, resume from @{commit_id[:7]}",
                        team_id=smeta.get("team_id", ""),
                        project=proj,
                        branch=br,
                        commit_id=commit_id,
                    )
                except Exception:
                    pass
                reaped.append({
                    "session": sid,
                    "reason": reason,
                    "rss_mb": s.get("rss_mb", 0.0),
                    "archive_id": arch["archive_id"],
                    "commit": commit_id,
                })

            if reaped and not dry_run:
                self._write_idle_map(idle_map)

            return {
                "ok": True,
                "dry_run": dry_run,
                "reaped_count": len(reaped),
                "reaped": reaped,
                "deferred": deferred,
                "kept_count": len(kept),
                "phantom_budget": budget,
                "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            }
