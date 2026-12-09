"""Human-friendly, read-only CLI views over the stable Orca JSON APIs."""

from __future__ import annotations

import importlib.util
import os
import shutil
from pathlib import Path
from typing import Any

_COMPACT_THRESHOLD_BYTES = 16 * 1024 * 1024


def format_bytes(value: int | float) -> str:
    size = float(value or 0)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if abs(size) < 1024 or unit == "TiB":
            return f"{size:.0f} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} PiB"


def _clip(value: Any, width: int = 72) -> str:
    text = " ".join(str(value or "").split())
    return text if len(text) <= width else text[: max(1, width - 3)] + "..."


def _next_actions(snapshot: dict[str, Any], project: str, branch: str) -> list[str]:
    actions: list[str] = []
    sessions = snapshot.get("sessions") or []
    waiting = next((s for s in sessions if s.get("state") == "needs_you"), None)
    if waiting:
        actions.append(f"orca-hub allow {waiting['id']}  # resolve the waiting permission prompt")

    board = snapshot.get("board") or {}
    team = board.get("active_team") or {}
    if team.get("status") == "planned":
        actions.append(f"orca-hub start-team {team['team_id']}  # start the reviewed DAG")

    phantom = snapshot.get("phantom") or {}
    if phantom.get("pressure") == "critical":
        actions.append("orca-hub reap  # free Android 15 phantom-process slots safely")

    layerfs = snapshot.get("layerfs") or {}
    if not layerfs.get("project_count"):
        actions.append("orca-hub init <project> <source_dir>  # import your first workspace")
    elif project and branch:
        actions.append("orca-hub diff  # uses LAYERFS_PROJECT and LAYERFS_BRANCH")
        actions.append('orca-hub checkpoint -m "describe this change"')
    elif layerfs.get("projects"):
        name = project or layerfs["projects"][0].get("name", "")
        if name:
            actions.append(f"orca-hub conflict-radar {name}  # preview overlapping branch edits")
            actions.append(f"orca-hub graph --project {name}")

    telemetry = snapshot.get("telemetry") or {}
    if int(telemetry.get("hot_ipc_bytes") or 0) >= _COMPACT_THRESHOLD_BYTES:
        actions.append("orca-hub compact-telemetry  # archive hot WAL segments to Parquet")
    if not actions:
        actions.append("orca-hub doctor  # check dependencies, sessions, and storage")
    return list(dict.fromkeys(actions))[:5]


def render_overview(snapshot: dict[str, Any], project: str = "", branch: str = "") -> str:
    counts = snapshot.get("counts") or {}
    layerfs = snapshot.get("layerfs") or {}
    board = snapshot.get("board") or {}
    team = board.get("active_team") or {}
    telemetry = snapshot.get("telemetry") or {}
    cache = snapshot.get("cache") or {}
    phantom = snapshot.get("phantom") or {}
    sessions = snapshot.get("sessions") or []
    agents = snapshot.get("agents") or []

    context = "/".join(part for part in (project, branch) if part) or "not set"
    installed_cnt = sum(1 for a in agents if a.get("installed"))
    sub_cnt = sum(1 for a in agents if a.get("installed") and a.get("auth"))
    lines = [
        "ORCA // OVERVIEW",
        f"Context   {context}",
        (
            f"Sessions  {counts.get('total', 0)} total | {counts.get('working', 0)} run | "
            f"{counts.get('needs_you', 0)} ask | {counts.get('idle', 0)} idle | "
            f"{counts.get('error', 0)} error"
        ),
        (
            f"Storage   {layerfs.get('project_count', 0)} projects | "
            f"{layerfs.get('branch_count', 0)} branches | {layerfs.get('commit_count', 0)} commits | "
            f"{format_bytes(layerfs.get('stored_bytes', 0))} stored | {layerfs.get('dedup_pct', 0)}% saved"
        ),
        (
            f"Runtime   HUD {snapshot.get('hud_ms', 0)} ms | "
            f"LRU {cache.get('hit_rate_pct', 0)}% ({format_bytes(cache.get('total_resident_bytes', 0))}) | "
            f"procs {phantom.get('visible_procs', 0)}/32 ({phantom.get('pressure', 'ok')}) | "
            f"{sub_cnt}/{installed_cnt} agents ready"
        ),
        (
            f"WAL       telemetry {format_bytes(telemetry.get('hot_ipc_bytes', 0))} hot | "
            f"archives {len(snapshot.get('session_history') or [])} saved"
        ),
    ]

    if team:
        tasks = team.get("tasks") or []
        done = sum(1 for task in tasks if task.get("status") == "done")
        lines.append(
            f"DAG       {team.get('team_id', '-')} | {team.get('status', '-')} | "
            f"{done}/{len(tasks)} done | cursor {board.get('cursor', 0)}"
        )
    else:
        lines.append("DAG       no active team")

    lines.extend(["", "SESSIONS"])
    if not sessions:
        lines.append("  No active terminal sessions. Use `orca-hub dispatch --help` to launch a squad.")
    for session in sessions[:8]:
        state = str(session.get("state", "idle")).upper().replace("NEEDS_YOU", "ASK")
        identity = f"{session.get('project', '-')}/{session.get('branch', '-')}"
        lines.append(
            f"  [{state:<7}] {_clip(session.get('agent'), 12):<12} "
            f"{_clip(identity, 36):<36} {_clip(session.get('last_line'), 56)}"
        )
        if session.get("state") == "needs_you":
            lines.append(f"            approve: orca-hub allow {session.get('id')}")
    if len(sessions) > 8:
        lines.append(f"  ... {len(sessions) - 8} more (`orca-hub list --no-dirty` for JSON)")

    messages = (snapshot.get("bus") or {}).get("recent") or []
    if messages:
        lines.extend(["", "RECENT BUS"])
        for message in messages[:3]:
            lines.append(
                f"  @{message.get('sender', '?')} -> @{message.get('recipient', '?')}: "
                f"{_clip(message.get('body'), 88)}"
            )

    lines.extend(["", "NEXT"])
    lines.extend(f"  {action}" for action in _next_actions(snapshot, project, branch))
    return "\n".join(lines)


def build_doctor_report(orca: Any, project: str = "", branch: str = "") -> dict[str, Any]:
    checks: list[dict[str, str]] = []

    def add(name: str, status: str, detail: str, action: str = "") -> None:
        checks.append({"name": name, "status": status, "detail": detail, "action": action})

    home = Path(orca.home)
    if home.is_dir() and os.access(home, os.R_OK | os.W_OK | os.X_OK):
        add("store_home", "ok", str(home))
    else:
        add("store_home", "error", f"not writable: {home}", "Set ORCA_LAYERFS_HOME to a writable directory")

    tmux_path = shutil.which("tmux")
    add("tmux", "ok" if tmux_path else "error", tmux_path or "not found", "" if tmux_path else "Install tmux")
    for module, required in (("pyarrow", True), ("zstandard", True), ("datafusion", False)):
        available = importlib.util.find_spec(module) is not None
        status = "ok" if available else ("error" if required else "info")
        action = "" if available else (f"Install {module}" if required else "Optional: install datafusion for `orca-hub sql`")
        add(module, status, "available" if available else "not installed", action)

    snapshot: dict[str, Any] = {}
    summary: dict[str, Any] = {}
    try:
        summary = orca.store.summary()
        add(
            "storage",
            "ok",
            f"{summary.get('project_count', 0)} projects, {summary.get('commit_count', 0)} commits, "
            f"{format_bytes(summary.get('stored_bytes', 0))} stored",
        )
    except Exception as exc:
        add("storage", "error", _clip(exc), "Run `orca-hub status` for the storage error")

    try:
        snapshot = orca.hud()
        agents = snapshot.get("agents") or []
        installed = [a for a in agents if a.get("installed")]
        authenticated = [a for a in installed if a.get("auth")]
        add(
            "agents",
            "ok" if authenticated else ("warning" if installed else "error"),
            f"{len(installed)} installed, {len(authenticated)} authenticated (BYOS/BYOK)",
            "" if authenticated else "Run `orca-hub login <agent>` or set an API key",
        )
    except Exception as exc:
        add("sessions", "error", _clip(exc), "Run `orca-hub list --no-dirty` for the session error")

    phantom = snapshot.get("phantom") or {}
    if phantom:
        pressure = str(phantom.get("pressure", "ok"))
        add(
            "phantom_budget",
            "warning" if pressure == "critical" else "ok",
            f"{phantom.get('visible_procs', 0)}/32 procs ({phantom.get('safe_new_slots', 0)} free slots, {pressure})",
            "orca-hub reap" if pressure == "critical" else "",
        )

    sessions = snapshot.get("sessions") or []
    waiting = next((s for s in sessions if s.get("state") == "needs_you"), None)
    failed = next((s for s in sessions if s.get("state") == "error"), None)
    if waiting:
        add("permissions", "warning", f"{waiting.get('id')} is waiting for approval", f"orca-hub allow {waiting.get('id')}")
    if failed:
        add("session_error", "warning", f"{failed.get('id')} reports an error", f"orca-hub send {failed.get('id')} ^C")

    if project and branch:
        branches = next(
            (p.get("branches") or [] for p in summary.get("projects") or [] if p.get("name") == project),
            [],
        )
        if any(b.get("name") == branch for b in branches):
            try:
                diff = orca.store.diff_workspace(project, branch)
                dirty = int(diff.get("dirty") or 0)
                add(
                    "workspace",
                    "warning" if dirty else "ok",
                    f"{project}/{branch}: {dirty} uncommitted files",
                    'orca-hub diff && orca-hub checkpoint -m "describe this change"' if dirty else "",
                )
            except Exception as exc:
                add("workspace", "error", _clip(exc), f"orca-hub diff {project} {branch}")
        elif summary:
            add("workspace", "error", f"branch not found: {project}/{branch}", "Check LAYERFS_PROJECT and LAYERFS_BRANCH")

    hot_telemetry = int((snapshot.get("telemetry") or {}).get("hot_ipc_bytes") or 0)
    if hot_telemetry >= _COMPACT_THRESHOLD_BYTES:
        add("telemetry_wal", "warning", f"{format_bytes(hot_telemetry)} waiting for compaction", "orca-hub compact-telemetry")
    else:
        add("telemetry_wal", "ok", f"{format_bytes(hot_telemetry)} hot")

    bus_dir = home / "bus"
    bus_hot = 0
    for path in (bus_dir / "hot.arrowlog", *(sorted((bus_dir / "shards").glob("*.arrowlog")) if (bus_dir / "shards").is_dir() else [])):
        try:
            bus_hot += path.stat().st_size
        except OSError:
            pass
    if bus_hot >= _COMPACT_THRESHOLD_BYTES:
        add("bus_wal", "warning", f"{format_bytes(bus_hot)} waiting for compaction", "orca-hub bus-compact")
    else:
        add("bus_wal", "ok", f"{format_bytes(bus_hot)} hot")

    status = "error" if any(c["status"] == "error" for c in checks) else "warning" if any(c["status"] == "warning" for c in checks) else "ok"
    actions = list(dict.fromkeys(c["action"] for c in checks if c["action"]))
    return {
        "ok": status != "error",
        "status": status,
        "context": {"project": project, "branch": branch},
        "checks": checks,
        "actions": actions,
    }


def render_doctor(report: dict[str, Any]) -> str:
    labels = {"ok": "OK", "info": "INFO", "warning": "WARN", "error": "FAIL"}
    lines = [f"ORCA // DOCTOR [{str(report.get('status', 'error')).upper()}]"]
    for check in report.get("checks") or []:
        status = check.get("status", "error")
        lines.append(f"  [{labels.get(status, status.upper()):<4}] {check.get('name', '-'):<14} {check.get('detail', '')}")
    actions = report.get("actions") or []
    if actions:
        lines.extend(["", "SUGGESTED ACTIONS"])
        lines.extend(f"  {action}" for action in actions)
    else:
        lines.extend(["", "No action needed."])
    return "\n".join(lines)
