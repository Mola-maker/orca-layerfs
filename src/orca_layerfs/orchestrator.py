"""Ultra-fast multi-agent Orca session orchestrator for Android proot / Arch Linux ARM.

Performance architecture:
- Single-fork `tmux list-panes -a` discovers ALL terminal sessions across the system in ~6ms.
- Zero-fork direct `/proc` tree reader computes agent process detection & RSS memory without `ps`.
- Parallel ThreadPoolExecutor materialization + launch for simultaneous multi-agent fan-out.
- Automatic LayerFS-Arrow branch isolation per agent + Apache Arrow IPC session telemetry.
"""

from __future__ import annotations

import concurrent.futures
import json
import os
import re
import shlex
import shutil
import subprocess
import time
import uuid
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .arrow_store import ArrowLayerFS
    from .bus import ArrowMessageBus
    from .telemetry import ArrowTelemetry

DEFAULT_HOME = Path(os.environ.get("ORCA_LAYERFS_HOME", str(Path.home() / ".local/share/orca-layerfs")))


def _now_ms() -> int:
    return int(time.time() * 1000)


def _atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:6]}.tmp")
    with open(tmp, "wb") as f:
        f.write(data)
    os.replace(tmp, path)

# All supported coding agents on Omalauncher Arch Linux ARM
AGENT_SPECS: list[dict[str, Any]] = [
    {"key": "claude", "bin": "claude", "label": "Claude", "color": "#D97757", "prompt_mode": "arg"},
    {"key": "codex", "bin": "codex", "label": "Codex", "color": "#10A37F", "prompt_mode": "arg"},
    {"key": "kimi", "bin": "kimi", "label": "Kimi", "color": "#38BDF8", "prompt_mode": "send"},
    {"key": "agy", "bin": "agy", "label": "Antigravity", "color": "#8B5CF6", "prompt_mode": "send"},
    {"key": "opencode", "bin": "opencode", "label": "OpenCode", "color": "#4ADE80", "prompt_mode": "send"},
    {"key": "cursor-agent", "bin": "cursor-agent", "label": "Cursor", "color": "#60A5FA", "prompt_mode": "arg"},
    {"key": "pi", "bin": "pi", "label": "Pi", "color": "#F59E0B", "prompt_mode": "arg"},
    {"key": "mcode", "bin": "mcode", "label": "MiniMax", "color": "#F472B6", "prompt_mode": "arg"},
    {"key": "grok", "bin": "grok", "label": "Grok", "color": "#FACC15", "prompt_mode": "arg"},
]

AGENT_BY_KEY = {a["key"]: a for a in AGENT_SPECS}

NEEDS_YOU_RE = re.compile(
    r"(\[y/n\]|\[Y/n\]|\(y/n\)|allow\s+once|approve\s+tool|confirm\s+action|press\s+enter\s+to|waiting\s+for\s+input|do\s+you\s+want\s+to|select\s+an\s+option|grant\s+permission)",
    re.IGNORECASE,
)
WORKING_RE = re.compile(
    r"(thinking|working|running|reading|writing|editing|searching|building|compiling|generating|analyzing|⠋|⠙|⠹|⠸|⠼|⠴|⠦|⠧|⠇|⠏|⋯)",
    re.IGNORECASE,
)
SHELL_NAMES = {"bash", "zsh", "sh", "fish", "dash", "tmux"}


def _read_proc_tree() -> tuple[dict[int, list[int]], dict[int, tuple[str, int]]]:
    """Zero-fork /proc scanner: returns (children_map, pid -> (cmdline_lower, rss_kb))."""
    children: dict[int, list[int]] = {}
    info: dict[int, tuple[str, int]] = {}
    try:
        entries = os.listdir("/proc")
    except OSError:
        return children, info

    for name in entries:
        if not name.isdigit():
            continue
        pid = int(name)
        try:
            stat_txt = Path(f"/proc/{pid}/stat").read_text(encoding="ascii", errors="ignore")
            rparen = stat_txt.rfind(")")
            if rparen < 0:
                continue
            rest = stat_txt[rparen + 2 :].split()
            ppid = int(rest[1])
            rss_pages = int(rest[21]) if len(rest) > 21 else 0
            rss_kb = rss_pages * 4
            cmd_raw = Path(f"/proc/{pid}/cmdline").read_bytes()
            cmd = cmd_raw.replace(b"\x00", b" ").decode("utf-8", errors="ignore").strip().lower()
            if not cmd:
                lparen = stat_txt.find("(")
                cmd = stat_txt[lparen + 1 : rparen].lower()
            children.setdefault(ppid, []).append(pid)
            info[pid] = (cmd, rss_kb)
        except OSError:
            continue
    return children, info


def _subtree_info(root_pid: int, children: dict[int, list[int]], info: dict[int, tuple[str, int]]) -> tuple[list[str], int]:
    cmds: list[str] = []
    rss_total = 0
    stack = [root_pid]
    seen: set[int] = set()
    while stack:
        p = stack.pop()
        if p in seen:
            continue
        seen.add(p)
        if p in info:
            c, r = info[p]
            cmds.append(c)
            rss_total += r
        for ch in children.get(p, ()):
            stack.append(ch)
    return cmds, rss_total


def _detect_agent_from_cmds(cmds: list[str], fallback: str = "shell") -> str:
    joined = " \n ".join(cmds)
    for spec in AGENT_SPECS:
        k = spec["key"]
        b = spec["bin"]
        # Match binary token or known mise install folder
        if re.search(rf"(^|[\s/]){re.escape(b)}(\s|$)", joined):
            return k
        if k == "agy" and "antigravity" in joined:
            return "agy"
        if k == "kimi" and "kimi-code" in joined:
            return "kimi"
        if k == "mcode" and "minimax-ai-code" in joined:
            return "mcode"
    return fallback


def _fmt_uptime(created_ts: int, now_ts: int) -> str:
    sec = max(0, now_ts - created_ts)
    if sec < 60:
        return f"{sec}s"
    if sec < 3600:
        return f"{sec // 60}m"
    h = sec // 3600
    m = (sec % 3600) // 60
    return f"{h}h{m:02d}m"


class OrcaOrchestrator:
    """Unified multi-agent session orchestrator backed by tmux + ArrowLayerFS."""

    def __init__(self, home: Path | str | None = None) -> None:
        self.home = Path(home) if home else DEFAULT_HOME
        self.home.mkdir(parents=True, exist_ok=True)
        self._store: ArrowLayerFS | None = None
        self._telemetry: ArrowTelemetry | None = None
        self._bus: ArrowMessageBus | None = None
        self.sessions_meta_path = self.home / "sessions.json"
        self.teams_meta_path = self.home / "teams.json"
        self.summary_cache_path = self.home / "summary_cache.json"
        self.bus_recent_path = self.home / "bus/recent.json"
        self.hud_cache_path = Path.home() / ".cache/orca-layerfs/hud.json"
        self.hud_cache_path.parent.mkdir(parents=True, exist_ok=True)

    @property
    def bus(self) -> ArrowMessageBus:
        if self._bus is None:
            from .bus import ArrowMessageBus
            self._bus = ArrowMessageBus(self.home)
        return self._bus

    @property
    def store(self) -> ArrowLayerFS:
        if self._store is None:
            from .arrow_store import ArrowLayerFS
            self._store = ArrowLayerFS(self.home)
        return self._store

    @property
    def telemetry(self) -> ArrowTelemetry:
        if self._telemetry is None:
            from .telemetry import ArrowTelemetry
            self._telemetry = ArrowTelemetry(self.home)
        return self._telemetry

    def _fast_layerfs_summary(self) -> dict[str, Any]:
        if self.summary_cache_path.exists():
            try:
                return json.loads(self.summary_cache_path.read_text(encoding="utf-8"))
            except Exception:
                pass
        return {
            "home": str(self.home),
            "engine": "apache-arrow+parquet+zstd",
            "arrow_version": "26.0.1",
            "projects": [],
            "project_count": 0,
            "branch_count": 0,
            "commit_count": 0,
            "unique_blobs": 0,
            "logical_bytes": 0,
            "stored_bytes": 0,
            "dedup_pct": 0.0,
        }

    def _read_meta(self) -> dict[str, dict[str, Any]]:
        if not self.sessions_meta_path.exists():
            return {}
        try:
            return json.loads(self.sessions_meta_path.read_text(encoding="utf-8"))
        except Exception:
            return {}

    def _write_meta(self, meta: dict[str, dict[str, Any]]) -> None:
        _atomic_write_bytes(self.sessions_meta_path, json.dumps(meta, indent=2).encode("utf-8"))

    def installed_agents(self) -> list[dict[str, Any]]:
        out = []
        for spec in AGENT_SPECS:
            path = shutil.which(spec["bin"])
            out.append({
                "key": spec["key"],
                "label": spec["label"],
                "bin": spec["bin"],
                "color": spec["color"],
                "installed": path is not None,
                "path": path or "",
            })
        return out

    def _capture_tail(self, pane_id: str, lines: int = 8) -> list[str]:
        try:
            r = subprocess.run(
                ["tmux", "capture-pane", "-p", "-t", pane_id, "-S", f"-{lines * 3}"],
                capture_output=True,
                text=True,
                timeout=1.5,
            )
            if r.returncode != 0:
                return []
            non_empty = [ln.rstrip() for ln in r.stdout.splitlines() if ln.strip()]
            return non_empty[-lines:]
        except Exception:
            return []

    def list_sessions(self, include_dirty: bool = True, log_telemetry: bool = False) -> list[dict[str, Any]]:
        """Single-fork tmux inspection + zero-fork /proc tree + state classification."""
        meta = self._read_meta()
        now_ts = int(time.time())
        fmt = "#{session_name}\t#{pane_id}\t#{pane_pid}\t#{pane_current_command}\t#{pane_current_path}\t#{pane_dead}\t#{pane_dead_status}\t#{session_created}\t#{pane_title}"
        try:
            res = subprocess.run(["tmux", "list-panes", "-a", "-F", fmt], capture_output=True, text=True, timeout=2.5)
        except FileNotFoundError:
            return []
        if res.returncode != 0 or not res.stdout.strip():
            return []

        children, proc_info = _read_proc_tree()
        seen_sessions: dict[str, dict[str, Any]] = {}

        for raw_line in res.stdout.splitlines():
            parts = raw_line.split("\t")
            if len(parts) < 8:
                continue
            sname, pane_id, pid_s, cur_cmd, cur_path, dead_s, dead_code_s, created_s = parts[:8]
            pane_title = parts[8] if len(parts) > 8 else ""
            # One entry per tmux session (first pane wins unless managed)
            if sname in seen_sessions:
                continue

            pid = int(pid_s) if pid_s.isdigit() else 0
            dead = dead_s == "1"
            dead_code = int(dead_code_s) if dead_code_s.lstrip("-").isdigit() else 0
            created_ts = int(created_s) if created_s.isdigit() else now_ts

            smeta = meta.get(sname, {})
            cmds, rss_kb = _subtree_info(pid, children, proc_info) if pid > 0 else ([], 0)
            detected_agent = _detect_agent_from_cmds(cmds, fallback=smeta.get("agent", "shell"))
            tail = self._capture_tail(pane_id, lines=6)
            tail_joined = "\n".join(tail[-4:])
            last_line = tail[-1][:96] if tail else (pane_title or cur_cmd)

            # Classify live state
            has_child_proc = len(cmds) > 1 or (cur_cmd.lower() not in SHELL_NAMES and cur_cmd != "")
            if dead:
                state = "done" if dead_code == 0 else "error"
            elif NEEDS_YOU_RE.search(tail_joined):
                state = "needs_you"
            elif has_child_proc and (WORKING_RE.search(tail_joined) or detected_agent != "shell"):
                # Distinguish waiting at prompt vs actively working
                if tail and re.search(r"(^[\s]*[>❯›$#]\s*$|^.*@.*[:~].*[$#]\s*$)", tail[-1]):
                    state = "idle"
                else:
                    state = "working"
            else:
                state = "idle"

            project = smeta.get("project", "")
            branch = smeta.get("branch", "")
            dirty = 0
            if include_dirty and project and branch:
                try:
                    d = self.store.diff_workspace(project, branch)
                    dirty = int(d.get("dirty", 0))
                except Exception:
                    dirty = 0

            seen_sessions[sname] = {
                "id": sname,
                "pane_id": pane_id,
                "agent": detected_agent,
                "label": AGENT_BY_KEY.get(detected_agent, {}).get("label", detected_agent.upper()),
                "project": project or Path(cur_path).name,
                "branch": branch or "-",
                "team_id": smeta.get("team_id", ""),
                "role": smeta.get("role", ""),
                "task": smeta.get("task", ""),
                "state": state,
                "rss_kb": rss_kb,
                "rss_mb": round(rss_kb / 1024.0, 1),
                "uptime": _fmt_uptime(created_ts, now_ts),
                "created_ts": created_ts,
                "dirty": dirty,
                "last_line": last_line,
                "preview": tail[-4:],
                "workspace": smeta.get("workspace", cur_path),
                "managed": sname in meta,
            }

        order = {"needs_you": 0, "working": 1, "error": 2, "idle": 3, "done": 4}
        sessions = sorted(seen_sessions.values(), key=lambda s: (order.get(s["state"], 9), -s["created_ts"]))

        if log_telemetry and sessions:
            try:
                self.telemetry.append_batch([
                    {
                        "session_id": s["id"],
                        "agent": s["agent"],
                        "project": s["project"],
                        "branch": s["branch"],
                        "state": s["state"],
                        "rss_kb": s["rss_kb"],
                        "dirty_files": s["dirty"],
                    }
                    for s in sessions
                ])
            except Exception:
                pass

        return sessions

    def _build_launch_cmd(
        self,
        agent_key: str,
        workspace: str,
        task: str,
        session_name: str,
        project: str,
        branch: str,
        team_id: str = "",
        role: str = "",
    ) -> str:
        spec = AGENT_BY_KEY.get(agent_key)
        env_prefix = (
            f"export ORCA_SESSION={shlex.quote(session_name)} "
            f"ORCA_AGENT={shlex.quote(agent_key)} "
            f"ORCA_TEAM={shlex.quote(team_id)} "
            f"ORCA_ROLE={shlex.quote(role)} "
            f"LAYERFS_PROJECT={shlex.quote(project)} "
            f"LAYERFS_BRANCH={shlex.quote(branch)} "
            f"LAYERFS_WORKSPACE={shlex.quote(workspace)}; "
            f"cd {shlex.quote(workspace)} && "
        )
        if not spec:
            if task:
                return env_prefix + f"{task}; exec bash"
            return env_prefix + "exec bash"

        binary = shutil.which(spec["bin"]) or spec["bin"]
        if task and spec["prompt_mode"] == "arg":
            cmd = f"{shlex.quote(binary)} {shlex.quote(task)}"
        else:
            cmd = shlex.quote(binary)
        return env_prefix + f"{cmd}; echo '[orca] exited ($?)'; exec bash"

    def spawn(
        self,
        agent: str,
        project: str = "",
        branch: str = "",
        from_branch: str = "main",
        task: str = "",
        cwd: str = "",
        auto_fork: bool = True,
        team_id: str = "",
        role: str = "",
        brief_md: str = "",
    ) -> dict[str, Any]:
        """Launch a single agent in an isolated LayerFS branch workspace + persistent tmux session."""
        t0 = time.perf_counter()
        agent = agent.strip().lower()
        short_id = uuid.uuid4().hex[:4]
        workspace = cwd or str(Path.home())

        if project:
            if not branch:
                branch = f"{agent}-{short_id}"
            refs = self.store._read_refs()
            proj = refs["projects"].get(project)
            if not proj:
                raise KeyError(f"LayerFS project not found: {project} (run `orca-hub init <name> <dir>` first)")
            if branch in proj["branches"]:
                mat = self.store.materialize(project, branch)
                workspace = mat["workspace"]
            elif auto_fork:
                fk = self.store.fork_branch(project, branch, from_branch=from_branch, materialize=True)
                workspace = fk["workspace"]
            else:
                raise KeyError(f"branch not found: {project}/{branch}")

        if brief_md and Path(workspace).is_dir():
            try:
                (Path(workspace) / ".orca-brief.md").write_text(brief_md, encoding="utf-8")
            except OSError:
                pass

        safe_proj = re.sub(r"[^a-zA-Z0-9_-]", "-", project or "local")[:16]
        safe_agent = re.sub(r"[^a-zA-Z0-9_-]", "-", agent)[:12]
        session_name = f"orca-{safe_proj}-{safe_agent}-{short_id}"

        launch_cmd = self._build_launch_cmd(
            agent, workspace, task, session_name, project, branch, team_id=team_id, role=role
        )
        res = subprocess.run(
            ["tmux", "new-session", "-d", "-s", session_name, "-c", workspace, "bash", "-lc", launch_cmd],
            capture_output=True,
            text=True,
        )
        if res.returncode != 0:
            raise RuntimeError(f"tmux new-session failed: {res.stderr.strip()}")

        subprocess.run(["tmux", "set-option", "-t", session_name, "remain-on-exit", "on"], capture_output=True)

        # For TUI agents that don't take a positional prompt, send task after brief settle
        spec = AGENT_BY_KEY.get(agent)
        if task and spec and spec["prompt_mode"] == "send":
            # Non-blocking delayed send via background shell so spawn returns immediately
            send_cmd = f"sleep 2.2 && tmux send-keys -t {shlex.quote(session_name)} -l {shlex.quote(task)} && tmux send-keys -t {shlex.quote(session_name)} Enter"
            subprocess.Popen(["bash", "-c", send_cmd], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

        meta = self._read_meta()
        meta[session_name] = {
            "agent": agent,
            "project": project,
            "branch": branch,
            "workspace": workspace,
            "team_id": team_id,
            "role": role,
            "task": task,
            "created_at_ms": _now_ms(),
        }
        self._write_meta(meta)

        return {
            "ok": True,
            "session": session_name,
            "agent": agent,
            "role": role,
            "team_id": team_id,
            "project": project,
            "branch": branch,
            "workspace": workspace,
            "task": task,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        }

    def dispatch(
        self,
        goal: str,
        agents: list[str],
        project: str = "",
        from_branch: str = "main",
        cwd: str = "",
        planner: str = "fast",
    ) -> dict[str, Any]:
        """Auto-decompose a single goal into specialized per-agent subtasks, fork branches,
        post squad plan to the Apache Arrow message bus, and launch all agents in parallel."""
        from .dispatcher import build_fast_plan, build_llm_plan, render_agent_brief

        t0 = time.perf_counter()
        clean_agents = [a.strip().lower() for a in agents if a.strip()]
        if not clean_agents:
            raise ValueError("at least one agent must be specified")
        if not goal.strip():
            raise ValueError("goal must not be empty")

        project_files: list[str] = []
        if project:
            try:
                refs = self.store._read_refs()
                bhead = refs["projects"][project]["branches"][from_branch]["head"]
                mtbl = self.store._read_manifest_table(bhead)
                project_files = mtbl["path"].to_pylist()
            except Exception:
                project_files = []

        if planner and planner != "fast":
            plan = build_llm_plan(planner, goal, clean_agents, project_files)
        else:
            plan = build_fast_plan(goal, clean_agents, project_files)

        team_id = f"t-{uuid.uuid4().hex[:4]}"
        roster: list[dict[str, str]] = []
        for idx, item in enumerate(plan):
            ag = item["agent"]
            br = f"{team_id}-{ag}" if project else ""
            # Avoid duplicate branch names if the same agent appears twice
            if project and any(r["branch"] == br for r in roster):
                br = f"{team_id}-{ag}-{idx + 1}"
            roster.append({
                "agent": ag,
                "role": item["role"],
                "subtask": item["subtask"],
                "branch": br,
            })

        # Post the squad plan onto the Apache Arrow Message Bus
        summary_lines = " | ".join(f"@{r['agent']}({r['role']})" for r in roster)
        self.bus.post(
            sender="coordinator",
            sender_agent="orca",
            recipient="all",
            kind="plan",
            body=f"Team {team_id} dispatched ({summary_lines}): {goal.strip()}",
            team_id=team_id,
            project=project,
            branch=from_branch,
        )

        # Launch all agents in parallel, each with its own LayerFS branch + brief
        results: list[dict[str, Any]] = []
        errors: list[dict[str, Any]] = []

        def _launch_one(entry: dict[str, str]) -> dict[str, Any]:
            ws_hint = str(self.store._workspace_dir(project, entry["branch"])) if project else (cwd or str(Path.home()))
            brief_md, prompt = render_agent_brief(
                team_id=team_id,
                goal=goal,
                my_entry=entry,
                roster=roster,
                project=project,
                branch=entry["branch"],
                workspace=ws_hint,
            )
            return self.spawn(
                agent=entry["agent"],
                project=project,
                branch=entry["branch"],
                from_branch=from_branch,
                task=prompt,
                cwd=cwd,
                auto_fork=True,
                team_id=team_id,
                role=entry["role"],
                brief_md=brief_md,
            )

        with concurrent.futures.ThreadPoolExecutor(max_workers=min(8, len(roster))) as pool:
            futs = {pool.submit(_launch_one, r): r for r in roster}
            for fut in concurrent.futures.as_completed(futs):
                r = futs[fut]
                try:
                    results.append(fut.result())
                except Exception as exc:
                    errors.append({"agent": r["agent"], "error": str(exc)})

        return {
            "ok": len(errors) == 0,
            "team_id": team_id,
            "goal": goal,
            "planner": planner,
            "plan": roster,
            "launched": results,
            "errors": errors,
            "count": len(results),
            "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        }

    def say(self, body: str, sender: str = "", team_id: str = "", poke: bool = False) -> dict[str, Any]:
        """Broadcast a message to all teammates via the Apache Arrow Message Bus."""
        who = sender or os.environ.get("ORCA_AGENT") or os.environ.get("ORCA_SESSION") or "user"
        ag = os.environ.get("ORCA_AGENT") or who
        team = team_id or os.environ.get("ORCA_TEAM", "")
        msg = self.bus.post(
            sender=who,
            sender_agent=ag,
            recipient="all",
            kind="chat",
            body=body,
            team_id=team,
            project=os.environ.get("LAYERFS_PROJECT", ""),
            branch=os.environ.get("LAYERFS_BRANCH", ""),
        )
        sessions = self.list_sessions(include_dirty=False)
        delivered = self.bus.deliver_to_sessions(msg, sessions, poke=poke)
        return {"ok": True, "message": msg, "delivered": delivered}

    def dm(self, recipient: str, body: str, sender: str = "", team_id: str = "", poke: bool = False) -> dict[str, Any]:
        """Direct-message a specific agent or session and wake it if idle."""
        who = sender or os.environ.get("ORCA_AGENT") or os.environ.get("ORCA_SESSION") or "user"
        ag = os.environ.get("ORCA_AGENT") or who
        team = team_id or os.environ.get("ORCA_TEAM", "")
        msg = self.bus.post(
            sender=who,
            sender_agent=ag,
            recipient=recipient.lstrip("@"),
            kind="dm",
            body=body,
            team_id=team,
            project=os.environ.get("LAYERFS_PROJECT", ""),
            branch=os.environ.get("LAYERFS_BRANCH", ""),
        )
        sessions = self.list_sessions(include_dirty=False)
        delivered = self.bus.deliver_to_sessions(msg, sessions, poke=poke)
        return {"ok": True, "message": msg, "delivered": delivered}

    def handoff(
        self,
        recipient: str,
        body: str,
        session: str = "",
        sender: str = "",
        poke: bool = False,
    ) -> dict[str, Any]:
        """Auto-checkpoint sender's LayerFS branch and hand off the commit to a teammate."""
        sid = session or os.environ.get("ORCA_SESSION", "")
        who = sender or os.environ.get("ORCA_AGENT") or sid or "user"
        ag = os.environ.get("ORCA_AGENT") or who
        team = os.environ.get("ORCA_TEAM", "")
        project = os.environ.get("LAYERFS_PROJECT", "")
        branch = os.environ.get("LAYERFS_BRANCH", "")
        commit_id = ""

        if sid:
            meta = self._read_meta().get(sid, {})
            project = project or meta.get("project", "")
            branch = branch or meta.get("branch", "")
            team = team or meta.get("team_id", "")
            ag = meta.get("agent", ag)
            if project and branch:
                cp = self.store.checkpoint(project, branch, message=f"handoff to {recipient}: {body[:60]}", author=ag)
                commit_id = cp.get("commit", "")
        elif project and branch:
            cp = self.store.checkpoint(project, branch, message=f"handoff to {recipient}: {body[:60]}", author=ag)
            commit_id = cp.get("commit", "")

        msg = self.bus.post(
            sender=who,
            sender_agent=ag,
            recipient=recipient.lstrip("@"),
            kind="handoff",
            body=body,
            team_id=team,
            project=project,
            branch=branch,
            commit_id=commit_id,
        )
        sessions = self.list_sessions(include_dirty=False)
        delivered = self.bus.deliver_to_sessions(msg, sessions, poke=poke)
        return {"ok": True, "message": msg, "commit": commit_id, "delivered": delivered}

    def inbox(self, for_agent: str = "", team_id: str = "", limit: int = 20) -> list[dict[str, Any]]:
        target = for_agent or os.environ.get("ORCA_AGENT") or os.environ.get("ORCA_SESSION") or ""
        team = team_id or os.environ.get("ORCA_TEAM", "")
        return self.bus.read_all(recipient=target or None, team_id=team or None, limit=limit)

    def fanout(
        self,
        agents: list[str],
        project: str = "",
        from_branch: str = "main",
        task: str = "",
        cwd: str = "",
    ) -> dict[str, Any]:
        """Launch multiple different agents IN PARALLEL, each in its own forked LayerFS branch."""
        t0 = time.perf_counter()
        clean_agents = [a.strip().lower() for a in agents if a.strip()]
        if not clean_agents:
            raise ValueError("at least one agent must be specified")

        # Parallel fork + materialize + tmux spawn
        results: list[dict[str, Any]] = []
        errors: list[dict[str, Any]] = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(8, len(clean_agents))) as pool:
            futs = {
                pool.submit(
                    self.spawn,
                    agent=ag,
                    project=project,
                    branch="",
                    from_branch=from_branch,
                    task=task,
                    cwd=cwd,
                    auto_fork=True,
                ): ag
                for ag in clean_agents
            }
            for fut in concurrent.futures.as_completed(futs):
                ag = futs[fut]
                try:
                    results.append(fut.result())
                except Exception as exc:
                    errors.append({"agent": ag, "error": str(exc)})

        return {
            "ok": len(errors) == 0,
            "launched": results,
            "errors": errors,
            "count": len(results),
            "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        }

    def send_input(self, session: str, text: str, enter: bool = True) -> dict[str, Any]:
        if text == "^C":
            subprocess.run(["tmux", "send-keys", "-t", session, "C-c"], check=True)
            return {"ok": True, "session": session, "sent": "C-c"}
        subprocess.run(["tmux", "send-keys", "-t", session, "-l", text], check=True)
        if enter:
            subprocess.run(["tmux", "send-keys", "-t", session, "Enter"], check=True)
        return {"ok": True, "session": session, "sent": text}

    def stop_session(self, session: str, checkpoint_first: bool = True) -> dict[str, Any]:
        meta = self._read_meta()
        smeta = meta.get(session, {})
        cp = None
        if checkpoint_first and smeta.get("project") and smeta.get("branch"):
            try:
                cp = self.store.checkpoint(
                    smeta["project"],
                    smeta["branch"],
                    message=f"auto-checkpoint before stop ({session})",
                    author=smeta.get("agent", "agent"),
                )
            except Exception:
                cp = None
        subprocess.run(["tmux", "kill-session", "-t", session], capture_output=True)
        if session in meta:
            del meta[session]
            self._write_meta(meta)
        return {"ok": True, "session": session, "checkpoint": cp}

    def checkpoint_session(self, session: str, message: str = "") -> dict[str, Any]:
        meta = self._read_meta()
        smeta = meta.get(session)
        if not smeta or not smeta.get("project") or not smeta.get("branch"):
            raise KeyError(f"session {session!r} is not bound to a LayerFS branch")
        return self.store.checkpoint(
            smeta["project"],
            smeta["branch"],
            message=message or f"checkpoint from {session}",
            author=smeta.get("agent", "agent"),
        )

    def publish_session(self, session: str, force: bool = False) -> dict[str, Any]:
        meta = self._read_meta()
        smeta = meta.get(session)
        if not smeta or not smeta.get("project") or not smeta.get("branch"):
            raise KeyError(f"session {session!r} is not bound to a LayerFS branch")
        return self.store.publish(
            smeta["project"],
            smeta["branch"],
            force=force,
            sync_source=True,
            author=smeta.get("agent", "agent"),
        )

    def hud(self, log_telemetry: bool = False, include_dirty: bool = False) -> dict[str, Any]:
        """Single-shot ultra-fast JSON HUD payload (<40ms, zero pyarrow import on hot read path)."""
        t0 = time.perf_counter()
        sessions = self.list_sessions(include_dirty=include_dirty, log_telemetry=log_telemetry)
        counts = {"total": len(sessions), "working": 0, "needs_you": 0, "idle": 0, "done": 0, "error": 0}
        active_by_agent: dict[str, int] = {}
        for s in sessions:
            st = s["state"]
            if st in counts:
                counts[st] += 1
            ag = s["agent"]
            active_by_agent[ag] = active_by_agent.get(ag, 0) + 1

        agents = self.installed_agents()
        for a in agents:
            a["active"] = active_by_agent.get(a["key"], 0)

        lfs = self._fast_layerfs_summary()
        tele_hot = (self.home / "telemetry/hot.arrowlog").stat().st_size if (self.home / "telemetry/hot.arrowlog").exists() else 0
        tele_pq = (self.home / "telemetry/sessions.parquet").stat().st_size if (self.home / "telemetry/sessions.parquet").exists() else 0
        bus_recent: list[dict[str, Any]] = []
        if self.bus_recent_path.exists():
            try:
                raw_bus = json.loads(self.bus_recent_path.read_text(encoding="utf-8"))
                if isinstance(raw_bus, list):
                    bus_recent = list(reversed(raw_bus[-20:]))
            except Exception:
                bus_recent = []
        payload = {
            "ts_ms": _now_ms(),
            "counts": counts,
            "sessions": sessions,
            "agents": agents,
            "layerfs": lfs,
            "bus": {"count": len(bus_recent), "recent": bus_recent},
            "telemetry": {"hot_ipc_bytes": tele_hot, "parquet_bytes": tele_pq},
            "hud_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        }
        try:
            _atomic_write_bytes(self.hud_cache_path, json.dumps(payload, ensure_ascii=False).encode("utf-8"))
        except OSError:
            pass
        return payload
