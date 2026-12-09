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
import threading
import time
import uuid
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .arrow_store import ArrowLayerFS
    from .board import ArrowTaskBoard
    from .bus import ArrowMessageBus
    from .memory import SharedMemory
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
    {"key": "agy", "bin": "agy", "label": "Antigravity", "color": "#8B5CF6", "prompt_mode": "flag_i"},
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
        self._board: ArrowTaskBoard | None = None
        self._memory: SharedMemory | None = None
        self._reaper: Any = None
        self.sessions_meta_path = self.home / "sessions.json"
        self.teams_meta_path = self.home / "teams.json"
        self.summary_cache_path = self.home / "summary_cache.json"
        self.cache_metrics_path = self.home / "cache/metrics.json"
        self.cache_events_path = self.home / "cache/events.jsonl"
        self.bus_recent_path = self.home / "bus/recent.json"
        self.bus_recent_jsonl_path = self.home / "bus/recent.jsonl"
        self.board_state_path = self.home / "board/state.json"
        self.hud_cache_path = Path.home() / ".cache/orca-layerfs/hud.json"
        self.hud_cache_path.parent.mkdir(parents=True, exist_ok=True)
        self._meta_lock = threading.RLock()

    @property
    def bus(self) -> ArrowMessageBus:
        if self._bus is None:
            from .bus import ArrowMessageBus
            self._bus = ArrowMessageBus(self.home)
        return self._bus

    @property
    def board(self) -> ArrowTaskBoard:
        if self._board is None:
            from .board import ArrowTaskBoard
            self._board = ArrowTaskBoard(self.home)
        return self._board

    @property
    def memory(self) -> SharedMemory:
        if self._memory is None:
            from .memory import SharedMemory
            self._memory = SharedMemory(self.home)
        return self._memory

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

    @property
    def reaper(self):
        if self._reaper is None:
            from .reaper import AgentReaper
            self._reaper = AgentReaper(self.home)
        return self._reaper

    @property
    def supervisor(self):
        if not hasattr(self, "_supervisor") or self._supervisor is None:
            from .supervisor import SwarmSupervisor
            self._supervisor = SwarmSupervisor(self)
        return self._supervisor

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
        from .agentenv import inspect_agent_auth

        out = []
        for spec in AGENT_SPECS:
            path = shutil.which(spec["bin"])
            auth_info = inspect_agent_auth(spec["key"]) if path is not None else {
                "authenticated": False,
                "auth_kind": "none",
                "source": "",
                "login_cmd": f"{spec['bin']} login",
            }
            ready = bool(path is not None and auth_info["authenticated"])
            out.append({
                "key": spec["key"],
                "label": spec["label"],
                "bin": spec["bin"],
                "color": spec["color"],
                "installed": path is not None,
                "auth": bool(auth_info["authenticated"]),
                "auth_kind": auth_info["auth_kind"],
                "auth_source": auth_info["source"],
                "login_cmd": auth_info["login_cmd"],
                "ready": ready,
                "path": path or "",
            })
        return out

    def subscribed_agents(self) -> list[str]:
        """Return installed agents with active BYOS subscription or BYOK API key."""
        pref_order = ["pi", "kimi", "grok", "mcode", "agy", "claude", "codex", "opencode", "cursor-agent"]
        ready_set = {a["key"] for a in self.installed_agents() if a["ready"]}
        ordered = [k for k in pref_order if k in ready_set]
        for k in ready_set:
            if k not in ordered:
                ordered.append(k)
        return ordered

    def preflight_agent(self, agent: str, allow_unauth: bool = False) -> dict[str, Any] | None:
        """Orca BYOS readiness gate: reject unsubscribed/missing agents with clear login & fallback guidance."""
        ag = agent.strip().lower()
        if ag in ("shell", "bash", "sh", ""):
            return None
        info = next((a for a in self.installed_agents() if a["key"] == ag), None)
        if not info:
            return None
        alts = self.subscribed_agents()
        if not info["installed"]:
            return {
                "ok": False,
                "failed_stage": "cli_not_installed",
                "agent": ag,
                "error": f"Agent CLI '{info['bin']}' is not installed on PATH.",
                "subscribed_alternatives": alts,
            }
        if not info["auth"] and not allow_unauth:
            return {
                "ok": False,
                "failed_stage": "subscription_required",
                "agent": ag,
                "auth_kind": info["auth_kind"],
                "login_cmd": info["login_cmd"],
                "error": f"Agent '{ag}' has no active subscription or API key. Run `{info['login_cmd']}` or pick a subscribed agent.",
                "subscribed_alternatives": alts,
            }
        return None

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
            tail = self._capture_tail(pane_id, lines=12)
            tail_joined = "\n".join(tail[-4:])
            last_line = tail[-1][:96] if tail else (pane_title or cur_cmd)

            # Magpie-inspired bottom-of-screen Dialog & per-agent state analysis
            from .tuidrive import analyze_screen, auto_answer_safe_trust

            has_child_proc = len(cmds) > 1 or (cur_cmd.lower() not in SHELL_NAMES and cur_cmd != "")
            analysis = analyze_screen(
                agent=detected_agent,
                tail_lines=tail,
                has_child_proc=has_child_proc,
                dead=dead,
                dead_code=dead_code,
                fallback_title=pane_title or cur_cmd,
            )
            # Tiered auto-responder: auto-accept SAFE workspace trust dialogs inside
            # Orca-managed isolated LayerFS workspaces; NEVER auto-accept permission dialogs!
            if analysis.dialog_kind == "safe_trust" and sname in meta:
                auto_answer_safe_trust(sname)
                analysis.state = "working"
                analysis.dialog_kind = ""

            state = analysis.state
            last_line = analysis.last_line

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
                "task_id": smeta.get("task_id", ""),
                "role": smeta.get("role", ""),
                "task": smeta.get("task", ""),
                "state": state,
                "dialog_kind": analysis.dialog_kind,
                "dialog_prompt": analysis.dialog_prompt,
                "rss_kb": rss_kb,
                "rss_mb": round(rss_kb / 1024.0, 1),
                "uptime": _fmt_uptime(created_ts, now_ts),
                "created_ts": created_ts,
                "dirty": dirty,
                "last_line": last_line,
                "preview": tail[-10:],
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
        env_info: dict[str, Any],
        resume_cmd: str = "",
        lean: bool = False,
    ) -> str:
        spec = AGENT_BY_KEY.get(agent_key)
        unset_vars = env_info.get("unset") or []
        env_map = env_info.get("env") or {}
        parts: list[str] = []
        if unset_vars:
            parts.append("unset " + " ".join(unset_vars))
        if env_map:
            exports = " ".join(f"{k}={shlex.quote(str(v))}" for k, v in env_map.items())
            parts.append(f"export {exports}")
        parts.append(f"cd {shlex.quote(workspace)}")
        prefix = "; ".join(parts) + " && "

        if resume_cmd:
            return prefix + f"{resume_cmd}; echo '[orca] exited ($?)'; exec bash"

        if not spec:
            if task:
                return prefix + f"{task}; exec bash"
            return prefix + "exec bash"

        binary = shutil.which(spec["bin"]) or spec["bin"]
        extra_flags = ""
        if agent_key == "pi":
            # --no-mcp in lean swarm mode saves 2 OS processes per agent (Android 15 phantom process limit = 32)
            extra_flags = " --approve --no-mcp" if lean else " --approve"
        elif agent_key == "kimi":
            extra_flags = " --yolo"
        if task and spec["prompt_mode"] == "arg":
            cmd = f"{shlex.quote(binary)}{extra_flags} {shlex.quote(task)}"
        elif task and spec["prompt_mode"] == "flag_i":
            # agy -i "<prompt>" ALWAYS starts a fresh interactive conversation (never hijacks an existing chat!)
            cmd = f"{shlex.quote(binary)}{extra_flags} -i {shlex.quote(task)}"
        else:
            cmd = f"{shlex.quote(binary)}{extra_flags}"
        # Use `exec` in lean swarm mode so bash isn't kept alive as a parent process
        if lean:
            return prefix + f"exec {cmd}"
        return prefix + f"{cmd}; echo '[orca] exited ($?)'; exec bash"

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
        task_id: str = "",
        brief_md: str = "",
        resume_cmd: str = "",
        session_override: str = "",
        lean: bool = False,
        allow_unauth: bool = False,
    ) -> dict[str, Any]:
        """Launch a single agent in a hybrid-isolated agentenv + LayerFS branch + tmux session."""
        from .agentenv import _valid_session_name, prepare_session_env

        t0 = time.perf_counter()
        if session_override:
            session_override = _valid_session_name(session_override)
        agent = agent.strip().lower()
        gate = self.preflight_agent(agent, allow_unauth=allow_unauth)
        if gate is not None:
            return gate
        short_id = uuid.uuid4().hex[:4]
        workspace = cwd or str(Path.home())
        preserved: dict[str, Any] | None = None

        if project:
            if not branch:
                branch = f"{agent}-{short_id}"
            refs = self.store._read_refs()
            proj = refs["projects"].get(project)
            if not proj:
                raise KeyError(f"LayerFS project not found: {project} (run `orca-hub init <name> <dir>` first)")
            if branch in proj["branches"]:
                # materialize() deletes and overwrites anything that differs from
                # the branch head. A resume has to commit those edits first, or
                # bringing the session back throws the work away.
                preserved = None
                if session_override or resume_cmd:
                    preserved = self._preserve_dirty_workspace(project, branch, author=agent)
                    if preserved and preserved.get("ok") is False:
                        return preserved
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
        session_name = session_override or f"orca-{safe_proj}-{safe_agent}-{short_id}"

        # Magpie-style hybrid layered environment isolation + auto MCP injection
        env_info = prepare_session_env(
            store_home=self.home,
            session_name=session_name,
            agent_key=agent,
            workspace=workspace,
            project=project,
            branch=branch,
            team_id=team_id,
            role=role,
            task_id=task_id,
        )

        launch_cmd = self._build_launch_cmd(
            agent, workspace, task, session_name, env_info=env_info, resume_cmd=resume_cmd, lean=lean
        )
        # Reclaim unused/idle/done sessions before launching if Android 15 phantom budget is tight
        if os.environ.get("ORCA_AUTO_REAP", "1") != "0":
            try:
                from .reaper import compute_phantom_budget
                meta_cur = self._read_meta()
                if meta_cur:
                    pre_budget = compute_phantom_budget([{"id": k} for k in meta_cur])
                    if pre_budget["safe_new_slots"] <= 0 or pre_budget["pressure"] in ("high", "critical"):
                        self.reaper.reap_once(self, target_free_slots=1)
            except Exception:
                pass

        # The server must already exist under the session-long proot. new-session
        # on a dead socket would fork a server into this command, and proot
        # --kill-on-exit would then kill every session when this command exits.
        from .tmux_host import ensure_server

        tmux_host = ensure_server()
        has = subprocess.run(["tmux", "has-session", "-t", session_name], capture_output=True, text=True)
        if has.returncode != 0:
            res = subprocess.run(
                ["tmux", "new-session", "-d", "-s", session_name, "-c", workspace, "bash", "-lc", launch_cmd],
                capture_output=True,
                text=True,
            )
            if res.returncode != 0:
                raise RuntimeError(f"tmux new-session failed: {res.stderr.strip()}")

            subprocess.run(["tmux", "set-option", "-t", session_name, "remain-on-exit", "on"], capture_output=True)

        # For TUI agents that don't take a positional prompt (kimi, opencode), poll until TUI is ready then paste
        spec = AGENT_BY_KEY.get(agent)
        if has.returncode != 0 and task and not resume_cmd and spec and spec["prompt_mode"] == "send":
            paste_py = (
                "import sys; sys.path.insert(0, '/root/orca-layerfs/src'); "
                "from orca_layerfs.tuidrive import wait_and_deliver_prompt; "
                "wait_and_deliver_prompt(sys.argv[1], sys.argv[2], agent=sys.argv[3], timeout_s=22.0)"
            )
            subprocess.Popen(
                ["python3", "-c", paste_py, session_name, task, agent],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )

        with self._meta_lock:
            meta = self._read_meta()
            previous = meta.get(session_name) or {}
            # A resume passes task="" so the old prompt is not sent again. Keep the
            # stored task and timestamp so the record stays the same conversation.
            stored_task = task if task else str(previous.get("task") or "")
            created = previous.get("created_at_ms") or _now_ms()
            meta[session_name] = {
                "agent": agent,
                "project": project,
                "branch": branch,
                "workspace": workspace,
                "team_id": team_id,
                "task_id": task_id,
                "role": role,
                "task": stored_task,
                "iso_dir": env_info.get("iso_dir", ""),
                "mcp_config": env_info.get("mcp_config", ""),
                "created_at_ms": created,
            }
            self._write_meta(meta)
        from .tmux_host import remember_live

        remember_live(session_name)

        return {
            "ok": True,
            "session": session_name,
            "agent": agent,
            "role": role,
            "team_id": team_id,
            "task_id": task_id,
            "project": project,
            "branch": branch,
            "workspace": workspace,
            "iso_dir": env_info.get("iso_dir", ""),
            "linked_creds": env_info.get("linked_creds", []),
            "mcp_config": env_info.get("mcp_config", ""),
            "task": task,
            "tmux_host": tmux_host,
            "checkpoint": preserved,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        }

    def _launch_ready_tasks(self, team_id: str, cwd: str = "") -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """Launch all DAG tasks currently marked `ready` in a team (in parallel)."""
        from .dispatcher import render_agent_brief
        from .memory import workspace_snapshot

        team = self.board.get_team(team_id)
        if not team:
            raise KeyError(f"team not found: {team_id}")
        project = team.get("project", "")
        from_branch = team.get("from_branch", "main")
        goal = team.get("goal", "")
        roster = team.get("tasks", [])
        cur = int(team.get("cursor", 0))
        ready = [t for t in roster if t.get("status") == "ready"]
        if not ready:
            return [], []

        # Wave concurrency cap (default 5 simultaneous agents per team to stay mobile-safe)
        from .reaper import compute_phantom_budget
        budget = compute_phantom_budget(self.list_sessions(include_dirty=False))
        max_conc = int(os.environ.get("ORCA_MAX_CONCURRENT", "5"))
        active_now = sum(1 for t in roster if t.get("status") == "running")
        slots = max(0, max_conc - active_now) if max_conc > 0 else len(ready)
        ready = ready[:slots]
        if not ready:
            return [], []

        by_id = {t["task_id"]: t for t in roster}

        use_lean = len(ready) >= 3 or budget["free_procs"] <= 10
        def _launch_one(entry: dict[str, Any]) -> dict[str, Any]:
            # If this is Wave 2+ and an upstream task produced a branch/commit, fork from it!
            parent_branch = from_branch
            deps = entry.get("depends_on") or []
            if project and deps:
                up = by_id.get(deps[0])
                if up and up.get("branch"):
                    parent_branch = up["branch"]

            ws_hint = str(self.store._workspace_dir(project, entry["branch"])) if project else (cwd or str(Path.home()))
            mem_digest = self.memory.build_digest(project=project, agent=entry["agent"])
            ws_snap = workspace_snapshot(ws_hint, project=project, branch=entry["branch"])
            brief_md, prompt = render_agent_brief(
                team_id=team_id,
                goal=goal,
                my_entry=entry,
                roster=roster,
                project=project,
                branch=entry["branch"],
                workspace=ws_hint,
                memory_digest=mem_digest,
                ws_snapshot=ws_snap,
                board_cursor=cur,
            )
            res = self.spawn(
                agent=entry["agent"],
                project=project,
                branch=entry["branch"],
                from_branch=parent_branch,
                task=prompt,
                cwd=cwd,
                auto_fork=True,
                team_id=team_id,
                role=entry["role"],
                task_id=entry["task_id"],
                brief_md=brief_md,
                lean=use_lean,
            )
            if not res.get("ok"):
                raise RuntimeError(res.get("error") or f"spawn failed: {res.get('failed_stage', 'unknown')}")
            self.board.mark_running(team_id, entry["task_id"], res["session"], actor=entry["agent"])
            return res

        results: list[dict[str, Any]] = []
        errors: list[dict[str, Any]] = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(12, len(ready))) as pool:
            futs = {pool.submit(_launch_one, r): r for r in ready}
            for fut in concurrent.futures.as_completed(futs):
                r = futs[fut]
                try:
                    results.append(fut.result())
                except Exception as exc:
                    errors.append({"task_id": r["task_id"], "agent": r["agent"], "error": str(exc)})
        return results, errors

    def dispatch(
        self,
        goal: str,
        agents: list[str],
        project: str = "",
        from_branch: str = "main",
        cwd: str = "",
        planner: str = "fast",
        plan_only: bool = False,
        skip_unsubscribed: bool = True,
        orchestrator_mode: bool = False,
        lead_agent: str = "",
        auto_merge: bool = False,
        verify_cmd: str = "",
        idle_done_secs: int = 18,
    ) -> dict[str, Any]:
        """Decompose goal into a DAG Task Board, post squad plan on Arrow Bus, and launch Wave 1 (unless plan_only)."""
        from .dispatcher import build_fast_plan, build_llm_plan, parse_goal_directives

        t0 = time.perf_counter()
        clean_agents: list[str] = []
        for raw_a in agents:
            tok = raw_a.strip().lower()
            if not tok:
                continue
            if tok == "auto":
                clean_agents.extend(self.subscribed_agents()[:3])
                continue
            m = re.fullmatch(r"([a-z0-9_-]+)[*x:](\d+)", tok)
            if m:
                clean_agents.extend([m.group(1)] * max(1, min(20, int(m.group(2)))))
            else:
                clean_agents.append(tok)
        if not clean_agents:
            raise ValueError("at least one agent must be specified")
        if not goal.strip():
            raise ValueError("goal must not be empty")

        # Orca BYOS preflight: skip unsubscribed agents gracefully with login hints instead of dead login panes
        skipped_unsubscribed: list[dict[str, Any]] = []
        if skip_unsubscribed:
            ready_agents: list[str] = []
            for ag in clean_agents:
                gate = self.preflight_agent(ag, allow_unauth=False)
                if gate is not None:
                    if not any(s["agent"] == ag for s in skipped_unsubscribed):
                        skipped_unsubscribed.append({
                            "agent": ag,
                            "failed_stage": gate["failed_stage"],
                            "login_cmd": gate.get("login_cmd", ""),
                        })
                else:
                    ready_agents.append(ag)
            if not ready_agents:
                return {
                    "ok": False,
                    "failed_stage": "subscription_required",
                    "error": "None of the selected agents have an active subscription or API key.",
                    "skipped_unsubscribed": skipped_unsubscribed,
                    "subscribed_alternatives": self.subscribed_agents(),
                }
            clean_agents = ready_agents

        directives = parse_goal_directives(goal)
        if directives["force_plan_only"]:
            plan_only = True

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
        agent_counts: dict[str, int] = {}
        for item in plan:
            ag = item["agent"]
            agent_counts[ag] = agent_counts.get(ag, 0) + 1
        agent_seen: dict[str, int] = {}
        roster: list[dict[str, Any]] = []
        for idx, item in enumerate(plan):
            ag = item["agent"]
            agent_seen[ag] = agent_seen.get(ag, 0) + 1
            if project:
                if agent_counts.get(ag, 1) > 1:
                    br = f"{team_id}-{ag}-{agent_seen[ag]:02d}"
                else:
                    br = f"{team_id}-{ag}"
            else:
                br = ""
            roster.append({
                "task_id": item.get("task_id") or f"T{idx + 1}",
                "agent": ag,
                "role": item["role"],
                "title": item.get("title") or item["subtask"][:56],
                "subtask": item["subtask"],
                "depends_on": item.get("depends_on") or [],
                "files_scope": item.get("files_scope") or [],
                "commands": item.get("commands") or directives["commands"],
                "skills": item.get("skills") or directives["skills"],
                "branch": br,
            })

        team_mode = "plan_only" if plan_only else ("orchestrator" if orchestrator_mode else "auto")
        orch_cfg = (
            {
                "lead_agent": lead_agent.strip().lower(),
                "auto_merge": bool(auto_merge),
                "verify_cmd": verify_cmd.strip(),
                "idle_done_secs": int(idle_done_secs),
            }
            if orchestrator_mode
            else None
        )
        team_obj = self.board.create_team_plan(
            team_id=team_id,
            goal=goal.strip(),
            project=project,
            from_branch=from_branch,
            tasks=roster,
            mode=team_mode,
            orchestrator_cfg=orch_cfg,
        )

        summary_lines = " | ".join(f"{t['task_id']}:@{t['agent']}({t['role']},W{t['wave']})" for t in team_obj["tasks"])
        self.bus.post(
            sender="coordinator",
            sender_agent="orca",
            recipient="all",
            kind="plan",
            body=f"Team {team_id} {'planned' if plan_only else 'dispatched'} ({summary_lines}): {goal.strip()}",
            team_id=team_id,
            project=project,
            branch=from_branch,
        )

        launched: list[dict[str, Any]] = []
        errors: list[dict[str, Any]] = []
        if not plan_only:
            launched, errors = self._launch_ready_tasks(team_id, cwd=cwd)

        return {
            "ok": len(errors) == 0,
            "team_id": team_id,
            "mode": team_mode,
            "orchestrator": orch_cfg,
            "goal": goal,
            "planner": planner,
            "cursor": team_obj["cursor"],
            "tasks": team_obj["tasks"],
            "launched": launched,
            "skipped_unsubscribed": skipped_unsubscribed,
            "errors": errors,
            "count": len(launched),
            "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        }

    def orchestrate(
        self,
        goal: str,
        agents: list[str],
        project: str = "",
        from_branch: str = "main",
        cwd: str = "",
        planner: str = "fast",
        plan_only: bool = False,
        lead_agent: str = "",
        auto_merge: bool = False,
        verify_cmd: str = "",
        watch: bool = False,
    ) -> dict[str, Any]:
        """Launch a closed-loop Orchestrator-mode swarm with automatic feedback, conflict radar & next actions."""
        res = self.dispatch(
            goal=goal,
            agents=agents,
            project=project,
            from_branch=from_branch,
            cwd=cwd,
            planner=planner,
            plan_only=plan_only,
            orchestrator_mode=True,
            lead_agent=lead_agent,
            auto_merge=auto_merge,
            verify_cmd=verify_cmd,
        )
        if watch and res.get("ok") and not plan_only:
            res["report"] = self.supervisor.watch_team(res["team_id"])
        return res

    def converge(
        self,
        team_id: str,
        apply: bool = False,
        continue_session: bool = False,
        prompt: str = "",
    ) -> dict[str, Any]:
        """orca.converge.v1: read-only feedback/conflict check, clean `--apply` merge, and `--continue` next session."""
        return self.supervisor.converge(
            team_id=team_id,
            apply=apply,
            continue_session=continue_session,
            prompt=prompt,
        )

    def supervise(self, team_id: str = "", watch: bool = False, interval_s: float = 4.0) -> dict[str, Any]:
        if watch and team_id:
            return self.supervisor.watch_team(team_id, interval_s=interval_s)
        return self.supervisor.tick_active_teams(passive=False, team_id=team_id, notify=True)

    def team_report(self, team_id: str = "") -> dict[str, Any]:
        tid = team_id
        if not tid:
            snap = self.board.fast_summary(limit_teams=1)
            active = snap.get("active_team")
            if not active:
                return {"ok": False, "error": "no teams found on board"}
            tid = active["team_id"]
        team = self.board.get_team(tid)
        if not team:
            return {"ok": False, "error": f"team not found: {tid}"}
        if team.get("report"):
            return team["report"]
        return self.supervisor.synthesize_team(tid, notify=False, run_actions=False)

    def merge_team(self, team_id: str, force: bool = False) -> dict[str, Any]:
        return self.supervisor.merge_team(team_id, force=force, update_report=True)

    def review_team(self, team_id: str, agent: str = "auto", prompt: str = "") -> dict[str, Any]:
        return self.supervisor.review_team(team_id, agent=agent, prompt=prompt)

    def worker_start(
        self,
        spec: str,
        agent: str = "auto",
        project: str = "",
        from_branch: str = "",
        parent_session: str = "",
        allow_unauth: bool = False,
    ) -> dict[str, Any]:
        """Orca-style agent-spawns-agent worker launcher (`orca orchestration worker-start`).

        Any running agent can proactively launch a subscribed sibling/child worker on a forked
        LayerFS worktree; the child automatically gets parent-callback instructions to DM/handoff
        results back over the Arrow Bus with `--poke` wakeup.
        """
        t0 = time.perf_counter()
        caller_sid = parent_session or os.environ.get("ORCA_SESSION", "")
        caller_agent = os.environ.get("ORCA_AGENT", "") or "coordinator"
        caller_team = os.environ.get("ORCA_TEAM", "") or f"w-{uuid.uuid4().hex[:4]}"
        proj = project or os.environ.get("LAYERFS_PROJECT", "")
        base_br = from_branch or os.environ.get("LAYERFS_BRANCH", "") or "main"

        ag = agent.strip().lower() or "auto"
        if ag == "auto":
            subs = self.subscribed_agents()
            # Prefer a lightweight subscribed peer (avoid spawning recursive agy if already in agy)
            preferred = [a for a in subs if a != caller_agent and a != "agy"] + [a for a in subs if a != "agy"] + subs
            if not preferred:
                return {
                    "ok": False,
                    "failed_stage": "subscription_required",
                    "error": "No subscribed agents available on this device.",
                    "subscribed_alternatives": [],
                }
            ag = preferred[0]
        else:
            gate = self.preflight_agent(ag, allow_unauth=allow_unauth)
            if gate is not None:
                return gate

        short_id = uuid.uuid4().hex[:4]
        child_branch = f"w-{ag}-{short_id}" if proj else ""
        reply_target = caller_sid or caller_agent
        brief_md = "\n".join([
            f"# Orca Child Worker Brief ({ag})",
            f"- Spawned by: `{caller_agent}` (`{caller_sid or 'coordinator'}`)",
            f"- Team: `{caller_team}` | Project: `{proj or 'local'}` | Branch: `{child_branch or '-'}` (from `{base_br}`)",
            "",
            "## Spec",
            spec.strip(),
            "",
            "## Required Callback Protocol",
            f"1. When done (or if blocked), report back to your parent via:",
            f"   `orca-hub dm {reply_target} \"<concise findings>\" --poke`",
            f"2. If you edited files in LayerFS, checkpoint & hand off via:",
            f"   `orca-hub handoff {reply_target} \"<summary>\" --poke`",
        ])
        prompt = (
            f"[Orca Worker | Parent: {reply_target} | Branch: {proj}/{child_branch}] "
            f"{spec.strip()} "
            f"When finished, report back to {reply_target} using `orca-hub dm {reply_target} \"<summary>\" --poke` "
            f"(or `orca-hub handoff {reply_target} \"<summary>\" --poke` if files changed)."
        )

        res = self.spawn(
            agent=ag,
            project=proj,
            branch=child_branch,
            from_branch=base_br,
            task=prompt,
            auto_fork=bool(proj),
            team_id=caller_team,
            role="WORKER",
            task_id=f"W-{short_id}",
            brief_md=brief_md,
            lean=(ag == "pi"),
            allow_unauth=allow_unauth,
        )
        if not res.get("ok"):
            return res

        self.bus.post(
            sender=caller_sid or caller_agent,
            sender_agent=caller_agent,
            recipient=res["session"],
            kind="plan",
            body=f"Spawned child worker @{ag} ({res['session']}) on {proj}/{child_branch}: {spec.strip()[:140]}",
            team_id=caller_team,
            project=proj,
            branch=child_branch,
        )
        return {
            "ok": True,
            "parent": reply_target,
            "team_id": caller_team,
            "agent": ag,
            "session": res["session"],
            "project": proj,
            "branch": child_branch,
            "workspace": res["workspace"],
            "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        }

    def start_team(self, team_id: str, cwd: str = "") -> dict[str, Any]:
        """Start all ready Wave tasks of a previously planned team."""
        launched, errors = self._launch_ready_tasks(team_id, cwd=cwd)
        return {"ok": len(errors) == 0, "team_id": team_id, "launched": launched, "errors": errors, "count": len(launched)}

    def complete_task(
        self,
        team_id: str,
        task_id: str,
        summary: str = "",
        failed: bool = False,
        seen_cursor: int | None = None,
        auto_advance: bool = True,
    ) -> dict[str, Any]:
        """Checkpoint task's LayerFS branch, complete on Arrow Board (seen_cursor checked), and auto-launch next wave!"""
        team = self.board.get_team(team_id)
        if not team:
            return {"ok": False, "error": f"team not found: {team_id}"}
        task = next((t for t in team["tasks"] if t["task_id"] == task_id), None)
        if not task:
            return {"ok": False, "error": f"task not found: {team_id}/{task_id}"}

        commit_id = ""
        project = team.get("project", "")
        branch = task.get("branch", "")
        actor = task.get("agent") or os.environ.get("ORCA_AGENT", "agent")
        if project and branch and not failed:
            try:
                cp = self.store.checkpoint(project, branch, message=f"{task_id} complete: {summary[:60]}", author=actor)
                commit_id = cp.get("commit", "")
            except Exception:
                commit_id = ""

        res = self.board.complete_task(
            team_id=team_id,
            task_id=task_id,
            actor=actor,
            summary=summary,
            commit_id=commit_id,
            failed=failed,
            seen_cursor=seen_cursor,
        )
        if not res.get("ok"):
            return res

        self.bus.post(
            sender=actor,
            sender_agent=actor,
            recipient="all",
            kind="done" if not failed else "alert",
            body=f"[{task_id} {'FAILED' if failed else 'DONE'}] {summary or 'completed'}",
            team_id=team_id,
            project=project,
            branch=branch,
            commit_id=commit_id,
        )

        wave_launched: list[dict[str, Any]] = []
        if auto_advance and res.get("newly_ready"):
            wave_launched, _ = self._launch_ready_tasks(team_id)

        # When the final task in a team finishes, automatically synthesize feedback, conflict radar & converge bus event!
        if res.get("team_status") in ("completed", "failed") and not res.get("idempotent"):
            try:
                res["report"] = self.supervisor.synthesize_team(team_id, notify=True, run_actions=True)
            except Exception as exc:
                res["report_error"] = str(exc)

        res["wave_launched"] = wave_launched
        return res

    def allow_session(self, session: str) -> dict[str, Any]:
        from .tuidrive import respond_permission
        return respond_permission(session, allow=True)

    def deny_session(self, session: str) -> dict[str, Any]:
        from .tuidrive import respond_permission
        return respond_permission(session, allow=False)

    def carry_session(self, session: str, to_agent: str, launch: bool = True) -> dict[str, Any]:
        """Magpie-style cross-agent session carry: convert session transcript to target agent & resume."""
        from .agentenv import prepare_session_env
        from .carry import convert_session, detect_latest_session_file

        meta = self._read_meta().get(session, {})
        from_agent = meta.get("agent") or "shell"
        workspace = meta.get("workspace") or str(Path.home())
        project = meta.get("project", "")
        branch = meta.get("branch", "")
        team_id = meta.get("team_id", "")
        role = meta.get("role", "")
        task_id = meta.get("task_id", "")
        iso_dir = Path(meta["iso_dir"]) if meta.get("iso_dir") else None

        src_file = detect_latest_session_file(from_agent, search_root=iso_dir)
        fallback_txt = ""
        if not src_file:
            # Capture tmux scrollback as fallback transcript
            try:
                r = subprocess.run(["tmux", "capture-pane", "-p", "-t", session, "-S", "-200"], capture_output=True, text=True, timeout=2.0)
                fallback_txt = r.stdout if r.returncode == 0 else ""
            except Exception:
                fallback_txt = ""

        short_id = uuid.uuid4().hex[:4]
        new_session = f"orca-{re.sub(r'[^a-zA-Z0-9_-]', '-', project or 'carry')[:14]}-{to_agent[:10]}-{short_id}"
        env_info = prepare_session_env(
            store_home=self.home,
            session_name=new_session,
            agent_key=to_agent,
            workspace=workspace,
            project=project,
            branch=branch,
            team_id=team_id,
            role=role,
            task_id=task_id,
        )
        target_cfg = Path(env_info["iso_dir"]) if env_info.get("iso_dir") else None
        conv = convert_session(
            from_agent=from_agent,
            to_agent=to_agent,
            cwd=workspace,
            source_file=src_file,
            fallback_text=fallback_txt,
            target_config_dir=target_cfg,
        )

        launched = None
        if launch:
            resume_cmd = conv.get("command") or ""
            prompt = "" if resume_cmd else f"Continue the carried session from @{from_agent}. Full context is in .orca-carry-context.md."
            launched = self.spawn(
                agent=to_agent,
                project=project,
                branch=branch,
                task=prompt,
                cwd=workspace,
                auto_fork=False,
                team_id=team_id,
                role=role,
                task_id=task_id,
                resume_cmd=resume_cmd,
                session_override=new_session,
            )

        self.bus.post(
            sender=from_agent,
            sender_agent=from_agent,
            recipient=to_agent,
            kind="handoff",
            body=f"Carried session ({conv['items']} items, {conv['format']}) from @{from_agent} -> @{to_agent}",
            team_id=team_id,
            project=project,
            branch=branch,
        )
        return {"ok": True, "converted": conv, "launched": launched}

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
        skip_unsubscribed: bool = True,
    ) -> dict[str, Any]:
        """Launch multiple different subscribed agents IN PARALLEL, each in its own forked LayerFS branch."""
        t0 = time.perf_counter()
        clean_agents: list[str] = []
        for raw_a in agents:
            tok = raw_a.strip().lower()
            if not tok:
                continue
            if tok == "auto":
                clean_agents.extend(self.subscribed_agents()[:3])
                continue
            m = re.fullmatch(r"([a-z0-9_-]+)[*x:](\d+)", tok)
            if m:
                clean_agents.extend([m.group(1)] * max(1, min(20, int(m.group(2)))))
            else:
                clean_agents.append(tok)
        if not clean_agents:
            raise ValueError("at least one agent must be specified")

        skipped_unsubscribed: list[dict[str, Any]] = []
        if skip_unsubscribed:
            ready_agents: list[str] = []
            for ag in clean_agents:
                gate = self.preflight_agent(ag, allow_unauth=False)
                if gate is not None:
                    if not any(s["agent"] == ag for s in skipped_unsubscribed):
                        skipped_unsubscribed.append({
                            "agent": ag,
                            "failed_stage": gate["failed_stage"],
                            "login_cmd": gate.get("login_cmd", ""),
                        })
                else:
                    ready_agents.append(ag)
            if not ready_agents:
                return {
                    "ok": False,
                    "failed_stage": "subscription_required",
                    "error": "None of the selected agents have an active subscription or API key.",
                    "skipped_unsubscribed": skipped_unsubscribed,
                    "subscribed_alternatives": self.subscribed_agents(),
                }
            clean_agents = ready_agents

        # Parallel fork + materialize + tmux spawn
        results: list[dict[str, Any]] = []
        errors: list[dict[str, Any]] = []
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(12, len(clean_agents))) as pool:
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
                    r = fut.result()
                    if r.get("ok"):
                        results.append(r)
                    else:
                        errors.append(r)
                except Exception as exc:
                    errors.append({"agent": ag, "error": str(exc)})

        return {
            "ok": len(errors) == 0,
            "launched": results,
            "skipped_unsubscribed": skipped_unsubscribed,
            "errors": errors,
            "count": len(results),
            "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        }

    def _fast_dirty_count(self, workspace: str, since_ms: int) -> int:
        """Sub-ms zero-import mtime check for uncommitted edits inside a worktree."""
        if not workspace or since_ms <= 0:
            return 0
        root = Path(workspace)
        if not root.is_dir():
            return 0
        cutoff_ns = (since_ms + 1500) * 1_000_000
        skip = {".git", ".tmp", ".cache", "__pycache__", "node_modules", ".venv"}
        dirty = 0
        stack = [root]
        while stack and dirty < 50:
            cur = stack.pop()
            try:
                with os.scandir(cur) as it:
                    for e in it:
                        if e.name in skip or e.name == ".orca-brief.md":
                            continue
                        if e.is_dir(follow_symlinks=False):
                            stack.append(Path(e.path))
                        elif e.is_file(follow_symlinks=False):
                            st = e.stat(follow_symlinks=False)
                            if st.st_mtime_ns > cutoff_ns:
                                dirty += 1
            except OSError:
                continue
        return dirty

    def _infer_agent_from_branch(self, branch: str) -> str:
        low = branch.lower()
        if low == "main":
            return "orca"
        for spec in AGENT_SPECS:
            k = spec["key"]
            if k in low:
                return k
        return "shell"

    def build_worktree_graph(self, sessions: list[dict[str, Any]], project: str = "") -> dict[str, Any]:
        """Build real-time worktree trajectory DAG JSON (sub-ms, zero pyarrow import) for Canvas visualization."""
        lfs = self._fast_layerfs_summary()
        projects = lfs.get("projects") or []
        if not projects:
            return {"project": "", "main_head": "", "lanes": [], "max_nodes": 1}

        target_proj = next((p for p in projects if p["name"] == project), None) if project else projects[0]
        if not target_proj:
            target_proj = projects[0]
        pname = target_proj["name"]

        # Load cached commits list (zero pyarrow)
        commits_cache_path = self.home / "commits_cache.json"
        all_commits: list[dict[str, Any]] = []
        if commits_cache_path.exists():
            try:
                all_commits = [c for c in json.loads(commits_cache_path.read_text(encoding="utf-8")) if c.get("project") == pname]
            except Exception:
                all_commits = []

        commits_by_branch: dict[str, list[dict[str, Any]]] = {}
        commits_by_id: dict[str, dict[str, Any]] = {}
        for c in all_commits:
            commits_by_id[c["id"]] = c
            commits_by_branch.setdefault(c["branch"], []).append(c)

        # Index live sessions by (project, branch)
        live_by_branch: dict[str, dict[str, Any]] = {}
        for s in sessions:
            if s.get("project") == pname and s.get("branch"):
                live_by_branch[s["branch"]] = s

        # Also index historical session metadata (for role/agent info even after tmux stops)
        meta = self._read_meta()
        meta_by_branch: dict[str, dict[str, Any]] = {}
        for sid, m in meta.items():
            if m.get("project") == pname and m.get("branch"):
                meta_by_branch[m["branch"]] = dict(m, session_id=sid)

        raw_branches = target_proj.get("branches") or []
        main_b = next((b for b in raw_branches if b["name"] == "main"), None)
        others = [b for b in raw_branches if b["name"] != "main"]
        # Active live branches first, then newest created_at_ms
        others.sort(key=lambda b: (b["name"] not in live_by_branch, -(b.get("created_at_ms") or 0)))

        ordered = ([main_b] if main_b else []) + others[:12]
        lanes: list[dict[str, Any]] = []
        max_nodes = 1

        for idx, b in enumerate(ordered):
            bname = b["name"]
            live = live_by_branch.get(bname)
            mrec = meta_by_branch.get(bname, {})
            ag = (live["agent"] if live else mrec.get("agent")) or self._infer_agent_from_branch(bname)
            b_commits = commits_by_branch.get(bname, [])[-5:]
            # Prepend fork base commit so trajectory rail visibly grows: base -> commit1 -> commit2...
            base_id = b.get("base") or ""
            if bname != "main" and base_id and (not b_commits or b_commits[0]["id"] != base_id):
                base_anchor = commits_by_id.get(base_id)
                b_commits = [{
                    "id": base_id,
                    "parent": base_anchor["parent"] if base_anchor else "",
                    "msg": f"fork @{base_id[:7]}",
                    "time": base_anchor["time"] if base_anchor else "",
                    "added": 0,
                    "modified": 0,
                    "deleted": 0,
                }] + b_commits[-4:]
            # Ensure head anchor appears even if base was missing
            if not b_commits and b.get("head"):
                anchor = commits_by_id.get(b["head"])
                b_commits = [{
                    "id": b["head"],
                    "parent": anchor["parent"] if anchor else "",
                    "msg": anchor["msg"] if anchor else f"forked from {base_id[:7]}",
                    "time": anchor["time"] if anchor else "",
                    "added": 0,
                    "modified": 0,
                    "deleted": 0,
                }]

            node_count = len(b_commits) + (1 if live else 0)
            if node_count > max_nodes:
                max_nodes = node_count

            ws_path = b.get("workspace", "")
            since_ms = int(b.get("created_at_ms") or 0)
            if b_commits:
                since_ms = max(since_ms, int(b_commits[-1].get("ts_ms") or 0))
            dirty_cnt = live.get("dirty", 0) if (live and live.get("dirty")) else (
                self._fast_dirty_count(ws_path, since_ms) if live else 0
            )
            lanes.append({
                "idx": idx,
                "branch": bname,
                "project": pname,
                "agent": ag,
                "label": AGENT_BY_KEY.get(ag, {}).get("label", "MAIN" if bname == "main" else ag.upper()),
                "color": AGENT_BY_KEY.get(ag, {}).get("color", "#7aa2f7"),
                "role": (live.get("role") if live else mrec.get("role", "")) or ("MAIN" if bname == "main" else ""),
                "session_id": live["id"] if live else "",
                "state": live["state"] if live else ("main" if bname == "main" else "stopped"),
                "head": b.get("head", ""),
                "base": b.get("base", ""),
                "workspace": ws_path,
                "last_line": live.get("last_line", "") if live else (b_commits[-1]["msg"] if b_commits else "idle worktree"),
                "pane_lines": live.get("preview", []) if live else [],
                "rss_mb": live.get("rss_mb", 0.0) if live else 0.0,
                "dirty": dirty_cnt,
                "uptime": live.get("uptime", "") if live else "",
                "commits": b_commits,
                "commit_count": len(b_commits),
            })

        return {
            "project": pname,
            "main_head": main_b["head"] if main_b else "",
            "lane_count": len(lanes),
            "lanes": lanes,
            "max_nodes": max_nodes,
        }

    def append_prompt_to_branch(self, project: str, branch: str, prompt: str, agent: str = "") -> dict[str, Any]:
        """Append a follow-up prompt to a branch's live agent session (or resume one on that exact worktree)."""
        from .tuidrive import send_bracketed_paste

        sessions = self.list_sessions(include_dirty=False)
        live = next((s for s in sessions if s.get("project") == project and s.get("branch") == branch), None)
        if live:
            res = send_bracketed_paste(live["id"], prompt, submit=True)
            self.bus.post(
                sender="user",
                sender_agent="orca",
                recipient=live["agent"],
                kind="dm",
                body=f"[append -> {branch}] {prompt}",
                project=project,
                branch=branch,
            )
            return {"ok": True, "mode": "sent_to_live", "session": live["id"], "agent": live["agent"], "paste": res}

        # No live session on this worktree -> resume/spawn agent directly on the existing branch!
        ag = agent or self._infer_agent_from_branch(branch)
        if ag in ("orca", "shell"):
            ag = "agy"
        sp = self.spawn(agent=ag, project=project, branch=branch, task=prompt, auto_fork=False)
        return {"ok": True, "mode": "resumed_worktree", "session": sp["session"], "agent": ag, "spawn": sp}

    def _preserve_dirty_workspace(self, project: str, branch: str, author: str = "") -> dict[str, Any] | None:
        """Commit real workspace edits before a resume checks the tree back out.

        ``.git/index`` changes when an agent runs ``git status``. That is not
        source work, and checkpointing it alone would look like a write that
        did not happen.
        """
        try:
            diff = self.store.diff_workspace(project, branch)
        except Exception:
            return None
        paths = list(diff.get("added") or []) + list(diff.get("modified") or []) + list(diff.get("deleted") or [])
        meaningful = [path for path in paths if path != ".git/index" and not str(path).startswith(".git/")]
        if not meaningful:
            return None
        try:
            saved = self.store.checkpoint(
                project,
                branch,
                message="checkpoint uncommitted workspace",
                author=author or "agent",
            )
        except Exception as exc:
            return {"ok": False, "error": f"checkpoint before resume failed: {exc}", "project": project, "branch": branch}
        if saved.get("ok") is False:
            return saved
        saved = dict(saved)
        saved["preserved"] = meaningful
        return saved

    def _latest_meta_for_branch(
        self, project: str, branch: str, agent: str = ""
    ) -> tuple[str, dict[str, Any]]:
        """Newest sessions.json record for this worktree, optionally filtered by agent."""
        best_id = ""
        best: dict[str, Any] = {}
        best_ts = -1
        team_from: dict[str, Any] = {}
        team_ts = -1
        for sid, meta in self._read_meta().items():
            if meta.get("project") != project or meta.get("branch") != branch:
                continue
            if agent and meta.get("agent") != agent:
                continue
            ts = int(meta.get("created_at_ms") or 0)
            if meta.get("team_id") and ts >= team_ts:
                team_from, team_ts = meta, ts
            if ts >= best_ts:
                best_id, best, best_ts = sid, meta, ts
        if best and team_from and not best.get("team_id"):
            best = dict(best)
            for key in ("team_id", "role", "task_id"):
                if not best.get(key) and team_from.get(key):
                    best[key] = team_from[key]
        return best_id, best

    def resume_branch(self, project: str, branch: str, agent: str = "") -> dict[str, Any]:
        """Ensure an interactive agent tmux session is alive on an existing LayerFS worktree branch.

        Reuses the previous session name so the agent's isolated home (and ``--continue``)
        still points at the conversation that was running when tmux died.
        """
        sessions = self.list_sessions(include_dirty=False)
        live = next((s for s in sessions if s.get("project") == project and s.get("branch") == branch), None)
        if live:
            return {"ok": True, "mode": "already_running", "session": live["id"], "agent": live["agent"]}
        ag = agent or self._infer_agent_from_branch(branch)
        if ag in ("orca", "shell"):
            ag = "agy"
        prev_id, prev = self._latest_meta_for_branch(project, branch, agent=ag if agent else "")
        if not prev and agent:
            prev_id, prev = self._latest_meta_for_branch(project, branch)
        sp = self.spawn(
            agent=ag,
            project=project,
            branch=branch,
            task="",
            auto_fork=False,
            team_id=str(prev.get("team_id") or ""),
            role=str(prev.get("role") or ""),
            task_id=str(prev.get("task_id") or ""),
            resume_cmd=self._continue_shell(ag),
            session_override=prev_id,
        )
        return {"ok": True, "mode": "resumed", "session": sp["session"], "agent": ag, "spawn": sp}

    def _continue_shell(self, agent: str) -> str:
        """Shell snippet that continues the agent's last cwd session, or starts a fresh one."""
        spec = AGENT_BY_KEY.get(agent)
        if not spec:
            return ""
        binary = shlex.quote(shutil.which(spec["bin"]) or spec["bin"])
        if agent == "kimi":
            return f"{binary} --yolo -c || exec {binary} --yolo"
        if agent == "pi":
            return f"{binary} --approve --continue || exec {binary} --approve"
        if agent == "grok":
            return f"{binary} --continue || exec {binary}"
        if agent == "claude":
            return f"{binary} --continue || exec {binary}"
        return ""
    def send_input(self, session: str, text: str, enter: bool = True) -> dict[str, Any]:
        from .tuidrive import send_bracketed_paste

        if text == "^C":
            subprocess.run(["tmux", "send-keys", "-t", session, "C-c"], check=True)
            return {"ok": True, "session": session, "sent": "C-c"}
        return send_bracketed_paste(session, text, submit=enter)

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
        commit_id = cp.get("commit", "") if isinstance(cp, dict) else ""
        arch = None
        if smeta:
            try:
                arch = self.reaper.archive_session(
                    self,
                    session_id=session,
                    smeta=smeta,
                    state="stopped",
                    reason="manual_stop",
                    commit_id=commit_id,
                )
            except Exception:
                arch = None
        subprocess.run(["tmux", "kill-session", "-t", session], capture_output=True)
        from .agentenv import cleanup_session_env
        from .tmux_host import forget_live

        cleanup_session_env(self.home, session)
        with self._meta_lock:
            meta = self._read_meta()
            if session in meta:
                del meta[session]
                self._write_meta(meta)
        forget_live(session)
        return {"ok": True, "session": session, "checkpoint": cp, "archive": arch}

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

    def _record_running_sessions(self, sessions: list[dict[str, Any]]) -> None:
        """Snapshot managed sessions that are actually on tmux.

        A dead server makes ``list_sessions`` return nothing. That must not wipe
        the live set, or the next heartbeat would have nothing to restore.
        """
        from .tmux_host import _session_names, default_tmux_server_pid, read_live_state, write_live_sessions

        if not default_tmux_server_pid():
            return
        managed: list[str] = []
        for item in sessions:
            sid = str(item.get("id") or "")
            if item.get("managed") and sid and sid not in managed:
                managed.append(sid)
        recorded = list(read_live_state().get("sessions") or [])
        if not managed and recorded:
            running = set(_session_names())
            if any(name not in running for name in recorded):
                return
        write_live_sessions(managed)

    def _heal_tmux(self) -> dict[str, Any] | None:
        """Recreate the tmux server after the session bus proot is replaced.

        Fast path: the server is already traced by the current session bus, so
        the 4s hud poll only checks ``/proc``. Otherwise start the keeper on the
        new bus and recreate the recorded live sessions, reusing their names so
        an open ``tmux attach -t`` can reconnect. Historical rows in
        sessions.json that were not on the server are left alone.
        """
        from .tmux_host import read_live_state, restore_candidates, restore_lock, server_is_stable

        if server_is_stable() and not self._recorded_sessions_missing():
            return None

        with restore_lock():
            return self._heal_tmux_locked()

    def _recorded_sessions_missing(self) -> bool:
        from .tmux_host import _session_names, default_tmux_server_pid, read_live_state, restore_candidates

        state = read_live_state()
        recorded = [str(name) for name in (state.get("sessions") or [])]
        if not recorded:
            return False
        running = set(_session_names()) if default_tmux_server_pid() else set()
        missing, _backoff = restore_candidates(
            recorded,
            set(self._read_meta()),
            running,
            retry_after_ms=int(state.get("retry_after_ms") or 0),
            now_ms=_now_ms(),
        )
        return bool(missing)

    def _heal_tmux_locked(self) -> dict[str, Any]:
        from .tmux_host import (
            _session_names,
            clear_live_retry,
            default_tmux_server_pid,
            ensure_server,
            mark_live_retry,
            read_live_state,
            restore_candidates,
            server_is_stable,
        )

        server_pid = default_tmux_server_pid()
        running = set(_session_names()) if server_pid else set()
        state = read_live_state()
        recorded = [str(name) for name in (state.get("sessions") or [])]
        missing, backoff = restore_candidates(
            recorded,
            set(self._read_meta()),
            running,
            retry_after_ms=int(state.get("retry_after_ms") or 0),
            now_ms=_now_ms(),
        )
        ensured: dict[str, Any] | None = None
        if server_pid and running:
            ensured = {
                "ok": True,
                "stable": server_is_stable(),
                "mode": "already" if server_is_stable() else "unstable-kept",
            }
        else:
            ensured = ensure_server()
            running = set(_session_names())
            missing, backoff = restore_candidates(
                recorded,
                set(self._read_meta()),
                running,
                retry_after_ms=int(read_live_state().get("retry_after_ms") or 0),
                now_ms=_now_ms(),
            )
        if backoff or not missing:
            return {"ok": True, "mode": "backoff" if backoff else str((ensured or {}).get("mode") or "ensured"), "ensured": ensured}

        restored: list[str] = []
        errors: list[dict[str, str]] = []
        # Skip finished tasks and respect Android 15 phantom-process ceiling during tmux heal
        from .reaper import compute_phantom_budget
        board_done: set[tuple[str, str]] = set()
        try:
            for tm in (self.board.fast_summary(limit_teams=6).get("teams") or []):
                for tk in tm.get("tasks") or []:
                    if tk.get("status") in ("done", "failed"):
                        board_done.add((str(tm.get("team_id") or ""), str(tk.get("task_id") or "")))
        except Exception:
            pass
        budget = compute_phantom_budget([{"id": n} for n in running])
        revive_cap = max(1 if not running else 0, int(budget.get("safe_new_slots") or 0))
        all_meta = self._read_meta()
        for name in missing:
            if len(restored) >= revive_cap:
                break
            smeta = all_meta.get(name) or {}
            if (str(smeta.get("team_id") or ""), str(smeta.get("task_id") or "")) in board_done:
                continue
            agent = str(smeta.get("agent") or "")
            project = str(smeta.get("project") or "")
            branch = str(smeta.get("branch") or "")
            if not agent or not project or not branch:
                errors.append({"session": name, "error": "missing agent, project, or branch"})
                continue
            try:
                spawned = self.spawn(
                    agent=agent,
                    project=project,
                    branch=branch,
                    task="",
                    auto_fork=False,
                    team_id=str(smeta.get("team_id") or ""),
                    role=str(smeta.get("role") or ""),
                    task_id=str(smeta.get("task_id") or ""),
                    resume_cmd=self._continue_shell(agent),
                    session_override=name,
                )
            except Exception as exc:
                errors.append({"session": name, "error": str(exc)})
                continue
            if spawned.get("ok") is False:
                errors.append({"session": name, "error": str(spawned.get("error") or "spawn failed")})
                continue
            restored.append(name)
        if errors:
            mark_live_retry(20_000)
        else:
            clear_live_retry()
        return {"ok": not errors, "mode": "revived", "restored": restored, "errors": errors, "ensured": ensured}

    def hud(self, log_telemetry: bool = False, include_dirty: bool = False) -> dict[str, Any]:
        """Single-shot ultra-fast JSON HUD payload (<40ms, zero pyarrow import on hot read path)."""
        t0 = time.perf_counter()
        tmux_heal: dict[str, Any] | None = None
        try:
            tmux_heal = self._heal_tmux()
        except Exception as exc:
            tmux_heal = {"ok": False, "mode": "error", "error": str(exc)}
        sessions = self.list_sessions(include_dirty=include_dirty, log_telemetry=log_telemetry)
        try:
            self._record_running_sessions(sessions)
        except Exception:
            pass
        # Passive throttled auto-reap: safely archive & reclaim unused/done/long-idle sessions
        try:
            meta_keys = self._read_meta()
            has_candidate = bool(meta_keys) and (
                len(meta_keys) > len([s for s in sessions if s.get("managed")])
                or any(s.get("managed") and s.get("state") in ("done", "error", "idle") for s in sessions)
            )
            if has_candidate and self.reaper.should_auto_reap():
                reap_res = self.reaper.reap_once(self)
                if reap_res.get("reaped_count"):
                    sessions = self.list_sessions(include_dirty=include_dirty, log_telemetry=False)
                    self._record_running_sessions(sessions)
        except Exception:
            pass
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
        wal_dir = self.home / "telemetry/wal"
        if wal_dir.is_dir():
            for wp in wal_dir.glob("*.arrowlog"):
                try:
                    tele_hot += wp.stat().st_size
                except OSError:
                    pass
        tele_pq = (self.home / "telemetry/sessions.parquet").stat().st_size if (self.home / "telemetry/sessions.parquet").exists() else 0
        bus_recent: list[dict[str, Any]] = []
        if self.bus_recent_jsonl_path.exists():
            try:
                raw_lines = self.bus_recent_jsonl_path.read_bytes().splitlines()[-40:]
                parsed = [json.loads(ln) for ln in raw_lines if ln.strip()]
                bus_recent = list(reversed(parsed[-20:]))
            except Exception:
                bus_recent = []
        if not bus_recent and self.bus_recent_path.exists():
            try:
                raw_bus = json.loads(self.bus_recent_path.read_text(encoding="utf-8"))
                if isinstance(raw_bus, list):
                    bus_recent = list(reversed(raw_bus[-20:]))
            except Exception:
                bus_recent = []
        board_snap: dict[str, Any] = {"cursor": 0, "team_count": 0, "active_team": None, "teams": []}
        converge_snap: dict[str, Any] | None = None
        if self.board_state_path.exists():
            try:
                raw_b = json.loads(self.board_state_path.read_text(encoding="utf-8"))
                teams_l = sorted(raw_b.get("teams", {}).values(), key=lambda t: t.get("created_at_ms", 0), reverse=True)
                if any(t.get("mode") == "orchestrator" and t.get("status") == "active" for t in teams_l[:4]):
                    try:
                        self.supervisor.tick_active_teams(sessions=sessions, passive=True, notify=True)
                        raw_b = json.loads(self.board_state_path.read_text(encoding="utf-8"))
                        teams_l = sorted(raw_b.get("teams", {}).values(), key=lambda t: t.get("created_at_ms", 0), reverse=True)
                    except Exception:
                        pass
                active_t = teams_l[0] if teams_l else None
                if active_t:
                    rep = active_t.get("report") or {}
                    if isinstance(rep.get("converge"), dict):
                        converge_snap = rep["converge"]
                board_snap = {
                    "cursor": int(raw_b.get("cursor", 0)),
                    "team_count": len(teams_l),
                    "active_team": active_t,
                    "teams": teams_l[:3],
                }
            except Exception:
                pass
        from .dispatcher import ORCA_SLASH_COMMANDS, discover_skills
        from .reaper import compute_phantom_budget

        # Zero-pyarrow sub-ms cache snapshot + recent cache events + archived sessions + /proc phantom budget
        cache_snap: dict[str, Any] = {
            "hit_rate_pct": 0.0,
            "hits": 0,
            "misses": 0,
            "manifest_entries": 0,
            "blob_entries": 0,
            "total_resident_bytes": 0,
            "evictions": 0,
        }
        if self.cache_metrics_path.exists():
            try:
                cache_snap = json.loads(self.cache_metrics_path.read_text(encoding="utf-8"))
            except Exception:
                pass
        cache_events: list[dict[str, Any]] = []
        if self.cache_events_path.exists():
            try:
                lines = self.cache_events_path.read_bytes().splitlines()[-12:]
                for ln in reversed(lines):
                    if ln.strip():
                        ev = json.loads(ln)
                        ev["time"] = time.strftime("%H:%M:%S", time.localtime(ev.get("ts_ms", 0) / 1000.0))
                        cache_events.append(ev)
                        if len(cache_events) >= 8:
                            break
            except Exception:
                cache_events = []
        cache_snap["recent_events"] = cache_events
        session_history = self.reaper.list_history(limit=12)
        phantom = compute_phantom_budget(sessions)

        graph = self.build_worktree_graph(sessions)
        local_skills = discover_skills(limit=12)
        payload = {
            "ts_ms": _now_ms(),
            "counts": counts,
            "sessions": sessions,
            "session_history": session_history,
            "agents": agents,
            "layerfs": lfs,
            "cache": cache_snap,
            "phantom": phantom,
            "bus": {"count": len(bus_recent), "recent": bus_recent},
            "board": board_snap,
            "converge": converge_snap or {},
            "graph": graph,
            "commands": [c["cmd"] for c in ORCA_SLASH_COMMANDS],
            "skills": [s["name"] for s in local_skills],
            "telemetry": {"hot_ipc_bytes": tele_hot, "parquet_bytes": tele_pq},
            "tmux": tmux_heal or {"ok": True, "mode": "stable"},
            "hud_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        }
        try:
            _atomic_write_bytes(self.hud_cache_path, json.dumps(payload, ensure_ascii=False).encode("utf-8"))
        except OSError:
            pass
        return payload

    def sql(self, query: str, limit: int = 100) -> dict[str, Any]:
        """Run vectorized Apache DataFusion 55 SQL directly over LayerFS Arrow/Parquet tables."""
        from .search_engine import DataFusionEngine

        return DataFusionEngine(self.home).query(query, limit=limit)

    def build_search_index(self, project: str = "") -> dict[str, Any]:
        """Build mmap Arrow Feather trigram + 64-bit Bloom index over project workspace and Arrow Bus."""
        from .search_engine import ArrowTrigramIndex

        roots: list[tuple[str, Path]] = []
        refs = self.store._read_refs()
        projs = refs.get("projects", {})
        if project and project in projs:
            ws = Path(projs[project]["branches"]["main"]["workspace"])
            roots.append((project, ws))
        else:
            for pname, pdata in projs.items():
                mb = pdata.get("branches", {}).get("main")
                if mb and mb.get("workspace"):
                    roots.append((pname, Path(mb["workspace"])))
        bus_msgs = self.bus.read_all(limit=5000)
        return ArrowTrigramIndex(self.home / "index").build(roots=roots, bus_messages=bus_msgs)

    def fast_search(self, query: str, kind: str = "", limit: int = 20) -> dict[str, Any]:
        """Sub-5ms Arrow trigram + Bloom search across indexed code & Arrow Bus history."""
        from .search_engine import ArrowTrigramIndex

        idx = ArrowTrigramIndex(self.home / "index")
        if not idx.postings_path.exists():
            self.build_search_index()
        return idx.search(query=query, kind=kind, limit=limit)

    def reap(self, dry_run: bool = False, reap_all_idle: bool = False) -> dict[str, Any]:
        """Run Android-15-safe Agent Lifecycle GC sweep (auto-checkpoint + archive + cleanup)."""
        return self.reaper.reap_once(self, dry_run=dry_run, reap_all_idle=reap_all_idle)

    def history_view(self, project: str = "", branch: str = "", limit: int = 25) -> dict[str, Any]:
        """Unified Coder Ledger: commits + live/archived sessions + cache history + bus + phantom budget."""
        from .reaper import compute_phantom_budget

        t0 = time.perf_counter()
        live_sessions = self.list_sessions(include_dirty=False)
        if project:
            live_sessions = [s for s in live_sessions if s.get("project") == project]
        archived = self.reaper.list_history(limit=limit, project=project)
        commits = self.store.history(project=project or None, branch=branch or None, limit=limit)
        cache_stats = self.store.cache.stats()
        cache_events = self.store.cache.recent_events(limit=min(20, limit))
        bus_msgs = self.bus.read_all(limit=limit)
        if project:
            bus_msgs = [m for m in bus_msgs if not m.get("project") or m.get("project") == project]
        phantom = compute_phantom_budget(live_sessions)
        return {
            "ok": True,
            "project": project or "all",
            "branch": branch or "all",
            "commits": commits,
            "sessions_live": live_sessions,
            "sessions_archived": archived,
            "cache": cache_stats,
            "cache_events": cache_events,
            "bus": bus_msgs,
            "phantom": phantom,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        }

    def work_from(
        self,
        project: str,
        point: str,
        agent: str = "",
        new_branch: str = "",
        task: str = "",
        dry_run: bool = False,
    ) -> dict[str, Any]:
        """Coder self-service resume: fork a fresh branch from ANY commit, branch, or archived session.

        Never mutates the original branch; writes `.orca-resume-context.md` containing the commit
        ancestry, archived transcript tail (if any), and Arrow Bus messages up to the commit cutoff.
        """
        t0 = time.perf_counter()
        refs = self.store._read_refs()
        proj = refs.get("projects", {}).get(project)
        if not proj:
            raise KeyError(f"project not found: {project}")

        resolved_commit = ""
        resolved_source = point
        arch_rec: dict[str, Any] | None = None
        cutoff_ts_ms: int | None = None
        inferred_agent = agent.strip().lower()

        # 1. Check archived session / archive_id first
        arch_rec = self.reaper.get_archive(point)
        if arch_rec and (not arch_rec.get("project") or arch_rec.get("project") == project):
            resolved_commit = arch_rec.get("commit_id") or ""
            resolved_source = f"session:{arch_rec['session_id']}@{arch_rec['archive_id']}"
            cutoff_ts_ms = int(arch_rec.get("archived_at_ms") or 0) or None
            if not inferred_agent:
                inferred_agent = arch_rec.get("agent") or ""
            if not resolved_commit and arch_rec.get("branch") in proj["branches"]:
                resolved_commit = proj["branches"][arch_rec["branch"]]["head"]

        # 2. Check existing branch name
        if not resolved_commit and point in proj["branches"]:
            resolved_commit = proj["branches"][point]["head"]
            resolved_source = f"branch:{point}"
            if not inferred_agent:
                inferred_agent = self._infer_agent_from_branch(point)

        # 3. Check exact commit ID or unique prefix
        if not resolved_commit:
            clean_ref = point.split("@")[-1] if "@" in point else point
            resolved_commit = self.store.resolve_commit_id(project, clean_ref)
            resolved_source = f"commit:{resolved_commit}"

        # Lookup commit metadata for bus cutoff timestamp
        c_rows = [c for c in self.store.history(project=project, limit=500) if c["commit_id"] == resolved_commit]
        commit_meta = c_rows[0] if c_rows else {}
        if cutoff_ts_ms is None and commit_meta.get("created_at_ms"):
            cutoff_ts_ms = int(commit_meta["created_at_ms"]) + 5000

        if not inferred_agent or inferred_agent in ("orca", "shell"):
            inferred_agent = "pi"

        short_id = uuid.uuid4().hex[:4]
        branch_name = new_branch.strip() or f"work-{inferred_agent}-{resolved_commit[:6]}-{short_id}"

        # Gather Arrow Bus messages up to the chosen historical cutoff
        bus_prefix = self.bus.read_all(limit=15, until_ts_ms=cutoff_ts_ms)
        if dry_run:
            return {
                "ok": True,
                "dry_run": True,
                "project": project,
                "source": resolved_source,
                "commit": resolved_commit,
                "new_branch": branch_name,
                "agent": inferred_agent,
                "archive_found": arch_rec is not None,
                "bus_context_count": len(bus_prefix),
                "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            }

        # Non-destructive O(1) fork directly from the chosen historical commit
        fk = self.store.fork_branch(project, branch_name, materialize=True, from_commit=resolved_commit)
        ws = Path(fk["workspace"])

        # Render self-service `.orca-resume-context.md` with commit + transcript + bus history
        ctx_lines = [
            f"# Orca Resume Context — {project}/{branch_name}",
            f"- Resumed from: `{resolved_source}`",
            f"- Base immutable commit: `{resolved_commit}` ({commit_meta.get('message', '')})",
            f"- Target agent: `@{inferred_agent}`",
            "",
        ]
        if arch_rec:
            ctx_lines.append("## Archived Session Summary")
            ctx_lines.append(f"- Previous session: `{arch_rec['session_id']}` ({arch_rec['agent']}, state={arch_rec['final_state']}, reason={arch_rec['reason']})")
            ctx_lines.append(f"- Original task: {arch_rec.get('task', '')}")
            tpath = Path(arch_rec.get("archive_path", "")) / "transcript.txt"
            if tpath.is_file():
                tail = "\n".join(tpath.read_text(encoding="utf-8", errors="ignore").splitlines()[-40:])
                if tail.strip():
                    ctx_lines.append("\n### Archived Transcript Tail\n```text\n" + tail + "\n```\n")
        if bus_prefix:
            ctx_lines.append("## Arrow Bus History up to Cutoff")
            for m in reversed(bus_prefix[:10]):
                ctx_lines.append(f"- [{m.get('time', '')}] @{m.get('sender', '?')} -> @{m.get('recipient', 'all')} ({m.get('kind', '')}): {m.get('body', '')[:160]}")
            ctx_lines.append("")
        if task.strip():
            ctx_lines.append(f"## Next Objective\n{task.strip()}\n")

        resume_md = "\n".join(ctx_lines)
        (ws / ".orca-resume-context.md").write_text(resume_md, encoding="utf-8")

        prompt = (
            f"Continuing work on {project}/{branch_name} forked from {resolved_source} (@{resolved_commit[:7]}). "
            f"Full history, bus context & transcript tail are in .orca-resume-context.md. "
            + (f"Task: {task.strip()}" if task.strip() else "Inspect .orca-resume-context.md and continue cleanly.")
        )

        launched = self.spawn(
            agent=inferred_agent,
            project=project,
            branch=branch_name,
            task=prompt,
            auto_fork=False,
            brief_md=resume_md,
            lean=True,
        )
        self.bus.post(
            sender="coordinator",
            sender_agent="orca",
            recipient=inferred_agent,
            kind="handoff",
            body=f"Started {branch_name} (@{inferred_agent}) from {resolved_source} (@{resolved_commit[:7]})",
            project=project,
            branch=branch_name,
            commit_id=resolved_commit,
        )
        return {
            "ok": True,
            "project": project,
            "source": resolved_source,
            "commit": resolved_commit,
            "branch": branch_name,
            "workspace": str(ws),
            "agent": inferred_agent,
            "session": launched["session"],
            "bus_context_count": len(bus_prefix),
            "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        }
