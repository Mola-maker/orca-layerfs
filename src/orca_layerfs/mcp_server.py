"""Unified Zero-Dependency stdio MCP Server (`orca-hub mcp`).

Auto-injected into every isolated agent session by `agentenv.py`, giving ALL 9
coding agents one consistent MCP tool surface modeled after Magpie's MCP Router,
Memory, and Fast Tools plus LayerFS-Arrow and the Cumora DAG Task Board/Bus:

- LayerFS: `layerfs_status`, `layerfs_diff`, `layerfs_checkpoint`, `layerfs_publish`
- DAG Board (seen-cursor gate): `orca_board_list`, `orca_board_claim`, `orca_board_complete`
- Arrow Message Bus: `orca_bus_say`, `orca_bus_dm`, `orca_bus_handoff`, `orca_bus_inbox`
- Shared Memory: `memory_search`, `memory_save`
- Magpie Fast Tools: `fast_batch_search`, `fast_run_checks`
"""

from __future__ import annotations

import concurrent.futures
import fnmatch
import json
import os
import re
import signal
import subprocess
import sys
from pathlib import Path
from typing import Any

OUT_CAP = 8000  # Magpie fasttools 8 KB cap per MCP response

TOOLS_SPEC: list[dict[str, Any]] = [
    {
        "name": "layerfs_status",
        "description": "Show Apache Arrow + Parquet + ZSTD LayerFS store summary, projects, branches, and dedup ratio.",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "layerfs_diff",
        "description": "Fast stat-indexed diff of current LayerFS workspace against branch head.",
        "inputSchema": {
            "type": "object",
            "properties": {"project": {"type": "string"}, "branch": {"type": "string"}},
        },
    },
    {
        "name": "layerfs_checkpoint",
        "description": "Save current workspace edits into an immutable Apache Arrow manifest + ZSTD packfile commit.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "message": {"type": "string"},
                "project": {"type": "string"},
                "branch": {"type": "string"},
            },
        },
    },
    {
        "name": "layerfs_publish",
        "description": "3-way conflict-checked publish of current branch onto main (refuses stale clobbers unless force=true).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "project": {"type": "string"},
                "branch": {"type": "string"},
                "force": {"type": "boolean"},
            },
        },
    },
    {
        "name": "orca_board_list",
        "description": "List active DAG task board items, dependency waves, and current seen_cursor.",
        "inputSchema": {"type": "object", "properties": {"team_id": {"type": "string"}}},
    },
    {
        "name": "orca_board_claim",
        "description": "Claim a ready DAG task. Pass seen_cursor from orca_board_list to enforce Cumora freshness gate.",
        "inputSchema": {
            "type": "object",
            "required": ["task_id"],
            "properties": {
                "team_id": {"type": "string"},
                "task_id": {"type": "string"},
                "seen_cursor": {"type": "integer"},
            },
        },
    },
    {
        "name": "orca_board_complete",
        "description": "Mark your DAG task complete (auto-checkpoints LayerFS, unlocks & launches downstream dependent waves).",
        "inputSchema": {
            "type": "object",
            "required": ["task_id"],
            "properties": {
                "team_id": {"type": "string"},
                "task_id": {"type": "string"},
                "summary": {"type": "string"},
                "failed": {"type": "boolean"},
                "seen_cursor": {"type": "integer"},
            },
        },
    },
    {
        "name": "orca_bus_say",
        "description": "Broadcast a message to all teammates on the Apache Arrow IPC message bus.",
        "inputSchema": {
            "type": "object",
            "required": ["body"],
            "properties": {"body": {"type": "string"}, "poke": {"type": "boolean"}},
        },
    },
    {
        "name": "orca_bus_dm",
        "description": "Direct-message a teammate agent or session (wakes them if idle).",
        "inputSchema": {
            "type": "object",
            "required": ["to", "body"],
            "properties": {"to": {"type": "string"}, "body": {"type": "string"}, "poke": {"type": "boolean"}},
        },
    },
    {
        "name": "orca_bus_handoff",
        "description": "Checkpoint your LayerFS branch and hand off the commit ID to a teammate on the Arrow bus.",
        "inputSchema": {
            "type": "object",
            "required": ["to", "body"],
            "properties": {"to": {"type": "string"}, "body": {"type": "string"}},
        },
    },
    {
        "name": "orca_bus_inbox",
        "description": "Read incoming messages addressed to you or the whole squad from the Arrow message bus.",
        "inputSchema": {"type": "object", "properties": {"limit": {"type": "integer"}}},
    },
    {
        "name": "memory_search",
        "description": "Search shared cross-agent memory (global rules, preferences, project facts).",
        "inputSchema": {
            "type": "object",
            "properties": {"query": {"type": "string"}, "limit": {"type": "integer"}},
        },
    },
    {
        "name": "memory_save",
        "description": "Save a reusable fact, rule, preference, or procedure to cross-agent shared memory.",
        "inputSchema": {
            "type": "object",
            "required": ["text"],
            "properties": {
                "text": {"type": "string"},
                "kind": {"type": "string", "enum": ["profile", "preference", "rule", "reference", "fact", "procedure", "episode"]},
                "scope": {"type": "string"},
                "pinned": {"type": "boolean"},
            },
        },
    },
    {
        "name": "fast_batch_search",
        "description": "Magpie fasttools-style batched regex/text search across workspace files in one call (up to 10 queries).",
        "inputSchema": {
            "type": "object",
            "required": ["queries"],
            "properties": {
                "queries": {"type": "array", "items": {"type": "string"}},
                "glob": {"type": "string"},
                "cwd": {"type": "string"},
            },
        },
    },
    {
        "name": "fast_run_checks",
        "description": "Magpie fasttools-style parallel command runner (up to 6 checks); returns only failed outputs cleanly.",
        "inputSchema": {
            "type": "object",
            "required": ["commands"],
            "properties": {
                "commands": {"type": "array", "items": {"type": "string"}},
                "cwd": {"type": "string"},
                "timeout_s": {"type": "integer"},
            },
        },
    },
    {
        "name": "datafusion_sql",
        "description": "Run Apache DataFusion 55 vectorized SQL directly over LayerFS Arrow/Parquet tables (commits, blobs, bus, telemetry, manifest, docs).",
        "inputSchema": {
            "type": "object",
            "required": ["sql"],
            "properties": {
                "sql": {"type": "string"},
                "limit": {"type": "integer"},
            },
        },
    },
    {
        "name": "fast_trigram_search",
        "description": "Sub-5ms mmap Arrow Feather trigram + 64-bit Bloom full-text search across project code and Arrow Bus messages.",
        "inputSchema": {
            "type": "object",
            "required": ["query"],
            "properties": {
                "query": {"type": "string"},
                "kind": {"type": "string", "enum": ["", "code", "bus"]},
                "limit": {"type": "integer"},
            },
        },
    },
    {
        "name": "orca_history_view",
        "description": "Inspect unified commits, live & archived sessions, LRU cache history, Arrow Bus, and Android phantom-process budget.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "project": {"type": "string"},
                "branch": {"type": "string"},
                "limit": {"type": "integer"},
            },
        },
    },
    {
        "name": "orca_work_from",
        "description": "Fork a fresh isolated worktree from ANY historical commit, branch, or archived session and launch an agent with full bus context.",
        "inputSchema": {
            "type": "object",
            "required": ["project", "point"],
            "properties": {
                "project": {"type": "string"},
                "point": {"type": "string"},
                "agent": {"type": "string"},
                "task": {"type": "string"},
                "dry_run": {"type": "boolean"},
            },
        },
    },
    {
        "name": "orca_reap",
        "description": "Run Android-15-safe Agent Lifecycle GC sweep (auto-checkpoint dirty branches, archive transcripts, reclaim idle/done sessions).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "dry_run": {"type": "boolean"},
                "reap_all_idle": {"type": "boolean"},
            },
        },
    },
    {
        "name": "layerfs_cache_stats",
        "description": "Return LayerFS bounded LRU cache hit rate, resident memory, evictions, and recent cache events.",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "orca_list_agents",
        "description": "List all coding agents with BYOS subscription / BYOK API-key readiness and login commands.",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "orca_worker_start",
        "description": "Orca-style worker launch: spawn a subscribed sibling/child agent on a forked LayerFS worktree with automatic parent callback over Arrow Bus.",
        "inputSchema": {
            "type": "object",
            "required": ["spec"],
            "properties": {
                "spec": {"type": "string"},
                "agent": {"type": "string", "description": "Target subscribed agent key (e.g. pi, kimi, grok, mcode, agy) or 'auto'"},
                "project": {"type": "string"},
                "from_branch": {"type": "string"},
            },
        },
    },
    {
        "name": "layerfs_health",
        "description": "Audit LayerFS-Arrow refs, manifests, packfile bounds, delta chains, zdict, and commit WAL.",
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "layerfs_gc",
        "description": "Plan or run crash-safe physical packfile garbage collection preserving all reachable delta chains.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "dry_run": {"type": "boolean"},
                "keep_history": {"type": "boolean"},
            },
        },
    },
    {
        "name": "layerfs_conflict_radar",
        "description": "Scan all branches of a project to predict clean, line-auto-mergeable, and conflicting edits before publish.",
        "inputSchema": {
            "type": "object",
            "properties": {"project": {"type": "string"}},
        },
    },
    {
        "name": "layerfs_smart_publish",
        "description": "Line-level 3-way auto-merge publish of a LayerFS branch onto main (auto-merges disjoint line edits in the same file).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "project": {"type": "string"},
                "branch": {"type": "string"},
                "force": {"type": "boolean"},
            },
        },
    },
    {
        "name": "orca_orchestrate",
        "description": "Launch a closed-loop Orchestrator-mode swarm with automatic completion detection, synthesis report, conflict radar & next actions.",
        "inputSchema": {
            "type": "object",
            "required": ["goal"],
            "properties": {
                "goal": {"type": "string"},
                "agents": {"type": "array", "items": {"type": "string"}},
                "project": {"type": "string"},
                "lead_agent": {"type": "string"},
                "auto_merge": {"type": "boolean"},
                "verify_cmd": {"type": "string"},
            },
        },
    },
    {
        "name": "orca_converge",
        "description": "orca.converge.v1: inspect terminal team feedback/conflicts, cleanly --apply mergeable worktrees to main, or --continue next session.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "team_id": {"type": "string"},
                "apply": {"type": "boolean"},
                "continue_session": {"type": "boolean"},
                "prompt": {"type": "string"},
            },
        },
    },
    {
        "name": "orca_team_report",
        "description": "Get the synthesized Orchestrator report, worker diffs, conflict radar and recommended next actions for a team.",
        "inputSchema": {"type": "object", "properties": {"team_id": {"type": "string"}}},
    },
    {
        "name": "orca_merge_team",
        "description": "Smart-publish all completed clean/disjoint branches of a team onto main.",
        "inputSchema": {
            "type": "object",
            "required": ["team_id"],
            "properties": {"team_id": {"type": "string"}, "force": {"type": "boolean"}},
        },
    },
]


def _resolve_sandboxed_cwd(cwd: str) -> Path:
    """Restrict fast_* MCP tools inside LAYERFS_WORKSPACE when running inside an agent workspace."""
    ws_env = os.environ.get("LAYERFS_WORKSPACE", "").strip()
    target = Path(cwd or ws_env or os.getcwd()).resolve()
    if ws_env:
        ws_root = Path(ws_env).resolve()
        if target != ws_root and ws_root not in target.parents:
            raise ValueError(f"cwd escapes LAYERFS_WORKSPACE boundary: {target} not under {ws_root}")
    return target


def _fast_batch_search(queries: list[str], cwd: str, glob_pat: str = "") -> dict[str, Any]:
    root = _resolve_sandboxed_cwd(cwd)
    patterns = [(q, re.compile(q, re.MULTILINE)) for q in queries[:10] if q]
    hits: dict[str, list[str]] = {q: [] for q, _ in patterns}
    skip = {".git", ".tmp", ".cache", "node_modules", "__pycache__"}

    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if d not in skip]
        for fn in filenames:
            if glob_pat and not fnmatch.fnmatch(fn, glob_pat):
                continue
            fp = Path(dirpath) / fn
            try:
                if fp.stat().st_size > 512 * 1024:
                    continue
                txt = fp.read_text(encoding="utf-8", errors="ignore")
            except OSError:
                continue
            rel = str(fp.relative_to(root))
            for q, rx in patterns:
                if len(hits[q]) >= 15:
                    continue
                for m in rx.finditer(txt):
                    line_no = txt.count("\n", 0, m.start()) + 1
                    line_start = txt.rfind("\n", 0, m.start()) + 1
                    line_end = txt.find("\n", m.end())
                    line_txt = txt[line_start : (line_end if line_end >= 0 else len(txt))].strip()[:120]
                    hits[q].append(f"{rel}:{line_no}: {line_txt}")
                    if len(hits[q]) >= 15:
                        break
    return {"ok": True, "root": str(root), "results": hits}


def _run_one_check(cmd: str, cwd: str, timeout_s: int) -> dict[str, Any]:
    proc = subprocess.Popen(
        ["bash", "-lc", cmd],
        cwd=cwd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        start_new_session=True,
    )
    try:
        out, _ = proc.communicate(timeout=timeout_s)
        code = proc.returncode
    except subprocess.TimeoutExpired:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except OSError:
            proc.kill()
        out, _ = proc.communicate()
        code = 124
    if code == 0:
        return {"cmd": cmd, "ok": True, "code": 0}
    tail = "\n".join((out or "").splitlines()[-40:])[-2400:]
    return {"cmd": cmd, "ok": False, "code": code, "tail": tail}


def _fast_run_checks(commands: list[str], cwd: str, timeout_s: int = 30) -> dict[str, Any]:
    work = str(_resolve_sandboxed_cwd(cwd))
    cmds = [c for c in commands[:6] if c.strip()]
    results: list[dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=min(6, max(1, len(cmds)))) as pool:
        futs = [pool.submit(_run_one_check, c, work, min(max(timeout_s, 3), 120)) for c in cmds]
        for fut in futs:
            results.append(fut.result())
    return {"ok": all(r["ok"] for r in results), "checks": results}


def handle_tool_call(name: str, args: dict[str, Any]) -> dict[str, Any]:
    from .orchestrator import OrcaOrchestrator

    orca = OrcaOrchestrator()
    env_proj = os.environ.get("LAYERFS_PROJECT", "")
    env_branch = os.environ.get("LAYERFS_BRANCH", "")
    env_team = os.environ.get("ORCA_TEAM", "")
    env_agent = os.environ.get("ORCA_AGENT", "agent")
    env_session = os.environ.get("ORCA_SESSION", "")
    env_ws = os.environ.get("LAYERFS_WORKSPACE", os.getcwd())

    if name == "layerfs_status":
        return orca.store.summary()
    if name == "layerfs_diff":
        return orca.store.diff_workspace(args.get("project") or env_proj, args.get("branch") or env_branch)
    if name == "layerfs_checkpoint":
        return orca.store.checkpoint(
            args.get("project") or env_proj,
            args.get("branch") or env_branch,
            message=args.get("message") or "mcp checkpoint",
            author=env_agent,
        )
    if name == "layerfs_publish":
        return orca.store.publish(
            args.get("project") or env_proj,
            args.get("branch") or env_branch,
            force=bool(args.get("force", False)),
            author=env_agent,
        )
    if name == "orca_board_list":
        tid = args.get("team_id") or env_team
        if tid:
            team = orca.board.get_team(tid)
            return {"ok": team is not None, "team": team, "cursor": orca.board.fast_summary()["cursor"]}
        return orca.board.fast_summary()
    if name == "orca_board_claim":
        return orca.board.claim_task(
            team_id=args.get("team_id") or env_team,
            task_id=args["task_id"],
            actor=env_agent,
            seen_cursor=args.get("seen_cursor"),
        )
    if name == "orca_board_complete":
        return orca.complete_task(
            team_id=args.get("team_id") or env_team,
            task_id=args["task_id"],
            summary=args.get("summary", ""),
            failed=bool(args.get("failed", False)),
            seen_cursor=args.get("seen_cursor"),
        )
    if name == "orca_bus_say":
        return orca.say(args["body"], poke=bool(args.get("poke", False)))
    if name == "orca_bus_dm":
        return orca.dm(args["to"], args["body"], poke=bool(args.get("poke", False)))
    if name == "orca_bus_handoff":
        return orca.handoff(args["to"], args["body"])
    if name == "orca_bus_inbox":
        return {"ok": True, "messages": orca.inbox(limit=int(args.get("limit", 20)))}
    if name == "memory_search":
        return {
            "ok": True,
            "memories": orca.memory.search(
                query=args.get("query", ""),
                project=env_proj,
                agent=env_agent,
                limit=int(args.get("limit", 12)),
            ),
        }
    if name == "memory_save":
        saved = orca.memory.save(
            text=args["text"],
            kind=args.get("kind", "fact"),
            scope=args.get("scope", ""),
            project=env_proj,
            origin="agent",
            pinned=bool(args.get("pinned", False)),
        )
        return {"ok": True, "memory": saved}
    if name == "fast_batch_search":
        return _fast_batch_search(args.get("queries") or [], cwd=args.get("cwd") or env_ws, glob_pat=args.get("glob", ""))
    if name == "fast_run_checks":
        return _fast_run_checks(args.get("commands") or [], cwd=args.get("cwd") or env_ws, timeout_s=int(args.get("timeout_s", 30)))
    if name == "datafusion_sql":
        return orca.sql(args["sql"], limit=int(args.get("limit", 100)))
    if name == "fast_trigram_search":
        return orca.fast_search(args["query"], kind=args.get("kind", ""), limit=int(args.get("limit", 20)))
    if name == "orca_history_view":
        return orca.history_view(project=args.get("project", env_proj), branch=args.get("branch", ""), limit=int(args.get("limit", 25)))
    if name == "orca_work_from":
        return orca.work_from(
            project=args["project"],
            point=args["point"],
            agent=args.get("agent", ""),
            task=args.get("task", ""),
            dry_run=bool(args.get("dry_run", False)),
        )
    if name == "orca_reap":
        return orca.reap(dry_run=bool(args.get("dry_run", False)), reap_all_idle=bool(args.get("reap_all_idle", False)))
    if name == "layerfs_cache_stats":
        return orca.store.cache.stats()
    if name == "orca_list_agents":
        return {"ok": True, "agents": orca.installed_agents(), "subscribed": orca.subscribed_agents()}
    if name == "orca_worker_start":
        return orca.worker_start(
            spec=args["spec"],
            agent=args.get("agent", "auto"),
            project=args.get("project", env_proj),
            from_branch=args.get("from_branch", env_branch),
            parent_session=env_session,
        )
    if name == "layerfs_health":
        from .maintenance import StoreMaintainer
        return StoreMaintainer(orca.store).health_check()
    if name == "layerfs_gc":
        from .maintenance import StoreMaintainer
        return StoreMaintainer(orca.store).run_gc(
            dry_run=bool(args.get("dry_run", True)),
            keep_history=bool(args.get("keep_history", True)),
        )
    if name == "layerfs_conflict_radar":
        from .merge_engine import MergeEngine
        return MergeEngine(orca.store).analyze_conflict_radar(args.get("project") or env_proj)
    if name == "layerfs_smart_publish":
        from .merge_engine import MergeEngine
        return MergeEngine(orca.store).smart_publish(
            args.get("project") or env_proj,
            args.get("branch") or env_branch,
            force=bool(args.get("force", False)),
            author=env_agent,
        )
    if name == "orca_orchestrate":
        return orca.orchestrate(
            goal=args["goal"],
            agents=args.get("agents") or ["auto"],
            project=args.get("project") or env_proj,
            lead_agent=args.get("lead_agent", ""),
            auto_merge=bool(args.get("auto_merge", False)),
            verify_cmd=args.get("verify_cmd", ""),
        )
    if name == "orca_converge":
        tid = args.get("team_id") or env_team
        if not tid:
            active = orca.board.fast_summary(limit_teams=1).get("active_team")
            tid = active["team_id"] if active else ""
        return orca.converge(
            tid,
            apply=bool(args.get("apply", False)),
            continue_session=bool(args.get("continue_session", False)),
            prompt=args.get("prompt", ""),
        )
    if name == "orca_team_report":
        return orca.team_report(args.get("team_id") or env_team)
    if name == "orca_merge_team":
        return orca.merge_team(args["team_id"], force=bool(args.get("force", False)))

    raise KeyError(f"unknown tool: {name}")


def serve_stdio() -> int:
    """Run JSON-RPC 2.0 MCP server over stdin/stdout (newline-delimited JSON)."""
    for raw in sys.stdin:
        line = raw.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
        except Exception:
            continue
        req_id = req.get("id")
        method = req.get("method", "")
        params = req.get("params") or {}

        # Notifications have no id -> no reply
        if req_id is None and method.startswith("notifications/"):
            continue

        try:
            if method == "initialize":
                result = {
                    "protocolVersion": params.get("protocolVersion") or "2024-11-05",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "orca-hub", "version": "0.7.0"},
                    "instructions": (
                        "Unified Orca × LayerFS-Arrow MCP hub: use layerfs_* for zero-copy checkpoints/publish, "
                        "orca_board_* for DAG task coordination with seen_cursor freshness gate, orca_bus_* for "
                        "inter-agent messaging/handoff, memory_* for shared cross-agent memory, and fast_* for "
                        "batched workspace search and parallel verification."
                    ),
                }
            elif method == "ping":
                result = {}
            elif method == "tools/list":
                result = {"tools": TOOLS_SPEC}
            elif method == "tools/call":
                tname = params.get("name", "")
                targs = params.get("arguments") or {}
                if isinstance(targs, str):
                    targs = json.loads(targs)
                ans = handle_tool_call(tname, targs)
                text = json.dumps(ans, ensure_ascii=False, indent=2)
                if len(text) > OUT_CAP:
                    text = text[:OUT_CAP] + f"\n... [truncated {len(text) - OUT_CAP} bytes]"
                result = {
                    "content": [{"type": "text", "text": text}],
                    "isError": isinstance(ans, dict) and ans.get("ok") is False and not ans.get("held"),
                }
            else:
                resp = {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32601, "message": f"Method not found: {method}"}}
                sys.stdout.write(json.dumps(resp, ensure_ascii=False) + "\n")
                sys.stdout.flush()
                continue

            resp = {"jsonrpc": "2.0", "id": req_id, "result": result}
        except Exception as exc:
            resp = {"jsonrpc": "2.0", "id": req_id, "error": {"code": -32000, "message": str(exc)}}

        sys.stdout.write(json.dumps(resp, ensure_ascii=False) + "\n")
        sys.stdout.flush()
    return 0
