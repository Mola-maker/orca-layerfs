"""Unified CLI for `orca-hub` (multi-agent orchestrator) and `layerfs-arrow` (columnar LayerFS)."""

from __future__ import annotations

import argparse
import json
import os
import shlex
import subprocess
import sys
from typing import Any

from .agentenv import AGENT_ENV_SPECS, inspect_agent_auth
from .maintenance import StoreMaintainer
from .merge_engine import MergeEngine
from .orchestrator import OrcaOrchestrator
from .user_ui import build_doctor_report, render_doctor, render_overview


def _out(obj: Any) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2))


def main(argv: list[str] | None = None) -> int:
    default_project = os.environ.get("LAYERFS_PROJECT", "")
    default_branch = os.environ.get("LAYERFS_BRANCH", "")
    default_team = os.environ.get("ORCA_TEAM", "")
    parser = argparse.ArgumentParser(
        prog="orca-hub",
        description="Orca × LayerFS-Arrow: High-performance multi-agent orchestrator & columnar layered filesystem",
        epilog=(
            "Quick start: orca-hub overview | orca-hub doctor | orca-hub dispatch --help\n"
            "Inside an agent session, diff/checkpoint/publish/revert default to "
            "LAYERFS_PROJECT and LAYERFS_BRANCH."
        ),
    )
    sub = parser.add_subparsers(dest="cmd", required=True)

    # Human-friendly read-only views (JSON remains available for automation).
    p_overview = sub.add_parser("overview", help="Terminal dashboard with sessions, storage, DAG, and next actions")
    p_overview.add_argument("--project", default=default_project)
    p_overview.add_argument("--branch", default=default_branch)
    p_overview.add_argument("--json", action="store_true", help="Emit the stable HUD JSON payload")

    p_doctor = sub.add_parser("doctor", help="Check runtime, storage, sessions, and compaction health")
    p_doctor.add_argument("--project", default=default_project)
    p_doctor.add_argument("--branch", default=default_branch)
    p_doctor.add_argument("--json", action="store_true", help="Emit a machine-readable health report")

    p_login = sub.add_parser("login", help="Run the official interactive login flow for a coding agent")
    p_login.add_argument("agent", help="Agent key: claude, codex, kimi, agy, opencode, cursor-agent, pi, mcode, grok")

    # HUD / status
    p_hud = sub.add_parser("hud", help="Fast unified JSON snapshot for Orca widget")
    p_hud.add_argument("--telemetry", action="store_true", help="Also append batch to Arrow IPC telemetry")

    p_ls = sub.add_parser("list", help="List all active terminal sessions")
    p_ls.add_argument("--no-dirty", action="store_true")

    # Spawn single agent
    p_spawn = sub.add_parser("spawn", help="Launch an agent in an isolated LayerFS branch + tmux session")
    p_spawn.add_argument("--agent", required=True, help="Agent key: claude, codex, kimi, agy, opencode, cursor-agent, pi, mcode, grok, bash")
    p_spawn.add_argument("--project", default=default_project, help="LayerFS project name (defaults to LAYERFS_PROJECT)")
    p_spawn.add_argument("--branch", default="", help="Branch name (auto-forked if omitted)")
    p_spawn.add_argument("--from", dest="from_branch", default="main")
    p_spawn.add_argument("--task", default="", help="Initial prompt / task")
    p_spawn.add_argument("--cwd", default="", help="Working directory when not using a LayerFS project")
    p_spawn.add_argument("--allow-unauth", action="store_true", help="Bypass BYOS subscription preflight check")

    sub.add_parser("agents", help="List all coding agents with BYOS subscription / BYOK API-key readiness")

    p_ws = sub.add_parser("worker-start", help="Orca-style agent-spawns-agent worker launcher with parent callback")
    p_ws.add_argument("--agent", default="auto", help="Target subscribed agent key or 'auto'")
    p_ws.add_argument("--spec", required=True, help="Task specification for the child worker")
    p_ws.add_argument("--project", default=default_project)
    p_ws.add_argument("--from", dest="from_branch", default="")
    p_ws.add_argument("--parent", default="", help="Parent session/agent to report back to")
    p_ws.add_argument("--allow-unauth", action="store_true")

    # Parallel multi-agent fanout
    p_fan = sub.add_parser("fanout", help="Launch multiple agents simultaneously with the same task")
    p_fan.add_argument("--agents", required=True, help="Comma-separated agents, e.g. claude,codex,kimi")
    p_fan.add_argument("--project", default=default_project, help="LayerFS project name (defaults to LAYERFS_PROJECT)")
    p_fan.add_argument("--from", dest="from_branch", default="main")
    p_fan.add_argument("--task", default="", help="Shared task / prompt for all launched agents")
    p_fan.add_argument("--cwd", default="", help="Working directory when not using a LayerFS project")

    # Auto-decomposing DAG squad dispatch
    p_disp = sub.add_parser("dispatch", help="Auto-split a goal into a DAG Task Board and launch Wave 1 (or --plan-only)")
    p_disp.add_argument("--goal", required=True, help="High-level goal to decompose across agents")
    p_disp.add_argument("--agents", required=True, help="Comma-separated agents, e.g. claude,codex,kimi")
    p_disp.add_argument("--project", default=default_project, help="LayerFS project name (defaults to LAYERFS_PROJECT)")
    p_disp.add_argument("--from", dest="from_branch", default="main")
    p_disp.add_argument("--planner", default="fast", help="fast (default <1ms) | agy | claude | codex")
    p_disp.add_argument("--plan-only", action="store_true", help="Create DAG plan on board without launching yet")
    p_disp.add_argument("--cwd", default="")

    # Closed-loop Orchestrator Mode & Converge (`orca.converge.v1`)
    p_orch = sub.add_parser("orchestrate", help="Closed-loop Orchestrator mode: dispatch swarm, watch completion, synthesize feedback & next actions")
    p_orch.add_argument("--goal", required=True)
    p_orch.add_argument("--agents", default="auto", help="Comma-separated agents or 'auto'")
    p_orch.add_argument("--project", default=default_project)
    p_orch.add_argument("--from", dest="from_branch", default="main")
    p_orch.add_argument("--lead", default="", help="Optional Lead Agent key (auto|kimi|pi|agy|none) to wake on completion")
    p_orch.add_argument("--auto-merge", action="store_true", help="Auto smart-publish clean/disjoint branches on completion")
    p_orch.add_argument("--verify-cmd", default="", help="Optional shell command to run after swarm completes")
    p_orch.add_argument("--plan-only", action="store_true")
    p_orch.add_argument("--watch", action="store_true", help="Stay attached until all tasks finish and print report")
    p_orch.add_argument("--cwd", default="")

    p_conv = sub.add_parser("converge", help="orca.converge.v1: inspect terminal team feedback/conflicts, --apply clean merge, or --continue next session")
    p_conv.add_argument("team_id", nargs="?", default=default_team)
    p_conv.add_argument("--apply", action="store_true", help="Smart-publish clean/disjoint worktrees to main (refuses on conflict/failure)")
    p_conv.add_argument("--continue", dest="continue_session", action="store_true", help="Continue next session using backend next_action.prompt")
    p_conv.add_argument("--prompt", default="", help="Optional override prompt for --continue")

    p_sup = sub.add_parser("supervise", help="Run 1 supervisor tick (or --watch) for active orchestrated teams")
    p_sup.add_argument("team_id", nargs="?", default="")
    p_sup.add_argument("--watch", action="store_true")
    p_sup.add_argument("--interval", type=float, default=4.0)

    p_rep = sub.add_parser("report", help="Show Orchestrator synthesis report & recommended next actions")
    p_rep.add_argument("team_id", nargs="?", default=default_team)
    p_rep.add_argument("--json", action="store_true")

    p_mt = sub.add_parser("merge-team", help="Smart-publish all completed branches of a team onto main")
    p_mt.add_argument("team_id")
    p_mt.add_argument("--force", action="store_true")

    p_rt = sub.add_parser("review-team", help="Spawn a Lead Agent with the team's full synthesis report to review & drive Round 2")
    p_rt.add_argument("team_id")
    p_rt.add_argument("--agent", default="auto")
    p_rt.add_argument("--prompt", default="")

    # DAG Task Board controls
    p_board = sub.add_parser("board", help="Show active DAG Task Board and seen_cursor")
    p_board.add_argument("--team", default=default_team, help="Team id (defaults to ORCA_TEAM)")

    p_start_team = sub.add_parser("start-team", help="Start ready wave tasks of a planned team")
    p_start_team.add_argument("team_id")

    p_comp = sub.add_parser("complete", help="Complete a DAG task, checkpoint LayerFS, and unlock downstream waves")
    p_comp.add_argument("team_id")
    p_comp.add_argument("task_id")
    p_comp.add_argument("--summary", default="")
    p_comp.add_argument("--failed", action="store_true")
    p_comp.add_argument("--seen-cursor", type=int, default=None)

    # Tiered permission approval & cross-agent session carry
    p_allow = sub.add_parser("allow", help="Approve an ASK! permission dialog on a running session")
    p_allow.add_argument("session")

    p_deny = sub.add_parser("deny", help="Deny an ASK! permission dialog on a running session")
    p_deny.add_argument("session")

    p_carry = sub.add_parser("carry", help="Magpie-style cross-agent session conversion and resume")
    p_carry.add_argument("session")
    p_carry.add_argument("--to", dest="to_agent", required=True)
    p_carry.add_argument("--no-launch", action="store_true")

    # Shared cross-agent memory
    p_msearch = sub.add_parser("memory-search", help="Search shared cross-agent memory")
    p_msearch.add_argument("query", nargs="?", default="")
    p_msearch.add_argument("--project", default="")

    p_msave = sub.add_parser("memory-save", help="Save a shared cross-agent memory")
    p_msave.add_argument("text")
    p_msave.add_argument("--kind", default="fact")
    p_msave.add_argument("--scope", default="")
    p_msave.add_argument("--project", default="")
    p_msave.add_argument("--pinned", action="store_true")

    p_mforget = sub.add_parser("memory-forget", help="Archive a shared memory by id")
    p_mforget.add_argument("mem_id")

    # Unified stdio MCP server
    sub.add_parser("mcp", help="Run unified Orca x LayerFS-Arrow stdio MCP server")

    # Apache Arrow Inter-Agent Message Bus
    p_say = sub.add_parser("say", help="Broadcast a message to all teammates on the Arrow bus")
    p_say.add_argument("body")
    p_say.add_argument("--from", dest="sender", default="")
    p_say.add_argument("--team", default="")
    p_say.add_argument("--poke", action="store_true", help="Force tmux prompt delivery even if working")

    p_dm = sub.add_parser("dm", help="Direct-message a specific agent/session and wake it if idle")
    p_dm.add_argument("to")
    p_dm.add_argument("body")
    p_dm.add_argument("--from", dest="sender", default="")
    p_dm.add_argument("--team", default="")
    p_dm.add_argument("--poke", action="store_true")

    p_ho = sub.add_parser("handoff", help="Checkpoint LayerFS branch and hand off commit to a teammate")
    p_ho.add_argument("to")
    p_ho.add_argument("body")
    p_ho.add_argument("--session", default="")
    p_ho.add_argument("--from", dest="sender", default="")
    p_ho.add_argument("--poke", action="store_true")

    p_inb = sub.add_parser("inbox", help="Read incoming messages for this agent/session")
    p_inb.add_argument("--for", dest="for_agent", default="")
    p_inb.add_argument("--team", default="")
    p_inb.add_argument("--limit", type=int, default=20)

    p_bus = sub.add_parser("bus", help="View recent Arrow message bus feed")
    p_bus.add_argument("--limit", type=int, default=25)
    sub.add_parser("bus-compact", help="Compact hot Arrow IPC bus frames into ZSTD Parquet")

    # Session controls
    p_send = sub.add_parser("send", help="Send text or ^C to a running session")
    p_send.add_argument("session")
    p_send.add_argument("text")

    p_stop = sub.add_parser("stop", help="Stop a running session (checkpoints LayerFS first by default)")
    p_stop.add_argument("session")
    p_stop.add_argument("--no-checkpoint", action="store_true")

    p_scp = sub.add_parser("checkpoint-session", help="Checkpoint a session's LayerFS workspace")
    p_scp.add_argument("session")
    p_scp.add_argument("-m", "--message", default="")

    p_spub = sub.add_parser("publish-session", help="Publish a session's LayerFS branch to main")
    p_spub.add_argument("session")
    p_spub.add_argument("--force", action="store_true")

    # LayerFS subcommands
    p_init = sub.add_parser("init", help="Import a directory as a new LayerFS-Arrow project")
    p_init.add_argument("project")
    p_init.add_argument("source_dir")

    p_fork = sub.add_parser("fork", help="Instant O(1) fork of a LayerFS branch or historical commit")
    p_fork.add_argument("project")
    p_fork.add_argument("branch")
    p_fork.add_argument("--from", dest="from_branch", default="main")
    p_fork.add_argument("--from-commit", default="")
    p_fork.add_argument("--no-materialize", action="store_true")

    p_cp = sub.add_parser("checkpoint", help="Checkpoint a LayerFS branch workspace (context-aware)")
    p_cp.add_argument("project", nargs="?", default=default_project)
    p_cp.add_argument("branch", nargs="?", default=default_branch)
    p_cp.add_argument("-m", "--message", default="checkpoint")
    p_cp.add_argument("--author", default="user")

    p_diff = sub.add_parser("diff", help="Diff a LayerFS branch workspace against head (context-aware)")
    p_diff.add_argument("project", nargs="?", default=default_project)
    p_diff.add_argument("branch", nargs="?", default=default_branch)

    p_pub = sub.add_parser("publish", help="3-way conflict-checked publish of branch onto main (context-aware)")
    p_pub.add_argument("project", nargs="?", default=default_project)
    p_pub.add_argument("branch", nargs="?", default=default_branch)
    p_pub.add_argument("--force", action="store_true")
    p_pub.add_argument("--no-sync", action="store_true")

    p_rew = sub.add_parser("rewind", help="Rewind a branch to an earlier commit (context-aware)")
    p_rew.add_argument("project", nargs="?", default=default_project)
    p_rew.add_argument("branch", nargs="?", default=default_branch)
    p_rew.add_argument("commit")

    p_rev = sub.add_parser("revert", help="Smart revert: rewind to commit, discard dirty edits, or step back 1 commit")
    p_rev.add_argument("project", nargs="?", default=default_project)
    p_rev.add_argument("branch", nargs="?", default=default_branch)
    p_rev.add_argument("commit", nargs="?", default="")

    p_app = sub.add_parser("append", help="Append follow-up prompt to a worktree branch (wakes/resumes if stopped)")
    p_app.add_argument("project", nargs="?", default=default_project)
    p_app.add_argument("branch", nargs="?", default=default_branch)
    p_app.add_argument("prompt")
    p_app.add_argument("--agent", default="")

    p_res = sub.add_parser("resume", help="Ensure a live agent session is running on an existing worktree branch")
    p_res.add_argument("project", nargs="?", default=default_project)
    p_res.add_argument("branch", nargs="?", default=default_branch)
    p_res.add_argument("--agent", default="")

    p_gr = sub.add_parser("graph", help="Output live Worktree Trajectory Graph JSON")
    p_gr.add_argument("--project", default=default_project)

    p_hist = sub.add_parser("history", help="Show commit history from Apache Arrow/Parquet ledger")
    p_hist.add_argument("--project", default=default_project or None)
    p_hist.add_argument("--branch", default=None)
    p_hist.add_argument("--limit", type=int, default=20)

    sub.add_parser("status", help="Show LayerFS-Arrow store summary & dedup ratio")
    sub.add_parser("compact-telemetry", help="Compact hot Arrow IPC telemetry into ZSTD Parquet")

    p_sql = sub.add_parser("sql", help="Run Apache DataFusion 55 SQL over LayerFS Arrow/Parquet tables")
    p_sql.add_argument("query", help="SQL query (tables: commits, blobs, bus, telemetry, manifest, docs)")
    p_sql.add_argument("--limit", type=int, default=100)

    p_idx = sub.add_parser("index", help="Build mmap Arrow Feather trigram + Bloom search index")
    p_idx.add_argument("--project", default=default_project)

    p_src = sub.add_parser("search", help="Sub-5ms Arrow trigram + Bloom search across code and bus")
    p_src.add_argument("query")
    p_src.add_argument("--kind", default="", choices=["", "code", "bus"])
    p_src.add_argument("--limit", type=int, default=20)

    p_cache = sub.add_parser("cache", help="Inspect, compact, or clear LayerFS LRU memory cache & history")
    p_cache.add_argument("action", nargs="?", default="stats", choices=["stats", "events", "compact", "clear"])
    p_cache.add_argument("--limit", type=int, default=25)

    p_reap = sub.add_parser("reap", help="Run Android-15-safe Agent Lifecycle GC sweep & phantom budget check")
    p_reap.add_argument("--dry-run", action="store_true")
    p_reap.add_argument("--all-idle", action="store_true")

    p_hv = sub.add_parser("history-view", help="Unified Coder Ledger: commits, live+archived sessions, cache history & bus")
    p_hv.add_argument("--project", default=default_project)
    p_hv.add_argument("--branch", default=default_branch)
    p_hv.add_argument("--limit", type=int, default=25)

    p_wf = sub.add_parser("work-from", help="Fork a fresh worktree & launch agent from ANY commit, branch, or archived session")
    p_wf.add_argument("project")
    p_wf.add_argument("point", help="Commit ID/prefix, branch name, or archived session/archive ID")
    p_wf.add_argument("--agent", default="")
    p_wf.add_argument("--branch", default="")
    p_wf.add_argument("--task", default="")
    p_wf.add_argument("--dry-run", action="store_true")

    # Store Maintenance & Line-Level 3-Way Merge Engine (v0.7)
    sub.add_parser("health", help="Audit LayerFS refs, Arrow manifests, packfile bounds, delta chains & WAL")

    p_gc = sub.add_parser("gc", help="Crash-safe physical packfile compaction & orphan blob/manifest GC")
    p_gc.add_argument("--dry-run", action="store_true", help="Plan GC without mutating packfiles")
    p_gc.add_argument("--prune-history", action="store_true", help="Keep only active branch head & base commits")

    p_delb = sub.add_parser("delete-branch", help="Safely delete a non-main LayerFS branch ref and workspace")
    p_delb.add_argument("project")
    p_delb.add_argument("branch")
    p_delb.add_argument("--force", action="store_true", help="Delete even if an active tmux session uses this branch")

    p_dc = sub.add_parser("diff-commits", help="Diff two LayerFS commits with line-level stats")
    p_dc.add_argument("commit_a")
    p_dc.add_argument("commit_b")
    p_dc.add_argument("--patch", action="store_true")

    p_rad = sub.add_parser("conflict-radar", help="Predict branch-vs-main & cross-branch file/line conflicts before publish")
    p_rad.add_argument("project", nargs="?", default=default_project)

    p_sp = sub.add_parser("smart-publish", help="Line-level 3-way auto-merge publish of branch onto main (context-aware)")
    p_sp.add_argument("project", nargs="?", default=default_project)
    p_sp.add_argument("branch", nargs="?", default=default_branch)
    p_sp.add_argument("--force", action="store_true")
    p_sp.add_argument("--no-sync", action="store_true")

    args = parser.parse_args(argv)
    orca = OrcaOrchestrator()

    try:
        if args.cmd == "overview":
            snapshot = orca.hud()
            if args.json:
                _out(snapshot)
            else:
                print(render_overview(snapshot, project=args.project, branch=args.branch))
        elif args.cmd == "doctor":
            report = build_doctor_report(orca, project=args.project, branch=args.branch)
            if args.json:
                _out(report)
            else:
                print(render_doctor(report))
            return 0 if report["ok"] else 1
        elif args.cmd == "login":
            spec = AGENT_ENV_SPECS.get(args.agent)
            if not spec:
                _out({"ok": False, "error": f"Unknown agent '{args.agent}'", "supported": sorted(AGENT_ENV_SPECS)})
                return 1
            auth = inspect_agent_auth(args.agent)
            if auth["authenticated"]:
                print(f"[orca-hub] {args.agent} is already authenticated ({auth['auth_kind']}: {auth['source']}).")
                return 0
            login_cmd = spec.get("login_cmd", f"{args.agent} login")
            print(f"[orca-hub] Launching official login flow: {login_cmd}")
            res = subprocess.run(shlex.split(login_cmd))
            return int(res.returncode)
        elif args.cmd == "hud":
            _out(orca.hud(log_telemetry=args.telemetry))
        elif args.cmd == "list":
            _out(orca.list_sessions(include_dirty=not args.no_dirty))
        elif args.cmd == "spawn":
            _out(orca.spawn(
                agent=args.agent,
                project=args.project,
                branch=args.branch,
                from_branch=args.from_branch,
                task=args.task,
                cwd=args.cwd,
                allow_unauth=args.allow_unauth,
            ))
        elif args.cmd == "agents":
            _out({"ok": True, "agents": orca.installed_agents(), "subscribed": orca.subscribed_agents()})
        elif args.cmd == "worker-start":
            _out(orca.worker_start(
                spec=args.spec,
                agent=args.agent,
                project=args.project,
                from_branch=args.from_branch,
                parent_session=args.parent,
                allow_unauth=args.allow_unauth,
            ))
        elif args.cmd == "fanout":
            _out(orca.fanout(
                agents=args.agents.split(","),
                project=args.project,
                from_branch=args.from_branch,
                task=args.task,
                cwd=args.cwd,
            ))
        elif args.cmd == "mcp":
            from .mcp_server import serve_stdio
            return serve_stdio()
        elif args.cmd == "dispatch":
            _out(orca.dispatch(
                goal=args.goal,
                agents=args.agents.split(","),
                project=args.project,
                from_branch=args.from_branch,
                cwd=args.cwd,
                planner=args.planner,
                plan_only=args.plan_only,
            ))
        elif args.cmd == "orchestrate":
            _out(orca.orchestrate(
                goal=args.goal,
                agents=args.agents.split(","),
                project=args.project,
                from_branch=args.from_branch,
                cwd=args.cwd,
                plan_only=args.plan_only,
                lead_agent=args.lead,
                auto_merge=args.auto_merge,
                verify_cmd=args.verify_cmd,
                watch=args.watch,
            ))
        elif args.cmd == "converge":
            tid = args.team_id
            if not tid:
                active = orca.board.fast_summary(limit_teams=1).get("active_team")
                tid = active["team_id"] if active else ""
            res = orca.converge(
                tid,
                apply=args.apply,
                continue_session=args.continue_session,
                prompt=args.prompt,
            )
            _out(res)
            return 0 if res.get("ok") else 1
        elif args.cmd == "supervise":
            _out(orca.supervise(team_id=args.team_id, watch=args.watch, interval_s=args.interval))
        elif args.cmd == "report":
            from .supervisor import render_team_report
            rep = orca.team_report(args.team_id)
            if args.json or not rep.get("ok"):
                _out(rep)
            else:
                print(render_team_report(rep))
        elif args.cmd == "merge-team":
            res = orca.merge_team(args.team_id, force=args.force)
            _out(res)
            return 0 if res.get("ok") else 1
        elif args.cmd == "review-team":
            _out(orca.review_team(args.team_id, agent=args.agent, prompt=args.prompt))
        elif args.cmd == "board":
            _out(orca.board.get_team(args.team) if args.team else orca.board.fast_summary())
        elif args.cmd == "start-team":
            _out(orca.start_team(args.team_id))
        elif args.cmd == "complete":
            _out(orca.complete_task(
                team_id=args.team_id,
                task_id=args.task_id,
                summary=args.summary,
                failed=args.failed,
                seen_cursor=args.seen_cursor,
            ))
        elif args.cmd == "allow":
            _out(orca.allow_session(args.session))
        elif args.cmd == "deny":
            _out(orca.deny_session(args.session))
        elif args.cmd == "carry":
            _out(orca.carry_session(args.session, to_agent=args.to_agent, launch=not args.no_launch))
        elif args.cmd == "memory-search":
            _out(orca.memory.search(query=args.query, project=args.project))
        elif args.cmd == "memory-save":
            _out(orca.memory.save(text=args.text, kind=args.kind, scope=args.scope, project=args.project, pinned=args.pinned))
        elif args.cmd == "memory-forget":
            _out(orca.memory.forget(args.mem_id))
        elif args.cmd == "say":
            _out(orca.say(args.body, sender=args.sender, team_id=args.team, poke=args.poke))
        elif args.cmd == "dm":
            _out(orca.dm(args.to, args.body, sender=args.sender, team_id=args.team, poke=args.poke))
        elif args.cmd == "handoff":
            _out(orca.handoff(args.to, args.body, session=args.session, sender=args.sender, poke=args.poke))
        elif args.cmd == "inbox":
            _out(orca.inbox(for_agent=args.for_agent, team_id=args.team, limit=args.limit))
        elif args.cmd == "bus":
            _out(orca.bus.read_all(limit=args.limit))
        elif args.cmd == "bus-compact":
            _out(orca.bus.compact())
        elif args.cmd == "send":
            _out(orca.send_input(args.session, args.text))
        elif args.cmd == "stop":
            _out(orca.stop_session(args.session, checkpoint_first=not args.no_checkpoint))
        elif args.cmd == "checkpoint-session":
            _out(orca.checkpoint_session(args.session, message=args.message))
        elif args.cmd == "publish-session":
            _out(orca.publish_session(args.session, force=args.force))
        elif args.cmd == "init":
            _out(orca.store.init_project(args.project, args.source_dir))
        elif args.cmd == "fork":
            _out(orca.store.fork_branch(
                args.project,
                args.branch,
                from_branch=args.from_branch,
                materialize=not args.no_materialize,
                from_commit=args.from_commit or None,
            ))
        elif args.cmd == "checkpoint":
            _out(orca.store.checkpoint(args.project, args.branch, message=args.message, author=args.author))
        elif args.cmd == "diff":
            _out(orca.store.diff_workspace(args.project, args.branch))
        elif args.cmd == "publish":
            _out(orca.store.publish(args.project, args.branch, force=args.force, sync_source=not args.no_sync))
        elif args.cmd == "rewind":
            _out(orca.store.rewind(args.project, args.branch, args.commit))
        elif args.cmd == "revert":
            _out(orca.store.revert(args.project, args.branch, commit_id=args.commit))
        elif args.cmd == "append":
            _out(orca.append_prompt_to_branch(args.project, args.branch, args.prompt, agent=args.agent))
        elif args.cmd == "resume":
            _out(orca.resume_branch(args.project, args.branch, agent=args.agent))
        elif args.cmd == "graph":
            _out(orca.build_worktree_graph(orca.list_sessions(include_dirty=False), project=args.project))
        elif args.cmd == "history":
            _out(orca.store.history(project=args.project, branch=args.branch, limit=args.limit))
        elif args.cmd == "status":
            _out(orca.store.summary())
        elif args.cmd == "compact-telemetry":
            _out(orca.telemetry.compact())
        elif args.cmd == "sql":
            _out(orca.sql(args.query, limit=args.limit))
        elif args.cmd == "index":
            _out(orca.build_search_index(project=args.project))
        elif args.cmd == "search":
            _out(orca.fast_search(args.query, kind=args.kind, limit=args.limit))
        elif args.cmd == "cache":
            if args.action == "clear":
                _out(orca.store.cache.clear())
            elif args.action == "compact":
                _out(orca.store.cache.compact_ledger())
            elif args.action == "events":
                _out(orca.store.cache.recent_events(limit=args.limit))
            else:
                _out(orca.store.cache.stats())
        elif args.cmd == "reap":
            _out(orca.reap(dry_run=args.dry_run, reap_all_idle=args.all_idle))
        elif args.cmd == "history-view":
            _out(orca.history_view(project=args.project, branch=args.branch, limit=args.limit))
        elif args.cmd == "work-from":
            _out(orca.work_from(
                project=args.project,
                point=args.point,
                agent=args.agent,
                new_branch=args.branch,
                task=args.task,
                dry_run=args.dry_run,
            ))
        elif args.cmd == "health":
            res = StoreMaintainer(orca.store).health_check()
            _out(res)
            return 0 if res["ok"] else 1
        elif args.cmd == "gc":
            _out(StoreMaintainer(orca.store).run_gc(dry_run=args.dry_run, keep_history=not args.prune_history))
        elif args.cmd == "delete-branch":
            sessions = orca.list_sessions(include_dirty=False)
            _out(StoreMaintainer(orca.store).delete_branch(
                args.project,
                args.branch,
                force=args.force,
                active_sessions=sessions,
            ))
        elif args.cmd == "diff-commits":
            _out(MergeEngine(orca.store).diff_commits(args.commit_a, args.commit_b, include_patch=args.patch))
        elif args.cmd == "conflict-radar":
            _out(MergeEngine(orca.store).analyze_conflict_radar(args.project))
        elif args.cmd == "smart-publish":
            _out(MergeEngine(orca.store).smart_publish(
                args.project,
                args.branch,
                force=args.force,
                sync_source=not args.no_sync,
            ))
        return 0
    except Exception as exc:
        _out({"ok": False, "error": str(exc)})
        return 1


if __name__ == "__main__":
    sys.exit(main())
