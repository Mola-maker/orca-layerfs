"""Closed-Loop Swarm Supervisor & Orchestrator Mode (`supervisor.py`).

Solves the fire-and-forget multi-agent swarm gap with zero extra Android 15
phantom-process overhead:
- Watches active orchestrated teams (both passively inside `hud()` ticks and
  explicitly via `orca-hub supervise [--watch]`).
- Automatically detects worker completion when a worker calls `complete`, exits
  its tmux session cleanly, or settles `idle` with new commits / dirty edits /
  bus output, auto-checkpointing its LayerFS branch and advancing downstream waves.
- Synthesizes a structured end-of-swarm report: per-worker file diffs, Arrow Bus
  findings, `MergeEngine` Conflict Radar (`clean` / `auto_mergeable` / `conflict`),
  optional auto-merge (`smart_publish`), optional verification check, optional
  Lead Agent review wakeup, Android notification (`omalauncher notify`), and
  concrete 1-tap Next Actions (`merge-team`, `review-team`, `followup`, `reap`).
"""

from __future__ import annotations

import os
import shutil
import subprocess
import time
from pathlib import Path
from typing import Any

from .arrow_store import _atomic_write_bytes, _now_ms

IDLE_COMPLETE_SECS = 18
MIN_RUN_SECS = 12
EXITED_GRACE_SECS = 5


def _send_phone_notification(title: str, body: str) -> bool:
    """Best-effort Android notification via `omalauncher notify` (non-blocking)."""
    if os.environ.get("ORCA_NO_NOTIFY") == "1":
        return False
    bin_path = shutil.which("omalauncher")
    if not bin_path:
        return False
    try:
        subprocess.Popen(
            [bin_path, "notify", "--", title[:80], body[:220]],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        return True
    except Exception:
        return False


def _extract_worker_summary(
    task: dict[str, Any],
    bus_msgs: list[dict[str, Any]],
    session: dict[str, Any] | None,
    diff_info: dict[str, Any] | None,
) -> str:
    """Build a concise human-readable deliverable summary for a finished worker."""
    if task.get("summary"):
        return str(task["summary"]).strip()[:200]

    agent = str(task.get("agent") or "")
    sid = str(task.get("session_id") or "")
    # Prefer the latest non-plan bus message authored by this worker
    for m in bus_msgs:
        sender = str(m.get("sender") or "")
        s_agent = str(m.get("sender_agent") or "")
        if m.get("kind") != "plan" and (sender in (agent, sid) or s_agent == agent):
            body = " ".join(str(m.get("body") or "").split())
            if body:
                return body[:180]

    parts: list[str] = []
    if diff_info:
        a = len(diff_info.get("added") or [])
        m = len(diff_info.get("modified") or [])
        d = len(diff_info.get("deleted") or [])
        if a or m or d:
            parts.append(f"+{a} ~{m} -{d} files")
    if session:
        last_line = " ".join(str(session.get("last_line") or "").split())
        if last_line:
            parts.append(last_line[:120])
    return " | ".join(parts) if parts else "worker finished"


class SwarmSupervisor:
    """Closed-loop supervisor for Orchestrator-mode multi-agent swarms."""

    def __init__(self, orca: Any) -> None:
        self.orca = orca
        self.reports_dir = Path(orca.home) / "board" / "reports"
        self.reports_dir.mkdir(parents=True, exist_ok=True)
        self._tick_stamp_path = Path(orca.home) / "board" / ".last_supervisor_tick"

    def _should_run_passive_tick(self, min_interval_s: float = 3.0) -> bool:
        try:
            if self._tick_stamp_path.exists():
                age = time.time() - self._tick_stamp_path.stat().st_mtime
                if age < min_interval_s:
                    return False
        except OSError:
            pass
        try:
            self._tick_stamp_path.parent.mkdir(parents=True, exist_ok=True)
            self._tick_stamp_path.write_text(str(_now_ms()), encoding="utf-8")
        except OSError:
            pass
        return True

    def tick_active_teams(
        self,
        sessions: list[dict[str, Any]] | None = None,
        passive: bool = False,
        team_id: str = "",
        notify: bool = True,
    ) -> dict[str, Any]:
        """Inspect active orchestrated teams, detect finished workers, advance waves & synthesize reports."""
        if passive and not self._should_run_passive_tick():
            return {"ok": True, "skipped": True, "actions": []}

        board_snap = self.orca.board.fast_summary(limit_teams=8)
        teams = board_snap.get("teams") or []
        targets = [
            t for t in teams
            if (not team_id or t.get("team_id") == team_id)
            and (
                (t.get("mode") == "orchestrator" and t.get("status") in ("active", "completed"))
                or (team_id and t.get("team_id") == team_id)
            )
        ]
        # Skip teams that already finished synthesis unless explicitly requested
        pending_teams = [
            t for t in targets
            if t.get("status") == "active"
            or (t.get("status") == "completed" and not t.get("report"))
        ]
        if not pending_teams:
            return {"ok": True, "checked": 0, "actions": []}

        if sessions is None:
            sessions = self.orca.list_sessions(include_dirty=False)
        by_sid = {s["id"]: s for s in sessions}
        now_ms = _now_ms()
        actions: list[dict[str, Any]] = []

        for team in pending_teams:
            tid = team["team_id"]
            project = team.get("project", "")
            orch_cfg = team.get("orchestrator") or {}
            idle_thresh_ms = int(orch_cfg.get("idle_done_secs") or IDLE_COMPLETE_SECS) * 1000
            team_msgs = self.orca.bus.read_all(team_id=tid, limit=50)

            for task in team.get("tasks") or []:
                if task.get("status") != "running":
                    continue
                sid = str(task.get("session_id") or "")
                sess = by_sid.get(sid) if sid else None
                updated_ms = int(task.get("updated_at_ms") or 0)
                age_ms = now_ms - updated_ms
                branch = str(task.get("branch") or "")

                # Case A: worker tmux session exited after running at least EXITED_GRACE_SECS
                if sid and sess is None and age_ms >= EXITED_GRACE_SECS * 1000:
                    diff_info = self._safe_branch_diff(project, branch)
                    summary = _extract_worker_summary(task, team_msgs, None, diff_info)
                    comp = self.orca.complete_task(
                        team_id=tid,
                        task_id=task["task_id"],
                        summary=f"(auto-detected exit) {summary}",
                        auto_advance=True,
                    )
                    actions.append({"team_id": tid, "task_id": task["task_id"], "event": "auto_completed_exit", "ok": comp.get("ok")})
                    continue

                if sess is None:
                    continue

                state = str(sess.get("state") or "idle")
                if state in ("working", "needs_you"):
                    if int(task.get("idle_since_ms") or 0) != 0:
                        self.orca.board.update_task_idle(tid, task["task_id"], 0)
                    continue

                if state in ("done", "idle") and age_ms >= MIN_RUN_SECS * 1000:
                    idle_since = int(task.get("idle_since_ms") or 0)
                    if idle_since == 0:
                        self.orca.board.update_task_idle(tid, task["task_id"], now_ms)
                        continue
                    if (now_ms - idle_since) >= idle_thresh_ms:
                        # Confirm worker actually produced work (bus reply, dirty files, or new commit)
                        has_work = self._worker_has_deliverable(project, branch, task, team_msgs)
                        if has_work or state == "done":
                            diff_info = self._safe_branch_diff(project, branch)
                            summary = _extract_worker_summary(task, team_msgs, sess, diff_info)
                            comp = self.orca.complete_task(
                                team_id=tid,
                                task_id=task["task_id"],
                                summary=f"(auto-detected idle) {summary}",
                                auto_advance=True,
                            )
                            actions.append({"team_id": tid, "task_id": task["task_id"], "event": "auto_completed_idle", "ok": comp.get("ok")})

            # Re-read team after potential completions; synthesize once all tasks are terminal
            fresh = self.orca.board.get_team(tid)
            if fresh and all(t["status"] in ("done", "failed") for t in fresh.get("tasks") or []) and not fresh.get("report"):
                rep = self.synthesize_team(tid, notify=notify, run_actions=True)
                actions.append({"team_id": tid, "event": "synthesized", "headline": rep.get("headline", "")})

        return {"ok": True, "checked": len(pending_teams), "actions": actions}

    def _safe_branch_diff(self, project: str, branch: str) -> dict[str, Any] | None:
        if not project or not branch:
            return None
        try:
            return self.orca.store.diff_workspace(project, branch)
        except Exception:
            return None

    def _worker_has_deliverable(
        self,
        project: str,
        branch: str,
        task: dict[str, Any],
        team_msgs: list[dict[str, Any]],
    ) -> bool:
        agent = str(task.get("agent") or "")
        sid = str(task.get("session_id") or "")
        for m in team_msgs:
            if m.get("kind") != "plan" and (m.get("sender") in (agent, sid) or m.get("sender_agent") == agent):
                return True
        if project and branch:
            try:
                diff = self.orca.store.diff_workspace(project, branch)
                if int(diff.get("dirty") or 0) > 0:
                    return True
                refs = self.orca.store._read_refs()
                binfo = refs["projects"][project]["branches"].get(branch) or {}
                if binfo.get("head") and binfo.get("base_commit") and binfo["head"] != binfo["base_commit"]:
                    return True
            except Exception:
                pass
        return False

    def synthesize_team(
        self,
        team_id: str,
        notify: bool = True,
        run_actions: bool = True,
    ) -> dict[str, Any]:
        """Collect all worker diffs, bus reports & conflict radar; run policy actions & emit Next Actions."""
        from .merge_engine import MergeEngine

        team = self.orca.board.get_team(team_id)
        if not team:
            return {"ok": False, "error": f"team not found: {team_id}"}

        project = str(team.get("project") or "")
        orch_cfg = dict(team.get("orchestrator") or {})
        tasks = list(team.get("tasks") or [])
        bus_msgs = self.orca.bus.read_all(team_id=team_id, limit=100)

        refs = self.orca.store._read_refs() if project else {"projects": {}}
        proj_branches = (refs.get("projects") or {}).get(project, {}).get("branches") or {}
        me = MergeEngine(self.orca.store) if project else None

        radar_by_branch: dict[str, dict[str, Any]] = {}
        cross_overlaps: list[dict[str, Any]] = []
        if me and project and project in (refs.get("projects") or {}):
            try:
                full_radar = me.analyze_conflict_radar(project)
                team_branches = {t.get("branch") for t in tasks if t.get("branch")}
                for b in full_radar.get("branches") or []:
                    if b["branch"] in team_branches:
                        radar_by_branch[b["branch"]] = b
                for ov in full_radar.get("cross_branch_overlaps") or []:
                    bs = [b for b in ov["branches"] if b in team_branches]
                    if len(bs) > 1:
                        cross_overlaps.append({"path": ov["path"], "branches": bs})
            except Exception:
                pass

        deliverables: list[dict[str, Any]] = []
        merge_ready_branches: list[str] = []
        conflicting_branches: list[str] = []

        for t in tasks:
            branch = str(t.get("branch") or "")
            binfo = proj_branches.get(branch) or {}
            base_c = str(binfo.get("base_commit") or "")
            head_c = str(binfo.get("head") or t.get("commit_id") or "")
            added_f: list[str] = []
            mod_f: list[str] = []
            del_f: list[str] = []
            lines_add = 0
            lines_del = 0
            if me and base_c and head_c and base_c != head_c:
                try:
                    dc = me.diff_commits(base_c, head_c)
                    added_f = dc.get("added") or []
                    mod_f = dc.get("modified") or []
                    del_f = dc.get("deleted") or []
                    lines_add = int(dc.get("lines_added") or 0)
                    lines_del = int(dc.get("lines_deleted") or 0)
                except Exception:
                    pass

            rb = radar_by_branch.get(branch) or {}
            r_status = rb.get("status", "clean")
            has_changes = bool(added_f or mod_f or del_f)
            if has_changes and t.get("status") == "done":
                if r_status in ("clean", "auto_mergeable"):
                    merge_ready_branches.append(branch)
                elif r_status == "conflict":
                    conflicting_branches.append(branch)

            deliverables.append({
                "task_id": t["task_id"],
                "agent": t["agent"],
                "role": t.get("role", "WORKER"),
                "status": t.get("status", "pending"),
                "branch": branch,
                "commit": head_c,
                "changed_files": len(added_f) + len(mod_f) + len(del_f),
                "added": added_f[:15],
                "modified": mod_f[:15],
                "deleted": del_f[:15],
                "lines_added": lines_add,
                "lines_deleted": lines_del,
                "merge_status": r_status if has_changes else "unchanged",
                "summary": _extract_worker_summary(t, bus_msgs, None, None),
            })

        done_cnt = sum(1 for t in tasks if t.get("status") == "done")
        fail_cnt = sum(1 for t in tasks if t.get("status") == "failed")
        total_cnt = len(tasks)

        # Policy Step 1: Optional Auto-Merge of all clean & line-auto-mergeable branches
        merge_result: dict[str, Any] | None = None
        if run_actions and orch_cfg.get("auto_merge") and merge_ready_branches and project:
            merge_result = self.merge_team(team_id, force=False, update_report=False)
            merged_set = set(merge_result.get("merged") or [])
            merge_ready_branches = [b for b in merge_ready_branches if b not in merged_set]
            for d in deliverables:
                if d["branch"] in merged_set:
                    d["merge_status"] = "merged"

        # Policy Step 2: Optional Verification command
        verify_result: dict[str, Any] | None = None
        verify_cmd = str(orch_cfg.get("verify_cmd") or "").strip()
        if run_actions and verify_cmd:
            from .mcp_server import _fast_run_checks
            src_dir = (refs.get("projects") or {}).get(project, {}).get("source_dir", "") or os.getcwd()
            verify_result = _fast_run_checks([verify_cmd], cwd=src_dir, timeout_s=60)

        # Build concise headline
        h_parts = [f"{done_cnt}/{total_cnt} DONE"]
        if fail_cnt:
            h_parts.append(f"{fail_cnt} FAILED")
        if merge_result and merge_result.get("merged"):
            h_parts.append(f"auto-merged {len(merge_result['merged'])} -> main")
        elif merge_ready_branches:
            h_parts.append(f"{len(merge_ready_branches)} ready to merge")
        if conflicting_branches:
            h_parts.append(f"{len(conflicting_branches)} conflict(s)")
        if verify_result is not None:
            h_parts.append("verify PASS" if verify_result.get("ok") else "verify FAIL")
        headline = " · ".join(h_parts)

        # Build concrete 1-tap Next Actions
        next_actions: list[dict[str, str]] = []
        if merge_ready_branches:
            next_actions.append({
                "id": "merge_all",
                "label": f"MERGE ALL ({len(merge_ready_branches)})",
                "cmd": f"orca-hub merge-team {team_id}",
                "reason": f"Smart-publish {len(merge_ready_branches)} clean/auto-mergeable branch(es) onto main",
            })
        if conflicting_branches:
            next_actions.append({
                "id": "lead_review",
                "label": "LEAD RESOLVE",
                "cmd": f"orca-hub review-team {team_id}",
                "reason": f"Spawn Lead Agent to resolve {len(conflicting_branches)} conflicting branch(es)",
            })
        else:
            next_actions.append({
                "id": "lead_review",
                "label": "LEAD REVIEW",
                "cmd": f"orca-hub review-team {team_id}",
                "reason": "Wake a Lead Agent to review all deliverables and plan Round 2",
            })
        if verify_result is not None and not verify_result.get("ok"):
            next_actions.append({
                "id": "fix_verify",
                "label": "FIX TESTS",
                "cmd": f"orca-hub review-team {team_id} --prompt \"Fix failing verification check\"",
                "reason": "Verification failed — dispatch Lead Agent to fix",
            })
        next_actions.append({
            "id": "reap",
            "label": "REAP IDLE",
            "cmd": "orca-hub reap",
            "reason": "Archive finished sessions and reclaim Android 15 phantom-process slots",
        })

        report_md = self._format_report_markdown(
            team=team,
            headline=headline,
            deliverables=deliverables,
            cross_overlaps=cross_overlaps,
            merge_result=merge_result,
            verify_result=verify_result,
            next_actions=next_actions,
        )
        report_path = self.reports_dir / f"{team_id}.md"
        _atomic_write_bytes(report_path, report_md.encode("utf-8"))

        report: dict[str, Any] = {
            "ok": True,
            "team_id": team_id,
            "project": project,
            "goal": team.get("goal", ""),
            "created_at_ms": _now_ms(),
            "time": time.strftime("%H:%M:%S"),
            "headline": headline,
            "done": done_cnt,
            "failed": fail_cnt,
            "total": total_cnt,
            "merge_ready_count": len(merge_ready_branches),
            "merge_ready_branches": merge_ready_branches,
            "conflict_count": len(conflicting_branches),
            "conflicting_branches": conflicting_branches,
            "cross_overlaps": cross_overlaps,
            "deliverables": deliverables,
            "merge_result": merge_result,
            "verify_result": verify_result,
            "next_actions": next_actions,
            "report_path": str(report_path),
        }

        final_status = "merged" if (merge_result and merge_result.get("merged") and not merge_ready_branches and not conflicting_branches) else "completed"
        self.orca.board.update_team_report(team_id, report, status=final_status)

        # Post structured feedback to the Arrow Message Bus so user & agents see it immediately
        deliv_brief = " | ".join(
            f"{d['task_id']}:@{d['agent']}({d['status']},{d['changed_files']}F,{d['merge_status']})"
            for d in deliverables
        )
        next_hint = next_actions[0]["cmd"] if next_actions else "orca-hub reap"
        cv_payload = self.build_converge_payload(team_id, fresh_team=team, precomputed_report=report)
        self.orca.bus.post(
            sender="orchestrator",
            sender_agent="orca",
            recipient="user",
            kind="converge",
            body=cv_payload["feedback"],
            team_id=team_id,
            project=project,
            branch="main",
        )
        report["converge"] = cv_payload
        self.orca.board.update_team_report(team_id, report, status="failed" if fail_cnt else final_status)

        # Policy Step 3: Optional Lead Agent automatic review wakeup
        lead_agent = str(orch_cfg.get("lead_agent") or "").strip().lower()
        if run_actions and lead_agent and lead_agent != "none":
            lead_res = self.review_team(team_id, agent=lead_agent)
            report["lead_session"] = lead_res.get("session", "")
            self.orca.board.update_team_report(
                team_id,
                report,
                status="reviewing" if lead_res.get("ok") else final_status,
                orchestrator_patch={"lead_session": lead_res.get("session", "")},
            )

        if notify:
            _send_phone_notification(
                f"Orca Swarm Done: {team_id}",
                f"{headline} — {team.get('goal', '')[:80]}",
            )

        return report

    def _format_report_markdown(
        self,
        team: dict[str, Any],
        headline: str,
        deliverables: list[dict[str, Any]],
        cross_overlaps: list[dict[str, Any]],
        merge_result: dict[str, Any] | None,
        verify_result: dict[str, Any] | None,
        next_actions: list[dict[str, str]],
    ) -> str:
        lines = [
            f"# Orca Orchestrator Synthesis Report — `{team['team_id']}`",
            f"- **Goal**: {team.get('goal', '')}",
            f"- **Project**: `{team.get('project') or 'local'}` | **Status**: `{headline}`",
            "",
            "## Worker Deliverables",
        ]
        for d in deliverables:
            lines.append(
                f"- **{d['task_id']} `@{d['agent']}` [{d['role']}]** (`{d['status']}`, branch `{d['branch'] or '-'}`, "
                f"`{d['changed_files']}` files, `+{d['lines_added']}/-{d['lines_deleted']}`, merge=`{d['merge_status']}`): {d['summary']}"
            )
            touched = d["added"][:5] + d["modified"][:5] + d["deleted"][:5]
            if touched:
                lines.append(f"  - Files: `{', '.join(touched)}`")
        if cross_overlaps:
            lines.extend(["", "## Cross-Branch File Overlaps"])
            for ov in cross_overlaps:
                lines.append(f"- `{ov['path']}` edited by: {', '.join(ov['branches'])}")
        if merge_result:
            lines.extend(["", "## Auto-Merge Summary", f"- Merged: `{merge_result.get('merged', [])}`", f"- Auto-merged files: `{merge_result.get('auto_merged_files', [])}`", f"- Conflicts: `{merge_result.get('conflicts', [])}`"])
        if verify_result is not None:
            lines.extend(["", "## Verification Check", f"- Passed: `{verify_result.get('ok')}`"])
        lines.extend(["", "## Recommended Next Actions"])
        for a in next_actions:
            lines.append(f"- **{a['label']}**: `{a['cmd']}` — {a['reason']}")
        return "\n".join(lines) + "\n"

    def merge_team(self, team_id: str, force: bool = False, update_report: bool = True) -> dict[str, Any]:
        """Smart-publish all completed branches of a team onto main using line-level 3-way merge."""
        from .merge_engine import MergeEngine

        team = self.orca.board.get_team(team_id)
        if not team:
            return {"ok": False, "error": f"team not found: {team_id}"}
        project = str(team.get("project") or "")
        if not project:
            return {"ok": False, "error": f"team {team_id} has no LayerFS project"}

        me = MergeEngine(self.orca.store)
        merged: list[str] = []
        auto_merged_files: list[str] = []
        skipped: list[str] = []
        conflicts: list[dict[str, Any]] = []

        for t in team.get("tasks") or []:
            branch = str(t.get("branch") or "")
            if not branch or branch == "main" or t.get("status") == "failed":
                continue
            try:
                res = me.smart_publish(project, branch, force=force, sync_source=True, author="orchestrator")
                if res.get("ok"):
                    if res.get("unchanged"):
                        skipped.append(branch)
                    else:
                        merged.append(branch)
                        auto_merged_files.extend(res.get("auto_merged") or [])
                else:
                    conflicts.append({"branch": branch, "files": res.get("conflicts") or [], "error": res.get("message", "")})
            except Exception as exc:
                conflicts.append({"branch": branch, "files": [], "error": str(exc)})

        out = {
            "ok": len(conflicts) == 0,
            "team_id": team_id,
            "project": project,
            "merged": merged,
            "auto_merged_files": auto_merged_files,
            "skipped": skipped,
            "conflicts": conflicts,
        }

        if merged:
            self.orca.bus.post(
                sender="orchestrator",
                sender_agent="orca",
                recipient="user",
                kind="done",
                body=f"[MERGED {team_id}] Smart-published {len(merged)} branch(es) -> main ({', '.join(merged)})"
                + (f"; line-merged: {', '.join(auto_merged_files)}" if auto_merged_files else ""),
                team_id=team_id,
                project=project,
                branch="main",
            )

        if update_report:
            rep = dict(team.get("report") or {})
            if rep:
                rep["merge_result"] = out
                remaining = [b for b in (rep.get("merge_ready_branches") or []) if b not in set(merged)]
                rep["merge_ready_branches"] = remaining
                rep["merge_ready_count"] = len(remaining)
                rep["headline"] = f"{rep.get('done', 0)}/{rep.get('total', 0)} DONE · merged {len(merged)} -> main" + (
                    f" · {len(conflicts)} conflict(s)" if conflicts else ""
                )
                self.orca.board.update_team_report(
                    team_id,
                    rep,
                    status="merged" if not conflicts and not remaining else "completed",
                )

        return out

    def review_team(self, team_id: str, agent: str = "auto", prompt: str = "") -> dict[str, Any]:
        """Launch a Lead Orchestrator Agent armed with the team's full synthesis report to review & drive next steps."""
        team = self.orca.board.get_team(team_id)
        if not team:
            return {"ok": False, "error": f"team not found: {team_id}"}
        if not team.get("report"):
            self.synthesize_team(team_id, notify=False, run_actions=False)
            team = self.orca.board.get_team(team_id) or team

        project = str(team.get("project") or "")
        orch_cfg = team.get("orchestrator") or {}
        ag = (agent or orch_cfg.get("lead_agent") or "auto").strip().lower()
        if ag in ("", "auto", "none"):
            subs = self.orca.subscribed_agents()
            preferred = [a for a in ("kimi", "pi", "agy", "claude", "codex", "grok", "mcode") if a in subs] + subs
            if not preferred:
                return {"ok": False, "failed_stage": "subscription_required", "error": "No subscribed lead agent available"}
            ag = preferred[0]

        report_path = Path(str((team.get("report") or {}).get("report_path") or (self.reports_dir / f"{team_id}.md")))
        report_md = report_path.read_text(encoding="utf-8") if report_path.is_file() else ""
        branch = f"{team_id}-lead-{ag}" if project else ""

        extra = f"\nUser follow-up directive: {prompt.strip()}" if prompt.strip() else ""
        lead_prompt = (
            f"[ORCA LEAD ORCHESTRATOR | Team {team_id}] "
            f"All workers finished. Review the full synthesis report in .orca-brief.md (also at {report_path}). "
            f"1) Inspect worker commits & conflict radar (`orca-hub conflict-radar {project}` if project set). "
            f"2) Run `orca-hub merge-team {team_id}` to smart-merge clean/disjoint branches or resolve conflicts directly. "
            f"3) Verify tests, then post a concise final executive summary via `orca-hub say \"[LEAD SUMMARY] ...\" --from orchestrator` "
            f"and propose or dispatch Round 2 if follow-up work is needed.{extra}"
        )

        res = self.orca.spawn(
            agent=ag,
            project=project,
            branch=branch,
            from_branch="main",
            task=lead_prompt,
            auto_fork=bool(project),
            team_id=team_id,
            role="ORCHESTRATOR",
            task_id="LEAD",
            brief_md=report_md or lead_prompt,
            lean=(ag == "pi"),
        )
        if res.get("ok"):
            self.orca.bus.post(
                sender="orchestrator",
                sender_agent="orca",
                recipient=ag,
                kind="handoff",
                body=f"Lead Agent @{ag} ({res['session']}) launched to synthesize & review team {team_id}",
                team_id=team_id,
                project=project,
                branch=branch,
            )
        return res

    def build_converge_payload(
        self,
        team_id: str,
        fresh_team: dict[str, Any] | None = None,
        precomputed_report: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Build read-only `orca.converge.v1` contract JSON consumed by CLI, MCP & Kimi's SYNC widget tab."""
        from .merge_engine import MergeEngine

        team = fresh_team or self.orca.board.get_team(team_id)
        if not team:
            return {"ok": False, "contract": "orca.converge.v1", "error": f"team not found: {team_id}"}

        project = str(team.get("project") or "")
        tasks_raw = list(team.get("tasks") or [])
        all_terminal = bool(tasks_raw) and all(t.get("status") in ("done", "failed") for t in tasks_raw)
        has_failed = any(t.get("status") == "failed" for t in tasks_raw)
        team_status = "failed" if (all_terminal and has_failed) else ("completed" if all_terminal else "active")

        refs = self.orca.store._read_refs() if project else {"projects": {}}
        proj_branches = (refs.get("projects") or {}).get(project, {}).get("branches") or {}
        radar_by_branch: dict[str, dict[str, Any]] = {}
        if project and project in (refs.get("projects") or {}):
            try:
                radar = MergeEngine(self.orca.store).analyze_conflict_radar(project)
                for b in radar.get("branches") or []:
                    radar_by_branch[b["branch"]] = b
            except Exception:
                pass

        cv_tasks: list[dict[str, Any]] = []
        cv_conflicts: list[dict[str, Any]] = []
        resume_targets: list[dict[str, str]] = []

        for t in tasks_raw:
            br = str(t.get("branch") or "")
            rb = radar_by_branch.get(br) or {}
            c_paths = [c["path"] for c in (rb.get("conflicts") or []) if isinstance(c, dict) and c.get("path")]
            if c_paths:
                cv_conflicts.append({"branch": br, "task_id": t["task_id"], "paths": c_paths})
            commit_id = str(t.get("commit_id") or (proj_branches.get(br) or {}).get("head") or "")
            cv_tasks.append({
                "task_id": t["task_id"],
                "agent": t.get("agent", ""),
                "role": t.get("role", "WORKER"),
                "status": t.get("status", "pending"),
                "summary": str(t.get("summary") or ""),
                "commit_id": commit_id,
                "branch": br,
                "session_id": str(t.get("session_id") or ""),
                "wave": int(t.get("wave") or 1),
                "conflicts": c_paths,
            })
            if t.get("status") == "failed" or c_paths:
                resume_targets.append({
                    "project": project,
                    "branch": br,
                    "agent": str(t.get("agent") or ""),
                    "session_id": str(t.get("session_id") or ""),
                })

        if not resume_targets and cv_tasks:
            first_t = cv_tasks[0]
            resume_targets.append({
                "project": project,
                "branch": first_t["branch"] or "main",
                "agent": first_t["agent"],
                "session_id": first_t["session_id"],
            })

        publish_allowed = bool(all_terminal and not has_failed and len(cv_conflicts) == 0 and project)

        if not all_terminal:
            na_kind = "wait"
            na_prompt = f"Team {team_id} is still running ({sum(1 for t in cv_tasks if t['status'] in ('done', 'failed'))}/{len(cv_tasks)} terminal)."
        elif has_failed:
            failed_ids = ", ".join(f"{t['task_id']}(@{t['agent']})" for t in cv_tasks if t["status"] == "failed")
            na_kind = "review_failures"
            na_prompt = f"Review and fix failed tasks in team {team_id}: {failed_ids}. Goal: {team.get('goal', '')}"
        elif cv_conflicts:
            c_desc = "; ".join(f"{c['branch']}:{','.join(c['paths'][:4])}" for c in cv_conflicts)
            na_kind = "resolve_conflicts"
            na_prompt = f"Resolve overlapping LayerFS conflicts in team {team_id} ({c_desc}), re-verify tests, then run `orca-hub converge {team_id} --apply`."
        else:
            na_kind = "continue_session"
            na_prompt = (
                f"Continue from converged team {team_id} ({len(cv_tasks)}/{len(cv_tasks)} tasks done on {project or 'local'}). "
                f"Verify integration, run tests, and execute the next step for goal: {team.get('goal', '')}"
            )

        fb_lines = [
            f"Team {team_id} [{team_status.upper()}] — {team.get('goal', '')}",
        ]
        for t in cv_tasks:
            c_tag = f" [CONFLICT: {','.join(t['conflicts'][:3])}]" if t["conflicts"] else ""
            fb_lines.append(
                f"• {t['task_id']} @{t['agent']} [{t['role']}] ({t['status']}): {t['summary'] or 'no summary'}{c_tag}"
            )
        if cv_conflicts:
            fb_lines.append(f"Conflicts ({len(cv_conflicts)}): merge blocked until resolved.")
        elif publish_allowed:
            fb_lines.append("All tasks clean & merge-ready. Run `orca-hub converge " + team_id + " --apply` to converge onto main.")

        return {
            "ok": True,
            "contract": "orca.converge.v1",
            "team_id": team_id,
            "team_status": team_status,
            "terminal": all_terminal,
            "goal": team.get("goal", ""),
            "project": project,
            "tasks": cv_tasks,
            "conflicts": cv_conflicts,
            "feedback": "\n".join(fb_lines),
            "next_action": {
                "kind": na_kind,
                "prompt": na_prompt,
                "resume": resume_targets,
            },
            "publish_allowed": publish_allowed,
        }

    def converge(
        self,
        team_id: str,
        apply: bool = False,
        continue_session: bool = False,
        prompt: str = "",
    ) -> dict[str, Any]:
        """Execute `orca.converge.v1` read-only inspection, clean `--apply` merge, and/or `--continue` next session."""
        payload = self.build_converge_payload(team_id)
        if not payload.get("ok"):
            return payload

        applied_res: dict[str, Any] | None = None
        if apply:
            if not payload["publish_allowed"]:
                return {
                    **payload,
                    "ok": False,
                    "error": "converge_apply_blocked",
                    "message": (
                        f"Refused --apply for {team_id}: team_status={payload['team_status']}, "
                        f"conflicts={len(payload['conflicts'])}. Never forces over failures or conflicts."
                    ),
                }
            applied_res = self.merge_team(team_id, force=False, update_report=True)
            payload["applied"] = applied_res
            if not applied_res.get("ok"):
                return {**payload, "ok": False, "error": "merge_failed"}

        continued_res: dict[str, Any] | None = None
        if continue_session:
            next_prompt = (prompt or "").strip() or payload["next_action"]["prompt"]
            project = payload["project"]
            resumes = payload["next_action"].get("resume") or []
            target = resumes[0] if resumes else {}
            target_agent = target.get("agent") or "auto"
            if target_agent == "auto":
                subs = self.orca.subscribed_agents()
                target_agent = subs[0] if subs else "pi"

            if apply and applied_res and applied_res.get("ok"):
                # Clean apply succeeded -> start next session directly on fresh branch from updated main
                continued_res = self.orca.spawn(
                    agent=target_agent,
                    project=project,
                    branch=f"{team_id}-next-{target_agent}" if project else "",
                    from_branch="main",
                    task=next_prompt,
                    auto_fork=bool(project),
                    team_id=team_id,
                    role="ORCHESTRATOR",
                    task_id="NEXT",
                )
            else:
                # Without --apply -> continue in place on original branch
                target_branch = target.get("branch") or "main"
                if project and target_branch:
                    continued_res = self.orca.append_prompt_to_branch(
                        project, target_branch, next_prompt, agent=target_agent
                    )
                else:
                    continued_res = self.orca.spawn(
                        agent=target_agent,
                        project=project,
                        branch="",
                        task=next_prompt,
                        auto_fork=False,
                        team_id=team_id,
                    )
            payload["continued"] = continued_res

        return payload

    def watch_team(self, team_id: str, interval_s: float = 4.0, max_wait_s: float = 600.0) -> dict[str, Any]:
        """Blocking CLI supervision loop until all tasks complete and synthesis report is ready."""
        deadline = time.time() + max_wait_s
        while time.time() < deadline:
            self.tick_active_teams(passive=False, team_id=team_id, notify=True)
            team = self.orca.board.get_team(team_id)
            if not team:
                return {"ok": False, "error": f"team not found: {team_id}"}
            if team.get("report"):
                return team["report"]
            time.sleep(max(1.0, interval_s))
        return {"ok": False, "error": "timeout_waiting_for_team", "team_id": team_id}


def render_team_report(report: dict[str, Any]) -> str:
    """Human-friendly terminal rendering of an Orchestrator synthesis report."""
    lines = [
        f"ORCA // ORCHESTRATOR REPORT [{report.get('team_id', '-')}]",
        f"Goal      {report.get('goal', '')}",
        f"Summary   {report.get('headline', '')}",
        f"Project   {report.get('project') or 'local'}  |  Report {report.get('report_path', '')}",
        "",
        "DELIVERABLES",
    ]
    for d in report.get("deliverables") or []:
        lines.append(
            f"  [{str(d.get('status', '?')).upper():<6}] {d.get('task_id'):<3} @{d.get('agent', '?'):<10} "
            f"[{d.get('role', 'WORKER'):<14}] {d.get('changed_files', 0)}F (+{d.get('lines_added', 0)}/-{d.get('lines_deleted', 0)}) "
            f"merge={d.get('merge_status', '-')} :: {str(d.get('summary', ''))[:64]}"
        )
    overlaps = report.get("cross_overlaps") or []
    if overlaps:
        lines.extend(["", "CROSS-BRANCH OVERLAPS"])
        for ov in overlaps:
            lines.append(f"  {ov['path']}  <-  {', '.join(ov['branches'])}")
    actions = report.get("next_actions") or []
    if actions:
        lines.extend(["", "NEXT ACTIONS"])
        for a in actions:
            lines.append(f"  [{a['label']}] {a['cmd']}  # {a['reason']}")
    return "\n".join(lines)
