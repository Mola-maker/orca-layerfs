"""Smart Multi-Agent Task Dispatcher & Role Splitter.

Turns a single user goal into tailored per-agent subtasks with non-overlapping
roles, isolated LayerFS branches, squad roster awareness, and live Apache Arrow
message-bus collaboration instructions.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
from pathlib import Path
from typing import Any

# Built-in Orca & workflow slash commands recognized in the Goal Composer
ORCA_SLASH_COMMANDS: list[dict[str, str]] = [
    {"cmd": "/plan", "desc": "Build DAG plan on board for review before launching"},
    {"cmd": "/boost", "desc": "Deep multi-perspective verification & review wave"},
    {"cmd": "/grill-me", "desc": "Audit ambiguities and edge cases before coding"},
    {"cmd": "/review", "desc": "Code audit & diff review focus"},
    {"cmd": "/test", "desc": "Run & expand tests via fast_run_checks"},
    {"cmd": "/handoff", "desc": "Auto-checkpoint LayerFS & hand off commit on bus"},
    {"cmd": "/revert", "desc": "Prepare safe rollback checkpoint before edits"},
    {"cmd": "/publish", "desc": "3-way merge verified branch back to main"},
]

SKILL_SEARCH_DIRS = [
    "~/.agents/skills",
    "~/.claude/skills",
    "~/.gemini/antigravity-cli/builtin/skills",
    "~/.minimax/.builtin-skills",
]


def discover_skills(limit: int = 24) -> list[dict[str, str]]:
    """Fast scan of locally installed SKILL.md folders across agent homes."""
    seen: set[str] = set()
    found: list[dict[str, str]] = []
    for raw_dir in SKILL_SEARCH_DIRS:
        base = Path(raw_dir).expanduser()
        if not base.is_dir():
            continue
        try:
            for entry in sorted(os.scandir(base), key=lambda e: e.name):
                if not entry.is_dir() or entry.name.startswith("."):
                    continue
                skill_md = Path(entry.path) / "SKILL.md"
                if skill_md.is_file() and entry.name not in seen:
                    seen.add(entry.name)
                    found.append({"name": entry.name, "path": str(skill_md)})
                    if len(found) >= limit:
                        return found
        except OSError:
            continue
    return found


def parse_goal_directives(goal: str) -> dict[str, Any]:
    """Parse & preserve slash commands (`/plan`, `/boost`, `/grill-me`, `/skill:foo`, etc.).

    Only matches standalone whitespace-delimited slash tokens so file paths like
    `src/app.py` or `/root/demo/file.py` are never mangled or misparsed.
    """
    raw = goal.strip()
    tokens = re.findall(r"(?:^|\s)(/(?:skill:)?[A-Za-z0-9_-]+)(?=\s|$)", raw)
    commands: list[str] = []
    skill_names: list[str] = []
    known_cmds = {c["cmd"].lower() for c in ORCA_SLASH_COMMANDS} | {"/grill", "/checkpoint", "/carry", "/fanout", "/dispatch"}
    installed = {s["name"].lower(): s for s in discover_skills(limit=60)}

    for tok in tokens:
        low = tok.lower()
        if low.startswith("/skill:"):
            sname = low[len("/skill:") :]
            skill_names.append(sname)
            commands.append(tok)
        elif low in known_cmds:
            commands.append(low)
        elif low[1:] in installed:
            skill_names.append(low[1:])
            commands.append(tok)
        else:
            # Preserve unknown slash commands verbatim too so target agents can handle them natively
            commands.append(tok)

    matched_skills = [installed[s] for s in skill_names if s in installed]
    # Cleaned goal text for clause splitting (while keeping full raw goal + commands + file paths preserved!)
    clean_body = re.sub(r"(?:^|\s)/(?:skill:)?[A-Za-z0-9_-]+(?=\s|$)", " ", raw)
    clean_body = re.sub(r"\s+", " ", clean_body).strip() or raw
    return {
        "raw_goal": raw,
        "clean_body": clean_body,
        "commands": list(dict.fromkeys(commands)),
        "skills": matched_skills,
        "force_plan_only": "/plan" in commands,
        "boost_mode": "/boost" in commands,
        "grill_mode": "/grill-me" in commands or "/grill" in commands,
        "review_mode": "/review" in commands,
        "test_mode": "/test" in commands,
        "auto_handoff": "/handoff" in commands,
        "auto_publish": "/publish" in commands,
    }

# Default role templates ordered by squad size / specialization
ROLE_TEMPLATES: list[tuple[str, str]] = [
    ("CORE", "Design and implement the core functionality and data structures for: {clause}. Focus on clean interfaces and share your API contract on the bus via `orca-hub say`."),
    ("QA-TESTS", "Write thorough tests, edge-case checks, and verification benchmarks for: {clause}. Coordinate with teammates via `orca-hub dm` and verify their branches once handed off."),
    ("UI-INTEGRATION", "Build user-facing UI, CLI integration, and ergonomics for: {clause}. Check `orca-hub inbox` for backend/core API details and share screenshots or usage notes."),
    ("PERF-OPT", "Profile and optimize latency, memory, and concurrency bottlenecks for: {clause}. Share measured before/after numbers on the bus."),
    ("REVIEW-DOCS", "Audit security/edge cases, review integration boundaries, and update documentation for: {clause}. Broadcast findings to teammates via `orca-hub say`."),
]

# Preferred role priority per agent brand
AGENT_AFFINITY: dict[str, int] = {
    "claude": 0,        # CORE
    "agy": 0,           # CORE
    "codex": 1,         # QA-TESTS
    "cursor-agent": 2,  # UI-INTEGRATION
    "kimi": 2,          # UI-INTEGRATION / DOCS
    "opencode": 1,      # QA / IMPL
    "pi": 3,            # PERF-OPT
    "mcode": 2,         # UI / IMPL
    "grok": 4,          # REVIEW-DOCS
}


def extract_subtasks(goal: str, n: int) -> list[str]:
    """Extract explicit clauses from a multi-part goal if the user listed several items."""
    text = goal.strip()
    if not text or n <= 1:
        return [text] * max(1, n)

    # 1. Numbered list or newline bullets
    numbered = [s.strip() for s in re.split(r"(?:\n+|(?:^|\s)[1-9][.、)]\s*)", text) if s.strip()]
    if len(numbered) >= 2:
        return numbered

    # 2. Explicit semicolon separators take precedence (never split "and" inside a semicolon clause)
    if ";" in text or "；" in text:
        semi = [s.strip() for s in re.split(r"[;；]+", text) if len(s.strip()) >= 4]
        if len(semi) >= 2:
            return semi

    # 3. Chinese / English multi-clause separators
    clauses = [
        s.strip()
        for s in re.split(r"(?:(?:\s+and\s+)|(?:以及|并且|，同时|同时|再加上|还有|、))", text)
        if len(s.strip()) >= 4
    ]
    if len(clauses) >= 2:
        return clauses

    return []


def build_fast_plan(
    goal: str,
    agents: list[str],
    project_files: list[str] | None = None,
) -> list[dict[str, str]]:
    """Instant (<1ms) deterministic role-aware task splitter."""
    clean_agents = [a.strip().lower() for a in agents if a.strip()]
    if not clean_agents:
        return []

    directives = parse_goal_directives(goal)
    clean_goal = directives["clean_body"]
    cmd_prefix = (" ".join(directives["commands"]) + " ") if directives["commands"] else ""

    clauses = extract_subtasks(clean_goal, len(clean_agents))
    top_dirs = sorted({p.split("/")[0] for p in (project_files or []) if "/" in p})[:8]
    repo_hint = f" (repo dirs: {', '.join(top_dirs)})" if top_dirs else ""

    directive_notes: list[str] = []
    if directives["boost_mode"]:
        directive_notes.append("Deep verification mode (/boost): cross-check edge cases and performance.")
    if directives["grill_mode"]:
        directive_notes.append("Clarify assumptions and edge cases explicitly (/grill-me) before major edits.")
    if directives["test_mode"]:
        directive_notes.append("Prioritize writing and running verification tests via fast_run_checks (/test).")
    if directives["review_mode"]:
        directive_notes.append("Perform a thorough code & security review (/review).")
    if directives["auto_handoff"]:
        directive_notes.append("Use `orca-hub handoff` to pass your verified LayerFS commit to teammates.")
    if directives["auto_publish"]:
        directive_notes.append("Run `layerfs_publish` once verification passes.")
    for sk in directives["skills"]:
        directive_notes.append(f"Follow skill `{sk['name']}` ({sk['path']}).")
    extra_hint = (" " + " ".join(directive_notes)) if directive_notes else ""

    plan: list[dict[str, Any]] = []
    if len(clauses) >= len(clean_agents):
        # Assign distinct user clauses round-robin to each agent (all Wave 1 parallel)
        for idx, ag in enumerate(clean_agents):
            my_clauses = [clauses[j] for j in range(idx, len(clauses), len(clean_agents))]
            joined = "; ".join(my_clauses)
            role = f"TASK-{idx + 1}"
            plan.append({
                "task_id": f"T{idx + 1}",
                "agent": ag,
                "role": role,
                "title": my_clauses[0][:56],
                "depends_on": [],
                "files_scope": [],
                "commands": directives["commands"],
                "skills": directives["skills"],
                "subtask": f"{cmd_prefix}Own and complete this part of the goal{repo_hint}: {joined}.{extra_hint} Full goal context: {goal}",
            })
        return plan

    # Assign complementary non-overlapping engineering roles with DAG dependencies:
    # Wave 1: CORE + UI-INTEGRATION + PERF-OPT run in parallel
    # Wave 2: QA-TESTS / REVIEW-DOCS depend on T1 (CORE) so they verify real committed code
    used_roles: set[int] = set()
    core_tid = ""
    for idx, ag in enumerate(clean_agents):
        pref = AGENT_AFFINITY.get(ag, idx % len(ROLE_TEMPLATES))
        role_idx = pref if pref not in used_roles else next(
            (i for i in range(len(ROLE_TEMPLATES)) if i not in used_roles),
            idx % len(ROLE_TEMPLATES),
        )
        used_roles.add(role_idx)
        role_name, tmpl = ROLE_TEMPLATES[role_idx]
        tid = f"T{idx + 1}"
        if role_name == "CORE" and not core_tid:
            core_tid = tid
        clause = clauses[idx] if idx < len(clauses) else clean_goal
        subtask = cmd_prefix + tmpl.format(clause=clause) + repo_hint + extra_hint
        if len(clauses) > 0 and clause != clean_goal:
            subtask += f" (Overall goal: {goal})"
        plan.append({
            "task_id": tid,
            "agent": ag,
            "role": role_name,
            "title": f"[{role_name}] {clause[:46]}",
            "depends_on": [],
            "files_scope": [],
            "commands": directives["commands"],
            "skills": directives["skills"],
            "subtask": subtask,
        })

    # Wire Wave 2 dependency when there are >= 3 agents (or /boost with >= 2 agents) and a CORE task exists
    if core_tid and (len(plan) >= 3 or (directives["boost_mode"] and len(plan) >= 2)):
        for item in plan:
            if item["role"] in ("QA-TESTS", "REVIEW-DOCS") and item["task_id"] != core_tid:
                item["depends_on"] = [core_tid]

    return plan


def build_llm_plan(
    planner_agent: str,
    goal: str,
    agents: list[str],
    project_files: list[str] | None = None,
) -> list[dict[str, str]]:
    """Optionally invoke a real coding agent in one-shot print mode to decompose the goal into JSON."""
    planner = planner_agent.strip().lower()
    binary = shutil.which(planner)
    if not binary:
        return build_fast_plan(goal, agents, project_files)

    files_preview = ", ".join((project_files or [])[:30])
    prompt = (
        "You are the Orca Multi-Agent Coordinator. Split the following user goal into distinct, "
        "non-overlapping subtasks for these agents: "
        f"{', '.join(agents)}.\n"
        f"Project files: {files_preview or '(new/empty)'}\n"
        f"Goal: {goal}\n"
        "Respond ONLY with a valid JSON array of objects: "
        '[{"agent":"<name>","role":"<SHORT-ROLE>","subtask":"<clear actionable prompt>"}].'
    )

    cmd_map = {
        "claude": [binary, "-p", prompt],
        "codex": [binary, "exec", prompt],
        "agy": [binary, "-p", prompt],
    }
    cmd = cmd_map.get(planner)
    if not cmd:
        return build_fast_plan(goal, agents, project_files)

    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=45)
        if res.returncode == 0 and res.stdout:
            m = re.search(r"\[[\s\S]*\]", res.stdout)
            if m:
                parsed = json.loads(m.group(0))
                if isinstance(parsed, list) and parsed:
                    valid = []
                    for item in parsed:
                        if isinstance(item, dict) and item.get("agent") and item.get("subtask"):
                            valid.append({
                                "agent": str(item["agent"]).strip().lower(),
                                "role": str(item.get("role", "WORKER")).upper()[:16],
                                "subtask": str(item["subtask"]).strip(),
                            })
                    if valid:
                        return valid
    except Exception:
        pass
    return build_fast_plan(goal, agents, project_files)


def render_agent_brief(
    team_id: str,
    goal: str,
    my_entry: dict[str, Any],
    roster: list[dict[str, Any]],
    project: str,
    branch: str,
    workspace: str,
    memory_digest: str = "",
    ws_snapshot: str = "",
    board_cursor: int = 0,
) -> tuple[str, str]:
    """Build (brief_markdown_for_file, concise_initial_prompt_for_agent)."""
    mates = [
        f"- {r.get('task_id', '')} @{r['agent']} ({r['role']}, wave {r.get('wave', 1)}) on branch `{r['branch']}`: {r['subtask'][:96]}"
        for r in roster
        if r.get("task_id") != my_entry.get("task_id")
    ]
    mates_block = "\n".join(mates) if mates else "- (solo)"
    tid = my_entry.get("task_id", "T1")
    deps = ", ".join(my_entry.get("depends_on") or []) or "none"

    extra_sections = []
    cmds = my_entry.get("commands") or []
    skills = my_entry.get("skills") or []
    if cmds or skills:
        sec_lines = ["## Requested Slash Commands & Skills"]
        if cmds:
            sec_lines.append(f"- Active directives: `{' '.join(cmds)}`")
        for sk in skills:
            sec_lines.append(f"- Skill `{sk['name']}`: read `{sk['path']}` before starting")
        extra_sections.append("\n".join(sec_lines))
    if ws_snapshot:
        extra_sections.append(f"## Workspace Snapshot\n{ws_snapshot}")
    if memory_digest:
        extra_sections.append(memory_digest)
    extras = ("\n\n" + "\n\n".join(extra_sections)) if extra_sections else ""

    brief_md = f"""# Orca Squad Brief — Team `{team_id}` / Task `{tid}`

- **Your Agent**: `{my_entry['agent']}`
- **Your Role**: `{my_entry['role']}` (Wave {my_entry.get('wave', 1)}, depends on: `{deps}`)
- **LayerFS Project / Branch**: `{project or '(raw)'}` / `{branch or '-'}`
- **Isolated Workspace**: `{workspace}`
- **Board Seen Cursor**: `{board_cursor}`

## Overall Goal
{goal}

## Your Assigned Subtask
{my_entry['subtask']}

## Squad Teammates
{mates_block}{extras}

## Native MCP Tools (`orca` server) & CLI Collaboration
Your isolated session already has the unified `orca` MCP server configured (`layerfs_*`, `orca_board_*`, `orca_bus_*`, `memory_*`, `fast_*`). You can also run CLI commands directly:
- Check incoming messages: `orca-hub inbox`
- Broadcast update: `orca-hub say "your message"`
- Direct-message teammate: `orca-hub dm <agent> "question"`
- Hand off commit to teammate: `orca-hub handoff <agent> "summary"`
- Complete your DAG task (auto-checkpoints LayerFS & unlocks downstream waves!):
  `orca-hub complete {team_id} {tid} --summary "what you completed" --seen-cursor {board_cursor}`
"""

    teammate_names = ", ".join(f"@{r['agent']}({r['role']})" for r in roster if r.get("task_id") != tid)
    prompt = (
        f"[Orca Team {team_id} | Task {tid} | Role: {my_entry['role']} | Branch: {project}/{branch} | Cursor: {board_cursor}] "
        f"Your task: {my_entry['subtask']} "
        f"Teammates: {teammate_names or 'none'}. "
        f"Full brief + workspace snapshot + shared memory are in .orca-brief.md. "
        f"Use `orca` MCP tools (or `orca-hub say/dm/handoff/inbox`) to coordinate, and finish with "
        f"`orca-hub complete {team_id} {tid} --summary '...'` to checkpoint LayerFS and unlock downstream waves."
    )
    return brief_md, prompt
