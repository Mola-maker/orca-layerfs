"""Smart Multi-Agent Task Dispatcher & Role Splitter.

Turns a single user goal into tailored per-agent subtasks with non-overlapping
roles, isolated LayerFS branches, squad roster awareness, and live Apache Arrow
message-bus collaboration instructions.
"""

from __future__ import annotations

import json
import re
import shutil
import subprocess
from typing import Any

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

    # 2. Chinese / English multi-clause separators
    clauses = [
        s.strip()
        for s in re.split(r"(?:[;；]+|(?:\s+and\s+)|(?:以及|并且|，同时|同时|再加上|还有|、))", text)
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

    clauses = extract_subtasks(goal, len(clean_agents))
    top_dirs = sorted({p.split("/")[0] for p in (project_files or []) if "/" in p})[:8]
    repo_hint = f" (repo dirs: {', '.join(top_dirs)})" if top_dirs else ""

    plan: list[dict[str, str]] = []
    if len(clauses) >= len(clean_agents):
        # Assign distinct user clauses round-robin to each agent
        for idx, ag in enumerate(clean_agents):
            my_clauses = [clauses[j] for j in range(idx, len(clauses), len(clean_agents))]
            joined = "; ".join(my_clauses)
            role = f"TASK-{idx + 1}"
            plan.append({
                "agent": ag,
                "role": role,
                "subtask": f"Own and complete this part of the goal{repo_hint}: {joined}. Full goal context: {goal}",
            })
        return plan

    # Assign complementary non-overlapping engineering roles
    used_roles: set[int] = set()
    for idx, ag in enumerate(clean_agents):
        pref = AGENT_AFFINITY.get(ag, idx % len(ROLE_TEMPLATES))
        role_idx = pref if pref not in used_roles else next(
            (i for i in range(len(ROLE_TEMPLATES)) if i not in used_roles),
            idx % len(ROLE_TEMPLATES),
        )
        used_roles.add(role_idx)
        role_name, tmpl = ROLE_TEMPLATES[role_idx]
        clause = clauses[idx] if idx < len(clauses) else goal
        subtask = tmpl.format(clause=clause) + repo_hint
        if len(clauses) > 0 and clause != goal:
            subtask += f" (Overall goal: {goal})"
        plan.append({"agent": ag, "role": role_name, "subtask": subtask})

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
    my_entry: dict[str, str],
    roster: list[dict[str, str]],
    project: str,
    branch: str,
    workspace: str,
) -> tuple[str, str]:
    """Build (brief_markdown_for_file, concise_initial_prompt_for_agent)."""
    mates = [
        f"- @{r['agent']} ({r['role']}) on branch `{r['branch']}`: {r['subtask'][:100]}"
        for r in roster
        if r["agent"] != my_entry["agent"]
    ]
    mates_block = "\n".join(mates) if mates else "- (solo)"

    brief_md = f"""# Orca Squad Brief — Team `{team_id}`

- **Your Agent**: `{my_entry['agent']}`
- **Your Role**: `{my_entry['role']}`
- **LayerFS Project / Branch**: `{project or '(raw)'}` / `{branch or '-'}`
- **Isolated Workspace**: `{workspace}`

## Overall Goal
{goal}

## Your Assigned Subtask
{my_entry['subtask']}

## Squad Teammates
{mates_block}

## Inter-Agent Collaboration Commands (Apache Arrow Message Bus)
- Check incoming messages from teammates or user:
  `orca-hub inbox`
- Broadcast status/API contract to the whole team:
  `orca-hub say "your message"`
- Direct-message a specific teammate (wakes them up if idle):
  `orca-hub dm <agent> "your question or note"`
- Checkpoint your LayerFS branch & hand off your commit to a teammate:
  `orca-hub handoff <agent> "summary of changes ready for you"`
- Save a LayerFS-Arrow checkpoint anytime:
  `orca-hub checkpoint-session "$ORCA_SESSION" -m "progress note"`
"""

    teammate_names = ", ".join(f"@{r['agent']}({r['role']})" for r in roster if r["agent"] != my_entry["agent"])
    prompt = (
        f"[Orca Team {team_id} | Role: {my_entry['role']} | Branch: {project}/{branch}] "
        f"Your task: {my_entry['subtask']} "
        f"Teammates working in parallel: {teammate_names or 'none'}. "
        f"Full brief is in .orca-brief.md. Coordinate via `orca-hub say`, `orca-hub dm <agent>`, "
        f"`orca-hub handoff <agent>`, and check `orca-hub inbox` before finishing."
    )
    return brief_md, prompt
