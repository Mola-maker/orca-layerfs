"""Magpie-inspired Cross-Agent Shared Memory & Workspace Snapshot (`memory.py`).

Design mirrored from `yetone/magpie/docs/subsystems/memory.md`:
- Source of truth: one Markdown file per memory (`memory/<id>.md`) with YAML
  frontmatter (`scope`, `kind`, `origin`, `status`, `pinned`, `tags`, `created`, `updated`).
- Scope: `global` | `project:<name>` | `agent:<key>`.
- Kind: `profile` | `preference` | `rule` | `reference` | `fact` | `procedure` | `episode`.
- Budget-fitted Digest (`build_digest`): ranks memories (pinned -> kind priority ->
  recency) and fits them cleanly into a character budget for automatic injection
  into every agent's `.orca-brief.md` and `SessionStart` context.
- Workspace Snapshot (`workspace_snapshot`): fast Magpie `fasttools` style summary
  of project files, LayerFS branch/commit, and recent git/LayerFS state.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import re
import time
import uuid
from pathlib import Path
from typing import Any

from .arrow_store import DEFAULT_HOME, _atomic_write_bytes

VALID_KINDS = ("profile", "preference", "rule", "reference", "fact", "procedure", "episode")
KIND_RANK = {k: i for i, k in enumerate(VALID_KINDS)}
GLOBAL_KINDS = {"profile", "preference", "rule"}


def _iso_now() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime())


def _parse_md(path: Path) -> dict[str, Any] | None:
    try:
        raw = path.read_text(encoding="utf-8")
    except OSError:
        return None
    if not raw.startswith("---\n"):
        # Hand-added plain markdown file -> global fact (Magpie rule)
        return {
            "id": path.stem,
            "scope": "global",
            "kind": "fact",
            "origin": "user",
            "status": "active",
            "pinned": False,
            "tags": [],
            "created": "",
            "updated": "",
            "text": raw.strip(),
        }
    end = raw.find("\n---\n", 4)
    if end < 0:
        return None
    fm_lines = raw[4:end].splitlines()
    body = raw[end + 5 :].strip()
    meta: dict[str, Any] = {
        "id": path.stem,
        "scope": "global",
        "kind": "fact",
        "origin": "agent",
        "status": "active",
        "pinned": False,
        "tags": [],
        "created": "",
        "updated": "",
        "text": body,
    }
    for ln in fm_lines:
        if ":" not in ln:
            continue
        k, v = ln.split(":", 1)
        k = k.strip()
        v = v.strip()
        if k == "pinned":
            meta["pinned"] = v.lower() == "true"
        elif k == "tags":
            meta["tags"] = [t.strip() for t in v.strip("[]").split(",") if t.strip()]
        elif k in meta:
            meta[k] = v.strip('"').strip("'")
    return meta


def _format_md(mem: dict[str, Any]) -> str:
    tags_s = ", ".join(mem.get("tags") or [])
    return (
        "---\n"
        f"scope: {mem['scope']}\n"
        f"kind: {mem['kind']}\n"
        f"origin: {mem['origin']}\n"
        f"status: {mem['status']}\n"
        f"pinned: {'true' if mem.get('pinned') else 'false'}\n"
        f"tags: [{tags_s}]\n"
        f"created: {mem['created']}\n"
        f"updated: {mem['updated']}\n"
        "---\n"
        f"{mem['text'].strip()}\n"
    )


class SharedMemory:
    """Markdown-backed cross-agent shared memory with budget-fitted digest."""

    def __init__(self, home: Path | str | None = None) -> None:
        self.home = Path(home) if home else DEFAULT_HOME
        self.dir = self.home / "memory"
        self.dir.mkdir(parents=True, exist_ok=True)
        self.lock_path = self.dir / "memory.lock"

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

    def list_all(self, include_archived: bool = False) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        with self._lock(exclusive=False):
            for f in sorted(self.dir.glob("*.md")):
                m = _parse_md(f)
                if not m:
                    continue
                if not include_archived and m.get("status") != "active":
                    continue
                out.append(m)
        return out

    def save(
        self,
        text: str,
        kind: str = "fact",
        scope: str = "",
        project: str = "",
        origin: str = "agent",
        tags: list[str] | None = None,
        pinned: bool = False,
    ) -> dict[str, Any]:
        clean = text.strip()
        if not clean:
            raise ValueError("memory text cannot be empty")
        if kind not in VALID_KINDS:
            kind = "fact"
        if not scope:
            scope = "global" if kind in GLOBAL_KINDS or not project else f"project:{project}"

        now = _iso_now()
        with self._lock(exclusive=True):
            # Deduplicate identical text in same scope (Magpie TestSaveKeepsOneOfTheSameText)
            for f in self.dir.glob("*.md"):
                existing = _parse_md(f)
                if existing and existing["scope"] == scope and existing["text"] == clean and existing["status"] == "active":
                    existing["updated"] = now
                    if tags:
                        existing["tags"] = sorted(set((existing.get("tags") or []) + tags))
                    if pinned:
                        existing["pinned"] = True
                    _atomic_write_bytes(f, _format_md(existing).encode("utf-8"))
                    return existing

            mid = uuid.uuid4().hex[:10]
            mem = {
                "id": mid,
                "scope": scope,
                "kind": kind,
                "origin": origin,
                "status": "active",
                "pinned": bool(pinned),
                "tags": [t.strip() for t in (tags or []) if t.strip()],
                "created": now,
                "updated": now,
                "text": clean,
            }
            _atomic_write_bytes(self.dir / f"{mid}.md", _format_md(mem).encode("utf-8"))
            return mem

    def forget(self, mem_id: str) -> dict[str, Any]:
        path = self.dir / f"{mem_id}.md"
        if not path.exists():
            return {"ok": False, "error": f"memory not found: {mem_id}"}
        with self._lock(exclusive=True):
            mem = _parse_md(path)
            if not mem:
                return {"ok": False, "error": "unparseable memory"}
            mem["status"] = "archived"
            mem["updated"] = _iso_now()
            _atomic_write_bytes(path, _format_md(mem).encode("utf-8"))
            return {"ok": True, "id": mem_id, "status": "archived"}

    def search(self, query: str = "", project: str = "", agent: str = "", limit: int = 12) -> list[dict[str, Any]]:
        all_mems = self.list_all(include_archived=False)
        allowed_scopes = {"global"}
        if project:
            allowed_scopes.add(f"project:{project}")
        if agent:
            allowed_scopes.add(f"agent:{agent}")

        q_tokens = [t for t in re.split(r"[\s,./:_-]+", query.lower().strip()) if t]
        scored: list[tuple[int, str, dict[str, Any]]] = []
        for m in all_mems:
            if (project or agent) and m["scope"] not in allowed_scopes:
                continue
            hay = f"{m['text']} {' '.join(m.get('tags') or [])} {m['kind']} {m['scope']}".lower()
            if not q_tokens:
                score = 10
            else:
                hits = sum(1 for tok in q_tokens if tok in hay)
                if hits == 0:
                    continue
                score = hits * 10
            if m.get("pinned"):
                score += 20
            score += max(0, 7 - KIND_RANK.get(m["kind"], 7))
            scored.append((score, m.get("updated", ""), m))

        scored.sort(key=lambda x: (x[0], x[1]), reverse=True)
        return [x[2] for x in scored[:limit]]

    def build_digest(self, project: str = "", agent: str = "", budget_chars: int = 2400) -> str:
        """Build a Magpie-style budget-fitted memory digest for injection into agent briefs."""
        mems = self.search(query="", project=project, agent=agent, limit=40)
        if not mems:
            return ""
        mems.sort(key=lambda m: (not m.get("pinned", False), KIND_RANK.get(m["kind"], 9), m.get("updated", "")))
        lines = ["## Shared Cross-Agent Memory (via Orca Memory)"]
        used = len(lines[0])
        for m in mems:
            pin = "[PIN] " if m.get("pinned") else ""
            entry = f"- {pin}[{m['scope']}/{m['kind']}] {m['text']}"
            if used + len(entry) + 1 > budget_chars:
                break
            lines.append(entry)
            used += len(entry) + 1
        return "\n".join(lines) if len(lines) > 1 else ""


def workspace_snapshot(workspace: Path | str, project: str = "", branch: str = "", max_chars: int = 1200) -> str:
    """Fast Magpie `fasttools` SessionStart workspace snapshot."""
    ws = Path(workspace)
    if not ws.is_dir():
        return ""
    try:
        top = sorted(
            f"{e.name}/" if e.is_dir() else e.name
            for e in os.scandir(ws)
            if not e.name.startswith(".orca-") and e.name not in (".tmp", ".cache")
        )[:25]
    except OSError:
        top = []
    snap = (
        f"Workspace: `{ws}`\n"
        f"LayerFS: `{project or '(raw)'}` / `{branch or '-'}`\n"
        f"Top-level entries: {', '.join(top) if top else '(empty)'}"
    )
    return snap[:max_chars]
