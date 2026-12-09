"""Magpie-inspired Cross-Agent Session Converter (`carry.py`).

Mirrors `yetone/magpie/internal/sessions/carry_convert.go`:
- Normalizes any supported agent's session file into a vendor-neutral `CarryItem`
  list (`user`, `assistant`, `call`, `result`).
- Strips vendor-private reasoning signatures (Claude thinking signatures, Codex
  encrypted_content) and caps individual tool outputs at 64 KiB (`CARRY_RESULT_MAX`).
- Writes a native resumable session file for the target agent (`claude`, `codex`, `pi`)
  OR a clean structured handoff context `.orca-carry-context.md` for all other agents
  (`agy`, `kimi`, `cursor-agent`, `opencode`, `grok`, `mcode`), returning the exact
  resume command!
"""

from __future__ import annotations

import json
import os
import re
import time
import uuid
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

CARRY_RESULT_MAX = 64 * 1024


@dataclass
class CarryItem:
    kind: str           # user | assistant | call | result
    text: str = ""
    name: str = ""
    input_str: str = ""
    shell: str = ""
    workdir: str = ""
    call_id: str = ""
    is_error: bool = False
    ts: str = ""


def _iso_utc() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def _cut(s: str, limit: int = CARRY_RESULT_MAX) -> str:
    if len(s) <= limit:
        return s
    return s[:limit] + f"\n... [truncated {len(s) - limit} chars by orca carry]"


def _encode_claude_cwd(cwd: str) -> str:
    # Claude Code encodes /root/myproj -> -root-myproj
    return re.sub(r"[^A-Za-z0-9_-]", "-", cwd)


# ---- Readers (Source Agent -> []CarryItem) -----------------------------------

def read_claude_jsonl(path: Path) -> list[CarryItem]:
    items: list[CarryItem] = []
    for raw in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        raw = raw.strip()
        if not raw:
            continue
        try:
            obj = json.loads(raw)
        except Exception:
            continue
        typ = obj.get("type")
        ts = str(obj.get("timestamp", ""))
        msg = obj.get("message") or {}
        content = msg.get("content")
        if typ == "user":
            if isinstance(content, str) and content.strip():
                items.append(CarryItem(kind="user", text=content.strip(), ts=ts))
            elif isinstance(content, list):
                for blk in content:
                    if not isinstance(blk, dict):
                        continue
                    bt = blk.get("type")
                    if bt == "text" and blk.get("text"):
                        items.append(CarryItem(kind="user", text=str(blk["text"]).strip(), ts=ts))
                    elif bt == "tool_result":
                        out = blk.get("content", "")
                        if isinstance(out, list):
                            out = "\n".join(str(x.get("text", "")) for x in out if isinstance(x, dict))
                        items.append(CarryItem(
                            kind="result",
                            text=_cut(str(out)),
                            call_id=str(blk.get("tool_use_id", "")),
                            is_error=bool(blk.get("is_error")),
                            ts=ts,
                        ))
        elif typ == "assistant" and isinstance(content, list):
            for blk in content:
                if not isinstance(blk, dict):
                    continue
                bt = blk.get("type")
                if bt == "text" and blk.get("text"):
                    items.append(CarryItem(kind="assistant", text=str(blk["text"]).strip(), ts=ts))
                elif bt == "tool_use":
                    name = str(blk.get("name", ""))
                    inp = blk.get("input") or {}
                    shell = str(inp.get("command", "")) if name.lower() == "bash" and isinstance(inp, dict) else ""
                    items.append(CarryItem(
                        kind="call",
                        name=name,
                        input_str=json.dumps(inp, ensure_ascii=False),
                        shell=shell,
                        call_id=str(blk.get("id", "")),
                        ts=ts,
                    ))
    return items


def read_codex_jsonl(path: Path) -> list[CarryItem]:
    items: list[CarryItem] = []
    for raw in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        raw = raw.strip()
        if not raw:
            continue
        try:
            obj = json.loads(raw)
        except Exception:
            continue
        typ = obj.get("type")
        ts = str(obj.get("timestamp", ""))
        payload = obj.get("payload") if isinstance(obj.get("payload"), dict) else obj
        if typ == "response_item":
            pt = payload.get("type")
            if pt == "message":
                role = payload.get("role", "")
                parts = payload.get("content") or []
                txt = "\n".join(
                    str(p.get("text", ""))
                    for p in parts
                    if isinstance(p, dict) and p.get("text")
                ).strip()
                if txt and role in ("user", "assistant"):
                    items.append(CarryItem(kind=role, text=txt, ts=ts))
            elif pt == "function_call":
                name = str(payload.get("name", ""))
                args = str(payload.get("arguments", "{}"))
                shell = ""
                if name in ("exec_command", "shell"):
                    try:
                        shell = str(json.loads(args).get("cmd") or json.loads(args).get("command") or "")
                    except Exception:
                        pass
                items.append(CarryItem(
                    kind="call",
                    name=name,
                    input_str=args,
                    shell=shell,
                    call_id=str(payload.get("call_id", "")),
                    ts=ts,
                ))
            elif pt == "function_call_output":
                items.append(CarryItem(
                    kind="result",
                    text=_cut(str(payload.get("output", ""))),
                    call_id=str(payload.get("call_id", "")),
                    ts=ts,
                ))
    return items


def read_pi_jsonl(path: Path) -> list[CarryItem]:
    items: list[CarryItem] = []
    for raw in path.read_text(encoding="utf-8", errors="ignore").splitlines():
        raw = raw.strip()
        if not raw:
            continue
        try:
            obj = json.loads(raw)
        except Exception:
            continue
        if obj.get("type") != "message":
            continue
        msg = obj.get("message") or {}
        role = msg.get("role", "")
        ts = str(obj.get("timestamp", ""))
        content = msg.get("content")
        if role in ("user", "assistant"):
            if isinstance(content, str) and content.strip():
                items.append(CarryItem(kind=role, text=content.strip(), ts=ts))
            elif isinstance(content, list):
                txt = "\n".join(str(b.get("text", "")) for b in content if isinstance(b, dict) and b.get("type") == "text").strip()
                if txt:
                    items.append(CarryItem(kind=role, text=txt, ts=ts))
    return items


def read_generic_transcript(text: str) -> list[CarryItem]:
    """Fallback reader when carrying from a tmux scrollback or agent without known JSONL."""
    clean = text.strip()
    if not clean:
        return []
    return [CarryItem(kind="assistant", text=_cut(clean, 12000), ts=_iso_utc())]


def detect_latest_session_file(agent: str, search_root: Path | None = None) -> Path | None:
    """Locate the most recently modified native session file for an agent."""
    candidates: list[Path] = []
    if agent == "claude":
        base = search_root or (Path.home() / ".claude")
        candidates = list((base / "projects").rglob("*.jsonl")) if (base / "projects").exists() else []
    elif agent == "codex":
        base = search_root or (Path.home() / ".codex")
        candidates = list((base / "sessions").rglob("rollout-*.jsonl")) if (base / "sessions").exists() else []
    elif agent == "pi":
        base = search_root or (Path.home() / ".pi")
        candidates = list(base.rglob("*.jsonl")) if base.exists() else []
    if not candidates:
        return None
    candidates.sort(key=lambda p: p.stat().st_mtime, reverse=True)
    return candidates[0]


# ---- Writers ([]CarryItem -> Target Native Session) --------------------------

def write_claude_jsonl(items: list[CarryItem], target_config_dir: Path, cwd: str) -> tuple[str, Path, str]:
    """Write a native Claude Code session JSONL (using `<synthetic>` model tag like Magpie)."""
    sid = str(uuid.uuid4())
    proj_dir = target_config_dir / "projects" / _encode_claude_cwd(cwd)
    proj_dir.mkdir(parents=True, exist_ok=True)
    out_path = proj_dir / f"{sid}.jsonl"

    lines: list[str] = []
    parent_uuid: str | None = None
    for it in items:
        uid = str(uuid.uuid4())
        ts = it.ts or _iso_utc()
        if it.kind == "user":
            rec = {
                "type": "user",
                "uuid": uid,
                "parentUuid": parent_uuid,
                "sessionId": sid,
                "cwd": cwd,
                "timestamp": ts,
                "message": {"role": "user", "content": it.text},
            }
        elif it.kind == "assistant":
            rec = {
                "type": "assistant",
                "uuid": uid,
                "parentUuid": parent_uuid,
                "sessionId": sid,
                "cwd": cwd,
                "timestamp": ts,
                "message": {"role": "assistant", "model": "<synthetic>", "content": [{"type": "text", "text": it.text}]},
            }
        elif it.kind == "call":
            if it.shell:
                blk = {"type": "tool_use", "id": it.call_id or f"toolu_{uid[:8]}", "name": "Bash", "input": {"command": it.shell}}
                rec = {
                    "type": "assistant",
                    "uuid": uid,
                    "parentUuid": parent_uuid,
                    "sessionId": sid,
                    "cwd": cwd,
                    "timestamp": ts,
                    "message": {"role": "assistant", "model": "<synthetic>", "content": [blk]},
                }
            else:
                rec = {
                    "type": "assistant",
                    "uuid": uid,
                    "parentUuid": parent_uuid,
                    "sessionId": sid,
                    "cwd": cwd,
                    "timestamp": ts,
                    "message": {"role": "assistant", "model": "<synthetic>", "content": [{"type": "text", "text": f"[tool {it.name}] {it.input_str}"}]},
                }
        else:  # result
            rec = {
                "type": "user",
                "uuid": uid,
                "parentUuid": parent_uuid,
                "sessionId": sid,
                "cwd": cwd,
                "timestamp": ts,
                "message": {
                    "role": "user",
                    "content": [{"type": "tool_result", "tool_use_id": it.call_id or "carried", "content": it.text, "is_error": it.is_error}],
                },
            }
        lines.append(json.dumps(rec, ensure_ascii=False))
        parent_uuid = uid

    out_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return sid, out_path, f"claude --resume {sid}"


def write_codex_jsonl(items: list[CarryItem], target_codex_home: Path, cwd: str) -> tuple[str, Path, str]:
    """Write a native Codex rollout JSONL."""
    sid = str(uuid.uuid4())
    day_dir = target_codex_home / "sessions" / time.strftime("%Y/%m/%d", time.gmtime())
    day_dir.mkdir(parents=True, exist_ok=True)
    stamp = time.strftime("%Y-%m-%dT%H-%M-%S", time.gmtime())
    out_path = day_dir / f"rollout-{stamp}-{sid}.jsonl"

    lines: list[str] = [
        json.dumps({
            "timestamp": _iso_utc(),
            "type": "session_meta",
            "payload": {"id": sid, "cwd": cwd, "originator": "orca-carry", "timestamp": _iso_utc()},
        }, ensure_ascii=False)
    ]
    for it in items:
        ts = it.ts or _iso_utc()
        if it.kind in ("user", "assistant"):
            lines.append(json.dumps({
                "timestamp": ts,
                "type": "response_item",
                "payload": {
                    "type": "message",
                    "role": it.kind,
                    "content": [{"type": "input_text" if it.kind == "user" else "output_text", "text": it.text}],
                },
            }, ensure_ascii=False))
        elif it.kind == "call":
            lines.append(json.dumps({
                "timestamp": ts,
                "type": "response_item",
                "payload": {
                    "type": "function_call",
                    "name": "exec_command" if it.shell else (it.name or "tool"),
                    "arguments": json.dumps({"cmd": it.shell}) if it.shell else it.input_str,
                    "call_id": it.call_id or f"call_{uuid.uuid4().hex[:8]}",
                },
            }, ensure_ascii=False))
        elif it.kind == "result":
            lines.append(json.dumps({
                "timestamp": ts,
                "type": "response_item",
                "payload": {
                    "type": "function_call_output",
                    "call_id": it.call_id or "carried",
                    "output": it.text,
                },
            }, ensure_ascii=False))

    out_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return sid, out_path, f"codex resume {sid}"


def write_pi_jsonl(items: list[CarryItem], target_pi_dir: Path, cwd: str) -> tuple[str, Path, str]:
    """Write a native Pi v3 session JSONL."""
    sid = str(uuid.uuid4())
    sess_dir = target_pi_dir / "sessions"
    sess_dir.mkdir(parents=True, exist_ok=True)
    out_path = sess_dir / f"{sid}.jsonl"
    lines = [json.dumps({"type": "session", "version": 3, "id": sid, "cwd": cwd, "timestamp": _iso_utc()})]
    for it in items:
        if it.kind in ("user", "assistant"):
            lines.append(json.dumps({
                "type": "message",
                "timestamp": it.ts or _iso_utc(),
                "message": {"role": it.kind, "content": [{"type": "text", "text": it.text}]},
            }, ensure_ascii=False))
    out_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return sid, out_path, f"pi --session {out_path}"


def write_markdown_carry(items: list[CarryItem], workspace: Path, from_agent: str) -> Path:
    """Universal Markdown carry context readable by any agent (agy, kimi, cursor, grok, opencode, mcode)."""
    out_path = workspace / ".orca-carry-context.md"
    parts = [f"# Carried Session Context (from @{from_agent})\n"]
    for it in items[-40:]:
        if it.kind == "user":
            parts.append(f"## User\n{it.text}\n")
        elif it.kind == "assistant":
            parts.append(f"## Assistant (@{from_agent})\n{it.text}\n")
        elif it.kind == "call":
            parts.append(f"### Tool Call `{it.name}`\n```\n{it.shell or it.input_str}\n```\n")
        elif it.kind == "result":
            parts.append(f"### Tool Result\n```\n{_cut(it.text, 2000)}\n```\n")
    out_path.write_text("\n".join(parts), encoding="utf-8")
    return out_path


def convert_session(
    from_agent: str,
    to_agent: str,
    cwd: str,
    source_file: Path | None = None,
    fallback_text: str = "",
    target_config_dir: Path | None = None,
) -> dict[str, Any]:
    """Convert a session from `from_agent` into `to_agent`'s native format (or universal carry doc)."""
    items: list[CarryItem] = []
    if source_file and source_file.is_file():
        if from_agent == "claude":
            items = read_claude_jsonl(source_file)
        elif from_agent == "codex":
            items = read_codex_jsonl(source_file)
        elif from_agent == "pi":
            items = read_pi_jsonl(source_file)
        else:
            items = read_generic_transcript(source_file.read_text(encoding="utf-8", errors="ignore"))
    if not items and fallback_text:
        items = read_generic_transcript(fallback_text)

    ws = Path(cwd)
    ws.mkdir(parents=True, exist_ok=True)
    md_path = write_markdown_carry(items, ws, from_agent)

    if to_agent == "claude":
        cfg = target_config_dir or (Path.home() / ".claude")
        sid, path, cmd = write_claude_jsonl(items, cfg, cwd)
        return {"ok": True, "format": "claude-native", "session_id": sid, "path": str(path), "command": cmd, "items": len(items), "markdown": str(md_path)}
    if to_agent == "codex":
        cfg = target_config_dir or (Path.home() / ".codex")
        sid, path, cmd = write_codex_jsonl(items, cfg, cwd)
        return {"ok": True, "format": "codex-native", "session_id": sid, "path": str(path), "command": cmd, "items": len(items), "markdown": str(md_path)}
    if to_agent == "pi":
        cfg = target_config_dir or (Path.home() / ".pi")
        sid, path, cmd = write_pi_jsonl(items, cfg, cwd)
        return {"ok": True, "format": "pi-native", "session_id": sid, "path": str(path), "command": cmd, "items": len(items), "markdown": str(md_path)}

    return {
        "ok": True,
        "format": "universal-markdown",
        "session_id": "",
        "path": str(md_path),
        "command": "",
        "items": len(items),
        "markdown": str(md_path),
    }
