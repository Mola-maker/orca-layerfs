"""Magpie-inspired TUI Screen State Machine & Tiered Dialog Driver (`tuidrive.py`).

Adapts `yetone/magpie/internal/tuidrive` onto tmux as the PTY multiplexer so:
1. Users can still 1-tap `tmux attach` to take over any live agent terminal.
2. Bottom-of-screen `Dialog` detection accurately separates:
   - SAFE onboarding/trust dialogs in isolated LayerFS workspaces -> auto-answered
   - DANGEROUS tool/command permission prompts -> flagged `needs_you` (`ASK!`) for
     1-tap `[ALLOW]` / `[DENY]` on the pixel Orca widget!
3. Per-agent screen foot rules (e.g., Magpie's `TestDrivesAgy`: `? for shortcuts`
   vs `esc to cancel`) classify `working` vs `idle` without false positives.
4. Bracketed paste (`tmux paste-buffer -p`) delivers multi-line prompts cleanly.
"""

from __future__ import annotations

import re
import subprocess
import tempfile
import time
from dataclasses import dataclass
from typing import Any

# Safe dialogs inside isolated LayerFS workspaces (auto-answered once)
SAFE_TRUST_PATTERNS = [
    re.compile(r"do you trust the files in this (folder|directory)", re.I),
    re.compile(r"yes,\s*(i trust|proceed)", re.I),
    re.compile(r"trust this (folder|workspace|directory)", re.I),
    re.compile(r"trust and continue", re.I),
    re.compile(r"trust is remembered for this project", re.I),
    re.compile(r"press enter to continue", re.I),
]

# Dangerous tool / command permission dialogs -> NEVER auto-approve! Surface ASK!
PERMISSION_DIALOG_PATTERNS = [
    re.compile(r"(allow|approve)\s+(once|always|this|tool|command|edit|bash|shell)", re.I),
    re.compile(r"do you want to (run|execute|proceed|allow|make this edit|create|delete)", re.I),
    re.compile(r"(\[y/n\]|\[Y/n\]|\(y/n\)|\[y/N\])"),
    re.compile(r"(waiting for (your )?(approval|confirmation|input)|grant permission|select an option)", re.I),
]

WORKING_INDICATORS = re.compile(
    r"(esc to (cancel|interrupt)|ctrl\+c to (cancel|stop)|working\.\.\.|running\.\.\.|reading\.\.\.|writing\.\.\.|editing\.\.\.|searching\.\.\.|building\.\.\.|compiling\.\.\.|generating\.\.\.|analyzing\.\.\.|⠋|⠙|⠹|⠸|⠼|⠴|⠦|⠧|⠇|⠏|⋯)",
    re.I,
)

GROK_ERROR_LINE = re.compile(r"(turn failed:|agent process exited|was restarted)", re.I)
GROK_IDLE_FOOTER = re.compile(r"(│\s*❯|shift\+tab:mode|ctrl\+x:shortcuts)", re.I)
KIMI_IDLE_FOOTER = re.compile(r"(│\s*>\s*(│|$)|ask when needed.*context:)", re.I)
PI_IDLE_FOOTER = re.compile(r"(↑\d+.*↓\d+.*\(auto\)|step-\d+\s*•)", re.I)
TUI_AGENTS = frozenset({"claude", "codex", "kimi", "agy", "opencode", "cursor-agent", "pi", "mcode", "grok"})

IDLE_PROMPT_LINE = re.compile(r"(^\s*[>❯›$#]\s*$|^\s*>\s+Try\s|^\s*Ask\s+anything|^\s*\?\s+for\s+shortcuts)", re.I)


@dataclass
class ScreenAnalysis:
    state: str                  # working | needs_you | idle | done | error
    dialog_kind: str = ""       # "" | "safe_trust" | "permission"
    dialog_prompt: str = ""
    last_line: str = ""


def analyze_screen(
    agent: str,
    tail_lines: list[str],
    has_child_proc: bool,
    dead: bool = False,
    dead_code: int = 0,
    fallback_title: str = "",
) -> ScreenAnalysis:
    """Magpie-style bottom-of-screen Dialog & per-agent footer state classifier."""
    if dead:
        return ScreenAnalysis(
            state="done" if dead_code == 0 else "error",
            last_line=(tail_lines[-1][:96] if tail_lines else fallback_title),
        )

    # Bottom-of-screen foot window (last 6 non-empty lines, matching Magpie Dialog Foot rule)
    foot_lines = tail_lines[-6:] if tail_lines else []
    foot_text = "\n".join(foot_lines)
    last_line = tail_lines[-1][:96] if tail_lines else fallback_title

    # 1. Check SAFE workspace trust dialog at foot of screen
    for pat in SAFE_TRUST_PATTERNS:
        if pat.search(foot_text):
            return ScreenAnalysis(
                state="needs_you",
                dialog_kind="safe_trust",
                dialog_prompt=last_line,
                last_line=last_line,
            )

    # 2. Check DANGEROUS permission / approval dialog at foot of screen
    for pat in PERMISSION_DIALOG_PATTERNS:
        if pat.search(foot_text):
            # Ignore benign shortcut hint lines like "? for shortcuts"
            if re.fullmatch(r"\s*\?\s*for\s+shortcuts.*", last_line, re.I):
                continue
            return ScreenAnalysis(
                state="needs_you",
                dialog_kind="permission",
                dialog_prompt=foot_lines[-1][:96] if foot_lines else "Permission requested",
                last_line=last_line,
            )

    # 3. Per-agent accurate state machine (mirrors Magpie internal/tuidrive/agy_test.go)
    if agent == "agy":
        if re.search(r"esc to cancel", foot_text, re.I):
            return ScreenAnalysis(state="working", last_line=last_line)
        if re.search(r"\?\s*for\s+shortcuts", foot_text, re.I):
            return ScreenAnalysis(state="idle", last_line=last_line)

    if agent == "claude":
        if re.search(r"esc to interrupt", foot_text, re.I):
            return ScreenAnalysis(state="working", last_line=last_line)

    if agent == "grok":
        if WORKING_INDICATORS.search(foot_text):
            return ScreenAnalysis(state="working", last_line=last_line)
        if GROK_ERROR_LINE.search(foot_text):
            return ScreenAnalysis(state="error", last_line=last_line)
        if GROK_IDLE_FOOTER.search(foot_text):
            return ScreenAnalysis(state="idle", last_line=last_line)

    if agent == "kimi":
        # Strip static model setting label like "K3.1 Pro thinking: high" before checking working status
        cleaned_foot = re.sub(r"thinking:\s*(low|medium|high|auto)", "", foot_text, flags=re.I)
        if WORKING_INDICATORS.search(cleaned_foot) or re.search(r"^\s*thought\b|generating|running\s+\d+\s+command", cleaned_foot, re.I | re.M):
            if not KIMI_IDLE_FOOTER.search(cleaned_foot):
                return ScreenAnalysis(state="working", last_line=last_line)
        if KIMI_IDLE_FOOTER.search(cleaned_foot):
            return ScreenAnalysis(state="idle", last_line=last_line)

    if agent == "pi":
        if WORKING_INDICATORS.search(foot_text):
            return ScreenAnalysis(state="working", last_line=last_line)
        if PI_IDLE_FOOTER.search(foot_text):
            return ScreenAnalysis(state="idle", last_line=last_line)

    # 4. General working vs idle classification
    if WORKING_INDICATORS.search(foot_text):
        return ScreenAnalysis(state="working", last_line=last_line)

    if foot_lines and IDLE_PROMPT_LINE.search(foot_lines[-1]):
        return ScreenAnalysis(state="idle", last_line=last_line)

    if has_child_proc and agent not in ("shell",) and agent not in TUI_AGENTS:
        return ScreenAnalysis(state="working", last_line=last_line)

    return ScreenAnalysis(state="idle", last_line=last_line)


def auto_answer_safe_trust(session: str) -> bool:
    """Auto-accept a safe LayerFS workspace trust prompt by sending Enter."""
    try:
        subprocess.run(["tmux", "send-keys", "-t", session, "Enter"], capture_output=True, timeout=1.5)
        return True
    except Exception:
        return False


def send_bracketed_paste(session: str, text: str, submit: bool = True) -> dict[str, Any]:
    """Deliver multi-line prompts via tmux bracketed paste (`-p`), matching Magpie paste marks."""
    buf_name = f"orca-paste-{session[:18]}"
    with tempfile.NamedTemporaryFile("w", encoding="utf-8", delete=True) as tf:
        tf.write(text)
        tf.flush()
        r1 = subprocess.run(["tmux", "load-buffer", "-b", buf_name, tf.name], capture_output=True, text=True, timeout=2.0)
        if r1.returncode != 0:
            # Fallback to literal send-keys
            subprocess.run(["tmux", "send-keys", "-t", session, "-l", text], check=True, timeout=2.0)
        else:
            subprocess.run(["tmux", "paste-buffer", "-p", "-d", "-b", buf_name, "-t", session], check=True, timeout=2.0)
    if submit:
        time.sleep(0.15)
        subprocess.run(["tmux", "send-keys", "-t", session, "Enter"], check=True, timeout=1.5)
    return {"ok": True, "session": session, "mode": "bracketed-paste", "chars": len(text)}


TUI_READY_RE = re.compile(
    r"(│\s*>|^\s*[>❯›]\s*$|context:\s*0%|ask\s+anything|type\s+a\s+message|for\s+shortcuts|ctrl\+|tab\s+switch)",
    re.IGNORECASE | re.MULTILINE,
)


def wait_and_deliver_prompt(session: str, text: str, agent: str = "", timeout_s: float = 20.0) -> dict[str, Any]:
    """Poll tmux pane until the TUI input box actually boots, then paste + submit reliably."""
    deadline = time.monotonic() + timeout_s
    ready = False
    while time.monotonic() < deadline:
        try:
            r = subprocess.run(
                ["tmux", "capture-pane", "-p", "-t", session, "-S", "-20"],
                capture_output=True,
                text=True,
                timeout=1.5,
            )
            if r.returncode != 0:
                return {"ok": False, "error": "session vanished before TUI ready"}
            screen = r.stdout
            if any(rx.search(screen) for rx in SAFE_TRUST_PATTERNS):
                auto_answer_safe_trust(session)
                time.sleep(1.0)
                continue
            if TUI_READY_RE.search(screen):
                ready = True
                break
        except Exception:
            pass
        time.sleep(0.45)

    time.sleep(0.35 if ready else 0.1)
    res = send_bracketed_paste(session, text, submit=True)
    # Verify submission: some TUIs (like Kimi/OpenCode) need a brief settle before Enter submits a multi-line paste
    time.sleep(0.55)
    try:
        r2 = subprocess.run(
            ["tmux", "capture-pane", "-p", "-t", session, "-S", "-12"],
            capture_output=True,
            text=True,
            timeout=1.5,
        )
        if r2.returncode == 0 and text[:24] in r2.stdout and not WORKING_INDICATORS.search(r2.stdout):
            subprocess.run(["tmux", "send-keys", "-t", session, "Enter"], capture_output=True, timeout=1.5)
    except Exception:
        pass
    res["tui_ready_detected"] = ready
    return res


def respond_permission(session: str, allow: bool = True) -> dict[str, Any]:
    """Respond to an active ASK! permission dialog from the pixel widget's [ALLOW] / [DENY] buttons."""
    if allow:
        # Send 'y' + Enter (works for [y/N], Allow prompts, and Confirm dialogs)
        subprocess.run(["tmux", "send-keys", "-t", session, "y"], check=True, timeout=1.5)
        subprocess.run(["tmux", "send-keys", "-t", session, "Enter"], check=True, timeout=1.5)
        return {"ok": True, "session": session, "decision": "allow"}
    else:
        subprocess.run(["tmux", "send-keys", "-t", session, "n"], check=True, timeout=1.5)
        subprocess.run(["tmux", "send-keys", "-t", session, "Enter"], check=True, timeout=1.5)
        return {"ok": True, "session": session, "decision": "deny"}
