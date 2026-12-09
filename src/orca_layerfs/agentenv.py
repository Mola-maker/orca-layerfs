"""Magpie-inspired hybrid layered environment isolation (`agentenv`).

Each concurrent agent session receives:
1. Isolated LayerFS-Arrow code workspace with TMPDIR and XDG_CACHE_HOME pinned
   to `<workspace>/.tmp` and `<workspace>/.cache`.
2. Isolated per-session config home (`~/.local/share/orca-layerfs/agent-envs/<session>/`)
   mapping each agent's official config env vars (mirroring Magpie's
   `internal/agentenv/agentenv.go`), while symlinking existing user auth/OAuth
   credential files read-only so users never have to log in again.
3. Automatic injection of the unified `orca-hub mcp` stdio server into each
   isolated session's MCP config without mutating the user's real ~/.claude,
   ~/.codex, or ~/.gemini configs.
"""

from __future__ import annotations

import json
import os
import re
import shutil
from pathlib import Path
from typing import Any


def _valid_session_name(session_name: str) -> str:
    """Validate session name so `agent-envs/<session>` can never escape the directory."""
    if not session_name or "/" in session_name or "\\" in session_name or ".." in session_name:
        raise ValueError(f"unsafe session name: {session_name!r}")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,95}", session_name):
        raise ValueError(f"invalid session name: {session_name!r}")
    return session_name

# Mirror of Magpie's internal/agentenv/agentenv.go + Orca's BYOS subscription & BYOK API-key contract
AGENT_ENV_SPECS: dict[str, dict[str, Any]] = {
    "claude": {
        "env_var": "CLAUDE_CONFIG_DIR",
        "real_dir": "~/.claude",
        "cred_files": [".credentials.json", "credentials.json", "settings.json"],
        "extra_home_files": ["~/.claude.json"],
        "auth_markers": ["~/.claude/.credentials.json", "~/.claude/credentials.json"],
        "env_keys": ["ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN"],
        "login_cmd": "claude login",
        "mcp_file": "settings.json",
        "mcp_format": "claude",
    },
    "codex": {
        "env_var": "CODEX_HOME",
        "real_dir": "~/.codex",
        "cred_files": ["auth.json", "credentials.json", "config.toml"],
        "auth_markers": ["~/.codex/auth.json"],
        "env_keys": ["OPENAI_API_KEY"],
        "login_cmd": "codex login",
        "mcp_file": "config.toml",
        "mcp_format": "codex_toml",
    },
    "kimi": {
        "env_var": "KIMI_CODE_HOME",
        "real_dir": "~/.kimi-code",
        "cred_files": [
            "credentials",
            "oauth",
            "config.toml",
            "tui.toml",
            "device_id",
            "tui-mode-prompt.json",
            "workspace-trust",
            "experimental-migrations.json",
        ],
        "auth_markers": ["~/.kimi-code/credentials", "~/.kimi-code/oauth"],
        "env_keys": ["KIMI_API_KEY", "MOONSHOT_API_KEY"],
        "login_cmd": "kimi login",
        "mcp_file": "mcp.json",
        "mcp_format": "standard_json",
    },
    "agy": {
        "env_var": "GEMINI_CLI_HOME",
        "real_dir": "~/.gemini",
        "cred_files": ["antigravity-cli", "config", "oauth_creds.json", "google_accounts.json"],
        "auth_markers": ["~/.gemini/antigravity-cli", "~/.gemini/oauth_creds.json"],
        "env_keys": ["GEMINI_API_KEY"],
        "login_cmd": "agy login",
        "mcp_file": "settings.json",
        "mcp_format": "standard_json",
    },
    "opencode": {
        "env_var": "OPENCODE_CONFIG_DIR",
        "real_dir": "~/.config/opencode",
        "cred_files": ["opencode.json", "tui.json", "auth.json"],
        "auth_markers": ["~/.local/share/opencode/auth.json", "~/.config/opencode/auth.json"],
        "env_keys": ["OPENCODE_API_KEY", "ANTHROPIC_API_KEY", "OPENAI_API_KEY"],
        "login_cmd": "opencode auth login",
        "mcp_file": "opencode.json",
        "mcp_format": "opencode_json",
    },
    "cursor-agent": {
        "env_var": "CURSOR_CONFIG_DIR",
        "real_dir": "~/.cursor",
        "cred_files": ["auth.json", "cli-config.json", "agent-cli-state.json", "credentials.json"],
        "auth_markers": ["~/.cursor/auth.json", "~/.cursor/credentials.json"],
        "env_keys": ["CURSOR_API_KEY"],
        "login_cmd": "cursor-agent login",
        "mcp_file": "mcp.json",
        "mcp_format": "standard_json",
    },
    "pi": {
        "env_var": "PI_CODING_AGENT_DIR",
        "real_dir": "~/.pi/agent",
        "cred_files": ["auth.json", "models.json", "models-store.json", "settings.json", "themes"],
        "auth_markers": ["~/.pi/agent/auth.json", "~/.pi/agent/models.json"],
        "env_keys": ["OPENAI_API_KEY", "ANTHROPIC_API_KEY", "DEEPSEEK_API_KEY", "GEMINI_API_KEY", "OPENROUTER_API_KEY"],
        "login_cmd": "pi auth login",
        "mcp_file": "mcp.json",
        "mcp_format": "standard_json",
    },
    "mcode": {
        "env_var": "MINIMAX_DATA_DIR",
        "real_dir": "~/.minimax",
        "cred_files": ["auth", "config.yaml", ".config-state.json", "preferences", "v2"],
        "auth_markers": ["~/.minimax/auth", "~/.minimax/config.yaml"],
        "env_keys": ["MINIMAX_API_KEY"],
        "login_cmd": "mcode login",
        "mcp_file": "mcp.json",
        "mcp_format": "standard_json",
    },
    "grok": {
        "env_var": "GROK_HOME",
        "real_dir": "~/.grok",
        "cred_files": ["auth.json", "config.toml", "agent_id", "models_cache.json", "settings_cache.json"],
        "auth_markers": ["~/.grok/auth.json"],
        "env_keys": ["XAI_API_KEY"],
        "login_cmd": "grok login",
        "mcp_file": "mcp.json",
        "mcp_format": "standard_json",
    },
}


def inspect_agent_auth(agent_key: str) -> dict[str, Any]:
    """Orca BYOS + BYOK readiness check: distinguishes native subscription, API key, or unsubscribed."""
    spec = AGENT_ENV_SPECS.get(agent_key)
    if not spec:
        return {"authenticated": False, "auth_kind": "none", "source": "", "login_cmd": ""}
    login_cmd = spec.get("login_cmd", f"{agent_key} login")

    # 1. Native CLI subscription / OAuth credential files on disk (BYOS)
    for m in spec.get("auth_markers") or []:
        p = Path(m).expanduser()
        if p.is_file():
            try:
                raw = p.read_text(encoding="utf-8", errors="ignore").strip()
                if len(raw) > 2 and raw not in ("{}", "[]", "null"):
                    return {"authenticated": True, "auth_kind": "subscription", "source": str(p), "login_cmd": login_cmd}
            except OSError:
                continue
        elif p.is_dir():
            try:
                non_empty = [c for c in p.iterdir() if not c.name.endswith(".lock")]
                if non_empty:
                    return {"authenticated": True, "auth_kind": "subscription", "source": str(p), "login_cmd": login_cmd}
            except OSError:
                continue

    # 2. Bring-Your-Own-Key environment variables (BYOK)
    for env_k in spec.get("env_keys") or []:
        if os.environ.get(env_k, "").strip():
            return {"authenticated": True, "auth_kind": "api_key", "source": f"env:{env_k}", "login_cmd": login_cmd}

    return {"authenticated": False, "auth_kind": "none", "source": "", "login_cmd": login_cmd}


def has_agent_auth(agent_key: str) -> bool:
    """Check whether this agent has an active subscription or BYOK API key."""
    return bool(inspect_agent_auth(agent_key)["authenticated"])

# All env vars cleared before injecting the target agent's isolated env so sibling
# agents' inherited variables never bleed across sessions (Magpie #522).
ALL_AGENT_ENV_VARS: tuple[str, ...] = tuple(spec["env_var"] for spec in AGENT_ENV_SPECS.values()) + (
    "CLAUDE_CODE_TMPDIR",
    "CODEX_SQLITE_HOME",
    "PI_CODING_AGENT_SESSION_DIR",
    "KIMI_SHARE_DIR",
    "CURSOR_DATA_DIR",
    "OPENCODE_DB",
)


def _orca_hub_bin() -> str:
    return shutil.which("orca-hub") or "/usr/local/bin/orca-hub"


def _symlink_if_exists(src: Path, dst: Path) -> bool:
    if not src.exists() or dst.exists() or dst.is_symlink():
        return False
    dst.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.symlink(str(src), str(dst))
        return True
    except OSError:
        return False


def _inject_mcp_config(iso_dir: Path, spec: dict[str, Any], mcp_env: dict[str, str]) -> Path | None:
    """Write or merge the `orca` stdio MCP server entry inside the isolated session config dir."""
    mcp_file = iso_dir / spec["mcp_file"]
    fmt = spec["mcp_format"]
    hub_bin = _orca_hub_bin()

    # If the target file was symlinked from user's real config, copy it before mutating
    # so we NEVER modify the user's real config file!
    if mcp_file.is_symlink():
        real_target = mcp_file.resolve()
        mcp_file.unlink()
        if real_target.is_file():
            shutil.copy2(real_target, mcp_file)

    if fmt == "codex_toml":
        existing = mcp_file.read_text(encoding="utf-8") if mcp_file.exists() else ""
        if "[mcp_servers.orca]" not in existing:
            env_lines = ", ".join(f'{k} = "{v}"' for k, v in mcp_env.items())
            block = (
                "\n# Injected by Orca x LayerFS-Arrow (session-isolated)\n"
                "[mcp_servers.orca]\n"
                f'command = "{hub_bin}"\n'
                'args = ["mcp"]\n'
                f"env = {{ {env_lines} }}\n"
            )
            mcp_file.write_text(existing + block, encoding="utf-8")
        return mcp_file

    data: dict[str, Any] = {}
    if mcp_file.exists():
        try:
            parsed = json.loads(mcp_file.read_text(encoding="utf-8"))
            if isinstance(parsed, dict):
                data = parsed
        except Exception:
            data = {}

    if fmt == "opencode_json":
        mcp_map = data.setdefault("mcp", {})
        if isinstance(mcp_map, dict):
            mcp_map["orca"] = {
                "type": "local",
                "command": [hub_bin, "mcp"],
                "environment": mcp_env,
                "enabled": True,
            }
    else:
        servers = data.setdefault("mcpServers", {})
        if isinstance(servers, dict):
            servers["orca"] = {
                "command": hub_bin,
                "args": ["mcp"],
                "env": mcp_env,
            }

    mcp_file.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return mcp_file


def prepare_session_env(
    store_home: Path,
    session_name: str,
    agent_key: str,
    workspace: str,
    project: str = "",
    branch: str = "",
    team_id: str = "",
    role: str = "",
    task_id: str = "",
) -> dict[str, Any]:
    """Create a hybrid-isolated agent environment directory and return env overrides + cleanup info."""
    session_name = _valid_session_name(session_name)
    ws_path = Path(workspace)
    tmp_dir = ws_path / ".tmp"
    cache_dir = ws_path / ".cache"
    tmp_dir.mkdir(parents=True, exist_ok=True)
    cache_dir.mkdir(parents=True, exist_ok=True)

    env_overrides: dict[str, str] = {
        "ORCA_SESSION": session_name,
        "ORCA_AGENT": agent_key,
        "ORCA_TEAM": team_id,
        "ORCA_ROLE": role,
        "ORCA_TASK_ID": task_id,
        "LAYERFS_PROJECT": project,
        "LAYERFS_BRANCH": branch,
        "LAYERFS_WORKSPACE": workspace,
        "TMPDIR": str(tmp_dir),
        "XDG_CACHE_HOME": str(cache_dir),
    }

    spec = AGENT_ENV_SPECS.get(agent_key)
    iso_dir: Path | None = None
    linked_creds: list[str] = []
    mcp_path: Path | None = None

    if spec:
        iso_dir = store_home / "agent-envs" / session_name
        iso_dir.mkdir(parents=True, exist_ok=True)
        real_dir = Path(spec["real_dir"]).expanduser()

        # Symlink user's real auth/credential files read-only into isolated dir
        if real_dir.exists():
            for fname in spec["cred_files"]:
                if _symlink_if_exists(real_dir / fname, iso_dir / fname):
                    linked_creds.append(fname)
        for extra in spec.get("extra_home_files") or []:
            ep = Path(extra).expanduser()
            if _symlink_if_exists(ep, iso_dir / ep.name):
                linked_creds.append(ep.name)

        # Keep agy's real ~/.gemini when agy needs its live OAuth dir, only isolate MCP for others
        # or symlink antigravity-cli folder cleanly
        mcp_env = {
            "ORCA_SESSION": session_name,
            "ORCA_AGENT": agent_key,
            "ORCA_TEAM": team_id,
            "ORCA_ROLE": role,
            "ORCA_TASK_ID": task_id,
            "LAYERFS_PROJECT": project,
            "LAYERFS_BRANCH": branch,
            "LAYERFS_WORKSPACE": workspace,
            "ORCA_LAYERFS_HOME": str(store_home),
        }
        mcp_path = _inject_mcp_config(iso_dir, spec, mcp_env)

        # For agy, its own binary reads ~/.gemini/antigravity-cli directly; setting GEMINI_CLI_HOME
        # safely isolates Gemini CLI state while antigravity-cli symlink preserves OAuth tokens.
        env_overrides[spec["env_var"]] = str(iso_dir)
        if agent_key == "claude":
            env_overrides["CLAUDE_CODE_TMPDIR"] = str(tmp_dir)

    return {
        "env": env_overrides,
        "unset": [v for v in ALL_AGENT_ENV_VARS if v not in env_overrides],
        "iso_dir": str(iso_dir) if iso_dir else "",
        "linked_creds": linked_creds,
        "mcp_config": str(mcp_path) if mcp_path else "",
    }


def cleanup_session_env(store_home: Path, session_name: str) -> None:
    session_name = _valid_session_name(session_name)
    base = (store_home / "agent-envs").resolve()
    iso_dir = (base / session_name).resolve()
    if base not in iso_dir.parents:
        raise ValueError(f"session env path escapes agent-envs: {session_name!r}")
    if iso_dir.exists():
        # Removing symlinks inside iso_dir never touches the real credential files
        shutil.rmtree(iso_dir, ignore_errors=True)
