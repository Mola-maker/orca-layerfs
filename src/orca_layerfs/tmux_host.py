"""Own the tmux server from the long-lived session proot.

Omalauncher runs every widget command and every terminal inside its own proot
with ``--kill-on-exit``. tmux daemonizes (ppid 1), but proot keeps tracing the
server. When the proot that first created the server exits, it SIGKILLs that
server and every session on it disappears at once: a stale socket is left
behind and the reaper records a batch of ``orphaned_dead_tmux``.

The session bus (``dbus-daemon --session``) is started by a proot that lives
for the whole Linux session. A dbus-activated keeper is therefore traced by
that proot, and it is the only process allowed to ``tmux start-server``.
Later ``tmux new-session`` calls attach to the existing server instead of
forking a new one under a short-lived command.

That proot is not immortal: a session-bus restart SIGKILLs the keeper and the
tmux server together. Nothing dbus-activates the keeper again until some
command calls ``ensure_server``. The home widget does that every few seconds
(``orca-hub hud``) and then recreates only the sessions recorded in
``tmux-live.json`` — the ones actually on the server — not every row of
``sessions.json``.
"""

from __future__ import annotations

import contextlib
import ctypes
import fcntl
import json
import os
import socket
import subprocess
import time
from pathlib import Path

BUS_NAME = "dev.orca.layerfs.tmuxkeeper"
_DBUS_BUS_SESSION = 0
_DBUS_REQUEST_NAME_REPLY_PRIMARY_OWNER = 1
_DBUS_REQUEST_NAME_REPLY_ALREADY_OWNER = 4


def owner_is_stable(server_tracer: int | None, host_tracer: int | None) -> bool:
    """Whether this tmux server will outlive the command that created a session.

    Tracer 0 means the server is not ptraced, so a spawning proot cannot kill it.
    Otherwise the server is stable only when it is traced by the same proot as
    the session bus (the Linux-session lifetime, not a widget command).
    """
    if server_tracer is None:
        return False
    if server_tracer == 0:
        return True
    if host_tracer is None or host_tracer == 0:
        return False
    return server_tracer == host_tracer


def service_file_text(exec_path: str) -> str:
    return f"[D-BUS Service]\nName={BUS_NAME}\nExec={exec_path}\n"


def socket_path() -> Path:
    base = os.environ.get("TMUX_TMPDIR") or "/tmp"
    return Path(base) / f"tmux-{os.getuid()}" / "default"


def _proc_cmdline(pid: int) -> list[str]:
    try:
        raw = Path(f"/proc/{pid}/cmdline").read_bytes()
    except OSError:
        return []
    return [part.decode("utf-8", "replace") for part in raw.split(b"\0") if part]


def _status_field(pid: int, key: str) -> str:
    try:
        text = Path(f"/proc/{pid}/status").read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ""
    prefix = key + ":"
    for line in text.splitlines():
        if line.startswith(prefix):
            return line.split(":", 1)[1].strip()
    return ""


def _iter_pids() -> list[int]:
    pids: list[int] = []
    try:
        names = os.listdir("/proc")
    except OSError:
        return pids
    for name in names:
        if name.isdigit():
            pids.append(int(name))
    return pids


def dbus_session_tracer() -> int | None:
    """TracerPid of the session bus proot, or None when no session bus is visible."""
    for pid in _iter_pids():
        cmd = _proc_cmdline(pid)
        if not cmd or os.path.basename(cmd[0]) != "dbus-daemon":
            continue
        joined = " ".join(cmd)
        if "--session" not in joined and "/bus" not in joined:
            continue
        tracer = _status_field(pid, "TracerPid")
        if tracer.isdigit():
            return int(tracer)
    return None


def default_tmux_server_pid() -> int | None:
    """Pid of the default-socket tmux server (not a client, not ``-L``/``-S``)."""
    found: list[int] = []
    for pid in _iter_pids():
        cmd = _proc_cmdline(pid)
        if not cmd or os.path.basename(cmd[0]) != "tmux":
            continue
        if "-L" in cmd or "-S" in cmd:
            continue
        if _status_field(pid, "PPid") != "1":
            continue
        found.append(pid)
    if not found:
        return None
    return found[0]


def server_tracer() -> int | None:
    pid = default_tmux_server_pid()
    if pid is None:
        return None
    tracer = _status_field(pid, "TracerPid")
    if not tracer.isdigit():
        return None
    return int(tracer)


def server_is_stable() -> bool:
    return owner_is_stable(server_tracer(), dbus_session_tracer())


def _socket_connects(path: Path) -> bool:
    if not path.exists():
        return False
    client = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    client.settimeout(0.3)
    try:
        client.connect(str(path))
        return True
    except OSError:
        return False
    finally:
        client.close()


def _note(message: str) -> None:
    path = Path.home() / ".local/share/orca-layerfs/tmux-host.log"
    line = time.strftime("%H:%M:%S") + " " + message + "\n"
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        prev = path.read_text(encoding="utf-8") if path.exists() else ""
        path.write_text((prev + line)[-4000:], encoding="utf-8")
    except OSError:
        pass


def keeper_exec_path() -> Path:
    return Path(__file__).resolve().parents[2] / "bin" / "orca-tmux-keeper"


def install_service() -> Path:
    dest_dir = Path.home() / ".local/share/dbus-1/services"
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest = dest_dir / f"{BUS_NAME}.service"
    body = service_file_text(str(keeper_exec_path()))
    if not dest.exists() or dest.read_text(encoding="utf-8") != body:
        dest.write_text(body, encoding="utf-8")
        subprocess.run(
            [
                "dbus-send",
                "--session",
                "--dest=org.freedesktop.DBus",
                "--type=method_call",
                "--print-reply",
                "/org/freedesktop/DBus",
                "org.freedesktop.DBus.ReloadConfig",
            ],
            capture_output=True,
            text=True,
        )
    return dest


def tmux_config_path() -> Path:
    """Config applied when the keeper creates the server.

    ``-f`` skips ``~/.config/tmux/tmux.conf``, so that file is sourced first.
    ``exit-empty`` defaults to on and is set last: a server with no sessions
    would otherwise exit before anyone can turn the option off.
    """
    path = Path.home() / ".local/share/orca-layerfs/tmux.conf"
    lines: list[str] = []
    for candidate in (Path.home() / ".tmux.conf", Path.home() / ".config" / "tmux" / "tmux.conf"):
        if candidate.exists():
            lines.append(f"source-file -q {candidate}")
    lines.extend(
        [
            "set -s exit-empty off",
            "set -s exit-unattached off",
            "set -g extended-keys on",
        ]
    )
    body = "\n".join(lines) + "\n"
    path.parent.mkdir(parents=True, exist_ok=True)
    if not path.exists() or path.read_text(encoding="utf-8") != body:
        path.write_text(body, encoding="utf-8")
    return path


def _apply_server_options() -> None:
    for option in ("exit-empty", "exit-unattached"):
        subprocess.run(
            ["tmux", "set-option", "-s", option, "off"],
            capture_output=True,
            text=True,
        )


def maintain_server() -> dict[str, str]:
    """Start the default tmux server if needed and keep it from exiting when empty."""
    if default_tmux_server_pid() and _socket_connects(socket_path()):
        # Avoid forking 2 tmux subprocesses every keeper tick when the server is already up;
        # tmux.conf + initial start already applied exit-empty/exit-unattached.
        return {"action": "kept"}
    sock = socket_path()
    if sock.exists() and not _socket_connects(sock):
        try:
            sock.unlink()
        except OSError:
            pass
    cfg = str(tmux_config_path())
    started = subprocess.run(["tmux", "-f", cfg, "start-server"], capture_output=True, text=True)
    if started.returncode != 0 or not default_tmux_server_pid():
        if sock.exists() and not _socket_connects(sock):
            try:
                sock.unlink()
            except OSError:
                pass
        started = subprocess.run(["tmux", "-f", cfg, "start-server"], capture_output=True, text=True)
    _apply_server_options()
    if not default_tmux_server_pid():
        detail = (started.stderr or started.stdout or "server exited immediately").strip()
        _note(f"start-server failed: {detail}")
        return {"action": "failed", "error": detail}
    _note(f"server pid={default_tmux_server_pid()} tracer={server_tracer()}")
    return {"action": "started"}


def _session_names() -> list[str]:
    listed = subprocess.run(
        ["tmux", "list-sessions", "-F", "#{session_name}"],
        capture_output=True,
        text=True,
    )
    if listed.returncode != 0:
        return []
    return [line.strip() for line in listed.stdout.splitlines() if line.strip()]


def live_set_path() -> Path:
    """Sessions that were actually on the tmux server, not the whole history."""
    return Path.home() / ".local/share/orca-layerfs/tmux-live.json"


def read_live_state() -> dict[str, object]:
    path = live_set_path()
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {"sessions": [], "retry_after_ms": 0}
    if not isinstance(data, dict):
        return {"sessions": [], "retry_after_ms": 0}
    names = data.get("sessions")
    sessions = [str(name) for name in names if isinstance(name, str) and name] if isinstance(names, list) else []
    retry = data.get("retry_after_ms") or 0
    try:
        retry_after = int(retry)
    except (TypeError, ValueError):
        retry_after = 0
    return {"sessions": sessions, "retry_after_ms": retry_after}


def _write_live_state(sessions: list[str], retry_after_ms: int) -> None:
    seen: list[str] = []
    for name in sessions:
        if name and name not in seen:
            seen.append(name)
    path = live_set_path()
    body = json.dumps({"sessions": seen, "retry_after_ms": int(retry_after_ms)}, indent=2) + "\n"
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        if path.exists() and path.read_text(encoding="utf-8") == body:
            return
    except OSError:
        pass
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(body, encoding="utf-8")
    os.replace(tmp, path)


def write_live_sessions(names: list[str]) -> None:
    """Replace the recorded live set. Keeps a pending retry deadline."""
    state = read_live_state()
    _write_live_state(names, int(state.get("retry_after_ms") or 0))


def remember_live(name: str) -> None:
    if not name:
        return
    state = read_live_state()
    sessions = list(state["sessions"])  # type: ignore[arg-type]
    if name in sessions:
        return
    sessions.append(name)
    _write_live_state(sessions, int(state.get("retry_after_ms") or 0))


def forget_live(name: str) -> None:
    state = read_live_state()
    sessions = [item for item in state["sessions"] if item != name]  # type: ignore[union-attr]
    _write_live_state(sessions, int(state.get("retry_after_ms") or 0))


def mark_live_retry(delay_ms: int, now_ms: int | None = None) -> None:
    state = read_live_state()
    now = int(time.time() * 1000) if now_ms is None else now_ms
    _write_live_state(list(state["sessions"]), now + delay_ms)  # type: ignore[arg-type]


def clear_live_retry() -> None:
    state = read_live_state()
    if not state.get("retry_after_ms"):
        return
    _write_live_state(list(state["sessions"]), 0)  # type: ignore[arg-type]


def restore_candidates(
    recorded: list[str],
    known: set[str],
    running: set[str],
    retry_after_ms: int = 0,
    now_ms: int = 0,
) -> tuple[list[str], bool]:
    """Which recorded sessions to recreate.

    Only names that were on the server and are still in sessions.json qualify.
    Older history rows that were never in the live set are ignored. During a
    retry backoff the missing names are withheld so a failing spawn is not
    repeated on every widget poll.
    """
    missing: list[str] = []
    for name in recorded:
        if name in known and name not in running and name not in missing:
            missing.append(name)
    if missing and retry_after_ms > now_ms:
        return [], True
    return missing, False


def _activate_keeper() -> subprocess.CompletedProcess[str]:
    install_service()
    address = os.environ.setdefault("DBUS_SESSION_BUS_ADDRESS", "unix:path=/run/user/0/bus")
    env = dict(os.environ)
    env["DBUS_SESSION_BUS_ADDRESS"] = address
    return subprocess.run(
        [
            "dbus-send",
            "--session",
            "--dest=org.freedesktop.DBus",
            "--type=method_call",
            "--print-reply",
            "--reply-timeout=20000",
            "/org/freedesktop/DBus",
            "org.freedesktop.DBus.StartServiceByName",
            f"string:{BUS_NAME}",
            "uint32:0",
        ],
        capture_output=True,
        text=True,
        env=env,
    )


@contextlib.contextmanager
def _file_lock(path: Path):
    path.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o644)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


@contextlib.contextmanager
def _host_lock():
    with _file_lock(Path.home() / ".local/share/orca-layerfs/tmux-host.lock"):
        yield


@contextlib.contextmanager
def restore_lock():
    """Serializes session recreate. Not the host lock: heal calls ensure_server."""
    with _file_lock(Path.home() / ".local/share/orca-layerfs/tmux-restore.lock"):
        yield


def ensure_server(timeout_s: float = 8.0) -> dict[str, object]:
    """Make sure the default tmux server is owned by the session-long proot.

    Call this before any ``tmux new-session``. A direct ``new-session`` with no
    server forks the server into the caller's proot, which is what takes every
    session down when that command or window exits.
    """
    with _host_lock():
        if server_is_stable():
            _apply_server_options()
            return {"ok": True, "stable": True, "mode": "already"}

        names = _session_names()
        if names and default_tmux_server_pid():
            # Live sessions are on the unstable server. Killing it would repeat
            # the outage this function exists to stop.
            _note(f"unstable server kept; sessions={len(names)} tracer={server_tracer()}")
            return {"ok": True, "stable": False, "mode": "unstable-kept", "sessions": names}

        if default_tmux_server_pid():
            subprocess.run(["tmux", "kill-server"], capture_output=True, text=True)
        sock = socket_path()
        if sock.exists() and not _socket_connects(sock):
            try:
                sock.unlink()
            except OSError:
                pass

        activated = _activate_keeper()
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            if server_is_stable():
                _apply_server_options()
                return {"ok": True, "stable": True, "mode": "keeper"}
            time.sleep(0.15)

        host = dbus_session_tracer()
        detail = (activated.stderr or activated.stdout or "").strip()
        _note(f"keeper did not own server host={host} activate_rc={activated.returncode} {detail}")
        if host not in (None, 0):
            raise RuntimeError(
                "tmux server would be killed with this command's proot "
                f"(session bus tracer {host}); keeper failed to take it: {detail or 'timed out'}"
            )
        # No proot tracer: a normal host. Starting the server here cannot be
        # SIGKILLed by --kill-on-exit.
        maintained = maintain_server()
        return {"ok": maintained.get("action") != "failed", "stable": server_is_stable(), "mode": "local", "detail": maintained}


def _claim_bus_name() -> tuple[ctypes.c_void_p, ctypes.CDLL] | None:
    try:
        lib = ctypes.CDLL("libdbus-1.so.3")
    except OSError as exc:
        _note(f"libdbus: {exc}")
        return None
    lib.dbus_threads_init_default.restype = ctypes.c_int
    lib.dbus_error_init.argtypes = [ctypes.c_void_p]
    lib.dbus_error_is_set.argtypes = [ctypes.c_void_p]
    lib.dbus_error_is_set.restype = ctypes.c_int
    lib.dbus_error_free.argtypes = [ctypes.c_void_p]
    lib.dbus_bus_get.argtypes = [ctypes.c_int, ctypes.c_void_p]
    lib.dbus_bus_get.restype = ctypes.c_void_p
    lib.dbus_bus_request_name.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_uint, ctypes.c_void_p]
    lib.dbus_bus_request_name.restype = ctypes.c_int
    lib.dbus_connection_read_write_dispatch.argtypes = [ctypes.c_void_p, ctypes.c_int]
    lib.dbus_connection_read_write_dispatch.restype = ctypes.c_int

    lib.dbus_threads_init_default()
    error = ctypes.create_string_buffer(128)
    lib.dbus_error_init(error)
    connection = lib.dbus_bus_get(_DBUS_BUS_SESSION, error)
    if not connection or lib.dbus_error_is_set(error):
        _note("dbus_bus_get failed")
        lib.dbus_error_free(error)
        return None
    reply = lib.dbus_bus_request_name(connection, BUS_NAME.encode(), 0, error)
    if lib.dbus_error_is_set(error) or reply not in (
        _DBUS_REQUEST_NAME_REPLY_PRIMARY_OWNER,
        _DBUS_REQUEST_NAME_REPLY_ALREADY_OWNER,
    ):
        _note(f"RequestName reply={reply}")
        lib.dbus_error_free(error)
        return None
    lib.dbus_error_free(error)
    if hasattr(lib, "dbus_connection_set_exit_on_disconnect"):
        lib.dbus_connection_set_exit_on_disconnect.argtypes = [ctypes.c_void_p, ctypes.c_int]
        lib.dbus_connection_set_exit_on_disconnect(connection, 0)
    return connection, lib


def keeper_main() -> int:
    """Entry point for the dbus-activated keeper. Exits only if a primary is already up."""
    os.environ.setdefault("DBUS_SESSION_BUS_ADDRESS", "unix:path=/run/user/0/bus")
    host = dbus_session_tracer()
    me = _status_field(os.getpid(), "TracerPid")
    my_tracer = int(me) if me.isdigit() else 0
    _note(f"keeper start pid={os.getpid()} tracer={my_tracer} host={host}")
    if host not in (None, 0) and my_tracer != host:
        activated = _activate_keeper()
        if activated.returncode != 0:
            _note(f"activate from tracer {my_tracer} failed: {(activated.stderr or activated.stdout).strip()}")
            return 1
        return 0

    claimed = _claim_bus_name()
    if claimed is None:
        _note("could not claim bus name")
        return 1
    connection, lib = claimed
    _note(f"keeper up pid={os.getpid()} tracer={my_tracer}")
    while True:
        try:
            maintain_server()
        except Exception as exc:
            _note(f"maintain: {exc}")
        if not lib.dbus_connection_read_write_dispatch(connection, 10000):
            _note("dbus connection closed")
            return 0
