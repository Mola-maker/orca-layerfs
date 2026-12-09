# R2: Agent Lifecycle GC and Android-15 Auto-Reaper

## Scope and integration
- Add an in-process reaper to `OrcaOrchestrator`; expose `reap_once(dry_run=False)`
  through `orca-hub reap [--dry-run]`. No daemon, cron, or systemd.
- Drive sweeps from existing short-lived CLI/HUD calls and opportunistic timer
  hooks in a terminal window. Serialize with a cross-process `flock` so HUD,
  MCP, and tmux hooks cannot race; use one OS thread at most per process.
- Keep the hot `list_sessions(include_dirty=False)` path fork-light: reuse its
  single tmux query, direct `/proc` walk, and screen analysis. Do not import
  Arrow/pyarrow until checkpoint/archive work actually runs.

## Session state and triggers
- Managed means `sname in sessions.json`; never reap user shell/unmanaged panes.
- Track `state_since_ms`, `last_activity_ms`, `last_capture_hash`, `rss_kb`,
  `last_checkpoint_ms/commit`, `reap_after_ms`, `pinned`, and `archive_path`
  in session metadata. Persist each sweep atomically.
- Activity = changed capture-pane content/hash, output/file mtimes, bus input,
  or process-tree CPU ticks. Screen heuristics alone must not reset idle time.
- `working`, `needs-you`, and permission dialogs are never idle candidates.
  Reconfirm classification immediately before destructive action.

## Auto-checkpoint (before archival, stop, or idle eviction)
- For dirty managed LayerFS branches, call `store.checkpoint(project, branch,
  message="auto-reaper ...", author=agent)` with a timeout; record commit ID.
- Skip identical unchanged trees by comparing workspace fingerprint to the last
  successful checkpoint fingerprint. Retry transient errors with backoff.
- Checkpoint failure blocks deletion of the agentenv and branch workspace;
  retain the tmux session and report `deferred`, unless emergency eviction is
  explicitly forced (then archive evidence and mark checkpoint incomplete).

## Archive contract
- Create `sessions_history/<session>/<UTC-stamp>-<uuid>/` containing
  `metadata.json`, `transcript.txt` (bounded full scrollback, fallback noted),
  `native/` (agent transcript/config exports copied, never followed),
  `events.jsonl` (bus/board/telemetry summary), and `archive.json` checksums.
- Write to a temporary sibling directory, fsync files, rename atomically, and
  fsync the parent. Only a complete archive permits transcript source removal.
- Preserve original metadata (agent/project/branch/team/task/workspace, commits,
  reason, final state, RSS, timestamps); publish a pointer in `sessions.json`.
- Copy agent transcripts from `iso_dir` before `cleanup_session_env`; prefer
  native files (JSONL/SQLite via backup API), with tmux capture as fallback.
  Never copy credentials, symlink targets, tokens, or whole auth directories.

## Reaping policy
- Done: archive + checkpoint, then stop after short grace (default 60s).
- Idle: archive + checkpoint after `ORCA_IDLE_REAP_MS` (default 30m); longer
  for pinned sessions. Error sessions retain a configurable diagnostic grace.
- High RSS: sort by subtree RSS descending; evict lowest-value idle/done
  candidates first when total managed RSS exceeds `ORCA_RSS_BUDGET_MB`.
  Working sessions are only evicted under explicit emergency policy.
- Stop with `tmux kill-session`, bounded timeout, then kill only the recorded
  managed pane/process subtree if it survives (start-time/PID-reuse guarded).
- After archive succeeds, call `cleanup_session_env`, remove per-session
  `.tmp`/`.cache` only when no live session shares that workspace, delete live
  metadata, retain history/pointer and LayerFS branch/commits.
- Handle missing tmux sessions and already-dead panes as GC candidates; retry
  failures idempotently. Never delete user configs or follow credential links.

## Dynamic phantom-process budget (Android 15 cap: 32)
- Compute from one direct `/proc` snapshot: count all visible numeric PIDs,
  states (exclude zombies), and ancestry; estimate proot/Android overhead with
  `ORCA_PHANTOM_BASE` (default 4). Reserve `ORCA_PHANTOM_RESERVE` (default 4).
- Effective cap = max(4, 32 - base - reserve - non_agent_visible), clamped to
  `ORCA_MAX_CONCURRENT` (default 5). Charge per-agent peak subtree count, not
  one slot: predicted = current + (peak_subtree - live_subtree) + launch cost.
- Shared/PSS pages avoid RSS double-counting across proot views; still use RSS
  subtree as a conservative secondary signal. `/proc` misses count as unknown.
- Admission gate in `spawn`, `_launch_ready_tasks`, and `fanout`: lock budget,
  reserve estimated processes/metadata before tmux launch, release on failure.
  Prefer lean `exec`/`--no-mcp` launches when utilization is high; defer waves
  rather than oversubscribe. Sweeps stop one new launch at a time.
- Recompute each sweep and before every launch; use hysteresis (restore only
  below low watermark) and jitter. No unbounded polling or subprocess fan-out.
- Publish `phantom.json` diagnostics: visible count, estimate, cap, per-session
  charge, deferred launches. Backpressure means deferred, not failed tasks.

## Verification
- Tests: checkpoint/archive ordering, partial-archive crash recovery, symlink
  safety, unmanaged-session exclusion, PID reuse, idempotent retries, dead panes,
  idle/activity transitions, RSS ordering, and concurrent reap/spawn locking.
- Budget tests use synthetic `/proc` trees around 20/28/32 counts, unknown/missing
  entries, failed launches, and release accounting; no Android API dependency.
