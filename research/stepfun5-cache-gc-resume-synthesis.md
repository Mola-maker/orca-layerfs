# StepFun-5 × Orca LayerFS — Memory Cache, Agent GC Reaper & Coder Session Continuity Synthesis

Synthesized from StepFun-5 `pi` research wave `t-c378` (R1–R4) on Android 15 proot ARM64.

## 1. Bounded Mobile ARM64 Memory Cache (`src/orca_layerfs/cache.py`, R1)
- **Measured ARM64 microbenchmarks** (StepFun-5 R1):
  - Feather mmap open + 2-col `to_pylist` (10k rows): `3,016 us/op`
  - Fresh ZSTD blob decode (6.4 KiB): `39.6 us/op`
  - Python `OrderedDict` LRU hit (1,024 entries): **`0.266 us/op`** (**149× faster** than re-decoding ZSTD, **11,300× faster** than reopening manifest!)
  - Batched Arrow/Parquet ledger append: `88.8 us/event` (vs `300.4 us/event` per-file anti-pattern)
- **Implementation**: 128 MiB soft budget (32 MiB / 64 mmap Arrow manifests + 96 MiB / 4,096 decoded blobs, max 2 MiB/blob), `(st_dev, st_ino, st_size, st_mtime_ns)` generation invalidation, lock-free `O_APPEND` `cache/events.jsonl` + atomic `cache/metrics.json` + ZSTD Parquet compaction (`cache/events.parquet`).

## 2. Android-15-Safe Agent Lifecycle GC & Auto-Reaper (`src/orca_layerfs/reaper.py`, R2)
- **Dynamic `/proc` Phantom-Process Budget**: On Android 15 (`max_phantom_processes = 32`), the base launcher + proot stack already uses ~23 PIDs; `compute_phantom_budget()` reads `/proc` directly in `<0.5 ms` to compute exact `safe_new_slots` and auto-enable lean `exec --no-mcp` launches.
- **Safe Archival Order**: `auto-checkpoint dirty LayerFS branch` → atomic `sessions_history/<session>/<stamp>-<id>/` (`metadata.json`, `transcript.txt`, `bus_context.json`) + `sessions_history/index.jsonl` → `tmux kill-session` → symlink-safe `cleanup_session_env` → live metadata removal → Arrow Bus handoff notice.

## 3. Worktree + Bus Coder Continuity & Self-Service `work-from` (R3)
- `orca-hub history-view`: unified ledger showing commits, live + archived sessions, LRU cache hit-rate & events, Arrow Bus messages, and `/proc` phantom budget.
- `orca-hub work-from <project> <commit|prefix|branch|archive_id>`: non-destructive O(1) `fork_branch(..., from_commit=...)` that excludes later edits, injects `.orca-resume-context.md` (commit ancestry + archived transcript tail + Arrow Bus messages up to `until_ts_ms`), and spawns the coder seamlessly.
- Surfaced directly in `72-orca.owl` `TREE` tab with per-commit **`WORK`** / **`REVERT`** buttons, **`LRU CACHE & AGENT GC`** card (`GC REAP` / `CLR CACHE` + event log), and **`SESSION ARCHIVES`** 1-tap resume list.
