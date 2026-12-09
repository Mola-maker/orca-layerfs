# Orca × LayerFS-Arrow

> **Pixel-Art Multi-Agent Command Center & Apache Arrow 26 + DataFusion 55 Layered Filesystem for Omalauncher (Arch Linux ARM64 · Android 15 proot)**
>
> 面向手机端 Omalauncher / Arch Linux ARM proot 环境打造的高性能多 Agent 编排中心、Apache Arrow + DataFusion 55 分层文件系统与像素风桌面看板（无需 FUSE / Docker / systemd）。

[![Tests](https://img.shields.io/badge/tests-44%2F44%20passing-4ade80?style=flat-square)](#verification--testing)
[![Apache Arrow](https://img.shields.io/badge/Apache%20Arrow-26.0.1-38bdf8?style=flat-square)](#measured-mobile-arm64-benchmarks)
[![Apache DataFusion](https://img.shields.io/badge/Apache%20DataFusion-55.0.0-8b5cf6?style=flat-square)](#measured-mobile-arm64-benchmarks)
[![Omalauncher OWL](https://img.shields.io/badge/Omalauncher-OWL%20v29-f59e0b?style=flat-square)](#pixel-art-omalauncher-widget-72-orcaowl)
[![License: MIT](https://img.shields.io/badge/license-MIT-94a3b8?style=flat-square)](LICENSE)

---

## Live Mobile Demo & Screenshots · 实机演示视频与截屏

> Recorded live on **Android 15 · Omalauncher (Arch Linux ARM64 proot)** dispatching 4 real coding agents (`@pi`, `@agy`, `@kimi`, `@grok`) simultaneously over Apache Arrow LayerFS worktrees and the 16-shard Arrow IPC Message Bus.

<p align="center">
  <a href="https://github.com/Mola-maker/orca-layerfs/releases/download/v0.7.0/orca-layerfs-demo-v0.7.0.mp4">
    <img src="docs/media/orca-demo.gif" alt="Orca × LayerFS-Arrow Live Mobile Demo" width="290" />
  </a>
  &nbsp;&nbsp;&nbsp;
  <img src="docs/media/widget-home-tile.png" alt="Orca Hub 6x5 Pixel Home Widget" width="440" />
</p>

<p align="center">
  <b>▶ <a href="https://github.com/Mola-maker/orca-layerfs/releases/download/v0.7.0/orca-layerfs-demo-v0.7.0.mp4">Watch Full 65s HD Demo Video (720p H.264 MP4)</a></b>
</p>

### Full-Screen Control Center Gallery · 像素风中控台实机截屏

| `+ GO` Unified Composer & BYOS Preflight | `RUN` Parallel Live Sessions | `BUS` Inter-Agent Arrow IPC Feed |
| :---: | :---: | :---: |
| <img src="docs/media/screen-composer.png" alt="+ GO Composer" width="250" /> | <img src="docs/media/screen-run.png" alt="RUN Sessions" width="250" /> | <img src="docs/media/screen-bus.png" alt="Arrow Bus Feed" width="250" /> |
| 9 animated brand mascots, `SUB OK` / `NO SUB · LOGIN`, LayerFS workspace & `/cmd` + `SKILL.md` palette | Real-time parallel sessions (`Kimi`, `Antigravity`, `Pi`) with live terminal tail & 1-tap `ATTACH / SAVE / PUB / CARRY` | 16-shard lock-free Arrow IPC bus (`@pi -> @kimi` DM, benchmark broadcasts, commit `HANDOFF` & DAG `PLAN`) |

| `TREE` Real-Time Worktree Trajectory Graph | `TREE` Live Terminal, Append & ZSTD Store | `TREE` LRU Cache & Android-15 Agent GC |
| :---: | :---: | :---: |
| <img src="docs/media/screen-tree-graph.png" alt="Worktree Trajectory Graph" width="250" /> | <img src="docs/media/screen-tree-terminal.png" alt="Live Terminal & Commit Timeline" width="250" /> | <img src="docs/media/screen-cache-gc.png" alt="LRU Cache & Agent GC" width="250" /> |
| 13-lane pixel worktree graph with live `[RUN]` pulses, branch elbows & 1-tap lane switcher | Embedded `LIVE`/`TAIL` terminal, inline `APPEND PROMPT`, per-commit `WORK`/`REVERT` & **86.3% ZSTD savings** | Bounded ARM64 LRU cache (`66%` hit rate, live event log) & `/proc` 32 phantom-process budget (`GC REAP`) |

---

## Highlights · 核心特性

- **Closed-Loop Orchestrator Mode & `orca.converge.v1` (`v0.8`)** — `SwarmSupervisor` (`supervisor.py`) watches active orchestrated teams with **zero extra Android-15 background processes** (`hud()` passive ticks + `orca-hub supervise [--watch]`), auto-detects idle/exited workers, checkpoints LayerFS branches, runs Conflict Radar, posts `kind="converge"` feedback to the Arrow Bus + Android notification (`omalauncher notify`), and powers the 5th **`SYNC`** tab with clean-gated `CONVERGE` (`--apply`), `SYNC + NEXT` (`--apply --continue`), `BRANCH NEXT` (`--continue`), and `LEAD REVIEW`.
- **Original Theme-Adaptive Pixel Ocean-Squad Mascots (`v0.8`)** — 100% original pixel-art ocean creatures (Orca, Reef Crab, Sea Turtle, Jellyfish, Sea Star, Octopus, Diving Penguin, Pufferfish, Seahorse, Lantern Anglerfish) rendered purely with Omalauncher theme palette variables (`accent/green/cyan/purple/blue/yellow/bright_magenta`), zero third-party logos, and dedicated `converge_done` / `converge_conflict` / `converge_failed` animations.
- **Unified Multi-Agent Entry (`+ GO` Composer)** — Dispatch a single goal in **`ORCHESTRATOR`**, **`DISPATCH`**, or **`FAN-OUT`** mode across up to 9 coding agents (`Claude`, `Codex`, `Kimi`, `Antigravity`, `OpenCode`, `Cursor`, `Pi`, `MiniMax`, `Grok`) in parallel isolated LayerFS worktrees, while preserving Orca slash commands (`/plan`, `/boost`, `/grill-me`, `/review`, `/test`, `/handoff`, `/revert`, `/publish`) and local `SKILL.md` directives (`/skill:<name>`).
- **Orca BYOS + BYOK Subscription Preflight** — Mirrors `stablyai/orca` account readiness: automatically distinguishes active CLI subscriptions (`SUB OK`), environment API keys (`API KEY`), and unsubscribed tools (`NO SUB · LOGIN`). Unsubscribed agents are safely skipped with 1-tap terminal login rather than spawning dead auth panes.
- **Agent-Spawns-Agent & Proactive Arrow IPC Bus** — Running agents can query subscribed teammates (`orca-hub agents` / `orca_list_agents`), proactively spawn child workers on forked worktrees (`orca-hub worker-start` / `orca_worker_start`), and exchange direct messages, commits, and `--poke` bracketed-paste wakeups over a **16-shard lock-free schemaless (`ORCABM1`) cached-fd Arrow IPC bus** (`4,000+ posts/s`, `7.0 ms` tail read, Parquet `team_id` pushdown).
- **Apache Arrow 26 + DataFusion 55 + O(1) Commit WAL + Delta/Dict-ZSTD Storage** — Zero-copy `mmap` Feather manifests, **O(1) append-only Arrow IPC commit ledger (`ledger.arrowlog`) with torn-tail crash recovery**, auto-trained **32 KiB corpus ZSTD dictionary (`ORCADIC1`)**, **64-byte block-aligned delta packfiles (`ORCADLT1`, 26.7× smaller than plain ZSTD on 1% edits)**, **128 MiB bounded ARM64 LRU memory cache** (`0.266 µs/hit`), **Apache DataFusion 55 vectorized SQL**, and **sub-6 ms columnar Trigram + 64-bit Bloom search**.
- **Line-Level 3-Way Merge Engine, Conflict Radar & Crash-Safe Packfile GC (`v0.7`)** — `MergeEngine` predicts branch-vs-main and cross-branch file/line collisions across the whole squad (`orca-hub conflict-radar`) and automatically merges disjoint line edits inside the same file (`orca-hub smart-publish`). `StoreMaintainer` audits refs/manifests/packfile bounds/delta chains (`orca-hub health`) and physically compacts orphan blobs while preserving every `ORCADLT1` delta base (`orca-hub gc`).
- **Human-Friendly Terminal Dashboard & Doctor (`v0.7`)** — `orca-hub overview` & `orca-hub doctor` (plus `--json`), context-aware `LAYERFS_PROJECT`/`LAYERFS_BRANCH` CLI defaults inside agent sessions, safe `orca-hub login <agent>`, and empty-goal launch guard in `72-orca.owl`.
- **Real-Time Worktree Trajectory Graph + Live Terminal + Resume Anywhere (`TREE`)** — Live pixel canvas showing branch forks, commits, pulsing uncommitted mutations (`+NF`), 10-line live `TAIL` mirror + on-demand embedded interactive `Terminal`, 1-tap `SWITCH` / `RESUME` / `APPEND` / `REVERT` / `PUB`, and **`WORK` from ANY historical commit or archived session**.
- **Android 15 Safe Agent Lifecycle GC (`reaper.py`)** — Direct `/proc` phantom-process budgeting (`max_phantom_processes = 32`), lean `exec` swarm launches, auto-checkpoint + atomic archival into `sessions_history/` before reaping idle/done/orphaned sessions.

---

## System Architecture

```mermaid
flowchart TD
  UI["Pixel-Art Omalauncher Widget (widgets/72-orca.owl)<br/>9 Animated Brand Mascots · Slash+Skills Composer · Live Worktree Canvas · Embedded Terminal"]
  ORCA["OrcaOrchestrator + TUIDrive FSM + BYOS Preflight<br/>Single-fork tmux · Zero-fork /proc · agy -i / kimi --yolo / pi --approve · worker-start"]
  REAP["Android-15 Agent GC Reaper & Session Ledger<br/>Dynamic /proc Budget · Auto-Checkpoint · sessions_history/ Archive · work-from"]
  ENV["Magpie Hybrid AgentEnv + 27-Tool stdio MCP (orca-hub mcp)<br/>Isolated Config Homes · Read-Only Cred Symlinks · Shared Memory · Cumora DAG Board"]

  subgraph STORAGE["LayerFS-Arrow Storage & Query Plane (Zero FUSE / Zero Docker)"]
    LFS["ArrowLayerFS + MergeEngine + StoreMaintainer<br/>O(1) Arrow IPC Commit WAL · 32KiB ZSTD Dict · 64B Block Delta · Line 3-Way Merge · Packfile GC"]
    CACHE["Bounded ARM64 LRU Cache (cache.py)<br/>32MiB Manifests + 96MiB Blobs · Generation Invalidation · JSONL→Parquet Event History"]
    BUS["16-Shard Lock-Free Arrow IPC Bus (bus.py)<br/>Cached-FD O_APPEND ORCABM1 · ≥512B @blob Dedup · Pushdown Parquet Compaction · Wakeup"]
    SEARCH["DataFusion 55 SQL + Trigram/Bloom Index (search_engine.py)<br/>Rust Vectorized SQL (commits/blobs/bus/telemetry) · mmap Feather Postings + 64-bit Bloom"]
    TELE["Segmented LSM Telemetry WAL (telemetry.py)<br/>128KiB Rotating Arrow IPC Segments → ZSTD Parquet"]
  end

  UI --> ORCA
  ORCA --> REAP
  ORCA --> ENV
  ORCA --> LFS
  ORCA --> BUS
  ORCA --> SEARCH
  ORCA --> TELE
  LFS --> CACHE
  ENV --> STORAGE
```

---

## Measured Mobile ARM64 Benchmarks

All numbers below were measured directly on **Android 15 proot (`Linux 6.6.118 aarch64`, 8 cores, Python 3.14.10, PyArrow 26.0.1, Apache DataFusion 55.0.0, Zstandard 0.25.0)**. Every benchmark is reproducible via `benchmarks/`.

| Subsystem / Workload | Baseline | Orca × LayerFS-Arrow v0.7 | Speedup / Savings | Script |
| --- | --- | --- | --- | --- |
| **2,000-file checkpoint + packfile write** | `3,192.51 ms` (`2,235 KiB` SQLite+loose) | **`11.36 ms`** (`163.2 KiB`) | **281.0× faster · 13.7× smaller** | [`bench_arrow_vs_sqlite.py`](benchmarks/bench_arrow_vs_sqlite.py) |
| **Growing-ledger steady checkpoint (200f × 120c)** | O(N²) full Parquet rewrite | **`17.39 ms` median** (`19.25 ms` p95) | **O(1) flat commit WAL + torn-tail safe** | [`bench_perf_regression.py`](benchmarks/bench_perf_regression.py) |
| **Schemaless cached-fd Arrow Bus (2k msgs + 4p)** | `568.8 posts/s` (locked IPC) | **`4,000.6 posts/s`** (`7.0 ms` tail read, `27.3 ms` 4p×20) | **7.0× throughput · zero loss** | [`bench_perf_regression.py`](benchmarks/bench_perf_regression.py) |
| **1% code edit blob storage (40 KiB `.py`)** | `10,058 B` (plain ZSTD) | **`377 B`** (`ORCADLT1` delta, `0.018 ms` decode) | **26.7× smaller (96.25% saved)** | [`bench_delta_pack.py`](benchmarks/bench_delta_pack.py) |
| **Corpus ZSTD dictionary (32 KiB, 13 `.py`)** | `49,607 B` (ZSTD L6, no dict) | **`43,583 B`** (`5.02×` ratio, `37 ms` train) | **+12.1% extra compression** | [`bench_zstd_dictionary.py`](benchmarks/bench_zstd_dictionary.py) |
| **10-process concurrent Arrow Message Bus** | `568.8 posts/s` (`p50=12.3 ms`, `p95=49.4 ms`) | **`3,213.6 posts/s`** (peak `3,633.5`, `p50=1.23 ms`, `p95=3.67 ms`) | **5.65× throughput · 10×–13.5× lower latency** | [`bench_bus_10_agents.py`](benchmarks/bench_bus_10_agents.py) |
| **100k-row LSM WAL telemetry write** | `83,802 rows/s` (whole-file rewrite) | **`201,054 rows/s`** (`0.18 ms` p50, `0.647×` write amp) | **2.4× faster · sub-1× flash wear** | [`bench_lsm_wal.py`](benchmarks/bench_lsm_wal.py) |
| **Bounded LRU cache hit vs ZSTD/Feather** | `39.6 µs` ZSTD decode / `3,016 µs` manifest | **`0.266 µs/op`** (`OrderedDict` LRU hit) | **149× – 11,300× faster** | [`r1-memory-cache.md`](research/r1-memory-cache.md) |
| **Columnar Trigram + 64-bit Bloom search** | Full disk/Python scan | **`5.74 ms`** (mmap Arrow Feather postings) | **Sub-6 ms code + bus search** | [`bench_trigram_index.py`](benchmarks/bench_trigram_index.py) |
| **Apache DataFusion 55 vectorized SQL** | Python row scan | **`21.45 ms`** (Rust SQL over Parquet + Arrow) | **Full SQL analytics on phone** | [`bench_datafusion_sql.py`](benchmarks/bench_datafusion_sql.py) |
| **Cross-agent context payload dedup** | `68,180 B` raw repeated bus bodies | **`43,349 B`** (≥512 B `@blob:` ZSTD dedup) | **36.4%+ payload savings** | [`bench_context_dedup.py`](benchmarks/bench_context_dedup.py) |

---

## StepFun-5 Multi-Agent Research Archive (`research/`)

The v0.4–v0.6 algorithms were empirically researched and benchmarked directly on this ARM64 device by parallel `pi` (StepFun Step 5) agent teams across isolated LayerFS worktrees. All raw measurements and design reports are preserved in [`research/`](research/):

| Report / Dataset | Focus | Key Takeaway |
| --- | --- | --- |
| [`stepfun5-arrow-datafusion-synthesis.md`](research/stepfun5-arrow-datafusion-synthesis.md) | Master v0.4 synthesis (Tracks 01–10) | End-to-end compression, sharded IPC, WAL & DataFusion 55 decisions |
| [`stepfun5-cache-gc-resume-synthesis.md`](research/stepfun5-cache-gc-resume-synthesis.md) | Master v0.5 synthesis (R1–R4) | Bounded LRU cache, Android-15 GC reaper & coder `work-from` continuity |
| [`track-01-fastcdc-results.json`](research/track-01-fastcdc-results.json) | FastCDC rolling chunking vs delta | 99.92% edit savings, but pure-Python CDC is ~1.46s → block delta wins 250× in speed |
| [`track-02-zstd-dict.md`](research/track-02-zstd-dict.md) | 32 KiB ZSTD dict vs Arrow DictArray | Keep trained ZSTD dict for blobs (+12.1%); skip line-level Arrow DictArray |
| [`track-03-delta-pack-results.json`](research/track-03-delta-pack-results.json) | 64B block-aligned delta packfile | 96.25% savings on 1% edits (377 B vs 10,058 B), 0.018 ms decode |
| [`track-04-ipc-bus.md`](research/track-04-ipc-bus.md) + [JSON](research/track-04-benchmark.json) | 10-process concurrent Arrow IPC bus | Identified global flock + `recent.json` rewrite stall → 16-shard `O_APPEND` fix (5.65×) |
| [`track-05-lsm-wal-results.json`](research/track-05-lsm-wal-results.json) | Segmented LSM WAL + group commit | 201k rows/s, 0.18 ms p50, 0.647× flash write amplification |
| [`track-08-cow-materialize-results.json`](research/track-08-cow-materialize-results.json) | Android 15 proot reflink/hardlink/stat | Confirmed reflink unsupported on proot; mmap manifest opens in 0.343 ms |
| [`track-09-context-dedup.md`](research/track-09-context-dedup.md) | Cross-agent message & context dedup | Lossless chunk/blob dedup saves 36.4%+ while keeping canonical audit rows |
| [`r1-memory-cache.md`](research/r1-memory-cache.md) | Bounded ARM64 LRU memory cache | 128 MiB soft cap, generation invalidation, JSONL→Parquet history ledger |
| [`r2-agent-reaper.md`](research/r2-agent-reaper.md) | Android-15 Agent GC & `/proc` budget | Safe checkpoint→archive→reap order + dynamic 32 phantom-process admission |
| [`r3-session-resume.md`](research/r3-session-resume.md) | Unified Session+Cache+Commit Ledger | `history-view` + non-destructive `work-from` commit/session with bus cutoff |
| [`r4-layerfs-verification.md`](research/r4-layerfs-verification.md) | Full LayerFS verification matrix | Exhaustive I/F/C/P/R/L/B/A/D/X contract implemented in `test_layerfs_full.py` |

---

## Pixel-Art Omalauncher Widget (`widgets/72-orca.owl`)

- **Home Tile (`6x5`)**: Animated pixel Orca whale header + live agent session rows with each brand's custom animated pixel mascot (`Claude`, `Codex`, `Kimi`, `Antigravity`, `OpenCode`, `Cursor`, `Pi`, `MiniMax`, `Grok`) and live `RUN` / `ASK!` / `IDLE` / `DONE` pills.
- **Full-Screen Control Center (`screen {}`)**:
  - **`RUN`**: Live multi-line terminal previews, 1-tap `ASK!` `[ALLOW]` / `[DENY]` permission buttons, `ATTACH`, `SAVE`, `PUB`, `CARRY` (cross-agent session conversion), `MSG`, `STOP`.
  - **`+ GO`**: 3×3 pixel agent selector with Orca BYOS `SUB OK` / `API KEY` / `NO SUB · LOGIN` badges (tapping unsubscribed agents opens their CLI login directly), 2-column LayerFS workspace grid, and a beautified frameless multi-line **Pixel Goal Composer** with 4×2 slash-command palette + expandable local `SKILL.md` drawer.
  - **`BUS`**: Live 16-shard Apache Arrow IPC message feed with pixel mascots, `@recipient` grid, and `POST` wakeup.
  - **`TREE`**: Real-time pixel **Worktree Trajectory Canvas** (up to 13 lanes, fork elbows, commit nodes, pulsing `+NF` dirty tips), 1-tap lane switcher with live terminal tail + on-demand embedded interactive `Terminal` (`[ LIVE ]` / `[ TAIL ]`), inline `APPEND PROMPT`, per-commit **`WORK`** & **`REVERT`**, **`LRU CACHE & AGENT GC`** card (`GC REAP` / `CLR CACHE` / `PROCS/32`), and **`SESSION ARCHIVES`** 1-tap resume list.

---

## Quick Install & Usage

### Standard Python Package (`pyproject.toml`, Recommended)

```bash
pacman -S --needed tmux python-pyarrow python-zstandard
pipx install git+https://github.com/Mola-maker/orca-layerfs.git
# Optional Apache DataFusion 55 SQL extra:
# pip install --user --break-system-packages "orca-layerfs[sql] @ git+https://github.com/Mola-maker/orca-layerfs.git"
```

### Local Editable Checkout

```bash
git clone https://github.com/Mola-maker/orca-layerfs.git ~/orca-layerfs
cd ~/orca-layerfs
./install.sh
```

### Core CLI Commands

```bash
# 1. Human-readable dashboard, health doctor & BYOS/BYOK agent readiness
orca-hub overview                           # sessions, storage, LRU, procs/32, DAG & next actions
orca-hub doctor                             # runtime, WAL, phantom budget & dependency audit
orca-hub agents                             # BYOS subscription & BYOK API-key status
orca-hub login kimi                         # official interactive login flow

# 2. Import a repository into the Arrow + ZSTD-Dict/Delta store
orca-hub init myproj /path/to/repo

# 3. Closed-loop Orchestrator mode & `orca.converge.v1` (feedback, clean --apply & --continue)
orca-hub orchestrate --goal "/boost optimize storage" --agents auto --project myproj
orca-hub converge <team_id>                     # read-only feedback, conflicts & next_action
orca-hub converge <team_id> --apply             # clean-only smart-publish to main (never forces)
orca-hub converge <team_id> --apply --continue  # merge cleanly & launch next session on main
orca-hub report <team_id>                       # human-readable synthesis report & next actions
orca-hub review-team <team_id> --agent auto     # wake a Lead Agent to review & plan Round 2

# 4. Auto-decompose a goal (preserves /plan, /boost, /skill:<name>, auto-skips unsubscribed agents)
orca-hub dispatch --goal "/boost /skill:code-review optimize storage" --agents auto --project myproj

# 4. Agent-spawns-agent worker orchestration (auto-forks worktree + parent DM callback)
orca-hub worker-start --agent auto --project myproj --spec "Audit bus compaction edge cases"

# 5. Proactive inter-agent Arrow Bus messaging & LayerFS handoff
orca-hub say "API contract ready" --poke
orca-hub dm kimi "Please verify HUD layout" --poke
orca-hub handoff pi "Auth refactor complete" --poke
orca-hub inbox

# 6. Coder self-service history inspection & resume from ANY commit or archived session
orca-hub history-view --project myproj
orca-hub work-from myproj <commit-prefix-or-archive-id> --agent pi --task "Explore alternate fix"

# 7. LayerFS checkpoint, line-level 3-way smart-publish, conflict radar, health & physical GC
orca-hub conflict-radar myproj              # predict clean / auto-mergeable / conflicting branches
orca-hub checkpoint myproj dev-branch -m "milestone"
orca-hub smart-publish myproj dev-branch    # auto-merges disjoint line edits in the same file
orca-hub revert myproj dev-branch           # discard dirty edits, or step back 1 commit
orca-hub health                             # audit refs, Arrow manifests, packfiles & delta chains
orca-hub gc --dry-run                       # plan physical packfile GC (delta-chain safe)
orca-hub delete-branch myproj old-branch    # safely remove non-main branch ref + workspace
orca-hub cache stats                        # LRU hit rate, resident RAM & event ledger
orca-hub reap --dry-run                     # Android-15-safe agent GC + /proc budget

# 8. Apache DataFusion 55 SQL & sub-6ms Arrow Trigram/Bloom Search
orca-hub index --project myproj
orca-hub search "ArrowMessageBus"
orca-hub sql "SELECT branch, COUNT(*) AS commits, SUM(added) AS added FROM commits GROUP BY branch"
```

### Unified 31-Tool MCP Server (`orca-hub mcp`)

Automatically injected into each isolated agent session's config directory without touching user credentials:
- **Orchestrator & Converge**: `orca_orchestrate`, `orca_converge`, `orca_team_report`, `orca_merge_team`
- **LayerFS & Maintenance**: `layerfs_status`, `layerfs_diff`, `layerfs_checkpoint`, `layerfs_publish`, `layerfs_smart_publish`, `layerfs_conflict_radar`, `layerfs_health`, `layerfs_gc`, `layerfs_cache_stats`
- **Orchestration & BYOS**: `orca_list_agents`, `orca_worker_start`, `orca_reap`, `orca_history_view`, `orca_work_from`
- **DAG Board (Cumora freshness gate)**: `orca_board_list`, `orca_board_claim`, `orca_board_complete`
- **Arrow Message Bus**: `orca_bus_say`, `orca_bus_dm`, `orca_bus_handoff`, `orca_bus_inbox`
- **Shared Memory & Search**: `memory_search`, `memory_save`, `fast_batch_search`, `fast_run_checks`, `datafusion_sql`, `fast_trigram_search`

---

## Verification & Testing

```bash
python3 -m unittest discover -s tests -v
```

All **44 / 44 tests** (`tests/test_engine.py` + `tests/test_layerfs_full.py` + `tests/test_tmux_host.py`) pass in `~2.5s`, covering:
- LayerFS `init` (binary/empty/executable modes, dedup, `SKIP_NAMES`, symlinks, store reload)
- O(1) append-only Arrow IPC commit WAL (`ledger.arrowlog`) with legacy Parquet upgrade & torn-tail crash recovery
- `fork` (from branch & arbitrary mid-branch commit prefix) & incremental `materialize`
- 32 KiB trained ZSTD dictionary (`ORCADIC1`) + 64-byte block delta (`ORCADLT1`) round-trip
- Line-level 3-way merge (`three_way_merge_lines`, `smart_publish`, `diff_commits`, `conflict_radar`) + strict conflict refusal & `--force`
- `StoreMaintainer` (`health_check`, `delete_branch` active-session protection, crash-safe physical packfile `gc` preserving `ORCADLT1` delta chains)
- `rewind` & smart `revert` (dirty discard + parent step-back + root guard)
- Bounded LRU memory cache (recency eviction, generation invalidation, Parquet history compaction, `clear`)
- 16-shard lock-free schemaless (`ORCABM1`) cached-fd Arrow IPC bus (`@blob:` dedup, `until_ts_ms` cutoff, Parquet pushdown & legacy IPC compatibility)
- Human-friendly `overview` / `doctor` CLI views, context-aware env defaults, 27-tool MCP surface
- Agent GC reaper, `/proc` phantom budget, `history_view`, `work_from`, BYOS subscription preflight, `worker_start`
- Apache DataFusion 55 SQL & mmap Arrow Feather Trigram/Bloom search
