# Orca × LayerFS-Arrow

High-performance multi-agent orchestrator, Apache Arrow-backed layered filesystem, and pixel-art Omalauncher HUD widget built specifically for **Arch Linux ARM under Android proot** (zero FUSE, zero Docker, zero systemd required).

## Architecture (v0.3 — Magpie Runtime Primitives + Cumora DAG Coordination)

```text
Omalauncher Pixel Widget (72-orca.owl)
  ├── Animated Brand Pixel Mascots (Claude, Codex, Kimi, Antigravity, OpenCode, Cursor, Pi, MiniMax, Grok)
  ├── Tiered Permission Approval   ──► Safe workspace trust auto-accepted; dangerous tools surface ASK! [ALLOW]/[DENY]
  ├── Unified DAG Dispatcher       ──► `orca-hub dispatch` (fast <1ms default / LLM planner, Wave 1 -> Wave 2 auto-advance)
  ├── Cross-Agent Carry            ──► `orca-hub carry <session> --to <agent>` (Magpie carry_convert native JSONL)
  └── Live Session HUD (<90ms)     ──► Single-fork `tmux list-panes -a` + zero-fork `/proc` + Magpie tuidrive screen FSM
                                         │
                                         ▼
              Magpie-Style Hybrid AgentEnv + Unified `orca-hub mcp`
  ├── Per-session isolated config homes (CLAUDE_CONFIG_DIR, CODEX_HOME, KIMI_CODE_HOME, ...) + read-only credential symlinks
  ├── Auto-injected stdio MCP server (`orca-hub mcp`): LayerFS, DAG Board (seen-cursor gate), Arrow Bus, Shared Memory, Fast Tools
  └── Cross-Agent Shared Memory (`memory/<id>.md` YAML frontmatter + budget-fitted digest injected into `.orca-brief.md`)
                                         │
                                         ▼
                        LayerFS-Arrow Storage Engine
  ├── Manifests  : Apache Arrow IPC (Feather V2 + ZSTD), zero-copy `pa.memory_map()` reads
  ├── Blobs      : Append-only ZSTD packfiles (`packs/pack-XXXX.zst`, 1 sequential write/commit)
  ├── Commits    : Apache Parquet ZSTD columnar ledger (`commits/commits.parquet`)
  ├── Task Board : Cumora-style DAG + monotonic `seen_cursor` freshness gate (`board/hot.arrowlog` -> `events.parquet`)
  └── Bus & Tele : LSM hot Arrow IPC stream (`hot.arrowlog`) ──► ZSTD Parquet compaction
```

## Measured Performance (Android 15 · Arch Linux ARM64 proot · PyArrow 26.0.1)

Run `python3 benchmarks/bench_arrow_vs_sqlite.py` to reproduce on your device:

| Workload | Naive SQLite + Loose Blobs | Orca × LayerFS-Arrow | Improvement |
| --- | --- | --- | --- |
| Write 2,000-file checkpoint + blobs | 3,192.51 ms (2,235 KiB) | **11.36 ms** (163.2 KiB) | **281.0× faster · 13.7× smaller** |
| Open 2,000-file manifest (`mmap`) | — | **0.70 ms** | Zero-copy Arrow IPC |
| 10,000-row session telemetry write | 15.58 ms (344 KiB) | **7.96 ms** (54.7 KiB) | **2.0× faster · 6.3× smaller** |
| Full multi-session HUD poll | — | **~70–90 ms** | 1 `tmux` fork + direct `/proc` |

## Quick Start

```bash
# 1. Import a project folder into the Arrow+ZSTD store
orca-hub init myproj /path/to/repo

# 2. Auto-decompose a single goal across specialized agents + shared Arrow bus
orca-hub dispatch --goal "实现后端API、补充单元测试以及更新文档" --agents claude,codex,kimi --project myproj

# Or fan-out the same task to multiple agents in parallel
orca-hub fanout --agents claude,codex,kimi,agy --project myproj --task "Review and optimize the parser"

# 3. Inter-agent Apache Arrow IPC Message Bus
orca-hub say "Core API contract ready"                  # broadcast to squad
orca-hub dm codex "Please run integration tests"        # direct message (wakes idle agent)
orca-hub handoff codex "Auth module complete"           # auto-checkpoint LayerFS + send commit ID
orca-hub inbox                                          # read incoming messages

# 4. Inspect live sessions, bus & LayerFS stats
orca-hub hud
orca-hub status

# 5. Checkpoint, diff, publish (3-way conflict checked), or rewind
orca-hub checkpoint myproj claude-a1b2 -m "finished refactor"
orca-hub publish myproj claude-a1b2
orca-hub rewind myproj claude-a1b2 <commit-id>
```

## Pixel-Art Omalauncher Widget

Copy `widgets/72-orca.owl` into `~/.config/omalauncher/widgets/72-orca.owl`:
- **Home Tile**: Animated pixel Orca header + live session rows with each agent's own animated brand pixel mascot (`RUN` / `ASK!` / `IDLE` / `DONE` / `ERR`). Tap any session to `tmux attach` immediately.
- **Unified Control Center (`screen {}`)**:
  - `SESSIONS`: Live multi-line terminal output preview, `ATTACH`, `SAVE` (Arrow checkpoint), `PUB` (3-way merge to `main`), `MSG` (send prompt or `^C`), `STOP`.
  - `+ LAUNCH`: Multi-select any combination of the 9 installed coding agents in a 3×3 pixel mascot grid, pick a LayerFS project, and fan out all selected agents in parallel.
  - `LAYERFS`: Columnar Arrow/Parquet/ZSTD dedup telemetry, branch list, and directory import.
