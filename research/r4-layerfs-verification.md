# R4 LayerFS verification matrix

Scope: `src/orca_layerfs/arrow_store.py`, with bus/search/orchestrator collaborators and the current coverage in `tests/test_engine.py`. All cases use isolated temporary homes; assert API result, workspace bytes/modes, Arrow/Parquet metadata, refs, and disk artifacts rather than timing alone. Never mutate a committed manifest.

## 1. Init (`I`)
- **I1 happy:** nested text, empty and binary files, executable mode; root commit has empty parent, main ref/base agree, manifest/hash/size/mode/inode match, counts and history correct.
- **I2 scanning:** duplicate content shares one blob; every `SKIP_NAMES` entry plus symlink, FIFO and socket is excluded; `.git` is included by default.
- **I3 validation:** missing source, duplicate project, invalid project names fail without advancing refs or committing rows; valid punctuation is accepted.
- **I4 restart:** reopen store and materialize/read all blobs, summary and caches after object reload.

## 2. Fork and materialize (`F`)
- **F1 fork:** from main and non-main, materialize false/true; same head/base, isolated workspace, zero new blobs/commits/pack bytes; duplicate branch and missing project/source fail.
- **F2 materialize:** fresh workspace exact bytes, relative paths and permissions; `.tmp`/`.cache` created; unsupported files are not restored.
- **F3 incremental:** unchanged file mtime/inode and skipped count stable; locally modified, deleted and added files repaired; explicit historical commit works; missing blob is fatal and visible.
- **F4 isolation:** concurrent branch materialization never writes another workspace.

## 3. Checkpoint, delta and dictionary (`C`)
- **C1 changes:** add/modify/delete mixtures, deletion-only, unchanged no-op; counters, parent linkage, author/message, head and summary match; missing workspace fails.
- **C2 dedup:** identical content within/across branches adds one blob; new blob bytes/compressed bytes reflect only unique payloads.
- **C3 delta codec:** empty, short, identical, block-aligned, insertions, deletions, repeated blocks, copy-then-literal and unaligned tails round-trip exactly; malformed opcode raises.
- **C4 delta packs:** construct highly similar 512-byte–2 MiB edits; require actual `ORCADLT1`, exact offset/index/length accounting, fresh-instance decode and grandchild materialization; incompressible edits and short files must not regress correctness.
- **C5 dict:** train once with >=12 eligible samples totaling >=64 KiB; require 32 KiB `code.zdict`, stable reuse, `ORCADIC1` only when smaller, decode after dictionary-object reload; below-threshold/binary samples do not train; missing dictionary reports error.
- **C6 boundaries:** `MAX_PACK_SIZE` rollover with monkeypatch, offsets in old/new packs, chain-depth guard, and corrupted/truncated frame behavior.

## 4. Three-way publish (`P`)
- **P1 clean:** disjoint additions, main-only change, feature-only change, identical changes, delete-vs-unchanged, both-delete; union expected hashes; new main parent, both heads/base advance, zero blobs copied.
- **P2 conflict:** same-path different edits plus add/add and delete/modify; `ok=false`, exact conflict set, no main/ref/history mutation.
- **P3 force:** conflicting paths take feature including deletion; nonconflicting main changes survive; source sync true/false; main-to-main rejected.
- **P4 auto-checkpoint:** dirty feature workspace included before merge; unchanged publish is idempotent; repeated publish after rebased base creates no phantom conflict.

## 5. Rewind and smart revert (`R`)
- **R1 rewind:** branch-only head moves to immutable ancestor; exact tree/modes restored and extra files removed; other branches and later commits remain readable; missing commit/branch fails.
- **R2 discard dirty:** add+modify+delete dirty files restore current head, action/count/head unchanged, no commit added.
- **R3 step back:** clean head follows ledger parent, including after publish; initial clean root returns `already at initial commit`; explicit commit argument reports `rewind_to_commit`.

## 6. LRU cache (`L`) — implementation gap
- No LRU exists in these sources; current JSON caches are fixed last-200 commit/summary snapshots and trigram tables reload on mtime.
- **L1 pending contract:** capacity 2, insert A/B, touch A, insert C => B evicted; repeated hit updates recency, no duplicate entries.
- **L2 pending contract:** reopen preserves policy only if specified; concurrent access preserves invariants; eviction never deletes durable commits/blobs and never changes search results.

## 7. Sharded bus (`B`)
- **B1 dedup:** >=512-byte compressible repeated bodies produce one content blob and six distinct messages; short, incompressible and literal `@blob:` bodies stay inline; missing blob degrades without crash.
- **B2 shards:** choose colliding blake2b keys, concurrent posts from senders, and >40 posts; frames remain parseable, IDs unique, recent tail bounded, newest-first ordering correct.
- **B3 filters:** team, recipient (all/direct/self/case), limit, and metadata survive read/recent paths.
- **B4 compact:** below/above threshold, sealed+new shard coexistence, repeated compaction and empty bus; rows neither lost nor duplicated, bodies resolve, recent ring remains 40, Parquet schema is ZSTD.

## 8. Agent reaper, GC and resume (`A`) — implementation gap
- No agent reaper or LayerFS blob GC is present; orchestrator `resume_branch` only reuses a live session or spawns on the branch, and `stop_session` can checkpoint.
- **A1 pending GC contract:** create live-session commit and unreachable orphan blob; GC must reach from all refs plus retained commits, remove only verified garbage, never a live/missing-reference blob; dry-run, lock, crash interruption and rerun are safe/idempotent.
- **A2 pending reaper contract:** fake dead tmux PID versus live PID; checkpoint policy true/false, failure isolation, environment cleanup and idempotent metadata removal.
- **A3 resume-from-commit:** contract must accept explicit commit ID, rewind/materialize that tree before spawn, and pass exact branch/workspace; live-session and stopped-session modes return distinct modes; mocked spawn/tmux calls verify no shell concatenation of IDs.

## 9. DataFusion 55 and trigram search (`D`)
- **D1 SQL:** when `HAS_DATAFUSION`, assert installed version is 55; query commits, blobs, bus, telemetry, docs and latest manifest independently; GROUP BY/COUNT, WHERE, ORDER BY and joins match Arrow reference results.
- **D2 SQL edges:** empty tables/result, parameter-like strings, invalid SQL surfaces failure, limit truncates with `total_rows` intact, binary hashes become JSON-safe hex.
- **D3 trigram:** code and bus hits, casefold/Unicode, exact line/snippet, kind and limit filters; absent trigram returns zero; empty query and unbuilt index follow their distinct contracts; rebuild after mtime change invalidates caches.
- **D4 search integrity:** Bloom false positives still require exact text; skipped extensions/oversized files absent; Postings intersection yields no false negatives for supported >=3-character queries.

## 10. Cross-cutting and execution gates
- **X1 history/cache:** 201+ commits produce chronological history and last-200 JSON cache with truncated messages; project/branch/limit filters; summary counts and dedup arithmetic agree with files.
- **X2 locking/durability:** multiprocess same-branch checkpoint serialization, distinct-branch progress, no lost refs/index rows; fresh readers after every operation.
- **X3 failures:** monkeypatch write/replace/compress failures; no partial ref advance, temporary files cleaned, pack/index recovery policy explicitly specified.
- **X4 execution:** run focused cases then full suite in proot; record DataFusion availability/version and platform skips separately. L/A cases remain blocked until contracts and APIs exist; do not report them as passing.
