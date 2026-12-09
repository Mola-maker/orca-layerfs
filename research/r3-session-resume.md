# R3: Unified Coder Session + Cache + Commit History Ledger
## Findings
- `orchestrator.py` owns lifecycle, but `sessions.json` is the only session record:
  `stop_session()` checkpoints, cleans the environment, then **deletes metadata**.
  `carry_session()` and `resume_branch()` retain workspace paths, not durable identity.
- `checkpoint_session()`, `complete_task()`, `handoff()`, `stop_session()` and
  `publish_session()` each checkpoint independently; failures can be swallowed.
- `arrow_store.py` already supplies immutable commit manifests, parent IDs, branch
  heads, exact-commit materialization, Parquet history and blob/dedup statistics.
  `fork_branch()` always forks the current head, not an arbitrary commit.
- `bus.py` is durable in sharded Arrow IPC plus Parquet; `recent.json[l]` is only a
  40-message cache. `read_all()` sorts newest-first and filters team/recipient,
  but has no time/commit cutoff and its limit applies after filtering.
- `carry.py` converts Claude/Codex/Pi transcripts to native files or Markdown.
  It selects the latest native file and writes only into the target workspace;
  generic output keeps just 40 items, and Pi output drops calls/results.
## Ledger Model
Keep Arrow/Parquet commits and manifests as the source of truth; add a small
JSON sidecar index for instant inspection, never as authoritative storage.
Proposed files under the existing home:
| File | Purpose |
| --- | --- |
| `ledger/sessions.json` | Immutable session records + generation/event index |
| `ledger/checkpoints.json` | Session-to-commit bindings, cutoffs, archive pointers |
| `ledger/cache.json` | Derived cache inventory and scan statistics |
| `ledger/sessions/<session>/...` | Archived brief, env-safe metadata, native transcript snapshot |
A session has `session_id`, `generation`, `agent`, `project`, `branch`, `team_id`,
`task_id`, timestamps, state, and optional `parent_session_id`. A tmux restart is
a new generation of the same logical session; a carry creates a child session.
Each checkpoint records `checkpoint_id`, `session_id`, `generation`, `commit_id`,
`parent_commit_id`, timestamp, actor, reason, dirty count, and `bus_cursor_ms`.
Reuse the commit ID as the code checkpoint; session checkpoints may share it.
A separate event journal (`opened`, `carried`, `stopped`, `archived`) reconstructs
state; never overwrite old generations. Checkpoint IDs resolve unique prefixes
within a project, never globally ambiguous abbreviations.
## Cache Contract
Separate **committed content**, **derived acceleration caches**, and **session
artifacts**. Commits/blobs/manifests and bus archives are authoritative; recent
bus rings, summary/commits/HUD caches, stat caches and search indexes are derived.
Report per cache: path, rows/entries, bytes, last refresh, source coverage,
age, and `hit/miss` where available. Show project/branch/global logical bytes,
stored pack bytes, unique blobs, dedup ratio and checkpoint elapsed time.
Rebuild or invalidate derived entries after resume; never count them as commits
or expose them as resumable points. Keep generated `.orca-*` context and native
session files outside committed source manifests.
## Public API / CLI
- `history-view [--project P] [--branch B] [--session S] [--team T]
  [--since TS] [--until TS] [--limit N]`: unified, chronological document with
  `sessions`, `checkpoints`, `commits`, `bus`, `cache`, `archives`, `truncated`,
  and `next_cursor`. Default returns summaries; `--detail` adds changed paths,
  transcript pointers and resolved message bodies. Omit `--until` to include now.
- `history-view --point REF --json`: resolve one exact point, its ancestry,
  session generation, bus cutoff and archive availability before launching.
- `work-from <project> <commit_or_session> [--agent ag] [--task TEXT]
  [--team T] [--name B]`: create a **new branch and session**, never mutate the
  selected branch. `--dry-run` prints resolved refs, base commit and context size.
- Accept `commit:<project>:<id>`, `<project>@<id>`, `checkpoint:<id>`, or
  `session:<id>[@<generation|checkpoint>]`. A session without a checkpoint means
  its latest checkpoint, not its live dirty workspace; missing history is an error.
## Resume Algorithm
1. Under the ledger lock, resolve the point to project + immutable commit ID.
2. Add `fork_branch(..., from_commit=...)`; set both new branch `head` and
   `base_commit` to that commit so ancestry contains no later commits.
3. Materialize only that commit into a fresh workspace; fail if the workspace is
   nonempty or target files conflict. Create the session record as `resuming`.
4. Snapshot the source transcript before conversion. Extend `carry.py` with an
   explicit `source_file` and item limit; preserve full ordered items in the
   archive, with documented truncation only in rendered context.
5. Build context from commits up to the cutoff, checkpoint brief, task/team board,
   archived transcript, and bus messages through `bus_cursor_ms`. Include public
   broadcasts plus messages addressed to the session/agent; omit unrelated DMs
   and private credentials. Read ascending by `(ts_ms, msg_id)` with pagination;
   resolve `@blob:` bodies and record omissions, counts and context hash.
6. Write `.orca-resume-context.md`, prepare the target agent environment, then use
   `convert_session()` for native resume or Markdown handoff. Pass an explicit
   checkpoint/context hash to `spawn()`; persist generation and resolved inputs
   before tmux launch. Record `running`, or `failed` with reason on exceptions.
7. Archive checkpoint context on stop/carry. Cleanup must occur only after the
   archive and event append succeed; deletion failure must not lose the ledger.
## Consistency, Safety and Acceptance
Serialize fork/ref updates with the store lock and session events with the ledger
lock; use atomic replace plus an append-only journal and idempotency keys.
Bus posting and checkpointing are not one transaction: use cutoff timestamp,
commit ID and post-commit handoff message as explicit reconciliation markers.
Crash recovery marks stale `resuming` records failed and permits safe retry.
History reads tolerate missing/corrupt derived caches and expose warnings.
Acceptance tests: resume a mid-branch commit excludes later edits; session resume
replays the correct generation and full bus prefix; cross-agent carry retains
ordered calls/results; stopped sessions remain inspectable; cache rebuild leaves
