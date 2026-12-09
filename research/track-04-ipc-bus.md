# Track 04 — Sharded lock-free Arrow IPC message bus

## Scope and implementation inspected

Inspected `src/orca_layerfs/bus.py` and its callers in
`src/orca_layerfs/orchestrator.py` / `cli.py`. This track adds a reproducible
10-agent benchmark (`benchmarks/bench_bus_10_agents.py`) and measured results;
it does **not** change the production bus API or claim that the current bus is
already lock-free.

`ArrowMessageBus.post()` currently:

1. Builds a one-row `pa.RecordBatch` using the 11-field `_bus_schema()`.
2. Serializes a complete Arrow IPC stream (including schema) into memory.
3. Acquires one **exclusive `fcntl.flock` on `bus/bus.lock`** shared by all agents.
4. Appends a little-endian length prefix and IPC frame to `bus/hot.arrowlog`.
5. Reads and rewrites the entire 40-message JSON ring (`bus/recent.json`) using
   an atomic rename.
6. If the hot log reaches 256 KiB, compacts the whole log plus the existing
   Parquet archive while still holding the exclusive lock.

`read_all()` takes a shared lock, reads the complete Parquet archive and every
hot frame, opens each IPC stream independently, concatenates the Arrow tables,
converts to Python dictionaries, then filters/sorts in Python. `recent_fast()`
is a JSON-only read with no PyArrow import and no shared lock.

**Finding:** this is a durable-ish, compacting Arrow log with a global writer
lock, not a sharded or lock-free bus. The benchmark below quantifies the current
baseline and contention, including the production compaction path.

## Reproducible concurrent 10-agent benchmark

Command (run from the repository root):

```sh
PYTHONPATH=src python benchmarks/bench_bus_10_agents.py --trials 3 \
  --agents 10 --posts-per-agent 100 --payload-bytes 256
```

Method:

- Ten independent OS processes, each representing one agent, use the real
  `ArrowMessageBus.post()` API; no mocks or in-memory substitutes.
- Each process imports PyArrow and opens its bus **before** a common barrier.
  Wall time starts at barrier release and ends after all 1,000 posts complete.
- Every trial uses a fresh temporary bus directory and the real 256 KiB
  compaction threshold. Each message has a 256-byte ASCII body and distinct
  `msg_id`; recipients are the next agent in a ring.
- The parent then calls `read_all(team_id="t-2e46", limit=1000)` once and checks
  row count and unique message IDs. Results are emitted as JSON.
- This measures post IPC encoding + locked persistence + cache maintenance +
  compaction, not just Arrow serialization. Linux page cache is warm; there is
  no explicit `fsync`, so these are **not** power-loss durability numbers.

### Environment

- ARM64 Android kernel (`aarch64`), Linux 6.6.118, running under proot.
- 8 logical CPUs reported by Python.
- Python 3.14.10; PyArrow 26.0.1.
- Three sequential trials, 1,000 posts per trial (10 agents × 100 posts).

### Results

| Trial | Wall (ms) | Posts/s | Payload MiB/s | Post p50 (ms) | Post p95 (ms) | Post p99 (ms) | Max (ms) | Read all (ms) | Read rows/s |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1,758.183 | 568.8 | 0.139 | 9.104 | 65.279 | 85.906 | 104.801 | 44.321 | 22,562.5 |
| 2 | 1,940.489 | 515.3 | 0.126 | 14.436 | 49.415 | 64.499 | 72.858 | 17.212 | 58,100.7 |
| 3 | 1,427.294 | 700.6 | 0.171 | 12.327 | 29.230 | 34.351 | 35.636 | 13.989 | 71,482.6 |
| **Median** | — | **568.8** | — | — | — | — | — | — | — |

Correctness checks passed in **all three trials**: `read_all_rows = 1000`,
`unique_msg_ids = 1000`, expected rows `1000`. All trials compacted. Each ended
with a 236,600-byte hot log and a 15,482–16,079-byte Parquet archive. The raw
measurement JSON is in `research/track-04-benchmark.json`.

Aggregate worker time inside `post()` was 13,987–18,784 ms for roughly
1,427–1,940 ms of wall time: workers spend substantial time waiting. The high
p95/p99 and 35.6–104.8 ms maxima are consistent with head-of-line blocking behind
the exclusive lock, especially during full-log compaction. This benchmark does
not isolate compaction stalls from cache-rewrite/flock contention; a phase-level
profile would be needed before attributing individual milliseconds.

At this message size, hot IPC + Parquet occupied about 252–253 KiB per 1,000
messages versus 244 KiB of raw bodies. This is only 3–4% over payload in this
run, but includes ZSTD Parquet and says nothing about larger histories, archive
read cost, or Python-object read amplification.

## Sharded lock-free design recommendation

Keep `post()`, `recent_fast()`, and `read_all()` compatible while replacing the
single append critical section:

1. **Fixed shard ownership.** Use e.g. 64 shards selected by a stable hash of
   `sender_agent` (not Python's randomized `hash()`), with one active writer per
   shard. Each shard has its own Arrow IPC file and monotonic sequence numbers.
   Different agents then append independently in the common case.
2. **Single-writer release/acquire slots.** For true lock-free publication,
   preallocate immutable fixed-capacity slots per shard. Serialize the IPC frame
   into the owned slot, then publish its length/sequence with an atomic
   release store; readers acquire the sequence before reading slot bytes. Avoid
   treating one large `write()` to an `O_APPEND` regular file as a portable
   atomic record commit. An SPSC/MPSC ring can provide bounded lock-free handoff,
   but slot reuse needs reader epochs or hazard pointers.
3. **Keep compaction out of the writer path.** A compactor seals a shard epoch,
   snapshots its sequence range, writes Parquet, atomically publishes a shard
   manifest with an archive watermark, and only then retires eligible slots.
   Writers move to the next epoch without waiting for the full Parquet rewrite.
   A short metadata lock or compare-and-swap is acceptable for manifest
   publication; “lock-free” should not be claimed for the durability layer.
4. **Make recent reads shard-aware.** Replace the global 40-row JSON file with
   per-shard recent tails plus a tiny published manifest, or keep the JSON HUD
   cache as an explicitly eventually consistent projection. Do not rewrite one
   global file for every post.
5. **Push filtering into Arrow.** `read_all()` should read only relevant shards,
   filter with Arrow expressions, and merge ordered streams rather than
   converting the entire archive to Python rows first. Shared-lock snapshot
   reads should remain available for strict consistency.
6. **Define durability separately.** Atomic publication is not `fsync`.
   Specify whether `post()` means visible, stable to process crash, or stable to
   power loss; batch `fsync`/group commit should be a configurable policy, not
   silently implied by Arrow IPC.

## Acceptance gate for a follow-up implementation

- Re-run the same ten-process benchmark and require no missing/duplicate IDs
  across repeated seal/compact races and process restarts.
- Report throughput and p50/p95/p99 against this 568.8 posts/s median and
  515.3–700.6 posts/s range on the same device, with compaction enabled.
- Add concurrent reader/compactor stress tests, schema/version checks, bounded
  memory, and explicit crash-recovery semantics.
- Measure `read_all()` on multi-megabyte archives; the current 1,000-message
  result is too small to establish archive scalability.
