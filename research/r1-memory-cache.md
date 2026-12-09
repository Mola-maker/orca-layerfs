# R1: bounded ARM64 memory cache for LayerFS

## Scope and measured baseline
Integrate beside `ArrowLayerFS`; do not replace its atomic manifest writes or content-addressed packs.
`search_engine.ArrowTrigramIndex` currently retains two complete tables plus a Python trigram map forever;
exclude it from RAM quotas until it is refactored. `materialize`, `diff_workspace`, `checkpoint` and
`DataFusionEngine.create_context` repeatedly reopen/decode the same immutable manifests and blobs.

Measured on this phone (aarch64, Python/PyArrow 26.0.1, Zstandard; median of 7 runs, warm OS page cache):

| Operation | Workload | Result |
|---|---:|---:|
| Feather mmap open + 2 columns `to_pylist` | 10,000 manifest rows | 3,016 us/op |
| ZSTD decode, fresh file/decoder | 6,433-byte blob, 60-byte frame | 39.6 us/op |
| Python `OrderedDict` LRU hit | 1,024 warm entries | 0.266 us/op |
| JSONL buffered append | 256 events, one write, **no fsync** | 678.7 us/batch (173.4 us/event) |
| Arrow ledger append row group | 256 events into one Parquet file | 346.1 us/batch (88.8 us/event) |
| Parquet anti-pattern | one new file per event | 300.4 us/event |

These are microbenchmarks, not end-to-end materialization numbers; JSON encoding and Parquet
ZSTD/row-group overhead are included. They justify Arrow batching for the persistent ledger and a
cheap process-local LRU. Benchmark code used `feather.read_table(pa.py_buffer(mmap), columns=...)`,
`ZstdDecompressor().decompress`, an `OrderedDict` hit loop, buffered JSONL and `pq.ParquetWriter.write_table`.

## Data model and ownership
- **Manifest entry:** key `("manifest", commit_id)`, generation `(st_dev, st_ino, st_size, st_mtime_ns)`.
  Cache a Feather `pa.Table` backed by `mmap.ACCESS_READ`; retain mapping, table, byte charge, last-access
  sequence and pin count. Columns remain lazy: no eager `to_pylist()` or six-column Python dict on lookup.
- **Blob entry:** key `("blob", sha256)`, value immutable `bytes` or `bytearray`; charge `len(raw)`, not
  compressed size. Reuse the pack handle/decoder per worker. Validate frame/raw length; keep delta depth ≤4.
- **Search index:** optional later kind `("trigram", generation)`; quota mapped Arrow only initially.
  Do not put `_gram_to_row` in the same entry budget. A hit must never return mutable internal buffers;
  callers writing files consume `bytes`/`memoryview` without copying, without retaining after unpin.
- One `threading.RLock` per shard (16 shards) protects its `OrderedDict` and accounting. Global byte
  accounting uses a separate short-held lock. No lock held during decompression, `to_pylist`, file I/O
  or ledger append. Evict under the shard lock, then unmap/close outside it after pins reach zero.

## Limits and eviction
- Soft total **128 MiB**: manifests 32 MiB, decoded blobs 96 MiB; blobs additionally capped at 2 MiB
  each and never cached above that size. Entry caps: 64 manifests, 4,096 blobs (whichever fills first).
- Per-request peak can exceed a quota while work is pinned; reject admission if projected pinned + resident
  bytes exceed 140% of its quota. New misses under memory pressure bypass cache rather than evict hot data.
- LRU is global recency ordering within each kind/shard, with quotas enforced separately. Overage evicts
  oldest unpinned entries of the admitting kind; if insufficient, evict that request's unpinned pins, then
  oldest other kind. Charge Python/Arrow buffer overhead conservatively as `len + 128 bytes` per value.
- `madvise(MADV_RANDOM)` for lookup maps, `MADV_SEQUENTIAL` for scans; close mappings on eviction,
  process exit, store generation mismatch or I/O error. Mapped file bytes count toward quota even before
  pages are resident, giving a hard virtual bound; RSS is monitored separately with `/proc/self/statm`.
- Shutdown/rewind removes stale generations. Keys are immutable commit IDs/SHA, not workspace paths;
  mutable workspace data must go through existing `(size, mtime_ns, inode)` validation and hashing.

## Hit path and concurrency
`get_manifest(commit)`/`get_blob(sha)` return a pinned handle: hit → move-to-end + increment pin;
miss → single-flight per key (condition/future), load once, validate, admit, then pin. Other waiters share
that load. Release in `finally`. Failures are not cached; log `error` and allow retry. Pack lookup uses a
shared immutable blob index generation, refreshed after `_append_blobs` atomically replaces `blobs.arrow`.
Batch materialization prefetches at most 8 MiB in `(pack_id, offset)` order, avoiding random thrash.

## Persistent event ledger and metrics
- Hot path appends one compact JSONL line per event under a separate ledger flock (never the store lock):
  `{"ts_ms":..,"op":"hit|miss|evict|reject|error","kind":..,"key":..,"bytes":..,"ns":..,"pid":..}`.
  Buffer ≤256 events or 100 ms in one writer thread; write with `O_APPEND`, tolerate a torn tail on recovery.
- At 8 MiB, process exit or hourly: flush JSONL, convert that segment to ZSTD Parquet with schema
  `ts_ms:int64, op:dictionary(int8,string), kind:string, key:string, bytes:int64, ns:int64, pid:int32`,
  using row groups of 256; atomically rename segment, then delete JSONL. Crash may leave a segment to
  recover on next start. Do not fsync every hit; explicitly document last ≤100 ms/8 MiB loss on power failure.
- `cache_metrics()` aggregates counters/bytes by kind, hit rate `hits/(hits+misses)`, evictions, rejects,
  errors and p50/p95 load nanoseconds. Persist cumulative totals in an atomically replaced small JSON
  snapshot on rotation/shutdown; rebuild recent counters by scanning only Parquet metadata/filtered columns
  through PyArrow compute, never `to_pylist()` over history. Keep ≤32 Arrow segments; compact older segments
  in the background, not in the request path.

## Acceptance gates
Benchmark repeated cold/warm materialize, diff and checkpoint on a 10k-file tree; require bounded RSS
≤160 MiB for cache metadata/values, stable hit-rate improvement, no ledger write in the exclusive store
lock, and passing concurrent single-flight tests (one decode per key). Inject truncated frames, mapping
replacement and SIGKILL during rotation; verify retry, generation invalidation and ledger recovery.
