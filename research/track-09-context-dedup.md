# Track09 — Cross-agent message and context dedup

## Scope and current implementation

Inspected:

- `src/orca_layerfs/bus.py`: `ArrowMessageBus.post()` serializes **every** post into a
  length-prefixed Arrow IPC stream and appends it to `bus/hot.arrowlog`, then rewrites the
  40-row `recent.json` cache. `read_all()` and `_compact_unlocked()` replay all frames.
  Parquet compaction enables Arrow's generic `use_dictionary=True`; there is no
  content-addressed message/chunk deduplication, near-duplicate lookup, or cross-message
  dictionary table. Duplicate deliveries are deliberately retained as separate events.
- `src/orca_layerfs/memory.py`: `SharedMemory.save()` holds the exclusive memory lock and
  parses **every** Markdown file to find active, byte-identical text in the same scope.
  Exact duplicates are merged in place. Near duplicates remain distinct. `search()` and
  `build_digest()` rank/filter these files; the digest budget bounds output size, not the
  amount of source text or context shipped to an agent.

No production code was changed by this track. The benchmark is reproducible and uses
only temporary directories.

## Reproducible experiment

```sh
PYTHONPATH=src python benchmarks/bench_context_dedup.py
```

Environment: Python 3.14.10, Linux ARM64 execution environment, 8 logical CPUs.
Corpus: 240 messages (60 exact repeats, 90 near-repeat variants, 90 distinct messages),
68,180 UTF-8 payload bytes. The benchmark exercises the **actual** `ArrowMessageBus.post()`,
`read_all()`, `SharedMemory.save()`, `list_all()`, and `build_digest()` implementations.
It also measures a standalone, lossless proposal:

1. Stable 64-bit SimHash over whitespace tokens, using BLAKE2b rather than randomized
   `hash()`. Candidate lookup scans the 16 top-nibble buckets within distance 3, then
   applies an exact Hamming-distance check. This is a candidate scheme, not a semantic
   similarity guarantee.
2. Exact 16-token chunks, keyed by the first 16 bytes of SHA-256. The implementation
   retains only one copy of each distinct chunk and uses its full SHA-256 as the chunk
   identity in a production design.
3. Integer dictionary coding: a chunk dictionary plus unsigned-varint token IDs and
   128-bit chunk IDs per message. Decoding must reproduce the original message exactly.

## Measured result (one recorded run)

| Measurement | Result |
|---|---:|
| Real bus posts | 240 rows, 274.72 ms |
| Real bus IPC + recent cache | 205,176 bytes (different serialization from payload baseline) |
| Bus rows retained / decoded | 240 / 240 |
| Real memory saves | 613.73 ms |
| Active memories after saves | 101 (139 exact repeats merged) |
| Memory digest | 2,179 characters under 2,400-character budget |
| Unique 16-token chunks | 192 |
| Chunk dictionary | 33,595 bytes |
| Message reference stream | 9,754 bytes |
| Coded dictionary + references | **43,349 bytes (63.6% of raw payload; 36.4% saved)** |
| Encode + SimHash + lookup | 92.97 ms |
| Decode | 1.25 ms |
| Near pairs found / actual among distinct fingerprints | 2 / 2 (100% on this corpus) |
| Lossless round trip | passed |

The bus/memory timings include real file I/O, atomic cache writes, locking, Arrow frame
serialization, and Markdown parsing. The proposal timings are in-memory Python and are
**not** an end-to-end bus speedup. Absolute times varied between runs under shared load.
The 205,176-byte bus result must not be divided by the 68,180-byte text payload: IPC
frames and the overlapping JSON cache are separate representations.

## Interpretation and limitations

- Exact memory dedup already works, but the O(number of memories) parse-and-compare pass
  becomes expensive as the shared corpus grows. A persistent `(scope, SHA-256(text))`
  index can replace that scan, with the filesystem remaining the source of truth.
- SimHash found the two near pairs among distinct fingerprints in this corpus. The other
  89 near-repeat variants did not produce distinct ≤3-bit fingerprints, so this is **not**
  evidence of useful near-duplicate recall. Token changes can move many SimHash bits;
  evaluate on real agent transcripts before enabling automatic merging.
- Chunk/dictionary coding saves space only when repeated chunks amortize dictionary
  overhead. With 192 unique chunks for 240 small messages, the dictionary still dominates
  storage. Larger, more repetitive contexts should improve the ratio; tiny one-off
  messages should bypass the dictionary.
- Chunk hashes prove byte identity, not semantic equivalence. Never replace a message
  solely because its SimHash is close: retain it as a delivery event and attach a
  `near_duplicate_of` hint for search/digest selection instead.

## Proposed integration (not implemented here)

1. Add an optional content-address column to bus frames: `body_sha256` and a list of
   chunk IDs. Preserve `msg_id`, timestamp, sender, recipient, and event ordering. The
   canonical Arrow row remains the audit record.
2. Store chunk blobs in the existing LayerFS blob store and reference them from the bus;
   generic Parquet dictionary compression then covers repeated references. Compact only
   after validating that every referenced chunk is durable.
3. In `SharedMemory`, maintain a sidecar hash index under the existing memory lock;
   rebuild it on missing/corrupt index. Keep exact-save behavior and Markdown compatibility.
4. Compute SimHash asynchronously for digest candidate selection. Deduplicate near
   matches at read time, with scope, recency, and pinning taking precedence.
5. Train a bounded dictionary from frequent chunks per team/project, version it, and
   fall back to raw chunks when compression does not reduce encoded size. Use the same
   dictionary version in Arrow manifest metadata to avoid cross-version corruption.

Benchmark artifact: `benchmarks/bench_context_dedup.py`.
