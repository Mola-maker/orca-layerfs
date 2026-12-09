# Track 02 — Trained ZSTD Dictionary + Arrow DictionaryArray

## Scope and verdict

This track measured two **different** dictionary mechanisms on the real
`src/orca_layerfs/*.py` corpus:

1. A trained `zstandard.train_dictionary()` used as the ZSTD frame dictionary.
2. An Arrow `DictionaryArray` over unique source lines, serialized through
   Arrow IPC and then compressed with ordinary ZSTD.

They are not interchangeable. A trained ZSTD dictionary contains patterns for
the ZSTD compressor; an Arrow dictionary replaces repeated values with integer
indices and must be understood by Arrow readers. Combining them was not tested
here and should not be assumed to compose profitably.

**Verdict:** a 32 KiB trained ZSTD dictionary is useful for raw source blobs,
including a held-out source variant, but costs more than it saves on the Arrow
IPC line-column representation at the tested levels. Keep the trained dictionary
for blob storage. Do not enable line-level Arrow dictionary encoding for code
snapshots on this evidence alone; it is a schema/query choice, not a transparent
compression win.

No production code was changed.

## Reproducible benchmark

Run from the repository root:

```sh
python benchmarks/bench_zstd_dictionary.py --output .cache/track02-results.json
```

The script trains with `zstandard.train_dictionary()` and asserts byte-exact
ZSTD decompression, Arrow IPC schema/value equality, and matching Arrow
`to_pylist()` results for string and dictionary storage. Timings are medians of
seven runs after one warm-up; each timing includes compressor/decompressor
construction. Training time is reported separately.

Environment: ARM64 Linux under proot (Android host), Python-zstandard 0.25.0,
PyArrow 26.0.1, single-threaded ZSTD (`threads=0`), levels 1/3/6/9.

Corpus: 13 Python files, 218,647 bytes. Dictionary training used 3,693 unique
lines (`k=256`, `d=8`, `split_point=0`, fixed dictionary ID
`0xD1C7A11`). Both 8 KiB and 32 KiB dictionaries were evaluated.

The held-out input was a deterministic variant of `orchestrator.py` (54,963
bytes): renamed `Orchestrator`/`orchestrator` and introduced `_unseen_` prefixes.
It was **not** included in dictionary training. Its SHA-256 is
`88672a80cc5e947c79a0408657621fc7c0bec481a336a26f5a478fee682ad5c0`.
This is a same-domain generalization test, not an independent benchmark of
unrelated languages or repositories.

## ZSTD dictionary training cost

| Dictionary | Training time |
|---:|---:|
| 8 KiB | 0.019 s |
| 32 KiB | 0.037 s |

Training is cheap for this corpus, but a 32 KiB dictionary is real persistent
storage and reader memory, not free per-object metadata.

## Raw source compression

Sizes include the complete ZSTD frame. Ratio is input bytes / payload bytes;
compression and decompression times are milliseconds per entire dataset.

### Training corpus (218,647 bytes)

| Level | Dictionary | Payload | Ratio | Compress | Decompress |
|---:|---:|---:|---:|---:|---:|
| 1 | none | 58,026 B | 3.77x | 1.02 | 0.30 |
| 1 | 8 KiB | 56,817 B | 3.85x | 1.32 | 0.41 |
| 1 | 32 KiB | 56,362 B | 3.88x | 1.22 | 0.36 |
| 3 | none | 54,253 B | 4.03x | 1.27 | 0.34 |
| 3 | 8 KiB | 53,232 B | 4.11x | 1.52 | 0.41 |
| 3 | 32 KiB | 48,187 B | 4.54x | 1.62 | 0.33 |
| 6 | none | 49,607 B | 4.41x | 3.49 | 0.25 |
| 6 | 8 KiB | 49,172 B | 4.45x | 4.30 | 0.32 |
| 6 | 32 KiB | 43,583 B | 5.02x | 4.23 | 0.32 |
| 9 | none | 48,167 B | 4.54x | 6.53 | 0.25 |
| 9 | 8 KiB | 48,335 B | 4.52x | 10.98 | 0.32 |
| 9 | 32 KiB | 41,420 B | 5.28x | 8.04 | 0.30 |

The 32 KiB dictionary improves the level-6 training payload by 6,024 bytes
(12.1%). Against a 32 KiB stored dictionary, that is only about **6 similar
files** to amortize the dictionary itself; actual break-even must include
manifest overhead, dictionary version churn, and the expected number of blobs
sharing it. Larger dictionaries are not universally better: 8 KiB at level 9 is
worse than no dictionary on this corpus.

### Held-out orchestrator variant (54,963 bytes)

| Level | Dictionary | Payload | Ratio | Compress | Decompress |
|---:|---:|---:|---:|---:|---:|
| 1 | none | 15,807 B | 3.48x | 0.24 | 0.08 |
| 1 | 8 KiB | 14,897 B | 3.69x | 0.37 | 0.13 |
| 1 | 32 KiB | 13,351 B | 4.12x | 0.37 | 0.11 |
| 3 | none | 14,981 B | 3.67x | 0.29 | 0.08 |
| 3 | 8 KiB | 13,987 B | 3.93x | 0.43 | 0.12 |
| 3 | 32 KiB | 11,871 B | 4.63x | 0.55 | 0.12 |
| 6 | none | 13,828 B | 3.97x | 0.96 | 0.08 |
| 6 | 8 KiB | 12,750 B | 4.31x | 1.18 | 0.11 |
| 6 | 32 KiB | 10,778 B | 5.10x | 1.24 | 0.11 |
| 9 | none | 13,578 B | 4.05x | 1.58 | 0.09 |
| 9 | 8 KiB | 12,483 B | 4.40x | 3.55 | 0.12 |
| 9 | 32 KiB | 10,268 B | 5.35x | 2.35 | 0.12 |

The 32 KiB level-6 held-out saving is 3,050 bytes (22.1%), or roughly **11
similar files** to amortize the dictionary. Thus the benefit is not merely
memorization of the training corpus, though it remains same-domain data.

Decompression with a dictionary is slightly slower here (0.30–0.41 ms versus
0.25–0.34 ms on the corpus), while encoding is often slower. The useful
trade-off is storage savings, not speed. Level 3 with 32 KiB is a reasonable
mobile latency/size starting point; level 6 is better only when the extra CPU is
acceptable.

## Arrow DictionaryArray over source lines

For this test, duplicate lines were collapsed into a unique dictionary and each
line became an `int32` index. This avoids the common mistake of putting every
occurrence in the dictionary. Both columns were written as Arrow IPC streams,
read back, checked for equality, and then compressed with ordinary ZSTD (no
trained ZSTD dictionary).

Arrow IPC sizes before ZSTD:

| Dataset | String array | DictionaryArray | Change |
|---|---:|---:|---:|
| Training corpus | 240,632 B | 221,656 B | -7.9% |
| Held-out variant | 60,608 B | 58,048 B | -4.2% |

Dictionary encoding removes repeated source lines, but the IPC file still
carries the unique dictionary, offsets, indices, and schema. ZSTD then
re-discovers regularities in that representation. After ZSTD the small raw IPC
win disappears:

| Dataset | Level | String IPC + ZSTD | Dictionary IPC + ZSTD | Dictionary change |
|---|---:|---:|---:|---:|
| Training corpus | 1 | 78,031 B | 81,209 B | +4.1% |
| Training corpus | 3 | 72,517 B | 75,678 B | +4.4% |
| Training corpus | 6 | 68,285 B | 72,378 B | +6.0% |
| Held-out variant | 1 | 20,645 B | 22,616 B | +9.5% |
| Held-out variant | 3 | 19,721 B | 20,787 B | +5.4% |
| Held-out variant | 6 | 18,245 B | 19,537 B | +7.1% |

These sizes are IPC payloads only; no outer content hash, dictionary artifact,
or manifest record is included. Nevertheless, the result is clear for this
schema: dictionary encoding plus ZSTD is consistently worse than string
encoding plus ZSTD, especially on the held-out file.

## Integration recommendation

1. **Blob path:** store a versioned, content-class-specific trained dictionary
   artifact separately; put its stable ID/hash in the blob descriptor. Retain
   fallback decoding for old/no-dictionary frames. Do not silently delete a
   dictionary while blobs reference it.
2. **Default policy:** train a 32 KiB dictionary on representative Python and
   JSON/manifest samples, but validate on held-out files. Prefer level 3 for
   mobile writes and level 6 only for cold/background data.
3. **Budget:** one 32 KiB dictionary per content class costs 32 KiB of resident
   decompressor state and persistent space. Share immutable decompressor objects
   across a process rather than constructing one per file; dictionary creation
   is included in the conservative timings above.
4. **Arrow path:** keep `source_line` as a normal string column for compressed
   code snapshots. Consider `DictionaryArray` for low-cardinality dimensions
   (agent ID, event kind, path, status) where equality/group-by operations
   benefit, not as a replacement for the trained blob dictionary.
5. **Do not stack blindly:** a future combined Arrow-dictionary + trained-ZSTD
   experiment must measure total IPC/frame bytes and decoding compatibility.
   There is no evidence in this run that stacking helps.

## Limitations

- One small, same-language corpus and one held-out variant on one ARM64/proot
  environment; timings are indicative, not a universal performance claim.
- Training used unique lines only. Other sampling strategies (whole functions,
  chunks, JSON records) may improve the dictionary.
- Arrow tests used one line per row. Byte-offset ranges, many files in one
  table, per-file dictionaries, or token columns would produce different results.
- This track did not change production storage or run the full test suite; it
  delivers a reproducible benchmark and an evidence-based integration decision.
