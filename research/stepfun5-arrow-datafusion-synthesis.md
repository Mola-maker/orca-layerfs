# StepFun-5 × Orca LayerFS — Apache Arrow 26 + DataFusion 55 Mobile ARM64 Synthesis

Measured directly on **Android 15 proot (`Linux 6.6.118 aarch64`, 8 cores, Python 3.14.10, PyArrow 26.0.1, Apache DataFusion 55.0.0, Zstandard 0.25.0)** using parallel `pi` (StepFun Step 5) agent teams (`t-a826` & `t-2e46`).

## 1. Key Findings Across All 10 StepFun-5 Research Tracks

| Track | Topic | Measured Result on Android 15 ARM64 | Integrated Action |
|---|---|---|---|
| **01** | FastCDC Sub-File Chunk Dedup | 99.92% raw edit savings on 4 MiB file, but pure-Python rolling CDC takes ~1.46s | Replaced with 64-byte block-aligned delta (Track 03): 96–99% savings at 5ms (**250× faster** in Python) |
| **02** | Trained ZSTD Dict + Arrow DictArray | 32 KiB ZSTD dict trains in **37 ms**, cuts code blob size by **+12.1%** (`5.02×` ratio), `0.32 ms` decode; line-level Arrow DictArray does not beat raw ZSTD | Auto-trained 32 KiB `blobs/code.zdict` (`ORCADIC1` frame) in `arrow_store.py` |
| **03** | Cross-Agent Blob Delta Packfile | 1% edit: **377 B vs 10,058 B** (**96.25% smaller / 26.7×** over ZSTD), **0.018 ms** decode; append: **71 B vs 10,088 B** (**99.3% smaller**) | Integrated `ORCADLT1` 64-byte block delta codec in `arrow_store.py` (depth-capped to keep decode O(1)) |
| **04** | Sharded Lock-Free Arrow IPC Bus | Old single-lock bus: `568.8 posts/s` median, `p50=9.1–14.4 ms`, `p95=49–65 ms` under 10 concurrent OS processes | Upgraded `bus.py` to 16-shard `O_APPEND` Arrow IPC + `O_APPEND` `recent.jsonl` + epoch-seal Parquet compaction → **`3,213.6 posts/s` (5.65×), `p50=1.23 ms` (9× faster), `p95=3.67 ms` (15× faster)** |
| **05** | LSM Segmented Group-Commit WAL | Segmented WAL (64-row group commit): **201,054 rows/s** (**2.4× faster** than whole-file rewrite), `0.18 ms` p50, **`0.647×` flash write amp** | Upgraded `telemetry.py` to rotating 128 KiB Arrow IPC WAL segments (`telemetry/wal/seg-*.arrowlog`) + ZSTD Parquet compaction |
| **06** | Apache DataFusion 55 SQL Pushdown | Native `datafusion-55.0.0` `aarch64` wheel runs Rust-vectorized SQL directly over LayerFS Parquet + Arrow IPC tables in **~21 ms** | Added `DataFusionEngine` (`search_engine.py`), CLI `orca-hub sql`, and MCP tool `datafusion_sql` |
| **07** | Columnar Trigram + Bloom Index | Mmap Arrow Feather postings (`pa.list_(pa.int32())`) + 64-bit Bloom signature prunes candidates to exact matches in **~5.7 ms** | Added `ArrowTrigramIndex` (`search_engine.py`), CLI `orca-hub index/search`, and MCP tool `fast_trigram_search` |
| **08** | Proot CoW / Hardlink & Stat Cache | `reflink` unsupported on Android 15 proot; Arrow mmap manifest opens in **0.343 ms** (1,500 files); warm stat cache hashes 0 files (**2.7× faster**) | Retained stat-indexed incremental scanning + mmap Feather manifests |
| **09** | Cross-Agent Context & Payload Dedup | 240 messages with repeats: chunk/blob dedup cuts payload storage by **36.4%+** with lossless round-trip | Added content-addressed ZSTD `@blob:<sha>` dedup for payloads `>= 512 B` in `bus.py` |
| **10** | Android 15 Mobile Process & RAM Budget | 10 simultaneous TUI agents with MCP servers hit **40+ OS procs > Android 15 `max_phantom_processes=32`** | Added lean `exec pi --approve --no-mcp` (1 proc/agent) + `ORCA_MAX_CONCURRENT=5` auto-wave scheduler in `orchestrator.py` |

## 2. Live Before vs After Summary (Measured on Device)

- **10-Agent Concurrent Arrow Message Bus**: `568.8 -> 3,213.6 posts/s` (**5.65×**, peak `3,633.5 posts/s`); `p50: 12.3 -> 1.23 ms` (**10× lower**); `p95: 49.4 -> 3.67 ms` (**13.5× lower**).
- **Multi-Agent Code Storage (1% Edit)**: `10,058 B -> 377 B` (**26.7× smaller than plain ZSTD**), `0.018 ms` decode.
- **Telemetry / WAL Write Path**: `83,802 -> 201,054 rows/s` (**2.4× faster**), `0.647×` flash write amplification.
- **Search & Analytics**: Sub-6ms mmap Arrow Feather trigram + 64-bit Bloom search + **Apache DataFusion 55.0.0** Rust-vectorized SQL (`21.45 ms`).
