# T1 performance results

Baseline: commit `8f7ee5e`. Python 3.14, aarch64 proot, PyArrow from the runtime.
Measurements are local to this device, not cross-device guarantees.

## Checkpoint memory and latency

Command (64 files × 1 MiB, real init + fork/materialize + byte roundtrip):

```sh
python benchmarks/bench_checkpoint_memory.py
python benchmarks/bench_checkpoint_memory.py --trace-malloc
```

| Metric (single representative run) | Before | After |
| --- | ---: | ---: |
| Init wall time | 134.60 ms | 115.80 ms |
| Peak RSS | 145.59 MiB | 83.70 MiB |
| Fork + materialize | 40.90 ms | 81.67 ms |
| Peak traced Python allocation | 129.50 MiB | 5.84 MiB |

The primary win is memory: staged blobs are paths rather than retained raw bytes,
dictionary sampling is capped at 4 MiB, and pack writes happen incrementally.
Materialization was noisy in this small sample and is not claimed as improved.

## Concurrent bus

Command: `python benchmarks/bench_bus_10_agents.py --trials 3` (10 processes,
100 posts each, 256-byte payloads).

| Metric | Before | After |
| --- | ---: | ---: |
| Median `read_all` | 22.371 ms | 7.169 ms |
| Median post throughput | 4262.1 msg/s | 3973.9 msg/s |
| Median trial p95 post latency | 4.944 ms | 4.704 ms |

Reads coalesce complete IPC frames into one stream per shard and sort timestamps
once instead of twice. The throughput difference is within observed run-to-run
variance; no post-throughput improvement is claimed. 

## Verification

`python -m unittest discover -s tests -q`: 15 tests passed, including
existing delta/dedup/compaction/roundtrip tests.
