#!/usr/bin/env python3
"""Measure checkpoint RSS and wall time on a many-blob workspace.

Run with: PYTHONPATH=src python benchmarks/bench_checkpoint_memory.py
Uses an isolated temporary store and real ArrowLayerFS checkpoint/materialize APIs.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import resource
import sys
import tempfile
import time
import tracemalloc

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from orca_layerfs.arrow_store import ArrowLayerFS  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--files", type=int, default=64)
    parser.add_argument("--file-kib", type=int, default=1024)
    parser.add_argument("--trace-malloc", action="store_true", help="measure Python peak allocations (adds overhead)")
    args = parser.parse_args()
    if args.trace_malloc:
        tracemalloc.start()
    with tempfile.TemporaryDirectory(prefix="orca-mem-bench-") as tmp:
        root = Path(tmp)
        src = root / "src"
        src.mkdir()
        payload = bytes(range(256)) * (args.file_kib * 4)
        for i in range(args.files):
            # Distinct compressible content avoids blob dedup masking costs.
            (src / f"module_{i:04d}.bin").write_bytes(payload + str(i).encode() * 64)
        fs = ArrowLayerFS(root / "store")
        start = time.perf_counter()
        init = fs.init_project("mem", src)
        checkpoint_ms = (time.perf_counter() - start) * 1000
        start = time.perf_counter()
        branch = fs.fork_branch("mem", "verify")
        materialize_ms = (time.perf_counter() - start) * 1000
        print(json.dumps({
            "files": args.files,
            "file_kib": args.file_kib,
            "logical_mib": round(args.files * args.file_kib / 1024, 2),
            "init_ms": round(checkpoint_ms, 2),
            "fork_materialize_ms": round(materialize_ms, 2),
            "peak_rss_mib": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 2),
            "peak_traced_mib": round(tracemalloc.get_traced_memory()[1] / 2**20, 2) if args.trace_malloc else None,
            "committed_files": init["files"],
            "verified_files": branch["materialized"]["written"],
        }, indent=2))


if __name__ == "__main__":
    main()
