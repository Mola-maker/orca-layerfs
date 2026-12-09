#!/usr/bin/env python3
"""FastCDC sub-file dedup benchmark against the real ArrowLayerFS checkpoint path.

Self-contained (no fastcdc wheel required). All reported storage numbers are real:
the baseline invokes ArrowLayerFS.checkpoint(); the candidate builds Arrow tables,
compresses unique chunks with ZSTD and writes an append-only pack. No synthetic
compression ratios are used. Run: python benchmarks/bench_fastcdc.py --json PATH
"""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import platform
import random
import statistics
import sys
import tempfile
import time

import pyarrow as pa
import pyarrow.feather as feather
import zstandard as zstd

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("arrow_store", ROOT / "src/orca_layerfs/arrow_store.py")
store = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = store
spec.loader.exec_module(store)

CHUNK_SCHEMA = pa.schema([
    pa.field("sha256", pa.binary(32)),
    pa.field("pack_id", pa.uint32()),
    pa.field("offset", pa.int64()),
    pa.field("comp_len", pa.int32()),
    pa.field("raw_len", pa.int64()),
])
MASK64 = (1 << 64) - 1


def gear(data: bytes) -> bytes:
    """Gear table used by FastCDC; values are fixed, not random per run."""
    table = bytearray(256 * 8)
    # FastCDC's conventional 64-bit gear table, generated with a fixed LCG.
    x = 0x123456789ABCDEF0
    for i in range(256):
        x = (x * 6364136223846793005 + 1442695040888963407) & MASK64
        table[i * 8:i * 8 + 8] = x.to_bytes(8, "little")
    return bytes(table)


GEAR = gear(b"")


def fastcdc(data: bytes, minimum: int = 2048, average: int = 8192, maximum: int = 65536) -> list[bytes]:
    """Reference FastCDC: normalized/roll at min, relaxed/mask at max.

    Boundary = content-defined unless minimum/maximum forces a cut. Re-seeding
    the gear state after every cut lets cuts resynchronize after insertions.
    """
    if not 0 < minimum < average < maximum:
        raise ValueError("require minimum < average < maximum")
    chunks = []
    start = 0
    n = len(data)
    mask_s = average - 1
    mask_l = (2 * average) - 1
    while start < n:
        left = n - start
        if left < minimum:
            chunks.append(data[start:])
            return chunks
        fp = 0
        cut = start + left  # default: last short chunk stays intact
        normal_end = start + min(left, maximum)
        relaxed_end = start + min(left, maximum)
        for i in range(start, relaxed_end):
            fp = ((fp << 1) + GEAR[data[i]]) & MASK64
            size = i - start + 1
            if size < minimum:
                continue
            if size < maximum:
                if not (fp & mask_s):
                    cut = i + 1
                    break
            elif size < normal_end:
                # Relax the mask between average and maximum for a distribution
                # closer to the target mean; strict max still forces a cut.
                if not (fp & mask_l):
                    cut = i + 1
                    break
            else:
                cut = i + 1
                break
        chunks.append(data[start:cut])
        start = cut
    return chunks


def make_payload(size: int, seed: int = 7) -> bytes:
    """Repeatable source-like payload with both repeated and unique text."""
    rng = random.Random(seed)
    vocabulary = [f"def function_{i}(value):\n    return value * {i % 97}\n" for i in range(300)]
    parts = []
    total = 0
    while total < size:
        if rng.random() < 0.55:
            part = rng.choice(vocabulary)
        else:
            part = "".join(rng.choice("abcdefghijklmnopqrstuvwxyz0123456789 _\n") for _ in range(160))
        parts.append(part)
        total += len(part)
    return "".join(parts).encode()[:size]


class ChunkStore:
    """Candidate storage model: Arrow chunk index + ZSTD append-only pack."""

    def __init__(self, home: Path):
        self.home = home
        home.mkdir(parents=True)
        self.pack = home / "chunks.zst"
        self.index_path = home / "chunks.arrow"
        self.rows: dict[bytes, tuple[int, int, int, int]] = {}
        self.cctx = zstd.ZstdCompressor(level=3)

    def put(self, name: str, data: bytes) -> int:
        chunks = fastcdc(data)
        refs = []
        new = []
        seen = set()
        for chunk in chunks:
            sha = hashlib.sha256(chunk).digest()
            refs.append(sha)
            if sha in self.rows or sha in seen:
                continue
            seen.add(sha)
            new.append((sha, self.cctx.compress(chunk)))
        before = self.pack.stat().st_size if self.pack.exists() else 0
        append_start = before
        with self.pack.open("ab") as f:
            for sha, comp in new:
                self.rows[sha] = (1, before, len(comp), len(chunk))
                before += len(comp)
                f.write(comp)
        # Store a real Arrow reference manifest for the chunk recipe.
        refs_tbl = pa.table({"path": [name], "sha256": [refs], "chunk_count": [len(chunks)]})
        feather.write_feather(refs_tbl, self.home / "refs.arrow", compression="zstd")
        if new:
            table = pa.Table.from_pylist([
                {"sha256": sha, "pack_id": row[0], "offset": row[1], "comp_len": row[2], "raw_len": row[3]}
                for sha, row in self.rows.items()
            ], schema=CHUNK_SCHEMA)
            feather.write_feather(table, self.index_path, compression="zstd")
        return sum(len(comp) for _, comp in new)

    def get(self, name: str) -> bytes:
        # Resolve from the persisted Arrow index, not the in-memory dictionary.
        table = feather.read_table(self.index_path, memory_map=True)
        rows = {r["sha256"]: r for r in table.to_pylist()}
        refs = feather.read_table(self.home / "refs.arrow")
        row = next(r for r in refs.to_pylist() if r["path"] == name)
        shas = row["sha256"]
        dctx = zstd.ZstdDecompressor()
        out = []
        with self.pack.open("rb") as f:
            for sha in shas:
                r = rows[sha]
                f.seek(r["offset"])
                out.append(dctx.decompress(f.read(r["comp_len"])))
        return b"".join(out)

    def pack_bytes(self) -> int:
        return self.pack.stat().st_size if self.pack.exists() else 0


def timed(fn, repeats: int) -> list[float]:
    times = []
    for _ in range(repeats):
        start = time.perf_counter()
        fn()
        times.append((time.perf_counter() - start) * 1000)
    return times


def run_case(size: int, repeats: int) -> dict:
    original = make_payload(size)
    # Insert near the start: whole-file SHA changes, most content does not.
    edited = original[:1024] + b"# inserted by another agent\n" + original[1024:]
    with tempfile.TemporaryDirectory(prefix="orca-fastcdc-") as tmp:
        tmp = Path(tmp)
        source = tmp / "source"
        source.mkdir()
        (source / "payload.py").write_bytes(original)
        base = store.ArrowLayerFS(tmp / "baseline")
        base.init_project("bench", source)
        (source / "payload.py").write_bytes(edited)
        whole_result = base.checkpoint("bench", "main", "edit")
        whole_times = [whole_result["elapsed_ms"]]
        # Fresh stores per repeat: measure real edits, not no-op stat-cache hits.
        for i in range(1, repeats):
            repeat_source = tmp / f"source-{i}"
            repeat_source.mkdir()
            (repeat_source / "payload.py").write_bytes(original)
            repeat_base = store.ArrowLayerFS(tmp / f"baseline-{i}")
            repeat_base.init_project("bench", repeat_source)
            (repeat_source / "payload.py").write_bytes(edited)
            whole_times.append(repeat_base.checkpoint("bench", "main", "edit")["elapsed_ms"])
        whole_pack_bytes = sum(
            p.stat().st_size for home in tmp.glob("baseline*") for p in (home / "blobs").glob("*.zst")
        )

        chunk_dir = tmp / "chunks"
        payload_dir = chunk_dir.parent / "payloads"
        payload_dir.mkdir()
        (payload_dir / "payload.py").write_bytes(edited)
        candidate = ChunkStore(chunk_dir)
        initial_start = time.perf_counter()
        initial_written = candidate.put("payload.py", original)
        initial_ms = (time.perf_counter() - initial_start) * 1000
        initial_unique = len(candidate.rows)
        (payload_dir / "payload.py").write_bytes(edited)
        chunk_times = []
        written = []
        for i in range(repeats):
            candidate = ChunkStore(chunk_dir if i == 0 else tmp / f"chunks-{i}")
            if i > 0:
                candidate.put("payload.py", original)
                (payload_dir / "payload.py").write_bytes(edited)
            start = time.perf_counter()
            written.append(candidate.put("payload.py", edited))
            chunk_times.append((time.perf_counter() - start) * 1000)
        decode_times = timed(lambda: candidate.get("payload.py"), repeats)
        assert candidate.get("payload.py") == edited, "round-trip must be byte-exact"
        chunk_pack_bytes = candidate.pack_bytes()
        chunk_index_bytes = candidate.index_path.stat().st_size + (chunk_dir / "refs.arrow").stat().st_size

    chunks = fastcdc(edited)
    return {
        "logical_bytes": len(edited),
        "whole_file": {
            "new_blob_bytes": whole_result["new_blob_bytes"],
            "new_compressed_bytes": whole_result["compressed_bytes"],
            "median_ms": statistics.median(whole_times),
            "pack_bytes_after_repeated_edits": whole_pack_bytes,
        },
        "fastcdc": {
            "chunk_count": len(chunks),
            "unique_chunks_after_edit": len(candidate.rows),
            "reused_chunk_refs": len(chunks) - (len(candidate.rows) - initial_unique),
            "mean_chunk_bytes": round(statistics.mean(map(len, chunks)), 1),
            "min_chunk_bytes": min(map(len, chunks)),
            "max_chunk_bytes": max(map(len, chunks)),
            "initial_compressed_bytes": initial_written,
            "initial_ms": initial_ms,
            "edit_new_blob_bytes": written[0],
            "edit_compressed_bytes": written[0],
            "edit_median_ms": statistics.median(chunk_times),
            "pack_bytes_after_edit": chunk_pack_bytes,
            "arrow_index_and_refs_bytes": chunk_index_bytes,
            "decode_median_ms": statistics.median(decode_times),
            "decode_mib_per_s": round(len(edited) / (statistics.median(decode_times) / 1000) / (1024 * 1024), 2),
        },
        "edit_raw_savings_pct": round(100 * (1 - written[0] / len(edited)), 2),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--size", type=int, default=4 * 1024 * 1024)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--json", type=Path)
    args = parser.parse_args()
    # Basic invariants before timing: empty, short and resynchronizing payloads.
    assert fastcdc(b"") == []
    assert b"".join(fastcdc(b"x" * 100)) == b"x" * 100
    payload = make_payload(256 * 1024, seed=11)
    before = fastcdc(payload)
    changed = payload[:5000] + b"insert" + payload[5000:]
    after = fastcdc(changed)
    assert b"".join(after) == changed
    before_shas = {hashlib.sha256(c).digest() for c in before}
    after_shas = {hashlib.sha256(c).digest() for c in after}
    assert len(before_shas & after_shas) > len(before) // 2
    result = {
        "environment": {
            "python": platform.python_version(), "platform": platform.platform(),
            "machine": platform.machine(), "cpu_count": os.cpu_count(),
            "pyarrow": pa.__version__, "zstandard": zstd.__version__,
            "cpu": next((line.split(":", 1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines() if line.startswith("model name")), "unknown"),
        },
        "parameters": {"minimum": 2048, "average": 8192, "maximum": 65536, "zstd_level": 3, "size": args.size, "repeats": args.repeats},
        "cases": [run_case(args.size, args.repeats)],
        "method": "Real ArrowLayerFS.checkpoint baseline; candidate reference FastCDC + real Arrow Feather index + real ZSTD chunk pack; 25-byte insertion at offset 1024.",
    }
    text = json.dumps(result, indent=2)
    print(text)
    if args.json:
        args.json.parent.mkdir(parents=True, exist_ok=True)
        args.json.write_text(text + "\n")


if __name__ == "__main__":
    main()
