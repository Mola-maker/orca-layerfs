#!/usr/bin/env python3
"""Track03: cross-agent blob delta + ZSTD versus independent full-ZSTD blobs.

Corpus: real tracked Python/test/README bytes at HEAD, with deterministic small
edits between successive agent snapshots. No external delta package is needed.
The binary delta is a stream of COPY (base offset/length) and INSERT operations,
itself ZSTD-compressed. A fixed 88-byte header authenticates the base and target.

Run from the repository root:
    PYTHONPATH=src python benchmarks/bench_delta_pack.py
"""
from __future__ import annotations

import difflib
import hashlib
import json
import platform
import statistics
import struct
import subprocess
import tempfile
import time
from pathlib import Path

import zstandard as zstd

MAGIC = b"ORCADLT1"
HEADER = struct.Struct("<8sQQ32s32s")
COPY = struct.Struct("<cII")  # opcode, base offset, length
INSERT = struct.Struct("<cI")  # opcode, byte count (followed by literals)
BLOCK = 512  # sequence granularity; controls matcher cost, not correctness


def sha(data: bytes) -> bytes:
    return hashlib.sha256(data).digest()


def encode_delta(base: bytes, target: bytes) -> bytes:
    if not base:
        raise ValueError("delta needs a nonempty base")
    operations = bytearray()
    # Autojunk=False matters: repeated source tokens are common in Python/code.
    matcher = difflib.SequenceMatcher(None, base, target, autojunk=False)
    for tag, a0, a1, b0, b1 in matcher.get_opcodes():
        if tag == "equal":
            operations += COPY.pack(b"C", a0, a1 - a0)
        else:
            operations += INSERT.pack(b"I", b1 - b0) + target[b0:b1]
    program = bytes(operations)
    header = HEADER.pack(MAGIC, len(base), len(target), sha(base), sha(target))
    compressed = zstd.ZstdCompressor(level=3).compress(program)
    return header + compressed


def decode_delta(base: bytes, packed: bytes) -> bytes:
    if len(packed) < HEADER.size + 3:
        raise ValueError("truncated delta")
    magic, base_len, target_len, base_sha, target_sha = HEADER.unpack_from(packed)
    if magic != MAGIC or len(base) != base_len or sha(base) != base_sha:
        raise ValueError("delta base mismatch")
    program = zstd.ZstdDecompressor().decompress(packed[HEADER.size:])
    out = bytearray()
    pos = 0
    while pos < len(program):
        if program[pos] == ord("C"):
            if pos + COPY.size > len(program):
                raise ValueError("truncated COPY")
            _, offset, length = COPY.unpack_from(program, pos)
            pos += COPY.size
            if offset + length > len(base):
                raise ValueError("COPY outside base")
            out += base[offset:offset + length]
        elif program[pos] == ord("I"):
            if pos + INSERT.size > len(program):
                raise ValueError("truncated INSERT")
            _, length = INSERT.unpack_from(program, pos)
            pos += INSERT.size
            if pos + length > len(program):
                raise ValueError("truncated literal")
            out += program[pos:pos + length]
            pos += length
        else:
            raise ValueError("unknown delta opcode")
    if len(out) != target_len or sha(out) != target_sha:
        raise ValueError("decoded target mismatch")
    return bytes(out)


def head_files() -> dict[str, bytes]:
    paths = subprocess.check_output(
        ["git", "ls-tree", "-r", "--name-only", "HEAD", "src/orca_layerfs", "tests"],
        text=True,
    ).splitlines()
    paths = [p for p in paths if p.endswith(".py")]
    paths.append("README.md")
    return {p: subprocess.check_output(["git", "show", f"HEAD:{p}"]) for p in paths}


def snapshots(corpus: dict[str, bytes], count: int = 12) -> list[dict[str, bytes]]:
    """Cumulative edits: one scattered insertion + one append per generation."""
    current = dict(corpus)
    result = [dict(current)]
    names = list(current)
    for generation in range(1, count + 1):
        path = names[(generation * 5) % len(names)]
        data = current[path]
        # An edit well inside the blob exercises COPY/COPY, not just append.
        marker = (f"\n# agent edit generation {generation}: context={sha(data)[:8].hex()}\n").encode()
        offset = 64 + (generation * 977) % max(1, len(data) - 128)
        data = data[:offset] + marker + data[offset:]
        path2 = names[(generation * 7 + 3) % len(names)]
        current[path2] += f"\n# handoff note {generation}\n".encode()
        current[path] = data
        result.append(dict(current))
    return result


def timed(fn, repeats: int) -> list[float]:
    samples = []
    for _ in range(repeats):
        start = time.perf_counter_ns()
        fn()
        samples.append((time.perf_counter_ns() - start) / 1e6)
    return sorted(samples)


def percentile(samples: list[float], q: float) -> float:
    return samples[min(len(samples) - 1, int(q * (len(samples) - 1)))]


def main() -> None:
    corpus = head_files()
    generations = snapshots(corpus)
    # Chained bases model agents sharing the preceding snapshot. Include all
    # files each time: delta can fall back to INSERT for unrelated blobs.
    pairs = []
    full_sizes = delta_sizes = full_raw = 0
    for prev, target in zip(generations, generations[1:]):
        for path, data in target.items():
            base = prev[path]
            packed = encode_delta(base, data)
            assert decode_delta(base, packed) == data
            pairs.append((path, base, data, zstd.ZstdCompressor(level=3).compress(data), packed))
            full_raw += len(data)
            full_sizes += len(pairs[-1][3])
            delta_sizes += len(packed)

    # Warm-cache decode: base bytes already in memory, no network/disk reads.
    # Include decompression of the delta itself and hash verification.
    full_decode, delta_decode = [], []
    for _, base, _, full, packed in pairs:
        full_decode += timed(lambda: zstd.ZstdDecompressor().decompress(full), 15)
        delta_decode += timed(lambda: decode_delta(base, packed), 15)

    # Cold process-visible reads: one base-file open/read + target I/O per pair,
    # repeated in a temp directory. OS page cache may still be warm: this is a
    # filesystem read benchmark, not a physical-flash latency measurement.
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        full_io, delta_io = [], []
        for index, (_, base, _, full, packed) in enumerate(pairs):
            base_path = root / f"base-{index}"
            full_path = root / f"full-{index}"
            delta_path = root / f"delta-{index}"
            base_path.write_bytes(base)
            full_path.write_bytes(full)
            delta_path.write_bytes(packed)

            def read_full():
                return zstd.ZstdDecompressor().decompress(full_path.read_bytes())

            def read_delta():
                return decode_delta(base_path.read_bytes(), delta_path.read_bytes())

            full_io += timed(read_full, 7)
            delta_io += timed(read_delta, 7)

    encode_ms = []
    for _, base, target, _, _ in pairs:
        encode_ms += timed(lambda: encode_delta(base, target), 3)
    raw_mib = full_raw / 2**20
    result = {
        "platform": {
            "machine": platform.machine(), "python": platform.python_version(),
            "zstandard": zstd.__version__, "kernel": platform.release(),
        },
        "corpus": {"head_files": len(corpus), "generations": len(generations),
                   "blob_pairs": len(pairs), "raw_mib": raw_mib,
                   "edit_model": "real HEAD source bytes + deterministic scattered/appended edits"},
        "sizes": {"full_zstd_bytes": full_sizes, "delta_zstd_bytes": delta_sizes,
                  "full_ratio": full_sizes / full_raw, "delta_ratio": delta_sizes / full_raw,
                  "delta_vs_full_percent": 100 * (1 - delta_sizes / full_sizes)},
        "decode_warm_cache": {
            "full_ms_median": statistics.median(full_decode),
            "delta_ms_median": statistics.median(delta_decode),
            "full_ms_p95": percentile(full_decode, .95),
            "delta_ms_p95": percentile(delta_decode, .95),
            "full_mib_s": raw_mib / (statistics.median(full_decode) / 1000),
            "delta_mib_s": raw_mib / (statistics.median(delta_decode) / 1000),
        },
        "decode_with_file_reads": {
            "full_ms_median": statistics.median(full_io),
            "delta_ms_median": statistics.median(delta_io),
            "full_ms_p95": percentile(full_io, .95),
            "delta_ms_p95": percentile(delta_io, .95),
        },
        "encode_ms_median": statistics.median(encode_ms),
        "encode_ms_p95": percentile(encode_ms, .95),
    }
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
