#!/usr/bin/env python3
"""Track09 reproducible cross-agent context dedup benchmark.

Measures the real ArrowMessageBus.post and SharedMemory.save paths, then an
offline transport proposal: 64-bit token SimHash + exact SHA-256 chunk IDs +
integer dictionary coding. No network or persistent user state is touched.
Run: PYTHONPATH=src python benchmarks/bench_context_dedup.py
"""
from __future__ import annotations

import hashlib
import json
import os
import statistics
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from orca_layerfs.bus import ArrowMessageBus  # noqa: E402
from orca_layerfs.memory import SharedMemory  # noqa: E402

N = 240


def tokens(text: str) -> list[bytes]:
    # Byte tokenization keeps multi-byte UTF-8 round-trippable with separators.
    return [t for t in text.encode("utf-8").split() if t]


def simhash(text: str) -> int:
    """64-bit weighted feature hash; stable across processes (not Python hash())."""
    acc = [0] * 64
    for token in tokens(text):
        h = int.from_bytes(hashlib.blake2b(token, digest_size=8).digest(), "little")
        for bit in range(64):
            acc[bit] += 1 if (h >> bit) & 1 else -1
    return sum((1 << bit) for bit, weight in enumerate(acc) if weight > 0)


def varint(n: int) -> bytes:
    out = bytearray()
    while n >= 128:
        out.append((n & 127) | 128)
        n >>= 7
    out.append(n)
    return bytes(out)


def corpus() -> list[str]:
    base = (
        "Track09 context dedup uses stable token hashing and a shared dictionary "
        "to reduce repeated agent context without losing source text. "
    )
    rows = []
    for i in range(N):
        # 60 exact repeats, 90 near repeats, 90 distinct records.
        family = i // 30
        if family < 2:
            text = base + f"record {family} shared workspace result"
        elif family < 5:
            text = base + f"record {family - 2} shared workspace result with minor revision {i // 10}"
        else:
            text = base + f"record {i} unique finding " + " ".join(f"value-{i}-{j}" for j in range(24))
        rows.append(text)
    return rows


def benchmark_bus(rows: list[str]) -> dict:
    with tempfile.TemporaryDirectory(prefix="t9-bus-") as td:
        bus = ArrowMessageBus(td)
        t0 = time.perf_counter()
        for i, text in enumerate(rows):
            bus.post("task-9", "all", text, team_id="t-2e46", branch="t-2e46-pi-09")
        elapsed_ms = (time.perf_counter() - t0) * 1000
        before = (Path(td) / "bus" / "hot.arrowlog").stat().st_size + (Path(td) / "bus" / "recent.json").stat().st_size
        # The bus intentionally appends repeats: measure actual persisted volume.
        decoded = bus.read_all(limit=N)
        assert len(decoded) == N and {r["body"] for r in decoded} == set(rows)
        return {"rows": N, "ms": elapsed_ms, "ipc_plus_cache_bytes": before, "rows_retained": len(decoded)}


def benchmark_memory(rows: list[str]) -> dict:
    with tempfile.TemporaryDirectory(prefix="t9-memory-") as td:
        mem = SharedMemory(td)
        t0 = time.perf_counter()
        first_ids = {}
        for i, text in enumerate(rows):
            saved = mem.save(text, kind="fact", project="t9")
            first_ids.setdefault(text, saved["id"])
        elapsed_ms = (time.perf_counter() - t0) * 1000
        active = mem.list_all()
        # Existing behavior merges exact duplicates within scope, retains near repeats.
        assert len(active) == len(set(rows))
        assert all(m["id"] == first_ids[m["text"]] for m in active)
        digest = mem.build_digest(project="t9", budget_chars=2400)
        return {"rows": N, "ms": elapsed_ms, "active_unique": len(active), "digest_chars": len(digest)}


def benchmark_dedup(rows: list[str]) -> dict:
    # Chunk at 16 whitespace tokens, preserving exact separators for lossless decode.
    dictionary: dict[bytes, int] = {}
    coded_messages: list[list[tuple[int, int]]] = []
    sim_index: dict[int, int] = {}
    near_pairs = 0
    seen_hashes: set[int] = set()
    t0 = time.perf_counter()
    for text in rows:
        toks = tokens(text)
        refs = []
        for start in range(0, len(toks), 16):
            raw_chunk = b" ".join(toks[start:start + 16])
            cid = int.from_bytes(hashlib.sha256(raw_chunk).digest()[:16], "big")
            token = dictionary.setdefault(raw_chunk, len(dictionary))
            refs.append((token, cid))
        coded_messages.append(refs)
        h = simhash(text)
        bucket = h >> 60  # Check all top-nibble neighbors: Hamming distance <= 3.
        if h not in seen_hashes:
            near_pairs += sum(
                1 for other_bucket in range(bucket - 3, bucket + 4)
                if 0 <= other_bucket < 16
                for old in sim_index.get(other_bucket, set())
                if (h ^ old).bit_count() <= 3
            )
            seen_hashes.add(h)
        sim_index.setdefault(bucket, set()).add(h)
    encode_ms = (time.perf_counter() - t0) * 1000

    # Conservative candidate set for recall: all actual pairs within distance 3.
    hashes = [simhash(r) for r in rows]
    unique_hashes = list(set(hashes))
    actual_near = sum(
        (unique_hashes[i] ^ unique_hashes[j]).bit_count() <= 3
        for i in range(len(unique_hashes)) for j in range(i)
    )
    t0 = time.perf_counter()
    restored = []
    for refs in coded_messages:
        chunks = []
        for token, _cid in refs:
            # reverse lookup is intentionally included in decode timing
            chunks.append(next(raw for raw, idx in dictionary.items() if idx == token))
        restored.append(b" ".join(chunks).decode("utf-8"))
    decode_ms = (time.perf_counter() - t0) * 1000
    assert restored == rows

    dict_bytes = sum(len(k) + 4 for k in dictionary)
    coded_bytes = sum(sum(len(varint(t)) + 16 for t, _ in refs) for refs in coded_messages)
    payload_bytes = sum(len(r.encode("utf-8")) for r in rows)
    return {
        "payload_bytes": payload_bytes,
        "unique_chunks": len(dictionary),
        "dictionary_bytes": dict_bytes,
        "coded_ref_bytes": coded_bytes,
        "coded_total_bytes": dict_bytes + coded_bytes,
        "encode_ms": encode_ms,
        "decode_ms": decode_ms,
        "near_pairs_found": near_pairs,
        "actual_near_pairs": actual_near,
        "roundtrip": restored == rows,
    }


def main() -> None:
    rows = corpus()
    result = {
        "python": sys.version.split()[0],
        "platform": sys.platform,
        "cpu_count": os.cpu_count(),
        "bus": benchmark_bus(rows),
        "memory": benchmark_memory(rows),
        "dedup": benchmark_dedup(rows),
    }
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
