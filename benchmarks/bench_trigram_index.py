#!/usr/bin/env python3
"""Track07: reproducible Feather trigram + Bloom search vs full-scan baseline.

Corpora are read from this checkout's src/ and the real ArrowMessageBus history.
Scaled corpora are deterministic fan-out of those real texts (not new prose).
Every measured search result is checked against the exact scan result.

Usage: PYTHONPATH=. python benchmarks/bench_trigram_index.py [--scale 4] [--repeats 21]
"""
from __future__ import annotations

import argparse
import hashlib
import json
import math
import platform
import statistics
import sys
import time
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.feather as feather

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from src.orca_layerfs.bus import ArrowMessageBus  # noqa: E402

QUERIES = [
    "ArrowMessageBus",
    "def read_all",
    "zstd",
    "COMPACT_THRESHOLD_BYTES",
    "trigram",  # deliberately absent: zero-result query
]
K_HASHES = 4


def trigrams(text: str) -> set[int]:
    """UTF-8 byte trigrams packed big-endian into uint32 (exact, case-folded)."""
    data = text.casefold().encode("utf-8")
    return {int.from_bytes(data[i:i + 3], "big") for i in range(max(0, len(data) - 2))}


def query_positions(grams: set[int], nbits: int) -> np.ndarray:
    mask = nbits - 1
    return np.array(sorted({(int.from_bytes(hashlib.blake2b(t.to_bytes(4, "big"), digest_size=8).digest(), "little")
                             + h * 0x9E3779B97F4A7C15) & mask for t in grams for h in range(K_HASHES)}), dtype=np.int64)


# Build and query must use the same double-hashing. Keep one function to avoid drift.
def bloom_positions(text: str, nbits: int) -> set[int]:  # noqa: F811
    return set(query_positions(trigrams(text), nbits).tolist())


@dataclass
class Document:
    doc_id: int
    kind: str
    path: str
    text: str


def load_documents(scale: int) -> tuple[list[Document], dict]:
    docs: list[Document] = []
    sources = sorted((ROOT / "src").rglob("*.py"))
    for copy in range(scale):
        for source in sources:
            docs.append(Document(len(docs), "code", f"{source.relative_to(ROOT)}#{copy}", source.read_text()))
    bus = ArrowMessageBus()
    messages = bus.read_all(limit=100000)
    bus_source = [{"path": f"bus:{m['msg_id']}", "text": m["body"]} for m in messages]
    # The live bus is small. Scale actual message bodies to measure contention-sized history.
    for copy in range(max(1, scale * 150)):
        for m in bus_source:
            docs.append(Document(len(docs), "bus", f"{m['path']}#{copy}", m["text"]))
    return docs, {"source_files": len(sources), "live_bus_messages": len(messages), "scale": scale}


def build_index(docs: list[Document], path: Path) -> dict:
    t0 = time.perf_counter()
    n = len(docs)
    nbits = 1 << max(6, (4 * n - 1).bit_length())
    bits = np.zeros((n, nbits), dtype=np.uint8)
    postings: dict[int, list[int]] = {}
    for d in docs:
        grams = trigrams(d.text)
        for t in grams:
            postings.setdefault(t, []).append(d.doc_id)
        bits[d.doc_id, list(bloom_positions(d.text, nbits))] = 1
    bloom = np.packbits(bits, axis=1, bitorder="little").tobytes()
    grams = np.array(sorted(postings), dtype=np.uint32)
    offsets = np.zeros(len(grams) + 1, dtype=np.int64)
    offsets[1:] = np.cumsum([len(postings[int(t)]) for t in grams])
    doc_ids = np.array([i for t in grams for i in postings[int(t)]], dtype=np.int32)
    docs_table = pa.table({
        "doc_id": pa.array([d.doc_id for d in docs], type=pa.int32()),
        "kind": pa.array([d.kind for d in docs], type=pa.string()),
        "path": pa.array([d.path for d in docs], type=pa.string()),
        # Store text only for exact candidate verification; never scan this column for filtering.
        "text": pa.array([d.text for d in docs], type=pa.string()),
        "bloom": pa.array([bloom[i * (nbits // 8):(i + 1) * (nbits // 8)] for i in range(n)], type=pa.binary(nbits // 8)),
    })
    postings_table = pa.table({"trigram": grams, "posting_offsets": offsets[:-1], "posting_doc_ids": doc_ids})
    docs_path = path.with_name("track07-docs.feather")
    postings_path = path.with_name("track07-postings.feather")
    feather.write_feather(docs_table, str(docs_path), compression="zstd", chunksize=65536)
    feather.write_feather(postings_table, str(postings_path), compression="zstd", chunksize=65536)
    elapsed = (time.perf_counter() - t0) * 1000
    return {"rows": n, "unique_trigrams": len(grams), "postings": len(doc_ids),
            "bloom_bits_per_doc": nbits, "bloom_bytes": len(bloom),
            "feather_bytes": docs_path.stat().st_size + postings_path.stat().st_size,
            "build_ms": elapsed}


def scan(docs: list[Document], query: str, kind: str | None = None) -> list[int]:
    q = query.casefold()
    return [d.doc_id for d in docs if (kind is None or d.kind == kind) and q in d.text.casefold()]


class FeatherIndex:
    """Cold reader: every search includes Feather I/O, decompression and candidate verification."""

    def __init__(self, path: Path):
        t = feather.read_table(str(path.with_name("track07-docs.feather")), memory_map=True)
        p = feather.read_table(str(path.with_name("track07-postings.feather")), memory_map=True)
        self.ids = t["doc_id"].to_numpy(zero_copy_only=False)
        self.paths = t["path"].to_pylist()
        self.kinds = t["kind"].to_pylist()
        self.texts = t["text"].to_pylist()
        self.bloom = np.frombuffer(b"".join(t["bloom"].to_pylist()), dtype=np.uint8).reshape(len(self.ids), -1)
        self.grams = p["trigram"].to_numpy(zero_copy_only=False)
        self.offsets = p["posting_offsets"].to_numpy(zero_copy_only=False)
        self.postings = p["posting_doc_ids"].to_numpy(zero_copy_only=False)

    def search(self, query: str, kind: str | None = None) -> list[int]:
        grams = trigrams(query)
        if len(grams) < 3:
            raise ValueError("indexed search requires at least 3 distinct byte trigrams")
        qp = query_positions(grams, self.bloom.shape[1] * 8)
        byte_ids, bit_ids = qp // 8, qp % 8
        present = np.all((self.bloom[:, byte_ids] & (1 << bit_ids)) != 0, axis=1)
        candidates = np.flatnonzero(present)
        if len(candidates) == 0:
            return []
        # Intersect rarest posting list first; no full-text column pass.
        locations = np.searchsorted(self.grams, np.array(sorted(grams), dtype=np.uint32))
        if np.any(locations >= len(self.grams)) or np.any(self.grams[locations] != np.array(sorted(grams), dtype=np.uint32)):
            return []
        lists = [self.postings[self.offsets[loc]:self.offsets[loc + 1]] for loc in locations]
        matches = set(lists[min(range(len(lists)), key=lambda i: len(lists[i]))].tolist())
        for values in lists:
            matches.intersection_update(values.tolist())
        # Bloom + postings only prune; exact casefolded containment is the source of truth.
        return [int(self.ids[i]) for i in sorted(matches) if query.casefold() in self.texts[i].casefold()
                and (kind is None or kind == self.kinds[i])]


def timed(fn, repeats: int) -> dict:
    samples = []
    result = None
    for _ in range(repeats):
        t0 = time.perf_counter_ns()
        result = fn()
        samples.append((time.perf_counter_ns() - t0) / 1e6)
    ordered = sorted(samples)
    return {"p50_ms": statistics.median(samples), "p95_ms": ordered[min(len(ordered) - 1, math.ceil(.95 * len(ordered)) - 1)],
            "min_ms": min(samples), "max_ms": max(samples), "result": result}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--scale", type=int, default=4)
    ap.add_argument("--repeats", type=int, default=21)
    args = ap.parse_args()
    docs, provenance = load_documents(args.scale)
    index_path = ROOT / ".tmp" / "track07-index.feather"
    index_path.parent.mkdir(exist_ok=True)
    index_stats = build_index(docs, index_path)
    report = {"environment": {"python": platform.python_version(), "platform": platform.platform(),
                              "numpy": np.__version__, "pyarrow": pa.__version__},
              "provenance": provenance, "index": index_stats, "queries": []}
    print(json.dumps({k: v for k, v in report.items() if k != "queries"}, indent=2))
    for kind in ("code", "bus"):
        for query in QUERIES:
            expected = scan(docs, query, kind)
            baseline = timed(lambda: scan(docs, query, kind), args.repeats)
            indexed = timed(lambda: FeatherIndex(index_path).search(query, kind), args.repeats)
            assert indexed["result"] == expected, (kind, query, indexed["result"], expected)
            # Second pass checks incremental ListArray offsets / result stability.
            assert FeatherIndex(index_path).search(query, kind) == expected
            row = {"kind": kind, "query": query, "hits": len(expected), "scan": baseline, "index": indexed}
            report["queries"].append(row)
            print(f"{kind:4} {query!r:28} hits={len(expected):5} scan p50={baseline['p50_ms']:8.3f} p95={baseline['p95_ms']:8.3f} ms | "
                  f"index p50={indexed['p50_ms']:7.3f} p95={indexed['p95_ms']:7.3f} ms")
    report["all_index_p95_under_5ms"] = all(q["index"]["p95_ms"] < 5 for q in report["queries"])
    out = ROOT / ".tmp" / "track07-results.json"
    out.write_text(json.dumps(report, indent=2) + "\n")
    print(f"all index p95 < 5ms: {report['all_index_p95_under_5ms']}; raw results: {out}")


if __name__ == "__main__":
    main()
