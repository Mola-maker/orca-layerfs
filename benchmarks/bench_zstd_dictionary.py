#!/usr/bin/env python3
"""Reproducible trained-ZSTD + Arrow DictionaryArray benchmark.

Corpus: src/orca_layerfs/*.py.  A deterministic mutation of orchestrator.py is
held out from dictionary training, so compression results are not only a
measurement of the training data itself.

Run: python benchmarks/bench_zstd_dictionary.py [--output results.json]
"""
from __future__ import annotations

import argparse
import gc
import hashlib
import json
from pathlib import Path
import statistics
import time

import pyarrow as pa
import pyarrow.ipc as ipc
import zstandard as zstd

ROOT = Path(__file__).resolve().parents[1]


def timed(fn, repeats=7):
    """Return median seconds and the last result (warm up once)."""
    fn()
    samples = []
    for _ in range(repeats):
        gc.collect()
        start = time.perf_counter()
        result = fn()
        samples.append(time.perf_counter() - start)
    return statistics.median(samples), result


def ipc_bytes(table):
    sink = pa.BufferOutputStream()
    with ipc.new_stream(sink, table.schema) as writer:
        writer.write_table(table)
    return sink.getvalue().to_pybytes()


def compress(data, level, dictionary=None):
    options = {"level": level, "write_content_size": True,
               "write_dict_id": dictionary is not None, "threads": 0}
    if dictionary is not None:
        options["dict_data"] = zstd.ZstdCompressionDict(dictionary.as_bytes())
    return zstd.ZstdCompressor(**options).compress(data)


def decompress(data, dictionary=None):
    options = {}
    if dictionary is not None:
        options["dict_data"] = zstd.ZstdCompressionDict(dictionary.as_bytes())
    return zstd.ZstdDecompressor(**options).decompress(data, max_output_size=len(data) * 1000 + 1024)


def table_stats(table):
    data = ipc_bytes(table)
    restored = ipc.open_stream(data).read_all()
    assert restored.equals(table), "Arrow IPC round trip changed values"
    return data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--repeats", type=int, default=7)
    args = parser.parse_args()

    paths = sorted((ROOT / "src" / "orca_layerfs").glob("*.py"))
    corpus = [p.read_bytes() for p in paths]
    train_lines = sorted(set(line for blob in corpus for line in blob.splitlines(keepends=True)))
    # Held-out variant: retained source structure with new local identifiers,
    # deliberately not included in train_dictionary's samples.
    original = (ROOT / "src" / "orca_layerfs" / "orchestrator.py").read_text()
    heldout = original.replace("Orchestrator", "Coordinator42").replace("orchestrator", "coordinator42")
    heldout = heldout.replace("await self._", "await self._unseen_")
    holdout_bytes = heldout.encode()

    dictionaries = {}
    for size in (8192, 32768):
        started = time.perf_counter()
        dictionary = zstd.train_dictionary(size, train_lines, k=256, d=8,
                                           split_point=0, dict_id=0xD1C7A11)
        elapsed = time.perf_counter() - started
        dictionaries[size] = dictionary
        print(f"trained {size} B dictionary from {len(train_lines)} unique lines in {elapsed:.3f}s")

    report = {
        "environment": {
            "platform": "aarch64 Linux/proot",
            "python_zstandard": zstd.__version__,
            "python_pyarrow": pa.__version__,
            "dictionary_samples": len(train_lines),
            "training_files": [str(p.relative_to(ROOT)) for p in paths],
            "training_corpus_bytes": sum(map(len, corpus)),
            "heldout_sha256": hashlib.sha256(holdout_bytes).hexdigest(),
        },
        "dictionary_compression": [],
        "arrow": {},
    }

    datasets = {"train_corpus": b"".join(corpus), "heldout_orchestrator": holdout_bytes}
    for name, data in datasets.items():
        for level in (1, 3, 6, 9):
            plain_time, plain = timed(lambda: compress(data, level), args.repeats)
            plain_decode, restored = timed(lambda: decompress(plain), args.repeats)
            assert restored == data
            row = {"dataset": name, "dictionary_bytes": 0, "level": level,
                   "input_bytes": len(data), "payload_bytes": len(plain),
                   "ratio": len(data) / len(plain), "compress_ms": plain_time * 1000,
                   "decompress_ms": plain_decode * 1000}
            report["dictionary_compression"].append(row)
            for size, dictionary in dictionaries.items():
                dict_time, packed = timed(lambda: compress(data, level, dictionary), args.repeats)
                dict_decode, restored = timed(lambda: decompress(packed, dictionary), args.repeats)
                assert restored == data
                report["dictionary_compression"].append({
                    **row, "dictionary_bytes": size, "payload_bytes": len(packed),
                    "ratio": len(data) / len(packed), "compress_ms": dict_time * 1000,
                    "decompress_ms": dict_decode * 1000,
                })

    # Arrow's DictionaryArray maps repeated source lines to integer indices.
    # Dictionary entries are actual full lines, not tokens: decoding preserves
    # exact bytes (including final-newline presence) and duplicates are free.
    all_lines = []
    for blob in corpus:
        for line in blob.splitlines(keepends=True):
            # Decode with surrogatepass only to keep arbitrary source bytes
            # representable; UTF-8 input is unchanged.
            all_lines.append(line.decode("utf-8", errors="surrogateescape"))
    heldout_lines = holdout_bytes.decode("utf-8", errors="surrogateescape").splitlines(keepends=True)
    unique_lines = list(dict.fromkeys(all_lines))
    line_ids = {line: index for index, line in enumerate(unique_lines)}
    dictionary = pa.array(unique_lines, type=pa.string())
    indices = pa.array([line_ids[line] for line in all_lines], type=pa.int32())
    dict_array = pa.DictionaryArray.from_arrays(indices, dictionary)
    plain_array = pa.array(all_lines, type=pa.string())
    # Separate held-out table exercises dictionary lookup on unseen lines too.
    unseen_unique = list(dict.fromkeys(heldout_lines))
    unseen_ids = {line: index for index, line in enumerate(unseen_unique)}
    unseen_dictionary = pa.array(unseen_unique, type=pa.string())
    unseen_indices = pa.array([unseen_ids[line] for line in heldout_lines], type=pa.int32())
    unseen = pa.DictionaryArray.from_arrays(unseen_indices, unseen_dictionary)

    for name, array in (("train_corpus", dict_array), ("heldout_orchestrator", unseen)):
        if name == "train_corpus":
            string_table = pa.table({"source_line": plain_array})
        else:
            string_table = pa.table({"source_line": pa.array(heldout_lines)})
        dict_table = pa.table({"source_line": array})
        string_ipc = table_stats(string_table)
        dict_ipc = table_stats(dict_table)
        assert dict_table.to_pylist() == string_table.to_pylist()
        report["arrow"][name] = {}
        for level in (1, 3, 6):
            for storage_name, raw in (("string", string_ipc), ("dictionary", dict_ipc)):
                enc_time, packed = timed(lambda: compress(raw, level), args.repeats)
                dec_time, restored = timed(lambda: decompress(packed), args.repeats)
                assert restored == raw
                report["arrow"][name].setdefault(str(level), []).append({
                    "array": storage_name, "ipc_bytes": len(raw), "zstd_bytes": len(packed),
                    "ratio": len(raw) / len(packed), "compress_ms": enc_time * 1000,
                    "decompress_ms": dec_time * 1000,
                })
        print(name, {level: [(r['array'], r['ipc_bytes'], r['zstd_bytes'])
                              for r in rows]
                     for level, rows in report["arrow"][name].items()})

    for row in report["dictionary_compression"]:
        print(f"{row['dataset']:22} level={row['level']} dict={row['dictionary_bytes']:5} "
              f"{row['input_bytes']:6} -> {row['payload_bytes']:6} B "
              f"ratio={row['ratio']:.2f}x enc={row['compress_ms']:.2f}ms "
              f"dec={row['decompress_ms']:.2f}ms")

    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(json.dumps(report, indent=2) + "\n")
        print(f"wrote {args.output}")


if __name__ == "__main__":
    main()
