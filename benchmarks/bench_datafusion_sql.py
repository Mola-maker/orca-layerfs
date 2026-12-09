#!/usr/bin/env python3
"""Track06: real DataFusion 55 SQL over LayerFS Arrow manifests/commits/bus.

Uses ArrowLayerFS.init_project/checkpoint and ArrowMessageBus.post/compact to
produce the on-disk data. No hand-written replacement schemas: MANIFEST_SCHEMA,
COMMIT_SCHEMA, _bus_schema and the bus's length-prefixed IPC framing are reused.
Every SQL result is checked against an independent PyArrow kernel computation.

Example:
    PYTHONPATH=src python3 benchmarks/bench_datafusion_sql.py --output /tmp/t6.json
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import resource
import statistics
import struct
import sys
import tempfile
import time
from pathlib import Path

import datafusion as df
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.feather as feather
import pyarrow.ipc as ipc
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from orca_layerfs.arrow_store import ArrowLayerFS  # noqa: E402
from orca_layerfs.bus import ArrowMessageBus, _bus_schema  # noqa: E402


def read_hot_frames(path: Path) -> pa.Table:
    """Decode hot.arrowlog exactly as ArrowMessageBus._compact_unlocked does."""
    if not path.exists():
        return pa.Table.from_pydict({f.name: [] for f in _bus_schema()}, schema=_bus_schema())
    data = path.read_bytes()
    pos = 0
    tables = []
    while pos + 4 <= len(data):
        (frame_len,) = struct.unpack_from("<I", data, pos)
        pos += 4
        if pos + frame_len > len(data):
            raise ValueError("truncated hot IPC frame")
        buf = pa.py_buffer(memoryview(data)[pos : pos + frame_len])
        pos += frame_len
        with ipc.open_stream(buf) as reader:
            tables.append(reader.read_all())
    if not tables:
        return pa.Table.from_pydict({f.name: [] for f in _bus_schema()}, schema=_bus_schema())
    return pa.concat_tables(tables)


def make_data(root: Path, n_files: int, n_commits: int, n_messages: int) -> dict:
    """Exercise real LayerFS APIs; return production tables and generation time."""
    t0 = time.perf_counter()
    source = root / "source"
    source.mkdir()
    agents = [f"agent-{i:02d}" for i in range(10)]
    for i in range(n_files):
        directory = source / ("src" if i % 3 else "tests") / f"mod_{i // 100:03d}"
        directory.mkdir(parents=True, exist_ok=True)
        suffix = (".py", ".ts", ".md")[i % 3]
        text = f"# file {i} DataFusion Arrow checkpoint\n" + ("payload = 'vector sql'\n" * (8 + i % 24))
        (directory / f"file_{i:05d}{suffix}").write_text(text)

    store = ArrowLayerFS(root / "store")
    store.init_project("orca-layerfs", source, author="t6")
    for version in range(1, n_commits):
        for j in range(10):
            i = (version * 37 + j * 101) % n_files
            directory = source / ("src" if i % 3 else "tests") / f"mod_{i // 100:03d}"
            suffix = (".py", ".ts", ".md")[i % 3]
            p = directory / f"file_{i:05d}{suffix}"
            p.write_text(p.read_text() + f"# checkpoint {version} agent {agents[version % 10]}\n")
        added = source / "src" / f"added_{version:03d}.py"
        added.write_text(f"# DataFusion generated change {version}\nx = {version}\n")
        store.checkpoint("orca-layerfs", "main", f"checkpoint {version}", agents[version % 10])

    refs = json.loads(store.refs_path.read_text())
    commits = pq.read_table(store.commits_path)
    manifests = []
    for row in commits.to_pylist():
        table = feather.read_table(store.manifests_dir / f"{row['commit_id']}.arrow", memory_map=True)
        manifests.append(table.append_column("commit_id", pa.array([row["commit_id"]] * table.num_rows)))
    manifests = pa.concat_tables(manifests)

    bus = ArrowMessageBus(root / "store")
    bodies = [
        "DataFusion predicate pushdown reduced manifest scan latency",
        "Arrow IPC bus checkpoint handoff ready for downstream wave",
        "ZSTD dictionary benchmark completed on ARM64 mobile",
        "trigram index search misses require full column scan fallback",
    ]
    for i in range(n_messages):
        cid = commits["commit_id"][i % commits.num_rows].as_py()
        bus.post(
            sender=agents[i % 10],
            sender_agent="pi",
            recipient="all" if i % 4 else agents[(i + 1) % 10],
            body=f"{bodies[i % len(bodies)]}; event={i}",
            kind="handoff" if i % 11 == 0 else "chat",
            team_id="t-2e46",
            project="orca-layerfs",
            branch="t-2e46-pi-06",
            commit_id=cid,
        )
    bus.compact()
    # Keep genuine post-compaction frames as well as the Parquet archive.
    for i in range(100):
        bus.post("pi", "all", f"hot DataFusion IPC frame {i}", team_id="t-2e46", project="orca-layerfs")
    archive = pq.read_table(bus.parquet_path)
    hot = read_hot_frames(bus.hot_ipc)
    assert archive.num_rows + hot.num_rows == n_messages + 100
    return {
        "manifests": manifests,
        "commits": commits,
        "archive": archive,
        "hot": hot,
        "head": refs["projects"]["orca-layerfs"]["branches"]["main"]["head"],
        "generation_s": time.perf_counter() - t0,
        "manifest_files": commits.num_rows,
        "archive_path": str(bus.parquet_path),
        "commits_path": str(store.commits_path),
    }


def normalized(batches) -> list:
    rows = pa.Table.from_batches(batches).to_pylist()
    return sorted(rows, key=lambda r: json.dumps(r, sort_keys=True, default=str))


def timing(fn, rounds: int, warmup: int = 2) -> dict:
    for _ in range(warmup):
        fn()
    samples = []
    for _ in range(rounds):
        start = time.perf_counter_ns()
        result = fn()
        samples.append((time.perf_counter_ns() - start) / 1e6)
    ordered = sorted(samples)
    return {
        "median_ms": round(statistics.median(samples), 4),
        "p95_ms": round(ordered[min(len(ordered) - 1, int(0.95 * len(ordered)))], 4),
        "min_ms": round(min(samples), 4),
        "rounds": rounds,
        "samples_ms": [round(x, 4) for x in samples],
    }


def arrow_manifest_total(t: pa.Table) -> list:
    return [{"files": t.num_rows, "logical_bytes": int(pc.sum(t["size"]).as_py() or 0)}]


def arrow_manifest_filter(t: pa.Table) -> list:
    mask = pc.and_(pc.starts_with(t["path"], "src/"), pc.greater(t["size"], 800))
    return [{"files": pc.sum(pc.cast(mask, pa.int64())).as_py(),
             "logical_bytes": pc.sum(pc.filter(t["size"], mask)).as_py()}]


def arrow_bus_total(t: pa.Table) -> list:
    return [{"messages": t.num_rows, "body_bytes": int(pc.sum(pc.utf8_length(t["body"])).as_py() or 0)}]


def arrow_bus_filter(t: pa.Table) -> list:
    # Keep this independent of DataFusion SQL but equivalent to the SQL predicate.
    mask = pc.fill_null(pc.starts_with(t["body"], "DataFusion"), False)
    return [{"messages": pc.sum(pc.cast(mask, pa.int64())).as_py()}]


def arrow_commits_total(t: pa.Table) -> list:
    return [{"commits": t.num_rows, "added": int(pc.sum(t["added"]).as_py() or 0),
             "compressed_bytes": int(pc.sum(t["compressed_bytes"]).as_py() or 0)}]


def arrow_commits_filter(t: pa.Table) -> list:
    t = t.filter(pc.greater(t["added"], 0))
    return [{"commits": t.num_rows, "added": int(pc.sum(t["added"]).as_py() or 0)}]


def run_queries(data: dict, rounds: int) -> tuple[list[dict], list[str]]:
    ctx = df.SessionContext(df.SessionConfig().with_target_partitions(2).with_batch_size(4096))
    for name in ("manifests", "commits", "archive", "hot"):
        table = data[name]
        if name in ("commits", "archive"):
            ctx.register_parquet(name, str(data["archive_path"] if name == "archive" else data["commits_path"]))
        else:
            ctx.register_record_batches(name, [table.to_batches(max_chunksize=4096)])

    queries = [
        {
            "name": "manifest_total", "dataset": "manifests",
            "full": "SELECT count(*) AS files, sum(size) AS logical_bytes FROM manifests",
            "selective": "SELECT count(*) AS files, sum(size) AS logical_bytes FROM manifests WHERE path LIKE 'src/%' AND size > 800",
            "arrow_full": lambda: arrow_manifest_total(data["manifests"]),
            "arrow_selective": lambda: arrow_manifest_filter(data["manifests"]),
        },
        {
            "name": "bus_total", "dataset": "archive + hot",
            "full": "SELECT count(*) AS messages, sum(length(body)) AS body_bytes FROM (SELECT * FROM archive UNION ALL SELECT * FROM hot)",
            "selective": "SELECT count(*) AS messages FROM (SELECT * FROM archive UNION ALL SELECT * FROM hot) WHERE body LIKE 'DataFusion%'",
            "arrow_full": lambda: arrow_bus_total(pa.concat_tables([data["archive"], data["hot"]])),
            "arrow_selective": lambda: arrow_bus_filter(pa.concat_tables([data["archive"], data["hot"]])),
        },
        {
            "name": "commits_total", "dataset": "commits.parquet",
            "full": "SELECT count(*) AS commits, sum(added) AS added, sum(compressed_bytes) AS compressed_bytes FROM commits",
            "selective": "SELECT count(*) AS commits, sum(added) AS added FROM commits WHERE elapsed_ms > 0 AND added > 0",
            "arrow_full": lambda: arrow_commits_total(data["commits"]),
            "arrow_selective": lambda: arrow_commits_filter(data["commits"]),
        },
        {
            "name": "manifest_commit_join", "dataset": "manifests + commits",
            "full": "SELECT c.branch, count(*) AS file_versions, sum(m.size) AS logical_bytes FROM manifests m JOIN commits c ON m.commit_id = c.commit_id GROUP BY c.branch ORDER BY c.branch",
            "selective": "SELECT c.branch, count(*) AS changed_versions, sum(m.size) AS changed_bytes FROM manifests m JOIN commits c ON m.commit_id = c.commit_id WHERE c.added > 0 GROUP BY c.branch ORDER BY c.branch",
            # The join reference is evaluated with PyArrow's indexed join.
            "arrow_full": lambda: arrow_join(data, False),
            "arrow_selective": lambda: arrow_join(data, True),
        },
        {
            "name": "bus_groupby", "dataset": "archive + hot",
            "full": "SELECT kind, count(*) AS n FROM (SELECT * FROM archive UNION ALL SELECT * FROM hot) GROUP BY kind ORDER BY kind",
            "selective": "SELECT kind, count(*) AS n FROM (SELECT * FROM archive UNION ALL SELECT * FROM hot) WHERE recipient = 'all' GROUP BY kind ORDER BY kind",
            "arrow_full": lambda: arrow_groupby(data, False),
            "arrow_selective": lambda: arrow_groupby(data, True),
        },
    ]
    results = []
    plans = []
    for q in queries:
        full = normalized(ctx.sql(q["full"]).collect())
        selective = normalized(ctx.sql(q["selective"]).collect())
        assert full == normalized(pa.Table.from_pylist(q["arrow_full"]())), f"full mismatch: {q['name']}"
        assert selective == normalized(pa.Table.from_pylist(q["arrow_selective"]())), f"selective mismatch: {q['name']}"
        physical = ctx.sql("EXPLAIN " + q["selective"]).collect()
        plan = "\n".join(pa.Table.from_batches(physical)["plan"].to_pylist())
        plans.append(f"### {q['name']}\n\n```\n{plan}\n```\n")
        results.append({
            "name": q["name"], "dataset": q["dataset"],
            "full_rows": len(full), "selective_rows": len(selective),
            "full_preview": full[:3], "selective_preview": selective[:3],
            "full_sql": q["full"], "selective_sql": q["selective"],
            "full": timing(lambda: ctx.sql(q["full"]).collect(), rounds),
            "selective": timing(lambda: ctx.sql(q["selective"]).collect(), rounds),
            "arrow_full": timing(q["arrow_full"], rounds),
            "arrow_selective": timing(q["arrow_selective"], rounds),
            "predicate_pushdown": "PredicatePushDown" in plan or "Filters" in plan,
            "projection_pushdown": "ProjectionPushDown" in plan,
        })
    return results, plans


def arrow_join(data: dict, selective: bool) -> list:
    m, c = data["manifests"], data["commits"]
    if selective:
        c = c.filter(pc.greater(c["added"], 0))
    branches = dict(zip(c["commit_id"].to_pylist(), c["branch"].to_pylist()))
    sums: dict[str, list[int]] = {}
    for row in m.to_pylist():
        branch = branches.get(row["commit_id"])
        if branch is not None:
            acc = sums.setdefault(branch, [0, 0])
            acc[0] += 1
            acc[1] += row["size"]
    return [{"branch": k, "file_versions": v[0], "logical_bytes": v[1]} for k, v in sorted(sums.items())]


def arrow_groupby(data: dict, selective: bool) -> list:
    t = pa.concat_tables([data["archive"], data["hot"]])
    if selective:
        t = t.filter(pc.equal(t["recipient"], "all"))
    grouped: dict[str, int] = {}
    for kind in t["kind"].to_pylist():
        grouped[kind] = grouped.get(kind, 0) + 1
    return [{"kind": k, "n": v} for k, v in sorted(grouped.items())]


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--files", type=int, default=4000)
    p.add_argument("--commits", type=int, default=16)
    p.add_argument("--messages", type=int, default=4000)
    p.add_argument("--rounds", type=int, default=9)
    p.add_argument("--output", type=Path)
    args = p.parse_args()
    assert min(args.files, args.commits, args.messages, args.rounds) > 0
    with tempfile.TemporaryDirectory(prefix="orca-t6-datafusion-") as tmp:
        data = make_data(Path(tmp), args.files, args.commits, args.messages)
        print("Benchmark data generated through production LayerFS APIs", file=sys.stderr)
        results, plans = run_queries(data, args.rounds)
    report = {
        "datafusion": df.__version__, "pyarrow": pa.__version__, "python": platform.python_version(),
        "platform": platform.platform(), "machine": platform.machine(), "logical_cpus": os.cpu_count(),
        "target_partitions": 2, "batch_size": 4096,
        "dataset": {
            "manifest_files": data["manifest_files"], "manifest_versions": data["manifests"].num_rows,
            "commits": data["commits"].num_rows, "bus_archive": data["archive"].num_rows,
            "bus_hot_frames": data["hot"].num_rows,
            "generation_s": round(data["generation_s"], 3),
            "peak_rss_mib": round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, 2),
        },
        "results": results,
    }
    text = json.dumps(report, indent=2)
    if args.output:
        args.output.write_text(text + "\n")
    print(text)
    print("\n".join(plans))


if __name__ == "__main__":
    main()
