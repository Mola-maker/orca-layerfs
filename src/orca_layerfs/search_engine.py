"""Apache DataFusion 55 Vectorized SQL & Arrow Columnar Trigram/Bloom Search Engine.

Synthesized from StepFun-5 Track 06 (DataFusion 55 SQL Pushdown) & Track 07
(Arrow Feather Trigram + Bloom Inverted Index) for mobile ARM64 / Android proot.

Capabilities:
1. `DataFusionEngine`: Zero-copy Rust-vectorized SQL queries directly over
   LayerFS Parquet commit ledgers, mmap Arrow Feather manifests, sharded Arrow
   IPC message-bus streams, and telemetry archives.
2. `ArrowTrigramIndex`: Compact mmap Arrow Feather columnar trigram postings
   index (`pa.list_(pa.int32())`) + 64-bit document Bloom signatures for
   sub-5ms full-text search across worktree code & Arrow Bus history.
"""

from __future__ import annotations

import hashlib
import os
import re
import struct
import time
import uuid
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.feather as feather
import pyarrow.ipc as ipc
import pyarrow.parquet as pq

try:
    import datafusion as df  # type: ignore

    HAS_DATAFUSION = True
except Exception:
    df = None
    HAS_DATAFUSION = False


SKIP_DIRS = {".git", ".hg", ".svn", "node_modules", "__pycache__", ".venv", "venv", ".tmp", ".cache", "target"}
TEXT_EXTS = {
    ".py", ".owl", ".md", ".txt", ".json", ".toml", ".yaml", ".yml", ".sh",
    ".js", ".ts", ".tsx", ".jsx", ".rs", ".go", ".c", ".h", ".cpp", ".sql", ".html", ".css",
}


def _atomic_write_feather(path: Path, table: pa.Table) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:6]}.tmp")
    feather.write_feather(table, str(tmp), compression="zstd")
    os.replace(tmp, path)


def _extract_trigrams_and_bloom(text: str) -> tuple[set[int], int]:
    """Extract UTF-8 byte trigrams (packed uint32) and a 64-bit Bloom signature."""
    raw = text.casefold().encode("utf-8", errors="ignore")
    n = len(raw)
    if n < 3:
        return set(), 0
    grams: set[int] = set()
    bloom = 0
    # Cap scanned bytes per doc to 256 KiB to stay mobile-RAM friendly
    limit = min(n - 2, 262144)
    for i in range(limit):
        g = (raw[i] << 16) | (raw[i + 1] << 8) | raw[i + 2]
        if g not in grams:
            grams.add(g)
            # Fast splitmix-style 2-bit hash into 64-bit Bloom mask
            h1 = ((g * 0x9E3779B1) ^ (g >> 11)) & 63
            h2 = ((g * 0x85EBCA77) ^ (g >> 7)) & 63
            bloom |= (1 << h1) | (1 << h2)
    return grams, bloom


def _query_bloom(grams: set[int]) -> int:
    mask = 0
    for g in grams:
        h1 = ((g * 0x9E3779B1) ^ (g >> 11)) & 63
        h2 = ((g * 0x85EBCA77) ^ (g >> 7)) & 63
        mask |= (1 << h1) | (1 << h2)
    return mask


class ArrowTrigramIndex:
    """Columnar Arrow Feather Trigram Postings + 64-bit Bloom Inverted Index."""

    def __init__(self, index_dir: Path) -> None:
        self.index_dir = Path(index_dir)
        self.docs_path = self.index_dir / "trigram_docs.arrow"
        self.postings_path = self.index_dir / "trigram_postings.arrow"
        self._docs_cache: pa.Table | None = None
        self._postings_cache: pa.Table | None = None
        self._gram_to_row: dict[int, int] | None = None
        self._cache_mtime: float = 0.0

    def build(
        self,
        roots: list[tuple[str, Path]] | None = None,
        bus_messages: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Build columnar Arrow Feather trigram + Bloom index over workspaces and bus."""
        t0 = time.perf_counter()
        doc_ids: list[int] = []
        doc_kinds: list[str] = []
        doc_paths: list[str] = []
        doc_blooms: list[int] = []
        doc_texts: list[str] = []
        postings: dict[int, list[int]] = {}

        def _add_doc(kind: str, path_label: str, text: str) -> None:
            did = len(doc_ids)
            grams, bloom = _extract_trigrams_and_bloom(text)
            doc_ids.append(did)
            doc_kinds.append(kind)
            doc_paths.append(path_label)
            doc_blooms.append(bloom)
            doc_texts.append(text[:65536])
            for g in grams:
                postings.setdefault(g, []).append(did)

        for label, root in (roots or []):
            if not root.is_dir():
                continue
            stack = [root]
            while stack:
                cur = stack.pop()
                try:
                    with os.scandir(cur) as it:
                        for e in it:
                            if e.is_dir(follow_symlinks=False):
                                if e.name not in SKIP_DIRS:
                                    stack.append(Path(e.path))
                            elif e.is_file(follow_symlinks=False):
                                p = Path(e.path)
                                if p.suffix.lower() not in TEXT_EXTS:
                                    continue
                                try:
                                    if e.stat(follow_symlinks=False).st_size > 512 * 1024:
                                        continue
                                    txt = p.read_text(encoding="utf-8", errors="ignore")
                                except OSError:
                                    continue
                                rel = str(p.relative_to(root))
                                _add_doc("code", f"{label}:{rel}" if label else rel, txt)
                except OSError:
                    continue

        for m in (bus_messages or []):
            body = str(m.get("body") or "")
            if not body:
                continue
            label = f"bus:{m.get('sender', '?')}->{m.get('recipient', 'all')}@{m.get('msg_id', '')}"
            _add_doc("bus", label, body)

        docs_tbl = pa.table(
            {
                "doc_id": pa.array(doc_ids, type=pa.int32()),
                "kind": pa.array(doc_kinds, type=pa.string()),
                "path": pa.array(doc_paths, type=pa.string()),
                "bloom64": pa.array(doc_blooms, type=pa.uint64()),
                "text": pa.array(doc_texts, type=pa.large_string()),
            }
        )
        sorted_grams = sorted(postings.keys())
        postings_tbl = pa.table(
            {
                "trigram": pa.array(sorted_grams, type=pa.uint32()),
                "doc_ids": pa.array([postings[g] for g in sorted_grams], type=pa.list_(pa.int32())),
            }
        )
        _atomic_write_feather(self.docs_path, docs_tbl)
        _atomic_write_feather(self.postings_path, postings_tbl)
        self._docs_cache = docs_tbl
        self._postings_cache = postings_tbl
        self._gram_to_row = {g: i for i, g in enumerate(sorted_grams)}
        self._cache_mtime = self.postings_path.stat().st_mtime

        return {
            "ok": True,
            "docs": len(doc_ids),
            "unique_trigrams": len(sorted_grams),
            "docs_bytes": self.docs_path.stat().st_size,
            "postings_bytes": self.postings_path.stat().st_size,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        }

    def _ensure_loaded(self) -> bool:
        if not self.docs_path.exists() or not self.postings_path.exists():
            return False
        mt = self.postings_path.stat().st_mtime
        if self._docs_cache is None or mt != self._cache_mtime:
            self._docs_cache = feather.read_table(str(self.docs_path), memory_map=True)
            self._postings_cache = feather.read_table(str(self.postings_path), memory_map=True)
            grams = self._postings_cache["trigram"].to_pylist()
            self._gram_to_row = {g: i for i, g in enumerate(grams)}
            self._cache_mtime = mt
        return True

    def search(self, query: str, kind: str = "", limit: int = 20) -> dict[str, Any]:
        """Sub-5ms trigram + 64-bit Bloom candidate pruning with exact line verification."""
        t0 = time.perf_counter()
        if not query.strip():
            return {"ok": True, "query": query, "hits": [], "candidates": 0, "elapsed_ms": 0.0}
        if not self._ensure_loaded():
            return {"ok": False, "error": "trigram index not built yet", "hits": []}

        assert self._docs_cache is not None and self._postings_cache is not None and self._gram_to_row is not None
        q_low = query.casefold()
        q_grams, _ = _extract_trigrams_and_bloom(q_low)
        q_bloom = _query_bloom(q_grams)

        n_docs = self._docs_cache.num_rows
        if not q_grams:
            candidates = list(range(n_docs))
        else:
            posting_lists: list[list[int]] = []
            doc_ids_col = self._postings_cache["doc_ids"]
            for g in q_grams:
                row_idx = self._gram_to_row.get(g)
                if row_idx is None:
                    return {
                        "ok": True,
                        "query": query,
                        "hits": [],
                        "candidates": 0,
                        "total_docs": n_docs,
                        "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 3),
                    }
                posting_lists.append(doc_ids_col[row_idx].as_py())
            # Intersect shortest posting lists first for minimal work
            posting_lists.sort(key=len)
            cand_set = set(posting_lists[0])
            for pl in posting_lists[1:]:
                cand_set.intersection_update(pl)
                if not cand_set:
                    break
            candidates = sorted(cand_set)

        bloom_col = self._docs_cache["bloom64"]
        kind_col = self._docs_cache["kind"]
        path_col = self._docs_cache["path"]
        text_col = self._docs_cache["text"]

        hits: list[dict[str, Any]] = []
        for did in candidates:
            if q_bloom and (bloom_col[did].as_py() & q_bloom) != q_bloom:
                continue
            dk = kind_col[did].as_py()
            if kind and dk != kind:
                continue
            txt = text_col[did].as_py()
            pos = txt.casefold().find(q_low)
            if pos < 0:
                continue
            line_no = txt.count("\n", 0, pos) + 1
            ls = txt.rfind("\n", 0, pos) + 1
            le = txt.find("\n", pos)
            snippet = txt[ls : (le if le >= 0 else len(txt))].strip()[:140]
            hits.append({
                "doc_id": did,
                "kind": dk,
                "path": path_col[did].as_py(),
                "line": line_no,
                "snippet": snippet,
            })
            if len(hits) >= limit:
                break

        return {
            "ok": True,
            "query": query,
            "hits": hits,
            "candidates": len(candidates),
            "total_docs": n_docs,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 3),
        }


class DataFusionEngine:
    """Apache DataFusion 55 vectorized SQL query engine over LayerFS Arrow & Parquet tables."""

    def __init__(self, store_home: Path) -> None:
        self.home = Path(store_home)

    def _read_ipc_frames(self, path: Path) -> list[pa.Table]:
        from .bus import BUS_MSG_MAGIC, _bus_schema

        if not path.exists() or path.stat().st_size == 0:
            return []
        data = path.read_bytes()
        pos = 0
        out: list[pa.Table] = []
        while pos + 4 <= len(data):
            (flen,) = struct.unpack_from("<I", data, pos)
            pos += 4
            if pos + flen > len(data):
                break
            try:
                buf = pa.py_buffer(memoryview(data)[pos : pos + flen])
                if bytes(buf[: len(BUS_MSG_MAGIC)]) == BUS_MSG_MAGIC:
                    msg = ipc.read_message(buf[len(BUS_MSG_MAGIC) :])
                    out.append(pa.Table.from_batches([ipc.read_record_batch(msg, _bus_schema())]))
                else:
                    with ipc.open_stream(buf) as reader:
                        out.append(reader.read_all())
            except Exception:
                pass
            pos += flen
        return out

    def create_context(self) -> Any:
        """Register live LayerFS tables (`commits`, `blobs`, `bus`, `telemetry`, `docs`) in DataFusion."""
        if not HAS_DATAFUSION:
            raise RuntimeError("Apache DataFusion is not installed")
        ctx = df.SessionContext()

        commits_pq = self.home / "commits/commits.parquet"
        commit_log = self.home / "commits/ledger.arrowlog"
        commit_tables: list[pa.Table] = []
        if commits_pq.exists():
            commit_tables.append(pq.read_table(str(commits_pq)))
        if commit_log.exists():
            from .arrow_store import ArrowLayerFS

            commit_tables.append(ArrowLayerFS(self.home)._read_commit_log())
        if commit_tables:
            ctx.register_record_batches("commits", [pa.concat_tables(commit_tables).to_batches()])

        blobs_arrow = self.home / "index/blobs.arrow"
        if blobs_arrow.exists():
            ctx.register_record_batches("blobs", [feather.read_table(str(blobs_arrow), memory_map=True).to_batches()])

        # Register unified Arrow Message Bus (Parquet archive + legacy hot + sharded WALs)
        bus_tables: list[pa.Table] = []
        bus_pq = self.home / "bus/messages.parquet"
        if bus_pq.exists():
            try:
                bus_tables.append(pq.read_table(str(bus_pq)))
            except Exception:
                pass
        bus_tables.extend(self._read_ipc_frames(self.home / "bus/hot.arrowlog"))
        shards_dir = self.home / "bus/shards"
        if shards_dir.is_dir():
            for sp in sorted(shards_dir.glob("*.arrowlog")):
                bus_tables.extend(self._read_ipc_frames(sp))
            for sp in sorted(shards_dir.glob("*.sealed")):
                bus_tables.extend(self._read_ipc_frames(sp))
        if bus_tables:
            unified_bus = pa.concat_tables(bus_tables, promote_options="default")
            ctx.register_record_batches("bus", [unified_bus.to_batches()])

        # Register telemetry (Parquet + segmented WALs)
        tele_tables: list[pa.Table] = []
        tele_pq = self.home / "telemetry/sessions.parquet"
        if tele_pq.exists():
            try:
                tele_tables.append(pq.read_table(str(tele_pq)))
            except Exception:
                pass
        tele_tables.extend(self._read_ipc_frames(self.home / "telemetry/hot.arrowlog"))
        wal_dir = self.home / "telemetry/wal"
        if wal_dir.is_dir():
            for wp in sorted(wal_dir.glob("*.arrowlog")):
                tele_tables.extend(self._read_ipc_frames(wp))
        if tele_tables:
            unified_tele = pa.concat_tables(tele_tables, promote_options="default")
            ctx.register_record_batches("telemetry", [unified_tele.to_batches()])

        docs_arrow = self.home / "index/trigram_docs.arrow"
        if docs_arrow.exists():
            ctx.register_record_batches("docs", [feather.read_table(str(docs_arrow), memory_map=True).to_batches()])

        # Register latest manifest table as `manifest` if available
        manifests_dir = self.home / "manifests"
        if manifests_dir.is_dir():
            mfiles = sorted(manifests_dir.glob("*.arrow"), key=lambda p: p.stat().st_mtime, reverse=True)
            if mfiles:
                mtbl = feather.read_table(str(mfiles[0]), memory_map=True)
                ctx.register_record_batches("manifest", [mtbl.to_batches()])

        return ctx

    def query(self, sql: str, limit: int = 100) -> dict[str, Any]:
        """Execute a read-only vectorized Apache DataFusion 55 SQL query and return JSON-safe rows."""
        t0 = time.perf_counter()
        if not HAS_DATAFUSION:
            return {"ok": False, "error": "datafusion not installed"}
        clean_sql = re.sub(r"/\*.*?\*/|--[^\n]*", " ", sql or "", flags=re.S).strip()
        first_kw = clean_sql.split(None, 1)[0].upper() if clean_sql else ""
        if first_kw not in ("SELECT", "WITH", "EXPLAIN", "SHOW", "DESCRIBE") or ";" in clean_sql.rstrip(";"):
            return {"ok": False, "error": "read_only_sql_enforced: only single SELECT/WITH/EXPLAIN/SHOW queries allowed"}
        if re.search(r"\b(COPY|INSERT|UPDATE|DELETE|DROP|CREATE|ALTER|TRUNCATE|ATTACH|DETACH)\b", clean_sql, re.I):
            return {"ok": False, "error": "read_only_sql_enforced: write/DDL statements are forbidden"}
        ctx = self.create_context()
        batches = ctx.sql(sql).collect()
        if not batches:
            return {
                "ok": True,
                "engine": f"datafusion-{df.__version__}",
                "rows": [],
                "count": 0,
                "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            }
        tbl = pa.Table.from_batches(batches)
        rows = tbl.slice(0, limit).to_pylist()
        # Convert bytes fields (e.g. sha256) to hex for clean JSON output
        clean_rows: list[dict[str, Any]] = []
        for r in rows:
            clean_rows.append({
                k: (v.hex()[:16] if isinstance(v, (bytes, bytearray)) else v)
                for k, v in r.items()
            })
        return {
            "ok": True,
            "engine": f"datafusion-{df.__version__}",
            "columns": tbl.column_names,
            "total_rows": tbl.num_rows,
            "count": len(clean_rows),
            "rows": clean_rows,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        }
