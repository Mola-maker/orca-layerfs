"""Line-Level 3-Way Merge Engine, Commit Diff & Multi-Agent Conflict Radar.

Upgrades LayerFS-Arrow beyond file-level conflict detection:
- `three_way_merge_lines()`: clean non-overlapping hunk line-level 3-way merge
  for concurrent edits to the same UTF-8 text file, with crisp conflict markers
  when the same lines genuinely collide.
- `diff_commits()`: compares any two Arrow manifests with path + line diff stats.
- `analyze_conflict_radar()`: predicts branch-vs-main and branch-vs-branch
  collisions across an entire multi-agent squad BEFORE anyone publishes.
- `smart_publish()`: performs line-level auto-merge when both `main` and a
  feature branch touched disjoint lines of the same text file, packing the
  merged blob into LayerFS ZSTD packfiles and advancing `main` cleanly.
"""

from __future__ import annotations

import difflib
import hashlib
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any

import pyarrow as pa
import zstandard as zstd

from .arrow_store import (
    MANIFEST_SCHEMA,
    ArrowLayerFS,
    _atomic_write_arrow,
    _now_ms,
    _valid_branch,
    _valid_project,
)


def _line_change_spans(base: list[str], other: list[str]) -> list[tuple[int, int, list[str]]]:
    """Return non-equal edit hunks as (base_start, base_end, replacement_lines)."""
    sm = difflib.SequenceMatcher(None, base, other, autojunk=False)
    spans: list[tuple[int, int, list[str]]] = []
    for tag, i1, i2, j1, j2 in sm.get_opcodes():
        if tag != "equal":
            spans.append((i1, i2, other[j1:j2]))
    return spans


def three_way_merge_lines(
    base_text: str,
    main_text: str,
    feat_text: str,
    main_label: str = "main",
    feat_label: str = "branch",
) -> dict[str, Any]:
    """Perform a deterministic line-level 3-way merge.

    Returns:
      {
        "ok": bool,                  # True if zero overlapping line conflicts
        "merged": str,               # Merged text (with conflict markers if ok=False)
        "auto_merged_hunks": int,    # Number of non-overlapping hunks merged
        "conflicts": [               # Overlapping line ranges, if any
          {"base_start": int, "base_end": int, "main_lines": int, "feat_lines": int}
        ],
      }
    """
    if main_text == feat_text:
        return {"ok": True, "merged": main_text, "auto_merged_hunks": 0, "conflicts": []}
    if main_text == base_text:
        return {"ok": True, "merged": feat_text, "auto_merged_hunks": 1, "conflicts": []}
    if feat_text == base_text:
        return {"ok": True, "merged": main_text, "auto_merged_hunks": 1, "conflicts": []}

    base_lines = base_text.splitlines(keepends=True)
    main_lines = main_text.splitlines(keepends=True)
    feat_lines = feat_text.splitlines(keepends=True)

    m_spans = _line_change_spans(base_lines, main_lines)
    f_spans = _line_change_spans(base_lines, feat_lines)

    out: list[str] = []
    conflicts: list[dict[str, int]] = []
    auto_hunks = 0

    pos = 0
    mi = 0
    fi = 0

    def _overlaps(a1: int, a2: int, b1: int, b2: int) -> bool:
        if a1 == a2 and b1 == b2:
            return a1 == b1
        if a1 == a2:
            return b1 <= a1 <= b2
        if b1 == b2:
            return a1 <= b1 <= a2
        return a1 < b2 and b1 < a2

    while mi < len(m_spans) or fi < len(f_spans):
        ms = m_spans[mi] if mi < len(m_spans) else None
        fs = f_spans[fi] if fi < len(f_spans) else None

        if ms is not None and (fs is None or (ms[1] <= fs[0] and not _overlaps(ms[0], ms[1], fs[0], fs[1]))):
            if ms[0] > pos:
                out.extend(base_lines[pos : ms[0]])
            out.extend(ms[2])
            pos = ms[1]
            mi += 1
            auto_hunks += 1
            continue

        if fs is not None and (ms is None or (fs[1] <= ms[0] and not _overlaps(ms[0], ms[1], fs[0], fs[1]))):
            if fs[0] > pos:
                out.extend(base_lines[pos : fs[0]])
            out.extend(fs[2])
            pos = fs[1]
            fi += 1
            auto_hunks += 1
            continue

        # Overlapping region: expand cluster to include all transitively overlapping spans
        assert ms is not None and fs is not None
        c_start = min(ms[0], fs[0])
        c_end = max(ms[1], fs[1])
        m_group = [ms]
        f_group = [fs]
        mi += 1
        fi += 1
        changed = True
        while changed:
            changed = False
            while mi < len(m_spans) and _overlaps(c_start, c_end, m_spans[mi][0], m_spans[mi][1]):
                c_end = max(c_end, m_spans[mi][1])
                m_group.append(m_spans[mi])
                mi += 1
                changed = True
            while fi < len(f_spans) and _overlaps(c_start, c_end, f_spans[fi][0], f_spans[fi][1]):
                c_end = max(c_end, f_spans[fi][1])
                f_group.append(f_spans[fi])
                fi += 1
                changed = True

        if c_start > pos:
            out.extend(base_lines[pos:c_start])

        # Reconstruct each side's view over [c_start, c_end]
        def _apply_group(group: list[tuple[int, int, list[str]]]) -> list[str]:
            side: list[str] = []
            cur = c_start
            for s1, s2, repl in group:
                if s1 > cur:
                    side.extend(base_lines[cur:s1])
                side.extend(repl)
                cur = s2
            if c_end > cur:
                side.extend(base_lines[cur:c_end])
            return side

        m_chunk = _apply_group(m_group)
        f_chunk = _apply_group(f_group)
        if m_chunk == f_chunk:
            out.extend(m_chunk)
            auto_hunks += 1
        else:
            conflicts.append({
                "base_start": c_start + 1,
                "base_end": max(c_start + 1, c_end),
                "main_lines": len(m_chunk),
                "feat_lines": len(f_chunk),
            })
            out.append(f"<<<<<<< {main_label}\n")
            out.extend(m_chunk)
            if m_chunk and not m_chunk[-1].endswith("\n"):
                out.append("\n")
            out.append("=======\n")
            out.extend(f_chunk)
            if f_chunk and not f_chunk[-1].endswith("\n"):
                out.append("\n")
            out.append(f">>>>>>> {feat_label}\n")
        pos = c_end

    if pos < len(base_lines):
        out.extend(base_lines[pos:])

    return {
        "ok": len(conflicts) == 0,
        "merged": "".join(out),
        "auto_merged_hunks": auto_hunks,
        "conflicts": conflicts,
    }


def _try_decode_utf8(raw: bytes) -> str | None:
    if b"\x00" in raw[:4096]:
        return None
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        return None


class MergeEngine:
    """Line-level 3-way merge, commit diff, and multi-agent conflict radar over ArrowLayerFS."""

    def __init__(self, store: ArrowLayerFS) -> None:
        self.store = store

    def _read_blob_bytes(
        self,
        sha: bytes,
        blob_idx: dict[bytes, tuple[int, int, int, int]],
        dctx: zstd.ZstdDecompressor,
        dict_dctx: zstd.ZstdDecompressor | None,
        pack_handles: dict[int, Any],
    ) -> bytes:
        return self.store._decode_blob_raw(sha, blob_idx, dctx, dict_dctx, pack_handles)

    def diff_commits(self, commit_a: str, commit_b: str, include_patch: bool = False, max_files: int = 40) -> dict[str, Any]:
        """Compare two LayerFS commit manifests with file and line-level stats."""
        t0 = time.perf_counter()
        with self.store._lock(exclusive=False):
            map_a = self.store._manifest_to_map(self.store._read_manifest_table(commit_a))
            map_b = self.store._manifest_to_map(self.store._read_manifest_table(commit_b))
            _, blob_idx = self.store._read_blob_index()

            added = sorted(p for p in map_b if p not in map_a)
            deleted = sorted(p for p in map_a if p not in map_b)
            modified = sorted(p for p in map_b if p in map_a and map_b[p][0] != map_a[p][0])

            dctx = zstd.ZstdDecompressor()
            zd = self.store._load_zdict()
            dict_dctx = zstd.ZstdDecompressor(dict_data=zd) if zd is not None else None
            pack_handles: dict[int, Any] = {}
            file_diffs: list[dict[str, Any]] = []
            lines_added = 0
            lines_deleted = 0
            try:
                for p in modified[:max_files]:
                    raw_a = self._read_blob_bytes(map_a[p][0], blob_idx, dctx, dict_dctx, pack_handles)
                    raw_b = self._read_blob_bytes(map_b[p][0], blob_idx, dctx, dict_dctx, pack_handles)
                    txt_a = _try_decode_utf8(raw_a)
                    txt_b = _try_decode_utf8(raw_b)
                    if txt_a is None or txt_b is None:
                        file_diffs.append({"path": p, "binary": True, "size_a": len(raw_a), "size_b": len(raw_b)})
                        continue
                    udiff = list(difflib.unified_diff(
                        txt_a.splitlines(), txt_b.splitlines(),
                        fromfile=f"a/{p}", tofile=f"b/{p}", lineterm="", n=2,
                    ))
                    la = sum(1 for ln in udiff if ln.startswith("+") and not ln.startswith("+++"))
                    ld = sum(1 for ln in udiff if ln.startswith("-") and not ln.startswith("---"))
                    lines_added += la
                    lines_deleted += ld
                    entry: dict[str, Any] = {"path": p, "binary": False, "added": la, "deleted": ld}
                    if include_patch:
                        entry["patch"] = "\n".join(udiff[:80])
                    file_diffs.append(entry)
            finally:
                for fh in pack_handles.values():
                    try:
                        fh.close()
                    except Exception:
                        pass

        return {
            "ok": True,
            "commit_a": commit_a,
            "commit_b": commit_b,
            "added": added,
            "modified": modified,
            "deleted": deleted,
            "lines_added": lines_added,
            "lines_deleted": lines_deleted,
            "file_diffs": file_diffs,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        }

    def analyze_conflict_radar(self, project: str) -> dict[str, Any]:
        """Predict branch-vs-main and cross-branch file/line conflicts across all branches."""
        t0 = time.perf_counter()
        project = _valid_project(project)
        with self.store._lock(exclusive=False):
            refs = self.store._read_refs()
            proj = refs["projects"].get(project)
            if not proj:
                raise KeyError(f"project not found: {project}")

            branches_meta = proj["branches"]
            main_id = branches_meta["main"]["head"]
            main_map = self.store._manifest_to_map(self.store._read_manifest_table(main_id))
            _, blob_idx = self.store._read_blob_index()

            dctx = zstd.ZstdDecompressor()
            zd = self.store._load_zdict()
            dict_dctx = zstd.ZstdDecompressor(dict_data=zd) if zd is not None else None
            pack_handles: dict[int, Any] = {}

            branch_reports: list[dict[str, Any]] = []
            touched_by_file: dict[str, list[str]] = {}

            try:
                for bname, binfo in sorted(branches_meta.items()):
                    if bname == "main":
                        continue
                    base_id = binfo["base_commit"]
                    feat_id = binfo["head"]
                    base_map = self.store._manifest_to_map(self.store._read_manifest_table(base_id))
                    feat_map = self.store._manifest_to_map(self.store._read_manifest_table(feat_id))

                    all_paths = sorted(set(base_map) | set(main_map) | set(feat_map))
                    branch_touched: list[str] = []
                    auto_mergeable: list[str] = []
                    conflicting: list[dict[str, Any]] = []

                    for p in all_paths:
                        b_sha = base_map[p][0] if p in base_map else None
                        m_sha = main_map[p][0] if p in main_map else None
                        f_sha = feat_map[p][0] if p in feat_map else None

                        if f_sha != b_sha:
                            branch_touched.append(p)
                            touched_by_file.setdefault(p, []).append(bname)

                        if f_sha == m_sha or f_sha == b_sha or m_sha == b_sha:
                            continue

                        # Both main and feature branch diverged on p
                        if b_sha is not None and m_sha is not None and f_sha is not None:
                            b_txt = _try_decode_utf8(self._read_blob_bytes(b_sha, blob_idx, dctx, dict_dctx, pack_handles))
                            m_txt = _try_decode_utf8(self._read_blob_bytes(m_sha, blob_idx, dctx, dict_dctx, pack_handles))
                            f_txt = _try_decode_utf8(self._read_blob_bytes(f_sha, blob_idx, dctx, dict_dctx, pack_handles))
                            if b_txt is not None and m_txt is not None and f_txt is not None:
                                mres = three_way_merge_lines(b_txt, m_txt, f_txt, main_label="main", feat_label=bname)
                                if mres["ok"]:
                                    auto_mergeable.append(p)
                                    continue
                                conflicting.append({"path": p, "reason": "line_overlap", "hunks": mres["conflicts"]})
                                continue
                        conflicting.append({"path": p, "reason": "add_delete_or_binary"})

                    status = "conflict" if conflicting else ("auto_mergeable" if auto_mergeable else "clean")
                    branch_reports.append({
                        "branch": bname,
                        "head": feat_id,
                        "base_commit": base_id,
                        "status": status,
                        "touched_files": len(branch_touched),
                        "auto_mergeable": auto_mergeable,
                        "conflicts": conflicting,
                    })
            finally:
                for fh in pack_handles.values():
                    try:
                        fh.close()
                    except Exception:
                        pass

        cross_overlaps = [
            {"path": p, "branches": sorted(set(bs))}
            for p, bs in sorted(touched_by_file.items())
            if len(set(bs)) > 1
        ]

        return {
            "ok": True,
            "project": project,
            "main_head": main_id,
            "branches": branch_reports,
            "cross_branch_overlaps": cross_overlaps,
            "summary": {
                "total_branches": len(branch_reports),
                "clean": sum(1 for b in branch_reports if b["status"] == "clean"),
                "auto_mergeable": sum(1 for b in branch_reports if b["status"] == "auto_mergeable"),
                "conflicting": sum(1 for b in branch_reports if b["status"] == "conflict"),
                "cross_overlap_files": len(cross_overlaps),
            },
            "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        }

    def smart_publish(
        self,
        project: str,
        branch: str,
        force: bool = False,
        sync_source: bool = True,
        author: str = "user",
    ) -> dict[str, Any]:
        """Publish branch onto main with automatic line-level 3-way merge for disjoint edits."""
        t0 = time.perf_counter()
        project = _valid_project(project)
        branch = _valid_branch(branch)
        if branch == "main":
            raise ValueError("cannot publish main onto itself")

        self.store.checkpoint(project, branch, message=f"pre-smart-publish checkpoint ({branch})", author=author)

        with self.store._lock(exclusive=True):
            refs = self.store._read_refs()
            proj = refs["projects"].get(project)
            if not proj or branch not in proj["branches"]:
                raise KeyError(f"branch not found: {project}/{branch}")

            main_b = proj["branches"]["main"]
            feat_b = proj["branches"][branch]
            base_id = feat_b["base_commit"]
            main_id = main_b["head"]
            feat_id = feat_b["head"]

            if feat_id == main_id:
                return {"ok": True, "unchanged": True, "commit": main_id, "auto_merged": []}

            base_map = self.store._manifest_to_map(self.store._read_manifest_table(base_id))
            main_map = self.store._manifest_to_map(self.store._read_manifest_table(main_id))
            feat_map = self.store._manifest_to_map(self.store._read_manifest_table(feat_id))
            blob_tbl, blob_idx = self.store._read_blob_index()

            dctx = zstd.ZstdDecompressor()
            zd = self.store._load_zdict()
            dict_dctx = zstd.ZstdDecompressor(dict_data=zd) if zd is not None else None
            pack_handles: dict[int, Any] = {}

            all_paths = sorted(set(base_map) | set(main_map) | set(feat_map))
            conflicts: list[str] = []
            conflict_details: list[dict[str, Any]] = []
            auto_merged: list[str] = []
            merged_entries: dict[str, tuple[bytes, int, int, int, int]] = {}
            new_merged_blobs: list[tuple[bytes, bytes, bytes | None]] = []

            try:
                for p in all_paths:
                    b_sha = base_map[p][0] if p in base_map else None
                    m_sha = main_map[p][0] if p in main_map else None
                    f_sha = feat_map[p][0] if p in feat_map else None

                    if f_sha == m_sha:
                        if p in feat_map:
                            merged_entries[p] = feat_map[p]
                    elif f_sha == b_sha:
                        if p in main_map:
                            merged_entries[p] = main_map[p]
                    elif m_sha == b_sha:
                        if p in feat_map:
                            merged_entries[p] = feat_map[p]
                    else:
                        # Both changed differently -> try line-level 3-way merge on UTF-8 text files
                        merged_ok = False
                        if b_sha is not None and m_sha is not None and f_sha is not None:
                            b_txt = _try_decode_utf8(self._read_blob_bytes(b_sha, blob_idx, dctx, dict_dctx, pack_handles))
                            m_txt = _try_decode_utf8(self._read_blob_bytes(m_sha, blob_idx, dctx, dict_dctx, pack_handles))
                            f_txt = _try_decode_utf8(self._read_blob_bytes(f_sha, blob_idx, dctx, dict_dctx, pack_handles))
                            if b_txt is not None and m_txt is not None and f_txt is not None:
                                mres = three_way_merge_lines(b_txt, m_txt, f_txt, main_label="main", feat_label=branch)
                                if mres["ok"]:
                                    merged_bytes = mres["merged"].encode("utf-8")
                                    m_digest = hashlib.sha256(merged_bytes).digest()
                                    if m_digest not in blob_idx:
                                        new_merged_blobs.append((m_digest, merged_bytes, m_sha))
                                    now_ns = time.time_ns()
                                    mode = feat_map[p][3] if p in feat_map else main_map[p][3]
                                    merged_entries[p] = (m_digest, len(merged_bytes), now_ns, mode, 0)
                                    auto_merged.append(p)
                                    merged_ok = True
                                else:
                                    conflict_details.append({"path": p, "hunks": mres["conflicts"]})
                        if not merged_ok:
                            if not force:
                                conflicts.append(p)
                            elif p in feat_map:
                                merged_entries[p] = feat_map[p]
            finally:
                for fh in pack_handles.values():
                    try:
                        fh.close()
                    except Exception:
                        pass

            if conflicts:
                return {
                    "ok": False,
                    "error": "conflict",
                    "conflicts": conflicts,
                    "conflict_details": conflict_details,
                    "auto_merged": auto_merged,
                    "message": (
                        f"{len(conflicts)} file(s) have overlapping line conflicts between main and {branch}; "
                        "pass --force to overwrite"
                    ),
                }

            new_raw = 0
            new_comp = 0
            if new_merged_blobs:
                with tempfile.TemporaryDirectory(prefix="orca-merge-blobs-") as tdir:
                    staged_tuples: list[tuple[bytes, str, bytes | None]] = []
                    for i, (dig, raw, base_sha) in enumerate(new_merged_blobs):
                        tp = Path(tdir) / f"blob_{i}.bin"
                        tp.write_bytes(raw)
                        staged_tuples.append((dig, str(tp), base_sha))
                    new_raw, new_comp = self.store._append_blobs(blob_tbl, blob_idx, staged_tuples)

            new_commit = uuid.uuid4().hex[:12]
            m_paths = sorted(merged_entries.keys())
            merged_tbl = pa.Table.from_pydict(
                {
                    "path": m_paths,
                    "sha256": [merged_entries[p][0] for p in m_paths],
                    "size": [merged_entries[p][1] for p in m_paths],
                    "mtime_ns": [merged_entries[p][2] for p in m_paths],
                    "mode": [merged_entries[p][3] for p in m_paths],
                    "inode": [merged_entries[p][4] for p in m_paths],
                },
                schema=MANIFEST_SCHEMA,
            )
            _atomic_write_arrow(self.store.manifests_dir / f"{new_commit}.arrow", merged_tbl, compression="zstd")

            added = sum(1 for p in merged_entries if p not in main_map)
            deleted = sum(1 for p in main_map if p not in merged_entries)
            modified = sum(1 for p in merged_entries if p in main_map and merged_entries[p][0] != main_map[p][0])

            elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            self.store._append_commit_row({
                "commit_id": new_commit,
                "parent_id": main_id,
                "project": project,
                "branch": "main",
                "author": author,
                "message": f"smart-publish {branch} ({feat_id})" + (f" [merged {len(auto_merged)}]" if auto_merged else ""),
                "created_at_ms": _now_ms(),
                "file_count": len(m_paths),
                "logical_bytes": sum(merged_entries[p][1] for p in m_paths),
                "added": added,
                "modified": modified,
                "deleted": deleted,
                "new_blob_bytes": new_raw,
                "compressed_bytes": new_comp,
                "elapsed_ms": elapsed_ms,
            })

            main_b["head"] = new_commit
            feat_b["base_commit"] = new_commit
            feat_b["head"] = new_commit
            self.store._write_refs(refs)
            self.store._refresh_summary_cache()

        if sync_source:
            self.store.materialize(project, "main", commit_id=new_commit)

        return {
            "ok": True,
            "project": project,
            "branch": branch,
            "commit": new_commit,
            "added": added,
            "modified": modified,
            "deleted": deleted,
            "auto_merged": auto_merged,
            "synced_source": sync_source,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        }
