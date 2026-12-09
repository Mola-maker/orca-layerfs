"""Store Maintenance, Integrity Audit & Physical Packfile GC for LayerFS-Arrow.

Provides crash-safe storage hygiene for mobile/proot deployments:
- `health_check()`: verifies refs, Arrow manifests, blob index offsets/bounds,
  delta base chains, ZSTD dictionary availability, and commit WAL torn tails.
- `plan_gc()` / `run_gc()`: computes transitive reachability (including
  `ORCADLT1` delta base blobs!), compacts reachable blobs into a fresh packfile,
  atomically swaps `blobs.arrow`, then removes old packfiles and orphan manifests.
- `delete_branch()`: safely removes a non-main branch ref and workspace.
"""

from __future__ import annotations

import os
import shutil
import time
from pathlib import Path
from typing import Any

import pyarrow as pa
import zstandard as zstd

from .arrow_store import (
    BLOB_INDEX_SCHEMA,
    DELTA_MAGIC,
    DICT_MAGIC,
    ArrowLayerFS,
    _atomic_write_arrow,
    _valid_branch,
    _valid_project,
)


class StoreMaintainer:
    """Integrity checker, safe branch deleter, and physical packfile garbage collector."""

    def __init__(self, store: ArrowLayerFS) -> None:
        self.store = store

    def _collect_delta_deps(
        self,
        initial_shas: set[bytes],
        blob_idx: dict[bytes, tuple[int, int, int, int]],
    ) -> tuple[set[bytes], list[str]]:
        """Walk ORCADLT1 delta headers to ensure every referenced base_sha stays reachable."""
        reachable: set[bytes] = set(initial_shas)
        queue: list[bytes] = list(initial_shas)
        issues: list[str] = []
        pack_handles: dict[int, Any] = {}
        try:
            while queue:
                sha = queue.pop()
                loc = blob_idx.get(sha)
                if loc is None:
                    issues.append(f"missing_blob:{sha.hex()[:12]}")
                    continue
                pack_id, offset, comp_len, _ = loc
                pfile = self.store._pack_path(pack_id)
                if not pfile.exists():
                    issues.append(f"missing_pack:pack-{pack_id:04d}.zst")
                    continue
                fh = pack_handles.get(pack_id)
                if fh is None:
                    fh = open(pfile, "rb")
                    pack_handles[pack_id] = fh
                fh.seek(0, os.SEEK_END)
                psize = fh.tell()
                if offset < 0 or offset + comp_len > psize:
                    issues.append(f"out_of_bounds_blob:{sha.hex()[:12]}@{pack_id}:{offset}+{comp_len}>{psize}")
                    continue
                fh.seek(offset)
                hdr = fh.read(min(40, comp_len))
                if hdr.startswith(DELTA_MAGIC) and len(hdr) >= 40:
                    base_sha = hdr[8:40]
                    if base_sha not in reachable:
                        reachable.add(base_sha)
                        queue.append(base_sha)
        finally:
            for fh in pack_handles.values():
                try:
                    fh.close()
                except Exception:
                    pass
        return reachable, issues

    def health_check(self) -> dict[str, Any]:
        """Audit refs, manifests, blob packfile bounds, delta chains, zdict, and commit WAL."""
        t0 = time.perf_counter()
        issues: list[str] = []
        with self.store._lock(exclusive=False):
            try:
                refs = self.store._read_refs()
            except Exception as exc:
                return {"ok": False, "issues": [f"refs_corrupt:{exc}"], "elapsed_ms": 0.0}

            projects = refs.get("projects") or {}
            blob_tbl, blob_idx = self.store._read_blob_index()

            checked_commits: set[str] = set()
            referenced_shas: set[bytes] = set()
            branch_count = 0

            for pname, pinfo in projects.items():
                branches = pinfo.get("branches") or {}
                for bname, binfo in branches.items():
                    branch_count += 1
                    for role_key in ("head", "base_commit"):
                        cid = str(binfo.get(role_key) or "")
                        if not cid or cid in checked_commits:
                            continue
                        checked_commits.add(cid)
                        mpath = self.store.manifests_dir / f"{cid}.arrow"
                        if not mpath.exists():
                            issues.append(f"missing_manifest:{pname}/{bname}:{role_key}={cid}")
                            continue
                        try:
                            tbl = self.store._read_manifest_table(cid)
                            for sha in tbl["sha256"].to_pylist():
                                referenced_shas.add(sha)
                        except Exception as exc:
                            issues.append(f"corrupt_manifest:{cid}:{exc}")

            _, dep_issues = self._collect_delta_deps(referenced_shas, blob_idx)
            issues.extend(dep_issues)

            # Check if any indexed blob uses DICT_MAGIC while code.zdict is missing
            uses_dict = False
            pack_handles: dict[int, Any] = {}
            try:
                for sha, (pack_id, offset, comp_len, _) in blob_idx.items():
                    pfile = self.store._pack_path(pack_id)
                    if not pfile.exists():
                        continue
                    fh = pack_handles.get(pack_id)
                    if fh is None:
                        fh = open(pfile, "rb")
                        pack_handles[pack_id] = fh
                    fh.seek(offset)
                    if fh.read(min(8, comp_len)).startswith(DICT_MAGIC):
                        uses_dict = True
                        break
            finally:
                for fh in pack_handles.values():
                    try:
                        fh.close()
                    except Exception:
                        pass
            if uses_dict and not self.store.zdict_path.exists():
                issues.append("missing_zdict:blobs/code.zdict")

            # Check commit WAL torn tail
            torn_tail_bytes = 0
            if self.store.commit_log_path.exists():
                raw = self.store.commit_log_path.read_bytes()
                _, valid_bytes = self.store._decode_commit_log(raw)
                torn_tail_bytes = max(0, len(raw) - valid_bytes)
                if torn_tail_bytes > 0:
                    issues.append(f"commit_wal_torn_tail:{torn_tail_bytes}B")

            pack_files = sorted(self.store.blobs_dir.glob("pack-*.zst"))

        return {
            "ok": len(issues) == 0,
            "projects": len(projects),
            "branches": branch_count,
            "manifests_checked": len(checked_commits),
            "blobs_indexed": blob_tbl.num_rows,
            "referenced_blobs": len(referenced_shas),
            "pack_files": len(pack_files),
            "torn_tail_bytes": torn_tail_bytes,
            "issues": issues,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        }

    def _compute_plan_locked(self, keep_history: bool = True) -> dict[str, Any]:
        refs = self.store._read_refs()
        projects = refs.get("projects") or {}
        blob_tbl, blob_idx = self.store._read_blob_index()

        reachable_commits: set[str] = set()
        live_branches: set[tuple[str, str]] = set()
        for pname, pinfo in projects.items():
            for bname, binfo in (pinfo.get("branches") or {}).items():
                live_branches.add((pname, bname))
                if binfo.get("head"):
                    reachable_commits.add(str(binfo["head"]))
                if binfo.get("base_commit"):
                    reachable_commits.add(str(binfo["base_commit"]))

        if keep_history:
            # Keep every commit belonging to any currently live project/branch
            for row in self.store.history(limit=100_000):
                if (row.get("project"), row.get("branch")) in live_branches:
                    cid = str(row.get("commit_id") or "")
                    if cid:
                        reachable_commits.add(cid)

        manifest_files = sorted(self.store.manifests_dir.glob("*.arrow"))
        orphan_manifests: list[str] = []
        direct_shas: set[bytes] = set()

        for mf in manifest_files:
            cid = mf.stem
            if cid in reachable_commits:
                try:
                    tbl = self.store._read_manifest_table(cid)
                    for sha in tbl["sha256"].to_pylist():
                        direct_shas.add(sha)
                except Exception:
                    pass
            else:
                orphan_manifests.append(cid)

        reachable_shas, dep_issues = self._collect_delta_deps(direct_shas, blob_idx)
        orphan_shas = [sha for sha in blob_idx if sha not in reachable_shas]
        reclaimable_blob_bytes = sum(blob_idx[sha][2] for sha in orphan_shas)
        orphan_manifest_bytes = sum(
            (self.store.manifests_dir / f"{cid}.arrow").stat().st_size
            for cid in orphan_manifests
            if (self.store.manifests_dir / f"{cid}.arrow").exists()
        )
        total_pack_bytes = sum(p.stat().st_size for p in self.store.blobs_dir.glob("pack-*.zst"))

        return {
            "ok": len(dep_issues) == 0,
            "keep_history": keep_history,
            "reachable_commits": len(reachable_commits),
            "orphan_manifests": orphan_manifests,
            "reachable_blobs": len(reachable_shas),
            "orphan_blobs": len(orphan_shas),
            "reclaimable_bytes": reclaimable_blob_bytes + orphan_manifest_bytes,
            "reclaimable_blob_bytes": reclaimable_blob_bytes,
            "orphan_manifest_bytes": orphan_manifest_bytes,
            "total_pack_bytes": total_pack_bytes,
            "issues": dep_issues,
            "_reachable_shas": reachable_shas,
            "_blob_idx": blob_idx,
        }

    def plan_gc(self, keep_history: bool = True) -> dict[str, Any]:
        """Dry-run GC plan showing orphan manifests, orphan blobs, and reclaimable bytes."""
        with self.store._lock(exclusive=False):
            plan = self._compute_plan_locked(keep_history=keep_history)
        return {k: v for k, v in plan.items() if not k.startswith("_")}

    def run_gc(self, dry_run: bool = False, keep_history: bool = True) -> dict[str, Any]:
        """Crash-safe physical packfile compaction and orphan manifest/blob GC."""
        t0 = time.perf_counter()
        if dry_run:
            res = self.plan_gc(keep_history=keep_history)
            res["dry_run"] = True
            res["reclaimed_bytes"] = 0
            res["elapsed_ms"] = round((time.perf_counter() - t0) * 1000.0, 2)
            return res

        with self.store._lock(exclusive=True):
            plan = self._compute_plan_locked(keep_history=keep_history)
            if not plan["ok"]:
                out = {k: v for k, v in plan.items() if not k.startswith("_")}
                out["dry_run"] = False
                out["reclaimed_bytes"] = 0
                out["error"] = "aborted_due_to_integrity_issues"
                out["elapsed_ms"] = round((time.perf_counter() - t0) * 1000.0, 2)
                return out

            reachable_shas: set[bytes] = plan["_reachable_shas"]
            blob_idx: dict[bytes, tuple[int, int, int, int]] = plan["_blob_idx"]
            orphan_manifests: list[str] = plan["orphan_manifests"]
            old_packs = sorted(self.store.blobs_dir.glob("pack-*.zst"))
            before_pack_bytes = sum(p.stat().st_size for p in old_packs)

            if plan["orphan_blobs"] == 0 and not orphan_manifests:
                out = {k: v for k, v in plan.items() if not k.startswith("_")}
                out["dry_run"] = False
                out["reclaimed_bytes"] = 0
                out["elapsed_ms"] = round((time.perf_counter() - t0) * 1000.0, 2)
                return out

            reclaimed_manifest_bytes = 0
            for cid in orphan_manifests:
                mf = self.store.manifests_dir / f"{cid}.arrow"
                try:
                    if mf.exists():
                        reclaimed_manifest_bytes += mf.stat().st_size
                        mf.unlink()
                except OSError:
                    pass

            new_pack_bytes = before_pack_bytes
            if plan["orphan_blobs"] > 0:
                # Choose a fresh pack_id higher than any existing pack so crash before swap is lossless
                max_pid = -1
                for p in old_packs:
                    try:
                        max_pid = max(max_pid, int(p.stem.split("-")[1]))
                    except Exception:
                        pass
                next_pid = max_pid + 1
                new_pack_path = self.store._pack_path(next_pid)

                new_shas: list[bytes] = []
                new_packs: list[int] = []
                new_offsets: list[int] = []
                new_clens: list[int] = []
                new_rlens: list[int] = []

                pack_handles: dict[int, Any] = {}
                cur_offset = 0
                try:
                    with open(new_pack_path, "wb") as out_f:
                        # Group reads by old pack_id & offset for sequential I/O
                        ordered = sorted(
                            (blob_idx[sha][0], blob_idx[sha][1], blob_idx[sha][2], blob_idx[sha][3], sha)
                            for sha in reachable_shas
                            if sha in blob_idx
                        )
                        for old_pid, old_off, comp_len, raw_len, sha in ordered:
                            fh = pack_handles.get(old_pid)
                            if fh is None:
                                fh = open(self.store._pack_path(old_pid), "rb")
                                pack_handles[old_pid] = fh
                            fh.seek(old_off)
                            chunk = fh.read(comp_len)
                            out_f.write(chunk)
                            new_shas.append(sha)
                            new_packs.append(next_pid)
                            new_offsets.append(cur_offset)
                            new_clens.append(len(chunk))
                            new_rlens.append(raw_len)
                            cur_offset += len(chunk)
                finally:
                    for fh in pack_handles.values():
                        try:
                            fh.close()
                        except Exception:
                            pass

                new_tbl = pa.Table.from_pydict(
                    {
                        "sha256": new_shas,
                        "pack_id": new_packs,
                        "offset": new_offsets,
                        "comp_len": new_clens,
                        "raw_len": new_rlens,
                    },
                    schema=BLOB_INDEX_SCHEMA,
                )
                # Atomic index swap BEFORE removing any old packfile!
                _atomic_write_arrow(self.store.blob_index_path, new_tbl, compression="uncompressed")
                for old_p in old_packs:
                    if old_p != new_pack_path:
                        try:
                            old_p.unlink()
                        except OSError:
                            pass
                new_pack_bytes = new_pack_path.stat().st_size if new_pack_path.exists() else 0

            self.store.cache.clear()
            self.store._refresh_summary_cache()

            out = {k: v for k, v in plan.items() if not k.startswith("_")}
            out["dry_run"] = False
            out["before_pack_bytes"] = before_pack_bytes
            out["after_pack_bytes"] = new_pack_bytes
            out["reclaimed_bytes"] = max(0, before_pack_bytes - new_pack_bytes) + reclaimed_manifest_bytes
            out["elapsed_ms"] = round((time.perf_counter() - t0) * 1000.0, 2)
            return out

    def delete_branch(
        self,
        project: str,
        branch: str,
        force: bool = False,
        active_sessions: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Safely delete a non-main branch ref and its materialized workspace."""
        project = _valid_project(project)
        branch = _valid_branch(branch)
        if branch == "main":
            raise ValueError("cannot delete protected branch 'main'")

        if active_sessions and not force:
            owners = [
                s.get("id")
                for s in active_sessions
                if s.get("project") == project and s.get("branch") == branch
            ]
            if owners:
                return {
                    "ok": False,
                    "error": "branch_in_use",
                    "sessions": owners,
                    "message": f"Branch {project}/{branch} has active session(s): {owners}; stop them or pass --force",
                }

        with self.store._lock(exclusive=True):
            refs = self.store._read_refs()
            proj = refs["projects"].get(project)
            if not proj or branch not in proj["branches"]:
                raise KeyError(f"branch not found: {project}/{branch}")
            binfo = proj["branches"].pop(branch)
            ws = Path(binfo.get("workspace") or "")
            self.store._write_refs(refs)
            self.store._refresh_summary_cache()

        removed_ws = False
        if ws and ws.exists() and self.store.workspaces_dir in ws.resolve().parents:
            shutil.rmtree(ws, ignore_errors=True)
            removed_ws = True

        return {
            "ok": True,
            "project": project,
            "branch": branch,
            "deleted_head": binfo.get("head", ""),
            "removed_workspace": removed_ws,
        }
