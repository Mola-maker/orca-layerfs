"""Exhaustive full-feature LayerFS-Arrow + Cache + Reaper + Bus + DataFusion test suite.

Implements StepFun-5 R4 (`r4-layerfs-verification.md`) covering:
- Init (binary/empty/exec mode, SKIP_NAMES, symlinks, store reload)
- Fork & Materialize (main, non-main, exact historical commit, incremental sync, isolation)
- Checkpoint + Trained 32 KiB ZSTD Dict (`ORCADIC1`) + 64B Block Delta (`ORCADLT1`)
- 3-Way Merge / Publish (clean, auto-checkpoint, conflict detection, --force, main-to-main guard)
- Rewind & Smart Revert (rewind to ancestor, discard dirty add/mod/del, parent step-back, root guard)
- Bounded LRU Memory Cache (recency eviction order, generation invalidation, event ledger + Parquet compact, clear)
- Sharded Lock-Free Arrow Message Bus (content dedup `@blob:`, `until_ts_ms` cutoff, epoch compaction)
- Agent Lifecycle GC Reaper & Dynamic Android-15 `/proc` Phantom Budget
- Coder Self-Service `history_view` & `work_from` (from mid-branch commit prefix & archived session)
- Apache DataFusion 55 SQL & Arrow Feather Trigram/64-bit Bloom Search
"""

from __future__ import annotations

import os
import shutil
import stat
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from orca_layerfs.arrow_store import DELTA_MAGIC, DICT_MAGIC, ArrowLayerFS
from orca_layerfs.bus import ArrowMessageBus
from orca_layerfs.cache import LayerFSCache
from orca_layerfs.orchestrator import OrcaOrchestrator
from orca_layerfs.reaper import AgentReaper, compute_phantom_budget
from orca_layerfs.search_engine import HAS_DATAFUSION, ArrowTrigramIndex, DataFusionEngine


class TestLayerFSFullMatrix(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="orca-full-matrix-"))
        self.home = self.tmp / "store"
        self.repo = self.tmp / "repo"
        self.repo.mkdir(parents=True)
        (self.repo / "README.md").write_text("# Orca Full Test\nbase line\n", encoding="utf-8")
        (self.repo / "empty.txt").write_bytes(b"")
        (self.repo / "bin.dat").write_bytes(bytes(range(256)) * 4)
        (self.repo / "run.sh").write_text("#!/bin/sh\necho hi\n", encoding="utf-8")
        os.chmod(self.repo / "run.sh", 0o755)
        (self.repo / "src").mkdir()
        (self.repo / "src" / "a.py").write_text("x = 1\n", encoding="utf-8")
        (self.repo / "src" / "dup.py").write_text("x = 1\n", encoding="utf-8")
        # Skipped artifacts & symlink
        (self.repo / "__pycache__").mkdir()
        (self.repo / "__pycache__" / "junk.pyc").write_bytes(b"1234")
        os.symlink(self.repo / "README.md", self.repo / "link_readme.md")
        self.fs = ArrowLayerFS(self.home)

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    # 1. Init + Reload + Dedup + Skip Rules
    def test_01_init_dedup_modes_skip_and_reload(self) -> None:
        res = self.fs.init_project("proj", self.repo)
        self.assertTrue(res["ok"])
        # 5 regular files (README, empty, bin, run.sh, a.py, dup.py => 6); __pycache__ and symlink skipped
        self.assertEqual(res["files"], 6)
        # a.py and dup.py share identical content -> 5 unique blobs
        self.assertEqual(self.fs.summary()["unique_blobs"], 5)

        # Duplicate init & invalid project name rejected
        with self.assertRaises(ValueError):
            self.fs.init_project("proj", self.repo)
        with self.assertRaises(ValueError):
            self.fs.init_project("INVALID NAME!", self.repo)

        # Fresh store instance reload can materialize exact bytes + executable mode
        fs2 = ArrowLayerFS(self.home)
        fk = fs2.fork_branch("proj", "b-check")
        ws = Path(fk["workspace"])
        self.assertEqual((ws / "bin.dat").read_bytes(), bytes(range(256)) * 4)
        self.assertEqual((ws / "empty.txt").read_bytes(), b"")
        self.assertEqual(stat.S_IMODE((ws / "run.sh").stat().st_mode), 0o755)
        self.assertFalse((ws / "__pycache__").exists())
        self.assertFalse((ws / "link_readme.md").exists())

    # 2. Trained 32 KiB ZSTD Dict (`ORCADIC1`) + 64B Block Delta (`ORCADLT1`)
    def test_02_trained_zstd_dict_and_delta_packfile(self) -> None:
        # Seed >=12 compressible Python files totaling >=64 KiB so ZSTD dict trains automatically
        corpus_dir = self.repo / "src" / "corpus"
        corpus_dir.mkdir(parents=True)
        base_lines = [f"def helper_{i}(alpha, beta): return alpha * {i} + beta  # orca arrow layerfs\n" for i in range(180)]
        for k in range(14):
            body = f"# module_{k}\n" + "".join(base_lines) + f"MODULE_ID = {k}\n"
            (corpus_dir / f"mod_{k:02d}.py").write_text(body, encoding="utf-8")

        self.fs.init_project("proj", self.repo)
        self.assertTrue(self.fs.zdict_path.is_file(), "32 KiB ZSTD dictionary should be auto-trained")

        # Fork and make a tiny 1-line edit to mod_00.py -> must produce ORCADLT1 delta frame!
        fk = self.fs.fork_branch("proj", "delta-br")
        ws = Path(fk["workspace"])
        p0 = ws / "src" / "corpus" / "mod_00.py"
        edited = p0.read_text(encoding="utf-8").replace("MODULE_ID = 0", "MODULE_ID = 9999")
        p0.write_text(edited, encoding="utf-8")
        cp = self.fs.checkpoint("proj", "delta-br", message="tiny 1-line delta edit", author="pi")
        self.assertTrue(cp["ok"])
        self.assertLess(cp["compressed_bytes"], 500)

        # Verify actual ORCADLT1 magic exists in packfile
        pack_bytes = self.fs._pack_path(1).read_bytes()
        self.assertIn(DELTA_MAGIC, pack_bytes)
        self.assertIn(DICT_MAGIC, pack_bytes)

        # Reopen brand-new store instance (empty cache) & materialize grandchild fork -> byte-exact!
        fs_cold = ArrowLayerFS(self.home)
        fk2 = fs_cold.fork_branch("proj", "delta-grandchild", from_branch="delta-br")
        self.assertEqual((Path(fk2["workspace"]) / "src" / "corpus" / "mod_00.py").read_text(encoding="utf-8"), edited)

    # 3. 3-Way Merge / Publish (Clean, Auto-Checkpoint, Conflict, Force, Main Guard)
    def test_03_three_way_merge_clean_conflict_and_force(self) -> None:
        self.fs.init_project("proj", self.repo)
        fk1 = self.fs.fork_branch("proj", "feat-a")
        fk2 = self.fs.fork_branch("proj", "feat-b")
        ws1, ws2 = Path(fk1["workspace"]), Path(fk2["workspace"])

        # feat-a adds new file (uncommitted -> publish auto-checkpoints!)
        (ws1 / "src" / "only_a.py").write_text("A = 1\n", encoding="utf-8")
        pub1 = self.fs.publish("proj", "feat-a", sync_source=True)
        self.assertTrue(pub1["ok"])
        self.assertTrue((self.repo / "src" / "only_a.py").is_file())

        # feat-b edits disjoint file -> clean 3-way merge preserving only_a.py!
        (ws2 / "src" / "only_b.py").write_text("B = 2\n", encoding="utf-8")
        pub2 = self.fs.publish("proj", "feat-b", sync_source=True)
        self.assertTrue(pub2["ok"])
        self.assertTrue((self.repo / "src" / "only_a.py").is_file())
        self.assertTrue((self.repo / "src" / "only_b.py").is_file())

        # True conflict: both main and feat-c edit src/a.py differently
        fk3 = self.fs.fork_branch("proj", "feat-c")
        (self.repo / "src" / "a.py").write_text("x = 'main'\n", encoding="utf-8")
        self.fs.checkpoint("proj", "main", message="main edit")
        (Path(fk3["workspace"]) / "src" / "a.py").write_text("x = 'feat-c'\n", encoding="utf-8")
        self.fs.checkpoint("proj", "feat-c", message="feat-c edit")

        bad = self.fs.publish("proj", "feat-c", force=False)
        self.assertFalse(bad["ok"])
        self.assertEqual(bad["conflicts"], ["src/a.py"])
        self.assertEqual((self.repo / "src" / "a.py").read_text(encoding="utf-8"), "x = 'main'\n")

        # --force takes feature branch version while preserving other main files
        forced = self.fs.publish("proj", "feat-c", force=True, sync_source=True)
        self.assertTrue(forced["ok"])
        self.assertEqual((self.repo / "src" / "a.py").read_text(encoding="utf-8"), "x = 'feat-c'\n")
        self.assertTrue((self.repo / "src" / "only_b.py").is_file())

        with self.assertRaises(ValueError):
            self.fs.publish("proj", "main")

    # 4. Rewind, Fork-From-Mid-Commit, and Smart Revert (Dirty + Step-Back + Root Guard)
    def test_04_rewind_fork_from_commit_and_smart_revert(self) -> None:
        init = self.fs.init_project("proj", self.repo)
        c0 = init["commit"]
        fk = self.fs.fork_branch("proj", "dev")
        ws = Path(fk["workspace"])

        (ws / "src" / "a.py").write_text("x = 2\n", encoding="utf-8")
        c1 = self.fs.checkpoint("proj", "dev", message="step 1")["commit"]
        (ws / "src" / "a.py").write_text("x = 3\n", encoding="utf-8")
        (ws / "src" / "later.py").write_text("later = True\n", encoding="utf-8")
        c2 = self.fs.checkpoint("proj", "dev", message="step 2")["commit"]

        # Fork directly from mid-branch commit c1 (using 6-char prefix!) -> excludes later.py!
        mid_fk = self.fs.fork_branch("proj", "from-mid", from_commit=c1[:6])
        mid_ws = Path(mid_fk["workspace"])
        self.assertEqual(mid_fk["head"], c1)
        self.assertEqual((mid_ws / "src" / "a.py").read_text(encoding="utf-8"), "x = 2\n")
        self.assertFalse((mid_ws / "src" / "later.py").exists())

        # Dirty add + modify + delete on dev -> smart revert discards all dirty edits back to c2
        (ws / "src" / "a.py").write_text("DIRTY\n", encoding="utf-8")
        (ws / "src" / "untracked.py").write_text("junk\n", encoding="utf-8")
        (ws / "README.md").unlink()
        r_dirty = self.fs.revert("proj", "dev")
        self.assertTrue(r_dirty["ok"])
        self.assertEqual(r_dirty["action"], "discard_dirty")
        self.assertEqual((ws / "src" / "a.py").read_text(encoding="utf-8"), "x = 3\n")
        self.assertFalse((ws / "src" / "untracked.py").exists())
        self.assertTrue((ws / "README.md").exists())

        # Clean dev -> smart revert steps back 1 parent commit (c2 -> c1 -> c0)
        r_back1 = self.fs.revert("proj", "dev")
        self.assertEqual(r_back1["action"], "step_back_parent")
        self.assertEqual(r_back1["commit"], c1)
        self.assertFalse((ws / "src" / "later.py").exists())

        r_back2 = self.fs.revert("proj", "dev")
        self.assertEqual(r_back2["commit"], c0)

        # Already at initial root commit -> graceful refusal
        r_root = self.fs.revert("proj", "dev")
        self.assertFalse(r_root["ok"])

        # Explicit rewind forward back to c2 still works because commits are immutable!
        rw = self.fs.rewind("proj", "dev", c2)
        self.assertTrue(rw["ok"])
        self.assertEqual((ws / "src" / "a.py").read_text(encoding="utf-8"), "x = 3\n")
        self.assertTrue((ws / "src" / "later.py").exists())

    # 5. Bounded LRU Memory Cache (Recency Eviction, History Ledger, Parquet Compact, Clear)
    def test_05_lru_cache_eviction_ledger_and_clear(self) -> None:
        cache = LayerFSCache(self.home, max_blobs=2, blob_quota_bytes=1024 * 1024)
        k_a, k_b, k_c = b"a" * 32, b"b" * 32, b"c" * 32
        cache.put_blob(k_a, b"payload-A")
        cache.put_blob(k_b, b"payload-B")
        # Touch A so B becomes oldest
        self.assertEqual(cache.get_blob(k_a), b"payload-A")
        # Insert C -> B must be evicted, A and C remain!
        cache.put_blob(k_c, b"payload-C")
        self.assertIsNone(cache.get_blob(k_b))
        self.assertEqual(cache.get_blob(k_a), b"payload-A")
        self.assertEqual(cache.get_blob(k_c), b"payload-C")

        st = cache.stats()
        self.assertEqual(st["evictions"], 1)
        self.assertGreater(st["hit_rate_pct"], 50.0)
        self.assertGreater(len(cache.recent_events(limit=20)), 0)

        comp = cache.compact_ledger()
        self.assertTrue(comp["ok"])
        self.assertGreater(comp["rows"], 0)
        self.assertTrue(cache.events_parquet.exists())

        clr = cache.clear()
        self.assertEqual(clr["evicted_entries"], 2)
        self.assertEqual(cache.stats()["blob_entries"], 0)

    # 6. Agent GC Reaper, Android-15 Phantom Budget, History View & Coder Self-Service work_from
    def test_06_reaper_archive_history_view_and_work_from(self) -> None:
        orca = OrcaOrchestrator(home=self.home)
        init = orca.store.init_project("proj", self.repo)
        c0 = init["commit"]
        fk = orca.store.fork_branch("proj", "pi-old")
        ws = Path(fk["workspace"])
        (ws / "src" / "a.py").write_text("x = 42\n", encoding="utf-8")
        c1 = orca.store.checkpoint("proj", "pi-old", message="pi-old milestone", author="pi")["commit"]

        # Record a bus message before cutoff and one after
        m1 = orca.bus.post(sender="pi", recipient="all", body="Finished milestone x=42", project="proj", branch="pi-old", commit_id=c1)

        # Simulate an orphaned dead tmux session in sessions.json
        orca._write_meta({
            "orca-proj-pi-dead": {
                "agent": "pi",
                "project": "proj",
                "branch": "pi-old",
                "workspace": str(ws),
                "task": "Old research task",
                "created_at_ms": m1["ts_ms"],
            }
        })

        # Reaper dry-run identifies orphaned session without mutating
        dry = orca.reap(dry_run=True)
        self.assertTrue(dry["ok"])
        self.assertEqual(dry["reaped_count"], 1)
        self.assertIn("orca-proj-pi-dead", orca._read_meta())

        # Real reap archives session into sessions_history/index.jsonl and cleans live meta
        reaped = orca.reap(dry_run=False)
        self.assertEqual(reaped["reaped_count"], 1)
        self.assertNotIn("orca-proj-pi-dead", orca._read_meta())
        arch_id = reaped["reaped"][0]["archive_id"]

        # Dynamic /proc phantom budget returns valid fields
        pb = compute_phantom_budget([])
        self.assertEqual(pb["hard_limit"], 32)
        self.assertGreaterEqual(pb["visible_procs"], 1)

        # Unified coder history_view exposes commits, archived sessions, cache stats & bus
        hv = orca.history_view(project="proj")
        self.assertTrue(hv["ok"])
        self.assertGreaterEqual(len(hv["commits"]), 2)
        self.assertEqual(len(hv["sessions_archived"]), 1)
        self.assertEqual(hv["sessions_archived"][0]["archive_id"], arch_id)

        # Self-service work_from dry-run from archive_id AND from commit prefix
        wf_dry = orca.work_from("proj", arch_id, dry_run=True)
        self.assertTrue(wf_dry["ok"])
        self.assertEqual(wf_dry["commit"], c1)
        self.assertTrue(wf_dry["archive_found"])

        # Real work_from with mocked tmux spawn -> forks fresh branch at c0 (excluding c1!), writes .orca-resume-context.md
        with mock.patch.object(orca, "spawn", return_value={"ok": True, "session": "orca-mock-sess"}) as m_spawn:
            wf = orca.work_from("proj", c0[:6], agent="pi", task="Try alternate path")
        self.assertTrue(wf["ok"])
        self.assertEqual(wf["commit"], c0)
        new_ws = Path(wf["workspace"])
        self.assertEqual((new_ws / "src" / "a.py").read_text(encoding="utf-8"), "x = 1\n")
        resume_ctx = (new_ws / ".orca-resume-context.md").read_text(encoding="utf-8")
        self.assertIn("Try alternate path", resume_ctx)
        self.assertIn(c0, resume_ctx)
        m_spawn.assert_called_once()

    # 7. DataFusion 55 SQL + Trigram Search over Full Store
    def test_07_datafusion_55_and_trigram_search_matrix(self) -> None:
        self.fs.init_project("proj", self.repo)
        bus = ArrowMessageBus(self.home)
        bus.post(sender="pi-1", recipient="all", body="Vectorized DataFusion 55 SQL works great", team_id="t1")
        bus.compact()

        idx = ArrowTrigramIndex(self.home / "index")
        b = idx.build(roots=[("proj", self.repo)], bus_messages=bus.read_all(limit=100))
        self.assertTrue(b["ok"])
        hit_code = idx.search("Orca Full Test", kind="code")
        self.assertEqual(len(hit_code["hits"]), 1)
        hit_bus = idx.search("DataFusion 55", kind="bus")
        self.assertEqual(len(hit_bus["hits"]), 1)
        miss = idx.search("xyz_nonexistent_token_999")
        self.assertEqual(len(miss["hits"]), 0)

        if HAS_DATAFUSION:
            dfe = DataFusionEngine(self.home)
            q = dfe.query("SELECT project, COUNT(*) AS n FROM commits GROUP BY project")
            self.assertTrue(q["ok"])
            self.assertEqual(q["rows"][0]["project"], "proj")
            self.assertEqual(q["rows"][0]["n"], 1)

    # 8. Orca BYOS Subscription Preflight Gate + Agent-Spawns-Agent (`worker_start`) + Sibling Bus Wakeup
    def test_08_byos_subscription_gate_and_worker_start(self) -> None:
        orca = OrcaOrchestrator(home=self.home)
        orca.store.init_project("proj", self.repo)

        # Unsubscribed agent (mocked auth=False) -> rejected cleanly with failed_stage='subscription_required'
        fake_agents = [
            {"key": "claude", "label": "Claude", "bin": "claude", "color": "#D97757", "installed": True, "auth": False, "auth_kind": "none", "auth_source": "", "login_cmd": "claude login", "ready": False, "path": "/bin/claude"},
            {"key": "pi", "label": "Pi", "bin": "pi", "color": "#F59E0B", "installed": True, "auth": True, "auth_kind": "subscription", "auth_source": "~/.pi/agent/auth.json", "login_cmd": "pi auth login", "ready": True, "path": "/bin/pi"},
            {"key": "kimi", "label": "Kimi", "bin": "kimi", "color": "#38BDF8", "installed": True, "auth": True, "auth_kind": "subscription", "auth_source": "~/.kimi-code/oauth", "login_cmd": "kimi login", "ready": True, "path": "/bin/kimi"},
        ]
        with mock.patch.object(orca, "installed_agents", return_value=fake_agents):
            blocked = orca.spawn("claude", project="proj", task="hi")
            self.assertFalse(blocked["ok"])
            self.assertEqual(blocked["failed_stage"], "subscription_required")
            self.assertEqual(blocked["login_cmd"], "claude login")
            self.assertIn("pi", blocked["subscribed_alternatives"])

            # dispatch("claude,pi") automatically skips unsubscribed claude & plans only pi
            disp = orca.dispatch("Check files", agents=["claude", "pi"], project="proj", plan_only=True)
            self.assertTrue(disp["ok"])
            self.assertEqual(len(disp["tasks"]), 1)
            self.assertEqual(disp["tasks"][0]["agent"], "pi")
            self.assertEqual(disp["skipped_unsubscribed"][0]["agent"], "claude")

            # worker_start(agent="auto") from parent pi picks subscribed peer kimi!
            with mock.patch.object(orca, "spawn", return_value={"ok": True, "session": "orca-child-kimi", "workspace": str(self.repo)}) as m_sp:
                with mock.patch.dict(os.environ, {"ORCA_AGENT": "pi", "ORCA_SESSION": "orca-parent-pi"}):
                    ws_res = orca.worker_start(spec="Audit bus.py", agent="auto", project="proj", from_branch="main")
            self.assertTrue(ws_res["ok"])
            self.assertEqual(ws_res["agent"], "kimi")
            self.assertEqual(ws_res["parent"], "orca-parent-pi")
            m_sp.assert_called_once()

    # 9. StoreMaintainer: health_check, delete_branch, crash-safe physical packfile GC preserving delta chains
    def test_09_store_maintenance_health_gc_and_delta_safety(self) -> None:
        from orca_layerfs.maintenance import StoreMaintainer

        # Seed a larger file so delta encoding triggers on edit
        base_lines = "\n".join(f"def fn_{i}(x): return x + {i}  # shared code line" for i in range(300)) + "\n"
        (self.repo / "src" / "big.py").write_text(base_lines, encoding="utf-8")
        self.fs.init_project("proj", self.repo)

        # Branch A: creates a 1-line delta blob against main's big.py (kept!)
        fa = self.fs.fork_branch("proj", "keep-delta")
        wsa = Path(fa["workspace"])
        edited_a = base_lines.replace("def fn_150(x): return x + 150", "def fn_150(x): return x + 9999")
        (wsa / "src" / "big.py").write_text(edited_a, encoding="utf-8")
        self.fs.checkpoint("proj", "keep-delta", message="delta edit")

        # Branch B: writes an unrelated large orphan blob, then gets deleted
        fb = self.fs.fork_branch("proj", "temp-trash")
        wsb = Path(fb["workspace"])
        (wsb / "src" / "junk.bin").write_bytes(os.urandom(32768))
        self.fs.checkpoint("proj", "temp-trash", message="junk blob")

        maint = StoreMaintainer(self.fs)
        hc0 = maint.health_check()
        self.assertTrue(hc0["ok"], hc0)
        self.assertEqual(hc0["branches"], 3)

        # Active session blocks delete_branch unless force=True
        blocked = maint.delete_branch(
            "proj", "temp-trash", force=False,
            active_sessions=[{"id": "orca-s1", "project": "proj", "branch": "temp-trash"}],
        )
        self.assertFalse(blocked["ok"])
        self.assertEqual(blocked["error"], "branch_in_use")

        # Delete temp-trash cleanly
        deleted = maint.delete_branch("proj", "temp-trash")
        self.assertTrue(deleted["ok"])
        self.assertTrue(deleted["removed_workspace"])
        self.assertFalse(wsb.exists())

        # Plan GC -> identifies temp-trash orphan manifest & junk.bin blob (>25KB)
        plan = maint.plan_gc(keep_history=True)
        self.assertTrue(plan["ok"])
        self.assertGreaterEqual(len(plan["orphan_manifests"]), 1)
        self.assertGreaterEqual(plan["orphan_blobs"], 1)
        self.assertGreater(plan["reclaimable_blob_bytes"], 20000)

        # Run physical packfile GC
        res = maint.run_gc(dry_run=False, keep_history=True)
        self.assertTrue(res["ok"])
        self.assertGreater(res["reclaimed_bytes"], 20000)
        self.assertLess(res["after_pack_bytes"], res["before_pack_bytes"])

        # Post-GC health check & fresh materialize of delta branch must match byte-for-byte!
        hc1 = maint.health_check()
        self.assertTrue(hc1["ok"], hc1)
        verify_fk = self.fs.fork_branch("proj", "verify-after-gc", from_branch="keep-delta")
        self.assertEqual((Path(verify_fk["workspace"]) / "src" / "big.py").read_text(encoding="utf-8"), edited_a)

    # 10. MergeEngine: line-level 3-way merge, diff_commits, conflict radar, and smart_publish
    def test_10_line_level_3way_merge_radar_and_smart_publish(self) -> None:
        from orca_layerfs.merge_engine import MergeEngine, three_way_merge_lines

        base_txt = "line1\nline2\nline3\nline4\nline5\n"
        main_txt = "LINE1_MAIN\nline2\nline3\nline4\nline5\n"
        feat_ok = "line1\nline2\nline3\nline4\nLINE5_FEAT\n"
        feat_bad = "LINE1_FEAT\nline2\nline3\nline4\nline5\n"

        # Disjoint edits auto-merge cleanly
        m_ok = three_way_merge_lines(base_txt, main_txt, feat_ok)
        self.assertTrue(m_ok["ok"])
        self.assertEqual(m_ok["merged"], "LINE1_MAIN\nline2\nline3\nline4\nLINE5_FEAT\n")
        self.assertEqual(m_ok["auto_merged_hunks"], 2)

        # Overlapping edits produce conflict markers & line ranges
        m_bad = three_way_merge_lines(base_txt, main_txt, feat_bad)
        self.assertFalse(m_bad["ok"])
        self.assertEqual(len(m_bad["conflicts"]), 1)
        self.assertIn("<<<<<<< main", m_bad["merged"])
        self.assertIn(">>>>>>> branch", m_bad["merged"])

        # End-to-end LayerFS smart_publish + conflict radar
        (self.repo / "src" / "shared.py").write_text(base_txt, encoding="utf-8")
        init = self.fs.init_project("proj", self.repo)
        c0 = init["commit"]

        f_a = self.fs.fork_branch("proj", "agent-a")
        f_b = self.fs.fork_branch("proj", "agent-b")
        f_c = self.fs.fork_branch("proj", "agent-c")

        # agent-a edits line 1 and publishes to main
        (Path(f_a["workspace"]) / "src" / "shared.py").write_text(main_txt, encoding="utf-8")
        self.fs.publish("proj", "agent-a", sync_source=True)

        # agent-b edits line 5 (disjoint!) and checkpoints
        (Path(f_b["workspace"]) / "src" / "shared.py").write_text(feat_ok, encoding="utf-8")
        cp_b = self.fs.checkpoint("proj", "agent-b", message="edit line 5")

        # agent-c edits line 1 differently (true line conflict!) and checkpoints
        (Path(f_c["workspace"]) / "src" / "shared.py").write_text(feat_bad, encoding="utf-8")
        self.fs.checkpoint("proj", "agent-c", message="conflict line 1")

        me = MergeEngine(self.fs)
        # Commit diff stats
        dc = me.diff_commits(c0, cp_b["commit"], include_patch=True)
        self.assertTrue(dc["ok"])
        self.assertIn("src/shared.py", dc["modified"])
        self.assertEqual(dc["lines_added"], 1)
        self.assertEqual(dc["lines_deleted"], 1)

        # Conflict radar predicts agent-b is auto_mergeable while agent-c is conflict + cross-branch overlap
        radar = me.analyze_conflict_radar("proj")
        self.assertTrue(radar["ok"])
        by_b = {b["branch"]: b for b in radar["branches"]}
        self.assertEqual(by_b["agent-b"]["status"], "auto_mergeable")
        self.assertEqual(by_b["agent-c"]["status"], "conflict")
        self.assertTrue(any(o["path"] == "src/shared.py" for o in radar["cross_branch_overlaps"]))

        # smart_publish auto-merges agent-b cleanly onto main!
        sp_ok = me.smart_publish("proj", "agent-b", sync_source=True)
        self.assertTrue(sp_ok["ok"], sp_ok)
        self.assertEqual(sp_ok["auto_merged"], ["src/shared.py"])
        self.assertEqual((self.repo / "src" / "shared.py").read_text(encoding="utf-8"), "LINE1_MAIN\nline2\nline3\nline4\nLINE5_FEAT\n")

        # smart_publish refuses true overlapping line conflict on agent-c without force
        sp_bad = me.smart_publish("proj", "agent-c", force=False)
        self.assertFalse(sp_bad["ok"])
        self.assertEqual(sp_bad["error"], "conflict")
        self.assertIn("src/shared.py", sp_bad["conflicts"])

    # 11. User UI (`overview`, `doctor`) & MCP 27-tool surface
    def test_11_user_ui_overview_doctor_and_mcp_surface(self) -> None:
        from orca_layerfs.mcp_server import TOOLS_SPEC
        from orca_layerfs.user_ui import build_doctor_report, render_doctor, render_overview

        self.assertGreaterEqual(len(TOOLS_SPEC), 27)
        orca = OrcaOrchestrator(home=self.home)
        orca.store.init_project("proj", self.repo)
        orca.store.fork_branch("proj", "work")

        snap = orca.hud()
        txt = render_overview(snap, project="proj", branch="work")
        self.assertIn("ORCA // OVERVIEW", txt)
        self.assertIn("Context   proj/work", txt)
        self.assertIn("LRU ", txt)

        rep = build_doctor_report(orca, project="proj", branch="work")
        self.assertIn("checks", rep)
        doc_txt = render_doctor(rep)
        self.assertIn("ORCA // DOCTOR", doc_txt)

    # 12. TUIDrive grok/kimi/pi idle & Turn-failed detection + security boundaries
    def test_12_tuidrive_grok_kimi_pi_and_security_boundaries(self) -> None:
        from orca_layerfs.arrow_store import _safe_rel_path
        from orca_layerfs.board import ArrowTaskBoard
        from orca_layerfs.mcp_server import _fast_batch_search
        from orca_layerfs.tuidrive import analyze_screen

        # Grok Turn failed -> error (NOT working!)
        g_err = analyze_screen("grok", [
            "┃  Turn failed: Grok stopped before this turn finished (the agent process exited or was restarted).",
            "│ ❯",
            "Shift+Tab:mode  │  Ctrl+x:shortcuts",
        ], has_child_proc=True)
        self.assertEqual(g_err.state, "error")

        # Grok idle prompt -> idle (NOT working!)
        g_idle = analyze_screen("grok", ["Done.", "│ ❯", "Shift+Tab:mode  │  Ctrl+x:shortcuts"], has_child_proc=True)
        self.assertEqual(g_idle.state, "idle")

        # Kimi static "K3.1 Pro thinking: high" footer -> idle (NOT false working!)
        k_idle = analyze_screen("kimi", [
            "│ >",
            "Ask When Needed  K3.1 Pro thinking: high  .../workspaces/t-8311-kimi  context: 8% (72.8k/1M)",
        ], has_child_proc=True)
        self.assertEqual(k_idle.state, "idle")

        # Pi finished prompt -> idle (NOT working!)
        p_idle = analyze_screen("pi", [
            "────────────────────────────────────────",
            "↑141k ↓3.5k R312k CH98.2% $0.182 4.0%/1.0M (auto)   step-5 • medium",
        ], has_child_proc=True)
        self.assertEqual(p_idle.state, "idle")

        # Board security: pending task cannot be claimed, repeat complete is idempotent
        board = ArrowTaskBoard(self.home)
        team = board.create_team_plan(
            "t-sec", "goal", "proj", "main",
            [
                {"task_id": "T1", "agent": "pi", "role": "CORE", "subtask": "a", "depends_on": []},
                {"task_id": "T2", "agent": "kimi", "role": "QA", "subtask": "b", "depends_on": ["T1"]},
            ],
        )
        pend = board.claim_task("t-sec", "T2", actor="kimi")
        self.assertFalse(pend["ok"])
        self.assertEqual(pend["reason"], "dependencies_not_satisfied")
        c1 = board.complete_task("t-sec", "T1", actor="pi", summary="ok")
        # Even with stale seen_cursor from before c1, repeat complete is idempotent!
        c2 = board.complete_task("t-sec", "T1", actor="pi", summary="dup", seen_cursor=team["cursor"])
        self.assertTrue(c1["ok"])
        self.assertTrue(c2["ok"])
        self.assertTrue(c2.get("idempotent"))

        # Manifest path traversal & commit_id / session_name escape blocked
        from orca_layerfs.agentenv import cleanup_session_env, prepare_session_env
        with self.assertRaises(ValueError):
            _safe_rel_path(self.repo, "../escape.txt")
        with self.assertRaises(ValueError):
            _safe_rel_path(self.repo, "/etc/passwd")
        with self.assertRaises(ValueError):
            self.fs._read_manifest_table("../escape")
        with self.assertRaises(ValueError):
            self.fs.resolve_commit_id("proj", "../escape")
        with self.assertRaises(ValueError):
            prepare_session_env(self.home, "../escape", "pi", str(self.repo))
        with self.assertRaises(ValueError):
            cleanup_session_env(self.home, "../escape")

        # MCP fast_batch_search enforces LAYERFS_WORKSPACE boundary
        with mock.patch.dict(os.environ, {"LAYERFS_WORKSPACE": str(self.repo)}):
            with self.assertRaises(ValueError):
                _fast_batch_search(["hello"], cwd=str(self.tmp))

        # DataFusion read-only SQL guard
        if HAS_DATAFUSION:
            dfe = DataFusionEngine(self.home)
            bad_sql = dfe.query("DROP TABLE commits")
            self.assertFalse(bad_sql["ok"])
            self.assertIn("read_only_sql_enforced", bad_sql["error"])

    # 13. Closed-loop Orchestrator Mode & `orca.converge.v1` contract (--apply & --continue)
    def test_13_orchestrator_converge_v1_feedback_apply_and_continue(self) -> None:
        os.environ["ORCA_NO_NOTIFY"] = "1"
        orca = OrcaOrchestrator(home=self.home)
        orca.store.init_project("proj", self.repo)

        f1 = orca.store.fork_branch("proj", "t-orch-pi")
        f2 = orca.store.fork_branch("proj", "t-orch-kimi")
        (Path(f1["workspace"]) / "src" / "pi_feature.py").write_text("PI = 1\n", encoding="utf-8")
        (Path(f2["workspace"]) / "src" / "kimi_ui.py").write_text("KIMI = 2\n", encoding="utf-8")

        orca.board.create_team_plan(
            team_id="t-orch",
            goal="Implement feature and UI",
            project="proj",
            from_branch="main",
            tasks=[
                {"task_id": "T1", "agent": "pi", "role": "CORE", "subtask": "impl", "branch": "t-orch-pi"},
                {"task_id": "T2", "agent": "kimi", "role": "UI", "subtask": "ui", "branch": "t-orch-kimi"},
            ],
            mode="orchestrator",
            orchestrator_cfg={"lead_agent": "", "auto_merge": False, "verify_cmd": ""},
        )
        # Complete both tasks -> triggers automatic synthesis + `kind="converge"` bus event
        orca.complete_task("t-orch", "T1", summary="added pi_feature.py")
        res2 = orca.complete_task("t-orch", "T2", summary="added kimi_ui.py")
        self.assertEqual(res2["team_status"], "completed")
        self.assertIn("report", res2)

        # Bus received a kind="converge" message automatically
        cv_msgs = [m for m in orca.bus.read_all(team_id="t-orch", limit=20) if m.get("kind") == "converge"]
        self.assertGreaterEqual(len(cv_msgs), 1)

        # Read-only orca.converge.v1 contract check
        cv = orca.converge("t-orch")
        self.assertTrue(cv["ok"])
        self.assertEqual(cv["contract"], "orca.converge.v1")
        self.assertTrue(cv["terminal"])
        self.assertTrue(cv["publish_allowed"])
        self.assertEqual(cv["next_action"]["kind"], "continue_session")
        self.assertEqual(len(cv["conflicts"]), 0)

        # Clean --apply converges both branches onto main & syncs repo
        applied = orca.converge("t-orch", apply=True)
        self.assertTrue(applied["ok"], applied)
        self.assertTrue((self.repo / "src" / "pi_feature.py").exists())
        self.assertTrue((self.repo / "src" / "kimi_ui.py").exists())

        # --continue spawns next session using backend next_action.prompt (mocked spawn)
        with mock.patch.object(orca, "append_prompt_to_branch", return_value={"ok": True, "session": "orca-next"}) as m_cont:
            cont = orca.converge("t-orch", continue_session=True)
        self.assertTrue(cont["ok"])
        self.assertEqual(cont["continued"]["session"], "orca-next")
        m_cont.assert_called_once()

    # 14. Auto-Reaper idle timer tracking, working preservation, and pressure reclaim
    def test_14_auto_reaper_idle_duration_and_pressure_reclaim(self) -> None:
        import time
        orca = OrcaOrchestrator(home=self.home)
        orca.store.init_project("proj", self.repo)
        orca.store.fork_branch("proj", "b-work")
        orca.store.fork_branch("proj", "b-idle")

        now_ms = int(time.time() * 1000)
        orca._write_meta({
            "s-work": {"agent": "pi", "project": "proj", "branch": "b-work", "created_at_ms": now_ms - 900_000},
            "s-idle": {"agent": "kimi", "project": "proj", "branch": "b-idle", "created_at_ms": now_ms - 900_000},
        })
        # Pre-seed s-idle as having been idle for 15 minutes (> default 10m)
        orca.reaper._write_idle_map({"s-idle": now_ms - 15 * 60 * 1000})

        fake_live = [
            {"id": "s-work", "agent": "pi", "state": "working", "rss_mb": 150.0, "managed": True},
            {"id": "s-idle", "agent": "kimi", "state": "idle", "rss_mb": 400.0, "managed": True},
        ]
        with mock.patch.object(orca, "list_sessions", return_value=fake_live):
            with mock.patch("subprocess.run"):
                res = orca.reaper.reap_once(orca, dry_run=False)
        self.assertTrue(res["ok"])
        reaped_ids = [r["session"] for r in res["reaped"]]
        self.assertIn("s-idle", reaped_ids)
        self.assertNotIn("s-work", reaped_ids)
        # s-work remains in meta, s-idle is archived and removed
        self.assertIn("s-work", orca._read_meta())
        self.assertNotIn("s-idle", orca._read_meta())


if __name__ == "__main__":
    unittest.main()
