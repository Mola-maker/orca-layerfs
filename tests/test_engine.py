"""End-to-end tests for ArrowLayerFS (Apache Arrow IPC + Parquet + ZSTD) and ArrowTelemetry."""

from __future__ import annotations

import shutil
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from orca_layerfs.agentenv import cleanup_session_env, prepare_session_env
from orca_layerfs.arrow_store import ArrowLayerFS, _delta_decode, _delta_encode
from orca_layerfs.board import ArrowTaskBoard
from orca_layerfs.bus import ArrowMessageBus
from orca_layerfs.carry import convert_session, read_claude_jsonl, read_codex_jsonl
from orca_layerfs.dispatcher import (
    build_fast_plan,
    discover_skills,
    extract_subtasks,
    parse_goal_directives,
    render_agent_brief,
)
from orca_layerfs.mcp_server import TOOLS_SPEC, _fast_batch_search, _fast_run_checks
from orca_layerfs.memory import SharedMemory
from orca_layerfs.search_engine import HAS_DATAFUSION, ArrowTrigramIndex, DataFusionEngine
from orca_layerfs.telemetry import ArrowTelemetry
from orca_layerfs.tuidrive import analyze_screen


class TestArrowLayerFS(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="orca-layerfs-test-"))
        self.store_home = self.tmp / "store"
        self.src_dir = self.tmp / "demo_repo"
        self.src_dir.mkdir(parents=True)
        (self.src_dir / "README.md").write_text("# Demo\nhello\n", encoding="utf-8")
        (self.src_dir / "src").mkdir()
        (self.src_dir / "src" / "app.py").write_text("print('v1')\n", encoding="utf-8")
        self.fs = ArrowLayerFS(self.store_home)

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_init_fork_checkpoint_publish_and_rewind(self) -> None:
        init_res = self.fs.init_project("demo", self.src_dir)
        self.assertTrue(init_res["ok"])
        self.assertEqual(init_res["files"], 2)
        c0 = init_res["commit"]

        # Fork two parallel agent branches (0 bytes copied in store)
        f1 = self.fs.fork_branch("demo", "claude-1", from_branch="main", materialize=True)
        f2 = self.fs.fork_branch("demo", "codex-1", from_branch="main", materialize=True)
        ws1 = Path(f1["workspace"])
        ws2 = Path(f2["workspace"])

        # Isolated edits on different files -> clean 3-way publish
        (ws1 / "src" / "claude.py").write_text("x = 1\n", encoding="utf-8")
        (ws2 / "src" / "codex.py").write_text("y = 2\n", encoding="utf-8")

        cp1 = self.fs.checkpoint("demo", "claude-1", message="add claude.py", author="claude")
        self.assertEqual(cp1["added"], 1)
        self.assertEqual(cp1["modified"], 0)

        cp2 = self.fs.checkpoint("demo", "codex-1", message="add codex.py", author="codex")
        self.assertEqual(cp2["added"], 1)

        pub1 = self.fs.publish("demo", "claude-1", sync_source=True)
        self.assertTrue(pub1["ok"])
        self.assertTrue((self.src_dir / "src" / "claude.py").exists())

        # Clean 3-way merge of codex-1 onto updated main
        pub2 = self.fs.publish("demo", "codex-1", sync_source=True)
        self.assertTrue(pub2["ok"])
        self.assertTrue((self.src_dir / "src" / "claude.py").exists())
        self.assertTrue((self.src_dir / "src" / "codex.py").exists())

        # Rewind claude-1 back to initial commit c0
        rew = self.fs.rewind("demo", "claude-1", c0)
        self.assertTrue(rew["ok"])
        self.assertFalse((ws1 / "src" / "claude.py").exists())

        # Parquet history & summary
        hist = self.fs.history(project="demo")
        self.assertGreaterEqual(len(hist), 5)
        summary = self.fs.summary()
        self.assertEqual(summary["project_count"], 1)
        self.assertEqual(summary["branch_count"], 3)
        self.assertGreater(summary["dedup_pct"], 0.0)

    def test_three_way_conflict_detection(self) -> None:
        self.fs.init_project("demo", self.src_dir)
        f1 = self.fs.fork_branch("demo", "a1")
        f2 = self.fs.fork_branch("demo", "a2")

        (Path(f1["workspace"]) / "README.md").write_text("# From A1\n", encoding="utf-8")
        (Path(f2["workspace"]) / "README.md").write_text("# From A2\n", encoding="utf-8")

        self.fs.publish("demo", "a1")
        conflict = self.fs.publish("demo", "a2", force=False)
        self.assertFalse(conflict["ok"])
        self.assertEqual(conflict["error"], "conflict")
        self.assertIn("README.md", conflict["conflicts"])

        # Force publish succeeds
        forced = self.fs.publish("demo", "a2", force=True)
        self.assertTrue(forced["ok"])
        self.assertEqual((self.src_dir / "README.md").read_text(encoding="utf-8"), "# From A2\n")

    def test_arrow_telemetry_ipc_and_parquet_compaction(self) -> None:
        tele = ArrowTelemetry(self.store_home)
        n = tele.append_batch([
            {"session_id": "s1", "agent": "claude", "project": "demo", "branch": "a1", "state": "working", "rss_kb": 50000, "dirty_files": 2},
            {"session_id": "s2", "agent": "codex", "project": "demo", "branch": "a2", "state": "idle", "rss_kb": 40000, "dirty_files": 0},
        ])
        self.assertEqual(n, 2)
        comp = tele.compact()
        self.assertTrue(comp["ok"])
        self.assertEqual(comp["rows"], 2)
        stats = tele.stats()
        self.assertEqual(stats["archived_rows"], 2)
        self.assertGreater(stats["parquet_bytes"], 0)

    def test_arrow_message_bus_and_compaction(self) -> None:
        bus = ArrowMessageBus(self.store_home)
        m1 = bus.post("coordinator", "all", "Team t-1 dispatched", kind="plan", sender_agent="orca", team_id="t-1")
        m2 = bus.post("claude", "codex", "Core API done, please run tests", kind="handoff", sender_agent="claude", team_id="t-1", project="demo", branch="t-1-claude", commit_id="abc123456789")
        m3 = bus.post("codex", "claude", "All 12 tests passed!", kind="dm", sender_agent="codex", team_id="t-1")
        self.assertEqual(m2["kind"], "handoff")

        recent = bus.recent_fast(limit=10)
        self.assertEqual(len(recent), 3)
        self.assertEqual(recent[0]["msg_id"], m3["msg_id"])

        codex_inbox = bus.read_all(recipient="codex", team_id="t-1")
        self.assertEqual(len(codex_inbox), 3)

        comp = bus.compact()
        self.assertTrue(comp["ok"])
        self.assertEqual(comp["rows"], 3)

        # Readable after Parquet compaction
        after = bus.read_all(team_id="t-1")
        self.assertEqual(len(after), 3)

    def test_smart_dispatcher_clause_split_and_roles(self) -> None:
        # Multi-clause Chinese/English goal splits across agents
        clauses = extract_subtasks("实现后端API、补充单元测试以及更新文档", 3)
        self.assertEqual(len(clauses), 3)
        plan = build_fast_plan("实现后端API、补充单元测试以及更新文档", ["claude", "codex", "kimi"])
        self.assertEqual(len(plan), 3)
        self.assertIn("实现后端API", plan[0]["subtask"])
        self.assertIn("补充单元测试", plan[1]["subtask"])
        self.assertIn("更新文档", plan[2]["subtask"])

        # Single high-level goal assigns complementary non-overlapping roles
        role_plan = build_fast_plan("Optimize storage layer", ["claude", "codex", "kimi"])
        roles = [p["role"] for p in role_plan]
        self.assertEqual(len(set(roles)), 3)

        roster = [dict(p, branch=f"t-1-{p['agent']}") for p in role_plan]
        brief, prompt = render_agent_brief("t-1", "Optimize storage layer", roster[0], roster, "demo", "t-1-claude", "/tmp/ws")
        self.assertIn("orca-hub handoff", brief)
        self.assertIn("@codex", prompt)
        # Wave 2 dependency wired automatically for 3-agent single goal
        codex_item = next(p for p in role_plan if p["agent"] == "codex")
        self.assertEqual(codex_item["depends_on"], ["T1"])

    def test_agentenv_hybrid_isolation_and_mcp_injection(self) -> None:
        ws = self.tmp / "ws_agent"
        ws.mkdir()
        info = prepare_session_env(
            store_home=self.store_home,
            session_name="orca-test-claude-1",
            agent_key="claude",
            workspace=str(ws),
            project="demo",
            branch="b1",
            team_id="t-1",
            role="CORE",
            task_id="T1",
        )
        self.assertEqual(info["env"]["TMPDIR"], str(ws / ".tmp"))
        self.assertEqual(info["env"]["CLAUDE_CONFIG_DIR"], info["iso_dir"])
        mcp_path = Path(info["mcp_config"])
        self.assertTrue(mcp_path.is_file())
        self.assertIn('"orca"', mcp_path.read_text(encoding="utf-8"))
        cleanup_session_env(self.store_home, "orca-test-claude-1")
        self.assertFalse(Path(info["iso_dir"]).exists())

    def test_shared_memory_and_digest_budget(self) -> None:
        mem = SharedMemory(self.store_home)
        m1 = mem.save("Always use Apache Arrow IPC for hot writes", kind="rule", project="demo", pinned=True)
        m2 = mem.save("Always use Apache Arrow IPC for hot writes", kind="rule", project="demo")
        self.assertEqual(m1["id"], m2["id"])  # deduplicated
        mem.save("Run unittest before publishing", kind="procedure", project="demo")
        found = mem.search("Arrow", project="demo")
        self.assertEqual(len(found), 1)
        digest = mem.build_digest(project="demo", budget_chars=500)
        self.assertIn("[PIN]", digest)
        self.assertIn("Apache Arrow IPC", digest)
        fres = mem.forget(m1["id"])
        self.assertTrue(fres["ok"])

    def test_dag_board_waves_and_seen_cursor_gate(self) -> None:
        board = ArrowTaskBoard(self.store_home)
        team = board.create_team_plan(
            team_id="t-dag",
            goal="Build auth and verify",
            project="demo",
            from_branch="main",
            tasks=[
                {"task_id": "T1", "agent": "claude", "role": "CORE", "subtask": "impl auth", "depends_on": [], "branch": "t-dag-claude"},
                {"task_id": "T2", "agent": "codex", "role": "QA-TESTS", "subtask": "test auth", "depends_on": ["T1"], "branch": "t-dag-codex"},
            ],
            mode="plan_only",
        )
        self.assertEqual(team["tasks"][0]["wave"], 1)
        self.assertEqual(team["tasks"][0]["status"], "ready")
        self.assertEqual(team["tasks"][1]["wave"], 2)
        self.assertEqual(team["tasks"][1]["status"], "pending")

        c1 = board.claim_task("t-dag", "T1", actor="claude", seen_cursor=team["cursor"])
        self.assertTrue(c1["ok"])
        # Stale cursor attempt -> HELD by Cumora freshness gate
        stale = board.claim_task("t-dag", "T2", actor="codex", seen_cursor=team["cursor"])
        self.assertFalse(stale["ok"])
        self.assertTrue(stale.get("held"))
        self.assertEqual(stale["reason"], "stale_cursor")

        # Complete T1 -> automatically unlocks T2 (Wave 2 becomes ready!)
        done = board.complete_task("t-dag", "T1", actor="claude", summary="auth ready", commit_id="deadbeef1234")
        self.assertTrue(done["ok"])
        self.assertEqual(len(done["newly_ready"]), 1)
        self.assertEqual(done["newly_ready"][0]["task_id"], "T2")

    def test_tuidrive_screen_and_dialog_classifier(self) -> None:
        trust = analyze_screen("claude", ["Do you trust the files in this folder?", "1. Yes, proceed"], True)
        self.assertEqual(trust.dialog_kind, "safe_trust")
        perm = analyze_screen("claude", ["Run shell command rm -rf /tmp/x?", "Allow once [y/N]"], True)
        self.assertEqual(perm.state, "needs_you")
        self.assertEqual(perm.dialog_kind, "permission")
        agy_idle = analyze_screen("agy", ["> ", "? for shortcuts"], True)
        self.assertEqual(agy_idle.state, "idle")
        agy_work = analyze_screen("agy", ["Working...", "esc to cancel   auto · Gemini 4 Neon"], True)
        self.assertEqual(agy_work.state, "working")

    def test_cross_agent_carry_conversion(self) -> None:
        # Create a mock Claude Code JSONL and convert it to native Codex rollout JSONL
        claude_cfg = self.tmp / "claude_cfg"
        codex_cfg = self.tmp / "codex_cfg"
        claude_file = self.tmp / "src_claude.jsonl"
        claude_file.write_text(
            '{"type":"user","timestamp":"2026-12-09T10:00:00Z","message":{"role":"user","content":"Fix login bug"}}\n'
            '{"type":"assistant","timestamp":"2026-12-09T10:00:02Z","message":{"role":"assistant","content":[{"type":"text","text":"Checking auth.py"},{"type":"tool_use","id":"t1","name":"Bash","input":{"command":"pytest -q"}}]}}\n'
            '{"type":"user","timestamp":"2026-12-09T10:00:04Z","message":{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"1 passed"}]}}\n',
            encoding="utf-8",
        )
        items = read_claude_jsonl(claude_file)
        self.assertEqual(len(items), 4)
        conv = convert_session("claude", "codex", str(self.src_dir), source_file=claude_file, target_config_dir=codex_cfg)
        self.assertTrue(conv["ok"])
        self.assertEqual(conv["format"], "codex-native")
        codex_items = read_codex_jsonl(Path(conv["path"]))
        self.assertEqual(len(codex_items), 4)
        self.assertEqual(codex_items[0].text, "Fix login bug")
        self.assertEqual(codex_items[2].shell, "pytest -q")

    def test_mcp_fast_tools(self) -> None:
        self.assertGreaterEqual(len(TOOLS_SPEC), 14)
        sr = _fast_batch_search(["Demo", "print"], cwd=str(self.src_dir))
        self.assertTrue(sr["ok"])
        self.assertTrue(any("README.md" in h for h in sr["results"]["Demo"]))
        cr = _fast_run_checks(["echo ok", "false"], cwd=str(self.src_dir), timeout_s=5)
        self.assertFalse(cr["ok"])
        self.assertTrue(cr["checks"][0]["ok"])
        self.assertFalse(cr["checks"][1]["ok"])

    def test_smart_revert_dirty_and_parent_step_back(self) -> None:
        self.fs.init_project("demo", self.src_dir)
        fk = self.fs.fork_branch("demo", "kimi-work")
        ws = Path(fk["workspace"])
        c0 = fk["head"]

        # Commit v2
        (ws / "src" / "app.py").write_text("print('v2')\n", encoding="utf-8")
        cp2 = self.fs.checkpoint("demo", "kimi-work", message="v2", author="kimi")
        c2 = cp2["commit"]

        # Make uncommitted dirty edit -> smart revert discards dirty back to c2
        (ws / "src" / "app.py").write_text("print('dirty')\n", encoding="utf-8")
        r1 = self.fs.revert("demo", "kimi-work")
        self.assertTrue(r1["ok"])
        self.assertEqual(r1["action"], "discard_dirty")
        self.assertEqual((ws / "src" / "app.py").read_text(encoding="utf-8"), "print('v2')\n")

        # Clean workspace -> smart revert steps back 1 parent commit to c0
        r2 = self.fs.revert("demo", "kimi-work")
        self.assertTrue(r2["ok"])
        self.assertEqual(r2["action"], "step_back_parent")
        self.assertEqual(r2["commit"], c0)
        self.assertEqual((ws / "src" / "app.py").read_text(encoding="utf-8"), "print('v1')\n")

    def test_slash_commands_and_skills_preserved(self) -> None:
        skills = discover_skills(limit=24)
        sample_skill = skills[0]["name"] if skills else "code-review"
        goal = f"/plan /boost /skill:{sample_skill} /custom-cmd optimize src/app.py using /root/demo/file.py"
        d = parse_goal_directives(goal)
        self.assertTrue(d["force_plan_only"])
        self.assertTrue(d["boost_mode"])
        self.assertIn("/plan", d["commands"])
        self.assertIn("/boost", d["commands"])
        self.assertIn(f"/skill:{sample_skill}", d["commands"])
        self.assertIn("/custom-cmd", d["commands"])
        # File paths must NOT be treated as slash commands or stripped from clean_body
        self.assertNotIn("/root", d["commands"])
        self.assertIn("src/app.py", d["clean_body"])
        self.assertIn("/root/demo/file.py", d["clean_body"])
        if skills:
            self.assertTrue(any(s["name"] == sample_skill for s in d["skills"]))

        plan = build_fast_plan(goal, ["claude", "codex"])
        self.assertEqual(len(plan), 2)
        self.assertIn("/boost", plan[0]["subtask"])
        self.assertIn(f"/skill:{sample_skill}", plan[0]["subtask"])
        # /boost enables wave 2 dependency for QA-TESTS on CORE
        self.assertEqual(plan[1]["depends_on"], ["T1"])

        my_entry = {**plan[0], "branch": "t-cmd-claude", "wave": 1}
        mate_entry = {**plan[1], "branch": "t-cmd-codex", "wave": 2}
        brief_md, init_prompt = render_agent_brief(
            team_id="t-cmd",
            goal=goal,
            my_entry=my_entry,
            roster=[my_entry, mate_entry],
            project="demo",
            branch="t-cmd-claude",
            workspace=str(self.src_dir),
        )
        self.assertIn("Requested Slash Commands & Skills", brief_md)
        self.assertIn("/plan", brief_md)
        self.assertIn("/boost", init_prompt)
        if skills:
            self.assertIn("SKILL.md", brief_md)

    def test_delta_packfile_and_zstd_dict_roundtrip(self) -> None:
        # Test raw 64-byte block delta codec roundtrip & ratio
        base_txt = "\n".join(f"def func_{i}(x): return x * {i} + 42  # shared python line" for i in range(400)).encode()
        edited_txt = base_txt.replace(b"def func_200(x): return x * 200 + 42", b"def func_200(x): return x * 999 + 7")
        ops = _delta_encode(base_txt, edited_txt)
        self.assertEqual(_delta_decode(base_txt, ops), edited_txt)
        self.assertLess(len(ops), len(base_txt) * 0.1)

        # End-to-end LayerFS delta checkpoint + fresh branch materialize roundtrip
        big_file = self.src_dir / "src" / "big_module.py"
        big_file.write_bytes(base_txt)
        self.fs.init_project("demo", self.src_dir)
        fk = self.fs.fork_branch("demo", "pi-delta")
        ws = Path(fk["workspace"])
        (ws / "src" / "big_module.py").write_bytes(edited_txt)
        cp = self.fs.checkpoint("demo", "pi-delta", message="1-line delta edit", author="pi")
        self.assertTrue(cp["ok"])
        # Delta ZSTD frame should be drastically smaller than the ~20KB raw file
        self.assertLess(cp["compressed_bytes"], 600)

        # Fork & materialize from the delta commit into a brand-new clean workspace
        fk2 = self.fs.fork_branch("demo", "pi-verify", from_branch="pi-delta")
        self.assertEqual((Path(fk2["workspace"]) / "src" / "big_module.py").read_bytes(), edited_txt)

    def test_commit_log_upgrade_torn_tail_and_bounded_cache(self) -> None:
        # Simulate a pre-upgrade store with the legacy monolithic Parquet ledger.
        import json
        import pyarrow as pa
        import pyarrow.parquet as pq
        from orca_layerfs.arrow_store import COMMIT_SCHEMA

        legacy = pa.Table.from_pydict({k: [v] for k, v in {
            "commit_id": "legacy123456", "parent_id": "", "project": "old",
            "branch": "main", "author": "user", "message": "legacy",
            "created_at_ms": 1, "file_count": 0, "logical_bytes": 10,
            "added": 0, "modified": 0, "deleted": 0, "new_blob_bytes": 10,
            "compressed_bytes": 5, "elapsed_ms": 1.0,
        }.items()}, schema=COMMIT_SCHEMA)
        pq.write_table(legacy, str(self.fs.commits_path), compression="zstd")
        self.fs.init_project("demo", self.src_dir)
        self.assertEqual(self.fs.summary()["commit_count"], 2)
        demo_bytes = sum(p.stat().st_size for p in self.src_dir.rglob("*") if p.is_file())
        self.assertEqual(self.fs.summary()["logical_bytes"], legacy["logical_bytes"].to_pylist()[0] + demo_bytes)
        self.assertEqual(len(self.fs.history(limit=10)), 2)

        # A crash can leave a partial final frame; prior commits stay readable.
        with open(self.fs.commit_log_path, "ab") as f:
            f.write(b"\xff\xff\xff\x7ftorn")
        self.assertEqual(len(self.fs.history(limit=10)), 2)

        # HUD cache remains bounded even after the old 200-commit cutoff.
        for i in range(205):
            self.fs._append_commit_row({
                "commit_id": f"cache{i:06d}", "parent_id": "", "project": "demo",
                "branch": "main", "author": "test", "message": "cache",
                "created_at_ms": i + 2, "file_count": 0, "logical_bytes": 0,
                "added": 0, "modified": 0, "deleted": 0, "new_blob_bytes": 0,
                "compressed_bytes": 0, "elapsed_ms": 0.0,
            })
        cache = json.loads(self.fs.commits_cache_path.read_text(encoding="utf-8"))
        self.assertEqual(len(cache), 200)
        self.assertEqual(cache[-1]["id"], "cache000204")
        self.assertEqual(self.fs.summary()["commit_count"], 207)

    def test_bus_cached_tail_survives_compaction_and_legacy_ipc(self) -> None:
        import struct
        import pyarrow as pa
        import pyarrow.ipc as ipc

        bus = ArrowMessageBus(self.store_home)
        for i in range(700):
            bus.post("pi", "all", f"m{i}", team_id="cache")
        bus.compact()
        bus.post("pi", "all", "after-compact", team_id="cache")
        self.assertEqual(bus.recent_fast(1)[0]["body"], "after-compact")
        self.assertEqual(len(bus.read_all(team_id="cache", limit=1000)), 701)

        # Old length-prefixed IPC streams remain readable beside new messages.
        batch = pa.RecordBatch.from_pydict({"msg_id": ["legacy"], "ts_ms": [1]}, schema=pa.schema([
            pa.field("msg_id", pa.string()), pa.field("ts_ms", pa.int64()),
        ]))
        sink = pa.BufferOutputStream()
        with ipc.new_stream(sink, batch.schema) as writer:
            writer.write_batch(batch)
        frame = sink.getvalue().to_pybytes()
        (bus.shards_dir / "legacy.arrowlog").write_bytes(struct.pack("<I", len(frame)) + frame)
        self.assertEqual(bus._decode_ipc_file(bus.shards_dir / "legacy.arrowlog")[0].num_rows, 1)
        bus.close()

    def test_sharded_bus_payload_dedup_and_datafusion_search(self) -> None:
        self.fs.init_project("demo", self.src_dir)
        bus = ArrowMessageBus(self.store_home)
        shared_ctx = ("Shared architectural context for multi-agent Apache DataFusion 55 pipeline. " * 25).strip()
        for i in range(6):
            bus.post(sender=f"pi-{i}", recipient="all", body=shared_ctx, team_id="t-df")
        # All 6 posts deduplicated to 1 ZSTD blob file
        self.assertEqual(len(list(bus.blobs_dir.glob("*.zst"))), 1)
        msgs = bus.read_all(team_id="t-df", limit=10)
        self.assertEqual(len(msgs), 6)
        self.assertEqual(msgs[0]["body"], shared_ctx)

        # Trigram + 64-bit Bloom Arrow Feather index
        idx = ArrowTrigramIndex(self.store_home / "index")
        built = idx.build(roots=[("demo", self.src_dir)], bus_messages=msgs)
        self.assertTrue(built["ok"])
        res = idx.search("DataFusion 55", kind="bus")
        self.assertTrue(res["ok"])
        self.assertGreaterEqual(len(res["hits"]), 1)

        # Apache DataFusion 55 SQL query over commits + bus
        if HAS_DATAFUSION:
            dfe = DataFusionEngine(self.store_home)
            q_bus = dfe.query("SELECT sender, COUNT(*) AS cnt FROM bus WHERE team_id = 't-df' GROUP BY sender ORDER BY sender")
            self.assertTrue(q_bus["ok"])
            self.assertEqual(q_bus["count"], 6)
            q_com = dfe.query("SELECT project, branch, file_count FROM commits WHERE project = 'demo'")
            self.assertTrue(q_com["ok"])
            self.assertGreaterEqual(q_com["count"], 1)


if __name__ == "__main__":
    unittest.main()
