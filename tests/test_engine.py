"""End-to-end tests for ArrowLayerFS (Apache Arrow IPC + Parquet + ZSTD) and ArrowTelemetry."""

from __future__ import annotations

import shutil
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from orca_layerfs.arrow_store import ArrowLayerFS
from orca_layerfs.bus import ArrowMessageBus
from orca_layerfs.dispatcher import build_fast_plan, extract_subtasks, render_agent_brief
from orca_layerfs.telemetry import ArrowTelemetry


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


if __name__ == "__main__":
    unittest.main()
