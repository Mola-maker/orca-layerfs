"""tmux server ownership: proot --kill-on-exit must not take every session down."""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from orca_layerfs.orchestrator import OrcaOrchestrator
from orca_layerfs.tmux_host import (
    BUS_NAME,
    forget_live,
    owner_is_stable,
    read_live_state,
    remember_live,
    restore_candidates,
    service_file_text,
)


class TestTmuxOwner(unittest.TestCase):
    def test_untraced_server_is_stable(self) -> None:
        self.assertTrue(owner_is_stable(0, 7250))
        self.assertTrue(owner_is_stable(0, 0))
        self.assertTrue(owner_is_stable(0, None))

    def test_server_traced_by_session_bus_is_stable(self) -> None:
        self.assertTrue(owner_is_stable(7250, 7250))

    def test_server_traced_by_another_proot_dies_with_that_proot(self) -> None:
        self.assertFalse(owner_is_stable(1810, 7250))
        self.assertFalse(owner_is_stable(1810, 0))
        self.assertFalse(owner_is_stable(1810, None))
        self.assertFalse(owner_is_stable(None, 7250))

    def test_service_file_names_the_keeper(self) -> None:
        text = service_file_text("/root/orca-layerfs/bin/orca-tmux-keeper")
        self.assertIn(f"Name={BUS_NAME}", text)
        self.assertIn("Exec=/root/orca-layerfs/bin/orca-tmux-keeper\n", text)

    def test_maintain_server_does_not_fork_when_already_up(self) -> None:
        from orca_layerfs.tmux_host import maintain_server
        with (
            mock.patch("orca_layerfs.tmux_host.default_tmux_server_pid", return_value=1234),
            mock.patch("orca_layerfs.tmux_host._socket_connects", return_value=True),
            mock.patch("orca_layerfs.tmux_host.subprocess.run") as sp_run,
        ):
            out = maintain_server()
        self.assertEqual(out["action"], "kept")
        sp_run.assert_not_called()


class TestResumeReusesSession(unittest.TestCase):
    def test_resume_reuses_latest_iso_and_continues(self) -> None:
        home = Path(tempfile.mkdtemp(prefix="orca-resume-"))
        orca = OrcaOrchestrator(home)
        orca._write_meta(
            {
                "orca-old": {
                    "agent": "kimi",
                    "project": "p",
                    "branch": "t-kimi",
                    "created_at_ms": 1,
                    "team_id": "t1",
                    "role": "UI",
                    "task_id": "T3",
                    "task": "old",
                },
                "orca-new": {
                    "agent": "kimi",
                    "project": "p",
                    "branch": "t-kimi",
                    "created_at_ms": 5,
                    "team_id": "t1",
                    "role": "UI-INTEGRATION",
                    "task_id": "T3",
                    "task": "later",
                },
            }
        )
        with (
            mock.patch.object(orca, "list_sessions", return_value=[]),
            mock.patch.object(
                orca,
                "spawn",
                return_value={"ok": True, "session": "orca-new", "agent": "kimi"},
            ) as spawned,
        ):
            out = orca.resume_branch("p", "t-kimi")
        self.assertEqual(out["mode"], "resumed")
        self.assertEqual(out["session"], "orca-new")
        kwargs = spawned.call_args.kwargs
        self.assertEqual(kwargs["session_override"], "orca-new")
        self.assertEqual(kwargs["team_id"], "t1")
        self.assertEqual(kwargs["role"], "UI-INTEGRATION")
        self.assertEqual(kwargs["task_id"], "T3")
        self.assertIn("--yolo -c", kwargs["resume_cmd"])
        self.assertIn("|| exec", kwargs["resume_cmd"])

    def test_resume_inherits_team_from_older_record(self) -> None:
        home = Path(tempfile.mkdtemp(prefix="orca-resume-team-"))
        orca = OrcaOrchestrator(home)
        orca._write_meta(
            {
                "orca-team": {
                    "agent": "grok",
                    "project": "p",
                    "branch": "t-grok",
                    "created_at_ms": 1,
                    "team_id": "t-8311",
                    "role": "REVIEW-DOCS",
                    "task_id": "T2",
                },
                "orca-later": {
                    "agent": "grok",
                    "project": "p",
                    "branch": "t-grok",
                    "created_at_ms": 9,
                    "team_id": "",
                    "role": "",
                    "task_id": "",
                },
            }
        )
        with (
            mock.patch.object(orca, "list_sessions", return_value=[]),
            mock.patch.object(
                orca,
                "spawn",
                return_value={"ok": True, "session": "orca-later", "agent": "grok"},
            ) as spawned,
        ):
            orca.resume_branch("p", "t-grok", agent="grok")
        kwargs = spawned.call_args.kwargs
        self.assertEqual(kwargs["session_override"], "orca-later")
        self.assertEqual(kwargs["team_id"], "t-8311")
        self.assertEqual(kwargs["role"], "REVIEW-DOCS")
        self.assertEqual(kwargs["task_id"], "T2")


class TestLiveSet(unittest.TestCase):
    def test_restore_skips_history_that_was_not_on_the_server(self) -> None:
        missing, backoff = restore_candidates(["orca-live"], {"orca-live", "orca-old"}, set())
        self.assertEqual(missing, ["orca-live"])
        self.assertFalse(backoff)

    def test_backoff_holds_a_failed_spawn(self) -> None:
        missing, backoff = restore_candidates(
            ["orca-live"],
            {"orca-live"},
            set(),
            retry_after_ms=5_000,
            now_ms=1_000,
        )
        self.assertEqual(missing, [])
        self.assertTrue(backoff)

    def test_running_session_is_left_alone(self) -> None:
        missing, backoff = restore_candidates(["orca-live"], {"orca-live"}, {"orca-live"})
        self.assertEqual(missing, [])
        self.assertFalse(backoff)

    def test_remember_and_forget_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "tmux-live.json"
            with mock.patch("orca_layerfs.tmux_host.live_set_path", return_value=path):
                remember_live("orca-a")
                remember_live("orca-b")
                remember_live("orca-a")
                forget_live("orca-a")
                self.assertEqual(read_live_state()["sessions"], ["orca-b"])


class TestHealRestoresOnlyLiveSet(unittest.TestCase):
    def test_dead_server_does_not_wipe_the_live_set(self) -> None:
        home = Path(tempfile.mkdtemp(prefix="orca-live-"))
        orca = OrcaOrchestrator(home)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "tmux-live.json"
            with mock.patch("orca_layerfs.tmux_host.live_set_path", return_value=path):
                remember_live("orca-live")
                with mock.patch("orca_layerfs.tmux_host.default_tmux_server_pid", return_value=None):
                    orca._record_running_sessions([])
                self.assertEqual(read_live_state()["sessions"], ["orca-live"])

    def test_heal_recreates_recorded_sessions_only(self) -> None:
        home = Path(tempfile.mkdtemp(prefix="orca-heal-"))
        orca = OrcaOrchestrator(home)
        orca._write_meta(
            {
                "orca-live": {
                    "agent": "kimi",
                    "project": "p",
                    "branch": "t-kimi",
                    "team_id": "t-8311",
                    "role": "UI-INTEGRATION",
                    "task_id": "T3",
                    "task": "keep me",
                    "created_at_ms": 5,
                },
                "orca-old": {
                    "agent": "pi",
                    "project": "p",
                    "branch": "old",
                    "team_id": "t-8311",
                    "role": "PERF-OPT",
                    "task_id": "T1",
                },
            }
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "tmux-live.json"
            with (
                mock.patch("orca_layerfs.tmux_host.live_set_path", return_value=path),
                mock.patch("orca_layerfs.tmux_host.server_is_stable", return_value=False),
                mock.patch("orca_layerfs.tmux_host.default_tmux_server_pid", return_value=None),
                mock.patch("orca_layerfs.tmux_host._session_names", return_value=[]),
                mock.patch("orca_layerfs.tmux_host.ensure_server", return_value={"ok": True, "mode": "keeper"}) as ensured,
                mock.patch.object(orca, "spawn", return_value={"ok": True, "session": "orca-live"}) as spawned,
            ):
                remember_live("orca-live")
                out = orca._heal_tmux()
        self.assertEqual(out["mode"], "revived")
        self.assertEqual(out["restored"], ["orca-live"])
        ensured.assert_called_once()
        spawned.assert_called_once()
        self.assertEqual(spawned.call_args.kwargs["session_override"], "orca-live")
        self.assertEqual(spawned.call_args.kwargs["task"], "")
        self.assertIn("--yolo -c", spawned.call_args.kwargs["resume_cmd"])


class TestResumePreservesWorkspace(unittest.TestCase):
    def test_index_only_dirt_is_not_a_write(self) -> None:
        home = Path(tempfile.mkdtemp(prefix="orca-preserve-"))
        orca = OrcaOrchestrator(home)
        orca.store.diff_workspace = lambda project, branch: {
            "dirty": 1,
            "added": [],
            "modified": [".git/index"],
            "deleted": [],
        }

        def checkpoint(*_a, **_k):
            raise AssertionError("should not checkpoint")

        orca.store.checkpoint = checkpoint
        self.assertIsNone(orca._preserve_dirty_workspace("p", "b", author="kimi"))

    def test_source_edits_are_checkpointed(self) -> None:
        home = Path(tempfile.mkdtemp(prefix="orca-preserve-"))
        orca = OrcaOrchestrator(home)
        orca.store.diff_workspace = lambda project, branch: {
            "dirty": 2,
            "added": ["widgets/converge.owl"],
            "modified": [".git/index"],
            "deleted": [],
        }
        seen: dict[str, object] = {}

        def checkpoint(project, branch, message="", author="agent"):
            seen["message"] = message
            seen["author"] = author
            return {"ok": True, "commit": "abc", "unchanged": False}

        orca.store.checkpoint = checkpoint
        saved = orca._preserve_dirty_workspace("p", "b", author="kimi")
        self.assertIsNotNone(saved)
        assert saved is not None
        self.assertEqual(saved["commit"], "abc")
        self.assertEqual(saved["preserved"], ["widgets/converge.owl"])
        self.assertEqual(seen["author"], "kimi")
        self.assertEqual(seen["message"], "checkpoint uncommitted workspace")


if __name__ == "__main__":
    unittest.main()
