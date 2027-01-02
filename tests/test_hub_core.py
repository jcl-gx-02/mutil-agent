#!/usr/bin/env python3
"""
Core unit & integration tests for Agent Hub v3.4.1 (Python stdlib unittest, zero external deps).
Covers P0/P1 security, concurrency, multi-agent scheduling, Feishu bridge, and HTTP guardrails.
"""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any
from unittest import mock

import db as db_mod
import feishu_bot
import mail_client
import project_ops
import server as server_mod
import workers


class TestHubDB(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "test_hub.db"
        self.db = db_mod.HubDB(self.db_path)
        self.repo = Path(self.tmp.name) / "repo"
        self.repo.mkdir()
        self.proj = self.db.create_project("demo", str(self.repo), str(self.repo), str(self.repo))

    def tearDown(self) -> None:
        self.db._conn.close()
        self.tmp.cleanup()

    def test_schema_version_and_thread_index(self) -> None:
        ver = self.db._conn.execute("PRAGMA user_version;").fetchone()[0]
        self.assertEqual(ver, db_mod.SCHEMA_VERSION)
        idxs = {r[1] for r in self.db._conn.execute("PRAGMA index_list('runs');").fetchall()}
        self.assertIn("idx_runs_proj_thread_time", idxs)

    def test_atomic_relay_hop_guardrail(self) -> None:
        pid = self.proj["id"]
        results: list[tuple[bool, int]] = []
        lock = threading.Lock()

        def worker() -> None:
            res = self.db.try_increment_relay_hop(pid, "room-main", max_hops=3)
            with lock:
                results.append(res)

        threads = [threading.Thread(target=worker) for _ in range(10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        allowed = [r for r in results if r[0]]
        blocked = [r for r in results if not r[0]]
        self.assertEqual(len(allowed), 3)
        self.assertEqual(sorted(r[1] for r in allowed), [1, 2, 3])
        self.assertEqual(len(blocked), 7)
        self.assertEqual(self.db.get_relay_hop(pid, "room-main"), 3)

    def test_upsert_session_resets_turn_count_on_new_sid(self) -> None:
        pid = self.proj["id"]
        self.db.upsert_session(pid, "room-main", "codex-dev", "codex:sid-1", last_msg_id=10)
        self.db.upsert_session(pid, "room-main", "codex-dev", "codex:sid-1", last_msg_id=15)
        s1 = self.db.get_session(pid, "room-main", "codex-dev")
        self.assertIsNotNone(s1)
        assert s1 is not None
        self.assertEqual(s1["turn_count"], 2)

        self.db.upsert_session(pid, "room-main", "codex-dev", "codex:sid-2", last_msg_id=20)
        s2 = self.db.get_session(pid, "room-main", "codex-dev")
        assert s2 is not None
        self.assertEqual(s2["session_id"], "codex:sid-2")
        self.assertEqual(s2["turn_count"], 1)

    def test_list_recent_runs_filtered_by_thread(self) -> None:
        pid = self.proj["id"]
        self.db.insert_run({
            "run_id": "run-old-a",
            "project_id": pid,
            "thread_id": "thread-a",
            "agent": "codex-dev",
            "status": "failed",
            "error": "执行已终止：连续静默无输出超时",
            "started_at": "2027-01-01T00:00:00+00:00",
        })
        for i in range(20):
            self.db.insert_run({
                "run_id": f"run-b-{i:02d}",
                "project_id": pid,
                "thread_id": "thread-b",
                "agent": "codex-dev",
                "status": "completed",
                "started_at": f"2027-01-01T01:{i:02d}:00+00:00",
            })
        runs_a = self.db.list_recent_runs(pid, limit=5, thread_id="thread-a")
        self.assertEqual(len(runs_a), 1)
        self.assertEqual(runs_a[0]["run_id"], "run-old-a")

    def test_atomic_update_app_setting(self) -> None:
        self.db.set_app_setting("k", {"a": 1, "b": 2})
        self.db.update_app_setting("k", lambda cur: {**cur, "a": 10})
        self.assertEqual(self.db.get_app_setting("k"), {"a": 10, "b": 2})

    def test_wal_checkpoint_succeeds(self) -> None:
        self.db.checkpoint()


class TestProjectOpsSecurity(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name) / "proj"
        (self.root / "docs").mkdir(parents=True)
        (self.root / "data").mkdir(parents=True)
        (self.root / "docs" / "guide.md").write_text("# Hello", encoding="utf-8")
        (self.root / ".env").write_text("SECRET=1", encoding="utf-8")
        (self.root / ".env.production").write_text("SECRET=2", encoding="utf-8")
        (self.root / "data" / "hub.db").write_bytes(b"sqlite-secret")
        (self.root / "server.pem").write_text("PRIVATE KEY", encoding="utf-8")
        (self.root / ".npmrc").write_text("//registry/:_authToken=abc", encoding="utf-8")
        self.proj = {
            "id": "p1",
            "repo_path": str(self.root),
            "worktree_codex": str(self.root),
            "worktree_antigravity": str(self.root),
        }

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_sensitive_files_blocked(self) -> None:
        for bad in (".env", ".env.production", "data/hub.db", "server.pem", ".npmrc", "../outside.txt"):
            res = project_ops.read_project_file(self.proj, bad)
            self.assertFalse(res["ok"], f"Expected {bad} to be blocked")

    def test_glob_wildcards_not_expanded(self) -> None:
        res = project_ops.read_project_file(self.proj, "*.md")
        self.assertFalse(res["ok"])

    def test_valid_doc_and_line_anchors(self) -> None:
        res1 = project_ops.read_project_file(self.proj, "docs/guide.md#L1-L5")
        self.assertTrue(res1["ok"])
        self.assertEqual(res1["content"], "# Hello")
        res2 = project_ops.read_project_file(self.proj, "docs/guide.md:10")
        self.assertTrue(res2["ok"])
        res3 = project_ops.read_project_file(self.proj, "guide.md")
        self.assertTrue(res3["ok"])


class TestMailClient(unittest.TestCase):
    def test_rejects_non_http_scheme(self) -> None:
        with self.assertRaises(ValueError):
            mail_client.AgentMailClient("file:///etc/passwd")
        with self.assertRaises(ValueError):
            mail_client.AgentMailClient("ftp://127.0.0.1:8765/mcp/")

    def test_sessions_isolated_by_token(self) -> None:
        client = mail_client.AgentMailClient("http://127.0.0.1:8765/mcp/")
        client._set_session_id("tok-a", "sid-a")
        client._set_session_id("tok-b", "sid-b")
        self.assertEqual(client._get_session_id("tok-a"), "sid-a")
        self.assertEqual(client._get_session_id("tok-b"), "sid-b")

    def test_send_message_disables_blind_retry(self) -> None:
        client = mail_client.AgentMailClient("http://127.0.0.1:8765/mcp/")
        with mock.patch.object(client, "call_tool", return_value={"ok": True}) as m_call:
            client.send_message("proj", "project-owner", ["codex-dev"], "subj", "body", "room-main")
            self.assertEqual(m_call.call_count, 1)
            self.assertFalse(m_call.call_args.kwargs.get("retry_on_error", True))


class TestWorkersLogic(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db = db_mod.HubDB(Path(self.tmp.name) / "w.db")
        self.repo = Path(self.tmp.name) / "repo"
        self.repo.mkdir()
        self.proj = self.db.create_project("demo", str(self.repo), str(self.repo), str(self.repo))

    def tearDown(self) -> None:
        self.db._conn.close()
        self.tmp.cleanup()

    def test_parse_agent_mentions_and_relay_targets(self) -> None:
        self.assertEqual(workers.parse_agent_mentions("@wb @cx 请跟进"), ["workbuddy-pm", "codex-dev"])
        self.assertEqual(workers.parse_agent_mentions("@all 开始", allow_all=True), ["workbuddy-pm", "codex-dev", "antigravity-arch"])
        # Historical [NEEDS-HUMAN] in prose must NOT halt explicit NEXT_HANDOFF
        reply = "上一轮的 [NEEDS-HUMAN] 阻塞已由人类确认解决。\n\n已完成编码并自测通过。\nNEXT_HANDOFF: @antigravity-arch"
        self.assertEqual(workers.parse_relay_targets(reply, "codex-dev"), ["antigravity-arch"])
        # Concluding [NEEDS-HUMAN] MUST halt
        halted = "发现架构冲突，需要人工决策。\n[NEEDS-HUMAN]\nNEXT_HANDOFF: @codex-dev"
        self.assertEqual(workers.parse_relay_targets(halted, "antigravity-arch"), [])
        self.assertEqual(workers.parse_relay_targets("完成。\nNEXT_HANDOFF: NONE", "codex-dev"), [])

    def test_coalescing_merges_recipients_and_resets_human_hop(self) -> None:
        wm = workers.WorkerManager(self.db, None)
        pid = self.proj["id"]
        slot = (pid, "codex-dev")
        # Simulate an active running job so enqueued jobs remain queued
        wm._running[slot] = {"run_id": "busy"}
        r1 = wm.enqueue(self.proj, "codex-dev", "room-main", "relay-1", ["codex-dev"], trigger_source="relay", relay_hop=3)
        r2 = wm.enqueue(self.proj, "codex-dev", "room-main", "human-2", ["codex-dev", "antigravity-arch"], trigger_source="human", relay_hop=0)
        self.assertTrue(r2["coalesced"])
        self.assertEqual(r1["run_id"], r2["run_id"])
        job = wm._live_by_id[r1["run_id"]]
        self.assertEqual(job["trigger_source"], "human")
        self.assertEqual(job["relay_hop"], 0)
        self.assertIn("antigravity-arch", job["recipients_in_thread"])

    def test_wave_id_exposed_and_peer_handoff_preserved(self) -> None:
        wm = workers.WorkerManager(self.db, None)
        pid = self.proj["id"]
        wid = wm.create_wave(pid, "room-main", ["workbuddy-pm", "codex-dev"])
        assert wid is not None

        job_wb = {"run_id": "r1", "project_id": pid, "thread_id": "room-main", "agent": "workbuddy-pm", "status": "running", "trigger_source": "human", "relay_hop": 0, "wave_ids": [wid], "command_preview": "", "prompt_summary": "", "output_tail": "", "started_at": db_mod.utc_now(), "started_epoch": 0.0, "wall_started_epoch": 0.0, "last_activity_epoch": 0.0}
        wm._live_by_id["r1"] = job_wb
        active = wm.get_active_runs(pid)
        self.assertEqual(active[0]["wave_id"], wid)

        # Agent A finishes while Agent B is still pending, and hands off to Agent B!
        with mock.patch.object(wm, "_trigger_relay_targets") as m_relay:
            wm._handle_wave_and_relay(self.proj, job_wb, "workbuddy-pm", "room-main", "文档完成。\nNEXT_HANDOFF: @codex-dev", 10)
            self.assertEqual(m_relay.call_count, 0)  # still waiting for codex-dev
            job_cx = {"run_id": "r2", "wave_ids": [wid]}
            wm._handle_wave_and_relay(self.proj, job_cx, "codex-dev", "room-main", "基础脚手架完成。\nNEXT_HANDOFF: NONE", 12)
            self.assertEqual(m_relay.call_count, 1)
            self.assertIn("codex-dev", m_relay.call_args.args[3])

    def test_log_buffer_bounded(self) -> None:
        wm = workers.WorkerManager(self.db, None)
        job: dict[str, Any] = {}
        for _ in range(40):
            wm._append_log_chunk_locked(job, "A" * 10_000)
        self.assertLessEqual(job["log_chars"], workers.MAX_LIVE_LOG_CHARS)

    def test_mail_failure_preserves_completed_run(self) -> None:
        fake_mail = mock.MagicMock()
        fake_mail.fetch_project_messages.return_value = ([], None)
        fake_mail.send_message.side_effect = RuntimeError("Agent Mail temporary 503")
        wm = workers.WorkerManager(self.db, fake_mail)
        pid = self.proj["id"]
        job: dict[str, Any] = {
            "run_id": "run-mail-fail",
            "project_id": pid,
            "thread_id": "room-main",
            "agent": "codex-dev",
            "status": "running",
            "trigger_source": "human",
            "relay_hop": 0,
            "wave_ids": [],
            "instruction": "do work",
            "recipients_in_thread": ["codex-dev"],
            "command_preview": "",
            "prompt_summary": "do work",
            "output_tail": "",
            "log_chunks": [],
            "started_at": db_mod.utc_now(),
            "started_epoch": 1.0,
            "wall_started_epoch": 1.0,
            "last_activity_epoch": 1.0,
        }
        self.db.insert_run(job)
        wm._live_by_id["run-mail-fail"] = job

        fake_exec = {
            "rc": 0,
            "engine": "codex",
            "timeout_kind": None,
            "circuit_broken": False,
            "total_tokens": 100,
            "max_step": 1,
            "final_reply": "重要交付成果\nNEXT_HANDOFF: NONE",
            "attempt_log": "ok",
            "full_log": "ok",
            "used_raw_log_fallback": False,
            "session_id": None,
        }
        with mock.patch.object(wm, "_execute_cli_once", return_value=fake_exec), mock.patch.object(workers, "resolve_executable", return_value="codex"):
            wm._run_worker((pid, "codex-dev"), job)

        detail = self.db.get_run_detail("run-mail-fail")
        assert detail is not None
        self.assertEqual(detail["status"], "completed")
        self.assertIn("重要交付成果", detail["final_reply"])


class TestFeishuBridgeSecurity(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db = db_mod.HubDB(Path(self.tmp.name) / "f.db")
        self.repo_a = Path(self.tmp.name) / "proj-a"
        self.repo_b = Path(self.tmp.name) / "proj-b"
        self.repo_a.mkdir()
        self.repo_b.mkdir()
        self.proj_a = self.db.create_project("ProjA", str(self.repo_a), str(self.repo_a), str(self.repo_a))
        self.proj_b = self.db.create_project("ProjB", str(self.repo_b), str(self.repo_b), str(self.repo_b))
        self.wm = mock.MagicMock()
        self.wm.suggest_resume.return_value = {
            "diagnosis": "diag",
            "suggestions": [{"label": "continue B", "targets": ["codex-dev"], "prompt": "go B"}],
        }
        self.wm.enqueue_batch.return_value = [{"agent": "codex-dev", "coalesced": False}]
        self.bridge = feishu_bot.FeishuBridge(self.db, None, self.wm, mock.MagicMock())
        self.sent_msgs: list[tuple[str, str]] = []

        def _fake_send_text(open_id: str, text: str) -> tuple[bool, str]:
            self.sent_msgs.append((open_id, text))
            return True, "ok"

        def _fake_send_card(open_id: str, title: str, markdown_body: str, template: str = "blue") -> tuple[bool, str]:
            self.sent_msgs.append((open_id, f"{title}: {markdown_body}"))
            return True, "ok"

        self.bridge.send_text = _fake_send_text  # type: ignore[method-assign]
        self.bridge.send_card = _fake_send_card  # type: ignore[method-assign]

    def tearDown(self) -> None:
        self.db._conn.close()
        self.tmp.cleanup()

    def test_bind_requires_valid_one_time_code(self) -> None:
        status = self.bridge.get_public_status()
        code = status["bind_code"]
        self.assertEqual(len(code), 6)

        # Bare /bind without code must fail
        self.bridge._handle_owner_command("ou_attacker", "/bind")
        self.assertEqual(self.bridge.get_config()["allowed_open_id"], "")

        # Wrong code must fail
        self.bridge._handle_owner_command("ou_attacker", "/bind 000000")
        self.assertEqual(self.bridge.get_config()["allowed_open_id"], "")

        # Correct code binds owner
        self.bridge._handle_owner_command("ou_owner", f"/bind {code}")
        self.assertEqual(self.bridge.get_config()["allowed_open_id"], "ou_owner")

        # Subsequent bind by another user is blocked
        self.bridge._handle_owner_command("ou_attacker", f"/bind {code}")
        self.assertEqual(self.bridge.get_config()["allowed_open_id"], "ou_owner")

    def test_background_push_does_not_hijack_active_project(self) -> None:
        self.db.set_app_setting("feishu", {**feishu_bot.DEFAULT_FEISHU_CFG, "enabled": True, "allowed_open_id": "ou_owner"})
        self.bridge._set_runtime_pointer(project_id=self.proj_a["id"], thread_id="room-main")

        # Background interrupt from Project B pushes notification
        self.bridge._push_event_async(self.proj_b["id"], "interrupted", "task-b", {"reason": "timeout", "agent": "codex-dev"})

        # Active pointer must STILL remain Project A!
        self.assertEqual(self.bridge.get_config()["active_project_id"], self.proj_a["id"])
        self.assertEqual(self.bridge.get_config()["active_thread_id"], "room-main")

        # Yet replying "1" executes the pushed suggestion on Project B safely
        self.bridge._handle_owner_command("ou_owner", "1")
        self.assertEqual(self.wm.enqueue_batch.call_count, 1)
        self.assertEqual(self.wm.enqueue_batch.call_args.args[0]["id"], self.proj_b["id"])


class TestServerSecurityHeadersAndCSRF(unittest.TestCase):
    def setUp(self) -> None:
        self.httpd = server_mod.QuietThreadingHTTPServer(("127.0.0.1", 0), server_mod.HubV3Handler)
        self.port = self.httpd.server_address[1]
        self.base = f"http://127.0.0.1:{self.port}"
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()

    def test_index_injects_csrf_token_and_security_headers(self) -> None:
        with urllib.request.urlopen(f"{self.base}/", timeout=5) as resp:
            html = resp.read().decode("utf-8")
            self.assertIn(f'<meta name="hub-token" content="{server_mod.HUB_CSRF_TOKEN}" />', html)
            self.assertEqual(resp.headers.get("X-Frame-Options"), "DENY")
            self.assertEqual(resp.headers.get("X-Content-Type-Options"), "nosniff")

    def test_post_rejects_missing_token_cross_origin_and_text_plain(self) -> None:
        # 1) Missing X-Hub-Token -> 403
        req1 = urllib.request.Request(
            f"{self.base}/api/feishu/test",
            data=b"{}",
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with self.assertRaises(urllib.error.HTTPError) as ctx1:
            urllib.request.urlopen(req1, timeout=5)
        self.assertEqual(ctx1.exception.code, 403)

        # 2) Cross-origin Origin header -> 403
        req2 = urllib.request.Request(
            f"{self.base}/api/feishu/test",
            data=b"{}",
            headers={
                "Content-Type": "application/json",
                "X-Hub-Token": server_mod.HUB_CSRF_TOKEN,
                "Origin": "https://evil.example",
            },
            method="POST",
        )
        with self.assertRaises(urllib.error.HTTPError) as ctx2:
            urllib.request.urlopen(req2, timeout=5)
        self.assertEqual(ctx2.exception.code, 403)

        # 3) Non-JSON Content-Type -> 415
        req3 = urllib.request.Request(
            f"{self.base}/api/feishu/test",
            data=b"{}",
            headers={
                "Content-Type": "text/plain",
                "X-Hub-Token": server_mod.HUB_CSRF_TOKEN,
            },
            method="POST",
        )
        with self.assertRaises(urllib.error.HTTPError) as ctx3:
            urllib.request.urlopen(req3, timeout=5)
        self.assertEqual(ctx3.exception.code, 415)

        # 4) Valid token + JSON -> 200
        req4 = urllib.request.Request(
            f"{self.base}/api/feishu/test",
            data=b"{}",
            headers={
                "Content-Type": "application/json",
                "X-Hub-Token": server_mod.HUB_CSRF_TOKEN,
            },
            method="POST",
        )
        with urllib.request.urlopen(req4, timeout=5) as resp4:
            self.assertEqual(resp4.status, 200)
            payload = json.loads(resp4.read().decode("utf-8"))
            self.assertIn("ok", payload)

    def test_system_shutdown_requires_token_and_stops_workers(self) -> None:
        # Missing token must be rejected
        req_no_tok = urllib.request.Request(
            f"{self.base}/api/system/shutdown",
            data=b"{}",
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            urllib.request.urlopen(req_no_tok, timeout=5)
        self.assertEqual(ctx.exception.code, 403)

        # Valid token stops workers, closes SSE, stops Feishu, checkpoints DB, and triggers server.shutdown
        with (
            mock.patch.object(server_mod.WORKERS, "stop_all", return_value=["run-1"]) as m_stop_w,
            mock.patch.object(server_mod.EVENTS, "close_all") as m_close_ev,
            mock.patch.object(server_mod.FEISHU, "stop") as m_stop_fs,
            mock.patch.object(server_mod.DB, "checkpoint") as m_ckpt,
        ):
            req_ok = urllib.request.Request(
                f"{self.base}/api/system/shutdown",
                data=b"{}",
                headers={
                    "Content-Type": "application/json",
                    "X-Hub-Token": server_mod.HUB_CSRF_TOKEN,
                },
                method="POST",
            )
            with urllib.request.urlopen(req_ok, timeout=5) as resp:
                self.assertEqual(resp.status, 200)
                data = json.loads(resp.read().decode("utf-8"))
                self.assertTrue(data["ok"])
                self.assertEqual(data["stopped_runs"], ["run-1"])
            m_stop_w.assert_called_once()
            m_close_ev.assert_called_once()
            m_stop_fs.assert_called_once()
            m_ckpt.assert_called_once()
            self.thread.join(timeout=3.0)
            self.assertFalse(self.thread.is_alive())


if __name__ == "__main__":
    unittest.main()
