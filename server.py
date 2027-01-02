#!/usr/bin/env python3
"""
Agent Hub v3 — Multi-Project Multi-Agent Collaboration Control Center
Features:
  - Multi-project workspace registry + 1-click new/import project wizard
  - 3-tier navigation (Projects -> Group Channels + Collapsible Beads Task Threads)
  - Queue coalescing + late context binding + dual timeout (idle + max)
  - Smart Resume Suggester (auto-diagnosis + clickable composer auto-fill + optional AI refinement)
  - SQLite full terminal log persistence + SSE real-time push
"""

from __future__ import annotations

import json
import mimetypes
import os
import queue
import sys
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from db import HubDB, HUB_ROOT, ROLE_PRESETS, build_roles_from_preset
from feishu_bot import FeishuBridge
from mail_client import AgentMailClient, resolve_token
from project_ops import (
    AGENTS_META,
    ENGINE_META,
    bootstrap_new_project,
    detect_worktree_paths,
    get_beads_issues,
    get_project_worktrees,
    get_worktree_diff,
    invalidate_project_caches,
    list_project_docs,
    load_antigravity_models,
    load_codebuddy_models,
    load_codex_models,
    read_project_file,
    resolve_executable,
    run_cmd_capture,
)
from workers import WorkerManager

STATIC_DIR = HUB_ROOT / "static"


class EventHub:
    """Lightweight SSE pub/sub broadcaster per project."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._subs: dict[str, list[queue.Queue[dict[str, Any]]]] = {}

    def subscribe(self, project_id: str) -> queue.Queue[dict[str, Any]]:
        q: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=64)
        with self._lock:
            self._subs.setdefault(project_id, []).append(q)
        return q

    def unsubscribe(self, project_id: str, q: queue.Queue[dict[str, Any]]) -> None:
        with self._lock:
            lst = self._subs.get(project_id, [])
            if q in lst:
                lst.remove(q)

    def publish(self, project_id: str, event: dict[str, Any]) -> None:
        with self._lock:
            targets = list(self._subs.get(project_id, []))
        for q in targets:
            try:
                q.put_nowait(event)
            except queue.Full:
                try:
                    q.get_nowait()
                    q.put_nowait(event)
                except Exception:
                    pass


DB = HubDB()
MAIL = AgentMailClient()
EVENTS = EventHub()
WORKERS = WorkerManager(DB, MAIL, on_event=EVENTS.publish)
FEISHU = FeishuBridge(DB, MAIL, WORKERS, EVENTS)
WORKERS.on_notify = FEISHU.notify_event


def seed_project_from_env() -> None:
    """Optionally register an initial project via HUB_SEED_PROJECT on first boot."""
    if DB.list_projects(include_archived=True):
        return
    seed_path = os.environ.get("HUB_SEED_PROJECT", "").strip()
    if not seed_path:
        return
    repo = Path(seed_path)
    if repo.exists():
        wt_cx, wt_ag = detect_worktree_paths(str(repo))
        DB.create_project(
            name=repo.name,
            repo_path=str(repo),
            worktree_codex=wt_cx,
            worktree_antigravity=wt_ag,
            project_key=str(repo),
        )


def classify_threads(
    project: dict[str, Any],
    messages: list[dict[str, Any]],
    beads: list[dict[str, Any]],
) -> dict[str, Any]:
    """Separate clean Group Channels from collapsible Beads Task Threads."""
    pid = project["id"]
    beads_by_id = {str(b.get("id")): b for b in beads if b.get("id")}
    saved_channels = DB.list_channels(pid)

    msg_counts: dict[str, int] = {}
    last_ts: dict[str, str] = {}
    for m in messages:
        tid = (m.get("thread_id") or "room-main").strip() or "room-main"
        msg_counts[tid] = msg_counts.get(tid, 0) + 1
        ts = str(m.get("created_ts") or "")
        if ts >= last_ts.get(tid, ""):
            last_ts[tid] = ts

    group_channels: list[dict[str, Any]] = []
    task_threads: list[dict[str, Any]] = []
    seen: set[str] = set()

    # 1. Saved explicit channels
    for ch in saved_channels:
        tid = ch["thread_id"]
        seen.add(tid)
        item = {
            "thread_id": tid,
            "title": ch["title"],
            "kind": ch["kind"],
            "pinned": bool(ch["pinned"]),
            "count": msg_counts.get(tid, 0),
            "last_ts": last_ts.get(tid, ch["created_at"]),
            "task_status": beads_by_id[tid].get("status") if tid in beads_by_id else None,
        }
        if ch["kind"] == "task" or tid in beads_by_id:
            task_threads.append(item)
        else:
            group_channels.append(item)

    # 2. Discovered threads from Agent Mail messages
    for tid, cnt in msg_counts.items():
        if tid in seen:
            continue
        seen.add(tid)
        if tid in beads_by_id:
            b = beads_by_id[tid]
            task_threads.append(
                {
                    "thread_id": tid,
                    "title": b.get("title") or tid,
                    "kind": "task",
                    "pinned": False,
                    "count": cnt,
                    "last_ts": last_ts.get(tid, ""),
                    "task_status": b.get("status", "open"),
                    "assignee": b.get("assignee"),
                }
            )
        else:
            group_channels.append(
                {
                    "thread_id": tid,
                    "title": tid,
                    "kind": "group",
                    "pinned": tid == "room-main",
                    "count": cnt,
                    "last_ts": last_ts.get(tid, ""),
                    "task_status": None,
                }
            )

    group_channels.sort(key=lambda c: (0 if c["thread_id"] == "room-main" else (1 if c["pinned"] else 2), -c["count"], c["thread_id"]))
    task_threads.sort(key=lambda c: (0 if c.get("task_status") == "in_progress" else (1 if c.get("task_status") == "open" else 2), c.get("last_ts", "")), reverse=False)
    return {"groups": group_channels, "tasks": task_threads}


class QuietThreadingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True

    def handle_error(self, request: Any, client_address: Any) -> None:
        exc_type = sys.exc_info()[0]
        if exc_type in (ConnectionResetError, ConnectionAbortedError, BrokenPipeError):
            return
        super().handle_error(request, client_address)


class HubV3Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:
        msg = args[0] if args else ""
        if "/state" in msg or "/events" in msg or "/log" in msg:
            return
        sys.stderr.write(f"[Hub v3] {self.address_string()} - {format % args}\n")

    def _send_json(self, obj: Any, status: int = 200) -> None:
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)
        except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError):
            pass

    def _send_static(self, rel_path: str) -> None:
        static_root = STATIC_DIR.resolve()
        target = (static_root / rel_path.lstrip("/")).resolve()
        if not target.is_relative_to(static_root) or not target.is_file():
            self._send_json({"error": "Not found"}, 404)
            return
        ctype, _ = mimetypes.guess_type(str(target))
        ctype = ctype or "application/octet-stream"
        is_text = ctype.startswith("text/") or ctype in ("application/javascript", "application/json", "image/svg+xml")
        data = target.read_bytes()
        try:
            self.send_response(200)
            self.send_header("Content-Type", f"{ctype}; charset=utf-8" if is_text else ctype)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            self.wfile.write(data)
        except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError):
            pass

    def _read_json(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0") or "0")
        raw = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
        return json.loads(raw) if raw.strip() else {}

    def _serve_sse(self, project_id: str) -> None:
        q = EVENTS.subscribe(project_id)
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.end_headers()
            self.wfile.write(b"event: hello\ndata: {\"ok\":true}\n\n")
            self.wfile.flush()

            while True:
                try:
                    ev = q.get(timeout=12.0)
                    payload = f"event: update\ndata: {json.dumps(ev, ensure_ascii=False)}\n\n".encode("utf-8")
                    self.wfile.write(payload)
                    self.wfile.flush()
                except queue.Empty:
                    self.wfile.write(b": ping\n\n")
                    self.wfile.flush()
        except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError, OSError):
            pass
        finally:
            EVENTS.unsubscribe(project_id, q)

    def do_GET(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        qs = parse_qs(parsed.query)

        if path in ("/", "/index.html"):
            self._send_static("index.html")
            return
        if path.startswith("/static/"):
            self._send_static(path[len("/static/") :])
            return

        if path == "/api/meta":
            cb_models = load_codebuddy_models()
            cx_models = load_codex_models()
            ag_models = load_antigravity_models()
            cli_avail = {
                "codebuddy": bool(resolve_executable("codebuddy")),
                "codex": bool(resolve_executable("codex")),
                "agy": bool(resolve_executable("agy")),
                "bd": bool(resolve_executable("bd")),
            }
            engines_list = [
                {**meta_item, "available": cli_avail.get(eid, False)}
                for eid, meta_item in ENGINE_META.items()
            ]
            self._send_json(
                {
                    "version": "3.4.0",
                    "agents": AGENTS_META,
                    "role_presets": ROLE_PRESETS,
                    "engines": engines_list,
                    "models": {
                        "workbuddy": cb_models,
                        "codebuddy": cb_models,
                        "codex": cx_models,
                        "antigravity": ag_models,
                        "agy": ag_models,
                    },
                    "cli_available": cli_avail,
                    "feishu": FEISHU.get_public_status(),
                    "mail_base_url": MAIL.url.split("/mcp")[0],
                    "projects": DB.list_projects(),
                }
            )
            return

        if path == "/api/feishu/status":
            self._send_json(FEISHU.get_public_status())
            return

        if path == "/api/projects":
            self._send_json({"ok": True, "projects": DB.list_projects()})
            return

        parts = [p for p in path.split("/") if p]
        # /api/runs/<run_id>/log
        if len(parts) == 4 and parts[0] == "api" and parts[1] == "runs" and parts[3] == "log":
            detail = WORKERS.get_live_log(parts[2])
            if not detail:
                self._send_json({"error": "运行记录不存在"}, 404)
                return
            self._send_json({"ok": True, "run": detail})
            return

        # /api/projects/<pid>/...
        if len(parts) >= 4 and parts[0] == "api" and parts[1] == "projects":
            pid = parts[2]
            proj = DB.get_project(pid)
            if not proj:
                self._send_json({"error": "项目不存在"}, 404)
                return

            sub = parts[3]
            if sub == "events":
                self._serve_sse(pid)
                return

            if sub == "state":
                force = (qs.get("force", ["0"])[0] == "1")
                thread_filter = qs.get("thread_id", [""])[0].strip()
                mail_ok = MAIL.check_health()
                messages, mail_err = (
                    MAIL.fetch_project_messages(proj["project_key"], repo_path=proj["repo_path"], force=force)
                    if mail_ok
                    else ([], "Agent Mail (:8765) 离线")
                )
                beads, beads_err = get_beads_issues(proj, force=force)
                worktrees = get_project_worktrees(proj, force=force)
                channels = classify_threads(proj, messages, beads)

                filtered_msgs = (
                    [m for m in messages if (m.get("thread_id") or "room-main") == thread_filter]
                    if thread_filter
                    else messages
                )
                tok = resolve_token(proj["repo_path"])
                mail_ui = MAIL.url.split("/mcp")[0] + "/mail" + (f"?token={tok}" if tok else "")

                self._send_json(
                    {
                        "ok": True,
                        "timestamp": datetime.now(timezone.utc).isoformat(),
                        "project": proj,
                        "health": {
                            "agent_mail": mail_ok,
                            "mail_error": mail_err,
                            "beads_error": beads_err,
                        },
                        "mail_ui_url": mail_ui,
                        "channels": channels,
                        "messages": filtered_msgs,
                        "total_messages": len(messages),
                        "beads": beads,
                        "worktrees": worktrees,
                        "active_runs": WORKERS.get_active_runs(pid),
                        "recent_runs": DB.list_recent_runs(pid, limit=30),
                        "relay_counts": DB.get_relay_counts(pid),
                        "sessions": DB.list_thread_sessions(pid, thread_filter or "room-main"),
                    }
                )
                return

            if sub == "worktrees" and len(parts) == 6 and parts[5] == "diff":
                self._send_json(get_worktree_diff(proj, parts[4]))
                return

            if sub == "file":
                raw_path = qs.get("path", [""])[0]
                wt = qs.get("wt", ["auto"])[0]
                res = read_project_file(proj, raw_path, preferred_wt=wt)
                self._send_json(res, status=200 if res.get("ok") else 404)
                return

            if sub == "files":
                self._send_json({"ok": True, "files": list_project_docs(proj)})
                return

        self._send_json({"error": "Not found"}, 404)

    def do_POST(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        try:
            body = self._read_json()
        except Exception as e:
            self._send_json({"error": f"Invalid JSON: {e}"}, 400)
            return

        # Project creation / import
        if path == "/api/projects/import":
            repo_path = (body.get("repo_path") or "").strip()
            name = (body.get("name") or "").strip()
            preset = (body.get("preset") or "software_dev").strip()
            ensure_mail = bool(body.get("ensure_mail", False))
            if not repo_path or not Path(repo_path).exists():
                self._send_json({"error": "目标项目目录不存在"}, 400)
                return
            repo = Path(repo_path).resolve()
            wt_cx = (body.get("worktree_codex") or "").strip()
            wt_ag = (body.get("worktree_antigravity") or "").strip()
            det_cx, det_ag = detect_worktree_paths(str(repo))
            # If sibling worktrees don't exist, default to shared repo_path (lightweight friendly)
            final_cx = wt_cx or (det_cx if Path(det_cx).exists() else str(repo))
            final_ag = wt_ag or (det_ag if Path(det_ag).exists() else str(repo))
            proj = DB.create_project(
                name=name or repo.name,
                repo_path=str(repo),
                worktree_codex=final_cx,
                worktree_antigravity=final_ag,
                project_key=str(repo),
                settings={"roles": build_roles_from_preset(preset)},
            )
            if ensure_mail and MAIL.check_health():
                try:
                    MAIL.ensure_project_and_agents(proj["project_key"], repo_path=proj["repo_path"])
                except Exception:
                    pass
            self._send_json({"ok": True, "project": proj})
            return

        if path == "/api/feishu/config":
            status = FEISHU.update_config(body)
            self._send_json(status)
            return

        if path == "/api/feishu/test":
            self._send_json(FEISHU.send_test_message())
            return

        if path == "/api/projects/create":
            name = (body.get("name") or "").strip()
            parent_dir = (body.get("parent_dir") or str(Path.home() / "projects")).strip()
            preset = (body.get("preset") or "software_dev").strip()
            lightweight = bool(body.get("lightweight", False))
            if not name:
                self._send_json({"error": "请填写项目名称"}, 400)
                return
            try:
                info = bootstrap_new_project(name, parent_dir, MAIL, lightweight=lightweight)
                proj = DB.create_project(
                    name=info["name"],
                    repo_path=info["repo_path"],
                    worktree_codex=info["worktree_codex"],
                    worktree_antigravity=info["worktree_antigravity"],
                    project_key=info["project_key"],
                    settings={"roles": build_roles_from_preset(preset)},
                )
                self._send_json({"ok": True, "project": proj, "bootstrap": info})
            except Exception as e:
                self._send_json({"error": str(e)}, 400)
            return

        parts = [p for p in path.split("/") if p]

        # /api/runs/<run_id>/cancel
        if len(parts) == 4 and parts[0] == "api" and parts[1] == "runs" and parts[3] == "cancel":
            self._send_json(WORKERS.cancel_run(parts[2]))
            return

        # /api/projects/<pid>/...
        if len(parts) >= 4 and parts[0] == "api" and parts[1] == "projects":
            pid = parts[2]
            proj = DB.get_project(pid)
            if not proj:
                self._send_json({"error": "项目不存在"}, 404)
                return
            sub = parts[3]

            if sub == "archive":
                ok = DB.archive_project(pid)
                self._send_json({"ok": ok})
                return

            if sub == "config":
                old_settings = proj["settings"]
                updated = DB.update_project_settings(pid, body)
                sessions_cleared = 0
                if updated:
                    # Auto-invalidate cached CLI sessions when role prompts or permission/sandbox modes change
                    old_roles = old_settings.get("roles", {})
                    new_roles = updated.get("roles", {})
                    checks = (
                        (
                            "workbuddy-pm",
                            old_roles.get("workbuddy") != new_roles.get("workbuddy")
                            or old_settings.get("workbuddy", {}).get("engine") != updated.get("workbuddy", {}).get("engine")
                            or old_settings.get("workbuddy", {}).get("permission_mode") != updated.get("workbuddy", {}).get("permission_mode")
                            or old_settings.get("workbuddy", {}).get("codex_sandbox") != updated.get("workbuddy", {}).get("codex_sandbox")
                            or old_settings.get("workbuddy", {}).get("agy_mode") != updated.get("workbuddy", {}).get("agy_mode"),
                        ),
                        (
                            "codex-dev",
                            old_roles.get("codex") != new_roles.get("codex")
                            or old_settings.get("codex", {}).get("engine") != updated.get("codex", {}).get("engine")
                            or old_settings.get("codex", {}).get("sandbox") != updated.get("codex", {}).get("sandbox")
                            or old_settings.get("codex", {}).get("approve_for_me") != updated.get("codex", {}).get("approve_for_me")
                            or old_settings.get("codex", {}).get("permission_mode") != updated.get("codex", {}).get("permission_mode")
                            or old_settings.get("codex", {}).get("agy_mode") != updated.get("codex", {}).get("agy_mode"),
                        ),
                        (
                            "antigravity-arch",
                            old_roles.get("antigravity") != new_roles.get("antigravity")
                            or old_settings.get("antigravity", {}).get("engine") != updated.get("antigravity", {}).get("engine")
                            or old_settings.get("antigravity", {}).get("mode") != updated.get("antigravity", {}).get("mode")
                            or old_settings.get("antigravity", {}).get("sandbox") != updated.get("antigravity", {}).get("sandbox")
                            or old_settings.get("antigravity", {}).get("permission_mode") != updated.get("antigravity", {}).get("permission_mode")
                            or old_settings.get("antigravity", {}).get("codex_sandbox") != updated.get("antigravity", {}).get("codex_sandbox"),
                        ),
                    )
                    for ag_id, changed in checks:
                        if changed:
                            sessions_cleared += DB.clear_project_sessions(pid, agent=ag_id)
                EVENTS.publish(pid, {"type": "config_updated", "sessions_cleared": sessions_cleared})
                self._send_json({"ok": True, "settings": updated, "sessions_cleared": sessions_cleared})
                return

            if sub == "channels":
                action = body.get("action") or "create"
                tid = (body.get("thread_id") or "").strip().replace(" ", "-")
                if action == "archive":
                    ok = DB.archive_channel(pid, tid)
                    self._send_json({"ok": ok})
                    return
                if not tid:
                    self._send_json({"error": "频道 ID 不能为空"}, 400)
                    return
                ch = DB.ensure_channel(
                    pid,
                    thread_id=tid,
                    title=(body.get("title") or tid).strip(),
                    kind=body.get("kind") or "group",
                    pinned=bool(body.get("pinned", False)),
                )
                EVENTS.publish(pid, {"type": "channel_updated", "thread_id": tid})
                self._send_json({"ok": True, "channel": ch})
                return

            if sub == "stop-all":
                killed = WORKERS.stop_all_for_project(pid)
                self._send_json({"ok": True, "killed": killed, "relay_disabled": True})
                return

            if sub == "sessions" and len(parts) == 5 and parts[4] == "reset":
                tid = (body.get("thread_id") or "room-main").strip() or "room-main"
                agent = (body.get("agent") or "").strip() or None
                cleared = DB.clear_session(pid, tid, agent=agent)
                EVENTS.publish(pid, {"type": "sessions_updated", "thread_id": tid})
                self._send_json({"ok": True, "cleared": cleared, "thread_id": tid, "agent": agent})
                return

            if sub == "suggest-resume":
                tid = (body.get("thread_id") or "room-main").strip() or "room-main"
                use_ai = bool(body.get("use_ai", False))
                self._send_json(WORKERS.suggest_resume(proj, tid, use_ai=use_ai))
                return

            if sub == "chat" and len(parts) == 5 and parts[4] == "send":
                text = (body.get("text") or "").strip()
                tid = (body.get("thread_id") or "room-main").strip() or "room-main"
                importance = body.get("importance") or "normal"
                # Explicit targets prevent accidental summoning from prose mentions!
                raw_targets = body.get("targets")
                targets: list[str] = []
                if isinstance(raw_targets, list) and raw_targets:
                    targets = [t for t in raw_targets if t in ("workbuddy-pm", "codex-dev", "antigravity-arch")]
                else:
                    # Fallback to @mentions if client didn't pass explicit chips
                    low = text.lower()
                    if "@all" in low or "@全体" in low:
                        targets = ["workbuddy-pm", "codex-dev", "antigravity-arch"]
                    else:
                        for name, aliases in (
                            ("workbuddy-pm", ["@workbuddy-pm", "@workbuddy"]),
                            ("codex-dev", ["@codex-dev", "@codex"]),
                            ("antigravity-arch", ["@antigravity-arch", "@antigravity"]),
                        ):
                            if any(a in low for a in aliases):
                                targets.append(name)

                if not text:
                    self._send_json({"error": "消息内容不能为空"}, 400)
                    return
                if not targets:
                    self._send_json({"error": "请至少勾选一位接收智能体"}, 400)
                    return

                DB.ensure_channel(pid, tid, kind="group")
                DB.set_relay_hop(pid, tid, 0, pause_reason=None)

                try:
                    MAIL.send_message(
                        project_key=proj["project_key"],
                        sender_name="project-owner",
                        recipients=targets,
                        subject=f"[{tid}] 群聊指令",
                        body_md=text,
                        thread_id=tid,
                        importance=importance,
                        repo_path=proj["repo_path"],
                    )
                except Exception as e:
                    self._send_json({"error": f"写入 Agent Mail 失败: {e}"}, 502)
                    return

                dispatched = WORKERS.enqueue_batch(
                    proj,
                    targets,
                    tid,
                    text,
                    targets,
                    trigger_source="human",
                    relay_hop=0,
                )

                EVENTS.publish(pid, {"type": "message_added", "thread_id": tid, "from": "project-owner"})
                self._send_json({"ok": True, "thread_id": tid, "targets": targets, "dispatched": dispatched})
                return

            if sub == "beads" and len(parts) == 5:
                bd_exe = resolve_executable("bd")
                if not bd_exe:
                    self._send_json({"error": "bd CLI 未安装"}, 500)
                    return
                repo = Path(proj["repo_path"])
                if parts[4] == "create":
                    title = (body.get("title") or "").strip()
                    desc = (body.get("description") or "").strip()
                    assignee = (body.get("assignee") or "").strip()
                    if not title:
                        self._send_json({"error": "任务标题不能为空"}, 400)
                        return
                    cmd = [bd_exe, "create", title, "--json"]
                    cmd += ["-d", desc] if desc else ["--allow-empty-description"]
                    if assignee:
                        cmd += ["-a", assignee]
                    rc, out, err = run_cmd_capture(cmd, repo, timeout=20, repo_path=str(repo))
                    if rc != 0:
                        self._send_json({"error": (err or out).strip()}, 500)
                        return
                    invalidate_project_caches(pid)
                    EVENTS.publish(pid, {"type": "beads_updated"})
                    try:
                        issue = json.loads(out)
                    except Exception:
                        issue = {"raw": out}
                    self._send_json({"ok": True, "issue": issue})
                    return

                if parts[4] == "action":
                    issue_id = (body.get("id") or "").strip()
                    action = (body.get("action") or "").strip()
                    if action == "close":
                        cmd = [bd_exe, "close", issue_id]
                    elif action == "claim":
                        cmd = [bd_exe, "update", issue_id, "--claim"]
                    elif action == "needs-human":
                        cmd = [bd_exe, "update", issue_id, "--add-label", "needs-human"]
                    else:
                        self._send_json({"error": f"不支持的 action: {action}"}, 400)
                        return
                    rc, out, err = run_cmd_capture(cmd, repo, timeout=20, repo_path=str(repo))
                    if rc != 0:
                        self._send_json({"error": (err or out).strip()}, 500)
                        return
                    invalidate_project_caches(pid)
                    EVENTS.publish(pid, {"type": "beads_updated"})
                    self._send_json({"ok": True, "output": out.strip()})
                    return

        self._send_json({"error": "Not found"}, 404)


def main() -> None:
    seed_project_from_env()
    FEISHU.start_if_configured()
    host = os.environ.get("HUB_HOST", "127.0.0.1")
    port = int(os.environ.get("HUB_PORT", "18800"))
    server = QuietThreadingHTTPServer((host, port), HubV3Handler)
    print(f"[Agent Hub v3.4] Listening on http://{host}:{port}", flush=True)
    print(f"[Agent Hub v3.4] Database: {DB.db_path}", flush=True)
    print(f"[Agent Hub v3.4] Agent Mail: {MAIL.url}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[Agent Hub v3.4] Shutting down...", flush=True)
    finally:
        FEISHU.stop()
        server.server_close()


if __name__ == "__main__":
    main()
