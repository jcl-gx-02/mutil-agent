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
import secrets
import signal
import sys
import threading
import time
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
from workers import ALL_AGENT_IDS, WorkerManager, parse_agent_mentions

STATIC_DIR = HUB_ROOT / "static"
CONTROL_FILE = HUB_ROOT / "data" / "logs" / "hub-v3.control.json"
MAX_JSON_BODY_BYTES = 2 * 1024 * 1024  # 2 MiB safety cap
HUB_CSRF_TOKEN = secrets.token_hex(24)
HUB_VERSION = "3.4.2"
ALLOWED_LOCAL_HOSTS = {"127.0.0.1", "localhost", "::1"}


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

    def close_all(self) -> None:
        with self._lock:
            all_queues = [q for lst in self._subs.values() for q in lst]
        for q in all_queues:
            try:
                q.put_nowait({"type": "__shutdown__"})
            except queue.Full:
                try:
                    q.get_nowait()
                    q.put_nowait({"type": "__shutdown__"})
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
        msg = str(args[0]) if args else ""
        if "/state" in msg or "/events" in msg or "/log" in msg:
            return
        sys.stderr.write(f"[Hub v3] {self.address_string()} - {format % args}\n")

    def _allowed_hosts(self) -> set[str]:
        hosts = set(ALLOWED_LOCAL_HOSTS)
        cfg_host = os.environ.get("HUB_HOST", "127.0.0.1").strip().lower()
        if cfg_host and cfg_host not in ("0.0.0.0", "::"):
            hosts.add(cfg_host)
        return hosts

    def _extract_hostname(self, host_header: str) -> str:
        raw = (host_header or "").strip()
        if not raw:
            return ""
        parsed = urlparse(f"http://{raw}")
        return (parsed.hostname or "").lower()

    def _check_host_header(self) -> bool:
        host_hdr = self.headers.get("Host", "")
        if not host_hdr:
            return True
        return self._extract_hostname(host_hdr) in self._allowed_hosts()

    def _check_post_security(self) -> tuple[bool, int, str]:
        if not self._check_host_header():
            return False, 403, "Forbidden Host header"
        origin = (self.headers.get("Origin") or "").strip()
        if origin:
            origin_host = (urlparse(origin).hostname or "").lower()
            if origin_host not in self._allowed_hosts():
                return False, 403, "Cross-origin POST rejected"
        token = (self.headers.get("X-Hub-Token") or "").strip()
        if not token or not secrets.compare_digest(token, HUB_CSRF_TOKEN):
            return False, 403, "Missing or invalid X-Hub-Token (please refresh the page)"
        cl_raw = (self.headers.get("Content-Length") or "0").strip()
        try:
            cl = int(cl_raw)
        except ValueError:
            return False, 400, "Invalid Content-Length"
        if cl < 0:
            return False, 400, "Negative Content-Length"
        if cl > MAX_JSON_BODY_BYTES:
            return False, 413, "Request payload too large"
        if cl > 0:
            ctype = (self.headers.get("Content-Type") or "").split(";")[0].strip().lower()
            if ctype != "application/json":
                return False, 415, "Content-Type must be application/json"
        return True, 200, ""

    def _send_security_headers(self) -> None:
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Referrer-Policy", "no-referrer")

    def _send_json(self, obj: Any, status: int = 200) -> None:
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        try:
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self._send_security_headers()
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
        if target.name == "index.html":
            html = data.decode("utf-8", errors="replace")
            token_tag = f'<meta name="hub-token" content="{HUB_CSRF_TOKEN}" />'
            if '<meta name="hub-token" content="" />' in html:
                html = html.replace('<meta name="hub-token" content="" />', token_tag, 1)
            else:
                html = html.replace("</head>", f"  {token_tag}\n</head>", 1)
            data = html.encode("utf-8")
        try:
            self.send_response(200)
            self.send_header("Content-Type", f"{ctype}; charset=utf-8" if is_text else ctype)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store" if target.name == "index.html" else "no-cache")
            self._send_security_headers()
            self.end_headers()
            self.wfile.write(data)
        except (ConnectionResetError, ConnectionAbortedError, BrokenPipeError):
            pass

    def _read_json(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0") or "0")
        if length < 0 or length > MAX_JSON_BODY_BYTES:
            raise ValueError("Invalid request body length")
        raw = self.rfile.read(length).decode("utf-8") if length > 0 else "{}"
        parsed = json.loads(raw) if raw.strip() else {}
        if not isinstance(parsed, dict):
            raise ValueError("JSON body must be an object")
        return parsed

    def _serve_sse(self, project_id: str) -> None:
        q = EVENTS.subscribe(project_id)
        try:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self._send_security_headers()
            self.end_headers()
            self.wfile.write(b'event: hello\ndata: {"ok":true}\n\n')
            self.wfile.flush()

            while True:
                try:
                    ev = q.get(timeout=12.0)
                    if ev.get("type") == "__shutdown__":
                        break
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
        if not self._check_host_header():
            self._send_json({"error": "Forbidden Host header"}, 403)
            return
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
                    "version": HUB_VERSION,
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

    def _handle_project_import(self, body: dict[str, Any]) -> None:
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

    def _handle_project_create(self, body: dict[str, Any]) -> None:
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

    def _handle_project_config(self, pid: str, proj: dict[str, Any], body: dict[str, Any]) -> None:
        old_settings = proj["settings"]
        updated = DB.update_project_settings(pid, body)
        if updated is None:
            self._send_json({"error": "项目不存在"}, 404)
            return
        sessions_cleared = 0
        old_roles = old_settings.get("roles", {})
        new_roles = updated.get("roles", {})
        slot_keys = (
            ("workbuddy-pm", "workbuddy", ("engine", "model", "effort", "permission_mode", "codex_sandbox", "approve_for_me", "agy_mode", "agy_sandbox")),
            ("codex-dev", "codex", ("engine", "model", "effort", "sandbox", "approve_for_me", "permission_mode", "agy_mode", "agy_sandbox")),
            ("antigravity-arch", "antigravity", ("engine", "model", "effort", "mode", "sandbox", "permission_mode", "codex_sandbox", "approve_for_me")),
        )
        for ag_id, sk, watched in slot_keys:
            old_slot = old_settings.get(sk, {})
            new_slot = updated.get(sk, {})
            changed = old_roles.get(sk) != new_roles.get(sk) or any(old_slot.get(f) != new_slot.get(f) for f in watched)
            if changed:
                sessions_cleared += DB.clear_project_sessions(pid, agent=ag_id)
        EVENTS.publish(pid, {"type": "config_updated", "sessions_cleared": sessions_cleared})
        self._send_json({"ok": True, "settings": updated, "sessions_cleared": sessions_cleared})

    def _handle_chat_send(self, pid: str, proj: dict[str, Any], body: dict[str, Any]) -> None:
        text = (body.get("text") or "").strip()
        tid = (body.get("thread_id") or "room-main").strip() or "room-main"
        importance = body.get("importance") or "normal"
        raw_targets = body.get("targets")
        if isinstance(raw_targets, list) and raw_targets:
            targets = [t for t in raw_targets if t in ALL_AGENT_IDS]
        else:
            targets = parse_agent_mentions(text, allow_all=True)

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

    def _handle_beads_post(self, pid: str, proj: dict[str, Any], action_seg: str, body: dict[str, Any]) -> None:
        bd_exe = resolve_executable("bd")
        if not bd_exe:
            self._send_json({"error": "bd CLI 未安装"}, 500)
            return
        repo = Path(proj["repo_path"])
        if action_seg == "create":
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

        if action_seg == "action":
            issue_id = (body.get("id") or "").strip()
            action = (body.get("action") or "").strip()
            if not issue_id:
                self._send_json({"error": "任务 ID 不能为空"}, 400)
                return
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

    def do_POST(self) -> None:
        ok, status, err_msg = self._check_post_security()
        if not ok:
            self._send_json({"error": err_msg}, status)
            return

        parsed = urlparse(self.path)
        path = parsed.path
        try:
            body = self._read_json()
        except Exception as e:
            self._send_json({"error": f"Invalid JSON: {e}"}, 400)
            return

        if path == "/api/projects/import":
            self._handle_project_import(body)
            return
        if path == "/api/projects/create":
            self._handle_project_create(body)
            return
        if path == "/api/feishu/config":
            self._send_json(FEISHU.update_config(body))
            return
        if path == "/api/feishu/test":
            self._send_json(FEISHU.send_test_message())
            return
        if path == "/api/system/shutdown":
            stopped = WORKERS.stop_all()
            EVENTS.close_all()
            FEISHU.stop()
            DB.checkpoint()
            self._send_json({"ok": True, "stopped_runs": stopped, "pid": os.getpid()})

            def _deferred_shutdown(srv: Any) -> None:
                time.sleep(0.15)
                try:
                    srv.shutdown()
                except Exception:
                    pass

            threading.Thread(target=_deferred_shutdown, args=(self.server,), daemon=True).start()
            return

        parts = [p for p in path.split("/") if p]

        if len(parts) == 4 and parts[0] == "api" and parts[1] == "runs" and parts[3] == "cancel":
            self._send_json(WORKERS.cancel_run(parts[2]))
            return

        if len(parts) >= 4 and parts[0] == "api" and parts[1] == "projects":
            pid = parts[2]
            proj = DB.get_project(pid)
            if not proj:
                self._send_json({"error": "项目不存在"}, 404)
                return
            sub = parts[3]

            if sub == "archive":
                WORKERS.stop_all_for_project(pid)
                self._send_json({"ok": DB.archive_project(pid)})
                return
            if sub == "config":
                self._handle_project_config(pid, proj, body)
                return
            if sub == "channels":
                action = body.get("action") or "create"
                tid = (body.get("thread_id") or "").strip().replace(" ", "-")
                if action == "archive":
                    self._send_json({"ok": DB.archive_channel(pid, tid)})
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
                self._send_json(WORKERS.suggest_resume(proj, tid, use_ai=bool(body.get("use_ai", False))))
                return
            if sub == "chat" and len(parts) == 5 and parts[4] == "send":
                self._handle_chat_send(pid, proj, body)
                return
            if sub == "beads" and len(parts) == 5:
                self._handle_beads_post(pid, proj, parts[4], body)
                return

        self._send_json({"error": "Not found"}, 404)


def _write_control_file(port: int) -> None:
    try:
        CONTROL_FILE.parent.mkdir(parents=True, exist_ok=True)
        CONTROL_FILE.write_text(
            json.dumps({"pid": os.getpid(), "port": port, "token": HUB_CSRF_TOKEN}, ensure_ascii=False),
            encoding="utf-8",
        )
    except Exception:
        pass


def _remove_control_file() -> None:
    try:
        if CONTROL_FILE.exists():
            CONTROL_FILE.unlink()
    except Exception:
        pass


def main() -> None:
    seed_project_from_env()
    FEISHU.start_if_configured()
    host = os.environ.get("HUB_HOST", "127.0.0.1")
    port = int(os.environ.get("HUB_PORT", "18800"))
    server = QuietThreadingHTTPServer((host, port), HubV3Handler)
    _write_control_file(port)

    def _handle_sig(_signum: int, _frame: Any) -> None:
        threading.Thread(target=server.shutdown, daemon=True).start()

    for sig_name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                signal.signal(sig, _handle_sig)
            except Exception:
                pass

    print(f"[Agent Hub v{HUB_VERSION}] Listening on http://{host}:{port}", flush=True)
    print(f"[Agent Hub v{HUB_VERSION}] Database: {DB.db_path}", flush=True)
    print(f"[Agent Hub v{HUB_VERSION}] Agent Mail: {MAIL.url}", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print(f"\n[Agent Hub v{HUB_VERSION}] Shutting down...", flush=True)
    finally:
        WORKERS.stop_all()
        EVENTS.close_all()
        FEISHU.stop()
        DB.checkpoint()
        _remove_control_file()
        server.server_close()


if __name__ == "__main__":
    main()
