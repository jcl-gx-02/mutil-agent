#!/usr/bin/env python3
"""
Feishu (Lark) Bidirectional Remote Control Bridge for Agent Hub v3.4.
- Uses Feishu WebSocket Long Connection (zero public IP, zero port forwarding, bypasses proxy for open.feishu.cn).
- Pushes key milestone notifications (interrupts/timeouts/quota/max-hops & pipeline completion) as interactive cards.
- Accepts strict single-owner whitelisted phone commands to resume, switch engines, reset sessions, stop, or dispatch agents.
- Optional module: gracefully degrades if `lark-oapi` is not installed.
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import secrets
import threading
import time
import warnings
from collections import deque
from typing import Any

from db import HubDB, utc_now
from project_ops import ENGINE_META, get_beads_issues, resolve_executable
from workers import ALL_AGENT_IDS, get_slot_engine_cfg, parse_agent_mentions, smart_compress_body

_FEISHU_HOSTS = ("open.feishu.cn", ".feishu.cn", "feishu.cn")
BIND_CODE_TTL_SEC = 600.0
PUSH_DEDUPE_TTL_SEC = 60.0


def _ensure_feishu_no_proxy() -> None:
    """Ensure domestic Feishu API traffic bypasses local proxy when Feishu bridge starts."""
    cur_no_proxy = os.environ.get("NO_PROXY") or os.environ.get("no_proxy") or ""
    parts = [p.strip() for p in cur_no_proxy.split(",") if p.strip()]
    changed = False
    for host in _FEISHU_HOSTS:
        if host not in parts:
            parts.append(host)
            changed = True
    if changed:
        val = ",".join(parts)
        os.environ["NO_PROXY"] = val
        os.environ["no_proxy"] = val

try:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", UserWarning)
        import lark_oapi as lark
        from lark_oapi.api.im.v1 import CreateMessageRequest, CreateMessageRequestBody
        from lark_oapi.ws import client as lark_ws_client

    LARK_AVAILABLE = True
except Exception:
    lark = None  # type: ignore[assignment]
    CreateMessageRequest = None  # type: ignore[assignment]
    CreateMessageRequestBody = None  # type: ignore[assignment]
    lark_ws_client = None  # type: ignore[assignment]
    LARK_AVAILABLE = False

DEFAULT_FEISHU_CFG: dict[str, Any] = {
    "enabled": False,
    "app_id": "",
    "app_secret": "",
    "allowed_open_id": "",
    "active_project_id": "",
    "active_thread_id": "room-main",
    "notify_on_interrupt": True,
    "notify_on_complete": True,
}

HELP_TEXT = """📱 **Agent Hub 飞书远程遥控指令**

**快捷续跑与查看**
- `1` / `2` / `3` — 执行最新推送的第 1/2/3 条续跑建议
- `/suggest` — 重新获取当前频道的智能续跑建议
- `/status` — 查看当前项目运行态、三端引擎与任务进度
- `/proj` — 列出所有项目；`/proj <序号或名称>` 切换项目
- `/thread <频道名>` — 切换当前遥控频道（默认 `room-main`）

**热切换引擎与运维**
- `/switch <wb|cx|ag> <codebuddy|codex|agy>` — 手机热切换席位引擎（如 `/switch cx agy`）
- `/reset` — 清空当前频道缓存会话（防长会话超限）
- `/stop` — 急停当前项目所有运行与排队任务

**远程派发指令**
- `@wb <内容>` / `@cx <内容>` / `@ag <内容>` / `@all <内容>` — 直接向指定席位派发指令继续任务"""


class FeishuBridge:
    def __init__(self, db: HubDB, mail: Any, workers: Any, events: Any) -> None:
        self.db = db
        self.mail = mail
        self.workers = workers
        self.events = events

        self._lock = threading.RLock()
        self._thread: threading.Thread | None = None
        self._ws_client: Any = None
        self._ws_loop: asyncio.AbstractEventLoop | None = None
        self._ws_stop_event: asyncio.Event | None = None
        self._api_client: Any = None
        self._stop_requested = False

        self._connected = False
        self._status_text = "未启用"
        self._last_error: str | None = None
        self._last_connected_at: str | None = None
        self._seen_msg_ids: deque[str] = deque(maxlen=200)
        self._recent_push_keys: dict[str, float] = {}
        self._last_suggestions: dict[str, Any] = {}  # {project_id, thread_id, suggestions, ts}
        self._bind_code: str | None = None
        self._bind_code_expires: float = 0.0

    # ---------- Config Management ----------

    def _get_or_issue_bind_code_locked(self) -> tuple[str, int]:
        now = time.time()
        if not self._bind_code or now >= self._bind_code_expires:
            self._bind_code = f"{secrets.randbelow(900000) + 100000}"
            self._bind_code_expires = now + BIND_CODE_TTL_SEC
        remaining = max(0, int(self._bind_code_expires - now))
        return self._bind_code, remaining

    def get_config(self) -> dict[str, Any]:
        saved = self.db.get_app_setting("feishu", {})
        cfg = dict(DEFAULT_FEISHU_CFG)
        if isinstance(saved, dict):
            for k in DEFAULT_FEISHU_CFG:
                if k in saved:
                    cfg[k] = saved[k]
        runtime = self.db.get_app_setting("feishu_runtime", {})
        if isinstance(runtime, dict):
            if runtime.get("active_project_id"):
                cfg["active_project_id"] = runtime["active_project_id"]
            if runtime.get("active_thread_id"):
                cfg["active_thread_id"] = runtime["active_thread_id"]
        return cfg

    def _set_runtime_pointer(self, project_id: str | None = None, thread_id: str | None = None) -> None:
        def _upd(cur: dict[str, Any]) -> dict[str, Any]:
            if project_id is not None:
                cur["active_project_id"] = project_id
            if thread_id is not None:
                cur["active_thread_id"] = thread_id
            return cur

        self.db.update_app_setting("feishu_runtime", _upd)

    def get_public_status(self) -> dict[str, Any]:
        cfg = self.get_config()
        with self._lock:
            connected = self._connected
            status_text = self._status_text
            last_error = self._last_error
            last_connected_at = self._last_connected_at
            bind_code = ""
            bind_code_ttl = 0
            if not cfg["allowed_open_id"]:
                bind_code, bind_code_ttl = self._get_or_issue_bind_code_locked()
        return {
            "ok": True,
            "sdk_installed": LARK_AVAILABLE,
            "enabled": bool(cfg["enabled"]),
            "app_id": cfg["app_id"],
            "has_secret": bool(cfg["app_secret"]),
            "allowed_open_id": cfg["allowed_open_id"],
            "bind_code": bind_code,
            "bind_code_ttl": bind_code_ttl,
            "active_project_id": cfg["active_project_id"],
            "active_thread_id": cfg["active_thread_id"] or "room-main",
            "notify_on_interrupt": bool(cfg["notify_on_interrupt"]),
            "notify_on_complete": bool(cfg["notify_on_complete"]),
            "connected": connected,
            "status_text": status_text if LARK_AVAILABLE else "未安装 lark-oapi",
            "last_error": last_error,
            "last_connected_at": last_connected_at,
        }

    def update_config(self, patch: dict[str, Any]) -> dict[str, Any]:
        def _apply(cur: dict[str, Any]) -> dict[str, Any]:
            cfg = dict(DEFAULT_FEISHU_CFG)
            for k in DEFAULT_FEISHU_CFG:
                if k in cur:
                    cfg[k] = cur[k]
            if "enabled" in patch:
                cfg["enabled"] = bool(patch["enabled"])
            if "app_id" in patch:
                cfg["app_id"] = str(patch["app_id"] or "").strip()
            if "app_secret" in patch and str(patch["app_secret"] or "").strip():
                cfg["app_secret"] = str(patch["app_secret"]).strip()
            if patch.get("clear_secret"):
                cfg["app_secret"] = ""
            if "allowed_open_id" in patch:
                cfg["allowed_open_id"] = str(patch["allowed_open_id"] or "").strip()
            if "notify_on_interrupt" in patch:
                cfg["notify_on_interrupt"] = bool(patch["notify_on_interrupt"])
            if "notify_on_complete" in patch:
                cfg["notify_on_complete"] = bool(patch["notify_on_complete"])
            return cfg

        with self._lock:
            self.db.update_app_setting("feishu", _apply)
            if "active_project_id" in patch or "active_thread_id" in patch:
                pid_val = str(patch["active_project_id"] or "").strip() if "active_project_id" in patch else None
                tid_val = str(patch["active_thread_id"] or "").strip() if ("active_thread_id" in patch and str(patch["active_thread_id"] or "").strip()) else None
                self._set_runtime_pointer(project_id=pid_val, thread_id=tid_val)
            self._api_client = None
        self.restart()
        return self.get_public_status()

    # ---------- Lifecycle (WebSocket Long Connection) ----------

    def start_if_configured(self) -> None:
        cfg = self.get_config()
        if cfg["enabled"] and cfg["app_id"] and cfg["app_secret"]:
            self.start()
        else:
            with self._lock:
                self._connected = False
                self._status_text = "未启用" if not cfg["enabled"] else "缺少 App ID / App Secret"

    def restart(self) -> None:
        self.stop()
        self.start_if_configured()

    def stop(self) -> None:
        with self._lock:
            self._stop_requested = True
            ws = self._ws_client
            loop = self._ws_loop
            stop_ev = self._ws_stop_event
            t = self._thread
            self._ws_client = None
            self._ws_loop = None
            self._ws_stop_event = None
            self._thread = None
            self._connected = False
            self._status_text = "已停止"

        if ws is not None:
            try:
                ws._auto_reconnect = False
            except Exception:
                pass
        if loop is not None and not loop.is_closed():
            if stop_ev is not None:
                try:
                    loop.call_soon_threadsafe(stop_ev.set)
                except Exception:
                    pass
            if ws is not None:
                try:
                    fut = asyncio.run_coroutine_threadsafe(ws._disconnect(), loop)
                    fut.result(timeout=2.0)
                except Exception:
                    pass
        if t is not None and t.is_alive():
            t.join(timeout=3.0)

    def start(self) -> None:
        if not LARK_AVAILABLE:
            with self._lock:
                self._connected = False
                self._status_text = "未安装 lark-oapi"
                self._last_error = "请先运行 pip install lark-oapi"
            return

        cfg = self.get_config()
        app_id = cfg["app_id"]
        app_secret = cfg["app_secret"]
        if not app_id or not app_secret:
            with self._lock:
                self._connected = False
                self._status_text = "缺少 App ID / App Secret"
            return

        _ensure_feishu_no_proxy()
        with self._lock:
            if self._thread and self._thread.is_alive():
                return
            self._stop_requested = False
            self._status_text = "正在连接飞书长连接..."
            self._last_error = None
            self._api_client = (
                lark.Client.builder()
                .app_id(app_id)
                .app_secret(app_secret)
                .log_level(lark.LogLevel.WARNING)
                .build()
            )
            t = threading.Thread(target=self._run_ws_thread, args=(app_id, app_secret), daemon=True, name="feishu-ws")
            self._thread = t
            t.start()

    def _run_ws_thread(self, app_id: str, app_secret: str) -> None:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        lark_ws_client.loop = loop
        stop_ev = asyncio.Event()

        handler = (
            lark.EventDispatcherHandler.builder("", "")
            .register_p2_im_message_receive_v1(self._on_message_receive)
            .build()
        )
        ws = lark.ws.Client(
            app_id,
            app_secret,
            event_handler=handler,
            log_level=lark.LogLevel.WARNING,
            auto_reconnect=True,
        )
        with self._lock:
            self._ws_client = ws
            self._ws_loop = loop
            self._ws_stop_event = stop_ev

        async def _wait_stop_or_sleep(delay: float) -> bool:
            try:
                await asyncio.wait_for(stop_ev.wait(), timeout=delay)
                return True
            except asyncio.TimeoutError:
                return False

        async def _runner() -> None:
            while not self._stop_requested and not stop_ev.is_set():
                try:
                    await ws._connect()
                    with self._lock:
                        self._connected = True
                        self._status_text = "● 飞书长连接在线"
                        self._last_error = None
                        self._last_connected_at = utc_now()
                    ping_task = asyncio.create_task(ws._ping_loop())
                    try:
                        while not self._stop_requested and not stop_ev.is_set() and getattr(ws, "_conn", None) is not None:
                            if await _wait_stop_or_sleep(1.0):
                                break
                    finally:
                        ping_task.cancel()
                        await asyncio.gather(ping_task, return_exceptions=True)
                except asyncio.CancelledError:
                    break
                except Exception as e:
                    err_str = str(e)
                    with self._lock:
                        self._connected = False
                        self._last_error = err_str[:240]
                        self._status_text = "● 连接异常，自动重试中"
                    try:
                        await ws._disconnect()
                    except Exception:
                        pass
                    if self._stop_requested or stop_ev.is_set():
                        break
                    await _wait_stop_or_sleep(6.0)
                else:
                    if self._stop_requested or stop_ev.is_set():
                        break
                    with self._lock:
                        self._connected = False
                        self._status_text = "● 断开重连中"
                    await _wait_stop_or_sleep(3.0)

        try:
            loop.run_until_complete(_runner())
        except Exception as e:
            if not self._stop_requested:
                with self._lock:
                    self._connected = False
                    self._last_error = str(e)[:240]
                    self._status_text = "● 长连接已断开"
        finally:
            try:
                if not loop.is_closed():
                    loop.close()
            except Exception:
                pass
            with self._lock:
                self._connected = False

    # ---------- Outgoing Feishu Messaging ----------

    def _ensure_api_client(self) -> Any:
        if not LARK_AVAILABLE:
            return None
        with self._lock:
            if self._api_client is not None:
                return self._api_client
            cfg = self.get_config()
            if not cfg["app_id"] or not cfg["app_secret"]:
                return None
            self._api_client = (
                lark.Client.builder()
                .app_id(cfg["app_id"])
                .app_secret(cfg["app_secret"])
                .log_level(lark.LogLevel.WARNING)
                .build()
            )
            return self._api_client

    def send_text(self, open_id: str, text: str) -> tuple[bool, str]:
        client = self._ensure_api_client()
        if not client or not open_id:
            return False, "飞书未配置或未绑定 open_id"
        try:
            body = (
                CreateMessageRequestBody.builder()
                .receive_id(open_id)
                .msg_type("text")
                .content(json.dumps({"text": text[:3800]}, ensure_ascii=False))
                .build()
            )
            req = CreateMessageRequest.builder().receive_id_type("open_id").request_body(body).build()
            resp = client.im.v1.message.create(req)
            if not resp.success():
                return False, f"Feishu API error {resp.code}: {resp.msg}"
            return True, "ok"
        except Exception as e:
            return False, str(e)

    def send_card(self, open_id: str, title: str, markdown_body: str, template: str = "blue") -> tuple[bool, str]:
        client = self._ensure_api_client()
        if not client or not open_id:
            return False, "飞书未配置或未绑定 open_id"
        card = {
            "config": {"wide_screen_mode": True},
            "header": {
                "title": {"tag": "plain_text", "content": title[:100]},
                "template": template,
            },
            "elements": [
                {"tag": "markdown", "content": markdown_body[:3800]},
            ],
        }
        try:
            body = (
                CreateMessageRequestBody.builder()
                .receive_id(open_id)
                .msg_type("interactive")
                .content(json.dumps(card, ensure_ascii=False))
                .build()
            )
            req = CreateMessageRequest.builder().receive_id_type("open_id").request_body(body).build()
            resp = client.im.v1.message.create(req)
            if not resp.success():
                return False, f"Feishu API error {resp.code}: {resp.msg}"
            return True, "ok"
        except Exception as e:
            return False, str(e)

    def send_test_message(self) -> dict[str, Any]:
        cfg = self.get_config()
        if not cfg["app_id"] or not cfg["app_secret"]:
            return {"ok": False, "error": "请先保存 App ID 和 App Secret"}
        if not cfg["allowed_open_id"]:
            return {"ok": False, "error": "尚未绑定管理员 open_id：请先在飞书里给机器人发送 /bind 完成绑定"}
        ok, msg = self.send_card(
            cfg["allowed_open_id"],
            "✅ Agent Hub 飞书双向遥控连通测试",
            "恭喜！你的 Agent Hub 已成功连接飞书。\n\n你可以直接在此对话回复 `/status` 查看状态，或回复 `/help` 查看全部手机遥控指令。",
            template="green",
        )
        return {"ok": ok, "error": None if ok else msg}

    # ---------- Hub -> Phone Event Notifications ----------

    def notify_event(self, project_id: str, kind: str, thread_id: str, payload: dict[str, Any]) -> None:
        cfg = self.get_config()
        if not cfg["enabled"] or not cfg["allowed_open_id"]:
            return
        if kind == "interrupted" and not cfg["notify_on_interrupt"]:
            return
        if kind == "completed" and not cfg["notify_on_complete"]:
            return

        # Anti-spam short deduplication window (3s) + periodic pruning to prevent memory leak
        dedupe_key = f"{project_id}:{thread_id}:{kind}:{payload.get('agent', '')}:{payload.get('reason', '')[:40]}"
        now = time.time()
        with self._lock:
            expired = [k for k, ts in self._recent_push_keys.items() if now - ts > PUSH_DEDUPE_TTL_SEC]
            for k in expired:
                self._recent_push_keys.pop(k, None)
            prev = self._recent_push_keys.get(dedupe_key, 0.0)
            if now - prev < 3.0:
                return
            self._recent_push_keys[dedupe_key] = now

        threading.Thread(
            target=self._push_event_async,
            args=(project_id, kind, thread_id, dict(payload)),
            daemon=True,
        ).start()

    def _push_event_async(self, project_id: str, kind: str, thread_id: str, payload: dict[str, Any]) -> None:
        cfg = self.get_config()
        open_id = cfg["allowed_open_id"]
        proj = self.db.get_project(project_id)
        if not open_id or not proj:
            return

        # Only initialize runtime pointer if user hasn't picked a project yet; never hijack an active session!
        if not cfg.get("active_project_id"):
            self._set_runtime_pointer(project_id=project_id, thread_id=thread_id)

        if kind == "interrupted":
            reason = str(payload.get("reason") or "任务中断，等待人工介入")
            agent = str(payload.get("agent") or "")
            sug_res = self.workers.suggest_resume(proj, thread_id, use_ai=False)
            suggestions = sug_res.get("suggestions") or []
            with self._lock:
                self._last_suggestions = {
                    "project_id": project_id,
                    "thread_id": thread_id,
                    "suggestions": suggestions,
                    "ts": time.time(),
                }
            lines = [
                f"**项目**：`{proj['name']}` · **频道**：`#{thread_id}`",
                f"**原因**：{reason}" + (f"（席位 `{agent}`）" if agent else ""),
            ]
            if sug_res.get("diagnosis"):
                lines.append(f"**诊断**：{sug_res['diagnosis']}")
            if suggestions:
                lines.append("\n**💡 快捷续跑（直接回复数字即可执行）**：")
                for idx, s in enumerate(suggestions[:3], 1):
                    tgs = ", ".join(s.get("targets") or [])
                    lines.append(f"**{idx}.** {s.get('label', '续跑')}（→ `{tgs}`）")
            lines.append("\n常用：回复 `1`/`2`/`3` 续跑 · `/switch cx agy` 换引擎 · `/stop` 急停")
            self.send_card(open_id, f"⚠️ 任务中断 · {proj['name']}", "\n".join(lines), template="red")
            return

        if kind == "completed":
            agent = str(payload.get("agent") or "agent")
            summary = smart_compress_body(str(payload.get("summary") or "(已完成)"), max_chars=1200)
            dur = payload.get("duration_sec")
            dur_str = f" · 耗时 {dur}s" if dur else ""
            body = (
                f"**项目**：`{proj['name']}` · **频道**：`#{thread_id}` · **完成方**：`{agent}`{dur_str}\n\n"
                f"{summary}\n\n"
                f"---\n可直接回复 `@wb` / `@cx` / `@ag` / `@all` + 新指令继续推进，或回复 `/status` 查看全盘进度。"
            )
            self.send_card(open_id, f"✅ 任务阶段完成 · {proj['name']}", body, template="green")

    # ---------- Phone -> Hub Incoming Commands ----------

    def _on_message_receive(self, data: Any) -> None:
        try:
            ev = getattr(data, "event", None)
            msg = getattr(ev, "message", None)
            sender = getattr(ev, "sender", None)
            if not msg or not sender:
                return
            msg_id = str(getattr(msg, "message_id", "") or "")
            if msg_id:
                with self._lock:
                    if msg_id in self._seen_msg_ids:
                        return
                    self._seen_msg_ids.append(msg_id)
            sender_id_obj = getattr(sender, "sender_id", None)
            open_id = str(getattr(sender_id_obj, "open_id", "") or "")
            msg_type = str(getattr(msg, "message_type", "") or "")
            raw_content = str(getattr(msg, "content", "") or "{}")
            if not open_id:
                return
            if msg_type != "text":
                threading.Thread(target=self.send_text, args=(open_id, "目前仅支持文本指令，发送 /help 查看全部命令。"), daemon=True).start()
                return
            try:
                text = str(json.loads(raw_content).get("text") or "").strip()
            except Exception:
                text = raw_content.strip()
            # Strip Feishu @_user_1 prefix if any
            text = re.sub(r"@_user_\d+\s*", "", text).strip()
            if not text:
                return
            threading.Thread(target=self._handle_owner_command, args=(open_id, text), daemon=True).start()
        except Exception as e:
            with self._lock:
                self._last_error = f"消息解析异常: {e}"

    def _resolve_active_project(self, cfg: dict[str, Any]) -> tuple[dict[str, Any] | None, str]:
        projects = self.db.list_projects()
        if not projects:
            return None, "room-main"
        pid = cfg.get("active_project_id") or ""
        proj = next((p for p in projects if p["id"] == pid), None) or projects[-1]
        tid = (cfg.get("active_thread_id") or "room-main").strip() or "room-main"
        return proj, tid

    def _handle_bind_command(self, open_id: str, text: str, allowed: str) -> None:
        if allowed and allowed != open_id:
            self.send_text(open_id, "⛔ 已绑定其他管理员，如需更换请在本地电脑 Agent Hub 网页端修改。")
            return
        if allowed == open_id:
            self.send_text(open_id, "✅ 你已是当前已绑定的管理员。")
            return
        parts = text.strip().split()
        provided_code = parts[1].strip() if len(parts) >= 2 else ""
        with self._lock:
            expected_code, ttl = self._get_or_issue_bind_code_locked()
            valid = bool(provided_code) and secrets.compare_digest(provided_code, expected_code) and ttl > 0
            if valid:
                self._bind_code = None
                self._bind_code_expires = 0.0
        if not valid:
            self.send_text(
                open_id,
                "🔒 安全绑定需要电脑端一次性 6 位验证码。\n"
                "请在本地 Agent Hub 网页端点击顶部「📱 飞书」查看验证码，然后发送：`/bind <6位验证码>`",
            )
            return

        def _set_owner(cur: dict[str, Any]) -> dict[str, Any]:
            if cur.get("allowed_open_id") and cur["allowed_open_id"] != open_id:
                return cur
            cur["allowed_open_id"] = open_id
            return cur

        updated = self.db.update_app_setting("feishu", _set_owner)
        if updated.get("allowed_open_id") != open_id:
            self.send_text(open_id, "⛔ 已绑定其他管理员，请在本地电脑端修改。")
            return
        self.send_card(open_id, "✅ 管理员绑定成功", f"已将你（`{open_id}`）设为唯一授权遥控者。\n\n{HELP_TEXT}", template="green")

    def _cmd_proj(self, open_id: str, text: str, cfg: dict[str, Any]) -> None:
        projects = self.db.list_projects()
        if not projects:
            self.send_text(open_id, "当前没有活跃项目，请在电脑端新建或导入项目。")
            return
        arg = text[5:].strip()
        if not arg:
            cur_proj, cur_tid = self._resolve_active_project(cfg)
            lines = [f"{'👉 ' if cur_proj and p['id'] == cur_proj['id'] else ''}{idx}. `{p['name']}` (`{p['id']}`)" for idx, p in enumerate(projects, 1)]
            self.send_card(open_id, "📁 项目列表", "\n".join(lines) + f"\n\n当前频道：`#{cur_tid}`\n发送 `/proj <序号或名称>` 切换项目。", template="blue")
            return
        target_p = None
        if arg.isdigit():
            idx = int(arg) - 1
            if 0 <= idx < len(projects):
                target_p = projects[idx]
        if not target_p:
            target_p = next((p for p in projects if p["name"].lower() == arg.lower() or p["id"] == arg or arg.lower() in p["name"].lower()), None)
        if not target_p:
            self.send_text(open_id, f"❌ 未找到项目 `{arg}`，发送 `/proj` 查看列表。")
            return
        self._set_runtime_pointer(project_id=target_p["id"], thread_id="room-main")
        self.send_text(open_id, f"✅ 已切换当前遥控项目为：{target_p['name']}（频道 #room-main）")

    def _cmd_status(self, open_id: str, proj: dict[str, Any], tid: str) -> None:
        pid = proj["id"]
        active_runs = self.workers.get_active_runs(pid)
        issues, b_err = get_beads_issues(proj, max_age_sec=8.0)
        s = proj["settings"]
        wb_e = get_slot_engine_cfg(s, "workbuddy-pm")[1]
        cx_e = get_slot_engine_cfg(s, "codex-dev")[1]
        ag_e = get_slot_engine_cfg(s, "antigravity-arch")[1]
        lines = [
            f"**当前项目**：`{proj['name']}` · **频道**：`#{tid}`",
            f"**三端引擎**：WorkBuddy=`{wb_e}` · Codex=`{cx_e}` · Antigravity=`{ag_e}`",
        ]
        if not b_err:
            closed = sum(1 for i in issues if i.get("status") == "closed")
            in_p = [i["id"] for i in issues if i.get("status") == "in_progress"]
            lines.append(f"**Beads 进度**：{closed}/{len(issues)} 已完成" + (f" · 进行中 `{', '.join(in_p[:4])}`" if in_p else ""))
        if active_runs:
            lines.append("\n**正在运行/排队**：")
            for r in active_runs:
                lines.append(f"- `{r['agent']}` [{r['status']}] `#{r['thread_id']}` ({r.get('elapsed_sec', 0)}s)")
        else:
            lines.append("\n**执行状态**：当前三端均空闲")
        self.send_card(open_id, f"📊 项目状态 · {proj['name']}", "\n".join(lines), template="blue")

    def _cmd_switch(self, open_id: str, proj: dict[str, Any], text: str) -> None:
        parts = text.split()
        slot_map = {
            "wb": ("workbuddy", "workbuddy-pm"),
            "workbuddy": ("workbuddy", "workbuddy-pm"),
            "cx": ("codex", "codex-dev"),
            "codex": ("codex", "codex-dev"),
            "ag": ("antigravity", "antigravity-arch"),
            "agy": ("antigravity", "antigravity-arch"),
            "antigravity": ("antigravity", "antigravity-arch"),
        }
        if len(parts) < 3 or parts[1].lower() not in slot_map or parts[2].lower() not in ENGINE_META:
            self.send_text(open_id, "用法：`/switch <wb|cx|ag> <codebuddy|codex|agy>`\n例如：`/switch cx agy`（让 Antigravity 顶替 Codex 席位）")
            return
        slot_key, agent_id = slot_map[parts[1].lower()]
        new_eng = parts[2].lower()
        if not resolve_executable(ENGINE_META[new_eng]["bin"]):
            self.send_text(open_id, f"❌ 本机未检测到 `{new_eng}` CLI，无法切换。")
            return
        pid = proj["id"]
        self.db.update_project_settings(pid, {slot_key: {"engine": new_eng, "model": ""}})
        cleared = self.db.clear_project_sessions(pid, agent=agent_id)
        self.events.publish(pid, {"type": "config_updated", "sessions_cleared": cleared})
        self.send_text(open_id, f"✅ 已将 `{proj['name']}` 的 `{agent_id}` 席位热切换为引擎 `{new_eng}`（默认模型），并清理了 {cleared} 个旧会话。")

    def _cmd_exec_suggestion(self, open_id: str, proj: dict[str, Any], tid: str, idx: int) -> None:
        with self._lock:
            cached = dict(self._last_suggestions)
        # Prefer the exact project/thread of a recent pushed suggestion (within 15 min) so background alerts work safely
        use_cached = bool(cached.get("suggestions")) and (time.time() - float(cached.get("ts") or 0) < 900)
        target_proj = self.db.get_project(cached["project_id"]) if (use_cached and cached.get("project_id")) else None
        if use_cached and target_proj:
            target_tid = str(cached.get("thread_id") or "room-main")
            sugs = cached["suggestions"]
        else:
            target_proj = proj
            target_tid = tid
            sug_res = self.workers.suggest_resume(proj, tid, use_ai=False)
            sugs = sug_res.get("suggestions") or []
            with self._lock:
                self._last_suggestions = {"project_id": proj["id"], "thread_id": tid, "suggestions": sugs, "ts": time.time()}

        if idx >= len(sugs):
            self.send_text(open_id, f"❌ 当前仅有 {len(sugs)} 条续跑建议，发送 `/suggest` 查看。")
            return
        chosen = sugs[idx]
        sug_targets = [t for t in (chosen.get("targets") or []) if t in ALL_AGENT_IDS] or ["antigravity-arch"]
        prompt_txt = str(chosen.get("prompt") or "").strip()
        self._dispatch_remote_chat(open_id, target_proj, target_tid, sug_targets, prompt_txt, label=f"续跑建议 #{idx + 1}")

    def _handle_owner_command(self, open_id: str, text: str) -> None:
        cfg = self.get_config()
        allowed = cfg.get("allowed_open_id") or ""
        low = text.strip().lower()

        if low in ("/whoami", "whoami"):
            bound_str = "已绑定为你本人 ✅" if allowed == open_id else ("尚未绑定，请在电脑端查看验证码后发送 `/bind <验证码>`" if not allowed else "已绑定其他账号")
            self.send_text(open_id, f"你的 open_id:\n{open_id}\n状态: {bound_str}")
            return

        if low in ("/bind", "bind") or low.startswith("/bind ") or low.startswith("bind "):
            self._handle_bind_command(open_id, text, allowed)
            return

        if not allowed:
            self.send_text(open_id, "🔒 安全保护：尚未绑定管理员。请在电脑端 Agent Hub 顶部「📱 飞书」查看 6 位验证码后发送 `/bind <验证码>`。")
            return
        if open_id != allowed:
            self.send_text(open_id, "⛔ 未授权：Agent Hub 仅响应已绑定的唯一管理员指令。")
            return

        if low in ("/help", "help", "帮助", "?"):
            self.send_card(open_id, "📱 Agent Hub 遥控指令说明", HELP_TEXT, template="blue")
            return

        if low == "/proj" or low.startswith("/proj "):
            self._cmd_proj(open_id, text, cfg)
            return

        proj, tid = self._resolve_active_project(cfg)
        if not proj:
            self.send_text(open_id, "❌ 当前没有任何项目，请先在电脑端创建或导入项目。")
            return
        pid = proj["id"]

        if low.startswith("/thread "):
            new_tid = text[8:].strip().lstrip("#").replace(" ", "-")
            if new_tid:
                self._set_runtime_pointer(project_id=pid, thread_id=new_tid)
                self.send_text(open_id, f"✅ 已切换当前频道为：#{new_tid}（项目 {proj['name']}）")
            return

        if low in ("/status", "status", "状态"):
            self._cmd_status(open_id, proj, tid)
            return

        if low in ("/stop", "stop", "急停"):
            killed = self.workers.stop_all_for_project(pid)
            self.send_text(open_id, f"⏹️ 已急停项目 {proj['name']}：关闭自动接力并终止 {len(killed)} 个运行/排队任务。")
            return

        if low in ("/reset", "reset", "重置会话"):
            cleared = self.db.clear_session(pid, tid)
            self.events.publish(pid, {"type": "sessions_updated", "thread_id": tid})
            self.send_text(open_id, f"🧹 已清空 {proj['name']} #{tid} 的 {cleared} 个缓存会话，下一轮将轻装冷启动。")
            return

        if low.startswith("/switch"):
            self._cmd_switch(open_id, proj, text)
            return

        if low in ("/suggest", "suggest", "建议", "续跑建议"):
            sug_res = self.workers.suggest_resume(proj, tid, use_ai=False)
            suggestions = sug_res.get("suggestions") or []
            with self._lock:
                self._last_suggestions = {"project_id": pid, "thread_id": tid, "suggestions": suggestions, "ts": time.time()}
            lines = [f"**项目**：`{proj['name']}` · **频道**：`#{tid}`", f"**诊断**：{sug_res.get('diagnosis', '')}", ""]
            for idx, s in enumerate(suggestions[:3], 1):
                lines.append(f"**{idx}.** {s.get('label', '续跑')}（→ `{', '.join(s.get('targets') or [])}`）")
            lines.append("\n直接回复数字 `1` / `2` / `3` 即可立即执行！")
            self.send_card(open_id, f"💡 智能续跑建议 · {proj['name']}", "\n".join(lines), template="indigo")
            return

        if low in ("1", "2", "3"):
            self._cmd_exec_suggestion(open_id, proj, tid, int(low) - 1)
            return

        mention_targets = parse_agent_mentions(text, allow_all=True)
        if not mention_targets:
            self.send_text(
                open_id,
                f"未识别到目标席位（当前项目：{proj['name']} #{tid}）。\n"
                "请用 `@wb` / `@cx` / `@ag` / `@all` 开头发送指令，或回复 `1`/`2`/`3` 执行续跑建议，发送 `/help` 查看全部命令。",
            )
            return

        self._dispatch_remote_chat(open_id, proj, tid, mention_targets, text, label="手机远程指令")

    def _dispatch_remote_chat(
        self,
        open_id: str,
        proj: dict[str, Any],
        tid: str,
        targets: list[str],
        text: str,
        label: str = "手机远程指令",
    ) -> None:
        pid = proj["id"]
        self.db.ensure_channel(pid, tid, kind="group")
        self.db.set_relay_hop(pid, tid, 0, pause_reason=None)
        try:
            if self.mail:
                self.mail.send_message(
                    project_key=proj["project_key"],
                    sender_name="project-owner",
                    recipients=targets,
                    subject=f"[{tid}] 群聊指令（飞书遥控）",
                    body_md=text,
                    thread_id=tid,
                    importance="normal",
                    repo_path=proj["repo_path"],
                )
        except Exception as e:
            self.send_text(open_id, f"❌ 写入 Agent Mail 失败：{e}")
            return

        dispatched = self.workers.enqueue_batch(
            proj,
            targets,
            tid,
            text,
            targets,
            trigger_source="human",
            relay_hop=0,
        )
        self.events.publish(pid, {"type": "message_added", "thread_id": tid, "from": "project-owner"})
        dis_str = ", ".join(f"{x['agent']}{'(已合并)' if x.get('coalesced') else ''}" for x in dispatched) or "无可用席位"
        self.send_text(open_id, f"✅ 已执行「{label}」\n项目：{proj['name']} (#{tid})\n已调度：{dis_str}")
