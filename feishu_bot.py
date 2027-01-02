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
import threading
import time
import warnings
from collections import deque
from typing import Any

from db import HubDB, utc_now
from project_ops import AGENTS_META, ENGINE_META, get_beads_issues, resolve_executable
from workers import get_slot_engine_cfg, smart_compress_body

# Ensure domestic Feishu API traffic bypasses local proxy (so alerts still deliver even when proxy drops!)
_cur_no_proxy = os.environ.get("NO_PROXY") or os.environ.get("no_proxy") or ""
_feishu_hosts = ("open.feishu.cn", ".feishu.cn", "feishu.cn")
_no_proxy_parts = [p.strip() for p in _cur_no_proxy.split(",") if p.strip()]
for _h in _feishu_hosts:
    if _h not in _no_proxy_parts:
        _no_proxy_parts.append(_h)
os.environ["NO_PROXY"] = ",".join(_no_proxy_parts)
os.environ["no_proxy"] = os.environ["NO_PROXY"]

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
        self._api_client: Any = None
        self._stop_requested = False

        self._connected = False
        self._status_text = "未启用"
        self._last_error: str | None = None
        self._last_connected_at: str | None = None
        self._seen_msg_ids: deque[str] = deque(maxlen=200)
        self._recent_push_keys: dict[str, float] = {}
        self._last_suggestions: dict[str, Any] = {}  # {project_id, thread_id, suggestions, ts}

    # ---------- Config Management ----------

    def get_config(self) -> dict[str, Any]:
        saved = self.db.get_app_setting("feishu", {})
        cfg = dict(DEFAULT_FEISHU_CFG)
        if isinstance(saved, dict):
            for k in DEFAULT_FEISHU_CFG:
                if k in saved:
                    cfg[k] = saved[k]
        return cfg

    def get_public_status(self) -> dict[str, Any]:
        cfg = self.get_config()
        with self._lock:
            connected = self._connected
            status_text = self._status_text
            last_error = self._last_error
            last_connected_at = self._last_connected_at
        return {
            "ok": True,
            "sdk_installed": LARK_AVAILABLE,
            "enabled": bool(cfg["enabled"]),
            "app_id": cfg["app_id"],
            "has_secret": bool(cfg["app_secret"]),
            "allowed_open_id": cfg["allowed_open_id"],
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
        cfg = self.get_config()
        if "enabled" in patch:
            cfg["enabled"] = bool(patch["enabled"])
        if "app_id" in patch:
            cfg["app_id"] = str(patch["app_id"] or "").strip()
        # Only overwrite app_secret when user explicitly enters a non-empty value
        if "app_secret" in patch and str(patch["app_secret"] or "").strip():
            cfg["app_secret"] = str(patch["app_secret"]).strip()
        if patch.get("clear_secret"):
            cfg["app_secret"] = ""
        if "allowed_open_id" in patch:
            cfg["allowed_open_id"] = str(patch["allowed_open_id"] or "").strip()
        if "active_project_id" in patch:
            cfg["active_project_id"] = str(patch["active_project_id"] or "").strip()
        if "active_thread_id" in patch and str(patch["active_thread_id"] or "").strip():
            cfg["active_thread_id"] = str(patch["active_thread_id"]).strip()
        if "notify_on_interrupt" in patch:
            cfg["notify_on_interrupt"] = bool(patch["notify_on_interrupt"])
        if "notify_on_complete" in patch:
            cfg["notify_on_complete"] = bool(patch["notify_on_complete"])

        self.db.set_app_setting("feishu", cfg)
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
            t = self._thread
            self._ws_client = None
            self._ws_loop = None
            self._thread = None
            self._connected = False
            self._status_text = "已停止"

        if ws is not None:
            try:
                ws._auto_reconnect = False
            except Exception:
                pass
            if loop is not None and not loop.is_closed():
                try:
                    asyncio.run_coroutine_threadsafe(ws._disconnect(), loop)
                except Exception:
                    pass
                try:
                    loop.call_soon_threadsafe(loop.stop)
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

        async def _runner() -> None:
            while not self._stop_requested:
                try:
                    await ws._connect()
                    with self._lock:
                        self._connected = True
                        self._status_text = "● 飞书长连接在线"
                        self._last_error = None
                        self._last_connected_at = utc_now()
                    ping_task = asyncio.create_task(ws._ping_loop())
                    try:
                        while not self._stop_requested and getattr(ws, "_conn", None) is not None:
                            await asyncio.sleep(1.0)
                    finally:
                        ping_task.cancel()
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
                    if self._stop_requested:
                        break
                    await asyncio.sleep(6.0)
                else:
                    if self._stop_requested:
                        break
                    with self._lock:
                        self._connected = False
                        self._status_text = "● 断开重连中"
                    await asyncio.sleep(3.0)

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

        # Anti-spam short deduplication window (3s)
        dedupe_key = f"{project_id}:{thread_id}:{kind}:{payload.get('agent', '')}:{payload.get('reason', '')[:40]}"
        now = time.time()
        with self._lock:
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

        # Follow the latest active project/thread so user can immediately reply `1` or `@ag ...`
        cfg["active_project_id"] = project_id
        cfg["active_thread_id"] = thread_id
        self.db.set_app_setting("feishu", cfg)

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

    def _handle_owner_command(self, open_id: str, text: str) -> None:
        cfg = self.get_config()
        allowed = cfg.get("allowed_open_id") or ""
        low = text.strip().lower()

        # 1. Identity & Binding commands
        if low in ("/whoami", "whoami"):
            bound_str = "已绑定为你本人 ✅" if allowed == open_id else ("尚未绑定，发送 `/bind` 即可绑定" if not allowed else "已绑定其他账号")
            self.send_text(open_id, f"你的 open_id:\n{open_id}\n状态: {bound_str}")
            return

        if low in ("/bind", "bind"):
            if allowed and allowed != open_id:
                self.send_text(open_id, "⛔ 已绑定其他管理员，如需更换请在本地电脑 Agent Hub 网页端修改。")
                return
            cfg["allowed_open_id"] = open_id
            self.db.set_app_setting("feishu", cfg)
            self.send_card(open_id, "✅ 管理员绑定成功", f"已将你（`{open_id}`）设为唯一授权遥控者。\n\n{HELP_TEXT}", template="green")
            return

        # 2. Strict Whitelist Guard
        if not allowed:
            self.send_text(open_id, "🔒 安全保护：尚未绑定管理员。请先发送 `/bind` 将你本人绑定为唯一遥控者。")
            return
        if open_id != allowed:
            self.send_text(open_id, "⛔ 未授权：Agent Hub 仅响应已绑定的唯一管理员指令。")
            return

        # 3. Help
        if low in ("/help", "help", "帮助", "?"):
            self.send_card(open_id, "📱 Agent Hub 遥控指令说明", HELP_TEXT, template="blue")
            return

        # 4. Project listing & switching
        if low == "/proj" or low.startswith("/proj "):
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
            cfg["active_project_id"] = target_p["id"]
            cfg["active_thread_id"] = "room-main"
            self.db.set_app_setting("feishu", cfg)
            self.send_text(open_id, f"✅ 已切换当前遥控项目为：{target_p['name']}（频道 #room-main）")
            return

        proj, tid = self._resolve_active_project(cfg)
        if not proj:
            self.send_text(open_id, "❌ 当前没有任何项目，请先在电脑端创建或导入项目。")
            return
        pid = proj["id"]

        # 5. Switch thread
        if low.startswith("/thread "):
            new_tid = text[8:].strip().lstrip("#").replace(" ", "-")
            if new_tid:
                cfg["active_thread_id"] = new_tid
                self.db.set_app_setting("feishu", cfg)
                self.send_text(open_id, f"✅ 已切换当前频道为：#{new_tid}（项目 {proj['name']}）")
            return

        # 6. Status
        if low in ("/status", "status", "状态"):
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
            return

        # 7. Emergency Stop
        if low in ("/stop", "stop", "急停"):
            killed = self.workers.stop_all_for_project(pid)
            self.send_text(open_id, f"⏹️ 已急停项目 {proj['name']}：关闭自动接力并终止 {len(killed)} 个运行/排队任务。")
            return

        # 8. Reset Thread Sessions
        if low in ("/reset", "reset", "重置会话"):
            cleared = self.db.clear_session(pid, tid)
            self.events.publish(pid, {"type": "sessions_updated", "thread_id": tid})
            self.send_text(open_id, f"🧹 已清空 {proj['name']} #{tid} 的 {cleared} 个缓存会话，下一轮将轻装冷启动。")
            return

        # 9. Hot-Switch Slot Engine: /switch <wb|cx|ag> <codebuddy|codex|agy>
        if low.startswith("/switch"):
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
            self.db.update_project_settings(pid, {slot_key: {"engine": new_eng, "model": ""}})
            cleared = self.db.clear_project_sessions(pid, agent=agent_id)
            self.events.publish(pid, {"type": "config_updated", "sessions_cleared": cleared})
            self.send_text(open_id, f"✅ 已将 `{proj['name']}` 的 `{agent_id}` 席位热切换为引擎 `{new_eng}`（默认模型），并清理了 {cleared} 个旧会话。")
            return

        # 10. Resume Suggestion Lookup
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

        # 11. Quick Execute Suggestion `1` / `2` / `3`
        if low in ("1", "2", "3"):
            idx = int(low) - 1
            with self._lock:
                cached = dict(self._last_suggestions)
            if not cached or cached.get("project_id") != pid or cached.get("thread_id") != tid or not cached.get("suggestions"):
                sug_res = self.workers.suggest_resume(proj, tid, use_ai=False)
                cached = {"project_id": pid, "thread_id": tid, "suggestions": sug_res.get("suggestions") or []}
                with self._lock:
                    self._last_suggestions = {**cached, "ts": time.time()}
            sugs = cached.get("suggestions") or []
            if idx >= len(sugs):
                self.send_text(open_id, f"❌ 当前仅有 {len(sugs)} 条续跑建议，发送 `/suggest` 查看。")
                return
            chosen = sugs[idx]
            targets = [t for t in (chosen.get("targets") or []) if t in ("workbuddy-pm", "codex-dev", "antigravity-arch")] or ["antigravity-arch"]
            prompt_txt = str(chosen.get("prompt") or "").strip()
            self._dispatch_remote_chat(open_id, proj, tid, targets, prompt_txt, label=f"续跑建议 #{idx + 1}")
            return

        # 12. Direct Chat Dispatch: @wb / @cx / @ag / @all ...
        targets: list[str] = []
        if re.search(r"(?i)@(?:all|全体)\b|@全体", text):
            targets = ["workbuddy-pm", "codex-dev", "antigravity-arch"]
        else:
            for agent_id, pat in (
                ("workbuddy-pm", r"(?i)@(?:workbuddy-pm|workbuddy|wb)\b"),
                ("codex-dev", r"(?i)@(?:codex-dev|codex|cx)\b"),
                ("antigravity-arch", r"(?i)@(?:antigravity-arch|antigravity|agy|ag)\b"),
            ):
                if re.search(pat, text):
                    targets.append(agent_id)

        if not targets:
            self.send_text(
                open_id,
                f"未识别到目标席位（当前项目：{proj['name']} #{tid}）。\n"
                "请用 `@wb` / `@cx` / `@ag` / `@all` 开头发送指令，或回复 `1`/`2`/`3` 执行续跑建议，发送 `/help` 查看全部命令。",
            )
            return

        self._dispatch_remote_chat(open_id, proj, tid, targets, text, label="手机远程指令")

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
