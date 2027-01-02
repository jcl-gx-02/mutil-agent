#!/usr/bin/env python3
"""
Streamable HTTP MCP client for mcp_agent_mail_rust with smart per-project caching.
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import os
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

DEFAULT_AGENT_MAIL_URL = os.environ.get("AGENT_MAIL_URL", "http://127.0.0.1:8765/mcp/")

CORE_AGENTS = ("project-owner", "workbuddy-pm", "codex-dev", "antigravity-arch")
MAX_MAIL_BODY_BYTES = 512 * 1024  # Safe cap well below Agent Mail's 1 MB hard limit


def _truncate_body_utf8(body_md: str, max_bytes: int = MAX_MAIL_BODY_BYTES) -> str:
    """Safely cap UTF-8 byte length while preserving head context and tail conclusions/errors."""
    raw = (body_md or "").encode("utf-8", errors="replace")
    if len(raw) <= max_bytes:
        return body_md or ""
    notice = (
        f"\n\n... [内容过长，原始体积 {len(raw):,} bytes 已超过 Agent Mail 安全上限，"
        "中间部分已自动省略；完整输出请查看右侧「📜 日志」或本地交付文档] ...\n\n"
    )
    notice_bytes = len(notice.encode("utf-8"))
    budget = max(4096, max_bytes - notice_bytes)
    head_budget = int(budget * 0.35)
    tail_budget = budget - head_budget
    head = raw[:head_budget].decode("utf-8", errors="ignore").rstrip()
    tail = raw[-tail_budget:].decode("utf-8", errors="ignore").lstrip()
    return head + notice + tail


def resolve_token(repo_path: str | None = None) -> str:
    if repo_path:
        tf = Path(repo_path) / ".agent-mail.token"
        if tf.exists():
            tok = tf.read_text(encoding="utf-8").strip()
            if tok:
                return tok
    env_tok = os.environ.get("AGENT_MAIL_BEARER_TOKEN", "").strip()
    if env_tok:
        return env_tok
    hub_tok = Path(__file__).resolve().parent / "data" / ".agent-mail.token"
    if hub_tok.exists():
        return hub_tok.read_text(encoding="utf-8").strip()
    return ""


def _validate_http_url(url: str) -> str:
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError(f"Unsupported Agent Mail URL scheme or host: {url!r}")
    return url


class AgentMailClient:
    def __init__(self, url: str = DEFAULT_AGENT_MAIL_URL) -> None:
        self.url = _validate_http_url(url)
        self._state_lock = threading.Lock()
        self._sessions: dict[str, str] = {}
        self._init_locks: dict[str, threading.Lock] = {}
        self._req_id = 0
        # Per-project message cache: project_key -> (ts, messages, err)
        self._cache_lock = threading.Lock()
        self._msg_cache: dict[str, tuple[float, list[dict[str, Any]], str | None]] = {}

    def _next_id(self) -> int:
        with self._state_lock:
            self._req_id += 1
            return self._req_id

    def _get_session_id(self, token: str) -> str | None:
        with self._state_lock:
            return self._sessions.get(token)

    def _set_session_id(self, token: str, sid: str | None) -> None:
        with self._state_lock:
            if sid:
                self._sessions[token] = sid
            else:
                self._sessions.pop(token, None)

    def _get_init_lock(self, token: str) -> threading.Lock:
        with self._state_lock:
            lock = self._init_locks.get(token)
            if lock is None:
                lock = threading.Lock()
                self._init_locks[token] = lock
            return lock

    def _post_rpc(self, payload: dict[str, Any], token: str, timeout: float = 15.0) -> dict[str, Any]:
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        if token:
            headers["Authorization"] = f"Bearer {token}"
        sid_cur = self._get_session_id(token)
        if sid_cur:
            headers["Mcp-Session-Id"] = sid_cur

        data = json.dumps(payload).encode("utf-8")
        req = urllib.request.Request(self.url, data=data, headers=headers, method="POST")
        with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310 (scheme validated in __init__)
            sid = resp.headers.get("Mcp-Session-Id") or resp.headers.get("mcp-session-id")
            if sid:
                self._set_session_id(token, sid)
            ctype = resp.headers.get("Content-Type", "")
            raw = resp.read().decode("utf-8", errors="replace")
            if "text/event-stream" in ctype:
                last_json: dict[str, Any] = {}
                for line in raw.splitlines():
                    if line.startswith("data:"):
                        chunk = line[5:].strip()
                        if chunk:
                            try:
                                last_json = json.loads(chunk)
                            except Exception:
                                pass
                return last_json
            return json.loads(raw) if raw.strip() else {}

    def _ensure_session(self, token: str) -> None:
        if self._get_session_id(token):
            return
        with self._get_init_lock(token):
            if self._get_session_id(token):
                return
            init_payload = {
                "jsonrpc": "2.0",
                "id": self._next_id(),
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "clientInfo": {"name": "agent-hub-v3", "version": "3.4.1"},
                },
            }
            self._post_rpc(init_payload, token=token)

    def call_tool(
        self,
        tool_name: str,
        arguments: dict[str, Any],
        repo_path: str | None = None,
        timeout: float = 20.0,
        retry_on_error: bool = True,
    ) -> Any:
        token = resolve_token(repo_path)
        for attempt in range(2):
            try:
                self._ensure_session(token)
                payload = {
                    "jsonrpc": "2.0",
                    "id": self._next_id(),
                    "method": "tools/call",
                    "params": {"name": tool_name, "arguments": arguments},
                }
                res = self._post_rpc(payload, token=token, timeout=timeout)
                if "error" in res:
                    raise RuntimeError(str(res["error"]))
                result = res.get("result", {})
                if isinstance(result, dict):
                    if "structuredContent" in result and result["structuredContent"] is not None:
                        return result["structuredContent"]
                    content = result.get("content", [])
                    if isinstance(content, list) and content:
                        texts = [
                            c.get("text", "")
                            for c in content
                            if isinstance(c, dict) and c.get("type") == "text"
                        ]
                        joined = "\n".join(texts).strip()
                        if result.get("isError"):
                            raise RuntimeError(joined or "MCP tool returned error")
                        try:
                            return json.loads(joined)
                        except Exception:
                            return joined
                return result
            except urllib.error.HTTPError as e:
                # 400/404 indicates stale Mcp-Session-Id rejected before executing the tool
                if e.code in (400, 404) and attempt == 0:
                    self._set_session_id(token, None)
                    continue
                raise
            except Exception:
                if retry_on_error and attempt == 0:
                    self._set_session_id(token, None)
                    continue
                raise

    def check_health(self) -> bool:
        try:
            url = _validate_http_url(self.url.split("/mcp")[0] + "/health/liveness")
            with urllib.request.urlopen(url, timeout=2.5) as resp:  # noqa: S310
                return resp.status == 200
        except Exception:
            return False

    def invalidate_cache(self, project_key: str) -> None:
        with self._cache_lock:
            self._msg_cache.pop(project_key, None)

    def fetch_project_messages(
        self,
        project_key: str,
        repo_path: str | None = None,
        limit_per_agent: int = 200,
        max_age_sec: float = 3.0,
        force: bool = False,
    ) -> tuple[list[dict[str, Any]], str | None]:
        now = time.time()
        if not force:
            with self._cache_lock:
                cached = self._msg_cache.get(project_key)
                if cached and (now - cached[0]) < max_age_sec:
                    return cached[1], cached[2]

        by_id: dict[Any, dict[str, Any]] = {}
        succeeded = 0
        last_err: str | None = None

        def _fetch_one(agent_name: str) -> tuple[str, Any, str | None]:
            try:
                res = self.call_tool(
                    "fetch_inbox",
                    {
                        "project_key": project_key,
                        "agent_name": agent_name,
                        "limit": limit_per_agent,
                        "include_bodies": True,
                        "mark_read": False,
                    },
                    repo_path=repo_path,
                    retry_on_error=True,
                )
                return agent_name, res, None
            except Exception as e:
                return agent_name, None, str(e)

        with ThreadPoolExecutor(max_workers=len(CORE_AGENTS)) as pool:
            futures = [pool.submit(_fetch_one, ag) for ag in CORE_AGENTS]
            for fut in as_completed(futures):
                agent_name, res, err_item = fut.result()
                if err_item is not None:
                    last_err = err_item
                    continue
                succeeded += 1
                items = res if isinstance(res, list) else (res.get("messages", []) if isinstance(res, dict) else [])
                for item in items:
                    if not isinstance(item, dict):
                        continue
                    subj = str(item.get("subject") or "")
                    if subj.startswith("Contact approved:") or subj.startswith("Contact requested:"):
                        continue
                    mid = item.get("id")
                    if mid not in by_id:
                        entry = dict(item)
                        entry["recipients"] = [agent_name]
                        by_id[mid] = entry
                    elif agent_name not in by_id[mid]["recipients"]:
                        by_id[mid]["recipients"].append(agent_name)

        err = last_err if succeeded == 0 else None
        messages = list(by_id.values())
        messages.sort(key=lambda m: (str(m.get("created_ts", "")), int(m.get("id", 0) or 0)))

        with self._cache_lock:
            self._msg_cache[project_key] = (time.time(), messages, err)
        return messages, err

    def send_message(
        self,
        project_key: str,
        sender_name: str,
        recipients: list[str],
        subject: str,
        body_md: str,
        thread_id: str,
        importance: str = "normal",
        repo_path: str | None = None,
    ) -> Any:
        clean_to = [r for r in recipients if r != sender_name]
        if not clean_to:
            clean_to = ["project-owner"] if sender_name != "project-owner" else ["antigravity-arch"]
        safe_body = _truncate_body_utf8(body_md)
        res = self.call_tool(
            "send_message",
            {
                "project_key": project_key,
                "sender_name": sender_name,
                "to": clean_to,
                "subject": subject[:120],
                "body_md": safe_body,
                "thread_id": thread_id,
                "importance": importance,
            },
            repo_path=repo_path,
            retry_on_error=False,
        )
        self.invalidate_cache(project_key)
        return res

    def ensure_project_and_agents(self, project_key: str, repo_path: str | None = None) -> dict[str, Any]:
        proj_info = self.call_tool("ensure_project", {"human_key": project_key}, repo_path=repo_path)
        roles = [
            ("project-owner", "agent-hub-v3", "human", "Human project owner & orchestrator via Agent Hub v3"),
            ("workbuddy-pm", "codebuddy-cli", "codebuddy", "Requirements, PRD/docs, data analysis & reports (docs/, data/, reports/)"),
            ("codex-dev", "codex-cli", "codex", "Independent branch coding & unit tests (agent/codex)"),
            ("antigravity-arch", "antigravity-cli", "gemini", "Architecture design, bd breakdown, integration & code review (agent/antigravity)"),
        ]
        registered = []
        for name, program, model, desc in roles:
            res = self.call_tool(
                "register_agent",
                {
                    "project_key": project_key,
                    "name": name,
                    "program": program,
                    "model": model,
                    "task_description": desc,
                },
                repo_path=repo_path,
            )
            registered.append(res.get("name", name) if isinstance(res, dict) else name)
        return {"project": proj_info, "agents": registered}
