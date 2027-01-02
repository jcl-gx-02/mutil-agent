#!/usr/bin/env python3
"""
v3.2 Multi-Project Worker Scheduler:
  - Coalescing queue + Late context binding
  - CLI Session Reuse (codex exec resume / agy --resume / codebuddy --resume --resume-create-missing)
  - Smart context preservation (3000-char head+tail for latest handoff, delta prompts on resume)
  - Parallel Fan-Out & Automatic Fan-In Barrier (prevents premature downstream triggers)
  - Cross-Worktree read visibility (--add-dir) + agy stream-json live step streaming
  - Dual timeout (idle silence timeout + hard max timeout) + full Windows process-tree kill
  - Smart Resume Suggester
"""

from __future__ import annotations

from collections import deque
import json
import os
import re
import subprocess
import tempfile
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Callable

from db import HubDB, utc_now
from mail_client import AgentMailClient
from project_ops import (
    AGENTS_META,
    ENGINE_META,
    build_env,
    get_beads_issues,
    get_beads_ready,
    get_project_worktrees,
    invalidate_project_caches,
    resolve_executable,
)

ANSI_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")
CODEX_SID_RE = re.compile(r"(?im)^\s*session\s+id\s*:\s*([0-9a-f-]{8,64})\s*$")
QUOTA_ERROR_RE = re.compile(
    r"(?i)(hit your usage limit|usage limit|quota exceeded|insufficient_quota|rate limit|too many requests|credit balance is too low|billing hard limit|out of credits|\b429\b|try again at )"
)
ERROR_LINE_RE = re.compile(
    r"(?i)(^\s*error\s*:|usage limit|quota|rate limit|\b401\b|\b403\b|\b429\b|unauthorized|permission|not found|traceback|exception|fatal|failed)"
)

SLOT_DEFAULTS: dict[str, tuple[str, str]] = {
    "workbuddy-pm": ("workbuddy", "codebuddy"),
    "codex-dev": ("codex", "codex"),
    "antigravity-arch": ("antigravity", "agy"),
}

SESSION_MAX_TURNS = 10
SESSION_MAX_TOKENS = 250_000
SESSION_MAX_STEPS = 80
MAX_CONSECUTIVE_AGY_ERRORS = 5
MAX_LIVE_LOG_CHARS = 256_000
AGY_PROMPT_SPILL_THRESHOLD = 4000
NETWORK_RESET_RE = re.compile(r"(?i)(wsasend|forcibly closed|connection reset|network issue|timed out|eof|broken pipe)")

ALL_AGENT_IDS: tuple[str, ...] = ("workbuddy-pm", "codex-dev", "antigravity-arch")
AGENT_MENTION_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("workbuddy-pm", re.compile(r"(?i)@(?:workbuddy-pm|workbuddy|wb)(?=$|[\s,，。.:：;；)\]）】!！?？])")),
    ("codex-dev", re.compile(r"(?i)@(?:codex-dev|codex|cx)(?=$|[\s,，。.:：;；)\]）】!！?？])")),
    ("antigravity-arch", re.compile(r"(?i)@(?:antigravity-arch|antigravity|agy|ag)(?=$|[\s,，。.:：;；)\]）】!！?？])")),
)
ALL_MENTION_RE = re.compile(r"(?i)@(?:all|全体)(?=$|[\s,，。.:：;；)\]）】!！?？])")


def parse_agent_mentions(
    text: str,
    *,
    exclude: str | None = None,
    allow_all: bool = False,
) -> list[str]:
    """Unified word-boundary @mention parser shared by workers, server, and Feishu bridge."""
    if not text:
        return []
    if allow_all and ALL_MENTION_RE.search(text):
        return [a for a in ALL_AGENT_IDS if a != exclude]
    found: list[str] = []
    for agent_id, pat in AGENT_MENTION_PATTERNS:
        if agent_id == exclude:
            continue
        if pat.search(text) and agent_id not in found:
            found.append(agent_id)
    return found


def get_slot_engine_cfg(settings: dict[str, Any], agent_name: str) -> tuple[str, str, dict[str, Any]]:
    """Return (slot_key, active_engine, slot_cfg_dict) decoupled from logical seat identity."""
    slot_key, default_eng = SLOT_DEFAULTS.get(agent_name, ("antigravity", "agy"))
    cfg = settings.get(slot_key, {}) if isinstance(settings, dict) else {}
    eng = str(cfg.get("engine") or default_eng).strip().lower()
    if eng not in ENGINE_META:
        eng = default_eng
    return slot_key, eng, cfg


def detect_quota_error(text: str) -> str | None:
    """Detect CLI quota/usage-limit/rate-limit errors and return the cleanest diagnostic line."""
    if not text:
        return None
    for line in reversed(text.splitlines()):
        clean = line.strip()
        if clean and QUOTA_ERROR_RE.search(clean):
            return clean[:320]
    m = QUOTA_ERROR_RE.search(text)
    if m:
        start = max(0, m.start() - 60)
        return text[start : m.end() + 180].strip().replace("\n", " ")[:320]
    return None


def extract_concise_failure_log(full_log: str, max_chars: int = 6000) -> str:
    """Prevent multi-megabyte raw CLI stdout dumps from overflowing Agent Mail's 1 MB body limit."""
    text = (full_log or "").strip()
    if len(text) <= max_chars:
        return text

    key_lines: list[str] = []
    seen: set[str] = set()
    for line in text.splitlines():
        s = line.strip()
        if s and ERROR_LINE_RE.search(s):
            k = s[:200]
            if k not in seen:
                seen.add(k)
                key_lines.append(s[:300])
    # Keep the latest 8 unique error lines (most relevant)
    key_lines = key_lines[-8:]

    tail_budget = max(1800, max_chars - 1600)
    tail_snippet = text[-tail_budget:].lstrip()
    parts: list[str] = []
    if key_lines:
        parts.append("**关键报错摘录**：\n```text\n" + "\n".join(key_lines) + "\n```")
    parts.append(
        f"**日志末尾摘录**（原始输出共 {len(text):,} 字符，已自动截断防止超限；完整终端日志请看右侧「📜 日志」）：\n```text\n{tail_snippet}\n```"
    )
    return "\n\n".join(parts)[: max_chars + 400]


def decode_scoped_session(raw_sid: str | None, active_engine: str, default_engine: str) -> str | None:
    """Ensure a saved session ID is only reused by the exact same CLI engine."""
    if not raw_sid:
        return None
    if ":" in raw_sid:
        eng, sid = raw_sid.split(":", 1)
        return sid if eng == active_engine and sid else None
    # Legacy v3.2 unscoped session ID: only valid for the slot's default engine
    return raw_sid if active_engine == default_engine else None


def encode_scoped_session(engine: str, raw_sid: str) -> str:
    return f"{engine}:{raw_sid}"


def strip_ansi(text: str) -> str:
    return ANSI_RE.sub("", text)


def smart_compress_body(body: str, max_chars: int = 900) -> str:
    """Keep both opening conclusion and closing action items/paths instead of blind head truncation."""
    text = (body or "").strip()
    if len(text) <= max_chars:
        return text
    head_len = int(max_chars * 0.56)
    tail_len = max_chars - head_len - 40
    if tail_len < 120:
        return text[:max_chars] + "\n...[truncated]"
    return text[:head_len].rstrip() + "\n\n... [中间明细已折叠，完整内容见群聊记录或对应文档] ...\n\n" + text[-tail_len:].lstrip()


def kill_process_tree(proc: subprocess.Popen[str]) -> None:
    if proc.poll() is not None:
        return
    if os.name == "nt":
        try:
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(proc.pid)],
                capture_output=True,
                timeout=8,
                check=False,
                creationflags=subprocess.CREATE_NO_WINDOW,
            )
        except Exception:
            pass
    try:
        proc.kill()
    except Exception:
        pass


NEEDS_HUMAN_RE = re.compile(r"(?i)(?:^|\s)\*{0,2}\[NEEDS-HUMAN\]\*{0,2}(?:\s|$|[:：])")
NEEDS_HUMAN_LINE_RE = re.compile(r"(?i)^\s*(?:[-*]\s*)?\*{0,2}\[NEEDS-HUMAN\]\*{0,2}(?:\s*$|\s*[:：])")


def parse_relay_targets(reply_text: str, sender_name: str) -> list[str]:
    """Extract next-hop agent targets strictly from explicit handoff markers.
    Only halts on an explicit standalone [NEEDS-HUMAN] directive near the handoff conclusion
    (avoiding false halts when prose summarizes a resolved historical [NEEDS-HUMAN] state).
    """
    if not reply_text:
        return []

    handoff_matches = re.findall(r"(?im)^\s*(?:[-*]\s*)?[`*]{0,2}NEXT_HANDOFF[`*]{0,2}\s*[:：]\s*(.+)$", reply_text)
    if handoff_matches:
        last_line = handoff_matches[-1].strip().strip("`*")
        if re.search(r"(?i)\bnone\b|\[needs-human\]|无|暂停|人工", last_line):
            return []
        tail_lines = [ln.strip() for ln in reply_text.splitlines() if ln.strip()][-5:]
        if any(NEEDS_HUMAN_LINE_RE.search(ln) for ln in tail_lines):
            return []
        return parse_agent_mentions(last_line, exclude=sender_name, allow_all=True)

    if NEEDS_HUMAN_RE.search(reply_text):
        return []

    for m in re.finditer(r"(?im)From\s*[-–—]?>\s*To\*{0,2}\s*[:：]\s*(.+)$", reply_text):
        line = m.group(1)
        rhs = line.split("->", 1)[1] if "->" in line else line
        rhs = re.split(r"[（(]\s*(?:抄送|cc)", rhs, flags=re.I)[0]
        targets = parse_agent_mentions(rhs, exclude=sender_name, allow_all=False)
        if targets:
            return targets

    return []


class WorkerManager:
    def __init__(
        self,
        db: HubDB,
        mail: AgentMailClient | None,
        on_event: Callable[[str, dict[str, Any]], None] | None = None,
        on_notify: Callable[[str, str, str, dict[str, Any]], None] | None = None,
    ) -> None:
        self.db = db
        self.mail = mail
        self.on_event = on_event
        self.on_notify = on_notify

        self._lock = threading.RLock()
        self._running: dict[tuple[str, str], dict[str, Any]] = {}
        self._queues: dict[tuple[str, str], list[dict[str, Any]]] = {}
        self._live_by_id: dict[str, dict[str, Any]] = {}
        self._procs: dict[str, subprocess.Popen[str]] = {}
        # Parallel wave fan-in barriers: wave_id -> state dict
        self._waves: dict[str, dict[str, Any]] = {}

    def _emit(self, project_id: str, event_type: str, data: dict[str, Any]) -> None:
        if self.on_event:
            try:
                self.on_event(project_id, {"type": event_type, **data})
            except Exception:
                pass
        if event_type == "thread_interrupted":
            self._notify(project_id, "interrupted", str(data.get("thread_id") or "room-main"), data)

    def _notify(self, project_id: str, kind: str, thread_id: str, payload: dict[str, Any]) -> None:
        if self.on_notify:
            try:
                self.on_notify(project_id, kind, thread_id, payload)
            except Exception:
                pass

    def _append_log_chunk_locked(self, job: dict[str, Any], chunk: str) -> None:
        if not chunk:
            return
        chunks = job.get("log_chunks")
        if not isinstance(chunks, deque):
            chunks = deque(chunks or [])
            job["log_chunks"] = chunks
        chunks.append(chunk)
        total = int(job.get("log_chars") or 0) + len(chunk)
        while total > MAX_LIVE_LOG_CHARS and len(chunks) > 1:
            dropped = chunks.popleft()
            total -= len(dropped)
        job["log_chars"] = total

    def get_active_runs(self, project_id: str) -> list[dict[str, Any]]:
        now = time.time()
        result: list[dict[str, Any]] = []
        with self._lock:
            for job in self._live_by_id.values():
                if job["project_id"] != project_id:
                    continue
                wids = list(job.get("wave_ids") or [])
                wall_start = job.get("wall_started_epoch", job["started_epoch"])
                result.append(
                    {
                        "run_id": job["run_id"],
                        "project_id": job["project_id"],
                        "thread_id": job["thread_id"],
                        "agent": job["agent"],
                        "status": job["status"],
                        "trigger_source": job["trigger_source"],
                        "relay_hop": job["relay_hop"],
                        "wave_id": wids[-1] if wids else None,
                        "wave_ids": wids,
                        "resumed": bool(job.get("resumed", False)),
                        "command_preview": job["command_preview"],
                        "prompt_summary": job["prompt_summary"],
                        "output_tail": job["output_tail"],
                        "coalesced_count": job.get("coalesced_count", 1),
                        "started_at": job["started_at"],
                        "elapsed_sec": int(now - wall_start),
                        "idle_sec": int(now - job.get("last_activity_epoch", now)) if job["status"] == "running" else 0,
                        "idle_timeout_sec": job.get("idle_timeout_sec", 900),
                        "max_timeout_sec": job.get("max_timeout_sec", 3600),
                    }
                )
        result.sort(key=lambda x: (0 if x["status"] == "running" else 1, x["started_at"]))
        return result

    def get_live_log(self, run_id: str) -> dict[str, Any] | None:
        snapshot: dict[str, Any] | None = None
        chunks_copy: list[str] = []
        with self._lock:
            job = self._live_by_id.get(run_id)
            if job:
                chunks_copy = list(job.get("log_chunks", ()))
                snapshot = {
                    "run_id": run_id,
                    "project_id": job["project_id"],
                    "thread_id": job["thread_id"],
                    "agent": job["agent"],
                    "status": job["status"],
                    "command_preview": job["command_preview"],
                    "output_tail": job["output_tail"],
                    "error": job.get("error"),
                    "started_at": job["started_at"],
                    "finished_at": None,
                }
        if snapshot is not None:
            snapshot["full_log"] = "".join(chunks_copy)
            return snapshot
        return self.db.get_run_detail(run_id)

    def create_wave(self, project_id: str, thread_id: str, agents: list[str], relay_hop: int = 0) -> str | None:
        """Create a Fan-In synchronization barrier when dispatching 2+ agents in parallel."""
        unique = list(dict.fromkeys(agents))
        if len(unique) < 2:
            return None
        wave_id = "wave-" + uuid.uuid4().hex[:8]
        with self._lock:
            self._waves[wave_id] = {
                "wave_id": wave_id,
                "project_id": project_id,
                "thread_id": thread_id,
                "pending_agents": set(unique),
                "completed_agents": [],
                "deferred_handoffs": [],
                "relay_hop": relay_hop,
            }
        return wave_id

    def enqueue_batch(
        self,
        project: dict[str, Any],
        agents: list[str],
        thread_id: str,
        instruction: str,
        recipients_in_thread: list[str],
        trigger_source: str = "human",
        relay_hop: int = 0,
    ) -> list[dict[str, Any]]:
        """Dispatch one or multiple agents; automatically attaches a Fan-In wave barrier when 2+ agents run in parallel."""
        settings = project["settings"]
        eligible: list[str] = []
        for a in agents:
            _, active_eng, cfg = get_slot_engine_cfg(settings, a)
            if not cfg.get("auto_dispatch", True):
                continue
            primary_bin = ENGINE_META[active_eng]["bin"]
            fb_eng = str(cfg.get("fallback_engine") or "").strip().lower()
            fb_bin = ENGINE_META[fb_eng]["bin"] if fb_eng in ENGINE_META else ""
            if resolve_executable(primary_bin) or (fb_bin and resolve_executable(fb_bin)):
                eligible.append(a)

        use_barrier = bool(settings.get("relay", {}).get("fan_in_barrier", True))
        wave_id = self.create_wave(project["id"], thread_id, eligible, relay_hop=relay_hop) if (use_barrier and len(eligible) >= 2) else None
        dispatched: list[dict[str, Any]] = []
        for a in eligible:
            res = self.enqueue(
                project,
                a,
                thread_id,
                instruction,
                recipients_in_thread,
                trigger_source=trigger_source,
                relay_hop=relay_hop,
                wave_id=wave_id,
            )
            dispatched.append({"agent": a, "wave_id": wave_id, **res})
        return dispatched

    def enqueue(
        self,
        project: dict[str, Any],
        agent_name: str,
        thread_id: str,
        instruction: str,
        recipients_in_thread: list[str],
        trigger_source: str = "human",
        relay_hop: int = 0,
        wave_id: str | None = None,
    ) -> dict[str, Any]:
        """Enqueue a run with coalescing: at most 1 queued slot per (project, agent, thread)."""
        pid = project["id"]
        slot_key = (pid, agent_name)

        with self._lock:
            queue = self._queues.setdefault(slot_key, [])
            for existing in queue:
                if existing["thread_id"] == thread_id:
                    existing["coalesced_count"] = existing.get("coalesced_count", 1) + 1
                    existing["instruction"] = existing["instruction"] + "\n\n[合并追加指令]\n" + instruction
                    existing["prompt_summary"] = instruction[:120]
                    existing["recipients_in_thread"] = list(
                        dict.fromkeys(existing.get("recipients_in_thread", []) + list(recipients_in_thread))
                    )
                    if trigger_source == "human":
                        existing["trigger_source"] = "human"
                        existing["relay_hop"] = 0
                    else:
                        existing["relay_hop"] = max(existing["relay_hop"], relay_hop)
                    if wave_id:
                        wids = existing.setdefault("wave_ids", [])
                        if wave_id not in wids:
                            wids.append(wave_id)
                    self.db.update_run(existing["run_id"], prompt_summary=existing["prompt_summary"], relay_hop=existing["relay_hop"])
                    self._emit(pid, "runs_updated", {"coalesced": existing["run_id"]})
                    return {"run_id": existing["run_id"], "coalesced": True}

            run_id = uuid.uuid4().hex[:8]
            now_iso = utc_now()
            now_ep = time.time()
            job: dict[str, Any] = {
                "run_id": run_id,
                "project_id": pid,
                "thread_id": thread_id,
                "agent": agent_name,
                "status": "queued",
                "trigger_source": trigger_source,
                "relay_hop": relay_hop,
                "wave_ids": [wave_id] if wave_id else [],
                "resumed": False,
                "instruction": instruction,
                "recipients_in_thread": list(recipients_in_thread),
                "command_preview": "",
                "prompt_summary": instruction[:120],
                "output_tail": "",
                "log_chunks": deque(),
                "log_chars": 0,
                "coalesced_count": 1,
                "error": None,
                "started_at": now_iso,
                "started_epoch": now_ep,
                "wall_started_epoch": now_ep,
                "last_activity_epoch": now_ep,
            }
            self.db.insert_run(job)
            self._live_by_id[run_id] = job
            queue.append(job)

            if slot_key not in self._running:
                self._start_next_locked(slot_key)

        self._emit(pid, "runs_updated", {"enqueued": run_id})
        return {"run_id": run_id, "coalesced": False}

    def _start_next_locked(self, slot_key: tuple[str, str]) -> None:
        queue = self._queues.get(slot_key, [])
        if not queue or slot_key in self._running:
            return
        job = queue.pop(0)
        now_ep = time.time()
        job["status"] = "running"
        job["started_epoch"] = now_ep
        job["wall_started_epoch"] = now_ep
        job["last_activity_epoch"] = now_ep
        self._running[slot_key] = job
        self.db.update_run(job["run_id"], status="running")
        t = threading.Thread(target=self._run_worker, args=(slot_key, job), daemon=True)
        t.start()

    def _drop_from_waves_locked(self, wave_ids: list[str] | None, agent_name: str, reason: str = "失败或取消") -> list[dict[str, Any]]:
        aborted: list[dict[str, Any]] = []
        for wave_id in list(wave_ids or []):
            w = self._waves.get(wave_id)
            if not w:
                continue
            w["pending_agents"].discard(agent_name)
            w.setdefault("failed_agents", []).append(agent_name)
            if not w["pending_agents"]:
                popped = self._waves.pop(wave_id, None)
                if popped and popped.get("deferred_handoffs"):
                    popped["abort_reason"] = reason
                    aborted.append(popped)
        return aborted

    def _notify_aborted_waves(self, aborted_waves: list[dict[str, Any]]) -> None:
        if not aborted_waves or not self.mail:
            return
        for w in aborted_waves:
            proj = self.db.get_project(w["project_id"])
            if not proj:
                continue
            failed_str = "、".join(f"`{a}`" for a in dict.fromkeys(w.get("failed_agents") or []))
            handoff_str = "、".join(f"@{t}" for t in (w.get("deferred_handoffs") or []))
            tid = w["thread_id"]
            try:
                self.mail.send_message(
                    project_key=proj["project_key"],
                    sender_name="project-owner",
                    recipients=["workbuddy-pm", "codex-dev", "antigravity-arch"],
                    subject=f"[{tid}] 并行波次部分中断，已暂停自动放行",
                    body_md=(
                        f"⚠️ **并行汇聚波次未完整结束**：成员 {failed_str} {w.get('abort_reason', '异常退出')}。\n\n"
                        f"已完成成员原本建议继续交接给 {handoff_str}，为防基于不完整产物误推进，系统已**暂停自动放行**。\n"
                        f"请确认现状后手动勾选目标发送，或点击 **「✨ 续跑建议」** 继续。"
                    ),
                    thread_id=tid,
                    importance="high",
                    repo_path=proj["repo_path"],
                )
            except Exception:
                pass
            self._emit(w["project_id"], "thread_interrupted", {"thread_id": tid, "reason": "并行波次部分失败"})

    def cancel_run(self, run_id: str) -> dict[str, Any]:
        proc_to_kill: subprocess.Popen[str] | None = None
        pid: str | None = None
        aborted_waves: list[dict[str, Any]] = []
        with self._lock:
            job = self._live_by_id.get(run_id)
            if not job:
                return {"ok": False, "error": "任务已结束或不存在"}
            pid = job["project_id"]
            aborted_waves = self._drop_from_waves_locked(job.get("wave_ids"), job["agent"], reason="被手动取消")
            job["wave_ids"] = []
            if job["status"] == "queued":
                slot_key = (pid, job["agent"])
                q = self._queues.get(slot_key, [])
                self._queues[slot_key] = [j for j in q if j["run_id"] != run_id]
                self._live_by_id.pop(run_id, None)
                self.db.update_run(
                    run_id,
                    status="cancelled",
                    error="已从排队队列手动移除",
                    finished_at=utc_now(),
                    duration_sec=0,
                )
                self._emit(pid, "runs_updated", {"cancelled": run_id})
                result_queued = {"ok": True, "cancelled": run_id, "was_queued": True}
            else:
                job["status"] = "cancelled"
                job["error"] = "已由用户手动取消"
                proc_to_kill = self._procs.get(run_id)
                result_queued = None

        if aborted_waves:
            self._notify_aborted_waves(aborted_waves)
        if result_queued is not None:
            return result_queued
        if proc_to_kill:
            kill_process_tree(proc_to_kill)
        if pid:
            self._emit(pid, "runs_updated", {"cancelled": run_id})
        return {"ok": True, "cancelled": run_id, "was_queued": False}

    def stop_all_for_project(self, project_id: str) -> list[str]:
        self.db.update_project_settings(project_id, {"relay": {"enabled": False}})
        to_kill: list[subprocess.Popen[str]] = []
        stopped_ids: list[str] = []
        now = utc_now()
        with self._lock:
            for wid in [k for k, v in self._waves.items() if v["project_id"] == project_id]:
                self._waves.pop(wid, None)

            for (pid, agent), q in list(self._queues.items()):
                if pid != project_id:
                    continue
                for qj in q:
                    rid = qj["run_id"]
                    stopped_ids.append(rid)
                    self._live_by_id.pop(rid, None)
                    self.db.update_run(rid, status="cancelled", error="已触发一键急停", finished_at=now, duration_sec=0)
                self._queues[(pid, agent)] = []

            for (pid, _agent), rj in list(self._running.items()):
                if pid != project_id:
                    continue
                rid = rj["run_id"]
                stopped_ids.append(rid)
                rj["status"] = "cancelled"
                rj["error"] = "已触发一键急停"
                p = self._procs.get(rid)
                if p:
                    to_kill.append(p)

        for p in to_kill:
            kill_process_tree(p)
        self._emit(project_id, "runs_updated", {"stopped_all": stopped_ids})
        return stopped_ids

    def stop_all(self) -> list[str]:
        """Gracefully cancel all active/queued runs across all projects during server shutdown."""
        to_kill: list[subprocess.Popen[str]] = []
        stopped_ids: list[str] = []
        now = utc_now()
        with self._lock:
            self._waves.clear()
            for slot_key, q in list(self._queues.items()):
                for qj in q:
                    rid = qj["run_id"]
                    stopped_ids.append(rid)
                    self._live_by_id.pop(rid, None)
                    self.db.update_run(rid, status="cancelled", error="服务关闭，任务已停止", finished_at=now, duration_sec=0)
                self._queues[slot_key] = []
            for rj in list(self._running.values()):
                rid = rj["run_id"]
                stopped_ids.append(rid)
                rj["status"] = "cancelled"
                rj["error"] = "服务关闭，任务已停止"
                p = self._procs.get(rid)
                if p:
                    to_kill.append(p)
        for p in to_kill:
            kill_process_tree(p)
        return stopped_ids

    def _build_live_snapshot(self, project: dict[str, Any], agent_name: str) -> str:
        """Build a compact live state snapshot (auto-adapts to Beads/Git vs lightweight folders)."""
        lines: list[str] = []
        issues, beads_err = get_beads_issues(project, max_age_sec=5.0)
        if not beads_err:
            ready = get_beads_ready(project)
            in_prog = [i for i in issues if i.get("status") == "in_progress"]
            closed_cnt = sum(1 for i in issues if i.get("status") == "closed")
            lines.append(f"- Beads 任务总览：已完成 {closed_cnt}/{len(issues)}")
            if in_prog:
                lines.append("- 进行中：" + "；".join(f"{i['id']}({i.get('assignee','?')}) {i.get('title','')[:34]}" for i in in_prog[:5]))
            if ready:
                lines.append("- 无阻塞可开工：" + "；".join(f"{i['id']}({i.get('assignee','?')}) {i.get('title','')[:34]}" for i in ready[:5]))

        wt_key = "codex" if agent_name == "codex-dev" else ("antigravity" if agent_name == "antigravity-arch" else "main")
        wts = get_project_worktrees(project, max_age_sec=5.0)
        my_wt = next((w for w in wts if w["name"] == wt_key), None) or next((w for w in wts if w["name"] == "main"), None)
        if my_wt and my_wt.get("exists") and my_wt.get("branch") != "(非 Git 目录)":
            dirty = my_wt.get("dirty_files") or []
            dirty_str = ", ".join(dirty[:8]) + (" ..." if len(dirty) > 8 else "") if dirty else "干净"
            last_commit = (my_wt.get("recent_commits") or ["(无)"])[0]
            lines.append(f"- 本端工作区 ({my_wt.get('branch')})：最新提交 `{last_commit}`；未提交改动：{dirty_str}")
        elif not lines:
            lines.append(f"- 共享协作目录：`{project['repo_path']}`（轻量协作模式）")
        return "\n".join(lines)

    def _format_history_smart(
        self,
        recent_thread_msgs: list[dict[str, Any]],
        since_msg_id: int = 0,
    ) -> str:
        """Preserve full latest handoff (up to 3000 chars head+tail) and smart-compress older messages."""
        if not recent_thread_msgs:
            return "(无历史上下文)"
        if since_msg_id > 0:
            delta = [m for m in recent_thread_msgs if int(m.get("id") or 0) > since_msg_id]
            selected = delta[-6:] if delta else recent_thread_msgs[-2:]
        else:
            selected = recent_thread_msgs[-6:]

        lines = []
        last_idx = len(selected) - 1
        for idx, m in enumerate(selected):
            sender = m.get("from", "unknown")
            mid = m.get("id", "?")
            limit = 3000 if idx == last_idx else 880
            body = smart_compress_body(m.get("body_md") or "", max_chars=limit)
            lines.append(f"[#{mid} {sender}]:\n{body}")
        return "\n\n".join(lines)

    def _build_prompt(
        self,
        project: dict[str, Any],
        agent_name: str,
        thread_id: str,
        instruction: str,
        recent_thread_msgs: list[dict[str, Any]],
        resumed_session: dict[str, Any] | None = None,
    ) -> str:
        snapshot_block = self._build_live_snapshot(project, agent_name)

        # Compact Delta Prompt when resuming an active CLI session (saves 60%+ input tokens!)
        if resumed_session:
            since_id = int(resumed_session.get("last_msg_id") or 0)
            delta_history = self._format_history_smart(recent_thread_msgs, since_msg_id=since_id)
            return (
                f"【续聊第 {int(resumed_session.get('turn_count', 1)) + 1} 轮 · 频道 `{thread_id}`】\n"
                f"请延续你在本会话的既有上下文继续推进；无需重复双写 `mcp_agent_mail.send_message`，完成后在最后一行写 `NEXT_HANDOFF: @<对象>` 或 `NEXT_HANDOFF: NONE`。\n\n"
                f"=== 最新状态快照 ===\n{snapshot_block}\n\n"
                f"=== 上次以来新增群聊消息 ===\n{delta_history}\n\n"
                f"=== 本轮指令 ===\n{instruction}\n"
            )

        history_block = self._format_history_smart(recent_thread_msgs, since_msg_id=0)
        repo = project["repo_path"]
        wt_cx = project["worktree_codex"]
        wt_ag = project["worktree_antigravity"]
        pkey = project["project_key"]
        is_isolated_wt = (Path(wt_cx).resolve() != Path(repo).resolve()) or (Path(wt_ag).resolve() != Path(repo).resolve())

        roles_cfg = project.get("settings", {}).get("roles", {})
        slot_key = "workbuddy" if agent_name == "workbuddy-pm" else ("codex" if agent_name == "codex-dev" else "antigravity")
        my_role = roles_cfg.get(slot_key, {}) if isinstance(roles_cfg, dict) else {}
        display_name = str(my_role.get("display_name") or AGENTS_META[agent_name]["label"]).strip()
        custom_role_prompt = str(my_role.get("prompt") or "").strip()

        my_cwd = repo if agent_name == "workbuddy-pm" else (wt_cx if agent_name == "codex-dev" else wt_ag)

        team_lines = []
        for aid, sk in (("workbuddy-pm", "workbuddy"), ("codex-dev", "codex"), ("antigravity-arch", "antigravity")):
            rc = roles_cfg.get(sk, {}) if isinstance(roles_cfg, dict) else {}
            rname = rc.get("display_name") or AGENTS_META[aid]["label"]
            team_lines.append(f"`@{aid}`({rname})")
        team_str = " / ".join(team_lines)

        lease_rule = (
            "2. **物理隔离免冗余租约**：你在自己专属 Worktree 内编辑私有文件无需反复申请/释放 `file_reservation_paths`；仅操作共享外部资源（如远端主机 GPU 或跨端共享文件）时才需加锁。已为你挂载兄弟目录读取权限，可直接查阅其他端文档。\n"
            if is_isolated_wt
            else "2. **共享目录防冲突**：当前为轻量共享工作目录，若需改写同一共享文档请先确认上下文或使用 `file_reservation_paths` 避免覆盖。\n"
        )

        return (
            f"你的智能体标识为 `{agent_name}`，在项目 `{project['name']}` 中担任角色：**{display_name}**。\n"
            f"工作目录：`{my_cwd}` | Agent Mail `project_key`：`{pkey}` | 当前频道：`{thread_id}`\n"
            f"本项目协作团队成员：{team_str}\n\n"
            f"【本项目专属角色职责】：\n{custom_role_prompt or '请直接依据本次指令高效完成工作。'}\n\n"
            f"【通用高效协作协议（平台层基础约定）】：\n"
            f"1. **禁止重复双写邮件**：你的最终输出会由总控台自动同步发回当前频道并存档，**本轮不要再单独调用 `mcp_agent_mail.send_message` 重复发同样内容**。\n"
            f"{lease_rule}"
            f"3. **精简群聊摘要**：群聊回复保持精炼结构化，冗长明细或完整报告请落盘到项目 `docs/`、`reports/`、`data/` 或 `handoffs/` 并在回复中给相对路径。\n"
            f"4. **自动接力协议**：完成后若需自动唤醒下一位成员，请在回复**最后单独一行**写 `NEXT_HANDOFF: @codex-dev`（可写多个并用逗号分隔实现并行，不可写自己）；若需人类确认或已收口，最后一行写 `NEXT_HANDOFF: NONE`（遇硬阻断需人工拍板写 `[NEEDS-HUMAN]` + `NEXT_HANDOFF: NONE`）。\n\n"
            f"=== 当前项目状态快照 ===\n{snapshot_block}\n\n"
            f"=== 最近群聊上下文（thread: {thread_id}） ===\n{history_block}\n\n"
            f"=== 本次任务指令 ===\n{instruction}\n"
        )

    def _build_codebuddy_cmd(
        self,
        project: dict[str, Any],
        cfg: dict[str, Any],
        cwd: Path,
        sibling_dirs: list[Path],
        prompt: str,
        resume_sid: str | None,
        model_id: str,
        is_fallback_run: bool,
        fallback_tag: str,
    ) -> tuple[list[str], Path, str | None, str, str | None]:
        cb_bin = resolve_executable("codebuddy")
        if not cb_bin:
            raise RuntimeError("未找到 codebuddy CLI")
        cmd = ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", cb_bin] if cb_bin.lower().endswith(".ps1") else [cb_bin]
        perm = str(cfg.get("permission_mode") or ("bypassPermissions" if is_fallback_run else "acceptEdits"))
        cmd += ["-p", "--output-format", "text", "--permission-mode", perm]
        if perm == "bypassPermissions":
            cmd += ["-y"]
        if model_id:
            cmd += ["--model", model_id]
        if sibling_dirs:
            cmd += ["--add-dir", *[str(p) for p in sibling_dirs]]
        det_sid: str | None = None
        if project["settings"].get("relay", {}).get("session_reuse", True) and not is_fallback_run:
            det_sid = resume_sid or f"hub-{project['id'][-6:]}-{uuid.uuid4().hex[:8]}"
            cmd += ["--resume", det_sid, "--resume-create-missing"]
        preview = f"{fallback_tag}codebuddy -p {'[resume] ' if resume_sid else ''}--permission-mode {perm}" + (f" --model {model_id}" if model_id else "")
        return cmd, cwd, prompt, preview, det_sid

    def _build_codex_cmd(
        self,
        cfg: dict[str, Any],
        cwd: Path,
        sibling_dirs: list[Path],
        prompt: str,
        resume_sid: str | None,
        tmp_out: Path | None,
        model_id: str,
        effort_val: str,
        fallback_tag: str,
    ) -> tuple[list[str], Path, str | None, str, str | None]:
        cx_bin = resolve_executable("codex")
        if not cx_bin:
            raise RuntimeError("未找到 codex CLI")
        cmd = ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", cx_bin] if cx_bin.lower().endswith(".ps1") else [cx_bin]
        raw_sb = cfg.get("sandbox") if isinstance(cfg.get("sandbox"), str) else cfg.get("codex_sandbox")
        sandbox = str(raw_sb or "workspace-write")
        is_git_repo = (cwd / ".git").exists()
        if resume_sid:
            cmd += ["exec", "resume"]
            if not is_git_repo:
                cmd += ["--skip-git-repo-check"]
            if tmp_out:
                cmd += ["-o", str(tmp_out)]
            if model_id:
                cmd += ["-m", model_id]
            if effort_val:
                cmd += ["--effort", effort_val]
            if sandbox == "danger-full-access":
                cmd += ["--dangerously-bypass-approvals-and-sandbox"]
            elif cfg.get("approve_for_me", True) and sandbox == "workspace-write":
                cmd += ["--approvals-reviewer", "auto_review"]
            cmd += [resume_sid, "-"]
            preview = f"{fallback_tag}codex exec resume {resume_sid[:8]}" + (f" -m {model_id}" if model_id else "") + f" effort={effort_val}"
            return cmd, cwd, prompt, preview, None

        cmd += ["exec", "-C", str(cwd), "--color", "never"]
        if not is_git_repo:
            cmd += ["--skip-git-repo-check"]
        if tmp_out:
            cmd += ["-o", str(tmp_out)]
        for sd in sibling_dirs:
            cmd += ["--add-dir", str(sd)]
        if model_id:
            cmd += ["-m", model_id]
        if effort_val:
            cmd += ["--effort", effort_val]
        if sandbox == "danger-full-access":
            cmd += ["--dangerously-bypass-approvals-and-sandbox"]
            perm_desc = "--dangerously-bypass-approvals-and-sandbox"
        elif cfg.get("approve_for_me", True) and sandbox == "workspace-write":
            cmd += ["--approve-for-me"]
            perm_desc = "--approve-for-me"
        else:
            cmd += ["-s", sandbox]
            perm_desc = f"-s {sandbox}"
        cmd += ["-"]
        preview = f"{fallback_tag}codex exec {perm_desc}" + (f" -m {model_id}" if model_id else "") + f" effort={effort_val}"
        return cmd, cwd, prompt, preview, None

    def _build_agy_cmd(
        self,
        slot_key: str,
        cfg: dict[str, Any],
        cwd: Path,
        sibling_dirs: list[Path],
        prompt: str,
        resume_sid: str | None,
        prompt_spill_file: Path | None,
        model_id: str,
        effort_val: str,
        is_fallback_run: bool,
        fallback_tag: str,
    ) -> tuple[list[str], Path, str | None, str, str | None]:
        agy_bin = resolve_executable("agy")
        if not agy_bin:
            raise RuntimeError("未找到 agy CLI")
        cmd = [agy_bin, "--output-format", "stream-json"]
        if model_id:
            cmd += ["--model", model_id]
        model_has_effort = any(model_id.endswith(suf) for suf in ("-low", "-medium", "-high", "-xhigh"))
        if effort_val and not model_has_effort:
            cmd += ["--effort", effort_val]
        mode = str(cfg.get("mode") if slot_key == "antigravity" else (cfg.get("agy_mode") or "bypass"))
        if mode == "bypass" or is_fallback_run:
            cmd += ["--dangerously-skip-permissions"]
            mode_desc = "--dangerously-skip-permissions"
        else:
            cmd += ["--mode", mode]
            mode_desc = f"--mode {mode}"
        agy_sb = bool(cfg.get("sandbox") if isinstance(cfg.get("sandbox"), bool) else cfg.get("agy_sandbox", False))
        if agy_sb:
            cmd += ["--sandbox"]
        added_dirs: set[str] = set()
        for extra in sibling_dirs:
            k = str(extra.resolve()).lower()
            if k not in added_dirs:
                added_dirs.add(k)
                cmd += ["--add-dir", str(extra)]
        if resume_sid:
            cmd += ["--resume", resume_sid]
        if prompt_spill_file is not None:
            spill_dir = str(prompt_spill_file.parent.resolve())
            if spill_dir.lower() not in added_dirs:
                added_dirs.add(spill_dir.lower())
                cmd += ["--add-dir", spill_dir]
            short_prompt = (
                f"本轮完整任务指令与上下文因篇幅较长已写入临时文件 `{prompt_spill_file}`（UTF-8）。\n"
                f"请首先完整读取该文件，并严格按照其中所有角色职责、协作协议与任务指令执行后作答。"
            )
            cmd += [f"--print={short_prompt}"]
        else:
            cmd += [f"--print={prompt}"]
        preview = f"{fallback_tag}agy {'[resume] ' if resume_sid else ''}{mode_desc}" + (f" --model {model_id}" if model_id else "")
        return cmd, cwd, None, preview, None

    def _build_cli_command(
        self,
        project: dict[str, Any],
        agent_name: str,
        prompt: str,
        resume_sid: str | None,
        tmp_out: Path | None,
        prompt_spill_file: Path | None = None,
        engine_override: str | None = None,
        use_default_model: bool = False,
    ) -> tuple[list[str], Path, str | None, str, str | None]:
        """Return (cmd, cwd, stdin_payload, preview, deterministic_session_id).
        v3.3: Decouples logical agent seat (cwd/worktree/identity) from CLI engine (codebuddy/codex/agy).
        """
        settings = project["settings"]
        repo = Path(project["repo_path"])
        wt_cx = Path(project["worktree_codex"])
        wt_ag = Path(project["worktree_antigravity"])
        is_isolated_wt = (wt_cx.resolve() != repo.resolve()) or (wt_ag.resolve() != repo.resolve())

        slot_key, configured_engine, cfg = get_slot_engine_cfg(settings, agent_name)
        engine = engine_override if (engine_override in ENGINE_META) else configured_engine
        is_fallback_run = bool(engine_override and engine_override != configured_engine)

        cwd = repo if agent_name == "workbuddy-pm" else (wt_cx if agent_name == "codex-dev" else wt_ag)
        sibling_dirs: list[Path] = []
        if is_isolated_wt:
            for cand in (repo, wt_cx, wt_ag):
                if cand.exists() and cand.resolve() != cwd.resolve():
                    sibling_dirs.append(cand)

        model_id = "" if (use_default_model or is_fallback_run) else str(cfg.get("model") or "").strip()
        effort_val = str(cfg.get("effort") or "high").strip()
        fallback_tag = "[代班] " if is_fallback_run else ""

        if engine == "codebuddy":
            return self._build_codebuddy_cmd(project, cfg, cwd, sibling_dirs, prompt, resume_sid, model_id, is_fallback_run, fallback_tag)
        if engine == "codex":
            return self._build_codex_cmd(cfg, cwd, sibling_dirs, prompt, resume_sid, tmp_out, model_id, effort_val, fallback_tag)
        return self._build_agy_cmd(slot_key, cfg, cwd, sibling_dirs, prompt, resume_sid, prompt_spill_file, model_id, effort_val, is_fallback_run, fallback_tag)

    def _execute_cli_once(
        self,
        project: dict[str, Any],
        job: dict[str, Any],
        agent_name: str,
        prompt: str,
        resume_sid: str | None,
        idle_timeout_sec: int,
        max_timeout_sec: int,
        engine_override: str | None = None,
        use_default_model: bool = False,
    ) -> dict[str, Any]:
        """Run one CLI process, streaming live logs / stream-json events, returning structured result."""
        run_id = job["run_id"]
        tmp_out: Path | None = None
        tmp_prompt: Path | None = None
        proc: subprocess.Popen[str] | None = None
        env = build_env(project["repo_path"])

        _, configured_engine, _ = get_slot_engine_cfg(project["settings"], agent_name)
        active_engine = engine_override if (engine_override in ENGINE_META) else configured_engine

        try:
            if active_engine == "codex":
                fd, tmp_name = tempfile.mkstemp(prefix="codex-v33-", suffix=".txt")
                os.close(fd)
                tmp_out = Path(tmp_name)
            elif active_engine == "agy" and len(prompt) > AGY_PROMPT_SPILL_THRESHOLD:
                fd, tmp_p = tempfile.mkstemp(prefix="agy-prompt-", suffix=".txt")
                os.close(fd)
                tmp_prompt = Path(tmp_p)
                tmp_prompt.write_text(prompt, encoding="utf-8")

            cmd, cwd, stdin_payload, preview, det_sid = self._build_cli_command(
                project,
                agent_name,
                prompt,
                resume_sid,
                tmp_out,
                prompt_spill_file=tmp_prompt,
                engine_override=active_engine,
                use_default_model=use_default_model,
            )
            with self._lock:
                job["command_preview"] = preview
                job["resumed"] = bool(resume_sid)
            self.db.update_run(run_id, command_preview=preview)
            self._emit(project["id"], "runs_updated", {"started": run_id})

            proc = subprocess.Popen(
                cmd,
                cwd=str(cwd),
                env=env,
                stdin=subprocess.PIPE if stdin_payload is not None else subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
                creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
            )
            with self._lock:
                self._procs[run_id] = proc

            captured_sid: list[str | None] = [det_sid]
            agy_final_response: list[str] = []
            agy_stream_deltas: list[str] = []
            display_lines: deque[str] = deque(maxlen=200)
            attempt_chunks: deque[str] = deque()
            attempt_chars = [0]
            agy_metrics: dict[str, int] = {"total_tokens": 0, "max_step": 0, "consecutive_errors": 0}
            circuit_broken: list[str | None] = [None]

            def _record_attempt_chunk(text_chunk: str) -> None:
                if not text_chunk:
                    return
                attempt_chunks.append(text_chunk)
                attempt_chars[0] += len(text_chunk)
                while attempt_chars[0] > MAX_LIVE_LOG_CHARS and len(attempt_chunks) > 1:
                    attempt_chars[0] -= len(attempt_chunks.popleft())

            def _reader() -> None:
                if proc is None or proc.stdout is None:
                    return
                try:
                    for raw_line in proc.stdout:
                        clean_ln = strip_ansi(raw_line).rstrip()
                        if active_engine == "agy" and clean_ln.startswith("{"):
                            try:
                                ev = json.loads(clean_ln)
                                etype = ev.get("event")
                                refresh_activity = True
                                if etype == "init":
                                    cid = ev.get("conversation_id")
                                    if cid:
                                        captured_sid[0] = str(cid)
                                    mdl = (ev.get("init") or {}).get("model", "")
                                    human_ln = f"▶ [init] 会话 {str(cid or '')[:8]} · model={mdl}"
                                elif etype == "step_update":
                                    su = ev.get("step_update") or {}
                                    if su.get("conversation_id"):
                                        captured_sid[0] = str(su["conversation_id"])
                                    step_idx = su.get("step_index")
                                    if isinstance(step_idx, int) and step_idx > agy_metrics["max_step"]:
                                        agy_metrics["max_step"] = step_idx
                                    stype = su.get("step_type", "step")
                                    sstate = su.get("state", "")
                                    delta = su.get("text_delta") or ""
                                    if delta:
                                        agy_stream_deltas.append(delta)
                                    if stype == "error_message":
                                        refresh_activity = False
                                        agy_metrics["consecutive_errors"] += 1
                                        if agy_metrics["consecutive_errors"] >= MAX_CONSECUTIVE_AGY_ERRORS:
                                            circuit_broken[0] = (
                                                f"连续出现 {agy_metrics['consecutive_errors']} 次网络/服务端错误"
                                                "（疑似本地代理断连或会话过大），已自动提前熔断"
                                            )
                                    else:
                                        agy_metrics["consecutive_errors"] = 0
                                    tool_name = su.get("tool_name") or (su.get("tool_call") or {}).get("name") or ""
                                    human_ln = f"• [step {su.get('step_index', '?')}] {stype}{(':' + tool_name) if tool_name else ''} ({sstate})"
                                    if delta.strip():
                                        human_ln += f": {delta.strip()[:90]}"
                                elif etype == "result":
                                    res_obj = ev.get("result") or {}
                                    if res_obj.get("conversation_id"):
                                        captured_sid[0] = str(res_obj["conversation_id"])
                                    if res_obj.get("response"):
                                        agy_final_response.append(str(res_obj["response"]))
                                    usage = res_obj.get("usage") or {}
                                    tt = usage.get("total_tokens")
                                    if isinstance(tt, int) and tt > agy_metrics["total_tokens"]:
                                        agy_metrics["total_tokens"] = tt
                                    human_ln = f"✓ [result] status={res_obj.get('status')} dur={res_obj.get('duration_seconds', 0):.1f}s tokens={usage.get('total_tokens', '?')}"
                                else:
                                    human_ln = clean_ln[:180]
                                line_with_nl = human_ln + "\n"
                                _record_attempt_chunk(line_with_nl)
                                with self._lock:
                                    self._append_log_chunk_locked(job, line_with_nl)
                                    if refresh_activity:
                                        job["last_activity_epoch"] = time.time()
                                    display_lines.append(human_ln)
                                    job["output_tail"] = "\n".join(list(display_lines)[-6:])[-500:]
                                continue
                            except Exception:
                                pass

                        # Normal text line (Codex / CodeBuddy / fallback stderr)
                        if active_engine == "codex" and not captured_sid[0]:
                            m = CODEX_SID_RE.match(clean_ln)
                            if m:
                                captured_sid[0] = m.group(1)
                        _record_attempt_chunk(raw_line)
                        with self._lock:
                            self._append_log_chunk_locked(job, raw_line)
                            if clean_ln:
                                job["last_activity_epoch"] = time.time()
                                display_lines.append(clean_ln)
                                job["output_tail"] = "\n".join(list(display_lines)[-6:])[-500:]
                except Exception:
                    pass

            # Start draining stdout BEFORE writing stdin to prevent pipe buffer deadlock on Windows
            reader_t = threading.Thread(target=_reader, daemon=True)
            reader_t.start()

            if stdin_payload is not None and proc.stdin is not None:
                def _feed_stdin() -> None:
                    try:
                        if proc is not None and proc.stdin is not None:
                            proc.stdin.write(stdin_payload)
                            proc.stdin.close()
                    except Exception:
                        pass

                threading.Thread(target=_feed_stdin, daemon=True).start()

            timeout_kind: str | None = None
            wall_start = job.get("wall_started_epoch", job["started_epoch"])
            while proc.poll() is None:
                now = time.time()
                if circuit_broken[0]:
                    timeout_kind = circuit_broken[0]
                    kill_process_tree(proc)
                    break
                if (now - wall_start) > max_timeout_sec:
                    timeout_kind = f"总时长超过上限（>{max_timeout_sec // 60}分钟）"
                    kill_process_tree(proc)
                    break
                if (now - job["last_activity_epoch"]) > idle_timeout_sec:
                    timeout_kind = f"连续静默无输出超时（>{idle_timeout_sec // 60}分钟）"
                    kill_process_tree(proc)
                    break
                time.sleep(0.3)

            reader_t.join(timeout=3)
            attempt_log = strip_ansi("".join(attempt_chunks))
            with self._lock:
                full_chunks_copy = list(job.get("log_chunks", ()))
            full_log = strip_ansi("".join(full_chunks_copy))
            rc = proc.returncode

            final_reply = ""
            used_raw_log_fallback = False
            if active_engine == "agy":
                final_reply = "\n".join(agy_final_response).strip() or "".join(agy_stream_deltas).strip()
            elif tmp_out and tmp_out.exists():
                final_reply = strip_ansi(tmp_out.read_text(encoding="utf-8", errors="replace")).strip()
            if not final_reply:
                final_reply = attempt_log.strip()
                used_raw_log_fallback = True

            return {
                "rc": rc,
                "engine": active_engine,
                "timeout_kind": timeout_kind,
                "circuit_broken": bool(circuit_broken[0]),
                "total_tokens": agy_metrics["total_tokens"],
                "max_step": agy_metrics["max_step"],
                "final_reply": final_reply,
                "attempt_log": attempt_log,
                "full_log": full_log,
                "used_raw_log_fallback": used_raw_log_fallback,
                "session_id": captured_sid[0],
            }
        finally:
            for tmp_f in (tmp_out, tmp_prompt):
                if tmp_f and tmp_f.exists():
                    try:
                        tmp_f.unlink()
                    except Exception:
                        pass
            with self._lock:
                self._procs.pop(run_id, None)

    def _trigger_relay_targets(
        self,
        latest_proj: dict[str, Any],
        thread_id: str,
        source_summary: str,
        next_targets: list[str],
    ) -> None:
        pid = latest_proj["id"]
        relay_cfg = latest_proj["settings"].get("relay", {})
        if not relay_cfg.get("enabled", True) or not next_targets:
            return
        max_hops = max(1, int(relay_cfg.get("max_hops", 5) or 5))
        allowed, hop_val = self.db.try_increment_relay_hop(pid, thread_id, max_hops)
        if not allowed:
            target_str = ", ".join(f"@{t}" for t in next_targets)
            if self.mail:
                self.mail.send_message(
                    project_key=latest_proj["project_key"],
                    sender_name="project-owner",
                    recipients=["workbuddy-pm", "codex-dev", "antigravity-arch"],
                    subject=f"[{thread_id}] [NEEDS-HUMAN] 自动接力已达上限 ({hop_val}/{max_hops})",
                    body_md=(
                        f"🛑 **自动接力护栏触发**：线程 `#{thread_id}` 已连续自动接力 **{hop_val}/{max_hops}** 轮。\n\n"
                        f"{source_summary}建议继续交接给 {target_str}，已自动暂停等待人工确认。\n"
                        f"可点击对话框上方的 **「💡 续跑建议」** 一键填入下一棒指令继续推进。"
                    ),
                    thread_id=thread_id,
                    importance="high",
                    repo_path=latest_proj["repo_path"],
                )
            self._emit(pid, "thread_interrupted", {"thread_id": thread_id, "reason": "自动接力达到上限"})
            return

        new_hop = hop_val
        handoff_prompt = (
            f"【自动接力 第 {new_hop}/{max_hops} 轮】{source_summary}已完成并交接给你。\n"
            f"请结合最新群聊记录推进分配给你的任务；完成后给出精炼结构化汇报，并在最后单独一行用 `NEXT_HANDOFF:` 标明下一位接力对象（或 `NONE`）。"
        )
        self.enqueue_batch(
            latest_proj,
            next_targets,
            thread_id,
            handoff_prompt,
            next_targets,
            trigger_source="relay",
            relay_hop=new_hop,
        )

    def _run_worker(self, slot_key: tuple[str, str], job: dict[str, Any]) -> None:
        pid, agent_name = slot_key
        run_id = job["run_id"]
        thread_id = job["thread_id"]
        aborted_waves: list[dict[str, Any]] = []
        fail_reason = "执行失败"

        try:
            project = self.db.get_project(pid)
            if not project:
                raise RuntimeError("项目不存在")
            settings = project["settings"]
            relay_cfg = settings.get("relay", {})
            idle_timeout_min = max(2, int(relay_cfg.get("idle_timeout_min", 15) or 15))
            max_timeout_min = max(idle_timeout_min, int(relay_cfg.get("max_timeout_min", 60) or 60))
            idle_timeout_sec = idle_timeout_min * 60
            max_timeout_sec = max_timeout_min * 60
            job["idle_timeout_sec"] = idle_timeout_sec
            job["max_timeout_sec"] = max_timeout_sec

            # LATE CONTEXT BINDING: fetch freshest messages right now when execution begins
            all_msgs, _ = (
                self.mail.fetch_project_messages(project["project_key"], repo_path=project["repo_path"], force=True)
                if self.mail
                else ([], None)
            )
            thread_msgs = [m for m in all_msgs if (m.get("thread_id") or "room-main") == thread_id]
            max_seen_msg_id = max((int(m.get("id") or 0) for m in thread_msgs), default=0)

            _, primary_engine, slot_cfg = get_slot_engine_cfg(settings, agent_name)
            _, default_engine = SLOT_DEFAULTS.get(agent_name, ("antigravity", "agy"))
            fallback_engine = str(slot_cfg.get("fallback_engine") or "").strip().lower()
            if fallback_engine not in ENGINE_META or fallback_engine == primary_engine:
                fallback_engine = ""

            use_resume = bool(relay_cfg.get("session_reuse", True))
            raw_saved = self.db.get_session(pid, thread_id, agent_name) if use_resume else None
            resume_sid = decode_scoped_session(raw_saved["session_id"] if raw_saved else None, primary_engine, default_engine)
            saved_session = raw_saved if resume_sid else None

            # If primary CLI is missing but fallback engine is installed, start directly on fallback
            active_engine = primary_engine
            used_fallback_banner: str | None = None
            if not resolve_executable(ENGINE_META[primary_engine]["bin"]) and fallback_engine and resolve_executable(ENGINE_META[fallback_engine]["bin"]):
                active_engine = fallback_engine
                resume_sid = None
                saved_session = None
                used_fallback_banner = f"> 🔄 **备用引擎代班**：主引擎 `{primary_engine}` 未安装，本轮已自动改由 `{fallback_engine}` 执行。\n\n"

            first_attempt_start = time.time()
            prompt = self._build_prompt(project, agent_name, thread_id, job["instruction"], thread_msgs, resumed_session=saved_session)
            exec_res = self._execute_cli_once(
                project,
                job,
                agent_name,
                prompt,
                resume_sid,
                idle_timeout_sec,
                max_timeout_sec,
                engine_override=active_engine,
                use_default_model=bool(used_fallback_banner),
            )

            # 1) Transparent auto-fallback if a resumed session expired/failed rapidly (skip if quota error!)
            with self._lock:
                was_cancelled = job["status"] == "cancelled"
            first_elapsed = time.time() - first_attempt_start
            low_reply = (exec_res["final_reply"] or "").lower()
            attempt_tail = (exec_res.get("attempt_log") or exec_res["full_log"] or "")[-4000:]
            quota_hit_initial = detect_quota_error((exec_res["final_reply"] or "")[-4000:] + "\n" + attempt_tail)
            if (
                not was_cancelled
                and not exec_res["timeout_kind"]
                and not quota_hit_initial
                and resume_sid
                and exec_res["rc"] != 0
                and (
                    first_elapsed < 45
                    or not exec_res["final_reply"]
                    or "session" in low_reply
                    or "conversation" in low_reply
                    or "not found" in low_reply
                    or "resume" in low_reply
                )
            ):
                self.db.clear_session(pid, thread_id, agent_name)
                with self._lock:
                    job["last_activity_epoch"] = time.time()
                    self._append_log_chunk_locked(job, "\n[Hub v3.4.1] 检测到旧会话复用失败，已自动回退为全新会话冷启动重试...\n")
                fresh_prompt = self._build_prompt(project, agent_name, thread_id, job["instruction"], thread_msgs, resumed_session=None)
                exec_res = self._execute_cli_once(
                    project, job, agent_name, fresh_prompt, None, idle_timeout_sec, max_timeout_sec, engine_override=active_engine
                )

            # 2) Automatic Quota / Rate-Limit Failover to Fallback Engine (if configured!)
            with self._lock:
                was_cancelled = job["status"] == "cancelled"
            attempt_tail = (exec_res.get("attempt_log") or exec_res["full_log"] or "")[-4000:]
            quota_hit = detect_quota_error((exec_res["final_reply"] or "")[-4000:] + "\n" + attempt_tail)
            if (
                not was_cancelled
                and not exec_res["timeout_kind"]
                and exec_res["rc"] != 0
                and quota_hit
                and fallback_engine
                and active_engine != fallback_engine
                and resolve_executable(ENGINE_META[fallback_engine]["bin"])
            ):
                failed_primary = active_engine
                with self._lock:
                    job["last_activity_epoch"] = time.time()
                    self._append_log_chunk_locked(
                        job,
                        f"\n[Hub v3.4.1] 主引擎 `{failed_primary}` 触发额度/限流受限（{quota_hit}），自动切换至备用引擎 `{fallback_engine}` 原地顶班执行...\n",
                    )
                fresh_prompt = self._build_prompt(project, agent_name, thread_id, job["instruction"], thread_msgs, resumed_session=None)
                exec_res = self._execute_cli_once(
                    project,
                    job,
                    agent_name,
                    fresh_prompt,
                    None,
                    idle_timeout_sec,
                    max_timeout_sec,
                    engine_override=fallback_engine,
                    use_default_model=True,
                )
                used_fallback_banner = (
                    f"> 🔄 **已触发备用引擎自动顶班**：主引擎 `{failed_primary}` 额度/限流受限（`{quota_hit[:160]}`），"
                    f"本轮已自动由 `{fallback_engine}` 原地接力完成。\n\n"
                )
                active_engine = fallback_engine
                fb_attempt_tail = (exec_res.get("attempt_log") or "")[-4000:]
                quota_hit = (
                    detect_quota_error((exec_res["final_reply"] or "")[-4000:] + "\n" + fb_attempt_tail)
                    if exec_res["rc"] != 0
                    else None
                )

            with self._lock:
                was_cancelled = job["status"] == "cancelled"
            total_dur_sec = int(time.time() - job.get("wall_started_epoch", job["started_epoch"]))

            if was_cancelled:
                fail_reason = "被手动取消"
                self.db.update_run(
                    run_id,
                    status="cancelled",
                    output_tail=job["output_tail"],
                    full_log=exec_res["full_log"][-120000:],
                    error=job.get("error") or "已由用户手动取消",
                    finished_at=utc_now(),
                    duration_sec=total_dur_sec,
                )
                return

            if exec_res["timeout_kind"]:
                rotated_note = ""
                if saved_session and (
                    exec_res.get("circuit_broken")
                    or int(exec_res.get("max_step") or 0) >= SESSION_MAX_STEPS
                    or int(exec_res.get("total_tokens") or 0) >= SESSION_MAX_TOKENS
                ):
                    self.db.clear_session(pid, thread_id, agent_name)
                    rotated_note = "\n\n🧹 已自动清理可能过于庞大的旧复用会话，下次重跑将轻装冷启动。"
                fail_reason = f"中断（{exec_res['timeout_kind']}）"
                err_msg = f"执行已终止：{exec_res['timeout_kind']}。"
                tail = job["output_tail"].strip()
                body_detail = f"⚠️ {err_msg}{rotated_note}"
                if tail:
                    body_detail += f"\n\n**终止前最后进度日志**：\n```\n{tail}\n```"
                self.db.update_run(
                    run_id,
                    status="failed",
                    output_tail=tail,
                    full_log=exec_res["full_log"][-120000:],
                    error=err_msg,
                    finished_at=utc_now(),
                    duration_sec=total_dur_sec,
                )
                if self.mail:
                    try:
                        self.mail.send_message(
                            project_key=project["project_key"],
                            sender_name=agent_name,
                            recipients=["project-owner"],
                            subject=f"[{thread_id}] {AGENTS_META[agent_name]['label']} {'网络熔断' if exec_res.get('circuit_broken') else '执行超时'}",
                            body_md=body_detail,
                            thread_id=thread_id,
                            importance="high",
                            repo_path=project["repo_path"],
                        )
                    except Exception:
                        pass
                invalidate_project_caches(pid)
                self._emit(pid, "thread_interrupted", {"thread_id": thread_id, "agent": agent_name, "reason": err_msg})
                return

            rc = exec_res["rc"]
            final_reply = exec_res["final_reply"]
            attempt_log_src = exec_res.get("attempt_log") or exec_res["full_log"] or ""
            if rc != 0 and not final_reply:
                raise RuntimeError(f"CLI ({active_engine}) 返回退出码 {rc}")
            if rc != 0:
                concise_err_body = (
                    extract_concise_failure_log(attempt_log_src, max_chars=6000)
                    if (exec_res.get("used_raw_log_fallback") or len(final_reply) > 12000)
                    else final_reply
                )
                if quota_hit:
                    fail_reason = f"主引擎 {active_engine} 额度/限流受限"
                    alt_engines = [eid for eid, em in ENGINE_META.items() if eid != active_engine and resolve_executable(em["bin"])]
                    alt_str = " / ".join(f"`{e}`" for e in alt_engines) if alt_engines else "其他可用引擎"
                    final_reply = (
                        f"💳 **引擎额度/限流受限（`{active_engine}`，退出码 {rc}）**\n\n"
                        f"- **原始提示**：`{quota_hit}`\n"
                        f"- **快速恢复方案**：点顶部 **「⚙️ 角色·模型·权限」**，将该席位的 **执行引擎** 临时切换为 {alt_str}（或配置「备用引擎」实现自动顶班），即可原地无缝继续。\n\n"
                        f"{concise_err_body}"
                    )
                else:
                    fail_reason = f"退出码异常 ({active_engine}, rc={rc})"
                    final_reply = f"⚠️ CLI（`{active_engine}`）返回退出码 {rc}：\n\n{concise_err_body}"
            else:
                if used_fallback_banner:
                    final_reply = used_fallback_banner + final_reply
                if len(final_reply) > 120000:
                    final_reply = smart_compress_body(final_reply, max_chars=120000)
            if not final_reply:
                final_reply = "(已完成执行，但未产生文本输出)"

            # Auto-clear oversized or network-broken resumed session on failure
            if rc != 0 and saved_session:
                tail_err_txt = attempt_log_src[-3000:]
                if (
                    NETWORK_RESET_RE.search(tail_err_txt)
                    or int(exec_res.get("max_step") or 0) >= SESSION_MAX_STEPS
                    or int(exec_res.get("total_tokens") or 0) >= SESSION_MAX_TOKENS
                ):
                    self.db.clear_session(pid, thread_id, agent_name)
                    final_reply += "\n\n> 🧹 检测到旧复用会话过大或网络中断，已自动清理该缓存会话，下一轮将轻装冷启动。"

            # Save captured session_id scoped by engine, with auto-rotation guard to prevent context snowballing
            if rc == 0 and use_resume and not used_fallback_banner and exec_res.get("session_id"):
                next_turn = (int(saved_session.get("turn_count") or 0) + 1) if saved_session else 1
                tot_tok = int(exec_res.get("total_tokens") or 0)
                max_st = int(exec_res.get("max_step") or 0)
                if next_turn >= SESSION_MAX_TURNS or tot_tok >= SESSION_MAX_TOKENS or max_st >= SESSION_MAX_STEPS:
                    self.db.clear_session(pid, thread_id, agent_name)
                    final_reply += (
                        f"\n\n> 🧹 **会话已自动轮换**（累计第 {next_turn} 轮"
                        + (f" / {tot_tok:,} tokens" if tot_tok else "")
                        + (f" / {max_st} 步" if max_st else "")
                        + "），下一轮将自动轻装冷启动以防超时断连。"
                    )
                else:
                    scoped_sid = encode_scoped_session(active_engine, str(exec_res["session_id"]))
                    self.db.upsert_session(pid, thread_id, agent_name, scoped_sid, last_msg_id=max_seen_msg_id)

            # Persist run output BEFORE posting to Agent Mail so a transient mail outage never loses completed work
            db_err = None if rc == 0 else (f"额度/限流受限 ({active_engine}): {quota_hit[:140]}" if quota_hit else f"exit code {rc}")
            self.db.update_run(
                run_id,
                status="completed" if rc == 0 else "failed",
                output_tail=final_reply[:400],
                full_log=exec_res["full_log"][-120000:],
                final_reply=final_reply[:60000],
                error=db_err,
                finished_at=utc_now(),
                duration_sec=total_dur_sec,
            )

            reply_to = list(dict.fromkeys(["project-owner"] + [r for r in job["recipients_in_thread"] if r != agent_name]))
            if self.mail:
                try:
                    self.mail.send_message(
                        project_key=project["project_key"],
                        sender_name=agent_name,
                        recipients=reply_to,
                        subject=f"[{thread_id}] {AGENTS_META[agent_name]['label']} {'额度受限' if (rc != 0 and quota_hit) else '回复'}",
                        body_md=final_reply,
                        thread_id=thread_id,
                        importance="high" if rc != 0 else "normal",
                        repo_path=project["repo_path"],
                    )
                except Exception as mail_err:
                    warn_msg = f"CLI 已完成但写入 Agent Mail 失败: {mail_err}"
                    self.db.update_run(run_id, error=db_err or warn_msg)
                    self._emit(pid, "mail_sync_failed", {"thread_id": thread_id, "agent": agent_name, "error": str(mail_err)})
            invalidate_project_caches(pid)

            self._emit(pid, "message_added", {"thread_id": thread_id, "from": agent_name})
            if rc != 0:
                self._emit(pid, "thread_interrupted", {"thread_id": thread_id, "agent": agent_name, "reason": db_err or fail_reason})

            # v3.4.1 Auto-Relay with multi-wave Fan-In Barrier support
            latest_proj = self.db.get_project(pid)
            if rc == 0 and latest_proj:
                aborted_waves.extend(
                    self._handle_wave_and_relay(latest_proj, job, agent_name, thread_id, final_reply, total_dur_sec)
                )

        except Exception as e:
            err_str = str(e)
            fail_reason = f"执行异常（{err_str[:80]}）"
            full_log = strip_ansi("".join(job.get("log_chunks", [])))
            self.db.update_run(
                run_id,
                status="failed",
                output_tail=job.get("output_tail", ""),
                full_log=full_log[-120000:],
                error=err_str,
                finished_at=utc_now(),
                duration_sec=int(time.time() - job["started_epoch"]),
            )
            proj_now = self.db.get_project(pid)
            if proj_now and self.mail:
                try:
                    self.mail.send_message(
                        project_key=proj_now["project_key"],
                        sender_name=agent_name,
                        recipients=["project-owner"],
                        subject=f"[{thread_id}] {AGENTS_META[agent_name]['label']} 执行异常",
                        body_md=f"⚠️ 执行失败：`{err_str}`",
                        thread_id=thread_id,
                        importance="high",
                        repo_path=proj_now["repo_path"],
                    )
                except Exception:
                    pass
            self._emit(pid, "thread_interrupted", {"thread_id": thread_id, "reason": err_str})
        finally:
            with self._lock:
                self._procs.pop(run_id, None)
                self._live_by_id.pop(run_id, None)
                remaining_wids = list(job.get("wave_ids") or [])
                job["wave_ids"] = []
                if remaining_wids:
                    aborted_waves.extend(self._drop_from_waves_locked(remaining_wids, agent_name, reason=fail_reason))
                if self._running.get(slot_key) is job:
                    self._running.pop(slot_key, None)
                self._start_next_locked(slot_key)
            if aborted_waves:
                self._notify_aborted_waves(aborted_waves)
            self._emit(pid, "runs_updated", {"finished": run_id})

    def _handle_wave_and_relay(
        self,
        latest_proj: dict[str, Any],
        job: dict[str, Any],
        agent_name: str,
        thread_id: str,
        final_reply: str,
        duration_sec: int,
    ) -> list[dict[str, Any]]:
        """Update Fan-In wave barriers and trigger downstream auto-relay or completion notifications."""
        pid = latest_proj["id"]
        next_targets = parse_relay_targets(final_reply, agent_name)
        released_batches: list[tuple[list[str], list[str]]] = []
        completed_wave_peers: list[str] = []
        local_aborted: list[dict[str, Any]] = []
        had_waves = False
        still_waiting_wave = False

        with self._lock:
            bound_wids = list(job.get("wave_ids") or [])
            job["wave_ids"] = []
            for wid in bound_wids:
                w = self._waves.get(wid)
                if not w:
                    continue
                had_waves = True
                w["pending_agents"].discard(agent_name)
                if agent_name not in w["completed_agents"]:
                    w["completed_agents"].append(agent_name)
                # Preserve peer handoffs even if target is still running in this wave
                for nt in next_targets:
                    if nt != agent_name and nt not in w["deferred_handoffs"]:
                        w["deferred_handoffs"].append(nt)
                if not w["pending_agents"]:
                    if w["deferred_handoffs"] and not w.get("failed_agents"):
                        released_batches.append((list(w["completed_agents"]), list(w["deferred_handoffs"])))
                    elif w["deferred_handoffs"] and w.get("failed_agents"):
                        w["abort_reason"] = "波次内其他成员失败或被取消"
                        local_aborted.append(w)
                    else:
                        for peer in w["completed_agents"]:
                            if peer not in completed_wave_peers:
                                completed_wave_peers.append(peer)
                    self._waves.pop(wid, None)
                else:
                    still_waiting_wave = True
                    self._emit(pid, "wave_waiting", {"wave_id": wid, "waiting_for": list(w["pending_agents"])})

        if released_batches:
            merged_peers: list[str] = []
            merged_targets: list[str] = []
            for peers, tgs in released_batches:
                for p_ag in peers:
                    if p_ag not in merged_peers:
                        merged_peers.append(p_ag)
                for t_ag in tgs:
                    if t_ag not in merged_targets:
                        merged_targets.append(t_ag)
            peers_str = "并行波次（" + "、".join(f"`{a}`" for a in merged_peers) + "）已全部"
            self._trigger_relay_targets(latest_proj, thread_id, peers_str, merged_targets)
        elif not had_waves and next_targets:
            self._trigger_relay_targets(latest_proj, thread_id, f"上一环节由 `{agent_name}` ", next_targets)
        elif not still_waiting_wave and not local_aborted:
            who = "、".join(completed_wave_peers) if len(completed_wave_peers) > 1 else agent_name
            self._notify(
                pid,
                "completed",
                thread_id,
                {
                    "agent": who,
                    "summary": final_reply,
                    "duration_sec": duration_sec,
                },
            )
        return local_aborted

    # ---------- Smart Resume Suggester ----------

    def suggest_resume(
        self,
        project: dict[str, Any],
        thread_id: str,
        use_ai: bool = False,
    ) -> dict[str, Any]:
        """Generate instant context-aware resume diagnosis & clickable prompts (optionally refined by fast read-only AI)."""
        pid = project["id"]
        all_msgs, _ = (
            self.mail.fetch_project_messages(project["project_key"], repo_path=project["repo_path"], max_age_sec=2.0)
            if self.mail
            else ([], None)
        )
        thread_msgs = [m for m in all_msgs if (m.get("thread_id") or "room-main") == thread_id]
        last_msg = thread_msgs[-1] if thread_msgs else None

        issues, _ = get_beads_issues(project, max_age_sec=4.0)
        ready_issues = get_beads_ready(project)
        in_prog = [i for i in issues if i.get("status") == "in_progress"]
        needs_human = [i for i in issues if "needs-human" in (i.get("labels") or []) and i.get("status") != "closed"]
        worktrees = get_project_worktrees(project, max_age_sec=6.0)
        recent_runs = self.db.list_recent_runs(pid, limit=10, thread_id=thread_id)
        last_run = recent_runs[0] if recent_runs else None

        suggestions: list[dict[str, Any]] = []
        reason = "常规续跑建议"
        needs_attention = False
        diag_parts: list[str] = []

        last_subj = str((last_msg or {}).get("subject") or "")
        last_body = str((last_msg or {}).get("body_md") or "")
        last_from = str((last_msg or {}).get("from") or "")

        if "自动接力已达上限" in last_subj or "自动接力护栏触发" in last_body:
            needs_attention = True
            reason = "自动接力达到上限暂停"
            prev_agent_msg = next((m for m in reversed(thread_msgs[:-1]) if m.get("from") != "project-owner"), None)
            prev_from = prev_agent_msg.get("from") if prev_agent_msg else "上一端"
            next_targets = parse_relay_targets(str((prev_agent_msg or {}).get("body_md") or ""), prev_from) or ["antigravity-arch"]
            diag_parts.append(f"`{prev_from}` 已完成上一棒并建议交接给 {', '.join(next_targets)}，因达到自动接力上限而暂停。")
            in_prog_str = "、".join(f"{i['id']}({i.get('title','')[:28]})" for i in in_prog[:2])
            suggestions.append(
                {
                    "label": f"放行接力 → {'、'.join(next_targets)}",
                    "targets": next_targets,
                    "prompt": (
                        f"继续推进：请接手 `{prev_from}` 在消息 #{(prev_agent_msg or {}).get('id', '?')} 交付的结果"
                        + (f"（当前进行中任务：{in_prog_str}）" if in_prog_str else "")
                        + "，完成复核/开发并更新状态，完成后按规范用 `NEXT_HANDOFF:` 交接给下一环。"
                    ),
                }
            )
        elif "执行超时" in last_subj or (last_run and last_run.get("status") == "failed" and "超时" in str(last_run.get("error") or "")):
            needs_attention = True
            reason = "上次执行超时中断"
            failed_agent = (last_run["agent"] if last_run else last_from) or "antigravity-arch"
            if failed_agent == "project-owner":
                failed_agent = "antigravity-arch"
            tail_hint = str((last_run or {}).get("output_tail") or "").strip().splitlines()
            last_line = tail_hint[-1][:100] if tail_hint else "未捕获尾部日志"
            diag_parts.append(f"`{failed_agent}` 上次执行因超时中断，终止前停在：`{last_line}`。")
            task_hint = f"（进行中任务：{in_prog[0]['id']} {in_prog[0].get('title','')}）" if in_prog else ""
            suggestions.append(
                {
                    "label": f"安全续跑 {failed_agent}（防重复启动）",
                    "targets": [failed_agent],
                    "prompt": (
                        f"上次执行超时已中断{task_hint}。请先检查本地工作区未提交文件以及远端/后台任务是否已经跑完或仍在运行（**切勿盲目重复启动耗时作业**），"
                        "承接已有成果继续收口，完成后汇报验证结果并用 `NEXT_HANDOFF:` 交接。"
                    ),
                }
            )
        elif "执行异常" in last_subj or "no output produced" in last_body or (last_run and last_run.get("status") in ("failed", "cancelled")):
            needs_attention = True
            reason = "上次执行异常或被手动取消"
            failed_agent = (last_run["agent"] if last_run else last_from) or "antigravity-arch"
            if failed_agent == "project-owner":
                failed_agent = "antigravity-arch"
            diag_parts.append(f"`{failed_agent}` 上次执行未正常完成（{(last_run or {}).get('error') or '已取消/报错'}）。")
            suggestions.append(
                {
                    "label": f"重试 {failed_agent} 当前步骤",
                    "targets": [failed_agent],
                    "prompt": "请先检查工作区状态与最新群聊记录，跳过已完成部分，修复上次阻塞后继续推进当前任务，完成后用 `NEXT_HANDOFF:` 交接。",
                }
            )

        for issue in in_prog[:2]:
            assignee = issue.get("assignee") if issue.get("assignee") in ("workbuddy-pm", "codex-dev", "antigravity-arch") else "codex-dev"
            if not any(issue["id"] in s["prompt"] for s in suggestions):
                suggestions.append(
                    {
                        "label": f"推进进行中：{issue['id']} → {assignee}",
                        "targets": [assignee],
                        "prompt": (
                            f"请继续推进进行中任务 `{issue['id']}`（{issue.get('title', '')}）：先核查已有改动与验证状态，"
                            "完成剩余内容后提交审查，并在末尾写 `NEXT_HANDOFF:`。"
                        ),
                    }
                )

        for issue in ready_issues[:2]:
            assignee = issue.get("assignee") if issue.get("assignee") in ("workbuddy-pm", "codex-dev", "antigravity-arch") else "antigravity-arch"
            if not any(issue["id"] in s["prompt"] for s in suggestions):
                suggestions.append(
                    {
                        "label": f"启动就绪任务：{issue['id']} → {assignee}",
                        "targets": [assignee],
                        "prompt": (
                            f"请运行 `bd show {issue['id']}` 并认领执行就绪任务 `{issue['id']}`（{issue.get('title', '')}），"
                            "完成后汇报交付物与验证结果并用 `NEXT_HANDOFF:` 交接。"
                        ),
                    }
                )

        dirty_wts = [w for w in worktrees if w.get("dirty_count", 0) > 0 and w["name"] != "main"]
        if dirty_wts:
            diag_parts.append("未提交改动：" + "，".join(f"{w['name']}({w['branch']}: {w['dirty_count']}项)" for w in dirty_wts) + "。")
        if needs_human:
            needs_attention = True
            diag_parts.append("存在标记 `needs-human` 的任务：" + "、".join(i["id"] for i in needs_human[:3]) + "。")
        if not diag_parts:
            closed_cnt = sum(1 for i in issues if i.get("status") == "closed")
            diag_parts.append(
                f"当前任务进度 {closed_cnt}/{len(issues)} 已完成，进行中 {len(in_prog)} 项，无阻塞可开工 {len(ready_issues)} 项。"
                if issues
                else f"当前频道共有 {len(thread_msgs)} 条协作记录，可随时指派任意角色推进下一步。"
            )
        if not suggestions:
            suggestions.append(
                {
                    "label": "让统筹端盘点全盘进度",
                    "targets": ["antigravity-arch"],
                    "prompt": "请盘点当前最新进展、已产出文档与剩余待办，给出下一步明确分工并用 `NEXT_HANDOFF:` 指派下一环。",
                }
            )

        ai_used = False
        if use_ai:
            ai_result = self._refine_suggestion_with_ai(project, thread_id, thread_msgs, issues, last_run)
            if ai_result:
                ai_used = True
                if ai_result.get("diagnosis"):
                    diag_parts = [ai_result["diagnosis"]]
                if ai_result.get("suggestions"):
                    suggestions = ai_result["suggestions"] + suggestions[:1]

        return {
            "ok": True,
            "needs_attention": needs_attention,
            "reason": reason,
            "diagnosis": " ".join(diag_parts),
            "ai_refined": ai_used,
            "suggestions": suggestions[:3],
        }

    def _refine_suggestion_with_ai(
        self,
        project: dict[str, Any],
        thread_id: str,
        thread_msgs: list[dict[str, Any]],
        issues: list[dict[str, Any]],
        last_run: dict[str, Any] | None,
    ) -> dict[str, Any] | None:
        agy_bin = resolve_executable("agy")
        if not agy_bin:
            return None
        msgs_txt = "\n".join(f"- #{m.get('id')} [{m.get('from')}]: {(m.get('body_md') or '')[:350]}" for m in thread_msgs[-6:])
        open_issues = [f"{i['id']} [{i.get('status')}] ({i.get('assignee')}) {i.get('title')}" for i in issues if i.get("status") != "closed"][:10]
        tail = (last_run or {}).get("output_tail", "")[:400]
        prompt = (
            "你是多智能体项目协调诊断助手。只做纯文本分析，不要调用任何工具、不要修改任何文件。\n"
            "根据以下上下文，只输出一个合法 JSON 对象（不要 markdown 代码块），格式如下：\n"
            '{"diagnosis":"不超过60字的中文现场诊断","suggestions":[{"label":"简短按钮名","targets":["codex-dev"],"prompt":"可直接发给群聊的中文续跑指令"}]}\n'
            "targets 只能从 workbuddy-pm, codex-dev, antigravity-arch 中选。\n\n"
            f"线程: {thread_id}\n未关闭任务:\n" + "\n".join(open_issues) + f"\n\n最近消息:\n{msgs_txt}\n\n上次执行尾日志:\n{tail}\n"
        )[:12000]
        tmp_prompt: Path | None = None
        try:
            cmd = [agy_bin, "--output-format", "text", "--mode", "plan"]
            if len(prompt) > AGY_PROMPT_SPILL_THRESHOLD:
                fd, tmp_p = tempfile.mkstemp(prefix="agy-suggest-", suffix=".txt")
                os.close(fd)
                tmp_prompt = Path(tmp_p)
                tmp_prompt.write_text(prompt, encoding="utf-8")
                cmd += ["--add-dir", str(tmp_prompt.parent.resolve()), f"--print=请完整读取 `{tmp_prompt}` 并严格按要求仅输出 JSON 对象。"]
            else:
                cmd += [f"--print={prompt}"]
            proc = subprocess.run(
                cmd,
                cwd=project["repo_path"],
                env=build_env(project["repo_path"]),
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=35,
                check=False,
                creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
            )
            raw = strip_ansi(proc.stdout or "").strip()
            m = re.search(r"\{[\s\S]*\}", raw)
            if not m:
                return None
            parsed = json.loads(m.group(0))
            if isinstance(parsed, dict) and isinstance(parsed.get("suggestions"), list):
                valid = []
                for s in parsed["suggestions"][:2]:
                    if not isinstance(s, dict) or not s.get("prompt"):
                        continue
                    tgs = [t for t in (s.get("targets") or []) if t in ALL_AGENT_IDS]
                    valid.append({
                        "label": str(s.get("label") or "AI 续跑建议")[:32],
                        "targets": tgs or ["antigravity-arch"],
                        "prompt": str(s["prompt"]),
                    })
                if valid:
                    return {"diagnosis": str(parsed.get("diagnosis") or ""), "suggestions": valid}
        except Exception:
            return None
        finally:
            if tmp_prompt and tmp_prompt.exists():
                try:
                    tmp_prompt.unlink()
                except Exception:
                    pass
        return None
