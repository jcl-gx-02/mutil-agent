#!/usr/bin/env python3
"""
v3 Multi-Project Worker Scheduler:
  - Coalescing queue (prevents duplicate stacked runs for same project/thread/agent)
  - Late context binding (fetches freshest messages & beads right before execution starts)
  - Dual timeout (idle silence timeout + hard max timeout) + full Windows process-tree kill
  - Live log streaming persisted to SQLite (hub.db)
  - Auto-Relay v3 with anti-loop guardrails
  - Smart Resume Suggester (instant structured diagnosis + optional read-only AI refinement)
"""

from __future__ import annotations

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
    build_env,
    get_beads_issues,
    get_beads_ready,
    get_project_worktrees,
    invalidate_project_caches,
    resolve_executable,
)

ANSI_RE = re.compile(r"\x1b\[[0-9;]*[A-Za-z]")


def strip_ansi(text: str) -> str:
    return ANSI_RE.sub("", text)


def kill_process_tree(proc: subprocess.Popen[str]) -> None:
    if proc.poll() is not None:
        return
    if os.name == "nt":
        try:
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(proc.pid)],
                capture_output=True,
                timeout=8,
                creationflags=subprocess.CREATE_NO_WINDOW,
            )
        except Exception:
            pass
    try:
        proc.kill()
    except Exception:
        pass


def parse_relay_targets(reply_text: str, sender_name: str) -> list[str]:
    """Extract next-hop agent targets strictly from explicit handoff markers.
    Only halts on an explicit bracketed [NEEDS-HUMAN] signal (not prose mentioning `needs-human` rules).
    """
    if not reply_text:
        return []
    # Match an actual bracketed [NEEDS-HUMAN] halt signal (not bare `needs-human` inside rule descriptions)
    if re.search(r"(?i)(?:^|\s)\*{0,2}\[NEEDS-HUMAN\]\*{0,2}(?:\s|$|[:：])", reply_text):
        return []

    def _extract_mentions(segment: str) -> list[str]:
        found: list[str] = []
        low = segment.lower()
        for name, aliases in (
            ("workbuddy-pm", ["@workbuddy-pm", "@workbuddy"]),
            ("codex-dev", ["@codex-dev", "@codex"]),
            ("antigravity-arch", ["@antigravity-arch", "@antigravity"]),
        ):
            if name == sender_name:
                continue
            if any(a in low for a in aliases) and name not in found:
                found.append(name)
        return found

    handoff_matches = re.findall(r"(?im)^\s*(?:[-*]\s*)?[`*]{0,2}NEXT_HANDOFF[`*]{0,2}\s*[:：]\s*(.+)$", reply_text)
    if handoff_matches:
        last_line = handoff_matches[-1].strip().strip("`*")
        if re.search(r"(?i)\bnone\b|\[needs-human\]|无|暂停|人工", last_line):
            return []
        return _extract_mentions(last_line)

    for m in re.finditer(r"(?im)From\s*[-–—]?>\s*To\*{0,2}\s*[:：]\s*(.+)$", reply_text):
        line = m.group(1)
        rhs = line.split("->", 1)[1] if "->" in line else line
        rhs = re.split(r"[（(]\s*(?:抄送|cc)", rhs, flags=re.I)[0]
        targets = _extract_mentions(rhs)
        if targets:
            return targets

    return []


class WorkerManager:
    def __init__(
        self,
        db: HubDB,
        mail: AgentMailClient,
        on_event: Callable[[str, dict[str, Any]], None] | None = None,
    ) -> None:
        self.db = db
        self.mail = mail
        self.on_event = on_event

        self._lock = threading.RLock()
        # (project_id, agent) -> currently running job dict
        self._running: dict[tuple[str, str], dict[str, Any]] = {}
        # (project_id, agent) -> list of pending job dicts (coalesced per thread_id)
        self._queues: dict[tuple[str, str], list[dict[str, Any]]] = {}
        # run_id -> job dict (for both queued and running)
        self._live_by_id: dict[str, dict[str, Any]] = {}
        # run_id -> Popen
        self._procs: dict[str, subprocess.Popen[str]] = {}

    def _emit(self, project_id: str, event_type: str, data: dict[str, Any]) -> None:
        if self.on_event:
            try:
                self.on_event(project_id, {"type": event_type, **data})
            except Exception:
                pass

    def get_active_runs(self, project_id: str) -> list[dict[str, Any]]:
        now = time.time()
        result: list[dict[str, Any]] = []
        with self._lock:
            for job in self._live_by_id.values():
                if job["project_id"] != project_id:
                    continue
                copy = {
                    "run_id": job["run_id"],
                    "project_id": job["project_id"],
                    "thread_id": job["thread_id"],
                    "agent": job["agent"],
                    "status": job["status"],
                    "trigger_source": job["trigger_source"],
                    "relay_hop": job["relay_hop"],
                    "command_preview": job["command_preview"],
                    "prompt_summary": job["prompt_summary"],
                    "output_tail": job["output_tail"],
                    "coalesced_count": job.get("coalesced_count", 1),
                    "started_at": job["started_at"],
                    "elapsed_sec": int(now - job["started_epoch"]),
                    "idle_sec": int(now - job.get("last_activity_epoch", now)) if job["status"] == "running" else 0,
                    "idle_timeout_sec": job.get("idle_timeout_sec", 900),
                    "max_timeout_sec": job.get("max_timeout_sec", 3600),
                }
                result.append(copy)
        result.sort(key=lambda x: (0 if x["status"] == "running" else 1, x["started_at"]))
        return result

    def get_live_log(self, run_id: str) -> dict[str, Any] | None:
        with self._lock:
            job = self._live_by_id.get(run_id)
            if job:
                return {
                    "run_id": run_id,
                    "project_id": job["project_id"],
                    "thread_id": job["thread_id"],
                    "agent": job["agent"],
                    "status": job["status"],
                    "command_preview": job["command_preview"],
                    "full_log": "".join(job.get("log_chunks", [])),
                    "output_tail": job["output_tail"],
                    "error": job.get("error"),
                    "started_at": job["started_at"],
                    "finished_at": None,
                }
        return self.db.get_run_detail(run_id)

    def enqueue(
        self,
        project: dict[str, Any],
        agent_name: str,
        thread_id: str,
        instruction: str,
        recipients_in_thread: list[str],
        trigger_source: str = "human",
        relay_hop: int = 0,
    ) -> dict[str, Any]:
        """Enqueue a run with coalescing: at most 1 queued slot per (project, agent, thread)."""
        pid = project["id"]
        slot_key = (pid, agent_name)

        with self._lock:
            queue = self._queues.setdefault(slot_key, [])
            # Coalesce if there is already a queued job for this exact (project, agent, thread)
            for existing in queue:
                if existing["thread_id"] == thread_id:
                    existing["coalesced_count"] = existing.get("coalesced_count", 1) + 1
                    existing["instruction"] = existing["instruction"] + "\n\n[合并追加指令]\n" + instruction
                    existing["prompt_summary"] = instruction[:120]
                    existing["relay_hop"] = max(existing["relay_hop"], relay_hop)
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
                "instruction": instruction,
                "recipients_in_thread": list(recipients_in_thread),
                "command_preview": "",
                "prompt_summary": instruction[:120],
                "output_tail": "",
                "log_chunks": [],
                "coalesced_count": 1,
                "error": None,
                "started_at": now_iso,
                "started_epoch": now_ep,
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
        job["status"] = "running"
        job["started_epoch"] = time.time()
        job["last_activity_epoch"] = job["started_epoch"]
        self._running[slot_key] = job
        self.db.update_run(job["run_id"], status="running")
        t = threading.Thread(target=self._run_worker, args=(slot_key, job), daemon=True)
        t.start()

    def cancel_run(self, run_id: str) -> dict[str, Any]:
        proc_to_kill: subprocess.Popen[str] | None = None
        pid: str | None = None
        with self._lock:
            job = self._live_by_id.get(run_id)
            if not job:
                return {"ok": False, "error": "任务已结束或不存在"}
            pid = job["project_id"]
            if job["status"] == "queued":
                # Remove directly from queue without ever starting!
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
                return {"ok": True, "cancelled": run_id, "was_queued": True}

            job["status"] = "cancelled"
            job["error"] = "已由用户手动取消"
            proc_to_kill = self._procs.get(run_id)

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
            for (pid, agent), q in list(self._queues.items()):
                if pid != project_id:
                    continue
                for qj in q:
                    rid = qj["run_id"]
                    stopped_ids.append(rid)
                    self._live_by_id.pop(rid, None)
                    self.db.update_run(rid, status="cancelled", error="已触发一键急停", finished_at=now, duration_sec=0)
                self._queues[(pid, agent)] = []

            for (pid, agent), rj in list(self._running.items()):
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
        my_wt = next((w for w in wts if w["name"] == wt_key), None)
        if my_wt and my_wt.get("exists") and my_wt.get("branch") != "(非 Git 目录)":
            dirty = my_wt.get("dirty_files") or []
            dirty_str = ", ".join(dirty[:8]) + (" ..." if len(dirty) > 8 else "") if dirty else "干净"
            last_commit = (my_wt.get("recent_commits") or ["(无)"])[0]
            lines.append(f"- 本端工作区 ({my_wt.get('branch')})：最新提交 `{last_commit}`；未提交改动：{dirty_str}")
        elif not lines:
            lines.append(f"- 共享协作目录：`{project['repo_path']}`（轻量协作模式）")
        return "\n".join(lines)

    def _build_prompt(
        self,
        project: dict[str, Any],
        agent_name: str,
        thread_id: str,
        instruction: str,
        recent_thread_msgs: list[dict[str, Any]],
    ) -> str:
        history_lines = []
        for m in recent_thread_msgs[-6:]:
            sender = m.get("from", "unknown")
            body = (m.get("body_md") or "").strip()
            if len(body) > 750:
                body = body[:750] + "\n...[truncated]"
            history_lines.append(f"[{sender}]: {body}")
        history_block = "\n\n".join(history_lines) if history_lines else "(无历史上下文)"
        snapshot_block = self._build_live_snapshot(project, agent_name)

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

        # Build teammate directory so agents know each other's configured roles in this project
        team_lines = []
        for aid, sk in (("workbuddy-pm", "workbuddy"), ("codex-dev", "codex"), ("antigravity-arch", "antigravity")):
            rc = roles_cfg.get(sk, {}) if isinstance(roles_cfg, dict) else {}
            rname = rc.get("display_name") or AGENTS_META[aid]["label"]
            team_lines.append(f"`@{aid}`({rname})")
        team_str = " / ".join(team_lines)

        lease_rule = (
            "2. **物理隔离免冗余租约**：你在自己专属 Worktree 内编辑私有文件无需反复申请/释放 `file_reservation_paths`；仅操作共享外部资源（如远端主机 GPU 或跨端共享文件）时才需加锁。\n"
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
            f"4. **自动接力协议**：完成后若需自动唤醒下一位成员，请在回复**最后单独一行**写 `NEXT_HANDOFF: @codex-dev`（可写 `@workbuddy-pm` / `@codex-dev` / `@antigravity-arch`，不可写自己）；若需人类确认或已收口，最后一行写 `NEXT_HANDOFF: NONE`（受阻写 `[NEEDS-HUMAN]` + `NEXT_HANDOFF: NONE`）。\n\n"
            f"=== 当前项目状态快照 ===\n{snapshot_block}\n\n"
            f"=== 最近群聊上下文（thread: {thread_id}） ===\n{history_block}\n\n"
            f"=== 本次任务指令 ===\n{instruction}\n"
        )

    def _run_worker(self, slot_key: tuple[str, str], job: dict[str, Any]) -> None:
        pid, agent_name = slot_key
        run_id = job["run_id"]
        thread_id = job["thread_id"]
        tmp_out: Path | None = None
        proc: subprocess.Popen[str] | None = None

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

            # LATE CONTEXT BINDING: fetch freshest messages right now when execution actually begins!
            all_msgs, _ = self.mail.fetch_project_messages(project["project_key"], repo_path=project["repo_path"], force=True)
            thread_msgs = [m for m in all_msgs if (m.get("thread_id") or "room-main") == thread_id]
            prompt = self._build_prompt(project, agent_name, thread_id, job["instruction"], thread_msgs)

            env = build_env(project["repo_path"])
            if agent_name == "workbuddy-pm":
                cfg = settings["workbuddy"]
                cb_bin = resolve_executable("codebuddy")
                if not cb_bin:
                    raise RuntimeError("未找到 codebuddy CLI")
                cwd = Path(project["repo_path"])
                cmd = ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", cb_bin] if cb_bin.lower().endswith(".ps1") else [cb_bin]
                perm = cfg.get("permission_mode") or "acceptEdits"
                cmd += ["-p", "--output-format", "text", "--permission-mode", perm]
                if perm == "bypassPermissions":
                    cmd += ["-y"]
                if cfg.get("model"):
                    cmd += ["--model", str(cfg["model"]).strip()]
                preview = f"codebuddy -p --permission-mode {perm}" + (f" --model {cfg['model']}" if cfg.get("model") else "")
                stdin_payload: str | None = prompt
            elif agent_name == "codex-dev":
                cfg = settings["codex"]
                cx_bin = resolve_executable("codex")
                if not cx_bin:
                    raise RuntimeError("未找到 codex CLI")
                cwd = Path(project["worktree_codex"])
                fd, tmp_name = tempfile.mkstemp(prefix="codex-v3-", suffix=".txt")
                os.close(fd)
                tmp_out = Path(tmp_name)
                cmd = ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", cx_bin] if cx_bin.lower().endswith(".ps1") else [cx_bin]
                cmd += ["exec", "-C", str(cwd), "-o", str(tmp_out), "--color", "never"]
                if cfg.get("model"):
                    cmd += ["-m", str(cfg["model"]).strip()]
                if cfg.get("effort"):
                    cmd += ["-c", f'model_reasoning_effort="{cfg["effort"]}"']
                sandbox = cfg.get("sandbox") or "workspace-write"
                if cfg.get("approve_for_me") and sandbox == "workspace-write":
                    cmd += ["--approve-for-me"]
                    perm_desc = "--approve-for-me"
                else:
                    cmd += ["-s", sandbox]
                    perm_desc = f"-s {sandbox}"
                cmd += ["-"]
                preview = f"codex exec {perm_desc}" + (f" -m {cfg['model']}" if cfg.get("model") else "") + f" effort={cfg.get('effort')}"
                stdin_payload = prompt
            else:
                cfg = settings["antigravity"]
                agy_bin = resolve_executable("agy")
                if not agy_bin:
                    raise RuntimeError("未找到 agy CLI")
                cwd = Path(project["worktree_antigravity"])
                cmd = [agy_bin, "--output-format", "text"]
                model_id = str(cfg.get("model") or "").strip()
                effort_val = str(cfg.get("effort") or "").strip()
                if model_id:
                    cmd += ["--model", model_id]
                model_has_effort = any(model_id.endswith(suf) for suf in ("-low", "-medium", "-high", "-xhigh"))
                if effort_val and not model_has_effort:
                    cmd += ["--effort", effort_val]
                mode = cfg.get("mode") or "bypass"
                if mode == "bypass":
                    cmd += ["--dangerously-skip-permissions"]
                    mode_desc = "--dangerously-skip-permissions"
                else:
                    cmd += ["--mode", mode]
                    mode_desc = f"--mode {mode}"
                if cfg.get("sandbox"):
                    cmd += ["--sandbox"]
                cmd += [f"--print={prompt}"]
                preview = f"agy {mode_desc}" + (f" --model {model_id}" if model_id else "")
                stdin_payload = None

            with self._lock:
                job["command_preview"] = preview
            self.db.update_run(run_id, command_preview=preview)
            self._emit(pid, "runs_updated", {"started": run_id})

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

            if stdin_payload is not None and proc.stdin is not None:
                try:
                    proc.stdin.write(stdin_payload)
                    proc.stdin.close()
                except Exception:
                    pass

            def _reader() -> None:
                assert proc is not None and proc.stdout is not None
                for raw_line in proc.stdout:
                    clean_ln = strip_ansi(raw_line).rstrip()
                    with self._lock:
                        job["log_chunks"].append(raw_line)
                        if clean_ln:
                            job["last_activity_epoch"] = time.time()
                            recent_nonempty = [
                                strip_ansi(x).rstrip() for x in job["log_chunks"][-60:] if x.strip()
                            ][-6:]
                            job["output_tail"] = "\n".join(recent_nonempty)[-500:]

            reader_t = threading.Thread(target=_reader, daemon=True)
            reader_t.start()

            timeout_kind: str | None = None
            while proc.poll() is None:
                now = time.time()
                if (now - job["started_epoch"]) > max_timeout_sec:
                    timeout_kind = f"总时长超过上限（>{max_timeout_min}分钟）"
                    kill_process_tree(proc)
                    break
                if (now - job["last_activity_epoch"]) > idle_timeout_sec:
                    timeout_kind = f"连续静默无输出超时（>{idle_timeout_min}分钟）"
                    kill_process_tree(proc)
                    break
                time.sleep(0.3)

            reader_t.join(timeout=3)
            full_log = strip_ansi("".join(job["log_chunks"]))
            rc = proc.returncode

            with self._lock:
                was_cancelled = job["status"] == "cancelled"

            if was_cancelled:
                self.db.update_run(
                    run_id,
                    status="cancelled",
                    output_tail=job["output_tail"],
                    full_log=full_log[-120000:],
                    error=job.get("error") or "已由用户手动取消",
                    finished_at=utc_now(),
                    duration_sec=int(time.time() - job["started_epoch"]),
                )
                return

            if timeout_kind:
                err_msg = f"执行超时：{timeout_kind}，已自动终止。"
                tail = job["output_tail"].strip()
                body_detail = f"⚠️ {err_msg}"
                if tail:
                    body_detail += f"\n\n**终止前最后进度日志**：\n```\n{tail}\n```"
                self.db.update_run(
                    run_id,
                    status="failed",
                    output_tail=tail,
                    full_log=full_log[-120000:],
                    error=err_msg,
                    finished_at=utc_now(),
                    duration_sec=int(time.time() - job["started_epoch"]),
                )
                self.mail.send_message(
                    project_key=project["project_key"],
                    sender_name=agent_name,
                    recipients=["project-owner"],
                    subject=f"[{thread_id}] {AGENTS_META[agent_name]['label']} 执行超时",
                    body_md=body_detail,
                    thread_id=thread_id,
                    importance="high",
                    repo_path=project["repo_path"],
                )
                invalidate_project_caches(pid)
                self._emit(pid, "thread_interrupted", {"thread_id": thread_id, "reason": err_msg})
                return

            final_reply = ""
            if tmp_out and tmp_out.exists():
                final_reply = strip_ansi(tmp_out.read_text(encoding="utf-8", errors="replace")).strip()
            if not final_reply:
                final_reply = full_log.strip()
            if rc != 0 and not final_reply:
                raise RuntimeError(f"CLI 返回退出码 {rc}")
            if rc != 0:
                final_reply = f"⚠️ CLI 返回退出码 {rc}，输出如下：\n\n{final_reply}"
            if not final_reply:
                final_reply = "(已完成执行，但未产生文本输出)"

            reply_to = list(dict.fromkeys(["project-owner"] + [r for r in job["recipients_in_thread"] if r != agent_name]))
            self.mail.send_message(
                project_key=project["project_key"],
                sender_name=agent_name,
                recipients=reply_to,
                subject=f"[{thread_id}] {AGENTS_META[agent_name]['label']} 回复",
                body_md=final_reply,
                thread_id=thread_id,
                importance="normal",
                repo_path=project["repo_path"],
            )
            invalidate_project_caches(pid)

            self.db.update_run(
                run_id,
                status="completed" if rc == 0 else "failed",
                output_tail=final_reply[:400],
                full_log=full_log[-120000:],
                final_reply=final_reply[:60000],
                error=None if rc == 0 else f"exit code {rc}",
                finished_at=utc_now(),
                duration_sec=int(time.time() - job["started_epoch"]),
            )
            self._emit(pid, "message_added", {"thread_id": thread_id, "from": agent_name})

            # v3 Auto-Relay with anti-loop guardrail
            latest_proj = self.db.get_project(pid)
            if rc == 0 and latest_proj and latest_proj["settings"].get("relay", {}).get("enabled", True):
                next_targets = parse_relay_targets(final_reply, agent_name)
                if next_targets:
                    max_hops = max(1, int(latest_proj["settings"]["relay"].get("max_hops", 5) or 5))
                    used_hops = self.db.get_relay_hop(pid, thread_id)
                    if used_hops >= max_hops:
                        self.db.set_relay_hop(pid, thread_id, used_hops, pause_reason=f"已达自动接力上限 ({used_hops}/{max_hops})")
                        target_str = ", ".join(f"@{t}" for t in next_targets)
                        self.mail.send_message(
                            project_key=latest_proj["project_key"],
                            sender_name="project-owner",
                            recipients=["workbuddy-pm", "codex-dev", "antigravity-arch"],
                            subject=f"[{thread_id}] [NEEDS-HUMAN] 自动接力已达上限 ({used_hops}/{max_hops})",
                            body_md=(
                                f"🛑 **自动接力护栏触发**：线程 `#{thread_id}` 已连续自动接力 **{used_hops}/{max_hops}** 轮。\n\n"
                                f"`{agent_name}` 本轮建议继续交接给 {target_str}，已自动暂停等待人工确认。\n"
                                f"可点击对话框上方的 **「💡 续跑建议」** 一键填入下一棒指令继续推进。"
                            ),
                            thread_id=thread_id,
                            importance="high",
                            repo_path=latest_proj["repo_path"],
                        )
                        self._emit(pid, "thread_interrupted", {"thread_id": thread_id, "reason": "自动接力达到上限"})
                    else:
                        new_hop = used_hops + 1
                        self.db.set_relay_hop(pid, thread_id, new_hop, pause_reason=None)
                        handoff_prompt = (
                            f"【自动接力 第 {new_hop}/{max_hops} 轮】上一环节由 `{agent_name}` 完成并交接给你。\n"
                            f"请结合最新群聊记录与 `bd ready` / `bd show`，立即推进分配给你的任务；完成后给出结构化汇报，并用 `NEXT_HANDOFF:` 标明下一位接力对象（或 `NONE`）。"
                        )
                        cur_settings = latest_proj["settings"]
                        for nxt in next_targets:
                            if nxt == "workbuddy-pm" and cur_settings["workbuddy"].get("auto_dispatch", True) and resolve_executable("codebuddy"):
                                self.enqueue(latest_proj, "workbuddy-pm", thread_id, handoff_prompt, next_targets, trigger_source="relay", relay_hop=new_hop)
                            elif nxt == "codex-dev" and cur_settings["codex"].get("auto_dispatch", True):
                                self.enqueue(latest_proj, "codex-dev", thread_id, handoff_prompt, next_targets, trigger_source="relay", relay_hop=new_hop)
                            elif nxt == "antigravity-arch" and cur_settings["antigravity"].get("auto_dispatch", True):
                                self.enqueue(latest_proj, "antigravity-arch", thread_id, handoff_prompt, next_targets, trigger_source="relay", relay_hop=new_hop)

        except Exception as e:
            err_str = str(e)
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
            if proj_now:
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
            if tmp_out and tmp_out.exists():
                try:
                    tmp_out.unlink()
                except Exception:
                    pass
            with self._lock:
                self._procs.pop(run_id, None)
                self._live_by_id.pop(run_id, None)
                if self._running.get(slot_key) is job:
                    self._running.pop(slot_key, None)
                self._start_next_locked(slot_key)
            self._emit(pid, "runs_updated", {"finished": run_id})

    # ---------- Smart Resume Suggester ----------

    def suggest_resume(
        self,
        project: dict[str, Any],
        thread_id: str,
        use_ai: bool = False,
    ) -> dict[str, Any]:
        """Generate instant context-aware resume diagnosis & clickable prompts (optionally refined by fast read-only AI)."""
        pid = project["id"]
        all_msgs, _ = self.mail.fetch_project_messages(project["project_key"], repo_path=project["repo_path"], max_age_sec=2.0)
        thread_msgs = [m for m in all_msgs if (m.get("thread_id") or "room-main") == thread_id]
        last_msg = thread_msgs[-1] if thread_msgs else None

        issues, _ = get_beads_issues(project, max_age_sec=4.0)
        ready_issues = get_beads_ready(project)
        in_prog = [i for i in issues if i.get("status") == "in_progress"]
        needs_human = [i for i in issues if "needs-human" in (i.get("labels") or []) and i.get("status") != "closed"]
        worktrees = get_project_worktrees(project, max_age_sec=6.0)
        recent_runs = [r for r in self.db.list_recent_runs(pid, limit=15) if r["thread_id"] == thread_id]
        last_run = recent_runs[0] if recent_runs else None

        suggestions: list[dict[str, Any]] = []
        reason = "常规续跑建议"
        needs_attention = False
        diag_parts: list[str] = []

        # Analyze last message / run state
        last_subj = str((last_msg or {}).get("subject") or "")
        last_body = str((last_msg or {}).get("body_md") or "")
        last_from = str((last_msg or {}).get("from") or "")

        if "自动接力已达上限" in last_subj or "自动接力护栏触发" in last_body:
            needs_attention = True
            reason = "自动接力达到上限暂停"
            # Find the actual handoff message right before the guardrail notice
            prev_agent_msg = next((m for m in reversed(thread_msgs[:-1]) if m.get("from") != "project-owner"), None)
            prev_from = prev_agent_msg.get("from") if prev_agent_msg else "上一端"
            next_targets = parse_relay_targets(str((prev_agent_msg or {}).get("body_md") or ""), prev_from)
            if not next_targets:
                next_targets = ["antigravity-arch"]
            diag_parts.append(f"`{prev_from}` 已完成上一棒并建议交接给 {', '.join(next_targets)}，因达到自动接力上限而暂停。")
            target_names = "、".join(next_targets)
            in_prog_str = "、".join(f"{i['id']}({i.get('title','')[:28]})" for i in in_prog[:2])
            suggestions.append(
                {
                    "label": f"放行接力 → {target_names}",
                    "targets": next_targets,
                    "prompt": (
                        f"继续推进：请接手 `{prev_from}` 在消息 #{(prev_agent_msg or {}).get('id', '?')} 交付的结果"
                        + (f"（当前进行中任务：{in_prog_str}）" if in_prog_str else "")
                        + "，完成复核/开发并更新 `bd` 状态，完成后按规范用 `NEXT_HANDOFF:` 交接给下一环。"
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

        # Always add task-graph driven suggestions for in_progress / ready issues
        for issue in in_prog[:2]:
            assignee = issue.get("assignee") or "codex-dev"
            if assignee not in ("workbuddy-pm", "codex-dev", "antigravity-arch"):
                assignee = "codex-dev"
            if not any(issue["id"] in s["prompt"] for s in suggestions):
                suggestions.append(
                    {
                        "label": f"推进进行中：{issue['id']} → {assignee}",
                        "targets": [assignee],
                        "prompt": (
                            f"请继续推进进行中任务 `{issue['id']}`（{issue.get('title', '')}）：先核查已有改动与测试状态，"
                            "完成剩余实现与自测后按规范提交审查，并在末尾写 `NEXT_HANDOFF:`。"
                        ),
                    }
                )

        for issue in ready_issues[:2]:
            assignee = issue.get("assignee") or "antigravity-arch"
            if assignee not in ("workbuddy-pm", "codex-dev", "antigravity-arch"):
                assignee = "antigravity-arch"
            if not any(issue["id"] in s["prompt"] for s in suggestions):
                suggestions.append(
                    {
                        "label": f"启动就绪任务：{issue['id']} → {assignee}",
                        "targets": [assignee],
                        "prompt": (
                            f"请运行 `bd show {issue['id']}` 并认领执行就绪任务 `{issue['id']}`（{issue.get('title', '')}），"
                            "严格遵守 `AGENTS.md`，完成后汇报交付物与验证结果并用 `NEXT_HANDOFF:` 交接。"
                        ),
                    }
                )

        # Worktree dirty hint
        dirty_wts = [w for w in worktrees if w.get("dirty_count", 0) > 0 and w["name"] != "main"]
        if dirty_wts:
            diag_parts.append(
                "未提交改动：" + "，".join(f"{w['name']}({w['branch']}: {w['dirty_count']}项)" for w in dirty_wts) + "。"
            )
        if needs_human:
            needs_attention = True
            diag_parts.append("存在标记 `needs-human` 的任务：" + "、".join(i["id"] for i in needs_human[:3]) + "。")
        if not diag_parts:
            closed_cnt = sum(1 for i in issues if i.get("status") == "closed")
            diag_parts.append(
                f"当前 Beads 进度 {closed_cnt}/{len(issues)} 已完成，进行中 {len(in_prog)} 项，无阻塞可开工 {len(ready_issues)} 项。"
            )
        if not suggestions:
            suggestions.append(
                {
                    "label": "让架构师盘点全盘进度",
                    "targets": ["antigravity-arch"],
                    "prompt": "请盘点当前 `bd` 任务进度、各端分支提交状态与剩余风险，给出下一步明确分工并用 `NEXT_HANDOFF:` 指派下一环。",
                }
            )

        # Optional fast read-only AI refinement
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
        msgs_txt = "\n".join(
            f"- #{m.get('id')} [{m.get('from')}]: {(m.get('body_md') or '')[:350]}" for m in thread_msgs[-6:]
        )
        open_issues = [f"{i['id']} [{i.get('status')}] ({i.get('assignee')}) {i.get('title')}" for i in issues if i.get("status") != "closed"][:10]
        tail = (last_run or {}).get("output_tail", "")[:400]
        prompt = (
            "你是多智能体项目协调诊断助手。只做纯文本分析，不要调用任何工具、不要修改任何文件。\n"
            "根据以下上下文，只输出一个合法 JSON 对象（不要 markdown 代码块），格式如下：\n"
            '{"diagnosis":"不超过60字的中文现场诊断","suggestions":[{"label":"简短按钮名","targets":["codex-dev"],"prompt":"可直接发给群聊的中文续跑指令"}]}\n'
            "targets 只能从 workbuddy-pm, codex-dev, antigravity-arch 中选。\n\n"
            f"线程: {thread_id}\n未关闭任务:\n" + "\n".join(open_issues) + f"\n\n最近消息:\n{msgs_txt}\n\n上次执行尾日志:\n{tail}\n"
        )
        try:
            proc = subprocess.run(
                [agy_bin, "--output-format", "text", "--model", "gemini-4-hydrogen-medium", "--mode", "plan", f"--print={prompt}"],
                cwd=project["repo_path"],
                env=build_env(project["repo_path"]),
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="replace",
                timeout=35,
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
                    tgs = [t for t in (s.get("targets") or []) if t in ("workbuddy-pm", "codex-dev", "antigravity-arch")]
                    valid.append({
                        "label": str(s.get("label") or "AI 续跑建议")[:32],
                        "targets": tgs or ["antigravity-arch"],
                        "prompt": str(s["prompt"]),
                    })
                if valid:
                    return {"diagnosis": str(parsed.get("diagnosis") or ""), "suggestions": valid}
        except Exception:
            return None
        return None
