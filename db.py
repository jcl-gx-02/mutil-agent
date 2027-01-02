#!/usr/bin/env python3
"""
SQLite persistence layer for Agent Hub v3.
Zero external dependencies (Python stdlib sqlite3, WAL mode, thread-safe).
"""

from __future__ import annotations

import json
import sqlite3
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

HUB_ROOT = Path(__file__).resolve().parent
DATA_DIR = HUB_ROOT / "data"
DB_PATH = DATA_DIR / "hub.db"
SCHEMA_VERSION = 2
MAX_RUNS_PER_PROJECT = 300

ROLE_PRESETS: dict[str, dict[str, Any]] = {
    "software_dev": {
        "label": "💻 软件工程研发（文档 / 编码 / 架构审查）",
        "lightweight_default": False,
        "workbuddy": {
            "display_name": "产品 / 文档",
            "prompt": "你负责需求拆解、PRD/设计文档、数据整理与进度汇报；仅允许写入 docs/、data/、reports/ 目录，严禁修改业务源码或推送 main，严格遵守项目根目录 AGENTS.md。",
        },
        "codex": {
            "display_name": "编码 / 单测",
            "prompt": "你负责独立分支编码、补齐单元测试与本地验证；严格遵守项目根目录 AGENTS.md，严禁直推 main。",
        },
        "antigravity": {
            "display_name": "架构 / 审查",
            "prompt": "你负责系统架构设计、Beads (bd) 任务拆解编排、跨模块联调与独立 Code Review；严格遵守项目根目录 AGENTS.md，严禁直推 main。",
        },
    },
    "expert_debate": {
        "label": "🧠 多模型专家会诊 / 方案辩论",
        "lightweight_default": True,
        "workbuddy": {
            "display_name": "主方案专家 (A)",
            "prompt": "你是主方案专家：针对问题提出结构化、可落地的核心方案，清晰列出关键假设、预期收益与实施路径；完成后交给红队质疑专家审视。",
        },
        "codex": {
            "display_name": "红队质疑专家 (B)",
            "prompt": "你是红队质疑专家：从技术可行性、边界风险、隐性成本与反例角度严格挑刺，指出核心薄弱点并给出更优替代方案；完成后交给综合裁决专家收敛。",
        },
        "antigravity": {
            "display_name": "综合裁决专家 (C)",
            "prompt": "你是综合裁决专家：客观权衡各方论据，去伪存真，输出最终推荐方案、风险缓解清单与优先级行动项；若已充分收敛请以 NEXT_HANDOFF: NONE 收口。",
        },
    },
    "research_report": {
        "label": "📊 深度调研与报告团队",
        "lightweight_default": True,
        "workbuddy": {
            "display_name": "资料与数据整理",
            "prompt": "你负责背景资料梳理、数据采集整理与结构化素材沉淀（可输出至 data/ 或 docs/），确保信息来源清晰可追溯。",
        },
        "codex": {
            "display_name": "定量分析与验算",
            "prompt": "你负责脚本分析、数据清洗验算、对比维度构建与深层因果剖析，产出可复现的分析结论。",
        },
        "antigravity": {
            "display_name": "主编与事实核查",
            "prompt": "你负责整体报告框架统筹、交叉核验论据与口径一致性，将最终可读报告整理落盘至 reports/ 并做简洁汇报。",
        },
    },
    "free_collab": {
        "label": "🕊️ 自由协作（无固定角色限制）",
        "lightweight_default": True,
        "workbuddy": {
            "display_name": "智能体 A",
            "prompt": "你是自由协作团队成员，无预设岗位或目录限制；请直接依据当前指令与上下文高效完成分配给你的工作。",
        },
        "codex": {
            "display_name": "智能体 B",
            "prompt": "你是自由协作团队成员，无预设岗位或目录限制；请直接依据当前指令与上下文高效完成分配给你的工作。",
        },
        "antigravity": {
            "display_name": "智能体 C",
            "prompt": "你是自由协作团队成员，无预设岗位或目录限制；请直接依据当前指令与上下文高效完成分配给你的工作。",
        },
    },
}


def build_roles_from_preset(preset_id: str) -> dict[str, Any]:
    pid = preset_id if preset_id in ROLE_PRESETS else "software_dev"
    p = ROLE_PRESETS[pid]
    return {
        "preset": pid,
        "workbuddy": dict(p["workbuddy"]),
        "codex": dict(p["codex"]),
        "antigravity": dict(p["antigravity"]),
    }


DEFAULT_PROJECT_SETTINGS: dict[str, Any] = {
    "workbuddy": {
        "auto_dispatch": True,
        "engine": "codebuddy",
        "fallback_engine": "",
        "model": "",
        "effort": "high",
        "permission_mode": "acceptEdits",
        "codex_sandbox": "workspace-write",
        "approve_for_me": True,
        "agy_mode": "bypass",
        "agy_sandbox": False,
    },
    "codex": {
        "auto_dispatch": True,
        "engine": "codex",
        "fallback_engine": "",
        "model": "",
        "effort": "high",
        "sandbox": "workspace-write",
        "approve_for_me": True,
        "permission_mode": "acceptEdits",
        "agy_mode": "bypass",
        "agy_sandbox": False,
    },
    "antigravity": {
        "auto_dispatch": True,
        "engine": "agy",
        "fallback_engine": "",
        "model": "",
        "effort": "high",
        "mode": "bypass",
        "sandbox": False,
        "permission_mode": "acceptEdits",
        "codex_sandbox": "workspace-write",
        "approve_for_me": True,
    },
    "relay": {
        "enabled": True,
        "max_hops": 5,
        "idle_timeout_min": 15,
        "max_timeout_min": 60,
        "session_reuse": True,
        "fan_in_barrier": True,
    },
    "roles": build_roles_from_preset("software_dev"),
}


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def deep_merge_settings(saved: dict[str, Any] | None) -> dict[str, Any]:
    merged = json.loads(json.dumps(DEFAULT_PROJECT_SETTINGS))
    if isinstance(saved, dict):
        for k, v in saved.items():
            if k in merged and isinstance(v, dict):
                for sk, sv in v.items():
                    if isinstance(sv, dict) and isinstance(merged[k].get(sk), dict):
                        merged[k][sk].update(sv)
                    else:
                        merged[k][sk] = sv
    return merged


class HubDB:
    def __init__(self, db_path: Path = DB_PATH) -> None:
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False, timeout=30.0)
        self._conn.row_factory = sqlite3.Row
        self._init_schema()

    def _init_schema(self) -> None:
        with self._lock:
            cur = self._conn.cursor()
            cur.execute("PRAGMA journal_mode=WAL;")
            cur.execute("PRAGMA synchronous=NORMAL;")
            cur.execute("PRAGMA foreign_keys=ON;")
            cur.executescript(
                """
                CREATE TABLE IF NOT EXISTS projects (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    repo_path TEXT NOT NULL UNIQUE,
                    worktree_codex TEXT NOT NULL,
                    worktree_antigravity TEXT NOT NULL,
                    project_key TEXT NOT NULL,
                    settings_json TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    archived INTEGER NOT NULL DEFAULT 0
                );

                CREATE TABLE IF NOT EXISTS channels (
                    id TEXT PRIMARY KEY,
                    project_id TEXT NOT NULL,
                    thread_id TEXT NOT NULL,
                    title TEXT NOT NULL,
                    kind TEXT NOT NULL DEFAULT 'group',
                    pinned INTEGER NOT NULL DEFAULT 0,
                    archived INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL,
                    UNIQUE(project_id, thread_id),
                    FOREIGN KEY(project_id) REFERENCES projects(id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS runs (
                    run_id TEXT PRIMARY KEY,
                    project_id TEXT NOT NULL,
                    thread_id TEXT NOT NULL,
                    agent TEXT NOT NULL,
                    status TEXT NOT NULL,
                    trigger_source TEXT NOT NULL DEFAULT 'human',
                    relay_hop INTEGER NOT NULL DEFAULT 0,
                    command_preview TEXT NOT NULL DEFAULT '',
                    prompt_summary TEXT NOT NULL DEFAULT '',
                    output_tail TEXT NOT NULL DEFAULT '',
                    full_log TEXT NOT NULL DEFAULT '',
                    final_reply TEXT NOT NULL DEFAULT '',
                    error TEXT,
                    started_at TEXT NOT NULL,
                    finished_at TEXT,
                    duration_sec INTEGER NOT NULL DEFAULT 0,
                    FOREIGN KEY(project_id) REFERENCES projects(id) ON DELETE CASCADE
                );

                CREATE INDEX IF NOT EXISTS idx_runs_proj_time
                    ON runs(project_id, started_at DESC);

                CREATE INDEX IF NOT EXISTS idx_runs_proj_thread_time
                    ON runs(project_id, thread_id, started_at DESC);

                CREATE TABLE IF NOT EXISTS relay_state (
                    project_id TEXT NOT NULL,
                    thread_id TEXT NOT NULL,
                    hop_count INTEGER NOT NULL DEFAULT 0,
                    last_pause_reason TEXT,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY(project_id, thread_id),
                    FOREIGN KEY(project_id) REFERENCES projects(id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS agent_sessions (
                    project_id TEXT NOT NULL,
                    thread_id TEXT NOT NULL,
                    agent TEXT NOT NULL,
                    session_id TEXT NOT NULL,
                    turn_count INTEGER NOT NULL DEFAULT 1,
                    last_msg_id INTEGER NOT NULL DEFAULT 0,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY(project_id, thread_id, agent),
                    FOREIGN KEY(project_id) REFERENCES projects(id) ON DELETE CASCADE
                );

                CREATE TABLE IF NOT EXISTS app_settings (
                    key TEXT PRIMARY KEY,
                    value_json TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                """
            )
            self._migrate_schema_locked(cur)
            # Mark any leftover running/queued runs from a previous crash as interrupted
            cur.execute(
                """
                UPDATE runs
                SET status = 'failed',
                    error = COALESCE(error, '服务重启，上次后台任务已中断'),
                    finished_at = COALESCE(finished_at, ?)
                WHERE status IN ('running', 'queued')
                """,
                (utc_now(),),
            )
            self._conn.commit()

    def _migrate_schema_locked(self, cur: sqlite3.Cursor) -> None:
        row = cur.execute("PRAGMA user_version;").fetchone()
        ver = int(row[0]) if row else 0
        if ver < 2:
            cur.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_runs_proj_thread_time
                    ON runs(project_id, thread_id, started_at DESC);
                """
            )
            cur.execute(f"PRAGMA user_version = {SCHEMA_VERSION};")

    # ---------- Projects ----------

    def list_projects(self, include_archived: bool = False) -> list[dict[str, Any]]:
        with self._lock:
            sql = "SELECT * FROM projects"
            if not include_archived:
                sql += " WHERE archived = 0"
            sql += " ORDER BY created_at ASC"
            rows = self._conn.execute(sql).fetchall()
            return [self._row_to_project(r) for r in rows]

    def get_project(self, project_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM projects WHERE id = ?", (project_id,)).fetchone()
            return self._row_to_project(row) if row else None

    def get_project_by_path(self, repo_path: str) -> dict[str, Any] | None:
        norm = str(Path(repo_path).resolve())
        with self._lock:
            row = self._conn.execute("SELECT * FROM projects WHERE lower(repo_path) = lower(?)", (norm,)).fetchone()
            return self._row_to_project(row) if row else None

    def create_project(
        self,
        name: str,
        repo_path: str,
        worktree_codex: str,
        worktree_antigravity: str,
        project_key: str | None = None,
        settings: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        norm_repo = str(Path(repo_path).resolve())
        existing = self.get_project_by_path(norm_repo)
        if existing:
            if existing.get("archived"):
                merged_settings = deep_merge_settings(settings) if settings else existing["settings"]
                with self._lock:
                    self._conn.execute(
                        """
                        UPDATE projects
                        SET archived = 0, name = ?, worktree_codex = ?, worktree_antigravity = ?,
                            project_key = ?, settings_json = ?
                        WHERE id = ?
                        """,
                        (
                            name.strip() or existing["name"],
                            str(Path(worktree_codex).resolve()),
                            str(Path(worktree_antigravity).resolve()),
                            project_key or norm_repo,
                            json.dumps(merged_settings, ensure_ascii=False),
                            existing["id"],
                        ),
                    )
                    self._conn.commit()
                return self.get_project(existing["id"])  # type: ignore[return-value]
            return existing

        pid = "proj-" + uuid.uuid4().hex[:8]
        now = utc_now()
        merged_settings = deep_merge_settings(settings)
        pkey = project_key or norm_repo

        with self._lock:
            self._conn.execute(
                """
                INSERT INTO projects (
                    id, name, repo_path, worktree_codex, worktree_antigravity,
                    project_key, settings_json, created_at, archived
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0)
                """,
                (
                    pid,
                    name.strip(),
                    norm_repo,
                    str(Path(worktree_codex).resolve()),
                    str(Path(worktree_antigravity).resolve()),
                    pkey,
                    json.dumps(merged_settings, ensure_ascii=False),
                    now,
                ),
            )
            # Create default group channel
            self._conn.execute(
                """
                INSERT OR IGNORE INTO channels (id, project_id, thread_id, title, kind, pinned, archived, created_at)
                VALUES (?, ?, 'room-main', '主群聊', 'group', 1, 0, ?)
                """,
                ("ch-" + uuid.uuid4().hex[:8], pid, now),
            )
            self._conn.commit()
        return self.get_project(pid)  # type: ignore[return-value]

    def update_project_settings(self, project_id: str, patch: dict[str, Any]) -> dict[str, Any] | None:
        with self._lock:
            proj = self.get_project(project_id)
            if not proj:
                return None
            current = deep_merge_settings(proj["settings"])
            for k, v in patch.items():
                if k in current and isinstance(v, dict):
                    for sk, sv in v.items():
                        if isinstance(sv, dict) and isinstance(current[k].get(sk), dict):
                            current[k][sk].update(sv)
                        else:
                            current[k][sk] = sv
            self._conn.execute(
                "UPDATE projects SET settings_json = ? WHERE id = ?",
                (json.dumps(current, ensure_ascii=False), project_id),
            )
            self._conn.commit()
            return current

    def archive_project(self, project_id: str) -> bool:
        with self._lock:
            cur = self._conn.execute("UPDATE projects SET archived = 1 WHERE id = ?", (project_id,))
            self._conn.commit()
            return cur.rowcount > 0

    def _row_to_project(self, row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        try:
            saved = json.loads(d.pop("settings_json", "{}"))
        except Exception:
            saved = {}
        d["settings"] = deep_merge_settings(saved)
        return d

    # ---------- Channels ----------

    def list_channels(self, project_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT * FROM channels
                WHERE project_id = ? AND archived = 0
                ORDER BY pinned DESC, kind ASC, created_at ASC
                """,
                (project_id,),
            ).fetchall()
            return [dict(r) for r in rows]

    def ensure_channel(
        self,
        project_id: str,
        thread_id: str,
        title: str | None = None,
        kind: str = "group",
        pinned: bool = False,
    ) -> dict[str, Any]:
        tid = thread_id.strip() or "room-main"
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM channels WHERE project_id = ? AND thread_id = ?",
                (project_id, tid),
            ).fetchone()
            if row:
                if row["archived"]:
                    self._conn.execute("UPDATE channels SET archived = 0 WHERE id = ?", (row["id"],))
                    self._conn.commit()
                return dict(row)
            cid = "ch-" + uuid.uuid4().hex[:8]
            self._conn.execute(
                """
                INSERT INTO channels (id, project_id, thread_id, title, kind, pinned, archived, created_at)
                VALUES (?, ?, ?, ?, ?, ?, 0, ?)
                """,
                (cid, project_id, tid, (title or tid).strip(), kind, 1 if pinned else 0, utc_now()),
            )
            self._conn.commit()
            new_row = self._conn.execute("SELECT * FROM channels WHERE id = ?", (cid,)).fetchone()
            return dict(new_row)

    def rename_channel(self, project_id: str, thread_id: str, title: str) -> bool:
        with self._lock:
            cur = self._conn.execute(
                "UPDATE channels SET title = ? WHERE project_id = ? AND thread_id = ?",
                (title.strip(), project_id, thread_id),
            )
            self._conn.commit()
            return cur.rowcount > 0

    def archive_channel(self, project_id: str, thread_id: str) -> bool:
        if thread_id == "room-main":
            return False
        with self._lock:
            cur = self._conn.execute(
                "UPDATE channels SET archived = 1 WHERE project_id = ? AND thread_id = ?",
                (project_id, thread_id),
            )
            self._conn.commit()
            return cur.rowcount > 0

    # ---------- Relay state ----------

    def get_relay_counts(self, project_id: str) -> dict[str, int]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT thread_id, hop_count FROM relay_state WHERE project_id = ?",
                (project_id,),
            ).fetchall()
            return {r["thread_id"]: int(r["hop_count"]) for r in rows}

    def get_relay_hop(self, project_id: str, thread_id: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT hop_count FROM relay_state WHERE project_id = ? AND thread_id = ?",
                (project_id, thread_id),
            ).fetchone()
            return int(row["hop_count"]) if row else 0

    def set_relay_hop(
        self,
        project_id: str,
        thread_id: str,
        hop_count: int,
        pause_reason: str | None = None,
    ) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO relay_state (project_id, thread_id, hop_count, last_pause_reason, updated_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(project_id, thread_id) DO UPDATE SET
                    hop_count = excluded.hop_count,
                    last_pause_reason = excluded.last_pause_reason,
                    updated_at = excluded.updated_at
                """,
                (project_id, thread_id, hop_count, pause_reason, utc_now()),
            )
            self._conn.commit()

    def try_increment_relay_hop(
        self,
        project_id: str,
        thread_id: str,
        max_hops: int,
    ) -> tuple[bool, int]:
        """Atomically check and increment relay hop counter to prevent concurrent guardrail bypass."""
        cap = max(1, int(max_hops or 1))
        now = utc_now()
        with self._lock:
            row = self._conn.execute(
                "SELECT hop_count FROM relay_state WHERE project_id = ? AND thread_id = ?",
                (project_id, thread_id),
            ).fetchone()
            used = int(row["hop_count"]) if row else 0
            if used >= cap:
                self._conn.execute(
                    """
                    INSERT INTO relay_state (project_id, thread_id, hop_count, last_pause_reason, updated_at)
                    VALUES (?, ?, ?, ?, ?)
                    ON CONFLICT(project_id, thread_id) DO UPDATE SET
                        hop_count = excluded.hop_count,
                        last_pause_reason = excluded.last_pause_reason,
                        updated_at = excluded.updated_at
                    """,
                    (project_id, thread_id, used, f"已达自动接力上限 ({used}/{cap})", now),
                )
                self._conn.commit()
                return False, used
            new_hop = used + 1
            self._conn.execute(
                """
                INSERT INTO relay_state (project_id, thread_id, hop_count, last_pause_reason, updated_at)
                VALUES (?, ?, ?, NULL, ?)
                ON CONFLICT(project_id, thread_id) DO UPDATE SET
                    hop_count = excluded.hop_count,
                    last_pause_reason = NULL,
                    updated_at = excluded.updated_at
                """,
                (project_id, thread_id, new_hop, now),
            )
            self._conn.commit()
            return True, new_hop

    # ---------- Runs ----------

    def insert_run(self, run: dict[str, Any]) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO runs (
                    run_id, project_id, thread_id, agent, status, trigger_source,
                    relay_hop, command_preview, prompt_summary, output_tail,
                    full_log, final_reply, error, started_at, finished_at, duration_sec
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run["run_id"],
                    run["project_id"],
                    run["thread_id"],
                    run["agent"],
                    run["status"],
                    run.get("trigger_source", "human"),
                    int(run.get("relay_hop", 0)),
                    run.get("command_preview", ""),
                    run.get("prompt_summary", ""),
                    run.get("output_tail", ""),
                    run.get("full_log", ""),
                    run.get("final_reply", ""),
                    run.get("error"),
                    run["started_at"],
                    run.get("finished_at"),
                    int(run.get("duration_sec", 0)),
                ),
            )
            # Prune old finished runs beyond retention cap to prevent unbounded DB bloat
            self._conn.execute(
                """
                DELETE FROM runs
                WHERE project_id = ?
                  AND status NOT IN ('running', 'queued')
                  AND run_id NOT IN (
                      SELECT run_id FROM runs
                      WHERE project_id = ?
                      ORDER BY started_at DESC
                      LIMIT ?
                  )
                """,
                (run["project_id"], run["project_id"], MAX_RUNS_PER_PROJECT),
            )
            self._conn.commit()

    def update_run(self, run_id: str, **fields: Any) -> None:
        if not fields:
            return
        allowed = {
            "status",
            "command_preview",
            "prompt_summary",
            "output_tail",
            "full_log",
            "final_reply",
            "error",
            "finished_at",
            "duration_sec",
            "relay_hop",
        }
        cols = [k for k in fields if k in allowed]
        if not cols:
            return
        set_clause = ", ".join(f"{c} = ?" for c in cols)
        vals = [fields[c] for c in cols] + [run_id]
        with self._lock:
            self._conn.execute(f"UPDATE runs SET {set_clause} WHERE run_id = ?", vals)
            self._conn.commit()

    def list_recent_runs(
        self,
        project_id: str,
        limit: int = 30,
        thread_id: str | None = None,
    ) -> list[dict[str, Any]]:
        with self._lock:
            if thread_id:
                rows = self._conn.execute(
                    """
                    SELECT run_id, project_id, thread_id, agent, status, trigger_source,
                           relay_hop, command_preview, prompt_summary, output_tail,
                           error, started_at, finished_at, duration_sec
                    FROM runs
                    WHERE project_id = ? AND thread_id = ?
                    ORDER BY started_at DESC
                    LIMIT ?
                    """,
                    (project_id, thread_id, limit),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    """
                    SELECT run_id, project_id, thread_id, agent, status, trigger_source,
                           relay_hop, command_preview, prompt_summary, output_tail,
                           error, started_at, finished_at, duration_sec
                    FROM runs
                    WHERE project_id = ?
                    ORDER BY started_at DESC
                    LIMIT ?
                    """,
                    (project_id, limit),
                ).fetchall()
            return [dict(r) for r in rows]

    def get_run_detail(self, run_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM runs WHERE run_id = ?", (run_id,)).fetchone()
            return dict(row) if row else None

    # ---------- Agent Sessions (v3.2 Session Reuse) ----------

    def get_session(self, project_id: str, thread_id: str, agent: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM agent_sessions WHERE project_id = ? AND thread_id = ? AND agent = ?",
                (project_id, thread_id, agent),
            ).fetchone()
            return dict(row) if row else None

    def list_thread_sessions(self, project_id: str, thread_id: str) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM agent_sessions WHERE project_id = ? AND thread_id = ?",
                (project_id, thread_id),
            ).fetchall()
            return [dict(r) for r in rows]

    def upsert_session(
        self,
        project_id: str,
        thread_id: str,
        agent: str,
        session_id: str,
        last_msg_id: int = 0,
    ) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO agent_sessions (project_id, thread_id, agent, session_id, turn_count, last_msg_id, updated_at)
                VALUES (?, ?, ?, ?, 1, ?, ?)
                ON CONFLICT(project_id, thread_id, agent) DO UPDATE SET
                    session_id = excluded.session_id,
                    turn_count = CASE
                        WHEN agent_sessions.session_id = excluded.session_id THEN agent_sessions.turn_count + 1
                        ELSE 1
                    END,
                    last_msg_id = CASE WHEN excluded.last_msg_id > 0 THEN excluded.last_msg_id ELSE agent_sessions.last_msg_id END,
                    updated_at = excluded.updated_at
                """,
                (project_id, thread_id, agent, session_id, int(last_msg_id or 0), utc_now()),
            )
            self._conn.commit()

    def clear_session(self, project_id: str, thread_id: str, agent: str | None = None) -> int:
        with self._lock:
            if agent:
                cur = self._conn.execute(
                    "DELETE FROM agent_sessions WHERE project_id = ? AND thread_id = ? AND agent = ?",
                    (project_id, thread_id, agent),
                )
            else:
                cur = self._conn.execute(
                    "DELETE FROM agent_sessions WHERE project_id = ? AND thread_id = ?",
                    (project_id, thread_id),
                )
            self._conn.commit()
            return cur.rowcount

    def clear_project_sessions(self, project_id: str, agent: str | None = None) -> int:
        with self._lock:
            if agent:
                cur = self._conn.execute(
                    "DELETE FROM agent_sessions WHERE project_id = ? AND agent = ?",
                    (project_id, agent),
                )
            else:
                cur = self._conn.execute(
                    "DELETE FROM agent_sessions WHERE project_id = ?",
                    (project_id,),
                )
            self._conn.commit()
            return cur.rowcount

    # ---------- Global App Settings (e.g., Feishu remote config stored locally) ----------

    def get_app_setting(self, key: str, default: Any = None) -> Any:
        with self._lock:
            row = self._conn.execute("SELECT value_json FROM app_settings WHERE key = ?", (key,)).fetchone()
            if not row:
                return default
            try:
                return json.loads(row["value_json"])
            except Exception:
                return default

    def set_app_setting(self, key: str, value: Any) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO app_settings (key, value_json, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET
                    value_json = excluded.value_json,
                    updated_at = excluded.updated_at
                """,
                (key, json.dumps(value, ensure_ascii=False), utc_now()),
            )
            self._conn.commit()

    def checkpoint(self) -> None:
        """Flush WAL frames cleanly during graceful shutdown."""
        with self._lock:
            try:
                self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
            except Exception:
                pass

    def update_app_setting(
        self,
        key: str,
        updater: Callable[[dict[str, Any]], dict[str, Any]],
    ) -> dict[str, Any]:
        """Atomically read-modify-write a dict setting inside the DB lock."""
        with self._lock:
            row = self._conn.execute("SELECT value_json FROM app_settings WHERE key = ?", (key,)).fetchone()
            current: dict[str, Any] = {}
            if row:
                try:
                    loaded = json.loads(row["value_json"])
                    if isinstance(loaded, dict):
                        current = loaded
                except Exception:
                    current = {}
            updated = updater(dict(current))
            self._conn.execute(
                """
                INSERT INTO app_settings (key, value_json, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET
                    value_json = excluded.value_json,
                    updated_at = excluded.updated_at
                """,
                (key, json.dumps(updated, ensure_ascii=False), utc_now()),
            )
            self._conn.commit()
            return updated
