#!/usr/bin/env python3
"""
Project workspace management, Beads (bd), Git Worktree inspection, and CLI model discovery.
"""

from __future__ import annotations

import base64
import json
import mimetypes
import os
import re
import shutil
import subprocess
import threading
import time
from pathlib import Path
from typing import Any
from urllib.parse import unquote

from mail_client import resolve_token

AGENTS_META: dict[str, dict[str, str]] = {
    "project-owner": {"label": "你 (Owner)", "role": "项目总控", "kind": "human"},
    "workbuddy-pm": {"label": "WorkBuddy / CodeBuddy", "role": "需求 / 文档 / 数据 / 汇报", "kind": "cli"},
    "codex-dev": {"label": "Codex", "role": "独立分支编码与单测", "kind": "cli"},
    "antigravity-arch": {"label": "Antigravity", "role": "架构设计 / 联调 / Code Review", "kind": "cli"},
}

ENGINE_META: dict[str, dict[str, str]] = {
    "codebuddy": {"id": "codebuddy", "label": "CodeBuddy CLI", "bin": "codebuddy"},
    "codex": {"id": "codex", "label": "Codex CLI", "bin": "codex"},
    "agy": {"id": "agy", "label": "Antigravity CLI (agy)", "bin": "agy"},
}

_MODEL_CACHE_LOCK = threading.Lock()
_MODEL_CACHE_TTL_SEC = 300.0
_MODEL_CACHES: dict[str, tuple[float, list[dict[str, str]]]] = {}

_CACHE_LOCK = threading.Lock()
_BEADS_CACHE: dict[str, tuple[float, list[dict[str, Any]], str | None]] = {}
_WT_CACHE: dict[str, tuple[float, list[dict[str, Any]]]] = {}


def build_env(repo_path: str | None = None) -> dict[str, str]:
    env = os.environ.copy()
    tok = resolve_token(repo_path)
    if tok:
        env["AGENT_MAIL_BEARER_TOKEN"] = tok
    local_app = env.get("LOCALAPPDATA", "")
    roaming_app = env.get("APPDATA", "")
    extra_paths = [
        str(Path(local_app) / "Programs" / "bd"),
        str(Path(local_app) / "Programs" / "mcp-agent-mail"),
        str(Path(local_app) / "agy" / "bin"),
        str(Path(roaming_app) / "npm"),
    ]
    current_path = env.get("PATH", "")
    for p in extra_paths:
        if p and Path(p).exists() and p.lower() not in current_path.lower():
            current_path = p + os.pathsep + current_path
    env["PATH"] = current_path
    return env


def resolve_executable(name: str) -> str | None:
    env = build_env()
    if os.name == "nt":
        for ext in (".exe", ".cmd", ".bat", ".ps1"):
            found = shutil.which(name + ext, path=env.get("PATH"))
            if found:
                return found
    return shutil.which(name, path=env.get("PATH"))


def load_codex_models() -> list[dict[str, str]]:
    items: list[dict[str, str]] = [{"id": "", "label": "默认模型 (~/.codex/config.toml)"}]
    cache_path = Path.home() / ".codex" / "models_cache.json"
    if cache_path.exists():
        try:
            d = json.loads(cache_path.read_text(encoding="utf-8"))
            raw_models = d.get("models", d if isinstance(d, list) else [])
            for m in raw_models:
                if not isinstance(m, dict):
                    continue
                slug = m.get("slug") or m.get("id")
                if not slug:
                    continue
                label = m.get("display_name") or m.get("name") or slug
                items.append({"id": str(slug), "label": f"{label} ({slug})"})
        except Exception:
            pass
    return items


def load_antigravity_models() -> list[dict[str, str]]:
    now = time.time()
    with _MODEL_CACHE_LOCK:
        cached = _MODEL_CACHES.get("agy")
        if cached and (now - cached[0]) < _MODEL_CACHE_TTL_SEC:
            return list(cached[1])
    items: list[dict[str, str]] = [{"id": "", "label": "默认模型 (Antigravity CLI Default)"}]
    agy_bin = resolve_executable("agy")
    if agy_bin:
        rc, out, _ = run_cmd_capture([agy_bin, "models"], Path.home(), timeout=15)
        if rc == 0 and out:
            for raw_line in out.splitlines():
                line = raw_line.strip()
                if not line or "\t" not in line:
                    continue
                mid, label = line.split("\t", 1)
                mid, label = mid.strip(), label.strip()
                if mid and not mid.startswith("Fetching"):
                    items.append({"id": mid, "label": label or mid})
    if len(items) > 1:
        with _MODEL_CACHE_LOCK:
            _MODEL_CACHES["agy"] = (time.time(), items)
    return list(items)


def load_codebuddy_models() -> list[dict[str, str]]:
    now = time.time()
    with _MODEL_CACHE_LOCK:
        cached = _MODEL_CACHES.get("codebuddy")
        if cached and (now - cached[0]) < _MODEL_CACHE_TTL_SEC:
            return list(cached[1])

    items: list[dict[str, str]] = [{"id": "", "label": "默认模型 (CodeBuddy Default)"}]
    seen: set[str] = {""}

    # 1) Dynamically parse supported models from `codebuddy --help`
    cb_bin = resolve_executable("codebuddy")
    if cb_bin:
        cmd = ["powershell.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", cb_bin, "--help"] if cb_bin.lower().endswith(".ps1") else [cb_bin, "--help"]
        _, out, err = run_cmd_capture(cmd, Path.home(), timeout=15)
        help_txt = (out or "") + "\n" + (err or "")
        m = re.search(r"Currently supported:\s*\(([^)]+)\)", help_txt, flags=re.I | re.S)
        if m:
            for raw_id in m.group(1).split(","):
                mid = re.sub(r"\s+", "", raw_id).strip()
                if mid and mid not in seen:
                    seen.add(mid)
                    items.append({"id": mid, "label": mid})

    # 2) Also merge any custom models defined in ~/.codebuddy/models.json or ~/.workbuddy/models.json
    for cfg_file in (Path.home() / ".codebuddy" / "models.json", Path.home() / ".workbuddy" / "models.json"):
        if not cfg_file.exists():
            continue
        try:
            data = json.loads(cfg_file.read_text(encoding="utf-8"))
            raw = data.get("models", data) if isinstance(data, dict) else data
            if isinstance(raw, list):
                for entry in raw:
                    if isinstance(entry, dict):
                        mid = str(entry.get("id") or entry.get("model") or "").strip()
                        lbl = str(entry.get("name") or entry.get("displayName") or mid).strip()
                    elif isinstance(entry, str):
                        mid = lbl = entry.strip()
                    else:
                        continue
                    if mid and mid not in seen:
                        seen.add(mid)
                        items.append({"id": mid, "label": lbl})
        except Exception:
            pass

    if len(items) > 1:
        with _MODEL_CACHE_LOCK:
            _MODEL_CACHES["codebuddy"] = (time.time(), items)
    return list(items)


def run_cmd_capture(
    args: list[str],
    cwd: Path,
    timeout: int = 20,
    repo_path: str | None = None,
) -> tuple[int, str, str]:
    try:
        proc = subprocess.run(
            args,
            cwd=str(cwd),
            env=build_env(repo_path),
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
            check=False,
            creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
        )
        return proc.returncode, proc.stdout, proc.stderr
    except Exception as e:
        return -1, "", str(e)


def invalidate_project_caches(project_id: str) -> None:
    with _CACHE_LOCK:
        _BEADS_CACHE.pop(project_id, None)
        _WT_CACHE.pop(project_id, None)


def get_beads_issues(
    project: dict[str, Any],
    max_age_sec: float = 8.0,
    force: bool = False,
) -> tuple[list[dict[str, Any]], str | None]:
    pid = project["id"]
    now = time.time()
    if not force:
        with _CACHE_LOCK:
            cached = _BEADS_CACHE.get(pid)
            if cached and (now - cached[0]) < max_age_sec:
                return cached[1], cached[2]

    repo = Path(project["repo_path"])
    if not (repo / ".beads").exists():
        res: tuple[list[dict[str, Any]], str | None] = ([], "项目尚未初始化 Beads (.beads)")
        with _CACHE_LOCK:
            _BEADS_CACHE[pid] = (time.time(), res[0], res[1])
        return res

    bd_exe = resolve_executable("bd")
    if not bd_exe:
        return [], "bd CLI 未安装"
    rc, out, err = run_cmd_capture([bd_exe, "list", "--all", "--json"], repo, timeout=15, repo_path=str(repo))
    if rc != 0:
        err_msg = (err or out).strip()
        with _CACHE_LOCK:
            _BEADS_CACHE[pid] = (time.time(), [], err_msg)
        return [], err_msg
    try:
        data = json.loads(out)
        issues = data if isinstance(data, list) else []
        with _CACHE_LOCK:
            _BEADS_CACHE[pid] = (time.time(), issues, None)
        return issues, None
    except Exception as e:
        err_msg = f"解析 bd JSON 失败: {e}"
        with _CACHE_LOCK:
            _BEADS_CACHE[pid] = (time.time(), [], err_msg)
        return [], err_msg


def get_beads_ready(project: dict[str, Any]) -> list[dict[str, Any]]:
    repo = Path(project["repo_path"])
    bd_exe = resolve_executable("bd")
    if not bd_exe or not (repo / ".beads").exists():
        return []
    rc, out, _ = run_cmd_capture([bd_exe, "ready", "--json"], repo, timeout=12, repo_path=str(repo))
    if rc != 0:
        return []
    try:
        data = json.loads(out)
        return data if isinstance(data, list) else []
    except Exception:
        return []


def _inspect_single_worktree(name: str, path: Path) -> dict[str, Any]:
    if not path.exists():
        return {"name": name, "path": str(path), "exists": False, "dirty_count": 0, "dirty_files": [], "recent_commits": []}
    if not (path / ".git").exists():
        return {"name": name, "path": str(path), "exists": True, "branch": "(非 Git 目录)", "dirty_count": 0, "dirty_files": [], "recent_commits": []}
    _, branch_out, _ = run_cmd_capture(["git", "rev-parse", "--abbrev-ref", "HEAD"], path, timeout=8)
    _, status_out, _ = run_cmd_capture(["git", "status", "--short"], path, timeout=8)
    _, log_out, _ = run_cmd_capture(["git", "log", "-n", "4", "--oneline"], path, timeout=8)
    dirty_files = [ln for ln in status_out.splitlines() if ln.strip()]
    commits = [ln for ln in log_out.splitlines() if ln.strip()]
    return {
        "name": name,
        "path": str(path),
        "exists": True,
        "branch": branch_out.strip(),
        "dirty_count": len(dirty_files),
        "dirty_files": dirty_files[:40],
        "recent_commits": commits,
    }


def _unique_worktree_roots(project: dict[str, Any]) -> dict[str, Path]:
    """Return deduplicated worktree roots (lightweight/shared projects share 1 folder -> only 'main')."""
    raw = (
        ("main", Path(project["repo_path"])),
        ("codex", Path(project["worktree_codex"])),
        ("antigravity", Path(project["worktree_antigravity"])),
    )
    roots: dict[str, Path] = {}
    seen_resolved: set[str] = set()
    for name, p in raw:
        try:
            key = str(p.resolve()).lower() if os.name == "nt" else str(p.resolve())
        except Exception:
            key = str(p).lower() if os.name == "nt" else str(p)
        if key in seen_resolved:
            continue
        seen_resolved.add(key)
        roots[name] = p
    return roots


def get_project_worktrees(
    project: dict[str, Any],
    max_age_sec: float = 10.0,
    force: bool = False,
) -> list[dict[str, Any]]:
    pid = project["id"]
    now = time.time()
    if not force:
        with _CACHE_LOCK:
            cached = _WT_CACHE.get(pid)
            if cached and (now - cached[0]) < max_age_sec:
                return cached[1]

    wts = [_inspect_single_worktree(name, path) for name, path in _unique_worktree_roots(project).items()]
    with _CACHE_LOCK:
        _WT_CACHE[pid] = (time.time(), wts)
    return wts


def get_worktree_diff(project: dict[str, Any], wt_name: str) -> dict[str, Any]:
    mapping = {
        "main": Path(project["repo_path"]),
        "codex": Path(project["worktree_codex"]),
        "antigravity": Path(project["worktree_antigravity"]),
    }
    path = mapping.get(wt_name)
    if not path or not path.exists():
        return {"error": f"Worktree 不存在: {wt_name}"}
    _, status_out, _ = run_cmd_capture(["git", "status", "--short"], path, timeout=10)
    _, diff_unstaged, _ = run_cmd_capture(["git", "diff"], path, timeout=10)
    _, diff_staged, _ = run_cmd_capture(["git", "diff", "--cached"], path, timeout=10)
    combined = ""
    if diff_staged.strip():
        combined += "=== STAGED CHANGES ===\n" + diff_staged + "\n"
    if diff_unstaged.strip():
        combined += "=== UNSTAGED CHANGES ===\n" + diff_unstaged + "\n"
    if not combined.strip():
        combined = "(当前工作区无已追踪文件的 Diff 改动)"
    return {
        "name": wt_name,
        "path": str(path),
        "status": status_out,
        "diff": combined[:60000],
    }


BLOCKED_FILENAMES = {
    ".agent-mail.token",
    ".env",
    ".env.local",
    ".beads-credential-key",
    ".npmrc",
    ".pypirc",
    ".netrc",
    "id_rsa",
    "id_ed25519",
    "credentials.json",
    "secrets.json",
    "hub.db",
    "hub.db-wal",
    "hub.db-shm",
}
BLOCKED_EXTS = {".pem", ".key", ".p12", ".pfx", ".jks", ".keystore", ".db", ".sqlite", ".sqlite3", ".kdbx"}
BLOCKED_DIR_PARTS = {".git", "embeddeddolt", ".dolt", "__pycache__", "node_modules", ".venv"}
IMAGE_EXTS = {".png", ".jpg", ".jpeg", ".webp", ".gif", ".svg"}
MAX_TEXT_BYTES = 1024 * 1024  # 1 MB
MAX_IMAGE_BYTES = 4 * 1024 * 1024  # 4 MB


def _is_safe_file(root: Path, target: Path) -> bool:
    try:
        r_root = root.resolve()
        r_target = target.resolve()
        if not r_target.is_relative_to(r_root):
            return False
        if not r_target.is_file():
            return False
        lname = r_target.name.lower()
        if lname in BLOCKED_FILENAMES or lname.startswith(".env.") or r_target.suffix.lower() in BLOCKED_EXTS:
            return False
        rel_parts = r_target.relative_to(r_root).parts
        return all(part.lower() not in BLOCKED_DIR_PARTS for part in rel_parts[:-1])
    except Exception:
        return False


def _detect_file_kind(path: Path) -> str:
    ext = path.suffix.lower()
    if ext in (".md", ".markdown"):
        return "markdown"
    if ext in (".csv", ".tsv"):
        return "csv"
    if ext == ".json":
        return "json"
    if ext in IMAGE_EXTS:
        return "image"
    return "code"


def _find_exact_filename(root: Path, base: Path, filename: str) -> Path | None:
    """Walk base directory safely (pruning blocked dirs) to match exact filename without glob wildcards."""
    target_lower = filename.lower() if os.name == "nt" else filename
    for dirpath, dirnames, filenames in os.walk(base):
        dirnames[:] = [d for d in dirnames if d.lower() not in BLOCKED_DIR_PARTS]
        for fname in filenames:
            cmp_name = fname.lower() if os.name == "nt" else fname
            if cmp_name == target_lower:
                cand = Path(dirpath) / fname
                if _is_safe_file(root, cand):
                    return cand
    return None


def read_project_file(project: dict[str, Any], raw_path: str, preferred_wt: str = "auto") -> dict[str, Any]:
    """Safely read a file from any of the project's 3 worktrees with auto-location."""
    cleaned = unquote((raw_path or "").strip()).strip("`'\"")
    # Strip line anchors like #L10-L20 or trailing :42 (preserving Windows drive letters)
    cleaned = re.sub(r"#L\d+(?:-L\d+)?$", "", cleaned, flags=re.I).strip()
    cleaned = re.sub(r":\d+(?:-\d+)?$", "", cleaned).strip()
    if not cleaned:
        return {"ok": False, "error": "文件路径为空"}

    # Handle explicit worktree prefix like "antigravity:handoffs/W05-review-1.md"
    wt_hint = preferred_wt if preferred_wt in ("main", "codex", "antigravity") else "auto"
    for prefix in ("main:", "codex:", "antigravity:"):
        if cleaned.lower().startswith(prefix):
            wt_hint = prefix[:-1]
            cleaned = cleaned[len(prefix) :].strip()
            break

    # Handle file:/// URLs
    if cleaned.lower().startswith("file:///"):
        cleaned = cleaned[8:]
    elif cleaned.lower().startswith("file://"):
        cleaned = cleaned[7:]
    if len(cleaned) >= 3 and cleaned[0] == "/" and cleaned[2] == ":":
        cleaned = cleaned[1:]

    wt_roots = _unique_worktree_roots(project)

    matches: dict[str, tuple[Path, str, float]] = {}  # wt_name -> (abs_path, rel_path, mtime)
    cand_p = Path(cleaned)

    # Case 1: Absolute path inside one of the 3 worktrees
    if cand_p.is_absolute():
        for wt_name, root in wt_roots.items():
            if root.exists() and _is_safe_file(root, cand_p):
                rel = cand_p.resolve().relative_to(root.resolve()).as_posix()
                matches[wt_name] = (cand_p.resolve(), rel, cand_p.stat().st_mtime)
                # Also look for same relative path in sibling worktrees
                for sib_name, sib_root in wt_roots.items():
                    if sib_name == wt_name or not sib_root.exists():
                        continue
                    sib_cand = sib_root / rel
                    if _is_safe_file(sib_root, sib_cand):
                        matches[sib_name] = (sib_cand.resolve(), rel, sib_cand.stat().st_mtime)
                break
    else:
        rel_norm = cleaned.replace("\\", "/").lstrip("./")
        # Case 2: Exact relative path in any worktree
        for wt_name, root in wt_roots.items():
            if not root.exists():
                continue
            target = root / rel_norm
            if _is_safe_file(root, target):
                rel = target.resolve().relative_to(root.resolve()).as_posix()
                matches[wt_name] = (target.resolve(), rel, target.stat().st_mtime)

        # Case 3: Bare filename fallback (e.g. "final.md" -> search reports/, docs/, handoffs/, data/)
        if not matches and "/" not in rel_norm:
            search_dirs = ("reports", "docs", "handoffs", "data", ".")
            for wt_name, root in wt_roots.items():
                if not root.exists():
                    continue
                for sd in search_dirs:
                    base = root / sd if sd != "." else root
                    if not base.exists():
                        continue
                    direct = base / rel_norm
                    if _is_safe_file(root, direct):
                        rel = direct.resolve().relative_to(root.resolve()).as_posix()
                        matches[wt_name] = (direct.resolve(), rel, direct.stat().st_mtime)
                        break
                    # Shallow recursive search inside docs/reports/handoffs (exact match, no glob wildcards)
                    if sd in ("reports", "docs", "handoffs"):
                        found_rec = _find_exact_filename(root, base, rel_norm)
                        if found_rec:
                            rel = found_rec.resolve().relative_to(root.resolve()).as_posix()
                            matches[wt_name] = (found_rec.resolve(), rel, found_rec.stat().st_mtime)
                            break
                if wt_name in matches:
                    continue

    if not matches:
        return {"ok": False, "error": f"未在项目三端 Worktree 中找到可读取文件：{cleaned}"}

    if wt_hint in matches:
        chosen_wt = wt_hint
    else:
        # Prefer the most recently modified copy across the 3 worktrees
        chosen_wt = max(matches.keys(), key=lambda k: matches[k][2])

    abs_file, rel_file, mtime = matches[chosen_wt]
    size = abs_file.stat().st_size
    kind = _detect_file_kind(abs_file)

    if kind == "image":
        if size > MAX_IMAGE_BYTES:
            return {"ok": False, "error": f"图片超过 4 MB 预览限制 ({size} bytes)"}
        mime, _ = mimetypes.guess_type(str(abs_file))
        b64 = base64.b64encode(abs_file.read_bytes()).decode("ascii")
        return {
            "ok": True,
            "kind": "image",
            "worktree": chosen_wt,
            "available_worktrees": list(matches.keys()),
            "rel_path": rel_file,
            "abs_path": str(abs_file),
            "size": size,
            "mtime": mtime,
            "data_uri": f"data:{mime or 'image/png'};base64,{b64}",
            "content": "",
            "truncated": False,
        }

    truncated = size > MAX_TEXT_BYTES
    with abs_file.open("rb") as f:
        raw_bytes = f.read(MAX_TEXT_BYTES)
    text = raw_bytes.decode("utf-8", errors="replace")

    return {
        "ok": True,
        "kind": kind,
        "ext": abs_file.suffix.lower(),
        "worktree": chosen_wt,
        "available_worktrees": list(matches.keys()),
        "rel_path": rel_file,
        "abs_path": str(abs_file),
        "size": size,
        "mtime": mtime,
        "content": text,
        "truncated": truncated,
    }


def list_project_docs(project: dict[str, Any], limit: int = 160) -> list[dict[str, Any]]:
    """List viewable docs/reports/handoffs/data files across all 3 worktrees."""
    wt_roots = _unique_worktree_roots(project)
    scan_dirs = ("reports", "docs", "handoffs", "data")
    root_docs = ("AGENTS.md", "README.md")
    items: list[dict[str, Any]] = []
    seen_keys: set[tuple[str, str]] = set()

    for wt_name, root in wt_roots.items():
        if not root.exists():
            continue
        # Root markdown docs (only from main to avoid 3x duplicates)
        if wt_name == "main":
            for fname in root_docs:
                fp = root / fname
                if _is_safe_file(root, fp):
                    st = fp.stat()
                    items.append({
                        "worktree": wt_name,
                        "rel_path": fname,
                        "name": fname,
                        "folder": "(root)",
                        "kind": _detect_file_kind(fp),
                        "size": st.st_size,
                        "mtime": st.st_mtime,
                    })
                    seen_keys.add((wt_name, fname))

        for sd in scan_dirs:
            base = root / sd
            if not base.exists() or not base.is_dir():
                continue
            for fp in base.rglob("*"):
                if not fp.is_file() or fp.name == ".gitkeep":
                    continue
                if not _is_safe_file(root, fp):
                    continue
                rel = fp.resolve().relative_to(root.resolve()).as_posix()
                if (wt_name, rel) in seen_keys:
                    continue
                seen_keys.add((wt_name, rel))
                st = fp.stat()
                items.append({
                    "worktree": wt_name,
                    "rel_path": rel,
                    "name": fp.name,
                    "folder": sd,
                    "kind": _detect_file_kind(fp),
                    "size": st.st_size,
                    "mtime": st.st_mtime,
                })

    # Prioritize reports/ at top, then newest modified first
    items.sort(key=lambda x: (0 if x["folder"] == "reports" else (1 if x["folder"] == "handoffs" else 2), -x["mtime"]))
    return items[:limit]


def detect_worktree_paths(repo_path: str) -> tuple[str, str]:
    repo = Path(repo_path).resolve()
    wt_codex = repo.parent / f"{repo.name}-codex"
    wt_agy = repo.parent / f"{repo.name}-antigravity"
    # Also inspect `git worktree list --porcelain` in case custom sibling names are used
    if (repo / ".git").exists():
        rc, out, _ = run_cmd_capture(["git", "worktree", "list", "--porcelain"], repo, timeout=8)
        if rc == 0:
            cur_path: str | None = None
            for line in out.splitlines():
                if line.startswith("worktree "):
                    cur_path = line[len("worktree ") :].strip()
                elif line.startswith("branch ") and cur_path:
                    branch = line[len("branch ") :].strip()
                    if branch.endswith("/agent/codex"):
                        wt_codex = Path(cur_path)
                    elif branch.endswith("/agent/antigravity"):
                        wt_agy = Path(cur_path)
    return str(wt_codex), str(wt_agy)


AGENTS_MD_TEMPLATE = """# `{name}` 三端智能体协作宪法（AGENTS.md）

> **最高优先级声明**：本文件为 `WorkBuddy(CodeBuddy) + Codex + Antigravity` 三端协作的最高行为准则。

## 1. 固定身份与物理隔离边界
- **统一 Agent Mail `project_key`**：`{repo_path}`
- **唯一任务真源**：`beads`（`bd` CLI，所有 Worktree 共享主仓库 `.beads/embeddeddolt`）

| 角色端 | Agent 身份 | 专属工作区 | 分支 | 职责边界 |
| :--- | :--- | :--- | :--- | :--- |
| **WorkBuddy / CodeBuddy** | `workbuddy-pm` | `{repo_path}`（仅写 `docs/`、`data/`、`reports/`） | `main`（禁止改业务代码与 push） | 需求拆解、PRD/文档、数据整理与汇报 |
| **Codex** | `codex-dev` | `{wt_codex}` | `agent/codex` | 独立分支编码、单元测试与本地验证 |
| **Antigravity** | `antigravity-arch` | `{wt_agy}` | `agent/antigravity` | 架构设计、`bd` 拆解、联调与 Code Review |

## 2. 标准流转与高效协作协议
1. 开工使用 `bd ready` / `bd show <id>` 领取任务（`bd update <id> --claim`）；如通过 Agent Hub 总控台调度，直接利用预注入快照开工，无需重复双写 `send_message`。
2. **共享资源加锁原则**：各自独立 Worktree 内的私有源码无需申请文件租约；仅在操作**共享外部资源**（如远端 GPU/训练作业）或跨端共享文件时调用 `file_reservation_paths` 加锁并及时释放。
3. **精简交付**：明细报表/校验指纹落盘至 `docs/`、`reports/` 或 `handoffs/`，群聊回复只保留精简结论、分支/Commit、验证结果，并在最后单独一行标注：
   - `NEXT_HANDOFF: @codex-dev`（或 `@workbuddy-pm` / `@antigravity-arch`）触发下一环自动接力；
   - `NEXT_HANDOFF: NONE` 或 `[NEEDS-HUMAN]` 暂停等待人类确认。

## 3. 防死循环与安全红线
- 同一任务开发 ↔ 审查最多往返 **3 轮**，超限标记 `bd update <id> --add-label needs-human` 并升级人类。
- **严禁任何智能体直接 `git push origin main` 或在 `main` 改动业务源码**。
- 严禁提交 `.agent-mail.token`、`.env*` 等凭据。
"""


def bootstrap_new_project(
    name: str,
    parent_dir: str,
    mail_client: Any,
    lightweight: bool = False,
) -> dict[str, Any]:
    """Create a new multi-agent workspace (either full 3-worktree engineering or lightweight folder mode)."""
    clean_name = "".join(c for c in name.strip() if c.isalnum() or c in ("-", "_"))
    if not clean_name:
        raise ValueError("项目名称仅支持字母、数字、连字符或下划线")

    parent = Path(parent_dir).resolve()
    parent.mkdir(parents=True, exist_ok=True)
    repo = parent / clean_name

    if repo.exists() and any(repo.iterdir()):
        raise ValueError(f"目标目录已存在且非空: {repo}（如为已有项目请改用「导入已有项目」）")

    repo.mkdir(parents=True, exist_ok=True)
    for d in ("docs", "data", "reports"):
        (repo / d).mkdir(exist_ok=True)
        (repo / d / ".gitkeep").write_text("", encoding="utf-8")

    if lightweight:
        # Lightweight mode for research / debate / writing / ad-hoc tasks: shared workspace, no forced 3 worktrees or Beads
        (repo / "README.md").write_text(
            f"# {clean_name}\n\n轻量多智能体协作空间（`docs/`、`data/`、`reports/` 共享读写）。\n",
            encoding="utf-8",
        )
        mail_info = None
        if mail_client and mail_client.check_health():
            try:
                mail_info = mail_client.ensure_project_and_agents(str(repo), repo_path=str(repo))
            except Exception as e:
                mail_info = {"warning": str(e)}
        return {
            "name": clean_name,
            "repo_path": str(repo),
            "worktree_codex": str(repo),
            "worktree_antigravity": str(repo),
            "project_key": str(repo),
            "lightweight": True,
            "mail_info": mail_info,
        }

    wt_codex = parent / f"{clean_name}-codex"
    wt_agy = parent / f"{clean_name}-antigravity"
    if wt_codex.exists() or wt_agy.exists():
        shutil.rmtree(repo, ignore_errors=True)
        raise ValueError(f"同级 Worktree 目录已存在: {wt_codex} 或 {wt_agy}，请清理或更换项目名")

    try:
        # 1. git init
        rc, out, err = run_cmd_capture(["git", "init", "-b", "main"], repo)
        if rc != 0:
            raise RuntimeError(f"git init 失败: {err or out}")
        run_cmd_capture(["git", "config", "user.name", f"{clean_name}-owner"], repo)
        run_cmd_capture(["git", "config", "user.email", f"owner@{clean_name}.local"], repo)

        # 2. bd init (if bd installed) and prune unused tool boilerplate (.claude, .cursor, CLAUDE.md)
        bd_exe = resolve_executable("bd")
        if bd_exe:
            run_cmd_capture([bd_exe, "init", "--non-interactive"], repo, timeout=30)
            for unused_dir in (".claude", ".cursor"):
                ud = repo / unused_dir
                if ud.exists():
                    shutil.rmtree(ud, ignore_errors=True)
            claude_md = repo / "CLAUDE.md"
            if claude_md.exists():
                claude_md.unlink()

        # 3. .gitignore, .codex/config.toml, AGENTS.md
        gi = repo / ".gitignore"
        existing_gi = gi.read_text(encoding="utf-8") if gi.exists() else ""
        extra_gi = "\n# Local secrets\n.agent-mail.token\n.env\n.env.local\n"
        if ".agent-mail.token" not in existing_gi:
            gi.write_text(existing_gi.rstrip() + "\n" + extra_gi, encoding="utf-8")

        codex_dir = repo / ".codex"
        codex_dir.mkdir(exist_ok=True)
        (codex_dir / "config.toml").write_text(
            '[features]\nhooks = true\n\n[mcp_servers.mcp_agent_mail]\nurl = "http://127.0.0.1:8765/mcp/"\nbearer_token_env_var = "AGENT_MAIL_BEARER_TOKEN"\ntool_timeout_sec = 120\n',
            encoding="utf-8",
        )

        agents_md = AGENTS_MD_TEMPLATE.format(
            name=clean_name,
            repo_path=str(repo),
            wt_codex=str(wt_codex),
            wt_agy=str(wt_agy),
        )
        (repo / "AGENTS.md").write_text(agents_md, encoding="utf-8")

        # 4. Initial commit + worktrees
        run_cmd_capture(["git", "add", "."], repo)
        rc, out, err = run_cmd_capture(["git", "commit", "-m", f"chore: initialize {clean_name} 3-agent workspace"], repo)
        if rc != 0:
            raise RuntimeError(f"git commit 失败: {err or out}")

        rc, out, err = run_cmd_capture(["git", "worktree", "add", "-b", "agent/codex", str(wt_codex), "main"], repo)
        if rc != 0:
            raise RuntimeError(f"创建 codex worktree 失败: {err or out}")

        rc, out, err = run_cmd_capture(["git", "worktree", "add", "-b", "agent/antigravity", str(wt_agy), "main"], repo)
        if rc != 0:
            raise RuntimeError(f"创建 antigravity worktree 失败: {err or out}")
    except Exception:
        # Roll back partial workspace creation so retries don't leave orphaned directories
        for d_path in (wt_agy, wt_codex, repo):
            if d_path.exists():
                shutil.rmtree(d_path, ignore_errors=True)
        raise

    # 5. Register in Agent Mail
    mail_info = None
    if mail_client and mail_client.check_health():
        try:
            mail_info = mail_client.ensure_project_and_agents(str(repo), repo_path=str(repo))
        except Exception as e:
            mail_info = {"warning": str(e)}

    return {
        "name": clean_name,
        "repo_path": str(repo),
        "worktree_codex": str(wt_codex),
        "worktree_antigravity": str(wt_agy),
        "project_key": str(repo),
        "mail_info": mail_info,
    }
