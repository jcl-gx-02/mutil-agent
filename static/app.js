/* Agent Hub v3.4.2 Frontend Controller */

const HUB_TOKEN = ((document.querySelector('meta[name="hub-token"]') || {}).content || "").trim();

let meta = null;
let currentProjectId = null;
let currentThread = "room-main";
let state = null;
let beadFilter = "all";
let taskThreadsOpen = false;
let lastMsgSignature = "";
let renderSigs = {
  groups: "",
  tasks: "",
  roster: "",
  activeBanner: "",
  worktrees: "",
  runs: "",
  beads: "",
};
let sseSource = null;
let logPollTimer = null;
let viewingRunId = null;
let lastAutoSuggestedMsgId = null;
let projectDocsCache = [];
let currentFileData = null;
let fileShowRaw = false;
let stateReqSeq = 0;
let sseDebounceTimer = null;
const dirtyRoleFields = new Set();

function resetRenderSignatures() {
  lastMsgSignature = "";
  renderSigs = {
    groups: "",
    tasks: "",
    roster: "",
    activeBanner: "",
    worktrees: "",
    runs: "",
    beads: "",
  };
}

function showToast(msg) {
  const el = document.getElementById("toast");
  el.textContent = msg;
  el.classList.add("show");
  setTimeout(() => el.classList.remove("show"), 2600);
}

async function apiGet(url) {
  const r = await fetch(url, { cache: "no-store" });
  let data = {};
  try {
    data = await r.json();
  } catch {
    data = { ok: false, error: `HTTP ${r.status}` };
  }
  if (!r.ok && !data.error) {
    data.error = `请求失败 (HTTP ${r.status})`;
  }
  return data;
}

async function apiPost(url, payload = null) {
  const headers = { "X-Hub-Token": HUB_TOKEN };
  const opts = { method: "POST", headers };
  if (payload !== null) {
    headers["Content-Type"] = "application/json";
    opts.body = JSON.stringify(payload);
  }
  const r = await fetch(url, opts);
  let data = {};
  try {
    data = await r.json();
  } catch {
    data = { ok: false, error: `HTTP ${r.status}` };
  }
  if (!r.ok && !data.error) {
    data.error = `请求失败 (HTTP ${r.status})`;
  }
  return data;
}

function escapeHtml(s) {
  return String(s || "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function formatTime(iso) {
  if (!iso) return "";
  try {
    return new Date(iso).toLocaleTimeString("zh-CN", { hour: "2-digit", minute: "2-digit", second: "2-digit" });
  } catch {
    return iso;
  }
}

function senderMeta(name) {
  const roles = (state && state.project && state.project.settings && state.project.settings.roles) || {};
  const wbR = roles.workbuddy && roles.workbuddy.display_name ? ` · ${roles.workbuddy.display_name}` : "";
  const cxR = roles.codex && roles.codex.display_name ? ` · ${roles.codex.display_name}` : "";
  const agR = roles.antigravity && roles.antigravity.display_name ? ` · ${roles.antigravity.display_name}` : "";
  if (name === "project-owner") return { label: "你 (Owner)", cls: "ow", msgCls: "from-owner" };
  if (name === "workbuddy-pm") return { label: escapeHtml(`WorkBuddy${wbR}`), cls: "wb", msgCls: "from-workbuddy" };
  if (name === "codex-dev") return { label: escapeHtml(`Codex${cxR}`), cls: "cx", msgCls: "from-codex" };
  if (name === "antigravity-arch") return { label: escapeHtml(`Antigravity${agR}`), cls: "ag", msgCls: "from-antigravity" };
  return { label: escapeHtml(name || "unknown"), cls: "", msgCls: "" };
}

/* ---------- Full GFM Markdown Renderer (Tables, Lists, Headings, Code Copy) ---------- */

const FILE_EXT_RE = /^(?:(?:main|codex|antigravity):)?(?:[a-zA-Z]:[\\/])?[\w\u4e00-\u9fff\u3000-\u303f./\\-]+\.(?:md|markdown|csv|tsv|json|py|js|ts|tsx|jsx|toml|ya?ml|txt|log|sh|ps1|sql|html|css|png|jpe?g|webp|gif|svg)(?:#L\d+(?:-L\d+)?)?$/i;

function formatInline(raw) {
  // 1) Extract markdown links before escaping; use data-* attributes + event delegation (prevents single-quote XSS)
  const placeholders = [];
  let work = String(raw || "");
  work = work.replace(/\[([^\]]+)\]\(([^)\s]+)\)/g, (_, label, href) => {
    const idx = placeholders.length;
    if (/^https?:\/\//i.test(href)) {
      placeholders.push(`<a href="${escapeHtml(href)}" target="_blank" rel="noopener noreferrer" style="color:#93c5fd">${escapeHtml(label)}</a>`);
    } else {
      placeholders.push(`<a href="#" class="file-chip" data-action="open-file" data-path="${escapeHtml(href)}">📄 ${escapeHtml(label)}</a>`);
    }
    return `@@INLINE_${idx}@@`;
  });

  // 2) Extract inline code spans; auto-convert file paths into clickable preview chips
  work = work.replace(/`([^`\n]+)`/g, (_, codeTxt) => {
    const idx = placeholders.length;
    const trimmed = codeTxt.trim();
    if (FILE_EXT_RE.test(trimmed)) {
      placeholders.push(`<button type="button" class="file-chip" data-action="open-file" data-path="${escapeHtml(trimmed)}">📄 ${escapeHtml(trimmed)}</button>`);
    } else {
      placeholders.push(`<code>${escapeHtml(codeTxt)}</code>`);
    }
    return `@@INLINE_${idx}@@`;
  });

  let s = escapeHtml(work);
  s = s.replace(/\*\*([^*\n]+)\*\*/g, "<strong>$1</strong>");
  s = s.replace(/@@INLINE_(\d+)@@/g, (_, i) => placeholders[parseInt(i, 10)] || "");
  return s;
}

function renderMarkdown(md) {
  const src = String(md || "").replace(/\r\n/g, "\n");
  // Extract fenced code blocks first
  const codeBlocks = [];
  const placeholderSrc = src.replace(/```([a-zA-Z0-9_-]*)\n?([\s\S]*?)```/g, (_, lang, code) => {
    const idx = codeBlocks.length;
    codeBlocks.push({ lang: lang || "", code: code.replace(/\n$/, "") });
    return `\n@@CODEBLOCK_${idx}@@\n`;
  });

  const lines = placeholderSrc.split("\n");
  const out = [];
  let i = 0;

  while (i < lines.length) {
    const line = lines[i];
    const trimmed = line.trim();

    if (!trimmed) { i++; continue; }

    // Code block placeholder
    const cbMatch = trimmed.match(/^@@CODEBLOCK_(\d+)@@$/);
    if (cbMatch) {
      const blk = codeBlocks[parseInt(cbMatch[1], 10)];
      const safeCode = escapeHtml(blk.code);
      out.push(`<div class="code-wrap"><button class="copy-code-btn" onclick="copyCodeBlock(this)">复制</button><pre>${safeCode}</pre></div>`);
      i++; continue;
    }

    // Horizontal rule
    if (/^[-*_]{3,}$/.test(trimmed)) {
      out.push("<hr/>");
      i++; continue;
    }

    // Headings
    const hMatch = trimmed.match(/^(#{1,4})\s+(.+)$/);
    if (hMatch) {
      const lvl = hMatch[1].length;
      out.push(`<h${lvl}>${formatInline(hMatch[2])}</h${lvl}>`);
      i++; continue;
    }

    // Blockquote
    if (trimmed.startsWith(">")) {
      const qLines = [];
      while (i < lines.length && lines[i].trim().startsWith(">")) {
        qLines.push(formatInline(lines[i].trim().replace(/^>\s?/, "")));
        i++;
      }
      out.push(`<blockquote>${qLines.join("<br/>")}</blockquote>`);
      continue;
    }

    // GFM Table
    if (trimmed.includes("|") && i + 1 < lines.length && /^\s*\|?[\s:-]+\|[\s|:-]*$/.test(lines[i + 1].trim())) {
      const parseRow = r => r.trim().replace(/^\|/, "").replace(/\|$/, "").split("|").map(c => c.trim());
      const headers = parseRow(trimmed);
      i += 2;
      const bodyRows = [];
      while (i < lines.length && lines[i].trim().includes("|") && !/^@@CODEBLOCK_/.test(lines[i].trim())) {
        bodyRows.push(parseRow(lines[i]));
        i++;
      }
      let tbl = '<div class="table-wrap"><table><thead><tr>' + headers.map(h => `<th>${formatInline(h)}</th>`).join("") + "</tr></thead><tbody>";
      for (const row of bodyRows) {
        tbl += "<tr>" + headers.map((_, idx) => `<td>${formatInline(row[idx] || "")}</td>`).join("") + "</tr>";
      }
      tbl += "</tbody></table></div>";
      out.push(tbl);
      continue;
    }

    // Unordered list
    if (/^[-*+]\s+/.test(trimmed)) {
      const items = [];
      while (i < lines.length && /^\s*[-*+]\s+/.test(lines[i])) {
        items.push(`<li>${formatInline(lines[i].replace(/^\s*[-*+]\s+/, ""))}</li>`);
        i++;
      }
      out.push(`<ul>${items.join("")}</ul>`);
      continue;
    }

    // Ordered list
    if (/^\d+\.\s+/.test(trimmed)) {
      const items = [];
      while (i < lines.length && /^\s*\d+\.\s+/.test(lines[i])) {
        items.push(`<li>${formatInline(lines[i].replace(/^\s*\d+\.\s+/, ""))}</li>`);
        i++;
      }
      out.push(`<ol>${items.join("")}</ol>`);
      continue;
    }

    // Paragraph
    const pLines = [];
    while (
      i < lines.length &&
      lines[i].trim() &&
      !/^#{1,4}\s+/.test(lines[i].trim()) &&
      !/^[-*+]\s+/.test(lines[i].trim()) &&
      !/^\d+\.\s+/.test(lines[i].trim()) &&
      !/^@@CODEBLOCK_/.test(lines[i].trim()) &&
      !lines[i].trim().startsWith(">") &&
      !/^[-*_]{3,}$/.test(lines[i].trim())
    ) {
      if (lines[i].trim().includes("|") && i + 1 < lines.length && /^\s*\|?[\s:-]+\|[\s|:-]*$/.test(lines[i + 1].trim())) break;
      pLines.push(formatInline(lines[i]));
      i++;
    }
    out.push(`<p>${pLines.join("<br/>")}</p>`);
  }

  return out.join("");
}

function copyCodeBlock(btn) {
  const pre = btn.nextElementSibling;
  if (!pre) return;
  navigator.clipboard.writeText(pre.textContent || "").then(() => showToast("📋 代码已复制"));
}

/* ---------- Init & Project Switching ---------- */

async function loadMeta(selectProjId = null) {
  try {
    meta = await apiGet("/api/meta");
    if (!meta || !meta.agents) {
      showToast("❌ 加载元信息失败: " + ((meta && meta.error) || "服务未响应"));
      return;
    }
  } catch (e) {
    showToast("❌ 无法连接 Agent Hub 服务: " + String(e));
    return;
  }

  const engines = meta.engines || [
    { id: "codebuddy", label: "CodeBuddy CLI", available: !!meta.cli_available.codebuddy },
    { id: "codex", label: "Codex CLI", available: !!meta.cli_available.codex },
    { id: "agy", label: "Antigravity CLI (agy)", available: !!meta.cli_available.agy },
  ];
  const engOpts = engines.map(e => `<option value="${escapeHtml(e.id)}">${e.available ? "⚡ " : "○ "}${escapeHtml(e.label)}${e.available ? "" : " (未装)"}</option>`).join("");
  const fbOpts = `<option value="">备用: 无自动顶班</option>` + engines.map(e => `<option value="${escapeHtml(e.id)}">备用: ${escapeHtml(e.label)}${e.available ? "" : " (未装)"}</option>`).join("");
  ["wbEngine", "cxEngine", "agEngine"].forEach(id => { const el = document.getElementById(id); if (el) el.innerHTML = engOpts; });
  ["wbFallback", "cxFallback", "agFallback"].forEach(id => { const el = document.getElementById(id); if (el) el.innerHTML = fbOpts; });

  populateSlotModels("wb", "codebuddy", "");
  populateSlotModels("cx", "codex", "");
  populateSlotModels("ag", "agy", "");

  const presets = meta.role_presets || {};
  const presetOpts = Object.entries(presets).map(([id, p]) => `<option value="${escapeHtml(id)}">${escapeHtml(p.label || id)}</option>`).join("");
  ["rolePresetSelect", "impPreset", "crtPreset"].forEach(selId => {
    const el = document.getElementById(selId);
    if (el) el.innerHTML = presetOpts;
  });
  onCreatePresetChange();

  const readyList = engines.filter(e => e.available).map(e => e.id).join(" / ");
  document.getElementById("wbCliHint").textContent = readyList ? `✅ 可用引擎: ${readyList}` : "ℹ️ 未检出本地 CLI";
  if (meta.feishu) renderFeishuTopBtn(meta.feishu);

  const pSel = document.getElementById("projectSelect");
  const projects = meta.projects || [];
  if (!projects.length) {
    pSel.innerHTML = `<option value="">(暂无项目，请点击 + 项目)</option>`;
    currentProjectId = null;
    openProjectModal();
    return;
  }

  pSel.innerHTML = projects.map(p => `<option value="${escapeHtml(p.id)}">${escapeHtml(p.name)}</option>`).join("");
  const savedPid = selectProjId || localStorage.getItem("hub_v3_project_id");
  const target = projects.find(p => p.id === savedPid) ? savedPid : projects[0].id;
  pSel.value = target;
  await switchProject(target);
}

async function switchProject(projectId) {
  if (!projectId) return;
  currentProjectId = projectId;
  dirtyRoleFields.clear();
  localStorage.setItem("hub_v3_project_id", projectId);
  currentThread = localStorage.getItem(`hub_v3_thread_${projectId}`) || "room-main";
  const searchEl = document.getElementById("msgSearchInput");
  if (searchEl) searchEl.value = "";
  resetRenderSignatures();
  lastAutoSuggestedMsgId = null;
  hideResumeBanner();
  connectSSE(projectId);
  await refreshState(true);
  loadProjectDocs();
}

function connectSSE(projectId) {
  if (sseSource) {
    sseSource.close();
    sseSource = null;
  }
  const pill = document.getElementById("healthSse");
  pill.className = "pill";
  pill.textContent = "SSE 连接中";
  sseSource = new EventSource(`/api/projects/${encodeURIComponent(projectId)}/events`);
  sseSource.addEventListener("hello", () => {
    pill.className = "pill ok";
    pill.textContent = "● 实时推送";
  });
  sseSource.addEventListener("update", (ev) => {
    if (sseDebounceTimer) clearTimeout(sseDebounceTimer);
    sseDebounceTimer = setTimeout(() => { sseDebounceTimer = null; refreshState(false); }, 150);
    try {
      const data = JSON.parse(ev.data || "{}");
      if (data.type === "thread_interrupted" && data.thread_id === currentThread) {
        requestResumeSuggestion(false);
      }
    } catch {}
  });
  sseSource.onerror = () => {
    pill.className = "pill warn";
    pill.textContent = "● 重连中";
  };
}

/* ---------- State Polling & Rendering ---------- */

async function refreshState(force = false) {
  if (!currentProjectId) return;
  const reqSeq = ++stateReqSeq;
  const reqPid = currentProjectId;
  const reqTid = currentThread;
  try {
    const url = `/api/projects/${encodeURIComponent(reqPid)}/state?thread_id=${encodeURIComponent(reqTid)}${force ? "&force=1" : ""}`;
    const r = await fetch(url);
    const data = await r.json();
    if (reqSeq !== stateReqSeq || reqPid !== currentProjectId || reqTid !== currentThread) return;
    if (!data.ok) return;
    // Preserve already-loaded messages on transient Agent Mail poll glitches instead of blanking chat history
    const mailFailed = data.health && (!data.health.agent_mail || !!data.health.mail_error);
    if (
      mailFailed &&
      (!data.messages || !data.messages.length) &&
      state &&
      state.project &&
      state.project.id === reqPid &&
      Array.isArray(state.messages) &&
      state.messages.length > 0
    ) {
      data.messages = state.messages;
      data.total_messages = state.total_messages;
      if (state.channels) data.channels = state.channels;
    }
    state = data;
    renderAll();
  } catch (e) {
    console.error(e);
  }
}

function setSelectPreservingValue(elId, val) {
  const sel = document.getElementById(elId);
  if (!sel) return;
  const v = val || "";
  if (v && !Array.from(sel.options).some(o => o.value === v)) {
    const opt = document.createElement("option");
    opt.value = v;
    opt.textContent = `${v} (已保存)`;
    sel.appendChild(opt);
  }
  sel.value = v;
}

function populateSlotModels(prefix, engine, savedVal) {
  const sel = document.getElementById(prefix + "Model");
  if (!sel || !meta || !meta.models) return;
  const list = meta.models[engine] || meta.models.workbuddy || [{ id: "", label: "默认模型" }];
  if (sel.dataset.engine !== engine) {
    sel.innerHTML = list.map(m => `<option value="${escapeHtml(m.id)}">${escapeHtml(m.label)}</option>`).join("");
    sel.dataset.engine = engine;
  }
  setSelectPreservingValue(prefix + "Model", savedVal);
}

function syncSlotEngineUI(prefix, engine) {
  const isPerm = engine === "codebuddy";
  const isCodex = engine === "codex";
  const isAgy = engine === "agy";
  const show = (id, cond) => { const el = document.getElementById(id); if (el) el.style.display = cond ? "" : "none"; };

  if (prefix === "wb") {
    show("wbEffort", engine === "codex" || engine === "agy");
    show("wbPerm", isPerm);
    show("wbCodexSandbox", isCodex);
    show("wbAgyMode", isAgy);
  } else if (prefix === "cx") {
    show("cxEffort", engine === "codex" || engine === "agy");
    show("cxSandbox", isCodex);
    show("cxApproveWrap", isCodex);
    show("cxPerm", isPerm);
    show("cxAgyMode", isAgy);
  } else if (prefix === "ag") {
    show("agEffort", engine === "codex" || engine === "agy");
    show("agMode", isAgy);
    show("agSandboxWrap", isAgy);
    show("agPerm", isPerm);
    show("agCodexSandbox", isCodex);
  }
}

function onSlotEngineChange(prefix) {
  const engine = document.getElementById(prefix + "Engine").value;
  populateSlotModels(prefix, engine, "");
  syncSlotEngineUI(prefix, engine);
  saveProjectConfig();
}

function applySettingsToUI(s) {
  if (!s) return;
  const activeEl = document.activeElement;
  const setValSafe = (id, val) => {
    const el = document.getElementById(id);
    if (el && el !== activeEl) el.value = val;
  };
  const setChkSafe = (id, val) => {
    const el = document.getElementById(id);
    if (el && el !== activeEl) el.checked = !!val;
  };
  const wbEng = (s.workbuddy && s.workbuddy.engine) || "codebuddy";
  const cxEng = (s.codex && s.codex.engine) || "codex";
  const agEng = (s.antigravity && s.antigravity.engine) || "agy";

  if (s.workbuddy) {
    setChkSafe("wbAuto", s.workbuddy.auto_dispatch);
    setValSafe("wbEngine", wbEng);
    setValSafe("wbFallback", s.workbuddy.fallback_engine || "");
    if (document.getElementById("wbModel") !== activeEl) populateSlotModels("wb", wbEng, s.workbuddy.model);
    setValSafe("wbEffort", s.workbuddy.effort || "high");
    setValSafe("wbPerm", s.workbuddy.permission_mode || "acceptEdits");
    setValSafe("wbCodexSandbox", s.workbuddy.codex_sandbox || "workspace-write");
    setValSafe("wbAgyMode", s.workbuddy.agy_mode || "bypass");
    syncSlotEngineUI("wb", wbEng);
  }
  if (s.codex) {
    setChkSafe("cxAuto", s.codex.auto_dispatch);
    setValSafe("cxEngine", cxEng);
    setValSafe("cxFallback", s.codex.fallback_engine || "");
    if (document.getElementById("cxModel") !== activeEl) populateSlotModels("cx", cxEng, s.codex.model);
    setValSafe("cxEffort", s.codex.effort || "high");
    setValSafe("cxSandbox", s.codex.sandbox || "workspace-write");
    setChkSafe("cxApprove", s.codex.approve_for_me);
    setValSafe("cxPerm", s.codex.permission_mode || "acceptEdits");
    setValSafe("cxAgyMode", s.codex.agy_mode || "bypass");
    syncSlotEngineUI("cx", cxEng);
  }
  if (s.antigravity) {
    setChkSafe("agAuto", s.antigravity.auto_dispatch);
    setValSafe("agEngine", agEng);
    setValSafe("agFallback", s.antigravity.fallback_engine || "");
    if (document.getElementById("agModel") !== activeEl) populateSlotModels("ag", agEng, s.antigravity.model);
    setValSafe("agEffort", s.antigravity.effort || "high");
    setValSafe("agMode", s.antigravity.mode || "bypass");
    setChkSafe("agSandbox", s.antigravity.sandbox);
    setValSafe("agPerm", s.antigravity.permission_mode || "acceptEdits");
    setValSafe("agCodexSandbox", s.antigravity.codex_sandbox || "workspace-write");
    syncSlotEngineUI("ag", agEng);
  }
  if (s.relay) {
    setChkSafe("relayEnabled", s.relay.enabled);
    setChkSafe("relaySessionReuse", s.relay.session_reuse !== false);
    setChkSafe("relayFanIn", s.relay.fan_in_barrier !== false);
    setValSafe("relayMaxHops", String(s.relay.max_hops || 5));
    setValSafe("relayIdleMin", String(s.relay.idle_timeout_min || 15));
    setValSafe("relayMaxMin", String(s.relay.max_timeout_min || 60));
  }
  if (s.roles) {
    if (s.roles.preset && !dirtyRoleFields.size) setValSafe("rolePresetSelect", s.roles.preset);
    const setIfClean = (id, val) => {
      const el = document.getElementById(id);
      if (el && el !== activeEl && !dirtyRoleFields.has(id)) el.value = val || "";
    };
    setIfClean("wbRoleName", s.roles.workbuddy && s.roles.workbuddy.display_name);
    setIfClean("wbRolePrompt", s.roles.workbuddy && s.roles.workbuddy.prompt);
    setIfClean("cxRoleName", s.roles.codex && s.roles.codex.display_name);
    setIfClean("cxRolePrompt", s.roles.codex && s.roles.codex.prompt);
    setIfClean("agRoleName", s.roles.antigravity && s.roles.antigravity.display_name);
    setIfClean("agRolePrompt", s.roles.antigravity && s.roles.antigravity.prompt);

    const wbTag = wbEng !== "codebuddy" ? ` [⚡${wbEng}]` : "";
    const cxTag = cxEng !== "codex" ? ` [⚡${cxEng}]` : "";
    const agTag = agEng !== "agy" ? ` [⚡${agEng}]` : "";
    document.getElementById("chipLabelWb").textContent = "WorkBuddy" + (s.roles.workbuddy && s.roles.workbuddy.display_name ? ` · ${s.roles.workbuddy.display_name}` : "") + wbTag;
    document.getElementById("chipLabelCx").textContent = "Codex" + (s.roles.codex && s.roles.codex.display_name ? ` · ${s.roles.codex.display_name}` : "") + cxTag;
    document.getElementById("chipLabelAg").textContent = "Antigravity" + (s.roles.antigravity && s.roles.antigravity.display_name ? ` · ${s.roles.antigravity.display_name}` : "") + agTag;
  }
}

function applyRolePreset() {
  const pid = document.getElementById("rolePresetSelect").value;
  const p = meta && meta.role_presets && meta.role_presets[pid];
  if (!p) return;
  document.getElementById("wbRoleName").value = p.workbuddy.display_name || "";
  document.getElementById("wbRolePrompt").value = p.workbuddy.prompt || "";
  document.getElementById("cxRoleName").value = p.codex.display_name || "";
  document.getElementById("cxRolePrompt").value = p.codex.prompt || "";
  document.getElementById("agRoleName").value = p.antigravity.display_name || "";
  document.getElementById("agRolePrompt").value = p.antigravity.prompt || "";
  saveProjectConfig();
}

function onCreatePresetChange() {
  const pid = document.getElementById("crtPreset").value;
  const p = meta && meta.role_presets && meta.role_presets[pid];
  if (p) {
    document.getElementById("crtLightweight").checked = !!p.lightweight_default;
  }
}

function renderAll() {
  if (!state) return;
  const proj = state.project;
  document.getElementById("leftProjName").textContent = `📁 ${proj.name}`;
  document.getElementById("leftProjName").title = proj.repo_path;
  document.getElementById("openRawMailBtn").onclick = () => window.open(state.mail_ui_url, "_blank");

  applySettingsToUI(proj.settings);

  // Health & Relay badges
  const hm = document.getElementById("healthMail");
  hm.className = "pill " + (state.health.agent_mail ? "ok" : "err");
  hm.textContent = state.health.agent_mail ? "● Agent Mail" : "● Mail 离线";

  const relayCfg = proj.settings.relay || {};
  const hops = (state.relay_counts && state.relay_counts[currentThread]) || 0;
  const maxHops = relayCfg.max_hops || 5;
  const rPill = document.getElementById("relayCounterPill");
  rPill.textContent = `接力: ${hops}/${maxHops}`;
  rPill.className = "pill " + (hops >= maxHops ? "err" : (relayCfg.enabled ? "ok" : ""));

  const sessList = state.sessions || [];
  const rsBtn = document.getElementById("resetSessionBtn");
  if (rsBtn) {
    rsBtn.textContent = `🧹 重置会话 (${sessList.length})`;
    rsBtn.title = sessList.length
      ? "当前已复用会话：" + sessList.map(x => `${x.agent}(第${x.turn_count}轮)`).join("、") + "；点击清空"
      : "本频道暂无缓存会话";
  }

  // Left Sidebar: Group Channels vs Collapsible Task Threads (incremental DOM update)
  const groups = (state.channels && state.channels.groups) || [];
  const tasks = (state.channels && state.channels.tasks) || [];
  document.getElementById("groupCountBadge").textContent = String(groups.length);
  document.getElementById("taskCountBadge").textContent = String(tasks.length);

  const groupsSig = currentThread + "|" + groups.map(c => `${c.thread_id}:${c.title}:${c.count}`).join(",");
  if (groupsSig !== renderSigs.groups) {
    renderSigs.groups = groupsSig;
    document.getElementById("groupChannelList").innerHTML = groups.map(c => `
      <div class="channel-item ${c.thread_id === currentThread ? "active" : ""}" data-action="select-thread" data-thread="${escapeHtml(c.thread_id)}">
        <span class="channel-name"># ${escapeHtml(c.title || c.thread_id)}</span>
        <span class="badge">${c.count}</span>
      </div>
    `).join("");
  }

  const tasksSig = currentThread + "|" + tasks.map(c => `${c.thread_id}:${c.task_status}:${c.count}:${c.title}`).join(",");
  if (tasksSig !== renderSigs.tasks) {
    renderSigs.tasks = tasksSig;
    document.getElementById("taskThreadList").innerHTML = tasks.length ? tasks.map(c => {
      const dotCls = c.task_status === "closed" ? "dot-closed" : (c.task_status === "in_progress" ? "dot-prog" : "dot-open");
      return `
        <div class="channel-item ${c.thread_id === currentThread ? "active" : ""}" data-action="select-thread" data-thread="${escapeHtml(c.thread_id)}" title="${escapeHtml(c.title)}">
          <span class="dot-sm ${dotCls}"></span>
          <span class="channel-name">${escapeHtml(c.thread_id)}</span>
          <span class="badge">${c.count}</span>
        </div>
      `;
    }).join("") : `<div style="font-size:11.5px; color:var(--muted); padding:4px 8px;">暂无任务归档线程</div>`;
  }

  // Roster + Individual Queued Items (incremental DOM update)
  const runsByAgent = { "workbuddy-pm": [], "codex-dev": [], "antigravity-arch": [] };
  for (const r of state.active_runs || []) {
    if (runsByAgent[r.agent]) runsByAgent[r.agent].push(r);
  }
  const roleNamesSig = ["workbuddy-pm", "codex-dev", "antigravity-arch"].map(k => senderMeta(k).label).join("|");
  const rosterSig = roleNamesSig + "||" + (state.active_runs || []).map(r => `${r.run_id}:${r.agent}:${r.status}:${r.thread_id}:${r.elapsed_sec}:${r.coalesced_count}`).join(",");
  if (rosterSig !== renderSigs.roster) {
    renderSigs.roster = rosterSig;
    document.getElementById("rosterList").innerHTML = ["workbuddy-pm", "codex-dev", "antigravity-arch"].map(k => {
      const sm = senderMeta(k);
      const list = runsByAgent[k] || [];
      const running = list.find(x => x.status === "running");
      const queued = list.filter(x => x.status === "queued");
      return `
        <div class="roster-card">
          <div class="roster-top">
            <span class="msg-sender ${sm.cls}"><span class="dot-sm ${running ? "status-run" : "status-idle"}"></span> ${sm.label}</span>
            <span class="badge">${running ? `运行 ${running.elapsed_sec}s` : (queued.length ? `排队 ${queued.length}` : "空闲")}</span>
          </div>
          ${list.map(r => `
            <div class="queue-chip">
              <span style="overflow:hidden; text-overflow:ellipsis; white-space:nowrap; cursor:pointer;" data-action="open-log" data-run="${escapeHtml(r.run_id)}" title="点击查看实时日志">
                ${r.status === "running" ? "▶" : "⏳"} #${escapeHtml(r.thread_id)} ${r.coalesced_count > 1 ? `(合并×${r.coalesced_count})` : ""}
              </span>
              <span style="display:flex; gap:4px; flex-shrink:0;">
                <button class="small" style="padding:1px 5px;" data-action="open-log" data-run="${escapeHtml(r.run_id)}">日志</button>
                <button class="danger small" style="padding:1px 5px;" data-action="cancel-run" data-run="${escapeHtml(r.run_id)}">${r.status === "queued" ? "移出" : "停"}</button>
              </span>
            </div>
          `).join("")}
        </div>
      `;
    }).join("");
  }

  // Center: Messages
  const searchEl = document.getElementById("msgSearchInput");
  const kw = searchEl && !searchEl.readOnly ? (searchEl.value || "").trim().toLowerCase() : "";
  const rawMsgs = state.messages || [];
  const msgs = kw ? rawMsgs.filter(m => ((m.body_md || "") + " " + (m.subject || "") + " " + (m.from || "")).toLowerCase().includes(kw)) : rawMsgs;
  document.getElementById("currentThreadTitle").textContent = `# ${currentThread}`;
  document.getElementById("currentThreadCount").textContent = kw ? `${msgs.length}/${rawMsgs.length} 条` : `${msgs.length} 条`;

  const sig = currentProjectId + ":" + currentThread + ":" + kw + ":" + msgs.map(m => m.id).join(",");
  if (sig !== lastMsgSignature) {
    lastMsgSignature = sig;
    const chatList = document.getElementById("chatList");
    if (!msgs.length) {
      if (kw && rawMsgs.length > 0) {
        chatList.innerHTML = `<div style="color:var(--muted); text-align:center; padding:48px 14px;">
          🔍 当前过滤词 <code>${escapeHtml(kw)}</code> 未匹配到消息（本频道共有 ${rawMsgs.length} 条历史记录）。<br/>
          <button class="small" style="margin-top:10px;" data-action="clear-msg-search">清除过滤词</button>
        </div>`;
      } else {
        chatList.innerHTML = `<div style="color:var(--muted); text-align:center; padding:48px 14px;">
          频道 <code>#${escapeHtml(currentThread)}</code> 暂无消息。<br/>勾选下方收件智能体后即可发出第一条协作指令。
        </div>`;
      }
    } else {
      chatList.innerHTML = msgs.map(m => {
        const sm = senderMeta(m.from);
        const recs = (m.recipients || []).map(r => "@" + r).join(" ");
        return `
          <div class="msg ${sm.msgCls}">
            <div class="msg-meta">
              <span><span class="msg-sender ${sm.cls}">${sm.label}</span> <span style="opacity:.7">→ ${escapeHtml(recs)}</span> <span class="mono">#${m.id}</span></span>
              <span>${formatTime(m.created_ts)}</span>
            </div>
            <div class="md-body">${renderMarkdown(m.body_md || m.subject || "")}</div>
          </div>
        `;
      }).join("");
    }
    const sc = document.getElementById("chatScroll");
    sc.scrollTop = sc.scrollHeight;

    // Auto-trigger Smart Resume Banner if latest message indicates pause/timeout/error
    const lastM = rawMsgs[rawMsgs.length - 1];
    if (lastM && lastM.id !== lastAutoSuggestedMsgId) {
      const txt = (lastM.subject || "") + " " + (lastM.body_md || "");
      if (/(自动接力已达上限|执行超时|执行异常|no output produced|\[NEEDS-HUMAN\])/i.test(txt)) {
        lastAutoSuggestedMsgId = lastM.id;
        requestResumeSuggestion(false);
      }
    }
  }

  // Active Runs Banner (for current thread, incremental DOM update)
  const banner = document.getElementById("activeBanner");
  const activeHere = (state.active_runs || []).filter(r => r.thread_id === currentThread);
  const activeSig = activeHere.map(r => `${r.run_id}:${r.status}:${r.elapsed_sec}:${r.idle_sec}:${r.resumed}:${r.output_tail || ""}`).join("||");
  if (activeSig !== renderSigs.activeBanner) {
    renderSigs.activeBanner = activeSig;
    if (activeHere.length) {
      banner.style.display = "flex";
      banner.innerHTML = activeHere.map(r => `
        <div style="display:flex; flex-direction:column; gap:4px;">
          <div class="active-item">
            <span>${r.status === "running" ? "▶" : "⏳"} <strong>${escapeHtml(r.agent)}</strong>${r.resumed ? ' <span class="badge" style="color:#a5b4fc; border-color:rgba(99,102,241,.5);">续聊</span>' : ""}（${r.status === "running" ? `运行 ${r.elapsed_sec}s · 静默 ${r.idle_sec}s` : "排队等待"}）<span class="mono">${escapeHtml(r.command_preview || "")}</span></span>
            <span style="display:flex; gap:5px;">
              <button class="small" data-action="open-log" data-run="${escapeHtml(r.run_id)}">📜 实时日志</button>
              <button class="danger small" data-action="cancel-run" data-run="${escapeHtml(r.run_id)}">${r.status === "queued" ? "移出队列" : "停止"}</button>
            </span>
          </div>
          ${r.output_tail ? `<div class="mono" style="background:#070b16; padding:5px 8px; border-radius:6px; white-space:pre-wrap; max-height:76px; overflow:hidden; font-size:11px;">${escapeHtml(r.output_tail)}</div>` : ""}
        </div>
      `).join("");
    } else {
      banner.style.display = "none";
      banner.innerHTML = "";
    }
  }

  // Right Tab 1: Beads
  renderBeads();

  // Right Tab 2: Worktrees (incremental DOM update)
  const wts = state.worktrees || [];
  const wtSig = wts.map(w => `${w.name}:${w.branch}:${w.dirty_count}:${(w.dirty_files || []).join(";")}:${(w.recent_commits || [])[0] || ""}`).join("||");
  if (wtSig !== renderSigs.worktrees) {
    renderSigs.worktrees = wtSig;
    document.getElementById("worktreeList").innerHTML = wts.map(w => `
      <div class="card">
        <div class="card-title">
          <span>🌿 ${escapeHtml(w.name)} (${escapeHtml(w.branch || "?")})</span>
          <span class="badge">${w.dirty_count || 0} 处变更</span>
        </div>
        <div class="mono" style="margin-top:3px; word-break:break-all;">${escapeHtml(w.path)}</div>
        ${(w.dirty_files || []).length
          ? `<pre style="margin:6px 0; padding:6px; background:#070b16; border-radius:6px; font-size:11px; overflow:auto; max-height:110px;">${escapeHtml(w.dirty_files.join("\n"))}</pre>`
          : `<div style="color:#6ee7b7; font-size:11.5px; margin-top:5px;">工作区干净</div>`}
        <div style="margin-top:5px; font-size:11px; color:var(--muted);">${(w.recent_commits || []).map(c => escapeHtml(c)).join("<br/>")}</div>
        <div class="card-actions">
          <button class="small" data-action="show-diff" data-wt="${escapeHtml(w.name)}">🔍 查看 Diff</button>
        </div>
      </div>
    `).join("");
  }

  // Right Tab 3: Runs History (incremental DOM update)
  const runs = state.recent_runs || [];
  const runsSig = runs.map(r => `${r.run_id}:${r.status}:${r.duration_sec}:${r.error || ""}`).join(",");
  if (runsSig !== renderSigs.runs) {
    renderSigs.runs = runsSig;
    document.getElementById("runsHistoryList").innerHTML = runs.length ? runs.map(r => {
      const cls = r.status === "completed" ? "tag-closed" : (r.status === "running" ? "tag-prog" : (r.status === "queued" ? "tag-open" : "tag-fail"));
      return `
        <div class="card">
          <div class="card-title">
            <span>${escapeHtml(r.agent)} · <span class="mono">#${escapeHtml(r.thread_id)}</span></span>
            <span class="tag ${cls}">${escapeHtml(r.status)} ${r.duration_sec ? r.duration_sec + "s" : ""}</span>
          </div>
          <div class="mono" style="margin-top:3px;">${formatTime(r.started_at)} · ${r.trigger_source === "relay" ? `自动接力 #${r.relay_hop}` : "人工触发"}</div>
          ${r.error ? `<div style="color:#fda4af; font-size:11.5px; margin-top:4px;">${escapeHtml(r.error)}</div>` : ""}
          <div class="card-actions">
            <button class="small" data-action="open-log" data-run="${escapeHtml(r.run_id)}">📜 查看完整日志</button>
          </div>
        </div>
      `;
    }).join("") : `<div style="color:var(--muted); text-align:center; padding:24px;">暂无历史运行日志</div>`;
  }
}

function renderBeads() {
  const all = state.beads || [];
  const closedCnt = all.filter(b => b.status === "closed").length;
  const pct = all.length ? Math.round((closedCnt / all.length) * 100) : 0;
  document.getElementById("beadsProgressText").textContent = `总进度: ${closedCnt}/${all.length} (${pct}%)`;
  document.getElementById("beadsProgressFill").style.width = `${pct}%`;

  const filtered = beadFilter === "all" ? all : all.filter(b => b.status === beadFilter);
  const beadsSig = beadFilter + "|" + filtered.map(b => `${b.id}:${b.status}:${b.assignee || ""}:${(b.labels || []).join(".")}:${b.title || ""}`).join("||");
  if (beadsSig === renderSigs.beads) return;
  renderSigs.beads = beadsSig;
  document.getElementById("beadsList").innerHTML = filtered.length ? filtered.map(b => {
    const st = b.status || "open";
    const cls = st === "closed" ? "tag-closed" : (st === "in_progress" ? "tag-prog" : "tag-open");
    const nh = (b.labels || []).includes("needs-human");
    const assignee = b.assignee || "antigravity-arch";
    return `
      <div class="card">
        <div class="card-title">
          <span>${escapeHtml(b.title || b.id)}</span>
          <span class="tag ${cls}">${escapeHtml(st)}</span>
        </div>
        <div class="mono" style="margin-top:3px;">${escapeHtml(b.id)} ${b.assignee ? "· 👤 " + escapeHtml(b.assignee) : ""}</div>
        ${nh ? `<div style="margin-top:4px;"><span class="tag tag-fail">⚠️ needs-human</span></div>` : ""}
        <div class="card-actions">
          <button class="small" data-action="select-thread" data-thread="${escapeHtml(b.id)}">💬 任务线程</button>
          <button class="small" data-action="prefill-task" data-id="${escapeHtml(b.id)}" data-assignee="${escapeHtml(assignee)}" data-title="${escapeHtml(b.title || "")}">📝 填入指令</button>
          ${st !== "closed" ? `<button class="small" data-action="bead-close" data-id="${escapeHtml(b.id)}">✅ 关闭</button>` : ""}
        </div>
      </div>
    `;
  }).join("") : `<div style="color:var(--muted); text-align:center; padding:20px;">该筛选下暂无任务</div>`;
}

/* ---------- Smart Resume Suggester ---------- */

async function requestResumeSuggestion(useAi = false) {
  if (!currentProjectId) return;
  const banner = document.getElementById("resumeBanner");
  banner.style.display = "flex";
  document.getElementById("resumeTitle").textContent = useAi ? "🧠 正在调用 AI 深度研判..." : "💡 正在分析中断现场与任务图...";
  document.getElementById("aiRefineBtn").disabled = true;

  try {
    const d = await apiPost(`/api/projects/${encodeURIComponent(currentProjectId)}/suggest-resume`, {
      thread_id: currentThread,
      use_ai: useAi,
    });
    if (!d.ok) {
      document.getElementById("resumeTitle").textContent = "💡 研判失败";
      document.getElementById("resumeDiag").textContent = d.error || "未知错误";
      return;
    }
    document.getElementById("resumeTitle").textContent = `💡 ${d.reason || "续跑建议"}${d.ai_refined ? "（AI 深度研判）" : ""}`;
    document.getElementById("resumeDiag").textContent = d.diagnosis || "";
    const pills = document.getElementById("resumePills");
    pills.innerHTML = (d.suggestions || []).map((s, idx) => `
      <button class="resume-pill" data-action="apply-suggestion" data-idx="${idx}">
        <strong>✨ ${escapeHtml(s.label)}</strong>
        <span class="mono" style="margin-left:5px;">→ ${escapeHtml((s.targets || []).join(", "))}</span>
      </button>
    `).join("");
    window._lastSuggestions = d.suggestions || [];
  } catch (e) {
    document.getElementById("resumeTitle").textContent = "💡 研判异常";
    document.getElementById("resumeDiag").textContent = String(e);
  } finally {
    document.getElementById("aiRefineBtn").disabled = false;
  }
}

function applySuggestion(idx) {
  const s = (window._lastSuggestions || [])[idx];
  if (!s) return;
  setSelectedTargets(s.targets || []);
  const el = document.getElementById("chatInput");
  el.value = s.prompt || "";
  el.focus();
  showToast("✅ 已填入建议指令与目标智能体，确认后按 Ctrl+Enter 发送");
}

function hideResumeBanner() {
  document.getElementById("resumeBanner").style.display = "none";
}

/* ---------- Explicit Recipient Chips & Sending ---------- */

function getSelectedTargets() {
  return Array.from(document.querySelectorAll(".target-chip input:checked")).map(i => i.value);
}

function setSelectedTargets(targets) {
  const set = new Set(targets);
  document.querySelectorAll(".target-chip input").forEach(inp => {
    inp.checked = set.has(inp.value);
  });
  syncTargetChips();
}

function syncTargetChips() {
  document.querySelectorAll(".target-chip").forEach(lbl => {
    const inp = lbl.querySelector("input");
    lbl.classList.toggle("on", !!inp.checked);
  });
}

function selectAllTargets(on) {
  document.querySelectorAll(".target-chip input").forEach(inp => { inp.checked = on; });
  syncTargetChips();
}

async function sendChat() {
  if (!currentProjectId) return;
  const el = document.getElementById("chatInput");
  const text = el.value.trim();
  const targets = getSelectedTargets();
  if (!text) return;
  if (!targets.length) {
    showToast("⚠️ 请先在上方勾选至少一位接收智能体");
    return;
  }
  const btn = document.getElementById("sendBtn");
  btn.disabled = true;
  try {
    const d = await apiPost(`/api/projects/${encodeURIComponent(currentProjectId)}/chat/send`, {
      text,
      thread_id: currentThread,
      targets,
      importance: document.getElementById("msgImportance").value,
    });
    if (!d.ok) {
      showToast("❌ " + (d.error || "发送失败"));
    } else {
      el.value = "";
      hideResumeBanner();
      const dis = (d.dispatched || []).map(x => `${x.agent}${x.coalesced ? "(已合并)" : ""}`).join(", ");
      showToast(dis ? `✅ 已发送并调度: ${dis}` : "✅ 消息已写入 Agent Mail");
      lastMsgSignature = "";
      await refreshState(true);
    }
  } catch (e) {
    showToast("❌ 发送异常: " + String(e));
  } finally {
    btn.disabled = false;
  }
}

/* ---------- Config, Channels, Workers, Beads, Modals ---------- */

async function saveProjectConfig() {
  if (!currentProjectId) return;
  const payload = {
    workbuddy: {
      auto_dispatch: document.getElementById("wbAuto").checked,
      engine: document.getElementById("wbEngine").value || "codebuddy",
      fallback_engine: document.getElementById("wbFallback").value || "",
      model: document.getElementById("wbModel").value,
      effort: document.getElementById("wbEffort").value || "high",
      permission_mode: document.getElementById("wbPerm").value,
      codex_sandbox: document.getElementById("wbCodexSandbox").value || "workspace-write",
      agy_mode: document.getElementById("wbAgyMode").value || "bypass",
    },
    codex: {
      auto_dispatch: document.getElementById("cxAuto").checked,
      engine: document.getElementById("cxEngine").value || "codex",
      fallback_engine: document.getElementById("cxFallback").value || "",
      model: document.getElementById("cxModel").value,
      effort: document.getElementById("cxEffort").value,
      sandbox: document.getElementById("cxSandbox").value,
      approve_for_me: document.getElementById("cxApprove").checked,
      permission_mode: document.getElementById("cxPerm").value || "acceptEdits",
      agy_mode: document.getElementById("cxAgyMode").value || "bypass",
    },
    antigravity: {
      auto_dispatch: document.getElementById("agAuto").checked,
      engine: document.getElementById("agEngine").value || "agy",
      fallback_engine: document.getElementById("agFallback").value || "",
      model: document.getElementById("agModel").value,
      effort: document.getElementById("agEffort").value,
      mode: document.getElementById("agMode").value,
      sandbox: document.getElementById("agSandbox").checked,
      permission_mode: document.getElementById("agPerm").value || "acceptEdits",
      codex_sandbox: document.getElementById("agCodexSandbox").value || "workspace-write",
    },
    relay: {
      enabled: document.getElementById("relayEnabled").checked,
      session_reuse: document.getElementById("relaySessionReuse").checked,
      fan_in_barrier: document.getElementById("relayFanIn").checked,
      max_hops: parseInt(document.getElementById("relayMaxHops").value, 10) || 5,
      idle_timeout_min: parseInt(document.getElementById("relayIdleMin").value, 10) || 15,
      max_timeout_min: parseInt(document.getElementById("relayMaxMin").value, 10) || 60,
    },
    roles: {
      preset: document.getElementById("rolePresetSelect").value || "software_dev",
      workbuddy: {
        display_name: document.getElementById("wbRoleName").value.trim(),
        prompt: document.getElementById("wbRolePrompt").value.trim(),
      },
      codex: {
        display_name: document.getElementById("cxRoleName").value.trim(),
        prompt: document.getElementById("cxRolePrompt").value.trim(),
      },
      antigravity: {
        display_name: document.getElementById("agRoleName").value.trim(),
        prompt: document.getElementById("agRolePrompt").value.trim(),
      },
    },
  };
  try {
    const d = await apiPost(`/api/projects/${encodeURIComponent(currentProjectId)}/config`, payload);
    if (d.ok) {
      dirtyRoleFields.clear();
      const extra = d.sessions_cleared ? `（已自动刷新 ${d.sessions_cleared} 个旧会话）` : "";
      showToast(`✅ 项目配置已持久化保存${extra}`);
    } else {
      showToast("❌ " + (d.error || "保存失败"));
    }
  } catch (e) {
    showToast("❌ 保存异常: " + String(e));
  }
}

function selectThread(tid) {
  currentThread = tid;
  localStorage.setItem(`hub_v3_thread_${currentProjectId}`, tid);
  const searchEl = document.getElementById("msgSearchInput");
  if (searchEl) searchEl.value = "";
  lastMsgSignature = "";
  lastAutoSuggestedMsgId = null;
  hideResumeBanner();
  refreshState(false);
}

function toggleTaskThreads() {
  taskThreadsOpen = !taskThreadsOpen;
  document.getElementById("taskThreadList").style.display = taskThreadsOpen ? "block" : "none";
  document.getElementById("taskFoldTitle").textContent = (taskThreadsOpen ? "▾" : "▸") + " 🗂️ Beads 任务线程";
}

async function createChannelPrompt() {
  if (!currentProjectId) return;
  const name = prompt("输入新群聊频道名（如 feature-auth 或 sprint-2）：");
  if (!name || !name.trim()) return;
  const tid = name.trim().replace(/\s+/g, "-");
  try {
    const d = await apiPost(`/api/projects/${encodeURIComponent(currentProjectId)}/channels`, {
      thread_id: tid,
      title: name.trim(),
      kind: "group",
    });
    if (!d.ok) { showToast("❌ " + (d.error || "创建频道失败")); return; }
    selectThread(tid);
  } catch (e) {
    showToast("❌ 创建频道异常: " + String(e));
  }
}

async function resetThreadSessions() {
  if (!currentProjectId) return;
  try {
    const d = await apiPost(`/api/projects/${encodeURIComponent(currentProjectId)}/sessions/reset`, {
      thread_id: currentThread,
    });
    showToast(d.ok ? `🧹 已重置 #${currentThread} 的 ${d.cleared} 个智能体会话` : "❌ " + (d.error || "重置失败"));
    refreshState(false);
  } catch (e) {
    showToast("❌ 重置异常: " + String(e));
  }
}

async function cancelRun(runId) {
  try {
    const d = await apiPost(`/api/runs/${encodeURIComponent(runId)}/cancel`);
    showToast(d.ok ? (d.was_queued ? "🗑️ 已移出排队队列" : "⏹️ 已强制终止进程树") : "❌ " + (d.error || ""));
    refreshState(false);
  } catch (e) {
    showToast("❌ 取消异常: " + String(e));
  }
}

async function stopAllProjectWorkers() {
  if (!currentProjectId || !confirm("确定关闭当前项目自动接力并停止全部运行与排队任务？")) return;
  try {
    const d = await apiPost(`/api/projects/${encodeURIComponent(currentProjectId)}/stop-all`);
    showToast(d.ok ? `⏹️ 已急停 ${d.killed.length} 个任务` : "❌ " + (d.error || "急停失败"));
    refreshState(true);
  } catch (e) {
    showToast("❌ 急停异常: " + String(e));
  }
}

function toggleNewBeadForm() {
  const el = document.getElementById("newBeadCard");
  el.style.display = el.style.display === "none" ? "block" : "none";
}

function setBeadFilter(f) {
  beadFilter = f;
  document.querySelectorAll(".filter-btn").forEach(b => b.classList.toggle("active", b.dataset.bf === f));
  renderBeads();
}

async function createBead() {
  const title = document.getElementById("bdTitle").value.trim();
  const description = document.getElementById("bdDesc").value.trim();
  const assignee = document.getElementById("bdAssignee").value;
  if (!title) { showToast("请输入任务标题"); return; }
  try {
    const d = await apiPost(`/api/projects/${encodeURIComponent(currentProjectId)}/beads/create`, {
      title,
      description,
      assignee,
    });
    if (d.ok) {
      document.getElementById("bdTitle").value = "";
      document.getElementById("bdDesc").value = "";
      document.getElementById("newBeadCard").style.display = "none";
      showToast("✅ 任务已创建");
      refreshState(true);
    } else {
      showToast("❌ " + (d.error || ""));
    }
  } catch (e) {
    showToast("❌ 创建异常: " + String(e));
  }
}

async function beadAction(id, action) {
  try {
    const d = await apiPost(`/api/projects/${encodeURIComponent(currentProjectId)}/beads/action`, { id, action });
    showToast(d.ok ? `✅ ${id}: ${action}` : "❌ " + (d.error || ""));
    refreshState(true);
  } catch (e) {
    showToast("❌ 操作异常: " + String(e));
  }
}

function prefillTaskPrompt(taskId, assignee, title) {
  const valid = ["workbuddy-pm", "codex-dev", "antigravity-arch"].includes(assignee) ? [assignee] : ["antigravity-arch"];
  setSelectedTargets(valid);
  const el = document.getElementById("chatInput");
  el.value = `请运行 bd show ${taskId} 推进任务「${title}」，按 AGENTS.md 完成后汇报交付物与验证结果，并用 NEXT_HANDOFF: 交接下一环。`;
  el.focus();
  showToast(`📝 已填入 ${taskId} 指令`);
}

function switchTab(tab) {
  const map = { beads: "Beads", docs: "Docs", wt: "Wt", runs: "Runs" };
  Object.keys(map).forEach(t => {
    const cap = map[t];
    document.getElementById("tab" + cap).classList.toggle("active", t === tab);
    document.getElementById("panel" + cap).style.display = t === tab ? "block" : "none";
  });
  if (tab === "docs") loadProjectDocs();
}

/* ---------- Project Docs Browser & File Preview Modal ---------- */

async function loadProjectDocs() {
  if (!currentProjectId) return;
  try {
    const d = await apiGet(`/api/projects/${encodeURIComponent(currentProjectId)}/files`);
    if (d.ok) {
      projectDocsCache = d.files || [];
      renderDocsList();
    }
  } catch (e) {
    console.error(e);
  }
}

function renderDocsList() {
  const el = document.getElementById("docsList");
  if (!el) return;
  const kw = (document.getElementById("docSearchInput").value || "").trim().toLowerCase();
  const list = kw
    ? projectDocsCache.filter(f => (f.rel_path + " " + f.worktree).toLowerCase().includes(kw))
    : projectDocsCache;
  if (!list.length) {
    el.innerHTML = `<div style="color:var(--muted); text-align:center; padding:24px;">暂无匹配文档</div>`;
    return;
  }
  el.innerHTML = list.map(f => {
    const kb = f.size >= 1024 ? (f.size / 1024).toFixed(1) + " KB" : f.size + " B";
    return `
      <div class="card" style="cursor:pointer;" data-action="open-file" data-path="${escapeHtml(f.rel_path)}" data-wt="${escapeHtml(f.worktree)}">
        <div class="card-title">
          <span style="overflow:hidden; text-overflow:ellipsis; white-space:nowrap;">📄 ${escapeHtml(f.name)}</span>
          <span class="badge">${escapeHtml(f.worktree)}</span>
        </div>
        <div class="mono" style="margin-top:3px; overflow:hidden; text-overflow:ellipsis; white-space:nowrap;">${escapeHtml(f.rel_path)} · ${kb}</div>
      </div>
    `;
  }).join("");
}

function parseCsvRows(text, delim = ",") {
  const rows = [];
  let row = [], cell = "", inQuotes = false;
  for (let i = 0; i < text.length; i++) {
    const ch = text[i];
    if (inQuotes) {
      if (ch === '"' && text[i + 1] === '"') { cell += '"'; i++; }
      else if (ch === '"') { inQuotes = false; }
      else { cell += ch; }
    } else {
      if (ch === '"') { inQuotes = true; }
      else if (ch === delim) { row.push(cell); cell = ""; }
      else if (ch === "\n") { row.push(cell.replace(/\r$/, "")); rows.push(row); row = []; cell = ""; }
      else { cell += ch; }
    }
  }
  if (cell.length || row.length) { row.push(cell.replace(/\r$/, "")); rows.push(row); }
  return rows.filter(r => r.some(c => c.trim() !== ""));
}

async function openFileModal(filePath, wt = "auto") {
  if (!currentProjectId || !filePath) return;
  fileShowRaw = false;
  document.getElementById("fileModal").classList.add("open");
  document.getElementById("fileModalTitle").textContent = `📄 加载中: ${filePath}`;
  document.getElementById("fileModalWts").innerHTML = "";
  document.getElementById("fileModalMeta").textContent = "";
  document.getElementById("fileModalBody").innerHTML = `<div style="color:var(--muted); padding:24px;">正在从项目工作区读取文件...</div>`;

  try {
    const url = `/api/projects/${encodeURIComponent(currentProjectId)}/file?path=${encodeURIComponent(filePath)}&wt=${encodeURIComponent(wt)}`;
    const r = await fetch(url);
    const d = await r.json();
    if (!d.ok) {
      currentFileData = null;
      document.getElementById("fileModalTitle").textContent = `⚠️ 无法预览: ${filePath}`;
      document.getElementById("fileModalBody").innerHTML = `<div style="color:#fda4af; padding:16px;">${escapeHtml(d.error || "文件不存在")}</div>`;
      document.getElementById("fileViewToggleBtn").style.display = "none";
      return;
    }
    currentFileData = d;
    renderFileModal();
  } catch (e) {
    document.getElementById("fileModalBody").innerHTML = `<div style="color:#fda4af; padding:16px;">读取异常: ${escapeHtml(String(e))}</div>`;
  }
}

function renderFileModal() {
  const d = currentFileData;
  if (!d) return;
  document.getElementById("fileModalTitle").textContent = `📄 ${d.rel_path}`;
  const kb = d.size >= 1024 ? (d.size / 1024).toFixed(1) + " KB" : d.size + " B";
  document.getElementById("fileModalMeta").textContent = `${d.abs_path}  ·  ${kb}${d.truncated ? "（文件超过 1 MB，已截断预览）" : ""}`;

  const wts = d.available_worktrees || [d.worktree];
  document.getElementById("fileModalWts").innerHTML = wts.map(w => `
    <button class="wt-pill ${w === d.worktree ? "active" : ""}" data-action="open-file" data-path="${escapeHtml(d.rel_path)}" data-wt="${escapeHtml(w)}">${escapeHtml(w)}</button>
  `).join("");

  const toggleBtn = document.getElementById("fileViewToggleBtn");
  const canRichRender = ["markdown", "csv", "json"].includes(d.kind);
  toggleBtn.style.display = canRichRender ? "inline-block" : "none";
  toggleBtn.textContent = fileShowRaw ? "渲染视图" : "查看原文";

  const copyBtn = document.getElementById("fileCopyBtn");
  if (copyBtn) copyBtn.textContent = d.kind === "image" ? "📋 复制路径" : "📋 复制全文";

  const body = document.getElementById("fileModalBody");
  if (d.kind === "image") {
    const safeUri = typeof d.data_uri === "string" && d.data_uri.startsWith("data:image/") ? d.data_uri : "";
    body.innerHTML = safeUri ? `<img src="${escapeHtml(safeUri)}" alt="${escapeHtml(d.rel_path)}" />` : `<div style="color:#fda4af;">非法图片数据</div>`;
    return;
  }
  if (fileShowRaw || d.kind === "code") {
    body.innerHTML = `<pre style="background:transparent; border:none; padding:0;">${escapeHtml(d.content)}</pre>`;
    return;
  }
  if (d.kind === "markdown") {
    body.innerHTML = `<div class="md-body">${renderMarkdown(d.content)}</div>`;
    return;
  }
  if (d.kind === "json") {
    let pretty = d.content;
    try { pretty = JSON.stringify(JSON.parse(d.content), null, 2); } catch {}
    body.innerHTML = `<pre style="background:transparent; border:none; padding:0;">${escapeHtml(pretty)}</pre>`;
    return;
  }
  if (d.kind === "csv") {
    const delim = d.ext === ".tsv" ? "\t" : ",";
    const rows = parseCsvRows(d.content, delim);
    if (!rows.length) {
      body.innerHTML = `<div style="color:var(--muted);">空表格</div>`;
      return;
    }
    const headers = rows[0];
    const dataRows = rows.slice(1, 501);
    let html = `<div class="md-body"><div class="table-wrap"><table><thead><tr>` + headers.map(h => `<th>${escapeHtml(h)}</th>`).join("") + `</tr></thead><tbody>`;
    for (const r of dataRows) {
      html += `<tr>` + headers.map((_, idx) => `<td>${escapeHtml(r[idx] || "")}</td>`).join("") + `</tr>`;
    }
    html += `</tbody></table></div>` + (rows.length > 501 ? `<div class="mono" style="margin-top:8px;">仅预览前 500 行（共 ${rows.length - 1} 行）</div>` : "") + `</div>`;
    body.innerHTML = html;
  }
}

function toggleFileRawView() {
  fileShowRaw = !fileShowRaw;
  renderFileModal();
}

function closeFileModal() {
  document.getElementById("fileModal").classList.remove("open");
}

function copyFileContent() {
  if (!currentFileData) return;
  if (currentFileData.kind === "image") {
    navigator.clipboard.writeText(currentFileData.abs_path || currentFileData.rel_path || "").then(() => showToast("📋 图片路径已复制"));
    return;
  }
  navigator.clipboard.writeText(currentFileData.content || "").then(() => showToast("📋 文件全文已复制"));
}

/* Project Modal */
function openProjectModal() { document.getElementById("projectModal").classList.add("open"); }
function closeProjectModal() { document.getElementById("projectModal").classList.remove("open"); }
function switchPmTab(tab) {
  document.getElementById("pmTabImport").classList.toggle("active", tab === "import");
  document.getElementById("pmTabCreate").classList.toggle("active", tab === "create");
  document.getElementById("pmBodyImport").style.display = tab === "import" ? "flex" : "none";
  document.getElementById("pmBodyCreate").style.display = tab === "create" ? "flex" : "none";
}

async function submitImportProject() {
  const repo_path = document.getElementById("impRepoPath").value.trim();
  const name = document.getElementById("impName").value.trim();
  const preset = document.getElementById("impPreset").value || "software_dev";
  const ensure_mail = document.getElementById("impEnsureMail").checked;
  if (!repo_path) { showToast("请填写本地项目路径"); return; }
  try {
    const d = await apiPost("/api/projects/import", { repo_path, name, preset, ensure_mail });
    if (!d.ok) { showToast("❌ " + (d.error || "")); return; }
    closeProjectModal();
    showToast(`✅ 已导入项目 ${d.project.name}`);
    await loadMeta(d.project.id);
  } catch (e) {
    showToast("❌ 导入异常: " + String(e));
  }
}

async function submitCreateProject() {
  const name = document.getElementById("crtName").value.trim();
  const parent_dir = document.getElementById("crtParent").value.trim();
  const preset = document.getElementById("crtPreset").value || "software_dev";
  const lightweight = document.getElementById("crtLightweight").checked;
  if (!name) { showToast("请填写项目名称"); return; }
  const btn = document.getElementById("crtSubmitBtn");
  btn.disabled = true;
  btn.textContent = "创建中...";
  try {
    const d = await apiPost("/api/projects/create", { name, parent_dir, preset, lightweight });
    if (!d.ok) { showToast("❌ " + (d.error || "")); return; }
    closeProjectModal();
    showToast(`🎉 已新建项目 ${d.project.name}`);
    await loadMeta(d.project.id);
  } catch (e) {
    showToast("❌ 创建异常: " + String(e));
  } finally {
    btn.disabled = false;
    btn.textContent = "一键创建并切换";
  }
}

/* Live Log Modal */
async function openLogModal(runId) {
  viewingRunId = runId;
  document.getElementById("logModal").classList.add("open");
  await fetchLogModal();
  if (logPollTimer) clearInterval(logPollTimer);
  logPollTimer = setInterval(fetchLogModal, 2000);
}

async function fetchLogModal() {
  if (!viewingRunId) return;
  try {
    const d = await apiGet(`/api/runs/${encodeURIComponent(viewingRunId)}/log`);
    if (!d.ok) return;
    const run = d.run;
    document.getElementById("logModalTitle").textContent = `📜 ${run.agent} · #${run.thread_id} · ${run.status} (${run.run_id})`;
    const body = document.getElementById("logModalBody");
    const atBottom = (body.scrollHeight - body.scrollTop - body.clientHeight) < 60;
    body.textContent = (run.command_preview ? `$ ${run.command_preview}\n${"=".repeat(60)}\n` : "") + (run.full_log || run.output_tail || "(暂无输出)");
    if (atBottom) body.scrollTop = body.scrollHeight;
    if (run.status !== "running" && run.status !== "queued" && logPollTimer) {
      clearInterval(logPollTimer);
      logPollTimer = null;
    }
  } catch (e) {
    console.error(e);
  }
}

function closeLogModal() {
  document.getElementById("logModal").classList.remove("open");
  viewingRunId = null;
  if (logPollTimer) { clearInterval(logPollTimer); logPollTimer = null; }
}

function copyLogModal() {
  navigator.clipboard.writeText(document.getElementById("logModalBody").textContent || "").then(() => showToast("📋 完整日志已复制"));
}

/* Diff Modal */
async function showDiff(wtName) {
  try {
    const d = await apiGet(`/api/projects/${encodeURIComponent(currentProjectId)}/worktrees/${encodeURIComponent(wtName)}/diff`);
    document.getElementById("diffModalTitle").textContent = `Git Diff — ${wtName} (${d.path || ""})`;
    document.getElementById("diffModalBody").textContent = (d.status ? "=== STATUS ===\n" + d.status + "\n" : "") + (d.diff || d.error || "");
    document.getElementById("diffModal").classList.add("open");
  } catch (e) {
    showToast("❌ 获取 Diff 失败: " + String(e));
  }
}
function closeDiff() { document.getElementById("diffModal").classList.remove("open"); }

/* Feishu Remote Control Modal */
function renderFeishuTopBtn(fs) {
  const btn = document.getElementById("feishuBtn");
  if (!btn || !fs) return;
  if (fs.connected) {
    btn.textContent = "📱 飞书 ●";
    btn.style.borderColor = "rgba(16,185,129,.55)";
    btn.style.color = "#6ee7b7";
  } else if (fs.enabled) {
    btn.textContent = "📱 飞书 (连线中)";
    btn.style.borderColor = "rgba(245,158,11,.55)";
    btn.style.color = "#fcd34d";
  } else {
    btn.textContent = "📱 飞书";
    btn.style.borderColor = "";
    btn.style.color = "";
  }
}

async function openFeishuModal() {
  document.getElementById("feishuModal").classList.add("open");
  await refreshFeishuStatus(true);
}

function closeFeishuModal() {
  document.getElementById("feishuModal").classList.remove("open");
}

async function refreshFeishuStatus(fillInputs = false) {
  try {
    const r = await fetch("/api/feishu/status");
    const fs = await r.json();
    renderFeishuTopBtn(fs);
    const badge = document.getElementById("fsStatusBadge");
    badge.className = "pill " + (fs.connected ? "ok" : (fs.enabled ? "warn" : ""));
    badge.textContent = fs.status_text || (fs.connected ? "● 已连接" : "未启用");

    const errBox = document.getElementById("fsErrorBox");
    if (fs.last_error) {
      errBox.style.display = "block";
      errBox.textContent = "最近错误：" + fs.last_error;
    } else {
      errBox.style.display = "none";
    }

    const bindBox = document.getElementById("fsBindCodeBox");
    if (bindBox) {
      if (!fs.allowed_open_id && fs.bind_code) {
        bindBox.style.display = "block";
        bindBox.innerHTML = `🔑 一次性安全绑定码：<code>/bind ${escapeHtml(fs.bind_code)}</code>（约 ${Math.max(1, Math.ceil((fs.bind_code_ttl || 600) / 60))} 分钟内有效，防止同租户他人抢注）`;
      } else {
        bindBox.style.display = "none";
      }
    }

    if (fillInputs) {
      document.getElementById("fsEnabled").checked = !!fs.enabled;
      document.getElementById("fsAppId").value = fs.app_id || "";
      const secEl = document.getElementById("fsAppSecret");
      secEl.value = "";
      secEl.placeholder = fs.has_secret ? "已安全保存（留空则保持不变）" : "输入 App Secret";
      document.getElementById("fsOpenId").value = fs.allowed_open_id || "";
      document.getElementById("fsNotifyInterrupt").checked = fs.notify_on_interrupt !== false;
      document.getElementById("fsNotifyComplete").checked = fs.notify_on_complete !== false;
    } else if (fs.allowed_open_id && !document.getElementById("fsOpenId").value) {
      document.getElementById("fsOpenId").value = fs.allowed_open_id;
    }
  } catch (e) {
    console.error(e);
  }
}

async function saveFeishuConfig() {
  const btn = document.getElementById("fsSaveBtn");
  btn.disabled = true;
  btn.textContent = "连接中...";
  try {
    const payload = {
      enabled: document.getElementById("fsEnabled").checked,
      app_id: document.getElementById("fsAppId").value.trim(),
      app_secret: document.getElementById("fsAppSecret").value.trim(),
      allowed_open_id: document.getElementById("fsOpenId").value.trim(),
      notify_on_interrupt: document.getElementById("fsNotifyInterrupt").checked,
      notify_on_complete: document.getElementById("fsNotifyComplete").checked,
    };
    const d = await apiPost("/api/feishu/config", payload);
    if (d.error && !d.ok) { showToast("❌ " + d.error); return; }
    renderFeishuTopBtn(d);
    document.getElementById("fsAppSecret").value = "";
    showToast(d.enabled ? "⏳ 配置已保存，正在建立飞书长连接..." : "✅ 已保存并停用飞书连接");
    setTimeout(() => refreshFeishuStatus(false), 2200);
    setTimeout(() => refreshFeishuStatus(false), 5000);
  } catch (e) {
    showToast("❌ 保存异常: " + String(e));
  } finally {
    btn.disabled = false;
    btn.textContent = "💾 保存并连接";
  }
}

async function testFeishuPush() {
  try {
    const d = await apiPost("/api/feishu/test");
    showToast(d.ok ? "✅ 测试卡片已发往你的飞书！" : "❌ " + (d.error || "发送失败"));
  } catch (e) {
    showToast("❌ 发送异常: " + String(e));
  }
}

/* Safe Delegated Click Handler (replaces inline onclick string interpolation) */
document.addEventListener("click", (e) => {
  const target = e.target.closest("[data-action]");
  if (!target) return;
  const action = target.dataset.action;
  if (action === "open-file") {
    e.preventDefault();
    openFileModal(target.dataset.path || "", target.dataset.wt || "auto");
  } else if (action === "select-thread") {
    selectThread(target.dataset.thread || "room-main");
  } else if (action === "open-log") {
    openLogModal(target.dataset.run || "");
  } else if (action === "cancel-run") {
    cancelRun(target.dataset.run || "");
  } else if (action === "show-diff") {
    showDiff(target.dataset.wt || "main");
  } else if (action === "prefill-task") {
    prefillTaskPrompt(target.dataset.id || "", target.dataset.assignee || "", target.dataset.title || "");
  } else if (action === "bead-close") {
    beadAction(target.dataset.id || "", "close");
  } else if (action === "apply-suggestion") {
    applySuggestion(parseInt(target.dataset.idx || "0", 10));
  } else if (action === "clear-msg-search") {
    const searchEl = document.getElementById("msgSearchInput");
    if (searchEl) searchEl.value = "";
    lastMsgSignature = "";
    renderAll();
  }
});

/* Event Bindings */
document.getElementById("projectSelect").addEventListener("change", (e) => switchProject(e.target.value));
document.getElementById("toggleCfgBtn").onclick = () => document.getElementById("configStrip").classList.toggle("collapsed");
document.getElementById("msgSearchInput").addEventListener("input", (e) => {
  if (e.target.readOnly) { e.target.value = ""; return; }
  lastMsgSignature = "";
  renderAll();
});
document.getElementById("docSearchInput").addEventListener("input", (e) => {
  if (e.target.readOnly) { e.target.value = ""; return; }
  renderDocsList();
});
document.getElementById("chatInput").addEventListener("keydown", (e) => {
  if (e.key === "Enter" && (e.ctrlKey || e.metaKey)) { e.preventDefault(); sendChat(); }
});
["wbAuto","wbFallback","wbModel","wbEffort","wbPerm","wbCodexSandbox","wbAgyMode","cxAuto","cxFallback","cxModel","cxEffort","cxSandbox","cxApprove","cxPerm","cxAgyMode","agAuto","agFallback","agModel","agEffort","agMode","agSandbox","agPerm","agCodexSandbox","relayEnabled","relaySessionReuse","relayFanIn","relayMaxHops","relayIdleMin","relayMaxMin"].forEach(id => {
  const el = document.getElementById(id);
  if (el) el.addEventListener("change", saveProjectConfig);
});
document.getElementById("wbEngine").addEventListener("change", () => onSlotEngineChange("wb"));
document.getElementById("cxEngine").addEventListener("change", () => onSlotEngineChange("cx"));
document.getElementById("agEngine").addEventListener("change", () => onSlotEngineChange("ag"));
["wbRoleName","wbRolePrompt","cxRoleName","cxRolePrompt","agRoleName","agRolePrompt"].forEach(id => {
  const el = document.getElementById(id);
  if (!el) return;
  el.addEventListener("input", () => dirtyRoleFields.add(id));
  el.addEventListener("change", saveProjectConfig);
});

(async function boot() {
  // Guard against browser password-manager autofill populating search boxes before user focus
  ["msgSearchInput", "docSearchInput"].forEach(id => {
    const el = document.getElementById(id);
    if (el) el.value = "";
  });
  await loadMeta();
  // Lightweight fallback sync every 6s (SSE handles immediate events)
  setInterval(() => refreshState(false), 6000);
})();
