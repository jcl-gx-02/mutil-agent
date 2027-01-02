# Agent Hub (Multi-Agent Collaboration Control Center)

一个零外部 Python 依赖、支持多项目切换的本地 **多智能体协同工作台**，用于把多个异构 AI 智能体（**WorkBuddy / CodeBuddy + OpenAI Codex + Google Antigravity**）组织成一支具备物理隔离、任务依赖图、自动接力与防死循环护栏的工程团队。

---

## 架构总览

```mermaid
flowchart LR
    Human["人类总控 (Browser SPA :18800)"] <--> Hub["Agent Hub v3 (server.py + SQLite + SSE)"]
    Hub <--> Mail["MCP Agent Mail (:8765 Streamable HTTP)"]
    Hub <--> Beads["Beads (bd / 嵌入式 Dolt 任务依赖图)"]
    Hub --> WB["WorkBuddy / CodeBuddy CLI\n主仓 docs/ data/ reports/"]
    Hub --> CX["OpenAI Codex CLI\nWorktree: agent/codex"]
    Hub --> AG["Google Antigravity CLI (agy)\nWorktree: agent/antigravity"]
    WB <--> Mail
    CX <--> Mail
    AG <--> Mail
```

### 核心设计原则（v3.4.1）
1. **高效上下文与会话复用（v3.2–v3.4.1）**：
   - **CLI 会话复用与自动轮换（Session Reuse & Auto-Rotation）**：按 `(project, thread, agent)` 持久化引擎隔离的会话 ID（`codex exec resume` / `agy --resume` / `codebuddy --resume --resume-create-missing`），返工轮次发送增量 Delta Prompt，失效自动冷启动回退，达到轮次/步数/Token 阈值自动轮换；
   - **逻辑席位与 CLI 引擎热解耦 + 额度自动顶班（v3.3）**：三个协作席位可随时热切换底层引擎（`codebuddy` / `codex` / `agy`），配置备用引擎后遇限流/额度不足自动原地顶班；
   - **飞书长连接手机双向遥控（v3.4，可选 `lark-oapi`）**：零公网 IP 实时推送中断/完成卡片，支持一次性 6 位验证码安全绑定（`/bind <验证码>`）及手机端 `1/2/3` 续跑、`/switch` 热切引擎、`/stop` 急停、`/status` 查状态与 `@wb/@cx/@ag/@all` 远程派发；
   - **首尾智能上下文窗口 + 并行扇出/自动汇聚屏障（Fan-out / Fan-in）**：同一波次并行派发多端任务时等全部成员完工再统一交接下游，并保留波次内成员互交接意图；
   - **跨 Worktree 只读挂载 + 流式步骤进度**：3-Worktree 模式下自动透传 `--add-dir`，`agy` 接入 `--output-format stream-json` 实时展示执行步骤与连续网络错误熔断。
2. **引擎与角色彻底解耦（项目级角色模板 + 自定义 Prompt）**：
   - 平台层只保留极简的协作基础设施协议（防双写、`NEXT_HANDOFF:` 自动接力与防死循环护栏），**不再写死软件研发角色**；
   - 每个项目独立配置角色模板与各端系统提示词，内置 **4 套开箱即用场景**：
     - 💻 **软件工程研发**（产品文档 / 独立分支编码 / 架构审查，配合 3 个 Git Worktree + Beads）
     - 🧠 **多模型专家会诊 / 方案辩论**（主方案专家 / 红队质疑专家 / 综合裁决官）
     - 📊 **深度调研与报告团队**（资料整理 / 定量分析 / 主编核查）
     - 🕊️ **自由协作模式**（无固定岗位与目录约束）
   - 非代码任务支持 **轻量协作模式**（单共享目录，不强建 3 个 Worktree 与 Beads）。
2. **Git Worktree 物理隔离（研发模式）**：三个智能体各占独立工作目录与分支（`main` 文档区 / `agent/codex` / `agent/antigravity`），从物理层消除代码并发覆写冲突，严禁智能体直推 `main`。
3. **统一通信与唯一任务真源**：所有跨端通信由 `mcp_agent_mail_rust` 承载，任务拆解与依赖状态沉淀在 `beads`（`bd` 嵌入式 Dolt 数据库，跨 Worktree 自动共享）。
4. **带护栏的自动接力（Auto-Relay）**：智能体通过 `NEXT_HANDOFF: @<agent>` 自动交接下一环；内置单线程接力轮次上限、同智能体队列去重合并、开跑延迟拉取最新上下文、静默/总时长双超时保护及一键急停。
5. **中断可恢复（Smart Resume Suggester）**：遇到超时、异常或护栏暂停时，自动综合最近群聊、终端尾日志、Beads 任务状态与未提交改动，给出可一键回填对话框的续跑建议（支持即时研判与可选 AI 深度研判）。
6. **开箱即用的多项目与文档渲染**：顶栏自由切换多项目、一键新建项目；内置安全只读文件预览器，直接渲染对话中的 Markdown（含 GFM 表格）、CSV 数据表、JSON、源码与图片。

---

## 前置依赖

- **Git**（支持 `git worktree`）与 **Python 3.10+**（核心完全基于标准库；如需启用飞书手机遥控，可选安装 `pip install lark-oapi`）
- **[mcp_agent_mail_rust](https://github.com/Dicklesworthstone/mcp_agent_mail_rust)**（提供 `am` Streamable HTTP MCP 服务）
- **[beads (`bd`)](https://github.com/gastownhall/beads)**（提供嵌入式 Dolt 任务依赖图）
- 按需安装参与协作的智能体 CLI（均会自动探测本机可用模型与权限配置）：
  - **OpenAI Codex CLI**：`npm install -g @openai/codex`
  - **Google Antigravity CLI**：`agy`
  - **Tencent CodeBuddy CLI**（WorkBuddy 底层引擎）：`npm install -g @tencent-ai/codebuddy-code`

---

## 快速开始（Windows PowerShell）

1. **克隆仓库**
   ```powershell
   git clone https://github.com/jcl-gx-02/mutil-agent.git
   cd mutil-agent
   ```

2. **一键启动（自动生成本地 Token、拉起 Agent Mail `:8765` 与 Agent Hub `:18800`）**
   ```powershell
   powershell -ExecutionPolicy Bypass -File .\scripts\start-hub-v3.ps1 -OpenUI
   ```
   > 首次启动时，`scripts/start-agent-mail.ps1` 会自动生成 64 位随机 Bearer Token 保存到 `data/.agent-mail.token`（已加入 `.gitignore`，绝不入库）并同步至用户环境变量 `AGENT_MAIL_BEARER_TOKEN`。

3. **创建或导入项目**
   - 打开浏览器访问 `http://127.0.0.1:18800`。
   - 点击左上角 **`+ 项目`**：
     - **一键新建项目**：输入项目名与父目录，自动完成 `git init`、`bd init`、创建 `docs/` `data/` `reports/`、生成 `AGENTS.md` 与 `.codex/config.toml`、创建 `agent/codex` 与 `agent/antigravity` 两个隔离 Worktree，并在 Agent Mail 完成注册。
     - **导入已有项目**：填写已有本地项目路径，自动探测同级 Worktree。

---

## 安全说明

- 默认仅绑定 `127.0.0.1` 回环地址，并强制校验 `Host`、`Origin`、`Content-Type: application/json` 与一次性随机 `X-Hub-Token`（防本地 CSRF 与 DNS Rebinding 攻击），同时输出 `X-Frame-Options: DENY`、`X-Content-Type-Options: nosniff`、`Referrer-Policy: no-referrer` 安全头。
- 本地文件预览接口严格校验解析路径位于当前项目的 Worktree 根目录内，禁止 `../` 目录穿越与通配符扩展，并强制屏蔽 `.agent-mail.token`、`.env*`、`.git/`、`.beads-credential-key`、`*.db`、`*.pem`、`*.key`、`.npmrc`、`id_rsa` 等敏感文件。
- 飞书手机遥控采用「单人管理员白名单 + 电脑端一次性 6 位安全绑定码（`/bind <验证码>`）」双重防护，避免同租户他人抢注。
- 运行时数据库 `data/hub.db` 与 `data/.agent-mail.token` 均在 `.gitignore` 中忽略。

## 运行测试与质量门禁

```powershell
# 仅运行零外部依赖单元测试
python -m unittest discover -s tests -v

# 运行完整本地质量门禁（单测 + JS 语法 + Ruff + Mypy + Bandit；可加 -WithOCR 联动阿里 Open Code Review）
powershell -ExecutionPolicy Bypass -File .\scripts\check.ps1
```

---

## 项目结构

```text
.
├── server.py                  # HTTP REST API + CSRF/Host 安全护栏 + SSE 实时事件推送服务端
├── workers.py                 # 调度引擎：队列合并、延迟上下文绑定、双超时、自动接力、引擎热切与续跑建议
├── feishu_bot.py              # 飞书 WebSocket 长连接双向遥控与里程碑告警（可选 lark-oapi）
├── project_ops.py             # 多项目向导、Beads/Worktree 操作、动态模型探测、安全只读文件预览
├── mail_client.py             # mcp_agent_mail Streamable HTTP 客户端（按 Token 隔离会话 + 并发拉取）
├── db.py                      # SQLite (WAL) 持久化层（带 Schema 版本迁移、原子接力计数与日志留存清理）
├── tests/
│   └── test_hub_core.py       # 零外部依赖核心单元测试与 HTTP 安全集成测试
├── static/
│   ├── index.html             # 三栏式多项目交互界面
│   ├── style.css              # 深色主题与 Markdown/表格/弹窗样式
│   └── app.js                 # GFM 渲染器、事件委托防 XSS、文件预览器、SSE 客户端与交互逻辑
├── scripts/
│   ├── start-agent-mail.ps1   # Agent Mail 服务启动脚本（含首次自动生成 Token）
│   ├── start-hub-v3.ps1       # 一键启动脚本（健康探测轮询、后台守护与自动拉起浏览器）
│   ├── start-hub.bat          # Windows 双击启动入口
│   ├── stop-hub.ps1           # 优雅停机脚本（先经 /api/system/shutdown 清理子 CLI 进程树与 WAL）
│   ├── stop-hub.bat           # Windows 一键优雅停止入口
│   └── check.ps1              # 本地全套代码质量与安全门禁脚本
├── .github/workflows/ci.yml   # GitHub Actions CI（单测 + Ruff + Mypy + Bandit + JS 校验）
├── LICENSE                    # MIT License
└── README.md
```

---

## Open-Source References & Acknowledgements / 开源引用与致谢

本项目站在多个优秀开源项目与开放标准的肩膀上构建，特此向原作者与开源社区致以诚挚感谢：

- **[Dicklesworthstone/mcp_agent_mail_rust](https://github.com/Dicklesworthstone/mcp_agent_mail_rust)**（Jeffrey Emanuel / `@Dicklesworthstone`）
  提供高性能 Rust 实现的 Streamable HTTP MCP 智能体邮箱、线程归档与文件/资源租约中枢。
- **[gastownhall/beads](https://github.com/gastownhall/beads)**（Steve Yegge & GasTown Hall 贡献者）
  提供 Agent-Native 的任务依赖图追踪系统（`bd`），赋予多智能体持久化的结构化任务记忆与防重复认领能力。
- **[Model Context Protocol (MCP)](https://modelcontextprotocol.io/)**
  提供标准化的工具与上下文互通协议，使异构智能体能够无缝接入同一协作中枢。
- **[Dolt](https://github.com/dolthub/dolt)**
  为 Beads 提供嵌入式版本化 SQL 数据库引擎。
- **智能体 CLI 与基础生态致谢**
  - [OpenAI Codex CLI](https://github.com/openai/codex)（`@openai/codex`）
  - Google Antigravity CLI（`agy`）
  - Tencent CodeBuddy CLI（`@tencent-ai/codebuddy-code`）& WorkBuddy
  - [Git](https://git-scm.com/)（`git worktree` 物理隔离机制）与 Python 标准库（`sqlite3`、`http.server`）

---

## License

Released under the [MIT License](./LICENSE). Copyright © 2026 **Jiang chenglong**.
