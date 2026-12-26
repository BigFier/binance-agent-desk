<p align="center">
  <img src="docs/assets/hero-banner.jpg" alt="Binance Agent Desk — 面向 AI 交易 Agent 的币安风控执行终端与 MCP 服务器" width="100%" />
</p>

<h1 align="center">Binance Agent Desk</h1>

<p align="center">
  <strong>面向 AI Agent 的币安 U 本位合约风控执行终端、本地 WebSocket 实时驾驶舱与标准 MCP 服务器。</strong>
</p>

<p align="center">
  <a href="README.md">English</a> ·
  <a href="https://bigfier.github.io/binance-agent-desk/">产品介绍页</a> ·
  <a href="docs/ARCHITECTURE_CN.md">系统架构</a> ·
  <a href="docs/AGENT_ADAPTERS_CN.md">Agent 与 MCP 接入指南</a> ·
  <a href="SECURITY.md">安全与免责声明</a>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/python-3.11%2B-3776ab?style=flat-square&logo=python&logoColor=white" alt="Python 3.11+" />
  <img src="https://img.shields.io/badge/MCP-JSON--RPC%202.0-5ab38d?style=flat-square" alt="MCP Native" />
  <img src="https://img.shields.io/badge/默认安全-只读模式%20%2B%20测试网-d4a964?style=flat-square" alt="默认安全" />
  <img src="https://img.shields.io/badge/license-MIT-6da9cf?style=flat-square" alt="MIT License" />
</p>

---

## 为什么做这个项目

让大模型直接调用交易所接口下实盘单，最常见的事故往往不是行情看错，而是工程失控：手数算错、忘记挂硬止损、网络超时重试造成重复开单、拿着过时缓存价格分析，或者被隐性打分提示词诱导频繁交易。

**Binance Agent Desk** 作为确定性的风控、观测与执行中间层，卡在 AI Agent 与币安 U 本位合约之间：

- **默认只读安全起步**：出厂配置硬锁定 `BINANCE_TESTNET=true` 与 `ALLOW_TRADING=false`（只读观测 + 预演计划），绝不在未确认前触碰真实资金。
- **零外部重依赖的标准 MCP Server (`desk-mcp`) + CLI (`desk`)**：开箱即用适配 **Claude Code**、**Claude Desktop**、**Cursor**、**Codex**、**Antigravity** 及任何标准 JSON-RPC 2.0 MCP 客户端。
- **写死在代码层的物理硬护栏**：强制交易所端硬止损（`STOP_MARKET closePosition=True`）、单笔名义上限、杠杆硬顶、日回撤熔断、板块相关性互斥、纯 Maker `GTX` 挂单优先与 3 秒成交守护。
- **纯客观事实层（Facts Layer）**：向 Agent 提供原始多周期结构、盘口点差、持仓量（OI）变化与真实资金费率，剥离隐性方向评分引导，保留模型独立判断。
- **决策前记录卡与成交级分账**：开仓或观望前锁定 `LONG / SHORT / WAIT` 三假设记录卡；下单前自动核对参数一致性；复盘严格拆分 `AI / USER / MIXED` 真实盈亏归因。
- **本地实时驾驶舱（`127.0.0.1:8890`）**：单进程常驻 WebSocket 看板，支持交互式 K 线画线标注、持仓保护体检、SQLite WAL 自动备份与恢复、以及本地 4 态单硬损退出引擎（`INIT -> HALF_RISK -> BE -> CHANDELIER`）。

<p align="center">
  <img src="docs/assets/cockpit-showcase.jpg" alt="Binance Agent Desk 本地实时驾驶舱界面" width="100%" />
</p>

---

## 60 秒一键安装

### 1. 一键部署脚本

**Windows (PowerShell)：**
```powershell
git clone https://github.com/BigFier/binance-agent-desk.git
cd binance-agent-desk
powershell -ExecutionPolicy Bypass -File .\install.ps1
```

**macOS / Linux：**
```bash
git clone https://github.com/BigFier/binance-agent-desk.git
cd binance-agent-desk
chmod +x install.sh && ./install.sh
```

脚本会自动完成：创建独立 `.venv` 虚拟环境 → 安装全部依赖与 `desk` / `desk-mcp` 命令 → 生成主流 AI Agent 适配配置 → 启动交互式 **`desk setup`** 配置向导。

### 2. 配置 API 与启动看板

```bash
# 随时重跑交互式配置向导（测试网/实盘、API 密钥、代理自动探测、硬风控阈值）
desk setup

# 检查网络、代理、时钟偏移与 API 权限
desk doctor

# 启动本地 WebSocket 实时驾驶舱（浏览器打开 http://127.0.0.1:8890）
desk cockpit --host 127.0.0.1 --port 8890
```

> **安全红线**：配置币安 API 时**严禁勾选提现权限**，并强烈建议绑定本机 IP；首次联调请保持测试网（`BINANCE_TESTNET=true`）与只读模式（`ALLOW_TRADING=false`）。

---

## 主流 AI Agent 一键适配

执行一条命令即可把本机 `.venv` 路径自动写入对应 Agent 的规则文件与 MCP 配置：

```bash
desk agent-init --target all
```

| Agent 生态 | 自动生成文件 | 接入方式 |
| :--- | :--- | :--- |
| **Claude Code** | `CLAUDE.md`、`.mcp.json` | 原生 stdio MCP (`desk-mcp`) + CLI |
| **Cursor** | `.cursor/rules/binance-agent-desk.mdc`、`.cursor/mcp.json` | 原生 stdio MCP + 规则 |
| **Codex / OpenClaw** | `AGENTS.md`、`agents/mcp.config.generated.json` | CLI + MCP |
| **Antigravity** | `.agents/rules/desk-constitution.md`、`.agents/skills/binance-agent-desk/SKILL.md` | Skills + Rules + MCP |
| **Claude Desktop / 通用 MCP** | `agents/mcp.config.generated.json` | 标准 JSON-RPC 2.0 stdio |

### 内置 MCP 工具清单 (`desk-mcp`)

| 工具名 | 权限 | 功能说明 |
| :--- | :---: | :--- |
| `desk_status` | 只读 | 快速核对净值、可用保证金、实盘持仓、活跃挂单与裸仓巡检 |
| `desk_pulse_facts` | 只读 | 拉取纯客观市场事实快照并持久化至 SQLite，返回 `snapshot_id` |
| `desk_research_structure` | 只读 | 按需查询标的 15m/1h/4h/1d EMA、ATR 与上下方结构阻力支撑 |
| `desk_research_flow` | 只读 | 按需查询盘口点差、资金费率、基差、OI 变动与多空比 |
| `desk_size_position` | 只读 | 按目标风险反算合规步进手数、保证金、预估强平价与扣费净盈亏比 |
| `desk_scorecard` | 只读 | 统计真实成交盈亏、PF、手续费磨损与 `AI / USER / MIXED` 分账 |
| `desk_cockpit_health` | 只读 | 体检本地 `:8890` WebSocket 延迟、内置守护、自动备份与 P0 队列 |
| `desk_decision_lock` | 账本 | 锁定不可篡改的 `LONG / SHORT / WAIT` 三假设决策前记录卡 |
| `desk_quick_order` | 受控执行 | 带全套物理风控与卡片一致性校验的下单入口（`ALLOW_TRADING=false` 时硬拒绝） |

详细配置示例见 [`docs/AGENT_ADAPTERS_CN.md`](docs/AGENT_ADAPTERS_CN.md)。

---

## 系统架构

<p align="center">
  <img src="docs/assets/architecture-diagram.jpg" alt="Binance Agent Desk 系统架构图" width="100%" />
</p>

| 分层 | 核心模块 | 职责 |
| :--- | :--- | :--- |
| **Agent 接入层** | `mcp_server.py`、`cli.py`、`agent_adapters.py`、`setup_wizard.py` | 标准 MCP stdio 服务、30+ 命令行子工具、交互式初始化向导 |
| **客观事实层** | `facts.py`、`pulse.py`、`research.py`、`scanner.py`、`market_calendar.py` | 去除隐性偏置的多周期事实快照、休市日历、按需微结构研究 |
| **决策与归因层** | `decision_store.py`、`attribution.py`、`forward_eval.py`、`replay_sim.py` | 三假设决策卡、参数漂移拦截、成交级分账归因与离线回放 |
| **风控与执行层** | `planner.py`、`sizing.py`、`guard_manager.py`、`exit_engine.py`、`sentinel.py` | 物理硬护栏、步进定仓、3 秒成交守护、OCO 撤单与 4 态 M2 退出引擎 |
| **本地运行底座** | `cockpit.py`、`ws_hub.py`、`state_store.py`、`desk_backup.py`、`ops_watchdog.py` | 单进程 `:8890` WebSocket 看板、SQLite WAL 事件队列与定时校验备份 |

架构细节请查阅 [`docs/ARCHITECTURE_CN.md`](docs/ARCHITECTURE_CN.md)。

---

## 常用 CLI 命令

```bash
# 账户与持仓保护核对
desk status
desk pulse --view facts --persist-snapshot

# 按需结构与筹码盘口研究
desk research structure BTCUSDT
desk research flow BTCUSDT

# 精确仓位与扣费净盈亏比计算
desk size BTCUSDT --side BUY --entry 65000 --stop 64500 --tp 66800 --risk 20 --json

# 真实成交分账与 7 天试运行观察报告
desk scorecard --days 7 --split-source --campaign
desk decision trial-report --days 7
```

---

## Docker 启动驾驶舱

```bash
cp .env.example .env
# 填入测试网或只读 API 配置
docker compose up -d
# 浏览器访问 http://127.0.0.1:8890
```

---

## 回归测试与发布隐私自检

```bash
pytest -q
python scripts/audit_release.py
```

---

## 免责声明与开源协议

加密货币永续合约具有极高的本金亏损与强制平仓风险。本项目以 [MIT 协议](LICENSE) 开源，仅用于工程架构研究与自动化工作流辅助，不构成任何投资建议；请务必妥善保管个人 API 密钥并独立承担全部交易风险。
