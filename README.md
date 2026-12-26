<p align="center">
  <img src="docs/assets/hero-banner.jpg" alt="Binance Agent Desk — AI 24小时全自动托管交易终端" width="100%" />
</p>

<h1 align="center">Binance Agent Desk</h1>

<p align="center">
  <strong>开源免费的币安合约 AI 全自动托管交易系统（带物理风控锁 + 实时可视化驾驶舱）。</strong><br />
  把 24 小时盯盘、机会扫描、仓位精算、挂单成交、云端硬止损与自动移保本，统统交给你的 AI 托管执行。
</p>

<p align="center">
  <a href="https://bigfier.github.io/binance-agent-desk/"><strong>🌐 在线产品介绍页</strong></a> ·
  <a href="README_EN.md">English</a> ·
  <a href="#-实时驾驶舱实景展示所见即所得">看真实驾驶舱</a> ·
  <a href="#-60-秒零门槛上手">60 秒一键安装</a> ·
  <a href="SECURITY.md">安全说明</a>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/定位-AI%2024h%20全自动托管交易-00e599?style=for-the-badge" alt="AI 24h Automated Custody" />
  <img src="https://img.shields.io/badge/默认安全-只读%20%2B%20模拟测试网-f0b90b?style=for-the-badge" alt="Safe Defaults" />
  <img src="https://img.shields.io/badge/支持-Claude%20%7C%20Cursor%20%7C%20Codex%20%7C%20Antigravity-2b313c?style=for-the-badge" alt="Multi-Agent Ready" />
  <img src="https://img.shields.io/badge/开源协议-MIT-6da9cf?style=for-the-badge" alt="MIT License" />
</p>

---

## 💡 它能帮你做什么？（AI 托管交易 vs 传统盯盘）

你只需要告诉 AI 你的风控底线，剩下的 **24 小时巡检、算仓位、限价埋伏、3 秒补硬止损、盈利自动移保本、平仓清理残单**，全部由系统自动接管：

| 以前：自己熬夜盯盘 / 裸问 AI | 现在：交给 **Binance Agent Desk 全自动托管** |
| :--- | :--- |
| 问 AI “现在能做多吗”，它只能看截图嘴炮，算不出精确手数和盈亏比 | **AI 定时自动扫描全市场实时盘口**，秒算精确手数、手续费占比与扣费净盈亏比 |
| 半夜熬不住睡着、忘挂止损，一根针直接爆仓清零 | **成交 3 秒内自动在币安云端挂死硬止损**，关电脑、断网照样在交易所生效 |
| 浮盈没盯住全回吐，或者平仓后忘撤止盈止损残留孤儿单 | **本地 8890 托管引擎 24h 自动移保本、分批锁盈**，平仓自动清空残留挂单 |
| 亏了一单忍不住上头加仓扛单，或担心 AI 抽风乱开大仓 | **四重物理风控写死在本地代码里**：超限额、超杠杆、当日亏到红线直接物理拒单 |

---

## 🖥️ 实时驾驶舱实景展示（所见即所得）

> 以下均为本软件本地 `localhost:8890` **真实界面实拍**（非概念假图）。不想填 API Key 也能体验：装好后运行一条 `desk cockpit --demo`，5 秒直接在你浏览器打开同款真实驾驶舱。

### 1. AI 托管总览：净值、槽位风控进度条与一键平仓
<p align="center">
  <img src="docs/assets/cockpit-live-real.png" alt="Binance Agent Desk 实时驾驶舱 — AI 托管总览与风险进度条实拍" width="100%" />
</p>

- **全仓安全一眼掌握**：顶部实时汇总净值、浮盈亏、24h 净流水与“全部持仓带交易所硬损”状态提示。
- **分区槽位与风险进度条**：常规波段 / 长期底仓 / 黄金独立槽清晰隔离，每条未保本风险进度条实时可视化。
- **单槽位一键应急**：每个持仓卡自带「已保本/需留意」标签、盈亏比进度条，以及带二次确认的「市价平仓」「限价」「看图」「复制体检给 AI」。

### 2. 实时 K 线看盘：AI 自动画线 + 云端硬止损直接标在图上
<p align="center">
  <img src="docs/assets/cockpit-live-chart.png" alt="Binance Agent Desk 实时驾驶舱 — K 线看盘与 AI 自动画线标注实拍" width="100%" />
</p>

- **计划直接画在 K 线上**：入场位、云端硬止损（`STOP_MARKET`）、分批止盈区与支撑阻力位直接渲染在实时 K 线图上。
- **AI 托管状态联动**：右侧实时展示多周期趋势共振、持仓距保本进度与自动移保本提醒，以及完整的 AI 决策方案卡片。

---

## 🚀 不懂代码也能用：三步开启 AI 自动化托管

<p align="center">
  <img src="docs/assets/workflow-showcase.jpg" alt="不懂代码也能用 · 三步让 AI 替你守盘" width="100%" />
</p>

装好后打开你常用的 **Claude / Cursor / Codex / Antigravity**，直接像跟基金经理对话一样安排托管：

> **你**：“帮我盯紧 BTC 和 ETH，跌到 4H 支撑位自动挂纯 Maker 多单，单笔最多只亏 `20 U`，盈利 1.5 倍风险自动移保本。”
>
> **你的 AI 托管交易员（自动调用本系统）**：
> - 实时拉取多周期结构与盘口深度，反算出合规手数、手续费占比与扣费净盈亏比（如 `3.3 : 1`）
> - 锁定多/空/观望三方决策卡，通过四重物理风控校验后挂出纯 Maker 限价单
> - 成交后 **3 秒内自动在币安挂载云端硬止损 + 分批止盈**，并移交 `8890` 常驻托管自动保本与残单清理

---

## 🛡️ 为什么敢放心托管给 AI？四重物理安全锁

<p align="center">
  <img src="docs/assets/guardrails-showcase.jpg" alt="四重物理铁壁风控" width="100%" />
</p>

所有红线全部**写死在本地 Python 底层**，不靠提示词“求 AI 听话”：

1. **默认只读 + 模拟测试网起步**：出厂默认锁定 `BINANCE_TESTNET=true` 与 `ALLOW_TRADING=false`，只看不下真单；跑顺了再由你亲手开启实盘托管。
2. **零裸仓铁律**：任何持仓只要缺少交易所端硬止损，系统立刻红牌报警并锁定所有新开仓。
3. **单笔上限 + 杠杆封顶 + 日亏自动熔断**：超仓位、超杠杆、当日回撤触红线直接代码拒单，从源头杜绝上头爆仓。
4. **100% 本地运行 + 零提现权限**：API 密钥仅保存在你的本地 `.env`，配置向导强制提醒严禁勾选提现权限。

---

## ⚡ 60 秒一键安装 & 零密钥体验驾驶舱

电脑装有 **Python 3.11+** 即可，复制下面对应系统的命令粘贴运行：

### Windows 用户（PowerShell）
```powershell
git clone https://github.com/BigFier/binance-agent-desk.git
cd binance-agent-desk
powershell -ExecutionPolicy Bypass -File .\install.ps1
```

### macOS / Linux 用户（终端）
```bash
git clone https://github.com/BigFier/binance-agent-desk.git
cd binance-agent-desk
chmod +x install.sh && ./install.sh
```

### 立刻体验实时驾驶舱
```bash
# 方式 A：还没配币安 API？零密钥 5 秒体验完整真实驾驶舱
desk cockpit --demo --port 8890

# 方式 B：已通过向导配好测试网/实盘 API，启动实时托管驾驶舱
desk cockpit --port 8890
```
浏览器打开 `http://127.0.0.1:8890` 即可看到上面的同款界面！

---

## 🧩 原生适配主流 AI Agent

| 你正在用的 AI 客户端 | 支持方式 | 接入方法 |
| :--- | :---: | :--- |
| **Claude Code** | 原生 MCP + 专属指令 | 安装脚本自动生成 `.mcp.json` 与 `CLAUDE.md` |
| **Cursor** | 原生 MCP + 规则文件 | 安装脚本自动生成 `.cursor/mcp.json` 与 `.mdc` |
| **Claude Desktop** | 原生 MCP | 复制 `agents/mcp.config.generated.json` 即可 |
| **Codex / OpenClaw** | CLI + MCP | 根目录自带标准 `AGENTS.md`，开箱即用 |
| **Antigravity** | 原生 Skills + Rules + MCP | 开箱即用 |

---

<details>
<summary><strong>🔧 进阶开发者专区：MCP 工具清单、常用 CLI、Docker 部署与架构文档（点击展开）</strong></summary>

### 内置零重依赖标准 MCP 服务（`desk-mcp` · JSON-RPC 2.0）
- **只读分析**：`desk_status`、`desk_pulse_facts`、`desk_research_structure`、`desk_research_flow`、`desk_size_position`、`desk_scorecard`、`desk_cockpit_health`
- **决策与受控托管执行**：`desk_decision_lock`、`desk_quick_order`

### 常用 CLI 命令
```bash
desk setup                                    # 交互式配置向导（API / 代理 / 风控阈值）
desk doctor                                   # 检查网络、代理与 API 权限
desk status                                   # 秒查净值、持仓与云端硬损覆盖
desk pulse --view facts --persist-snapshot    # 拉取纯客观市场事实快照
desk scorecard --days 7 --split-source        # 查看 AI 托管与手动操作独立分账成绩单
desk agent-init --target all                  # 重新生成全部主流 Agent 适配配置
```

### Docker 部署
```bash
cp .env.example .env
docker compose up -d
```

### 进阶文档与自动化体检
- 系统架构说明：[docs/ARCHITECTURE_CN.md](docs/ARCHITECTURE_CN.md) · [English Architecture](docs/ARCHITECTURE.md)
- 多 Agent 接入细则：[docs/AGENT_ADAPTERS_CN.md](docs/AGENT_ADAPTERS_CN.md) · [English Guide](docs/AGENT_ADAPTERS.md)
- 全量测试与隐私自检：`pytest -q && python scripts/audit_release.py`（200 项全量回归 + 零隐私泄露审计）

</details>

---

## ⚠️ 风险提示与开源协议

加密货币永续合约具有极高的波动与本金亏损风险。本项目以 [MIT 协议](LICENSE) 开源，仅作为本地风控终端与 AI 托管工作流工具提供，**不构成任何投资建议**。请始终从模拟测试网开始，严禁给 API 开启提现权限，并对自身资金安全负全部责任。
