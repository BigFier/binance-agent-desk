<p align="center">
  <img src="docs/assets/hero-banner.jpg" alt="Binance Agent Desk — 让你的 AI 真正帮你盯盘、控险、交易" width="100%" />
</p>

<h1 align="center">Binance Agent Desk</h1>

<p align="center">
  <strong>给你的 AI 装上一套带“物理安全锁”的币安合约交易终端。</strong><br />
  说一句人话，让 Claude / Cursor / Codex / Antigravity 替你 24 小时看盘、算仓位、挂止损、守保本。
</p>

<p align="center">
  <a href="https://bigfier.github.io/binance-agent-desk/"><strong>🌐 在线产品介绍页</strong></a> ·
  <a href="README_EN.md">English</a> ·
  <a href="#-60-秒零门槛上手">60 秒一键安装</a> ·
  <a href="docs/AGENT_ADAPTERS_CN.md">接入你的 AI</a> ·
  <a href="SECURITY.md">安全说明</a>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/开源协议-MIT-00e599?style=for-the-badge" alt="MIT License" />
  <img src="https://img.shields.io/badge/默认安全-只读%20%2B%20模拟测试网-f0b90b?style=for-the-badge" alt="Safe Defaults" />
  <img src="https://img.shields.io/badge/适配-Claude%20%7C%20Cursor%20%7C%20Codex%20%7C%20Antigravity-2b313c?style=for-the-badge" alt="Multi-Agent Ready" />
</p>

---

## 💡 为什么你需要它？

想用 AI 帮自己炒币/做合约，但你多半踩过这几个坑：

| 没有它时（裸用 AI / 手动盯盘） | 装上 **Binance Agent Desk** 之后 |
| :--- | :--- |
| 问 AI “现在能不能做多”，它只能看你截图嘴炮，算不出精确买多少张 | **AI 直接拉币安实时盘口**，几秒算出“最多亏 20U 该买多少、扣完手续费赚亏比几比几” |
| 半夜熬不住睡着，忘记挂止损，一觉醒来一根针直接爆仓清零 | **成交 3 秒内自动在交易所挂死硬止损**，就算你关电脑、断网，止损照样在币安云端生效 |
| 亏了一单忍不住上头加仓扛单，或者 AI 抽风乱下超大仓位 | **四重物理风控写死在代码里**：超金额、超杠杆、当日亏到红线直接物理拒单，谁都绕不过去 |
| 每次交易糊里糊涂，根本不知道是 AI 水平行还是自己手痒亏的钱 | **每单先写清多/空/观望理由再执行**，自带账本把“AI 赚的”和“你手动操作的”分开算账 |

---

## 🚀 不懂代码也能用：跟 AI 聊聊天就能交易

<p align="center">
  <img src="docs/assets/workflow-showcase.jpg" alt="不懂代码也能用 · 三步让 AI 替你守盘" width="100%" />
</p>

装好之后，你不需要记任何复杂命令，打开你平时用的 **Claude / Cursor / Codex / Antigravity**，直接像跟专业交易员聊天一样说话：

> **你**：“帮我看看 BTC 现在什么位置，如果想在下面支撑位接多、最多只愿意亏 `20 U`，该挂哪、买多少？”
>
> **你的 AI（自动调用本工具实时算账）**：
> - 当前 `BTC 64,812`，下方 4H 强支撑在 `64,150`，止损放前低外侧 `63,120`（`-1.6%`）
> - 按 `20 U` 最大亏损反算：建议挂纯限价单 **`0.019 BTC`**（扣完手续费实际最大亏 `19.8 U`）
> - 上看目标 `67,450`，**扣费净盈亏比 `3.2 : 1`**，无裸仓风险。要不要我现在帮你挂单并开启 3 秒自动止损守护？
>
> **你**：“挂吧，涨到目标先平一半、剩下的移到保本。”
>
> **你的 AI**：✅ 已挂纯 Maker 限价单 → 成交后 3 秒内自动在币安挂齐硬止损 + 分批止盈 + 到位自动移保本。

---

## 🖥️ 自带专业级本地实时驾驶舱

不想对着黑框命令行？运行一条命令，浏览器打开 `http://127.0.0.1:8890`，立刻拥有媲美商业付费终端的本地暗黑看板（纯本地运行，数据不经过任何第三方服务器）：

<p align="center">
  <img src="docs/assets/cockpit-showcase.jpg" alt="Binance Agent Desk 本地实时驾驶舱" width="100%" />
</p>

- **一眼看清生死线**：顶部常驻显示实时 WebSocket 延迟、`0 裸仓`保护徽章、账户净值与保证金安全度。
- **AI 计划直接画在 K 线上**：入场位、硬止损、分批止盈和自动保本触发线直接标在交互式 K 线图上。
- **7×24 自动守护**：电脑开着就自动盯盘移保本、自动清理平仓后的残留孤儿挂单，并定时自动备份本地账本。

---

## 🛡️ 为什么敢放心交给 AI？四重物理安全锁

<p align="center">
  <img src="docs/assets/guardrails-showcase.jpg" alt="四重物理铁壁风控" width="100%" />
</p>

所有安全底线都**写死在本地 Python 程序里**，哪怕大模型出现幻觉、或者你自己一时上头，都绝对绕不过去：

1. **默认只读 + 测试网起步**：下载装好默认锁定 `BINANCE_TESTNET=true` 与 `ALLOW_TRADING=false`，**只能看盘算账、不能真下单**；等你完全摸熟了，再亲手打开实盘开关。
2. **零裸仓铁律**：任何持仓只要缺少交易所端硬止损（`STOP_MARKET`），系统立即红牌警报并锁定所有新开仓。
3. **单笔上限 + 杠杆封顶 + 日亏熔断**：在 `.env` 里设好你能承受的单笔金额和最大杠杆，超限立刻拦截；当天回撤触及熔断线自动停机冷静。
4. **API 零提现风险**：配置向导强制提醒**严禁勾选提现权限**，密钥只存在你自己的电脑 `.env` 里，不上传任何云端。

---

## ⚡ 60 秒零门槛上手

只需要你的电脑装有 **Python 3.11+**，复制下面对应系统的命令粘贴运行即可（全自动创建隔离环境、装好依赖、并启动中文/英文交互式配置向导）：

### Windows 用户（打开 PowerShell 粘贴）
```powershell
git clone https://github.com/BigFier/binance-agent-desk.git
cd binance-agent-desk
powershell -ExecutionPolicy Bypass -File .\install.ps1
```

### macOS / Linux 用户（打开终端粘贴）
```bash
git clone https://github.com/BigFier/binance-agent-desk.git
cd binance-agent-desk
chmod +x install.sh && ./install.sh
```

### 接着按向导做 3 件小事
1. **填一下 API**（安装脚本会自动弹出 `desk setup` 向导，一步步问你：用模拟测试网还是实盘、填币安 Key、是否需要代理，全程不会明文显示密码）。
2. **一键连接你的 AI**：安装脚本已自动帮你生成 **Claude Code / Cursor / Codex / Antigravity** 的专属配置，直接打开这些软件加载本目录，AI 就立刻认得全套工具了！（随时可重跑 `desk agent-init --target all`）
3. **打开可视化驾驶舱**：
   ```bash
   desk cockpit --port 8890
   ```
   浏览器打开 `http://127.0.0.1:8890`，开始体验！

---

## 🧩 支持哪些 AI 客户端？

| 你正在用的 AI 工具 | 支持程度 | 接入难度 |
| :--- | :---: | :--- |
| **Claude Code** | 原生 MCP + 专属指令 | 一条命令自动写好 `.mcp.json` 与 `CLAUDE.md` |
| **Cursor** | 原生 MCP + 规则文件 | 一条命令自动写好 `.cursor/mcp.json` 与 `.mdc` |
| **Claude Desktop** | 原生 MCP | 复制 `agents/mcp.config.generated.json` 即可 |
| **Codex / OpenClaw** | CLI + MCP | 根目录自带标准 `AGENTS.md`，开箱即认 |
| **Antigravity** | 原生 Skills + Rules + MCP | 开箱即用 |

---

<details>
<summary><strong>🔧 进阶开发者专区：MCP 工具清单、常用 CLI、Docker 部署与架构文档（点击展开）</strong></summary>

### 内置标准 MCP 工具（`desk-mcp` · 零重依赖 JSON-RPC 2.0）
- **只读分析**：`desk_status`（持仓与裸仓检查）、`desk_pulse_facts`（纯客观多周期市场事实快照）、`desk_research_structure`（多周期支撑阻力）、`desk_research_flow`（盘口/OI/资金费率）、`desk_size_position`（精确手数与净盈亏比）、`desk_scorecard`（AI vs 手动真实分账成绩单）、`desk_cockpit_health`（8890 健康巡检）
- **决策与受控执行**：`desk_decision_lock`（锁定多/空/观望三假设记录卡）、`desk_quick_order`（带全套硬风控与参数一致校验的下单入口）

### 常用 CLI 速查
```bash
desk setup                                    # 重新运行交互式配置向导
desk doctor                                   # 检查网络、代理与 API 权限
desk status                                   # 秒查净值、持仓与止损覆盖
desk pulse --view facts --persist-snapshot    # 拉取纯客观市场快照
desk size BTCUSDT --side BUY --entry 64150 --stop 63120 --tp 67450 --risk 20
desk scorecard --days 7 --split-source        # 查看 AI 与手动真实分账战绩
```

### Docker 一键运行驾驶舱
```bash
cp .env.example .env
docker compose up -d
```

### 进阶文档与自检
- 系统架构说明：[docs/ARCHITECTURE_CN.md](docs/ARCHITECTURE_CN.md) · [English Architecture](docs/ARCHITECTURE.md)
- 多 Agent 接入细则：[docs/AGENT_ADAPTERS_CN.md](docs/AGENT_ADAPTERS_CN.md) · [English Guide](docs/AGENT_ADAPTERS.md)
- 自动化测试与隐私审计：`pytest -q && python scripts/audit_release.py`（199 项全量回归 + 零密钥泄露校验）

</details>

---

## ⚠️ 风险提示与开源协议

加密货币永续合约具有极高的波动与本金亏损风险。本项目基于 [MIT 协议](LICENSE) 开源，仅作为本地风控终端与 AI Agent 工作流工具提供，**不构成任何投资建议**。请始终从模拟测试网开始，严禁给 API 开启提现权限，并对自己的资金安全负全部责任。
