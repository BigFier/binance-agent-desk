<p align="center">
  <img src="docs/assets/hero-banner.jpg" alt="Binance Agent Desk — 24/7 Automated AI Trading & Custody Desk" width="100%" />
</p>

<h1 align="center">Binance Agent Desk</h1>

<p align="center">
  <strong>Open-source 24/7 automated AI trading &amp; custody terminal for Binance USDT-M Futures—with hard-coded risk locks and a real-time local cockpit.</strong><br />
  Delegate 24/7 market watching, sizing, Maker limit entries, 3-second exchange stop-losses, and auto-breakeven custody to Claude, Cursor, Codex, or Antigravity.
</p>

<p align="center">
  <a href="README.md"><strong>简体中文（主文档）</strong></a> ·
  <a href="https://bigfier.github.io/binance-agent-desk/">🌐 Live Product Showcase</a> ·
  <a href="#-real-time-cockpit-actual-live-screenshots">Live Cockpit Screenshots</a> ·
  <a href="#-60-second-quick-start">Quick Start</a> ·
  <a href="SECURITY.md">Security</a>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Focus-24%2F7%20AI%20Automated%20Trading-00e599?style=for-the-badge" alt="24/7 AI Automated Trading" />
  <img src="https://img.shields.io/badge/Default-Read--Only%20%2B%20Testnet-f0b90b?style=for-the-badge" alt="Safe Defaults" />
  <img src="https://img.shields.io/badge/Works%20With-Claude%20%7C%20Cursor%20%7C%20Codex%20%7C%20Antigravity-2b313c?style=for-the-badge" alt="Multi-Agent Ready" />
  <img src="https://img.shields.io/badge/License-MIT-6da9cf?style=for-the-badge" alt="MIT License" />
</p>

---

## 💡 Automated AI Custody vs. Manual Screen-Watching

| Manual Screen-Watching / Raw AI Chat | With **Binance Agent Desk** (24/7 AI Custody) |
| :--- | :--- |
| Paste screenshots into chat and get vague guesses with no real sizing | **AI scans live Binance orderbooks automatically**, calculating exact size, fee drag, and net R:R |
| Fall asleep without a stop-loss and wake up liquidated | **Exchange-side `STOP_MARKET` mounted in 3 seconds**—stays active on Binance even if your PC shuts off |
| Watch winners round-trip or leave orphan TP/SL orders behind | **Local `:8890` daemon manages auto-breakeven, partial TP, and orphan cleanup 24/7** |
| Tilt-adding on losers or LLM hallucinating a 50x order | **4 physical risk locks in Python** reject oversized orders and daily drawdown breaches automatically |

---

## 🖥️ Real-Time Cockpit (Actual Live Screenshots)

> Actual screenshots of our local `localhost:8890` cockpit—not mockups. Try it yourself in 5 seconds with **zero Binance API key** via `desk cockpit --demo`.

### 1. AI Custody Overview · Equity, Risk Bars & Slot Protection
<p align="center">
  <img src="docs/assets/cockpit-live-real.png" alt="Binance Agent Desk Real Cockpit Overview" width="100%" />
</p>

### 2. Live K-Line Terminal · AI Drawn Overlays & Exchange Hard SL
<p align="center">
  <img src="docs/assets/cockpit-live-chart.png" alt="Binance Agent Desk Real Cockpit K-Line Chart" width="100%" />
</p>

---

## 🚀 Zero Coding Needed — 3-Step Automated Custody

<p align="center">
  <img src="docs/assets/workflow-showcase.jpg" alt="3-Step AI Trading Workflow" width="100%" />
</p>

---

## 🛡️ Four Physical Safety Locks Hard-Coded in Python

<p align="center">
  <img src="docs/assets/guardrails-showcase.jpg" alt="Four Ironclad Safety Guardrails" width="100%" />
</p>

---

## ⚡ 60-Second Quick Start

**Windows (PowerShell):**
```powershell
git clone https://github.com/BigFier/binance-agent-desk.git
cd binance-agent-desk
powershell -ExecutionPolicy Bypass -File .\install.ps1
```

**macOS / Linux:**
```bash
git clone https://github.com/BigFier/binance-agent-desk.git
cd binance-agent-desk
chmod +x install.sh && ./install.sh
```

**Try the real cockpit instantly (zero API key required) or connect your account:**
```bash
# Instant offline demo cockpit (no Binance API key required)
desk cockpit --demo --port 8890

# Live / Testnet cockpit
desk cockpit --port 8890
```

---

<details>
<summary><strong>🔧 Developer Reference: MCP Tools, CLI, Docker & Architecture</strong></summary>

- **MCP Server (`desk-mcp`)**: `desk_status`, `desk_pulse_facts`, `desk_research_structure`, `desk_research_flow`, `desk_size_position`, `desk_scorecard`, `desk_cockpit_health`, `desk_decision_lock`, `desk_quick_order`.
- **Multi-Agent Auto-Init**: `desk agent-init --target all` generates configs for Claude Code, Claude Desktop, Cursor, Codex, and Antigravity.
- **Docs**: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) · [`docs/AGENT_ADAPTERS.md`](docs/AGENT_ADAPTERS.md)
- **Verification**: `pytest -q && python scripts/audit_release.py` (200 automated tests + zero-leak privacy audit).

</details>

---

## ⚠️ Disclaimer & License

Perpetual futures carry severe risk of loss. Released under the [MIT License](LICENSE) for educational and automation purposes only—not financial advice. Always start on Testnet and never enable Withdrawals on API keys.
