<p align="center">
  <img src="docs/assets/hero-banner.jpg" alt="Binance Agent Desk — Let Your AI Watch the Market, Manage Risk, and Trade Safely" width="100%" />
</p>

<h1 align="center">Binance Agent Desk</h1>

<p align="center">
  <strong>Give your AI agent a real Binance Futures trading terminal with hard-coded safety locks.</strong><br />
  Talk in plain language—let Claude, Cursor, Codex, or Antigravity watch markets 24/7, calculate exact sizing, and mount exchange-side stop-losses in 3 seconds.
</p>

<p align="center">
  <a href="README.md"><strong>简体中文（主文档）</strong></a> ·
  <a href="https://bigfier.github.io/binance-agent-desk/">🌐 Product Showcase</a> ·
  <a href="#-60-second-quick-start">Quick Start</a> ·
  <a href="docs/AGENT_ADAPTERS.md">Connect Your AI</a> ·
  <a href="SECURITY.md">Security</a>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/License-MIT-00e599?style=for-the-badge" alt="MIT License" />
  <img src="https://img.shields.io/badge/Default-Read--Only%20%2B%20Testnet-f0b90b?style=for-the-badge" alt="Safe Defaults" />
  <img src="https://img.shields.io/badge/Works%20With-Claude%20%7C%20Cursor%20%7C%20Codex%20%7C%20Antigravity-2b313c?style=for-the-badge" alt="Multi-Agent Ready" />
</p>

---

## 💡 Why Use Binance Agent Desk?

| Without It (Raw AI / Manual Screen-Watching) | With **Binance Agent Desk** |
| :--- | :--- |
| Ask an AI "should I long BTC?" and get vague guesses with no real position sizing | **AI pulls live Binance orderbooks** and calculates exact quantity, margin, fees, and net R:R in seconds |
| Fall asleep without a stop-loss and wake up to a sudden liquidation wick | **Exchange-side `STOP_MARKET` mounted within 3 seconds**—stays active on Binance even if your PC shuts off |
| Revenge-trading on tilt or an LLM hallucinating an oversized 50x order | **4 physical guardrails enforced in Python**: order notional cap, leverage cap, daily loss fuse, zero naked positions |
| No idea whether profits came from the AI or your own manual clicks | **Immutable pre-decision cards** (`LONG / SHORT / WAIT`) + separate `AI / USER / MIXED` PnL attribution |

---

## 🚀 Zero Coding Needed — Trade Like Having a Conversation

<p align="center">
  <img src="docs/assets/workflow-showcase.jpg" alt="3-Step AI Trading Workflow" width="100%" />
</p>

Just open **Claude Code**, **Cursor**, **Codex**, or **Antigravity** and talk naturally:

> **You**: "Check BTC right now. If I want to buy a pullback to support and risk at most `$20`, where should I place the limit order and how much should I buy?"
>
> **Your AI**: Fetches live orderbooks & multi-timeframe levels → calculates exact step-rounded size (`0.019 BTC`), net `3.2:1 R:R` after fees, verifies all guardrails → waits for your go-ahead.
>
> **You**: "Place it, take half profit at TP1 and move the rest to breakeven."
>
> **Your AI**: Places pure Maker `GTX` limit order + 3-second fill guard that automatically mounts exchange hard SL, partial TP, and breakeven protection.

---

## 🖥️ Built-In Local Real-Time Cockpit (`localhost:8890`)

<p align="center">
  <img src="docs/assets/cockpit-showcase.jpg" alt="Binance Agent Desk Local Real-Time Cockpit" width="100%" />
</p>

Runs 100% locally—no third-party cloud servers, no leaked keys. Includes live WebSocket feeds, interactive K-line SL/TP overlays, automatic orphan-order cleanup, and verified SQLite WAL backups.

---

## 🛡️ Four Physical Safety Locks Hard-Coded in Python

<p align="center">
  <img src="docs/assets/guardrails-showcase.jpg" alt="Four Ironclad Safety Guardrails" width="100%" />
</p>

1. **Read-Only + Testnet by Default**: Ships locked to `BINANCE_TESTNET=true` and `ALLOW_TRADING=false`. Nothing can place a live order until you explicitly opt in.
2. **Zero Naked Positions**: Any open position missing an exchange-side hard stop immediately triggers an alert and locks autonomous entries.
3. **Hard Size, Leverage & Daily Drawdown Fuse**: Oversized orders or drawdown breaches are physically rejected before touching the exchange.
4. **Zero Withdrawal Exposure**: Setup wizard enforces read/trade-only key hygiene; `.env` stays strictly local and git-ignored.

---

## ⚡ 60-Second Quick Start

Requires **Python 3.11+**. One command installs everything into `.venv`, connects your AI runtimes, and launches the interactive setup wizard:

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

Then launch the local cockpit at `http://127.0.0.1:8890`:
```bash
desk cockpit --port 8890
```

---

<details>
<summary><strong>🔧 Developer Reference: MCP Tools, CLI Commands, Docker & Architecture</strong></summary>

- **Zero-dependency MCP Server (`desk-mcp`)**: `desk_status`, `desk_pulse_facts`, `desk_research_structure`, `desk_research_flow`, `desk_size_position`, `desk_scorecard`, `desk_cockpit_health`, `desk_decision_lock`, `desk_quick_order`.
- **Multi-Agent Auto-Init**: `desk agent-init --target all` generates `CLAUDE.md`, `.mcp.json`, `.cursor/rules/binance-agent-desk.mdc`, `.cursor/mcp.json`, `AGENTS.md`, and `.agents/` skills.
- **Docker**: `cp .env.example .env && docker compose up -d`
- **Docs**: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) · [`docs/AGENT_ADAPTERS.md`](docs/AGENT_ADAPTERS.md)
- **Verification**: `pytest -q && python scripts/audit_release.py` (199 automated tests + zero-leak privacy audit).

</details>

---

## ⚠️ Disclaimer & License

Perpetual futures carry severe risk of capital loss. Released under the [MIT License](LICENSE) for educational and automation purposes only—not financial advice. Always start on Testnet and never enable Withdrawals on API keys.
