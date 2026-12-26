<p align="center">
  <img src="docs/assets/hero-banner.jpg" alt="Binance Agent Desk — Risk-Guarded Execution & MCP Terminal for AI Trading Agents" width="100%" />
</p>

<h1 align="center">Binance Agent Desk</h1>

<p align="center">
  <strong>Risk-guarded execution terminal, local WebSocket cockpit, and native MCP server for AI trading agents on Binance USDT-M Futures.</strong>
</p>

<p align="center">
  <a href="README_CN.md">简体中文</a> ·
  <a href="https://bigfier.github.io/binance-agent-desk/">Product Showcase</a> ·
  <a href="docs/ARCHITECTURE.md">Architecture</a> ·
  <a href="docs/AGENT_ADAPTERS.md">Agent &amp; MCP Setup</a> ·
  <a href="SECURITY.md">Security &amp; Risk</a>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/python-3.11%2B-3776ab?style=flat-square&logo=python&logoColor=white" alt="Python 3.11+" />
  <img src="https://img.shields.io/badge/MCP-JSON--RPC%202.0-5ab38d?style=flat-square" alt="MCP Native" />
  <img src="https://img.shields.io/badge/default-Read--Only%20%2B%20Testnet-d4a964?style=flat-square" alt="Safe Defaults" />
  <img src="https://img.shields.io/badge/license-MIT-6da9cf?style=flat-square" alt="MIT License" />
</p>

---

## Why Binance Agent Desk Exists

Connecting an LLM directly to exchange REST endpoints is a fast way to lose money: hallucinated order sizes, missing stop-losses, duplicate orders on retry, stale market data, and biased prompts that push the model to overtrade.

**Binance Agent Desk** sits between your AI agent and Binance USDT-M Futures as a deterministic safety, observability, and execution layer:

- **Safe by default**: ships locked to `BINANCE_TESTNET=true` and `ALLOW_TRADING=false` (read-only observer + dry-run planner).
- **Zero-dependency MCP server (`desk-mcp`) + CLI (`desk`)**: works out of the box with **Claude Code**, **Claude Desktop**, **Cursor**, **Codex**, **Antigravity**, and any custom JSON-RPC 2.0 MCP client.
- **Physical guardrails enforced in code**: mandatory exchange-side hard stop (`STOP_MARKET closePosition=True`), single-order notional caps, leverage ceilings, daily drawdown circuit breaker, theme-bucket correlation limits, and pure Maker (`GTX`) preference.
- **Objective Facts Layer**: feeds your agent raw multi-timeframe market structure, orderbook spread, Open Interest, and real funding data—without hidden directional scores or leading prompts.
- **Pre-Decision Cards & Attribution**: records parallel `LONG / SHORT / WAIT` hypotheses before execution, detects parameter drift before order send, and splits realized PnL across `AI / USER / MIXED` fills.
- **Local Real-Time Cockpit (`127.0.0.1:8890`)**: single-process WebSocket dashboard with interactive K-line annotations, live protection status, automatic SQLite WAL backups, and local 4-state exit management (`INIT -> HALF_RISK -> BE -> CHANDELIER`).

<p align="center">
  <img src="docs/assets/cockpit-showcase.jpg" alt="Binance Agent Desk Local WebSocket Cockpit" width="100%" />
</p>

---

## Quick Start (60 Seconds)

### 1. One-Click Install

**macOS / Linux:**
```bash
git clone https://github.com/BigFier/binance-agent-desk.git
cd binance-agent-desk
chmod +x install.sh && ./install.sh
```

**Windows (PowerShell):**
```powershell
git clone https://github.com/BigFier/binance-agent-desk.git
cd binance-agent-desk
powershell -ExecutionPolicy Bypass -File .\install.ps1
```

The installer automatically creates an isolated `.venv`, installs `desk` and `desk-mcp`, generates multi-agent adapter configs, and launches the interactive **`desk setup`** wizard.

### 2. Configure & Verify

```bash
# Re-run interactive configuration anytime (Testnet/Mainnet, API keys, proxy, risk caps)
desk setup

# Verify API connectivity, permissions, clock drift, and proxy health
desk doctor

# Launch the local real-time WebSocket cockpit (http://127.0.0.1:8890)
desk cockpit --host 127.0.0.1 --port 8890
```

> **Security rule**: Never enable **Withdrawals** on any Binance API key. Start with **Testnet** (`BINANCE_TESTNET=true`) and **Read-Only** mode (`ALLOW_TRADING=false`) until you have verified every workflow.

---

## Native Multi-Agent & MCP Integration

Run one command to generate native rule files and MCP configuration pointing to your local `.venv`:

```bash
desk agent-init --target all
```

| Agent Runtime | Generated Files | Transport |
| :--- | :--- | :--- |
| **Claude Code** | `CLAUDE.md`, `.mcp.json` | Native stdio MCP (`desk-mcp`) + CLI |
| **Cursor** | `.cursor/rules/binance-agent-desk.mdc`, `.cursor/mcp.json` | Native stdio MCP + Rules |
| **Codex / OpenClaw** | `AGENTS.md`, `agents/mcp.config.generated.json` | CLI + MCP |
| **Antigravity** | `.agents/rules/desk-constitution.md`, `.agents/skills/binance-agent-desk/SKILL.md` | Skills + Rules + MCP |
| **Claude Desktop / Any MCP** | `agents/mcp.config.generated.json` | Standard JSON-RPC 2.0 stdio |

### Exposed MCP Tools (`desk-mcp`)

| Tool | Mode | Purpose |
| :--- | :---: | :--- |
| `desk_status` | Read-only | Equity, available margin, active positions, open orders, unprotected position audit |
| `desk_pulse_facts` | Read-only | Objective multi-symbol market facts snapshot persisted to SQLite |
| `desk_research_structure` | Read-only | On-demand 15m/1h/4h/1d EMA, ATR, and support/resistance structure |
| `desk_research_flow` | Read-only | On-demand orderbook spread, funding rate, basis, OI delta, and L/S ratios |
| `desk_size_position` | Read-only | Step-rounded quantity, margin, liquidation estimate, fee drag, and net R:R |
| `desk_scorecard` | Read-only | Realized PnL, Profit Factor, fee drag, and `AI / USER / MIXED` attribution |
| `desk_cockpit_health` | Read-only | Local `:8890` WebSocket freshness, embedded guards, backup & P0 queue health |
| `desk_decision_lock` | Ledger | Lock immutable 3-hypothesis pre-decision card before execution or skip |
| `desk_quick_order` | Guarded | Risk-checked order placement (blocked unless `ALLOW_TRADING=true`) |

See [`docs/AGENT_ADAPTERS.md`](docs/AGENT_ADAPTERS.md) for copy-paste JSON configs and prompt templates.

---

## Architecture Overview

<p align="center">
  <img src="docs/assets/architecture-diagram.jpg" alt="Binance Agent Desk Architecture" width="100%" />
</p>

| Layer | Modules | Responsibilities |
| :--- | :--- | :--- |
| **Agent Interface** | `mcp_server.py`, `cli.py`, `agent_adapters.py`, `setup_wizard.py` | Zero-dependency MCP stdio server, 30+ CLI commands, interactive onboarding |
| **Objective Facts** | `facts.py`, `pulse.py`, `research.py`, `scanner.py`, `market_calendar.py` | Unbiased multi-TF market snapshots, session calendars, on-demand microstructure tools |
| **Decision & Audit** | `decision_store.py`, `attribution.py`, `forward_eval.py`, `replay_sim.py` | Immutable pre-decision cards, parameter-drift gate, fill-level campaign attribution |
| **Risk & Execution** | `planner.py`, `sizing.py`, `guard_manager.py`, `exit_engine.py`, `sentinel.py` | Physical guardrails, exact sizing, 3s fill guards, OCO groups, 4-state M2 exit engine |
| **Local Runtime** | `cockpit.py`, `ws_hub.py`, `state_store.py`, `desk_backup.py`, `ops_watchdog.py` | Single-process `:8890` WS server, SQLite WAL event queue, automatic verified backups |

Deep dive: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

---

## Core CLI Cheatsheet

```bash
# Account & risk audit
desk status
desk pulse --view facts --persist-snapshot

# On-demand technical & microstructure lookup
desk research structure BTCUSDT
desk research flow BTCUSDT

# Exact position sizing & net Risk-to-Reward calculator
desk size BTCUSDT --side BUY --entry 65000 --stop 64500 --tp 66800 --risk 20 --json

# Realized attribution scorecard & 7-day trial audit
desk scorecard --days 7 --split-source --campaign
desk decision trial-report --days 7
```

---

## Docker Deployment (Cockpit)

```bash
cp .env.example .env
# Edit .env with your Testnet/Read-Only credentials
docker compose up -d
# Open http://127.0.0.1:8890
```

---

## Testing & Release Hygiene

Every commit is verified by unit tests covering risk guardrails, WebSocket recovery, SQLite queue pagination, backup restore drill, decision-card parameter drift checks, MCP protocol compliance, and a zero-leak privacy audit:

```bash
pytest -q
python scripts/audit_release.py
```

---

## Disclaimer & License

Trading perpetual futures involves substantial risk of loss. **Binance Agent Desk** is open-source engineering software released under the [MIT License](LICENSE). Nothing in this repository constitutes financial advice; you remain solely responsible for your API keys, leverage settings, and capital.
