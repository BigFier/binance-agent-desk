# Architecture Overview

## Design Philosophy
Binance Agent Desk separates **probabilistic reasoning (the AI agent)** from **deterministic safety & execution (local Python runtime)**.

1. **Objective Facts Over Hidden Scores**: `facts.py` and `research.py` supply raw OHLCV, EMA/ATR structure, orderbook spread, Open Interest deltas, and funding rates without embedding directional labels or scores that bias the LLM.
2. **Pre-Decision Audit Trail**: `decision_store.py` records immutable `LONG / SHORT / WAIT` hypotheses linked to a persisted `fact_snapshot`. Before sending any order, `planner.py` recalculates canonical size and risk and can reject parameter drift (`--on-card-mismatch reject`).
3. **Hard Physical Guardrails**: Even if an AI agent requests an oversized or unhedged trade, `planner.py` and `sizing.py` enforce `ALLOW_TRADING`, `MAX_SINGLE_ORDER_USDT`, `MAX_FUTURES_LEVERAGE`, daily drawdown circuit breakers, theme-bucket caps, and mandatory exchange-side `STOP_MARKET closePosition=True` protection.
4. **Single-Process Local Cockpit (`:8890`)**: `cockpit.py` + `ws_hub.py` maintain a persistent Binance User Data + Mark Price WebSocket stream, host embedded breakeven/M2 exit policies, manage OCO cancel groups, and run background SQLite WAL backups (`desk_backup.py`).

## System Flow

```mermaid
flowchart LR
    subgraph Agents["AI Agent Runtimes"]
        A1["Claude Code / Desktop"]
        A2["Cursor"]
        A3["Codex / Antigravity"]
    end

    subgraph Interface["Adapter Layer"]
        MCP["MCP Server (desk-mcp)"]
        CLI["CLI (desk)"]
    end

    subgraph Core["Deterministic Engine & Guardrails"]
        FACTS["Facts & Research (facts.py / research.py)"]
        CARDS["Pre-Decision Cards (decision_store.py)"]
        RISK["Risk Guardrails (planner.py / sizing.py)"]
        COCKPIT["8890 WS Cockpit & M2 Exit Engine"]
    end

    subgraph External["Exchange & Persistence"]
        BN["Binance USDT-M API / WebSocket"]
        DB["SQLite WAL + Verified Backups"]
    end

    A1 & A2 & A3 --> MCP & CLI
    MCP & CLI --> FACTS & CARDS & RISK
    RISK -->|"Guarded GTX + Hard SL"| BN
    COCKPIT <-->|"Live WS & Exit Policies"| BN
    FACTS & CARDS & COCKPIT --> DB
```

## Module Map
- `src/binance_assistant/config.py`: Pydantic settings, multi-proxy failover, mainnet/testnet routing.
- `src/binance_assistant/setup_wizard.py`: Interactive `.env` onboarding and proxy/API probe (`desk setup`).
- `src/binance_assistant/mcp_server.py`: Zero-dependency JSON-RPC 2.0 stdio MCP server (`desk-mcp`).
- `src/binance_assistant/agent_adapters.py`: Cross-runtime instruction & MCP config generator (`desk agent-init`).
- `src/binance_assistant/client.py`: Signed Binance Spot & USDT-M Futures HTTP client with rate-limit awareness.
- `src/binance_assistant/ws_hub.py`: Resilient WebSocket manager for real-time account & mark-price feeds.
- `src/binance_assistant/cockpit.py` + `static/index.html`: Local web dashboard (`http://127.0.0.1:8890`).
- `src/binance_assistant/planner.py` + `sizing.py`: Order validation, canonical risk sizing, autonomous tier guardrails.
- `src/binance_assistant/guard_manager.py` + `exit_engine.py`: 3-second fill guards, OCO cancellation, M2 4-state exit state machine.
- `src/binance_assistant/state_store.py` + `desk_backup.py`: SQLite WAL event queue (priority + cursor-safe pagination) & backup/restore drills.
- `src/binance_assistant/attribution.py` + `forward_eval.py`: Fill-level `AI / USER / MIXED` campaign ledger & forward evaluation gates.
