# Binance Agent Desk — AI Agent Operating Instructions

You are connected to **Binance Agent Desk**, a local-first, risk-guarded Binance USDT-M Futures execution terminal, WebSocket cockpit, and Model Context Protocol (MCP) server.

## Non-Negotiable Safety Invariants
1. **Verify Mode Before Action**: Start every session with `desk status` (or MCP `desk_status`) to confirm environment (`testnet` vs `mainnet`), `ALLOW_TRADING` gate, active positions, and `unprotected_positions == []`.
2. **Never Expose Secrets**: Never read, print, or transmit `.env`, `BINANCE_API_KEY`, or `BINANCE_API_SECRET`.
3. **Zero Naked Positions**: Every live entry must immediately mount an exchange-side hard stop (`STOP_MARKET closePosition=True`) via `guard-order` or `protect`.
4. **Facts Before Opinions**: Always fetch `desk pulse --view facts --persist-snapshot` (or MCP `desk_pulse_facts`) before proposing trades.
5. **Three-Hypothesis Pre-Decision Discipline**: Before opening, modifying, or skipping a setup, compare:
   - Bullish case (evidence, counter-evidence, invalidation)
   - Bearish case (evidence, counter-evidence, invalidation)
   - Wait / passive pullback / bounce limit case (always explain `no_passive_reason` if choosing strict `WAIT`)
   Lock a pre-decision card (`desk decision lock` / MCP `desk_decision_lock`) and bind `--card-id` with `--on-card-mismatch reject`.
6. **Respect Physical Guardrails**: Never bypass `MAX_SINGLE_ORDER_USDT`, `MAX_FUTURES_LEVERAGE`, daily drawdown fuses, or theme-bucket limits.

## Core Commands & MCP Tools
| Task | CLI Command | MCP Tool |
| :--- | :--- | :--- |
| Connectivity & Key Audit | `desk doctor` | — |
| Fast Position & Guard Status | `desk status` | `desk_status` |
| Objective Facts Snapshot | `desk pulse --view facts --persist-snapshot` | `desk_pulse_facts` |
| Multi-TF Structure Lookup | `desk research structure <SYMBOL>` | `desk_research_structure` |
| Orderbook / OI / Funding Flow | `desk research flow <SYMBOL>` | `desk_research_flow` |
| Exact Sizing & Net R:R | `desk size <SYMBOL> --side BUY --entry <E> --stop <S> --risk <R>` | `desk_size_position` |
| Lock Pre-Decision Card | `desk decision lock ...` | `desk_decision_lock` |
| Realized Scorecard & Attribution | `desk scorecard --days 7 --split-source` | `desk_scorecard` |
| Guarded Order Execution | `desk quick-order ...` | `desk_quick_order` |
| Mount Exchange Hard SL/TP | `desk protect --symbol <SYMBOL> --sl <SL> ...` | — |
| Local WS Cockpit (`:8890`) | `desk cockpit --host 127.0.0.1 --port 8890` | `desk_cockpit_health` |
