---
name: binance-agent-desk
description: Operate Binance Agent Desk — a risk-guarded Binance USDT-M Futures CLI, local WebSocket cockpit (:8890), and MCP server with objective market facts, pre-decision cards, physical guardrails, and exchange-side protection.
---

# Binance Agent Desk Skill

Use this skill whenever an AI agent inspects Binance USDT-M Futures markets, checks account risk, runs multi-timeframe research, sizes positions, locks pre-decision cards, or executes guarded orders via `desk` CLI or `desk-mcp`.

## Cold-Start Checklist
1. Check connectivity and mode:
   ```bash
   desk doctor
   desk status
   ```
2. Verify whether the local WebSocket cockpit (`http://127.0.0.1:8890`) is running:
   - Check `/api/health` (`LIVE_WS`, `embedded_guards`, `exit_policies_active`, `maintenance`) and `/api/overview` (`unprotected_positions == []`).
   - Start cleanly if needed: `desk cockpit --host 127.0.0.1 --port 8890`.
3. Pull an objective market facts snapshot:
   ```bash
   desk pulse --view facts --persist-snapshot
   ```

## Five-Path Evaluation Workflow
Never end an evaluation with a bare `WAIT` without checking passive Maker setups:
1. Immediate Long (`SPOT_LONG`)
2. Immediate Short (`SPOT_SHORT`)
3. Passive Pullback Long Limit (`PASSIVE_PULLBACK_LONG`, pure Maker `GTX` with TTL)
4. Passive Bounce Short Limit (`PASSIVE_BOUNCE_SHORT`, pure Maker `GTX` with TTL)
5. Strict Wait (`STRICT_WAIT`, requires explicit `--no-passive-reason`)

## Pre-Decision Lock & Guarded Execution
1. Run on-demand research and exact position sizing:
   ```bash
   desk research structure BTCUSDT
   desk research flow BTCUSDT
   desk size BTCUSDT --side BUY --entry 65000 --stop 64600 --tp 66500 --risk 15 --json
   ```
2. Lock an immutable pre-decision card (zero parameter mismatch):
   ```bash
   desk decision lock --snapshot-id <SNAP_ID> --opportunity-id <OPP_ID> --symbol BTCUSDT ...
   ```
3. Submit a guarded pure Maker order (requires `ALLOW_TRADING=true` in `.env`) and immediately spawn a 3-second `guard-order` watcher:
   ```bash
   desk quick-order --symbol BTCUSDT --side BUY --entry 65000 --sl 64600 --tp 66500 --tif GTX --autonomous --card-id <CARD_ID> --on-card-mismatch reject --approve "<rationale>"
   desk guard-order --symbol BTCUSDT --order-id <ORDER_ID> --side BUY --position-side LONG --sl 64600 --tp 66500 --expire-hours 4.0 --interval 3.0 --watch-be --approve "<rationale>"
   ```

## Attribution & Review
```bash
desk scorecard --days 7 --split-source --with-shadows --campaign
desk autopsy --days 7
desk decision trial-report --days 7
```
