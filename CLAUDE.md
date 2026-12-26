# CLAUDE.md — Claude Code Instructions for Binance Agent Desk

See [`AGENTS.md`](./AGENTS.md) for the complete governance contract, CLI workflow, and MCP tool map.

## Quick Verification
```bash
desk doctor
desk status
pytest -q
```

## Working Rules for Claude Code
- Run `desk setup` for interactive `.env` onboarding (defaults safely to `BINANCE_TESTNET=true` and `ALLOW_TRADING=false`).
- Run `desk agent-init --target claude` to generate a local `.mcp.json` bound to your active `.venv`.
- Never disable physical risk guardrails in `src/binance_assistant/planner.py` or `sizing.py` without accompanying unit tests in `tests/`.
- Always run `python scripts/audit_release.py` and `pytest -q` before committing changes.
