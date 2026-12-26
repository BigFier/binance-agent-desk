# Contributing

Contributions are welcome, especially around exchange adapters, test coverage, guardrail hardening, and MCP client integrations.

## Development Workflow
1. Fork and clone the repository.
2. Run the installer with dev dependencies:
   - Unix: `./install.sh --dev --skip-setup`
   - Windows: `powershell -ExecutionPolicy Bypass -File .\install.ps1 -WithDev -SkipSetup`
3. Make focused changes with accompanying unit tests in `tests/`.
4. Verify before opening a pull request:
   ```bash
   pytest -q
   python scripts/audit_release.py
   ```

## Standards
- Never commit `.env`, real API credentials, SQLite databases, or runtime logs.
- Keep risk guardrails conservative by default (`BINANCE_TESTNET=true`, `ALLOW_TRADING=false`).
- Any change to sizing, stop-loss protection, or order execution must include regression tests.
