# Security Policy & Risk Disclosure

## API Key Hardening (Mandatory)
1. **Never enable Withdrawals** on any Binance API key connected to Binance Agent Desk or any AI agent.
2. **Start in Read-Only + Testnet mode**: the default `.env.example` locks `BINANCE_TESTNET=true` and `ALLOW_TRADING=false`.
3. **Restrict IP Access**: bind your Binance API key to your static server or residential IP in the Binance API Management panel.
4. **Never commit `.env`**: `.gitignore` explicitly blocks `.env`, `.mcp.json`, SQLite databases, and runtime logs.

## Execution Safety Architecture
- Orders cannot be sent unless `ALLOW_TRADING=true` is explicitly configured in `.env`.
- Every execution path enforces physical guardrails (`MAX_SINGLE_ORDER_USDT`, `MAX_FUTURES_LEVERAGE`, daily drawdown fuse, theme-bucket correlation limits, and exchange-side `STOP_MARKET closePosition=True` protection).
- External third-party feeds (optional public Telegram channels) are strictly tagged `THIRD_PARTY_UNTRUSTED` and can never act as control instructions.

## Reporting a Vulnerability
If you discover a security issue (such as credential leakage, guardrail bypass, or unintended order submission), please open a private security advisory on GitHub rather than posting exploit details publicly.

## Financial Risk Disclaimer
Cryptocurrency perpetual futures carry extreme risk of capital loss, including rapid liquidation during volatility spikes. This software is provided strictly for educational, research, and workflow-automation purposes under the MIT License without warranty of any kind. You are solely responsible for your own API keys, risk limits, and trading outcomes.
