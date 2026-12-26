# Multi-Agent & MCP Integration Guide

Binance Agent Desk exposes both a **zero-dependency Model Context Protocol (MCP) stdio server** (`desk-mcp`) and a **structured CLI** (`desk`).

## Automatic Setup (Recommended)
After running `install.ps1` or `install.sh`, run:

```bash
desk agent-init --target all
```

You can also target a specific runtime or an external workspace directory:

```bash
desk agent-init --target claude --workspace /path/to/your/workspace
desk agent-init --target cursor --workspace /path/to/your/workspace
desk agent-init --target codex
desk agent-init --target antigravity
```

---

## Claude Code
`desk agent-init --target claude` creates:
- `CLAUDE.md` — concise operating contract and verification commands
- `.mcp.json` — registers `binance-agent-desk` stdio MCP server using your local `.venv` Python

Verify inside Claude Code by asking:
> "Use `desk_status` and `desk_pulse_facts` to summarize current account risk and BTC/ETH structure."

---

## Claude Desktop
Copy the generated JSON block from `agents/mcp.config.generated.json` (or `agents/mcp.config.example.json`) into your Claude Desktop config file:
- **macOS**: `~/Library/Application Support/Claude/claude_desktop_config.json`
- **Windows**: `%APPDATA%\Claude\claude_desktop_config.json`

```json
{
  "mcpServers": {
    "binance-agent-desk": {
      "command": "/absolute/path/to/binance-agent-desk/.venv/bin/python",
      "args": ["-m", "binance_assistant.mcp_server"],
      "cwd": "/absolute/path/to/binance-agent-desk",
      "env": {
        "PYTHONPATH": "/absolute/path/to/binance-agent-desk/src",
        "PYTHONIOENCODING": "utf-8"
      }
    }
  }
}
```

---

## Cursor
`desk agent-init --target cursor` writes:
- `.cursor/rules/binance-agent-desk.mdc` (`alwaysApply: true`)
- `.cursor/mcp.json`

Reload Cursor to enable all `desk_*` tools directly inside Composer / Agent mode.

---

## Codex / OpenClaw / Generic CLI Agents
`AGENTS.md` at the repository root follows the standard agent instruction convention. Any shell-capable agent can invoke `desk status`, `desk pulse --view facts --persist-snapshot`, `desk research structure BTCUSDT`, and `desk size ... --json` directly.

---

## Antigravity
Includes native workspace files:
- `.agents/rules/desk-constitution.md`
- `.agents/skills/binance-agent-desk/SKILL.md`

Plus full compatibility with the `desk-mcp` stdio server.
