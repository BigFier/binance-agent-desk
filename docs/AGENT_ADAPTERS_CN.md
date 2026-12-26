# 多 Agent 与 MCP 接入指南

**Binance Agent Desk** 同时提供 **零重依赖标准 MCP stdio 服务**（`desk-mcp`）与 **结构化命令行工具**（`desk`），可无缝对接当前主流 AI 编程与自主交易 Agent。

## 一键自动生成配置（推荐）
跑完 `install.ps1` 或 `install.sh` 后，执行：

```bash
desk agent-init --target all
```

也可按需为单个客户端或外部工作区目录生成配置：

```bash
desk agent-init --target claude --workspace /path/to/your/workspace
desk agent-init --target cursor --workspace /path/to/your/workspace
desk agent-init --target codex
desk agent-init --target antigravity
```

---

## Claude Code
执行 `desk agent-init --target claude` 将自动写入：
- `CLAUDE.md`：安全红线与常用验证命令
- `.mcp.json`：自动绑定当前 `.venv` Python 路径的 `binance-agent-desk` MCP 服务

启动 Claude Code 后可直接测试：
> “请调用 `desk_status` 和 `desk_pulse_facts`，汇报当前账户风控状态与 BTC/ETH 结构。”

---

## Claude Desktop
将 `agents/mcp.config.generated.json`（或 `agents/mcp.config.example.json`）里的 JSON 合并进 Claude Desktop 配置文件：
- **macOS**：`~/Library/Application Support/Claude/claude_desktop_config.json`
- **Windows**：`%APPDATA%\Claude\claude_desktop_config.json`

```json
{
  "mcpServers": {
    "binance-agent-desk": {
      "command": "/绝对路径/binance-agent-desk/.venv/bin/python",
      "args": ["-m", "binance_assistant.mcp_server"],
      "cwd": "/绝对路径/binance-agent-desk",
      "env": {
        "PYTHONPATH": "/绝对路径/binance-agent-desk/src",
        "PYTHONIOENCODING": "utf-8"
      }
    }
  }
}
```

---

## Cursor
执行 `desk agent-init --target cursor` 将自动写入：
- `.cursor/rules/binance-agent-desk.mdc`（`alwaysApply: true`）
- `.cursor/mcp.json`

重启/刷新 Cursor 即可在 Composer / Agent 模式直接调用全部 `desk_*` 工具。

---

## Codex / OpenClaw / 通用 CLI Agent
仓库根目录已内置标准 `AGENTS.md`，任意具备终端能力的 Agent 均可直接调用 `desk status`、`desk pulse --view facts --persist-snapshot`、`desk research structure BTCUSDT` 与 `desk size ... --json`。

---

## Antigravity
仓库原生包含工作区宪法与 Skill：
- `.agents/rules/desk-constitution.md`
- `.agents/skills/binance-agent-desk/SKILL.md`

同时完整兼容标准 `desk-mcp` stdio 服务。
