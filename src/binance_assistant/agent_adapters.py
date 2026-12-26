"""Multi-Agent Adapter Generator (`desk agent-init`).

Generates ready-to-use instruction files and MCP configuration for major AI coding
and autonomous agent runtimes:
- Claude Code (`CLAUDE.md` + `.mcp.json`)
- Cursor (`.cursor/rules/binance-agent-desk.mdc` + `.cursor/mcp.json`)
- Codex / OpenClaw / Generic Agents (`AGENTS.md`)
- Antigravity (`.agents/rules/desk-constitution.md` + `.agents/skills/binance-agent-desk/SKILL.md`)
- Claude Desktop / Generic MCP (`agents/mcp.config.generated.json`)
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

from .config import PROJECT_ROOT


def build_mcp_server_entry(
    *,
    python_executable: str | None = None,
    repo_root: Path | None = None,
) -> dict[str, Any]:
    """Return a standard MCP stdio server descriptor pointing to this installation."""
    py = python_executable or sys.executable
    root = Path(repo_root) if repo_root is not None else PROJECT_ROOT
    return {
        "command": str(py),
        "args": ["-m", "binance_assistant.mcp_server"],
        "cwd": str(root),
        "env": {
            "PYTHONPATH": str(root / "src"),
            "PYTHONIOENCODING": "utf-8",
        },
    }


def _universal_agent_instructions(repo_root: Path) -> str:
    return f"""# Binance Agent Desk — AI Agent Operating Instructions

You are operating **Binance Agent Desk**, a local-first, risk-guarded Binance USDT-M Futures trading cockpit, CLI, and MCP server installed at `{repo_root}`.

## Safety & Governance Rules (Non-Negotiable)
1. **Default Read-Only Posture**: Never assume `ALLOW_TRADING=true`. Verify live status with `desk doctor` or MCP `desk_status` first.
2. **Never Leak Secrets**: Never read, print, or transmit `.env`, `BINANCE_API_KEY`, or `BINANCE_API_SECRET`.
3. **Zero Naked Positions**: Every live entry MUST immediately attach an exchange-side hard stop (`STOP_MARKET closePosition=True`) via `guard-order` or `protect`.
4. **Objective Facts First**: Always pull `desk pulse --view facts --persist-snapshot` (or MCP `desk_pulse_facts`) before analyzing or proposing trades.
5. **Three-Hypothesis Pre-Decision Discipline**: Before recommending or executing any trade, explicitly evaluate:
   - Bullish case (evidence, counter-evidence, invalidation)
   - Bearish case (evidence, counter-evidence, invalidation)
   - Wait / passive pullback / bounce case (including `no_passive_reason` when choosing `WAIT`)
   Lock a pre-decision card via `desk decision lock` (or MCP `desk_decision_lock`) and pass `--card-id` with `--on-card-mismatch reject`.
6. **Respect Physical Guardrails**: Never bypass `MAX_SINGLE_ORDER_USDT`, `MAX_FUTURES_LEVERAGE`, daily circuit breakers, or theme-bucket limits.

## Primary Commands (CLI or MCP Tools)
- Health & Connectivity: `desk doctor`
- Fast Position & Guard Audit: `desk status` (MCP: `desk_status`)
- Objective Market Facts Snapshot: `desk pulse --view facts --persist-snapshot` (MCP: `desk_pulse_facts`)
- On-Demand Technical Structure / Flow Research: `desk research structure <SYMBOL>` / `desk research flow <SYMBOL>` (MCP: `desk_research_structure`, `desk_research_flow`)
- Exact Position Sizing & Net R:R Calculator: `desk size <SYMBOL> --side BUY --entry <PX> --stop <SL> --tp <TP> --risk <USDT>` (MCP: `desk_size_position`)
- Lock Pre-Decision Card: `desk decision lock ...` (MCP: `desk_decision_lock`)
- Guarded Order Execution (requires `ALLOW_TRADING=true` + explicit approval): `desk quick-order ...` (MCP: `desk_quick_order`)
- Attach Exchange Protection: `desk protect --symbol <SYMBOL> --sl <SL> ...` (MCP: `desk_protect`)
- Launch Local WebSocket Cockpit (`http://127.0.0.1:8890`): `desk cockpit --host 127.0.0.1 --port 8890`
"""


def _cursor_mdc_content(repo_root: Path) -> str:
    body = _universal_agent_instructions(repo_root)
    return (
        "---\n"
        "description: Operating rules and MCP/CLI workflows for Binance Agent Desk\n"
        "globs:\n"
        "alwaysApply: true\n"
        "---\n\n"
        + body
    )


def init_agent_adapters(
    *,
    target: str = "all",
    workspace_dir: Path | None = None,
    repo_root: Path | None = None,
    python_executable: str | None = None,
) -> dict[str, Any]:
    """Write native agent instruction files and MCP configs for chosen runtime(s)."""
    root = Path(repo_root) if repo_root is not None else PROJECT_ROOT
    ws = Path(workspace_dir) if workspace_dir is not None else root
    ws.mkdir(parents=True, exist_ok=True)

    valid = {"all", "claude", "cursor", "codex", "antigravity", "mcp"}
    t = target.strip().lower()
    if t not in valid:
        raise ValueError(f"Unsupported target {target!r}; choose from {sorted(valid)}")

    targets = {"claude", "cursor", "codex", "antigravity", "mcp"} if t == "all" else {t}
    written: list[str] = []
    mcp_entry = build_mcp_server_entry(python_executable=python_executable, repo_root=root)
    mcp_payload = {"mcpServers": {"binance-agent-desk": mcp_entry}}
    instructions = _universal_agent_instructions(root)

    if "codex" in targets:
        p = ws / "AGENTS.md"
        p.write_text(instructions, encoding="utf-8")
        written.append(str(p))

    if "claude" in targets:
        p_md = ws / "CLAUDE.md"
        p_md.write_text(instructions, encoding="utf-8")
        written.append(str(p_md))
        p_mcp = ws / ".mcp.json"
        existing_mcp: dict[str, Any] = {}
        if p_mcp.exists():
            try:
                existing_mcp = json.loads(p_mcp.read_text(encoding="utf-8"))
            except Exception:
                existing_mcp = {}
        existing_mcp.setdefault("mcpServers", {})["binance-agent-desk"] = mcp_entry
        p_mcp.write_text(json.dumps(existing_mcp, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        written.append(str(p_mcp))

    if "cursor" in targets:
        cur_rules = ws / ".cursor" / "rules"
        cur_rules.mkdir(parents=True, exist_ok=True)
        p_mdc = cur_rules / "binance-agent-desk.mdc"
        p_mdc.write_text(_cursor_mdc_content(root), encoding="utf-8")
        written.append(str(p_mdc))

        p_cmcp = ws / ".cursor" / "mcp.json"
        existing_cmcp: dict[str, Any] = {}
        if p_cmcp.exists():
            try:
                existing_cmcp = json.loads(p_cmcp.read_text(encoding="utf-8"))
            except Exception:
                existing_cmcp = {}
        existing_cmcp.setdefault("mcpServers", {})["binance-agent-desk"] = mcp_entry
        p_cmcp.write_text(json.dumps(existing_cmcp, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        written.append(str(p_cmcp))

    if "antigravity" in targets:
        rules_dir = ws / ".agents" / "rules"
        rules_dir.mkdir(parents=True, exist_ok=True)
        p_rule = rules_dir / "desk-constitution.md"
        if not p_rule.exists() or ws != root:
            p_rule.write_text(instructions, encoding="utf-8")
            written.append(str(p_rule))

    if "mcp" in targets:
        agents_dir = ws / "agents"
        agents_dir.mkdir(parents=True, exist_ok=True)
        p_gen = agents_dir / "mcp.config.generated.json"
        p_gen.write_text(json.dumps(mcp_payload, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        written.append(str(p_gen))

    return {
        "target": t,
        "workspace": str(ws),
        "files_written": written,
        "mcp_server": mcp_entry,
    }
