"""Zero-dependency Model Context Protocol (MCP) stdio Server for Binance Agent Desk.

Implements JSON-RPC 2.0 over stdio (`initialize`, `notifications/initialized`, `ping`,
`tools/list`, `tools/call`) so ANY MCP-compatible AI agent (Claude Desktop, Claude Code,
Cursor, Antigravity, Codex, Windsurf, OpenClaw) can directly inspect markets, compute
exact position sizes, lock pre-decision cards, and execute risk-guarded orders.

Security invariants:
- Never exposes `.env` credentials or raw API keys.
- All order-mutating tools strictly enforce `ALLOW_TRADING=true`, explicit `approve`
  rationale, and every physical risk guardrail inside `TradePlanner`.
"""

from __future__ import annotations

import json
import sys
import traceback
from typing import Any, Callable

from .config import Settings, load_settings

PROTOCOL_VERSION = "2024-11-05"
SERVER_INFO = {
    "name": "binance-agent-desk",
    "version": "1.0.0",
}


def get_tool_definitions() -> list[dict[str, Any]]:
    """Return MCP tool catalog with strict JSON Schemas."""
    return [
        {
            "name": "desk_status",
            "description": (
                "Fast read-only status audit: equity, available margin, active futures positions, "
                "open orders, active protection guards, and any unprotected positions."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {},
                "additionalProperties": False,
            },
        },
        {
            "name": "desk_pulse_facts",
            "description": (
                "Fetch a pure objective market facts snapshot (account risk state, session status, "
                "active positions, pending orders, and multi-symbol OHLC/ATR/structure/OI/funding table) "
                "without hidden directional bias."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "persist_snapshot": {
                        "type": "boolean",
                        "description": "Persist the snapshot to SQLite so decision cards can reference its snapshot_id.",
                        "default": True,
                    },
                },
                "additionalProperties": False,
            },
        },
        {
            "name": "desk_research_structure",
            "description": "On-demand multi-timeframe technical structure lookup (15m/1h/4h/1d EMAs, ATR, overhead/support levels) for a Binance USDT-M symbol.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "symbol": {"type": "string", "description": "Binance futures symbol, e.g. BTCUSDT"},
                },
                "required": ["symbol"],
                "additionalProperties": False,
            },
        },
        {
            "name": "desk_research_flow",
            "description": "On-demand orderbook spread, funding rate, basis, Open Interest delta, and Long/Short ratio research for a Binance USDT-M symbol.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "symbol": {"type": "string", "description": "Binance futures symbol, e.g. BTCUSDT"},
                },
                "required": ["symbol"],
                "additionalProperties": False,
            },
        },
        {
            "name": "desk_size_position",
            "description": (
                "Calculate exact step-rounded position size, required margin, estimated liquidation price, "
                "maker/taker fee drag, and net Risk-to-Reward ratio for a planned futures trade."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "symbol": {"type": "string", "description": "Symbol, e.g. BTCUSDT"},
                    "side": {"type": "string", "enum": ["BUY", "SELL"]},
                    "entry": {"type": "number", "description": "Planned entry price"},
                    "stop": {"type": "number", "description": "Hard stop-loss price"},
                    "tp": {"type": "number", "description": "Optional take-profit price"},
                    "risk_usdt": {"type": "number", "description": "Maximum risk budget in USDT (including fees)"},
                },
                "required": ["symbol", "side", "entry", "stop", "risk_usdt"],
                "additionalProperties": False,
            },
        },
        {
            "name": "desk_decision_lock",
            "description": (
                "Lock an immutable pre-decision card recording parallel LONG, SHORT, and WAIT hypotheses "
                "before order execution or skipping."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "snapshot_id": {"type": "string"},
                    "opportunity_id": {"type": "string"},
                    "symbol": {"type": "string"},
                    "action": {"type": "string", "enum": ["LONG", "SHORT", "WAIT", "REPRICE", "CANCEL"]},
                    "long_ev": {"type": "string"},
                    "long_counter": {"type": "string"},
                    "long_inv": {"type": "string"},
                    "short_ev": {"type": "string"},
                    "short_counter": {"type": "string"},
                    "short_inv": {"type": "string"},
                    "wait_for": {"type": "string"},
                    "no_passive_reason": {"type": "string", "default": ""},
                    "entry": {"type": "number"},
                    "sl": {"type": "number"},
                    "tp": {"type": "number"},
                    "qty": {"type": "number"},
                    "risk": {"type": "number"},
                },
                "required": [
                    "snapshot_id",
                    "opportunity_id",
                    "symbol",
                    "action",
                    "long_ev",
                    "long_counter",
                    "long_inv",
                    "short_ev",
                    "short_counter",
                    "short_inv",
                    "wait_for",
                ],
                "additionalProperties": False,
            },
        },
        {
            "name": "desk_scorecard",
            "description": "Compute real realized PnL, win rate, Profit Factor, fee drag, and AI vs User attribution scorecard over recent days.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "days": {"type": "integer", "default": 7, "minimum": 1, "maximum": 90},
                },
                "additionalProperties": False,
            },
        },
        {
            "name": "desk_cockpit_health",
            "description": "Check local WebSocket cockpit (127.0.0.1:8890) health, WebSocket freshness, embedded guards, backup status, and P0 alerts.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "port": {"type": "integer", "default": 8890},
                },
                "additionalProperties": False,
            },
        },
        {
            "name": "desk_quick_order",
            "description": (
                "Place a risk-guarded futures order (STRICTLY blocked unless ALLOW_TRADING=true in .env). "
                "Supports pure Maker GTX limit orders, automatic autonomous guardrails, and decision-card binding."
            ),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "symbol": {"type": "string"},
                    "side": {"type": "string", "enum": ["BUY", "SELL"]},
                    "entry": {"type": "number"},
                    "sl": {"type": "number"},
                    "tp": {"type": "number"},
                    "partial_tp": {"type": "number"},
                    "risk": {"type": "number"},
                    "qty": {"type": "number"},
                    "tif": {"type": "string", "enum": ["GTX", "GTC", "IOC", "FOK"], "default": "GTX"},
                    "order_type": {"type": "string", "enum": ["LIMIT", "MARKET"], "default": "LIMIT"},
                    "autonomous": {"type": "boolean", "default": True},
                    "card_id": {"type": "string"},
                    "approve": {"type": "string", "description": "Explicit rationale / approval string"},
                },
                "required": ["symbol", "side", "entry", "sl", "approve"],
                "additionalProperties": False,
            },
        },
    ]


class DeskMCPServer:
    """Stateless JSON-RPC 2.0 handler for Binance Agent Desk MCP tools."""

    def __init__(
        self,
        settings: Settings | None = None,
        tool_executor: Callable[[str, dict[str, Any]], Any] | None = None,
    ) -> None:
        self._settings = settings
        self._custom_executor = tool_executor

    def _get_settings(self) -> Settings:
        return self._settings if self._settings is not None else load_settings()

    def execute_tool(self, name: str, arguments: dict[str, Any]) -> Any:
        if self._custom_executor is not None:
            return self._custom_executor(name, arguments)

        settings = self._get_settings()

        if name == "desk_cockpit_health":
            import urllib.request

            port = int(arguments.get("port", 8890))
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/api/health", timeout=4) as resp:
                return json.loads(resp.read().decode("utf-8"))

        if name == "desk_decision_lock":
            from .decision_store import DecisionStore

            ds = DecisionStore(settings.data_dir)
            exec_params: dict[str, Any] = {}
            for k_src, k_dst in [
                ("entry", "entry_price"),
                ("sl", "stop_loss"),
                ("tp", "take_profit"),
                ("qty", "quantity"),
                ("risk", "risk_budget_usdt"),
            ]:
                if arguments.get(k_src) is not None:
                    exec_params[k_dst] = float(arguments[k_src])
            if exec_params:
                exec_params["symbol"] = str(arguments["symbol"]).upper()
                exec_params["direction"] = str(arguments["action"]).upper()
                exec_params.setdefault("order_type", "LIMIT")
                exec_params.setdefault("tif", "GTX")

            hypotheses = {
                "LONG": {
                    "evidence": str(arguments["long_ev"]),
                    "counter_evidence": str(arguments["long_counter"]),
                    "invalidation": str(arguments["long_inv"]),
                },
                "SHORT": {
                    "evidence": str(arguments["short_ev"]),
                    "counter_evidence": str(arguments["short_counter"]),
                    "invalidation": str(arguments["short_inv"]),
                },
                "WAIT": {
                    "waiting_for": str(arguments["wait_for"]),
                    "expires_in_min": 60.0,
                    "no_passive_order_reason": str(arguments.get("no_passive_reason") or ""),
                },
            }
            return ds.lock_decision_card(
                snapshot_id=str(arguments["snapshot_id"]),
                opportunity_id=str(arguments["opportunity_id"]),
                symbol=str(arguments["symbol"]).upper(),
                chosen_action=str(arguments["action"]).upper(),
                hypotheses=hypotheses,
                execution_params=exec_params or None,
                no_passive_order_reason=str(arguments.get("no_passive_reason") or ""),
                trigger_source="MCP",
            )

        from .client import BinanceClient

        if name == "desk_status":
            from .snapshot import SnapshotService

            with BinanceClient(settings) as client:
                snap = SnapshotService(client, settings).collect(include_market=False)
                return {
                    "environment": settings.environment_name,
                    "allow_trading": settings.allow_trading,
                    "total_equity_usdt": snap.total_equity_usdt,
                    "available_usdt": snap.futures_available_usdt,
                    "positions": [p.model_dump() for p in snap.futures_positions],
                    "open_orders": [o.model_dump() for o in snap.open_orders],
                    "errors": snap.errors,
                }

        if name == "desk_pulse_facts":
            from .facts import build_fact_snapshot, format_facts_report
            from .pulse import run_market_pulse

            with BinanceClient(settings) as client:
                raw_pulse = run_market_pulse(client, settings, include_tg=False)
                snap_obj = build_fact_snapshot(
                    raw_pulse,
                    data_dir=settings.data_dir,
                    persist=bool(arguments.get("persist_snapshot", True)),
                )
                return {
                    "snapshot_id": snap_obj.get("snapshot_id"),
                    "markdown": format_facts_report(snap_obj),
                }

        if name == "desk_research_structure":
            from .research import format_research_report, research_structure

            sym = str(arguments["symbol"]).strip().upper()
            with BinanceClient(settings) as client:
                data = research_structure(client, sym)
                return {"symbol": sym, "markdown": format_research_report("structure", data), "data": data}

        if name == "desk_research_flow":
            from .research import format_research_report, research_flow

            sym = str(arguments["symbol"]).strip().upper()
            with BinanceClient(settings) as client:
                data = research_flow(client, sym)
                return {"symbol": sym, "markdown": format_research_report("flow", data), "data": data}

        if name == "desk_size_position":
            from .sizing import calculate_position_size
            from .snapshot import SnapshotService

            sym = str(arguments["symbol"]).strip().upper()
            with BinanceClient(settings) as client:
                snap = SnapshotService(client, settings).collect(include_market=False)
                equity = float(snap.total_equity_usdt or 1000.0)
                rules = client.get_futures_symbol_rules(sym)
                res = calculate_position_size(
                    symbol=sym,
                    side=str(arguments["side"]).upper(),
                    equity_usdt=equity,
                    risk_usdt=float(arguments["risk_usdt"]),
                    entry_price=float(arguments["entry"]),
                    stop_price=float(arguments["stop"]),
                    take_profit_price=(float(arguments["tp"]) if arguments.get("tp") is not None else None),
                    step_size=float(rules.get("step_size", 0.001)),
                    tick_size=float(rules.get("tick_size", 0.01)),
                    min_qty=float(rules.get("min_qty", 0.001)),
                    min_notional_usdt=float(rules.get("min_notional", 5.0)),
                    max_leverage=settings.max_futures_leverage,
                )
                return res.model_dump()

        if name == "desk_scorecard":
            from .analytics import build_scorecard_summary

            days = int(arguments.get("days", 7))
            with BinanceClient(settings) as client:
                return build_scorecard_summary(client, settings, days=days)

        if name == "desk_quick_order":
            from .planner import TradePlanner

            with BinanceClient(settings) as client:
                planner = TradePlanner(client, settings)
                return planner.quick_order(
                    symbol=str(arguments["symbol"]).strip().upper(),
                    side=str(arguments["side"]).strip().upper(),
                    entry_price=float(arguments["entry"]),
                    stop_loss=float(arguments["sl"]),
                    take_profit=(float(arguments["tp"]) if arguments.get("tp") is not None else None),
                    partial_tp=(float(arguments["partial_tp"]) if arguments.get("partial_tp") is not None else None),
                    risk_usdt=(float(arguments["risk"]) if arguments.get("risk") is not None else None),
                    quantity=(float(arguments["qty"]) if arguments.get("qty") is not None else None),
                    order_type=str(arguments.get("order_type", "LIMIT")).upper(),
                    time_in_force=str(arguments.get("tif", "GTX")).upper(),
                    autonomous=bool(arguments.get("autonomous", True)),
                    decision_card_id=(str(arguments["card_id"]) if arguments.get("card_id") else None),
                    on_card_mismatch="reject",
                    user_approval=str(arguments["approve"]),
                )

        raise KeyError(f"Unknown MCP tool: {name}")

    def handle_message(self, msg: dict[str, Any]) -> dict[str, Any] | None:
        """Process one JSON-RPC 2.0 request and return a response dict (or None for notifications)."""
        req_id = msg.get("id")
        method = msg.get("method", "")
        params = msg.get("params") or {}

        # Notifications have no `id` and expect no reply
        if req_id is None and method.startswith("notifications/"):
            return None

        try:
            if method == "initialize":
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "protocolVersion": PROTOCOL_VERSION,
                        "capabilities": {"tools": {"listChanged": False}},
                        "serverInfo": SERVER_INFO,
                    },
                }

            if method == "ping":
                return {"jsonrpc": "2.0", "id": req_id, "result": {}}

            if method == "tools/list":
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {"tools": get_tool_definitions()},
                }

            if method == "tools/call":
                tool_name = str(params.get("name") or "")
                tool_args = params.get("arguments") or {}
                if not isinstance(tool_args, dict):
                    raise ValueError("Tool arguments must be a JSON object.")
                try:
                    output = self.execute_tool(tool_name, tool_args)
                    text = (
                        output
                        if isinstance(output, str)
                        else json.dumps(output, ensure_ascii=False, indent=2, default=str)
                    )
                    return {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "content": [{"type": "text", "text": text}],
                            "isError": False,
                        },
                    }
                except Exception as exc:
                    return {
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "content": [{"type": "text", "text": f"Error executing {tool_name}: {exc}"}],
                            "isError": True,
                        },
                    }

            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32601, "message": f"Method not found: {method}"},
            }
        except Exception as exc:
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {
                    "code": -32603,
                    "message": str(exc),
                    "data": traceback.format_exc(limit=4),
                },
            }

    def serve_stdio(self) -> int:
        """Run line-delimited JSON-RPC 2.0 MCP loop on stdin/stdout."""
        for raw_line in sys.stdin:
            line = raw_line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except json.JSONDecodeError as exc:
                err_resp = {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32700, "message": f"Parse error: {exc}"},
                }
                sys.stdout.write(json.dumps(err_resp, ensure_ascii=False) + "\n")
                sys.stdout.flush()
                continue

            resp = self.handle_message(msg)
            if resp is not None:
                sys.stdout.write(json.dumps(resp, ensure_ascii=False) + "\n")
                sys.stdout.flush()
        return 0


def main() -> int:
    return DeskMCPServer().serve_stdio()


if __name__ == "__main__":
    raise SystemExit(main())
