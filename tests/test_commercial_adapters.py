"""Regression tests for commercial onboarding, multi-agent adapters, MCP server, and release audit."""

from __future__ import annotations

import json
from pathlib import Path

from binance_assistant.agent_adapters import init_agent_adapters
from binance_assistant.config import load_settings
from binance_assistant.mcp_server import DeskMCPServer, get_tool_definitions
from binance_assistant.setup_wizard import run_setup_wizard


def test_setup_wizard_writes_safe_defaults_and_tg_channels(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    data_dir = tmp_path / "data"

    res = run_setup_wizard(
        env_path=env_file,
        data_dir=data_dir,
        non_interactive=True,
        overrides={
            "binance_testnet": True,
            "allow_trading": False,
            "max_single_order_usdt": 250,
            "max_futures_leverage": 5,
            "tg_channels": "demo_feed_a, @demo_feed_b",
        },
        skip_doctor=True,
    )
    assert res["environment"] == "testnet"
    assert res["allow_trading"] is False
    assert env_file.exists()

    loaded = load_settings(env_file)
    assert loaded.binance_testnet is True
    assert loaded.allow_trading is False
    assert loaded.max_single_order_usdt == 250.0
    assert loaded.max_futures_leverage == 5

    tg_cfg = json.loads((data_dir / "tg_channels.json").read_text(encoding="utf-8"))
    assert [c["handle"] for c in tg_cfg["channels"]] == ["demo_feed_a", "demo_feed_b"]


def test_agent_init_generates_all_runtime_configs(tmp_path: Path) -> None:
    res = init_agent_adapters(
        target="all",
        workspace_dir=tmp_path,
        repo_root=tmp_path,
        python_executable="/usr/bin/python3",
    )
    assert (tmp_path / "AGENTS.md").exists()
    assert (tmp_path / "CLAUDE.md").exists()
    assert (tmp_path / ".mcp.json").exists()
    assert (tmp_path / ".cursor" / "rules" / "binance-agent-desk.mdc").exists()
    assert (tmp_path / ".cursor" / "mcp.json").exists()
    assert (tmp_path / ".agents" / "rules" / "desk-constitution.md").exists()
    assert (tmp_path / "agents" / "mcp.config.generated.json").exists()

    mcp_json = json.loads((tmp_path / ".mcp.json").read_text(encoding="utf-8"))
    entry = mcp_json["mcpServers"]["binance-agent-desk"]
    assert entry["command"] == "/usr/bin/python3"
    assert entry["args"] == ["-m", "binance_assistant.mcp_server"]
    assert len(res["files_written"]) >= 6


def test_mcp_server_jsonrpc_handshake_and_tool_dispatch() -> None:
    calls: list[tuple[str, dict]] = []

    def fake_exec(name: str, args: dict):
        calls.append((name, args))
        return {"ok": True, "echo": name, "args": args}

    srv = DeskMCPServer(tool_executor=fake_exec)

    init_resp = srv.handle_message({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})
    assert init_resp is not None
    assert init_resp["result"]["serverInfo"]["name"] == "binance-agent-desk"

    # Notifications must return None
    assert srv.handle_message({"jsonrpc": "2.0", "method": "notifications/initialized"}) is None

    list_resp = srv.handle_message({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
    assert list_resp is not None
    tool_names = {t["name"] for t in list_resp["result"]["tools"]}
    assert {"desk_status", "desk_pulse_facts", "desk_size_position", "desk_decision_lock", "desk_quick_order"} <= tool_names
    assert len(get_tool_definitions()) >= 9

    call_resp = srv.handle_message(
        {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {"name": "desk_research_structure", "arguments": {"symbol": "BTCUSDT"}},
        }
    )
    assert call_resp is not None
    assert call_resp["result"]["isError"] is False
    payload = json.loads(call_resp["result"]["content"][0]["text"])
    assert payload["echo"] == "desk_research_structure"
    assert payload["args"] == {"symbol": "BTCUSDT"}
    assert len(calls) == 1

    # Unknown method returns standard JSON-RPC -32601
    err_resp = srv.handle_message({"jsonrpc": "2.0", "id": 4, "method": "unknown/method"})
    assert err_resp is not None
    assert err_resp["error"]["code"] == -32601


def test_release_privacy_audit_passes_cleanly() -> None:
    import importlib.util

    repo_root = Path(__file__).resolve().parents[1]
    audit_path = repo_root / "scripts" / "audit_release.py"
    spec = importlib.util.spec_from_file_location("audit_release", audit_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)

    violations = mod.audit_repository(repo_root)
    assert violations == [], f"Release privacy audit violations: {violations}"


def test_cli_help_renders_without_error() -> None:
    from binance_assistant.cli import _build_parser

    parser = _build_parser()
    help_text = parser.format_help()
    assert "setup" in help_text
    assert "agent-init" in help_text
    assert "mcp-serve" in help_text


def test_demo_cockpit_serves_real_ui_and_mock_data(tmp_path: Path) -> None:
    from fastapi.testclient import TestClient
    from binance_assistant.demo_cockpit import create_demo_cockpit_app

    app = create_demo_cockpit_app(data_dir=tmp_path / "demo_data", port=8895)
    client = TestClient(app)

    r_home = client.get("/")
    assert r_home.status_code == 200
    assert "Binance Agent Desk" in r_home.text

    r_ov = client.get("/api/overview")
    assert r_ov.status_code == 200
    ov = r_ov.json()
    assert ov["total_equity_usdt"] > 10000
    assert ov["unprotected_positions"] == []
    assert len(ov["futures_positions"]) == 2

    r_kl = client.get("/api/klines?symbol=BTCUSDT&interval=15m&limit=100")
    assert r_kl.status_code == 200
    assert len(r_kl.json()["bars"]) == 100


