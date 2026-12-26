from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from binance_assistant.cockpit import create_app
from binance_assistant.config import Settings
from binance_assistant.guard_manager import EmbeddedGuardManager, _persisted_guards_path
from binance_assistant.planner import load_active_guards


class _FakeGuardClient:
    def __init__(self, symbol: str = "SOLUSDT", mark_px: float = 54.80) -> None:
        self.symbol = symbol
        self.mark_px = mark_px
        self.position_open = True
        self.qty = 1.61
        self.entry_px = 55.28
        self.open_algos: list[dict[str, Any]] = [
            {
                "algoId": 1001,
                "symbol": symbol,
                "side": "BUY",
                "positionSide": "SHORT",
                "orderType": "STOP_MARKET",
                "triggerPrice": "56.34",
                "closePosition": True,
            }
        ]
        self.created_algos: list[dict[str, Any]] = []
        self.cancelled_algos: list[int] = []

    def get_futures_positions(self, symbol: str | None = None) -> list[dict[str, Any]]:
        if not self.position_open:
            return []
        if symbol and symbol.upper() != self.symbol:
            return []
        return [
            {
                "symbol": self.symbol,
                "positionAmt": str(-self.qty),
                "positionSide": "SHORT",
                "entryPrice": str(self.entry_px),
                "markPrice": str(self.mark_px),
            }
        ]

    def get_futures_premium_index(self, symbol: str) -> dict[str, Any]:
        return {"symbol": symbol, "markPrice": str(self.mark_px)}

    def get_futures_klines(self, symbol: str, interval: str, limit: int = 2) -> list[list[Any]]:
        now_ms = int(time.time() * 1000)
        return [[now_ms - 60000, str(self.mark_px), str(self.mark_px), str(self.mark_px), str(self.mark_px), "10", now_ms + 60000]]

    def get_futures_open_algo_orders(self, symbol: str | None = None) -> list[dict[str, Any]]:
        return list(self.open_algos)

    def get_futures_open_orders(self, symbol: str | None = None) -> list[dict[str, Any]]:
        return []

    def get_futures_exchange_info(self) -> dict[str, Any]:
        return {
            "symbols": [
                {
                    "symbol": self.symbol,
                    "filters": [
                        {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                        {"filterType": "LOT_SIZE", "stepSize": "0.01", "minQty": "0.01"},
                    ],
                }
            ]
        }

    def create_futures_order(self, params: dict[str, Any], _token: Any) -> dict[str, Any]:
        return self.create_futures_algo_order(params, _token)

    def create_futures_algo_order(self, params: dict[str, Any], _token: Any) -> dict[str, Any]:
        aid = 2000 + len(self.created_algos) + 1
        rec = {
            "algoId": aid,
            "symbol": params["symbol"],
            "side": params["side"],
            "positionSide": params.get("positionSide", "SHORT"),
            "orderType": params["type"],
            "triggerPrice": str(params.get("triggerPrice") or params.get("stopPrice") or 0),
            "closePosition": bool(params.get("closePosition", False)),
        }
        self.created_algos.append(rec)
        self.open_algos.append(rec)
        return rec

    def cancel_futures_algo_order(self, symbol: str, algo_id: int, _token: Any) -> dict[str, Any]:
        self.cancelled_algos.append(int(algo_id))
        self.open_algos = [o for o in self.open_algos if int(o["algoId"]) != int(algo_id)]
        return {"algoId": algo_id, "code": "200", "msg": "success"}

    def close(self) -> None:
        return None


def _make_settings(tmp_path: Path) -> Settings:
    return Settings(
        binance_api_key="test_key",
        binance_api_secret="test_secret",
        allow_trading=True,
        custom_data_dir=tmp_path,
        binance_testnet=False,
    )


def test_cockpit_embedded_guard_lifecycle_and_breakeven(tmp_path: Path) -> None:
    cfg = _make_settings(tmp_path)
    fake_client = _FakeGuardClient(symbol="SOLUSDT", mark_px=54.80)
    app = create_app(
        settings=cfg,
        client_factory=lambda _c: fake_client,
        enable_embedded_guards=True,
        guard_client_factory=lambda: fake_client,
    )

    with TestClient(app) as tc:
        resp = tc.post(
            "/api/guards/be",
            json={
                "symbol": "SOLUSDT",
                "position_side": "SHORT",
                "be_trigger": 54.28,
                "be_sl": 55.21,
                "lock_trigger": 52.85,
                "lock_sl": 53.75,
                "poll_seconds": 0.05,
                "user_approval": "unit test cockpit embedded guard",
            },
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["status"] == "DELEGATED_TO_COCKPIT"
        assert body["hosted_by"] == "cockpit_8890"

        # Verify /api/health and active_guards.json report hosted_by=cockpit_8890
        time.sleep(0.15)
        health = tc.get("/api/health").json()
        assert health["embedded_guards_active"] == 1
        guards = load_active_guards(tmp_path, prune_dead=True)
        assert "be_SOLUSDT_SHORT" in guards
        assert guards["be_SOLUSDT_SHORT"]["hosted_by"] == "cockpit_8890"
        assert _persisted_guards_path(tmp_path).exists()

        # Simulate price dropping past 54.28 -> automatic breakeven SL move to 55.21
        fake_client.mark_px = 54.10
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            if any(float(o["triggerPrice"]) == 55.21 for o in fake_client.created_algos):
                break
            time.sleep(0.05)
        assert any(float(o["triggerPrice"]) == 55.21 for o in fake_client.created_algos)

        # Simulate position close -> thread exits and clears cockpit_guards.json
        fake_client.position_open = False
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            if tc.get("/api/guards").json()["guards"] == []:
                break
            time.sleep(0.05)
        assert tc.get("/api/guards").json()["guards"] == []
        persisted = json.loads(_persisted_guards_path(tmp_path).read_text(encoding="utf-8"))
        assert "be_SOLUSDT_SHORT" not in persisted


def test_embedded_guard_manager_auto_restores_after_restart(tmp_path: Path) -> None:
    cfg = _make_settings(tmp_path)
    fake_client = _FakeGuardClient(symbol="SOLUSDT", mark_px=54.80)

    # First cockpit instance registers a guard then shuts down cleanly
    mgr1 = EmbeddedGuardManager(cfg, client_factory=lambda: fake_client)
    mgr1.start_be_guard(
        symbol="SOLUSDT",
        position_side="SHORT",
        be_trigger=54.28,
        be_sl=55.21,
        poll_seconds=0.05,
        user_approval="persist across restart",
    )
    time.sleep(0.1)
    mgr1.stop_all()

    # Persisted spec must survive cockpit shutdown
    persisted = json.loads(_persisted_guards_path(tmp_path).read_text(encoding="utf-8"))
    assert "be_SOLUSDT_SHORT" in persisted

    # Second cockpit instance boots and auto-restores the guard
    mgr2 = EmbeddedGuardManager(cfg, client_factory=lambda: fake_client)
    restored = mgr2.restore_persisted()
    assert len(restored) == 1
    assert restored[0]["symbol"] == "SOLUSDT"
    time.sleep(0.1)
    assert len(mgr2.list_guards()) == 1
    mgr2.stop_all()
