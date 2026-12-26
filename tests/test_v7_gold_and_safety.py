from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest

from binance_assistant.client import BinanceClient
from binance_assistant.config import Settings
from binance_assistant.market_calendar import get_comex_gold_session
from binance_assistant.planner import ActionPlanner, RiskGuardrailError
from binance_assistant.pulse import format_pulse_report


def _make_settings(tmp_path: Path, allow_trading: bool = True) -> Settings:
    return Settings(
        _env_file=None,
        binance_api_key="test-key",
        binance_api_secret="test-secret",
        binance_testnet=True,
        allow_trading=allow_trading,
        max_single_order_usdt=2000.0,
        max_futures_leverage=50,
        default_futures_leverage=20,
        custom_data_dir=tmp_path,
    )


def test_comex_gold_session_states() -> None:
    # Saturday 10:00 UTC -> COMEX weekend closed
    sat = get_comex_gold_session(datetime(2026, 12, 26, 10, 0, tzinfo=timezone.utc))
    assert sat["status"] == "COMEX_WEEKEND_THIN"
    assert sat["is_weekend_closed"] is True
    assert sat["is_thin_liquidity"] is True

    # Christmas Day 2026-12-25 14:00 UTC (09:00 EST) -> holiday thin
    xmas = get_comex_gold_session(datetime(2026, 12, 25, 14, 0, tzinfo=timezone.utc))
    assert xmas["status"] == "COMEX_HOLIDAY_THIN"
    assert xmas["is_holiday_closed"] is True

    # Daily maintenance break: Tue 2026-12-22 22:30 UTC (17:30 EST)
    brk = get_comex_gold_session(datetime(2026, 12, 22, 22, 30, tzinfo=timezone.utc))
    assert brk["status"] == "COMEX_DAILY_BREAK"
    assert brk["is_daily_break"] is True

    # Normal active session: Tue 2026-12-22 15:00 UTC (10:00 EST)
    op = get_comex_gold_session(datetime(2026, 12, 22, 15, 0, tzinfo=timezone.utc))
    assert op["status"] == "COMEX_OPEN"
    assert op["is_thin_liquidity"] is False


def test_gold_dual_slot_unlocks_only_after_breakeven_and_caps_combined_8x_notional(tmp_path: Path) -> None:
    state: dict[str, Any] = {
        "positions": [
            {"symbol": "XAUUSDT", "positionAmt": "0.10", "entryPrice": "3600.0", "markPrice": "3650.0", "positionSide": "LONG"}
        ],
        "algo_orders": {
            # Slot 1 NOT breakeven yet (SL 3550 < entry 3600)
            "XAUUSDT": [
                {"symbol": "XAUUSDT", "orderType": "STOP_MARKET", "side": "SELL", "positionSide": "LONG", "triggerPrice": "3550.0"}
            ]
        },
    }

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v1/positionSide/dual":
            return httpx.Response(200, json={"dualSidePosition": True})
        if path == "/fapi/v2/account":
            return httpx.Response(200, json={"totalWalletBalance": "100.0", "totalMarginBalance": "100.0", "availableBalance": "90.0"})
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(200, json=state["positions"])
        if path == "/fapi/v1/openAlgoOrders":
            sym = request.url.params.get("symbol", "")
            return httpx.Response(200, json=state["algo_orders"].get(sym, []))
        if path == "/fapi/v1/openOrders":
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/income":
            return httpx.Response(200, json=[])
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        slot2_order = {
            "entry": {"side": "SELL", "type": "LIMIT", "quantity": 0.08, "price": 3650.0},
            "stop_loss": {"stopPrice": 3695.0},  # 1.23% >= 1.0% floor, risk ~3.8U
            "take_profit": {"stopPrice": 3550.0},
            "leverage": 20,
            "atr_1h_pct": 0.5,
        }

        # 1) Slot 1 NOT breakeven -> Slot 2 BLOCKED
        with pytest.raises(RiskGuardrailError, match="尚未锁保本|未保本风险不翻倍"):
            planner.create_plan("futures_bracket", "FUTURES", "XAUUSDT", dict(slot2_order), autonomous=True)

        # 2) Move Slot 1 SL above entry (BE-locked: 3630 > 3600) -> Slot 2 UNLOCKED!
        # Combined gross notional = 365 + 292 = 657U <= 800U (8x RiskEquity)
        state["algo_orders"]["XAUUSDT"][0]["triggerPrice"] = "3630.0"
        plan_ok = planner.create_plan("futures_bracket", "FUTURES", "XAUUSDT", dict(slot2_order), autonomous=True)
        assert plan_ok.status == "PENDING"

        # 3) Combined gross notional > 8x RiskEquity (existing 365U + new 547.5U = 912.5U > 800U) -> BLOCKED!
        too_big = dict(slot2_order)
        too_big["entry"] = {"side": "SELL", "type": "LIMIT", "quantity": 0.15, "price": 3650.0}
        with pytest.raises(RiskGuardrailError, match="双槽合计名义价值.*8x RiskEquity"):
            planner.create_plan("futures_bracket", "FUTURES", "XAUUSDT", too_big, autonomous=True)

        # 4) Already 2 active gold slots -> 3rd BLOCKED!
        state["positions"].append(
            {"symbol": "XAUUSDT", "positionAmt": "-0.05", "entryPrice": "3650.0", "markPrice": "3640.0", "positionSide": "SHORT"}
        )
        with pytest.raises(RiskGuardrailError, match="上限 2 笔"):
            planner.create_plan("futures_bracket", "FUTURES", "XAUUSDT", dict(slot2_order), autonomous=True)


def test_protect_position_decouples_hard_sl_from_invalid_trailing_when_fallback_enabled(tmp_path: Path) -> None:
    posted: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v1/exchangeInfo":
            return httpx.Response(
                200,
                json={
                    "symbols": [
                        {
                            "symbol": "ETHUSDT",
                            "filters": [
                                {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                                {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                                {"filterType": "MIN_NOTIONAL", "notional": "20.0"},
                            ],
                        }
                    ]
                },
            )
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "ETHUSDT",
                        "positionAmt": "0.158",
                        "entryPrice": "1574.0",
                        "markPrice": "1578.0",
                        "positionSide": "LONG",
                    }
                ],
            )
        if path in {"/fapi/v1/algoOrder", "/fapi/v1/order"}:
            params = dict(request.url.params)
            posted.append(params)
            return httpx.Response(200, json={"algoId": 900 + len(posted), "orderId": 900 + len(posted), "algoStatus": "NEW"})
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        # Replicate exact live bug: trail_cb=None (falls back to ~3.0%) with trail_cb2=2.4% (< trail_cb)
        res = planner.protect_position(
            symbol="ETHUSDT",
            stop_loss=1545.0,
            user_approval="测试防裸奔解耦",
            tp1=1625.0,
            tp1_ratio=0.35,
            tp2=1715.0,
            trail_activate=1625.0,
            trail_cb=None,
            trail_cb2=2.4,
            position_side="LONG",
            allow_trailing_fallback=True,
        )
        assert res["status"] == "PROTECTED"
        assert "hard_sl" in res["orders"]
        assert "tp1" in res["orders"]
        assert "tp2" in res["orders"]
        assert "trail_1" not in res["orders"]
        assert any("防裸奔解耦" in w for w in res["warnings"])
        # Hard SL must be posted first!
        assert posted[0]["type"] == "STOP_MARKET"


def test_format_pulse_report_renders_always_on_gold_intel_panel() -> None:
    rep = {
        "equity_usdt": 110.0,
        "risk_equity_usdt": 97.5,
        "available_usdt": 85.0,
        "btc_change_24h_pct": 3.5,
        "benchmarks": {"BTCUSDT": 3.5, "US_EQUITY_BASKET": 1.2, "CN_HK_AI_BASKET": 0.9, "XAUUSDT": 1.6},
        "regime": {"regime": "CRYPTO_TREND_UP", "btc_4h_trend": "BULLISH", "btc_4h_adx": 27.0, "breadth_up_pct": 85.0},
        "session": {"session_label": "常规加密时段", "us_equity_status": "US_CLOSED_HOLIDAY"},
        "gold_intel": {
            "symbol": "XAUUSDT",
            "mark_price": 3645.0,
            "change_24h_pct": 1.6,
            "trend_4h": "BULLISH",
            "ema20_1h": 3641.2,
            "ema20_4h": 3622.5,
            "atr_1h_pct": 0.31,
            "atr_4h_pct": 0.62,
            "funding_rate_pct": 0.01,
            "spread_bps": 0.3,
            "top_bid_wall": {"price": 3644.1, "usdt": 180000.0},
            "top_ask_wall": {"price": 3646.5, "usdt": 210000.0},
            "comex_session": {"status": "COMEX_HOLIDAY_THIN", "is_thin_liquidity": True},
            "upper_wall": {"type": "3D_6D_SHELF", "price": 3665.76, "room_r": 0.52},
            "lower_wall": {"type": "1D_EMA20", "price": 3590.0, "room_r": 1.4},
            "slots": {"used": 0, "max": 2, "un_be": 0, "slot2_unlocked": True, "notional_x_risk_equity": 0.0},
        },
        "positions": [],
        "pending_orders": [],
        "long_challengers": [],
        "short_challengers": [],
        "action_queue": [],
    }
    md = format_pulse_report(rep)
    assert "黄金专属常驻情报栏" in md
    assert "COMEX_HOLIDAY_THIN" in md
    assert "3645.0" in md
    assert "黄金槽 `0/2`" in md


def test_rest_oco_register_cockpit_be_zero_cloud_trailing_and_passes_tp1_order_id(tmp_path: Path) -> None:
    """REST OCO with register_cockpit_be=True must NEVER place TRAILING_STOP_MARKET
    (even when tp1/trail_activate/trail_cb are present) and must pass tp1_order_id into M2_Champ."""
    import time
    from binance_assistant.guard_manager import EmbeddedGuardManager
    from binance_assistant.state_store import default_state_store

    posted_algos: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v1/exchangeInfo":
                return httpx.Response(
                    200,
                    json={
                        "symbols": [
                            {
                                "symbol": "ENAUSDT",
                                "filters": [
                                    {"filterType": "PRICE_FILTER", "tickSize": "0.0001"},
                                    {"filterType": "LOT_SIZE", "stepSize": "1", "minQty": "1"},
                                    {"filterType": "MIN_NOTIONAL", "notional": "5.0"},
                                ],
                            }
                        ]
                    },
                )
            if path == "/fapi/v2/account":
                return httpx.Response(
                    200,
                    json={"totalWalletBalance": "100.0", "totalMarginBalance": "100.0", "availableBalance": "80.0"},
                )
            if path == "/fapi/v1/openOrders":
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/order":
                return httpx.Response(
                    200,
                    json={"orderId": 71001, "symbol": "ENAUSDT", "status": "FILLED", "executedQty": "600"},
                )
            if path == "/fapi/v2/positionRisk":
                return httpx.Response(
                    200,
                    json=[
                        {
                            "symbol": "ENAUSDT",
                            "positionSide": "LONG",
                            "positionAmt": "600",
                            "entryPrice": "0.1000",
                            "markPrice": "0.1005",
                        }
                    ],
                )
            if path == "/fapi/v1/klines":
                return httpx.Response(
                    200,
                    json=[[i * 3600000, "0.100", "0.102", "0.098", "0.100", "1000"] for i in range(20)],
                )
            return httpx.Response(200, json=[])
        if request.method == "POST" and path == "/fapi/v1/algoOrder":
            params = dict(request.url.params)
            posted_algos.append(params)
            otype = params.get("type", "")
            is_tp1 = otype == "TAKE_PROFIT_MARKET" and str(params.get("closePosition", "")).lower() != "true"
            aid = 99123 if is_tp1 else (99000 + len(posted_algos))
            return httpx.Response(200, json={"algoId": aid, "algoStatus": "NEW"})
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)
    client = BinanceClient(settings, transport=httpx.MockTransport(handler))
    mgr = EmbeddedGuardManager(settings=settings, client_factory=lambda: client, state_store=store)
    try:
        mgr.start_oco_group(
            [
                {
                    "symbol": "ENAUSDT",
                    "order_id": 71001,
                    "side": "BUY",
                    "position_side": "LONG",
                    "sl": 0.0950,
                    "tp1": 0.1100,
                    "tp2": 0.1250,
                    "tp1_ratio": 0.35,
                    "trail_activate": 0.1100,
                    "trail_cb": 2.5,
                    "trail_cb2": 3.5,
                }
            ],
            user_approval="P0回归测试REST OCO禁云端追踪",
            group_id="oco_rest_p0",
            poll_seconds=0.05,
            register_cockpit_be=True,
        )
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            grp = store.get_oco_group("oco_rest_p0")
            if grp and grp["status"] == "COMPLETED_SINGLE":
                break
            time.sleep(0.05)

        grp = store.get_oco_group("oco_rest_p0")
        assert grp is not None and grp["status"] == "COMPLETED_SINGLE"
        types = [p.get("type") for p in posted_algos]
        assert "STOP_MARKET" in types
        assert "TAKE_PROFIT_MARKET" in types
        assert types.count("TRAILING_STOP_MARKET") == 0
        pol = mgr.exit_engine.get_policy("be_ENAUSDT_LONG")
        assert pol is not None
        assert pol.trim_order_id == 99123
    finally:
        mgr.stop_all()
        client.close()


def test_ws_fast_path_oco_register_cockpit_be_zero_cloud_trailing_and_handoff_on_sl_with_tp1_id(
    tmp_path: Path,
) -> None:
    """WS Fast-Path OCO with register_cockpit_be=True must place 0 TRAILING_STOP_MARKET,
    trigger on_be_handoff when only `sl` is set (no be_trigger/lock_trigger), and attach tp1_order_id."""
    import asyncio
    from binance_assistant.state_store import default_state_store
    from binance_assistant.ws_hub import FastOcoOrderRouter

    posted_algos: list[dict[str, Any]] = []
    handoffs: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v1/exchangeInfo":
                return httpx.Response(
                    200,
                    json={
                        "symbols": [
                            {
                                "symbol": "ENAUSDT",
                                "filters": [
                                    {"filterType": "PRICE_FILTER", "tickSize": "0.0001"},
                                    {"filterType": "LOT_SIZE", "stepSize": "1", "minQty": "1"},
                                    {"filterType": "MIN_NOTIONAL", "notional": "5.0"},
                                ],
                            }
                        ]
                    },
                )
            if path == "/fapi/v2/positionRisk":
                return httpx.Response(
                    200,
                    json=[
                        {
                            "symbol": "ENAUSDT",
                            "positionSide": "LONG",
                            "positionAmt": "600",
                            "entryPrice": "0.1000",
                            "markPrice": "0.1005",
                        }
                    ],
                )
            return httpx.Response(200, json=[])
        if request.method == "POST" and path == "/fapi/v1/algoOrder":
            params = dict(request.url.params)
            posted_algos.append(params)
            otype = params.get("type", "")
            is_tp1 = otype == "TAKE_PROFIT_MARKET" and str(params.get("closePosition", "")).lower() != "true"
            aid = 88888 if is_tp1 else (88000 + len(posted_algos))
            return httpx.Response(200, json={"algoId": aid, "algoStatus": "NEW"})
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)
    store.upsert_oco_group(
        group_id="oco_ws_p0",
        candidates=[
            {
                "symbol": "ENAUSDT",
                "order_id": 72001,
                "side": "BUY",
                "position_side": "LONG",
                "sl": 0.0950,
                "tp1": 0.1100,
                "tp2": 0.1250,
                "tp1_ratio": 0.35,
                # Intentionally NO be_trigger/lock_trigger; and explicit trail params to verify hard lock
                "trail_activate": 0.1100,
                "trail_cb": 2.5,
            }
        ],
        user_approval="P0回归测试WS OCO禁云端追踪与sl交接",
        register_cockpit_be=True,
    )
    client = BinanceClient(settings, transport=httpx.MockTransport(handler))
    fp = FastOcoOrderRouter(
        settings=settings,
        client_factory=lambda: client,
        state_store=store,
        on_be_handoff=lambda c: handoffs.append(dict(c)),
    )
    try:
        res = asyncio.run(
            fp.on_order_update(
                {
                    "order_id": 72001,
                    "symbol": "ENAUSDT",
                    "status": "FILLED",
                    "executed_qty": "600",
                }
            )
        )
        assert res is not None and res["event"] == "OCO_FILLED"
        types = [p.get("type") for p in posted_algos]
        assert "STOP_MARKET" in types
        assert "TAKE_PROFIT_MARKET" in types
        assert types.count("TRAILING_STOP_MARKET") == 0
        assert len(handoffs) == 1
        assert handoffs[0]["symbol"] == "ENAUSDT"
        assert handoffs[0]["tp1_order_id"] == 88888
    finally:
        client.close()


def test_pulse_flags_m2_cloud_trailing_conflict_and_reads_oco_sl_lineage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Pulse must emit P0 M2_CLOUD_TRAILING_CONFLICT when M2_Champ coexists with cloud TRAILING_STOP_MARKET,
    and must read `sl` (not only `stop_loss`) from active OCO candidates into pending order lineage."""
    from binance_assistant import pulse as pulse_mod
    from binance_assistant.state_store import default_state_store

    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)
    store.upsert_position_guard(
        "be_ENAUSDT_LONG",
        {
            "symbol": "ENAUSDT",
            "position_side": "LONG",
            "be_trigger": 0.109,
            "be_sl": 0.1002,
        },
        stage="INIT",
        active=True,
        policy_version="m2_champ_v1",
        policy_json={
            "policy_version": "m2_champ_v1",
            "stage": "INIT",
            "initial_sl": 0.095,
            "be_trigger": 0.109,
            "trim_price": 0.112,
        },
    )
    store.upsert_oco_group(
        group_id="oco_lineage_sl",
        candidates=[
            {
                "symbol": "ETHUSDT",
                "order_id": 55501,
                "side": "BUY",
                "position_side": "LONG",
                "sl": 2900.0,
                "tp1": 3150.0,
                "entry_price": 3000.0,
            }
        ],
        user_approval="测试OCO sl血缘读取",
    )

    now_ms = int(datetime(2026, 12, 22, 15, 0, tzinfo=timezone.utc).timestamp() * 1000)

    def _kl(base: float, n: int = 40, step_ms: int = 3600_000) -> list[list[Any]]:
        return [
            [now_ms - (n - i) * step_ms, str(base), str(base * 1.01), str(base * 0.99), str(base), "1000", now_ms - (n - i - 1) * step_ms, "100000", 10, "500", "50000", "0"]
            for i in range(n)
        ]

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        sym = str(request.url.params.get("symbol") or "").upper()
        if path == "/fapi/v2/account":
            return httpx.Response(200, json={"totalMarginBalance": "100.0", "totalWalletBalance": "100.0", "availableBalance": "60.0"})
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "ENAUSDT",
                        "positionSide": "LONG",
                        "positionAmt": "600",
                        "entryPrice": "0.1000",
                        "markPrice": "0.1010",
                        "unRealizedProfit": "0.60",
                    }
                ],
            )
        if path == "/fapi/v1/openOrders":
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "ETHUSDT",
                        "orderId": 55501,
                        "side": "BUY",
                        "positionSide": "LONG",
                        "type": "LIMIT",
                        "price": "3000.0",
                        "origQty": "0.05",
                        "executedQty": "0",
                        "status": "NEW",
                        "time": now_ms - 600_000,
                    }
                ],
            )
        if path == "/fapi/v1/openAlgoOrders":
            if sym == "ENAUSDT":
                return httpx.Response(
                    200,
                    json=[
                        {"algoId": 1, "orderType": "STOP_MARKET", "side": "SELL", "positionSide": "LONG", "triggerPrice": "0.095", "closePosition": True},
                        {"algoId": 2, "orderType": "TRAILING_STOP_MARKET", "side": "SELL", "positionSide": "LONG", "activatePrice": "0.110", "callbackRate": "2.5"},
                    ],
                )
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/ticker/24hr":
            return httpx.Response(
                200,
                json=[
                    {"symbol": "BTCUSDT", "lastPrice": "50000", "priceChangePercent": "1.0", "highPrice": "50500", "lowPrice": "49500", "quoteVolume": "900000000"},
                    {"symbol": "ENAUSDT", "lastPrice": "0.101", "priceChangePercent": "2.0", "highPrice": "0.103", "lowPrice": "0.098", "quoteVolume": "120000000"},
                    {"symbol": "ETHUSDT", "lastPrice": "3020", "priceChangePercent": "1.2", "highPrice": "3050", "lowPrice": "2980", "quoteVolume": "600000000"},
                ],
            )
        if path == "/fapi/v1/klines":
            base = 0.101 if sym == "ENAUSDT" else (3020.0 if sym == "ETHUSDT" else 50000.0)
            return httpx.Response(200, json=_kl(base))
        if path == "/fapi/v1/depth":
            return httpx.Response(200, json={"bids": [["100", "10"]], "asks": [["100.01", "10"]]})
        return httpx.Response(200, json=[])

    seen_stop_prices: dict[str, float] = {}
    orig_zb = pulse_mod.evaluate_zero_base_reprice_gate

    def _spy_zb(*args: Any, **kwargs: Any) -> dict[str, Any]:
        sym_k = str(kwargs.get("symbol") or "").upper()
        if sym_k and kwargs.get("stop_price") is not None:
            seen_stop_prices[sym_k] = float(kwargs["stop_price"])
        return orig_zb(*args, **kwargs)

    monkeypatch.setattr(pulse_mod, "evaluate_zero_base_reprice_gate", _spy_zb)

    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        rep = pulse_mod.run_active_pulse(
            client,
            settings,
            top_challengers=1,
            now_utc=datetime(2026, 12, 22, 15, 0, tzinfo=timezone.utc),
        )
        ena_pos = next(p for p in rep["positions"] if p["symbol"] == "ENAUSDT")
        assert "M2_CLOUD_TRAILING_CONFLICT" in ena_pos["flags"]
        p0_hits = [
            a
            for a in rep["action_queue"]
            if a.get("priority") == "P0"
            and a.get("symbol") == "ENAUSDT"
            and a.get("flag") == "M2_CLOUD_TRAILING_CONFLICT"
        ]
        assert len(p0_hits) == 1
        assert seen_stop_prices.get("ETHUSDT") == pytest.approx(2900.0)


def test_pending_plans_auto_archives_expired_zombies_and_caps_active_50(tmp_path: Path) -> None:
    """Expired PENDING plans must be marked EXPIRED & archived out of pending_plans.json,
    and active plans must be capped at max_active_plans=50."""
    import json
    from datetime import timedelta
    from binance_assistant.models import ActionPlan

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(lambda req: httpx.Response(200, json={}))) as client:
        planner = ActionPlanner(client, settings)
        now = datetime.now(timezone.utc)
        past_iso = (now - timedelta(hours=2)).isoformat().replace("+00:00", "Z")
        fut_iso = (now + timedelta(hours=2)).isoformat().replace("+00:00", "Z")

        plans: dict[str, ActionPlan] = {}
        for i in range(2):
            pid = f"zombie_{i}"
            plans[pid] = ActionPlan(
                plan_id=pid,
                created_at=past_iso,
                expires_at=past_iso,
                status="PENDING",
                action="futures_order",
                market="FUTURES",
                symbol="BTCUSDT",
                payload_sha256="abc",
            )
        plans["active_pending"] = ActionPlan(
            plan_id="active_pending",
            created_at=now.isoformat().replace("+00:00", "Z"),
            expires_at=fut_iso,
            status="PENDING",
            action="futures_order",
            market="FUTURES",
            symbol="ETHUSDT",
            payload_sha256="def",
        )
        for i in range(55):
            pid = f"done_{i:02d}"
            ts = (now - timedelta(minutes=60 - i)).isoformat().replace("+00:00", "Z")
            plans[pid] = ActionPlan(
                plan_id=pid,
                created_at=ts,
                expires_at=ts,
                status="EXECUTED",
                action="futures_order",
                market="FUTURES",
                symbol="SOLUSDT",
                payload_sha256="ghi",
            )

        planner._save_plans_map(plans)
        active_rows = json.loads((settings.data_dir / "pending_plans.json").read_text(encoding="utf-8"))
        archive_rows = json.loads((settings.data_dir / "pending_plans_archive.json").read_text(encoding="utf-8"))

        active_ids = {r["plan_id"] for r in active_rows}
        archive_by_id = {r["plan_id"]: r for r in archive_rows}
        assert len(active_rows) <= 50
        assert "active_pending" in active_ids
        assert "zombie_0" not in active_ids and "zombie_1" not in active_ids
        assert archive_by_id["zombie_0"]["status"] == "EXPIRED"
        assert archive_by_id["zombie_1"]["status"] == "EXPIRED"


def test_sizing_rejects_stale_snapshot_over_24h_and_conftest_blocks_8890(tmp_path: Path) -> None:
    """PositionSizer must ignore latest_snapshot.json older than 24h, and conftest must block live 8890."""
    import json
    from datetime import timedelta
    from binance_assistant.models import AccountSnapshot
    from binance_assistant.sizing import PositionSizer

    # 1) conftest autouse fixture blocks live HTTP to 127.0.0.1:8890
    with pytest.raises(httpx.ConnectError, match="Blocked live HTTP request to cockpit 8890"):
        httpx.get("http://127.0.0.1:8890/api/health", timeout=0.5)

    # 2) Stale >24h snapshot ignored by PositionSizer._resolve_equity_usdt
    settings = Settings(
        _env_file=None,
        binance_api_key="",
        binance_api_secret="",
        custom_data_dir=tmp_path / "data",
    )
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    stale_ts = (datetime.now(timezone.utc) - timedelta(hours=30)).isoformat().replace("+00:00", "Z")
    snap = AccountSnapshot(timestamp_utc=stale_ts, total_equity_usdt=888.88)
    (settings.data_dir / "latest_snapshot.json").write_text(
        json.dumps(snap.model_dump(), ensure_ascii=False),
        encoding="utf-8",
    )
    with BinanceClient(settings, transport=httpx.MockTransport(lambda req: httpx.Response(200, json={}))) as client:
        sizer = PositionSizer(client, settings)
        eq, warns = sizer._resolve_equity_usdt()
        assert eq == pytest.approx(20.0)
        assert any("超过 24 小时" in w for w in warns)

