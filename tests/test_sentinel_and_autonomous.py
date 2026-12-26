from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest

from binance_assistant.client import BinanceClient
from binance_assistant.config import Settings
from binance_assistant.planner import ActionPlanner, RiskGuardrailError
from binance_assistant.sentinel import parse_watch_levels, run_sentinel


def _make_settings(tmp_path: Path, allow_trading: bool = True) -> Settings:
    return Settings(
        _env_file=None,
        binance_api_key="test_key",
        binance_api_secret="test_secret",
        allow_trading=allow_trading,
        custom_data_dir=tmp_path,
        max_single_order_usdt=500.0,
        plan_ttl_seconds=180,
    )


def test_autonomous_guardrails_enforce_2u_risk_2_positions_and_4u_daily_breaker_while_manual_passes(
    tmp_path: Path,
) -> None:
    now_ms = int(time.time() * 1000)
    state = {
        "positions": [],
        "algo_orders": [],
        "income": [
            {"time": now_ms - 60000, "symbol": "BTCUSDT", "incomeType": "REALIZED_PNL", "income": "1.0"}
        ],
    }

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v1/positionSide/dual":
                return httpx.Response(200, json={"dualSidePosition": True})
            if path == "/fapi/v2/positionRisk":
                return httpx.Response(200, json=state["positions"])
            if path == "/fapi/v1/openAlgoOrders":
                return httpx.Response(200, json=state["algo_orders"])
            if path == "/fapi/v1/openOrders":
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/income":
                return httpx.Response(200, json=state["income"])
            return httpx.Response(200, json={})
        return httpx.Response(404, json={})

    settings = _make_settings(tmp_path, allow_trading=True)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)

        # 1) Single-trade risk > 2.0 U rejected for autonomous=True, allowed for manual (autonomous=False)
        oversized_params = {
            "entry": {"side": "BUY", "type": "LIMIT", "quantity": 0.3, "price": 1400.0},
            "stop_loss": {"stopPrice": 1390.0},
            "take_profit": {"stopPrice": 1430.0},
        }
        with pytest.raises(RiskGuardrailError, match="2.00 U"):
            planner.create_plan("futures_bracket", "FUTURES", "ETHUSDT", oversized_params, autonomous=True)

        manual_plan = planner.create_plan(
            "futures_bracket", "FUTURES", "ETHUSDT", oversized_params, autonomous=False
        )
        assert "_autonomous" not in manual_plan.params

        # 2) Same-bucket un-BE position (ETH CRYPTO_MAJOR) blocks 2nd CRYPTO_MAJOR LONG (BTC),
        #    while cross-bucket LONG (SOL CRYPTO_ALT) is ALLOWED within the 2-slot cap; moving ETH to BE unlocks BTC.
        state["positions"] = [
            {"symbol": "ETHUSDT", "positionAmt": "0.15", "entryPrice": "1400.0", "positionSide": "LONG"}
        ]
        state["algo_orders"] = [
            {
                "symbol": "ETHUSDT",
                "orderType": "STOP_MARKET",
                "side": "SELL",
                "positionSide": "LONG",
                "triggerPrice": "1390.0",
            }
        ]
        ok_params = {
            "entry": {"side": "BUY", "type": "LIMIT", "quantity": 0.1, "price": 55.0},
            "stop_loss": {"stopPrice": 40.0},
            "take_profit": {"stopPrice": 85.0},
        }
        btc_ok_params = {
            "entry": {"side": "BUY", "type": "LIMIT", "quantity": 0.002, "price": 47000.0},
            "stop_loss": {"stopPrice": 46500.0},
            "take_profit": {"stopPrice": 48500.0},
        }
        with pytest.raises(RiskGuardrailError, match="CRYPTO_MAJOR|同向"):
            planner.create_plan("futures_bracket", "FUTURES", "BTCUSDT", btc_ok_params, autonomous=True)

        # Cross-bucket SOLUSDT (CRYPTO_ALT) LONG passes even while ETHUSDT (CRYPTO_MAJOR) is un-BE!
        cross_plan = planner.create_plan(
            "futures_bracket", "FUTURES", "SOLUSDT", ok_params, autonomous=True
        )
        assert cross_plan.params.get("_autonomous") is True

        # Move ETH SL to breakeven (1402.0 >= 1400.0) -> now same-bucket BTC autonomous LONG also passes!
        state["algo_orders"][0]["triggerPrice"] = "1402.0"
        auto_plan = planner.create_plan(
            "futures_bracket", "FUTURES", "BTCUSDT", btc_ok_params, autonomous=True
        )
        assert auto_plan.params.get("_autonomous") is True

        # 3) BE-locked positions do NOT occupy regular slots; only 2 UN-BE positions block a 3rd
        state["positions"].append(
            {"symbol": "INITUSDT", "positionAmt": "-300", "entryPrice": "0.147", "positionSide": "SHORT"}
        )
        state["algo_orders"].append(
            {
                "symbol": "INITUSDT",
                "orderType": "STOP_MARKET",
                "side": "BUY",
                "positionSide": "SHORT",
                "triggerPrice": "0.151",
            }
        )
        # ETH is still BE-locked (1402 >= 1400), so only INIT is un-BE (1/2) -> BNB LONG PASSES!
        be_free_plan = planner.create_plan("futures_bracket", "FUTURES", "BNBUSDT", ok_params, autonomous=True)
        assert be_free_plan.params.get("_autonomous") is True
        # Move ETH SL back below entry -> now 2 un-BE regular positions (ETH + INIT) -> BLOCKS 3rd!
        state["algo_orders"][0]["triggerPrice"] = "1390.0"
        with pytest.raises(RiskGuardrailError, match="上限 2 笔"):
            planner.create_plan("futures_bracket", "FUTURES", "BNBUSDT", ok_params, autonomous=True)

        # 4) Daily BJT net loss <= -4.0 U triggers circuit breaker on BOTH create_plan AND execute_plan
        state["positions"] = []
        state["income"] = [
            {"time": now_ms - 60000, "symbol": "BTCUSDT", "incomeType": "REALIZED_PNL", "income": "-3.8"},
            {"time": now_ms - 60000, "symbol": "BTCUSDT", "incomeType": "COMMISSION", "income": "-0.3"},
        ]
        with pytest.raises(RiskGuardrailError, match="日内熔断"):
            planner.create_plan("futures_bracket", "FUTURES", "SOLUSDT", ok_params, autonomous=True)
        with pytest.raises(RiskGuardrailError, match="日内熔断"):
            planner.execute_plan(auto_plan.plan_id, user_approval="测试熔断拦截已生成自主预案")
        # Manual trade still NOT blocked by autonomous daily circuit breaker
        manual_during_cb = planner.create_plan(
            "futures_bracket", "FUTURES", "ETHUSDT", oversized_params, autonomous=False
        )
        assert manual_during_cb.status == "PENDING"


def test_sentinel_triggers_on_btc_key_level_breakout(tmp_path: Path) -> None:
    ticks = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(200, json=[])
        if path == "/fapi/v2/account":
            return httpx.Response(200, json={"totalMarginBalance": "24.75"})
        if path == "/fapi/v1/premiumIndex":
            ticks["n"] += 1
            px = "45800.0" if ticks["n"] == 1 else "46280.0"
            return httpx.Response(200, json={"symbol": "BTCUSDT", "markPrice": px})
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    levels = parse_watch_levels("BTCUSDT:ABOVE:46260,BTCUSDT:BELOW:45350")
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        evt = run_sentinel(
            client,
            settings,
            levels=levels,
            max_minutes=1.0,
            poll_seconds=0.01,
        )
        assert evt["event"] == "LEVEL_TRIGGERED"
        assert evt["symbol"] == "BTCUSDT"
        assert evt["direction"] == "ABOVE"
        assert evt["mark_price"] == 46280.0


def test_sentinel_triggers_on_position_closed_and_partial_fill(tmp_path: Path) -> None:
    state = {"pos_poll": 0}

    def handler_partial(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v2/positionRisk":
            state["pos_poll"] += 1
            qty = "0.303" if state["pos_poll"] <= 1 else "0.152"
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "ETHUSDT",
                        "positionAmt": qty,
                        "entryPrice": "1399.86",
                        "markPrice": "1422.0",
                        "positionSide": "LONG",
                    }
                ],
            )
        if path == "/fapi/v2/account":
            return httpx.Response(200, json={"totalMarginBalance": "25.5"})
        if path == "/fapi/v1/klines":
            return httpx.Response(200, json=[[0, "1400", "1405", "1399", "1404", "100"]])
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(handler_partial)) as client:
        evt_partial = run_sentinel(client, settings, max_minutes=1.0, poll_seconds=0.01)
        assert evt_partial["event"] == "POSITION_PARTIAL_FILL"
        assert evt_partial["symbol"] == "ETHUSDT"
        assert evt_partial["current_qty"] == 0.152

    state2 = {"pos_poll": 0}

    def handler_close(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v2/positionRisk":
            state2["pos_poll"] += 1
            if state2["pos_poll"] <= 1:
                return httpx.Response(
                    200,
                    json=[
                        {
                            "symbol": "INITUSDT",
                            "positionAmt": "-333.0",
                            "entryPrice": "0.14738",
                            "markPrice": "0.145",
                            "positionSide": "SHORT",
                        }
                    ],
                )
            return httpx.Response(200, json=[])
        if path == "/fapi/v2/account":
            return httpx.Response(200, json={"totalMarginBalance": "26.0"})
        if path == "/fapi/v1/klines":
            return httpx.Response(200, json=[[0, "0.147", "0.148", "0.146", "0.1465", "1000"]])
        return httpx.Response(200, json={})

    with BinanceClient(settings, transport=httpx.MockTransport(handler_close)) as client:
        evt_close = run_sentinel(client, settings, max_minutes=1.0, poll_seconds=0.01)
        assert evt_close["event"] == "POSITION_CLOSED"
        assert evt_close["closed_positions"][0]["symbol"] == "INITUSDT"


def test_sentinel_triggers_on_deadline(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/fapi/v2/positionRisk":
            return httpx.Response(200, json=[])
        if request.url.path == "/fapi/v2/account":
            return httpx.Response(200, json={"totalMarginBalance": "24.75"})
        return httpx.Response(200, json={})

    bjt = timezone(timedelta(hours=8))
    target_bjt = (datetime.now(timezone.utc).astimezone(bjt) + timedelta(minutes=10)).strftime("%H:%M")
    assert len(target_bjt) == 5

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        evt = run_sentinel(
            client,
            settings,
            max_minutes=0.0005,
            poll_seconds=0.01,
        )
        assert evt["event"] == "DEADLINE_REACHED"


def test_sentinel_catches_1m_flash_wick_after_start_without_historical_false_fire(tmp_path: Path) -> None:
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    state = {"kline_calls": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(200, json=[])
        if path == "/fapi/v2/account":
            return httpx.Response(200, json={"totalMarginBalance": "16.10"})
        if path == "/fapi/v1/premiumIndex":
            # Mark price already bounced back above 46080 on every poll
            return httpx.Response(200, json={"symbol": "BTCUSDT", "markPrice": "46630.0"})
        if path == "/fapi/v1/klines":
            state["kline_calls"] += 1
            if state["kline_calls"] == 1:
                # Historical pre-start candle touched 45800 -> MUST be ignored (zero false fire)
                return httpx.Response(
                    200,
                    json=[[now_ms - 120_000, "46500", "46600", "45800", "46550", "1000"]],
                )
            # Post-start 1m candle flashes down to 45866 and recovers to 46630 -> MUST trigger 1m_wick!
            return httpx.Response(
                200,
                json=[
                    [now_ms - 120_000, "46500", "46600", "45800", "46550", "1000"],
                    [now_ms + 60_000, "46600", "46700", "45866", "46630", "2500"],
                ],
            )
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    levels = parse_watch_levels("BTCUSDT:BELOW:46080")
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        evt = run_sentinel(
            client,
            settings,
            levels=levels,
            max_minutes=1.0,
            poll_seconds=0.01,
        )
        assert state["kline_calls"] == 2
        assert evt["event"] == "LEVEL_TRIGGERED"
        assert evt["symbol"] == "BTCUSDT"
        assert evt["direction"] == "BELOW"
        assert evt["trigger_source"] == "1m_wick"
        assert evt["wick_price"] == 45866.0
        assert evt["mark_price"] == 46630.0


def test_daily_fuse_baseline_isolates_pre_handover_manual_losses(tmp_path: Path) -> None:
    import json

    now_utc = datetime.now(timezone.utc)
    reset_utc = now_utc - timedelta(seconds=30)
    pre_ms = int((reset_utc - timedelta(seconds=60)).timestamp() * 1000)
    post_ms = int((reset_utc + timedelta(seconds=10)).timestamp() * 1000)

    (tmp_path / "daily_fuse_baseline.json").write_text(
        json.dumps({"reset_after_utc": reset_utc.isoformat().replace("+00:00", "Z")}),
        encoding="utf-8",
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/fapi/v1/income":
            return httpx.Response(
                200,
                json=[
                    {"time": pre_ms, "symbol": "FRAXUSDT", "incomeType": "REALIZED_PNL", "income": "-9.5"},
                    {"time": post_ms, "symbol": "BTCUSDT", "incomeType": "REALIZED_PNL", "income": "-1.2"},
                ],
            )
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        planner.data_dir = tmp_path
        daily = planner.get_today_bjt_net_pnl()
        assert daily["net_total"] == pytest.approx(-1.2)
        assert daily["fills"] == 1
        assert daily["baseline_reset_utc"] is not None


def test_accel_and_compound_risk_budget_allows_3rd_slot_when_breakeven_and_caps_portfolio_risk(tmp_path: Path) -> None:
    state = {
        "equity": "100.0",
        "positions": [
            {"symbol": "ETHUSDT", "positionAmt": "0.10", "entryPrice": "1500.0", "positionSide": "LONG"},
            {"symbol": "BTCUSDT", "positionAmt": "-0.005", "entryPrice": "46000.0", "positionSide": "SHORT"},
        ],
        "algo_orders": {
            # ETH already at breakeven (SL 1505 >= 1500) -> 0 live risk!
            "ETHUSDT": [{"symbol": "ETHUSDT", "orderType": "STOP_MARKET", "side": "SELL", "positionSide": "LONG", "triggerPrice": "1505.0"}],
            # BTC unprotected SHORT (SL 47000 -> live risk 5.00 U)
            "BTCUSDT": [{"symbol": "BTCUSDT", "orderType": "STOP_MARKET", "side": "BUY", "positionSide": "SHORT", "triggerPrice": "47000.0"}],
        },
    }

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v1/positionSide/dual":
            return httpx.Response(200, json={"dualSidePosition": True})
        if path == "/fapi/v2/account":
            return httpx.Response(200, json={"totalMarginBalance": state["equity"]})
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

    settings = _make_settings(tmp_path, allow_trading=True)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        planner.data_dir = tmp_path

        # 1) accel_80_300u (100U): 3rd slot LONG with 7.0 U risk -> total unprotected risk 5.0 + ~7.20 = 12.20 U <= 13.0 U -> PASS!
        us_open_utc = datetime(2026, 12, 22, 15, 30, tzinfo=timezone.utc)
        ok_3rd = {
            "entry": {"side": "BUY", "type": "LIMIT", "quantity": 1.4, "price": 150.0},
            "stop_loss": {"stopPrice": 145.0},
            "take_profit": {"stopPrice": 168.0},
            "now_utc": us_open_utc,
        }
        plan_3rd = planner.create_plan("futures_bracket", "FUTURES", "ANTUSDT", ok_3rd, autonomous=True)
        assert plan_3rd.params.get("_autonomous") is True

        # 2) accel_80_300u (100U): 3rd slot LONG with 8.0 U risk -> total unprotected risk 5.0 + ~8.24 > 13.0 U -> BLOCKED by 13% cap!
        over_13pct = {
            "entry": {"side": "BUY", "type": "LIMIT", "quantity": 1.6, "price": 150.0},
            "stop_loss": {"stopPrice": 145.0},
            "take_profit": {"stopPrice": 168.0},
            "now_utc": us_open_utc,
        }
        with pytest.raises(RiskGuardrailError, match="13% 上限"):
            planner.create_plan("futures_bracket", "FUTURES", "ANTUSDT", over_13pct, autonomous=True)

        # 3) compound_300_800u (300U): live risk 15.0 U + new 13.0 U = 28.0 U > 9% (27.0 U) -> BLOCKED by 9% cap!
        state["equity"] = "300.0"
        state["positions"][1]["positionAmt"] = "-0.015"  # 0.015 * 1000 = 15.0 U live risk
        over_9pct_300u = {
            "entry": {"side": "BUY", "type": "LIMIT", "quantity": 2.6, "price": 150.0},
            "stop_loss": {"stopPrice": 145.0},
            "take_profit": {"stopPrice": 168.0},
            "now_utc": us_open_utc,
        }
        with pytest.raises(RiskGuardrailError, match="9% 上限"):
            planner.create_plan("futures_bracket", "FUTURES", "ANTUSDT", over_9pct_300u, autonomous=True)

        # 4) If ETH is NOT at breakeven (2 unprotected positions already):
        #    - oversized 3rd trade (7.57 + 7.35 = 14.92 U > 13% cap) is STILL blocked by 13% cap!
        #    - smaller cross-bucket 3rd trade within 13% cap PASSES (accel_80_300u allows 3 un-BE slots).
        state["equity"] = "100.0"
        state["positions"][1]["positionAmt"] = "-0.005"
        state["algo_orders"]["ETHUSDT"][0]["triggerPrice"] = "1480.0"
        with pytest.raises(RiskGuardrailError, match="13% 上限"):
            planner.create_plan("futures_bracket", "FUTURES", "ANTUSDT", ok_3rd, autonomous=True)
        small_3rd = {
            "entry": {"side": "BUY", "type": "LIMIT", "quantity": 0.6, "price": 150.0},
            "stop_loss": {"stopPrice": 145.0},
            "take_profit": {"stopPrice": 168.0},
            "now_utc": us_open_utc,
        }
        plan_small_3rd = planner.create_plan("futures_bracket", "FUTURES", "ANTUSDT", small_3rd, autonomous=True)
        assert plan_small_3rd.params.get("_autonomous") is True


def test_core_slot_low_leverage_isolated_from_ab_slots_and_caps_total_risk(tmp_path: Path) -> None:
    state = {
        "equity": "100.0",
        "positions": [
            {"symbol": "ETHUSDT", "positionAmt": "0.10", "entryPrice": "1500.0", "positionSide": "LONG"},
            {"symbol": "SOLUSDT", "positionAmt": "-2.0", "entryPrice": "60.0", "positionSide": "SHORT"},
        ],
        "algo_orders": {
            # Two unprotected regular A/B positions: ETH risk 4.0 U, SOL risk 3.0 U (total regular = 7.0 U)
            "ETHUSDT": [{"symbol": "ETHUSDT", "orderType": "STOP_MARKET", "side": "SELL", "positionSide": "LONG", "triggerPrice": "1460.0"}],
            "SOLUSDT": [{"symbol": "SOLUSDT", "orderType": "STOP_MARKET", "side": "BUY", "positionSide": "SHORT", "triggerPrice": "61.5"}],
        },
    }

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v1/positionSide/dual":
            return httpx.Response(200, json={"dualSidePosition": True})
        if path == "/fapi/v2/account":
            return httpx.Response(200, json={"totalMarginBalance": state["equity"]})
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

    settings = _make_settings(tmp_path, allow_trading=True)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        planner.data_dir = tmp_path

        # 1) Direct guardrail check rejects >50x leverage on core slot (while create_plan also clamps to max_futures_leverage=50)
        with pytest.raises(RiskGuardrailError, match="1x–50x"):
            planner.check_autonomous_guardrails(
                symbol="BTCUSDT",
                side="SELL",
                entry_price=46000.0,
                stop_price=48000.0,
                quantity=0.002,
                core_slot=True,
                leverage=100,
            )

        # 2) Core slot 50x (cross-margin, risk capped by SL) with 4.0 U risk (<=5%), EVEN with 2 unprotected regular positions -> PASS!
        ok_core = {
            "entry": {"side": "SELL", "type": "LIMIT", "quantity": 0.002, "price": 46000.0},
            "stop_loss": {"stopPrice": 48000.0},
            "take_profit": {"stopPrice": 38000.0},
            "leverage": 50,
            "core_slot": True,
        }
        with pytest.raises(RiskGuardrailError, match="5%"):
            planner.create_plan("futures_bracket", "FUTURES", "BTCUSDT",
                                {**ok_core, "stop_loss": {"stopPrice": 49000.0}}, autonomous=True)
        plan_core = planner.create_plan("futures_bracket", "FUTURES", "BTCUSDT", ok_core, autonomous=True)
        assert plan_core.params.get("core_slot") is True

        # 3) Once BTCUSDT:SHORT is registered as active core slot, it does NOT consume A/B slots!
        planner.register_core_slot("BTCUSDT", "SHORT", 50)
        state["positions"].append(
            {"symbol": "BTCUSDT", "positionAmt": "-0.002", "entryPrice": "46000.0", "positionSide": "SHORT"}
        )
        state["algo_orders"]["BTCUSDT"] = [
            {"symbol": "BTCUSDT", "orderType": "STOP_MARKET", "side": "BUY", "positionSide": "SHORT", "triggerPrice": "48000.0"}
        ]
        # 2nd core slot -> BLOCKED!
        with pytest.raises(RiskGuardrailError, match="上限 1 笔"):
            planner.create_plan(
                "futures_bracket",
                "FUTURES",
                "ANTUSDT",
                {**ok_core, "now_utc": datetime(2026, 12, 22, 15, 30, tzinfo=timezone.utc)},
                autonomous=True,
            )

        # Remove SOL so regular has 1 unprotected (ETH 4.0 U); core has 4.0 U; a new regular SHORT 4.5 U -> total 12.5 <= 13.0 -> PASS (even though core is SHORT!)
        state["positions"] = [p for p in state["positions"] if p["symbol"] != "SOLUSDT"]
        ok_reg_short = {
            "entry": {"side": "SELL", "type": "LIMIT", "quantity": 2.0, "price": 60.0},
            "stop_loss": {"stopPrice": 62.2},
            "take_profit": {"stopPrice": 52.0},
            "leverage": 20,
        }
        plan_reg = planner.create_plan("futures_bracket", "FUTURES", "SOLUSDT", ok_reg_short, autonomous=True)
        assert plan_reg.params.get("_autonomous") is True

        # Regular SHORT 8.2 U -> regular pool = 4.0(ETH) + 8.32 = 12.32 U <= 13% regular cap!
        # Core (BTC 4.0 U) is isolated from regular un-BE risk pool so regular order PASSES.
        ok_regular_independent_of_core = {
            "entry": {"side": "SELL", "type": "LIMIT", "quantity": 2.0, "price": 60.0},
            "stop_loss": {"stopPrice": 64.1},
            "take_profit": {"stopPrice": 46.0},
            "leverage": 20,
        }
        plan_reg2 = planner.create_plan("futures_bracket", "FUTURES", "SOLUSDT", ok_regular_independent_of_core, autonomous=True)
        assert plan_reg2.params.get("_autonomous") is True

        # Regular SHORT 6.5 U with ETH at 7.0 U -> regular pool = 7.0(ETH) + 6.62 = 13.62 U > 13% regular cap -> BLOCKED!
        state["algo_orders"]["ETHUSDT"][0]["triggerPrice"] = "1430.0"
        over_13pct_reg = {
            "entry": {"side": "SELL", "type": "LIMIT", "quantity": 2.0, "price": 60.0},
            "stop_loss": {"stopPrice": 63.25},
            "take_profit": {"stopPrice": 46.0},
            "leverage": 20,
        }
        with pytest.raises(RiskGuardrailError, match="13% 上限"):
            planner.create_plan("futures_bracket", "FUTURES", "SOLUSDT", over_13pct_reg, autonomous=True)


def test_gold_symbol_uses_independent_slot_and_caps_global_risk(tmp_path: Path) -> None:
    state = {
        "equity": "100.0",
        "positions": [
            {"symbol": "ETHUSDT", "positionAmt": "0.10", "entryPrice": "1500.0", "positionSide": "LONG"},
            {"symbol": "SOLUSDT", "positionAmt": "-2.0", "entryPrice": "60.0", "positionSide": "SHORT"},
        ],
        "algo_orders": {
            "ETHUSDT": [{"symbol": "ETHUSDT", "orderType": "STOP_MARKET", "side": "SELL", "positionSide": "LONG", "triggerPrice": "1460.0"}],
            "SOLUSDT": [{"symbol": "SOLUSDT", "orderType": "STOP_MARKET", "side": "BUY", "positionSide": "SHORT", "triggerPrice": "61.5"}],
        },
    }

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v1/positionSide/dual":
            return httpx.Response(200, json={"dualSidePosition": True})
        if path == "/fapi/v2/account":
            return httpx.Response(200, json={"totalMarginBalance": state["equity"]})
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

    settings = _make_settings(tmp_path, allow_trading=True)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        planner.data_dir = tmp_path

        # 1) Even with 2 unprotected regular positions (7.0U), XAUUSDT LONG fits in its own independent Gold slot!
        #    SL width = (3610 - 3570) / 3610 = 1.11% >= 1.0% GOLD_MACRO empirical floor; risk = 40 * 0.075 = 3.0U.
        ok_gold = {
            "entry": {"side": "BUY", "type": "LIMIT", "quantity": 0.075, "price": 3610.0},
            "stop_loss": {"stopPrice": 3570.0},
            "take_profit": {"stopPrice": 3710.0},
            "leverage": 20,
        }
        with pytest.raises(RiskGuardrailError, match="7%"):
            planner.create_plan("futures_bracket", "FUTURES", "XAUUSDT",
                                {**ok_gold, "stop_loss": {"stopPrice": 3515.0}}, autonomous=True)
        plan_gold = planner.create_plan("futures_bracket", "FUTURES", "XAUUSDT", ok_gold, autonomous=True)
        assert "黄金独立槽" in " ".join(plan_gold.risk_notes)

        # 2) Active XAUUSDT position occupies Gold slot only (NOT A/B or C-track slots).
        state["positions"].append(
            {"symbol": "XAUUSDT", "positionAmt": "0.075", "entryPrice": "3610.0", "positionSide": "LONG"}
        )
        state["algo_orders"]["XAUUSDT"] = [
            {"symbol": "XAUUSDT", "orderType": "STOP_MARKET", "side": "SELL", "positionSide": "LONG", "triggerPrice": "3570.0"}
        ]
        # 2nd Gold symbol -> BLOCKED!
        with pytest.raises(RiskGuardrailError, match="黄金独立槽"):
            planner.create_plan("futures_bracket", "FUTURES", "PAXGUSDT", ok_gold, autonomous=True)

        # 3) Removing SOL allows a new regular LONG (METAUSDT) even though Gold LONG is unprotected!
        state["positions"] = [p for p in state["positions"] if p["symbol"] != "SOLUSDT"]
        # Global risk = 4.0 (ETH) + 3.0 (XAU) + ~4.8 (META) = 11.8 <= 25.0 -> PASS!
        # Wait: ETH is already LONG, remove ETH instead so same-dir regular LONG is 0 while Gold LONG is live.
        state["positions"] = [p for p in state["positions"] if p["symbol"] != "ETHUSDT"]
        state["positions"].append(
            {"symbol": "SOLUSDT", "positionAmt": "-2.0", "entryPrice": "60.0", "positionSide": "SHORT"}
        )
        ok_meta_long = {
            "entry": {"side": "BUY", "type": "LIMIT", "quantity": 0.6, "price": 728.0},
            "stop_loss": {"stopPrice": 721.0},
            "take_profit": {"stopPrice": 755.0},
            "leverage": 20,
            "now_utc": datetime(2026, 12, 22, 15, 30, tzinfo=timezone.utc),
        }
        plan_meta = planner.create_plan("futures_bracket", "FUTURES", "METAUSDT", ok_meta_long, autonomous=True)
        assert plan_meta.params.get("_autonomous") is True

        # 4) Independent C-track & Gold risk are excluded from regular 13% pool:
        # Live: SOL(3.0 regular) + XAU gold(3.0) + BTC core(6.0); new META long ~4.63 -> regular pool = 7.63 <= 13% -> PASSES!
        state["equity"] = "100.0"
        state["positions"].append(
            {"symbol": "BTCUSDT", "positionAmt": "-0.002", "entryPrice": "46000.0", "positionSide": "SHORT"}
        )
        state["algo_orders"]["BTCUSDT"] = [
            {"symbol": "BTCUSDT", "orderType": "STOP_MARKET", "side": "BUY", "positionSide": "SHORT", "triggerPrice": "49000.0"}
        ]
        planner.register_core_slot("BTCUSDT", "SHORT", 5)
        plan_meta2 = planner.create_plan("futures_bracket", "FUTURES", "METAUSDT", ok_meta_long, autonomous=True)
        assert plan_meta2.params.get("_autonomous") is True


def test_guard_oco_group_cancels_siblings_and_protects_winner(tmp_path: Path) -> None:
    poll_count = {"n": 0}
    canceled_ids: list[str] = []
    algo_created: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v1/time":
            return httpx.Response(200, json={"serverTime": 1700000000000})
        if path == "/fapi/v1/positionSide/dual":
            return httpx.Response(200, json={"dualSidePosition": True})
        if path == "/fapi/v1/exchangeInfo":
            return httpx.Response(
                200,
                json={
                    "symbols": [
                        {
                            "symbol": "ZECUSDT",
                            "filters": [
                                {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                                {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                                {"filterType": "MIN_NOTIONAL", "notional": "5"},
                            ],
                        },
                        {
                            "symbol": "WLDUSDT",
                            "filters": [
                                {"filterType": "PRICE_FILTER", "tickSize": "0.0001"},
                                {"filterType": "LOT_SIZE", "stepSize": "1", "minQty": "1"},
                                {"filterType": "MIN_NOTIONAL", "notional": "5"},
                            ],
                        },
                    ]
                },
            )
        if path == "/fapi/v1/openOrders":
            sym = request.url.params.get("symbol", "")
            poll_count["n"] += 1
            # First round (2 per-symbol calls): both NEW; second round: ZEC disappears (filled), WLD still NEW
            if sym == "ZECUSDT":
                if poll_count["n"] <= 2:
                    return httpx.Response(200, json=[{"symbol": "ZECUSDT", "orderId": 1001, "status": "NEW", "executedQty": "0"}])
                return httpx.Response(200, json=[])
            if sym == "WLDUSDT":
                return httpx.Response(200, json=[{"symbol": "WLDUSDT", "orderId": 1002, "status": "NEW", "executedQty": "0"}])
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/order" and request.method == "GET":
            oid = request.url.params.get("orderId")
            if oid == "1001":
                return httpx.Response(200, json={"symbol": "ZECUSDT", "orderId": 1001, "status": "FILLED", "executedQty": "0.074"})
            return httpx.Response(200, json={"symbol": "WLDUSDT", "orderId": 1002, "status": "NEW", "executedQty": "0"})
        if path == "/fapi/v1/order" and request.method == "DELETE":
            oid = request.url.params.get("orderId", "")
            canceled_ids.append(oid)
            return httpx.Response(200, json={"orderId": int(oid), "status": "CANCELED"})
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(
                200,
                json=[{"symbol": "ZECUSDT", "positionAmt": "0.074", "entryPrice": "698.0", "positionSide": "LONG"}],
            )
        if path == "/fapi/v1/openAlgoOrders":
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/algoOrder" and request.method == "POST":
            qs = dict(request.url.params)
            algo_created.append(qs)
            return httpx.Response(200, json={"algoId": 5000 + len(algo_created), "algoStatus": "NEW"})
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path, allow_trading=True)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        planner.data_dir = tmp_path
        res = planner.guard_oco_group(
            candidates=[
                {
                    "symbol": "ZECUSDT",
                    "order_id": 1001,
                    "side": "BUY",
                    "position_side": "LONG",
                    "sl": 648.0,
                    "tp1": 778.0,
                    "tp2": 842.0,
                    "tp1_ratio": 0.35,
                    "be_trigger": 778.0,
                    "be_sl": 699.2,
                    "trail_cb": 5.0,
                    "trail_cb2": 7.0,
                },
                {
                    "symbol": "WLDUSDT",
                    "order_id": 1002,
                    "side": "BUY",
                    "position_side": "LONG",
                    "sl": 0.221,
                    "tp1": 0.252,
                    "tp2": 0.267,
                    "tp1_ratio": 0.35,
                    "be_trigger": 0.252,
                    "be_sl": 0.233,
                    "trail_cb": 3.0,
                    "trail_cb2": 4.5,
                },
            ],
            user_approval="测试 OCO 赛马守护",
            max_fills=1,
            poll_seconds=0.01,
            expire_hours=1.0,
            group_id="test_long_slot",
            register_cockpit_be=False,
        )
        assert res["event"] == "OCO_FILLED"
        assert len(res["filled"]) == 1 and res["filled"][0]["symbol"] == "ZECUSDT"
        assert "1002" in canceled_ids
        assert any(a.get("type") == "STOP_MARKET" and a.get("symbol") == "ZECUSDT" for a in algo_created)
        assert any(a.get("type") == "TAKE_PROFIT_MARKET" and a.get("symbol") == "ZECUSDT" for a in algo_created)
        assert sum(1 for a in algo_created if a.get("type") == "TRAILING_STOP_MARKET") == 2
