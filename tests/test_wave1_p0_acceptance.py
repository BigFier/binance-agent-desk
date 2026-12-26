from __future__ import annotations

import json
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from binance_assistant.client import BinanceApiError, BinanceClient
from binance_assistant.cockpit import create_app
from binance_assistant.config import Settings
from binance_assistant.guard_manager import EmbeddedGuardManager
from binance_assistant.planner import (
    ActionPlanner,
    PlanValidationError,
    RiskGuardrailError,
    compute_autonomous_tier_limits,
)
from binance_assistant.pulse import compute_scorecard, format_boot_dna, format_pulse_report, run_active_pulse
from binance_assistant.sizing import (
    calc_zero_risk_pyramid_qty,
    compute_position_risk_usdt,
)
from binance_assistant.state_store import DeskStateStore, default_state_store


def _make_settings(tmp_path: Path, **overrides: Any) -> Settings:
    defaults: dict[str, Any] = {
        "binance_api_key": "test_key_1234",
        "binance_api_secret": "test_secret_5678",
        "allow_trading": True,
        "max_single_order_usdt": 1500.0,
        "max_futures_leverage": 50,
        "default_futures_leverage": 20,
        "plan_ttl_seconds": 180,
        "custom_data_dir": tmp_path / "data",
    }
    defaults.update(overrides)
    return Settings(_env_file=None, **defaults)


def _sample_exchange_info() -> dict[str, Any]:
    return {
        "symbols": [
            {
                "symbol": "NVDAUSDT",
                "filters": [
                    {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                    {"filterType": "LOT_SIZE", "stepSize": "0.01", "minQty": "0.01"},
                    {"filterType": "MIN_NOTIONAL", "notional": "5.0"},
                ],
            },
            {
                "symbol": "MUUSDT",
                "filters": [
                    {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                    {"filterType": "LOT_SIZE", "stepSize": "0.01", "minQty": "0.01"},
                    {"filterType": "MIN_NOTIONAL", "notional": "5.0"},
                ],
            },
            {
                "symbol": "METAUSDT",
                "filters": [
                    {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                    {"filterType": "LOT_SIZE", "stepSize": "0.01", "minQty": "0.01"},
                    {"filterType": "MIN_NOTIONAL", "notional": "5.0"},
                ],
            },
            {
                "symbol": "XAUUSDT",
                "filters": [
                    {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                    {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                    {"filterType": "MIN_NOTIONAL", "notional": "5.0"},
                ],
            },
            {
                "symbol": "ETHUSDT",
                "filters": [
                    {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                    {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                    {"filterType": "MIN_NOTIONAL", "notional": "5.0"},
                ],
            },
            {
                "symbol": "SOLUSDT",
                "filters": [
                    {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                    {"filterType": "LOT_SIZE", "stepSize": "0.01", "minQty": "0.01"},
                    {"filterType": "MIN_NOTIONAL", "notional": "5.0"},
                ],
            },
        ]
    }


def _make_klines(base: float, step: float, count: int, vol: float = 1000.0) -> list[list[Any]]:
    now_ms = int(time.time() * 1000)
    rows: list[list[Any]] = []
    for i in range(count):
        ts = now_ms - (count - i) * 3600 * 1000
        op = base + step * i
        cl = op + step * 0.8
        hi = max(op, cl) * 1.006
        lo = min(op, cl) * 0.994
        rows.append([ts, f"{op:.4f}", f"{hi:.4f}", f"{lo:.4f}", f"{cl:.4f}", f"{vol:.2f}", ts + 3599000])
    return rows


# ---------------------------------------------------------------------------
# P0-1: Trailing guardrails (never before TP1, callback width floor, 2-leg exit)
# ---------------------------------------------------------------------------


def test_p0_1_trailing_guardrails_and_two_leg_exit(tmp_path: Path) -> None:
    posted: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v1/exchangeInfo":
                return httpx.Response(200, json=_sample_exchange_info())
            if path == "/fapi/v2/positionRisk":
                sym = str(request.url.params.get("symbol") or "NVDAUSDT")
                if sym == "NVDAUSDT":
                    return httpx.Response(
                        200,
                        json=[
                            {
                                "symbol": "NVDAUSDT",
                                "positionSide": "SHORT",
                                "positionAmt": "-1.00",
                                "entryPrice": "138.00",
                                "markPrice": "137.50",
                            }
                        ],
                    )
                return httpx.Response(
                    200,
                    json=[
                        {
                            "symbol": "METAUSDT",
                            "positionSide": "LONG",
                            "positionAmt": "0.50",
                            "entryPrice": "725.00",
                            "markPrice": "727.00",
                        }
                    ],
                )
            if path in {"/fapi/v1/openOrders", "/fapi/v1/openAlgoOrders"}:
                return httpx.Response(200, json=[])
            return httpx.Response(200, json={})
        if request.method == "POST" and path == "/fapi/v1/algoOrder":
            params = {k: str(v) for k, v in request.url.params.items()}
            posted.append(params)
            return httpx.Response(200, json={"algoId": 500 + len(posted), "algoStatus": "NEW"})
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)

        # 1) SHORT trail_activate earlier than TP1 -> rejected
        with pytest.raises(PlanValidationError, match="不得早于 TP1"):
            planner.protect_position(
                symbol="NVDAUSDT",
                stop_loss=140.50,
                user_approval="测试早于TP1拦截",
                tp1=133.50,
                trail_activate=135.50,
                trail_cb=3.0,
                position_side="SHORT",
            )

        # 2) LONG trail_activate earlier than TP1 -> rejected
        with pytest.raises(PlanValidationError, match="不得早于 TP1"):
            planner.protect_position(
                symbol="METAUSDT",
                stop_loss=715.00,
                user_approval="测试多单早于TP1拦截",
                tp1=745.00,
                trail_activate=735.00,
                trail_cb=2.5,
                position_side="LONG",
            )

        # 3) Callback narrower than bucket floor (NVDAUSDT SEMI_AI floor 2.5%) -> rejected
        with pytest.raises(PlanValidationError, match="低于安全下限"):
            planner.protect_position(
                symbol="NVDAUSDT",
                stop_loss=140.50,
                user_approval="测试过窄回调拦截",
                tp1=133.50,
                trail_activate=133.50,
                trail_cb=1.5,
                position_side="SHORT",
            )

        # 4) 100U 2-leg high convexity exit: TP1 30% + single trail_full 70% (conserving 100%)
        posted.clear()
        res = planner.protect_position(
            symbol="NVDAUSDT",
            stop_loss=140.50,
            user_approval="测试2腿高凸性退出",
            tp1=133.50,
            tp1_ratio=0.30,
            tp2=128.00,
            trail_activate=133.50,
            trail_cb=3.0,
            position_side="SHORT",
            two_leg_exit=True,
        )
        assert res["status"] == "PROTECTED"
        assert "trail_full" in res["orders"]
        assert "trail_1" not in res["orders"]
        tp1_posts = [o for o in posted if o["type"] == "TAKE_PROFIT_MARKET" and o.get("closePosition") != "true"]
        trails = [o for o in posted if o["type"] == "TRAILING_STOP_MARKET"]
        assert len(tp1_posts) == 1 and len(trails) == 1
        assert trails[0]["activatePrice"] == "133.5"
        assert round(float(tp1_posts[0]["quantity"]) + float(trails[0]["quantity"]), 4) == 1.0


# ---------------------------------------------------------------------------
# P0-2: Naked position blocks autonomous new entries, allows risk-reducing ops
# ---------------------------------------------------------------------------


def test_p0_2_naked_position_blocks_new_entries_but_allows_risk_reducing(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v1/positionSide/dual":
                return httpx.Response(200, json={"dualSidePosition": True})
            if path == "/fapi/v1/exchangeInfo":
                return httpx.Response(200, json=_sample_exchange_info())
            if path == "/fapi/v2/account":
                return httpx.Response(
                    200,
                    json={"totalWalletBalance": "110.0", "totalMarginBalance": "110.0", "availableBalance": "70.0"},
                )
            if path == "/fapi/v2/positionRisk":
                return httpx.Response(
                    200,
                    json=[
                        {
                            "symbol": "ETHUSDT",
                            "positionSide": "LONG",
                            "positionAmt": "0.10",
                            "entryPrice": "2000.0",
                            "markPrice": "1990.0",
                        }
                    ],
                )
            if path in {"/fapi/v1/openOrders", "/fapi/v1/openAlgoOrders", "/fapi/v1/income"}:
                return httpx.Response(200, json=[])
        if request.method == "POST":
            if path == "/fapi/v1/algoOrder":
                return httpx.Response(200, json={"algoId": 9901, "algoStatus": "NEW"})
            if path == "/fapi/v1/order":
                return httpx.Response(200, json={"orderId": 9902, "status": "FILLED"})
        if request.method == "DELETE":
            return httpx.Response(200, json={"orderId": 123, "status": "CANCELED"})
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)

        # Autonomous new entry MUST be blocked by CRITICAL_NAKED_POSITION
        with pytest.raises(RiskGuardrailError, match="CRITICAL_NAKED_POSITION"):
            planner.create_plan(
                "futures_bracket",
                "FUTURES",
                "SOLUSDT",
                {
                    "entry": {"side": "SELL", "type": "LIMIT", "quantity": 1.0, "price": 100.0},
                    "stop_loss": {"stopPrice": 103.0},
                },
                autonomous=True,
            )

        # Risk-reducing operations MUST STILL PASS
        close_plan = planner.create_plan("close_futures_position", "FUTURES", "ETHUSDT", {"positionSide": "LONG"})
        assert close_plan.status == "PENDING"
        move_plan = planner.create_plan(
            "move_futures_stop_loss", "FUTURES", "ETHUSDT", {"stopPrice": 1950.0, "positionSide": "LONG"}
        )
        assert move_plan.status == "PENDING"
        prot = planner.protect_position("ETHUSDT", 1950.0, "补挂硬损", position_side="LONG")
        assert prot["status"] == "PROTECTED"
        cancel_res = planner.quick_cancel("SOLUSDT", 123, "撤单放行")
        assert cancel_res["status"] == "CANCELLED"


# ---------------------------------------------------------------------------
# P0-3: guard-be double-confirm prevents false orphan wipe on transient glitch
# ---------------------------------------------------------------------------


def test_p0_3_guard_be_double_confirm_prevents_false_orphan_wipe(tmp_path: Path) -> None:
    polls = {"pos": 0}
    canceled_algos: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v1/exchangeInfo":
                return httpx.Response(200, json=_sample_exchange_info())
            if path == "/fapi/v2/positionRisk":
                polls["pos"] += 1
                # Poll 1 (init), Poll 2 (tick1), Poll 3 (transient glitch -> empty!),
                # Poll 4 (double-confirm recheck -> still open!), Poll 5 & 6 (really closed!)
                if polls["pos"] in {1, 2, 4}:
                    return httpx.Response(
                        200,
                        json=[
                            {
                                "symbol": "ETHUSDT",
                                "positionSide": "LONG",
                                "positionAmt": "0.10",
                                "entryPrice": "2000.0",
                                "markPrice": "2005.0",
                            }
                        ],
                    )
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/premiumIndex":
                return httpx.Response(200, json={"symbol": "ETHUSDT", "markPrice": "2005.0"})
            if path == "/fapi/v1/openAlgoOrders":
                return httpx.Response(
                    200,
                    json=[
                        {
                            "symbol": "ETHUSDT",
                            "algoId": 7788,
                            "orderType": "STOP_MARKET",
                            "side": "SELL",
                            "positionSide": "LONG",
                            "triggerPrice": "1960.0",
                        }
                    ],
                )
            if path in {"/fapi/v1/openOrders", "/fapi/v1/klines"}:
                return httpx.Response(200, json=[])
        if request.method == "DELETE" and path == "/fapi/v1/algoOrder":
            canceled_algos.append(int(request.url.params["algoId"]))
            return httpx.Response(200, json={"algoId": int(request.url.params["algoId"]), "status": "CANCELED"})
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        res = planner.guard_position_breakeven(
            symbol="ETHUSDT",
            user_approval="测试孤儿单二次确认",
            be_trigger=2050.0,
            be_sl=2002.4,
            position_side="LONG",
            poll_seconds=0.01,
            max_hours=0.05,
            close_confirm_seconds=0.02,
        )
        assert res["status"] == "POSITION_CLOSED"
        # Must have survived the transient empty poll #3 via recheck poll #4, then closed on #5+#6
        assert polls["pos"] >= 6
        assert canceled_algos == [7788]


# ---------------------------------------------------------------------------
# P0-4: Proactive used-weight gate (>1200 blocks low, >1800 critical-only)
# ---------------------------------------------------------------------------


def test_p0_4_client_proactive_weight_gate(tmp_path: Path) -> None:
    weight_header = {"w": "1250"}
    hit_paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        hit_paths.append(request.url.path)
        headers = {"x-mbx-used-weight-1m": weight_header["w"]}
        if request.url.path == "/fapi/v1/ping":
            return httpx.Response(200, json={}, headers=headers)
        if request.url.path == "/fapi/v1/algoOrder":
            return httpx.Response(200, json={"algoId": 1001, "algoStatus": "NEW"}, headers=headers)
        if request.url.path == "/fapi/v1/listenKey":
            return httpx.Response(200, json={"listenKey": "lk_test_123"}, headers=headers)
        if request.url.path == "/fapi/v2/positionRisk":
            return httpx.Response(200, json=[], headers=headers)
        return httpx.Response(200, json=[], headers=headers)

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        # Seed used_weight_1m = 1250
        client.ping_futures()
        assert client.used_weight_1m == 1250

        # >=1200 blocks low-priority full-market scan
        with pytest.raises(BinanceApiError, match="权重门控降频"):
            client.get_futures_all_tickers_24hr()

        # Raise to 1850 (>=1800 critical-only)
        weight_header["w"] = "1850"
        client.get_futures_positions("ETHUSDT")  # critical single-symbol check passes & updates weight
        assert client.used_weight_1m == 1850

        # Normal reads blocked
        with pytest.raises(BinanceApiError, match="critical 逃生通道"):
            client.get_futures_klines("ETHUSDT", "15m", 10)

        # Critical escape hatch passes: Hard SL write + listenKey + single-symbol positionRisk
        from binance_assistant.client import ApprovalToken

        tok = ApprovalToken(plan_id="p1", payload_sha256="abc", user_approval="ok")
        sl_resp = client.create_futures_order(
            {"symbol": "ETHUSDT", "side": "SELL", "type": "STOP_MARKET", "stopPrice": 1900.0, "closePosition": True},
            tok,
        )
        assert sl_resp["algoId"] == 1001
        lk = client.create_futures_listen_key()
        assert lk == "lk_test_123"


# ---------------------------------------------------------------------------
# P0-5: pending_plans.json rolling archive when > 200 plans
# ---------------------------------------------------------------------------


def test_p0_5_pending_plans_rolling_archive(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    # Seed 205 terminal plans directly
    seeded = []
    for i in range(205):
        seeded.append(
            {
                "plan_id": f"plan_20261201_{i:06d}",
                "created_at": f"2026-12-01T00:{i // 60:02d}:{i % 60:02d}Z",
                "expires_at": "2026-12-01T01:00:00Z",
                "status": "EXECUTED",
                "action": "cancel_futures_order",
                "market": "FUTURES",
                "symbol": "ETHUSDT",
                "params": {"symbol": "ETHUSDT", "orderId": i + 1},
                "estimated_notional_usdt": None,
                "risk_notes": [],
                "payload_sha256": "deadbeef",
            }
        )
    plans_path = settings.data_dir / "pending_plans.json"
    plans_path.write_text(json.dumps(seeded), encoding="utf-8")

    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        planner.create_plan("cancel_futures_order", "FUTURES", "ETHUSDT", {"orderId": 999999})

    active_data = json.loads(plans_path.read_text(encoding="utf-8"))
    archive_path = settings.data_dir / "pending_plans_archive.json"
    assert len(active_data) <= 200
    assert archive_path.exists()
    archived_data = json.loads(archive_path.read_text(encoding="utf-8"))
    assert len(archived_data) >= 6


# ---------------------------------------------------------------------------
# P0-6: Gold 8x cap, same-bucket block, RiskEquity=min(wallet,margin), smooth tiers, OCO reservation & AI soft fuse
# ---------------------------------------------------------------------------


def test_p0_6_gold_cap_same_bucket_smooth_tier_oco_reserve_and_fuses(tmp_path: Path) -> None:
    # 1) Smooth 299 -> 301 tier transition (clamped floor 22.0 vs old 16.5 cliff)
    lim_299 = compute_autonomous_tier_limits(299.9)
    lim_301 = compute_autonomous_tier_limits(300.1)
    assert lim_299["max_risk_usdt"] == pytest.approx(25.49, abs=0.02)
    assert lim_301["max_risk_usdt"] == 22.0  # smooth floor instead of 16.50 cliff
    assert compute_autonomous_tier_limits(400.0)["max_risk_usdt"] == 22.0
    assert compute_autonomous_tier_limits(1000.0)["max_risk_usdt"] == 40.0

    # 2) Unified risk formula sanity
    r_new = compute_position_risk_usdt(100.0, 98.0, 2.0, "LONG", is_new_maker=True)
    r_live = compute_position_risk_usdt(100.0, 98.0, 2.0, "LONG", is_new_maker=False)
    assert r_new > r_live > 4.0  # includes maker/taker fees + 10bps slip
    assert compute_position_risk_usdt(100.0, 101.0, 2.0, "LONG", is_new_maker=False) == 0.0

    now_utc = datetime.now(timezone.utc)
    state: dict[str, Any] = {
        "wallet": "100.0",
        "margin": "130.0",  # floating profit should NOT inflate RiskEquity
        "positions": [],
        "algos": [],
        "income": [],
    }

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v1/positionSide/dual":
            return httpx.Response(200, json={"dualSidePosition": True})
        if path == "/fapi/v1/exchangeInfo":
            return httpx.Response(200, json=_sample_exchange_info())
        if path == "/fapi/v2/account":
            return httpx.Response(
                200,
                json={
                    "totalWalletBalance": state["wallet"],
                    "totalMarginBalance": state["margin"],
                    "availableBalance": "80.0",
                },
            )
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(200, json=state["positions"])
        if path == "/fapi/v1/openAlgoOrders":
            sym = str(request.url.params.get("symbol") or "")
            return httpx.Response(200, json=[a for a in state["algos"] if a["symbol"] == sym])
        if path == "/fapi/v1/openOrders":
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/income":
            return httpx.Response(200, json=state["income"])
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)

    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)

        # Gold > 8x RiskEquity (RiskEquity=min(100,130)=100 -> cap 800U; 0.25*3600 = 900U -> REJECT)
        with pytest.raises(RiskGuardrailError, match="8x|8.0x|名义"):
            planner.check_autonomous_guardrails(
                symbol="XAUUSDT",
                side="BUY",
                entry_price=3600.0,
                stop_price=3585.0,
                quantity=0.25,
            )

        # Same bucket (SEMI_AI): un-BE MUUSDT SHORT blocks NVDAUSDT SHORT
        state["positions"] = [
            {"symbol": "MUUSDT", "positionSide": "SHORT", "positionAmt": "-0.05", "entryPrice": "800.0", "markPrice": "798.0"}
        ]
        state["algos"] = [
            {"symbol": "MUUSDT", "orderType": "STOP_MARKET", "side": "BUY", "positionSide": "SHORT", "triggerPrice": "820.0"}
        ]
        us_open_utc = datetime(2026, 12, 22, 15, 30, tzinfo=timezone.utc)
        with pytest.raises(RiskGuardrailError, match="SEMI_AI|同向"):
            planner.check_autonomous_guardrails(
                symbol="NVDAUSDT",
                side="SELL",
                entry_price=138.0,
                stop_price=140.5,
                quantity=1.0,
                now_utc=us_open_utc,
            )

        # Cross-bucket same-direction (SEMI_AI MU SHORT + CRYPTO_MAJOR ETH SHORT) is ALLOWED within slot & risk cap!
        res_cross_dir = planner.check_autonomous_guardrails(
            symbol="ETHUSDT",
            side="SELL",
            entry_price=1520.0,
            stop_price=1545.0,
            quantity=0.10,
        )
        assert res_cross_dir["ok"] is True
        assert res_cross_dir["bucket"] == "CRYPTO_MAJOR"

        # accel_80_300u allows 3rd cross-bucket un-BE slot when total un-BE risk <= 13% (13.0U),
        # and blocks a 4th un-BE slot.
        state["positions"].append(
            {"symbol": "ETHUSDT", "positionSide": "LONG", "positionAmt": "0.10", "entryPrice": "1520.0", "markPrice": "1522.0"}
        )
        state["algos"].append(
            {"symbol": "ETHUSDT", "orderType": "STOP_MARKET", "side": "SELL", "positionSide": "LONG", "triggerPrice": "1500.0"}
        )
        res_third_slot = planner.check_autonomous_guardrails(
            symbol="ALGOUSDT",
            side="BUY",
            entry_price=0.106,
            stop_price=0.102,
            quantity=500.0,
        )
        assert res_third_slot["ok"] is True
        assert res_third_slot["unprotected_total"] == 2
        assert res_third_slot["max_positions"] == 3

        state["positions"].append(
            {"symbol": "ALGOUSDT", "positionSide": "LONG", "positionAmt": "500.0", "entryPrice": "0.106", "markPrice": "0.107"}
        )
        state["algos"].append(
            {"symbol": "ALGOUSDT", "orderType": "STOP_MARKET", "side": "SELL", "positionSide": "LONG", "triggerPrice": "0.102"}
        )
        with pytest.raises(RiskGuardrailError, match="上限 3 笔"):
            planner.check_autonomous_guardrails(
                symbol="MINIMAXUSDT",
                side="BUY",
                entry_price=32.0,
                stop_price=31.0,
                quantity=1.0,
            )
        # Restore state["positions"] and state["algos"] to MU only for subsequent assertions
        state["positions"] = state["positions"][:1]
        state["algos"] = state["algos"][:1]

        # Move MU SL to BE (795.0 <= 800.0) -> now NVDAUSDT SHORT passes!
        state["algos"][0]["triggerPrice"] = "795.0"
        res_ok = planner.check_autonomous_guardrails(
            symbol="NVDAUSDT",
            side="SELL",
            entry_price=138.0,
            stop_price=140.5,
            quantity=1.0,
            now_utc=us_open_utc,
        )
        assert res_ok["ok"] is True
        assert res_ok["equity_usdt"] == 100.0  # RiskEquity = min(wallet, margin)

        # Active OCO group risk in DeskStateStore is reserved in pending_open_risk_usdt!
        store.upsert_oco_group(
            group_id="race_short_1",
            candidates=[
                {"symbol": "AMDUSDT", "order_id": 111, "side": "SELL", "position_side": "SHORT", "sl": 480.0, "risk_usdt": 10.5},
                {"symbol": "ZHIPUUSDT", "order_id": 222, "side": "SELL", "position_side": "SHORT", "sl": 62.0, "risk_usdt": 4.0},
            ],
        )
        # 10.5 (reserved max of OCO group) + 2.71 (new NVDA) = 13.21 > 13.00 (13% of 100U) -> BLOCKED!
        with pytest.raises(RiskGuardrailError, match="未保本总风险敞口"):
            planner.check_autonomous_guardrails(
                symbol="NVDAUSDT",
                side="SELL",
                entry_price=138.0,
                stop_price=140.5,
                quantity=1.0,
                now_utc=us_open_utc,
            )
        store.close_oco_group("race_short_1", status="CANCELED")

        # AI -12% soft fuse triggers when AI ledger loss <= -12U (80% of -15U)
        store.record_trade_ledger(
            symbol="SOLUSDT",
            position_side="LONG",
            source="AI_AUTONOMOUS",
            track="B",
            net_pnl_usdt=-12.5,
            status="CLOSED",
            closed_at=now_utc.isoformat().replace("+00:00", "Z"),
        )
        res_soft = planner.check_autonomous_guardrails(
            symbol="NVDAUSDT",
            side="SELL",
            entry_price=138.0,
            stop_price=140.5,
            quantity=1.0,
            now_utc=us_open_utc,
        )
        assert res_soft["daily"]["ai_soft_fuse"] is True
        assert res_soft["daily"]["ai_net_today"] == -12.5

        # Account-wide -15% hard fuse NEVER splits away user losses
        state["income"] = [
            {"time": int(now_utc.timestamp() * 1000) - 1000, "symbol": "XAUUSDT", "incomeType": "REALIZED_PNL", "income": "-15.5"}
        ]
        with pytest.raises(RiskGuardrailError, match="日内熔断"):
            planner.check_autonomous_guardrails(
                symbol="NVDAUSDT",
                side="SELL",
                entry_price=138.0,
                stop_price=140.5,
                quantity=1.0,
                now_utc=us_open_utc,
            )


# ---------------------------------------------------------------------------
# P0-7: Zero-risk pyramid sizing, guardrail bypass & base-close auto-cancel
# ---------------------------------------------------------------------------


def test_p0_7_zero_risk_pyramid_and_base_close_auto_cancel(tmp_path: Path) -> None:
    # 1) Pure sizing math checks
    bad = calc_zero_risk_pyramid_qty(
        base_qty=0.5,
        base_entry=725.0,
        new_sl=720.0,  # below base_entry -> rejected!
        add_entry=740.0,
        side="BUY",
        avail_margin=60.0,
        risk_equity=110.0,
        leverage=20,
    )
    assert bad["ok"] is False

    ok_res = calc_zero_risk_pyramid_qty(
        base_qty=0.5,
        base_entry=720.0,
        new_sl=735.0,  # locked +7.5U gross cushion
        add_entry=745.0,
        side="BUY",
        avail_margin=60.0,
        risk_equity=110.0,
        leverage=20,
        step_size=0.01,
        min_qty=0.01,
        min_notional=5.0,
    )
    assert ok_res["ok"] is True
    assert ok_res["max_add_qty"] > 0
    assert ok_res["net_principal_risk_usdt"] == 0.0
    assert ok_res["combined_notional_mult"] <= 10.0

    # Gold 8x cap rejects over-levered gold pyramid
    gold_over = calc_zero_risk_pyramid_qty(
        base_qty=0.23,  # ~828U already > 8x 100U
        base_entry=3550.0,
        new_sl=3600.0,
        add_entry=3620.0,
        side="BUY",
        avail_margin=50.0,
        risk_equity=100.0,
        leverage=20,
        is_gold=True,
    )
    assert gold_over["ok"] is False

    # 2) Guardrail allows zero-risk pyramid even when base position is open in same direction/bucket,
    #    and EmbeddedGuardManager auto-cancels linked pyramid order when base position closes!
    canceled_ids: list[int] = []
    pos_state = {"polls": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v1/exchangeInfo":
                return httpx.Response(200, json=_sample_exchange_info())
            if path == "/fapi/v2/account":
                return httpx.Response(
                    200,
                    json={"totalWalletBalance": "110.0", "totalMarginBalance": "115.0", "availableBalance": "60.0"},
                )
            if path == "/fapi/v2/positionRisk":
                pos_state["polls"] += 1
                if pos_state["polls"] <= 4:
                    return httpx.Response(
                        200,
                        json=[
                            {
                                "symbol": "METAUSDT",
                                "positionSide": "LONG",
                                "positionAmt": "0.50",
                                "entryPrice": "720.0",
                                "markPrice": "745.0",
                                "leverage": "20",
                            }
                        ],
                    )
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/openAlgoOrders":
                return httpx.Response(
                    200,
                    json=[
                        {
                            "symbol": "METAUSDT",
                            "algoId": 4401,
                            "orderType": "STOP_MARKET",
                            "side": "SELL",
                            "positionSide": "LONG",
                            "triggerPrice": "735.0",
                        }
                    ],
                )
            if path == "/fapi/v1/premiumIndex":
                return httpx.Response(200, json={"symbol": "METAUSDT", "markPrice": "745.0"})
            if path in {"/fapi/v1/openOrders", "/fapi/v1/income", "/fapi/v1/klines"}:
                return httpx.Response(200, json=[])
        if request.method == "DELETE" and path == "/fapi/v1/order":
            canceled_ids.append(int(request.url.params["orderId"]))
            return httpx.Response(200, json={"orderId": int(request.url.params["orderId"]), "status": "CANCELED"})
        if request.method == "DELETE" and path == "/fapi/v1/algoOrder":
            return httpx.Response(200, json={"algoId": int(request.url.params["algoId"]), "status": "CANCELED"})
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        g_res = planner.check_autonomous_guardrails(
            symbol="METAUSDT",
            side="BUY",
            entry_price=745.0,
            stop_price=735.0,
            quantity=0.20,
            pyramid_zero_risk=True,
            leverage=20,
        )
        assert g_res["ok"] is True
        assert g_res["total_risk_usdt"] == 0.0
        assert g_res["pyramid_zero_risk"] is True

        # Start BE guard in EmbeddedGuardManager and link an unfilled pyramid order #88888
        mgr = EmbeddedGuardManager(settings, client_factory=lambda: client)
        mgr.start_be_guard(
            symbol="METAUSDT",
            user_approval="测试滚仓联动撤单",
            be_trigger=750.0,
            be_sl=735.0,
            position_side="LONG",
            poll_seconds=0.01,
        )
        mgr.link_pyramid_order("METAUSDT", "LONG", 88888, side="BUY", qty=0.20, price=745.0)

        # Wait for base position close (polls > 4) + close_confirm + auto-cancel
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if 88888 in canceled_ids:
                break
            time.sleep(0.05)
        mgr.stop_all()

        assert 88888 in canceled_ids
        events = mgr.state_store.list_events_since(0)
        assert any(e["event_type"] == "PYRAMID_CANCELED_ON_BASE_CLOSE" for e in events)


# ---------------------------------------------------------------------------
# P0-8: 8890 crash-recovery OCO restore, modify rebind + bookTicker pre-check, overview low weight
# ---------------------------------------------------------------------------


def test_p0_8_cockpit_oco_restore_modify_rebind_and_overview_low_weight(tmp_path: Path) -> None:
    # Part A: Crash recovery restores OCO group, protects downtime-filled leg, cancels sibling!
    state_a: dict[str, Any] = {
        "algo_posts": [],
        "canceled": [],
    }

    def handler_a(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v1/exchangeInfo":
                return httpx.Response(200, json=_sample_exchange_info())
            if path == "/fapi/v1/openOrders":
                sym = str(request.url.params.get("symbol") or "")
                # Leg 1 (NVDA #1001) filled during downtime -> absent from openOrders; Leg 2 (MU #1002) still open
                if sym == "MUUSDT":
                    return httpx.Response(
                        200,
                        json=[{"symbol": "MUUSDT", "orderId": 1002, "status": "NEW", "executedQty": "0"}],
                    )
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/order":
                oid = int(request.url.params.get("orderId", 0))
                if oid == 1001:
                    return httpx.Response(200, json={"orderId": 1001, "status": "FILLED", "executedQty": "1.0"})
                return httpx.Response(200, json={"orderId": oid, "status": "NEW", "executedQty": "0"})
            if path == "/fapi/v2/positionRisk":
                sym = str(request.url.params.get("symbol") or "")
                if sym == "NVDAUSDT":
                    return httpx.Response(
                        200,
                        json=[
                            {
                                "symbol": "NVDAUSDT",
                                "positionSide": "SHORT",
                                "positionAmt": "-1.00",
                                "entryPrice": "138.00",
                                "markPrice": "137.50",
                            }
                        ],
                    )
                return httpx.Response(200, json=[])
            if path in {"/fapi/v1/openAlgoOrders", "/fapi/v1/klines"}:
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/premiumIndex":
                return httpx.Response(200, json={"symbol": "NVDAUSDT", "markPrice": "137.50"})
        if request.method == "POST" and path == "/fapi/v1/algoOrder":
            params = {k: str(v) for k, v in request.url.params.items()}
            state_a["algo_posts"].append(params)
            return httpx.Response(200, json={"algoId": 6000 + len(state_a["algo_posts"]), "algoStatus": "NEW"})
        if request.method == "DELETE" and path == "/fapi/v1/order":
            oid = int(request.url.params["orderId"])
            state_a["canceled"].append(oid)
            return httpx.Response(200, json={"orderId": oid, "status": "CANCELED"})
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)
    store.upsert_oco_group(
        group_id="oco_crash_recover",
        candidates=[
            {
                "symbol": "NVDAUSDT",
                "order_id": 1001,
                "side": "SELL",
                "position_side": "SHORT",
                "sl": 140.50,
                "tp1": 133.50,
                "tp2": 128.00,
                "be_trigger": 135.50,
                "be_sl": 137.80,
                "trail_cb": 3.0,
                "trail_cb2": 4.0,
            },
            {
                "symbol": "MUUSDT",
                "order_id": 1002,
                "side": "SELL",
                "position_side": "SHORT",
                "sl": 820.0,
                "tp1": 760.0,
            },
        ],
        user_approval="崩溃恢复测试",
        poll_seconds=0.02,
        register_cockpit_be=False,
    )

    with BinanceClient(settings, transport=httpx.MockTransport(handler_a)) as client_a:
        mgr = EmbeddedGuardManager(settings, client_factory=lambda: client_a)
        restored = mgr.restore_persisted()
        assert any(r.get("group_id") == "oco_crash_recover" for r in restored)

        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            grp = store.get_oco_group("oco_crash_recover")
            if grp and grp["status"] == "COMPLETED_SINGLE":
                break
            time.sleep(0.05)
        mgr.stop_all()

        grp_final = store.get_oco_group("oco_crash_recover")
        assert grp_final is not None and grp_final["status"] == "COMPLETED_SINGLE"
        assert 1002 in state_a["canceled"]
        # Verify trail_activate used tp1 (133.5), NEVER fell back to be_trigger (135.5)!
        trails = [o for o in state_a["algo_posts"] if o["type"] == "TRAILING_STOP_MARKET"]
        assert trails and all(float(t["activatePrice"]) == 133.5 for t in trails)

    # Part B: Cockpit /api/orders/modify bookTicker pre-check + OCO rebind + /api/overview no all-symbol openOrders
    all_sym_open_orders_called = {"count": 0}
    canceled_in_b: list[int] = []
    placed_in_b: list[dict[str, str]] = []

    def handler_b(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v1/exchangeInfo":
                return httpx.Response(200, json=_sample_exchange_info())
            if path == "/fapi/v1/ticker/bookTicker":
                return httpx.Response(200, json={"symbol": "NVDAUSDT", "bidPrice": "137.00", "askPrice": "137.05"})
            if path == "/fapi/v1/openOrders":
                if not request.url.params.get("symbol"):
                    all_sym_open_orders_called["count"] += 1
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/openAlgoOrders":
                return httpx.Response(200, json=[])
            if path == "/fapi/v2/account":
                return httpx.Response(
                    200,
                    json={
                        "totalMarginBalance": "110.0",
                        "totalWalletBalance": "105.0",
                        "availableBalance": "60.0",
                        "totalUnrealizedProfit": "5.0",
                        "totalMaintMargin": "1.0",
                    },
                )
            if path == "/fapi/v2/positionRisk":
                return httpx.Response(
                    200,
                    json=[
                        {
                            "symbol": "METAUSDT",
                            "positionSide": "LONG",
                            "positionAmt": "0.50",
                            "entryPrice": "720.0",
                            "markPrice": "730.0",
                            "unRealizedProfit": "5.0",
                            "leverage": "20",
                        }
                    ],
                )
            if path == "/api/v3/ticker/price":
                return httpx.Response(200, json=[{"symbol": "BTCUSDT", "price": "45000"}])
            if path == "/api/v3/account":
                return httpx.Response(200, json={"balances": []})
            if path == "/api/v3/openOrders":
                return httpx.Response(200, json=[])
            if path == "/sapi/v1/simple-earn/flexible/position":
                return httpx.Response(200, json={"rows": []})
            if path == "/sapi/v1/simple-earn/locked/position":
                return httpx.Response(200, json={"rows": []})
            if path == "/fapi/v1/income":
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/premiumIndex":
                return httpx.Response(200, json=[])
        if request.method == "POST":
            if path == "/sapi/v1/asset/get-funding-asset":
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/order":
                params = {k: str(v) for k, v in request.url.params.items()}
                placed_in_b.append(params)
                return httpx.Response(
                    200,
                    json={"orderId": 2002, "symbol": "NVDAUSDT", "status": "NEW", "price": params.get("price")},
                )
        if request.method == "DELETE" and path == "/fapi/v1/order":
            oid = int(request.url.params["orderId"])
            canceled_in_b.append(oid)
            return httpx.Response(200, json={"orderId": oid, "status": "CANCELED"})
        return httpx.Response(200, json={})

    settings_b = _make_settings(tmp_path / "b")
    store_b = default_state_store(settings_b.data_dir)
    store_b.upsert_oco_group(
        group_id="oco_rebind_test",
        candidates=[
            {"symbol": "NVDAUSDT", "order_id": 2001, "side": "SELL", "position_side": "SHORT", "sl": 141.0, "entry_price": 138.5}
        ],
    )
    app = create_app(
        settings=settings_b,
        client_factory=lambda s: BinanceClient(s, transport=httpx.MockTransport(handler_b)),
        enable_embedded_guards=False,
    )
    with TestClient(app) as tc:
        # 1) GTX modify crossing best_bid (SELL @ 136.90 <= bid 137.00) -> rejected WITHOUT cancelling #2001!
        r_bad = tc.post(
            "/api/orders/modify",
            json={"symbol": "NVDAUSDT", "order_id": 2001, "side": "SELL", "position_side": "SHORT", "new_price": 136.90, "qty": 0.5, "tif": "GTX"},
        )
        assert r_bad.status_code == 400
        assert "预检拦截" in r_bad.json()["detail"]
        assert canceled_in_b == []

        # 2) Valid passive GTX modify (SELL @ 138.20 > bid 137.00) -> cancels #2001, places #2002, rebinds OCO group!
        r_ok = tc.post(
            "/api/orders/modify",
            json={"symbol": "NVDAUSDT", "order_id": 2001, "side": "SELL", "position_side": "SHORT", "new_price": 138.20, "qty": 0.5, "tif": "GTX"},
        )
        assert r_ok.status_code == 200
        body = r_ok.json()
        assert body["canceled_order_id"] == 2001
        assert "oco_rebind_test" in body["rebound_oco_groups"]
        assert placed_in_b[0]["newClientOrderId"].startswith("UI_M_")
        updated_grp = store_b.get_oco_group("oco_rebind_test")
        assert updated_grp is not None and updated_grp["candidates"][0]["order_id"] == 2002

        # 3) /api/overview uses per-symbol openOrders (zero W=40 all-symbols calls) and persists peak_pnl
        ov = tc.get("/api/overview")
        assert ov.status_code == 200
        assert all_sym_open_orders_called["count"] == 0
        extremes = store_b.get_position_pnl_extremes("METAUSDT", "LONG")
        assert extremes is not None and extremes["peak_pnl_usdt"] >= 5.0

        # 4) /api/events/wait wakes on P1 event and ignores P2
        store_b.push_event("BE_MOVED", {"symbol": "METAUSDT"}, priority="P2_INFO", symbol="METAUSDT")
        ev_p1 = store_b.push_event("OCO_FILLED", {"symbol": "NVDAUSDT"}, priority="P1_ACTIONABLE", symbol="NVDAUSDT")
        w_resp = tc.get("/api/events/wait", params={"after_seq": 0, "min_priority": "P1_ACTIONABLE", "timeout": 1})
        assert w_resp.status_code == 200
        evs = w_resp.json()["events"]
        assert len(evs) == 1 and evs[0]["seq"] == ev_p1["seq"]


# ---------------------------------------------------------------------------
# Wave 1 Integration: pulse, scorecard (AI/USER split + shadows + missed alpha), boot DNA
# ---------------------------------------------------------------------------


def test_wave1_pulse_scorecard_shadows_and_boot_dna_integration(tmp_path: Path) -> None:
    now_ms = int(time.time() * 1000)

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v2/account":
            return httpx.Response(
                200,
                json={
                    "totalMarginBalance": "112.50",
                    "totalWalletBalance": "106.00",
                    "availableBalance": "62.00",
                    "totalUnrealizedProfit": "6.50",
                },
            )
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "METAUSDT",
                        "positionSide": "LONG",
                        "positionAmt": "0.50",
                        "entryPrice": "720.0",
                        "markPrice": "738.0",
                        "unRealizedProfit": "9.0",
                    }
                ],
            )
        if path == "/fapi/v1/openOrders":
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/openAlgoOrders":
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "METAUSDT",
                        "orderType": "STOP_MARKET",
                        "side": "SELL",
                        "positionSide": "LONG",
                        "triggerPrice": "722.0",
                    },
                    {
                        "symbol": "METAUSDT",
                        "orderType": "TAKE_PROFIT_MARKET",
                        "side": "SELL",
                        "positionSide": "LONG",
                        "triggerPrice": "750.0",
                    },
                    {
                        "symbol": "METAUSDT",
                        "orderType": "TRAILING_STOP_MARKET",
                        "side": "SELL",
                        "positionSide": "LONG",
                        "activatePrice": "740.0",  # early before TP1 750.0!
                        "callbackRate": "1.0",  # too tight for US_MEGA_TECH!
                    },
                ],
            )
        if path == "/fapi/v1/ticker/24hr":
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "BTCUSDT",
                        "lastPrice": "45000",
                        "priceChangePercent": "2.5",
                        "highPrice": "45500",
                        "lowPrice": "43800",
                        "quoteVolume": "2000000000",
                    },
                    {
                        "symbol": "SOLUSDT",
                        "lastPrice": "120",
                        "priceChangePercent": "8.5",
                        "highPrice": "123",
                        "lowPrice": "110",
                        "quoteVolume": "300000000",
                    },
                    {
                        "symbol": "METAUSDT",
                        "lastPrice": "738",
                        "priceChangePercent": "3.2",
                        "highPrice": "742",
                        "lowPrice": "715",
                        "quoteVolume": "250000000",
                    },
                ],
            )
        if path == "/fapi/v1/premiumIndex":
            return httpx.Response(
                200,
                json=[
                    {"symbol": "BTCUSDT", "lastFundingRate": "0.0001"},
                    {"symbol": "SOLUSDT", "lastFundingRate": "0.0001"},
                    {"symbol": "METAUSDT", "lastFundingRate": "0.0001"},
                ],
            )
        if path == "/fapi/v1/klines":
            sym = str(request.url.params.get("symbol") or "BTCUSDT")
            base = 44000.0 if sym == "BTCUSDT" else (710.0 if sym == "METAUSDT" else 112.0)
            step = base * 0.0005
            return httpx.Response(200, json=_make_klines(base, step, 60))
        if path == "/fapi/v1/depth":
            return httpx.Response(200, json={"bids": [["119.99", "5000"]], "asks": [["120.01", "5000"]]})
        if path in {
            "/futures/data/openInterestHist",
            "/futures/data/globalLongShortAccountRatio",
            "/futures/data/topLongShortPositionRatio",
        }:
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/income":
            return httpx.Response(
                200,
                json=[
                    {"tranId": 1, "time": now_ms - 5000, "symbol": "NVDAUSDT", "incomeType": "REALIZED_PNL", "income": "6.0"},
                    {"tranId": 2, "time": now_ms - 4000, "symbol": "NVDAUSDT", "incomeType": "COMMISSION", "income": "-0.12"},
                    {"tranId": 3, "time": now_ms - 3000, "symbol": "XAUUSDT", "incomeType": "REALIZED_PNL", "income": "-2.0"},
                ],
            )
        if path == "/fapi/v1/userTrades":
            sym = str(request.url.params.get("symbol") or "")
            if sym == "NVDAUSDT":
                return httpx.Response(200, json=[{"symbol": "NVDAUSDT", "orderId": 3001}])
            if sym == "XAUUSDT":
                return httpx.Response(200, json=[{"symbol": "XAUUSDT", "orderId": 3002}])
            return httpx.Response(200, json=[])
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)
    store.tag_order("NVDAUSDT", 3001, source="AI", track="B", plan_id="plan_a1")
    store.tag_order("XAUUSDT", 3002, source="UD", track="G", plan_id="plan_u1")
    sh = store.add_shadow_trade(
        symbol="ETHUSDT",
        side="LONG",
        entry_price=2000.0,
        stop_loss=1960.0,
        take_profit=2120.0,
        hypothesis_id="hyp_008",
        variant="lock_peak_30",
        risk_usdt=4.0,
    )
    store.settle_shadow_trade(sh["shadow_id"], status="TP_HIT", exit_price=2120.0, sim_r=2.85, sim_pnl_usdt=11.4)

    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        # 1) Pulse detects early/tight trail flags cleanly
        rep = run_active_pulse(client, settings, top_challengers=3)
        pos_meta = next(p for p in rep["positions"] if p["symbol"] == "METAUSDT")
        assert "TRAIL_EARLY_BEFORE_TP1" in pos_meta["flags"]
        assert "TRAIL_TOO_TIGHT" in pos_meta["flags"]
        txt = format_pulse_report(rep)
        assert "主动活水脉搏体检" in txt

        # 2) Scorecard splits AI vs USER via order_tags + userTrades, aggregates shadows (sim_r + hypothesis_id), computes Missed Alpha
        sc = compute_scorecard(client, settings, days=7, with_shadows=True)
        assert sc["by_source"]["AI"]["net"] == pytest.approx(5.88, abs=1e-3)
        assert sc["by_source"]["USER"]["net"] == pytest.approx(-2.0, abs=1e-3)
        assert sc["shadow_summary"]["available"] is True
        assert sc["shadow_summary"]["settled"] == 1
        assert sc["shadow_summary"]["net_r"] == pytest.approx(2.85)
        assert "hyp_008" in sc["shadow_summary"]["by_tag"]
        assert any(m["symbol"] == "SOLUSDT" for m in sc["missed_alpha_top3"])

        # 3) Boot DNA hydration works with live (client, settings)
        dna_txt = format_boot_dna(client, settings)
        assert "112.50 U" in dna_txt
        assert "106.00 U" in dna_txt
        assert "accel_80_300u" in dna_txt
        assert "METAUSDT LONG" in dna_txt
