from __future__ import annotations

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from typing import Any

import httpx
import pytest

from binance_assistant.analytics import MacroStructureResult, MacroWall
from binance_assistant.client import BinanceClient
from binance_assistant.config import Settings
from binance_assistant.pulse import (
    _extract_oi_metrics,
    _load_core_position_keys,
    evaluate_zero_base_reprice_gate,
    format_pulse_report,
    run_active_pulse,
)
from binance_assistant.state_store import default_state_store


def _make_settings(tmp_path: Path) -> Settings:
    return Settings(
        _env_file=None,
        binance_api_key="test_key",
        binance_api_secret="test_secret",
        custom_data_dir=tmp_path / "data",
    )


def _make_klines(
    base: float,
    step: float,
    n: int,
    *,
    interval_ms: int = 3600_000,
    end_ms: int = 1_798_115_400_000,
    amp: float | None = None,
) -> list[list[Any]]:
    rows: list[list[Any]] = []
    start_ms = end_ms - n * interval_ms
    w = amp if amp is not None else max(abs(step) * 0.6, base * 0.002)
    for i in range(n):
        c = base + i * step
        o = c - step * 0.5
        h = max(o, c) + w
        lo = min(o, c) - w
        t_open = start_ms + i * interval_ms
        t_close = t_open + interval_ms - 1
        rows.append([t_open, str(o), str(h), str(lo), str(c), "1000", t_close, "100000", 50, "500", "50000", "0"])
    return rows


def _make_box_1d_klines(
    low: float,
    high: float,
    close_last: float,
    *,
    n: int = 60,
    end_ms: int = 1_798_115_400_000,
    tail_highs: list[float] | None = None,
) -> list[list[Any]]:
    day_ms = 86_400_000
    rows: list[list[Any]] = []
    start_ms = end_ms - n * day_ms
    mid = (low + high) / 2.0
    for i in range(n):
        t_open = start_ms + i * day_ms
        t_close = t_open + day_ms - 1
        h = high
        lo = low
        c = close_last if i == n - 1 else (mid + ((i % 3) - 1) * (high - low) * 0.15)
        o = mid
        rows.append([t_open, str(o), str(h), str(lo), str(c), "5000", t_close, "500000", 100, "2500", "250000", "0"])
    if tail_highs:
        for idx, th in enumerate(tail_highs):
            pos = n - len(tail_highs) + idx
            if 0 <= pos < n:
                rows[pos][2] = str(th)
    return rows


def test_01_core_positions_json_alignment_dict_and_list(tmp_path: Path) -> None:
    # Dict format matching real data/core_positions.json
    cp_path = tmp_path / "core_positions.json"
    cp_path.write_text(
        json.dumps(
            {
                "MUUSDT:SHORT": {
                    "symbol": "MUUSDT",
                    "position_side": "SHORT",
                    "leverage": 50,
                },
                "XAUUSDT": {
                    "symbol": "XAUUSDT",
                    "position_side": "LONG",
                },
            }
        ),
        encoding="utf-8",
    )
    keys = _load_core_position_keys(tmp_path)
    assert ("MUUSDT", "SHORT") in keys
    assert ("XAUUSDT", "LONG") in keys

    # List format compatibility
    cp_path.write_text(
        json.dumps([{"symbol": "ETHUSDT", "position_side": "LONG"}]),
        encoding="utf-8",
    )
    keys_list = _load_core_position_keys(tmp_path)
    assert ("ETHUSDT", "LONG") in keys_list


def test_02_algo_tp_or_be_outside_wall_and_mu_core_slot(tmp_path: Path) -> None:
    """ALGO 3D_6D_SHELF (~0.11107) flags TP_OR_BE_OUTSIDE_WALL P1 while never suggesting BE < 1.5R;
    MUUSDT:SHORT in core_positions.json stays LONG horizon even inside a macro box."""
    now_utc = datetime(2026, 12, 22, 15, 0, tzinfo=timezone.utc)  # Regular NYSE open Tuesday
    now_ms = int(now_utc.timestamp() * 1000)

    settings = _make_settings(tmp_path)
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    # Write real-format core_positions.json for MUUSDT:SHORT
    (settings.data_dir / "core_positions.json").write_text(
        json.dumps({"MUUSDT:SHORT": {"symbol": "MUUSDT", "position_side": "SHORT", "leverage": 50}}),
        encoding="utf-8",
    )

    store = default_state_store(settings.data_dir)
    # ALGOUSDT LONG: entry=0.1062, initial_sl=0.10466 (1R=0.00154), be_trigger=0.11236 (> 0.11107 shelf!), trim=0.11368
    store.upsert_position_guard(
        "be_ALGOUSDT_LONG",
        {
            "symbol": "ALGOUSDT",
            "position_side": "LONG",
            "be_trigger": 0.11236,
            "be_sl": 0.1064,
            "policy": {
                "policy_version": "m2_champ_v1",
                "stage": "HALF_RISK",
                "initial_sl": 0.10466,
                "be_trigger": 0.11236,
                "trim_price": 0.11368,
            },
        },
        stage="HALF_RISK",
        active=True,
    )
    # SOLUSDT LONG in BOX_RANGE with SHORT-compliant BE (1.4R & 2.0x ATR) -> Alert 1b must NOT false-alarm against MID!
    store.upsert_position_guard(
        "be_SOLUSDT_LONG",
        {
            "symbol": "SOLUSDT",
            "position_side": "LONG",
            "be_trigger": 102.8,  # entry=100, sl=98 (1R=2) -> 1.4R >= 1.3R*0.92; atr=1.2 -> 2.33x ATR >= 1.8*0.92
            "be_sl": 100.18,
            "policy": {
                "policy_version": "m2_champ_v1",
                "stage": "INIT",
                "initial_sl": 98.0,
                "be_trigger": 102.8,
                "trim_price": 103.5,
            },
        },
        stage="INIT",
        active=True,
    )

    # ALGO 1d: 6D isolated wick 0.11608 + 3D clustered shelf [0.11149, 0.11107, 0.11127]
    algo_1d = _make_box_1d_klines(
        0.1000,
        0.1105,
        0.10874,
        n=60,
        end_ms=now_ms,
        tail_highs=[0.11608, 0.1102, 0.1104, 0.11149, 0.11107, 0.11127],
    )
    algo_1h = _make_klines(0.1080, 0.00001, 60, end_ms=now_ms, amp=0.0006)
    algo_4h = _make_klines(0.1070, 0.00001, 60, interval_ms=4 * 3600_000, end_ms=now_ms, amp=0.0012)

    sol_1d = _make_box_1d_klines(96.0, 106.0, 100.5, n=60, end_ms=now_ms)
    sol_1h = _make_klines(100.0, 0.01, 60, end_ms=now_ms, amp=0.6)
    sol_4h = _make_klines(100.0, 0.01, 60, interval_ms=4 * 3600_000, end_ms=now_ms, amp=1.0)

    mu_1d = _make_box_1d_klines(750.0, 820.0, 767.22, n=60, end_ms=now_ms)
    mu_1h = _make_klines(768.0, -0.05, 60, end_ms=now_ms, amp=4.0)
    mu_4h = _make_klines(775.0, -0.1, 60, interval_ms=4 * 3600_000, end_ms=now_ms, amp=7.0)

    btc_1d = _make_box_1d_klines(45000.0, 50000.0, 48000.0, n=60, end_ms=now_ms)
    btc_1h = _make_klines(47800.0, 5.0, 60, end_ms=now_ms, amp=150.0)
    btc_4h = _make_klines(47500.0, 10.0, 60, interval_ms=4 * 3600_000, end_ms=now_ms, amp=300.0)

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        sym = str(request.url.params.get("symbol") or "").upper()
        itv = str(request.url.params.get("interval") or "")
        if path == "/fapi/v2/account":
            return httpx.Response(200, json={"totalMarginBalance": "100.0", "totalWalletBalance": "100.0", "availableBalance": "60.0"})
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(
                200,
                json=[
                    {"symbol": "ALGOUSDT", "positionSide": "LONG", "positionAmt": "1000", "entryPrice": "0.1062", "markPrice": "0.10874", "unRealizedProfit": "2.54"},
                    {"symbol": "SOLUSDT", "positionSide": "LONG", "positionAmt": "1.0", "entryPrice": "100.0", "markPrice": "100.5", "unRealizedProfit": "0.50"},
                    {"symbol": "MUUSDT", "positionSide": "SHORT", "positionAmt": "-0.1", "entryPrice": "805.2", "markPrice": "767.22", "unRealizedProfit": "3.80"},
                ],
            )
        if path == "/fapi/v1/openOrders":
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/openAlgoOrders":
            algos = {
                "ALGOUSDT": [
                    {"algoId": 1, "orderType": "STOP_MARKET", "side": "SELL", "positionSide": "LONG", "triggerPrice": "0.1055", "closePosition": True},
                    {"algoId": 2, "orderType": "TAKE_PROFIT_MARKET", "side": "SELL", "positionSide": "LONG", "triggerPrice": "0.1113", "closePosition": False},
                ],
                "SOLUSDT": [
                    {"algoId": 3, "orderType": "STOP_MARKET", "side": "SELL", "positionSide": "LONG", "triggerPrice": "98.0", "closePosition": True},
                ],
                "MUUSDT": [
                    {"algoId": 4, "orderType": "STOP_MARKET", "side": "BUY", "positionSide": "SHORT", "triggerPrice": "800.0", "closePosition": True},
                ],
            }
            return httpx.Response(200, json=algos.get(sym, []))
        if path == "/fapi/v1/ticker/24hr":
            return httpx.Response(
                200,
                json=[
                    {"symbol": "BTCUSDT", "lastPrice": "48000", "priceChangePercent": "1.0", "highPrice": "48500", "lowPrice": "47200", "quoteVolume": "900000000"},
                    {"symbol": "ALGOUSDT", "lastPrice": "0.10874", "priceChangePercent": "2.5", "highPrice": "0.1112", "lowPrice": "0.105", "quoteVolume": "120000000"},
                ],
            )
        if path == "/fapi/v1/premiumIndex":
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/klines":
            if sym == "ALGOUSDT":
                return httpx.Response(200, json=algo_1d if itv == "1d" else (algo_4h if itv == "4h" else algo_1h))
            if sym == "SOLUSDT":
                return httpx.Response(200, json=sol_1d if itv == "1d" else (sol_4h if itv == "4h" else sol_1h))
            if sym == "MUUSDT":
                return httpx.Response(200, json=mu_1d if itv == "1d" else (mu_4h if itv == "4h" else mu_1h))
            return httpx.Response(200, json=btc_1d if itv == "1d" else (btc_4h if itv == "4h" else btc_1h))
        if path == "/fapi/v1/depth":
            return httpx.Response(200, json={"bids": [["100", "10"]], "asks": [["100.01", "10"]]})
        if path in {"/futures/data/openInterestHist", "/futures/data/globalLongShortAccountRatio", "/futures/data/topLongShortPositionRatio"}:
            return httpx.Response(200, json=[])
        return httpx.Response(200, json={})

    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        rep = run_active_pulse(client, settings, top_challengers=2, now_utc=now_utc)

    pos_by_sym = {p["symbol"]: p for p in rep["positions"]}
    algo = pos_by_sym["ALGOUSDT"]
    assert "TP_OR_BE_OUTSIDE_WALL" in algo["flags"]
    assert algo["nearest_wall_price"] is not None
    assert algo["nearest_wall_price"] < 0.112  # caught shelf (~0.11107), NOT 0.11608 spike
    p1_algo = [a for a in rep["action_queue"] if a["symbol"] == "ALGOUSDT" and a.get("flag") == "TP_OR_BE_OUTSIDE_WALL"]
    assert len(p1_algo) == 1
    assert p1_algo[0]["priority"] == "P1"
    assert "严禁压低BE至<1.5R" in p1_algo[0]["action"]
    assert p1_algo[0]["suggested_tp1"] <= algo["wall_inner_cap"] + 1e-6

    # SOLUSDT downgraded to SHORT in BOX_RANGE -> Alert 1b does NOT fire HORIZON_BE_MISMATCH
    sol = pos_by_sym["SOLUSDT"]
    assert sol["horizon"] == "SHORT"
    assert "HORIZON_BE_MISMATCH" not in sol["flags"]

    # MUUSDT:SHORT is in core_positions.json -> stays LONG horizon (C-track)
    mu = pos_by_sym["MUUSDT"]
    assert mu["horizon"] == "LONG"


def test_03_eth_challenger_surfaces_macro_wall_soft_red_card(tmp_path: Path) -> None:
    """Plan A: ETH challenger right beneath 6D box ceiling (AT_WALL_CEILING) is NOT hard-blocked;
    instead it passes gates with an explicit [⚠️墙体红牌: ...] intelligence tag while preserving
    macro_regime, wall_type, nearest_wall_price, room_to_wall_r, true net_rr, and max_viable_entry."""
    now_utc = datetime(2026, 12, 22, 15, 0, tzinfo=timezone.utc)
    now_ms = int(now_utc.timestamp() * 1000)
    settings = _make_settings(tmp_path)

    # ETH 1D box 1460..1555, current price 1546.5 -> right under 1555 ceiling!
    eth_1d = _make_box_1d_klines(1460.0, 1555.0, 1546.5, n=60, end_ms=now_ms)
    eth_4h = _make_klines(1510.0, 0.6, 60, interval_ms=4 * 3600_000, end_ms=now_ms, amp=8.0)
    eth_1h = _make_klines(1525.0, 0.36, 60, end_ms=now_ms, amp=7.0)
    eth_15m = _make_klines(1542.0, 0.2, 24, interval_ms=900_000, end_ms=now_ms, amp=2.0)

    btc_1d = _make_box_1d_klines(45000.0, 50000.0, 48000.0, n=60, end_ms=now_ms)
    btc_4h = _make_klines(46000.0, 35.0, 60, interval_ms=4 * 3600_000, end_ms=now_ms, amp=200.0)
    btc_1h = _make_klines(47500.0, 10.0, 60, end_ms=now_ms, amp=120.0)

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        sym = str(request.url.params.get("symbol") or "").upper()
        itv = str(request.url.params.get("interval") or "")
        if path == "/fapi/v2/account":
            return httpx.Response(200, json={"totalMarginBalance": "100.0", "totalWalletBalance": "100.0", "availableBalance": "80.0"})
        if path in {"/fapi/v2/positionRisk", "/fapi/v1/openOrders", "/fapi/v1/openAlgoOrders", "/fapi/v1/premiumIndex"}:
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/ticker/24hr":
            return httpx.Response(
                200,
                json=[
                    {"symbol": "BTCUSDT", "lastPrice": "48000", "priceChangePercent": "2.0", "highPrice": "48500", "lowPrice": "47000", "quoteVolume": "900000000"},
                    {"symbol": "ETHUSDT", "lastPrice": "1546.5", "priceChangePercent": "4.2", "highPrice": "1554.0", "lowPrice": "1480.0", "quoteVolume": "600000000"},
                ],
            )
        if path == "/fapi/v1/klines":
            if sym == "ETHUSDT":
                if itv == "1d":
                    return httpx.Response(200, json=eth_1d)
                if itv == "4h":
                    return httpx.Response(200, json=eth_4h)
                if itv == "15m":
                    return httpx.Response(200, json=eth_15m)
                return httpx.Response(200, json=eth_1h)
            return httpx.Response(200, json=btc_1d if itv == "1d" else (btc_4h if itv == "4h" else btc_1h))
        if path == "/fapi/v1/depth":
            return httpx.Response(200, json={"bids": [["1546.4", "100"]], "asks": [["1546.6", "100"]]})
        if path in {"/futures/data/openInterestHist", "/futures/data/globalLongShortAccountRatio", "/futures/data/topLongShortPositionRatio"}:
            return httpx.Response(200, json=[])
        return httpx.Response(200, json={})

    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        rep = run_active_pulse(client, settings, top_challengers=4, now_utc=now_utc)

    eth = next(c for c in rep["long_challengers"] if c["symbol"] == "ETHUSDT")
    assert eth["gates_passed"] is True
    assert not any("MACRO_WALL_GATE" in f for f in eth["gate_failures"])
    assert eth["macro_wall_flagged"] is True
    assert eth["wall_warning_tag"] is not None and "⚠️墙体红牌" in eth["wall_warning_tag"]
    assert any("MACRO_WALL_WARNING" in w for w in eth["wall_warnings"])
    assert eth["macro_regime"] in {"AT_WALL_CEILING", "BOX_RANGE"}
    assert eth["nearest_wall_price"] is not None
    assert eth["room_to_wall_r"] is not None and eth["room_to_wall_r"] < 1.8
    assert eth["max_viable_entry"] is not None
    md = format_pulse_report(rep)
    assert "⚠️墙体红牌" in md
    assert "可行深接价" in md


def test_04_btc_wall_tagged_and_reprice_count_2_and_imminent_not_skipped(tmp_path: Path) -> None:
    """1) BTC pending order hitting 1dE20(48421) with peak 48488 & persisted reprice_count=2 -> CANCEL_EXHAUSTED (P1).
    2) IMMINENT pending order (dist_atr <= 0.35) does NOT skip Z1 when origin_tp1 was already hit."""
    now_utc = datetime(2026, 12, 22, 15, 0, tzinfo=timezone.utc)
    now_ms = int(now_utc.timestamp() * 1000)
    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)

    origin_iso = (now_utc - timedelta(hours=2)).isoformat().replace("+00:00", "Z")
    # Persist lineage for BTC order #9001 with reprice_count=2
    store.tag_order(
        "BTCUSDT",
        9001,
        source="AI",
        track="A",
        meta={
            "origin_order_id": 8999,
            "origin_entry_price": 47600.0,
            "origin_created_at": origin_iso,
            "origin_tp1": 49000.0,
            "reprice_count": 2,
            "stop_loss": 47500.0,
        },
    )
    # Persist lineage for SOL IMMINENT order #9002 whose origin_tp1=105.0 was already tagged by 1h high=105.2
    store.tag_order(
        "SOLUSDT",
        9002,
        source="AI",
        track="B",
        meta={
            "origin_order_id": 9002,
            "origin_entry_price": 100.0,
            "origin_created_at": origin_iso,
            "origin_tp1": 105.0,
            "reprice_count": 0,
            "stop_loss": 98.0,
        },
    )

    # BTC 1d has 1dE20 around 48421; recent 1h candle spiked to 48488
    btc_1d = _make_box_1d_klines(46000.0, 48421.0, 48150.0, n=60, end_ms=now_ms)
    btc_4h = _make_klines(47600.0, 8.0, 60, interval_ms=4 * 3600_000, end_ms=now_ms, amp=150.0)
    btc_1h = _make_klines(47800.0, 5.0, 60, end_ms=now_ms, amp=120.0)
    btc_1h[-2][2] = "48488.0"  # tagged 1dE20/box wall
    btc_15m = _make_klines(48100.0, 2.0, 24, interval_ms=900_000, end_ms=now_ms, amp=60.0)

    # SOL IMMINENT: entry=100.0, last=100.15 (dist_atr <= 0.35 -> IMMINENT!), open-sky 1d, but 1h high spiked to 105.2 (>= origin_tp1 105.0)
    sol_1d = _make_klines(80.0, 0.35, 60, interval_ms=86_400_000, end_ms=now_ms, amp=1.0)
    sol_4h = _make_klines(95.0, 0.08, 60, interval_ms=4 * 3600_000, end_ms=now_ms, amp=0.8)
    sol_1h = _make_klines(99.5, 0.01, 60, end_ms=now_ms, amp=0.6)
    sol_1h[-1][2] = "105.2"  # already touched origin_tp1=105.0!
    sol_15m = _make_klines(100.05, 0.004, 24, interval_ms=900_000, end_ms=now_ms, amp=0.1)

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        sym = str(request.url.params.get("symbol") or "").upper()
        itv = str(request.url.params.get("interval") or "")
        if path == "/fapi/v2/account":
            return httpx.Response(200, json={"totalMarginBalance": "100.0", "totalWalletBalance": "100.0", "availableBalance": "80.0"})
        if path in {"/fapi/v2/positionRisk", "/fapi/v1/openAlgoOrders", "/fapi/v1/premiumIndex"}:
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/openOrders":
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "BTCUSDT",
                        "orderId": 9001,
                        "type": "LIMIT",
                        "side": "BUY",
                        "positionSide": "LONG",
                        "price": "48050.0",
                        "origQty": "0.005",
                        "reduceOnly": False,
                        "closePosition": False,
                        "updateTime": now_ms - 3600_000,
                    },
                    {
                        "symbol": "SOLUSDT",
                        "orderId": 9002,
                        "type": "LIMIT",
                        "side": "BUY",
                        "positionSide": "LONG",
                        "price": "100.0",
                        "origQty": "1.0",
                        "reduceOnly": False,
                        "closePosition": False,
                        "updateTime": now_ms - 1800_000,
                    },
                ],
            )
        if path == "/fapi/v1/ticker/24hr":
            return httpx.Response(
                200,
                json=[
                    {"symbol": "BTCUSDT", "lastPrice": "48150", "priceChangePercent": "1.5", "highPrice": "48500", "lowPrice": "47200", "quoteVolume": "900000000"},
                ],
            )
        if path == "/fapi/v1/klines":
            if sym == "SOLUSDT":
                if itv == "1d":
                    return httpx.Response(200, json=sol_1d)
                if itv == "4h":
                    return httpx.Response(200, json=sol_4h)
                if itv == "15m":
                    return httpx.Response(200, json=sol_15m)
                return httpx.Response(200, json=sol_1h)
            if itv == "1d":
                return httpx.Response(200, json=btc_1d)
            if itv == "4h":
                return httpx.Response(200, json=btc_4h)
            if itv == "15m":
                return httpx.Response(200, json=btc_15m)
            return httpx.Response(200, json=btc_1h)
        if path == "/fapi/v1/depth":
            return httpx.Response(200, json={"bids": [["100", "10"]], "asks": [["100.01", "10"]]})
        if path == "/futures/data/openInterestHist":
            return httpx.Response(
                200,
                json=[
                    {"sumOpenInterest": "1000.0"},
                    {"sumOpenInterest": "1000.0"},
                    {"sumOpenInterest": "990.0"},
                    {"sumOpenInterest": "980.0"},
                    {"sumOpenInterest": "970.0"},  # oi3h_pct = -3.0% <= -1.5% -> OI_FADE_WARN
                ],
            )
        if path in {"/futures/data/globalLongShortAccountRatio", "/futures/data/topLongShortPositionRatio"}:
            return httpx.Response(200, json=[])
        return httpx.Response(200, json={})

    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        rep = run_active_pulse(client, settings, top_challengers=2, now_utc=now_utc)

    ord_by_sym = {o["symbol"]: o for o in rep["pending_orders"]}
    btc_ord = ord_by_sym["BTCUSDT"]
    assert btc_ord["reprice_advice"] == "CANCEL_EXHAUSTED"
    assert "EXHAUSTED_WALL_TAGGED" in btc_ord["zero_base_gate"]["codes"]
    assert "REPRICE_COUNT_EXCEEDED" in btc_ord["zero_base_gate"]["codes"]
    assert "OI_FADE_WARN" in btc_ord["flags"]
    assert btc_ord["oi3h_pct"] == pytest.approx(-3.0, abs=0.05)

    sol_ord = ord_by_sym["SOLUSDT"]
    assert sol_ord["verdict"] == "IMMINENT"
    assert sol_ord["reprice_advice"] == "CANCEL_EXHAUSTED"
    assert "EXHAUSTED_TARGET_HIT" in sol_ord["zero_base_gate"]["codes"]

    p1_cancels = [a for a in rep["action_queue"] if a.get("advice") == "CANCEL_EXHAUSTED" and a["priority"] == "P1"]
    assert {a["symbol"] for a in p1_cancels} >= {"BTCUSDT", "SOLUSDT"}


def test_05_z2_oi_fade_soft_warning_never_standalone_hard_cancel() -> None:
    """Z2 OI fade only emits OI_FADE_WARN and NEVER triggers CANCEL_EXHAUSTED alone."""
    now_ms = 1_798_115_400_000
    kl1h = _make_klines(100.0, 0.05, 10, end_ms=now_ms, amp=0.4)
    open_sky_ctx = MacroStructureResult(
        macro_regime="BREAKOUT_TREND",
        sub_state="OPEN_SKY_TREND",
        box=None,
        nearest_wall=None,
        all_walls=(),
        wall_buffer_px=0.3,
        wall_inner_cap=None,
        room_to_wall_raw_r=None,
        room_to_wall_r=None,
        wall_touched_unconfirmed=False,
        ema1d_20=92.0,
        ema1d_50=88.0,
        ema4h_200=85.0,
        data_quality="FULL",
        direction="LONG",
        entry_price=100.0,
        stop_price=98.0,
        mark_price=100.5,
        atr_1h=1.0,
        sl_dist=2.0,
        confirmed_breakout=True,
    )
    res = evaluate_zero_base_reprice_gate(
        symbol="BTCUSDT",
        direction="LONG",
        bucket="CRYPTO_MAJOR",
        entry_price=100.0,
        stop_price=98.0,
        mark_price=100.5,
        atr_1h=1.0,
        kl1h=kl1h,
        macro_ctx=open_sky_ctx,
        origin_created_at_ms=now_ms - 30 * 60_000,
        origin_entry_price=100.0,
        origin_tp1=110.0,
        reprice_count=0,
        oi3h_pct=-2.8,  # well below -1.5% threshold
        now_ms=now_ms,
    )
    assert res["cancel_exhausted"] is False
    assert res["reprice_advice"] is None
    assert "OI_FADE_WARN" in res["soft_warnings"]

    # Also verify _extract_oi_metrics accuracy
    oi_m = _extract_oi_metrics(
        [
            {"sumOpenInterest": "100"},
            {"sumOpenInterest": "102"},
            {"sumOpenInterest": "101"},
            {"sumOpenInterest": "100"},
            {"sumOpenInterest": "98"},
        ]
    )
    assert oi_m["oi1h_pct"] == pytest.approx(-2.0)
    assert oi_m["oi3h_delta"] == pytest.approx(-4.0)
    assert oi_m["oi3h_pct"] == pytest.approx((98.0 / 102.0 - 1.0) * 100.0)


@pytest.mark.parametrize(
    ("now_utc", "expected_status"),
    [
        (datetime(2026, 12, 24, 12, 30, tzinfo=timezone.utc), "US_EARLY_CLOSE_THIN"),  # 2026-12-24 20:30 BJT Christmas Eve
        (datetime(2026, 12, 25, 15, 0, tzinfo=timezone.utc), "US_CLOSED_HOLIDAY"),     # 2026-12-25 Christmas Day
    ],
)
def test_06_us_equity_christmas_eve_and_holiday_blocking(
    tmp_path: Path, now_utc: datetime, expected_status: str
) -> None:
    """Christmas Eve half-day thin session (2026-12-24 20:30 BJT) and Christmas Day (12-25)
    block US equity challengers and trigger Z0 CANCEL_EXHAUSTED (SESSION_CLOSED_THIN) on US pending orders."""
    now_ms = int(now_utc.timestamp() * 1000)
    settings = _make_settings(tmp_path)

    nvda_1d = _make_klines(120.0, 0.5, 60, interval_ms=86_400_000, end_ms=now_ms, amp=1.5)
    nvda_4h = _make_klines(140.0, 0.15, 60, interval_ms=4 * 3600_000, end_ms=now_ms, amp=1.0)
    nvda_1h = _make_klines(148.0, 0.05, 60, end_ms=now_ms, amp=0.6)
    nvda_15m = _make_klines(150.5, 0.01, 24, interval_ms=900_000, end_ms=now_ms, amp=0.2)

    btc_1d = _make_klines(42000.0, 100.0, 60, interval_ms=86_400_000, end_ms=now_ms, amp=300.0)
    btc_4h = _make_klines(46000.0, 30.0, 60, interval_ms=4 * 3600_000, end_ms=now_ms, amp=150.0)
    btc_1h = _make_klines(47500.0, 10.0, 60, end_ms=now_ms, amp=100.0)

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        sym = str(request.url.params.get("symbol") or "").upper()
        itv = str(request.url.params.get("interval") or "")
        if path == "/fapi/v2/account":
            return httpx.Response(200, json={"totalMarginBalance": "100.0", "totalWalletBalance": "100.0", "availableBalance": "80.0"})
        if path in {"/fapi/v2/positionRisk", "/fapi/v1/openAlgoOrders", "/fapi/v1/premiumIndex"}:
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/openOrders":
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "NVDAUSDT",
                        "orderId": 7701,
                        "type": "LIMIT",
                        "side": "BUY",
                        "positionSide": "LONG",
                        "price": "150.0",
                        "origQty": "1.0",
                        "reduceOnly": False,
                        "closePosition": False,
                        "updateTime": now_ms - 1200_000,
                    }
                ],
            )
        if path == "/fapi/v1/ticker/24hr":
            return httpx.Response(
                200,
                json=[
                    {"symbol": "BTCUSDT", "lastPrice": "48000", "priceChangePercent": "2.0", "highPrice": "48500", "lowPrice": "47000", "quoteVolume": "900000000"},
                    {"symbol": "NVDAUSDT", "lastPrice": "150.8", "priceChangePercent": "4.5", "highPrice": "152.0", "lowPrice": "144.0", "quoteVolume": "400000000"},
                ],
            )
        if path == "/fapi/v1/klines":
            if sym == "NVDAUSDT":
                if itv == "1d":
                    return httpx.Response(200, json=nvda_1d)
                if itv == "4h":
                    return httpx.Response(200, json=nvda_4h)
                if itv == "15m":
                    return httpx.Response(200, json=nvda_15m)
                return httpx.Response(200, json=nvda_1h)
            return httpx.Response(200, json=btc_1d if itv == "1d" else (btc_4h if itv == "4h" else btc_1h))
        if path == "/fapi/v1/depth":
            return httpx.Response(200, json={"bids": [["150.79", "100"]], "asks": [["150.81", "100"]]})
        if path in {"/futures/data/openInterestHist", "/futures/data/globalLongShortAccountRatio", "/futures/data/topLongShortPositionRatio"}:
            return httpx.Response(200, json=[])
        return httpx.Response(200, json={})

    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        rep = run_active_pulse(client, settings, top_challengers=4, now_utc=now_utc)

    assert rep["session"]["us_equity_status"] == expected_status
    assert rep["session"]["is_us_equity_blocked"] is True

    nvda_ch = next(c for c in rep["long_challengers"] if c["symbol"] == "NVDAUSDT")
    assert nvda_ch["gates_passed"] is False
    assert any(expected_status in f for f in nvda_ch["gate_failures"])

    nvda_ord = next(o for o in rep["pending_orders"] if o["symbol"] == "NVDAUSDT")
    assert nvda_ord["reprice_advice"] == "CANCEL_EXHAUSTED"
    assert "SESSION_CLOSED_THIN" in nvda_ord["zero_base_gate"]["codes"]

    md = format_pulse_report(rep)
    assert expected_status in md


def test_07_de_mechanized_pulse_removes_ema_direction_censorship_and_renders_core_anchors() -> None:
    """Verify format_pulse_report renders objective core_anchors & extreme_funding_watch
    without black-box readiness scores or EMA direction censorship."""
    rep = {
        "equity_usdt": 100.5,
        "risk_equity_usdt": 100.5,
        "available_usdt": 98.0,
        "btc_change_24h_pct": 3.2,
        "benchmarks": {"BTCUSDT": 3.2, "US_EQUITY_BASKET": 0.5, "CN_HK_AI_BASKET": 0.4, "XAUUSDT": 0.8},
        "regime": {"regime": "CRYPTO_TREND_UP", "btc_4h_trend": "BULLISH", "btc_4h_adx": 28.0, "breadth_up_pct": 82.0},
        "session": {"session_label": "正常盘", "us_equity_status": None},
        "core_anchors": [
            {
                "symbol": "ETHUSDT",
                "mark_price": 1574.0,
                "change_24h_pct": 5.1,
                "atr_1h_pct": 1.08,
                "trend_4h": "BULLISH",
                "ema4h_200": 1573.5,
                "dist_4h_ema200_pct": 0.03,
                "ema1d_50": 1688.4,
                "dist_1d_ema50_pct": -6.78,
                "upper_wall": "3D_6D_SHELF@1583.46",
                "lower_wall": "1D_EMA20@1518.9",
                "funding_rate_pct": 0.01,
                "oi4h_pct": -0.08,
                "lsr": 1.4,
                "top": 1.85,
            }
        ],
        "extreme_funding_watch": [
            {
                "symbol": "BABYUSDT",
                "last": 0.0051,
                "chg_24h_pct": 12.3,
                "vol_m": 47.0,
                "funding_rate_pct": -0.8463,
                "range_pos_pct": 72.0,
                "crowding_hint": "空头极拥挤(负费率轧空关注)",
            }
        ],
        "positions": [],
        "pending_orders": [],
        "long_challengers": [
            {
                "symbol": "SOLUSDT",
                "bucket": "CRYPTO_MAJOR",
                "last": 60.5,
                "chg_24h_pct": 4.2,
                "range_pos_pct": 78.0,
                "h4_trend": "BULLISH",
                "rs_vs_bench_pct": 1.0,
                "funding_rate_pct": 0.01,
                "lsr": 2.7,
                "top": 2.1,
                "oi4h_pct": -0.2,
                "already_pending": False,
                "gates_passed": True,
                "gate_failures": [],
                "context_notes": ["1h均线未顺排"],
                "macro_regime": "BOX_RANGE",
                "wall_type": "4H_EMA200",
                "nearest_wall_price": 63.57,
                "room_to_wall_r": 1.5,
                "max_viable_entry": 59.8,
                "wall_warning_tag": "[⚠️墙体红牌: 4H_EMA200@63.57 room=1.50R]",
                "readiness_score": 3.5,
            }
        ],
        "short_challengers": [],
        "action_queue": [],
    }
    md = format_pulse_report(rep)
    assert "0B) 核心锚点大周期与筹码全景" in md
    assert "4hE200=1573.5(+0.0%)" in md
    assert "1dE50=1688.4(-6.8%)" in md
    assert "3B) 极端费率与筹码拥挤雷达" in md
    assert "BABYUSDT" in md
    assert "分=`" not in md
    assert "1h均线未顺排" in md
    assert "[物理底线:" not in md
