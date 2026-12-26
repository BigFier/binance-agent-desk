from __future__ import annotations

import math
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from binance_assistant.annotations import (
    AnnotationStore,
    evaluate_annotation_lifecycle,
    parse_forecast_path,
    parse_key_levels,
)
from binance_assistant.client import BinanceClient
from binance_assistant.cockpit import create_app
from binance_assistant.config import Settings


def _make_settings(tmp_path: Path) -> Settings:
    return Settings(
        _env_file=None,
        binance_api_key="test_key_1234",
        binance_api_secret="test_secret_5678",
        allow_trading=False,
        custom_data_dir=tmp_path / "data",
    )


def _sample_klines(count: int = 80, base: float = 1450.0) -> list[list]:
    rows = []
    for i in range(count):
        o = base + i * 0.5 + 4.0 * math.sin(i / 4.0)
        c = o + 1.5
        h = max(o, c) + 3.0
        l = min(o, c) - 2.5
        rows.append([1700000000000 + i * 900000, str(o), str(h), str(l), str(c), "100.0"])
    return rows


def test_annotation_store_and_parsers(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = AnnotationStore(settings)

    fpath = parse_forecast_path("0:1469:现价,4:1459:挂单,20:1517:目标")
    assert len(fpath) == 3
    assert fpath[1].bars_ahead == 4 and fpath[1].price == 1459.0

    zones = parse_key_levels("SUPPORT:1459:1h EMA20,RESISTANCE:1517.7:前高阻力")
    assert len(zones) == 2
    assert zones[0].kind == "SUPPORT" and zones[1].kind == "RESISTANCE"

    ov1 = store.upsert_annotation(
        symbol="ETHUSDT",
        bias="LONG",
        title="第一版",
        entry_price=1459.0,
        stop_loss=1438.0,
        take_profit=1517.0,
        forecast_path=fpath,
        key_levels=zones,
    )
    ov2 = store.upsert_annotation(
        symbol="ETHUSDT",
        bias="LONG",
        title="第二版",
        entry_price=1460.0,
        stop_loss=1438.0,
        take_profit=1520.0,
    )
    assert ov2.annotation_id != ov1.annotation_id
    eth_list = store.list_annotations(symbol="ETHUSDT")
    assert len(eth_list) == 1
    assert eth_list[0].title == "第二版"
    # Archived first version is preserved when active_only=False
    all_eth = store.list_annotations(symbol="ETHUSDT", active_only=False)
    assert len(all_eth) == 2
    assert any(not x.active and x.title == "第一版" for x in all_eth)

    store.upsert_annotation(symbol="SOLUSDT", bias="SHORT", title="高空")
    assert len(store.list_annotations()) == 2
    assert store.clear_annotations("ETHUSDT") == 2
    assert [x.symbol for x in store.list_annotations()] == ["SOLUSDT"]


def test_annotation_lifecycle_states(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = AnnotationStore(settings)
    base_dt = datetime(2026, 12, 12, 15, 0, 0, tzinfo=timezone.utc)
    anchor_ms = int(base_dt.timestamp() * 1000)

    ann = store.upsert_annotation(
        symbol="RIVERUSDT",
        bias="LONG",
        title="回踩低吸",
        interval="15m",
        entry_price=1.095,
        stop_loss=1.035,
        take_profit=1.240,
        quantity=33.3,
        valid_hours=6.0,
        anchor_timestamp_ms=anchor_ms,
        trade_style="日内短波段",
        analysis_timeframes="4h定势 · 15m入场",
        expected_hold_text="约 6~12 小时",
        expected_hold_max_hours=12.0,
    )
    ann.created_at = base_dt.isoformat().replace("+00:00", "Z")
    ann.expires_at = (base_dt + timedelta(hours=6)).isoformat().replace("+00:00", "Z")

    # 1. WAITING (price far from entry)
    lc_wait = evaluate_annotation_lifecycle(
        ann,
        [{"timestamp": anchor_ms, "high": 1.14, "low": 1.11, "close": 1.12}],
        current_price=1.12,
        now_utc=base_dt + timedelta(minutes=30),
    )
    assert lc_wait["status"] == "WAITING"

    # 2. IN_ENTRY_ZONE (within 0.4% of 1.095 without touching)
    lc_zone = evaluate_annotation_lifecycle(
        ann,
        [{"timestamp": anchor_ms, "high": 1.14, "low": 1.10, "close": 1.098}],
        current_price=1.098,
        now_utc=base_dt + timedelta(minutes=30),
    )
    assert lc_zone["status"] == "IN_ENTRY_ZONE"

    # 3. TRIGGERED_ACTIVE (touched 1.095, currently 1.155 -> positive simulated PnL & R)
    lc_active = evaluate_annotation_lifecycle(
        ann,
        [
            {"timestamp": anchor_ms, "high": 1.14, "low": 1.090, "close": 1.11},
            {"timestamp": anchor_ms + 900_000, "high": 1.16, "low": 1.105, "close": 1.155},
        ],
        current_price=1.155,
        now_utc=base_dt + timedelta(hours=1),
    )
    assert lc_active["status"] == "TRIGGERED_ACTIVE"
    assert lc_active["entry_touched"] is True
    assert lc_active["sim_r"] == 1.0  # (1.155 - 1.095) / (1.095 - 1.035) = 1.0R
    assert lc_active["sim_pnl_usdt"] == 2.0
    assert lc_active["held_hours"] == 1.0
    assert lc_active["hold_overdue"] is False
    assert lc_active["trade_style"] == "日内短波段"
    assert lc_active["analysis_timeframes"] == "4h定势 · 15m入场"
    assert lc_active["expected_hold_text"] == "约 6~12 小时"

    # 3b. TRIGGERED_ACTIVE past expected_hold_max_hours triggers hold_overdue=True
    lc_overdue = evaluate_annotation_lifecycle(
        ann,
        [{"timestamp": anchor_ms, "high": 1.14, "low": 1.090, "close": 1.11}],
        current_price=1.11,
        now_utc=base_dt + timedelta(hours=14),
    )
    assert lc_overdue["status"] == "TRIGGERED_ACTIVE"
    assert lc_overdue["held_hours"] == 14.0
    assert lc_overdue["hold_overdue"] is True

    # 4. HIT_TP
    lc_tp = evaluate_annotation_lifecycle(
        ann,
        [
            {"timestamp": anchor_ms, "high": 1.12, "low": 1.09, "close": 1.11},
            {"timestamp": anchor_ms + 900_000, "high": 1.25, "low": 1.11, "close": 1.245},
        ],
        current_price=1.245,
        now_utc=base_dt + timedelta(hours=2),
    )
    assert lc_tp["status"] == "HIT_TP"

    # 5. HIT_SL after entry
    lc_sl = evaluate_annotation_lifecycle(
        ann,
        [
            {"timestamp": anchor_ms, "high": 1.12, "low": 1.09, "close": 1.10},
            {"timestamp": anchor_ms + 900_000, "high": 1.10, "low": 1.03, "close": 1.035},
        ],
        current_price=1.035,
        now_utc=base_dt + timedelta(hours=2),
    )
    assert lc_sl["status"] == "HIT_SL"
    assert lc_sl["sim_r"] == -1.0

    # 6. INVALIDATED (breached SL before touching entry -> e.g. gapped or skipped)
    lc_inv = evaluate_annotation_lifecycle(
        ann,
        [{"timestamp": anchor_ms, "high": 1.030, "low": 1.010, "close": 1.020}],
        current_price=1.020,
        now_utc=base_dt + timedelta(hours=1),
    )
    assert lc_inv["status"] == "INVALIDATED"

    # 7. EXPIRED
    lc_exp = evaluate_annotation_lifecycle(
        ann,
        [{"timestamp": anchor_ms, "high": 1.15, "low": 1.12, "close": 1.13}],
        current_price=1.13,
        now_utc=base_dt + timedelta(hours=7),
    )
    assert lc_exp["status"] == "EXPIRED"


def test_cockpit_fastapi_endpoints(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = AnnotationStore(settings)
    store.upsert_annotation(
        symbol="ETHUSDT",
        bias="LONG",
        title="回踩接多",
        entry_price=1459.0,
        stop_loss=1438.0,
        take_profit=1517.0,
        forecast_path=parse_forecast_path("0:1469:现价,4:1459:挂单,20:1517:目标"),
    )

    klines = _sample_klines(80)

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/v3/ticker/price":
            return httpx.Response(200, json=[{"symbol": "ETHUSDT", "price": "1469.0"}])
        if path == "/sapi/v1/account/apiRestrictions":
            return httpx.Response(200, json={"enableReading": True, "enableWithdrawals": False})
        if path == "/api/v3/account":
            return httpx.Response(200, json={"balances": []})
        if path in {"/api/v3/openOrders", "/fapi/v1/openOrders", "/fapi/v2/positionRisk", "/fapi/v1/income"}:
            return httpx.Response(200, json=[])
        if path == "/sapi/v1/asset/get-funding-asset":
            return httpx.Response(200, json=[])
        if path in {"/sapi/v1/simple-earn/flexible/position", "/sapi/v1/simple-earn/locked/position"}:
            return httpx.Response(200, json={"rows": []})
        if path == "/fapi/v2/account":
            return httpx.Response(
                200,
                json={
                    "totalMarginBalance": "20.20",
                    "totalWalletBalance": "20.20",
                    "availableBalance": "20.20",
                    "totalUnrealizedProfit": "0.0",
                    "totalMaintMargin": "0.0",
                },
            )
        if path == "/fapi/v1/premiumIndex":
            return httpx.Response(200, json=[{"symbol": "ETHUSDT", "lastFundingRate": "0.0001"}])
        if path == "/fapi/v1/ticker/24hr":
            sym = request.url.params.get("symbol")
            row = {
                "symbol": "ETHUSDT",
                "lastPrice": "1469.0",
                "priceChangePercent": "2.1",
                "highPrice": "1480.0",
                "lowPrice": "1430.0",
                "quoteVolume": "300000000",
            }
            return httpx.Response(200, json=row if sym else [row])
        if path == "/fapi/v1/openInterest":
            return httpx.Response(200, json={"openInterest": "1000000"})
        if path in {
            "/futures/data/globalLongShortAccountRatio",
            "/futures/data/topLongShortPositionRatio",
        }:
            return httpx.Response(200, json=[{"longShortRatio": "1.5"}])
        if path == "/futures/data/takerlongshortRatio":
            return httpx.Response(200, json=[{"buySellRatio": "1.15"}])
        if path == "/futures/data/openInterestHist":
            return httpx.Response(200, json=[{"sumOpenInterest": "1000"}, {"sumOpenInterest": "1020"}])
        if path == "/fapi/v1/depth":
            return httpx.Response(200, json={"bids": [["1468", "10"]], "asks": [["1470", "8"]]})
        if path == "/fapi/v1/fundingRate":
            return httpx.Response(200, json=[{"fundingRate": "0.0001"}])
        if path == "/fapi/v1/klines":
            return httpx.Response(200, json=klines)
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
                                {"filterType": "MIN_NOTIONAL", "notional": "20"},
                            ],
                        }
                    ]
                },
            )
        return httpx.Response(404, json={})

    app = create_app(
        settings=settings,
        client_factory=lambda s: BinanceClient(s, transport=httpx.MockTransport(handler)),
    )
    tc = TestClient(app)

    r_home = tc.get("/")
    assert r_home.status_code == 200
    assert "币安 AI 决策驾驶舱" in r_home.text

    r_health = tc.get("/api/health")
    assert r_health.status_code == 200
    assert r_health.json()["ok"] is True
    assert r_health.json()["port"] == 8890

    r_ann = tc.get("/api/annotations?symbol=ETHUSDT")
    assert r_ann.status_code == 200
    assert len(r_ann.json()["annotations"]) == 1

    r_kl = tc.get("/api/klines?symbol=ETHUSDT&interval=15m&limit=80")
    assert r_kl.status_code == 200
    kdata = r_kl.json()
    assert len(kdata["bars"]) == 80
    assert kdata["last_price"] > 0
    assert kdata["active_tf"]["close"] > 0
    assert "context" not in kdata
    assert kdata["annotation_lifecycle"] is not None
    assert "created_bjt" in kdata["annotation_lifecycle"]

    r_ctx = tc.get("/api/context?symbol=ETHUSDT")
    assert r_ctx.status_code == 200
    cdata = r_ctx.json()
    assert cdata["symbol"] == "ETHUSDT"
    assert cdata["microstructure"]["taker_buy_sell_ratio"] == 1.15
    assert cdata["historical"] is not None
    assert "15m" in cdata["timeframes"]
    assert "1h" in cdata["timeframes"]

    r_size = tc.get(
        "/api/size?symbol=ETHUSDT&side=BUY&stop_price=1420&entry_price=1460&take_profit_price=1540&risk_usdt=2.0&equity_usdt=20.2&leverage=10"
    )
    assert r_size.status_code == 200
    s_data = r_size.json()
    assert s_data["quantity"] == 0.05
    assert s_data["recommended_leverage"] == 10
    assert s_data["expected_profit_gross_usdt"] == 4.0
    assert s_data["expected_profit_net_maker_usdt"] is not None and s_data["expected_profit_net_maker_usdt"] > 3.9
    assert s_data["expected_loss_net_maker_usdt"] is not None and s_data["expected_loss_net_maker_usdt"] > 2.0
    assert s_data["expected_profit_roi_pct"] is not None
    assert s_data["est_liquidation_price"] is not None

    # Margin x Leverage mode (5 USDT x 10x = 50 USDT notional -> 0.034 ETH @ 1460)
    r_margin = tc.get(
        "/api/size?symbol=ETHUSDT&side=BUY&stop_price=1420&entry_price=1460&take_profit_price=1540&margin_usdt=5.0&leverage=10&equity_usdt=20.2"
    )
    assert r_margin.status_code == 200
    m_data = r_margin.json()
    assert m_data["quantity"] == 0.034
    assert m_data["recommended_leverage"] == 10
    assert m_data["required_margin_usdt"] < 5.05

    # High leverage causing liquidation before SL triggers warning
    r_liq = tc.get(
        "/api/size?symbol=ETHUSDT&side=BUY&stop_price=1350&entry_price=1460&leverage=25&risk_usdt=2.0&equity_usdt=20.2"
    )
    assert r_liq.status_code == 200
    assert any("早于止损价" in w for w in r_liq.json()["warnings"])

    r_ov = tc.get("/api/overview")
    assert r_ov.status_code == 200
    assert r_ov.json()["total_equity_usdt"] == 20.2
    assert r_ov.json()["annotated_symbols"] == ["ETHUSDT"]
    assert r_ov.json()["futures_margin_mode"] == "cross"
    assert r_ov.json()["unprotected_positions"] == []

    r_scan = tc.get("/api/scan?top=5")
    assert r_scan.status_code == 200
    assert r_scan.json()["universe_count"] == 1

    # Cross-margin sizing on 20.2U wallet gives realistic cross liquidation price
    r_cross = tc.get(
        "/api/size?symbol=ETHUSDT&side=BUY&stop_price=1420&entry_price=1460&take_profit_price=1540&risk_usdt=2.0&equity_usdt=20.2&leverage=20&margin_mode=cross"
    )
    assert r_cross.status_code == 200
    c_data = r_cross.json()
    assert c_data["margin_mode"] == "cross"
    assert c_data["est_liquidation_price"] < 1200.0
    assert c_data["est_isolated_liquidation_price"] > 1380.0
    assert c_data["risk_pct_of_equity"] is not None and c_data["risk_pct_of_equity"] > 9.0
    assert not any("逐仓预估强平价" in w for w in c_data["warnings"])

    # Auto-archiving when an annotation hits EXPIRED in /api/klines
    expired_ann = store.upsert_annotation(
        symbol="SOLUSDT",
        bias="LONG",
        title="已过期测试",
        entry_price=50.0,
        stop_loss=48.0,
        take_profit=56.0,
        valid_hours=1.0,
    )
    all_items = store._load_all()
    for it in all_items:
        if it.annotation_id == expired_ann.annotation_id:
            old_dt = (datetime.now(timezone.utc) - timedelta(hours=3)).isoformat().replace("+00:00", "Z")
            exp_dt = (datetime.now(timezone.utc) - timedelta(hours=2)).isoformat().replace("+00:00", "Z")
            it.created_at = old_dt
            it.expires_at = exp_dt
    store._save_all(all_items)

    r_kl_sol = tc.get("/api/klines?symbol=SOLUSDT&interval=15m&limit=80")
    assert r_kl_sol.status_code == 200
    sol_kdata = r_kl_sol.json()
    assert sol_kdata["auto_archived"] is True
    assert "SOLUSDT" not in sol_kdata["annotated_symbols"]

    r_hist = tc.get("/api/annotations/history?limit=10")
    assert r_hist.status_code == 200
    hist_payload = r_hist.json()
    assert hist_payload["stats"]["total_archived"] >= 1
    assert any(h["annotation_id"] == expired_ann.annotation_id and h["final_status"] == "EXPIRED" for h in hist_payload["history"])


def test_overview_flags_unprotected_cross_position(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    klines = _sample_klines(80)

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/v3/ticker/price":
            return httpx.Response(200, json=[])
        if path == "/sapi/v1/account/apiRestrictions":
            return httpx.Response(200, json={"enableReading": True, "enableWithdrawals": False})
        if path == "/api/v3/account":
            return httpx.Response(200, json={"balances": []})
        if path in {"/api/v3/openOrders", "/fapi/v1/openOrders", "/fapi/v1/income"}:
            return httpx.Response(200, json=[])
        if path == "/sapi/v1/asset/get-funding-asset":
            return httpx.Response(200, json=[])
        if path in {"/sapi/v1/simple-earn/flexible/position", "/sapi/v1/simple-earn/locked/position"}:
            return httpx.Response(200, json={"rows": []})
        if path == "/fapi/v2/account":
            return httpx.Response(
                200,
                json={
                    "totalMarginBalance": "20.20",
                    "totalWalletBalance": "20.20",
                    "availableBalance": "16.50",
                    "totalUnrealizedProfit": "0.10",
                    "totalMaintMargin": "0.20",
                    "multiAssetsMargin": True,
                },
            )
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "RIVERUSDT",
                        "positionAmt": "33.3",
                        "entryPrice": "1.095",
                        "markPrice": "1.11",
                        "liquidationPrice": "0.49",
                        "leverage": "20",
                        "marginType": "cross",
                        "notional": "36.96",
                        "unRealizedProfit": "0.50",
                    }
                ],
            )
        if path == "/fapi/v1/premiumIndex":
            return httpx.Response(200, json=[{"symbol": "RIVERUSDT", "lastFundingRate": "0.0001"}])
        if path == "/fapi/v1/klines":
            return httpx.Response(200, json=klines)
        return httpx.Response(404, json={})

    app = create_app(
        settings=settings,
        client_factory=lambda s: BinanceClient(s, transport=httpx.MockTransport(handler)),
    )
    tc = TestClient(app)
    ov = tc.get("/api/overview").json()
    assert ov["futures_margin_mode"] == "cross"
    assert ov["multi_assets_margin"] is True
    assert len(ov["unprotected_positions"]) == 1
    assert ov["unprotected_positions"][0]["symbol"] == "RIVERUSDT"


def test_annotation_milestones_and_pullback_signals(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = AnnotationStore(settings)
    base_dt = datetime(2026, 12, 13, 2, 0, 0, tzinfo=timezone.utc)
    anchor_ms = int(base_dt.timestamp() * 1000)

    ann = store.upsert_annotation(
        symbol="ETHUSDT",
        bias="LONG",
        title="回踩 1h EMA20 接多",
        interval="15m",
        entry_price=1459.0,
        stop_loss=1438.0,
        take_profit=1517.0,
        quantity=0.095,
        risk_usdt=2.0,
        valid_hours=4.0,
        anchor_timestamp_ms=anchor_ms,
        expected_hold_text="约 8~18 小时",
        expected_hold_max_hours=18.0,
    )
    ann.created_at = base_dt.isoformat().replace("+00:00", "Z")
    ann.expires_at = (base_dt + timedelta(hours=4)).isoformat().replace("+00:00", "Z")

    # Entry touched at 1459, peaked at 1497.5 (+1.83R), then pulled back to 1478 (+0.90R -> ~50.8% drawdown)
    lc = evaluate_annotation_lifecycle(
        ann,
        [
            {"timestamp": anchor_ms, "high": 1465.0, "low": 1458.5, "close": 1462.0},
            {"timestamp": anchor_ms + 900_000, "high": 1497.5, "low": 1461.0, "close": 1492.0},
            {"timestamp": anchor_ms + 1_800_000, "high": 1492.0, "low": 1477.0, "close": 1478.0},
        ],
        current_price=1478.0,
        now_utc=base_dt + timedelta(hours=3),
    )
    assert lc["status"] == "TRIGGERED_ACTIVE"
    assert lc["breakeven_trigger_price"] == 1480.0  # 1459 + (1459 - 1438)
    assert lc["breakeven_sl_price"] == 1460.8       # 1459 * 1.0012 rounded to 1 decimal
    assert lc["partial_tp_price"] == 1490.5         # 1459 + 1.5 * 21
    assert lc["peak_price"] == 1497.5
    assert lc["peak_r"] == 1.83
    assert lc["peak_pnl_usdt"] == 3.66
    assert lc["be_reached"] is True
    assert lc["partial_tp_reached"] is True
    assert lc["profit_drawdown_pct"] is not None and lc["profit_drawdown_pct"] > 45.0
    assert lc["profit_pullback_alert"] is True
    codes = {s["code"] for s in lc["management_signals"]}
    assert {"BREAKEVEN_READY", "PARTIAL_TP_READY", "PROFIT_PULLBACK"}.issubset(codes)


def test_overview_live_management_breakeven_and_pullback(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    state = {"pnl": "3.60", "mark": "1497.0"}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/v3/ticker/price":
            return httpx.Response(200, json=[])
        if path == "/sapi/v1/account/apiRestrictions":
            return httpx.Response(200, json={"enableReading": True, "enableWithdrawals": False})
        if path == "/api/v3/account":
            return httpx.Response(200, json={"balances": []})
        if path in {"/api/v3/openOrders", "/fapi/v1/income"}:
            return httpx.Response(200, json=[])
        if path == "/sapi/v1/asset/get-funding-asset":
            return httpx.Response(200, json=[])
        if path in {"/sapi/v1/simple-earn/flexible/position", "/sapi/v1/simple-earn/locked/position"}:
            return httpx.Response(200, json={"rows": []})
        if path == "/fapi/v2/account":
            return httpx.Response(
                200,
                json={
                    "totalMarginBalance": "20.20",
                    "totalWalletBalance": "20.20",
                    "availableBalance": "15.00",
                    "totalUnrealizedProfit": state["pnl"],
                    "totalMaintMargin": "0.20",
                },
            )
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "ETHUSDT",
                        "positionSide": "LONG",
                        "positionAmt": "0.095",
                        "entryPrice": "1459.0",
                        "markPrice": state["mark"],
                        "liquidationPrice": "1250.0",
                        "leverage": "9",
                        "marginType": "cross",
                        "notional": "140.0",
                        "unRealizedProfit": state["pnl"],
                    }
                ],
            )
        if path == "/fapi/v1/openOrders":
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "ETHUSDT",
                        "orderId": 1001,
                        "side": "SELL",
                        "type": "STOP_MARKET",
                        "positionSide": "LONG",
                        "price": "0",
                        "stopPrice": "1438.0",
                        "origQty": "0",
                        "executedQty": "0",
                        "reduceOnly": True,
                        "closePosition": True,
                        "status": "NEW",
                        "updateTime": 1700000000000,
                    }
                ],
            )
        if path == "/fapi/v1/premiumIndex":
            return httpx.Response(200, json=[{"symbol": "ETHUSDT", "lastFundingRate": "0.0001"}])
        return httpx.Response(404, json={})

    app = create_app(
        settings=settings,
        client_factory=lambda s: BinanceClient(s, transport=httpx.MockTransport(handler)),
    )
    tc = TestClient(app)

    # First poll: +3.60U (~1.8R vs 1.995U SL risk) -> LIVE_BREAKEVEN_READY & LIVE_PARTIAL_TP_READY
    ov1 = tc.get("/api/overview").json()
    assert len(ov1["live_management"]) == 1
    m1 = ov1["live_management"][0]
    assert m1["peak_pnl_usdt"] == 3.6
    assert m1["suggested_be_sl"] == 1461.6
    assert m1["sl_already_breakeven"] is False
    codes1 = {s["code"] for s in m1["signals"]}
    assert "LIVE_BREAKEVEN_READY" in codes1
    assert "LIVE_PARTIAL_TP_READY" in codes1

    # Simulate cache expiry + profit pullback from 3.60U down to 1.80U (50% drawdown)
    state["pnl"] = "1.80"
    state["mark"] = "1478.0"
    app2 = create_app(
        settings=settings,
        client_factory=lambda s: BinanceClient(s, transport=httpx.MockTransport(handler)),
    )
    tc2 = TestClient(app2)
    # Seed peak first, then drop after clearing cache via manual route or direct unit call
    from binance_assistant.cockpit import _evaluate_live_position_management
    from binance_assistant.models import FuturesPosition

    pos_dropped = FuturesPosition(
        symbol="ETHUSDT",
        position_side="LONG",
        side="LONG",
        quantity=0.095,
        entry_price=1459.0,
        mark_price=1478.0,
        unrealized_pnl=1.80,
        stop_loss_prices=[1438.0],
    )
    m2 = _evaluate_live_position_management(pos_dropped, None, 20.2, peak_pnl=3.60)
    assert m2["drawdown_pct"] == 50.0
    codes2 = {s["code"] for s in m2["signals"]}
    assert "LIVE_PROFIT_PULLBACK" in codes2
    assert "LIVE_BREAKEVEN_READY" in codes2
    assert tc2.get("/api/health").status_code == 200


def test_overview_ignores_opposite_bias_annotation(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = AnnotationStore(settings)
    # Active LONG annotation for SOLUSDT while live position is SHORT
    store.upsert_annotation(
        symbol="SOLUSDT",
        bias="LONG",
        title="逆向做多方案",
        entry_price=56.0,
        stop_loss=54.0,
        take_profit=61.0,
        partial_tp_price=60.0,
        risk_usdt=5.0,
    )

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/api/v3/account":
            return httpx.Response(200, json={"balances": []})
        if path == "/api/v3/openOrders":
            return httpx.Response(200, json=[])
        if path == "/sapi/v1/asset/get-funding-asset":
            return httpx.Response(200, json=[])
        if path in {"/sapi/v1/simple-earn/flexible/position", "/sapi/v1/simple-earn/locked/position"}:
            return httpx.Response(200, json={"rows": []})
        if path == "/fapi/v2/account":
            return httpx.Response(
                200,
                json={
                    "totalMarginBalance": "20.20",
                    "totalWalletBalance": "20.20",
                    "availableBalance": "10.00",
                    "totalUnrealizedProfit": "0.50",
                    "totalMaintMargin": "0.10",
                },
            )
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "SOLUSDT",
                        "positionSide": "SHORT",
                        "positionAmt": "-3.44",
                        "entryPrice": "57.92",
                        "markPrice": "57.77",
                        "liquidationPrice": "63.0",
                        "leverage": "20",
                        "marginType": "cross",
                        "notional": "-198.7",
                        "unRealizedProfit": "0.50",
                    }
                ],
            )
        if path in {"/fapi/v1/openOrders", "/fapi/v1/openAlgoOrders", "/fapi/v1/income"}:
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/premiumIndex":
            return httpx.Response(200, json=[{"symbol": "SOLUSDT", "lastFundingRate": "0.0001"}])
        return httpx.Response(404, json={})

    app = create_app(
        settings=settings,
        client_factory=lambda s: BinanceClient(s, transport=httpx.MockTransport(handler)),
    )
    tc = TestClient(app)
    ov = tc.get("/api/overview").json()
    assert len(ov["live_management"]) == 1
    mgmt = ov["live_management"][0]
    assert mgmt["symbol"] == "SOLUSDT"
    assert mgmt["side"] == "SHORT"
    # Must NOT use LONG annotation's risk_usdt=5.0 or partial_tp_price=60.0 (57.77 <= 60.0)
    assert mgmt["risk_unit_usdt"] == pytest.approx(2.02, abs=0.02)
    sig_codes = {s["code"] for s in mgmt["signals"]}
    assert "LIVE_PARTIAL_TP_READY" not in sig_codes
    assert "LIVE_MISSING_SL" in sig_codes


def test_ttl_cache_stale_while_revalidate() -> None:
    import time
    from binance_assistant.cockpit import _TTLCache

    cache = _TTLCache()
    cache.set("k", {"v": 1}, ttl_seconds=0.05, stale_seconds=1.0)
    val, fresh = cache.get_with_stale("k")
    assert val == {"v": 1} and fresh is True
    assert cache.get("k") == {"v": 1}

    time.sleep(0.08)
    val2, fresh2 = cache.get_with_stale("k")
    assert val2 == {"v": 1} and fresh2 is False
    assert cache.get("k") is None

    cache.set("k2", {"v": 2}, ttl_seconds=0.01, stale_seconds=0.02)
    time.sleep(0.05)
    val3, fresh3 = cache.get_with_stale("k2")
    assert val3 is None and fresh3 is False


def test_cockpit_position_slot_classification(tmp_path: Path) -> None:
    import json
    from binance_assistant.cockpit import _classify_position_slot, _load_core_slot_keys
    from binance_assistant.config import Settings

    data_dir = tmp_path / "data"
    data_dir.mkdir()
    (data_dir / "core_positions.json").write_text(
        json.dumps({"MUUSDT:SHORT": {"symbol": "MUUSDT", "position_side": "SHORT", "leverage": 50}}),
        encoding="utf-8",
    )
    cfg = Settings(_env_file=None, custom_data_dir=data_dir)
    core_keys = _load_core_slot_keys(cfg)
    assert core_keys == {"MUUSDT:SHORT"}
    assert _classify_position_slot("MUUSDT", "SHORT", core_keys)[0] == "core"
    assert _classify_position_slot("MUUSDT", "LONG", core_keys)[0] == "swing"
    assert _classify_position_slot("XAUUSDT", "LONG", core_keys)[0] == "gold"
    assert _classify_position_slot("METAUSDT", "LONG", core_keys)[0] == "swing"


def test_cockpit_direct_limit_order_modify_and_cancel(tmp_path: Path) -> None:
    placed: list[dict[str, str]] = []
    canceled: list[str] = []
    reject_next = {"flag": False}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v1/time":
            return httpx.Response(200, json={"serverTime": 1700000000000})
        if path == "/fapi/v1/exchangeInfo":
            return httpx.Response(
                200,
                json={
                    "symbols": [
                        {
                            "symbol": "XAUUSDT",
                            "filters": [
                                {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                                {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                                {"filterType": "MIN_NOTIONAL", "notional": "5"},
                            ],
                        }
                    ]
                },
            )
        if path == "/fapi/v1/depth":
            return httpx.Response(
                200,
                json={
                    "bids": [["3591.20", "10"], ["3588.90", "50"]],
                    "asks": [["3591.30", "8"], ["3595.00", "25"]],
                },
            )
        if path == "/fapi/v1/order" and request.method == "POST":
            if reject_next["flag"]:
                reject_next["flag"] = False
                return httpx.Response(400, json={"code": -5022, "msg": "Post Only rejected"})
            qs = dict(request.url.params)
            placed.append(qs)
            return httpx.Response(
                200,
                json={
                    "orderId": 99000 + len(placed),
                    "symbol": qs["symbol"],
                    "side": qs["side"],
                    "positionSide": qs["positionSide"],
                    "price": qs["price"],
                    "origQty": qs["quantity"],
                    "status": "NEW",
                    "timeInForce": qs["timeInForce"],
                },
            )
        if path == "/fapi/v1/order" and request.method == "DELETE":
            qs = dict(request.url.params)
            canceled.append(qs["orderId"])
            return httpx.Response(200, json={"orderId": int(qs["orderId"]), "status": "CANCELED"})
        return httpx.Response(404, json={})

    # 1. Read-only blocks writes with 403
    ro_settings = _make_settings(tmp_path / "ro")
    ro_app = create_app(
        settings=ro_settings,
        client_factory=lambda s: BinanceClient(s, transport=httpx.MockTransport(handler)),
    )
    ro_tc = TestClient(ro_app)
    assert ro_tc.post("/api/orders/limit", json={"symbol": "XAUUSDT", "side": "BUY", "position_side": "LONG", "price": 3591.2, "qty": 0.06}).status_code == 403

    # 2. Trading enabled works end-to-end
    settings = Settings(
        binance_api_key="test-key",
        binance_api_secret="test-secret",
        binance_testnet=True,
        allow_trading=True,
        max_single_order_usdt=500.0,
        custom_data_dir=tmp_path / "rw",
    )
    app = create_app(
        settings=settings,
        client_factory=lambda s: BinanceClient(s, transport=httpx.MockTransport(handler)),
        enable_embedded_guards=False,
    )
    tc = TestClient(app)

    r_book = tc.get("/api/book?symbol=XAUUSDT")
    assert r_book.status_code == 200
    bdata = r_book.json()
    assert bdata["best_bid"] == 3591.2
    assert bdata["top_bids"][0]["price"] == 3588.9

    r_lim = tc.post(
        "/api/orders/limit",
        json={"symbol": "XAUUSDT", "side": "BUY", "position_side": "LONG", "price": 3591.234, "qty": 0.0609, "tif": "GTX"},
    )
    assert r_lim.status_code == 200
    ldata = r_lim.json()
    assert ldata["rounded_price"] == 3591.23
    assert ldata["rounded_qty"] == 0.06
    assert ldata["order"]["orderId"] == 99001

    r_mod = tc.post(
        "/api/orders/modify",
        json={"symbol": "XAUUSDT", "order_id": 99001, "side": "BUY", "position_side": "LONG", "new_price": 3588.9, "qty": 0.06, "tif": "GTX"},
    )
    assert r_mod.status_code == 200
    assert r_mod.json()["canceled_order_id"] == 99001
    assert r_mod.json()["rounded_price"] == 3588.9
    assert "99001" in canceled

    reject_next["flag"] = True
    r_rej = tc.post(
        "/api/orders/limit",
        json={"symbol": "XAUUSDT", "side": "BUY", "position_side": "LONG", "price": 3600.0, "qty": 0.06, "tif": "GTX"},
    )
    assert r_rej.status_code == 400
    assert "Post-Only" in r_rej.json()["detail"]

    r_can = tc.post("/api/orders/cancel", json={"symbol": "XAUUSDT", "order_id": 99002})
    assert r_can.status_code == 200
    assert "99002" in canceled


def test_ttl_cache_evicts_expired_and_enforces_max_size() -> None:
    import time
    from binance_assistant.cockpit import _TTLCache

    cache = _TTLCache(max_size=4)
    # 1) Expired entries beyond stale_until are pruned on subsequent writes
    cache.set("old1", 1, ttl_seconds=0.01, stale_seconds=0.02)
    cache.set("old2", 2, ttl_seconds=0.01, stale_seconds=0.02)
    time.sleep(0.05)
    for i in range(4):
        cache.set(f"fresh_{i}", i, ttl_seconds=10.0, stale_seconds=60.0)
    assert len(cache) == 4
    assert cache.get_with_stale("old1") == (None, False)
    assert cache.get_with_stale("old2") == (None, False)

    # 2) Exceeding max_size evicts oldest live entry
    cache.set("fresh_4", 4, ttl_seconds=10.0, stale_seconds=60.0)
    assert len(cache) == 4
    assert cache.get("fresh_0") is None
    assert cache.get("fresh_4") == 4

    # 3) Default max_size is 256
    default_cache = _TTLCache()
    for i in range(270):
        default_cache.set(f"k_{i}", i, ttl_seconds=60.0, stale_seconds=120.0)
    assert len(default_cache) == 256
    assert default_cache.get("k_0") is None
    assert default_cache.get("k_269") == 269


def test_cockpit_log_rotation_keeps_latest_three_archives(tmp_path: Path) -> None:
    from binance_assistant.cockpit import _rotate_log_if_oversized

    log_dir = tmp_path / "logs"
    log_dir.mkdir(parents=True)
    log_file = log_dir / "cockpit_stdout.log"

    # Under threshold -> no rotation
    log_file.write_bytes(b"x" * 100)
    assert _rotate_log_if_oversized(log_file, max_bytes=200, keep_archives=3) is None
    assert log_file.exists()

    # Rotate 5 times -> archive directory retains at most 3 newest copies
    for idx in range(5):
        log_file.write_bytes(f"chunk-{idx}-".encode() * 40)
        archived = _rotate_log_if_oversized(log_file, max_bytes=200, keep_archives=3)
        assert archived is not None
        assert not log_file.exists()

    archives = sorted((log_dir / "archive").glob("cockpit_stdout_*.log"))
    assert len(archives) == 3
    contents = [p.read_text(encoding="utf-8") for p in archives]
    assert any("chunk-4-" in c for c in contents)
    assert not any("chunk-0-" in c for c in contents)


def test_ws_be_handoff_exception_logs_stderr_and_pushes_p0_critical(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    settings = Settings(
        _env_file=None,
        binance_api_key="test_key_ws",
        binance_api_secret="test_secret_ws",
        allow_trading=True,
        custom_data_dir=tmp_path / "data",
    )
    app = create_app(
        settings=settings,
        client_factory=lambda s: BinanceClient(s, transport=httpx.MockTransport(lambda req: httpx.Response(200, json={}))),
        enable_embedded_guards=True,
        enable_ws_hub=False,
    )

    def _boom(*args, **kwargs):
        raise RuntimeError("simulated m2 handoff failure")

    app.state.guard_manager.start_m2_policy_from_oco_leg = _boom
    app.state.ws_oco_router._on_be_handoff({"symbol": "ENAUSDT", "position_side": "LONG", "order_id": 12345})

    captured = capsys.readouterr()
    assert "WS_BE_HANDOFF" in captured.err or "_on_ws_be_handoff failed" in captured.err
    assert "ENAUSDT" in captured.err

    events = app.state.state_store.list_events_since(after_seq=0, status="PENDING", limit=20)
    handoff_evs = [e for e in events if e.get("event_type") == "WS_BE_HANDOFF_FAILED"]
    assert len(handoff_evs) == 1
    assert handoff_evs[0]["priority"] == "P0_CRITICAL"
    assert handoff_evs[0]["symbol"] == "ENAUSDT"


def test_api_book_dynamic_global_risk_cap_and_nearest_valid_sl(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v2/account":
            # RiskEquity = min(400, 420) = 400U -> compound_300_800u tier -> global_risk_cap_pct = 12.0%
            return httpx.Response(
                200,
                json={
                    "totalWalletBalance": "400.0",
                    "totalMarginBalance": "420.0",
                    "availableBalance": "350.0",
                    "totalUnrealizedProfit": "20.0",
                    "totalMaintMargin": "2.0",
                },
            )
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "ETHUSDT",
                        "positionSide": "LONG",
                        "positionAmt": "0.1",
                        "entryPrice": "2000.0",
                        "markPrice": "2020.0",
                        "liquidationPrice": "1200.0",
                        "leverage": "10",
                        "marginType": "cross",
                        "notional": "202.0",
                        "unRealizedProfit": "2.0",
                    }
                ],
            )
        if path == "/fapi/v1/openOrders":
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/openAlgoOrders":
            # Two protective SLs: 1850 (farther) listed first, 1950 (nearest valid to entry 2000) second!
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "ETHUSDT",
                        "algoId": 11,
                        "side": "SELL",
                        "positionSide": "LONG",
                        "orderType": "STOP_MARKET",
                        "triggerPrice": "1850.0",
                        "closePosition": True,
                        "algoStatus": "NEW",
                    },
                    {
                        "symbol": "ETHUSDT",
                        "algoId": 12,
                        "side": "SELL",
                        "positionSide": "LONG",
                        "orderType": "STOP_MARKET",
                        "triggerPrice": "1950.0",
                        "closePosition": True,
                        "algoStatus": "NEW",
                    },
                ],
            )
        if path == "/fapi/v1/premiumIndex":
            return httpx.Response(200, json={"symbol": "ETHUSDT", "lastFundingRate": "0.0001"})
        if path == "/fapi/v1/income":
            return httpx.Response(200, json=[])
        if path == "/api/v3/account":
            return httpx.Response(200, json={"balances": []})
        if path in {"/api/v3/openOrders", "/api/v3/ticker/price", "/sapi/v1/asset/get-funding-asset"}:
            return httpx.Response(200, json=[])
        if path in {"/sapi/v1/simple-earn/flexible/position", "/sapi/v1/simple-earn/locked/position"}:
            return httpx.Response(200, json={"rows": []})
        if path == "/fapi/v1/depth":
            return httpx.Response(200, json={"bids": [["2019.5", "5"]], "asks": [["2020.5", "5"]]})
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
                                {"filterType": "MIN_NOTIONAL", "notional": "5"},
                            ],
                        }
                    ]
                },
            )
        return httpx.Response(200, json={})

    app = create_app(
        settings=settings,
        client_factory=lambda s: BinanceClient(s, transport=httpx.MockTransport(handler)),
        enable_embedded_guards=False,
        enable_ws_hub=False,
    )
    tc = TestClient(app)
    assert tc.get("/api/overview").status_code == 200
    bdata = tc.get("/api/book?symbol=ETHUSDT").json()
    ar = bdata["account_risk"]
    assert ar["equity_usdt"] == pytest.approx(400.0)
    assert ar["global_risk_cap_pct"] == pytest.approx(12.0)
    assert ar["active_sl_by_side"]["LONG"] == pytest.approx(1950.0)
