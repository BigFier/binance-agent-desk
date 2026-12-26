from __future__ import annotations

import json
import math
from pathlib import Path

import httpx
import pytest

from binance_assistant.analytics import (
    summarize_historical_levels,
    summarize_klines,
    summarize_microstructure,
)
from binance_assistant.brain import BrainStore
from binance_assistant.client import BinanceClient, TradingDisabledError
from binance_assistant.config import Settings
from binance_assistant.planner import ActionPlanner
from binance_assistant.scanner import MarketScanner
from binance_assistant.sizing import PositionSizer


def _make_settings(tmp_path: Path, **overrides) -> Settings:
    defaults = {
        "binance_api_key": "test_key_1234",
        "binance_api_secret": "test_secret_5678",
        "allow_trading": False,
        "max_single_order_usdt": 500.0,
        "max_futures_leverage": 10,
        "custom_data_dir": tmp_path / "data",
        "alert_funding_rate_abs": 0.0005,
    }
    defaults.update(overrides)
    return Settings(_env_file=None, **defaults)


def _long_klines(count: int = 230, base: float = 1000.0) -> list[list]:
    rows = []
    for i in range(count):
        wave = 40.0 * math.sin(i / 6.0)
        trend = i * 1.5
        o = base + trend + wave
        c = o + 6.0 * math.cos(i / 4.0)
        h = max(o, c) + 12.0
        l = min(o, c) - 10.0
        v = 500.0 + (i % 10) * 30.0
        rows.append([1700000000000 + i * 86400000, str(o), str(h), str(l), str(c), str(v)])
    return rows


def test_rich_indicators_historical_levels_and_microstructure() -> None:
    daily = _long_klines(230, base=1000.0)
    h4 = _long_klines(120, base=1300.0)
    tf = summarize_klines("1d", daily)
    assert tf is not None
    assert tf.ema20 is not None
    assert tf.ema50 is not None
    assert tf.ema200 is not None
    assert tf.macd is not None and tf.macd_signal is not None and tf.macd_hist is not None
    assert tf.adx14 is not None and 0.0 <= tf.adx14 <= 100.0
    assert tf.bb_width_pct is not None and tf.bb_width_pct > 0.0
    assert tf.bb_pos_pct is not None
    assert tf.vwap_20 is not None
    assert tf.volume_ratio is not None and tf.volume_ratio > 0.0

    current_px = float(daily[-1][4])
    funding_hist = [{"fundingRate": "0.0001"} for _ in range(20)] + [{"fundingRate": "0.0006"}]
    hist = summarize_historical_levels(daily, h4, current_px, funding_hist=funding_hist)
    assert hist is not None
    assert hist.high_7d is not None and hist.low_7d is not None
    assert hist.high_30d is not None and hist.low_30d is not None
    assert hist.high_90d is not None and hist.low_90d is not None
    assert hist.pos_30d_pct is not None and 0.0 <= hist.pos_30d_pct <= 100.0
    assert hist.pos_90d_pct is not None and 0.0 <= hist.pos_90d_pct <= 100.0
    assert hist.avg_funding_7d is not None
    assert "高于7日均值" in hist.funding_z_note

    depth = {
        "bids": [["1460.0", "10.0"], ["1459.0", "50.0"]],
        "asks": [["1460.5", "8.0"], ["1462.0", "20.0"]],
    }
    oi_hist = [{"sumOpenInterest": str(1000 + i * 10)} for i in range(25)]
    top_ratio = [{"longShortRatio": "1.65"}]
    taker_ratio = [{"buySellRatio": "1.22"}]
    ms = summarize_microstructure(depth, oi_hist, top_ratio, taker_ratio)
    assert ms.oi_change_1h_pct is not None and ms.oi_change_1h_pct > 0
    assert ms.oi_change_4h_pct is not None and ms.oi_change_4h_pct > ms.oi_change_1h_pct
    assert ms.oi_change_24h_pct is not None and ms.oi_change_24h_pct > ms.oi_change_4h_pct
    assert ms.top_trader_long_short_ratio == pytest.approx(1.65)
    assert ms.taker_buy_sell_ratio == pytest.approx(1.22)
    assert ms.orderbook_bid_ask_ratio is not None and ms.orderbook_bid_ask_ratio > 1.0
    assert ms.spread_bps is not None and ms.spread_bps > 0
    assert ms.nearest_bid_wall_price == pytest.approx(1459.0)
    assert ms.nearest_ask_wall_price == pytest.approx(1462.0)


def test_market_scanner_filtering_and_ranking(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/fapi/v1/ticker/24hr":
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "SOLUSDT",
                        "lastPrice": "60.0",
                        "priceChangePercent": "9.5",
                        "highPrice": "62.0",
                        "lowPrice": "53.0",
                        "quoteVolume": "450000000",
                    },
                    {
                        "symbol": "DOGEUSDT",
                        "lastPrice": "0.15",
                        "priceChangePercent": "-7.2",
                        "highPrice": "0.165",
                        "lowPrice": "0.148",
                        "quoteVolume": "250000000",
                    },
                    {
                        "symbol": "TINYUSDT",
                        "lastPrice": "1.0",
                        "priceChangePercent": "25.0",
                        "highPrice": "1.3",
                        "lowPrice": "0.9",
                        "quoteVolume": "5000000",  # below 30M filter
                    },
                    {
                        "symbol": "BTCUSDT_261225",  # delivery contract excluded
                        "lastPrice": "48000.0",
                        "priceChangePercent": "3.0",
                        "highPrice": "49000.0",
                        "lowPrice": "47000.0",
                        "quoteVolume": "500000000",
                    },
                ],
            )
        if request.url.path == "/fapi/v1/premiumIndex":
            return httpx.Response(
                200,
                json=[
                    {"symbol": "SOLUSDT", "lastFundingRate": "0.0008"},
                    {"symbol": "DOGEUSDT", "lastFundingRate": "-0.0006"},
                ],
            )
        return httpx.Response(404, json={})

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        res = MarketScanner(client, settings).scan(min_quote_volume=30_000_000.0, top_n=5)

    assert res.universe_count == 2
    assert [t.symbol for t in res.gainers] == ["SOLUSDT", "DOGEUSDT"]
    assert [t.symbol for t in res.losers] == ["DOGEUSDT", "SOLUSDT"]
    assert res.extreme_funding[0].symbol == "SOLUSDT"
    assert "强势领涨" in res.top_opportunities[0].tags
    assert "资金费率偏极端" in res.top_opportunities[0].tags


def test_market_scanner_clean_trends_filters_noise(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/fapi/v1/ticker/24hr":
            return httpx.Response(
                200,
                json=[
                    {"symbol": "BTCUSDT", "lastPrice": "50000", "priceChangePercent": "2.0", "highPrice": "50500", "lowPrice": "49000", "quoteVolume": "8000000000"},
                    {"symbol": "UNIUSDT", "lastPrice": "4.50", "priceChangePercent": "7.5", "highPrice": "4.55", "lowPrice": "4.15", "quoteVolume": "130000000"},
                    {"symbol": "LTCUSDT", "lastPrice": "44.0", "priceChangePercent": "5.5", "highPrice": "44.1", "lowPrice": "41.5", "quoteVolume": "70000000"},
                    {"symbol": "NOISYUSDT", "lastPrice": "0.30", "priceChangePercent": "18.0", "highPrice": "0.40", "lowPrice": "0.22", "quoteVolume": "600000000"},  # >22% range
                    {"symbol": "CROWDUSDT", "lastPrice": "1.20", "priceChangePercent": "9.0", "highPrice": "1.25", "lowPrice": "1.10", "quoteVolume": "150000000"},  # extreme funding
                    {"symbol": "THINUSDT", "lastPrice": "2.00", "priceChangePercent": "8.0", "highPrice": "2.05", "lowPrice": "1.85", "quoteVolume": "35000000"},  # <50M vol
                ],
            )
        if request.url.path == "/fapi/v1/premiumIndex":
            return httpx.Response(
                200,
                json=[
                    {"symbol": "BTCUSDT", "lastFundingRate": "0.0001"},
                    {"symbol": "UNIUSDT", "lastFundingRate": "0.0001"},
                    {"symbol": "LTCUSDT", "lastFundingRate": "0.0001"},
                    {"symbol": "NOISYUSDT", "lastFundingRate": "0.0001"},
                    {"symbol": "CROWDUSDT", "lastFundingRate": "-0.0040"},
                    {"symbol": "THINUSDT", "lastFundingRate": "0.0001"},
                ],
            )
        return httpx.Response(404, json={})

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        res = MarketScanner(client, settings).scan(min_quote_volume=30_000_000.0, top_n=5)

    assert res.total_contracts_seen == 6
    assert res.btc_change_24h_pct == 2.0
    assert [t.symbol for t in res.clean_trends] == ["UNIUSDT", "LTCUSDT"]
    assert res.clean_trends[0].rs_vs_btc_pct == 5.5
    assert res.clean_trends[1].range_pos_pct > 90.0


def test_position_sizer_small_account_min_notional_and_fees(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/fapi/v1/exchangeInfo":
            return httpx.Response(
                200,
                json={
                    "symbols": [
                        {
                            "symbol": "BTCUSDT",
                            "filters": [
                                {"filterType": "PRICE_FILTER", "tickSize": "0.1"},
                                {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                                {"filterType": "MIN_NOTIONAL", "notional": "100"},
                            ],
                        },
                        {
                            "symbol": "ETHUSDT",
                            "filters": [
                                {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                                {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                                {"filterType": "MIN_NOTIONAL", "notional": "20"},
                            ],
                        },
                    ]
                },
            )
        if request.url.path == "/fapi/v1/ticker/24hr":
            sym = request.url.params.get("symbol")
            if sym == "BTCUSDT":
                return httpx.Response(200, json={"lastPrice": "48000.0"})
            return httpx.Response(200, json={"lastPrice": "1460.0"})
        return httpx.Response(404, json={})

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        sizer = PositionSizer(client, settings)

        # BTC on 20 USDT equity with 2 USDT risk and 1000 USD stop -> raw qty 0.002 (96U < 100U min_notional)
        btc_rep = sizer.calculate_futures_sizing(
            symbol="BTCUSDT",
            side="BUY",
            stop_price=47000.0,
            entry_price=48000.0,
            take_profit_price=51000.0,
            risk_usdt=2.0,
            equity_usdt=20.0,
        )
        assert btc_rep.min_notional_forced is True
        assert btc_rep.quantity == pytest.approx(0.003)
        assert btc_rep.notional_usdt == pytest.approx(144.0)
        assert btc_rep.effective_risk_usdt == pytest.approx(3.0)
        assert any("最小下单额" in w for w in btc_rep.warnings)

        # ETH on 20 USDT equity with 2 USDT risk, 40 USD stop, 120 USD TP
        eth_rep = sizer.calculate_futures_sizing(
            symbol="ETHUSDT",
            side="BUY",
            stop_price=1420.0,
            entry_price=1460.0,
            take_profit_price=1580.0,
            risk_usdt=2.0,
            equity_usdt=20.0,
        )
        assert eth_rep.min_notional_forced is False
        assert eth_rep.quantity == pytest.approx(0.05)
        assert eth_rep.notional_usdt == pytest.approx(73.0)
        assert eth_rep.effective_risk_usdt == pytest.approx(2.0)
        assert eth_rep.gross_rr == pytest.approx(3.0)
        assert eth_rep.net_rr_maker is not None and eth_rep.net_rr_taker is not None
        assert eth_rep.net_rr_maker > eth_rep.net_rr_taker


def test_brain_store_profile_theses_and_journal(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = BrainStore(settings)

    prof = store.load_profile()
    assert prof.default_risk_pct == pytest.approx(10.0)
    updated = store.update_profile(default_risk_pct=12.0)
    assert updated.default_risk_pct == pytest.approx(12.0)

    th_trig = store.add_thesis(
        symbol="ETHUSDT",
        bias="LONG",
        trigger_condition="突破1480做多",
        trigger_price=1480.0,
        trigger_direction="ABOVE",
        invalidation_price=1430.0,
        target_price=1560.0,
    )
    th_inv = store.add_thesis(
        symbol="SOLUSDT",
        bias="LONG",
        trigger_condition="回踩59做多",
        trigger_price=59.0,
        trigger_direction="ABOVE",
        invalidation_price=56.0,
    )
    events = store.evaluate_theses({"ETHUSDT": 1485.0, "SOLUSDT": 55.5})
    ev_map = {e["thesis_id"]: e["event"] for e in events}
    assert ev_map[th_trig.thesis_id] == "TRIGGERED"
    assert ev_map[th_inv.thesis_id] == "INVALIDATED"
    assert store.list_theses(status="ACTIVE") == []

    j1 = store.add_journal_entry(symbol="ETHUSDT", side="BUY", entry_price=1460.0, thesis="测试1")
    j2 = store.add_journal_entry(symbol="SOLUSDT", side="SELL", entry_price=58.0, thesis="测试2")
    store.close_journal_entry(j1.entry_id, close_price=1440.0, realized_pnl_usdt=-1.2, fee_usdt=0.05, lesson="止损过窄")
    store.close_journal_entry(j2.entry_id, close_price=59.0, realized_pnl_usdt=-0.8, fee_usdt=0.04, lesson="逆势做空")
    stats = store.journal_stats()
    assert stats["closed_count"] == 2
    assert stats["losses"] == 2
    assert stats["consecutive_losses"] == 2
    assert stats["net_pnl_usdt"] == pytest.approx(-2.0)


def test_planner_futures_bracket_and_auto_journal(tmp_path: Path) -> None:
    orders_sent: list[tuple[str, dict[str, str]]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET" and request.url.path == "/fapi/v1/positionSide/dual":
            return httpx.Response(200, json={"dualSidePosition": True})
        if request.method == "GET" and request.url.path == "/fapi/v1/ticker/24hr":
            return httpx.Response(200, json={"lastPrice": "1460.0"})
        if request.method == "POST" and request.url.path in {"/fapi/v1/order", "/fapi/v1/algoOrder"}:
            params_dict = dict(request.url.params)
            orders_sent.append((request.url.path, params_dict))
            if request.url.path == "/fapi/v1/order" and params_dict.get("type") == "LIMIT":
                return httpx.Response(200, json={"orderId": 100, "status": "NEW", "executedQty": "0"})
            return httpx.Response(200, json={"orderId": len(orders_sent) * 100, "status": "FILLED"})
        return httpx.Response(200, json={})

    # 1. Blocked when ALLOW_TRADING=false
    locked_settings = _make_settings(tmp_path, allow_trading=False)
    with BinanceClient(locked_settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, locked_settings)
        limit_plan = planner.create_plan(
            action="futures_bracket",
            market="FUTURES",
            symbol="ETHUSDT",
            params={
                "entry": {"side": "BUY", "type": "LIMIT", "quantity": 0.05, "price": 1460.0},
                "stop_loss": {"stopPrice": 1420.0},
                "take_profit": {"stopPrice": 1540.0},
                "expire_hours": 3.0,
                "thesis": "4h支撑反弹",
                "counter_thesis": "日线仍偏空",
            },
        )
        assert limit_plan.status == "PENDING"
        assert limit_plan.params["entry"]["positionSide"] == "LONG"
        assert limit_plan.params["stop_loss"]["positionSide"] == "LONG"
        assert limit_plan.params["take_profit"]["positionSide"] == "LONG"
        with pytest.raises(TradingDisabledError):
            planner.execute_plan(limit_plan.plan_id, user_approval="授权下单")
        assert orders_sent == []

    # 2a. Unfilled LIMIT bracket returns cleanly with guard_required=True (avoids -4509)
    live_settings = _make_settings(tmp_path, allow_trading=True)
    with BinanceClient(live_settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, live_settings)
        exec_limit = planner.execute_plan(limit_plan.plan_id, user_approval="用户口头确认挂ETH限价单")
        assert exec_limit.status == "EXECUTED"
        assert len(orders_sent) == 1
        assert orders_sent[0][0] == "/fapi/v1/order"
        assert orders_sent[0][1]["type"] == "LIMIT"
        assert exec_limit.exchange_response["guard_required"] is True
        assert exec_limit.exchange_response["guard_params"]["expire_hours"] == 3.0
        assert BrainStore(live_settings).list_journal(limit=5) == []

        # 2b. MARKET bracket immediately sends entry + Algo SL + Algo TP and records journal
        orders_sent.clear()
        mkt_plan = planner.create_plan(
            action="futures_bracket",
            market="FUTURES",
            symbol="ETHUSDT",
            params={
                "entry": {"side": "BUY", "type": "MARKET", "quantity": 0.05},
                "stop_loss": {"stopPrice": 1420.0},
                "take_profit": {"stopPrice": 1540.0},
                "thesis": "市价突破追多",
                "counter_thesis": "假突破风险",
            },
        )
        executed = planner.execute_plan(mkt_plan.plan_id, user_approval="用户口头确认执行ETH市价组合单")
        assert executed.status == "EXECUTED"
        assert len(orders_sent) == 3
        assert orders_sent[0][0] == "/fapi/v1/order"
        assert orders_sent[0][1]["type"] == "MARKET"
        assert orders_sent[0][1]["positionSide"] == "LONG"
        assert orders_sent[1][0] == "/fapi/v1/algoOrder"
        assert orders_sent[1][1]["algoType"] == "CONDITIONAL"
        assert orders_sent[1][1]["type"] == "STOP_MARKET"
        assert orders_sent[1][1]["triggerPrice"] == "1420.0"
        assert orders_sent[1][1]["closePosition"] == "true"
        assert orders_sent[2][0] == "/fapi/v1/algoOrder"
        assert orders_sent[2][1]["algoType"] == "CONDITIONAL"
        assert orders_sent[2][1]["type"] == "TAKE_PROFIT_MARKET"
        assert orders_sent[2][1]["triggerPrice"] == "1540.0"
        assert orders_sent[2][1]["closePosition"] == "true"

    journal = BrainStore(live_settings).list_journal(limit=5)
    assert len(journal) == 1
    assert journal[0].status == "OPEN"
    assert journal[0].symbol == "ETHUSDT"
    assert journal[0].plan_id == mkt_plan.plan_id
    assert journal[0].thesis == "市价突破追多"


def test_position_sizer_default_leverage_50x(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/fapi/v1/exchangeInfo":
            return httpx.Response(
                200,
                json={
                    "symbols": [
                        {
                            "symbol": "BNBUSDT",
                            "filters": [
                                {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                                {"filterType": "LOT_SIZE", "stepSize": "0.01", "minQty": "0.01"},
                                {"filterType": "MIN_NOTIONAL", "notional": "5"},
                            ],
                        }
                    ]
                },
            )
        if request.url.path == "/fapi/v1/ticker/24hr":
            return httpx.Response(200, json={"lastPrice": "447.5"})
        return httpx.Response(404, json={})

    settings = _make_settings(
        tmp_path,
        max_futures_leverage=50,
        default_futures_leverage=50,
    )
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        rep = PositionSizer(client, settings).calculate_futures_sizing(
            symbol="BNBUSDT",
            side="SELL",
            stop_price=453.87,
            entry_price=448.63,
            take_profit_price=437.43,
            risk_usdt=2.2,
            equity_usdt=22.0,
        )
        assert rep.recommended_leverage == 50
        assert rep.quantity == pytest.approx(0.41)
        assert rep.required_margin_usdt == pytest.approx(183.9383 / 50.0, abs=0.02)
        assert rep.required_margin_usdt < 4.0
