"""Zero-API-key local demo runtime for Binance Agent Desk (`desk cockpit --demo`).

Runs the 100% genuine FastAPI cockpit, real `static/index.html`, and real K-line chart
engine backed by a deterministic offline mock Binance transport with realistic demo
positions, exchange-side hard stop-losses, and AI chart annotations.
Zero real network calls, zero API keys required, zero personal data.
"""

from __future__ import annotations

import math
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx

from .annotations import AnnotationStore, parse_forecast_path, parse_key_levels
from .client import BinanceClient
from .config import Settings

_DEMO_PRICES: dict[str, float] = {
    "BTCUSDT": 65420.0,
    "ETHUSDT": 2441.9,
    "SOLUSDT": 141.8,
    "BNBUSDT": 592.4,
}


def _generate_demo_klines(symbol: str, interval: str = "15m", limit: int = 200) -> list[list[Any]]:
    """Generate realistic trending-with-pullback OHLCV bars anchored to the demo mark price."""
    target = _DEMO_PRICES.get(symbol, 100.0)
    step_ms_map = {
        "1m": 60_000,
        "5m": 300_000,
        "15m": 900_000,
        "30m": 1_800_000,
        "1h": 3_600_000,
        "4h": 14_400_000,
        "1d": 86_400_000,
    }
    step_ms = step_ms_map.get(interval, 900_000)
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    now_ms = (now_ms // step_ms) * step_ms
    start_ms = now_ms - (limit - 1) * step_ms

    # Deterministic smooth wave that dips near entry (~64,150 for BTC) then rebounds to target
    seed_offset = sum(ord(ch) for ch in symbol) % 17
    prices: list[float] = []
    for i in range(limit):
        t = i / max(limit - 1, 1)
        # Base uptrend + clean pullback dip around t=0.68..0.76 + breakout rally to end
        trend = -0.032 + 0.032 * t
        wave = 0.0085 * math.sin(i * 0.14 + seed_offset) + 0.0045 * math.cos(i * 0.31)
        pullback = -0.022 * math.exp(-((t - 0.72) / 0.075) ** 2)
        prices.append(target * (1.0 + trend + wave + pullback))

    # Rescale last close cleanly to exact demo mark price
    scale = target / prices[-1]
    prices = [p * scale for p in prices]

    rows: list[list[Any]] = []
    for i, c in enumerate(prices):
        o = prices[i - 1] if i > 0 else c * 0.999
        rng = abs(c - o) + target * (0.0018 + 0.0012 * abs(math.sin(i * 0.47 + seed_offset)))
        h = max(o, c) + rng * 0.55
        l = min(o, c) - rng * 0.48
        vol = 180.0 + 140.0 * abs(math.sin(i * 0.23)) + (260.0 if 0.68 <= i / limit <= 0.78 else 0.0)
        qvol = vol * c
        ot = start_ms + i * step_ms
        rows.append(
            [
                ot,
                f"{o:.2f}",
                f"{h:.2f}",
                f"{l:.2f}",
                f"{c:.2f}",
                f"{vol:.3f}",
                ot + step_ms - 1,
                f"{qvol:.2f}",
                420,
                f"{vol * 0.54:.3f}",
                f"{qvol * 0.54:.2f}",
                "0",
            ]
        )
    return rows


def build_demo_transport() -> httpx.MockTransport:
    """Return an offline MockTransport serving realistic demo Binance USDT-M responses."""
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        params = request.url.params
        sym = str(params.get("symbol") or "BTCUSDT").upper()

        if path in {"/fapi/v1/ping", "/api/v3/ping"}:
            return httpx.Response(200, json={})
        if path in {"/fapi/v1/time", "/api/v3/time"}:
            return httpx.Response(200, json={"serverTime": now_ms})
        if path == "/api/v3/ticker/price":
            return httpx.Response(
                200,
                json=[{"symbol": s, "price": f"{p:.2f}"} for s, p in _DEMO_PRICES.items()],
            )
        if path == "/sapi/v1/account/apiRestrictions":
            return httpx.Response(200, json={"enableReading": True, "enableFutures": True, "enableWithdrawals": False})
        if path == "/api/v3/account":
            return httpx.Response(200, json={"balances": [{"asset": "USDT", "free": "0.0", "locked": "0.0"}]})
        if path in {"/api/v3/openOrders", "/sapi/v1/asset/get-funding-asset"}:
            return httpx.Response(200, json=[])
        if path in {"/sapi/v1/simple-earn/flexible/position", "/sapi/v1/simple-earn/locked/position"}:
            return httpx.Response(200, json={"rows": []})
        if path == "/fapi/v2/account":
            return httpx.Response(
                200,
                json={
                    "totalMarginBalance": "10482.60",
                    "totalWalletBalance": "10217.80",
                    "availableBalance": "8920.40",
                    "totalUnrealizedProfit": "264.80",
                    "totalMaintMargin": "52.40",
                    "multiAssetsMargin": False,
                },
            )
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "BTCUSDT",
                        "positionSide": "LONG",
                        "positionAmt": "0.150",
                        "entryPrice": "64150.0",
                        "markPrice": "65420.0",
                        "unRealizedProfit": "190.50",
                        "liquidationPrice": "51820.0",
                        "leverage": "10",
                        "marginType": "cross",
                        "notional": "9813.0",
                    },
                    {
                        "symbol": "ETHUSDT",
                        "positionSide": "LONG",
                        "positionAmt": "1.200",
                        "entryPrice": "2380.0",
                        "markPrice": "2441.9",
                        "unRealizedProfit": "74.30",
                        "liquidationPrice": "1610.0",
                        "leverage": "10",
                        "marginType": "cross",
                        "notional": "2930.28",
                    },
                ],
            )
        if path == "/fapi/v1/openOrders":
            orders = [
                {
                    "orderId": 9001001,
                    "symbol": "SOLUSDT",
                    "status": "NEW",
                    "clientOrderId": "AI_A_demo001_en",
                    "price": "136.50",
                    "origQty": "5.0",
                    "executedQty": "0.0",
                    "type": "LIMIT",
                    "side": "BUY",
                    "positionSide": "LONG",
                    "timeInForce": "GTX",
                    "stopPrice": "0.0",
                    "closePosition": False,
                    "reduceOnly": False,
                    "updateTime": now_ms - 1800_000,
                },
            ]
            if "symbol" in params:
                orders = [o for o in orders if o["symbol"] == sym]
            return httpx.Response(200, json=orders)
        if path == "/fapi/v1/openAlgoOrders":
            algos = [
                {
                    "algoId": 990001,
                    "clientAlgoId": "AI_A_demo_btc_sl",
                    "symbol": "BTCUSDT",
                    "side": "SELL",
                    "positionSide": "LONG",
                    "orderType": "STOP_MARKET",
                    "triggerPrice": "63450.0",
                    "quantity": "0.0",
                    "closePosition": True,
                    "reduceOnly": True,
                    "algoStatus": "NEW",
                    "workingType": "MARK_PRICE",
                    "createTime": now_ms - 3600_000,
                },
                {
                    "algoId": 990002,
                    "clientAlgoId": "AI_A_demo_btc_tp1",
                    "symbol": "BTCUSDT",
                    "side": "SELL",
                    "positionSide": "LONG",
                    "orderType": "TAKE_PROFIT_MARKET",
                    "triggerPrice": "65850.0",
                    "quantity": "0.075",
                    "closePosition": False,
                    "reduceOnly": True,
                    "algoStatus": "NEW",
                    "workingType": "MARK_PRICE",
                    "createTime": now_ms - 3600_000,
                },
                {
                    "algoId": 990003,
                    "clientAlgoId": "AI_A_demo_btc_tp2",
                    "symbol": "BTCUSDT",
                    "side": "SELL",
                    "positionSide": "LONG",
                    "orderType": "TAKE_PROFIT_MARKET",
                    "triggerPrice": "66450.0",
                    "quantity": "0.0",
                    "closePosition": True,
                    "reduceOnly": True,
                    "algoStatus": "NEW",
                    "workingType": "MARK_PRICE",
                    "createTime": now_ms - 3600_000,
                },
                {
                    "algoId": 990004,
                    "clientAlgoId": "AI_A_demo_eth_sl",
                    "symbol": "ETHUSDT",
                    "side": "SELL",
                    "positionSide": "LONG",
                    "orderType": "STOP_MARKET",
                    "triggerPrice": "2390.0",
                    "quantity": "0.0",
                    "closePosition": True,
                    "reduceOnly": True,
                    "algoStatus": "NEW",
                    "workingType": "MARK_PRICE",
                    "createTime": now_ms - 7200_000,
                },
                {
                    "algoId": 990005,
                    "clientAlgoId": "AI_A_demo_eth_tp",
                    "symbol": "ETHUSDT",
                    "side": "SELL",
                    "positionSide": "LONG",
                    "orderType": "TAKE_PROFIT_MARKET",
                    "triggerPrice": "2620.0",
                    "quantity": "0.0",
                    "closePosition": True,
                    "reduceOnly": True,
                    "algoStatus": "NEW",
                    "workingType": "MARK_PRICE",
                    "createTime": now_ms - 7200_000,
                },
            ]
            if "symbol" in params:
                algos = [a for a in algos if a["symbol"] == sym]
            return httpx.Response(200, json=algos)
        if path == "/fapi/v1/income":
            return httpx.Response(
                200,
                json=[
                    {"symbol": "BTCUSDT", "incomeType": "REALIZED_PNL", "income": "186.40", "asset": "USDT", "time": now_ms - 14400_000},
                    {"symbol": "ETHUSDT", "incomeType": "REALIZED_PNL", "income": "142.20", "asset": "USDT", "time": now_ms - 28800_000},
                    {"symbol": "BTCUSDT", "incomeType": "COMMISSION", "income": "-6.80", "asset": "USDT", "time": now_ms - 14400_000},
                    {"symbol": "ETHUSDT", "incomeType": "FUNDING_FEE", "income": "-3.40", "asset": "USDT", "time": now_ms - 21600_000},
                ],
            )
        if path == "/fapi/v1/premiumIndex":
            rows = [
                {"symbol": "BTCUSDT", "markPrice": "65420.0", "indexPrice": "65412.0", "lastFundingRate": "0.00008"},
                {"symbol": "ETHUSDT", "markPrice": "2441.9", "indexPrice": "2441.2", "lastFundingRate": "0.00006"},
                {"symbol": "SOLUSDT", "markPrice": "141.8", "indexPrice": "141.7", "lastFundingRate": "0.00005"},
                {"symbol": "BNBUSDT", "markPrice": "592.4", "indexPrice": "592.2", "lastFundingRate": "0.00004"},
            ]
            if "symbol" in params:
                match = [r for r in rows if r["symbol"] == sym]
                return httpx.Response(200, json=match[0] if match else rows[0])
            return httpx.Response(200, json=rows)
        if path == "/fapi/v1/ticker/24hr":
            rows = [
                {"symbol": "BTCUSDT", "lastPrice": "65420.0", "priceChangePercent": "2.48", "highPrice": "65890.0", "lowPrice": "63520.0", "quoteVolume": "14200000000"},
                {"symbol": "ETHUSDT", "lastPrice": "2441.9", "priceChangePercent": "3.12", "highPrice": "2475.0", "lowPrice": "2340.0", "quoteVolume": "8100000000"},
                {"symbol": "SOLUSDT", "lastPrice": "141.8", "priceChangePercent": "4.05", "highPrice": "144.2", "lowPrice": "134.9", "quoteVolume": "1950000000"},
                {"symbol": "BNBUSDT", "lastPrice": "592.4", "priceChangePercent": "1.35", "highPrice": "598.0", "lowPrice": "581.0", "quoteVolume": "640000000"},
            ]
            if "symbol" in params:
                match = [r for r in rows if r["symbol"] == sym]
                return httpx.Response(200, json=match[0] if match else rows[0])
            return httpx.Response(200, json=rows)
        if path == "/fapi/v1/klines":
            iv = str(params.get("interval") or "15m")
            lim = int(params.get("limit") or 200)
            return httpx.Response(200, json=_generate_demo_klines(sym, iv, lim))
        if path == "/fapi/v1/depth":
            px = _DEMO_PRICES.get(sym, 100.0)
            tick = 0.5 if px > 10000 else (0.1 if px > 100 else 0.01)
            bids = [[f"{px - tick * (i + 1):.2f}", f"{2.5 + i * 0.8:.3f}"] for i in range(15)]
            asks = [[f"{px + tick * (i + 1):.2f}", f"{2.1 + i * 0.7:.3f}"] for i in range(15)]
            return httpx.Response(200, json={"bids": bids, "asks": asks})
        if path == "/fapi/v1/openInterest":
            return httpx.Response(200, json={"openInterest": "84500"})
        if path in {"/futures/data/globalLongShortAccountRatio", "/futures/data/topLongShortPositionRatio"}:
            return httpx.Response(200, json=[{"longShortRatio": "1.42"}])
        if path == "/futures/data/takerlongshortRatio":
            return httpx.Response(200, json=[{"buySellRatio": "1.18"}])
        if path == "/futures/data/openInterestHist":
            return httpx.Response(200, json=[{"sumOpenInterest": "82000"}, {"sumOpenInterest": "84500"}])
        if path == "/fapi/v1/fundingRate":
            return httpx.Response(200, json=[{"fundingRate": "0.00008"}])
        if path == "/fapi/v1/exchangeInfo":
            return httpx.Response(
                200,
                json={
                    "symbols": [
                        {
                            "symbol": s,
                            "filters": [
                                {"filterType": "PRICE_FILTER", "tickSize": "0.1" if p > 1000 else "0.01"},
                                {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                                {"filterType": "MIN_NOTIONAL", "notional": "10"},
                            ],
                        }
                        for s, p in _DEMO_PRICES.items()
                    ]
                },
            )
        return httpx.Response(200, json={})

    return httpx.MockTransport(handler)


def create_demo_cockpit_app(*, data_dir: Path | None = None, port: int = 8890):
    """Build a ready-to-serve FastAPI cockpit preloaded with realistic offline demo state."""
    from .cockpit import create_app

    demo_dir = Path(data_dir) if data_dir is not None else Path(tempfile.mkdtemp(prefix="agent_desk_demo_"))
    demo_dir.mkdir(parents=True, exist_ok=True)

    cfg = Settings(
        _env_file=None,
        binance_api_key="demo_readonly_key",
        binance_api_secret="demo_readonly_secret",
        binance_testnet=True,
        allow_trading=False,
        max_single_order_usdt=1000.0,
        max_futures_leverage=10,
        custom_data_dir=demo_dir,
    )

    ann_store = AnnotationStore(cfg)
    now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
    ann_store.upsert_annotation(
        symbol="BTCUSDT",
        bias="LONG",
        title="AI 自动托管多单 · 4H 支撑回踩接多（云端硬损已锁定）",
        summary="4H 上行结构完整，回踩 64,150 支撑位纯 Maker 成交；交易所已挂硬损 63,450，触 65,850 自动锁盈半仓并移保本，终极目标 66,450（3.3R）。",
        counter_risk="若放量跌破 63,450 结构低点，交易所硬损自动离场，单笔严格封顶在 1.1% 净值以内。",
        interval="15m",
        entry_price=64150.0,
        stop_loss=63450.0,
        take_profit=66450.0,
        partial_tp_price=65850.0,
        breakeven_trigger_price=65850.0,
        breakeven_sl_price=64220.0,
        quantity=0.15,
        valid_hours=24.0,
        anchor_timestamp_ms=now_ms - 4 * 900_000,
        trade_style="AI 全自动托管波段",
        analysis_timeframes="4H 定势 · 15m 精准执行",
        expected_hold_text="6 ~ 24 小时",
        expected_hold_max_hours=24.0,
        forecast_path=parse_forecast_path("0:65420:现价,6:65850:TP1半仓+保本,14:66450:TP2目标"),
        key_levels=parse_key_levels("SUPPORT:64150:4H结构支撑/入场位,RESISTANCE:65850:TP1前高阻力"),
    )

    transport = build_demo_transport()

    def demo_client_factory(settings: Settings) -> BinanceClient:
        return BinanceClient(settings, transport=transport)

    return create_app(settings=cfg, client_factory=demo_client_factory, port=port)
