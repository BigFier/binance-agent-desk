from __future__ import annotations

import json
import os
import threading
import time
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import Settings
from .models import (
    AccountSnapshot,
    AlertItem,
    FuturesPosition,
    HistoricalLevels,
    MicrostructureSummary,
    OpenOrder,
    TimeframeSummary,
)

STOP_LOSS_ORDER_TYPES = frozenset({"STOP", "STOP_MARKET"})
TAKE_PROFIT_ORDER_TYPES = frozenset({"TAKE_PROFIT", "TAKE_PROFIT_MARKET"})


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def compute_ema_series(values: list[float], period: int) -> list[float]:
    if len(values) < period or period <= 0:
        return []
    ema = sum(values[:period]) / period
    series = [ema]
    multiplier = 2.0 / (period + 1)
    for price in values[period:]:
        ema = (price - ema) * multiplier + ema
        series.append(ema)
    return series


def compute_ema(values: list[float], period: int) -> float | None:
    series = compute_ema_series(values, period)
    return series[-1] if series else None


def compute_macd(
    closes: list[float], fast: int = 12, slow: int = 26, signal: int = 9
) -> tuple[float | None, float | None, float | None]:
    if len(closes) < slow + signal - 1:
        return None, None, None
    fast_series = compute_ema_series(closes, fast)
    slow_series = compute_ema_series(closes, slow)
    if not fast_series or not slow_series:
        return None, None, None
    offset = slow - fast
    macd_line = [
        fast_series[idx + offset] - slow_series[idx]
        for idx in range(len(slow_series))
    ]
    signal_series = compute_ema_series(macd_line, signal)
    if not signal_series:
        return None, None, None
    macd_val = macd_line[-1]
    sig_val = signal_series[-1]
    return macd_val, sig_val, macd_val - sig_val


def compute_adx(
    highs: list[float], lows: list[float], closes: list[float], period: int = 14
) -> float | None:
    n = len(closes)
    if n < 2 * period + 1 or len(highs) != n or len(lows) != n or period <= 0:
        return None
    trs: list[float] = []
    plus_dms: list[float] = []
    minus_dms: list[float] = []
    for i in range(1, n):
        up_move = highs[i] - highs[i - 1]
        down_move = lows[i - 1] - lows[i]
        plus_dm = up_move if (up_move > down_move and up_move > 0) else 0.0
        minus_dm = down_move if (down_move > up_move and down_move > 0) else 0.0
        tr = max(
            highs[i] - lows[i],
            abs(highs[i] - closes[i - 1]),
            abs(lows[i] - closes[i - 1]),
        )
        trs.append(tr)
        plus_dms.append(plus_dm)
        minus_dms.append(minus_dm)

    if len(trs) < 2 * period:
        return None

    sm_tr = sum(trs[:period])
    sm_plus = sum(plus_dms[:period])
    sm_minus = sum(minus_dms[:period])
    dx_values: list[float] = []

    def _dx(tr_s: float, p_s: float, m_s: float) -> float:
        if tr_s <= 0:
            return 0.0
        p_di = 100.0 * (p_s / tr_s)
        m_di = 100.0 * (m_s / tr_s)
        denom = p_di + m_di
        return 100.0 * abs(p_di - m_di) / denom if denom > 0 else 0.0

    dx_values.append(_dx(sm_tr, sm_plus, sm_minus))
    for i in range(period, len(trs)):
        sm_tr = sm_tr - (sm_tr / period) + trs[i]
        sm_plus = sm_plus - (sm_plus / period) + plus_dms[i]
        sm_minus = sm_minus - (sm_minus / period) + minus_dms[i]
        dx_values.append(_dx(sm_tr, sm_plus, sm_minus))

    if len(dx_values) < period:
        return None
    adx = sum(dx_values[:period]) / period
    for dx in dx_values[period:]:
        adx = (adx * (period - 1) + dx) / period
    return adx


def compute_bollinger(
    closes: list[float], period: int = 20, num_std: float = 2.0
) -> tuple[float | None, float | None]:
    if len(closes) < period or period <= 0:
        return None, None
    window = closes[-period:]
    sma = sum(window) / period
    if sma <= 0:
        return None, None
    variance = sum((x - sma) ** 2 for x in window) / period
    std = variance ** 0.5
    upper = sma + num_std * std
    lower = sma - num_std * std
    bb_width_pct = (upper - lower) / sma * 100.0
    bb_pos_pct = ((closes[-1] - lower) / (upper - lower) * 100.0) if upper > lower else 50.0
    return bb_width_pct, bb_pos_pct


def detect_swing_levels(
    highs: list[float],
    lows: list[float],
    current_price: float,
    left: int = 3,
    right: int = 3,
    max_levels: int = 2,
) -> tuple[list[float], list[float]]:
    n = min(len(highs), len(lows))
    if n < left + right + 1 or current_price <= 0:
        return [], []
    swing_highs: list[float] = []
    swing_lows: list[float] = []
    for i in range(left, n - right):
        hi_win = highs[i - left : i + right + 1]
        lo_win = lows[i - left : i + right + 1]
        if highs[i] == max(hi_win):
            swing_highs.append(highs[i])
        if lows[i] == min(lo_win):
            swing_lows.append(lows[i])

    def _dedup(levels: list[float]) -> list[float]:
        kept: list[float] = []
        for lvl in levels:
            if not any(abs(lvl - k) / max(k, 1e-12) < 0.003 for k in kept):
                kept.append(lvl)
        return kept

    supports = _dedup(sorted((x for x in swing_lows if x < current_price), reverse=True))[:max_levels]
    resistances = _dedup(sorted(x for x in swing_highs if x > current_price))[:max_levels]
    return supports, resistances


def compute_rsi(closes: list[float], period: int = 14) -> float | None:
    if len(closes) <= period or period <= 0:
        return None
    gains: list[float] = []
    losses: list[float] = []
    for idx in range(1, len(closes)):
        delta = closes[idx] - closes[idx - 1]
        gains.append(max(delta, 0.0))
        losses.append(max(-delta, 0.0))

    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    for idx in range(period, len(gains)):
        avg_gain = (avg_gain * (period - 1) + gains[idx]) / period
        avg_loss = (avg_loss * (period - 1) + losses[idx]) / period

    if avg_loss == 0.0:
        return 100.0 if avg_gain > 0 else 50.0
    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))


def compute_atr(
    highs: list[float], lows: list[float], closes: list[float], period: int = 14
) -> float | None:
    if len(closes) <= period or len(highs) != len(closes) or len(lows) != len(closes):
        return None
    true_ranges: list[float] = []
    for idx in range(1, len(closes)):
        tr = max(
            highs[idx] - lows[idx],
            abs(highs[idx] - closes[idx - 1]),
            abs(lows[idx] - closes[idx - 1]),
        )
        true_ranges.append(tr)
    if len(true_ranges) < period:
        return None
    atr = sum(true_ranges[:period]) / period
    for tr in true_ranges[period:]:
        atr = (atr * (period - 1) + tr) / period
    return atr


def summarize_klines(interval: str, klines: list[list[Any]]) -> TimeframeSummary | None:
    if not klines:
        return None
    opens = [float(k[1]) for k in klines]
    highs = [float(k[2]) for k in klines]
    lows = [float(k[3]) for k in klines]
    closes = [float(k[4]) for k in klines]
    volumes = [float(k[5]) if len(k) > 5 else 0.0 for k in klines]

    latest_close = closes[-1]
    latest_open = opens[-1]
    change_pct = ((latest_close - latest_open) / latest_open * 100.0) if latest_open > 0 else 0.0
    ema20 = compute_ema(closes, 20)
    ema50 = compute_ema(closes, 50)
    ema200 = compute_ema(closes, 200)
    macd_val, macd_sig, macd_hist = compute_macd(closes)
    rsi14 = compute_rsi(closes, 14)
    adx14 = compute_adx(highs, lows, closes, 14)
    atr14 = compute_atr(highs, lows, closes, 14)
    atr_pct = (atr14 / latest_close * 100.0) if (atr14 is not None and latest_close > 0) else None
    bb_width_pct, bb_pos_pct = compute_bollinger(closes, 20, 2.0)

    vwap_20: float | None = None
    if len(closes) >= 20:
        tp_vol = 0.0
        vol_sum = 0.0
        for h, l, c, v in zip(highs[-20:], lows[-20:], closes[-20:], volumes[-20:]):
            tp = (h + l + c) / 3.0
            tp_vol += tp * v
            vol_sum += v
        if vol_sum > 0:
            vwap_20 = tp_vol / vol_sum

    volume_ratio: float | None = None
    if len(volumes) >= 21:
        avg_prev_vol = sum(volumes[-21:-1]) / 20.0
        if avg_prev_vol > 0:
            volume_ratio = volumes[-1] / avg_prev_vol

    window_highs = highs[-20:] if len(highs) >= 20 else highs
    window_lows = lows[-20:] if len(lows) >= 20 else lows
    high_20 = max(window_highs) if window_highs else None
    low_20 = min(window_lows) if window_lows else None

    trend = "NEUTRAL"
    if ema20 is not None and ema50 is not None:
        if latest_close > ema20 > ema50:
            trend = "BULLISH"
        elif latest_close < ema20 < ema50:
            trend = "BEARISH"
    elif ema20 is not None:
        if latest_close > ema20:
            trend = "BULLISH"
        elif latest_close < ema20:
            trend = "BEARISH"

    return TimeframeSummary(
        interval=interval,
        close=latest_close,
        change_pct=round(change_pct, 3),
        ema20=round(ema20, 6) if ema20 is not None else None,
        ema50=round(ema50, 6) if ema50 is not None else None,
        ema200=round(ema200, 6) if ema200 is not None else None,
        macd=round(macd_val, 6) if macd_val is not None else None,
        macd_signal=round(macd_sig, 6) if macd_sig is not None else None,
        macd_hist=round(macd_hist, 6) if macd_hist is not None else None,
        rsi14=round(rsi14, 2) if rsi14 is not None else None,
        adx14=round(adx14, 2) if adx14 is not None else None,
        atr14=round(atr14, 6) if atr14 is not None else None,
        atr_pct=round(atr_pct, 3) if atr_pct is not None else None,
        bb_width_pct=round(bb_width_pct, 2) if bb_width_pct is not None else None,
        bb_pos_pct=round(bb_pos_pct, 1) if bb_pos_pct is not None else None,
        vwap_20=round(vwap_20, 6) if vwap_20 is not None else None,
        volume_ratio=round(volume_ratio, 2) if volume_ratio is not None else None,
        high_20=high_20,
        low_20=low_20,
        trend=trend,
    )


def summarize_historical_levels(
    daily_klines: list[list[Any]] | None,
    h4_klines: list[list[Any]] | None,
    current_price: float,
    funding_hist: list[dict[str, Any]] | None = None,
) -> HistoricalLevels | None:
    if not daily_klines and not h4_klines and not funding_hist:
        return None

    levels = HistoricalLevels()
    supports_pool: list[float] = []
    resistances_pool: list[float] = []

    if daily_klines:
        d_highs = [float(k[2]) for k in daily_klines]
        d_lows = [float(k[3]) for k in daily_klines]
        if current_price <= 0:
            current_price = float(daily_klines[-1][4])
        if len(d_highs) >= 7:
            levels.high_7d = max(d_highs[-7:])
            levels.low_7d = min(d_lows[-7:])
        if len(d_highs) >= 30:
            levels.high_30d = max(d_highs[-30:])
            levels.low_30d = min(d_lows[-30:])
            if levels.high_30d > levels.low_30d:
                levels.pos_30d_pct = round(
                    (current_price - levels.low_30d) / (levels.high_30d - levels.low_30d) * 100.0,
                    1,
                )
        if len(d_highs) >= 90:
            levels.high_90d = max(d_highs[-90:])
            levels.low_90d = min(d_lows[-90:])
            if levels.high_90d > levels.low_90d:
                levels.pos_90d_pct = round(
                    (current_price - levels.low_90d) / (levels.high_90d - levels.low_90d) * 100.0,
                    1,
                )
        d_sup, d_res = detect_swing_levels(d_highs, d_lows, current_price, left=3, right=3, max_levels=3)
        supports_pool.extend(d_sup)
        resistances_pool.extend(d_res)

    if h4_klines:
        h4_highs = [float(k[2]) for k in h4_klines]
        h4_lows = [float(k[3]) for k in h4_klines]
        if current_price <= 0:
            current_price = float(h4_klines[-1][4])
        h4_sup, h4_res = detect_swing_levels(h4_highs, h4_lows, current_price, left=3, right=3, max_levels=3)
        supports_pool.extend(h4_sup)
        resistances_pool.extend(h4_res)

    def _dedup_sorted(items: list[float], reverse: bool) -> list[float]:
        kept: list[float] = []
        for x in sorted(items, reverse=reverse):
            if not any(abs(x - k) / max(k, 1e-12) < 0.004 for k in kept):
                kept.append(x)
        return kept[:2]

    levels.nearest_supports = _dedup_sorted(supports_pool, reverse=True)
    levels.nearest_resistances = _dedup_sorted(resistances_pool, reverse=False)

    if funding_hist:
        rates = [float(item.get("fundingRate", 0.0)) for item in funding_hist[-21:]]
        if rates:
            avg_fr = sum(rates) / len(rates)
            levels.avg_funding_7d = avg_fr
            latest_fr = rates[-1]
            if latest_fr > avg_fr + 0.0002:
                levels.funding_z_note = "最新费率显著高于7日均值（多头偏拥挤）"
            elif latest_fr < avg_fr - 0.0002:
                levels.funding_z_note = "最新费率显著低于7日均值（空头偏拥挤）"
            else:
                levels.funding_z_note = "费率接近7日均值"

    return levels


def summarize_microstructure(
    depth: dict[str, Any] | None,
    oi_hist: list[dict[str, Any]] | None,
    top_ratio: list[dict[str, Any]] | None,
    taker_ratio: list[dict[str, Any]] | None,
) -> MicrostructureSummary:
    ms = MicrostructureSummary()

    if oi_hist and len(oi_hist) >= 2:
        vals = [float(x.get("sumOpenInterest", 0.0) or 0.0) for x in oi_hist]
        latest = vals[-1]
        if vals[-2] > 0:
            ms.oi_change_1h_pct = round((latest - vals[-2]) / vals[-2] * 100.0, 2)
        if len(vals) >= 5 and vals[-5] > 0:
            ms.oi_change_4h_pct = round((latest - vals[-5]) / vals[-5] * 100.0, 2)
        if len(vals) >= 24 and vals[0] > 0:
            ms.oi_change_24h_pct = round((latest - vals[0]) / vals[0] * 100.0, 2)

    if top_ratio:
        ms.top_trader_long_short_ratio = round(
            float(top_ratio[-1].get("longShortRatio", 0.0) or 0.0), 3
        )

    if taker_ratio:
        ms.taker_buy_sell_ratio = round(
            float(taker_ratio[-1].get("buySellRatio", 0.0) or 0.0), 3
        )

    if depth:
        bids = depth.get("bids") or []
        asks = depth.get("asks") or []
        bid_walls: list[tuple[float, float]] = []
        ask_walls: list[tuple[float, float]] = []
        bid_sum = 0.0
        ask_sum = 0.0
        for px_s, qty_s in bids:
            px, qty = float(px_s), float(qty_s)
            notional = px * qty
            bid_sum += notional
            bid_walls.append((px, notional))
        for px_s, qty_s in asks:
            px, qty = float(px_s), float(qty_s)
            notional = px * qty
            ask_sum += notional
            ask_walls.append((px, notional))
        if ask_sum > 0:
            ms.orderbook_bid_ask_ratio = round(bid_sum / ask_sum, 3)
        if bid_walls and ask_walls:
            best_bid = bid_walls[0][0]
            best_ask = ask_walls[0][0]
            mid = (best_bid + best_ask) / 2.0
            if mid > 0:
                ms.spread_bps = round((best_ask - best_bid) / mid * 10000.0, 2)
            max_bid = max(bid_walls, key=lambda item: item[1])
            max_ask = max(ask_walls, key=lambda item: item[1])
            ms.nearest_bid_wall_price = max_bid[0]
            ms.nearest_bid_wall_usdt = round(max_bid[1], 2)
            ms.nearest_ask_wall_price = max_ask[0]
            ms.nearest_ask_wall_usdt = round(max_ask[1], 2)

    return ms


def attach_position_protections(
    positions: list[FuturesPosition], open_orders: list[OpenOrder]
) -> list[FuturesPosition]:
    futures_orders = [o for o in open_orders if o.market == "FUTURES"]
    for pos in positions:
        closing_side = "SELL" if pos.side == "LONG" else "BUY"
        sl_prices: list[float] = []
        tp_prices: list[float] = []
        for order in futures_orders:
            if order.symbol != pos.symbol:
                continue
            if order.side != closing_side:
                continue
            if pos.position_side in {"LONG", "SHORT"} and order.position_side in {"LONG", "SHORT"}:
                if order.position_side != pos.position_side:
                    continue
            trigger_price = order.stop_price if order.stop_price > 0 else order.price
            if order.order_type in STOP_LOSS_ORDER_TYPES:
                if trigger_price > 0:
                    sl_prices.append(trigger_price)
                pos.has_stop_loss = True
            elif order.order_type in TAKE_PROFIT_ORDER_TYPES:
                if trigger_price > 0:
                    tp_prices.append(trigger_price)
                pos.has_take_profit = True
        pos.stop_loss_prices = sorted(set(sl_prices))
        pos.take_profit_prices = sorted(set(tp_prices))
    return positions


def evaluate_alerts(snapshot: AccountSnapshot, settings: Settings) -> list[AlertItem]:
    now = snapshot.timestamp_utc or utc_now_iso()
    alerts: list[AlertItem] = []

    if snapshot.permission_audit and snapshot.permission_audit.enable_withdrawals:
        alerts.append(
            AlertItem(
                level="CRITICAL",
                code="API_WITHDRAWAL_ENABLED",
                symbol="ACCOUNT",
                message="检测到 API Key 开启了提现权限，请立即在币安后台关闭提现权限。",
                created_at=now,
            )
        )

    if (
        snapshot.futures_margin_ratio_pct is not None
        and snapshot.futures_margin_ratio_pct >= settings.alert_margin_ratio_pct
    ):
        alerts.append(
            AlertItem(
                level="CRITICAL",
                code="HIGH_MARGIN_RATIO",
                symbol="FUTURES",
                message=(
                    f"U本位合约维持保证金率达到 {snapshot.futures_margin_ratio_pct:.2f}% "
                    f"(阈值 {settings.alert_margin_ratio_pct:.2f}%)。"
                ),
                value=snapshot.futures_margin_ratio_pct,
                threshold=settings.alert_margin_ratio_pct,
                created_at=now,
            )
        )

    eff_loss_limit = settings.alert_position_loss_usdt
    if snapshot.total_equity_usdt > 0:
        eff_loss_limit = min(
            settings.alert_position_loss_usdt,
            max(snapshot.total_equity_usdt * 0.15, 2.0),
        )

    held_symbols: set[str] = set()
    for pos in snapshot.futures_positions:
        held_symbols.add(pos.symbol)
        if not pos.has_stop_loss:
            alerts.append(
                AlertItem(
                    level="WARNING",
                    code="NAKED_POSITION",
                    symbol=pos.symbol,
                    message=f"{pos.symbol} {pos.side} ({pos.leverage}x) 未检测到合约止损单（裸仓运行）。",
                    created_at=now,
                )
            )
        if (
            pos.liquidation_distance_pct is not None
            and pos.liquidation_distance_pct <= settings.alert_liq_distance_pct
        ):
            level = (
                "CRITICAL"
                if pos.liquidation_distance_pct <= settings.alert_liq_distance_pct / 2.0
                else "WARNING"
            )
            alerts.append(
                AlertItem(
                    level=level,
                    code="LIQUIDATION_NEAR",
                    symbol=pos.symbol,
                    message=(
                        f"{pos.symbol} {pos.side} 距强平仅 {pos.liquidation_distance_pct:.2f}% "
                        f"(标记价 {pos.mark_price}, 强平价 {pos.liquidation_price})。"
                    ),
                    value=pos.liquidation_distance_pct,
                    threshold=settings.alert_liq_distance_pct,
                    created_at=now,
                )
            )
        if pos.unrealized_pnl <= -eff_loss_limit:
            alerts.append(
                AlertItem(
                    level="WARNING",
                    code="POSITION_LOSS_LIMIT",
                    symbol=pos.symbol,
                    message=(
                        f"{pos.symbol} {pos.side} 未实现浮亏 {pos.unrealized_pnl:.2f} USDT "
                        f"(超过阈值 -{eff_loss_limit:.2f} USDT)。"
                    ),
                    value=pos.unrealized_pnl,
                    threshold=-eff_loss_limit,
                    created_at=now,
                )
            )

    for sym, ctx in snapshot.market_context.items():
        if ctx.funding_rate is None:
            continue
        if abs(ctx.funding_rate) >= settings.alert_funding_rate_abs and (
            sym in held_symbols or sym in settings.watch_symbols_list
        ):
            level = "WARNING" if abs(ctx.funding_rate) >= settings.alert_funding_rate_abs * 2.0 else "INFO"
            alerts.append(
                AlertItem(
                    level=level,
                    code="EXTREME_FUNDING_RATE",
                    symbol=sym,
                    message=(
                        f"{sym} 当前资金费率 {ctx.funding_rate * 100:.4f}% "
                        f"(阈值 ±{settings.alert_funding_rate_abs * 100:.4f}%)。"
                    ),
                    value=ctx.funding_rate,
                    threshold=settings.alert_funding_rate_abs,
                    created_at=now,
                )
            )

    return alerts


def compute_snapshot_delta(prev: AccountSnapshot | None, curr: AccountSnapshot) -> dict[str, Any]:
    if prev is None:
        return {
            "has_previous": False,
            "equity_delta_usdt": 0.0,
            "equity_delta_pct": 0.0,
            "new_positions": [f"{p.symbol}:{p.side}" for p in curr.futures_positions],
            "closed_positions": [],
            "changed_positions": [],
            "new_alerts": [a.model_dump() for a in curr.alerts],
        }

    eq_delta = curr.total_equity_usdt - prev.total_equity_usdt
    eq_delta_pct = (eq_delta / prev.total_equity_usdt * 100.0) if prev.total_equity_usdt > 0 else 0.0

    prev_pos_map = {f"{p.symbol}:{p.position_side}:{p.side}": p for p in prev.futures_positions}
    curr_pos_map = {f"{p.symbol}:{p.position_side}:{p.side}": p for p in curr.futures_positions}

    new_positions = [k for k in curr_pos_map if k not in prev_pos_map]
    closed_positions = [k for k in prev_pos_map if k not in curr_pos_map]
    changed_positions: list[dict[str, Any]] = []
    for key, curr_p in curr_pos_map.items():
        if key in prev_pos_map:
            prev_p = prev_pos_map[key]
            pnl_delta = curr_p.unrealized_pnl - prev_p.unrealized_pnl
            qty_delta = curr_p.quantity - prev_p.quantity
            if abs(qty_delta) > 1e-12 or abs(pnl_delta) >= 1.0:
                changed_positions.append(
                    {
                        "key": key,
                        "qty_delta": round(qty_delta, 8),
                        "pnl_delta_usdt": round(pnl_delta, 4),
                    }
                )

    prev_alert_keys = {(a.code, a.symbol, a.level) for a in prev.alerts}
    new_alerts = [
        a.model_dump() for a in curr.alerts if (a.code, a.symbol, a.level) not in prev_alert_keys
    ]

    return {
        "has_previous": True,
        "previous_timestamp": prev.timestamp_utc,
        "equity_delta_usdt": round(eq_delta, 4),
        "equity_delta_pct": round(eq_delta_pct, 4),
        "new_positions": new_positions,
        "closed_positions": closed_positions,
        "changed_positions": changed_positions,
        "new_alerts": new_alerts,
    }


# =====================================================================================
# Apex Desk OS v7 · 单源 1D/4H 大周期墙体引擎 (Macro Wall Engine)
#   - 纯函数: detect_macro_box / analyze_macro_structure / align_targets_to_macro_wall
#   - 低权重缓存: MacroKlineCache (data/macro_klines_cache.json) + get_macro_structure_cached
# =====================================================================================

MACRO_REGIME_BOX_RANGE = "BOX_RANGE"
MACRO_REGIME_BREAKOUT_TREND = "BREAKOUT_TREND"
MACRO_REGIME_AT_WALL_CEILING = "AT_WALL_CEILING"

MACRO_BOX_WINDOWS: tuple[int, ...] = (6, 10, 15)
# 紧致箱体判定: 箱高 / 1D ATR 上限 (按窗口自适应)
MACRO_BOX_MAX_HEIGHT_ATR1D: dict[int, float] = {6: 4.0, 10: 5.0, 15: 6.5}
MACRO_SHELF_LOOKBACK_DAYS = 6

MACRO_AT_WALL_ROOM_R = 1.5          # room_to_wall_r < 1.5R -> AT_WALL_CEILING
MACRO_TOUCH_NEAR_ATR = 0.65         # 触墙未确认且现价距墙 <= 0.65*ATR1h -> AT_WALL_CEILING
MACRO_TOUCH_TOL_ATR = 0.25          # 近 6h 极值触及 front ∓ 0.25*ATR1h 视为触墙
MACRO_BREAKOUT_MIN_ROOM_R = 2.2     # BREAKOUT_TREND 要求 room >= 2.2R (#70 实证裁决)
MACRO_GATE_MIN_ROOM_R = 1.8         # align 硬拦截: room < 1.8R
MACRO_MIN_NET_RR = 2.2              # 墙内封顶后真净 RR 下限
MACRO_BOX_TP1_WEIGHT = 0.55
MACRO_MIN_BE_R = 1.5                # #70 红队铁律: BE 永不 < 1.5R

MACRO_WEIGHT_SOFT_LIMIT = 1200
MACRO_1D_LIMIT = 75
MACRO_4H_LIMIT = 215
MACRO_1D_TTL_SECONDS = 1800.0
MACRO_4H_TTL_SECONDS = 14400.0

_DAY_MS = 86_400_000


@dataclass(frozen=True)
class MacroWall:
    source: str  # "3D_6D_SHELF" | "BOX_HIGH_6D" | "BOX_LOW_6D" | ... | "1D_EMA20" | "1D_EMA50" | "4H_EMA200"
    front_price: float  # 阻力/支撑真实前沿 (距现价最近一侧)
    extreme_price: float  # 极值针尖
    tier: str  # "STRUCT_PRIMARY" | "EMA_MAJOR" | "STRUCT_SECONDARY"
    touches: int = 1
    confluence: bool = False
    kind: str = "RESISTANCE"  # "RESISTANCE" | "SUPPORT" | "PIVOT"(均线, 双向)

    def to_dict(self) -> dict[str, Any]:
        return {
            "source": self.source,
            "front_price": self.front_price,
            "extreme_price": self.extreme_price,
            "tier": self.tier,
            "touches": self.touches,
            "confluence": self.confluence,
            "kind": self.kind,
        }


@dataclass(frozen=True)
class MacroBox:
    window_days: int
    low: float
    high: float
    body_low: float
    body_high: float
    box_pos_pct: float
    upper_touches: int
    lower_touches: int
    height_atr1d: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "window_days": self.window_days,
            "low": self.low,
            "high": self.high,
            "body_low": self.body_low,
            "body_high": self.body_high,
            "box_pos_pct": round(self.box_pos_pct, 2),
            "upper_touches": self.upper_touches,
            "lower_touches": self.lower_touches,
            "height_atr1d": round(self.height_atr1d, 3),
        }


MACRO_HARD_ENTRY_WALL_SOURCES: frozenset[str] = frozenset({"1D_EMA20", "1D_EMA50", "4H_EMA200"})


@dataclass(frozen=True)
class MacroStructureResult:
    macro_regime: str  # "BOX_RANGE" | "BREAKOUT_TREND" | "AT_WALL_CEILING"
    sub_state: str
    box: MacroBox | None
    nearest_wall: MacroWall | None
    all_walls: tuple[MacroWall, ...]
    wall_buffer_px: float
    wall_inner_cap: float | None
    room_to_wall_raw_r: float | None
    room_to_wall_r: float | None
    wall_touched_unconfirmed: bool
    ema1d_20: float | None
    ema1d_50: float | None
    ema4h_200: float | None
    data_quality: str  # "FULL" | "NO_4H_200" | "DEGRADED_4H_SYNTH"
    direction: str = "LONG"
    entry_price: float = 0.0
    stop_price: float = 0.0
    mark_price: float = 0.0
    atr_1h: float = 0.0
    sl_dist: float = 0.0
    confirmed_breakout: bool = False
    entry_wall: MacroWall | None = None
    entry_wall_inner_cap: float | None = None
    room_to_entry_wall_r: float | None = None

    @property
    def nearest_wall_price(self) -> float | None:
        return self.nearest_wall.front_price if self.nearest_wall is not None else None

    @property
    def wall_type(self) -> str:
        return self.nearest_wall.source if self.nearest_wall is not None else "OPEN_SKY"

    @property
    def entry_wall_price(self) -> float | None:
        return self.entry_wall.front_price if self.entry_wall is not None else None

    @property
    def entry_wall_type(self) -> str:
        return self.entry_wall.source if self.entry_wall is not None else "OPEN_SKY"

    @property
    def regime_tag(self) -> str:
        return self.macro_regime

    def to_compact_dict(self) -> dict[str, Any]:
        def _r(v: float | None, nd: int = 8) -> float | None:
            return round(float(v), nd) if v is not None else None

        return {
            "macro_regime": self.macro_regime,
            "regime_tag": self.macro_regime,
            "sub_state": self.sub_state,
            "direction": self.direction,
            "nearest_wall_price": _r(self.nearest_wall_price),
            "nearest_wall_extreme": _r(self.nearest_wall.extreme_price) if self.nearest_wall else None,
            "wall_type": self.wall_type,
            "wall_confluence": bool(self.nearest_wall.confluence) if self.nearest_wall else False,
            "wall_buffer_px": _r(self.wall_buffer_px),
            "wall_inner_cap": _r(self.wall_inner_cap),
            "room_to_wall_raw_r": _r(self.room_to_wall_raw_r, 3),
            "room_to_wall_r": _r(self.room_to_wall_r, 3),
            "entry_wall_price": _r(self.entry_wall_price),
            "entry_wall_type": self.entry_wall_type,
            "entry_wall_inner_cap": _r(self.entry_wall_inner_cap),
            "room_to_entry_wall_r": _r(self.room_to_entry_wall_r, 3),
            "wall_touched_unconfirmed": self.wall_touched_unconfirmed,
            "confirmed_breakout": self.confirmed_breakout,
            "box": self.box.to_dict() if self.box is not None else None,
            "ema1d_20": _r(self.ema1d_20),
            "ema1d_50": _r(self.ema1d_50),
            "ema4h_200": _r(self.ema4h_200),
            "atr_1h": _r(self.atr_1h),
            "sl_dist": _r(self.sl_dist),
            "data_quality": self.data_quality,
            "walls": [w.to_dict() for w in self.all_walls],
        }


# ---------------------------------- kline helpers ----------------------------------


def _kf(k: Any, idx: int, default: float = 0.0) -> float:
    try:
        return float(k[idx])
    except (TypeError, ValueError, IndexError):
        return default


def _valid_klines(klines: list[list[Any]] | None) -> list[list[Any]]:
    out: list[list[Any]] = []
    for k in klines or []:
        if isinstance(k, (list, tuple)) and len(k) >= 5 and _kf(k, 2) > 0 and _kf(k, 3) > 0:
            out.append(list(k))
    return out


def _kline_is_closed(k: list[Any], now_ms: int) -> bool:
    if len(k) > 6:
        try:
            return float(k[6]) < now_ms
        except (TypeError, ValueError):
            return True
    return True


def _closed_klines(klines: list[list[Any]], now_ms: int) -> list[list[Any]]:
    return [k for k in klines if _kline_is_closed(k, now_ms)]


def _atr_from_klines(klines: list[list[Any]], period: int = 14) -> float:
    if len(klines) < 2:
        if klines:
            return max(0.0, _kf(klines[-1], 2) - _kf(klines[-1], 3))
        return 0.0
    highs = [_kf(k, 2) for k in klines]
    lows = [_kf(k, 3) for k in klines]
    closes = [_kf(k, 4) for k in klines]
    val = compute_atr(highs, lows, closes, period)
    if val is not None and val > 0:
        return float(val)
    rng = [h - l for h, l in zip(highs, lows)]
    return sum(rng) / len(rng) if rng else 0.0


def _wall_band(ref_price: float, atr_1h: float) -> float:
    return max(0.006 * ref_price, 0.6 * max(0.0, atr_1h))


def _cluster_levels(levels: list[float], band: float, *, ascending: bool) -> list[list[float]]:
    """Greedy nearest-first clustering of price levels into shelves (>=2 members within band)."""
    vals = sorted(levels, reverse=not ascending)
    clusters: list[list[float]] = []
    i = 0
    while i < len(vals):
        j = i
        while j + 1 < len(vals) and abs(vals[j + 1] - vals[i]) <= band:
            j += 1
        if j > i:
            clusters.append(vals[i : j + 1])
            i = j + 1
        else:
            i += 1
    return clusters


def detect_macro_box(
    kl1d: list[list[Any]],
    kl4h: list[list[Any]],
    ref_price: float,
    atr_1h: float,
    *,
    now_ms: int | None = None,
) -> tuple[MacroBox | None, list[MacroWall]]:
    """Detect adaptive 6/10/15D box + 3D_6D_SHELF clusters + 1D EMA20/50 + 4H EMA200 walls.

    - 箱体只用已收盘日线 (未收线当日不计入箱顶, 交给 wall_touched_unconfirmed 判定);
    - 3D_6D_SHELF 用近 6 根日线 (含当日), 聚簇前沿 = 最靠近现价的高点/低点 (非孤立针尖);
    - all_walls 中 confluence = 同侧 max(0.6%, 0.5*ATR1h) 内 >= 2 道墙。
    """
    now = int(now_ms if now_ms is not None else time.time() * 1000)
    ref = float(ref_price or 0.0)
    atr = max(0.0, float(atr_1h or 0.0))
    d_all = _valid_klines(kl1d)
    h4_all = _valid_klines(kl4h)
    if ref <= 0 or not d_all:
        return None, []

    d_closed = _closed_klines(d_all, now)
    band = _wall_band(ref, atr)
    atr1d = _atr_from_klines(d_closed or d_all, 14)
    if atr1d <= 0:
        atr1d = atr * 4.9 if atr > 0 else ref * 0.03

    walls: list[MacroWall] = []

    # ---- 1) 3D_6D_SHELF 聚簇棚顶 / 棚底 ----
    recent = d_all[-MACRO_SHELF_LOOKBACK_DAYS:]
    highs_above = [_kf(k, 2) for k in recent if _kf(k, 2) > ref]
    lows_below = [_kf(k, 3) for k in recent if _kf(k, 3) < ref]
    for cl in _cluster_levels(highs_above, band, ascending=True):
        walls.append(
            MacroWall("3D_6D_SHELF", min(cl), max(cl), "STRUCT_PRIMARY", touches=len(cl), kind="RESISTANCE")
        )
    for cl in _cluster_levels(lows_below, band, ascending=False):
        walls.append(
            MacroWall("3D_6D_SHELF", max(cl), min(cl), "STRUCT_PRIMARY", touches=len(cl), kind="SUPPORT")
        )

    # ---- 2) 6/10/15D 自适应箱体 ----
    boxes: list[MacroBox] = []
    for w in MACRO_BOX_WINDOWS:
        win = d_closed[-w:]
        if len(win) < min(w, 4):
            continue
        hi = max(_kf(k, 2) for k in win)
        lo = min(_kf(k, 3) for k in win)
        if hi <= lo:
            continue
        body_hi = max(max(_kf(k, 1), _kf(k, 4)) for k in win)
        body_lo = min(min(_kf(k, 1), _kf(k, 4)) for k in win)
        up_t = sum(1 for k in win if _kf(k, 2) >= hi - band)
        lo_t = sum(1 for k in win if _kf(k, 3) <= lo + band)
        pos = (ref - lo) / (hi - lo) * 100.0
        box = MacroBox(
            window_days=w,
            low=lo,
            high=hi,
            body_low=body_lo,
            body_high=body_hi,
            box_pos_pct=pos,
            upper_touches=up_t,
            lower_touches=lo_t,
            height_atr1d=(hi - lo) / atr1d,
        )
        boxes.append(box)
        tier = "STRUCT_SECONDARY" if w >= 15 else "STRUCT_PRIMARY"
        walls.append(MacroWall(f"BOX_HIGH_{w}D", hi, hi, tier, touches=up_t, kind="RESISTANCE"))
        walls.append(MacroWall(f"BOX_LOW_{w}D", lo, lo, tier, touches=lo_t, kind="SUPPORT"))

    chosen: MacroBox | None = None
    tight = [b for b in boxes if b.height_atr1d <= MACRO_BOX_MAX_HEIGHT_ATR1D.get(b.window_days, 5.0)]
    for b in tight:
        if 0.0 <= b.box_pos_pct <= 100.0:
            chosen = b
            break
    if chosen is None and tight:
        chosen = tight[0]

    # ---- 3) 均线主墙 ----
    d_closes = [_kf(k, 4) for k in d_all]
    ema20 = compute_ema(d_closes, 20)
    ema50 = compute_ema(d_closes, 50)
    ema200_4h = compute_ema([_kf(k, 4) for k in h4_all], 200) if len(h4_all) >= 200 else None
    for src, val in (("1D_EMA20", ema20), ("1D_EMA50", ema50), ("4H_EMA200", ema200_4h)):
        if val is not None and val > 0:
            walls.append(MacroWall(src, float(val), float(val), "EMA_MAJOR", touches=1, kind="PIVOT"))

    # ---- 4) 去重 (同侧同价保留先入者) ----
    dedup: list[MacroWall] = []
    seen: set[tuple[str, float]] = set()
    for wl in walls:
        key = (wl.kind, round(wl.front_price, 12))
        if key in seen:
            continue
        seen.add(key)
        dedup.append(wl)

    # ---- 5) 共振标注 ----
    conf_band = max(0.006 * ref, 0.5 * atr)
    out: list[MacroWall] = []
    for wl in dedup:
        side_above = wl.front_price > ref
        peers = [
            o
            for o in dedup
            if o is not wl and (o.front_price > ref) == side_above and abs(o.front_price - wl.front_price) <= conf_band
        ]
        out.append(replace(wl, confluence=bool(peers)))
    return chosen, out


def _confirmed_beyond(
    level: float,
    is_long: bool,
    kl4h: list[list[Any]],
    kl1d_closed_close: float | None,
    thresh: float,
    now_ms: int,
) -> bool:
    """2 consecutive closed 4h closes, or 1 closed 1d close, beyond level by >= thresh."""
    sign = 1.0 if is_long else -1.0
    c4 = _closed_klines(kl4h, now_ms)[-2:]
    if len(c4) == 2 and all(sign * (_kf(k, 4) - level) >= thresh for k in c4):
        return True
    if kl1d_closed_close is not None and sign * (kl1d_closed_close - level) >= thresh:
        return True
    return False


def analyze_macro_structure(
    *,
    direction: str,
    entry_price: float,
    stop_price: float,
    mark_price: float,
    atr_1h: float,
    kl1d: list[list[Any]],
    kl4h: list[list[Any]],
    kl1h: list[list[Any]] | None = None,
    adx_4h: float | None = None,
    data_quality: str = "FULL",
    now_ms: int | None = None,
) -> MacroStructureResult:
    """Classify macro regime (BOX_RANGE / BREAKOUT_TREND / AT_WALL_CEILING) and wall room in R."""
    dr = str(direction or "").strip().upper()
    is_long = dr in {"LONG", "BUY"}
    dr_norm = "LONG" if is_long else "SHORT"
    sign = 1.0 if is_long else -1.0
    now = int(now_ms if now_ms is not None else time.time() * 1000)

    ep = float(entry_price or 0.0)
    if ep <= 0:
        raise ValueError("analyze_macro_structure: entry_price 必须大于 0。")
    sp = float(stop_price or 0.0)
    mp = float(mark_price or 0.0) or ep

    d_all = _valid_klines(kl1d)
    h4_all = _valid_klines(kl4h)
    h1_all = _valid_klines(kl1h)

    atr = max(0.0, float(atr_1h or 0.0))
    if atr <= 0 and len(h1_all) >= 2:
        atr = _atr_from_klines(h1_all, 14)
    if atr <= 0 and len(h4_all) >= 2:
        atr = _atr_from_klines(h4_all, 14) / 2.0
    if atr <= 0:
        atr = ep * 0.005

    sl_dist = abs(ep - sp) if sp > 0 else 0.0
    if sl_dist <= 0:
        sl_dist = atr if atr > 0 else ep * 0.005

    box, walls = detect_macro_box(d_all, h4_all, ep, atr, now_ms=now)

    d_closed = _closed_klines(d_all, now)
    last_d_close = _kf(d_closed[-1], 4) if d_closed else None
    brk_thresh = max(0.0025 * ep, 0.20 * atr)

    # 顺向墙: LONG 看上方阻力/均线, SHORT 看下方支撑/均线; 已收盘确认突破的墙不再算阻
    ref_far = max(ep, mp) if is_long else min(ep, mp)
    ahead: list[MacroWall] = []
    for wl in walls:
        if is_long and wl.kind not in {"RESISTANCE", "PIVOT"}:
            continue
        if (not is_long) and wl.kind not in {"SUPPORT", "PIVOT"}:
            continue
        if sign * (wl.front_price - ep) <= 0:
            continue
        if sign * (wl.front_price - ref_far) <= 0:
            # 现价已越过该墙: 仅当已收线确认突破才视为失效, 否则仍是顺向压制
            if _confirmed_beyond(wl.front_price, is_long, h4_all, last_d_close, brk_thresh, now):
                continue
        ahead.append(wl)

    nearest = min(ahead, key=lambda w: abs(w.front_price - ep)) if ahead else None
    entry_ahead = [w for w in ahead if w.source in MACRO_HARD_ENTRY_WALL_SOURCES]
    entry_wall = min(entry_ahead, key=lambda w: abs(w.front_price - ep)) if entry_ahead else None

    wall_buffer_px = max(0.30 * atr, ep * 0.0020)
    inner_cap: float | None = None
    room_raw: float | None = None
    room: float | None = None
    touched = False
    if nearest is not None:
        front = nearest.front_price
        inner_cap = front - sign * wall_buffer_px
        room_raw = sign * (front - ep) / sl_dist
        room = sign * (inner_cap - ep) / sl_dist
        recent = h1_all[-6:] if h1_all else h4_all[-2:]
        if recent:
            if is_long:
                probe = max(_kf(k, 2) for k in recent)
                hit = probe >= front - MACRO_TOUCH_TOL_ATR * atr
            else:
                probe = min(_kf(k, 3) for k in recent)
                hit = probe <= front + MACRO_TOUCH_TOL_ATR * atr
            touched = bool(hit) and not _confirmed_beyond(front, is_long, h4_all, last_d_close, brk_thresh, now)

    entry_wall_inner_cap: float | None = None
    room_to_entry_wall_r: float | None = None
    if entry_wall is not None:
        entry_wall_inner_cap = entry_wall.front_price - sign * wall_buffer_px
        room_to_entry_wall_r = sign * (entry_wall_inner_cap - ep) / sl_dist

    trapped = box is not None and 0.0 <= box.box_pos_pct <= 100.0
    confirmed_breakout = False
    if box is not None:
        edge = box.high if is_long else box.low
        c4_ok = _confirmed_beyond(edge, is_long, h4_all, None, brk_thresh, now)
        d_ok = False
        if len(d_closed) >= 2:
            prior = d_closed[-(box.window_days + 1) : -1]
            if prior:
                prior_edge = max(_kf(k, 2) for k in prior) if is_long else min(_kf(k, 3) for k in prior)
                d_ok = sign * (_kf(d_closed[-1], 4) - prior_edge) >= brk_thresh
        confirmed_breakout = c4_ok or d_ok

    dist_mark_to_wall = abs(nearest.front_price - mp) if nearest is not None else None
    at_wall = nearest is not None and (
        (room is not None and room < MACRO_AT_WALL_ROOM_R)
        or (touched and dist_mark_to_wall is not None and dist_mark_to_wall <= MACRO_TOUCH_NEAR_ATR * atr)
    )

    if at_wall:
        regime = MACRO_REGIME_AT_WALL_CEILING
        sub = "WALL_TOUCHED_UNCONFIRMED" if touched else "WALL_TOO_CLOSE"
    elif ((not trapped) or confirmed_breakout) and (room is None or room >= MACRO_BREAKOUT_MIN_ROOM_R):
        regime = MACRO_REGIME_BREAKOUT_TREND
        if room is None:
            sub = "OPEN_SKY_TREND"
        elif confirmed_breakout:
            sub = "CONFIRMED_BOX_BREAKOUT"
        else:
            sub = "NO_BOX_TREND"
    else:
        regime = MACRO_REGIME_BOX_RANGE
        if box is not None and trapped:
            if is_long:
                sub = "BOX_LOWER" if box.box_pos_pct <= 45.0 else "BOX_MID_UPPER"
            else:
                sub = "BOX_UPPER" if box.box_pos_pct >= 55.0 else "BOX_MID_LOWER"
        else:
            sub = "WALL_CAPPED"

    d_closes = [_kf(k, 4) for k in d_all]
    ema20 = compute_ema(d_closes, 20) if d_closes else None
    ema50 = compute_ema(d_closes, 50) if d_closes else None
    ema200 = compute_ema([_kf(k, 4) for k in h4_all], 200) if len(h4_all) >= 200 else None

    dq = str(data_quality or "FULL").strip().upper()
    if dq == "FULL" and ema200 is None:
        dq = "NO_4H_200"

    return MacroStructureResult(
        macro_regime=regime,
        sub_state=sub,
        box=box,
        nearest_wall=nearest,
        all_walls=tuple(walls),
        wall_buffer_px=wall_buffer_px,
        wall_inner_cap=inner_cap,
        room_to_wall_raw_r=room_raw,
        room_to_wall_r=room,
        wall_touched_unconfirmed=touched,
        ema1d_20=float(ema20) if ema20 is not None else None,
        ema1d_50=float(ema50) if ema50 is not None else None,
        ema4h_200=float(ema200) if ema200 is not None else None,
        data_quality=dq,
        direction=dr_norm,
        entry_price=ep,
        stop_price=sp,
        mark_price=mp,
        atr_1h=atr,
        sl_dist=sl_dist,
        confirmed_breakout=confirmed_breakout,
        entry_wall=entry_wall,
        entry_wall_inner_cap=entry_wall_inner_cap,
        room_to_entry_wall_r=room_to_entry_wall_r,
    )


def _ctx_get(ctx: Any, key: str, default: Any = None) -> Any:
    if ctx is None:
        return default
    if isinstance(ctx, dict):
        if key == "macro_regime" and "macro_regime" not in ctx:
            return ctx.get("regime_tag", default)
        return ctx.get(key, default)
    return getattr(ctx, key, default)


_HORIZON_BASE_TARGETS_R: dict[str, tuple[float, float, float]] = {
    # horizon: (tp1_r, tp2_r, tp1_weight)
    "SHORT": (1.8, 3.2, 0.35),
    "MID": (2.0, 3.5, 0.35),
    "LONG": (2.5, 6.0, 0.25),
}


def align_targets_to_macro_wall(
    entry: float,
    sl: float,
    direction: str,
    atr_1h: float,
    macro_ctx: Any,
    horizon: str = "MID",
    fee_rate: float = 0.0005,
) -> dict[str, Any]:
    """Hard-align TP refs / net RR to the macro wall (single source for pulse/planner/cockpit).

    Returns {allowed, reject_reason, effective_horizon, tp1_ref, tp2_ref, tp1_weight, net_rr,
             room_to_wall_r, max_viable_entry, be_feasible, ...}.
    """
    from .sizing import compute_live_net_rr  # lazy: avoid analytics<->sizing import cycle

    ep = float(entry or 0.0)
    sp = float(sl or 0.0)
    dr = str(direction or "").strip().upper()
    is_long = dr in {"LONG", "BUY"}
    sign = 1.0 if is_long else -1.0
    atr = max(0.0, float(atr_1h or 0.0))
    sl_dist = abs(ep - sp)
    hz = str(horizon or "MID").strip().upper()
    if hz not in _HORIZON_BASE_TARGETS_R:
        hz = "MID"

    regime = str(_ctx_get(macro_ctx, "macro_regime") or MACRO_REGIME_BREAKOUT_TREND)
    room = _ctx_get(macro_ctx, "room_to_wall_r")
    room = float(room) if room is not None else None
    inner_cap = _ctx_get(macro_ctx, "wall_inner_cap")
    inner_cap = float(inner_cap) if inner_cap is not None else None
    wall_px = _ctx_get(macro_ctx, "nearest_wall_price")
    wall_px = float(wall_px) if wall_px is not None else None
    if inner_cap is None and wall_px is not None:
        buf = _ctx_get(macro_ctx, "wall_buffer_px") or max(0.30 * atr, ep * 0.002)
        inner_cap = wall_px - sign * float(buf)
    # 若调用方 entry/sl 与 ctx 不同, 以本次 entry/sl 重算 room (单源一致)
    if inner_cap is not None and sl_dist > 0:
        room = sign * (inner_cap - ep) / sl_dist

    base: dict[str, Any] = {
        "allowed": False,
        "reject_reason": None,
        "effective_horizon": hz,
        "tp1_ref": None,
        "tp2_ref": None,
        "tp1_weight": 0.35,
        "net_rr": 0.0,
        "gross_rr": 0.0,
        "room_to_wall_r": round(room, 3) if room is not None else None,
        "max_viable_entry": None,
        "be_feasible": False,
        "macro_regime": regime,
        "wall_price": wall_px,
        "wall_inner_cap": inner_cap,
        "wall_capped": False,
    }
    if ep <= 0 or sp <= 0 or sl_dist <= 0 or sign * (ep - sp) <= 0:
        base["reject_reason"] = "INVALID_ENTRY_OR_SL"
        return base

    if inner_cap is not None:
        base["max_viable_entry"] = inner_cap - sign * 2.5 * sl_dist
        be_need = max(MACRO_MIN_BE_R * sl_dist, 1.5 * atr)
        base["be_feasible"] = sign * (inner_cap - ep) >= be_need
    else:
        base["be_feasible"] = True

    tp1_r, tp2_r, w1 = _HORIZON_BASE_TARGETS_R[hz]
    eff_hz = hz
    if regime in {MACRO_REGIME_BOX_RANGE, MACRO_REGIME_AT_WALL_CEILING}:
        eff_hz = "SHORT"
        tp1_r, tp2_r, w1 = 2.2, 3.2, MACRO_BOX_TP1_WEIGHT
    tp1 = ep + sign * tp1_r * sl_dist
    tp2 = ep + sign * tp2_r * sl_dist
    capped = False
    if inner_cap is not None and sign * (tp1 - inner_cap) > 0:
        tp1 = inner_cap
        capped = True
    tp2_cap = wall_px if wall_px is not None else inner_cap
    if tp2_cap is not None and sign * (tp2 - tp2_cap) > 0:
        tp2 = tp2_cap
        capped = True
    if sign * (tp2 - tp1) < 0:
        tp2 = tp1

    rr_ok = sign * (tp1 - ep) > 0
    rr = (
        compute_live_net_rr(ep, sp, tp1, tp2, "LONG" if is_long else "SHORT", tp1_weight=w1, taker_fee=fee_rate)
        if rr_ok
        else {"net_rr": 0.0, "gross_rr": 0.0}
    )
    net_rr = float(rr.get("net_rr") or 0.0)
    base.update(
        {
            "effective_horizon": eff_hz,
            "tp1_ref": tp1,
            "tp2_ref": tp2,
            "tp1_weight": w1,
            "net_rr": net_rr,
            "gross_rr": float(rr.get("gross_rr") or 0.0),
            "wall_capped": capped,
        }
    )

    reason: str | None = None
    wall_type_str = str(_ctx_get(macro_ctx, "wall_type") or "")
    entry_wall_px = _ctx_get(macro_ctx, "entry_wall_price")
    entry_inner_cap = _ctx_get(macro_ctx, "entry_wall_inner_cap")
    entry_room = _ctx_get(macro_ctx, "room_to_entry_wall_r")
    if entry_inner_cap is not None and sl_dist > 0:
        entry_room = sign * (float(entry_inner_cap) - ep) / sl_dist
    has_hard_entry_wall = (
        entry_wall_px is not None
        or wall_type_str in MACRO_HARD_ENTRY_WALL_SOURCES
        or (wall_type_str == "" and wall_px is not None)
    )
    eff_hard_room = float(entry_room) if entry_room is not None else (room if has_hard_entry_wall else None)

    soft_shelf_warning: str | None = None
    if wall_type_str and wall_type_str not in MACRO_HARD_ENTRY_WALL_SOURCES and room is not None and room < MACRO_GATE_MIN_ROOM_R:
        soft_shelf_warning = (
            f"SHELF_NEAR_WARNING: 前方短周期棚顶/箱边 {wall_type_str}@{wall_px:.6g} (内沿 {inner_cap:.6g}, room={room:.2f}R)，"
            "不硬拦顺势入场，建议结合盘口并把 TP1 置于棚顶内沿或等回踩。"
        )
    base["entry_wall_price"] = float(entry_wall_px) if entry_wall_px is not None else None
    base["entry_wall_type"] = str(_ctx_get(macro_ctx, "entry_wall_type") or ("OPEN_SKY" if entry_wall_px is None else wall_type_str))
    base["room_to_entry_wall_r"] = round(float(entry_room), 3) if entry_room is not None else None
    base["soft_shelf_warning"] = soft_shelf_warning

    if has_hard_entry_wall and eff_hard_room is not None and eff_hard_room < MACRO_GATE_MIN_ROOM_R:
        reason = "AT_WALL_CEILING" if eff_hard_room < MACRO_AT_WALL_ROOM_R else f"ROOM_TO_WALL_LT_{MACRO_GATE_MIN_ROOM_R}R"
    elif has_hard_entry_wall and regime == MACRO_REGIME_AT_WALL_CEILING and (eff_hard_room is None or eff_hard_room < MACRO_GATE_MIN_ROOM_R):
        reason = "AT_WALL_CEILING"
    elif has_hard_entry_wall and regime == MACRO_REGIME_BOX_RANGE and net_rr < MACRO_MIN_NET_RR:
        reason = f"BOX_NET_RR_LT_{MACRO_MIN_NET_RR}R"
    elif has_hard_entry_wall and regime == MACRO_REGIME_BREAKOUT_TREND and capped and net_rr < MACRO_MIN_NET_RR:
        reason = f"WALL_CAPPED_NET_RR_LT_{MACRO_MIN_NET_RR}R"
    base["allowed"] = reason is None
    base["reject_reason"] = reason
    return base


# ---------------------------------- MacroKlineCache ----------------------------------

_MACRO_CACHE_LOCK = threading.Lock()
_MACRO_CACHE_INSTANCES: dict[str, "MacroKlineCache"] = {}


def _write_json_atomic_macro(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f"{path.name}.tmp.{os.getpid()}.{threading.get_ident()}")
    tmp_path.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    for attempt in range(3):
        try:
            os.replace(tmp_path, path)
            return
        except OSError:
            if attempt == 2:
                try:
                    tmp_path.unlink(missing_ok=True)
                except Exception:
                    pass
                raise
            time.sleep(0.05)


def _slim_klines(klines: list[list[Any]]) -> list[list[Any]]:
    return [list(k[:7]) for k in _valid_klines(klines)]


class MacroKlineCache:
    """Cross-process low-weight disk cache for 1d(75)/4h(215) klines (data/macro_klines_cache.json)."""

    TTL_SECONDS: dict[str, float] = {"1d": MACRO_1D_TTL_SECONDS, "4h": MACRO_4H_TTL_SECONDS}
    FILENAME = "macro_klines_cache.json"

    def __init__(self, data_dir: Path | str) -> None:
        self.data_dir = Path(data_dir)
        self.cache_path = self.data_dir / self.FILENAME
        self._lock = threading.Lock()
        self._mem: dict[str, Any] = {}
        self._mem_mtime: float | None = None

    def _load(self) -> dict[str, Any]:
        try:
            if not self.cache_path.exists():
                return self._mem or {}
            mtime = self.cache_path.stat().st_mtime
            if self._mem_mtime is not None and mtime == self._mem_mtime:
                return self._mem
            raw = json.loads(self.cache_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                self._mem = raw
                self._mem_mtime = mtime
        except Exception:
            pass
        return self._mem or {}

    def get(self, symbol: str, interval: str, *, now: float | None = None) -> list[list[Any]] | None:
        sym = str(symbol or "").strip().upper()
        ttl = self.TTL_SECONDS.get(interval)
        if ttl is None:
            return None
        ts_now = float(now if now is not None else time.time())
        with self._lock:
            data = self._load()
            entry = (data.get(interval) or {}).get(sym)
        if not isinstance(entry, dict):
            return None
        try:
            fetched = float(entry.get("ts") or 0.0)
        except (TypeError, ValueError):
            return None
        kl = entry.get("klines")
        if not isinstance(kl, list) or not kl or (ts_now - fetched) >= ttl:
            return None
        return [list(k) for k in kl]

    def put(self, symbol: str, interval: str, klines: list[list[Any]], *, now: float | None = None) -> None:
        sym = str(symbol or "").strip().upper()
        slim = _slim_klines(klines)
        if not slim:
            return
        ts_now = float(now if now is not None else time.time())
        with self._lock:
            data = dict(self._load())
            bucket = dict(data.get(interval) or {})
            bucket[sym] = {"ts": ts_now, "klines": slim}
            data[interval] = bucket
            data["version"] = 1
            try:
                _write_json_atomic_macro(self.cache_path, data)
                self._mem = data
                try:
                    self._mem_mtime = self.cache_path.stat().st_mtime
                except OSError:
                    self._mem_mtime = None
            except Exception:
                self._mem = data


def get_macro_kline_cache(data_dir: Path | str) -> MacroKlineCache:
    key = str(Path(data_dir).resolve())
    with _MACRO_CACHE_LOCK:
        inst = _MACRO_CACHE_INSTANCES.get(key)
        if inst is None:
            inst = MacroKlineCache(data_dir)
            _MACRO_CACHE_INSTANCES[key] = inst
        return inst


def splice_klines(base: list[list[Any]], live: list[list[Any]] | None, *, limit: int | None = None) -> list[list[Any]]:
    """Merge live klines onto cached ones keyed by open_time (live overrides), sorted ascending."""
    merged: dict[int, list[Any]] = {}
    for k in _valid_klines(base):
        merged[int(_kf(k, 0))] = list(k)
    for k in _valid_klines(live):
        merged[int(_kf(k, 0))] = list(k)
    out = [merged[t] for t in sorted(merged)]
    if limit is not None and limit > 0:
        out = out[-limit:]
    return out


def patch_daily_with_intraday(kl1d: list[list[Any]], intraday: list[list[Any]] | None) -> list[list[Any]]:
    """Back-fill the latest (unclosed) daily bars' high/low/close from live 1h/4h bars (0 REST weight)."""
    days = [list(k) for k in _valid_klines(kl1d)]
    bars = sorted(_valid_klines(intraday), key=lambda k: _kf(k, 0))
    if not days or not bars:
        return days
    last_open = int(_kf(days[-1], 0))
    by_day: dict[int, list[list[Any]]] = {}
    for b in bars:
        ot = int(_kf(b, 0))
        day_start = (ot // _DAY_MS) * _DAY_MS
        if day_start < last_open:
            continue
        by_day.setdefault(day_start, []).append(b)
    index = {int(_kf(k, 0)): i for i, k in enumerate(days)}
    for day_start in sorted(by_day):
        grp = by_day[day_start]
        g_hi = max(_kf(b, 2) for b in grp)
        g_lo = min(_kf(b, 3) for b in grp)
        g_close = _kf(grp[-1], 4)
        if day_start in index:
            row = days[index[day_start]]
            row[2] = max(_kf(row, 2), g_hi)
            row[3] = min(_kf(row, 3), g_lo)
            row[4] = g_close
        else:
            g_vol = sum(_kf(b, 5) for b in grp)
            days.append([day_start, _kf(grp[0], 1), g_hi, g_lo, g_close, g_vol, day_start + _DAY_MS - 1])
            index[day_start] = len(days) - 1
    return days


def synth_daily_from_4h(kl4h: list[list[Any]]) -> list[list[Any]]:
    """Approximate UTC daily bars by grouping 4h bars (6 per day). 0 extra REST weight."""
    by_day: dict[int, list[list[Any]]] = {}
    for b in sorted(_valid_klines(kl4h), key=lambda k: _kf(k, 0)):
        day_start = (int(_kf(b, 0)) // _DAY_MS) * _DAY_MS
        by_day.setdefault(day_start, []).append(b)
    out: list[list[Any]] = []
    for day_start in sorted(by_day):
        grp = by_day[day_start]
        out.append(
            [
                day_start,
                _kf(grp[0], 1),
                max(_kf(b, 2) for b in grp),
                min(_kf(b, 3) for b in grp),
                _kf(grp[-1], 4),
                sum(_kf(b, 5) for b in grp),
                day_start + _DAY_MS - 1,
            ]
        )
    return out


def _settings_data_dir(settings: Any) -> Path:
    try:
        dd = getattr(settings, "data_dir", None)
        if dd:
            return Path(dd)
    except Exception:
        pass
    from .config import PROJECT_ROOT

    return PROJECT_ROOT / "data"


def get_macro_structure_cached(
    client: Any,
    settings: Any,
    *,
    symbol: str,
    direction: str,
    entry_price: float,
    stop_price: float,
    mark_price: float,
    atr_1h: float | None = None,
    kl1h: list[list[Any]] | None = None,
    kl4h: list[list[Any]] | None = None,
    kl1d: list[list[Any]] | None = None,
    adx_4h: float | None = None,
    now_ms: int | None = None,
) -> MacroStructureResult:
    """Unified low-weight entry: 1d(75) TTL 30m + 4h(215) TTL 4h with live splice; soft-limit degrade.

    - 命中缓存: 0 REST 权重 (用实时 kl1h/kl4h 回补当日未收线 bar / 拼接 4h 尾部);
    - client.used_weight_1m >= 1200 或 client 缺失: 不发 REST, 用 kl4h 每 6 根合成近似日线
      (data_quality="DEGRADED_4H_SYNTH")。
    """
    sym = str(symbol or "").strip().upper()
    cache = get_macro_kline_cache(_settings_data_dir(settings))
    try:
        used_w = int(getattr(client, "used_weight_1m", 0) or 0) if client is not None else 0
    except Exception:
        used_w = 0
    degraded = client is None or used_w >= MACRO_WEIGHT_SOFT_LIMIT
    fetch = getattr(client, "get_futures_klines", None) if client is not None else None

    live4h = _valid_klines(kl4h)
    live1h = _valid_klines(kl1h)
    quality = "FULL"

    # ---- 4h (215) ----
    k4_full: list[list[Any]]
    cached4 = cache.get(sym, "4h")
    if cached4:
        k4_full = splice_klines(cached4, live4h, limit=MACRO_4H_LIMIT)
    elif len(live4h) >= 200:
        k4_full = live4h[-MACRO_4H_LIMIT:]
        cache.put(sym, "4h", k4_full)
    elif not degraded and callable(fetch):
        try:
            fetched4 = _valid_klines(fetch(sym, "4h", limit=MACRO_4H_LIMIT))
        except Exception:
            fetched4 = []
        if fetched4:
            cache.put(sym, "4h", fetched4)
            k4_full = splice_klines(fetched4, live4h, limit=MACRO_4H_LIMIT)
        else:
            k4_full = live4h
    else:
        k4_full = live4h

    # ---- 1d (75) ----
    intraday = live1h or live4h
    k1d_full: list[list[Any]] = []
    live1d = _valid_klines(kl1d)
    if len(live1d) >= 55:
        k1d_full = live1d
        cache.put(sym, "1d", live1d[-MACRO_1D_LIMIT:])
    else:
        cached1d = cache.get(sym, "1d")
        if cached1d:
            k1d_full = splice_klines(cached1d, live1d, limit=MACRO_1D_LIMIT)
        elif not degraded and callable(fetch):
            try:
                fetched1d = _valid_klines(fetch(sym, "1d", limit=MACRO_1D_LIMIT))
            except Exception:
                fetched1d = []
            if fetched1d:
                cache.put(sym, "1d", fetched1d)
                k1d_full = splice_klines(fetched1d, live1d, limit=MACRO_1D_LIMIT)
        if not k1d_full and live1d:
            k1d_full = live1d
    if k1d_full:
        k1d_full = patch_daily_with_intraday(k1d_full, intraday)
    else:
        k1d_full = synth_daily_from_4h(k4_full)
        quality = "DEGRADED_4H_SYNTH"

    atr_val = float(atr_1h or 0.0)
    if atr_val <= 0 and len(live1h) >= 2:
        atr_val = _atr_from_klines(live1h, 14)
    if atr_val <= 0 and len(k4_full) >= 2:
        atr_val = _atr_from_klines(k4_full, 14) / 2.0

    return analyze_macro_structure(
        direction=direction,
        entry_price=entry_price,
        stop_price=stop_price,
        mark_price=mark_price,
        atr_1h=atr_val,
        kl1d=k1d_full,
        kl4h=k4_full,
        kl1h=live1h or None,
        adx_4h=adx_4h,
        data_quality=quality,
        now_ms=now_ms,
    )
