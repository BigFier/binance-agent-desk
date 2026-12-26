from __future__ import annotations

import json
import math
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .analytics import (
    MacroKlineCache,
    align_targets_to_macro_wall,
    analyze_macro_structure,
    compute_adx,
    compute_atr,
    compute_bollinger,
    compute_ema,
    compute_rsi,
    detect_swing_levels,
    get_macro_structure_cached,
)
from .client import BinanceClient
from .config import Settings
from .market_calendar import get_comex_gold_session, get_us_equity_session
from .planner import compute_autonomous_tier_limits, is_gold_symbol
from .scanner import (
    MarketScanner,
    classify_symbol,
    load_taxonomy_safe,
)
from .sizing import compute_live_net_rr
from .snapshot import _safe_float

BJT = timezone(timedelta(hours=8))
US_EQUITY_BUCKETS = {"SEMI_AI", "US_MEGA_TECH"}
US_EQUITY_BLOCKED_STATUSES = {"US_CLOSED_WEEKEND", "US_CLOSED_HOLIDAY", "US_EARLY_CLOSE_THIN"}

# Asymmetric live execution cost defaults (100U-1000U Binance USD-M Futures)
MAKER_FEE_RATE = 0.0002
TAKER_FEE_RATE = 0.0005
DEFAULT_SLIP_BPS = 10.0


def _ohlc_from_klines(klines: list[list[Any]]) -> tuple[list[float], list[float], list[float], list[float], list[float]]:
    opens: list[float] = []
    highs: list[float] = []
    lows: list[float] = []
    closes: list[float] = []
    vols: list[float] = []
    for k in klines:
        if not isinstance(k, (list, tuple)) or len(k) < 5:
            continue
        opens.append(_safe_float(k[1]))
        highs.append(_safe_float(k[2]))
        lows.append(_safe_float(k[3]))
        closes.append(_safe_float(k[4]))
        vols.append(_safe_float(k[5]) if len(k) > 5 else 0.0)
    return opens, highs, lows, closes, vols


def _ema_safe(closes: list[float], period: int) -> float:
    if not closes:
        return 0.0
    val = compute_ema(closes, period)
    if val is not None:
        return float(val)
    # Short-series fallback when len(closes) < period
    k = 2.0 / (period + 1.0)
    out = closes[0]
    for v in closes[1:]:
        out = v * k + out * (1.0 - k)
    return out


def _rsi_safe(closes: list[float], period: int = 14) -> float:
    val = compute_rsi(closes, period)
    return float(val) if val is not None else 50.0


def _atr_safe(klines: list[list[Any]], period: int = 14) -> float:
    if len(klines) < 2:
        return 0.0
    _, highs, lows, closes, _ = _ohlc_from_klines(klines)
    val = compute_atr(highs, lows, closes, period)
    if val is not None:
        return float(val)
    trs = [
        max(highs[i] - lows[i], abs(highs[i] - closes[i - 1]), abs(lows[i] - closes[i - 1]))
        for i in range(1, len(closes))
    ]
    return sum(trs) / len(trs) if trs else 0.0


def _adx_safe(klines: list[list[Any]], period: int = 14) -> float | None:
    if len(klines) < 2 * period + 1:
        return None
    _, highs, lows, closes, _ = _ohlc_from_klines(klines)
    return compute_adx(highs, lows, closes, period)


def _session_clock_context(now_bjt: datetime) -> dict[str, Any]:
    hhmm = now_bjt.hour * 60 + now_bjt.minute
    now_utc = now_bjt.astimezone(timezone.utc)
    us_sess = get_us_equity_session(now_utc)
    us_status = str(us_sess.get("status") or "US_AFTERHOURS")
    us_reason = str(us_sess.get("reason") or "")
    is_us_equity_blocked = us_status in US_EQUITY_BLOCKED_STATUSES
    is_us_tech_offhours = not bool(us_sess.get("is_tradable_autonomous", False))
    is_us_close_cancel = (4 * 60 + 30) <= hhmm <= (5 * 60 + 15)
    is_asia_fakeout = (13 * 60) <= hhmm < (16 * 60)
    is_hk_midday = (13 * 60) <= hhmm < (16 * 60)
    is_us_premarket = (us_status == "US_PREMARKET") or ((17 * 60) <= hhmm < (21 * 60 + 30) and not is_us_equity_blocked)
    is_us_gate2 = ((21 * 60 + 40) <= hhmm <= (23 * 60 + 30)) and not is_us_equity_blocked
    is_us_cash_open = us_status == "US_OPEN"

    if us_status == "US_CLOSED_HOLIDAY":
        label = f"美股节日休市({us_reason} · 禁美股自主开仓/挂单)"
    elif us_status == "US_CLOSED_WEEKEND":
        label = f"美股周末休市({us_reason} · 禁美股自主开仓/挂单)"
    elif us_status == "US_EARLY_CLOSE_THIN":
        label = f"美股半日薄盘({us_reason} · 禁美股自主开仓/挂单)"
    elif is_us_close_cancel:
        label = "美股临近收盘(04:30-05:15 BJT · 未成交美股挂单建议撤单)"
    elif is_us_gate2:
        label = "Gate2美盘开盘高频窗(21:40-23:30 BJT · 谨防双向插针)"
    elif is_us_premarket:
        label = "美股盘前(17:00-21:30 BJT · 留意日间偏离与基差)"
    elif is_asia_fakeout:
        label = "港股午盘/亚盘假突破高发窗(13:00-16:00 BJT · 少追突破)"
    elif is_us_cash_open:
        label = "美股盘中流动性时段"
    else:
        label = "亚盘常规加密时段"

    return {
        "now_bjt": now_bjt.strftime("%Y-%m-%d %H:%M"),
        "session_label": label,
        "us_equity_session": us_sess,
        "us_equity_status": us_status,
        "is_us_equity_blocked": is_us_equity_blocked,
        "is_us_closed": bool(us_sess.get("is_closed")),
        "is_us_early_close": bool(us_sess.get("is_early_close")),
        "is_us_tech_offhours": is_us_tech_offhours,
        "is_us_close_cancel_window": is_us_close_cancel,
        "is_asia_fakeout_window": is_asia_fakeout,
        "is_hk_midday": is_hk_midday,
        "is_us_premarket": is_us_premarket,
        "is_us_gate2": is_us_gate2,
        "is_us_cash_open": is_us_cash_open,
    }


def _load_core_position_keys(data_dir: Path) -> set[tuple[str, str]]:
    """Load C-track core positions from data/core_positions.json (compatible with dict or list)."""
    keys: set[tuple[str, str]] = set()
    try:
        cp_path = Path(data_dir) / "core_positions.json"
        if not cp_path.exists():
            return keys
        raw = json.loads(cp_path.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            for k, v in raw.items():
                k_str = str(k or "").strip().upper()
                k_sym = ""
                k_side = ""
                if ":" in k_str:
                    parts = k_str.split(":", 1)
                    k_sym, k_side = parts[0].strip(), parts[1].strip()
                elif k_str:
                    k_sym = k_str
                if isinstance(v, dict):
                    sym = str(v.get("symbol") or k_sym).strip().upper()
                    ps = str(v.get("position_side") or v.get("side") or k_side).strip().upper()
                    if sym:
                        keys.add((sym, ps))
                elif k_sym:
                    keys.add((k_sym, k_side))
        elif isinstance(raw, list):
            for item in raw:
                if isinstance(item, dict):
                    sym = str(item.get("symbol") or "").strip().upper()
                    ps = str(item.get("position_side") or item.get("side") or "").strip().upper()
                    if sym:
                        keys.add((sym, ps))
    except Exception:
        pass
    return keys


def _is_core_slot(core_keys: set[tuple[str, str]], symbol: str, side: str) -> bool:
    sym = str(symbol or "").strip().upper()
    sd = str(side or "").strip().upper()
    return (sym, sd) in core_keys or (sym, "") in core_keys or (sym, "BOTH") in core_keys


def _iso_to_ms(val: Any) -> int | None:
    if val is None or val == "":
        return None
    if isinstance(val, (int, float)):
        v = float(val)
        if v <= 0:
            return None
        return int(v * 1000) if v < 1e11 else int(v)
    s = str(val).strip()
    if not s:
        return None
    try:
        num = float(s)
        if num > 0:
            return int(num * 1000) if num < 1e11 else int(num)
    except ValueError:
        pass
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)
    except Exception:
        return None


def _extract_oi_metrics(oi_rows: list[dict[str, Any]] | None) -> dict[str, float | None]:
    """Zero-weight extraction of oi4h_pct / oi1h_pct / oi3h_pct / oi3h_delta from 5-bar 1h oi_hist."""
    out: dict[str, float | None] = {
        "oi4h_pct": None,
        "oi1h_pct": None,
        "oi3h_pct": None,
        "oi3h_delta": None,
    }
    if not isinstance(oi_rows, list) or len(oi_rows) < 2:
        return out
    vals = [_safe_float(r.get("sumOpenInterest")) for r in oi_rows if isinstance(r, dict)]
    vals = [v for v in vals if v > 0]
    if len(vals) < 2:
        return out
    last = vals[-1]
    first = vals[0]
    prev1 = vals[-2]
    ref3 = vals[-4] if len(vals) >= 4 else vals[0]
    out["oi4h_pct"] = ((last / first) - 1.0) * 100.0
    out["oi1h_pct"] = ((last / prev1) - 1.0) * 100.0
    out["oi3h_delta"] = last - ref3
    out["oi3h_pct"] = ((last / ref3) - 1.0) * 100.0
    return out


def _macro_ctx_get(ctx: Any, key: str, default: Any = None) -> Any:
    if ctx is None:
        return default
    if isinstance(ctx, dict):
        if key == "macro_regime" and "macro_regime" not in ctx:
            return ctx.get("regime_tag", default)
        return ctx.get(key, default)
    return getattr(ctx, key, default)


def evaluate_zero_base_reprice_gate(
    *,
    symbol: str,
    direction: str,
    bucket: str,
    entry_price: float,
    stop_price: float | None,
    mark_price: float,
    atr_1h: float,
    kl1h: list[list[Any]],
    macro_ctx: Any,
    us_equity_session: dict[str, Any] | None = None,
    origin_created_at_ms: int | None = None,
    order_update_time_ms: int | None = None,
    origin_entry_price: float | None = None,
    origin_tp1: float | None = None,
    reprice_count: int = 0,
    oi3h_pct: float | None = None,
    funding_rate: float | None = None,
    spread_bps: float | None = None,
    now_ms: int | None = None,
    candidate_entry: float | None = None,
) -> dict[str, Any]:
    """Pure zero-base anti-inertia reprice gate (Z0 + Z1 + Z3 + Z4 + Z2 soft warn).

    Runs unconditionally on ALL pending limit orders (including HEALTHY & IMMINENT).
    Any hard hit returns cancel_exhausted=True & reprice_advice='CANCEL_EXHAUSTED'.
    Z2 (OI fade) is strictly a soft warning and NEVER triggers standalone hard cancel.
    """
    is_long = str(direction or "").strip().upper() in {"LONG", "BUY"}
    dir_norm = "LONG" if is_long else "SHORT"
    now = int(now_ms if now_ms is not None else time.time() * 1000)
    atr = max(0.0, float(atr_1h or 0.0))
    ep = float(entry_price or 0.0)
    check_entry = float(candidate_entry) if (candidate_entry is not None and float(candidate_entry) > 0) else ep
    mp = float(mark_price or 0.0)

    codes: list[str] = []
    reasons: list[str] = []
    soft_warnings: list[str] = []

    # ---- Z0: US Equity Session Closed / Early Close Thin ----
    if str(bucket or "").upper() in US_EQUITY_BUCKETS and isinstance(us_equity_session, dict):
        st = str(us_equity_session.get("status") or "")
        if st in US_EQUITY_BLOCKED_STATUSES:
            codes.append("SESSION_CLOSED_THIN")
            reasons.append(f"Z0美股休市/半日薄盘({st}: {us_equity_session.get('reason', '')})")

    # ---- Z1: Original Logic Exhausted / Macro Wall Tagged Falsification ----
    raw_origin_ms = origin_created_at_ms if (origin_created_at_ms and origin_created_at_ms > 0) else (order_update_time_ms or 0)
    lookback_floor = now - 8 * 3600_000
    z1_start_ms = max(raw_origin_ms, lookback_floor) if raw_origin_ms > 0 else lookback_floor

    z1_highs: list[float] = []
    z1_lows: list[float] = []
    for k in kl1h or []:
        if not isinstance(k, (list, tuple)) or len(k) < 5:
            continue
        k_open = int(_safe_float(k[0]))
        k_close = int(_safe_float(k[6])) if len(k) > 6 and _safe_float(k[6]) > 0 else (k_open + 3600_000 - 1)
        if k_open == 0 or k_close >= z1_start_ms:
            hi = _safe_float(k[2])
            lo = _safe_float(k[3])
            if hi > 0:
                z1_highs.append(hi)
            if lo > 0:
                z1_lows.append(lo)
    if mp > 0:
        z1_highs.append(mp)
        z1_lows.append(mp)

    peak_hi = max(z1_highs) if z1_highs else 0.0
    trough_lo = min(z1_lows) if z1_lows else 0.0

    z1_triggered = False
    if origin_tp1 is not None and float(origin_tp1) > 0:
        otp1 = float(origin_tp1)
        tp_hit = (peak_hi >= otp1 - 0.15 * atr) if is_long else (trough_lo > 0 and trough_lo <= otp1 + 0.15 * atr)
        if tp_hit:
            z1_triggered = True
            codes.append("EXHAUSTED_TARGET_HIT")
            ext_val = peak_hi if is_long else trough_lo
            reasons.append(f"Z1已触原目标TP1({otp1:.6g}, 区间极值={ext_val:.6g})")

    macro_regime = str(_macro_ctx_get(macro_ctx, "macro_regime") or "")
    wall_px = _macro_ctx_get(macro_ctx, "nearest_wall_price")
    wall_px = float(wall_px) if wall_px is not None else None
    if wall_px is not None and wall_px > 0 and macro_regime != "BREAKOUT_TREND":
        wall_hit = (peak_hi >= wall_px - 0.25 * atr) if is_long else (trough_lo > 0 and trough_lo <= wall_px + 0.25 * atr)
        if wall_hit:
            z1_triggered = True
            codes.append("EXHAUSTED_WALL_TAGGED")
            ext_val = peak_hi if is_long else trough_lo
            w_type = str(_macro_ctx_get(macro_ctx, "wall_type") or "WALL")
            reasons.append(f"Z1已撞大周期主墙({w_type}@{wall_px:.6g}, 区间极值={ext_val:.6g}, regime={macro_regime})")

    # ---- Z3: True Wall Room (>= 1.8R) & True Net RR (>= 2.2R) ----
    eff_sl = float(stop_price) if (stop_price is not None and float(stop_price) > 0) else 0.0
    sl_valid = eff_sl > 0 and ((eff_sl < check_entry) if is_long else (eff_sl > check_entry))
    if not sl_valid and check_entry > 0:
        fallback_dist = 1.45 * atr if atr > 0 else check_entry * 0.015
        eff_sl = (check_entry - fallback_dist) if is_long else (check_entry + fallback_dist)

    wall_align = align_targets_to_macro_wall(
        entry=check_entry,
        sl=eff_sl,
        direction=dir_norm,
        atr_1h=atr,
        macro_ctx=macro_ctx,
        horizon="MID",
    )
    eff_room = wall_align.get("room_to_wall_r")
    eff_net_rr = float(wall_align.get("net_rr") or 0.0)
    tp1_ref = wall_align.get("tp1_ref")
    tp2_ref = wall_align.get("tp2_ref")
    if tp1_ref is not None and float(tp1_ref) > 0 and check_entry > 0 and eff_sl > 0:
        live_rr = compute_live_net_rr(
            entry_price=check_entry,
            stop_price=eff_sl,
            tp1_price=float(tp1_ref),
            tp2_price=float(tp2_ref) if tp2_ref is not None else None,
            direction=dir_norm,
            tp1_weight=float(wall_align.get("tp1_weight") or 0.35),
            funding_rate=funding_rate,
            spread_bps=spread_bps,
        )
        eff_net_rr = min(eff_net_rr, float(live_rr.get("net_rr") or 0.0))

    if (not wall_align.get("allowed")) or (eff_room is not None and float(eff_room) < 1.8) or eff_net_rr < 2.2:
        codes.append("INSUFFICIENT_WALL_ROOM")
        reasons.append(
            f"Z3墙体空间/真净RR不足(room={eff_room}R, net_rr={eff_net_rr:.2f}R, reason={wall_align.get('reject_reason') or 'NET_RR_LT_2.2'})"
        )

    # ---- Z4: Order Lineage & Anti-Inertia Hard Caps ----
    rc = int(reprice_count or 0)
    if rc >= 2:
        codes.append("REPRICE_COUNT_EXCEEDED")
        reasons.append(f"Z4调价次数触及硬顶(reprice_count={rc}>=2，须撤单归零重审)")

    cum_shift_atr = 0.0
    if origin_entry_price is not None and float(origin_entry_price) > 0 and atr > 0 and check_entry > 0:
        cum_shift_atr = abs(check_entry - float(origin_entry_price)) / atr
        if cum_shift_atr > 1.2:
            codes.append("CUM_SHIFT_EXCEEDED")
            reasons.append(f"Z4累计抬价偏离超硬顶({cum_shift_atr:.2f}×ATR>1.2×ATR)")

    lifetime_min = max(0.0, (now - raw_origin_ms) / 60000.0) if raw_origin_ms > 0 else 0.0
    if lifetime_min > 240.0:
        codes.append("ORDER_LIFETIME_EXCEEDED")
        reasons.append(f"Z4挂单总寿命超4h({lifetime_min / 60.0:.1f}h>4.0h，强制归零重审)")

    # ---- Z2: OI Soft Warning Only (NEVER standalone hard cancel) ----
    oi_thresh = -1.5 if str(bucket or "").upper() == "CRYPTO_MAJOR" else -2.0
    if oi3h_pct is not None and float(oi3h_pct) <= oi_thresh:
        soft_warnings.append("OI_FADE_WARN")
        if z1_triggered:
            reasons.append(f"叠加Z2 OI回落({float(oi3h_pct):+.2f}%<={oi_thresh:.1f}%)")

    cancel_exhausted = len(codes) > 0
    return {
        "symbol": str(symbol or "").upper(),
        "cancel_exhausted": cancel_exhausted,
        "reprice_advice": "CANCEL_EXHAUSTED" if cancel_exhausted else None,
        "codes": codes,
        "reasons": reasons,
        "soft_warnings": soft_warnings,
        "reprice_count": rc,
        "cum_shift_atr": round(cum_shift_atr, 2),
        "lifetime_min": round(lifetime_min, 1),
        "room_to_wall_r": round(float(eff_room), 2) if eff_room is not None else None,
        "net_rr": round(eff_net_rr, 2),
        "macro_regime": macro_regime or None,
        "wall_price": wall_px,
        "wall_align": wall_align,
    }


def _detect_btc_regime(btc_kl4h: list[list[Any]], breadth_up_pct: float) -> dict[str, Any]:
    if len(btc_kl4h) < 25:
        return {
            "regime": "CRYPTO_TRANSITION",
            "btc_4h_trend": "UNKNOWN",
            "btc_4h_adx": None,
            "btc_4h_bb_width_pct": None,
            "breadth_up_pct": breadth_up_pct,
        }
    _, highs, lows, closes, _ = _ohlc_from_klines(btc_kl4h)
    last_c = closes[-1]
    e20 = _ema_safe(closes, 20)
    e50 = _ema_safe(closes, 50)
    adx = compute_adx(highs, lows, closes, 14)
    bb_w, _ = compute_bollinger(closes, 20, 2.0)

    if last_c > e20 > e50:
        trend = "BULLISH"
    elif last_c < e20 < e50:
        trend = "BEARISH"
    else:
        trend = "MIXED"

    if trend == "BULLISH" and (adx is None or adx >= 22.0) and breadth_up_pct >= 55.0:
        regime = "CRYPTO_TREND_UP"
    elif trend == "BEARISH" and (adx is None or adx >= 22.0) and breadth_up_pct <= 45.0:
        regime = "CRYPTO_TREND_DOWN"
    elif (adx is not None and adx < 20.0) or trend == "MIXED":
        regime = "CRYPTO_CHOP_RANGE"
    else:
        regime = "CRYPTO_TRANSITION"

    return {
        "regime": regime,
        "btc_4h_trend": trend,
        "btc_4h_adx": round(adx, 1) if adx is not None else None,
        "btc_4h_bb_width_pct": round(bb_w, 2) if bb_w is not None else None,
        "breadth_up_pct": breadth_up_pct,
    }


def _spread_bps_from_depth(depth: dict[str, Any] | None) -> float | None:
    if not isinstance(depth, dict):
        return None
    bids = depth.get("bids") or []
    asks = depth.get("asks") or []
    if not bids or not asks:
        return None
    bb = _safe_float(bids[0][0])
    ba = _safe_float(asks[0][0])
    mid = (bb + ba) / 2.0
    if bb <= 0 or ba <= 0 or mid <= 0:
        return None
    return round((ba - bb) / mid * 10000.0, 2)


def _open_state_store_safe(settings: Settings) -> Any | None:
    """Gracefully open DeskStateStore if state_store.py exists and DB is initialized."""
    try:
        from .state_store import DeskStateStore

        db_path = settings.data_dir / "desk_state.db"
        if db_path.exists():
            return DeskStateStore(db_path)
    except Exception:
        pass
    return None


def _parse_source_from_client_id(cid: str | None) -> str | None:
    if not cid:
        return None
    up = str(cid).strip().upper()
    if up.startswith("AI_"):
        return "AI"
    if up.startswith(("UD_", "UI_", "USR_", "USER_", "EXT_")):
        return "USER"
    return None


def run_active_pulse(
    client: BinanceClient,
    settings: Settings,
    *,
    top_challengers: int = 4,
    now_utc: datetime | None = None,
    _shared_raw: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Deterministic active-trading audit engine (Apex Desk OS v7):
    1) Detects BTC 4h regime, sector benchmarks, and NYSE calendar-aware BJT session clock.
    2) Audits live positions with 1D/4H macro walls (TP_OR_BE_OUTSIDE_WALL), horizon-BE consistency,
       hyp_008 peak-lock, trailing width/early activation, funding bleed, and zero-risk pyramid readiness.
    3) Audits ALL pending LIMIT orders (including HEALTHY/IMMINENT) with zero-base anti-inertia gate
       (Z0+Z1+Z3+Z4 + Z2 OI soft warn) and passive structural reprice/swap rules.
    4) Scores market challengers using physical Hard Gates (incl. US equity holiday gate)
       + Macro Wall Intelligence Radar (soft red-card, never hard-blocking AI)
       + 3-Dimension intuitive scoring + wall-aligned true asymmetric Net RR.
    """
    if now_utc is None:
        now_dt_utc = datetime.now(timezone.utc)
    elif now_utc.tzinfo is None:
        now_dt_utc = now_utc.replace(tzinfo=timezone.utc)
    else:
        now_dt_utc = now_utc.astimezone(timezone.utc)
    now_ms = int(now_dt_utc.timestamp() * 1000)
    now_bjt = now_dt_utc.astimezone(BJT)
    session_ctx = _session_clock_context(now_bjt)

    # 1. Fetch account, live positions, open limit orders, and market scan with taxonomy context
    shared = _shared_raw or {}
    acct = shared["acct"] if "acct" in shared else client.get_futures_account()
    equity = _safe_float(acct.get("totalMarginBalance"))
    wallet_bal = _safe_float(acct.get("totalWalletBalance"))
    risk_equity = min(wallet_bal, equity) if (wallet_bal > 0 and equity > 0) else max(wallet_bal, equity)
    avail = _safe_float(acct.get("availableBalance"))

    raw_pos = shared["raw_pos"] if "raw_pos" in shared else client.get_futures_positions()
    live_positions = [p for p in raw_pos if abs(_safe_float(p.get("positionAmt"))) > 1e-12]
    open_orders = shared["open_orders"] if "open_orders" in shared else client.get_futures_open_orders()
    pending_limits = [
        o
        for o in open_orders
        if str(o.get("type", "")).upper() == "LIMIT"
        and not bool(o.get("reduceOnly"))
        and not bool(o.get("closePosition"))
    ]

    if "scan" in shared and "scan_ctx" in shared:
        scan, scan_ctx = shared["scan"], shared["scan_ctx"]
    else:
        scan, scan_ctx = MarketScanner(client, settings).scan_with_context(
            min_quote_volume=50_000_000.0,
            top_n=12,
            include_session_equity=True,
        )
    taxonomy = scan_ctx["taxonomy"]
    benchmarks = scan_ctx["benchmarks"]
    by_sym_meta: dict[str, dict[str, Any]] = scan_ctx["by_symbol_meta"]
    breadth_up_pct = float(scan_ctx["breadth"]["breadth_up_pct"])

    pos_syms = {str(p.get("symbol", "")).upper() for p in live_positions}
    ord_syms = {str(o.get("symbol", "")).upper() for o in pending_limits}

    # Build bull & bear candidate pools (include session-active equity perps)
    eq_cands = scan_ctx.get("equity_candidates") or []
    bull_pool = [
        t
        for t in (scan.clean_trends + scan.gainers + eq_cands)
        if t.change_24h_pct >= 2.0
        and t.range_24h_pct <= 40.0
        and not (t.funding_rate is not None and abs(t.funding_rate) >= 0.0005)
        and t.symbol not in pos_syms
        and not is_gold_symbol(t.symbol)
    ]
    bear_pool = [
        t
        for t in (scan.clean_trends + scan.losers + eq_cands)
        if t.change_24h_pct <= -2.5
        and t.range_24h_pct <= 28.0
        and not (t.funding_rate is not None and abs(t.funding_rate) >= 0.0005)
        and t.symbol not in pos_syms
        and not is_gold_symbol(t.symbol)
    ]

    seen_b: set[str] = set()
    uniq_bull = []
    for t in sorted(bull_pool, key=lambda x: (x.clean_score, x.quote_volume_24h), reverse=True):
        if t.symbol not in seen_b:
            seen_b.add(t.symbol)
            uniq_bull.append(t)
        if len(uniq_bull) >= 6:
            break

    seen_s: set[str] = set()
    uniq_bear = []
    for t in sorted(bear_pool, key=lambda x: (x.clean_score, x.quote_volume_24h), reverse=True):
        if t.symbol not in seen_s:
            seen_s.add(t.symbol)
            uniq_bear.append(t)
        if len(uniq_bear) >= 6:
            break

    core_anchor_syms = ("BTCUSDT", "ETHUSDT", "SOLUSDT")
    challenger_syms = {t.symbol for t in uniq_bull + uniq_bear}
    all_syms = sorted(pos_syms | ord_syms | challenger_syms | set(core_anchor_syms) | {"XAUUSDT"})

    # Concurrently fetch per-symbol klines (15m + 1h + 4h), 1d (positions), depth20 (challengers/orders), algos, OI/LSR/TOP
    def _fetch_sym(sym: str) -> tuple[str, dict[str, Any]]:
        out: dict[str, Any] = {}
        try:
            out["kl15"] = client.get_futures_klines(sym, "15m", limit=24)
        except Exception:
            out["kl15"] = []
        try:
            out["kl1h"] = client.get_futures_klines(sym, "1h", limit=60)
        except Exception:
            out["kl1h"] = []
        try:
            out["kl4h"] = client.get_futures_klines(sym, "4h", limit=60)
        except Exception:
            out["kl4h"] = []
        if sym in pos_syms:
            try:
                out["kl1d"] = client.get_futures_klines(sym, "1d", limit=35)
            except Exception:
                out["kl1d"] = []
            try:
                out["algos"] = client.get_futures_open_algo_orders(sym)
            except Exception:
                out["algos"] = []
        if sym in challenger_syms or sym in ord_syms or sym == "XAUUSDT":
            try:
                out["depth"] = client.get_futures_depth(sym, limit=20)
            except Exception:
                out["depth"] = None
        if sym in challenger_syms or sym in ord_syms or sym in core_anchor_syms:
            try:
                oi = client.get_futures_oi_hist(sym, "1h", 5)
                oi_m = _extract_oi_metrics(oi)
                for _k, _v in oi_m.items():
                    if _v is not None:
                        out[_k] = _v
            except Exception:
                pass
            try:
                ls = client.get_futures_long_short_ratio(sym, "1h", 1)
                if ls:
                    out["lsr"] = _safe_float(ls[-1].get("longShortRatio"))
            except Exception:
                pass
            try:
                tp = client.get_futures_top_position_ratio(sym, "1h", 1)
                if tp:
                    out["top"] = _safe_float(tp[-1].get("longShortRatio"))
            except Exception:
                pass
        return sym, out

    sym_data: dict[str, dict[str, Any]] = {}
    with ThreadPoolExecutor(max_workers=6) as pool:
        for sym, d in pool.map(_fetch_sym, all_syms):
            sym_data[sym] = d

    regime_info = _detect_btc_regime(sym_data.get("BTCUSDT", {}).get("kl4h", []), breadth_up_pct)
    # Warm/read BTCUSDT 1D/4H macro structure via low-weight cache (0W on hot cache)
    try:
        _btc_d = sym_data.get("BTCUSDT", {})
        _btc_kl1h = _btc_d.get("kl1h", [])
        _btc_kl4h = _btc_d.get("kl4h", [])
        _, _, _, _btc_c1, _ = _ohlc_from_klines(_btc_kl1h)
        _btc_px = _btc_c1[-1] if _btc_c1 else 0.0
        _btc_atr = _atr_safe(_btc_kl1h)
        if _btc_px > 0 and _btc_atr > 0:
            _btc_dir = "SHORT" if regime_info.get("btc_4h_trend") == "BEARISH" else "LONG"
            _btc_sl = _btc_px - 1.5 * _btc_atr if _btc_dir == "LONG" else _btc_px + 1.5 * _btc_atr
            _btc_macro = get_macro_structure_cached(
                client,
                settings,
                symbol="BTCUSDT",
                direction=_btc_dir,
                entry_price=_btc_px,
                stop_price=_btc_sl,
                mark_price=_btc_px,
                atr_1h=_btc_atr,
                kl1h=_btc_kl1h,
                kl4h=_btc_kl4h,
                kl1d=_btc_d.get("kl1d"),
                adx_4h=regime_info.get("btc_4h_adx"),
                now_ms=now_ms,
            )
            regime_info["btc_macro_regime"] = _btc_macro.macro_regime
            regime_info["btc_nearest_wall"] = (
                round(_btc_macro.nearest_wall_price, 2) if _btc_macro.nearest_wall_price is not None else None
            )
            regime_info["btc_wall_type"] = _btc_macro.wall_type
    except Exception:
        pass
    action_queue: list[dict[str, Any]] = []

    # 2. Audit live positions (with 1D/4H macro wall check, horizon-BE consistency, hyp_008 peak lock, trailing width/early check, funding bleed, pyramid ready)
    pos_reports: list[dict[str, Any]] = []
    # Track un-BE open directions per taxonomy bucket for Gate #4
    unbe_bucket_counts: dict[tuple[str, str], int] = {}

    # Load persisted BE guards, order lineage, & core positions (zero API weight)
    be_guards_map: dict[tuple[str, str], dict[str, Any]] = {}
    order_lineage_map: dict[tuple[str, int], dict[str, Any]] = {}
    try:
        from .state_store import default_state_store
        _st = default_state_store(settings.data_dir)
        for _g in _st.list_position_guards(active_only=True):
            _ks = (str(_g.get("symbol") or "").upper(), str(_g.get("position_side") or "").upper())
            be_guards_map[_ks] = _g
        if hasattr(_st, "list_order_tags"):
            for _tag in _st.list_order_tags(limit=500) or []:
                _tsym = str(_tag.get("symbol") or "").upper()
                _toid = int(_tag.get("order_id") or 0)
                _tmeta = _tag.get("meta") if isinstance(_tag.get("meta"), dict) else {}
                if _tsym and _toid > 0 and _tmeta:
                    order_lineage_map[(_tsym, _toid)] = dict(_tmeta)
        if hasattr(_st, "list_active_oco_groups"):
            for _grp in _st.list_active_oco_groups() or []:
                for _cand in _grp.get("candidates") or []:
                    if not isinstance(_cand, dict):
                        continue
                    _csym = str(_cand.get("symbol") or "").upper()
                    _coid = int(_cand.get("order_id") or 0)
                    if not _csym or _coid <= 0:
                        continue
                    _prev = order_lineage_map.get((_csym, _coid), {})
                    _merged = dict(_prev)
                    for _lk in ("origin_order_id", "origin_entry_price", "origin_created_at", "origin_tp1", "last_reprice_at"):
                        if _cand.get(_lk) is not None and _merged.get(_lk) is None:
                            _merged[_lk] = _cand.get(_lk)
                    _merged["reprice_count"] = max(
                        int(_prev.get("reprice_count") or 0),
                        int(_cand.get("reprice_count") or 0),
                    )
                    _cand_sl = _cand.get("sl") if _cand.get("sl") is not None else _cand.get("stop_loss")
                    if _cand_sl is not None and _merged.get("stop_loss") is None:
                        _merged["stop_loss"] = _cand_sl
                    if _cand.get("tp1") is not None and _merged.get("origin_tp1") is None:
                        _merged["origin_tp1"] = _cand.get("tp1")
                    order_lineage_map[(_csym, _coid)] = _merged
    except Exception:
        pass
    try:
        _cg_path = settings.data_dir / "cockpit_guards.json"
        if _cg_path.exists():
            _cg_raw = json.loads(_cg_path.read_text(encoding="utf-8"))
            if isinstance(_cg_raw, dict):
                for _g in _cg_raw.values():
                    if isinstance(_g, dict):
                        _ks = (str(_g.get("symbol") or "").upper(), str(_g.get("position_side") or "").upper())
                        be_guards_map.setdefault(_ks, _g)
    except Exception:
        pass
    core_slot_keys = _load_core_position_keys(settings.data_dir)

    from .sizing import infer_horizon_profile

    for p in live_positions:
        sym = str(p.get("symbol", "")).upper()
        amt = _safe_float(p.get("positionAmt"))
        side = "LONG" if amt > 0 else "SHORT"
        qty = abs(amt)
        entry = _safe_float(p.get("entryPrice"))
        mark = _safe_float(p.get("markPrice"))
        upnl = _safe_float(p.get("unRealizedProfit"))
        notional = qty * (mark if mark > 0 else entry)

        bucket, bucket_meta = classify_symbol(sym, taxonomy=taxonomy)
        min_trail_cb_floor = float(bucket_meta.get("min_trail_cb_pct", 2.0) or 2.0)
        sym_meta = by_sym_meta.get(sym, {})
        fr = sym_meta.get("funding_rate")

        d = sym_data.get(sym, {})
        kl15 = d.get("kl15", [])
        kl1h = d.get("kl1h", [])
        kl4h = d.get("kl4h", [])
        kl1d = d.get("kl1d", [])

        _, _, _, c15, _ = _ohlc_from_klines(kl15)
        _, _, _, c1, _ = _ohlc_from_klines(kl1h)
        _, h4, l4, c4, _ = _ohlc_from_klines(kl4h)
        _, h1d, l1d, c1d, _ = _ohlc_from_klines(kl1d)

        atr1h = _atr_safe(kl1h)
        atr1h_pct = (atr1h / mark * 100.0) if (atr1h > 0 and mark > 0) else 0.0
        e15 = _ema_safe(c15, 20)
        e1 = _ema_safe(c1, 20)
        rsi15 = _rsi_safe(c15)

        closing_side = "SELL" if amt > 0 else "BUY"
        sls: list[float] = []
        tp1s: list[float] = []
        tp2s: list[float] = []
        trails: list[dict[str, float]] = []
        for a in d.get("algos", []):
            otype = str(a.get("orderType") or a.get("type") or "").upper()
            oside = str(a.get("side") or "").upper()
            ops = str(a.get("positionSide") or "BOTH").upper()
            if oside != closing_side or (ops in {"LONG", "SHORT"} and ops != side):
                continue
            if otype == "TRAILING_STOP_MARKET":
                act = _safe_float(a.get("activatePrice") or a.get("activationPrice"))
                cb = _safe_float(a.get("callbackRate") or a.get("priceRate"))
                trails.append({"activate_price": act, "callback_rate": cb})
                continue
            trig = _safe_float(a.get("triggerPrice") or a.get("stopPrice"))
            if trig <= 0:
                continue
            if otype in {"STOP_MARKET", "STOP"}:
                sls.append(trig)
            elif otype in {"TAKE_PROFIT_MARKET", "TAKE_PROFIT"}:
                if bool(a.get("closePosition")):
                    tp2s.append(trig)
                else:
                    tp1s.append(trig)

        eff_sl = (max(sls) if side == "LONG" else min(sls)) if sls else None
        eff_tp1 = (min(tp1s) if side == "LONG" else max(tp1s)) if tp1s else None
        eff_tp2 = (max(tp2s) if side == "LONG" else min(tp2s)) if tp2s else None
        be_locked = bool(
            eff_sl is not None
            and entry > 0
            and ((side == "LONG" and eff_sl >= entry) or (side == "SHORT" and eff_sl <= entry))
        )
        if not be_locked:
            unbe_bucket_counts[(bucket, side)] = unbe_bucket_counts.get((bucket, side), 0) + 1

        guard_row = be_guards_map.get((sym, side))
        pol_dict = guard_row.get("policy") if (guard_row and isinstance(guard_row.get("policy"), dict)) else None
        pol_stage = str((pol_dict or {}).get("stage") or (guard_row or {}).get("stage") or "").upper()
        pol_ver = str((pol_dict or {}).get("policy_version") or (guard_row or {}).get("policy_version") or "").lower()
        orig_sl = _safe_float((pol_dict or {}).get("initial_sl"))
        unit_r_px = abs(entry - eff_sl) if (eff_sl is not None and not be_locked and abs(entry - eff_sl) > 0) else (1.5 * atr1h)
        orig_unit_r_px = abs(entry - orig_sl) if (orig_sl > 0 and entry > 0) else unit_r_px
        sl_ratcheted = pol_stage in {"HALF_RISK", "BE", "CHANDELIER"}

        # Compute 1D/4H macro wall context for this live position (single-source cache)
        pos_macro_ctx = None
        if entry > 0:
            try:
                _macro_sl = (
                    orig_sl
                    if orig_sl > 0
                    else (
                        eff_sl
                        if (eff_sl is not None and not be_locked)
                        else (entry - 1.5 * atr1h if side == "LONG" else entry + 1.5 * atr1h)
                    )
                )
                pos_macro_ctx = get_macro_structure_cached(
                    client,
                    settings,
                    symbol=sym,
                    direction=side,
                    entry_price=entry,
                    stop_price=_macro_sl,
                    mark_price=mark if mark > 0 else entry,
                    atr_1h=atr1h,
                    kl1h=kl1h,
                    kl4h=kl4h,
                    kl1d=kl1d,
                    adx_4h=_adx_safe(kl4h),
                    now_ms=now_ms,
                )
            except Exception:
                pos_macro_ctx = None

        horizon_code, horizon_meta = infer_horizon_profile(
            entry_price=entry,
            target_price=eff_tp2 or eff_tp1,
            atr_1h=atr1h,
            is_core_slot=_is_core_slot(core_slot_keys, sym, side),
            macro_regime=pos_macro_ctx.macro_regime if pos_macro_ctx is not None else None,
        )
        horizon_label = str(horizon_meta.get("label") or horizon_code)

        dist_sl_atr = abs(mark - eff_sl) / atr1h if (eff_sl and atr1h > 0) else None
        fav_move = (mark - entry) if side == "LONG" else (entry - mark)
        fav_atr = (fav_move / atr1h) if (atr1h > 0 and entry > 0) else 0.0
        est_r = (fav_move / unit_r_px) if unit_r_px > 0 else 0.0

        flags: list[str] = []

        # Alert 1: Hard SL & BE proximity
        if eff_sl is None:
            flags.append("CRITICAL_NO_SL")
            action_queue.append(
                {"priority": "P0", "type": "POSITION", "symbol": sym, "action": "补挂云端硬止损", "reason": "实盘无硬止损"}
            )
        elif be_locked and dist_sl_atr is not None:
            be_thresh = 1.15 if session_ctx["is_us_gate2"] else 0.90
            weakening = (side == "LONG" and mark < e15) or (side == "SHORT" and mark > e15)
            if dist_sl_atr <= be_thresh and (weakening or session_ctx["is_us_gate2"]):
                flags.append("NEAR_BE_STOP")
                action_queue.append(
                    {
                        "priority": "P1",
                        "type": "POSITION",
                        "symbol": sym,
                        "action": "复核浮盈回吐/保本距是否落入插针射程",
                        "reason": f"已保本仓距止损 {eff_sl} 仅 {dist_sl_atr:.2f}×1h ATR (15mE20={e15:.4g})",
                    }
                )
        elif (not be_locked) and dist_sl_atr is not None and dist_sl_atr <= 1.0:
            flags.append("NEAR_HARD_SL")
            action_queue.append(
                {
                    "priority": "P1",
                    "type": "POSITION",
                    "symbol": sym,
                    "action": "关注硬损风险",
                    "reason": f"未保本仓距硬损 {eff_sl} 仅 {dist_sl_atr:.2f}×1h ATR",
                }
            )

        # Alert 1b: Horizon vs BE-trigger dual-anchor consistency audit (both R-multiple AND 1h ATR)
        # Always measure against original initial_sl (not ratcheted HALF_RISK SL) to prevent false alarms.
        g_be_trig = 0.0
        if guard_row:
            g_be_trig = _safe_float(guard_row.get("be_trigger"))
            if g_be_trig <= 0 and pol_dict:
                g_be_trig = _safe_float(pol_dict.get("be_trigger"))

        if horizon_code in {"SHORT", "MID", "LONG"} and entry > 0 and guard_row and not be_locked:
            min_be_r = float(horizon_meta.get("min_be_trigger_r", 1.5) or 1.5)
            min_be_atr = float(horizon_meta.get("min_be_trigger_atr", 2.2) or 2.2)
            # M2_Champ 365d backtest empirically sets LONG BE at max(1.6R, 2.5*ATR)
            if pol_ver.startswith("m2_champ"):
                if horizon_code == "LONG":
                    min_be_r = min(min_be_r, 1.6)
                    min_be_atr = min(min_be_atr, 2.5)
                elif horizon_code == "MID":
                    min_be_r = min(min_be_r, 1.5)
                    min_be_atr = min(min_be_atr, 2.2)
            if g_be_trig > 0:
                be_trig_move = (g_be_trig - entry) if side == "LONG" else (entry - g_be_trig)
                be_trig_r = (be_trig_move / orig_unit_r_px) if orig_unit_r_px > 0 else None
                be_trig_atr = (be_trig_move / atr1h) if atr1h > 0 else None
                too_early_r = (be_trig_r is not None) and (0 < be_trig_r < min_be_r * 0.92)
                too_early_atr = (be_trig_atr is not None) and (0 < be_trig_atr < min_be_atr * 0.92)
                if too_early_r or too_early_atr:
                    flags.append("HORIZON_BE_MISMATCH")
                    r_desc = f"{be_trig_r:.2f}R(<{min_be_r:.1f}R)" if be_trig_r is not None else "-"
                    atr_desc = f"{be_trig_atr:.2f}×ATR(<{min_be_atr:.1f}×ATR)" if be_trig_atr is not None else "-"
                    action_queue.append(
                        {
                            "priority": "P1",
                            "type": "POSITION",
                            "symbol": sym,
                            "action": f"放宽{horizon_label}保本触发位（至少 >=max({min_be_r:.1f}R, {min_be_atr:.1f}×1hATR)），防过早保本洗出",
                            "reason": f"{horizon_label}保本触发({g_be_trig})过早：{r_desc} / {atr_desc}",
                        }
                    )

        # Alert 1d: TP_OR_BE_OUTSIDE_WALL (P1) — TP1/trim_price or un-BE trigger lies beyond 1D/4H macro wall_inner_cap
        if (
            pos_macro_ctx is not None
            and pos_macro_ctx.nearest_wall_price is not None
            and pos_macro_ctx.wall_inner_cap is not None
            and pos_macro_ctx.macro_regime != "BREAKOUT_TREND"
            and entry > 0
        ):
            _inner_cap = float(pos_macro_ctx.wall_inner_cap)
            _wall_px = float(pos_macro_ctx.nearest_wall_price)
            _is_long = side == "LONG"
            _trim_px = _safe_float((pol_dict or {}).get("trim_price"))
            _pol_stage_up = str((pol_dict or {}).get("stage") or "").upper()
            _trim_filled = bool((pol_dict or {}).get("trim_filled")) or _pol_stage_up == "CHANDELIER"
            _be_out = (not be_locked) and g_be_trig > 0 and ((g_be_trig > _inner_cap) if _is_long else (g_be_trig < _inner_cap))
            _tp1_out = eff_tp1 is not None and eff_tp1 > 0 and ((eff_tp1 > _inner_cap) if _is_long else (eff_tp1 < _inner_cap))
            _trim_out = (not _trim_filled) and _trim_px > 0 and ((_trim_px > _inner_cap) if _is_long else (_trim_px < _inner_cap))
            if _be_out or _tp1_out or _trim_out:
                flags.append("TP_OR_BE_OUTSIDE_WALL")
                _offenders: list[str] = []
                if _be_out:
                    _offenders.append(f"BE触发({g_be_trig:.6g})")
                if _tp1_out and eff_tp1 is not None:
                    _offenders.append(f"云端TP1({eff_tp1:.6g})")
                if _trim_out:
                    _offenders.append(f"策略trim({ _trim_px:.6g})")
                _cmp = "<=" if _is_long else ">="
                _min_safe_be = (entry + 1.5 * orig_unit_r_px) if _is_long else (entry - 1.5 * orig_unit_r_px)
                if _tp1_out or _trim_out:
                    _be_note = "；严禁压低BE至<1.5R（保本触发须维持>=1.5R，窄箱内改用墙内主动减仓降险）" if _be_out else ""
                    _act_txt = f"将TP1/减仓价压回大周期墙内({_cmp}{_inner_cap:.6g}){_be_note}"
                    _prio = "P1"
                else:
                    _act_txt = (
                        f"已减仓/TP1位于墙内，仅剩BE触发({g_be_trig:.6g})在墙外：严禁压低BE至<1.5R({_min_safe_be:.6g})，"
                        "留意墙前承压或等待放量突破"
                    )
                    _prio = "P2"
                action_queue.append(
                    {
                        "priority": _prio,
                        "type": "POSITION",
                        "symbol": sym,
                        "flag": "TP_OR_BE_OUTSIDE_WALL",
                        "suggested_tp1": round(_inner_cap, 6),
                        "min_safe_be_price": round(_min_safe_be, 6),
                        "action": _act_txt,
                        "reason": (
                            f"{' / '.join(_offenders)} 落在大周期墙 {pos_macro_ctx.wall_type}({_wall_px:.6g}) 内沿({_inner_cap:.6g})之外 "
                            f"[{pos_macro_ctx.macro_regime}, room={pos_macro_ctx.room_to_wall_r:.2f}R]"
                            if pos_macro_ctx.room_to_wall_r is not None
                            else f"{' / '.join(_offenders)} 落在大周期墙 {pos_macro_ctx.wall_type}({_wall_px:.6g}) 内沿({_inner_cap:.6g})之外 [{pos_macro_ctx.macro_regime}]"
                        ),
                    }
                )

        # Alert 1c: GOLD_MACRO tight initial SL (<1.0% -> 22% fee drag & 44% whipsaw empirically)
        # Skip once M2_Champ has legitimately ratcheted SL tighter into HALF_RISK / BE / CHANDELIER.
        if bucket == "GOLD_MACRO" and eff_sl is not None and not be_locked and not sl_ratcheted and entry > 0:
            check_sl = orig_sl if orig_sl > 0 else eff_sl
            gold_sl_pct = abs(entry - check_sl) / entry * 100.0
            if gold_sl_pct < 1.0:
                flags.append("GOLD_TIGHT_SL")
                action_queue.append(
                    {
                        "priority": "P1",
                        "type": "POSITION",
                        "symbol": sym,
                        "action": "核查黄金止损宽度（<1.0% 摩擦吞 22% 1R 且扫洗率 44%，建议改用 >=1.0% 结构损）",
                        "reason": f"GOLD_MACRO 持仓初始止损 {check_sl} 距入场 {entry} 仅 {gold_sl_pct:.2f}% (< 1.00%)",
                    }
                )

        # Alert 2: Anti-ANT Trailing width & premature activation audit + P0 M2_Champ collision check
        is_active_m2 = bool(
            pol_dict is not None
            and pol_stage != "CLOSED"
            and (pol_ver.startswith("m2_champ") or pol_stage in {"INIT", "HALF_RISK", "BE", "CHANDELIER"})
        )
        if is_active_m2 and trails:
            flags.append("M2_CLOUD_TRAILING_CONFLICT")
            action_queue.append(
                {
                    "priority": "P0",
                    "type": "POSITION",
                    "symbol": sym,
                    "flag": "M2_CLOUD_TRAILING_CONFLICT",
                    "action": "立即撤销云端 TRAILING_STOP_MARKET（活跃 M2_Champ 策略严禁与云端追踪单同仓并存）",
                    "reason": (
                        f"活跃 M2_Champ({pol_stage or 'ACTIVE'}) 与 {len(trails)} 笔云端 TRAILING_STOP_MARKET 同仓冲突，"
                        "存在提前扫出/双脑抢跑风险"
                    ),
                }
            )
        k1_mult = 1.65 if bucket in {"SEMI_AI", "US_MEGA_TECH"} else (1.50 if bucket == "GOLD_MACRO" else 1.35)
        slip_pad_pct = 0.35 if bucket in {"SEMI_AI", "US_MEGA_TECH"} else (0.15 if bucket == "GOLD_MACRO" else 0.25)
        req_cb_min = round(max(min_trail_cb_floor, k1_mult * atr1h_pct + slip_pad_pct), 2) if atr1h_pct > 0 else min_trail_cb_floor
        for tr in trails:
            act_px = tr["activate_price"]
            cb_val = tr["callback_rate"]
            if eff_tp1 and act_px > 0:
                early = (side == "LONG" and act_px < eff_tp1 * 0.999) or (side == "SHORT" and act_px > eff_tp1 * 1.001)
                if early and "TRAIL_EARLY_BEFORE_TP1" not in flags:
                    flags.append("TRAIL_EARLY_BEFORE_TP1")
                    action_queue.append(
                        {
                            "priority": "P1",
                            "type": "POSITION",
                            "symbol": sym,
                            "action": "修正追踪激活价至不早于 TP1（防 ANT 同款提前扫出）",
                            "reason": f"追踪激活价 {act_px} 早于 TP1({eff_tp1})",
                        }
                    )
            if cb_val > 0 and cb_val < req_cb_min * 0.95 and "TRAIL_TOO_TIGHT" not in flags:
                flags.append("TRAIL_TOO_TIGHT")
                action_queue.append(
                    {
                        "priority": "P1",
                        "type": "POSITION",
                        "symbol": sym,
                        "action": "加宽追踪回调幅度避开 1h ATR 噪点",
                        "reason": f"当前追踪回调 {cb_val:.1f}% < 建议下限 {req_cb_min:.1f}% (1h ATR={atr1h_pct:.2f}%, 板块底线 {min_trail_cb_floor:.1f}%)",
                    }
                )

        # Alert 3: hyp_008 4h/1d strong resistance/support peak-lock zone
        major_hurdle: float | None = None
        hurdle_label = ""
        if upnl > 0 and (fav_atr >= 1.8 or est_r >= 2.0) and mark > 0 and atr1h > 0:
            hurdles: list[tuple[str, float]] = []
            if len(h1d) >= 15:
                if side == "LONG":
                    hurdles.append(("30d高点", max(h1d[-30:])))
                else:
                    hurdles.append(("30d低点", min(l1d[-30:])))
            if len(c1d) >= 20:
                d_e20 = _ema_safe(c1d, 20)
                if (side == "LONG" and d_e20 > mark) or (side == "SHORT" and d_e20 < mark):
                    hurdles.append(("1dE20", d_e20))
            if len(h4) >= 15:
                s4, r4 = detect_swing_levels(h4, l4, mark, left=3, right=3, max_levels=1)
                if side == "LONG" and r4:
                    hurdles.append(("4h前高", r4[0]))
                elif side == "SHORT" and s4:
                    hurdles.append(("4h前低", s4[0]))
                e50_4h = _ema_safe(c4, 50)
                if (side == "LONG" and e50_4h > mark) or (side == "SHORT" and e50_4h < mark):
                    hurdles.append(("4hE50", e50_4h))

            nearest_dist_atr = 999.0
            for lbl, lvl in hurdles:
                if lvl <= 0:
                    continue
                dist = (lvl - mark) if side == "LONG" else (mark - lvl)
                if -0.25 * atr1h <= dist <= 0.85 * atr1h:
                    d_atr = abs(dist) / atr1h
                    if d_atr < nearest_dist_atr:
                        nearest_dist_atr = d_atr
                        major_hurdle = lvl
                        hurdle_label = lbl

            stalling = (side == "LONG" and rsi15 >= 70.0) or (side == "SHORT" and rsi15 <= 30.0)
            if major_hurdle is not None and stalling:
                flags.append("HYP008_PEAK_LOCK_ZONE")
                action_queue.append(
                    {
                        "priority": "P1",
                        "type": "POSITION",
                        "symbol": sym,
                        "action": "评估强阻内侧 25%-30% Maker 锁峰（禁收紧全仓 SL，留宽追踪吃突破尾）",
                        "reason": f"浮盈约 +{est_r:.1f}R，逼近 {hurdle_label}({major_hurdle:.4g}) 仅 {nearest_dist_atr:.2f}×ATR 且 RSI15={rsi15:.0f}",
                    }
                )

        # Alert 4: Funding carry bleed check
        daily_funding_bleed = 0.0
        if fr is not None and notional > 0:
            dir_sign = 1.0 if side == "LONG" else -1.0
            daily_funding_bleed = round(max(0.0, dir_sign * notional * float(fr) * 3.0), 4)
            bleed_thresh = max(0.15, (risk_equity or equity) * 0.0025)
            if daily_funding_bleed >= bleed_thresh:
                flags.append("FUNDING_BLEED_HIGH")
                prio = "P1" if daily_funding_bleed >= max(0.35, (risk_equity or equity) * 0.005) else "P2"
                action_queue.append(
                    {
                        "priority": prio,
                        "type": "POSITION",
                        "symbol": sym,
                        "action": "核查资金费燃烧速度（必要时收缩持仓周期）",
                        "reason": f"名义 ${notional:.0f} × 费率 {fr*100:+.4f}% → 预计逆向资金费 -{daily_funding_bleed:.2f} U/日",
                    }
                )

        # Alert 5: Zero-risk pyramiding readiness (BE-locked + >= +1.8R + trend intact + pullback near E20)
        pyramid_ready = False
        if be_locked and upnl > 0 and est_r >= 1.8 and atr1h > 0 and e1 > 0:
            trend_intact = (side == "LONG" and mark > e1) or (side == "SHORT" and mark < e1)
            dist_e20_atr = abs(mark - e1) / atr1h
            if trend_intact and dist_e20_atr <= 0.85:
                pyramid_ready = True
                flags.append("ZERO_RISK_PYRAMID_READY")
                action_queue.append(
                    {
                        "priority": "P2",
                        "type": "POSITION",
                        "symbol": sym,
                        "action": "评估零本金风险盈利滚仓（先移损至 S_new 再用 calc_zero_risk_pyramid_qty 测算 Q2）",
                        "reason": f"已保本浮盈约 +{est_r:.1f}R (+{upnl:.2f}U)，顺势回踩 1hE20({e1:.4g}) 仅 {dist_e20_atr:.2f}×ATR",
                    }
                )

        pos_reports.append(
            {
                "symbol": sym,
                "bucket": bucket,
                "horizon": horizon_code,
                "horizon_label": horizon_label,
                "side": side,
                "qty": qty,
                "entry": entry,
                "mark": mark,
                "notional_usdt": round(notional, 2),
                "upnl": round(upnl, 2),
                "est_r": round(est_r, 2),
                "sl": eff_sl,
                "tp1": eff_tp1,
                "tp2": eff_tp2,
                "be_locked": be_locked,
                "dist_sl_atr": round(dist_sl_atr, 2) if dist_sl_atr is not None else None,
                "req_trail_cb_min": req_cb_min,
                "daily_funding_bleed_usdt": daily_funding_bleed,
                "pyramid_ready": pyramid_ready,
                "ema15": round(e15, 5),
                "ema1h": round(e1, 5),
                "rsi15": round(rsi15, 1),
                "atr1h": round(atr1h, 5),
                "macro_regime": pos_macro_ctx.macro_regime if pos_macro_ctx is not None else None,
                "wall_type": pos_macro_ctx.wall_type if pos_macro_ctx is not None else None,
                "nearest_wall_price": round(pos_macro_ctx.nearest_wall_price, 6) if (pos_macro_ctx is not None and pos_macro_ctx.nearest_wall_price is not None) else None,
                "wall_inner_cap": round(pos_macro_ctx.wall_inner_cap, 6) if (pos_macro_ctx is not None and pos_macro_ctx.wall_inner_cap is not None) else None,
                "room_to_wall_r": round(pos_macro_ctx.room_to_wall_r, 2) if (pos_macro_ctx is not None and pos_macro_ctx.room_to_wall_r is not None) else None,
                "flags": flags,
            }
        )

    # 3. Score fresh market challengers (Restrained 5 Hard Gates + 3 Intuitive Dimensions)
    def _score_challenger(ticker: Any, direction: str) -> dict[str, Any] | None:
        sym = ticker.symbol
        d = sym_data.get(sym, {})
        kl1h = d.get("kl1h", [])
        kl15 = d.get("kl15", [])
        kl4h = d.get("kl4h", [])
        if len(kl1h) < 30:
            return None

        _, h1, l1, c1, _ = _ohlc_from_klines(kl1h)
        _, _, _, c15, _ = _ohlc_from_klines(kl15)
        _, h4, l4, c4, _ = _ohlc_from_klines(kl4h)

        px = c1[-1]
        if px <= 0:
            return None

        e20 = _ema_safe(c1, 20)
        e50 = _ema_safe(c1, 50)
        atr1h = _atr_safe(kl1h)
        if atr1h <= 0:
            return None

        rsi15 = _rsi_safe(c15) if c15 else 50.0
        rsi1h = _rsi_safe(c1)
        bucket, bucket_meta = classify_symbol(sym, taxonomy=taxonomy)
        sym_meta = by_sym_meta.get(sym, {})
        rs_vs_bench = float(sym_meta.get("rs_vs_bench_pct", ticker.rs_vs_btc_pct))
        max_unbe = int(bucket_meta.get("max_unbe_same_dir", 1) or 1)
        spread_bps = _spread_bps_from_depth(d.get("depth"))

        # 4h trend posture
        h4_trend = "MIXED"
        if len(c4) >= 25:
            e20_4h = _ema_safe(c4, 20)
            e50_4h = _ema_safe(c4, 50)
            if c4[-1] > e20_4h > e50_4h:
                h4_trend = "BULLISH"
            elif c4[-1] < e20_4h < e50_4h:
                h4_trend = "BEARISH"

        # Suggested structural entry (passive side near 1h E20), SL (>=1.4x ATR1h), TP1/TP2
        sug_entry = round(min(px * 0.999, e20) if direction == "LONG" else max(px * 1.001, e20), 5)
        sl_mult = 1.55 if (session_ctx["is_asia_fakeout_window"] or bucket in {"SEMI_AI", "US_MEGA_TECH"}) else 1.40
        sug_sl = round(sug_entry - sl_mult * atr1h, 5) if direction == "LONG" else round(sug_entry + sl_mult * atr1h, 5)

        hi24, lo24 = max(h1[-24:]), min(l1[-24:])
        # Single-source 1D/4H macro wall alignment (replaces fake 1.8xSL / 3.2xSL Net RR)
        ch_macro_ctx = None
        try:
            ch_macro_ctx = get_macro_structure_cached(
                client,
                settings,
                symbol=sym,
                direction=direction,
                entry_price=sug_entry,
                stop_price=sug_sl,
                mark_price=px,
                atr_1h=atr1h,
                kl1h=kl1h,
                kl4h=kl4h,
                kl1d=d.get("kl1d"),
                adx_4h=_adx_safe(kl4h),
                now_ms=now_ms,
            )
        except Exception:
            ch_macro_ctx = None

        wall_align = align_targets_to_macro_wall(
            entry=sug_entry,
            sl=sug_sl,
            direction=direction,
            atr_1h=atr1h,
            macro_ctx=ch_macro_ctx,
            horizon="MID",
        )
        tp1_ref = round(float(wall_align["tp1_ref"]), 5) if wall_align.get("tp1_ref") else 0.0
        tp2_ref = round(float(wall_align["tp2_ref"]), 5) if wall_align.get("tp2_ref") else tp1_ref
        tp1_weight = float(wall_align.get("tp1_weight") or (0.30 if (risk_equity or equity) < 300.0 else 0.35))

        rr_info = compute_live_net_rr(
            entry_price=sug_entry,
            stop_price=sug_sl,
            tp1_price=tp1_ref,
            tp2_price=tp2_ref,
            direction=direction,
            tp1_weight=tp1_weight,
            funding_rate=ticker.funding_rate,
            expected_hold_hours=24.0,
            spread_bps=spread_bps,
        )
        # Ensure live net_rr is never more optimistic than wall_align's capped net_rr
        if wall_align.get("net_rr") is not None:
            rr_info["net_rr"] = round(min(float(rr_info["net_rr"]), float(wall_align["net_rr"])), 2)

        # ---- Physical & Portfolio Hard Gates ONLY (zero mechanical direction/EMA censorship) ----
        # Direction, mean-reversion, bear-rally shorting, and crowding bets belong 100% to the AI brain.
        gate_failures: list[str] = []
        context_notes: list[str] = []

        # Gate 0 (Physical): US Equity Holiday / Weekend / Early-Close Thin Session Gate
        us_blocked = bool(session_ctx.get("is_us_equity_blocked")) and bucket in US_EQUITY_BUCKETS
        if us_blocked:
            _us_st = str(session_ctx.get("us_equity_status") or "")
            _us_rsn = str((session_ctx.get("us_equity_session") or {}).get("reason") or _us_st)
            gate_failures.append(f"美股休市/半日薄盘拦截({_us_st}: {_us_rsn})")

        # Context Notes (Pure objective posture, NEVER blocks AI discretion)
        aligned_1h = (e20 > e50 and px >= e50) if direction == "LONG" else (e20 < e50 and px <= e50)
        if not aligned_1h:
            context_notes.append("1h均线未顺排")
        if direction == "LONG" and h4_trend == "BEARISH":
            context_notes.append("4h空头结构")
        elif direction == "SHORT" and h4_trend == "BULLISH":
            context_notes.append("4h多头结构")
        if direction == "LONG" and ticker.range_pos_pct > 90.0 and rsi1h > 72.0:
            context_notes.append(f"24h高位({ticker.range_pos_pct:.0f}%/RSI{rsi1h:.0f})")
        if direction == "SHORT" and ticker.range_pos_pct < 10.0 and rsi1h < 28.0:
            context_notes.append(f"24h低位({ticker.range_pos_pct:.0f}%/RSI{rsi1h:.0f})")

        # Gate 1 (Physical Liquidity): Spread too wide
        if spread_bps is not None and spread_bps > 3.5:
            gate_failures.append(f"盘口点差过宽({spread_bps}bps)")
        if ticker.funding_rate is not None and abs(ticker.funding_rate) >= 0.0005:
            context_notes.append(f"高费率({ticker.funding_rate*100:+.3f}%)")

        # Gate 2 (Physical Portfolio): Same-bucket un-BE slot de-duplication
        if unbe_bucket_counts.get((bucket, direction), 0) >= max_unbe:
            gate_failures.append(f"同板块({bucket})已有未保本{direction}仓")

        # Macro Wall Context (Plan A Soft Red-Card — objective distance, never hard-blocks AI)
        _ch_regime = ch_macro_ctx.macro_regime if ch_macro_ctx is not None else "BREAKOUT_TREND"
        _ch_room = wall_align.get("room_to_wall_r")
        _ch_wall_px = ch_macro_ctx.nearest_wall_price if ch_macro_ctx is not None else None
        _ch_wall_type = ch_macro_ctx.wall_type if ch_macro_ctx is not None else "OPEN_SKY"
        _max_viable = wall_align.get("max_viable_entry")
        if rr_info["fee_drag_pct"] > 15.0:
            gate_failures.append(f"手续费磨损超红线({rr_info['fee_drag_pct']}%>15%)")

        # Radar 6 (Plan A Soft Red-Card): Macro Wall Intelligence (never hard-blocks AI; surfaced explicitly)
        _wall_warn_triggered = (
            (not wall_align.get("allowed"))
            or _ch_regime == "AT_WALL_CEILING"
            or (_ch_room is not None and float(_ch_room) < 1.8)
            or (_ch_regime == "BOX_RANGE" and rr_info["net_rr"] < 2.2)
        )
        wall_warnings: list[str] = []
        wall_warning_tag: str | None = None
        if _wall_warn_triggered:
            _rej = wall_align.get("reject_reason") or _ch_regime
            _room_txt = f"{float(_ch_room):.2f}R" if _ch_room is not None else "∞"
            _w_txt = f"{_ch_wall_type}@{_ch_wall_px:.6g}" if _ch_wall_px is not None else _ch_wall_type
            _mve_part = f" | 可行深接价={float(_max_viable):.6g}" if (_max_viable is not None and float(_max_viable) > 0) else ""
            wall_warning_tag = f"[⚠️墙体红牌: {_w_txt} room={_room_txt}{_mve_part}]"
            wall_warnings.append(f"MACRO_WALL_WARNING({_rej}: {_w_txt}, room={_room_txt}, netRR={rr_info['net_rr']}R)")
        if wall_align.get("soft_shelf_warning"):
            wall_warnings.append(str(wall_align["soft_shelf_warning"]))
            if wall_warning_tag is None:
                _room_txt = f"{float(_ch_room):.2f}R" if _ch_room is not None else "∞"
                _w_txt = f"{_ch_wall_type}@{_ch_wall_px:.6g}" if _ch_wall_px is not None else _ch_wall_type
                _mve_part = f" | 可行深接价={float(_max_viable):.6g}" if (_max_viable is not None and float(_max_viable) > 0) else ""
                wall_warning_tag = f"[⚠️棚顶提醒: {_w_txt} room={_room_txt}{_mve_part}]"

        gates_passed = len(gate_failures) == 0

        # ---- 3 Intuitive Dimensions (0 - 10.0) ----
        dist_e20_atr = abs(px - e20) / atr1h
        # Dim 1 (0 - 4.0): Pullback proximity to 1h E20
        prox_score = max(0.0, 4.0 - dist_e20_atr * 2.2)

        # Dim 2 (0 - 3.5): Asymmetric Net RR edge
        rr_score = min(3.5, max(0.0, 1.5 + (rr_info["net_rr"] - 2.2) * 1.0)) if rr_info["net_rr"] >= 2.2 else max(0.0, rr_info["net_rr"] * 0.5)

        # Dim 3 (0 - 2.5): Orderflow / Crowd / Sector RS
        oi4h = d.get("oi4h_pct")
        lsr = d.get("lsr")
        top = d.get("top")
        flow_score = 0.0
        if oi4h is not None:
            if oi4h > 0.5:
                flow_score += 0.8
            elif oi4h < -2.0:
                flow_score -= 0.4
        if lsr and top:
            if direction == "LONG" and top > lsr:
                flow_score += min(0.9, (top - lsr) * 1.2)
            elif direction == "SHORT" and lsr > top:
                flow_score += min(0.9, (lsr - top) * 1.0)
        flow_score += min(0.8, max(0.0, (rs_vs_bench if direction == "LONG" else -rs_vs_bench) * 0.12))
        flow_score = round(max(0.0, min(2.5, flow_score)), 2)

        readiness = round(prox_score + rr_score + flow_score, 2) if gates_passed else round((prox_score + rr_score + flow_score) * 0.35, 2)
        us_tech_offhours = bool(session_ctx.get("is_us_tech_offhours")) and bucket in US_EQUITY_BUCKETS
        if us_blocked:
            session_note = f"{session_ctx.get('us_equity_status')} 禁开"
        elif us_tech_offhours:
            session_note = "美股盘后/休市慎开"
        else:
            session_note = ""

        return {
            "symbol": sym,
            "bucket": bucket,
            "direction": direction,
            "last": px,
            "chg_24h_pct": ticker.change_24h_pct,
            "rs_vs_bench_pct": rs_vs_bench,
            "vol_m": round(ticker.quote_volume_24h / 1e6, 1),
            "spread_bps": spread_bps,
            "h4_trend": h4_trend,
            "dist_e20_atr": round(dist_e20_atr, 2),
            "sug_entry_1hE20": sug_entry,
            "sug_sl_struct": sug_sl,
            "sug_sl_15atr": sug_sl,  # legacy key compatibility
            "sug_tp1": tp1_ref,
            "sug_tp2": tp2_ref,
            "net_rr": rr_info["net_rr"],
            "gross_rr": rr_info["gross_rr"],
            "fee_drag_pct": rr_info["fee_drag_pct"],
            "funding_drag_pct": rr_info["funding_drag_pct"],
            "macro_regime": _ch_regime,
            "wall_type": _ch_wall_type,
            "nearest_wall_price": round(float(_ch_wall_px), 6) if _ch_wall_px is not None else None,
            "wall_inner_cap": round(float(ch_macro_ctx.wall_inner_cap), 6) if (ch_macro_ctx is not None and ch_macro_ctx.wall_inner_cap is not None) else None,
            "room_to_wall_r": round(float(_ch_room), 2) if _ch_room is not None else None,
            "wall_capped": bool(wall_align.get("wall_capped")),
            "max_viable_entry": round(float(_max_viable), 6) if (_max_viable is not None and float(_max_viable) > 0) else None,
            "macro_data_quality": ch_macro_ctx.data_quality if ch_macro_ctx is not None else None,
            "range_24h": [round(lo24, 5), round(hi24, 5)],
            "range_pos_pct": round(float(ticker.range_pos_pct), 1),
            "funding_rate_pct": round(float(ticker.funding_rate) * 100.0, 4) if ticker.funding_rate is not None else None,
            "rsi15": round(rsi15, 1),
            "rsi1h": round(rsi1h, 1),
            "oi4h_pct": round(oi4h, 2) if oi4h is not None else None,
            "oi1h_pct": round(float(d["oi1h_pct"]), 2) if d.get("oi1h_pct") is not None else None,
            "oi3h_pct": round(float(d["oi3h_pct"]), 2) if d.get("oi3h_pct") is not None else None,
            "oi3h_delta": round(float(d["oi3h_delta"]), 4) if d.get("oi3h_delta") is not None else None,
            "lsr": round(lsr, 2) if lsr is not None else None,
            "top": round(top, 2) if top is not None else None,
            "already_pending": sym in ord_syms,
            "gates_passed": gates_passed,
            "gate_failures": gate_failures,
            "context_notes": context_notes,
            "macro_wall_flagged": bool(_wall_warn_triggered),
            "wall_warnings": wall_warnings,
            "wall_warning_tag": wall_warning_tag,
            "us_tech_offhours": us_tech_offhours,
            "session_note": session_note,
            "score_breakdown": {
                "prox": round(prox_score, 2),
                "rr": round(rr_score, 2),
                "flow": flow_score,
            },
            "split_mode_hint": "2_LEG_HIGH_CONVEXITY" if (risk_equity or equity) < 300.0 else "3_LEG_CONSERVED",
            "readiness_score": readiness,
        }

    long_all = [x for x in (_score_challenger(t, "LONG") for t in uniq_bull) if x is not None]
    short_all = [x for x in (_score_challenger(t, "SHORT") for t in uniq_bear) if x is not None]
    long_challengers = sorted(long_all, key=lambda x: (x["gates_passed"], x["readiness_score"]), reverse=True)
    short_challengers = sorted(short_all, key=lambda x: (x["gates_passed"], x["readiness_score"]), reverse=True)

    best_long = next((c for c in long_challengers if c["gates_passed"] and not c["already_pending"]), None)
    best_short = next((c for c in short_challengers if c["gates_passed"] and not c["already_pending"]), None)

    # 4. Audit pending limit orders (4-condition anti-chase reprice vs swap + 04:30 US close alert + GOLD_TIGHT_SL)
    ord_reports: list[dict[str, Any]] = []
    ann_sl_by_sym_dir: dict[tuple[str, str], float] = {}
    try:
        from .annotations import AnnotationStore

        for _ann in AnnotationStore(settings).list_annotations(active_only=True):
            _as = str(getattr(_ann, "symbol", "") or "").upper()
            _ab = str(getattr(_ann, "bias", "") or "").upper()
            _asl = _safe_float(getattr(_ann, "stop_loss", None))
            if _as and _ab in {"LONG", "SHORT"} and _asl > 0:
                ann_sl_by_sym_dir.setdefault((_as, _ab), _asl)
    except Exception:
        pass
    for o in pending_limits:
        sym = str(o.get("symbol", "")).upper()
        oid = int(o.get("orderId", 0) or 0)
        side = str(o.get("side", "")).upper()
        direction = "LONG" if side == "BUY" else "SHORT"
        ps = str(o.get("positionSide", "BOTH")).upper()
        ent = _safe_float(o.get("price"))
        qty = _safe_float(o.get("origQty"))
        upd_ms = int(o.get("updateTime", 0) or 0)
        age_min = round(max(0.0, (now_ms - upd_ms) / 60000.0), 1) if upd_ms > 0 else 0.0
        bucket, _ = classify_symbol(sym, taxonomy=taxonomy)
        ord_flags: list[str] = []

        if bucket == "GOLD_MACRO" and ent > 0:
            ord_sl = _safe_float(o.get("stopPrice")) or ann_sl_by_sym_dir.get((sym, direction), 0.0)
            if ord_sl > 0:
                ord_gold_sl_pct = abs(ent - ord_sl) / ent * 100.0
                if ord_gold_sl_pct < 1.0:
                    ord_flags.append("GOLD_TIGHT_SL")
                    action_queue.append(
                        {
                            "priority": "P1",
                            "type": "PENDING_ORDER",
                            "symbol": sym,
                            "order_id": oid,
                            "action": "黄金挂单预设止损 <1.0%，请放宽至 >=1.0% 或撤单",
                            "reason": f"GOLD_MACRO 挂单 {ent} 预设止损 {ord_sl} 宽度仅 {ord_gold_sl_pct:.2f}% (< 1.00%)",
                        }
                    )

        d = sym_data.get(sym, {})
        kl15 = d.get("kl15", [])
        kl1h = d.get("kl1h", [])
        _, h15, l15, c15, _ = _ohlc_from_klines(kl15)
        _, h1, l1, c1, _ = _ohlc_from_klines(kl1h)
        px = c15[-1] if c15 else ent
        atr1h = _atr_safe(kl1h)
        e15 = _ema_safe(c15, 20)
        e1 = _ema_safe(c1, 20)
        spread_bps = _spread_bps_from_depth(d.get("depth"))

        dist_pct = ((ent - px) / px * 100.0) if px > 0 else 0.0
        dist_atr = (abs(ent - px) / atr1h) if atr1h > 0 else 0.0

        # Check near-miss in last 4x15m candles
        near_miss = False
        if len(kl15) >= 2 and ent > 0:
            recent_h = h15[-4:]
            recent_l = l15[-4:]
            if side == "SELL" and recent_h:
                max_h = max(recent_h)
                if max_h < ent and (ent - max_h) / ent <= 0.0025 and (ent - px) / ent >= 0.006:
                    near_miss = True
            elif side == "BUY" and recent_l:
                min_l = min(recent_l)
                if min_l > ent and (min_l - ent) / ent <= 0.0025 and (px - ent) / ent >= 0.006:
                    near_miss = True

        drifting_away = False
        if len(c15) >= 4:
            drifting_away = (c15[-1] < c15[-2] < c15[-3]) if side == "SELL" else (c15[-1] > c15[-2] > c15[-3])

        verdict = "HEALTHY"
        if near_miss:
            verdict = "REPRICE_NEAR_MISS"
        elif dist_atr > 1.20:
            verdict = "STALE_FAR"
        elif age_min >= 45.0 and dist_atr > 0.70 and drifting_away:
            verdict = "DRIFTING_AWAY"
        elif dist_atr <= 0.35:
            verdict = "IMMINENT"

        # US Equity 04:30 BJT pre-close cancel alert
        if session_ctx["is_us_close_cancel_window"] and bucket in {"SEMI_AI", "US_MEGA_TECH"}:
            action_queue.append(
                {
                    "priority": "P1",
                    "type": "PENDING_ORDER",
                    "symbol": sym,
                    "order_id": oid,
                    "action": "美股 05:00 收盘前撤掉未成交美股永续限价单",
                    "reason": f"当前 {session_ctx['now_bjt']} BJT 临近美股现盘收盘，防盘后缩量跳空接飞刀",
                }
            )

        # 4-Condition Anti-Chase Reprice vs Swap evaluator + Unconditional Zero-Base Gate (Z0+Z1+Z3+Z4+Z2)
        reprice_advice = "KEEP"
        suggested_reprice_entry: float | None = None
        reprice_checks: dict[str, Any] = {}
        peer_best = best_long if direction == "LONG" else best_short

        kl4h = d.get("kl4h", [])
        lineage = order_lineage_map.get((sym, oid), {})
        ord_sl_ref = (
            _safe_float(lineage.get("stop_loss"))
            or _safe_float(o.get("stopPrice"))
            or ann_sl_by_sym_dir.get((sym, direction), 0.0)
        )
        if ord_sl_ref <= 0 and ent > 0 and atr1h > 0:
            ord_sl_ref = (ent - 1.45 * atr1h) if side == "BUY" else (ent + 1.45 * atr1h)

        ord_macro_ctx = None
        if ent > 0:
            try:
                ord_macro_ctx = get_macro_structure_cached(
                    client,
                    settings,
                    symbol=sym,
                    direction=direction,
                    entry_price=ent,
                    stop_price=ord_sl_ref,
                    mark_price=px if px > 0 else ent,
                    atr_1h=atr1h,
                    kl1h=kl1h,
                    kl4h=kl4h,
                    kl1d=d.get("kl1d"),
                    adx_4h=_adx_safe(kl4h),
                    now_ms=now_ms,
                )
            except Exception:
                ord_macro_ctx = None

        origin_created_ms = _iso_to_ms(lineage.get("origin_created_at"))
        origin_entry_px = _safe_float(lineage.get("origin_entry_price")) or None
        origin_tp1_px = _safe_float(lineage.get("origin_tp1")) or None
        ord_reprice_cnt = int(lineage.get("reprice_count") or 0)
        ord_fr = by_sym_meta.get(sym, {}).get("funding_rate")

        # Unconditionally run zero-base gate on ALL pending limit orders (including HEALTHY & IMMINENT)
        zb_gate = evaluate_zero_base_reprice_gate(
            symbol=sym,
            direction=direction,
            bucket=bucket,
            entry_price=ent,
            stop_price=ord_sl_ref,
            mark_price=px,
            atr_1h=atr1h,
            kl1h=kl1h,
            macro_ctx=ord_macro_ctx,
            us_equity_session=session_ctx.get("us_equity_session"),
            origin_created_at_ms=origin_created_ms,
            order_update_time_ms=upd_ms,
            origin_entry_price=origin_entry_px,
            origin_tp1=origin_tp1_px,
            reprice_count=ord_reprice_cnt,
            oi3h_pct=d.get("oi3h_pct"),
            funding_rate=ord_fr,
            spread_bps=spread_bps,
            now_ms=now_ms,
        )
        for _sw in zb_gate.get("soft_warnings") or []:
            if _sw not in ord_flags:
                ord_flags.append(_sw)

        if zb_gate.get("cancel_exhausted"):
            reprice_advice = "CANCEL_EXHAUSTED"
            if "CANCEL_EXHAUSTED" not in ord_flags:
                ord_flags.append("CANCEL_EXHAUSTED")
            reprice_checks = {"zero_base_gate": zb_gate}
            action_queue.append(
                {
                    "priority": "P1",
                    "type": "PENDING_ORDER",
                    "symbol": sym,
                    "order_id": oid,
                    "advice": "CANCEL_EXHAUSTED",
                    "codes": zb_gate.get("codes", []),
                    "action": f"立即撤单归零重审（严禁再抬价）：{' / '.join(zb_gate.get('codes', []))}",
                    "reason": f"[{verdict}] " + "；".join(zb_gate.get("reasons") or []),
                }
            )
        elif verdict in {"REPRICE_NEAR_MISS", "STALE_FAR", "DRIFTING_AWAY"} and not is_gold_symbol(sym) and atr1h > 0:
            # Candidate structural anchors strictly on passive Maker side
            anchors = [a for a in (e1, e15) if a > 0]
            if len(h1) >= 10:
                s1, r1 = detect_swing_levels(h1, l1, px, left=2, right=2, max_levels=2)
                anchors.extend(s1 if side == "BUY" else r1)

            passive_anchors = [
                a
                for a in anchors
                if ((a <= px - 0.15 * atr1h) if side == "BUY" else (a >= px + 0.15 * atr1h))
            ]
            # Pick passive anchor closest to price (highest fillability while remaining Maker)
            e_new = (max(passive_anchors) if side == "BUY" else min(passive_anchors)) if passive_anchors else None
            shift_atr = (abs(e_new - ent) / atr1h) if e_new is not None else 99.0

            cond1_passive_struct = e_new is not None
            cond2_shift_bounded = shift_atr <= 0.80
            cond3_rr_ok = False
            reprice_rr_val = 0.0
            cand_zb: dict[str, Any] | None = None
            if e_new is not None:
                sl_ref = (e_new - 1.45 * atr1h) if side == "BUY" else (e_new + 1.45 * atr1h)
                cand_zb = evaluate_zero_base_reprice_gate(
                    symbol=sym,
                    direction=direction,
                    bucket=bucket,
                    entry_price=ent,
                    stop_price=sl_ref,
                    mark_price=px,
                    atr_1h=atr1h,
                    kl1h=kl1h,
                    macro_ctx=ord_macro_ctx,
                    us_equity_session=session_ctx.get("us_equity_session"),
                    origin_created_at_ms=origin_created_ms,
                    order_update_time_ms=upd_ms,
                    origin_entry_price=origin_entry_px or ent,
                    origin_tp1=origin_tp1_px,
                    reprice_count=ord_reprice_cnt,
                    oi3h_pct=d.get("oi3h_pct"),
                    funding_rate=ord_fr,
                    spread_bps=spread_bps,
                    now_ms=now_ms,
                    candidate_entry=e_new,
                )
                reprice_rr_val = float(cand_zb.get("net_rr") or 0.0)
                cond3_rr_ok = (not cand_zb.get("cancel_exhausted")) and reprice_rr_val >= 2.2
            # Cond 4: cooldown guard
            cond4_cooldown_ok = age_min >= 45.0

            reprice_checks = {
                "cond1_passive_struct": cond1_passive_struct,
                "cond2_shift_le_08atr": cond2_shift_bounded,
                "cond3_net_rr_ok": cond3_rr_ok,
                "cond4_cooldown_ok": cond4_cooldown_ok,
                "shift_atr": round(shift_atr, 2) if e_new is not None else None,
                "reprice_net_rr": reprice_rr_val,
                "zero_base_gate": cand_zb or zb_gate,
            }

            if cond1_passive_struct and cond2_shift_bounded and cond3_rr_ok and cond4_cooldown_ok:
                reprice_advice = "REPRICE_TO_STRUCT"
                suggested_reprice_entry = round(float(e_new), 5)
                action_txt = f"可调价至结构位 {suggested_reprice_entry}（墙内真净RR≈{reprice_rr_val}R，累计限调2次，严禁追现价）"
            elif peer_best is not None and peer_best["readiness_score"] >= 5.5:
                reprice_advice = "SWAP_HORSE"
                action_txt = f"撤单换马 → 改评 `{peer_best['symbol']}` (分={peer_best['readiness_score']}, 净RR={peer_best['net_rr']}R)"
            else:
                reprice_advice = "CANCEL_WAIT"
                action_txt = "不满足防追调价与墙体零基条件且无更强新马，建议撤单观望（严禁追现价）"

            action_queue.append(
                {
                    "priority": "P1",
                    "type": "PENDING_ORDER",
                    "symbol": sym,
                    "order_id": oid,
                    "advice": reprice_advice,
                    "action": action_txt,
                    "reason": f"{verdict}: 挂 {ent} 距现价 {px} 达 {dist_pct:+.2f}% ({dist_atr:.2f}×ATR), 挂 {age_min:.0f}m",
                }
            )

        ord_reports.append(
            {
                "symbol": sym,
                "bucket": bucket,
                "order_id": oid,
                "side": side,
                "position_side": ps,
                "entry": ent,
                "qty": qty,
                "last": px,
                "dist_pct": round(dist_pct, 2),
                "dist_atr": round(dist_atr, 2),
                "age_min": age_min,
                "ema15": round(e15, 5),
                "ema1h": round(e1, 5),
                "atr1h": round(atr1h, 5),
                "near_miss": near_miss,
                "drifting_away": drifting_away,
                "verdict": verdict,
                "reprice_advice": reprice_advice,
                "suggested_reprice_entry": suggested_reprice_entry,
                "reprice_checks": reprice_checks,
                "macro_regime": ord_macro_ctx.macro_regime if ord_macro_ctx is not None else None,
                "wall_type": ord_macro_ctx.wall_type if ord_macro_ctx is not None else None,
                "nearest_wall_price": round(ord_macro_ctx.nearest_wall_price, 6) if (ord_macro_ctx is not None and ord_macro_ctx.nearest_wall_price is not None) else None,
                "room_to_wall_r": zb_gate.get("room_to_wall_r"),
                "reprice_count": ord_reprice_cnt,
                "oi1h_pct": round(float(d["oi1h_pct"]), 2) if d.get("oi1h_pct") is not None else None,
                "oi3h_pct": round(float(d["oi3h_pct"]), 2) if d.get("oi3h_pct") is not None else None,
                "oi3h_delta": round(float(d["oi3h_delta"]), 4) if d.get("oi3h_delta") is not None else None,
                "zero_base_gate": zb_gate,
                "flags": ord_flags,
            }
        )

    # 5. Core Market Anchor Big-Picture & Crowding Panorama (BTC / ETH / SOL — pure objective facts, zero scoring)
    # P0 Data Semantics fix (v8 Batch B):
    # - Never substitute kline close into `mark_price` (keep mark_price / last_trade_price / kline_1h_close strictly separate).
    # - Never drop an anchor row on exception or missing klines.
    # - Never fill missing 24h change with 0.0, and never mislabel macro query failures as OPEN_SKY.
    core_anchors: list[dict[str, Any]] = []
    for anchor_sym in core_anchor_syms:
        ad = sym_data.get(anchor_sym, {})
        a_meta = by_sym_meta.get(anchor_sym) or {}
        a_kl1h = ad.get("kl1h") or []
        a_kl4h = ad.get("kl4h") or []
        _, _, _, a_c1, _ = _ohlc_from_klines(a_kl1h)
        _, _, _, a_c4, _ = _ohlc_from_klines(a_kl4h)
        a_kl1h_close = a_c1[-1] if a_c1 else None
        a_kl1h_closed = (
            (int(_safe_float(a_kl1h[-1][6])) <= now_ms)
            if (a_kl1h and len(a_kl1h[-1]) > 6 and _safe_float(a_kl1h[-1][6]) > 0)
            else None
        )
        a_mark = a_meta.get("mark_price")
        a_mark_val = float(a_mark) if (a_mark is not None and float(a_mark) > 0) else None
        a_last = a_meta.get("last_trade_price") if a_meta.get("last_trade_price") is not None else a_meta.get("last_price")
        a_last_val = float(a_last) if (a_last is not None and float(a_last) > 0) else None
        # Reference price for derived distance calculations only; never written into mark_price if missing
        a_ref_px = a_mark_val or a_last_val or a_kl1h_close or (a_c4[-1] if a_c4 else None)
        a_raw_chg = a_meta.get("raw_change_24h_pct") if "raw_change_24h_pct" in a_meta else a_meta.get("change_24h_pct")
        a_chg_val = round(float(a_raw_chg), 2) if a_raw_chg is not None else None
        a_fr = a_meta.get("funding_rate")

        a_atr1h = _atr_safe(a_kl1h) if a_kl1h else 0.0
        a_e20_4h = _ema_safe(a_c4, 20) if a_c4 else 0.0
        a_e50_4h = _ema_safe(a_c4, 50) if a_c4 else 0.0
        a_trend_4h = (
            "BULLISH"
            if (a_ref_px and a_e20_4h > 0 and a_e50_4h > 0 and a_ref_px > a_e20_4h > a_e50_4h)
            else (
                "BEARISH"
                if (a_ref_px and a_e20_4h > 0 and a_e50_4h > 0 and a_ref_px < a_e20_4h < a_e50_4h)
                else ("UNKNOWN" if not a_ref_px or not a_c4 else "NEUTRAL")
            )
        )
        a_up = None
        a_dn = None
        a_up_err: str | None = None
        a_dn_err: str | None = None
        if a_ref_px and a_ref_px > 0:
            a_ref_sl = max(a_ref_px * 0.015, a_atr1h * 1.6)
            try:
                a_up = get_macro_structure_cached(
                    client,
                    settings,
                    symbol=anchor_sym,
                    direction="LONG",
                    entry_price=a_ref_px,
                    stop_price=a_ref_px - a_ref_sl,
                    mark_price=a_ref_px,
                    atr_1h=a_atr1h or a_ref_px * 0.008,
                    kl1h=a_kl1h,
                    kl4h=None,
                    kl1d=None,
                    now_ms=now_ms,
                )
            except Exception as exc:
                a_up_err = str(exc)
            try:
                a_dn = get_macro_structure_cached(
                    client,
                    settings,
                    symbol=anchor_sym,
                    direction="SHORT",
                    entry_price=a_ref_px,
                    stop_price=a_ref_px + a_ref_sl,
                    mark_price=a_ref_px,
                    atr_1h=a_atr1h or a_ref_px * 0.008,
                    kl1h=a_kl1h,
                    kl4h=None,
                    kl1d=None,
                    now_ms=now_ms,
                )
            except Exception as exc:
                a_dn_err = str(exc)
        else:
            a_up_err = "missing_reference_price"
            a_dn_err = "missing_reference_price"

        a_ema4h200 = getattr(a_up, "ema4h_200", None) if a_up is not None else None
        a_ema1d20 = getattr(a_up, "ema1d_20", None) if a_up is not None else None
        a_ema1d50 = getattr(a_up, "ema1d_50", None) if a_up is not None else None
        a_box = getattr(a_up, "box", None) if a_up is not None else None

        if a_up_err is not None:
            up_wall_str = "ERROR"
            up_wall_q = "ERROR"
        elif a_up is not None and a_up.nearest_wall_price is not None:
            up_wall_str = f"{a_up.wall_type}@{round(a_up.nearest_wall_price, 2)}"
            up_wall_q = "VALID"
        else:
            up_wall_str = "NONE_IN_WINDOW"
            up_wall_q = "NONE_IN_WINDOW"

        if a_dn_err is not None:
            dn_wall_str = "ERROR"
            dn_wall_q = "ERROR"
        elif a_dn is not None and a_dn.nearest_wall_price is not None:
            dn_wall_str = f"{a_dn.wall_type}@{round(a_dn.nearest_wall_price, 2)}"
            dn_wall_q = "VALID"
        else:
            dn_wall_str = "NONE_IN_WINDOW"
            dn_wall_q = "NONE_IN_WINDOW"

        core_anchors.append(
            {
                "symbol": anchor_sym,
                "mark_price": round(a_mark_val, 4 if a_mark_val < 100 else 2) if a_mark_val is not None else None,
                "last_trade_price": round(a_last_val, 4 if a_last_val < 100 else 2) if a_last_val is not None else None,
                "kline_1h_close": round(a_kl1h_close, 4 if a_kl1h_close < 100 else 2) if a_kl1h_close is not None else None,
                "kline_1h_closed": a_kl1h_closed,
                "change_24h_pct": a_chg_val,
                "atr_1h_pct": round(a_atr1h / a_ref_px * 100.0, 2) if (a_atr1h > 0 and a_ref_px) else None,
                "trend_4h": a_trend_4h,
                "box_pos_pct": round(float(a_box.box_pos_pct), 0) if (a_box is not None and a_box.box_pos_pct is not None) else None,
                "ema4h_200": round(float(a_ema4h200), 2) if a_ema4h200 else None,
                "dist_4h_ema200_pct": round((a_ref_px - float(a_ema4h200)) / float(a_ema4h200) * 100.0, 2) if (a_ema4h200 and a_ref_px) else None,
                "ema1d_20": round(float(a_ema1d20), 2) if a_ema1d20 else None,
                "ema1d_50": round(float(a_ema1d50), 2) if a_ema1d50 else None,
                "dist_1d_ema50_pct": round((a_ref_px - float(a_ema1d50)) / float(a_ema1d50) * 100.0, 2) if (a_ema1d50 and a_ref_px) else None,
                "upper_wall": up_wall_str,
                "upper_wall_quality": up_wall_q,
                "lower_wall": dn_wall_str,
                "lower_wall_quality": dn_wall_q,
                "funding_rate_pct": round(float(a_fr) * 100.0, 4) if a_fr is not None else None,
                "oi4h_pct": round(float(ad["oi4h_pct"]), 2) if ad.get("oi4h_pct") is not None else None,
                "lsr": round(float(ad["lsr"]), 2) if ad.get("lsr") is not None else None,
                "top": round(float(ad["top"]), 2) if ad.get("top") is not None else None,
            }
        )

    # 5B. Contrarian & Crowding Watch (Extreme funding squeezes + movers hitting macro walls)
    extreme_funding_watch: list[dict[str, Any]] = []
    for ef in (getattr(scan, "extreme_funding", None) or [])[:5]:
        if ef.funding_rate is None or abs(ef.funding_rate) < 0.0004:
            continue
        extreme_funding_watch.append(
            {
                "symbol": ef.symbol,
                "last": ef.last_price,
                "chg_24h_pct": round(float(ef.change_24h_pct), 2),
                "vol_m": round(float(ef.quote_volume_24h) / 1e6, 1),
                "funding_rate_pct": round(float(ef.funding_rate) * 100.0, 4),
                "range_pos_pct": round(float(ef.range_pos_pct), 0),
                "crowding_hint": "空头极拥挤(负费率轧空关注)" if ef.funding_rate < 0 else "多头极拥挤(正费率防砸关注)",
            }
        )

    # 6. Always-on XAUUSDT Gold Intelligence Panel (objective facts only; zero indicator hard-blocking)
    gold_intel: dict[str, Any] | None = None
    try:
        comex_sess = get_comex_gold_session(now_utc)
        xau_d = sym_data.get("XAUUSDT", {})
        xau_kl1h = xau_d.get("kl1h") or []
        xau_kl4h = xau_d.get("kl4h") or []
        xau_kl1d = xau_d.get("kl1d") or []
        _, _, _, xau_c1, _ = _ohlc_from_klines(xau_kl1h)
        _, _, _, xau_c4, _ = _ohlc_from_klines(xau_kl4h)
        xau_px = xau_c1[-1] if xau_c1 else (xau_c4[-1] if xau_c4 else 0.0)
        xau_atr1h = _atr_safe(xau_kl1h)
        xau_atr4h = _atr_safe(xau_kl4h)
        xau_e20_1h = _ema_safe(xau_c1, 20)
        xau_e20_4h = _ema_safe(xau_c4, 20)
        xau_e50_4h = _ema_safe(xau_c4, 50)
        xau_4h_trend = (
            "BULLISH"
            if (xau_e20_4h > 0 and xau_e50_4h > 0 and xau_px > xau_e20_4h > xau_e50_4h)
            else ("BEARISH" if (xau_e20_4h > 0 and xau_e50_4h > 0 and xau_px < xau_e20_4h < xau_e50_4h) else "NEUTRAL")
        )
        xau_macro_up = None
        xau_macro_dn = None
        if xau_px > 0:
            xau_ref_sl_dist = max(xau_px * 0.011, xau_atr1h * 1.5)
            try:
                xau_macro_up = get_macro_structure_cached(
                    client,
                    settings,
                    symbol="XAUUSDT",
                    direction="LONG",
                    entry_price=xau_px,
                    stop_price=xau_px - xau_ref_sl_dist,
                    mark_price=xau_px,
                    atr_1h=xau_atr1h or xau_px * 0.003,
                    kl1h=xau_kl1h,
                    kl4h=xau_kl4h,
                    kl1d=xau_kl1d or None,
                )
                xau_macro_dn = get_macro_structure_cached(
                    client,
                    settings,
                    symbol="XAUUSDT",
                    direction="SHORT",
                    entry_price=xau_px,
                    stop_price=xau_px + xau_ref_sl_dist,
                    mark_price=xau_px,
                    atr_1h=xau_atr1h or xau_px * 0.003,
                    kl1h=xau_kl1h,
                    kl4h=xau_kl4h,
                    kl1d=xau_kl1d or None,
                )
            except Exception:
                pass
        xau_depth = xau_d.get("depth")
        xau_spread_bps = None
        xau_top_bid = None
        xau_top_ask = None
        if isinstance(xau_depth, dict):
            bids = xau_depth.get("bids") or []
            asks = xau_depth.get("asks") or []
            if bids and asks:
                b0 = _safe_float(bids[0][0])
                a0 = _safe_float(asks[0][0])
                if b0 > 0 and a0 > 0:
                    xau_spread_bps = round((a0 - b0) / ((a0 + b0) / 2.0) * 10000.0, 2)
            if bids:
                tb = max(bids[:10], key=lambda x: _safe_float(x[0]) * _safe_float(x[1]))
                xau_top_bid = {"price": round(_safe_float(tb[0]), 2), "usdt": round(_safe_float(tb[0]) * _safe_float(tb[1]), 0)}
            if asks:
                ta = max(asks[:10], key=lambda x: _safe_float(x[0]) * _safe_float(x[1]))
                xau_top_ask = {"price": round(_safe_float(ta[0]), 2), "usdt": round(_safe_float(ta[0]) * _safe_float(ta[1]), 0)}
        xau_fr = (by_sym_meta.get("XAUUSDT") or {}).get("funding_rate")
        if xau_fr is None:
            try:
                _xau_prem = client.get_futures_premium_index("XAUUSDT")
                if isinstance(_xau_prem, list) and _xau_prem:
                    _xau_prem = _xau_prem[0]
                if isinstance(_xau_prem, dict) and _xau_prem.get("lastFundingRate") is not None:
                    xau_fr = _safe_float(_xau_prem.get("lastFundingRate"))
            except Exception:
                xau_fr = None
        xau_carry_per_100 = round(float(xau_fr) * 3.0 * 100.0, 4) if xau_fr is not None else None
        gold_pos_items = [p for p in pos_reports if is_gold_symbol(p["symbol"])]
        gold_used = len(gold_pos_items)
        gold_unbe = sum(1 for p in gold_pos_items if not p.get("be_locked"))
        gold_gross_notional = round(sum(float(p.get("notional_usdt") or 0.0) for p in gold_pos_items), 2)
        gold_notional_x = round(gold_gross_notional / risk_equity, 2) if risk_equity > 0 else 0.0
        gold_intel = {
            "symbol": "XAUUSDT",
            "mark_price": round(xau_px, 2) if xau_px > 0 else None,
            "change_24h_pct": benchmarks.get("XAUUSDT", 0.0),
            "trend_4h": xau_4h_trend,
            "ema20_1h": round(xau_e20_1h, 2) if xau_e20_1h > 0 else None,
            "ema20_4h": round(xau_e20_4h, 2) if xau_e20_4h > 0 else None,
            "atr_1h_pct": round(xau_atr1h / xau_px * 100.0, 2) if (xau_px > 0 and xau_atr1h > 0) else None,
            "atr_4h_pct": round(xau_atr4h / xau_px * 100.0, 2) if (xau_px > 0 and xau_atr4h > 0) else None,
            "funding_rate_pct": round(float(xau_fr) * 100.0, 4) if xau_fr is not None else None,
            "daily_carry_per_100u": xau_carry_per_100,
            "spread_bps": xau_spread_bps,
            "top_bid_wall": xau_top_bid,
            "top_ask_wall": xau_top_ask,
            "comex_session": comex_sess,
            "upper_wall": (
                {
                    "type": xau_macro_up.wall_type,
                    "price": round(xau_macro_up.nearest_wall_price, 2),
                    "room_r": round(xau_macro_up.room_to_wall_r, 2) if xau_macro_up.room_to_wall_r is not None else None,
                }
                if (xau_macro_up is not None and xau_macro_up.nearest_wall_price is not None)
                else None
            ),
            "lower_wall": (
                {
                    "type": xau_macro_dn.wall_type,
                    "price": round(xau_macro_dn.nearest_wall_price, 2),
                    "room_r": round(xau_macro_dn.room_to_wall_r, 2) if xau_macro_dn.room_to_wall_r is not None else None,
                }
                if (xau_macro_dn is not None and xau_macro_dn.nearest_wall_price is not None)
                else None
            ),
            "slots": {
                "used": gold_used,
                "max": 2,
                "un_be": gold_unbe,
                "slot2_unlocked": bool(gold_used < 2 and gold_unbe == 0),
                "gross_notional_usdt": gold_gross_notional,
                "notional_x_risk_equity": gold_notional_x,
                "max_notional_x": 8.0,
            },
        }
    except Exception:
        gold_intel = None

    return {
        "equity_usdt": round(equity, 2),
        "risk_equity_usdt": round(risk_equity, 2),
        "available_usdt": round(avail, 2),
        "btc_change_24h_pct": scan.btc_change_24h_pct,
        "benchmarks": benchmarks,
        "regime": regime_info,
        "session": session_ctx,
        "gold_intel": gold_intel,
        "core_anchors": core_anchors,
        "extreme_funding_watch": extreme_funding_watch,
        "positions": pos_reports,
        "pending_orders": ord_reports,
        "long_challengers": long_challengers[:top_challengers],
        "short_challengers": short_challengers[:top_challengers],
        "action_queue": action_queue,
    }


def run_facts_pulse(
    client: BinanceClient,
    settings: Settings,
    *,
    now_utc: datetime | None = None,
    min_quote_volume: float = 50_000_000.0,
    abs_change_k: int = 4,
    volume_k: int = 4,
    abs_funding_k: int = 4,
    random_k: int = 2,
    seed_override: str | None = None,
    external_intel: dict[str, Any] | None = None,
    persist_snapshot: bool = False,
    _shared_raw: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Apex Desk OS v8 pure objective facts snapshot (Batch B).

    - Starts from the full pre-truncation `tradable_universe_raw` (zero upstream `clean_score`
      or directional pool truncation).
    - Strictly symmetric sign-agnostic selection + pre-snapshot deterministic random control.
    - Separates mark_price, last_trade_price, and kline_1h_close (with `is_closed`).
    - Every field carries provenance & quality (`VALID`, `STALE`, `MISSING`, `ERROR`, `NONE_IN_WINDOW`).
    - Can share pre-fetched exchange state (`_shared_raw`) with legacy view so dual-view
      execution performs zero duplicate exchange calls.
    """
    from .facts import (
        build_facts_view,
        build_symbol_observation,
        persist_fact_snapshot,
        select_fact_universe,
    )

    if now_utc is None:
        now_dt_utc = datetime.now(timezone.utc)
    elif now_utc.tzinfo is None:
        now_dt_utc = now_utc.replace(tzinfo=timezone.utc)
    else:
        now_dt_utc = now_utc.astimezone(timezone.utc)
    now_ms = int(now_dt_utc.timestamp() * 1000)
    now_bjt = now_dt_utc.astimezone(BJT)
    session_ctx = _session_clock_context(now_bjt)
    comex_sess = get_comex_gold_session(now_dt_utc)

    data_gaps: list[dict[str, Any]] = []
    safety_alerts: list[dict[str, Any]] = []
    data_safety_block = False

    shared = _shared_raw or {}
    acct = shared.get("acct")
    if acct is None:
        try:
            acct = client.get_futures_account()
        except Exception as exc:
            acct = {}
            data_safety_block = True
            data_gaps.append({"symbol": "ACCOUNT", "field": "futures_account", "quality": "ERROR", "reason": str(exc)})
            safety_alerts.append({"priority": "P0", "symbol": "ACCOUNT", "code": "ACCOUNT_QUERY_FAILED", "detail": str(exc)})

    equity = _safe_float((acct or {}).get("totalMarginBalance"))
    wallet_bal = _safe_float((acct or {}).get("totalWalletBalance"))
    risk_equity = min(wallet_bal, equity) if (wallet_bal > 0 and equity > 0) else max(wallet_bal, equity)
    avail = _safe_float((acct or {}).get("availableBalance"))

    raw_pos = shared.get("raw_pos")
    if raw_pos is None:
        try:
            raw_pos = client.get_futures_positions()
        except Exception as exc:
            raw_pos = []
            data_safety_block = True
            data_gaps.append({"symbol": "ACCOUNT", "field": "futures_positions", "quality": "ERROR", "reason": str(exc)})
            safety_alerts.append({"priority": "P0", "symbol": "ACCOUNT", "code": "POSITIONS_QUERY_FAILED", "detail": str(exc)})
    live_positions = [p for p in (raw_pos or []) if abs(_safe_float(p.get("positionAmt"))) > 1e-12]

    open_orders = shared.get("open_orders")
    if open_orders is None:
        try:
            open_orders = client.get_futures_open_orders()
        except Exception as exc:
            open_orders = []
            data_safety_block = True
            data_gaps.append({"symbol": "ACCOUNT", "field": "open_orders", "quality": "ERROR", "reason": str(exc)})
            safety_alerts.append({"priority": "P0", "symbol": "ACCOUNT", "code": "OPEN_ORDERS_QUERY_FAILED", "detail": str(exc)})
    pending_limits = [
        o
        for o in (open_orders or [])
        if str(o.get("type", "")).upper() == "LIMIT"
        and not bool(o.get("reduceOnly"))
        and not bool(o.get("closePosition"))
    ]

    scan_ctx = shared.get("scan_ctx")
    if scan_ctx is None:
        _, scan_ctx = MarketScanner(client, settings).scan_with_context(
            min_quote_volume=min_quote_volume,
            top_n=12,
            include_session_equity=True,
        )
    taxonomy = scan_ctx.get("taxonomy") or {}
    by_sym_meta: dict[str, dict[str, Any]] = scan_ctx.get("by_symbol_meta") or {}
    tradable_raw: list[dict[str, Any]] = scan_ctx.get("tradable_universe_raw") or list(by_sym_meta.values())

    pos_syms = {str(p.get("symbol", "")).upper() for p in live_positions}
    ord_syms = {str(o.get("symbol", "")).upper() for o in pending_limits}

    selected, coverage = select_fact_universe(
        tradable_raw,
        as_of_utc=now_dt_utc,
        active_position_syms=pos_syms,
        pending_order_syms=ord_syms,
        min_quote_volume=min_quote_volume,
        abs_change_k=abs_change_k,
        volume_k=volume_k,
        abs_funding_k=abs_funding_k,
        random_k=random_k,
        seed_override=seed_override,
    )
    selected_syms = [s for s, _ in selected]
    shared_sym_data: dict[str, dict[str, Any]] = dict(shared.get("sym_data") or {})

    def _fetch_missing(sym: str) -> tuple[str, dict[str, Any]]:
        existing = dict(shared_sym_data.get(sym) or {})
        if "kl1h" not in existing:
            try:
                existing["kl1h"] = client.get_futures_klines(sym, "1h", limit=60)
            except Exception:
                existing["kl1h"] = None
        if "kl4h" not in existing:
            try:
                existing["kl4h"] = client.get_futures_klines(sym, "4h", limit=60)
            except Exception:
                existing["kl4h"] = None
        if sym in pos_syms and "algos" not in existing:
            try:
                existing["algos"] = client.get_futures_open_algo_orders(sym)
            except Exception as exc:
                existing["algos"] = None
                existing["algos_error"] = str(exc)
        if "depth" not in existing:
            try:
                existing["depth"] = client.get_futures_depth(sym, limit=20)
            except Exception:
                existing["depth"] = None
        if "oi4h_pct" not in existing:
            try:
                oi = client.get_futures_oi_hist(sym, "1h", 5)
                oi_m = _extract_oi_metrics(oi)
                for _k, _v in oi_m.items():
                    if _v is not None:
                        existing[_k] = _v
            except Exception:
                pass
        if "lsr" not in existing:
            try:
                ls = client.get_futures_long_short_ratio(sym, "1h", 1)
                if ls:
                    existing["lsr"] = _safe_float(ls[-1].get("longShortRatio"))
            except Exception:
                pass
        if "top" not in existing:
            try:
                tp = client.get_futures_top_position_ratio(sym, "1h", 1)
                if tp:
                    existing["top"] = _safe_float(tp[-1].get("longShortRatio"))
            except Exception:
                pass
        return sym, existing

    sym_data: dict[str, dict[str, Any]] = {}
    with ThreadPoolExecutor(max_workers=6) as pool:
        for sym, d in pool.map(_fetch_missing, selected_syms):
            sym_data[sym] = d

    # Load persisted guards (read-only) to attach exit engine version / stage to position facts
    be_guards_map: dict[tuple[str, str], dict[str, Any]] = {}
    store = _open_state_store_safe(settings)
    if store is not None:
        try:
            for g in store.list_position_guards(active_only=True):
                ks = (str(g.get("symbol") or "").upper(), str(g.get("position_side") or "").upper())
                be_guards_map[ks] = g
        except Exception:
            pass

    # Position facts & hard protection check (zero directional advice)
    fact_positions: list[dict[str, Any]] = []
    regular_unbe = 0
    gold_used = 0
    gold_unbe = 0
    gold_gross_notional = 0.0
    for p in live_positions:
        sym = str(p.get("symbol", "")).upper()
        amt = _safe_float(p.get("positionAmt"))
        side = "LONG" if amt > 0 else "SHORT"
        qty = abs(amt)
        entry = _safe_float(p.get("entryPrice"))
        mark = _safe_float(p.get("markPrice"))
        upnl = _safe_float(p.get("unRealizedProfit"))
        notional = qty * (mark if mark > 0 else entry)
        bucket, _ = classify_symbol(sym, taxonomy=taxonomy)

        d = sym_data.get(sym, {})
        algos = d.get("algos")
        if algos is None:
            data_safety_block = True
            safety_alerts.append(
                {
                    "priority": "P0",
                    "symbol": sym,
                    "code": "ALGO_PROTECTION_QUERY_FAILED",
                    "detail": str(d.get("algos_error") or "unable to verify cloud SL"),
                }
            )
        closing_side = "SELL" if amt > 0 else "BUY"
        sls: list[float] = []
        for a in algos or []:
            otype = str(a.get("orderType") or a.get("type") or "").upper()
            oside = str(a.get("side") or "").upper()
            ops = str(a.get("positionSide") or "BOTH").upper()
            if oside != closing_side or (ops in {"LONG", "SHORT"} and ops != side):
                continue
            trig = _safe_float(a.get("triggerPrice") or a.get("stopPrice"))
            if trig > 0 and otype in {"STOP_MARKET", "STOP"}:
                sls.append(trig)
        eff_sl = (max(sls) if side == "LONG" else min(sls)) if sls else None
        if algos is not None and eff_sl is None:
            safety_alerts.append(
                {
                    "priority": "P0",
                    "symbol": sym,
                    "code": "UNPROTECTED_POSITION_NO_HARD_SL",
                    "detail": f"{sym} {side} qty={qty} missing cloud STOP_MARKET",
                }
            )
        be_locked = bool(
            eff_sl is not None
            and entry > 0
            and ((side == "LONG" and eff_sl >= entry) or (side == "SHORT" and eff_sl <= entry))
        )
        if is_gold_symbol(sym):
            gold_used += 1
            gold_gross_notional += notional
            if not be_locked:
                gold_unbe += 1
        elif not be_locked:
            regular_unbe += 1

        grow = be_guards_map.get((sym, side)) or {}
        pol = grow.get("policy") if isinstance(grow.get("policy"), dict) else {}
        fact_positions.append(
            {
                "symbol": sym,
                "bucket": bucket,
                "side": side,
                "qty": qty,
                "entry": entry,
                "mark": mark,
                "notional_usdt": round(notional, 2),
                "upnl": round(upnl, 4),
                "hard_sl_price": eff_sl,
                "be_locked": be_locked,
                "exit_engine_version": str(pol.get("policy_version") or grow.get("policy_version") or "M2_Champ_v7"),
                "exit_stage": str(pol.get("stage") or grow.get("stage") or "UNMANAGED"),
            }
        )

    # Order facts (pure numeric facts, zero reprice/swap suggestions)
    fact_orders: list[dict[str, Any]] = []
    for o in pending_limits:
        sym = str(o.get("symbol", "")).upper()
        ep = _safe_float(o.get("price"))
        qty = _safe_float(o.get("origQty"))
        side = str(o.get("side", "")).upper()
        upd_ms = int(o.get("updateTime") or o.get("time") or 0)
        age_min = round(max(0.0, (now_ms - upd_ms) / 60000.0), 1) if upd_ms > 0 else None
        meta = by_sym_meta.get(sym) or {}
        ref_px = meta.get("mark_price") or meta.get("last_trade_price") or meta.get("last_price")
        atr1h = _atr_safe(sym_data.get(sym, {}).get("kl1h") or [])
        dist_pct = round((float(ref_px) - ep) / ep * 100.0, 3) if (ref_px and ep > 0) else None
        dist_atr = round(abs(float(ref_px) - ep) / atr1h, 2) if (ref_px and ep > 0 and atr1h > 0) else None
        fact_orders.append(
            {
                "symbol": sym,
                "order_id": int(o.get("orderId") or 0),
                "side": side,
                "price": ep,
                "qty": qty,
                "ref_price": ref_px,
                "dist_pct": dist_pct,
                "dist_atr": dist_atr,
                "age_min": age_min,
            }
        )

    # Build strictly symmetric neutral observations
    observations: list[dict[str, Any]] = []
    for sym, reasons in selected:
        meta = by_sym_meta.get(sym)
        bundle = sym_data.get(sym) or {}
        kl1h = bundle.get("kl1h")
        kl4h = bundle.get("kl4h")
        ref_px = None
        if meta:
            ref_px = meta.get("mark_price") or meta.get("last_trade_price") or meta.get("last_price")
        if ref_px is None and isinstance(kl1h, list) and kl1h:
            try:
                ref_px = float(kl1h[-1][4])
            except Exception:
                ref_px = None
        atr1h_v = _atr_safe(kl1h) if isinstance(kl1h, list) and kl1h else 0.0

        m_up = None
        m_dn = None
        m_up_err: str | None = None
        m_dn_err: str | None = None
        if ref_px and float(ref_px) > 0:
            rpx = float(ref_px)
            ref_sl = max(rpx * 0.015, atr1h_v * 1.6)
            try:
                m_up = get_macro_structure_cached(
                    client,
                    settings,
                    symbol=sym,
                    direction="LONG",
                    entry_price=rpx,
                    stop_price=rpx - ref_sl,
                    mark_price=rpx,
                    atr_1h=atr1h_v or rpx * 0.008,
                    kl1h=kl1h if isinstance(kl1h, list) else [],
                    kl4h=kl4h if isinstance(kl4h, list) else None,
                    kl1d=None,
                    now_ms=now_ms,
                )
            except Exception as exc:
                m_up_err = str(exc)
            try:
                m_dn = get_macro_structure_cached(
                    client,
                    settings,
                    symbol=sym,
                    direction="SHORT",
                    entry_price=rpx,
                    stop_price=rpx + ref_sl,
                    mark_price=rpx,
                    atr_1h=atr1h_v or rpx * 0.008,
                    kl1h=kl1h if isinstance(kl1h, list) else [],
                    kl4h=kl4h if isinstance(kl4h, list) else None,
                    kl1d=None,
                    now_ms=now_ms,
                )
            except Exception as exc:
                m_dn_err = str(exc)
        else:
            m_up_err = "missing_reference_price"
            m_dn_err = "missing_reference_price"

        observations.append(
            build_symbol_observation(
                symbol=sym,
                selection_reasons=reasons,
                meta=meta,
                sym_bundle=bundle,
                macro_up=m_up,
                macro_up_error=m_up_err,
                macro_dn=m_dn,
                macro_dn_error=m_dn_err,
                as_of_utc=now_dt_utc,
                data_gaps=data_gaps,
            )
        )

    tier = compute_autonomous_tier_limits(risk_equity)
    risk_block = {
        "equity_usdt": round(equity, 2),
        "risk_equity_usdt": round(risk_equity, 2),
        "available_usdt": round(avail, 2),
        "tier": tier["tier"],
        "max_single_risk_pct": tier["risk_pct"],
        "max_single_risk_usdt": tier["max_risk_usdt"],
        "portfolio_risk_pct": tier.get("portfolio_risk_pct"),
        "core_risk_pct": tier.get("core_risk_pct"),
        "gold_risk_pct": tier.get("gold_risk_pct"),
        "total_with_core_pct": tier.get("total_with_core_pct"),
        "daily_fuse_pct": tier["daily_fuse_pct"],
        "daily_loss_limit_usdt": tier["daily_loss_limit_usdt"],
        "regular_slots_total": int(tier.get("max_positions") or 3),
        "regular_unbe_count": regular_unbe,
        "positions_total": len(fact_positions),
        "gold_slots_total": 2,
        "gold_used": gold_used,
        "gold_unbe_count": gold_unbe,
        "gold_notional_x": round(gold_gross_notional / risk_equity, 2) if risk_equity > 0 else 0.0,
        "gold_max_notional_x": 8.0,
        "us_equity_status": session_ctx.get("us_equity_status"),
        "is_us_equity_blocked": bool(session_ctx.get("is_us_equity_blocked")),
        "comex_gold_status": (comex_sess or {}).get("status"),
        "data_safety_block": data_safety_block,
        "exit_engine_version": "M2_Champ_v7",
    }

    payload = build_facts_view(
        as_of_utc=now_dt_utc,
        coverage=coverage,
        risk=risk_block,
        positions=fact_positions,
        orders=fact_orders,
        observations=observations,
        data_gaps=data_gaps,
        external_intel=external_intel,
        safety_alerts=safety_alerts,
    )
    if persist_snapshot:
        saved = persist_fact_snapshot(settings.data_dir, payload)
        payload["persisted_path"] = str(saved)
        # Also mirror immutable snapshot & opportunity universe into SQLite when decision cards enabled (fault-isolated)
        try:
            from .decision_store import DecisionStore, is_decision_cards_enabled
            from .state_store import default_state_store

            if is_decision_cards_enabled():
                ds = DecisionStore(default_state_store(settings.data_dir))
                ds.save_fact_snapshot(payload)
                ds.record_opportunity_universe(
                    snapshot_id=payload["snapshot_id"],
                    entries=[
                        {"symbol": o["symbol"], "evaluated": False, "skip_reason": "PENDING_TRADER_REVIEW"}
                        for o in payload.get("observations") or []
                    ],
                    now_utc=now_dt_utc,
                )
        except Exception:
            pass
    return payload


def run_pulse_dual_view(
    client: BinanceClient,
    settings: Settings,
    *,
    top_challengers: int = 4,
    now_utc: datetime | None = None,
    external_intel: dict[str, Any] | None = None,
    persist_snapshot: bool = False,
    seed_override: str | None = None,
) -> dict[str, Any]:
    """Collect ONE shared exchange snapshot and emit BOTH `facts` and `legacy` views.

    Used for regression parity & shadow comparison without double-polling Binance APIs.
    """
    if now_utc is None:
        now_dt_utc = datetime.now(timezone.utc)
    elif now_utc.tzinfo is None:
        now_dt_utc = now_utc.replace(tzinfo=timezone.utc)
    else:
        now_dt_utc = now_utc.astimezone(timezone.utc)

    acct = client.get_futures_account()
    raw_pos = client.get_futures_positions()
    open_orders = client.get_futures_open_orders()
    scan, scan_ctx = MarketScanner(client, settings).scan_with_context(
        min_quote_volume=50_000_000.0,
        top_n=12,
        include_session_equity=True,
    )
    shared_raw = {
        "acct": acct,
        "raw_pos": raw_pos,
        "open_orders": open_orders,
        "scan": scan,
        "scan_ctx": scan_ctx,
    }
    facts_rep = run_facts_pulse(
        client,
        settings,
        now_utc=now_dt_utc,
        external_intel=external_intel,
        persist_snapshot=persist_snapshot,
        seed_override=seed_override,
        _shared_raw=shared_raw,
    )
    legacy_rep = run_active_pulse(
        client,
        settings,
        top_challengers=top_challengers,
        now_utc=now_dt_utc,
        _shared_raw=shared_raw,
    )
    if external_intel is not None:
        legacy_rep["tg_intel"] = external_intel
    return {
        "as_of_utc": facts_rep["as_of_utc"],
        "snapshot_id": facts_rep["snapshot_id"],
        "facts": facts_rep,
        "legacy": legacy_rep,
    }


def format_pulse_report(rep: dict[str, Any]) -> str:
    reg = rep.get("regime") or {}
    sess = rep.get("session") or {}
    bms = rep.get("benchmarks") or {}
    us_st = sess.get("us_equity_status")
    us_tag = f" | 美股=`{us_st}`" if us_st else ""
    lines: list[str] = [
        f"### 主动活水脉搏体检 (净值 `{rep['equity_usdt']:.2f} U` | 风控净值 `{rep.get('risk_equity_usdt', rep['equity_usdt']):.2f} U` | 可用 `{rep['available_usdt']:.2f} U`)",
        f"- **体制与时段**: `{reg.get('regime', 'UNKNOWN')}` (BTC 4h `{reg.get('btc_4h_trend', '?')}` ADX=`{reg.get('btc_4h_adx')}` 广度涨 `{reg.get('breadth_up_pct')}%`) | `{sess.get('session_label', '-')}`{us_tag}",
        f"- **板块基准 24h**: BTC `{bms.get('BTCUSDT', rep['btc_change_24h_pct']):+.2f}%` | 美股篮子 `{bms.get('US_EQUITY_BASKET', 0.0):+.2f}%` | 港中AI `{bms.get('CN_HK_AI_BASKET', 0.0):+.2f}%` | 黄金 `{bms.get('XAUUSDT', 0.0):+.2f}%`",
    ]
    aq = rep.get("action_queue", [])
    if aq:
        lines.append("\n#### ⚡ 待决策行动队列 (MUST REVIEW)")
        for item in aq:
            lines.append(f"- **[{item['priority']}] {item['symbol']}** ({item['type']}) → **{item['action']}**：{item['reason']}")
    else:
        lines.append("\n- ✅ **待决策队列清空**：在途持仓与挂单均处于健康可成交区。")

    gi = rep.get("gold_intel")
    if isinstance(gi, dict) and gi.get("mark_price"):
        cs = gi.get("comex_session") or {}
        gs = gi.get("slots") or {}
        up_w = gi.get("upper_wall")
        dn_w = gi.get("lower_wall")
        up_s = f"{up_w['type']}@{up_w['price']}(~{up_w['room_r']}R)" if up_w else "OPEN_SKY"
        dn_s = f"{dn_w['type']}@{dn_w['price']}(~{dn_w['room_r']}R)" if dn_w else "OPEN_SKY"
        bid_w = gi.get("top_bid_wall")
        ask_w = gi.get("top_ask_wall")
        depth_s = (
            f"买墙 `{bid_w['price']}`(${bid_w['usdt']/1000:.0f}k) / 卖墙 `{ask_w['price']}`(${ask_w['usdt']/1000:.0f}k)"
            if (bid_w and ask_w)
            else "-"
        )
        fr_s = f"{gi['funding_rate_pct']:+.4f}%" if gi.get("funding_rate_pct") is not None else "-"
        s2_lbl = "已解锁✅(可顺势滚仓/战术短单)" if gs.get("slot2_unlocked") else ("已满(2/2)" if gs.get("used", 0) >= 2 else "锁定(待1号主槽保本)")
        comex_warn = f"⚠️`{cs.get('status')}`" if cs.get("is_thin_liquidity") else f"`{cs.get('status', 'COMEX_OPEN')}`"
        lines.append("\n#### 0) 黄金专属常驻情报栏 (XAUUSDT · 纯客观情报，方向与双槽裁决归 AI)")
        lines.append(
            f"- **盘面与波动**: 现价 `{gi['mark_price']}` (`{gi.get('change_24h_pct', 0.0):+.2f}%`) | 4h `{gi.get('trend_4h')}` "
            f"(1hE20=`{gi.get('ema20_1h')}`, 4hE20=`{gi.get('ema20_4h')}`) | ATR 1h=`{gi.get('atr_1h_pct')}%` / 4h=`{gi.get('atr_4h_pct')}%`"
        )
        lines.append(
            f"- **结构与盘口**: 上阻 `{up_s}` | 下撑 `{dn_s}` | 点差 `{gi.get('spread_bps')}bps` | {depth_s} | 资金费 `{fr_s}`"
        )
        lines.append(
            f"- **时段与双槽**: COMEX {comex_warn} | 黄金槽 `{gs.get('used', 0)}/{gs.get('max', 2)}` (未保本 `{gs.get('un_be', 0)}` · 2号机动槽:{s2_lbl} · 总名义 `{gs.get('notional_x_risk_equity', 0):.2f}x / 8.0x`)"
        )

    ca = rep.get("core_anchors") or []
    if ca:
        lines.append("\n#### 0B) 核心锚点大周期与筹码全景 (BTC / ETH / SOL · 纯客观无打分)")
        for a in ca:
            e4_200 = f"4hE200={a['ema4h_200']}({a['dist_4h_ema200_pct']:+.1f}%)" if a.get("ema4h_200") else "4hE200=-"
            e1d_50 = f"1dE50={a['ema1d_50']}({a['dist_1d_ema50_pct']:+.1f}%)" if a.get("ema1d_50") else "1dE50=-"
            fr_a = f"{a['funding_rate_pct']:+.4f}%" if a.get("funding_rate_pct") is not None else "-"
            oi_a = f"{a['oi4h_pct']:+.2f}%" if a.get("oi4h_pct") is not None else "-"
            lsr_a = a.get("lsr") if a.get("lsr") is not None else "-"
            top_a = a.get("top") if a.get("top") is not None else "-"
            mk_a = a.get("mark_price") if a.get("mark_price") is not None else "缺失"
            k1_a = a.get("kline_1h_close") if a.get("kline_1h_close") is not None else "缺失"
            chg_a = f"{a['change_24h_pct']:+.2f}%" if a.get("change_24h_pct") is not None else "缺失"
            lines.append(
                f"- `{a['symbol']}` 标记价 `{mk_a}` / 1h末价 `{k1_a}` (`{chg_a}`, 1hATR `{a.get('atr_1h_pct', '-')}%`) | "
                f"4h `{a.get('trend_4h')}` | {e4_200} / {e1d_50} | 上方结构 `{a.get('upper_wall')}` / 下方结构 `{a.get('lower_wall')}` | "
                f"费率 `{fr_a}` OI4h `{oi_a}` LSR `{lsr_a}` TOP `{top_a}`"
            )

    lines.append("\n#### 1) 持仓全生命周期体检")
    for p in rep.get("positions", []):
        be_tag = "已保本" if p["be_locked"] else "未保本"
        fl_tag = f" ⚠️`{','.join(p['flags'])}`" if p["flags"] else ""
        bleed_tag = f" | 资金费-{p['daily_funding_bleed_usdt']:.2f}U/日" if p.get("daily_funding_bleed_usdt", 0) >= 0.05 else ""
        hz_tag = f"[{p.get('horizon_label', '中线')}]"
        wall_tag = (
            f" | 墙=`{p.get('macro_regime')}` {p.get('wall_type')}@{p.get('nearest_wall_price')}(room={p.get('room_to_wall_r')}R)"
            if p.get("macro_regime")
            else ""
        )
        lines.append(
            f"- `{p['symbol']}` [{p.get('bucket', '?')}]{hz_tag} `{p['side']}` qty=`{p['qty']}` 标=`{p['mark']}` 浮盈=`{p['upnl']:+.2f}U` (~`{p.get('est_r', 0):+.1f}R`) | "
            f"{be_tag} SL=`{p['sl']}` (距 `{p['dist_sl_atr']}×ATR`, 追踪底线 `{p.get('req_trail_cb_min', '-')}%`){wall_tag}{bleed_tag}{fl_tag}"
        )

    lines.append("\n#### 2) 挂单活水体检（成交距离 / 零基反惯性闸门 / 换马）")
    if not rep.get("pending_orders"):
        lines.append("- 无待成交限价单")
    for o in rep.get("pending_orders", []):
        adv = o.get("reprice_advice", "KEEP")
        adv_str = f" → `{adv}`" + (f"(@{o['suggested_reprice_entry']})" if o.get("suggested_reprice_entry") else "")
        ofl_tag = f" ⚠️`{','.join(o['flags'])}`" if o.get("flags") else ""
        owall_tag = f" | `{o.get('macro_regime')}` room=`{o.get('room_to_wall_r')}R`" if o.get("macro_regime") else ""
        lines.append(
            f"- `[{o['verdict']}]` `{o['symbol']}` [{o.get('bucket', '?')}] #{o['order_id']} `{o['side']}@{o['entry']}` (现 `{o['last']}`, "
            f"距 `{o['dist_pct']:+.2f}%` / **`{o['dist_atr']}×ATR`**, 挂 `{o['age_min']:.0f}m`, 调`{o.get('reprice_count', 0)}`次){owall_tag}{adv_str}{ofl_tag}"
        )

    lines.append("\n#### 3) 全市场客观异动与双向博弈雷达（无黑箱打分 · 物理底线之外多空与反共识均由 AI 自主裁决）")
    for label, key in (("涨幅异动池", "long_challengers"), ("跌幅异动池", "short_challengers")):
        items = rep.get(key, [])
        if not items:
            lines.append(f"- {label}: 暂无高成交异动标的")
            continue
        for c in items:
            if c.get("already_pending"):
                tag = " [已在挂单]"
            elif c.get("gates_passed"):
                tag = ""
            else:
                tag = f" [物理底线:{';'.join(c.get('gate_failures', [])[:2])}]"
            wall_badge = f" {c['wall_warning_tag']}" if c.get("wall_warning_tag") else ""
            sess_note_tag = f" [⚠️{c['session_note']}]" if c.get("session_note") else ""
            ctx_notes = c.get("context_notes") or []
            ctx_str = f" ({', '.join(ctx_notes[:2])})" if ctx_notes else ""
            wall_info = ""
            if c.get("macro_regime"):
                mve_txt = (
                    f", 可行深接价=`{c['max_viable_entry']}`"
                    if (c.get("max_viable_entry") and c.get("macro_regime") != "BREAKOUT_TREND")
                    else ""
                )
                wall_info = (
                    f" | 结构=`{c['macro_regime']}` {c.get('wall_type')}@{c.get('nearest_wall_price')} "
                    f"(room=`{c.get('room_to_wall_r')}R`{mve_txt})"
                )
            fr_c = f"{c['funding_rate_pct']:+.3f}%" if c.get("funding_rate_pct") is not None else "-"
            lines.append(
                f"- **{label}** `{c['symbol']}` [{c.get('bucket', '?')}]{tag}{wall_badge}{sess_note_tag}{ctx_str} | "
                f"现价 `{c.get('last')}` (`{c.get('chg_24h_pct', 0):+.1f}%`, 24h位 `{c.get('range_pos_pct', '-')}%`) | "
                f"4h `{c.get('h4_trend', '?')}`{wall_info} | 板块RS=`{c.get('rs_vs_bench_pct', 0):+.1f}%` | "
                f"费率 `{fr_c}` LSR=`{c['lsr']}` TOP=`{c['top']}` OI4h=`{c['oi4h_pct']}%`"
            )

    efw = rep.get("extreme_funding_watch") or []
    if efw:
        lines.append("\n#### 3B) 极端费率与筹码拥挤雷达（反共识轧空/防砸观察）")
        for ef in efw:
            lines.append(
                f"- `{ef['symbol']}` 现价 `{ef['last']}` (`{ef['chg_24h_pct']:+.1f}%`, 24h位 `{ef['range_pos_pct']:.0f}%`, 量 `${ef['vol_m']}M`) | "
                f"费率 **`{ef['funding_rate_pct']:+.4f}%`** → {ef['crowding_hint']}"
            )

    if isinstance(rep.get("tg_intel"), dict):
        from .tg_intel import format_tg_pulse_block

        lines.append(format_tg_pulse_block(rep["tg_intel"]))

    return "\n".join(lines)


def _fetch_income_paginated(
    client: BinanceClient,
    start_ms: int,
    *,
    max_pages: int = 5,
    page_limit: int = 1000,
) -> list[dict[str, Any]]:
    """Fetch futures income records with safe pagination & deduplication (backward compatible with simple mocks)."""
    all_rows: list[dict[str, Any]] = []
    seen_keys: set[tuple[Any, ...]] = set()
    cursor_ms: int | None = start_ms

    for page_idx in range(max_pages):
        try:
            batch = client.get_futures_income(start_time_ms=cursor_ms, limit=page_limit)
        except TypeError:
            # Legacy mock compatibility: get_futures_income(limit=500)
            batch = client.get_futures_income(limit=500)
            return batch if isinstance(batch, list) else []
        except Exception:
            break

        if not isinstance(batch, list) or not batch:
            break

        max_ts = 0
        new_count = 0
        for row in batch:
            ts = int(row.get("time", 0) or 0)
            if ts > max_ts:
                max_ts = ts
            dedup_key = (
                row.get("tranId"),
                ts,
                row.get("incomeType"),
                row.get("symbol"),
                row.get("income"),
            )
            if dedup_key not in seen_keys:
                seen_keys.add(dedup_key)
                all_rows.append(row)
                new_count += 1

        if len(batch) < page_limit or new_count == 0 or max_ts <= (cursor_ms or 0):
            break
        cursor_ms = max_ts + 1
        if page_idx >= max_pages - 1:
            break

    return all_rows


def _build_symbol_source_map(
    client: BinanceClient,
    settings: Settings,
    traded_symbols: set[str],
    start_ms: int,
    store: Any | None,
) -> tuple[dict[str, str], list[dict[str, Any]]]:
    """Resolve symbol -> 'AI' | 'USER' | 'MIXED' using DeskStateStore tags/ledger, userTrades, and audit_log."""
    sym_sources: dict[str, set[str]] = {}
    ledger_rows: list[dict[str, Any]] = []

    # 1. Read order_tags & trade_ledger from DeskStateStore when available
    order_id_source: dict[tuple[str, int], str] = {}
    if store is not None:
        try:
            tags = store.list_order_tags() if hasattr(store, "list_order_tags") else []
            for t in tags or []:
                sym = str(t.get("symbol", "")).upper()
                oid = int(t.get("order_id", 0) or 0)
                src_raw = str(t.get("source") or "").upper()
                src = "AI" if src_raw in {"AI", "AI_AUTONOMOUS"} else ("USER" if src_raw else _parse_source_from_client_id(t.get("client_order_id")))
                if sym and oid > 0 and src:
                    order_id_source[(sym, oid)] = src
        except Exception:
            pass

        try:
            rows = store.list_trade_ledger() if hasattr(store, "list_trade_ledger") else []
            for r in rows or []:
                ts_val = r.get("closed_at_ms") or r.get("opened_at_ms") or 0
                if not ts_val:
                    iso_ts = str(r.get("closed_at") or r.get("opened_at") or "").strip()
                    if iso_ts:
                        try:
                            ts_val = int(datetime.fromisoformat(iso_ts.replace("Z", "+00:00")).timestamp() * 1000)
                        except Exception:
                            ts_val = 0
                if ts_val and int(ts_val) < start_ms:
                    continue
                ledger_rows.append(r)
                sym = str(r.get("symbol", "")).upper()
                src_raw = str(r.get("source") or "").upper()
                if sym:
                    if src_raw in {"AI", "AI_AUTONOMOUS"}:
                        sym_sources.setdefault(sym, set()).add("AI")
                    elif src_raw in {"USER", "UD", "UI", "EXT", "USER_DIRECTED"}:
                        sym_sources.setdefault(sym, set()).add("USER")
                    elif src_raw == "MIXED":
                        sym_sources.setdefault(sym, set()).update({"AI", "USER"})
        except Exception:
            pass

    # 2. Scan audit_log.jsonl for EXECUTED entry orders within window (covers pre-SQLite & cockpit orders)
    audit_sym_sources: dict[str, set[str]] = {}
    audit_path = settings.data_dir / "audit_log.jsonl"
    _user_approval_tokens = ("用户口头", "手动", "急单", "驾驶舱手动", "USER_DIRECTED")
    _maintenance_tokens = ("配平", "补齐", "移损", "回调幅度", "保本", "清理孤儿单", "sync ")
    if audit_path.exists():
        try:
            for line in audit_path.read_text(encoding="utf-8").splitlines()[-600:]:
                line = line.strip()
                if not line:
                    continue
                rec = json.loads(line)
                if rec.get("status") != "EXECUTED":
                    continue
                act = str(rec.get("action") or "")
                if act not in {"futures_bracket", "futures_order", "guard_oco"}:
                    continue
                ts_iso = str(rec.get("timestamp_utc") or "")
                if ts_iso:
                    try:
                        rec_ms = int(datetime.fromisoformat(ts_iso.replace("Z", "+00:00")).timestamp() * 1000)
                        # Include entries opened up to 24h before window start (positions closed inside window)
                        if rec_ms < start_ms - 86_400_000:
                            continue
                    except Exception:
                        pass
                sym = str(rec.get("symbol") or "").upper()
                if not sym or sym not in traded_symbols:
                    continue
                appr = str(rec.get("user_approval") or "")
                pid = str(rec.get("plan_id") or "")
                if any(tok in appr for tok in _user_approval_tokens) or pid.upper().startswith(("UD_", "UI_")):
                    audit_sym_sources.setdefault(sym, set()).add("USER")
                elif act in {"futures_bracket", "guard_oco"} or not any(tok in appr for tok in _maintenance_tokens):
                    audit_sym_sources.setdefault(sym, set()).add("AI")
        except Exception:
            pass

    for sym, srcs in audit_sym_sources.items():
        sym_sources.setdefault(sym, set()).update(srcs)

    # 3. Match orderId via get_futures_user_trades for traded symbols using order_tags
    #    - Explicit order_tags always count (AI / USER)
    #    - Untagged cloud SL/TP closing fills (realizedPnl != 0) do NOT falsely overwrite AI -> USER!
    #    - Untagged entry fills (realizedPnl == 0) only mark USER when symbol has no AI audit provenance
    if order_id_source and traded_symbols:
        for sym in sorted(traded_symbols):
            if sym == "ACCOUNT":
                continue
            try:
                trades = client.get_futures_user_trades(sym, start_time_ms=start_ms, limit=100)
                for tr in trades or []:
                    oid = int(tr.get("orderId", 0) or 0)
                    src = order_id_source.get((sym, oid))
                    rp = abs(float(tr.get("realizedPnl") or 0.0))
                    if src:
                        # Entry tags always attribute; exit-only maintenance tags don't pollute pure opposite side
                        if rp < 1e-12 or sym not in sym_sources:
                            sym_sources.setdefault(sym, set()).add(src)
                    elif rp < 1e-12 and "AI" not in audit_sym_sources.get(sym, set()):
                        # Untagged entry fill with no AI audit record implies external manual exchange order
                        sym_sources.setdefault(sym, set()).add("USER")
            except Exception:
                pass

    resolved: dict[str, str] = {}
    for sym in traded_symbols:
        srcs = sym_sources.get(sym)
        if not srcs:
            resolved[sym] = "MIXED"
        elif srcs == {"AI"}:
            resolved[sym] = "AI"
        elif srcs == {"USER"}:
            resolved[sym] = "USER"
        else:
            resolved[sym] = "MIXED"
    return resolved, ledger_rows


def _compute_missed_alpha_top3(
    client: BinanceClient,
    settings: Settings,
    excluded_symbols: set[str],
) -> list[dict[str, Any]]:
    """Find Top 3 cleanest liquid 24h market movers we did NOT trade or hold."""
    try:
        scan, ctx = MarketScanner(client, settings).scan_with_context(
            min_quote_volume=50_000_000.0,
            top_n=12,
            include_session_equity=True,
        )
        by_meta = ctx.get("by_symbol_meta") or {}
        pool = list(scan.clean_trends) + list(ctx.get("equity_candidates") or [])
        seen: set[str] = set()
        candidates: list[dict[str, Any]] = []
        for t in pool:
            if t.symbol in seen or t.symbol in excluded_symbols or t.symbol == "BTCUSDT":
                continue
            seen.add(t.symbol)
            if abs(t.change_24h_pct) < 3.0 or t.range_24h_pct > 35.0:
                continue
            meta = by_meta.get(t.symbol, {})
            candidates.append(
                {
                    "symbol": t.symbol,
                    "bucket": meta.get("bucket", "CRYPTO_ALT"),
                    "direction": "LONG" if t.change_24h_pct >= 0 else "SHORT",
                    "change_24h_pct": t.change_24h_pct,
                    "range_24h_pct": t.range_24h_pct,
                    "rs_vs_bench_pct": meta.get("rs_vs_bench_pct", t.rs_vs_btc_pct),
                    "quote_vol_m": round(t.quote_volume_24h / 1e6, 1),
                    "clean_score": t.clean_score,
                }
            )
        candidates.sort(key=lambda x: (abs(x["change_24h_pct"]), x["clean_score"]), reverse=True)
        return candidates[:3]
    except Exception:
        return []


def _summarize_shadows(store: Any | None) -> dict[str, Any]:
    if store is None or not hasattr(store, "list_shadow_trades"):
        return {
            "available": False,
            "total": 0,
            "open": 0,
            "settled": 0,
            "wins": 0,
            "losses": 0,
            "net_r": 0.0,
            "avg_r": 0.0,
            "by_tag": {},
        }
    try:
        rows = store.list_shadow_trades() or []
    except Exception:
        return {
            "available": False,
            "total": 0,
            "open": 0,
            "settled": 0,
            "wins": 0,
            "losses": 0,
            "net_r": 0.0,
            "avg_r": 0.0,
            "by_tag": {},
        }

    open_cnt = 0
    settled_cnt = 0
    wins = 0
    losses = 0
    net_r = 0.0
    by_tag: dict[str, dict[str, Any]] = {}

    for r in rows:
        st = str(r.get("status") or "OPEN").upper()
        tag = str(
            r.get("hypothesis_id")
            or r.get("variant")
            or r.get("hypothesis_tag")
            or r.get("tag")
            or "GENERAL"
        )
        tb = by_tag.setdefault(tag, {"total": 0, "settled": 0, "wins": 0, "net_r": 0.0})
        tb["total"] += 1
        if st in {"OPEN", "PENDING", "ACTIVE"}:
            open_cnt += 1
            continue
        settled_cnt += 1
        tb["settled"] += 1
        raw_r = (
            r.get("sim_r")
            if r.get("sim_r") is not None
            else (r.get("result_r") if r.get("result_r") is not None else r.get("pnl_r"))
        )
        pnl_r = _safe_float(raw_r)
        net_r += pnl_r
        tb["net_r"] = round(tb["net_r"] + pnl_r, 3)
        if pnl_r > 0:
            wins += 1
            tb["wins"] += 1
        elif pnl_r < 0:
            losses += 1

    avg_r = round(net_r / settled_cnt, 3) if settled_cnt > 0 else 0.0
    return {
        "available": True,
        "total": len(rows),
        "open": open_cnt,
        "settled": settled_cnt,
        "wins": wins,
        "losses": losses,
        "net_r": round(net_r, 3),
        "avg_r": avg_r,
        "by_tag": by_tag,
    }


def _load_hypotheses_summary(settings: Settings) -> dict[str, Any]:
    """Read review_hypotheses.json supporting both legacy and 4-state v2 schemas."""
    hyp_path = settings.data_dir / "review_hypotheses.json"
    promoted: list[dict[str, Any]] = []
    candidates: list[dict[str, Any]] = []
    graduated: list[dict[str, Any]] = []
    falsified: list[dict[str, Any]] = []
    max_core_rules = 7

    if hyp_path.exists():
        try:
            hobj = json.loads(hyp_path.read_text(encoding="utf-8"))
            max_core_rules = int(hobj.get("max_core_rules", 7) or 7)
            for h in hobj.get("hypotheses", []):
                status = str(h.get("status") or "").upper()
                sup_samples = h.get("supporting_samples")
                cnt_samples = h.get("counter_samples")
                ev_cnt = len(sup_samples) if isinstance(sup_samples, list) else int(h.get("evidence_count", 0) or 0)
                ctr_cnt = len(cnt_samples) if isinstance(cnt_samples, list) else int(h.get("counter_evidence_count", 0) or 0)
                item = {
                    "id": h.get("hypothesis_id"),
                    "title": h.get("title"),
                    "status": status,
                    "category": h.get("category", "STRATEGY_RULE"),
                    "evidence": ev_cnt,
                    "threshold": int(h.get("threshold", 3) or 3),
                    "counter": ctr_cnt,
                }
                if status == "PROMOTED":
                    promoted.append(item)
                elif status in {"CANDIDATE", "PENDING_AUDIT"}:
                    candidates.append(item)
                elif status in {"GRADUATED", "CODE_GRADUATED"}:
                    graduated.append(item)
                elif status in {"FALSIFIED", "REJECTED_EMPIRICALLY"}:
                    falsified.append(item)
            for f in hobj.get("falsified_registry", []) or []:
                falsified.append(
                    {
                        "id": f.get("hypothesis_id") or f.get("id") or "FALSIFIED",
                        "title": f.get("title") or f.get("summary") or str(f),
                        "status": "FALSIFIED",
                    }
                )
        except Exception:
            pass

    return {
        "max_core_rules": max_core_rules,
        "promoted": promoted,
        "candidates": candidates,
        "graduated": graduated,
        "falsified": falsified,
    }


def compute_scorecard(
    client: BinanceClient,
    settings: Settings,
    *,
    days: int = 7,
    with_shadows: bool = False,
    include_missed_alpha: bool = True,
    campaign_mode: bool = False,
) -> dict[str, Any]:
    """Build a hard-numbers trading & evolution scorecard over the last N days (BJT),
    with paginated income, AI/USER/MIXED ledger split, Missed Alpha Top 3, and optional shadow summary.
    """
    now_bjt = datetime.now(BJT)
    start_bjt = (now_bjt - timedelta(days=max(1, int(days)) - 1)).replace(hour=0, minute=0, second=0, microsecond=0)
    start_ms = int(start_bjt.timestamp() * 1000)

    # Respect handover baseline if newer than window start
    baseline_path = settings.data_dir / "daily_fuse_baseline.json"
    baseline_iso: str | None = None
    if baseline_path.exists():
        try:
            bobj = json.loads(baseline_path.read_text(encoding="utf-8"))
            raw_iso = str(bobj.get("reset_after_utc") or "").strip()
            if raw_iso:
                b_dt = datetime.fromisoformat(raw_iso.replace("Z", "+00:00"))
                b_ms = int(b_dt.timestamp() * 1000)
                if b_ms > start_ms:
                    start_ms = b_ms
                    baseline_iso = raw_iso
        except Exception:
            pass

    acct = client.get_futures_account()
    equity = _safe_float(acct.get("totalMarginBalance"))
    upnl = _safe_float(acct.get("totalUnrealizedProfit"))

    incomes = _fetch_income_paginated(client, start_ms)
    realized = 0.0
    commission = 0.0
    funding = 0.0
    by_symbol: dict[str, dict[str, Any]] = {}
    win_fills = 0
    loss_fills = 0
    gross_win = 0.0
    gross_loss = 0.0

    for row in incomes:
        ts = int(row.get("time", 0) or 0)
        if ts < start_ms:
            continue
        itype = str(row.get("incomeType", "")).upper()
        sym = str(row.get("symbol", "") or "ACCOUNT").upper()
        val = _safe_float(row.get("income"))
        sb = by_symbol.setdefault(
            sym,
            {
                "realized": 0.0,
                "commission": 0.0,
                "funding": 0.0,
                "net": 0.0,
                "fills": 0,
                "gross_win": 0.0,
                "gross_loss": 0.0,
            },
        )
        if itype == "REALIZED_PNL":
            realized += val
            sb["realized"] += val
            sb["fills"] += 1
            if val > 0:
                win_fills += 1
                gross_win += val
                sb["gross_win"] += val
            elif val < 0:
                loss_fills += 1
                gross_loss += abs(val)
                sb["gross_loss"] += abs(val)
        elif itype == "COMMISSION":
            commission += val
            sb["commission"] += val
        elif itype == "FUNDING_FEE":
            funding += val
            sb["funding"] += val
        sb["net"] = round(sb["realized"] + sb["commission"] + sb["funding"], 4)

    # Attribution: AI / USER / MIXED
    store = _open_state_store_safe(settings)
    traded_syms = {s for s in by_symbol if s != "ACCOUNT"}
    sym_source_map, ledger_rows = _build_symbol_source_map(client, settings, traded_syms, start_ms, store)

    by_source: dict[str, dict[str, Any]] = {
        k: {
            "realized": 0.0,
            "commission": 0.0,
            "funding": 0.0,
            "net": 0.0,
            "gross_win": 0.0,
            "gross_loss": 0.0,
            "fills": 0,
            "profit_factor": 0.0,
            "fee_drag_pct": 0.0,
            "symbols": [],
        }
        for k in ("AI", "USER", "MIXED")
    }
    for sym, d in by_symbol.items():
        src = sym_source_map.get(sym, "MIXED") if sym != "ACCOUNT" else "MIXED"
        d["source"] = src
        bucket_s = by_source[src]
        bucket_s["realized"] += d["realized"]
        bucket_s["commission"] += d["commission"]
        bucket_s["funding"] += d["funding"]
        bucket_s["gross_win"] += d["gross_win"]
        bucket_s["gross_loss"] += d["gross_loss"]
        bucket_s["fills"] += d["fills"]
        if sym != "ACCOUNT":
            bucket_s["symbols"].append(sym)

    for src, bs in by_source.items():
        bs["realized"] = round(bs["realized"], 4)
        bs["commission"] = round(bs["commission"], 4)
        bs["funding"] = round(bs["funding"], 4)
        bs["net"] = round(bs["realized"] + bs["commission"] + bs["funding"], 4)
        bs["gross_win"] = round(bs["gross_win"], 4)
        bs["gross_loss"] = round(bs["gross_loss"], 4)
        bs["profit_factor"] = round(bs["gross_win"] / bs["gross_loss"], 2) if bs["gross_loss"] > 1e-9 else (99.0 if bs["gross_win"] > 0 else 0.0)
        bs["fee_drag_pct"] = round(abs(bs["commission"]) / bs["gross_win"] * 100.0, 1) if bs["gross_win"] > 1e-9 else 0.0

    net_total = realized + commission + funding
    pf = round(gross_win / gross_loss, 2) if gross_loss > 1e-9 else (99.0 if gross_win > 0 else 0.0)
    fee_drag_pct = round(abs(commission) / gross_win * 100.0, 1) if gross_win > 1e-9 else 0.0

    # Missed Alpha Top 3 (exclude symbols we traded or currently hold)
    held_syms: set[str] = set()
    try:
        for p in client.get_futures_positions():
            if abs(_safe_float(p.get("positionAmt"))) > 1e-12:
                held_syms.add(str(p.get("symbol", "")).upper())
    except Exception:
        pass
    missed_alpha = _compute_missed_alpha_top3(client, settings, traded_syms | held_syms) if include_missed_alpha else []

    # Hypothesis funnel & shadow summary
    hyp = _load_hypotheses_summary(settings)
    shadow_summary = _summarize_shadows(store) if with_shadows else None

    sym_rows = sorted(
        [
            {
                "symbol": k,
                "source": d.get("source", "MIXED"),
                "realized": round(d["realized"], 4),
                "commission": round(d["commission"], 4),
                "funding": round(d["funding"], 4),
                "net": round(d["net"], 4),
                "fills": d["fills"],
            }
            for k, d in by_symbol.items()
        ],
        key=lambda x: x["net"],
        reverse=True,
    )

    out: dict[str, Any] = {
        "window_days": days,
        "since_bjt": datetime.fromtimestamp(start_ms / 1000.0, BJT).strftime("%Y-%m-%d %H:%M"),
        "baseline_applied": baseline_iso,
        "income_rows_fetched": len(incomes),
        "equity_usdt": round(equity, 2),
        "unrealized_pnl_usdt": round(upnl, 2),
        "realized_pnl_usdt": round(realized, 4),
        "commission_usdt": round(commission, 4),
        "funding_usdt": round(funding, 4),
        "net_realized_usdt": round(net_total, 4),
        "gross_win_usdt": round(gross_win, 4),
        "gross_loss_usdt": round(gross_loss, 4),
        "profit_factor": pf,
        "fee_drag_pct_of_gross_win": fee_drag_pct,
        "win_fills": win_fills,
        "loss_fills": loss_fills,
        "by_source": by_source,
        "ledger_trade_count": len(ledger_rows),
        "by_symbol": sym_rows,
        "missed_alpha_top3": missed_alpha,
        "hypotheses_promoted": len(hyp["promoted"]),
        "hypotheses_max_core": hyp["max_core_rules"],
        "hypotheses_graduated": len(hyp["graduated"]),
        "hypotheses_falsified": len(hyp["falsified"]),
        "hypotheses_candidates": hyp["candidates"],
    }
    if with_shadows:
        out["shadow_summary"] = shadow_summary
    if campaign_mode:
        try:
            from .attribution import reconstruct_campaigns_and_allocate

            all_trades: list[dict[str, Any]] = []
            for sym in sorted(traded_syms):
                if sym == "ACCOUNT":
                    continue
                try:
                    t_rows = client.get_futures_user_trades(sym, limit=200)
                    if isinstance(t_rows, list):
                        all_trades.extend(t_rows)
                except Exception:
                    pass
            order_lineage: dict[int, dict[str, Any]] = {}
            if store is not None and hasattr(store, "list_order_tags"):
                try:
                    for tg in store.list_order_tags(limit=1000) or []:
                        oid = int(tg.get("order_id") or 0)
                        if oid <= 0:
                            continue
                        tmeta = tg.get("meta") if isinstance(tg.get("meta"), dict) else {}
                        src_raw = str(tg.get("source") or "").upper()
                        cohort = (
                            "AI_AUTO"
                            if src_raw in {"AI", "AI_AUTONOMOUS"}
                            else ("USER_DIRECTED" if src_raw in {"USER", "UD", "UI", "USER_DIRECTED"} else "UNKNOWN")
                        )
                        order_lineage[oid] = {
                            "source_cohort": cohort,
                            "client_order_id": tg.get("client_order_id"),
                            "parent_order_id": tmeta.get("origin_order_id"),
                            "card_id": tmeta.get("card_id"),
                            "initial_sl": tmeta.get("stop_loss") or tmeta.get("initial_sl"),
                            "user_exposed": bool(tmeta.get("user_exposed")),
                        }
                except Exception:
                    pass
            out["campaign_attribution"] = reconstruct_campaigns_and_allocate(
                trades=all_trades,
                incomes=incomes,
                order_lineage=order_lineage,
                window_start_ms=start_ms,
                store=store,
            )
        except Exception as exc:
            out["campaign_attribution"] = {"error": str(exc)}
    return out


def format_scorecard(sc: dict[str, Any]) -> str:
    lines = [
        f"### 实盘进化成绩单 (自 `{sc['since_bjt']} BJT` 起 · 当前净值 `{sc['equity_usdt']:.2f} U` / 浮盈 `{sc['unrealized_pnl_usdt']:+.2f} U`)",
        f"- **总计已实现净盈亏**: **`{sc['net_realized_usdt']:+.4f} U`** (毛平仓 `{sc['realized_pnl_usdt']:+.4f} U` | 手续费 `{sc['commission_usdt']:+.4f} U` | 资金费 `{sc['funding_usdt']:+.4f} U`)",
        f"- **总盈利效率**: 盈亏因子 PF=`{sc['profit_factor']}` (毛盈 `+{sc['gross_win_usdt']:.2f}U` / 毛亏 `-{sc['gross_loss_usdt']:.2f}U`) | 手续费吞噬毛盈 **`{sc['fee_drag_pct_of_gross_win']}%`** (红线 `15%`)",
    ]

    by_src = sc.get("by_source") or {}
    if by_src:
        lines.append("\n#### 分账归因（AI 自主 vs 用户指令/手动 vs 混合）")
        for key, label in (("AI", "AI 自主单"), ("USER", "用户指令/手动"), ("MIXED", "混合/未标")):
            row = by_src.get(key)
            if not row or (row["fills"] == 0 and abs(row["net"]) < 1e-6):
                continue
            lines.append(
                f"- **{label}**: 净 **`{row['net']:+.4f} U`** | PF=`{row['profit_factor']}` | 费占比 `{row['fee_drag_pct']}%` | "
                f"平仓 `{row['realized']:+.4f}` / 费 `{row['commission']:+.4f}` / 资金费 `{row['funding']:+.4f}` ({', '.join(row['symbols']) or '-'})"
            )

    if sc.get("by_symbol"):
        lines.append("\n#### 分币种实盘净贡献")
        for r in sc["by_symbol"]:
            src_tag = f"[{r.get('source', 'MIXED')}]"
            lines.append(
                f"- `{r['symbol']}` {src_tag}: 净 **`{r['net']:+.4f} U`** (平仓 `{r['realized']:+.4f}` | 费 `{r['commission']:+.4f}` | 资金费 `{r['funding']:+.4f}`)"
            )

    missed = sc.get("missed_alpha_top3") or []
    if missed:
        lines.append("\n#### 过去 24h 全市场错过的最大行情 Top 3 (Missed Alpha)")
        for m in missed:
            lines.append(
                f"- `{m['symbol']}` [{m['bucket']}] `{m['direction']}` **`{m['change_24h_pct']:+.2f}%`** (振幅 `{m['range_24h_pct']:.1f}%` | "
                f"板块RS `{m['rs_vs_bench_pct']:+.1f}%` | 成交 `${m['quote_vol_m']}M`)"
            )

    sh = sc.get("shadow_summary")
    if isinstance(sh, dict):
        lines.append("\n#### 反事实影子盘对照汇总 (`--with-shadows`)")
        if not sh.get("available"):
            lines.append("- 暂无影子盘数据库记录（`desk_state.db` 尚未产生 `shadow_trades`）")
        else:
            lines.append(
                f"- 总计 `{sh['total']}` 笔 (在途 `{sh['open']}` / 已结 `{sh['settled']}` | 胜 `{sh['wins']}` / 负 `{sh['losses']}`) | "
                f"累计净 **`{sh['net_r']:+.2f}R`** (均笔 `{sh['avg_r']:+.2f}R`)"
            )
            for tag, td in (sh.get("by_tag") or {}).items():
                lines.append(f"  - `{tag}`: 已结 `{td['settled']}/{td['total']}` | 胜 `{td['wins']}` | 净 `{td['net_r']:+.2f}R`")

    max_core = sc.get("hypotheses_max_core", 7)
    grad_cnt = sc.get("hypotheses_graduated", 0)
    fals_cnt = sc.get("hypotheses_falsified", 0)
    lines.append(
        f"\n#### 进化漏斗状态（活跃核心 `{sc['hypotheses_promoted']}/{max_core}` · 代码毕业 `{grad_cnt}` · 已证伪 `{fals_cnt}` · 观察中 `{len(sc['hypotheses_candidates'])}`）"
    )
    for c in sc.get("hypotheses_candidates", []):
        lines.append(f"- `{c['id']}` (`{c['evidence']}/{c['threshold']}` · 反例 `{c['counter']}`): {c['title']}")
    return "\n".join(lines)


def build_boot_dna(
    settings: Settings,
    *,
    client: BinanceClient | None = None,
    pulse_report: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build single-source-of-truth session DNA hydration payload (for `ba.py pulse --boot`)."""
    now_bjt = datetime.now(BJT)
    session_ctx = _session_clock_context(now_bjt)
    taxonomy = load_taxonomy_safe(settings.data_dir)
    hyp = _load_hypotheses_summary(settings)

    equity = 0.0
    wallet = 0.0
    avail = 0.0
    positions_brief: list[dict[str, Any]] = []

    if pulse_report is not None:
        equity = _safe_float(pulse_report.get("equity_usdt"))
        wallet = _safe_float(pulse_report.get("risk_equity_usdt", equity))
        avail = _safe_float(pulse_report.get("available_usdt"))
        positions_brief = list(pulse_report.get("positions") or [])
    elif client is not None:
        try:
            acct = client.get_futures_account()
            equity = _safe_float(acct.get("totalMarginBalance"))
            wallet = _safe_float(acct.get("totalWalletBalance"))
            avail = _safe_float(acct.get("availableBalance"))
            for p in client.get_futures_positions():
                amt = _safe_float(p.get("positionAmt"))
                if abs(amt) > 1e-12:
                    positions_brief.append(
                        {
                            "symbol": str(p.get("symbol", "")).upper(),
                            "side": "LONG" if amt > 0 else "SHORT",
                            "qty": abs(amt),
                            "entry": _safe_float(p.get("entryPrice")),
                            "mark": _safe_float(p.get("markPrice")),
                            "upnl": round(_safe_float(p.get("unRealizedProfit")), 2),
                        }
                    )
        except Exception:
            pass

    risk_equity = min(wallet, equity) if (wallet > 0 and equity > 0) else max(wallet, equity)
    tier = compute_autonomous_tier_limits(risk_equity)

    active_oco_groups: list[dict[str, Any]] = []
    store = _open_state_store_safe(settings)
    if store is not None and hasattr(store, "list_active_oco_groups"):
        try:
            active_oco_groups = list(store.list_active_oco_groups() or [])
        except Exception:
            active_oco_groups = []

    gold_pos_b = [p for p in positions_brief if is_gold_symbol(p.get("symbol", ""))]
    reg_pos_b = [p for p in positions_brief if not is_gold_symbol(p.get("symbol", ""))]
    reg_unbe_b = sum(1 for p in reg_pos_b if not p.get("be_locked"))
    gold_unbe_b = sum(1 for p in gold_pos_b if not p.get("be_locked"))

    return {
        "generated_bjt": now_bjt.strftime("%Y-%m-%d %H:%M"),
        "exit_engine_version": "M2_Champ_v7",
        "session": session_ctx,
        "equity_usdt": round(equity, 2),
        "risk_equity_usdt": round(risk_equity, 2),
        "available_usdt": round(avail, 2),
        "tier": tier,
        "slot_summary": {
            "regular_total": int(tier.get("max_positions") or 3),
            "regular_open": len(reg_pos_b),
            "regular_unbe": reg_unbe_b,
            "gold_total": 2,
            "gold_open": len(gold_pos_b),
            "gold_unbe": gold_unbe_b,
            "gold_max_notional_x": 8.0,
            "gold_min_sl_pct": 1.0,
        },
        "positions": positions_brief,
        "active_oco_count": len(active_oco_groups),
        "taxonomy_buckets": list((taxonomy.get("buckets") or {}).keys()),
        "hypotheses": hyp,
    }


def format_boot_dna(
    settings_or_client: Any = None,
    settings: Settings | None = None,
    *,
    pulse_report: dict[str, Any] | None = None,
) -> str:
    """Format compact single-source-of-truth Session DNA card for `ba.py pulse --boot`.
    Accepts `(client, settings)`, `(settings,)`, `(pulse_report, settings)`, or `(dna_dict,)`.
    """
    dna: dict[str, Any]
    if isinstance(settings_or_client, dict) and "tier" in settings_or_client and "hypotheses" in settings_or_client:
        dna = settings_or_client
    else:
        client_obj: BinanceClient | None = None
        eff_settings: Settings | None = settings
        eff_rep: dict[str, Any] | None = pulse_report

        if isinstance(settings_or_client, Settings):
            eff_settings = settings_or_client
        elif isinstance(settings_or_client, dict):
            eff_rep = settings_or_client
        elif settings_or_client is not None and hasattr(settings_or_client, "get_futures_account"):
            client_obj = settings_or_client

        if eff_settings is None:
            from .config import load_settings

            eff_settings = load_settings()

        dna = build_boot_dna(eff_settings, client=client_obj, pulse_report=eff_rep)

    tier = dna["tier"]
    sess = dna["session"]
    hyp = dna["hypotheses"]
    port_cap = tier.get("portfolio_risk_pct")
    glob_cap = tier.get("total_with_core_pct")

    slots = dna.get("slot_summary") or {}
    lines = [
        f"### 🧬 Apex Desk OS 会话 DNA 水合卡 ({dna['generated_bjt']} BJT | 退出引擎 `{dna.get('exit_engine_version', 'M2_Champ_v7')}`)",
        f"- **实盘净值与实时档位（代码单源真相）**: 净值 `{dna['equity_usdt']:.2f} U` | 风控净值 `{dna['risk_equity_usdt']:.2f} U` | 可用 `{dna['available_usdt']:.2f} U`",
        f"  - 档位 **`{tier['tier']}`** | 单笔上限 `{tier['risk_pct']}%` (`{tier['max_risk_usdt']:.2f} U`) | 常规组合 `{port_cap if port_cap is not None else '-'}%` | 长期 {tier.get('core_risk_pct') or '—'}% | 黄金 {tier.get('gold_risk_pct') or '—'}% | 全局兜底 `{glob_cap if glob_cap is not None else '-'}%` | 全账户日硬熔断 **`-{tier['daily_fuse_pct']}%`** (`-{tier['daily_loss_limit_usdt']:.2f} U`, AI 软红灯 `-12%`)",
        f"  - 槽位容量与在途: 常规槽总容量 `{slots.get('regular_total', tier.get('max_positions', 3))}` (在途 `{slots.get('regular_open', 0)}`, 未保本 `{slots.get('regular_unbe', 0)}`) | 黄金双槽总容量 `{slots.get('gold_total', 2)}` (在途 `{slots.get('gold_open', 0)}`, 未保本 `{slots.get('gold_unbe', 0)}`, 名义 `<=8x` 且 `SL>=1.0%`)",
        f"- **当前时段与在途状态**: `{sess['session_label']}` | 持仓 `{len(dna['positions'])}` 笔 | 活跃 OCO 赛马组 `{dna['active_oco_count']}`",
    ]
    for p in dna["positions"]:
        be_lbl = "已保本" if p.get("be_locked") else ""
        lines.append(
            f"  - `{p['symbol']} {p['side']}` qty=`{p['qty']}` 标=`{p['mark']}` 浮盈=`{p['upnl']:+.2f}U` {be_lbl}".rstrip()
        )

    lines.append(f"- **资产 6 桶去重**: `{', '.join(dna['taxonomy_buckets'])}`（同桶禁双未保本同向；黄金独立双槽名义 `<=8x`）")
    lines.append(
        "- **铁律底线**: 100% 纯 Maker `GTX`；云端单一硬损 `STOP_MARKET(closePosition=True)` 且 `>=1.3×1h ATR`；退出由 8890 本地 `M2_Champ` 4 态引擎托管（禁与云端 `TRAILING_STOP_MARKET` 并存）；平行比较「多头 / 空头 / 观望」三假设，不迎合、不强开。"
    )

    promoted = hyp.get("promoted") or []
    lines.append(
        f"- **活跃核心规则 ({len(promoted)}/{hyp.get('max_core_rules', 7)})**（代码毕业 `{len(hyp.get('graduated') or [])}` · 观察池 `{len(hyp.get('candidates') or [])}` · 证伪墓地 `{len(hyp.get('falsified') or [])}`）:"
    )
    for h in promoted:
        lines.append(f"  - `{h['id']}`: {h['title']}")

    falsified = hyp.get("falsified") or []
    if falsified:
        lines.append("- **已证伪禁区（严禁重犯）**: " + "；".join(f"`{x['id']}` {x['title']}" for x in falsified[:3]))

    return "\n".join(lines)


def compute_trade_autopsy(
    client: BinanceClient,
    settings: Settings,
    *,
    days: int = 7,
    symbol: str | None = None,
    post_exit_hours: int = 12,
) -> dict[str, Any]:
    """Institutional prop-desk post-exit trade autopsy (MAE/MFE, Exit Efficiency, Post-Exit Drift)."""
    now_ms = int(time.time() * 1000)
    default_start_ms = int(
        datetime(2026, 12, 21, 5, 10, 0, tzinfo=timezone.utc).timestamp() * 1000
    )
    lookback_ms = now_ms - max(1, int(days)) * 86400 * 1000
    start_ms = max(default_start_ms, lookback_ms)

    symbols_to_check: list[str] = []
    if symbol:
        symbols_to_check = [symbol.strip().upper()]
    else:
        try:
            incomes = client.get_futures_income(start_time_ms=start_ms, limit=500)
            seen_syms: set[str] = set()
            for row in incomes if isinstance(incomes, list) else []:
                s = str(row.get("symbol") or "").upper()
                if s and s not in seen_syms and str(row.get("incomeType") or "") == "REALIZED_PNL":
                    seen_syms.add(s)
                    symbols_to_check.append(s)
        except Exception:
            symbols_to_check = []

    bjt = timezone(timedelta(hours=8))
    autopsies: list[dict[str, Any]] = []
    leak_counts: dict[str, int] = {}

    for sym in symbols_to_check[:15]:
        try:
            raw_trades = client.get_futures_user_trades(sym, limit=200)
        except Exception:
            continue
        if not isinstance(raw_trades, list) or not raw_trades:
            continue

        # Sort chronologically and reconstruct round-trip legs per positionSide
        trades_sorted = sorted(raw_trades, key=lambda r: (int(r.get("time") or 0), int(r.get("id") or 0)))
        open_state: dict[str, dict[str, Any]] = {}
        closed_legs: list[dict[str, Any]] = []

        for t in trades_sorted:
            ts = int(t.get("time") or 0)
            ps = str(t.get("positionSide") or "BOTH").upper()
            side = str(t.get("side") or "").upper()
            qty = _safe_float(t.get("qty"))
            px = _safe_float(t.get("price"))
            rpnl = _safe_float(t.get("realizedPnl"))
            fee = _safe_float(t.get("commission"))
            is_maker = bool(t.get("maker"))
            if qty <= 0 or px <= 0:
                continue

            if ps not in {"LONG", "SHORT"}:
                ps = "LONG" if (side == "BUY" and rpnl == 0) or (side == "SELL" and rpnl != 0) else "SHORT"
            is_open = (ps == "LONG" and side == "BUY") or (ps == "SHORT" and side == "SELL")

            st = open_state.setdefault(
                ps,
                {
                    "qty": 0.0,
                    "avg_entry": 0.0,
                    "open_ms": 0,
                    "open_fees": 0.0,
                    "open_taker_qty": 0.0,
                    "open_total_qty": 0.0,
                },
            )
            if is_open:
                new_qty = st["qty"] + qty
                if st["qty"] <= 1e-12:
                    st["open_ms"] = ts
                    st["open_fees"] = 0.0
                    st["open_taker_qty"] = 0.0
                    st["open_total_qty"] = 0.0
                st["avg_entry"] = (st["avg_entry"] * st["qty"] + px * qty) / new_qty if new_qty > 0 else px
                st["qty"] = new_qty
                st["open_fees"] += fee
                st["open_total_qty"] += qty
                if not is_maker:
                    st["open_taker_qty"] += qty
            else:
                if ts < start_ms:
                    st["qty"] = max(0.0, st["qty"] - qty)
                    continue
                if st["avg_entry"] <= 0:
                    continue
                prev_qty = max(st["qty"], qty)
                share = min(1.0, qty / prev_qty) if prev_qty > 0 else 1.0
                alloc_open_fee = st["open_fees"] * share
                st["open_fees"] = max(0.0, st["open_fees"] - alloc_open_fee)
                st["qty"] = max(0.0, st["qty"] - qty)

                # Merge fills occurring within 10s of the same closing event
                if (
                    closed_legs
                    and closed_legs[-1]["symbol"] == sym
                    and closed_legs[-1]["side"] == ps
                    and abs(ts - closed_legs[-1]["close_ms"]) <= 10_000
                ):
                    prev = closed_legs[-1]
                    tot_q = prev["qty"] + qty
                    prev["exit_price"] = (prev["exit_price"] * prev["qty"] + px * qty) / tot_q
                    prev["qty"] = tot_q
                    prev["gross_pnl"] += rpnl
                    prev["total_fee"] += fee + alloc_open_fee
                    prev["close_ms"] = max(prev["close_ms"], ts)
                    prev["exit_maker"] = prev["exit_maker"] and is_maker
                    prev["fully_closed"] = st["qty"] <= 1e-9
                else:
                    closed_legs.append(
                        {
                            "symbol": sym,
                            "side": ps,
                            "qty": qty,
                            "entry_price": st["avg_entry"],
                            "exit_price": px,
                            "open_ms": st["open_ms"] or (ts - 3600 * 1000),
                            "close_ms": ts,
                            "gross_pnl": rpnl,
                            "total_fee": fee + alloc_open_fee,
                            "exit_maker": is_maker,
                            "open_taker_ratio": (
                                st["open_taker_qty"] / st["open_total_qty"]
                                if st["open_total_qty"] > 0
                                else 0.0
                            ),
                            "fully_closed": st["qty"] <= 1e-9,
                        }
                    )

        if not closed_legs:
            continue

        # Fetch 15m klines once per symbol covering earliest open -> now
        earliest_open = min(leg["open_ms"] for leg in closed_legs)
        hours_span = max(24, int((now_ms - earliest_open) / 3_600_000) + 2)
        k_limit = min(500, max(96, hours_span * 4 + 8))
        try:
            kl15 = client.get_futures_klines(sym, "15m", k_limit)
        except Exception:
            kl15 = []

        for leg in closed_legs:
            entry = leg["entry_price"]
            exit_px = leg["exit_price"]
            side = leg["side"]
            qty = leg["qty"]
            open_ms = leg["open_ms"]
            close_ms = leg["close_ms"]
            post_end_ms = close_ms + int(post_exit_hours) * 3_600_000

            in_highs: list[float] = []
            in_lows: list[float] = []
            post_highs: list[float] = []
            post_lows: list[float] = []
            for k in kl15:
                k_open = int(k[0])
                k_close = int(k[6]) if len(k) > 6 else (k_open + 900_000)
                kh = _safe_float(k[2])
                kl = _safe_float(k[3])
                if k_close >= open_ms and k_open <= close_ms:
                    in_highs.append(kh)
                    in_lows.append(kl)
                if k_open >= close_ms and k_open <= post_end_ms:
                    post_highs.append(kh)
                    post_lows.append(kl)

            if side == "LONG":
                realized_pct = (exit_px - entry) / entry * 100.0
                mfe_px = max(in_highs) if in_highs else max(entry, exit_px)
                mae_px = min(in_lows) if in_lows else min(entry, exit_px)
                mfe_pct = max(0.0, (mfe_px - entry) / entry * 100.0)
                mae_pct = max(0.0, (entry - mae_px) / entry * 100.0)
                post_fav_pct = max(0.0, (max(post_highs) - exit_px) / exit_px * 100.0) if post_highs else 0.0
                post_adv_pct = max(0.0, (exit_px - min(post_lows)) / exit_px * 100.0) if post_lows else 0.0
            else:
                realized_pct = (entry - exit_px) / entry * 100.0
                mfe_px = min(in_lows) if in_lows else min(entry, exit_px)
                mae_px = max(in_highs) if in_highs else max(entry, exit_px)
                mfe_pct = max(0.0, (entry - mfe_px) / entry * 100.0)
                mae_pct = max(0.0, (mae_px - entry) / entry * 100.0)
                post_fav_pct = max(0.0, (exit_px - min(post_lows)) / exit_px * 100.0) if post_lows else 0.0
                post_adv_pct = max(0.0, (max(post_highs) - exit_px) / exit_px * 100.0) if post_highs else 0.0

            mfe_usdt = (mfe_pct / 100.0) * entry * qty
            mae_usdt = (mae_pct / 100.0) * entry * qty
            net_pnl = leg["gross_pnl"] - leg["total_fee"]
            exit_eff = (leg["gross_pnl"] / mfe_usdt) if mfe_usdt > 0.05 else None
            edge_ratio = round(mfe_pct / max(mae_pct, 0.15), 2)
            hold_hours = round(max(0.0, (close_ms - open_ms) / 3_600_000.0), 1)
            notional = entry * qty
            fee_bps_rt = (leg["total_fee"] / notional * 10_000.0) if notional > 0 else 0.0

            tags: list[str] = []
            # 1. Breakeven stop-out leak (the META pattern)
            if abs(realized_pct) <= 0.45 and mfe_pct >= 0.9 and post_adv_pct <= 0.6 and post_fav_pct >= 0.6:
                tags.append("BE_WICKED_OUT")
            # 2. Profit giveback (Exit Efficiency < 35% on meaningful MFE)
            if mfe_usdt >= 1.5 and exit_eff is not None and exit_eff < 0.35:
                tags.append("PROFIT_GIVEBACK")
            # 3. Premature exit left meat (the ANT pattern)
            if leg["gross_pnl"] > 0 and post_fav_pct >= 2.0 and post_adv_pct < post_fav_pct * 0.6:
                tags.append("PREMATURE_EXIT_LEFT_MEAT")
            # 4. Stop wicked out (loss then immediate reversal)
            if leg["gross_pnl"] < -0.2 and post_adv_pct <= 0.6 and post_fav_pct >= 1.5:
                tags.append("STOP_WICKED_OUT")
            # 5. Good stop escape (exited and price kept crashing against us)
            if leg["gross_pnl"] <= 0.6 and post_adv_pct >= 1.8:
                tags.append("GOOD_ESCAPE")
            # 6. High entry heat (MAE > 1.5% before winning)
            if leg["gross_pnl"] > 0 and mae_pct >= 1.5:
                tags.append("HIGH_ENTRY_HEAT")
            # 7. Fee drag heavy
            if (leg["gross_pnl"] > 0.3 and leg["total_fee"] / leg["gross_pnl"] >= 0.25) or fee_bps_rt >= 8.5:
                tags.append("FEE_DRAG_HEAVY")
            if not tags:
                tags.append("CLEAN_EXECUTION")

            for tg in tags:
                if tg not in {"CLEAN_EXECUTION", "GOOD_ESCAPE"}:
                    leak_counts[tg] = leak_counts.get(tg, 0) + 1

            autopsies.append(
                {
                    "symbol": sym,
                    "side": side,
                    "qty": round(qty, 4),
                    "entry_price": round(entry, 5),
                    "exit_price": round(exit_px, 5),
                    "hold_hours": hold_hours,
                    "close_bjt": datetime.fromtimestamp(close_ms / 1000.0, bjt).strftime("%m-%d %H:%M"),
                    "close_ms": close_ms,
                    "gross_pnl_usdt": round(leg["gross_pnl"], 4),
                    "total_fee_usdt": round(leg["total_fee"], 4),
                    "net_pnl_usdt": round(net_pnl, 4),
                    "realized_pct": round(realized_pct, 2),
                    "mfe_pct": round(mfe_pct, 2),
                    "mae_pct": round(mae_pct, 2),
                    "mfe_usdt": round(mfe_usdt, 2),
                    "mae_usdt": round(mae_usdt, 2),
                    "exit_efficiency_pct": round(exit_eff * 100.0, 1) if exit_eff is not None else None,
                    "edge_ratio": edge_ratio,
                    "post_fav_pct": round(post_fav_pct, 2),
                    "post_adv_pct": round(post_adv_pct, 2),
                    "fully_closed": leg["fully_closed"],
                    "tags": tags,
                }
            )

    autopsies.sort(key=lambda r: r["close_ms"], reverse=True)
    avg_ee_vals = [r["exit_efficiency_pct"] for r in autopsies if r["exit_efficiency_pct"] is not None]
    avg_edge_vals = [r["edge_ratio"] for r in autopsies]
    return {
        "days": days,
        "post_exit_hours": post_exit_hours,
        "count": len(autopsies),
        "avg_exit_efficiency_pct": round(sum(avg_ee_vals) / len(avg_ee_vals), 1) if avg_ee_vals else None,
        "avg_edge_ratio": round(sum(avg_edge_vals) / len(avg_edge_vals), 2) if avg_edge_vals else None,
        "leak_summary": sorted(leak_counts.items(), key=lambda x: x[1], reverse=True),
        "trades": autopsies,
    }


def format_trade_autopsy(rep: dict[str, Any]) -> str:
    """Render concise plain-Chinese institutional post-exit autopsy report."""
    lines = [
        f"### 🔬 机构级离场解剖报告 (近 {rep['days']} 天 · 追踪离场后 {rep['post_exit_hours']}h 走势 · 共 `{rep['count']}` 笔平仓)",
        f"- **平均抓肉效率 (Exit Efficiency)**: `{rep['avg_exit_efficiency_pct']}%` | **平均优势比 (MFE/MAE Edge Ratio)**: `{rep['avg_edge_ratio']}`",
    ]
    if rep.get("leak_summary"):
        leak_str = " · ".join(f"`{k}`×{v}" for k, v in rep["leak_summary"])
        lines.append(f"- **系统性漏损病理榜**: {leak_str}")
    else:
        lines.append("- **系统性漏损病理榜**: 暂无显著漏损")

    tag_cn = {
        "BE_WICKED_OUT": "保本被插针洗出",
        "PROFIT_GIVEBACK": "大幅回吐(抓肉<35%)",
        "PREMATURE_EXIT_LEFT_MEAT": "早退漏大肉",
        "STOP_WICKED_OUT": "止损被针扫反转",
        "GOOD_ESCAPE": "有效逃生",
        "HIGH_ENTRY_HEAT": "进场偏早扛热",
        "FEE_DRAG_HEAVY": "手续费磨损重",
        "CLEAN_EXECUTION": "执行干净",
    }
    lines.append("\n#### 逐笔路径与离场后轨迹")
    for t in rep.get("trades", [])[:15]:
        ee_str = f"抓肉 `{t['exit_efficiency_pct']:.0f}%`" if t["exit_efficiency_pct"] is not None else "抓肉 `-`"
        cn_tags = " / ".join(tag_cn.get(x, x) for x in t["tags"])
        close_lbl = "全平" if t["fully_closed"] else "分批"
        lines.append(
            f"- `{t['close_bjt']}` **{t['symbol']} {t['side']}** ({close_lbl} · 持 `{t['hold_hours']}h`) "
            f"入 `{t['entry_price']}` → 出 `{t['exit_price']}` | 净 **`{t['net_pnl_usdt']:+.2f}U`** | "
            f"在途 MFE `+{t['mfe_pct']}%`(+{t['mfe_usdt']}U) / MAE `-{t['mae_pct']}%`(-{t['mae_usdt']}U) · {ee_str} · Edge=`{t['edge_ratio']}` | "
            f"离场后顺行 `+{t['post_fav_pct']}%` / 逆行 `-{t['post_adv_pct']}%` → **[{cn_tags}]**"
        )
    return "\n".join(lines)
