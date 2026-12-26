"""Apex Desk OS v8 — On-Demand Read-Only Research Tools (Batch B).

Design contract:
- Strictly READ-ONLY: NEVER places, modifies, or cancels orders, NEVER mutates guards,
  annotations, or trading plans, and NEVER writes to exchange endpoints.
- Respects explicit request & API weight budgets (`ResearchBudget`) so research queries
  yield priority to live position protection whenever exchange weight rises.
- Strictly enforces point-in-time semantics (`as_of_utc`): historical queries filter out
  future bars and NEVER leak live orderbook depth into past timestamps
  (`HISTORICAL_ORDERBOOK_NOT_RECONSTRUCTABLE`).
- `research_scenario` is strictly symmetric for LONG and SHORT and NEVER fabricates
  expected value without calibrated win-rate evidence (`expected_value_usdt=None`).
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .analytics import (
    compute_atr,
    compute_ema,
    detect_swing_levels,
    get_macro_structure_cached,
)
from .config import Settings
from .facts import ALGO_VERSION, _safe_float, _utc_iso, _ms_to_utc_iso, make_field

BJT = timezone(timedelta(hours=8))

RESEARCH_SCHEMA_VERSION = "v8.research.1"
MAKER_FEE_RATE = 0.0002
TAKER_FEE_RATE = 0.0005

_SECRET_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"(?i)(api[_-]?key|api[_-]?secret|secret[_-]?key|authorization|bearer|token)\s*[:=]\s*['\"]?([A-Za-z0-9_\-\.]{8,})['\"]?"),
    re.compile(r"(?i)(BINANCE_API_KEY|BINANCE_API_SECRET)\s*=\s*\S+"),
)


def redact_secrets(text: str) -> str:
    """Redact credential-like substrings before returning any evidence snippet."""
    out = str(text or "")
    for pat in _SECRET_PATTERNS:
        out = pat.sub(r"[REDACTED_CREDENTIAL]", out)
    return out


def _normalize_utc(dt: datetime | str | None) -> datetime:
    if dt is None:
        return datetime.now(timezone.utc)
    if isinstance(dt, str):
        s = dt.strip()
        if not s:
            return datetime.now(timezone.utc)
        parsed = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


@dataclass
class ResearchBudget:
    """Explicit concurrency/request/weight guard that protects live risk operations."""

    max_requests: int = 12
    weight_reserve_threshold: int = 1400
    used_requests: int = 0
    exhausted: bool = False
    exhausted_reason: str | None = None
    skipped_calls: list[str] = field(default_factory=list)

    def try_consume(self, client: Any, call_name: str, cost: int = 1) -> bool:
        if self.exhausted:
            self.skipped_calls.append(call_name)
            return False
        used_w = int(getattr(client, "used_weight_1m", 0) or 0)
        if used_w >= self.weight_reserve_threshold:
            self.exhausted = True
            self.exhausted_reason = f"WEIGHT_RESERVE_PROTECTED(used_weight_1m={used_w}>={self.weight_reserve_threshold})"
            self.skipped_calls.append(call_name)
            return False
        if self.used_requests + cost > self.max_requests:
            self.exhausted = True
            self.exhausted_reason = f"MAX_REQUESTS_REACHED({self.used_requests}/{self.max_requests})"
            self.skipped_calls.append(call_name)
            return False
        self.used_requests += cost
        return True

    def to_dict(self) -> dict[str, Any]:
        return {
            "max_requests": self.max_requests,
            "used_requests": self.used_requests,
            "weight_reserve_threshold": self.weight_reserve_threshold,
            "exhausted": self.exhausted,
            "exhausted_reason": self.exhausted_reason,
            "skipped_calls": list(self.skipped_calls),
        }


def _filter_visible_klines(
    klines: list[list[Any]],
    as_of_ms: int,
    *,
    require_closed: bool = True,
) -> tuple[list[list[Any]], int]:
    """Filter klines strictly by point-in-time availability.

    - When `require_closed=True` (used for ANY explicit `as_of_utc` historical query),
      only bars whose `close_time_ms <= as_of_ms` are visible. Any bar whose close falls
      after `as_of_ms` (e.g. a 12:00-13:00 bar queried at 12:30) would leak future final
      OHLC from 13:00 and is strictly excluded.
    - When `require_closed=False` (live current-time query), bars with `open_ms <= as_of_ms`
      are visible and forming bars are explicitly tagged `is_closed=False`.
    """
    visible: list[list[Any]] = []
    excluded_unclosed = 0
    for bar in klines or []:
        if not isinstance(bar, (list, tuple)) or len(bar) < 5:
            continue
        try:
            open_ms = int(bar[0])
            close_ms = int(bar[6]) if len(bar) > 6 and bar[6] is not None else None
        except (TypeError, ValueError):
            continue
        if open_ms > as_of_ms:
            continue
        if require_closed:
            if close_ms is None or close_ms > as_of_ms:
                excluded_unclosed += 1
                continue
        visible.append(list(bar))
    return visible, excluded_unclosed


def _ohlc_lists(klines: list[list[Any]]) -> tuple[list[float], list[float], list[float]]:
    highs: list[float] = []
    lows: list[float] = []
    closes: list[float] = []
    for k in klines:
        try:
            highs.append(float(k[2]))
            lows.append(float(k[3]))
            closes.append(float(k[4]))
        except (IndexError, TypeError, ValueError):
            continue
    return highs, lows, closes


def research_structure(
    client: Any,
    settings: Settings,
    *,
    symbol: str,
    intervals: list[str] | tuple[str, ...] = ("15m", "1h", "4h", "1d"),
    as_of_utc: datetime | str | None = None,
    budget: ResearchBudget | None = None,
) -> dict[str, Any]:
    """Read-only two-sided structural analysis at `as_of_utc` without directional bias."""
    sym = str(symbol or "").strip().upper()
    if not sym:
        raise ValueError("symbol is required")
    explicit_as_of = as_of_utc is not None
    as_of_dt = _normalize_utc(as_of_utc)
    as_of_ms = int(as_of_dt.timestamp() * 1000)
    avail_iso = _utc_iso(as_of_dt)
    bud = budget if budget is not None else ResearchBudget()

    tf_data: dict[str, dict[str, Any]] = {}
    kl_cache: dict[str, list[list[Any]]] = {}
    data_gaps: list[dict[str, Any]] = []

    for iv in intervals:
        iv_s = str(iv).strip()
        if not bud.try_consume(client, f"klines:{sym}:{iv_s}"):
            data_gaps.append({"field": f"klines_{iv_s}", "quality": "MISSING", "reason": bud.exhausted_reason})
            tf_data[iv_s] = {
                "close": make_field(None, unit="USDT", source=f"binance_klines_{iv_s}", observed_at_utc=None, available_at_utc=avail_iso, window=iv_s, quality="MISSING"),
                "ema20": make_field(None, unit="USDT", source="derived_ema", observed_at_utc=None, available_at_utc=avail_iso, window=f"20x{iv_s}", quality="MISSING"),
                "ema50": make_field(None, unit="USDT", source="derived_ema", observed_at_utc=None, available_at_utc=avail_iso, window=f"50x{iv_s}", quality="MISSING"),
                "atr14": make_field(None, unit="USDT", source="derived_atr_14", observed_at_utc=None, available_at_utc=avail_iso, window=f"14x{iv_s}", quality="MISSING"),
                "swing_highs": [],
                "swing_lows": [],
            }
            continue
        try:
            raw_kl = client.get_futures_klines(sym, iv_s, limit=120)
        except Exception as exc:
            data_gaps.append({"field": f"klines_{iv_s}", "quality": "ERROR", "reason": str(exc)})
            tf_data[iv_s] = {
                "close": make_field(None, unit="USDT", source=f"binance_klines_{iv_s}", observed_at_utc=None, available_at_utc=avail_iso, window=iv_s, quality="ERROR", extra={"error": str(exc)}),
                "ema20": make_field(None, unit="USDT", source="derived_ema", observed_at_utc=None, available_at_utc=avail_iso, window=f"20x{iv_s}", quality="ERROR"),
                "ema50": make_field(None, unit="USDT", source="derived_ema", observed_at_utc=None, available_at_utc=avail_iso, window=f"50x{iv_s}", quality="ERROR"),
                "atr14": make_field(None, unit="USDT", source="derived_atr_14", observed_at_utc=None, available_at_utc=avail_iso, window=f"14x{iv_s}", quality="ERROR"),
                "swing_highs": [],
                "swing_lows": [],
            }
            continue

        vis_kl, excluded_unclosed = _filter_visible_klines(
            raw_kl if isinstance(raw_kl, list) else [],
            as_of_ms,
            require_closed=explicit_as_of,
        )
        if excluded_unclosed > 0:
            data_gaps.append(
                {
                    "field": f"klines_{iv_s}",
                    "quality": "MISSING",
                    "reason": f"UNCLOSED_BAR_EXCLUDED_AT_AS_OF(count={excluded_unclosed})",
                }
            )
        kl_cache[iv_s] = vis_kl
        if not vis_kl:
            data_gaps.append({"field": f"klines_{iv_s}", "quality": "MISSING", "reason": "no_closed_bars_visible_at_as_of" if explicit_as_of else "no_bars_visible_at_as_of"})
            tf_data[iv_s] = {
                "close": make_field(None, unit="USDT", source=f"binance_klines_{iv_s}", observed_at_utc=None, available_at_utc=avail_iso, window=iv_s, quality="MISSING", extra={"excluded_unclosed_bars": excluded_unclosed}),
                "ema20": make_field(None, unit="USDT", source="derived_ema", observed_at_utc=None, available_at_utc=avail_iso, window=f"20x{iv_s}", quality="MISSING"),
                "ema50": make_field(None, unit="USDT", source="derived_ema", observed_at_utc=None, available_at_utc=avail_iso, window=f"50x{iv_s}", quality="MISSING"),
                "atr14": make_field(None, unit="USDT", source="derived_atr_14", observed_at_utc=None, available_at_utc=avail_iso, window=f"14x{iv_s}", quality="MISSING"),
                "swing_highs": [],
                "swing_lows": [],
            }
            continue

        highs, lows, closes = _ohlc_lists(vis_kl)
        last_close = closes[-1] if closes else None
        close_ms = int(vis_kl[-1][6]) if len(vis_kl[-1]) > 6 else as_of_ms
        is_closed = close_ms <= as_of_ms
        obs_iso = _ms_to_utc_iso(min(close_ms, as_of_ms))

        # Derived indicators use strictly closed bars when an unclosed live bar is present
        closed_kl = [b for b in vis_kl if len(b) > 6 and int(b[6]) <= as_of_ms]
        ind_highs, ind_lows, ind_closes = _ohlc_lists(closed_kl) if closed_kl else ([], [], [])

        e20 = compute_ema(ind_closes, 20) if ind_closes else None
        e50 = compute_ema(ind_closes, 50) if ind_closes else None
        atr14 = compute_atr(ind_highs, ind_lows, ind_closes, 14) if ind_closes else None
        if len(ind_highs) >= 7 and last_close and last_close > 0:
            supports, resistances = detect_swing_levels(
                ind_highs,
                ind_lows,
                current_price=last_close,
                left=3,
                right=3,
                max_levels=4,
            )
        else:
            supports, resistances = [], []

        tf_data[iv_s] = {
            "close": make_field(
                round(last_close, 6) if last_close is not None else None,
                unit="USDT",
                source=f"binance_klines_{iv_s}",
                observed_at_utc=obs_iso,
                available_at_utc=avail_iso,
                window=iv_s,
                quality="VALID" if last_close is not None else "MISSING",
                extra={"is_closed": is_closed, "sample_size": len(closes), "excluded_unclosed_bars": excluded_unclosed, "algo_version": ALGO_VERSION},
            ),
            "ema20": make_field(
                round(float(e20), 6) if e20 is not None else None,
                unit="USDT",
                source="derived_ema",
                observed_at_utc=obs_iso if e20 is not None else None,
                available_at_utc=avail_iso,
                window=f"20x{iv_s}",
                quality="VALID" if e20 is not None else "MISSING",
                extra={"sample_size": len(ind_closes), "closed_bars_only": True, "algo_version": ALGO_VERSION},
            ),
            "ema50": make_field(
                round(float(e50), 6) if e50 is not None else None,
                unit="USDT",
                source="derived_ema",
                observed_at_utc=obs_iso if e50 is not None else None,
                available_at_utc=avail_iso,
                window=f"50x{iv_s}",
                quality="VALID" if e50 is not None else "MISSING",
                extra={"sample_size": len(ind_closes), "closed_bars_only": True, "algo_version": ALGO_VERSION},
            ),
            "atr14": make_field(
                round(float(atr14), 6) if atr14 is not None else None,
                unit="USDT",
                source="derived_atr_14",
                observed_at_utc=obs_iso if atr14 is not None else None,
                available_at_utc=avail_iso,
                window=f"14x{iv_s}",
                quality="VALID" if atr14 is not None else "MISSING",
                extra={
                    "pct_of_close": round(float(atr14) / last_close * 100.0, 3) if (atr14 and last_close) else None,
                    "sample_size": len(ind_closes),
                    "closed_bars_only": True,
                    "algo_version": ALGO_VERSION,
                },
            ),
            "range_high": round(max(ind_highs[-24:]), 6) if ind_highs else None,
            "range_low": round(min(ind_lows[-24:]), 6) if ind_lows else None,
            "swing_highs": [round(float(x), 6) for x in resistances],
            "swing_lows": [round(float(x), 6) for x in supports],
        }

    # Two-sided macro walls (upper & lower, symmetric, no R fabrication)
    kl1h = kl_cache.get("1h") or []
    kl4h = kl_cache.get("4h") or []
    kl1d = kl_cache.get("1d") or []
    ref_close = (tf_data.get("1h") or {}).get("close", {}).get("value") or (tf_data.get("4h") or {}).get("close", {}).get("value")
    atr1h_val = (tf_data.get("1h") or {}).get("atr14", {}).get("value")

    upper_wall_field = make_field(None, unit="USDT", source="analytics_macro_upper", observed_at_utc=None, available_at_utc=avail_iso, window="4h_1d", quality="MISSING")
    lower_wall_field = make_field(None, unit="USDT", source="analytics_macro_lower", observed_at_utc=None, available_at_utc=avail_iso, window="4h_1d", quality="MISSING")

    if ref_close and ref_close > 0:
        ref_atr = float(atr1h_val) if atr1h_val and atr1h_val > 0 else float(ref_close) * 0.008
        for side_dir, label in (("LONG", "upper"), ("SHORT", "lower")):
            if not bud.try_consume(client, f"macro:{sym}:{label}"):
                data_gaps.append({"field": f"{label}_wall", "quality": "MISSING", "reason": bud.exhausted_reason})
                continue
            try:
                sl_dummy = ref_close - ref_atr * 1.5 if side_dir == "LONG" else ref_close + ref_atr * 1.5
                mres = get_macro_structure_cached(
                    client,
                    settings,
                    symbol=sym,
                    direction=side_dir,
                    entry_price=ref_close,
                    stop_price=sl_dummy,
                    mark_price=ref_close,
                    atr_1h=ref_atr,
                    kl1h=kl1h,
                    kl4h=kl4h or None,
                    kl1d=kl1d or None,
                    now_ms=as_of_ms,
                )
                wpx = _safe_float(getattr(mres, "nearest_wall_price", None))
                if wpx is None or wpx <= 0:
                    fld = make_field(
                        None,
                        unit="USDT",
                        source=f"analytics_macro_{label}",
                        observed_at_utc=avail_iso,
                        available_at_utc=avail_iso,
                        window="4h_1d",
                        quality="NONE_IN_WINDOW",
                        extra={"algo_version": ALGO_VERSION},
                    )
                else:
                    fld = make_field(
                        round(wpx, 6),
                        unit="USDT",
                        source=f"analytics_macro_{label}",
                        observed_at_utc=avail_iso,
                        available_at_utc=avail_iso,
                        window="4h_1d",
                        quality="VALID",
                        extra={
                            "algo_version": ALGO_VERSION,
                            "wall_type": getattr(mres, "wall_type", None),
                            "dist_price": round(wpx - ref_close, 6),
                            "dist_pct": round((wpx - ref_close) / ref_close * 100.0, 3),
                            "dist_atr": round(abs(wpx - ref_close) / ref_atr, 2) if ref_atr > 0 else None,
                        },
                    )
                if label == "upper":
                    upper_wall_field = fld
                else:
                    lower_wall_field = fld
            except Exception as exc:
                data_gaps.append({"field": f"{label}_wall", "quality": "ERROR", "reason": str(exc)})
                err_fld = make_field(
                    None,
                    unit="USDT",
                    source=f"analytics_macro_{label}",
                    observed_at_utc=None,
                    available_at_utc=avail_iso,
                    window="4h_1d",
                    quality="ERROR",
                    extra={"error": str(exc)},
                )
                if label == "upper":
                    upper_wall_field = err_fld
                else:
                    lower_wall_field = err_fld

    return {
        "schema_version": RESEARCH_SCHEMA_VERSION,
        "tool": "research_structure",
        "read_only": True,
        "symbol": sym,
        "as_of_utc": avail_iso,
        "as_of_bjt": as_of_dt.astimezone(BJT).strftime("%Y-%m-%d %H:%M:%S BJT"),
        "timeframes": tf_data,
        "walls": {
            "upper_structure": upper_wall_field,
            "lower_structure": lower_wall_field,
        },
        "data_gaps": data_gaps,
        "budget": bud.to_dict(),
    }


def research_flow(
    client: Any,
    settings: Settings,
    *,
    symbol: str,
    as_of_utc: datetime | str | None = None,
    now_utc: datetime | None = None,
    historical_cutoff_s: float = 120.0,
    budget: ResearchBudget | None = None,
) -> dict[str, Any]:
    """Read-only derivatives & orderbook flow inspection with strict historical guard.

    If `as_of_utc` is older than `now_utc - historical_cutoff_s`, live orderbook depth
    is NEVER fetched or leaked; it is explicitly marked `MISSING` with reason
    `HISTORICAL_ORDERBOOK_NOT_RECONSTRUCTABLE`.
    """
    sym = str(symbol or "").strip().upper()
    if not sym:
        raise ValueError("symbol is required")
    now_dt = _normalize_utc(now_utc)
    as_of_dt = _normalize_utc(as_of_utc) if as_of_utc is not None else now_dt
    as_of_ms = int(as_of_dt.timestamp() * 1000)
    avail_iso = _utc_iso(as_of_dt)
    is_historical = (now_dt - as_of_dt).total_seconds() > float(historical_cutoff_s)
    bud = budget if budget is not None else ResearchBudget()
    data_gaps: list[dict[str, Any]] = []

    # 1. Orderbook depth (live only; strictly non-reconstructable historically)
    if is_historical:
        orderbook_field = make_field(
            None,
            unit="bps",
            source="binance_depth_20",
            observed_at_utc=None,
            available_at_utc=avail_iso,
            window="spot_top20",
            quality="MISSING",
            extra={
                "reason": "HISTORICAL_ORDERBOOK_NOT_RECONSTRUCTABLE",
                "top_bid_wall": None,
                "top_ask_wall": None,
                "bid_notional_top10_usdt": None,
                "ask_notional_top10_usdt": None,
            },
        )
        data_gaps.append({"field": "orderbook", "quality": "MISSING", "reason": "HISTORICAL_ORDERBOOK_NOT_RECONSTRUCTABLE"})
    else:
        orderbook_field = make_field(None, unit="bps", source="binance_depth_20", observed_at_utc=None, available_at_utc=avail_iso, window="spot_top20", quality="MISSING")
        if bud.try_consume(client, f"depth:{sym}"):
            try:
                depth = client.get_futures_depth(sym, limit=20)
                bids = (depth or {}).get("bids") or []
                asks = (depth or {}).get("asks") or []
                if bids and asks:
                    b0 = _safe_float(bids[0][0])
                    a0 = _safe_float(asks[0][0])
                    spread = round((a0 - b0) / ((a0 + b0) / 2.0) * 10000.0, 2) if (b0 and a0 and (a0 + b0) > 0) else None
                    bid_n10 = round(sum((_safe_float(x[0]) or 0.0) * (_safe_float(x[1]) or 0.0) for x in bids[:10]), 2)
                    ask_n10 = round(sum((_safe_float(x[0]) or 0.0) * (_safe_float(x[1]) or 0.0) for x in asks[:10]), 2)
                    tb = max(bids[:10], key=lambda x: (_safe_float(x[0]) or 0.0) * (_safe_float(x[1]) or 0.0))
                    ta = max(asks[:10], key=lambda x: (_safe_float(x[0]) or 0.0) * (_safe_float(x[1]) or 0.0))
                    orderbook_field = make_field(
                        spread,
                        unit="bps",
                        source="binance_depth_20",
                        observed_at_utc=avail_iso,
                        available_at_utc=avail_iso,
                        window="spot_top20",
                        quality="VALID" if spread is not None else "MISSING",
                        extra={
                            "bid_notional_top10_usdt": bid_n10,
                            "ask_notional_top10_usdt": ask_n10,
                            "top_bid_wall": {"price": _safe_float(tb[0]), "notional_usdt": round((_safe_float(tb[0]) or 0.0) * (_safe_float(tb[1]) or 0.0), 2)},
                            "top_ask_wall": {"price": _safe_float(ta[0]), "notional_usdt": round((_safe_float(ta[0]) or 0.0) * (_safe_float(ta[1]) or 0.0), 2)},
                        },
                    )
            except Exception as exc:
                data_gaps.append({"field": "orderbook", "quality": "ERROR", "reason": str(exc)})
                orderbook_field = make_field(None, unit="bps", source="binance_depth_20", observed_at_utc=None, available_at_utc=avail_iso, window="spot_top20", quality="ERROR", extra={"error": str(exc)})
        else:
            data_gaps.append({"field": "orderbook", "quality": "MISSING", "reason": bud.exhausted_reason})

    # 2. Premium index (mark price, index price, basis, funding) — only when live
    funding_field = make_field(None, unit="pct_per_8h", source="binance_premium_index", observed_at_utc=None, available_at_utc=avail_iso, window="8h", quality="MISSING")
    basis_field = make_field(None, unit="bps", source="binance_premium_index", observed_at_utc=None, available_at_utc=avail_iso, window="spot", quality="MISSING")
    if is_historical:
        data_gaps.append({"field": "premium_index_spot", "quality": "MISSING", "reason": "HISTORICAL_SPOT_PREMIUM_NOT_RECONSTRUCTABLE"})
    elif bud.try_consume(client, f"premium:{sym}"):
        try:
            prem = client.get_futures_premium_index(sym)
            if isinstance(prem, list) and prem:
                prem = prem[0]
            if isinstance(prem, dict):
                fr = _safe_float(prem.get("lastFundingRate"))
                mp = _safe_float(prem.get("markPrice"))
                ip = _safe_float(prem.get("indexPrice"))
                obs_ms = int(prem.get("time") or 0) or None
                obs_iso = _ms_to_utc_iso(obs_ms) or avail_iso
                if fr is not None:
                    funding_field = make_field(round(fr * 100.0, 4), unit="pct_per_8h", source="binance_premium_index", observed_at_utc=obs_iso, available_at_utc=avail_iso, window="8h", quality="VALID")
                if mp and ip and ip > 0:
                    basis_field = make_field(round((mp - ip) / ip * 10000.0, 2), unit="bps", source="binance_premium_index", observed_at_utc=obs_iso, available_at_utc=avail_iso, window="spot", quality="VALID", extra={"mark_price": mp, "index_price": ip})
        except Exception as exc:
            data_gaps.append({"field": "premium_index", "quality": "ERROR", "reason": str(exc)})
            funding_field = make_field(None, unit="pct_per_8h", source="binance_premium_index", observed_at_utc=None, available_at_utc=avail_iso, window="8h", quality="ERROR", extra={"error": str(exc)})
            basis_field = make_field(None, unit="bps", source="binance_premium_index", observed_at_utc=None, available_at_utc=avail_iso, window="spot", quality="ERROR", extra={"error": str(exc)})

    # 3. Open Interest history (filtered to timestamp <= as_of_ms)
    oi_field = make_field(None, unit="pct", source="binance_open_interest_hist", observed_at_utc=None, available_at_utc=avail_iso, window="4h", quality="MISSING")
    if bud.try_consume(client, f"oi_hist:{sym}"):
        try:
            oi_rows = client.get_futures_oi_hist(sym, "1h", 12)
            vis = [r for r in (oi_rows or []) if isinstance(r, dict) and int(r.get("timestamp") or 0) <= as_of_ms]
            vals = [(_safe_float(r.get("sumOpenInterest")), int(r.get("timestamp") or 0)) for r in vis]
            vals = [(v, ts) for v, ts in vals if v is not None and v > 0]
            if len(vals) >= 2:
                last_v, last_ts = vals[-1]
                ref4_v = vals[-5][0] if len(vals) >= 5 else vals[0][0]
                ref1_v = vals[-2][0]
                oi4h = round((last_v / ref4_v - 1.0) * 100.0, 2)
                oi1h = round((last_v / ref1_v - 1.0) * 100.0, 2)
                oi_field = make_field(
                    oi4h,
                    unit="pct",
                    source="binance_open_interest_hist",
                    observed_at_utc=_ms_to_utc_iso(last_ts) or avail_iso,
                    available_at_utc=avail_iso,
                    window="4h",
                    quality="VALID",
                    extra={"oi_1h_pct": oi1h, "latest_open_interest_contracts": last_v, "sample_size": len(vals)},
                )
        except Exception as exc:
            data_gaps.append({"field": "oi_hist", "quality": "ERROR", "reason": str(exc)})
            oi_field = make_field(None, unit="pct", source="binance_open_interest_hist", observed_at_utc=None, available_at_utc=avail_iso, window="4h", quality="ERROR", extra={"error": str(exc)})

    # 4. Global Account LSR & Top Trader Position Ratio (strictly separate definitions, <= as_of_ms)
    lsr_field = make_field(None, unit="ratio", source="binance_global_account_lsr", observed_at_utc=None, available_at_utc=avail_iso, window="1h", quality="MISSING", extra={"definition": "global_accounts_long_short_ratio"})
    if bud.try_consume(client, f"lsr:{sym}"):
        try:
            ls_rows = client.get_futures_long_short_ratio(sym, "1h", 6)
            vis = [r for r in (ls_rows or []) if isinstance(r, dict) and int(r.get("timestamp") or 0) <= as_of_ms]
            if vis:
                val = _safe_float(vis[-1].get("longShortRatio"))
                ts = int(vis[-1].get("timestamp") or 0)
                if val is not None:
                    lsr_field = make_field(round(val, 3), unit="ratio", source="binance_global_account_lsr", observed_at_utc=_ms_to_utc_iso(ts) or avail_iso, available_at_utc=avail_iso, window="1h", quality="VALID", extra={"definition": "global_accounts_long_short_ratio"})
        except Exception as exc:
            data_gaps.append({"field": "global_account_lsr", "quality": "ERROR", "reason": str(exc)})
            lsr_field = make_field(None, unit="ratio", source="binance_global_account_lsr", observed_at_utc=None, available_at_utc=avail_iso, window="1h", quality="ERROR", extra={"definition": "global_accounts_long_short_ratio", "error": str(exc)})

    top_field = make_field(None, unit="ratio", source="binance_top_position_ratio", observed_at_utc=None, available_at_utc=avail_iso, window="1h", quality="MISSING", extra={"definition": "top_traders_position_long_short_ratio"})
    if bud.try_consume(client, f"top_pos:{sym}"):
        try:
            tp_rows = client.get_futures_top_position_ratio(sym, "1h", 6)
            vis = [r for r in (tp_rows or []) if isinstance(r, dict) and int(r.get("timestamp") or 0) <= as_of_ms]
            if vis:
                val = _safe_float(vis[-1].get("longShortRatio"))
                ts = int(vis[-1].get("timestamp") or 0)
                if val is not None:
                    top_field = make_field(round(val, 3), unit="ratio", source="binance_top_position_ratio", observed_at_utc=_ms_to_utc_iso(ts) or avail_iso, available_at_utc=avail_iso, window="1h", quality="VALID", extra={"definition": "top_traders_position_long_short_ratio"})
        except Exception as exc:
            data_gaps.append({"field": "top_trader_pos_ratio", "quality": "ERROR", "reason": str(exc)})
            top_field = make_field(None, unit="ratio", source="binance_top_position_ratio", observed_at_utc=None, available_at_utc=avail_iso, window="1h", quality="ERROR", extra={"definition": "top_traders_position_long_short_ratio", "error": str(exc)})

    return {
        "schema_version": RESEARCH_SCHEMA_VERSION,
        "tool": "research_flow",
        "read_only": True,
        "symbol": sym,
        "as_of_utc": avail_iso,
        "as_of_bjt": as_of_dt.astimezone(BJT).strftime("%Y-%m-%d %H:%M:%S BJT"),
        "is_historical_query": is_historical,
        "flow": {
            "orderbook_spread_bps": orderbook_field,
            "funding_rate_pct": funding_field,
            "basis_bps": basis_field,
            "open_interest_4h_pct": oi_field,
            "global_account_lsr": lsr_field,
            "top_trader_pos_ratio": top_field,
        },
        "data_gaps": data_gaps,
        "budget": bud.to_dict(),
    }


def research_scenario(
    *,
    symbol: str,
    direction: str,
    entry_price: float,
    stop_loss: float,
    target_price: float,
    quantity: float,
    horizon_hours: float = 8.0,
    funding_rate_8h: float | None = None,
    spread_bps: float | None = None,
    risk_equity_usdt: float | None = None,
    current_portfolio_risk_usdt: float = 0.0,
    entry_is_maker: bool = True,
    target_is_maker: bool = False,
) -> dict[str, Any]:
    """Pure read-only symmetric scenario arithmetic for trader-specified parameters.

    Invariants:
    - Identical math structure for LONG and SHORT.
    - NEVER fabricates expected value (`expected_value_usdt=None`) without win-rate proof.
    - NEVER selects a direction or emits a trade plan/order.
    """
    sym = str(symbol or "").strip().upper()
    side = str(direction or "").strip().upper()
    if side not in {"LONG", "SHORT"}:
        raise ValueError("direction must be LONG or SHORT")
    entry = float(entry_price)
    sl = float(stop_loss)
    tp = float(target_price)
    qty = float(quantity)
    if entry <= 0 or sl <= 0 or tp <= 0 or qty <= 0:
        raise ValueError("entry_price, stop_loss, target_price, and quantity must be > 0")
    if side == "LONG" and not (sl < entry < tp):
        raise ValueError("LONG requires stop_loss < entry_price < target_price")
    if side == "SHORT" and not (tp < entry < sl):
        raise ValueError("SHORT requires target_price < entry_price < stop_loss")

    notional = entry * qty
    stop_dist = abs(entry - sl)
    target_dist = abs(tp - entry)
    stop_dist_pct = stop_dist / entry * 100.0
    target_dist_pct = target_dist / entry * 100.0

    gross_loss_usdt = stop_dist * qty
    gross_profit_usdt = target_dist * qty
    entry_fee = notional * (MAKER_FEE_RATE if entry_is_maker else TAKER_FEE_RATE)
    sl_exit_fee = (sl * qty) * TAKER_FEE_RATE
    tp_exit_fee = (tp * qty) * (MAKER_FEE_RATE if target_is_maker else TAKER_FEE_RATE)

    # Funding carry: positive rate paid by LONG, received by SHORT
    funding_settlements = max(0.0, float(horizon_hours) / 8.0)
    if funding_rate_8h is not None:
        signed_rate = float(funding_rate_8h) if side == "LONG" else -float(funding_rate_8h)
        funding_cost_usdt: float | None = round(notional * signed_rate * funding_settlements, 4)
    else:
        funding_cost_usdt = None

    eff_funding = funding_cost_usdt if funding_cost_usdt is not None else 0.0
    eff_spread_bps = float(spread_bps) if spread_bps is not None else 0.0

    slippage_scenarios: list[dict[str, Any]] = []
    for slip_bps in (0.0, 5.0, 10.0, 25.0):
        # Slippage incurred on market stop exit (and on taker entry if not maker)
        slip_mult = (slip_bps + eff_spread_bps * 0.5) / 10000.0
        sl_slip_usdt = (sl * qty) * slip_mult
        entry_slip_usdt = 0.0 if entry_is_maker else notional * slip_mult
        tp_slip_usdt = 0.0 if target_is_maker else (tp * qty) * slip_mult

        net_loss = gross_loss_usdt + entry_fee + sl_exit_fee + sl_slip_usdt + entry_slip_usdt + max(0.0, eff_funding)
        net_profit = gross_profit_usdt - entry_fee - tp_exit_fee - tp_slip_usdt - entry_slip_usdt - eff_funding
        net_rr = (net_profit / net_loss) if net_loss > 0 else 0.0
        req_winrate = (net_loss / (net_loss + net_profit)) if (net_loss + net_profit) > 0 and net_profit > 0 else None
        slippage_scenarios.append(
            {
                "slippage_bps": slip_bps,
                "net_risk_usdt": round(net_loss, 4),
                "net_reward_usdt": round(net_profit, 4),
                "net_rr": round(net_rr, 3),
                "breakeven_winrate_pct": round(req_winrate * 100.0, 2) if req_winrate is not None else None,
            }
        )

    base = slippage_scenarios[0]
    total_fee_roundtrip_sl = entry_fee + sl_exit_fee
    total_fee_roundtrip_tp = entry_fee + tp_exit_fee
    be_move_pct = (total_fee_roundtrip_tp / notional * 100.0) if notional > 0 else 0.0

    inc_risk_pct = (base["net_risk_usdt"] / float(risk_equity_usdt) * 100.0) if (risk_equity_usdt and risk_equity_usdt > 0) else None
    post_port_risk = float(current_portfolio_risk_usdt) + base["net_risk_usdt"]
    post_port_risk_pct = (post_port_risk / float(risk_equity_usdt) * 100.0) if (risk_equity_usdt and risk_equity_usdt > 0) else None

    return {
        "schema_version": RESEARCH_SCHEMA_VERSION,
        "tool": "research_scenario",
        "read_only": True,
        "generates_plan": False,
        "symbol": sym,
        "direction": side,
        "inputs": {
            "entry_price": entry,
            "stop_loss": sl,
            "target_price": tp,
            "quantity": qty,
            "horizon_hours": float(horizon_hours),
            "entry_is_maker": bool(entry_is_maker),
            "target_is_maker": bool(target_is_maker),
            "funding_rate_8h": funding_rate_8h,
            "spread_bps": spread_bps,
        },
        "geometry": {
            "notional_usdt": round(notional, 4),
            "stop_distance_pct": round(stop_dist_pct, 3),
            "target_distance_pct": round(target_dist_pct, 3),
            "gross_rr": round(gross_profit_usdt / gross_loss_usdt, 3),
            "breakeven_price_move_pct": round(be_move_pct, 4),
        },
        "costs": {
            "entry_fee_usdt": round(entry_fee, 4),
            "sl_exit_fee_usdt": round(sl_exit_fee, 4),
            "tp_exit_fee_usdt": round(tp_exit_fee, 4),
            "roundtrip_fee_at_sl_usdt": round(total_fee_roundtrip_sl, 4),
            "roundtrip_fee_at_tp_usdt": round(total_fee_roundtrip_tp, 4),
            "estimated_funding_cost_usdt": funding_cost_usdt,
            "funding_settlements_assumed": round(funding_settlements, 2),
        },
        "portfolio_impact": {
            "incremental_risk_usdt": base["net_risk_usdt"],
            "incremental_risk_pct": round(inc_risk_pct, 3) if inc_risk_pct is not None else None,
            "post_trade_portfolio_risk_usdt": round(post_port_risk, 4),
            "post_trade_portfolio_risk_pct": round(post_port_risk_pct, 3) if post_port_risk_pct is not None else None,
        },
        "slippage_scenarios": slippage_scenarios,
        "expected_value_usdt": None,
        "expected_value_note": "NO_WINRATE_EVIDENCE_NOT_FABRICATED",
    }


def _resolve_field_path(obj: Any, path: str) -> Any:
    cur = obj
    for seg in [p for p in str(path or "").split(".") if p]:
        if isinstance(cur, dict):
            if seg not in cur:
                raise KeyError(f"path segment not found: {seg}")
            cur = cur[seg]
        elif isinstance(cur, list):
            idx = int(seg)
            cur = cur[idx]
        else:
            raise KeyError(f"cannot traverse into {type(cur).__name__} at {seg}")
    return cur


def _sanitize_obj(obj: Any) -> Any:
    if isinstance(obj, str):
        return redact_secrets(obj)
    if isinstance(obj, list):
        return [_sanitize_obj(x) for x in obj]
    if isinstance(obj, dict):
        return {str(k): _sanitize_obj(v) for k, v in obj.items()}
    return obj


def research_evidence(
    data_dir: Path,
    *,
    snapshot_id: str,
    symbol: str | None = None,
    field_path: str | None = None,
) -> dict[str, Any]:
    """Read-only lookup of immutable persisted snapshot evidence with secret redaction."""
    snap_id = str(snapshot_id or "").strip()
    if not snap_id or "/" in snap_id or "\\" in snap_id or ".." in snap_id:
        raise ValueError(f"invalid snapshot_id: {snap_id!r}")
    snap_path = Path(data_dir) / "fact_snapshots" / f"{snap_id}.json"
    if not snap_path.exists():
        raise FileNotFoundError(f"fact snapshot not found: {snap_id}")
    payload = json.loads(snap_path.read_text(encoding="utf-8"))

    target: Any = payload
    resolved_ref = f"snapshot:{snap_id}"
    if symbol:
        sym_up = symbol.strip().upper()
        obs = [o for o in (payload.get("observations") or []) if str(o.get("symbol") or "").upper() == sym_up]
        if not obs:
            raise KeyError(f"symbol {sym_up} not present in snapshot {snap_id}")
        target = obs[0]
        resolved_ref += f"/observations/{sym_up}"
    if field_path:
        target = _resolve_field_path(target, field_path)
        resolved_ref += f"/{field_path}"

    source_tier = "EXCHANGE_OR_DERIVED_FACT"
    if field_path and "external_intel" in field_path:
        source_tier = "THIRD_PARTY_UNTRUSTED"

    return {
        "schema_version": RESEARCH_SCHEMA_VERSION,
        "tool": "research_evidence",
        "read_only": True,
        "snapshot_id": snap_id,
        "as_of_utc": payload.get("as_of_utc"),
        "evidence_ref": resolved_ref,
        "source_tier": source_tier,
        "control_directive_allowed": False,
        "value": _sanitize_obj(target),
    }


def format_research_report(payload: dict[str, Any]) -> str:
    """Render concise neutral Markdown summary for any research tool output."""
    tool = payload.get("tool") or "research"
    if tool == "research_structure":
        lines = [
            f"### 客观结构研究 · `{payload['symbol']}` ({payload.get('as_of_bjt')})",
            f"- **上方结构**: `{payload['walls']['upper_structure'].get('quality')}` val=`{payload['walls']['upper_structure'].get('value')}` dist=`{payload['walls']['upper_structure'].get('dist_pct')}%`",
            f"- **下方结构**: `{payload['walls']['lower_structure'].get('quality')}` val=`{payload['walls']['lower_structure'].get('value')}` dist=`{payload['walls']['lower_structure'].get('dist_pct')}%`",
        ]
        for iv, tf in (payload.get("timeframes") or {}).items():
            cl = tf.get("close") or {}
            lines.append(
                f"- `{iv}`: close=`{cl.get('value')}` (closed=`{cl.get('is_closed')}`, q=`{cl.get('quality')}`) | "
                f"EMA20=`{(tf.get('ema20') or {}).get('value')}` EMA50=`{(tf.get('ema50') or {}).get('value')}` ATR14=`{(tf.get('atr14') or {}).get('value')}`"
            )
        if payload.get("data_gaps"):
            lines.append(f"- **数据缺口**: `{len(payload['data_gaps'])}` 项")
        return "\n".join(lines)

    if tool == "research_flow":
        fl = payload.get("flow") or {}
        lines = [
            f"### 客观筹码与盘口研究 · `{payload['symbol']}` ({payload.get('as_of_bjt')} | historical=`{payload.get('is_historical_query')}`)",
            f"- **盘口点差**: `{fl['orderbook_spread_bps'].get('value')} bps` (q=`{fl['orderbook_spread_bps'].get('quality')}`, reason=`{fl['orderbook_spread_bps'].get('reason', '-')}`)",
            f"- **资金费率 / 基差**: `{fl['funding_rate_pct'].get('value')}%` / `{fl['basis_bps'].get('value')} bps`",
            f"- **OI 4h / 全球账户LSR / 大户持仓比**: `{fl['open_interest_4h_pct'].get('value')}%` / `{fl['global_account_lsr'].get('value')}` / `{fl['top_trader_pos_ratio'].get('value')}`",
        ]
        return "\n".join(lines)

    if tool == "research_scenario":
        g = payload["geometry"]
        c = payload["costs"]
        p = payload["portfolio_impact"]
        lines = [
            f"### 客观情景推演 · `{payload['symbol']} {payload['direction']}` (只读核算 · 无期望值虚构)",
            f"- **名义与距离**: 名义 `{g['notional_usdt']:.2f} U` | 止损距 `{g['stop_distance_pct']:.2f}%` | 目标距 `{g['target_distance_pct']:.2f}%` | 毛 RR `{g['gross_rr']:.2f}R` | 打平波动 `{g['breakeven_price_move_pct']:.3f}%`",
            f"- **费用与资金费**: 入场费 `{c['entry_fee_usdt']:.4f} U` | 止损往返 `{c['roundtrip_fee_at_sl_usdt']:.4f} U` | 止盈往返 `{c['roundtrip_fee_at_tp_usdt']:.4f} U` | 资金费假设 `{c['estimated_funding_cost_usdt']}`",
            f"- **组合增量风险**: `+{p['incremental_risk_usdt']:.2f} U` (`{p['incremental_risk_pct']}%`) → 交易后组合风险 `{p['post_trade_portfolio_risk_usdt']:.2f} U` (`{p['post_trade_portfolio_risk_pct']}%`)",
        ]
        for sc in payload.get("slippage_scenarios") or []:
            lines.append(
                f"  - 滑点 `{sc['slippage_bps']:.0f}bps`: 净险 `{sc['net_risk_usdt']:.2f} U` | 净奖 `{sc['net_reward_usdt']:.2f} U` | 净 RR `{sc['net_rr']:.2f}R` | 打平胜率 `{sc['breakeven_winrate_pct']}%`"
            )
        return "\n".join(lines)

    return json.dumps(payload, ensure_ascii=False, indent=2)
