"""Apex Desk OS v8 — Pure Objective Market Facts Layer (Batch B).

Design contract:
- Separates raw market facts from trading opinions, scores, and directional nudges.
- Every observation field carries explicit provenance & quality (`VALID`, `STALE`,
  `MISSING`, `ERROR`, `NONE_IN_WINDOW`). Missing or errored values are strictly `None`
  (never substituted with `0.0`, `OPEN_SKY`, or hypothetical R-multiples).
- Market discovery starts from the full pre-truncation tradable universe using strictly
  symmetric, sign-agnostic independent dimensions plus a pre-snapshot seeded random
  control, deduplicated and stably ordered by `symbol ASC`.
- Fixed anchors (`BTCUSDT`, `ETHUSDT`, `SOLUSDT`, `XAUUSDT`) and active position symbols
  ALWAYS produce an observation row even when upstream queries fail.
"""

from __future__ import annotations

import hashlib
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

BJT = timezone(timedelta(hours=8))

FACTS_SCHEMA_VERSION = "v8.facts.1"
ALGO_VERSION = "ema_atr_macro_v8_1"
FIXED_ANCHORS: tuple[str, ...] = ("BTCUSDT", "ETHUSDT", "SOLUSDT", "XAUUSDT")

# Whitelist guard: forbidden legacy scoring/directional keys MUST NEVER leak into facts view
FORBIDDEN_FACT_KEYS: frozenset[str] = frozenset(
    {
        "readiness_score",
        "clean_score",
        "score_breakdown",
        "long_challengers",
        "short_challengers",
        "wall_warning_tag",
        "crowding_hint",
        "max_viable_entry",
        "sug_entry_1hE20",
        "sug_sl_struct",
        "sug_sl_15atr",
        "sug_tp1",
        "sug_tp2",
        "net_rr",
        "gross_rr",
    }
)


def _utc_iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _ms_to_utc_iso(ms: int | None) -> str | None:
    if not ms or ms <= 0:
        return None
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).isoformat().replace("+00:00", "Z")


def _safe_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        out = float(val)
    except (TypeError, ValueError):
        return None
    if out != out:  # NaN
        return None
    return out


def make_field(
    value: Any,
    *,
    unit: str,
    source: str,
    observed_at_utc: str | None,
    available_at_utc: str,
    window: str = "spot",
    quality: str = "VALID",
    extra: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build a canonical provenance-tagged fact field."""
    q = str(quality or "MISSING").upper()
    if q not in {"VALID", "STALE", "MISSING", "ERROR", "NONE_IN_WINDOW"}:
        q = "ERROR"
    out: dict[str, Any] = {
        "value": value if q in {"VALID", "STALE"} else None,
        "unit": unit,
        "source": source,
        "observed_at_utc": observed_at_utc,
        "available_at_utc": available_at_utc,
        "window": window,
        "quality": q,
    }
    if extra:
        out.update(extra)
    return out


def _ema_series(closes: list[float], period: int) -> float | None:
    if len(closes) < period or period <= 0:
        return None
    k = 2.0 / (period + 1)
    ema = sum(closes[:period]) / period
    for px in closes[period:]:
        ema = px * k + ema * (1.0 - k)
    return ema


def _atr_from_klines(klines: list[list[Any]], period: int = 14) -> float | None:
    if len(klines) < period + 1:
        return None
    trs: list[float] = []
    for i in range(1, len(klines)):
        try:
            hi = float(klines[i][2])
            lo = float(klines[i][3])
            prev_c = float(klines[i - 1][4])
        except (IndexError, TypeError, ValueError):
            continue
        trs.append(max(hi - lo, abs(hi - prev_c), abs(lo - prev_c)))
    if len(trs) < period:
        return None
    return sum(trs[-period:]) / period


def select_fact_universe(
    tradable_raw: list[dict[str, Any]],
    *,
    as_of_utc: datetime,
    active_position_syms: set[str] | None = None,
    pending_order_syms: set[str] | None = None,
    min_quote_volume: float = 50_000_000.0,
    abs_change_k: int = 4,
    volume_k: int = 4,
    abs_funding_k: int = 4,
    random_k: int = 2,
    seed_override: str | None = None,
) -> tuple[list[tuple[str, list[str]]], dict[str, Any]]:
    """Select symbols from the full pre-truncation universe via strictly symmetric dimensions.

    Invariants:
    - Reversing all `change_24h_pct` signs, reversing all `funding_rate` signs,
      scrambling any legacy score fields, or shuffling input order produces the
      EXACT same selected symbol list and alphabetical display order.
    - Fixed anchors and active positions/orders are ALWAYS included even if missing
      from the ticker snapshot.
    """
    pos_set = {s.strip().upper() for s in (active_position_syms or set()) if s}
    ord_set = {s.strip().upper() for s in (pending_order_syms or set()) if s}
    anchor_set = set(FIXED_ANCHORS)

    # Deduplicate raw records deterministically by symbol
    by_sym: dict[str, dict[str, Any]] = {}
    for row in tradable_raw:
        sym = str(row.get("symbol") or "").strip().upper()
        if sym:
            by_sym[sym] = row

    exclusion_reasons: dict[str, int] = {
        "missing_last_price": 0,
        "below_min_quote_volume": 0,
    }
    eligible: list[dict[str, Any]] = []
    for sym in sorted(by_sym):
        row = by_sym[sym]
        lpx = _safe_float(row.get("last_trade_price") if row.get("last_trade_price") is not None else row.get("last_price"))
        qvol = _safe_float(row.get("quote_volume_24h")) or 0.0
        if lpx is None or lpx <= 0:
            exclusion_reasons["missing_last_price"] += 1
            continue
        if qvol < min_quote_volume:
            exclusion_reasons["below_min_quote_volume"] += 1
            continue
        eligible.append(row)

    reasons_map: dict[str, set[str]] = {}

    def _add(sym: str, reason: str) -> None:
        reasons_map.setdefault(sym, set()).add(reason)

    for sym in sorted(anchor_set):
        _add(sym, "FIXED_ANCHOR")
    for sym in sorted(pos_set):
        _add(sym, "ACTIVE_POSITION")
    for sym in sorted(ord_set):
        _add(sym, "PENDING_ORDER")

    # Dimension 1 (Symmetric): top abs(change_24h_pct)
    chg_cands = [
        r for r in eligible
        if _safe_float(r.get("raw_change_24h_pct") if "raw_change_24h_pct" in r else r.get("change_24h_pct")) is not None
    ]
    chg_ranked = sorted(
        chg_cands,
        key=lambda r: (
            -abs(float(r["raw_change_24h_pct"] if "raw_change_24h_pct" in r else r["change_24h_pct"])),
            str(r["symbol"]).upper(),
        ),
    )
    for r in chg_ranked[: max(0, int(abs_change_k))]:
        _add(str(r["symbol"]).upper(), "ABS_CHANGE_24H")

    # Dimension 2 (Symmetric): top quote_volume_24h
    vol_ranked = sorted(
        eligible,
        key=lambda r: (-(_safe_float(r.get("quote_volume_24h")) or 0.0), str(r["symbol"]).upper()),
    )
    for r in vol_ranked[: max(0, int(volume_k))]:
        _add(str(r["symbol"]).upper(), "VOLUME_TOP")

    # Dimension 3 (Symmetric): top abs(funding_rate)
    fr_cands = [r for r in eligible if _safe_float(r.get("funding_rate")) is not None]
    fr_ranked = sorted(
        fr_cands,
        key=lambda r: (-abs(float(r["funding_rate"])), str(r["symbol"]).upper()),
    )
    for r in fr_ranked[: max(0, int(abs_funding_k))]:
        _add(str(r["symbol"]).upper(), "ABS_FUNDING_EXTREME")

    # Dimension 4 (Deterministic seeded random control determined BEFORE snapshot)
    seed_str = seed_override or hashlib.sha256(
        f"{as_of_utc.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%M')}|{FACTS_SCHEMA_VERSION}".encode("ascii")
    ).hexdigest()[:16]
    remaining_syms = sorted(
        {str(r["symbol"]).upper() for r in eligible} - set(reasons_map.keys())
    )
    if remaining_syms and random_k > 0:
        rng = random.Random(seed_str)
        picked = rng.sample(remaining_syms, min(int(random_k), len(remaining_syms)))
        for sym in sorted(picked):
            _add(sym, "RANDOM_CONTROL")

    selected = [(sym, sorted(reasons_map[sym])) for sym in sorted(reasons_map.keys())]
    eligible_syms = {str(r["symbol"]).upper() for r in eligible}
    displayed_from_eligible = sum(1 for sym, _ in selected if sym in eligible_syms)
    coverage = {
        "universe_total": len(by_sym),
        "eligible_count": len(eligible),
        "displayed_count": len(selected),
        "truncated_count": max(0, len(eligible) - displayed_from_eligible),
        "exclusion_reasons": exclusion_reasons,
        "selection_budget": {
            "min_quote_volume_usdt": min_quote_volume,
            "abs_change_k": abs_change_k,
            "volume_k": volume_k,
            "abs_funding_k": abs_funding_k,
            "random_k": random_k,
        },
        "random_seed": seed_str,
        "algo_version": ALGO_VERSION,
        "display_order": "symbol_asc",
    }
    return selected, coverage


def _extract_kline_close_info(
    klines: list[list[Any]] | None,
    *,
    as_of_ms: int,
    interval: str,
    available_at_utc: str,
) -> tuple[dict[str, Any], list[float], bool]:
    """Return (kline_close_field, closed_or_all_closes, is_closed)."""
    if klines is None:
        return (
            make_field(
                None,
                unit="USDT",
                source=f"binance_klines_{interval}",
                observed_at_utc=None,
                available_at_utc=available_at_utc,
                window=interval,
                quality="ERROR",
                extra={"is_closed": None, "sample_size": 0},
            ),
            [],
            False,
        )
    if not klines:
        return (
            make_field(
                None,
                unit="USDT",
                source=f"binance_klines_{interval}",
                observed_at_utc=None,
                available_at_utc=available_at_utc,
                window=interval,
                quality="MISSING",
                extra={"is_closed": None, "sample_size": 0},
            ),
            [],
            False,
        )

    last_bar = klines[-1]
    try:
        last_close = float(last_bar[4])
        close_time_ms = int(last_bar[6])
    except (IndexError, TypeError, ValueError):
        return (
            make_field(
                None,
                unit="USDT",
                source=f"binance_klines_{interval}",
                observed_at_utc=None,
                available_at_utc=available_at_utc,
                window=interval,
                quality="ERROR",
                extra={"is_closed": None, "sample_size": len(klines)},
            ),
            [],
            False,
        )

    is_closed = close_time_ms <= as_of_ms
    closes = [float(b[4]) for b in klines if len(b) >= 5]
    return (
        make_field(
            last_close,
            unit="USDT",
            source=f"binance_klines_{interval}",
            observed_at_utc=_ms_to_utc_iso(min(close_time_ms, as_of_ms)),
            available_at_utc=available_at_utc,
            window=interval,
            quality="VALID",
            extra={
                "is_closed": is_closed,
                "close_time_utc": _ms_to_utc_iso(close_time_ms),
                "sample_size": len(closes),
            },
        ),
        closes,
        is_closed,
    )


def _extract_structure_side(
    macro_res: Any,
    macro_error: str | None,
    *,
    ref_price: float | None,
    atr_1h: float | None,
    available_at_utc: str,
    side_label: str,
) -> dict[str, Any]:
    """Convert macro structure lookup result into a strictly honest objective field.

    Never emits `OPEN_SKY` on errors and never computes hypothetical R-multiples.
    """
    if macro_error:
        return make_field(
            None,
            unit="USDT",
            source=f"analytics_macro_{side_label}",
            observed_at_utc=None,
            available_at_utc=available_at_utc,
            window="4h_1d",
            quality="ERROR",
            extra={"algo_version": ALGO_VERSION, "error": macro_error},
        )
    if macro_res is None:
        return make_field(
            None,
            unit="USDT",
            source=f"analytics_macro_{side_label}",
            observed_at_utc=None,
            available_at_utc=available_at_utc,
            window="4h_1d",
            quality="MISSING",
            extra={"algo_version": ALGO_VERSION},
        )

    wall_px = _safe_float(getattr(macro_res, "nearest_wall_price", None))
    wall_type = getattr(macro_res, "wall_type", None)
    if wall_px is None or wall_px <= 0:
        return make_field(
            None,
            unit="USDT",
            source=f"analytics_macro_{side_label}",
            observed_at_utc=available_at_utc,
            available_at_utc=available_at_utc,
            window="4h_1d",
            quality="NONE_IN_WINDOW",
            extra={
                "algo_version": ALGO_VERSION,
                "data_quality": getattr(macro_res, "data_quality", None),
            },
        )

    dist_price = round(wall_px - ref_price, 6) if (ref_price and ref_price > 0) else None
    dist_pct = round((wall_px - ref_price) / ref_price * 100.0, 3) if (ref_price and ref_price > 0) else None
    dist_atr = round(abs(wall_px - ref_price) / atr_1h, 2) if (ref_price and atr_1h and atr_1h > 0) else None
    return make_field(
        round(wall_px, 6),
        unit="USDT",
        source=f"analytics_macro_{side_label}",
        observed_at_utc=available_at_utc,
        available_at_utc=available_at_utc,
        window="4h_1d",
        quality="VALID",
        extra={
            "algo_version": ALGO_VERSION,
            "wall_type": str(wall_type or "UNKNOWN"),
            "dist_price": dist_price,
            "dist_pct": dist_pct,
            "dist_atr": dist_atr,
            "data_quality": getattr(macro_res, "data_quality", None),
        },
    )


def build_symbol_observation(
    *,
    symbol: str,
    selection_reasons: list[str],
    meta: dict[str, Any] | None,
    sym_bundle: dict[str, Any] | None,
    macro_up: Any = None,
    macro_up_error: str | None = None,
    macro_dn: Any = None,
    macro_dn_error: str | None = None,
    as_of_utc: datetime,
    data_gaps: list[dict[str, Any]],
) -> dict[str, Any]:
    """Build one neutral, provenance-tagged observation row for a single symbol."""
    avail_iso = _utc_iso(as_of_utc)
    as_of_ms = int(as_of_utc.timestamp() * 1000)
    m = meta or {}
    b = sym_bundle or {}

    def _gap(field: str, quality: str, reason: str) -> None:
        data_gaps.append({"symbol": symbol, "field": field, "quality": quality, "reason": reason})

    # 1. Raw prices (strictly separated: mark_price vs last_trade_price vs kline_1h_close)
    mark_val = _safe_float(m.get("mark_price"))
    mark_obs = _ms_to_utc_iso(m.get("premium_observed_ms"))
    mark_q = "VALID" if (mark_val is not None and mark_val > 0) else "MISSING"
    if mark_q != "VALID":
        _gap("mark_price", mark_q, "premium_index_mark_unavailable")
    mark_field = make_field(
        mark_val,
        unit="USDT",
        source="binance_premium_index",
        observed_at_utc=mark_obs,
        available_at_utc=avail_iso,
        window="spot",
        quality=mark_q,
    )

    last_val = _safe_float(m.get("last_trade_price") if m.get("last_trade_price") is not None else m.get("last_price"))
    tick_obs = _ms_to_utc_iso(m.get("ticker_observed_ms"))
    last_q = "VALID" if (last_val is not None and last_val > 0) else "MISSING"
    if last_q != "VALID":
        _gap("last_trade_price", last_q, "ticker_24hr_unavailable")
    last_field = make_field(
        last_val,
        unit="USDT",
        source="binance_ticker_24hr",
        observed_at_utc=tick_obs,
        available_at_utc=avail_iso,
        window="24h",
        quality=last_q,
    )

    raw_chg = _safe_float(m.get("raw_change_24h_pct") if "raw_change_24h_pct" in m else m.get("change_24h_pct"))
    chg_q = "VALID" if raw_chg is not None else "MISSING"
    if chg_q != "VALID":
        _gap("change_24h_pct", chg_q, "ticker_24hr_change_missing")
    chg_field = make_field(
        round(raw_chg, 2) if raw_chg is not None else None,
        unit="pct",
        source="binance_ticker_24hr",
        observed_at_utc=tick_obs,
        available_at_utc=avail_iso,
        window="24h",
        quality=chg_q,
    )

    kl1h = b.get("kl1h") if "kl1h" in b else None
    kl4h = b.get("kl4h") if "kl4h" in b else None
    kl1h_field, c1, kl1h_closed = _extract_kline_close_info(kl1h, as_of_ms=as_of_ms, interval="1h", available_at_utc=avail_iso)
    if kl1h_field["quality"] in {"ERROR", "MISSING"}:
        _gap("kline_1h_close", kl1h_field["quality"], "klines_1h_unavailable")
    kl4h_field, c4, kl4h_closed = _extract_kline_close_info(kl4h, as_of_ms=as_of_ms, interval="4h", available_at_utc=avail_iso)

    # Reference price strictly for distance computations ONLY (never written into mark_price!)
    ref_price = mark_val or last_val or _safe_float(kl1h_field.get("value"))

    # 2. Derived technicals (explicit algo_version, sample_size, closed-bar status)
    atr_1h = _atr_from_klines(kl1h or [], 14) if isinstance(kl1h, list) else None
    atr_1h_pct = round(atr_1h / ref_price * 100.0, 3) if (atr_1h is not None and ref_price and ref_price > 0) else None
    atr_field = make_field(
        round(atr_1h, 6) if atr_1h is not None else None,
        unit="USDT",
        source="derived_atr_14",
        observed_at_utc=kl1h_field["observed_at_utc"],
        available_at_utc=avail_iso,
        window="14x1h",
        quality="VALID" if atr_1h is not None else "MISSING",
        extra={
            "algo_version": ALGO_VERSION,
            "pct_of_ref": atr_1h_pct,
            "sample_size": len(kl1h) if isinstance(kl1h, list) else 0,
            "last_bar_closed": kl1h_closed,
        },
    )

    ema20_1h = _ema_series(c1, 20)
    ema20_4h = _ema_series(c4, 20)
    ema4h_200 = _safe_float(getattr(macro_up, "ema4h_200", None)) if macro_up is not None else _ema_series(c4, 200)
    ema1d_20 = _safe_float(getattr(macro_up, "ema1d_20", None)) if macro_up is not None else None
    ema1d_50 = _safe_float(getattr(macro_up, "ema1d_50", None)) if macro_up is not None else None

    def _ema_field(val: float | None, window: str, sample_sz: int, bar_closed: bool | None) -> dict[str, Any]:
        dist_pct = round((ref_price - val) / val * 100.0, 3) if (val and val > 0 and ref_price) else None
        dist_atr = round((ref_price - val) / atr_1h, 2) if (val and ref_price and atr_1h and atr_1h > 0) else None
        return make_field(
            round(val, 6) if val is not None else None,
            unit="USDT",
            source="derived_ema",
            observed_at_utc=avail_iso if val is not None else None,
            available_at_utc=avail_iso,
            window=window,
            quality="VALID" if val is not None else "MISSING",
            extra={
                "algo_version": ALGO_VERSION,
                "sample_size": sample_sz,
                "last_bar_closed": bar_closed,
                "price_minus_ema_pct": dist_pct,
                "price_minus_ema_atr": dist_atr,
            },
        )

    # 3. Two-sided structural walls (never fake OPEN_SKY on error, never compute R)
    upper_struct = _extract_structure_side(
        macro_up, macro_up_error, ref_price=ref_price, atr_1h=atr_1h, available_at_utc=avail_iso, side_label="upper"
    )
    if upper_struct["quality"] == "ERROR":
        _gap("upper_structure", "ERROR", str(macro_up_error))
    lower_struct = _extract_structure_side(
        macro_dn, macro_dn_error, ref_price=ref_price, atr_1h=atr_1h, available_at_utc=avail_iso, side_label="lower"
    )
    if lower_struct["quality"] == "ERROR":
        _gap("lower_structure", "ERROR", str(macro_dn_error))

    # 4. Separated microstructure & derivatives facts (zero motive inference)
    fr_val = _safe_float(m.get("funding_rate"))
    fr_field = make_field(
        round(fr_val * 100.0, 4) if fr_val is not None else None,
        unit="pct_per_8h",
        source="binance_premium_index",
        observed_at_utc=mark_obs,
        available_at_utc=avail_iso,
        window="8h",
        quality="VALID" if fr_val is not None else "MISSING",
    )
    if fr_val is None:
        _gap("funding_rate_pct", "MISSING", "funding_rate_unavailable")

    basis_val = _safe_float(m.get("basis_bps"))
    basis_field = make_field(
        round(basis_val, 2) if basis_val is not None else None,
        unit="bps",
        source="binance_premium_index",
        observed_at_utc=mark_obs,
        available_at_utc=avail_iso,
        window="spot",
        quality="VALID" if basis_val is not None else "MISSING",
    )

    vol_val = _safe_float(m.get("quote_volume_24h"))
    vol_field = make_field(
        round(vol_val, 2) if vol_val is not None else None,
        unit="USDT",
        source="binance_ticker_24hr",
        observed_at_utc=tick_obs,
        available_at_utc=avail_iso,
        window="24h",
        quality="VALID" if vol_val is not None else "MISSING",
    )

    oi4h_val = _safe_float(b.get("oi4h_pct"))
    oi_field = make_field(
        round(oi4h_val, 2) if oi4h_val is not None else None,
        unit="pct",
        source="binance_open_interest_hist",
        observed_at_utc=avail_iso if oi4h_val is not None else None,
        available_at_utc=avail_iso,
        window="4h",
        quality="VALID" if oi4h_val is not None else "MISSING",
    )

    lsr_val = _safe_float(b.get("lsr"))
    lsr_field = make_field(
        round(lsr_val, 3) if lsr_val is not None else None,
        unit="ratio",
        source="binance_global_account_lsr",
        observed_at_utc=avail_iso if lsr_val is not None else None,
        available_at_utc=avail_iso,
        window="1h",
        quality="VALID" if lsr_val is not None else "MISSING",
        extra={"definition": "global_accounts_long_short_ratio"},
    )

    top_val = _safe_float(b.get("top"))
    top_field = make_field(
        round(top_val, 3) if top_val is not None else None,
        unit="ratio",
        source="binance_top_position_ratio",
        observed_at_utc=avail_iso if top_val is not None else None,
        available_at_utc=avail_iso,
        window="1h",
        quality="VALID" if top_val is not None else "MISSING",
        extra={"definition": "top_traders_position_long_short_ratio"},
    )

    depth = b.get("depth") if isinstance(b.get("depth"), dict) else None
    spread_bps = None
    top_bid = None
    top_ask = None
    if depth:
        bids = depth.get("bids") or []
        asks = depth.get("asks") or []
        if bids and asks:
            b0 = _safe_float(bids[0][0])
            a0 = _safe_float(asks[0][0])
            if b0 and a0 and (a0 + b0) > 0:
                spread_bps = round((a0 - b0) / ((a0 + b0) / 2.0) * 10000.0, 2)
        if bids:
            tb = max(bids[:10], key=lambda x: (_safe_float(x[0]) or 0.0) * (_safe_float(x[1]) or 0.0))
            bp, bq = _safe_float(tb[0]), _safe_float(tb[1])
            if bp and bq:
                top_bid = {"price": bp, "notional_usdt": round(bp * bq, 2)}
        if asks:
            ta = max(asks[:10], key=lambda x: (_safe_float(x[0]) or 0.0) * (_safe_float(x[1]) or 0.0))
            ap, aq = _safe_float(ta[0]), _safe_float(ta[1])
            if ap and aq:
                top_ask = {"price": ap, "notional_usdt": round(ap * aq, 2)}

    spread_field = make_field(
        spread_bps,
        unit="bps",
        source="binance_depth_20",
        observed_at_utc=avail_iso if spread_bps is not None else None,
        available_at_utc=avail_iso,
        window="spot_top20",
        quality="VALID" if spread_bps is not None else "MISSING",
        extra={"top_bid_wall": top_bid, "top_ask_wall": top_ask},
    )

    return {
        "symbol": symbol,
        "bucket": str(m.get("bucket") or "UNKNOWN"),
        "selection_reasons": list(selection_reasons),
        "raw": {
            "mark_price": mark_field,
            "last_trade_price": last_field,
            "kline_1h_close": kl1h_field,
            "kline_4h_close": kl4h_field,
            "change_24h_pct": chg_field,
            "quote_volume_24h_usdt": vol_field,
            "funding_rate_pct": fr_field,
            "basis_bps": basis_field,
            "spread_bps": spread_field,
            "oi_4h_pct": oi_field,
            "global_account_lsr": lsr_field,
            "top_trader_pos_ratio": top_field,
        },
        "derived": {
            "atr_1h": atr_field,
            "ema20_1h": _ema_field(ema20_1h, "20x1h", len(c1), kl1h_closed),
            "ema20_4h": _ema_field(ema20_4h, "20x4h", len(c4), kl4h_closed),
            "ema200_4h": _ema_field(ema4h_200, "200x4h", max(len(c4), 200 if ema4h_200 else 0), kl4h_closed),
            "ema20_1d": _ema_field(ema1d_20, "20x1d", 20 if ema1d_20 else 0, None),
            "ema50_1d": _ema_field(ema1d_50, "50x1d", 50 if ema1d_50 else 0, None),
            "upper_structure": upper_struct,
            "lower_structure": lower_struct,
        },
    }


def persist_fact_snapshot(data_dir: Path, payload: dict[str, Any]) -> Path:
    """Persist an immutable JSON snapshot under `data_dir/fact_snapshots/<snapshot_id>.json`."""
    snap_id = str(payload.get("snapshot_id") or "").strip()
    if not snap_id or "/" in snap_id or "\\" in snap_id or ".." in snap_id:
        raise ValueError(f"invalid snapshot_id: {snap_id!r}")
    folder = Path(data_dir) / "fact_snapshots"
    folder.mkdir(parents=True, exist_ok=True)
    target = folder / f"{snap_id}.json"
    tmp = target.with_suffix(".part")
    raw = json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True).encode("utf-8")
    try:
        tmp.write_bytes(raw)
        tmp.replace(target)
    finally:
        tmp.unlink(missing_ok=True)
    return target


def build_facts_view(
    *,
    as_of_utc: datetime,
    coverage: dict[str, Any],
    risk: dict[str, Any],
    positions: list[dict[str, Any]],
    orders: list[dict[str, Any]],
    observations: list[dict[str, Any]],
    data_gaps: list[dict[str, Any]],
    external_intel: dict[str, Any] | None = None,
    safety_alerts: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    """Assemble strictly whitelisted v8 facts payload with deterministic content-addressed snapshot_id."""
    as_of_iso = _utc_iso(as_of_utc)
    as_of_bjt = as_of_utc.astimezone(BJT).strftime("%Y-%m-%d %H:%M:%S BJT")

    # Clean external third-party intel (explicitly untrusted, zero control directives)
    ext_block: dict[str, Any] | None = None
    if isinstance(external_intel, dict):
        ext_block = {
            "source_tier": "THIRD_PARTY_UNTRUSTED",
            "control_directive_allowed": False,
            "channels": list(external_intel.get("channels") or []),
            "new_candidates_count": len(external_intel.get("new_candidates") or []),
            "new_candidates": [
                {
                    "channel": str(m.get("channel") or ""),
                    "message_id": m.get("message_id"),
                    "published_at": m.get("published_at"),
                    "symbols": list(m.get("symbols") or []),
                    "text_excerpt": str(m.get("text") or "")[:240],
                }
                for m in (external_intel.get("new_candidates") or [])[:10]
            ],
            "errors": list(external_intel.get("errors") or []),
        }

    # Strictly sorted observations by symbol ASC
    obs_sorted = sorted(observations, key=lambda x: str(x.get("symbol") or ""))

    body = {
        "schema_version": FACTS_SCHEMA_VERSION,
        "as_of_utc": as_of_iso,
        "as_of_bjt": as_of_bjt,
        "algo_version": ALGO_VERSION,
        "coverage": coverage,
        "risk": risk,
        "safety_alerts": list(safety_alerts or []),
        "positions": positions,
        "orders": orders,
        "observations": obs_sorted,
        "external_intel": ext_block,
        "data_gaps": data_gaps,
    }
    digest = hashlib.sha256(
        json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()[:12]
    stamp = as_of_utc.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    snapshot_id = f"snap_{stamp}_{digest}"
    return {"snapshot_id": snapshot_id, **body}


def _fmt_q_val(field: dict[str, Any], *, digits: int = 4, signed: bool = False) -> str:
    q = str(field.get("quality") or "MISSING").upper()
    if q == "NONE_IN_WINDOW":
        return "本窗口未检出"
    if q == "ERROR":
        return "计算失败"
    if q == "MISSING":
        return "缺失"
    val = field.get("value")
    if val is None:
        return "缺失"
    if isinstance(val, (int, float)):
        fmt = f"{val:+.{digits}f}" if signed else f"{val:.{digits}f}"
        if "." in fmt:
            fmt = fmt.rstrip("0").rstrip(".")
        return f"{fmt} (STALE)" if q == "STALE" else fmt
    return str(val)


def format_facts_report(payload: dict[str, Any]) -> str:
    """Render pure objective Markdown from a whitelisted v8 facts payload.

    Zero scores, zero direction recommendations, zero motive interpretations.
    """
    rk = payload.get("risk") or {}
    cov = payload.get("coverage") or {}
    lines: list[str] = [
        f"### 市场客观事实快照 (`{payload.get('snapshot_id')}` | {payload.get('as_of_bjt')} | schema `{payload.get('schema_version')}`)",
        (
            f"- **账户与硬风控**: 净值 `{rk.get('equity_usdt', '-')}` U | 风控净值 `{rk.get('risk_equity_usdt', '-')}` U | "
            f"可用 `{rk.get('available_usdt', '-')}` U | 档位 `{rk.get('tier', '-')}` | "
            f"常规槽 `{rk.get('regular_unbe_count', 0)}/{rk.get('regular_slots_total', '-')}` (总持仓 `{rk.get('positions_total', 0)}`) | "
            f"黄金槽 `{rk.get('gold_used', 0)}/{rk.get('gold_slots_total', 2)}` (未保本 `{rk.get('gold_unbe_count', 0)}`, 名义 `{rk.get('gold_notional_x', 0):.2f}x/8.0x`) | "
            f"日硬熔断 `-{rk.get('daily_fuse_pct', '-')}%`"
        ),
        (
            f"- **交易时段**: 美股 `{rk.get('us_equity_status', '-')}` | COMEX 黄金 `{rk.get('comex_gold_status', '-')}` | "
            f"关键数据禁新开风险=`{rk.get('data_safety_block', False)}`"
        ),
        (
            f"- **发现覆盖 (`{cov.get('algo_version', '-')}`, seed `{cov.get('random_seed', '-')}`)**: "
            f"合约全集 `{cov.get('universe_total', 0)}` | 合格 `{cov.get('eligible_count', 0)}` | "
            f"展示 `{cov.get('displayed_count', 0)}` | 截断 `{cov.get('truncated_count', 0)}` | 排序 `{cov.get('display_order', 'symbol_asc')}`"
        ),
    ]

    alerts = payload.get("safety_alerts") or []
    if alerts:
        lines.append("\n#### 安全与保护告警（仅客观风险，非交易建议）")
        for a in alerts:
            lines.append(f"- **[{a.get('priority', 'P1')}] {a.get('symbol', '-')}** ({a.get('code', 'SAFETY')}): {a.get('detail', '')}")

    positions = payload.get("positions") or []
    lines.append(f"\n#### 持仓事实 ({len(positions)})")
    if not positions:
        lines.append("- 无活跃持仓")
    for p in positions:
        lines.append(
            f"- `{p['symbol']}` [{p.get('bucket', '?')}] `{p['side']}` qty=`{p['qty']}` "
            f"均价=`{p['entry']}` 标记价=`{p['mark']}` 浮盈=`{p['upnl']:+.2f} U` | "
            f"硬损=`{p.get('hard_sl_price')}` (已保本=`{p.get('be_locked')}`, 引擎=`{p.get('exit_engine_version', '-')}`, 阶段=`{p.get('exit_stage', '-')}`)"
        )

    orders = payload.get("orders") or []
    lines.append(f"\n#### 未成交限价单事实 ({len(orders)})")
    if not orders:
        lines.append("- 无未成交限价单")
    for o in orders:
        lines.append(
            f"- `{o['symbol']}` #{o.get('order_id')} `{o.get('side')}@{o.get('price')}` "
            f"(现价 `{o.get('ref_price')}`, 距 `{o.get('dist_pct')}%` / `{o.get('dist_atr')}×ATR`, 已挂 `{o.get('age_min')}m`)"
        )

    obs = payload.get("observations") or []
    lines.append(f"\n#### 标的客观观察表 (一行一标 · 按 symbol 字典序 · 共 {len(obs)} 标的)")
    for row in obs:
        raw = row.get("raw") or {}
        der = row.get("derived") or {}
        reasons = ",".join(row.get("selection_reasons") or [])
        mk = _fmt_q_val(raw.get("mark_price") or {}, digits=5)
        lt = _fmt_q_val(raw.get("last_trade_price") or {}, digits=5)
        k1 = raw.get("kline_1h_close") or {}
        k1_s = _fmt_q_val(k1, digits=5)
        k1_cl = "已收盘" if k1.get("is_closed") is True else ("未收盘" if k1.get("is_closed") is False else "未知")
        chg = _fmt_q_val(raw.get("change_24h_pct") or {}, digits=2, signed=True)
        fr = _fmt_q_val(raw.get("funding_rate_pct") or {}, digits=4, signed=True)
        atr = der.get("atr_1h") or {}
        atr_pct = atr.get("pct_of_ref")
        e4 = der.get("ema200_4h") or {}
        e1d50 = der.get("ema50_1d") or {}
        up = der.get("upper_structure") or {}
        dn = der.get("lower_structure") or {}

        up_s = (
            f"{up.get('wall_type')}@{_fmt_q_val(up, digits=5)}({up.get('dist_pct'):+.2f}%/{up.get('dist_atr')}ATR)"
            if up.get("quality") == "VALID" and up.get("dist_pct") is not None
            else _fmt_q_val(up, digits=5)
        )
        dn_s = (
            f"{dn.get('wall_type')}@{_fmt_q_val(dn, digits=5)}({dn.get('dist_pct'):+.2f}%/{dn.get('dist_atr')}ATR)"
            if dn.get("quality") == "VALID" and dn.get("dist_pct") is not None
            else _fmt_q_val(dn, digits=5)
        )
        e4_s = f"{_fmt_q_val(e4, digits=5)}({e4.get('price_minus_ema_pct'):+.2f}%)" if e4.get("quality") == "VALID" and e4.get("price_minus_ema_pct") is not None else _fmt_q_val(e4, digits=5)
        e50_s = f"{_fmt_q_val(e1d50, digits=5)}({e1d50.get('price_minus_ema_pct'):+.2f}%)" if e1d50.get("quality") == "VALID" and e1d50.get("price_minus_ema_pct") is not None else _fmt_q_val(e1d50, digits=5)

        lines.append(
            f"- `{row['symbol']}` [{row.get('bucket', '?')}] 入选=`{reasons}` | "
            f"标记价=`{mk}` 成交价=`{lt}` 1h末价=`{k1_s}`({k1_cl}) 24h=`{chg}%` | "
            f"1hATR=`{atr_pct if atr_pct is not None else '缺失'}%` 4hE200=`{e4_s}` 1dE50=`{e50_s}` | "
            f"上方结构=`{up_s}` 下方结构=`{dn_s}` | "
            f"费率=`{fr}%` 点差=`{_fmt_q_val(raw.get('spread_bps') or {}, digits=2)}bps` "
            f"OI4h=`{_fmt_q_val(raw.get('oi_4h_pct') or {}, digits=2, signed=True)}%` "
            f"LSR=`{_fmt_q_val(raw.get('global_account_lsr') or {}, digits=2)}` "
            f"TOP=`{_fmt_q_val(raw.get('top_trader_pos_ratio') or {}, digits=2)}`"
        )

    ext = payload.get("external_intel")
    if isinstance(ext, dict):
        lines.append(
            f"\n#### 外部第三方情报 (`source_tier={ext.get('source_tier')}` · 严禁作控制指令)"
        )
        lines.append(
            f"- 频道 `{','.join(ext.get('channels') or [])}` | 新候选 `{ext.get('new_candidates_count', 0)}` 条"
        )
        for item in ext.get("new_candidates") or []:
            lines.append(
                f"  - `{item.get('channel')}/{item.get('message_id')}` [{','.join(item.get('symbols') or [])}]: {item.get('text_excerpt')}"
            )

    gaps = payload.get("data_gaps") or []
    lines.append(f"\n#### 数据缺口与异常明细 ({len(gaps)})")
    if not gaps:
        lines.append("- 无数据缺口")
    else:
        for g in gaps[:20]:
            lines.append(f"- `{g.get('symbol')}`.{g.get('field')} [`{g.get('quality')}`]: {g.get('reason')}")
        if len(gaps) > 20:
            lines.append(f"- ... 其余 {len(gaps) - 20} 项详见 `--json`")

    return "\n".join(lines)
