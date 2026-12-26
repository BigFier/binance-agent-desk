from __future__ import annotations

import bisect
import json
import math
import os
import threading
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any

from .analytics import (
    MACRO_AT_WALL_ROOM_R,
    MACRO_GATE_MIN_ROOM_R,
    MACRO_HARD_ENTRY_WALL_SOURCES,
    MACRO_MIN_NET_RR,
    MACRO_REGIME_AT_WALL_CEILING,
    MACRO_REGIME_BOX_RANGE,
    MacroStructureResult,
    align_targets_to_macro_wall,
    analyze_macro_structure,
    compute_adx,
    compute_atr,
    compute_ema,
    compute_rsi,
    patch_daily_with_intraday,
    summarize_klines,
)
from .client import BinanceClient
from .config import PROJECT_ROOT, Settings
from .exit_engine import (
    STAGE_ORDER,
    ExitPolicy,
    LiveExitEngine,
    floor_step,
    fold_exit_legs,
)
from .planner import compute_autonomous_tier_limits, is_gold_symbol
from .pulse import (
    _detect_btc_regime,
    _session_clock_context,
    evaluate_zero_base_reprice_gate,
)
from .sizing import (
    SymbolRulesCache,
    build_m2_champ_policy_params,
    compute_live_net_rr,
    compute_position_risk_usdt,
    get_symbol_bucket,
)

# ---------------------------------------------------------------------------
# Constants (aligned 1:1 with live Apex Desk OS v7)
# ---------------------------------------------------------------------------

DEFAULT_REPLAY_SYMBOLS: tuple[str, ...] = (
    "BTCUSDT",
    "ETHUSDT",
    "SOLUSDT",
    "BNBUSDT",
    "XRPUSDT",
    "ALGOUSDT",
    "SUIUSDT",
    "LINKUSDT",
    "ENAUSDT",
    "XAUUSDT",
)

INTERVAL_MS: dict[str, int] = {
    "15m": 15 * 60_000,
    "1h": 60 * 60_000,
    "4h": 4 * 60 * 60_000,
    "1d": 24 * 60 * 60_000,
}

FETCH_LIMITS: dict[str, int] = {
    "1d": 120,
    "4h": 450,
    "1h": 1080,
    "15m": 1500,
}

MAKER_FEE_RATE = 0.0002        # 0.02% Maker entry & Maker TP1 trim
TAKER_FEE_RATE = 0.0005        # 0.05% Taker SL / Chandelier / Time-stop
SLIP_BPS_UNPROTECTED = 10.0    # 10 bps adverse slippage on INIT/HALF_RISK SL
SLIP_BPS_PROTECTED = 5.0       # 5 bps adverse slippage on BE/CHANDELIER SL
FUNDING_RATE_8H = 0.0001       # Conservative 1 bp / 8h carry estimate
ATR_FEE_WALL_PCT = 0.40        # Hard minimum 1h ATR% to clear fee wall
GOLD_MIN_SL_PCT = 1.00         # Hard minimum SL% for GOLD_MACRO
DEFAULT_LEVERAGE = 10
ORDER_TTL_MS = 4 * 3600_000    # 4h pending order auto-expiry

BJT = timezone(timedelta(hours=8))

DEFAULT_SYMBOL_RULES: dict[str, tuple[float, float, float, float]] = {
    "BTCUSDT": (0.1, 0.001, 0.001, 50.0),
    "ETHUSDT": (0.01, 0.001, 0.001, 20.0),
    "SOLUSDT": (0.01, 0.01, 0.01, 5.0),
    "BNBUSDT": (0.01, 0.01, 0.01, 5.0),
    "XRPUSDT": (0.0001, 0.1, 0.1, 5.0),
    "ALGOUSDT": (0.00001, 0.1, 0.1, 5.0),
    "SUIUSDT": (0.0001, 0.1, 0.1, 5.0),
    "LINKUSDT": (0.001, 0.01, 0.01, 20.0),
    "ENAUSDT": (0.00001, 1.0, 1.0, 5.0),
    "XAUUSDT": (0.01, 0.001, 0.001, 5.0),
}


def _round_tick(price: float, tick_size: float | None) -> float:
    if tick_size is not None and tick_size > 0:
        d_p = Decimal(str(price))
        d_t = Decimal(str(tick_size))
        steps = (d_p / d_t).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
        return float((steps * d_t).normalize())
    return round(float(price), 6)


def _write_json_atomic(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.tmp.{os.getpid()}.{threading.get_ident()}")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    for attempt in range(3):
        try:
            os.replace(tmp, path)
            return
        except OSError:
            if attempt == 2:
                try:
                    tmp.unlink(missing_ok=True)
                except Exception:
                    pass
                raise
            time.sleep(0.05)


def _normalize_kline(raw: list[Any], interval: str) -> list[Any]:
    open_ms = int(float(raw[0]))
    o = float(raw[1])
    h = float(raw[2])
    l = float(raw[3])
    c = float(raw[4])
    v = float(raw[5]) if len(raw) > 5 else 0.0
    close_ms = int(float(raw[6])) if len(raw) > 6 and float(raw[6]) > 0 else (open_ms + INTERVAL_MS[interval] - 1)
    return [open_ms, o, h, l, c, v, close_ms]


# ---------------------------------------------------------------------------
# Strict No-Lookahead Historical Dataset
# ---------------------------------------------------------------------------


class SymbolSeries:
    """Per-symbol multi-timeframe kline series with strict O(log N) close_time <= t slicing."""

    def __init__(
        self,
        symbol: str,
        klines_by_tf: dict[str, list[list[Any]]],
        rules: tuple[float | None, float | None, float, float],
    ) -> None:
        self.symbol = symbol.upper()
        self.rules = rules  # (tick_size, step_size, min_qty, min_notional)
        self._klines: dict[str, list[list[Any]]] = {}
        self._close_times: dict[str, list[int]] = {}
        self._open_index: dict[str, dict[int, int]] = {}

        for tf, rows in klines_by_tf.items():
            normed = sorted(
                (_normalize_kline(r, tf) for r in (rows or []) if isinstance(r, (list, tuple)) and len(r) >= 5),
                key=lambda k: int(k[0]),
            )
            # Deduplicate by open_time
            dedup: list[list[Any]] = []
            seen: set[int] = set()
            for row in normed:
                ot = int(row[0])
                if ot not in seen:
                    seen.add(ot)
                    dedup.append(row)
            self._klines[tf] = dedup
            self._close_times[tf] = [int(k[6]) for k in dedup]
            self._open_index[tf] = {int(k[0]): idx for idx, k in enumerate(dedup)}

    @property
    def tick_size(self) -> float | None:
        return self.rules[0]

    @property
    def step_size(self) -> float | None:
        return self.rules[1]

    @property
    def min_qty(self) -> float:
        return float(self.rules[2] or 0.0)

    @property
    def min_notional(self) -> float:
        return float(self.rules[3] or 5.0)

    def raw_klines(self, tf: str) -> list[list[Any]]:
        return self._klines.get(tf, [])

    def slice_closed_klines(self, tf: str, now_ms: int, max_bars: int | None = None) -> list[list[Any]]:
        """Return ONLY klines with close_time <= now_ms (zero lookahead)."""
        rows = self._klines.get(tf)
        if not rows:
            return []
        ct = self._close_times[tf]
        idx = bisect.bisect_right(ct, int(now_ms))
        if idx <= 0:
            return []
        start = max(0, idx - max_bars) if (max_bars is not None and max_bars > 0) else 0
        return rows[start:idx]

    def get_patched_daily(self, now_ms: int, max_days: int = 75) -> list[list[Any]]:
        """Mirror live get_macro_structure_cached: closed 1d bars patched ONLY with closed 1h bars <= now_ms."""
        d_closed = self.slice_closed_klines("1d", now_ms, max_bars=max_days)
        if not d_closed:
            return []
        h1_closed = self.slice_closed_klines("1h", now_ms, max_bars=48)
        if not h1_closed:
            return d_closed
        return patch_daily_with_intraday(d_closed, h1_closed)

    def bar_at_open(self, tf: str, open_ms: int) -> list[Any] | None:
        idx = self._open_index.get(tf, {}).get(int(open_ms))
        if idx is None:
            return None
        return self._klines[tf][idx]

    def latest_close_price(self, tf: str, now_ms: int) -> float | None:
        rows = self.slice_closed_klines(tf, now_ms, max_bars=1)
        if not rows:
            return None
        return float(rows[-1][4])


class HistoricalDataset:
    """Multi-symbol historical dataset container with disk cache support."""

    def __init__(
        self,
        series_map: dict[str, SymbolSeries],
        fetched_at_utc: str = "",
        data_dir: Path | None = None,
    ) -> None:
        self.series_map = {k.upper(): v for k, v in series_map.items()}
        self.fetched_at_utc = fetched_at_utc
        self.data_dir = data_dir or (PROJECT_ROOT / "data")

    @property
    def symbols(self) -> list[str]:
        return list(self.series_map.keys())

    def get(self, symbol: str) -> SymbolSeries | None:
        return self.series_map.get(symbol.upper())

    def timeline(self, tf: str) -> list[tuple[int, int]]:
        """Return sorted unique (open_ms, close_ms) timeline across symbols for execution tf."""
        pts: dict[int, int] = {}
        for ser in self.series_map.values():
            for k in ser.raw_klines(tf):
                ot = int(k[0])
                ct = int(k[6])
                if ot not in pts:
                    pts[ot] = ct
        return sorted(pts.items(), key=lambda x: x[0])


def _replay_subdir(data_dir: Path) -> Path:
    """Return canonical replay artifact directory (<data_dir>/replay) without double nesting."""
    return data_dir if data_dir.name.lower() == "replay" else (data_dir / "replay")


def _resolve_replay_read_path(data_dir: Path, filename: str) -> Path:
    """Prefer <data_dir>/replay/<filename>, falling back to legacy <data_dir>/<filename>."""
    primary = _replay_subdir(data_dir) / filename
    if primary.exists():
        return primary
    legacy = data_dir / filename
    if legacy.exists():
        return legacy
    return primary


def fetch_or_load_replay_dataset(
    symbols: tuple[str, ...] | list[str] = DEFAULT_REPLAY_SYMBOLS,
    *,
    data_dir: Path | str | None = None,
    cache_filename: str = "replay_hist_cache.json",
    force_refresh: bool = False,
    max_cache_age_hours: float = 24.0,
) -> HistoricalDataset:
    """Fetch public Binance Futures klines (1d/4h/1h/15m) or load from local disk cache."""
    d_dir = Path(data_dir) if data_dir is not None else (PROJECT_ROOT / "data")
    read_cache_path = _resolve_replay_read_path(d_dir, cache_filename)
    write_cache_path = _replay_subdir(d_dir) / cache_filename
    sym_list = [str(s).strip().upper() for s in symbols]

    # Load exchange rules from existing cache if available
    rules_map: dict[str, tuple[float | None, float | None, float, float]] = dict(DEFAULT_SYMBOL_RULES)
    rules_cache = SymbolRulesCache(d_dir)
    disk_rules = rules_cache._load_from_disk()
    if disk_rules:
        for s in sym_list:
            if s in disk_rules:
                rules_map[s] = disk_rules[s]

    if not force_refresh and read_cache_path.exists():
        try:
            age_h = (time.time() - read_cache_path.stat().st_mtime) / 3600.0
            if age_h <= max_cache_age_hours:
                raw = json.loads(read_cache_path.read_text(encoding="utf-8"))
                cached_syms = raw.get("symbols") if isinstance(raw, dict) else None
                if isinstance(cached_syms, dict) and all(s in cached_syms for s in sym_list):
                    cached_rules = raw.get("rules") or {}
                    series_map: dict[str, SymbolSeries] = {}
                    for s in sym_list:
                        r = cached_rules.get(s)
                        rule_tuple = (
                            (
                                float(r[0]) if r[0] is not None else None,
                                float(r[1]) if r[1] is not None else None,
                                float(r[2] or 0.0),
                                float(r[3] or 5.0),
                            )
                            if isinstance(r, list) and len(r) == 4
                            else rules_map.get(s, (None, None, 0.0, 5.0))
                        )
                        series_map[s] = SymbolSeries(s, cached_syms[s], rule_tuple)
                    return HistoricalDataset(
                        series_map=series_map,
                        fetched_at_utc=str(raw.get("fetched_at_utc") or ""),
                        data_dir=d_dir,
                    )
        except Exception:
            pass

    # Fetch read-only public klines from Binance Futures
    settings = Settings()
    client = BinanceClient(settings)
    fetched_payload: dict[str, dict[str, list[list[Any]]]] = {}
    try:
        for s in sym_list:
            tf_data: dict[str, list[list[Any]]] = {}
            for tf, lim in FETCH_LIMITS.items():
                kl = client.get_futures_klines(s, tf, limit=lim)
                tf_data[tf] = [_normalize_kline(k, tf) for k in kl]
                time.sleep(0.05)
            fetched_payload[s] = tf_data
            if s not in rules_map:
                rules_map[s] = rules_cache.get_rules(client, s, strict=False)
    finally:
        client.close()

    fetched_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    out_cache = {
        "version": 1,
        "fetched_at_utc": fetched_at,
        "limits": dict(FETCH_LIMITS),
        "rules": {s: list(rules_map.get(s, (None, None, 0.0, 5.0))) for s in sym_list},
        "symbols": fetched_payload,
    }
    _write_json_atomic(write_cache_path, out_cache)

    series_map = {
        s: SymbolSeries(s, fetched_payload[s], rules_map.get(s, (None, None, 0.0, 5.0)))
        for s in sym_list
    }
    return HistoricalDataset(series_map=series_map, fetched_at_utc=fetched_at, data_dir=d_dir)


# ---------------------------------------------------------------------------
# Replay Configuration & State Data Structures
# ---------------------------------------------------------------------------


@dataclass
class ReplayConfig:
    mode: str = "A_PURE_BASE"       # "A_PURE_BASE" | "B_EMA_WALL" | "C_ALL_WALL"
    timeframe: str = "1h"           # "1h" (45d) | "15m" (15.6d precision)
    pulse_interval_ms: int = 3600_000
    order_delay_ms: int = 0
    initial_equity: float = 100.0
    leverage: int = DEFAULT_LEVERAGE
    order_ttl_ms: int = ORDER_TTL_MS
    enable_oco: bool = True
    min_readiness_score: float = 5.5
    max_dist_e20_atr: float = 0.75
    atr_fee_wall_pct: float = ATR_FEE_WALL_PCT
    warmup_bars: int = 55
    capture_blind_candidates: bool = False


@dataclass
class PendingOrder:
    order_id: str
    symbol: str
    bucket: str
    direction: str                  # "LONG" | "SHORT"
    is_gold: bool
    limit_price: float
    stop_loss: float
    qty: float
    planned_risk_usdt: float
    origin_tp1: float
    origin_tp2: float
    atr_1h: float
    adx_4h: float | None
    macro_regime: str | None
    nearest_wall_price: float | None
    wall_buffer_px: float | None
    readiness_score: float
    created_at_ms: int
    active_from_ms: int
    expires_at_ms: int
    oco_group_id: str | None = None
    gtx_checked: bool = False


@dataclass
class SimPosition:
    pos_id: str
    symbol: str
    bucket: str
    direction: str                  # "LONG" | "SHORT"
    is_gold: bool
    entry_price: float
    initial_sl: float
    initial_qty: float
    remaining_qty: float
    entry_time_ms: int
    unit_r_usdt: float              # Initial 1R risk in USDT (incl. entry/exit cost)
    entry_fee_usdt: float
    policy: ExitPolicy
    trim_qty: float
    runner_qty: float
    time_stop_hours: int
    tick_size: float | None
    step_size: float | None
    leverage: int = DEFAULT_LEVERAGE
    realized_gross_pnl: float = 0.0
    total_fees_usdt: float = 0.0
    funding_fees_usdt: float = 0.0
    mfe_r: float = 0.0
    mae_r: float = 0.0
    exit_events: list[dict[str, Any]] = field(default_factory=list)
    last_funding_slot: int = -1

    @property
    def is_long(self) -> bool:
        return self.direction == "LONG"

    def unrealized_pnl(self, mark_price: float) -> float:
        diff = (mark_price - self.entry_price) if self.is_long else (self.entry_price - mark_price)
        return diff * self.remaining_qty

    def current_risk_usdt(self) -> float:
        return compute_position_risk_usdt(
            entry_price=self.entry_price,
            stop_price=self.policy.current_sl,
            quantity=self.remaining_qty,
            side="BUY" if self.is_long else "SELL",
            is_new_maker=False,
            maker_fee=MAKER_FEE_RATE,
            taker_fee=TAKER_FEE_RATE,
            slip_bps=SLIP_BPS_UNPROTECTED,
        )

    @property
    def is_be_locked(self) -> bool:
        return self.policy.stage in {"BE", "CHANDELIER"} and self.current_risk_usdt() <= 0.01

    def used_margin(self) -> float:
        return (self.remaining_qty * self.entry_price) / max(1, self.leverage)


@dataclass
class ClosedTrade:
    trade_id: str
    symbol: str
    bucket: str
    direction: str
    is_gold: bool
    entry_time_ms: int
    exit_time_ms: int
    entry_price: float
    initial_sl: float
    final_exit_price: float
    initial_qty: float
    unit_r_usdt: float
    gross_pnl_usdt: float
    fees_usdt: float
    funding_usdt: float
    net_pnl_usdt: float
    r_multiple: float
    exit_stage: str
    exit_reason: str
    trim_filled: bool
    mfe_r: float
    mae_r: float
    hold_hours: float


# ---------------------------------------------------------------------------
# Candidate Screening (100% Faithful to pulse.py + analytics.py + sizing.py)
# ---------------------------------------------------------------------------


def _compute_market_context(
    dataset: HistoricalDataset,
    now_ms: int,
) -> dict[str, Any]:
    """Compute breadth_up_pct, BTC 24h change, and BTC 4h regime strictly from close_time <= now_ms."""
    crypto_up = 0
    crypto_total = 0
    chg_24h_map: dict[str, float] = {}

    for sym, ser in dataset.series_map.items():
        kl1h = ser.slice_closed_klines("1h", now_ms, max_bars=26)
        if len(kl1h) >= 2:
            c_now = float(kl1h[-1][4])
            c_prev = float(kl1h[-25][4]) if len(kl1h) >= 25 else float(kl1h[0][4])
            chg = ((c_now - c_prev) / c_prev * 100.0) if c_prev > 0 else 0.0
            chg_24h_map[sym] = chg
            if not is_gold_symbol(sym):
                crypto_total += 1
                if chg > 0:
                    crypto_up += 1

    breadth_up_pct = round((crypto_up / crypto_total * 100.0), 1) if crypto_total > 0 else 50.0
    btc_ser = dataset.get("BTCUSDT")
    btc_kl4h = btc_ser.slice_closed_klines("4h", now_ms, max_bars=80) if btc_ser else []
    btc_regime_info = _detect_btc_regime(btc_kl4h, breadth_up_pct)
    btc_chg_24h = chg_24h_map.get("BTCUSDT", 0.0)

    now_bjt = datetime.fromtimestamp(now_ms / 1000.0, tz=timezone.utc).astimezone(BJT)
    session_ctx = _session_clock_context(now_bjt)

    return {
        "breadth_up_pct": breadth_up_pct,
        "btc_regime_info": btc_regime_info,
        "btc_chg_24h": btc_chg_24h,
        "chg_24h_map": chg_24h_map,
        "session_ctx": session_ctx,
    }


def _evaluate_candidate(
    *,
    ser: SymbolSeries,
    direction: str,
    now_ms: int,
    market_ctx: dict[str, Any],
    mode: str,
    data_dir: Path,
    bucket_info: tuple[str, dict[str, Any]] | None = None,
    max_dist_e20_atr: float = 0.75,
) -> dict[str, Any] | None:
    """Evaluate a single (symbol, direction) candidate at timestamp now_ms with zero lookahead."""
    sym = ser.symbol
    kl1h = ser.slice_closed_klines("1h", now_ms, max_bars=120)
    kl4h = ser.slice_closed_klines("4h", now_ms, max_bars=220)

    if len(kl1h) < 52 or len(kl4h) < 25:
        return None

    h1 = [float(k[2]) for k in kl1h]
    l1 = [float(k[3]) for k in kl1h]
    c1 = [float(k[4]) for k in kl1h]
    px = c1[-1]
    if px <= 0:
        return None

    e20 = compute_ema(c1, 20)
    e50 = compute_ema(c1, 50)
    atr1h = compute_atr(h1, l1, c1, 14)
    if e20 is None or e50 is None or atr1h is None or atr1h <= 0:
        return None

    # Fast short-circuit on deterministic hard pre-gates before expensive macro wall analysis
    atr1h_pct = (atr1h / px) * 100.0
    if atr1h_pct < ATR_FEE_WALL_PCT:
        return None
    aligned_1h = (e20 > e50 and px >= e50) if direction == "LONG" else (e20 < e50 and px <= e50)
    if not aligned_1h:
        return None
    dist_e20_atr = abs(px - e20) / atr1h
    if dist_e20_atr > max_dist_e20_atr:
        return None

    # 4h trend
    h4 = [float(k[2]) for k in kl4h]
    l4 = [float(k[3]) for k in kl4h]
    c4 = [float(k[4]) for k in kl4h]
    e20_4h = compute_ema(c4, 20)
    e50_4h = compute_ema(c4, 50)
    h4_trend = "MIXED"
    if e20_4h is not None and e50_4h is not None:
        if c4[-1] > e20_4h > e50_4h:
            h4_trend = "BULLISH"
        elif c4[-1] < e20_4h < e50_4h:
            h4_trend = "BEARISH"
    if direction == "LONG" and h4_trend == "BEARISH":
        return None
    if direction == "SHORT" and h4_trend == "BULLISH":
        return None

    bucket, bucket_meta = bucket_info if bucket_info is not None else get_symbol_bucket(sym, data_dir=data_dir)
    is_gold = is_gold_symbol(sym) or bucket == "GOLD_MACRO"

    chg_24h = market_ctx["chg_24h_map"].get(sym, 0.0)
    rs_vs_btc = 0.0 if is_gold else (chg_24h - market_ctx["btc_chg_24h"])
    session_ctx = market_ctx["session_ctx"]
    regime_info = market_ctx["btc_regime_info"]
    breadth_up_pct = float(market_ctx["breadth_up_pct"])

    if (
        direction == "LONG"
        and regime_info["regime"] == "CRYPTO_TREND_DOWN"
        and bucket in {"CRYPTO_MAJOR", "CRYPTO_ALT"}
        and rs_vs_btc < 5.0
    ):
        return None
    if (
        direction == "SHORT"
        and regime_info["regime"] == "CRYPTO_TREND_UP"
        and breadth_up_pct >= 75.0
        and bucket in {"CRYPTO_MAJOR", "CRYPTO_ALT"}
        and (h4_trend != "BEARISH" or rs_vs_btc > -12.0)
    ):
        return None

    # 24h range position & RSI
    hi24 = max(h1[-24:])
    lo24 = min(l1[-24:])
    range_pos_24h = ((px - lo24) / (hi24 - lo24) * 100.0) if hi24 > lo24 else 50.0
    rsi1h = compute_rsi(c1, 14)
    rsi1h = float(rsi1h) if rsi1h is not None else 50.0
    if direction == "LONG" and range_pos_24h > 92.0 and rsi1h > 75.0:
        return None
    if direction == "SHORT" and range_pos_24h < 8.0 and rsi1h < 25.0:
        return None

    kl1d = ser.get_patched_daily(now_ms, max_days=75)
    kl15 = ser.slice_closed_klines("15m", now_ms, max_bars=60)
    rsi15 = compute_rsi([float(k[4]) for k in kl15], 14) if len(kl15) >= 16 else None
    rsi15 = float(rsi15) if rsi15 is not None else 50.0
    adx_4h = compute_adx(h4, l4, c4, 14)

    # Passive GTX structural entry near 1h EMA20 (exact pulse.py formula)
    raw_entry = min(px * 0.999, e20) if direction == "LONG" else max(px * 1.001, e20)
    sug_entry = _round_tick(raw_entry, ser.tick_size)

    sl_mult = 1.55 if session_ctx.get("is_asia_fakeout_window") else 1.40
    sl_dist = sl_mult * atr1h
    if is_gold:
        sl_dist = max(sl_dist, sug_entry * (GOLD_MIN_SL_PCT / 100.0) * 1.02)
    raw_sl = (sug_entry - sl_dist) if direction == "LONG" else (sug_entry + sl_dist)
    sug_sl = _round_tick(raw_sl, ser.tick_size)
    if sug_sl <= 0 or (direction == "LONG" and sug_sl >= sug_entry) or (direction == "SHORT" and sug_sl <= sug_entry):
        return None
    eff_sl_dist = abs(sug_entry - sug_sl)
    sl_dist_pct = (eff_sl_dist / sug_entry) * 100.0

    # Real 1D/4H macro structure analysis (ALWAYS computed for metadata & B/C/D)
    macro_res: MacroStructureResult = analyze_macro_structure(
        direction=direction,
        entry_price=sug_entry,
        stop_price=sug_sl,
        mark_price=px,
        atr_1h=atr1h,
        kl1d=kl1d,
        kl4h=kl4h,
        kl1h=kl1h,
        adx_4h=adx_4h,
        data_quality="FULL" if len(kl4h) >= 200 else "NO_4H_200",
        now_ms=now_ms,
    )
    wall_align = align_targets_to_macro_wall(
        entry=sug_entry,
        sl=sug_sl,
        direction=direction,
        atr_1h=atr1h,
        macro_ctx=macro_res,
        horizon="MID",
        fee_rate=TAKER_FEE_RATE,
    )

    # Determine TP refs & Net RR per experiment config (A / B / C)
    sign = 1.0 if direction == "LONG" else -1.0
    if mode == "A_PURE_BASE":
        tp1_ref = _round_tick(sug_entry + sign * 2.0 * eff_sl_dist, ser.tick_size)
        tp2_ref = _round_tick(sug_entry + sign * 3.5 * eff_sl_dist, ser.tick_size)
        tp1_weight = 0.30
        rr_info = compute_live_net_rr(
            entry_price=sug_entry,
            stop_price=sug_sl,
            tp1_price=tp1_ref,
            tp2_price=tp2_ref,
            direction=direction,
            tp1_weight=tp1_weight,
            funding_rate=FUNDING_RATE_8H,
            expected_hold_hours=24.0,
        )
    else:
        tp1_ref = _round_tick(float(wall_align["tp1_ref"]), ser.tick_size) if wall_align.get("tp1_ref") else _round_tick(sug_entry + sign * 2.0 * eff_sl_dist, ser.tick_size)
        tp2_ref = _round_tick(float(wall_align["tp2_ref"]), ser.tick_size) if wall_align.get("tp2_ref") else tp1_ref
        tp1_weight = float(wall_align.get("tp1_weight") or 0.30)
        rr_info = compute_live_net_rr(
            entry_price=sug_entry,
            stop_price=sug_sl,
            tp1_price=tp1_ref,
            tp2_price=tp2_ref,
            direction=direction,
            tp1_weight=tp1_weight,
            funding_rate=FUNDING_RATE_8H,
            expected_hold_hours=24.0,
        )
        if wall_align.get("net_rr") is not None:
            rr_info["net_rr"] = round(min(float(rr_info["net_rr"]), float(wall_align["net_rr"])), 2)

    # ---- Hard Gates (exact pulse.py structure) ----
    gate_failures: list[str] = []

    # ATR Fee Wall
    if atr1h_pct < ATR_FEE_WALL_PCT:
        gate_failures.append(f"ATR费率墙拦截({atr1h_pct:.2f}%<{ATR_FEE_WALL_PCT:.2f}%)")

    # Gold SL floor
    if is_gold and sl_dist_pct < GOLD_MIN_SL_PCT:
        gate_failures.append(f"黄金SL过窄({sl_dist_pct:.2f}%<{GOLD_MIN_SL_PCT:.2f}%)")

    # Gate 1: 1h + 4h & BTC regime structure
    aligned_1h = (e20 > e50 and px >= e50) if direction == "LONG" else (e20 < e50 and px <= e50)
    if not aligned_1h:
        gate_failures.append("1h均线未顺向排列")
    if direction == "LONG" and h4_trend == "BEARISH":
        gate_failures.append("4h空头逆势")
    elif direction == "SHORT" and h4_trend == "BULLISH":
        gate_failures.append("4h多头逆势")
    if (
        direction == "LONG"
        and regime_info["regime"] == "CRYPTO_TREND_DOWN"
        and bucket in {"CRYPTO_MAJOR", "CRYPTO_ALT"}
        and rs_vs_btc < 5.0
    ):
        gate_failures.append("BTC 4h弱势拦截加密多单(hyp_002)")
    if (
        direction == "SHORT"
        and regime_info["regime"] == "CRYPTO_TREND_UP"
        and breadth_up_pct >= 75.0
        and bucket in {"CRYPTO_MAJOR", "CRYPTO_ALT"}
        and (h4_trend != "BEARISH" or rs_vs_btc > -12.0)
    ):
        gate_failures.append(f"BTC强牛普涨({breadth_up_pct:.0f}%)拦截加密逆势空(hyp_011)")

    # Gate 2: Not chasing 24h extreme
    if direction == "LONG" and range_pos_24h > 92.0 and rsi1h > 75.0:
        gate_failures.append("24h极高追多(>92%且RSI>75)")
    if direction == "SHORT" and range_pos_24h < 8.0 and rsi1h < 25.0:
        gate_failures.append("24h地板追空(<8%且RSI<25)")

    # Gate 5: Asymmetric Net RR & fee drag
    if rr_info["net_rr"] < MACRO_MIN_NET_RR:
        gate_failures.append(f"扣费净RR不足({rr_info['net_rr']}R<{MACRO_MIN_NET_RR}R)")
    if rr_info["fee_drag_pct"] > 15.0:
        gate_failures.append(f"手续费磨损超红线({rr_info['fee_drag_pct']}%>15%)")

    # Pre-compute B & C wall gate verdicts (useful for Config D metadata as well)
    b_wall_ok = bool(wall_align.get("allowed"))
    c_room = wall_align.get("room_to_wall_r")
    c_wall_ok = bool(
        wall_align.get("allowed")
        and macro_res.macro_regime != MACRO_REGIME_AT_WALL_CEILING
        and (c_room is None or float(c_room) >= MACRO_GATE_MIN_ROOM_R)
        and not (macro_res.macro_regime == MACRO_REGIME_BOX_RANGE and rr_info["net_rr"] < MACRO_MIN_NET_RR)
    )

    if mode == "B_EMA_WALL" and not b_wall_ok:
        gate_failures.append(f"EMA_WALL_GATE({wall_align.get('reject_reason') or 'EMA_BLOCK'})")
    elif mode == "C_ALL_WALL" and not c_wall_ok:
        gate_failures.append(
            f"ALL_WALL_GATE({wall_align.get('reject_reason') or macro_res.macro_regime}: "
            f"{macro_res.wall_type}, room={c_room})"
        )

    gates_passed = len(gate_failures) == 0

    # 3 Intuitive Dimensions (0 - 10.0) matching pulse.py
    dist_e20_atr = abs(px - e20) / atr1h
    prox_score = max(0.0, 4.0 - dist_e20_atr * 2.2)
    rr_score = (
        min(3.5, max(0.0, 1.5 + (rr_info["net_rr"] - 2.2) * 1.0))
        if rr_info["net_rr"] >= 2.2
        else max(0.0, rr_info["net_rr"] * 0.5)
    )
    # Historical klines do not include live OI/LSR -> RS component scaled cleanly into [0, 2.5]
    rs_edge = rs_vs_btc if direction == "LONG" else -rs_vs_btc
    flow_score = round(max(0.0, min(2.5, 0.9 + max(-0.5, min(1.6, rs_edge * 0.16)))), 2)
    readiness = (
        round(prox_score + rr_score + flow_score, 2)
        if gates_passed
        else round((prox_score + rr_score + flow_score) * 0.35, 2)
    )

    return {
        "symbol": sym,
        "bucket": bucket,
        "bucket_meta": bucket_meta,
        "is_gold": is_gold,
        "direction": direction,
        "last": px,
        "e20_1h": e20,
        "e50_1h": e50,
        "atr_1h": atr1h,
        "atr_1h_pct": round(atr1h_pct, 3),
        "adx_4h": round(float(adx_4h), 2) if adx_4h is not None else None,
        "h4_trend": h4_trend,
        "rsi_1h": round(rsi1h, 1),
        "rsi_15m": round(rsi15, 1),
        "range_pos_24h": round(range_pos_24h, 1),
        "chg_24h_pct": round(chg_24h, 2),
        "rs_vs_btc_pct": round(rs_vs_btc, 2),
        "dist_e20_atr": round(dist_e20_atr, 3),
        "sug_entry": sug_entry,
        "sug_sl": sug_sl,
        "sl_dist_pct": round(sl_dist_pct, 3),
        "tp1_ref": tp1_ref,
        "tp2_ref": tp2_ref,
        "net_rr": rr_info["net_rr"],
        "gross_rr": rr_info["gross_rr"],
        "fee_drag_pct": rr_info["fee_drag_pct"],
        "macro_res": macro_res,
        "wall_align": wall_align,
        "b_wall_ok": b_wall_ok,
        "c_wall_ok": c_wall_ok,
        "gates_passed": gates_passed,
        "gate_failures": gate_failures,
        "readiness_score": readiness,
    }


# ---------------------------------------------------------------------------
# High-Fidelity Architecture Replay Engine
# ---------------------------------------------------------------------------


class ReplayEngine:
    """100% architecture-faithful replay engine for Apex Desk OS v7."""

    def __init__(self, dataset: HistoricalDataset, config: ReplayConfig) -> None:
        self.dataset = dataset
        self.config = config
        self.data_dir = dataset.data_dir
        self._bucket_cache: dict[str, tuple[str, dict[str, Any]]] = {
            sym: get_symbol_bucket(sym, data_dir=self.data_dir) for sym in dataset.symbols
        }

        self.balance: float = float(config.initial_equity)
        self.peak_equity: float = float(config.initial_equity)
        self.max_drawdown_pct: float = 0.0

        self.daily_day_key: str = ""
        self.daily_baseline_equity: float = float(config.initial_equity)
        self.daily_fuse_tripped: bool = False
        self.daily_fuse_trips: int = 0

        self.positions: dict[str, SimPosition] = {}         # key = f"{sym}:{dir}"
        self.pending_orders: dict[str, PendingOrder] = {}   # key = order_id
        self.closed_trades: list[ClosedTrade] = []
        self.equity_curve: list[dict[str, Any]] = []

        # Counters & telemetry
        self._seq: int = 0
        self.oco_pairs_placed: int = 0
        self.oco_fills: int = 0
        self.gtx_rejects: int = 0
        self.z_cancels: int = 0
        self.expired_cancels: int = 0
        self.total_fees_usdt: float = 0.0
        self.total_funding_usdt: float = 0.0

        # Captured snapshots for Config D blind test export
        self.blind_snapshots: list[dict[str, Any]] = []

    def _next_id(self, prefix: str) -> str:
        self._seq += 1
        return f"{prefix}_{self._seq:05d}"

    def _mark_price(self, symbol: str, now_ms: int) -> float:
        ser = self.dataset.get(symbol)
        if ser is None:
            return 0.0
        px = ser.latest_close_price(self.config.timeframe, now_ms)
        if px is not None and px > 0:
            return px
        px1h = ser.latest_close_price("1h", now_ms)
        return px1h if (px1h is not None and px1h > 0) else 0.0

    def compute_equity(self, now_ms: int) -> tuple[float, float, float]:
        """Return (equity, risk_equity, available_balance)."""
        unreal = 0.0
        used_margin = 0.0
        for pos in self.positions.values():
            mp = self._mark_price(pos.symbol, now_ms)
            if mp > 0:
                unreal += pos.unrealized_pnl(mp)
            used_margin += pos.used_margin()
        equity = self.balance + unreal
        risk_equity = min(self.balance, equity)
        avail = max(0.0, equity - used_margin)
        return equity, risk_equity, avail

    def _slot_and_risk_state(self) -> dict[str, Any]:
        """Compute live un-BE slot counts, bucket occupancy, and risk usage (positions + OCO-aware pending)."""
        reg_unbe_slots = 0
        gold_unbe_slots = 0
        reg_risk_usdt = 0.0
        gold_risk_usdt = 0.0
        unbe_bucket_dir: dict[tuple[str, str], int] = {}
        active_symbols: set[str] = set()

        for pos in self.positions.values():
            active_symbols.add(pos.symbol)
            if pos.is_be_locked:
                continue
            r = pos.current_risk_usdt()
            unbe_bucket_dir[(pos.bucket, pos.direction)] = unbe_bucket_dir.get((pos.bucket, pos.direction), 0) + 1
            if pos.is_gold:
                gold_unbe_slots += 1
                gold_risk_usdt += r
            else:
                reg_unbe_slots += 1
                reg_risk_usdt += r

        # Pending orders: OCO siblings share 1 slot & max(risk)
        oco_groups: dict[str, list[PendingOrder]] = {}
        singles: list[PendingOrder] = []
        for po in self.pending_orders.values():
            active_symbols.add(po.symbol)
            if po.oco_group_id:
                oco_groups.setdefault(po.oco_group_id, []).append(po)
            else:
                singles.append(po)

        for po in singles:
            unbe_bucket_dir[(po.bucket, po.direction)] = unbe_bucket_dir.get((po.bucket, po.direction), 0) + 1
            if po.is_gold:
                gold_unbe_slots += 1
                gold_risk_usdt += po.planned_risk_usdt
            else:
                reg_unbe_slots += 1
                reg_risk_usdt += po.planned_risk_usdt

        for grp in oco_groups.values():
            max_r = max(p.planned_risk_usdt for p in grp)
            is_g = any(p.is_gold for p in grp)
            if is_g:
                gold_unbe_slots += 1
                gold_risk_usdt += max_r
            else:
                reg_unbe_slots += 1
                reg_risk_usdt += max_r
            # Mark all bucket/dir represented in OCO group as occupied
            seen_bd: set[tuple[str, str]] = set()
            for p in grp:
                bd = (p.bucket, p.direction)
                if bd not in seen_bd:
                    seen_bd.add(bd)
                    unbe_bucket_dir[bd] = unbe_bucket_dir.get(bd, 0) + 1

        return {
            "reg_unbe_slots": reg_unbe_slots,
            "gold_unbe_slots": gold_unbe_slots,
            "reg_risk_usdt": reg_risk_usdt,
            "gold_risk_usdt": gold_risk_usdt,
            "total_risk_usdt": reg_risk_usdt + gold_risk_usdt,
            "unbe_bucket_dir": unbe_bucket_dir,
            "active_symbols": active_symbols,
        }

    def _update_daily_fuse(self, now_ms: int, equity: float, tier_limits: dict[str, Any]) -> None:
        day_key = datetime.fromtimestamp(now_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")
        if day_key != self.daily_day_key:
            self.daily_day_key = day_key
            self.daily_baseline_equity = max(1.0, equity)
            self.daily_fuse_tripped = False
            return

        fuse_pct = float(tier_limits.get("daily_fuse_pct") or 15.0)
        dd_today = ((self.daily_baseline_equity - equity) / self.daily_baseline_equity) * 100.0
        if (not self.daily_fuse_tripped) and dd_today >= fuse_pct:
            self.daily_fuse_tripped = True
            self.daily_fuse_trips += 1
            # Cancel all pending entry orders on fuse trip
            self.pending_orders.clear()

    def _size_order(
        self,
        *,
        ser: SymbolSeries,
        entry_price: float,
        stop_loss: float,
        direction: str,
        is_gold: bool,
        risk_equity: float,
        avail_balance: float,
        tier_limits: dict[str, Any],
        slot_state: dict[str, Any],
    ) -> tuple[float, float] | None:
        """Compute exchange-compliant qty & planned risk USDT using real sizing.compute_position_risk_usdt."""
        if risk_equity <= 5.0 or avail_balance <= 2.0:
            return None

        max_reg_slots = int(tier_limits.get("max_positions") or 2)
        single_cap = float(tier_limits.get("max_risk_usdt") or (risk_equity * 0.08))
        port_pct = float(tier_limits.get("portfolio_risk_pct") or 13.0)
        total_pct = float(tier_limits.get("total_with_core_pct") or tier_limits["risk_pct"])

        max_reg_risk = risk_equity * (port_pct / 100.0)
        max_total_risk = risk_equity * (total_pct / 100.0)
        rem_total_risk = max(0.0, max_total_risk - slot_state["total_risk_usdt"])

        if is_gold:
            gold_cap = tier_limits.get("gold_risk_pct")
            rem_gold = risk_equity * gold_cap / 100 - slot_state["gold_risk_usdt"] if gold_cap else rem_total_risk
            target_risk = min(single_cap, risk_equity * 0.03, rem_total_risk, rem_gold)
        else:
            rem_reg_risk = max(0.0, max_reg_risk - slot_state["reg_risk_usdt"])
            per_slot_share = risk_equity * (port_pct / 100.0 / max(1, max_reg_slots)) * 1.05
            target_risk = min(single_cap, per_slot_share, rem_reg_risk, rem_total_risk)

        if target_risk < 0.50:
            return None

        unit_risk = compute_position_risk_usdt(
            entry_price=entry_price,
            stop_price=stop_loss,
            quantity=1.0,
            side="BUY" if direction == "LONG" else "SELL",
            is_new_maker=True,
            maker_fee=MAKER_FEE_RATE,
            taker_fee=TAKER_FEE_RATE,
            slip_bps=SLIP_BPS_UNPROTECTED,
        )
        if unit_risk <= 0:
            return None

        raw_qty = target_risk / unit_risk
        max_notional_mult = 8.0 if is_gold else 10.0
        max_notional = min(risk_equity * max_notional_mult, avail_balance * 0.90 * self.config.leverage)
        if max_notional < ser.min_notional:
            return None
        raw_qty = min(raw_qty, max_notional / entry_price)

        qty = floor_step(raw_qty, ser.step_size or 0.0)
        if qty <= 0 or qty < ser.min_qty or (qty * entry_price) < ser.min_notional:
            # Try minimum valid notional if its risk fits strictly inside caps
            min_needed_qty = max(ser.min_qty, ser.min_notional / entry_price)
            # Round up one step
            step = ser.step_size or 0.0001
            steps_up = math.ceil(min_needed_qty / step - 1e-12)
            cand_qty = round(steps_up * step, 8)
            cand_risk = compute_position_risk_usdt(
                entry_price=entry_price,
                stop_price=stop_loss,
                quantity=cand_qty,
                side="BUY" if direction == "LONG" else "SELL",
                is_new_maker=True,
                maker_fee=MAKER_FEE_RATE,
                taker_fee=TAKER_FEE_RATE,
                slip_bps=SLIP_BPS_UNPROTECTED,
            )
            if (
                cand_qty * entry_price <= max_notional
                and cand_risk <= single_cap
                and cand_risk <= rem_total_risk
                and (is_gold or cand_risk <= max(0.0, max_reg_risk - slot_state["reg_risk_usdt"]))
            ):
                qty = cand_qty
            else:
                return None

        planned_risk = compute_position_risk_usdt(
            entry_price=entry_price,
            stop_price=stop_loss,
            quantity=qty,
            side="BUY" if direction == "LONG" else "SELL",
            is_new_maker=True,
            maker_fee=MAKER_FEE_RATE,
            taker_fee=TAKER_FEE_RATE,
            slip_bps=SLIP_BPS_UNPROTECTED,
        )
        return qty, planned_risk

    def _open_position_from_order(self, po: PendingOrder, fill_time_ms: int) -> SimPosition:
        ser = self.dataset.get(po.symbol)
        assert ser is not None
        _, risk_equity, _ = self.compute_equity(fill_time_ms)

        use_macro = self.config.mode != "A_PURE_BASE"
        pol_params = build_m2_champ_policy_params(
            symbol=po.symbol,
            side="BUY" if po.direction == "LONG" else "SELL",
            entry_price=po.limit_price,
            initial_sl=po.stop_loss,
            atr_1h=po.atr_1h,
            horizon="MID",
            adx_4h=po.adx_4h,
            bucket=po.bucket,
            fee_buffer_bps=18.0,
            tick_size=ser.tick_size,
            data_dir=self.data_dir,
            macro_regime=po.macro_regime if use_macro else None,
            nearest_wall_price=po.nearest_wall_price if use_macro else None,
            wall_buffer_px=po.wall_buffer_px if use_macro else None,
        )

        policy = ExitPolicy(
            symbol=po.symbol,
            position_side=po.direction,
            entry_price=po.limit_price,
            initial_sl=po.stop_loss,
            horizon=pol_params["horizon"],
            regime=pol_params["regime"],
            unit_r_px=pol_params["unit_r_px"],
            half_risk_trigger=pol_params["half_risk_trigger"],
            half_risk_sl=pol_params["half_risk_sl"],
            be_trigger=pol_params["be_trigger"],
            be_sl=pol_params["be_sl"],
            trim_price=pol_params["trim_price"],
            trim_ratio=pol_params["trim_ratio"],
            chandelier_k_atr=pol_params["chandelier_k_atr"],
            min_trail_cb_pct=pol_params["min_trail_cb_pct"],
            min_step_atr=pol_params["min_step_atr"],
            min_step_pct=pol_params["min_step_pct"],
            cooldown_s=pol_params["cooldown_s"],
            atr_1h=po.atr_1h,
            position_qty=po.qty,
            tick_size=ser.tick_size,
        )

        folded = fold_exit_legs(
            total_qty=po.qty,
            entry_price=po.limit_price,
            sl_price=po.stop_loss,
            trim_price=float(policy.trim_price or po.origin_tp1),
            trim_ratio=float(policy.trim_ratio),
            min_notional=ser.min_notional,
            step_size=ser.step_size or 0.0,
            equity_usdt=max(20.0, risk_equity),
        )
        trim_qty = float(folded["trim_qty"]) if not folded["folded"] else 0.0
        runner_qty = float(folded["runner_qty"])

        entry_fee = po.qty * po.limit_price * MAKER_FEE_RATE
        self.balance -= entry_fee
        self.total_fees_usdt += entry_fee

        pos = SimPosition(
            pos_id=self._next_id("POS"),
            symbol=po.symbol,
            bucket=po.bucket,
            direction=po.direction,
            is_gold=po.is_gold,
            entry_price=po.limit_price,
            initial_sl=po.stop_loss,
            initial_qty=po.qty,
            remaining_qty=po.qty,
            entry_time_ms=fill_time_ms,
            unit_r_usdt=max(0.01, po.planned_risk_usdt),
            entry_fee_usdt=entry_fee,
            policy=policy,
            trim_qty=trim_qty,
            runner_qty=runner_qty,
            time_stop_hours=int(pol_params.get("time_stop_hours") or 96),
            tick_size=ser.tick_size,
            step_size=ser.step_size,
            leverage=self.config.leverage,
            total_fees_usdt=entry_fee,
            last_funding_slot=fill_time_ms // (8 * 3600_000),
        )
        self.positions[f"{po.symbol}:{po.direction}"] = pos
        return pos

    def _close_position(
        self,
        pos_key: str,
        pos: SimPosition,
        exit_price: float,
        exit_time_ms: int,
        reason: str,
        *,
        is_taker: bool = True,
        slip_bps: float = 0.0,
    ) -> ClosedTrade:
        slip_mult = (1.0 - slip_bps / 10_000.0) if pos.is_long else (1.0 + slip_bps / 10_000.0)
        eff_exit_px = exit_price * slip_mult
        diff = (eff_exit_px - pos.entry_price) if pos.is_long else (pos.entry_price - eff_exit_px)
        rem_gross = diff * pos.remaining_qty
        fee_rate = TAKER_FEE_RATE if is_taker else MAKER_FEE_RATE
        exit_fee = pos.remaining_qty * eff_exit_px * fee_rate

        self.balance += rem_gross - exit_fee
        self.total_fees_usdt += exit_fee

        total_gross = pos.realized_gross_pnl + rem_gross
        total_fees = pos.total_fees_usdt + exit_fee
        net_pnl = total_gross - total_fees - pos.funding_fees_usdt
        r_mult = net_pnl / pos.unit_r_usdt if pos.unit_r_usdt > 0 else 0.0
        hold_h = max(0.0, (exit_time_ms - pos.entry_time_ms) / 3600_000.0)

        trade = ClosedTrade(
            trade_id=pos.pos_id,
            symbol=pos.symbol,
            bucket=pos.bucket,
            direction=pos.direction,
            is_gold=pos.is_gold,
            entry_time_ms=pos.entry_time_ms,
            exit_time_ms=exit_time_ms,
            entry_price=pos.entry_price,
            initial_sl=pos.initial_sl,
            final_exit_price=round(eff_exit_px, 6),
            initial_qty=pos.initial_qty,
            unit_r_usdt=round(pos.unit_r_usdt, 4),
            gross_pnl_usdt=round(total_gross, 4),
            fees_usdt=round(total_fees, 4),
            funding_usdt=round(pos.funding_fees_usdt, 4),
            net_pnl_usdt=round(net_pnl, 4),
            r_multiple=round(r_mult, 3),
            exit_stage=pos.policy.stage,
            exit_reason=reason,
            trim_filled=pos.policy.trim_filled,
            mfe_r=round(pos.mfe_r, 3),
            mae_r=round(pos.mae_r, 3),
            hold_hours=round(hold_h, 2),
        )
        pos.policy.stage = "CLOSED"
        self.closed_trades.append(trade)
        self.positions.pop(pos_key, None)
        return trade

    def _step_open_positions(self, open_ms: int, close_ms: int) -> None:
        """Advance all open positions across bar [open_ms, close_ms] using conservative ordering."""
        tf = self.config.timeframe
        for pos_key in list(self.positions.keys()):
            pos = self.positions.get(pos_key)
            if pos is None:
                continue
            ser = self.dataset.get(pos.symbol)
            if ser is None:
                continue
            bar = ser.bar_at_open(tf, open_ms)
            if bar is None:
                continue

            b_open, b_high, b_low, b_close = float(bar[1]), float(bar[2]), float(bar[3]), float(bar[4])
            pol = pos.policy
            unit_r_px = max(1e-12, pol.unit_r_px)

            # Update MFE / MAE in R
            if pos.is_long:
                pos.mfe_r = max(pos.mfe_r, (b_high - pos.entry_price) / unit_r_px)
                pos.mae_r = min(pos.mae_r, (b_low - pos.entry_price) / unit_r_px)
            else:
                pos.mfe_r = max(pos.mfe_r, (pos.entry_price - b_low) / unit_r_px)
                pos.mae_r = min(pos.mae_r, (pos.entry_price - b_high) / unit_r_px)

            # 0) 8h Funding Carry Settlement
            fund_slot = close_ms // (8 * 3600_000)
            if fund_slot > pos.last_funding_slot:
                n_slots = fund_slot - pos.last_funding_slot
                fund_cost = pos.remaining_qty * b_close * FUNDING_RATE_8H * n_slots
                self.balance -= fund_cost
                self.total_funding_usdt += fund_cost
                pos.funding_fees_usdt += fund_cost
                pos.last_funding_slot = fund_slot

            # 1) Conservative SL Check FIRST (before any intra-bar promotion or TP)
            sl_hit = (b_low <= pol.current_sl) if pos.is_long else (b_high >= pol.current_sl)
            if sl_hit:
                # Gap-aware fill price: if bar opened beyond SL, fill at open; else at current_sl
                if pos.is_long:
                    raw_fill = min(b_open, pol.current_sl)
                else:
                    raw_fill = max(b_open, pol.current_sl)
                slip = SLIP_BPS_UNPROTECTED if pol.stage in {"INIT", "HALF_RISK"} else SLIP_BPS_PROTECTED
                self._close_position(
                    pos_key,
                    pos,
                    raw_fill,
                    close_ms,
                    f"SL_{pol.stage}",
                    is_taker=True,
                    slip_bps=slip,
                )
                continue

            # 2) TP1 Partial Trim Check (Maker limit order at trim_price)
            if (not pol.trim_filled) and pos.trim_qty > 0 and pol.trim_price is not None:
                tp_hit = (b_high >= pol.trim_price) if pos.is_long else (b_low <= pol.trim_price)
                if tp_hit:
                    trim_q = min(pos.trim_qty, pos.remaining_qty)
                    diff = (pol.trim_price - pos.entry_price) if pos.is_long else (pos.entry_price - pol.trim_price)
                    trim_gross = diff * trim_q
                    trim_fee = trim_q * pol.trim_price * MAKER_FEE_RATE
                    self.balance += trim_gross - trim_fee
                    self.total_fees_usdt += trim_fee
                    pos.realized_gross_pnl += trim_gross
                    pos.total_fees_usdt += trim_fee
                    pos.remaining_qty = max(0.0, pos.remaining_qty - trim_q)
                    pol.trim_filled = True
                    pol.position_qty = pos.remaining_qty
                    pol.realized_pnl_so_far += (trim_gross - trim_fee)
                    if pos.remaining_qty <= 1e-12:
                        self._close_position(pos_key, pos, pol.trim_price, close_ms, "TP1_FULL", is_taker=False)
                        continue

            # 3) M2_Champ 4-Stage Monotonic State Machine Promotion (takes effect NEXT bar)
            # Refresh 1h ATR strictly from closed 1h bars <= close_ms
            kl1h_now = ser.slice_closed_klines("1h", close_ms, max_bars=20)
            if len(kl1h_now) >= 15:
                fresh_atr = compute_atr(
                    [float(k[2]) for k in kl1h_now],
                    [float(k[3]) for k in kl1h_now],
                    [float(k[4]) for k in kl1h_now],
                    14,
                )
                if fresh_atr is not None and fresh_atr > 0:
                    pol.atr_1h = float(fresh_atr)

            # Use bar close as sustained anti-wick extreme (mirrors confirm_ticks in LiveExitEngine)
            if pos.is_long:
                pol.peak_price = max(pol.peak_price, b_close)
            else:
                pol.trough_price = min(pol.trough_price, b_close) if pol.trough_price > 0 else b_close

            def _hit_close(trig: float | None) -> bool:
                if trig is None or float(trig) <= 0:
                    return False
                return (b_close >= float(trig)) if pos.is_long else (b_close <= float(trig))

            min_step = max(pol.min_step_atr * pol.atr_1h, pol.min_step_pct * b_close)
            target_stage: str | None = None
            cand_sl: float | None = None

            if pol.stage == "INIT":
                if _hit_close(pol.be_trigger) and pol.be_sl is not None:
                    if LiveExitEngine._is_strictly_better_sl(pos.is_long, float(pol.be_sl), pol.current_sl):
                        target_stage = "BE"
                        cand_sl = float(pol.be_sl)
                elif _hit_close(pol.half_risk_trigger) and pol.half_risk_sl is not None:
                    if LiveExitEngine._is_strictly_better_sl(pos.is_long, float(pol.half_risk_sl), pol.current_sl):
                        target_stage = "HALF_RISK"
                        cand_sl = float(pol.half_risk_sl)
            elif pol.stage == "HALF_RISK":
                if _hit_close(pol.be_trigger) and pol.be_sl is not None:
                    if LiveExitEngine._is_strictly_better_sl(pos.is_long, float(pol.be_sl), pol.current_sl):
                        target_stage = "BE"
                        cand_sl = float(pol.be_sl)
            elif pol.stage == "BE":
                ref_ext = pol.peak_price if pos.is_long else pol.trough_price
                chand_sl = LiveExitEngine._compute_chandelier_sl(pol, ref_ext)
                trim_gate = pol.trim_filled or pos.trim_qty <= 0 or _hit_close(pol.trim_price)
                if (
                    trim_gate
                    and chand_sl > 0
                    and LiveExitEngine._is_strictly_better_sl(pos.is_long, chand_sl, pol.current_sl)
                    and abs(chand_sl - pol.current_sl) >= min_step - 1e-12
                ):
                    target_stage = "CHANDELIER"
                    cand_sl = chand_sl
            elif pol.stage == "CHANDELIER":
                ref_ext = pol.peak_price if pos.is_long else pol.trough_price
                chand_sl = LiveExitEngine._compute_chandelier_sl(pol, ref_ext)
                ts_s = close_ms / 1000.0
                cooldown_ok = (pol.last_move_ts <= 0.0) or ((ts_s - pol.last_move_ts) >= pol.cooldown_s - 1e-9)
                if (
                    cooldown_ok
                    and chand_sl > 0
                    and LiveExitEngine._is_strictly_better_sl(pos.is_long, chand_sl, pol.current_sl)
                    and abs(chand_sl - pol.current_sl) >= min_step - 1e-12
                ):
                    target_stage = "CHANDELIER"
                    cand_sl = chand_sl

            if target_stage is not None and cand_sl is not None and STAGE_ORDER[target_stage] >= STAGE_ORDER[pol.stage]:
                # Simulate -2021 protection: never move SL across current close price
                valid_side = (cand_sl < b_close) if pos.is_long else (cand_sl > b_close)
                if valid_side:
                    pol.stage = target_stage
                    pol.current_sl = _round_tick(cand_sl, pos.tick_size)
                    pol.last_move_ts = close_ms / 1000.0
                    pol.move_count += 1

            # 4) Stagnation Time-Stop (only if still INIT after time_stop_hours)
            hold_hours = (close_ms - pos.entry_time_ms) / 3600_000.0
            if pol.stage == "INIT" and hold_hours >= pos.time_stop_hours:
                self._close_position(
                    pos_key,
                    pos,
                    b_close,
                    close_ms,
                    "TIME_STOP_STAGNANT",
                    is_taker=True,
                    slip_bps=SLIP_BPS_PROTECTED,
                )

    def _step_pending_orders(self, open_ms: int, close_ms: int) -> None:
        """Process GTX activation & limit fills on bar [open_ms, close_ms], with OCO horse racing."""
        tf = self.config.timeframe
        # Sort deterministically by readiness score descending
        order_ids = sorted(
            self.pending_orders.keys(),
            key=lambda oid: self.pending_orders[oid].readiness_score,
            reverse=True,
        )
        filled_oco_groups: set[str] = set()

        # First pass: GTX post-only check for orders becoming active on this bar
        for oid in list(order_ids):
            po = self.pending_orders.get(oid)
            if po is None:
                continue
            if open_ms < po.active_from_ms:
                continue
            ser = self.dataset.get(po.symbol)
            if ser is None:
                self.pending_orders.pop(oid, None)
                continue
            bar = ser.bar_at_open(tf, open_ms)
            if bar is None:
                continue
            b_open = float(bar[1])
            if not po.gtx_checked:
                po.gtx_checked = True
                # Pure GTX: reject if limit would immediately cross book at open
                crosses = (po.limit_price >= b_open) if po.direction == "LONG" else (po.limit_price <= b_open)
                if crosses:
                    self.gtx_rejects += 1
                    self.pending_orders.pop(oid, None)
                    continue

        # Second pass: check limit fills (break OCO same-bar ties by closer distance from open)
        fill_candidates: list[tuple[float, str, PendingOrder]] = []
        for oid, po in list(self.pending_orders.items()):
            if open_ms < po.active_from_ms:
                continue
            ser = self.dataset.get(po.symbol)
            if ser is None:
                continue
            bar = ser.bar_at_open(tf, open_ms)
            if bar is None:
                continue
            b_open, b_high, b_low = float(bar[1]), float(bar[2]), float(bar[3])
            touched = (b_low <= po.limit_price) if po.direction == "LONG" else (b_high >= po.limit_price)
            if touched:
                dist_pct = abs(b_open - po.limit_price) / max(1e-12, b_open)
                fill_candidates.append((dist_pct, oid, po))

        fill_candidates.sort(key=lambda x: (x[0], -x[2].readiness_score))

        for _, oid, po in fill_candidates:
            if oid not in self.pending_orders:
                continue
            if po.oco_group_id and po.oco_group_id in filled_oco_groups:
                self.pending_orders.pop(oid, None)
                continue
            # Avoid duplicate position on same symbol+direction
            if f"{po.symbol}:{po.direction}" in self.positions:
                self.pending_orders.pop(oid, None)
                continue

            self.pending_orders.pop(oid, None)
            self._open_position_from_order(po, fill_time_ms=close_ms)
            if po.oco_group_id:
                filled_oco_groups.add(po.oco_group_id)
                self.oco_fills += 1
                # Cancel OCO siblings immediately
                for sib_id in list(self.pending_orders.keys()):
                    sib = self.pending_orders.get(sib_id)
                    if sib is not None and sib.oco_group_id == po.oco_group_id:
                        self.pending_orders.pop(sib_id, None)

    def _audit_pending_orders_on_pulse(self, now_ms: int, market_ctx: dict[str, Any]) -> None:
        """Enforce 4h auto-expiry + zero-base anti-inertia cancellation on all active pending orders."""
        for oid in list(self.pending_orders.keys()):
            po = self.pending_orders.get(oid)
            if po is None:
                continue
            if now_ms >= po.expires_at_ms:
                self.expired_cancels += 1
                self.pending_orders.pop(oid, None)
                continue

            ser = self.dataset.get(po.symbol)
            if ser is None:
                continue
            kl1h = ser.slice_closed_klines("1h", now_ms, max_bars=48)
            kl4h = ser.slice_closed_klines("4h", now_ms, max_bars=220)
            kl1d = ser.get_patched_daily(now_ms, max_days=75)
            mp = self._mark_price(po.symbol, now_ms)
            if mp <= 0 or len(kl1h) < 15:
                continue

            macro_ctx = None
            if self.config.mode != "A_PURE_BASE":
                macro_ctx = analyze_macro_structure(
                    direction=po.direction,
                    entry_price=po.limit_price,
                    stop_price=po.stop_loss,
                    mark_price=mp,
                    atr_1h=po.atr_1h,
                    kl1d=kl1d,
                    kl4h=kl4h,
                    kl1h=kl1h,
                    now_ms=now_ms,
                )

            z_res = evaluate_zero_base_reprice_gate(
                symbol=po.symbol,
                direction=po.direction,
                bucket=po.bucket,
                entry_price=po.limit_price,
                stop_price=po.stop_loss,
                mark_price=mp,
                atr_1h=po.atr_1h,
                kl1h=kl1h,
                macro_ctx=macro_ctx,
                us_equity_session=market_ctx["session_ctx"].get("us_equity_session"),
                origin_created_at_ms=po.created_at_ms,
                origin_entry_price=po.limit_price,
                origin_tp1=po.origin_tp1,
                reprice_count=0,
                funding_rate=FUNDING_RATE_8H,
                now_ms=now_ms,
            )
            codes = set(z_res.get("codes") or [])
            if self.config.mode == "A_PURE_BASE":
                # Pure base cancels only on Z1 target exhausted or Z4 lifetime exceeded
                hard_cancel = bool(codes & {"EXHAUSTED_TARGET_HIT", "ORDER_LIFETIME_EXCEEDED"})
            else:
                hard_cancel = bool(z_res.get("cancel_exhausted"))

            if hard_cancel:
                self.z_cancels += 1
                self.pending_orders.pop(oid, None)

    def _run_pulse(self, now_ms: int) -> None:
        """Execute a full autonomous pulse at timestamp now_ms (zero lookahead)."""
        equity, risk_equity, avail_balance = self.compute_equity(now_ms)
        tier_limits = compute_autonomous_tier_limits(risk_equity)
        self._update_daily_fuse(now_ms, equity, tier_limits)

        market_ctx = _compute_market_context(self.dataset, now_ms)

        # 1) Audit & prune existing pending orders (4h expiry + zero-base anti-inertia)
        self._audit_pending_orders_on_pulse(now_ms, market_ctx)

        if self.daily_fuse_tripped:
            return

        # 2) Screen all symbols x directions
        candidates: list[dict[str, Any]] = []
        for ser in self.dataset.series_map.values():
            b_info = self._bucket_cache.get(ser.symbol)
            for direction in ("LONG", "SHORT"):
                cand = _evaluate_candidate(
                    ser=ser,
                    direction=direction,
                    now_ms=now_ms,
                    market_ctx=market_ctx,
                    mode=self.config.mode,
                    data_dir=self.data_dir,
                    bucket_info=b_info,
                    max_dist_e20_atr=self.config.max_dist_e20_atr,
                )
                if cand is not None:
                    candidates.append(cand)

        eligible = [
            c
            for c in candidates
            if c["gates_passed"]
            and c["readiness_score"] >= self.config.min_readiness_score
            and c["dist_e20_atr"] <= self.config.max_dist_e20_atr
        ]
        eligible.sort(key=lambda x: (x["readiness_score"], x["net_rr"]), reverse=True)

        # Optional Config D blind snapshot capture (strictly pre-decision state, zero future data!)
        if self.config.capture_blind_candidates and eligible:
            slot_st_snap = self._slot_and_risk_state()
            for c in eligible[:2]:
                self._capture_blind_snapshot(now_ms, c, market_ctx, equity, risk_equity, tier_limits, slot_st_snap)

        if not eligible:
            return

        # 3) Allocate open slots (Regular slots + Independent Gold slot) with 2-choose-1 OCO racing
        max_reg_slots = int(tier_limits.get("max_positions") or 2)
        slot_state = self._slot_and_risk_state()

        # 3a) Independent Gold slot
        if slot_state["gold_unbe_slots"] < 1:
            gold_cands = [
                c
                for c in eligible
                if c["is_gold"]
                and c["symbol"] not in slot_state["active_symbols"]
                and slot_state["unbe_bucket_dir"].get((c["bucket"], c["direction"]), 0) < 1
            ]
            if gold_cands:
                self._submit_single_order(gold_cands[0], now_ms, risk_equity, avail_balance, tier_limits, slot_state)
                slot_state = self._slot_and_risk_state()

        # 3b) Regular slots (CRYPTO_MAJOR / CRYPTO_ALT)
        while slot_state["reg_unbe_slots"] < max_reg_slots:
            reg_cands = [
                c
                for c in eligible
                if (not c["is_gold"])
                and c["symbol"] not in slot_state["active_symbols"]
                and slot_state["unbe_bucket_dir"].get((c["bucket"], c["direction"]), 0) < 1
            ]
            if not reg_cands:
                break

            top = reg_cands[0]
            # Check if we can form a 2-choose-1 OCO horse race:
            # Either 2 candidates in the same (bucket, direction), OR last open regular slot with >=2 candidates
            same_bd_peers = [
                c for c in reg_cands[1:] if c["bucket"] == top["bucket"] and c["direction"] == top["direction"]
            ]
            oco_peer = same_bd_peers[0] if same_bd_peers else (
                reg_cands[1] if (slot_state["reg_unbe_slots"] == max_reg_slots - 1 and len(reg_cands) >= 2) else None
            )

            placed = False
            if self.config.enable_oco and oco_peer is not None:
                placed = self._submit_oco_pair(
                    top, oco_peer, now_ms, risk_equity, avail_balance, tier_limits, slot_state
                )
            if not placed:
                placed = self._submit_single_order(
                    top, now_ms, risk_equity, avail_balance, tier_limits, slot_state
                )
            if not placed:
                # Remove unsizeable top candidate and try next
                eligible = [c for c in eligible if not (c["symbol"] == top["symbol"] and c["direction"] == top["direction"])]
                if not eligible:
                    break
            slot_state = self._slot_and_risk_state()

    def _build_pending_order(
        self,
        cand: dict[str, Any],
        qty: float,
        planned_risk: float,
        now_ms: int,
        oco_group_id: str | None = None,
    ) -> PendingOrder:
        macro_res: MacroStructureResult = cand["macro_res"]
        # For Config B (EMA wall only), pass entry_wall_price; for Config C, pass nearest_wall_price
        if self.config.mode == "B_EMA_WALL":
            wall_px = macro_res.entry_wall_price
            m_reg = macro_res.macro_regime if wall_px is not None else None
        elif self.config.mode == "C_ALL_WALL":
            wall_px = macro_res.nearest_wall_price
            m_reg = macro_res.macro_regime
        else:
            wall_px = None
            m_reg = None

        return PendingOrder(
            order_id=self._next_id("ORD"),
            symbol=cand["symbol"],
            bucket=cand["bucket"],
            direction=cand["direction"],
            is_gold=bool(cand["is_gold"]),
            limit_price=float(cand["sug_entry"]),
            stop_loss=float(cand["sug_sl"]),
            qty=qty,
            planned_risk_usdt=planned_risk,
            origin_tp1=float(cand["tp1_ref"]),
            origin_tp2=float(cand["tp2_ref"]),
            atr_1h=float(cand["atr_1h"]),
            adx_4h=cand["adx_4h"],
            macro_regime=m_reg,
            nearest_wall_price=wall_px,
            wall_buffer_px=macro_res.wall_buffer_px,
            readiness_score=float(cand["readiness_score"]),
            created_at_ms=now_ms,
            active_from_ms=now_ms + self.config.order_delay_ms,
            expires_at_ms=now_ms + self.config.order_ttl_ms,
            oco_group_id=oco_group_id,
        )

    def _submit_single_order(
        self,
        cand: dict[str, Any],
        now_ms: int,
        risk_equity: float,
        avail_balance: float,
        tier_limits: dict[str, Any],
        slot_state: dict[str, Any],
    ) -> bool:
        ser = self.dataset.get(cand["symbol"])
        if ser is None:
            return False
        sized = self._size_order(
            ser=ser,
            entry_price=cand["sug_entry"],
            stop_loss=cand["sug_sl"],
            direction=cand["direction"],
            is_gold=cand["is_gold"],
            risk_equity=risk_equity,
            avail_balance=avail_balance,
            tier_limits=tier_limits,
            slot_state=slot_state,
        )
        if sized is None:
            return False
        qty, risk_u = sized
        po = self._build_pending_order(cand, qty, risk_u, now_ms, oco_group_id=None)
        self.pending_orders[po.order_id] = po
        return True

    def _submit_oco_pair(
        self,
        cand_a: dict[str, Any],
        cand_b: dict[str, Any],
        now_ms: int,
        risk_equity: float,
        avail_balance: float,
        tier_limits: dict[str, Any],
        slot_state: dict[str, Any],
    ) -> bool:
        ser_a = self.dataset.get(cand_a["symbol"])
        ser_b = self.dataset.get(cand_b["symbol"])
        if ser_a is None or ser_b is None:
            return False
        sized_a = self._size_order(
            ser=ser_a,
            entry_price=cand_a["sug_entry"],
            stop_loss=cand_a["sug_sl"],
            direction=cand_a["direction"],
            is_gold=cand_a["is_gold"],
            risk_equity=risk_equity,
            avail_balance=avail_balance,
            tier_limits=tier_limits,
            slot_state=slot_state,
        )
        sized_b = self._size_order(
            ser=ser_b,
            entry_price=cand_b["sug_entry"],
            stop_loss=cand_b["sug_sl"],
            direction=cand_b["direction"],
            is_gold=cand_b["is_gold"],
            risk_equity=risk_equity,
            avail_balance=avail_balance,
            tier_limits=tier_limits,
            slot_state=slot_state,
        )
        if sized_a is None or sized_b is None:
            return False
        grp_id = self._next_id("OCO")
        po_a = self._build_pending_order(cand_a, sized_a[0], sized_a[1], now_ms, oco_group_id=grp_id)
        po_b = self._build_pending_order(cand_b, sized_b[0], sized_b[1], now_ms, oco_group_id=grp_id)
        self.pending_orders[po_a.order_id] = po_a
        self.pending_orders[po_b.order_id] = po_b
        self.oco_pairs_placed += 1
        return True

    def _capture_blind_snapshot(
        self,
        now_ms: int,
        cand: dict[str, Any],
        market_ctx: dict[str, Any],
        equity: float,
        risk_equity: float,
        tier_limits: dict[str, Any],
        slot_state: dict[str, Any],
    ) -> None:
        """Capture strictly zero-lookahead decision snapshot for Config D blind testing."""
        ser = self.dataset.get(cand["symbol"])
        if ser is None:
            return
        kl15 = ser.slice_closed_klines("15m", now_ms, max_bars=60)
        kl1h = ser.slice_closed_klines("1h", now_ms, max_bars=80)
        kl4h = ser.slice_closed_klines("4h", now_ms, max_bars=220)
        kl1d = ser.get_patched_daily(now_ms, max_days=75)

        def _tf_dict(interval: str, kl: list[list[Any]]) -> dict[str, Any] | None:
            s = summarize_klines(interval, kl)
            return s.model_dump() if s is not None else None

        macro_res: MacroStructureResult = cand["macro_res"]
        wall_align = cand["wall_align"]
        open_pos_summary = [
            {
                "symbol": p.symbol,
                "bucket": p.bucket,
                "direction": p.direction,
                "stage": p.policy.stage,
                "is_be_locked": p.is_be_locked,
            }
            for p in self.positions.values()
        ]
        self.blind_snapshots.append(
            {
                "timestamp_ms": now_ms,
                "timestamp_utc": datetime.fromtimestamp(now_ms / 1000.0, tz=timezone.utc)
                .isoformat()
                .replace("+00:00", "Z"),
                "symbol": cand["symbol"],
                "bucket": cand["bucket"],
                "direction": cand["direction"],
                "proposed_plan": {
                    "mark_price": cand["last"],
                    "entry_price": cand["sug_entry"],
                    "stop_loss": cand["sug_sl"],
                    "sl_dist_pct": cand["sl_dist_pct"],
                    "tp1_ref": cand["tp1_ref"],
                    "tp2_ref": cand["tp2_ref"],
                    "net_rr": cand["net_rr"],
                    "gross_rr": cand["gross_rr"],
                    "fee_drag_pct": cand["fee_drag_pct"],
                    "readiness_score": cand["readiness_score"],
                    "dist_e20_atr": cand["dist_e20_atr"],
                },
                "multi_tf_context": {
                    "15m": _tf_dict("15m", kl15),
                    "1h": _tf_dict("1h", kl1h),
                    "4h": _tf_dict("4h", kl4h),
                    "1d": _tf_dict("1d", kl1d),
                    "range_pos_24h_pct": cand["range_pos_24h"],
                },
                "macro_structure": {
                    **macro_res.to_compact_dict(),
                    "soft_shelf_warning": wall_align.get("soft_shelf_warning"),
                    "config_b_ema_wall_allowed": cand["b_wall_ok"],
                    "config_c_all_wall_allowed": cand["c_wall_ok"],
                },
                "market_context": {
                    "btc_regime": market_ctx["btc_regime_info"]["regime"],
                    "btc_4h_trend": market_ctx["btc_regime_info"]["btc_4h_trend"],
                    "btc_4h_adx": market_ctx["btc_regime_info"].get("btc_4h_adx"),
                    "breadth_up_pct": market_ctx["breadth_up_pct"],
                    "rs_vs_btc_pct": cand["rs_vs_btc_pct"],
                    "chg_24h_pct": cand["chg_24h_pct"],
                    "session_label": market_ctx["session_ctx"].get("session_label"),
                },
                "portfolio_state": {
                    "equity_usdt": round(equity, 2),
                    "risk_equity_usdt": round(risk_equity, 2),
                    "open_reg_unbe_slots": slot_state["reg_unbe_slots"],
                    "max_reg_unbe_slots": int(tier_limits.get("max_positions") or 2),
                    "open_gold_unbe_slots": slot_state["gold_unbe_slots"],
                    "portfolio_risk_pct_used": round(
                        (slot_state["total_risk_usdt"] / max(1.0, risk_equity)) * 100.0, 2
                    ),
                    "open_positions": open_pos_summary,
                },
            }
        )

    def run(self) -> dict[str, Any]:
        """Execute the full chronological replay and return comprehensive metrics."""
        tf = self.config.timeframe
        tl = self.dataset.timeline(tf)
        if len(tl) <= self.config.warmup_bars + 2:
            raise ValueError(f"Insufficient {tf} timeline bars ({len(tl)}) for warmup={self.config.warmup_bars}")

        start_idx = self.config.warmup_bars
        last_pulse_ms = 0

        for idx in range(start_idx, len(tl)):
            open_ms, close_ms = tl[idx]

            # 1) Advance open positions across bar [open_ms, close_ms]
            self._step_open_positions(open_ms, close_ms)

            # 2) Check GTX pending order activation & fills on bar [open_ms, close_ms]
            self._step_pending_orders(open_ms, close_ms)

            # 3) Record mark-to-market equity & drawdown
            eq, _, _ = self.compute_equity(close_ms)
            if eq > self.peak_equity:
                self.peak_equity = eq
            dd = ((self.peak_equity - eq) / self.peak_equity * 100.0) if self.peak_equity > 0 else 0.0
            if dd > self.max_drawdown_pct:
                self.max_drawdown_pct = dd

            if idx == start_idx or idx == len(tl) - 1 or (close_ms - last_pulse_ms) >= self.config.pulse_interval_ms:
                self.equity_curve.append({"ts_ms": close_ms, "equity": round(eq, 4), "balance": round(self.balance, 4)})

            # 4) Run autonomous pulse strictly on pulse cadence (using ONLY bars with close_time <= close_ms)
            if (close_ms - last_pulse_ms) >= self.config.pulse_interval_ms:
                self._run_pulse(close_ms)
                last_pulse_ms = close_ms

        # Final mark-to-market snapshot (do not force-close open runners, report both realized & MTM)
        final_close_ms = tl[-1][1]
        final_equity, _, _ = self.compute_equity(final_close_ms)
        span_days = max(0.01, (tl[-1][1] - tl[start_idx][0]) / 86_400_000.0)

        return self.summarize(final_equity=final_equity, span_days=span_days, start_ms=tl[start_idx][0], end_ms=final_close_ms)

    def summarize(
        self,
        *,
        final_equity: float,
        span_days: float,
        start_ms: int,
        end_ms: int,
    ) -> dict[str, Any]:
        init_eq = float(self.config.initial_equity)
        total_ret_pct = ((final_equity - init_eq) / init_eq) * 100.0
        trades = self.closed_trades
        n_trades = len(trades)
        wins = [t for t in trades if t.net_pnl_usdt > 0]
        losses = [t for t in trades if t.net_pnl_usdt <= 0]

        win_rate = (len(wins) / n_trades * 100.0) if n_trades > 0 else 0.0
        total_r = sum(t.r_multiple for t in trades)
        avg_win_r = (sum(t.r_multiple for t in wins) / len(wins)) if wins else 0.0
        avg_loss_r = (sum(abs(t.r_multiple) for t in losses) / len(losses)) if losses else 0.0
        payoff = (avg_win_r / avg_loss_r) if avg_loss_r > 0 else (avg_win_r if avg_win_r > 0 else 0.0)

        gross_win_u = sum(t.net_pnl_usdt for t in wins)
        gross_loss_u = sum(abs(t.net_pnl_usdt) for t in losses)
        pf = (gross_win_u / gross_loss_u) if gross_loss_u > 0 else (99.9 if gross_win_u > 0 else 0.0)

        # Daily returns for Sharpe / Calmar
        daily_eq: dict[str, float] = {}
        for pt in self.equity_curve:
            day = datetime.fromtimestamp(pt["ts_ms"] / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d")
            daily_eq[day] = float(pt["equity"])
        day_vals = [daily_eq[d] for d in sorted(daily_eq.keys())]
        daily_rets: list[float] = []
        for i in range(1, len(day_vals)):
            if day_vals[i - 1] > 0:
                daily_rets.append((day_vals[i] - day_vals[i - 1]) / day_vals[i - 1])
        if len(daily_rets) >= 2:
            mean_r = sum(daily_rets) / len(daily_rets)
            var_r = sum((r - mean_r) ** 2 for r in daily_rets) / (len(daily_rets) - 1)
            std_r = math.sqrt(var_r)
            sharpe = (mean_r / std_r) * math.sqrt(365.0) if std_r > 1e-12 else 0.0
        else:
            sharpe = 0.0

        ann_ret_pct = ((final_equity / init_eq) ** (365.0 / max(1.0, span_days)) - 1.0) * 100.0 if final_equity > 0 else -100.0
        calmar = (ann_ret_pct / self.max_drawdown_pct) if self.max_drawdown_pct > 0.1 else 0.0

        total_abs_gross = sum(abs(t.gross_pnl_usdt) for t in trades)
        fee_to_gross_pct = (self.total_fees_usdt / total_abs_gross * 100.0) if total_abs_gross > 0 else 0.0
        fee_to_init_pct = (self.total_fees_usdt / init_eq * 100.0) if init_eq > 0 else 0.0
        monthly_trades = n_trades * (30.0 / max(1.0, span_days))

        bucket_stats: dict[str, dict[str, Any]] = {}
        for t in trades:
            b = bucket_stats.setdefault(t.bucket, {"trades": 0, "wins": 0, "net_pnl_usdt": 0.0, "total_r": 0.0})
            b["trades"] += 1
            if t.net_pnl_usdt > 0:
                b["wins"] += 1
            b["net_pnl_usdt"] = round(b["net_pnl_usdt"] + t.net_pnl_usdt, 4)
            b["total_r"] = round(b["total_r"] + t.r_multiple, 3)

        return {
            "mode": self.config.mode,
            "timeframe": self.config.timeframe,
            "span_days": round(span_days, 2),
            "start_utc": datetime.fromtimestamp(start_ms / 1000.0, tz=timezone.utc).isoformat().replace("+00:00", "Z"),
            "end_utc": datetime.fromtimestamp(end_ms / 1000.0, tz=timezone.utc).isoformat().replace("+00:00", "Z"),
            "initial_equity": round(init_eq, 2),
            "final_equity": round(final_equity, 2),
            "realized_balance": round(self.balance, 2),
            "open_positions_at_end": len(self.positions),
            "total_return_pct": round(total_ret_pct, 2),
            "total_r": round(total_r, 2),
            "trades": n_trades,
            "wins": len(wins),
            "losses": len(losses),
            "win_rate_pct": round(win_rate, 1),
            "avg_win_r": round(avg_win_r, 2),
            "avg_loss_r": round(avg_loss_r, 2),
            "payoff_ratio": round(payoff, 2),
            "profit_factor": round(pf, 2),
            "max_drawdown_pct": round(self.max_drawdown_pct, 2),
            "sharpe": round(sharpe, 2),
            "calmar": round(calmar, 2),
            "total_fees_usdt": round(self.total_fees_usdt, 3),
            "total_funding_usdt": round(self.total_funding_usdt, 3),
            "fee_to_gross_pct": round(fee_to_gross_pct, 1),
            "fee_to_init_pct": round(fee_to_init_pct, 2),
            "monthly_trades": round(monthly_trades, 1),
            "oco_pairs_placed": self.oco_pairs_placed,
            "oco_fills": self.oco_fills,
            "gtx_rejects": self.gtx_rejects,
            "z_cancels": self.z_cancels,
            "expired_cancels": self.expired_cancels,
            "daily_fuse_trips": self.daily_fuse_trips,
            "bucket_breakdown": bucket_stats,
        }


# ---------------------------------------------------------------------------
# Config D: Blind Test Dataset & Ground Truth Generator
# ---------------------------------------------------------------------------


def _simulate_single_case_ground_truth(
    dataset: HistoricalDataset,
    snap: dict[str, Any],
    *,
    order_delay_ms: int = 900_000,
    order_ttl_ms: int = ORDER_TTL_MS,
) -> dict[str, Any]:
    """Independently simulate a single blind case on 15m bars with real M2_Champ exit engine."""
    sym = snap["symbol"]
    direction = snap["direction"]
    is_long = direction == "LONG"
    ser = dataset.get(sym)
    assert ser is not None

    t0 = int(snap["timestamp_ms"])
    active_from = t0 + order_delay_ms
    expires_at = t0 + order_ttl_ms
    plan = snap["proposed_plan"]
    ep = float(plan["entry_price"])
    sl = float(plan["stop_loss"])
    atr_1h = float((snap["multi_tf_context"].get("1h") or {}).get("atr14") or abs(ep - sl) / 1.4)
    adx_4h = (snap["multi_tf_context"].get("4h") or {}).get("adx14")

    # Find all 15m bars with open_time >= active_from
    all_15m = ser.raw_klines("15m")
    future_bars = [k for k in all_15m if int(k[0]) >= active_from]
    if not future_bars:
        return {"filled": False, "outcome": "NO_FUTURE_BARS", "r_multiple": 0.0}

    # GTX post-only check on first active bar open
    first_open = float(future_bars[0][1])
    if (is_long and ep >= first_open) or ((not is_long) and ep <= first_open):
        return {
            "filled": False,
            "outcome": "GTX_REJECTED_AT_ACTIVATION",
            "fill_delay_min": None,
            "r_multiple": 0.0,
        }

    fill_idx: int | None = None
    for idx, bar in enumerate(future_bars):
        if int(bar[0]) >= expires_at:
            break
        b_high, b_low = float(bar[2]), float(bar[3])
        if (is_long and b_low <= ep) or ((not is_long) and b_high >= ep):
            fill_idx = idx
            break

    if fill_idx is None:
        return {
            "filled": False,
            "outcome": "EXPIRED_UNFILLED_4H",
            "fill_delay_min": None,
            "r_multiple": 0.0,
        }

    fill_bar = future_bars[fill_idx]
    fill_time_ms = int(fill_bar[6])
    fill_delay_min = round((fill_time_ms - t0) / 60_000.0, 1)

    pol_params = build_m2_champ_policy_params(
        symbol=sym,
        side="BUY" if is_long else "SELL",
        entry_price=ep,
        initial_sl=sl,
        atr_1h=atr_1h,
        horizon="MID",
        adx_4h=adx_4h,
        bucket=snap["bucket"],
        fee_buffer_bps=18.0,
        tick_size=ser.tick_size,
        data_dir=dataset.data_dir,
    )
    pol = ExitPolicy(
        symbol=sym,
        position_side=direction,
        entry_price=ep,
        initial_sl=sl,
        horizon=pol_params["horizon"],
        regime=pol_params["regime"],
        unit_r_px=pol_params["unit_r_px"],
        half_risk_trigger=pol_params["half_risk_trigger"],
        half_risk_sl=pol_params["half_risk_sl"],
        be_trigger=pol_params["be_trigger"],
        be_sl=pol_params["be_sl"],
        trim_price=pol_params["trim_price"],
        trim_ratio=pol_params["trim_ratio"],
        chandelier_k_atr=pol_params["chandelier_k_atr"],
        min_trail_cb_pct=pol_params["min_trail_cb_pct"],
        min_step_atr=pol_params["min_step_atr"],
        min_step_pct=pol_params["min_step_pct"],
        cooldown_s=pol_params["cooldown_s"],
        atr_1h=atr_1h,
        tick_size=ser.tick_size,
    )
    unit_r_px = max(1e-12, pol.unit_r_px)
    unit_r_cost = compute_position_risk_usdt(ep, sl, 1.0, "BUY" if is_long else "SELL", is_new_maker=True)
    rem_w = 1.0
    realized_gross_u = 0.0
    fees_u = ep * MAKER_FEE_RATE
    mfe_r = 0.0
    mae_r = 0.0
    exit_reason = "END_OF_WINDOW"
    final_exit_px = float(future_bars[-1][4])
    exit_time_ms = int(future_bars[-1][6])
    time_stop_h = int(pol_params.get("time_stop_hours") or 96)

    for bar in future_bars[fill_idx + 1 :]:
        b_open, b_high, b_low, b_close = float(bar[1]), float(bar[2]), float(bar[3]), float(bar[4])
        c_ms = int(bar[6])
        if is_long:
            mfe_r = max(mfe_r, (b_high - ep) / unit_r_px)
            mae_r = min(mae_r, (b_low - ep) / unit_r_px)
        else:
            mfe_r = max(mfe_r, (ep - b_low) / unit_r_px)
            mae_r = min(mae_r, (ep - b_high) / unit_r_px)

        sl_hit = (b_low <= pol.current_sl) if is_long else (b_high >= pol.current_sl)
        if sl_hit:
            raw_fill = min(b_open, pol.current_sl) if is_long else max(b_open, pol.current_sl)
            slip = SLIP_BPS_UNPROTECTED if pol.stage in {"INIT", "HALF_RISK"} else SLIP_BPS_PROTECTED
            eff_px = raw_fill * ((1.0 - slip / 10_000.0) if is_long else (1.0 + slip / 10_000.0))
            diff = (eff_px - ep) if is_long else (ep - eff_px)
            realized_gross_u += diff * rem_w
            fees_u += eff_px * rem_w * TAKER_FEE_RATE
            final_exit_px = eff_px
            exit_time_ms = c_ms
            exit_reason = f"SL_{pol.stage}"
            rem_w = 0.0
            break

        if (not pol.trim_filled) and pol.trim_price is not None:
            tp_hit = (b_high >= pol.trim_price) if is_long else (b_low <= pol.trim_price)
            if tp_hit:
                tw = float(pol.trim_ratio)
                diff = (pol.trim_price - ep) if is_long else (ep - pol.trim_price)
                realized_gross_u += diff * tw
                fees_u += pol.trim_price * tw * MAKER_FEE_RATE
                rem_w -= tw
                pol.trim_filled = True

        # State promotion
        if is_long:
            pol.peak_price = max(pol.peak_price, b_close)
        else:
            pol.trough_price = min(pol.trough_price, b_close) if pol.trough_price > 0 else b_close

        def _hc(trig: float | None) -> bool:
            if trig is None or float(trig) <= 0:
                return False
            return (b_close >= float(trig)) if is_long else (b_close <= float(trig))

        min_step = max(pol.min_step_atr * pol.atr_1h, pol.min_step_pct * b_close)
        if pol.stage == "INIT":
            if _hc(pol.be_trigger) and pol.be_sl is not None:
                pol.stage = "BE"
                pol.current_sl = _round_tick(float(pol.be_sl), ser.tick_size)
            elif _hc(pol.half_risk_trigger) and pol.half_risk_sl is not None:
                pol.stage = "HALF_RISK"
                pol.current_sl = _round_tick(float(pol.half_risk_sl), ser.tick_size)
        elif pol.stage == "HALF_RISK":
            if _hc(pol.be_trigger) and pol.be_sl is not None:
                pol.stage = "BE"
                pol.current_sl = _round_tick(float(pol.be_sl), ser.tick_size)
        elif pol.stage in {"BE", "CHANDELIER"}:
            ref_ext = pol.peak_price if is_long else pol.trough_price
            chand = LiveExitEngine._compute_chandelier_sl(pol, ref_ext)
            gate = pol.stage == "CHANDELIER" or pol.trim_filled or _hc(pol.trim_price)
            if (
                gate
                and chand > 0
                and LiveExitEngine._is_strictly_better_sl(is_long, chand, pol.current_sl)
                and abs(chand - pol.current_sl) >= min_step - 1e-12
                and ((chand < b_close) if is_long else (chand > b_close))
            ):
                pol.stage = "CHANDELIER"
                pol.current_sl = _round_tick(chand, ser.tick_size)

        if pol.stage == "INIT" and (c_ms - fill_time_ms) >= time_stop_h * 3600_000:
            diff = (b_close - ep) if is_long else (ep - b_close)
            realized_gross_u += diff * rem_w
            fees_u += b_close * rem_w * TAKER_FEE_RATE
            final_exit_px = b_close
            exit_time_ms = c_ms
            exit_reason = "TIME_STOP_STAGNANT"
            rem_w = 0.0
            break

    if rem_w > 0:
        diff = (final_exit_px - ep) if is_long else (ep - final_exit_px)
        realized_gross_u += diff * rem_w
        fees_u += final_exit_px * rem_w * TAKER_FEE_RATE

    hold_h = max(0.0, (exit_time_ms - fill_time_ms) / 3600_000.0)
    fund_u = ep * FUNDING_RATE_8H * max(0, int(hold_h // 8))
    net_u = realized_gross_u - fees_u - fund_u
    r_mult = net_u / unit_r_cost if unit_r_cost > 0 else 0.0

    return {
        "filled": True,
        "fill_delay_min": fill_delay_min,
        "exit_reason": exit_reason,
        "exit_stage": pol.stage,
        "exit_price": round(final_exit_px, 6),
        "trim_filled": pol.trim_filled,
        "r_multiple": round(r_mult, 3),
        "mfe_r": round(mfe_r, 3),
        "mae_r": round(mae_r, 3),
        "hold_hours": round(hold_h, 2),
        "outcome": "WIN" if r_mult > 0 else "LOSS",
    }


def export_blind_test_dataset(
    dataset: HistoricalDataset,
    snapshots: list[dict[str, Any]],
    *,
    target_count: int = 28,
    data_dir: Path | str | None = None,
) -> dict[str, Any]:
    """Select 25-30 diverse, non-overlapping blind test cases and save cases + ground truth separately."""
    d_dir = Path(data_dir) if data_dir is not None else dataset.data_dir
    # Deduplicate by (symbol, direction) within 12h spacing so cases are independent
    deduped: list[dict[str, Any]] = []
    last_ts: dict[tuple[str, str], int] = {}
    for s in sorted(snapshots, key=lambda x: int(x["timestamp_ms"])):
        key = (s["symbol"], s["direction"])
        ts = int(s["timestamp_ms"])
        if key in last_ts and (ts - last_ts[key]) < 12 * 3600_000:
            continue
        last_ts[key] = ts
        deduped.append(s)

    # Stratify across (macro_regime, bucket) to get rich coverage of OPEN_SKY/BREAKOUT, BOX_RANGE, AT_WALL_CEILING
    strata: dict[str, list[dict[str, Any]]] = {}
    for s in deduped:
        ms = s["macro_structure"]
        reg = ms.get("macro_regime") or "BREAKOUT_TREND"
        bkt = s["bucket"]
        strata.setdefault(f"{reg}|{bkt}", []).append(s)

    selected: list[dict[str, Any]] = []
    seen_ids: set[tuple[str, int]] = set()
    # Round-robin across strata
    keys = sorted(strata.keys())
    idx_map = {k: 0 for k in keys}
    while len(selected) < target_count:
        progressed = False
        for k in keys:
            arr = strata[k]
            if idx_map[k] < len(arr):
                item = arr[idx_map[k]]
                idx_map[k] += 1
                uid = (item["symbol"], int(item["timestamp_ms"]))
                if uid not in seen_ids:
                    seen_ids.add(uid)
                    selected.append(item)
                    progressed = True
                    if len(selected) >= target_count:
                        break
        if not progressed:
            break

    selected.sort(key=lambda x: int(x["timestamp_ms"]))

    blind_cases: list[dict[str, Any]] = []
    ground_truth: dict[str, dict[str, Any]] = {}

    for i, snap in enumerate(selected, start=1):
        case_id = f"BLIND_{i:02d}"
        case_obj = {"case_id": case_id, **snap}
        blind_cases.append(case_obj)
        gt = _simulate_single_case_ground_truth(dataset, snap)
        ground_truth[case_id] = {
            "case_id": case_id,
            "symbol": snap["symbol"],
            "bucket": snap["bucket"],
            "direction": snap["direction"],
            "timestamp_utc": snap["timestamp_utc"],
            "macro_regime": snap["macro_structure"].get("macro_regime"),
            "wall_type": snap["macro_structure"].get("wall_type"),
            "config_b_ema_wall_allowed": snap["macro_structure"].get("config_b_ema_wall_allowed"),
            "config_c_all_wall_allowed": snap["macro_structure"].get("config_c_all_wall_allowed"),
            **gt,
        }

    replay_dir = _replay_subdir(d_dir)
    cases_path = replay_dir / "replay_blind_cases.json"
    gt_path = replay_dir / "replay_blind_ground_truth.json"

    _write_json_atomic(
        cases_path,
        {
            "version": 1,
            "note": "STRICTLY ZERO FUTURE DATA. All indicators/walls computed from close_time <= timestamp_ms.",
            "count": len(blind_cases),
            "cases": blind_cases,
        },
    )
    _write_json_atomic(
        gt_path,
        {
            "version": 1,
            "note": "SEPARATE GROUND TRUTH FILE. Do NOT show to blind AI reviewer before decisions are locked.",
            "count": len(ground_truth),
            "ground_truth": ground_truth,
        },
    )

    filled_gts = [g for g in ground_truth.values() if g.get("filled")]
    return {
        "cases_path": str(cases_path),
        "ground_truth_path": str(gt_path),
        "total_cases": len(blind_cases),
        "filled_cases": len(filled_gts),
        "unfilled_cases": len(blind_cases) - len(filled_gts),
        "filled_win_rate_pct": round(
            sum(1 for g in filled_gts if g.get("r_multiple", 0) > 0) / max(1, len(filled_gts)) * 100.0, 1
        ),
        "filled_total_r": round(sum(float(g.get("r_multiple", 0.0)) for g in filled_gts), 2),
    }


# ---------------------------------------------------------------------------
# Full 4-Experiment Suite Runner (A / B / C on 45d 1h & 15.6d 15m + D Export)
# ---------------------------------------------------------------------------


def run_all_experiments(
    dataset: HistoricalDataset | None = None,
    *,
    data_dir: Path | str | None = None,
    force_refresh: bool = False,
) -> dict[str, Any]:
    ds = dataset or fetch_or_load_replay_dataset(data_dir=data_dir, force_refresh=force_refresh)

    results: dict[str, Any] = {"45d_1h": {}, "15d_15m": {}, "config_d_blind": {}}

    # 1) 45-day 1h window (Configs A, B, C)
    for mode in ("A_PURE_BASE", "B_EMA_WALL", "C_ALL_WALL"):
        cfg = ReplayConfig(
            mode=mode,
            timeframe="1h",
            pulse_interval_ms=3600_000,
            order_delay_ms=0,
            initial_equity=100.0,
            warmup_bars=55,
            capture_blind_candidates=False,
        )
        eng = ReplayEngine(ds, cfg)
        results["45d_1h"][mode] = eng.run()

    # 2) 15.6-day 15m precision window (30m pulse + 15m AI delay, Configs A, B, C + D export)
    blind_snaps: list[dict[str, Any]] = []
    for mode in ("A_PURE_BASE", "B_EMA_WALL", "C_ALL_WALL"):
        cfg = ReplayConfig(
            mode=mode,
            timeframe="15m",
            pulse_interval_ms=1800_000,   # strict 30m pulse
            order_delay_ms=900_000,       # strict +15m AI execution delay
            initial_equity=100.0,
            warmup_bars=8,                # 1h/4h/1d already have full 45-120d history
            capture_blind_candidates=(mode == "A_PURE_BASE"),
        )
        eng = ReplayEngine(ds, cfg)
        results["15d_15m"][mode] = eng.run()
        if mode == "A_PURE_BASE":
            blind_snaps = eng.blind_snapshots

    # 3) Config D: export 28 blind test cases + separate ground truth
    results["config_d_blind"] = export_blind_test_dataset(
        ds,
        blind_snaps,
        target_count=28,
        data_dir=ds.data_dir,
    )
    return results


def format_comparison_table(results: dict[str, Any]) -> str:
    lines: list[str] = []
    for window_label, key in (("45D 1H Window (1h pulse)", "45d_1h"), ("15.6D 15M Precision (30m pulse + 15m AI delay)", "15d_15m")):
        lines.append(f"\n=== {window_label} ===")
        header = (
            f"{'Config':<13} | {'FinalU':>7} | {'Ret%':>7} | {'TotR':>6} | {'N':>3} | "
            f"{'WR%':>5} | {'Payoff':>6} | {'PF':>5} | {'MaxDD%':>6} | {'Sharpe':>6} | "
            f"{'Calmar':>6} | {'FeeU':>6} | {'Fee%Init':>8} | {'Trd/Mo':>6}"
        )
        lines.append(header)
        lines.append("-" * len(header))
        for mode in ("A_PURE_BASE", "B_EMA_WALL", "C_ALL_WALL"):
            r = results[key][mode]
            lines.append(
                f"{mode:<13} | {r['final_equity']:>7.2f} | {r['total_return_pct']:>+6.2f}% | "
                f"{r['total_r']:>+6.2f} | {r['trades']:>3d} | {r['win_rate_pct']:>5.1f} | "
                f"{r['payoff_ratio']:>6.2f} | {r['profit_factor']:>5.2f} | {r['max_drawdown_pct']:>6.2f} | "
                f"{r['sharpe']:>6.2f} | {r['calmar']:>6.2f} | {r['total_fees_usdt']:>6.2f} | "
                f"{r['fee_to_init_pct']:>7.2f}% | {r['monthly_trades']:>6.1f}"
            )
    d = results.get("config_d_blind") or {}
    lines.append(
        f"\n=== Config D Blind Dataset ===\n"
        f"Cases: {d.get('total_cases')} (filled={d.get('filled_cases')}, unfilled={d.get('unfilled_cases')}, "
        f"filled_WR={d.get('filled_win_rate_pct')}%, filled_TotR={d.get('filled_total_r'):+.2f}R)\n"
        f"Files: {d.get('cases_path')} | {d.get('ground_truth_path')}"
    )
    return "\n".join(lines)


if __name__ == "__main__":
    res = run_all_experiments()
    print(format_comparison_table(res))
    print("\n--- JSON_SUMMARY ---")
    print(json.dumps(res, ensure_ascii=False, indent=2))
