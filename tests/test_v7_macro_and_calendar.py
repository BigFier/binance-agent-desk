from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from binance_assistant.analytics import (
    MACRO_REGIME_AT_WALL_CEILING,
    MACRO_REGIME_BOX_RANGE,
    MACRO_REGIME_BREAKOUT_TREND,
    MacroKlineCache,
    align_targets_to_macro_wall,
    analyze_macro_structure,
    detect_macro_box,
    get_macro_structure_cached,
)
from binance_assistant.market_calendar import (
    NYSE_EARLY_CLOSE_DAYS,
    NYSE_HOLIDAYS,
    get_us_equity_session,
    to_ny_datetime,
)
from binance_assistant.sizing import (
    build_m2_champ_policy_params,
    compute_live_net_rr,
    infer_horizon_profile,
)

DAY_MS = 86_400_000
H4_MS = 14_400_000
H1_MS = 3_600_000
BJT = timezone(timedelta(hours=8))

# Fixed reference clock: 2026-12-24 12:00:00 UTC
NOW_MS = int(datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc).timestamp() * 1000)
TODAY_OPEN_MS = (NOW_MS // DAY_MS) * DAY_MS


def _make_daily_bars(
    rows: list[tuple[float, float, float, float]],
    *,
    include_unclosed_today: bool = False,
) -> list[list[Any]]:
    """Build Binance-format 1d klines from (open, high, low, close) tuples."""
    n = len(rows)
    start_day = TODAY_OPEN_MS - (n - 1 if include_unclosed_today else n) * DAY_MS
    out: list[list[Any]] = []
    for i, (o, h, l, c) in enumerate(rows):
        ot = start_day + i * DAY_MS
        ct = ot + DAY_MS - 1
        out.append([ot, str(o), str(h), str(l), str(c), "1000.0", ct])
    return out


def _make_series_bars(
    closes: list[float],
    *,
    step_ms: int,
    spread: float = 0.004,
    end_closed_before_ms: int = NOW_MS,
) -> list[list[Any]]:
    """Build closed Binance-format klines ending before end_closed_before_ms."""
    last_open = ((end_closed_before_ms - 1) // step_ms - 1) * step_ms
    start_open = last_open - (len(closes) - 1) * step_ms
    out: list[list[Any]] = []
    for i, c in enumerate(closes):
        ot = start_open + i * step_ms
        ct = ot + step_ms - 1
        hi = c * (1.0 + spread)
        lo = c * (1.0 - spread)
        out.append([ot, str(c), str(hi), str(lo), str(c), "500.0", ct])
    return out


# =====================================================================================
# 1. Macro Box & 3D_6D_SHELF Detection
# =====================================================================================


def test_algo_3d_6d_shelf_detects_cluster_front_not_6d_spike() -> None:
    """ALGO sample: recent 3d highs 0.11149 / 0.11107 / 0.11127 form 3D_6D_SHELF front=0.11107,
    NOT the isolated 6d wick spike at 0.11608."""
    # 55 days base around 0.098 -> 1D EMA20/50 stay below 0.106
    rows = [(0.098, 0.101, 0.096, 0.099) for _ in range(52)]
    # 6 days ago: isolated spike 0.11608, followed by 2 pullback days below entry
    rows.append((0.103, 0.11608, 0.102, 0.106))
    rows.append((0.105, 0.1058, 0.102, 0.104))
    rows.append((0.104, 0.1060, 0.103, 0.1055))
    # Recent 3 days clustered shelf highs: 0.11149, 0.11107, 0.11127
    rows.append((0.1075, 0.11149, 0.1055, 0.1082))
    rows.append((0.1082, 0.11107, 0.1060, 0.1085))
    rows.append((0.1085, 0.11127, 0.1062, 0.10874))
    kl1d = _make_daily_bars(rows, include_unclosed_today=True)
    kl4h = _make_series_bars([0.099 + i * 0.00004 for i in range(210)], step_ms=H4_MS)

    box, walls = detect_macro_box(kl1d, kl4h, ref_price=0.1062, atr_1h=0.0012, now_ms=NOW_MS)
    shelf_walls = [w for w in walls if w.source == "3D_6D_SHELF" and w.kind == "RESISTANCE"]
    assert shelf_walls, "Must detect 3D_6D_SHELF resistance cluster"
    assert shelf_walls[0].front_price == pytest.approx(0.11107)
    assert shelf_walls[0].extreme_price == pytest.approx(0.11149)
    assert shelf_walls[0].touches == 3

    res = analyze_macro_structure(
        direction="LONG",
        entry_price=0.1062,
        stop_price=0.10466,
        mark_price=0.10874,
        atr_1h=0.0012,
        kl1d=kl1d,
        kl4h=kl4h,
        now_ms=NOW_MS,
    )
    assert res.nearest_wall is not None
    assert res.wall_type == "3D_6D_SHELF"
    assert res.nearest_wall_price == pytest.approx(0.11107)
    assert res.wall_inner_cap is not None
    assert res.wall_inner_cap < 0.11107
    assert res.data_quality == "FULL"
    assert res.ema1d_20 is not None and res.ema1d_50 is not None and res.ema4h_200 is not None
    compact = res.to_compact_dict()
    assert compact["wall_type"] == "3D_6D_SHELF"
    assert compact["nearest_wall_price"] == pytest.approx(0.11107)


def test_short_3d_6d_shelf_support_symmetric() -> None:
    """Symmetric SHORT test: 3 clustered daily lows form 3D_6D_SHELF support front=highest of cluster."""
    rows = [(105.0, 107.0, 103.5, 105.0) for _ in range(52)]
    rows.append((104.0, 105.0, 95.0, 102.0))  # isolated 6D low spike
    rows.append((102.0, 103.0, 101.0, 102.0))
    rows.append((102.0, 103.0, 100.8, 101.5))
    # 3 clustered lows around 98.0-98.3 -> front_price for SHORT should be max(cluster) = 98.30
    rows.append((101.5, 102.0, 98.10, 100.5))
    rows.append((100.5, 101.5, 98.30, 100.2))
    rows.append((100.2, 101.0, 98.00, 100.0))
    kl1d = _make_daily_bars(rows, include_unclosed_today=True)
    kl4h = _make_series_bars([103.0] * 60, step_ms=H4_MS)

    res = analyze_macro_structure(
        direction="SHORT",
        entry_price=100.5,
        stop_price=102.0,
        mark_price=100.0,
        atr_1h=0.5,
        kl1d=kl1d,
        kl4h=kl4h,
        now_ms=NOW_MS,
    )
    assert res.wall_type == "3D_6D_SHELF"
    assert res.nearest_wall_price == pytest.approx(98.30)
    assert res.wall_inner_cap is not None and res.wall_inner_cap > 98.30
    assert res.data_quality == "NO_4H_200"


# =====================================================================================
# 2. Macro Regime Classification (#70 Calibrated Thresholds)
# =====================================================================================


def test_eth_at_wall_ceiling_below_1_5r() -> None:
    """Dual-layer calibration:
    - Short 3D/6D shelf alone gives soft_shelf_warning (does NOT falsely block trend continuation);
    - Major EMA wall (1D_EMA20/1D_EMA50/4H_EMA200) < 1.8R hard-blocks as AT_WALL_CEILING.
    """
    # Case 1: Pure 6D shelf with EMAs below entry -> soft warning, allowed=True
    rows_shelf = [(1530.0, 1586.0, 1480.0, 1535.0) for _ in range(55)]
    kl1d_shelf = _make_daily_bars(rows_shelf, include_unclosed_today=False)
    kl4h_shelf = _make_series_bars([1535.0] * 60, step_ms=H4_MS)
    res_shelf = analyze_macro_structure(
        direction="LONG",
        entry_price=1546.5,
        stop_price=1520.0,
        mark_price=1546.5,
        atr_1h=15.0,
        kl1d=kl1d_shelf,
        kl4h=kl4h_shelf,
        now_ms=NOW_MS,
    )
    assert res_shelf.macro_regime == MACRO_REGIME_AT_WALL_CEILING
    assert res_shelf.room_to_wall_r is not None and res_shelf.room_to_wall_r < 1.5
    al_shelf = align_targets_to_macro_wall(1546.5, 1520.0, "LONG", 15.0, res_shelf, horizon="MID")
    assert al_shelf["allowed"] is True
    assert al_shelf["soft_shelf_warning"] is not None

    # Case 2: Overhead 1D EMA20 (~1582) -> hard entry block (45d empirical -23.4R black hole)
    rows_ema = [(1600.0, 1610.0, 1585.0, 1595.0)] * 49 + [(1540.0, 1586.0, 1480.0, 1545.0)] * 6
    kl1d_ema = _make_daily_bars(rows_ema, include_unclosed_today=False)
    res_ema = analyze_macro_structure(
        direction="LONG",
        entry_price=1546.5,
        stop_price=1520.0,
        mark_price=1546.5,
        atr_1h=15.0,
        kl1d=kl1d_ema,
        kl4h=kl4h_shelf,
        now_ms=NOW_MS,
    )
    assert res_ema.entry_wall is not None and res_ema.entry_wall.source == "1D_EMA20"
    assert res_ema.room_to_entry_wall_r is not None and res_ema.room_to_entry_wall_r < 1.5
    aligned = align_targets_to_macro_wall(1546.5, 1520.0, "LONG", 15.0, res_ema, horizon="MID")
    assert aligned["allowed"] is False
    assert aligned["reject_reason"] == "AT_WALL_CEILING"
    assert aligned["effective_horizon"] == "SHORT"
    assert aligned["max_viable_entry"] is not None and aligned["max_viable_entry"] < 1546.5


def test_wall_touched_unconfirmed_triggers_at_wall_ceiling() -> None:
    """Recent 6h high probes wall front without confirmed 4h/1d close -> AT_WALL_CEILING."""
    rows = [(48000.0, 48500.0, 46000.0, 47800.0) for _ in range(55)]
    kl1d = _make_daily_bars(rows, include_unclosed_today=False)
    kl4h = _make_series_bars([47800.0] * 60, step_ms=H4_MS)
    # 1h bar probed 48488 (within 0.25*atr_1h of 48500) then closed back at 48400
    kl1h = _make_series_bars([47900.0] * 10, step_ms=H1_MS)
    kl1h[-1][2] = "48488.0"
    kl1h[-1][4] = "48400.0"

    res = analyze_macro_structure(
        direction="LONG",
        entry_price=47600.0,
        stop_price=47100.0,
        mark_price=48400.0,  # within 0.65 * 200 = 130 of 48500
        atr_1h=200.0,
        kl1d=kl1d,
        kl4h=kl4h,
        kl1h=kl1h,
        now_ms=NOW_MS,
    )
    assert res.wall_touched_unconfirmed is True
    assert res.macro_regime == MACRO_REGIME_AT_WALL_CEILING
    assert res.sub_state == "WALL_TOUCHED_UNCONFIRMED"


def test_breakout_trend_threshold_2_2r_not_2_5r() -> None:
    """#70 calibration: confirmed 2x 4h close breakout with room=2.3R (>=2.2R, <2.5R) -> BREAKOUT_TREND."""
    # Prior downtrend leaves 1D EMA50 above (~118.5), while recent 15D box is tight 92..100.
    # Last 2 closed 4h bars break out cleanly at 102.0 / 102.2 (> 100.0 + thresh).
    rows = [(145.0, 148.0, 142.0, 145.0)] * 40 + [(95.0, 100.0, 92.0, 96.0)] * 15
    kl1d = _make_daily_bars(rows, include_unclosed_today=False)
    kl4h = _make_series_bars([96.0] * 58 + [102.0, 102.2], step_ms=H4_MS, spread=0.002)

    # First check EMA50 so we size sl_dist cleanly to place room_to_wall_r in [2.2, 2.5)
    probe = analyze_macro_structure(
        direction="LONG",
        entry_price=102.0,
        stop_price=95.0,
        mark_price=102.2,
        atr_1h=1.0,
        kl1d=kl1d,
        kl4h=kl4h,
        now_ms=NOW_MS,
    )
    assert probe.nearest_wall is not None
    assert probe.wall_inner_cap is not None
    # Choose sl_dist so room_to_wall_r == 2.30R (strictly in [2.2, 2.5))
    sl_dist_target = (probe.wall_inner_cap - 102.0) / 2.30
    res = analyze_macro_structure(
        direction="LONG",
        entry_price=102.0,
        stop_price=102.0 - sl_dist_target,
        mark_price=102.2,
        atr_1h=1.0,
        kl1d=kl1d,
        kl4h=kl4h,
        now_ms=NOW_MS,
    )
    assert res.confirmed_breakout is True
    assert res.room_to_wall_r is not None
    assert 2.2 <= res.room_to_wall_r < 2.5
    assert res.macro_regime == MACRO_REGIME_BREAKOUT_TREND


def test_open_sky_breakout_trend_and_align() -> None:
    """When price is above all historical walls and EMAs -> OPEN_SKY BREAKOUT_TREND."""
    rows = [(100.0 + i * 0.5, 101.0 + i * 0.5, 99.0 + i * 0.5, 100.5 + i * 0.5) for i in range(55)]
    kl1d = _make_daily_bars(rows, include_unclosed_today=False)
    kl4h = _make_series_bars([120.0 + i * 0.2 for i in range(60)], step_ms=H4_MS)

    res = analyze_macro_structure(
        direction="LONG",
        entry_price=140.0,
        stop_price=136.0,
        mark_price=140.5,
        atr_1h=1.5,
        kl1d=kl1d,
        kl4h=kl4h,
        now_ms=NOW_MS,
    )
    assert res.macro_regime == MACRO_REGIME_BREAKOUT_TREND
    assert res.nearest_wall is None
    assert res.wall_type == "OPEN_SKY"
    assert res.room_to_wall_r is None

    aligned = align_targets_to_macro_wall(140.0, 136.0, "LONG", 1.5, res, horizon="MID")
    assert aligned["allowed"] is True
    assert aligned["effective_horizon"] == "MID"
    assert aligned["wall_capped"] is False
    assert aligned["tp1_ref"] == pytest.approx(148.0)
    assert aligned["tp2_ref"] == pytest.approx(154.0)


def test_box_range_caps_targets_and_enforces_real_net_rr() -> None:
    """In BOX_RANGE, align_targets_to_macro_wall locks SHORT, caps TP1<=wall_inner_cap and TP2<=wall_front,
    and rejects fake RR when real net_rr < 2.2."""
    kl4h = _make_series_bars([102.5] * 60, step_ms=H4_MS)
    # Shift EMAs below entry so 6D box high 112.0 is nearest wall
    rows_low_ema = [(95.0, 97.0, 94.0, 95.5)] * 49 + [(102.0, 112.0, 100.0, 102.5)] * 6
    kl1d_low = _make_daily_bars(rows_low_ema, include_unclosed_today=False)

    res_wide = analyze_macro_structure(
        direction="LONG",
        entry_price=102.0,
        stop_price=99.0,  # sl_dist=3.0 -> cap=111.7 -> room=3.23R
        mark_price=102.0,
        atr_1h=0.5,
        kl1d=kl1d_low,
        kl4h=kl4h,
        now_ms=NOW_MS,
    )
    assert res_wide.macro_regime == MACRO_REGIME_BOX_RANGE
    al_ok = align_targets_to_macro_wall(102.0, 99.0, "LONG", 0.5, res_wide, horizon="MID")
    assert al_ok["allowed"] is True
    assert al_ok["effective_horizon"] == "SHORT"
    assert al_ok["tp1_ref"] <= res_wide.wall_inner_cap + 1e-9
    assert al_ok["tp2_ref"] <= res_wide.nearest_wall_price + 1e-9
    assert al_ok["net_rr"] >= 2.2

    # Tighter room (2.0R) under an overhead major EMA wall (~112.0): >= 1.8R gate, but wall-capped net_rr < 2.2 -> rejected
    rows_ema_cap = [(120.0, 122.0, 118.0, 120.0)] * 40 + [(102.0, 112.0, 100.0, 102.5)] * 15
    kl1d_ema_cap = _make_daily_bars(rows_ema_cap, include_unclosed_today=False)
    res_tight = analyze_macro_structure(
        direction="LONG",
        entry_price=105.0,
        stop_price=101.6,  # sl_dist=3.4 -> 1D_EMA20/50 overhead cap -> room ~1.9R, net_rr < 2.2
        mark_price=105.0,
        atr_1h=0.5,
        kl1d=kl1d_ema_cap,
        kl4h=kl4h,
        now_ms=NOW_MS,
    )
    assert res_tight.entry_wall is not None
    al_rej = align_targets_to_macro_wall(105.0, 101.6, "LONG", 0.5, res_tight, horizon="MID")
    assert al_rej["allowed"] is False
    assert al_rej["net_rr"] < 2.2


# =====================================================================================
# 3. MacroKlineCache & get_macro_structure_cached (Weight & Soft-Limit Degradation)
# =====================================================================================


class _DummyFuturesClient:
    def __init__(self, kl1d: list[list[Any]], kl4h: list[list[Any]], used_weight_1m: int = 100) -> None:
        self._kl1d = kl1d
        self._kl4h = kl4h
        self.used_weight_1m = used_weight_1m
        self.calls: list[tuple[str, str, int]] = []

    def get_futures_klines(self, symbol: str, interval: str, limit: int = 100) -> list[list[Any]]:
        self.calls.append((symbol, interval, limit))
        if interval == "1d":
            return [list(k) for k in self._kl1d[-limit:]]
        if interval == "4h":
            return [list(k) for k in self._kl4h[-limit:]]
        return []


def test_macro_kline_cache_warm_hit_zero_rest_and_intraday_patch(tmp_path: Path) -> None:
    settings = SimpleNamespace(data_dir=tmp_path)
    rows = [(100.0, 110.0, 95.0, 102.0) for _ in range(75)]
    kl1d = _make_daily_bars(rows, include_unclosed_today=True)
    kl4h = _make_series_bars([102.0] * 215, step_ms=H4_MS)
    client = _DummyFuturesClient(kl1d, kl4h, used_weight_1m=120)

    # Cold call fetches 1d(75) + 4h(215)
    r1 = get_macro_structure_cached(
        client,
        settings,
        symbol="ETHUSDT",
        direction="LONG",
        entry_price=102.0,
        stop_price=99.0,
        mark_price=102.0,
        atr_1h=1.0,
        now_ms=NOW_MS,
    )
    assert len(client.calls) == 2
    assert ("ETHUSDT", "1d", 75) in client.calls
    assert ("ETHUSDT", "4h", 215) in client.calls
    assert (tmp_path / MacroKlineCache.FILENAME).exists()
    assert r1.data_quality == "FULL"

    # Warm call with live kl1h making a new intraday high -> 0 REST calls
    live1h = [[TODAY_OPEN_MS + H1_MS, "102.0", "111.5", "101.5", "109.0", "100.0", TODAY_OPEN_MS + 2 * H1_MS - 1]]
    r2 = get_macro_structure_cached(
        client,
        settings,
        symbol="ETHUSDT",
        direction="LONG",
        entry_price=102.0,
        stop_price=99.0,
        mark_price=109.0,
        atr_1h=1.0,
        kl1h=live1h,
        now_ms=NOW_MS,
    )
    assert len(client.calls) == 2, "Warm cache hit must make 0 additional REST calls"
    assert r2.data_quality == "FULL"


def test_macro_cache_soft_weight_limit_degrades_to_4h_synth(tmp_path: Path) -> None:
    """When used_weight_1m >= 1200, make 0 REST calls and synthesize 1d bars from kl4h."""
    settings = SimpleNamespace(data_dir=tmp_path)
    kl4h_live = _make_series_bars([100.0 + (i % 5) * 0.5 for i in range(60)], step_ms=H4_MS)
    client = _DummyFuturesClient([], [], used_weight_1m=1250)

    res = get_macro_structure_cached(
        client,
        settings,
        symbol="SOLUSDT",
        direction="LONG",
        entry_price=100.5,
        stop_price=98.5,
        mark_price=100.5,
        atr_1h=0.5,
        kl4h=kl4h_live,
        now_ms=NOW_MS,
    )
    assert client.calls == [], "Soft limit >= 1200 must issue 0 REST calls"
    assert res.data_quality == "DEGRADED_4H_SYNTH"
    assert res.box is not None


# =====================================================================================
# 4. sizing.py: Short/Long Alignment & M2_Champ Wall Clamp (#70 Red-Team Iron Rule)
# =====================================================================================


def test_infer_horizon_profile_macro_regime_override() -> None:
    hz_box, _ = infer_horizon_profile(
        entry_price=100.0, target_price=120.0, atr_1h=1.0, track="A", macro_regime="BOX_RANGE"
    )
    assert hz_box == "SHORT"

    hz_wall, _ = infer_horizon_profile(
        entry_price=100.0, target_price=120.0, atr_1h=1.0, macro_regime="AT_WALL_CEILING"
    )
    assert hz_wall == "SHORT"

    # Core slot still stays LONG
    hz_core, _ = infer_horizon_profile(
        entry_price=100.0, target_price=120.0, atr_1h=1.0, is_core_slot=True, macro_regime="BOX_RANGE"
    )
    assert hz_core == "LONG"

    # BREAKOUT_TREND keeps normal inference
    hz_brk, _ = infer_horizon_profile(
        entry_price=100.0, target_price=105.0, atr_1h=1.0, macro_regime="BREAKOUT_TREND"
    )
    assert hz_brk == "MID"


def test_m2_champ_wall_clamp_and_be_never_below_1_5r() -> None:
    """#70 iron rule:
    - BOX_RANGE forces regime=RANGE, horizon=SHORT;
    - trim_price clamped to wall_inner_cap ONLY when wall_inner_cap >= 1.5R;
    - be_trigger NEVER lowered below 1.5R!
    """
    # Case 1: wall_inner_cap = 103.2 (>= 1.5R=103.0, < default tp1=103.3) -> clamps trim_price, BE stays >= 1.5R
    p1 = build_m2_champ_policy_params(
        "SOLUSDT",
        "LONG",
        entry_price=100.0,
        initial_sl=98.0,  # 1R = 2.0 -> 1.5R = 103.0
        atr_1h=1.0,
        horizon="MID",
        macro_regime="BOX_RANGE",
        nearest_wall_price=103.5,
        wall_buffer_px=0.3,  # wall_inner_cap = 103.2 (1.6R)
    )
    assert p1["horizon"] == "SHORT"
    assert p1["regime"] == "RANGE"
    assert p1["macro_regime"] == "BOX_RANGE"
    assert p1["wall_price"] == pytest.approx(103.5)
    assert p1["wall_inner_cap"] == pytest.approx(103.2)
    assert p1["wall_clamped_trim"] is True
    assert p1["trim_price"] == pytest.approx(103.2)
    assert p1["be_trigger_r"] >= 1.5
    assert p1["be_trigger"] >= 103.0

    # Case 2: wall_inner_cap = 102.4 (1.2R < 1.5R) -> MUST NOT clamp trim_price, BE stays >= 1.5R
    p2 = build_m2_champ_policy_params(
        "SOLUSDT",
        "LONG",
        entry_price=100.0,
        initial_sl=98.0,
        atr_1h=1.0,
        horizon="MID",
        macro_regime="BOX_RANGE",
        nearest_wall_price=102.7,
        wall_buffer_px=0.3,  # wall_inner_cap = 102.4 (1.2R < 1.5R)
    )
    assert p2["wall_clamped_trim"] is False
    assert p2["trim_price"] == pytest.approx(103.3)
    assert p2["be_trigger_r"] >= 1.5
    assert p2["be_trigger"] >= 103.0

    # Case 3: SHORT symmetric clamp
    p3 = build_m2_champ_policy_params(
        "SOLUSDT",
        "SHORT",
        entry_price=100.0,
        initial_sl=102.0,  # 1R = 2.0 -> 1.5R = 97.0
        atr_1h=1.0,
        horizon="MID",
        macro_regime="BOX_RANGE",
        nearest_wall_price=96.5,
        wall_buffer_px=0.3,  # wall_inner_cap = 96.8 (1.6R)
    )
    assert p3["wall_clamped_trim"] is True
    assert p3["trim_price"] == pytest.approx(96.8)
    assert p3["be_trigger"] <= 97.0


def test_compute_live_net_rr_basic() -> None:
    rr = compute_live_net_rr(100.0, 98.0, 104.0, 107.0, "LONG", tp1_weight=0.35)
    assert rr["gross_rr"] > rr["net_rr"] > 2.0


# =====================================================================================
# 5. market_calendar.py (2026-2027 NYSE Holidays, Early Close, DST & Fallback)
# =====================================================================================


def test_market_calendar_christmas_eve_and_christmas_2026() -> None:
    # 2026-12-24 20:30 BJT = 2026-12-24 12:30 UTC = 2026-12-24 07:30 EST
    xmas_eve_bjt = datetime(2026, 12, 24, 20, 30, tzinfo=BJT)
    s_eve = get_us_equity_session(xmas_eve_bjt)
    assert s_eve["status"] == "US_EARLY_CLOSE_THIN"
    assert s_eve["is_early_close"] is True
    assert s_eve["is_tradable_autonomous"] is False
    assert s_eve["is_closed"] is False
    assert "07:30:00" in s_eve["ny_time_str"]

    # After 13:00 ET on Christmas Eve -> still US_EARLY_CLOSE_THIN, now is_closed=True
    xmas_eve_after = datetime(2026, 12, 24, 19, 0, tzinfo=timezone.utc)  # 14:00 EST
    s_eve_after = get_us_equity_session(xmas_eve_after)
    assert s_eve_after["status"] == "US_EARLY_CLOSE_THIN"
    assert s_eve_after["is_closed"] is True
    assert s_eve_after["is_early_close"] is True

    # 2026-12-25 Christmas Day -> US_CLOSED_HOLIDAY
    xmas_day = datetime(2026, 12, 25, 15, 0, tzinfo=timezone.utc)
    s_xmas = get_us_equity_session(xmas_day)
    assert s_xmas["status"] == "US_CLOSED_HOLIDAY"
    assert s_xmas["is_closed"] is True
    assert s_xmas["is_tradable_autonomous"] is False


def test_market_calendar_all_sessions_and_2026_2027_table() -> None:
    # Verify 10 holidays per year (20 total) & early close days present
    assert len([d for d in NYSE_HOLIDAYS if d.year == 2026]) == 10
    assert len([d for d in NYSE_HOLIDAYS if d.year == 2027]) == 10
    assert datetime(2026, 11, 27).date() in NYSE_EARLY_CLOSE_DAYS
    assert datetime(2027, 11, 26).date() in NYSE_EARLY_CLOSE_DAYS

    # Regular open: Wed 2026-06-10 14:00 UTC = 10:00 EDT
    s_open = get_us_equity_session(datetime(2026, 6, 10, 14, 0, tzinfo=timezone.utc))
    assert s_open["status"] == "US_OPEN"
    assert s_open["is_tradable_autonomous"] is True
    assert s_open["is_closed"] is False

    # Premarket: Wed 2026-06-10 11:00 UTC = 07:00 EDT
    s_pre = get_us_equity_session(datetime(2026, 6, 10, 11, 0, tzinfo=timezone.utc))
    assert s_pre["status"] == "US_PREMARKET"
    assert s_pre["is_tradable_autonomous"] is True
    assert s_pre["is_closed"] is False

    # Afterhours: Wed 2026-06-10 21:00 UTC = 17:00 EDT
    s_ah = get_us_equity_session(datetime(2026, 6, 10, 21, 0, tzinfo=timezone.utc))
    assert s_ah["status"] == "US_AFTERHOURS"
    assert s_ah["is_tradable_autonomous"] is False
    assert s_ah["is_closed"] is True

    # Weekend: Sat 2026-12-26 15:00 UTC
    s_wknd = get_us_equity_session(datetime(2026, 12, 26, 15, 0, tzinfo=timezone.utc))
    assert s_wknd["status"] == "US_CLOSED_WEEKEND"
    assert s_wknd["is_closed"] is True
    assert s_wknd["is_tradable_autonomous"] is False


@pytest.mark.parametrize(
    "utc_dt,expected_hour,expected_tz",
    [
        # 2026 DST starts Sun Mar 8 07:00 UTC (02:00 EST -> 03:00 EDT)
        (datetime(2026, 3, 8, 6, 30, tzinfo=timezone.utc), 1, "EST"),
        (datetime(2026, 3, 8, 7, 30, tzinfo=timezone.utc), 3, "EDT"),
        # 2026 DST ends Sun Nov 1 06:00 UTC (02:00 EDT -> 01:00 EST)
        (datetime(2026, 11, 1, 5, 30, tzinfo=timezone.utc), 1, "EDT"),
        (datetime(2026, 11, 1, 6, 30, tzinfo=timezone.utc), 1, "EST"),
    ],
)
def test_market_calendar_dst_fallback_matches_zoneinfo(
    utc_dt: datetime, expected_hour: int, expected_tz: str
) -> None:
    dt_zi = to_ny_datetime(utc_dt, force_fallback=False)
    dt_fb = to_ny_datetime(utc_dt, force_fallback=True)
    assert dt_fb.hour == expected_hour
    assert dt_fb.tzname() == expected_tz
    assert dt_zi.hour == dt_fb.hour
    assert dt_zi.date() == dt_fb.date()
    assert get_us_equity_session(utc_dt, force_fallback_tz=False)["status"] == get_us_equity_session(
        utc_dt, force_fallback_tz=True
    )["status"]
