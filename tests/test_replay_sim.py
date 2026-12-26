from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from binance_assistant.replay_sim import (
    DEFAULT_SYMBOL_RULES,
    FUNDING_RATE_8H,
    INTERVAL_MS,
    MAKER_FEE_RATE,
    ORDER_TTL_MS,
    TAKER_FEE_RATE,
    HistoricalDataset,
    PendingOrder,
    ReplayConfig,
    ReplayEngine,
    SymbolSeries,
    export_blind_test_dataset,
    fetch_or_load_replay_dataset,
)


def _make_klines(
    start_ms: int,
    interval: str,
    closes: list[float],
    *,
    spread_pct: float = 0.008,
) -> list[list[Any]]:
    step = INTERVAL_MS[interval]
    rows: list[list[Any]] = []
    prev_c = closes[0]
    for i, c in enumerate(closes):
        o = prev_c if i > 0 else c
        hi = max(o, c) * (1.0 + spread_pct)
        lo = min(o, c) * (1.0 - spread_pct)
        ot = start_ms + i * step
        ct = ot + step - 1
        rows.append([ot, o, hi, lo, c, 1000.0, ct])
        prev_c = c
    return rows


def _make_trending_dataset(
    symbols: list[str] | None = None,
    n_1h: int = 120,
    start_ms: int = 1_760_000_000_000,
) -> HistoricalDataset:
    syms = symbols or ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XAUUSDT"]
    # Align start_ms to UTC day boundary
    start_ms = (start_ms // INTERVAL_MS["1d"]) * INTERVAL_MS["1d"]
    series_map: dict[str, SymbolSeries] = {}

    for idx, sym in enumerate(syms):
        base_px = 100.0 if sym != "BTCUSDT" else 50000.0
        # 1d: 80 days gentle uptrend ending around start_ms + n_1h hours
        d_start = start_ms - 65 * INTERVAL_MS["1d"]
        d_closes = [base_px * (0.85 + 0.003 * i) for i in range(75)]
        kl1d = _make_klines(d_start, "1d", d_closes, spread_pct=0.015)

        # 4h: 240 bars
        h4_start = start_ms - 210 * INTERVAL_MS["4h"]
        h4_closes = [base_px * (0.90 + 0.0008 * i) for i in range(250)]
        kl4h = _make_klines(h4_start, "4h", h4_closes, spread_pct=0.012)

        # 1h: n_1h bars with pullback oscillations
        h1_closes: list[float] = []
        px = base_px * (1.0 + 0.01 * idx)
        for i in range(n_1h):
            # Gentle uptrend with periodic small dips to trigger EMA20 passive fills
            wave = -0.006 if (i % 7 == 0) else 0.0025
            px = px * (1.0 + wave)
            h1_closes.append(px)
        kl1h = _make_klines(start_ms, "1h", h1_closes, spread_pct=0.010)

        # 15m: 4 * n_1h bars
        m15_closes: list[float] = []
        for c in h1_closes:
            m15_closes.extend([c * 0.999, c * 1.001, c * 0.9995, c])
        kl15 = _make_klines(start_ms, "15m", m15_closes, spread_pct=0.005)

        rules = DEFAULT_SYMBOL_RULES.get(sym, (0.01, 0.01, 0.01, 5.0))
        series_map[sym] = SymbolSeries(
            sym,
            {"1d": kl1d, "4h": kl4h, "1h": kl1h, "15m": kl15},
            rules,
        )
    return HistoricalDataset(series_map=series_map)


# ---------------------------------------------------------------------------
# 1. Zero-Lookahead Tests
# ---------------------------------------------------------------------------


def test_no_lookahead_slicing() -> None:
    start_ms = 1_760_000_000_000
    kl1h = _make_klines(start_ms, "1h", [100.0 + i for i in range(20)])
    ser = SymbolSeries("SOLUSDT", {"1h": kl1h}, DEFAULT_SYMBOL_RULES["SOLUSDT"])

    # Mid-way through bar #5 (open = start + 5h, close = start + 6h - 1)
    mid_bar5 = start_ms + 5 * INTERVAL_MS["1h"] + 1800_000
    sliced = ser.slice_closed_klines("1h", mid_bar5)
    assert len(sliced) == 5
    assert all(int(k[6]) <= mid_bar5 for k in sliced)
    assert sliced[-1][4] == 104.0  # bar #4 close, NOT bar #5!

    # Exactly at bar #5 close_time
    at_close5 = int(kl1h[5][6])
    sliced2 = ser.slice_closed_klines("1h", at_close5)
    assert len(sliced2) == 6
    assert sliced2[-1][4] == 105.0


def test_patched_daily_no_lookahead() -> None:
    day0 = 1_760_054_400_000  # exact UTC midnight
    kl1d = _make_klines(day0 - 5 * INTERVAL_MS["1d"], "1d", [100.0, 101.0, 102.0, 103.0, 104.0, 105.0])
    # Today's 1h bars: bar 0..2 normal (~105), bar 3 has huge future spike to 999.0!
    kl1h = _make_klines(day0, "1h", [105.0, 105.5, 106.0, 999.0, 1000.0])
    ser = SymbolSeries("SOLUSDT", {"1d": kl1d, "1h": kl1h}, DEFAULT_SYMBOL_RULES["SOLUSDT"])

    t_after_bar2 = int(kl1h[2][6])
    patched = ser.get_patched_daily(t_after_bar2)
    assert patched
    assert max(float(k[2]) for k in patched) < 200.0, "Patched daily leaked future 1h spike!"


# ---------------------------------------------------------------------------
# 2. Slot, Bucket & Risk Cap Conservation Tests
# ---------------------------------------------------------------------------


def test_slot_and_bucket_conservation_and_be_release() -> None:
    ds = _make_trending_dataset(["BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XAUUSDT"])
    eng = ReplayEngine(ds, ReplayConfig(initial_equity=100.0))
    now_ms = int(ds.get("SOLUSDT").raw_klines("1h")[60][6])

    # Open 1 un-BE CRYPTO_ALT LONG position (SOLUSDT)
    po_sol = PendingOrder(
        order_id="ORD_1",
        symbol="SOLUSDT",
        bucket="CRYPTO_ALT",
        direction="LONG",
        is_gold=False,
        limit_price=100.0,
        stop_loss=96.0,
        qty=1.0,
        planned_risk_usdt=4.15,
        origin_tp1=108.0,
        origin_tp2=114.0,
        atr_1h=2.5,
        adx_4h=28.0,
        macro_regime=None,
        nearest_wall_price=None,
        wall_buffer_px=None,
        readiness_score=7.5,
        created_at_ms=now_ms - 3600_000,
        active_from_ms=now_ms - 3600_000,
        expires_at_ms=now_ms + 3600_000,
    )
    pos = eng._open_position_from_order(po_sol, fill_time_ms=now_ms)

    st = eng._slot_and_risk_state()
    assert st["reg_unbe_slots"] == 1
    assert st["gold_unbe_slots"] == 0
    assert st["unbe_bucket_dir"][("CRYPTO_ALT", "LONG")] == 1
    assert not pos.is_be_locked

    # Now promote position to BE (SL above entry covering fees) -> must FREE un-BE slot & bucket!
    pos.policy.stage = "BE"
    pos.policy.current_sl = 100.30
    assert pos.is_be_locked

    st_after_be = eng._slot_and_risk_state()
    assert st_after_be["reg_unbe_slots"] == 0
    assert st_after_be["unbe_bucket_dir"].get(("CRYPTO_ALT", "LONG"), 0) == 0


def test_daily_fuse_trips_and_resets_next_day() -> None:
    ds = _make_trending_dataset(["BTCUSDT", "SOLUSDT"])
    eng = ReplayEngine(ds, ReplayConfig(initial_equity=100.0))
    day1_ms = 1_760_054_400_000 + 3600_000  # Day 1 01:00 UTC

    # Initialize baseline on Day 1 at 100U
    eng._update_daily_fuse(day1_ms, 100.0, {"daily_fuse_pct": 15.0})
    assert not eng.daily_fuse_tripped

    # Add a pending order, then drop equity to 84U (-16% >= 15% fuse)
    eng.pending_orders["ORD_TEST"] = PendingOrder(
        order_id="ORD_TEST",
        symbol="SOLUSDT",
        bucket="CRYPTO_ALT",
        direction="LONG",
        is_gold=False,
        limit_price=100.0,
        stop_loss=96.0,
        qty=1.0,
        planned_risk_usdt=4.0,
        origin_tp1=108.0,
        origin_tp2=114.0,
        atr_1h=2.5,
        adx_4h=25.0,
        macro_regime=None,
        nearest_wall_price=None,
        wall_buffer_px=None,
        readiness_score=7.0,
        created_at_ms=day1_ms,
        active_from_ms=day1_ms,
        expires_at_ms=day1_ms + ORDER_TTL_MS,
    )
    eng._update_daily_fuse(day1_ms + 3600_000, 84.0, {"daily_fuse_pct": 15.0})
    assert eng.daily_fuse_tripped
    assert eng.daily_fuse_trips == 1
    assert len(eng.pending_orders) == 0  # Pending orders purged on fuse trip

    # Next UTC day resets daily fuse
    day2_ms = day1_ms + INTERVAL_MS["1d"]
    eng._update_daily_fuse(day2_ms, 84.0, {"daily_fuse_pct": 15.0})
    assert not eng.daily_fuse_tripped
    assert eng.daily_baseline_equity == 84.0


# ---------------------------------------------------------------------------
# 3. GTX Post-Only, OCO Horse Racing & 4h Expiry Tests
# ---------------------------------------------------------------------------


def test_gtx_rejects_crossing_order() -> None:
    start_ms = 1_760_054_400_000
    # Bar 0 opens at 100.0 -> a LONG limit at 101.0 would cross the book and must be GTX-rejected
    kl1h = [[start_ms, 100.0, 102.0, 99.0, 101.0, 1000.0, start_ms + INTERVAL_MS["1h"] - 1]]
    ser = SymbolSeries("SOLUSDT", {"1h": kl1h}, DEFAULT_SYMBOL_RULES["SOLUSDT"])
    ds = HistoricalDataset({"SOLUSDT": ser})
    eng = ReplayEngine(ds, ReplayConfig(timeframe="1h"))

    eng.pending_orders["ORD_GTX"] = PendingOrder(
        order_id="ORD_GTX",
        symbol="SOLUSDT",
        bucket="CRYPTO_ALT",
        direction="LONG",
        is_gold=False,
        limit_price=101.0,  # >= bar open (100.0) -> GTX reject!
        stop_loss=96.0,
        qty=1.0,
        planned_risk_usdt=4.0,
        origin_tp1=109.0,
        origin_tp2=115.0,
        atr_1h=2.0,
        adx_4h=25.0,
        macro_regime=None,
        nearest_wall_price=None,
        wall_buffer_px=None,
        readiness_score=7.0,
        created_at_ms=start_ms - 1800_000,
        active_from_ms=start_ms,
        expires_at_ms=start_ms + ORDER_TTL_MS,
    )
    eng._step_pending_orders(start_ms, start_ms + INTERVAL_MS["1h"] - 1)
    assert eng.gtx_rejects == 1
    assert len(eng.positions) == 0
    assert len(eng.pending_orders) == 0


def test_oco_fills_one_and_cancels_sibling() -> None:
    start_ms = 1_760_054_400_000
    close_ms = start_ms + INTERVAL_MS["1h"] - 1
    # Both SOL and BNB dip and touch their passive limit orders; SOL is closer to open -> SOL fills, BNB cancelled
    sol_bar = [[start_ms, 100.0, 101.0, 98.5, 99.5, 1000.0, close_ms]]
    bnb_bar = [[start_ms, 100.0, 101.0, 97.0, 99.0, 1000.0, close_ms]]
    ds = HistoricalDataset(
        {
            "SOLUSDT": SymbolSeries("SOLUSDT", {"1h": sol_bar}, DEFAULT_SYMBOL_RULES["SOLUSDT"]),
            "BNBUSDT": SymbolSeries("BNBUSDT", {"1h": bnb_bar}, DEFAULT_SYMBOL_RULES["BNBUSDT"]),
        }
    )
    eng = ReplayEngine(ds, ReplayConfig(timeframe="1h"))

    for oid, sym, lim in (("ORD_A", "SOLUSDT", 99.0), ("ORD_B", "BNBUSDT", 97.5)):
        eng.pending_orders[oid] = PendingOrder(
            order_id=oid,
            symbol=sym,
            bucket="CRYPTO_ALT",
            direction="LONG",
            is_gold=False,
            limit_price=lim,
            stop_loss=lim - 3.0,
            qty=0.5,
            planned_risk_usdt=1.6,
            origin_tp1=lim + 6.0,
            origin_tp2=lim + 10.0,
            atr_1h=2.0,
            adx_4h=25.0,
            macro_regime=None,
            nearest_wall_price=None,
            wall_buffer_px=None,
            readiness_score=7.5,
            created_at_ms=start_ms - 1800_000,
            active_from_ms=start_ms,
            expires_at_ms=start_ms + ORDER_TTL_MS,
            oco_group_id="OCO_00001",
        )

    # OCO pair should reserve only 1 regular slot!
    st_before = eng._slot_and_risk_state()
    assert st_before["reg_unbe_slots"] == 1

    eng._step_pending_orders(start_ms, close_ms)
    assert eng.oco_fills == 1
    assert len(eng.positions) == 1
    assert "SOLUSDT:LONG" in eng.positions
    assert len(eng.pending_orders) == 0  # BNB sibling cancelled immediately


def test_4h_order_expiry_on_pulse() -> None:
    ds = _make_trending_dataset(["BTCUSDT", "SOLUSDT"])
    eng = ReplayEngine(ds, ReplayConfig(timeframe="1h"))
    t0 = int(ds.get("SOLUSDT").raw_klines("1h")[60][6])

    eng.pending_orders["ORD_OLD"] = PendingOrder(
        order_id="ORD_OLD",
        symbol="SOLUSDT",
        bucket="CRYPTO_ALT",
        direction="LONG",
        is_gold=False,
        limit_price=80.0,
        stop_loss=76.0,
        qty=1.0,
        planned_risk_usdt=4.0,
        origin_tp1=88.0,
        origin_tp2=94.0,
        atr_1h=2.0,
        adx_4h=25.0,
        macro_regime=None,
        nearest_wall_price=None,
        wall_buffer_px=None,
        readiness_score=7.0,
        created_at_ms=t0 - 5 * 3600_000,
        active_from_ms=t0 - 5 * 3600_000,
        expires_at_ms=t0 - 1 * 3600_000,
    )
    eng._audit_pending_orders_on_pulse(t0, {"session_ctx": {}})
    assert eng.expired_cancels == 1
    assert len(eng.pending_orders) == 0


# ---------------------------------------------------------------------------
# 4. M2_Champ 4-Stage Monotonic State Machine & Exact Fee Accounting
# ---------------------------------------------------------------------------


def test_m2_champ_4stage_monotonic_and_fee_accounting() -> None:
    start_ms = 1_760_054_400_000
    step = INTERVAL_MS["1h"]
    # Build synthetic 1h bars:
    # Bar 0..19: warmup around 100.0 with ~1.5 ATR
    bars: list[list[Any]] = []
    for i in range(20):
        ot = start_ms + i * step
        bars.append([ot, 100.0, 100.8, 99.3, 100.0, 1000.0, ot + step - 1])

    # Controlled price trajectory after entry at 100.0, SL=97.0 (unit_r=3.0, atr=1.5):
    # Bar 20: close=103.8 (+1.27R >= half_risk 1.2R=103.6) -> INIT -> HALF_RISK
    # Bar 21: close=105.0 (+1.67R >= be 1.5R=104.5) -> HALF_RISK -> BE
    # Bar 22: high=106.5 (hits trim_price=106.0 -> TP1 30% Maker trim!), close=109.5 -> BE -> CHANDELIER
    # Bar 23: close=114.0 (new peak -> Chandelier ratchets up!)
    # Bar 24: low=102.0 -> hits Chandelier SL -> closes runner!
    traj = [
        (100.5, 104.0, 100.2, 103.8),
        (103.8, 105.2, 103.5, 105.0),
        (105.0, 109.8, 104.8, 109.5),
        (109.5, 114.5, 109.2, 114.0),
        (114.0, 114.2, 102.0, 103.0),
    ]
    for j, (o, h, l, c) in enumerate(traj, start=20):
        ot = start_ms + j * step
        bars.append([ot, o, h, l, c, 1000.0, ot + step - 1])

    ser = SymbolSeries("SOLUSDT", {"1h": bars}, DEFAULT_SYMBOL_RULES["SOLUSDT"])
    ds = HistoricalDataset({"SOLUSDT": ser})
    eng = ReplayEngine(ds, ReplayConfig(timeframe="1h", initial_equity=100.0))

    entry_ms = int(bars[19][6])
    po = PendingOrder(
        order_id="ORD_M2",
        symbol="SOLUSDT",
        bucket="CRYPTO_ALT",
        direction="LONG",
        is_gold=False,
        limit_price=100.0,
        stop_loss=97.0,
        qty=1.0,  # 100U notional -> >= 2x min_leg so 2-leg TP1 trim is active!
        planned_risk_usdt=3.17,
        origin_tp1=106.0,
        origin_tp2=110.5,
        atr_1h=1.5,
        adx_4h=30.0,  # TREND regime
        macro_regime=None,
        nearest_wall_price=None,
        wall_buffer_px=None,
        readiness_score=8.0,
        created_at_ms=entry_ms,
        active_from_ms=entry_ms,
        expires_at_ms=entry_ms + ORDER_TTL_MS,
    )
    pos = eng._open_position_from_order(po, fill_time_ms=entry_ms)
    assert pos.policy.stage == "INIT"
    assert pos.trim_qty > 0.0

    # Bar 20: INIT -> HALF_RISK
    eng._step_open_positions(int(bars[20][0]), int(bars[20][6]))
    assert pos.policy.stage == "HALF_RISK"
    assert pos.policy.current_sl > 97.0

    # Bar 21: HALF_RISK -> BE
    eng._step_open_positions(int(bars[21][0]), int(bars[21][6]))
    assert pos.policy.stage == "BE"
    assert pos.policy.current_sl > 100.0
    assert pos.is_be_locked

    # Bar 22: TP1 Maker trim filled + BE -> CHANDELIER
    eng._step_open_positions(int(bars[22][0]), int(bars[22][6]))
    assert pos.policy.trim_filled is True
    assert pos.policy.stage == "CHANDELIER"
    sl_after_22 = pos.policy.current_sl

    # Bar 23: Chandelier ratchets higher
    eng._step_open_positions(int(bars[23][0]), int(bars[23][6]))
    assert pos.policy.current_sl > sl_after_22

    # Bar 24: Chandelier SL hit -> closed cleanly
    eng._step_open_positions(int(bars[24][0]), int(bars[24][6]))
    assert len(eng.positions) == 0
    assert len(eng.closed_trades) == 1
    tr = eng.closed_trades[0]
    assert tr.exit_reason == "SL_CHANDELIER"
    assert tr.trim_filled is True
    assert tr.net_pnl_usdt > 0.0
    assert tr.fees_usdt > 0.0
    # Exact cash accounting conservation: balance == initial_equity + sum(net_pnl_usdt)
    assert abs(eng.balance - (100.0 + tr.net_pnl_usdt)) < 1e-3


# ---------------------------------------------------------------------------
# 5. Blind Dataset Export Zero-Leakage Audit
# ---------------------------------------------------------------------------


def test_blind_cases_strictly_separate_from_ground_truth(tmp_path: Path) -> None:
    ds = _make_trending_dataset(["BTCUSDT", "ETHUSDT", "SOLUSDT", "XAUUSDT"], n_1h=90)
    ds.data_dir = tmp_path
    cfg = ReplayConfig(
        mode="A_PURE_BASE",
        timeframe="15m",
        pulse_interval_ms=1800_000,
        order_delay_ms=900_000,
        warmup_bars=240,
        capture_blind_candidates=True,
    )
    eng = ReplayEngine(ds, cfg)
    eng.run()

    out = export_blind_test_dataset(ds, eng.blind_snapshots, target_count=10, data_dir=tmp_path)
    cases_path = tmp_path / "replay" / "replay_blind_cases.json"
    gt_path = tmp_path / "replay" / "replay_blind_ground_truth.json"
    assert Path(out["cases_path"]) == cases_path
    assert Path(out["ground_truth_path"]) == gt_path
    cases_obj = json.loads(cases_path.read_text(encoding="utf-8"))
    gt_obj = json.loads(gt_path.read_text(encoding="utf-8"))

    forbidden_future_keys = {"exit_price", "r_multiple", "mfe_r", "mae_r", "filled", "outcome", "exit_reason"}
    for case in cases_obj["cases"]:
        assert forbidden_future_keys.isdisjoint(set(case.keys()))
        assert case["case_id"] in gt_obj["ground_truth"]


def test_replay_cache_prefers_replay_subdir_and_falls_back_to_legacy_root(tmp_path: Path) -> None:
    start_ms = 1_760_054_400_000
    legacy_payload = {
        "version": 1,
        "fetched_at_utc": "2026-12-24T00:00:00Z",
        "rules": {"SOLUSDT": [0.01, 0.01, 0.01, 5.0]},
        "symbols": {
            "SOLUSDT": {
                "1h": _make_klines(start_ms, "1h", [100.0, 101.0]),
            }
        },
    }
    (tmp_path / "replay_hist_cache.json").write_text(json.dumps(legacy_payload), encoding="utf-8")

    # Fallback to legacy root when data/replay/ does not exist yet
    ds_legacy = fetch_or_load_replay_dataset(["SOLUSDT"], data_dir=tmp_path, max_cache_age_hours=9999.0)
    assert ds_legacy.fetched_at_utc == "2026-12-24T00:00:00Z"
    assert ds_legacy.get("SOLUSDT").raw_klines("1h")[-1][4] == 101.0

    # Prefer data/replay/ once present
    replay_dir = tmp_path / "replay"
    replay_dir.mkdir(parents=True, exist_ok=True)
    new_payload = {
        "version": 1,
        "fetched_at_utc": "2026-12-25T00:00:00Z",
        "rules": {"SOLUSDT": [0.01, 0.01, 0.01, 5.0]},
        "symbols": {
            "SOLUSDT": {
                "1h": _make_klines(start_ms, "1h", [200.0, 205.0]),
            }
        },
    }
    (replay_dir / "replay_hist_cache.json").write_text(json.dumps(new_payload), encoding="utf-8")
    ds_new = fetch_or_load_replay_dataset(["SOLUSDT"], data_dir=tmp_path, max_cache_age_hours=9999.0)
    assert ds_new.fetched_at_utc == "2026-12-25T00:00:00Z"
    assert ds_new.get("SOLUSDT").raw_klines("1h")[-1][4] == 205.0
