"""Apex Desk OS v8 — Batch B Comprehensive Regression Tests (Facts Layer & Read-Only Research).

Covers architecture design requirements (Section 2 & Section 6):
1. Symmetry invariants: reversing all 24h change & funding signs, scrambling legacy scores,
   and shuffling input order MUST yield identical selected symbols and alphabetical order.
2. Zero scoring/directional leakage across JSON, Markdown, and boot DNA.
3. P0 Data Semantics: unclosed kline (`is_closed=False`), missing mark_price (never replaced
   with kline close), macro error (`ERROR`, never `OPEN_SKY`), upper wall present + lower
   wall `NONE_IN_WINDOW`, missing funding (`None`, never `0.0`), missing anchor ticker still
   emits row + `data_gaps`.
4. Dual-view single-snapshot sharing without duplicate account/position/scan calls.
5. Read-only research tools (`structure`, `flow`, `scenario`, `evidence`):
   - Write-blocking spy proves ZERO trading/order/annotation/guard writes.
   - Historical `as_of_utc` marks orderbook `MISSING` (`HISTORICAL_ORDERBOOK_NOT_RECONSTRUCTABLE`).
   - `scenario` is symmetric for LONG/SHORT and never fabricates expected value (`None`).
   - `evidence` redacts credentials and marks third-party TG as `THIRD_PARTY_UNTRUSTED`.
   - Budget / exchange weight guard cleanly returns partial results without raising.
"""

from __future__ import annotations

import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from binance_assistant.config import Settings
from binance_assistant.facts import (
    FORBIDDEN_FACT_KEYS,
    build_symbol_observation,
    format_facts_report,
    persist_fact_snapshot,
    select_fact_universe,
)
from binance_assistant.pulse import (
    build_boot_dna,
    format_boot_dna,
    run_facts_pulse,
    run_pulse_dual_view,
)
from binance_assistant.research import (
    ResearchBudget,
    research_evidence,
    research_flow,
    research_scenario,
    research_structure,
)


def _make_klines(
    base_px: float,
    count: int = 60,
    *,
    interval_ms: int = 3600_000,
    end_ms: int = 1766640000_000,
    last_bar_unclosed: bool = False,
) -> list[list[Any]]:
    rows = []
    start_ms = end_ms - count * interval_ms
    for i in range(count):
        o_ms = start_ms + i * interval_ms
        c_ms = o_ms + interval_ms - 1
        if last_bar_unclosed and i == count - 1:
            c_ms = end_ms + interval_ms // 2
        px = base_px * (1.0 + 0.001 * ((i % 7) - 3))
        rows.append([o_ms, str(px), str(px * 1.005), str(px * 0.995), str(px), "1000", c_ms, "100000", 50])
    return rows


class _FakeReadOnlyClient:
    """Strict read-only mock client that raises AssertionError on ANY write method."""

    def __init__(self, *, as_of_ms: int, used_weight_1m: int = 120, fail_macro_sym: str | None = None, unclosed_1h: bool = False) -> None:
        self.as_of_ms = as_of_ms
        self.used_weight_1m = used_weight_1m
        self.fail_macro_sym = fail_macro_sym
        self.unclosed_1h = unclosed_1h
        self.call_counts: dict[str, int] = {}

    def _bump(self, name: str) -> None:
        self.call_counts[name] = self.call_counts.get(name, 0) + 1

    # Explicitly forbid ANY trading write calls
    def place_futures_order(self, *args: Any, **kwargs: Any) -> Any:
        raise AssertionError("WRITE_FORBIDDEN: place_futures_order called")

    def place_futures_algo_order(self, *args: Any, **kwargs: Any) -> Any:
        raise AssertionError("WRITE_FORBIDDEN: place_futures_algo_order called")

    def cancel_futures_order(self, *args: Any, **kwargs: Any) -> Any:
        raise AssertionError("WRITE_FORBIDDEN: cancel_futures_order called")

    def cancel_futures_algo_order(self, *args: Any, **kwargs: Any) -> Any:
        raise AssertionError("WRITE_FORBIDDEN: cancel_futures_algo_order called")

    def get_futures_account(self) -> dict[str, Any]:
        self._bump("get_futures_account")
        return {
            "totalMarginBalance": "100.94",
            "totalWalletBalance": "100.50",
            "availableBalance": "98.56",
        }

    def get_futures_positions(self) -> list[dict[str, Any]]:
        self._bump("get_futures_positions")
        return [
            {
                "symbol": "ENAUSDT",
                "positionAmt": "693",
                "entryPrice": "0.13118",
                "markPrice": "0.1282",
                "unRealizedProfit": "-2.07",
                "positionSide": "LONG",
            }
        ]

    def get_futures_open_orders(self) -> list[dict[str, Any]]:
        self._bump("get_futures_open_orders")
        return []

    def get_futures_open_algo_orders(self, symbol: str | None = None) -> list[dict[str, Any]]:
        self._bump("get_futures_open_algo_orders")
        if symbol == "ENAUSDT":
            return [
                {
                    "symbol": "ENAUSDT",
                    "orderType": "STOP_MARKET",
                    "side": "SELL",
                    "positionSide": "LONG",
                    "triggerPrice": "0.1255",
                    "closePosition": True,
                }
            ]
        return []

    def get_futures_exchange_info(self) -> dict[str, Any]:
        self._bump("get_futures_exchange_info")
        syms = ["BTCUSDT", "ETHUSDT", "SOLUSDT", "XAUUSDT", "ENAUSDT", "AAVEUSDT", "LINKUSDT", "DOGEUSDT", "SUIUSDT", "AVAXUSDT"]
        return {
            "symbols": [
                {"symbol": s, "status": "TRADING", "contractType": "PERPETUAL", "quoteAsset": "USDT"}
                for s in syms
            ]
        }

    def get_futures_all_tickers_24hr(self) -> list[dict[str, Any]]:
        self._bump("get_futures_all_tickers_24hr")
        rows = [
            ("BTCUSDT", 50000.0, 2.5, 900_000_000.0),
            ("ETHUSDT", 1574.0, -3.2, 600_000_000.0),
            ("SOLUSDT", 60.5, 5.1, 450_000_000.0),
            ("XAUUSDT", 3630.0, 0.4, 220_000_000.0),
            ("ENAUSDT", 0.1282, -4.1, 180_000_000.0),
            ("AAVEUSDT", 145.0, 9.4, 150_000_000.0),
            ("LINKUSDT", 14.2, -8.8, 140_000_000.0),
            ("DOGEUSDT", 0.12, 1.1, 320_000_000.0),
            ("SUIUSDT", 1.85, -1.3, 110_000_000.0),
            ("AVAXUSDT", 22.4, 0.7, 95_000_000.0),
        ]
        return [
            {
                "symbol": s,
                "lastPrice": str(p),
                "priceChangePercent": str(c),
                "quoteVolume": str(v),
                "highPrice": str(p * 1.03),
                "lowPrice": str(p * 0.97),
                "closeTime": self.as_of_ms - 1000,
            }
            for s, p, c, v in rows
        ]

    def get_futures_premium_index(self, symbol: str | None = None) -> Any:
        self._bump("get_futures_premium_index")
        data = {
            "BTCUSDT": ("50005.0", "50000.0", "0.0001"),
            "ETHUSDT": ("1574.5", "1574.0", "-0.0002"),
            "SOLUSDT": ("60.52", "60.50", "0.0006"),
            "XAUUSDT": ("3631.0", "3630.0", "0.00005"),
            "ENAUSDT": ("0.1282", "0.1281", "0.0001"),
            "AAVEUSDT": ("145.1", "145.0", "0.0008"),
            "LINKUSDT": ("14.19", "14.20", "-0.0007"),
            "DOGEUSDT": ("0.1201", "0.1200", "0.0001"),
            "SUIUSDT": ("1.851", "1.850", "-0.0001"),
            "AVAXUSDT": ("22.41", "22.40", "0.0000"),
        }
        rows = [
            {"symbol": s, "markPrice": mp, "indexPrice": ip, "lastFundingRate": fr, "time": self.as_of_ms - 500}
            for s, (mp, ip, fr) in data.items()
        ]
        if symbol:
            return [r for r in rows if r["symbol"] == symbol][0]
        return rows

    def get_futures_klines(self, symbol: str, interval: str, limit: int = 60) -> list[list[Any]]:
        self._bump("get_futures_klines")
        if self.fail_macro_sym == symbol and interval == "1d":
            raise TimeoutError("macro 1d query timeout")
        base_map = {"BTCUSDT": 50000.0, "ETHUSDT": 1574.0, "SOLUSDT": 60.5, "XAUUSDT": 3630.0, "ENAUSDT": 0.1282}
        iv_ms = {"15m": 900_000, "1h": 3600_000, "4h": 14400_000, "1d": 86400_000}.get(interval, 3600_000)
        return _make_klines(
            base_map.get(symbol, 100.0),
            count=min(limit, 60),
            interval_ms=iv_ms,
            end_ms=self.as_of_ms,
            last_bar_unclosed=(self.unclosed_1h and interval == "1h"),
        )

    def get_futures_depth(self, symbol: str, limit: int = 20) -> dict[str, Any]:
        self._bump("get_futures_depth")
        return {
            "bids": [["100.0", "50.0"], ["99.9", "120.0"]],
            "asks": [["100.1", "40.0"], ["100.2", "150.0"]],
        }

    def get_futures_oi_hist(self, symbol: str, period: str = "1h", limit: int = 5) -> list[dict[str, Any]]:
        self._bump("get_futures_oi_hist")
        return [
            {"sumOpenInterest": str(1000 + i * 25), "timestamp": self.as_of_ms - (limit - i) * 3600_000}
            for i in range(limit)
        ]

    def get_futures_long_short_ratio(self, symbol: str, period: str = "1h", limit: int = 1) -> list[dict[str, Any]]:
        self._bump("get_futures_long_short_ratio")
        return [{"longShortRatio": "1.45", "timestamp": self.as_of_ms - 60_000}]

    def get_futures_top_position_ratio(self, symbol: str, period: str = "1h", limit: int = 1) -> list[dict[str, Any]]:
        self._bump("get_futures_top_position_ratio")
        return [{"longShortRatio": "1.12", "timestamp": self.as_of_ms - 60_000}]


def _collect_keys_recursive(obj: Any) -> set[str]:
    found: set[str] = set()
    if isinstance(obj, dict):
        for k, v in obj.items():
            found.add(str(k))
            found |= _collect_keys_recursive(v)
    elif isinstance(obj, list):
        for item in obj:
            found |= _collect_keys_recursive(item)
    return found


def test_select_fact_universe_strict_symmetry_sign_flip_score_scramble_and_shuffle() -> None:
    """Reversing signs, scrambling legacy scores, and shuffling input order MUST select identical symbols."""
    as_of = datetime(2026, 12, 25, 4, 0, 0, tzinfo=timezone.utc)
    universe = [
        {"symbol": "BTCUSDT", "last_trade_price": 50000.0, "quote_volume_24h": 9e8, "raw_change_24h_pct": 2.1, "funding_rate": 0.0001, "clean_score": 9.9, "readiness_score": 10.0},
        {"symbol": "ETHUSDT", "last_trade_price": 1574.0, "quote_volume_24h": 6e8, "raw_change_24h_pct": -3.2, "funding_rate": -0.0002, "clean_score": 1.0, "readiness_score": 1.0},
        {"symbol": "SOLUSDT", "last_trade_price": 60.5, "quote_volume_24h": 4.5e8, "raw_change_24h_pct": 5.4, "funding_rate": 0.0006, "clean_score": 8.0, "readiness_score": 7.5},
        {"symbol": "XAUUSDT", "last_trade_price": 3630.0, "quote_volume_24h": 2.2e8, "raw_change_24h_pct": 0.4, "funding_rate": 0.00005, "clean_score": 2.0, "readiness_score": 2.0},
        {"symbol": "ALPHAUSDT", "last_trade_price": 10.0, "quote_volume_24h": 1.5e8, "raw_change_24h_pct": 12.5, "funding_rate": 0.0009, "clean_score": 9.5, "readiness_score": 9.0},
        {"symbol": "BETAUSDT", "last_trade_price": 20.0, "quote_volume_24h": 1.4e8, "raw_change_24h_pct": -11.3, "funding_rate": -0.0008, "clean_score": 0.5, "readiness_score": 0.5},
        {"symbol": "GAMMAUSDT", "last_trade_price": 5.0, "quote_volume_24h": 3.5e8, "raw_change_24h_pct": 1.0, "funding_rate": 0.00005, "clean_score": 4.0, "readiness_score": 4.0},
        {"symbol": "DELTAUSDT", "last_trade_price": 3.0, "quote_volume_24h": 8.0e7, "raw_change_24h_pct": -0.5, "funding_rate": -0.0007, "clean_score": 3.0, "readiness_score": 3.0},
        {"symbol": "EPSILONUSDT", "last_trade_price": 2.0, "quote_volume_24h": 7.0e7, "raw_change_24h_pct": 0.8, "funding_rate": 0.00001, "clean_score": 2.0, "readiness_score": 2.0},
        {"symbol": "ZETAUSDT", "last_trade_price": 1.5, "quote_volume_24h": 6.5e7, "raw_change_24h_pct": -0.9, "funding_rate": -0.00002, "clean_score": 1.0, "readiness_score": 1.0},
    ]

    sel_orig, cov_orig = select_fact_universe(universe, as_of_utc=as_of, abs_change_k=2, volume_k=2, abs_funding_k=2, random_k=2)

    # Flip ALL price-change signs, ALL funding signs, invert legacy scores, and shuffle row order
    flipped = []
    for row in universe:
        r = dict(row)
        r["raw_change_24h_pct"] = -r["raw_change_24h_pct"]
        r["funding_rate"] = -r["funding_rate"]
        r["clean_score"] = 10.0 - r["clean_score"]
        r["readiness_score"] = 10.0 - r["readiness_score"]
        flipped.append(r)
    rng = random.Random(42)
    rng.shuffle(flipped)

    sel_flip, cov_flip = select_fact_universe(flipped, as_of_utc=as_of, abs_change_k=2, volume_k=2, abs_funding_k=2, random_k=2)

    assert sel_orig == sel_flip
    assert [s for s, _ in sel_orig] == sorted(s for s, _ in sel_orig)
    assert cov_orig["random_seed"] == cov_flip["random_seed"]
    assert cov_orig["eligible_count"] == cov_flip["eligible_count"]


def test_p0_data_semantics_honest_missing_unclosed_error_and_none_in_window() -> None:
    """Verify mark_price is never faked from klines, macro errors emit ERROR (not OPEN_SKY),
    missing funding emits None (not 0.0), and unclosed kline marks is_closed=False."""
    as_of = datetime(2026, 12, 25, 4, 30, 0, tzinfo=timezone.utc)
    as_of_ms = int(as_of.timestamp() * 1000)
    kl1h_unclosed = _make_klines(1574.0, count=25, end_ms=as_of_ms, last_bar_unclosed=True)
    gaps: list[dict[str, Any]] = []

    fake_upper = SimpleNamespace(nearest_wall_price=1620.0, wall_type="4H_EMA200", ema4h_200=1620.0, ema1d_20=1590.0, ema1d_50=1680.0, data_quality="FULL")
    fake_lower_empty = SimpleNamespace(nearest_wall_price=None, wall_type=None, data_quality="FULL")

    obs = build_symbol_observation(
        symbol="ETHUSDT",
        selection_reasons=["FIXED_ANCHOR"],
        meta={"symbol": "ETHUSDT", "mark_price": None, "last_trade_price": None, "raw_change_24h_pct": None, "funding_rate": None},
        sym_bundle={"kl1h": kl1h_unclosed, "kl4h": []},
        macro_up=fake_upper,
        macro_up_error=None,
        macro_dn=fake_lower_empty,
        macro_dn_error=None,
        as_of_utc=as_of,
        data_gaps=gaps,
    )

    assert obs["raw"]["mark_price"]["quality"] == "MISSING"
    assert obs["raw"]["mark_price"]["value"] is None  # NEVER replaced with 1574 kline close!
    assert obs["raw"]["kline_1h_close"]["quality"] == "VALID"
    assert obs["raw"]["kline_1h_close"]["is_closed"] is False
    assert obs["raw"]["change_24h_pct"]["quality"] == "MISSING"
    assert obs["raw"]["change_24h_pct"]["value"] is None  # NEVER faked as 0.0!
    assert obs["raw"]["funding_rate_pct"]["quality"] == "MISSING"
    assert obs["raw"]["funding_rate_pct"]["value"] is None  # NEVER faked as 0.0!
    assert obs["derived"]["upper_structure"]["quality"] == "VALID"
    assert obs["derived"]["upper_structure"]["value"] == 1620.0
    assert obs["derived"]["lower_structure"]["quality"] == "NONE_IN_WINDOW"
    assert obs["derived"]["lower_structure"]["value"] is None
    assert any(g["field"] == "mark_price" for g in gaps)

    # Now test macro query error -> ERROR (never OPEN_SKY)
    gaps_err: list[dict[str, Any]] = []
    obs_err = build_symbol_observation(
        symbol="BTCUSDT",
        selection_reasons=["FIXED_ANCHOR"],
        meta=None,
        sym_bundle={"kl1h": None, "kl4h": None},
        macro_up=None,
        macro_up_error="macro_timeout",
        macro_dn=None,
        macro_dn_error="macro_timeout",
        as_of_utc=as_of,
        data_gaps=gaps_err,
    )
    assert obs_err["symbol"] == "BTCUSDT"  # Anchor row NEVER disappears
    assert obs_err["derived"]["upper_structure"]["quality"] == "ERROR"
    assert obs_err["derived"]["upper_structure"]["value"] is None
    assert obs_err["derived"]["lower_structure"]["quality"] == "ERROR"
    assert any(g["field"] == "upper_structure" and g["quality"] == "ERROR" for g in gaps_err)


def test_dual_view_shares_snapshot_and_facts_has_zero_legacy_leakage(tmp_path: Path) -> None:
    as_of = datetime(2026, 12, 25, 4, 0, 0, tzinfo=timezone.utc)
    client = _FakeReadOnlyClient(as_of_ms=int(as_of.timestamp() * 1000), unclosed_1h=True)
    settings = Settings(_env_file=None, custom_data_dir=tmp_path)

    dual = run_pulse_dual_view(client, settings, now_utc=as_of, persist_snapshot=True)
    facts = dual["facts"]
    legacy = dual["legacy"]

    # Shared snapshot: account/positions/open_orders/tickers/premium fetched ONLY ONCE for both views!
    assert client.call_counts["get_futures_account"] == 1
    assert client.call_counts["get_futures_positions"] == 1
    assert client.call_counts["get_futures_open_orders"] == 1
    assert client.call_counts["get_futures_all_tickers_24hr"] == 1
    assert client.call_counts["get_futures_premium_index"] == 1

    # Strict zero leakage of legacy scoring/direction keys in facts view
    all_keys = _collect_keys_recursive(facts)
    leaked = all_keys & FORBIDDEN_FACT_KEYS
    assert not leaked, f"Legacy keys leaked into facts view: {leaked}"

    # Fixed anchors & active position always present and alphabetically sorted
    obs_syms = [o["symbol"] for o in facts["observations"]]
    assert obs_syms == sorted(obs_syms)
    for req in ("BTCUSDT", "ETHUSDT", "SOLUSDT", "XAUUSDT", "ENAUSDT"):
        assert req in obs_syms

    # Markdown rendering has zero score/crowding-nudge labels
    md = format_facts_report(facts)
    assert "市场客观事实快照" in md
    assert "未收盘" in md
    for banned in ("readiness_score", "拥挤雷达", "深接价", "红牌", "应接多", "主力派发"):
        assert banned not in md

    # Snapshot persisted & queryable via research_evidence
    ev = research_evidence(tmp_path, snapshot_id=facts["snapshot_id"], symbol="BTCUSDT", field_path="raw.mark_price.value")
    assert ev["read_only"] is True
    assert ev["value"] == 50005.0

    # Boot DNA reflects M2_Champ single hard SL & gold dual-slot (no stale trail_activate rule)
    dna = build_boot_dna(settings, pulse_report=legacy)
    boot_md = format_boot_dna(dna)
    assert "M2_Champ" in boot_md
    assert "黄金双槽" in boot_md
    assert "trail_activate" not in boot_md


def test_research_tools_read_only_historical_orderbook_symmetry_and_budget(tmp_path: Path) -> None:
    now_dt = datetime(2026, 12, 25, 4, 0, 0, tzinfo=timezone.utc)
    hist_dt = now_dt - timedelta(hours=6)
    client = _FakeReadOnlyClient(as_of_ms=int(now_dt.timestamp() * 1000))
    settings = Settings(_env_file=None, custom_data_dir=tmp_path)

    # 1. Historical flow query MUST NOT fetch or leak live orderbook depth
    fl_hist = research_flow(client, settings, symbol="ETHUSDT", as_of_utc=hist_dt, now_utc=now_dt)
    assert fl_hist["read_only"] is True
    assert fl_hist["is_historical_query"] is True
    assert fl_hist["flow"]["orderbook_spread_bps"]["quality"] == "MISSING"
    assert fl_hist["flow"]["orderbook_spread_bps"]["reason"] == "HISTORICAL_ORDERBOOK_NOT_RECONSTRUCTABLE"
    assert client.call_counts.get("get_futures_depth", 0) == 0

    # 2. Structure query respects weight reserve budget cleanly without throwing
    heavy_client = _FakeReadOnlyClient(as_of_ms=int(now_dt.timestamp() * 1000), used_weight_1m=1500)
    st_res = research_structure(
        heavy_client,
        settings,
        symbol="BTCUSDT",
        as_of_utc=now_dt,
        budget=ResearchBudget(max_requests=10, weight_reserve_threshold=1400),
    )
    assert st_res["budget"]["exhausted"] is True
    assert "WEIGHT_RESERVE_PROTECTED" in str(st_res["budget"]["exhausted_reason"])
    assert heavy_client.call_counts.get("get_futures_klines", 0) == 0

    # 3. Scenario arithmetic is strictly symmetric for LONG and SHORT and NEVER fabricates EV
    sc_long = research_scenario(
        symbol="ETHUSDT",
        direction="LONG",
        entry_price=2000.0,
        stop_loss=1960.0,
        target_price=2080.0,
        quantity=1.0,
        funding_rate_8h=0.0,
        spread_bps=2.0,
        risk_equity_usdt=100.0,
    )
    sc_short = research_scenario(
        symbol="ETHUSDT",
        direction="SHORT",
        entry_price=2000.0,
        stop_loss=2040.0,
        target_price=1920.0,
        quantity=1.0,
        funding_rate_8h=0.0,
        spread_bps=2.0,
        risk_equity_usdt=100.0,
    )
    assert sc_long["read_only"] is True
    assert sc_long["generates_plan"] is False
    assert sc_long["expected_value_usdt"] is None
    assert sc_short["expected_value_usdt"] is None
    assert sc_long["geometry"]["stop_distance_pct"] == sc_short["geometry"]["stop_distance_pct"]
    assert sc_long["geometry"]["gross_rr"] == sc_short["geometry"]["gross_rr"] == 2.0

    # 4. Evidence redacts credentials and marks external TG intel as untrusted
    dirty_snap = {
        "snapshot_id": "snap_20261225T040000Z_abcdef123456",
        "as_of_utc": "2026-12-25T04:00:00Z",
        "external_intel": {
            "source_tier": "THIRD_PARTY_UNTRUSTED",
            "new_candidates": [{"text_excerpt": "BUY NOW api_key=SUPERSECRET1234567890"}],
        },
        "observations": [],
    }
    persist_fact_snapshot(tmp_path, dirty_snap)
    ev_ext = research_evidence(tmp_path, snapshot_id=dirty_snap["snapshot_id"], field_path="external_intel.new_candidates.0.text_excerpt")
    assert ev_ext["source_tier"] == "THIRD_PARTY_UNTRUSTED"
    assert ev_ext["control_directive_allowed"] is False
    assert "SUPERSECRET" not in str(ev_ext["value"])
    assert "[REDACTED_CREDENTIAL]" in str(ev_ext["value"])


def test_research_structure_60_bars_swing_levels_and_historical_future_invariance(tmp_path: Path) -> None:
    """Batch B-1 & B-2 regression:
    1) 60-bar normal call to research_structure succeeds with detect_swing_levels (zero TypeError).
    2) Historical query at 12:30 MUST strictly exclude 12:00-13:00 bar whose final close is at 13:00;
       perturbing that future bar's close from 100 -> 999 produces BIT-FOR-BIT identical output!
    """
    settings = Settings(_env_file=None, custom_data_dir=tmp_path)
    as_of = datetime(2026, 12, 25, 12, 30, 0, tzinfo=timezone.utc)
    hour_12_open = int(datetime(2026, 12, 25, 12, 0, 0, tzinfo=timezone.utc).timestamp() * 1000)
    hour_12_close = int(datetime(2026, 12, 25, 12, 59, 59, 999000, tzinfo=timezone.utc).timestamp() * 1000)

    def _build_bars(future_bar_close: float) -> list[list[Any]]:
        bars: list[list[Any]] = []
        # 60 closed bars ending at 11:59:59.999 UTC with clear swing peaks/troughs
        for i in range(60):
            o_ms = hour_12_open - (60 - i) * 3600_000
            c_ms = o_ms + 3600_000 - 1
            wave = 100.0 + (8.0 if i % 10 == 5 else (-7.0 if i % 10 == 0 else 0.0))
            bars.append([o_ms, str(wave), str(wave + 2.0), str(wave - 2.0), str(wave), "1000", c_ms, "100000", 50])
        # Append in-progress 12:00-13:00 bar whose final close is formed AFTER 12:30!
        bars.append([hour_12_open, "100.0", str(max(101.0, future_bar_close)), "99.0", str(future_bar_close), "1000", hour_12_close, "100000", 50])
        return bars

    class _HistoricalKlineClient(_FakeReadOnlyClient):
        def __init__(self, future_px: float) -> None:
            super().__init__(as_of_ms=int(as_of.timestamp() * 1000))
            self.future_px = future_px

        def get_futures_klines(self, symbol: str, interval: str, limit: int = 60) -> list[list[Any]]:
            self._bump("get_futures_klines")
            return _build_bars(self.future_px)

    res_100 = research_structure(_HistoricalKlineClient(100.0), settings, symbol="ETHUSDT", intervals=("1h",), as_of_utc=as_of)
    res_999 = research_structure(_HistoricalKlineClient(999.0), settings, symbol="ETHUSDT", intervals=("1h",), as_of_utc=as_of)

    # 1. Normal 60-bar run succeeds and extracts valid swing levels & derived indicators
    tf1 = res_100["timeframes"]["1h"]
    assert tf1["close"]["quality"] == "VALID"
    assert tf1["close"]["is_closed"] is True
    assert tf1["ema20"]["quality"] == "VALID"
    assert tf1["atr14"]["quality"] == "VALID"
    assert len(tf1["swing_highs"]) > 0 or len(tf1["swing_lows"]) > 0
    assert tf1["close"]["excluded_unclosed_bars"] == 1

    # 2. Future price perturbation (100 -> 999) leaves ENTIRE historical output strictly invariant!
    assert res_100["timeframes"]["1h"] == res_999["timeframes"]["1h"]
    assert res_100["walls"] == res_999["walls"]
    assert tf1["close"]["value"] != 999.0
    assert any("UNCLOSED_BAR_EXCLUDED_AT_AS_OF" in str(g.get("reason")) for g in res_100["data_gaps"])

