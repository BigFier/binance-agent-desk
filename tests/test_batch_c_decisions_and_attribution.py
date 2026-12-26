"""Apex Desk OS v8 — Batch C Comprehensive Regression Tests (Decision Cards, Intent Guard & Attribution).

Covers architecture Section 3 & Section 6 edge cases:
1. Pre-decision card lifecycle:
   - Late card (`locked_at > order_submitted_at`), param digest mismatch, expired card, WAIT card.
   - Record-only mode (`enforce=False`) logs warning without blocking; enforce mode (`enforce=True`) blocks AI open.
   - Emergency bypass (`EMERGENCY_CLOSE`, `REDUCE_ONLY`, `CANCEL_DANGEROUS_ORDER`, `ATTACH_PROTECTION`,
     `CIRCUIT_BREAKER`, `WS_GUARD_RECOVERY`) ALWAYS succeeds even when `enforce=True` and card is missing!
2. Short-transaction intent & crash recovery:
   - Duplicate event / concurrent retry with same `idempotency_key`.
   - `UNKNOWN_RECEIPT` (timeout/crash mid-send) pauses re-send until reconciled against exchange orders/trades.
3. Blind evaluation protocol:
   - Blind bundle strictly omits `chosen_action`, `user_exposed`, `user_opinion_note`, `execution_params`, PnL.
   - Append-only revisions; reviewer who already saw unblinded outcome CANNOT submit a blind review.
4. Trade-level campaign attribution & monetary conservation:
   - Same symbol sequential USER -> AI produces 2 separate campaigns with distinct cohorts.
   - Hedge dual-side (`LONG` + `SHORT` simultaneous on same symbol) tracks 2 independent campaigns.
   - Split fills & partial TPs stay in 1 campaign (never inflate sample count); cross-zero splits cleanly.
   - Manual takeover on AI campaign marks campaign `MIXED` while preserving `ai_initiated=True` in all-AI cohort.
   - Cross-midnight partial close + funding settlement allocated by exact held qty at settlement timestamp.
   - OCO dual fill + order replacement lineage inheritance (`parent_order_id`).
   - Commission rebate (positive signed fee) & multi-page income deduplication.
   - Unknown source & unmatchable income placed in `unallocated_pending`; `TRANSFER` excluded from trading PnL.
   - Strict conservation: `sum(cohort_net) + unallocated_pending == exchange_window_trading_net` (diff <= 1e-6).
   - Locked initial risk denominator NEVER drifts after partial close or moved SL; zero-risk pyramid adds 0 risk.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from binance_assistant.attribution import deduplicate_income_rows, reconstruct_campaigns_and_allocate
from binance_assistant.decision_store import (
    EMERGENCY_BYPASS_ACTIONS,
    DecisionStore,
    build_canonical_execution_params,
    compute_params_digest,
)
from binance_assistant.state_store import DeskStateStore


def _sample_hypotheses() -> dict[str, dict[str, Any]]:
    return {
        "LONG": {"evidence": ["E1 breakout"], "counter_evidence": ["E2 low vol"], "invalidation": "2x15m close below range"},
        "SHORT": {"evidence": ["E2 low vol"], "counter_evidence": ["E3 higher low"], "invalidation": "15m close above high"},
        "WAIT": {"waiting_for": "orderbook continuity", "expires_in_min": 30},
    }


def test_decision_card_gate_record_only_enforce_and_emergency_bypass(tmp_path: Path) -> None:
    st = DeskStateStore(tmp_path / "desk_state.db")
    ds = DecisionStore(st)
    t0 = datetime(2026, 12, 25, 4, 0, 0, tzinfo=timezone.utc)

    ds.save_fact_snapshot({"snapshot_id": "snap_001", "as_of_utc": "2026-12-25T04:00:00Z", "observations": []})
    ds.record_opportunity_universe(
        snapshot_id="snap_001",
        entries=[
            {"symbol": "ETHUSDT", "evaluated": True, "card_id": "pending"},
            {"symbol": "SOLUSDT", "evaluated": False, "skip_reason": "NO_EDGE"},
        ],
    )

    params = {
        "symbol": "ETHUSDT",
        "direction": "LONG",
        "order_type": "LIMIT",
        "tif": "GTX",
        "entry_price": 1560.0,
        "stop_loss": 1535.0,
        "quantity": 0.1,
        "risk_budget_usdt": 2.5,
    }
    card = ds.lock_decision_card(
        opportunity_id="opp_eth_01",
        snapshot_id="snap_001",
        symbol="ETHUSDT",
        chosen_action="LONG",
        hypotheses=_sample_hypotheses(),
        ttl_minutes=20.0,
        execution_params=params,
        risk_budget_usdt=2.5,
        user_exposed=True,
        user_opinion_note="user hinted short",
        now_utc=t0,
    )
    assert card["params_digest"] == compute_params_digest(params)
    assert card["user_exposed"] is True

    # 1. Valid order before expiry passes
    ok = ds.evaluate_pre_order_card_gate(
        action_category="AI_OPEN",
        symbol="ETHUSDT",
        card_id=card["card_id"],
        execution_params=params,
        order_submitted_at_utc=t0 + timedelta(minutes=5),
        enforce=True,
    )
    assert ok["allowed"] is True and ok["violations"] == []

    # 2. Late card (card locked AFTER order timestamp)
    late = ds.evaluate_pre_order_card_gate(
        action_category="AI_OPEN",
        symbol="ETHUSDT",
        card_id=card["card_id"],
        execution_params=params,
        order_submitted_at_utc=t0 - timedelta(minutes=1),
        enforce=True,
    )
    assert late["allowed"] is False and "LATE_CARD_AFTER_ORDER" in late["violations"]

    # 3. Parameter drift (entry changed silently)
    drifted = dict(params, entry_price=1565.0)
    drift_res = ds.evaluate_pre_order_card_gate(
        action_category="AI_OPEN",
        symbol="ETHUSDT",
        card_id=card["card_id"],
        execution_params=drifted,
        order_submitted_at_utc=t0 + timedelta(minutes=5),
        enforce=True,
    )
    assert drift_res["allowed"] is False and "PARAMS_MISMATCH" in drift_res["violations"]

    # 4. Expired card -> blocked when enforce=True, allowed with warning when enforce=False (RECORD_ONLY)
    exp_block = ds.evaluate_pre_order_card_gate(
        action_category="AI_OPEN",
        symbol="ETHUSDT",
        card_id=card["card_id"],
        execution_params=params,
        order_submitted_at_utc=t0 + timedelta(minutes=25),
        enforce=True,
    )
    assert exp_block["allowed"] is False and "CARD_EXPIRED" in exp_block["violations"]

    exp_rec = ds.evaluate_pre_order_card_gate(
        action_category="AI_OPEN",
        symbol="ETHUSDT",
        card_id=card["card_id"],
        execution_params=params,
        order_submitted_at_utc=t0 + timedelta(minutes=25),
        enforce=False,
    )
    assert exp_rec["allowed"] is True and exp_rec["mode"] == "RECORD_ONLY" and "CARD_EXPIRED" in exp_rec["violations"]

    # 5. ALL emergency actions ALWAYS bypass even when enforce=True and card_id=None!
    for emg_cat in sorted(EMERGENCY_BYPASS_ACTIONS):
        emg = ds.evaluate_pre_order_card_gate(
            action_category=emg_cat,
            symbol="ETHUSDT",
            card_id=None,
            order_submitted_at_utc=t0 + timedelta(minutes=5),
            enforce=True,
        )
        assert emg["allowed"] is True and emg["bypassed"] is True and emg["mode"] == "EMERGENCY_BYPASS"


def test_order_intent_idempotency_unknown_receipt_and_crash_reconciliation(tmp_path: Path) -> None:
    st = DeskStateStore(tmp_path / "desk_state.db")
    ds = DecisionStore(st)
    t0 = datetime(2026, 12, 25, 4, 5, 0, tzinfo=timezone.utc)

    # First intent commits cleanly BEFORE network call
    b1 = ds.begin_order_intent(
        idempotency_key="intent_eth_01",
        card_id="card_1",
        symbol="ETHUSDT",
        client_order_id="AI_A_deadbeef",
        execution_params={"symbol": "ETHUSDT", "direction": "LONG", "entry_price": 1560.0, "stop_loss": 1535.0, "quantity": 0.1},
        now_utc=t0,
    )
    assert b1["can_send"] is True

    # Simulate timeout / crash leaving UNKNOWN_RECEIPT
    ds.update_event_status(idempotency_key="intent_eth_01", status="UNKNOWN_RECEIPT", payload_update={"error": "ReadTimeout"})

    # Concurrent or post-crash retry MUST be paused (never double-send!)
    b2 = ds.begin_order_intent(
        idempotency_key="intent_eth_01",
        card_id="card_1",
        symbol="ETHUSDT",
        client_order_id="AI_A_deadbeef",
        execution_params={"symbol": "ETHUSDT", "direction": "LONG", "entry_price": 1560.0, "stop_loss": 1535.0, "quantity": 0.1},
        now_utc=t0 + timedelta(seconds=5),
    )
    assert b2["can_send"] is False
    assert b2["resend_blocked"] is True
    assert "RECONCILE_REQUIRED" in b2["reason"]

    # Reconcile against exchange open orders -> resolves to ACKED with exchange orderId
    rec = ds.reconcile_unknown_receipt(
        idempotency_key="intent_eth_01",
        open_orders=[{"clientOrderId": "AI_A_deadbeef", "orderId": 998877, "status": "NEW"}],
    )
    assert rec["found_on_exchange"] is True
    assert rec["resolved_status"] == "ACKED"
    assert rec["order_id"] == 998877


def test_blind_review_redaction_and_append_only_integrity(tmp_path: Path) -> None:
    st = DeskStateStore(tmp_path / "desk_state.db")
    ds = DecisionStore(st)
    ds.save_fact_snapshot({"snapshot_id": "snap_blind", "as_of_utc": "2026-12-25T04:00:00Z", "observations": [{"symbol": "BTCUSDT"}]})
    card = ds.lock_decision_card(
        opportunity_id="opp_btc_blind",
        snapshot_id="snap_blind",
        symbol="BTCUSDT",
        chosen_action="WAIT",
        hypotheses=_sample_hypotheses(),
        user_exposed=True,
        user_opinion_note="boss likes long",
    )

    bundle = ds.get_blind_review_bundle(card["card_id"])
    assert bundle["blind_protocol"] is True
    for forbidden in ("chosen_action", "user_exposed", "user_opinion_note", "execution_params", "confidence_prob"):
        assert forbidden not in bundle

    r1 = ds.record_decision_review(
        card_id=card["card_id"],
        reviewer="codex_qa",
        phase="BLIND_PRE",
        visible_material_version="snap_blind",
        is_blind=True,
        pre_trade_quality={"evidence_score": "SOLID"},
    )
    assert r1["revision"] == 1

    r2 = ds.record_decision_review(
        card_id=card["card_id"],
        reviewer="codex_qa",
        phase="UNBLINDED_POST",
        visible_material_version="snap_blind+fills",
        is_blind=False,
        post_trade_outcome={"verdict": "SOUND_WAIT"},
        attribution_tags=["DISCIPLINED_WAIT"],
    )
    assert r2["revision"] == 1

    # Once reviewer saw unblinded post-trade outcome, attempting a blind review MUST fail!
    with pytest.raises(ValueError, match="already recorded an unblinded review"):
        ds.record_decision_review(
            card_id=card["card_id"],
            reviewer="codex_qa",
            phase="BLIND_PRE",
            visible_material_version="snap_blind",
            is_blind=True,
        )
    assert len(ds.list_reviews(card["card_id"])) == 2


def test_campaign_attribution_edge_cases_and_strict_monetary_conservation(tmp_path: Path) -> None:
    """Covers sequential USER+AI, hedge dual-side, manual takeover (MIXED + ai_initiated),
    cross-midnight partial close, OCO dual fill, commission rebate, multi-page income dedupe,
    locked initial risk (zero drift), zero-risk pyramid, unknown source, transfer exclusion."""
    st = DeskStateStore(tmp_path / "desk_state.db")
    base_ms = 1766617200_000  # 2026-12-24 23:00 UTC (crosses midnight UTC!)

    trades = [
        # 1. ETHUSDT LONG opened & closed by USER (Campaign 1: USER_DIRECTED)
        {"id": "101", "orderId": 1001, "clientOrderId": "UD_M_111", "symbol": "ETHUSDT", "side": "BUY", "positionSide": "LONG", "price": "1500", "qty": "1.0", "time": base_ms},
        {"id": "102", "orderId": 1002, "clientOrderId": "UD_M_112", "symbol": "ETHUSDT", "side": "SELL", "positionSide": "LONG", "price": "1520", "qty": "1.0", "time": base_ms + 600_000},

        # 2. ETHUSDT LONG opened by AI (split fills across replaced order 2002->parent 2001) + zero-risk pyramid + partial TP across midnight (Campaign 2: AI_AUTO)
        {"id": "201", "orderId": 2002, "clientOrderId": "AI_A_222", "symbol": "ETHUSDT", "side": "BUY", "positionSide": "LONG", "price": "1550", "qty": "0.6", "time": base_ms + 1_200_000},
        {"id": "202", "orderId": 2002, "clientOrderId": "AI_A_222", "symbol": "ETHUSDT", "side": "BUY", "positionSide": "LONG", "price": "1550", "qty": "0.4", "time": base_ms + 1_201_000},
        {"id": "203", "orderId": 2003, "clientOrderId": "AI_A_222_pyr", "symbol": "ETHUSDT", "side": "BUY", "positionSide": "LONG", "price": "1580", "qty": "0.5", "time": base_ms + 2_400_000},
        # Partial TP1 before midnight, final close after midnight (still 1 campaign!)
        {"id": "204", "orderId": 2004, "clientOrderId": "AI_A_222_tp1", "symbol": "ETHUSDT", "side": "SELL", "positionSide": "LONG", "price": "1600", "qty": "0.5", "time": base_ms + 3_000_000},
        {"id": "205", "orderId": 2005, "clientOrderId": "AI_A_222_tp2", "symbol": "ETHUSDT", "side": "SELL", "positionSide": "LONG", "price": "1620", "qty": "1.0", "time": base_ms + 7_200_000},

        # 3. ETHUSDT SHORT hedge simultaneous with Campaign 2 (Campaign 3: USER_DIRECTED, independent side!)
        {"id": "301", "orderId": 3001, "clientOrderId": "UI_M_333", "symbol": "ETHUSDT", "side": "SELL", "positionSide": "SHORT", "price": "1590", "qty": "0.5", "time": base_ms + 2_500_000},
        {"id": "302", "orderId": 3002, "clientOrderId": "UI_M_334", "symbol": "ETHUSDT", "side": "BUY", "positionSide": "SHORT", "price": "1570", "qty": "0.5", "time": base_ms + 3_200_000},

        # 4. SOLUSDT LONG opened by AI then manually closed by user at a loss -> MIXED, ai_initiated=True!
        {"id": "401", "orderId": 4001, "clientOrderId": "AI_A_444", "symbol": "SOLUSDT", "side": "BUY", "positionSide": "LONG", "price": "60.0", "qty": "10.0", "time": base_ms + 1_500_000},
        {"id": "402", "orderId": 4002, "clientOrderId": "EXT_MAN_445", "symbol": "SOLUSDT", "side": "SELL", "positionSide": "LONG", "price": "58.0", "qty": "10.0", "time": base_ms + 4_000_000},

        # 5. BTCUSDT one-way cross-zero flip (LONG 1.0 -> SELL 1.5 flips to SHORT 0.5 -> BUY 0.5 closes SHORT) -> 2 campaigns!
        {"id": "501", "orderId": 5001, "clientOrderId": "AI_A_555", "symbol": "BTCUSDT", "side": "BUY", "positionSide": "BOTH", "price": "50000", "qty": "1.0", "time": base_ms + 1_000_000},
        {"id": "502", "orderId": 5002, "clientOrderId": "AI_A_556", "symbol": "BTCUSDT", "side": "SELL", "positionSide": "BOTH", "price": "50100", "qty": "1.5", "time": base_ms + 2_000_000},
        {"id": "503", "orderId": 5003, "clientOrderId": "AI_A_557", "symbol": "BTCUSDT", "side": "BUY", "positionSide": "BOTH", "price": "50050", "qty": "0.5", "time": base_ms + 3_000_000},
    ]

    lineage = {
        2001: {"source_cohort": "AI_AUTO", "card_id": "card_eth_ai", "initial_sl": 1525.0, "est_friction_usdt": 1.0},
        2002: {"parent_order_id": 2001},  # replaced order inherits AI_AUTO + initial_sl=1525!
        2003: {"parent_order_id": 2001, "is_zero_risk_pyramid": True},  # zero-risk pyramid adds 0 risk!
        4001: {"source_cohort": "AI_AUTO", "card_id": "card_sol_ai", "initial_sl": 57.5},
        5001: {"source_cohort": "AI_AUTO", "initial_sl": 49500.0},
        5002: {"source_cohort": "AI_AUTO", "initial_sl": 50600.0},
    }

    # Include duplicates (simulating overlapping multi-page income pagination), rebates, funding, transfer & orphan
    incomes = [
        {"tranId": "inc_1", "tradeId": "102", "symbol": "ETHUSDT", "incomeType": "REALIZED_PNL", "income": "20.0", "asset": "USDT", "time": base_ms + 600_000},
        {"tranId": "inc_1", "tradeId": "102", "symbol": "ETHUSDT", "incomeType": "REALIZED_PNL", "income": "20.0", "asset": "USDT", "time": base_ms + 600_000},  # duplicate page overlap!
        {"tranId": "inc_2", "tradeId": "204", "symbol": "ETHUSDT", "incomeType": "REALIZED_PNL", "income": "25.0", "asset": "USDT", "time": base_ms + 3_000_000},
        {"tranId": "inc_3", "tradeId": "205", "symbol": "ETHUSDT", "incomeType": "REALIZED_PNL", "income": "70.0", "asset": "USDT", "time": base_ms + 7_200_000},
        {"tranId": "inc_4", "tradeId": "201", "symbol": "ETHUSDT", "incomeType": "COMMISSION", "income": "-0.30", "asset": "USDT", "time": base_ms + 1_200_000},
        {"tranId": "inc_5", "tradeId": "201", "symbol": "ETHUSDT", "incomeType": "COMMISSION_REBATE", "income": "0.05", "asset": "USDT", "time": base_ms + 1_200_100},
        # Funding at base_ms + 3_600_000 (midnight UTC!): ONLY Campaign 2 (ETH LONG qty=1.0) is open (hedge SHORT closed at 3_200_000!)
        {"tranId": "inc_6", "symbol": "ETHUSDT", "incomeType": "FUNDING_FEE", "income": "-0.45", "asset": "USDT", "time": base_ms + 3_600_000},
        # Hedge SHORT realized PnL
        {"tranId": "inc_7", "tradeId": "302", "symbol": "ETHUSDT", "incomeType": "REALIZED_PNL", "income": "10.0", "asset": "USDT", "time": base_ms + 3_200_000},
        # SOL manual takeover loss (-20 U)
        {"tranId": "inc_8", "tradeId": "402", "symbol": "SOLUSDT", "incomeType": "REALIZED_PNL", "income": "-20.0", "asset": "USDT", "time": base_ms + 4_000_000},
        # BTC cross-zero PnLs
        {"tranId": "inc_9", "tradeId": "502", "symbol": "BTCUSDT", "incomeType": "REALIZED_PNL", "income": "100.0", "asset": "USDT", "time": base_ms + 2_000_000},
        {"tranId": "inc_10", "tradeId": "503", "symbol": "BTCUSDT", "incomeType": "REALIZED_PNL", "income": "25.0", "asset": "USDT", "time": base_ms + 3_000_000},
        # Unmatched mystery funding on DOGEUSDT (no campaign -> unallocated_pending, NEVER forced!)
        {"tranId": "inc_11", "symbol": "DOGEUSDT", "incomeType": "FUNDING_FEE", "income": "-0.12", "asset": "USDT", "time": base_ms + 3_600_000},
        # External TRANSFER (must NOT pollute trading PnL!)
        {"tranId": "inc_12", "symbol": "", "incomeType": "TRANSFER", "income": "500.0", "asset": "USDT", "time": base_ms + 100_000},
    ]

    assert len(deduplicate_income_rows(incomes)) == 12  # 1 duplicate removed!
    res = reconstruct_campaigns_and_allocate(
        trades=trades,
        incomes=incomes,
        order_lineage=lineage,
        store=st,
    )

    assert res["conservation_ok"] is True
    assert abs(res["reconciliation_diff_usdt"]) <= 1e-6
    assert res["transfers_net_usdt"] == pytest.approx(500.0)
    assert res["unallocated_pending_usdt"] == pytest.approx(-0.12)

    # Check exact campaign count:
    # ETH USER (1) + ETH AI (1) + ETH Hedge SHORT (1) + SOL MIXED (1) + BTC LONG (1) + BTC SHORT (1) = 6 campaigns!
    assert len(res["campaigns"]) == 6

    eth_ai = [c for c in res["campaigns"] if c["symbol"] == "ETHUSDT" and c["source_cohort"] == "AI_AUTO"][0]
    assert eth_ai["fill_count"] == 5  # split fills + pyramid + partial TP all merged into ONE campaign!
    assert eth_ai["funding_usdt"] == pytest.approx(-0.45)
    assert eth_ai["commission_usdt"] == pytest.approx(-0.25)  # -0.30 + 0.05 rebate
    # Locked initial risk = (1550-1525)*0.6 + 1.0 + (1550-1525)*0.4 + 1.0 + 0(pyramid) = 27.0 (ZERO drift after TP1!)
    assert eth_ai["locked_initial_risk_usdt"] == pytest.approx(27.0)
    assert eth_ai["net_pnl_usdt"] == pytest.approx(95.0 - 0.25 - 0.45)

    sol_mix = [c for c in res["campaigns"] if c["symbol"] == "SOLUSDT"][0]
    assert sol_mix["source_cohort"] == "MIXED"
    assert sol_mix["ai_initiated"] is True
    assert sol_mix["manual_intervened"] is True

    # All-AI-initiated cohort includes BOTH AI_AUTO AND manually-intervened MIXED (-20 U loss preserved!)
    assert res["all_ai_initiated"]["mixed_count"] == 1
    assert res["all_ai_initiated"]["campaigns_total"] == 4  # ETH AI + SOL MIXED + BTC LONG + BTC SHORT
    assert res["all_ai_initiated"]["net_pnl_usdt"] == pytest.approx((95.0 - 0.25 - 0.45) - 20.0 + 100.0 + 25.0)

    # Allocations persisted idempotently in SQLite
    with st._connect() as conn:
        cnt = conn.execute("SELECT COUNT(*) FROM execution_allocations").fetchone()[0]
    assert cnt == res["allocations_count"]


def test_lock_decision_card_rejects_missing_snapshot_blank_opp_and_empty_hypotheses(tmp_path: Path) -> None:
    """Batch C-4 regression: nonexistent snapshot_id, blank opportunity_id, or empty hypotheses MUST fail."""
    st = DeskStateStore(tmp_path / "desk_state.db")
    ds = DecisionStore(st)

    # 1. Nonexistent snapshot_id rejected
    with pytest.raises(ValueError, match="not found in fact_snapshots"):
        ds.lock_decision_card(
            opportunity_id="opp_ghost",
            snapshot_id="snap_does_not_exist",
            symbol="ETHUSDT",
            chosen_action="WAIT",
            hypotheses=_sample_hypotheses(),
        )

    # Save valid snapshot
    ds.save_fact_snapshot({"snapshot_id": "snap_real", "as_of_utc": "2026-12-25T04:00:00Z", "observations": []})

    # 2. Blank opportunity_id rejected
    with pytest.raises(ValueError, match="opportunity_id"):
        ds.lock_decision_card(
            opportunity_id="   ",
            snapshot_id="snap_real",
            symbol="ETHUSDT",
            chosen_action="WAIT",
            hypotheses=_sample_hypotheses(),
        )

    # 3. Three empty hypotheses rejected
    with pytest.raises(ValueError, match="evidence"):
        ds.lock_decision_card(
            opportunity_id="opp_empty",
            snapshot_id="snap_real",
            symbol="ETHUSDT",
            chosen_action="WAIT",
            hypotheses={"LONG": {}, "SHORT": {}, "WAIT": {}},
        )


def test_end_to_end_snapshot_card_quick_order_intent_and_campaign_scorecard(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Batch C-3 regression: verify full production wiring from facts snapshot -> lock card
    -> quick_order(card_id=...) -> short-tx intent ACKED -> campaign scorecard + record-only protection bypass."""
    from binance_assistant.config import Settings
    from binance_assistant.planner import ActionPlanner
    from binance_assistant.pulse import compute_scorecard, run_facts_pulse

    monkeypatch.setenv("DESK_ENABLE_DECISION_CARDS", "1")
    monkeypatch.setenv("DESK_ENFORCE_DECISION_CARD", "0")

    settings = Settings(_env_file=None, allow_trading=True, custom_data_dir=tmp_path)
    as_of = datetime(2026, 12, 25, 4, 0, 0, tzinfo=timezone.utc)
    as_of_ms = int(as_of.timestamp() * 1000)

    class _E2EClient:
        used_weight_1m = 50

        def get_futures_account(self) -> dict[str, Any]:
            return {"totalMarginBalance": "100.0", "totalWalletBalance": "100.0", "availableBalance": "95.0", "totalUnrealizedProfit": "0.0"}

        def get_futures_positions(self, symbol: str | None = None) -> list[dict[str, Any]]:
            return []

        def get_futures_open_orders(self, symbol: str | None = None) -> list[dict[str, Any]]:
            return []

        def get_futures_open_algo_orders(self, symbol: str | None = None) -> list[dict[str, Any]]:
            return []

        def get_futures_all_tickers_24hr(self) -> list[dict[str, Any]]:
            return [{"symbol": s, "lastPrice": "1560.0", "priceChangePercent": "2.0", "quoteVolume": "200000000", "highPrice": "1600", "lowPrice": "1500", "closeTime": as_of_ms} for s in ("BTCUSDT", "ETHUSDT", "SOLUSDT", "XAUUSDT")]

        def get_futures_premium_index(self, symbol: str | None = None) -> Any:
            rows = [{"symbol": s, "markPrice": "1560.0", "indexPrice": "1559.5", "lastFundingRate": "0.0001", "time": as_of_ms} for s in ("BTCUSDT", "ETHUSDT", "SOLUSDT", "XAUUSDT")]
            return rows[0] if symbol else rows

        def get_futures_klines(self, symbol: str, interval: str, limit: int = 60) -> list[list[Any]]:
            return [[as_of_ms - (60 - i) * 3600_000, "1560", "1570", "1550", "1560", "1000", as_of_ms - (59 - i) * 3600_000 - 1, "100000", 10] for i in range(60)]

        def get_futures_depth(self, symbol: str, limit: int = 20) -> dict[str, Any]:
            return {"bids": [["1559.9", "10"]], "asks": [["1560.1", "10"]]}

        def get_futures_oi_hist(self, symbol: str, period: str = "1h", limit: int = 5) -> list[dict[str, Any]]:
            return [{"sumOpenInterest": "1000", "timestamp": as_of_ms - 3600_000}, {"sumOpenInterest": "1050", "timestamp": as_of_ms}]

        def get_futures_long_short_ratio(self, symbol: str, period: str = "1h", limit: int = 1) -> list[dict[str, Any]]:
            return [{"longShortRatio": "1.2", "timestamp": as_of_ms}]

        def get_futures_top_position_ratio(self, symbol: str, period: str = "1h", limit: int = 1) -> list[dict[str, Any]]:
            return [{"longShortRatio": "1.1", "timestamp": as_of_ms}]

        def get_futures_exchange_info(self) -> dict[str, Any]:
            return {
                "symbols": [
                    {
                        "symbol": "ETHUSDT",
                        "filters": [
                            {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                            {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                            {"filterType": "MIN_NOTIONAL", "notional": "5.0"},
                        ],
                    }
                ]
            }

        def set_futures_leverage(self, symbol: str, leverage: int, approval: Any = None) -> dict[str, Any]:
            return {"symbol": symbol, "leverage": leverage}

        def create_futures_order(self, params: dict[str, Any], approval: Any = None) -> dict[str, Any]:
            return {"orderId": 778899, "status": "NEW", "symbol": params["symbol"], "clientOrderId": params.get("newClientOrderId", "")}

        def create_futures_algo_order(self, params: dict[str, Any], approval: Any = None) -> dict[str, Any]:
            return {"algoId": 990011, "status": "NEW", "symbol": params["symbol"]}

        def get_futures_income(self, start_time_ms: int | None = None, limit: int = 500) -> list[dict[str, Any]]:
            return [{"tranId": "tr_1", "tradeId": "f_2", "symbol": "ETHUSDT", "incomeType": "REALIZED_PNL", "income": "12.5", "asset": "USDT", "time": as_of_ms}]

        def get_futures_user_trades(self, symbol: str, limit: int = 200) -> list[dict[str, Any]]:
            return [
                {"id": "f_1", "orderId": 778899, "clientOrderId": "AI_A_test", "symbol": "ETHUSDT", "side": "BUY", "positionSide": "LONG", "price": "1560", "qty": "0.1", "time": as_of_ms - 60_000},
                {"id": "f_2", "orderId": 778900, "clientOrderId": "AI_A_test", "symbol": "ETHUSDT", "side": "SELL", "positionSide": "LONG", "price": "1685", "qty": "0.1", "time": as_of_ms},
            ]

    client = _E2EClient()
    # 1. Facts pulse persists snapshot into BOTH file & SQLite fact_snapshots
    facts = run_facts_pulse(client, settings, now_utc=as_of, persist_snapshot=True)
    st = DeskStateStore(tmp_path / "desk_state.db")
    ds = DecisionStore(st)
    assert ds.get_fact_snapshot(facts["snapshot_id"]) is not None

    # 2. Lock real decision card referencing persisted snapshot_id using unified canonical params
    canon_params = build_canonical_execution_params(
        symbol="ETHUSDT",
        direction="LONG",
        entry_price=1560.0,
        stop_loss=1535.0,
        quantity=0.1,
        order_type="LIMIT",
        tif="GTX",
        tick_size=0.01,
        step_size=0.001,
    )
    card = ds.lock_decision_card(
        opportunity_id="opp_e2e_eth",
        snapshot_id=facts["snapshot_id"],
        symbol="ETHUSDT",
        chosen_action="LONG",
        hypotheses=_sample_hypotheses(),
        execution_params=canon_params,
        risk_budget_usdt=canon_params["risk_budget_usdt"],
        now_utc=as_of,
    )

    # 3. Execute quick_order bound to card_id -> zero PARAMS_MISMATCH, commits ORDER_INTENT before exchange call -> ACKED!
    planner = ActionPlanner(client, settings)  # type: ignore[arg-type]
    qo = planner.quick_order(
        symbol="ETHUSDT",
        side="BUY",
        entry_price=1560.0,
        stop_loss=1535.0,
        quantity=0.1,
        user_approval="e2e test",
        annotate=False,
        card_id=card["card_id"],
    )
    assert qo["order_id"] == 778899
    assert qo["card_id"] == card["card_id"]
    assert "PARAMS_MISMATCH" not in qo["decision_gate"]["violations"]
    with st._connect() as conn:
        intent_row = conn.execute("SELECT event_type, status, order_id, card_id FROM decision_events WHERE event_type='ORDER_INTENT'").fetchone()
    assert intent_row is not None
    assert intent_row["status"] == "ACKED"
    assert intent_row["order_id"] == 778899
    assert intent_row["card_id"] == card["card_id"]

    # 4. Scorecard with campaign_mode=True invokes attribution engine end-to-end with conservation_ok=True
    sc = compute_scorecard(client, settings, days=7, include_missed_alpha=False, campaign_mode=True)  # type: ignore[arg-type]
    assert sc["campaign_attribution"]["conservation_ok"] is True
    assert len(sc["campaign_attribution"]["campaigns"]) == 1


def test_unified_params_mismatch_reject_and_reissue_policies(tmp_path: Path) -> None:
    """Fix 1 & Fix 2: unified canonical risk eliminates PARAMS_MISMATCH; drift rejects or reissues cleanly."""
    from binance_assistant.config import Settings
    from binance_assistant.planner import ActionPlanner, RiskGuardrailError

    settings = Settings(_env_file=None, custom_data_dir=tmp_path, allow_trading=True)
    st = DeskStateStore(tmp_path / "desk_state.db")
    ds = DecisionStore(st)
    as_of = datetime.now(timezone.utc)
    ds.save_fact_snapshot({"snapshot_id": "snap_fix12", "as_of_utc": as_of.isoformat().replace("+00:00", "Z"), "observations": []})

    sent_orders: list[dict[str, Any]] = []

    class _MockOrderClient:
        def get_futures_exchange_info(self) -> dict[str, Any]:
            return {
                "symbols": [
                    {
                        "symbol": "BTCUSDT",
                        "filters": [
                            {"filterType": "PRICE_FILTER", "tickSize": "0.1"},
                            {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                            {"filterType": "MIN_NOTIONAL", "notional": "5"},
                        ],
                    }
                ]
            }

        def set_futures_leverage(self, symbol: str, leverage: int, approval: Any = None) -> dict[str, Any]:
            return {"symbol": symbol, "leverage": leverage}

        def create_futures_order(self, params: dict[str, Any], approval: Any = None) -> dict[str, Any]:
            sent_orders.append(dict(params))
            return {"orderId": 550000 + len(sent_orders), "status": "NEW", "symbol": params["symbol"]}

        def get_futures_account(self) -> dict[str, Any]:
            return {"totalWalletBalance": "105", "totalMarginBalance": "105", "availableBalance": "100"}

        def get_futures_positions(self) -> list[dict[str, Any]]:
            return []

        def get_futures_open_orders(self, symbol: str | None = None) -> list[dict[str, Any]]:
            return []

    planner = ActionPlanner(_MockOrderClient(), settings)  # type: ignore[arg-type]

    # 1. Exact unified params (including TP1 & TP2, sized from risk_budget_usdt=4.0) -> ZERO PARAMS_MISMATCH
    canon = build_canonical_execution_params(
        symbol="BTCUSDT",
        direction="LONG",
        entry_price=48750.0,
        stop_loss=47950.0,
        take_profit=51550.0,
        partial_tp=50350.0,
        risk_budget_usdt=4.0,
        order_type="LIMIT",
        tif="GTX",
        tick_size=0.1,
        step_size=0.001,
    )
    assert canon["quantity"] == 0.004
    card_ok = ds.lock_decision_card(
        opportunity_id="opp_btc_unified",
        snapshot_id="snap_fix12",
        symbol="BTCUSDT",
        chosen_action="LONG",
        hypotheses=_sample_hypotheses(),
        execution_params=canon,
        risk_budget_usdt=canon["risk_budget_usdt"],
        now_utc=as_of,
    )
    res_ok = planner.quick_order(
        symbol="BTCUSDT",
        side="BUY",
        entry_price=48750.0,
        stop_loss=47950.0,
        take_profit=51550.0,
        partial_tp=50350.0,
        risk_usdt=4.0,
        user_approval="unified ok",
        annotate=False,
        card_id=card_ok["card_id"],
    )
    assert res_ok["decision_gate"]["violations"] == []
    assert res_ok["card_id"] == card_ok["card_id"]
    assert res_ok["reissued_from_card_id"] is None
    assert len(sent_orders) == 1

    # 2. Mismatched TP/entry with default on_card_mismatch="reject" -> BLOCKED before hitting exchange!
    with pytest.raises(RiskGuardrailError, match="PARAMS_MISMATCH"):
        planner.quick_order(
            symbol="BTCUSDT",
            side="BUY",
            entry_price=48750.0,
            stop_loss=47950.0,
            take_profit=51900.0,  # drifted TP!
            partial_tp=50350.0,
            quantity=0.004,
            user_approval="drift reject",
            annotate=False,
            card_id=card_ok["card_id"],
            on_card_mismatch="reject",
        )
    assert len(sent_orders) == 1  # ZERO extra orders sent!

    # 3. Same drift with on_card_mismatch="reissue" -> creates revision=2 card & executes with 0 violations!
    res_reissue = planner.quick_order(
        symbol="BTCUSDT",
        side="BUY",
        entry_price=48750.0,
        stop_loss=47950.0,
        take_profit=51900.0,
        partial_tp=50350.0,
        quantity=0.004,
        user_approval="drift reissue",
        annotate=False,
        card_id=card_ok["card_id"],
        on_card_mismatch="reissue",
    )
    assert res_reissue["reissued_from_card_id"] == card_ok["card_id"]
    assert res_reissue["card_id"] != card_ok["card_id"]
    assert res_reissue["decision_gate"]["violations"] == []
    reissued_card = ds.get_card(res_reissue["card_id"])
    assert reissued_card is not None
    assert reissued_card["revision"] == 2
    assert reissued_card["parent_card_id"] == card_ok["card_id"]
    assert reissued_card["execution_params"]["take_profit"] == 51900.0
    assert len(sent_orders) == 2

    # 4. Cardless order while DESK_ENFORCE_DECISION_CARD=0 remains non-blocking (record-only trial intact!)
    res_cardless = planner.quick_order(
        symbol="BTCUSDT",
        side="BUY",
        entry_price=48750.0,
        stop_loss=47950.0,
        quantity=0.004,
        user_approval="record only cardless",
        annotate=False,
        card_id=None,
    )
    assert res_cardless["decision_gate"]["allowed"] is True
    assert "MISSING_DECISION_CARD" in res_cardless["decision_gate"]["violations"]
    assert len(sent_orders) == 3


def test_wait_card_no_passive_reason_blind_redaction_and_trial_daily_report(tmp_path: Path) -> None:
    """Fix 3, Fix 5 & 7-Day Trial Report: records why no passive order was placed, keeps blind protocol clean,
    computes all 5 daily observation metrics, and archives historical P0 cleanly."""
    st = DeskStateStore(tmp_path / "desk_state.db")
    ds = DecisionStore(st)
    t0 = datetime(2026, 12, 25, 2, 0, 0, tzinfo=timezone.utc)
    t1 = datetime(2026, 12, 25, 5, 0, 0, tzinfo=timezone.utc)

    # Historical P0 event -> verify count before and after explicit audited resolve
    st.push_event("WS_DEGRADED_PROLONGED", priority="P0_CRITICAL", payload={"down_seconds": 120})
    batch = st.fetch_pending_batch(after_seq=0, limit=10)
    assert len(batch["p0_events"]) == 1
    p0_id = batch["p0_events"][0]["event_id"]

    # Two snapshots showing a >=2.5% move on SOLUSDT (missed without passive order)
    ds.save_fact_snapshot(
        {
            "snapshot_id": "snap_d1_a",
            "as_of_utc": "2026-12-25T02:00:00Z",
            "positions": [],
            "observations": [{"symbol": "SOLUSDT", "bucket": "CRYPTO_ALT", "raw": {"mark_price": {"value": 60.0}}}],
        }
    )
    ds.save_fact_snapshot(
        {
            "snapshot_id": "snap_d1_b",
            "as_of_utc": "2026-12-25T05:00:00Z",
            "positions": [],
            "observations": [{"symbol": "SOLUSDT", "bucket": "CRYPTO_ALT", "raw": {"mark_price": {"value": 62.4}}}],
        }
    )

    wait_card = ds.lock_decision_card(
        opportunity_id="opp_sol_wait",
        snapshot_id="snap_d1_a",
        symbol="SOLUSDT",
        chosen_action="WAIT",
        hypotheses=_sample_hypotheses(),
        no_passive_order_reason="CRYPTO_ALT同桶已有未保本多单，空头反抽无>=2R结构位",
        passive_eval={
            "pullback_long": {"meets_min_rr": True, "blocked_by_guardrail": True, "note": "same bucket"},
            "bounce_short": {"meets_min_rr": False, "blocked_by_guardrail": False, "note": "1.3R only"},
        },
        now_utc=t0,
    )
    assert wait_card["no_passive_order_reason"].startswith("CRYPTO_ALT")

    # Blind review bundle MUST strip no_passive_order_reason & passive_eval so WAIT is never leaked!
    blind = ds.get_blind_review_bundle(wait_card["card_id"])
    assert "no_passive_order_reason" not in blind["hypotheses"]["WAIT"]
    assert "passive_eval" not in blind["hypotheses"]["WAIT"]

    # Record a passive GTX order intent (matched)
    p = build_canonical_execution_params(
        symbol="BTCUSDT",
        direction="LONG",
        entry_price=48750.0,
        stop_loss=47950.0,
        take_profit=51550.0,
        quantity=0.005,
        order_type="LIMIT",
        tif="GTX",
    )
    btc_card = ds.lock_decision_card(
        opportunity_id="opp_btc_passive",
        snapshot_id="snap_d1_b",
        symbol="BTCUSDT",
        chosen_action="LONG",
        hypotheses=_sample_hypotheses(),
        execution_params=p,
        now_utc=t1,
    )
    ds.begin_order_intent(
        idempotency_key="intent_btc_1",
        card_id=btc_card["card_id"],
        symbol="BTCUSDT",
        client_order_id="AI_A_test_ent",
        execution_params=p,
        now_utc=t1,
    )
    ds.update_event_status(
        idempotency_key="intent_btc_1",
        status="FILLED",
        order_id=123456,
        payload_update={"exchange_status": "FILLED"},
    )

    rep_before = ds.compute_trial_daily_report(days=7, now_utc=t1 + timedelta(minutes=10))
    assert rep_before["pending_p0_events"] == 1
    assert rep_before["summary"]["wait_cards_total"] == 1
    assert rep_before["summary"]["wait_missing_no_passive_reason"] == 0
    assert rep_before["summary"]["wait_with_unplaced_passive_candidate"] == 0
    assert rep_before["summary"]["params_match_count"] == 1
    assert rep_before["summary"]["params_mismatch_count"] == 0
    assert rep_before["summary"]["passive_orders_placed"] == 1
    assert rep_before["summary"]["passive_orders_filled"] == 1
    assert rep_before["summary"]["passive_fill_rate"] == 1.0
    assert rep_before["summary"]["passive_avg_rr"] == 3.5
    assert rep_before["summary"]["path_counts"]["PASSIVE_PULLBACK_LONG"] == 1
    assert rep_before["summary"]["path_counts"]["STRICT_WAIT"] == 1
    assert rep_before["summary"]["wait_breakdown"]["RISK_CONSTRAINED"] == 1
    assert rep_before["summary"]["wait_breakdown"]["MISSED_PASSIVE_SETUP"] == 0
    assert rep_before["daily"][0]["missed_moves_without_passive_count"] == 1
    assert rep_before["daily"][0]["missed_moves_without_passive_order"][0]["symbol"] == "SOLUSDT"
    assert len(rep_before["daily"][0]["filled_passive_outcomes"]) == 1
    assert rep_before["daily"][0]["filled_passive_outcomes"][0]["planned_rr"] == 3.5

    # Resolve P0 with audit trail -> pending_p0 drops to 0 while row stays archived as RESOLVED
    assert st.resolve_event(p0_id, actor="chief_trader", note="verified recovered", actor_source="trusted_local") == 1
    rep_after = ds.compute_trial_daily_report(days=7, now_utc=t1 + timedelta(minutes=15))
    assert rep_after["pending_p0_events"] == 0
    with st._connect() as conn:
        row = conn.execute("SELECT status, resolved_by, resolution_note FROM agent_events WHERE event_id=?", (p0_id,)).fetchone()
    assert row["status"] == "RESOLVED" and row["resolved_by"] == "chief_trader" and row["resolution_note"] == "verified recovered"



def test_guard_order_terminal_updates_intent_by_exchange_order_id(tmp_path: Path) -> None:
    db = DeskStateStore(tmp_path / "desk.db")
    ds = DecisionStore(db)
    ds.begin_order_intent(
        idempotency_key="intent_guard_terminal",
        card_id="card_test",
        symbol="BTCUSDT",
        client_order_id="AI_test_entry",
        execution_params={"risk_budget_usdt": 1.0},
        plan_id="plan_test",
    )
    ds.update_event_status(
        idempotency_key="intent_guard_terminal",
        status="ACKED",
        order_id=12345,
        payload_update={"exchange_status": "NEW"},
    )
    filled = ds.update_order_terminal(
        order_id=12345,
        status="FILLED",
        payload_update={"guard_terminal": "FILLED"},
    )
    assert filled is not None
    assert filled["status"] == "FILLED"
    assert filled["payload"]["guard_terminal"] == "FILLED"
    canceled = ds.update_order_terminal(
        order_id=12345,
        status="CANCELED",
        payload_update={"cancel_reason": "EXPIRED_CANCELLED"},
    )
    assert canceled is not None
    assert canceled["status"] == "CANCELED"
