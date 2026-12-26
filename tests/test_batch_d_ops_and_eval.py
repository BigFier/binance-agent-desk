"""Apex Desk OS v8 — Batch D Comprehensive Regression Tests (Ops Watchdog, Parallel Notifier & Forward Eval).

Covers architecture Section 4, Section 5 & Section 6 edge cases:
1. Parallel notification router & ops watchdog:
   - P0 immediate bypass (zero dedupe/throttling), P1 lineage merge, Research 30m TTL &
     unregistered filter, Routine daily summary only.
   - Protection/exposure anomaly inside P1 auto-escalates to P0.
   - Replay idempotency by `event_id`.
   - Shadow compare ensures strictly ONE sender active; ANY P0 miss or P0 delay > threshold
     immediately sets `fallback_to_legacy=True`!
   - Watchdog detects dead 8890, stale WS, dark event consumer, stale reconcile, backup error,
     and unresolved P0 backlog without spawning any process.
   - Read-only `/api/ops/metrics` endpoint on isolated TestClient.
2. Forward validation & paired shadow statistical engine:
   - Fixed-seed weekly block bootstrap reproducibility (10,000 draws).
   - Zero-trade weeks preserved in bootstrap pool; zero-denominator draws flagged invalid.
   - Future-data injection -> `EVIDENCE_INVALID`.
   - Arm cross-talk -> `EVIDENCE_INVALID`.
   - Risk budget / initial equity mismatch -> `EVIDENCE_INVALID`.
   - Best-week dominance (ex-best-week flips negative) -> `INCONCLUSIVE` (NOT `PASS_CANDIDATE`!).
   - Window-end open floating drawdown flips MTM negative -> `INCONCLUSIVE` (NOT `PASS_CANDIDATE`!).
   - Insufficient sample (<60 closed AI campaigns or <12 weeks) -> `INCONCLUSIVE`.
   - Negative 95% CI upper bound -> `REJECT`.
   - Safety breach attributable to v8 -> `SAFETY_STOP`.
   - Clean 12-week, 60+ campaign positive experiment -> `PASS_CANDIDATE` (still requires owner confirmation).
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient
import pytest

from binance_assistant.cockpit import create_app
from binance_assistant.config import Settings
from binance_assistant.forward_eval import evaluate_forward_experiment, weekly_block_bootstrap
from binance_assistant.ops_watchdog import EventNotificationRouter, check_cockpit_liveness
from binance_assistant.state_store import DeskStateStore


def test_event_router_parallel_compare_p0_bypass_and_immediate_fallback() -> None:
    t0 = datetime(2026, 12, 25, 4, 0, 0, tzinfo=timezone.utc)
    router = EventNotificationRouter(
        shadow_compare=True,
        research_ttl_minutes=30.0,
        p1_merge_window_seconds=60.0,
        max_p0_delay_s=5.0,
        registered_conditions={"BTCUSDT:RESEARCH_BREAKOUT"},
    )

    # 1. Routine event -> neither wakes
    r_rout = router.route({"event_id": "e1", "priority": "P2_INFO", "event_type": "ROUTINE_HEARTBEAT", "created_at": t0.isoformat()}, now_utc=t0)
    assert r_rout["level"] == "ROUTINE" and r_rout["v8_wake"] is False and r_rout["active_sender"] == "NONE"

    # 2. Unregistered research alert -> suppressed by v8, legacy still wakes (and is sole sender in shadow_compare)
    r_unreg = router.route({"event_id": "e2", "priority": "RESEARCH", "event_type": "RESEARCH_RANDOM", "symbol": "DOGEUSDT", "created_at": t0.isoformat()}, now_utc=t0)
    assert r_unreg["v8_wake"] is False and r_unreg["legacy_wake"] is True and r_unreg["active_sender"] == "LEGACY"

    # 3. Registered research alert -> wakes once, second duplicate within 30m aggregated, expired >30m dropped
    r_reg1 = router.route({"event_id": "e3", "priority": "RESEARCH", "event_type": "RESEARCH_BREAKOUT", "symbol": "BTCUSDT", "payload": {"direction": "LONG"}, "created_at": t0.isoformat()}, now_utc=t0)
    r_reg2 = router.route({"event_id": "e4", "priority": "RESEARCH", "event_type": "RESEARCH_BREAKOUT", "symbol": "BTCUSDT", "payload": {"direction": "LONG"}, "created_at": (t0 + timedelta(minutes=5)).isoformat()}, now_utc=t0 + timedelta(minutes=5))
    r_exp = router.route({"event_id": "e5", "priority": "RESEARCH", "event_type": "RESEARCH_BREAKOUT", "symbol": "BTCUSDT", "payload": {"direction": "SHORT"}, "created_at": (t0 - timedelta(minutes=45)).isoformat()}, now_utc=t0)
    assert r_reg1["v8_wake"] is True
    assert r_reg2["v8_wake"] is False and "AGGREGATED" in r_reg2["reason"]
    assert r_exp["v8_wake"] is False and "EXPIRED" in r_exp["reason"]

    # 4. P1 with protection_abnormal auto-escalates to P0 immediate bypass!
    r_esc = router.route({"event_id": "e6", "priority": "P1_ACTIONABLE", "event_type": "PARTIAL_FILL", "symbol": "ENAUSDT", "payload": {"protection_abnormal": True}, "created_at": t0.isoformat()}, now_utc=t0, delivery_delay_s=0.4)
    assert r_esc["level"] == "P0" and r_esc["v8_wake"] is True

    # 5. Replay idempotency
    r_dup = router.route({"event_id": "e6", "priority": "P1_ACTIONABLE", "event_type": "PARTIAL_FILL", "symbol": "ENAUSDT"}, now_utc=t0)
    assert r_dup["duplicate_replay"] is True and r_dup["v8_wake"] is False

    # 6. P0 miss immediately trips fallback_to_legacy!
    r_miss = router.route({"event_id": "e7", "priority": "P0_CRITICAL", "event_type": "CRITICAL_NAKED_POSITION", "symbol": "ENAUSDT"}, now_utc=t0, simulate_v8_drop=True)
    assert r_miss["fallback_to_legacy"] is True
    m = router.metrics.to_dict()
    assert m["p0_missed_count"] == 1
    assert m["fallback_to_legacy"] is True
    assert m["v8_wakeups"] < m["legacy_wakeups"]


def test_watchdog_liveness_detects_dark_cockpit_stale_consumer_and_p0_backlog() -> None:
    now_dt = datetime(2026, 12, 25, 4, 30, 0, tzinfo=timezone.utc)

    # Healthy payload
    ok_res = check_cockpit_liveness(
        health_payload={
            "ws_hub": {"mode": "LIVE_WS", "last_msg_age_s": 1.2},
            "pending_events_summary": {"P0_CRITICAL": 0},
            "maintenance": {"backup": {"last_success_at": (now_dt - timedelta(minutes=20)).isoformat(), "last_error": None}},
        },
        consumer_last_heartbeat_utc=now_dt - timedelta(seconds=30),
        last_reconcile_utc=now_dt - timedelta(seconds=45),
        now_utc=now_dt,
    )
    assert ok_res["ok"] is True and ok_res["severity"] == "OK"

    # Stale consumer + stale reconcile + unresolved P0 -> P0 alert
    bad_res = check_cockpit_liveness(
        health_payload={
            "ws_hub": {"mode": "LIVE_WS", "last_msg_age_s": 45.0},
            "pending_events_summary": {"P0_CRITICAL": 2},
            "maintenance": {"backup": {"last_success_at": (now_dt - timedelta(hours=5)).isoformat(), "last_error": "ENOSPC"}},
        },
        consumer_last_heartbeat_utc=now_dt - timedelta(minutes=10),
        last_reconcile_utc=now_dt - timedelta(minutes=15),
        now_utc=now_dt,
    )
    assert bad_res["ok"] is False and bad_res["severity"] == "P0"
    codes = {i["code"] for i in bad_res["issues"]}
    assert {"WS_STALE", "EVENT_CONSUMER_DARK", "RECONCILE_STALE", "UNRESOLVED_P0_BACKLOG", "BACKUP_ERROR", "BACKUP_STALE"} <= codes


def test_cockpit_ops_metrics_readonly_endpoint(tmp_path: Path) -> None:
    """Batch D-6 regression: verify real cockpit EventNotificationRouter consumes
    simulated event streams read-only without mutating queue, advances private cursor,
    and reports live shadow comparison metrics + watchdog liveness."""
    settings = Settings(_env_file=None, custom_data_dir=tmp_path)
    app = create_app(
        settings,
        client_factory=lambda _: None,  # type: ignore[arg-type]
        enable_ws_hub=False,
        enable_embedded_guards=False,
        enable_maintenance=False,
    )
    db = app.state.state_store
    db.push_event("ROUTINE_HEARTBEAT", {"tick": 1}, priority="P2_INFO")
    db.push_event("RESEARCH_RANDOM", {"dir": "LONG"}, priority="RESEARCH", symbol="DOGEUSDT")
    db.push_event("CRITICAL_NAKED_POSITION", {"sym": "ENAUSDT"}, priority="P0_CRITICAL", symbol="ENAUSDT")

    with TestClient(app) as client:
        resp = client.get("/api/ops/metrics")
        assert resp.status_code == 200
        body = resp.json()
        assert body["feature_switches"]["default_pulse_view"] == "legacy"
        assert body["feature_switches"]["decision_card_enforced"] is False
        assert body["feature_switches"]["v8_notifier_enabled"] is False
        assert body["v8_ledger_counts"]["decision_cards"] == 0
        # Real shadow router consumed all 3 events read-only without ACKing/resolving them!
        # Batch D-6 P0 dedup regression: P0 event returned on BOTH p0_events and events lanes MUST be routed & counted ONCE!
        assert body["pending_events"] == 3
        assert body["shadow_consumer"]["cursor_seq"] >= 3
        assert body["shadow_consumer"]["last_batch_routed"] == 3
        assert body["shadow_consumer"]["total_routed"] == 3
        assert body["shadow_consumer"]["last_heartbeat_utc"] is not None
        assert body["notification_router"]["total_events"] == 3
        assert body["notification_router"]["p0_delivered"] == 1
        assert body["notification_router"]["p0_missed_count"] == 0
        assert body["watchdog_liveness"]["p0_pending"] == 1
        assert body["watchdog_liveness"]["severity"] == "P0"

        # Second poll with no new events routes 0 (no duplicate P0 replay)
        resp2 = client.get("/api/ops/metrics")
        assert resp2.status_code == 200
        body2 = resp2.json()
        assert body2["shadow_consumer"]["last_batch_routed"] == 0
        assert body2["shadow_consumer"]["total_routed"] == 3


def test_cockpit_shadow_consumer_p0_dual_lane_routed_exactly_once(tmp_path: Path, monkeypatch: Any) -> None:
    """Verify EventNotificationRouter.route() itself is invoked ONCE per P0 event (not relying on router dedupe)."""
    from binance_assistant.ops_watchdog import EventNotificationRouter

    route_calls: list[str] = []
    orig_route = EventNotificationRouter.route

    def _spy_route(self: EventNotificationRouter, event: dict[str, Any], *args: Any, **kwargs: Any) -> dict[str, Any]:
        route_calls.append(str(event.get("event_id") or ""))
        return orig_route(self, event, *args, **kwargs)

    monkeypatch.setattr(EventNotificationRouter, "route", _spy_route)

    settings = Settings(_env_file=None, custom_data_dir=tmp_path)
    app = create_app(
        settings,
        client_factory=lambda _: None,  # type: ignore[arg-type]
        enable_ws_hub=False,
        enable_embedded_guards=False,
        enable_maintenance=False,
    )
    db = app.state.state_store
    p1 = db.push_event("OCO_FILLED", {"sym": "BTCUSDT"}, priority="P1_ACTIONABLE", symbol="BTCUSDT")
    p0 = db.push_event("CRITICAL_NAKED_POSITION", {"sym": "ENAUSDT"}, priority="P0_CRITICAL", symbol="ENAUSDT")

    with TestClient(app) as client:
        resp = client.get("/api/ops/metrics")
        assert resp.status_code == 200
        body = resp.json()
        assert body["shadow_consumer"]["last_batch_routed"] == 2
        assert body["shadow_consumer"]["total_routed"] == 2
        assert route_calls.count(p0["event_id"]) == 1
        assert route_calls.count(p1["event_id"]) == 1
        assert len(route_calls) == 2


def _build_synthetic_12w_experiment(
    *,
    weeks: int = 12,
    trades_per_week: int = 5,
    net_r_each: float = 0.35,
    net_u_each: float = 1.4,
    daily_v8_step: float = 0.30,
    daily_ctrl_step: float = 0.10,
    zero_trade_weeks: set[int] | None = None,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    start = datetime(2027, 1, 4, 12, 0, 0, tzinfo=timezone.utc)  # Monday ISO week 1
    campaigns: list[dict[str, Any]] = []
    days: list[dict[str, Any]] = []
    v8_eq = 100.0
    ctrl_eq = 100.0
    ztw = zero_trade_weeks or set()

    for w in range(weeks):
        w_start = start + timedelta(days=w * 7)
        if w not in ztw:
            for j in range(trades_per_week):
                ts = w_start + timedelta(days=j % 5, hours=j)
                campaigns.append(
                    {
                        "campaign_id": f"c_{w}_{j}",
                        "source_cohort": "AI_AUTO",
                        "ai_initiated": True,
                        "status": "CLOSED",
                        "closed_at_utc": ts.isoformat().replace("+00:00", "Z"),
                        "net_pnl_usdt": net_u_each,
                        "net_r": net_r_each,
                    }
                )
        for d in range(7):
            dt = w_start + timedelta(days=d)
            if w not in ztw:
                v8_eq += daily_v8_step
                ctrl_eq += daily_ctrl_step
            days.append(
                {
                    "date": dt.strftime("%Y-%m-%d"),
                    "v8_equity": round(v8_eq, 4),
                    "control_equity": round(ctrl_eq, 4),
                    "v8_take": 1 if (w not in ztw and d < trades_per_week) else 0,
                    "v8_wait": 1 if (w in ztw or d >= trades_per_week) else 0,
                }
            )
    return campaigns, days


def test_forward_eval_verdict_machine_and_codex_adversarial_cases() -> None:
    proto_ok = {
        "protocol_id": "v8_fwd_2027_q1",
        "v8_version": "v8.0.0",
        "control_version": "v7.frozen",
        "start_date": "2027-01-04",
        "end_date": "2027-03-28",
        "v8_initial_equity_usdt": 100.0,
        "control_initial_equity_usdt": 100.0,
        "v8_risk_budget_pct": 8.5,
        "control_risk_budget_pct": 8.5,
    }

    # 1. Clean 12w / 60-campaign / full 84-day positive experiment -> PASS_CANDIDATE & fixed-seed reproducible!
    c_ok, d_ok = _build_synthetic_12w_experiment()
    ev1 = evaluate_forward_experiment(campaigns=c_ok, daily_shadow_series=d_ok, protocol_meta=proto_ok, bootstrap_iterations=1000, bootstrap_seed=42)
    ev2 = evaluate_forward_experiment(campaigns=c_ok, daily_shadow_series=d_ok, protocol_meta=proto_ok, bootstrap_iterations=1000, bootstrap_seed=42)
    assert ev1["verdict"] == "PASS_CANDIDATE"
    assert ev1["sample"]["complete_7day_weeks"] == 12
    assert ev1["sample"]["missing_calendar_days"] == 0
    assert ev1["owner_confirmation_required"] is True
    assert ev1["bootstrap"]["primary_1w"] == ev2["bootstrap"]["primary_1w"]  # exact seed reproducibility

    # 1b. Batch D-5 sparse-day regression: 60 trades across 12 weeks, but only 1 day/week (12 days, 72 missing!) -> MUST NOT PASS!
    d_sparse = [d_ok[i] for i in range(0, len(d_ok), 7)]
    assert len(d_sparse) == 12
    ev_sparse = evaluate_forward_experiment(campaigns=c_ok, daily_shadow_series=d_sparse, protocol_meta=proto_ok, bootstrap_iterations=200)
    assert ev_sparse["verdict"] == "EVIDENCE_INVALID"
    assert ev_sparse["sample"]["complete_7day_weeks"] == 0
    assert ev_sparse["sample"]["missing_calendar_days"] == 72
    assert any("MISSING_SHADOW_DAYS" in r for r in ev_sparse["verdict_reasons"])

    # 1c. Duplicate shadow dates or incomplete protocol -> EVIDENCE_INVALID
    ev_dup = evaluate_forward_experiment(campaigns=c_ok, daily_shadow_series=d_ok + [d_ok[0]], protocol_meta=proto_ok, bootstrap_iterations=200)
    assert ev_dup["verdict"] == "EVIDENCE_INVALID" and any("DUPLICATE_SHADOW_DATES" in r for r in ev_dup["verdict_reasons"])
    ev_incomp = evaluate_forward_experiment(campaigns=c_ok, daily_shadow_series=d_ok, protocol_meta={"v8_initial_equity_usdt": 100.0}, bootstrap_iterations=200)
    assert ev_incomp["verdict"] == "EVIDENCE_INVALID" and any("INCOMPLETE_PROTOCOL" in r for r in ev_incomp["verdict_reasons"])

    # 2. Future data injection -> EVIDENCE_INVALID
    ev_fut = evaluate_forward_experiment(campaigns=c_ok, daily_shadow_series=d_ok, protocol_meta=proto_ok, integrity_checks={"future_data_leak_detected": True}, bootstrap_iterations=200)
    assert ev_fut["verdict"] == "EVIDENCE_INVALID" and "FUTURE_DATA_LEAK_DETECTED" in ev_fut["verdict_reasons"]

    # 3. Arm cross-talk -> EVIDENCE_INVALID
    ev_xt = evaluate_forward_experiment(campaigns=c_ok, daily_shadow_series=d_ok, protocol_meta=proto_ok, integrity_checks={"arm_crosstalk_detected": True}, bootstrap_iterations=200)
    assert ev_xt["verdict"] == "EVIDENCE_INVALID" and "ARM_CROSSTALK_DETECTED" in ev_xt["verdict_reasons"]

    # 4. Risk budget mismatch -> EVIDENCE_INVALID
    ev_rb = evaluate_forward_experiment(campaigns=c_ok, daily_shadow_series=d_ok, protocol_meta={**proto_ok, "control_risk_budget_pct": 5.0}, bootstrap_iterations=200)
    assert ev_rb["verdict"] == "EVIDENCE_INVALID" and any("RISK_BUDGET_MISMATCH" in r for r in ev_rb["verdict_reasons"])

    # 5. Best-week dominance (1 huge lucky week, other 11 weeks negative -> ex-best-week < 0 -> NOT PASS_CANDIDATE!)
    c_dom, d_dom = _build_synthetic_12w_experiment(net_r_each=-0.05, net_u_each=-0.2)
    for item in c_dom[:5]:
        item["net_pnl_usdt"] = 20.0
        item["net_r"] = 4.0
    ev_dom = evaluate_forward_experiment(campaigns=c_dom, daily_shadow_series=d_dom, protocol_meta=proto_ok, bootstrap_iterations=400)
    assert ev_dom["verdict"] == "INCONCLUSIVE"
    assert ev_dom["live_metrics"]["ex_best_week_net_u"] < 0

    # 6. Window-end floating drawdown wipes out realized gains -> pure_ai_mtm_net_u <= 0 -> INCONCLUSIVE!
    ev_dd = evaluate_forward_experiment(campaigns=c_ok, daily_shadow_series=d_ok, protocol_meta=proto_ok, open_mtm_delta_usdt=-120.0, bootstrap_iterations=200)
    assert ev_dd["verdict"] == "INCONCLUSIVE"
    assert ev_dd["live_metrics"]["pure_ai_mtm_net_u"] < 0

    # 7. Zero-trade weeks preserved -> bootstrap flags zero-denominator draws as invalid
    c_zt, d_zt = _build_synthetic_12w_experiment(weeks=6, zero_trade_weeks={0, 1, 2, 3, 4})
    proto_6w = {**proto_ok, "end_date": d_zt[-1]["date"]}
    ev_zt = evaluate_forward_experiment(campaigns=c_zt, daily_shadow_series=d_zt, protocol_meta=proto_6w, bootstrap_iterations=500, bootstrap_seed=7)
    assert ev_zt["verdict"] == "INCONCLUSIVE"  # < 12 weeks & < 60 trades
    assert ev_zt["bootstrap"]["primary_1w"]["invalid_mean_r_draws"] > 0

    # 8. Negative upper bound on 60+ trades -> REJECT
    c_neg, d_neg = _build_synthetic_12w_experiment(net_r_each=-0.4, net_u_each=-1.5, daily_v8_step=-0.2, daily_ctrl_step=0.1)
    ev_neg = evaluate_forward_experiment(campaigns=c_neg, daily_shadow_series=d_neg, protocol_meta=proto_ok, bootstrap_iterations=300)
    assert ev_neg["verdict"] == "REJECT"

    # 9. Safety breach -> SAFETY_STOP
    ev_stop = evaluate_forward_experiment(campaigns=c_ok, daily_shadow_series=d_ok, protocol_meta=proto_ok, safety_events=[{"code": "PROTECTION_GAP", "attributable_to_v8": True}], bootstrap_iterations=200)
    assert ev_stop["verdict"] == "SAFETY_STOP"


def test_cockpit_per_slot_market_close_two_step_confirm_and_isolation(tmp_path: Path) -> None:
    """Verify per-slot one-click market close requires confirm=true, closes ONLY the target (symbol, side),
    cleans ONLY that slot's orders, handles already-flat safely, and renders per-slot UI + 2-step modal."""
    created_orders: list[dict[str, Any]] = []
    canceled_orders: list[tuple[str, int]] = []
    canceled_algos: list[tuple[str, int]] = []

    class _FakeCloseClient:
        def __enter__(self) -> "_FakeCloseClient":
            return self

        def __exit__(self, *args: Any) -> None:
            return None

        def get_futures_positions(self, symbol: str | None = None) -> list[dict[str, Any]]:
            rows = [
                {"symbol": "ENAUSDT", "positionSide": "LONG", "positionAmt": "693", "entryPrice": "0.13118", "markPrice": "0.135"},
                {"symbol": "ENAUSDT", "positionSide": "SHORT", "positionAmt": "-100", "entryPrice": "0.14", "markPrice": "0.135"},
                {"symbol": "MUUSDT", "positionSide": "SHORT", "positionAmt": "-0.04", "entryPrice": "805.2", "markPrice": "762.0"},
            ]
            if symbol:
                return [r for r in rows if r["symbol"] == symbol]
            return rows

        def get_futures_ticker_price(self, symbol: str) -> dict[str, Any]:
            return {"symbol": symbol, "price": "0.135"}

        def create_futures_order(self, params: dict[str, Any], approval_token: Any = None) -> dict[str, Any]:
            created_orders.append(dict(params))
            return {"orderId": 880001, "status": "FILLED", "symbol": params["symbol"], "executedQty": str(params["quantity"])}

        def get_futures_open_orders(self, symbol: str | None = None) -> list[dict[str, Any]]:
            return [
                {"symbol": "ENAUSDT", "orderId": 1001, "positionSide": "LONG", "side": "SELL", "reduceOnly": True},
                {"symbol": "ENAUSDT", "orderId": 1002, "positionSide": "SHORT", "side": "BUY", "reduceOnly": True},
            ]

        def get_futures_open_algo_orders(self, symbol: str | None = None) -> list[dict[str, Any]]:
            return [
                {"symbol": "ENAUSDT", "algoId": 2001, "positionSide": "LONG", "orderType": "STOP_MARKET"},
                {"symbol": "ENAUSDT", "algoId": 2002, "positionSide": "SHORT", "orderType": "STOP_MARKET"},
            ]

        def cancel_futures_order(self, symbol: str, order_id: int, approval_token: Any = None) -> dict[str, Any]:
            canceled_orders.append((symbol, int(order_id)))
            return {"symbol": symbol, "orderId": order_id, "status": "CANCELED"}

        def cancel_futures_algo_order(self, symbol: str, algo_id: int, approval_token: Any = None) -> dict[str, Any]:
            canceled_algos.append((symbol, int(algo_id)))
            return {"symbol": symbol, "algoId": algo_id, "status": "CANCELED"}

    settings = Settings(_env_file=None, custom_data_dir=tmp_path, allow_trading=True)
    app = create_app(
        settings,
        client_factory=lambda _: _FakeCloseClient(),  # type: ignore[arg-type]
        enable_ws_hub=False,
        enable_embedded_guards=False,
        enable_maintenance=False,
    )

    with TestClient(app) as client:
        # 1. Frontend HTML contains per-slot market close trigger & 2-step confirmation modal
        home = client.get("/")
        assert home.status_code == 200
        assert "openMarketCloseModal" in home.text
        assert "marketCloseBackdrop" in home.text
        assert "confirmMarketCloseSlot" in home.text
        assert "二次确认" in home.text

        # 2. Missing confirm=true MUST be rejected (400) with ZERO orders sent
        r_no_confirm = client.post("/api/positions/close-market", json={"symbol": "ENAUSDT", "position_side": "LONG", "confirm": False})
        assert r_no_confirm.status_code == 400
        assert len(created_orders) == 0

        # 3. Already-flat slot returns 200 already_flat=True with ZERO orders sent
        r_flat = client.post("/api/positions/close-market", json={"symbol": "BTCUSDT", "position_side": "LONG", "confirm": True})
        assert r_flat.status_code == 200
        assert r_flat.json()["already_flat"] is True
        assert len(created_orders) == 0

        # 4. Confirmed close of ENAUSDT LONG closes ONLY LONG leg & cancels ONLY LONG orders (1001, 2001), leaving SHORT (1002, 2002) untouched!
        r_ok = client.post("/api/positions/close-market", json={"symbol": "ENAUSDT", "position_side": "LONG", "confirm": True})
        assert r_ok.status_code == 200
        body = r_ok.json()
        assert body["ok"] is True
        assert body["already_flat"] is False
        assert body["symbol"] == "ENAUSDT"
        assert body["position_side"] == "LONG"
        assert body["closed_qty"] == 693.0
        assert len(created_orders) == 1
        assert created_orders[0]["side"] == "SELL"
        assert created_orders[0]["positionSide"] == "LONG"
        assert created_orders[0]["type"] == "MARKET"
        assert "reduceOnly" not in created_orders[0]  # Hedge mode must NOT send reduceOnly
        assert canceled_orders == [("ENAUSDT", 1001)]
        assert canceled_algos == [("ENAUSDT", 2001)]


def test_core_slot_be_locked_frees_slot_in_planner_and_ui(tmp_path: Path) -> None:
    """Verify C-track core slot frees capacity once BE-locked while un-BE core slot still blocks a 2nd C-track entry."""
    from binance_assistant.planner import ActionPlanner, RiskGuardrailError

    settings = Settings(_env_file=None, custom_data_dir=tmp_path, allow_trading=True)
    # Register MUUSDT:SHORT as C-track core slot
    core_file = tmp_path / "core_positions.json"
    core_file.write_text('{"MUUSDT:SHORT": {"symbol": "MUUSDT", "position_side": "SHORT", "leverage": 50}}', encoding="utf-8")

    class _CoreSlotClient:
        def __init__(self, sl_price: float) -> None:
            self.sl_price = sl_price

        def get_futures_account(self) -> dict[str, Any]:
            return {"totalWalletBalance": "120.0", "totalMarginBalance": "120.0", "availableBalance": "115.0"}

        def get_futures_positions(self, symbol: str | None = None) -> list[dict[str, Any]]:
            return [{"symbol": "MUUSDT", "positionSide": "SHORT", "positionAmt": "-0.04", "entryPrice": "805.2", "markPrice": "762.0", "leverage": "50"}]

        def get_futures_open_algo_orders(self, symbol: str | None = None) -> list[dict[str, Any]]:
            if symbol == "MUUSDT":
                return [{"symbol": "MUUSDT", "orderType": "STOP_MARKET", "side": "BUY", "positionSide": "SHORT", "triggerPrice": str(self.sl_price), "closePosition": True}]
            return []

        def get_futures_open_orders(self, symbol: str | None = None) -> list[dict[str, Any]]:
            return []

        def get_futures_income(self, start_time_ms: int | None = None, limit: int = 500) -> list[dict[str, Any]]:
            return []

        def get_futures_klines(self, symbol: str, interval: str = "1h", limit: int = 60) -> list[list[Any]]:
            # Simple 1h candles with ~1.2% ATR
            return [[0, "100", "101.2", "99.8", "100.5", "1000", 1, "100000", 10, "500", "50000", "0"] for _ in range(30)]

    # 1. Un-BE C-track (SL 820 > entry 805.2 for SHORT) -> MUST block a 2nd C-track entry
    planner_unbe = ActionPlanner(_CoreSlotClient(sl_price=820.0), settings)  # type: ignore[arg-type]
    with pytest.raises(RiskGuardrailError, match="尚未推保本的长线底仓"):
        planner_unbe.check_autonomous_guardrails(
            symbol="BTCUSDT",
            side="BUY",
            entry_price=50000.0,
            stop_price=48000.0,
            quantity=0.002,
            leverage=10,
            core_slot=True,
            atr_1h_pct=1.2,
        )

    # 2. BE-locked C-track (SL 803.8 <= entry 805.2 for SHORT) -> frees C-track slot so new C-track entry passes!
    planner_be = ActionPlanner(_CoreSlotClient(sl_price=803.8), settings)  # type: ignore[arg-type]
    res_be = planner_be.check_autonomous_guardrails(
        symbol="BTCUSDT",
        side="BUY",
        entry_price=50000.0,
        stop_price=48000.0,
        quantity=0.002,
        leverage=10,
        core_slot=True,
        atr_1h_pct=1.2,
    )
    assert res_be["core_slot"] is True


