from __future__ import annotations

import asyncio
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from binance_assistant.client import BinanceApiError, BinanceClient
from binance_assistant.cockpit import create_app
from binance_assistant.config import Settings
from binance_assistant.exit_engine import ExitPolicy, LiveExitEngine, fold_exit_legs
from binance_assistant.guard_manager import EmbeddedGuardManager
from binance_assistant.planner import ActionPlanner, RiskGuardrailError
from binance_assistant.pulse import run_active_pulse
from binance_assistant.sizing import HORIZON_PROFILES, build_m2_champ_policy_params
from binance_assistant.state_store import DeskStateStore, default_state_store
from binance_assistant.ws_hub import ShadowAutoSettler


def _make_settings(tmp_path: Path, **overrides: Any) -> Settings:
    defaults: dict[str, Any] = {
        "binance_api_key": "test_key_m2",
        "binance_api_secret": "test_secret_m2",
        "allow_trading": True,
        "max_single_order_usdt": 1500.0,
        "max_futures_leverage": 50,
        "default_futures_leverage": 20,
        "plan_ttl_seconds": 180,
        "custom_data_dir": tmp_path / "data",
    }
    defaults.update(overrides)
    return Settings(_env_file=None, **defaults)


# ===========================================================================
# Group 1: fold_exit_legs physical folding under minNotional / stepSize / equity
# ===========================================================================


def test_01_fold_exit_legs_btc_eth_alt_and_small_equity_caps() -> None:
    # 1) BTC $50 minNotional / 0.001 step @ 100U (~$72 notional) -> forced 1-leg fold
    btc = fold_exit_legs(
        total_qty=0.001,
        entry_price=70000.0,
        sl_price=68600.0,
        trim_price=72800.0,
        trim_ratio=0.30,
        min_notional=50.0,
        step_size=0.001,
        equity_usdt=100.0,
    )
    assert btc["legs"] == 1
    assert btc["folded"] is True
    assert btc["trim_qty"] == 0.0
    assert btc["runner_qty"] == pytest.approx(0.001)
    assert btc["reason"] == "BELOW_2X_MIN_LEG"
    assert btc["max_legs"] == 2

    # 2) ETH $20 minNotional / 0.001 step @ $38 notional -> M=22, 2M=44 -> forced 1-leg fold
    eth = fold_exit_legs(
        total_qty=0.019,
        entry_price=2000.0,
        sl_price=1950.0,
        trim_price=2080.0,
        trim_ratio=0.30,
        min_notional=20.0,
        step_size=0.001,
        equity_usdt=100.0,
    )
    assert eth["legs"] == 1
    assert eth["folded"] is True
    assert eth["trim_qty"] == 0.0
    assert eth["runner_qty"] == pytest.approx(0.019)
    assert eth["reason"] == "BELOW_2X_MIN_LEG"

    # 3) $60 altcoin ($5 minNotional, step=1) -> valid 2-leg split & runner_qty * min(entry, sl) >= M
    alt = fold_exit_legs(
        total_qty=600.0,
        entry_price=0.10,
        sl_price=0.095,
        trim_price=0.11,
        trim_ratio=0.30,
        min_notional=5.0,
        step_size=1.0,
        equity_usdt=100.0,
    )
    assert alt["legs"] == 2
    assert alt["folded"] is False
    assert alt["trim_qty"] == pytest.approx(180.0)
    assert alt["runner_qty"] == pytest.approx(420.0)
    assert alt["runner_qty"] * min(0.10, 0.095) >= alt["min_leg_usdt"]
    assert alt["max_legs"] == 2

    # 4) Small alt where raw_trim < M bumps up cleanly within 0.45 cap
    bumped = fold_exit_legs(
        total_qty=160.0,
        entry_price=0.10,
        sl_price=0.095,
        trim_price=0.11,
        trim_ratio=0.25,  # raw_trim=40 ($4.4 < $5.5) -> bumps to 50 ($5.5 <= 0.45*160=72)
        min_notional=5.0,
        step_size=1.0,
        equity_usdt=100.0,
    )
    assert bumped["legs"] == 2
    assert bumped["folded"] is False
    assert bumped["bumped"] is True
    assert bumped["trim_qty"] == pytest.approx(50.0)
    assert bumped["runner_qty"] == pytest.approx(110.0)
    assert bumped["runner_qty"] * 0.095 >= bumped["min_leg_usdt"]

    # 5) <300U equity hard-caps max_legs=2; >=300U unlocks max_legs=3
    sub_300 = fold_exit_legs(
        total_qty=1000.0,
        entry_price=1.0,
        sl_price=0.95,
        trim_price=1.10,
        trim_ratio=0.30,
        min_notional=5.0,
        step_size=1.0,
        equity_usdt=299.99,
    )
    ge_300 = fold_exit_legs(
        total_qty=1000.0,
        entry_price=1.0,
        sl_price=0.95,
        trim_price=1.10,
        trim_ratio=0.30,
        min_notional=5.0,
        step_size=1.0,
        equity_usdt=300.0,
    )
    assert sub_300["max_legs"] == 2
    assert ge_300["max_legs"] == 3


# ===========================================================================
# Group 2: 4-Stage Monotonic Ratchet (INIT -> HALF_RISK -> BE -> CHANDELIER)
#   3-tick anti-wick, strict monotonicity, stage bypasses min_step,
#   300s cooldown & max(0.35*ATR, 0.50%*mark) anti-spam deadzone in CHANDELIER
# ===========================================================================


class _RecordingPlanner:
    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []

    def move_futures_stop_loss(
        self,
        symbol: str,
        stop_price: float,
        *,
        position_side: str = "LONG",
        user_approval: str = "",
        is_profit_ratchet: bool = False,
    ) -> dict[str, Any]:
        self.calls.append(
            {
                "symbol": symbol,
                "stop_price": stop_price,
                "position_side": position_side,
                "user_approval": user_approval,
                "is_profit_ratchet": is_profit_ratchet,
            }
        )
        return {"status": "MOVED", "skipped": False, "stopPrice": stop_price}


def test_02_four_stage_monotonic_ratchet_anti_wick_cooldown_and_deadzone(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)
    rec_planner = _RecordingPlanner()
    engine = LiveExitEngine(
        settings=settings,
        state_store=store,
        planner_factory=lambda: rec_planner,
    )

    # Setup: LONG entry=100, initial_sl=98 (1R=2.0), atr_1h=1.0
    # half_risk_trigger=102.4 (+1.2R), half_risk_sl=99.2 (-0.4R)
    # be_trigger=103.0 (+1.5R), default be_sl=100.18 (18bps buffer per #56)
    # trim_price=104.0 (+2.0R), chandelier_k_atr=2.5 (dist=max(2.5*1.0, 2.0%*peak))
    # min_step = max(0.35*1.0, 0.005*mark) ~= 0.52-0.55
    pol = ExitPolicy(
        guard_key="be_SOLUSDT_LONG",
        symbol="SOLUSDT",
        position_side="LONG",
        entry_price=100.0,
        initial_sl=98.0,
        trim_price=104.0,
        atr_1h=1.0,
        chandelier_k_atr=2.5,
        min_trail_cb_pct=2.0,
        min_step_atr=0.35,
        min_step_pct=0.005,
        cooldown_s=300.0,
        confirm_ticks=3,
        position_qty=10.0,
        tick_size=0.01,
    )
    assert pol.fee_buffer_bps == pytest.approx(18.0)
    assert pol.be_sl == pytest.approx(100.18)
    assert pol.half_risk_trigger == pytest.approx(102.4)
    assert pol.half_risk_sl == pytest.approx(99.2)
    assert pol.be_trigger == pytest.approx(103.0)

    engine.register_policy(pol, persist=True, create_control_shadow=False)

    t = 1_700_000_000.0

    def tick(px: float, dt: float = 1.0) -> list[dict[str, Any]]:
        nonlocal t
        t += dt
        return engine.on_mark_batch({"SOLUSDT": {"mark_price": px, "ts_ms": int(t * 1000)}}, now_s=t)

    # A) Anti-wick check: only 2 ticks above half_risk_trigger (102.5) then drop to 101.0 -> MUST NOT trigger!
    assert tick(102.5) == []
    assert tick(102.5) == []
    assert tick(101.0) == []
    assert engine.get_policy("be_SOLUSDT_LONG").stage == "INIT"
    assert len(rec_planner.calls) == 0

    # B) 3 consecutive ticks >= 102.4 -> INIT -> HALF_RISK (sl=99.2)
    assert tick(102.5) == []
    assert tick(102.5) == []
    evs = tick(102.5)
    assert len(evs) == 1 and evs[0]["action"] == "SL_MOVED" and evs[0]["to_stage"] == "HALF_RISK"
    assert evs[0]["new_sl"] == pytest.approx(99.2)
    assert rec_planner.calls[-1]["is_profit_ratchet"] is True

    # C) Verify #56 rule: stage jump HALF_RISK -> BE bypasses min_step AND 300s cooldown!
    #    Even with dt=1s (< 300s) and tiny step if needed, 3 ticks >= 103.0 MUST jump to BE (100.18).
    #    First verify 2-tick wick >= 103.0 does NOT trigger BE:
    assert tick(103.2) == []
    assert tick(103.2) == []
    assert tick(102.0) == []
    assert engine.get_policy("be_SOLUSDT_LONG").stage == "HALF_RISK"

    #    Now 3 consecutive ticks >= 103.0 (immediately, within 10s of HALF_RISK move):
    assert tick(103.2) == []
    assert tick(103.2) == []
    evs = tick(103.2)
    assert len(evs) == 1 and evs[0]["to_stage"] == "BE"
    assert evs[0]["new_sl"] == pytest.approx(100.18)

    # D) Strict monotonicity: price crashes back to 100.5 -> stage stays BE, SL never steps backward!
    for _ in range(5):
        assert tick(100.5) == []
    cur = engine.get_policy("be_SOLUSDT_LONG")
    assert cur.stage == "BE"
    assert cur.current_sl == pytest.approx(100.18)

    # E) BE -> CHANDELIER: 2-tick fake wick to 106.0 then drop to 103.0 -> MUST NOT trigger!
    assert tick(106.0) == []
    assert tick(106.0) == []
    assert tick(103.0) == []
    assert engine.get_policy("be_SOLUSDT_LONG").stage == "BE"

    #    3 sustained ticks at 106.0 -> confirmed_extreme=106.0, chand_sl = 106.0 - 2.5 = 103.5 (> 100.18, step=3.32 >= 0.53)
    assert tick(106.0) == []
    assert tick(106.0) == []
    evs = tick(106.0)
    assert len(evs) == 1 and evs[0]["to_stage"] == "CHANDELIER"
    assert evs[0]["new_sl"] == pytest.approx(103.5)

    # F) Inside CHANDELIER: 300s cooldown blocks rapid ratcheting even on huge rally to 110.0
    assert tick(110.0, dt=50.0) == []
    assert tick(110.0, dt=50.0) == []
    assert tick(110.0, dt=50.0) == []  # elapsed 150s < 300s -> blocked!
    assert engine.get_policy("be_SOLUSDT_LONG").current_sl == pytest.approx(103.5)

    # G) After 300s cooldown elapses -> ratchets cleanly to 110.0 - 2.5 = 107.5
    evs = tick(110.0, dt=155.0)  # total elapsed 305s >= 300s
    assert len(evs) == 1 and evs[0]["to_stage"] == "CHANDELIER"
    assert evs[0]["new_sl"] == pytest.approx(107.5)

    # H) Deadzone check: after another 310s, tiny move to 110.4 -> cand = 110.4 - 2.5 = 107.9
    #    step = 0.40 < max(0.35*1.0, 0.005*110.4 = 0.552) -> BLOCKED by deadzone!
    assert tick(110.4, dt=310.0) == []
    assert tick(110.4, dt=1.0) == []
    assert tick(110.4, dt=1.0) == []
    assert engine.get_policy("be_SOLUSDT_LONG").current_sl == pytest.approx(107.5)

    #    Push to 110.7 -> cand = 110.7 - 2.5 = 108.2, step = 0.70 >= 0.5535 -> ALLOWED!
    assert tick(110.7, dt=1.0) == []
    assert tick(110.7, dt=1.0) == []
    evs = tick(110.7, dt=1.0)
    assert len(evs) == 1 and evs[0]["new_sl"] == pytest.approx(108.2)

    # I) Price drops back to 108.5 -> SL NEVER moves down
    for _ in range(4):
        assert tick(108.5, dt=100.0) == []
    assert engine.get_policy("be_SOLUSDT_LONG").current_sl == pytest.approx(108.2)


# ===========================================================================
# Group 3: -2021 Profit-Ratchet Immunity + 5x Unique clientAlgoId (-4116 guard)
# ===========================================================================


def test_03_minus_2021_immunity_and_5x_unique_client_algo_ids(tmp_path: Path) -> None:
    state: dict[str, Any] = {
        "algo_seq": 5000,
        "sl_algo_id": 5000,
        "sl_px": "98.00",
        "mark_px": "102.50",
        "force_2021": False,
        "force_4130_once": False,
        "seen_client_algo_ids": [],
        "deleted_algo_ids": [],
        "market_close_posts": [],
    }

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v1/time":
                return httpx.Response(200, json={"serverTime": 1_700_000_000_000})
            if path == "/fapi/v1/exchangeInfo":
                return httpx.Response(
                    200,
                    json={
                        "symbols": [
                            {
                                "symbol": "SOLUSDT",
                                "filters": [
                                    {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                                    {"filterType": "LOT_SIZE", "stepSize": "0.01", "minQty": "0.01"},
                                ],
                            }
                        ]
                    },
                )
            if path == "/fapi/v2/positionRisk":
                return httpx.Response(
                    200,
                    json=[
                        {
                            "symbol": "SOLUSDT",
                            "positionSide": "LONG",
                            "positionAmt": "2.0",
                            "entryPrice": "100.00",
                            "markPrice": state["mark_px"],
                        }
                    ],
                )
            if path == "/fapi/v1/premiumIndex":
                return httpx.Response(200, json={"symbol": "SOLUSDT", "markPrice": state["mark_px"]})
            if path == "/fapi/v1/openOrders":
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/openAlgoOrders":
                if state["sl_algo_id"] is None:
                    return httpx.Response(200, json=[])
                return httpx.Response(
                    200,
                    json=[
                        {
                            "algoId": state["sl_algo_id"],
                            "orderType": "STOP_MARKET",
                            "side": "SELL",
                            "positionSide": "LONG",
                            "closePosition": True,
                            "triggerPrice": state["sl_px"],
                        }
                    ],
                )
            return httpx.Response(200, json={})

        if request.method == "POST" and path == "/fapi/v1/order":
            state["market_close_posts"].append(dict(request.url.params))
            return httpx.Response(200, json={"orderId": 9999})

        if request.method == "POST" and path == "/fapi/v1/algoOrder":
            params = dict(request.url.params)
            cid = str(params.get("clientAlgoId") or "")
            assert cid, "clientAlgoId must always be populated on conditional SL orders"
            # Simulate Binance -4116 duplicate clientAlgoId rejection
            if cid in state["seen_client_algo_ids"]:
                return httpx.Response(400, json={"code": -4116, "msg": "ClientOrderId is duplicated."})
            state["seen_client_algo_ids"].append(cid)

            if state["force_2021"]:
                return httpx.Response(400, json={"code": -2021, "msg": "Order would immediately trigger."})

            if state["force_4130_once"] and str(params.get("closePosition", "")).lower() == "true":
                state["force_4130_once"] = False
                return httpx.Response(400, json={"code": -4130, "msg": "An open stop or take profit order with closePosition already exists."})

            state["algo_seq"] += 1
            aid = state["algo_seq"]
            state["sl_algo_id"] = aid
            state["sl_px"] = str(params.get("triggerPrice") or params.get("stopPrice"))
            return httpx.Response(200, json={"algoId": aid, "algoStatus": "NEW", "clientAlgoId": cid})

        if request.method == "DELETE" and path == "/fapi/v1/algoOrder":
            aid = int(request.url.params["algoId"])
            state["deleted_algo_ids"].append(aid)
            if aid == state["sl_algo_id"]:
                state["sl_algo_id"] = None
            return httpx.Response(200, json={"algoId": aid, "code": "200", "msg": "success"})

        return httpx.Response(404, json={})

    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        engine = LiveExitEngine(settings=settings, state_store=store, planner_factory=lambda: planner)

        pol = ExitPolicy(
            guard_key="be_SOLUSDT_LONG",
            symbol="SOLUSDT",
            position_side="LONG",
            entry_price=100.0,
            initial_sl=98.0,
            half_risk_trigger=102.4,
            half_risk_sl=99.2,
            be_trigger=103.0,
            be_sl=100.18,
            confirm_ticks=1,
            tick_size=0.01,
        )
        engine.register_policy(pol, persist=True, create_control_shadow=False)

        # Part A: Exchange throws -2021 during LiveExitEngine profit ratchet -> MUST silently skip!
        state["force_2021"] = True
        evs = engine.on_mark_batch({"SOLUSDT": {"mark_price": 102.50}}, now_s=1000.0)
        assert len(evs) == 1
        assert evs[0]["action"] == "SKIPPED_IMMEDIATE_TRIGGER"
        assert evs[0]["skipped"] is True
        # Existing cloud SL (5000 @ 98.00) MUST remain untouched; ZERO market close orders!
        assert state["sl_algo_id"] == 5000
        assert state["sl_px"] == "98.00"
        assert state["deleted_algo_ids"] == []
        assert state["market_close_posts"] == []
        assert engine.get_policy("be_SOLUSDT_LONG").stage == "INIT"
        assert engine.get_policy("be_SOLUSDT_LONG").current_sl == pytest.approx(98.0)

        # Part B: 5 consecutive SL moves (including a -4130 bridge-order cycle) -> 100% unique clientAlgoId!
        state["force_2021"] = False
        state["mark_px"] = "108.00"
        state["seen_client_algo_ids"].clear()
        for idx, new_sl in enumerate([99.20, 100.18, 101.50, 103.00, 104.50]):
            if idx == 2:
                state["force_4130_once"] = True  # exercises bridge + final fresh clientAlgoIds too
            res = planner.move_futures_stop_loss(
                "SOLUSDT",
                stop_price=new_sl,
                position_side="LONG",
                user_approval=f"ratchet #{idx + 1}",
                is_profit_ratchet=True,
            )
            assert res["status"] == "MOVED"
            assert res["skipped"] is False

        # At least 5 moves + 2 extra orders for the -4130 bridge cycle -> all 100% unique!
        cids = state["seen_client_algo_ids"]
        assert len(cids) >= 7
        assert len(cids) == len(set(cids))
        assert state["market_close_posts"] == []


# ===========================================================================
# Group 4: state_store policy_json migration, persistence & 8890 restart recovery
# ===========================================================================


def test_04_state_store_migration_and_restart_recovery_exact_fields(tmp_path: Path) -> None:
    db_path = tmp_path / "data" / "desk_state.db"
    db_path.parent.mkdir(parents=True, exist_ok=True)

    # Simulate legacy DB missing `policy_version` and `policy_json` columns
    conn = sqlite3.connect(str(db_path))
    conn.execute(
        """
        CREATE TABLE position_guards (
            guard_key TEXT PRIMARY KEY,
            symbol TEXT NOT NULL,
            position_side TEXT NOT NULL,
            worker_token TEXT NOT NULL DEFAULT '',
            be_trigger REAL,
            be_sl REAL,
            lock_trigger REAL,
            lock_sl REAL,
            fee_buffer_bps REAL NOT NULL DEFAULT 12.0,
            poll_seconds REAL NOT NULL DEFAULT 1.0,
            max_hours REAL NOT NULL DEFAULT 72.0,
            clean_orphans_on_close INTEGER NOT NULL DEFAULT 1,
            stage TEXT NOT NULL DEFAULT 'WATCHING_BE',
            user_approval TEXT NOT NULL DEFAULT '',
            linked_pyramid_orders_json TEXT NOT NULL DEFAULT '[]',
            peak_pnl_usdt REAL NOT NULL DEFAULT 0.0,
            trough_pnl_usdt REAL NOT NULL DEFAULT 0.0,
            peak_price REAL,
            trough_price REAL,
            active INTEGER NOT NULL DEFAULT 1,
            hosted_by TEXT NOT NULL DEFAULT 'cockpit_8890',
            pid INTEGER NOT NULL DEFAULT 0,
            spec_json TEXT NOT NULL DEFAULT '{}',
            started_at TEXT NOT NULL DEFAULT '',
            updated_at TEXT NOT NULL DEFAULT ''
        )
        """
    )
    conn.commit()
    conn.close()

    # Opening DeskStateStore must idempotently migrate policy_version & policy_json
    settings = _make_settings(tmp_path)
    store1 = DeskStateStore(db_path)
    rec_planner = _RecordingPlanner()
    mgr1 = EmbeddedGuardManager(settings=settings, state_store=store1)
    mgr1.exit_engine._planner_factory = lambda: rec_planner

    res = mgr1.start_exit_policy(
        {
            "guard_key": "be_AVAXUSDT_LONG",
            "symbol": "AVAXUSDT",
            "position_side": "LONG",
            "entry_price": 20.0,
            "initial_sl": 19.0,
            "half_risk_trigger": 21.2,
            "half_risk_sl": 19.6,
            "be_trigger": 21.5,
            "be_sl": 20.04,
            "trim_price": 22.0,
            "atr_1h": 0.5,
            "chandelier_k_atr": 2.5,
            "confirm_ticks": 1,
            "position_qty": 10.0,
            "tick_size": 0.01,
        },
        create_control_shadow=True,
    )
    assert res["ok"] is True

    # Advance through HALF_RISK -> BE -> trim_filled -> CHANDELIER
    mgr1.exit_engine.on_mark_batch({"AVAXUSDT": {"mark_price": 21.25}}, now_s=100.0)
    mgr1.exit_engine.on_mark_batch({"AVAXUSDT": {"mark_price": 21.60}}, now_s=105.0)
    mgr1.exit_engine.mark_trim_filled("be_AVAXUSDT_LONG", realized_pnl=6.0, remaining_qty=7.0)
    mgr1.exit_engine.on_mark_batch({"AVAXUSDT": {"mark_price": 23.00}}, now_s=110.0)

    before = mgr1.exit_engine.get_policy("be_AVAXUSDT_LONG")
    assert before is not None
    assert before.stage == "CHANDELIER"
    assert before.current_sl == pytest.approx(21.75)  # 23.0 - 2.5*0.5
    assert before.peak_combined_pnl == pytest.approx(6.0 + (23.0 - 20.0) * 7.0)  # 27.0
    mgr1.stop_all()

    # Simulate 8890 cold restart with fresh DeskStateStore & EmbeddedGuardManager
    store2 = DeskStateStore(db_path)
    mgr2 = EmbeddedGuardManager(settings=settings, state_store=store2)
    restored = mgr2.restore_persisted()
    try:
        assert len(restored) == 1
        assert restored[0]["status"] == "RESTORED_EXIT_POLICY"
        after = mgr2.exit_engine.get_policy("be_AVAXUSDT_LONG")
        assert after is not None
        assert after.stage == "CHANDELIER"
        assert after.current_sl == pytest.approx(21.75)
        assert after.peak_combined_pnl == pytest.approx(27.0)
        assert after.realized_pnl_so_far == pytest.approx(6.0)
        assert after.peak_price == pytest.approx(23.0)
        assert after.move_count == 3
        assert after.control_shadow_id == before.control_shadow_id
    finally:
        mgr2.stop_all()


# ===========================================================================
# Group 5: ShadowAutoSettler LEGACY_FIXED_BE virtual BE move & SL settlement
# ===========================================================================


def test_05_shadow_auto_settler_legacy_fixed_be_virtual_be_and_settlement(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)
    engine = LiveExitEngine(settings=settings, state_store=store)

    pol = ExitPolicy(
        guard_key="be_SUIUSDT_LONG",
        symbol="SUIUSDT",
        position_side="LONG",
        entry_price=1.00,
        initial_sl=0.95,  # 1R = 0.05
        position_qty=100.0,
    )
    engine.register_policy(pol, persist=True, create_control_shadow=True)
    # Idempotency check
    sh1 = engine.ensure_control_shadow(pol)
    assert sh1 is not None
    sid = pol.control_shadow_id
    assert sid == f"ctrl_{pol.guard_key}_{int(pol.entry_price * 100)}"
    assert sh1["variant"] == "LEGACY_FIXED_BE"
    assert sh1["meta"]["sim_mode"] == "LEGACY_FIXED_BE"
    assert sh1["meta"]["legacy_be_trigger"] == pytest.approx(1.06)  # +1.2R
    assert sh1["meta"]["be_triggered"] is False

    # Also add a normal static shadow trade to verify zero regression
    store.add_shadow_trade(
        shadow_id="static_doge_1",
        hypothesis_id="static_test",
        variant="BASELINE",
        symbol="DOGEUSDT",
        side="LONG",
        entry_price=0.20,
        stop_loss=0.19,
        take_profit=0.23,
        qty=500.0,
    )

    settler = ShadowAutoSettler(store)
    now_dt = datetime(2026, 12, 23, 12, 0, tzinfo=timezone.utc)

    # Step 1: Mark hits 1.065 (>= 1.06 legacy_be_trigger, < 1.10 TP) -> virtual BE armed, stays OPEN
    res1 = settler.evaluate_once({"SUIUSDT": {"mark_price": 1.065, "funding_rate": 0.0}}, now_utc=now_dt)
    assert res1 == []
    updated = store.get_shadow_trade(sid)
    assert updated is not None
    assert updated["status"] == "OPEN"
    assert updated["meta"]["be_triggered"] is True
    assert updated["meta"]["virtual_sl"] == pytest.approx(pol.be_sl)

    # Step 2: Mark retraces to 1.001 (below virtual_sl=1.0018, way above original sl=0.95) -> HIT_SL at virtual_sl!
    res2 = settler.evaluate_once(
        {
            "SUIUSDT": {"mark_price": 1.001, "funding_rate": 0.0},
            "DOGEUSDT": {"mark_price": 0.231, "funding_rate": 0.0},
        },
        now_utc=now_dt,
    )
    by_id = {r["shadow_id"]: r for r in res2}
    assert sid in by_id
    assert by_id[sid]["status"] == "HIT_SL"
    # Exit price should be near virtual_sl (1.0018 * (1 - 8bps)), NOT original SL (0.95)!
    assert by_id[sid]["exit_price"] > 0.995
    assert by_id[sid]["exit_price"] < 1.002

    # Static shadow still settles TP cleanly
    assert "static_doge_1" in by_id
    assert by_id["static_doge_1"]["status"] == "HIT_TP"


# ===========================================================================
# Group 6: sizing.py HORIZON_PROFILES R-anchor + pulse.py HORIZON_BE_MISMATCH
# ===========================================================================


def _make_klines(base: float, step_atr: float, n: int = 60) -> list[list[Any]]:
    rows: list[list[Any]] = []
    t0 = 1_700_000_000_000
    for i in range(n):
        c = base + (i % 3 - 1) * (step_atr * 0.1)
        h = c + step_atr * 0.5
        lo = c - step_atr * 0.5
        rows.append([t0 + i * 3600_000, str(c), str(h), str(lo), str(c), "1000", t0 + (i + 1) * 3600_000 - 1, "100000", 50, "500", "50000", "0"])
    return rows


def test_06_sizing_horizon_r_anchor_and_pulse_be_mismatch_audit(tmp_path: Path) -> None:
    # A) Verify fixed HORIZON_PROFILES parameters
    assert HORIZON_PROFILES["SHORT"]["min_be_trigger_r"] == pytest.approx(1.3)
    assert HORIZON_PROFILES["SHORT"]["min_be_trigger_atr"] == pytest.approx(1.8)
    assert HORIZON_PROFILES["MID"]["half_risk_r"] == pytest.approx(1.2)
    assert HORIZON_PROFILES["MID"]["min_be_trigger_r"] == pytest.approx(1.5)
    assert HORIZON_PROFILES["MID"]["min_be_trigger_atr"] == pytest.approx(2.2)
    assert HORIZON_PROFILES["MID"]["chandelier_k_atr"] == pytest.approx(2.5)
    assert HORIZON_PROFILES["LONG"]["min_be_trigger_r"] == pytest.approx(1.8)
    assert HORIZON_PROFILES["LONG"]["min_be_trigger_atr"] == pytest.approx(3.0)

    # B) build_m2_champ_policy_params: R primary anchor max(be_r*unit_r, be_atr*atr_1h)
    #    Case 1: 1.5*unit_r (1.5*2.0=3.0) > 2.2*atr (2.2*1.0=2.2) -> be_trigger = 103.0
    p_r = build_m2_champ_policy_params("SOLUSDT", "LONG", 100.0, 98.0, atr_1h=1.0, horizon="MID")
    assert p_r["be_trigger"] == pytest.approx(103.0)
    assert p_r["be_sl"] == pytest.approx(100.18)
    assert p_r["half_risk_trigger"] == pytest.approx(102.4)
    assert p_r["half_risk_sl"] == pytest.approx(99.2)
    assert p_r["chandelier_k_atr"] == pytest.approx(2.5)

    #    Case 2: 2.2*atr (2.2*2.0=4.4) > 1.5*unit_r (3.0) -> be_trigger = 104.4
    p_atr = build_m2_champ_policy_params("SOLUSDT", "LONG", 100.0, 98.0, atr_1h=2.0, horizon="MID")
    assert p_atr["be_trigger"] == pytest.approx(104.4)

    #    Case 3: 4h ADX < 25 -> RANGE regime switch + Gold wider K=3.0 & GOLD_TIGHT_SL warning
    p_rng = build_m2_champ_policy_params("SOLUSDT", "LONG", 100.0, 98.0, atr_1h=1.0, horizon="MID", adx_4h=18.0)
    assert p_rng["regime"] == "RANGE"
    assert p_rng["trim_ratio"] == pytest.approx(0.45)
    assert p_rng["chandelier_k_atr"] == pytest.approx(1.9)

    p_gold = build_m2_champ_policy_params("XAUUSDT", "LONG", 3000.0, 2980.0, atr_1h=12.0, horizon="MID", adx_4h=30.0)
    assert p_gold["chandelier_k_atr"] == pytest.approx(3.0)
    assert any("GOLD_TIGHT_SL" in w for w in p_gold["warnings"])

    # C) pulse.py HORIZON_BE_MISMATCH: catches 1.0R premature BE on ETHUSDT, passes 1.5R compliant BE on SOLUSDT,
    #    and flags GOLD_TIGHT_SL on XAUUSDT (<1.0% SL)
    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)
    # ETHUSDT LONG: entry=2000, sl=1960 (1R=40), atr1h=15 -> 1.0R BE trigger=2040 (< 1.5R=2060) -> MUST FLAG!
    store.upsert_position_guard(
        "be_ETHUSDT_LONG",
        {"symbol": "ETHUSDT", "position_side": "LONG", "be_trigger": 2040.0, "be_sl": 2003.6},
        stage="WATCHING_BE",
        active=True,
    )
    # SOLUSDT LONG: entry=100, sl=97 (1R=3), atr1h=1.5 -> 1.5R BE trigger=104.5 (1.5R & 3.0x ATR) -> MUST PASS!
    store.upsert_position_guard(
        "be_SOLUSDT_LONG",
        {"symbol": "SOLUSDT", "position_side": "LONG", "be_trigger": 104.5, "be_sl": 100.18},
        stage="WATCHING_BE",
        active=True,
    )

    k_map = {
        "BTCUSDT": _make_klines(70000.0, 400.0, 60),
        "ETHUSDT": _make_klines(2010.0, 15.0, 60),
        "SOLUSDT": _make_klines(101.0, 1.5, 60),
        "XAUUSDT": _make_klines(3005.0, 10.0, 60),
    }

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        sym = str(request.url.params.get("symbol") or "").upper()
        if path == "/fapi/v2/account":
            return httpx.Response(200, json={"totalMarginBalance": "100.0", "totalWalletBalance": "100.0", "availableBalance": "60.0"})
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(
                200,
                json=[
                    {"symbol": "ETHUSDT", "positionSide": "LONG", "positionAmt": "0.10", "entryPrice": "2000.0", "markPrice": "2010.0", "unRealizedProfit": "1.0", "leverage": "20"},
                    {"symbol": "SOLUSDT", "positionSide": "LONG", "positionAmt": "1.0", "entryPrice": "100.0", "markPrice": "101.0", "unRealizedProfit": "1.0", "leverage": "20"},
                    {"symbol": "XAUUSDT", "positionSide": "LONG", "positionAmt": "0.05", "entryPrice": "3000.0", "markPrice": "3005.0", "unRealizedProfit": "0.25", "leverage": "20"},
                ],
            )
        if path == "/fapi/v1/openOrders":
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/openAlgoOrders":
            algos = {
                "ETHUSDT": [{"algoId": 1, "orderType": "STOP_MARKET", "side": "SELL", "positionSide": "LONG", "triggerPrice": "1960.0", "closePosition": True}],
                "SOLUSDT": [{"algoId": 2, "orderType": "STOP_MARKET", "side": "SELL", "positionSide": "LONG", "triggerPrice": "97.0", "closePosition": True}],
                "XAUUSDT": [{"algoId": 3, "orderType": "STOP_MARKET", "side": "SELL", "positionSide": "LONG", "triggerPrice": "2982.0", "closePosition": True}],  # 0.6% < 1.0%
            }
            return httpx.Response(200, json=algos.get(sym, []))
        if path == "/fapi/v1/ticker/24hr":
            return httpx.Response(
                200,
                json=[
                    {"symbol": "BTCUSDT", "lastPrice": "70000", "priceChangePercent": "1.0", "highPrice": "71000", "lowPrice": "69000", "quoteVolume": "900000000"},
                    {"symbol": "ETHUSDT", "lastPrice": "2010", "priceChangePercent": "1.2", "highPrice": "2040", "lowPrice": "1980", "quoteVolume": "500000000"},
                    {"symbol": "SOLUSDT", "lastPrice": "101", "priceChangePercent": "1.5", "highPrice": "103", "lowPrice": "99", "quoteVolume": "300000000"},
                ],
            )
        if path == "/fapi/v1/premiumIndex":
            if sym:
                return httpx.Response(200, json={"symbol": sym, "markPrice": "100", "lastFundingRate": "0.0001"})
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/klines":
            return httpx.Response(200, json=k_map.get(sym, _make_klines(100.0, 1.0, 60)))
        if path == "/fapi/v1/depth":
            return httpx.Response(200, json={"bids": [["100", "10"]], "asks": [["100.02", "10"]]})
        if path in {"/futures/data/openInterestHist", "/futures/data/globalLongShortAccountRatio", "/futures/data/topLongShortPositionRatio"}:
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/exchangeInfo":
            return httpx.Response(200, json={"symbols": []})
        return httpx.Response(200, json={})

    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        pulse = run_active_pulse(client, settings, top_challengers=2)

    pos_by_sym = {p["symbol"]: p for p in pulse["positions"]}
    assert "HORIZON_BE_MISMATCH" in pos_by_sym["ETHUSDT"]["flags"]
    assert "HORIZON_BE_MISMATCH" not in pos_by_sym["SOLUSDT"]["flags"]
    assert "GOLD_TIGHT_SL" in pos_by_sym["XAUUSDT"]["flags"]


# ===========================================================================
# Group 7: planner.py empirical guardrails (Gold <1.0% SL, US_TECH offhours/ATR)
#          + deprecated 0.72 magic number no longer false-triggers BE
# ===========================================================================


def test_07_planner_empirical_guardrails_and_deprecated_072_magic_removed(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v1/time":
            return httpx.Response(200, json={"serverTime": 1_700_000_000_000})
        if path == "/fapi/v1/positionSide/dual":
            return httpx.Response(200, json={"dualSidePosition": True})
        if path == "/fapi/v2/account":
            return httpx.Response(200, json={"totalMarginBalance": "100.0", "totalWalletBalance": "100.0", "availableBalance": "80.0"})
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(
                200,
                json=[
                    {"symbol": "XAUUSDT", "positionSide": "LONG", "positionAmt": "0.05", "entryPrice": "3600.0", "markPrice": "3605.0"}
                ],
            )
        if path == "/fapi/v1/openAlgoOrders":
            sym = str(request.url.params.get("symbol") or "").upper()
            if sym == "XAUUSDT":
                return httpx.Response(
                    200,
                    json=[{"algoId": 7001, "orderType": "STOP_MARKET", "side": "SELL", "positionSide": "LONG", "closePosition": True, "triggerPrice": "3550.0"}],
                )
            return httpx.Response(200, json=[])
        if path in {"/fapi/v1/openOrders", "/fapi/v1/income"}:
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/exchangeInfo":
            return httpx.Response(
                200,
                json={
                    "symbols": [
                        {
                            "symbol": sym,
                            "filters": [
                                {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                                {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                            ],
                        }
                        for sym in ("XAUUSDT", "NVDAUSDT")
                    ]
                },
            )
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        planner.data_dir = tmp_path

        # A) XAUUSDT < 1.0% SL (0.78%) -> BLOCKED on autonomous entry
        tight_gold = {
            "entry": {"side": "BUY", "type": "LIMIT", "quantity": 0.05, "price": 3600.0},
            "stop_loss": {"stopPrice": 3572.0},  # 0.78% < 1.0%
            "take_profit": {"stopPrice": 3700.0},
            "leverage": 20,
        }
        with pytest.raises(RiskGuardrailError, match="1.00%"):
            planner.create_plan("futures_bracket", "FUTURES", "XAUUSDT", tight_gold, autonomous=True)

        # Manual order (autonomous=False) -> ALLOWED!
        manual_plan = planner.create_plan("futures_bracket", "FUTURES", "XAUUSDT", tight_gold, autonomous=False)
        assert manual_plan.symbol == "XAUUSDT"

        # Close position -> ALLOWED!
        close_plan = planner.create_plan("close_futures_position", "FUTURES", "XAUUSDT", {"positionSide": "LONG"}, autonomous=True)
        assert close_plan.action == "close_futures_position"

        # B) US_TECH (NVDAUSDT) during offhours (04:00 UTC = 12:00 BJT, inside 22:00-12:00 UTC):
        #    1) Normal ATR (0.80%) -> ALLOWED with US_TECH_OFFHOURS_WINDOW soft warning
        offhours_utc = datetime(2026, 12, 23, 4, 0, tzinfo=timezone.utc)
        g_ok = planner.check_autonomous_guardrails(
            symbol="NVDAUSDT",
            side="BUY",
            entry_price=140.0,
            stop_price=137.0,
            quantity=1.0,
            atr_1h_pct=0.80,
            now_utc=offhours_utc,
        )
        assert g_ok["ok"] is True
        assert any("US_TECH_OFFHOURS_WINDOW" in w for w in g_ok["warnings"])

        #    2) Low volatility fee-wall (atr_1h_pct=0.35 < 0.40%) -> HARD BLOCKED!
        with pytest.raises(RiskGuardrailError, match="US_TECH_OFFHOURS_WINDOW"):
            planner.check_autonomous_guardrails(
                symbol="NVDAUSDT",
                side="BUY",
                entry_price=140.0,
                stop_price=137.0,
                quantity=1.0,
                atr_1h_pct=0.35,
                now_utc=offhours_utc,
            )

    # C) Deprecated 0.72 magic number: 30% position reduction (cur_qty = 0.70 * initial_qty <= 0.72)
    #    WITHOUT hitting be_trigger and WITHOUT trim_order_id/partial_filled_qty_threshold MUST NOT move SL!
    g_state = {"poll": 0, "sl_moves": 0}

    def g_handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v2/positionRisk":
                g_state["poll"] += 1
                if g_state["poll"] <= 2:
                    amt = "10.0"
                elif g_state["poll"] <= 4:
                    amt = "7.0"  # 30% reduced (0.70 <= old 0.72 magic!) while mark=101.0 < be_trigger=103.0
                else:
                    amt = "0"
                return httpx.Response(
                    200,
                    json=[{"symbol": "SOLUSDT", "positionSide": "LONG", "positionAmt": amt, "entryPrice": "100.0", "markPrice": "101.0"}],
                )
            if path == "/fapi/v1/premiumIndex":
                return httpx.Response(200, json={"symbol": "SOLUSDT", "markPrice": "101.0"})
            if path == "/fapi/v1/klines":
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/openAlgoOrders":
                return httpx.Response(
                    200,
                    json=[{"algoId": 8001, "orderType": "STOP_MARKET", "side": "SELL", "positionSide": "LONG", "closePosition": True, "triggerPrice": "98.0"}],
                )
            if path == "/fapi/v1/openOrders":
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/exchangeInfo":
                return httpx.Response(200, json={"symbols": [{"symbol": "SOLUSDT", "filters": [{"filterType": "PRICE_FILTER", "tickSize": "0.01"}, {"filterType": "LOT_SIZE", "stepSize": "0.01", "minQty": "0.01"}]}]})
        if request.method == "POST" and path == "/fapi/v1/algoOrder":
            g_state["sl_moves"] += 1
            return httpx.Response(200, json={"algoId": 8002})
        if request.method == "DELETE" and path == "/fapi/v1/algoOrder":
            return httpx.Response(200, json={"code": "200"})
        return httpx.Response(200, json={})

    with BinanceClient(settings, transport=httpx.MockTransport(g_handler)) as client:
        planner = ActionPlanner(client, settings)
        res = planner.guard_position_breakeven(
            symbol="SOLUSDT",
            user_approval="验证废弃0.72魔数后30%减仓不误触保本",
            be_trigger=103.0,
            be_sl=100.18,
            position_side="LONG",
            poll_seconds=0.01,
            max_hours=0.05,
        )
        assert res["status"] == "POSITION_CLOSED"
        assert res["be_done"] is False
        assert g_state["sl_moves"] == 0


# ===========================================================================
# Group 8: cockpit.py /api/exit-policies + /api/health.exit_policies_active
#          + ws_hub -> LiveExitEngine.on_mark_batch E2E integration
# ===========================================================================


def test_08_cockpit_exit_policies_api_health_and_ws_hub_e2e(tmp_path: Path) -> None:
    moved_stops: list[str] = []
    algo_seq = {"n": 6000}

    def failing_ws_connect(*args: Any, **kwargs: Any) -> Any:
        raise OSError("offline unit test")

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v1/time":
                return httpx.Response(200, json={"serverTime": 1_700_000_000_000})
            if path == "/fapi/v1/listenKey":
                return httpx.Response(503, json={"code": -1001, "msg": "offline"})
            if path == "/fapi/v2/account":
                return httpx.Response(200, json={"totalMarginBalance": "100.0", "totalWalletBalance": "100.0", "availableBalance": "60.0"})
            if path == "/fapi/v2/positionRisk":
                return httpx.Response(
                    200,
                    json=[
                        {"symbol": "ALGOUSDT", "positionSide": "LONG", "positionAmt": "600.0", "entryPrice": "0.1000", "markPrice": "0.1060", "leverage": "20"}
                    ],
                )
            if path == "/fapi/v1/premiumIndex":
                return httpx.Response(200, json={"symbol": "ALGOUSDT", "markPrice": "0.1060"})
            if path == "/fapi/v1/openAlgoOrders":
                return httpx.Response(
                    200,
                    json=[{"algoId": 6000, "orderType": "STOP_MARKET", "side": "SELL", "positionSide": "LONG", "closePosition": True, "triggerPrice": "0.0950"}],
                )
            if path == "/fapi/v1/openOrders":
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/exchangeInfo":
                return httpx.Response(
                    200,
                    json={
                        "symbols": [
                            {
                                "symbol": "ALGOUSDT",
                                "filters": [
                                    {"filterType": "PRICE_FILTER", "tickSize": "0.0001"},
                                    {"filterType": "LOT_SIZE", "stepSize": "1", "minQty": "1"},
                                    {"filterType": "MIN_NOTIONAL", "notional": "5.0"},
                                ],
                            },
                            {
                                "symbol": "BTCUSDT",
                                "filters": [
                                    {"filterType": "PRICE_FILTER", "tickSize": "0.1"},
                                    {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                                    {"filterType": "MIN_NOTIONAL", "notional": "50.0"},
                                ],
                            },
                        ]
                    },
                )
            return httpx.Response(200, json={})

        if request.method == "POST" and path == "/fapi/v1/algoOrder":
            algo_seq["n"] += 1
            trig = str(request.url.params.get("triggerPrice") or request.url.params.get("stopPrice"))
            moved_stops.append(trig)
            return httpx.Response(200, json={"algoId": algo_seq["n"], "algoStatus": "NEW"})

        if request.method == "DELETE" and path == "/fapi/v1/algoOrder":
            return httpx.Response(200, json={"code": "200"})

        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    app = create_app(
        settings=settings,
        client_factory=lambda s: BinanceClient(s, transport=httpx.MockTransport(handler)),
        enable_embedded_guards=True,
        guard_client_factory=lambda: BinanceClient(settings, transport=httpx.MockTransport(handler)),
        enable_ws_hub=True,
        ws_connect_fn=failing_ws_connect,
    )

    with TestClient(app) as tc:
        assert app.state.exit_engine is app.state.guard_manager.exit_engine
        assert app.state.ws_hub is not None

        # 1) POST /api/exit-policies for ALGOUSDT ($60 -> 2-leg, creates LEGACY_FIXED_BE control shadow)
        resp = tc.post(
            "/api/exit-policies",
            json={
                "policy": {
                    "guard_key": "be_ALGOUSDT_LONG",
                    "symbol": "ALGOUSDT",
                    "position_side": "LONG",
                    "entry_price": 0.1000,
                    "initial_sl": 0.0950,
                    "half_risk_trigger": 0.1060,
                    "half_risk_sl": 0.0980,
                    "be_trigger": 0.1075,
                    "be_sl": 0.1002,
                    "trim_price": 0.1100,
                    "trim_ratio": 0.30,
                    "position_qty": 600.0,
                    "atr_1h": 0.0025,
                    "confirm_ticks": 3,
                    "tick_size": 0.0001,
                    "user_approval": "E2E测试启动M2_Champ策略",
                },
                "create_control_shadow": True,
                "equity_usdt": 100.0,
            },
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        assert body["ok"] is True
        assert body["fold_result"]["legs"] == 2
        assert body["fold_result"]["folded"] is False
        assert body["control_shadow_id"].startswith("ctrl_be_ALGOUSDT_LONG_")

        # 2) POST /api/exit-policies for BTCUSDT 100U -> automatically folds to 1 leg
        resp_btc = tc.post(
            "/api/exit-policies",
            json={
                "symbol": "BTCUSDT",
                "position_side": "LONG",
                "entry_price": 70000.0,
                "initial_sl": 68600.0,
                "trim_price": 72800.0,
                "trim_ratio": 0.30,
                "position_qty": 0.001,
                "equity_usdt": 100.0,
                "create_control_shadow": False,
            },
        )
        assert resp_btc.status_code == 200, resp_btc.text
        assert resp_btc.json()["fold_result"]["folded"] is True
        assert resp_btc.json()["policy"]["trim_price"] is None

        # 3) GET /api/exit-policies & GET /api/health
        ls = tc.get("/api/exit-policies")
        assert ls.status_code == 200
        assert ls.json()["count"] == 2

        h = tc.get("/api/health")
        assert h.status_code == 200
        hb = h.json()
        assert hb["exit_policies_active"] == 2
        assert len(hb["exit_policies"]) == 2
        assert "embedded_guards_active" in hb and "ws" in hb

        # 4) Drive WS public markPrice@arr@1s frames through ws_hub -> triggers LiveExitEngine.on_mark_batch!
        frame = {
            "stream": "!markPrice@arr@1s",
            "data": [{"e": "markPriceUpdate", "E": 1_700_000_001_000, "s": "ALGOUSDT", "p": "0.1062", "i": "0.1061", "r": "0.0001", "T": 1_700_010_000_000}],
        }
        # 2 frames -> anti-wick holds in INIT
        asyncio.run(app.state.ws_hub.handle_public_frame(frame))
        asyncio.run(app.state.ws_hub.handle_public_frame(frame))
        assert app.state.exit_engine.get_policy("be_ALGOUSDT_LONG").stage == "INIT"
        assert moved_stops == []

        # 3rd frame -> confirms HALF_RISK and moves cloud SL to 0.098!
        asyncio.run(app.state.ws_hub.handle_public_frame(frame))
        pol_after = app.state.exit_engine.get_policy("be_ALGOUSDT_LONG")
        assert pol_after.stage == "HALF_RISK"
        assert pol_after.current_sl == pytest.approx(0.098)
        assert len(moved_stops) == 1
        assert float(moved_stops[0]) == pytest.approx(0.098)

        # 5) DELETE /api/exit-policies/{guard_key}
        d1 = tc.delete("/api/exit-policies/be_ALGOUSDT_LONG")
        d2 = tc.delete("/api/exit-policies/be_BTCUSDT_LONG")
        assert d1.status_code == 200 and d1.json()["status"] == "STOPPED"
        assert d2.status_code == 200 and d2.json()["status"] == "STOPPED"
        assert tc.get("/api/health").json()["exit_policies_active"] == 0


# ===========================================================================
# Group 9: ExitPolicy position-closed orphan auto-cleanup & API-error safety
# ===========================================================================


def test_09_exit_policy_position_closed_orphan_cleanup_and_error_safety(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)

    class _FakeCloseClient:
        def __init__(self) -> None:
            self.positions: list[dict[str, Any]] = []
            self.raise_on_pos: bool = False
            self.canceled_algo: list[int] = []
            self.canceled_std: list[int] = []

        def get_futures_positions(self) -> list[dict[str, Any]]:
            if self.raise_on_pos:
                raise RuntimeError("transient network error")
            return list(self.positions)

        def get_futures_open_algo_orders(self, symbol: str) -> list[dict[str, Any]]:
            return [
                {"algoId": 101, "orderType": "TAKE_PROFIT_MARKET", "side": "BUY", "positionSide": "SHORT"},
                {"algoId": 102, "orderType": "TRAILING_STOP_MARKET", "side": "BUY", "positionSide": "SHORT"},
                # Opposite side LONG order must NEVER be touched!
                {"algoId": 999, "orderType": "STOP_MARKET", "side": "SELL", "positionSide": "LONG"},
            ]

        def get_futures_open_orders(self, symbol: str) -> list[dict[str, Any]]:
            return [
                {"orderId": 201, "type": "LIMIT", "side": "BUY", "positionSide": "SHORT", "reduceOnly": True},
                # Non-reduce entry order on opposite side must NEVER be touched!
                {"orderId": 202, "type": "LIMIT", "side": "BUY", "positionSide": "LONG", "reduceOnly": False},
            ]

        def cancel_futures_algo_order(self, symbol: str, algo_id: int, token: Any) -> dict[str, Any]:
            self.canceled_algo.append(int(algo_id))
            return {"code": 200}

        def cancel_futures_order(self, symbol: str, order_id: int, token: Any) -> dict[str, Any]:
            self.canceled_std.append(int(order_id))
            return {"status": "CANCELED"}

        def close(self) -> None:
            pass

    fake_cli = _FakeCloseClient()
    mgr = EmbeddedGuardManager(settings=settings, client_factory=lambda: fake_cli, state_store=store)
    try:
        mgr.start_exit_policy(
            {
                "guard_key": "be_NVDAUSDT_SHORT",
                "symbol": "NVDAUSDT",
                "position_side": "SHORT",
                "entry_price": 135.53,
                "initial_sl": 137.25,
                "half_risk_trigger": 133.47,
                "half_risk_sl": 136.22,
                "be_trigger": 132.50,
                "be_sl": 135.29,
                "atr_1h": 1.37,
                "position_qty": 4.54,
            },
            create_control_shadow=False,
        )

        # 1) API error must NEVER falsely close policy or cancel orders!
        fake_cli.raise_on_pos = True
        r_err = mgr.reconcile_exit_policy_if_flat("be_NVDAUSDT_SHORT", double_confirm_s=0.0)
        assert r_err["status"] == "CHECK_ERROR"
        assert mgr.exit_engine.get_policy("be_NVDAUSDT_SHORT") is not None
        assert fake_cli.canceled_algo == []

        # 2) Position still open -> STILL_OPEN, zero cancellations
        fake_cli.raise_on_pos = False
        fake_cli.positions = [{"symbol": "NVDAUSDT", "positionSide": "SHORT", "positionAmt": "-4.54"}]
        r_open = mgr.reconcile_exit_policy_if_flat("be_NVDAUSDT_SHORT", double_confirm_s=0.0)
        assert r_open["status"] == "STILL_OPEN"
        assert fake_cli.canceled_algo == []

        # 3) Position flat -> cancels ONLY SHORT closing orphans, preserves LONG orders, deactivates policy
        fake_cli.positions = []
        r_closed = mgr.reconcile_exit_policy_if_flat("be_NVDAUSDT_SHORT", double_confirm_s=0.0)
        assert r_closed["status"] == "CLOSED_CLEANED"
        assert fake_cli.canceled_algo == [101, 102]
        assert fake_cli.canceled_std == [201]
        assert mgr.exit_engine.get_policy("be_NVDAUSDT_SHORT") is None
        assert store.list_position_guards(active_only=True) == []
    finally:
        mgr.stop_all()


# ===========================================================================
# Group 10: Scorecard split-source AI / USER / MIXED attribution regression
# ===========================================================================


def test_10_scorecard_split_source_attribution_ai_user_mixed(tmp_path: Path) -> None:
    import json
    from binance_assistant.pulse import _build_symbol_source_map

    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)
    now_iso = "2026-12-23T12:00:00Z"

    # Seed audit_log: ANT=AI, NVDA=AI+USER(MIXED), XAU=USER
    audit_rows = [
        {"timestamp_utc": now_iso, "symbol": "ANTUSDT", "action": "futures_bracket", "status": "EXECUTED", "plan_id": "plan_ant", "user_approval": "纯AI自主决策 ANT空"},
        {"timestamp_utc": now_iso, "symbol": "NVDAUSDT", "action": "futures_bracket", "status": "EXECUTED", "plan_id": "plan_nvda_ai", "user_approval": "AI自主OCO开空"},
        {"timestamp_utc": now_iso, "symbol": "NVDAUSDT", "action": "futures_order", "status": "EXECUTED", "plan_id": "plan_nvda_u", "user_approval": "驾驶舱手动限价下单: NVDAUSDT SELL SHORT"},
        {"timestamp_utc": now_iso, "symbol": "XAUUSDT", "action": "futures_order", "status": "EXECUTED", "plan_id": "plan_xau_u", "user_approval": "用户口头指令：xau限价补0.06"},
    ]
    (settings.data_dir / "audit_log.jsonl").write_text(
        "\n".join(json.dumps(r, ensure_ascii=False) for r in audit_rows) + "\n",
        encoding="utf-8",
    )
    # Seed one tag so userTrades loop runs, plus simulate untagged cloud SL closing fill on ANT!
    store.tag_order("NVDAUSDT", 5001, "UD", track="USER_ADD")

    class _FakeTradeClient:
        def get_futures_user_trades(self, symbol: str, start_time_ms: int = 0, limit: int = 100) -> list[dict[str, Any]]:
            if symbol == "ANTUSDT":
                # Untagged cloud TP/SL exit fill (realizedPnl != 0) must NOT flip pure AI into USER/MIXED!
                return [{"orderId": 9001, "realizedPnl": "3.9790"}]
            if symbol == "NVDAUSDT":
                return [{"orderId": 5001, "realizedPnl": "0"}, {"orderId": 9002, "realizedPnl": "-8.01"}]
            if symbol == "XAUUSDT":
                return [{"orderId": 8001, "realizedPnl": "0"}]
            return []

    src_map, _ = _build_symbol_source_map(
        _FakeTradeClient(),  # type: ignore[arg-type]
        settings,
        {"ANTUSDT", "NVDAUSDT", "XAUUSDT"},
        start_ms=1_700_000_000_000,
        store=store,
    )
    assert src_map["ANTUSDT"] == "AI"
    assert src_map["NVDAUSDT"] == "MIXED"
    assert src_map["XAUUSDT"] == "USER"


# ===========================================================================
# Group 11: OCO fill auto-upgrades directly to 4-stage M2_Champ ExitPolicy
# ===========================================================================


def test_11_oco_fill_auto_upgrades_to_m2_champ_exit_policy(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)

    class _FakeOcoClient:
        def get_futures_positions(self, symbol: str | None = None) -> list[dict[str, Any]]:
            return [{"symbol": "XMRUSDT", "positionSide": "SHORT", "positionAmt": "-0.515", "entryPrice": "359.80"}]

        def get_futures_account(self) -> dict[str, Any]:
            return {"totalWalletBalance": "100.0", "totalMarginBalance": "105.0"}

        def get_futures_exchange_info(self) -> dict[str, Any]:
            return {
                "symbols": [
                    {
                        "symbol": "XMRUSDT",
                        "filters": [
                            {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                            {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                            {"filterType": "MIN_NOTIONAL", "notional": "5"},
                        ],
                    }
                ]
            }

        def get_futures_klines(self, symbol: str, interval: str, limit: int = 20) -> list[list[Any]]:
            # Synthetic 1h klines with ~5.0 TR
            return [[i * 3600000, "360", "363", "358", "360", "1000"] for i in range(20)]

        def close(self) -> None:
            pass

    mgr = EmbeddedGuardManager(settings=settings, client_factory=lambda: _FakeOcoClient(), state_store=store)
    try:
        res = mgr.start_m2_policy_from_oco_leg(
            {
                "symbol": "XMRUSDT",
                "position_side": "SHORT",
                "side": "SELL",
                "sl": 369.50,
                "tp1": 340.40,
                "tp1_ratio": 0.30,
                "be_trigger": 345.25,
                "be_sl": 359.15,
                "trail_cb": 2.8,
            },
            user_approval="OCO test auto M2_Champ",
        )
        assert res["ok"] is True
        pol = mgr.exit_engine.get_policy("be_XMRUSDT_SHORT")
        assert pol is not None
        assert pol.policy_version == "m2_champ_v1"
        assert pol.stage == "INIT"
        assert pol.entry_price == pytest.approx(359.80)
        assert pol.initial_sl == pytest.approx(369.50)
        assert pol.half_risk_trigger == pytest.approx(359.80 - 1.2 * 9.70)
        assert pol.half_risk_sl == pytest.approx(359.80 + 0.4 * 9.70)
        assert pol.control_shadow_id != ""
    finally:
        mgr.stop_all()
