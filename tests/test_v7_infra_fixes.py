"""v7 infra / silent-wiring fixes: radar whitelist gate, event pruning, guard wiring, lineage, TG instrumentation."""
from __future__ import annotations

import asyncio
import json
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest

from binance_assistant.config import Settings
from binance_assistant.guard_manager import EmbeddedGuardManager
from binance_assistant.state_store import (
    DeskStateStore,
    advance_order_lineage,
    default_state_store,
)
from binance_assistant.tg_intel import (
    infer_signal_direction,
    resolve_ref_price_at_post,
    screen_tg_signal,
)
from binance_assistant.ws_hub import BinanceWsHub, MicrostructureRadar


def _make_settings(tmp_path: Path, **overrides: Any) -> Settings:
    defaults: dict[str, Any] = {
        "binance_api_key": "test_key",
        "binance_api_secret": "test_secret",
        "allow_trading": True,
        "max_single_order_usdt": 1500.0,
        "max_futures_leverage": 50,
        "default_futures_leverage": 20,
        "plan_ttl_seconds": 180,
        "custom_data_dir": tmp_path / "data",
    }
    defaults.update(overrides)
    return Settings(_env_file=None, **defaults)


def _iso(dt: datetime) -> str:
    return dt.isoformat().replace("+00:00", "Z")


def _mark(sym: str, mark: float, index: float) -> dict[str, dict[str, Any]]:
    return {sym: {"symbol": sym, "mark_price": mark, "index_price": index, "funding_rate": 0.0}}


# ---------------------------------------------------------------------------
# 1) Radar whitelist gate
# ---------------------------------------------------------------------------


def _drive_basis_jump(radar: MicrostructureRadar, sym: str, t0: float) -> list[dict[str, Any]]:
    radar.on_mark_prices(_mark(sym, 100.0, 100.0), now_s=t0)
    return radar.on_mark_prices(_mark(sym, 100.6, 100.0), now_s=t0 + 10.0)  # +60 bps


def test_radar_suppresses_non_whitelist_but_alerts_core_and_active() -> None:
    radar = MicrostructureRadar(None)
    assert _drive_basis_jump(radar, "HEIUSDT", 1000.0) == []
    assert radar.suppressed_non_whitelist >= 1
    assert radar.alerts_emitted == 0

    core = _drive_basis_jump(radar, "BTCUSDT", 1000.0)
    assert len(core) == 1 and core[0]["event_type"] == "P1_BASIS_JUMP"

    # dynamic provider (positions U active OCO legs)
    radar2 = MicrostructureRadar(None, active_symbols_provider=lambda: {"HEIUSDT"})
    assert len(_drive_basis_jump(radar2, "HEIUSDT", 2000.0)) == 1
    assert _drive_basis_jump(radar2, "INITUSDT", 2000.0) == []


def test_radar_per_symbol_cooldown_floor_300s() -> None:
    radar = MicrostructureRadar(None, dedupe_seconds=1.0)
    assert radar.dedupe_seconds >= 300.0
    assert len(_drive_basis_jump(radar, "ETHUSDT", 1000.0)) == 1
    # same symbol 100s later: still cooling down
    radar.on_mark_prices(_mark("ETHUSDT", 100.0, 100.0), now_s=1100.0)
    assert radar.on_mark_prices(_mark("ETHUSDT", 100.7, 100.0), now_s=1110.0) == []


def test_ws_hub_non_whitelist_basis_jump_never_hits_agent_events(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)
    hub = BinanceWsHub(settings, client_factory=lambda: None, state_store=store)  # type: ignore[arg-type]

    def frame(sym: str, p: str, i: str) -> dict[str, Any]:
        return {
            "stream": "!markPrice@arr@1s",
            "data": [{"e": "markPriceUpdate", "E": 1, "s": sym, "p": p, "i": i, "r": "0.0001", "T": 2}],
        }

    async def _run() -> None:
        for sym in ("HEIUSDT", "ETHUSDT"):
            await hub.handle_public_frame(frame(sym, "100.0", "100.0"), now_s=1000.0)
            await hub.handle_public_frame(frame(sym, "100.7", "100.0"), now_s=1010.0)

    asyncio.run(_run())
    evs = store.list_events_since(0, limit=50)
    syms = {e["symbol"] for e in evs if e["event_type"] == "P1_BASIS_JUMP"}
    assert syms == {"ETHUSDT"}


def test_ws_hub_collects_active_symbols_from_guards_and_oco(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)
    store.upsert_oco_group(
        group_id="g1",
        candidates=[{"symbol": "FOOUSDT", "order_id": 5, "side": "BUY", "sl": 1.0}],
        user_approval="t",
    )
    hub = BinanceWsHub(settings, client_factory=lambda: None, state_store=store)  # type: ignore[arg-type]
    assert "FOOUSDT" in hub._collect_active_symbols()
    assert hub.radar.is_symbol_allowed("FOOUSDT")
    assert not hub.radar.is_symbol_allowed("BARUSDT")


# ---------------------------------------------------------------------------
# 2) prune_old_agent_events
# ---------------------------------------------------------------------------


def _backdate(store: DeskStateStore, seqs: list[int], hours: float) -> None:
    ts = _iso(datetime.now(timezone.utc) - timedelta(hours=hours))
    conn = sqlite3.connect(str(store.db_path))
    try:
        conn.executemany("UPDATE agent_events SET created_at = ? WHERE seq = ?", [(ts, s) for s in seqs])
        conn.commit()
    finally:
        conn.close()


def test_prune_old_agent_events_keeps_critical_pending(tmp_path: Path) -> None:
    store = default_state_store(tmp_path / "d")
    old = [store.push_event("P1_BASIS_JUMP", {}, symbol=f"S{i}USDT")["seq"] for i in range(30)]
    crit_pending = store.push_event("OCO_FILLED", {"x": 1}, symbol="AAAUSDT")["seq"]
    ws_pending = store.push_event("WS_DEGRADED_PROLONGED", {}, priority="P0_CRITICAL")["seq"]
    closed_pending = store.push_event("EXIT_POLICY_CLOSED", {}, symbol="BBBUSDT")["seq"]
    acked_old = store.push_event("P1_LIQ_SPIKE", {}, symbol="CCCUSDT")["seq"]
    store.ack_events(event_ids=[store.list_events_since(acked_old - 1, limit=1)[0]["event_id"]])
    with store._tx() as conn:
        conn.execute(
            "UPDATE agent_events SET acked_at = ? WHERE seq = ?",
            (_iso(datetime.now(timezone.utc) - timedelta(hours=48)), acked_old),
        )
    fresh = store.push_event("P1_LIQ_SPIKE", {}, symbol="DDDUSDT")["seq"]
    fresh_basis = [store.push_event("P1_BASIS_JUMP", {}, symbol=f"F{i}USDT")["seq"] for i in range(5)]

    _backdate(store, old + [crit_pending, ws_pending, closed_pending, acked_old], hours=48)
    deleted = store.prune_old_agent_events(max_age_hours=24.0, basis_jump_max_rows=3)

    left = {e["seq"] for e in store.list_events_since(0, limit=500)}
    assert crit_pending in left and ws_pending in left and closed_pending in left  # never lost
    assert fresh in left
    assert acked_old not in left
    assert not (set(old) & left)
    # basis jump flood capped to newest 3 rows
    assert sum(1 for s in fresh_basis if s in left) == 3
    assert fresh_basis[-1] in left
    assert deleted == len(old) + 1 + 2


def test_prune_flood_of_basis_jump_rows_capped(tmp_path: Path) -> None:
    store = default_state_store(tmp_path / "d2")
    for i in range(80):
        store.push_event("P1_BASIS_JUMP", {"i": i}, symbol=f"X{i}USDT")
    assert store.prune_old_agent_events(basis_jump_max_rows=40) == 40
    assert len(store.list_events_since(0, limit=1000)) == 40


def test_push_event_triggers_periodic_prune_every_200_calls(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    store = default_state_store(tmp_path / "d3")
    pruned_calls: list[int] = []
    orig_prune = store.prune_old_agent_events

    def _spy_prune(*args: Any, **kwargs: Any) -> int:
        pruned_calls.append(1)
        return orig_prune(*args, **kwargs)

    monkeypatch.setattr(store, "prune_old_agent_events", _spy_prune)
    store._push_event_count = 199
    store.push_event("P1_LIQ_SPIKE", {"k": 1}, symbol="BTCUSDT")
    assert len(pruned_calls) == 1


# ---------------------------------------------------------------------------
# 3) guard_manager wiring: push_event + ledger + M2 params + lineage
# ---------------------------------------------------------------------------


class _FakeClient:
    def __init__(self) -> None:
        self.positions: list[dict[str, Any]] = []
        self.algo_orders: list[dict[str, Any]] = []
        self.income: list[dict[str, Any]] = []

    def get_futures_positions(self, symbol: str | None = None) -> list[dict[str, Any]]:
        return list(self.positions)

    def get_futures_account(self) -> dict[str, Any]:
        return {"totalWalletBalance": "100", "totalMarginBalance": "100"}

    def get_futures_open_algo_orders(self, symbol: str) -> list[dict[str, Any]]:
        return list(self.algo_orders)

    def get_futures_open_orders(self, symbol: str) -> list[dict[str, Any]]:
        return []

    def get_futures_income(self, start_time_ms: int | None = None, limit: int = 1000) -> list[dict[str, Any]]:
        return list(self.income)

    def cancel_futures_algo_order(self, *a: Any, **k: Any) -> dict[str, Any]:
        return {}

    def cancel_futures_order(self, *a: Any, **k: Any) -> dict[str, Any]:
        return {}

    def close(self) -> None:
        pass


def test_exit_policy_closed_event_and_ledger_row_written(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)
    cli = _FakeClient()
    mgr = EmbeddedGuardManager(settings=settings, client_factory=lambda: cli, state_store=store)  # type: ignore[arg-type]
    try:
        store.tag_order("NVDAUSDT", 77, source="AI", track="A", plan_id="p1")
        mgr.start_exit_policy(
            {
                "symbol": "NVDAUSDT",
                "position_side": "SHORT",
                "entry_price": 135.53,
                "initial_sl": 137.25,
                "position_qty": 4.5,
            },
            create_control_shadow=False,
        )
        now_ms = int(datetime.now(timezone.utc).timestamp() * 1000) + 5000
        cli.income = [
            {"symbol": "NVDAUSDT", "incomeType": "REALIZED_PNL", "income": "-3.0", "time": now_ms},
            {"symbol": "NVDAUSDT", "incomeType": "COMMISSION", "income": "-0.2", "time": now_ms},
            {"symbol": "OTHERUSDT", "incomeType": "REALIZED_PNL", "income": "99", "time": now_ms},
        ]
        res = mgr.reconcile_exit_policy_if_flat("be_NVDAUSDT_SHORT", double_confirm_s=0.0)
        assert res["status"] == "CLOSED_CLEANED"
        assert not [e for e in res["errors"] if e.startswith(("push_event", "ledger"))]

        evs = [e for e in store.list_events_since(0, limit=50) if e["event_type"] == "EXIT_POLICY_CLOSED"]
        assert len(evs) == 1 and evs[0]["symbol"] == "NVDAUSDT"

        rows = store.list_trade_ledger(symbol="NVDAUSDT")
        assert len(rows) == 1
        assert rows[0]["status"] == "CLOSED"
        assert rows[0]["source"] == "AI_AUTONOMOUS"
        assert rows[0]["net_pnl_usdt"] == pytest.approx(-3.2)
        assert rows[0]["closed_at"]

        # idempotent upsert on repeated sync
        again = mgr.sync_closed_trade_to_ledger(symbol="NVDAUSDT", position_side="SHORT", realized_pnl_usdt=-3.0,
                                                commission_usdt=-0.2, trade_id=rows[0]["trade_id"])
        assert again is not None
        assert len(store.list_trade_ledger(symbol="NVDAUSDT")) == 1
    finally:
        mgr.stop_all()


def test_start_m2_policy_from_oco_leg_uses_build_params_and_trim_order_id(tmp_path: Path) -> None:
    from binance_assistant.sizing import build_m2_champ_policy_params

    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)
    cli = _FakeClient()
    cli.positions = [{"symbol": "ALGOUSDT", "positionSide": "LONG", "positionAmt": "500", "entryPrice": "0.1062"}]
    cli.algo_orders = [
        {"algoId": 9001, "orderType": "TAKE_PROFIT_MARKET", "side": "SELL", "positionSide": "LONG",
         "triggerPrice": "0.1150"},
        {"algoId": 9002, "orderType": "STOP_MARKET", "side": "SELL", "positionSide": "LONG", "triggerPrice": "0.1018"},
    ]
    mgr = EmbeddedGuardManager(settings=settings, client_factory=lambda: cli, state_store=store)  # type: ignore[arg-type]
    try:
        cand = {"symbol": "ALGOUSDT", "side": "BUY", "position_side": "LONG", "sl": 0.1018, "entry": 0.1062,
                "tp1": 0.1150, "executed_qty": 500}
        res = mgr.start_m2_policy_from_oco_leg(cand)
        assert res["trim_order_id"] == 9001  # discovered cloud TP1 (not the SL)
        pol = mgr.exit_engine.get_policy("be_ALGOUSDT_LONG")
        assert pol is not None and pol.trim_order_id == 9001
        assert pol.trim_price == pytest.approx(0.115)
        base = build_m2_champ_policy_params("ALGOUSDT", "LONG", 0.1062, 0.1018, 0.0, data_dir=settings.data_dir)
        assert pol.be_trigger == pytest.approx(base["be_trigger"])
        assert pol.chandelier_k_atr == pytest.approx(base["chandelier_k_atr"])
        assert pol.min_trail_cb_pct == pytest.approx(base["min_trail_cb_pct"])

        # explicit tp1_order_id on the candidate wins; no discovery needed
        cand2 = dict(cand, symbol="ALGOUSDT", tp1_order_id=777)
        cli.algo_orders = []
        res2 = mgr.start_m2_policy_from_oco_leg(cand2)
        assert res2["trim_order_id"] == 777
    finally:
        mgr.stop_all()


def test_trim_fill_via_ws_marks_policy_after_trim_order_persisted(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)
    cli = _FakeClient()
    cli.positions = [{"symbol": "ALGOUSDT", "positionSide": "LONG", "positionAmt": "500", "entryPrice": "0.1062"}]
    mgr = EmbeddedGuardManager(settings=settings, client_factory=lambda: cli, state_store=store)  # type: ignore[arg-type]
    try:
        mgr.start_m2_policy_from_oco_leg(
            {"symbol": "ALGOUSDT", "side": "BUY", "position_side": "LONG", "sl": 0.1018, "entry": 0.1062,
             "tp1": 0.115, "tp1_order_id": 4242, "executed_qty": 500}
        )
        mgr._on_ws_order_update_for_exit_engine(
            {"status": "FILLED", "order_id": 4242, "realized_pnl": 2.5, "executed_qty": 150}
        )
        pol = mgr.exit_engine.get_policy("be_ALGOUSDT_LONG")
        assert pol is not None and pol.trim_filled is True
        assert pol.realized_pnl_so_far == pytest.approx(2.5)
    finally:
        mgr.stop_all()


def test_rebind_preserves_origin_lineage_and_increments_reprice_count(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)
    mgr = EmbeddedGuardManager(settings=settings, client_factory=lambda: _FakeClient(), state_store=store)  # type: ignore[arg-type]
    try:
        cand = {"symbol": "ETHUSDT", "order_id": 100, "side": "BUY", "position_side": "LONG", "sl": 2900.0,
                "tp1": 3300.0, "entry_price": 3000.0, "source": "AI", "track": "A", "plan_id": "pl1"}
        mgr.start_oco_group(
            [cand],
            user_approval="test_lineage",
            group_id="gx",
            poll_seconds=30.0,
            persist=True,
            expire_hours=1.0,
            register_cockpit_be=False,
        )
        tag0 = store.get_order_tag("ETHUSDT", 100)
        assert tag0 is not None and tag0["meta"]["reprice_count"] == 0
        created0 = tag0["meta"]["origin_created_at"]

        mgr.rebind_oco_leg_order_id("ETHUSDT", 100, 101, new_price=2990.0)
        mgr.rebind_oco_leg_order_id("ETHUSDT", 101, 102, new_price=2980.0)

        leg = store.get_oco_group("gx")["candidates"][0]
        assert leg["order_id"] == 102 and leg["entry_price"] == pytest.approx(2980.0)
        assert leg["origin_order_id"] == 100
        assert leg["origin_entry_price"] == pytest.approx(3000.0)
        assert leg["origin_created_at"] == created0
        assert leg["origin_tp1"] == pytest.approx(3300.0)
        assert leg["reprice_count"] == 2 and leg["last_reprice_at"]

        tag2 = store.get_order_tag("ETHUSDT", 102)
        assert tag2 is not None
        m = tag2["meta"]
        assert m["origin_order_id"] == 100 and m["origin_created_at"] == created0
        assert m["origin_entry_price"] == pytest.approx(3000.0)
        assert m["reprice_count"] == 2 and m["rebound_from"] == 101

        # re-tagging the same order with bare meta must NOT reset lineage
        store.tag_order("ETHUSDT", 102, source="AI", meta={"note": "x"})
        m2 = store.get_order_tag("ETHUSDT", 102)["meta"]
        assert m2["reprice_count"] == 2 and m2["origin_created_at"] == created0 and m2["note"] == "x"
    finally:
        mgr.stop_all()


def test_advance_order_lineage_pure_function() -> None:
    first = advance_order_lineage(None, old_order_id=5, current_entry_price=10.0, current_tp1=12.0,
                                  created_at_fallback="2026-01-01T00:00:00Z")
    assert first["origin_order_id"] == 5 and first["reprice_count"] == 1
    second = advance_order_lineage(first, old_order_id=6, current_entry_price=9.9, current_tp1=11.0)
    assert second["origin_order_id"] == 5 and second["origin_entry_price"] == 10.0
    assert second["origin_created_at"] == "2026-01-01T00:00:00Z" and second["origin_tp1"] == 12.0
    assert second["reprice_count"] == 2


# ---------------------------------------------------------------------------
# 4) taxonomy + TG instrumentation
# ---------------------------------------------------------------------------


def test_asset_taxonomy_benchmarks_are_known_names() -> None:
    p = Path(__file__).resolve().parents[1] / "data" / "asset_taxonomy.json"
    tax = json.loads(p.read_text(encoding="utf-8"))
    benches = {str(m.get("benchmark")) for m in (tax.get("buckets") or {}).values() if isinstance(m, dict)}
    assert "HK_AI_BASKET" not in benches
    assert "CN_HK_AI_BASKET" in benches
    allowed = {"US_EQUITY_BASKET", "CN_HK_AI_BASKET", "None"}
    for b in benches:
        assert b in allowed or b.endswith("USDT"), b


def test_tg_screening_ref_price_and_direction_backward_compatible(tmp_path: Path) -> None:
    db = tmp_path / "legacy.db"
    # legacy DB without the new columns
    conn = sqlite3.connect(str(db))
    conn.executescript(
        """
        CREATE TABLE tg_messages (
            channel TEXT NOT NULL, message_id INTEGER NOT NULL, post_key TEXT NOT NULL,
            channel_title TEXT NOT NULL DEFAULT '', published_at TEXT NOT NULL DEFAULT '',
            text TEXT NOT NULL DEFAULT '', reply_to_id INTEGER, reply_text TEXT NOT NULL DEFAULT '',
            symbols_json TEXT NOT NULL DEFAULT '[]', has_photo INTEGER NOT NULL DEFAULT 0,
            has_video INTEGER NOT NULL DEFAULT 0, is_service INTEGER NOT NULL DEFAULT 0,
            views TEXT NOT NULL DEFAULT '', rule_verdict TEXT NOT NULL DEFAULT 'CANDIDATE',
            rule_reason TEXT NOT NULL DEFAULT '', llm_verdict TEXT NOT NULL DEFAULT '',
            llm_summary TEXT NOT NULL DEFAULT '', fetched_at TEXT NOT NULL,
            PRIMARY KEY (channel, message_id));
        """
    )
    conn.commit()
    conn.close()
    store = DeskStateStore(db)  # ALTER TABLE migration
    store.upsert_tg_messages(
        [
            {"channel": "c1", "message_id": 1, "text": "MU 做空 等反弹", "symbols": ["MU"]},
            {"channel": "c1", "message_id": 2, "text": "noise", "symbols": []},
        ]
    )
    # legacy positional call still works
    legacy = store.update_tg_screening("c1", 2, "NOISE", "ad")
    assert legacy is not None and legacy["ref_price_at_post"] is None and legacy["signal_direction"] is None

    upd = store.update_tg_screening("c1", 1, "signal", "MU short", ref_price_at_post=412.5, signal_direction="short")
    assert upd is not None
    assert upd["llm_verdict"] == "SIGNAL" and upd["ref_price_at_post"] == pytest.approx(412.5)
    assert upd["signal_direction"] == "SHORT"
    # later verdict refresh without new instrumentation keeps stored ref price
    keep = store.update_tg_screening("c1", 1, "SIGNAL", "again")
    assert keep is not None and keep["ref_price_at_post"] == pytest.approx(412.5)


def test_screen_tg_signal_infers_direction_and_ref_price_from_ws_marks(tmp_path: Path) -> None:
    store = default_state_store(tmp_path / "tg")
    store.upsert_tg_messages([{"channel": "c2", "message_id": 9, "text": "MU 做空 等待反弹入场", "symbols": ["MU"]}])
    marks = {"MUUSDT": {"mark_price": 405.1}}
    out = screen_tg_signal(store, "c2", 9, "SIGNAL", "MU short", mark_price_lookup=lambda s: marks.get(s))
    assert out is not None
    assert out["signal_direction"] == "SHORT" and out["ref_price_at_post"] == pytest.approx(405.1)

    assert infer_signal_direction("BTC long and short both") is None
    assert infer_signal_direction("看多 ETH") == "LONG"
    assert resolve_ref_price_at_post(["XYZ"], lambda s: None) is None
    assert resolve_ref_price_at_post(["MU"], lambda s: 3.5) == pytest.approx(3.5)
