from __future__ import annotations

import errno
import os
import sqlite3
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock

import pytest
from fastapi.testclient import TestClient

from binance_assistant.cockpit import create_app
from binance_assistant.config import Settings
from binance_assistant.desk_backup import (
    maintain,
    prune_old_snapshots,
    restore_drill,
    snapshot,
    verify,
    verify_with_sidecar,
)
from binance_assistant.state_store import DeskStateStore


def _iso_dt(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _isolated_settings(tmp_path: Path, allow_trading: bool = False) -> Settings:
    return Settings(
        _env_file=None,
        binance_api_key="test-key",
        binance_api_secret="test-secret",
        binance_testnet=True,
        allow_trading=allow_trading,
        custom_data_dir=tmp_path,
    )


def test_p0_not_hidden_behind_250_routine_events(tmp_path: Path) -> None:
    db = DeskStateStore(tmp_path / "desk.db")
    for i in range(250):
        db.push_event("P1_LIQ_SPIKE", {"i": i}, priority="P1_ACTIONABLE", symbol="BTCUSDT")
    p0 = db.push_event("WS_BE_HANDOFF_FAILED", {"sym": "ETHUSDT"}, priority="P0_CRITICAL", symbol="ETHUSDT")

    # SQL filter MUST run before LIMIT so P0 is immediately visible even behind 250 P1s
    p0_only = db.list_events_since(after_seq=0, min_priority="P0_CRITICAL", status="PENDING", limit=1)
    assert len(p0_only) == 1
    assert p0_only[0]["event_id"] == p0["event_id"]

    # Default wait_for_events_batch() MUST surface P0 immediately via independent p0_events lane
    # while main events stream advances strictly by seq with ZERO skipping and ZERO stalling!
    batch1 = db.wait_for_events_batch(after_seq=0, p0_after_seq=0, min_priority="P1_ACTIONABLE", timeout_seconds=0.1, limit=100)
    assert len(batch1["events"]) == 100
    assert batch1["p0_events"] == [p0]
    assert batch1["p0_next_after_seq"] == p0["seq"]
    assert batch1["p0_has_more"] is False
    assert batch1["next_after_seq"] == 100
    assert batch1["has_more"] is True

    # Finite-step static traversal drains ALL 251 events with ZERO ACK/resolve writes
    seen_all: list[int] = [e["seq"] for e in batch1["events"]]
    cursor = batch1["next_after_seq"]
    p0_cursor = batch1["p0_next_after_seq"]
    steps = 1
    while True:
        nxt = db.fetch_pending_batch(after_seq=cursor, p0_after_seq=p0_cursor, min_priority="P1_ACTIONABLE", limit=100)
        steps += 1
        assert steps <= 5
        seen_all.extend(e["seq"] for e in nxt["events"])
        assert nxt["p0_events"] == []  # P0 cursor already consumed seq 251
        if not nxt["has_more"]:
            break
        assert nxt["next_after_seq"] > cursor
        cursor = nxt["next_after_seq"]
        p0_cursor = nxt["p0_next_after_seq"]
    assert seen_all == list(range(1, 252))

    # Uncapped true pending counts & oldest timestamps
    assert db.pending_count() == 251
    summary = db.pending_summary()
    assert summary["total"] == 251
    assert summary["by_priority"]["P0_CRITICAL"] == 1
    assert summary["by_priority"]["P1_ACTIONABLE"] == 250
    assert summary["critical_pending"] == 1
    assert summary["oldest_pending_at"] is not None
    assert summary["oldest_critical_at"] == p0["created_at"]


@pytest.mark.parametrize(
    "n_p1,n_p0,limit",
    [
        (1, 1, 1),
        (1, 100, 100),
        (0, 101, 100),
    ],
)
def test_dual_cursor_pagination_never_stalls_on_static_queue(
    tmp_path: Path, n_p1: int, n_p0: int, limit: int
) -> None:
    """Queue pagination regression: static queue MUST traverse completely in finite steps
    without ANY ACK or resolve writes (1 P1 + 1 P0 @ limit=1, 1 P1 + 100 P0 @ limit=100, 101 P0 @ limit=100)."""
    db = DeskStateStore(tmp_path / f"stall_{n_p1}_{n_p0}_{limit}.db")
    p1_ids: list[str] = []
    p0_ids: list[str] = []
    for i in range(n_p1):
        p1_ids.append(db.push_event("P1_LIQ_SPIKE", {"i": i}, priority="P1_ACTIONABLE")["event_id"])
    for i in range(n_p0):
        p0_ids.append(db.push_event("WS_DEGRADED", {"i": i}, priority="P0_CRITICAL")["event_id"])

    expected_total = n_p1 + n_p0
    seen_main: list[str] = []
    seen_p0: list[str] = []
    main_cursor = 0
    p0_cursor = 0
    max_steps = (expected_total // limit) + 3

    for _ in range(max_steps):
        batch = db.fetch_pending_batch(
            after_seq=main_cursor,
            p0_after_seq=p0_cursor,
            min_priority="P1_ACTIONABLE",
            limit=limit,
        )
        seen_main.extend(e["event_id"] for e in batch["events"])
        seen_p0.extend(e["event_id"] for e in batch["p0_events"])
        if batch["events"]:
            assert batch["next_after_seq"] > main_cursor
            main_cursor = batch["next_after_seq"]
        if batch["p0_events"]:
            assert batch["p0_next_after_seq"] > p0_cursor
            p0_cursor = batch["p0_next_after_seq"]
        if not batch["has_more"] and not batch["p0_has_more"]:
            break
    else:
        pytest.fail(f"Pagination stalled: seen_main={len(seen_main)}/{expected_total}, seen_p0={len(seen_p0)}/{n_p0}")

    assert seen_main == p1_ids + p0_ids
    assert seen_p0 == p0_ids
    # Static queue was never mutated
    assert db.pending_count() == expected_total


def test_protected_events_refuse_routine_ack_and_require_resolve(tmp_path: Path) -> None:
    db = DeskStateStore(tmp_path / "desk.db")
    info = db.push_event("TEST_INFO", priority="P2_INFO")
    liq = db.push_event("P1_LIQ_SPIKE", priority="P1_ACTIONABLE", symbol="BTCUSDT")
    p0 = db.push_event("P1_BASIS_JUMP", priority="P0_CRITICAL", symbol="ETHUSDT")
    fill = db.push_event("OCO_FILLED", {"order_id": 123}, priority="P1_ACTIONABLE", symbol="ETHUSDT")

    # Ambiguous selector rejected — INCLUDING empty event_ids=[] paired with up_to_seq!
    with pytest.raises(ValueError):
        db.ack_events(up_to_seq=fill["seq"], event_ids=[info["event_id"]])
    with pytest.raises(ValueError):
        db.ack_events(up_to_seq=fill["seq"], event_ids=[])
    assert db.pending_count() == 4
    # Empty event_ids alone is a safe no-op
    assert db.ack_events(event_ids=[]) == 0
    assert db.pending_count() == 4
    # Bare string event_ids rejected
    with pytest.raises(ValueError):
        db.ack_events(event_ids=info["event_id"])  # type: ignore[arg-type]

    # Routine up_to_seq ACK closes only info + liq; protected p0 + fill stay PENDING
    assert db.ack_events(up_to_seq=fill["seq"]) == 2
    # Repeated ACK is idempotent
    assert db.ack_events(up_to_seq=fill["seq"]) == 0
    # Even explicit event_ids ACK cannot close protected events
    assert db.ack_events(event_ids=[p0["event_id"], fill["event_id"], info["event_id"]]) == 0
    assert db.pending_count() == 2

    # Resolve requires non-empty event_id, actor, note
    with pytest.raises(ValueError):
        db.resolve_event(p0["event_id"], "", "checked")
    with pytest.raises(ValueError):
        db.resolve_event(p0["event_id"], "operator", "   ")

    assert db.resolve_event(p0["event_id"], "operator", "hard_sl verified", actor_source="trusted_local") == 1
    # Already RESOLVED cannot be overwritten
    assert db.resolve_event(p0["event_id"], "other", "overwrite") == 0
    assert db.pending_count() == 1

    # Prune keeps recent RESOLVED audit trail (30d retention) AND still-PENDING OCO_FILLED
    db.prune_old_agent_events(max_age_hours=0.0, basis_jump_max_rows=0)
    resolved_rows = db.list_events_since(0, status="RESOLVED", limit=10)
    assert len(resolved_rows) == 1
    assert resolved_rows[0]["event_id"] == p0["event_id"]
    assert resolved_rows[0]["resolved_by"] == "operator"
    assert resolved_rows[0]["resolved_actor_source"] == "trusted_local"
    assert resolved_rows[0]["resolution_note"] == "hard_sl verified"
    assert db.pending_count() == 1


def test_market_signal_expiry_and_replay_after_expiry(tmp_path: Path) -> None:
    db = DeskStateStore(tmp_path / "desk.db")
    base_now = datetime(2026, 12, 25, 4, 0, 0, tzinfo=timezone.utc)

    old_liq = db.push_event("P1_LIQ_SPIKE", symbol="BTCUSDT", dedupe_key="liq:BTC", dedupe_window_seconds=600)
    old_basis = db.push_event("P1_BASIS_JUMP", symbol="ETHUSDT", dedupe_key="basis:ETH", dedupe_window_seconds=600)
    old_close = db.push_event("EXIT_POLICY_CLOSED", symbol="SOLUSDT")
    old_p0 = db.push_event("P1_LIQ_SPIKE", priority="P0_CRITICAL", symbol="XAUUSDT")

    old_ts = _iso_dt(base_now - timedelta(minutes=31))
    with db._tx() as conn:
        conn.execute(
            "UPDATE agent_events SET created_at = ? WHERE seq IN (?, ?, ?, ?)",
            (old_ts, old_liq["seq"], old_basis["seq"], old_close["seq"], old_p0["seq"]),
        )

    # Fresh signal must NOT expire
    fresh_ts = _iso_dt(base_now - timedelta(minutes=5))
    fresh_liq = db.push_event("P1_LIQ_SPIKE", symbol="SOLUSDT")
    with db._tx() as conn:
        conn.execute("UPDATE agent_events SET created_at = ? WHERE seq = ?", (fresh_ts, fresh_liq["seq"]))

    assert db.expire_market_events(ttl_minutes=30.0, now_utc=base_now) == 2
    assert db.expire_market_events(ttl_minutes=30.0, now_utc=base_now) == 0
    # Remaining PENDING: old_close, old_p0, fresh_liq
    assert db.pending_count() == 3

    # Replay after expiry with same dedupe_key MUST NOT be swallowed by EXPIRED row
    replayed = db.push_event("P1_LIQ_SPIKE", symbol="BTCUSDT", dedupe_key="liq:BTC", dedupe_window_seconds=3600)
    assert replayed.get("deduped") is not True
    assert replayed["event_id"] != old_liq["event_id"]
    assert db.pending_count() == 4


def test_online_wal_backup_verify_mirror_prune_and_restore_drill(tmp_path: Path) -> None:
    db = DeskStateStore(tmp_path / "prod" / "desk.db")
    primary_dir = tmp_path / "prod" / "desk_backups"
    mirror_dir = tmp_path / "offdisk_mirror"
    drill_dir = tmp_path / "restore_drill"

    # Keep an active reader open while WAL writes occur
    with db._connect():
        ev = db.push_event("OCO_FILLED", {"qty": 1.0}, symbol="ETHUSDT")
        snap_path = snapshot(db.db_path, primary_dir, mirror_folder=mirror_dir)

    digest = verify_with_sidecar(snap_path)
    mirror_snap = mirror_dir / snap_path.name
    assert mirror_snap.is_file()
    assert verify_with_sidecar(mirror_snap) == digest

    # Isolated restore drill succeeds without touching prod DB
    drill = restore_drill(snap_path, drill_dir)
    assert drill["ok"] is True
    assert drill["sha256"] == digest
    assert drill["table_counts"]["agent_events"] == 1
    assert DeskStateStore(Path(drill["restored_path"])).list_events_since(0)[0]["event_id"] == ev["event_id"]

    # Retention pruning deletes >14d old verified snapshots while keeping newest 1
    older = snapshot(db.db_path, primary_dir)
    old_mtime = time.time() - 20 * 86400
    os.utime(snap_path, (old_mtime, old_mtime))
    assert prune_old_snapshots(primary_dir, retention_days=14) == 1
    assert not snap_path.exists()
    assert not snap_path.with_suffix(".sha256").exists()
    assert older.exists()


def test_backup_fault_isolation_corrupt_disk_full_and_mirror_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = DeskStateStore(tmp_path / "desk.db")
    db.push_event("OCO_FILLED", symbol="BTCUSDT")
    snap_dir = tmp_path / "desk_backups"

    # 1) Missing source raises cleanly and leaves zero .part / .sha256 files
    with pytest.raises(sqlite3.Error):
        snapshot(tmp_path / "nonexistent.db", snap_dir)
    assert not list(tmp_path.rglob("*.part"))
    assert not list(snap_dir.glob("*.sha256"))

    # 2) Corrupted snapshot fails verify_with_sidecar
    good = snapshot(db.db_path, snap_dir)
    good.write_bytes(b"corrupted-not-sqlite")
    with pytest.raises((sqlite3.DatabaseError, ValueError)):
        verify(good)
    with pytest.raises((sqlite3.DatabaseError, ValueError)):
        verify_with_sidecar(good)

    # 3) Repeated disk-full backup failures MUST NOT block expiry, and recovery resets backup state!
    old_liq = db.push_event("P1_LIQ_SPIKE", symbol="ETHUSDT")
    with db._tx() as conn:
        conn.execute(
            "UPDATE agent_events SET created_at = ? WHERE seq = ?",
            (_iso_dt(datetime.now(timezone.utc) - timedelta(minutes=45)), old_liq["seq"]),
        )

    orig_snapshot = snapshot
    call_num = {"n": 0}

    def _flaky_snapshot(*args, **kwargs):
        call_num["n"] += 1
        if call_num["n"] <= 2:
            raise OSError(errno.ENOSPC, "No space left on device")
        return orig_snapshot(*args, **kwargs)

    monkeypatch.setattr("binance_assistant.desk_backup.snapshot", _flaky_snapshot)
    stop = Mock()
    stop.is_set.side_effect = [False, False, True]
    health: dict = {}
    maintain(db, stop, health, poll_seconds=0.05)
    # 2 consecutive backup failures, YET expiry ran twice and expired old_liq cleanly!
    assert health["tasks"]["backup"]["runs_failed"] == 2
    assert health["tasks"]["backup"]["consecutive_failures"] == 2
    assert "OSError" in str(health["tasks"]["backup"]["error"])
    assert health["tasks"]["expiry"]["runs_ok"] == 2
    assert health["tasks"]["expiry"]["error"] is None
    assert health["tasks"]["expiry"]["expired_total"] == 1
    assert health["last_heartbeat_utc"] is not None

    # 3rd cycle recovers backup cleanly without restarting process
    stop_recover = Mock()
    stop_recover.is_set.side_effect = [False, True]
    maintain(db, stop_recover, health, poll_seconds=0.05)
    assert health["tasks"]["backup"]["runs_ok"] == 1
    assert health["tasks"]["backup"]["consecutive_failures"] == 0
    assert health["tasks"]["backup"]["error"] is None
    assert health["error"] is None
    assert verify_with_sidecar(snap_dir / health["snapshot"])

    # 4) Mirror failure does NOT fail primary backup OR expiry inside maintain()
    monkeypatch.undo()

    def _mirror_fail(*_args, **_kwargs):
        raise PermissionError("mirror read-only")

    monkeypatch.setattr("binance_assistant.desk_backup._mirror_snapshot", _mirror_fail)
    stop2 = Mock()
    stop2.is_set.side_effect = [False, True]
    health2: dict = {}
    maintain(db, stop2, health2, mirror_folder=tmp_path / "bad_mirror", poll_seconds=0.05)
    assert health2["error"] is None
    assert health2["tasks"]["backup"]["error"] is None
    assert health2["tasks"]["expiry"]["runs_ok"] == 1
    assert health2["last_success_utc"] is not None
    assert "PermissionError" in str(health2["mirror_error"])
    assert "PermissionError" in str(health2["tasks"]["mirror"]["error"])
    assert verify_with_sidecar(snap_dir / health2["snapshot"])


def test_http_events_wait_ack_resolve_and_health_summary(tmp_path: Path) -> None:
    cfg = _isolated_settings(tmp_path, allow_trading=False)
    app = create_app(
        cfg,
        client_factory=lambda _: None,  # type: ignore[arg-type]
        enable_ws_hub=False,
        enable_embedded_guards=False,
        enable_maintenance=False,
    )
    db = app.state.state_store
    p0 = db.push_event("WS_DEGRADED", priority="P0_CRITICAL")
    fill = db.push_event("OCO_FILLED", priority="P1_ACTIONABLE", symbol="ETHUSDT")
    liq = db.push_event("P1_LIQ_SPIKE", priority="P1_ACTIONABLE", symbol="BTCUSDT")

    with TestClient(app) as client:
        # Independent P0 channel endpoint works cleanly
        p0_resp = client.get("/api/events/p0").json()
        assert p0_resp["count"] == 1
        assert p0_resp["events"][0]["event_id"] == p0["event_id"]

        # wait?ack=true only acks routine liq, never p0 or fill, and returns safe next_after_seq
        resp = client.get("/api/events/wait?ack=true&timeout=0.1")
        assert resp.status_code == 200
        wait_body = resp.json()
        assert wait_body["p0_events"][0]["event_id"] == p0["event_id"]
        assert "next_after_seq" in wait_body
        assert db.pending_count() == 2

        # Ambiguous ack rejected with 422 — INCLUDING empty event_ids=[] + up_to_seq!
        assert client.post("/api/events/ack", json={"up_to_seq": liq["seq"], "event_ids": [liq["event_id"]]}).status_code == 422
        assert client.post("/api/events/ack", json={"up_to_seq": liq["seq"], "event_ids": []}).status_code == 422
        assert client.post("/api/events/ack", json={}).status_code == 422
        assert client.post("/api/events/ack", json={"event_ids": "not-a-list"}).status_code == 422
        assert client.post("/api/events/ack", json={"up_to_seq": True}).status_code == 422
        assert db.pending_count() == 2

        # Invalid resolve rejected with 422
        assert client.post("/api/events/resolve", json={"event_id": p0["event_id"]}).status_code == 422

        # Resolve P0 explicitly — marks self_reported actor_source
        r1 = client.post(
            "/api/events/resolve",
            json={"event_id": p0["event_id"], "actor": "desk_operator", "note": "reconciled"},
        )
        assert r1.status_code == 200
        body1 = r1.json()
        assert body1["resolved"] == 1
        assert body1["actor_source"] == "self_reported"
        assert body1["pending_events"] == 1

        # Resolve fill
        r2 = client.post(
            "/api/events/resolve",
            json={"event_id": fill["event_id"], "actor": "desk_operator", "note": "sl verified"},
        )
        assert r2.status_code == 200
        assert r2.json()["pending_events"] == 0

        h = client.get("/api/health").json()
        assert h["pending_events"] == 0
        assert h["pending_events_summary"]["total"] == 0
        assert h["maintenance"]["enabled"] is False


def test_http_overview_force_bypasses_cache(tmp_path: Path) -> None:
    calls = {"n": 0}

    class _DummyClient:
        used_weight_1m = 0

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def get_futures_account(self):
            calls["n"] += 1
            return {
                "totalMarginBalance": str(100.0 + calls["n"]),
                "totalWalletBalance": str(100.0 + calls["n"]),
                "availableBalance": "90.0",
                "totalUnrealizedProfit": "0.0",
            }

        def get_futures_positions(self):
            return []

        def get_spot_account(self):
            return {"balances": []}

        def get_simple_earn_flexible_positions(self):
            return []

    cfg = _isolated_settings(tmp_path, allow_trading=False)
    app = create_app(
        cfg,
        client_factory=lambda _: _DummyClient(),  # type: ignore[arg-type]
        enable_ws_hub=False,
        enable_embedded_guards=False,
        enable_maintenance=False,
    )
    with TestClient(app) as client:
        r1 = client.get("/api/overview").json()
        r2 = client.get("/api/overview").json()
        assert calls["n"] == 1  # second call served from 20s cache
        assert r1["total_equity_usdt"] == r2["total_equity_usdt"]
        r3 = client.get("/api/overview?force=1").json()
        assert calls["n"] == 2  # force=1 bypassed cache for fresh position/protection check
        assert r3["total_equity_usdt"] > r2["total_equity_usdt"]
        assert r3["unprotected_positions"] == []


def test_http_maintenance_enabled_runs_backup_and_exposes_health(tmp_path: Path) -> None:
    cfg = _isolated_settings(tmp_path, allow_trading=False)
    app = create_app(
        cfg,
        client_factory=lambda _: None,  # type: ignore[arg-type]
        enable_ws_hub=False,
        enable_embedded_guards=False,
        enable_maintenance=True,
    )
    with TestClient(app) as client:
        deadline = time.monotonic() + 5.0
        health = {}
        while time.monotonic() < deadline:
            health = client.get("/api/health").json()
            if health.get("maintenance", {}).get("last_success_utc"):
                break
            time.sleep(0.05)
        maint = health["maintenance"]
        assert maint["enabled"] is True
        assert maint["error"] is None
        assert maint["snapshot"] is not None
        assert maint["backup_age_seconds"] is not None
        assert maint["free_bytes"] is not None and maint["free_bytes"] > 0
        snap_file = tmp_path / "desk_backups" / maint["snapshot"]
        assert verify_with_sidecar(snap_file) == maint["sha256"]
