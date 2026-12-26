from __future__ import annotations

import json
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator

PRIORITY_ORDER: dict[str, int] = {
    "P0_CRITICAL": 0,
    "P1_ACTIONABLE": 1,
    "P2_INFO": 2,
}


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _priority_rank(priority: str | None) -> int:
    if not priority:
        return 99
    return PRIORITY_ORDER.get(priority.strip().upper(), 1)


def _json_dumps(val: Any) -> str:
    return json.dumps(val, ensure_ascii=False, separators=(",", ":"))


# ---------------------------------------------------------------------------
# Order lineage (immutable origin fields across cancel + replace / reprice)
# ---------------------------------------------------------------------------

LINEAGE_IMMUTABLE_KEYS: tuple[str, ...] = (
    "origin_order_id",
    "origin_entry_price",
    "origin_created_at",
    "origin_tp1",
)

# Events that must never be pruned while still PENDING (unhandled real signals).
CRITICAL_PENDING_EVENT_TYPES: frozenset[str] = frozenset(
    {
        "OCO_FILLED",
        "OCO_MULTI_FILL",
        "WS_DEGRADED_PROLONGED",
        "WS_DEGRADED",
        "WS_BE_HANDOFF_FAILED",
        "CRITICAL_NAKED_POSITION",
        "EXIT_POLICY_CLOSED",
        "EXIT_POLICY_STAGE",
        "ORDER_FILLED",
    }
)
EXPIRABLE_MARKET_EVENT_TYPES: frozenset[str] = frozenset({"P1_LIQ_SPIKE", "P1_BASIS_JUMP"})
NOISY_EVENT_TYPES: frozenset[str] = frozenset({"P1_BASIS_JUMP"})


def init_order_lineage(
    *,
    order_id: int | None,
    entry_price: float | None = None,
    tp1: float | None = None,
    created_at: str | None = None,
    existing: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build first-order lineage fields (reprice_count=0). Existing origin_* values always win."""
    ex = existing or {}
    oid = ex.get("origin_order_id")
    ep = ex.get("origin_entry_price")
    ca = ex.get("origin_created_at")
    tp = ex.get("origin_tp1")
    out: dict[str, Any] = {
        "origin_order_id": int(oid) if oid not in (None, "", 0) else (int(order_id) if order_id else None),
        "origin_entry_price": float(ep) if ep is not None else (float(entry_price) if entry_price is not None else None),
        "origin_created_at": ca or created_at or _utc_now_iso(),
        "reprice_count": int(ex.get("reprice_count") or 0),
        "last_reprice_at": ex.get("last_reprice_at"),
        "origin_tp1": float(tp) if tp is not None else (float(tp1) if tp1 is not None else None),
    }
    return out


def advance_order_lineage(
    prev: dict[str, Any] | None,
    *,
    old_order_id: int,
    current_entry_price: float | None = None,
    current_tp1: float | None = None,
    created_at_fallback: str | None = None,
    now_iso: str | None = None,
) -> dict[str, Any]:
    """Return lineage after one more cancel+replace: origin_* inherited, reprice_count += 1."""
    base = init_order_lineage(
        order_id=old_order_id,
        entry_price=current_entry_price,
        tp1=current_tp1,
        created_at=created_at_fallback,
        existing=prev,
    )
    base["reprice_count"] = int(base.get("reprice_count") or 0) + 1
    base["last_reprice_at"] = now_iso or _utc_now_iso()
    return base


def _json_loads(raw: str | None, default: Any) -> Any:
    if not raw:
        return default
    try:
        return json.loads(raw)
    except Exception:
        return default


class DeskStateStore:
    """Single-source-of-truth SQLite WAL state store for the 8890 resident engine.

    Tables:
      - oco_groups: active & historical OCO racing groups (with candidate legs JSON)
      - position_guards: active & historical 1s BE/LOCK guards + persisted MFE/MAE + linked pyramid orders
      - agent_events: prioritized event queue for zero-token wakeup (`GET /api/events/wait`)
      - trade_ledger: round-trip attributed trades (`AI_AUTONOMOUS` / `USER_DIRECTED` / `USER_COCKPIT` / `USER_EXTERNAL`)
      - shadow_trades: counterfactual paper trades for strategy & execution validation
      - order_tags: `(symbol, order_id) -> {source, track, plan_id, client_order_id}` mapping
    """

    def __init__(self, db_path: Path | str) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._event_cond = threading.Condition(threading.Lock())
        self._push_event_count: int = 0
        self._init_schema()
        try:
            self.prune_old_agent_events()
        except Exception:
            pass

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(
            str(self.db_path),
            timeout=5.0,
            isolation_level=None,
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA busy_timeout=5000;")
            yield conn
        finally:
            conn.close()

    @contextmanager
    def _tx(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            with self._connect() as conn:
                conn.execute("BEGIN IMMEDIATE;")
                try:
                    yield conn
                    if conn.in_transaction:
                        conn.execute("COMMIT;")
                except Exception:
                    if conn.in_transaction:
                        try:
                            conn.execute("ROLLBACK;")
                        except Exception:
                            pass
                    raise

    def _init_schema(self) -> None:
        with self._lock:
            with self._connect() as conn:
                conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS oco_groups (
                    group_id TEXT PRIMARY KEY,
                    status TEXT NOT NULL DEFAULT 'RACING',
                    max_fills INTEGER NOT NULL DEFAULT 1,
                    poll_seconds REAL NOT NULL DEFAULT 3.0,
                    expire_hours REAL,
                    expires_at TEXT,
                    register_cockpit_be INTEGER NOT NULL DEFAULT 1,
                    user_approval TEXT NOT NULL DEFAULT '',
                    candidates_json TEXT NOT NULL DEFAULT '[]',
                    filled_json TEXT NOT NULL DEFAULT '[]',
                    result_json TEXT,
                    hosted_by TEXT NOT NULL DEFAULT 'cockpit_8890',
                    pid INTEGER NOT NULL DEFAULT 0,
                    started_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_oco_groups_status ON oco_groups(status);

                CREATE TABLE IF NOT EXISTS position_guards (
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
                    policy_version TEXT NOT NULL DEFAULT '',
                    policy_json TEXT NOT NULL DEFAULT '',
                    started_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_position_guards_sym_side
                    ON position_guards(symbol, position_side, active);

                CREATE TABLE IF NOT EXISTS agent_events (
                    seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    event_id TEXT NOT NULL UNIQUE,
                    priority TEXT NOT NULL DEFAULT 'P1_ACTIONABLE',
                    event_type TEXT NOT NULL,
                    symbol TEXT NOT NULL DEFAULT '',
                    dedupe_key TEXT,
                    payload_json TEXT NOT NULL DEFAULT '{}',
                    status TEXT NOT NULL DEFAULT 'PENDING',
                    created_at TEXT NOT NULL,
                    acked_at TEXT,
                    resolved_at TEXT,
                    resolved_by TEXT NOT NULL DEFAULT '',
                    resolved_actor_source TEXT NOT NULL DEFAULT '',
                    resolution_note TEXT NOT NULL DEFAULT ''
                );
                CREATE INDEX IF NOT EXISTS idx_agent_events_status_seq
                    ON agent_events(status, seq);
                CREATE INDEX IF NOT EXISTS idx_agent_events_dedupe
                    ON agent_events(dedupe_key, created_at);

                CREATE TABLE IF NOT EXISTS trade_ledger (
                    trade_id TEXT PRIMARY KEY,
                    symbol TEXT NOT NULL,
                    position_side TEXT NOT NULL DEFAULT 'BOTH',
                    source TEXT NOT NULL DEFAULT 'AI_AUTONOMOUS',
                    track TEXT NOT NULL DEFAULT 'A',
                    parent_trade_id TEXT,
                    plan_id TEXT NOT NULL DEFAULT '',
                    entry_order_id INTEGER,
                    entry_price REAL,
                    exit_price REAL,
                    quantity REAL,
                    initial_risk_usdt REAL,
                    realized_pnl_usdt REAL,
                    commission_usdt REAL,
                    funding_usdt REAL,
                    net_pnl_usdt REAL,
                    mfe_usdt REAL,
                    mae_usdt REAL,
                    capture_ratio REAL,
                    status TEXT NOT NULL DEFAULT 'OPEN',
                    meta_json TEXT NOT NULL DEFAULT '{}',
                    opened_at TEXT NOT NULL,
                    closed_at TEXT,
                    updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_trade_ledger_sym_status
                    ON trade_ledger(symbol, status, opened_at);

                CREATE TABLE IF NOT EXISTS shadow_trades (
                    shadow_id TEXT PRIMARY KEY,
                    hypothesis_id TEXT NOT NULL DEFAULT '',
                    variant TEXT NOT NULL DEFAULT '',
                    symbol TEXT NOT NULL,
                    side TEXT NOT NULL,
                    entry_price REAL NOT NULL,
                    stop_loss REAL NOT NULL,
                    take_profit REAL,
                    qty REAL NOT NULL DEFAULT 0.0,
                    risk_usdt REAL NOT NULL DEFAULT 0.0,
                    status TEXT NOT NULL DEFAULT 'OPEN',
                    exit_price REAL,
                    sim_pnl_usdt REAL,
                    sim_r REAL,
                    note TEXT NOT NULL DEFAULT '',
                    meta_json TEXT NOT NULL DEFAULT '{}',
                    created_at TEXT NOT NULL,
                    settled_at TEXT,
                    updated_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_shadow_trades_status
                    ON shadow_trades(status, symbol);

                CREATE TABLE IF NOT EXISTS order_tags (
                    symbol TEXT NOT NULL,
                    order_id INTEGER NOT NULL,
                    source TEXT NOT NULL,
                    track TEXT NOT NULL DEFAULT '',
                    plan_id TEXT NOT NULL DEFAULT '',
                    client_order_id TEXT NOT NULL DEFAULT '',
                    is_algo INTEGER NOT NULL DEFAULT 0,
                    oco_group_id TEXT NOT NULL DEFAULT '',
                    meta_json TEXT NOT NULL DEFAULT '{}',
                    created_at TEXT NOT NULL,
                    PRIMARY KEY (symbol, order_id)
                );
                CREATE INDEX IF NOT EXISTS idx_order_tags_client_id
                    ON order_tags(client_order_id);

                -- Apex Desk OS v8 (Batch C): Additive decision, evidence & attribution tables.
                -- Strictly additive: zero mutations to existing v7 tables or queries.
                CREATE TABLE IF NOT EXISTS fact_snapshots (
                    snapshot_id TEXT PRIMARY KEY,
                    content_sha256 TEXT NOT NULL,
                    as_of_utc TEXT NOT NULL,
                    available_at_utc TEXT NOT NULL,
                    schema_version TEXT NOT NULL DEFAULT 'v8.facts.1',
                    algo_version TEXT NOT NULL DEFAULT '',
                    payload_json TEXT NOT NULL,
                    coverage_json TEXT NOT NULL DEFAULT '{}',
                    data_gaps_json TEXT NOT NULL DEFAULT '[]',
                    created_at TEXT NOT NULL,
                    UNIQUE(content_sha256, as_of_utc)
                );
                CREATE INDEX IF NOT EXISTS idx_fact_snapshots_as_of
                    ON fact_snapshots(as_of_utc);

                CREATE TABLE IF NOT EXISTS decision_cards (
                    card_id TEXT PRIMARY KEY,
                    opportunity_id TEXT NOT NULL,
                    arm TEXT NOT NULL DEFAULT 'v8_live',
                    revision INTEGER NOT NULL DEFAULT 1,
                    snapshot_id TEXT NOT NULL,
                    parent_card_id TEXT,
                    symbol TEXT NOT NULL,
                    locked_at_utc TEXT NOT NULL,
                    expires_at_utc TEXT NOT NULL,
                    model_version TEXT NOT NULL DEFAULT '',
                    prompt_version TEXT NOT NULL DEFAULT '',
                    risk_version TEXT NOT NULL DEFAULT '',
                    trigger_source TEXT NOT NULL DEFAULT 'PULSE',
                    user_exposed INTEGER NOT NULL DEFAULT 0,
                    user_opinion_note TEXT NOT NULL DEFAULT '',
                    hypotheses_json TEXT NOT NULL,
                    chosen_action TEXT NOT NULL,
                    confidence_label TEXT NOT NULL DEFAULT 'UNESTIMATED',
                    confidence_prob REAL,
                    predicted_event TEXT NOT NULL DEFAULT '',
                    execution_params_json TEXT NOT NULL DEFAULT '{}',
                    params_digest TEXT NOT NULL DEFAULT '',
                    risk_budget_usdt REAL,
                    evidence_refs_json TEXT NOT NULL DEFAULT '[]',
                    status TEXT NOT NULL DEFAULT 'LOCKED',
                    created_at TEXT NOT NULL,
                    UNIQUE(opportunity_id, arm, revision)
                );
                CREATE INDEX IF NOT EXISTS idx_decision_cards_sym_time
                    ON decision_cards(symbol, locked_at_utc);
                CREATE INDEX IF NOT EXISTS idx_decision_cards_snapshot
                    ON decision_cards(snapshot_id);

                CREATE TABLE IF NOT EXISTS decision_events (
                    event_id TEXT PRIMARY KEY,
                    idempotency_key TEXT NOT NULL UNIQUE,
                    card_id TEXT NOT NULL DEFAULT '',
                    event_type TEXT NOT NULL,
                    symbol TEXT NOT NULL DEFAULT '',
                    plan_id TEXT NOT NULL DEFAULT '',
                    client_order_id TEXT NOT NULL DEFAULT '',
                    order_id INTEGER,
                    parent_order_id INTEGER,
                    trade_id TEXT NOT NULL DEFAULT '',
                    position_side TEXT NOT NULL DEFAULT '',
                    campaign_id TEXT NOT NULL DEFAULT '',
                    status TEXT NOT NULL DEFAULT 'RECORDED',
                    payload_json TEXT NOT NULL DEFAULT '{}',
                    occurred_at_utc TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_decision_events_card_time
                    ON decision_events(card_id, occurred_at_utc);
                CREATE INDEX IF NOT EXISTS idx_decision_events_coid
                    ON decision_events(client_order_id);

                CREATE TABLE IF NOT EXISTS execution_allocations (
                    allocation_id TEXT PRIMARY KEY,
                    account_alias TEXT NOT NULL DEFAULT 'main',
                    biz_type TEXT NOT NULL,
                    raw_record_key TEXT NOT NULL,
                    alloc_seq INTEGER NOT NULL DEFAULT 0,
                    symbol TEXT NOT NULL DEFAULT '',
                    position_side TEXT NOT NULL DEFAULT '',
                    campaign_id TEXT NOT NULL DEFAULT '',
                    card_id TEXT NOT NULL DEFAULT '',
                    source_cohort TEXT NOT NULL DEFAULT 'UNKNOWN',
                    raw_amount REAL NOT NULL,
                    asset TEXT NOT NULL DEFAULT 'USDT',
                    usdt_rate REAL NOT NULL DEFAULT 1.0,
                    usdt_amount REAL NOT NULL,
                    alloc_ratio REAL NOT NULL DEFAULT 1.0,
                    pending_reason TEXT NOT NULL DEFAULT '',
                    occurred_at_utc TEXT NOT NULL,
                    meta_json TEXT NOT NULL DEFAULT '{}',
                    created_at TEXT NOT NULL,
                    UNIQUE(account_alias, biz_type, raw_record_key, alloc_seq)
                );
                CREATE INDEX IF NOT EXISTS idx_exec_alloc_campaign
                    ON execution_allocations(campaign_id, occurred_at_utc);
                CREATE INDEX IF NOT EXISTS idx_exec_alloc_cohort
                    ON execution_allocations(source_cohort, occurred_at_utc);

                CREATE TABLE IF NOT EXISTS decision_reviews (
                    review_id TEXT PRIMARY KEY,
                    card_id TEXT NOT NULL,
                    reviewer TEXT NOT NULL,
                    phase TEXT NOT NULL,
                    revision INTEGER NOT NULL DEFAULT 1,
                    visible_material_version TEXT NOT NULL DEFAULT '',
                    is_blind INTEGER NOT NULL DEFAULT 1,
                    pre_trade_quality_json TEXT NOT NULL DEFAULT '{}',
                    post_trade_outcome_json TEXT NOT NULL DEFAULT '{}',
                    attribution_tags_json TEXT NOT NULL DEFAULT '[]',
                    counterfactual_json TEXT NOT NULL DEFAULT '{}',
                    uncertainty_note TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL,
                    UNIQUE(card_id, reviewer, phase, revision)
                );
                CREATE INDEX IF NOT EXISTS idx_decision_reviews_card
                    ON decision_reviews(card_id, phase);

                CREATE TABLE IF NOT EXISTS opportunity_universe (
                    record_id TEXT PRIMARY KEY,
                    snapshot_id TEXT NOT NULL,
                    symbol TEXT NOT NULL,
                    evaluated INTEGER NOT NULL DEFAULT 0,
                    card_id TEXT NOT NULL DEFAULT '',
                    skip_reason TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL,
                    UNIQUE(snapshot_id, symbol)
                );
                CREATE INDEX IF NOT EXISTS idx_opportunity_universe_snap
                    ON opportunity_universe(snapshot_id);

                CREATE TABLE IF NOT EXISTS tg_messages (
                    channel TEXT NOT NULL,
                    message_id INTEGER NOT NULL,
                    post_key TEXT NOT NULL,
                    channel_title TEXT NOT NULL DEFAULT '',
                    published_at TEXT NOT NULL DEFAULT '',
                    text TEXT NOT NULL DEFAULT '',
                    reply_to_id INTEGER,
                    reply_text TEXT NOT NULL DEFAULT '',
                    symbols_json TEXT NOT NULL DEFAULT '[]',
                    has_photo INTEGER NOT NULL DEFAULT 0,
                    has_video INTEGER NOT NULL DEFAULT 0,
                    is_service INTEGER NOT NULL DEFAULT 0,
                    views TEXT NOT NULL DEFAULT '',
                    rule_verdict TEXT NOT NULL DEFAULT 'CANDIDATE',
                    rule_reason TEXT NOT NULL DEFAULT '',
                    llm_verdict TEXT NOT NULL DEFAULT '',
                    llm_summary TEXT NOT NULL DEFAULT '',
                    fetched_at TEXT NOT NULL,
                    ref_price_at_post REAL,
                    signal_direction TEXT,
                    PRIMARY KEY (channel, message_id)
                );
                CREATE INDEX IF NOT EXISTS idx_tg_messages_pub
                    ON tg_messages(published_at DESC);
                CREATE INDEX IF NOT EXISTS idx_tg_messages_verdict
                    ON tg_messages(rule_verdict, llm_verdict, fetched_at DESC);
                """
            )
                pg_cols = {
                    str(r["name"])
                    for r in conn.execute("PRAGMA table_info(position_guards)").fetchall()
                }
                if "policy_version" not in pg_cols:
                    conn.execute(
                        "ALTER TABLE position_guards ADD COLUMN policy_version TEXT NOT NULL DEFAULT '';"
                    )
                if "policy_json" not in pg_cols:
                    conn.execute(
                        "ALTER TABLE position_guards ADD COLUMN policy_json TEXT NOT NULL DEFAULT '';"
                    )
                tg_cols = {
                    str(r["name"])
                    for r in conn.execute("PRAGMA table_info(tg_messages)").fetchall()
                }
                if "ref_price_at_post" not in tg_cols:
                    conn.execute("ALTER TABLE tg_messages ADD COLUMN ref_price_at_post REAL;")
                if "signal_direction" not in tg_cols:
                    conn.execute("ALTER TABLE tg_messages ADD COLUMN signal_direction TEXT;")
                ev_cols = {
                    str(r["name"])
                    for r in conn.execute("PRAGMA table_info(agent_events)").fetchall()
                }
                if "resolved_at" not in ev_cols:
                    conn.execute("ALTER TABLE agent_events ADD COLUMN resolved_at TEXT;")
                if "resolved_by" not in ev_cols:
                    conn.execute(
                        "ALTER TABLE agent_events ADD COLUMN resolved_by TEXT NOT NULL DEFAULT '';"
                    )
                if "resolved_actor_source" not in ev_cols:
                    conn.execute(
                        "ALTER TABLE agent_events ADD COLUMN resolved_actor_source TEXT NOT NULL DEFAULT '';"
                    )
                if "resolution_note" not in ev_cols:
                    conn.execute(
                        "ALTER TABLE agent_events ADD COLUMN resolution_note TEXT NOT NULL DEFAULT '';"
                    )

    # ------------------------------------------------------------------
    # Order Tags (Source / Track Attribution)
    # ------------------------------------------------------------------

    def tag_order(
        self,
        symbol: str,
        order_id: int,
        source: str,
        track: str = "",
        plan_id: str = "",
        client_order_id: str = "",
        *,
        is_algo: bool = False,
        oco_group_id: str = "",
        meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        sym = symbol.strip().upper()
        oid = int(order_id)
        now = _utc_now_iso()
        record = {
            "symbol": sym,
            "order_id": oid,
            "source": str(source or "EXT").strip().upper(),
            "track": str(track or "").strip().upper(),
            "plan_id": str(plan_id or "").strip(),
            "client_order_id": str(client_order_id or "").strip(),
            "is_algo": bool(is_algo),
            "oco_group_id": str(oco_group_id or "").strip(),
            "meta": dict(meta or {}),
            "created_at": now,
        }
        with self._tx() as conn:
            # Never let a re-tag reset immutable lineage fields (origin_* / reprice_count).
            prev_row = conn.execute(
                "SELECT meta_json FROM order_tags WHERE symbol = ? AND order_id = ?",
                (sym, oid),
            ).fetchone()
            if prev_row is not None:
                prev_meta = _json_loads(prev_row["meta_json"], {})
                if isinstance(prev_meta, dict):
                    for k in LINEAGE_IMMUTABLE_KEYS:
                        if prev_meta.get(k) is not None:
                            record["meta"][k] = prev_meta[k]
                    if prev_meta.get("reprice_count") is not None or record["meta"].get("reprice_count") is not None:
                        record["meta"]["reprice_count"] = max(
                            int(prev_meta.get("reprice_count") or 0),
                            int(record["meta"].get("reprice_count") or 0),
                        )
                    if record["meta"].get("last_reprice_at") is None and prev_meta.get("last_reprice_at"):
                        record["meta"]["last_reprice_at"] = prev_meta["last_reprice_at"]
            conn.execute(
                """
                INSERT INTO order_tags (
                    symbol, order_id, source, track, plan_id,
                    client_order_id, is_algo, oco_group_id, meta_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(symbol, order_id) DO UPDATE SET
                    source = excluded.source,
                    track = CASE WHEN excluded.track != '' THEN excluded.track ELSE order_tags.track END,
                    plan_id = CASE WHEN excluded.plan_id != '' THEN excluded.plan_id ELSE order_tags.plan_id END,
                    client_order_id = CASE WHEN excluded.client_order_id != '' THEN excluded.client_order_id ELSE order_tags.client_order_id END,
                    is_algo = excluded.is_algo,
                    oco_group_id = CASE WHEN excluded.oco_group_id != '' THEN excluded.oco_group_id ELSE order_tags.oco_group_id END,
                    meta_json = excluded.meta_json
                """,
                (
                    record["symbol"],
                    record["order_id"],
                    record["source"],
                    record["track"],
                    record["plan_id"],
                    record["client_order_id"],
                    1 if record["is_algo"] else 0,
                    record["oco_group_id"],
                    _json_dumps(record["meta"]),
                    now,
                ),
            )
        return record

    def _row_to_order_tag(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "symbol": row["symbol"],
            "order_id": int(row["order_id"]),
            "source": row["source"],
            "track": row["track"],
            "plan_id": row["plan_id"],
            "client_order_id": row["client_order_id"],
            "is_algo": bool(row["is_algo"]),
            "oco_group_id": row["oco_group_id"],
            "meta": _json_loads(row["meta_json"], {}),
            "created_at": row["created_at"],
        }

    def get_order_tag(self, symbol: str, order_id: int) -> dict[str, Any] | None:
        sym = symbol.strip().upper()
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM order_tags WHERE symbol = ? AND order_id = ?",
                (sym, int(order_id)),
            ).fetchone()
        return self._row_to_order_tag(row) if row is not None else None

    def list_order_tags(self, symbol: str | None = None, limit: int = 500) -> list[dict[str, Any]]:
        with self._connect() as conn:
            if symbol:
                rows = conn.execute(
                    "SELECT * FROM order_tags WHERE symbol = ? ORDER BY created_at DESC LIMIT ?",
                    (symbol.strip().upper(), max(1, int(limit))),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM order_tags ORDER BY created_at DESC LIMIT ?",
                    (max(1, int(limit)),),
                ).fetchall()
        return [self._row_to_order_tag(r) for r in rows]

    # ------------------------------------------------------------------
    # OCO Racing Groups
    # ------------------------------------------------------------------

    def _row_to_oco_group(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "group_id": row["group_id"],
            "status": row["status"],
            "max_fills": int(row["max_fills"]),
            "poll_seconds": float(row["poll_seconds"]),
            "expire_hours": float(row["expire_hours"]) if row["expire_hours"] is not None else None,
            "expires_at": row["expires_at"],
            "register_cockpit_be": bool(row["register_cockpit_be"]),
            "user_approval": row["user_approval"],
            "candidates": _json_loads(row["candidates_json"], []),
            "filled": _json_loads(row["filled_json"], []),
            "result": _json_loads(row["result_json"], None),
            "hosted_by": row["hosted_by"],
            "pid": int(row["pid"]),
            "started_at": row["started_at"],
            "updated_at": row["updated_at"],
        }

    def upsert_oco_group(
        self,
        group_id: str,
        candidates: list[dict[str, Any]],
        *,
        user_approval: str = "",
        max_fills: int = 1,
        poll_seconds: float = 3.0,
        expire_hours: float | None = 6.0,
        expires_at: str | None = None,
        register_cockpit_be: bool = True,
        status: str = "RACING",
        hosted_by: str = "cockpit_8890",
        pid: int = 0,
        filled: list[dict[str, Any]] | None = None,
        result: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        gid = group_id.strip()
        now_dt = datetime.now(timezone.utc)
        now = now_dt.isoformat().replace("+00:00", "Z")
        exp_iso = expires_at
        if exp_iso is None and expire_hours is not None and float(expire_hours) > 0:
            exp_iso = (now_dt + timedelta(hours=float(expire_hours))).isoformat().replace("+00:00", "Z")

        with self._tx() as conn:
            existing = conn.execute(
                "SELECT started_at FROM oco_groups WHERE group_id = ?",
                (gid,),
            ).fetchone()
            started_at = existing["started_at"] if existing is not None else now
            conn.execute(
                """
                INSERT INTO oco_groups (
                    group_id, status, max_fills, poll_seconds, expire_hours, expires_at,
                    register_cockpit_be, user_approval, candidates_json, filled_json,
                    result_json, hosted_by, pid, started_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(group_id) DO UPDATE SET
                    status = excluded.status,
                    max_fills = excluded.max_fills,
                    poll_seconds = excluded.poll_seconds,
                    expire_hours = excluded.expire_hours,
                    expires_at = excluded.expires_at,
                    register_cockpit_be = excluded.register_cockpit_be,
                    user_approval = excluded.user_approval,
                    candidates_json = excluded.candidates_json,
                    filled_json = excluded.filled_json,
                    result_json = excluded.result_json,
                    hosted_by = excluded.hosted_by,
                    pid = excluded.pid,
                    updated_at = excluded.updated_at
                """,
                (
                    gid,
                    status.strip().upper(),
                    int(max_fills),
                    float(poll_seconds),
                    float(expire_hours) if expire_hours is not None else None,
                    exp_iso,
                    1 if register_cockpit_be else 0,
                    user_approval,
                    _json_dumps(candidates),
                    _json_dumps(filled or []),
                    _json_dumps(result) if result is not None else None,
                    hosted_by,
                    int(pid),
                    started_at,
                    now,
                ),
            )
            row = conn.execute("SELECT * FROM oco_groups WHERE group_id = ?", (gid,)).fetchone()
        assert row is not None
        return self._row_to_oco_group(row)

    def get_oco_group(self, group_id: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM oco_groups WHERE group_id = ?",
                (group_id.strip(),),
            ).fetchone()
        return self._row_to_oco_group(row) if row is not None else None

    def list_active_oco_groups(self) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT * FROM oco_groups
                WHERE status IN ('ARMED', 'RACING', 'FILL_DETECTED', 'SETTLING')
                ORDER BY started_at DESC
                """
            ).fetchall()
        return [self._row_to_oco_group(r) for r in rows]

    def update_oco_leg_order_id(
        self,
        symbol: str,
        old_order_id: int,
        new_order_id: int,
        *,
        new_price: float | None = None,
        group_id: str | None = None,
    ) -> list[dict[str, Any]]:
        """Atomically rebind an active OCO leg from old_order_id to new_order_id."""
        sym = symbol.strip().upper()
        old_oid = int(old_order_id)
        new_oid = int(new_order_id)
        now = _utc_now_iso()
        updated_groups: list[dict[str, Any]] = []

        with self._tx() as conn:
            if group_id:
                rows = conn.execute(
                    "SELECT * FROM oco_groups WHERE group_id = ? AND status IN ('ARMED', 'RACING', 'FILL_DETECTED', 'SETTLING')",
                    (group_id.strip(),),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM oco_groups WHERE status IN ('ARMED', 'RACING', 'FILL_DETECTED', 'SETTLING')"
                ).fetchall()
            for row in rows:
                cands = _json_loads(row["candidates_json"], [])
                changed = False
                for c in cands:
                    if (
                        str(c.get("symbol", "")).upper() == sym
                        and int(c.get("order_id", 0) or 0) == old_oid
                    ):
                        # Immutable lineage: inherit origin_*, reprice_count += 1 (never reset)
                        c.update(
                            advance_order_lineage(
                                c,
                                old_order_id=old_oid,
                                current_entry_price=c.get("entry_price"),
                                current_tp1=c.get("tp1"),
                                created_at_fallback=str(row["started_at"] or "") or None,
                                now_iso=now,
                            )
                        )
                        c["order_id"] = new_oid
                        if new_price is not None:
                            c["entry_price"] = float(new_price)
                        c["rebound_from_order_id"] = old_oid
                        c["rebound_at"] = now
                        changed = True
                if changed:
                    conn.execute(
                        "UPDATE oco_groups SET candidates_json = ?, updated_at = ? WHERE group_id = ?",
                        (_json_dumps(cands), now, row["group_id"]),
                    )
                    fresh = conn.execute(
                        "SELECT * FROM oco_groups WHERE group_id = ?",
                        (row["group_id"],),
                    ).fetchone()
                    if fresh is not None:
                        updated_groups.append(self._row_to_oco_group(fresh))
        return updated_groups

    def close_oco_group(
        self,
        group_id: str,
        status: str = "COMPLETED_SINGLE",
        result: dict[str, Any] | None = None,
        filled: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any] | None:
        gid = group_id.strip()
        now = _utc_now_iso()
        with self._tx() as conn:
            row = conn.execute("SELECT * FROM oco_groups WHERE group_id = ?", (gid,)).fetchone()
            if row is None:
                return None
            new_filled = _json_dumps(filled) if filled is not None else row["filled_json"]
            new_res = _json_dumps(result) if result is not None else row["result_json"]
            conn.execute(
                """
                UPDATE oco_groups
                SET status = ?, filled_json = ?, result_json = ?, updated_at = ?
                WHERE group_id = ?
                """,
                (status.strip().upper(), new_filled, new_res, now, gid),
            )
            fresh = conn.execute("SELECT * FROM oco_groups WHERE group_id = ?", (gid,)).fetchone()
        return self._row_to_oco_group(fresh) if fresh is not None else None

    # ------------------------------------------------------------------
    # Position Guards (BE/LOCK + Persisted Peak/Trough PnL + Linked Pyramids)
    # ------------------------------------------------------------------

    def _row_to_position_guard(self, row: sqlite3.Row) -> dict[str, Any]:
        spec = _json_loads(row["spec_json"], {})
        row_keys = set(row.keys())
        raw_policy_json = str(row["policy_json"] or "") if "policy_json" in row_keys else ""
        parsed_policy = _json_loads(raw_policy_json, None) if raw_policy_json else None
        if parsed_policy is not None and not isinstance(parsed_policy, dict):
            parsed_policy = None
        policy_version = str(row["policy_version"] or "") if "policy_version" in row_keys else ""
        return {
            "guard_key": row["guard_key"],
            "symbol": row["symbol"],
            "position_side": row["position_side"],
            "worker_token": row["worker_token"],
            "be_trigger": row["be_trigger"],
            "be_sl": row["be_sl"],
            "lock_trigger": row["lock_trigger"],
            "lock_sl": row["lock_sl"],
            "fee_buffer_bps": float(row["fee_buffer_bps"]),
            "poll_seconds": float(row["poll_seconds"]),
            "max_hours": float(row["max_hours"]),
            "clean_orphans_on_close": bool(row["clean_orphans_on_close"]),
            "stage": row["stage"],
            "user_approval": row["user_approval"],
            "linked_pyramid_orders": _json_loads(row["linked_pyramid_orders_json"], []),
            "peak_pnl_usdt": float(row["peak_pnl_usdt"] or 0.0),
            "trough_pnl_usdt": float(row["trough_pnl_usdt"] or 0.0),
            "peak_price": row["peak_price"],
            "trough_price": row["trough_price"],
            "active": bool(row["active"]),
            "hosted_by": row["hosted_by"],
            "pid": int(row["pid"]),
            "spec": spec,
            "policy_version": policy_version,
            "policy": parsed_policy,
            "policy_json": raw_policy_json,
            "started_at": row["started_at"],
            "updated_at": row["updated_at"],
        }

    def upsert_position_guard(
        self,
        guard_key: str,
        spec: dict[str, Any],
        *,
        stage: str | None = None,
        active: bool = True,
        linked_pyramid_orders: list[dict[str, Any]] | None = None,
        policy_version: str = "",
        policy_json: str | dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        gkey = guard_key.strip()
        sym = str(spec.get("symbol") or "").strip().upper()
        ps = str(spec.get("position_side") or "BOTH").strip().upper()
        now = _utc_now_iso()

        with self._tx() as conn:
            existing = conn.execute(
                "SELECT * FROM position_guards WHERE guard_key = ?",
                (gkey,),
            ).fetchone()
            prev_linked = (
                _json_loads(existing["linked_pyramid_orders_json"], [])
                if existing is not None
                else []
            )
            eff_linked = linked_pyramid_orders if linked_pyramid_orders is not None else prev_linked
            peak_pnl = float(existing["peak_pnl_usdt"] or 0.0) if existing is not None else 0.0
            trough_pnl = float(existing["trough_pnl_usdt"] or 0.0) if existing is not None else 0.0
            peak_px = existing["peak_price"] if existing is not None else None
            trough_px = existing["trough_price"] if existing is not None else None
            started_at = (
                str(spec.get("started_at") or existing["started_at"])
                if existing is not None
                else str(spec.get("started_at") or now)
            )
            eff_stage = stage or (existing["stage"] if existing is not None else "WATCHING_BE")

            prev_pver = str(existing["policy_version"] or "") if existing is not None else ""
            prev_pjson = str(existing["policy_json"] or "") if existing is not None else ""
            if policy_json is None:
                eff_policy_json = prev_pjson
                eff_policy_version = str(policy_version).strip() if policy_version else prev_pver
            elif isinstance(policy_json, dict):
                eff_policy_json = _json_dumps(policy_json)
                eff_policy_version = str(
                    policy_version or policy_json.get("policy_version") or prev_pver
                ).strip()
            else:
                eff_policy_json = str(policy_json)
                eff_policy_version = str(policy_version or prev_pver).strip()

            conn.execute(
                """
                INSERT INTO position_guards (
                    guard_key, symbol, position_side, worker_token,
                    be_trigger, be_sl, lock_trigger, lock_sl,
                    fee_buffer_bps, poll_seconds, max_hours, clean_orphans_on_close,
                    stage, user_approval, linked_pyramid_orders_json,
                    peak_pnl_usdt, trough_pnl_usdt, peak_price, trough_price,
                    active, hosted_by, pid, spec_json, policy_version, policy_json,
                    started_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(guard_key) DO UPDATE SET
                    symbol = excluded.symbol,
                    position_side = excluded.position_side,
                    worker_token = excluded.worker_token,
                    be_trigger = excluded.be_trigger,
                    be_sl = excluded.be_sl,
                    lock_trigger = excluded.lock_trigger,
                    lock_sl = excluded.lock_sl,
                    fee_buffer_bps = excluded.fee_buffer_bps,
                    poll_seconds = excluded.poll_seconds,
                    max_hours = excluded.max_hours,
                    clean_orphans_on_close = excluded.clean_orphans_on_close,
                    stage = excluded.stage,
                    user_approval = excluded.user_approval,
                    linked_pyramid_orders_json = excluded.linked_pyramid_orders_json,
                    active = excluded.active,
                    hosted_by = excluded.hosted_by,
                    pid = excluded.pid,
                    spec_json = excluded.spec_json,
                    policy_version = excluded.policy_version,
                    policy_json = excluded.policy_json,
                    updated_at = excluded.updated_at
                """,
                (
                    gkey,
                    sym,
                    ps,
                    str(spec.get("worker_token") or ""),
                    spec.get("be_trigger"),
                    spec.get("be_sl"),
                    spec.get("lock_trigger"),
                    spec.get("lock_sl"),
                    float(spec.get("fee_buffer_bps", 12.0)),
                    float(spec.get("poll_seconds", 1.0)),
                    float(spec.get("max_hours", 72.0)),
                    1 if spec.get("clean_orphans_on_close", True) else 0,
                    eff_stage,
                    str(spec.get("user_approval") or ""),
                    _json_dumps(eff_linked),
                    peak_pnl,
                    trough_pnl,
                    peak_px,
                    trough_px,
                    1 if active else 0,
                    str(spec.get("hosted_by") or "cockpit_8890"),
                    int(spec.get("pid") or 0),
                    _json_dumps(spec),
                    eff_policy_version,
                    eff_policy_json,
                    started_at,
                    now,
                ),
            )
            row = conn.execute(
                "SELECT * FROM position_guards WHERE guard_key = ?",
                (gkey,),
            ).fetchone()
        assert row is not None
        return self._row_to_position_guard(row)

    def update_guard_policy(
        self,
        guard_key: str,
        policy_version: str,
        policy_dict: dict[str, Any] | str,
    ) -> dict[str, Any] | None:
        """Persist updated ExitPolicy JSON (and telemetry columns) for a position guard."""
        gkey = guard_key.strip()
        if isinstance(policy_dict, dict):
            p_dict: dict[str, Any] | None = dict(policy_dict)
            eff_ver = str(policy_version or p_dict.get("policy_version") or "").strip()
            if eff_ver and not p_dict.get("policy_version"):
                p_dict["policy_version"] = eff_ver
            raw_json = _json_dumps(p_dict)
        else:
            raw_json = str(policy_dict or "")
            parsed = _json_loads(raw_json, None)
            p_dict = parsed if isinstance(parsed, dict) else None
            eff_ver = str(
                policy_version or (p_dict.get("policy_version") if p_dict else "") or ""
            ).strip()

        now = _utc_now_iso()
        with self._tx() as conn:
            existing = conn.execute(
                "SELECT * FROM position_guards WHERE guard_key = ?",
                (gkey,),
            ).fetchone()

            stage_val = (
                str(p_dict.get("stage") or "").strip().upper()
                if p_dict and p_dict.get("stage")
                else None
            )
            peak_px = p_dict.get("peak_price") if p_dict else None
            trough_px = p_dict.get("trough_price") if p_dict else None
            peak_pnl = p_dict.get("peak_combined_pnl") if p_dict else None

            if existing is None:
                if not p_dict or not p_dict.get("symbol"):
                    return None
                sym = str(p_dict.get("symbol") or "").strip().upper()
                ps = str(p_dict.get("position_side") or "BOTH").strip().upper()
                eff_stage = stage_val or "INIT"
                eff_active = 0 if eff_stage == "CLOSED" else 1
                conn.execute(
                    """
                    INSERT INTO position_guards (
                        guard_key, symbol, position_side,
                        be_trigger, be_sl, lock_trigger, lock_sl,
                        stage, user_approval,
                        peak_pnl_usdt, peak_price, trough_price,
                        active, spec_json, policy_version, policy_json,
                        started_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        gkey,
                        sym,
                        ps,
                        p_dict.get("be_trigger"),
                        p_dict.get("be_sl"),
                        p_dict.get("lock_trigger"),
                        p_dict.get("lock_sl"),
                        eff_stage,
                        str(p_dict.get("user_approval") or ""),
                        float(peak_pnl or 0.0),
                        float(peak_px) if (peak_px is not None and float(peak_px) > 0) else None,
                        float(trough_px) if (trough_px is not None and float(trough_px) > 0) else None,
                        eff_active,
                        _json_dumps({"symbol": sym, "position_side": ps, "entry_price": p_dict.get("entry_price")}),
                        eff_ver,
                        raw_json,
                        now,
                        now,
                    ),
                )
            else:
                new_stage = stage_val or existing["stage"]
                new_active = 0 if new_stage == "CLOSED" else int(existing["active"])
                new_peak_px = (
                    float(peak_px)
                    if (peak_px is not None and float(peak_px) > 0)
                    else existing["peak_price"]
                )
                new_trough_px = (
                    float(trough_px)
                    if (trough_px is not None and float(trough_px) > 0)
                    else existing["trough_price"]
                )
                new_peak_pnl = (
                    max(float(existing["peak_pnl_usdt"] or 0.0), float(peak_pnl))
                    if peak_pnl is not None
                    else float(existing["peak_pnl_usdt"] or 0.0)
                )
                conn.execute(
                    """
                    UPDATE position_guards
                    SET policy_version = ?, policy_json = ?,
                        stage = ?, active = ?,
                        peak_pnl_usdt = ?, peak_price = ?, trough_price = ?,
                        updated_at = ?
                    WHERE guard_key = ?
                    """,
                    (
                        eff_ver,
                        raw_json,
                        new_stage,
                        new_active,
                        new_peak_pnl,
                        new_peak_px,
                        new_trough_px,
                        now,
                        gkey,
                    ),
                )
            fresh = conn.execute(
                "SELECT * FROM position_guards WHERE guard_key = ?",
                (gkey,),
            ).fetchone()
        return self._row_to_position_guard(fresh) if fresh is not None else None

    def get_guard_policy(self, guard_key: str) -> dict[str, Any] | None:
        """Return parsed ExitPolicy dict for guard_key, or None if not set."""
        with self._connect() as conn:
            row = conn.execute(
                "SELECT policy_version, policy_json FROM position_guards WHERE guard_key = ?",
                (guard_key.strip(),),
            ).fetchone()
        if row is None:
            return None
        raw = row["policy_json"]
        if not raw:
            return None
        parsed = _json_loads(raw, None)
        if not isinstance(parsed, dict):
            return None
        if row["policy_version"] and not parsed.get("policy_version"):
            parsed["policy_version"] = row["policy_version"]
        return parsed

    def get_position_guard(self, guard_key: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM position_guards WHERE guard_key = ?",
                (guard_key.strip(),),
            ).fetchone()
        return self._row_to_position_guard(row) if row is not None else None

    def list_position_guards(self, active_only: bool = True) -> list[dict[str, Any]]:
        with self._connect() as conn:
            if active_only:
                rows = conn.execute(
                    "SELECT * FROM position_guards WHERE active = 1 ORDER BY started_at DESC"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM position_guards ORDER BY updated_at DESC"
                ).fetchall()
        return [self._row_to_position_guard(r) for r in rows]

    def deactivate_position_guard(
        self,
        guard_key: str,
        *,
        stage: str = "CLOSED",
        expected_token: str | None = None,
    ) -> None:
        now = _utc_now_iso()
        with self._tx() as conn:
            if expected_token:
                conn.execute(
                    """
                    UPDATE position_guards
                    SET active = 0, stage = ?, updated_at = ?
                    WHERE guard_key = ? AND worker_token = ?
                    """,
                    (stage, now, guard_key.strip(), expected_token),
                )
            else:
                conn.execute(
                    """
                    UPDATE position_guards
                    SET active = 0, stage = ?, updated_at = ?
                    WHERE guard_key = ?
                    """,
                    (stage, now, guard_key.strip()),
                )

    def update_guard_pnl_extremes(
        self,
        symbol: str,
        position_side: str,
        current_pnl: float,
        *,
        mark_price: float | None = None,
        entry_price: float | None = None,
        guard_key: str | None = None,
    ) -> dict[str, Any]:
        """Persist MFE/MAE (peak_pnl_usdt / trough_pnl_usdt) so cockpit restarts never lose peaks."""
        sym = symbol.strip().upper()
        ps = (position_side or "BOTH").strip().upper()
        gkey = guard_key or f"be_{sym}_{ps}"
        pnl_val = float(current_pnl)
        px_val = float(mark_price) if (mark_price is not None and mark_price > 0) else None
        now = _utc_now_iso()

        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM position_guards WHERE guard_key = ?",
                (gkey,),
            ).fetchone()
            if row is None:
                # Create an inactive telemetry row solely for persisted peak/trough tracking
                conn.execute(
                    """
                    INSERT INTO position_guards (
                        guard_key, symbol, position_side, stage,
                        peak_pnl_usdt, trough_pnl_usdt, peak_price, trough_price,
                        active, spec_json, started_at, updated_at
                    ) VALUES (?, ?, ?, 'PNL_TRACKING', ?, ?, ?, ?, 0, ?, ?, ?)
                    """,
                    (
                        gkey,
                        sym,
                        ps,
                        pnl_val,
                        pnl_val,
                        px_val,
                        px_val,
                        _json_dumps({"symbol": sym, "position_side": ps, "entry_price": entry_price}),
                        now,
                        now,
                    ),
                )
                return {
                    "guard_key": gkey,
                    "symbol": sym,
                    "position_side": ps,
                    "peak_pnl_usdt": pnl_val,
                    "trough_pnl_usdt": pnl_val,
                    "peak_price": px_val,
                    "trough_price": px_val,
                }

            prev_spec = _json_loads(row["spec_json"], {})
            prev_entry = prev_spec.get("entry_price")
            # Reset peak/trough if a brand-new position opened with a distinctly different entry_price
            reset_extremes = (
                entry_price is not None
                and prev_entry is not None
                and float(prev_entry) > 0
                and abs(float(entry_price) - float(prev_entry)) / float(prev_entry) > 0.0005
                and not bool(row["active"])
            )
            if reset_extremes:
                new_peak = pnl_val
                new_trough = pnl_val
                new_peak_px = px_val
                new_trough_px = px_val
                prev_spec["entry_price"] = entry_price
            else:
                new_peak = max(float(row["peak_pnl_usdt"] or pnl_val), pnl_val)
                new_trough = min(float(row["trough_pnl_usdt"] or pnl_val), pnl_val)
                old_peak_px = row["peak_price"]
                old_trough_px = row["trough_price"]
                new_peak_px = (
                    max(float(old_peak_px), px_val)
                    if (old_peak_px is not None and px_val is not None)
                    else (px_val if px_val is not None else old_peak_px)
                )
                new_trough_px = (
                    min(float(old_trough_px), px_val)
                    if (old_trough_px is not None and px_val is not None)
                    else (px_val if px_val is not None else old_trough_px)
                )
                if entry_price is not None and prev_entry is None:
                    prev_spec["entry_price"] = entry_price

            conn.execute(
                """
                UPDATE position_guards
                SET peak_pnl_usdt = ?, trough_pnl_usdt = ?,
                    peak_price = ?, trough_price = ?,
                    spec_json = ?, updated_at = ?
                WHERE guard_key = ?
                """,
                (
                    new_peak,
                    new_trough,
                    new_peak_px,
                    new_trough_px,
                    _json_dumps(prev_spec),
                    now,
                    gkey,
                ),
            )
        return {
            "guard_key": gkey,
            "symbol": sym,
            "position_side": ps,
            "peak_pnl_usdt": new_peak,
            "trough_pnl_usdt": new_trough,
            "peak_price": new_peak_px,
            "trough_price": new_trough_px,
        }

    def get_position_pnl_extremes(self, symbol: str, position_side: str) -> dict[str, Any] | None:
        gkey = f"be_{symbol.strip().upper()}_{(position_side or 'BOTH').strip().upper()}"
        rec = self.get_position_guard(gkey)
        if rec is None:
            return None
        return {
            "guard_key": gkey,
            "peak_pnl_usdt": rec["peak_pnl_usdt"],
            "trough_pnl_usdt": rec["trough_pnl_usdt"],
            "peak_price": rec["peak_price"],
            "trough_price": rec["trough_price"],
        }

    def link_pyramid_order(
        self,
        symbol: str,
        position_side: str,
        order_id: int,
        *,
        side: str = "",
        qty: float = 0.0,
        price: float = 0.0,
    ) -> list[dict[str, Any]]:
        """Attach an unfilled pyramid order to a base position so closing base auto-cancels it."""
        sym = symbol.strip().upper()
        ps = (position_side or "BOTH").strip().upper()
        gkey = f"be_{sym}_{ps}"
        oid = int(order_id)
        now = _utc_now_iso()
        entry = {
            "symbol": sym,
            "position_side": ps,
            "order_id": oid,
            "side": side.strip().upper(),
            "qty": float(qty),
            "price": float(price),
            "linked_at": now,
        }
        with self._tx() as conn:
            row = conn.execute(
                "SELECT linked_pyramid_orders_json FROM position_guards WHERE guard_key = ?",
                (gkey,),
            ).fetchone()
            if row is None:
                linked = [entry]
                conn.execute(
                    """
                    INSERT INTO position_guards (
                        guard_key, symbol, position_side, stage,
                        linked_pyramid_orders_json, active, spec_json, started_at, updated_at
                    ) VALUES (?, ?, ?, 'PYRAMID_LINKED', ?, 0, ?, ?, ?)
                    """,
                    (
                        gkey,
                        sym,
                        ps,
                        _json_dumps(linked),
                        _json_dumps({"symbol": sym, "position_side": ps}),
                        now,
                        now,
                    ),
                )
            else:
                linked = _json_loads(row["linked_pyramid_orders_json"], [])
                linked = [x for x in linked if int(x.get("order_id", 0) or 0) != oid]
                linked.append(entry)
                conn.execute(
                    "UPDATE position_guards SET linked_pyramid_orders_json = ?, updated_at = ? WHERE guard_key = ?",
                    (_json_dumps(linked), now, gkey),
                )
        return linked

    def get_linked_pyramid_orders(self, symbol: str, position_side: str) -> list[dict[str, Any]]:
        gkey = f"be_{symbol.strip().upper()}_{(position_side or 'BOTH').strip().upper()}"
        rec = self.get_position_guard(gkey)
        return list(rec["linked_pyramid_orders"]) if rec else []

    def clear_linked_pyramid_orders(
        self,
        symbol: str,
        position_side: str,
        order_ids: list[int] | None = None,
    ) -> list[dict[str, Any]]:
        gkey = f"be_{symbol.strip().upper()}_{(position_side or 'BOTH').strip().upper()}"
        now = _utc_now_iso()
        with self._tx() as conn:
            row = conn.execute(
                "SELECT linked_pyramid_orders_json FROM position_guards WHERE guard_key = ?",
                (gkey,),
            ).fetchone()
            if row is None:
                return []
            existing = _json_loads(row["linked_pyramid_orders_json"], [])
            if order_ids is None:
                removed = existing
                remaining: list[dict[str, Any]] = []
            else:
                drop_set = {int(x) for x in order_ids}
                removed = [x for x in existing if int(x.get("order_id", 0) or 0) in drop_set]
                remaining = [x for x in existing if int(x.get("order_id", 0) or 0) not in drop_set]
            conn.execute(
                "UPDATE position_guards SET linked_pyramid_orders_json = ?, updated_at = ? WHERE guard_key = ?",
                (_json_dumps(remaining), now, gkey),
            )
        return removed

    # ------------------------------------------------------------------
    # Agent Events Queue (Zero-Token Wakeup Bridge)
    # ------------------------------------------------------------------

    def _row_to_event(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "seq": int(row["seq"]),
            "event_id": row["event_id"],
            "priority": row["priority"],
            "event_type": row["event_type"],
            "symbol": row["symbol"],
            "dedupe_key": row["dedupe_key"],
            "payload": _json_loads(row["payload_json"], {}),
            "status": row["status"],
            "created_at": row["created_at"],
            "acked_at": row["acked_at"],
            "resolved_at": row["resolved_at"] if "resolved_at" in row.keys() else None,
            "resolved_by": row["resolved_by"] if "resolved_by" in row.keys() else "",
            "resolved_actor_source": row["resolved_actor_source"] if "resolved_actor_source" in row.keys() else "",
            "resolution_note": row["resolution_note"] if "resolution_note" in row.keys() else "",
        }

    def push_event(
        self,
        event_type: str,
        payload: dict[str, Any] | None = None,
        *,
        priority: str = "P1_ACTIONABLE",
        symbol: str = "",
        dedupe_key: str | None = None,
        dedupe_window_seconds: float = 0.0,
    ) -> dict[str, Any]:
        now_dt = datetime.now(timezone.utc)
        now = now_dt.isoformat().replace("+00:00", "Z")
        prio = (priority or "P1_ACTIONABLE").strip().upper()
        if prio not in PRIORITY_ORDER:
            prio = "P1_ACTIONABLE"
        sym = (symbol or "").strip().upper()
        ev_id = f"ev_{uuid.uuid4().hex[:10]}"

        with self._tx() as conn:
            if dedupe_key and dedupe_window_seconds > 0:
                cutoff = (now_dt - timedelta(seconds=float(dedupe_window_seconds))).isoformat().replace("+00:00", "Z")
                dup = conn.execute(
                    """
                    SELECT * FROM agent_events
                    WHERE dedupe_key = ? AND created_at >= ?
                      AND priority = ? AND event_type = ? AND status = 'PENDING'
                    ORDER BY seq DESC LIMIT 1
                    """,
                    (dedupe_key, cutoff, prio, event_type.strip().upper()),
                ).fetchone()
                if dup is not None:
                    out = self._row_to_event(dup)
                    out["deduped"] = True
                    return out

            cur = conn.execute(
                """
                INSERT INTO agent_events (
                    event_id, priority, event_type, symbol, dedupe_key, payload_json, status, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, 'PENDING', ?)
                """,
                (ev_id, prio, event_type.strip().upper(), sym, dedupe_key, _json_dumps(payload or {}), now),
            )
            seq = int(cur.lastrowid)
            row = conn.execute("SELECT * FROM agent_events WHERE seq = ?", (seq,)).fetchone()
        assert row is not None
        out = self._row_to_event(row)
        should_prune = False
        with self._lock:
            self._push_event_count += 1
            if self._push_event_count % 200 == 0:
                should_prune = True
        if should_prune:
            try:
                self.prune_old_agent_events()
            except Exception:
                pass
        with self._event_cond:
            self._event_cond.notify_all()
        return out

    def list_events_since(
        self,
        after_seq: int = 0,
        *,
        min_priority: str | None = None,
        status: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        max_rank = _priority_rank(min_priority) if min_priority else 99
        clauses = ["seq > ?"]
        params: list[Any] = [int(after_seq)]
        if status:
            clauses.append("status = ?")
            params.append(status.strip().upper())
        if min_priority:
            allowed = [k for k, rank in PRIORITY_ORDER.items() if rank <= max_rank]
            if not allowed:
                return []
            clauses.append("priority IN (" + ",".join("?" for _ in allowed) + ")")
            params.extend(allowed)
        sql = f"SELECT * FROM agent_events WHERE {' AND '.join(clauses)} ORDER BY seq ASC LIMIT ?"
        params.append(max(1, int(limit)))
        with self._connect() as conn:
            rows = conn.execute(sql, params).fetchall()
        return [self._row_to_event(r) for r in rows]

    def list_pending_p0_events(
        self,
        after_seq: int = 0,
        *,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """Independent P0 consumption lane — never masked by routine P1/P2 backlog."""
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT * FROM agent_events
                WHERE status = 'PENDING' AND priority = 'P0_CRITICAL' AND seq > ?
                ORDER BY seq ASC LIMIT ?
                """,
                (int(after_seq), max(1, int(limit))),
            ).fetchall()
        return [self._row_to_event(r) for r in rows]

    def fetch_pending_batch(
        self,
        after_seq: int = 0,
        *,
        min_priority: str | None = "P1_ACTIONABLE",
        limit: int = 100,
        p0_after_seq: int | None = None,
        p0_limit: int | None = None,
    ) -> dict[str, Any]:
        """Fetch PENDING events via strictly decoupled dual cursors:

        1. `events` (main cursor `after_seq` -> `next_after_seq`, `has_more`):
           Strictly `seq`-ordered pagination over matching PENDING events. Every non-empty page
           strictly advances `next_after_seq > after_seq`, guaranteeing finite-step full traversal
           of any static queue (even 1 P1 + 1 P0 @ limit=1 or 101 P0s @ limit=100) with ZERO writes.
        2. `p0_events` (independent P0 alert cursor `p0_after_seq` -> `p0_next_after_seq`, `p0_has_more`):
           Independent `P0_CRITICAL` lane so P0 alerts are ALWAYS surfaced immediately on page 1
           even behind >200 routine P1/P2 events, without ever stalling main pagination.
        """
        lim = max(1, int(limit))
        base_seq = int(after_seq)
        p0_base = base_seq if p0_after_seq is None else int(p0_after_seq)
        p0_lim = lim if p0_limit is None else max(1, int(p0_limit))
        prio_norm = (min_priority or "").strip().upper() or None

        # Independent P0 alert lane (cursor: p0_after_seq -> p0_next_after_seq)
        p0_rows = self.list_pending_p0_events(after_seq=p0_base, limit=p0_lim + 1)
        p0_has_more = len(p0_rows) > p0_lim
        p0_slice = p0_rows[:p0_lim]
        p0_next_seq = p0_slice[-1]["seq"] if p0_slice else p0_base

        # Main strictly seq-ordered paginated stream (cursor: after_seq -> next_after_seq)
        if prio_norm == "P0_CRITICAL":
            main_rows = self.list_pending_p0_events(after_seq=base_seq, limit=lim + 1)
            has_more = len(main_rows) > lim
            events = main_rows[:lim]
        else:
            clauses = ["status = 'PENDING'", "seq > ?"]
            params: list[Any] = [base_seq]
            if prio_norm:
                max_rank = _priority_rank(prio_norm)
                allowed = [k for k, rank in PRIORITY_ORDER.items() if rank <= max_rank]
                if not allowed:
                    return {
                        "events": [],
                        "next_after_seq": base_seq,
                        "has_more": False,
                        "p0_events": p0_slice,
                        "p0_next_after_seq": p0_next_seq,
                        "p0_has_more": p0_has_more,
                    }
                clauses.append("priority IN (" + ",".join("?" for _ in allowed) + ")")
                params.extend(allowed)
            params.append(lim + 1)
            with self._connect() as conn:
                rows = conn.execute(
                    f"SELECT * FROM agent_events WHERE {' AND '.join(clauses)} ORDER BY seq ASC LIMIT ?",
                    params,
                ).fetchall()
            has_more = len(rows) > lim
            events = [self._row_to_event(r) for r in rows[:lim]]

        next_seq = events[-1]["seq"] if events else base_seq
        return {
            "events": events,
            "next_after_seq": next_seq,
            "has_more": has_more,
            "p0_events": p0_slice,
            "p0_next_after_seq": p0_next_seq,
            "p0_has_more": p0_has_more,
        }

    def wait_for_events_batch(
        self,
        after_seq: int = 0,
        *,
        min_priority: str = "P1_ACTIONABLE",
        timeout_seconds: float = 30.0,
        limit: int = 100,
        p0_after_seq: int | None = None,
        stop_event: threading.Event | None = None,
    ) -> dict[str, Any]:
        """Block on condition variable until either main stream or independent P0 lane has PENDING events."""
        deadline = time.monotonic() + max(0.0, float(timeout_seconds))
        while True:
            batch = self.fetch_pending_batch(
                after_seq=after_seq,
                min_priority=min_priority,
                limit=limit,
                p0_after_seq=p0_after_seq,
            )
            if batch["events"] or batch["p0_events"]:
                return batch
            if stop_event is not None and stop_event.is_set():
                return batch
            rem = deadline - time.monotonic()
            if rem <= 0:
                return batch
            with self._event_cond:
                self._event_cond.wait(timeout=min(rem, 1.0))

    def wait_for_events(
        self,
        after_seq: int = 0,
        *,
        min_priority: str = "P1_ACTIONABLE",
        timeout_seconds: float = 30.0,
        limit: int = 100,
        stop_event: threading.Event | None = None,
    ) -> list[dict[str, Any]]:
        """Block efficiently on condition variable until matching events arrive or timeout."""
        return self.wait_for_events_batch(
            after_seq=after_seq,
            min_priority=min_priority,
            timeout_seconds=timeout_seconds,
            limit=limit,
            stop_event=stop_event,
        )["events"]

    def ack_events(
        self,
        *,
        up_to_seq: int | None = None,
        event_ids: list[str] | None = None,
    ) -> int:
        """Acknowledge routine PENDING events.

        Protected events (`priority == 'P0_CRITICAL'` or `event_type in CRITICAL_PENDING_EVENT_TYPES`)
        can NEVER be closed by routine ACK (even by explicit event_id); they require `resolve_event()`.
        Strict mutual exclusion: providing both `up_to_seq` and `event_ids` (even an empty list `[]`)
        raises `ValueError` so an empty list can never accidentally trigger bulk sequence acknowledgment.
        """
        if up_to_seq is not None and event_ids is not None:
            raise ValueError("ambiguous acknowledgment: cannot specify both up_to_seq and event_ids")
        if event_ids is not None:
            if isinstance(event_ids, (str, bytes)) or not isinstance(event_ids, (list, tuple, set)):
                raise ValueError("event_ids must be a list of event_id strings")
            clean_ids = [str(x).strip() for x in event_ids if str(x).strip()]
            if not clean_ids:
                return 0
            where, params = "event_id IN (" + ",".join("?" for _ in clean_ids) + ")", clean_ids
        elif up_to_seq is not None:
            if isinstance(up_to_seq, bool):
                raise ValueError("up_to_seq must be an integer")
            where, params = "seq <= ?", [int(up_to_seq)]
        else:
            return 0
        crit = sorted(CRITICAL_PENDING_EVENT_TYPES)
        ph = ",".join("?" for _ in crit)
        now = _utc_now_iso()
        with self._tx() as conn:
            cur = conn.execute(
                f"""
                UPDATE agent_events
                SET status = 'ACKED', acked_at = ?
                WHERE status = 'PENDING'
                  AND priority <> 'P0_CRITICAL'
                  AND event_type NOT IN ({ph})
                  AND {where}
                """,
                [now, *crit, *params],
            )
            return int(cur.rowcount or 0)

    def resolve_event(
        self,
        event_id: str,
        actor: str,
        note: str,
        *,
        actor_source: str = "self_reported",
    ) -> int:
        """Explicitly resolve an event (including P0/critical) with actor + evidence note."""
        if not all(isinstance(x, str) and x.strip() for x in (event_id, actor, note)):
            raise ValueError("event_id, actor and note are required non-empty strings")
        src = str(actor_source or "self_reported").strip().lower()
        if src not in {"self_reported", "trusted_local"}:
            src = "self_reported"
        now = _utc_now_iso()
        with self._tx() as conn:
            cur = conn.execute(
                """
                UPDATE agent_events
                SET status = 'RESOLVED',
                    acked_at = COALESCE(acked_at, ?),
                    resolved_at = ?,
                    resolved_by = ?,
                    resolved_actor_source = ?,
                    resolution_note = ?
                WHERE event_id = ? AND status IN ('PENDING', 'ACKED')
                """,
                (now, now, actor.strip(), src, note.strip(), event_id.strip()),
            )
            return int(cur.rowcount or 0)

    def expire_market_events(
        self,
        ttl_minutes: float = 30.0,
        *,
        now_utc: datetime | None = None,
    ) -> int:
        """Expire stale P1 market-microstructure signals after TTL; never expires fills/closes/P0."""
        now_dt = now_utc.astimezone(timezone.utc) if now_utc is not None else datetime.now(timezone.utc)
        now = now_dt.isoformat().replace("+00:00", "Z")
        ttl_mod = f"-{max(1.0, float(ttl_minutes)):g} minutes"
        exp_types = sorted(EXPIRABLE_MARKET_EVENT_TYPES)
        ph = ",".join("?" for _ in exp_types)
        with self._tx() as conn:
            cur = conn.execute(
                f"""
                UPDATE agent_events
                SET status = 'EXPIRED',
                    resolved_at = ?,
                    resolved_by = 'maintenance',
                    resolved_actor_source = 'trusted_local',
                    resolution_note = ?
                WHERE status = 'PENDING'
                  AND priority = 'P1_ACTIONABLE'
                  AND event_type IN ({ph})
                  AND julianday(created_at) <= julianday(?, ?)
                """,
                [now, f"market signal TTL {max(1.0, float(ttl_minutes)):g}m", *exp_types, now, ttl_mod],
            )
            return int(cur.rowcount or 0)

    def pending_count(self) -> int:
        with self._connect() as conn:
            row = conn.execute("SELECT COUNT(*) AS cnt FROM agent_events WHERE status = 'PENDING'").fetchone()
        return int(row["cnt"]) if row is not None else 0

    def pending_summary(self) -> dict[str, Any]:
        """Real uncapped PENDING counts per priority plus oldest unresolved timestamps."""
        crit = sorted(CRITICAL_PENDING_EVENT_TYPES)
        ph = ",".join("?" for _ in crit)
        by_priority: dict[str, int] = {k: 0 for k in PRIORITY_ORDER}
        with self._connect() as conn:
            for row in conn.execute(
                "SELECT priority, COUNT(*) AS cnt FROM agent_events WHERE status = 'PENDING' GROUP BY priority"
            ).fetchall():
                by_priority[str(row["priority"])] = int(row["cnt"])
            oldest_row = conn.execute(
                "SELECT MIN(created_at) AS oldest_at FROM agent_events WHERE status = 'PENDING'"
            ).fetchone()
            crit_row = conn.execute(
                f"""
                SELECT COUNT(*) AS cnt, MIN(created_at) AS oldest_at
                FROM agent_events
                WHERE status = 'PENDING'
                  AND (priority = 'P0_CRITICAL' OR event_type IN ({ph}))
                """,
                crit,
            ).fetchone()
        total = sum(by_priority.values())
        return {
            "total": total,
            "by_priority": by_priority,
            "critical_pending": int(crit_row["cnt"]) if crit_row is not None else 0,
            "oldest_pending_at": oldest_row["oldest_at"] if oldest_row is not None else None,
            "oldest_critical_at": crit_row["oldest_at"] if crit_row is not None else None,
        }

    def prune_old_agent_events(
        self,
        max_age_hours: float = 24.0,
        basis_jump_max_rows: int = 200,
    ) -> int:
        """Bound `agent_events` growth; returns total deleted rows.

        - Deletes events older than `max_age_hours` (using resolution/ack/creation time), EXCEPT:
          1) still-PENDING P0 or `CRITICAL_PENDING_EVENT_TYPES` (never dropped);
          2) `RESOLVED` audit records within 30 days (preserved for incident audit trail).
        - Caps `P1_BASIS_JUMP` noise to the newest `basis_jump_max_rows` rows (excluding P0/RESOLVED).
        """
        cutoff = (
            (datetime.now(timezone.utc) - timedelta(hours=max(0.0, float(max_age_hours))))
            .isoformat()
            .replace("+00:00", "Z")
        )
        crit = sorted(CRITICAL_PENDING_EVENT_TYPES)
        ph = ",".join("?" for _ in crit)
        deleted = 0
        with self._tx() as conn:
            cur = conn.execute(
                f"""
                DELETE FROM agent_events
                WHERE COALESCE(resolved_at, acked_at, created_at) < ?
                  AND (status <> 'RESOLVED' OR julianday(resolved_at) < julianday('now', '-30 days'))
                  AND NOT (
                      status = 'PENDING'
                      AND (priority = 'P0_CRITICAL' OR event_type IN ({ph}))
                  )
                """,
                [cutoff, *crit],
            )
            deleted += max(0, int(cur.rowcount or 0))
            for noisy in sorted(NOISY_EVENT_TYPES):
                cur = conn.execute(
                    """
                    DELETE FROM agent_events
                    WHERE event_type = ?
                      AND priority <> 'P0_CRITICAL'
                      AND status <> 'RESOLVED'
                      AND seq NOT IN (
                          SELECT seq FROM agent_events
                          WHERE event_type = ?
                            AND priority <> 'P0_CRITICAL'
                            AND status <> 'RESOLVED'
                          ORDER BY seq DESC LIMIT ?
                      )
                    """,
                    (noisy, noisy, max(0, int(basis_jump_max_rows))),
                )
                deleted += max(0, int(cur.rowcount or 0))
        return deleted

    def latest_event_seq(self) -> int:
        with self._connect() as conn:
            row = conn.execute("SELECT COALESCE(MAX(seq), 0) AS m FROM agent_events").fetchone()
        return int(row["m"]) if row is not None else 0

    # ------------------------------------------------------------------
    # Trade Ledger (Round-Trip Attributed Trades)
    # ------------------------------------------------------------------

    def _row_to_trade_ledger(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "trade_id": row["trade_id"],
            "symbol": row["symbol"],
            "position_side": row["position_side"],
            "source": row["source"],
            "track": row["track"],
            "parent_trade_id": row["parent_trade_id"],
            "plan_id": row["plan_id"],
            "entry_order_id": row["entry_order_id"],
            "entry_price": row["entry_price"],
            "exit_price": row["exit_price"],
            "quantity": row["quantity"],
            "initial_risk_usdt": row["initial_risk_usdt"],
            "realized_pnl_usdt": row["realized_pnl_usdt"],
            "commission_usdt": row["commission_usdt"],
            "funding_usdt": row["funding_usdt"],
            "net_pnl_usdt": row["net_pnl_usdt"],
            "mfe_usdt": row["mfe_usdt"],
            "mae_usdt": row["mae_usdt"],
            "capture_ratio": row["capture_ratio"],
            "status": row["status"],
            "meta": _json_loads(row["meta_json"], {}),
            "opened_at": row["opened_at"],
            "closed_at": row["closed_at"],
            "updated_at": row["updated_at"],
        }

    def record_trade_ledger(
        self,
        *,
        symbol: str,
        position_side: str = "BOTH",
        source: str = "AI_AUTONOMOUS",
        track: str = "A",
        trade_id: str | None = None,
        parent_trade_id: str | None = None,
        plan_id: str = "",
        entry_order_id: int | None = None,
        entry_price: float | None = None,
        exit_price: float | None = None,
        quantity: float | None = None,
        initial_risk_usdt: float | None = None,
        realized_pnl_usdt: float | None = None,
        commission_usdt: float | None = None,
        funding_usdt: float | None = None,
        net_pnl_usdt: float | None = None,
        mfe_usdt: float | None = None,
        mae_usdt: float | None = None,
        capture_ratio: float | None = None,
        status: str = "OPEN",
        meta: dict[str, Any] | None = None,
        opened_at: str | None = None,
        closed_at: str | None = None,
    ) -> dict[str, Any]:
        tid = (trade_id or f"tr_{uuid.uuid4().hex[:10]}").strip()
        sym = symbol.strip().upper()
        ps = (position_side or "BOTH").strip().upper()
        now = _utc_now_iso()
        eff_opened = opened_at or now
        eff_closed = closed_at or (now if status.strip().upper() == "CLOSED" else None)

        if net_pnl_usdt is None and realized_pnl_usdt is not None:
            net_pnl_usdt = round(
                float(realized_pnl_usdt)
                + float(commission_usdt or 0.0)
                + float(funding_usdt or 0.0),
                4,
            )
        if capture_ratio is None and mfe_usdt is not None and float(mfe_usdt) > 0 and net_pnl_usdt is not None:
            capture_ratio = round(float(net_pnl_usdt) / float(mfe_usdt), 4)

        with self._tx() as conn:
            conn.execute(
                """
                INSERT INTO trade_ledger (
                    trade_id, symbol, position_side, source, track, parent_trade_id,
                    plan_id, entry_order_id, entry_price, exit_price, quantity,
                    initial_risk_usdt, realized_pnl_usdt, commission_usdt, funding_usdt,
                    net_pnl_usdt, mfe_usdt, mae_usdt, capture_ratio, status,
                    meta_json, opened_at, closed_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(trade_id) DO UPDATE SET
                    source = excluded.source,
                    track = excluded.track,
                    exit_price = COALESCE(excluded.exit_price, trade_ledger.exit_price),
                    quantity = COALESCE(excluded.quantity, trade_ledger.quantity),
                    realized_pnl_usdt = COALESCE(excluded.realized_pnl_usdt, trade_ledger.realized_pnl_usdt),
                    commission_usdt = COALESCE(excluded.commission_usdt, trade_ledger.commission_usdt),
                    funding_usdt = COALESCE(excluded.funding_usdt, trade_ledger.funding_usdt),
                    net_pnl_usdt = COALESCE(excluded.net_pnl_usdt, trade_ledger.net_pnl_usdt),
                    mfe_usdt = COALESCE(excluded.mfe_usdt, trade_ledger.mfe_usdt),
                    mae_usdt = COALESCE(excluded.mae_usdt, trade_ledger.mae_usdt),
                    capture_ratio = COALESCE(excluded.capture_ratio, trade_ledger.capture_ratio),
                    status = excluded.status,
                    meta_json = excluded.meta_json,
                    closed_at = COALESCE(excluded.closed_at, trade_ledger.closed_at),
                    updated_at = excluded.updated_at
                """,
                (
                    tid,
                    sym,
                    ps,
                    source.strip().upper(),
                    track.strip().upper(),
                    parent_trade_id,
                    plan_id,
                    int(entry_order_id) if entry_order_id is not None else None,
                    entry_price,
                    exit_price,
                    quantity,
                    initial_risk_usdt,
                    realized_pnl_usdt,
                    commission_usdt,
                    funding_usdt,
                    net_pnl_usdt,
                    mfe_usdt,
                    mae_usdt,
                    capture_ratio,
                    status.strip().upper(),
                    _json_dumps(meta or {}),
                    eff_opened,
                    eff_closed,
                    now,
                ),
            )
            row = conn.execute("SELECT * FROM trade_ledger WHERE trade_id = ?", (tid,)).fetchone()
        assert row is not None
        return self._row_to_trade_ledger(row)

    def list_trade_ledger(
        self,
        *,
        symbol: str | None = None,
        source: str | None = None,
        status: str | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if symbol:
            clauses.append("symbol = ?")
            params.append(symbol.strip().upper())
        if source:
            clauses.append("source = ?")
            params.append(source.strip().upper())
        if status:
            clauses.append("status = ?")
            params.append(status.strip().upper())
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"SELECT * FROM trade_ledger {where} ORDER BY opened_at DESC LIMIT ?"
        params.append(max(1, int(limit)))
        with self._connect() as conn:
            rows = conn.execute(sql, params).fetchall()
        return [self._row_to_trade_ledger(r) for r in rows]

    # ------------------------------------------------------------------
    # Counterfactual Shadow Trades
    # ------------------------------------------------------------------

    def _row_to_shadow_trade(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "shadow_id": row["shadow_id"],
            "hypothesis_id": row["hypothesis_id"],
            "variant": row["variant"],
            "symbol": row["symbol"],
            "side": row["side"],
            "entry_price": float(row["entry_price"]),
            "stop_loss": float(row["stop_loss"]),
            "take_profit": float(row["take_profit"]) if row["take_profit"] is not None else None,
            "qty": float(row["qty"] or 0.0),
            "risk_usdt": float(row["risk_usdt"] or 0.0),
            "status": row["status"],
            "exit_price": float(row["exit_price"]) if row["exit_price"] is not None else None,
            "sim_pnl_usdt": float(row["sim_pnl_usdt"]) if row["sim_pnl_usdt"] is not None else None,
            "sim_r": float(row["sim_r"]) if row["sim_r"] is not None else None,
            "note": row["note"],
            "meta": _json_loads(row["meta_json"], {}),
            "created_at": row["created_at"],
            "settled_at": row["settled_at"],
            "updated_at": row["updated_at"],
        }

    def add_shadow_trade(
        self,
        *,
        symbol: str,
        side: str,
        entry_price: float,
        stop_loss: float,
        take_profit: float | None = None,
        hypothesis_id: str = "",
        variant: str = "",
        qty: float = 0.0,
        risk_usdt: float = 0.0,
        note: str = "",
        meta: dict[str, Any] | None = None,
        shadow_id: str | None = None,
    ) -> dict[str, Any]:
        sid = (shadow_id or f"sh_{uuid.uuid4().hex[:8]}").strip()
        sym = symbol.strip().upper()
        sd = side.strip().upper()
        if sd == "BUY":
            sd = "LONG"
        elif sd == "SELL":
            sd = "SHORT"
        if sd not in {"LONG", "SHORT"}:
            raise ValueError(f"无效影子单方向: {side}（仅支持 LONG/SHORT/BUY/SELL）")
        ep = float(entry_price)
        sl = float(stop_loss)
        if ep <= 0 or sl <= 0:
            raise ValueError("entry_price 与 stop_loss 必须大于 0。")
        if sd == "LONG" and sl >= ep:
            raise ValueError(f"做多影子单止损 {sl} 必须低于入场价 {ep}。")
        if sd == "SHORT" and sl <= ep:
            raise ValueError(f"做空影子单止损 {sl} 必须高于入场价 {ep}。")

        eff_qty = float(qty)
        eff_risk = float(risk_usdt)
        sl_dist = abs(ep - sl)
        if eff_qty <= 0 and eff_risk > 0 and sl_dist > 0:
            eff_qty = round(eff_risk / sl_dist, 6)
        elif eff_risk <= 0 and eff_qty > 0:
            eff_risk = round(eff_qty * sl_dist, 4)

        now = _utc_now_iso()
        with self._tx() as conn:
            conn.execute(
                """
                INSERT INTO shadow_trades (
                    shadow_id, hypothesis_id, variant, symbol, side,
                    entry_price, stop_loss, take_profit, qty, risk_usdt,
                    status, note, meta_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'OPEN', ?, ?, ?, ?)
                """,
                (
                    sid,
                    hypothesis_id.strip(),
                    variant.strip(),
                    sym,
                    sd,
                    ep,
                    sl,
                    float(take_profit) if take_profit is not None else None,
                    eff_qty,
                    eff_risk,
                    note.strip(),
                    _json_dumps(meta or {}),
                    now,
                    now,
                ),
            )
            row = conn.execute("SELECT * FROM shadow_trades WHERE shadow_id = ?", (sid,)).fetchone()
        assert row is not None
        return self._row_to_shadow_trade(row)

    def list_shadow_trades(
        self,
        *,
        status: str | None = None,
        symbol: str | None = None,
        variant: str | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if status:
            clauses.append("status = ?")
            params.append(status.strip().upper())
        if symbol:
            clauses.append("symbol = ?")
            params.append(symbol.strip().upper())
        if variant:
            clauses.append("variant = ?")
            params.append(variant.strip())
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"SELECT * FROM shadow_trades {where} ORDER BY created_at DESC LIMIT ?"
        params.append(max(1, int(limit)))
        with self._connect() as conn:
            rows = conn.execute(sql, params).fetchall()
        return [self._row_to_shadow_trade(r) for r in rows]

    def get_shadow_trade(self, shadow_id: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT * FROM shadow_trades WHERE shadow_id = ?",
                (shadow_id.strip(),),
            ).fetchone()
        return self._row_to_shadow_trade(row) if row is not None else None

    def update_shadow_trade_meta(
        self,
        shadow_id: str,
        meta: dict[str, Any],
    ) -> dict[str, Any] | None:
        """Persist updated meta_json for a shadow trade (e.g. LEGACY_FIXED_BE virtual SL)."""
        sid = shadow_id.strip()
        now = _utc_now_iso()
        with self._tx() as conn:
            row = conn.execute(
                "SELECT shadow_id FROM shadow_trades WHERE shadow_id = ?",
                (sid,),
            ).fetchone()
            if row is None:
                return None
            conn.execute(
                "UPDATE shadow_trades SET meta_json = ?, updated_at = ? WHERE shadow_id = ?",
                (_json_dumps(dict(meta or {})), now, sid),
            )
            fresh = conn.execute(
                "SELECT * FROM shadow_trades WHERE shadow_id = ?",
                (sid,),
            ).fetchone()
        return self._row_to_shadow_trade(fresh) if fresh is not None else None

    def settle_shadow_trade(
        self,
        shadow_id: str,
        status: str,
        exit_price: float,
        *,
        sim_pnl_usdt: float | None = None,
        sim_r: float | None = None,
        note: str | None = None,
    ) -> dict[str, Any] | None:
        sid = shadow_id.strip()
        now = _utc_now_iso()
        with self._tx() as conn:
            row = conn.execute("SELECT * FROM shadow_trades WHERE shadow_id = ?", (sid,)).fetchone()
            if row is None:
                return None
            ep = float(row["entry_price"])
            sl = float(row["stop_loss"])
            ex = float(exit_price)
            qty = float(row["qty"] or 0.0)
            is_long = str(row["side"]).upper() == "LONG"
            sl_dist = abs(ep - sl)
            signed_move = (ex - ep) if is_long else (ep - ex)
            if sim_r is None and sl_dist > 0:
                sim_r = round(signed_move / sl_dist, 3)
            if sim_pnl_usdt is None and qty > 0:
                fee = (ep + ex) * qty * 0.0004
                sim_pnl_usdt = round(signed_move * qty - fee, 4)
            eff_note = note if note is not None else row["note"]
            conn.execute(
                """
                UPDATE shadow_trades
                SET status = ?, exit_price = ?, sim_pnl_usdt = ?, sim_r = ?,
                    note = ?, settled_at = ?, updated_at = ?
                WHERE shadow_id = ?
                """,
                (
                    status.strip().upper(),
                    ex,
                    sim_pnl_usdt,
                    sim_r,
                    eff_note,
                    now,
                    now,
                    sid,
                ),
            )
            fresh = conn.execute("SELECT * FROM shadow_trades WHERE shadow_id = ?", (sid,)).fetchone()
        return self._row_to_shadow_trade(fresh) if fresh is not None else None

    # ------------------------------------------------------------------
    # Read-Only Public Telegram Channel Intel (Idempotent Deduplication)
    # ------------------------------------------------------------------

    def _row_to_tg_message(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "channel": row["channel"],
            "message_id": int(row["message_id"]),
            "post_key": row["post_key"],
            "channel_title": row["channel_title"],
            "published_at": row["published_at"],
            "text": row["text"],
            "reply_to_id": int(row["reply_to_id"]) if row["reply_to_id"] is not None else None,
            "reply_text": row["reply_text"],
            "symbols": _json_loads(row["symbols_json"], []),
            "has_photo": bool(row["has_photo"]),
            "has_video": bool(row["has_video"]),
            "is_service": bool(row["is_service"]),
            "views": row["views"],
            "rule_verdict": row["rule_verdict"],
            "rule_reason": row["rule_reason"],
            "llm_verdict": row["llm_verdict"],
            "llm_summary": row["llm_summary"],
            "fetched_at": row["fetched_at"],
            "ref_price_at_post": row["ref_price_at_post"] if "ref_price_at_post" in row.keys() else None,
            "signal_direction": row["signal_direction"] if "signal_direction" in row.keys() else None,
        }

    def upsert_tg_messages(self, rows: list[dict[str, Any]]) -> dict[str, Any]:
        """Insert unseen (channel, message_id) Telegram posts; return inserted records & skip count."""
        now = _utc_now_iso()
        inserted: list[dict[str, Any]] = []
        skipped = 0
        with self._tx() as conn:
            for item in rows:
                ch = str(item.get("channel") or "").strip().lower().lstrip("@")
                if not ch:
                    continue
                try:
                    mid = int(item["message_id"])
                except (KeyError, TypeError, ValueError):
                    continue
                post_key = str(item.get("post_key") or f"{ch}/{mid}")
                syms = item.get("symbols") or []
                cur = conn.execute(
                    """
                    INSERT OR IGNORE INTO tg_messages (
                        channel, message_id, post_key, channel_title, published_at,
                        text, reply_to_id, reply_text, symbols_json,
                        has_photo, has_video, is_service, views,
                        rule_verdict, rule_reason, llm_verdict, llm_summary, fetched_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        ch,
                        mid,
                        post_key,
                        str(item.get("channel_title") or ""),
                        str(item.get("published_at") or ""),
                        str(item.get("text") or ""),
                        int(item["reply_to_id"]) if item.get("reply_to_id") is not None else None,
                        str(item.get("reply_text") or ""),
                        _json_dumps(list(syms)),
                        1 if item.get("has_photo") else 0,
                        1 if item.get("has_video") else 0,
                        1 if item.get("is_service") else 0,
                        str(item.get("views") or ""),
                        str(item.get("rule_verdict") or "CANDIDATE").upper(),
                        str(item.get("rule_reason") or ""),
                        str(item.get("llm_verdict") or "").upper(),
                        str(item.get("llm_summary") or ""),
                        str(item.get("fetched_at") or now),
                    ),
                )
                if cur.rowcount == 1:
                    row = conn.execute(
                        "SELECT * FROM tg_messages WHERE channel = ? AND message_id = ?",
                        (ch, mid),
                    ).fetchone()
                    if row is not None:
                        inserted.append(self._row_to_tg_message(row))
                else:
                    skipped += 1
        return {
            "inserted": inserted,
            "inserted_count": len(inserted),
            "skipped_count": skipped,
            "total_in_batch": len(rows),
        }

    def list_tg_messages(
        self,
        *,
        channels: list[str] | None = None,
        since_iso: str | None = None,
        include_filtered: bool = False,
        unscreened_only: bool = False,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if channels:
            clean = [c.strip().lower().lstrip("@") for c in channels if c.strip()]
            if clean:
                placeholders = ",".join("?" for _ in clean)
                clauses.append(f"channel IN ({placeholders})")
                params.extend(clean)
        if since_iso:
            clauses.append("published_at >= ?")
            params.append(since_iso)
        if not include_filtered:
            clauses.append("rule_verdict = 'CANDIDATE'")
        if unscreened_only:
            clauses.append("rule_verdict = 'CANDIDATE' AND llm_verdict = ''")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"SELECT * FROM tg_messages {where} ORDER BY published_at DESC, message_id DESC LIMIT ?"
        params.append(max(1, int(limit)))
        with self._connect() as conn:
            rows = conn.execute(sql, tuple(params)).fetchall()
        return [self._row_to_tg_message(r) for r in rows]

    def update_tg_screening(
        self,
        channel: str,
        message_id: int,
        llm_verdict: str,
        llm_summary: str = "",
        ref_price_at_post: float | None = None,
        signal_direction: str | None = None,
    ) -> dict[str, Any] | None:
        ch = channel.strip().lower().lstrip("@")
        mid = int(message_id)
        verdict = llm_verdict.strip().upper()
        ref_px = float(ref_price_at_post) if ref_price_at_post is not None and float(ref_price_at_post) > 0 else None
        direction = str(signal_direction).strip().upper() if signal_direction else None
        with self._tx() as conn:
            conn.execute(
                """
                UPDATE tg_messages
                SET llm_verdict = ?, llm_summary = ?,
                    ref_price_at_post = COALESCE(?, ref_price_at_post),
                    signal_direction = COALESCE(?, signal_direction)
                WHERE channel = ? AND message_id = ?
                """,
                (verdict, llm_summary.strip(), ref_px, direction, ch, mid),
            )
            row = conn.execute(
                "SELECT * FROM tg_messages WHERE channel = ? AND message_id = ?",
                (ch, mid),
            ).fetchone()
        return self._row_to_tg_message(row) if row is not None else None

    def get_tg_channel_stats(self) -> dict[str, dict[str, int]]:
        stats: dict[str, dict[str, int]] = {}
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT channel,
                       COUNT(*) AS total,
                       SUM(CASE WHEN rule_verdict = 'CANDIDATE' THEN 1 ELSE 0 END) AS candidates,
                       SUM(CASE WHEN rule_verdict != 'CANDIDATE' THEN 1 ELSE 0 END) AS rule_filtered,
                       SUM(CASE WHEN rule_verdict = 'CANDIDATE' AND llm_verdict = '' THEN 1 ELSE 0 END) AS unscreened,
                       MAX(message_id) AS max_id
                FROM tg_messages
                GROUP BY channel
                """
            ).fetchall()
        for r in rows:
            stats[str(r["channel"])] = {
                "total": int(r["total"] or 0),
                "candidates": int(r["candidates"] or 0),
                "rule_filtered": int(r["rule_filtered"] or 0),
                "unscreened": int(r["unscreened"] or 0),
                "max_id": int(r["max_id"] or 0),
            }
        return stats


def default_state_store(data_dir: Path | str) -> DeskStateStore:
    """Return a DeskStateStore backed by `<data_dir>/desk_state.db`."""
    return DeskStateStore(Path(data_dir) / "desk_state.db")
