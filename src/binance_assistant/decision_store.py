"""Apex Desk OS v8 — Pre-Decision Cards, Order Intent Guard & Blind Evaluation (Batch C).

Design contract (Architecture Spec Section 3):
- Feature switches (strictly independent):
  * `DESK_ENABLE_DECISION_CARDS` (default "1"): enables recording of snapshots, cards,
    opportunities, intents, and reviews.
  * `DESK_ENFORCE_DECISION_CARD` (default "0"): RECORD-ONLY mode by default; missing or
    invalid cards log an audit warning event and NEVER block live execution.
- Emergency bypass invariant: even when `DESK_ENFORCE_DECISION_CARD=1`, emergency actions
  (`EMERGENCY_CLOSE`, `REDUCE_ONLY`, `CANCEL_DANGEROUS_ORDER`, `ATTACH_PROTECTION`,
  `CIRCUIT_BREAKER`, `WS_GUARD_RECOVERY`) ALWAYS bypass card checks and log post-facto
  events without fabricating pre-trade judgments.
- Short-transaction boundary: SQLite transactions commit immediately BEFORE any network
  call. Retries check `idempotency_key` and pause re-send on `UNKNOWN_RECEIPT` until
  reconciled with exchange orders/trades.
- Blind evaluation protocol: `get_blind_review_bundle()` strips chosen action, user
  opinion, execution params, subsequent prices, and PnL; reviews are append-only revisions.
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

from .state_store import DeskStateStore

EMERGENCY_BYPASS_ACTIONS: frozenset[str] = frozenset(
    {
        "EMERGENCY_CLOSE",
        "REDUCE_ONLY",
        "CANCEL_DANGEROUS_ORDER",
        "ATTACH_PROTECTION",
        "CIRCUIT_BREAKER",
        "WS_GUARD_RECOVERY",
    }
)

VALID_CHOSEN_ACTIONS: frozenset[str] = frozenset({"LONG", "SHORT", "WAIT", "REPRICE", "CANCEL"})

VALID_DECISION_PATHS: frozenset[str] = frozenset(
    {
        "SPOT_LONG",
        "SPOT_SHORT",
        "PASSIVE_PULLBACK_LONG",
        "PASSIVE_BOUNCE_SHORT",
        "STRICT_WAIT",
    }
)

VALID_WAIT_CATEGORIES: frozenset[str] = frozenset(
    {
        "REASONABLE_WAIT",
        "RISK_CONSTRAINED",
        "MISSED_PASSIVE_SETUP",
    }
)


def _utc_now(now_utc: datetime | None = None) -> datetime:
    if now_utc is None:
        return datetime.now(timezone.utc)
    if now_utc.tzinfo is None:
        return now_utc.replace(tzinfo=timezone.utc)
    return now_utc.astimezone(timezone.utc)


def _utc_iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _parse_utc(raw: str) -> datetime:
    dt = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def is_decision_cards_enabled() -> bool:
    return str(os.getenv("DESK_ENABLE_DECISION_CARDS", "1")).strip().lower() not in {"0", "false", "no", "off"}


def is_decision_card_enforced() -> bool:
    return str(os.getenv("DESK_ENFORCE_DECISION_CARD", "0")).strip().lower() in {"1", "true", "yes", "on"}


def _normalize_direction(raw: Any) -> str:
    val = str(raw or "").strip().upper()
    if val == "BUY":
        return "LONG"
    if val == "SELL":
        return "SHORT"
    return val


def build_canonical_execution_params(
    *,
    symbol: str,
    direction: str,
    entry_price: float,
    stop_loss: float,
    quantity: float | None = None,
    risk_budget_usdt: float | None = None,
    take_profit: float | None = None,
    partial_tp: float | None = None,
    order_type: str = "LIMIT",
    tif: str = "GTX",
    tick_size: float | None = None,
    step_size: float | None = None,
) -> dict[str, Any]:
    """Single source-of-truth canonical execution parameters shared by decision cards and quick_order.

    Uses `sizing.compute_position_risk_usdt` so card risk and pre-send recalculated risk are identical.
    """
    from decimal import Decimal, ROUND_FLOOR, ROUND_HALF_UP
    from .sizing import compute_position_risk_usdt

    def _q_tick(val: float | None) -> float | None:
        if val is None:
            return None
        v = float(val)
        if tick_size and float(tick_size) > 0:
            t = Decimal(str(tick_size))
            return float((Decimal(str(v)) / t).quantize(Decimal("1"), rounding=ROUND_HALF_UP) * t)
        return round(v, 8)

    def _q_step(val: float) -> float:
        v = float(val)
        if step_size and float(step_size) > 0:
            s = Decimal(str(step_size))
            return float((Decimal(str(v)) / s).to_integral_value(rounding=ROUND_FLOOR) * s)
        return round(v, 8)

    sym = str(symbol or "").strip().upper()
    norm_dir = _normalize_direction(direction)
    otype = str(order_type or "LIMIT").strip().upper()
    norm_tif = str(tif or ("GTX" if otype == "LIMIT" else "GTC")).strip().upper()
    ep = _q_tick(float(entry_price))
    sl = _q_tick(float(stop_loss))
    tp = _q_tick(take_profit) if take_profit is not None else None
    ptp = _q_tick(partial_tp) if partial_tp is not None else None

    qty: float | None = None
    if quantity is not None and float(quantity) > 0:
        qty = _q_step(float(quantity))
    elif risk_budget_usdt is not None and float(risk_budget_usdt) > 0 and ep and sl and abs(ep - sl) > 0:
        unit_risk = compute_position_risk_usdt(
            entry_price=ep,
            stop_price=sl,
            quantity=1.0,
            side=norm_dir,
            is_new_maker=(otype == "LIMIT"),
        )
        if unit_risk > 0:
            qty = _q_step(float(risk_budget_usdt) / unit_risk)

    calc_risk: float | None = None
    if qty is not None and qty > 0 and ep and sl:
        calc_risk = round(
            compute_position_risk_usdt(
                entry_price=ep,
                stop_price=sl,
                quantity=qty,
                side=norm_dir,
                is_new_maker=(otype == "LIMIT"),
            ),
            4,
        )
    elif risk_budget_usdt is not None:
        calc_risk = round(float(risk_budget_usdt), 4)

    out: dict[str, Any] = {
        "symbol": sym,
        "direction": norm_dir,
        "order_type": otype,
        "tif": norm_tif,
        "entry_price": round(float(ep), 8) if ep is not None else None,
        "stop_loss": round(float(sl), 8) if sl is not None else None,
        "take_profit": round(float(tp), 8) if tp is not None else None,
        "partial_tp": round(float(ptp), 8) if ptp is not None else None,
        "quantity": round(float(qty), 8) if qty is not None else None,
        "risk_budget_usdt": calc_risk,
    }
    return out


def _canonical_digest_dict(params: dict[str, Any]) -> dict[str, Any]:
    return {
        "symbol": str(params.get("symbol") or "").strip().upper(),
        "direction": _normalize_direction(params.get("direction") or params.get("side") or ""),
        "order_type": str(params.get("order_type") or "LIMIT").strip().upper(),
        "tif": str(params.get("tif") or "GTX").strip().upper(),
        "entry_price": round(float(params["entry_price"]), 8) if params.get("entry_price") is not None else None,
        "stop_loss": round(float(params["stop_loss"]), 8) if params.get("stop_loss") is not None else None,
        "take_profit": round(float(params["take_profit"]), 8) if params.get("take_profit") is not None else None,
        "partial_tp": round(float(params["partial_tp"]), 8) if params.get("partial_tp") is not None else None,
        "quantity": round(float(params["quantity"]), 8) if params.get("quantity") is not None else None,
        "risk_budget_usdt": round(float(params["risk_budget_usdt"]), 4) if params.get("risk_budget_usdt") is not None else None,
    }


def diff_execution_params(
    card_params: dict[str, Any] | None,
    order_params: dict[str, Any] | None,
) -> dict[str, dict[str, Any]]:
    """Return exact field-level differences between card and pre-order execution parameters."""
    c = _canonical_digest_dict(card_params or {})
    o = _canonical_digest_dict(order_params or {})
    diffs: dict[str, dict[str, Any]] = {}
    for k in sorted(set(c.keys()) | set(o.keys())):
        if c.get(k) != o.get(k):
            diffs[k] = {"card": c.get(k), "order": o.get(k)}
    return diffs


def compute_params_digest(params: dict[str, Any] | None) -> str:
    """Stable SHA-256 digest of execution parameters so silent param drift is detected."""
    if not params:
        return ""
    canonical = _canonical_digest_dict(params)
    raw = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()[:24]


class DecisionStore:
    """Thin v8 repository layered over DeskStateStore's SQLite WAL database."""

    def __init__(self, store: DeskStateStore) -> None:
        self.store = store

    # ------------------------------------------------------------------
    # 1. Fact Snapshots & Opportunity Universe
    # ------------------------------------------------------------------

    def save_fact_snapshot(self, snapshot: dict[str, Any]) -> str:
        """Persist immutable fact snapshot content (not merely a mutable file path)."""
        snap_id = str(snapshot.get("snapshot_id") or "").strip()
        if not snap_id:
            raise ValueError("snapshot_id is required")
        as_of_utc = str(snapshot.get("as_of_utc") or _utc_iso(_utc_now()))
        avail_utc = str(snapshot.get("available_at_utc") or as_of_utc)
        payload_s = json.dumps(snapshot, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        sha = hashlib.sha256(payload_s.encode("utf-8")).hexdigest()
        now_s = _utc_iso(_utc_now())

        with self.store._tx() as conn:
            conn.execute(
                """
                INSERT OR IGNORE INTO fact_snapshots (
                    snapshot_id, content_sha256, as_of_utc, available_at_utc,
                    schema_version, algo_version, payload_json, coverage_json,
                    data_gaps_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    snap_id,
                    sha,
                    as_of_utc,
                    avail_utc,
                    str(snapshot.get("schema_version") or "v8.facts.1"),
                    str(snapshot.get("algo_version") or ""),
                    payload_s,
                    json.dumps(snapshot.get("coverage") or {}, ensure_ascii=False, separators=(",", ":")),
                    json.dumps(snapshot.get("data_gaps") or [], ensure_ascii=False, separators=(",", ":")),
                    now_s,
                ),
            )
        return snap_id

    def get_fact_snapshot(self, snapshot_id: str) -> dict[str, Any] | None:
        with self.store._connect() as conn:
            row = conn.execute(
                "SELECT payload_json FROM fact_snapshots WHERE snapshot_id = ?",
                (str(snapshot_id),),
            ).fetchone()
        if not row:
            return None
        return json.loads(row["payload_json"])

    def record_opportunity_universe(
        self,
        *,
        snapshot_id: str,
        entries: list[dict[str, Any]],
        now_utc: datetime | None = None,
    ) -> int:
        """Record ALL candidate opportunities (evaluated + unevaluated with skip_reason)."""
        now_s = _utc_iso(_utc_now(now_utc))
        inserted = 0
        with self.store._tx() as conn:
            for item in entries:
                sym = str(item.get("symbol") or "").strip().upper()
                if not sym:
                    continue
                rec_id = f"opp_{uuid.uuid4().hex[:12]}"
                cur = conn.execute(
                    """
                    INSERT OR REPLACE INTO opportunity_universe (
                        record_id, snapshot_id, symbol, evaluated, card_id, skip_reason, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        rec_id,
                        str(snapshot_id),
                        sym,
                        1 if item.get("evaluated") else 0,
                        str(item.get("card_id") or ""),
                        str(item.get("skip_reason") or ""),
                        now_s,
                    ),
                )
                inserted += int(cur.rowcount or 0)
        return inserted

    # ------------------------------------------------------------------
    # 2. Immutable Pre-Decision Cards
    # ------------------------------------------------------------------

    def lock_decision_card(
        self,
        *,
        opportunity_id: str,
        snapshot_id: str,
        symbol: str,
        chosen_action: str,
        hypotheses: dict[str, dict[str, Any]],
        arm: str = "v8_live",
        revision: int = 1,
        parent_card_id: str | None = None,
        ttl_minutes: float = 30.0,
        model_version: str = "",
        prompt_version: str = "",
        risk_version: str = "v7_guardrails",
        trigger_source: str = "PULSE",
        user_exposed: bool = False,
        user_opinion_note: str = "",
        confidence_label: str = "UNESTIMATED",
        confidence_prob: float | None = None,
        predicted_event: str = "",
        execution_params: dict[str, Any] | None = None,
        risk_budget_usdt: float | None = None,
        evidence_refs: list[str] | None = None,
        no_passive_order_reason: str = "",
        passive_eval: dict[str, Any] | None = None,
        chosen_path: str = "",
        wait_category: str = "",
        now_utc: datetime | None = None,
    ) -> dict[str, Any]:
        """Insert-only lock of a 3-hypothesis pre-decision card (supports WAIT & executable actions).

        Enforces strict referential integrity & substantive evidence:
        - `opportunity_id` and `symbol` must be non-empty.
        - `snapshot_id` MUST exist in `fact_snapshots` (no orphaned cards, blind bundle never has `snapshot=None`).
        - `LONG` and `SHORT` hypotheses MUST contain non-empty `evidence`, `counter_evidence`, and `invalidation`.
        - `WAIT` hypothesis MUST contain non-empty `waiting_for` and an expiration or invalidation trigger.
        """
        opp_id = str(opportunity_id or "").strip()
        if not opp_id:
            raise ValueError("opportunity_id must be non-empty")
        snap_id = str(snapshot_id or "").strip()
        if not snap_id:
            raise ValueError("snapshot_id must be non-empty")
        sym_up = str(symbol or "").strip().upper()
        if not sym_up:
            raise ValueError("symbol must be non-empty")

        act = str(chosen_action or "").strip().upper()
        if act not in VALID_CHOSEN_ACTIONS:
            raise ValueError(f"invalid chosen_action: {act!r}")

        def _has_text(val: Any) -> bool:
            if isinstance(val, str):
                return bool(val.strip())
            if isinstance(val, (list, tuple)):
                return any(isinstance(x, str) and bool(x.strip()) for x in val)
            return False

        for req_h in ("LONG", "SHORT", "WAIT"):
            if req_h not in hypotheses or not isinstance(hypotheses[req_h], dict):
                raise ValueError(f"hypotheses must contain structured '{req_h}' block")
        for dir_h in ("LONG", "SHORT"):
            blk = hypotheses[dir_h]
            if not _has_text(blk.get("evidence")):
                raise ValueError(f"{dir_h} hypothesis must contain non-empty 'evidence'")
            if not _has_text(blk.get("counter_evidence")):
                raise ValueError(f"{dir_h} hypothesis must contain non-empty 'counter_evidence'")
            if not _has_text(blk.get("invalidation")):
                raise ValueError(f"{dir_h} hypothesis must contain non-empty 'invalidation'")
        wait_blk = hypotheses["WAIT"]
        if not _has_text(wait_blk.get("waiting_for")):
            raise ValueError("WAIT hypothesis must contain non-empty 'waiting_for'")
        wait_exp = wait_blk.get("expires_in_min")
        if not (_has_text(wait_blk.get("invalidation")) or (wait_exp is not None and float(wait_exp) > 0)):
            raise ValueError("WAIT hypothesis must contain 'invalidation' or positive 'expires_in_min'")

        # Preserve caller's dict immutability while attaching 5-path passive-order reasoning
        norm_hypotheses: dict[str, dict[str, Any]] = {
            k: dict(v) if isinstance(v, dict) else v for k, v in hypotheses.items()
        }
        norm_wait = dict(norm_hypotheses["WAIT"])
        no_passive_txt = str(no_passive_order_reason or norm_wait.get("no_passive_order_reason") or "").strip()
        if no_passive_txt:
            norm_wait["no_passive_order_reason"] = no_passive_txt
        if passive_eval is not None:
            norm_wait["passive_eval"] = dict(passive_eval)

        path_norm = str(chosen_path or norm_wait.get("chosen_path") or "").strip().upper()
        if not path_norm:
            if act == "WAIT":
                path_norm = "STRICT_WAIT"
            elif act == "LONG":
                otype_ep = str((execution_params or {}).get("order_type") or "LIMIT").upper()
                tif_ep = str((execution_params or {}).get("tif") or "GTX").upper()
                path_norm = "PASSIVE_PULLBACK_LONG" if (otype_ep == "LIMIT" and tif_ep == "GTX") else "SPOT_LONG"
            elif act == "SHORT":
                otype_ep = str((execution_params or {}).get("order_type") or "LIMIT").upper()
                tif_ep = str((execution_params or {}).get("tif") or "GTX").upper()
                path_norm = "PASSIVE_BOUNCE_SHORT" if (otype_ep == "LIMIT" and tif_ep == "GTX") else "SPOT_SHORT"
        if path_norm and path_norm not in VALID_DECISION_PATHS:
            raise ValueError(f"invalid chosen_path: {path_norm!r}")
        if path_norm:
            norm_wait["chosen_path"] = path_norm

        wcat_norm = str(wait_category or norm_wait.get("wait_category") or "").strip().upper()
        if wcat_norm and wcat_norm not in VALID_WAIT_CATEGORIES:
            raise ValueError(f"invalid wait_category: {wcat_norm!r}")
        if wcat_norm:
            norm_wait["wait_category"] = wcat_norm

        norm_hypotheses["WAIT"] = norm_wait

        if confidence_prob is not None:
            prob = float(confidence_prob)
            if not (0.0 <= prob <= 1.0):
                raise ValueError("confidence_prob must be in [0.0, 1.0]")
            if not str(predicted_event or "").strip():
                raise ValueError("predicted_event is required whenever numeric confidence_prob is recorded")

        now_dt = _utc_now(now_utc)
        locked_s = _utc_iso(now_dt)
        expires_s = _utc_iso(now_dt + timedelta(minutes=max(1.0, float(ttl_minutes))))
        card_id = f"card_{now_dt.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"
        digest = compute_params_digest(execution_params)
        effective_risk = (
            float(execution_params["risk_budget_usdt"])
            if (execution_params and execution_params.get("risk_budget_usdt") is not None)
            else risk_budget_usdt
        )

        with self.store._tx() as conn:
            snap_exists = conn.execute(
                "SELECT 1 FROM fact_snapshots WHERE snapshot_id = ? LIMIT 1",
                (snap_id,),
            ).fetchone()
            if snap_exists is None:
                raise ValueError(
                    f"snapshot_id {snap_id!r} not found in fact_snapshots; save fact snapshot before locking card"
                )
            conn.execute(
                """
                INSERT INTO decision_cards (
                    card_id, opportunity_id, arm, revision, snapshot_id, parent_card_id,
                    symbol, locked_at_utc, expires_at_utc, model_version, prompt_version,
                    risk_version, trigger_source, user_exposed, user_opinion_note,
                    hypotheses_json, chosen_action, confidence_label, confidence_prob,
                    predicted_event, execution_params_json, params_digest, risk_budget_usdt,
                    evidence_refs_json, status, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'LOCKED', ?)
                """,
                (
                    card_id,
                    opp_id,
                    str(arm),
                    int(revision),
                    snap_id,
                    parent_card_id,
                    sym_up,
                    locked_s,
                    expires_s,
                    str(model_version),
                    str(prompt_version),
                    str(risk_version),
                    str(trigger_source),
                    1 if user_exposed else 0,
                    str(user_opinion_note or ""),
                    json.dumps(norm_hypotheses, ensure_ascii=False, sort_keys=True),
                    act,
                    str(confidence_label or "UNESTIMATED"),
                    confidence_prob,
                    str(predicted_event or ""),
                    json.dumps(execution_params or {}, ensure_ascii=False, sort_keys=True),
                    digest,
                    effective_risk,
                    json.dumps(list(evidence_refs or []), ensure_ascii=False),
                    locked_s,
                ),
            )
            # Keep opportunity_universe synchronized with every locked card
            conn.execute(
                """
                INSERT OR REPLACE INTO opportunity_universe (
                    record_id, snapshot_id, symbol, evaluated, card_id, skip_reason, created_at
                ) VALUES (?, ?, ?, 1, ?, '', ?)
                """,
                (f"opp_{uuid.uuid4().hex[:12]}", snap_id, sym_up, card_id, locked_s),
            )
        return self.get_card(card_id) or {}

    def reissue_decision_card(
        self,
        *,
        parent_card_id: str,
        new_execution_params: dict[str, Any],
        reason: str = "PRE_ORDER_RISK_RECALC",
        ttl_minutes: float | None = None,
        now_utc: datetime | None = None,
    ) -> dict[str, Any]:
        """Create an auditable revision card (`revision = parent + 1`) when pre-order risk/params recalculate."""
        parent = self.get_card(parent_card_id)
        if parent is None:
            raise KeyError(f"parent decision card not found: {parent_card_id}")
        now_dt = _utc_now(now_utc)
        rem_ttl = ttl_minutes
        if rem_ttl is None:
            try:
                exp_dt = _parse_utc(parent["expires_at_utc"])
                rem_ttl = max(5.0, (exp_dt - now_dt).total_seconds() / 60.0)
            except Exception:
                rem_ttl = 30.0
        param_diff = diff_execution_params(parent.get("execution_params"), new_execution_params)
        new_card = self.lock_decision_card(
            opportunity_id=parent["opportunity_id"],
            snapshot_id=parent["snapshot_id"],
            symbol=parent["symbol"],
            chosen_action=parent["chosen_action"],
            hypotheses=parent["hypotheses"],
            arm=parent.get("arm", "v8_live"),
            revision=int(parent.get("revision") or 1) + 1,
            parent_card_id=parent["card_id"],
            ttl_minutes=float(rem_ttl),
            model_version=parent.get("model_version", ""),
            prompt_version=parent.get("prompt_version", ""),
            risk_version=parent.get("risk_version", "v7_guardrails"),
            trigger_source=parent.get("trigger_source", "PULSE"),
            user_exposed=bool(parent.get("user_exposed")),
            user_opinion_note=parent.get("user_opinion_note", ""),
            confidence_label=parent.get("confidence_label", "UNESTIMATED"),
            confidence_prob=parent.get("confidence_prob"),
            predicted_event=parent.get("predicted_event", ""),
            execution_params=new_execution_params,
            risk_budget_usdt=new_execution_params.get("risk_budget_usdt"),
            evidence_refs=parent.get("evidence_refs") or [],
            now_utc=now_dt,
        )
        self.record_decision_event(
            idempotency_key=f"reissue_{parent['card_id']}_{new_card['card_id']}",
            event_type="CARD_REISSUED_ON_PARAM_RECALC",
            card_id=new_card["card_id"],
            symbol=new_card["symbol"],
            status="REISSUED",
            payload={
                "parent_card_id": parent["card_id"],
                "new_card_id": new_card["card_id"],
                "revision": new_card["revision"],
                "reason": str(reason),
                "param_diff": param_diff,
            },
            occurred_at_utc=now_dt,
        )
        return new_card

    def get_card(self, card_id: str) -> dict[str, Any] | None:
        with self.store._connect() as conn:
            row = conn.execute("SELECT * FROM decision_cards WHERE card_id = ?", (str(card_id),)).fetchone()
        if not row:
            return None
        d = dict(row)
        d["user_exposed"] = bool(d.get("user_exposed"))
        d["hypotheses"] = json.loads(d.pop("hypotheses_json", "{}"))
        d["execution_params"] = json.loads(d.pop("execution_params_json", "{}"))
        d["evidence_refs"] = json.loads(d.pop("evidence_refs_json", "[]"))
        wait_blk = d["hypotheses"].get("WAIT") if isinstance(d["hypotheses"], dict) else {}
        d["no_passive_order_reason"] = str((wait_blk or {}).get("no_passive_order_reason") or "")
        d["chosen_path"] = str((wait_blk or {}).get("chosen_path") or "")
        d["wait_category"] = str((wait_blk or {}).get("wait_category") or "")
        return d

    def list_cards(self, *, symbol: str | None = None, limit: int = 50) -> list[dict[str, Any]]:
        sql = "SELECT * FROM decision_cards"
        params: list[Any] = []
        if symbol:
            sql += " WHERE symbol = ?"
            params.append(symbol.strip().upper())
        sql += " ORDER BY locked_at_utc DESC LIMIT ?"
        params.append(max(1, int(limit)))
        with self.store._connect() as conn:
            rows = conn.execute(sql, params).fetchall()
        out: list[dict[str, Any]] = []
        for row in rows:
            d = dict(row)
            d["user_exposed"] = bool(d.get("user_exposed"))
            d["hypotheses"] = json.loads(d.pop("hypotheses_json", "{}"))
            d["execution_params"] = json.loads(d.pop("execution_params_json", "{}"))
            d["evidence_refs"] = json.loads(d.pop("evidence_refs_json", "[]"))
            wait_blk = d["hypotheses"].get("WAIT") if isinstance(d["hypotheses"], dict) else {}
            d["no_passive_order_reason"] = str((wait_blk or {}).get("no_passive_order_reason") or "")
            d["chosen_path"] = str((wait_blk or {}).get("chosen_path") or "")
            d["wait_category"] = str((wait_blk or {}).get("wait_category") or "")
            out.append(d)
        return out

    # ------------------------------------------------------------------
    # 3. Decision Events, Short-Tx Intents & Unknown-Receipt Reconciliation
    # ------------------------------------------------------------------

    def record_decision_event(
        self,
        *,
        idempotency_key: str,
        event_type: str,
        card_id: str = "",
        symbol: str = "",
        plan_id: str = "",
        client_order_id: str = "",
        order_id: int | None = None,
        parent_order_id: int | None = None,
        trade_id: str = "",
        position_side: str = "",
        campaign_id: str = "",
        status: str = "RECORDED",
        payload: dict[str, Any] | None = None,
        occurred_at_utc: datetime | None = None,
    ) -> dict[str, Any]:
        """Idempotently record a lifecycle event inside a short, self-contained SQLite transaction."""
        now_dt = _utc_now(occurred_at_utc)
        now_s = _utc_iso(now_dt)
        evt_id = f"devt_{uuid.uuid4().hex[:12]}"
        idem = str(idempotency_key or "").strip()
        if not idem:
            raise ValueError("idempotency_key is required")

        with self.store._tx() as conn:
            existing = conn.execute(
                "SELECT * FROM decision_events WHERE idempotency_key = ?",
                (idem,),
            ).fetchone()
            if existing is not None:
                d = dict(existing)
                d["payload"] = json.loads(d.pop("payload_json", "{}"))
                d["duplicate_reused"] = True
                return d
            conn.execute(
                """
                INSERT INTO decision_events (
                    event_id, idempotency_key, card_id, event_type, symbol,
                    plan_id, client_order_id, order_id, parent_order_id, trade_id,
                    position_side, campaign_id, status, payload_json,
                    occurred_at_utc, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    evt_id,
                    idem,
                    str(card_id or ""),
                    str(event_type or "").strip().upper(),
                    str(symbol or "").strip().upper(),
                    str(plan_id or ""),
                    str(client_order_id or ""),
                    order_id,
                    parent_order_id,
                    str(trade_id or ""),
                    str(position_side or "").strip().upper(),
                    str(campaign_id or ""),
                    str(status or "RECORDED").strip().upper(),
                    json.dumps(payload or {}, ensure_ascii=False, sort_keys=True),
                    now_s,
                    now_s,
                ),
            )
            row = conn.execute("SELECT * FROM decision_events WHERE event_id = ?", (evt_id,)).fetchone()
        d = dict(row)
        d["payload"] = json.loads(d.pop("payload_json", "{}"))
        d["duplicate_reused"] = False
        return d

    def update_event_status(
        self,
        *,
        idempotency_key: str,
        status: str,
        order_id: int | None = None,
        payload_update: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        """Update an order-intent status after a network call completes (never inside the network call)."""
        with self.store._tx() as conn:
            row = conn.execute(
                "SELECT * FROM decision_events WHERE idempotency_key = ?",
                (str(idempotency_key),),
            ).fetchone()
            if row is None:
                return None
            cur_payload = json.loads(row["payload_json"] or "{}")
            if payload_update:
                cur_payload.update(payload_update)
            new_oid = order_id if order_id is not None else row["order_id"]
            conn.execute(
                """
                UPDATE decision_events
                SET status = ?, order_id = ?, payload_json = ?
                WHERE idempotency_key = ?
                """,
                (
                    str(status).strip().upper(),
                    new_oid,
                    json.dumps(cur_payload, ensure_ascii=False, sort_keys=True),
                    str(idempotency_key),
                ),
            )
            updated = conn.execute(
                "SELECT * FROM decision_events WHERE idempotency_key = ?",
                (str(idempotency_key),),
            ).fetchone()
        d = dict(updated)
        d["payload"] = json.loads(d.pop("payload_json", "{}"))
        return d

    def update_order_intent_by_order_id(
        self,
        *,
        symbol: str,
        order_id: int,
        status: str,
        cancel_reason: str = "",
        payload_update: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        """Update an ORDER_INTENT row by `(symbol, order_id)` when a passive order fills or cancels."""
        sym_up = str(symbol or "").strip().upper()
        oid = int(order_id or 0)
        if not sym_up or oid <= 0:
            return None
        with self.store._tx() as conn:
            row = conn.execute(
                """
                SELECT * FROM decision_events
                WHERE event_type = 'ORDER_INTENT' AND symbol = ? AND order_id = ?
                ORDER BY occurred_at_utc DESC, created_at DESC LIMIT 1
                """,
                (sym_up, oid),
            ).fetchone()
            if row is None:
                return None
            cur_payload = json.loads(row["payload_json"] or "{}")
            st_up = str(status or "").strip().upper()
            cur_payload["exchange_status"] = st_up
            if cancel_reason:
                cur_payload["cancel_reason"] = str(cancel_reason).strip()
            if payload_update:
                cur_payload.update(payload_update)
            conn.execute(
                """
                UPDATE decision_events
                SET status = ?, payload_json = ?
                WHERE event_id = ?
                """,
                (st_up, json.dumps(cur_payload, ensure_ascii=False, sort_keys=True), row["event_id"]),
            )
            updated = conn.execute(
                "SELECT * FROM decision_events WHERE event_id = ?",
                (row["event_id"],),
            ).fetchone()
        if updated is None:
            return None
        d = dict(updated)
        d["payload"] = json.loads(d.pop("payload_json", "{}"))
        return d

    def update_order_terminal(
        self,
        *,
        order_id: int,
        status: str,
        symbol: str = "",
        cancel_reason: str = "",
        payload_update: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        """Record a terminal exchange outcome for an order intent by exchange order id."""
        oid = int(order_id or 0)
        if oid <= 0:
            return None
        new_status = str(status or "").strip().upper()
        if new_status not in {"FILLED", "CANCELED", "EXPIRED", "REJECTED", "CLOSED_FLAT"}:
            raise ValueError(f"invalid terminal order status: {new_status!r}")
        sym_up = str(symbol or "").strip().upper()
        if not sym_up:
            with self.store._connect() as conn:
                r = conn.execute(
                    "SELECT symbol FROM decision_events WHERE event_type = 'ORDER_INTENT' AND order_id = ? ORDER BY occurred_at_utc DESC, created_at DESC LIMIT 1",
                    (oid,),
                ).fetchone()
                if r is None:
                    return None
                sym_up = str(r["symbol"] or "").strip().upper()
        reason = cancel_reason or str((payload_update or {}).get("cancel_reason") or "")
        return self.update_order_intent_by_order_id(
            symbol=sym_up,
            order_id=oid,
            status=new_status,
            cancel_reason=reason,
            payload_update=payload_update,
        )

    def begin_order_intent(
        self,
        *,
        idempotency_key: str,
        card_id: str,
        symbol: str,
        client_order_id: str,
        execution_params: dict[str, Any],
        plan_id: str = "",
        now_utc: datetime | None = None,
    ) -> dict[str, Any]:
        """Short-transaction pre-send intent gate.

        - Commits BEFORE any exchange network call.
        - If an existing intent is `UNKNOWN_RECEIPT` or `SENDING`, blocks re-send until
          exchange reconciliation resolves its true state.
        """
        evt = self.record_decision_event(
            idempotency_key=idempotency_key,
            event_type="ORDER_INTENT",
            card_id=card_id,
            symbol=symbol,
            plan_id=plan_id,
            client_order_id=client_order_id,
            status="SENDING",
            payload={"execution_params": execution_params, "params_digest": compute_params_digest(execution_params)},
            occurred_at_utc=now_utc,
        )
        if evt.get("duplicate_reused"):
            st = str(evt.get("status") or "").upper()
            if st in {"UNKNOWN_RECEIPT", "SENDING"}:
                return {
                    "can_send": False,
                    "resend_blocked": True,
                    "reason": f"RECONCILE_REQUIRED_BEFORE_RETRY(status={st})",
                    "event": evt,
                }
            if st in {"ACKED", "FILLED"}:
                return {
                    "can_send": False,
                    "resend_blocked": True,
                    "reason": f"ALREADY_EXECUTED(status={st}, order_id={evt.get('order_id')})",
                    "event": evt,
                }
        return {"can_send": True, "resend_blocked": False, "reason": "OK", "event": evt}

    def reconcile_unknown_receipt(
        self,
        *,
        idempotency_key: str,
        open_orders: list[dict[str, Any]],
        user_trades: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Reconcile an `UNKNOWN_RECEIPT` intent against exchange open orders & trades by clientOrderId."""
        with self.store._connect() as conn:
            row = conn.execute(
                "SELECT * FROM decision_events WHERE idempotency_key = ?",
                (str(idempotency_key),),
            ).fetchone()
        if row is None:
            raise KeyError(f"unknown intent: {idempotency_key}")
        coid = str(row["client_order_id"] or "")
        for o in open_orders or []:
            if str(o.get("clientOrderId") or "") == coid and coid:
                oid = int(o.get("orderId") or 0) or None
                updated = self.update_event_status(
                    idempotency_key=idempotency_key,
                    status="ACKED",
                    order_id=oid,
                    payload_update={"reconciled_via": "open_orders", "exchange_status": o.get("status")},
                )
                return {"found_on_exchange": True, "resolved_status": "ACKED", "order_id": oid, "event": updated}
        for t in user_trades or []:
            if str(t.get("clientOrderId") or "") == coid and coid:
                oid = int(t.get("orderId") or 0) or None
                updated = self.update_event_status(
                    idempotency_key=idempotency_key,
                    status="FILLED",
                    order_id=oid,
                    payload_update={"reconciled_via": "user_trades", "trade_id": str(t.get("id") or "")},
                )
                return {"found_on_exchange": True, "resolved_status": "FILLED", "order_id": oid, "event": updated}

        updated = self.update_event_status(
            idempotency_key=idempotency_key,
            status="NOT_FOUND_SAFE_TO_REISSUE",
            payload_update={"reconciled_via": "not_found_on_exchange"},
        )
        return {"found_on_exchange": False, "resolved_status": "NOT_FOUND_SAFE_TO_REISSUE", "order_id": None, "event": updated}

    def evaluate_pre_order_card_gate(
        self,
        *,
        action_category: str,
        symbol: str,
        card_id: str | None = None,
        execution_params: dict[str, Any] | None = None,
        order_submitted_at_utc: datetime | None = None,
        enforce: bool | None = None,
        strict_param_consistency: bool = False,
    ) -> dict[str, Any]:
        """Verify pre-decision card before risk-increasing AI actions.

        - Emergency actions ALWAYS bypass (even when `enforce=True`).
        - Default `enforce=False` (record-only) logs violations without blocking trades.
        - When `strict_param_consistency=True` and an explicit `card_id` is provided,
          `PARAMS_MISMATCH` blocks execution before sending so silent parameter/risk drift
          never slips into Binance (caller may reject or explicitly reissue a revision card).
        """
        cat = str(action_category or "AI_OPEN").strip().upper()
        now_dt = _utc_now(order_submitted_at_utc)
        strict_enforce = is_decision_card_enforced() if enforce is None else bool(enforce)

        if cat in EMERGENCY_BYPASS_ACTIONS:
            self.record_decision_event(
                idempotency_key=f"emg_{cat}_{symbol}_{uuid.uuid4().hex[:10]}",
                event_type=f"EMERGENCY_BYPASS_{cat}",
                card_id=str(card_id or ""),
                symbol=symbol,
                status="BYPASSED",
                payload={"action_category": cat, "enforced_flag": strict_enforce},
                occurred_at_utc=now_dt,
            )
            return {
                "allowed": True,
                "bypassed": True,
                "mode": "EMERGENCY_BYPASS",
                "violations": [],
                "param_diff": {},
            }

        violations: list[str] = []
        param_diff: dict[str, dict[str, Any]] = {}
        card = self.get_card(card_id) if card_id else None
        if not card_id or card is None:
            violations.append("MISSING_DECISION_CARD")
        else:
            locked_dt = _parse_utc(card["locked_at_utc"])
            expires_dt = _parse_utc(card["expires_at_utc"])
            if locked_dt > now_dt:
                violations.append("LATE_CARD_AFTER_ORDER")
            if now_dt > expires_dt:
                violations.append("CARD_EXPIRED")
            if str(card.get("symbol") or "").upper() != str(symbol or "").strip().upper():
                violations.append("SYMBOL_MISMATCH")
            if str(card.get("chosen_action") or "").upper() == "WAIT":
                violations.append("CARD_CHOSEN_ACTION_IS_WAIT")
            if execution_params is not None:
                req_digest = compute_params_digest(execution_params)
                if card.get("params_digest") and req_digest != card.get("params_digest"):
                    violations.append("PARAMS_MISMATCH")
                    param_diff = diff_execution_params(card.get("execution_params"), execution_params)

        param_block = bool(strict_param_consistency and card_id and "PARAMS_MISMATCH" in violations)
        blocked = bool((violations and strict_enforce) or param_block)

        if violations:
            self.record_decision_event(
                idempotency_key=f"gate_{symbol}_{card_id or 'none'}_{uuid.uuid4().hex[:10]}",
                event_type="CARD_GATE_VIOLATION",
                card_id=str(card_id or ""),
                symbol=symbol,
                status="BLOCKED" if blocked else "RECORD_ONLY_WARN",
                payload={
                    "violations": violations,
                    "param_diff": param_diff,
                    "action_category": cat,
                    "enforced": strict_enforce,
                    "strict_param_consistency": bool(strict_param_consistency),
                },
                occurred_at_utc=now_dt,
            )

        return {
            "allowed": not blocked,
            "bypassed": False,
            "mode": "ENFORCED" if strict_enforce else ("PARAM_CONSISTENCY_GUARD" if param_block else "RECORD_ONLY"),
            "violations": violations,
            "param_diff": param_diff,
            "card_id": card_id,
        }

    # ------------------------------------------------------------------
    # 4. Blind Independent Evaluation Protocol (Append-Only)
    # ------------------------------------------------------------------

    def get_blind_review_bundle(self, card_id: str) -> dict[str, Any]:
        """Return strictly blinded review material: hides chosen_action, user opinion,
        execution params, subsequent prices, and PnL (including WAIT-only passive rejection notes)."""
        card = self.get_card(card_id)
        if card is None:
            raise KeyError(f"decision card not found: {card_id}")
        snapshot = self.get_fact_snapshot(card["snapshot_id"])
        blind_hyps: dict[str, Any] = {}
        for k, v in (card.get("hypotheses") or {}).items():
            if isinstance(v, dict):
                cleaned = dict(v)
                if k == "WAIT":
                    cleaned.pop("no_passive_order_reason", None)
                    cleaned.pop("passive_eval", None)
                    cleaned.pop("chosen_path", None)
                    cleaned.pop("wait_category", None)
                blind_hyps[k] = cleaned
            else:
                blind_hyps[k] = v
        return {
            "blind_protocol": True,
            "card_id": card["card_id"],
            "opportunity_id": card["opportunity_id"],
            "symbol": card["symbol"],
            "snapshot_id": card["snapshot_id"],
            "locked_at_utc": card["locked_at_utc"],
            "expires_at_utc": card["expires_at_utc"],
            "hypotheses": blind_hyps,
            "evidence_refs": card["evidence_refs"],
            "snapshot": snapshot,
            # Explicitly omitted: chosen_action, user_exposed, user_opinion_note,
            # execution_params, params_digest, confidence_prob, fills, PnL, no_passive_order_reason!
        }

    def record_decision_review(
        self,
        *,
        card_id: str,
        reviewer: str,
        phase: str,
        visible_material_version: str,
        is_blind: bool,
        pre_trade_quality: dict[str, Any] | None = None,
        post_trade_outcome: dict[str, Any] | None = None,
        attribution_tags: list[str] | None = None,
        counterfactual: dict[str, Any] | None = None,
        uncertainty_note: str = "",
        now_utc: datetime | None = None,
    ) -> dict[str, Any]:
        """Append-only review insert (revisions increment, prior judgments never overwritten)."""
        phase_up = str(phase or "").strip().upper()
        if phase_up not in {"BLIND_PRE", "CONSISTENCY_CHECK", "UNBLINDED_POST"}:
            raise ValueError(f"invalid review phase: {phase_up!r}")
        rev_name = str(reviewer or "").strip()
        if not rev_name:
            raise ValueError("reviewer is required")

        now_s = _utc_iso(_utc_now(now_utc))
        review_id = f"rev_{uuid.uuid4().hex[:12]}"

        with self.store._tx() as conn:
            # Integrity rule: a reviewer who has already seen unblinded outcome CANNOT submit a blind review!
            if is_blind or phase_up == "BLIND_PRE":
                seen_post = conn.execute(
                    """
                    SELECT 1 FROM decision_reviews
                    WHERE card_id = ? AND reviewer = ? AND (phase = 'UNBLINDED_POST' OR is_blind = 0)
                    LIMIT 1
                    """,
                    (str(card_id), rev_name),
                ).fetchone()
                if seen_post is not None:
                    raise ValueError(
                        f"reviewer {rev_name!r} already recorded an unblinded review for {card_id}; cannot claim blind review"
                    )

            row_max = conn.execute(
                """
                SELECT COALESCE(MAX(revision), 0) AS max_rev
                FROM decision_reviews
                WHERE card_id = ? AND reviewer = ? AND phase = ?
                """,
                (str(card_id), rev_name, phase_up),
            ).fetchone()
            next_rev = int(row_max["max_rev"] or 0) + 1

            conn.execute(
                """
                INSERT INTO decision_reviews (
                    review_id, card_id, reviewer, phase, revision,
                    visible_material_version, is_blind, pre_trade_quality_json,
                    post_trade_outcome_json, attribution_tags_json,
                    counterfactual_json, uncertainty_note, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    review_id,
                    str(card_id),
                    rev_name,
                    phase_up,
                    next_rev,
                    str(visible_material_version or ""),
                    1 if is_blind else 0,
                    json.dumps(pre_trade_quality or {}, ensure_ascii=False, sort_keys=True),
                    json.dumps(post_trade_outcome or {}, ensure_ascii=False, sort_keys=True),
                    json.dumps(list(attribution_tags or []), ensure_ascii=False),
                    json.dumps(counterfactual or {}, ensure_ascii=False, sort_keys=True),
                    str(uncertainty_note or ""),
                    now_s,
                ),
            )
            saved = conn.execute("SELECT * FROM decision_reviews WHERE review_id = ?", (review_id,)).fetchone()
        d = dict(saved)
        d["is_blind"] = bool(d.get("is_blind"))
        d["pre_trade_quality"] = json.loads(d.pop("pre_trade_quality_json", "{}"))
        d["post_trade_outcome"] = json.loads(d.pop("post_trade_outcome_json", "{}"))
        d["attribution_tags"] = json.loads(d.pop("attribution_tags_json", "[]"))
        d["counterfactual"] = json.loads(d.pop("counterfactual_json", "{}"))
        return d

    def list_reviews(self, card_id: str) -> list[dict[str, Any]]:
        with self.store._connect() as conn:
            rows = conn.execute(
                "SELECT * FROM decision_reviews WHERE card_id = ? ORDER BY created_at ASC, revision ASC",
                (str(card_id),),
            ).fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d["is_blind"] = bool(d.get("is_blind"))
            d["pre_trade_quality"] = json.loads(d.pop("pre_trade_quality_json", "{}"))
            d["post_trade_outcome"] = json.loads(d.pop("post_trade_outcome_json", "{}"))
            d["attribution_tags"] = json.loads(d.pop("attribution_tags_json", "[]"))
            d["counterfactual"] = json.loads(d.pop("counterfactual_json", "{}"))
            out.append(d)
        return out

    # ------------------------------------------------------------------
    # 5. 7-Day Trial Daily Observation Metrics Report (Read-Only)
    # ------------------------------------------------------------------

    def compute_trial_daily_report(
        self,
        *,
        days: int = 7,
        now_utc: datetime | None = None,
    ) -> dict[str, Any]:
        """Compute the 5 daily 7-day trial observation metrics from SQLite audit tables.

        Metrics per BJT calendar day and aggregated:
        1. WAIT cards & whether valid passive pullback/bounce opportunities were left unplaced.
        2. Missed moves (>=2.5% intra-day range in persisted snapshots) lacking passive pre-orders.
        3. Decision card vs order parameter consistency (matches / PARAMS_MISMATCH / reissues).
        4. Passive limit order stats (placed / filled / canceled / fill_rate / avg net RR / cancel reasons).
        5. Normal trades blocked by v8 gating (`CARD_GATE_VIOLATION` with status='BLOCKED').
        """
        now_dt = _utc_now(now_utc)
        cutoff = now_dt - timedelta(days=max(1, int(days)))
        cutoff_s = _utc_iso(cutoff)
        bjt_tz = timezone(timedelta(hours=8))

        def _bjt_day(iso_s: str) -> str:
            try:
                return _parse_utc(iso_s).astimezone(bjt_tz).strftime("%Y-%m-%d")
            except Exception:
                return str(iso_s or "")[:10]

        with self.store._connect() as conn:
            cards_raw = conn.execute(
                "SELECT * FROM decision_cards WHERE locked_at_utc >= ? ORDER BY locked_at_utc ASC",
                (cutoff_s,),
            ).fetchall()
            events_raw = conn.execute(
                "SELECT * FROM decision_events WHERE occurred_at_utc >= ? ORDER BY occurred_at_utc ASC",
                (cutoff_s,),
            ).fetchall()
            snaps_raw = conn.execute(
                "SELECT snapshot_id, as_of_utc, payload_json FROM fact_snapshots WHERE as_of_utc >= ? ORDER BY as_of_utc ASC",
                (cutoff_s,),
            ).fetchall()
            try:
                pending_p0_row = conn.execute(
                    "SELECT COUNT(*) AS c FROM agent_events WHERE status='PENDING' AND priority='P0_CRITICAL'"
                ).fetchone()
                pending_p0 = int(pending_p0_row["c"] or 0) if pending_p0_row else 0
            except Exception:
                pending_p0 = 0

        by_day: dict[str, dict[str, Any]] = {}

        def _day_bucket(day_s: str) -> dict[str, Any]:
            if day_s not in by_day:
                by_day[day_s] = {
                    "date_bjt": day_s,
                    "cards_total": 0,
                    "path_counts": {
                        "SPOT_LONG": 0,
                        "SPOT_SHORT": 0,
                        "PASSIVE_PULLBACK_LONG": 0,
                        "PASSIVE_BOUNCE_SHORT": 0,
                        "STRICT_WAIT": 0,
                    },
                    "wait_cards_total": 0,
                    "wait_breakdown": {
                        "REASONABLE_WAIT": 0,
                        "RISK_CONSTRAINED": 0,
                        "MISSED_PASSIVE_SETUP": 0,
                    },
                    "wait_missing_no_passive_reason": 0,
                    "wait_with_unplaced_passive_candidate": 0,
                    "wait_details": [],
                    "order_intents_total": 0,
                    "params_match_count": 0,
                    "params_mismatch_count": 0,
                    "cards_reissued_count": 0,
                    "mismatch_details": [],
                    "passive_orders_placed": 0,
                    "passive_orders_filled": 0,
                    "passive_orders_canceled": 0,
                    "passive_orders_open": 0,
                    "passive_net_rr_samples": [],
                    "filled_passive_outcomes": [],
                    "cancel_reasons": {},
                    "v8_blocked_normal_trades": 0,
                    "v8_blocked_details": [],
                    "missed_moves_without_passive_order": [],
                    "_ordered_symbols": set(),
                }
            return by_day[day_s]

        def _classify_wait_category(reason_txt: str, explicit_cat: str, unplaced_hit: bool, peval: Any) -> str:
            if explicit_cat in VALID_WAIT_CATEGORIES:
                return explicit_cat
            if unplaced_hit:
                return "MISSED_PASSIVE_SETUP"
            if isinstance(peval, dict):
                blocked_any = any(
                    isinstance(peval.get(k), dict) and peval[k].get("blocked_by_guardrail") is True
                    for k in ("pullback_long", "bounce_short")
                )
                if blocked_any:
                    return "RISK_CONSTRAINED"
            low = reason_txt.lower()
            if any(k in low for k in ("同桶", "休市", "禁开", "熔断", "风控", "atr<", "槽位满", "guardrail", "holiday", "same_bucket")):
                return "RISK_CONSTRAINED"
            return "REASONABLE_WAIT"

        cards_by_id: dict[str, dict[str, Any]] = {}
        for row in cards_raw:
            c = dict(row)
            c["hypotheses"] = json.loads(c.get("hypotheses_json") or "{}")
            c["execution_params"] = json.loads(c.get("execution_params_json") or "{}")
            cards_by_id[c["card_id"]] = c
            day_s = _bjt_day(c["locked_at_utc"])
            b = _day_bucket(day_s)
            b["cards_total"] += 1
            act = str(c.get("chosen_action") or "").upper()
            wait_blk = c["hypotheses"].get("WAIT") if isinstance(c["hypotheses"], dict) else {}
            chosen_p = str((wait_blk or {}).get("chosen_path") or "").strip().upper()
            if not chosen_p:
                if act == "WAIT":
                    chosen_p = "STRICT_WAIT"
                elif act == "LONG":
                    ep_c = c.get("execution_params") or {}
                    chosen_p = (
                        "PASSIVE_PULLBACK_LONG"
                        if (str(ep_c.get("order_type") or "LIMIT").upper() == "LIMIT" and str(ep_c.get("tif") or "GTX").upper() == "GTX")
                        else "SPOT_LONG"
                    )
                elif act == "SHORT":
                    ep_c = c.get("execution_params") or {}
                    chosen_p = (
                        "PASSIVE_BOUNCE_SHORT"
                        if (str(ep_c.get("order_type") or "LIMIT").upper() == "LIMIT" and str(ep_c.get("tif") or "GTX").upper() == "GTX")
                        else "SPOT_SHORT"
                    )
            if chosen_p in b["path_counts"]:
                b["path_counts"][chosen_p] += 1

            if act == "WAIT":
                b["wait_cards_total"] += 1
                reason_txt = str((wait_blk or {}).get("no_passive_order_reason") or "").strip()
                if not reason_txt:
                    b["wait_missing_no_passive_reason"] += 1
                peval = (wait_blk or {}).get("passive_eval")
                unplaced_hit = False
                if isinstance(peval, dict):
                    for leg_k in ("pullback_long", "bounce_short"):
                        leg = peval.get(leg_k)
                        if isinstance(leg, dict) and leg.get("meets_min_rr") is True and not leg.get("blocked_by_guardrail"):
                            unplaced_hit = True
                if unplaced_hit:
                    b["wait_with_unplaced_passive_candidate"] += 1
                wcat = _classify_wait_category(
                    reason_txt,
                    str((wait_blk or {}).get("wait_category") or "").strip().upper(),
                    unplaced_hit,
                    peval,
                )
                b["wait_breakdown"][wcat] = int(b["wait_breakdown"].get(wcat, 0)) + 1
                b["wait_details"].append(
                    {
                        "card_id": c["card_id"],
                        "symbol": c["symbol"],
                        "wait_category": wcat,
                        "no_passive_order_reason": reason_txt or "(未填写)",
                        "unplaced_passive_candidate": unplaced_hit,
                    }
                )

        # Track mismatches & intents by day
        mismatch_card_ids: set[str] = set()
        for row in events_raw:
            ev = dict(row)
            payload = json.loads(ev.get("payload_json") or "{}")
            day_s = _bjt_day(ev["occurred_at_utc"])
            b = _day_bucket(day_s)
            etype = str(ev.get("event_type") or "").upper()
            st = str(ev.get("status") or "").upper()
            cid = str(ev.get("card_id") or "")

            if etype == "CARD_GATE_VIOLATION":
                viols = list(payload.get("violations") or [])
                if "PARAMS_MISMATCH" in viols:
                    b["params_mismatch_count"] += 1
                    if cid:
                        mismatch_card_ids.add(cid)
                    b["mismatch_details"].append(
                        {
                            "event_id": ev["event_id"],
                            "card_id": cid,
                            "symbol": ev.get("symbol", ""),
                            "status": st,
                            "param_diff": payload.get("param_diff") or {},
                        }
                    )
                if st == "BLOCKED":
                    b["v8_blocked_normal_trades"] += 1
                    b["v8_blocked_details"].append(
                        {
                            "event_id": ev["event_id"],
                            "card_id": cid,
                            "symbol": ev.get("symbol", ""),
                            "violations": viols,
                        }
                    )
            elif etype == "CARD_REISSUED_ON_PARAM_RECALC":
                b["cards_reissued_count"] += 1
            elif etype == "ORDER_INTENT":
                b["order_intents_total"] += 1
                sym_ev = str(ev.get("symbol") or "").upper()
                if sym_ev:
                    b["_ordered_symbols"].add(sym_ev)
                ep = payload.get("execution_params") if isinstance(payload, dict) else {}
                if not isinstance(ep, dict):
                    ep = {}
                if cid and cid not in mismatch_card_ids:
                    card_obj = cards_by_id.get(cid)
                    if card_obj and (not card_obj.get("params_digest") or card_obj.get("params_digest") == payload.get("params_digest")):
                        b["params_match_count"] += 1
                is_passive = str(ep.get("order_type") or "LIMIT").upper() == "LIMIT" and str(ep.get("tif") or "GTX").upper() == "GTX"
                if is_passive:
                    b["passive_orders_placed"] += 1
                    ex_st = str(payload.get("exchange_status") or st).upper()
                    if st == "FILLED" or ex_st == "FILLED":
                        b["passive_orders_filled"] += 1
                        planned_rr = None
                        try:
                            entry_p = float(ep.get("entry_price") or 0)
                            sl_p = float(ep.get("stop_loss") or 0)
                            tp_p = float(ep.get("take_profit") or 0)
                            if entry_p > 0 and sl_p > 0 and tp_p > 0 and abs(entry_p - sl_p) > 0:
                                planned_rr = round(abs(tp_p - entry_p) / abs(entry_p - sl_p), 2)
                        except Exception:
                            planned_rr = None
                        b["filled_passive_outcomes"].append(
                            {
                                "symbol": sym_ev,
                                "order_id": ev.get("order_id"),
                                "card_id": cid,
                                "entry_price": ep.get("entry_price"),
                                "stop_loss": ep.get("stop_loss"),
                                "take_profit": ep.get("take_profit"),
                                "planned_rr": planned_rr,
                                "realized_net_r": payload.get("realized_net_r"),
                                "realized_net_usdt": payload.get("realized_net_usdt"),
                            }
                        )
                    elif st in {"CANCELED", "EXPIRED"} or ex_st in {"CANCELED", "EXPIRED"}:
                        b["passive_orders_canceled"] += 1
                        creason = str(payload.get("cancel_reason") or ex_st or "CANCELED")
                        b["cancel_reasons"][creason] = int(b["cancel_reasons"].get(creason, 0)) + 1
                    else:
                        b["passive_orders_open"] += 1
                    try:
                        entry_p = float(ep.get("entry_price") or 0)
                        sl_p = float(ep.get("stop_loss") or 0)
                        tp_p = float(ep.get("take_profit") or 0)
                        if entry_p > 0 and sl_p > 0 and tp_p > 0 and abs(entry_p - sl_p) > 0:
                            b["passive_net_rr_samples"].append(round(abs(tp_p - entry_p) / abs(entry_p - sl_p), 2))
                    except Exception:
                        pass

        # Missed moves (>=2.5% move between snapshots in same BJT day on non-held, non-ordered symbols)
        snap_prices_by_day: dict[str, dict[str, list[float]]] = {}
        held_by_day: dict[str, set[str]] = {}
        for row in snaps_raw:
            day_s = _bjt_day(row["as_of_utc"])
            _day_bucket(day_s)
            try:
                p = json.loads(row["payload_json"] or "{}")
            except Exception:
                continue
            held_set = held_by_day.setdefault(day_s, set())
            for pos in p.get("positions") or []:
                s = str(pos.get("symbol") or "").upper()
                if s:
                    held_set.add(s)
            day_px = snap_prices_by_day.setdefault(day_s, {})
            for obs in p.get("observations") or []:
                s = str(obs.get("symbol") or "").upper()
                raw_blk = obs.get("raw") if isinstance(obs.get("raw"), dict) else {}
                mp_obj = raw_blk.get("mark_price") if isinstance(raw_blk.get("mark_price"), dict) else {}
                lt_obj = raw_blk.get("last_trade_price") if isinstance(raw_blk.get("last_trade_price"), dict) else {}
                px = mp_obj.get("value") or lt_obj.get("value") or obs.get("mark_price") or obs.get("last_price")
                bucket_name = str(obs.get("bucket") or "")
                if s and px and float(px) > 0 and bucket_name not in {"US_MEGA_TECH", "SEMI_AI", "GOLD_MACRO"}:
                    day_px.setdefault(s, []).append(float(px))

        for day_s, sym_map in snap_prices_by_day.items():
            b = _day_bucket(day_s)
            held_s = held_by_day.get(day_s, set())
            ordered_s = b["_ordered_symbols"]
            for sym, pxs in sorted(sym_map.items()):
                if len(pxs) < 2 or sym in held_s or sym in ordered_s:
                    continue
                lo, hi = min(pxs), max(pxs)
                if lo > 0:
                    rng_pct = (hi / lo - 1.0) * 100.0
                    if rng_pct >= 2.5:
                        b["missed_moves_without_passive_order"].append(
                            {
                                "symbol": sym,
                                "low": round(lo, 6),
                                "high": round(hi, 6),
                                "range_pct": round(rng_pct, 2),
                                "net_pct": round((pxs[-1] / pxs[0] - 1.0) * 100.0, 2),
                            }
                        )

        daily_rows: list[dict[str, Any]] = []
        tot_passive_placed = 0
        tot_passive_filled = 0
        tot_passive_canceled = 0
        tot_rr: list[float] = []
        tot_intents = 0
        tot_match = 0
        tot_mismatch = 0
        tot_reissued = 0
        tot_wait = 0
        tot_wait_missing_reason = 0
        tot_wait_unplaced = 0
        tot_blocked = 0
        tot_paths = {k: 0 for k in ("SPOT_LONG", "SPOT_SHORT", "PASSIVE_PULLBACK_LONG", "PASSIVE_BOUNCE_SHORT", "STRICT_WAIT")}
        tot_wait_breakdown = {k: 0 for k in ("REASONABLE_WAIT", "RISK_CONSTRAINED", "MISSED_PASSIVE_SETUP")}

        for day_s in sorted(by_day.keys()):
            b = by_day[day_s]
            b.pop("_ordered_symbols", None)
            rr_list = b.pop("passive_net_rr_samples", [])
            placed = int(b["passive_orders_placed"])
            filled = int(b["passive_orders_filled"])
            b["passive_fill_rate"] = round(filled / placed, 4) if placed > 0 else None
            b["passive_avg_rr"] = round(sum(rr_list) / len(rr_list), 2) if rr_list else None
            b["missed_moves_without_passive_count"] = len(b["missed_moves_without_passive_order"])
            daily_rows.append(b)

            for pk, pv in b["path_counts"].items():
                tot_paths[pk] = int(tot_paths.get(pk, 0)) + int(pv)
            for wk, wv in b["wait_breakdown"].items():
                tot_wait_breakdown[wk] = int(tot_wait_breakdown.get(wk, 0)) + int(wv)
            tot_passive_placed += placed
            tot_passive_filled += filled
            tot_passive_canceled += int(b["passive_orders_canceled"])
            tot_rr.extend(rr_list)
            tot_intents += int(b["order_intents_total"])
            tot_match += int(b["params_match_count"])
            tot_mismatch += int(b["params_mismatch_count"])
            tot_reissued += int(b["cards_reissued_count"])
            tot_wait += int(b["wait_cards_total"])
            tot_wait_missing_reason += int(b["wait_missing_no_passive_reason"])
            tot_wait_unplaced += int(b["wait_with_unplaced_passive_candidate"])
            tot_blocked += int(b["v8_blocked_normal_trades"])

        return {
            "window_days": max(1, int(days)),
            "generated_at_utc": _utc_iso(now_dt),
            "feature_switches": {
                "decision_cards_enabled": is_decision_cards_enabled(),
                "decision_card_enforced": is_decision_card_enforced(),
            },
            "pending_p0_events": pending_p0,
            "summary": {
                "days_observed": len(daily_rows),
                "path_counts": tot_paths,
                "wait_cards_total": tot_wait,
                "wait_breakdown": tot_wait_breakdown,
                "wait_missing_no_passive_reason": tot_wait_missing_reason,
                "wait_with_unplaced_passive_candidate": tot_wait_unplaced,
                "order_intents_total": tot_intents,
                "params_match_count": tot_match,
                "params_mismatch_count": tot_mismatch,
                "cards_reissued_count": tot_reissued,
                "passive_orders_placed": tot_passive_placed,
                "passive_orders_filled": tot_passive_filled,
                "passive_orders_canceled": tot_passive_canceled,
                "passive_fill_rate": round(tot_passive_filled / tot_passive_placed, 4) if tot_passive_placed > 0 else None,
                "passive_avg_rr": round(sum(tot_rr) / len(tot_rr), 2) if tot_rr else None,
                "v8_blocked_normal_trades": tot_blocked,
            },
            "daily": daily_rows,
        }
