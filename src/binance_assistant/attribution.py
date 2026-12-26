"""Apex Desk OS v8 — Trade-Level Campaign Attribution & Monetary Conservation Engine (Batch C).

Design contract (Architecture Spec Section 3.3 & Section 6):
- Groups continuous zero-to-zero position lifecycles per `(account_alias, symbol, position_side)`
  into `campaign` records.
  * Split fills & partial TPs stay inside the SAME campaign (never inflate sample count).
  * Cross-zero flips cleanly close the previous campaign and start a new campaign.
  * Order replacement preserves `parent_order_id` lineage.
  * Same symbol traded sequentially by USER then AI produces separate campaigns with distinct cohorts.
  * Hedge dual-side (`LONG` + `SHORT` simultaneous on same symbol) tracks independent campaigns.
- Source cohorts: `AI_AUTO`, `USER_DIRECTED`, `USER_EXPOSED`, `MIXED`, `UNKNOWN`.
  * Substantive manual intervention on an AI-initiated campaign converts it to `MIXED`
    while preserving `ai_initiated=True`, so an "all AI-initiated" cohort (`AI_AUTO + MIXED(ai_initiated)`)
    still reports all AI-originated losses without survivorship hiding.
- Locked initial risk denominator: computed strictly from entry fills and original SL
  (cumulative on risk-increasing adds; zero-risk adds merged into parent; NEVER recomputed
  from remaining qty or moved SL). Missing initial SL marks `initial_risk_status="PENDING_AUDIT"`.
- Funding fee allocation: replayed at the EXACT settlement timestamp using actual held qty
  per `(symbol, position_side)`. Ambiguous or zero-holding income rows go into
  `unallocated_pending` (never forced by whole symbol or remaining qty).
- Strict monetary conservation:
  `sum(cohort_net_usdt) + unallocated_pending_usdt + adjustments_usdt == exchange_window_trading_net_usdt`
  with `TRANSFER` isolated strictly outside trading PnL.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from .state_store import DeskStateStore

VALID_COHORTS: tuple[str, ...] = ("AI_AUTO", "USER_DIRECTED", "USER_EXPOSED", "MIXED", "UNKNOWN")
NON_TRADING_INCOME_TYPES: frozenset[str] = frozenset({"TRANSFER", "WELCOME_BONUS", "INTERNAL_TRANSFER"})


def _f(val: Any) -> float:
    if val is None or isinstance(val, bool):
        return 0.0
    try:
        return float(val)
    except (TypeError, ValueError):
        return 0.0


def _ms_to_iso(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000.0, tz=timezone.utc).isoformat().replace("+00:00", "Z")


def _infer_source_from_coid(coid: str | None) -> str:
    up = str(coid or "").strip().upper()
    if up.startswith("AI_"):
        return "AI_AUTO"
    if up.startswith(("UD_", "UI_", "USR_", "USER_", "EXT_")):
        return "USER_DIRECTED"
    return "UNKNOWN"


def _resolve_order_meta(
    order_id: int,
    coid: str | None,
    order_lineage: dict[int, dict[str, Any]],
) -> dict[str, Any]:
    """Walk parent_order_id lineage to inherit source_cohort, card_id, initial_sl, and user_exposed."""
    visited: set[int] = set()
    cur_oid = order_id
    merged: dict[str, Any] = {}
    chain: list[int] = []
    while cur_oid and cur_oid not in visited and cur_oid in order_lineage:
        visited.add(cur_oid)
        chain.append(cur_oid)
        row = order_lineage[cur_oid]
        for k, v in row.items():
            if k not in merged or merged[k] is None:
                merged[k] = v
        parent_oid = int(row.get("parent_order_id") or 0)
        if parent_oid <= 0 or parent_oid == cur_oid:
            break
        cur_oid = parent_oid

    src = str(merged.get("source_cohort") or "").strip().upper()
    if src not in VALID_COHORTS:
        src = _infer_source_from_coid(coid or merged.get("client_order_id"))
    if src == "AI_AUTO" and bool(merged.get("user_exposed")):
        src = "USER_EXPOSED"
    merged["source_cohort"] = src
    merged["lineage_chain"] = chain or ([order_id] if order_id else [])
    return merged


def deduplicate_income_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Deduplicate multi-page Binance income rows stably by primary exchange identity."""
    seen: set[tuple[Any, ...]] = set()
    out: list[dict[str, Any]] = []
    for idx, r in enumerate(rows or []):
        if not isinstance(r, dict):
            continue
        tran_id = str(r.get("tranId") or r.get("tradeId") or "")
        ts = int(r.get("time") or 0)
        itype = str(r.get("incomeType") or "").upper()
        sym = str(r.get("symbol") or "").upper()
        amt = str(r.get("income") or "0")
        asset = str(r.get("asset") or "USDT").upper()
        key = (tran_id, ts, itype, sym, amt, asset) if tran_id else (f"noid_{idx}", ts, itype, sym, amt, asset)
        if key in seen:
            continue
        seen.add(key)
        out.append(r)
    out.sort(key=lambda r: (int(r.get("time") or 0), str(r.get("tranId") or ""), str(r.get("incomeType") or "")))
    return out


@dataclass
class _CampaignState:
    campaign_id: str
    account_alias: str
    symbol: str
    position_side: str  # LONG or SHORT
    opened_ms: int
    closed_ms: int | None = None
    qty: float = 0.0
    max_qty: float = 0.0
    entry_notional: float = 0.0
    entry_qty_total: float = 0.0
    source_cohort: str = "UNKNOWN"
    initial_cohort: str = "UNKNOWN"
    ai_initiated: bool = False
    manual_intervened: bool = False
    card_ids: list[str] = field(default_factory=list)
    order_ids: list[int] = field(default_factory=list)
    fill_count: int = 0
    realized_pnl_usdt: float = 0.0
    commission_usdt: float = 0.0  # signed (negative cost, positive rebate)
    funding_usdt: float = 0.0     # signed
    adjustments_usdt: float = 0.0
    locked_initial_risk_usdt: float = 0.0
    initial_risk_known: bool = True
    initial_risk_legs: list[dict[str, Any]] = field(default_factory=list)
    qty_timeline: list[tuple[int, float]] = field(default_factory=list)  # (ts_ms, qty_after)

    @property
    def status(self) -> str:
        return "CLOSED" if self.closed_ms is not None else "OPEN"

    @property
    def net_pnl_usdt(self) -> float:
        return self.realized_pnl_usdt + self.commission_usdt + self.funding_usdt + self.adjustments_usdt

    @property
    def net_r(self) -> float | None:
        if not self.initial_risk_known or self.locked_initial_risk_usdt <= 1e-9:
            return None
        return round(self.net_pnl_usdt / self.locked_initial_risk_usdt, 4)

    def qty_at(self, ts_ms: int) -> float:
        q = 0.0
        for t, val in self.qty_timeline:
            if t <= ts_ms:
                q = val
            else:
                break
        return q

    def to_dict(self) -> dict[str, Any]:
        avg_entry = (self.entry_notional / self.entry_qty_total) if self.entry_qty_total > 0 else 0.0
        return {
            "campaign_id": self.campaign_id,
            "account_alias": self.account_alias,
            "symbol": self.symbol,
            "position_side": self.position_side,
            "status": self.status,
            "opened_at_utc": _ms_to_iso(self.opened_ms),
            "closed_at_utc": _ms_to_iso(self.closed_ms) if self.closed_ms is not None else None,
            "opened_ms": self.opened_ms,
            "closed_ms": self.closed_ms,
            "source_cohort": self.source_cohort,
            "initial_cohort": self.initial_cohort,
            "ai_initiated": self.ai_initiated,
            "manual_intervened": self.manual_intervened,
            "card_ids": list(dict.fromkeys(self.card_ids)),
            "order_ids": list(dict.fromkeys(self.order_ids)),
            "fill_count": self.fill_count,
            "max_qty": round(self.max_qty, 8),
            "remaining_qty": round(self.qty, 8),
            "avg_entry_price": round(avg_entry, 8),
            "realized_pnl_usdt": round(self.realized_pnl_usdt, 6),
            "commission_usdt": round(self.commission_usdt, 6),
            "funding_usdt": round(self.funding_usdt, 6),
            "adjustments_usdt": round(self.adjustments_usdt, 6),
            "net_pnl_usdt": round(self.net_pnl_usdt, 6),
            "locked_initial_risk_usdt": round(self.locked_initial_risk_usdt, 6) if self.initial_risk_known else None,
            "initial_risk_status": "LOCKED" if self.initial_risk_known else "PENDING_AUDIT",
            "net_r": self.net_r,
            "initial_risk_legs": list(self.initial_risk_legs),
        }


def reconstruct_campaigns_and_allocate(
    *,
    trades: list[dict[str, Any]],
    incomes: list[dict[str, Any]],
    account_alias: str = "main",
    order_lineage: dict[int, dict[str, Any]] | None = None,
    asset_usdt_rates: dict[str, float] | None = None,
    window_start_ms: int | None = None,
    window_end_ms: int | None = None,
    store: DeskStateStore | None = None,
) -> dict[str, Any]:
    """Reconstruct zero-to-zero campaigns from fills and strictly reconcile exchange income."""
    lineage = order_lineage or {}
    rates = {k.upper(): float(v) for k, v in (asset_usdt_rates or {"USDT": 1.0, "USDC": 1.0}).items()}
    rates.setdefault("USDT", 1.0)

    # Sort & dedupe fills chronologically
    seen_tids: set[tuple[str, str]] = set()
    sorted_trades: list[dict[str, Any]] = []
    for idx, t in enumerate(trades or []):
        sym = str(t.get("symbol") or "").upper()
        tid = str(t.get("id") or f"notid_{idx}")
        if (sym, tid) in seen_tids:
            continue
        seen_tids.add((sym, tid))
        sorted_trades.append(t)
    sorted_trades.sort(key=lambda r: (int(r.get("time") or 0), str(r.get("id") or "")))

    active_by_key: dict[tuple[str, str], _CampaignState] = {}
    all_campaigns: list[_CampaignState] = []
    # For one-way (`BOTH`) mode cross-zero tracking: signed net qty per symbol
    oneway_net: dict[str, float] = {}
    trade_to_campaign: dict[tuple[str, str], _CampaignState] = {}
    order_to_campaigns: dict[tuple[str, int], list[_CampaignState]] = {}

    def _start_campaign(sym: str, pos_side: str, ts_ms: int, meta: dict[str, Any]) -> _CampaignState:
        cid = f"cmp_{sym}_{pos_side}_{ts_ms}_{len(all_campaigns)+1}"
        cohort = str(meta.get("source_cohort") or "UNKNOWN")
        cmp = _CampaignState(
            campaign_id=cid,
            account_alias=account_alias,
            symbol=sym,
            position_side=pos_side,
            opened_ms=ts_ms,
            source_cohort=cohort,
            initial_cohort=cohort,
            ai_initiated=(cohort in {"AI_AUTO", "USER_EXPOSED"}),
        )
        active_by_key[(sym, pos_side)] = cmp
        all_campaigns.append(cmp)
        return cmp

    def _apply_cohort_interaction(cmp: _CampaignState, fill_cohort: str) -> None:
        if fill_cohort == "UNKNOWN":
            return
        if cmp.source_cohort == "UNKNOWN":
            cmp.source_cohort = fill_cohort
            cmp.initial_cohort = fill_cohort
            cmp.ai_initiated = fill_cohort in {"AI_AUTO", "USER_EXPOSED"}
            return
        if cmp.source_cohort == fill_cohort:
            return
        # Any substantive cross-source interaction marks campaign MIXED (preserving ai_initiated!)
        if fill_cohort == "USER_DIRECTED" and cmp.ai_initiated:
            cmp.manual_intervened = True
            cmp.source_cohort = "MIXED"
        elif cmp.source_cohort != fill_cohort:
            cmp.source_cohort = "MIXED"

    def _lock_entry_risk(cmp: _CampaignState, fill_px: float, add_qty: float, meta: dict[str, Any]) -> None:
        if bool(meta.get("is_zero_risk_pyramid")):
            cmp.initial_risk_legs.append({"qty": add_qty, "entry": fill_px, "risk_usdt": 0.0, "note": "ZERO_RISK_PYRAMID"})
            return
        init_sl = meta.get("initial_sl")
        if init_sl is None or _f(init_sl) <= 0:
            cmp.initial_risk_known = False
            return
        sl_f = _f(init_sl)
        sl_dist = abs(fill_px - sl_f)
        if sl_dist <= 0:
            cmp.initial_risk_known = False
            return
        est_fric = _f(meta.get("est_friction_usdt"))
        leg_risk = sl_dist * add_qty + est_fric
        cmp.locked_initial_risk_usdt += leg_risk
        cmp.initial_risk_legs.append({"qty": add_qty, "entry": fill_px, "initial_sl": sl_f, "risk_usdt": round(leg_risk, 6)})

    def _apply_fill_leg(
        *,
        sym: str,
        pos_side: str,
        is_open_leg: bool,
        qty: float,
        px: float,
        ts_ms: int,
        oid: int,
        tid: str,
        meta: dict[str, Any],
    ) -> _CampaignState:
        key = (sym, pos_side)
        cmp = active_by_key.get(key)
        if is_open_leg:
            if cmp is None:
                cmp = _start_campaign(sym, pos_side, ts_ms, meta)
            else:
                _apply_cohort_interaction(cmp, str(meta.get("source_cohort") or "UNKNOWN"))
            cmp.qty += qty
            cmp.max_qty = max(cmp.max_qty, cmp.qty)
            cmp.entry_notional += px * qty
            cmp.entry_qty_total += qty
            _lock_entry_risk(cmp, px, qty, meta)
        else:
            if cmp is None:
                # Closing a pre-window open position -> create campaign so income still reconciles
                cmp = _start_campaign(sym, pos_side, ts_ms, meta)
                cmp.qty = qty
                cmp.max_qty = qty
                cmp.initial_risk_known = False
            else:
                _apply_cohort_interaction(cmp, str(meta.get("source_cohort") or "UNKNOWN"))
            cmp.qty = max(0.0, cmp.qty - qty)
            if cmp.qty <= 1e-9:
                cmp.qty = 0.0
                cmp.closed_ms = ts_ms
                active_by_key.pop(key, None)

        cmp.fill_count += 1
        cmp.qty_timeline.append((ts_ms, cmp.qty))
        if oid:
            cmp.order_ids.append(oid)
            order_to_campaigns.setdefault((sym, oid), []).append(cmp)
        if meta.get("card_id"):
            cmp.card_ids.append(str(meta["card_id"]))
        trade_to_campaign[(sym, tid)] = cmp
        return cmp

    # 1. Replay all fills to construct zero-to-zero campaigns
    for t in sorted_trades:
        sym = str(t.get("symbol") or "").upper()
        tid = str(t.get("id") or "")
        oid = int(t.get("orderId") or 0)
        coid = str(t.get("clientOrderId") or "")
        ts_ms = int(t.get("time") or 0)
        side = str(t.get("side") or "").upper()
        ps_raw = str(t.get("positionSide") or "BOTH").upper()
        qty = abs(_f(t.get("qty")))
        px = _f(t.get("price"))
        if qty <= 0 or not sym:
            continue

        meta = _resolve_order_meta(oid, coid, lineage)

        if ps_raw in {"LONG", "SHORT"}:
            is_open = (ps_raw == "LONG" and side == "BUY") or (ps_raw == "SHORT" and side == "SELL")
            _apply_fill_leg(sym=sym, pos_side=ps_raw, is_open_leg=is_open, qty=qty, px=px, ts_ms=ts_ms, oid=oid, tid=tid, meta=meta)
        else:
            # One-way (`BOTH`) mode: split cleanly if a single fill crosses zero!
            signed_delta = qty if side == "BUY" else -qty
            prev_net = oneway_net.get(sym, 0.0)
            new_net = prev_net + signed_delta
            oneway_net[sym] = 0.0 if abs(new_net) <= 1e-9 else new_net

            if abs(prev_net) <= 1e-9:
                ps = "LONG" if signed_delta > 0 else "SHORT"
                _apply_fill_leg(sym=sym, pos_side=ps, is_open_leg=True, qty=qty, px=px, ts_ms=ts_ms, oid=oid, tid=tid, meta=meta)
            elif (prev_net > 0 and signed_delta > 0) or (prev_net < 0 and signed_delta < 0):
                ps = "LONG" if prev_net > 0 else "SHORT"
                _apply_fill_leg(sym=sym, pos_side=ps, is_open_leg=True, qty=qty, px=px, ts_ms=ts_ms, oid=oid, tid=tid, meta=meta)
            else:
                # Reducing or crossing zero
                prev_ps = "LONG" if prev_net > 0 else "SHORT"
                close_qty = min(abs(prev_net), qty)
                _apply_fill_leg(sym=sym, pos_side=prev_ps, is_open_leg=False, qty=close_qty, px=px, ts_ms=ts_ms, oid=oid, tid=tid, meta=meta)
                rem_qty = qty - close_qty
                if rem_qty > 1e-9:
                    new_ps = "LONG" if signed_delta > 0 else "SHORT"
                    _apply_fill_leg(sym=sym, pos_side=new_ps, is_open_leg=True, qty=rem_qty, px=px, ts_ms=ts_ms, oid=oid, tid=f"{tid}_flip", meta=meta)

    # 2. Deduplicate and allocate EVERY exchange income row in window with strict conservation
    dedup_incomes = deduplicate_income_rows(incomes)
    allocations: list[dict[str, Any]] = []
    unallocated_pending: list[dict[str, Any]] = []
    transfers: list[dict[str, Any]] = []
    exchange_trading_net_usdt = 0.0
    transfers_net_usdt = 0.0

    for idx, row in enumerate(dedup_incomes):
        ts_ms = int(row.get("time") or 0)
        if window_start_ms is not None and ts_ms < window_start_ms:
            continue
        if window_end_ms is not None and ts_ms > window_end_ms:
            continue
        itype = str(row.get("incomeType") or "").upper()
        sym = str(row.get("symbol") or "").upper()
        asset = str(row.get("asset") or "USDT").upper()
        raw_amt = _f(row.get("income"))
        rate = rates.get(asset)
        raw_key = str(row.get("tranId") or row.get("tradeId") or f"{itype}_{sym}_{ts_ms}_{idx}")

        if itype in NON_TRADING_INCOME_TYPES:
            usdt_amt = raw_amt * (rate if rate is not None else 1.0)
            transfers_net_usdt += usdt_amt
            transfers.append({"raw_key": raw_key, "income_type": itype, "asset": asset, "raw_amount": raw_amt, "usdt_amount": round(usdt_amt, 6), "time_ms": ts_ms})
            continue

        if rate is None:
            # Missing FX rate for non-USDT asset -> cannot guess, place in pending
            unallocated_pending.append(
                {
                    "raw_record_key": raw_key,
                    "biz_type": itype,
                    "symbol": sym,
                    "asset": asset,
                    "raw_amount": raw_amt,
                    "usdt_amount": raw_amt,
                    "reason": f"MISSING_FX_RATE({asset})",
                    "time_ms": ts_ms,
                }
            )
            exchange_trading_net_usdt += raw_amt
            continue

        usdt_amt = raw_amt * rate
        exchange_trading_net_usdt += usdt_amt

        def _emit_alloc(cmp: _CampaignState | None, ratio: float, alloc_seq: int, reason: str = "") -> None:
            part = usdt_amt * ratio
            cohort = cmp.source_cohort if cmp is not None else "UNKNOWN"
            alloc_row = {
                "allocation_id": f"alloc_{uuid.uuid4().hex[:12]}",
                "account_alias": account_alias,
                "biz_type": itype,
                "raw_record_key": raw_key,
                "alloc_seq": alloc_seq,
                "symbol": sym,
                "position_side": cmp.position_side if cmp is not None else "",
                "campaign_id": cmp.campaign_id if cmp is not None else "",
                "card_id": (cmp.card_ids[0] if (cmp and cmp.card_ids) else ""),
                "source_cohort": cohort,
                "raw_amount": raw_amt * ratio,
                "asset": asset,
                "usdt_rate": rate,
                "usdt_amount": part,
                "alloc_ratio": ratio,
                "pending_reason": reason,
                "occurred_at_utc": _ms_to_iso(ts_ms),
            }
            allocations.append(alloc_row)
            if cmp is None:
                unallocated_pending.append({**alloc_row, "reason": reason})
            else:
                if itype == "REALIZED_PNL":
                    cmp.realized_pnl_usdt += part
                elif itype in {"COMMISSION", "COMMISSION_REBATE"}:
                    cmp.commission_usdt += part
                elif itype == "FUNDING_FEE":
                    cmp.funding_usdt += part
                else:
                    cmp.adjustments_usdt += part

        # Match strategy A: exact tradeId match (for REALIZED_PNL / COMMISSION / COMMISSION_REBATE)
        trade_id_ref = str(row.get("tradeId") or "")
        matched_cmp: _CampaignState | None = None
        if trade_id_ref and (sym, trade_id_ref) in trade_to_campaign:
            matched_cmp = trade_to_campaign[(sym, trade_id_ref)]

        if matched_cmp is not None:
            _emit_alloc(matched_cmp, 1.0, 0)
            continue

        # Match strategy B: FUNDING_FEE allocated strictly by actual held qty at exact settlement ts_ms
        if itype == "FUNDING_FEE" and sym:
            holders = [(c, c.qty_at(ts_ms)) for c in all_campaigns if c.symbol == sym and c.qty_at(ts_ms) > 1e-9]
            if len(holders) == 1:
                _emit_alloc(holders[0][0], 1.0, 0)
                continue
            if len(holders) > 1:
                # If both LONG & SHORT open simultaneously at funding time, sign determines net side;
                # without exact per-side rate split, check if same side or move to pending
                sides = {c.position_side for c, _ in holders}
                if len(sides) == 1:
                    tot_q = sum(q for _, q in holders)
                    for seq_i, (c, q) in enumerate(holders):
                        _emit_alloc(c, q / tot_q, seq_i)
                    continue
                _emit_alloc(None, 1.0, 0, reason="AMBIGUOUS_HEDGE_DUAL_SIDE_FUNDING")
                continue
            _emit_alloc(None, 1.0, 0, reason="NO_OPEN_CAMPAIGN_AT_FUNDING_TS")
            continue

        # Match strategy C: orderId match or unique active campaign at ts_ms (for commission rebates / PnL without tradeId)
        oid_ref = int(row.get("orderId") or 0)
        if oid_ref and (sym, oid_ref) in order_to_campaigns:
            c_list = list(dict.fromkeys(order_to_campaigns[(sym, oid_ref)]))
            if len(c_list) == 1:
                _emit_alloc(c_list[0], 1.0, 0)
                continue

        # Fallback: check if exactly ONE campaign for this symbol spans ts_ms
        spanning = [
            c
            for c in all_campaigns
            if c.symbol == sym and c.opened_ms <= ts_ms and (c.closed_ms is None or ts_ms <= c.closed_ms + 5000)
        ]
        if len(spanning) == 1:
            _emit_alloc(spanning[0], 1.0, 0)
        else:
            _emit_alloc(None, 1.0, 0, reason="UNMATCHED_OR_AMBIGUOUS_INCOME_ROW")

    # 3. Aggregate by cohort & verify strict conservation
    by_cohort: dict[str, dict[str, Any]] = {
        k: {
            "campaigns_total": 0,
            "campaigns_closed": 0,
            "campaigns_open": 0,
            "realized_pnl_usdt": 0.0,
            "commission_usdt": 0.0,
            "funding_usdt": 0.0,
            "adjustments_usdt": 0.0,
            "net_pnl_usdt": 0.0,
            "closed_r_values": [],
        }
        for k in VALID_COHORTS
    }
    all_ai_initiated = {
        "campaigns_total": 0,
        "campaigns_closed": 0,
        "campaigns_open": 0,
        "mixed_count": 0,
        "net_pnl_usdt": 0.0,
    }

    for c in all_campaigns:
        bucket = by_cohort.setdefault(c.source_cohort, by_cohort["UNKNOWN"])
        bucket["campaigns_total"] += 1
        if c.status == "CLOSED":
            bucket["campaigns_closed"] += 1
            if c.net_r is not None:
                bucket["closed_r_values"].append(c.net_r)
        else:
            bucket["campaigns_open"] += 1
        bucket["realized_pnl_usdt"] += c.realized_pnl_usdt
        bucket["commission_usdt"] += c.commission_usdt
        bucket["funding_usdt"] += c.funding_usdt
        bucket["adjustments_usdt"] += c.adjustments_usdt
        bucket["net_pnl_usdt"] += c.net_pnl_usdt

        if c.ai_initiated:
            all_ai_initiated["campaigns_total"] += 1
            if c.status == "CLOSED":
                all_ai_initiated["campaigns_closed"] += 1
            else:
                all_ai_initiated["campaigns_open"] += 1
            if c.source_cohort == "MIXED":
                all_ai_initiated["mixed_count"] += 1
            all_ai_initiated["net_pnl_usdt"] += c.net_pnl_usdt

    for k, b in by_cohort.items():
        rvals = b.pop("closed_r_values")
        b["mean_net_r"] = round(sum(rvals) / len(rvals), 4) if rvals else None
        for fk in ("realized_pnl_usdt", "commission_usdt", "funding_usdt", "adjustments_usdt", "net_pnl_usdt"):
            b[fk] = round(b[fk], 6)
    all_ai_initiated["net_pnl_usdt"] = round(all_ai_initiated["net_pnl_usdt"], 6)

    cohort_sum = sum(c.net_pnl_usdt for c in all_campaigns)
    unalloc_sum = sum(float(u.get("usdt_amount") or 0.0) for u in unallocated_pending)
    reconciliation_diff = round((cohort_sum + unalloc_sum) - exchange_trading_net_usdt, 8)

    # Optionally persist allocations into SQLite `execution_allocations`
    if store is not None and allocations:
        now_s = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        with store._tx() as conn:
            for a in allocations:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO execution_allocations (
                        allocation_id, account_alias, biz_type, raw_record_key, alloc_seq,
                        symbol, position_side, campaign_id, card_id, source_cohort,
                        raw_amount, asset, usdt_rate, usdt_amount, alloc_ratio,
                        pending_reason, occurred_at_utc, meta_json, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '{}', ?)
                    """,
                    (
                        a["allocation_id"],
                        a["account_alias"],
                        a["biz_type"],
                        a["raw_record_key"],
                        a["alloc_seq"],
                        a["symbol"],
                        a["position_side"],
                        a["campaign_id"],
                        a["card_id"],
                        a["source_cohort"],
                        a["raw_amount"],
                        a["asset"],
                        a["usdt_rate"],
                        a["usdt_amount"],
                        a["alloc_ratio"],
                        a["pending_reason"],
                        a["occurred_at_utc"],
                        now_s,
                    ),
                )

    return {
        "account_alias": account_alias,
        "campaigns": [c.to_dict() for c in all_campaigns],
        "by_cohort": by_cohort,
        "all_ai_initiated": all_ai_initiated,
        "unallocated_pending": unallocated_pending,
        "unallocated_pending_usdt": round(unalloc_sum, 6),
        "transfers": transfers,
        "transfers_net_usdt": round(transfers_net_usdt, 6),
        "exchange_window_trading_net_usdt": round(exchange_trading_net_usdt, 6),
        "allocated_plus_pending_usdt": round(cohort_sum + unalloc_sum, 6),
        "reconciliation_diff_usdt": reconciliation_diff,
        "conservation_ok": abs(reconciliation_diff) <= 1e-6,
        "allocations_count": len(allocations),
    }
