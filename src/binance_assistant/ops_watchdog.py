"""Apex Desk OS v8 — Ops Noise Reduction, Parallel Notification Router & Liveness Watchdog (Batch D).

Design contract (Architecture Spec Section 4 & Section 6):
- Independent feature switch: `DESK_ENABLE_V8_NOTIFIER` (default `"0"` -> shadow/parallel
  comparison ONLY; legacy notifier stays primary until verified!).
- Priority routing:
  * `P0_CRITICAL`: immediate bypass, ZERO throttling/dedupe suppression, tracks incident ID,
    requires explicit resolve with actor+evidence.
  * `P1_ACTIONABLE`: lifecycle changes merged by order lineage; any protection/exposure
    anomaly automatically escalates to `P0_CRITICAL`.
  * `RESEARCH`: only wakes on pre-registered alert conditions; pure market alerts aggregate
    by `(symbol, event_type, direction)` with 30-minute TTL; NEVER expires fills, closes,
    or safety events.
  * `ROUTINE`: counted in background for daily summary only (zero main-window wakeups).
- Parallel comparison (`shadow_compare=True`): compares legacy vs v8 wakeups over the same
  event stream, measuring per-priority counts, dedupe ratio, P0 miss count, and P0 delay.
  ANY P0 miss (`p0_missed_count > 0`) or delay exceeding threshold (`p0_max_delay_s > max_p0_delay_s`)
  sets `fallback_to_legacy=True` immediately (noise reduction NEVER trades off P0 safety!).
- Low-frequency independent liveness watchdog (`check_cockpit_liveness`): checks 8890
  HTTP health reachability, `LIVE_WS` mode, last reconcile age, backup health, and event
  consumer heartbeat — read-only probe, NEVER spawns duplicate trading processes!
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx

PROTECTED_NEVER_EXPIRE_TYPES: frozenset[str] = frozenset(
    {
        "CRITICAL_NAKED_POSITION",
        "UNPROTECTED_POSITION_NO_HARD_SL",
        "PROTECTION_FAILED",
        "DUPLICATE_FILL_OVER_LIMIT",
        "WS_DEGRADED_PROLONGED",
        "WS_BE_HANDOFF_FAILED",
        "ORDER_FILLED",
        "OCO_FILLED",
        "OCO_MULTI_FILL",
        "EXIT_POLICY_CLOSED",
        "POSITION_CLOSED",
    }
)


def is_v8_notifier_enabled() -> bool:
    return str(os.getenv("DESK_ENABLE_V8_NOTIFIER", "0")).strip().lower() in {"1", "true", "yes", "on"}


def _utc_now(now_utc: datetime | None = None) -> datetime:
    if now_utc is None:
        return datetime.now(timezone.utc)
    if now_utc.tzinfo is None:
        return now_utc.replace(tzinfo=timezone.utc)
    return now_utc.astimezone(timezone.utc)


def _utc_iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _parse_utc(val: Any, fallback: datetime) -> datetime:
    if isinstance(val, datetime):
        return _utc_now(val)
    if isinstance(val, str) and val.strip():
        try:
            dt = datetime.fromisoformat(val.strip().replace("Z", "+00:00"))
            return _utc_now(dt)
        except Exception:
            return fallback
    return fallback


@dataclass
class ParallelComparisonMetrics:
    total_events: int = 0
    by_level: dict[str, int] = field(default_factory=lambda: {"P0": 0, "P1": 0, "RESEARCH": 0, "ROUTINE": 0})
    legacy_wakeups: int = 0
    v8_wakeups: int = 0
    v8_suppressed_dedupe: int = 0
    v8_suppressed_expired: int = 0
    v8_suppressed_unregistered: int = 0
    p0_total: int = 0
    p0_delivered: int = 0
    p0_missed_count: int = 0
    p0_max_delay_s: float = 0.0
    fallback_to_legacy: bool = False
    fallback_reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        dedupe_rate = round(self.v8_suppressed_dedupe / self.total_events, 4) if self.total_events > 0 else 0.0
        noise_reduction = (
            round((self.legacy_wakeups - self.v8_wakeups) / self.legacy_wakeups, 4)
            if self.legacy_wakeups > 0
            else 0.0
        )
        return {
            "total_events": self.total_events,
            "by_level": dict(self.by_level),
            "legacy_wakeups": self.legacy_wakeups,
            "v8_wakeups": self.v8_wakeups,
            "v8_suppressed_dedupe": self.v8_suppressed_dedupe,
            "v8_suppressed_expired": self.v8_suppressed_expired,
            "v8_suppressed_unregistered": self.v8_suppressed_unregistered,
            "dedupe_rate": dedupe_rate,
            "noise_reduction_ratio": noise_reduction,
            "p0_total": self.p0_total,
            "p0_delivered": self.p0_delivered,
            "p0_missed_count": self.p0_missed_count,
            "p0_max_delay_s": round(self.p0_max_delay_s, 3),
            "fallback_to_legacy": self.fallback_to_legacy,
            "fallback_reason": self.fallback_reason,
        }


class EventNotificationRouter:
    """Noise-reducing event router with mandatory P0 bypass and legacy parallel comparison."""

    def __init__(
        self,
        *,
        shadow_compare: bool = True,
        research_ttl_minutes: float = 30.0,
        p1_merge_window_seconds: float = 60.0,
        max_p0_delay_s: float = 5.0,
        registered_conditions: set[str] | None = None,
    ) -> None:
        self.shadow_compare = bool(shadow_compare)
        self.research_ttl_minutes = float(research_ttl_minutes)
        self.p1_merge_window_seconds = float(p1_merge_window_seconds)
        self.max_p0_delay_s = float(max_p0_delay_s)
        self.registered_conditions: set[str] = {str(c).strip().upper() for c in (registered_conditions or set()) if c}
        self._seen_event_ids: set[str] = set()
        self._p1_lineage_last: dict[str, datetime] = {}
        self._research_last: dict[tuple[str, str, str], datetime] = {}
        self.metrics = ParallelComparisonMetrics()
        self.audit_log: list[dict[str, Any]] = []

    def classify_level(self, event: dict[str, Any]) -> str:
        prio = str(event.get("priority") or "").strip().upper()
        etype = str(event.get("event_type") or "").strip().upper()
        payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}

        # Automatic escalation: any protection or exposure anomaly escalates to P0 immediately!
        if (
            prio == "P0_CRITICAL"
            or etype in {"CRITICAL_NAKED_POSITION", "UNPROTECTED_POSITION_NO_HARD_SL", "PROTECTION_FAILED", "DUPLICATE_FILL_OVER_LIMIT", "WS_BE_HANDOFF_FAILED"}
            or bool(payload.get("protection_abnormal"))
            or bool(payload.get("exposure_abnormal"))
        ):
            return "P0"
        if prio == "P1_ACTIONABLE" or etype in {"ORDER_FILLED", "PARTIAL_FILL", "OCO_FILLED", "OCO_MULTI_FILL", "OCO_SIBLING_CANCEL_FAILED", "EXIT_POLICY_CLOSED", "ORDER_EXPIRED", "RISK_THRESHOLD_CROSSED"}:
            return "P1"
        if prio in {"RESEARCH", "P2_RESEARCH"} or etype.startswith(("RESEARCH_", "ALERT_", "PRICE_LEVEL_", "CALENDAR_")):
            return "RESEARCH"
        return "ROUTINE"

    def route(
        self,
        event: dict[str, Any],
        *,
        now_utc: datetime | None = None,
        delivery_delay_s: float = 0.0,
        simulate_v8_drop: bool = False,
    ) -> dict[str, Any]:
        """Evaluate one event through both legacy baseline and v8 routing without double-sending."""
        now_dt = _utc_now(now_utc)
        ev_id = str(event.get("event_id") or "")
        etype = str(event.get("event_type") or "").strip().upper()
        sym = str(event.get("symbol") or "").strip().upper()
        payload = event.get("payload") if isinstance(event.get("payload"), dict) else {}
        created_dt = _parse_utc(event.get("created_at"), now_dt)

        # Replay idempotency by event_id
        if ev_id and ev_id in self._seen_event_ids:
            return {
                "event_id": ev_id,
                "duplicate_replay": True,
                "level": self.classify_level(event),
                "v8_wake": False,
                "legacy_wake": False,
                "active_sender": "NONE_DUPLICATE",
                "reason": "REPLAY_IDEMPOTENT_SKIP",
            }
        if ev_id:
            self._seen_event_ids.add(ev_id)

        level = self.classify_level(event)
        self.metrics.total_events += 1
        self.metrics.by_level[level] = self.metrics.by_level.get(level, 0) + 1

        # Legacy baseline wakes on P0, P1, and any non-routine event (plus noisy market alerts)
        legacy_wake = level in {"P0", "P1", "RESEARCH"} or etype in {"P1_LIQ_SPIKE", "P1_BASIS_JUMP"}
        if legacy_wake:
            self.metrics.legacy_wakeups += 1

        v8_wake = False
        reason = ""

        if level == "P0":
            self.metrics.p0_total += 1
            if simulate_v8_drop:
                # Explicitly test safety fallback when v8 misses a P0!
                v8_wake = False
                self.metrics.p0_missed_count += 1
                self.metrics.fallback_to_legacy = True
                self.metrics.fallback_reason = f"P0_MISSED(event_id={ev_id}, type={etype})"
                reason = "P0_MISSED_TRIGGER_FALLBACK"
            else:
                v8_wake = True
                self.metrics.p0_delivered += 1
                self.metrics.p0_max_delay_s = max(self.metrics.p0_max_delay_s, float(delivery_delay_s))
                if float(delivery_delay_s) > self.max_p0_delay_s:
                    self.metrics.fallback_to_legacy = True
                    self.metrics.fallback_reason = f"P0_DELAY_EXCEEDED({delivery_delay_s:.2f}s>{self.max_p0_delay_s:.2f}s)"
                reason = "P0_IMMEDIATE_BYPASS"

        elif level == "P1":
            lineage_key = str(payload.get("origin_order_id") or payload.get("order_id") or payload.get("group_id") or f"{sym}:{etype}")
            prev_ts = self._p1_lineage_last.get(lineage_key)
            # Never dedupe final fills/closes; only merge rapid intermediate updates on same lineage
            is_terminal = etype in {"ORDER_FILLED", "OCO_FILLED", "OCO_MULTI_FILL", "EXIT_POLICY_CLOSED", "OCO_SIBLING_CANCEL_FAILED"}
            if (not is_terminal) and prev_ts is not None and (now_dt - prev_ts).total_seconds() < self.p1_merge_window_seconds:
                v8_wake = False
                self.metrics.v8_suppressed_dedupe += 1
                reason = f"P1_MERGED_BY_LINEAGE({lineage_key})"
            else:
                v8_wake = True
                self._p1_lineage_last[lineage_key] = now_dt
                reason = "P1_STATE_CHANGE"

        elif level == "RESEARCH":
            age_min = (now_dt - created_dt).total_seconds() / 60.0
            cond_key = str(payload.get("condition_id") or f"{sym}:{etype}").strip().upper()
            direction = str(payload.get("direction") or "NEUTRAL").strip().upper()
            agg_key = (sym, etype, direction)

            if etype not in PROTECTED_NEVER_EXPIRE_TYPES and age_min > self.research_ttl_minutes:
                v8_wake = False
                self.metrics.v8_suppressed_expired += 1
                reason = f"RESEARCH_EXPIRED({age_min:.1f}m>{self.research_ttl_minutes:.0f}m)"
            elif self.registered_conditions and cond_key not in self.registered_conditions:
                v8_wake = False
                self.metrics.v8_suppressed_unregistered += 1
                reason = f"RESEARCH_UNREGISTERED({cond_key})"
            elif agg_key in self._research_last and (now_dt - self._research_last[agg_key]).total_seconds() < self.research_ttl_minutes * 60.0:
                v8_wake = False
                self.metrics.v8_suppressed_dedupe += 1
                reason = f"RESEARCH_AGGREGATED({agg_key})"
            else:
                v8_wake = True
                self._research_last[agg_key] = now_dt
                reason = "RESEARCH_REGISTERED_TRIGGER"

        else:
            v8_wake = False
            reason = "ROUTINE_DAILY_SUMMARY_ONLY"

        if v8_wake:
            self.metrics.v8_wakeups += 1

        # Strictly ONE active sender to prevent duplicate notifications during parallel comparison!
        use_legacy_sender = self.shadow_compare or self.metrics.fallback_to_legacy or (not is_v8_notifier_enabled())
        active_sender = ("LEGACY" if legacy_wake else "NONE") if use_legacy_sender else ("V8" if v8_wake else "NONE")

        rec = {
            "event_id": ev_id,
            "event_type": etype,
            "symbol": sym,
            "level": level,
            "legacy_wake": legacy_wake,
            "v8_wake": v8_wake,
            "active_sender": active_sender,
            "fallback_to_legacy": self.metrics.fallback_to_legacy,
            "reason": reason,
            "evaluated_at_utc": _utc_iso(now_dt),
        }
        self.audit_log.append(rec)
        return rec


def check_cockpit_liveness(
    *,
    health_url: str = "http://127.0.0.1:8890/api/health",
    health_payload: dict[str, Any] | None = None,
    consumer_last_heartbeat_utc: datetime | str | None = None,
    last_reconcile_utc: datetime | str | None = None,
    now_utc: datetime | None = None,
    max_ws_age_s: float = 30.0,
    max_consumer_age_s: float = 180.0,
    max_reconcile_age_s: float = 300.0,
    max_backup_age_hours: float = 3.0,
    timeout_s: float = 3.0,
) -> dict[str, Any]:
    """Low-frequency read-only liveness probe for 8890 process, WS, reconcile, backup, and consumer.

    NEVER spawns duplicate trading processes; returns structured P0/P1 findings so an
    external alert path can wake the operator when 8890 or the event consumer goes dark.
    """
    now_dt = _utc_now(now_utc)
    issues: list[dict[str, Any]] = []
    data = health_payload

    if data is None:
        try:
            resp = httpx.get(health_url, timeout=timeout_s)
            if resp.status_code != 200:
                issues.append({"severity": "P0", "code": "COCKPIT_HTTP_ERROR", "detail": f"HTTP {resp.status_code}"})
            else:
                data = resp.json()
        except Exception as exc:
            issues.append({"severity": "P0", "code": "COCKPIT_UNREACHABLE", "detail": str(exc)})
            return {
                "ok": False,
                "severity": "P0",
                "checked_at_utc": _utc_iso(now_dt),
                "cockpit_reachable": False,
                "issues": issues,
                "action_hint": "FALLBACK_LEGACY_HEARTBEAT_AND_ALERT_OPERATOR",
            }

    # 1. WS Hub check (compatible with both Batch A `/api/health` keys `ws`/`state` and `ws_hub`/`mode`)
    ws = (data or {}).get("ws_hub") or (data or {}).get("ws") or {}
    ws_mode = str(ws.get("mode") or ws.get("state") or "UNKNOWN")
    ws_age = ws.get("last_msg_age_s")
    if ws_mode not in {"LIVE_WS", "CONNECTED"}:
        issues.append({"severity": "P1", "code": "WS_NOT_LIVE", "detail": f"ws_mode={ws_mode}"})
    elif ws_age is not None and float(ws_age) > max_ws_age_s:
        issues.append({"severity": "P0", "code": "WS_STALE", "detail": f"last_msg_age_s={ws_age}>{max_ws_age_s}"})

    # 2. Maintenance / Backup check (compatible with `maintenance.tasks.backup` and `maintenance.backup`)
    maint = (data or {}).get("maintenance") or {}
    bkp = (maint.get("tasks") or {}).get("backup") or maint.get("backup") or {}
    bkp_err = bkp.get("error") if "error" in bkp else bkp.get("last_error")
    bkp_ok_ts = bkp.get("last_success_utc") or bkp.get("last_success_at") or maint.get("last_success_utc")
    if bkp_err:
        issues.append({"severity": "P1", "code": "BACKUP_ERROR", "detail": str(bkp_err)})
    if bkp_ok_ts:
        bkp_dt = _parse_utc(bkp_ok_ts, now_dt)
        bkp_age_h = (now_dt - bkp_dt).total_seconds() / 3600.0
        if bkp_age_h > max_backup_age_hours:
            issues.append({"severity": "P1", "code": "BACKUP_STALE", "detail": f"age={bkp_age_h:.2f}h>{max_backup_age_hours}h"})

    # 3. Last reconcile freshness
    if last_reconcile_utc is not None:
        rec_dt = _parse_utc(last_reconcile_utc, now_dt)
        rec_age = (now_dt - rec_dt).total_seconds()
        if rec_age > max_reconcile_age_s:
            issues.append({"severity": "P0", "code": "RECONCILE_STALE", "detail": f"age={rec_age:.1f}s>{max_reconcile_age_s}s"})

    # 4. Event consumer heartbeat freshness
    if consumer_last_heartbeat_utc is not None:
        con_dt = _parse_utc(consumer_last_heartbeat_utc, now_dt)
        con_age = (now_dt - con_dt).total_seconds()
        if con_age > max_consumer_age_s:
            issues.append({"severity": "P0", "code": "EVENT_CONSUMER_DARK", "detail": f"age={con_age:.1f}s>{max_consumer_age_s}s"})

    # 5. Unresolved P0 backlog check (supports both state_store.pending_summary()['by_priority'] and flat dicts)
    summary = (data or {}).get("pending_events_summary") or {}
    by_prio = summary.get("by_priority") if isinstance(summary.get("by_priority"), dict) else summary
    p0_pending = int(by_prio.get("P0_CRITICAL") or 0)
    if p0_pending > 0:
        issues.append({"severity": "P0", "code": "UNRESOLVED_P0_BACKLOG", "detail": f"p0_pending={p0_pending}"})

    severities = {i["severity"] for i in issues}
    overall_sev = "P0" if "P0" in severities else ("P1" if "P1" in severities else "OK")
    return {
        "ok": len(issues) == 0,
        "severity": overall_sev,
        "checked_at_utc": _utc_iso(now_dt),
        "cockpit_reachable": True,
        "ws_mode": ws_mode,
        "p0_pending": p0_pending,
        "issues": issues,
        "action_hint": "FALLBACK_LEGACY_HEARTBEAT_AND_ALERT_OPERATOR" if overall_sev == "P0" else "NONE",
    }
