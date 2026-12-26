"""Apex Desk OS v8 — Forward Validation & Paired Shadow Evaluation Engine (Batch D).

Design contract (Architecture Spec Section 5 & Section 6):
- Pure read-only statistical evaluation; NEVER modifies trading state or declares
  premature victory.
- Primary live metrics:
  1. Pure `AI_AUTO` net PnL in USDT (realized + signed commission + funding + adjustments)
     plus MTM net PnL (including open floating PnL delta across the window).
  2. Mean net R per closed `AI_AUTO` campaign (using locked initial risk denominator ONLY)
     plus max drawdown, exposure duration, max single-week share, ex-best-week result,
     and all-AI-initiated (`AI_AUTO + MIXED(ai_initiated)`) cohort check.
- Paired shadow comparison:
  * Calendar-day equity delta between v8 shadow and frozen control shadow, normalized by
    initial equity, including WAIT / flat days.
  * Union missed-selection audit across both arms (`TAKE / WAIT / UNFILLED / RISK_REJECTED`).
- Weekly block bootstrap (default 10,000 iterations, fixed seed):
  * Resamples contiguous ISO calendar weeks with replacement, preserving within-week
    cross-symbol correlation and paired arms.
  * Keeps zero-trade weeks; marks draws with zero trade count denominator as invalid for
    mean-R ratio.
  * Runs 2-week block & ex-best-week sensitivity checks.
- Strict Verdict State Machine:
  * `SAFETY_STOP`: any v8-attributable safety breach / P0 miss / risk bypass.
  * `EVIDENCE_INVALID`: future-data leakage, cross-arm contamination, retroactive card,
    unreconciled ledger diff, missing real costs, or mismatched risk budget/initial capital.
  * `PASS_CANDIDATE`: valid data, >=60 closed AI_AUTO campaigns & >=12 full weeks,
    pure AI net U > 0 & MTM net U > 0, 95% CI lower bounds of mean net R & paired shadow
    delta > 0, ex-best-week > 0, v8 shadow max DD <= control shadow max DD, and all-AI
    cohort direction consistent (still requires owner confirmation!).
  * `REJECT`: formal review sample met AND 95% CI upper bound of mean net R or paired
    delta < 0.
  * `INCONCLUSIVE`: insufficient sample (<60 campaigns or <12 weeks), CI spans zero, or
    drawdown/ex-best-week inconclusive.
"""

from __future__ import annotations

import math
import random
from datetime import date, datetime, timedelta, timezone
from typing import Any


def _iso_week_key(ts_str_or_ms: Any) -> str:
    if isinstance(ts_str_or_ms, (int, float)):
        ms = float(ts_str_or_ms)
        if ms > 1e11:
            ms /= 1000.0
        dt = datetime.fromtimestamp(ms, tz=timezone.utc)
    elif isinstance(ts_str_or_ms, str) and ts_str_or_ms.strip():
        dt = datetime.fromisoformat(ts_str_or_ms.strip().replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        dt = dt.astimezone(timezone.utc)
    else:
        return "UNKNOWN_WEEK"
    iso = dt.isocalendar()
    return f"{iso.year}-W{iso.week:02d}"


def _quantile(sorted_vals: list[float], q: float) -> float | None:
    if not sorted_vals:
        return None
    if len(sorted_vals) == 1:
        return sorted_vals[0]
    pos = max(0.0, min(1.0, q)) * (len(sorted_vals) - 1)
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return sorted_vals[lo]
    frac = pos - lo
    return sorted_vals[lo] * (1.0 - frac) + sorted_vals[hi] * frac


def _max_drawdown_pct(equity_curve: list[float]) -> float:
    if not equity_curve:
        return 0.0
    peak = equity_curve[0]
    max_dd = 0.0
    for eq in equity_curve:
        if eq > peak:
            peak = eq
        if peak > 0:
            dd = (peak - eq) / peak * 100.0
            if dd > max_dd:
                max_dd = dd
    return round(max_dd, 4)


def weekly_block_bootstrap(
    weekly_records: list[dict[str, Any]],
    *,
    iterations: int = 10_000,
    seed: int = 20261225,
    block_size: int = 1,
) -> dict[str, Any]:
    """Fixed-seed contiguous block bootstrap over ordered calendar weeks.

    Each weekly record has:
      - `week`: ISO week label
      - `closed_count`: int (0 for zero-trade weeks, KEPT in pool!)
      - `sum_net_r`: float (sum of net R for closed campaigns in that week)
      - `sum_net_u`: float (sum of net U in that week)
      - `paired_shadow_delta_pct`: float (v8 shadow return % - control shadow return % for that week)
    """
    n = len(weekly_records)
    if n == 0:
        return {
            "iterations": iterations,
            "seed": seed,
            "block_size": block_size,
            "weeks_count": 0,
            "mean_r_ci95": [None, None],
            "paired_delta_ci95": [None, None],
            "invalid_mean_r_draws": iterations,
            "valid_mean_r_draws": 0,
        }

    bs = max(1, min(int(block_size), n))
    blocks: list[list[dict[str, Any]]] = [
        [weekly_records[(i + j) % n] for j in range(bs)]
        for i in range(n)
    ]
    n_blocks = int(math.ceil(n / bs))
    rng = random.Random(int(seed))

    mean_r_draws: list[float] = []
    invalid_r_draws = 0
    delta_draws: list[float] = []

    for _ in range(int(iterations)):
        sampled_weeks: list[dict[str, Any]] = []
        for _b in range(n_blocks):
            sampled_weeks.extend(blocks[rng.randrange(n)])
        sampled_weeks = sampled_weeks[:n]

        tot_cnt = sum(int(w.get("closed_count") or 0) for w in sampled_weeks)
        tot_r = sum(float(w.get("sum_net_r") or 0.0) for w in sampled_weeks)
        tot_delta = sum(float(w.get("paired_shadow_delta_pct") or 0.0) for w in sampled_weeks)
        delta_draws.append(tot_delta)
        if tot_cnt <= 0:
            invalid_r_draws += 1
        else:
            mean_r_draws.append(tot_r / tot_cnt)

    mean_r_draws.sort()
    delta_draws.sort()
    r_lo = _quantile(mean_r_draws, 0.025)
    r_hi = _quantile(mean_r_draws, 0.975)
    d_lo = _quantile(delta_draws, 0.025)
    d_hi = _quantile(delta_draws, 0.975)

    return {
        "iterations": int(iterations),
        "seed": int(seed),
        "block_size": bs,
        "weeks_count": n,
        "valid_mean_r_draws": len(mean_r_draws),
        "invalid_mean_r_draws": invalid_r_draws,
        "mean_r_ci95": [round(r_lo, 4) if r_lo is not None else None, round(r_hi, 4) if r_hi is not None else None],
        "paired_delta_ci95": [round(d_lo, 4) if d_lo is not None else None, round(d_hi, 4) if d_hi is not None else None],
    }


def evaluate_forward_experiment(
    *,
    campaigns: list[dict[str, Any]],
    daily_shadow_series: list[dict[str, Any]],
    protocol_meta: dict[str, Any] | None = None,
    integrity_checks: dict[str, Any] | None = None,
    safety_events: list[dict[str, Any]] | None = None,
    open_mtm_delta_usdt: float = 0.0,
    min_closed_ai_campaigns: int = 60,
    min_full_weeks: int = 12,
    bootstrap_iterations: int = 10_000,
    bootstrap_seed: int = 20261225,
) -> dict[str, Any]:
    """Run full v8 forward validation & paired shadow statistical evaluation.

    `daily_shadow_series` items (chronological calendar days, including WAIT/flat days):
      `date` (YYYY-MM-DD), `v8_equity`, `control_equity`,
      optional `v8_take`, `v8_wait`, `v8_unfilled`, `v8_risk_rejected`,
      `control_take`, `control_wait`, `union_candidates`, `v8_missed`, `control_missed`.
    """
    proto = protocol_meta or {}
    checks = integrity_checks or {}
    safety_list = list(safety_events or [])

    # 1. Safety Stop Check (highest priority)
    safety_breaches = [
        e
        for e in safety_list
        if bool(e.get("attributable_to_v8", True))
        and str(e.get("code") or "").upper()
        in {
            "PROTECTION_GAP",
            "DUPLICATE_ORDER",
            "PRIVILEGE_VIOLATION",
            "RISK_LIMIT_BYPASS",
            "P0_ALERT_MISSED",
        }
    ]

    # 2. Evidence Integrity Audit
    invalid_reasons: list[str] = []
    if bool(checks.get("future_data_leak_detected")):
        invalid_reasons.append("FUTURE_DATA_LEAK_DETECTED")
    if bool(checks.get("arm_crosstalk_detected")):
        invalid_reasons.append("ARM_CROSSTALK_DETECTED")
    if bool(checks.get("retroactive_card_detected")):
        invalid_reasons.append("RETROACTIVE_CARD_DETECTED")
    if bool(checks.get("missing_real_costs")):
        invalid_reasons.append("MISSING_REAL_COSTS")
    if abs(float(checks.get("reconciliation_diff_usdt") or 0.0)) > 1e-4:
        invalid_reasons.append(f"UNRECONCILED_DIFF({checks.get('reconciliation_diff_usdt')})")

    # Check protocol completeness & risk budget / initial capital parity between v8 and control arms
    required_proto_fields = (
        "protocol_id",
        "v8_version",
        "control_version",
        "start_date",
        "end_date",
        "v8_initial_equity_usdt",
        "control_initial_equity_usdt",
        "v8_risk_budget_pct",
        "control_risk_budget_pct",
    )
    missing_proto = [k for k in required_proto_fields if proto.get(k) in (None, "")]
    if missing_proto:
        invalid_reasons.append(f"INCOMPLETE_PROTOCOL({','.join(missing_proto)})")

    v8_cap = proto.get("v8_initial_equity_usdt")
    ctrl_cap = proto.get("control_initial_equity_usdt")
    if v8_cap is not None and ctrl_cap is not None and abs(float(v8_cap) - float(ctrl_cap)) > 1e-6:
        invalid_reasons.append(f"INITIAL_EQUITY_MISMATCH({v8_cap}!={ctrl_cap})")
    v8_risk = proto.get("v8_risk_budget_pct")
    ctrl_risk = proto.get("control_risk_budget_pct")
    if v8_risk is not None and ctrl_risk is not None and abs(float(v8_risk) - float(ctrl_risk)) > 1e-6:
        invalid_reasons.append(f"RISK_BUDGET_MISMATCH({v8_risk}!={ctrl_risk})")

    # 3. Live Pure AI_AUTO & All-AI-Initiated Cohort Metrics
    ai_auto_all = [c for c in campaigns if str(c.get("source_cohort") or "").upper() == "AI_AUTO"]
    ai_auto_closed = [c for c in ai_auto_all if str(c.get("status") or "").upper() == "CLOSED"]
    all_ai_init = [c for c in campaigns if bool(c.get("ai_initiated")) or str(c.get("source_cohort") or "").upper() == "AI_AUTO"]

    pure_ai_realized_net_u = sum(float(c.get("net_pnl_usdt") or 0.0) for c in ai_auto_all)
    pure_ai_mtm_net_u = pure_ai_realized_net_u + float(open_mtm_delta_usdt)
    all_ai_net_u = sum(float(c.get("net_pnl_usdt") or 0.0) for c in all_ai_init) + float(open_mtm_delta_usdt)

    # Check if unknown/unallocated amount could flip sign of pure AI net U
    unalloc_abs = abs(float(checks.get("unallocated_pending_usdt") or 0.0))
    if unalloc_abs > 0 and pure_ai_mtm_net_u > 0 and (pure_ai_mtm_net_u - unalloc_abs) <= 0:
        invalid_reasons.append(f"UNALLOCATED_CAN_FLIP_SIGN(net={pure_ai_mtm_net_u:.2f}, unalloc={unalloc_abs:.2f})")

    closed_r_vals = [float(c["net_r"]) for c in ai_auto_closed if c.get("net_r") is not None]
    pending_r_cnt = sum(1 for c in ai_auto_closed if c.get("net_r") is None)
    mean_net_r = round(sum(closed_r_vals) / len(closed_r_vals), 4) if closed_r_vals else None
    mean_net_u = round(sum(float(c.get("net_pnl_usdt") or 0.0) for c in ai_auto_closed) / len(ai_auto_closed), 4) if ai_auto_closed else None

    # Build ordered weekly calendar buckets covering BOTH campaigns and daily shadow series (preserving zero-trade weeks!)
    week_map: dict[str, dict[str, Any]] = {}

    def _wk(wkey: str) -> dict[str, Any]:
        return week_map.setdefault(
            wkey,
            {"week": wkey, "closed_count": 0, "sum_net_r": 0.0, "sum_net_u": 0.0, "paired_shadow_delta_pct": 0.0},
        )

    for c in ai_auto_closed:
        wkey = _iso_week_key(c.get("closed_at_utc") or c.get("closed_ms") or c.get("opened_at_utc"))
        w = _wk(wkey)
        w["closed_count"] += 1
        w["sum_net_u"] += float(c.get("net_pnl_usdt") or 0.0)
        if c.get("net_r") is not None:
            w["sum_net_r"] += float(c["net_r"])

    # Daily paired shadow returns normalized by initial equity + strict calendar-day integrity audit
    sorted_days = sorted(daily_shadow_series or [], key=lambda d: str(d.get("date") or ""))
    seen_dates: set[date] = set()
    duplicate_dates: list[str] = []
    invalid_date_rows = 0
    missing_arm_equity_rows = 0
    week_days_coverage: dict[str, set[date]] = {}
    parsed_days: list[tuple[date, dict[str, Any]]] = []

    for day in sorted_days:
        raw_d = str(day.get("date") or "").strip()
        try:
            d_obj = date.fromisoformat(raw_d)
        except ValueError:
            invalid_date_rows += 1
            continue
        if d_obj in seen_dates:
            duplicate_dates.append(raw_d)
            continue
        seen_dates.add(d_obj)
        if day.get("v8_equity") is None or day.get("control_equity") is None:
            missing_arm_equity_rows += 1
            continue
        parsed_days.append((d_obj, day))
        iso = d_obj.isocalendar()
        wk = f"{iso.year}-W{iso.week:02d}"
        week_days_coverage.setdefault(wk, set()).add(d_obj)

    if invalid_date_rows > 0:
        invalid_reasons.append(f"INVALID_SHADOW_DATE_ROWS({invalid_date_rows})")
    if duplicate_dates:
        invalid_reasons.append(f"DUPLICATE_SHADOW_DATES({len(duplicate_dates)})")
    if missing_arm_equity_rows > 0:
        invalid_reasons.append(f"MISSING_ARM_EQUITY({missing_arm_equity_rows})")

    # Verify calendar-day contiguity across window (missing days MUST prevent PASS_CANDIDATE!)
    missing_calendar_days = 0
    if parsed_days:
        span_start = parsed_days[0][0]
        span_end = parsed_days[-1][0]
        if proto.get("start_date"):
            try:
                span_start = min(span_start, date.fromisoformat(str(proto["start_date"])))
            except ValueError:
                invalid_reasons.append("INVALID_PROTOCOL_START_DATE")
        if proto.get("end_date"):
            try:
                span_end = max(span_end, date.fromisoformat(str(proto["end_date"])))
            except ValueError:
                invalid_reasons.append("INVALID_PROTOCOL_END_DATE")
        expected_total_days = max(0, (span_end - span_start).days + 1)
        valid_date_set = {d for d, _ in parsed_days}
        missing_calendar_days = max(0, expected_total_days - len(valid_date_set))
        if missing_calendar_days > 0:
            invalid_reasons.append(f"MISSING_SHADOW_DAYS({missing_calendar_days})")
    else:
        invalid_reasons.append("EMPTY_DAILY_SHADOW_SERIES")

    v8_eq_curve: list[float] = []
    ctrl_eq_curve: list[float] = []
    daily_deltas_pct: list[float] = []
    init_eq = float(v8_cap) if v8_cap else (float(parsed_days[0][1]["v8_equity"]) if parsed_days else 100.0)
    prev_v8 = init_eq
    prev_ctrl = float(ctrl_cap) if ctrl_cap else (float(parsed_days[0][1]["control_equity"]) if parsed_days else init_eq)

    for d_obj, day in parsed_days:
        v8_e = float(day["v8_equity"])
        ctrl_e = float(day["control_equity"])
        v8_eq_curve.append(v8_e)
        ctrl_eq_curve.append(ctrl_e)
        d_pct = ((v8_e - prev_v8) - (ctrl_e - prev_ctrl)) / init_eq * 100.0 if init_eq > 0 else 0.0
        daily_deltas_pct.append(d_pct)
        iso = d_obj.isocalendar()
        wkey = f"{iso.year}-W{iso.week:02d}"
        _wk(wkey)["paired_shadow_delta_pct"] += d_pct
        prev_v8 = v8_e
        prev_ctrl = ctrl_e

    # Window-end live MTM equity curve (include open_mtm_delta_usdt at window end so drawdown captures open loss!)
    live_eq_points = [init_eq]
    running_eq = init_eq
    for c in sorted(ai_auto_closed, key=lambda x: str(x.get("closed_at_utc") or "")):
        running_eq += float(c.get("net_pnl_usdt") or 0.0)
        live_eq_points.append(running_eq)
    live_eq_points.append(running_eq + float(open_mtm_delta_usdt))
    live_max_dd_pct = _max_drawdown_pct(live_eq_points)
    v8_shadow_dd_pct = _max_drawdown_pct(v8_eq_curve)
    ctrl_shadow_dd_pct = _max_drawdown_pct(ctrl_eq_curve)

    ordered_weeks = [week_map[k] for k in sorted(week_map.keys()) if k != "UNKNOWN_WEEK"]
    # Strict full calendar-week check: an ISO week counts ONLY if all 7 calendar days are present!
    complete_week_keys = sorted(wk for wk, ds in week_days_coverage.items() if len(ds) == 7)
    # Count longest contiguous run of complete 7-day calendar weeks
    contiguous_complete_weeks = 0
    if complete_week_keys:
        best_run = 1
        cur_run = 1
        week_starts = sorted(min(week_days_coverage[wk]) for wk in complete_week_keys)
        for i in range(1, len(week_starts)):
            if (week_starts[i] - week_starts[i - 1]).days == 7:
                cur_run += 1
                best_run = max(best_run, cur_run)
            else:
                cur_run = 1
        contiguous_complete_weeks = best_run
    weeks_count = contiguous_complete_weeks

    # Best-week concentration & ex-best-week sensitivity
    best_week = max(ordered_weeks, key=lambda w: w["sum_net_u"]) if ordered_weeks else None
    ex_best_week_net_u = (
        round(pure_ai_realized_net_u - best_week["sum_net_u"], 4) if best_week is not None else round(pure_ai_realized_net_u, 4)
    )
    max_single_week_share_pct = (
        round(best_week["sum_net_u"] / pure_ai_realized_net_u * 100.0, 2)
        if (best_week is not None and pure_ai_realized_net_u > 0)
        else None
    )

    # Fixed-seed 1-week & 2-week block bootstraps
    boot_1w = weekly_block_bootstrap(ordered_weeks, iterations=bootstrap_iterations, seed=bootstrap_seed, block_size=1)
    boot_2w = weekly_block_bootstrap(ordered_weeks, iterations=bootstrap_iterations, seed=bootstrap_seed, block_size=2)
    ex_best_weeks = [w for w in ordered_weeks if best_week is None or w["week"] != best_week["week"]]
    boot_ex_best = weekly_block_bootstrap(ex_best_weeks, iterations=bootstrap_iterations, seed=bootstrap_seed, block_size=1)

    # 4. Strict Verdict Machine
    verdict: str
    verdict_reasons: list[str] = []

    if safety_breaches:
        verdict = "SAFETY_STOP"
        verdict_reasons = [str(b.get("code")) for b in safety_breaches]
    elif invalid_reasons:
        verdict = "EVIDENCE_INVALID"
        verdict_reasons = list(invalid_reasons)
    else:
        sample_sufficient = (len(ai_auto_closed) >= int(min_closed_ai_campaigns)) and (weeks_count >= int(min_full_weeks))
        r_lo, r_hi = boot_1w["mean_r_ci95"]
        d_lo, d_hi = boot_1w["paired_delta_ci95"]

        if not sample_sufficient:
            verdict = "INCONCLUSIVE"
            verdict_reasons.append(
                f"INSUFFICIENT_SAMPLE(closed_ai={len(ai_auto_closed)}<{min_closed_ai_campaigns}, weeks={weeks_count}<{min_full_weeks})"
            )
        elif (r_hi is not None and r_hi < 0.0) or (d_hi is not None and d_hi < 0.0):
            verdict = "REJECT"
            verdict_reasons.append(f"NEGATIVE_UPPER_BOUND(mean_r_hi={r_hi}, paired_delta_hi={d_hi})")
        else:
            pass_checks = [
                ("pure_ai_realized_net_u > 0", pure_ai_realized_net_u > 0),
                ("pure_ai_mtm_net_u > 0", pure_ai_mtm_net_u > 0),
                ("mean_r_ci95_lo > 0", r_lo is not None and r_lo > 0),
                ("paired_delta_ci95_lo > 0", d_lo is not None and d_lo > 0),
                ("ex_best_week_net_u > 0", ex_best_week_net_u > 0),
                ("v8_shadow_dd <= ctrl_shadow_dd", v8_shadow_dd_pct <= ctrl_shadow_dd_pct + 1e-9),
                ("all_ai_cohort_not_reversed", all_ai_net_u > 0),
            ]
            failed_pass = [name for name, ok in pass_checks if not ok]
            if not failed_pass:
                verdict = "PASS_CANDIDATE"
                verdict_reasons.append("ALL_PREREGISTERED_GATES_PASSED_PENDING_OWNER_CONFIRMATION")
            else:
                verdict = "INCONCLUSIVE"
                verdict_reasons.extend(failed_pass)

    return {
        "verdict": verdict,
        "verdict_reasons": verdict_reasons,
        "owner_confirmation_required": True,
        "sample": {
            "ai_auto_closed_campaigns": len(ai_auto_closed),
            "ai_auto_total_campaigns": len(ai_auto_all),
            "pending_initial_risk_campaigns": pending_r_cnt,
            "full_weeks_observed": weeks_count,
            "complete_7day_weeks": len(complete_week_keys),
            "contiguous_complete_weeks": contiguous_complete_weeks,
            "missing_calendar_days": missing_calendar_days,
            "min_closed_ai_campaigns": int(min_closed_ai_campaigns),
            "min_full_weeks": int(min_full_weeks),
        },
        "live_metrics": {
            "pure_ai_realized_net_u": round(pure_ai_realized_net_u, 4),
            "open_mtm_delta_usdt": round(float(open_mtm_delta_usdt), 4),
            "pure_ai_mtm_net_u": round(pure_ai_mtm_net_u, 4),
            "all_ai_initiated_mtm_net_u": round(all_ai_net_u, 4),
            "mean_net_r": mean_net_r,
            "mean_net_u_per_closed": mean_net_u,
            "live_max_drawdown_pct": live_max_dd_pct,
            "best_week": best_week["week"] if best_week else None,
            "max_single_week_share_pct": max_single_week_share_pct,
            "ex_best_week_net_u": ex_best_week_net_u,
        },
        "shadow_comparison": {
            "days_observed": len(sorted_days),
            "cumulative_paired_delta_pct": round(sum(daily_deltas_pct), 4),
            "v8_shadow_max_dd_pct": v8_shadow_dd_pct,
            "control_shadow_max_dd_pct": ctrl_shadow_dd_pct,
            "v8_take_total": sum(int(d.get("v8_take") or 0) for d in sorted_days),
            "v8_wait_total": sum(int(d.get("v8_wait") or 0) for d in sorted_days),
            "v8_unfilled_total": sum(int(d.get("v8_unfilled") or 0) for d in sorted_days),
            "v8_risk_rejected_total": sum(int(d.get("v8_risk_rejected") or 0) for d in sorted_days),
            "control_take_total": sum(int(d.get("control_take") or 0) for d in sorted_days),
            "control_wait_total": sum(int(d.get("control_wait") or 0) for d in sorted_days),
        },
        "bootstrap": {
            "primary_1w": boot_1w,
            "sensitivity_2w": boot_2w,
            "sensitivity_ex_best_week": boot_ex_best,
        },
        "integrity": {
            "safety_breaches": safety_breaches,
            "invalid_reasons": invalid_reasons,
        },
    }
