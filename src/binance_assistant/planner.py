from __future__ import annotations

import ctypes
import hashlib
import json
import os
import re
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_CEILING, ROUND_DOWN, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Literal

from .analytics import (
    align_targets_to_macro_wall,
    compute_atr,
    get_macro_structure_cached,
)
from .annotations import AnnotationStore, parse_forecast_path, parse_key_levels
from .brain import BrainStore
from .client import (
    ALLOWED_TRANSFER_TYPES,
    CONDITIONAL_FUTURES_TYPES,
    ApprovalToken,
    AuthorizationGateError,
    BinanceApiError,
    BinanceClient,
    TradingDisabledError,
)
from .config import Settings
from .market_calendar import get_us_equity_session
from .models import ActionPlan
from .sizing import (
    SymbolRulesCache,
    calc_zero_risk_pyramid_qty,
    compute_position_risk_usdt,
    get_symbol_bucket,
)

_PLANS_IO_LOCK = threading.RLock()

SUPPORTED_ACTIONS = frozenset(
    {
        "spot_order",
        "futures_order",
        "futures_bracket",
        "cancel_spot_order",
        "cancel_all_spot_orders",
        "cancel_futures_order",
        "cancel_all_futures_orders",
        "set_futures_leverage",
        "set_futures_margin_type",
        "close_futures_position",
        "move_futures_stop_loss",
        "internal_transfer",
    }
)

STABLECOINS = frozenset({"USDT", "USDC", "FDUSD", "BUSD", "TUSD", "USDP", "DAI"})
GOLD_SYMBOLS = frozenset({"XAUUSDT", "XAUUSDC", "PAXGUSDT", "XAUTUSDT"})


def is_gold_symbol(symbol: str) -> bool:
    """Return True if symbol belongs to the dedicated independent Gold slot."""
    return symbol.strip().upper() in GOLD_SYMBOLS


def _is_immediate_trigger_error(exc: Exception) -> bool:
    """Return True if an exchange exception is Binance -2021 Order would immediately trigger."""
    if isinstance(exc, BinanceApiError) and exc.code == -2021:
        return True
    msg = str(exc)
    return "-2021" in msg or "immediately trigger" in msg.lower()


_TAG_LABEL_ALIASES: dict[str, str] = {
    "take_profit": "tp2",
    "partial_take_profit": "tp1",
    "tp1": "tp1",
    "tp2": "tp2",
    "trail_1": "tr1",
    "trail_2": "tr2",
    "trail_full": "trf",
    "hard_sl": "sl",
}


def _phase_b_tag_suffix(label: str, idx: int, used_suffixes: set[str]) -> str:
    """Return a short, collision-free Binance clientAlgoId suffix for a concurrent Phase-B child order."""
    key = str(label or "").strip().lower()
    base = _TAG_LABEL_ALIASES.get(key)
    if not base:
        cleaned = re.sub(r"[^A-Za-z0-9]", "", key)
        base = cleaned[:6] if cleaned else f"b{idx}"
    cand = base[:6]
    if cand in used_suffixes:
        cand = f"{base[:4]}{idx}"
        while cand in used_suffixes:
            idx += 1
            cand = f"{base[:3]}{idx}"
    used_suffixes.add(cand)
    return cand


def build_client_order_id(
    source: str,
    track: str,
    plan_id: str,
    suffix: str = "",
) -> str:
    """Build Binance-safe tagged ID {SRC}_{TRK}_{plan8}[_{suffix}] (<=32 chars)."""
    src_raw = str(source or "UD").strip().upper()
    if src_raw in {"AI", "AI_AUTONOMOUS", "AUTO"}:
        src = "AI"
    elif src_raw in {"UI", "COCKPIT"}:
        src = "UI"
    else:
        src = "UD"
    trk_raw = str(track or ("A" if src == "AI" else "M")).strip().upper()
    trk = trk_raw[0] if trk_raw and trk_raw[0] in {"A", "B", "C", "G", "M"} else ("A" if src == "AI" else "M")
    clean_pid = re.sub(r"[^A-Za-z0-9]", "", str(plan_id or ""))
    pid_part = clean_pid[-8:] if len(clean_pid) >= 8 else (clean_pid or uuid.uuid4().hex[:8])
    suf_clean = re.sub(r"[^A-Za-z0-9]", "", str(suffix or ""))[:8]
    raw_id = f"{src}_{trk}_{pid_part}" + (f"_{suf_clean}" if suf_clean else "")
    return raw_id[:32]


def _validate_trailing_guardrails(
    *,
    symbol: str,
    is_long: bool,
    tp1: float | None,
    trail_activate: float | None,
    trail_cb: float | None = None,
    trail_cb2: float | None = None,
    data_dir: Path | str | None = None,
    atr_1h_pct: float | None = None,
) -> None:
    """Enforce trailing invariants: never activate before TP1, and respect minimum callback width."""
    if tp1 is not None and trail_activate is not None:
        tp1_f = float(tp1)
        act_f = float(trail_activate)
        if is_long and act_f < tp1_f - 1e-12:
            raise PlanValidationError(
                f"{symbol} 做多追踪激活价 {act_f} 不得早于 TP1({tp1_f})，严禁在主浪展开前激活追踪。"
            )
        if (not is_long) and act_f > tp1_f + 1e-12:
            raise PlanValidationError(
                f"{symbol} 做空追踪激活价 {act_f} 不得早于 TP1({tp1_f})，严禁在主浪展开前激活追踪。"
            )

    if trail_cb is not None:
        cb1 = float(trail_cb)
        if cb1 < 0.1 or cb1 > 10.0:
            raise PlanValidationError(f"callbackRate {cb1} 超出币安允许范围 [0.1, 10.0]。")
        bucket_name, bucket_meta = get_symbol_bucket(symbol, data_dir=data_dir)
        min_cb = float(bucket_meta.get("min_trail_cb_pct") or 0.0)
        if atr_1h_pct is not None and float(atr_1h_pct) > 0:
            min_cb = max(min_cb, float(atr_1h_pct))
        if min_cb > 0 and cb1 < min_cb - 1e-9:
            raise PlanValidationError(
                f"{symbol}({bucket_name}) 追踪回调比例 {cb1}% 低于安全下限 {min_cb:.2f}%（防止正常噪点提前扫出）。"
            )
        if trail_cb2 is not None:
            cb2 = float(trail_cb2)
            if cb2 < 0.1 or cb2 > 10.0:
                raise PlanValidationError(f"callbackRate2 {cb2} 超出币安允许范围 [0.1, 10.0]。")
            if cb2 < cb1 - 1e-9:
                raise PlanValidationError(f"{symbol} 二段追踪回调 {cb2}% 不得窄于一段追踪 {cb1}%。")


class PlanValidationError(ValueError):
    """Raised when a proposed action violates risk guardrails or parameters."""


class PlanNotFoundError(KeyError):
    """Raised when a plan_id does not exist."""


class RiskGuardrailError(PlanValidationError):
    """Raised when an autonomous trade violates risk or daily circuit-breaker guardrails."""


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _to_iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _parse_iso(ts: str) -> datetime:
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


def _compute_payload_hash(
    action: str, market: str, symbol: str, params: dict[str, Any]
) -> str:
    canonical = json.dumps(
        {
            "action": action,
            "market": market,
            "symbol": symbol,
            "params": params,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _is_truthy(val: Any) -> bool:
    if isinstance(val, bool):
        return val
    if isinstance(val, str):
        return val.strip().lower() in {"true", "1", "yes"}
    return bool(val)


def _round_to_tick(price: float, tick_size: float | None) -> float:
    if tick_size is not None and tick_size > 0:
        d_price = Decimal(str(price))
        d_tick = Decimal(str(tick_size))
        steps = (d_price / d_tick).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
        return float((steps * d_tick).normalize())
    return round(price, 4)


def _floor_to_step(qty: float, step_size: float | None) -> float:
    if qty <= 0:
        return 0.0
    if step_size is not None and step_size > 0:
        d_qty = Decimal(str(qty))
        d_step = Decimal(str(step_size))
        steps = (d_qty / d_step).quantize(Decimal("1"), rounding=ROUND_DOWN)
        return float((steps * d_step).normalize())
    return float(Decimal(str(qty)).quantize(Decimal("0.0001"), rounding=ROUND_DOWN))


def _ceil_to_step(qty: float, step_size: float | None) -> float:
    if qty <= 0:
        return 0.0
    if step_size is not None and step_size > 0:
        d_qty = Decimal(str(qty))
        d_step = Decimal(str(step_size))
        steps = (d_qty / d_step).quantize(Decimal("1"), rounding=ROUND_CEILING)
        return float((steps * d_step).normalize())
    return float(Decimal(str(qty)).quantize(Decimal("0.0001"), rounding=ROUND_CEILING))


def _resolve_partial_tp_qty(
    total_qty: float,
    trigger_price: float,
    ratio: float,
    step_size: float | None,
    min_qty: float,
    min_notional: float,
    max_auto_ratio: float = 0.45,
) -> tuple[float, str | None]:
    """Resolve TP1 qty, auto-bumping up to max_auto_ratio to satisfy minQty/minNotional."""
    eff_ratio = min(0.9, max(0.1, float(ratio)))
    px = float(trigger_price)
    raw_qty = _floor_to_step(float(total_qty) * eff_ratio, step_size)
    if (
        raw_qty > 0
        and raw_qty < total_qty
        and raw_qty >= min_qty
        and raw_qty * px >= min_notional
    ):
        return raw_qty, None

    needed = (
        max(float(min_qty), _ceil_to_step((float(min_notional) * 1.01) / px, step_size))
        if px > 0
        else 0.0
    )
    cap_ratio = max(eff_ratio, float(max_auto_ratio))
    rem_qty = (
        _floor_to_step(float(Decimal(str(total_qty)) - Decimal(str(needed))), step_size)
        if needed < total_qty
        else 0.0
    )
    if (
        needed > 0
        and needed < total_qty
        and needed <= float(total_qty) * cap_ratio + 1e-12
        and needed >= min_qty
        and needed * px >= min_notional
        and rem_qty >= min_qty
        and rem_qty * px >= min_notional
    ):
        orig_notional = raw_qty * px
        new_pct = (needed / float(total_qty)) * 100.0
        note = (
            f"TP1 原数量 {raw_qty}({orig_notional:.2f}U) 低于交易所门槛"
            f"(minQty={min_qty}, minNotional={min_notional:.2f}U)，"
            f"已自动上调至 {needed}({new_pct:.1f}%, {needed * px:.2f}U)。"
        )
        return needed, note

    if raw_qty <= 0 or raw_qty >= total_qty:
        return 0.0, f"TP1 数量 {raw_qty} 无法小于总持仓 {total_qty}，已跳过 TP1。"
    if raw_qty < min_qty:
        return (
            0.0,
            f"TP1 数量 {raw_qty} 低于最小下单量 {min_qty}（自动上调超 {int(cap_ratio * 100)}% 上限或余仓不足），已跳过 TP1。",
        )
    return (
        0.0,
        f"TP1 名义价值 {raw_qty * px:.2f}U 低于最低 {min_notional:.2f}U（自动上调超 {int(cap_ratio * 100)}% 上限或余仓不足），已跳过 TP1。",
    )


_GUARD_REGISTRY_LOCK = threading.Lock()


def is_pid_alive(pid: int) -> bool:
    """Return True if an OS process with the given PID is currently running."""
    if pid <= 0:
        return False
    if os.name == "nt":
        process_query_limited = 0x1000
        still_active = 259
        kernel32 = ctypes.windll.kernel32
        handle = kernel32.OpenProcess(process_query_limited, False, int(pid))
        if not handle:
            return False
        try:
            exit_code = ctypes.c_ulong()
            if not kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
                return False
            return exit_code.value == still_active
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def _guard_registry_path(data_dir: Path) -> Path:
    return data_dir / "active_guards.json"


def _write_guard_registry_atomic(reg_path: Path, data: Any) -> None:
    """Atomically persist JSON state via a PID/thread-scoped temp file and os.replace."""
    reg_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = reg_path.with_name(f"{reg_path.name}.tmp.{os.getpid()}.{threading.get_ident()}")
    payload = json.dumps(data, ensure_ascii=False, indent=2)
    tmp_path.write_text(payload, encoding="utf-8")
    for attempt in range(3):
        try:
            os.replace(tmp_path, reg_path)
            return
        except OSError:
            if attempt == 2:
                try:
                    tmp_path.unlink(missing_ok=True)
                except Exception:
                    pass
                raise
            time.sleep(0.05)


def load_active_guards(data_dir: Path, prune_dead: bool = True) -> dict[str, dict[str, Any]]:
    """Load currently registered guard-order processes, optionally pruning dead PIDs."""
    reg_path = _guard_registry_path(data_dir)
    with _GUARD_REGISTRY_LOCK:
        if not reg_path.exists():
            return {}
        try:
            raw_text = reg_path.read_text(encoding="utf-8").strip()
            raw_obj = json.loads(raw_text) if raw_text else {}
        except Exception:
            return {}
        if not isinstance(raw_obj, dict):
            return {}
        alive: dict[str, dict[str, Any]] = {}
        pruned = False
        for k, rec in raw_obj.items():
            if not isinstance(rec, dict):
                pruned = True
                continue
            pid = int(rec.get("pid", 0) or 0)
            if prune_dead and not is_pid_alive(pid):
                pruned = True
                continue
            alive[str(k)] = rec
        if pruned:
            try:
                _write_guard_registry_atomic(reg_path, alive)
            except Exception:
                pass
        return alive


def register_active_guard(data_dir: Path, order_id: int | str, record: dict[str, Any]) -> None:
    """Register or update a running guard-order process record."""
    reg_path = _guard_registry_path(data_dir)
    with _GUARD_REGISTRY_LOCK:
        data_dir.mkdir(parents=True, exist_ok=True)
        existing: dict[str, dict[str, Any]] = {}
        if reg_path.exists():
            try:
                raw_text = reg_path.read_text(encoding="utf-8").strip()
                parsed = json.loads(raw_text) if raw_text else {}
                if isinstance(parsed, dict):
                    existing = parsed
            except Exception:
                existing = {}
        existing[str(order_id)] = dict(record)
        _write_guard_registry_atomic(reg_path, existing)


def unregister_active_guard(
    data_dir: Path,
    order_id: int | str,
    expected_pid: int | None = None,
    expected_token: str | None = None,
) -> None:
    """Remove a guard-order record when exiting, matching expected_pid/expected_token if provided."""
    reg_path = _guard_registry_path(data_dir)
    with _GUARD_REGISTRY_LOCK:
        if not reg_path.exists():
            return
        try:
            raw_text = reg_path.read_text(encoding="utf-8").strip()
            existing = json.loads(raw_text) if raw_text else {}
        except Exception:
            return
        if not isinstance(existing, dict):
            return
        key = str(order_id)
        rec = existing.get(key)
        if not isinstance(rec, dict):
            return
        if expected_pid is not None and int(rec.get("pid", 0) or 0) != expected_pid:
            return
        if expected_token is not None and str(rec.get("guard_token", "") or "") != expected_token:
            return
        del existing[key]
        try:
            _write_guard_registry_atomic(reg_path, existing)
        except Exception:
            pass


def check_pool_budget(tier: dict[str, Any], equity: float, pool: str, added: float,
                      live: dict[str, float], reserved: dict[str, float], pending_total: float) -> None:
    """Check the target pool and the whole account, counting each OCO group once globally."""
    caps = {"regular": tier["portfolio_risk_pct"], "core": tier["core_risk_pct"],
            "gold": tier.get("gold_risk_pct")}
    label = {"regular": "常规", "core": "长期C轨", "gold": "黄金"}[pool]
    for name, pct, projected in (
        (label, caps[pool], live[pool] + reserved[pool] + added),
        ("全账户", tier["total_with_core_pct"], sum(live.values()) + pending_total + added),
    ):
        if pct is None:
            continue
        limit = equity * pct / 100
        if projected > limit + 1e-8:
            raise RiskGuardrailError(
                f"自主开仓护栏拦截：{name}未保本总风险敞口 {projected:.2f} U > {pct:g}% 上限 {limit:.2f} U"
            )


def compute_autonomous_tier_limits(equity_usdt: float) -> dict[str, Any]:
    """Return autonomous per-trade risk, portfolio risk & daily fuse caps per 5-tier curve."""
    eq = max(0.0, float(equity_usdt or 0.0))
    if eq < 20.0:
        return {
            "tier": "spark_lt_20u",
            "risk_pct": 15.0,
            "daily_fuse_pct": 30.0,
            "portfolio_risk_pct": None,
            "core_risk_pct": None,
            "total_with_core_pct": None,
            "max_positions": 2,
            "max_risk_usdt": 2.0,
            "daily_loss_limit_usdt": 4.0,
        }
    if eq < 80.0:
        return {
            "tier": "growth_20_80u",
            "risk_pct": 8.0,
            "daily_fuse_pct": 15.0,
            "portfolio_risk_pct": None,
            "core_risk_pct": None,
            "total_with_core_pct": None,
            "max_positions": 2,
            "max_risk_usdt": round(eq * 0.08, 2),
            "daily_loss_limit_usdt": round(eq * 0.15, 2),
        }
    if eq < 300.0:
        return {
            "tier": "accel_80_300u",
            "risk_pct": 8.5,
            "daily_fuse_pct": 15.0,
            "portfolio_risk_pct": 13.0,
            "core_risk_pct": 5.0,
            "gold_risk_pct": 7.0,
            "total_with_core_pct": 25.0,
            "max_positions": 3,
            "max_risk_usdt": round(eq * 0.085, 2),
            "daily_loss_limit_usdt": round(eq * 0.15, 2),
        }
    if eq < 800.0:
        # Monotonic clamp prevents a 299->301U cliff drop while matching 22.0U exactly at 400U
        smooth_cap = round(min(eq * 0.085, max(22.0, eq * 0.055)), 2)
        return {
            "tier": "compound_300_800u",
            "risk_pct": 5.5,
            "daily_fuse_pct": 10.0,
            "portfolio_risk_pct": 9.0,
            "core_risk_pct": 5.0,
            "total_with_core_pct": 12.0,
            "max_positions": 3,
            "max_risk_usdt": smooth_cap,
            "daily_loss_limit_usdt": round(eq * 0.10, 2),
        }
    smooth_preserve_cap = round(min(eq * 0.055, max(40.0, eq * 0.04)), 2)
    return {
        "tier": "preserve_ge_800u",
        "risk_pct": 4.0,
        "daily_fuse_pct": 8.0,
        "portfolio_risk_pct": 7.0,
        "core_risk_pct": 4.0,
        "total_with_core_pct": 10.0,
        "max_positions": 3,
        "max_risk_usdt": smooth_preserve_cap,
        "daily_loss_limit_usdt": round(eq * 0.08, 2),
    }


class ActionPlanner:
    """Two-phase Plan -> Verbal Approval -> Execute engine with hard risk guardrails."""

    def __init__(self, client: BinanceClient, settings: Settings) -> None:
        self.client = client
        self.settings = settings
        self.data_dir = settings.data_dir
        self.plans_path = self.data_dir / "pending_plans.json"
        self.plans_archive_path = self.data_dir / "pending_plans_archive.json"
        self.audit_log_path = self.data_dir / "audit_log.jsonl"
        self._rules_cache = SymbolRulesCache(self.data_dir)
        self._symbol_rules_cache: dict[str, tuple[float | None, float | None, float, float]] = {}
        self._symbol_rules_cache_path = self.data_dir / "futures_symbol_rules_cache.json"

    def _ensure_data_dir(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)

    def _try_get_desk_store(self) -> Any | None:
        try:
            from .state_store import DeskStateStore

            return DeskStateStore(self.data_dir / "desk_state.db")
        except Exception:
            return None

    def _try_record_order_tag(
        self,
        *,
        symbol: str,
        order_id: int | str | None,
        source: str,
        track: str,
        plan_id: str = "",
        client_order_id: str = "",
    ) -> None:
        if order_id is None:
            return
        try:
            oid = int(order_id)
        except (TypeError, ValueError):
            return
        if oid <= 0:
            return
        store = self._try_get_desk_store()
        if store is None:
            return
        try:
            store.tag_order(
                symbol=symbol.strip().upper(),
                order_id=oid,
                source=source,
                track=track,
                plan_id=plan_id,
                client_order_id=client_order_id,
            )
        except Exception:
            pass

    def _load_plans_map(self) -> dict[str, ActionPlan]:
        with _PLANS_IO_LOCK:
            if not self.plans_path.exists():
                return {}
            raw = self.plans_path.read_text(encoding="utf-8").strip()
            if not raw:
                return {}
            data = json.loads(raw)
            plans: dict[str, ActionPlan] = {}
            for item in data:
                p = ActionPlan.model_validate(item)
                plans[p.plan_id] = p
            return plans

    def _upsert_plan(self, plan: ActionPlan) -> None:
        """Atomically reload, merge a single plan update, and save under lock (prevents parallel lost updates)."""
        with _PLANS_IO_LOCK:
            plans = self._load_plans_map()
            plans[plan.plan_id] = plan
            self._save_plans_map(plans)

    def _save_plans_map(self, plans: dict[str, ActionPlan], max_active_plans: int = 50) -> None:
        with _PLANS_IO_LOCK:
            self._ensure_data_dir()
            now_utc = _utc_now()
            ordered: list[dict[str, Any]] = []
            expired_zombies: list[dict[str, Any]] = []
            for p in plans.values():
                row = p.model_dump()
                if str(row.get("status", "")).upper() == "PENDING":
                    exp_raw = str(row.get("expires_at") or "").strip()
                    is_expired = False
                    if exp_raw:
                        try:
                            exp_dt = datetime.fromisoformat(exp_raw.replace("Z", "+00:00"))
                            if exp_dt.tzinfo is None:
                                exp_dt = exp_dt.replace(tzinfo=timezone.utc)
                            if exp_dt < now_utc:
                                is_expired = True
                        except Exception:
                            is_expired = False
                    if is_expired:
                        row["status"] = "EXPIRED"
                        p.status = "EXPIRED"
                        expired_zombies.append(row)
                        continue
                ordered.append(row)

            overflow: list[dict[str, Any]] = list(expired_zombies)
            if len(ordered) > max_active_plans:
                pending_items = [row for row in ordered if str(row.get("status", "")).upper() == "PENDING"]
                done_items = [row for row in ordered if str(row.get("status", "")).upper() != "PENDING"]
                done_items.sort(key=lambda r: str(r.get("created_at") or ""))
                keep_done_count = max(0, max_active_plans - len(pending_items))
                overflow_done = done_items[:-keep_done_count] if keep_done_count > 0 else done_items
                kept_done = done_items[-keep_done_count:] if keep_done_count > 0 else []
                overflow.extend(overflow_done)
                ordered = kept_done + pending_items

            if overflow:
                archive_path = self.data_dir / "pending_plans_archive.json"
                existing_archive: list[dict[str, Any]] = []
                if archive_path.exists():
                    try:
                        parsed = json.loads(archive_path.read_text(encoding="utf-8"))
                        if isinstance(parsed, list):
                            existing_archive = parsed
                    except Exception:
                        existing_archive = []
                seen_ids = {str(r.get("plan_id")) for r in existing_archive}
                for row in overflow:
                    pid = str(row.get("plan_id"))
                    if pid not in seen_ids:
                        existing_archive.append(row)
                        seen_ids.add(pid)
                if len(existing_archive) > 5000:
                    existing_archive = existing_archive[-5000:]
                try:
                    _write_guard_registry_atomic(archive_path, existing_archive)
                except Exception:
                    pass
            _write_guard_registry_atomic(self.plans_path, ordered)

    def _append_audit(
        self,
        event: str,
        plan: ActionPlan,
        detail: str = "",
    ) -> None:
        self._ensure_data_dir()
        record = {
            "timestamp_utc": _to_iso(_utc_now()),
            "event": event,
            "plan_id": plan.plan_id,
            "action": plan.action,
            "market": plan.market,
            "symbol": plan.symbol,
            "status": plan.status,
            "estimated_notional_usdt": plan.estimated_notional_usdt,
            "user_approval": plan.user_approval,
            "detail": detail,
        }
        with self.audit_log_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(record, ensure_ascii=False) + "\n")

    def _lookup_usdt_price(self, market: str, symbol: str) -> float | None:
        sym = symbol.upper()
        try:
            if market == "FUTURES":
                ticker = self.client.get_futures_ticker_24hr(sym)
                p = float(ticker.get("lastPrice", 0))
                return p if p > 0 else None
            ticker = self.client.get_spot_ticker_24hr(sym)
            p = float(ticker.get("lastPrice", 0))
            return p if p > 0 else None
        except Exception:
            return None

    def _estimate_notional_usdt(
        self,
        action: str,
        market: str,
        symbol: str,
        params: dict[str, Any],
        provided_notional: float | None,
    ) -> float | None:
        if provided_notional is not None:
            return round(float(provided_notional), 4)

        if action == "internal_transfer":
            asset = str(params.get("asset", "")).upper()
            amount = float(params.get("amount", 0))
            if asset in STABLECOINS:
                return round(amount, 4)
            px = self._lookup_usdt_price("SPOT", f"{asset}USDT")
            return round(amount * px, 4) if px is not None else None

        if action == "futures_bracket":
            entry = params.get("entry") or {}
            return self._estimate_notional_usdt(
                "futures_order", "FUTURES", symbol, entry, provided_notional
            )

        if action in {"spot_order", "futures_order", "close_futures_position"}:
            if "quoteOrderQty" in params and params["quoteOrderQty"] is not None:
                return round(float(params["quoteOrderQty"]), 4)
            qty = params.get("quantity")
            if qty is None:
                return None
            qty_f = float(qty)
            price = params.get("price") or params.get("stopPrice") or params.get("activatePrice")
            if price is not None and float(price) > 0:
                return round(qty_f * float(price), 4)
            live_px = self._lookup_usdt_price(market, symbol)
            if live_px is not None:
                return round(qty_f * live_px, 4)
        return None

    def _prepare_close_position_params(
        self, symbol: str, params: dict[str, Any]
    ) -> tuple[dict[str, Any], float | None, list[str]]:
        clean = dict(params)
        notes = ["减仓/平仓操作（降低风险敞口，不受单笔开仓金额上限拦截）。"]
        if clean.get("side") and clean.get("quantity"):
            pos_side = str(clean.get("positionSide", "BOTH")).upper()
            if pos_side == "BOTH":
                clean.setdefault("reduceOnly", True)
            clean.setdefault("type", "MARKET")
            est = self._estimate_notional_usdt("close_futures_position", "FUTURES", symbol, clean, None)
            return clean, est, notes

        positions = self.client.get_futures_positions()
        target_pos_side = str(clean.get("positionSide", "")).upper()
        matched = []
        for row in positions:
            if str(row.get("symbol", "")).upper() != symbol:
                continue
            amt = float(row.get("positionAmt", 0) or 0)
            if abs(amt) <= 1e-12:
                continue
            row_ps = str(row.get("positionSide", "BOTH")).upper()
            if target_pos_side and row_ps != target_pos_side:
                continue
            matched.append(row)

        if not matched:
            raise PlanValidationError(f"未找到 {symbol} 的活跃合约持仓，无法生成平仓预案。")
        if len(matched) > 1:
            raise PlanValidationError(
                f"{symbol} 存在多个双向持仓（LONG/SHORT），请指定 positionSide。"
            )

        row = matched[0]
        amt = float(row["positionAmt"])
        row_ps = str(row.get("positionSide", "BOTH")).upper()
        mark_px = float(row.get("markPrice", 0) or 0)
        closing_side = "SELL" if amt > 0 else "BUY"
        qty = abs(amt)
        order_type = str(clean.get("type", "MARKET")).upper()

        prepared: dict[str, Any] = {
            "symbol": symbol,
            "side": closing_side,
            "type": order_type,
            "quantity": qty,
        }
        if row_ps in {"LONG", "SHORT"}:
            prepared["positionSide"] = row_ps
        else:
            prepared["reduceOnly"] = True

        if order_type == "LIMIT":
            if not clean.get("price"):
                raise PlanValidationError("LIMIT 平仓单必须提供 price。")
            prepared["price"] = clean["price"]
            prepared["timeInForce"] = clean.get("timeInForce", "GTC")

        est = round(qty * mark_px, 4) if mark_px > 0 else None
        return prepared, est, notes

    def _is_hedge_mode(self) -> bool:
        try:
            res = self.client.get_futures_position_mode()
            return bool(isinstance(res, dict) and res.get("dualSidePosition", False))
        except Exception:
            return False

    def _lookup_futures_symbol_rules(
        self, symbol: str
    ) -> tuple[float | None, float | None, float, float]:
        """Return (tick_size, step_size, min_qty, min_notional) via unified SymbolRulesCache."""
        sym = symbol.strip().upper()
        if self._rules_cache.data_dir != self.data_dir:
            self._rules_cache = SymbolRulesCache(self.data_dir)
        rules = self._rules_cache.get_rules(self.client, sym, strict=False)
        self._symbol_rules_cache[sym] = rules
        return rules

    def _lookup_futures_tick_size(self, symbol: str) -> float | None:
        tick_size, _, _, _ = self._lookup_futures_symbol_rules(symbol)
        return tick_size

    def _lookup_futures_qty_rules(self, symbol: str) -> tuple[float | None, float, float]:
        """Return (step_size, min_qty, min_notional) for a futures symbol."""
        _, step_size, min_qty, min_notional = self._lookup_futures_symbol_rules(symbol)
        return step_size, min_qty, min_notional

    def _build_partial_tp_order(
        self,
        symbol: str,
        closing_side: str,
        pos_side: str,
        total_qty: float,
        trigger_price: float,
        ratio: float = 0.5,
    ) -> tuple[dict[str, Any] | None, str | None]:
        """Build a reduced-size TAKE_PROFIT_MARKET order respecting Binance step/minNotional."""
        step_size, min_qty, min_notional = self._lookup_futures_qty_rules(symbol)
        half_qty, note = _resolve_partial_tp_qty(
            total_qty=float(total_qty),
            trigger_price=float(trigger_price),
            ratio=ratio,
            step_size=step_size,
            min_qty=min_qty,
            min_notional=min_notional,
        )
        if half_qty <= 0:
            return None, note
        order: dict[str, Any] = {
            "symbol": symbol,
            "side": closing_side,
            "type": "TAKE_PROFIT_MARKET",
            "stopPrice": float(trigger_price),
            "quantity": half_qty,
            "workingType": "MARK_PRICE",
        }
        if pos_side in {"LONG", "SHORT"}:
            order["positionSide"] = pos_side
        else:
            order["reduceOnly"] = True
        return order, note

    def _prepare_move_sl_params(
        self, symbol: str, params: dict[str, Any]
    ) -> tuple[dict[str, Any], float | None, list[str]]:
        clean = dict(params)
        positions = self.client.get_futures_positions(symbol)
        target_pos_side = str(clean.get("positionSide", "")).upper()
        matched = []
        for row in positions:
            if str(row.get("symbol", "")).upper() != symbol:
                continue
            amt = float(row.get("positionAmt", 0) or 0)
            if abs(amt) <= 1e-12:
                continue
            row_ps = str(row.get("positionSide", "BOTH")).upper()
            if target_pos_side and row_ps != target_pos_side:
                continue
            matched.append(row)

        if not matched:
            raise PlanValidationError(f"未找到 {symbol} 的活跃合约持仓，无法生成移损预案。")
        if len(matched) > 1:
            raise PlanValidationError(
                f"{symbol} 存在多个双向持仓（LONG/SHORT），请指定 positionSide。"
            )

        row = matched[0]
        amt = float(row["positionAmt"])
        entry_px = float(row.get("entryPrice") or 0)
        mark_px = float(row.get("markPrice") or 0)
        row_ps = str(row.get("positionSide", "BOTH")).upper()
        is_long = amt > 0
        closing_side = "SELL" if is_long else "BUY"

        use_breakeven = _is_truthy(clean.get("breakeven")) and clean.get("stopPrice") is None
        if use_breakeven:
            if entry_px <= 0:
                raise PlanValidationError(f"{symbol} 开仓均价无效，无法计算保本止损价。")
            fee_bps = float(clean.get("fee_buffer_bps", 12.0))
            raw_sl = entry_px * (1.0 + fee_bps / 10000.0) if is_long else entry_px * (1.0 - fee_bps / 10000.0)
        else:
            raw_val = clean.get("stopPrice")
            if raw_val is None or float(raw_val) <= 0:
                raise PlanValidationError("移动止损必须提供有效的 --sl 价格或 --breakeven。")
            raw_sl = float(raw_val)

        tick_size = self._lookup_futures_tick_size(symbol)
        target_sl = _round_to_tick(raw_sl, tick_size)

        if mark_px > 0:
            if is_long and target_sl >= mark_px:
                raise PlanValidationError(
                    f"做多新止损价 {target_sl} 必须低于当前标记价 {mark_px}，否则会立刻市价触发。"
                )
            if not is_long and target_sl <= mark_px:
                raise PlanValidationError(
                    f"做空新止损价 {target_sl} 必须高于当前标记价 {mark_px}，否则会立刻市价触发。"
                )

        cancel_order_ids: list[int] = []
        try:
            open_orders = self.client.get_futures_open_orders(symbol)
            for o in open_orders:
                otype = str(o.get("type", "")).upper()
                oside = str(o.get("side", "")).upper()
                ops = str(o.get("positionSide", "BOTH")).upper()
                if otype not in {"STOP_MARKET", "STOP"} or oside != closing_side:
                    continue
                if row_ps in {"LONG", "SHORT"} and ops != row_ps:
                    continue
                if o.get("orderId") is not None:
                    cancel_order_ids.append(int(o["orderId"]))
        except Exception:
            pass

        cancel_algo_ids: list[int] = []
        try:
            algo_orders = self.client.get_futures_open_algo_orders(symbol)
            for o in algo_orders:
                otype = str(o.get("orderType") or o.get("type") or "").upper()
                oside = str(o.get("side", "")).upper()
                ops = str(o.get("positionSide", "BOTH")).upper()
                if otype not in {"STOP_MARKET", "STOP"} or oside != closing_side:
                    continue
                if row_ps in {"LONG", "SHORT"} and ops != row_ps:
                    continue
                aid = o.get("algoId") if o.get("algoId") is not None else o.get("orderId")
                if aid is not None:
                    cancel_algo_ids.append(int(aid))
        except Exception:
            pass

        new_stop_order: dict[str, Any] = {
            "symbol": symbol,
            "side": closing_side,
            "type": "STOP_MARKET",
            "stopPrice": target_sl,
            "closePosition": True,
            "workingType": "MARK_PRICE",
        }
        if row_ps in {"LONG", "SHORT"}:
            new_stop_order["positionSide"] = row_ps

        mode = "breakeven" if use_breakeven else "custom"
        prepared = {
            "symbol": symbol,
            "position_side": row_ps,
            "position_qty": abs(amt),
            "entry_price": entry_px,
            "mark_price": mark_px,
            "mode": mode,
            "new_stop_order": new_stop_order,
            "cancel_order_ids": cancel_order_ids,
            "cancel_algo_ids": cancel_algo_ids,
            "is_profit_ratchet": _is_truthy(clean.get("is_profit_ratchet")),
        }
        if clean.get("source"):
            prepared["source"] = clean["source"]
        if clean.get("track"):
            prepared["track"] = clean["track"]
        est = round(abs(amt) * mark_px, 4) if mark_px > 0 else None
        all_old = cancel_order_ids + cancel_algo_ids
        old_desc = f"，随后撤销旧止损单 {all_old}" if all_old else "（当前未发现旧止损单）"
        notes = [
            f"安全移损预案（{'移至保本含费' if mode == 'breakeven' else '自定义新止损'}）："
            f"先挂新止损 {target_sl}（标记价 {mark_px or '-'}），确认成功后再撤旧单（零裸奔窗口）{old_desc}。"
        ]
        return prepared, est, notes

    def get_today_bjt_net_pnl(self) -> dict[str, Any]:
        """Compute today's (since 00:00 BJT, or explicit handover reset) realized PnL, fees, funding, and net total."""
        bjt = timezone(timedelta(hours=8))
        now_bjt = datetime.now(bjt)
        start_bjt = now_bjt.replace(hour=0, minute=0, second=0, microsecond=0)
        start_ms = int(start_bjt.timestamp() * 1000)

        baseline_reset_utc: str | None = None
        baseline_path = self.data_dir / "daily_fuse_baseline.json"
        if baseline_path.exists():
            try:
                raw_cfg = json.loads(baseline_path.read_text(encoding="utf-8"))
                ts_iso = str(raw_cfg.get("reset_after_utc") or "").strip()
                if ts_iso:
                    reset_ms = int(_parse_iso(ts_iso).timestamp() * 1000)
                    if reset_ms > start_ms:
                        start_ms = reset_ms
                        baseline_reset_utc = ts_iso
            except Exception:
                pass

        rows = self.client.get_futures_income(limit=1000)
        realized = 0.0
        commission = 0.0
        funding = 0.0
        fills = 0
        symbol_net_pnl: dict[str, float] = {}
        for row in rows:
            ts = int(row.get("time", 0) or 0)
            if ts < start_ms:
                continue
            itype = str(row.get("incomeType", "")).upper()
            val = float(row.get("income", 0) or 0)
            row_sym = str(row.get("symbol") or "").strip().upper()
            if itype == "REALIZED_PNL":
                realized += val
                fills += 1
                if row_sym:
                    symbol_net_pnl[row_sym] = symbol_net_pnl.get(row_sym, 0.0) + val
            elif itype == "COMMISSION":
                commission += val
                if row_sym:
                    symbol_net_pnl[row_sym] = symbol_net_pnl.get(row_sym, 0.0) + val
            elif itype == "FUNDING_FEE":
                funding += val
                if row_sym:
                    symbol_net_pnl[row_sym] = symbol_net_pnl.get(row_sym, 0.0) + val
        net_total = realized + commission + funding
        return {
            "date_bjt": start_bjt.strftime("%Y-%m-%d"),
            "baseline_reset_utc": baseline_reset_utc,
            "realized_pnl": round(realized, 4),
            "commission": round(commission, 4),
            "funding_fee": round(funding, 4),
            "net_total": round(net_total, 4),
            "fills": fills,
            "symbol_net_pnl": {k: round(v, 4) for k, v in symbol_net_pnl.items()},
        }

    def _core_slots_path(self) -> Path:
        return self.data_dir / "core_positions.json"

    def load_core_slots(self, active_keys: set[str] | None = None) -> dict[str, dict[str, Any]]:
        path = self._core_slots_path()
        if not path.exists():
            return {}
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            return {}
        if not isinstance(raw, dict):
            return {}
        if active_keys is None:
            return raw
        return {k: v for k, v in raw.items() if k in active_keys and isinstance(v, dict)}

    def register_core_slot(self, symbol: str, position_side: str, leverage: int) -> None:
        self._ensure_data_dir()
        path = self._core_slots_path()
        existing = self.load_core_slots()
        key = f"{symbol.strip().upper()}:{position_side.strip().upper()}"
        existing[key] = {
            "symbol": symbol.strip().upper(),
            "position_side": position_side.strip().upper(),
            "leverage": int(leverage),
            "registered_at": _to_iso(_utc_now()),
        }
        _write_guard_registry_atomic(path, existing)

    def _resolve_atr_1h_pct(
        self,
        symbol: str,
        atr_1h_pct: float | None = None,
        entry_price: float | None = None,
    ) -> tuple[float | None, float | None]:
        """Return (atr_1h_pct, atr_1h_abs), backfilling with 1 lightweight 1h kline call (W=1) if omitted."""
        if atr_1h_pct is not None:
            try:
                pct = float(atr_1h_pct)
                if pct > 0:
                    abs_val = (float(entry_price) * pct / 100.0) if (entry_price and float(entry_price) > 0) else None
                    return (pct, abs_val)
            except (TypeError, ValueError):
                pass
        fetch = getattr(self.client, "get_futures_klines", None)
        if not callable(fetch):
            return (None, None)
        try:
            kl1h = fetch(symbol.strip().upper(), "1h", limit=24)
            if not isinstance(kl1h, list) or len(kl1h) < 16:
                return (None, None)
            highs = [float(k[2]) for k in kl1h if isinstance(k, (list, tuple)) and len(k) >= 5]
            lows = [float(k[3]) for k in kl1h if isinstance(k, (list, tuple)) and len(k) >= 5]
            closes = [float(k[4]) for k in kl1h if isinstance(k, (list, tuple)) and len(k) >= 5]
            if len(closes) < 16:
                return (None, None)
            atr14 = compute_atr(highs, lows, closes, 14)
            ref_px = closes[-1] if closes[-1] > 0 else float(entry_price or 0.0)
            if atr14 is not None and atr14 > 0 and ref_px > 0:
                return (round(atr14 / ref_px * 100.0, 4), float(atr14))
        except Exception:
            return (None, None)
        return (None, None)

    def pre_trade_structure_check(
        self,
        *,
        symbol: str,
        side: str,
        entry_price: float,
        stop_price: float,
        mark_price: float | None = None,
        tp1_price: float | None = None,
        tp2_price: float | None = None,
        atr_1h: float | None = None,
        horizon: str = "MID",
        autonomous: bool = False,
        kl1h: list[list[Any]] | None = None,
        kl4h: list[list[Any]] | None = None,
        kl1d: list[list[Any]] | None = None,
        macro_ctx: Any = None,
    ) -> dict[str, Any]:
        """Pre-trade macro wall & target alignment radar (single source via get_macro_structure_cached).

        Plan A architectural boundary:
        - Never hard-blocks AI entries in create_plan (neither autonomous=True nor autonomous=False).
        - Evaluates 1D_EMA20/50, 4H_EMA200, 3D_6D_SHELF, and TP1/BE wall-inner-cap alignment,
          returning guardrail_blocks, prominent soft red/yellow warnings, and structure_advisory
          for AI discretion and audit logging.
        """
        sym = symbol.strip().upper()
        sd = side.strip().upper()
        direction = "LONG" if sd in {"BUY", "LONG"} else "SHORT"
        is_long = direction == "LONG"
        sign = 1.0 if is_long else -1.0
        ep = float(entry_price or 0.0)
        sp = float(stop_price or 0.0)
        mp = float(mark_price) if (mark_price is not None and float(mark_price) > 0) else ep
        sl_dist = abs(ep - sp)

        ctx = macro_ctx
        if ctx is None:
            cache_cfg = type("_MacroCfg", (), {"data_dir": self.data_dir})()
            ctx = get_macro_structure_cached(
                self.client,
                cache_cfg,
                symbol=sym,
                direction=direction,
                entry_price=ep,
                stop_price=sp,
                mark_price=mp,
                atr_1h=atr_1h,
                kl1h=kl1h,
                kl4h=kl4h,
                kl1d=kl1d,
            )

        atr_val = float(atr_1h or 0.0) or float(getattr(ctx, "atr_1h", 0.0) or 0.0)
        align = align_targets_to_macro_wall(
            ep,
            sp,
            direction,
            atr_val,
            ctx,
            horizon=horizon,
        )

        from .analytics import MACRO_HARD_ENTRY_WALL_SOURCES

        regime = str(getattr(ctx, "macro_regime", None) or align.get("macro_regime") or "BREAKOUT_TREND")
        wall_px = getattr(ctx, "nearest_wall_price", None)
        if wall_px is None:
            wall_px = align.get("wall_price")
        wall_type = getattr(ctx, "wall_type", None)
        inner_cap = getattr(ctx, "wall_inner_cap", None)
        if inner_cap is None:
            inner_cap = align.get("wall_inner_cap")
        room_r = align.get("room_to_wall_r")
        if room_r is None:
            room_r = getattr(ctx, "room_to_wall_r", None)

        entry_wall_px = getattr(ctx, "entry_wall_price", None)
        entry_wall_type = getattr(ctx, "entry_wall_type", None)
        entry_inner_cap = getattr(ctx, "entry_wall_inner_cap", None)
        entry_room_r = align.get("room_to_entry_wall_r")
        if entry_room_r is None:
            entry_room_r = getattr(ctx, "room_to_entry_wall_r", None)
        # Fallback for synthetic/mocked ctx that only carries nearest_wall without entry_wall fields
        has_hard_entry_wall = (
            entry_wall_px is not None
            or str(wall_type or "") in MACRO_HARD_ENTRY_WALL_SOURCES
            or (not wall_type and wall_px is not None)
        )
        hard_cap = entry_inner_cap if entry_inner_cap is not None else (inner_cap if has_hard_entry_wall else None)
        hard_room = entry_room_r if entry_room_r is not None else (room_r if has_hard_entry_wall else None)
        hard_wall_px = entry_wall_px if entry_wall_px is not None else (wall_px if has_hard_entry_wall else None)
        hard_wall_type = entry_wall_type if entry_wall_px is not None else (wall_type if has_hard_entry_wall else None)

        guardrail_blocks: list[str] = []
        if has_hard_entry_wall:
            if hard_room is not None and float(hard_room) < 1.8:
                if float(hard_room) < 1.5:
                    guardrail_blocks.append("AT_WALL_CEILING")
                guardrail_blocks.append(f"ROOM_TO_WALL_LT_1.8R({float(hard_room):.2f}R)")
            elif regime == "AT_WALL_CEILING" and (hard_room is None or float(hard_room) < 1.8):
                guardrail_blocks.append("AT_WALL_CEILING")

        tp_outside = False
        be_outside = False
        eff_tp1 = tp1_price if (tp1_price is not None and float(tp1_price) > 0) else tp2_price
        if hard_cap is not None and ep > 0 and sl_dist > 0:
            cap_f = float(hard_cap)
            be_px = ep + sign * 1.5 * sl_dist
            if sign * (be_px - cap_f) > 0:
                be_outside = True
                guardrail_blocks.append("BE_OUTSIDE_WALL")
            if eff_tp1 is not None and float(eff_tp1) > 0 and sign * (float(eff_tp1) - cap_f) > 0:
                tp_outside = True
                guardrail_blocks.append("TP1_OUTSIDE_WALL")
        elif inner_cap is not None and ep > 0 and sl_dist > 0:
            cap_f = float(inner_cap)
            be_px = ep + sign * 1.5 * sl_dist
            if sign * (be_px - cap_f) > 0:
                be_outside = True
            if eff_tp1 is not None and float(eff_tp1) > 0 and sign * (float(eff_tp1) - cap_f) > 0:
                tp_outside = True

        if (not align.get("allowed")) and align.get("reject_reason") and not guardrail_blocks:
            guardrail_blocks.append(str(align["reject_reason"]))

        warnings: list[str] = []
        if guardrail_blocks:
            room_txt = f"{float(hard_room):.2f}R" if hard_room is not None else "-"
            wall_txt = f"{float(hard_wall_px):.6g}" if hard_wall_px is not None else "-"
            cap_txt = f"{float(hard_cap):.6g}" if hard_cap is not None else "-"
            warnings.append(
                f"🔴 MACRO_STRUCTURE_WARNING: {sym} {direction} 大周期均线强阻提醒 [{' / '.join(guardrail_blocks)}] "
                f"(regime={regime}, wall={wall_txt}[{hard_wall_type or '-'}], inner_cap={cap_txt}, room={room_txt})"
            )
        if align.get("soft_shelf_warning"):
            raw_sw = str(align["soft_shelf_warning"])
            warnings.append(raw_sw if raw_sw.startswith("🟡") else f"🟡 {raw_sw}")
        elif hard_cap is None and (tp_outside or be_outside) and inner_cap is not None:
            wall_txt = f"{float(wall_px):.6g}" if wall_px is not None else "-"
            cap_txt = f"{float(inner_cap):.6g}"
            room_txt = f"{float(room_r):.2f}R" if room_r is not None else "-"
            warnings.append(
                f"🟡 SHELF_NEAR_WARNING: {sym} {direction} TP1/BE 落于短周期棚顶/箱边外侧 "
                f"({wall_type or '-'}@{wall_txt}, inner_cap={cap_txt}, room={room_txt})，请结合实时盘口/突破共振自主裁决。"
            )

        compact = ctx.to_compact_dict() if hasattr(ctx, "to_compact_dict") else {}
        max_viable = align.get("max_viable_entry")
        structure_advisory = {
            "macro_regime": regime,
            "wall_type": wall_type,
            "nearest_wall_price": wall_px,
            "wall_inner_cap": inner_cap,
            "room_to_wall_r": round(float(room_r), 3) if room_r is not None else None,
            "tp_or_be_outside_wall": bool(tp_outside or be_outside),
            "max_viable_entry": round(float(max_viable), 6) if (max_viable is not None and float(max_viable) > 0) else None,
            "guardrail_blocks": list(guardrail_blocks),
            "warnings": list(warnings),
        }
        return {
            "ok": len(guardrail_blocks) == 0,
            "autonomous": bool(autonomous),
            "guardrail_blocks": guardrail_blocks,
            "warnings": warnings,
            "structure_advisory": structure_advisory,
            "macro_regime": regime,
            "nearest_wall_price": wall_px,
            "wall_type": wall_type,
            "wall_inner_cap": inner_cap,
            "room_to_wall_r": round(float(room_r), 3) if room_r is not None else None,
            "tp_or_be_outside_wall": bool(tp_outside or be_outside),
            "alignment": align,
            "macro_summary": compact,
        }

    def check_v8_decision_card_gate(
        self,
        *,
        action_category: str,
        symbol: str,
        card_id: str | None = None,
        execution_params: dict[str, Any] | None = None,
        enforce: bool | None = None,
        strict_param_consistency: bool = False,
        now_utc: datetime | None = None,
    ) -> dict[str, Any]:
        """Narrow Batch C record-only / opt-in enforcement hook for pre-decision cards.

        - Never modifies existing execution or exit logic.
        - Emergency actions (`EMERGENCY_CLOSE`, `REDUCE_ONLY`, `CANCEL_DANGEROUS_ORDER`,
          `ATTACH_PROTECTION`, `CIRCUIT_BREAKER`, `WS_GUARD_RECOVERY`) ALWAYS bypass.
        - Default `DESK_ENFORCE_DECISION_CARD=0` logs audit events without blocking cardless orders.
        - When `strict_param_consistency=True` and `card_id` is supplied, `PARAMS_MISMATCH` blocks
          before execution so silent parameter/risk drift cannot enter Binance.
        """
        from .decision_store import DecisionStore, is_decision_cards_enabled
        from .state_store import default_state_store

        if not is_decision_cards_enabled():
            return {"allowed": True, "bypassed": True, "mode": "DISABLED", "violations": [], "param_diff": {}}
        store = default_state_store(self.data_dir)
        ds = DecisionStore(store)
        res = ds.evaluate_pre_order_card_gate(
            action_category=action_category,
            symbol=symbol,
            card_id=card_id,
            execution_params=execution_params,
            order_submitted_at_utc=now_utc,
            enforce=enforce,
            strict_param_consistency=strict_param_consistency,
        )
        if not res["allowed"]:
            diff_hint = f" diff={res.get('param_diff')}" if res.get("param_diff") else ""
            raise RiskGuardrailError(
                f"v8 决策卡门禁拦截 ({res['mode']}): {symbol} {action_category} 违规={res['violations']}{diff_hint}"
            )
        return res

    def check_autonomous_guardrails(
        self,
        symbol: str,
        side: str,
        entry_price: float | None = None,
        stop_price: float | None = None,
        quantity: float | None = None,
        max_risk_usdt: float | None = None,
        max_positions: int | None = None,
        daily_loss_limit_usdt: float | None = None,
        core_slot: bool = False,
        leverage: int | None = None,
        pyramid_zero_risk: bool = False,
        track: str | None = None,
        source: str | None = None,
        atr_1h_pct: float | None = None,
        now_utc: datetime | None = None,
        ai_realized_pnl_today: float | None = None,
    ) -> dict[str, Any]:
        """Enforce code-level tier-aware caps on autonomous AI entries."""
        sym = symbol.strip().upper()
        sd = side.strip().upper()
        target_dir = "LONG" if sd == "BUY" else "SHORT"

        if entry_price is None or float(entry_price) <= 0:
            entry_price = self._lookup_usdt_price("FUTURES", sym)
        if not entry_price or float(entry_price) <= 0:
            raise RiskGuardrailError(f"自主开仓护栏拦截：无法确认 {sym} 入场参考价，拒绝下单。")
        if stop_price is None or float(stop_price) <= 0:
            raise RiskGuardrailError("自主开仓护栏拦截：必须提供有效的硬止损价。")
        if quantity is None or float(quantity) <= 0:
            raise RiskGuardrailError("自主开仓护栏拦截：下单数量必须大于 0。")

        ep = float(entry_price)
        sp = float(stop_price)
        qty = float(quantity)
        total_risk = compute_position_risk_usdt(
            entry_price=ep,
            stop_price=sp,
            quantity=qty,
            side=sd,
            is_new_maker=True,
        )

        equity_usdt = 0.0
        avail_margin = 0.0
        with ThreadPoolExecutor(max_workers=3) as pool:
            f_pos = pool.submit(self.client.get_futures_positions)
            f_daily = pool.submit(self.get_today_bjt_net_pnl)
            # Per-order overrides must never disable portfolio limits.
            acct_raw = pool.submit(self.client.get_futures_account).result()
            margin_bal = float(acct_raw.get("totalMarginBalance") or 0.0)
            wallet_bal = float(acct_raw.get("totalWalletBalance") or 0.0)
            equity_usdt = min(wallet_bal, margin_bal) if wallet_bal > 0 and margin_bal > 0 else margin_bal or wallet_bal
            avail_margin = float(acct_raw.get("availableBalance") or 0.0)
            tier_limits = compute_autonomous_tier_limits(equity_usdt)
            eff_max_risk = float(max_risk_usdt) if max_risk_usdt is not None else float(tier_limits["max_risk_usdt"])
            eff_daily_limit = (
                float(daily_loss_limit_usdt)
                if daily_loss_limit_usdt is not None
                else float(tier_limits["daily_loss_limit_usdt"])
            )
            eff_max_positions = (
                int(max_positions)
                if max_positions is not None
                else int(tier_limits.get("max_positions", 2))
            )
            is_gold_order = is_gold_symbol(sym)
            if is_gold_order and equity_usdt > 0:
                gold_notional = ep * qty
                max_gold_notional = equity_usdt * 8.0
                if gold_notional > max_gold_notional + 1e-6:
                    raise RiskGuardrailError(
                        f"自主开仓护栏拦截：黄金独立槽名义价值 {gold_notional:.2f} U > 8x RiskEquity 上限 {max_gold_notional:.2f} U。"
                    )
            if is_gold_order and (not pyramid_zero_risk):
                gold_sl_ratio = abs(ep - sp) / ep
                if gold_sl_ratio < 0.01 - 1e-9:
                    raise RiskGuardrailError(
                        f"自主开仓护栏拦截：黄金({sym}/GOLD_MACRO) 初始止损宽度仅 {gold_sl_ratio * 100:.2f}% < 1.00% 硬底线"
                        "（实证 <1% 止损摩擦吞噬 22% 1R 且扫洗率 44%，请改用 >=1.0% 的 4h 级结构损）。"
                    )
            if core_slot:
                if equity_usdt < 80.0:
                    raise RiskGuardrailError(
                        f"自主开仓护栏拦截：独立长线底仓槽(C轨)仅限净值 >=80U 启用（当前 {equity_usdt:.2f} U）。"
                    )
                if leverage is None or int(leverage) <= 0 or int(leverage) > 50:
                    raise RiskGuardrailError(
                        f"自主开仓护栏拦截：长线底仓槽(C轨)全仓杠杆须在 1x–50x 内（当前传入 {leverage}x）。"
                    )
                core_cap_pct = float(tier_limits.get("core_risk_pct") or 5.0)
                eff_max_risk = (
                    float(max_risk_usdt)
                    if max_risk_usdt is not None
                    else round(equity_usdt * (core_cap_pct / 100.0), 2)
                )
            if (not pyramid_zero_risk) and total_risk > eff_max_risk + 1e-6:
                core_pct_lbl = f"{float(tier_limits.get('core_risk_pct') or 5.0):g}%"
                track_tag = f"core_slot(C轨<={core_pct_lbl})" if core_slot else tier_limits["tier"]
                raise RiskGuardrailError(
                    f"自主开仓护栏拦截：单笔含费止损风险 {total_risk:.2f} U > {track_tag} 上限 {eff_max_risk:.2f} U。"
                )

            open_positions = [
                row
                for row in f_pos.result()
                if abs(float(row.get("positionAmt", 0) or 0)) > 1e-12
            ]
            open_pos_keys = {
                f"{str(r.get('symbol', '')).upper()}:{'LONG' if float(r.get('positionAmt', 0) or 0) > 0 else 'SHORT'}"
                for r in open_positions
            }
            active_core_slots = self.load_core_slots(active_keys=open_pos_keys)
            gold_open_positions = [
                r
                for r in open_positions
                if is_gold_symbol(str(r.get("symbol", "")))
            ]
            core_open_positions = [
                r
                for r in open_positions
                if not is_gold_symbol(str(r.get("symbol", "")))
                and f"{str(r.get('symbol', '')).upper()}:{'LONG' if float(r.get('positionAmt', 0) or 0) > 0 else 'SHORT'}"
                in active_core_slots
            ]
            regular_open_positions = [
                r
                for r in open_positions
                if not is_gold_symbol(str(r.get("symbol", "")))
                and f"{str(r.get('symbol', '')).upper()}:{'LONG' if float(r.get('positionAmt', 0) or 0) > 0 else 'SHORT'}"
                not in active_core_slots
            ]
            if not pyramid_zero_risk:
                if is_gold_order:
                    if len(gold_open_positions) >= 2:
                        raise RiskGuardrailError(
                            f"自主开仓护栏拦截：当前已有 {len(gold_open_positions)} 笔活跃黄金独立槽仓位，全账户上限 2 笔（1号主槽 + 2号保本解锁机动槽）。"
                        )
                    if equity_usdt > 0:
                        existing_gold_notional = sum(
                            abs(float(r.get("positionAmt") or 0.0))
                            * (float(r.get("markPrice") or 0.0) or float(r.get("entryPrice") or 0.0))
                            for r in gold_open_positions
                        )
                        combined_gold_notional = existing_gold_notional + ep * qty
                        max_gold_notional = equity_usdt * 8.0
                        if combined_gold_notional > max_gold_notional + 1e-6:
                            raise RiskGuardrailError(
                                f"自主开仓护栏拦截：黄金独立槽双槽合计名义价值 {combined_gold_notional:.2f} U "
                                f"（现有 {existing_gold_notional:.2f}U + 本笔 {ep * qty:.2f}U）> 8x RiskEquity 上限 {max_gold_notional:.2f} U。"
                            )

            orders_by_sym: dict[str, list[dict[str, Any]]] = {}
            if open_positions:
                with ThreadPoolExecutor(max_workers=min(6, len(open_positions) * 2)) as opool:
                    sym_futs: list[tuple[str, Any, Any]] = []
                    seen_syms: set[str] = set()
                    for row in open_positions:
                        row_sym = str(row.get("symbol", "")).upper()
                        if row_sym in seen_syms:
                            continue
                        seen_syms.add(row_sym)
                        sym_futs.append(
                            (
                                row_sym,
                                opool.submit(self.client.get_futures_open_algo_orders, row_sym),
                                opool.submit(self.client.get_futures_open_orders, row_sym),
                            )
                        )
                    for row_sym, fa, fs in sym_futs:
                        orders: list[dict[str, Any]] = []
                        try:
                            orders.extend(fa.result())
                        except Exception:
                            pass
                        try:
                            orders.extend(fs.result())
                        except Exception:
                            pass
                        orders_by_sym[row_sym] = orders

            unprotected_same_dir = 0
            unprotected_total = 0
            core_unprotected_count = 0
            gold_unprotected_count = 0
            live_open_risk_usdt = 0.0
            core_live_open_risk_usdt = 0.0
            gold_live_open_risk_usdt = 0.0
            unbe_by_bucket_dir: dict[tuple[str, str], list[str]] = {}
            matched_base_for_pyramid: tuple[dict[str, Any], float] | None = None

            for row in open_positions:
                amt = float(row.get("positionAmt", 0) or 0)
                row_dir = "LONG" if amt > 0 else "SHORT"
                row_sym = str(row.get("symbol", "")).upper()
                row_key = f"{row_sym}:{row_dir}"
                is_row_gold = is_gold_symbol(row_sym)
                is_row_core = (not is_row_gold) and (row_key in active_core_slots)
                row_entry = float(row.get("entryPrice") or 0)
                closing_side = "SELL" if amt > 0 else "BUY"
                has_breakeven = False
                best_sl_px: float | None = None
                for o in orders_by_sym.get(row_sym, []):
                    otype = str(o.get("orderType") or o.get("type") or "").upper()
                    oside = str(o.get("side", "")).upper()
                    ops = str(o.get("positionSide", "BOTH")).upper()
                    if otype not in {"STOP_MARKET", "STOP"} or oside != closing_side:
                        continue
                    if ops in {"LONG", "SHORT"} and ops != row_dir:
                        continue
                    spx = float(o.get("triggerPrice") or o.get("stopPrice") or 0)
                    if spx > 0 and row_entry > 0:
                        if best_sl_px is None:
                            best_sl_px = spx
                        elif (row_dir == "LONG" and spx > best_sl_px) or (
                            row_dir == "SHORT" and spx < best_sl_px
                        ):
                            best_sl_px = spx
                        if (row_dir == "LONG" and spx >= row_entry) or (
                            row_dir == "SHORT" and spx <= row_entry
                        ):
                            has_breakeven = True

                if best_sl_px is None:
                    naked_notional = abs(amt) * (float(row.get("markPrice") or 0) or row_entry)
                    naked_est = max(naked_notional * 0.10, equity_usdt * 0.08)
                    raise RiskGuardrailError(
                        f"CRITICAL_NAKED_POSITION: 检测到裸奔无硬止损持仓 {row_sym} {row_dir}"
                        f"（保守风险估值 {naked_est:.2f} U），已锁死所有自主新开仓，请立即补挂硬损或平仓！"
                    )

                if row_sym == sym and row_dir == target_dir:
                    matched_base_for_pyramid = (row, best_sl_px)

                if not has_breakeven:
                    row_risk = compute_position_risk_usdt(
                        entry_price=row_entry,
                        stop_price=best_sl_px,
                        quantity=abs(amt),
                        side=row_dir,
                        is_new_maker=False,
                    )
                    row_bucket, _ = get_symbol_bucket(row_sym, data_dir=self.data_dir)
                    unbe_by_bucket_dir.setdefault((row_bucket, row_dir), []).append(row_sym)
                    if is_row_gold:
                        gold_unprotected_count += 1
                        gold_live_open_risk_usdt += row_risk
                    elif is_row_core:
                        core_unprotected_count += 1
                        core_live_open_risk_usdt += row_risk
                    else:
                        unprotected_total += 1
                        if row_dir == target_dir:
                            unprotected_same_dir += 1
                        live_open_risk_usdt += row_risk

            # Include pending non-same-OCO open orders risk from DeskStateStore when available
            reserved = dict.fromkeys(("regular", "core", "gold"), 0.0)
            pending_open_risk_usdt = 0.0
            desk_store = self._try_get_desk_store()
            if desk_store is not None:
                try:
                    active_groups = desk_store.list_active_oco_groups()
                    for grp in active_groups or []:
                        legs = grp.get("candidates") or grp.get("legs") or []
                        leg_risks: list[float] = []
                        by_pool: dict[str, list[float]] = {key: [] for key in reserved}
                        slots = max(1, int(grp.get("max_fills") or 1))
                        for lg in legs:
                            if not isinstance(lg, dict):
                                continue
                            lg = {**lg, "qty": lg.get("qty") or lg.get("quantity")}
                            r_val = float(lg.get("risk_usdt") or 0.0)
                            if r_val <= 0 and lg.get("entry_price") and lg.get("sl") and lg.get("qty"):
                                r_val = compute_position_risk_usdt(
                                    entry_price=float(lg["entry_price"]),
                                    stop_price=float(lg["sl"]),
                                    quantity=float(lg["qty"]),
                                    side=str(lg.get("side") or lg.get("position_side") or "LONG"),
                                    is_new_maker=True,
                                )
                            if r_val > 0:
                                leg_risks.append(r_val)
                                track = str(lg.get("track") or "").upper()
                                dest = ("gold" if track == "G" or is_gold_symbol(str(lg.get("symbol") or ""))
                                        else "core" if track == "C" or lg.get("core_slot") else "regular")
                                by_pool[dest].append(r_val)
                        # Per-pool worst case, without double-counting mutually exclusive legs globally.
                        for key, amounts in by_pool.items():
                            reserved[key] += sum(sorted(amounts, reverse=True)[:slots])
                        pending_open_risk_usdt += sum(sorted(leg_risks, reverse=True)[:slots])
                except Exception as exc:
                    raise RiskGuardrailError("无法核算 OCO 挂单风险，暂停自主新增风险") from exc

            pyramid_report: dict[str, Any] | None = None
            if pyramid_zero_risk:
                if matched_base_for_pyramid is None:
                    raise RiskGuardrailError(
                        f"零本金风险滚仓护栏拦截：未找到 {sym} {target_dir} 活跃底仓，禁止执行滚仓放行。"
                    )
                base_row, base_sl = matched_base_for_pyramid
                base_qty = abs(float(base_row.get("positionAmt") or 0.0))
                base_entry = float(base_row.get("entryPrice") or 0.0)
                base_mark = float(base_row.get("markPrice") or 0.0) or ep
                base_liq = float(base_row.get("liquidationPrice") or 0.0) or None
                eff_lev = int(leverage or base_row.get("leverage") or 10)
                eff_avail = avail_margin if avail_margin > 0 else equity_usdt
                _, step_sz, min_q, min_not = self._lookup_futures_symbol_rules(sym)
                # Ensure stop_price used for pyramid does not widen past base_sl
                eff_new_sl = max(base_sl, sp) if target_dir == "LONG" else min(base_sl, sp)
                pyramid_report = calc_zero_risk_pyramid_qty(
                    base_qty=base_qty,
                    base_entry=base_entry,
                    new_sl=eff_new_sl,
                    add_entry=ep,
                    side=sd,
                    avail_margin=eff_avail,
                    risk_equity=equity_usdt if equity_usdt > 0 else max(eff_avail, 1.0),
                    leverage=eff_lev,
                    mark_price=base_mark,
                    is_gold=is_gold_order,
                    liq_price=base_liq,
                    step_size=step_sz,
                    min_qty=min_q,
                    min_notional=min_not,
                )
                if not pyramid_report.get("ok"):
                    raise RiskGuardrailError(
                        f"零本金风险滚仓护栏拦截：{pyramid_report.get('reason')}"
                    )
                if qty > float(pyramid_report["max_add_qty"]) + 1e-9:
                    raise RiskGuardrailError(
                        f"零本金风险滚仓护栏拦截：申请滚仓数量 {qty} > 零风险上限 {pyramid_report['max_add_qty']}"
                        f"（瓶颈: {pyramid_report.get('limiting_factor')}）。"
                    )
                total_risk = 0.0

            guardrail_warnings: list[str] = []
            new_bucket, new_bucket_meta = get_symbol_bucket(sym, data_dir=self.data_dir)
            is_us_equity_bucket = new_bucket in {"SEMI_AI", "US_MEGA_TECH"} or (
                str(new_bucket_meta.get("session") or "").upper() == "US_EQUITY_PERP"
            )
            eff_atr_1h_pct, _ = self._resolve_atr_1h_pct(sym, atr_1h_pct, ep)
            us_equity_session: dict[str, Any] | None = None
            if (not pyramid_zero_risk) and is_us_equity_bucket:
                us_equity_session = get_us_equity_session(now_utc)
                sess_status = str(us_equity_session.get("status") or "")
                if sess_status in {"US_CLOSED_WEEKEND", "US_CLOSED_HOLIDAY", "US_EARLY_CLOSE_THIN"}:
                    raise RiskGuardrailError(
                        f"自主开仓护栏拦截 [{sess_status}]：{sym}({new_bucket}) 当前处于美股休市/半日薄流动性时段"
                        f"（{us_equity_session.get('reason')} | {us_equity_session.get('ny_time_str')}），禁止美股标的自主开仓。"
                    )
                if sess_status == "US_AFTERHOURS":
                    guardrail_warnings.append(
                        f"US_TECH_OFFHOURS_WINDOW: {sym}({new_bucket}) 当前处于美股盘外时段"
                        f"（{us_equity_session.get('reason')} | {us_equity_session.get('ny_time_str')}），请复核 1h ATR 与盘口点差后再决定。"
                    )
            if (
                (not pyramid_zero_risk)
                and eff_atr_1h_pct is not None
                and float(eff_atr_1h_pct) > 0
                and float(eff_atr_1h_pct) < 0.40
            ):
                if is_us_equity_bucket:
                    in_offhours = bool(us_equity_session and not us_equity_session.get("is_tradable_autonomous"))
                    tag = "US_TECH_OFFHOURS_WINDOW" if in_offhours else "US_TECH_LOW_ATR"
                else:
                    tag = "LOW_ATR_FEE_WALL"
                raise RiskGuardrailError(
                    f"自主开仓护栏拦截 [{tag}]：{sym}({new_bucket}) 1h ATR={float(eff_atr_1h_pct):.2f}% < 0.40% "
                    "低波动费率墙（15bps 摩擦吞噬盈亏比），禁止低波磨损开仓。"
                )
            if not pyramid_zero_risk:
                bucket_cap = int(new_bucket_meta.get("max_unbe_same_dir", 1))
                same_bucket_syms = unbe_by_bucket_dir.get((new_bucket, target_dir), [])
                if len(same_bucket_syms) >= bucket_cap and not is_gold_order:
                    raise RiskGuardrailError(
                        f"自主开仓护栏拦截：同主题桶 {new_bucket} 已有同向({target_dir})未保本持仓"
                        f" {same_bucket_syms}（上限 {bucket_cap} 笔），禁止叠加同因子风险。"
                    )

            if (not pyramid_zero_risk) and core_slot and core_unprotected_count >= 1:
                raise RiskGuardrailError(
                    f"自主开仓护栏拦截：当前已有 {core_unprotected_count} 笔尚未推保本的长线底仓(C轨)"
                    f"（未保本风险 {core_live_open_risk_usdt:.2f} U），全账户未保本 C 轨上限 1 笔（锁保本后自动释放槽位）。"
                )
            if (not pyramid_zero_risk) and is_gold_order and gold_unprotected_count >= 1:
                raise RiskGuardrailError(
                    f"自主开仓护栏拦截：黄金独立槽已有 {gold_unprotected_count} 笔尚未锁保本仓位"
                    f"（未保本风险 {gold_live_open_risk_usdt:.2f} U），须等 1 号主槽真锁保本后才解锁 2 号机动槽（未保本风险不翻倍）。"
                )
            if (not pyramid_zero_risk) and (not core_slot) and (not is_gold_order):
                # 已保本(零本金风险)仓位不占常规槽位，仅统计未保本常规风险仓位（跟随档位 max_positions：>=80U为3槽/<80U为2槽；不锁死多空配额，相关性由主题桶去重与分池和全账户额度控制）
                unbe_slot_cap = max(1, int(eff_max_positions))
                if unprotected_total >= unbe_slot_cap:
                    raise RiskGuardrailError(
                        f"自主开仓护栏拦截：已有 {unprotected_total} 笔尚未推保本的风险仓位（上限 {unbe_slot_cap} 笔，需等现有仓推保本腾出风险槽）。"
                    )
            if not pyramid_zero_risk and equity_usdt >= 80.0:
                check_pool_budget(
                    tier_limits, equity_usdt, "gold" if is_gold_order else "core" if core_slot else "regular",
                    total_risk, {"regular": live_open_risk_usdt, "core": core_live_open_risk_usdt,
                                 "gold": gold_live_open_risk_usdt}, reserved, pending_open_risk_usdt,
                )

            daily = f_daily.result()
            net_total = float(daily["net_total"])
            # Account-wide hard daily fuse NEVER splits away user losses (-15% on accel tier)
            if net_total <= -abs(eff_daily_limit):
                raise RiskGuardrailError(
                    f"触发自主交易日内熔断({tier_limits['tier']})：今日全账户真实净盈亏 {net_total:+.2f} U <= -{eff_daily_limit:.2f} U，"
                    "已锁死自主开仓至次日 00:00（仅用户明确授权可放行）。"
                )

            # AI-only soft red-light warning at 80% of daily fuse (e.g. -12% on accel tier)
            ai_soft_fuse = False
            ai_net_today: float | None = None
            ai_net_source: str | None = None
            if ai_realized_pnl_today is not None:
                ai_net_today = round(float(ai_realized_pnl_today), 4)
                ai_net_source = "injected"
            elif desk_store is not None and equity_usdt >= 20.0:
                try:
                    bjt_tz = timezone(timedelta(hours=8))
                    today_bjt_prefix = str(daily.get("date_bjt") or "")
                    ledger_rows = desk_store.list_trade_ledger(limit=200) or []
                    ai_rows: list[dict[str, Any]] = []
                    for r in ledger_rows:
                        if str(r.get("source") or "").upper() not in {"AI", "AI_AUTONOMOUS"}:
                            continue
                        closed_raw = str(r.get("closed_at") or "").strip()
                        if not closed_raw:
                            continue
                        try:
                            closed_bjt = _parse_iso(closed_raw).astimezone(bjt_tz).strftime("%Y-%m-%d")
                        except Exception:
                            closed_bjt = closed_raw[:10]
                        if closed_bjt == today_bjt_prefix:
                            ai_rows.append(r)
                    if ai_rows:
                        ai_net_today = round(
                            sum(
                                float(
                                    r.get("net_pnl_usdt")
                                    if r.get("net_pnl_usdt") is not None
                                    else (r.get("net_pnl") or 0.0)
                                )
                                for r in ai_rows
                            ),
                            4,
                        )
                        ai_net_source = "trade_ledger"
                    else:
                        # Fallback: attribute today's income rows to AI via stained order_tags when trade_ledger has 0 rows today
                        sym_pnl_map = daily.get("symbol_net_pnl") or {}
                        if sym_pnl_map:
                            tags = desk_store.list_order_tags(limit=500) or []
                            ai_syms = {
                                str(t.get("symbol") or "").strip().upper()
                                for t in tags
                                if str(t.get("source") or "").strip().upper() in {"AI", "AI_AUTONOMOUS"}
                                and str(t.get("symbol") or "").strip()
                            }
                            matched_ai_syms = [s for s in ai_syms if s in sym_pnl_map]
                            if matched_ai_syms:
                                ai_net_today = round(sum(float(sym_pnl_map[s]) for s in matched_ai_syms), 4)
                                ai_net_source = "order_tags_income_fallback"
                except Exception:
                    ai_soft_fuse = False
            if (
                ai_net_today is not None
                and equity_usdt >= 20.0
                and ai_net_today <= -(abs(eff_daily_limit) * 0.8)
            ):
                ai_soft_fuse = True
                guardrail_warnings.append(
                    f"AI_SOFT_FUSE_RED_LIGHT: AI 自主纯单今日净盈亏 {ai_net_today:+.2f} U 已触及 -12% 软熔断红灯"
                    f"（阈值 -{abs(eff_daily_limit) * 0.8:.2f} U | 来源={ai_net_source}）。"
                )
            daily["ai_soft_fuse"] = ai_soft_fuse
            daily["ai_net_today"] = ai_net_today
            daily["ai_net_source"] = ai_net_source

        return {
            "ok": True,
            "total_risk_usdt": round(total_risk, 4),
            "open_positions": len(regular_open_positions),
            "core_open_positions": len(core_open_positions),
            "gold_open_positions": len(gold_open_positions),
            "core_slot": bool(core_slot),
            "gold_slot": bool(is_gold_order),
            "pyramid_zero_risk": bool(pyramid_zero_risk),
            "pyramid_report": pyramid_report,
            "bucket": new_bucket,
            "atr_1h_pct": eff_atr_1h_pct,
            "us_equity_session": us_equity_session,
            "pending_open_risk_usdt": round(pending_open_risk_usdt, 4),
            "max_positions": eff_max_positions,
            "unprotected_total": unprotected_total,
            "unprotected_same_dir": unprotected_same_dir,
            "live_open_risk_usdt": round(live_open_risk_usdt, 4),
            "core_live_open_risk_usdt": round(core_live_open_risk_usdt, 4),
            "gold_live_open_risk_usdt": round(gold_live_open_risk_usdt, 4),
            "daily": daily,
            "equity_usdt": round(equity_usdt, 4),
            "tier_limits": tier_limits,
            "max_risk_usdt": eff_max_risk,
            "daily_loss_limit_usdt": eff_daily_limit,
            "warnings": guardrail_warnings,
        }

    def create_plan(
        self,
        action: str,
        market: Literal["SPOT", "FUTURES", "ACCOUNT"],
        symbol: str,
        params: dict[str, Any],
        estimated_notional_usdt: float | None = None,
        autonomous: bool = False,
        check_macro_structure: bool = True,
    ) -> ActionPlan:
        if action not in SUPPORTED_ACTIONS:
            raise PlanValidationError(f"不支持的操作类型: {action}")

        sym = symbol.strip().upper()
        clean_params = {k: v for k, v in params.items() if v is not None}
        if sym and "symbol" not in clean_params and action != "internal_transfer":
            clean_params["symbol"] = sym

        risk_notes: list[str] = []

        if action == "close_futures_position":
            if not sym:
                raise PlanValidationError("close_futures_position 必须指定 symbol。")
            clean_params, estimated_notional_usdt, extra_notes = self._prepare_close_position_params(
                sym, clean_params
            )
            risk_notes.extend(extra_notes)

        if action == "move_futures_stop_loss":
            if not sym:
                raise PlanValidationError("move_futures_stop_loss 必须指定 symbol。")
            clean_params, estimated_notional_usdt, extra_notes = self._prepare_move_sl_params(
                sym, clean_params
            )
            risk_notes.extend(extra_notes)

        hedge_closing_conditional = False
        if action == "futures_order":
            ot = str(clean_params.get("type", "")).upper()
            sd = str(clean_params.get("side", "")).upper()
            ps = str(clean_params.get("positionSide", "")).upper()
            if ot in {"STOP_MARKET", "STOP", "TAKE_PROFIT_MARKET", "TAKE_PROFIT", "TRAILING_STOP_MARKET"}:
                if (ps == "LONG" and sd == "SELL") or (ps == "SHORT" and sd == "BUY"):
                    hedge_closing_conditional = True

        is_risk_reducing = (
            action in {"close_futures_position", "move_futures_stop_loss"}
            or action.startswith("cancel_")
            or _is_truthy(clean_params.get("reduceOnly"))
            or _is_truthy(clean_params.get("closePosition"))
            or hedge_closing_conditional
        )

        if action == "set_futures_leverage":
            lev = int(clean_params.get("leverage", 0))
            if lev < 1 or lev > self.settings.max_futures_leverage:
                raise PlanValidationError(
                    f"杠杆 {lev}x 超出护栏限制 [1, {self.settings.max_futures_leverage}]x。"
                )
            risk_notes.append(f"将 {sym} 杠杆调整为 {lev}x。")

        if action == "set_futures_margin_type":
            m_type = str(clean_params.get("marginType", "")).upper()
            if m_type not in {"ISOLATED", "CROSSED"}:
                raise PlanValidationError("marginType 仅支持 ISOLATED 或 CROSSED。")
            clean_params["marginType"] = m_type

        if action == "internal_transfer":
            t_type = str(clean_params.get("type", "")).upper()
            if t_type not in ALLOWED_TRANSFER_TYPES:
                raise PlanValidationError(
                    f"内部划转仅支持 {', '.join(sorted(ALLOWED_TRANSFER_TYPES))}，收到 {t_type}。"
                )
            clean_params["type"] = t_type
            clean_params["asset"] = str(clean_params.get("asset", "USDT")).upper()
            amt = float(clean_params.get("amount", 0))
            if amt <= 0:
                raise PlanValidationError("划转数量必须大于 0。")

        if action in {"spot_order", "futures_order"}:
            if not sym:
                raise PlanValidationError(f"{action} 必须指定 symbol。")
            side = str(clean_params.get("side", "")).upper()
            order_type = str(clean_params.get("type", "")).upper()
            if side not in {"BUY", "SELL"}:
                raise PlanValidationError("下单方向 side 必须是 BUY 或 SELL。")
            if not order_type:
                raise PlanValidationError("必须指定订单类型 type（如 LIMIT / MARKET / STOP_MARKET）。")
            clean_params["side"] = side
            clean_params["type"] = order_type
            if order_type == "LIMIT" and "timeInForce" not in clean_params:
                clean_params["timeInForce"] = "GTC"
            if order_type in {"STOP", "STOP_MARKET", "TAKE_PROFIT", "TAKE_PROFIT_MARKET", "TRAILING_STOP_MARKET"}:
                clean_params.setdefault("workingType", "MARK_PRICE")
            if order_type == "TRAILING_STOP_MARKET":
                if "activatePrice" not in clean_params and "activationPrice" in clean_params:
                    clean_params["activatePrice"] = clean_params.pop("activationPrice")
                else:
                    clean_params.pop("activationPrice", None)
                cb = clean_params.get("callbackRate")
                if cb is None:
                    raise PlanValidationError("TRAILING_STOP_MARKET 必须指定 callbackRate（0.1~10.0）。")
                cb_f = float(cb)
                if cb_f < 0.1 or cb_f > 10.0:
                    raise PlanValidationError(f"callbackRate {cb_f} 超出币安允许范围 [0.1, 10.0]。")
                clean_params["callbackRate"] = cb_f
                if str(clean_params.get("positionSide", "")).upper() in {"LONG", "SHORT"}:
                    clean_params.pop("reduceOnly", None)

        if action == "futures_bracket":
            if not sym:
                raise PlanValidationError("futures_bracket 必须指定 symbol。")
            entry = dict(clean_params.get("entry") or {})
            sl = dict(clean_params.get("stop_loss") or {})
            tp = dict(clean_params["take_profit"]) if clean_params.get("take_profit") else None
            ptp_raw = (
                dict(clean_params["partial_take_profit"])
                if clean_params.get("partial_take_profit")
                else None
            )
            entry_side = str(entry.get("side", "")).upper()
            entry_type = str(entry.get("type", "")).upper()
            if entry_side not in {"BUY", "SELL"}:
                raise PlanValidationError("futures_bracket entry.side 必须是 BUY 或 SELL。")
            if not entry_type:
                raise PlanValidationError("futures_bracket 必须指定 entry.type。")
            if not sl.get("stopPrice") or float(sl["stopPrice"]) <= 0:
                raise PlanValidationError("futures_bracket 必须提供有效的止损触发价 stop_loss.stopPrice。")
            entry["symbol"] = sym
            entry["side"] = entry_side
            entry["type"] = entry_type
            if entry_type == "LIMIT" and "timeInForce" not in entry:
                entry["timeInForce"] = "GTX"
            pos_side = str(entry.get("positionSide") or clean_params.get("positionSide") or "").upper()
            if pos_side not in {"LONG", "SHORT"} and self._is_hedge_mode():
                pos_side = "LONG" if entry_side == "BUY" else "SHORT"
            if pos_side in {"LONG", "SHORT"}:
                entry["positionSide"] = pos_side
            closing_side = "SELL" if entry_side == "BUY" else "BUY"
            sl["symbol"] = sym
            sl["side"] = closing_side
            sl.setdefault("type", "STOP_MARKET")
            sl["closePosition"] = True
            sl.setdefault("workingType", "MARK_PRICE")
            if pos_side in {"LONG", "SHORT"}:
                sl["positionSide"] = pos_side
            clean_params["entry"] = entry
            clean_params["stop_loss"] = sl
            if tp is not None:
                if not tp.get("stopPrice") or float(tp["stopPrice"]) <= 0:
                    raise PlanValidationError("take_profit.stopPrice 必须大于 0。")
                tp["symbol"] = sym
                tp["side"] = closing_side
                tp.setdefault("type", "TAKE_PROFIT_MARKET")
                tp["closePosition"] = True
                tp.setdefault("workingType", "MARK_PRICE")
                if pos_side in {"LONG", "SHORT"}:
                    tp["positionSide"] = pos_side
                clean_params["take_profit"] = tp
            if entry.get("price") is not None and float(entry["price"]) > 0:
                entry_px = float(entry["price"])
                sl_px = float(sl["stopPrice"])
                if entry_side == "BUY":
                    if sl_px >= entry_px:
                        raise PlanValidationError(f"做多止损价 {sl_px} 必须低于入场价 {entry_px}。")
                    if tp is not None and float(tp["stopPrice"]) <= entry_px:
                        raise PlanValidationError(f"做多止盈价 {tp['stopPrice']} 必须高于入场价 {entry_px}。")
                else:
                    if sl_px <= entry_px:
                        raise PlanValidationError(f"做空止损价 {sl_px} 必须高于入场价 {entry_px}。")
                    if tp is not None and float(tp["stopPrice"]) >= entry_px:
                        raise PlanValidationError(f"做空止盈价 {tp['stopPrice']} 必须低于入场价 {entry_px}。")
            ptp_note = ""
            if ptp_raw is not None and ptp_raw.get("stopPrice") is not None:
                ptp_px = float(ptp_raw["stopPrice"])
                if ptp_px <= 0:
                    raise PlanValidationError("partial_take_profit.stopPrice 必须大于 0。")
                if entry.get("price") is not None and float(entry["price"]) > 0:
                    entry_px = float(entry["price"])
                    if entry_side == "BUY" and ptp_px <= entry_px:
                        raise PlanValidationError(f"做多第一锁盈 {ptp_px} 必须高于入场价 {entry_px}。")
                    if entry_side == "SELL" and ptp_px >= entry_px:
                        raise PlanValidationError(f"做空第一锁盈 {ptp_px} 必须低于入场价 {entry_px}。")
                if tp is not None:
                    tp_px = float(tp["stopPrice"])
                    if entry_side == "BUY" and ptp_px >= tp_px:
                        raise PlanValidationError(f"做多第一锁盈 {ptp_px} 必须低于终极止盈 {tp_px}。")
                    if entry_side == "SELL" and ptp_px <= tp_px:
                        raise PlanValidationError(f"做空第一锁盈 {ptp_px} 必须高于终极止盈 {tp_px}。")
                ratio = float(ptp_raw.get("ratio") or 0.5)
                entry_qty = float(entry.get("quantity") or 0)
                ptp_order, ptp_adj_note = self._build_partial_tp_order(
                    sym, closing_side, pos_side, entry_qty, ptp_px, ratio=ratio
                )
                if ptp_order is not None:
                    clean_params["partial_take_profit"] = ptp_order
                    actual_ratio = round(float(ptp_order["quantity"]) / entry_qty, 4) if entry_qty > 0 else ratio
                    clean_params["partial_tp_ratio"] = actual_ratio
                    ptp_note = (
                        f"；两段止盈：第一锁盈 {ptp_px} 平 {ptp_order['quantity']}"
                        f"（约{actual_ratio * 100:.1f}%）"
                    )
                    if ptp_adj_note:
                        risk_notes.append(ptp_adj_note)
                else:
                    clean_params.pop("partial_take_profit", None)
                    clean_params.pop("partial_tp_ratio", None)
                    if ptp_adj_note:
                        risk_notes.append(ptp_adj_note)
            raw_lev = clean_params.get("leverage")
            if raw_lev is None and self.settings.default_futures_leverage is not None:
                raw_lev = self.settings.default_futures_leverage
            lev_note = ""
            if raw_lev is not None:
                target_lev = max(1, min(self.settings.max_futures_leverage, int(raw_lev)))
                clean_params["leverage"] = target_lev
                lev_note = f"；下单前自动设杠杆 {target_lev}x"
            ps_note = f" [双向持仓:{pos_side}]" if pos_side in {"LONG", "SHORT"} else ""
            exp_val = clean_params.get("expire_hours")
            exp_note = f"（限价单超 {exp_val}h 未成交将自动撤单）" if exp_val else ""
            risk_notes.append(
                f"组合保护预案{ps_note}：开仓后将同步挂交易所硬止损 {sl['stopPrice']}"
                + (f" 与止盈 {tp['stopPrice']}" if tp else "")
                + ptp_note
                + lev_note
                + f"{exp_note}。"
            )

        est_notional = self._estimate_notional_usdt(
            action, market, sym, clean_params, estimated_notional_usdt
        )

        if action in {"spot_order", "futures_order", "futures_bracket", "internal_transfer"} and not is_risk_reducing:
            if est_notional is None:
                raise PlanValidationError(
                    "无法估算本笔操作名义价值（USDT），请显式传入价格或检查行情连接后重试。"
                )
            if est_notional > self.settings.max_single_order_usdt:
                raise PlanValidationError(
                    f"预估名义价值 {est_notional:.2f} USDT 超过单笔硬上限 "
                    f"MAX_SINGLE_ORDER_USDT={self.settings.max_single_order_usdt:.2f}。"
                )
            risk_notes.append(
                f"单笔金额护栏校验通过：{est_notional:.2f} <= {self.settings.max_single_order_usdt:.2f} USDT"
                f"（估算双边手续费：Maker 约 {est_notional * 0.0004:.3f}U / Taker 约 {est_notional * 0.001:.3f}U）。"
            )
        elif is_risk_reducing and action != "close_futures_position":
            risk_notes.append("减仓/撤单操作，已放行风险缩减指令。")

        br_ep: float | None = None
        br_sl: float | None = None
        auto_atr_abs: float | None = None
        do_macro_check = False
        if action == "futures_bracket" and not is_risk_reducing:
            entry_sub_br = clean_params.get("entry") or {}
            sl_sub_br = clean_params.get("stop_loss") or {}
            br_ep = entry_sub_br.get("price")
            if br_ep is None or float(br_ep) <= 0:
                br_ep = self._lookup_usdt_price("FUTURES", sym)
            br_sl = sl_sub_br.get("stopPrice")
            if clean_params.get("atr_1h_pct") is None:
                auto_atr_pct, auto_atr_abs = self._resolve_atr_1h_pct(sym, None, br_ep)
                if auto_atr_pct is not None:
                    clean_params["atr_1h_pct"] = auto_atr_pct
            else:
                _, auto_atr_abs = self._resolve_atr_1h_pct(sym, clean_params.get("atr_1h_pct"), br_ep)
            do_macro_check = bool(clean_params.pop("check_macro_structure", check_macro_structure))

        if autonomous and not is_risk_reducing and action in {"futures_bracket", "futures_order"}:
            if action != "futures_bracket":
                raise RiskGuardrailError("自主开仓必须使用 futures_bracket 强制绑定交易所硬止损。")
            entry_sub = clean_params.get("entry") or {}
            sl_sub = clean_params.get("stop_loss") or {}
            guard_info = self.check_autonomous_guardrails(
                symbol=sym,
                side=str(entry_sub.get("side", "")),
                entry_price=entry_sub.get("price"),
                stop_price=sl_sub.get("stopPrice"),
                quantity=entry_sub.get("quantity"),
                core_slot=bool(clean_params.get("core_slot")),
                leverage=clean_params.get("leverage"),
                pyramid_zero_risk=bool(clean_params.get("pyramid_zero_risk")),
                track=clean_params.get("track"),
                source=clean_params.get("source"),
                atr_1h_pct=clean_params.get("atr_1h_pct"),
                now_utc=clean_params.pop("now_utc", None),
                ai_realized_pnl_today=clean_params.pop("ai_realized_pnl_today", None),
            )
            clean_params["_autonomous"] = True
            if guard_info.get("pyramid_zero_risk"):
                slot_label = "零本金风险滚仓"
            elif guard_info.get("gold_slot"):
                slot_label = "黄金独立槽"
            elif guard_info.get("core_slot"):
                slot_label = "C轨独立底仓槽"
            else:
                slot_label = f"持仓 {guard_info['open_positions']}/{guard_info['max_positions']}"
            risk_notes.append(
                f"自主开仓护栏通过({guard_info['tier_limits']['tier']})：单笔含费风险 {guard_info['total_risk_usdt']:.2f}U <= {guard_info['max_risk_usdt']:.2f}U | "
                f"{slot_label} | 主题桶 {guard_info.get('bucket', '-')} | 今日净盈亏 {guard_info['daily']['net_total']:+.2f}U (> -{guard_info['daily_loss_limit_usdt']:.2f}U)。"
            )
            for gw in guard_info.get("warnings") or []:
                risk_notes.append(f"⚠️ {gw}")
            if guard_info.get("daily", {}).get("ai_soft_fuse"):
                risk_notes.append(
                    f"⚠️ AI 自主纯单今日净亏 {guard_info['daily'].get('ai_net_today')}U 已触及 -12% 软停机红灯，请谨慎评估是否暂停今日自主开仓。"
                )

        if action == "futures_bracket" and not is_risk_reducing and do_macro_check and br_ep and float(br_ep) > 0 and br_sl and float(br_sl) > 0:
            entry_sub_br = clean_params.get("entry") or {}
            tp_sub_br = clean_params.get("take_profit") or {}
            ptp_sub_br = clean_params.get("partial_take_profit") or {}
            live_mark_px = float(br_ep)
            try:
                _lm = self._lookup_usdt_price("FUTURES", sym)
                if _lm is not None and float(_lm) > 0:
                    live_mark_px = float(_lm)
            except Exception:
                pass
            try:
                struct_res = self.pre_trade_structure_check(
                    symbol=sym,
                    side=str(entry_sub_br.get("side", "")),
                    entry_price=float(br_ep),
                    stop_price=float(br_sl),
                    mark_price=live_mark_px,
                    tp1_price=float(ptp_sub_br["stopPrice"]) if ptp_sub_br.get("stopPrice") else None,
                    tp2_price=float(tp_sub_br["stopPrice"]) if tp_sub_br.get("stopPrice") else None,
                    atr_1h=auto_atr_abs,
                    horizon=str(clean_params.get("horizon") or "MID"),
                    autonomous=autonomous,
                )
            except Exception:
                struct_res = None
            if struct_res is not None:
                advisory = struct_res.get("structure_advisory") or {
                    "macro_regime": struct_res.get("macro_regime"),
                    "wall_type": struct_res.get("wall_type"),
                    "nearest_wall_price": struct_res.get("nearest_wall_price"),
                    "wall_inner_cap": struct_res.get("wall_inner_cap"),
                    "room_to_wall_r": struct_res.get("room_to_wall_r"),
                    "tp_or_be_outside_wall": struct_res.get("tp_or_be_outside_wall"),
                    "guardrail_blocks": list(struct_res.get("guardrail_blocks") or []),
                    "warnings": list(struct_res.get("warnings") or []),
                }
                clean_params["structure_advisory"] = advisory
                if struct_res.get("guardrail_blocks") or struct_res.get("warnings"):
                    plan_warnings = list(clean_params.get("warnings") or [])
                    for sw in struct_res.get("warnings") or []:
                        sw_str = str(sw)
                        if "MACRO_STRUCTURE_WARNING" in sw_str and not sw_str.startswith("🔴"):
                            sw_str = f"🔴 {sw_str}"
                        elif "SHELF_NEAR_WARNING" in sw_str and not sw_str.startswith("🟡"):
                            sw_str = f"🟡 {sw_str}"
                        if sw_str not in plan_warnings:
                            plan_warnings.append(sw_str)
                        risk_notes.append(sw_str)
                    clean_params["warnings"] = plan_warnings

        if not self.settings.allow_trading:
            risk_notes.append("当前 ALLOW_TRADING=false（预演锁定），授权执行前需在 .env 开启。")

        now = _utc_now()
        expires = now + timedelta(seconds=self.settings.plan_ttl_seconds)
        plan_id = f"plan_{now.strftime('%Y%m%d_%H%M%S')}_{uuid.uuid4().hex[:6]}"
        payload_hash = _compute_payload_hash(action, market, sym, clean_params)

        plan = ActionPlan(
            plan_id=plan_id,
            created_at=_to_iso(now),
            expires_at=_to_iso(expires),
            status="PENDING",
            action=action,
            market=market,
            symbol=sym,
            params=clean_params,
            estimated_notional_usdt=est_notional,
            risk_notes=risk_notes,
            payload_sha256=payload_hash,
        )

        self._upsert_plan(plan)
        self._append_audit("CREATED", plan, detail="预案已生成（只读预演，未发送写请求）")
        return plan

    def list_plans(self, status: str | None = None) -> list[ActionPlan]:
        plans = list(self._load_plans_map().values())
        if status:
            target = status.upper()
            plans = [p for p in plans if p.status == target]
        plans.sort(key=lambda p: p.created_at, reverse=True)
        return plans

    def get_plan(self, plan_id: str) -> ActionPlan:
        plans = self._load_plans_map()
        if plan_id not in plans:
            raise PlanNotFoundError(f"未找到预案: {plan_id}")
        return plans[plan_id]

    def cancel_plan(self, plan_id: str, reason: str = "用户取消") -> ActionPlan:
        with _PLANS_IO_LOCK:
            plans = self._load_plans_map()
            if plan_id not in plans:
                raise PlanNotFoundError(f"未找到预案: {plan_id}")
            plan = plans[plan_id]
            if plan.status != "PENDING":
                raise AuthorizationGateError(f"预案 {plan_id} 当前状态为 {plan.status}，无法取消。")
            plan.status = "CANCELLED"
            plan.error = reason
            plans[plan_id] = plan
            self._save_plans_map(plans)
        self._append_audit("CANCELLED", plan, detail=reason)
        return plan

    def execute_plan(
        self,
        plan_id: str,
        user_approval: str,
        skip_guardrail_recheck: bool = False,
    ) -> ActionPlan:
        plans = self._load_plans_map()
        if plan_id not in plans:
            raise PlanNotFoundError(f"未找到预案: {plan_id}")
        plan = plans[plan_id]

        approval_text = user_approval.strip()
        if not approval_text:
            self._append_audit("REJECTED", plan, detail="缺少口头授权记录")
            raise AuthorizationGateError("必须提供明确的口头授权记录（user_approval）才能执行。")

        if not self.settings.allow_trading:
            self._append_audit("REJECTED", plan, detail="ALLOW_TRADING=false")
            raise TradingDisabledError(
                "ALLOW_TRADING=false，当前处于只读/预演锁定模式，拒绝执行真实交易。"
            )

        if plan.status != "PENDING":
            self._append_audit("REJECTED", plan, detail=f"重放/非待执行状态拦截: {plan.status}")
            raise AuthorizationGateError(
                f"预案 {plan_id} 状态为 {plan.status}（仅 PENDING 可执行，禁止重放）。"
            )

        now = _utc_now()
        if now > _parse_iso(plan.expires_at):
            plan.status = "EXPIRED"
            plan.error = "预案已超过有效期，请重新生成预案。"
            self._upsert_plan(plan)
            self._append_audit("REJECTED", plan, detail="预案过期")
            raise AuthorizationGateError(f"预案 {plan_id} 已过期（expires_at={plan.expires_at}）。")

        recomputed_hash = _compute_payload_hash(
            plan.action, plan.market, plan.symbol, plan.params
        )
        if recomputed_hash != plan.payload_sha256:
            self._append_audit("REJECTED", plan, detail="SHA-256 载荷完整性校验失败（疑被篡改）")
            raise AuthorizationGateError(
                f"预案 {plan_id} 载荷 SHA-256 校验不匹配，疑似被篡改，已拒绝执行。"
            )

        token = ApprovalToken(
            plan_id=plan.plan_id,
            payload_sha256=plan.payload_sha256,
            user_approval=approval_text,
        )

        if (
            plan.params.get("_autonomous")
            and plan.action == "futures_bracket"
            and not skip_guardrail_recheck
        ):
            entry_sub = plan.params.get("entry") or {}
            sl_sub = plan.params.get("stop_loss") or {}
            self.check_autonomous_guardrails(
                symbol=plan.symbol,
                side=str(entry_sub.get("side", "")),
                entry_price=entry_sub.get("price"),
                stop_price=sl_sub.get("stopPrice"),
                quantity=entry_sub.get("quantity"),
                core_slot=bool(plan.params.get("core_slot")),
                leverage=plan.params.get("leverage"),
                pyramid_zero_risk=bool(plan.params.get("pyramid_zero_risk")),
                track=plan.params.get("track"),
                source=plan.params.get("source"),
                atr_1h_pct=plan.params.get("atr_1h_pct"),
            )

        plan.user_approval = approval_text
        plan.executed_at = _to_iso(now)

        try:
            resp = self._dispatch(plan, token)
            plan.status = "EXECUTED"
            plan.exchange_response = resp
            plan.error = None
            self._upsert_plan(plan)
            self._append_audit("EXECUTED", plan, detail="交易所执行成功")
            if plan.action == "futures_bracket" and plan.params.get("core_slot"):
                entry_sub = plan.params.get("entry") or {}
                ps = str(
                    entry_sub.get("positionSide")
                    or ("LONG" if str(entry_sub.get("side", "")).upper() == "BUY" else "SHORT")
                ).upper()
                self.register_core_slot(
                    plan.symbol,
                    ps,
                    int(plan.params.get("leverage") or 5),
                )
            self._record_journal_on_execute(plan)
            return plan
        except (BinanceApiError, AuthorizationGateError, TradingDisabledError, Exception) as exc:
            plan.status = "FAILED"
            plan.error = str(exc)
            self._upsert_plan(plan)
            self._append_audit("FAILED", plan, detail=str(exc))
            raise

    def _record_journal_on_execute(self, plan: ActionPlan) -> None:
        try:
            if isinstance(plan.exchange_response, dict) and plan.exchange_response.get("guard_required"):
                return
            store = BrainStore(self.settings)
            if plan.action == "futures_bracket":
                entry = plan.params.get("entry") or {}
                sl = plan.params.get("stop_loss") or {}
                tp = plan.params.get("take_profit") or {}
                store.add_journal_entry(
                    symbol=plan.symbol,
                    side=str(entry.get("side", "")),
                    entry_price=float(entry["price"]) if entry.get("price") else None,
                    stop_price=float(sl["stopPrice"]) if sl.get("stopPrice") else None,
                    target_price=float(tp["stopPrice"]) if tp.get("stopPrice") else None,
                    quantity=float(entry["quantity"]) if entry.get("quantity") else None,
                    notional_usdt=plan.estimated_notional_usdt,
                    thesis=str(plan.params.get("thesis") or ""),
                    counter_thesis=str(plan.params.get("counter_thesis") or ""),
                    plan_id=plan.plan_id,
                )
            elif plan.action == "futures_order" and plan.params.get("thesis"):
                store.add_journal_entry(
                    symbol=plan.symbol,
                    side=str(plan.params.get("side", "")),
                    entry_price=float(plan.params["price"]) if plan.params.get("price") else None,
                    quantity=float(plan.params["quantity"]) if plan.params.get("quantity") else None,
                    notional_usdt=plan.estimated_notional_usdt,
                    thesis=str(plan.params.get("thesis") or ""),
                    counter_thesis=str(plan.params.get("counter_thesis") or ""),
                    plan_id=plan.plan_id,
                )
        except Exception:
            pass

    def _resolve_plan_tag_meta(self, plan: ActionPlan) -> tuple[str, str]:
        p = plan.params
        src_raw = p.get("source")
        if src_raw:
            src = str(src_raw).strip().upper()
            if src in {"AI", "AI_AUTONOMOUS", "AUTO"}:
                src = "AI"
            elif src in {"UI", "COCKPIT"}:
                src = "UI"
            else:
                src = "UD"
        else:
            src = "AI" if p.get("_autonomous") else "UD"
        if is_gold_symbol(plan.symbol):
            trk = "G"
        elif p.get("core_slot"):
            trk = "C"
        elif p.get("track"):
            t0 = str(p.get("track")).strip().upper()[:1]
            trk = t0 if t0 in {"A", "B", "C", "G", "M"} else ("A" if src == "AI" else "M")
        else:
            trk = "A" if src == "AI" else "M"
        return src, trk

    def _inject_order_tag(
        self,
        order_dict: dict[str, Any],
        *,
        source: str,
        track: str,
        plan_id: str,
        suffix: str = "",
    ) -> tuple[dict[str, Any], str]:
        send = dict(order_dict)
        otype = str(send.get("type", "")).upper()
        is_cond = otype in CONDITIONAL_FUTURES_TYPES
        tag_id = build_client_order_id(source, track, plan_id, suffix=suffix)
        if is_cond:
            send.pop("newClientOrderId", None)
            send.setdefault("clientAlgoId", tag_id)
            tag_id = str(send["clientAlgoId"])
        else:
            send.pop("clientAlgoId", None)
            send.setdefault("newClientOrderId", tag_id)
            tag_id = str(send["newClientOrderId"])
        return send, tag_id

    def _dispatch(self, plan: ActionPlan, token: ApprovalToken) -> Any:
        p = plan.params
        action = plan.action
        tag_src, tag_trk = self._resolve_plan_tag_meta(plan)
        if action == "spot_order":
            return self.client.create_spot_order(p, token)
        if action == "futures_order":
            skip_keys = {
                "thesis",
                "counter_thesis",
                "_autonomous",
                "track",
                "source",
                "pyramid_zero_risk",
                "two_leg_exit",
            }
            entry_params = {k: v for k, v in p.items() if k not in skip_keys}
            send_params, cid = self._inject_order_tag(
                entry_params, source=tag_src, track=tag_trk, plan_id=plan.plan_id, suffix="ord"
            )
            resp = self.client.create_futures_order(send_params, token)
            if isinstance(resp, dict):
                self._try_record_order_tag(
                    symbol=plan.symbol,
                    order_id=resp.get("orderId") or resp.get("algoId"),
                    source=tag_src,
                    track=tag_trk,
                    plan_id=plan.plan_id,
                    client_order_id=cid,
                )
            return resp
        if action == "futures_bracket":
            lev_warnings: list[str] = []
            lev_resp: Any = None
            target_lev = p.get("leverage")
            if target_lev is not None and plan.symbol:
                lev_int = int(target_lev)
                try:
                    lev_resp = self.client.set_futures_leverage(plan.symbol, lev_int, token)
                except BinanceApiError as exc:
                    if lev_int > 20 and exc.code == -4028:
                        lev_warnings.append(
                            f"{plan.symbol} 不支持 {lev_int}x 杠杆 (code=-4028)，已自动尝试降档至 20x。"
                        )
                        try:
                            lev_resp = self.client.set_futures_leverage(plan.symbol, 20, token)
                        except Exception as exc2:
                            lev_warnings.append(
                                f"{plan.symbol} 降档设杠杆 20x 仍失败（继续尝试下单）: {exc2}"
                            )
                    else:
                        lev_warnings.append(f"{plan.symbol} 自动设杠杆 {lev_int}x 失败（继续尝试下单）: {exc}")
                except Exception as exc:
                    lev_warnings.append(f"{plan.symbol} 自动设杠杆 {lev_int}x 失败（继续尝试下单）: {exc}")
            entry_send, entry_cid = self._inject_order_tag(
                p["entry"], source=tag_src, track=tag_trk, plan_id=plan.plan_id, suffix="en"
            )
            entry_resp = self.client.create_futures_order(entry_send, token)
            if isinstance(entry_resp, dict):
                self._try_record_order_tag(
                    symbol=plan.symbol,
                    order_id=entry_resp.get("orderId"),
                    source=tag_src,
                    track=tag_trk,
                    plan_id=plan.plan_id,
                    client_order_id=entry_cid,
                )
            is_unfilled_limit = (
                str(p["entry"].get("type", "")).upper() == "LIMIT"
                and str(entry_resp.get("status", "")).upper() == "NEW"
                and float(entry_resp.get("executedQty", 0) or 0) == 0.0
            )
            if is_unfilled_limit:
                return {
                    "entry": entry_resp,
                    "leverage_set": lev_resp,
                    "stop_loss": None,
                    "take_profit": None,
                    "guard_required": True,
                    "guard_params": {
                        "symbol": plan.symbol,
                        "order_id": entry_resp.get("orderId"),
                        "side": p["entry"]["side"],
                        "position_side": p["entry"].get("positionSide"),
                        "sl": p["stop_loss"]["stopPrice"],
                        "tp": p["take_profit"]["stopPrice"] if p.get("take_profit") else None,
                        "partial_tp": p["partial_take_profit"]["stopPrice"]
                        if p.get("partial_take_profit")
                        else None,
                        "partial_tp_ratio": p.get("partial_tp_ratio", 0.5),
                        "expire_hours": p.get("expire_hours"),
                        "source": tag_src,
                        "track": tag_trk,
                        "two_leg_exit": bool(p.get("two_leg_exit")),
                    },
                    "warnings": [
                        *lev_warnings,
                        "限价主单已挂出待成交，需立即由 guard-order 守护进程在成交后 3 秒内自动补挂硬止损与止盈（超保质期未成交将自动撤单）。",
                    ],
                }
            warnings: list[str] = [*lev_warnings]
            try:
                sl_send, sl_cid = self._inject_order_tag(
                    p["stop_loss"], source=tag_src, track=tag_trk, plan_id=plan.plan_id, suffix="sl"
                )
                sl_resp = self.client.create_futures_order(sl_send, token)
                if isinstance(sl_resp, dict):
                    self._try_record_order_tag(
                        symbol=plan.symbol,
                        order_id=sl_resp.get("algoId") or sl_resp.get("orderId"),
                        source=tag_src,
                        track=tag_trk,
                        plan_id=plan.plan_id,
                        client_order_id=sl_cid,
                    )
            except Exception as exc:
                raise BinanceApiError(
                    0,
                    None,
                    f"开仓主单已提交 (orderId={entry_resp.get('orderId')})，但止损挂单失败，请立即手动挂止损: {exc}",
                    endpoint="/fapi/v1/order",
                ) from exc
            tp_resp: Any = None
            if p.get("take_profit"):
                try:
                    tp_send, tp_cid = self._inject_order_tag(
                        p["take_profit"], source=tag_src, track=tag_trk, plan_id=plan.plan_id, suffix="tp2"
                    )
                    tp_resp = self.client.create_futures_order(tp_send, token)
                    if isinstance(tp_resp, dict):
                        self._try_record_order_tag(
                            symbol=plan.symbol,
                            order_id=tp_resp.get("algoId") or tp_resp.get("orderId"),
                            source=tag_src,
                            track=tag_trk,
                            plan_id=plan.plan_id,
                            client_order_id=tp_cid,
                        )
                except Exception as exc:
                    warnings.append(f"止盈单挂单失败（主单与止损均已生效）: {exc}")
            ptp_resp: Any = None
            if p.get("partial_take_profit"):
                try:
                    ptp_send, ptp_cid = self._inject_order_tag(
                        p["partial_take_profit"], source=tag_src, track=tag_trk, plan_id=plan.plan_id, suffix="tp1"
                    )
                    ptp_resp = self.client.create_futures_order(ptp_send, token)
                    if isinstance(ptp_resp, dict):
                        self._try_record_order_tag(
                            symbol=plan.symbol,
                            order_id=ptp_resp.get("algoId") or ptp_resp.get("orderId"),
                            source=tag_src,
                            track=tag_trk,
                            plan_id=plan.plan_id,
                            client_order_id=ptp_cid,
                        )
                except Exception as exc:
                    warnings.append(f"第一锁盈半仓单挂单失败（主单与硬止损均已生效）: {exc}")
            return {
                "entry": entry_resp,
                "leverage_set": lev_resp,
                "stop_loss": sl_resp,
                "take_profit": tp_resp,
                "partial_take_profit": ptp_resp,
                "warnings": warnings,
            }
        if action == "close_futures_position":
            close_send, close_cid = self._inject_order_tag(
                p, source=tag_src, track=tag_trk, plan_id=plan.plan_id, suffix="cls"
            )
            resp = self.client.create_futures_order(close_send, token)
            if isinstance(resp, dict):
                self._try_record_order_tag(
                    symbol=plan.symbol,
                    order_id=resp.get("orderId"),
                    source=tag_src,
                    track=tag_trk,
                    plan_id=plan.plan_id,
                    client_order_id=close_cid,
                )
            return resp
        if action == "move_futures_stop_loss":
            cancelled: list[int] = []
            cancelled_algo: list[int] = []
            warnings: list[str] = []
            is_profit_ratchet = _is_truthy(p.get("is_profit_ratchet"))

            def _fresh_tagged_sl(base_order: dict[str, Any], suffix: str) -> tuple[dict[str, Any], str]:
                stripped = {
                    k: v for k, v in base_order.items() if k not in {"clientAlgoId", "newClientOrderId"}
                }
                return self._inject_order_tag(
                    stripped,
                    source=tag_src,
                    track=tag_trk,
                    plan_id=uuid.uuid4().hex[:8],
                    suffix=suffix,
                )

            def _cancel_old_stops() -> None:
                for oid in p.get("cancel_order_ids", []):
                    try:
                        self.client.cancel_futures_order(plan.symbol, int(oid), token)
                        cancelled.append(int(oid))
                    except Exception as exc:
                        warnings.append(f"新止损已挂出，但撤销旧止损 {oid} 失败: {exc}")
                for aid in p.get("cancel_algo_ids", []):
                    try:
                        self.client.cancel_futures_algo_order(plan.symbol, int(aid), token)
                        cancelled_algo.append(int(aid))
                    except Exception as exc:
                        warnings.append(f"新止损已挂出，但撤销旧条件单 {aid} 失败: {exc}")

            new_order, new_sl_cid = _fresh_tagged_sl(p["new_stop_order"], "msl")
            try:
                new_resp = self.client.create_futures_order(new_order, token)
                _cancel_old_stops()
            except Exception as exc:
                if is_profit_ratchet and _is_immediate_trigger_error(exc):
                    warnings.append(f"盈利移损遇 -2021 立即触发，已安全跳过并保留现有云端硬损: {exc}")
                    return {
                        "status": "SKIPPED_IMMEDIATE_TRIGGER",
                        "skipped": True,
                        "reason": str(exc),
                        "new_stop_loss": None,
                        "cancelled_order_ids": cancelled,
                        "cancelled_algo_ids": cancelled_algo,
                        "warnings": warnings,
                    }
                pos_qty = float(p.get("position_qty") or 0)
                if "-4130" not in str(exc) or not new_order.get("closePosition") or pos_qty <= 0:
                    raise
                bridge_base = {
                    k: v
                    for k, v in new_order.items()
                    if k not in {"closePosition", "clientAlgoId", "newClientOrderId"}
                }
                bridge_base["quantity"] = pos_qty
                if str(bridge_base.get("positionSide", "")).upper() not in {"LONG", "SHORT"}:
                    bridge_base["reduceOnly"] = True
                bridge_order, bridge_cid = _fresh_tagged_sl(bridge_base, "brg")
                try:
                    bridge_resp = self.client.create_futures_order(bridge_order, token)
                except Exception as bridge_create_exc:
                    if is_profit_ratchet and _is_immediate_trigger_error(bridge_create_exc):
                        warnings.append(
                            f"盈利移损桥接单遇 -2021 立即触发，已安全跳过并保留现有云端硬损: {bridge_create_exc}"
                        )
                        return {
                            "status": "SKIPPED_IMMEDIATE_TRIGGER",
                            "skipped": True,
                            "reason": str(bridge_create_exc),
                            "new_stop_loss": None,
                            "cancelled_order_ids": cancelled,
                            "cancelled_algo_ids": cancelled_algo,
                            "warnings": warnings,
                        }
                    raise
                _cancel_old_stops()
                final_order, new_sl_cid = _fresh_tagged_sl(new_order, "msl2")
                try:
                    new_resp = self.client.create_futures_order(final_order, token)
                except Exception as final_exc:
                    if is_profit_ratchet and _is_immediate_trigger_error(final_exc):
                        if isinstance(bridge_resp, dict):
                            self._try_record_order_tag(
                                symbol=plan.symbol,
                                order_id=bridge_resp.get("algoId") or bridge_resp.get("orderId"),
                                source=tag_src,
                                track=tag_trk,
                                plan_id=plan.plan_id,
                                client_order_id=bridge_cid,
                            )
                        warnings.append(
                            f"终态全平损遇 -2021，已保留临时桥接硬损保护仓位（严禁撤桥裸奔）: {final_exc}"
                        )
                        return {
                            "status": "SKIPPED_IMMEDIATE_TRIGGER",
                            "skipped": True,
                            "reason": str(final_exc),
                            "new_stop_loss": bridge_resp,
                            "cancelled_order_ids": cancelled,
                            "cancelled_algo_ids": cancelled_algo,
                            "warnings": warnings,
                        }
                    raise
                bridge_aid = bridge_resp.get("algoId")
                bridge_oid = bridge_resp.get("orderId")
                try:
                    if bridge_aid is not None:
                        self.client.cancel_futures_algo_order(plan.symbol, int(bridge_aid), token)
                    elif bridge_oid is not None:
                        self.client.cancel_futures_order(plan.symbol, int(bridge_oid), token)
                except Exception as bridge_exc:
                    warnings.append(f"新全平止损已生效，但清理临时桥接止损单失败: {bridge_exc}")
            if isinstance(new_resp, dict):
                self._try_record_order_tag(
                    symbol=plan.symbol,
                    order_id=new_resp.get("algoId") or new_resp.get("orderId"),
                    source=tag_src,
                    track=tag_trk,
                    plan_id=plan.plan_id,
                    client_order_id=new_sl_cid,
                )
            return {
                "status": "MOVED",
                "skipped": False,
                "new_stop_loss": new_resp,
                "cancelled_order_ids": cancelled,
                "cancelled_algo_ids": cancelled_algo,
                "warnings": warnings,
            }
        if action == "cancel_spot_order":
            return self.client.cancel_spot_order(plan.symbol, int(p["orderId"]), token)
        if action == "cancel_all_spot_orders":
            return self.client.cancel_all_spot_orders(plan.symbol, token)
        if action == "cancel_futures_order":
            oid = int(p["orderId"])
            if _is_truthy(p.get("is_algo")):
                return self.client.cancel_futures_algo_order(plan.symbol, oid, token)
            try:
                return self.client.cancel_futures_order(plan.symbol, oid, token)
            except BinanceApiError as exc:
                if exc.code in {-2011, -4120}:
                    return self.client.cancel_futures_algo_order(plan.symbol, oid, token)
                raise
        if action == "cancel_all_futures_orders":
            std_resp = self.client.cancel_all_futures_orders(plan.symbol, token)
            algo_resp: Any = None
            algo_err: str | None = None
            try:
                algo_resp = self.client.cancel_all_futures_algo_orders(plan.symbol, token)
            except BinanceApiError as exc:
                algo_err = str(exc)
            return {"standard": std_resp, "algo": algo_resp, "algo_error": algo_err}
        if action == "set_futures_leverage":
            return self.client.set_futures_leverage(plan.symbol, int(p["leverage"]), token)
        if action == "set_futures_margin_type":
            return self.client.set_futures_margin_type(plan.symbol, str(p["marginType"]), token)
        if action == "internal_transfer":
            return self.client.internal_transfer(
                str(p["type"]), str(p["asset"]), p["amount"], token
            )
        raise PlanValidationError(f"未知可执行动作: {action}")

    @staticmethod
    def _compute_breakeven_trail_cb(
        *,
        is_long: bool,
        activate_price: float,
        entry_price: float,
        be_sl: float | None = None,
        fee_buffer_bps: float = 12.0,
    ) -> float | None:
        """Compute per-coin callbackRate (%) so trailing stop starts right at breakeven when activated."""
        if activate_price <= 0:
            return None
        ref_be = be_sl
        if ref_be is None or ref_be <= 0:
            if entry_price <= 0:
                return None
            ref_be = (
                entry_price * (1.0 + fee_buffer_bps / 10000.0)
                if is_long
                else entry_price * (1.0 - fee_buffer_bps / 10000.0)
            )
        dist = (activate_price - ref_be) if is_long else (ref_be - activate_price)
        if dist <= 0:
            return None
        pct = dist / activate_price * 100.0
        return round(min(10.0, max(0.2, pct)), 1)

    def _build_split_trailing_orders(
        self,
        *,
        sym: str,
        closing_side: str,
        pos_side: str,
        hedge_mode: bool,
        total_qty: float,
        trail_activate: float,
        trail_cb: float,
        trail_cb2: float | None,
        tick_size: float | None,
        step_size: float | None,
        min_qty: float,
        min_notional: float,
        two_leg_exit: bool = False,
    ) -> list[tuple[str, dict[str, Any]]]:
        """Build split 50/50 (or single high-convexity 2-leg/fallback) TRAILING_STOP_MARKET orders."""
        cb1 = float(trail_cb)
        if cb1 < 0.1 or cb1 > 10.0:
            raise PlanValidationError(f"callbackRate {cb1} 超出币安允许范围 [0.1, 10.0]。")
        act_px = _round_to_tick(float(trail_activate), tick_size)
        cb2 = (
            round(min(10.0, max(cb1 + 0.3, cb1 * 1.35)), 1)
            if trail_cb2 is None
            else float(trail_cb2)
        )
        if cb2 < 0.1 or cb2 > 10.0:
            raise PlanValidationError(f"callbackRate2 {cb2} 超出币安允许范围 [0.1, 10.0]。")

        h1 = _floor_to_step(total_qty * 0.5, step_size)
        rem_dec = Decimal(str(total_qty)) - Decimal(str(h1))
        h2 = _floor_to_step(float(rem_dec), step_size)
        can_split_trail = (
            (not two_leg_exit)
            and h1 > 0
            and h2 > 0
            and h1 >= min_qty
            and h2 >= min_qty
            and (h1 * act_px) >= min_notional
            and (h2 * act_px) >= min_notional
        )
        tasks: list[tuple[str, dict[str, Any]]] = []
        pairs: tuple[tuple[str, float, float], ...] = (
            (("trail_1", h1, cb1), ("trail_2", h2, cb2))
            if can_split_trail
            else (("trail_full", total_qty, cb1),)
        )
        for label, q_val, cb_val in pairs:
            tr_order: dict[str, Any] = {
                "symbol": sym,
                "side": closing_side,
                "type": "TRAILING_STOP_MARKET",
                "quantity": q_val,
                "activatePrice": act_px,
                "callbackRate": cb_val,
                "workingType": "MARK_PRICE",
            }
            if hedge_mode:
                tr_order["positionSide"] = pos_side
            else:
                tr_order["reduceOnly"] = True
            tasks.append((label, tr_order))
        return tasks

    def guard_limit_order_sl_tp(
        self,
        symbol: str,
        order_id: int,
        side: Literal["BUY", "SELL"],
        stop_loss: float,
        take_profit: float | None,
        user_approval: str,
        position_side: str | None = None,
        poll_seconds: float = 3.0,
        max_hours: float = 12.0,
        expire_hours: float | None = None,
        partial_tp: float | None = None,
        partial_tp_ratio: float = 0.5,
        trail_activate: float | None = None,
        trail_cb: float | None = None,
        trail_cb2: float | None = None,
        be_trigger: float | None = None,
        be_sl: float | None = None,
        lock_trigger: float | None = None,
        lock_sl: float | None = None,
        auto_watch_be: bool = False,
        two_leg_exit: bool = False,
        atr_1h_pct: float | None = None,
        source: str = "AI",
        track: str = "A",
    ) -> dict[str, Any]:
        """Poll a pending limit order, attach SL/TP/Trailing concurrently on fill, and optionally hand off to guard-be."""
        if not self.settings.allow_trading:
            raise TradingDisabledError("ALLOW_TRADING=false，禁止执行实盘守护挂单。")
        approval_text = user_approval.strip()
        if not approval_text:
            raise AuthorizationGateError("guard_limit_order_sl_tp 必须提供口头授权说明。")

        sym = symbol.strip().upper()
        entry_side = side.strip().upper()
        if entry_side not in {"BUY", "SELL"}:
            raise PlanValidationError("side 必须是 BUY 或 SELL。")
        if stop_loss <= 0:
            raise PlanValidationError("stop_loss 必须大于 0。")
        if take_profit is not None and take_profit <= 0:
            raise PlanValidationError("take_profit 必须大于 0。")
        if partial_tp is not None and partial_tp <= 0:
            raise PlanValidationError("partial_tp 必须大于 0。")

        # Validate trailing invariants upfront (decoupled from be_trigger: never activate before TP1)
        eff_pre_trail_act = trail_activate if trail_activate is not None else partial_tp
        _validate_trailing_guardrails(
            symbol=sym,
            is_long=(entry_side == "BUY"),
            tp1=partial_tp,
            trail_activate=eff_pre_trail_act,
            trail_cb=trail_cb,
            trail_cb2=trail_cb2,
            data_dir=self.data_dir,
            atr_1h_pct=atr_1h_pct,
        )

        pos_side = (position_side or "").strip().upper()
        if pos_side not in {"LONG", "SHORT"} and self._is_hedge_mode():
            pos_side = "LONG" if entry_side == "BUY" else "SHORT"
        closing_side = "SELL" if entry_side == "BUY" else "BUY"

        plan_id = f"guard_{order_id}"
        hash_payload: dict[str, Any] = {
            "order_id": order_id,
            "side": entry_side,
            "position_side": pos_side or "BOTH",
            "stop_loss": stop_loss,
            "take_profit": take_profit,
            "expire_hours": expire_hours,
        }
        if partial_tp is not None:
            hash_payload["partial_tp"] = partial_tp
            hash_payload["partial_tp_ratio"] = partial_tp_ratio
        payload_hash = _compute_payload_hash(
            "guard_limit_order_sl_tp",
            "FUTURES",
            sym,
            hash_payload,
        )
        token = ApprovalToken(
            plan_id=plan_id,
            payload_sha256=payload_hash,
            user_approval=approval_text,
        )

        def _find_open_position() -> dict[str, Any] | None:
            for row in self.client.get_futures_positions(sym):
                if str(row.get("symbol", "")).upper() != sym:
                    continue
                amt = float(row.get("positionAmt", 0) or 0)
                if abs(amt) <= 1e-12:
                    continue
                row_ps = str(row.get("positionSide", "BOTH")).upper()
                if pos_side in {"LONG", "SHORT"} and row_ps != pos_side:
                    continue
                return row
            return None

        def _write_guard_audit(event: str, status_val: str, detail: str) -> None:
            try:
                self._ensure_data_dir()
                record = {
                    "timestamp_utc": _to_iso(_utc_now()),
                    "event": event,
                    "plan_id": plan_id,
                    "action": "guard_limit_order_sl_tp",
                    "market": "FUTURES",
                    "symbol": sym,
                    "status": status_val,
                    "user_approval": approval_text,
                    "detail": detail,
                }
                with self.audit_log_path.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps(record, ensure_ascii=False) + "\n")
            except Exception:
                pass

        def _record_guard_terminal(status: str, cancel_reason: str = "", **details: Any) -> None:
            """Best-effort ORDER_INTENT terminal writeback (never blocks or alters live protection)."""
            try:
                from .decision_store import DecisionStore, is_decision_cards_enabled
                from .state_store import default_state_store

                if is_decision_cards_enabled():
                    DecisionStore(default_state_store(self.data_dir)).update_order_intent_by_order_id(
                        symbol=sym,
                        order_id=int(order_id),
                        status=status,
                        cancel_reason=cancel_reason,
                        payload_update={"guard_terminal": status, **details},
                    )
            except Exception:
                pass

        def _attach_sl_tp(
            pos_row: dict[str, Any],
            sl_already_placed: bool = False,
            sl_resp_override: Any = None,
        ) -> dict[str, Any]:
            t_attach = time.perf_counter()
            has_sl = sl_already_placed
            has_full_tp = False
            has_partial_tp = False
            has_trailing = False
            existing_orders: list[dict[str, Any]] = []
            try:
                existing_orders.extend(self.client.get_futures_open_algo_orders(sym))
            except Exception:
                pass
            try:
                existing_orders.extend(self.client.get_futures_open_orders(sym))
            except Exception:
                pass

            for o in existing_orders:
                otype = str(o.get("orderType") or o.get("type") or "").upper()
                oside = str(o.get("side", "")).upper()
                ops = str(o.get("positionSide", "BOTH")).upper()
                if oside != closing_side:
                    continue
                if pos_side in {"LONG", "SHORT"} and ops != pos_side:
                    continue
                if otype in {"STOP_MARKET", "STOP"}:
                    has_sl = True
                elif otype in {"TAKE_PROFIT_MARKET", "TAKE_PROFIT"}:
                    if _is_truthy(o.get("closePosition")):
                        has_full_tp = True
                    else:
                        has_partial_tp = True
                elif otype == "TRAILING_STOP_MARKET":
                    has_trailing = True

            # Phase A: Place Hard SL strictly first
            sl_resp: Any = sl_resp_override
            if not has_sl:
                sl_params: dict[str, Any] = {
                    "symbol": sym,
                    "side": closing_side,
                    "type": "STOP_MARKET",
                    "stopPrice": stop_loss,
                    "closePosition": True,
                    "workingType": "MARK_PRICE",
                }
                if pos_side in {"LONG", "SHORT"}:
                    sl_params["positionSide"] = pos_side
                eff_trk = "G" if is_gold_symbol(sym) else track
                sl_send, sl_cid = self._inject_order_tag(
                    sl_params, source=source, track=eff_trk, plan_id=plan_id, suffix="sl"
                )
                sl_resp = self.client.create_futures_order(sl_send, token)
                if isinstance(sl_resp, dict):
                    self._try_record_order_tag(
                        symbol=sym,
                        order_id=sl_resp.get("algoId") or sl_resp.get("orderId"),
                        source=source,
                        track=eff_trk,
                        plan_id=plan_id,
                        client_order_id=sl_cid,
                    )

            # Phase B: Build TP2, TP1, and optional split Cloud Trailing and submit concurrently
            pos_qty = abs(float(pos_row.get("positionAmt", 0) or 0))
            phase_b_tasks: list[tuple[str, dict[str, Any]]] = []
            if take_profit is not None and not has_full_tp:
                tp_params: dict[str, Any] = {
                    "symbol": sym,
                    "side": closing_side,
                    "type": "TAKE_PROFIT_MARKET",
                    "stopPrice": take_profit,
                    "closePosition": True,
                    "workingType": "MARK_PRICE",
                }
                if pos_side in {"LONG", "SHORT"}:
                    tp_params["positionSide"] = pos_side
                phase_b_tasks.append(("take_profit", tp_params))

            attach_warnings: list[str] = []
            ptp_qty = 0.0
            if partial_tp is not None and not has_partial_tp:
                ptp_order, ptp_note = self._build_partial_tp_order(
                    sym, closing_side, pos_side, pos_qty, partial_tp, ratio=partial_tp_ratio
                )
                if ptp_note:
                    attach_warnings.append(ptp_note)
                if ptp_order is not None:
                    ptp_qty = float(ptp_order.get("quantity") or 0.0)
                    phase_b_tasks.append(("partial_take_profit", ptp_order))

            # Decoupled from be_trigger: trailing activation defaults to partial_tp (never before TP1)
            eff_trail_act = trail_activate if trail_activate is not None else partial_tp
            eff_trail_cb = trail_cb
            if eff_trail_cb is None and eff_trail_act is not None and auto_watch_be:
                eff_trail_cb = self._compute_breakeven_trail_cb(
                    is_long=(entry_side == "BUY"),
                    activate_price=float(eff_trail_act),
                    entry_price=float(pos_row.get("entryPrice") or 0),
                    be_sl=be_sl,
                )
            if eff_trail_act is not None and eff_trail_cb is not None and not has_trailing and pos_qty > 0:
                _validate_trailing_guardrails(
                    symbol=sym,
                    is_long=(entry_side == "BUY"),
                    tp1=partial_tp,
                    trail_activate=eff_trail_act,
                    trail_cb=eff_trail_cb,
                    trail_cb2=trail_cb2,
                    data_dir=self.data_dir,
                    atr_1h_pct=atr_1h_pct,
                )
                tick_size, step_size, min_qty, min_notional = self._lookup_futures_symbol_rules(sym)
                trail_qty = (
                    _floor_to_step(float(Decimal(str(pos_qty)) - Decimal(str(ptp_qty))), step_size)
                    if ptp_qty > 0
                    else pos_qty
                )
                if trail_qty > 0:
                    hedge_mode = pos_side in {"LONG", "SHORT"}
                    phase_b_tasks.extend(
                        self._build_split_trailing_orders(
                            sym=sym,
                            closing_side=closing_side,
                            pos_side=pos_side or ("LONG" if entry_side == "BUY" else "SHORT"),
                            hedge_mode=hedge_mode,
                            total_qty=trail_qty,
                            trail_activate=eff_trail_act,
                            trail_cb=eff_trail_cb,
                            trail_cb2=trail_cb2,
                            tick_size=tick_size,
                            step_size=step_size,
                            min_qty=min_qty,
                            min_notional=min_notional,
                            two_leg_exit=two_leg_exit,
                        )
                    )

            phase_b_results: dict[str, Any] = {}
            if phase_b_tasks:
                eff_trk = "G" if is_gold_symbol(sym) else track
                tagged_tasks: list[tuple[str, dict[str, Any], str]] = []
                used_suffixes: set[str] = set()
                for idx, (label, ord_dict) in enumerate(phase_b_tasks, start=1):
                    suf = _phase_b_tag_suffix(label, idx, used_suffixes)
                    ord_send, ord_cid = self._inject_order_tag(
                        ord_dict, source=source, track=eff_trk, plan_id=plan_id, suffix=suf
                    )
                    tagged_tasks.append((label, ord_send, ord_cid))
                with ThreadPoolExecutor(max_workers=min(4, len(tagged_tasks))) as pool:
                    fut_map = {
                        pool.submit(self.client.create_futures_order, ord_send, token): (label, ord_cid)
                        for label, ord_send, ord_cid in tagged_tasks
                    }
                    for fut, (label, ord_cid) in fut_map.items():
                        try:
                            res_obj = fut.result()
                            phase_b_results[label] = res_obj
                            if isinstance(res_obj, dict):
                                self._try_record_order_tag(
                                    symbol=sym,
                                    order_id=res_obj.get("algoId") or res_obj.get("orderId"),
                                    source=source,
                                    track=eff_trk,
                                    plan_id=plan_id,
                                    client_order_id=ord_cid,
                                )
                        except Exception:
                            pass

            tp_resp = phase_b_results.get("take_profit")
            ptp_resp = phase_b_results.get("partial_take_profit")

            try:
                qty = abs(float(pos_row.get("positionAmt", 0) or 0))
                entry_px = float(pos_row.get("entryPrice", 0) or 0)
                BrainStore(self.settings).add_journal_entry(
                    symbol=sym,
                    side=entry_side,
                    entry_price=entry_px if entry_px > 0 else None,
                    stop_price=stop_loss,
                    target_price=take_profit,
                    quantity=qty if qty > 0 else None,
                    thesis=f"限价单 {order_id} 成交，守护进程自动补挂 SL/TP",
                    plan_id=plan_id,
                )
            except Exception:
                pass

            _write_guard_audit(
                "GUARD_ATTACHED",
                "ATTACHED",
                f"limit={order_id} filled, SL={stop_loss}, TP1={partial_tp}(qty={ptp_qty}), TP={take_profit}, trails={[k for k in phase_b_results if k.startswith('trail_')]}, warnings={attach_warnings}",
            )
            _record_guard_terminal("FILLED", protection_status="ATTACHED")
            out: dict[str, Any] = {
                "status": "ATTACHED",
                "symbol": sym,
                "order_id": order_id,
                "stop_loss": sl_resp,
                "take_profit": tp_resp,
                "partial_take_profit": ptp_resp,
                "warnings": attach_warnings,
                "attach_elapsed_ms": round((time.perf_counter() - t_attach) * 1000, 1),
            }
            for tk in ("trail_1", "trail_2", "trail_full"):
                if tk in phase_b_results:
                    out[tk] = phase_b_results[tk]
            return out

        effective_hours = expire_hours if (expire_hours is not None and expire_hours > 0) else max_hours
        deadline = time.monotonic() + effective_hours * 3600.0
        guard_record = {
            "pid": os.getpid(),
            "order_id": order_id,
            "symbol": sym,
            "side": entry_side,
            "position_side": pos_side or "BOTH",
            "sl": stop_loss,
            "tp": take_profit,
            "partial_tp": partial_tp,
            "expire_hours": expire_hours,
            "started_at": _to_iso(_utc_now()),
            "log_path": str(self.data_dir / f"guard_{order_id}.log"),
        }
        register_active_guard(self.data_dir, order_id, guard_record)
        print(
            f"[{_to_iso(_utc_now())}] guard-order started PID={os.getpid()} {sym} #{order_id} "
            f"side={entry_side} posSide={pos_side or 'BOTH'} SL={stop_loss} TP1={partial_tp} TP={take_profit} expire_hours={expire_hours}",
            flush=True,
        )
        def _ensure_hard_sl_only() -> Any:
            existing_orders: list[dict[str, Any]] = []
            try:
                existing_orders.extend(self.client.get_futures_open_algo_orders(sym))
            except Exception:
                pass
            try:
                existing_orders.extend(self.client.get_futures_open_orders(sym))
            except Exception:
                pass
            for o in existing_orders:
                otype = str(o.get("orderType") or o.get("type") or "").upper()
                oside = str(o.get("side", "")).upper()
                ops = str(o.get("positionSide", "BOTH")).upper()
                if oside != closing_side:
                    continue
                if pos_side in {"LONG", "SHORT"} and ops != pos_side:
                    continue
                if otype in {"STOP_MARKET", "STOP"}:
                    return None
            sl_params: dict[str, Any] = {
                "symbol": sym,
                "side": closing_side,
                "type": "STOP_MARKET",
                "stopPrice": stop_loss,
                "closePosition": True,
                "workingType": "MARK_PRICE",
            }
            if pos_side in {"LONG", "SHORT"}:
                sl_params["positionSide"] = pos_side
            eff_trk = "G" if is_gold_symbol(sym) else track
            sl_send, sl_cid = self._inject_order_tag(
                sl_params, source=source, track=eff_trk, plan_id=plan_id, suffix="esl"
            )
            sl_early_resp = self.client.create_futures_order(sl_send, token)
            if isinstance(sl_early_resp, dict):
                self._try_record_order_tag(
                    symbol=sym,
                    order_id=sl_early_resp.get("algoId") or sl_early_resp.get("orderId"),
                    source=source,
                    track=eff_trk,
                    plan_id=plan_id,
                    client_order_id=sl_cid,
                )
            return sl_early_resp

        def _wait_for_full_fill(
            pos_row: dict[str, Any],
            wait_seconds: float = 10.0,
            already_open: bool | None = None,
        ) -> tuple[dict[str, Any], Any]:
            if already_open is None:
                try:
                    open_orders = self.client.get_futures_open_orders(sym)
                    still_open = any(int(o.get("orderId", 0) or 0) == order_id for o in open_orders)
                except BinanceApiError:
                    return pos_row, None
            else:
                still_open = bool(already_open)
            if not still_open:
                return pos_row, None
            # Zero naked exposure while waiting for remaining partial clips
            early_sl_resp: Any = None
            try:
                early_sl_resp = _ensure_hard_sl_only()
            except Exception:
                early_sl_resp = None
            wait_deadline = time.monotonic() + max(0.0, float(wait_seconds))
            latest_pos = pos_row
            while time.monotonic() < wait_deadline:
                time.sleep(0.5)
                try:
                    fresh_pos = _find_open_position()
                    if fresh_pos is not None:
                        latest_pos = fresh_pos
                    cur_open = self.client.get_futures_open_orders(sym)
                    if not any(int(o.get("orderId", 0) or 0) == order_id for o in cur_open):
                        refreshed = _find_open_position()
                        return (refreshed if refreshed is not None else latest_pos), early_sl_resp
                except BinanceApiError:
                    continue
            return latest_pos, early_sl_resp

        def _find_target_open_order() -> tuple[dict[str, Any] | None, bool]:
            """Return (order_dict, is_explicitly_unfilled) from openOrders."""
            open_orders = self.client.get_futures_open_orders(sym)
            for o in open_orders:
                if int(o.get("orderId", 0) or 0) == order_id:
                    exec_raw = o.get("executedQty")
                    ostatus = str(o.get("status") or "").upper()
                    unfilled = (
                        exec_raw is not None
                        and float(exec_raw or 0) <= 1e-12
                        and ostatus in {"", "NEW"}
                    )
                    return o, unfilled
            return None, False

        attached_res: dict[str, Any] | None = None
        try:
            while time.monotonic() < deadline:
                try:
                    target_order, explicitly_unfilled = _find_target_open_order()
                    if explicitly_unfilled:
                        # Order has 0 executedQty on exchange; ignore any pre-existing position on same symbol.
                        time.sleep(poll_seconds)
                        continue

                    pos_row = _find_open_position()
                    if pos_row is not None:
                        final_pos, early_sl = _wait_for_full_fill(
                            pos_row,
                            already_open=(target_order is not None),
                        )
                        attached_res = _attach_sl_tp(
                            final_pos,
                            sl_already_placed=(early_sl is not None),
                            sl_resp_override=early_sl,
                        )
                        break

                    if target_order is None:
                        pos_after = _find_open_position()
                        if pos_after is not None:
                            attached_res = _attach_sl_tp(pos_after)
                            break
                        _record_guard_terminal("CANCELED", cancel_reason="CLOSED_FLAT_NO_POSITION")
                        return {
                            "status": "ORDER_CLOSED_FLAT",
                            "symbol": sym,
                            "order_id": order_id,
                        }
                except BinanceApiError:
                    pass
                time.sleep(poll_seconds)

            if attached_res is None and expire_hours is not None and expire_hours > 0:
                skip_pre_attach = False
                try:
                    _, skip_pre_attach = _find_target_open_order()
                except BinanceApiError:
                    skip_pre_attach = False

                if not skip_pre_attach:
                    try:
                        pos_before = _find_open_position()
                        if pos_before is not None:
                            attached_res = _attach_sl_tp(pos_before)
                    except BinanceApiError:
                        pass

                if attached_res is None:
                    cancel_resp: Any = None
                    cancel_err: Exception | None = None
                    try:
                        cancel_resp = self.client.cancel_futures_order(sym, order_id, token)
                    except BinanceApiError as exc:
                        cancel_err = exc

                    cancel_exec_qty = (
                        float(cancel_resp.get("executedQty", 0) or 0)
                        if isinstance(cancel_resp, dict) and "executedQty" in cancel_resp
                        else None
                    )
                    if cancel_exec_qty is None or cancel_exec_qty > 1e-12:
                        try:
                            pos_after = _find_open_position()
                            if pos_after is not None:
                                attached_res = _attach_sl_tp(pos_after)
                        except BinanceApiError:
                            pass

                    if attached_res is None:
                        _write_guard_audit(
                            "GUARD_EXPIRED_CANCELLED",
                            "EXPIRED_CANCELLED",
                            f"limit={order_id} expired after {expire_hours}h without fill; cancel_err={cancel_err}",
                        )
                        _record_guard_terminal("CANCELED", cancel_reason="EXPIRED_CANCELLED", cancel_response=cancel_resp)
                        return {
                            "status": "EXPIRED_CANCELLED",
                            "symbol": sym,
                            "order_id": order_id,
                            "cancel_response": cancel_resp,
                            "cancel_error": str(cancel_err) if cancel_err else None,
                        }

            if attached_res is None:
                return {"status": "TIMEOUT", "symbol": sym, "order_id": order_id}
        finally:
            unregister_active_guard(self.data_dir, order_id, expected_pid=os.getpid())

        if auto_watch_be and (be_trigger is not None or lock_trigger is not None):
            print(json.dumps(attached_res, ensure_ascii=False, indent=2), flush=True)
            delegated = None
            if getattr(self.client, "_transport", None) is None:
                try:
                    from .guard_manager import delegate_guard_be_to_cockpit

                    delegated = delegate_guard_be_to_cockpit(
                        symbol=sym,
                        user_approval=approval_text,
                        be_trigger=be_trigger,
                        be_sl=be_sl,
                        lock_trigger=lock_trigger,
                        lock_sl=lock_sl,
                        position_side=pos_side or None,
                        poll_seconds=1.0,
                    )
                except Exception:
                    delegated = None
            if delegated is not None:
                attached_res["watch_be"] = delegated
                return attached_res
            watch_res = self.guard_position_breakeven(
                symbol=sym,
                user_approval=approval_text,
                be_trigger=be_trigger,
                be_sl=be_sl,
                lock_trigger=lock_trigger,
                lock_sl=lock_sl,
                position_side=pos_side or None,
                poll_seconds=1.0,
            )
            attached_res["watch_be"] = watch_res
        return attached_res

    def move_futures_stop_loss(
        self,
        symbol: str,
        stop_price: float | None = None,
        *,
        user_approval: str = "AI 动态退出引擎自动移损",
        position_side: str | None = None,
        breakeven: bool = False,
        fee_buffer_bps: float = 12.0,
        is_profit_ratchet: bool = False,
        source: str | None = None,
        track: str | None = None,
    ) -> dict[str, Any]:
        """Safely move futures hard stop-loss with zero naked window, unique clientAlgoId (-4116),
        and optional -2021 immediate-trigger immunity for profit ratchets."""
        params: dict[str, Any] = {
            "fee_buffer_bps": float(fee_buffer_bps),
            "is_profit_ratchet": bool(is_profit_ratchet),
        }
        if stop_price is not None:
            params["stopPrice"] = float(stop_price)
        if breakeven:
            params["breakeven"] = True
        if position_side:
            params["positionSide"] = str(position_side).strip().upper()
        if source:
            params["source"] = source
        if track:
            params["track"] = track

        try:
            plan = self.create_plan(
                action="move_futures_stop_loss",
                market="FUTURES",
                symbol=symbol,
                params=params,
            )
        except PlanValidationError as exc:
            if is_profit_ratchet and ("立刻市价触发" in str(exc) or _is_immediate_trigger_error(exc)):
                return {
                    "status": "SKIPPED_IMMEDIATE_TRIGGER",
                    "skipped": True,
                    "reason": str(exc),
                    "new_stop_loss": None,
                    "cancelled_order_ids": [],
                    "cancelled_algo_ids": [],
                    "warnings": [str(exc)],
                }
            raise

        executed = self.execute_plan(plan.plan_id, user_approval=user_approval)
        resp = dict(executed.exchange_response or {}) if isinstance(executed.exchange_response, dict) else {}
        resp.setdefault("status", "MOVED")
        resp.setdefault("skipped", False)
        resp["plan_id"] = executed.plan_id
        return resp

    def guard_position_breakeven(
        self,
        symbol: str,
        user_approval: str,
        be_trigger: float | None = None,
        be_sl: float | None = None,
        lock_trigger: float | None = None,
        lock_sl: float | None = None,
        position_side: str | None = None,
        fee_buffer_bps: float = 12.0,
        poll_seconds: float = 1.0,
        max_hours: float = 72.0,
        clean_orphans_on_close: bool = True,
        stop_event: threading.Event | None = None,
        hosted_by: str | None = None,
        guard_token: str | None = None,
        close_confirm_seconds: float = 1.5,
        trim_order_id: int | str | None = None,
        partial_filled_qty_threshold: float | None = None,
    ) -> dict[str, Any]:
        """Watch an open futures position every ~1s (0 AI tokens), move SL to breakeven/lock on spike or partial TP, and clean orphan orders on close."""
        if not self.settings.allow_trading:
            raise TradingDisabledError("ALLOW_TRADING=false，禁止执行实盘自动保本守护。")
        approval_text = user_approval.strip()
        if not approval_text:
            raise AuthorizationGateError("guard_position_breakeven 必须提供口头授权说明。")

        sym = symbol.strip().upper()
        req_ps = (position_side or "").strip().upper()
        if req_ps not in {"LONG", "SHORT"}:
            req_ps = ""

        def _find_open_position() -> dict[str, Any] | None:
            matched: list[dict[str, Any]] = []
            for row in self.client.get_futures_positions(sym):
                if str(row.get("symbol", "")).upper() != sym:
                    continue
                amt = float(row.get("positionAmt", 0) or 0)
                if abs(amt) <= 1e-12:
                    continue
                row_ps = str(row.get("positionSide", "BOTH")).upper()
                if req_ps and row_ps != req_ps:
                    continue
                matched.append(row)
            if not matched:
                return None
            if len(matched) > 1:
                raise PlanValidationError(f"{sym} 存在多个双向持仓，请指定 --position-side。")
            return matched[0]

        init_pos = _find_open_position()
        if init_pos is None:
            raise PlanValidationError(f"未找到 {sym} 活跃持仓，无法启动保本/锁盈守护。")

        init_amt = float(init_pos["positionAmt"])
        initial_qty = abs(init_amt)
        is_long = init_amt > 0
        pos_side = str(init_pos.get("positionSide", "BOTH")).upper()
        if pos_side not in {"LONG", "SHORT"}:
            pos_side = "LONG" if is_long else "SHORT"
        closing_side = "SELL" if is_long else "BUY"
        entry_px = float(init_pos.get("entryPrice") or 0)
        tick_size = self._lookup_futures_tick_size(sym)

        target_be_sl = be_sl
        if target_be_sl is None and be_trigger is not None and entry_px > 0:
            raw_be = (
                entry_px * (1.0 + fee_buffer_bps / 10000.0)
                if is_long
                else entry_px * (1.0 - fee_buffer_bps / 10000.0)
            )
            target_be_sl = _round_to_tick(raw_be, tick_size)

        if target_be_sl is not None and tick_size:
            target_be_sl = _round_to_tick(float(target_be_sl), tick_size)
        target_lock_sl = (
            _round_to_tick(float(lock_sl), tick_size)
            if lock_sl is not None and tick_size
            else lock_sl
        )

        be_done = be_trigger is None or target_be_sl is None
        lock_done = lock_trigger is None or target_lock_sl is None

        def _inspect_existing_stops() -> list[float]:
            stops: list[float] = []
            orders: list[dict[str, Any]] = []
            try:
                orders.extend(self.client.get_futures_open_algo_orders(sym))
            except Exception:
                pass
            try:
                orders.extend(self.client.get_futures_open_orders(sym))
            except Exception:
                pass
            for o in orders:
                otype = str(o.get("orderType") or o.get("type") or "").upper()
                oside = str(o.get("side", "")).upper()
                ops = str(o.get("positionSide", "BOTH")).upper()
                if otype not in {"STOP_MARKET", "STOP"} or oside != closing_side:
                    continue
                if pos_side in {"LONG", "SHORT"} and ops in {"LONG", "SHORT"} and ops != pos_side:
                    continue
                spx = float(o.get("triggerPrice") or o.get("stopPrice") or 0)
                if spx > 0:
                    stops.append(spx)
            return stops

        existing_stops = _inspect_existing_stops()
        if not be_done and target_be_sl is not None:
            if any((s >= target_be_sl) if is_long else (s <= target_be_sl) for s in existing_stops):
                be_done = True
        if not lock_done and target_lock_sl is not None:
            if any((s >= target_lock_sl) if is_long else (s <= target_lock_sl) for s in existing_stops):
                lock_done = True

        guard_key = f"be_{sym}_{pos_side}"
        log_path = self.data_dir / f"guard_be_{sym}.log"

        def _log_guard(msg: str) -> None:
            line = f"[{_to_iso(_utc_now())}] {msg}"
            try:
                self._ensure_data_dir()
                with log_path.open("a", encoding="utf-8") as fh:
                    fh.write(line + "\n")
            except Exception:
                pass
            try:
                print(line, flush=True)
            except Exception:
                pass

        def _stage_label() -> str:
            if lock_done and target_lock_sl is not None:
                return "LOCK_DONE_WATCHING"
            if be_done and target_be_sl is not None:
                return "BE_DONE_WATCHING"
            return "WATCHING_BE"

        guard_record: dict[str, Any] = {
            "guard_type": "guard_be",
            "pid": os.getpid(),
            "order_id": guard_key,
            "symbol": sym,
            "side": "BUY" if is_long else "SELL",
            "position_side": pos_side,
            "be_trigger": be_trigger,
            "be_sl": target_be_sl,
            "lock_trigger": lock_trigger,
            "lock_sl": target_lock_sl,
            "stage": _stage_label(),
            "started_at": _to_iso(_utc_now()),
            "log_path": str(log_path),
            "hosted_by": hosted_by or "local_process",
            "guard_token": guard_token or "",
        }
        register_active_guard(self.data_dir, guard_key, guard_record)

        def _write_be_audit(event: str, status_val: str, detail: str) -> None:
            try:
                self._ensure_data_dir()
                rec = {
                    "timestamp_utc": _to_iso(_utc_now()),
                    "event": event,
                    "plan_id": guard_key,
                    "action": "guard_position_breakeven",
                    "market": "FUTURES",
                    "symbol": sym,
                    "status": status_val,
                    "user_approval": approval_text,
                    "detail": detail,
                }
                with self.audit_log_path.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps(rec, ensure_ascii=False) + "\n")
            except Exception:
                pass

        def _move_sl_to(new_sl: float, tag: str) -> bool:
            try:
                res = self.move_futures_stop_loss(
                    symbol=sym,
                    stop_price=new_sl,
                    user_approval=f"{approval_text} ({tag})",
                    position_side=pos_side,
                    is_profit_ratchet=True,
                )
                if res.get("skipped"):
                    _log_guard(
                        f"guard-be {sym} {pos_side} {tag}: skipped (-2021 immediate trigger), keeping existing cloud SL"
                    )
                    return False
                plan_id_str = res.get("plan_id") or ""
                print(
                    f"[{_to_iso(_utc_now())}] guard-be {sym} {pos_side} {tag}: SL -> {new_sl} (plan={plan_id_str})",
                    flush=True,
                )
                _write_be_audit("GUARD_BE_MOVED_SL", tag, f"SL moved to {new_sl} via {plan_id_str}")
                return True
            except Exception as exc:
                print(
                    f"[{_to_iso(_utc_now())}] guard-be {sym} {pos_side} {tag} failed: {exc}",
                    flush=True,
                )
                return False

        def _clean_orphans() -> dict[str, Any]:
            cleaned_algo: list[int] = []
            cleaned_std: list[int] = []
            errors: list[str] = []
            token = ApprovalToken(
                plan_id=f"{guard_key}_cleanup",
                payload_sha256=_compute_payload_hash(
                    "guard_be_cleanup", "FUTURES", sym, {"position_side": pos_side}
                ),
                user_approval=f"{approval_text} (持仓归零自动清理孤儿单)",
            )
            cond_types = {
                "STOP_MARKET",
                "STOP",
                "TAKE_PROFIT_MARKET",
                "TAKE_PROFIT",
                "TRAILING_STOP_MARKET",
            }
            try:
                for o in self.client.get_futures_open_algo_orders(sym):
                    otype = str(o.get("orderType") or o.get("type") or "").upper()
                    oside = str(o.get("side", "")).upper()
                    ops = str(o.get("positionSide", "BOTH")).upper()
                    if otype not in cond_types or oside != closing_side:
                        continue
                    if pos_side in {"LONG", "SHORT"} and ops in {"LONG", "SHORT"} and ops != pos_side:
                        continue
                    aid = o.get("algoId") if o.get("algoId") is not None else o.get("orderId")
                    if aid is not None:
                        try:
                            self.client.cancel_futures_algo_order(sym, int(aid), token)
                            cleaned_algo.append(int(aid))
                        except Exception as exc:
                            errors.append(f"algo {aid}: {exc}")
            except Exception as exc:
                errors.append(f"fetch algo: {exc}")

            try:
                for o in self.client.get_futures_open_orders(sym):
                    otype = str(o.get("type") or "").upper()
                    oside = str(o.get("side", "")).upper()
                    ops = str(o.get("positionSide", "BOTH")).upper()
                    if otype not in cond_types or oside != closing_side:
                        continue
                    if pos_side in {"LONG", "SHORT"} and ops in {"LONG", "SHORT"} and ops != pos_side:
                        continue
                    oid = o.get("orderId")
                    if oid is not None:
                        try:
                            self.client.cancel_futures_order(sym, int(oid), token)
                            cleaned_std.append(int(oid))
                        except Exception as exc:
                            errors.append(f"order {oid}: {exc}")
            except Exception as exc:
                errors.append(f"fetch openOrders: {exc}")

            return {"cleaned_algo": cleaned_algo, "cleaned_std": cleaned_std, "errors": errors}

        _log_guard(
            f"guard-be started PID={os.getpid()} {sym} {pos_side} "
            f"qty={initial_qty} entry={entry_px} BE={be_trigger}->{target_be_sl} "
            f"LOCK={lock_trigger}->{target_lock_sl} stage={guard_record['stage']}"
        )

        started_at_ms = int(time.time() * 1000)
        poll_idx = 0
        consecutive_errors = 0
        trim_order_filled = False
        last_pos_row: dict[str, Any] = init_pos
        deadline = time.monotonic() + max_hours * 3600.0
        try:
            while time.monotonic() < deadline:
                loop_t0 = time.monotonic()
                poll_idx += 1
                try:
                    mark_px = 0.0
                    prem_ok = False
                    try:
                        prem = self.client.get_futures_premium_index(sym)
                        if isinstance(prem, list) and prem:
                            prem = prem[0]
                        if isinstance(prem, dict):
                            mark_px = float(prem.get("markPrice") or 0)
                            if mark_px > 0:
                                prem_ok = True
                    except Exception:
                        prem_ok = False

                    crossed_be = (
                        not be_done
                        and be_trigger is not None
                        and mark_px > 0
                        and ((mark_px >= be_trigger) if is_long else (mark_px <= be_trigger))
                    )
                    crossed_lock = (
                        not lock_done
                        and lock_trigger is not None
                        and mark_px > 0
                        and ((mark_px >= lock_trigger) if is_long else (mark_px <= lock_trigger))
                    )
                    need_pos_poll = (
                        poll_idx == 1
                        or poll_seconds >= 2.5
                        or (poll_idx % 3 == 0)
                        or not prem_ok
                        or crossed_be
                        or crossed_lock
                    )
                    if need_pos_poll:
                        pos_row = _find_open_position()
                        if pos_row is None:
                            # Double-confirm empty position after close_confirm_seconds to prevent false orphan wipes on transient API glitches
                            confirm_wait = max(0.0, float(close_confirm_seconds))
                            if confirm_wait > 0:
                                if stop_event is not None:
                                    if stop_event.wait(confirm_wait):
                                        return {
                                            "status": "STOPPED",
                                            "symbol": sym,
                                            "position_side": pos_side,
                                            "be_done": be_done,
                                            "lock_done": lock_done,
                                        }
                                else:
                                    time.sleep(confirm_wait)
                            recheck_pos = _find_open_position()
                            if recheck_pos is not None:
                                _log_guard(
                                    f"guard-be {sym} {pos_side} transient empty position ignored after {confirm_wait:.2f}s recheck; keeping guards intact"
                                )
                                pos_row = recheck_pos
                            else:
                                orphan_res = _clean_orphans() if clean_orphans_on_close else {}
                                _write_be_audit(
                                    "GUARD_BE_POSITION_CLOSED",
                                    "POSITION_CLOSED",
                                    f"position closed (double-confirmed); orphans={orphan_res}",
                                )
                                _log_guard(
                                    f"guard-be {sym} {pos_side} position closed (double-confirmed); cleaned={orphan_res}"
                                )
                                return {
                                    "status": "POSITION_CLOSED",
                                    "symbol": sym,
                                    "position_side": pos_side,
                                    "be_done": be_done,
                                    "lock_done": lock_done,
                                    "orphans_cleaned": orphan_res,
                                }
                        last_pos_row = pos_row
                        if mark_px <= 0:
                            mark_px = float(pos_row.get("markPrice") or 0)
                    else:
                        pos_row = last_pos_row

                    cur_qty = abs(float(pos_row.get("positionAmt", 0) or 0))
                    spike_high = mark_px
                    spike_low = mark_px
                    need_kline_poll = poll_idx == 1 or poll_seconds >= 2.5 or (poll_idx % 5 == 0)
                    if need_kline_poll:
                        try:
                            klines = self.client.get_futures_klines(sym, "1m", 2)
                            if isinstance(klines, list) and klines:
                                fresh = [
                                    k
                                    for k in klines
                                    if isinstance(k, list)
                                    and len(k) >= 4
                                    and not (len(k) >= 7 and int(k[6]) < started_at_ms)
                                ]
                                highs = [float(k[2]) for k in fresh]
                                lows = [float(k[3]) for k in fresh]
                                if highs:
                                    spike_high = max([mark_px, *highs]) if mark_px > 0 else max(highs)
                                if lows:
                                    spike_low = min([mark_px, *lows]) if mark_px > 0 else min(lows)
                        except Exception:
                            pass

                    # Deprecated hardcoded `cur_qty <= initial_qty * 0.72` magic number:
                    # Only trigger partial-fill BE linkage on explicit `trim_order_id` FILLED
                    # or explicit `partial_filled_qty_threshold`; default strictly uses `be_trigger`.
                    hit_partial = False
                    if partial_filled_qty_threshold is not None and float(partial_filled_qty_threshold) > 0:
                        hit_partial = cur_qty <= float(partial_filled_qty_threshold) + 1e-12
                    if (not hit_partial) and (not be_done) and trim_order_id is not None and str(trim_order_id).strip():
                        if trim_order_filled:
                            hit_partial = True
                        elif need_pos_poll or cur_qty < initial_qty - 1e-9:
                            try:
                                t_oid = int(trim_order_id)
                                t_info = self.client.get_futures_order(sym, t_oid)
                                if isinstance(t_info, dict) and str(t_info.get("status", "")).upper() == "FILLED":
                                    trim_order_filled = True
                                    hit_partial = True
                            except Exception:
                                pass

                    if not lock_done and target_lock_sl is not None:
                        hit_lock_price = lock_trigger is not None and (
                            (spike_high >= lock_trigger)
                            if is_long
                            else (spike_low > 0 and spike_low <= lock_trigger)
                        )
                        safe_side_lock = (
                            (mark_px > target_lock_sl)
                            if is_long
                            else (mark_px > 0 and mark_px < target_lock_sl)
                        )
                        if hit_lock_price and safe_side_lock:
                            if _move_sl_to(target_lock_sl, "LOCK_PROFIT"):
                                be_done = True
                                lock_done = True
                                guard_record["stage"] = _stage_label()
                                register_active_guard(self.data_dir, guard_key, guard_record)

                    if not be_done and be_trigger is not None and target_be_sl is not None:
                        hit_be_price = (
                            (spike_high >= be_trigger)
                            if is_long
                            else (spike_low > 0 and spike_low <= be_trigger)
                        )
                        safe_side_be = (
                            (mark_px > target_be_sl)
                            if is_long
                            else (mark_px > 0 and mark_px < target_be_sl)
                        )
                        if (hit_be_price or hit_partial) and safe_side_be:
                            if _move_sl_to(target_be_sl, "BREAKEVEN"):
                                be_done = True
                                guard_record["stage"] = _stage_label()
                                register_active_guard(self.data_dir, guard_key, guard_record)

                    consecutive_errors = 0
                    if poll_idx % 30 == 0:
                        guard_record["last_poll_at"] = _to_iso(_utc_now())
                        guard_record["last_error"] = ""
                        register_active_guard(self.data_dir, guard_key, guard_record)

                except Exception as loop_exc:
                    consecutive_errors += 1
                    err_txt = f"{type(loop_exc).__name__}: {loop_exc}"
                    guard_record["last_error"] = err_txt
                    guard_record["last_poll_at"] = _to_iso(_utc_now())
                    register_active_guard(self.data_dir, guard_key, guard_record)
                    _log_guard(
                        f"guard-be {sym} {pos_side} loop warning (#{consecutive_errors}): {err_txt}"
                    )
                    if consecutive_errors >= 5 and hasattr(self.client, "reset_http"):
                        try:
                            self.client.reset_http()
                            _log_guard(f"guard-be {sym} {pos_side} reset httpx client after {consecutive_errors} errors")
                        except Exception:
                            pass
                        consecutive_errors = 0
                if stop_event is not None and stop_event.is_set():
                    return {
                        "status": "STOPPED",
                        "symbol": sym,
                        "position_side": pos_side,
                        "be_done": be_done,
                        "lock_done": lock_done,
                    }
                if poll_seconds > 0.2:
                    sleep_for = max(0.2, poll_seconds - (time.monotonic() - loop_t0))
                else:
                    sleep_for = poll_seconds
                if stop_event is not None:
                    if stop_event.wait(sleep_for):
                        return {
                            "status": "STOPPED",
                            "symbol": sym,
                            "position_side": pos_side,
                            "be_done": be_done,
                            "lock_done": lock_done,
                        }
                else:
                    time.sleep(sleep_for)

            return {
                "status": "TIMEOUT",
                "symbol": sym,
                "position_side": pos_side,
                "be_done": be_done,
                "lock_done": lock_done,
            }
        finally:
            unregister_active_guard(
                self.data_dir,
                guard_key,
                expected_pid=os.getpid(),
                expected_token=guard_token if guard_token else None,
            )

    def protect_position(
        self,
        symbol: str,
        stop_loss: float,
        user_approval: str,
        tp1: float | None = None,
        tp2: float | None = None,
        tp1_ratio: float = 0.5,
        trail_activate: float | None = None,
        trail_cb: float | None = None,
        trail_cb2: float | None = None,
        position_side: str | None = None,
        replace_sl: bool = False,
        skip_hard_sl: bool = False,
        be_sl: float | None = None,
        fee_buffer_bps: float = 12.0,
        two_leg_exit: bool = False,
        atr_1h_pct: float | None = None,
        source: str = "AI",
        track: str = "A",
        allow_trailing_fallback: bool = False,
        allow_cloud_trailing: bool = True,
    ) -> dict[str, Any]:
        """Fast single-process protection: place Hard SL first, then fan out TP1/TP2/trailing in parallel.

        When allow_trailing_fallback=True (used by automated OCO/WS post-fill handlers),
        Phase A Hard SL and Phase B TP1/TP2 are strictly decoupled from optional trailing validation
        so a malformed trailing parameter can NEVER abort hard stop-loss placement or leave a naked position.
        """
        if not self.settings.allow_trading:
            raise TradingDisabledError("ALLOW_TRADING=false，禁止执行实盘保护单。")
        approval_text = user_approval.strip()
        if not approval_text:
            raise AuthorizationGateError("protect_position 必须提供口头授权说明。")
        if stop_loss <= 0:
            raise PlanValidationError("stop_loss 必须大于 0。")

        t0 = time.perf_counter()
        sym = symbol.strip().upper()
        req_ps = (position_side or "").strip().upper()
        if req_ps not in {"LONG", "SHORT"}:
            req_ps = ""

        matched: list[dict[str, Any]] = []
        for row in self.client.get_futures_positions(sym):
            if str(row.get("symbol", "")).upper() != sym:
                continue
            amt = float(row.get("positionAmt", 0) or 0)
            if abs(amt) <= 1e-12:
                continue
            row_ps = str(row.get("positionSide", "BOTH")).upper()
            if req_ps and row_ps != req_ps:
                continue
            matched.append(row)

        if not matched:
            raise PlanValidationError(f"未找到 {sym} 的活跃合约持仓，无法挂保护单。")
        if len(matched) > 1:
            raise PlanValidationError(f"{sym} 存在多个双向持仓，请指定 --position-side。")

        pos_row = matched[0]
        amt = float(pos_row["positionAmt"])
        total_qty = abs(amt)
        is_long = amt > 0
        raw_ps = str(pos_row.get("positionSide", "BOTH")).upper()
        hedge_mode = raw_ps in {"LONG", "SHORT"}
        pos_side = raw_ps if hedge_mode else ("LONG" if is_long else "SHORT")
        closing_side = "SELL" if is_long else "BUY"
        entry_px = float(pos_row.get("entryPrice") or 0)
        mark_px = float(pos_row.get("markPrice") or 0)

        tick_size, step_size, min_qty, min_notional = self._lookup_futures_symbol_rules(sym)
        sl_px = _round_to_tick(float(stop_loss), tick_size)
        if mark_px > 0:
            if is_long and sl_px >= mark_px:
                raise PlanValidationError(
                    f"做多硬止损 {sl_px} 必须低于当前标记价 {mark_px}，否则会立刻市价触发。"
                )
            if not is_long and sl_px <= mark_px:
                raise PlanValidationError(
                    f"做空硬止损 {sl_px} 必须高于当前标记价 {mark_px}，否则会立刻市价触发。"
                )

        # Enforce trailing invariants upfront only when cloud trailing is enabled;
        # automated fill handlers (allow_trailing_fallback=True) ALWAYS arm Phase A Hard SL first,
        # and M2_Champ local exit mode (allow_cloud_trailing=False) unconditionally skips all cloud TRAILING_STOP_MARKET.
        eff_pre_cb = None
        trailing_valid = False
        trailing_validation_warning: str | None = None
        if allow_cloud_trailing:
            eff_pre_cb = trail_cb
            if eff_pre_cb is None and trail_activate is not None:
                eff_pre_cb = self._compute_breakeven_trail_cb(
                    is_long=is_long,
                    activate_price=float(trail_activate),
                    entry_price=entry_px,
                    be_sl=be_sl,
                    fee_buffer_bps=fee_buffer_bps,
                )
            trailing_valid = True
            if not allow_trailing_fallback:
                _validate_trailing_guardrails(
                    symbol=sym,
                    is_long=is_long,
                    tp1=tp1,
                    trail_activate=trail_activate,
                    trail_cb=eff_pre_cb,
                    trail_cb2=trail_cb2,
                    data_dir=self.data_dir,
                    atr_1h_pct=atr_1h_pct,
                )
            else:
                try:
                    _validate_trailing_guardrails(
                        symbol=sym,
                        is_long=is_long,
                        tp1=tp1,
                        trail_activate=trail_activate,
                        trail_cb=eff_pre_cb,
                        trail_cb2=trail_cb2,
                        data_dir=self.data_dir,
                        atr_1h_pct=atr_1h_pct,
                    )
                except PlanValidationError as exc:
                    trailing_valid = False
                    trailing_validation_warning = (
                        f"追踪单参数未通过护栏，已安全跳过追踪单并保留云端硬损/TP1/TP2（防裸奔解耦）: {exc}"
                    )

        protect_id = f"protect_{sym}_{int(time.time())}"
        payload_dict = {
            "symbol": sym,
            "positionSide": pos_side,
            "sl": sl_px,
            "tp1": tp1,
            "tp2": tp2,
            "trail_activate": trail_activate if allow_cloud_trailing else None,
            "trail_cb": trail_cb if allow_cloud_trailing else None,
        }
        token = ApprovalToken(
            plan_id=protect_id,
            payload_sha256=_compute_payload_hash("protect_position", "FUTURES", sym, payload_dict),
            user_approval=approval_text,
        )

        results: dict[str, Any] = {}
        warnings: list[str] = []

        # Phase A: Place Hard SL strictly first to eliminate naked exposure ASAP
        if skip_hard_sl:
            results["hard_sl"] = {"status": "SKIPPED_ALREADY_ARMED"}
        elif replace_sl:
            move_plan = self.create_plan(
                action="move_futures_stop_loss",
                market="FUTURES",
                symbol=sym,
                params={"stopPrice": sl_px, "positionSide": pos_side},
            )
            exec_move = self.execute_plan(move_plan.plan_id, user_approval=f"{approval_text} (Hard SL)")
            results["hard_sl"] = exec_move.exchange_response
        else:
            sl_order: dict[str, Any] = {
                "symbol": sym,
                "side": closing_side,
                "type": "STOP_MARKET",
                "stopPrice": sl_px,
                "closePosition": True,
                "workingType": "MARK_PRICE",
            }
            if hedge_mode:
                sl_order["positionSide"] = pos_side
            eff_trk = "G" if is_gold_symbol(sym) else track
            sl_send, sl_cid = self._inject_order_tag(
                sl_order, source=source, track=eff_trk, plan_id=protect_id, suffix="sl"
            )
            results["hard_sl"] = self.client.create_futures_order(sl_send, token)
            if isinstance(results["hard_sl"], dict):
                self._try_record_order_tag(
                    symbol=sym,
                    order_id=results["hard_sl"].get("algoId") or results["hard_sl"].get("orderId"),
                    source=source,
                    track=eff_trk,
                    plan_id=protect_id,
                    client_order_id=sl_cid,
                )

        sl_elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)

        # Phase B: Build remaining risk-reducing orders and submit concurrently over shared client
        phase_b_tasks: list[tuple[str, dict[str, Any]]] = []

        if tp2 is not None:
            if tp2 <= 0:
                raise PlanValidationError("tp2 必须大于 0。")
            tp2_px = _round_to_tick(float(tp2), tick_size)
            tp2_order: dict[str, Any] = {
                "symbol": sym,
                "side": closing_side,
                "type": "TAKE_PROFIT_MARKET",
                "stopPrice": tp2_px,
                "closePosition": True,
                "workingType": "MARK_PRICE",
            }
            if hedge_mode:
                tp2_order["positionSide"] = pos_side
            phase_b_tasks.append(("tp2", tp2_order))

        tp1_qty = 0.0
        if tp1 is not None:
            if tp1 <= 0:
                raise PlanValidationError("tp1 必须大于 0。")
            tp1_px = _round_to_tick(float(tp1), tick_size)
            resolved_tp1_qty, tp1_note = _resolve_partial_tp_qty(
                total_qty=total_qty,
                trigger_price=tp1_px,
                ratio=tp1_ratio,
                step_size=step_size,
                min_qty=min_qty,
                min_notional=min_notional,
            )
            if tp1_note:
                warnings.append(tp1_note)
            if resolved_tp1_qty > 0:
                tp1_qty = resolved_tp1_qty
                tp1_order: dict[str, Any] = {
                    "symbol": sym,
                    "side": closing_side,
                    "type": "TAKE_PROFIT_MARKET",
                    "quantity": resolved_tp1_qty,
                    "stopPrice": tp1_px,
                    "workingType": "MARK_PRICE",
                }
                if hedge_mode:
                    tp1_order["positionSide"] = pos_side
                else:
                    tp1_order["reduceOnly"] = True
                phase_b_tasks.append(("tp1", tp1_order))

        eff_trail_cb = None
        if allow_cloud_trailing:
            eff_trail_cb = trail_cb
            if eff_trail_cb is None and trail_activate is not None:
                eff_trail_cb = self._compute_breakeven_trail_cb(
                    is_long=is_long,
                    activate_price=float(trail_activate),
                    entry_price=entry_px,
                    be_sl=be_sl,
                    fee_buffer_bps=fee_buffer_bps,
                )

        if trailing_validation_warning:
            warnings.append(trailing_validation_warning)
        if allow_cloud_trailing and trailing_valid and trail_activate is not None and eff_trail_cb is not None:
            trail_qty = (
                _floor_to_step(float(Decimal(str(total_qty)) - Decimal(str(tp1_qty))), step_size)
                if tp1_qty > 0
                else total_qty
            )
            if trail_qty > 0:
                phase_b_tasks.extend(
                    self._build_split_trailing_orders(
                        sym=sym,
                        closing_side=closing_side,
                        pos_side=pos_side,
                        hedge_mode=hedge_mode,
                        total_qty=trail_qty,
                        trail_activate=trail_activate,
                        trail_cb=eff_trail_cb,
                        trail_cb2=trail_cb2,
                        tick_size=tick_size,
                        step_size=step_size,
                        min_qty=min_qty,
                        min_notional=min_notional,
                        two_leg_exit=two_leg_exit,
                    )
                )

        if phase_b_tasks:
            eff_trk = "G" if is_gold_symbol(sym) else track
            tagged_b: list[tuple[str, dict[str, Any], str]] = []
            used_suffixes_b: set[str] = set()
            for idx, (label, ord_dict) in enumerate(phase_b_tasks, start=1):
                suf = _phase_b_tag_suffix(label, idx, used_suffixes_b)
                ord_send, ord_cid = self._inject_order_tag(
                    ord_dict, source=source, track=eff_trk, plan_id=protect_id, suffix=suf
                )
                tagged_b.append((label, ord_send, ord_cid))
            workers = min(4, len(tagged_b))
            with ThreadPoolExecutor(max_workers=workers) as pool:
                fut_map = {
                    pool.submit(self.client.create_futures_order, ord_send, token): (label, ord_cid)
                    for label, ord_send, ord_cid in tagged_b
                }
                for fut, (label, ord_cid) in fut_map.items():
                    try:
                        res_obj = fut.result()
                        results[label] = res_obj
                        if isinstance(res_obj, dict):
                            self._try_record_order_tag(
                                symbol=sym,
                                order_id=res_obj.get("algoId") or res_obj.get("orderId"),
                                source=source,
                                track=eff_trk,
                                plan_id=protect_id,
                                client_order_id=ord_cid,
                            )
                    except Exception as exc:
                        warnings.append(f"{label} 下单失败: {exc}")

        total_elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)
        try:
            self._ensure_data_dir()
            audit_rec = {
                "timestamp_utc": _to_iso(_utc_now()),
                "event": "PROTECT_POSITION",
                "plan_id": protect_id,
                "action": "protect_position",
                "market": "FUTURES",
                "symbol": sym,
                "status": "EXECUTED",
                "estimated_notional_usdt": round(total_qty * mark_px, 4) if mark_px > 0 else None,
                "user_approval": approval_text,
                "detail": f"sl_ms={sl_elapsed_ms} total_ms={total_elapsed_ms} orders={list(results.keys())}",
            }
            with self.audit_log_path.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps(audit_rec, ensure_ascii=False) + "\n")
        except Exception:
            pass

        out_protect = {
            "status": "PROTECTED",
            "symbol": sym,
            "position_side": pos_side,
            "quantity": total_qty,
            "entry_price": entry_px,
            "sl_elapsed_ms": sl_elapsed_ms,
            "total_elapsed_ms": total_elapsed_ms,
            "orders": results,
            "warnings": warnings,
        }
        # Post-facto audit event for emergency protection (never delays or blocks protection)
        try:
            self.check_v8_decision_card_gate(
                action_category="ATTACH_PROTECTION",
                symbol=sym,
                card_id=None,
            )
        except Exception:
            pass
        return out_protect

    def quick_cancel(
        self,
        symbol: str,
        order_id: int,
        user_approval: str,
        *,
        is_algo: bool = False,
        clear_annotation: bool = False,
    ) -> dict[str, Any]:
        """One-shot audited cancellation + guard registry cleanup + optional cockpit annotation clear."""
        t0 = time.perf_counter()
        sym = symbol.strip().upper()
        oid = int(order_id)
        plan = self.create_plan(
            action="cancel_futures_order",
            market="FUTURES",
            symbol=sym,
            params={"orderId": oid, "is_algo": bool(is_algo)},
        )
        executed = self.execute_plan(plan.plan_id, user_approval=user_approval)
        unregister_active_guard(self.data_dir, oid)
        if not is_algo:
            try:
                from .decision_store import DecisionStore, is_decision_cards_enabled
                from .state_store import default_state_store

                if is_decision_cards_enabled():
                    DecisionStore(default_state_store(self.data_dir)).update_order_intent_by_order_id(
                        symbol=sym,
                        order_id=oid,
                        status="CANCELED",
                        cancel_reason=str(user_approval or "MANUAL_CANCEL").strip()[:120],
                        payload_update={"canceled_via": "quick_cancel", "cancel_plan_id": executed.plan_id},
                    )
            except Exception:
                pass
        cleared_annotations = (
            AnnotationStore(self.settings).clear_annotations(sym) if clear_annotation else 0
        )
        return {
            "status": "CANCELLED",
            "symbol": sym,
            "order_id": oid,
            "plan_id": executed.plan_id,
            "cleared_annotations": cleared_annotations,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
            "exchange_response": executed.exchange_response,
        }

    def quick_order(
        self,
        *,
        symbol: str,
        side: str,
        entry_price: float,
        stop_loss: float,
        user_approval: str,
        take_profit: float | None = None,
        partial_tp: float | None = None,
        partial_tp_ratio: float = 0.5,
        quantity: float | None = None,
        risk_usdt: float | None = None,
        leverage: int | None = None,
        tif: str = "GTX",
        order_type: str = "LIMIT",
        position_side: str | None = None,
        expire_hours: float = 3.0,
        autonomous: bool = False,
        annotate: bool = True,
        title: str = "",
        summary: str = "",
        counter_risk: str = "",
        interval: str = "15m",
        style: str = "日内短波段",
        tfs: str = "4h定势 · 1h看强弱 · 15m入场",
        hold: str = "约 3~12 小时",
        hold_max_hours: float = 12.0,
        be_trigger: float | None = None,
        be_sl: float | None = None,
        lock_trigger: float | None = None,
        lock_sl: float | None = None,
        trail_activate: float | None = None,
        trail_cb: float | None = None,
        trail_cb2: float | None = None,
        path_spec: str = "",
        levels_spec: str = "",
        mgmt_note: str = "",
        core_slot: bool = False,
        track: str | None = None,
        source: str | None = None,
        two_leg_exit: bool = False,
        pyramid_zero_risk: bool = False,
        card_id: str | None = None,
        on_card_mismatch: str = "reject",
    ) -> dict[str, Any]:
        """One-shot auto-sized, annotated, guardrailed bracket order placement."""
        t0 = time.perf_counter()
        sym = symbol.strip().upper()
        sd = side.strip().upper()
        if sd not in {"BUY", "SELL"}:
            raise PlanValidationError("side 必须是 BUY 或 SELL。")
        otype = order_type.strip().upper()
        if otype not in {"LIMIT", "MARKET"}:
            raise PlanValidationError("order_type 必须是 LIMIT 或 MARKET。")
        if entry_price <= 0 or stop_loss <= 0:
            raise PlanValidationError("entry_price 与 stop_loss 必须大于 0。")

        tick_size, step_size, min_qty, min_notional = self._lookup_futures_symbol_rules(sym)
        ep = _round_to_tick(float(entry_price), tick_size)
        sl = _round_to_tick(float(stop_loss), tick_size)
        tp = _round_to_tick(float(take_profit), tick_size) if take_profit is not None else None
        ptp = _round_to_tick(float(partial_tp), tick_size) if partial_tp is not None else None

        sl_dist = abs(ep - sl)
        if sl_dist <= 0:
            raise PlanValidationError("止损价不能等于入场价。")
        if sd == "BUY" and sl >= ep:
            raise PlanValidationError(f"做多止损 {sl} 必须低于入场价 {ep}。")
        if sd == "SELL" and sl <= ep:
            raise PlanValidationError(f"做空止损 {sl} 必须高于入场价 {ep}。")

        if trail_activate is not None or trail_cb is not None:
            _validate_trailing_guardrails(
                symbol=sym,
                is_long=(sd == "BUY"),
                tp1=ptp,
                trail_activate=trail_activate if trail_activate is not None else ptp,
                trail_cb=trail_cb,
                trail_cb2=trail_cb2,
                data_dir=self.data_dir,
            )

        if quantity is None:
            if risk_usdt is not None:
                target_risk = float(risk_usdt)
            else:
                dyn_eq = 0.0
                try:
                    acct = self.client.get_futures_account()
                    mb = float(acct.get("totalMarginBalance") or 0.0)
                    wb = float(acct.get("totalWalletBalance") or 0.0)
                    dyn_eq = min(wb, mb) if (wb > 0 and mb > 0) else (mb or wb)
                except Exception:
                    dyn_eq = 0.0
                if dyn_eq > 0:
                    tier_lim = compute_autonomous_tier_limits(dyn_eq)
                    target_risk = round(float(tier_lim["max_risk_usdt"]) * 0.75, 2)
                    if autonomous:
                        pool_limit = (tier_lim.get("gold_risk_pct") if is_gold_symbol(sym)
                                      else tier_lim.get("core_risk_pct") if core_slot else None)
                        if pool_limit is not None:
                            target_risk = min(target_risk, dyn_eq * pool_limit / 100)
                else:
                    target_risk = 2.0
            unit_risk_incl_fee = compute_position_risk_usdt(
                entry_price=ep, stop_price=sl, quantity=1.0, side=sd, is_new_maker=(otype == "LIMIT")
            )
            qty = _floor_to_step(target_risk / max(unit_risk_incl_fee, 1e-12), step_size)
        else:
            qty = _floor_to_step(float(quantity), step_size)

        if qty <= 0 or (min_qty > 0 and qty < min_qty):
            raise PlanValidationError(f"计算下单数量 {qty} 低于最小下单量 {min_qty}。")
        if qty * ep < min_notional:
            raise PlanValidationError(
                f"计算名义价值 {qty * ep:.2f}U 低于交易所最低 {min_notional:.2f}U。"
            )

        est_risk = round(
            compute_position_risk_usdt(
                entry_price=ep, stop_price=sl, quantity=qty, side=sd, is_new_maker=(otype == "LIMIT")
            ),
            4,
        )
        rr = round(abs(tp - ep) / sl_dist, 2) if tp is not None else None
        target_lev = int(leverage) if leverage is not None else int(self.settings.default_futures_leverage or 50)
        pos_side = (position_side or "").strip().upper()
        if pos_side not in {"LONG", "SHORT"}:
            pos_side = "LONG" if sd == "BUY" else "SHORT"

        ann_id: str | None = None
        if annotate:
            bias: Literal["LONG", "SHORT"] = "LONG" if sd == "BUY" else "SHORT"
            forecast_pts = parse_forecast_path(path_spec) if path_spec.strip() else []
            key_lvls = parse_key_levels(levels_spec) if levels_spec.strip() else []
            ann = AnnotationStore(self.settings).upsert_annotation(
                symbol=sym,
                bias=bias,
                title=title or f"{sym} {'多' if sd == 'BUY' else '空'}单 ({ep})",
                interval=interval,
                summary=summary,
                counter_risk=counter_risk,
                entry_price=ep,
                stop_loss=sl,
                take_profit=tp,
                quantity=qty,
                leverage=target_lev,
                risk_usdt=est_risk,
                net_rr=rr,
                forecast_path=forecast_pts,
                key_levels=key_lvls,
                valid_hours=float(expire_hours),
                trade_style=style,
                analysis_timeframes=tfs,
                expected_hold_text=hold,
                expected_hold_max_hours=hold_max_hours,
                breakeven_trigger_price=be_trigger,
                breakeven_sl_price=be_sl,
                partial_tp_price=ptp,
                management_note=mgmt_note,
            )
            ann_id = ann.annotation_id

        entry_dict: dict[str, Any] = {
            "side": sd,
            "type": otype,
            "quantity": qty,
            "positionSide": pos_side,
        }
        if otype == "LIMIT":
            entry_dict["price"] = ep
            entry_dict["timeInForce"] = tif.strip().upper()

        bracket_params: dict[str, Any] = {
            "entry": entry_dict,
            "stop_loss": {"stopPrice": sl},
            "take_profit": {"stopPrice": tp} if tp is not None else None,
            "partial_take_profit": (
                {"stopPrice": ptp, "ratio": float(partial_tp_ratio)}
                if ptp is not None
                else None
            ),
            "expire_hours": float(expire_hours),
            "thesis": summary or title,
            "counter_thesis": counter_risk,
            "leverage": target_lev,
            "core_slot": bool(core_slot),
            "track": track or ("G" if is_gold_symbol(sym) else ("C" if core_slot else ("A" if autonomous else "M"))),
            "source": source or ("AI" if autonomous else "UD"),
            "two_leg_exit": bool(two_leg_exit),
            "pyramid_zero_risk": bool(pyramid_zero_risk),
            "card_id": card_id,
        }

        # Batch C: Pre-decision card check with unified canonical parameter/risk recalculation.
        # - Cardless orders remain non-blocking while DESK_ENFORCE_DECISION_CARD=0 (record-only trial).
        # - Explicit card_id with PARAMS_MISMATCH either rejects before execution (default) or
        #   reissues an auditable revision card (`on_card_mismatch="reissue"`).
        from .decision_store import DecisionStore, build_canonical_execution_params, is_decision_cards_enabled
        from .state_store import default_state_store

        mismatch_policy = str(on_card_mismatch or "reject").strip().lower()
        if mismatch_policy not in {"reject", "reissue"}:
            raise PlanValidationError(f"不支持的 on_card_mismatch 策略: {on_card_mismatch!r}（仅支持 reject/reissue）")

        exec_card_params = build_canonical_execution_params(
            symbol=sym,
            direction=pos_side,
            entry_price=ep,
            stop_loss=sl,
            take_profit=tp,
            partial_tp=ptp,
            quantity=qty,
            order_type=otype,
            tif=tif.strip().upper(),
            tick_size=tick_size,
            step_size=step_size,
        )
        est_risk = float(exec_card_params["risk_budget_usdt"])
        effective_card_id = card_id
        reissued_from_card_id: str | None = None
        decision_gate_res: dict[str, Any] = {"allowed": True, "mode": "SKIPPED", "violations": [], "param_diff": {}}
        try:
            decision_gate_res = self.check_v8_decision_card_gate(
                action_category="AI_OPEN" if autonomous else "USER_OPEN",
                symbol=sym,
                card_id=effective_card_id,
                execution_params=exec_card_params,
                strict_param_consistency=(bool(effective_card_id) and mismatch_policy == "reject"),
            )
            if (
                effective_card_id
                and mismatch_policy == "reissue"
                and "PARAMS_MISMATCH" in (decision_gate_res.get("violations") or [])
                and is_decision_cards_enabled()
            ):
                ds_reissue = DecisionStore(default_state_store(self.data_dir))
                reissued_card = ds_reissue.reissue_decision_card(
                    parent_card_id=effective_card_id,
                    new_execution_params=exec_card_params,
                    reason="PRE_ORDER_RISK_RECALC",
                )
                reissued_from_card_id = effective_card_id
                effective_card_id = reissued_card["card_id"]
                bracket_params["card_id"] = effective_card_id
                decision_gate_res = self.check_v8_decision_card_gate(
                    action_category="AI_OPEN" if autonomous else "USER_OPEN",
                    symbol=sym,
                    card_id=effective_card_id,
                    execution_params=exec_card_params,
                    strict_param_consistency=True,
                )
                decision_gate_res["reissued_from_card_id"] = reissued_from_card_id
        except RiskGuardrailError:
            raise
        except Exception as gate_exc:
            decision_gate_res = {"allowed": True, "mode": "RECORD_ERROR_NONBLOCKING", "error": str(gate_exc)}

        plan = self.create_plan(
            action="futures_bracket",
            market="FUTURES",
            symbol=sym,
            params=bracket_params,
            autonomous=autonomous,
        )

        # Short-transaction pre-send order intent (commits BEFORE exchange call, never held across network)
        intent_key = f"plan_{plan.plan_id}"
        intent_coid = build_client_order_id(
            source=bracket_params["source"],
            track=bracket_params["track"],
            plan_id=plan.plan_id,
            suffix="ent",
        )
        ds_for_intent: Any = None
        try:
            if is_decision_cards_enabled():
                ds_for_intent = DecisionStore(default_state_store(self.data_dir))
                intent_res = ds_for_intent.begin_order_intent(
                    idempotency_key=intent_key,
                    card_id=str(effective_card_id or ""),
                    symbol=sym,
                    client_order_id=intent_coid,
                    execution_params=exec_card_params,
                    plan_id=plan.plan_id,
                )
                if intent_res.get("resend_blocked"):
                    raise PlanValidationError(f"订单意图幂等拦截：{intent_res.get('reason')}")
        except PlanValidationError:
            raise
        except Exception:
            ds_for_intent = None

        try:
            executed = self.execute_plan(
                plan.plan_id,
                user_approval=user_approval,
                skip_guardrail_recheck=True,
            )
        except Exception as exec_exc:
            if ds_for_intent is not None:
                try:
                    ds_for_intent.update_event_status(
                        idempotency_key=intent_key,
                        status="UNKNOWN_RECEIPT",
                        payload_update={"error": str(exec_exc)},
                    )
                except Exception:
                    pass
            raise

        resp = executed.exchange_response or {}
        entry_resp = resp.get("entry") if isinstance(resp, dict) else {}
        if not isinstance(entry_resp, dict):
            entry_resp = {}

        if ds_for_intent is not None:
            try:
                raw_oid = entry_resp.get("orderId")
                ds_for_intent.update_event_status(
                    idempotency_key=intent_key,
                    status="ACKED",
                    order_id=int(raw_oid) if raw_oid else None,
                    payload_update={"exchange_status": entry_resp.get("status") or executed.status},
                )
            except Exception:
                pass

        return {
            "plan_id": executed.plan_id,
            "symbol": sym,
            "order_id": entry_resp.get("orderId"),
            "status": entry_resp.get("status") or executed.status,
            "side": sd,
            "position_side": pos_side,
            "qty": qty,
            "entry_price": ep,
            "stop_loss": sl,
            "partial_tp": ptp,
            "take_profit": tp,
            "est_risk_usdt": est_risk,
            "rr": rr,
            "annotation_id": ann_id,
            "card_id": effective_card_id,
            "reissued_from_card_id": reissued_from_card_id,
            "decision_gate": decision_gate_res,
            "guard_required": bool(resp.get("guard_required")) if isinstance(resp, dict) else False,
            "guard_params": resp.get("guard_params") if isinstance(resp, dict) else None,
            "elapsed_ms": round((time.perf_counter() - t0) * 1000, 1),
            "exchange_response": resp,
        }

    def guard_oco_group(
        self,
        candidates: list[dict[str, Any]],
        user_approval: str,
        *,
        max_fills: int = 1,
        poll_seconds: float = 1.5,
        expire_hours: float | None = 6.0,
        group_id: str | None = None,
        register_cockpit_be: bool = True,
    ) -> dict[str, Any]:
        """Slot-aware OCO racing guard: watch N vetted pending limit orders in parallel;
        the instant max_fills hit (partial or full), cancel all remaining siblings within <1s,
        arm full cloud protection (Hard SL + TP1 + Dual Trailing + TP2) on every filled order,
        and delegate 1s BE/LOCK to cockpit 8890.
        """
        if not self.settings.allow_trading:
            raise TradingDisabledError("ALLOW_TRADING=false，禁止启动 OCO 赛马守护。")
        approval_text = user_approval.strip()
        if not approval_text:
            raise AuthorizationGateError("guard_oco_group 必须提供口头授权说明。")
        if not candidates:
            raise PlanValidationError("guard_oco_group 至少需要 1 个候选挂单。")
        if max_fills < 1:
            raise PlanValidationError("max_fills 必须 >= 1。")

        gid = (group_id or f"oco_{uuid.uuid4().hex[:8]}").strip()
        norm_cands: list[dict[str, Any]] = []
        for raw in candidates:
            sym = str(raw.get("symbol") or "").strip().upper()
            oid = int(raw.get("order_id") or 0)
            sl = float(raw.get("sl") or 0)
            side = str(raw.get("side") or "").strip().upper()
            ps = str(raw.get("position_side") or "").strip().upper()
            if not sym or oid <= 0 or sl <= 0 or side not in {"BUY", "SELL"}:
                raise PlanValidationError(f"OCO 候选参数无效: {raw}")
            if ps not in {"LONG", "SHORT"}:
                ps = "LONG" if side == "BUY" else "SHORT"
            item = {
                "symbol": sym,
                "order_id": oid,
                "side": side,
                "position_side": ps,
                "sl": sl,
                "tp1": float(raw["tp1"]) if raw.get("tp1") is not None else None,
                "tp2": float(raw["tp2"]) if raw.get("tp2") is not None else None,
                "tp1_ratio": float(raw.get("tp1_ratio", 0.35)),
                "be_trigger": float(raw["be_trigger"]) if raw.get("be_trigger") is not None else None,
                "be_sl": float(raw["be_sl"]) if raw.get("be_sl") is not None else None,
                "lock_trigger": float(raw["lock_trigger"]) if raw.get("lock_trigger") is not None else None,
                "lock_sl": float(raw["lock_sl"]) if raw.get("lock_sl") is not None else None,
                "trail_activate": float(raw["trail_activate"]) if raw.get("trail_activate") is not None else None,
                "trail_cb": float(raw["trail_cb"]) if raw.get("trail_cb") is not None else None,
                "trail_cb2": float(raw["trail_cb2"]) if raw.get("trail_cb2") is not None else None,
                "two_leg_exit": bool(raw.get("two_leg_exit", False)),
                "atr_1h_pct": float(raw["atr_1h_pct"]) if raw.get("atr_1h_pct") is not None else None,
                "source": str(raw.get("source") or "AI").strip().upper(),
                "track": str(raw.get("track") or ("G" if is_gold_symbol(sym) else "A")).strip().upper(),
            }
            eff_cand_trail_act = item["trail_activate"] if item["trail_activate"] is not None else item["tp1"]
            _validate_trailing_guardrails(
                symbol=sym,
                is_long=(side == "BUY"),
                tp1=item["tp1"],
                trail_activate=eff_cand_trail_act,
                trail_cb=item["trail_cb"],
                trail_cb2=item["trail_cb2"],
                data_dir=self.data_dir,
                atr_1h_pct=item["atr_1h_pct"],
            )
            norm_cands.append(item)

        started_mono = time.monotonic()
        deadline_mono = (
            started_mono + float(expire_hours) * 3600.0
            if (expire_hours is not None and expire_hours > 0)
            else None
        )
        all_oids = [c["order_id"] for c in norm_cands]
        for c in norm_cands:
            try:
                register_active_guard(
                    self.settings.data_dir,
                    c["order_id"],
                    {
                        "guard_type": "guard_oco",
                        "group_id": gid,
                        "pid": os.getpid(),
                        "symbol": c["symbol"],
                        "order_id": c["order_id"],
                        "side": c["side"],
                        "position_side": c["position_side"],
                        "sl": c["sl"],
                        "partial_tp": c["tp1"],
                        "tp": c["tp2"],
                        "expire_hours": expire_hours,
                        "started_at": _to_iso(_utc_now()),
                    },
                )
            except Exception:
                pass

        cand_labels = [f"{c['symbol']}#{c['order_id']}" for c in norm_cands]
        print(
            f"[{_to_iso(_utc_now())}] guard-oco started PID={os.getpid()} group={gid} max_fills={max_fills} "
            f"candidates={cand_labels} expire_hours={expire_hours}",
            flush=True,
        )

        active: dict[int, dict[str, Any]] = {c["order_id"]: c for c in norm_cands}
        filled: list[dict[str, Any]] = []
        externally_closed: list[dict[str, Any]] = []
        canceled_siblings: list[dict[str, Any]] = []
        protections: list[dict[str, Any]] = []
        delegated_be: list[dict[str, Any]] = []

        def _cancel_one(cand: dict[str, Any], reason: str) -> dict[str, Any]:
            try:
                res = self.quick_cancel(
                    cand["symbol"],
                    cand["order_id"],
                    reason,
                    is_algo=False,
                    clear_annotation=True,
                )
                return {"symbol": cand["symbol"], "order_id": cand["order_id"], "status": "CANCELED", "detail": res}
            except Exception as exc:
                return {"symbol": cand["symbol"], "order_id": cand["order_id"], "status": "CANCEL_ERR", "error": str(exc)}

        def _protect_one(cand: dict[str, Any]) -> dict[str, Any]:
            try:
                # Hard lock: when M2_Champ / cockpit BE is enabled, NEVER fall back to cloud TRAILING_STOP_MARKET
                if register_cockpit_be:
                    allow_cloud_trailing = False
                    eff_trail_act = None
                    eff_trail_cb = None
                    eff_trail_cb2 = None
                else:
                    raw_cb = cand.get("trail_cb")
                    raw_act = cand.get("trail_activate")
                    allow_cloud_trailing = (raw_cb is not None) or (raw_act is not None)
                    eff_trail_act = (
                        raw_act if raw_act is not None else cand["tp1"]
                    ) if allow_cloud_trailing else None
                    eff_trail_cb = raw_cb if allow_cloud_trailing else None
                    eff_trail_cb2 = cand.get("trail_cb2") if allow_cloud_trailing else None
                prot = self.protect_position(
                    symbol=cand["symbol"],
                    stop_loss=cand["sl"],
                    user_approval=f"OCO({gid}) 成交保护: {approval_text}",
                    tp1=cand["tp1"],
                    tp2=cand["tp2"],
                    tp1_ratio=cand["tp1_ratio"],
                    trail_activate=eff_trail_act,
                    trail_cb=eff_trail_cb,
                    trail_cb2=eff_trail_cb2,
                    position_side=cand["position_side"],
                    be_sl=cand["be_sl"],
                    two_leg_exit=bool(cand.get("two_leg_exit", False)),
                    atr_1h_pct=cand.get("atr_1h_pct"),
                    source=cand.get("source", "AI"),
                    track=cand.get("track", "A"),
                    allow_cloud_trailing=allow_cloud_trailing,
                )
                return {"symbol": cand["symbol"], "order_id": cand["order_id"], "status": "PROTECTED", "result": prot}
            except Exception as exc:
                return {"symbol": cand["symbol"], "order_id": cand["order_id"], "status": "PROTECT_ERR", "error": str(exc)}

        try:
            while active:
                if deadline_mono is not None and time.monotonic() >= deadline_mono:
                    with ThreadPoolExecutor(max_workers=min(4, len(active))) as pool:
                        futs = [
                            pool.submit(_cancel_one, c, f"OCO({gid}) 超期自动撤单")
                            for c in active.values()
                        ]
                        canceled_siblings.extend(f.result() for f in futs)
                    return {
                        "event": "OCO_EXPIRED",
                        "group_id": gid,
                        "filled": filled,
                        "canceled": canceled_siblings,
                        "externally_closed": externally_closed,
                    }

                try:
                    # Query openOrders PER symbol (weight=1 each) instead of all-symbols (weight=40!) to prevent HTTP 418 bans
                    open_by_id: dict[int, dict[str, Any]] = {}
                    active_syms = sorted({c["symbol"] for c in active.values()})
                    for sym in active_syms:
                        for o in self.client.get_futures_open_orders(sym):
                            open_by_id[int(o.get("orderId", 0))] = o
                except Exception as exc:
                    err_s = str(exc)
                    print(f"[{_to_iso(_utc_now())}] guard-oco poll warning ({gid}): {err_s}", flush=True)
                    backoff = 15.0 if ("418" in err_s or "429" in err_s or "-1003" in err_s) else max(1.0, float(poll_seconds))
                    time.sleep(backoff)
                    continue

                newly_filled: list[dict[str, Any]] = []
                newly_gone: list[int] = []

                for oid, cand in list(active.items()):
                    oo = open_by_id.get(oid)
                    if oo is not None:
                        exec_qty = float(oo.get("executedQty", 0) or 0)
                        if exec_qty > 0:
                            cand["executed_qty"] = exec_qty
                            cand["order_status"] = str(oo.get("status") or "PARTIALLY_FILLED")
                            newly_filled.append(cand)
                            newly_gone.append(oid)
                    else:
                        try:
                            info = self.client.get_futures_order(cand["symbol"], oid)
                            exec_qty = float(info.get("executedQty", 0) or 0)
                            st = str(info.get("status") or "UNKNOWN").upper()
                        except Exception as exc:
                            print(f"[{_to_iso(_utc_now())}] guard-oco order check err {cand['symbol']}#{oid}: {exc}", flush=True)
                            continue
                        if exec_qty > 0 or st == "FILLED":
                            cand["executed_qty"] = exec_qty
                            cand["order_status"] = st
                            newly_filled.append(cand)
                            newly_gone.append(oid)
                        elif st in {"CANCELED", "EXPIRED", "REJECTED"}:
                            cand["order_status"] = st
                            externally_closed.append(cand)
                            newly_gone.append(oid)

                for oid in newly_gone:
                    active.pop(oid, None)

                if newly_filled:
                    filled.extend(newly_filled)

                if len(filled) >= max_fills:
                    # 1. Cancel all remaining sibling pending orders IMMEDIATELY
                    if active:
                        with ThreadPoolExecutor(max_workers=min(4, len(active))) as pool:
                            futs = [
                                pool.submit(
                                    _cancel_one,
                                    c,
                                    f"OCO({gid}) 槽位已满，秒撤同组未成交兄弟单",
                                )
                                for c in active.values()
                            ]
                            canceled_siblings.extend(f.result() for f in futs)
                        active.clear()

                    # 2. Protect EVERY filled order immediately (zero naked positions even on multi-fill)
                    with ThreadPoolExecutor(max_workers=min(4, len(filled))) as pool:
                        pfuts = [pool.submit(_protect_one, c) for c in filled]
                        protections.extend(f.result() for f in pfuts)

                    # 3. Delegate 1s BE/LOCK to cockpit 8890 for each filled winner
                    if register_cockpit_be and getattr(self.client, "_transport", None) is None:
                        try:
                            from .guard_manager import delegate_guard_be_to_cockpit

                            for c in filled:
                                if c.get("be_trigger") is not None:
                                    d_res = delegate_guard_be_to_cockpit(
                                        symbol=c["symbol"],
                                        user_approval=f"OCO({gid}) 自动接管保本守护: {approval_text}",
                                        be_trigger=c["be_trigger"],
                                        be_sl=c["be_sl"],
                                        lock_trigger=c["lock_trigger"],
                                        lock_sl=c["lock_sl"],
                                        position_side=c["position_side"],
                                    )
                                    delegated_be.append({"symbol": c["symbol"], "delegated": d_res})
                        except Exception as exc:
                            delegated_be.append({"error": str(exc)})

                    event_name = "OCO_MULTI_FILL" if len(filled) > max_fills else "OCO_FILLED"
                    return {
                        "event": event_name,
                        "group_id": gid,
                        "max_fills": max_fills,
                        "filled": filled,
                        "canceled_siblings": canceled_siblings,
                        "protections": protections,
                        "delegated_be": delegated_be,
                        "externally_closed": externally_closed,
                    }

                if not active:
                    return {
                        "event": "OCO_ALL_CANCELED",
                        "group_id": gid,
                        "filled": filled,
                        "externally_closed": externally_closed,
                    }

                time.sleep(max(0.5, float(poll_seconds)))
        finally:
            for oid in all_oids:
                try:
                    unregister_active_guard(self.settings.data_dir, oid)
                except Exception:
                    pass

        return {"event": "OCO_DONE", "group_id": gid}
