from __future__ import annotations

import inspect
import sqlite3
import threading
import time
from collections import deque
from dataclasses import asdict, dataclass, field
from decimal import Decimal, ROUND_CEILING, ROUND_DOWN, ROUND_HALF_UP
from typing import Any, Callable

from .client import BinanceApiError, BinanceClient
from .config import Settings
from .planner import ActionPlanner
from .state_store import DeskStateStore

STAGE_ORDER: dict[str, int] = {
    "INIT": 0,
    "HALF_RISK": 1,
    "BE": 2,
    "CHANDELIER": 3,
    "CLOSED": 4,
}


def _safe_float(val: Any, default: float = 0.0) -> float:
    try:
        if val is None or val == "":
            return default
        return float(val)
    except (TypeError, ValueError):
        return default


def _safe_int(val: Any, default: int = 0) -> int:
    try:
        if val is None or val == "":
            return default
        return int(float(val))
    except (TypeError, ValueError):
        return default


def floor_step(qty: float, step_size: float = 0.0) -> float:
    """Round quantity DOWN to the nearest exchange step_size."""
    q = float(qty)
    if q <= 0.0:
        return 0.0
    step = float(step_size or 0.0)
    if step > 0.0:
        d_q = Decimal(str(q))
        d_s = Decimal(str(step))
        steps = (d_q / d_s).quantize(Decimal("1"), rounding=ROUND_DOWN)
        return float((steps * d_s).normalize())
    return float(Decimal(str(q)).quantize(Decimal("0.00000001"), rounding=ROUND_DOWN))


def ceil_step(qty: float, step_size: float = 0.0) -> float:
    """Round quantity UP to the nearest exchange step_size."""
    q = float(qty)
    if q <= 0.0:
        return 0.0
    step = float(step_size or 0.0)
    if step > 0.0:
        d_q = Decimal(str(q))
        d_s = Decimal(str(step))
        steps = (d_q / d_s).quantize(Decimal("1"), rounding=ROUND_CEILING)
        return float((steps * d_s).normalize())
    return float(Decimal(str(q)).quantize(Decimal("0.00000001"), rounding=ROUND_CEILING))


def _round_price_tick(price: float, tick_size: float | None = None) -> float:
    p = float(price)
    if tick_size is not None and float(tick_size) > 0.0:
        d_p = Decimal(str(p))
        d_t = Decimal(str(tick_size))
        steps = (d_p / d_t).quantize(Decimal("1"), rounding=ROUND_HALF_UP)
        return float((steps * d_t).normalize())
    return round(p, 8)


def fold_exit_legs(
    total_qty: float,
    entry_price: float,
    sl_price: float,
    trim_price: float,
    trim_ratio: float,
    *,
    min_notional: float = 5.0,
    step_size: float = 0.0,
    equity_usdt: float = 100.0,
) -> dict[str, Any]:
    """Fold multi-leg exits safely under Binance minNotional / stepSize & small-equity limits.

    Rules:
      - Safe single-leg threshold:
        M = max(min_notional * 1.10, step_size * trim_price * 1.02, 5.5)  (when step_size>0 & trim_price>0)
      - Hard-cap max_legs to 2 when equity_usdt < 300.
      - If total_qty * trim_price < 2.0 * M -> fold to 1 leg (BELOW_2X_MIN_LEG).
      - Compute raw_trim = floor_step(total_qty * trim_ratio, step_size).
        If raw_trim * trim_price < M -> bump up to ceil_step(M / trim_price, step_size),
        capped strictly at 0.45 * total_qty.
      - Strictly verify remaining runner leg:
        rem_qty = total_qty - trim_qty satisfies rem_qty * min(entry_price, sl_price) >= M;
        otherwise fold to 1 leg.
    """
    qty = float(total_qty)
    ep = float(entry_price)
    sl = float(sl_price)
    tp = float(trim_price)
    ratio = float(trim_ratio)
    mn = max(0.0, float(min_notional))
    step = max(0.0, float(step_size or 0.0))
    eq = max(0.0, float(equity_usdt))

    max_legs = 2 if eq < 300.0 else 3

    if step > 0.0 and tp > 0.0:
        min_leg = max(mn * 1.10, step * tp * 1.02, 5.5)
    else:
        min_leg = max(mn * 1.10, 5.5)

    def _folded(reason: str) -> dict[str, Any]:
        return {
            "legs": 1,
            "folded": True,
            "trim_qty": 0.0,
            "runner_qty": qty,
            "min_leg_usdt": round(min_leg, 4),
            "max_legs": max_legs,
            "reason": reason,
        }

    if qty <= 0.0 or tp <= 0.0 or ratio <= 0.0:
        return _folded("INVALID_INPUT")

    if qty * tp < 2.0 * min_leg - 1e-12:
        return _folded("BELOW_2X_MIN_LEG")

    raw_trim = floor_step(qty * ratio, step)
    bumped = False

    if raw_trim <= 0.0 or raw_trim * tp < min_leg - 1e-12:
        bumped_qty = ceil_step(min_leg / tp, step)
        if bumped_qty > qty * 0.45 + 1e-12:
            return _folded("TRIM_BUMP_EXCEEDS_CAP")
        trim_qty = bumped_qty
        bumped = True
    else:
        trim_qty = raw_trim

    if trim_qty <= 0.0 or trim_qty >= qty - 1e-12 or trim_qty * tp < min_leg - 1e-12:
        return _folded("INVALID_TRIM_LEG")

    rem_raw = float(Decimal(str(qty)) - Decimal(str(trim_qty)))
    runner_qty = floor_step(rem_raw, step) if step > 0.0 else rem_raw

    ref_px = min(ep, sl) if (ep > 0.0 and sl > 0.0) else max(ep, sl, tp)
    if runner_qty <= 0.0 or runner_qty * ref_px < min_leg - 1e-12:
        return _folded("RUNNER_BELOW_MIN_LEG")

    return {
        "legs": min(2, max_legs),
        "folded": False,
        "trim_qty": trim_qty,
        "runner_qty": runner_qty,
        "effective_trim_ratio": round(trim_qty / qty, 4),
        "bumped": bumped,
        "min_leg_usdt": round(min_leg, 4),
        "max_legs": max_legs,
        "reason": "OK_BUMPED" if bumped else "OK",
    }


def _compute_atr_from_klines(klines: list[list[Any]], period: int = 14) -> float:
    """Compute Wilder/SMA 14-period ATR from Binance futures klines."""
    if not klines or len(klines) < 2:
        return 0.0
    # Drop the still-forming candle if enough closed candles exist
    rows = klines[:-1] if len(klines) >= period + 2 else klines
    if len(rows) < 2:
        return 0.0
    trs: list[float] = []
    prev_close = _safe_float(rows[0][4])
    for row in rows[1:]:
        if len(row) < 5:
            continue
        high = _safe_float(row[2])
        low = _safe_float(row[3])
        close = _safe_float(row[4])
        if high <= 0 or low <= 0:
            continue
        tr = max(high - low, abs(high - prev_close), abs(low - prev_close))
        trs.append(tr)
        prev_close = close
    if not trs:
        return 0.0
    window = trs[-period:] if len(trs) >= period else trs
    return sum(window) / len(window)


@dataclass
class ExitPolicy:
    """Persisted M2_Champ 4-stage monotonic dynamic exit policy."""

    symbol: str
    position_side: str
    entry_price: float
    initial_sl: float
    policy_version: str = "m2_champ_v1"
    guard_key: str = ""
    horizon: str = "MID"
    regime: str = "TREND"
    unit_r_px: float = 0.0
    half_risk_trigger: float | None = None
    half_risk_sl: float | None = None
    be_trigger: float | None = None
    be_sl: float | None = None
    lock_trigger: float | None = None
    lock_sl: float | None = None
    trim_price: float | None = None
    trim_ratio: float = 0.30
    trim_order_id: int | None = None
    trim_filled: bool = False
    chandelier_k_atr: float = 2.5
    min_trail_cb_pct: float = 2.0
    min_step_atr: float = 0.35
    min_step_pct: float = 0.005
    cooldown_s: float = 300.0
    confirm_ticks: int = 3
    stage: str = "INIT"
    current_sl: float = 0.0
    peak_price: float = 0.0
    trough_price: float = 0.0
    realized_pnl_so_far: float = 0.0
    peak_combined_pnl: float = 0.0
    last_move_ts: float = 0.0
    move_count: int = 0
    atr_1h: float = 0.0
    atr_updated_ts: float = 0.0
    control_shadow_id: str = ""
    warnings: list[str] = field(default_factory=list)
    # Optional operational metadata (backward compatible defaults)
    position_qty: float = 0.0
    fee_buffer_bps: float = 18.0
    tick_size: float | None = None
    user_approval: str = ""

    def __post_init__(self) -> None:
        self.symbol = str(self.symbol or "").strip().upper()
        ps = str(self.position_side or "BOTH").strip().upper()
        if ps == "BUY":
            ps = "LONG"
        elif ps == "SELL":
            ps = "SHORT"
        self.position_side = ps

        self.entry_price = float(self.entry_price)
        self.initial_sl = float(self.initial_sl)
        self.policy_version = str(self.policy_version or "m2_champ_v1").strip()
        self.horizon = str(self.horizon or "MID").strip().upper()
        self.regime = str(self.regime or "TREND").strip().upper()
        self.stage = str(self.stage or "INIT").strip().upper()
        if self.stage not in STAGE_ORDER:
            self.stage = "INIT"

        if not self.guard_key:
            self.guard_key = f"be_{self.symbol}_{self.position_side or 'BOTH'}"
        else:
            self.guard_key = str(self.guard_key).strip()

        if self.unit_r_px <= 0.0 and self.entry_price > 0.0 and self.initial_sl > 0.0:
            self.unit_r_px = abs(self.entry_price - self.initial_sl)

        if self.current_sl <= 0.0 and self.initial_sl > 0.0:
            self.current_sl = self.initial_sl
        if self.peak_price <= 0.0 and self.entry_price > 0.0:
            self.peak_price = self.entry_price
        if self.trough_price <= 0.0 and self.entry_price > 0.0:
            self.trough_price = self.entry_price

        self.confirm_ticks = max(1, int(self.confirm_ticks or 3))
        self.cooldown_s = max(0.0, float(self.cooldown_s))
        self.chandelier_k_atr = max(0.1, float(self.chandelier_k_atr))
        self.min_trail_cb_pct = max(0.0, float(self.min_trail_cb_pct))
        self.min_step_atr = max(0.0, float(self.min_step_atr))
        self.min_step_pct = max(0.0, float(self.min_step_pct))
        self.trim_ratio = float(self.trim_ratio)
        self.realized_pnl_so_far = float(self.realized_pnl_so_far or 0.0)
        self.peak_combined_pnl = float(self.peak_combined_pnl or 0.0)
        self.last_move_ts = float(self.last_move_ts or 0.0)
        self.move_count = int(self.move_count or 0)
        self.atr_1h = max(0.0, float(self.atr_1h or 0.0))
        self.atr_updated_ts = float(self.atr_updated_ts or 0.0)
        self.position_qty = max(0.0, float(self.position_qty or 0.0))
        self.fee_buffer_bps = float(self.fee_buffer_bps if self.fee_buffer_bps is not None else 18.0)
        if not isinstance(self.warnings, list):
            self.warnings = list(self.warnings or [])

        # Fill M2_Champ default triggers if omitted and entry/SL are valid
        if self.entry_price > 0.0 and self.initial_sl > 0.0 and self.unit_r_px > 0.0:
            is_long = self.is_long
            sign = 1.0 if is_long else -1.0
            fee_buf = self.fee_buffer_bps / 10_000.0

            if self.be_trigger is None:
                self.be_trigger = round(self.entry_price + sign * 1.5 * self.unit_r_px, 8)
            if self.be_sl is None:
                self.be_sl = round(self.entry_price * (1.0 + sign * fee_buf), 8)
            if self.half_risk_trigger is None:
                default_hr = round(self.entry_price + sign * 1.2 * self.unit_r_px, 8)
                # Only populate default half-risk trigger if it precedes be_trigger
                if (is_long and default_hr < float(self.be_trigger)) or (
                    (not is_long) and default_hr > float(self.be_trigger)
                ):
                    self.half_risk_trigger = default_hr
            if self.half_risk_sl is None and self.half_risk_trigger is not None:
                self.half_risk_sl = round(self.entry_price - sign * 0.4 * self.unit_r_px, 8)

    @property
    def is_long(self) -> bool:
        if self.position_side == "LONG":
            return True
        if self.position_side == "SHORT":
            return False
        return self.entry_price >= self.initial_sl

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def model_dump(self) -> dict[str, Any]:
        return self.to_dict()

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ExitPolicy:
        if isinstance(data, cls):
            return data
        raw = dict(data or {})
        valid_fields = {f.name for f in cls.__dataclass_fields__.values()}
        filtered = {k: v for k, v in raw.items() if k in valid_fields}
        if "symbol" not in filtered or "entry_price" not in filtered or "initial_sl" not in filtered:
            raise ValueError("ExitPolicy.from_dict requires symbol, entry_price, and initial_sl.")
        filtered.setdefault("position_side", "LONG" if float(filtered["entry_price"]) >= float(filtered["initial_sl"]) else "SHORT")
        if "warnings" in filtered and filtered["warnings"] is None:
            filtered["warnings"] = []
        return cls(**filtered)


def _is_immediate_trigger_error(exc: Exception) -> bool:
    if isinstance(exc, BinanceApiError) and exc.code == -2021:
        return True
    msg = str(exc)
    return "-2021" in msg or "would immediately trigger" in msg.lower()


class LiveExitEngine:
    """Thread-safe 0-REST-weight 4-stage monotonic dynamic exit engine driven by WS mark prices.

    State Machine (strictly monotonic, never steps backward):
      INIT -> HALF_RISK -> BE -> CHANDELIER (-> CLOSED)

    Safety invariants:
      1. Per-guard_key `threading.RLock` isolates concurrent mark batches & API mutations.
      2. Consecutive `confirm_ticks` (default 3) anti-wick confirmation before state promotion.
      3. CHANDELIER ratcheting enforces `cooldown_s` (>=300s default) and
         `step >= max(min_step_atr * atr_1h, min_step_pct * mark_price)` deadband.
      4. Profit-ratchet SL moves pass `is_profit_ratchet=True` and catch `-2021` silently,
         preserving existing cloud SL and NEVER triggering an emergency market close.
      5. Every successful SL ratchet & new extreme persists cleanly to `DeskStateStore`.
    """

    def __init__(
        self,
        settings: Settings,
        state_store: DeskStateStore,
        client_factory: Callable[[], BinanceClient] | None = None,
        planner_factory: Callable[[], Any] | None = None,
        *,
        atr_refresh_interval_s: float = 900.0,
    ) -> None:
        self.settings = settings
        self.state_store = state_store
        self._client_factory = client_factory
        self._planner_factory = planner_factory
        self._atr_refresh_interval_s = max(60.0, float(atr_refresh_interval_s))

        self._registry_lock = threading.RLock()
        self._locks: dict[str, threading.RLock] = {}
        self._policies: dict[str, ExitPolicy] = {}

        # Per guard_key confirmation state
        self._stage_ticks: dict[str, dict[str, int]] = {}
        self._recent_marks: dict[str, deque[float]] = {}
        self._confirmed_extreme: dict[str, float] = {}

        # symbol -> (atr_1h, updated_ts_s)
        self._atr_cache: dict[str, tuple[float, float]] = {}

    def _get_lock(self, guard_key: str) -> threading.RLock:
        with self._registry_lock:
            lk = self._locks.get(guard_key)
            if lk is None:
                lk = threading.RLock()
                self._locks[guard_key] = lk
            return lk

    def _init_runtime_state(self, policy: ExitPolicy) -> None:
        gkey = policy.guard_key
        self._stage_ticks[gkey] = {"HALF_RISK": 0, "BE": 0, "CHANDELIER": 0}
        self._recent_marks[gkey] = deque(maxlen=max(1, policy.confirm_ticks))
        self._confirmed_extreme[gkey] = (
            policy.peak_price if policy.is_long else policy.trough_price
        )

    def _persist_policy(self, policy: ExitPolicy, *, full_upsert: bool = False) -> None:
        pdict = policy.to_dict()
        if full_upsert:
            spec = {
                "guard_key": policy.guard_key,
                "symbol": policy.symbol,
                "position_side": policy.position_side,
                "entry_price": policy.entry_price,
                "be_trigger": policy.be_trigger,
                "be_sl": policy.be_sl,
                "lock_trigger": policy.lock_trigger,
                "lock_sl": policy.lock_sl,
                "fee_buffer_bps": policy.fee_buffer_bps,
                "user_approval": policy.user_approval,
                "hosted_by": "cockpit_8890",
            }
            self.state_store.upsert_position_guard(
                policy.guard_key,
                spec,
                stage=policy.stage,
                active=(policy.stage != "CLOSED"),
                policy_version=policy.policy_version,
                policy_json=pdict,
            )
        self.state_store.update_guard_policy(
            policy.guard_key,
            policy.policy_version,
            pdict,
        )

    # ------------------------------------------------------------------
    # Policy Registry & Persistence
    # ------------------------------------------------------------------

    def register_policy(
        self,
        policy: ExitPolicy | dict[str, Any],
        *,
        persist: bool = True,
        create_control_shadow: bool = True,
    ) -> ExitPolicy:
        pol = ExitPolicy.from_dict(policy) if isinstance(policy, dict) else policy
        lk = self._get_lock(pol.guard_key)
        with lk:
            if pol.atr_1h > 0.0:
                if pol.atr_updated_ts <= 0.0:
                    pol.atr_updated_ts = time.time()
                self._atr_cache[pol.symbol] = (pol.atr_1h, pol.atr_updated_ts)
            elif pol.symbol in self._atr_cache:
                cached_atr, cached_ts = self._atr_cache[pol.symbol]
                pol.atr_1h = cached_atr
                pol.atr_updated_ts = cached_ts

            with self._registry_lock:
                self._policies[pol.guard_key] = pol
            self._init_runtime_state(pol)

            if create_control_shadow and pol.stage != "CLOSED":
                try:
                    self.ensure_control_shadow(pol)
                except Exception as exc:
                    pol.warnings.append(f"control_shadow_err: {exc}")
                    pol.warnings = pol.warnings[-20:]

            if persist:
                self._persist_policy(pol, full_upsert=True)
        return pol

    def remove_policy(
        self,
        guard_key: str,
        *,
        deactivate_in_store: bool = True,
        stage: str = "CLOSED",
    ) -> ExitPolicy | None:
        gkey = guard_key.strip()
        lk = self._get_lock(gkey)
        with lk:
            with self._registry_lock:
                pol = self._policies.pop(gkey, None)
            self._stage_ticks.pop(gkey, None)
            self._recent_marks.pop(gkey, None)
            self._confirmed_extreme.pop(gkey, None)
            if deactivate_in_store:
                if pol is not None:
                    pol.stage = stage
                    try:
                        self._persist_policy(pol, full_upsert=False)
                    except Exception:
                        pass
                try:
                    self.state_store.deactivate_position_guard(gkey, stage=stage)
                except Exception:
                    pass
        return pol

    def get_policy(self, guard_key: str) -> ExitPolicy | None:
        with self._registry_lock:
            return self._policies.get(guard_key.strip())

    def list_policies(self) -> list[dict[str, Any]]:
        with self._registry_lock:
            keys = list(self._policies.keys())
        out: list[dict[str, Any]] = []
        for gkey in keys:
            lk = self._get_lock(gkey)
            with lk:
                pol = self._policies.get(gkey)
                if pol is not None:
                    out.append(pol.to_dict())
        return out

    def restore_from_store(self) -> list[ExitPolicy]:
        """Restore all active ExitPolicies persisted in SQLite position_guards."""
        rows = self.state_store.list_position_guards(active_only=True)
        restored: list[ExitPolicy] = []
        for row in rows:
            pdict = row.get("policy")
            if not isinstance(pdict, dict) or not pdict.get("symbol"):
                continue
            try:
                pol = ExitPolicy.from_dict(pdict)
            except Exception:
                continue
            if pol.stage == "CLOSED":
                continue
            self.register_policy(pol, persist=False, create_control_shadow=False)
            restored.append(pol)
        return restored

    def mark_trim_filled(
        self,
        guard_key: str,
        *,
        realized_pnl: float = 0.0,
        remaining_qty: float | None = None,
    ) -> ExitPolicy | None:
        """Record TP1 trim fill & realized PnL so peak_combined_pnl remains continuous."""
        gkey = guard_key.strip()
        lk = self._get_lock(gkey)
        with lk:
            pol = self._policies.get(gkey)
            if pol is None:
                return None
            pol.trim_filled = True
            pol.realized_pnl_so_far = round(pol.realized_pnl_so_far + float(realized_pnl), 6)
            if remaining_qty is not None:
                pol.position_qty = max(0.0, float(remaining_qty))
            pol.peak_combined_pnl = max(pol.peak_combined_pnl, pol.realized_pnl_so_far)
            self._persist_policy(pol, full_upsert=False)
            return pol

    # ------------------------------------------------------------------
    # Control Shadow (1:1 LEGACY_FIXED_BE A/B Counterfactual)
    # ------------------------------------------------------------------

    def ensure_control_shadow(self, policy: ExitPolicy) -> dict[str, Any] | None:
        """Idempotently record 1 LEGACY_FIXED_BE shadow trade for live A/B comparison."""
        if policy.entry_price <= 0.0 or policy.initial_sl <= 0.0:
            return None
        sid = f"ctrl_{policy.guard_key}_{int(policy.entry_price * 100)}"
        existing = self.state_store.get_shadow_trade(sid)
        if existing is not None:
            policy.control_shadow_id = sid
            return existing

        is_long = policy.is_long
        sign = 1.0 if is_long else -1.0
        unit_r = (
            policy.unit_r_px
            if policy.unit_r_px > 0.0
            else abs(policy.entry_price - policy.initial_sl)
        )
        fee_buf = policy.fee_buffer_bps / 10_000.0
        legacy_be_trigger = round(policy.entry_price + sign * 1.2 * unit_r, 8)
        legacy_be_sl = (
            round(float(policy.be_sl), 8)
            if (policy.be_sl is not None and float(policy.be_sl) > 0.0)
            else round(policy.entry_price * (1.0 + sign * fee_buf), 8)
        )
        legacy_tp = (
            round(float(policy.trim_price), 8)
            if (policy.trim_price is not None and float(policy.trim_price) > 0.0)
            else round(policy.entry_price + sign * 2.0 * unit_r, 8)
        )
        meta = {
            "sim_mode": "LEGACY_FIXED_BE",
            "guard_key": policy.guard_key,
            "policy_version": policy.policy_version,
            "legacy_be_trigger": legacy_be_trigger,
            "legacy_be_sl": legacy_be_sl,
            "virtual_sl": policy.initial_sl,
            "be_triggered": False,
        }
        try:
            rec = self.state_store.add_shadow_trade(
                shadow_id=sid,
                hypothesis_id="exit_policy_m2_champ_ab",
                variant="LEGACY_FIXED_BE",
                symbol=policy.symbol,
                side="LONG" if is_long else "SHORT",
                entry_price=policy.entry_price,
                stop_loss=policy.initial_sl,
                take_profit=legacy_tp,
                qty=policy.position_qty,
                note=f"Auto A/B control for {policy.guard_key} ({policy.policy_version})",
                meta=meta,
            )
            policy.control_shadow_id = sid
            return rec
        except sqlite3.IntegrityError:
            policy.control_shadow_id = sid
            return self.state_store.get_shadow_trade(sid)

    # ------------------------------------------------------------------
    # ATR Refresh (15m/1h cadence, active symbols only, offline-injectable)
    # ------------------------------------------------------------------

    def inject_atr(self, symbol: str, atr_1h: float, now_s: float | None = None) -> None:
        """Directly inject 1h ATR for a symbol (zero network calls; ideal for unit tests)."""
        sym = symbol.strip().upper()
        val = max(0.0, float(atr_1h))
        ts = float(now_s) if now_s is not None else time.time()
        if val <= 0.0:
            return
        self._atr_cache[sym] = (val, ts)
        with self._registry_lock:
            keys = [k for k, p in self._policies.items() if p.symbol == sym and p.stage != "CLOSED"]
        for gkey in keys:
            lk = self._get_lock(gkey)
            with lk:
                pol = self._policies.get(gkey)
                if pol is not None:
                    pol.atr_1h = val
                    pol.atr_updated_ts = ts

    def refresh_atr_if_due(
        self,
        symbol: str,
        now_s: float | None = None,
        *,
        force: bool = False,
    ) -> float | None:
        """Fetch 1h klines at most once per refresh interval for active symbols only."""
        sym = symbol.strip().upper()
        ts = float(now_s) if now_s is not None else time.time()

        with self._registry_lock:
            active_keys = [
                k for k, p in self._policies.items() if p.symbol == sym and p.stage != "CLOSED"
            ]
        if not active_keys and not force:
            return None

        cached = self._atr_cache.get(sym)
        if not force and cached is not None:
            cached_atr, cached_ts = cached
            if cached_atr > 0.0 and (ts - cached_ts) < self._atr_refresh_interval_s:
                return cached_atr

        # Check if all active policies already carry a fresh injected atr_1h
        if not force and active_keys:
            pol_atrs: list[float] = []
            all_fresh = True
            for gkey in active_keys:
                pol = self._policies.get(gkey)
                if pol is None:
                    continue
                if pol.atr_1h > 0.0 and (
                    pol.atr_updated_ts <= 0.0 or (ts - pol.atr_updated_ts) < self._atr_refresh_interval_s
                ):
                    pol_atrs.append(pol.atr_1h)
                else:
                    all_fresh = False
                    break
            if all_fresh and pol_atrs:
                self._atr_cache[sym] = (pol_atrs[0], ts)
                return pol_atrs[0]

        client: BinanceClient | None = None
        own_client = False
        try:
            if self._client_factory is not None:
                client = self._client_factory()
            else:
                client = BinanceClient(self.settings)
                own_client = True
            klines = client.get_futures_klines(sym, "1h", limit=20)
            atr_val = _compute_atr_from_klines(klines, period=14)
            if atr_val <= 0.0:
                return cached[0] if cached else None
            self._atr_cache[sym] = (atr_val, ts)
            for gkey in active_keys:
                lk = self._get_lock(gkey)
                with lk:
                    pol = self._policies.get(gkey)
                    if pol is not None:
                        pol.atr_1h = round(atr_val, 8)
                        pol.atr_updated_ts = ts
                        try:
                            self._persist_policy(pol, full_upsert=False)
                        except Exception:
                            pass
            return atr_val
        except Exception:
            return cached[0] if cached else None
        finally:
            if own_client and client is not None:
                try:
                    client.close()
                except Exception:
                    pass

    # ------------------------------------------------------------------
    # SL Execution Bridge (Planner + -2021 Silent Skip Immunity)
    # ------------------------------------------------------------------

    def _call_planner_move_sl(
        self,
        planner: Any,
        *,
        symbol: str,
        stop_price: float,
        position_side: str,
        user_approval: str,
    ) -> Any:
        fn = getattr(planner, "move_futures_stop_loss", None)
        if callable(fn):
            sig = inspect.signature(fn)
            params = sig.parameters
            has_var_kw = any(p.kind == inspect.Parameter.VAR_KEYWORD for p in params.values())
            kwargs: dict[str, Any] = {}
            if "symbol" in params or has_var_kw:
                kwargs["symbol"] = symbol
            if "stop_price" in params:
                kwargs["stop_price"] = stop_price
            elif "new_sl" in params:
                kwargs["new_sl"] = stop_price
            elif "stopPrice" in params:
                kwargs["stopPrice"] = stop_price
            elif has_var_kw:
                kwargs["stop_price"] = stop_price
            if "position_side" in params:
                kwargs["position_side"] = position_side
            elif "positionSide" in params:
                kwargs["positionSide"] = position_side
            elif has_var_kw:
                kwargs["position_side"] = position_side
            if "user_approval" in params or has_var_kw:
                kwargs["user_approval"] = user_approval
            if "is_profit_ratchet" in params or has_var_kw:
                kwargs["is_profit_ratchet"] = True
            return fn(**kwargs)

        plan = planner.create_plan(
            action="move_futures_stop_loss",
            market="FUTURES",
            symbol=symbol,
            params={
                "stopPrice": stop_price,
                "positionSide": position_side,
                "is_profit_ratchet": True,
            },
        )
        return planner.execute_plan(plan.plan_id, user_approval=user_approval)

    def _execute_move_sl(
        self,
        policy: ExitPolicy,
        target_stage: str,
        candidate_sl: float,
        mark_px: float,
        ts: float,
    ) -> dict[str, Any]:
        rounded_sl = _round_price_tick(candidate_sl, policy.tick_size)
        approval = (
            policy.user_approval
            or f"LiveExitEngine({policy.policy_version}) {policy.stage}->{target_stage}"
        )

        own_client: BinanceClient | None = None
        try:
            if self._planner_factory is not None:
                planner = self._planner_factory()
            else:
                if self._client_factory is not None:
                    client = self._client_factory()
                else:
                    client = BinanceClient(self.settings)
                    own_client = client
                planner = ActionPlanner(client, self.settings)

            res = self._call_planner_move_sl(
                planner,
                symbol=policy.symbol,
                stop_price=rounded_sl,
                position_side=policy.position_side,
                user_approval=approval,
            )

            if isinstance(res, dict) and (
                res.get("skipped") is True
                or str(res.get("status") or "").upper() == "SKIPPED_IMMEDIATE_TRIGGER"
                or res.get("code") == -2021
            ):
                return {
                    "guard_key": policy.guard_key,
                    "symbol": policy.symbol,
                    "action": "SKIPPED_IMMEDIATE_TRIGGER",
                    "skipped": True,
                    "attempted_sl": rounded_sl,
                    "current_sl": policy.current_sl,
                    "stage": policy.stage,
                    "mark_price": mark_px,
                    "response": res,
                }

            prev_stage = policy.stage
            prev_sl = policy.current_sl
            policy.stage = target_stage
            policy.current_sl = rounded_sl
            policy.last_move_ts = ts
            policy.move_count += 1
            self._persist_policy(policy, full_upsert=False)
            return {
                "guard_key": policy.guard_key,
                "symbol": policy.symbol,
                "action": "SL_MOVED",
                "from_stage": prev_stage,
                "to_stage": target_stage,
                "prev_sl": prev_sl,
                "new_sl": rounded_sl,
                "mark_price": mark_px,
                "move_count": policy.move_count,
                "response": res,
            }
        except Exception as exc:
            if _is_immediate_trigger_error(exc):
                policy.warnings.append(
                    f"skip_-2021@{rounded_sl}(mark={mark_px})"
                )
                policy.warnings = policy.warnings[-20:]
                return {
                    "guard_key": policy.guard_key,
                    "symbol": policy.symbol,
                    "action": "SKIPPED_IMMEDIATE_TRIGGER",
                    "skipped": True,
                    "attempted_sl": rounded_sl,
                    "current_sl": policy.current_sl,
                    "stage": policy.stage,
                    "mark_price": mark_px,
                    "error": str(exc),
                }
            policy.warnings.append(f"move_sl_err: {exc}")
            policy.warnings = policy.warnings[-20:]
            return {
                "guard_key": policy.guard_key,
                "symbol": policy.symbol,
                "action": "MOVE_SL_ERROR",
                "skipped": False,
                "attempted_sl": rounded_sl,
                "current_sl": policy.current_sl,
                "stage": policy.stage,
                "mark_price": mark_px,
                "error": str(exc),
            }
        finally:
            if own_client is not None:
                try:
                    own_client.close()
                except Exception:
                    pass

    # ------------------------------------------------------------------
    # 0-REST-Weight Mark Batch Processor
    # ------------------------------------------------------------------

    @staticmethod
    def _is_strictly_better_sl(is_long: bool, candidate_sl: float, current_sl: float) -> bool:
        if candidate_sl <= 0.0:
            return False
        if is_long:
            return candidate_sl > current_sl + 1e-12
        return candidate_sl < current_sl - 1e-12

    @staticmethod
    def _compute_chandelier_sl(policy: ExitPolicy, ref_extreme: float) -> float:
        if ref_extreme <= 0.0:
            return 0.0
        k_dist = policy.chandelier_k_atr * policy.atr_1h if policy.atr_1h > 0.0 else 0.0
        cb_dist = ref_extreme * (policy.min_trail_cb_pct / 100.0) if policy.min_trail_cb_pct > 0.0 else 0.0
        dist = max(k_dist, cb_dist)
        if dist <= 0.0:
            return 0.0
        return (ref_extreme - dist) if policy.is_long else (ref_extreme + dist)

    def _evaluate_policy_tick(
        self,
        policy: ExitPolicy,
        rec: dict[str, Any],
        ts: float,
    ) -> dict[str, Any] | None:
        if policy.stage == "CLOSED":
            return None

        mark_px = _safe_float(rec.get("mark_price"))
        if mark_px <= 0.0:
            return None

        is_long = policy.is_long
        gkey = policy.guard_key

        if gkey not in self._stage_ticks:
            self._init_runtime_state(policy)
        ticks = self._stage_ticks[gkey]
        recent = self._recent_marks[gkey]
        if recent.maxlen != max(1, policy.confirm_ticks):
            recent = deque(recent, maxlen=max(1, policy.confirm_ticks))
            self._recent_marks[gkey] = recent

        # 1. Update extremes & peak_combined_pnl = realized_pnl_so_far + unrealized
        extreme_changed = False
        if policy.peak_price <= 0.0 or mark_px > policy.peak_price:
            policy.peak_price = mark_px
            extreme_changed = True
        if policy.trough_price <= 0.0 or mark_px < policy.trough_price:
            policy.trough_price = mark_px
            extreme_changed = True

        if policy.position_qty > 0.0:
            signed_diff = (mark_px - policy.entry_price) if is_long else (policy.entry_price - mark_px)
            unrealized = signed_diff * policy.position_qty
        elif "unrealized_pnl" in rec and rec["unrealized_pnl"] is not None:
            unrealized = _safe_float(rec["unrealized_pnl"])
        else:
            unrealized = 0.0
        combined_pnl = round(policy.realized_pnl_so_far + unrealized, 6)
        if combined_pnl > policy.peak_combined_pnl + 1e-9:
            policy.peak_combined_pnl = combined_pnl
            extreme_changed = True

        # Update anti-wick sustained extreme once confirm_ticks consecutive prices hold
        recent.append(mark_px)
        if len(recent) >= policy.confirm_ticks:
            if is_long:
                sustained = min(recent)
                prev_conf = self._confirmed_extreme.get(gkey, policy.entry_price)
                if sustained > prev_conf:
                    self._confirmed_extreme[gkey] = sustained
            else:
                sustained = max(recent)
                prev_conf = self._confirmed_extreme.get(gkey, policy.entry_price)
                if prev_conf <= 0.0 or sustained < prev_conf:
                    self._confirmed_extreme[gkey] = sustained

        def _hit(trigger: float | None) -> bool:
            if trigger is None or float(trigger) <= 0.0:
                return False
            return (mark_px >= float(trigger)) if is_long else (mark_px <= float(trigger))

        min_step = max(
            policy.min_step_atr * policy.atr_1h,
            policy.min_step_pct * mark_px,
        )

        # 2. Strict monotonic 4-stage state machine: INIT -> HALF_RISK -> BE -> CHANDELIER
        target_stage: str | None = None
        candidate_sl: float | None = None

        if policy.stage == "INIT":
            if _hit(policy.be_trigger) and policy.be_sl is not None:
                ticks["BE"] += 1
            else:
                ticks["BE"] = 0

            if _hit(policy.half_risk_trigger) and policy.half_risk_sl is not None:
                ticks["HALF_RISK"] += 1
            else:
                ticks["HALF_RISK"] = 0

            if ticks["BE"] >= policy.confirm_ticks and policy.be_sl is not None:
                cand = float(policy.be_sl)
                if self._is_strictly_better_sl(is_long, cand, policy.current_sl):
                    target_stage = "BE"
                    candidate_sl = cand
            elif ticks["HALF_RISK"] >= policy.confirm_ticks and policy.half_risk_sl is not None:
                cand = float(policy.half_risk_sl)
                if self._is_strictly_better_sl(is_long, cand, policy.current_sl):
                    target_stage = "HALF_RISK"
                    candidate_sl = cand

        elif policy.stage == "HALF_RISK":
            if _hit(policy.be_trigger) and policy.be_sl is not None:
                ticks["BE"] += 1
            else:
                ticks["BE"] = 0

            if ticks["BE"] >= policy.confirm_ticks and policy.be_sl is not None:
                cand = float(policy.be_sl)
                if self._is_strictly_better_sl(is_long, cand, policy.current_sl):
                    target_stage = "BE"
                    candidate_sl = cand

        elif policy.stage == "BE":
            conf_ext = self._confirmed_extreme.get(
                gkey, policy.peak_price if is_long else policy.trough_price
            )
            probe_ext = max(conf_ext, mark_px) if is_long else (
                min(conf_ext, mark_px) if conf_ext > 0.0 else mark_px
            )
            probe_chand_sl = self._compute_chandelier_sl(policy, probe_ext)
            conf_chand_sl = self._compute_chandelier_sl(policy, conf_ext)
            lock_hit = _hit(policy.lock_trigger)
            trim_gate_open = (
                policy.trim_filled
                or policy.trim_price is None
                or _hit(policy.trim_price)
            )
            gate_open = lock_hit if policy.lock_trigger is not None else trim_gate_open

            probe_cand = probe_chand_sl
            if lock_hit and policy.lock_sl is not None and float(policy.lock_sl) > 0.0:
                lsl = float(policy.lock_sl)
                if probe_cand <= 0.0:
                    probe_cand = lsl
                else:
                    probe_cand = max(probe_cand, lsl) if is_long else min(probe_cand, lsl)

            probe_step_ok = (
                probe_cand > 0.0
                and self._is_strictly_better_sl(is_long, probe_cand, policy.current_sl)
                and (
                    (lock_hit and policy.lock_sl is not None)
                    or abs(probe_cand - policy.current_sl) >= min_step - 1e-12
                )
            )
            if gate_open and probe_step_ok:
                ticks["CHANDELIER"] += 1
            else:
                ticks["CHANDELIER"] = 0

            if ticks["CHANDELIER"] >= policy.confirm_ticks:
                final_cand = conf_chand_sl
                if lock_hit and policy.lock_sl is not None and float(policy.lock_sl) > 0.0:
                    lsl = float(policy.lock_sl)
                    if final_cand <= 0.0:
                        final_cand = lsl
                    else:
                        final_cand = max(final_cand, lsl) if is_long else min(final_cand, lsl)
                if (
                    final_cand > 0.0
                    and self._is_strictly_better_sl(is_long, final_cand, policy.current_sl)
                    and (
                        (lock_hit and policy.lock_sl is not None)
                        or abs(final_cand - policy.current_sl) >= min_step - 1e-12
                    )
                ):
                    target_stage = "CHANDELIER"
                    candidate_sl = final_cand

        elif policy.stage == "CHANDELIER":
            conf_ext = self._confirmed_extreme.get(
                gkey, policy.peak_price if is_long else policy.trough_price
            )
            cand = self._compute_chandelier_sl(policy, conf_ext)
            cooldown_ok = (policy.last_move_ts <= 0.0) or ((ts - policy.last_move_ts) >= policy.cooldown_s - 1e-9)
            step_ok = (
                cand > 0.0
                and self._is_strictly_better_sl(is_long, cand, policy.current_sl)
                and abs(cand - policy.current_sl) >= min_step - 1e-12
            )
            if cooldown_ok and step_ok:
                target_stage = "CHANDELIER"
                candidate_sl = cand

        if target_stage is not None and candidate_sl is not None:
            # Enforce strict stage monotonicity
            if STAGE_ORDER[target_stage] < STAGE_ORDER[policy.stage]:
                return None
            return self._execute_move_sl(policy, target_stage, candidate_sl, mark_px, ts)

        if extreme_changed:
            try:
                self._persist_policy(policy, full_upsert=False)
            except Exception:
                pass
        return None

    def on_mark_batch(
        self,
        batch: dict[str, dict[str, Any]],
        *,
        now_s: float | None = None,
    ) -> list[dict[str, Any]]:
        """Process a `!markPrice@arr@1s` batch with zero REST weight."""
        if not batch:
            return []

        norm_batch: dict[str, dict[str, Any]] = {}
        for k, v in batch.items():
            if isinstance(v, dict):
                norm_batch[str(k).strip().upper()] = v

        with self._registry_lock:
            matched_keys = [
                gkey
                for gkey, pol in self._policies.items()
                if pol.stage != "CLOSED" and pol.symbol in norm_batch
            ]

        events: list[dict[str, Any]] = []
        for gkey in matched_keys:
            lk = self._get_lock(gkey)
            with lk:
                pol = self._policies.get(gkey)
                if pol is None or pol.stage == "CLOSED":
                    continue
                rec = norm_batch.get(pol.symbol)
                if rec is None:
                    continue
                if now_s is not None:
                    ts = float(now_s)
                else:
                    ts_ms = _safe_float(rec.get("ts_ms"), 0.0)
                    ts = (ts_ms / 1000.0) if ts_ms > 0.0 else time.time()
                ev = self._evaluate_policy_tick(pol, rec, ts)
                if ev is not None:
                    events.append(ev)
        return events
