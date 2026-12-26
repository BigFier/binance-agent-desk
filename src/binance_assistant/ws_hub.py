from __future__ import annotations

import asyncio
import json
import random
import threading
import time
from collections import deque
from datetime import datetime, timezone
from typing import Any, Awaitable, Callable, Iterable

import websockets

from .client import ApprovalToken, BinanceApiError, BinanceClient
from .config import Settings
from .planner import ActionPlanner, _compute_payload_hash
from .state_store import DeskStateStore, default_state_store

MAINNET_FSTREAM_WS = "wss://fstream.binance.com"
TESTNET_FSTREAM_WS = "wss://stream.binancefuture.com"

LISTEN_KEY_KEEPALIVE_SECONDS = 25 * 60.0       # Refresh listenKey every 25m (<60m expiry)
PROACTIVE_RECONNECT_SECONDS = 23.5 * 3600.0    # Planned reconnect before Binance 24h cutoff
DEGRADED_THRESHOLD_SECONDS = 5.0               # Switch to DEGRADED_REST if disconnected >5s
RECONCILE_INTERVAL_SECONDS = 60.0              # Lightweight REST reconciliation cadence

CallbackFn = Callable[[dict[str, Any]], Any | Awaitable[Any]]


EVENT_PRUNE_INTERVAL_SECONDS = 3600.0          # Hourly agent_events retention sweep
RADAR_MIN_DEDUPE_SECONDS = 300.0               # Whitelisted symbol cooldown floor (anti wakeup storm)
RADAR_ACTIVE_SYMBOLS_TTL_SECONDS = 5.0         # Cache provider (SQLite) lookups

# Top liquid / core-desk symbols that may always alert (bases; USDT suffix is added automatically)
CORE_RADAR_WHITELIST_BASES: tuple[str, ...] = (
    "BTC", "ETH", "SOL", "BNB", "XRP", "DOGE", "ADA", "AVAX", "LINK", "SUI",
    "XAU", "XAG", "MU", "NVDA", "META", "AMD", "TSLA", "AAPL", "MSFT", "GOOGL",
)
_QUOTE_SUFFIXES: tuple[str, ...] = ("USDT", "USDC", "BUSD")


def _norm_radar_symbol(raw: Any) -> str:
    s = str(raw or "").strip().upper()
    if not s:
        return ""
    if any(s.endswith(q) for q in _QUOTE_SUFFIXES):
        return s
    return f"{s}USDT"


DEFAULT_CORE_RADAR_WHITELIST: frozenset[str] = frozenset(
    _norm_radar_symbol(b) for b in CORE_RADAR_WHITELIST_BASES
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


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


async def _invoke_callback(cb: CallbackFn, payload: dict[str, Any]) -> None:
    if asyncio.iscoroutinefunction(cb):
        await cb(payload)
    else:
        res = await asyncio.to_thread(cb, payload)
        if asyncio.iscoroutine(res):
            await res


class MicrostructureRadar:
    """Zero-REST-weight real-time radar over `!markPrice@arr@1s` and `!forceOrder@arr`.

    Detects:
      1. 3-minute basis jumps (`>= basis_jump_bps`, default 30 bps) -> `P1_BASIS_JUMP`
      2. 60-second liquidation cascade clusters (relative cluster + 1m price excursion,
         or extreme single-minute notional) -> `P1_LIQ_SPIKE`
    Applies strict 10-minute per-symbol deduplication to prevent wakeup storms.

    Whitelist gate (v7): alerts are emitted ONLY for `active_symbols` =
    open positions ∪ live OCO legs (via `active_symbols_provider`) ∪ the core liquid whitelist.
    Any other contract is suppressed (in-memory counter only; never reaches `agent_events`).
    """

    def __init__(
        self,
        state_store: DeskStateStore | None = None,
        *,
        basis_jump_bps: float = 30.0,
        basis_abs_floor_bps: float = 20.0,
        basis_window_seconds: float = 180.0,
        min_liq_events: int = 3,
        min_liq_notional_usdt: float = 150_000.0,
        min_liq_price_move_pct: float = 1.2,
        extreme_liq_notional_usdt: float = 1_000_000.0,
        liq_window_seconds: float = 60.0,
        dedupe_seconds: float = 600.0,
        active_symbols_provider: Callable[[], Iterable[str]] | None = None,
        core_whitelist: Iterable[str] | None = None,
        whitelist_gate: bool = True,
    ) -> None:
        self.state_store = state_store
        self.whitelist_gate = bool(whitelist_gate)
        self.active_symbols_provider = active_symbols_provider
        self.core_whitelist: frozenset[str] = (
            frozenset(s for s in (_norm_radar_symbol(x) for x in core_whitelist) if s)
            if core_whitelist is not None
            else DEFAULT_CORE_RADAR_WHITELIST
        )
        self._extra_active: set[str] = set()
        self._active_cache: frozenset[str] = frozenset()
        self._active_cache_ts: float = 0.0
        self.suppressed_non_whitelist: int = 0
        self._suppressed_by_symbol: dict[str, int] = {}
        self.basis_jump_bps = float(basis_jump_bps)
        self.basis_abs_floor_bps = float(basis_abs_floor_bps)
        self.basis_window_seconds = float(basis_window_seconds)
        self.min_liq_events = int(min_liq_events)
        self.min_liq_notional_usdt = float(min_liq_notional_usdt)
        self.min_liq_price_move_pct = float(min_liq_price_move_pct)
        self.extreme_liq_notional_usdt = float(extreme_liq_notional_usdt)
        self.liq_window_seconds = float(liq_window_seconds)
        self.dedupe_seconds = max(RADAR_MIN_DEDUPE_SECONDS, float(dedupe_seconds))

        # sym -> deque[(ts_s, mark_px, basis_bps)]
        self._mark_hist: dict[str, deque[tuple[float, float, float]]] = {}
        # (sym, side) -> deque[(ts_s, notional_usdt, price)]
        self._liq_hist: dict[tuple[str, str], deque[tuple[float, float, float]]] = {}
        # dedupe_key -> last_emitted_ts_s (in-memory fast gate before touching SQLite)
        self._last_alert_ts: dict[str, float] = {}
        self.alerts_emitted: int = 0

    def set_active_symbols_provider(self, provider: Callable[[], Iterable[str]] | None) -> None:
        self.active_symbols_provider = provider
        self._active_cache_ts = 0.0

    def set_active_symbols(self, symbols: Iterable[str]) -> None:
        """Statically inject extra active symbols (positions / OCO legs) on top of the core whitelist."""
        self._extra_active = {s for s in (_norm_radar_symbol(x) for x in symbols) if s}
        self._active_cache_ts = 0.0

    def active_symbols(self, now_s: float | None = None) -> frozenset[str]:
        """Current alert whitelist = core ∪ injected ∪ provider(positions ∪ active OCO legs)."""
        ts = now_s if now_s is not None else time.time()
        if self.active_symbols_provider is not None and (
            self._active_cache_ts <= 0.0
            or abs(ts - self._active_cache_ts) >= RADAR_ACTIVE_SYMBOLS_TTL_SECONDS
        ):
            try:
                dyn = {
                    s
                    for s in (_norm_radar_symbol(x) for x in (self.active_symbols_provider() or []))
                    if s
                }
            except Exception:
                dyn = set(self._active_cache - self.core_whitelist - self._extra_active)
            self._active_cache = frozenset(dyn)
            self._active_cache_ts = ts
        return frozenset(self.core_whitelist | self._extra_active | self._active_cache)

    def is_symbol_allowed(self, sym: str, now_s: float | None = None) -> bool:
        if not self.whitelist_gate:
            return True
        return str(sym or "").upper() in self.active_symbols(now_s)

    def _suppress(self, sym: str) -> None:
        self.suppressed_non_whitelist += 1
        self._suppressed_by_symbol[sym] = self._suppressed_by_symbol.get(sym, 0) + 1
        if len(self._suppressed_by_symbol) > 2000:
            self._suppressed_by_symbol.clear()

    def _can_emit(self, dedupe_key: str, now_s: float) -> bool:
        prev = self._last_alert_ts.get(dedupe_key)
        if prev is not None and (now_s - prev) < self.dedupe_seconds:
            return False
        self._last_alert_ts[dedupe_key] = now_s
        return True

    def on_mark_prices(
        self,
        mark_map: dict[str, dict[str, Any]],
        *,
        now_s: float | None = None,
    ) -> list[dict[str, Any]]:
        """Process a batch of `!markPrice@arr@1s` readings; return any basis-jump alerts."""
        ts = now_s if now_s is not None else time.time()
        alerts: list[dict[str, Any]] = []
        cutoff = ts - self.basis_window_seconds
        allowed = self.active_symbols(ts) if self.whitelist_gate else None

        for sym, rec in mark_map.items():
            mark_px = _safe_float(rec.get("mark_price"))
            index_px = _safe_float(rec.get("index_price"))
            if mark_px <= 0 or index_px <= 0:
                continue
            basis_bps = (mark_px - index_px) / index_px * 10_000.0
            dq = self._mark_hist.get(sym)
            if dq is None:
                dq = deque(maxlen=64)
                self._mark_hist[sym] = dq

            # Sample at most once every 3s per symbol to keep memory compact across 300+ symbols
            if not dq or (ts - dq[-1][0]) >= 3.0:
                dq.append((ts, mark_px, basis_bps))
            while dq and dq[0][0] < cutoff:
                dq.popleft()

            if len(dq) >= 2:
                base_ts, base_px, base_basis = dq[0]
                delta_bps = basis_bps - base_basis
                if (
                    abs(delta_bps) >= self.basis_jump_bps
                    and abs(basis_bps) >= self.basis_abs_floor_bps
                ):
                    if allowed is not None and sym not in allowed:
                        self._suppress(sym)
                        continue
                    dkey = f"basis:{sym}"
                    if self._can_emit(dkey, ts):
                        alert = {
                            "event_type": "P1_BASIS_JUMP",
                            "priority": "P1_ACTIONABLE",
                            "symbol": sym,
                            "dedupe_key": dkey,
                            "payload": {
                                "symbol": sym,
                                "mark_price": mark_px,
                                "index_price": index_px,
                                "basis_bps": round(basis_bps, 2),
                                "delta_basis_bps": round(delta_bps, 2),
                                "window_seconds": round(max(1.0, ts - base_ts), 1),
                                "price_change_pct": round((mark_px - base_px) / base_px * 100.0, 3)
                                if base_px > 0
                                else 0.0,
                                "funding_rate": rec.get("funding_rate"),
                            },
                        }
                        self.alerts_emitted += 1
                        alerts.append(alert)
        return alerts

    def _price_move_60s_pct(self, sym: str, cur_px: float, now_s: float) -> float:
        dq = self._mark_hist.get(sym)
        if not dq or cur_px <= 0:
            return 0.0
        cutoff = now_s - self.liq_window_seconds
        ref_px = dq[0][1]
        for t, px, _ in dq:
            if t >= cutoff:
                ref_px = px
                break
        if ref_px <= 0:
            return 0.0
        return abs(cur_px - ref_px) / ref_px * 100.0

    def on_force_order(
        self,
        event: dict[str, Any],
        *,
        now_s: float | None = None,
    ) -> dict[str, Any] | None:
        """Process a single `!forceOrder@arr` liquidation packet; return alert if threshold crossed."""
        ts = now_s if now_s is not None else time.time()
        sym = str(event.get("symbol") or "").strip().upper()
        side = str(event.get("side") or "").strip().upper()
        px = _safe_float(event.get("price"))
        qty = _safe_float(event.get("qty"))
        notional = _safe_float(event.get("notional_usdt")) or (px * qty)
        if not sym or side not in {"BUY", "SELL"} or notional <= 0:
            return None

        key = (sym, side)
        dq = self._liq_hist.get(key)
        if dq is None:
            dq = deque(maxlen=120)
            self._liq_hist[key] = dq
        dq.append((ts, notional, px))
        cutoff = ts - self.liq_window_seconds
        while dq and dq[0][0] < cutoff:
            dq.popleft()

        cluster_count = len(dq)
        cluster_notional = sum(x[1] for x in dq)
        move_pct = self._price_move_60s_pct(sym, px, ts)
        triggered = (
            cluster_notional >= self.extreme_liq_notional_usdt
            or (
                cluster_count >= self.min_liq_events
                and cluster_notional >= self.min_liq_notional_usdt
                and move_pct >= self.min_liq_price_move_pct
            )
        )
        if not triggered:
            return None
        if not self.is_symbol_allowed(sym, ts):
            self._suppress(sym)
            return None

        # SELL forceOrder = longs liquidated (flush down); BUY forceOrder = shorts liquidated (squeeze up)
        liq_side_label = "LONG_LIQUIDATED" if side == "SELL" else "SHORT_LIQUIDATED"
        dkey = f"liq:{sym}:{side}"
        if not self._can_emit(dkey, ts):
            return None

        self.alerts_emitted += 1
        return {
            "event_type": "P1_LIQ_SPIKE",
            "priority": "P1_ACTIONABLE",
            "symbol": sym,
            "dedupe_key": dkey,
            "payload": {
                "symbol": sym,
                "force_order_side": side,
                "liq_direction": liq_side_label,
                "cluster_count_60s": cluster_count,
                "cluster_notional_usdt_60s": round(cluster_notional, 2),
                "last_price": px,
                "price_move_60s_pct": round(move_pct, 3),
            },
        }


class ShadowAutoSettler:
    """Automatically settles OPEN counterfactual shadow trades using `!markPrice@arr@1s`.

    Applies realistic fill-through + slippage + asymmetric fee + holding funding drag.
    """

    def __init__(
        self,
        state_store: DeskStateStore,
        *,
        sl_slip_bps: float = 10.0,
        maker_fee: float = 0.0002,
        taker_fee: float = 0.0005,
        check_interval_seconds: float = 2.0,
    ) -> None:
        self.state_store = state_store
        self.sl_slip_bps = float(sl_slip_bps)
        self.maker_fee = float(maker_fee)
        self.taker_fee = float(taker_fee)
        self.check_interval_seconds = float(check_interval_seconds)
        self._last_check_mono: float = 0.0
        self.settled_count: int = 0

    def evaluate_once(
        self,
        mark_map: dict[str, dict[str, Any]],
        *,
        now_utc: datetime | None = None,
    ) -> list[dict[str, Any]]:
        """Synchronously inspect OPEN shadow trades against latest mark prices and settle hits."""
        if not mark_map:
            return []
        open_items = self.state_store.list_shadow_trades(status="OPEN", limit=200)
        if not open_items:
            return []

        now_dt = now_utc or datetime.now(timezone.utc)
        settled: list[dict[str, Any]] = []

        for sh in open_items:
            sym = str(sh["symbol"]).upper()
            rec = mark_map.get(sym)
            if not rec:
                continue
            mark_px = _safe_float(rec.get("mark_price"))
            if mark_px <= 0:
                continue

            is_long = str(sh["side"]).upper() == "LONG"
            ep = float(sh["entry_price"])
            sl = float(sh["stop_loss"])
            tp = float(sh["take_profit"]) if sh.get("take_profit") is not None else None
            qty = float(sh.get("qty") or 0.0)
            sl_dist = abs(ep - sl)

            # Support LEGACY_FIXED_BE counterfactual shadow simulation (virtual BE move)
            meta = dict(sh.get("meta") or {})
            eff_sl = sl
            if meta.get("sim_mode") == "LEGACY_FIXED_BE":
                be_trig = _safe_float(meta.get("legacy_be_trigger"), 0.0)
                be_sl_val = _safe_float(meta.get("legacy_be_sl"), 0.0)
                if not meta.get("be_triggered") and be_trig > 0 and be_sl_val > 0:
                    be_hit = (mark_px >= be_trig) if is_long else (mark_px <= be_trig)
                    if be_hit:
                        meta["be_triggered"] = True
                        meta["virtual_sl"] = be_sl_val
                        meta["be_triggered_at"] = now_dt.isoformat().replace("+00:00", "Z")
                        meta["be_triggered_price"] = mark_px
                        try:
                            self.state_store.update_shadow_trade_meta(sh["shadow_id"], meta)
                        except Exception:
                            pass
                v_sl = _safe_float(meta.get("virtual_sl"), 0.0)
                eff_sl = v_sl if v_sl > 0 else sl

            hit_status: str | None = None
            raw_exit: float = 0.0
            exit_fee_rate = self.taker_fee

            if is_long:
                if mark_px <= eff_sl:
                    hit_status = "HIT_SL"
                    raw_exit = eff_sl * (1.0 - self.sl_slip_bps / 10_000.0)
                    exit_fee_rate = self.taker_fee
                elif tp is not None and mark_px >= tp:
                    hit_status = "HIT_TP"
                    raw_exit = tp
                    exit_fee_rate = self.maker_fee
            else:
                if mark_px >= eff_sl:
                    hit_status = "HIT_SL"
                    raw_exit = eff_sl * (1.0 + self.sl_slip_bps / 10_000.0)
                    exit_fee_rate = self.taker_fee
                elif tp is not None and mark_px <= tp:
                    hit_status = "HIT_TP"
                    raw_exit = tp
                    exit_fee_rate = self.maker_fee

            if hit_status is None:
                continue

            # Compute funding drag over holding duration (8h intervals)
            held_hours = 0.0
            try:
                created_dt = datetime.fromisoformat(str(sh["created_at"]).replace("Z", "+00:00"))
                held_hours = max(0.0, (now_dt - created_dt).total_seconds() / 3600.0)
            except Exception:
                held_hours = 0.0

            fr = _safe_float(rec.get("funding_rate"), 0.0)
            # Long pays positive funding; short pays negative funding
            signed_fr = fr if is_long else -fr
            funding_cost = max(0.0, signed_fr) * (ep * qty) * (held_hours / 8.0) if qty > 0 else 0.0

            signed_move = (raw_exit - ep) if is_long else (ep - raw_exit)
            fee_cost = (ep * self.maker_fee + raw_exit * exit_fee_rate) * qty if qty > 0 else 0.0
            sim_pnl = round(signed_move * qty - fee_cost - funding_cost, 4) if qty > 0 else None
            eff_risk = float(sh.get("risk_usdt") or (qty * sl_dist if qty > 0 else 0.0))
            if sim_pnl is not None and eff_risk > 0:
                sim_r = round(sim_pnl / eff_risk, 3)
            elif sl_dist > 0:
                sim_r = round(signed_move / sl_dist, 3)
            else:
                sim_r = 0.0

            res = self.state_store.settle_shadow_trade(
                sh["shadow_id"],
                status=hit_status,
                exit_price=round(raw_exit, 8),
                sim_pnl_usdt=sim_pnl,
                sim_r=sim_r,
            )
            if res is not None:
                self.settled_count += 1
                settled.append(res)
        return settled

    async def maybe_evaluate_async(
        self,
        mark_map: dict[str, dict[str, Any]],
        *,
        now_s: float | None = None,
    ) -> list[dict[str, Any]]:
        now_m = now_s if now_s is not None else time.monotonic()
        if (now_m - self._last_check_mono) < self.check_interval_seconds:
            return []
        self._last_check_mono = now_m
        # Snapshot dict copy before offloading to threadpool
        snapshot = dict(mark_map)
        return await asyncio.to_thread(self.evaluate_once, snapshot)


class FastOcoOrderRouter:
    """Sub-200ms event-driven OCO fill router reacting to WS `ORDER_TRADE_UPDATE`.

    Guarantees:
      1. Lane 1 (Hard SL `STOP_MARKET closePosition=True`) + Lane 2 (cancel sibling legs)
         execute concurrently via `asyncio.to_thread` on first `PARTIALLY_FILLED` or `FILLED`.
      2. Handles Binance `-2021 Order would immediately trigger` on flash spikes: verifies
         live position and executes emergency market close + pushes `P0_CRITICAL` event.
      3. Phase B (`TP1 + Trailing + TP2`) STRICTLY waits for `FILLED` (or cancels remaining
         partial tail after `partial_settle_timeout_s`) so quantities conserve 100%.
    """

    def __init__(
        self,
        settings: Settings,
        client_factory: Callable[[], BinanceClient],
        state_store: DeskStateStore,
        *,
        on_be_handoff: Callable[[dict[str, Any]], Any] | None = None,
        guard_manager: Any | None = None,
        partial_settle_timeout_s: float = 12.0,
    ) -> None:
        self.settings = settings
        self._client_factory = client_factory
        self.state_store = state_store
        self._on_be_handoff = on_be_handoff
        self._guard_manager = guard_manager
        self.partial_settle_timeout_s = float(partial_settle_timeout_s)
        self._max_tracking_entries: int = 500
        self._group_locks: dict[str, asyncio.Lock] = {}
        self._sl_armed_orders: dict[int, None] = {}
        self._phase_b_done_orders: dict[int, None] = {}
        self._siblings_canceled_groups: dict[str, None] = {}
        self._partial_timers: dict[int, asyncio.Task[Any]] = {}

    def _track_fifo(self, store: dict[Any, Any], key: Any, val: Any = None) -> None:
        store[key] = val
        while len(store) > self._max_tracking_entries:
            store.pop(next(iter(store)), None)

    def _get_lock(self, group_id: str) -> asyncio.Lock:
        lk = self._group_locks.get(group_id)
        if lk is None:
            lk = asyncio.Lock()
            self._group_locks[group_id] = lk
            if len(self._group_locks) > self._max_tracking_entries:
                for old_gid in list(self._group_locks.keys()):
                    if old_gid != group_id and not self._group_locks[old_gid].locked():
                        self._group_locks.pop(old_gid, None)
                        if len(self._group_locks) <= self._max_tracking_entries:
                            break
        return lk

    def _place_hard_sl_or_fallback(
        self,
        cand: dict[str, Any],
        group_id: str,
        user_approval: str,
    ) -> dict[str, Any]:
        """Synchronously submit Hard SL; on -2021 immediate-trigger error, fall back safely."""
        sym = str(cand["symbol"]).upper()
        entry_side = str(cand["side"]).upper()
        closing_side = "SELL" if entry_side == "BUY" else "BUY"
        pos_side = str(cand.get("position_side") or ("LONG" if entry_side == "BUY" else "SHORT")).upper()
        sl_px = float(cand["sl"])
        plan_id = f"ws_sl_{group_id}_{cand['order_id']}"

        client = self._client_factory()
        should_close = getattr(client, "_ws_owned", False)
        try:
            token = ApprovalToken(
                plan_id=plan_id,
                payload_sha256=_compute_payload_hash(
                    "ws_fast_hard_sl",
                    "FUTURES",
                    sym,
                    {"order_id": cand["order_id"], "sl": sl_px, "positionSide": pos_side},
                ),
                user_approval=f"WS OCO({group_id}) 毫秒级补挂硬损: {user_approval}",
            )
            sl_params: dict[str, Any] = {
                "symbol": sym,
                "side": closing_side,
                "type": "STOP_MARKET",
                "stopPrice": sl_px,
                "closePosition": True,
                "workingType": "MARK_PRICE",
                "clientAlgoId": f"AI_S_{plan_id[-8:]}",
            }
            if pos_side in {"LONG", "SHORT"}:
                sl_params["positionSide"] = pos_side
            try:
                resp = client.create_futures_order(sl_params, token)
                return {"status": "HARD_SL_ARMED", "symbol": sym, "order_id": cand["order_id"], "response": resp}
            except BinanceApiError as exc:
                if exc.code == -2021 or "-2021" in str(exc):
                    # Price already breached SL during spike -> verify position and emergency close
                    fallback_detail: dict[str, Any] = {
                        "status": "SL_IMMEDIATE_TRIGGER_FALLBACK",
                        "symbol": sym,
                        "order_id": cand["order_id"],
                        "sl": sl_px,
                        "error": str(exc),
                        "emergency_closed": False,
                    }
                    try:
                        pos_rows = client.get_futures_positions(sym)
                        live_row = None
                        for r in pos_rows:
                            amt = _safe_float(r.get("positionAmt"))
                            if abs(amt) <= 1e-12:
                                continue
                            rps = str(r.get("positionSide", "BOTH")).upper()
                            if pos_side in {"LONG", "SHORT"} and rps not in {pos_side, "BOTH"}:
                                continue
                            live_row = r
                            break
                        if live_row is not None:
                            amt = abs(_safe_float(live_row.get("positionAmt")))
                            close_params: dict[str, Any] = {
                                "symbol": sym,
                                "side": closing_side,
                                "type": "MARKET",
                                "quantity": amt,
                            }
                            if pos_side in {"LONG", "SHORT"}:
                                close_params["positionSide"] = pos_side
                            else:
                                close_params["reduceOnly"] = True
                            close_resp = client.create_futures_order(close_params, token)
                            fallback_detail["emergency_closed"] = True
                            fallback_detail["close_response"] = close_resp
                    except Exception as close_exc:
                        fallback_detail["emergency_close_error"] = str(close_exc)

                    self.state_store.push_event(
                        "SL_IMMEDIATE_TRIGGER_FALLBACK",
                        fallback_detail,
                        priority="P0_CRITICAL",
                        symbol=sym,
                    )
                    return fallback_detail
                raise
        finally:
            if should_close:
                try:
                    client.close()
                except Exception:
                    pass

    def _cancel_sibling_sync(self, sibling: dict[str, Any], group_id: str) -> dict[str, Any]:
        client = self._client_factory()
        should_close = getattr(client, "_ws_owned", False)
        try:
            planner = ActionPlanner(client, self.settings)
            res = planner.quick_cancel(
                sibling["symbol"],
                int(sibling["order_id"]),
                f"WS OCO({group_id}) 槽位成交，并发秒撤兄弟单",
                is_algo=False,
                clear_annotation=True,
            )
            return {"symbol": sibling["symbol"], "order_id": int(sibling["order_id"]), "status": "CANCELED", "detail": res}
        except Exception as exc:
            return {"symbol": sibling["symbol"], "order_id": int(sibling["order_id"]), "status": "CANCEL_ERR", "error": str(exc)}
        finally:
            if should_close:
                try:
                    client.close()
                except Exception:
                    pass

    def _arm_phase_b_sync(
        self,
        cand: dict[str, Any],
        group_id: str,
        user_approval: str,
        cancel_unfilled_tail: bool = False,
        register_cockpit_be: bool = True,
    ) -> dict[str, Any]:
        """Attach TP1 + TP2 (and optional legacy trailing only when register_cockpit_be=False) after full fill."""
        client = self._client_factory()
        should_close = getattr(client, "_ws_owned", False)
        try:
            planner = ActionPlanner(client, self.settings)
            if cancel_unfilled_tail:
                try:
                    planner.quick_cancel(
                        cand["symbol"],
                        int(cand["order_id"]),
                        f"WS OCO({group_id}) 部分成交超时，先撤余单再按真实仓位挂 Phase B",
                        is_algo=False,
                    )
                except Exception:
                    pass

            # Hard lock: when M2_Champ / cockpit BE is enabled, NEVER fall back eff_trail_act to tp1
            # and unconditionally disable cloud TRAILING_STOP_MARKET to prevent dual-brain conflict.
            if register_cockpit_be:
                allow_cloud_trailing = False
                eff_trail_act = None
                eff_trail_cb = None
                eff_trail_cb2 = None
            else:
                raw_cb = (
                    cand.get("trail_cb")
                    if cand.get("trail_cb") is not None
                    else cand.get("trail_cb1")
                )
                raw_act = cand.get("trail_activate")
                allow_cloud_trailing = (raw_cb is not None) or (raw_act is not None)
                eff_trail_act = (
                    raw_act if raw_act is not None else cand.get("tp1")
                ) if allow_cloud_trailing else None
                eff_trail_cb = raw_cb if allow_cloud_trailing else None
                eff_trail_cb2 = cand.get("trail_cb2") if allow_cloud_trailing else None

            prot = planner.protect_position(
                symbol=cand["symbol"],
                stop_loss=float(cand["sl"]),
                user_approval=f"WS OCO({group_id}) 满仓补齐 Phase B: {user_approval}",
                tp1=cand.get("tp1"),
                tp2=cand.get("tp2"),
                tp1_ratio=float(cand.get("tp1_ratio", 0.35)),
                trail_activate=eff_trail_act,
                trail_cb=eff_trail_cb,
                trail_cb2=eff_trail_cb2,
                position_side=cand.get("position_side"),
                replace_sl=False,
                skip_hard_sl=True,
                be_sl=cand.get("be_sl"),
                allow_trailing_fallback=True,
                allow_cloud_trailing=allow_cloud_trailing,
            )
            if isinstance(prot, dict):
                tp1_ord = (prot.get("orders") or {}).get("tp1")
                if isinstance(tp1_ord, dict):
                    aid = tp1_ord.get("algoId") if tp1_ord.get("algoId") is not None else tp1_ord.get("orderId")
                    if aid is not None:
                        try:
                            aid_int = int(aid)
                            if aid_int > 0:
                                cand["tp1_order_id"] = aid_int
                        except (TypeError, ValueError):
                            pass
            if register_cockpit_be and self._on_be_handoff is not None and (
                cand.get("sl") is not None
                or cand.get("be_trigger") is not None
                or cand.get("lock_trigger") is not None
            ):
                try:
                    self._on_be_handoff(cand)
                except Exception:
                    pass
            return {"status": "PHASE_B_ARMED", "symbol": cand["symbol"], "order_id": cand["order_id"], "result": prot}
        except Exception as exc:
            return {"status": "PHASE_B_ERR", "symbol": cand["symbol"], "order_id": cand["order_id"], "error": str(exc)}
        finally:
            if should_close:
                try:
                    client.close()
                except Exception:
                    pass

    async def on_order_update(self, order_event: dict[str, Any]) -> dict[str, Any] | None:
        """Handle normalized `ORDER_TRADE_UPDATE` dict from `BinanceWsHub`."""
        oid = _safe_int(order_event.get("order_id"))
        sym = str(order_event.get("symbol") or "").upper()
        status = str(order_event.get("status") or "").upper()
        exec_qty = _safe_float(order_event.get("executed_qty"))
        if oid <= 0 or not sym:
            return None
        if status not in {"PARTIALLY_FILLED", "FILLED"} and exec_qty <= 0:
            return None

        active_groups = await asyncio.to_thread(self.state_store.list_active_oco_groups)
        matched_group: dict[str, Any] | None = None
        matched_leg: dict[str, Any] | None = None
        for grp in active_groups:
            for c in grp.get("candidates") or []:
                if int(c.get("order_id", 0) or 0) == oid and str(c.get("symbol", "")).upper() == sym:
                    matched_group = grp
                    matched_leg = c
                    break
            if matched_group is not None:
                break

        if matched_group is None or matched_leg is None:
            return None

        gid = str(matched_group["group_id"])
        approval = str(matched_group.get("user_approval") or "WS OCO 成交保护")
        max_fills = int(matched_group.get("max_fills", 1))
        register_cockpit_be = bool(matched_group.get("register_cockpit_be", True))
        lock = self._get_lock(gid)

        async with lock:
            # Shared idempotency gate with REST fallback polling:
            # - First WS hit (PARTIAL or FILLED) claims order_id via guard_manager.
            # - If REST already claimed this order_id (and WS didn't arm SL earlier), skip completely.
            if oid not in self._sl_armed_orders:
                if self._guard_manager is not None:
                    claimed = self._guard_manager.try_claim_oco_order(oid, source="ws")
                    if not claimed:
                        return {
                            "event": "OCO_ALREADY_HANDLED",
                            "group_id": gid,
                            "symbol": sym,
                            "order_id": oid,
                            "handled_by": "rest",
                        }
            elif oid in self._phase_b_done_orders:
                return {
                    "event": "OCO_ALREADY_HANDLED",
                    "group_id": gid,
                    "symbol": sym,
                    "order_id": oid,
                    "handled_by": "ws",
                }

            sl_res: dict[str, Any] | None = None
            canceled_siblings: list[dict[str, Any]] = []
            phase_b_res: dict[str, Any] | None = None

            tasks: list[Awaitable[Any]] = []
            task_labels: list[str] = []

            # Lane 1: Arm Hard SL immediately on first fill (never duplicate for same order_id)
            if oid not in self._sl_armed_orders:
                self._track_fifo(self._sl_armed_orders, oid)
                tasks.append(
                    asyncio.to_thread(self._place_hard_sl_or_fallback, matched_leg, gid, approval)
                )
                task_labels.append("hard_sl")

            # Lane 2: Cancel all remaining siblings concurrently once max_fills is reached
            filled_so_far = list(matched_group.get("filled") or [])
            filled_ids = {int(x.get("order_id", 0) or 0) for x in filled_so_far}
            if oid not in filled_ids:
                filled_rec = dict(matched_leg)
                filled_rec["executed_qty"] = exec_qty
                filled_rec["order_status"] = status
                filled_so_far.append(filled_rec)
                filled_ids.add(oid)

            if len(filled_ids) >= max_fills and gid not in self._siblings_canceled_groups:
                self._track_fifo(self._siblings_canceled_groups, gid)
                if self._guard_manager is not None:
                    self._guard_manager.mark_oco_group_handled(
                        gid,
                        order_ids=[int(c.get("order_id", 0) or 0) for c in (matched_group.get("candidates") or [])],
                    )
                for sib in matched_group.get("candidates") or []:
                    sib_oid = int(sib.get("order_id", 0) or 0)
                    if sib_oid not in filled_ids:
                        tasks.append(asyncio.to_thread(self._cancel_sibling_sync, sib, gid))
                        task_labels.append(f"cancel:{sib_oid}")

            if tasks:
                results = await asyncio.gather(*tasks, return_exceptions=True)
                for lbl, res in zip(task_labels, results):
                    if lbl == "hard_sl":
                        sl_res = res if isinstance(res, dict) else {"status": "SL_ERR", "error": str(res)}
                    elif lbl.startswith("cancel:"):
                        canceled_siblings.append(
                            res if isinstance(res, dict) else {"status": "CANCEL_ERR", "error": str(res)}
                        )

            # Lane 3: Phase B (TP1 + TP2 + M2_Champ handoff) strictly waits for FILLED (or tail-cancel timeout)
            if status == "FILLED" and oid not in self._phase_b_done_orders:
                self._track_fifo(self._phase_b_done_orders, oid)
                timer_task = self._partial_timers.pop(oid, None)
                if timer_task is not None and not timer_task.done():
                    timer_task.cancel()
                # Skip Phase B if emergency market close already liquidated the position on -2021
                if not (isinstance(sl_res, dict) and sl_res.get("emergency_closed")):
                    phase_b_res = await asyncio.to_thread(
                        self._arm_phase_b_sync,
                        matched_leg,
                        gid,
                        approval,
                        False,
                        register_cockpit_be,
                    )
                is_multi = len(filled_ids) > max_fills
                final_st = "COMPLETED_MULTI" if is_multi else "COMPLETED_SINGLE"
                out_payload = {
                    "event": "OCO_MULTI_FILL" if is_multi else "OCO_FILLED",
                    "group_id": gid,
                    "symbol": sym,
                    "order_id": oid,
                    "hard_sl": sl_res,
                    "canceled_siblings": canceled_siblings,
                    "phase_b": phase_b_res,
                    "filled": filled_so_far,
                }
                await asyncio.to_thread(
                    self.state_store.close_oco_group,
                    gid,
                    status=final_st,
                    result=out_payload,
                    filled=filled_so_far,
                )
                await asyncio.to_thread(
                    self.state_store.push_event,
                    out_payload["event"],
                    out_payload,
                    priority="P0_CRITICAL" if is_multi else "P1_ACTIONABLE",
                    symbol=sym,
                )
                return out_payload

            if status == "PARTIALLY_FILLED" and oid not in self._partial_timers and oid not in self._phase_b_done_orders:
                async def _delayed_partial_settle(
                    _leg: dict[str, Any] = dict(matched_leg),
                    _gid: str = gid,
                    _oid: int = oid,
                    _approval: str = approval,
                    _reg_be: bool = register_cockpit_be,
                ) -> None:
                    try:
                        await asyncio.sleep(self.partial_settle_timeout_s)
                        async with self._get_lock(_gid):
                            if _oid in self._phase_b_done_orders:
                                return
                            self._track_fifo(self._phase_b_done_orders, _oid)
                            pb = await asyncio.to_thread(
                                self._arm_phase_b_sync, _leg, _gid, _approval, True, _reg_be
                            )
                            await asyncio.to_thread(
                                self.state_store.close_oco_group,
                                _gid,
                                status="COMPLETED_SINGLE",
                                result={"event": "OCO_PARTIAL_SETTLED", "phase_b": pb},
                                filled=filled_so_far,
                            )
                    except asyncio.CancelledError:
                        return
                    finally:
                        self._partial_timers.pop(_oid, None)

                self._partial_timers[oid] = asyncio.create_task(_delayed_partial_settle())
                if len(self._partial_timers) > self._max_tracking_entries:
                    for old_oid in list(self._partial_timers.keys()):
                        t_old = self._partial_timers.get(old_oid)
                        if t_old is not None and t_old.done():
                            self._partial_timers.pop(old_oid, None)
                            if len(self._partial_timers) <= self._max_tracking_entries:
                                break

            return {
                "event": "OCO_PARTIAL_HARD_SL_ARMED",
                "group_id": gid,
                "symbol": sym,
                "order_id": oid,
                "hard_sl": sl_res,
                "canceled_siblings": canceled_siblings,
                "waiting_for_full_fill": True,
            }


class BinanceWsHub:
    """Dual-stream async Binance USD-M Futures WebSocket hub.

    Streams:
      1. User Data Stream (`ORDER_TRADE_UPDATE`, `ACCOUNT_UPDATE`, `ALGO_UPDATE` hint,
         `listenKeyExpired`) with 25m keepalive and 23h30m proactive reconnect.
      2. Combined Public Stream (`!markPrice@arr@1s` + `!forceOrder@arr`) driving:
         - Zero-weight real-time mark/index/funding cache
         - `MicrostructureRadar` (3m basis jumps + 60s liquidation cascades)
         - `ShadowAutoSettler` (counterfactual shadow trade settlement)
         - Extensible `register_microstructure_hook()` callbacks for next-gen modules.

    All synchronous `BinanceClient` REST calls and SQLite `DeskStateStore` operations are
    strictly offloaded via `asyncio.to_thread` so the event loop never stalls.
    """

    def __init__(
        self,
        settings: Settings,
        client_factory: Callable[[], BinanceClient] | None = None,
        state_store: DeskStateStore | None = None,
        *,
        radar: MicrostructureRadar | None = None,
        shadow_settler: ShadowAutoSettler | None = None,
        connect_fn: Callable[..., Any] | None = None,
        degraded_threshold_seconds: float = DEGRADED_THRESHOLD_SECONDS,
        reconcile_interval_seconds: float = RECONCILE_INTERVAL_SECONDS,
        proactive_reconnect_seconds: float = PROACTIVE_RECONNECT_SECONDS,
        keepalive_interval_seconds: float = LISTEN_KEY_KEEPALIVE_SECONDS,
    ) -> None:
        self.settings = settings
        self.state_store = state_store or default_state_store(settings.data_dir)
        self._client_factory = client_factory or (lambda: BinanceClient(settings))
        self._owns_clients = client_factory is None
        self._connect_fn = connect_fn or websockets.connect
        self.radar = radar or MicrostructureRadar(
            self.state_store, active_symbols_provider=self._collect_active_symbols
        )
        if getattr(self.radar, "active_symbols_provider", None) is None and hasattr(
            self.radar, "set_active_symbols_provider"
        ):
            self.radar.set_active_symbols_provider(self._collect_active_symbols)
        self.shadow_settler = shadow_settler or ShadowAutoSettler(self.state_store)

        self.degraded_threshold_seconds = float(degraded_threshold_seconds)
        self.reconcile_interval_seconds = float(reconcile_interval_seconds)
        self.proactive_reconnect_seconds = float(proactive_reconnect_seconds)
        self.keepalive_interval_seconds = float(keepalive_interval_seconds)

        self._ws_base_url = TESTNET_FSTREAM_WS if settings.binance_testnet else MAINNET_FSTREAM_WS
        self._active_proxy: str | None = settings.resolve_proxy_url() or None

        self._lock = threading.Lock()
        self._mark_prices: dict[str, dict[str, Any]] = {}
        self._live_positions: dict[str, dict[str, Any]] = {}

        self._order_callbacks: list[CallbackFn] = []
        self._account_callbacks: list[CallbackFn] = []
        self._algo_hint_callbacks: list[CallbackFn] = []
        self._mark_listeners: list[CallbackFn] = []
        self._micro_hooks: list[CallbackFn] = []
        self._reconcile_callbacks: list[CallbackFn] = []
        self._mode_change_callbacks: list[CallbackFn] = []

        self._running = False
        self._stop_event: asyncio.Event | None = None
        self._tasks: list[asyncio.Task[Any]] = []

        # Telemetry state
        self.mode: str = "DISCONNECTED"  # DISCONNECTED | CONNECTING | LIVE_WS | DEGRADED_REST
        self.user_ws_connected: bool = False
        self.public_ws_connected: bool = False
        self.reconnect_count: int = 0
        self.last_user_msg_ms: int = 0
        self.last_public_msg_ms: int = 0
        self._disconnected_since_mono: float | None = None
        self.degraded_since_iso: str | None = None
        self.last_error: str = ""

    # ------------------------------------------------------------------
    # Callback & Hook Registration
    # ------------------------------------------------------------------

    def on_order_update(self, cb: CallbackFn) -> None:
        self._order_callbacks.append(cb)

    def on_account_update(self, cb: CallbackFn) -> None:
        self._account_callbacks.append(cb)

    def on_algo_hint(self, cb: CallbackFn) -> None:
        self._algo_hint_callbacks.append(cb)

    def register_mark_listener(self, cb: CallbackFn) -> None:
        """Register a listener invoked with the latest mark-price batch after each public frame."""
        if cb not in self._mark_listeners:
            self._mark_listeners.append(cb)

    def register_microstructure_hook(self, cb: CallbackFn) -> None:
        """Reserve extension point for next-gen MicrostructureEngine (depth/aggTrade/Lead-Lag)."""
        self._micro_hooks.append(cb)

    def on_reconcile(self, cb: CallbackFn) -> None:
        self._reconcile_callbacks.append(cb)

    def on_mode_change(self, cb: CallbackFn) -> None:
        self._mode_change_callbacks.append(cb)

    # ------------------------------------------------------------------
    # Thread-Safe Hot Cache Readers
    # ------------------------------------------------------------------

    def get_mark_price(self, symbol: str) -> dict[str, Any] | None:
        with self._lock:
            rec = self._mark_prices.get(symbol.strip().upper())
            return dict(rec) if rec is not None else None

    def get_all_mark_prices(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            return {k: dict(v) for k, v in self._mark_prices.items()}

    def _collect_active_symbols(self) -> set[str]:
        """Open positions ∪ active ExitPolicy/BE guards ∪ live OCO legs (used by radar whitelist)."""
        out: set[str] = set()
        with self._lock:
            for rec in self._live_positions.values():
                s = str(rec.get("symbol") or "").upper()
                if s:
                    out.add(s)
        try:
            for g in self.state_store.list_position_guards(active_only=True):
                s = str(g.get("symbol") or "").upper()
                if s:
                    out.add(s)
        except Exception:
            pass
        try:
            for grp in self.state_store.list_active_oco_groups():
                for c in grp.get("candidates") or []:
                    s = str(c.get("symbol") or "").upper()
                    if s:
                        out.add(s)
        except Exception:
            pass
        return out

    async def prune_events_once(self) -> int:
        try:
            return int(await asyncio.to_thread(self.state_store.prune_old_agent_events))
        except Exception:
            return 0

    def get_live_positions(self) -> dict[str, dict[str, Any]]:
        with self._lock:
            return {k: dict(v) for k, v in self._live_positions.items()}

    def status_snapshot(self) -> dict[str, Any]:
        with self._lock:
            tracked_syms = len(self._mark_prices)
        last_msg_ms = max(self.last_user_msg_ms, self.last_public_msg_ms)
        last_msg_age_s: float | None = (
            round(max(0.0, (time.time() * 1000.0 - float(last_msg_ms)) / 1000.0), 2)
            if last_msg_ms > 0
            else None
        )
        return {
            "state": self.mode,
            "mode": self.mode,
            "running": self._running,
            "user_ws_connected": self.user_ws_connected,
            "public_ws_connected": self.public_ws_connected,
            "active_proxy": self._active_proxy or "",
            "reconnects": self.reconnect_count,
            "reconnect_count": self.reconnect_count,
            "last_msg_age_s": last_msg_age_s,
            "last_user_msg_ms": self.last_user_msg_ms,
            "last_public_msg_ms": self.last_public_msg_ms,
            "tracked_symbols_count": tracked_syms,
            "radar_alerts_emitted": self.radar.alerts_emitted,
            "shadows_settled": self.shadow_settler.settled_count,
            "degraded_since_iso": self.degraded_since_iso,
            "last_error": self.last_error,
        }

    # ------------------------------------------------------------------
    # Mode & Failover Helpers
    # ------------------------------------------------------------------

    async def _set_mode(self, new_mode: str, reason: str = "") -> None:
        if new_mode == self.mode:
            return
        prev = self.mode
        self.mode = new_mode
        if new_mode == "DEGRADED_REST":
            self.degraded_since_iso = _utc_now_iso()
        elif new_mode == "LIVE_WS":
            self.degraded_since_iso = None
            self._disconnected_since_mono = None
        payload = {
            "prev_mode": prev,
            "mode": new_mode,
            "reason": reason,
            "timestamp_utc": _utc_now_iso(),
        }
        for cb in list(self._mode_change_callbacks):
            try:
                await _invoke_callback(cb, payload)
            except Exception:
                pass

    def _rotate_proxy_if_available(self) -> None:
        if len(self.settings.proxy_urls) <= 1:
            return
        alt = self.settings.resolve_proxy_url(exclude=self._active_proxy)
        if alt and alt != self._active_proxy:
            self._active_proxy = alt

    def _ws_connect_kwargs(self) -> dict[str, Any]:
        kwargs: dict[str, Any] = {
            "ping_interval": 20.0,
            "ping_timeout": 10.0,
            "open_timeout": 12.0,
            "close_timeout": 5.0,
            "max_size": 4 * 1024 * 1024,
        }
        if self._active_proxy:
            kwargs["proxy"] = self._active_proxy
        return kwargs

    # ------------------------------------------------------------------
    # Frame Processors (Publicly callable for deterministic offline tests)
    # ------------------------------------------------------------------

    async def handle_user_frame(self, raw: str | dict[str, Any]) -> str | None:
        """Process one User Data Stream frame. Returns 'LISTEN_KEY_EXPIRED' if reconnect needed."""
        data = json.loads(raw) if isinstance(raw, str) else raw
        if not isinstance(data, dict):
            return None
        ev_type = str(data.get("e") or "")
        self.last_user_msg_ms = int(time.time() * 1000)

        if ev_type == "listenKeyExpired":
            self.last_error = "listenKeyExpired received from Binance"
            return "LISTEN_KEY_EXPIRED"

        if ev_type == "ORDER_TRADE_UPDATE":
            o = data.get("o") or {}
            normalized = {
                "event_type": "ORDER_TRADE_UPDATE",
                "event_time_ms": _safe_int(data.get("E")),
                "symbol": str(o.get("s") or "").upper(),
                "order_id": _safe_int(o.get("i")),
                "client_order_id": str(o.get("c") or ""),
                "side": str(o.get("S") or "").upper(),
                "position_side": str(o.get("ps") or "BOTH").upper(),
                "order_type": str(o.get("o") or "").upper(),
                "exec_type": str(o.get("x") or "").upper(),
                "status": str(o.get("X") or "").upper(),
                "orig_qty": _safe_float(o.get("q")),
                "executed_qty": _safe_float(o.get("z")),
                "last_filled_qty": _safe_float(o.get("l")),
                "avg_price": _safe_float(o.get("ap")),
                "last_price": _safe_float(o.get("L")),
                "realized_pnl": _safe_float(o.get("rp")),
                "commission": _safe_float(o.get("n")),
                "commission_asset": str(o.get("N") or ""),
                "raw": data,
            }
            for cb in list(self._order_callbacks):
                try:
                    await _invoke_callback(cb, normalized)
                except Exception:
                    pass
            return "ORDER_TRADE_UPDATE"

        if ev_type == "ACCOUNT_UPDATE":
            acct = data.get("a") or {}
            balances = [
                {
                    "asset": str(b.get("a") or "").upper(),
                    "wallet_balance": _safe_float(b.get("wb")),
                    "cross_wallet_balance": _safe_float(b.get("cw")),
                    "balance_change": _safe_float(b.get("bc")),
                }
                for b in (acct.get("B") or [])
                if isinstance(b, dict)
            ]
            positions: list[dict[str, Any]] = []
            with self._lock:
                for p in acct.get("P") or []:
                    if not isinstance(p, dict):
                        continue
                    sym = str(p.get("s") or "").upper()
                    ps = str(p.get("ps") or "BOTH").upper()
                    amt = _safe_float(p.get("pa"))
                    rec = {
                        "symbol": sym,
                        "position_side": ps,
                        "position_amt": amt,
                        "entry_price": _safe_float(p.get("ep")),
                        "unrealized_pnl": _safe_float(p.get("up")),
                        "accumulated_realized": _safe_float(p.get("cr")),
                        "margin_type": str(p.get("mt") or "cross").lower(),
                    }
                    positions.append(rec)
                    pkey = f"{sym}:{ps}"
                    if abs(amt) <= 1e-12:
                        self._live_positions.pop(pkey, None)
                    else:
                        self._live_positions[pkey] = rec
            normalized = {
                "event_type": "ACCOUNT_UPDATE",
                "event_time_ms": _safe_int(data.get("E")),
                "reason": str(acct.get("m") or ""),
                "balances": balances,
                "positions": positions,
                "raw": data,
            }
            for cb in list(self._account_callbacks):
                try:
                    await _invoke_callback(cb, normalized)
                except Exception:
                    pass
            return "ACCOUNT_UPDATE"

        if ev_type == "ALGO_UPDATE":
            o = data.get("o") or {}
            hint = {
                "event_type": "ALGO_UPDATE",
                "event_time_ms": _safe_int(data.get("E")),
                "symbol": str(o.get("s") or "").upper(),
                "algo_id": _safe_int(o.get("aid") or o.get("algoId")),
                "client_algo_id": str(o.get("caid") or o.get("clientAlgoId") or ""),
                "status": str(o.get("X") or o.get("algoStatus") or "").upper(),
                "hint_only": True,
                "raw": data,
            }
            for cb in list(self._algo_hint_callbacks):
                try:
                    await _invoke_callback(cb, hint)
                except Exception:
                    pass
            return "ALGO_UPDATE"

        return ev_type or None

    async def handle_public_frame(
        self,
        raw: str | dict[str, Any],
        *,
        now_s: float | None = None,
    ) -> dict[str, Any]:
        """Process one Combined Public Stream frame (`!markPrice@arr@1s` or `!forceOrder@arr`)."""
        msg = json.loads(raw) if isinstance(raw, str) else raw
        if not isinstance(msg, dict):
            return {"stream": "", "alerts": [], "shadows_settled": []}

        stream = str(msg.get("stream") or "")
        payload = msg.get("data", msg)
        self.last_public_msg_ms = int(time.time() * 1000)
        ts_ms = self.last_public_msg_ms
        emitted_alerts: list[dict[str, Any]] = []
        settled_shadows: list[dict[str, Any]] = []

        if stream.startswith("!markPrice@arr") or (isinstance(payload, list) and payload and payload[0].get("e") == "markPriceUpdate"):
            batch: dict[str, dict[str, Any]] = {}
            for row in payload if isinstance(payload, list) else []:
                if not isinstance(row, dict):
                    continue
                sym = str(row.get("s") or "").upper()
                mark_px = _safe_float(row.get("p"))
                index_px = _safe_float(row.get("i"))
                if not sym or mark_px <= 0:
                    continue
                basis_bps = ((mark_px - index_px) / index_px * 10_000.0) if index_px > 0 else 0.0
                batch[sym] = {
                    "symbol": sym,
                    "mark_price": mark_px,
                    "index_price": index_px,
                    "funding_rate": _safe_float(row.get("r")),
                    "next_funding_time_ms": _safe_int(row.get("T")),
                    "basis_bps": round(basis_bps, 2),
                    "ts_ms": _safe_int(row.get("E")) or ts_ms,
                }
            if batch:
                with self._lock:
                    self._mark_prices.update(batch)
                if self._mark_listeners:
                    batch_snapshot = dict(batch)
                    for listener in list(self._mark_listeners):
                        try:
                            await _invoke_callback(listener, batch_snapshot)
                        except Exception:
                            pass
                alerts = self.radar.on_mark_prices(batch, now_s=now_s)
                for al in alerts:
                    emitted_alerts.append(al)
                    await asyncio.to_thread(
                        self.state_store.push_event,
                        al["event_type"],
                        al["payload"],
                        priority=al["priority"],
                        symbol=al["symbol"],
                        dedupe_key=al["dedupe_key"],
                        dedupe_window_seconds=self.radar.dedupe_seconds,
                    )
                settled_shadows = await self.shadow_settler.maybe_evaluate_async(batch, now_s=now_s)
            stream_name = stream or "!markPrice@arr@1s"

        elif stream == "!forceOrder@arr" or (isinstance(payload, dict) and payload.get("e") == "forceOrder"):
            o = payload.get("o") if isinstance(payload, dict) else {}
            if isinstance(o, dict):
                px = _safe_float(o.get("ap") or o.get("p"))
                qty = _safe_float(o.get("z") or o.get("q"))
                fo = {
                    "symbol": str(o.get("s") or "").upper(),
                    "side": str(o.get("S") or "").upper(),
                    "price": px,
                    "qty": qty,
                    "notional_usdt": round(px * qty, 2),
                    "ts_ms": _safe_int(o.get("T")) or ts_ms,
                }
                al = self.radar.on_force_order(fo, now_s=now_s)
                if al is not None:
                    emitted_alerts.append(al)
                    await asyncio.to_thread(
                        self.state_store.push_event,
                        al["event_type"],
                        al["payload"],
                        priority=al["priority"],
                        symbol=al["symbol"],
                        dedupe_key=al["dedupe_key"],
                        dedupe_window_seconds=self.radar.dedupe_seconds,
                    )
            stream_name = stream or "!forceOrder@arr"
        else:
            stream_name = stream

        # Forward to registered next-gen microstructure hooks (non-blocking)
        if self._micro_hooks:
            hook_pkt = {"stream": stream_name, "data": payload, "ts_ms": ts_ms}
            for hook in list(self._micro_hooks):
                try:
                    await _invoke_callback(hook, hook_pkt)
                except Exception:
                    pass

        return {
            "stream": stream_name,
            "alerts": emitted_alerts,
            "shadows_settled": settled_shadows,
        }

    # ------------------------------------------------------------------
    # Async Loops (User Stream, Public Stream, Watchdog & Reconciliation)
    # ------------------------------------------------------------------

    def _create_listen_key_sync(self) -> str:
        c = self._client_factory()
        try:
            return c.create_futures_listen_key()
        finally:
            if self._owns_clients:
                c.close()

    def _keepalive_listen_key_sync(self) -> None:
        c = self._client_factory()
        try:
            c.keepalive_futures_listen_key()
        finally:
            if self._owns_clients:
                c.close()

    def _close_listen_key_sync(self) -> None:
        c = self._client_factory()
        try:
            c.close_futures_listen_key()
        finally:
            if self._owns_clients:
                c.close()

    async def _run_reconcile_callbacks(self, reason: str) -> None:
        pkt = {"reason": reason, "timestamp_utc": _utc_now_iso()}
        for cb in list(self._reconcile_callbacks):
            try:
                await _invoke_callback(cb, pkt)
            except Exception:
                pass

    async def _user_stream_loop(self) -> None:
        assert self._stop_event is not None
        if not self.settings.has_credentials:
            return

        backoff = 1.0
        consecutive_failures = 0
        while not self._stop_event.is_set():
            keepalive_task: asyncio.Task[Any] | None = None
            try:
                if self.mode == "DISCONNECTED":
                    await self._set_mode("CONNECTING", "user_stream_boot")
                listen_key = await asyncio.to_thread(self._create_listen_key_sync)
                url = f"{self._ws_base_url}/ws/{listen_key}"
                connected_at = time.monotonic()

                async with self._connect_fn(url, **self._ws_connect_kwargs()) as ws:
                    self.user_ws_connected = True
                    backoff = 1.0
                    consecutive_failures = 0
                    if self.public_ws_connected:
                        await self._set_mode("LIVE_WS", "user_and_public_connected")
                    await self._run_reconcile_callbacks("user_ws_connected")

                    async def _keepalive() -> None:
                        while not self._stop_event.is_set():
                            await asyncio.sleep(self.keepalive_interval_seconds)
                            if self._stop_event.is_set():
                                break
                            try:
                                await asyncio.to_thread(self._keepalive_listen_key_sync)
                            except Exception as exc:
                                self.last_error = f"listenKey keepalive err: {exc}"

                    keepalive_task = asyncio.create_task(_keepalive())

                    while not self._stop_event.is_set():
                        if (time.monotonic() - connected_at) >= self.proactive_reconnect_seconds:
                            # Proactive planned reconnect before 24h cutoff
                            break
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=5.0)
                        except asyncio.TimeoutError:
                            continue
                        status = await self.handle_user_frame(raw)
                        if status == "LISTEN_KEY_EXPIRED":
                            break
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self.last_error = f"user_ws error: {exc}"
                consecutive_failures += 1
                if consecutive_failures >= 2:
                    self._rotate_proxy_if_available()
                    consecutive_failures = 0
            finally:
                self.user_ws_connected = False
                if keepalive_task is not None:
                    keepalive_task.cancel()
                    try:
                        await keepalive_task
                    except Exception:
                        pass

            if self._stop_event.is_set():
                break
            self.reconnect_count += 1
            if self._disconnected_since_mono is None:
                self._disconnected_since_mono = time.monotonic()
            jitter = random.uniform(0.0, min(1.0, backoff * 0.25))
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=backoff + jitter)
                break
            except asyncio.TimeoutError:
                pass
            backoff = min(15.0, backoff * 2.0)

        try:
            await asyncio.to_thread(self._close_listen_key_sync)
        except Exception:
            pass

    async def _public_stream_loop(self) -> None:
        assert self._stop_event is not None
        stream_path = "/stream" if self.settings.binance_testnet else "/market/stream"
        url = f"{self._ws_base_url}{stream_path}?streams=!markPrice@arr@1s/!forceOrder@arr"
        backoff = 1.0
        consecutive_failures = 0

        while not self._stop_event.is_set():
            try:
                if self.mode == "DISCONNECTED":
                    await self._set_mode("CONNECTING", "public_stream_boot")
                connected_at = time.monotonic()
                async with self._connect_fn(url, **self._ws_connect_kwargs()) as ws:
                    self.public_ws_connected = True
                    backoff = 1.0
                    consecutive_failures = 0
                    if self.user_ws_connected or not self.settings.has_credentials:
                        await self._set_mode("LIVE_WS", "public_connected")

                    while not self._stop_event.is_set():
                        if (time.monotonic() - connected_at) >= self.proactive_reconnect_seconds:
                            break
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=5.0)
                        except asyncio.TimeoutError:
                            continue
                        await self.handle_public_frame(raw)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                self.last_error = f"public_ws error: {exc}"
                consecutive_failures += 1
                if consecutive_failures >= 2:
                    self._rotate_proxy_if_available()
                    consecutive_failures = 0
            finally:
                self.public_ws_connected = False

            if self._stop_event.is_set():
                break
            self.reconnect_count += 1
            if self._disconnected_since_mono is None:
                self._disconnected_since_mono = time.monotonic()
            jitter = random.uniform(0.0, min(1.0, backoff * 0.25))
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=backoff + jitter)
                break
            except asyncio.TimeoutError:
                pass
            backoff = min(15.0, backoff * 2.0)

    async def _health_and_reconcile_loop(self) -> None:
        assert self._stop_event is not None
        last_reconcile = time.monotonic()
        last_prune = time.monotonic()
        while not self._stop_event.is_set():
            try:
                await asyncio.wait_for(self._stop_event.wait(), timeout=1.0)
                break
            except asyncio.TimeoutError:
                pass

            need_user = self.settings.has_credentials
            healthy = self.public_ws_connected and (self.user_ws_connected or not need_user)
            now_m = time.monotonic()

            if healthy:
                if self.mode != "LIVE_WS":
                    await self._set_mode("LIVE_WS", "streams_healthy")
            else:
                if self._disconnected_since_mono is None:
                    self._disconnected_since_mono = now_m
                down_s = now_m - self._disconnected_since_mono
                if down_s >= self.degraded_threshold_seconds and self.mode != "DEGRADED_REST":
                    await self._set_mode("DEGRADED_REST", f"ws_down_{down_s:.1f}s")
                if down_s >= 60.0:
                    try:
                        await asyncio.to_thread(
                            self.state_store.push_event,
                            "WS_DEGRADED_PROLONGED",
                            {
                                "down_seconds": round(down_s, 1),
                                "user_ws_connected": self.user_ws_connected,
                                "public_ws_connected": self.public_ws_connected,
                                "last_error": self.last_error,
                            },
                            priority="P0_CRITICAL",
                            dedupe_key="ws:degraded_prolonged",
                            dedupe_window_seconds=300.0,
                        )
                    except Exception:
                        pass

            if (now_m - last_prune) >= EVENT_PRUNE_INTERVAL_SECONDS:
                last_prune = now_m
                await self.prune_events_once()

            if (now_m - last_reconcile) >= self.reconcile_interval_seconds:
                last_reconcile = now_m
                await self._run_reconcile_callbacks("periodic_60s")

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        self._stop_event = asyncio.Event()
        await self.prune_events_once()
        self._tasks = [
            asyncio.create_task(self._public_stream_loop(), name="ws-hub-public"),
            asyncio.create_task(self._health_and_reconcile_loop(), name="ws-hub-health"),
        ]
        if self.settings.has_credentials:
            self._tasks.append(
                asyncio.create_task(self._user_stream_loop(), name="ws-hub-user")
            )

    async def stop(self) -> None:
        if not self._running:
            return
        self._running = False
        if self._stop_event is not None:
            self._stop_event.set()
        for t in self._tasks:
            t.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        self.user_ws_connected = False
        self.public_ws_connected = False
        await self._set_mode("DISCONNECTED", "stopped")
