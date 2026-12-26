from __future__ import annotations

import json
import os
import shutil
import sys
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterator

from fastapi import Body, FastAPI, HTTPException, Query
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from .analytics import (
    attach_position_protections,
    evaluate_alerts,
    get_macro_structure_cached,
    summarize_historical_levels,
    summarize_klines,
    summarize_microstructure,
    utc_now_iso,
)
from .annotations import (
    TERMINAL_STATUSES,
    AnnotationStore,
    _round_price,
    evaluate_annotation_lifecycle,
)
from .brain import BrainStore
from .client import BinanceApiError, BinanceClient
from .config import PROJECT_ROOT, Settings, load_settings
from .exit_engine import fold_exit_legs
from .guard_manager import EmbeddedGuardManager
from .intel import fetch_fear_and_greed
from .models import (
    AccountSnapshot,
    ChartPlanOverlay,
    FuturesPosition,
    IncomeSummary,
    OpenOrder,
    SymbolMarketContext,
)
from .planner import (
    ActionPlanner,
    PlanValidationError,
    TradingDisabledError,
    _floor_to_step,
    _round_to_tick,
    compute_autonomous_tier_limits,
    is_gold_symbol,
)
from .scanner import MarketScanner
from .sentinel import parse_deadline_bjt
from .sizing import PositionSizer
from .snapshot import SnapshotService, _safe_float, _safe_int
from .state_store import DeskStateStore, default_state_store
from .ws_hub import BinanceWsHub, FastOcoOrderRouter

try:
    from .sizing import compute_position_risk_usdt as _compute_pos_risk_fn
except ImportError:
    _compute_pos_risk_fn = None

STATIC_DIR = PROJECT_ROOT / "static"
DEFAULT_COCKPIT_PORT = 8890
ALLOWED_INTERVALS = frozenset({"1m", "3m", "5m", "15m", "30m", "1h", "2h", "4h", "6h", "12h", "1d"})


def _resolve_ws_hub_enabled(explicit: bool | None, client_factory: Any | None) -> bool:
    """Resolve WS_HUB_ENABLED flag (default True in live mode, False under unit-test client_factory unless explicitly enabled)."""
    if explicit is not None:
        return bool(explicit)
    raw = os.environ.get("WS_HUB_ENABLED")
    if raw is not None and raw.strip() != "":
        return raw.strip().lower() not in {"0", "false", "no", "off"}
    return client_factory is None


def _load_core_slot_keys(cfg: Settings) -> set[str]:
    """Read active C-track core position keys ('SYMBOL:SIDE') from core_positions.json."""
    path = cfg.data_dir / "core_positions.json"
    if not path.exists():
        return set()
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return set()
    if not isinstance(raw, dict):
        return set()
    return {str(k).strip().upper() for k, v in raw.items() if isinstance(v, dict)}


def _classify_position_slot(symbol: str, side: str, core_keys: set[str]) -> tuple[str, str, str]:
    """Classify a live futures position into swing / core / gold buckets for cockpit display."""
    key = f"{symbol.strip().upper()}:{side.strip().upper()}"
    if key in core_keys:
        return ("core", "长期底仓 · C轨", "仅看 4h/1d 结构拐点，无需盯盘")
    if is_gold_symbol(symbol):
        return ("gold", "黄金独立槽", "不占常规槽，留意宏观节点")
    return ("swing", "短期波段 · A/B轨", "主看盘区，关注触发与保本")


class _TTLCache:
    def __init__(self, max_size: int = 256) -> None:
        self._lock = threading.Lock()
        self._max_size = max(1, int(max_size))
        self._writes = 0
        self._store: dict[str, tuple[float, float, Any]] = {}

    def __len__(self) -> int:
        with self._lock:
            return len(self._store)

    def _prune_locked(self, now: float) -> None:
        expired = [k for k, (_, stale_until, _) in self._store.items() if now > stale_until]
        for k in expired:
            del self._store[k]
        while len(self._store) > self._max_size:
            oldest_key = next(iter(self._store))
            del self._store[oldest_key]

    def get(self, key: str) -> Any | None:
        val, is_fresh = self.get_with_stale(key)
        return val if is_fresh else None

    def get_with_stale(self, key: str) -> tuple[Any | None, bool]:
        now = time.monotonic()
        with self._lock:
            item = self._store.get(key)
            if not item:
                return None, False
            fresh_until, stale_until, val = item
            if now <= fresh_until:
                return val, True
            if now <= stale_until:
                return val, False
            del self._store[key]
            return None, False

    def set(
        self,
        key: str,
        value: Any,
        ttl_seconds: float,
        stale_seconds: float = 300.0,
    ) -> Any:
        now = time.monotonic()
        fresh_until = now + max(0.0, ttl_seconds)
        stale_until = max(fresh_until, now + max(0.0, stale_seconds))
        with self._lock:
            if key in self._store:
                del self._store[key]
            self._store[key] = (fresh_until, stale_until, value)
            self._writes += 1
            if self._writes % 32 == 0 or len(self._store) > self._max_size:
                self._prune_locked(now)
        return value

    def delete(self, key: str) -> None:
        with self._lock:
            self._store.pop(key, None)


def _compute_risk_equity(snap: AccountSnapshot) -> float:
    """Single-source RiskEquity = min(wallet, margin) matching planner.py."""
    wallet_bal = float(snap.futures_wallet_balance_usdt or 0.0)
    margin_bal = float(snap.futures_margin_balance_usdt or 0.0)
    if wallet_bal > 0 and margin_bal > 0:
        return round(min(wallet_bal, margin_bal), 4)
    return round(margin_bal or wallet_bal or float(snap.total_equity_usdt or 0.0), 4)


def _rotate_log_if_oversized(
    log_path: Path,
    *,
    max_bytes: int = 2 * 1024 * 1024,
    keep_archives: int = 3,
) -> Path | None:
    """Rotate a headless cockpit log into logs/archive/ when exceeding max_bytes, keeping latest N copies."""
    try:
        if not log_path.exists() or log_path.stat().st_size <= max_bytes:
            return None
        archive_dir = log_path.parent / "archive"
        archive_dir.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")
        archived = archive_dir / f"{log_path.stem}_{stamp}{log_path.suffix}"
        shutil.move(str(log_path), str(archived))
        pattern = f"{log_path.stem}_*{log_path.suffix}"
        existing = sorted(archive_dir.glob(pattern), key=lambda p: p.name, reverse=True)
        for old in existing[max(1, int(keep_archives)):]:
            try:
                old.unlink()
            except OSError:
                pass
        return archived
    except OSError:
        return None


def _collect_context_concurrent(client: BinanceClient, symbol: str) -> SymbolMarketContext:
    """Fetch ticker, funding, OI, LSR, microstructure & 4h/1d levels in parallel."""
    sym = symbol.upper()
    ctx = SymbolMarketContext(symbol=sym)

    def _safe_call(fn: Callable[[], Any]) -> Any:
        try:
            return fn()
        except Exception:
            return None

    is_futures = True
    try:
        ticker = client.get_futures_ticker_24hr(sym)
        ctx.last_price = _safe_float(ticker.get("lastPrice"))
        ctx.change_24h_pct = _safe_float(ticker.get("priceChangePercent"))
        ctx.quote_volume_24h = _safe_float(ticker.get("quoteVolume"))
    except BinanceApiError:
        is_futures = False
        ticker = client.get_spot_ticker_24hr(sym)
        ctx.last_price = _safe_float(ticker.get("lastPrice"))
        ctx.change_24h_pct = _safe_float(ticker.get("priceChangePercent"))
        ctx.quote_volume_24h = _safe_float(ticker.get("quoteVolume"))

    with ThreadPoolExecutor(max_workers=6) as pool:
        if is_futures:
            f_prem = pool.submit(_safe_call, lambda: client.get_futures_premium_index(sym))
            f_oi = pool.submit(_safe_call, lambda: client.get_futures_open_interest(sym))
            f_lsr = pool.submit(_safe_call, lambda: client.get_futures_long_short_ratio(sym, "1h", 1))
            f_fhist = pool.submit(_safe_call, lambda: client.get_futures_funding_rate_hist(sym, 30))
            f_depth = pool.submit(_safe_call, lambda: client.get_futures_depth(sym, 20))
            f_oihist = pool.submit(_safe_call, lambda: client.get_futures_oi_hist(sym, "1h", 25))
            f_top = pool.submit(_safe_call, lambda: client.get_futures_top_position_ratio(sym, "1h", 6))
            f_taker = pool.submit(_safe_call, lambda: client.get_futures_taker_ratio(sym, "1h", 6))
            f_15m = pool.submit(_safe_call, lambda: client.get_futures_klines(sym, "15m", 80))
            f_1h = pool.submit(_safe_call, lambda: client.get_futures_klines(sym, "1h", 80))
            f_4h = pool.submit(_safe_call, lambda: client.get_futures_klines(sym, "4h", 250))
            f_1d = pool.submit(_safe_call, lambda: client.get_futures_klines(sym, "1d", 250))

            prem = f_prem.result()
            if isinstance(prem, list) and prem:
                prem = prem[0]
            if isinstance(prem, dict):
                ctx.funding_rate = _safe_float(prem.get("lastFundingRate"))
                ctx.next_funding_time_ms = _safe_int(prem.get("nextFundingTime")) or None

            oi = f_oi.result()
            if isinstance(oi, dict):
                oi_qty = _safe_float(oi.get("openInterest"))
                ctx.open_interest = oi_qty
                if ctx.last_price > 0:
                    ctx.open_interest_usdt = round(oi_qty * ctx.last_price, 2)

            lsr = f_lsr.result()
            if isinstance(lsr, list) and lsr:
                ctx.long_short_ratio = _safe_float(lsr[0].get("longShortRatio"))

            depth = f_depth.result()
            oi_hist = f_oihist.result()
            top_ratio = f_top.result()
            taker_ratio = f_taker.result()
            if any(x is not None for x in (depth, oi_hist, top_ratio, taker_ratio)):
                ctx.microstructure = summarize_microstructure(depth, oi_hist, top_ratio, taker_ratio)

            k15m = f_15m.result()
            k1h = f_1h.result()
            k4h = f_4h.result()
            k1d = f_1d.result()
            fhist = f_fhist.result()
        else:
            f_15m = pool.submit(_safe_call, lambda: client.get_spot_klines(sym, "15m", 80))
            f_1h = pool.submit(_safe_call, lambda: client.get_spot_klines(sym, "1h", 80))
            f_4h = pool.submit(_safe_call, lambda: client.get_spot_klines(sym, "4h", 250))
            f_1d = pool.submit(_safe_call, lambda: client.get_spot_klines(sym, "1d", 250))
            k15m = f_15m.result()
            k1h = f_1h.result()
            k4h = f_4h.result()
            k1d = f_1d.result()
            fhist = None

    for iv_name, k_rows in (("15m", k15m), ("1h", k1h), ("4h", k4h), ("1d", k1d)):
        if k_rows:
            summary = summarize_klines(iv_name, k_rows)
            if summary:
                ctx.timeframes[iv_name] = summary

    ctx.historical = summarize_historical_levels(k1d, k4h, ctx.last_price, funding_hist=fhist)
    return ctx


def _evaluate_live_position_management(
    pos: FuturesPosition,
    matched_ann: ChartPlanOverlay | None,
    total_equity: float,
    peak_pnl: float,
    *,
    exit_policy: dict[str, Any] | None = None,
    macro_info: Any = None,
) -> dict[str, Any]:
    """Compute live position management, M2_Champ single-source stage & macro wall signals for the cockpit."""
    is_long = pos.side == "LONG"
    sign = 1.0 if is_long else -1.0
    entry = float(pos.entry_price)
    qty = abs(float(pos.quantity))
    sls = [float(x) for x in (pos.stop_loss_prices or []) if x > 0]

    risk_unit = 0.0
    if sls and entry > 0 and qty > 0:
        valid_sls = [s for s in sls if (s < entry if is_long else s > entry)]
        if valid_sls:
            nearest_sl = max(valid_sls) if is_long else min(valid_sls)
            risk_unit = abs(entry - nearest_sl) * qty
    if risk_unit <= 0 and matched_ann and matched_ann.risk_usdt and matched_ann.risk_usdt > 0:
        risk_unit = float(matched_ann.risk_usdt)
    if risk_unit <= 0:
        risk_unit = max(total_equity * 0.10, 1.0)

    cur_pnl = float(pos.unrealized_pnl)
    current_r = round(cur_pnl / risk_unit, 2) if risk_unit > 0 else 0.0
    peak_r = round(max(0.0, peak_pnl) / risk_unit, 2) if risk_unit > 0 else 0.0

    drawdown_pct: float | None = None
    if peak_pnl > 0 and peak_r >= 1.2:
        drawdown_pct = round(max(0.0, (peak_pnl - cur_pnl) / peak_pnl * 100.0), 1)

    suggested_be_sl = (
        _round_price(entry * (1.0018 if is_long else 0.9982), entry)
        if entry > 0
        else None
    )
    sl_already_breakeven = bool(
        entry > 0 and any((s >= entry if is_long else s <= entry) for s in sls)
    )

    partial_tp_hit = False
    partial_tp_price = matched_ann.partial_tp_price if matched_ann else None
    if partial_tp_price is not None and pos.mark_price > 0:
        partial_tp_hit = (
            pos.mark_price >= partial_tp_price
            if is_long
            else pos.mark_price <= partial_tp_price
        )

    is_m2_active = bool(
        exit_policy
        and str(exit_policy.get("policy_version") or "").strip().lower().startswith("m2_champ")
        and str(exit_policy.get("status") or "ACTIVE").strip().upper() == "ACTIVE"
    )
    m2_policy: dict[str, Any] | None = None
    if is_m2_active and exit_policy is not None:
        m2_policy = {
            "policy_version": exit_policy.get("policy_version"),
            "stage": str(exit_policy.get("stage") or "INIT").upper(),
            "horizon": exit_policy.get("horizon"),
            "regime": exit_policy.get("regime"),
            "half_risk_trigger": exit_policy.get("half_risk_trigger"),
            "be_trigger": exit_policy.get("be_trigger"),
            "be_sl": exit_policy.get("be_sl"),
            "trim_price": exit_policy.get("trim_price"),
            "trim_filled": bool(exit_policy.get("trim_filled", False)),
            "chandelier_k_atr": exit_policy.get("chandelier_k_atr"),
            "current_sl": exit_policy.get("current_sl"),
            "move_count": int(exit_policy.get("move_count") or 0),
        }

    # Macro wall context (single source via hot MacroKlineCache, 0 REST overhead)
    macro_regime: str | None = None
    nearest_wall_price: float | None = None
    wall_type: str | None = None
    wall_inner_cap: float | None = None
    room_to_wall_r: float | None = None
    if macro_info is not None:
        if isinstance(macro_info, dict):
            macro_regime = macro_info.get("macro_regime")
            nearest_wall_price = macro_info.get("nearest_wall_price")
            wall_type = macro_info.get("wall_type")
            wall_inner_cap = macro_info.get("wall_inner_cap")
            room_to_wall_r = macro_info.get("room_to_wall_r")
        else:
            macro_regime = getattr(macro_info, "macro_regime", None)
            nearest_wall_price = getattr(macro_info, "nearest_wall_price", None)
            wall_type = getattr(macro_info, "wall_type", None)
            wall_inner_cap = getattr(macro_info, "wall_inner_cap", None)
            room_to_wall_r = getattr(macro_info, "room_to_wall_r", None)
        if room_to_wall_r is not None:
            room_to_wall_r = round(float(room_to_wall_r), 3)

    tp_or_be_outside_wall = False
    if wall_inner_cap is not None and entry > 0 and macro_regime != "BREAKOUT_TREND":
        cap_f = float(wall_inner_cap)
        check_targets: list[float] = []
        if m2_policy is not None:
            be_v = m2_policy.get("be_trigger")
            if (not sl_already_breakeven) and be_v is not None and float(be_v) > 0:
                check_targets.append(float(be_v))
            trim_v = m2_policy.get("trim_price")
            trim_filled = bool((exit_policy or {}).get("trim_filled"))
            if (not trim_filled) and trim_v is not None and float(trim_v) > 0:
                check_targets.append(float(trim_v))
        else:
            if (not partial_tp_hit) and partial_tp_price is not None and float(partial_tp_price) > 0:
                check_targets.append(float(partial_tp_price))
            if matched_ann and matched_ann.take_profit and float(matched_ann.take_profit) > 0:
                check_targets.append(float(matched_ann.take_profit))
        for tgt in check_targets:
            if sign * (tgt - cap_f) > 0:
                tp_or_be_outside_wall = True
                break

    signals: list[dict[str, str]] = []
    if not sls:
        signals.append(
            {
                "code": "LIVE_MISSING_SL",
                "level": "CRITICAL",
                "title": "未挂交易所止损",
                "detail": "当前实盘持仓未检测到交易所止损单，请立即补充硬止损。",
            }
        )
    if tp_or_be_outside_wall and nearest_wall_price is not None:
        signals.append(
            {
                "code": "TP_OR_BE_OUTSIDE_WALL",
                "level": "WARNING",
                "title": "目标/保本位落在大周期墙外",
                "detail": (
                    f"前方大周期墙 {nearest_wall_price:.6g} ({wall_type or '-'} | 内沿 {wall_inner_cap:.6g} | "
                    f"空间 {room_to_wall_r if room_to_wall_r is not None else '-'}R)，当前保本或减仓目标位于墙外，请留意墙前承压。"
                ),
            }
        )
    if peak_r >= 1.2 and peak_pnl > 0 and drawdown_pct is not None and drawdown_pct >= 35.0:
        signals.append(
            {
                "code": "LIVE_PROFIT_PULLBACK",
                "level": "WARNING",
                "title": "实盘浮盈明显回吐",
                "detail": (
                    f"曾浮盈 +{peak_pnl:.2f}U (+{peak_r}R)，现回落至 {cur_pnl:+.2f}U ({current_r:+.2f}R)，"
                    f"回吐 {drawdown_pct}%，建议评估减仓或移动止损锁盈。"
                ),
            }
        )
    # Single-source alignment: when M2_Champ 4-stage engine is active, suppress legacy +1.0R BE / partial-TP hints
    if not is_m2_active:
        if peak_r >= 1.0 and not sl_already_breakeven and suggested_be_sl is not None:
            signals.append(
                {
                    "code": "LIVE_BREAKEVEN_READY",
                    "level": "INFO",
                    "title": "已达 +1R 可移保本",
                    "detail": (
                        f"浮盈已达 +{peak_r}R，可在征得确认后执行保本移损（新止损 {suggested_be_sl}，含手续费缓冲）。"
                    ),
                }
            )
        if current_r >= 1.5 or partial_tp_hit:
            tp_ref = f"（已到第一锁盈位 {partial_tp_price}）" if partial_tp_hit else ""
            signals.append(
                {
                    "code": "LIVE_PARTIAL_TP_READY",
                    "level": "INFO",
                    "title": "已达第一锁盈区",
                    "detail": f"当前浮盈 {current_r:+.2f}R{tp_ref}，可考虑先平一半落袋或抬高止损。",
                }
            )

    return {
        "symbol": pos.symbol,
        "side": pos.side,
        "entry_price": entry,
        "mark_price": float(pos.mark_price),
        "unrealized_pnl": round(cur_pnl, 2),
        "peak_pnl_usdt": round(peak_pnl, 2),
        "risk_unit_usdt": round(risk_unit, 2),
        "current_r": current_r,
        "peak_r": peak_r,
        "drawdown_pct": drawdown_pct,
        "suggested_be_sl": suggested_be_sl,
        "sl_already_breakeven": sl_already_breakeven,
        "m2_policy": m2_policy,
        "macro_regime": macro_regime,
        "nearest_wall_price": nearest_wall_price,
        "wall_type": wall_type,
        "wall_inner_cap": wall_inner_cap,
        "room_to_wall_r": room_to_wall_r,
        "tp_or_be_outside_wall": tp_or_be_outside_wall,
        "signals": signals,
    }


def create_app(
    settings: Settings | None = None,
    client_factory: Callable[[Settings], BinanceClient] | None = None,
    port: int = DEFAULT_COCKPIT_PORT,
    enable_embedded_guards: bool | None = None,
    guard_client_factory: Callable[[], BinanceClient] | None = None,
    enable_ws_hub: bool | None = None,
    ws_connect_fn: Callable[..., Any] | None = None,
    enable_maintenance: bool | None = None,
) -> FastAPI:
    cfg = settings or load_settings()
    cache = _TTLCache()
    state_store: DeskStateStore = default_state_store(cfg.data_dir)
    shutdown_event = threading.Event()
    maintenance_lock = threading.Lock()
    env_maint = (os.getenv("DESK_ENABLE_MAINTENANCE") or "").strip().lower()
    if enable_maintenance is not None:
        maintenance_enabled = bool(enable_maintenance)
    elif env_maint in {"0", "false", "off", "no"}:
        maintenance_enabled = False
    else:
        maintenance_enabled = client_factory is None
    maintenance_health: dict[str, Any] = {
        "enabled": maintenance_enabled,
        "last_success_utc": None,
        "snapshot": None,
        "sha256": None,
        "error": None,
        "free_bytes": None,
        "mirror_dir": (os.getenv("DESK_BACKUP_MIRROR_DIR") or "").strip() or None,
        "mirror_last_success_utc": None,
        "mirror_error": None,
        "last_expire_utc": None,
        "expired_total": 0,
        "consecutive_failures": 0,
        "last_heartbeat_utc": None,
        "tasks": {
            "backup": {"last_success_utc": None, "snapshot": None, "sha256": None, "error": None, "consecutive_failures": 0, "runs_ok": 0, "runs_failed": 0},
            "mirror": {"dir": (os.getenv("DESK_BACKUP_MIRROR_DIR") or "").strip() or None, "last_success_utc": None, "snapshot": None, "error": None, "consecutive_failures": 0, "runs_ok": 0, "runs_failed": 0},
            "expiry": {"last_run_utc": None, "last_success_utc": None, "expired_last_run": 0, "expired_total": 0, "error": None, "consecutive_failures": 0, "runs_ok": 0, "runs_failed": 0},
        },
    }
    live_peak_lock = threading.Lock()
    live_peak_pnl: dict[tuple[str, str, float], float] = {}
    inflight_lock = threading.Lock()
    inflight_keys: set[str] = set()
    # Batch D: Read-only shadow notification router & private consumer cursor (never ACKs/resolves global queue!)
    from .ops_watchdog import EventNotificationRouter, check_cockpit_liveness, is_v8_notifier_enabled

    shadow_consumer_lock = threading.Lock()
    shadow_router = EventNotificationRouter(shadow_compare=not is_v8_notifier_enabled())
    shadow_consumer_seen_ids: set[str] = set()
    shadow_consumer_state: dict[str, Any] = {
        "cursor_seq": 0,
        "p0_cursor_seq": 0,
        "last_heartbeat_utc": None,
        "runs": 0,
        "last_batch_routed": 0,
        "total_routed": 0,
        "last_error": None,
    }

    def _drain_shadow_notification_router() -> dict[str, Any]:
        """Consume newly arrived pending events strictly read-only into EventNotificationRouter.

        - Preserves legacy notifier as sole active sender while `DESK_ENABLE_V8_NOTIFIER=0`.
        - Never ACKs or resolves any event in `state_store`.
        - Deduplicates `p0_events` and `events` by `event_id` BEFORE calling `shadow_router.route()`
          so a P0 event appearing on both dual-cursor lanes is routed and counted EXACTLY ONCE.
        """
        now_dt = datetime.now(timezone.utc)
        now_iso = now_dt.isoformat().replace("+00:00", "Z")
        with shadow_consumer_lock:
            try:
                routed_cnt = 0
                cur_seq = int(shadow_consumer_state["cursor_seq"])
                p0_seq = int(shadow_consumer_state["p0_cursor_seq"])
                for _ in range(10):
                    batch = state_store.fetch_pending_batch(
                        after_seq=cur_seq,
                        p0_after_seq=p0_seq,
                        min_priority=None,
                        limit=100,
                    )
                    # Merge both dual-cursor lanes by event_id (P0 lane first) before routing
                    merged_events: list[dict[str, Any]] = []
                    for ev in (batch.get("p0_events") or []) + (batch.get("events") or []):
                        ev_id = str(ev.get("event_id") or "")
                        if ev_id and ev_id in shadow_consumer_seen_ids:
                            continue
                        if ev_id:
                            shadow_consumer_seen_ids.add(ev_id)
                        merged_events.append(ev)
                    for ev in merged_events:
                        shadow_router.route(ev, now_utc=now_dt)
                        routed_cnt += 1
                    cur_seq = int(batch.get("next_after_seq") or cur_seq)
                    p0_seq = int(batch.get("p0_next_after_seq") or p0_seq)
                    if not batch.get("has_more") and not batch.get("p0_has_more"):
                        break
                shadow_consumer_state["cursor_seq"] = cur_seq
                shadow_consumer_state["p0_cursor_seq"] = p0_seq
                shadow_consumer_state["last_heartbeat_utc"] = now_iso
                shadow_consumer_state["runs"] = int(shadow_consumer_state["runs"]) + 1
                shadow_consumer_state["last_batch_routed"] = routed_cnt
                shadow_consumer_state["total_routed"] = int(shadow_consumer_state["total_routed"]) + routed_cnt
                shadow_consumer_state["last_error"] = None
            except Exception as exc:
                shadow_consumer_state["last_error"] = str(exc)
            return {
                "consumer": dict(shadow_consumer_state),
                "router_metrics": shadow_router.metrics.to_dict(),
                "recent_audit": list(shadow_router.audit_log[-10:]),
            }
    shared_client: BinanceClient | None = BinanceClient(cfg) if client_factory is None else None
    guards_enabled = (client_factory is None) if enable_embedded_guards is None else bool(enable_embedded_guards)
    ws_hub_enabled = _resolve_ws_hub_enabled(enable_ws_hub, client_factory)
    guard_manager = EmbeddedGuardManager(
        cfg,
        client_factory=guard_client_factory,
        state_store=state_store,
    )

    def _ws_client_factory() -> BinanceClient:
        if guard_client_factory is not None:
            return guard_client_factory()
        if client_factory is not None:
            return client_factory(cfg)
        c = BinanceClient(cfg)
        setattr(c, "_ws_owned", True)
        return c

    def _on_ws_be_handoff(cand: dict[str, Any]) -> None:
        if not (guards_enabled and cfg.allow_trading):
            return
        try:
            guard_manager.start_m2_policy_from_oco_leg(
                cand,
                user_approval=f"WS OCO 自动升级 M2_Champ 4态托管: {cand.get('symbol')}",
                poll_seconds=1.0,
            )
        except Exception as exc:
            sym = str(cand.get("symbol") or "").strip().upper()
            print(
                f"[cockpit] CRITICAL _on_ws_be_handoff failed for {sym or '?'}: {exc!r}",
                file=sys.stderr,
                flush=True,
            )
            try:
                state_store.push_event(
                    "WS_BE_HANDOFF_FAILED",
                    {
                        "symbol": sym,
                        "position_side": cand.get("position_side") or cand.get("side"),
                        "order_id": cand.get("order_id"),
                        "error": str(exc),
                    },
                    priority="P0_CRITICAL",
                    symbol=sym,
                )
            except Exception as push_exc:
                print(
                    f"[cockpit] CRITICAL failed to push WS_BE_HANDOFF_FAILED event: {push_exc!r}",
                    file=sys.stderr,
                    flush=True,
                )

    ws_oco_router = FastOcoOrderRouter(
        cfg,
        client_factory=_ws_client_factory,
        state_store=state_store,
        on_be_handoff=_on_ws_be_handoff,
        guard_manager=guard_manager,
    )
    ws_hub: BinanceWsHub | None = None
    if ws_hub_enabled:
        try:
            ws_hub = BinanceWsHub(
                cfg,
                client_factory=_ws_client_factory,
                state_store=state_store,
                connect_fn=ws_connect_fn,
            )
            ws_hub.on_order_update(ws_oco_router.on_order_update)
            guard_manager.attach_ws_hub(ws_hub)
        except Exception:
            ws_hub = None

    def _build_ws_health_summary() -> dict[str, Any]:
        if ws_hub is None:
            return {
                "enabled": ws_hub_enabled,
                "state": "DISABLED" if not ws_hub_enabled else "DEGRADED_REST",
                "last_msg_age_s": None,
                "reconnects": 0,
            }
        snap = ws_hub.status_snapshot()
        return {
            "enabled": True,
            "state": snap.get("state", "DISCONNECTED"),
            "last_msg_age_s": snap.get("last_msg_age_s"),
            "reconnects": int(snap.get("reconnects", 0) or 0),
        }

    @contextmanager
    def _get_client() -> Iterator[BinanceClient]:
        if shared_client is not None:
            yield shared_client
        else:
            assert client_factory is not None
            with client_factory(cfg) as c:
                yield c

    def _trigger_bg_refresh(key: str, fn: Callable[[], Any]) -> None:
        with inflight_lock:
            if key in inflight_keys:
                return
            inflight_keys.add(key)

        def _runner() -> None:
            try:
                fn()
            except Exception:
                pass
            finally:
                with inflight_lock:
                    inflight_keys.discard(key)

        threading.Thread(target=_runner, name=f"cockpit-bg-{key}", daemon=True).start()

    def _refresh_fng_cache(timeout: float = 4.0) -> dict[str, Any] | None:
        fng = fetch_fear_and_greed(cfg, timeout=timeout)
        if fng is None:
            return None
        fng_data = fng.model_dump()
        cache.set("fng", fng_data, ttl_seconds=1800.0, stale_seconds=7200.0)
        return fng_data

    def _collect_non_futures_balances(client: BinanceClient) -> dict[str, Any]:
        """Collect Spot/Funding/Earn balances on a 5-minute TTL to slash REST weight."""
        cached_nf = cache.get("overview_non_futures")
        if cached_nf is not None:
            return cached_nf
        svc = SnapshotService(client, cfg)
        out: dict[str, Any] = {
            "spot_usdt": 0.0,
            "funding_usdt": 0.0,
            "earn_usdt": 0.0,
            "spot_orders": [],
            "errors": [],
        }
        if not cfg.has_credentials:
            return out
        prices: dict[str, float] = {}
        try:
            prices = svc._build_price_map()
        except Exception as exc:
            out["errors"].append(f"行情价格表获取失败: {exc}")
        try:
            _, spot_orders, spot_usdt = svc._collect_spot(prices)
            out["spot_usdt"] = spot_usdt
            out["spot_orders"] = [o.model_dump() for o in spot_orders]
        except Exception as exc:
            out["errors"].append(f"现货账户采集失败: {exc}")
        if not cfg.binance_testnet:
            try:
                _, fund_usdt = svc._collect_funding(prices)
                out["funding_usdt"] = fund_usdt
            except Exception as exc:
                out["errors"].append(f"资金账户采集失败: {exc}")
            try:
                _, earn_usdt = svc._collect_earn(prices)
                out["earn_usdt"] = earn_usdt
            except Exception as exc:
                out["errors"].append(f"理财账户采集失败: {exc}")
        cache.set("overview_non_futures", out, ttl_seconds=300.0, stale_seconds=900.0)
        return out

    def _collect_overview_snapshot(
        client: BinanceClient,
        known_symbols: set[str],
    ) -> AccountSnapshot:
        """Weight-optimized snapshot for 20s /api/overview (per-symbol openOrders W=1, 5m non-futures cache)."""
        snap = AccountSnapshot(
            timestamp_utc=utc_now_iso(),
            environment=cfg.environment_name,
        )
        if not cfg.has_credentials:
            snap.errors.append("未配置 BINANCE_API_KEY / BINANCE_API_SECRET，跳过私有账户采集。")
            return snap

        # 1. Core Futures account + positions (W=5 + W=5)
        try:
            with ThreadPoolExecutor(max_workers=2) as pool:
                f_acct = pool.submit(client.get_futures_account)
                f_pos = pool.submit(client.get_futures_positions)
                account = f_acct.result()
                raw_positions = f_pos.result()

            margin_balance = _safe_float(account.get("totalMarginBalance"))
            wallet_balance = _safe_float(account.get("totalWalletBalance"))
            available = _safe_float(account.get("availableBalance"))
            unrealized = _safe_float(account.get("totalUnrealizedProfit"))
            maint_margin = _safe_float(account.get("totalMaintMargin"))
            margin_ratio = (maint_margin / margin_balance * 100.0) if margin_balance > 0 else None
            multi_assets = bool(account.get("multiAssetsMargin", False))
            acct_positions = account.get("positions", [])
            if multi_assets:
                margin_mode = "cross"
            elif isinstance(acct_positions, list) and acct_positions and all(
                bool(r.get("isolated")) is True for r in acct_positions if isinstance(r, dict)
            ):
                margin_mode = "isolated"
            else:
                margin_mode = "cross"

            snap.futures_margin_balance_usdt = round(margin_balance, 4)
            snap.futures_wallet_balance_usdt = round(wallet_balance, 4)
            snap.futures_available_usdt = round(available, 4)
            snap.futures_unrealized_pnl_usdt = round(unrealized, 4)
            snap.futures_maint_margin_usdt = round(maint_margin, 4)
            snap.futures_margin_ratio_pct = round(margin_ratio, 2) if margin_ratio is not None else None
            snap.futures_margin_mode = margin_mode  # type: ignore[assignment]
            snap.multi_assets_margin = multi_assets

            pos_rows: list[dict[str, Any]] = []
            pos_syms: set[str] = set()
            for row in raw_positions:
                amt = _safe_float(row.get("positionAmt"))
                if abs(amt) <= 1e-12:
                    continue
                pos_rows.append(row)
                sym = str(row.get("symbol", "")).upper()
                if sym:
                    pos_syms.add(sym)

            # 2. Per-symbol openOrders (W=1 each) + openAlgoOrders (W=1 each) — avoids W=40 all-symbol scan
            query_syms = sorted(pos_syms | known_symbols)
            raw_open_orders: list[dict[str, Any]] = []
            raw_algo_orders: list[dict[str, Any]] = []
            premium_map: dict[str, dict[str, Any]] = {}

            def _safe_call(fn: Callable[[], Any], default: Any) -> Any:
                try:
                    return fn()
                except Exception:
                    return default

            if query_syms:
                with ThreadPoolExecutor(max_workers=min(6, max(2, len(query_syms) * 2))) as pool:
                    oo_futs = [pool.submit(_safe_call, lambda s=s: client.get_futures_open_orders(s), []) for s in query_syms]
                    ao_futs = [pool.submit(_safe_call, lambda s=s: client.get_futures_open_algo_orders(s), []) for s in query_syms]
                    pr_futs = {
                        s: pool.submit(_safe_call, lambda s=s: client.get_futures_premium_index(s), None)
                        for s in sorted(pos_syms)
                    }
                    for f in oo_futs:
                        rows_i = f.result()
                        if isinstance(rows_i, list):
                            raw_open_orders.extend(rows_i)
                    for f in ao_futs:
                        rows_i = f.result()
                        if isinstance(rows_i, list):
                            raw_algo_orders.extend(rows_i)
                    for s, f in pr_futs.items():
                        pr = f.result()
                        if isinstance(pr, list) and pr:
                            pr = pr[0]
                        if isinstance(pr, dict):
                            premium_map[s] = pr

            positions: list[FuturesPosition] = []
            for row in pos_rows:
                amt = _safe_float(row.get("positionAmt"))
                sym = str(row.get("symbol", "")).upper()
                side = "LONG" if amt > 0 else "SHORT"
                qty = abs(amt)
                entry = _safe_float(row.get("entryPrice"))
                mark = _safe_float(row.get("markPrice"))
                liq = _safe_float(row.get("liquidationPrice"))
                lev = max(1, _safe_int(row.get("leverage"), 1))
                upnl = _safe_float(row.get("unRealizedProfit"))
                notional = abs(_safe_float(row.get("notional")))
                if notional <= 0 and mark > 0:
                    notional = qty * mark
                liq_dist: float | None = None
                if liq > 0 and mark > 0:
                    liq_dist = max(0.0, (mark - liq) / mark * 100.0) if side == "LONG" else max(0.0, (liq - mark) / mark * 100.0)
                init_margin = notional / lev if (notional > 0 and lev > 0) else 0.0
                roe = (upnl / init_margin * 100.0) if init_margin > 0 else None
                prem = premium_map.get(sym, {})
                fr = _safe_float(prem.get("lastFundingRate")) if "lastFundingRate" in prem else None
                nft = _safe_int(prem.get("nextFundingTime")) or None
                positions.append(
                    FuturesPosition(
                        symbol=sym,
                        position_side=str(row.get("positionSide", "BOTH")).upper(),
                        side=side,  # type: ignore[arg-type]
                        quantity=qty,
                        entry_price=entry,
                        mark_price=mark,
                        liquidation_price=liq,
                        liquidation_distance_pct=round(liq_dist, 2) if liq_dist is not None else None,
                        leverage=lev,
                        margin_type=str(row.get("marginType", "cross")).lower(),
                        notional_usdt=round(notional, 4),
                        unrealized_pnl=round(upnl, 4),
                        roe_pct=round(roe, 2) if roe is not None else None,
                        funding_rate=fr,
                        next_funding_time_ms=nft,
                    )
                )
            snap.futures_positions = positions

            seen_order_keys: set[tuple[bool, int]] = set()
            for row in raw_open_orders:
                oid = _safe_int(row.get("orderId"))
                if (False, oid) in seen_order_keys:
                    continue
                seen_order_keys.add((False, oid))
                snap.open_orders.append(
                    OpenOrder(
                        market="FUTURES",
                        symbol=str(row.get("symbol", "")).upper(),
                        order_id=oid,
                        side=str(row.get("side", "")).upper(),
                        position_side=str(row.get("positionSide", "BOTH")).upper(),
                        order_type=str(row.get("type", "")).upper(),
                        price=_safe_float(row.get("price")),
                        stop_price=_safe_float(row.get("stopPrice")),
                        orig_qty=_safe_float(row.get("origQty")),
                        executed_qty=_safe_float(row.get("executedQty")),
                        reduce_only=bool(row.get("reduceOnly", False)),
                        close_position=bool(row.get("closePosition", False)),
                        is_algo=False,
                        status=str(row.get("status", "NEW")).upper(),
                        update_time_ms=_safe_int(row.get("updateTime")),
                    )
                )
            for row in raw_algo_orders:
                aid = _safe_int(row.get("algoId") or row.get("orderId"))
                if (True, aid) in seen_order_keys:
                    continue
                seen_order_keys.add((True, aid))
                order_type = str(row.get("orderType") or row.get("type") or "").upper()
                if order_type == "TRAILING_STOP_MARKET" and not row.get("isActivated"):
                    algo_stop_px = _safe_float(
                        row.get("activatePrice") or row.get("triggerPrice") or row.get("stopPrice")
                    )
                else:
                    algo_stop_px = _safe_float(
                        row.get("triggerPrice") or row.get("activatePrice") or row.get("stopPrice")
                    )
                snap.open_orders.append(
                    OpenOrder(
                        market="FUTURES",
                        symbol=str(row.get("symbol", "")).upper(),
                        order_id=aid,
                        side=str(row.get("side", "")).upper(),
                        position_side=str(row.get("positionSide", "BOTH")).upper(),
                        order_type=order_type,
                        price=_safe_float(row.get("price")),
                        stop_price=algo_stop_px,
                        orig_qty=_safe_float(row.get("quantity") or row.get("origQty")),
                        executed_qty=0.0,
                        reduce_only=bool(row.get("reduceOnly", False)),
                        close_position=bool(row.get("closePosition", False)),
                        is_algo=True,
                        status=str(row.get("algoStatus") or row.get("status") or "NEW").upper(),
                        update_time_ms=_safe_int(row.get("updateTime") or row.get("createTime")),
                    )
                )

            # 3. Cached 24h income (120s TTL instead of 20s)
            cached_inc = cache.get("overview_income_24h")
            if cached_inc is not None:
                snap.income_24h = IncomeSummary.model_validate(cached_inc)
            else:
                try:
                    start_24h = int(time.time() * 1000) - 24 * 3600 * 1000
                    recs = client.get_futures_income(start_time_ms=start_24h, limit=500)
                    inc_24h = SnapshotService._summarize_income(recs, window_hours=24, min_time_ms=start_24h)
                    snap.income_24h = inc_24h
                    cache.set("overview_income_24h", inc_24h.model_dump(), ttl_seconds=120.0, stale_seconds=600.0)
                except Exception:
                    pass
        except Exception as exc:
            snap.errors.append(f"U本位合约采集失败: {exc}")

        # 4. Cached 5-minute Spot / Funding / Earn balances
        nf = _collect_non_futures_balances(client)
        snap.spot_usdt = float(nf.get("spot_usdt", 0.0))
        snap.funding_usdt = float(nf.get("funding_usdt", 0.0))
        snap.earn_usdt = float(nf.get("earn_usdt", 0.0))
        for raw_so in nf.get("spot_orders", []):
            try:
                snap.open_orders.append(OpenOrder.model_validate(raw_so))
            except Exception:
                pass
        snap.errors.extend(nf.get("errors", []))

        attach_position_protections(snap.futures_positions, snap.open_orders)
        snap.total_equity_usdt = round(
            snap.spot_usdt + snap.futures_margin_balance_usdt + snap.funding_usdt + snap.earn_usdt,
            4,
        )
        snap.alerts = evaluate_alerts(snap, cfg)
        return snap

    def _compute_overview() -> dict[str, Any]:
        store = AnnotationStore(cfg)
        active_anns = store.list_annotations(active_only=True)
        annotated_symbols = [x.symbol for x in active_anns]
        ann_by_sym = {x.symbol: x for x in active_anns}

        known_syms: set[str] = set(annotated_symbols)
        for g in guard_manager.list_guards():
            if g.get("symbol"):
                known_syms.add(str(g["symbol"]).upper())
        for pol in guard_manager.list_exit_policies():
            if pol.get("symbol"):
                known_syms.add(str(pol["symbol"]).upper())
        for grp in guard_manager.list_oco_groups():
            for leg in grp.get("candidates") or []:
                if leg.get("symbol"):
                    known_syms.add(str(leg["symbol"]).upper())
        try:
            for grp in state_store.list_active_oco_groups():
                for leg in grp.get("candidates") or []:
                    if leg.get("symbol"):
                        known_syms.add(str(leg["symbol"]).upper())
        except Exception:
            pass

        with _get_client() as client:
            snap = _collect_overview_snapshot(client, known_syms)

        if client_factory is not None:
            fng = fetch_fear_and_greed(cfg)
            fng_data = fng.model_dump() if fng else None
        else:
            fng_data, fng_fresh = cache.get_with_stale("fng")
            if fng_data is None or not fng_fresh:
                _trigger_bg_refresh("fng", lambda: _refresh_fng_cache(timeout=4.0))

        brain = BrainStore(cfg)
        profile = brain.load_profile()
        theses = brain.list_theses(status="ACTIVE")

        unprotected_positions = [
            {
                "symbol": p.symbol,
                "side": p.side,
                "quantity": p.quantity,
                "leverage": p.leverage,
                "margin_type": p.margin_type,
                "unrealized_pnl": p.unrealized_pnl,
            }
            for p in snap.futures_positions
            if not p.stop_loss_prices
        ]

        live_management: list[dict[str, Any]] = []
        active_pos_keys: set[tuple[str, str, float]] = set()
        core_keys = _load_core_slot_keys(cfg)
        risk_equity = _compute_risk_equity(snap)
        tier_limits = compute_autonomous_tier_limits(risk_equity)
        position_buckets: dict[str, Any] = {
            "swing": {"label": "短期波段 · A/B轨", "note": "主看盘区，关注触发与保本", "count": 0, "un_be_count": 0, "pnl_usdt": 0.0},
            "core": {"label": "长期底仓 · C轨", "note": "仅看 4h/1d 结构拐点，无需盯盘", "count": 0, "un_be_count": 0, "pnl_usdt": 0.0},
            "gold": {"label": "黄金独立双槽", "note": "1号主槽 + 2号保本解锁机动槽", "count": 0, "un_be_count": 0, "pnl_usdt": 0.0},
            "attention_count": 0,
        }
        reg_slot_cap = max(1, int(tier_limits.get("max_positions", 2)))
        slot_capacity: dict[str, Any] = {
            "tier": tier_limits["tier"],
            "risk_equity_usdt": round(risk_equity, 2),
            "regular": {
                "used": 0,
                "max": reg_slot_cap,
                "un_be": 0,
                "un_be_max": reg_slot_cap,
                "long_un_be": 0,
                "short_un_be": 0,
                "un_be_risk_usdt": 0.0,
                "un_be_risk_pct": 0.0,
                "items": [],
                "be_free_items": [],
            },
            "core": {
                "enabled": risk_equity >= 80.0,
                "used": 0,
                "max": 1,
                "un_be": 0,
                "un_be_risk_usdt": 0.0,
                "un_be_risk_pct": 0.0,
                "items": [],
                "be_free_items": [],
            },
            "gold": {
                "used": 0,
                "max": 2,
                "un_be": 0,
                "un_be_risk_usdt": 0.0,
                "un_be_risk_pct": 0.0,
                "slot2_unlocked": False,
                "combined_notional_usdt": 0.0,
                "combined_notional_mult": 0.0,
                "max_notional_mult": 8.0,
                "items": [],
            },
            "un_be_risk_usdt": 0.0,
            "un_be_risk_pct": 0.0,
            "independent_un_be_risk_usdt": 0.0,
            "all_tracks_un_be_risk_usdt": 0.0,
            "all_tracks_un_be_risk_pct": 0.0,
            "regular_risk_cap_pct": tier_limits.get("portfolio_risk_pct"),
            "core_risk_cap_pct": tier_limits.get("core_risk_pct"),
            "gold_risk_cap_pct": tier_limits.get("gold_risk_pct"),
            "global_risk_cap_pct": tier_limits.get("total_with_core_pct"),
            "daily_fuse_pct": tier_limits.get("daily_fuse_pct"),
        }
        gold_combined_notional = 0.0
        active_exit_policies = list(guard_manager.list_exit_policies())
        exit_policy_by_key: dict[tuple[str, str], dict[str, Any]] = {}
        for ep_row in active_exit_policies:
            ep_sym = str(ep_row.get("symbol") or "").strip().upper()
            ep_ps = str(ep_row.get("position_side") or "BOTH").strip().upper()
            if ep_sym:
                exit_policy_by_key[(ep_sym, ep_ps)] = ep_row
        try:
            for g_row in state_store.list_position_guards(active_only=True) or []:
                pv = str(g_row.get("policy_version") or "").strip().lower()
                if not pv.startswith("m2_champ"):
                    continue
                g_sym = str(g_row.get("symbol") or "").strip().upper()
                g_ps = str(g_row.get("position_side") or "BOTH").strip().upper()
                if g_sym and (g_sym, g_ps) not in exit_policy_by_key:
                    p_dict = g_row.get("policy") if isinstance(g_row.get("policy"), dict) else {}
                    persisted_pol = {
                        "guard_key": g_row.get("guard_key"),
                        "symbol": g_sym,
                        "position_side": g_ps,
                        "policy_version": g_row.get("policy_version"),
                        "horizon": p_dict.get("horizon"),
                        "regime": p_dict.get("regime"),
                        "stage": p_dict.get("stage") or g_row.get("stage") or "INIT",
                        "entry_price": p_dict.get("entry_price"),
                        "initial_sl": p_dict.get("initial_sl"),
                        "current_sl": p_dict.get("current_sl"),
                        "half_risk_trigger": p_dict.get("half_risk_trigger"),
                        "be_trigger": p_dict.get("be_trigger") if p_dict.get("be_trigger") is not None else g_row.get("be_trigger"),
                        "be_sl": p_dict.get("be_sl") if p_dict.get("be_sl") is not None else g_row.get("be_sl"),
                        "trim_price": p_dict.get("trim_price"),
                        "trim_filled": bool(p_dict.get("trim_filled", False)),
                        "chandelier_k_atr": p_dict.get("chandelier_k_atr"),
                        "move_count": int(p_dict.get("move_count") or 0),
                        "status": "ACTIVE",
                    }
                    exit_policy_by_key[(g_sym, g_ps)] = persisted_pol
                    active_exit_policies.append(persisted_pol)
        except Exception:
            pass

        with live_peak_lock:
            for p in snap.futures_positions:
                pkey = (p.symbol, p.side, round(float(p.entry_price), 8))
                active_pos_keys.add(pkey)
                cur_upnl = float(p.unrealized_pnl)
                if pkey not in live_peak_pnl:
                    try:
                        persisted_ext = state_store.get_position_pnl_extremes(p.symbol, p.side)
                        if persisted_ext is not None:
                            live_peak_pnl[pkey] = max(cur_upnl, float(persisted_ext.get("peak_pnl_usdt") or cur_upnl))
                    except Exception:
                        pass
                prev_peak = live_peak_pnl.get(pkey, cur_upnl)
                cur_peak = max(prev_peak, cur_upnl)
                live_peak_pnl[pkey] = cur_peak
                try:
                    ext = state_store.update_guard_pnl_extremes(
                        p.symbol,
                        p.side,
                        cur_upnl,
                        mark_price=float(p.mark_price),
                        entry_price=float(p.entry_price),
                    )
                    cur_peak = max(cur_peak, float(ext.get("peak_pnl_usdt") or cur_peak))
                    live_peak_pnl[pkey] = cur_peak
                except Exception:
                    pass
                raw_ann = ann_by_sym.get(p.symbol)
                matched_ann = raw_ann if (raw_ann is not None and raw_ann.bias == p.side) else None
                matched_policy = (
                    exit_policy_by_key.get((p.symbol, p.side))
                    or exit_policy_by_key.get((p.symbol, str(p.position_side or "BOTH").upper()))
                    or exit_policy_by_key.get((p.symbol, "BOTH"))
                )
                macro_info: Any = None
                try:
                    p_ep = float(p.entry_price or 0.0)
                    p_mp = float(p.mark_price or 0.0) or p_ep
                    p_sls = [float(x) for x in (p.stop_loss_prices or []) if float(x) > 0]
                    p_sl = (
                        float(matched_policy.get("initial_sl") or 0.0)
                        if (matched_policy and matched_policy.get("initial_sl"))
                        else (
                            (max(p_sls) if p.side == "LONG" else min(p_sls))
                            if p_sls
                            else (p_ep * (0.98 if p.side == "LONG" else 1.02))
                        )
                    )
                    if p_ep > 0 and p_sl > 0 and abs(p_ep - p_sl) > 0:
                        # Pass client=None so /api/overview strictly reads hot MacroKlineCache (0 REST weight)
                        macro_res = get_macro_structure_cached(
                            None,
                            cfg,
                            symbol=p.symbol,
                            direction=p.side,
                            entry_price=p_ep,
                            stop_price=p_sl,
                            mark_price=p_mp,
                        )
                        if (
                            macro_res.nearest_wall is not None
                            or macro_res.box is not None
                            or macro_res.ema1d_20 is not None
                        ):
                            macro_info = macro_res
                except Exception:
                    macro_info = None

                mgmt = _evaluate_live_position_management(
                    p,
                    matched_ann,
                    risk_equity if risk_equity > 0 else float(snap.total_equity_usdt),
                    cur_peak,
                    exit_policy=matched_policy,
                    macro_info=macro_info,
                )
                slot_cat, slot_label, slot_note = _classify_position_slot(p.symbol, p.side, core_keys)
                attention_needed = bool((not mgmt["sl_already_breakeven"]) or (not p.stop_loss_prices))
                mgmt["slot_category"] = slot_cat
                mgmt["slot_label"] = slot_label
                mgmt["slot_note"] = slot_note
                mgmt["attention_needed"] = attention_needed
                live_management.append(mgmt)

                b = position_buckets[slot_cat]
                b["count"] += 1
                b["pnl_usdt"] = round(float(b["pnl_usdt"]) + float(p.unrealized_pnl), 2)
                if attention_needed:
                    b["un_be_count"] += 1
                    position_buckets["attention_count"] += 1

                # Compute actual residual hard-SL risk using unified sizing formula (fallback if unavailable)
                pos_risk_usdt = 0.0
                if attention_needed and p.stop_loss_prices and float(p.entry_price) > 0:
                    is_long_pos = p.side == "LONG"
                    valid_sls = [
                        float(s)
                        for s in p.stop_loss_prices
                        if (float(s) < float(p.entry_price) if is_long_pos else float(s) > float(p.entry_price))
                    ]
                    if valid_sls:
                        eff_sl = max(valid_sls) if is_long_pos else min(valid_sls)
                        pos_qty = abs(float(p.quantity))
                        if _compute_pos_risk_fn is not None:
                            pos_risk_usdt = float(
                                _compute_pos_risk_fn(
                                    float(p.entry_price),
                                    eff_sl,
                                    pos_qty,
                                    p.side,
                                    is_new_maker=False,
                                )
                            )
                        else:
                            pos_risk_usdt = max(
                                0.0,
                                abs(float(p.entry_price) - eff_sl) * pos_qty + eff_sl * pos_qty * 0.0015,
                            )
                        slot_capacity["all_tracks_un_be_risk_usdt"] = round(
                            float(slot_capacity["all_tracks_un_be_risk_usdt"]) + pos_risk_usdt, 2
                        )
                        if slot_cat == "core":
                            slot_capacity["core"]["un_be_risk_usdt"] = round(
                                float(slot_capacity["core"]["un_be_risk_usdt"]) + pos_risk_usdt, 2
                            )
                            slot_capacity["independent_un_be_risk_usdt"] = round(
                                float(slot_capacity["independent_un_be_risk_usdt"]) + pos_risk_usdt, 2
                            )
                        elif slot_cat == "gold":
                            slot_capacity["gold"]["un_be_risk_usdt"] = round(
                                float(slot_capacity["gold"]["un_be_risk_usdt"]) + pos_risk_usdt, 2
                            )
                            slot_capacity["independent_un_be_risk_usdt"] = round(
                                float(slot_capacity["independent_un_be_risk_usdt"]) + pos_risk_usdt, 2
                            )
                        else:
                            slot_capacity["regular"]["un_be_risk_usdt"] = round(
                                float(slot_capacity["regular"]["un_be_risk_usdt"]) + pos_risk_usdt, 2
                            )

                slot_item = {
                    "symbol": p.symbol,
                    "side": p.side,
                    "be_locked": bool(mgmt["sl_already_breakeven"] and p.stop_loss_prices),
                    "risk_usdt": round(pos_risk_usdt, 2),
                }
                if slot_cat == "core":
                    if slot_item["be_locked"]:
                        slot_capacity["core"]["be_free_items"].append(slot_item)
                    else:
                        slot_capacity["core"]["used"] += 1
                        slot_capacity["core"]["un_be"] += 1
                        slot_capacity["core"]["items"].append(slot_item)
                elif slot_cat == "gold":
                    slot_capacity["gold"]["used"] += 1
                    slot_capacity["gold"]["items"].append(slot_item)
                    if not slot_item["be_locked"]:
                        slot_capacity["gold"]["un_be"] += 1
                    p_notional = abs(float(p.notional_usdt or 0.0))
                    if p_notional <= 0:
                        p_notional = abs(float(p.quantity or 0.0)) * (
                            float(p.mark_price or 0.0) or float(p.entry_price or 0.0)
                        )
                    gold_combined_notional += p_notional
                else:
                    if slot_item["be_locked"]:
                        slot_capacity["regular"]["be_free_items"].append(slot_item)
                    else:
                        slot_capacity["regular"]["used"] += 1
                        slot_capacity["regular"]["items"].append(slot_item)
                        slot_capacity["regular"]["un_be"] += 1
                        if p.side == "LONG":
                            slot_capacity["regular"]["long_un_be"] += 1
                        else:
                            slot_capacity["regular"]["short_un_be"] += 1
            for stale_key in [k for k in live_peak_pnl if k not in active_pos_keys]:
                del live_peak_pnl[stale_key]
        gold_used = int(slot_capacity["gold"]["used"])
        gold_un_be = int(slot_capacity["gold"]["un_be"])
        gold_items_list = slot_capacity["gold"]["items"]
        slot_capacity["gold"]["slot2_unlocked"] = bool(
            gold_used >= 1
            and (
                gold_un_be == 0
                or (gold_used >= 2 and any(bool(it.get("be_locked")) for it in gold_items_list))
            )
        )
        slot_capacity["gold"]["combined_notional_usdt"] = round(gold_combined_notional, 2)
        slot_capacity["gold"]["combined_notional_mult"] = (
            round(gold_combined_notional / risk_equity, 2) if risk_equity > 0 else 0.0
        )
        # Top-level exposure always pairs with the account cap. Pool figures live under their own key.
        slot_capacity["un_be_risk_usdt"] = slot_capacity["all_tracks_un_be_risk_usdt"]
        if risk_equity > 0:
            slot_capacity["un_be_risk_pct"] = round(slot_capacity["un_be_risk_usdt"] / risk_equity * 100.0, 1)
            slot_capacity["regular"]["un_be_risk_pct"] = round(
                float(slot_capacity["regular"]["un_be_risk_usdt"]) / risk_equity * 100.0, 1
            )
            slot_capacity["core"]["un_be_risk_pct"] = round(
                float(slot_capacity["core"]["un_be_risk_usdt"]) / risk_equity * 100.0, 1
            )
            slot_capacity["gold"]["un_be_risk_pct"] = round(
                float(slot_capacity["gold"]["un_be_risk_usdt"]) / risk_equity * 100.0, 1
            )
            slot_capacity["all_tracks_un_be_risk_pct"] = round(
                float(slot_capacity["all_tracks_un_be_risk_usdt"]) / risk_equity * 100.0, 1
            )

        order_tags_map: dict[str, dict[str, Any]] = {}
        try:
            for tag in state_store.list_order_tags(limit=500):
                oid_key = str(tag.get("order_id") or "")
                sym_oid_key = f"{tag.get('symbol')}:{oid_key}"
                if oid_key:
                    order_tags_map[oid_key] = tag
                    order_tags_map[sym_oid_key] = tag
        except Exception:
            pass

        payload = {
            "timestamp_utc": snap.timestamp_utc,
            "environment": snap.environment,
            "allow_trading": cfg.allow_trading,
            "total_equity_usdt": snap.total_equity_usdt,
            "spot_usdt": snap.spot_usdt,
            "futures_margin_balance_usdt": snap.futures_margin_balance_usdt,
            "futures_available_usdt": snap.futures_available_usdt,
            "futures_unrealized_pnl_usdt": snap.futures_unrealized_pnl_usdt,
            "futures_margin_ratio_pct": snap.futures_margin_ratio_pct,
            "futures_margin_mode": snap.futures_margin_mode,
            "multi_assets_margin": snap.multi_assets_margin,
            "unprotected_positions": unprotected_positions,
            "live_management": live_management,
            "position_buckets": position_buckets,
            "slot_capacity": slot_capacity,
            "funding_usdt": snap.funding_usdt,
            "earn_usdt": snap.earn_usdt,
            "futures_positions": [p.model_dump() for p in snap.futures_positions],
            "open_orders": [o.model_dump() for o in snap.open_orders],
            "order_tags": order_tags_map,
            "income_24h": snap.income_24h.model_dump() if snap.income_24h else None,
            "alerts": [a.model_dump() for a in snap.alerts],
            "errors": snap.errors,
            "fear_and_greed": fng_data,
            "profile": profile.model_dump(),
            "active_theses": [t.model_dump() for t in theses],
            "annotated_symbols": annotated_symbols,
            "oco_groups": guard_manager.list_oco_groups(),
            "exit_policies": active_exit_policies,
            "used_weight_1m": shared_client.used_weight_1m if shared_client is not None else 0,
            "ws": _build_ws_health_summary(),
        }
        cache.set("overview", payload, ttl_seconds=20.0, stale_seconds=300.0)
        return payload

    def _compute_context(sym: str) -> dict[str, Any]:
        with _get_client() as client:
            ctx = _collect_context_concurrent(client, sym)
        data = ctx.model_dump()
        cache.set(f"context:{sym}", data, ttl_seconds=30.0, stale_seconds=300.0)
        return data

    def _compute_scan(top: int, min_vol: float) -> dict[str, Any]:
        with _get_client() as client:
            res = MarketScanner(client, cfg).scan(min_quote_volume=min_vol, top_n=top)
        data = res.model_dump()
        cache.set(f"scan:{top}:{int(min_vol)}", data, ttl_seconds=60.0, stale_seconds=300.0)
        return data

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        if client_factory is None:
            def _warmup() -> None:
                for step in (
                    lambda: _refresh_fng_cache(timeout=4.0),
                    _compute_overview,
                    lambda: _compute_scan(12, 30_000_000.0),
                ):
                    try:
                        step()
                    except Exception:
                        pass

            threading.Thread(target=_warmup, name="cockpit-warmup", daemon=True).start()
        if maintenance_enabled:
            from .desk_backup import maintain

            threading.Thread(
                target=maintain,
                args=(state_store, shutdown_event, maintenance_health),
                kwargs={"health_lock": maintenance_lock},
                name="desk-maintenance",
                daemon=True,
            ).start()

            def _shadow_notifier_loop() -> None:
                while not shutdown_event.is_set():
                    _drain_shadow_notification_router()
                    if shutdown_event.wait(15.0):
                        break

            threading.Thread(
                target=_shadow_notifier_loop,
                name="v8-shadow-notifier",
                daemon=True,
            ).start()
        if guards_enabled and cfg.allow_trading:
            threading.Thread(
                target=guard_manager.restore_persisted,
                name="cockpit-guard-restore",
                daemon=True,
            ).start()
        if ws_hub is not None:
            try:
                await ws_hub.start()
            except Exception as exc:
                ws_hub.last_error = f"ws_hub start failed (degraded to REST): {exc}"
                ws_hub.mode = "DEGRADED_REST"
            try:
                guard_manager.attach_ws_hub(ws_hub)
            except Exception:
                pass
        try:
            yield
        finally:
            shutdown_event.set()
            if ws_hub is not None:
                try:
                    await ws_hub.stop()
                except Exception:
                    pass
            guard_manager.stop_all()
            if shared_client is not None:
                shared_client.close()

    app = FastAPI(
        title="Binance Assistant Visual Cockpit",
        version="0.2.0",
        docs_url=None,
        redoc_url=None,
        lifespan=lifespan,
    )
    app.state.guard_manager = guard_manager
    app.state.exit_engine = guard_manager.exit_engine
    app.state.state_store = state_store
    app.state.ws_hub = ws_hub
    app.state.ws_oco_router = ws_oco_router
    app.add_middleware(GZipMiddleware, minimum_size=1024)

    if STATIC_DIR.exists():
        app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    @app.get("/")
    def index() -> FileResponse:
        idx = STATIC_DIR / "index.html"
        if not idx.exists():
            raise HTTPException(status_code=404, detail="index.html not found")
        return FileResponse(str(idx), headers={"Cache-Control": "no-store"})

    @app.get("/api/health")
    def api_health() -> dict[str, Any]:
        active_embedded = guard_manager.list_guards()
        active_ocos = guard_manager.list_oco_groups()
        active_exit_policies = guard_manager.list_exit_policies()
        exit_policy_summaries = [
            {
                "guard_key": p.get("guard_key"),
                "symbol": p.get("symbol"),
                "position_side": p.get("position_side"),
                "policy_version": p.get("policy_version"),
                "horizon": p.get("horizon"),
                "regime": p.get("regime"),
                "stage": p.get("stage"),
                "entry_price": p.get("entry_price"),
                "initial_sl": p.get("initial_sl"),
                "current_sl": p.get("current_sl"),
                "be_trigger": p.get("be_trigger"),
                "be_sl": p.get("be_sl"),
                "chandelier_k_atr": p.get("chandelier_k_atr"),
                "peak_combined_pnl": p.get("peak_combined_pnl"),
                "move_count": p.get("move_count"),
                "control_shadow_id": p.get("control_shadow_id"),
            }
            for p in active_exit_policies
        ]
        pending_summary = state_store.pending_summary()
        pending_evs = int(pending_summary["total"])
        with maintenance_lock:
            maint_copy = {
                k: (
                    {tk: dict(tv) for tk, tv in v.items()}
                    if k == "tasks" and isinstance(v, dict)
                    else v
                )
                for k, v in maintenance_health.items()
            }
        last_ok = maint_copy.get("last_success_utc")
        backup_age_s: float | None = None
        if isinstance(last_ok, str) and last_ok:
            try:
                last_dt = datetime.fromisoformat(last_ok.replace("Z", "+00:00"))
                backup_age_s = round(max(0.0, (datetime.now(timezone.utc) - last_dt).total_seconds()), 1)
            except Exception:
                backup_age_s = None
        maint_copy["backup_age_seconds"] = backup_age_s
        return {
            "ok": True,
            "environment": cfg.environment_name,
            "allow_trading": cfg.allow_trading,
            "port": port,
            "used_weight_1m": shared_client.used_weight_1m if shared_client is not None else 0,
            "ws": _build_ws_health_summary(),
            "embedded_guards_enabled": guards_enabled,
            "embedded_guards_active": len(active_embedded),
            "embedded_guards": active_embedded,
            "exit_policies_active": len(active_exit_policies),
            "exit_policies": exit_policy_summaries,
            "oco_groups_active": len(active_ocos),
            "oco_groups": active_ocos,
            "pending_events": pending_evs,
            "pending_events_summary": pending_summary,
            "maintenance": maint_copy,
        }

    @app.get("/api/ws/status")
    def api_ws_status() -> dict[str, Any]:
        if ws_hub is None:
            return {
                "enabled": ws_hub_enabled,
                "state": "DISABLED" if not ws_hub_enabled else "DEGRADED_REST",
                "mode": "DISABLED" if not ws_hub_enabled else "DEGRADED_REST",
                "running": False,
                "user_ws_connected": False,
                "public_ws_connected": False,
                "last_msg_age_s": None,
                "reconnects": 0,
                "tracked_symbols_count": 0,
                "radar_alerts_emitted": 0,
                "shadows_settled": 0,
                "last_error": "",
            }
        snap = ws_hub.status_snapshot()
        snap["enabled"] = True
        return snap

    @app.get("/api/guards")
    def api_guards() -> dict[str, Any]:
        return {
            "enabled": guards_enabled,
            "guards": guard_manager.list_guards(),
            "exit_policies": guard_manager.list_exit_policies(),
            "oco_groups": guard_manager.list_oco_groups(),
        }

    @app.get("/api/exit-policies")
    def api_list_exit_policies() -> dict[str, Any]:
        policies = guard_manager.list_exit_policies()
        return {
            "enabled": guards_enabled,
            "count": len(policies),
            "exit_policies": policies,
        }

    @app.post("/api/exit-policies")
    def api_start_exit_policy(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
        if not guards_enabled:
            raise HTTPException(status_code=503, detail="Embedded guard manager is disabled.")
        try:
            pol_dict: dict[str, Any]
            if isinstance(payload.get("policy"), dict):
                pol_dict = dict(payload["policy"])
                for k, v in payload.items():
                    if k not in {
                        "policy",
                        "create_control_shadow",
                        "min_notional",
                        "step_size",
                        "equity_usdt",
                    } and k not in pol_dict:
                        pol_dict[k] = v
            else:
                pol_dict = {
                    k: v
                    for k, v in payload.items()
                    if k not in {"create_control_shadow", "min_notional", "step_size", "equity_usdt"}
                }

            create_ctrl = bool(payload.get("create_control_shadow", True))
            sym = str(pol_dict.get("symbol") or "").strip().upper()
            ep = float(pol_dict.get("entry_price") if pol_dict.get("entry_price") is not None else (pol_dict.get("entry") or 0.0))
            sl = float(pol_dict.get("initial_sl") if pol_dict.get("initial_sl") is not None else (pol_dict.get("sl") or 0.0))
            qty = float(pol_dict.get("position_qty") if pol_dict.get("position_qty") is not None else (pol_dict.get("qty") or 0.0))
            trim_px = pol_dict.get("trim_price")
            trim_ratio = float(pol_dict.get("trim_ratio") if pol_dict.get("trim_ratio") is not None else 0.30)

            min_notional = payload.get("min_notional")
            step_size = payload.get("step_size")
            equity_usdt = float(payload.get("equity_usdt") if payload.get("equity_usdt") is not None else 100.0)

            if (min_notional is None or step_size is None) and sym and qty > 0.0 and trim_px is not None:
                try:
                    with _get_client() as client:
                        flt = _get_symbol_filters(client, sym)
                        if min_notional is None:
                            min_notional = float(flt.get("min_notional") or 5.0)
                        if step_size is None:
                            step_size = float(flt.get("step_size") or 0.0)
                except Exception:
                    pass

            fold_res: dict[str, Any] | None = None
            if qty > 0.0 and trim_px is not None and float(trim_px) > 0.0 and trim_ratio > 0.0:
                fold_res = fold_exit_legs(
                    total_qty=qty,
                    entry_price=ep,
                    sl_price=sl,
                    trim_price=float(trim_px),
                    trim_ratio=trim_ratio,
                    min_notional=float(min_notional if min_notional is not None else 5.0),
                    step_size=float(step_size if step_size is not None else 0.0),
                    equity_usdt=equity_usdt,
                )

            return guard_manager.start_exit_policy(
                pol_dict,
                create_control_shadow=create_ctrl,
                fold_result=fold_res,
                min_notional=float(min_notional) if min_notional is not None else None,
                step_size=float(step_size) if step_size is not None else None,
                equity_usdt=equity_usdt,
            )
        except TradingDisabledError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except (PlanValidationError, ValueError, TypeError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except BinanceApiError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @app.delete("/api/exit-policies/{guard_key}")
    def api_stop_exit_policy(guard_key: str) -> dict[str, Any]:
        return guard_manager.stop_exit_policy(guard_key, deactivate_in_store=True)

    @app.post("/api/guards/be/link-pyramid")
    def api_link_pyramid_order(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
        sym = str(payload.get("symbol") or "").strip().upper()
        ps = str(payload.get("position_side") or "BOTH").strip().upper()
        try:
            oid = int(payload.get("order_id") or 0)
        except (TypeError, ValueError) as exc:
            raise HTTPException(status_code=400, detail="order_id 无效") from exc
        if not sym or oid <= 0:
            raise HTTPException(status_code=400, detail="symbol 与 order_id 必填")
        linked = guard_manager.link_pyramid_order(
            symbol=sym,
            position_side=ps,
            order_id=oid,
            side=str(payload.get("side") or ""),
            qty=float(payload.get("qty") or 0.0),
            price=float(payload.get("price") or 0.0),
        )
        return {"ok": True, "symbol": sym, "position_side": ps, "linked_pyramid_orders": linked}

    @app.get("/api/oco-groups")
    def api_list_oco_groups() -> dict[str, Any]:
        return {
            "enabled": guards_enabled,
            "oco_groups": guard_manager.list_oco_groups(),
            "persisted_active": state_store.list_active_oco_groups(),
        }

    @app.post("/api/oco-groups")
    def api_start_oco_group(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
        if not guards_enabled:
            raise HTTPException(status_code=503, detail="Embedded guard manager is disabled.")
        try:
            return guard_manager.start_oco_group(
                candidates=list(payload.get("candidates") or []),
                user_approval=str(payload.get("user_approval") or ""),
                max_fills=int(payload.get("max_fills", 1)),
                poll_seconds=float(payload.get("poll_seconds", 3.0)),
                expire_hours=(
                    float(payload["expire_hours"])
                    if payload.get("expire_hours") is not None
                    else 6.0
                ),
                group_id=payload.get("group_id"),
                register_cockpit_be=bool(payload.get("register_cockpit_be", True)),
            )
        except TradingDisabledError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except PlanValidationError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except BinanceApiError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @app.delete("/api/oco-groups/{group_id}")
    def api_stop_oco_group(
        group_id: str,
        cancel_orders: bool = Query(default=False),
    ) -> dict[str, Any]:
        return guard_manager.stop_oco_group(
            group_id,
            cancel_orders=cancel_orders,
            remove_persisted=True,
        )

    @app.get("/api/events/p0")
    def api_events_p0(
        after_seq: int = Query(default=0, ge=0),
        limit: int = Query(default=100, ge=1, le=500),
    ) -> dict[str, Any]:
        p0_rows = state_store.list_pending_p0_events(after_seq=after_seq, limit=limit + 1)
        has_more = len(p0_rows) > limit
        p0_events = p0_rows[:limit]
        summary = state_store.pending_summary()
        return {
            "latest_seq": state_store.latest_event_seq(),
            "next_after_seq": p0_events[-1]["seq"] if p0_events else int(after_seq),
            "has_more": has_more,
            "critical_pending": int(summary["critical_pending"]),
            "count": len(p0_events),
            "events": p0_events,
        }

    @app.get("/api/events/pending")
    def api_events_pending(
        after_seq: int = Query(default=0, ge=0),
        p0_after_seq: int | None = Query(default=None, ge=0),
        min_priority: str | None = Query(default=None),
        limit: int = Query(default=100, ge=1, le=500),
    ) -> dict[str, Any]:
        batch = state_store.fetch_pending_batch(
            after_seq=after_seq,
            min_priority=min_priority,
            limit=limit,
            p0_after_seq=p0_after_seq,
        )
        events = batch["events"]
        return {
            "latest_seq": state_store.latest_event_seq(),
            "next_after_seq": batch["next_after_seq"],
            "has_more": batch["has_more"],
            "count": len(events),
            "p0_events": batch["p0_events"],
            "p0_next_after_seq": batch["p0_next_after_seq"],
            "p0_has_more": batch["p0_has_more"],
            "events": events,
        }

    @app.get("/api/events/wait")
    def api_events_wait(
        after_seq: int = Query(default=0, ge=0),
        p0_after_seq: int | None = Query(default=None, ge=0),
        min_priority: str = Query(default="P1_ACTIONABLE"),
        timeout: float = Query(default=30.0, ge=0.05, le=1800.0),
        limit: int = Query(default=100, ge=1, le=500),
        deadline_bjt: str | None = Query(default=None),
        ack: bool = Query(default=False),
    ) -> dict[str, Any]:
        eff_timeout = float(timeout)
        if deadline_bjt and deadline_bjt.strip():
            try:
                dl_utc = parse_deadline_bjt(deadline_bjt, max_minutes=None)
                rem_sec = (dl_utc - datetime.now(timezone.utc)).total_seconds()
                eff_timeout = max(0.05, min(eff_timeout, rem_sec))
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc

        batch = state_store.wait_for_events_batch(
            after_seq=after_seq,
            min_priority=min_priority,
            timeout_seconds=eff_timeout,
            limit=limit,
            p0_after_seq=p0_after_seq,
            stop_event=shutdown_event,
        )
        events = batch["events"]
        p0_events = batch["p0_events"]
        if ack and events:
            state_store.ack_events(event_ids=[e["event_id"] for e in events])
        return {
            "event": "EVENTS_READY" if (events or p0_events) else "TIMEOUT",
            "latest_seq": state_store.latest_event_seq(),
            "next_after_seq": batch["next_after_seq"],
            "has_more": batch["has_more"],
            "count": len(events),
            "p0_events": p0_events,
            "p0_next_after_seq": batch["p0_next_after_seq"],
            "p0_has_more": batch["p0_has_more"],
            "events": events,
        }

    @app.post("/api/events/resolve")
    def api_events_resolve(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
        try:
            changed = state_store.resolve_event(
                payload.get("event_id"),  # type: ignore[arg-type]
                payload.get("actor"),  # type: ignore[arg-type]
                payload.get("note"),  # type: ignore[arg-type]
                actor_source="self_reported",
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return {
            "ok": True,
            "resolved": changed,
            "actor_source": "self_reported",
            "pending_events": state_store.pending_count(),
        }

    @app.post("/api/events/ack")
    def api_events_ack(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
        up_to_seq = payload.get("up_to_seq")
        event_ids = payload.get("event_ids")
        has_seq = up_to_seq is not None
        has_ids = event_ids is not None
        if has_seq and has_ids:
            raise HTTPException(status_code=422, detail="Choose only one acknowledgment selector: up_to_seq or event_ids")
        if not has_seq and not has_ids:
            raise HTTPException(status_code=422, detail="Provide either up_to_seq or event_ids")
        if has_ids and not isinstance(event_ids, list):
            raise HTTPException(status_code=422, detail="event_ids must be a list of strings")
        if has_seq and isinstance(up_to_seq, bool):
            raise HTTPException(status_code=422, detail="up_to_seq must be an integer")
        try:
            acked = state_store.ack_events(
                up_to_seq=int(up_to_seq) if has_seq else None,
                event_ids=[str(x) for x in event_ids] if has_ids else None,
            )
        except (TypeError, ValueError) as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return {
            "ok": True,
            "acked": acked,
            "latest_seq": state_store.latest_event_seq(),
            "pending_events": state_store.pending_count(),
        }

    @app.post("/api/events/note")
    def api_events_note(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
        note = str(payload.get("note") or payload.get("message") or "").strip()
        if not note:
            raise HTTPException(status_code=400, detail="note 不能为空")
        sym = str(payload.get("symbol") or "").strip().upper()
        prio = str(payload.get("priority") or "P1_ACTIONABLE").strip().upper()
        ev = state_store.push_event(
            "USER_COCKPIT_NOTE",
            {"note": note, "symbol": sym},
            priority=prio,
            symbol=sym,
        )
        return {"ok": True, "event": ev}

    @app.get("/api/ops/metrics")
    def api_ops_metrics() -> dict[str, Any]:
        """Read-only v8 Batch D ops, shadow notification router & liveness summary."""
        from .decision_store import is_decision_card_enforced, is_decision_cards_enabled

        shadow_snap = _drain_shadow_notification_router()

        with state_store._connect() as conn:
            cards_cnt = int(conn.execute("SELECT COUNT(*) FROM decision_cards").fetchone()[0])
            snaps_cnt = int(conn.execute("SELECT COUNT(*) FROM fact_snapshots").fetchone()[0])
            allocs_cnt = int(conn.execute("SELECT COUNT(*) FROM execution_allocations").fetchone()[0])
            reviews_cnt = int(conn.execute("SELECT COUNT(*) FROM decision_reviews").fetchone()[0])

        with maintenance_lock:
            maint_copy = dict(maintenance_health)

        pending_summary = state_store.pending_summary()
        ws_sum = _build_ws_health_summary()
        liveness = check_cockpit_liveness(
            health_payload={
                "ws": ws_sum,
                "pending_events_summary": pending_summary,
                "maintenance": maint_copy,
            },
            consumer_last_heartbeat_utc=shadow_snap["consumer"].get("last_heartbeat_utc"),
        )

        return {
            "feature_switches": {
                "default_pulse_view": (os.getenv("DESK_DEFAULT_PULSE_VIEW") or "legacy").strip().lower(),
                "decision_cards_enabled": is_decision_cards_enabled(),
                "decision_card_enforced": is_decision_card_enforced(),
                "v8_notifier_enabled": is_v8_notifier_enabled(),
                "maintenance_enabled": bool(maintenance_enabled),
            },
            "pending_events": state_store.pending_count(),
            "pending_events_summary": pending_summary,
            "v8_ledger_counts": {
                "fact_snapshots": snaps_cnt,
                "decision_cards": cards_cnt,
                "execution_allocations": allocs_cnt,
                "decision_reviews": reviews_cnt,
            },
            "shadow_consumer": shadow_snap["consumer"],
            "notification_router": shadow_snap["router_metrics"],
            "watchdog_liveness": liveness,
            "maintenance": maint_copy,
        }

    @app.get("/api/shadows")
    def api_list_shadows(
        status: str | None = Query(default=None),
        symbol: str | None = Query(default=None),
        variant: str | None = Query(default=None),
        limit: int = Query(default=100, ge=1, le=500),
    ) -> dict[str, Any]:
        items = state_store.list_shadow_trades(
            status=status,
            symbol=symbol,
            variant=variant,
            limit=limit,
        )
        return {"count": len(items), "shadows": items}

    @app.post("/api/shadows")
    def api_add_shadow(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
        try:
            rec = state_store.add_shadow_trade(
                symbol=str(payload.get("symbol") or ""),
                side=str(payload.get("side") or ""),
                entry_price=float(payload.get("entry_price") or 0),
                stop_loss=float(payload.get("stop_loss") or 0),
                take_profit=(
                    float(payload["take_profit"]) if payload.get("take_profit") is not None else None
                ),
                hypothesis_id=str(payload.get("hypothesis_id") or ""),
                variant=str(payload.get("variant") or ""),
                qty=float(payload.get("qty") or 0.0),
                risk_usdt=float(payload.get("risk_usdt") or 0.0),
                note=str(payload.get("note") or ""),
                meta=payload.get("meta") if isinstance(payload.get("meta"), dict) else None,
            )
            return {"ok": True, "shadow": rec}
        except (TypeError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/shadows/{shadow_id}/settle")
    def api_settle_shadow(shadow_id: str, payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
        try:
            status_val = str(payload.get("status") or "CLOSED")
            exit_px = float(payload.get("exit_price") or 0)
            if exit_px <= 0:
                raise ValueError("exit_price 必须大于 0")
            rec = state_store.settle_shadow_trade(
                shadow_id,
                status=status_val,
                exit_price=exit_px,
                sim_pnl_usdt=(
                    float(payload["sim_pnl_usdt"]) if payload.get("sim_pnl_usdt") is not None else None
                ),
                sim_r=float(payload["sim_r"]) if payload.get("sim_r") is not None else None,
                note=payload.get("note"),
            )
        except (TypeError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        if rec is None:
            raise HTTPException(status_code=404, detail=f"未找到影子单 {shadow_id}")
        return {"ok": True, "shadow": rec}

    @app.post("/api/guards/be")
    def api_start_be_guard(payload: dict[str, Any] = Body(...)) -> dict[str, Any]:
        if not guards_enabled:
            raise HTTPException(status_code=503, detail="Embedded guard manager is disabled.")
        try:
            return guard_manager.start_be_guard(
                symbol=str(payload.get("symbol") or ""),
                user_approval=str(payload.get("user_approval") or ""),
                be_trigger=payload.get("be_trigger"),
                be_sl=payload.get("be_sl"),
                lock_trigger=payload.get("lock_trigger"),
                lock_sl=payload.get("lock_sl"),
                position_side=payload.get("position_side"),
                fee_buffer_bps=float(payload.get("fee_buffer_bps", 12.0)),
                poll_seconds=float(payload.get("poll_seconds", 1.0)),
                max_hours=float(payload.get("max_hours", 72.0)),
                clean_orphans_on_close=bool(payload.get("clean_orphans_on_close", True)),
                policy=payload.get("policy") if isinstance(payload.get("policy"), dict) else None,
            )
        except TradingDisabledError as exc:
            raise HTTPException(status_code=403, detail=str(exc)) from exc
        except PlanValidationError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except BinanceApiError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc

    @app.delete("/api/guards/be/{symbol}/{position_side}")
    def api_stop_be_guard(symbol: str, position_side: str) -> dict[str, Any]:
        return guard_manager.stop_be_guard(symbol, position_side, remove_persisted=True)

    @app.get("/api/annotations")
    def api_annotations(symbol: str = Query(default="")) -> dict[str, Any]:
        store = AnnotationStore(cfg)
        items = store.list_annotations(symbol=symbol.strip() or None, active_only=True)
        return {"annotations": [x.model_dump() for x in items]}

    @app.get("/api/annotations/history")
    def api_annotations_history(
        symbol: str = Query(default=""),
        limit: int = Query(default=30, ge=1, le=100),
    ) -> dict[str, Any]:
        store = AnnotationStore(cfg)
        sym_filter = symbol.strip() or None
        items = store.list_history(symbol=sym_filter, limit=limit)
        all_hist = store.list_history(symbol=sym_filter, limit=200)
        return {
            "history": [x.model_dump() for x in items],
            "stats": store.history_stats(all_hist),
        }

    @app.get("/api/overview")
    def api_overview(force: bool = Query(default=False)) -> JSONResponse:
        store = AnnotationStore(cfg)
        active_anns = store.list_annotations(active_only=True)
        annotated_symbols = [x.symbol for x in active_anns]
        if force:
            payload = _compute_overview()
            payload["annotated_symbols"] = annotated_symbols
            return JSONResponse(payload)
        cached, is_fresh = cache.get_with_stale("overview")
        if cached is not None:
            if not is_fresh and client_factory is None:
                _trigger_bg_refresh("overview", _compute_overview)
            payload = dict(cached)
            payload["annotated_symbols"] = annotated_symbols
            return JSONResponse(payload)

        payload = _compute_overview()
        payload["annotated_symbols"] = annotated_symbols
        return JSONResponse(payload)

    @app.get("/api/klines")
    def api_klines(
        symbol: str = Query(default="ETHUSDT"),
        interval: str = Query(default="15m"),
        limit: int = Query(default=250, ge=30, le=500),
    ) -> JSONResponse:
        sym = symbol.strip().upper()
        iv = interval.strip()
        if not sym:
            raise HTTPException(status_code=400, detail="symbol is required")
        if iv not in ALLOWED_INTERVALS:
            raise HTTPException(status_code=400, detail=f"unsupported interval: {iv}")

        cache_key = f"klines:{sym}:{iv}:{limit}"
        payload = cache.get(cache_key)
        if payload is None:
            with _get_client() as client:
                is_futures = True
                try:
                    raw_klines = client.get_futures_klines(sym, iv, limit=limit)
                except BinanceApiError:
                    is_futures = False
                    try:
                        raw_klines = client.get_spot_klines(sym, iv, limit=limit)
                    except BinanceApiError as exc:
                        raise HTTPException(status_code=502, detail=str(exc)) from exc

            bars = [
                {
                    "timestamp": int(k[0]),
                    "open": float(k[1]),
                    "high": float(k[2]),
                    "low": float(k[3]),
                    "close": float(k[4]),
                    "volume": float(k[5]),
                }
                for k in raw_klines
            ]
            active_tf = summarize_klines(iv, raw_klines)
            last_price = bars[-1]["close"] if bars else 0.0

            payload = {
                "symbol": sym,
                "interval": iv,
                "is_futures": is_futures,
                "last_price": last_price,
                "bars": bars,
                "active_tf": active_tf.model_dump() if active_tf else None,
            }
            cache.set(cache_key, payload, ttl_seconds=2.5, stale_seconds=15.0)

        out = dict(payload)
        store = AnnotationStore(cfg)
        ann_list = store.list_annotations(symbol=sym, active_only=True)
        lc = (
            evaluate_annotation_lifecycle(
                ann_list[0],
                out["bars"],
                current_price=out["last_price"],
            )
            if ann_list
            else None
        )
        auto_archived = False
        if lc and lc.get("status") in TERMINAL_STATUSES:
            archived = store.archive_annotation(ann_list[0].annotation_id, lc)
            if archived is not None:
                auto_archived = True
                cache.delete("overview")
                out["annotated_symbols"] = [x.symbol for x in store.list_annotations(active_only=True)]
        out["annotation_lifecycle"] = lc
        out["auto_archived"] = auto_archived
        return JSONResponse(out)

    @app.get("/api/context")
    def api_context(symbol: str = Query(default="ETHUSDT")) -> JSONResponse:
        sym = symbol.strip().upper()
        if not sym:
            raise HTTPException(status_code=400, detail="symbol is required")
        cache_key = f"context:{sym}"
        cached, is_fresh = cache.get_with_stale(cache_key)
        if cached is not None:
            if not is_fresh and client_factory is None:
                _trigger_bg_refresh(cache_key, lambda s=sym: _compute_context(s))
            return JSONResponse(cached)

        try:
            data = _compute_context(sym)
        except BinanceApiError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc
        return JSONResponse(data)

    @app.get("/api/scan")
    def api_scan(
        top: int = Query(default=12, ge=1, le=30),
        min_vol: float = Query(default=30_000_000.0, ge=0.0),
    ) -> JSONResponse:
        cache_key = f"scan:{top}:{int(min_vol)}"
        cached, is_fresh = cache.get_with_stale(cache_key)
        if cached is not None:
            if not is_fresh and client_factory is None:
                _trigger_bg_refresh(cache_key, lambda t=top, v=min_vol: _compute_scan(t, v))
            return JSONResponse(cached)
        try:
            data = _compute_scan(top, min_vol)
        except BinanceApiError as exc:
            raise HTTPException(status_code=502, detail=str(exc)) from exc
        return JSONResponse(data)

    @app.get("/api/size")
    def api_size(
        symbol: str = Query(...),
        side: str = Query(...),
        stop_price: float = Query(...),
        entry_price: float | None = Query(default=None),
        take_profit_price: float | None = Query(default=None),
        risk_usdt: float | None = Query(default=None),
        equity_usdt: float | None = Query(default=None),
        leverage: int | None = Query(default=None, ge=1, le=125),
        margin_usdt: float | None = Query(default=None, gt=0),
        margin_mode: str = Query(default="auto"),
    ) -> JSONResponse:
        side_up = side.strip().upper()
        if side_up not in {"BUY", "SELL"}:
            raise HTTPException(status_code=400, detail="side 必须是 BUY 或 SELL")
        mode_low = margin_mode.strip().lower()
        if mode_low not in {"auto", "cross", "isolated"}:
            raise HTTPException(status_code=400, detail="margin_mode 必须是 auto, cross 或 isolated")
        with _get_client() as client:
            try:
                rep = PositionSizer(client, cfg).calculate_futures_sizing(
                    symbol=symbol.strip().upper(),
                    side=side_up,  # type: ignore[arg-type]
                    stop_price=stop_price,
                    entry_price=entry_price,
                    take_profit_price=take_profit_price,
                    risk_usdt=risk_usdt,
                    equity_usdt=equity_usdt,
                    leverage=leverage,
                    margin_usdt=margin_usdt,
                    margin_mode=mode_low,  # type: ignore[arg-type]
                )
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
            except BinanceApiError as exc:
                raise HTTPException(status_code=502, detail=str(exc)) from exc
        return JSONResponse(rep.model_dump())

    def _get_symbol_filters(client: BinanceClient, sym: str) -> dict[str, float]:
        ck = f"sym_filters:{sym}"
        cached = cache.get(ck)
        if cached is not None:
            return cached
        tick_size, step_size, min_qty, min_notional = ActionPlanner(
            client, cfg
        )._lookup_futures_symbol_rules(sym)
        rec = {
            "tick_size": float(tick_size or 0.0),
            "step_size": float(step_size or 0.0),
            "min_qty": float(min_qty or 0.0),
            "min_notional": float(min_notional or 5.0),
        }
        cache.set(ck, rec, ttl_seconds=600.0, stale_seconds=1800.0)
        return rec

    def _format_order_error(exc: Exception) -> str:
        msg = str(exc)
        if "-5022" in msg:
            return "Post-Only (GTX) 被拒：该价格会吃单成 Taker（请下调买价或上调卖价，或改选 GTC）。"
        if "-2019" in msg:
            return "可用保证金不足，请降低数量。"
        if "-4164" in msg:
            return "名义价值低于交易所最低要求。"
        if "-2011" in msg:
            return "订单已不存在（可能已成交或已撤销）。"
        return msg

    @app.get("/api/book")
    def api_book(symbol: str = Query(...)) -> JSONResponse:
        sym = symbol.strip().upper()
        if not sym:
            raise HTTPException(status_code=400, detail="symbol is required")
        leverage = 20
        margin_type = "cross"
        pos_map: dict[str, dict[str, float]] = {}
        available_balance_usdt = 0.0
        account_risk: dict[str, Any] = {
            "equity_usdt": 0.0,
            "un_be_risk_usdt": 0.0,
            "un_be_risk_pct": 0.0,
            "global_risk_cap_pct": None,
            "active_sl_by_side": {},
        }
        cached_ov, _ = cache.get_with_stale("overview")
        if isinstance(cached_ov, dict):
            try:
                available_balance_usdt = float(
                    cached_ov.get("futures_available_usdt")
                    or ((cached_ov.get("account") or {}).get("available_balance_usdt"))
                    or 0.0
                )
            except (TypeError, ValueError):
                available_balance_usdt = 0.0
            try:
                sc = cached_ov.get("slot_capacity") or {}
                risk_eq = float(
                    sc.get("risk_equity_usdt")
                    or cached_ov.get("futures_margin_balance_usdt")
                    or cached_ov.get("total_equity_usdt")
                    or 0.0
                )
                account_risk["equity_usdt"] = round(risk_eq, 2)
                account_risk["un_be_risk_usdt"] = round(float(sc.get("all_tracks_un_be_risk_usdt", sc.get("un_be_risk_usdt")) or 0.0), 2)
                account_risk["un_be_risk_pct"] = round(float(sc.get("all_tracks_un_be_risk_pct", sc.get("un_be_risk_pct")) or 0.0), 1)
                cap_pct = sc.get("global_risk_cap_pct")
                if cap_pct is None and risk_eq > 0:
                    tl = compute_autonomous_tier_limits(risk_eq)
                    cap_pct = tl.get("total_with_core_pct") or tl.get("risk_pct")
                if cap_pct is not None:
                    account_risk["global_risk_cap_pct"] = float(cap_pct)
                for p in cached_ov.get("futures_positions") or []:
                    if str(p.get("symbol") or "").upper() == sym:
                        ps_k = str(p.get("side") or "").upper()
                        sls_f = [float(x) for x in (p.get("stop_loss_prices") or []) if float(x) > 0]
                        if ps_k in {"LONG", "SHORT"} and sls_f:
                            p_entry = float(p.get("entry_price") or 0.0)
                            if p_entry > 0:
                                valid_sls = [
                                    s for s in sls_f if (s < p_entry if ps_k == "LONG" else s > p_entry)
                                ]
                                best_sl = (
                                    (max(valid_sls) if ps_k == "LONG" else min(valid_sls))
                                    if valid_sls
                                    else (max(sls_f) if ps_k == "LONG" else min(sls_f))
                                )
                            else:
                                best_sl = max(sls_f) if ps_k == "LONG" else min(sls_f)
                            account_risk["active_sl_by_side"][ps_k] = best_sl
            except Exception:
                pass

        with _get_client() as client:
            try:
                flt = _get_symbol_filters(client, sym)
                depth = client.get_futures_depth(sym, 100)
            except BinanceApiError as exc:
                raise HTTPException(status_code=502, detail=str(exc)) from exc

            if cfg.has_credentials:
                try:
                    pos_rows = client.get_futures_positions(sym)
                    for row in pos_rows if isinstance(pos_rows, list) else []:
                        if not isinstance(row, dict):
                            continue
                        lev_val = int(float(row.get("leverage") or 0))
                        if lev_val > 0:
                            leverage = lev_val
                        mt_val = str(row.get("marginType") or "").strip().lower()
                        if mt_val:
                            margin_type = mt_val
                        amt = float(row.get("positionAmt") or 0.0)
                        if abs(amt) > 0:
                            ps = str(row.get("positionSide") or "").upper()
                            if ps not in {"LONG", "SHORT"}:
                                ps = "LONG" if amt > 0 else "SHORT"
                            pos_map[ps] = {
                                "qty": abs(amt),
                                "entry_price": float(row.get("entryPrice") or 0.0),
                                "mark_price": float(row.get("markPrice") or 0.0),
                                "unrealized_pnl": float(row.get("unRealizedProfit") or 0.0),
                            }
                except Exception:
                    pass
                if available_balance_usdt <= 0 or account_risk["equity_usdt"] <= 0:
                    try:
                        acct = client.get_futures_account()
                        if available_balance_usdt <= 0:
                            available_balance_usdt = float(acct.get("availableBalance") or 0.0)
                        if account_risk["equity_usdt"] <= 0:
                            wb = float(acct.get("totalWalletBalance") or 0.0)
                            mb = float(acct.get("totalMarginBalance") or 0.0)
                            req = min(wb, mb) if (wb > 0 and mb > 0) else (mb or wb)
                            if req > 0:
                                account_risk["equity_usdt"] = round(req, 2)
                                tl = compute_autonomous_tier_limits(req)
                                account_risk["global_risk_cap_pct"] = float(
                                    tl.get("total_with_core_pct") or tl["risk_pct"]
                                )
                    except Exception:
                        pass
        if account_risk["global_risk_cap_pct"] is None:
            tl = compute_autonomous_tier_limits(float(account_risk["equity_usdt"] or 0.0))
            account_risk["global_risk_cap_pct"] = float(
                tl.get("total_with_core_pct") or tl["risk_pct"]
            )

        raw_bids = depth.get("bids", []) if isinstance(depth, dict) else []
        raw_asks = depth.get("asks", []) if isinstance(depth, dict) else []
        bids = [(float(p), float(q), float(p) * float(q)) for p, q in raw_bids]
        asks = [(float(p), float(q), float(p) * float(q)) for p, q in raw_asks]
        best_bid = bids[0][0] if bids else 0.0
        best_ask = asks[0][0] if asks else 0.0
        top_bids = [
            {"price": p, "qty": q, "usdt": round(v, 0)}
            for p, q, v in sorted(bids, key=lambda x: x[2], reverse=True)[:4]
        ]
        top_asks = [
            {"price": p, "qty": q, "usdt": round(v, 0)}
            for p, q, v in sorted(asks, key=lambda x: x[2], reverse=True)[:4]
        ]
        return JSONResponse(
            {
                "symbol": sym,
                "best_bid": best_bid,
                "best_ask": best_ask,
                "mid": (best_bid + best_ask) / 2.0 if (best_bid and best_ask) else (best_bid or best_ask),
                "leverage": leverage,
                "margin_type": margin_type,
                "available_balance_usdt": round(available_balance_usdt, 2),
                "account_risk": account_risk,
                "positions": pos_map,
                "filters": flt,
                "top_bids": top_bids,
                "top_asks": top_asks,
            }
        )

    @app.post("/api/orders/leverage")
    def api_set_leverage(payload: dict[str, Any] = Body(...)) -> JSONResponse:
        if not cfg.allow_trading:
            raise HTTPException(status_code=403, detail="当前为安全只读模式（ALLOW_TRADING=false）。")
        sym = str(payload.get("symbol") or "").strip().upper()
        try:
            lev = int(payload.get("leverage") or 0)
        except (TypeError, ValueError) as exc:
            raise HTTPException(status_code=400, detail="杠杆倍数必须是整数。") from exc
        if not sym or lev < 1 or lev > 125:
            raise HTTPException(status_code=400, detail="杠杆倍数必须在 1x 到 125x 之间。")
        approval = str(payload.get("user_approval") or "").strip() or f"驾驶舱手动调杠杆: {sym} {lev}x"
        with _get_client() as client:
            try:
                planner = ActionPlanner(client, cfg)
                plan = planner.create_plan(
                    "set_futures_leverage",
                    "FUTURES",
                    sym,
                    {"symbol": sym, "leverage": lev},
                    estimated_notional_usdt=0.0,
                )
                executed = planner.execute_plan(plan.plan_id, approval)
            except TradingDisabledError as exc:
                raise HTTPException(status_code=403, detail=str(exc)) from exc
            except PlanValidationError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
            except BinanceApiError as exc:
                raise HTTPException(status_code=400, detail=_format_order_error(exc)) from exc
        cache.delete("overview")
        ex_resp = executed.exchange_response if isinstance(executed.exchange_response, dict) else {}
        actual_lev = int(ex_resp.get("leverage") or lev)
        return JSONResponse({"ok": True, "symbol": sym, "leverage": actual_lev, "response": ex_resp})

    def _place_limit_order_internal(
        client: BinanceClient,
        sym: str,
        side: str,
        position_side: str,
        price: float,
        qty: float,
        tif: str,
        approval_text: str,
    ) -> dict[str, Any]:
        flt = _get_symbol_filters(client, sym)
        r_price = _round_to_tick(price, flt["tick_size"] or None)
        r_qty = _floor_to_step(qty, flt["step_size"] or None)
        if r_price <= 0:
            raise HTTPException(status_code=400, detail="价格必须大于 0。")
        if r_qty <= 0 or (flt["min_qty"] > 0 and r_qty < flt["min_qty"]):
            raise HTTPException(status_code=400, detail=f"数量 {r_qty} 低于最小下单量 {flt['min_qty']}。")
        notional = r_price * r_qty
        if flt["min_notional"] > 0 and notional < flt["min_notional"]:
            raise HTTPException(
                status_code=400,
                detail=f"名义价值 {notional:.2f}U 低于交易所最低要求 {flt['min_notional']:.2f}U。",
            )
        client_oid = f"UI_M_{uuid.uuid4().hex[:8]}"
        params: dict[str, Any] = {
            "symbol": sym,
            "side": side,
            "positionSide": position_side,
            "type": "LIMIT",
            "quantity": r_qty,
            "price": r_price,
            "timeInForce": tif,
            "newClientOrderId": client_oid,
        }
        planner = ActionPlanner(client, cfg)
        plan = planner.create_plan(
            "futures_order",
            "FUTURES",
            sym,
            params,
            estimated_notional_usdt=notional,
        )
        executed = planner.execute_plan(plan.plan_id, approval_text)
        ex_resp = executed.exchange_response
        if isinstance(ex_resp, dict) and ex_resp.get("orderId"):
            try:
                state_store.tag_order(
                    sym,
                    int(ex_resp["orderId"]),
                    source="UI",
                    track="M",
                    plan_id=executed.plan_id,
                    client_order_id=client_oid,
                )
            except Exception:
                pass
        return {
            "ok": True,
            "plan_id": executed.plan_id,
            "client_order_id": client_oid,
            "rounded_price": r_price,
            "rounded_qty": r_qty,
            "notional_usdt": round(notional, 2),
            "order": ex_resp,
        }

    @app.post("/api/orders/limit")
    def api_place_limit_order(payload: dict[str, Any] = Body(...)) -> JSONResponse:
        if not cfg.allow_trading:
            raise HTTPException(status_code=403, detail="当前为安全只读模式（ALLOW_TRADING=false）。")
        sym = str(payload.get("symbol") or "").strip().upper()
        side = str(payload.get("side") or "").strip().upper()
        ps = str(payload.get("position_side") or "").strip().upper()
        tif = str(payload.get("tif") or "GTX").strip().upper()
        if not sym or side not in {"BUY", "SELL"}:
            raise HTTPException(status_code=400, detail="请提供有效的币种与买卖方向。")
        if ps not in {"LONG", "SHORT", "BOTH"}:
            ps = "LONG" if side == "BUY" else "SHORT"
        if tif not in {"GTX", "GTC"}:
            tif = "GTX"
        try:
            price = float(payload.get("price") or 0)
            qty = float(payload.get("qty") or 0)
        except (TypeError, ValueError) as exc:
            raise HTTPException(status_code=400, detail="价格与数量必须是数字。") from exc
        if price <= 0 or qty <= 0:
            raise HTTPException(status_code=400, detail="价格和数量必须大于 0。")
        approval = str(payload.get("user_approval") or "").strip() or f"驾驶舱手动限价下单: {sym} {side} {ps} {qty} @ {price} ({tif})"
        with _get_client() as client:
            try:
                res = _place_limit_order_internal(client, sym, side, ps, price, qty, tif, approval)
            except TradingDisabledError as exc:
                raise HTTPException(status_code=403, detail=str(exc)) from exc
            except PlanValidationError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
            except BinanceApiError as exc:
                raise HTTPException(status_code=400, detail=_format_order_error(exc)) from exc
        cache.delete("overview")
        return JSONResponse(res)

    @app.post("/api/orders/cancel")
    def api_cancel_order(payload: dict[str, Any] = Body(...)) -> JSONResponse:
        if not cfg.allow_trading:
            raise HTTPException(status_code=403, detail="当前为安全只读模式（ALLOW_TRADING=false）。")
        sym = str(payload.get("symbol") or "").strip().upper()
        is_algo = bool(payload.get("is_algo", False))
        try:
            order_id = int(payload.get("order_id") or 0)
        except (TypeError, ValueError) as exc:
            raise HTTPException(status_code=400, detail="order_id 无效。") from exc
        if not sym or order_id <= 0:
            raise HTTPException(status_code=400, detail="请提供有效的币种和订单号。")
        approval = str(payload.get("user_approval") or "").strip() or f"驾驶舱手动撤单: {sym} #{order_id}"
        with _get_client() as client:
            try:
                res = ActionPlanner(client, cfg).quick_cancel(sym, order_id, approval, is_algo=is_algo)
            except TradingDisabledError as exc:
                raise HTTPException(status_code=403, detail=str(exc)) from exc
            except PlanValidationError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
            except BinanceApiError as exc:
                raise HTTPException(status_code=400, detail=_format_order_error(exc)) from exc
        cache.delete("overview")
        return JSONResponse({"ok": True, "result": res})

    @app.post("/api/orders/modify")
    def api_modify_order(payload: dict[str, Any] = Body(...)) -> JSONResponse:
        if not cfg.allow_trading:
            raise HTTPException(status_code=403, detail="当前为安全只读模式（ALLOW_TRADING=false）。")
        sym = str(payload.get("symbol") or "").strip().upper()
        side = str(payload.get("side") or "").strip().upper()
        ps = str(payload.get("position_side") or "").strip().upper()
        tif = str(payload.get("tif") or "GTX").strip().upper()
        try:
            order_id = int(payload.get("order_id") or 0)
            new_price = float(payload.get("new_price") or 0)
            qty = float(payload.get("qty") or 0)
        except (TypeError, ValueError) as exc:
            raise HTTPException(status_code=400, detail="订单号/价格/数量格式错误。") from exc
        if not sym or order_id <= 0 or side not in {"BUY", "SELL"} or new_price <= 0 or qty <= 0:
            raise HTTPException(status_code=400, detail="改价参数不完整。")
        if ps not in {"LONG", "SHORT", "BOTH"}:
            ps = "LONG" if side == "BUY" else "SHORT"
        if tif not in {"GTX", "GTC"}:
            tif = "GTX"
        with _get_client() as client:
            flt = _get_symbol_filters(client, sym)
            r_price = _round_to_tick(new_price, flt["tick_size"] or None)
            r_qty = _floor_to_step(qty, flt["step_size"] or None)
            notional = r_price * r_qty
            if r_qty <= 0 or (flt["min_qty"] > 0 and r_qty < flt["min_qty"]):
                raise HTTPException(status_code=400, detail=f"数量 {r_qty} 低于最小下单量 {flt['min_qty']}。")
            if flt["min_notional"] > 0 and notional < flt["min_notional"]:
                raise HTTPException(status_code=400, detail=f"名义价值 {notional:.2f}U 低于最低要求 {flt['min_notional']:.2f}U。")
            if notional > cfg.max_single_order_usdt:
                raise HTTPException(
                    status_code=400,
                    detail=f"单笔名义 {notional:.2f}U 超过护栏上限 {cfg.max_single_order_usdt:.2f}U。",
                )
            # Pre-check top of book before cancelling old order to prevent GTX -5022 rejection leaving no order
            if tif == "GTX":
                best_bid = 0.0
                best_ask = 0.0
                try:
                    bt = client.get_futures_book_ticker(sym)
                    if isinstance(bt, dict):
                        best_bid = _safe_float(bt.get("bidPrice"))
                        best_ask = _safe_float(bt.get("askPrice"))
                except Exception:
                    try:
                        dp = client.get_futures_depth(sym, 5)
                        if isinstance(dp, dict):
                            bids = dp.get("bids") or []
                            asks = dp.get("asks") or []
                            if bids:
                                best_bid = _safe_float(bids[0][0])
                            if asks:
                                best_ask = _safe_float(asks[0][0])
                    except Exception:
                        pass
                if side == "BUY" and best_ask > 0 and r_price >= best_ask:
                    raise HTTPException(
                        status_code=400,
                        detail=f"Post-Only (GTX) 预检拦截：买价 {r_price} >= 卖一 {best_ask} 会吃单被拒（原单 #{order_id} 未撤）。",
                    )
                if side == "SELL" and best_bid > 0 and r_price <= best_bid:
                    raise HTTPException(
                        status_code=400,
                        detail=f"Post-Only (GTX) 预检拦截：卖价 {r_price} <= 买一 {best_bid} 会吃单被拒（原单 #{order_id} 未撤）。",
                    )
            planner = ActionPlanner(client, cfg)
            try:
                planner.quick_cancel(sym, order_id, f"驾驶舱改价撤旧单: {sym} #{order_id}", is_algo=False)
            except (BinanceApiError, PlanValidationError) as exc:
                raise HTTPException(status_code=400, detail=f"撤旧单失败（原单未变）：{_format_order_error(exc)}") from exc
            try:
                res = _place_limit_order_internal(
                    client,
                    sym,
                    side,
                    ps,
                    r_price,
                    r_qty,
                    tif,
                    f"驾驶舱改价重挂: {sym} #{order_id} -> {r_price} ({tif})",
                )
            except (BinanceApiError, PlanValidationError) as exc:
                cache.delete("overview")
                raise HTTPException(
                    status_code=400,
                    detail=f"旧单 #{order_id} 已撤销，但新单挂出失败：{_format_order_error(exc)}（请调整价格重发）",
                ) from exc
        new_oid = (
            int(res["order"]["orderId"])
            if isinstance(res.get("order"), dict) and res["order"].get("orderId")
            else 0
        )
        rebound_groups: list[str] = []
        if new_oid > 0:
            rebound_groups = guard_manager.rebind_oco_leg_order_id(
                sym,
                order_id,
                new_oid,
                new_price=r_price,
            )
        cache.delete("overview")
        res["canceled_order_id"] = order_id
        res["rebound_oco_groups"] = rebound_groups
        return JSONResponse(res)

    @app.post("/api/positions/close-market")
    def api_close_position_market(payload: dict[str, Any] = Body(...)) -> JSONResponse:
        """Per-slot one-click market close with mandatory server-side two-step confirmation (`confirm: true`).

        Closes ONLY the specified `(symbol, position_side)` leg in Hedge/One-Way mode, then cleans up
        remaining protective orders and 8890 guards for THAT slot only (never touches other slots).
        """
        if not cfg.allow_trading:
            raise HTTPException(status_code=403, detail="当前为安全只读模式（ALLOW_TRADING=false）。")
        if payload.get("confirm") is not True:
            raise HTTPException(
                status_code=400,
                detail="必须完成二次确认（confirm=true）才允许执行单槽位市价平仓。",
            )
        sym = str(payload.get("symbol") or "").strip().upper()
        req_ps = str(payload.get("position_side") or "").strip().upper()
        if not sym or req_ps not in {"LONG", "SHORT", "BOTH"}:
            raise HTTPException(status_code=400, detail="请提供有效的币种 symbol 与方向 position_side（LONG/SHORT）。")

        with _get_client() as client:
            try:
                raw_positions = client.get_futures_positions(sym)
            except BinanceApiError as exc:
                raise HTTPException(status_code=502, detail=_format_order_error(exc)) from exc

            matched_row: dict[str, Any] | None = None
            for row in raw_positions or []:
                if str(row.get("symbol") or "").strip().upper() != sym:
                    continue
                amt = _safe_float(row.get("positionAmt"))
                if abs(amt) <= 1e-12:
                    continue
                row_ps = str(row.get("positionSide") or "BOTH").strip().upper()
                if row_ps == req_ps:
                    matched_row = row
                    break
                if row_ps == "BOTH" and ((req_ps == "LONG" and amt > 0) or (req_ps == "SHORT" and amt < 0)):
                    matched_row = row
                    break

            if matched_row is None:
                cache.delete("overview")
                return JSONResponse(
                    {
                        "ok": True,
                        "already_flat": True,
                        "symbol": sym,
                        "position_side": req_ps,
                        "closed_qty": 0.0,
                        "message": f"{sym} {req_ps} 当前已无持仓，无需重复平仓。",
                    }
                )

            amt = _safe_float(matched_row.get("positionAmt"))
            live_qty = abs(amt)
            matched_ps = str(matched_row.get("positionSide") or "BOTH").strip().upper()
            if matched_ps == "LONG":
                close_side = "SELL"
            elif matched_ps == "SHORT":
                close_side = "BUY"
            else:
                close_side = "SELL" if amt > 0 else "BUY"

            # Record v8 emergency reduce-only bypass (never blocks manual close)
            try:
                from .decision_store import DecisionStore, is_decision_cards_enabled

                if is_decision_cards_enabled():
                    DecisionStore(state_store).evaluate_pre_order_card_gate(
                        action_category="REDUCE_ONLY",
                        symbol=sym,
                        card_id=None,
                    )
            except Exception:
                pass

            close_params: dict[str, Any] = {
                "symbol": sym,
                "side": close_side,
                "positionSide": matched_ps,
                "type": "MARKET",
                "quantity": live_qty,
                "source": "UI",
                "track": "M",
            }
            if matched_ps == "BOTH":
                close_params["reduceOnly"] = True

            approval_text = (
                str(payload.get("user_approval") or "").strip()
                or f"驾驶舱单槽位二次确认一键市价平仓: {sym} {matched_ps} qty={live_qty}"
            )
            planner = ActionPlanner(client, cfg)
            try:
                plan = planner.create_plan(
                    action="close_futures_position",
                    market="FUTURES",
                    symbol=sym,
                    params=close_params,
                )
                executed = planner.execute_plan(plan.plan_id, approval_text)
            except TradingDisabledError as exc:
                raise HTTPException(status_code=403, detail=str(exc)) from exc
            except PlanValidationError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
            except BinanceApiError as exc:
                raise HTTPException(status_code=400, detail=_format_order_error(exc)) from exc

            # Cleanup remaining protective orders ONLY for this exact (symbol, matched_ps) slot
            canceled_orders: list[int] = []
            canceled_algo_orders: list[int] = []
            cleanup_warnings: list[str] = []

            try:
                open_orders = client.get_futures_open_orders(sym) or []
                for oo in open_orders:
                    oo_ps = str(oo.get("positionSide") or "BOTH").strip().upper()
                    if oo_ps != matched_ps:
                        continue
                    oo_side = str(oo.get("side") or "").strip().upper()
                    is_exit_order = bool(oo.get("reduceOnly")) or bool(oo.get("closePosition")) or (oo_side == close_side)
                    if not is_exit_order:
                        continue
                    oid = int(oo.get("orderId") or 0)
                    if oid > 0:
                        try:
                            planner.quick_cancel(sym, oid, f"单槽位平仓清理遗留挂单: {sym} #{oid}", is_algo=False)
                            canceled_orders.append(oid)
                        except Exception as exc:
                            cleanup_warnings.append(f"撤普通单 #{oid} 失败: {exc}")
            except Exception as exc:
                cleanup_warnings.append(f"拉取普通挂单失败: {exc}")

            try:
                algo_orders = client.get_futures_open_algo_orders(sym) or []
                for ao in algo_orders:
                    ao_ps = str(ao.get("positionSide") or "BOTH").strip().upper()
                    if ao_ps != matched_ps:
                        continue
                    aid = int(ao.get("algoId") or 0)
                    if aid > 0:
                        try:
                            planner.quick_cancel(sym, aid, f"单槽位平仓清理遗留止损止盈: {sym} #{aid}", is_algo=True)
                            canceled_algo_orders.append(aid)
                        except Exception as exc:
                            cleanup_warnings.append(f"撤条件单 #{aid} 失败: {exc}")
            except Exception as exc:
                cleanup_warnings.append(f"拉取条件单失败: {exc}")

        # Stop ONLY this slot's 8890 exit policy & BE guard (never touch other slots!)
        guards_stopped: dict[str, Any] = {}
        guard_key = f"be_{sym}_{matched_ps}"
        try:
            guards_stopped["exit_policy"] = guard_manager.stop_exit_policy(guard_key, deactivate_in_store=True)
        except Exception as exc:
            cleanup_warnings.append(f"停止 M2_Champ 策略失败: {exc}")
        try:
            guards_stopped["be_guard"] = guard_manager.stop_be_guard(sym, matched_ps, remove_persisted=True)
        except Exception as exc:
            cleanup_warnings.append(f"停止保本守护失败: {exc}")

        cache.delete("overview")
        return JSONResponse(
            {
                "ok": True,
                "already_flat": False,
                "symbol": sym,
                "position_side": matched_ps,
                "side": close_side,
                "closed_qty": live_qty,
                "plan_id": executed.plan_id,
                "order": executed.exchange_response,
                "canceled_orders": canceled_orders,
                "canceled_algo_orders": canceled_algo_orders,
                "guards_stopped": guards_stopped,
                "warnings": cleanup_warnings,
            }
        )

    return app


def run_cockpit(
    host: str = "127.0.0.1",
    port: int = DEFAULT_COCKPIT_PORT,
    settings: Settings | None = None,
    demo: bool = False,
) -> None:
    import uvicorn

    # pythonw.exe (headless Windows Scheduled Task) launches with stdout/stderr=None,
    # which crashes uvicorn's DefaultFormatter.isatty() unless redirected.
    use_custom_log_cfg = False
    if sys.stdout is None or sys.stderr is None:
        log_dir = PROJECT_ROOT / "logs"
        log_dir.mkdir(parents=True, exist_ok=True)
        out_log = log_dir / "cockpit_stdout.log"
        err_log = log_dir / "cockpit_stderr.log"
        _rotate_log_if_oversized(out_log)
        _rotate_log_if_oversized(err_log)
        out_fh = out_log.open("a", encoding="utf-8")
        err_fh = err_log.open("a", encoding="utf-8")
        if sys.stdout is None:
            sys.stdout = out_fh
        if sys.stderr is None:
            sys.stderr = err_fh
        use_custom_log_cfg = True

    if demo:
        from .demo_cockpit import create_demo_cockpit_app

        app = create_demo_cockpit_app(port=port)
    else:
        app = create_app(settings=settings, port=port)
    if use_custom_log_cfg:
        uvicorn.run(app, host=host, port=port, log_level="info", log_config=None)
    else:
        uvicorn.run(app, host=host, port=port, log_level="info")
