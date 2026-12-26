from __future__ import annotations

import inspect
import json
import os
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

import httpx

from .client import ApprovalToken, BinanceClient
from .config import Settings
from .exit_engine import ExitPolicy, LiveExitEngine, fold_exit_legs
from .planner import (
    ActionPlanner,
    PlanValidationError,
    TradingDisabledError,
    _write_guard_registry_atomic,
    register_active_guard,
    unregister_active_guard,
)
from .sizing import build_m2_champ_policy_params
from .state_store import (
    DeskStateStore,
    LINEAGE_IMMUTABLE_KEYS,
    advance_order_lineage,
    default_state_store,
    init_order_lineage,
)

_LINEAGE_KEYS: tuple[str, ...] = (*LINEAGE_IMMUTABLE_KEYS, "reprice_count", "last_reprice_at")


def _normalize_ledger_source(raw: str | None) -> str:
    s = str(raw or "").strip().upper()
    if s in {"AI", "AI_AUTONOMOUS", "AUTO"}:
        return "AI_AUTONOMOUS"
    if s in {"USER", "USER_DIRECTED", "MANUAL"}:
        return "USER_DIRECTED"
    if s in {"COCKPIT", "USER_COCKPIT"}:
        return "USER_COCKPIT"
    return s or "USER_EXTERNAL"

DEFAULT_COCKPIT_HOST = "127.0.0.1"
DEFAULT_COCKPIT_PORT = 8890


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _utc_now_iso() -> str:
    return _utc_now().isoformat().replace("+00:00", "Z")


def _parse_iso(ts: str | None) -> datetime | None:
    if not ts:
        return None
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except Exception:
        return None


def _persisted_guards_path(data_dir: Path) -> Path:
    return data_dir / "cockpit_guards.json"


def _make_guard_key(symbol: str, position_side: str | None) -> str:
    sym = symbol.strip().upper()
    ps = (position_side or "").strip().upper()
    return f"be_{sym}_{ps}" if ps in {"LONG", "SHORT"} else f"be_{sym}_BOTH"


class EmbeddedGuardManager:
    """Hosts resident 1s guard-be and OCO racing threads inside the standalone 8890 cockpit process.

    Persists active guard & OCO specs to ``DeskStateStore`` (SQLite WAL ``data/desk_state.db``)
    while maintaining ``data/cockpit_guards.json`` compatibility so guards and OCO groups
    survive IDE/agent restarts and auto-recover if the cockpit itself restarts.
    """

    def __init__(
        self,
        settings: Settings,
        client_factory: Callable[[], BinanceClient] | None = None,
        state_store: DeskStateStore | None = None,
        ws_hub: Any | None = None,
        exit_fallback_interval_s: float = 5.0,
    ) -> None:
        self.settings = settings
        self.data_dir = settings.data_dir
        self._client_factory = client_factory
        self.state_store = state_store or default_state_store(self.data_dir)
        self._lock = threading.Lock()
        self._workers: dict[str, dict[str, Any]] = {}
        self._oco_workers: dict[str, dict[str, Any]] = {}
        # Shared idempotency gate across WS fast-path and REST fallback polling (FIFO capped at 500)
        self._oco_claim_lock = threading.Lock()
        self._oco_claim_max_entries: int = 500
        self._oco_claimed_orders: dict[int, str] = {}
        self._oco_claimed_groups: dict[str, None] = {}
        # 0-REST-weight 4-stage M2_Champ dynamic exit engine (WS markPrice driven + 5s REST fallback)
        self.exit_engine = LiveExitEngine(
            settings=self.settings,
            state_store=self.state_store,
            client_factory=self._client_factory,
        )
        self._ws_hub: Any | None = None
        self._ws_order_hook_attached_ids: set[int] = set()
        self._ws_account_hook_attached_ids: set[int] = set()
        self._exit_closing_lock = threading.Lock()
        self._exit_closing_keys: set[str] = set()
        self._exit_reconcile_ticks: int = 0
        self._exit_fallback_stop = threading.Event()
        self._exit_fallback_thread: threading.Thread | None = None
        self._exit_fallback_interval_s = max(0.5, float(exit_fallback_interval_s))
        if ws_hub is not None:
            self.attach_ws_hub(ws_hub)

    # ------------------------------------------------------------------
    # Dynamic Exit Engine (LiveExitEngine + WS Mark Listener + 5s REST Fallback)
    # ------------------------------------------------------------------

    def attach_ws_hub(self, ws_hub: Any | None) -> None:
        """Mount exit_engine.on_mark_batch onto BinanceWsHub (0 REST weight 1Hz stream)."""
        self._ws_hub = ws_hub
        if ws_hub is None:
            return
        reg = getattr(ws_hub, "register_mark_listener", None)
        if callable(reg):
            reg(self.exit_engine.on_mark_batch)
        on_ord = getattr(ws_hub, "on_order_update", None)
        hub_id = id(ws_hub)
        if callable(on_ord) and hub_id not in self._ws_order_hook_attached_ids:
            self._ws_order_hook_attached_ids.add(hub_id)
            on_ord(self._on_ws_order_update_for_exit_engine)
        on_acct = getattr(ws_hub, "on_account_update", None)
        if callable(on_acct) and hub_id not in self._ws_account_hook_attached_ids:
            self._ws_account_hook_attached_ids.add(hub_id)
            on_acct(self._on_ws_account_update_for_exit_engine)
        if self.exit_engine.list_policies():
            self._ensure_exit_fallback_worker()

    def _on_ws_account_update_for_exit_engine(self, ev: dict[str, Any]) -> None:
        """Detect flat positions from WS ACCOUNT_UPDATE and trigger double-confirmed cleanup."""
        try:
            positions = ev.get("positions") or []
            if not positions:
                return
            active = {
                str(p.get("guard_key")): p
                for p in self.exit_engine.list_policies()
                if p.get("stage") != "CLOSED"
            }
            if not active:
                return
            for pos in positions:
                if not isinstance(pos, dict):
                    continue
                amt = float(pos.get("position_amt") or 0.0)
                if abs(amt) > 1e-12:
                    continue
                sym = str(pos.get("symbol") or "").upper()
                ps = str(pos.get("position_side") or "BOTH").upper()
                if not sym:
                    continue
                for gkey, p in list(active.items()):
                    if str(p.get("symbol") or "").upper() != sym:
                        continue
                    pol_ps = str(p.get("position_side") or "BOTH").upper()
                    if ps in {"LONG", "SHORT"} and pol_ps in {"LONG", "SHORT"} and ps != pol_ps:
                        continue
                    self._schedule_exit_policy_close_reconcile(
                        gkey, reason="ws_account_update", double_confirm_s=1.5
                    )
        except Exception:
            pass

    def _schedule_exit_policy_close_reconcile(
        self,
        guard_key: str,
        *,
        reason: str = "ws_account_update",
        double_confirm_s: float = 1.5,
    ) -> bool:
        gkey = guard_key.strip()
        with self._exit_closing_lock:
            if gkey in self._exit_closing_keys:
                return False
            self._exit_closing_keys.add(gkey)

        def _worker() -> None:
            try:
                self.reconcile_exit_policy_if_flat(
                    gkey, reason=reason, double_confirm_s=double_confirm_s
                )
            finally:
                with self._exit_closing_lock:
                    self._exit_closing_keys.discard(gkey)

        t = threading.Thread(
            target=_worker,
            name=f"exit-close-reconcile-{gkey}",
            daemon=True,
        )
        t.start()
        return True

    def reconcile_exit_policy_if_flat(
        self,
        guard_key: str,
        *,
        reason: str = "reconcile",
        double_confirm_s: float = 1.5,
    ) -> dict[str, Any]:
        """Double-confirm flat position, cancel symbol/side orphan exit orders, and close ExitPolicy."""
        gkey = guard_key.strip()
        pol = self.exit_engine.get_policy(gkey)
        if pol is None or pol.stage == "CLOSED":
            return {"status": "NOT_ACTIVE", "guard_key": gkey}

        sym = pol.symbol.upper()
        pos_side = pol.position_side.upper()
        closing_side = "SELL" if pol.is_long else "BUY"

        def _is_position_flat(cli: BinanceClient) -> bool | None:
            try:
                rows = cli.get_futures_positions()
            except Exception:
                # Never mistake transient API/network errors for flat!
                return None
            for r in rows or []:
                if str(r.get("symbol") or "").upper() != sym:
                    continue
                rps = str(r.get("positionSide") or "BOTH").upper()
                amt = float(r.get("positionAmt") or 0.0)
                if pos_side in {"LONG", "SHORT"} and rps in {"LONG", "SHORT"} and rps != pos_side:
                    continue
                if abs(amt) > 1e-12:
                    return False
            return True

        client, should_close = self._create_client()
        cleaned_algo: list[int] = []
        cleaned_std: list[int] = []
        errors: list[str] = []
        try:
            first_flat = _is_position_flat(client)
            if first_flat is not True:
                return {"status": "STILL_OPEN" if first_flat is False else "CHECK_ERROR", "guard_key": gkey}

            if double_confirm_s > 0.0:
                time.sleep(double_confirm_s)
                second_flat = _is_position_flat(client)
                if second_flat is not True:
                    return {
                        "status": "STILL_OPEN" if second_flat is False else "CHECK_ERROR",
                        "guard_key": gkey,
                    }

            cond_types = {
                "STOP_MARKET",
                "STOP",
                "TAKE_PROFIT_MARKET",
                "TAKE_PROFIT",
                "TRAILING_STOP_MARKET",
            }
            tok = ApprovalToken(
                plan_id=f"{gkey}_exit_cleanup",
                payload_sha256=f"exit_cleanup_{gkey}_{int(time.time())}",
                user_approval=f"LiveExitEngine {sym} {pos_side} 持仓归零自动清理孤儿单 ({reason})",
            )
            try:
                for o in client.get_futures_open_algo_orders(sym) or []:
                    otype = str(o.get("orderType") or o.get("type") or "").upper()
                    oside = str(o.get("side") or "").upper()
                    ops = str(o.get("positionSide") or "BOTH").upper()
                    if otype not in cond_types or oside != closing_side:
                        continue
                    if pos_side in {"LONG", "SHORT"} and ops in {"LONG", "SHORT"} and ops != pos_side:
                        continue
                    aid = o.get("algoId") if o.get("algoId") is not None else o.get("orderId")
                    if aid is not None:
                        try:
                            client.cancel_futures_algo_order(sym, int(aid), tok)
                            cleaned_algo.append(int(aid))
                        except Exception as exc:
                            errors.append(f"algo {aid}: {exc}")
            except Exception as exc:
                errors.append(f"fetch algo: {exc}")

            try:
                for o in client.get_futures_open_orders(sym) or []:
                    otype = str(o.get("type") or "").upper()
                    oside = str(o.get("side") or "").upper()
                    ops = str(o.get("positionSide") or "BOTH").upper()
                    is_reduce = bool(o.get("reduceOnly")) or bool(o.get("closePosition"))
                    if oside != closing_side or (otype not in cond_types and not is_reduce):
                        continue
                    if pos_side in {"LONG", "SHORT"} and ops in {"LONG", "SHORT"} and ops != pos_side:
                        continue
                    oid = o.get("orderId")
                    if oid is not None:
                        try:
                            client.cancel_futures_order(sym, int(oid), tok)
                            cleaned_std.append(int(oid))
                        except Exception as exc:
                            errors.append(f"order {oid}: {exc}")
            except Exception as exc:
                errors.append(f"fetch openOrders: {exc}")

            # Also cancel any linked pyramid orders registered for this base position
            try:
                linked = self.state_store.get_linked_pyramid_orders(sym, pos_side)
                if linked:
                    canceled_linked: list[int] = []
                    for row in linked:
                        loid = int(row.get("order_id") or 0)
                        if loid <= 0:
                            continue
                        try:
                            client.cancel_futures_order(sym, loid, tok)
                            cleaned_std.append(loid)
                            canceled_linked.append(loid)
                        except Exception:
                            canceled_linked.append(loid)
                    if canceled_linked:
                        self.state_store.clear_linked_pyramid_orders(sym, pos_side, canceled_linked)
            except Exception as exc:
                errors.append(f"linked pyramid: {exc}")

            guard_rec: dict[str, Any] | None = None
            try:
                guard_rec = self.state_store.get_position_guard(gkey)
            except Exception:
                guard_rec = None
            self.exit_engine.remove_policy(gkey, deactivate_in_store=True, stage="CLOSED")

            # Feed trade_ledger (powers AI -12% soft fuse); never blocks the close path.
            ledger_row: dict[str, Any] | None = None
            try:
                ledger_row = self.sync_closed_trade_to_ledger(
                    symbol=sym,
                    position_side=pos_side,
                    policy=pol,
                    opened_at=(guard_rec or {}).get("started_at"),
                    client=client,
                    meta={"close_reason": reason},
                )
            except Exception as exc:
                errors.append(f"ledger: {exc}")

            try:
                self.state_store.push_event(
                    "EXIT_POLICY_CLOSED",
                    {
                        "guard_key": gkey,
                        "position_side": pos_side,
                        "reason": reason,
                        "cleaned_algo": cleaned_algo,
                        "cleaned_std": cleaned_std,
                        "errors": errors,
                        "ledger_trade_id": (ledger_row or {}).get("trade_id"),
                        "net_pnl_usdt": (ledger_row or {}).get("net_pnl_usdt"),
                    },
                    priority="P1_ACTIONABLE",
                    symbol=sym,
                    dedupe_key=f"exit_policy_closed:{gkey}",
                    dedupe_window_seconds=30.0,
                )
            except Exception as exc:
                errors.append(f"push_event: {exc}")
            return {
                "status": "CLOSED_CLEANED",
                "guard_key": gkey,
                "cleaned_algo": cleaned_algo,
                "cleaned_std": cleaned_std,
                "errors": errors,
                "ledger_trade_id": (ledger_row or {}).get("trade_id"),
            }
        finally:
            if should_close:
                try:
                    client.close()
                except Exception:
                    pass

    def sync_closed_trade_to_ledger(
        self,
        *,
        symbol: str,
        position_side: str = "BOTH",
        policy: ExitPolicy | dict[str, Any] | None = None,
        guard_key: str | None = None,
        client: BinanceClient | None = None,
        opened_at: str | None = None,
        closed_at: str | None = None,
        entry_price: float | None = None,
        exit_price: float | None = None,
        quantity: float | None = None,
        initial_risk_usdt: float | None = None,
        realized_pnl_usdt: float | None = None,
        commission_usdt: float | None = None,
        funding_usdt: float | None = None,
        source: str | None = None,
        track: str | None = None,
        plan_id: str | None = None,
        trade_id: str | None = None,
        fetch_income: bool = True,
        meta: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        """Idempotently upsert a CLOSED round-trip into `trade_ledger` (feeds planner AI -12% soft fuse).

        Reusable by planner / guard_manager. If `realized_pnl_usdt` is omitted and `client` is
        given (and `fetch_income`), ONE `get_futures_income` call (weight 30) sums REALIZED_PNL /
        COMMISSION / FUNDING_FEE for `symbol` since `opened_at`. `net_pnl_usdt` =
        realized + commission + funding. Source defaults to the latest order tag for the symbol
        (AI/AUTO -> `AI_AUTONOMOUS`), else `USER_EXTERNAL`.
        Deterministic `trade_id` (`tr_<guard_key>_<opened_ts>`) makes repeated calls upserts.
        """
        sym = str(symbol or "").strip().upper()
        ps = str(position_side or "BOTH").strip().upper()
        gkey = (guard_key or _make_guard_key(sym, ps)).strip()
        pol: dict[str, Any] = {}
        if isinstance(policy, ExitPolicy):
            pol = policy.to_dict()
        elif isinstance(policy, dict):
            pol = dict(policy)

        now_iso = _utc_now_iso()
        opened_iso = opened_at or now_iso
        closed_iso = closed_at or now_iso
        opened_dt = _parse_iso(opened_iso) or _utc_now()

        qty = quantity if quantity is not None else (float(pol.get("position_qty") or 0.0) or None)
        ep = entry_price if entry_price is not None else (float(pol.get("entry_price") or 0.0) or None)
        if initial_risk_usdt is None and pol.get("unit_r_px") and qty:
            initial_risk_usdt = round(float(pol["unit_r_px"]) * float(qty), 4)

        fetched = False
        if realized_pnl_usdt is None and fetch_income and client is not None:
            try:
                start_ms = int(opened_dt.timestamp() * 1000)
                rows = client.get_futures_income(start_time_ms=start_ms, limit=1000) or []
                realized = comm = fund = 0.0
                hit = False
                for r in rows:
                    if str(r.get("symbol") or "").upper() != sym:
                        continue
                    if int(r.get("time", 0) or 0) < start_ms:
                        continue
                    typ = str(r.get("incomeType") or "").upper()
                    val = float(r.get("income", 0) or 0.0)
                    if typ == "REALIZED_PNL":
                        realized += val
                        hit = True
                    elif typ == "COMMISSION":
                        comm += val
                    elif typ == "FUNDING_FEE":
                        fund += val
                if hit:
                    realized_pnl_usdt = round(realized, 6)
                    if commission_usdt is None:
                        commission_usdt = round(comm, 6)
                    if funding_usdt is None:
                        funding_usdt = round(fund, 6)
                    fetched = True
            except Exception:
                pass
        if realized_pnl_usdt is None and pol.get("realized_pnl_so_far"):
            realized_pnl_usdt = float(pol["realized_pnl_so_far"])
            meta = {**(meta or {}), "pnl_partial_trim_only": True}

        src = source
        trk = track
        pid = plan_id
        if src is None or trk is None or pid is None:
            try:
                for tag in self.state_store.list_order_tags(sym, limit=50):
                    if tag.get("source"):
                        src = src if src is not None else tag.get("source")
                        trk = trk if trk is not None else (tag.get("track") or None)
                        pid = pid if pid is not None else (tag.get("plan_id") or None)
                        break
            except Exception:
                pass

        tid = trade_id or f"tr_{gkey}_{int(opened_dt.timestamp())}"
        mfe = mae = None
        try:
            ext = self.state_store.get_position_pnl_extremes(sym, ps)
            if ext:
                mfe = float(ext.get("peak_pnl_usdt") or 0.0) or None
                mae = float(ext.get("trough_pnl_usdt") or 0.0) or None
        except Exception:
            pass

        return self.state_store.record_trade_ledger(
            symbol=sym,
            position_side=ps,
            source=_normalize_ledger_source(src),
            track=str(trk or "A"),
            trade_id=tid,
            plan_id=str(pid or ""),
            entry_price=ep,
            exit_price=exit_price,
            quantity=qty,
            initial_risk_usdt=initial_risk_usdt,
            realized_pnl_usdt=realized_pnl_usdt,
            commission_usdt=commission_usdt,
            funding_usdt=funding_usdt,
            mfe_usdt=mfe,
            mae_usdt=mae,
            status="CLOSED",
            meta={**(meta or {}), "guard_key": gkey, "income_fetched": fetched},
            opened_at=opened_iso,
            closed_at=closed_iso,
        )

    def reconcile_all_exit_policies_once(self, *, double_confirm_s: float = 1.5) -> list[dict[str, Any]]:
        """Periodic REST reconciliation to catch any ExitPolicy whose position closed while WS missed."""
        active = [p for p in self.exit_engine.list_policies() if p.get("stage") != "CLOSED"]
        if not active:
            return []
        client, should_close = self._create_client()
        open_keys: set[tuple[str, str]] = set()
        open_syms: set[str] = set()
        try:
            rows = client.get_futures_positions()
            for r in rows or []:
                amt = float(r.get("positionAmt") or 0.0)
                if abs(amt) > 1e-12:
                    s = str(r.get("symbol") or "").upper()
                    ps = str(r.get("positionSide") or "BOTH").upper()
                    open_keys.add((s, ps))
                    open_syms.add(s)
        except Exception:
            return []
        finally:
            if should_close:
                try:
                    client.close()
                except Exception:
                    pass

        results: list[dict[str, Any]] = []
        for p in active:
            s = str(p.get("symbol") or "").upper()
            ps = str(p.get("position_side") or "BOTH").upper()
            gkey = str(p.get("guard_key") or "")
            is_open = ((s, ps) in open_keys) if ps in {"LONG", "SHORT"} else (s in open_syms)
            if not is_open and gkey:
                results.append(
                    self.reconcile_exit_policy_if_flat(
                        gkey, reason="periodic_rest_reconcile", double_confirm_s=double_confirm_s
                    )
                )
        return results

    def _on_ws_order_update_for_exit_engine(self, ev: dict[str, Any]) -> None:
        """Propagate TP1 trim fills from User Data Stream into LiveExitEngine."""
        try:
            if str(ev.get("status") or "").upper() != "FILLED":
                return
            oid = int(ev.get("order_id") or 0)
            if oid <= 0:
                return
            rp = float(ev.get("realized_pnl") or 0.0)
            exec_qty = float(ev.get("executed_qty") or 0.0)
            for pol in self.exit_engine.list_policies():
                trim_oid = pol.get("trim_order_id")
                if trim_oid and int(trim_oid) == oid and not pol.get("trim_filled"):
                    cur_qty = float(pol.get("position_qty") or 0.0)
                    rem_qty = max(0.0, cur_qty - exec_qty) if (cur_qty > 0 and exec_qty > 0) else None
                    self.exit_engine.mark_trim_filled(
                        str(pol["guard_key"]),
                        realized_pnl=rp,
                        remaining_qty=rem_qty,
                    )
        except Exception:
            pass

    def poll_exit_policies_rest_once(self) -> list[dict[str, Any]]:
        """Lightweight 5s REST fallback tick for active ExitPolicies when WS is DEGRADED_REST."""
        active = [p for p in self.exit_engine.list_policies() if p.get("stage") != "CLOSED"]
        if not active:
            return []
        syms = sorted({str(p["symbol"]).upper() for p in active if p.get("symbol")})
        if not syms:
            return []
        client, should_close = self._create_client()
        batch: dict[str, dict[str, Any]] = {}
        now_ms = int(time.time() * 1000)
        try:
            for sym in syms:
                try:
                    prem = client.get_futures_premium_index(sym)
                    if isinstance(prem, list) and prem:
                        prem = prem[0]
                    if isinstance(prem, dict):
                        mp = float(prem.get("markPrice") or 0.0)
                        if mp > 0.0:
                            batch[sym] = {
                                "symbol": sym,
                                "mark_price": mp,
                                "index_price": float(prem.get("indexPrice") or 0.0),
                                "ts_ms": now_ms,
                            }
                except Exception:
                    pass
                try:
                    self.exit_engine.refresh_atr_if_due(sym)
                except Exception:
                    pass
        finally:
            if should_close:
                try:
                    client.close()
                except Exception:
                    pass
        if not batch:
            return []
        return self.exit_engine.on_mark_batch(batch)

    def _ensure_exit_fallback_worker(self) -> None:
        with self._lock:
            if self._exit_fallback_thread is not None and self._exit_fallback_thread.is_alive():
                return
            self._exit_fallback_stop.clear()

            def _fallback_loop() -> None:
                while not self._exit_fallback_stop.wait(self._exit_fallback_interval_s):
                    try:
                        active = [
                            p for p in self.exit_engine.list_policies() if p.get("stage") != "CLOSED"
                        ]
                        if not active:
                            continue
                        ws = self._ws_hub
                        ws_mode = str(getattr(ws, "mode", "") or "").upper() if ws is not None else ""
                        if ws is not None and ws_mode == "DEGRADED_REST":
                            self.poll_exit_policies_rest_once()
                        elif ws is not None and ws_mode == "LIVE_WS":
                            for sym in sorted({str(p["symbol"]).upper() for p in active if p.get("symbol")}):
                                self.exit_engine.refresh_atr_if_due(sym)
                        # Every 6th tick (~30s), reconcile flat positions in case WS missed ACCOUNT_UPDATE
                        self._exit_reconcile_ticks += 1
                        if self._exit_reconcile_ticks % 6 == 0:
                            self.reconcile_all_exit_policies_once(double_confirm_s=1.5)
                    except Exception:
                        pass

            t = threading.Thread(
                target=_fallback_loop,
                name="cockpit-exit-rest-fallback",
                daemon=True,
            )
            self._exit_fallback_thread = t
            t.start()

    def start_exit_policy(
        self,
        policy_dict: dict[str, Any] | ExitPolicy,
        create_control_shadow: bool = True,
        *,
        persist: bool = True,
        fold_result: dict[str, Any] | None = None,
        min_notional: float | None = None,
        step_size: float | None = None,
        equity_usdt: float | None = None,
    ) -> dict[str, Any]:
        """Register & persist a 4-stage M2_Champ ExitPolicy into LiveExitEngine."""
        if not self.settings.allow_trading:
            raise TradingDisabledError("ALLOW_TRADING=false，驾驶舱禁止启动实盘动态退出策略。")

        if isinstance(policy_dict, ExitPolicy):
            pol_input = policy_dict.to_dict()
        elif isinstance(policy_dict, dict):
            pol_input = dict(policy_dict)
        else:
            raise PlanValidationError("policy_dict 必须是字典或 ExitPolicy 实例。")

        # Normalize common alias fields without breaking canonical ExitPolicy keys
        if not pol_input.get("position_side") and pol_input.get("side"):
            pol_input["position_side"] = pol_input["side"]
        if pol_input.get("entry_price") is None and pol_input.get("entry") is not None:
            pol_input["entry_price"] = pol_input["entry"]
        if pol_input.get("initial_sl") is None and pol_input.get("sl") is not None:
            pol_input["initial_sl"] = pol_input["sl"]
        if pol_input.get("position_qty") is None and pol_input.get("qty") is not None:
            pol_input["position_qty"] = pol_input["qty"]

        sym = str(pol_input.get("symbol") or "").strip().upper()
        ep = float(pol_input.get("entry_price") or 0.0)
        sl = float(pol_input.get("initial_sl") or 0.0)
        if not sym or ep <= 0.0 or sl <= 0.0:
            raise PlanValidationError("ExitPolicy 缺少有效的 symbol / entry_price / initial_sl。")

        qty = float(pol_input.get("position_qty") or 0.0)
        trim_px = pol_input.get("trim_price")
        trim_ratio = float(pol_input.get("trim_ratio") if pol_input.get("trim_ratio") is not None else 0.30)

        eff_fold = fold_result
        if eff_fold is None and qty > 0.0 and trim_px is not None and float(trim_px) > 0.0 and trim_ratio > 0.0:
            mn = float(min_notional if min_notional is not None else (pol_input.get("min_notional") or 5.0))
            ss = float(step_size if step_size is not None else (pol_input.get("step_size") or 0.0))
            eq = float(equity_usdt if equity_usdt is not None else (pol_input.get("equity_usdt") or 100.0))
            eff_fold = fold_exit_legs(
                total_qty=qty,
                entry_price=ep,
                sl_price=sl,
                trim_price=float(trim_px),
                trim_ratio=trim_ratio,
                min_notional=mn,
                step_size=ss,
                equity_usdt=eq,
            )

        if isinstance(eff_fold, dict):
            warnings_list = list(pol_input.get("warnings") or [])
            if eff_fold.get("folded"):
                pol_input["trim_price"] = None
                pol_input["trim_ratio"] = 0.0
                note = f"FOLDED_1_LEG: {eff_fold.get('reason', 'BELOW_2X_MIN_LEG')}"
                if note not in warnings_list:
                    warnings_list.append(note)
                pol_input["warnings"] = warnings_list
            elif eff_fold.get("bumped") and eff_fold.get("effective_trim_ratio") is not None:
                pol_input["trim_ratio"] = float(eff_fold["effective_trim_ratio"])

        try:
            pol_obj = ExitPolicy.from_dict(pol_input)
        except (TypeError, ValueError) as exc:
            raise PlanValidationError(f"ExitPolicy 参数无效: {exc}") from exc

        # Stop any superseded legacy BE worker for the same guard_key to avoid dual-brain conflicts
        legacy_thread: threading.Thread | None = None
        with self._lock:
            legacy_rec = self._workers.pop(pol_obj.guard_key, None)
            if legacy_rec is not None:
                legacy_rec["stop_event"].set()
                legacy_thread = legacy_rec.get("thread")
            if persist:
                self._remove_persisted(pol_obj.guard_key)
        if legacy_thread is not None and legacy_thread.is_alive():
            legacy_thread.join(timeout=2.5)

        pol = self.exit_engine.register_policy(
            pol_obj,
            persist=persist,
            create_control_shadow=bool(create_control_shadow),
        )
        self._ensure_exit_fallback_worker()
        return {
            "ok": True,
            "status": "ACTIVE",
            "hosted_by": "cockpit_8890",
            "pid": os.getpid(),
            "guard_key": pol.guard_key,
            "symbol": pol.symbol,
            "position_side": pol.position_side,
            "policy_version": pol.policy_version,
            "stage": pol.stage,
            "control_shadow_id": pol.control_shadow_id,
            "fold_result": eff_fold,
            "policy": pol.to_dict(),
        }

    def stop_exit_policy(
        self,
        guard_key: str,
        *,
        deactivate_in_store: bool = True,
    ) -> dict[str, Any]:
        """Stop & deactivate a hosted ExitPolicy by guard_key."""
        gkey = guard_key.strip()
        pol = self.exit_engine.remove_policy(
            gkey,
            deactivate_in_store=deactivate_in_store,
            stage="STOPPED",
        )
        return {
            "status": "STOPPED" if pol is not None else "NOT_FOUND",
            "guard_key": gkey,
        }

    def list_exit_policies(self) -> list[dict[str, Any]]:
        """List all active ExitPolicies hosted inside LiveExitEngine."""
        return self.exit_engine.list_policies()

    def start_m2_policy_from_oco_leg(
        self,
        cand: dict[str, Any],
        *,
        user_approval: str = "",
        poll_seconds: float = 1.0,
    ) -> dict[str, Any]:
        """Auto-upgrade a filled OCO leg directly into the 4-stage M2_Champ LiveExitEngine.

        Falls back gracefully to legacy start_be_guard when live entry/SL cannot be resolved.
        """
        sym = str(cand.get("symbol") or "").strip().upper()
        pos_side = str(cand.get("position_side") or "").strip().upper()
        if pos_side not in {"LONG", "SHORT"}:
            side_raw = str(cand.get("side") or "").strip().upper()
            pos_side = "LONG" if side_raw == "BUY" else "SHORT"
        is_long = pos_side == "LONG"
        sl = float(cand.get("sl") or 0.0)
        entry = float(cand.get("entry") or cand.get("avg_price") or 0.0)
        qty = float(cand.get("executed_qty") or cand.get("qty") or 0.0)
        tick_size = 0.0
        min_notional = 5.0
        step_size = 0.0
        equity_usdt = 100.0
        trim_order_id: int | None = None
        try:
            if cand.get("tp1_order_id") is not None and int(cand["tp1_order_id"]) > 0:
                trim_order_id = int(cand["tp1_order_id"])
        except (TypeError, ValueError):
            trim_order_id = None

        client, should_close = self._create_client()
        try:
            try:
                for p in client.get_futures_positions(sym) or []:
                    amt = float(p.get("positionAmt") or 0.0)
                    if abs(amt) <= 1e-12:
                        continue
                    pps = str(p.get("positionSide") or "BOTH").upper()
                    if pps in {"LONG", "SHORT"} and pps != pos_side:
                        continue
                    ep = float(p.get("entryPrice") or 0.0)
                    if ep > 0:
                        entry = ep
                    qty = abs(amt)
                    break
            except Exception:
                pass
            try:
                t_sz, s_sz, _mq, m_not = ActionPlanner(client, self.settings)._lookup_futures_symbol_rules(sym)
                tick_size = float(t_sz or 0.0)
                step_size = float(s_sz or 0.0)
                min_notional = float(m_not or 5.0)
            except Exception:
                pass
            try:
                acct = client.get_futures_account()
                wb = float(acct.get("totalWalletBalance") or 0.0)
                mb = float(acct.get("totalMarginBalance") or 0.0)
                if wb > 0 and mb > 0:
                    equity_usdt = min(wb, mb)
                elif mb > 0 or wb > 0:
                    equity_usdt = max(wb, mb)
            except Exception:
                pass
            # Discover the cloud TP1 reduce order (algo) so mark_trim_filled can fire
            if trim_order_id is None and cand.get("tp1") is not None:
                try:
                    tp1_target = float(cand["tp1"])
                    close_side = "SELL" if is_long else "BUY"
                    for o in client.get_futures_open_algo_orders(sym) or []:
                        otype = str(o.get("orderType") or o.get("type") or "").upper()
                        if otype not in {"TAKE_PROFIT_MARKET", "TAKE_PROFIT"}:
                            continue
                        if str(o.get("side") or "").upper() != close_side:
                            continue
                        ops = str(o.get("positionSide") or "BOTH").upper()
                        if ops in {"LONG", "SHORT"} and ops != pos_side:
                            continue
                        trig = float(
                            o.get("triggerPrice") or o.get("stopPrice") or o.get("price") or 0.0
                        )
                        if trig > 0 and tp1_target > 0 and abs(trig - tp1_target) / tp1_target <= 1e-3:
                            aid = o.get("algoId") if o.get("algoId") is not None else o.get("orderId")
                            if aid is not None:
                                trim_order_id = int(aid)
                                break
                except Exception:
                    pass
        finally:
            if should_close:
                try:
                    client.close()
                except Exception:
                    pass

        valid_sl = (sl > 0 and entry > 0) and ((sl < entry) if is_long else (sl > entry))
        if not valid_sl:
            return self.start_be_guard(
                symbol=sym,
                user_approval=user_approval or f"OCO 自动接管保本守护: {sym}",
                be_trigger=cand.get("be_trigger"),
                be_sl=cand.get("be_sl"),
                lock_trigger=cand.get("lock_trigger"),
                lock_sl=cand.get("lock_sl"),
                position_side=pos_side,
                poll_seconds=poll_seconds,
                persist=True,
            )

        # Unified M2_Champ parameter source (single truth; backward-compatible extra kwargs)
        horizon = str(cand.get("horizon") or "MID").upper()
        regime_hint = str(cand.get("regime") or "").upper()
        adx_4h = cand.get("adx_4h")
        if adx_4h is None and regime_hint == "RANGE":
            adx_4h = 20.0  # < 25 forces RANGE profile in build_m2_champ_policy_params
        build_kwargs: dict[str, Any] = {
            "horizon": horizon,
            "adx_4h": adx_4h,
            "bucket": cand.get("bucket"),
            "tick_size": tick_size if tick_size > 0 else None,
            "data_dir": self.data_dir,
        }
        try:
            _accepted = set(inspect.signature(build_m2_champ_policy_params).parameters)
        except (TypeError, ValueError):
            _accepted = set(build_kwargs)
        for opt in ("wall_price", "wall_type", "room_to_wall_r", "regime"):
            if cand.get(opt) is not None and opt in _accepted:
                build_kwargs[opt] = cand[opt]
        build_kwargs = {k: v for k, v in build_kwargs.items() if k in _accepted}
        policy_dict: dict[str, Any] = dict(
            build_m2_champ_policy_params(
                sym,
                pos_side,
                entry,
                sl,
                float(cand.get("atr_1h") or 0.0),
                **build_kwargs,
            )
        )

        # Explicit per-leg overrides from the OCO candidate always win over defaults
        tick = tick_size if tick_size > 0 else None

        def _px(v: float) -> float:
            return round(float(v), 8) if tick is None else float(round(round(float(v) / tick) * tick, 10))

        ov_be = float(cand.get("be_trigger") or 0.0)
        if ov_be > 0:
            policy_dict["be_trigger"] = _px(ov_be)
            hr = policy_dict.get("half_risk_trigger")
            if hr is not None and ((is_long and float(hr) >= ov_be) or ((not is_long) and float(hr) <= ov_be)):
                policy_dict["half_risk_trigger"] = None
                policy_dict["half_risk_sl"] = None
        ov_be_sl = float(cand.get("be_sl") or 0.0)
        if ov_be_sl > 0:
            policy_dict["be_sl"] = _px(ov_be_sl)
        tp1 = cand.get("tp1")
        tp1_val = float(tp1) if tp1 is not None and float(tp1) > 0 else None
        if tp1_val is not None:
            policy_dict["trim_price"] = _px(tp1_val)
        if cand.get("tp1_ratio") is not None and float(cand["tp1_ratio"]) > 0:
            policy_dict["trim_ratio"] = float(cand["tp1_ratio"])
        if cand.get("trail_cb") is not None and float(cand["trail_cb"]) > 0:
            policy_dict["min_trail_cb_pct"] = float(cand["trail_cb"])
        if cand.get("chandelier_k_atr") is not None and float(cand["chandelier_k_atr"]) > 0:
            policy_dict["chandelier_k_atr"] = float(cand["chandelier_k_atr"])
        policy_dict.update(
            {
                "guard_key": _make_guard_key(sym, pos_side),
                "position_qty": qty,
                "tick_size": tick_size,
                "trim_order_id": trim_order_id,
                "user_approval": user_approval or f"OCO 自动升级 M2_Champ 4态托管: {sym} {pos_side}",
            }
        )
        res = self.start_exit_policy(
            policy_dict,
            create_control_shadow=True,
            persist=True,
            min_notional=min_notional,
            step_size=step_size,
            equity_usdt=equity_usdt,
        )
        try:
            self.exit_engine.refresh_atr_if_due(sym, force=True)
        except Exception:
            pass
        if isinstance(res, dict):
            res["trim_order_id"] = (res.get("policy") or {}).get("trim_order_id", trim_order_id)
        return res

    @staticmethod
    def _extract_tp1_order_id(protections: list[dict[str, Any]], leg_order_id: int) -> int | None:
        """Pull the cloud TP1 algoId/orderId from `protect_position` results for a filled OCO leg."""
        for p in protections or []:
            try:
                if int(p.get("order_id") or 0) != int(leg_order_id):
                    continue
                tp1 = ((p.get("result") or {}).get("orders") or {}).get("tp1")
                if isinstance(tp1, dict):
                    aid = tp1.get("algoId") if tp1.get("algoId") is not None else tp1.get("orderId")
                    if aid is not None and int(aid) > 0:
                        return int(aid)
            except (TypeError, ValueError):
                continue
        return None

    @staticmethod
    def _trim_fifo_dict(store: dict[Any, Any], max_entries: int) -> None:
        while len(store) > max_entries:
            store.pop(next(iter(store)), None)

    def try_claim_oco_order(self, order_id: int, source: str = "rest") -> bool:
        """Atomically claim an OCO order_id so WS and REST never double-protect/double-cancel."""
        oid = int(order_id)
        with self._oco_claim_lock:
            if oid in self._oco_claimed_orders:
                return False
            self._oco_claimed_orders[oid] = str(source or "rest")
            self._trim_fifo_dict(self._oco_claimed_orders, self._oco_claim_max_entries)
            return True

    def is_oco_order_claimed(self, order_id: int) -> bool:
        with self._oco_claim_lock:
            return int(order_id) in self._oco_claimed_orders

    def mark_oco_group_handled(self, group_id: str, order_ids: list[int] | None = None) -> None:
        """Notify the REST fallback worker that WS already handled/closed this OCO group."""
        gid = group_id.strip()
        with self._oco_claim_lock:
            self._oco_claimed_groups[gid] = None
            self._trim_fifo_dict(self._oco_claimed_groups, self._oco_claim_max_entries)
            for oid in order_ids or []:
                self._oco_claimed_orders.setdefault(int(oid), "ws")
            self._trim_fifo_dict(self._oco_claimed_orders, self._oco_claim_max_entries)
        with self._lock:
            rec = self._oco_workers.get(gid)
            if rec is not None:
                rec["ws_handled"] = True
                rec["stop_event"].set()
                with rec["legs_lock"]:
                    rec["active_legs"].clear()

    def is_oco_group_handled(self, group_id: str) -> bool:
        with self._oco_claim_lock:
            return group_id.strip() in self._oco_claimed_groups

    # ------------------------------------------------------------------
    # Legacy JSON mirror helpers (kept for backwards compatibility)
    # ------------------------------------------------------------------

    def _load_persisted(self) -> dict[str, dict[str, Any]]:
        path = _persisted_guards_path(self.data_dir)
        if not path.exists():
            return {}
        try:
            raw = path.read_text(encoding="utf-8").strip()
            obj = json.loads(raw) if raw else {}
            return obj if isinstance(obj, dict) else {}
        except Exception:
            return {}

    def _save_persisted(self, data: dict[str, dict[str, Any]]) -> None:
        _write_guard_registry_atomic(_persisted_guards_path(self.data_dir), data)

    def _upsert_persisted(self, key: str, spec: dict[str, Any]) -> None:
        data = self._load_persisted()
        data[key] = dict(spec)
        self._save_persisted(data)

    def _remove_persisted(self, key: str, expected_token: str | None = None) -> None:
        data = self._load_persisted()
        cur = data.get(key)
        if not isinstance(cur, dict):
            return
        if expected_token and cur.get("worker_token") != expected_token:
            return
        del data[key]
        self._save_persisted(data)

    def _create_client(self) -> tuple[BinanceClient, bool]:
        if self._client_factory is not None:
            return self._client_factory(), False
        return BinanceClient(self.settings), True

    # ------------------------------------------------------------------
    # Linked Pyramid Order Auto-Cancel on Base Position Close
    # ------------------------------------------------------------------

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
        return self.state_store.link_pyramid_order(
            symbol=symbol,
            position_side=position_side,
            order_id=order_id,
            side=side,
            qty=qty,
            price=price,
        )

    def get_linked_pyramid_orders(self, symbol: str, position_side: str) -> list[dict[str, Any]]:
        return self.state_store.get_linked_pyramid_orders(symbol, position_side)

    def cancel_linked_pyramid_orders(
        self,
        symbol: str,
        position_side: str,
        user_approval: str,
        *,
        client: BinanceClient | None = None,
    ) -> dict[str, Any]:
        """Auto-cancel any unfilled pyramid limit orders linked to a closed base position."""
        sym = symbol.strip().upper()
        ps = (position_side or "BOTH").strip().upper()
        linked = self.state_store.get_linked_pyramid_orders(sym, ps)
        if not linked:
            return {"canceled": [], "errors": []}

        own_client = False
        work_client = client
        if work_client is None:
            work_client, own_client = self._create_client()

        canceled: list[int] = []
        errors: list[str] = []
        try:
            planner = ActionPlanner(work_client, self.settings)
            for item in linked:
                oid = int(item.get("order_id", 0) or 0)
                if oid <= 0:
                    continue
                order_sym = str(item.get("symbol") or sym).strip().upper()
                try:
                    planner.quick_cancel(
                        order_sym,
                        oid,
                        f"底仓 {sym} {ps} 平仓，自动撤除关联未成交滚仓单: {user_approval}",
                        is_algo=False,
                    )
                    canceled.append(oid)
                except Exception as exc:
                    msg = str(exc)
                    if "-2011" in msg:
                        canceled.append(oid)
                    else:
                        errors.append(f"{order_sym}#{oid}: {msg}")
        finally:
            if own_client and work_client is not None:
                try:
                    work_client.close()
                except Exception:
                    pass

        self.state_store.clear_linked_pyramid_orders(sym, ps)
        if canceled or errors:
            try:
                self.state_store.push_event(
                    "PYRAMID_CANCELED_ON_BASE_CLOSE",
                    {
                        "symbol": sym,
                        "position_side": ps,
                        "canceled_order_ids": canceled,
                        "errors": errors,
                    },
                    priority="P1_ACTIONABLE",
                    symbol=sym,
                )
            except Exception:
                pass
        return {"canceled": canceled, "errors": errors}

    # ------------------------------------------------------------------
    # 1s Breakeven / Lock-Profit Guards
    # ------------------------------------------------------------------

    def start_be_guard(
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
        persist: bool = True,
        policy: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if not self.settings.allow_trading:
            raise TradingDisabledError("ALLOW_TRADING=false，驾驶舱禁止启动实盘保本守护。")
        approval = (user_approval or "").strip()
        if not approval:
            raise PlanValidationError("启动驾驶舱嵌入式保本守护必须提供 user_approval。")

        sym = symbol.strip().upper()
        ps = (position_side or "").strip().upper()
        if ps not in {"LONG", "SHORT"}:
            ps = ""

        # Validate the live position exists right now and resolve exact position_side
        probe_client, should_close_probe = self._create_client()
        inferred_sl: float | None = None
        try:
            matched = []
            for row in probe_client.get_futures_positions(sym):
                if str(row.get("symbol", "")).upper() != sym:
                    continue
                amt = float(row.get("positionAmt", 0) or 0)
                if abs(amt) <= 1e-12:
                    continue
                row_ps = str(row.get("positionSide", "BOTH")).upper()
                if ps and row_ps != ps:
                    continue
                matched.append(row)
            if not matched:
                raise PlanValidationError(f"未找到 {sym} 活跃持仓，无法在驾驶舱托管保本守护。")
            if len(matched) > 1:
                raise PlanValidationError(f"{sym} 存在多个双向持仓，请指定 position_side。")
            row0 = matched[0]
            amt0 = float(row0["positionAmt"])
            resolved_ps = str(row0.get("positionSide", "BOTH")).upper()
            if resolved_ps not in {"LONG", "SHORT"}:
                resolved_ps = "LONG" if amt0 > 0 else "SHORT"
            entry_px0 = float(row0.get("entryPrice") or 0.0)
            qty0 = abs(amt0)
            if policy is not None and policy.get("initial_sl") is None and policy.get("sl") is None:
                try:
                    for ao in probe_client.get_futures_open_algo_orders(sym):
                        otype = str(ao.get("orderType") or ao.get("type") or "").upper()
                        ao_ps = str(ao.get("positionSide") or "BOTH").upper()
                        if otype in {"STOP_MARKET", "STOP"} and ao_ps in {resolved_ps, "BOTH"}:
                            trig = float(ao.get("triggerPrice") or ao.get("stopPrice") or 0.0)
                            if trig > 0.0:
                                if (resolved_ps == "LONG" and trig < entry_px0) or (
                                    resolved_ps == "SHORT" and trig > entry_px0
                                ):
                                    inferred_sl = trig
                                    break
                except Exception:
                    pass
        finally:
            if should_close_probe:
                probe_client.close()

        key = _make_guard_key(sym, resolved_ps)

        # If a 4-stage ExitPolicy payload is supplied, host it in LiveExitEngine (0-weight WS driven)
        if policy is not None:
            old_be_thread: threading.Thread | None = None
            with self._lock:
                prev_be = self._workers.get(key)
                if prev_be is not None:
                    prev_be["stop_event"].set()
                    old_be_thread = prev_be.get("thread")
            if old_be_thread is not None and old_be_thread.is_alive():
                old_be_thread.join(timeout=2.5)

            pol_payload = dict(policy)
            pol_payload.setdefault("guard_key", key)
            pol_payload["symbol"] = sym
            pol_payload["position_side"] = resolved_ps
            pol_payload.setdefault("entry_price", entry_px0)
            if pol_payload.get("position_qty") is None and pol_payload.get("qty") is None:
                pol_payload["position_qty"] = qty0
            if pol_payload.get("initial_sl") is None and pol_payload.get("sl") is None:
                if inferred_sl is not None and inferred_sl > 0.0:
                    pol_payload["initial_sl"] = inferred_sl
                elif be_trigger is not None and entry_px0 > 0.0:
                    est_r = abs(float(be_trigger) - entry_px0) / 1.5
                    if est_r > 0.0:
                        pol_payload["initial_sl"] = round(
                            entry_px0 - est_r if resolved_ps == "LONG" else entry_px0 + est_r,
                            8,
                        )
            if be_trigger is not None and pol_payload.get("be_trigger") is None:
                pol_payload["be_trigger"] = be_trigger
            if be_sl is not None and pol_payload.get("be_sl") is None:
                pol_payload["be_sl"] = be_sl
            if lock_trigger is not None and pol_payload.get("lock_trigger") is None:
                pol_payload["lock_trigger"] = lock_trigger
            if lock_sl is not None and pol_payload.get("lock_sl") is None:
                pol_payload["lock_sl"] = lock_sl
            pol_payload.setdefault("fee_buffer_bps", float(fee_buffer_bps))
            pol_payload.setdefault("user_approval", approval)

            started_at = _utc_now_iso()
            pol_res = self.start_exit_policy(
                pol_payload,
                create_control_shadow=True,
                persist=persist,
            )
            p_dict = pol_res["policy"]
            return {
                "status": "DELEGATED_TO_COCKPIT",
                "hosted_by": "cockpit_8890",
                "pid": os.getpid(),
                "guard_key": pol_res["guard_key"],
                "symbol": sym,
                "position_side": resolved_ps,
                "be_trigger": p_dict.get("be_trigger"),
                "be_sl": p_dict.get("be_sl"),
                "lock_trigger": p_dict.get("lock_trigger"),
                "lock_sl": p_dict.get("lock_sl"),
                "policy_version": pol_res["policy_version"],
                "stage": pol_res["stage"],
                "control_shadow_id": pol_res["control_shadow_id"],
                "fold_result": pol_res["fold_result"],
                "policy": p_dict,
                "started_at": started_at,
            }
        worker_token = uuid.uuid4().hex[:12]
        stop_event = threading.Event()
        spec: dict[str, Any] = {
            "guard_key": key,
            "worker_token": worker_token,
            "symbol": sym,
            "position_side": resolved_ps,
            "entry_price": entry_px0,
            "be_trigger": be_trigger,
            "be_sl": be_sl,
            "lock_trigger": lock_trigger,
            "lock_sl": lock_sl,
            "fee_buffer_bps": float(fee_buffer_bps),
            "poll_seconds": float(poll_seconds),
            "max_hours": float(max_hours),
            "clean_orphans_on_close": bool(clean_orphans_on_close),
            "user_approval": approval,
            "started_at": _utc_now_iso(),
            "hosted_by": "cockpit_8890",
            "pid": os.getpid(),
        }

        old_thread: threading.Thread | None = None
        with self._lock:
            prev = self._workers.get(key)
            if prev is not None:
                prev["stop_event"].set()
                old_thread = prev.get("thread")
            if persist:
                self._upsert_persisted(key, spec)
                try:
                    self.state_store.upsert_position_guard(key, spec, active=True)
                except Exception:
                    pass

        if old_thread is not None and old_thread.is_alive():
            old_thread.join(timeout=2.5)

        def _runner() -> None:
            worker_client, should_close = self._create_client()
            result: dict[str, Any] = {"status": "ERROR"}
            try:
                planner = ActionPlanner(worker_client, self.settings)
                result = planner.guard_position_breakeven(
                    symbol=sym,
                    user_approval=approval,
                    be_trigger=be_trigger,
                    be_sl=be_sl,
                    lock_trigger=lock_trigger,
                    lock_sl=lock_sl,
                    position_side=resolved_ps,
                    fee_buffer_bps=float(fee_buffer_bps),
                    poll_seconds=float(poll_seconds),
                    max_hours=float(max_hours),
                    clean_orphans_on_close=bool(clean_orphans_on_close),
                    stop_event=stop_event,
                    hosted_by="cockpit_8890",
                    guard_token=worker_token,
                )
                if result.get("status") == "POSITION_CLOSED":
                    pyr_res = self.cancel_linked_pyramid_orders(
                        sym,
                        resolved_ps,
                        approval,
                        client=worker_client,
                    )
                    if pyr_res.get("canceled") or pyr_res.get("errors"):
                        result["linked_pyramids_canceled"] = pyr_res
                    try:
                        self.state_store.push_event(
                            "POSITION_CLOSED",
                            {
                                "symbol": sym,
                                "position_side": resolved_ps,
                                "be_done": result.get("be_done"),
                                "lock_done": result.get("lock_done"),
                                "orphans_cleaned": result.get("orphans_cleaned"),
                                "linked_pyramids_canceled": pyr_res,
                            },
                            priority="P1_ACTIONABLE",
                            symbol=sym,
                        )
                    except Exception:
                        pass
            except Exception as exc:
                result = {"status": "ERROR", "error": str(exc)}
            finally:
                if should_close:
                    try:
                        worker_client.close()
                    except Exception:
                        pass
                with self._lock:
                    cur = self._workers.get(key)
                    if cur is not None and cur.get("worker_token") == worker_token:
                        cur["last_result"] = result
                        cur["finished_at"] = _utc_now_iso()
                        cur["running"] = False
                        # Keep persisted spec only when stopped for cockpit shutdown;
                        # clean up when position naturally closed or timed out.
                        if result.get("status") != "STOPPED" and not stop_event.is_set():
                            self._remove_persisted(key, expected_token=worker_token)
                            try:
                                self.state_store.deactivate_position_guard(
                                    key,
                                    stage=str(result.get("status") or "CLOSED"),
                                    expected_token=worker_token,
                                )
                            except Exception:
                                pass
                        self._workers.pop(key, None)

        thread = threading.Thread(
            target=_runner,
            name=f"cockpit-guard-{sym}-{resolved_ps}",
            daemon=True,
        )
        with self._lock:
            self._workers[key] = {
                "guard_key": key,
                "worker_token": worker_token,
                "spec": spec,
                "stop_event": stop_event,
                "thread": thread,
                "running": True,
                "started_at": spec["started_at"],
                "last_result": None,
            }
        thread.start()

        return {
            "status": "DELEGATED_TO_COCKPIT",
            "hosted_by": "cockpit_8890",
            "pid": os.getpid(),
            "guard_key": key,
            "symbol": sym,
            "position_side": resolved_ps,
            "be_trigger": be_trigger,
            "be_sl": be_sl,
            "lock_trigger": lock_trigger,
            "lock_sl": lock_sl,
            "started_at": spec["started_at"],
        }

    def stop_be_guard(self, symbol: str, position_side: str, remove_persisted: bool = True) -> dict[str, Any]:
        key = _make_guard_key(symbol, position_side)
        thread: threading.Thread | None = None
        existed = False
        pol_removed = self.exit_engine.remove_policy(
            key,
            deactivate_in_store=remove_persisted,
            stage="STOPPED",
        )
        if pol_removed is not None:
            existed = True
        with self._lock:
            rec = self._workers.get(key)
            if rec is not None:
                existed = True
                rec["stop_event"].set()
                thread = rec.get("thread")
            if remove_persisted:
                self._remove_persisted(key)
                try:
                    self.state_store.deactivate_position_guard(key, stage="STOPPED")
                except Exception:
                    pass
        if thread is not None and thread.is_alive():
            thread.join(timeout=2.5)
        return {"status": "STOPPED" if existed else "NOT_FOUND", "guard_key": key}

    # ------------------------------------------------------------------
    # Resident OCO Racing Groups (Persisted in DeskStateStore)
    # ------------------------------------------------------------------

    @staticmethod
    def _normalize_oco_candidates(candidates: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if not candidates:
            raise PlanValidationError("OCO 赛马组至少需要 1 个候选挂单。")
        norm: list[dict[str, Any]] = []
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
            item: dict[str, Any] = {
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
                "trail_activate": (
                    float(raw["trail_activate"]) if raw.get("trail_activate") is not None else None
                ),
                "trail_cb": (
                    float(raw["trail_cb"])
                    if raw.get("trail_cb") is not None
                    else (float(raw["trail_cb1"]) if raw.get("trail_cb1") is not None else None)
                ),
                "trail_cb2": float(raw["trail_cb2"]) if raw.get("trail_cb2") is not None else None,
                "source": str(raw.get("source") or "").strip().upper(),
                "track": str(raw.get("track") or "").strip().upper(),
                "plan_id": str(raw.get("plan_id") or "").strip(),
            }
            if raw.get("entry_price") is not None:
                item["entry_price"] = float(raw["entry_price"])
            if raw.get("qty") is not None:
                item["qty"] = float(raw["qty"])
            if raw.get("risk_usdt") is not None:
                item["risk_usdt"] = float(raw["risk_usdt"])
            # Immutable order lineage (survives cancel + replace; reprice_count starts at 0)
            item.update(
                init_order_lineage(
                    order_id=oid,
                    entry_price=item.get("entry_price"),
                    tp1=item.get("tp1"),
                    existing=raw,
                )
            )
            norm.append(item)
        return norm

    def start_oco_group(
        self,
        candidates: list[dict[str, Any]],
        user_approval: str,
        *,
        max_fills: int = 1,
        poll_seconds: float = 3.0,
        expire_hours: float | None = 6.0,
        expires_at: str | None = None,
        group_id: str | None = None,
        register_cockpit_be: bool = True,
        persist: bool = True,
    ) -> dict[str, Any]:
        """Host a slot-aware OCO racing group inside 8890 with SQLite WAL crash recovery."""
        if not self.settings.allow_trading:
            raise TradingDisabledError("ALLOW_TRADING=false，驾驶舱禁止启动实盘 OCO 赛马守护。")
        approval = (user_approval or "").strip()
        if not approval:
            raise PlanValidationError("启动驾驶舱嵌入式 OCO 守护必须提供 user_approval。")
        if int(max_fills) < 1:
            raise PlanValidationError("max_fills 必须 >= 1。")

        norm_cands = self._normalize_oco_candidates(candidates)
        gid = (group_id or f"oco_{uuid.uuid4().hex[:8]}").strip()
        worker_token = uuid.uuid4().hex[:12]
        stop_event = threading.Event()
        legs_lock = threading.Lock()
        active_legs: dict[int, dict[str, Any]] = {int(c["order_id"]): dict(c) for c in norm_cands}

        now_dt = _utc_now()
        exp_dt = _parse_iso(expires_at)
        if exp_dt is None and expire_hours is not None and float(expire_hours) > 0:
            exp_dt = now_dt + timedelta(hours=float(expire_hours))
        exp_iso = exp_dt.isoformat().replace("+00:00", "Z") if exp_dt is not None else None

        old_thread: threading.Thread | None = None
        with self._oco_claim_lock:
            self._oco_claimed_groups.pop(gid, None)
            for c in norm_cands:
                self._oco_claimed_orders.pop(int(c["order_id"]), None)
        with self._lock:
            prev = self._oco_workers.get(gid)
            if prev is not None:
                prev["stop_event"].set()
                old_thread = prev.get("thread")
            if persist:
                self.state_store.upsert_oco_group(
                    group_id=gid,
                    candidates=norm_cands,
                    user_approval=approval,
                    max_fills=int(max_fills),
                    poll_seconds=float(poll_seconds),
                    expire_hours=expire_hours,
                    expires_at=exp_iso,
                    register_cockpit_be=bool(register_cockpit_be),
                    status="RACING",
                    hosted_by="cockpit_8890",
                    pid=os.getpid(),
                )
            for c in norm_cands:
                if c.get("source"):
                    try:
                        self.state_store.tag_order(
                            c["symbol"],
                            int(c["order_id"]),
                            source=c["source"],
                            track=c.get("track") or "",
                            plan_id=c.get("plan_id") or "",
                            oco_group_id=gid,
                            meta={k: c.get(k) for k in _LINEAGE_KEYS if c.get(k) is not None},
                        )
                    except Exception:
                        pass

        if old_thread is not None and old_thread.is_alive():
            old_thread.join(timeout=2.5)

        def _register_leg_in_legacy_registry(cand: dict[str, Any]) -> None:
            try:
                register_active_guard(
                    self.data_dir,
                    int(cand["order_id"]),
                    {
                        "guard_type": "guard_oco",
                        "group_id": gid,
                        "pid": os.getpid(),
                        "hosted_by": "cockpit_8890",
                        "guard_token": worker_token,
                        "symbol": cand["symbol"],
                        "order_id": int(cand["order_id"]),
                        "side": cand["side"],
                        "position_side": cand["position_side"],
                        "sl": cand["sl"],
                        "partial_tp": cand.get("tp1"),
                        "tp": cand.get("tp2"),
                        "expire_hours": expire_hours,
                        "started_at": _utc_now_iso(),
                    },
                )
            except Exception:
                pass

        for c in norm_cands:
            _register_leg_in_legacy_registry(c)

        def _oco_runner() -> None:
            work_client, should_close = self._create_client()
            planner = ActionPlanner(work_client, self.settings)
            filled: list[dict[str, Any]] = []
            externally_closed: list[dict[str, Any]] = []
            canceled_siblings: list[dict[str, Any]] = []
            protections: list[dict[str, Any]] = []
            delegated_be: list[dict[str, Any]] = []
            final_status = "STOPPED"
            result_payload: dict[str, Any] = {"event": "OCO_STOPPED", "group_id": gid}

            def _cancel_one(cand: dict[str, Any], reason: str) -> dict[str, Any]:
                try:
                    res = planner.quick_cancel(
                        cand["symbol"],
                        int(cand["order_id"]),
                        reason,
                        is_algo=False,
                        clear_annotation=True,
                    )
                    return {
                        "symbol": cand["symbol"],
                        "order_id": int(cand["order_id"]),
                        "status": "CANCELED",
                        "detail": res,
                    }
                except Exception as exc:
                    return {
                        "symbol": cand["symbol"],
                        "order_id": int(cand["order_id"]),
                        "status": "CANCEL_ERR",
                        "error": str(exc),
                    }

            def _protect_one(cand: dict[str, Any]) -> dict[str, Any]:
                # Hard lock: when M2_Champ / cockpit BE is enabled, NEVER fall back eff_trail_act to tp1
                # and unconditionally disable cloud TRAILING_STOP_MARKET to prevent dual-brain conflict.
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
                        raw_act if raw_act is not None else cand.get("tp1")
                    ) if allow_cloud_trailing else None
                    eff_trail_cb = raw_cb if allow_cloud_trailing else None
                    eff_trail_cb2 = cand.get("trail_cb2") if allow_cloud_trailing else None
                try:
                    prot = planner.protect_position(
                        symbol=cand["symbol"],
                        stop_loss=float(cand["sl"]),
                        user_approval=f"OCO({gid}) 成交保护: {approval}",
                        tp1=cand.get("tp1"),
                        tp2=cand.get("tp2"),
                        tp1_ratio=float(cand.get("tp1_ratio", 0.35)),
                        trail_activate=eff_trail_act,
                        trail_cb=eff_trail_cb,
                        trail_cb2=eff_trail_cb2,
                        position_side=cand.get("position_side"),
                        be_sl=cand.get("be_sl"),
                        allow_trailing_fallback=True,
                        allow_cloud_trailing=allow_cloud_trailing,
                    )
                    return {
                        "symbol": cand["symbol"],
                        "order_id": int(cand["order_id"]),
                        "status": "PROTECTED",
                        "result": prot,
                    }
                except Exception as exc:
                    # Failsafe: NEVER leave a filled OCO position naked if optional trail/TP validation fails!
                    try:
                        fallback_prot = planner.protect_position(
                            symbol=cand["symbol"],
                            stop_loss=float(cand["sl"]),
                            user_approval=f"OCO({gid}) 兜底硬损保护: {approval}",
                            tp1=cand.get("tp1"),
                            tp2=cand.get("tp2"),
                            tp1_ratio=float(cand.get("tp1_ratio", 0.35)),
                            position_side=cand.get("position_side"),
                            be_sl=cand.get("be_sl"),
                            allow_cloud_trailing=False,
                        )
                        return {
                            "symbol": cand["symbol"],
                            "order_id": int(cand["order_id"]),
                            "status": "PROTECTED_FALLBACK",
                            "warning": f"主保护参数异常({exc})，已自动降级挂齐云端硬损+TP1+TP2防裸奔",
                            "result": fallback_prot,
                        }
                    except Exception as fb_exc:
                        return {
                            "symbol": cand["symbol"],
                            "order_id": int(cand["order_id"]),
                            "status": "PROTECT_ERR",
                            "error": f"{exc} | fallback_err={fb_exc}",
                        }

            try:
                while not stop_event.is_set():
                    with legs_lock:
                        cur_items = [(oid, dict(c)) for oid, c in active_legs.items()]
                    if self.is_oco_group_handled(gid):
                        final_status = "WS_HANDLED"
                        result_payload = {"event": "OCO_WS_HANDLED", "group_id": gid}
                        break
                    if not cur_items:
                        final_status = "CANCELED"
                        result_payload = {
                            "event": "OCO_ALL_CANCELED",
                            "group_id": gid,
                            "filled": filled,
                            "externally_closed": externally_closed,
                        }
                        break

                    if exp_dt is not None and _utc_now() >= exp_dt:
                        with ThreadPoolExecutor(max_workers=min(4, len(cur_items))) as pool:
                            futs = [
                                pool.submit(_cancel_one, c, f"OCO({gid}) 超期自动撤单")
                                for _, c in cur_items
                            ]
                            canceled_siblings.extend(f.result() for f in futs)
                        with legs_lock:
                            active_legs.clear()
                        final_status = "EXPIRED"
                        result_payload = {
                            "event": "OCO_EXPIRED",
                            "group_id": gid,
                            "filled": filled,
                            "canceled": canceled_siblings,
                            "externally_closed": externally_closed,
                        }
                        break

                    try:
                        open_by_id: dict[int, dict[str, Any]] = {}
                        active_syms = sorted({c["symbol"] for _, c in cur_items})
                        for sym_i in active_syms:
                            for o in work_client.get_futures_open_orders(sym_i):
                                open_by_id[int(o.get("orderId", 0) or 0)] = o
                    except Exception as exc:
                        err_s = str(exc)
                        backoff = (
                            15.0
                            if ("418" in err_s or "429" in err_s or "-1003" in err_s)
                            else max(0.2, float(poll_seconds))
                        )
                        if stop_event.wait(backoff):
                            break
                        continue

                    newly_filled: list[dict[str, Any]] = []
                    newly_gone: list[int] = []
                    for oid, cand in cur_items:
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
                                info = work_client.get_futures_order(cand["symbol"], oid)
                                exec_qty = float(info.get("executedQty", 0) or 0)
                                st = str(info.get("status") or "UNKNOWN").upper()
                            except Exception:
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

                    if newly_gone:
                        with legs_lock:
                            for oid in newly_gone:
                                active_legs.pop(oid, None)
                                try:
                                    unregister_active_guard(
                                        self.data_dir,
                                        oid,
                                        expected_pid=os.getpid(),
                                        expected_token=worker_token,
                                    )
                                except Exception:
                                    pass

                    if newly_filled:
                        unclaimed_fills: list[dict[str, Any]] = []
                        for c_fill in newly_filled:
                            if self.try_claim_oco_order(int(c_fill["order_id"]), source="rest"):
                                unclaimed_fills.append(c_fill)
                        if unclaimed_fills:
                            filled.extend(unclaimed_fills)
                        elif self.is_oco_group_handled(gid):
                            final_status = "WS_HANDLED"
                            result_payload = {"event": "OCO_WS_HANDLED", "group_id": gid}
                            break

                    if len(filled) >= int(max_fills):
                        if self.is_oco_group_handled(gid):
                            final_status = "WS_HANDLED"
                            result_payload = {"event": "OCO_WS_HANDLED", "group_id": gid}
                            break
                        with legs_lock:
                            siblings = list(active_legs.values())
                            active_legs.clear()
                        with self._oco_claim_lock:
                            self._oco_claimed_groups[gid] = None
                            self._trim_fifo_dict(self._oco_claimed_groups, self._oco_claim_max_entries)

                        # Concurrent Hard SL protection (Lane 1) + sibling cancellations (Lane 2)
                        total_tasks = len(filled) + len(siblings)
                        if total_tasks > 0:
                            with ThreadPoolExecutor(max_workers=min(6, total_tasks)) as pool:
                                prot_futs = [pool.submit(_protect_one, c) for c in filled]
                                cancel_futs = [
                                    pool.submit(
                                        _cancel_one,
                                        s,
                                        f"OCO({gid}) 槽位已满，秒撤同组未成交兄弟单",
                                    )
                                    for s in siblings
                                ]
                                for pf in prot_futs:
                                    protections.append(pf.result())
                                for cf in cancel_futs:
                                    canceled_siblings.append(cf.result())

                        # In-process M2_Champ ExitPolicy auto-upgrade (falls back to legacy BE guard if SL missing)
                        if register_cockpit_be:
                            for c in filled:
                                _tp1_oid = self._extract_tp1_order_id(protections, int(c["order_id"]))
                                if _tp1_oid:
                                    c["tp1_order_id"] = _tp1_oid
                                if c.get("sl") is not None or c.get("be_trigger") is not None or c.get("lock_trigger") is not None:
                                    try:
                                        d_res = self.start_m2_policy_from_oco_leg(
                                            c,
                                            user_approval=f"OCO({gid}) 自动接管 M2_Champ 托管: {approval}",
                                            poll_seconds=min(1.0, max(0.05, float(poll_seconds))),
                                        )
                                        delegated_be.append({"symbol": c["symbol"], "delegated": d_res})
                                    except Exception as exc:
                                        delegated_be.append({"symbol": c["symbol"], "error": str(exc)})

                        is_multi = len(filled) > int(max_fills)
                        final_status = "COMPLETED_MULTI" if is_multi else "COMPLETED_SINGLE"
                        ev_name = "OCO_MULTI_FILL" if is_multi else "OCO_FILLED"
                        result_payload = {
                            "event": ev_name,
                            "group_id": gid,
                            "max_fills": int(max_fills),
                            "filled": filled,
                            "canceled_siblings": canceled_siblings,
                            "protections": protections,
                            "delegated_be": delegated_be,
                            "externally_closed": externally_closed,
                        }
                        try:
                            self.state_store.push_event(
                                ev_name,
                                result_payload,
                                priority="P0_CRITICAL" if is_multi else "P1_ACTIONABLE",
                                symbol=filled[0]["symbol"] if filled else "",
                            )
                        except Exception:
                            pass
                        break

                    if stop_event.wait(max(0.05, float(poll_seconds))):
                        break
            except Exception as exc:
                final_status = "ERROR"
                result_payload = {"event": "OCO_ERROR", "group_id": gid, "error": str(exc)}
            finally:
                if should_close:
                    try:
                        work_client.close()
                    except Exception:
                        pass
                with legs_lock:
                    leftover_oids = list(active_legs.keys())
                for oid in leftover_oids:
                    try:
                        unregister_active_guard(
                            self.data_dir,
                            oid,
                            expected_pid=os.getpid(),
                            expected_token=worker_token,
                        )
                    except Exception:
                        pass
                with self._lock:
                    cur = self._oco_workers.get(gid)
                    if cur is not None and cur.get("worker_token") == worker_token:
                        cur["last_result"] = result_payload
                        cur["finished_at"] = _utc_now_iso()
                        cur["running"] = False
                        # Keep persisted SQLite row active on graceful cockpit shutdown,
                        # and do not overwrite DB when WS fast-path already closed this group.
                        if final_status not in {"STOPPED", "WS_HANDLED"} and not stop_event.is_set():
                            try:
                                self.state_store.close_oco_group(
                                    gid,
                                    status=final_status,
                                    result=result_payload,
                                    filled=filled,
                                )
                            except Exception:
                                pass
                            if final_status in {"EXPIRED", "CANCELED"}:
                                try:
                                    self.state_store.push_event(
                                        result_payload.get("event", f"OCO_{final_status}"),
                                        result_payload,
                                        priority="P2_INFO",
                                    )
                                except Exception:
                                    pass
                        self._oco_workers.pop(gid, None)

        thread = threading.Thread(
            target=_oco_runner,
            name=f"cockpit-oco-{gid}",
            daemon=True,
        )
        with self._lock:
            self._oco_workers[gid] = {
                "group_id": gid,
                "worker_token": worker_token,
                "max_fills": int(max_fills),
                "poll_seconds": float(poll_seconds),
                "expire_hours": expire_hours,
                "expires_at": exp_iso,
                "legs_lock": legs_lock,
                "active_legs": active_legs,
                "stop_event": stop_event,
                "thread": thread,
                "running": True,
                "started_at": _utc_now_iso(),
                "last_result": None,
            }
        thread.start()

        return {
            "status": "DELEGATED_TO_COCKPIT",
            "hosted_by": "cockpit_8890",
            "pid": os.getpid(),
            "group_id": gid,
            "max_fills": int(max_fills),
            "candidates": norm_cands,
            "expires_at": exp_iso,
            "started_at": self._oco_workers[gid]["started_at"],
        }

    def stop_oco_group(
        self,
        group_id: str,
        *,
        cancel_orders: bool = False,
        remove_persisted: bool = True,
        user_approval: str = "驾驶舱手动停止 OCO 赛马组",
    ) -> dict[str, Any]:
        gid = group_id.strip()
        thread: threading.Thread | None = None
        legs_to_cancel: list[dict[str, Any]] = []
        existed = False
        with self._lock:
            rec = self._oco_workers.get(gid)
            if rec is not None:
                existed = True
                rec["stop_event"].set()
                thread = rec.get("thread")
                with rec["legs_lock"]:
                    legs_to_cancel = list(rec["active_legs"].values())
            if remove_persisted:
                try:
                    self.state_store.close_oco_group(gid, status="CANCELED")
                except Exception:
                    pass
        if thread is not None and thread.is_alive():
            thread.join(timeout=2.5)

        canceled: list[dict[str, Any]] = []
        if cancel_orders and legs_to_cancel:
            work_client, should_close = self._create_client()
            try:
                planner = ActionPlanner(work_client, self.settings)
                for leg in legs_to_cancel:
                    try:
                        res = planner.quick_cancel(
                            leg["symbol"],
                            int(leg["order_id"]),
                            user_approval,
                            is_algo=False,
                        )
                        canceled.append({"symbol": leg["symbol"], "order_id": leg["order_id"], "detail": res})
                    except Exception as exc:
                        canceled.append({"symbol": leg["symbol"], "order_id": leg["order_id"], "error": str(exc)})
            finally:
                if should_close:
                    work_client.close()

        return {
            "status": "STOPPED" if existed else "NOT_FOUND",
            "group_id": gid,
            "canceled": canceled,
        }

    def rebind_oco_leg_order_id(
        self,
        symbol: str,
        old_order_id: int,
        new_order_id: int,
        *,
        new_price: float | None = None,
    ) -> list[str]:
        """Atomically rebind an active OCO leg when an order is modified (cancel+replace)."""
        sym = symbol.strip().upper()
        old_oid = int(old_order_id)
        new_oid = int(new_order_id)
        updated_group_ids: list[str] = []
        now_iso = _utc_now_iso()
        lineage_cands: list[dict[str, Any]] = []

        # 1. Update durable SQLite state first
        try:
            db_updated = self.state_store.update_oco_leg_order_id(
                sym,
                old_oid,
                new_oid,
                new_price=new_price,
            )
            for grp in db_updated:
                updated_group_ids.append(grp["group_id"])
                for c in grp.get("candidates") or []:
                    if (
                        str(c.get("symbol", "")).upper() == sym
                        and int(c.get("order_id", 0) or 0) == new_oid
                        and c.get("reprice_count") is not None
                    ):
                        lineage_cands.append({k: c.get(k) for k in _LINEAGE_KEYS})
        except Exception:
            pass

        # 2. Update running in-memory OCO worker map under its legs_lock
        with self._lock:
            workers = list(self._oco_workers.items())
        for gid, rec in workers:
            with rec["legs_lock"]:
                leg = rec["active_legs"].get(old_oid)
                if leg is not None and str(leg.get("symbol", "")).upper() == sym:
                    del rec["active_legs"][old_oid]
                    leg.update(
                        advance_order_lineage(
                            leg,
                            old_order_id=old_oid,
                            current_entry_price=leg.get("entry_price"),
                            current_tp1=leg.get("tp1"),
                            created_at_fallback=rec.get("started_at"),
                            now_iso=now_iso,
                        )
                    )
                    lineage_cands.append({k: leg.get(k) for k in _LINEAGE_KEYS})
                    leg["order_id"] = new_oid
                    if new_price is not None:
                        leg["entry_price"] = float(new_price)
                    rec["active_legs"][new_oid] = leg
                    if gid not in updated_group_ids:
                        updated_group_ids.append(gid)
                    try:
                        unregister_active_guard(
                            self.data_dir,
                            old_oid,
                            expected_pid=os.getpid(),
                            expected_token=rec.get("worker_token"),
                        )
                        register_active_guard(
                            self.data_dir,
                            new_oid,
                            {
                                "guard_type": "guard_oco",
                                "group_id": gid,
                                "pid": os.getpid(),
                                "hosted_by": "cockpit_8890",
                                "guard_token": rec.get("worker_token"),
                                "symbol": sym,
                                "order_id": new_oid,
                                "side": leg.get("side"),
                                "position_side": leg.get("position_side"),
                                "sl": leg.get("sl"),
                                "partial_tp": leg.get("tp1"),
                                "tp": leg.get("tp2"),
                                "expire_hours": rec.get("expire_hours"),
                                "started_at": _utc_now_iso(),
                            },
                        )
                    except Exception:
                        pass

        # 3. Copy order_tag from old_oid to new_oid if present
        try:
            prev_tag = self.state_store.get_order_tag(sym, old_oid)
            if prev_tag is not None:
                prev_meta = dict(prev_tag.get("meta") or {})
                lineage_cands.append(
                    {
                        k: v
                        for k, v in advance_order_lineage(
                            prev_meta,
                            old_order_id=old_oid,
                            created_at_fallback=prev_tag.get("created_at"),
                            now_iso=now_iso,
                        ).items()
                    }
                )
                best = max(lineage_cands, key=lambda d: int(d.get("reprice_count") or 0))
                new_meta = {**prev_meta, **{k: v for k, v in best.items() if v is not None}}
                new_meta["rebound_from"] = old_oid
                self.state_store.tag_order(
                    sym,
                    new_oid,
                    source=prev_tag["source"],
                    track=prev_tag["track"],
                    plan_id=prev_tag["plan_id"],
                    oco_group_id=prev_tag.get("oco_group_id") or (updated_group_ids[0] if updated_group_ids else ""),
                    meta=new_meta,
                )
        except Exception:
            pass

        return updated_group_ids

    def list_oco_groups(self) -> list[dict[str, Any]]:
        with self._lock:
            out: list[dict[str, Any]] = []
            for gid, rec in self._oco_workers.items():
                t = rec.get("thread")
                with rec["legs_lock"]:
                    legs = [dict(c) for c in rec["active_legs"].values()]
                out.append(
                    {
                        "group_id": gid,
                        "max_fills": rec.get("max_fills", 1),
                        "candidates": legs,
                        "expires_at": rec.get("expires_at"),
                        "hosted_by": "cockpit_8890",
                        "pid": os.getpid(),
                        "alive": bool(isinstance(t, threading.Thread) and t.is_alive()),
                        "started_at": rec.get("started_at"),
                    }
                )
            return out

    # ------------------------------------------------------------------
    # Lifecycle: Stop All & Crash Recovery Restore
    # ------------------------------------------------------------------

    def stop_all(self) -> None:
        self._exit_fallback_stop.set()
        fb_thread: threading.Thread | None = None
        with self._lock:
            be_items = list(self._workers.values())
            oco_items = list(self._oco_workers.values())
            fb_thread = self._exit_fallback_thread
            for rec in be_items:
                rec["stop_event"].set()
            for rec in oco_items:
                rec["stop_event"].set()
        for rec in be_items + oco_items:
            t = rec.get("thread")
            if isinstance(t, threading.Thread) and t.is_alive():
                t.join(timeout=2.0)
        if isinstance(fb_thread, threading.Thread) and fb_thread.is_alive():
            fb_thread.join(timeout=2.0)

    def restore_persisted(self) -> list[dict[str, Any]]:
        """Auto-restore persisted ExitPolicies, legacy BE guards, and OCO racing groups on startup."""
        if not self.settings.allow_trading:
            return []
        restored: list[dict[str, Any]] = []

        # 0. Restore persisted ExitPolicies (SQLite rows carrying policy_json) into LiveExitEngine
        policy_keys: set[str] = set()
        try:
            restored_policies = self.exit_engine.restore_from_store()
        except Exception:
            restored_policies = []
        if restored_policies:
            self._ensure_exit_fallback_worker()
            for pol in restored_policies:
                policy_keys.add(pol.guard_key)
                restored.append(
                    {
                        "status": "RESTORED_EXIT_POLICY",
                        "hosted_by": "cockpit_8890",
                        "pid": os.getpid(),
                        "guard_key": pol.guard_key,
                        "symbol": pol.symbol,
                        "position_side": pol.position_side,
                        "policy_version": pol.policy_version,
                        "stage": pol.stage,
                        "current_sl": pol.current_sl,
                        "peak_combined_pnl": pol.peak_combined_pnl,
                        "policy": pol.to_dict(),
                    }
                )

        # 1. Restore legacy BE guards (merge SQLite active guards without policy_json + cockpit_guards.json)
        merged_be: dict[str, dict[str, Any]] = {}
        for key, spec in self._load_persisted().items():
            if isinstance(spec, dict) and key not in policy_keys:
                merged_be[key] = spec
        try:
            for row in self.state_store.list_position_guards(active_only=True):
                gkey = row["guard_key"]
                if gkey in policy_keys or isinstance(row.get("policy"), dict):
                    continue
                if gkey not in merged_be:
                    spec = dict(row.get("spec") or {})
                    spec.setdefault("symbol", row["symbol"])
                    spec.setdefault("position_side", row["position_side"])
                    spec.setdefault("be_trigger", row["be_trigger"])
                    spec.setdefault("be_sl", row["be_sl"])
                    spec.setdefault("lock_trigger", row["lock_trigger"])
                    spec.setdefault("lock_sl", row["lock_sl"])
                    spec.setdefault("fee_buffer_bps", row["fee_buffer_bps"])
                    spec.setdefault("poll_seconds", row["poll_seconds"])
                    spec.setdefault("max_hours", row["max_hours"])
                    spec.setdefault("clean_orphans_on_close", row["clean_orphans_on_close"])
                    spec.setdefault("user_approval", row["user_approval"])
                    merged_be[gkey] = spec
        except Exception:
            pass

        for key, spec in list(merged_be.items()):
            if not isinstance(spec, dict) or not spec.get("symbol"):
                self._remove_persisted(key)
                continue
            try:
                res = self.start_be_guard(
                    symbol=str(spec["symbol"]),
                    user_approval=str(spec.get("user_approval") or "驾驶舱启动自动恢复持久保本守护"),
                    be_trigger=spec.get("be_trigger"),
                    be_sl=spec.get("be_sl"),
                    lock_trigger=spec.get("lock_trigger"),
                    lock_sl=spec.get("lock_sl"),
                    position_side=spec.get("position_side"),
                    fee_buffer_bps=float(spec.get("fee_buffer_bps", 12.0)),
                    poll_seconds=float(spec.get("poll_seconds", 1.0)),
                    max_hours=float(spec.get("max_hours", 72.0)),
                    clean_orphans_on_close=bool(spec.get("clean_orphans_on_close", True)),
                    persist=True,
                )
                restored.append(res)
            except PlanValidationError:
                # Position closed during downtime -> cancel linked pyramid orders & prune stale spec
                try:
                    self.cancel_linked_pyramid_orders(
                        str(spec["symbol"]),
                        str(spec.get("position_side") or "BOTH"),
                        "重启恢复检测到底仓已平仓",
                    )
                except Exception:
                    pass
                self._remove_persisted(key)
                try:
                    self.state_store.deactivate_position_guard(key, stage="CLOSED_DURING_DOWNTIME")
                except Exception:
                    pass
            except Exception:
                pass

        # 2. Restore active OCO racing groups from DeskStateStore
        try:
            active_ocos = self.state_store.list_active_oco_groups()
        except Exception:
            active_ocos = []
        for grp in active_ocos:
            cands = grp.get("candidates") or []
            if not cands:
                self.state_store.close_oco_group(grp["group_id"], status="CANCELED")
                continue
            try:
                res = self.start_oco_group(
                    candidates=cands,
                    user_approval=str(grp.get("user_approval") or "驾驶舱重启自动恢复 OCO 赛马组"),
                    max_fills=int(grp.get("max_fills", 1)),
                    poll_seconds=float(grp.get("poll_seconds", 3.0)),
                    expire_hours=grp.get("expire_hours"),
                    expires_at=grp.get("expires_at"),
                    group_id=grp["group_id"],
                    register_cockpit_be=bool(grp.get("register_cockpit_be", True)),
                    persist=True,
                )
                restored.append(res)
            except Exception:
                pass

        return restored

    def list_guards(self) -> list[dict[str, Any]]:
        with self._lock:
            out: list[dict[str, Any]] = []
            for key, rec in self._workers.items():
                t = rec.get("thread")
                spec = rec.get("spec") or {}
                out.append(
                    {
                        "guard_key": key,
                        "symbol": spec.get("symbol"),
                        "position_side": spec.get("position_side"),
                        "be_trigger": spec.get("be_trigger"),
                        "be_sl": spec.get("be_sl"),
                        "lock_trigger": spec.get("lock_trigger"),
                        "lock_sl": spec.get("lock_sl"),
                        "hosted_by": "cockpit_8890",
                        "pid": os.getpid(),
                        "alive": bool(isinstance(t, threading.Thread) and t.is_alive()),
                        "started_at": rec.get("started_at"),
                    }
                )
            return out


CockpitGuardManager = EmbeddedGuardManager


def delegate_guard_be_to_cockpit(
    *,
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
    policy: dict[str, Any] | None = None,
    host: str = DEFAULT_COCKPIT_HOST,
    port: int = DEFAULT_COCKPIT_PORT,
    timeout: float = 2.5,
) -> dict[str, Any] | None:
    """Delegate a 1s guard-be or M2_Champ exit-policy job to the standalone 8890 cockpit."""
    url = f"http://{host}:{port}/api/guards/be"
    payload: dict[str, Any] = {
        "symbol": symbol.strip().upper(),
        "position_side": (position_side or "").strip().upper() or None,
        "be_trigger": be_trigger,
        "be_sl": be_sl,
        "lock_trigger": lock_trigger,
        "lock_sl": lock_sl,
        "fee_buffer_bps": float(fee_buffer_bps),
        "poll_seconds": float(poll_seconds),
        "max_hours": float(max_hours),
        "clean_orphans_on_close": bool(clean_orphans_on_close),
        "user_approval": user_approval,
    }
    if policy is not None:
        payload["policy"] = policy
    try:
        with httpx.Client(trust_env=False, timeout=timeout) as http:
            resp = http.post(url, json=payload)
            if resp.status_code == 200:
                data = resp.json()
                if isinstance(data, dict) and data.get("status") == "DELEGATED_TO_COCKPIT":
                    return data
    except Exception:
        return None
    return None


def delegate_exit_policy_to_cockpit(
    policy_payload: dict[str, Any],
    *,
    host: str = DEFAULT_COCKPIT_HOST,
    port: int = DEFAULT_COCKPIT_PORT,
    timeout: float = 3.0,
) -> dict[str, Any] | None:
    """Delegate a 4-stage M2_Champ ExitPolicy directly to 8890 POST /api/exit-policies."""
    url = f"http://{host}:{port}/api/exit-policies"
    try:
        with httpx.Client(trust_env=False, timeout=timeout) as http:
            resp = http.post(url, json=policy_payload)
            if resp.status_code == 200:
                data = resp.json()
                if isinstance(data, dict) and (data.get("ok") or data.get("status") == "ACTIVE"):
                    return data
    except Exception:
        return None
    return None


def delegate_guard_oco_to_cockpit(
    *,
    candidates: list[dict[str, Any]],
    user_approval: str,
    max_fills: int = 1,
    poll_seconds: float = 3.0,
    expire_hours: float | None = 6.0,
    group_id: str | None = None,
    register_cockpit_be: bool = True,
    host: str = DEFAULT_COCKPIT_HOST,
    port: int = DEFAULT_COCKPIT_PORT,
    timeout: float = 3.0,
) -> dict[str, Any] | None:
    """Delegate an OCO racing group to the standalone 8890 cockpit if reachable."""
    url = f"http://{host}:{port}/api/oco-groups"
    payload = {
        "candidates": candidates,
        "user_approval": user_approval,
        "max_fills": int(max_fills),
        "poll_seconds": float(poll_seconds),
        "expire_hours": expire_hours,
        "group_id": group_id,
        "register_cockpit_be": bool(register_cockpit_be),
    }
    try:
        with httpx.Client(trust_env=False, timeout=timeout) as http:
            resp = http.post(url, json=payload)
            if resp.status_code == 200:
                data = resp.json()
                if isinstance(data, dict) and data.get("status") == "DELEGATED_TO_COCKPIT":
                    return data
    except Exception:
        return None
    return None
