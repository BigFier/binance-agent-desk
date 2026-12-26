from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Literal

from .analytics import utc_now_iso
from .config import Settings
from .models import ChartPlanOverlay, ForecastPoint, PriceZone

VALID_ZONE_KINDS = frozenset({"SUPPORT", "RESISTANCE", "WALL", "TRIGGER", "INVALIDATION"})
TERMINAL_STATUSES = frozenset({"EXPIRED", "INVALIDATED", "HIT_TP", "HIT_SL"})
DEFAULT_VALID_HOURS: dict[str, float] = {
    "5m": 1.5,
    "15m": 3.0,
    "1h": 8.0,
    "4h": 24.0,
    "1d": 72.0,
}
BJT_TZ = timezone(timedelta(hours=8))


def _parse_iso(ts: str) -> datetime:
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


def _to_iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _fmt_bjt_ms(ts_ms: int) -> str:
    return datetime.fromtimestamp(ts_ms / 1000.0, tz=BJT_TZ).strftime("%m-%d %H:%M")


def _round_price(val: float, ref: float) -> float:
    px = abs(ref) if ref else abs(val)
    if px >= 1000:
        digits = 1
    elif px >= 50:
        digits = 2
    elif px >= 1:
        digits = 4
    elif px >= 0.01:
        digits = 5
    else:
        digits = 6
    return round(val, digits)


def parse_forecast_path(spec: str) -> list[ForecastPoint]:
    """Parse '0:1469:现价,4:1459:回踩挂单,20:1517:目标' into ForecastPoint list."""
    points: list[ForecastPoint] = []
    if not spec.strip():
        return points
    for chunk in spec.split(","):
        part = chunk.strip()
        if not part:
            continue
        segs = part.split(":", 2)
        if len(segs) < 2:
            raise ValueError(f"预测路径点格式无效: '{part}'（应为 bars:price[:label]）")
        bars_ahead = int(segs[0].strip())
        price = float(segs[1].strip())
        label = segs[2].strip() if len(segs) > 2 else ""
        points.append(ForecastPoint(bars_ahead=bars_ahead, price=price, label=label))
    points.sort(key=lambda p: p.bars_ahead)
    return points


def parse_key_levels(spec: str) -> list[PriceZone]:
    """Parse 'SUPPORT:1459:1h EMA20,RESISTANCE:1517.7:前高阻力' into PriceZone list."""
    zones: list[PriceZone] = []
    if not spec.strip():
        return zones
    for chunk in spec.split(","):
        part = chunk.strip()
        if not part:
            continue
        segs = part.split(":", 2)
        if len(segs) < 2:
            raise ValueError(f"关键位格式无效: '{part}'（应为 KIND:price[:label]）")
        kind_up = segs[0].strip().upper()
        if kind_up not in VALID_ZONE_KINDS:
            raise ValueError(
                f"不支持的关键位类型 '{kind_up}'（允许 {', '.join(sorted(VALID_ZONE_KINDS))}）"
            )
        price = float(segs[1].strip())
        label = segs[2].strip() if len(segs) > 2 else ""
        zones.append(PriceZone(kind=kind_up, price=price, label=label))  # type: ignore[arg-type]
    return zones


def evaluate_annotation_lifecycle(
    ann: ChartPlanOverlay,
    bars: list[dict[str, Any]],
    current_price: float | None = None,
    now_utc: datetime | None = None,
) -> dict[str, Any]:
    """Evaluate AI plan freshness (TTL), entry arrival, SL/TP hits, and simulated PnL."""
    now = now_utc or datetime.now(timezone.utc)
    try:
        created_dt = _parse_iso(ann.created_at)
    except Exception:
        created_dt = now

    valid_hours = ann.valid_hours or DEFAULT_VALID_HOURS.get(ann.interval, 3.0)
    if ann.expires_at:
        try:
            expires_dt = _parse_iso(ann.expires_at)
        except Exception:
            expires_dt = created_dt + timedelta(hours=valid_hours)
    else:
        expires_dt = created_dt + timedelta(hours=valid_hours)

    anchor_ts_ms = (
        ann.anchor_timestamp_ms
        if ann.anchor_timestamp_ms is not None
        else int(created_dt.timestamp() * 1000)
    )
    created_bjt = created_dt.astimezone(BJT_TZ).strftime("%m-%d %H:%M")
    expires_bjt = expires_dt.astimezone(BJT_TZ).strftime("%m-%d %H:%M")
    remaining_minutes = max(0, int((expires_dt - now).total_seconds() // 60))
    is_expired = now > expires_dt

    cur_px = current_price
    if cur_px is None and bars:
        cur_px = float(bars[-1]["close"])

    base: dict[str, Any] = {
        "annotation_id": ann.annotation_id,
        "symbol": ann.symbol,
        "bias": ann.bias,
        "anchor_timestamp_ms": anchor_ts_ms,
        "created_bjt": created_bjt,
        "expires_bjt": expires_bjt,
        "valid_hours": valid_hours,
        "remaining_minutes": remaining_minutes,
        "is_expired": is_expired,
        "entry_touched": False,
        "entry_touch_bjt": None,
        "distance_to_entry_pct": None,
        "sim_pnl_pct": None,
        "sim_pnl_usdt": None,
        "sim_r": None,
        "trade_style": ann.trade_style,
        "analysis_timeframes": ann.analysis_timeframes,
        "expected_hold_text": ann.expected_hold_text,
        "expected_hold_max_hours": ann.expected_hold_max_hours,
        "held_hours": None,
        "hold_overdue": False,
        "breakeven_trigger_price": ann.breakeven_trigger_price,
        "breakeven_sl_price": ann.breakeven_sl_price,
        "partial_tp_price": ann.partial_tp_price,
        "management_note": ann.management_note,
        "peak_price": None,
        "peak_r": None,
        "peak_pnl_usdt": None,
        "be_reached": False,
        "partial_tp_reached": False,
        "profit_drawdown_pct": None,
        "profit_pullback_alert": False,
        "management_signals": [],
    }

    if ann.bias == "WAIT" or ann.entry_price is None:
        base["status"] = "EXPIRED" if is_expired else "WAITING"
        base["status_label"] = "已过有效期 · 建议重评" if is_expired else "观望等待中"
        return base

    entry = float(ann.entry_price)
    sl = float(ann.stop_loss) if ann.stop_loss is not None else None
    tp = float(ann.take_profit) if ann.take_profit is not None else None
    is_long = ann.bias == "LONG"
    risk_dist = abs(entry - sl) if sl is not None else 0.0

    be_trigger = ann.breakeven_trigger_price
    be_sl = ann.breakeven_sl_price
    partial_tp = ann.partial_tp_price
    if risk_dist > 0:
        if be_trigger is None:
            be_trigger = _round_price(entry + risk_dist if is_long else entry - risk_dist, entry)
        if be_sl is None:
            be_sl = _round_price(entry * (1.0012 if is_long else 0.9988), entry)
        if partial_tp is None and (tp is None or abs(tp - entry) >= risk_dist * 1.65):
            partial_tp = _round_price(entry + risk_dist * 1.5 if is_long else entry - risk_dist * 1.5, entry)
    base["breakeven_trigger_price"] = be_trigger
    base["breakeven_sl_price"] = be_sl
    base["partial_tp_price"] = partial_tp

    if cur_px is not None and entry > 0:
        base["distance_to_entry_pct"] = round((cur_px - entry) / entry * 100.0, 2)

    relevant_bars = [b for b in bars if int(b["timestamp"]) >= anchor_ts_ms]
    entry_touched = False
    entry_touch_bjt: str | None = None
    entry_touch_ts_ms: int | None = None
    peak_price: float | None = None

    for bar in relevant_bars:
        hi = float(bar["high"])
        lo = float(bar["low"])
        ts_ms = int(bar["timestamp"])

        if not entry_touched:
            if ts_ms > int(expires_dt.timestamp() * 1000):
                break
            if sl is not None:
                pre_invalid = (lo <= sl) if is_long else (hi >= sl)
                if pre_invalid and not (lo <= entry <= hi):
                    base["status"] = "INVALIDATED"
                    base["status_label"] = f"未进场已破失效位 ({_fmt_bjt_ms(ts_ms)})"
                    return base
            if lo <= entry <= hi:
                entry_touched = True
                entry_touch_ts_ms = ts_ms
                entry_touch_bjt = _fmt_bjt_ms(ts_ms)
                peak_price = max(entry, hi) if is_long else min(entry, lo)
                base["entry_touched"] = True
                base["entry_touch_bjt"] = entry_touch_bjt
                # Check same-bar SL/TP conservatively (SL first)
                sl_hit = (lo <= sl) if (sl is not None and is_long) else (hi >= sl if sl is not None else False)
                tp_hit = (hi >= tp) if (tp is not None and is_long) else (lo <= tp if tp is not None else False)
                if sl_hit:
                    base["status"] = "HIT_SL"
                    base["status_label"] = f"已触及止损 ({_fmt_bjt_ms(ts_ms)})"
                    base["sim_r"] = -1.0
                    if sl is not None:
                        pct = ((sl - entry) / entry * 100.0) if is_long else ((entry - sl) / entry * 100.0)
                        base["sim_pnl_pct"] = round(pct, 2)
                        if ann.quantity:
                            base["sim_pnl_usdt"] = round((sl - entry) * ann.quantity if is_long else (entry - sl) * ann.quantity, 2)
                    return base
                if tp_hit:
                    base["status"] = "HIT_TP"
                    base["status_label"] = f"已触及止盈 ({_fmt_bjt_ms(ts_ms)})"
                    if tp is not None:
                        pct = ((tp - entry) / entry * 100.0) if is_long else ((entry - tp) / entry * 100.0)
                        base["sim_pnl_pct"] = round(pct, 2)
                        if sl is not None and abs(entry - sl) > 0:
                            base["sim_r"] = round(abs(tp - entry) / abs(entry - sl), 2)
                        if ann.quantity:
                            base["sim_pnl_usdt"] = round((tp - entry) * ann.quantity if is_long else (entry - tp) * ann.quantity, 2)
                    return base
        else:
            if peak_price is None:
                peak_price = hi if is_long else lo
            else:
                peak_price = max(peak_price, hi) if is_long else min(peak_price, lo)
            sl_hit = (lo <= sl) if (sl is not None and is_long) else (hi >= sl if sl is not None else False)
            tp_hit = (hi >= tp) if (tp is not None and is_long) else (lo <= tp if tp is not None else False)
            if sl_hit:
                base["status"] = "HIT_SL"
                base["status_label"] = f"已触及止损 ({_fmt_bjt_ms(ts_ms)})"
                base["sim_r"] = -1.0
                if sl is not None:
                    pct = ((sl - entry) / entry * 100.0) if is_long else ((entry - sl) / entry * 100.0)
                    base["sim_pnl_pct"] = round(pct, 2)
                    if ann.quantity:
                        base["sim_pnl_usdt"] = round((sl - entry) * ann.quantity if is_long else (entry - sl) * ann.quantity, 2)
                return base
            if tp_hit:
                base["status"] = "HIT_TP"
                base["status_label"] = f"已触及止盈 ({_fmt_bjt_ms(ts_ms)})"
                if tp is not None:
                    pct = ((tp - entry) / entry * 100.0) if is_long else ((entry - tp) / entry * 100.0)
                    base["sim_pnl_pct"] = round(pct, 2)
                    if sl is not None and abs(entry - sl) > 0:
                        base["sim_r"] = round(abs(tp - entry) / abs(entry - sl), 2)
                    if ann.quantity:
                        base["sim_pnl_usdt"] = round((tp - entry) * ann.quantity if is_long else (entry - tp) * ann.quantity, 2)
                return base

    if entry_touched:
        base["status"] = "TRIGGERED_ACTIVE"
        held_hours = (
            round(max(0.0, (now.timestamp() * 1000.0 - entry_touch_ts_ms) / 3_600_000.0), 1)
            if entry_touch_ts_ms is not None
            else 0.0
        )
        base["held_hours"] = held_hours
        base["hold_overdue"] = bool(
            ann.expected_hold_max_hours is not None and held_hours > ann.expected_hold_max_hours
        )
        if cur_px is not None and entry > 0:
            pnl_pct = ((cur_px - entry) / entry * 100.0) if is_long else ((entry - cur_px) / entry * 100.0)
            base["sim_pnl_pct"] = round(pnl_pct, 2)
            if risk_dist > 0:
                diff = (cur_px - entry) if is_long else (entry - cur_px)
                base["sim_r"] = round(diff / risk_dist, 2)
            if ann.quantity:
                diff = (cur_px - entry) if is_long else (entry - cur_px)
                base["sim_pnl_usdt"] = round(diff * ann.quantity, 2)

        if cur_px is not None:
            if peak_price is None:
                peak_price = cur_px
            else:
                peak_price = max(peak_price, cur_px) if is_long else min(peak_price, cur_px)

        if peak_price is not None:
            peak_gain = max(0.0, (peak_price - entry) if is_long else (entry - peak_price))
            base["peak_price"] = round(peak_price, 6)
            if risk_dist > 0:
                base["peak_r"] = round(peak_gain / risk_dist, 2)
            if ann.quantity:
                base["peak_pnl_usdt"] = round(peak_gain * ann.quantity, 2)
            base["be_reached"] = bool(
                be_trigger is not None and ((peak_price >= be_trigger) if is_long else (peak_price <= be_trigger))
            )
            base["partial_tp_reached"] = bool(
                partial_tp is not None and ((peak_price >= partial_tp) if is_long else (peak_price <= partial_tp))
            )

        if (
            base["peak_r"] is not None
            and base["peak_r"] >= 1.2
            and base["sim_r"] is not None
            and base["peak_r"] > 0
        ):
            dd = round(max(0.0, (base["peak_r"] - base["sim_r"]) / base["peak_r"] * 100.0), 1)
            base["profit_drawdown_pct"] = dd
            base["profit_pullback_alert"] = dd >= 35.0

        signals: list[dict[str, str]] = []
        if base["profit_pullback_alert"]:
            peak_u_str = f"+{base['peak_pnl_usdt']}U / " if base["peak_pnl_usdt"] is not None else ""
            cur_u_str = f"{base['sim_pnl_usdt']:+.2f}U / " if base["sim_pnl_usdt"] is not None else ""
            signals.append(
                {
                    "code": "PROFIT_PULLBACK",
                    "level": "WARNING",
                    "title": "浮盈明显回吐",
                    "detail": (
                        f"曾冲到 {peak_u_str}+{base['peak_r']}R，现回落至 {cur_u_str}{base['sim_r']:+.2f}R"
                        f"（回撤 {base['profit_drawdown_pct']}%），建议评估锁盈或减仓。"
                    ),
                }
            )
        if base["partial_tp_reached"]:
            signals.append(
                {
                    "code": "PARTIAL_TP_READY",
                    "level": "INFO",
                    "title": "已达第一锁盈位",
                    "detail": f"价格已触及 {partial_tp}，可先平半仓落袋或把止损抬高到结构支撑。",
                }
            )
        if base["be_reached"]:
            signals.append(
                {
                    "code": "BREAKEVEN_READY",
                    "level": "INFO",
                    "title": "已达 +1R 保本位",
                    "detail": f"曾达到 {be_trigger} (+1R)，建议将止损移至 {be_sl} 保护本金与手续费。",
                }
            )
        if base["hold_overdue"]:
            signals.append(
                {
                    "code": "HOLD_OVERDUE",
                    "level": "WARNING",
                    "title": "持仓超时",
                    "detail": (
                        f"已持仓 {held_hours}h，超过预计 {ann.expected_hold_text or str(ann.expected_hold_max_hours) + 'h'}，"
                        "走势偏慢建议重新体检结构。"
                    ),
                }
            )
        base["management_signals"] = signals
        base["status_label"] = f"已到入场点 ({entry_touch_bjt}) · 模拟跟踪中"
        return base

    if is_expired:
        base["status"] = "EXPIRED"
        base["status_label"] = "已过有效期 · 建议重评"
        return base

    if cur_px is not None and entry > 0 and abs(cur_px - entry) / entry <= 0.004:
        base["status"] = "IN_ENTRY_ZONE"
        base["status_label"] = "已进入入场区 (±0.4%)"
        return base

    base["status"] = "WAITING"
    base["status_label"] = f"等待到价 (剩余 {remaining_minutes} 分钟)"
    return base


class AnnotationStore:
    """Persistent file-backed store for AI chart drawings & trading plan overlays."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.data_dir = settings.data_dir
        self.path = self.data_dir / "chart_annotations.json"

    def _ensure_dir(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)

    def _load_all(self) -> list[ChartPlanOverlay]:
        if not self.path.exists():
            return []
        raw = self.path.read_text(encoding="utf-8").strip()
        if not raw:
            return []
        return [ChartPlanOverlay.model_validate(item) for item in json.loads(raw)]

    def _save_all(self, items: list[ChartPlanOverlay]) -> None:
        self._ensure_dir()
        self.path.write_text(
            json.dumps([x.model_dump() for x in items], ensure_ascii=False, indent=2),
            encoding="utf-8",
        )

    def list_annotations(
        self, symbol: str | None = None, active_only: bool = True
    ) -> list[ChartPlanOverlay]:
        items = self._load_all()
        if active_only:
            items = [x for x in items if x.active]
        if symbol:
            target = symbol.strip().upper()
            items = [x for x in items if x.symbol == target]
        items.sort(key=lambda x: x.updated_at, reverse=True)
        return items

    def upsert_annotation(
        self,
        symbol: str,
        bias: Literal["LONG", "SHORT", "WAIT"],
        title: str,
        interval: str = "15m",
        summary: str = "",
        counter_risk: str = "",
        entry_price: float | None = None,
        stop_loss: float | None = None,
        take_profit: float | None = None,
        take_profit_2: float | None = None,
        quantity: float | None = None,
        leverage: int | None = None,
        risk_usdt: float | None = None,
        net_rr: float | None = None,
        forecast_path: list[ForecastPoint] | None = None,
        key_levels: list[PriceZone] | None = None,
        replace_symbol: bool = True,
        valid_hours: float | None = None,
        anchor_timestamp_ms: int | None = None,
        trade_style: str = "",
        analysis_timeframes: str = "",
        expected_hold_text: str = "",
        expected_hold_max_hours: float | None = None,
        breakeven_trigger_price: float | None = None,
        breakeven_sl_price: float | None = None,
        partial_tp_price: float | None = None,
        management_note: str = "",
    ) -> ChartPlanOverlay:
        sym = symbol.strip().upper()
        now_dt = datetime.now(timezone.utc)
        now = _to_iso(now_dt)
        ttl_hours = (
            float(valid_hours)
            if valid_hours is not None
            else DEFAULT_VALID_HOURS.get(interval, 3.0)
        )
        expires_at = _to_iso(now_dt + timedelta(hours=ttl_hours))
        anchor_ms = (
            anchor_timestamp_ms
            if anchor_timestamp_ms is not None
            else int(now_dt.timestamp() * 1000)
        )

        items = self._load_all()
        if replace_symbol:
            active_items: list[ChartPlanOverlay] = []
            archived_items: list[ChartPlanOverlay] = []
            for existing in items:
                if existing.symbol == sym and existing.active:
                    existing.active = False
                    existing.updated_at = now
                    existing.closed_at = existing.closed_at or now
                    existing.final_status = existing.final_status or "REPLACED"
                    existing.final_status_label = existing.final_status_label or "已被新方案替换"
                    archived_items.append(existing)
                elif existing.active:
                    active_items.append(existing)
                else:
                    archived_items.append(existing)
            archived_items.sort(key=lambda x: x.updated_at, reverse=True)
            items = active_items + archived_items[:50]

        overlay = ChartPlanOverlay(
            annotation_id=f"ann_{uuid.uuid4().hex[:8]}",
            symbol=sym,
            interval=interval,
            bias=bias.upper(),  # type: ignore[arg-type]
            title=title,
            summary=summary,
            counter_risk=counter_risk,
            entry_price=entry_price,
            stop_loss=stop_loss,
            take_profit=take_profit,
            take_profit_2=take_profit_2,
            quantity=quantity,
            leverage=leverage,
            risk_usdt=risk_usdt,
            net_rr=net_rr,
            forecast_path=list(forecast_path or []),
            key_levels=list(key_levels or []),
            active=True,
            anchor_timestamp_ms=anchor_ms,
            valid_hours=ttl_hours,
            expires_at=expires_at,
            trade_style=trade_style,
            analysis_timeframes=analysis_timeframes,
            expected_hold_text=expected_hold_text,
            expected_hold_max_hours=expected_hold_max_hours,
            breakeven_trigger_price=breakeven_trigger_price,
            breakeven_sl_price=breakeven_sl_price,
            partial_tp_price=partial_tp_price,
            management_note=management_note,
            created_at=now,
            updated_at=now,
        )
        items.append(overlay)
        self._save_all(items)
        return overlay

    def archive_annotation(
        self, annotation_id: str, lifecycle: dict[str, Any]
    ) -> ChartPlanOverlay | None:
        items = self._load_all()
        now = _to_iso(datetime.now(timezone.utc))
        archived: ChartPlanOverlay | None = None
        active_items: list[ChartPlanOverlay] = []
        archived_items: list[ChartPlanOverlay] = []

        for item in items:
            if item.annotation_id == annotation_id and item.active:
                item.active = False
                item.closed_at = now
                item.updated_at = now
                item.final_status = str(lifecycle.get("status") or "ARCHIVED")
                item.final_status_label = str(lifecycle.get("status_label") or "")
                item.final_pnl_usdt = lifecycle.get("sim_pnl_usdt")
                item.final_pnl_pct = lifecycle.get("sim_pnl_pct")
                item.final_r = lifecycle.get("sim_r")
                item.entry_touch_bjt = lifecycle.get("entry_touch_bjt")
                archived = item
                archived_items.append(item)
            elif item.active:
                active_items.append(item)
            else:
                archived_items.append(item)

        if archived is None:
            return None

        archived_items.sort(key=lambda x: (x.closed_at or x.updated_at), reverse=True)
        self._save_all(active_items + archived_items[:50])
        return archived

    def list_history(
        self, symbol: str | None = None, limit: int = 30
    ) -> list[ChartPlanOverlay]:
        items = [x for x in self._load_all() if not x.active]
        if symbol:
            target = symbol.strip().upper()
            items = [x for x in items if x.symbol == target]
        items.sort(key=lambda x: (x.closed_at or x.updated_at), reverse=True)
        return items[:limit] if limit > 0 else items

    def history_stats(
        self, items: list[ChartPlanOverlay] | None = None
    ) -> dict[str, Any]:
        hist = items if items is not None else self.list_history(limit=200)
        tp_count = sum(1 for x in hist if x.final_status == "HIT_TP")
        sl_count = sum(1 for x in hist if x.final_status == "HIT_SL")
        expired_count = sum(1 for x in hist if x.final_status == "EXPIRED")
        invalidated_count = sum(1 for x in hist if x.final_status == "INVALIDATED")
        replaced_count = sum(1 for x in hist if x.final_status == "REPLACED")
        decided_count = tp_count + sl_count
        win_rate = round(tp_count / decided_count * 100.0, 1) if decided_count > 0 else None
        pnl_vals = [float(x.final_pnl_usdt) for x in hist if x.final_pnl_usdt is not None]
        r_vals = [float(x.final_r) for x in hist if x.final_r is not None]
        return {
            "total_archived": len(hist),
            "tp_count": tp_count,
            "sl_count": sl_count,
            "expired_count": expired_count,
            "invalidated_count": invalidated_count,
            "replaced_count": replaced_count,
            "decided_count": decided_count,
            "win_rate_pct": win_rate,
            "total_sim_pnl_usdt": round(sum(pnl_vals), 2) if pnl_vals else 0.0,
            "total_sim_r": round(sum(r_vals), 2) if r_vals else 0.0,
        }

    def prune_expired(
        self,
        now_utc: datetime | None = None,
        keep_symbols: set[str] | None = None,
    ) -> int:
        """Auto-archive expired active overlays for symbols with no live position/order."""
        items = self._load_all()
        if not items:
            return 0
        now_dt = now_utc or datetime.now(timezone.utc)
        now_iso = _to_iso(now_dt)
        protected = {s.strip().upper() for s in (keep_symbols or set()) if s}

        active_items: list[ChartPlanOverlay] = []
        archived_items: list[ChartPlanOverlay] = []
        pruned = 0

        for item in items:
            if not item.active:
                archived_items.append(item)
                continue
            if item.symbol.upper() in protected:
                active_items.append(item)
                continue
            try:
                if item.expires_at:
                    exp_dt = _parse_iso(item.expires_at)
                else:
                    created_dt = _parse_iso(item.created_at)
                    exp_dt = created_dt + timedelta(hours=float(item.valid_hours or DEFAULT_VALID_HOURS.get(item.interval, 3.0)))
            except Exception:
                active_items.append(item)
                continue

            if now_dt > exp_dt:
                item.active = False
                item.closed_at = now_iso
                item.updated_at = now_iso
                item.final_status = item.final_status or "EXPIRED"
                item.final_status_label = item.final_status_label or "超时自动归档"
                archived_items.append(item)
                pruned += 1
            else:
                active_items.append(item)

        if pruned > 0:
            archived_items.sort(key=lambda x: (x.closed_at or x.updated_at), reverse=True)
            self._save_all(active_items + archived_items[:50])
        return pruned

    def clear_annotations(self, symbol: str | None = None) -> int:
        items = self._load_all()
        if not symbol:
            count = len(items)
            self._save_all([])
            return count
        target = symbol.strip().upper()
        kept = [x for x in items if x.symbol != target]
        removed = len(items) - len(kept)
        self._save_all(kept)
        return removed
