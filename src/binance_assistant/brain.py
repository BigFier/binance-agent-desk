from __future__ import annotations

import json
import uuid
from typing import Any, Literal

from .analytics import utc_now_iso
from .client import BinanceClient
from .config import Settings
from .intel import fetch_fear_and_greed
from .models import BrainProfile, JournalEntry, ThesisItem
from .scanner import MarketScanner
from .snapshot import SnapshotService


def _default_profile() -> BrainProfile:
    # default_risk_pct=10.0 kept for backward compatibility with legacy profile schema;
    # live autonomous risk caps are dynamically driven by planner.compute_autonomous_tier_limits().
    return BrainProfile(
        account_style="apex_desk_v8_three_hypothesis_m2_champ",
        default_risk_pct=10.0,
        soft_max_risk_pct=8.5,
        prefer_maker=True,
        always_attach_exchange_sl=True,
        consecutive_loss_hint=4,
        fee_drag_warning_pct=15.0,
        notes=[
            "数值参数唯一真相源在 planner.py:compute_autonomous_tier_limits（v7 四阶曲线 / 常规3槽+C轨1槽+黄金双槽<=8x且SL>=1.0% / -15%日熔断）与 data/asset_taxonomy.json。",
            "非紧急开平仓优先纯 Maker GTX 挂单，严控手续费磨损与反摊平红线。",
            "每次开仓须同步在交易所挂单一硬止损单（STOP_MARKET closePosition=True），退出默认由 8890 本地 M2_Champ 4 态引擎（INIT→HALF_RISK→BE→CHANDELIER）接管，严禁同仓并存云端 TRAILING_STOP_MARKET。",
            "决策前平行比较「多头假设 / 空头假设 / 观望假设」，仅基于可核验价格结构、盘口/OI/费率、止损成本与盈亏比做自主裁决，不迎合、不编造叙事。",
        ],
    )


class BrainStore:
    """Persistent file-backed memory for profile, conditional theses, and trade journal."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.data_dir = settings.data_dir
        self.profile_path = self.data_dir / "brain_profile.json"
        self.theses_path = self.data_dir / "watchlist_thesis.json"
        self.journal_path = self.data_dir / "trade_journal.jsonl"

    def _ensure_dir(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)

    # ------------------------------------------------------------------
    # Profile
    # ------------------------------------------------------------------

    def load_profile(self) -> BrainProfile:
        if not self.profile_path.exists():
            profile = _default_profile()
            self.save_profile(profile)
            return profile
        raw = self.profile_path.read_text(encoding="utf-8").strip()
        if not raw:
            profile = _default_profile()
            self.save_profile(profile)
            return profile
        return BrainProfile.model_validate_json(raw)

    def save_profile(self, profile: BrainProfile) -> BrainProfile:
        self._ensure_dir()
        self.profile_path.write_text(
            json.dumps(profile.model_dump(), ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        return profile

    def update_profile(self, **kwargs: Any) -> BrainProfile:
        profile = self.load_profile()
        data = profile.model_dump()
        for k, v in kwargs.items():
            if v is not None and k in data:
                data[k] = v
        updated = BrainProfile.model_validate(data)
        return self.save_profile(updated)

    # ------------------------------------------------------------------
    # Conditional Theses
    # ------------------------------------------------------------------

    def _load_theses_raw(self) -> list[ThesisItem]:
        if not self.theses_path.exists():
            return []
        raw = self.theses_path.read_text(encoding="utf-8").strip()
        if not raw:
            return []
        return [ThesisItem.model_validate(item) for item in json.loads(raw)]

    def _save_theses_raw(self, items: list[ThesisItem]) -> None:
        self._ensure_dir()
        self.theses_path.write_text(
            json.dumps([x.model_dump() for x in items], ensure_ascii=False, indent=2),
            encoding="utf-8",
        )

    def list_theses(self, status: str | None = None) -> list[ThesisItem]:
        items = self._load_theses_raw()
        if status:
            target = status.upper()
            items = [x for x in items if x.status == target]
        items.sort(key=lambda x: x.updated_at, reverse=True)
        return items

    def add_thesis(
        self,
        symbol: str,
        bias: Literal["LONG", "SHORT", "NEUTRAL"],
        trigger_condition: str,
        trigger_price: float | None = None,
        trigger_direction: Literal["ABOVE", "BELOW", "NONE"] = "NONE",
        invalidation_price: float | None = None,
        target_price: float | None = None,
        rationale: str = "",
    ) -> ThesisItem:
        now = utc_now_iso()
        item = ThesisItem(
            thesis_id=f"th_{uuid.uuid4().hex[:8]}",
            symbol=symbol.upper(),
            bias=bias.upper(),  # type: ignore[arg-type]
            trigger_condition=trigger_condition,
            trigger_price=trigger_price,
            trigger_direction=trigger_direction.upper(),  # type: ignore[arg-type]
            invalidation_price=invalidation_price,
            target_price=target_price,
            rationale=rationale,
            status="ACTIVE",
            created_at=now,
            updated_at=now,
        )
        items = self._load_theses_raw()
        items.append(item)
        self._save_theses_raw(items)
        return item

    def close_thesis(
        self,
        thesis_id: str,
        status: Literal["CLOSED", "TRIGGERED", "INVALIDATED"] = "CLOSED",
    ) -> ThesisItem:
        items = self._load_theses_raw()
        for item in items:
            if item.thesis_id == thesis_id:
                item.status = status
                item.updated_at = utc_now_iso()
                self._save_theses_raw(items)
                return item
        raise KeyError(f"未找到剧本: {thesis_id}")

    def evaluate_theses(self, price_map: dict[str, float]) -> list[dict[str, Any]]:
        items = self._load_theses_raw()
        events: list[dict[str, Any]] = []
        changed = False
        now = utc_now_iso()

        for item in items:
            if item.status != "ACTIVE":
                continue
            px = price_map.get(item.symbol)
            if px is None or px <= 0:
                continue

            invalidated = False
            if item.invalidation_price is not None:
                if item.bias == "LONG" and px <= item.invalidation_price:
                    invalidated = True
                elif item.bias == "SHORT" and px >= item.invalidation_price:
                    invalidated = True
            if invalidated:
                item.status = "INVALIDATED"
                item.updated_at = now
                changed = True
                events.append(
                    {
                        "thesis_id": item.thesis_id,
                        "symbol": item.symbol,
                        "event": "INVALIDATED",
                        "price": px,
                        "detail": f"现价 {px} 触及失效位 {item.invalidation_price}",
                    }
                )
                continue

            triggered = False
            if item.trigger_price is not None:
                if item.trigger_direction == "ABOVE" and px >= item.trigger_price:
                    triggered = True
                elif item.trigger_direction == "BELOW" and px <= item.trigger_price:
                    triggered = True
            if triggered:
                item.status = "TRIGGERED"
                item.updated_at = now
                changed = True
                events.append(
                    {
                        "thesis_id": item.thesis_id,
                        "symbol": item.symbol,
                        "event": "TRIGGERED",
                        "price": px,
                        "detail": f"现价 {px} 触发条件 ({item.trigger_direction} {item.trigger_price})",
                    }
                )

        if changed:
            self._save_theses_raw(items)
        return events

    # ------------------------------------------------------------------
    # Trade Journal
    # ------------------------------------------------------------------

    def _load_journal_raw(self) -> list[JournalEntry]:
        if not self.journal_path.exists():
            return []
        entries: list[JournalEntry] = []
        for ln in self.journal_path.read_text(encoding="utf-8").splitlines():
            s = ln.strip()
            if not s:
                continue
            try:
                entries.append(JournalEntry.model_validate_json(s))
            except Exception:
                continue
        return entries

    def _save_journal_raw(self, entries: list[JournalEntry]) -> None:
        self._ensure_dir()
        lines = [e.model_dump_json() for e in entries]
        self.journal_path.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")

    def list_journal(self, limit: int = 10) -> list[JournalEntry]:
        entries = self._load_journal_raw()
        selected = entries[-limit:] if limit > 0 else entries
        return list(reversed(selected))

    def add_journal_entry(
        self,
        symbol: str,
        side: str,
        entry_price: float | None = None,
        stop_price: float | None = None,
        target_price: float | None = None,
        quantity: float | None = None,
        notional_usdt: float | None = None,
        thesis: str = "",
        counter_thesis: str = "",
        plan_id: str | None = None,
    ) -> JournalEntry:
        entry = JournalEntry(
            entry_id=f"jr_{uuid.uuid4().hex[:8]}",
            timestamp_utc=utc_now_iso(),
            symbol=symbol.upper(),
            side=side.upper(),
            entry_price=entry_price,
            stop_price=stop_price,
            target_price=target_price,
            quantity=quantity,
            notional_usdt=notional_usdt,
            thesis=thesis,
            counter_thesis=counter_thesis,
            status="OPEN",
            plan_id=plan_id,
        )
        self._ensure_dir()
        with self.journal_path.open("a", encoding="utf-8") as fh:
            fh.write(entry.model_dump_json() + "\n")
        return entry

    def close_journal_entry(
        self,
        entry_id: str,
        close_price: float | None = None,
        realized_pnl_usdt: float | None = None,
        fee_usdt: float | None = None,
        outcome_tag: str | None = None,
        lesson: str = "",
    ) -> JournalEntry:
        entries = self._load_journal_raw()
        for entry in entries:
            if entry.entry_id == entry_id:
                entry.status = "CLOSED"
                if close_price is not None:
                    entry.close_price = close_price
                if realized_pnl_usdt is not None:
                    entry.realized_pnl_usdt = realized_pnl_usdt
                if fee_usdt is not None:
                    entry.fee_usdt = fee_usdt
                if outcome_tag is not None:
                    entry.outcome_tag = outcome_tag
                if lesson:
                    entry.lesson = lesson
                self._save_journal_raw(entries)
                return entry
        raise KeyError(f"未找到日志记录: {entry_id}")

    def journal_stats(self) -> dict[str, Any]:
        entries = self._load_journal_raw()
        closed = [e for e in entries if e.status == "CLOSED"]
        wins = sum(1 for e in closed if (e.realized_pnl_usdt or 0.0) > 0)
        losses = sum(1 for e in closed if (e.realized_pnl_usdt or 0.0) < 0)
        net_pnl = sum((e.realized_pnl_usdt or 0.0) for e in closed)
        total_fees = sum((e.fee_usdt or 0.0) for e in closed)

        consec_losses = 0
        for e in reversed(closed):
            pnl = e.realized_pnl_usdt or 0.0
            if pnl < 0:
                consec_losses += 1
            else:
                break

        return {
            "total_entries": len(entries),
            "open_count": sum(1 for e in entries if e.status == "OPEN"),
            "closed_count": len(closed),
            "wins": wins,
            "losses": losses,
            "consecutive_losses": consec_losses,
            "net_pnl_usdt": round(net_pnl, 4),
            "total_fees_usdt": round(total_fees, 4),
        }


def build_decision_brief(
    client: BinanceClient,
    settings: Settings,
    extra_symbols: list[str] | None = None,
    top_scan: int = 5,
    save_snapshot: bool = True,
) -> dict[str, Any]:
    """Assemble a low-token, high-density decision brief for AI analysis across sessions."""
    store = BrainStore(settings)
    profile = store.load_profile()
    active_theses_before = store.list_theses(status="ACTIVE")

    # Include active thesis symbols in market context automatically
    merged_extra: list[str] = list(extra_symbols or [])
    for th in active_theses_before:
        if th.symbol not in merged_extra:
            merged_extra.append(th.symbol)

    snap_svc = SnapshotService(client, settings)
    snap = snap_svc.collect_account_snapshot(
        extra_symbols=merged_extra,
        include_market=True,
        save=save_snapshot,
    )

    price_map = {sym: ctx.last_price for sym, ctx in snap.market_context.items() if ctx.last_price > 0}
    thesis_events = store.evaluate_theses(price_map)
    active_theses = store.list_theses(status="ACTIVE")

    journal_recent = store.list_journal(limit=5)
    journal_stats = store.journal_stats()

    fng = fetch_fear_and_greed(settings)

    scan_result = None
    scan_error = None
    try:
        scan_result = MarketScanner(client, settings).scan(top_n=top_scan)
    except Exception as exc:
        scan_error = str(exc)

    from .planner import compute_autonomous_tier_limits

    risk_equity = (
        min(snap.futures_wallet_balance_usdt, snap.futures_margin_balance_usdt)
        if (snap.futures_wallet_balance_usdt > 0 and snap.futures_margin_balance_usdt > 0)
        else snap.total_equity_usdt
    )
    tier_limits = compute_autonomous_tier_limits(risk_equity)
    suggested_risk_usdt = round(float(tier_limits["max_risk_usdt"]), 2)

    return {
        "generated_at": snap.timestamp_utc,
        "profile": profile.model_dump(),
        "tier_limits": tier_limits,
        "suggested_risk_usdt": suggested_risk_usdt,
        "snapshot": snap.model_dump(),
        "fear_and_greed": fng.model_dump() if fng else None,
        "thesis_events": thesis_events,
        "active_theses": [t.model_dump() for t in active_theses],
        "journal_stats": journal_stats,
        "journal_recent": [j.model_dump() for j in journal_recent],
        "market_scan": scan_result.model_dump() if scan_result else None,
        "scan_error": scan_error,
    }
