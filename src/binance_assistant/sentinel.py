from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone
from typing import Any

from .client import BinanceClient
from .config import Settings

BJT = timezone(timedelta(hours=8))


def parse_watch_levels(raw: str) -> list[dict[str, Any]]:
    """Parse 'BTCUSDT:ABOVE:46260,BTCUSDT:BELOW:45350' into structured level rules."""
    levels: list[dict[str, Any]] = []
    text = (raw or "").strip()
    if not text:
        return levels
    for chunk in text.split(","):
        item = chunk.strip()
        if not item:
            continue
        parts = [p.strip() for p in item.split(":")]
        if len(parts) != 3:
            raise ValueError(f"无效监控价位格式 '{item}'，应为 SYMBOL:ABOVE|BELOW:PRICE。")
        sym, direction, px_str = parts
        dir_up = direction.upper()
        if dir_up not in {"ABOVE", "BELOW"}:
            raise ValueError(f"无效触发方向 '{direction}'，仅支持 ABOVE 或 BELOW。")
        px = float(px_str)
        if px <= 0:
            raise ValueError(f"监控价格必须大于 0: {px_str}")
        levels.append({"symbol": sym.upper(), "direction": dir_up, "price": px})
    return levels


def parse_deadline_bjt(
    deadline_bjt: str | None,
    max_minutes: float | None,
    now_utc: datetime | None = None,
) -> datetime:
    """Resolve an explicit HH:MM BJT deadline (rolling to next day if passed) or relative max_minutes."""
    base_utc = now_utc or datetime.now(timezone.utc)
    if deadline_bjt and deadline_bjt.strip():
        raw = deadline_bjt.strip()
        parts = raw.split(":")
        if len(parts) != 2:
            raise ValueError(f"无效北京时间格式 '{raw}'，应为 HH:MM。")
        hh, mm = int(parts[0]), int(parts[1])
        if not (0 <= hh <= 23 and 0 <= mm <= 59):
            raise ValueError(f"时间超出范围 '{raw}'。")
        now_bjt = base_utc.astimezone(BJT)
        target_bjt = now_bjt.replace(hour=hh, minute=mm, second=0, microsecond=0)
        if target_bjt <= now_bjt:
            target_bjt = target_bjt + timedelta(days=1)
        return target_bjt.astimezone(timezone.utc)

    mins = float(max_minutes if max_minutes is not None else 60.0)
    return base_utc + timedelta(minutes=max(0.01, mins))


def _snapshot_open_positions(client: BinanceClient) -> dict[str, dict[str, Any]]:
    positions: dict[str, dict[str, Any]] = {}
    for row in client.get_futures_positions():
        amt = float(row.get("positionAmt", 0) or 0)
        if abs(amt) <= 1e-12:
            continue
        sym = str(row.get("symbol", "")).upper()
        ps = str(row.get("positionSide", "BOTH")).upper()
        if ps not in {"LONG", "SHORT"}:
            ps = "LONG" if amt > 0 else "SHORT"
        key = f"{sym}:{ps}"
        positions[key] = {
            "symbol": sym,
            "position_side": ps,
            "qty": abs(amt),
            "entry_price": float(row.get("entryPrice") or 0),
            "mark_price": float(row.get("markPrice") or 0),
        }
    return positions


def _fetch_margin_equity(client: BinanceClient) -> float:
    acct = client.get_futures_account()
    for field in ("totalMarginBalance", "totalWalletBalance"):
        val = float(acct.get(field, 0) or 0)
        if val > 0:
            return val
    return 0.0


def _fetch_mark_price(client: BinanceClient, symbol: str) -> float:
    prem = client.get_futures_premium_index(symbol)
    if isinstance(prem, list) and prem:
        prem = prem[0]
    if isinstance(prem, dict):
        return float(prem.get("markPrice") or 0)
    return 0.0


def run_sentinel(
    client: BinanceClient,
    settings: Settings,
    watch_positions: bool = True,
    levels: list[dict[str, Any]] | None = None,
    spike_pct: float = 2.5,
    equity_drop_usdt: float = 1.8,
    deadline_bjt: str | None = None,
    max_minutes: float | None = None,
    poll_seconds: float = 5.0,
) -> dict[str, Any]:
    """Zero-token event sentinel: sleep silently on REST and exit immediately when an event fires."""
    watch_levels = list(levels or [])
    deadline_utc = parse_deadline_bjt(deadline_bjt, max_minutes)
    start_ms = int(datetime.now(timezone.utc).timestamp() * 1000)

    init_positions: dict[str, dict[str, Any]] = {}
    if watch_positions:
        init_positions = _snapshot_open_positions(client)

    try:
        start_equity = _fetch_margin_equity(client)
    except Exception:
        start_equity = 0.0

    lvl_txt = (
        ",".join(f"{lv['symbol']}:{lv['direction']}:{lv['price']}" for lv in watch_levels)
        or "NONE"
    )
    print(
        f"[{datetime.now(BJT).strftime('%m-%d %H:%M:%S')} BJT] sentinel started | "
        f"positions={list(init_positions.keys())} | levels={lvl_txt} | "
        f"deadline={deadline_utc.astimezone(BJT).strftime('%m-%d %H:%M BJT')}",
        flush=True,
    )

    poll_idx = 0
    while True:
        loop_t0 = time.monotonic()
        poll_idx += 1
        now_utc = datetime.now(timezone.utc)
        if now_utc >= deadline_utc:
            return {
                "event": "DEADLINE_REACHED",
                "timestamp_bjt": now_utc.astimezone(BJT).strftime("%Y-%m-%d %H:%M:%S"),
                "deadline_bjt": deadline_utc.astimezone(BJT).strftime("%Y-%m-%d %H:%M:%S"),
                "watched_positions": list(init_positions.keys()),
            }

        try:
            # 1) Key price level watch (every poll for mark_price + 1m kline wick check every 3rd poll)
            if watch_levels:
                syms_needed = sorted({lv["symbol"] for lv in watch_levels})
                price_map: dict[str, float] = {}
                for sym in syms_needed:
                    px = _fetch_mark_price(client, sym)
                    if px > 0:
                        price_map[sym] = px

                wick_map: dict[str, tuple[float, float]] = {}
                check_wick = poll_seconds < 1.0 or poll_idx % 3 == 0
                if check_wick:
                    for sym in syms_needed:
                        try:
                            klines = client.get_futures_klines(sym, "1m", 2)
                            if isinstance(klines, list):
                                hi_max = 0.0
                                lo_min = 0.0
                                for k in klines:
                                    if not isinstance(k, (list, tuple)) or len(k) < 5:
                                        continue
                                    if int(k[0]) < start_ms:
                                        continue
                                    k_hi = float(k[2])
                                    k_lo = float(k[3])
                                    if k_hi > hi_max:
                                        hi_max = k_hi
                                    if k_lo > 0 and (lo_min == 0.0 or k_lo < lo_min):
                                        lo_min = k_lo
                                if hi_max > 0 or lo_min > 0:
                                    wick_map[sym] = (hi_max, lo_min)
                        except Exception:
                            pass

                for lv in watch_levels:
                    sym = lv["symbol"]
                    px = price_map.get(sym, 0.0)
                    if px > 0:
                        hit = (
                            (px >= lv["price"])
                            if lv["direction"] == "ABOVE"
                            else (px <= lv["price"])
                        )
                        if hit:
                            return {
                                "event": "LEVEL_TRIGGERED",
                                "timestamp_bjt": datetime.now(BJT).strftime("%Y-%m-%d %H:%M:%S"),
                                "symbol": sym,
                                "direction": lv["direction"],
                                "trigger_price": lv["price"],
                                "mark_price": px,
                                "trigger_source": "mark_price",
                            }

                    wick = wick_map.get(sym)
                    if wick is not None:
                        w_hi, w_lo = wick
                        w_hit = (
                            (w_hi >= lv["price"])
                            if lv["direction"] == "ABOVE"
                            else (w_lo > 0 and w_lo <= lv["price"])
                        )
                        if w_hit:
                            return {
                                "event": "LEVEL_TRIGGERED",
                                "timestamp_bjt": datetime.now(BJT).strftime("%Y-%m-%d %H:%M:%S"),
                                "symbol": sym,
                                "direction": lv["direction"],
                                "trigger_price": lv["price"],
                                "mark_price": px,
                                "wick_price": w_hi if lv["direction"] == "ABOVE" else w_lo,
                                "trigger_source": "1m_wick",
                            }

            # 2) Position & equity watch (tick 1 and every 3rd tick, or every tick in fast test mode)
            check_pos = watch_positions and (poll_idx == 1 or poll_seconds < 1.0 or poll_idx % 3 == 0)
            if check_pos:
                cur_positions = _snapshot_open_positions(client)
                closed_keys = [k for k in init_positions if k not in cur_positions]
                if closed_keys:
                    # Double-confirm once after 1.5s in live mode to avoid transient empty-list API glitches
                    if poll_seconds >= 1.0:
                        time.sleep(1.5)
                        cur_positions = _snapshot_open_positions(client)
                        closed_keys = [k for k in init_positions if k not in cur_positions]
                    if closed_keys:
                        return {
                            "event": "POSITION_CLOSED",
                            "timestamp_bjt": datetime.now(BJT).strftime("%Y-%m-%d %H:%M:%S"),
                            "closed_positions": [init_positions[k] for k in closed_keys],
                            "remaining_positions": list(cur_positions.values()),
                        }

                for key, init_rec in init_positions.items():
                    cur_rec = cur_positions.get(key)
                    if cur_rec and init_rec["qty"] > 0 and cur_rec["qty"] <= init_rec["qty"] * 0.72:
                        return {
                            "event": "POSITION_PARTIAL_FILL",
                            "timestamp_bjt": datetime.now(BJT).strftime("%Y-%m-%d %H:%M:%S"),
                            "symbol": init_rec["symbol"],
                            "position_side": init_rec["position_side"],
                            "initial_qty": init_rec["qty"],
                            "current_qty": cur_rec["qty"],
                            "mark_price": cur_rec["mark_price"],
                        }

                opened_keys = [k for k in cur_positions if k not in init_positions]
                if opened_keys:
                    return {
                        "event": "POSITION_OPENED",
                        "timestamp_bjt": datetime.now(BJT).strftime("%Y-%m-%d %H:%M:%S"),
                        "opened_positions": [cur_positions[k] for k in opened_keys],
                    }

                if start_equity > 0 and equity_drop_usdt > 0:
                    try:
                        cur_equity = _fetch_margin_equity(client)
                        if cur_equity > 0 and cur_equity <= start_equity - equity_drop_usdt:
                            return {
                                "event": "EQUITY_DROP",
                                "timestamp_bjt": datetime.now(BJT).strftime("%Y-%m-%d %H:%M:%S"),
                                "start_equity_usdt": round(start_equity, 4),
                                "current_equity_usdt": round(cur_equity, 4),
                                "drop_usdt": round(start_equity - cur_equity, 4),
                            }
                    except Exception:
                        pass

            # 3) Extreme 5m volatility spike check on open positions (every 6th tick)
            check_spike = (
                watch_positions
                and init_positions
                and spike_pct > 0
                and (poll_idx == 1 or poll_seconds < 1.0 or poll_idx % 6 == 0)
            )
            if check_spike:
                watched_syms = sorted({rec["symbol"] for rec in init_positions.values()})
                for sym in watched_syms:
                    klines = client.get_futures_klines(sym, "5m", 1)
                    if isinstance(klines, list) and klines and len(klines[0]) >= 5:
                        k = klines[0]
                        op = float(k[1])
                        hi = float(k[2])
                        lo = float(k[3])
                        if op > 0:
                            swing = (hi - lo) / op * 100.0
                            if swing >= spike_pct:
                                return {
                                    "event": "EXTREME_SPIKE",
                                    "timestamp_bjt": datetime.now(BJT).strftime("%Y-%m-%d %H:%M:%S"),
                                    "symbol": sym,
                                    "swing_pct": round(swing, 3),
                                    "open": op,
                                    "high": hi,
                                    "low": lo,
                                }
        except Exception:
            pass

        if poll_seconds > 0.2:
            sleep_for = max(0.2, poll_seconds - (time.monotonic() - loop_t0))
            time.sleep(sleep_for)
        else:
            time.sleep(poll_seconds)
