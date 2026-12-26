from __future__ import annotations

import json
import math
import os
import threading
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from pathlib import Path
from typing import Any, Literal

from .brain import BrainStore
from .client import BinanceClient
from .config import PROJECT_ROOT, Settings
from .models import SizingReport
from .snapshot import SnapshotService

MAKER_ROUNDTRIP_RATE = 0.0004  # 0.02% open + 0.02% close
TAKER_ROUNDTRIP_RATE = 0.0010  # 0.05% open + 0.05% close

DEFAULT_ASSET_TAXONOMY: dict[str, Any] = {
    "version": 1,
    "default_bucket": "CRYPTO_ALT",
    "buckets": {
        "CRYPTO_MAJOR": {
            "benchmark": "BTCUSDT",
            "session": "24_7_CRYPTO",
            "max_unbe_same_dir": 1,
            "min_trail_cb_pct": 1.2,
            "symbols": ["BTCUSDT", "ETHUSDT"],
        },
        "CRYPTO_ALT": {
            "benchmark": "BTCUSDT",
            "session": "24_7_CRYPTO",
            "max_unbe_same_dir": 1,
            "min_trail_cb_pct": 2.0,
            "symbols": [
                "SOLUSDT",
                "BNBUSDT",
                "XRPUSDT",
                "DOGEUSDT",
                "SUIUSDT",
                "AVAXUSDT",
                "LINKUSDT",
                "LTCUSDT",
                "ZECUSDT",
                "STRKUSDT",
                "WLDUSDT",
                "NEARUSDT",
                "AAVEUSDT",
                "UNIUSDT",
                "ONDOUSDT",
                "OPUSDT",
                "ARBUSDT",
                "APTUSDT",
                "TAOUSDT",
                "ADAUSDT",
                "DOTUSDT",
                "TRXUSDT",
                "BCHUSDT",
                "FILUSDT",
                "INITUSDT",
            ],
        },
        "SEMI_AI": {
            "benchmark": "US_EQUITY_BASKET",
            "session": "US_EQUITY_PERP",
            "max_unbe_same_dir": 1,
            "min_trail_cb_pct": 2.5,
            "symbols": [
                "NVDAUSDT",
                "AMDUSDT",
                "MUUSDT",
                "SKHYNIXUSDT",
                "MRVLUSDT",
                "TSMUSDT",
                "INTCUSDT",
                "AVGOUSDT",
                "QCOMUSDT",
                "ARMUSDT",
                "ASMLUSDT",
                "SNDKUSDT",
            ],
        },
        "US_MEGA_TECH": {
            "benchmark": "US_EQUITY_BASKET",
            "session": "US_EQUITY_PERP",
            "max_unbe_same_dir": 1,
            "min_trail_cb_pct": 2.0,
            "symbols": [
                "METAUSDT",
                "ANTUSDT",
                "AAPLUSDT",
                "MSFTUSDT",
                "AMZNUSDT",
                "GOOGUSDT",
                "GOOGLUSDT",
                "TSLAUSDT",
                "NFLXUSDT",
                "PLTRUSDT",
                "COINUSDT",
                "MSTRUSDT",
            ],
        },
        "CN_HK_AI": {
            "benchmark": "HK_AI_BASKET",
            "session": "HK_EQUITY_PERP",
            "max_unbe_same_dir": 1,
            "min_trail_cb_pct": 2.5,
            "symbols": [
                "ZHIPUUSDT",
                "MINIMAXUSDT",
                "BABAUSDT",
                "TENCENTUSDT",
                "JDUSDT",
                "PDDUSDT",
                "BIDUUSDT",
                "XIAOMIUSDT",
                "NIOUSDT",
            ],
        },
        "GOLD_MACRO": {
            "benchmark": "XAUUSDT",
            "session": "GOLD_MACRO",
            "max_unbe_same_dir": 1,
            "min_trail_cb_pct": 0.8,
            "max_notional_equity_mult": 8.0,
            "symbols": ["XAUUSDT", "XAUUSDC", "PAXGUSDT", "XAUTUSDT"],
        },
    },
}

_TAXONOMY_CACHE_LOCK = threading.Lock()
_TAXONOMY_CACHE: dict[str, tuple[float, dict[str, Any]]] = {}

_SYMBOL_RULES_LOCK = threading.Lock()
_SYMBOL_RULES_MEM_CACHE: dict[str, tuple[float, dict[str, tuple[float | None, float | None, float, float]]]] = {}
_SYMBOL_RULES_TTL_SECONDS = 21600.0  # 6 hours


def _write_json_atomic(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f"{path.name}.tmp.{os.getpid()}.{threading.get_ident()}")
    tmp_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    for attempt in range(3):
        try:
            os.replace(tmp_path, path)
            return
        except OSError:
            if attempt == 2:
                try:
                    tmp_path.unlink(missing_ok=True)
                except Exception:
                    pass
                raise
            time.sleep(0.05)


def load_asset_taxonomy(data_dir: Path | str | None = None) -> dict[str, Any]:
    """Load data/asset_taxonomy.json with mtime caching and built-in fallback."""
    candidates: list[Path] = []
    if data_dir is not None:
        candidates.append(Path(data_dir) / "asset_taxonomy.json")
    default_path = PROJECT_ROOT / "data" / "asset_taxonomy.json"
    if default_path not in candidates:
        candidates.append(default_path)

    for path in candidates:
        if not path.exists():
            continue
        try:
            mtime = path.stat().st_mtime
            key = str(path.resolve())
            with _TAXONOMY_CACHE_LOCK:
                cached = _TAXONOMY_CACHE.get(key)
                if cached is not None and cached[0] == mtime:
                    return cached[1]
            parsed = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(parsed, dict) and isinstance(parsed.get("buckets"), dict):
                with _TAXONOMY_CACHE_LOCK:
                    _TAXONOMY_CACHE[key] = (mtime, parsed)
                return parsed
        except Exception:
            continue
    return DEFAULT_ASSET_TAXONOMY


HORIZON_PROFILES: dict[str, dict[str, Any]] = {
    "SHORT": {
        "label": "短线",
        "timeframe": "15m-1h",
        "tracks": ["B"],
        "target_r_range": (2.2, 3.2),
        "sl_atr_range": (1.3, 1.6),
        "half_risk_r": 1.0,
        "half_risk_sl_r": -0.4,
        "min_be_trigger_r": 1.3,
        "min_be_trigger_atr": 1.8,
        "min_be_room_atr": 0.7,
        "tp1_r": 2.0,
        "tp1_ratio": 0.35,
        "chandelier_k_atr": 2.0,
        "time_stop_hours": 12,
        "exit_rule": "快打快收(M2_Champ短线)：+1.0R推半险(-0.4R)，满max(1.3R, 1.8×1hATR)真保本，2.0R限价先锁35%，余仓2.0×1hATR Chandelier追踪，12h滞涨主动换马",
    },
    "MID": {
        "label": "中线",
        "timeframe": "1h-4h",
        "tracks": ["A", "G"],
        "target_r_range": (3.5, 6.0),
        "sl_atr_range": (1.6, 2.2),
        "half_risk_r": 1.2,
        "half_risk_sl_r": -0.4,
        "min_be_trigger_r": 1.5,
        "min_be_trigger_atr": 2.2,
        "min_be_room_atr": 1.0,
        "tp1_r": 2.0,
        "tp1_ratio": 0.30,
        "chandelier_k_atr": 2.5,
        "time_stop_hours": 96,
        "exit_rule": "M2_Champ中线主力：+1.2R推半险(-0.4R)，满max(1.5R, 2.2×1hATR)真保本锁死过山车，2.0R Maker锁25%-30%，余仓2.4-2.6×1hATR(黄金2.8-3.0×)Chandelier追踪，72-96h时间提醒",
    },
    "LONG": {
        "label": "长线",
        "timeframe": "4h-1d",
        "tracks": ["C"],
        "target_r_range": (6.0, 15.0),
        "sl_atr_range": (2.5, 3.5),
        "half_risk_r": 1.5,
        "half_risk_sl_r": -0.4,
        "min_be_trigger_r": 1.8,
        "min_be_trigger_atr": 3.0,
        "min_be_room_atr": 1.5,
        "tp1_r": 2.5,
        "tp1_ratio": 0.25,
        "chandelier_k_atr": 3.5,
        "time_stop_hours": 336,
        "exit_rule": "M2_Champ长线底仓：+1.5R推半险(-0.4R)，仅破4h/1d新结构且满max(1.8R, 3.0×1hATR)真保本，2.5R可选锁20%-25%或单腿，3.5×1hATR(>=4%)Chandelier追踪，336h时间提醒",
    },
}


def build_m2_champ_policy_params(
    symbol: str,
    side: str,
    entry_price: float,
    initial_sl: float,
    atr_1h: float,
    *,
    horizon: str = "MID",
    adx_4h: float | None = None,
    bucket: str | None = None,
    fee_buffer_bps: float = 18.0,
    tick_size: float | None = None,
    data_dir: Path | str | None = None,
    macro_regime: str | None = None,
    nearest_wall_price: float | None = None,
    wall_buffer_px: float | None = None,
) -> dict[str, Any]:
    """Build exact M2_Champ ExitPolicy parameters & trigger prices per horizon/regime/asset bucket.

    Uses R-multiple as the primary BE anchor (`max(be_r * unit_r, be_atr * atr_1h)`) to avoid the
    historical ATR-vs-R unit bug, supports optional 4h ADX(14) TREND/RANGE regime switching
    (threshold 25), applies GOLD_MACRO wider Chandelier (2.9x 1h ATR) & >=1.0% SL warning,
    and integrates v7 macro_regime / wall_inner_cap trim clamping (never lowering BE < 1.5R).
    """
    sym = str(symbol or "").strip().upper()
    sd = str(side or "").strip().upper()
    if sd not in {"BUY", "SELL", "LONG", "SHORT"}:
        raise ValueError(f"无效方向 side={side}，须为 BUY/SELL/LONG/SHORT。")
    is_long = sd in {"BUY", "LONG"}
    pos_side = "LONG" if is_long else "SHORT"
    sign = 1.0 if is_long else -1.0

    ep = float(entry_price or 0.0)
    sl = float(initial_sl or 0.0)
    atr_val = max(0.0, float(atr_1h or 0.0))
    if ep <= 0 or sl <= 0:
        raise ValueError("entry_price 与 initial_sl 必须大于 0。")
    if is_long and sl >= ep:
        raise ValueError(f"做多初始止损 {sl} 必须低于入场价 {ep}。")
    if (not is_long) and sl <= ep:
        raise ValueError(f"做空初始止损 {sl} 必须高于入场价 {ep}。")

    mr = str(macro_regime).strip().upper() if macro_regime else None
    hz = str(horizon or "MID").strip().upper()
    if hz not in HORIZON_PROFILES:
        hz = "MID"
    if mr in {"BOX_RANGE", "AT_WALL_CEILING"}:
        hz = "SHORT"
    prof = HORIZON_PROFILES[hz]

    resolved_bucket, bucket_meta = get_symbol_bucket(sym, data_dir=data_dir)
    if bucket:
        resolved_bucket = str(bucket).strip().upper()
        tax_buckets = load_asset_taxonomy(data_dir).get("buckets") or {}
        if resolved_bucket in tax_buckets and isinstance(tax_buckets[resolved_bucket], dict):
            bucket_meta = dict(tax_buckets[resolved_bucket])

    is_gold = resolved_bucket == "GOLD_MACRO"
    if mr in {"BOX_RANGE", "AT_WALL_CEILING"}:
        regime = "RANGE"
    else:
        regime = "RANGE" if (adx_4h is not None and float(adx_4h) < 25.0) else "TREND"

    # Horizon x Regime parameter matrix aligned with #47 red-team final spec
    if hz == "SHORT":
        if regime == "RANGE":
            half_risk_r = 1.0
            half_risk_sl_r = -0.35
            be_r = 1.2
            be_atr = 1.6
            tp1_r = 1.65
            trim_ratio = 0.50
            chandelier_k = 1.5
            time_stop_hours = 8
        else:
            half_risk_r = float(prof["half_risk_r"])
            half_risk_sl_r = float(prof["half_risk_sl_r"])
            be_r = float(prof["min_be_trigger_r"])
            be_atr = float(prof["min_be_trigger_atr"])
            tp1_r = float(prof["tp1_r"])
            trim_ratio = float(prof["tp1_ratio"])
            chandelier_k = float(prof["chandelier_k_atr"])
            time_stop_hours = int(prof["time_stop_hours"])
    elif hz == "LONG":
        if regime == "RANGE":
            half_risk_r = 1.2
            half_risk_sl_r = -0.4
            be_r = 1.6
            be_atr = 2.5
            tp1_r = 2.0
            trim_ratio = 0.30
            chandelier_k = 2.8
            time_stop_hours = 168
        else:
            half_risk_r = float(prof["half_risk_r"])
            half_risk_sl_r = float(prof["half_risk_sl_r"])
            be_r = float(prof["min_be_trigger_r"])
            be_atr = float(prof["min_be_trigger_atr"])
            tp1_r = float(prof["tp1_r"])
            trim_ratio = float(prof["tp1_ratio"])
            chandelier_k = float(prof["chandelier_k_atr"])
            time_stop_hours = int(prof["time_stop_hours"])
    else:  # MID (primary M2_Champ workhorse)
        if regime == "RANGE":
            half_risk_r = 1.0
            half_risk_sl_r = -0.35
            be_r = 1.4
            be_atr = 2.0
            tp1_r = 1.7
            trim_ratio = 0.45
            chandelier_k = 2.5 if is_gold else 1.9
            time_stop_hours = 48
        else:
            half_risk_r = float(prof["half_risk_r"])
            half_risk_sl_r = float(prof["half_risk_sl_r"])
            be_r = float(prof["min_be_trigger_r"])
            be_atr = float(prof["min_be_trigger_atr"])
            tp1_r = float(prof["tp1_r"])
            trim_ratio = float(prof["tp1_ratio"])
            chandelier_k = 3.0 if is_gold else float(prof["chandelier_k_atr"])
            time_stop_hours = int(prof["time_stop_hours"])

    unit_r_px = abs(ep - sl)
    sl_dist_pct = (unit_r_px / ep) * 100.0
    min_trail_cb_pct = float(bucket_meta.get("min_trail_cb_pct") or 2.0)
    if hz == "LONG" and regime == "TREND":
        min_trail_cb_pct = max(min_trail_cb_pct, 4.0)

    def _fmt_px(val: float) -> float:
        if tick_size is not None and float(tick_size) > 0:
            d_val = Decimal(str(val))
            d_tick = Decimal(str(tick_size))
            steps = (d_val / d_tick).quantize(Decimal("1"))
            return float((steps * d_tick).normalize())
        return round(float(val), 6)

    # #70 红队铁律: 启用宏墙/箱体模式时严禁将 BE 压低到 < 1.5R
    if mr in {"BOX_RANGE", "AT_WALL_CEILING"} or nearest_wall_price is not None:
        be_r = max(be_r, 1.5)

    half_risk_trigger = _fmt_px(ep + sign * (half_risk_r * unit_r_px))
    half_risk_sl = _fmt_px(ep + sign * (half_risk_sl_r * unit_r_px))
    be_dist = max(be_r * unit_r_px, be_atr * atr_val)
    be_trigger = _fmt_px(ep + sign * be_dist)
    be_sl = _fmt_px(ep * (1.0 + sign * (float(fee_buffer_bps) / 10000.0)))
    trim_price = _fmt_px(ep + sign * (tp1_r * unit_r_px))

    wall_price: float | None = None
    wall_inner_cap: float | None = None
    wall_clamped_trim = False
    if nearest_wall_price is not None and float(nearest_wall_price) > 0:
        wall_price = _fmt_px(float(nearest_wall_price))
        eff_buf = (
            max(0.0, float(wall_buffer_px))
            if wall_buffer_px is not None
            else max(0.30 * atr_val, ep * 0.0020)
        )
        raw_inner_cap = float(nearest_wall_price) - sign * eff_buf
        wall_inner_cap = _fmt_px(raw_inner_cap)
        # 仅当 wall_inner_cap 位于 >= 1.5R 时才钳位 trim_price，绝不压低 BE < 1.5R
        if sign * (raw_inner_cap - ep) >= 1.5 * unit_r_px and sign * (trim_price - wall_inner_cap) > 0:
            trim_price = wall_inner_cap
            wall_clamped_trim = True

    warnings: list[str] = []
    if is_gold and sl_dist_pct < 1.0:
        warnings.append(
            f"GOLD_TIGHT_SL: {sym} 初始止损宽度 {sl_dist_pct:.2f}% < 1.00% 硬底线（易受 22% 摩擦损耗与 44% 扫洗）。"
        )
    if atr_val <= 0:
        warnings.append("atr_1h <= 0，Chandelier 追踪将在运行时通过 1h K 线缓存补齐 ATR。")

    return {
        "policy_version": "m2_champ_v1",
        "guard_key": f"be_{sym}_{pos_side}",
        "symbol": sym,
        "position_side": pos_side,
        "horizon": hz,
        "regime": regime,
        "macro_regime": mr,
        "bucket": resolved_bucket,
        "entry_price": _fmt_px(ep),
        "initial_sl": _fmt_px(sl),
        "current_sl": _fmt_px(sl),
        "unit_r_px": round(unit_r_px, 6),
        "sl_dist_pct": round(sl_dist_pct, 3),
        "atr_1h": round(atr_val, 6),
        "adx_4h": round(float(adx_4h), 2) if adx_4h is not None else None,
        "half_risk_r": half_risk_r,
        "half_risk_sl_r": half_risk_sl_r,
        "half_risk_trigger": half_risk_trigger,
        "half_risk_sl": half_risk_sl,
        "be_trigger_r": be_r,
        "be_trigger_atr": be_atr,
        "be_trigger": be_trigger,
        "be_sl": be_sl,
        "trim_price": trim_price,
        "tp1_r": tp1_r,
        "trim_ratio": trim_ratio,
        "wall_price": wall_price,
        "wall_inner_cap": wall_inner_cap,
        "wall_clamped_trim": wall_clamped_trim,
        "chandelier_k_atr": chandelier_k,
        "min_trail_cb_pct": min_trail_cb_pct,
        "min_step_atr": 0.35,
        "min_step_pct": 0.005,
        "cooldown_s": 300.0,
        "confirm_ticks": 3,
        "time_stop_hours": time_stop_hours,
        "stage": "INIT",
        "peak_price": _fmt_px(ep),
        "trough_price": _fmt_px(ep),
        "warnings": warnings,
    }


def infer_horizon_profile(
    *,
    entry_price: float,
    target_price: float | None = None,
    atr_1h: float = 0.0,
    track: str | None = None,
    is_core_slot: bool = False,
    macro_regime: str | None = None,
) -> tuple[str, dict[str, Any]]:
    """Infer explicit SHORT / MID / LONG horizon from track, macro_regime, or target-to-ATR distance."""
    trk = str(track or "").strip().upper()
    if is_core_slot or trk == "C":
        return "LONG", dict(HORIZON_PROFILES["LONG"])
    mr = str(macro_regime or "").strip().upper()
    if mr in {"BOX_RANGE", "AT_WALL_CEILING"}:
        return "SHORT", dict(HORIZON_PROFILES["SHORT"])
    if trk == "B":
        return "SHORT", dict(HORIZON_PROFILES["SHORT"])
    if entry_price > 0 and target_price and target_price > 0 and atr_1h > 0:
        tp_atr = abs(target_price - entry_price) / atr_1h
        if tp_atr >= 7.5:
            return "LONG", dict(HORIZON_PROFILES["LONG"])
        if tp_atr >= 3.8:
            return "MID", dict(HORIZON_PROFILES["MID"])
        return "SHORT", dict(HORIZON_PROFILES["SHORT"])
    return "MID", dict(HORIZON_PROFILES["MID"])


def get_symbol_bucket(
    symbol: str,
    taxonomy: dict[str, Any] | None = None,
    data_dir: Path | str | None = None,
) -> tuple[str, dict[str, Any]]:
    """Resolve (bucket_name, bucket_meta) for a futures symbol."""
    tax = taxonomy if isinstance(taxonomy, dict) else load_asset_taxonomy(data_dir)
    sym = symbol.strip().upper()
    buckets = tax.get("buckets") or {}
    for bucket_name, meta in buckets.items():
        if not isinstance(meta, dict):
            continue
        syms = {str(s).strip().upper() for s in (meta.get("symbols") or [])}
        if sym in syms:
            return str(bucket_name), dict(meta)
    default_name = str(tax.get("default_bucket") or "CRYPTO_ALT")
    default_meta = buckets.get(default_name) or DEFAULT_ASSET_TAXONOMY["buckets"]["CRYPTO_ALT"]
    return default_name, dict(default_meta)


def compute_position_risk_usdt(
    entry_price: float,
    stop_price: float,
    quantity: float,
    side: str,
    is_new_maker: bool = False,
    maker_fee: float = 0.0002,
    taker_fee: float = 0.0005,
    slip_bps: float = 10.0,
) -> float:
    """Single source-of-truth risk formula shared by planner, cockpit, and pulse.

    - New GTX entry: |E - SL|*Q + Q*E*maker_fee + Q*SL*(taker_fee + slip_bps/10000)
    - Live position:  |E - SL|*Q + Q*SL*(taker_fee + slip_bps/10000)
    - Profit-locked stop beyond fees/slippage returns 0.0.
    """
    ep = float(entry_price or 0.0)
    sp = float(stop_price or 0.0)
    qty = abs(float(quantity or 0.0))
    if ep <= 0 or sp <= 0 or qty <= 0:
        return 0.0
    sd = str(side or "").strip().upper()
    is_long = sd in {"BUY", "LONG"}
    directional_loss = (ep - sp) * qty if is_long else (sp - ep) * qty
    open_fee = (qty * ep * float(maker_fee)) if is_new_maker else 0.0
    close_cost = qty * sp * (float(taker_fee) + float(slip_bps) / 10000.0)
    net_risk = directional_loss + open_fee + close_cost
    return round(max(0.0, net_risk), 6)


def compute_live_net_rr(
    entry_price: float,
    stop_price: float,
    tp1_price: float,
    tp2_price: float | None,
    direction: str,
    *,
    tp1_weight: float = 0.35,
    funding_rate: float | None = None,
    expected_hold_hours: float = 24.0,
    spread_bps: float | None = None,
    maker_fee: float = 0.0002,
    taker_fee: float = 0.0005,
    default_slip_bps: float = 10.0,
) -> dict[str, float]:
    """Compute realistic asymmetric Net RR (Maker entry, Taker SL + slippage, funding carry)."""
    if entry_price <= 0 or stop_price <= 0 or tp1_price <= 0:
        return {
            "gross_rr": 0.0,
            "net_rr": 0.0,
            "fee_drag_pct": 100.0,
            "funding_drag_pct": 0.0,
            "slip_bps": default_slip_bps,
        }

    is_long = str(direction or "").strip().upper() in {"LONG", "BUY"}
    sl_dist = (entry_price - stop_price) if is_long else (stop_price - entry_price)
    tp1_dist = (tp1_price - entry_price) if is_long else (entry_price - tp1_price)
    eff_tp2 = tp2_price if (tp2_price is not None and tp2_price > 0) else tp1_price
    tp2_dist = (eff_tp2 - entry_price) if is_long else (entry_price - eff_tp2)
    if sl_dist <= 0 or tp1_dist <= 0:
        return {
            "gross_rr": 0.0,
            "net_rr": 0.0,
            "fee_drag_pct": 100.0,
            "funding_drag_pct": 0.0,
            "slip_bps": default_slip_bps,
        }

    eff_slip_bps = max(
        default_slip_bps,
        (float(spread_bps) * 1.5) if (spread_bps and spread_bps > 0) else default_slip_bps,
    )
    slip_rate = eff_slip_bps / 10000.0

    dir_sign = 1.0 if is_long else -1.0
    fr = float(funding_rate or 0.0)
    periods = max(1, math.ceil(max(1.0, float(expected_hold_hours)) / 8.0))
    adverse_fund_rate = max(0.0, dir_sign * fr * periods)
    fund_cost_unit = entry_price * adverse_fund_rate

    risk_unit_no_fund = compute_position_risk_usdt(
        entry_price=entry_price,
        stop_price=stop_price,
        quantity=1.0,
        side="BUY" if is_long else "SELL",
        is_new_maker=True,
        maker_fee=maker_fee,
        taker_fee=taker_fee,
        slip_bps=eff_slip_bps,
    )
    risk_unit_net = risk_unit_no_fund + fund_cost_unit

    w1 = min(1.0, max(0.0, float(tp1_weight)))
    gross_reward_unit = w1 * tp1_dist + (1.0 - w1) * max(tp1_dist, tp2_dist)
    exit_fee_unit = entry_price * (maker_fee + taker_fee + 0.5 * slip_rate)
    net_reward_unit = gross_reward_unit - exit_fee_unit - fund_cost_unit

    gross_rr = gross_reward_unit / sl_dist
    net_rr = (net_reward_unit / risk_unit_net) if risk_unit_net > 0 else 0.0
    fee_only_unit = entry_price * maker_fee + stop_price * (taker_fee + slip_rate)
    fee_drag_pct = (fee_only_unit / risk_unit_net * 100.0) if risk_unit_net > 0 else 100.0
    funding_drag_pct = (fund_cost_unit / risk_unit_net * 100.0) if risk_unit_net > 0 else 0.0

    return {
        "gross_rr": round(gross_rr, 2),
        "net_rr": round(net_rr, 2),
        "fee_drag_pct": round(fee_drag_pct, 1),
        "funding_drag_pct": round(funding_drag_pct, 1),
        "slip_bps": round(eff_slip_bps, 1),
    }


def calc_zero_risk_pyramid_qty(
    base_qty: float,
    base_entry: float,
    new_sl: float,
    add_entry: float,
    side: str,
    avail_margin: float,
    risk_equity: float,
    leverage: int,
    mark_price: float | None = None,
    is_gold: bool = False,
    liq_price: float | None = None,
    maker_fee: float = 0.0002,
    taker_fee: float = 0.0005,
    slip_bps: float = 10.0,
    step_size: float | None = None,
    min_qty: float = 0.0,
    min_notional: float = 5.0,
    max_add_ratio: float = 0.6,
) -> dict[str, Any]:
    """Calculate max zero-principal-risk pyramiding qty using locked house money.

    Enforces triple safety checks:
    1) Locked profit cushion >= add leg stop-loss + fees + slippage;
    2) Available margin & combined notional <= 10x RiskEquity (8x for Gold);
    3) Combined estimated liquidation price stays safely outside new_sl (>= 1.5% buffer).
    """
    bq = abs(float(base_qty or 0.0))
    be = float(base_entry or 0.0)
    sl = float(new_sl or 0.0)
    ae = float(add_entry or 0.0)
    avail = max(0.0, float(avail_margin or 0.0))
    req_eq = max(0.0, float(risk_equity or 0.0))
    lev = max(1, int(leverage or 1))
    mp = float(mark_price) if (mark_price is not None and float(mark_price) > 0) else ae
    sd = str(side or "").strip().upper()
    is_long = sd in {"BUY", "LONG"}

    def _reject(reason: str) -> dict[str, Any]:
        return {
            "ok": False,
            "reason": reason,
            "max_add_qty": 0.0,
            "add_notional_usdt": 0.0,
            "combined_notional_usdt": round(bq * mp, 4),
            "combined_notional_mult": round((bq * mp / req_eq), 2) if req_eq > 0 else 0.0,
            "house_money_usdt": 0.0,
            "add_risk_usdt": 0.0,
            "net_principal_risk_usdt": 0.0,
            "required_margin_usdt": 0.0,
            "est_combined_liq": liq_price,
            "limiting_factor": "rejected",
        }

    if bq <= 0 or be <= 0 or sl <= 0 or ae <= 0 or req_eq <= 0:
        return _reject("滚仓参数无效（底仓数量/入场价/新止损/加仓价/净值必须大于 0）。")

    if is_long:
        if sl <= be:
            return _reject(f"做多滚仓要求统一新止损 {sl} 严格高于底仓均价 {be}（须先锁定利润垫）。")
        if ae <= sl:
            return _reject(f"做多滚仓加仓价 {ae} 必须高于统一新止损 {sl}。")
    else:
        if sl >= be:
            return _reject(f"做空滚仓要求统一新止损 {sl} 严格低于底仓均价 {be}（须先锁定利润垫）。")
        if ae >= sl:
            return _reject(f"做空滚仓加仓价 {ae} 必须低于统一新止损 {sl}。")

    close_cost_rate = float(taker_fee) + float(slip_bps) / 10000.0
    locked_profit_gross = bq * abs(sl - be)
    base_close_cost = bq * sl * close_cost_rate
    house_money = locked_profit_gross - base_close_cost
    if house_money <= 0:
        return _reject(f"底仓锁定利润垫不足以覆盖平仓费用与滑点（净利润垫 {house_money:.4f}U <= 0）。")

    unit_add_risk = abs(ae - sl) + ae * float(maker_fee) + sl * close_cost_rate
    if unit_add_risk <= 0:
        return _reject("单位加仓风险计算异常。")

    q_risk_cap = house_money / unit_add_risk
    q_ratio_cap = bq * float(max_add_ratio)
    q_margin_cap = (avail * 0.85 * lev) / ae if avail > 0 else 0.0

    max_mult = 8.0 if is_gold else 10.0
    max_combined_notional = req_eq * max_mult
    base_notional = bq * mp
    rem_notional = max(0.0, max_combined_notional - base_notional)
    q_notional_cap = rem_notional / ae

    caps = [
        ("house_money", q_risk_cap),
        ("max_add_ratio", q_ratio_cap),
        ("avail_margin", q_margin_cap),
        ("combined_notional_cap", q_notional_cap),
    ]
    limiting_factor, raw_q = min(caps, key=lambda x: x[1])
    if raw_q <= 0:
        return _reject(f"滚仓受限于 {limiting_factor}，可加数量为 0。")

    eff_q = _quantize_step(raw_q, step_size, ROUND_FLOOR) if (step_size and step_size > 0) else round(raw_q, 6)
    if eff_q <= 0 or (min_qty > 0 and eff_q < min_qty):
        return _reject(f"可滚仓数量 {eff_q} 低于最小下单量 {min_qty}（瓶颈: {limiting_factor}）。")
    if eff_q * ae < min_notional:
        return _reject(
            f"可滚仓名义价值 {eff_q * ae:.2f}U 低于交易所最低 {min_notional:.2f}U（瓶颈: {limiting_factor}）。"
        )

    combined_qty = bq + eff_q
    combined_avg = (bq * be + eff_q * ae) / combined_qty
    combined_notional = bq * mp + eff_q * ae
    mmr = 0.004
    cushion = max(req_eq, (combined_notional / lev))
    if is_long:
        est_liq = max(0.0, combined_avg - (cushion - combined_notional * mmr) / combined_qty)
        if liq_price is not None and liq_price > 0:
            est_liq = max(est_liq, float(liq_price))
        if est_liq >= sl * 0.985:
            return _reject(
                f"合并预估强平价 {est_liq:.4f} 距新止损 {sl} 缓冲不足 1.5%，存在跳空穿仓风险。"
            )
    else:
        est_liq = combined_avg + (cushion - combined_notional * mmr) / combined_qty
        if liq_price is not None and liq_price > 0:
            est_liq = min(est_liq, float(liq_price))
        if est_liq <= sl * 1.015:
            return _reject(
                f"合并预估强平价 {est_liq:.4f} 距新止损 {sl} 缓冲不足 1.5%，存在跳空穿仓风险。"
            )

    add_risk = eff_q * unit_add_risk
    net_principal_risk = max(0.0, add_risk - house_money)
    req_margin = (eff_q * ae) / lev

    return {
        "ok": True,
        "reason": "OK",
        "max_add_qty": eff_q,
        "add_notional_usdt": round(eff_q * ae, 4),
        "combined_notional_usdt": round(combined_notional, 4),
        "combined_notional_mult": round(combined_notional / req_eq, 2),
        "house_money_usdt": round(house_money, 4),
        "add_risk_usdt": round(add_risk, 4),
        "net_principal_risk_usdt": round(net_principal_risk, 4),
        "required_margin_usdt": round(req_margin, 4),
        "est_combined_liq": round(est_liq, 6),
        "limiting_factor": limiting_factor,
    }


def _parse_exchange_info_rules(
    info: dict[str, Any],
) -> dict[str, tuple[float | None, float | None, float, float]]:
    parsed: dict[str, tuple[float | None, float | None, float, float]] = {}
    for row in info.get("symbols", []):
        row_sym = str(row.get("symbol", "")).upper()
        if not row_sym:
            continue
        tick_size: float | None = None
        step_size: float | None = None
        min_qty = 0.0
        min_notional = 5.0
        for f in row.get("filters", []):
            ftype = str(f.get("filterType", "")).upper()
            if ftype == "PRICE_FILTER":
                ts = float(f.get("tickSize") or 0)
                if ts > 0:
                    tick_size = ts
            elif ftype == "LOT_SIZE":
                ss = float(f.get("stepSize") or 0)
                if ss > 0:
                    step_size = ss
                mq = float(f.get("minQty") or 0)
                if mq > 0:
                    min_qty = mq
            elif ftype in {"MIN_NOTIONAL", "NOTIONAL"}:
                mn = float(f.get("notional") or f.get("minNotional") or 0)
                if mn > 0:
                    min_notional = mn
        parsed[row_sym] = (tick_size, step_size, min_qty, min_notional)
    return parsed


class SymbolRulesCache:
    """Unified memory + 6h disk cache for Binance Futures exchangeInfo rules."""

    def __init__(self, data_dir: Path | str) -> None:
        self.data_dir = Path(data_dir)
        self.cache_path = self.data_dir / "futures_symbol_rules_cache.json"
        self._cache_key = str(self.cache_path.resolve())

    def _load_from_disk(self) -> dict[str, tuple[float | None, float | None, float, float]] | None:
        try:
            if (
                self.cache_path.exists()
                and (time.time() - self.cache_path.stat().st_mtime) < _SYMBOL_RULES_TTL_SECONDS
            ):
                raw_cache = json.loads(self.cache_path.read_text(encoding="utf-8"))
                sym_map = raw_cache.get("symbols") if isinstance(raw_cache, dict) else None
                if isinstance(sym_map, dict):
                    out: dict[str, tuple[float | None, float | None, float, float]] = {}
                    for k, vals in sym_map.items():
                        if isinstance(vals, list) and len(vals) == 4:
                            out[str(k).upper()] = (
                                float(vals[0]) if vals[0] is not None else None,
                                float(vals[1]) if vals[1] is not None else None,
                                float(vals[2] or 0.0),
                                float(vals[3] or 5.0),
                            )
                    return out
        except Exception:
            pass
        return None

    def get_rules(
        self,
        client: BinanceClient,
        symbol: str,
        *,
        strict: bool = False,
    ) -> tuple[float | None, float | None, float, float]:
        sym = symbol.strip().upper()
        now = time.time()
        with _SYMBOL_RULES_LOCK:
            mem = _SYMBOL_RULES_MEM_CACHE.get(self._cache_key)
            if mem is not None and (now - mem[0]) < _SYMBOL_RULES_TTL_SECONDS and sym in mem[1]:
                return mem[1][sym]

        disk_map = self._load_from_disk()
        if disk_map is not None:
            with _SYMBOL_RULES_LOCK:
                _SYMBOL_RULES_MEM_CACHE[self._cache_key] = (now, disk_map)
            if sym in disk_map:
                return disk_map[sym]

        try:
            info = client.get_futures_exchange_info()
            parsed = _parse_exchange_info_rules(info)
            if parsed:
                with _SYMBOL_RULES_LOCK:
                    _SYMBOL_RULES_MEM_CACHE[self._cache_key] = (time.time(), parsed)
                try:
                    _write_json_atomic(
                        self.cache_path,
                        {"symbols": {k: list(v) for k, v in parsed.items()}},
                    )
                except Exception:
                    pass
                if sym in parsed:
                    return parsed[sym]
        except Exception:
            if strict:
                raise
        if strict:
            raise ValueError(f"在 U本位合约 exchangeInfo 中未找到交易对: {sym}")
        return None, None, 0.0, 5.0


def _quantize_step(value: float, step: float, rounding: str) -> float:
    if step <= 0:
        return value
    d_val = Decimal(str(value))
    d_step = Decimal(str(step))
    steps = (d_val / d_step).to_integral_value(rounding=rounding)
    return float(steps * d_step)


class PositionSizer:
    """Calculates exchange-compliant futures position sizes, leverage, and fee drag."""

    def __init__(self, client: BinanceClient, settings: Settings) -> None:
        self.client = client
        self.settings = settings
        self._rules_cache = SymbolRulesCache(settings.data_dir)

    def get_symbol_filters(self, symbol: str) -> dict[str, float]:
        sym = symbol.upper()
        tick_size, step_size, min_qty, min_notional = self._rules_cache.get_rules(
            self.client, sym, strict=True
        )
        return {
            "tick_size": float(tick_size if tick_size is not None else 0.01),
            "step_size": float(step_size if step_size is not None else 0.001),
            "min_qty": float(min_qty if min_qty > 0 else 0.001),
            "min_notional": float(min_notional if min_notional > 0 else 5.0),
        }

    def _resolve_equity_usdt(self) -> tuple[float, list[str]]:
        warnings: list[str] = []
        if self.settings.has_credentials:
            try:
                acct = self.client.get_futures_account()
                margin_bal = float(acct.get("totalMarginBalance", 0.0) or 0.0)
                wallet_bal = float(acct.get("totalWalletBalance", 0.0) or 0.0)
                bal = min(wallet_bal, margin_bal) if (wallet_bal > 0 and margin_bal > 0) else (margin_bal or wallet_bal)
                if bal > 0:
                    return bal, warnings
            except Exception:
                pass
        latest = SnapshotService(self.client, self.settings).load_latest_snapshot()
        if latest and latest.total_equity_usdt > 0:
            snap_fresh = False
            ts_raw = str(getattr(latest, "timestamp_utc", "") or "").strip()
            if ts_raw:
                try:
                    snap_dt = datetime.fromisoformat(ts_raw.replace("Z", "+00:00"))
                    if snap_dt.tzinfo is None:
                        snap_dt = snap_dt.replace(tzinfo=timezone.utc)
                    age = datetime.now(timezone.utc) - snap_dt
                    if age <= timedelta(hours=24):
                        snap_fresh = True
                except Exception:
                    snap_fresh = False
            if snap_fresh:
                return latest.total_equity_usdt, warnings
            warnings.append("本地 latest_snapshot.json 已超过 24 小时或时间戳无效，不采信过期净值。")
        warnings.append("未能读取实时合约净值，按默认参考净值 20.0 USDT 估算。")
        return 20.0, warnings

    def _resolve_account_margin_mode(self, symbol: str) -> Literal["cross", "isolated"]:
        if not self.settings.has_credentials:
            return "isolated"
        try:
            acct = self.client.get_futures_account()
        except Exception:
            return "isolated"
        if acct.get("multiAssetsMargin"):
            return "cross"
        sym = symbol.upper()
        for row in acct.get("positions", []):
            if str(row.get("symbol", "")).upper() == sym:
                return "isolated" if bool(row.get("isolated")) else "cross"
        return "isolated"

    def calculate_futures_sizing(
        self,
        symbol: str,
        side: Literal["BUY", "SELL"],
        stop_price: float,
        entry_price: float | None = None,
        take_profit_price: float | None = None,
        risk_usdt: float | None = None,
        equity_usdt: float | None = None,
        max_leverage: int | None = None,
        leverage: int | None = None,
        margin_usdt: float | None = None,
        margin_mode: Literal["auto", "cross", "isolated"] = "auto",
    ) -> SizingReport:
        sym = symbol.upper()
        side_up = side.upper()
        if side_up not in {"BUY", "SELL"}:
            raise ValueError("side 必须是 BUY 或 SELL。")

        filters = self.get_symbol_filters(sym)
        tick_size = filters["tick_size"]
        step_size = filters["step_size"]
        min_qty = filters["min_qty"]
        min_notional = filters["min_notional"]

        warnings: list[str] = []
        if equity_usdt is None:
            equity_usdt, eq_warn = self._resolve_equity_usdt()
            warnings.extend(eq_warn)

        if entry_price is None or entry_price <= 0:
            ticker = self.client.get_futures_ticker_24hr(sym)
            entry_price = float(ticker["lastPrice"])

        if side_up == "BUY" and stop_price >= entry_price:
            raise ValueError(f"做多止损价 ({stop_price}) 必须低于入场价 ({entry_price})。")
        if side_up == "SELL" and stop_price <= entry_price:
            raise ValueError(f"做空止损价 ({stop_price}) 必须高于入场价 ({entry_price})。")

        stop_diff = abs(entry_price - stop_price)
        stop_dist_pct = stop_diff / entry_price * 100.0

        if margin_usdt is not None:
            if margin_usdt <= 0:
                raise ValueError("投入保证金必须大于 0。")
            rec_lev = max(1, min(125, int(leverage or 5)))
            raw_qty = (margin_usdt * rec_lev) / entry_price
            target_risk_ref = raw_qty * stop_diff
        else:
            if risk_usdt is None:
                profile = BrainStore(self.settings).load_profile()
                risk_usdt = round(equity_usdt * (profile.default_risk_pct / 100.0), 4)
            target_risk_ref = risk_usdt
            raw_qty = risk_usdt / stop_diff

        qty = _quantize_step(raw_qty, step_size, ROUND_FLOOR)

        min_notional_forced = False
        min_valid_qty = max(
            min_qty,
            _quantize_step(min_notional / entry_price, step_size, ROUND_CEILING),
        )
        if qty < min_valid_qty or qty * entry_price < min_notional:
            qty = min_valid_qty
            min_notional_forced = True

        notional = qty * entry_price
        effective_risk = qty * stop_diff
        if risk_usdt is None:
            risk_usdt = effective_risk

        if min_notional_forced:
            warnings.append(
                f"{sym} 受交易所最小下单额 ({min_notional} USDT) 或最小数量 ({min_qty}) 限制，"
                f"最低可开名义价值 {notional:.2f} USDT，对应实际止损亏损约 {effective_risk:.2f} USDT"
                f"（目标参考 {target_risk_ref:.2f} USDT）。"
            )

        if margin_usdt is None:
            if leverage is not None:
                rec_lev = max(1, min(125, int(leverage)))
            else:
                lev_cap = max_leverage or self.settings.max_futures_leverage
                if self.settings.default_futures_leverage is not None:
                    rec_lev = max(1, min(lev_cap, int(self.settings.default_futures_leverage)))
                elif equity_usdt > 0:
                    needed_lev = math.ceil(notional / max(equity_usdt * 0.80, 1e-6))
                    rec_lev = max(1, min(lev_cap, needed_lev))
                else:
                    rec_lev = 1

        required_margin = notional / rec_lev if rec_lev > 0 else notional
        if required_margin > equity_usdt:
            warnings.append(
                f"在 {rec_lev}x 杠杆下，所需保证金 {required_margin:.2f} USDT 超过当前净值 {equity_usdt:.2f} USDT。"
            )

        resolved_mode: Literal["cross", "isolated"] = (
            self._resolve_account_margin_mode(sym) if margin_mode == "auto" else margin_mode
        )
        mmr = 0.004
        wallet_cushion = max(equity_usdt, required_margin)

        if side_up == "BUY":
            iso_liq = max(0.0, entry_price * (1.0 - (1.0 / rec_lev) + mmr)) if rec_lev > 1 else 0.0
            cross_liq = max(0.0, entry_price - (wallet_cushion - notional * mmr) / qty) if qty > 0 else 0.0
            est_liq = cross_liq if resolved_mode == "cross" else iso_liq
            if resolved_mode == "isolated" and rec_lev > 1 and iso_liq >= stop_price:
                warnings.append(
                    f"高危：{rec_lev}x 逐仓预估强平价 ({iso_liq:.4f}) 会早于止损价 ({stop_price}) 触发，请降低杠杆或收紧止损。"
                )
            elif resolved_mode == "cross" and cross_liq >= stop_price:
                warnings.append(
                    f"高危：全仓预估强平价 ({cross_liq:.4f}) 会早于止损价 ({stop_price}) 触发，请减小仓位！"
                )
        else:
            iso_liq = entry_price * (1.0 + (1.0 / rec_lev) - mmr)
            cross_liq = (entry_price + (wallet_cushion - notional * mmr) / qty) if qty > 0 else 0.0
            est_liq = cross_liq if resolved_mode == "cross" else iso_liq
            if resolved_mode == "isolated" and rec_lev > 1 and iso_liq <= stop_price:
                warnings.append(
                    f"高危：{rec_lev}x 逐仓预估强平价 ({iso_liq:.4f}) 会早于止损价 ({stop_price}) 触发，请降低杠杆或收紧止损。"
                )
            elif resolved_mode == "cross" and cross_liq <= stop_price:
                warnings.append(
                    f"高危：全仓预估强平价 ({cross_liq:.4f}) 会早于止损价 ({stop_price}) 触发，请减小仓位！"
                )

        if resolved_mode == "isolated" and rec_lev > 1 and (100.0 / rec_lev) <= stop_dist_pct * 1.3:
            warnings.append(
                f"{rec_lev}x 逐仓杠杆的约 {100.0 / rec_lev:.1f}% 爆仓缓冲接近当前止损距离 {stop_dist_pct:.2f}%，"
                "务必挂交易所硬止损且注意插针风险。"
            )

        maker_fee = notional * MAKER_ROUNDTRIP_RATE
        taker_fee = notional * TAKER_ROUNDTRIP_RATE
        maker_fee_pct = (maker_fee / effective_risk * 100.0) if effective_risk > 0 else 0.0
        taker_fee_pct = (taker_fee / effective_risk * 100.0) if effective_risk > 0 else 0.0

        if taker_fee_pct >= 15.0:
            warnings.append(
                f"市价双边手续费占止损风险的 {taker_fee_pct:.1f}%，强烈建议优先使用限价 Maker 挂单。"
            )

        exp_loss_maker = effective_risk + maker_fee
        exp_loss_taker = effective_risk + taker_fee
        exp_loss_roi = (exp_loss_maker / required_margin * 100.0) if required_margin > 0 else None
        risk_pct_of_equity = round((exp_loss_maker / equity_usdt) * 100.0, 1) if equity_usdt > 0 else None

        gross_rr: float | None = None
        net_rr_maker: float | None = None
        net_rr_taker: float | None = None
        exp_profit_gross: float | None = None
        exp_profit_maker: float | None = None
        exp_profit_taker: float | None = None
        exp_profit_roi: float | None = None

        if take_profit_price is not None and take_profit_price > 0:
            if side_up == "BUY" and take_profit_price <= entry_price:
                raise ValueError(f"做多止盈价 ({take_profit_price}) 必须高于入场价 ({entry_price})。")
            if side_up == "SELL" and take_profit_price >= entry_price:
                raise ValueError(f"做空止盈价 ({take_profit_price}) 必须低于入场价 ({entry_price})。")
            reward = abs(take_profit_price - entry_price) * qty
            exp_profit_gross = round(reward, 4)
            exp_profit_maker = round(reward - maker_fee, 4)
            exp_profit_taker = round(reward - taker_fee, 4)
            if required_margin > 0:
                exp_profit_roi = round((reward - maker_fee) / required_margin * 100.0, 1)
            if effective_risk > 0:
                gross_rr = round(reward / effective_risk, 2)
                net_rr_maker = round((reward - maker_fee) / (effective_risk + maker_fee), 2)
                net_rr_taker = round((reward - taker_fee) / (effective_risk + taker_fee), 2)

        return SizingReport(
            symbol=sym,
            side=side_up,  # type: ignore[arg-type]
            equity_usdt=round(equity_usdt, 4),
            risk_usdt=round(risk_usdt, 4),
            entry_price=entry_price,
            stop_price=stop_price,
            take_profit_price=take_profit_price,
            stop_distance_pct=round(stop_dist_pct, 2),
            step_size=step_size,
            tick_size=tick_size,
            min_qty=min_qty,
            min_notional_usdt=min_notional,
            quantity=qty,
            notional_usdt=round(notional, 4),
            min_notional_forced=min_notional_forced,
            effective_risk_usdt=round(effective_risk, 4),
            recommended_leverage=rec_lev,
            required_margin_usdt=round(required_margin, 4),
            maker_fee_roundtrip_usdt=round(maker_fee, 4),
            taker_fee_roundtrip_usdt=round(taker_fee, 4),
            maker_fee_pct_of_risk=round(maker_fee_pct, 1),
            taker_fee_pct_of_risk=round(taker_fee_pct, 1),
            gross_rr=gross_rr,
            net_rr_maker=net_rr_maker,
            net_rr_taker=net_rr_taker,
            expected_profit_gross_usdt=exp_profit_gross,
            expected_profit_net_maker_usdt=exp_profit_maker,
            expected_profit_net_taker_usdt=exp_profit_taker,
            expected_loss_net_maker_usdt=round(exp_loss_maker, 4),
            expected_loss_net_taker_usdt=round(exp_loss_taker, 4),
            expected_profit_roi_pct=exp_profit_roi,
            expected_loss_roi_pct=round(exp_loss_roi, 1) if exp_loss_roi is not None else None,
            margin_mode=resolved_mode,
            est_liquidation_price=round(est_liq, 6),
            est_isolated_liquidation_price=round(iso_liq, 6),
            risk_pct_of_equity=risk_pct_of_equity,
            warnings=warnings,
        )
