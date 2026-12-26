from __future__ import annotations

import json
import math
from pathlib import Path
from statistics import median
from typing import Any

from .analytics import utc_now_iso
from .client import BinanceApiError, BinanceClient
from .config import Settings
from .models import MarketScanResult, ScannerTicker

DEFAULT_ASSET_TAXONOMY: dict[str, Any] = {
    "version": 1,
    "default_bucket": "CRYPTO_ALT",
    "buckets": {
        "CRYPTO_MAJOR": {
            "benchmark": "BTCUSDT",
            "session": "24_7",
            "max_unbe_same_dir": 1,
            "min_trail_cb_pct": 2.0,
            "symbols": [
                "BTCUSDT",
                "ETHUSDT",
                "SOLUSDT",
                "BNBUSDT",
                "XRPUSDT",
                "LTCUSDT",
                "LINKUSDT",
                "AVAXUSDT",
                "DOGEUSDT",
                "ADAUSDT",
                "SUIUSDT",
                "ZECUSDT",
                "BCHUSDT",
                "AAVEUSDT",
                "UNIUSDT",
            ],
        },
        "CRYPTO_ALT": {
            "benchmark": "BTCUSDT",
            "session": "24_7",
            "max_unbe_same_dir": 1,
            "min_trail_cb_pct": 2.5,
            "symbols": [],
        },
        "SEMI_AI": {
            "benchmark": "US_EQUITY_BASKET",
            "session": "US_EQUITY",
            "max_unbe_same_dir": 1,
            "min_trail_cb_pct": 3.0,
            "symbols": [
                "NVDAUSDT",
                "AMDUSDT",
                "MUUSDT",
                "MRVLUSDT",
                "AVGOUSDT",
                "INTCUSDT",
                "TSMUSDT",
                "ARMUSDT",
                "SKHYNIXUSDT",
                "QCOMUSDT",
            ],
        },
        "US_MEGA_TECH": {
            "benchmark": "US_EQUITY_BASKET",
            "session": "US_EQUITY",
            "max_unbe_same_dir": 1,
            "min_trail_cb_pct": 3.0,
            "symbols": [
                "METAUSDT",
                "ANTUSDT",
                "AAPLUSDT",
                "MSFTUSDT",
                "GOOGLUSDT",
                "AMZNUSDT",
                "TSLAUSDT",
                "PLTRUSDT",
                "COINUSDT",
                "NFLXUSDT",
                "SNDKUSDT",
                "MSTRUSDT",
            ],
        },
        "CN_HK_AI": {
            "benchmark": "CN_HK_AI_BASKET",
            "session": "HK_EQUITY",
            "max_unbe_same_dir": 1,
            "min_trail_cb_pct": 2.8,
            "symbols": [
                "ZHIPUUSDT",
                "MINIMAXUSDT",
                "BABAUSDT",
                "TENCENTUSDT",
                "BIDUUSDT",
                "JDUSDT",
            ],
        },
        "GOLD_MACRO": {
            "benchmark": "XAUUSDT",
            "session": "GOLD_24H",
            "max_unbe_same_dir": 1,
            "min_trail_cb_pct": 0.8,
            "symbols": [
                "XAUUSDT",
                "XAUUSDC",
                "PAXGUSDT",
                "XAUTUSDT",
            ],
        },
    },
}


def _f(val: Any, default: float = 0.0) -> float:
    try:
        if val is None or val == "":
            return default
        return float(val)
    except (TypeError, ValueError):
        return default


def load_taxonomy_safe(data_dir: Path | None = None) -> dict[str, Any]:
    """Load asset_taxonomy.json via sizing contract with graceful local/fallback read."""
    try:
        from . import sizing as _sizing

        loader = getattr(_sizing, "load_asset_taxonomy", None)
        if callable(loader):
            loaded = loader(data_dir)
            if isinstance(loaded, dict) and isinstance(loaded.get("buckets"), dict):
                return loaded
    except Exception:
        pass

    if data_dir is not None:
        tax_path = Path(data_dir) / "asset_taxonomy.json"
        if tax_path.exists():
            try:
                raw = json.loads(tax_path.read_text(encoding="utf-8"))
                if isinstance(raw, dict) and isinstance(raw.get("buckets"), dict):
                    return raw
            except Exception:
                pass
    return DEFAULT_ASSET_TAXONOMY


def classify_symbol(
    symbol: str,
    taxonomy: dict[str, Any] | None = None,
    data_dir: Path | None = None,
) -> tuple[str, dict[str, Any]]:
    """Return (bucket_name, bucket_meta) for a symbol with graceful fallback."""
    sym = symbol.strip().upper()
    if taxonomy is None:
        try:
            from . import sizing as _sizing

            getter = getattr(_sizing, "get_symbol_bucket", None)
            if callable(getter):
                res = getter(sym)
                if isinstance(res, tuple) and len(res) == 2 and isinstance(res[1], dict):
                    return str(res[0]), dict(res[1])
        except Exception:
            pass
        taxonomy = load_taxonomy_safe(data_dir)

    buckets = taxonomy.get("buckets") if isinstance(taxonomy, dict) else None
    if isinstance(buckets, dict):
        for bname, bmeta in buckets.items():
            if not isinstance(bmeta, dict):
                continue
            syms = {str(s).strip().upper() for s in (bmeta.get("symbols") or [])}
            if sym in syms:
                return str(bname), dict(bmeta)
        default_name = str(taxonomy.get("default_bucket") or "CRYPTO_ALT")
        default_meta = buckets.get(default_name)
        if isinstance(default_meta, dict):
            return default_name, dict(default_meta)

    return "CRYPTO_ALT", dict(DEFAULT_ASSET_TAXONOMY["buckets"]["CRYPTO_ALT"])


def compute_bucket_benchmarks(
    tickers: list[dict[str, Any]],
    taxonomy: dict[str, Any],
) -> dict[str, float]:
    """Compute 24h benchmark returns for crypto, US equity basket, HK/CN AI basket, and gold."""
    btc_chg = 0.0
    xau_chg = 0.0
    us_equity_chgs: list[float] = []
    hk_ai_chgs: list[float] = []

    for row in tickers:
        sym = str(row.get("symbol", "")).upper()
        if not sym.endswith("USDT") or "_" in sym:
            continue
        chg = _f(row.get("priceChangePercent"))
        qvol = _f(row.get("quoteVolume"))
        if sym == "BTCUSDT":
            btc_chg = chg
        elif sym == "XAUUSDT":
            xau_chg = chg

        bucket, _ = classify_symbol(sym, taxonomy=taxonomy)
        if bucket in {"SEMI_AI", "US_MEGA_TECH"} and qvol >= 5_000_000.0:
            us_equity_chgs.append(chg)
        elif bucket == "CN_HK_AI" and qvol >= 2_000_000.0:
            hk_ai_chgs.append(chg)

    return {
        "BTCUSDT": round(btc_chg, 2),
        "US_EQUITY_BASKET": round(float(median(us_equity_chgs)), 2) if us_equity_chgs else 0.0,
        "CN_HK_AI_BASKET": round(float(median(hk_ai_chgs)), 2) if hk_ai_chgs else 0.0,
        "XAUUSDT": round(xau_chg, 2),
    }


def compute_rs_vs_bench(
    symbol: str,
    change_24h_pct: float,
    benchmarks: dict[str, float],
    taxonomy: dict[str, Any],
) -> tuple[float, str, str]:
    """Return (rs_vs_bench_pct, bucket_name, benchmark_name) for a symbol."""
    bucket, meta = classify_symbol(symbol, taxonomy=taxonomy)
    bench_name = str(meta.get("benchmark") or "BTCUSDT")
    if bucket == "GOLD_MACRO":
        # Gold trades on its own macro/real-rate trend rather than BTC beta
        return round(change_24h_pct, 2), bucket, bench_name
    bench_chg = float(benchmarks.get(bench_name, benchmarks.get("BTCUSDT", 0.0)))
    return round(change_24h_pct - bench_chg, 2), bucket, bench_name


class MarketScanner:
    """Scans all Binance USD-M Futures USDT perpetuals for active movers, sector RS & extreme funding."""

    def __init__(self, client: BinanceClient, settings: Settings) -> None:
        self.client = client
        self.settings = settings

    def scan_with_context(
        self,
        min_quote_volume: float = 30_000_000.0,
        top_n: int = 8,
        *,
        include_session_equity: bool = True,
    ) -> tuple[MarketScanResult, dict[str, Any]]:
        """Scan futures universe and also return sector benchmarks, breadth, and per-symbol taxonomy meta."""
        tickers = self.client.get_futures_all_tickers_24hr()
        taxonomy = load_taxonomy_safe(self.settings.data_dir)
        benchmarks = compute_bucket_benchmarks(tickers, taxonomy)

        funding_map: dict[str, float] = {}
        mark_basis_bps: dict[str, float] = {}
        premium_map: dict[str, dict[str, Any]] = {}
        premium_ok = False
        try:
            prem_list = self.client.get_futures_premium_index()
            if isinstance(prem_list, list):
                premium_ok = True
                for row in prem_list:
                    sym = str(row.get("symbol", "")).upper()
                    if not sym:
                        continue
                    fr_val = _f(row.get("lastFundingRate")) if row.get("lastFundingRate") is not None else None
                    if fr_val is not None:
                        funding_map[sym] = fr_val
                    mark_px = _f(row.get("markPrice")) if row.get("markPrice") is not None else None
                    idx_px = _f(row.get("indexPrice")) if row.get("indexPrice") is not None else None
                    if mark_px is not None and mark_px <= 0:
                        mark_px = None
                    if idx_px is not None and idx_px <= 0:
                        idx_px = None
                    if mark_px is not None and idx_px is not None:
                        mark_basis_bps[sym] = round((mark_px - idx_px) / idx_px * 10000.0, 2)
                    obs_ms = int(row.get("time") or 0) or None
                    premium_map[sym] = {
                        "mark_price": mark_px,
                        "index_price": idx_px,
                        "funding_rate": fr_val,
                        "observed_ms": obs_ms,
                    }
        except (BinanceApiError, Exception):
            premium_ok = False

        btc_chg = benchmarks.get("BTCUSDT", 0.0)
        total_contracts_seen = 0
        advancers = 0
        decliners = 0

        universe: list[ScannerTicker] = []
        clean_candidates: list[ScannerTicker] = []
        equity_candidates: list[ScannerTicker] = []
        by_symbol_meta: dict[str, dict[str, Any]] = {}

        for row in tickers:
            sym = str(row.get("symbol", "")).upper()
            if not sym.endswith("USDT") or "_" in sym:
                continue
            total_contracts_seen += 1
            last_px = _f(row.get("lastPrice"))
            quote_vol = _f(row.get("quoteVolume"))
            if last_px <= 0:
                continue

            chg = _f(row.get("priceChangePercent"))
            high_px = _f(row.get("highPrice"))
            low_px = _f(row.get("lowPrice"))
            range_pct = ((high_px - low_px) / last_px * 100.0) if (high_px > low_px and last_px > 0) else abs(chg)
            range_pos_pct = ((last_px - low_px) / (high_px - low_px) * 100.0) if high_px > low_px else 50.0
            range_pos_clamped = max(0.0, min(100.0, range_pos_pct))

            rs_vs_btc = chg - btc_chg
            rs_vs_bench, bucket, bench_name = compute_rs_vs_bench(sym, chg, benchmarks, taxonomy)
            _, bucket_meta = classify_symbol(sym, taxonomy=taxonomy)
            fr = funding_map.get(sym)
            basis_bps = mark_basis_bps.get(sym)
            is_extreme_fr = fr is not None and abs(fr) >= self.settings.alert_funding_rate_abs

            raw_chg = _f(row.get("priceChangePercent")) if row.get("priceChangePercent") is not None else None
            prem_row = premium_map.get(sym) or {}
            ticker_obs_ms = int(row.get("closeTime") or 0) or None

            by_symbol_meta[sym] = {
                "symbol": sym,
                "bucket": bucket,
                "benchmark": bench_name,
                "session": str(bucket_meta.get("session") or "24_7"),
                "max_unbe_same_dir": int(bucket_meta.get("max_unbe_same_dir", 1) or 1),
                "min_trail_cb_pct": float(bucket_meta.get("min_trail_cb_pct", 2.0) or 2.0),
                "rs_vs_bench_pct": rs_vs_bench,
                "rs_vs_btc_pct": round(rs_vs_btc, 2),
                "change_24h_pct": round(chg, 2),
                "raw_change_24h_pct": round(raw_chg, 2) if raw_chg is not None else None,
                "last_trade_price": last_px,
                "mark_price": prem_row.get("mark_price"),
                "index_price": prem_row.get("index_price"),
                "high_24h": high_px if high_px > 0 else None,
                "low_24h": low_px if low_px > 0 else None,
                "range_24h_pct": round(range_pct, 2),
                "range_pos_pct": round(range_pos_clamped, 1),
                "quote_volume_24h": round(quote_vol, 2),
                "funding_rate": fr,
                "basis_bps": basis_bps,
                "ticker_observed_ms": ticker_obs_ms,
                "premium_observed_ms": prem_row.get("observed_ms"),
            }

            if quote_vol >= 20_000_000.0:
                if chg > 0.2:
                    advancers += 1
                elif chg < -0.2:
                    decliners += 1

            # Equity / HK AI session candidates may have slightly lower 24h notional than crypto majors
            is_session_equity_ok = (
                include_session_equity
                and (
                    (bucket in {"SEMI_AI", "US_MEGA_TECH"} and quote_vol >= 20_000_000.0)
                    or (bucket == "CN_HK_AI" and quote_vol >= 10_000_000.0)
                )
            )
            if quote_vol < min_quote_volume and not is_session_equity_ok:
                continue

            tags: list[str] = []
            if chg >= 5.0:
                tags.append("强势领涨")
            elif chg <= -5.0:
                tags.append("弱势领跌")
            if range_pct >= 8.0:
                tags.append("高波动")
            if quote_vol >= 300_000_000.0:
                tags.append("高成交活跃")
            if is_extreme_fr:
                tags.append("资金费率偏极端")
            if bucket in {"SEMI_AI", "US_MEGA_TECH"}:
                tags.append("美股永续")
            elif bucket == "CN_HK_AI":
                tags.append("港中AI")
            elif bucket == "GOLD_MACRO":
                tags.append("黄金宏观")

            vol_score = min(3.0, math.log10(max(quote_vol / 10_000_000.0, 1.0)))
            fr_bonus = (abs(fr) * 10000.0 * 0.4) if fr is not None else 0.0
            opp_score = abs(chg) * 0.6 + range_pct * 0.5 + vol_score * 1.5 + fr_bonus

            # Clean trend score rewards sector-adjusted RS, liquidity, and healthy trend posture
            # while applying a gentle overextension penalty near extreme 24h dead highs/lows (>92% or <8%).
            aligned_edge = ((range_pos_clamped - 50.0) / 50.0) * (1.0 if chg >= 0 else -1.0)
            overextended_pen = 0.0
            if (chg >= 0 and range_pos_clamped > 92.0) or (chg < 0 and range_pos_clamped < 8.0):
                overextended_pen = 1.2
            clean_score = (
                abs(rs_vs_bench) * 1.4
                + abs(chg) * 0.6
                + vol_score * 1.2
                + max(0.0, aligned_edge) * 2.5
                - overextended_pen
            )

            item = ScannerTicker(
                symbol=sym,
                last_price=last_px,
                change_24h_pct=round(chg, 2),
                range_24h_pct=round(range_pct, 2),
                range_pos_pct=round(range_pos_clamped, 1),
                rs_vs_btc_pct=round(rs_vs_btc, 2),
                quote_volume_24h=round(quote_vol, 2),
                funding_rate=fr,
                score=round(opp_score, 2),
                clean_score=round(clean_score, 2),
                tags=tags,
            )

            if quote_vol >= min_quote_volume:
                universe.append(item)
                if quote_vol >= 50_000_000.0 and range_pct <= 22.0 and not is_extreme_fr and sym != "BTCUSDT":
                    clean_candidates.append(item)

            if is_session_equity_ok and range_pct <= 25.0 and not is_extreme_fr:
                equity_candidates.append(item)

        clean_trends = sorted(clean_candidates, key=lambda x: x.clean_score, reverse=True)[: max(top_n, 10)]
        gainers = sorted(universe, key=lambda x: x.change_24h_pct, reverse=True)[:top_n]
        losers = sorted(universe, key=lambda x: x.change_24h_pct)[:top_n]
        extreme_funding = sorted(
            [x for x in universe if x.funding_rate is not None],
            key=lambda x: abs(x.funding_rate or 0.0),
            reverse=True,
        )[:top_n]
        top_opportunities = sorted(universe, key=lambda x: x.score, reverse=True)[:top_n]

        result = MarketScanResult(
            timestamp_utc=utc_now_iso(),
            total_contracts_seen=total_contracts_seen,
            universe_count=len(universe),
            btc_change_24h_pct=round(btc_chg, 2),
            clean_trends=clean_trends,
            gainers=gainers,
            losers=losers,
            extreme_funding=extreme_funding,
            top_opportunities=top_opportunities,
        )

        breadth_total = advancers + decliners
        breadth_up_pct = round(advancers / breadth_total * 100.0, 1) if breadth_total > 0 else 50.0
        context: dict[str, Any] = {
            "taxonomy": taxonomy,
            "benchmarks": benchmarks,
            "breadth": {
                "advancers": advancers,
                "decliners": decliners,
                "breadth_up_pct": breadth_up_pct,
            },
            "equity_candidates": sorted(equity_candidates, key=lambda x: x.clean_score, reverse=True)[:8],
            "by_symbol_meta": by_symbol_meta,
            "universe_all": universe,
            "tradable_universe_raw": list(by_symbol_meta.values()),
            "total_contracts_seen": total_contracts_seen,
            "premium_ok": premium_ok,
        }
        return result, context

    def scan(
        self,
        min_quote_volume: float = 30_000_000.0,
        top_n: int = 8,
    ) -> MarketScanResult:
        result, _ = self.scan_with_context(
            min_quote_volume=min_quote_volume,
            top_n=top_n,
            include_session_equity=False,
        )
        return result
