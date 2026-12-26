from __future__ import annotations

import json
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from .analytics import (
    attach_position_protections,
    evaluate_alerts,
    summarize_historical_levels,
    summarize_klines,
    summarize_microstructure,
    utc_now_iso,
)
from .client import AuthorizationGateError, BinanceApiError, BinanceClient
from .config import Settings
from .models import (
    AccountSnapshot,
    AlertItem,
    ApiPermissionAudit,
    EarnHolding,
    FundingBalance,
    FuturesPosition,
    IncomeSummary,
    OpenOrder,
    SpotBalance,
    SymbolMarketContext,
)

STABLECOINS = frozenset({"USDT", "USDC", "FDUSD", "BUSD", "TUSD", "USDP", "DAI"})
DEFAULT_INTERVALS = ("15m", "1h", "4h", "1d")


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
        if isinstance(val, bool):
            return int(val)
        if isinstance(val, int):
            return val
        s = str(val).strip()
        try:
            return int(s)
        except ValueError:
            return int(float(s))
    except (TypeError, ValueError):
        return default


class SnapshotService:
    """Orchestrates read-only Binance account & market snapshots and local persistence."""

    def __init__(self, client: BinanceClient, settings: Settings) -> None:
        self.client = client
        self.settings = settings
        self.data_dir = settings.data_dir
        self.snapshots_path = self.data_dir / "snapshots.jsonl"
        self.latest_snapshot_path = self.data_dir / "latest_snapshot.json"
        self.alerts_path = self.data_dir / "alerts.jsonl"

    def _ensure_data_dir(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)

    def _build_price_map(self) -> dict[str, float]:
        raw_prices = self.client.get_spot_prices()
        prices: dict[str, float] = {}
        for item in raw_prices:
            sym = str(item.get("symbol", "")).upper()
            p = _safe_float(item.get("price"))
            if sym and p > 0:
                prices[sym] = p
        return prices

    @staticmethod
    def _asset_usdt_price(asset: str, prices: dict[str, float]) -> float:
        asset_up = asset.upper()
        if asset_up in STABLECOINS:
            return 1.0
        direct = prices.get(f"{asset_up}USDT")
        if direct:
            return direct
        usdc = prices.get(f"{asset_up}USDC")
        if usdc:
            return usdc
        btc_pair = prices.get(f"{asset_up}BTC")
        btc_usdt = prices.get("BTCUSDT")
        if btc_pair and btc_usdt:
            return btc_pair * btc_usdt
        return 0.0

    def collect_market_context(
        self,
        symbol: str,
        intervals: tuple[str, ...] = DEFAULT_INTERVALS,
        kline_limit: int = 250,
        include_microstructure: bool = True,
    ) -> SymbolMarketContext:
        sym = symbol.upper()
        ctx = SymbolMarketContext(symbol=sym)

        is_futures = True
        try:
            ticker = self.client.get_futures_ticker_24hr(sym)
            ctx.last_price = _safe_float(ticker.get("lastPrice"))
            ctx.change_24h_pct = _safe_float(ticker.get("priceChangePercent"))
            ctx.quote_volume_24h = _safe_float(ticker.get("quoteVolume"))
        except BinanceApiError:
            is_futures = False
            ticker = self.client.get_spot_ticker_24hr(sym)
            ctx.last_price = _safe_float(ticker.get("lastPrice"))
            ctx.change_24h_pct = _safe_float(ticker.get("priceChangePercent"))
            ctx.quote_volume_24h = _safe_float(ticker.get("quoteVolume"))

        funding_hist: list[dict[str, Any]] | None = None
        raw_klines_by_iv: dict[str, list[list[Any]]] = {}

        def _safe_api(fn: Any, default: Any = None) -> Any:
            try:
                return fn()
            except BinanceApiError:
                return default

        with ThreadPoolExecutor(max_workers=6) as pool:
            if is_futures:
                f_prem = pool.submit(_safe_api, lambda: self.client.get_futures_premium_index(sym))
                f_oi = pool.submit(_safe_api, lambda: self.client.get_futures_open_interest(sym))
                f_lsr = pool.submit(_safe_api, lambda: self.client.get_futures_long_short_ratio(sym, period="1h", limit=1))
                f_fhist = pool.submit(_safe_api, lambda: self.client.get_futures_funding_rate_hist(sym, limit=30))
                if include_microstructure:
                    f_depth = pool.submit(_safe_api, lambda: self.client.get_futures_depth(sym, limit=20))
                    f_oihist = pool.submit(_safe_api, lambda: self.client.get_futures_oi_hist(sym, period="1h", limit=25))
                    f_top = pool.submit(_safe_api, lambda: self.client.get_futures_top_position_ratio(sym, period="1h", limit=6))
                    f_taker = pool.submit(_safe_api, lambda: self.client.get_futures_taker_ratio(sym, period="1h", limit=6))
                else:
                    f_depth = f_oihist = f_top = f_taker = None
                f_klines = {
                    iv: pool.submit(_safe_api, lambda interval=iv: self.client.get_futures_klines(sym, interval, limit=kline_limit))
                    for iv in intervals
                }
            else:
                f_prem = f_oi = f_lsr = f_fhist = None
                f_depth = f_oihist = f_top = f_taker = None
                f_klines = {
                    iv: pool.submit(_safe_api, lambda interval=iv: self.client.get_spot_klines(sym, interval, limit=kline_limit))
                    for iv in intervals
                }

            if is_futures:
                prem = f_prem.result() if f_prem else None
                if isinstance(prem, list) and prem:
                    prem = prem[0]
                if isinstance(prem, dict):
                    ctx.funding_rate = _safe_float(prem.get("lastFundingRate"))
                    ctx.next_funding_time_ms = _safe_int(prem.get("nextFundingTime")) or None

                oi = f_oi.result() if f_oi else None
                if isinstance(oi, dict):
                    oi_qty = _safe_float(oi.get("openInterest"))
                    ctx.open_interest = oi_qty
                    if ctx.last_price > 0:
                        ctx.open_interest_usdt = round(oi_qty * ctx.last_price, 2)

                lsr = f_lsr.result() if f_lsr else None
                if isinstance(lsr, list) and lsr:
                    ctx.long_short_ratio = _safe_float(lsr[0].get("longShortRatio"))

                funding_hist = f_fhist.result() if f_fhist else None

                if include_microstructure:
                    depth = f_depth.result() if f_depth else None
                    oi_hist = f_oihist.result() if f_oihist else None
                    top_ratio = f_top.result() if f_top else None
                    taker_ratio = f_taker.result() if f_taker else None
                    if any(x is not None for x in (depth, oi_hist, top_ratio, taker_ratio)):
                        ctx.microstructure = summarize_microstructure(
                            depth, oi_hist, top_ratio, taker_ratio
                        )

            for interval in intervals:
                klines = f_klines[interval].result()
                if not klines:
                    continue
                raw_klines_by_iv[interval] = klines
                summary = summarize_klines(interval, klines)
                if summary is not None:
                    ctx.timeframes[interval] = summary

        ctx.historical = summarize_historical_levels(
            raw_klines_by_iv.get("1d"),
            raw_klines_by_iv.get("4h"),
            ctx.last_price,
            funding_hist=funding_hist,
        )

        return ctx

    def _collect_permission_audit(self) -> ApiPermissionAudit:
        raw = self.client.get_api_restrictions()
        warnings: list[str] = []
        ip_restrict = bool(raw.get("ipRestrict", False))
        enable_withdrawals = bool(raw.get("enableWithdrawals", False))
        if enable_withdrawals:
            warnings.append("API 开启了提现权限（高危），建议立即关闭。")
        if not ip_restrict:
            warnings.append("API 未绑定 IP 白名单，建议绑定固定出口 IP。")
        return ApiPermissionAudit(
            ip_restrict=ip_restrict,
            enable_reading=bool(raw.get("enableReading", False)),
            enable_spot_and_margin=bool(raw.get("enableSpotAndMarginTrading", False)),
            enable_futures=bool(raw.get("enableFutures", False)),
            enable_withdrawals=enable_withdrawals,
            enable_internal_transfer=bool(raw.get("enableInternalTransfer", False)),
            warnings=warnings,
        )

    def _collect_spot(
        self, prices: dict[str, float]
    ) -> tuple[list[SpotBalance], list[OpenOrder], float]:
        account = self.client.get_spot_account()
        balances: list[SpotBalance] = []
        total_usdt = 0.0
        for row in account.get("balances", []):
            asset = str(row.get("asset", "")).upper()
            free = _safe_float(row.get("free"))
            locked = _safe_float(row.get("locked"))
            total = free + locked
            if total <= 0:
                continue
            price_usdt = self._asset_usdt_price(asset, prices)
            val_usdt = total * price_usdt
            total_usdt += val_usdt
            balances.append(
                SpotBalance(
                    asset=asset,
                    free=free,
                    locked=locked,
                    total=total,
                    price_usdt=price_usdt,
                    value_usdt=round(val_usdt, 4),
                )
            )
        balances.sort(key=lambda b: b.value_usdt, reverse=True)

        open_orders: list[OpenOrder] = []
        for row in self.client.get_spot_open_orders():
            open_orders.append(
                OpenOrder(
                    market="SPOT",
                    symbol=str(row.get("symbol", "")).upper(),
                    order_id=_safe_int(row.get("orderId")),
                    side=str(row.get("side", "")).upper(),
                    order_type=str(row.get("type", "")).upper(),
                    price=_safe_float(row.get("price")),
                    stop_price=_safe_float(row.get("stopPrice")),
                    orig_qty=_safe_float(row.get("origQty")),
                    executed_qty=_safe_float(row.get("executedQty")),
                    status=str(row.get("status", "NEW")).upper(),
                    update_time_ms=_safe_int(row.get("updateTime")),
                )
            )
        return balances, open_orders, round(total_usdt, 4)

    def _collect_futures(
        self,
        fast: bool = False,
    ) -> tuple[
        dict[str, float | None],
        list[FuturesPosition],
        list[OpenOrder],
        IncomeSummary | None,
        IncomeSummary | None,
    ]:
        now_ms = int(time.time() * 1000)
        start_7d = now_ms - 7 * 24 * 3600 * 1000
        start_24h = now_ms - 24 * 3600 * 1000

        def _safe_fut(fn: Any, default: Any = None) -> Any:
            try:
                return fn()
            except BinanceApiError:
                return default

        workers = 4 if fast else 6
        with ThreadPoolExecutor(max_workers=workers) as pool:
            f_acct = pool.submit(self.client.get_futures_account)
            f_pos = pool.submit(self.client.get_futures_positions)
            f_oo = pool.submit(self.client.get_futures_open_orders)
            f_algo = pool.submit(_safe_fut, self.client.get_futures_open_algo_orders, [])
            f_prem = (
                None
                if fast
                else pool.submit(_safe_fut, self.client.get_futures_premium_index, [])
            )
            f_inc = (
                None
                if fast
                else pool.submit(
                    _safe_fut,
                    lambda: self.client.get_futures_income(start_time_ms=start_7d, limit=1000),
                    None,
                )
            )

            account = f_acct.result()
            prem_list = f_prem.result() if f_prem is not None else []
            raw_positions = f_pos.result()
            raw_open_orders = f_oo.result()
            raw_algo_orders = f_algo.result()
            records = f_inc.result() if f_inc is not None else None

        margin_balance = _safe_float(account.get("totalMarginBalance"))
        wallet_balance = _safe_float(account.get("totalWalletBalance"))
        available = _safe_float(account.get("availableBalance"))
        unrealized = _safe_float(account.get("totalUnrealizedProfit"))
        maint_margin = _safe_float(account.get("totalMaintMargin"))
        margin_ratio = (maint_margin / margin_balance * 100.0) if margin_balance > 0 else None
        multi_assets = bool(account.get("multiAssetsMargin", False))
        acct_positions = account.get("positions", [])
        if multi_assets:
            margin_mode: Literal["cross", "isolated"] = "cross"
        elif isinstance(acct_positions, list) and acct_positions and all(
            bool(r.get("isolated")) is True for r in acct_positions if isinstance(r, dict)
        ):
            margin_mode = "isolated"
        else:
            margin_mode = "cross"

        premium_map: dict[str, dict[str, Any]] = {}
        if isinstance(prem_list, list):
            for item in prem_list:
                sym = str(item.get("symbol", "")).upper()
                if sym:
                    premium_map[sym] = item

        positions: list[FuturesPosition] = []
        for row in raw_positions:
            amt = _safe_float(row.get("positionAmt"))
            if abs(amt) <= 1e-12:
                continue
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
                if side == "LONG":
                    liq_dist = max(0.0, (mark - liq) / mark * 100.0)
                else:
                    liq_dist = max(0.0, (liq - mark) / mark * 100.0)

            init_margin = notional / lev if (notional > 0 and lev > 0) else 0.0
            roe = (upnl / init_margin * 100.0) if init_margin > 0 else None

            prem = premium_map.get(sym, {})
            fr = _safe_float(prem.get("lastFundingRate")) if "lastFundingRate" in prem else None
            nft = _safe_int(prem.get("nextFundingTime")) or None

            positions.append(
                FuturesPosition(
                    symbol=sym,
                    position_side=str(row.get("positionSide", "BOTH")).upper(),
                    side=side,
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

        open_orders: list[OpenOrder] = []
        for row in raw_open_orders:
            open_orders.append(
                OpenOrder(
                    market="FUTURES",
                    symbol=str(row.get("symbol", "")).upper(),
                    order_id=_safe_int(row.get("orderId")),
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
            order_type = str(row.get("orderType") or row.get("type") or "").upper()
            if order_type == "TRAILING_STOP_MARKET" and not row.get("isActivated"):
                algo_stop_px = _safe_float(
                    row.get("activatePrice") or row.get("triggerPrice") or row.get("stopPrice")
                )
            else:
                algo_stop_px = _safe_float(
                    row.get("triggerPrice") or row.get("activatePrice") or row.get("stopPrice")
                )
            open_orders.append(
                OpenOrder(
                    market="FUTURES",
                    symbol=str(row.get("symbol", "")).upper(),
                    order_id=_safe_int(row.get("algoId") or row.get("orderId")),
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

        income_24h: IncomeSummary | None = None
        income_7d: IncomeSummary | None = None
        if fast:
            income_24h = IncomeSummary(window_hours=24)
            income_7d = IncomeSummary(window_hours=168)
        elif records is not None:
            income_7d = self._summarize_income(records, window_hours=168, min_time_ms=start_7d)
            income_24h = self._summarize_income(records, window_hours=24, min_time_ms=start_24h)

        metrics = {
            "margin_balance": round(margin_balance, 4),
            "wallet_balance": round(wallet_balance, 4),
            "available": round(available, 4),
            "unrealized_pnl": round(unrealized, 4),
            "maint_margin": round(maint_margin, 4),
            "margin_ratio_pct": round(margin_ratio, 2) if margin_ratio is not None else None,
            "margin_mode": margin_mode,
            "multi_assets_margin": multi_assets,
        }
        return metrics, positions, open_orders, income_24h, income_7d

    @staticmethod
    def _summarize_income(
        records: list[dict[str, Any]], window_hours: int, min_time_ms: int
    ) -> IncomeSummary:
        realized = 0.0
        funding = 0.0
        commission = 0.0
        trades = 0
        for rec in records:
            ts = _safe_int(rec.get("time"))
            if ts < min_time_ms:
                continue
            inc_type = str(rec.get("incomeType", "")).upper()
            amt = _safe_float(rec.get("income"))
            if inc_type == "REALIZED_PNL":
                realized += amt
                trades += 1
            elif inc_type == "FUNDING_FEE":
                funding += amt
            elif inc_type == "COMMISSION":
                commission += amt
        net_total = realized + funding + commission
        return IncomeSummary(
            window_hours=window_hours,
            realized_pnl=round(realized, 4),
            funding_fee=round(funding, 4),
            commission=round(commission, 4),
            net_total=round(net_total, 4),
            trade_count=trades,
        )

    def _collect_funding(self, prices: dict[str, float]) -> tuple[list[FundingBalance], float]:
        rows = self.client.get_funding_assets()
        balances: list[FundingBalance] = []
        total_usdt = 0.0
        for row in rows:
            asset = str(row.get("asset", "")).upper()
            free = _safe_float(row.get("free"))
            locked = _safe_float(row.get("locked"))
            freeze = _safe_float(row.get("freeze"))
            withdrawing = _safe_float(row.get("withdrawing"))
            qty = free + locked + freeze + withdrawing
            if qty <= 0:
                continue
            val = qty * self._asset_usdt_price(asset, prices)
            total_usdt += val
            balances.append(
                FundingBalance(
                    asset=asset,
                    free=free,
                    locked=locked,
                    freeze=freeze,
                    withdrawing=withdrawing,
                    value_usdt=round(val, 4),
                )
            )
        balances.sort(key=lambda b: b.value_usdt, reverse=True)
        return balances, round(total_usdt, 4)

    def _collect_earn(self, prices: dict[str, float]) -> tuple[list[EarnHolding], float]:
        holdings: list[EarnHolding] = []
        total_usdt = 0.0

        flex = self.client.get_simple_earn_flexible()
        for row in flex.get("rows", []):
            asset = str(row.get("asset", "")).upper()
            amount = _safe_float(row.get("totalAmount") or row.get("amount"))
            if amount <= 0:
                continue
            apr = _safe_float(row.get("latestAnnualPercentageRate") or row.get("apr"))
            val = amount * self._asset_usdt_price(asset, prices)
            total_usdt += val
            holdings.append(
                EarnHolding(
                    product_type="FLEXIBLE",
                    asset=asset,
                    amount=amount,
                    apr=apr,
                    value_usdt=round(val, 4),
                )
            )

        locked = self.client.get_simple_earn_locked()
        for row in locked.get("rows", []):
            asset = str(row.get("asset", "")).upper()
            amount = _safe_float(row.get("amount") or row.get("totalAmount"))
            if amount <= 0:
                continue
            apr = _safe_float(row.get("apy") or row.get("latestAnnualPercentageRate"))
            val = amount * self._asset_usdt_price(asset, prices)
            total_usdt += val
            holdings.append(
                EarnHolding(
                    product_type="LOCKED",
                    asset=asset,
                    amount=amount,
                    apr=apr,
                    value_usdt=round(val, 4),
                )
            )

        holdings.sort(key=lambda h: h.value_usdt, reverse=True)
        return holdings, round(total_usdt, 4)

    def collect_account_snapshot(
        self,
        extra_symbols: list[str] | None = None,
        include_market: bool = True,
        save: bool = True,
        include_audit: bool = True,
        futures_only: bool = False,
    ) -> AccountSnapshot:
        snap = AccountSnapshot(
            timestamp_utc=utc_now_iso(),
            environment=self.settings.environment_name,
        )

        if futures_only:
            if not self.settings.has_credentials:
                snap.errors.append("未配置 BINANCE_API_KEY / BINANCE_API_SECRET，跳过私有账户采集。")
            else:
                try:
                    metrics, positions, fut_orders, inc_24h, inc_7d = self._collect_futures(fast=True)
                    snap.futures_margin_balance_usdt = float(metrics["margin_balance"] or 0.0)
                    snap.futures_wallet_balance_usdt = float(metrics["wallet_balance"] or 0.0)
                    snap.futures_available_usdt = float(metrics["available"] or 0.0)
                    snap.futures_unrealized_pnl_usdt = float(metrics["unrealized_pnl"] or 0.0)
                    snap.futures_maint_margin_usdt = float(metrics["maint_margin"] or 0.0)
                    snap.futures_margin_ratio_pct = metrics["margin_ratio_pct"]
                    snap.futures_margin_mode = metrics.get("margin_mode", "cross")
                    snap.multi_assets_margin = bool(metrics.get("multi_assets_margin", False))
                    snap.futures_positions = positions
                    snap.open_orders.extend(fut_orders)
                    snap.income_24h = inc_24h
                    snap.income_7d = inc_7d
                except Exception as exc:
                    snap.errors.append(f"U本位合约采集失败: {exc}")
            attach_position_protections(snap.futures_positions, snap.open_orders)
            snap.total_equity_usdt = round(snap.futures_margin_balance_usdt, 4)
            snap.alerts = evaluate_alerts(snap, self.settings)
            if save:
                self._save_snapshot(snap)
            return snap

        prices: dict[str, float] = {}
        with ThreadPoolExecutor(max_workers=4) as pool:
            f_prices = pool.submit(self._build_price_map)
            f_audit = (
                pool.submit(self._collect_permission_audit)
                if (self.settings.has_credentials and include_audit)
                else None
            )
            f_futures = (
                pool.submit(self._collect_futures)
                if self.settings.has_credentials
                else None
            )

            try:
                prices = f_prices.result()
            except Exception as exc:
                snap.errors.append(f"行情价格表获取失败: {exc}")

            if not self.settings.has_credentials:
                snap.errors.append("未配置 BINANCE_API_KEY / BINANCE_API_SECRET，跳过私有账户采集。")
            else:
                f_spot = pool.submit(self._collect_spot, prices)
                f_fund = (
                    pool.submit(self._collect_funding, prices)
                    if not self.settings.binance_testnet
                    else None
                )
                f_earn = (
                    pool.submit(self._collect_earn, prices)
                    if not self.settings.binance_testnet
                    else None
                )

                if f_audit is not None:
                    try:
                        snap.permission_audit = f_audit.result()
                    except Exception as exc:
                        snap.errors.append(f"API 权限审计失败: {exc}")

                try:
                    spot_bals, spot_orders, spot_usdt = f_spot.result()
                    snap.spot_balances = spot_bals
                    snap.open_orders.extend(spot_orders)
                    snap.spot_usdt = spot_usdt
                except Exception as exc:
                    snap.errors.append(f"现货账户采集失败: {exc}")

                if f_futures is not None:
                    try:
                        metrics, positions, fut_orders, inc_24h, inc_7d = f_futures.result()
                        snap.futures_margin_balance_usdt = float(metrics["margin_balance"] or 0.0)
                        snap.futures_wallet_balance_usdt = float(metrics["wallet_balance"] or 0.0)
                        snap.futures_available_usdt = float(metrics["available"] or 0.0)
                        snap.futures_unrealized_pnl_usdt = float(metrics["unrealized_pnl"] or 0.0)
                        snap.futures_maint_margin_usdt = float(metrics["maint_margin"] or 0.0)
                        snap.futures_margin_ratio_pct = metrics["margin_ratio_pct"]
                        snap.futures_margin_mode = metrics.get("margin_mode", "cross")
                        snap.multi_assets_margin = bool(metrics.get("multi_assets_margin", False))
                        snap.futures_positions = positions
                        snap.open_orders.extend(fut_orders)
                        snap.income_24h = inc_24h
                        snap.income_7d = inc_7d
                    except Exception as exc:
                        snap.errors.append(f"U本位合约采集失败: {exc}")

                if f_fund is not None:
                    try:
                        fund_bals, fund_usdt = f_fund.result()
                        snap.funding_balances = fund_bals
                        snap.funding_usdt = fund_usdt
                    except Exception as exc:
                        snap.errors.append(f"资金账户采集失败: {exc}")

                if f_earn is not None:
                    try:
                        earn_holdings, earn_usdt = f_earn.result()
                        snap.earn_holdings = earn_holdings
                        snap.earn_usdt = earn_usdt
                    except Exception as exc:
                        snap.errors.append(f"理财账户采集失败: {exc}")

        attach_position_protections(snap.futures_positions, snap.open_orders)

        snap.total_equity_usdt = round(
            snap.spot_usdt
            + snap.futures_margin_balance_usdt
            + snap.funding_usdt
            + snap.earn_usdt,
            4,
        )

        if include_market:
            target_symbols: list[str] = []
            for pos in snap.futures_positions:
                if pos.symbol not in target_symbols:
                    target_symbols.append(pos.symbol)
            for bal in snap.spot_balances:
                if bal.value_usdt >= 10.0 and bal.asset not in STABLECOINS:
                    pair = f"{bal.asset}USDT"
                    if pair not in target_symbols:
                        target_symbols.append(pair)
            for sym in self.settings.watch_symbols_list:
                if sym not in target_symbols:
                    target_symbols.append(sym)
            for sym in extra_symbols or []:
                s_up = sym.strip().upper()
                if s_up and s_up not in target_symbols:
                    target_symbols.append(s_up)

            if target_symbols:
                with ThreadPoolExecutor(max_workers=min(4, len(target_symbols))) as mpool:
                    f_mkts = {sym: mpool.submit(self.collect_market_context, sym) for sym in target_symbols}
                    for sym in target_symbols:
                        try:
                            snap.market_context[sym] = f_mkts[sym].result()
                        except Exception as exc:
                            snap.errors.append(f"行情上下文采集失败 ({sym}): {exc}")

        snap.alerts = evaluate_alerts(snap, self.settings)

        if save:
            self._save_snapshot(snap)

        return snap

    def _save_snapshot(self, snap: AccountSnapshot) -> None:
        self._ensure_data_dir()
        payload_json = snap.model_dump_json()
        with self.snapshots_path.open("a", encoding="utf-8") as fh:
            fh.write(payload_json + "\n")
        self.latest_snapshot_path.write_text(
            json.dumps(snap.model_dump(), ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        if snap.alerts:
            with self.alerts_path.open("a", encoding="utf-8") as fh:
                for alert in snap.alerts:
                    fh.write(alert.model_dump_json() + "\n")

    def load_latest_snapshot(self) -> AccountSnapshot | None:
        if not self.latest_snapshot_path.exists():
            return None
        raw = self.latest_snapshot_path.read_text(encoding="utf-8").strip()
        if not raw:
            return None
        return AccountSnapshot.model_validate_json(raw)

    def load_recent_snapshots(self, limit: int = 10) -> list[AccountSnapshot]:
        if not self.snapshots_path.exists():
            return []
        lines = [ln.strip() for ln in self.snapshots_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
        selected = lines[-limit:] if limit > 0 else lines
        results: list[AccountSnapshot] = []
        for ln in reversed(selected):
            try:
                results.append(AccountSnapshot.model_validate_json(ln))
            except Exception:
                continue
        return results

    def load_recent_alerts(self, limit: int = 20) -> list[AlertItem]:
        if not self.alerts_path.exists():
            return []
        lines = [ln.strip() for ln in self.alerts_path.read_text(encoding="utf-8").splitlines() if ln.strip()]
        selected = lines[-limit:] if limit > 0 else lines
        results: list[AlertItem] = []
        for ln in reversed(selected):
            try:
                results.append(AlertItem.model_validate_json(ln))
            except Exception:
                continue
        return results
