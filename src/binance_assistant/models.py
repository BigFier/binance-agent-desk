from __future__ import annotations

from typing import Any, Literal
from pydantic import BaseModel, Field


class ApiPermissionAudit(BaseModel):
    ip_restrict: bool = False
    enable_reading: bool = False
    enable_spot_and_margin: bool = False
    enable_futures: bool = False
    enable_withdrawals: bool = False
    enable_internal_transfer: bool = False
    warnings: list[str] = Field(default_factory=list)


class SpotBalance(BaseModel):
    asset: str
    free: float = 0.0
    locked: float = 0.0
    total: float = 0.0
    price_usdt: float = 0.0
    value_usdt: float = 0.0


class EarnHolding(BaseModel):
    product_type: Literal["FLEXIBLE", "LOCKED"]
    asset: str
    amount: float = 0.0
    apr: float = 0.0
    value_usdt: float = 0.0


class FundingBalance(BaseModel):
    asset: str
    free: float = 0.0
    locked: float = 0.0
    freeze: float = 0.0
    withdrawing: float = 0.0
    value_usdt: float = 0.0


class FuturesPosition(BaseModel):
    symbol: str
    position_side: str = "BOTH"
    side: Literal["LONG", "SHORT"]
    quantity: float = 0.0
    entry_price: float = 0.0
    mark_price: float = 0.0
    liquidation_price: float = 0.0
    liquidation_distance_pct: float | None = None
    leverage: int = 1
    margin_type: str = "cross"
    notional_usdt: float = 0.0
    unrealized_pnl: float = 0.0
    roe_pct: float | None = None
    funding_rate: float | None = None
    next_funding_time_ms: int | None = None
    has_stop_loss: bool = False
    has_take_profit: bool = False
    stop_loss_prices: list[float] = Field(default_factory=list)
    take_profit_prices: list[float] = Field(default_factory=list)


class OpenOrder(BaseModel):
    market: Literal["SPOT", "FUTURES"]
    symbol: str
    order_id: int
    side: str
    position_side: str = "BOTH"
    order_type: str
    price: float = 0.0
    stop_price: float = 0.0
    orig_qty: float = 0.0
    executed_qty: float = 0.0
    reduce_only: bool = False
    close_position: bool = False
    is_algo: bool = False
    status: str = "NEW"
    update_time_ms: int = 0


class IncomeSummary(BaseModel):
    window_hours: int
    realized_pnl: float = 0.0
    funding_fee: float = 0.0
    commission: float = 0.0
    net_total: float = 0.0
    trade_count: int = 0


class TimeframeSummary(BaseModel):
    interval: str
    close: float
    change_pct: float = 0.0
    ema20: float | None = None
    ema50: float | None = None
    ema200: float | None = None
    macd: float | None = None
    macd_signal: float | None = None
    macd_hist: float | None = None
    rsi14: float | None = None
    adx14: float | None = None
    atr14: float | None = None
    atr_pct: float | None = None
    bb_width_pct: float | None = None
    bb_pos_pct: float | None = None
    vwap_20: float | None = None
    volume_ratio: float | None = None
    high_20: float | None = None
    low_20: float | None = None
    trend: Literal["BULLISH", "BEARISH", "NEUTRAL"] = "NEUTRAL"


class HistoricalLevels(BaseModel):
    high_7d: float | None = None
    low_7d: float | None = None
    high_30d: float | None = None
    low_30d: float | None = None
    high_90d: float | None = None
    low_90d: float | None = None
    pos_30d_pct: float | None = None
    pos_90d_pct: float | None = None
    nearest_supports: list[float] = Field(default_factory=list)
    nearest_resistances: list[float] = Field(default_factory=list)
    avg_funding_7d: float | None = None
    funding_z_note: str = ""


class MicrostructureSummary(BaseModel):
    oi_change_1h_pct: float | None = None
    oi_change_4h_pct: float | None = None
    oi_change_24h_pct: float | None = None
    top_trader_long_short_ratio: float | None = None
    taker_buy_sell_ratio: float | None = None
    orderbook_bid_ask_ratio: float | None = None
    spread_bps: float | None = None
    nearest_bid_wall_price: float | None = None
    nearest_bid_wall_usdt: float | None = None
    nearest_ask_wall_price: float | None = None
    nearest_ask_wall_usdt: float | None = None


class SymbolMarketContext(BaseModel):
    symbol: str
    last_price: float = 0.0
    change_24h_pct: float | None = None
    quote_volume_24h: float | None = None
    funding_rate: float | None = None
    next_funding_time_ms: int | None = None
    open_interest: float | None = None
    open_interest_usdt: float | None = None
    long_short_ratio: float | None = None
    timeframes: dict[str, TimeframeSummary] = Field(default_factory=dict)
    microstructure: MicrostructureSummary | None = None
    historical: HistoricalLevels | None = None


class AlertItem(BaseModel):
    level: Literal["CRITICAL", "WARNING", "INFO"]
    code: str
    symbol: str = ""
    message: str
    value: float | None = None
    threshold: float | None = None
    created_at: str


class AccountSnapshot(BaseModel):
    timestamp_utc: str
    environment: str = "mainnet"
    permission_audit: ApiPermissionAudit | None = None
    total_equity_usdt: float = 0.0
    spot_usdt: float = 0.0
    futures_margin_balance_usdt: float = 0.0
    futures_wallet_balance_usdt: float = 0.0
    futures_available_usdt: float = 0.0
    futures_unrealized_pnl_usdt: float = 0.0
    futures_maint_margin_usdt: float = 0.0
    futures_margin_ratio_pct: float | None = None
    futures_margin_mode: Literal["cross", "isolated"] = "cross"
    multi_assets_margin: bool = False
    funding_usdt: float = 0.0
    earn_usdt: float = 0.0
    spot_balances: list[SpotBalance] = Field(default_factory=list)
    funding_balances: list[FundingBalance] = Field(default_factory=list)
    earn_holdings: list[EarnHolding] = Field(default_factory=list)
    futures_positions: list[FuturesPosition] = Field(default_factory=list)
    open_orders: list[OpenOrder] = Field(default_factory=list)
    income_24h: IncomeSummary | None = None
    income_7d: IncomeSummary | None = None
    market_context: dict[str, SymbolMarketContext] = Field(default_factory=dict)
    alerts: list[AlertItem] = Field(default_factory=list)
    errors: list[str] = Field(default_factory=list)


class ActionPlan(BaseModel):
    plan_id: str
    created_at: str
    expires_at: str
    status: Literal["PENDING", "EXECUTED", "FAILED", "CANCELLED", "EXPIRED"] = "PENDING"
    action: str
    market: Literal["SPOT", "FUTURES", "ACCOUNT"]
    symbol: str = ""
    params: dict[str, Any] = Field(default_factory=dict)
    estimated_notional_usdt: float | None = None
    risk_notes: list[str] = Field(default_factory=list)
    payload_sha256: str
    user_approval: str | None = None
    executed_at: str | None = None
    exchange_response: dict[str, Any] | list[Any] | None = None
    error: str | None = None


class FearGreedReading(BaseModel):
    value: int
    classification: str
    previous_value: int | None = None
    timestamp: str = ""


class ScannerTicker(BaseModel):
    symbol: str
    last_price: float = 0.0
    change_24h_pct: float = 0.0
    range_24h_pct: float = 0.0
    range_pos_pct: float = 50.0
    rs_vs_btc_pct: float = 0.0
    quote_volume_24h: float = 0.0
    funding_rate: float | None = None
    score: float = 0.0
    clean_score: float = 0.0
    tags: list[str] = Field(default_factory=list)


class MarketScanResult(BaseModel):
    timestamp_utc: str
    total_contracts_seen: int = 0
    universe_count: int = 0
    btc_change_24h_pct: float = 0.0
    clean_trends: list[ScannerTicker] = Field(default_factory=list)
    gainers: list[ScannerTicker] = Field(default_factory=list)
    losers: list[ScannerTicker] = Field(default_factory=list)
    extreme_funding: list[ScannerTicker] = Field(default_factory=list)
    top_opportunities: list[ScannerTicker] = Field(default_factory=list)


class SizingReport(BaseModel):
    symbol: str
    side: Literal["BUY", "SELL"]
    equity_usdt: float
    risk_usdt: float
    entry_price: float
    stop_price: float
    take_profit_price: float | None = None
    stop_distance_pct: float
    step_size: float
    tick_size: float
    min_qty: float
    min_notional_usdt: float
    quantity: float
    notional_usdt: float
    min_notional_forced: bool = False
    effective_risk_usdt: float
    recommended_leverage: int
    required_margin_usdt: float
    maker_fee_roundtrip_usdt: float
    taker_fee_roundtrip_usdt: float
    maker_fee_pct_of_risk: float
    taker_fee_pct_of_risk: float
    gross_rr: float | None = None
    net_rr_maker: float | None = None
    net_rr_taker: float | None = None
    expected_profit_gross_usdt: float | None = None
    expected_profit_net_maker_usdt: float | None = None
    expected_profit_net_taker_usdt: float | None = None
    expected_loss_net_maker_usdt: float | None = None
    expected_loss_net_taker_usdt: float | None = None
    expected_profit_roi_pct: float | None = None
    expected_loss_roi_pct: float | None = None
    margin_mode: Literal["cross", "isolated"] = "isolated"
    est_liquidation_price: float | None = None
    est_isolated_liquidation_price: float | None = None
    risk_pct_of_equity: float | None = None
    warnings: list[str] = Field(default_factory=list)


class BrainProfile(BaseModel):
    account_style: str = "small_capital_flexible"
    default_risk_pct: float = 10.0
    soft_max_risk_pct: float = 15.0
    prefer_maker: bool = True
    always_attach_exchange_sl: bool = True
    consecutive_loss_hint: int = 2
    fee_drag_warning_pct: float = 15.0
    notes: list[str] = Field(default_factory=list)


class ThesisItem(BaseModel):
    thesis_id: str
    symbol: str
    bias: Literal["LONG", "SHORT", "NEUTRAL"]
    trigger_condition: str
    trigger_price: float | None = None
    trigger_direction: Literal["ABOVE", "BELOW", "NONE"] = "NONE"
    invalidation_price: float | None = None
    target_price: float | None = None
    rationale: str = ""
    status: Literal["ACTIVE", "TRIGGERED", "INVALIDATED", "CLOSED"] = "ACTIVE"
    created_at: str
    updated_at: str


class JournalEntry(BaseModel):
    entry_id: str
    timestamp_utc: str
    symbol: str
    side: str
    entry_price: float | None = None
    stop_price: float | None = None
    target_price: float | None = None
    quantity: float | None = None
    notional_usdt: float | None = None
    thesis: str = ""
    counter_thesis: str = ""
    status: Literal["OPEN", "CLOSED"] = "OPEN"
    close_price: float | None = None
    realized_pnl_usdt: float | None = None
    fee_usdt: float | None = None
    outcome_tag: str | None = None
    lesson: str = ""
    plan_id: str | None = None


class ForecastPoint(BaseModel):
    bars_ahead: int
    price: float
    label: str = ""


class PriceZone(BaseModel):
    kind: Literal["SUPPORT", "RESISTANCE", "WALL", "TRIGGER", "INVALIDATION"]
    price: float
    label: str = ""


class ChartPlanOverlay(BaseModel):
    annotation_id: str
    symbol: str
    interval: str = "15m"
    bias: Literal["LONG", "SHORT", "WAIT"]
    title: str
    summary: str = ""
    counter_risk: str = ""
    entry_price: float | None = None
    stop_loss: float | None = None
    take_profit: float | None = None
    take_profit_2: float | None = None
    quantity: float | None = None
    leverage: int | None = None
    risk_usdt: float | None = None
    net_rr: float | None = None
    forecast_path: list[ForecastPoint] = Field(default_factory=list)
    key_levels: list[PriceZone] = Field(default_factory=list)
    active: bool = True
    anchor_timestamp_ms: int | None = None
    valid_hours: float = 3.0
    expires_at: str | None = None
    trade_style: str = ""
    analysis_timeframes: str = ""
    expected_hold_text: str = ""
    expected_hold_max_hours: float | None = None
    breakeven_trigger_price: float | None = None
    breakeven_sl_price: float | None = None
    partial_tp_price: float | None = None
    management_note: str = ""
    closed_at: str | None = None
    final_status: str | None = None
    final_status_label: str | None = None
    final_pnl_usdt: float | None = None
    final_pnl_pct: float | None = None
    final_r: float | None = None
    entry_touch_bjt: str | None = None
    created_at: str
    updated_at: str
