from __future__ import annotations

import json
from typing import Any

from .models import (
    AccountSnapshot,
    ActionPlan,
    AlertItem,
    BrainProfile,
    ChartPlanOverlay,
    JournalEntry,
    MarketScanResult,
    SizingReport,
    SymbolMarketContext,
    ThesisItem,
)


def format_doctor(report: dict[str, Any]) -> str:
    lines = [
        "### Binance Assistant 环境与连通性体检",
        f"- **环境模式**: `{report['environment']}`",
        f"- **`.env` 文件**: {'已存在' if report['env_exists'] else '未创建（请复制 .env.example 为 .env）'} (`{report['env_path']}`)",
        f"- **API Key**: `{report['masked_api_key']}`",
        f"- **代理配置 (`BINANCE_PROXY_URL`)**: `{report['proxy_url'] or '(未配置)'}`",
        f"- **交易写锁 (`ALLOW_TRADING`)**: `{'true (已解锁)' if report['allow_trading'] else 'false (只读/预演锁定)'}`",
        f"- **现货端点 (`{report['spot_url']}`)**: {report['spot_ping']}",
        f"- **合约端点 (`{report['futures_url']}`)**: {report['futures_ping']}",
    ]
    if report.get("time_sync"):
        lines.append(f"- **时间校准**: {report['time_sync']}")
    if report.get("permission_audit"):
        pa = report["permission_audit"]
        lines.append(
            f"- **API 权限审计**: 读取={pa['enable_reading']} | 现货杠杆={pa['enable_spot_and_margin']} | "
            f"合约={pa['enable_futures']} | 提现={pa['enable_withdrawals']} | IP白名单={pa['ip_restrict']}"
        )
        for w in pa.get("warnings", []):
            lines.append(f"  - ⚠️ {w}")
    elif report.get("permission_error"):
        lines.append(f"- **API 权限审计**: {report['permission_error']}")
    return "\n".join(lines)


def format_market_context(ctx: SymbolMarketContext) -> str:
    fr_str = f"{ctx.funding_rate * 100:.4f}%" if ctx.funding_rate is not None else "-"
    chg_str = f"{ctx.change_24h_pct:+.2f}%" if ctx.change_24h_pct is not None else "-"
    oi_str = f"{ctx.open_interest_usdt:,.0f} USDT" if ctx.open_interest_usdt is not None else "-"
    lsr_str = f"{ctx.long_short_ratio:.3f}" if ctx.long_short_ratio is not None else "-"
    lines = [
        f"#### {ctx.symbol} 行情上下文",
        f"- **最新价**: `{ctx.last_price}` | **24h 涨跌**: `{chg_str}` | **资金费率**: `{fr_str}` | **持仓量(OI)**: `{oi_str}` | **多空比**: `{lsr_str}`",
    ]
    if ctx.microstructure is not None:
        ms = ctx.microstructure
        oi1 = f"{ms.oi_change_1h_pct:+.2f}%" if ms.oi_change_1h_pct is not None else "-"
        oi4 = f"{ms.oi_change_4h_pct:+.2f}%" if ms.oi_change_4h_pct is not None else "-"
        oi24 = f"{ms.oi_change_24h_pct:+.2f}%" if ms.oi_change_24h_pct is not None else "-"
        top_ls = f"{ms.top_trader_long_short_ratio:.3f}" if ms.top_trader_long_short_ratio is not None else "-"
        taker = f"{ms.taker_buy_sell_ratio:.3f}" if ms.taker_buy_sell_ratio is not None else "-"
        ob = f"{ms.orderbook_bid_ask_ratio:.3f}" if ms.orderbook_bid_ask_ratio is not None else "-"
        sp = f"{ms.spread_bps:.2f}bps" if ms.spread_bps is not None else "-"
        bw = (
            f"{ms.nearest_bid_wall_price}({ms.nearest_bid_wall_usdt:,.0f}U)"
            if ms.nearest_bid_wall_price and ms.nearest_bid_wall_usdt
            else "-"
        )
        aw = (
            f"{ms.nearest_ask_wall_price}({ms.nearest_ask_wall_usdt:,.0f}U)"
            if ms.nearest_ask_wall_price and ms.nearest_ask_wall_usdt
            else "-"
        )
        lines.append(
            f"- **微观结构**: OI变化 1h `{oi1}` / 4h `{oi4}` / 24h `{oi24}` | "
            f"大户持仓比 `{top_ls}` | 主动买卖比 `{taker}` | 盘口买卖比 `{ob}` (点差 `{sp}`) | "
            f"买墙 `{bw}` / 卖墙 `{aw}`"
        )
    if ctx.historical is not None:
        h = ctx.historical
        p30 = f"{h.pos_30d_pct:.1f}% ({h.low_30d}~{h.high_30d})" if h.pos_30d_pct is not None else "-"
        p90 = f"{h.pos_90d_pct:.1f}% ({h.low_90d}~{h.high_90d})" if h.pos_90d_pct is not None else "-"
        sup = ", ".join(str(x) for x in h.nearest_supports) if h.nearest_supports else "-"
        res = ", ".join(str(x) for x in h.nearest_resistances) if h.nearest_resistances else "-"
        fr7 = f"{h.avg_funding_7d * 100:.4f}%" if h.avg_funding_7d is not None else "-"
        lines.append(
            f"- **历史定位与关键位**: 30d位置 `{p30}` | 90d位置 `{p90}` | "
            f"支撑 `{sup}` | 阻力 `{res}` | 7d均费率 `{fr7}` {h.funding_z_note}"
        )
    if ctx.timeframes:
        lines.append("")
        lines.append("| 周期 | 收盘 | 趋势 | EMA20 / 50 / 200 | MACD柱 | RSI14 / ADX14 | BB位置(宽%) | VWAP20 / 量比 | ATR% |")
        lines.append("| :--- | ---: | :--- | :--- | ---: | :--- | :--- | :--- | ---: |")
        for iv, tf in ctx.timeframes.items():
            e20 = f"{tf.ema20:.2f}" if tf.ema20 is not None else "-"
            e50 = f"{tf.ema50:.2f}" if tf.ema50 is not None else "-"
            e200 = f"{tf.ema200:.2f}" if tf.ema200 is not None else "-"
            mh = f"{tf.macd_hist:+.4f}" if tf.macd_hist is not None else "-"
            rsi = f"{tf.rsi14:.1f}" if tf.rsi14 is not None else "-"
            adx = f"{tf.adx14:.1f}" if tf.adx14 is not None else "-"
            bb = f"{tf.bb_pos_pct:.0f}%({tf.bb_width_pct:.1f}%)" if (tf.bb_pos_pct is not None and tf.bb_width_pct is not None) else "-"
            vw = f"{tf.vwap_20:.2f}" if tf.vwap_20 is not None else "-"
            vr = f"{tf.volume_ratio:.2f}x" if tf.volume_ratio is not None else "-"
            atrp = f"{tf.atr_pct:.2f}%" if tf.atr_pct is not None else "-"
            lines.append(
                f"| {iv} | {tf.close} | {tf.trend} | {e20}/{e50}/{e200} | {mh} | {rsi}/{adx} | {bb} | {vw}/{vr} | {atrp} |"
            )
    return "\n".join(lines)


def format_snapshot(snap: AccountSnapshot, delta: dict[str, Any] | None = None) -> str:
    lines = [
        f"### 币安账户全景观测 ({snap.timestamp_utc} | {snap.environment})",
        f"- **总估值**: `{snap.total_equity_usdt:,.2f} USDT` "
        f"(现货 `{snap.spot_usdt:,.2f}` | U本位合约 `{snap.futures_margin_balance_usdt:,.2f}` | "
        f"资金账户 `{snap.funding_usdt:,.2f}` | 理财 `{snap.earn_usdt:,.2f}`)",
        f"- **合约账户**: 钱包余额 `{snap.futures_wallet_balance_usdt:,.2f}` | 可用保证金 `{snap.futures_available_usdt:,.2f}` | "
        f"未实现盈亏 `{snap.futures_unrealized_pnl_usdt:+,.2f}` | 维持保证金率 `{snap.futures_margin_ratio_pct if snap.futures_margin_ratio_pct is not None else '-'}%`",
    ]
    if delta and delta.get("has_previous"):
        lines.append(
            f"- **较上次变动**: 净值 `{delta['equity_delta_usdt']:+,.2f} USDT ({delta['equity_delta_pct']:+.2f}%)` | "
            f"新开仓 `{len(delta['new_positions'])}` | 平仓 `{len(delta['closed_positions'])}`"
        )
    if snap.income_24h:
        lines.append(
            f"- **合约近24h流水**: 已实现 `{snap.income_24h.realized_pnl:+.2f}` | 资金费 `{snap.income_24h.funding_fee:+.2f}` | "
            f"手续费 `{snap.income_24h.commission:+.2f}` | 净计 `{snap.income_24h.net_total:+.2f} USDT`"
        )
    if snap.income_7d:
        lines.append(
            f"- **合约近7d流水**: 已实现 `{snap.income_7d.realized_pnl:+.2f}` | 资金费 `{snap.income_7d.funding_fee:+.2f}` | "
            f"手续费 `{snap.income_7d.commission:+.2f}` | 净计 `{snap.income_7d.net_total:+.2f} USDT`"
        )

    if snap.futures_positions:
        lines.append("")
        lines.append("#### U本位合约持仓")
        lines.append("| 合约 | 方向 | 杠杆 | 数量 | 开仓价 | 标记价 | 强平价 (距离) | 浮盈亏 (ROE) | 止损/止盈 |")
        lines.append("| :--- | :--- | ---: | ---: | ---: | ---: | :--- | :--- | :--- |")
        for pos in snap.futures_positions:
            liq_str = (
                f"{pos.liquidation_price} ({pos.liquidation_distance_pct}%)"
                if pos.liquidation_distance_pct is not None
                else f"{pos.liquidation_price}"
            )
            roe_str = f" ({pos.roe_pct:+.2f}%)" if pos.roe_pct is not None else ""
            sl_tp = (
                f"SL:{pos.stop_loss_prices or '无'} / TP:{pos.take_profit_prices or '无'}"
            )
            lines.append(
                f"| {pos.symbol} | {pos.side} | {pos.leverage}x | {pos.quantity} | "
                f"{pos.entry_price} | {pos.mark_price} | {liq_str} | "
                f"{pos.unrealized_pnl:+.2f}{roe_str} | {sl_tp} |"
            )
    else:
        lines.append("- **U本位合约持仓**: 空仓")

    if snap.spot_balances:
        top_spot = [b for b in snap.spot_balances if b.value_usdt >= 1.0 or b.total > 0][:15]
        lines.append("")
        lines.append("#### 现货资产明细")
        lines.append("| 币种 | 可用 | 冻结 | 总量 | 估值 (USDT) |")
        lines.append("| :--- | ---: | ---: | ---: | ---: |")
        for b in top_spot:
            lines.append(f"| {b.asset} | {b.free:.6g} | {b.locked:.6g} | {b.total:.6g} | {b.value_usdt:,.2f} |")

    if snap.funding_balances or snap.earn_holdings:
        lines.append("")
        lines.append("#### 资金与理财账户")
        for fb in snap.funding_balances:
            lines.append(f"- [资金] `{fb.asset}`: 总计 `{fb.free + fb.locked + fb.freeze:.6g}` (约 `{fb.value_usdt:,.2f} USDT`)")
        for eh in snap.earn_holdings:
            lines.append(f"- [理财-{eh.product_type}] `{eh.asset}`: `{eh.amount:.6g}` APR `{eh.apr * 100:.2f}%` (约 `{eh.value_usdt:,.2f} USDT`)")

    if snap.open_orders:
        lines.append("")
        lines.append(f"#### 当前活跃挂单 ({len(snap.open_orders)} 笔)")
        for o in snap.open_orders[:20]:
            px = o.stop_price if o.stop_price > 0 else o.price
            lines.append(
                f"- `[{o.market}]` `{o.symbol}` #{o.order_id} {o.side} {o.order_type} "
                f"qty=`{o.orig_qty}` px=`{px}` reduceOnly=`{o.reduce_only}`"
            )

    if snap.alerts:
        lines.append("")
        lines.append("#### 异常与风控提醒")
        for a in snap.alerts:
            lines.append(f"- `[{a.level}]` `{a.code}` {a.message}")

    if snap.market_context:
        lines.append("")
        for ctx in snap.market_context.values():
            lines.append(format_market_context(ctx))
            lines.append("")

    if snap.errors:
        lines.append("#### 采集局部报错")
        for err in snap.errors:
            lines.append(f"- {err}")

    return "\n".join(lines).strip()


def format_history(snapshots: list[AccountSnapshot]) -> str:
    if not snapshots:
        return "暂无历史快照记录。"
    lines = [
        "| 时间 (UTC) | 总估值 (USDT) | 现货 | 合约保证金 | 合约浮盈亏 | 持仓数 | 告警数 |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for s in snapshots:
        lines.append(
            f"| {s.timestamp_utc} | {s.total_equity_usdt:,.2f} | {s.spot_usdt:,.2f} | "
            f"{s.futures_margin_balance_usdt:,.2f} | {s.futures_unrealized_pnl_usdt:+,.2f} | "
            f"{len(s.futures_positions)} | {len(s.alerts)} |"
        )
    return "\n".join(lines)


def format_alerts(alerts: list[AlertItem]) -> str:
    if not alerts:
        return "暂无历史告警记录。"
    lines = ["### 近期告警记录"]
    for a in alerts:
        lines.append(f"- `{a.created_at}` `[{a.level}]` `{a.code}` `{a.symbol}`: {a.message}")
    return "\n".join(lines)


def format_plan(plan: ActionPlan) -> str:
    lines = [
        f"### 待授权操作预案 `{plan.plan_id}`",
        f"- **状态**: `{plan.status}` | **市场**: `{plan.market}` | **动作**: `{plan.action}` | **标的**: `{plan.symbol or '-'}`",
        f"- **有效期至**: `{plan.expires_at}`",
        f"- **预估名义价值**: `{plan.estimated_notional_usdt if plan.estimated_notional_usdt is not None else '-'} USDT`",
        f"- **载荷摘要 (SHA-256)**: `{plan.payload_sha256[:16]}...`",
        f"- **请求参数**: `{json.dumps(plan.params, ensure_ascii=False)}`",
    ]
    for note in plan.risk_notes:
        lines.append(f"- **风控核验**: {note}")
    if plan.status == "PENDING":
        lines.append(f"- **下一步（需您口头确认）**: 确认执行请运行 `python ba.py execute {plan.plan_id} --approve \"您的口头授权说明\"`；放弃请运行 `python ba.py reject {plan.plan_id}`。")
    if plan.status == "EXECUTED":
        lines.append(f"- **执行回执**: `{json.dumps(plan.exchange_response, ensure_ascii=False)}`")
    if plan.error:
        lines.append(f"- **失败/取消原因**: {plan.error}")
    return "\n".join(lines)


def format_scan(res: MarketScanResult) -> str:
    total_note = f"全市场 {res.total_contracts_seen} 合约 | " if res.total_contracts_seen else ""
    btc_note = f" | BTC 24h {res.btc_change_24h_pct:+.2f}%" if res.total_contracts_seen else ""
    lines = [
        f"### 币安 U本位全市场扫描 ({res.timestamp_utc} | {total_note}活跃池 {res.universe_count} 币{btc_note})",
    ]

    if res.clean_trends:
        lines.append("")
        lines.append("#### 主流/中盘干净趋势榜（≥50M成交·振幅≤22%·剔除极端费率）")
        lines.append("| 合约 | 现价 | 24h涨跌 | 相对BTC | 24h位置 | 振幅 | 成交额(百万U) | 资金费率 |")
        lines.append("| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
        for t in res.clean_trends:
            fr = f"{t.funding_rate * 100:.4f}%" if t.funding_rate is not None else "-"
            lines.append(
                f"| {t.symbol} | {t.last_price} | {t.change_24h_pct:+.2f}% | {t.rs_vs_btc_pct:+.2f}% | "
                f"{t.range_pos_pct:.0f}% | {t.range_24h_pct:.1f}% | {t.quote_volume_24h / 1e6:,.1f}M | {fr} |"
            )

    def _tbl(title: str, items: list[Any]) -> None:
        lines.append("")
        lines.append(f"#### {title}")
        lines.append("| 合约 | 现价 | 24h涨跌 | 24h振幅 | 成交额(百万U) | 资金费率 | 标签 |")
        lines.append("| :--- | ---: | ---: | ---: | ---: | ---: | :--- |")
        for t in items:
            fr = f"{t.funding_rate * 100:.4f}%" if t.funding_rate is not None else "-"
            tags = "、".join(t.tags) if t.tags else "-"
            lines.append(
                f"| {t.symbol} | {t.last_price} | {t.change_24h_pct:+.2f}% | {t.range_24h_pct:.2f}% | "
                f"{t.quote_volume_24h / 1e6:,.1f}M | {fr} | {tags} |"
            )

    _tbl("综合活跃异动榜（含妖币与极端费率）", res.top_opportunities)
    _tbl("24h 涨幅榜", res.gainers)
    _tbl("24h 跌幅榜", res.losers)
    _tbl("极端资金费率榜", res.extreme_funding)
    return "\n".join(lines)


def format_sizing(r: SizingReport) -> str:
    lines = [
        f"### 小资金合约仓位与费率试算 `{r.symbol}` ({r.side})",
        f"- **账户净值**: `{r.equity_usdt:.2f} USDT` | **目标风险**: `{r.risk_usdt:.2f} USDT` | **实际止损风险**: `{r.effective_risk_usdt:.2f} USDT`",
        f"- **价格点位**: 入场 `{r.entry_price}` | 止损 `{r.stop_price}` (距离 `{r.stop_distance_pct:.2f}%`) | 止盈 `{r.take_profit_price if r.take_profit_price is not None else '-'}`",
        f"- **交易所规则**: `stepSize={r.step_size}` | `tickSize={r.tick_size}` | `minQty={r.min_qty}` | `minNotional={r.min_notional_usdt} USDT`",
        f"- **建议下单**: 数量 `{r.quantity}` | 名义价值 `{r.notional_usdt:.2f} USDT` | 建议杠杆 `{r.recommended_leverage}x` | 占用保证金 `{r.required_margin_usdt:.2f} USDT`",
        f"- **双边手续费估算**: Maker `{r.maker_fee_roundtrip_usdt:.4f} U` (占风险 `{r.maker_fee_pct_of_risk:.1f}%`) | Taker `{r.taker_fee_roundtrip_usdt:.4f} U` (占风险 `{r.taker_fee_pct_of_risk:.1f}%`)",
    ]
    if r.gross_rr is not None:
        lines.append(
            f"- **盈亏比 (R:R)**: 毛盈亏比 `{r.gross_rr:.2f}:1` | 扣Maker费净 `{r.net_rr_maker:.2f}:1` | 扣Taker费净 `{r.net_rr_taker:.2f}:1`"
        )
    for w in r.warnings:
        lines.append(f"- ⚠️ {w}")
    return "\n".join(lines)


def format_profile(profile: BrainProfile) -> str:
    lines = [
        "### 决策大脑账户画像 (`brain_profile.json`)",
        f"- **风格**: `{profile.account_style}` | **默认单笔风险**: `{profile.default_risk_pct:.1f}%` | **软上限**: `{profile.soft_max_risk_pct:.1f}%`",
        f"- **执行偏好**: 优先Maker=`{profile.prefer_maker}` | 强制交易所硬止损=`{profile.always_attach_exchange_sl}` | 连亏复盘提醒=`{profile.consecutive_loss_hint}`笔 | 手续费占比警示=`{profile.fee_drag_warning_pct:.1f}%`",
    ]
    for n in profile.notes:
        lines.append(f"- {n}")
    return "\n".join(lines)


def format_theses(theses: list[ThesisItem]) -> str:
    if not theses:
        return "暂无观察剧本。"
    lines = ["### 观察剧本账本 (`watchlist_thesis.json`)"]
    for t in theses:
        trig = f"{t.trigger_direction} {t.trigger_price}" if t.trigger_price is not None else t.trigger_condition
        inv = f"{t.invalidation_price}" if t.invalidation_price is not None else "-"
        tgt = f"{t.target_price}" if t.target_price is not None else "-"
        lines.append(
            f"- `{t.thesis_id}` `[{t.status}]` **{t.symbol} {t.bias}** | 触发: `{trig}` | 失效: `{inv}` | 目标: `{tgt}` | {t.trigger_condition}"
        )
    return "\n".join(lines)


def format_journal(entries: list[JournalEntry], stats: dict[str, Any] | None = None) -> str:
    lines = ["### 交易与决策复盘日志 (`trade_journal.jsonl`)"]
    if stats:
        lines.append(
            f"- **统计**: 总计 `{stats['total_entries']}` (未平 `{stats['open_count']}` / 已平 `{stats['closed_count']}`) | "
            f"胜 `{stats['wins']}` / 负 `{stats['losses']}` | 当前连亏 `{stats['consecutive_losses']}` 笔 | "
            f"已记录净盈亏 `{stats['net_pnl_usdt']:+.2f} USDT` | 手续费 `{stats['total_fees_usdt']:.2f} USDT`"
        )
    if not entries:
        lines.append("- 暂无日志条目。")
        return "\n".join(lines)
    for e in entries:
        pnl = f"{e.realized_pnl_usdt:+.2f}U" if e.realized_pnl_usdt is not None else "-"
        lines.append(
            f"- `{e.entry_id}` `[{e.status}]` `{e.timestamp_utc}` **{e.symbol} {e.side}** "
            f"entry=`{e.entry_price or '-'}` SL=`{e.stop_price or '-'}` TP=`{e.target_price or '-'}` pnl=`{pnl}` | "
            f"逻辑: {e.thesis or '-'} | 教训: {e.lesson or '-'}"
        )
    return "\n".join(lines)


def format_trades(income_rows: list[dict[str, Any]], user_trades: list[dict[str, Any]] | None = None) -> str:
    lines = ["### 近期合约资金与成交流水"]
    if not income_rows:
        lines.append("- 暂无合约流水。")
    else:
        lines.append("| 类型 | 标的 | 金额 | 资产 | 时间戳 |")
        lines.append("| :--- | :--- | ---: | :--- | :--- |")
        for row in income_rows[:30]:
            lines.append(
                f"| {row.get('incomeType', '-')} | {row.get('symbol') or '-'} | "
                f"{float(row.get('income', 0.0)):+.4f} | {row.get('asset', 'USDT')} | {row.get('time', '-')} |"
            )
    if user_trades:
        lines.append("")
        lines.append("#### 指定标的逐笔成交")
        lines.append("| 标的 | 方向 | 成交价 | 数量 | 已实现盈亏 | 手续费 | Maker |")
        lines.append("| :--- | :--- | ---: | ---: | ---: | ---: | :--- |")
        for tr in user_trades[-20:]:
            lines.append(
                f"| {tr.get('symbol')} | {tr.get('side')} | {tr.get('price')} | {tr.get('qty')} | "
                f"{float(tr.get('realizedPnl', 0.0)):+.4f} | {tr.get('commission')} {tr.get('commissionAsset', '')} | {tr.get('maker')} |"
            )
    return "\n".join(lines)


def format_brief(brief: dict[str, Any]) -> str:
    snap = AccountSnapshot.model_validate(brief["snapshot"])
    prof = BrainProfile.model_validate(brief["profile"])
    fng = brief.get("fear_and_greed")
    j_stats = brief.get("journal_stats", {})
    lines = [
        f"### 决策大脑全景简报 ({brief['generated_at']})",
        f"- **账户净值**: `{snap.total_equity_usdt:,.2f} USDT` (合约可用 `{snap.futures_available_usdt:,.2f}` | 持仓 `{len(snap.futures_positions)}` 笔) | "
        f"**当前参考单笔风险 ({prof.default_risk_pct:.0f}%)**: 约 `{brief['suggested_risk_usdt']:.2f} USDT`",
    ]
    if fng:
        prev = f" (前值 {fng['previous_value']})" if fng.get("previous_value") is not None else ""
        lines.append(f"- **市场情绪 (Fear & Greed)**: `{fng['value']}` ({fng['classification']}){prev}")
    if snap.income_24h:
        lines.append(
            f"- **近24h流水**: 已实现 `{snap.income_24h.realized_pnl:+.2f}` | 资金费 `{snap.income_24h.funding_fee:+.2f}` | 手续费 `{snap.income_24h.commission:+.2f}` | 净计 `{snap.income_24h.net_total:+.2f} USDT`"
        )
    lines.append(
        f"- **复盘统计**: 已平 `{j_stats.get('closed_count', 0)}` 笔 (胜 `{j_stats.get('wins', 0)}` / 负 `{j_stats.get('losses', 0)}` | 连亏 `{j_stats.get('consecutive_losses', 0)}` 笔)"
    )

    if brief.get("thesis_events"):
        lines.append("")
        lines.append("#### 剧本状态变化")
        for ev in brief["thesis_events"]:
            lines.append(f"- `[{ev['event']}]` **{ev['symbol']}** (`{ev['thesis_id']}`): {ev['detail']}")

    if brief.get("active_theses"):
        lines.append("")
        lines.append("#### 活跃观察剧本")
        for t in brief["active_theses"]:
            lines.append(
                f"- `{t['thesis_id']}` **{t['symbol']} {t['bias']}**: {t['trigger_condition']} "
                f"(触发={t.get('trigger_price') or '-'}, 失效={t.get('invalidation_price') or '-'}, 目标={t.get('target_price') or '-'})"
            )

    if brief.get("journal_recent"):
        lines.append("")
        lines.append("#### 最近复盘记录")
        for j in brief["journal_recent"]:
            lines.append(
                f"- `{j['entry_id']}` `[{j['status']}]` {j['symbol']} {j['side']} pnl=`{j.get('realized_pnl_usdt')}` | {j.get('lesson') or j.get('thesis') or '-'}"
            )

    if snap.futures_positions:
        lines.append("")
        lines.append("#### 当前持仓")
        for p in snap.futures_positions:
            lines.append(
                f"- **{p.symbol} {p.side} ({p.leverage}x)**: 数量 `{p.quantity}` | 开仓 `{p.entry_price}` | "
                f"标记 `{p.mark_price}` | 强平 `{p.liquidation_price}` ({p.liquidation_distance_pct}%) | "
                f"浮盈亏 `{p.unrealized_pnl:+.2f}` | SL={p.stop_loss_prices or '无'}"
            )

    if snap.alerts:
        lines.append("")
        lines.append("#### 风险告警")
        for a in snap.alerts:
            lines.append(f"- `[{a.level}]` `{a.code}` {a.message}")

    scan = brief.get("market_scan")
    if scan:
        lines.append("")
        lines.append("#### 全市场活跃扫描 Top 机会")
        lines.append("| 合约 | 现价 | 24h涨跌 | 24h振幅 | 成交额(百万U) | 费率 | 标签 |")
        lines.append("| :--- | ---: | ---: | ---: | ---: | ---: | :--- |")
        for t in scan.get("top_opportunities", []):
            fr = f"{t['funding_rate'] * 100:.4f}%" if t.get("funding_rate") is not None else "-"
            lines.append(
                f"| {t['symbol']} | {t['last_price']} | {t['change_24h_pct']:+.2f}% | {t['range_24h_pct']:.2f}% | "
                f"{t['quote_volume_24h'] / 1e6:,.1f}M | {fr} | {'、'.join(t.get('tags', [])) or '-'} |"
            )

    if snap.market_context:
        lines.append("")
        for ctx in snap.market_context.values():
            lines.append(format_market_context(ctx))
            lines.append("")

    return "\n".join(lines).strip()


def format_annotations(items: list[ChartPlanOverlay]) -> str:
    if not items:
        return "暂无 AI 图表画线方案。"
    lines = ["### AI 图表画线方案 (`chart_annotations.json`)"]
    for a in items:
        lines.append(
            f"- `{a.annotation_id}` **{a.symbol} [{a.bias}] ({a.interval})** — {a.title} | "
            f"入场 `{a.entry_price or '-'}` 止损 `{a.stop_loss or '-'}` 止盈 `{a.take_profit or '-'}` "
            f"| 路径点 `{len(a.forecast_path)}` 个 | 关键位 `{len(a.key_levels)}` 条"
        )
    return "\n".join(lines)
