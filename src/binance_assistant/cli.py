from __future__ import annotations

import argparse
import inspect
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx

from .annotations import AnnotationStore, parse_forecast_path, parse_key_levels
from .brain import BrainStore, build_decision_brief
from .client import (
    AuthorizationGateError,
    BinanceApiError,
    BinanceClient,
    TradingDisabledError,
)
from .cockpit import run_cockpit
from .config import DEFAULT_ENV_FILE, PROJECT_ROOT, Settings, load_settings
from .formatter import (
    format_alerts,
    format_annotations,
    format_brief,
    format_doctor,
    format_history,
    format_journal,
    format_market_context,
    format_plan,
    format_profile,
    format_scan,
    format_sizing,
    format_snapshot,
    format_theses,
    format_trades,
)
from .planner import (
    ActionPlanner,
    PlanNotFoundError,
    PlanValidationError,
    RiskGuardrailError,
    load_active_guards,
)
from .scanner import MarketScanner
from .sentinel import parse_watch_levels, run_sentinel
from .sizing import PositionSizer
from .snapshot import SnapshotService
from .state_store import default_state_store
from .watcher import run_watch_loop, run_watch_once


def _run_doctor(settings: Settings, as_json: bool = False) -> int:
    report: dict[str, Any] = {
        "environment": settings.environment_name,
        "env_path": str(DEFAULT_ENV_FILE),
        "env_exists": DEFAULT_ENV_FILE.exists(),
        "masked_api_key": settings.masked_api_key(),
        "proxy_url": settings.proxy_url,
        "allow_trading": settings.allow_trading,
        "spot_url": settings.effective_spot_base_url,
        "futures_url": settings.effective_futures_base_url,
        "spot_ping": "",
        "futures_ping": "",
        "time_sync": None,
        "permission_audit": None,
        "permission_error": None,
    }
    with BinanceClient(settings) as client:
        try:
            client.ping_spot()
            report["spot_ping"] = "OK"
        except BinanceApiError as exc:
            report["spot_ping"] = str(exc)

        try:
            client.ping_futures()
            report["futures_ping"] = "OK"
        except BinanceApiError as exc:
            report["futures_ping"] = str(exc)

        if report["spot_ping"] == "OK" or report["futures_ping"] == "OK":
            try:
                report["time_sync"] = client.sync_time()
            except BinanceApiError:
                pass

        if not settings.has_credentials:
            report["permission_error"] = "未配置 BINANCE_API_KEY / BINANCE_API_SECRET，跳过私有验权。"
        else:
            try:
                raw = client.get_api_restrictions()
                warnings: list[str] = []
                if raw.get("enableWithdrawals"):
                    warnings.append("API 开启了提现权限（高危），建议立即关闭。")
                if not raw.get("ipRestrict"):
                    warnings.append("API 未绑定 IP 白名单，建议绑定固定出口 IP。")
                report["permission_audit"] = {
                    "ip_restrict": bool(raw.get("ipRestrict", False)),
                    "enable_reading": bool(raw.get("enableReading", False)),
                    "enable_spot_and_margin": bool(raw.get("enableSpotAndMarginTrading", False)),
                    "enable_futures": bool(raw.get("enableFutures", False)),
                    "enable_withdrawals": bool(raw.get("enableWithdrawals", False)),
                    "warnings": warnings,
                }
            except BinanceApiError as exc:
                report["permission_error"] = str(exc)

    if as_json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        print(format_doctor(report))
    return 0


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ba",
        description="Binance Assistant — 只读观测、多周期分析与口头授权执行工具",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_doc = sub.add_parser("doctor", help="检查本地配置、代理连通性与 API 权限安全审计")
    p_doc.add_argument("--json", action="store_true", help="输出 JSON")

    p_snap = sub.add_parser("snapshot", help="采集并展示当前全账户全景快照与市场上下文")
    p_snap.add_argument("--symbols", default="", help="额外关注的交易对，逗号分隔")
    p_snap.add_argument("--no-market", action="store_true", help="跳过 K 线与行情上下文")
    p_snap.add_argument("--no-save", action="store_true", help="不落盘到 data/")
    p_snap.add_argument("--json", action="store_true", help="输出 JSON")

    p_mkt = sub.add_parser("market", help="查询指定交易对的多周期 K 线指标、资金费率与持仓量")
    p_mkt.add_argument("symbol", help="交易对，如 BTCUSDT")
    p_mkt.add_argument("--intervals", default="15m,1h,4h,1d", help="周期列表，逗号分隔")
    p_mkt.add_argument("--json", action="store_true", help="输出 JSON")

    p_hist = sub.add_parser("history", help="查看近期已落盘的历史快照")
    p_hist.add_argument("--limit", type=int, default=10)
    p_hist.add_argument("--json", action="store_true")

    p_alerts = sub.add_parser("alerts", help="查看近期风控告警记录")
    p_alerts.add_argument("--limit", type=int, default=20)
    p_alerts.add_argument("--json", action="store_true")

    p_watch = sub.add_parser("watch", help="定时观测循环或单次巡检对比")
    p_watch.add_argument("--once", action="store_true", help="仅执行一次观测并对比上次快照")
    p_watch.add_argument("--interval", type=int, default=None, help="轮询间隔秒数")
    p_watch.add_argument("--json", action="store_true")

    p_brief = sub.add_parser("brief", help="生成低Token决策大脑简报（净值+剧本+复盘+恐慌指数+市场扫描+微结构）")
    p_brief.add_argument("--symbols", default="", help="额外关注的交易对，逗号分隔")
    p_brief.add_argument("--top", type=int, default=5, help="市场扫描展示条数")
    p_brief.add_argument("--no-save", action="store_true", help="不落盘快照")
    p_brief.add_argument("--json", action="store_true")

    p_scan = sub.add_parser("scan", help="扫描币安U本位全市场异动、振幅与极端资金费率标的")
    p_scan.add_argument("--min-vol", type=float, default=30_000_000.0, help="最小24h成交额(USDT)")
    p_scan.add_argument("--top", type=int, default=8, help="每榜返回数量")
    p_scan.add_argument("--json", action="store_true")

    p_size = sub.add_parser("size", help="小资金合约仓位、杠杆与Maker/Taker手续费试算")
    p_size.add_argument("symbol", help="合约交易对，如 ETHUSDT")
    p_size.add_argument("--side", required=True, choices=["BUY", "SELL"])
    p_size.add_argument("--stop", required=True, type=float, help="止损价")
    p_size.add_argument("--entry", type=float, default=None, help="入场价（省略则取最新价）")
    p_size.add_argument("--tp", type=float, default=None, help="止盈价（可选，用于算净盈亏比）")
    p_size.add_argument("--risk", type=float, default=None, help="本笔目标最大亏损额(USDT)")
    p_size.add_argument("--equity", type=float, default=None, help="账户净值(USDT，省略自动读取)")
    p_size.add_argument("--max-lev", type=int, default=None, help="最大杠杆上限")
    p_size.add_argument("--json", action="store_true")

    p_trades = sub.add_parser("trades", help="查询近期合约资金流水与指定交易对历史成交")
    p_trades.add_argument("--symbol", default="", help="可选：查询指定合约逐笔成交")
    p_trades.add_argument("--limit", type=int, default=30)
    p_trades.add_argument("--json", action="store_true")

    p_prof = sub.add_parser("profile", help="查看或更新决策大脑账户画像")
    p_prof.add_argument("--risk-pct", type=float, default=None, help="更新默认单笔风险百分比")
    p_prof.add_argument("--soft-max-pct", type=float, default=None, help="更新软上限百分比")
    p_prof.add_argument("--json", action="store_true")

    p_th = sub.add_parser("thesis", help="管理观察剧本（防换窗口失忆）")
    th_sub = p_th.add_subparsers(dest="thesis_action", required=True)
    p_th_ls = th_sub.add_parser("list", help="列出观察剧本")
    p_th_ls.add_argument("--status", default=None)
    p_th_ls.add_argument("--json", action="store_true")

    p_th_add = th_sub.add_parser("add", help="新增条件观察剧本")
    p_th_add.add_argument("--symbol", required=True)
    p_th_add.add_argument("--bias", required=True, choices=["LONG", "SHORT", "NEUTRAL"])
    p_th_add.add_argument("--cond", required=True, help="触发条件描述")
    p_th_add.add_argument("--trigger", type=float, default=None, help="触发价")
    p_th_add.add_argument("--dir", default="NONE", choices=["ABOVE", "BELOW", "NONE"])
    p_th_add.add_argument("--inv", type=float, default=None, help="失效价")
    p_th_add.add_argument("--target", type=float, default=None, help="目标价")
    p_th_add.add_argument("--rationale", default="")

    p_th_cl = th_sub.add_parser("close", help="关闭剧本")
    p_th_cl.add_argument("thesis_id")
    p_th_cl.add_argument("--status", default="CLOSED", choices=["CLOSED", "TRIGGERED", "INVALIDATED"])

    p_jr = sub.add_parser("journal", help="管理交易与决策复盘日志")
    jr_sub = p_jr.add_subparsers(dest="journal_action", required=True)
    p_jr_ls = jr_sub.add_parser("list", help="查看复盘日志与胜率连亏统计")
    p_jr_ls.add_argument("--limit", type=int, default=10)
    p_jr_ls.add_argument("--json", action="store_true")

    p_jr_add = jr_sub.add_parser("add", help="手动记录一笔交易逻辑")
    p_jr_add.add_argument("--symbol", required=True)
    p_jr_add.add_argument("--side", required=True)
    p_jr_add.add_argument("--entry", type=float, default=None)
    p_jr_add.add_argument("--stop", type=float, default=None)
    p_jr_add.add_argument("--target", type=float, default=None)
    p_jr_add.add_argument("--qty", type=float, default=None)
    p_jr_add.add_argument("--thesis", default="")
    p_jr_add.add_argument("--counter", default="")

    p_jr_cl = jr_sub.add_parser("close", help="结算平仓日志并写复盘教训")
    p_jr_cl.add_argument("entry_id")
    p_jr_cl.add_argument("--close-price", type=float, default=None)
    p_jr_cl.add_argument("--pnl", type=float, default=None)
    p_jr_cl.add_argument("--fee", type=float, default=None)
    p_jr_cl.add_argument("--tag", default=None)
    p_jr_cl.add_argument("--lesson", default="")

    p_ck = sub.add_parser("cockpit", help="启动本地币安可视化看盘与 AI 画图驾驶舱 (默认端口 8890)")
    p_ck.add_argument("--host", default="127.0.0.1")
    p_ck.add_argument("--port", type=int, default=8890)
    p_ck.add_argument("--demo", action="store_true", help="零密钥离线演示模式（无需币安 API 即可体验完整实时驾驶舱）")

    p_ann = sub.add_parser("annotate", help="在驾驶舱 K 线图上绘制 AI 预测路径、入场/止损/止盈与关键位")
    ann_sub = p_ann.add_subparsers(dest="ann_action", required=True)
    p_ann_set = ann_sub.add_parser("set", help="写入或更新某个币种的 AI 图表画线")
    p_ann_set.add_argument("--symbol", required=True)
    p_ann_set.add_argument("--bias", required=True, choices=["LONG", "SHORT", "WAIT"])
    p_ann_set.add_argument("--title", required=True)
    p_ann_set.add_argument("--interval", default="15m")
    p_ann_set.add_argument("--summary", default="")
    p_ann_set.add_argument("--counter-risk", default="")
    p_ann_set.add_argument("--entry", type=float, default=None)
    p_ann_set.add_argument("--sl", type=float, default=None)
    p_ann_set.add_argument("--tp", type=float, default=None)
    p_ann_set.add_argument("--tp2", type=float, default=None)
    p_ann_set.add_argument("--qty", type=float, default=None)
    p_ann_set.add_argument("--lev", type=int, default=None)
    p_ann_set.add_argument("--risk", type=float, default=None)
    p_ann_set.add_argument("--rr", type=float, default=None)
    p_ann_set.add_argument("--path", default="", help="预测路径，如 0:1469:现价,4:1459:挂单,20:1517:目标")
    p_ann_set.add_argument("--levels", default="", help="关键价位，如 SUPPORT:1459:支撑,RESISTANCE:1517.7:阻力")
    p_ann_set.add_argument("--valid-hours", type=float, default=None, help="判断有效小时数")
    p_ann_set.add_argument("--style", default="", help="交易级别，如 超短线 / 日内短波段 / 中线波段")
    p_ann_set.add_argument("--tfs", default="", help="分析周期说明，如 4h定势 · 15m入场")
    p_ann_set.add_argument("--hold", default="", help="预计持仓时长，如 约 6~16 小时")
    p_ann_set.add_argument("--hold-max-hours", type=float, default=None, help="预计持仓上限小时数，超时提示重评")
    p_ann_set.add_argument("--be-trigger", type=float, default=None, help="触发移保本的价格（默认约+1R）")
    p_ann_set.add_argument("--be-sl", type=float, default=None, help="移保本后的新止损价（默认入场价含双边手续费）")
    p_ann_set.add_argument("--partial-tp", type=float, default=None, help="第一锁盈/减仓参考价")
    p_ann_set.add_argument("--mgmt-note", default="", help="进场后的动态管理备注")

    p_ann_ls = ann_sub.add_parser("list", help="查看当前已画出的图表标注")
    p_ann_ls.add_argument("--symbol", default="")
    p_ann_ls.add_argument("--json", action="store_true")

    p_ann_clr = ann_sub.add_parser("clear", help="清除全部或指定币种的图表画线")
    p_ann_clr.add_argument("--symbol", default="")

    p_plan = sub.add_parser("plan", help="生成待口头授权的操作预案（只读预演，不下单）")
    plan_sub = p_plan.add_subparsers(dest="plan_action", required=True)

    p_so = plan_sub.add_parser("spot-order", help="现货下单预案")
    p_so.add_argument("--symbol", required=True)
    p_so.add_argument("--side", required=True, choices=["BUY", "SELL"])
    p_so.add_argument("--type", required=True, dest="order_type")
    p_so.add_argument("--qty", type=float, default=None)
    p_so.add_argument("--quote-qty", type=float, default=None)
    p_so.add_argument("--price", type=float, default=None)
    p_so.add_argument("--stop-price", type=float, default=None)
    p_so.add_argument("--tif", default=None)

    p_fo = plan_sub.add_parser("futures-order", help="U本位合约下单预案")
    p_fo.add_argument("--symbol", required=True)
    p_fo.add_argument("--side", required=True, choices=["BUY", "SELL"])
    p_fo.add_argument("--type", required=True, dest="order_type")
    p_fo.add_argument("--qty", type=float, default=None)
    p_fo.add_argument("--price", type=float, default=None)
    p_fo.add_argument("--stop-price", type=float, default=None)
    p_fo.add_argument("--reduce-only", action="store_true")
    p_fo.add_argument("--close-position", action="store_true")
    p_fo.add_argument("--position-side", default=None)
    p_fo.add_argument("--tif", default=None)
    p_fo.add_argument("--activation-price", type=float, default=None, help="TRAILING_STOP_MARKET 激活价")
    p_fo.add_argument("--callback-rate", type=float, default=None, help="TRAILING_STOP_MARKET 回调比例(%%)")
    p_fo.add_argument("--autonomous", action="store_true", help="启用 AI 自主开仓硬护栏校验")

    p_cp = plan_sub.add_parser("close-position", help="合约平仓预案（自动匹配当前持仓方向与数量）")
    p_cp.add_argument("--symbol", required=True)
    p_cp.add_argument("--position-side", default=None)
    p_cp.add_argument("--type", default="MARKET", dest="order_type", choices=["MARKET", "LIMIT"])
    p_cp.add_argument("--price", type=float, default=None)

    p_msl = plan_sub.add_parser("move-sl", help="安全移动合约止损预案（先挂新止损再撤旧单，零裸奔窗口）")
    p_msl.add_argument("--symbol", required=True)
    p_msl.add_argument("--sl", type=float, default=None, help="自定义新止损触发价")
    p_msl.add_argument("--breakeven", action="store_true", help="自动按开仓价+手续费缓冲移至保本")
    p_msl.add_argument("--fee-buffer-bps", type=float, default=12.0, help="保本手续费缓冲(bps，默认12bps=0.12%%)")
    p_msl.add_argument("--position-side", default=None)

    p_co = plan_sub.add_parser("cancel-order", help="撤销单笔挂单预案")
    p_co.add_argument("--market", required=True, choices=["SPOT", "FUTURES"])
    p_co.add_argument("--symbol", required=True)
    p_co.add_argument("--order-id", required=True, type=int)

    p_ca = plan_sub.add_parser("cancel-all", help="撤销指定交易对全部挂单预案")
    p_ca.add_argument("--market", required=True, choices=["SPOT", "FUTURES"])
    p_ca.add_argument("--symbol", required=True)

    p_lev = plan_sub.add_parser("set-leverage", help="调整合约杠杆预案")
    p_lev.add_argument("--symbol", required=True)
    p_lev.add_argument("--leverage", required=True, type=int)

    p_mt = plan_sub.add_parser("set-margin-type", help="调整合约保证金模式预案")
    p_mt.add_argument("--symbol", required=True)
    p_mt.add_argument("--margin-type", required=True, choices=["ISOLATED", "CROSSED"])

    p_tr = plan_sub.add_parser("transfer", help="现货与U本位合约间内部划转预案")
    p_tr.add_argument("--type", required=True, dest="transfer_type", choices=["MAIN_UMFUTURE", "UMFUTURE_MAIN"])
    p_tr.add_argument("--asset", default="USDT")
    p_tr.add_argument("--amount", required=True, type=float)

    p_br = plan_sub.add_parser("bracket", help="合约开仓+交易所硬止损/止盈组合预案")
    p_br.add_argument("--symbol", required=True)
    p_br.add_argument("--side", required=True, choices=["BUY", "SELL"])
    p_br.add_argument("--type", default="LIMIT", dest="order_type", choices=["LIMIT", "MARKET"])
    p_br.add_argument("--qty", required=True, type=float)
    p_br.add_argument("--price", type=float, default=None)
    p_br.add_argument("--sl", required=True, type=float, help="交易所硬止损触发价")
    p_br.add_argument("--tp", type=float, default=None, help="可选止盈触发价")
    p_br.add_argument("--partial-tp", type=float, default=None, help="可选第一锁盈位（自动平半仓）")
    p_br.add_argument("--partial-ratio", type=float, default=0.5, help="第一锁盈平仓比例(默认0.5)")
    p_br.add_argument("--tif", default="GTX", help="限价默认 GTX(Post-Only Maker)")
    p_br.add_argument("--position-side", default=None, help="双向持仓方向 LONG/SHORT（省略自动检测）")
    p_br.add_argument("--expire-hours", type=float, default=None, help="限价单超期未成交自动撤单小时数")
    p_br.add_argument("--thesis", default="", help="开仓逻辑记录")
    p_br.add_argument("--counter", default="", help="反方风险点")
    p_br.add_argument("--atr-1h-pct", type=float, default=None, help="可选 1h ATR%%（省略时自动按需 1 次 1h K线补算）")
    p_br.add_argument("--autonomous", action="store_true", help="启用 AI 自主开仓硬护栏(v7 四阶曲线 / 常规3槽+C轨1槽+黄金双槽 / -15%%日熔断)")

    p_fa = plan_sub.add_parser("from-ann", help="直接从驾驶舱现存 AI 方案一键生成限价组合预案")
    p_fa.add_argument("symbol", help="合约交易对，如 ETCUSDT")
    p_fa.add_argument("--tif", default="GTX", help="限价默认 GTX(Post-Only Maker)")
    p_fa.add_argument("--position-side", default=None, help="双向持仓方向 LONG/SHORT（省略自动检测）")
    p_fa.add_argument("--expire-hours", type=float, default=None, help="覆盖自动计算的保质期小时数")
    p_fa.add_argument("--autonomous", action="store_true", help="启用 AI 自主开仓硬护栏(v7 四阶曲线 / 常规3槽+C轨1槽+黄金双槽 / -15%%日熔断)")

    p_plans = sub.add_parser("plans", help="列出历史与待确认预案")
    p_plans.add_argument("--status", default=None)
    p_plans.add_argument("--json", action="store_true")

    p_exec = sub.add_parser("execute", help="凭口头授权记录执行指定预案")
    p_exec.add_argument("plan_id")
    p_exec.add_argument("--approve", required=True, help="您的口头授权说明文本")
    p_exec.add_argument("--json", action="store_true")

    p_rej = sub.add_parser("reject", help="拒绝/取消待执行预案")
    p_rej.add_argument("plan_id")
    p_rej.add_argument("--reason", default="用户取消")

    p_guard = sub.add_parser("guard-order", help="守护待成交限价单，成交后秒级自动挂硬止损与止盈")
    p_guard.add_argument("--symbol", required=True)
    p_guard.add_argument("--order-id", required=True, type=int)
    p_guard.add_argument("--side", required=True, choices=["BUY", "SELL"])
    p_guard.add_argument("--sl", required=True, type=float)
    p_guard.add_argument("--tp", type=float, default=None)
    p_guard.add_argument("--partial-tp", type=float, default=None, help="可选第一锁盈位（成交后自动挂半仓止盈）")
    p_guard.add_argument("--partial-ratio", type=float, default=0.5, help="第一锁盈平仓比例(默认0.5)")
    p_guard.add_argument("--position-side", default=None)
    p_guard.add_argument("--interval", type=float, default=3.0)
    p_guard.add_argument("--max-hours", type=float, default=12.0)
    p_guard.add_argument("--expire-hours", type=float, default=None, help="超期未成交自动撤单小时数")
    p_guard.add_argument("--be-trigger", type=float, default=None, help="成交后激活追踪与保本(+1R)的触发价")
    p_guard.add_argument("--be-sl", type=float, default=None, help="保本后的新止损价")
    p_guard.add_argument("--lock-trigger", type=float, default=None, help="可选二段阶梯锁盈触发价")
    p_guard.add_argument("--lock-sl", type=float, default=None, help="可选二段阶梯锁盈止损价")
    p_guard.add_argument("--trail-cb", type=float, default=None, help="成交后自动补挂云端追踪回调比例(%%)")
    p_guard.add_argument("--trail-cb2", type=float, default=None, help="拆半追踪第二半仓回调比例(%%)")
    p_guard.add_argument("--watch-be", action="store_true", help="成交并挂齐云端保护后在同一进程直接切入1秒guard-be")
    p_guard.add_argument("--detach", action="store_true", help="作为独立 Windows 后台进程运行，IDE 重启不掉线")
    p_guard.add_argument("--approve", required=True, help="口头授权说明")

    p_oco = sub.add_parser(
        "guard-oco",
        help="槽位赛马 OCO 守护：同时盯多笔待成交限价单，任一成交后秒撤同组兄弟单并自动挂齐硬损/止盈/追踪与8890保本",
    )
    p_oco.add_argument("--spec-file", required=True, help="包含候选订单 JSON 数组的配置文件路径")
    p_oco.add_argument("--max-fills", type=int, default=1, help="槽位容量上限（默认 1，达标立即撤其余单）")
    p_oco.add_argument("--group-id", default=None, help="可选赛马组标识")
    p_oco.add_argument("--interval", type=float, default=3.0, help="轮询间隔秒数（默认 3.0s，逐币种查询 weight=1 防 418）")
    p_oco.add_argument("--expire-hours", type=float, default=6.0, help="超期未成交全部自动撤单小时数")
    p_oco.add_argument("--no-cockpit-be", action="store_true", help="成交后不自动注册 8890 保本守护")
    p_oco.add_argument("--local", action="store_true", help="强制在当前进程运行，不委派给 8890 驾驶舱")
    p_oco.add_argument("--approve", required=True, help="口头授权说明")

    p_gbe = sub.add_parser("guard-be", help="每秒轻量轮询零Token自动保本/阶梯锁盈/平仓清孤儿单守护")
    p_gbe.add_argument("--symbol", required=True)
    p_gbe.add_argument("--be-trigger", type=float, default=None, help="触发移保本的价格(+1.5R)")
    p_gbe.add_argument("--be-sl", type=float, default=None, help="保本后的新止损价(省略则自动按开仓价+手续费计算)")
    p_gbe.add_argument("--half-risk-trigger", type=float, default=None, help="Step-1 半险止损触发价(+1.2R，启用 M2_Champ 4 态策略)")
    p_gbe.add_argument("--half-risk-sl", type=float, default=None, help="Step-1 半险新止损价(-0.4R，启用 M2_Champ 4 态策略)")
    p_gbe.add_argument("--chandelier-k", type=float, default=None, help="Chandelier 追踪 1h ATR 倍数(默认按周期如 2.5，启用 M2_Champ 4 态策略)")
    p_gbe.add_argument("--horizon", default=None, choices=["SHORT", "MID", "LONG"], help="交易周期 SHORT/MID/LONG(启用 M2_Champ 4 态策略委派 8890)")
    p_gbe.add_argument("--lock-trigger", type=float, default=None, help="可选阶梯锁盈触发价")
    p_gbe.add_argument("--lock-sl", type=float, default=None, help="可选阶梯锁盈止损价")
    p_gbe.add_argument("--position-side", default=None)
    p_gbe.add_argument("--fee-buffer-bps", type=float, default=12.0)
    p_gbe.add_argument("--interval", type=float, default=1.0, help="轮询间隔（秒，默认 1 秒，轻量级 markPrice 轮询）")
    p_gbe.add_argument("--max-hours", type=float, default=72.0)
    p_gbe.add_argument("--no-clean-orphans", action="store_true")
    p_gbe.add_argument("--local", action="store_true", help="强制在当前进程运行，不委派给 8890 驾驶舱")
    p_gbe.add_argument("--detach", action="store_true", help="作为独立 Windows 后台进程运行，IDE 重启不掉线")
    p_gbe.add_argument("--approve", required=True, help="口头授权说明")

    p_ep = sub.add_parser(
        "exit-plan",
        help="生成 M2_Champ 4 步动态退出计划（自动拉 1h ATR + 4h ADX + 交易规则与 100U 折叠校验），可选 --apply 下发 8890",
    )
    p_ep.add_argument("--symbol", required=True, help="合约交易对，如 BTCUSDT / ETHUSDT")
    p_ep.add_argument("--side", required=True, choices=["LONG", "SHORT", "BUY", "SELL"], help="持仓方向 LONG/SHORT")
    p_ep.add_argument("--entry", required=True, type=float, help="入场价")
    p_ep.add_argument("--sl", required=True, type=float, help="初始硬止损价")
    p_ep.add_argument("--horizon", default="MID", choices=["SHORT", "MID", "LONG"], help="交易周期（默认 MID）")
    p_ep.add_argument("--qty", type=float, default=None, help="仓位数量（省略则取实盘持仓或按净值参考估算）")
    p_ep.add_argument("--equity", type=float, default=None, help="账户净值 USDT（用于 100U 物理折叠校验，省略自动读取或默认 100U）")
    p_ep.add_argument("--fee-buffer-bps", type=float, default=18.0, help="保本手续费缓冲 bps（默认 18bps=0.18%%）")
    p_ep.add_argument("--apply", action="store_true", help="直接下发至 8890 /api/exit-policies 启动实时托管")
    p_ep.add_argument("--approve", default="", help="--apply 时的授权说明")
    p_ep.add_argument("--no-shadow", action="store_true", help="--apply 时不自动创建 1:1 LEGACY_FIXED_BE 对照影子单")
    p_ep.add_argument("--host", default="127.0.0.1")
    p_ep.add_argument("--port", type=int, default=8890)
    p_ep.add_argument("--json", action="store_true", help="输出 JSON")

    p_prot = sub.add_parser(
        "protect",
        help="单进程极速补齐实盘全套保护(硬止损+两段止盈+云端追踪)，可选直接切入1秒guard-be守护",
    )
    p_prot.add_argument("--symbol", required=True)
    p_prot.add_argument("--sl", required=True, type=float, help="硬止损触发价（优先 0.5 秒内打上云端）")
    p_prot.add_argument("--tp1", type=float, default=None, help="可选半仓第一止盈触发价")
    p_prot.add_argument("--tp2", type=float, default=None, help="可选终极全平止盈触发价")
    p_prot.add_argument("--tp1-ratio", type=float, default=0.5, help="TP1 减仓比例(默认0.5)")
    p_prot.add_argument("--be-trigger", type=float, default=None, help="保本+1R触发价（仅显式传 --trail-cb 时才透传作云端追踪 activatePrice）")
    p_prot.add_argument("--be-sl", type=float, default=None, help="保本后的新止损价")
    p_prot.add_argument("--trail-cb", type=float, default=None, help="云端追踪委托回调比例(%%，如 0.6 或 2.4)")
    p_prot.add_argument("--trail-cb2", type=float, default=None, help="拆半追踪第二半仓回调比例(%%，默认 trail-cb + 0.1)")
    p_prot.add_argument("--lock-trigger", type=float, default=None, help="可选阶梯锁盈触发价")
    p_prot.add_argument("--lock-sl", type=float, default=None, help="可选阶梯锁盈止损价")
    p_prot.add_argument("--position-side", default=None)
    p_prot.add_argument("--replace-sl", action="store_true", help="若已有旧硬止损，先挂新止损再撤旧单")
    p_prot.add_argument("--watch", action="store_true", help="挂齐云端单后在同一进程无缝切入1秒guard-be守护")
    p_prot.add_argument("--interval", type=float, default=1.0, help="guard-be 轮询间隔（秒，默认 1 秒）")
    p_prot.add_argument("--max-hours", type=float, default=72.0)
    p_prot.add_argument("--fee-buffer-bps", type=float, default=12.0)
    p_prot.add_argument("--approve", required=True, help="口头授权说明")

    p_st = sub.add_parser("status", help="1秒快速核对实盘持仓、遗留挂单与当前 AI 方案")
    p_st.add_argument("--full", action="store_true", help="包含现货/资金/理财账户完整快照")
    p_st.add_argument("--json", action="store_true")

    p_qo = sub.add_parser(
        "quick-order",
        help="一枪直达快轨下单：自动算仓+写驾驶舱画线+自主护栏+立即下单，可选 --watch 直接守护成交→云端追踪→1秒保本",
    )
    p_qo.add_argument("--symbol", required=True)
    p_qo.add_argument("--side", required=True, choices=["BUY", "SELL"])
    p_qo.add_argument("--entry", required=True, type=float, help="入场限价（或市价单参考价）")
    p_qo.add_argument("--sl", required=True, type=float, help="硬止损价")
    p_qo.add_argument("--tp", type=float, default=None, help="终极全平止盈价(TP2)")
    p_qo.add_argument("--partial-tp", type=float, default=None, help="半仓锁盈触发价(TP1)")
    p_qo.add_argument("--partial-ratio", type=float, default=0.5)
    p_qo.add_argument("--qty", type=float, default=None, help="可选指定数量（省略则按 --risk 自动反算）")
    p_qo.add_argument("--risk", type=float, default=None, help="目标止损风险含费(USDT，autonomous 按 v7 四阶曲线自动分级)")
    p_qo.add_argument("--lev", type=int, default=None)
    p_qo.add_argument("--tif", default="GTX", choices=["GTX", "GTC", "IOC", "FOK"])
    p_qo.add_argument("--type", default="LIMIT", choices=["LIMIT", "MARKET"])
    p_qo.add_argument("--position-side", default=None)
    p_qo.add_argument("--expire-hours", type=float, default=3.0)
    p_qo.add_argument("--autonomous", action="store_true", help="启用 AI 自主开仓硬护栏(v7 四阶曲线 / 常规3槽+C轨1槽+黄金双槽 / -15%%日熔断)")
    p_qo.add_argument("--core-slot", action="store_true", help="启用独立长线底仓槽(C轨：仅>=80U、全仓杠杆<=50x由硬止损5%%-6%%控风险、不占A/B槽位、全账户限1笔)")
    p_qo.add_argument("--no-annotate", action="store_true", help="跳过写入驾驶舱画线")
    p_qo.add_argument("--title", default="")
    p_qo.add_argument("--summary", default="")
    p_qo.add_argument("--counter-risk", default="")
    p_qo.add_argument("--interval", default="15m")
    p_qo.add_argument("--style", default="日内短波段")
    p_qo.add_argument("--tfs", default="4h定势 · 1h看强弱 · 15m入场")
    p_qo.add_argument("--hold", default="约 3~12 小时")
    p_qo.add_argument("--hold-max-hours", type=float, default=12.0)
    p_qo.add_argument("--be-trigger", type=float, default=None, help="保本+1R触发价（仅显式传 --trail-cb 时才透传作云端追踪激活价）")
    p_qo.add_argument("--be-sl", type=float, default=None)
    p_qo.add_argument("--lock-trigger", type=float, default=None)
    p_qo.add_argument("--lock-sl", type=float, default=None)
    p_qo.add_argument("--trail-cb", type=float, default=None, help="云端追踪回调比例(%%)")
    p_qo.add_argument("--trail-cb2", type=float, default=None)
    p_qo.add_argument("--path", default="")
    p_qo.add_argument("--levels", default="")
    p_qo.add_argument("--mgmt-note", default="")
    p_qo.add_argument("--watch", action="store_true", help="下单后在同一进程直接进入挂单/持仓全自动守护")
    p_qo.add_argument("--watch-interval", type=float, default=3.0)
    p_qo.add_argument("--card-id", default=None, help="可选绑定 v8 决策前记录卡 ID（Batch C）")
    p_qo.add_argument(
        "--on-card-mismatch",
        default="reject",
        choices=["reject", "reissue"],
        help="显式传 --card-id 但下单前重算参数/风险与卡片不一致时的策略：reject(默认拦截) 或 reissue(生成修订卡)",
    )
    p_qo.add_argument("--json", action="store_true")
    p_qo.add_argument("--approve", required=True, help="口头授权说明")

    p_qc = sub.add_parser(
        "quick-cancel",
        help="一枪撤单并清理本地守护记录与驾驶舱画线",
    )
    p_qc.add_argument("--symbol", required=True)
    p_qc.add_argument("--order-id", required=True, type=int)
    p_qc.add_argument("--algo", action="store_true", help="明确指定为条件单(algoOrder)")
    p_qc.add_argument("--clear-ann", action="store_true", help="同步清除该币种驾驶舱标注")
    p_qc.add_argument("--json", action="store_true")
    p_qc.add_argument("--approve", required=True, help="口头授权说明")

    p_rc = sub.add_parser("risk-check", help="核对今日(北京时间)实盘净盈亏与自主开仓 -15%% 日熔断状态")
    p_rc.add_argument("--daily-limit", type=float, default=None, help="可选覆盖自主开仓日内亏损熔断阈值(默认按 v7 四阶曲线 -15%% 自动计算)")
    p_rc.add_argument("--json", action="store_true")

    p_pulse = sub.add_parser(
        "pulse",
        help="主动活水脉搏体检：一次性核查持仓回吐、在途限价单成交率/踏空/漂移，支持 --view facts|legacy",
    )
    p_pulse.add_argument("--top", type=int, default=4)
    p_pulse.add_argument("--boot", action="store_true", help="输出新会话零漂移 DNA 水合简报（规则/风控/活跃假设）")
    p_pulse.add_argument(
        "--view",
        default=None,
        choices=["legacy", "facts"],
        help="输出视图模式：facts(v8 纯客观事实层) 或 legacy(v7 旧版)；省略读 DESK_DEFAULT_PULSE_VIEW(默认 legacy)",
    )
    p_pulse.add_argument("--persist-snapshot", action="store_true", help="将 facts 快照落盘至 data/fact_snapshots/ 供 research evidence 复核")
    p_pulse.add_argument("--no-tg", action="store_true", help="跳过公开 TG 频道只读同步")
    p_pulse.add_argument("--json", action="store_true")

    p_res = sub.add_parser(
        "research",
        help="Apex Desk OS v8 按需只读研究工具（structure / flow / scenario / evidence · 严格零交易写入）",
    )
    res_sub = p_res.add_subparsers(dest="research_action", required=True)

    p_rs = res_sub.add_parser("structure", help="查询多周期双侧结构位、EMA、ATR 与大周期墙体（严格只读）")
    p_rs.add_argument("symbol", help="合约交易对，如 BTCUSDT")
    p_rs.add_argument("--intervals", default="15m,1h,4h,1d", help="逗号分隔周期")
    p_rs.add_argument("--as-of", default=None, help="可选 UTC 截止时刻 ISO8601")
    p_rs.add_argument("--max-requests", type=int, default=12)
    p_rs.add_argument("--json", action="store_true")

    p_rf = res_sub.add_parser("flow", help="查询盘口点差、资金费、基差、OI、账户与大户多空比（历史时刻不伪造盘口）")
    p_rf.add_argument("symbol", help="合约交易对，如 ETHUSDT")
    p_rf.add_argument("--as-of", default=None, help="可选 UTC 截止时刻 ISO8601")
    p_rf.add_argument("--max-requests", type=int, default=8)
    p_rf.add_argument("--json", action="store_true")

    p_rsc = res_sub.add_parser("scenario", help="双向对称情景成本/滑点/增量风险/打平胜率试算（不生成计划，不虚构期望值）")
    p_rsc.add_argument("symbol", help="合约交易对")
    p_rsc.add_argument("--direction", required=True, choices=["LONG", "SHORT"])
    p_rsc.add_argument("--entry", required=True, type=float)
    p_rsc.add_argument("--sl", required=True, type=float)
    p_rsc.add_argument("--tp", required=True, type=float)
    p_rsc.add_argument("--qty", required=True, type=float)
    p_rsc.add_argument("--horizon-hours", type=float, default=8.0)
    p_rsc.add_argument("--funding-rate", type=float, default=None, help="每 8h 资金费率（小数，如 0.0001）")
    p_rsc.add_argument("--spread-bps", type=float, default=None)
    p_rsc.add_argument("--equity", type=float, default=None)
    p_rsc.add_argument("--current-risk", type=float, default=0.0)
    p_rsc.add_argument("--taker-entry", action="store_true")
    p_rsc.add_argument("--maker-tp", action="store_true")
    p_rsc.add_argument("--json", action="store_true")

    p_rev = res_sub.add_parser("evidence", help="按 snapshot_id 复核已落盘的客观事实证据（自动脱敏凭据）")
    p_rev.add_argument("--snapshot-id", required=True)
    p_rev.add_argument("--symbol", default=None)
    p_rev.add_argument("--field-path", default=None)
    p_rev.add_argument("--json", action="store_true")

    p_dec = sub.add_parser("decision", help="Apex Desk OS v8 决策前记录卡与盲审归档（Batch C）")
    dec_sub = p_dec.add_subparsers(dest="decision_action", required=True)
    p_dec_lock = dec_sub.add_parser("lock", help="锁定一张不可变的三假设决策前记录卡（须引用已落库 snapshot_id）")
    p_dec_lock.add_argument("--snapshot-id", required=True)
    p_dec_lock.add_argument("--opportunity-id", required=True)
    p_dec_lock.add_argument("--symbol", required=True)
    p_dec_lock.add_argument("--action", required=True, choices=["LONG", "SHORT", "WAIT", "REPRICE", "CANCEL"])
    p_dec_lock.add_argument("--long-ev", required=True, help="多头最强证据")
    p_dec_lock.add_argument("--long-counter", required=True, help="多头反证")
    p_dec_lock.add_argument("--long-inv", required=True, help="多头失效条件")
    p_dec_lock.add_argument("--short-ev", required=True, help="空头最强证据")
    p_dec_lock.add_argument("--short-counter", required=True, help="空头反证")
    p_dec_lock.add_argument("--short-inv", required=True, help="空头失效条件")
    p_dec_lock.add_argument("--wait-for", required=True, help="观望等待什么信号")
    p_dec_lock.add_argument("--wait-exp", type=float, default=30.0, help="观望失效分钟数（默认30）")
    p_dec_lock.add_argument("--ttl-min", type=float, default=30.0, help="卡片有效期分钟数")
    p_dec_lock.add_argument("--entry", type=float, default=None)
    p_dec_lock.add_argument("--sl", type=float, default=None)
    p_dec_lock.add_argument("--tp", type=float, default=None, help="终极全平止盈价(TP2)，纳入统一参数摘要")
    p_dec_lock.add_argument("--partial-tp", type=float, default=None, help="第一锁盈触发价(TP1)，纳入统一参数摘要")
    p_dec_lock.add_argument("--qty", type=float, default=None)
    p_dec_lock.add_argument("--risk", type=float, default=None)
    p_dec_lock.add_argument("--order-type", default="LIMIT", choices=["LIMIT", "MARKET"])
    p_dec_lock.add_argument("--tif", default="GTX", choices=["GTX", "GTC", "IOC", "FOK"])
    p_dec_lock.add_argument("--no-passive-reason", default="", help="选择 WAIT 时必填说明：为什么没有挂多头回踩/空头反抽被动限价单")
    p_dec_lock.add_argument(
        "--chosen-path",
        default="",
        choices=["", "SPOT_LONG", "SPOT_SHORT", "PASSIVE_PULLBACK_LONG", "PASSIVE_BOUNCE_SHORT", "STRICT_WAIT"],
        help="五路径选择标签（省略时按 action+order_type+tif 自动推导）",
    )
    p_dec_lock.add_argument(
        "--wait-category",
        default="",
        choices=["", "REASONABLE_WAIT", "RISK_CONSTRAINED", "MISSED_PASSIVE_SETUP"],
        help="选择 WAIT 时的分类（真正合理观望 / 风险约束禁开 / 漏挂被动单）",
    )
    p_dec_lock.add_argument("--passive-long-note", default="", help="多头回踩被动挂单评估说明")
    p_dec_lock.add_argument("--passive-short-note", default="", help="空头反抽被动挂单评估说明")
    p_dec_lock.add_argument("--user-exposed", action="store_true")
    p_dec_lock.add_argument("--user-note", default="")
    p_dec_lock.add_argument("--json", action="store_true")

    p_dec_ls = dec_sub.add_parser("list", help="列出已锁定的决策前记录卡")
    p_dec_ls.add_argument("--symbol", default=None)
    p_dec_ls.add_argument("--limit", type=int, default=20)
    p_dec_ls.add_argument("--json", action="store_true")

    p_dec_bl = dec_sub.add_parser("blind-view", help="输出严格盲审材料包（隐藏选择、用户看法、成交与盈亏）")
    p_dec_bl.add_argument("--card-id", required=True)
    p_dec_bl.add_argument("--json", action="store_true")

    p_dec_tr = dec_sub.add_parser("trial-report", help="输出 v8 七天试运行每日观察指标报告")
    p_dec_tr.add_argument("--days", type=int, default=7)
    p_dec_tr.add_argument("--json", action="store_true")

    p_ev = sub.add_parser("events", help="审计事件队列查询与历史 P0 复核归档")
    ev_sub = p_ev.add_subparsers(dest="events_action", required=True)
    p_ev_pend = ev_sub.add_parser("pending", help="查看当前 PENDING 事件（含 P0 积压）")
    p_ev_pend.add_argument("--limit", type=int, default=50)
    p_ev_pend.add_argument("--json", action="store_true")
    p_ev_res = ev_sub.add_parser("resolve", help="显式复核并归档指定事件（保留完整审计字段）")
    p_ev_res.add_argument("--event-id", required=True)
    p_ev_res.add_argument("--actor", required=True)
    p_ev_res.add_argument("--note", required=True)
    p_ev_res.add_argument("--actor-source", default="trusted_local", choices=["trusted_local", "self_reported"])
    p_ev_res.add_argument("--json", action="store_true")

    p_wd = sub.add_parser("watchdog-check", help="低频独立只读存活探测：核查 8890、WS、备份与事件积压（不重复启动进程）")
    p_wd.add_argument("--host", default="127.0.0.1")
    p_wd.add_argument("--port", type=int, default=8890)
    p_wd.add_argument("--json", action="store_true")

    p_tg = sub.add_parser(
        "tg-intel",
        help="免登录抓取白名单公开 TG 频道只读消息，SQLite 自动去重入库并输出待 flash 筛广告队列",
    )
    p_tg.add_argument("--channels", default=None, help="逗号分隔频道名，省略读 data/tg_channels.json")
    p_tg.add_argument("--recent-hours", type=float, default=0.0, help="附带展示最近 N 小时已入库候选消息")
    p_tg.add_argument("--unscreened", action="store_true", help="展示所有尚未经 flash 筛选的候选消息")
    p_tg.add_argument("--include-ads", action="store_true", help="同时显示被规则拦截的广告/噪音")
    p_tg.add_argument("--no-fetch", action="store_true", help="不联网拉取，仅查询本地 SQLite 存档")
    p_tg.add_argument("--mark", default=None, help="写入筛选结果，格式 channel/message_id")
    p_tg.add_argument(
        "--verdict",
        default=None,
        choices=["SIGNAL", "MARKET_VIEW", "AD", "PROFIT_BRAG", "NOISE"],
        help="与 --mark 配合使用的筛选结论",
    )
    p_tg.add_argument("--summary", default="", help="与 --mark 配合使用的简明摘要")
    p_tg.add_argument("--json", action="store_true")

    p_tgs = sub.add_parser(
        "tg-sentinel",
        help="独立零Token TG 新消息事件哨兵：仅在白名单频道出现非广告新候选消息时合并突发并唤醒主控（与30m定时心跳完全解耦）",
    )
    p_tgs.add_argument("--channels", default=None, help="逗号分隔频道名，省略读 data/tg_channels.json")
    p_tgs.add_argument("--interval", type=float, default=45.0, help="轻量轮询间隔秒数（默认45s）")
    p_tgs.add_argument("--burst-window", type=float, default=12.0, help="发现新消息后合并连续发帖窗口秒数（默认12s）")
    p_tgs.add_argument("--deadline-bjt", default=None, help="可选最晚唤醒北京时间 HH:MM（省略则常驻直到有新消息）")

    p_sc = sub.add_parser(
        "scorecard",
        help="实盘进化成绩单：按交接基准核算净盈亏、PF、手续费磨损率、分币种贡献与假设漏斗进度",
    )
    p_sc.add_argument("--days", type=int, default=7)
    p_sc.add_argument("--with-shadows", action="store_true", help="附带 SQLite 反事实影子盘对照统计")
    p_sc.add_argument("--split-source", action="store_true", help="按 AI / USER / MIXED 分账输出")
    p_sc.add_argument("--campaign", action="store_true", help="启用 v8 成交级零到回零 campaign 归因与金额守恒核对")
    p_sc.add_argument("--json", action="store_true")

    p_au = sub.add_parser(
        "autopsy",
        help="机构级离场解剖（自动算每笔已平仓单的 MFE/MAE、抓肉效率、离场后12h反抽/漏肉病理标签）",
    )
    p_au.add_argument("--days", type=int, default=7)
    p_au.add_argument("--symbol", default=None, help="可选，仅解剖单个币种")
    p_au.add_argument("--post-hours", type=int, default=12, help="追踪离场后几小时走势（默认12h）")
    p_au.add_argument("--json", action="store_true")

    p_sen = sub.add_parser("sentinel", help="零Token事件驱动哨兵：持仓变化/关键位破位/极端异动/自适应兜底时唤醒")
    p_sen.add_argument("--levels", default="", help="关键位列表，如 BTCUSDT:ABOVE:46260,BTCUSDT:BELOW:45350")
    p_sen.add_argument("--deadline-bjt", default=None, help="最晚唤醒北京时间 HH:MM（跨零点自动顺延次日）")
    p_sen.add_argument("--max-minutes", type=float, default=None, help="未指定 deadline-bjt 时的最大静默分钟数(默认60)")
    p_sen.add_argument("--spike-pct", type=float, default=2.5, help="在手仓5m单根振幅唤醒阈值(%%，默认2.5)")
    p_sen.add_argument("--equity-drop", type=float, default=1.8, help="净值瞬时回撤唤醒阈值(USDT，默认1.8)")
    p_sen.add_argument("--interval", type=float, default=5.0, help="哨兵轻量轮询间隔(秒，默认5.0)")
    p_sen.add_argument("--no-watch-positions", action="store_true", help="跳过持仓与净值监控，仅盯价位与时间")

    p_ae = sub.add_parser(
        "await-event",
        help="零Token阻塞等待 8890 事件队列（替代外部轮询哨兵，IDE 重启不丢事件）",
    )
    p_ae.add_argument("--after-seq", type=int, default=0, help="仅等待大于该 seq 的新事件")
    p_ae.add_argument(
        "--min-priority",
        default="P1_ACTIONABLE",
        choices=["P0_CRITICAL", "P1_ACTIONABLE", "P2_INFO"],
        help="最低唤醒优先级（默认 P1_ACTIONABLE，P2_INFO 仅记录不唤醒）",
    )
    p_ae.add_argument("--timeout", type=float, default=1800.0, help="最大阻塞等待秒数（默认 1800s）")
    p_ae.add_argument("--deadline-bjt", default=None, help="最晚唤醒北京时间 HH:MM")
    p_ae.add_argument("--host", default="127.0.0.1")
    p_ae.add_argument("--port", type=int, default=8890)
    p_ae.add_argument("--ack", action="store_true", help="收到事件后自动 ACK")

    p_sh = sub.add_parser("shadow", help="反事实影子盘（零真金验证策略变体与假设）")
    sh_sub = p_sh.add_subparsers(dest="shadow_action", required=True)

    p_sh_add = sh_sub.add_parser("add", help="登记一笔反事实影子对照单")
    p_sh_add.add_argument("--symbol", required=True)
    p_sh_add.add_argument("--side", required=True, choices=["LONG", "SHORT", "BUY", "SELL"])
    p_sh_add.add_argument("--entry", required=True, type=float)
    p_sh_add.add_argument("--sl", required=True, type=float)
    p_sh_add.add_argument("--tp", type=float, default=None)
    p_sh_add.add_argument("--hyp", default="", help="关联假设 ID，如 hyp_008")
    p_sh_add.add_argument("--variant", default="", help="变体名，如 ioc_vs_gtx / lock_peak")
    p_sh_add.add_argument("--qty", type=float, default=0.0)
    p_sh_add.add_argument("--risk", type=float, default=0.0, help="模拟风险额(USDT)")
    p_sh_add.add_argument("--note", default="")
    p_sh_add.add_argument("--json", action="store_true")

    p_sh_ls = sh_sub.add_parser("list", help="列出反事实影子对照单")
    p_sh_ls.add_argument("--status", default=None)
    p_sh_ls.add_argument("--symbol", default=None)
    p_sh_ls.add_argument("--variant", default=None)
    p_sh_ls.add_argument("--limit", type=int, default=50)
    p_sh_ls.add_argument("--json", action="store_true")

    p_sh_settle = sh_sub.add_parser("settle", help="结算一笔反事实影子对照单")
    p_sh_settle.add_argument("shadow_id")
    p_sh_settle.add_argument("--status", required=True, choices=["HIT_TP", "HIT_SL", "EXPIRED", "CLOSED"])
    p_sh_settle.add_argument("--exit-price", required=True, type=float)
    p_sh_settle.add_argument("--pnl", type=float, default=None)
    p_sh_settle.add_argument("--r", type=float, default=None)
    p_sh_settle.add_argument("--note", default=None)
    p_sh_settle.add_argument("--json", action="store_true")

    # Commercial onboarding, multi-agent adapter, and MCP server commands
    p_setup = sub.add_parser("setup", help="Interactive configuration wizard (.env, API keys, proxy, risk limits)")
    p_setup.add_argument("--non-interactive", action="store_true", help="Write clean .env without prompts")
    p_setup.add_argument("--mainnet", action="store_true", help="Target Binance mainnet (default: testnet)")
    p_setup.add_argument("--proxy", default=None, help="Optional HTTP/SOCKS5 proxy URL")
    p_setup.add_argument("--skip-doctor", action="store_true", help="Skip live connectivity check after writing .env")
    p_setup.add_argument("--json", action="store_true")

    p_agent = sub.add_parser("agent-init", help="Generate instructions & MCP configs for Claude/Cursor/Codex/Antigravity")
    p_agent.add_argument(
        "--target",
        default="all",
        choices=["all", "claude", "cursor", "codex", "antigravity", "mcp"],
        help="Target AI agent runtime (default: all)",
    )
    p_agent.add_argument("--workspace", default=None, help="Target workspace directory (default: project root)")
    p_agent.add_argument("--json", action="store_true")

    sub.add_parser("mcp-serve", help="Run standard JSON-RPC 2.0 stdio Model Context Protocol (MCP) server")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)

    if args.command == "setup":
        from .setup_wizard import run_setup_wizard

        ov: dict[str, Any] = {}
        if args.mainnet:
            ov["binance_testnet"] = False
        if args.proxy is not None:
            ov["binance_proxy_url"] = args.proxy
        res = run_setup_wizard(
            non_interactive=bool(args.non_interactive),
            overrides=ov,
            skip_doctor=bool(args.skip_doctor),
        )
        if args.json:
            print(json.dumps(res, ensure_ascii=False, indent=2))
        return 0

    if args.command == "agent-init":
        from .agent_adapters import init_agent_adapters

        ws_dir = Path(args.workspace).resolve() if args.workspace else None
        res = init_agent_adapters(target=args.target, workspace_dir=ws_dir)
        if args.json:
            print(json.dumps(res, ensure_ascii=False, indent=2))
        else:
            print(f"Initialized agent adapters (target={res['target']}) in {res['workspace']}:")
            for f in res["files_written"]:
                print(f"  - {f}")
        return 0

    if args.command == "mcp-serve":
        from .mcp_server import DeskMCPServer

        return DeskMCPServer().serve_stdio()

    settings = load_settings()

    try:
        if args.command == "doctor":
            return _run_doctor(settings, as_json=args.json)

        if args.command == "cockpit":
            mode_tag = " [离线演示模式 · 零 API 密钥]" if args.demo else ""
            print(f"启动 Binance Agent Desk 实时驾驶舱{mode_tag}: http://{args.host}:{args.port} (按 Ctrl+C 停止)")
            run_cockpit(host=args.host, port=args.port, settings=settings, demo=bool(args.demo))
            return 0

        if args.command == "tg-intel":
            from .tg_intel import format_tg_intel_report, load_tg_channels, screen_tg_signal, sync_tg_channels

            store = default_state_store(settings.data_dir)
            if args.mark:
                if "/" not in args.mark or not args.verdict:
                    print("错误: --mark 须为 channel/message_id 且同时指定 --verdict")
                    return 2
                m_ch, m_id = args.mark.split("/", 1)
                _ov_cache: dict[str, Any] = {"loaded": False, "data": None}

                def _fast_mark_price_lookup(sym: str) -> float | None:
                    target = str(sym or "").strip().upper()
                    if not target:
                        return None
                    if not _ov_cache["loaded"]:
                        _ov_cache["loaded"] = True
                        try:
                            import urllib.request

                            req = urllib.request.Request("http://127.0.0.1:8890/api/overview")
                            with urllib.request.urlopen(req, timeout=0.8) as resp:
                                _ov_cache["data"] = json.loads(resp.read().decode("utf-8"))
                        except Exception:
                            _ov_cache["data"] = None
                    ov = _ov_cache.get("data")
                    if isinstance(ov, dict):
                        for row in ov.get("futures_positions") or []:
                            if str(row.get("symbol") or "").upper() == target:
                                px = float(row.get("mark_price") or 0.0)
                                if px > 0:
                                    return px
                        for row in ov.get("live_management") or []:
                            if str(row.get("symbol") or "").upper() == target:
                                px = float(row.get("mark_price") or 0.0)
                                if px > 0:
                                    return px
                        for row in ov.get("open_orders") or []:
                            if str(row.get("symbol") or "").upper() == target:
                                px = float(row.get("price") or 0.0)
                                if px > 0:
                                    return px
                    return None

                updated = screen_tg_signal(
                    store,
                    m_ch,
                    int(m_id),
                    args.verdict,
                    args.summary,
                    mark_price_lookup=_fast_mark_price_lookup if str(args.verdict).strip().upper() == "SIGNAL" else None,
                )
                if args.json:
                    print(json.dumps({"updated": updated}, ensure_ascii=False, indent=2))
                else:
                    extra_bits: list[str] = []
                    if isinstance(updated, dict):
                        if updated.get("signal_direction"):
                            extra_bits.append(f"dir={updated['signal_direction']}")
                        if updated.get("ref_price_at_post") is not None:
                            extra_bits.append(f"ref={updated['ref_price_at_post']}")
                    extra_txt = f" [{' | '.join(extra_bits)}]" if extra_bits else ""
                    print(f"已更新 `{args.mark}` → {args.verdict}{extra_txt}" + (f" ({args.summary})" if args.summary else ""))
                return 0

            ch_list = (
                [c.strip() for c in str(args.channels).split(",") if c.strip()]
                if args.channels
                else load_tg_channels(settings.data_dir)
            )
            if args.no_fetch:
                recent_cands = []
                if args.recent_hours > 0:
                    cutoff = (datetime.now(timezone.utc) - timedelta(hours=args.recent_hours)).isoformat()
                    recent_cands = store.list_tg_messages(
                        channels=ch_list,
                        since_iso=cutoff,
                        include_filtered=args.include_ads,
                        limit=50,
                    )
                res = {
                    "channels": ch_list,
                    "per_channel": {},
                    "fetched_total": 0,
                    "inserted_total": 0,
                    "skipped_total": 0,
                    "new_candidates": [],
                    "new_filtered": [],
                    "recent_candidates": recent_cands,
                    "needs_flash_screen": False,
                    "errors": [],
                    "store_stats": store.get_tg_channel_stats(),
                }
            else:
                res = sync_tg_channels(
                    settings,
                    channels=ch_list,
                    store=store,
                    recent_hours=float(args.recent_hours or 0.0),
                )
            unscreened = (
                store.list_tg_messages(channels=ch_list, unscreened_only=True, limit=40)
                if args.unscreened
                else None
            )
            if args.json:
                if unscreened is not None:
                    res["unscreened"] = unscreened
                print(json.dumps(res, ensure_ascii=False, indent=2))
            else:
                print(
                    format_tg_intel_report(
                        res,
                        include_ads=bool(args.include_ads),
                        unscreened_list=unscreened,
                    )
                )
            return 0

        if args.command == "tg-sentinel":
            from .tg_intel import run_tg_sentinel

            ch_list = (
                [c.strip() for c in str(args.channels).split(",") if c.strip()]
                if args.channels
                else None
            )
            run_tg_sentinel(
                settings,
                channels=ch_list,
                interval_seconds=float(args.interval),
                burst_window_seconds=float(args.burst_window),
                deadline_bjt=args.deadline_bjt,
            )
            return 0

        if args.command == "await-event":
            url = f"http://{args.host}:{args.port}/api/events/wait"
            params: dict[str, Any] = {
                "after_seq": args.after_seq,
                "min_priority": args.min_priority,
                "timeout": min(1800.0, max(0.05, float(args.timeout))),
                "ack": "true" if args.ack else "false",
            }
            if args.deadline_bjt:
                params["deadline_bjt"] = args.deadline_bjt
            try:
                with httpx.Client(trust_env=False, timeout=float(params["timeout"]) + 15.0) as http:
                    resp = http.get(url, params=params)
                    resp.raise_for_status()
                    print(json.dumps(resp.json(), ensure_ascii=False, indent=2), flush=True)
                    return 0
            except Exception as exc:
                print(
                    json.dumps(
                        {
                            "event": "COCKPIT_UNREACHABLE",
                            "url": url,
                            "error": str(exc),
                        },
                        ensure_ascii=False,
                    ),
                    flush=True,
                )
                return 1

        if args.command == "shadow":
            store = default_state_store(settings.data_dir)
            sa = args.shadow_action
            if sa == "add":
                rec = store.add_shadow_trade(
                    symbol=args.symbol,
                    side=args.side,
                    entry_price=args.entry,
                    stop_loss=args.sl,
                    take_profit=args.tp,
                    hypothesis_id=args.hyp,
                    variant=args.variant,
                    qty=args.qty,
                    risk_usdt=args.risk,
                    note=args.note,
                )
                if args.json:
                    print(json.dumps(rec, ensure_ascii=False, indent=2))
                else:
                    print(
                        f"已登记影子单 `{rec['shadow_id']}`: {rec['symbol']} {rec['side']} "
                        f"入={rec['entry_price']} 损={rec['stop_loss']} 盈={rec['take_profit']} "
                        f"变体={rec['variant'] or '-'} 假设={rec['hypothesis_id'] or '-'}"
                    )
                return 0
            if sa == "list":
                items = store.list_shadow_trades(
                    status=args.status,
                    symbol=args.symbol,
                    variant=args.variant,
                    limit=args.limit,
                )
                if args.json:
                    print(json.dumps(items, ensure_ascii=False, indent=2))
                else:
                    if not items:
                        print("暂无反事实影子单。")
                    else:
                        print(f"### 反事实影子单 ({len(items)} 条)")
                        for it in items:
                            r_txt = f" {it['sim_r']:+.2f}R" if it.get("sim_r") is not None else ""
                            pnl_txt = f" ({it['sim_pnl_usdt']:+.2f}U)" if it.get("sim_pnl_usdt") is not None else ""
                            print(
                                f"- `{it['shadow_id']}` [{it['status']}] `{it['symbol']} {it['side']}` "
                                f"入={it['entry_price']} 损={it['stop_loss']} 盈={it['take_profit']} "
                                f"var=`{it['variant'] or '-'}` hyp=`{it['hypothesis_id'] or '-'}`{r_txt}{pnl_txt}"
                            )
                return 0
            if sa == "settle":
                rec = store.settle_shadow_trade(
                    args.shadow_id,
                    status=args.status,
                    exit_price=args.exit_price,
                    sim_pnl_usdt=args.pnl,
                    sim_r=args.r,
                    note=args.note,
                )
                if rec is None:
                    raise KeyError(f"未找到影子单: {args.shadow_id}")
                if args.json:
                    print(json.dumps(rec, ensure_ascii=False, indent=2))
                else:
                    print(
                        f"已结算影子单 `{rec['shadow_id']}` -> {rec['status']} "
                        f"exit={rec['exit_price']} sim_r={rec['sim_r']} sim_pnl={rec['sim_pnl_usdt']}U"
                    )
                return 0

        if args.command == "annotate":
            ann_store = AnnotationStore(settings)
            aa = args.ann_action
            if aa == "set":
                fpath = parse_forecast_path(args.path)
                zones = parse_key_levels(args.levels)
                ov = ann_store.upsert_annotation(
                    symbol=args.symbol,
                    bias=args.bias,
                    title=args.title,
                    interval=args.interval,
                    summary=args.summary,
                    counter_risk=args.counter_risk,
                    entry_price=args.entry,
                    stop_loss=args.sl,
                    take_profit=args.tp,
                    take_profit_2=args.tp2,
                    quantity=args.qty,
                    leverage=args.lev,
                    risk_usdt=args.risk,
                    net_rr=args.rr,
                    forecast_path=fpath,
                    key_levels=zones,
                    valid_hours=args.valid_hours,
                    trade_style=args.style,
                    analysis_timeframes=args.tfs,
                    expected_hold_text=args.hold,
                    expected_hold_max_hours=args.hold_max_hours,
                    breakeven_trigger_price=args.be_trigger,
                    breakeven_sl_price=args.be_sl,
                    partial_tp_price=args.partial_tp,
                    management_note=args.mgmt_note,
                )
                print(format_annotations([ov]))
            elif aa == "list":
                items = ann_store.list_annotations(symbol=args.symbol or None, active_only=True)
                if args.json:
                    print(json.dumps([x.model_dump() for x in items], ensure_ascii=False, indent=2))
                else:
                    print(format_annotations(items))
            elif aa == "clear":
                removed = ann_store.clear_annotations(symbol=args.symbol or None)
                print(f"已清除 {removed} 条图表画线标注。")
            return 0

        if args.command == "guard-order" and args.detach:
            if not settings.allow_trading:
                raise TradingDisabledError("ALLOW_TRADING=false，禁止执行实盘守护挂单。")
            approval_text = args.approve.strip()
            if not approval_text:
                raise AuthorizationGateError("guard-order 必须提供口头授权说明。")
            if args.sl <= 0:
                raise PlanValidationError("stop_loss 必须大于 0。")
            if args.tp is not None and args.tp <= 0:
                raise PlanValidationError("take_profit 必须大于 0。")

            settings.data_dir.mkdir(parents=True, exist_ok=True)
            log_path = settings.data_dir / f"guard_{args.order_id}.log"
            cmd = [
                sys.executable,
                str(PROJECT_ROOT / "ba.py"),
                "guard-order",
                "--symbol",
                args.symbol.strip().upper(),
                "--order-id",
                str(args.order_id),
                "--side",
                args.side,
                "--sl",
                str(args.sl),
                "--interval",
                str(args.interval),
                "--max-hours",
                str(args.max_hours),
                "--approve",
                approval_text,
            ]
            if args.tp is not None:
                cmd.extend(["--tp", str(args.tp)])
            if args.partial_tp is not None:
                cmd.extend(["--partial-tp", str(args.partial_tp), "--partial-ratio", str(args.partial_ratio)])
            if args.position_side:
                cmd.extend(["--position-side", args.position_side])
            if args.expire_hours is not None:
                cmd.extend(["--expire-hours", str(args.expire_hours)])
            if args.be_trigger is not None:
                cmd.extend(["--be-trigger", str(args.be_trigger)])
            if args.be_sl is not None:
                cmd.extend(["--be-sl", str(args.be_sl)])
            if args.half_risk_trigger is not None:
                cmd.extend(["--half-risk-trigger", str(args.half_risk_trigger)])
            if args.half_risk_sl is not None:
                cmd.extend(["--half-risk-sl", str(args.half_risk_sl)])
            if args.chandelier_k is not None:
                cmd.extend(["--chandelier-k", str(args.chandelier_k)])
            if args.horizon is not None:
                cmd.extend(["--horizon", str(args.horizon)])
            if args.lock_trigger is not None:
                cmd.extend(["--lock-trigger", str(args.lock_trigger)])
            if args.lock_sl is not None:
                cmd.extend(["--lock-sl", str(args.lock_sl)])
            if args.trail_cb is not None:
                cmd.extend(["--trail-cb", str(args.trail_cb)])
            if args.trail_cb2 is not None:
                cmd.extend(["--trail-cb2", str(args.trail_cb2)])
            if args.watch_be:
                cmd.append("--watch-be")

            child_env = os.environ.copy()
            child_env["PYTHONIOENCODING"] = "utf-8"
            child_env["PYTHONUNBUFFERED"] = "1"
            creationflags = (
                getattr(subprocess, "DETACHED_PROCESS", 0x00000008)
                | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0x00000200)
                if os.name == "nt"
                else 0
            )
            with log_path.open("a", encoding="utf-8") as log_fh:
                proc = subprocess.Popen(
                    cmd,
                    cwd=str(PROJECT_ROOT),
                    env=child_env,
                    stdin=subprocess.DEVNULL,
                    stdout=log_fh,
                    stderr=subprocess.STDOUT,
                    close_fds=True,
                    creationflags=creationflags,
                )
            time.sleep(0.6)
            rc = proc.poll()
            if rc is not None:
                tail = ""
                try:
                    tail = "\n".join(log_path.read_text(encoding="utf-8", errors="replace").splitlines()[-10:])
                except Exception:
                    pass
                print(
                    f"独立守护进程启动后立即退出 (code={rc})，日志: {log_path}\n{tail}",
                    file=sys.stderr,
                )
                return 1
            print(
                json.dumps(
                    {
                        "status": "DETACHED_STARTED",
                        "pid": proc.pid,
                        "order_id": args.order_id,
                        "symbol": args.symbol.strip().upper(),
                        "log_path": str(log_path),
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return 0

        if args.command == "guard-be" and args.detach:
            if not settings.allow_trading:
                raise TradingDisabledError("ALLOW_TRADING=false，禁止执行实盘自动保本守护。")
            approval_text = args.approve.strip()
            if not approval_text:
                raise AuthorizationGateError("guard-be 必须提供口头授权说明。")

            sym_up = args.symbol.strip().upper()
            settings.data_dir.mkdir(parents=True, exist_ok=True)
            log_path = settings.data_dir / f"guard_be_{sym_up}.log"
            cmd = [
                sys.executable,
                str(PROJECT_ROOT / "ba.py"),
                "guard-be",
                "--symbol",
                sym_up,
                "--fee-buffer-bps",
                str(args.fee_buffer_bps),
                "--interval",
                str(args.interval),
                "--max-hours",
                str(args.max_hours),
                "--approve",
                approval_text,
            ]
            if args.be_trigger is not None:
                cmd.extend(["--be-trigger", str(args.be_trigger)])
            if args.be_sl is not None:
                cmd.extend(["--be-sl", str(args.be_sl)])
            if args.half_risk_trigger is not None:
                cmd.extend(["--half-risk-trigger", str(args.half_risk_trigger)])
            if args.half_risk_sl is not None:
                cmd.extend(["--half-risk-sl", str(args.half_risk_sl)])
            if args.chandelier_k is not None:
                cmd.extend(["--chandelier-k", str(args.chandelier_k)])
            if args.horizon is not None:
                cmd.extend(["--horizon", str(args.horizon)])
            if args.lock_trigger is not None:
                cmd.extend(["--lock-trigger", str(args.lock_trigger)])
            if args.lock_sl is not None:
                cmd.extend(["--lock-sl", str(args.lock_sl)])
            if args.position_side:
                cmd.extend(["--position-side", args.position_side])
            if args.no_clean_orphans:
                cmd.append("--no-clean-orphans")

            child_env = os.environ.copy()
            child_env["PYTHONIOENCODING"] = "utf-8"
            child_env["PYTHONUNBUFFERED"] = "1"
            creationflags = (
                getattr(subprocess, "DETACHED_PROCESS", 0x00000008)
                | getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0x00000200)
                if os.name == "nt"
                else 0
            )
            with log_path.open("a", encoding="utf-8") as log_fh:
                proc = subprocess.Popen(
                    cmd,
                    cwd=str(PROJECT_ROOT),
                    env=child_env,
                    stdin=subprocess.DEVNULL,
                    stdout=log_fh,
                    stderr=subprocess.STDOUT,
                    close_fds=True,
                    creationflags=creationflags,
                )
            time.sleep(0.8)
            rc = proc.poll()
            if rc is not None:
                tail = ""
                try:
                    tail = "\n".join(log_path.read_text(encoding="utf-8", errors="replace").splitlines()[-10:])
                except Exception:
                    pass
                print(
                    f"保本守护进程启动后立即退出 (code={rc})，日志: {log_path}\n{tail}",
                    file=sys.stderr,
                )
                return 1
            print(
                json.dumps(
                    {
                        "status": "DETACHED_STARTED",
                        "pid": proc.pid,
                        "symbol": sym_up,
                        "position_side": args.position_side or "AUTO",
                        "log_path": str(log_path),
                    },
                    ensure_ascii=False,
                    indent=2,
                )
            )
            return 0

        with BinanceClient(settings) as client:
            snap_svc = SnapshotService(client, settings)
            planner = ActionPlanner(client, settings)

            if args.command == "snapshot":
                extra = [s.strip() for s in args.symbols.split(",") if s.strip()]
                snap = snap_svc.collect_account_snapshot(
                    extra_symbols=extra,
                    include_market=not args.no_market,
                    save=not args.no_save,
                )
                if args.json:
                    print(snap.model_dump_json(indent=2))
                else:
                    print(format_snapshot(snap))
                return 0

            if args.command == "market":
                intervals = tuple(s.strip() for s in args.intervals.split(",") if s.strip())
                ctx = snap_svc.collect_market_context(args.symbol, intervals=intervals)
                if args.json:
                    print(ctx.model_dump_json(indent=2))
                else:
                    print(format_market_context(ctx))
                return 0

            if args.command == "history":
                snaps = snap_svc.load_recent_snapshots(limit=args.limit)
                if args.json:
                    print(json.dumps([s.model_dump() for s in snaps], ensure_ascii=False, indent=2))
                else:
                    print(format_history(snaps))
                return 0

            if args.command == "alerts":
                alerts = snap_svc.load_recent_alerts(limit=args.limit)
                if args.json:
                    print(json.dumps([a.model_dump() for a in alerts], ensure_ascii=False, indent=2))
                else:
                    print(format_alerts(alerts))
                return 0

            if args.command == "watch":
                if args.once:
                    curr, delta = run_watch_once(snap_svc)
                    if args.json:
                        print(
                            json.dumps(
                                {"snapshot": curr.model_dump(), "delta": delta},
                                ensure_ascii=False,
                                indent=2,
                            )
                        )
                    else:
                        print(format_snapshot(curr, delta=delta))
                    return 0
                interval = args.interval or settings.watch_interval_seconds
                print(f"启动 Binance 定时观测循环（间隔 {interval}s，Ctrl+C 退出）...")
                run_watch_loop(
                    snap_svc,
                    interval_seconds=interval,
                    on_cycle=lambda curr, delta: print(
                        f"[{curr.timestamp_utc}] 净值={curr.total_equity_usdt:,.2f} USDT | "
                        f"持仓={len(curr.futures_positions)} | 告警={len(curr.alerts)}"
                    ),
                )
                return 0

            if args.command == "plan":
                pa = args.plan_action
                if pa == "spot-order":
                    plan = planner.create_plan(
                        action="spot_order",
                        market="SPOT",
                        symbol=args.symbol,
                        params={
                            "side": args.side,
                            "type": args.order_type,
                            "quantity": args.qty,
                            "quoteOrderQty": args.quote_qty,
                            "price": args.price,
                            "stopPrice": args.stop_price,
                            "timeInForce": args.tif,
                        },
                    )
                elif pa == "futures-order":
                    plan = planner.create_plan(
                        action="futures_order",
                        market="FUTURES",
                        symbol=args.symbol,
                        params={
                            "side": args.side,
                            "type": args.order_type,
                            "quantity": args.qty,
                            "price": args.price,
                            "stopPrice": args.stop_price,
                            "reduceOnly": True if args.reduce_only else None,
                            "closePosition": True if args.close_position else None,
                            "positionSide": args.position_side,
                            "timeInForce": args.tif,
                            "activatePrice": args.activation_price,
                            "callbackRate": args.callback_rate,
                        },
                        autonomous=args.autonomous,
                    )
                elif pa == "close-position":
                    plan = planner.create_plan(
                        action="close_futures_position",
                        market="FUTURES",
                        symbol=args.symbol,
                        params={
                            "positionSide": args.position_side,
                            "type": args.order_type,
                            "price": args.price,
                        },
                    )
                elif pa == "move-sl":
                    plan = planner.create_plan(
                        action="move_futures_stop_loss",
                        market="FUTURES",
                        symbol=args.symbol,
                        params={
                            "stopPrice": args.sl,
                            "breakeven": args.breakeven,
                            "fee_buffer_bps": args.fee_buffer_bps,
                            "positionSide": args.position_side,
                        },
                    )
                elif pa == "cancel-order":
                    act = "cancel_spot_order" if args.market == "SPOT" else "cancel_futures_order"
                    plan = planner.create_plan(
                        action=act,
                        market=args.market,
                        symbol=args.symbol,
                        params={"orderId": args.order_id},
                    )
                elif pa == "cancel-all":
                    act = "cancel_all_spot_orders" if args.market == "SPOT" else "cancel_all_futures_orders"
                    plan = planner.create_plan(
                        action=act,
                        market=args.market,
                        symbol=args.symbol,
                        params={},
                    )
                elif pa == "set-leverage":
                    plan = planner.create_plan(
                        action="set_futures_leverage",
                        market="FUTURES",
                        symbol=args.symbol,
                        params={"leverage": args.leverage},
                    )
                elif pa == "set-margin-type":
                    plan = planner.create_plan(
                        action="set_futures_margin_type",
                        market="FUTURES",
                        symbol=args.symbol,
                        params={"marginType": args.margin_type},
                    )
                elif pa == "transfer":
                    plan = planner.create_plan(
                        action="internal_transfer",
                        market="ACCOUNT",
                        symbol="",
                        params={
                            "type": args.transfer_type,
                            "asset": args.asset,
                            "amount": args.amount,
                        },
                    )
                elif pa == "bracket":
                    entry_dict: dict[str, Any] = {
                        "side": args.side,
                        "type": args.order_type,
                        "quantity": args.qty,
                    }
                    if args.order_type == "LIMIT":
                        if args.price is None:
                            raise PlanValidationError("LIMIT 组合预案必须提供 --price。")
                        entry_dict["price"] = args.price
                        entry_dict["timeInForce"] = args.tif
                    if args.position_side:
                        entry_dict["positionSide"] = args.position_side.upper()
                    atr_1h_pct_val = getattr(args, "atr_1h_pct", None)
                    if atr_1h_pct_val is None:
                        atr_1h_pct_val, _ = planner._resolve_atr_1h_pct(args.symbol, None, args.price)
                    plan = planner.create_plan(
                        action="futures_bracket",
                        market="FUTURES",
                        symbol=args.symbol,
                        params={
                            "entry": entry_dict,
                            "stop_loss": {"stopPrice": args.sl},
                            "take_profit": {"stopPrice": args.tp} if args.tp is not None else None,
                            "partial_take_profit": (
                                {"stopPrice": args.partial_tp, "ratio": args.partial_ratio}
                                if args.partial_tp is not None
                                else None
                            ),
                            "expire_hours": args.expire_hours,
                            "thesis": args.thesis,
                            "counter_thesis": args.counter,
                            "atr_1h_pct": atr_1h_pct_val,
                        },
                        autonomous=args.autonomous,
                    )
                elif pa == "from-ann":
                    ann_store = AnnotationStore(settings)
                    anns = ann_store.list_annotations(symbol=args.symbol, active_only=True)
                    if not anns:
                        raise PlanValidationError(f"驾驶舱当前没有 {args.symbol.upper()} 的生效中 AI 方案。")
                    ann = anns[0]
                    if ann.bias not in {"LONG", "SHORT"}:
                        raise PlanValidationError(f"{ann.symbol} 当前方案方向为 {ann.bias}，无法生成下单预案。")
                    if ann.entry_price is None or ann.stop_loss is None or not ann.quantity:
                        raise PlanValidationError(
                            f"{ann.symbol} AI 方案缺少 entry_price / stop_loss / quantity，无法直接转预案。"
                        )
                    exp_h = args.expire_hours
                    if exp_h is None:
                        if ann.expires_at:
                            try:
                                exp_dt = datetime.fromisoformat(ann.expires_at.replace("Z", "+00:00"))
                                rem_h = (exp_dt - datetime.now(timezone.utc)).total_seconds() / 3600.0
                                exp_h = round(max(0.5, rem_h), 2)
                            except Exception:
                                exp_h = max(0.5, float(ann.valid_hours or 3.0))
                        else:
                            exp_h = max(0.5, float(ann.valid_hours or 3.0))
                    entry_side = "BUY" if ann.bias == "LONG" else "SELL"
                    entry_dict = {
                        "side": entry_side,
                        "type": "LIMIT",
                        "quantity": float(ann.quantity),
                        "price": float(ann.entry_price),
                        "timeInForce": args.tif,
                    }
                    if args.position_side:
                        entry_dict["positionSide"] = args.position_side.upper()
                    target_lev = ann.leverage or settings.default_futures_leverage
                    bracket_params: dict[str, Any] = {
                        "entry": entry_dict,
                        "stop_loss": {"stopPrice": float(ann.stop_loss)},
                        "take_profit": {"stopPrice": float(ann.take_profit)}
                        if ann.take_profit is not None
                        else None,
                        "partial_take_profit": (
                            {"stopPrice": float(ann.partial_tp_price), "ratio": 0.5}
                            if ann.partial_tp_price is not None
                            else None
                        ),
                        "expire_hours": exp_h,
                        "thesis": ann.summary or ann.title,
                        "counter_thesis": ann.counter_risk or "",
                    }
                    if target_lev is not None:
                        bracket_params["leverage"] = int(target_lev)
                    plan = planner.create_plan(
                        action="futures_bracket",
                        market="FUTURES",
                        symbol=ann.symbol,
                        params=bracket_params,
                        autonomous=args.autonomous,
                    )
                else:
                    parser.error(f"未知 plan 子命令: {pa}")
                    return 2
                print(format_plan(plan))
                return 0

            if args.command == "brief":
                extra = [s.strip() for s in args.symbols.split(",") if s.strip()]
                brief = build_decision_brief(
                    client,
                    settings,
                    extra_symbols=extra,
                    top_scan=args.top,
                    save_snapshot=not args.no_save,
                )
                if args.json:
                    print(json.dumps(brief, ensure_ascii=False, indent=2))
                else:
                    print(format_brief(brief))
                return 0

            if args.command == "scan":
                res = MarketScanner(client, settings).scan(
                    min_quote_volume=args.min_vol,
                    top_n=args.top,
                )
                if args.json:
                    print(res.model_dump_json(indent=2))
                else:
                    print(format_scan(res))
                return 0

            if args.command == "size":
                rep = PositionSizer(client, settings).calculate_futures_sizing(
                    symbol=args.symbol,
                    side=args.side,
                    stop_price=args.stop,
                    entry_price=args.entry,
                    take_profit_price=args.tp,
                    risk_usdt=args.risk,
                    equity_usdt=args.equity,
                    max_leverage=args.max_lev,
                )
                if args.json:
                    print(rep.model_dump_json(indent=2))
                else:
                    print(format_sizing(rep))
                return 0

            if args.command == "trades":
                income = client.get_futures_income(limit=args.limit)
                utrades = (
                    client.get_futures_user_trades(args.symbol, limit=args.limit)
                    if args.symbol.strip()
                    else None
                )
                if args.json:
                    print(
                        json.dumps(
                            {"income": income, "user_trades": utrades},
                            ensure_ascii=False,
                            indent=2,
                        )
                    )
                else:
                    print(format_trades(list(reversed(income)), utrades))
                return 0

            if args.command == "profile":
                store = BrainStore(settings)
                if args.risk_pct is not None or args.soft_max_pct is not None:
                    prof = store.update_profile(
                        default_risk_pct=args.risk_pct,
                        soft_max_risk_pct=args.soft_max_pct,
                    )
                else:
                    prof = store.load_profile()
                if args.json:
                    print(prof.model_dump_json(indent=2))
                else:
                    print(format_profile(prof))
                return 0

            if args.command == "thesis":
                store = BrainStore(settings)
                ta = args.thesis_action
                if ta == "list":
                    items = store.list_theses(status=args.status)
                    if args.json:
                        print(json.dumps([i.model_dump() for i in items], ensure_ascii=False, indent=2))
                    else:
                        print(format_theses(items))
                elif ta == "add":
                    item = store.add_thesis(
                        symbol=args.symbol,
                        bias=args.bias,
                        trigger_condition=args.cond,
                        trigger_price=args.trigger,
                        trigger_direction=args.dir,
                        invalidation_price=args.inv,
                        target_price=args.target,
                        rationale=args.rationale,
                    )
                    print(format_theses([item]))
                elif ta == "close":
                    item = store.close_thesis(args.thesis_id, status=args.status)
                    print(format_theses([item]))
                return 0

            if args.command == "journal":
                store = BrainStore(settings)
                ja = args.journal_action
                if ja == "list":
                    entries = store.list_journal(limit=args.limit)
                    stats = store.journal_stats()
                    if args.json:
                        print(
                            json.dumps(
                                {"stats": stats, "entries": [e.model_dump() for e in entries]},
                                ensure_ascii=False,
                                indent=2,
                            )
                        )
                    else:
                        print(format_journal(entries, stats))
                elif ja == "add":
                    entry = store.add_journal_entry(
                        symbol=args.symbol,
                        side=args.side,
                        entry_price=args.entry,
                        stop_price=args.stop,
                        target_price=args.target,
                        quantity=args.qty,
                        thesis=args.thesis,
                        counter_thesis=args.counter,
                    )
                    print(format_journal([entry]))
                elif ja == "close":
                    entry = store.close_journal_entry(
                        entry_id=args.entry_id,
                        close_price=args.close_price,
                        realized_pnl_usdt=args.pnl,
                        fee_usdt=args.fee,
                        outcome_tag=args.tag,
                        lesson=args.lesson,
                    )
                    print(format_journal([entry], store.journal_stats()))
                return 0

            if args.command == "plans":
                plans = planner.list_plans(status=args.status)
                if args.json:
                    print(json.dumps([p.model_dump() for p in plans], ensure_ascii=False, indent=2))
                elif not plans:
                    print("暂无预案记录。")
                else:
                    for p in plans:
                        print(format_plan(p))
                        print("")
                return 0

            if args.command == "execute":
                plan = planner.execute_plan(args.plan_id, user_approval=args.approve)
                if args.json:
                    print(plan.model_dump_json(indent=2))
                else:
                    print(format_plan(plan))
                return 0

            if args.command == "reject":
                plan = planner.cancel_plan(args.plan_id, reason=args.reason)
                print(format_plan(plan))
                return 0

            if args.command == "guard-order":
                res = planner.guard_limit_order_sl_tp(
                    symbol=args.symbol,
                    order_id=args.order_id,
                    side=args.side,
                    stop_loss=args.sl,
                    take_profit=args.tp,
                    user_approval=args.approve,
                    position_side=args.position_side,
                    poll_seconds=args.interval,
                    max_hours=args.max_hours,
                    expire_hours=args.expire_hours,
                    partial_tp=args.partial_tp,
                    partial_tp_ratio=args.partial_ratio,
                    trail_activate=args.be_trigger,
                    trail_cb=args.trail_cb,
                    trail_cb2=args.trail_cb2,
                    be_trigger=args.be_trigger,
                    be_sl=args.be_sl,
                    lock_trigger=args.lock_trigger,
                    lock_sl=args.lock_sl,
                    auto_watch_be=args.watch_be,
                )
                print(json.dumps(res, ensure_ascii=False, indent=2), flush=True)
                return 0

            if args.command == "quick-cancel":
                res = planner.quick_cancel(
                    symbol=args.symbol,
                    order_id=args.order_id,
                    user_approval=args.approve,
                    is_algo=args.algo,
                    clear_annotation=args.clear_ann,
                )
                print(json.dumps(res, ensure_ascii=False, indent=2), flush=True)
                return 0

            if args.command == "quick-order":
                res = planner.quick_order(
                    symbol=args.symbol,
                    side=args.side,
                    entry_price=args.entry,
                    stop_loss=args.sl,
                    user_approval=args.approve,
                    take_profit=args.tp,
                    partial_tp=args.partial_tp,
                    partial_tp_ratio=args.partial_ratio,
                    quantity=args.qty,
                    risk_usdt=args.risk,
                    leverage=args.lev,
                    tif=args.tif,
                    order_type=args.type,
                    position_side=args.position_side,
                    expire_hours=args.expire_hours,
                    autonomous=args.autonomous,
                    annotate=not args.no_annotate,
                    title=args.title,
                    summary=args.summary,
                    counter_risk=args.counter_risk,
                    interval=args.interval,
                    style=args.style,
                    tfs=args.tfs,
                    hold=args.hold,
                    hold_max_hours=args.hold_max_hours,
                    be_trigger=args.be_trigger,
                    be_sl=args.be_sl,
                    lock_trigger=args.lock_trigger,
                    lock_sl=args.lock_sl,
                    trail_cb=args.trail_cb,
                    trail_cb2=args.trail_cb2,
                    path_spec=args.path,
                    levels_spec=args.levels,
                    mgmt_note=args.mgmt_note,
                    core_slot=args.core_slot,
                    card_id=getattr(args, "card_id", None),
                    on_card_mismatch=getattr(args, "on_card_mismatch", "reject"),
                )
                print(json.dumps(res, ensure_ascii=False, indent=2), flush=True)
                if args.watch:
                    if res.get("guard_required") and res.get("order_id"):
                        guard_res = planner.guard_limit_order_sl_tp(
                            symbol=res["symbol"],
                            order_id=int(res["order_id"]),
                            side=res["side"],
                            stop_loss=float(res["stop_loss"]),
                            take_profit=res.get("take_profit"),
                            user_approval=args.approve,
                            position_side=res.get("position_side"),
                            poll_seconds=args.watch_interval,
                            expire_hours=args.expire_hours,
                            partial_tp=res.get("partial_tp"),
                            partial_tp_ratio=args.partial_ratio,
                            trail_activate=(args.be_trigger if args.trail_cb is not None else None),
                            trail_cb=args.trail_cb,
                            trail_cb2=args.trail_cb2,
                            be_trigger=args.be_trigger,
                            be_sl=args.be_sl,
                            lock_trigger=args.lock_trigger,
                            lock_sl=args.lock_sl,
                            auto_watch_be=(args.be_trigger is not None or args.lock_trigger is not None),
                        )
                        print(json.dumps(guard_res, ensure_ascii=False, indent=2), flush=True)
                    elif not res.get("guard_required"):
                        if args.trail_cb is not None and args.be_trigger is not None:
                            prot_res = planner.protect_position(
                                symbol=res["symbol"],
                                stop_loss=float(res["stop_loss"]),
                                user_approval=args.approve,
                                trail_activate=args.be_trigger,
                                trail_cb=args.trail_cb,
                                trail_cb2=args.trail_cb2,
                                position_side=res.get("position_side"),
                                replace_sl=True,
                                be_sl=args.be_sl,
                                allow_cloud_trailing=True,
                            )
                            print(json.dumps(prot_res, ensure_ascii=False, indent=2), flush=True)
                        if args.be_trigger is not None or args.lock_trigger is not None:
                            from .guard_manager import delegate_guard_be_to_cockpit

                            delegated = delegate_guard_be_to_cockpit(
                                symbol=res["symbol"],
                                user_approval=args.approve,
                                be_trigger=args.be_trigger,
                                be_sl=args.be_sl,
                                lock_trigger=args.lock_trigger,
                                lock_sl=args.lock_sl,
                                position_side=res.get("position_side"),
                                poll_seconds=1.0,
                            )
                            if delegated is not None:
                                print(json.dumps(delegated, ensure_ascii=False, indent=2), flush=True)
                                return 0
                            watch_res = planner.guard_position_breakeven(
                                symbol=res["symbol"],
                                user_approval=args.approve,
                                be_trigger=args.be_trigger,
                                be_sl=args.be_sl,
                                lock_trigger=args.lock_trigger,
                                lock_sl=args.lock_sl,
                                position_side=res.get("position_side"),
                                poll_seconds=1.0,
                            )
                            print(json.dumps(watch_res, ensure_ascii=False, indent=2), flush=True)
                return 0

            if args.command == "guard-be":
                use_m2_policy = any(
                    x is not None
                    for x in (
                        getattr(args, "half_risk_trigger", None),
                        getattr(args, "half_risk_sl", None),
                        getattr(args, "chandelier_k", None),
                        getattr(args, "horizon", None),
                    )
                )
                if not getattr(args, "local", False):
                    from .guard_manager import delegate_guard_be_to_cockpit

                    policy_payload: dict[str, Any] | None = None
                    if use_m2_policy:
                        from .analytics import summarize_klines
                        from .sizing import build_m2_champ_policy_params

                        sym_up = args.symbol.strip().upper()
                        ps_req = (args.position_side or "").strip().upper()
                        entry_px = 0.0
                        resolved_ps = ps_req if ps_req in {"LONG", "SHORT"} else ""
                        pos_qty = 0.0
                        initial_sl = 0.0
                        try:
                            for row in client.get_futures_positions(sym_up):
                                amt = float(row.get("positionAmt") or 0.0)
                                if abs(amt) <= 1e-12:
                                    continue
                                rps = str(row.get("positionSide") or "BOTH").upper()
                                if rps not in {"LONG", "SHORT"}:
                                    rps = "LONG" if amt > 0 else "SHORT"
                                if resolved_ps and rps != resolved_ps:
                                    continue
                                resolved_ps = rps
                                entry_px = float(row.get("entryPrice") or 0.0)
                                pos_qty = abs(amt)
                                break
                            if entry_px > 0.0 and resolved_ps:
                                for ao in client.get_futures_open_algo_orders(sym_up):
                                    ot = str(ao.get("orderType") or ao.get("type") or "").upper()
                                    aps = str(ao.get("positionSide") or "BOTH").upper()
                                    if ot in {"STOP_MARKET", "STOP"} and aps in {resolved_ps, "BOTH"}:
                                        trig = float(ao.get("triggerPrice") or ao.get("stopPrice") or 0.0)
                                        if (resolved_ps == "LONG" and 0.0 < trig < entry_px) or (
                                            resolved_ps == "SHORT" and trig > entry_px
                                        ):
                                            initial_sl = trig
                                            break
                        except Exception:
                            pass

                        atr_1h = 0.0
                        adx_4h: float | None = None
                        tick_size: float | None = None
                        try:
                            k1h = client.get_futures_klines(sym_up, "1h", limit=40)
                            tf1h = summarize_klines("1h", k1h)
                            if tf1h and tf1h.atr14:
                                atr_1h = float(tf1h.atr14)
                        except Exception:
                            pass
                        try:
                            k4h = client.get_futures_klines(sym_up, "4h", limit=60)
                            tf4h = summarize_klines("4h", k4h)
                            if tf4h and tf4h.adx14 is not None:
                                adx_4h = float(tf4h.adx14)
                        except Exception:
                            pass
                        try:
                            ts_val, _, _, _ = planner._lookup_futures_symbol_rules(sym_up)
                            tick_size = ts_val
                        except Exception:
                            pass

                        eff_horizon = args.horizon or "MID"
                        eff_fee_bps = 18.0 if float(args.fee_buffer_bps) == 12.0 else float(args.fee_buffer_bps)
                        if entry_px > 0.0 and initial_sl > 0.0 and resolved_ps:
                            policy_payload = build_m2_champ_policy_params(
                                sym_up,
                                resolved_ps,
                                entry_px,
                                initial_sl,
                                atr_1h,
                                horizon=eff_horizon,
                                adx_4h=adx_4h,
                                fee_buffer_bps=eff_fee_bps,
                                tick_size=tick_size,
                                data_dir=settings.data_dir,
                            )
                        else:
                            policy_payload = {
                                "policy_version": "m2_champ_v1",
                                "symbol": sym_up,
                                "position_side": resolved_ps or ps_req or "BOTH",
                                "horizon": eff_horizon,
                                "atr_1h": atr_1h,
                                "fee_buffer_bps": eff_fee_bps,
                            }
                            if entry_px > 0.0:
                                policy_payload["entry_price"] = entry_px
                            if initial_sl > 0.0:
                                policy_payload["initial_sl"] = initial_sl

                        if pos_qty > 0.0:
                            policy_payload["position_qty"] = pos_qty
                        if args.half_risk_trigger is not None:
                            policy_payload["half_risk_trigger"] = float(args.half_risk_trigger)
                        if args.half_risk_sl is not None:
                            policy_payload["half_risk_sl"] = float(args.half_risk_sl)
                        if args.be_trigger is not None:
                            policy_payload["be_trigger"] = float(args.be_trigger)
                        if args.be_sl is not None:
                            policy_payload["be_sl"] = float(args.be_sl)
                        if args.lock_trigger is not None:
                            policy_payload["lock_trigger"] = float(args.lock_trigger)
                        if args.lock_sl is not None:
                            policy_payload["lock_sl"] = float(args.lock_sl)
                        if args.chandelier_k is not None:
                            policy_payload["chandelier_k_atr"] = float(args.chandelier_k)
                        policy_payload["user_approval"] = args.approve

                    delegated = delegate_guard_be_to_cockpit(
                        symbol=args.symbol,
                        user_approval=args.approve,
                        be_trigger=args.be_trigger,
                        be_sl=args.be_sl,
                        lock_trigger=args.lock_trigger,
                        lock_sl=args.lock_sl,
                        position_side=args.position_side,
                        fee_buffer_bps=args.fee_buffer_bps,
                        poll_seconds=args.interval,
                        max_hours=args.max_hours,
                        clean_orphans_on_close=not args.no_clean_orphans,
                        policy=policy_payload,
                    )
                    if delegated is not None:
                        print(json.dumps(delegated, ensure_ascii=False, indent=2), flush=True)
                        return 0
                res = planner.guard_position_breakeven(
                    symbol=args.symbol,
                    user_approval=args.approve,
                    be_trigger=args.be_trigger,
                    be_sl=args.be_sl,
                    lock_trigger=args.lock_trigger,
                    lock_sl=args.lock_sl,
                    position_side=args.position_side,
                    fee_buffer_bps=args.fee_buffer_bps,
                    poll_seconds=args.interval,
                    max_hours=args.max_hours,
                    clean_orphans_on_close=not args.no_clean_orphans,
                )
                print(json.dumps(res, ensure_ascii=False, indent=2))
                return 0

            if args.command == "exit-plan":
                from .analytics import summarize_klines
                from .exit_engine import floor_step, fold_exit_legs
                from .sizing import build_m2_champ_policy_params

                sym_up = args.symbol.strip().upper()
                side_raw = args.side.strip().upper()
                pos_side = "LONG" if side_raw in {"LONG", "BUY"} else "SHORT"
                entry_val = float(args.entry)
                sl_val = float(args.sl)

                atr_1h = 0.0
                adx_4h: float | None = None
                last_price = entry_val
                try:
                    k1h = client.get_futures_klines(sym_up, "1h", limit=60)
                    tf1h = summarize_klines("1h", k1h)
                    if tf1h is not None:
                        if tf1h.atr14 is not None:
                            atr_1h = float(tf1h.atr14)
                        if tf1h.close > 0:
                            last_price = float(tf1h.close)
                except Exception:
                    pass
                try:
                    k4h = client.get_futures_klines(sym_up, "4h", limit=80)
                    tf4h = summarize_klines("4h", k4h)
                    if tf4h is not None and tf4h.adx14 is not None:
                        adx_4h = float(tf4h.adx14)
                except Exception:
                    pass

                tick_size: float | None = None
                step_size = 0.0
                min_qty = 0.0
                min_notional = 5.0
                try:
                    ts_r, ss_r, mq_r, mn_r = planner._lookup_futures_symbol_rules(sym_up)
                    tick_size = ts_r
                    step_size = float(ss_r or 0.0)
                    min_qty = float(mq_r or 0.0)
                    min_notional = float(mn_r or 5.0)
                except Exception:
                    pass

                equity_val = float(args.equity) if args.equity is not None else 0.0
                if equity_val <= 0.0 and settings.has_credentials:
                    try:
                        acct = client.get_futures_account()
                        w_bal = float(acct.get("totalWalletBalance") or 0.0)
                        m_bal = float(acct.get("totalMarginBalance") or 0.0)
                        equity_val = min(w_bal, m_bal) if (w_bal > 0 and m_bal > 0) else (m_bal or w_bal)
                    except Exception:
                        pass
                if equity_val <= 0.0:
                    equity_val = 100.0

                qty_val = float(args.qty) if args.qty is not None else 0.0
                qty_source = "cli_arg" if args.qty is not None else "estimated_1x_equity"
                if qty_val <= 0.0 and settings.has_credentials:
                    try:
                        for row in client.get_futures_positions(sym_up):
                            amt = float(row.get("positionAmt") or 0.0)
                            if abs(amt) <= 1e-12:
                                continue
                            rps = str(row.get("positionSide") or "BOTH").upper()
                            if rps not in {"LONG", "SHORT"}:
                                rps = "LONG" if amt > 0 else "SHORT"
                            if rps == pos_side:
                                qty_val = abs(amt)
                                qty_source = "live_position"
                                break
                    except Exception:
                        pass
                if qty_val <= 0.0 and entry_val > 0.0:
                    qty_val = floor_step(equity_val / entry_val, step_size)
                    if qty_val <= 0.0 and step_size > 0.0:
                        qty_val = step_size

                policy_params = build_m2_champ_policy_params(
                    sym_up,
                    pos_side,
                    entry_val,
                    sl_val,
                    atr_1h,
                    horizon=args.horizon,
                    adx_4h=adx_4h,
                    fee_buffer_bps=args.fee_buffer_bps,
                    tick_size=tick_size,
                    data_dir=settings.data_dir,
                )
                policy_params["position_qty"] = qty_val
                if tick_size is not None:
                    policy_params["tick_size"] = tick_size

                fold_res = fold_exit_legs(
                    total_qty=qty_val,
                    entry_price=float(policy_params["entry_price"]),
                    sl_price=float(policy_params["initial_sl"]),
                    trim_price=float(policy_params["trim_price"]),
                    trim_ratio=float(policy_params["trim_ratio"]),
                    min_notional=min_notional,
                    step_size=step_size,
                    equity_usdt=equity_val,
                )

                plan_out: dict[str, Any] = {
                    "symbol": sym_up,
                    "side": pos_side,
                    "horizon": policy_params["horizon"],
                    "regime": policy_params["regime"],
                    "bucket": policy_params["bucket"],
                    "market": {
                        "last_price": last_price,
                        "atr_1h": round(atr_1h, 6),
                        "atr_1h_pct": round(atr_1h / entry_val * 100.0, 3) if entry_val > 0 else 0.0,
                        "adx_4h": policy_params.get("adx_4h"),
                    },
                    "rules": {
                        "tick_size": tick_size,
                        "step_size": step_size,
                        "min_qty": min_qty,
                        "min_notional": min_notional,
                    },
                    "equity_usdt": round(equity_val, 2),
                    "qty": qty_val,
                    "qty_source": qty_source,
                    "notional_usdt": round(qty_val * entry_val, 2),
                    "policy": policy_params,
                    "fold_result": fold_res,
                }

                if args.apply:
                    apply_url = f"http://{args.host}:{args.port}/api/exit-policies"
                    approval_txt = (
                        args.approve.strip()
                        or f"CLI exit-plan --apply: {sym_up} {pos_side} ({policy_params['horizon']})"
                    )
                    apply_payload: dict[str, Any] = {
                        "policy": {**policy_params, "user_approval": approval_txt},
                        "create_control_shadow": not args.no_shadow,
                        "min_notional": min_notional,
                        "step_size": step_size,
                        "equity_usdt": equity_val,
                    }
                    try:
                        with httpx.Client(trust_env=False, timeout=5.0) as http:
                            resp = http.post(apply_url, json=apply_payload)
                            if resp.status_code != 200:
                                detail = resp.text
                                try:
                                    detail = resp.json().get("detail", detail)
                                except Exception:
                                    pass
                                print(
                                    f"下发 8890 /api/exit-policies 失败 (HTTP {resp.status_code}): {detail}",
                                    file=sys.stderr,
                                )
                                return 1
                            plan_out["applied"] = resp.json()
                    except Exception as exc:
                        print(f"连接 8890 {apply_url} 失败: {exc}", file=sys.stderr)
                        return 1

                if args.json:
                    print(json.dumps(plan_out, ensure_ascii=False, indent=2), flush=True)
                    return 0

                adx_txt = f"{policy_params['adx_4h']:.2f}" if policy_params.get("adx_4h") is not None else "N/A"
                fold_txt = (
                    f"自动折叠为 **1 腿纯动态状态机**（跳过 TP1，`reason={fold_res['reason']}`，单腿安全门槛 `{fold_res['min_leg_usdt']:.2f}U`）"
                    if fold_res.get("folded")
                    else (
                        f"**2 腿执行**：TP1 减仓 `{fold_res['trim_qty']}` (`{fold_res.get('effective_trim_ratio', 0)*100:.1f}%`) + "
                        f"Runner 追踪 `{fold_res['runner_qty']}`（单腿门槛 `{fold_res['min_leg_usdt']:.2f}U`，`{fold_res['reason']}`）"
                    )
                )
                lines = [
                    f"### M2_Champ 4 步动态退出计划 · `{sym_up} {pos_side}` (`{policy_params['horizon']}` / `{policy_params['regime']}`)",
                    f"- **标的与微观结构**: 分桶 `{policy_params['bucket']}` | 1h ATR `{atr_1h:.6g}` (`{plan_out['market']['atr_1h_pct']:.2f}%`) | 4h ADX(14) `{adx_txt}`",
                    f"- **入场与 1R 锚点**: 入场 `{policy_params['entry_price']}` | 初始硬损 `{policy_params['initial_sl']}` (宽度 `{policy_params['sl_dist_pct']:.2f}%`, 1R=`{policy_params['unit_r_px']}`)",
                    f"- **交易规则与仓位**: tick=`{tick_size}` step=`{step_size}` minNotional=`{min_notional}U` | 数量 `{qty_val}` ({qty_source}, 名义 `{plan_out['notional_usdt']:.2f}U`, 净值 `{equity_val:.2f}U`)",
                    f"- **Step 1 · 半险降险 (`HALF_RISK`)**: 触 `{policy_params['half_risk_trigger']}` (`+{policy_params['half_risk_r']}R`) → 止损推至 `{policy_params['half_risk_sl']}` (`{policy_params['half_risk_sl_r']}R`)",
                    f"- **Step 2 · 真保本 (`BE`)**: 触 `{policy_params['be_trigger']}` (`max({policy_params['be_trigger_r']}R, {policy_params['be_trigger_atr']}×ATR)`) → 止损推至 `{policy_params['be_sl']}` (含 `{args.fee_buffer_bps:g}bps` 缓冲)",
                    f"- **Step 3 · TP1 减仓与 100U 折叠**: 参考 TP1 `{policy_params['trim_price']}` (`+{policy_params['tp1_r']}R`, 比例 `{policy_params['trim_ratio']*100:.0f}%`) → {fold_txt}",
                    f"- **Step 4 · 宽 Chandelier 追踪 (`CHANDELIER`)**: `{policy_params['chandelier_k_atr']}×1h ATR` (最小回调 `{policy_params['min_trail_cb_pct']}%` | 冷却 `{policy_params['cooldown_s']:.0f}s` | 防刷死区 `max({policy_params['min_step_atr']}×ATR, {policy_params['min_step_pct']*100:.2f}%)` | 3-tick 确认)",
                ]
                for w in policy_params.get("warnings") or []:
                    lines.append(f"- ⚠️ **警告**: {w}")
                if "applied" in plan_out:
                    ap = plan_out["applied"]
                    lines.append(
                        f"- ✅ **已下发 8890 实时托管**: `guard_key={ap.get('guard_key')}` | `stage={ap.get('stage')}` | `control_shadow={ap.get('control_shadow_id') or '-'}`"
                    )
                print("\n".join(lines), flush=True)
                return 0

            if args.command == "guard-oco":
                from pathlib import Path as _Path

                spec_path = _Path(args.spec_file)
                if not spec_path.exists():
                    raise PlanValidationError(f"未找到 OCO 配置文件: {spec_path}")
                raw_spec = json.loads(spec_path.read_text(encoding="utf-8"))
                cands = raw_spec["candidates"] if isinstance(raw_spec, dict) else raw_spec
                eff_gid = args.group_id or (raw_spec.get("group_id") if isinstance(raw_spec, dict) else None)
                eff_max_fills = args.max_fills
                if isinstance(raw_spec, dict) and raw_spec.get("max_fills") is not None and args.max_fills == 1:
                    eff_max_fills = int(raw_spec["max_fills"])

                if not getattr(args, "local", False):
                    from .guard_manager import delegate_guard_oco_to_cockpit

                    delegated = delegate_guard_oco_to_cockpit(
                        candidates=cands,
                        user_approval=args.approve,
                        max_fills=eff_max_fills,
                        poll_seconds=args.interval,
                        expire_hours=args.expire_hours,
                        group_id=eff_gid,
                        register_cockpit_be=not args.no_cockpit_be,
                    )
                    if delegated is not None:
                        print(json.dumps(delegated, ensure_ascii=False, indent=2), flush=True)
                        return 0

                res = planner.guard_oco_group(
                    candidates=cands,
                    user_approval=args.approve,
                    max_fills=eff_max_fills,
                    poll_seconds=args.interval,
                    expire_hours=args.expire_hours,
                    group_id=eff_gid,
                    register_cockpit_be=not args.no_cockpit_be,
                )
                print(json.dumps(res, ensure_ascii=False, indent=2), flush=True)
                return 0

            if args.command == "protect":
                res = planner.protect_position(
                    symbol=args.symbol,
                    stop_loss=args.sl,
                    user_approval=args.approve,
                    tp1=args.tp1,
                    tp2=args.tp2,
                    tp1_ratio=args.tp1_ratio,
                    trail_activate=(args.be_trigger if args.trail_cb is not None else None),
                    trail_cb=args.trail_cb,
                    trail_cb2=args.trail_cb2,
                    position_side=args.position_side,
                    replace_sl=args.replace_sl,
                    be_sl=args.be_sl,
                    fee_buffer_bps=args.fee_buffer_bps,
                    allow_cloud_trailing=(args.trail_cb is not None),
                )
                print(json.dumps(res, ensure_ascii=False, indent=2), flush=True)
                if args.watch:
                    from .guard_manager import delegate_guard_be_to_cockpit

                    delegated = delegate_guard_be_to_cockpit(
                        symbol=args.symbol,
                        user_approval=args.approve,
                        be_trigger=args.be_trigger,
                        be_sl=args.be_sl,
                        lock_trigger=args.lock_trigger,
                        lock_sl=args.lock_sl,
                        position_side=res["position_side"],
                        fee_buffer_bps=args.fee_buffer_bps,
                        poll_seconds=args.interval,
                        max_hours=args.max_hours,
                    )
                    if delegated is not None:
                        print(json.dumps(delegated, ensure_ascii=False, indent=2), flush=True)
                        return 0
                    watch_res = planner.guard_position_breakeven(
                        symbol=args.symbol,
                        user_approval=args.approve,
                        be_trigger=args.be_trigger,
                        be_sl=args.be_sl,
                        lock_trigger=args.lock_trigger,
                        lock_sl=args.lock_sl,
                        position_side=res["position_side"],
                        fee_buffer_bps=args.fee_buffer_bps,
                        poll_seconds=args.interval,
                        max_hours=args.max_hours,
                    )
                    print(json.dumps(watch_res, ensure_ascii=False, indent=2), flush=True)
                return 0

            if args.command == "risk-check":
                from .planner import compute_autonomous_tier_limits

                daily = planner.get_today_bjt_net_pnl()
                acct_raw = client.get_futures_account()
                equity_val = float(
                    acct_raw.get("totalMarginBalance")
                    or acct_raw.get("totalWalletBalance")
                    or 0.0
                )
                tier_limits = compute_autonomous_tier_limits(equity_val)
                open_pos = [
                    r
                    for r in client.get_futures_positions()
                    if abs(float(r.get("positionAmt", 0) or 0)) > 1e-12
                ]
                from .planner import is_gold_symbol

                open_keys = {
                    f"{str(r.get('symbol', '')).upper()}:{'LONG' if float(r.get('positionAmt', 0) or 0) > 0 else 'SHORT'}"
                    for r in open_pos
                }
                core_slots_map = planner.load_core_slots(active_keys=open_keys)
                regular_pos = []
                core_pos = []
                gold_pos = []
                labeled_symbols = []
                for r in open_pos:
                    rsym = str(r.get("symbol", "")).upper()
                    rps = str(r.get("positionSide", "BOTH")).upper()
                    rdir = "LONG" if float(r.get("positionAmt", 0) or 0) > 0 else "SHORT"
                    rkey = f"{rsym}:{rdir}"
                    if is_gold_symbol(rsym):
                        gold_pos.append(r)
                        labeled_symbols.append(f"{rsym}:{rps}(黄金独立槽)")
                    elif rkey in core_slots_map:
                        core_pos.append(r)
                        labeled_symbols.append(f"{rsym}:{rps}(C轨独立槽)")
                    else:
                        regular_pos.append(r)
                        labeled_symbols.append(f"{rsym}:{rps}")
                limit_val = (
                    abs(float(args.daily_limit))
                    if args.daily_limit is not None
                    else float(tier_limits["daily_loss_limit_usdt"])
                )
                tripped = float(daily["net_total"]) <= -limit_val
                out = {
                    **daily,
                    "equity_usdt": round(equity_val, 4),
                    "tier": tier_limits["tier"],
                    "tier_max_risk_usdt": tier_limits["max_risk_usdt"],
                    "tier_portfolio_risk_pct": tier_limits.get("portfolio_risk_pct"),
                    "tier_core_risk_pct": tier_limits.get("core_risk_pct"),
                    "tier_gold_risk_pct": tier_limits.get("gold_risk_pct"),
                    "tier_total_with_core_pct": tier_limits.get("total_with_core_pct"),
                    "tier_max_positions": tier_limits.get("max_positions"),
                    "daily_loss_limit_usdt": limit_val,
                    "autonomous_circuit_breaker_tripped": tripped,
                    "open_positions": len(regular_pos),
                    "total_open_positions": len(open_pos),
                    "core_open_positions": len(core_pos),
                    "gold_open_positions": len(gold_pos),
                    "open_symbols": labeled_symbols,
                }
                if args.json:
                    print(json.dumps(out, ensure_ascii=False, indent=2))
                else:
                    cb_txt = "已熔断锁死自主开仓" if tripped else "正常（未触及熔断）"
                    port_txt = (
                        f" | 常规组合上限 `{out['tier_portfolio_risk_pct']:g}%` / 长期 {out['tier_core_risk_pct']:g}% / 黄金 {str(out['tier_gold_risk_pct'])+'%' if out['tier_gold_risk_pct'] else '单笔限制'} / 含独立槽全局 `{out['tier_total_with_core_pct']:g}%`"
                        if out.get("tier_portfolio_risk_pct") is not None
                        else ""
                    )
                    print(
                        f"### 今日风控核对 ({out['date_bjt']} 北京)\n"
                        f"- **净值与分级**: `{out['equity_usdt']:.2f} U` (`{out['tier']}` | 单笔上限 `{out['tier_max_risk_usdt']:.2f} U`{port_txt})\n"
                        f"- **今日净盈亏**: `{out['net_total']:+.4f} U` "
                        f"(已实现 `{out['realized_pnl']:+.4f} U` | 手续费 `{out['commission']:+.4f} U` | 资金费 `{out['funding_fee']:+.4f} U`)\n"
                        f"- **自主开仓熔断线 (-{limit_val:.2f} U)**: **{cb_txt}**\n"
                        f"- **当前实盘持仓 (常规 {out['open_positions']}/{out['tier_max_positions']} | C轨 {out['core_open_positions']}/1 | 黄金 {out['gold_open_positions']}/2)**: {', '.join(out['open_symbols']) or '空仓'}"
                    )
                return 0

            if args.command == "pulse":
                from . import pulse as pulse_mod

                if getattr(args, "boot", False):
                    boot_fn = getattr(pulse_mod, "format_boot_dna", None)
                    if callable(boot_fn):
                        sig = inspect.signature(boot_fn)
                        if "settings_or_client" in sig.parameters:
                            boot_out = boot_fn(client, settings)
                        else:
                            kwargs: dict[str, Any] = {}
                            if "client" in sig.parameters:
                                kwargs["client"] = client
                            if "settings" in sig.parameters:
                                kwargs["settings"] = settings
                            if len(sig.parameters) == 0:
                                boot_out = boot_fn()
                            elif kwargs:
                                boot_out = boot_fn(**kwargs)
                            else:
                                boot_out = boot_fn(client, settings)
                        if args.json and not isinstance(boot_out, str):
                            print(json.dumps(boot_out, ensure_ascii=False, indent=2))
                        else:
                            print(boot_out if isinstance(boot_out, str) else json.dumps(boot_out, ensure_ascii=False, indent=2))
                        return 0
                    # Graceful fallback DNA summary if format_boot_dna not yet present
                    acct_raw = client.get_futures_account()
                    eq_val = min(
                        float(acct_raw.get("totalWalletBalance") or acct_raw.get("totalMarginBalance") or 0.0),
                        float(acct_raw.get("totalMarginBalance") or acct_raw.get("totalWalletBalance") or 0.0),
                    )
                    from .planner import compute_autonomous_tier_limits

                    tl = compute_autonomous_tier_limits(eq_val)
                    dna = {
                        "risk_equity_usdt": round(eq_val, 4),
                        "tier_limits": tl,
                        "active_oco_groups": len(default_state_store(settings.data_dir).list_active_oco_groups()),
                        "pending_events": len(default_state_store(settings.data_dir).list_events_since(status="PENDING")),
                    }
                    print(json.dumps(dna, ensure_ascii=False, indent=2))
                    return 0

                view_mode = (getattr(args, "view", None) or os.getenv("DESK_DEFAULT_PULSE_VIEW") or "legacy").strip().lower()
                if view_mode not in {"legacy", "facts"}:
                    view_mode = "legacy"

                tg_payload: dict[str, Any] | None = None
                if not getattr(args, "no_tg", False):
                    try:
                        from .tg_intel import sync_tg_channels

                        tg_payload = sync_tg_channels(settings, timeout=8.0)
                    except Exception as tg_exc:
                        tg_payload = {
                            "channels": [],
                            "fetched_total": 0,
                            "inserted_total": 0,
                            "skipped_total": 0,
                            "new_candidates": [],
                            "new_filtered": [],
                            "needs_flash_screen": False,
                            "errors": [f"tg_sync_error: {tg_exc}"],
                        }

                if view_mode == "facts":
                    from .facts import format_facts_report

                    rep = pulse_mod.run_facts_pulse(
                        client,
                        settings,
                        external_intel=tg_payload,
                        persist_snapshot=bool(getattr(args, "persist_snapshot", False)),
                    )
                    if args.json:
                        print(json.dumps(rep, ensure_ascii=False, indent=2))
                    else:
                        print(format_facts_report(rep))
                    return 0

                rep = pulse_mod.run_active_pulse(client, settings, top_challengers=args.top)
                if tg_payload is not None:
                    rep["tg_intel"] = tg_payload
                if args.json:
                    print(json.dumps(rep, ensure_ascii=False, indent=2))
                else:
                    print(pulse_mod.format_pulse_report(rep))
                return 0

            if args.command == "research":
                from .research import (
                    ResearchBudget,
                    format_research_report,
                    research_evidence,
                    research_flow,
                    research_scenario,
                    research_structure,
                )

                act = args.research_action
                if act == "structure":
                    ivs = [x.strip() for x in str(args.intervals or "15m,1h,4h,1d").split(",") if x.strip()]
                    out = research_structure(
                        client,
                        settings,
                        symbol=args.symbol,
                        intervals=ivs,
                        as_of_utc=args.as_of,
                        budget=ResearchBudget(max_requests=args.max_requests),
                    )
                elif act == "flow":
                    out = research_flow(
                        client,
                        settings,
                        symbol=args.symbol,
                        as_of_utc=args.as_of,
                        budget=ResearchBudget(max_requests=args.max_requests),
                    )
                elif act == "scenario":
                    out = research_scenario(
                        symbol=args.symbol,
                        direction=args.direction,
                        entry_price=args.entry,
                        stop_loss=args.sl,
                        target_price=args.tp,
                        quantity=args.qty,
                        horizon_hours=args.horizon_hours,
                        funding_rate_8h=args.funding_rate,
                        spread_bps=args.spread_bps,
                        risk_equity_usdt=args.equity,
                        current_portfolio_risk_usdt=args.current_risk,
                        entry_is_maker=not bool(args.taker_entry),
                        target_is_maker=bool(args.maker_tp),
                    )
                elif act == "evidence":
                    out = research_evidence(
                        settings.data_dir,
                        snapshot_id=args.snapshot_id,
                        symbol=args.symbol,
                        field_path=args.field_path,
                    )
                else:
                    raise ValueError(f"unsupported research action: {act}")
                if args.json:
                    print(json.dumps(out, ensure_ascii=False, indent=2))
                else:
                    print(format_research_report(out))
                return 0

            if args.command == "decision":
                from .decision_store import DecisionStore, build_canonical_execution_params

                ds = DecisionStore(default_state_store(settings.data_dir))
                if args.decision_action == "lock":
                    exec_params: dict[str, Any] | None = None
                    if args.action in {"LONG", "SHORT"} and args.entry and args.sl:
                        tick_size: float | None = None
                        step_size: float | None = None
                        try:
                            tick_size, step_size, _, _ = planner._lookup_futures_symbol_rules(args.symbol.strip().upper())
                        except Exception:
                            tick_size, step_size = None, None
                        exec_params = build_canonical_execution_params(
                            symbol=args.symbol.strip().upper(),
                            direction=args.action,
                            entry_price=args.entry,
                            stop_loss=args.sl,
                            take_profit=args.tp,
                            partial_tp=args.partial_tp,
                            quantity=args.qty,
                            risk_budget_usdt=args.risk,
                            order_type=args.order_type,
                            tif=args.tif,
                            tick_size=tick_size,
                            step_size=step_size,
                        )
                    passive_eval: dict[str, Any] | None = None
                    if args.passive_long_note or args.passive_short_note:
                        passive_eval = {
                            "pullback_long": {"note": str(args.passive_long_note or "").strip()},
                            "bounce_short": {"note": str(args.passive_short_note or "").strip()},
                        }
                    card = ds.lock_decision_card(
                        opportunity_id=args.opportunity_id,
                        snapshot_id=args.snapshot_id,
                        symbol=args.symbol,
                        chosen_action=args.action,
                        hypotheses={
                            "LONG": {"evidence": args.long_ev, "counter_evidence": args.long_counter, "invalidation": args.long_inv},
                            "SHORT": {"evidence": args.short_ev, "counter_evidence": args.short_counter, "invalidation": args.short_inv},
                            "WAIT": {"waiting_for": args.wait_for, "expires_in_min": args.wait_exp},
                        },
                        ttl_minutes=args.ttl_min,
                        user_exposed=bool(args.user_exposed),
                        user_opinion_note=args.user_note,
                        execution_params=exec_params,
                        risk_budget_usdt=exec_params["risk_budget_usdt"] if exec_params else args.risk,
                        no_passive_order_reason=args.no_passive_reason,
                        passive_eval=passive_eval,
                        chosen_path=args.chosen_path,
                        wait_category=args.wait_category,
                    )
                    print(json.dumps(card, ensure_ascii=False, indent=2))
                    return 0
                if args.decision_action == "list":
                    items = ds.list_cards(symbol=args.symbol, limit=args.limit)
                    print(json.dumps({"count": len(items), "cards": items}, ensure_ascii=False, indent=2))
                    return 0
                if args.decision_action == "blind-view":
                    bundle = ds.get_blind_review_bundle(args.card_id)
                    print(json.dumps(bundle, ensure_ascii=False, indent=2))
                    return 0
                if args.decision_action == "trial-report":
                    rep = ds.compute_trial_daily_report(days=args.days)
                    if args.json:
                        print(json.dumps(rep, ensure_ascii=False, indent=2))
                    else:
                        s = rep["summary"]
                        pc = s.get("path_counts") or {}
                        wb = s.get("wait_breakdown") or {}
                        print(f"### v8 七天试运行观察日报（最近 {rep['window_days']} 天 | P0待处理={rep['pending_p0_events']}）")
                        print(
                            f"- 开关: decision_cards={rep['feature_switches']['decision_cards_enabled']} "
                            f"| enforce={rep['feature_switches']['decision_card_enforced']}"
                        )
                        print(
                            f"- 五路径选择: 现价多={pc.get('SPOT_LONG', 0)} / 现价空={pc.get('SPOT_SHORT', 0)} / "
                            f"回踩多被动={pc.get('PASSIVE_PULLBACK_LONG', 0)} / 反抽空被动={pc.get('PASSIVE_BOUNCE_SHORT', 0)} / "
                            f"彻底观望={pc.get('STRICT_WAIT', 0)}"
                        )
                        print(
                            f"- WAIT分类(共{s['wait_cards_total']}): 合理观望={wb.get('REASONABLE_WAIT', 0)} / "
                            f"风险约束={wb.get('RISK_CONSTRAINED', 0)} / 漏挂被动={wb.get('MISSED_PASSIVE_SETUP', 0)} "
                            f"(缺说明={s['wait_missing_no_passive_reason']})"
                        )
                        print(
                            f"- 下单意图={s['order_intents_total']} (一致={s['params_match_count']}, "
                            f"PARAMS_MISMATCH={s['params_mismatch_count']}, 修订重发={s['cards_reissued_count']}) | "
                            f"被动单={s['passive_orders_placed']} (成交={s['passive_orders_filled']}, "
                            f"撤单={s['passive_orders_canceled']}, 成交率={s['passive_fill_rate']}, "
                            f"平均计划RR={s['passive_avg_rr']}) | 新系统拦截={s['v8_blocked_normal_trades']}"
                        )
                        for drow in rep["daily"]:
                            dwb = drow.get("wait_breakdown") or {}
                            print(
                                f"  * {drow['date_bjt']}: 卡={drow['cards_total']} WAIT={drow['wait_cards_total']}"
                                f"(合理{dwb.get('REASONABLE_WAIT', 0)}/风控{dwb.get('RISK_CONSTRAINED', 0)}/漏挂{dwb.get('MISSED_PASSIVE_SETUP', 0)}) "
                                f"失配={drow['params_mismatch_count']} 被动单={drow['passive_orders_placed']}"
                                f"(成{drow['passive_orders_filled']}/撤{drow['passive_orders_canceled']}) "
                                f"未埋伏大波动(>2.5%)={drow['missed_moves_without_passive_count']} "
                                f"拦截={drow['v8_blocked_normal_trades']}"
                            )
                    return 0
                raise ValueError(f"unsupported decision action: {args.decision_action}")

            if args.command == "events":
                store = default_state_store(settings.data_dir)
                if args.events_action == "pending":
                    batch = store.fetch_pending_batch(after_seq=0, limit=max(1, int(args.limit)))
                    summary = store.pending_summary()
                    out = {"summary": summary, "p0_events": batch.get("p0_events", []), "events": batch.get("events", [])}
                    print(json.dumps(out, ensure_ascii=False, indent=2))
                    return 0
                if args.events_action == "resolve":
                    updated = store.resolve_event(
                        args.event_id,
                        actor=args.actor,
                        note=args.note,
                        actor_source=args.actor_source,
                    )
                    out = {
                        "resolved": updated,
                        "event_id": args.event_id,
                        "actor": args.actor,
                        "actor_source": args.actor_source,
                        "remaining_summary": store.pending_summary(),
                    }
                    print(json.dumps(out, ensure_ascii=False, indent=2))
                    return 0 if updated > 0 else 1
                raise ValueError(f"unsupported events action: {args.events_action}")

            if args.command == "watchdog-check":
                from .ops_watchdog import check_cockpit_liveness

                url = f"http://{args.host}:{args.port}/api/health"
                probe = check_cockpit_liveness(health_url=url)
                print(json.dumps(probe, ensure_ascii=False, indent=2))
                return 0 if probe.get("ok") else 1

            if args.command == "scorecard":
                from .pulse import compute_scorecard, format_scorecard

                sc_sig = inspect.signature(compute_scorecard)
                sc_kwargs: dict[str, Any] = {"days": args.days}
                if "with_shadows" in sc_sig.parameters:
                    sc_kwargs["with_shadows"] = bool(getattr(args, "with_shadows", False))
                if "split_source" in sc_sig.parameters:
                    sc_kwargs["split_source"] = bool(getattr(args, "split_source", False))
                if "campaign_mode" in sc_sig.parameters:
                    sc_kwargs["campaign_mode"] = bool(getattr(args, "campaign", False))
                sc = compute_scorecard(client, settings, **sc_kwargs)
                if getattr(args, "with_shadows", False) and "shadows" not in sc:
                    sh_items = default_state_store(settings.data_dir).list_shadow_trades(limit=200)
                    settled = [s for s in sh_items if s["status"] != "OPEN"]
                    sc["shadows"] = {
                        "total": len(sh_items),
                        "open": len(sh_items) - len(settled),
                        "settled": len(settled),
                        "total_sim_r": round(sum(float(s.get("sim_r") or 0.0) for s in settled), 3),
                        "total_sim_pnl_usdt": round(sum(float(s.get("sim_pnl_usdt") or 0.0) for s in settled), 4),
                        "items": sh_items[:20],
                    }
                if args.json:
                    print(json.dumps(sc, ensure_ascii=False, indent=2))
                else:
                    print(format_scorecard(sc))
                return 0

            if args.command == "autopsy":
                from .pulse import compute_trade_autopsy, format_trade_autopsy

                au = compute_trade_autopsy(
                    client,
                    settings,
                    days=args.days,
                    symbol=args.symbol,
                    post_exit_hours=args.post_hours,
                )
                if args.json:
                    print(json.dumps(au, ensure_ascii=False, indent=2))
                else:
                    print(format_trade_autopsy(au))
                return 0

            if args.command == "sentinel":
                levels = parse_watch_levels(args.levels)
                res = run_sentinel(
                    client,
                    settings,
                    watch_positions=not args.no_watch_positions,
                    levels=levels,
                    spike_pct=args.spike_pct,
                    equity_drop_usdt=args.equity_drop,
                    deadline_bjt=args.deadline_bjt,
                    max_minutes=args.max_minutes,
                    poll_seconds=args.interval,
                )
                print(json.dumps(res, ensure_ascii=False), flush=True)
                return 0

            if args.command == "status":
                snap = snap_svc.collect_account_snapshot(
                    include_market=False,
                    save=False,
                    include_audit=False,
                    futures_only=not args.full,
                )
                bjt = timezone(timedelta(hours=8))
                now_utc = datetime.now(timezone.utc)
                live_syms = {p.symbol for p in snap.futures_positions} | {o.symbol for o in snap.open_orders}
                ann_store = AnnotationStore(settings)
                ann_store.prune_expired(now_utc=now_utc, keep_symbols=live_syms)
                anns = ann_store.list_annotations(active_only=True)
                ann_syms = {a.symbol for a in anns}
                ann_items = []
                for a in anns:
                    rem_min = None
                    exp_bjt = "-"
                    try:
                        if a.expires_at:
                            exp_dt = datetime.fromisoformat(a.expires_at.replace("Z", "+00:00"))
                        else:
                            created_dt = datetime.fromisoformat(a.created_at.replace("Z", "+00:00"))
                            exp_dt = created_dt + timedelta(hours=float(a.valid_hours or 3.0))
                        rem_min = int((exp_dt - now_utc).total_seconds() // 60)
                        exp_bjt = exp_dt.astimezone(bjt).strftime("%m-%d %H:%M")
                    except Exception:
                        pass
                    ann_items.append(
                        {
                            "symbol": a.symbol,
                            "bias": a.bias,
                            "entry": a.entry_price,
                            "sl": a.stop_loss,
                            "tp": a.take_profit,
                            "expires_bjt": exp_bjt,
                            "remaining_minutes": rem_min,
                        }
                    )
                active_guards = load_active_guards(settings.data_dir, prune_dead=True)
                orphan_orders = [
                    o
                    for o in snap.open_orders
                    if o.market == "FUTURES"
                    and not o.reduce_only
                    and not o.close_position
                    and o.symbol not in ann_syms
                ]
                unguarded_entries = [
                    o
                    for o in snap.open_orders
                    if o.market == "FUTURES"
                    and not o.reduce_only
                    and not o.close_position
                    and not o.is_algo
                    and o.order_type == "LIMIT"
                    and str(o.order_id) not in active_guards
                ]
                if args.json:
                    print(
                        json.dumps(
                            {
                                "equity_usdt": snap.total_equity_usdt,
                                "futures_available_usdt": snap.futures_available_usdt,
                                "positions": [p.model_dump() for p in snap.futures_positions],
                                "open_orders": [o.model_dump() for o in snap.open_orders],
                                "active_annotations": ann_items,
                                "active_guards": list(active_guards.values()),
                                "orphan_orders": [o.model_dump() for o in orphan_orders],
                                "errors": snap.errors,
                            },
                            ensure_ascii=False,
                            indent=2,
                        )
                    )
                    return 0

                lines = [
                    f"### 币安快速状态核对 ({datetime.now(bjt).strftime('%m-%d %H:%M:%S')} 北京)",
                    f"- **净值 / 可用保证金**: `{snap.total_equity_usdt:.2f} U` / `{snap.futures_available_usdt:.2f} U`",
                ]
                if snap.futures_positions:
                    for p in snap.futures_positions:
                        lines.append(
                            f"- **实盘持仓**: `{p.symbol} {p.side} {p.leverage}x` qty=`{p.quantity}` "
                            f"开=`{p.entry_price}` 标=`{p.mark_price}` 浮盈=`{p.unrealized_pnl:+.2f}U` "
                            f"SL=`{p.stop_loss_prices or '无'}` TP=`{p.take_profit_prices or '无'}`"
                        )
                else:
                    lines.append("- **实盘持仓**: 空仓 (0 持仓)")

                if snap.open_orders:
                    for o in snap.open_orders:
                        px = o.stop_price if o.stop_price > 0 else o.price
                        algo_tag = "[ALGO] " if o.is_algo else ""
                        ps_tag = f" posSide=`{o.position_side}`" if o.position_side in {"LONG", "SHORT"} else ""
                        lines.append(
                            f"- **活跃挂单**: {algo_tag}`{o.symbol}` #{o.order_id} `{o.side} {o.order_type}`"
                            f"{ps_tag} qty=`{o.orig_qty}` px=`{px}` closePos=`{o.close_position}`"
                        )
                else:
                    lines.append("- **活跃挂单**: 0 笔")

                if active_guards:
                    for g in active_guards.values():
                        if g.get("guard_type") == "guard_be":
                            be_txt = (
                                f" BE:{g.get('be_trigger')}->{g.get('be_sl')}"
                                if g.get("be_trigger") is not None
                                else ""
                            )
                            lk_txt = (
                                f" LOCK:{g.get('lock_trigger')}->{g.get('lock_sl')}"
                                if g.get("lock_trigger") is not None
                                else ""
                            )
                            host_tag = (
                                " [8890常驻托管]"
                                if g.get("hosted_by") == "cockpit_8890"
                                else ""
                            )
                            lines.append(
                                f"- **独立守护进程 (保本/锁盈)**: `{g.get('symbol')} {g.get('position_side')}`"
                                f"{host_tag} PID=`{g.get('pid')}` [{be_txt.strip()}{' | ' if be_txt and lk_txt else ''}{lk_txt.strip()}] "
                                f"状态=`{g.get('stage', '-')}`"
                            )
                        else:
                            exp_txt = f" expire={g.get('expire_hours')}h" if g.get("expire_hours") else ""
                            tp1_txt = f" TP1=`{g.get('partial_tp')}`" if g.get("partial_tp") is not None else ""
                            oco_tag = f" [OCO:{g.get('group_id')}]" if g.get("guard_type") == "guard_oco" else ""
                            lines.append(
                                f"- **独立守护进程**:{oco_tag} `{g.get('symbol')}` #{g.get('order_id')} PID=`{g.get('pid')}` "
                                f"SL=`{g.get('sl')}`{tp1_txt} TP=`{g.get('tp')}`{exp_txt}"
                            )
                else:
                    lines.append("- **独立守护进程**: 0 个")

                if ann_items:
                    for it in ann_items:
                        rem_s = (
                            f"已过期{-it['remaining_minutes']}m"
                            if (it["remaining_minutes"] is not None and it["remaining_minutes"] < 0)
                            else f"剩{it['remaining_minutes']}m"
                        )
                        lines.append(
                            f"- **AI 方案**: `{it['symbol']} [{it['bias']}]` 入 `{it['entry']}` / 损 `{it['sl']}` / 盈 `{it['tp']}` "
                            f"(至 `{it['expires_bjt']}` · {rem_s})"
                        )
                else:
                    lines.append("- **AI 方案**: 0 条")

                for oo in orphan_orders:
                    lines.append(
                        f"- ⚠️ **孤儿遗留挂单提醒**: `{oo.symbol}` #{oo.order_id} ({oo.side} @ {oo.price}) 已无对应生效中 AI 方案，建议确认是否撤单！"
                    )
                for uo in unguarded_entries:
                    lines.append(
                        f"- ⚠️ **未发现独立守护进程**: `{uo.symbol}` #{uo.order_id} ({uo.side} @ {uo.price}) 未登记在 active_guards 中（IDE 重启可能导致非独立守护掉线）。"
                    )
                for err in snap.errors:
                    lines.append(f"- ⚠️ **采集报错**: {err}")
                print("\n".join(lines))
                return 0

    except (
        BinanceApiError,
        TradingDisabledError,
        AuthorizationGateError,
        PlanValidationError,
        PlanNotFoundError,
        ValueError,
        KeyError,
    ) as exc:
        print(f"操作未完成: {exc}", file=sys.stderr)
        return 1
    return 0
