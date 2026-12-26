from __future__ import annotations

import html
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

import httpx

from .config import Settings
from .state_store import DeskStateStore, default_state_store

# Public Telegram channels are strictly opt-in via data/tg_channels.json or DESK_TG_CHANNELS env var.
DEFAULT_TG_CHANNELS: tuple[str, ...] = ()

TG_WEB_PREVIEW_URL = "https://t.me/s/{channel}"
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

# Stage-1 zero-token deterministic ad/solicitation & pure after-the-fact brag keywords
# (conservative: never drops real signal posts with concrete prices or new entry intent)
_HARD_AD_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("VIP/会员群招揽", re.compile(r"(點擊加入|点击加入|加入內部會員|加入内部会员|翻倉會員群|翻仓会员群|報名入群|报名入群|免費帶單|免费带单|私信領取|私信领取|掃碼進群|扫码进群)")),
    ("一键跟单/助理引流", re.compile(r"(全自動一鍵跟單|全自动一键跟单|一鍵跟單聯繫|一键跟单联系|跟單0分潤|跟单0分润|聯繫助理|联系助理|加助理|返[佣傭]|邀請碼|邀请码|註冊鏈接|注册链接)")),
    ("社群广告标签", re.compile(r"#[^\s#]*(?:會員群|会员群|VIP|跟單|跟单|社群|福利)", re.IGNORECASE)),
)

_PURE_BRAG_RE = re.compile(
    r"(?:直接翻倍|翻倍[了啦！!💋👍🚀🔥]*$|爽吃|談笑間[^。\n]{0,12}獲利|拿下[兩两三四五六七八九十\d]+倍|拿下獲利|拿下获利|高額收益|高额收益|\d+\s*[Uu]\s*拿下)",
    re.IGNORECASE,
)

_NEW_ACTION_OR_LEVEL_RE = re.compile(
    r"(?:\b(?:EP|TP\d?|SL|ENTRY|STOP|TARGET)\s*[:：=]?\s*\d|"
    r"(?:清算點|清算点|強平|强平|止損|止损|止盈|入場|入场|開倉|开仓|點位|点位)[^。\n]{0,12}\d|"
    r"市[價价][多空補补]|掛[單单]|挂[单單]|回[踩調调測测]|突破|等待|預[期計]|预期|關注|关注|[做看][多空漲涨跌])",
    re.IGNORECASE,
)

# Ticker hashtags / cashtags like #BTC, #MU, #SKHYNIX, $ETH (ASCII 2-12 chars)
_TICKER_TAG_RE = re.compile(r"(?:(?<=^)|(?<=[\s,，。|/(\[]))[#$]([A-Za-z][A-Za-z0-9]{1,11})\b")
_TICKER_STOPWORDS = frozenset({"VIP", "AD", "APP", "BOT", "TG", "NEW", "HOT", "LIVE", "FREE", "TEST", "HTTP", "HTTPS"})


def load_tg_channels(data_dir: Path | str | None = None) -> list[str]:
    """Load configured read-only public TG channels from data/tg_channels.json or DESK_TG_CHANNELS env var."""
    if data_dir is not None:
        cfg_path = Path(data_dir) / "tg_channels.json"
        if cfg_path.exists():
            try:
                raw = json.loads(cfg_path.read_text(encoding="utf-8"))
                items = raw.get("channels") if isinstance(raw, dict) else raw
                if isinstance(items, list):
                    cleaned: list[str] = []
                    for item in items:
                        handle = item.get("handle") if isinstance(item, dict) else item
                        enabled = item.get("enabled", True) if isinstance(item, dict) else True
                        if not enabled:
                            continue
                        h = str(handle or "").strip().lower().lstrip("@")
                        if h and h not in cleaned:
                            cleaned.append(h)
                    if cleaned:
                        return cleaned
            except Exception:
                pass
    env_raw = os.getenv("DESK_TG_CHANNELS", "").strip()
    if env_raw:
        cleaned_env: list[str] = []
        for raw_item in env_raw.split(","):
            h = raw_item.strip().lower().lstrip("@")
            if h and h not in cleaned_env:
                cleaned_env.append(h)
        if cleaned_env:
            return cleaned_env
    return list(DEFAULT_TG_CHANNELS)


def _strip_tg_html(raw_html: str) -> str:
    """Convert Telegram web preview message HTML snippet to clean plain text."""
    if not raw_html:
        return ""
    s = re.sub(r"<br\s*/?>", "\n", raw_html, flags=re.IGNORECASE)
    # Keep visible emoji characters inside <tg-emoji>...<b>🔥</b>...</tg-emoji> and strip remaining tags
    s = re.sub(r"<[^>]+>", "", s)
    s = html.unescape(s)
    # Normalize excessive spaces per line while preserving newlines
    lines = [re.sub(r"[ \t]+", " ", ln).strip() for ln in s.splitlines()]
    return "\n".join(ln for ln in lines if ln != "").strip()


def extract_tickers(text: str, reply_text: str = "") -> list[str]:
    """Extract uppercase crypto/equity ticker tags (#BTC, #MU, $ETH, etc.) from message text."""
    found: list[str] = []
    for blob in (text, reply_text):
        for m in _TICKER_TAG_RE.finditer(blob or ""):
            tok = m.group(1).upper()
            if tok in _TICKER_STOPWORDS or tok.isdigit():
                continue
            if tok not in found:
                found.append(tok)
    return found


def classify_tg_message_rule(msg: dict[str, Any]) -> tuple[str, str]:
    """Stage-1 deterministic prefilter: catch obvious service noise & solicitation ads at zero token cost."""
    text = str(msg.get("text") or "").strip()
    reply_text = str(msg.get("reply_text") or "").strip()
    is_service = bool(msg.get("is_service"))

    if is_service:
        return ("NOISE_RULE", "系统服务消息(置顶/改名等)")
    if not text and not reply_text:
        return ("NOISE_RULE", "纯媒体无正文")

    # Never rule-drop a post containing concrete trade levels (let flash subagent judge nuance)
    has_concrete_levels = bool(
        re.search(
            r"(?:\b(?:EP|TP\d?|SL|ENTRY|STOP|TARGET)\s*[:：=]?\s*\d|"
            r"(?:清算點|清算点|強平|强平|止損|止损|止盈|入場|入场|開倉|开仓|點位|点位)[^。\n]{0,12}\d)",
            text,
            re.IGNORECASE,
        )
    )
    if not has_concrete_levels:
        for reason, pat in _HARD_AD_PATTERNS:
            if pat.search(text):
                return ("AD_RULE", reason)
        if _PURE_BRAG_RE.search(text) and not _NEW_ACTION_OR_LEVEL_RE.search(text):
            return ("BRAG_RULE", "事后晒单/翻倍宣传(无新入场或点位)")

    return ("CANDIDATE", "")


def parse_tg_channel_html(channel: str, html_text: str) -> list[dict[str, Any]]:
    """Parse public https://t.me/s/<channel> HTML into structured message dicts (std-lib regex, zero bs4 dep)."""
    ch = channel.strip().lower().lstrip("@")
    title_m = re.search(r'<meta\s+property="og:title"\s+content="([^"]*)"', html_text)
    channel_title = html.unescape(title_m.group(1)).strip() if title_m else ch

    blocks = html_text.split("tgme_widget_message_wrap")[1:]
    parsed: list[dict[str, Any]] = []
    seen_ids: set[int] = set()

    for block in blocks:
        post_m = re.search(r'data-post="([^/"]+)/(\d+)"', block)
        if not post_m:
            continue
        post_ch = post_m.group(1).strip().lower()
        msg_id = int(post_m.group(2))
        if msg_id in seen_ids:
            continue
        seen_ids.add(msg_id)

        # Outer message div class check for service_message
        head_div_m = re.search(r'<div\s+class="([^"]*tgme_widget_message[^"]*)"', block[:600])
        head_cls = head_div_m.group(1) if head_div_m else ""
        is_service = "service_message" in head_cls

        # Quoted reply (if any)
        reply_to_id: int | None = None
        reply_text = ""
        reply_m = re.search(
            r'<a\s+class="tgme_widget_message_reply[^"]*"\s+href="[^"]*/(\d+)"[^>]*>(.*?)</a>',
            block,
            re.S,
        )
        if reply_m:
            try:
                reply_to_id = int(reply_m.group(1))
            except ValueError:
                reply_to_id = None
            rt_m = re.search(
                r'<div\s+class="tgme_widget_message_text\s+js-message_reply_text"[^>]*>(.*?)</div>',
                reply_m.group(2),
                re.S,
            )
            if rt_m:
                reply_text = _strip_tg_html(rt_m.group(1))

        # Main message text strictly matching js-message_text (never js-message_reply_text)
        main_txt_m = re.search(
            r'<div\s+class="tgme_widget_message_text\s+js-message_text"[^>]*>(.*?)</div>',
            block,
            re.S,
        )
        text = _strip_tg_html(main_txt_m.group(1)) if main_txt_m else ""
        if not text and is_service:
            svc_m = re.search(r'<div\s+class="tgme_widget_message_text"[^>]*>(.*?)</div>', block, re.S)
            if svc_m:
                text = _strip_tg_html(svc_m.group(1))

        time_m = re.search(r'<time[^>]+datetime="([^"]+)"', block)
        published_at = time_m.group(1).strip() if time_m else ""

        views_m = re.search(r'<span\s+class="tgme_widget_message_views">([^<]+)</span>', block)
        views = views_m.group(1).strip() if views_m else ""

        has_photo = "tgme_widget_message_photo_wrap" in block
        has_video = ("tgme_widget_message_video" in block) or ("tgme_widget_message_roundvideo" in block)

        rec: dict[str, Any] = {
            "channel": post_ch or ch,
            "message_id": msg_id,
            "post_key": f"{post_ch or ch}/{msg_id}",
            "channel_title": channel_title,
            "published_at": published_at,
            "text": text,
            "reply_to_id": reply_to_id,
            "reply_text": reply_text,
            "symbols": extract_tickers(text, reply_text),
            "has_photo": has_photo,
            "has_video": has_video,
            "is_service": is_service,
            "views": views,
        }
        verdict, reason = classify_tg_message_rule(rec)
        rec["rule_verdict"] = verdict
        rec["rule_reason"] = reason
        parsed.append(rec)

    parsed.sort(key=lambda x: int(x["message_id"]))
    return parsed


def fetch_tg_channel_posts(
    channel: str,
    *,
    proxy_url: str | None = None,
    timeout: float = 12.0,
    transport: httpx.BaseTransport | None = None,
) -> list[dict[str, Any]]:
    """Fetch and parse latest ~20 public posts from https://t.me/s/<channel> without login."""
    ch = channel.strip().lower().lstrip("@")
    url = TG_WEB_PREVIEW_URL.format(channel=ch)
    client_kwargs: dict[str, Any] = {
        "timeout": timeout,
        "follow_redirects": True,
        "headers": {"User-Agent": USER_AGENT},
    }
    if transport is not None:
        client_kwargs["transport"] = transport
        client_kwargs["trust_env"] = False
    elif proxy_url:
        client_kwargs["proxy"] = proxy_url
    with httpx.Client(**client_kwargs) as http:
        resp = http.get(url)
        resp.raise_for_status()
        return parse_tg_channel_html(ch, resp.text)


def sync_tg_channels(
    settings: Settings,
    *,
    channels: list[str] | None = None,
    timeout: float = 12.0,
    transport: httpx.BaseTransport | None = None,
    store: DeskStateStore | None = None,
    recent_hours: float = 0.0,
) -> dict[str, Any]:
    """Fetch public TG channels in parallel, deduplicate into SQLite, and return only unseen candidates."""
    target_channels = [
        c.strip().lower().lstrip("@")
        for c in (channels if channels else load_tg_channels(settings.data_dir))
        if c.strip()
    ]
    db = store or default_state_store(settings.data_dir)

    fetched_rows: list[dict[str, Any]] = []
    per_channel: dict[str, dict[str, Any]] = {}
    errors: list[str] = []

    def _worker(ch: str) -> tuple[str, list[dict[str, Any]]]:
        posts = fetch_tg_channel_posts(
            ch,
            proxy_url=settings.proxy_url,
            timeout=timeout,
            transport=transport,
        )
        return ch, posts

    if target_channels:
        with ThreadPoolExecutor(max_workers=min(4, len(target_channels))) as pool:
            futs = {pool.submit(_worker, ch): ch for ch in target_channels}
            for fut in as_completed(futs):
                ch = futs[fut]
                try:
                    _, posts = fut.result()
                    fetched_rows.extend(posts)
                    per_channel[ch] = {
                        "fetched": len(posts),
                        "title": posts[-1]["channel_title"] if posts else ch,
                        "latest_id": posts[-1]["message_id"] if posts else None,
                    }
                except Exception as exc:
                    err = f"{ch}: {type(exc).__name__}: {exc}"
                    errors.append(err)
                    per_channel[ch] = {"fetched": 0, "error": str(exc)}

    upsert_res = db.upsert_tg_messages(fetched_rows)
    inserted: list[dict[str, Any]] = upsert_res["inserted"]
    inserted.sort(key=lambda x: (x.get("published_at") or "", int(x.get("message_id") or 0)))

    new_candidates = [m for m in inserted if m.get("rule_verdict") == "CANDIDATE"]
    new_filtered = [m for m in inserted if m.get("rule_verdict") != "CANDIDATE"]

    recent_candidates: list[dict[str, Any]] = []
    if recent_hours > 0:
        cutoff = (datetime.now(timezone.utc) - timedelta(hours=recent_hours)).isoformat()
        recent_candidates = db.list_tg_messages(
            channels=target_channels,
            since_iso=cutoff,
            include_filtered=False,
            limit=40,
        )

    return {
        "channels": target_channels,
        "per_channel": per_channel,
        "fetched_total": len(fetched_rows),
        "inserted_total": upsert_res["inserted_count"],
        "skipped_total": upsert_res["skipped_count"],
        "new_candidates": new_candidates,
        "new_filtered": new_filtered,
        "recent_candidates": recent_candidates,
        "needs_flash_screen": len(new_candidates) > 0,
        "errors": errors,
        "store_stats": db.get_tg_channel_stats(),
    }


_LONG_DIR_RE = re.compile(r"(做多|看多|多單|多单|開多|开多|逢低多|\blong\b|\bbuy\b|📈)", re.IGNORECASE)
_SHORT_DIR_RE = re.compile(r"(做空|看空|空單|空单|開空|开空|逢高空|\bshort\b|\bsell\b|📉)", re.IGNORECASE)


def infer_signal_direction(text: str, summary: str = "") -> str | None:
    """Zero-cost keyword direction hint (`LONG` / `SHORT` / None when absent or ambiguous)."""
    blob = f"{summary or ''}\n{text or ''}"
    has_long = bool(_LONG_DIR_RE.search(blob))
    has_short = bool(_SHORT_DIR_RE.search(blob))
    if has_long and not has_short:
        return "LONG"
    if has_short and not has_long:
        return "SHORT"
    return None


def resolve_ref_price_at_post(
    symbols: list[str] | None,
    mark_price_lookup: Callable[[str], Any] | None,
) -> float | None:
    """Pick a reference mark price for the first resolvable ticker, using ONLY in-memory WS marks.

    `mark_price_lookup(symbol)` is typically `BinanceWsHub.get_mark_price` (returns a dict with
    `mark_price`) or any callable returning a float; no REST weight is ever consumed.
    """
    if mark_price_lookup is None:
        return None
    for raw in symbols or []:
        base = str(raw or "").strip().upper().lstrip("#$")
        if not base:
            continue
        for cand in ((base,) if base.endswith(("USDT", "USDC")) else (f"{base}USDT",)):
            try:
                rec = mark_price_lookup(cand)
            except Exception:
                rec = None
            px = rec.get("mark_price") if isinstance(rec, dict) else rec
            try:
                val = float(px) if px is not None else 0.0
            except (TypeError, ValueError):
                val = 0.0
            if val > 0:
                return val
    return None


def screen_tg_signal(
    store: DeskStateStore,
    channel: str,
    message_id: int,
    verdict: str,
    summary: str = "",
    *,
    mark_price_lookup: Callable[[str], Any] | None = None,
    signal_direction: str | None = None,
    ref_price_at_post: float | None = None,
) -> dict[str, Any] | None:
    """`update_tg_screening` + lightweight SIGNAL instrumentation (direction & ref price at post).

    Only `SIGNAL` verdicts get `ref_price_at_post` / `signal_direction` filled (when derivable);
    other verdicts behave exactly like the legacy call.
    """
    if str(verdict or "").strip().upper() != "SIGNAL":
        return store.update_tg_screening(channel, message_id, verdict, summary)
    direction = signal_direction
    ref_px = ref_price_at_post
    if direction is None or ref_px is None:
        ch = channel.strip().lower().lstrip("@")
        msg = next(
            (
                m
                for m in store.list_tg_messages(channels=[ch], include_filtered=True, limit=500)
                if int(m["message_id"]) == int(message_id)
            ),
            None,
        )
        if msg is not None:
            if direction is None:
                direction = infer_signal_direction(msg.get("text", ""), summary)
            if ref_px is None:
                ref_px = resolve_ref_price_at_post(msg.get("symbols") or [], mark_price_lookup)
    return store.update_tg_screening(
        channel,
        message_id,
        verdict,
        summary,
        ref_price_at_post=ref_px,
        signal_direction=direction,
    )


def _fmt_bjt_short(iso_utc: str) -> str:
    if not iso_utc:
        return "--:--"
    try:
        dt = datetime.fromisoformat(iso_utc.replace("Z", "+00:00"))
        bjt = dt.astimezone(timezone(timedelta(hours=8)))
        return bjt.strftime("%m-%d %H:%M")
    except Exception:
        return iso_utc[:16]


def _one_line(text: str, max_len: int = 160) -> str:
    s = re.sub(r"\s+", " ", (text or "")).strip()
    return (s[: max_len - 1] + "…") if len(s) > max_len else s


def format_tg_pulse_block(tg: dict[str, Any]) -> str:
    """Compact markdown section embedded at the bottom of `ba.py pulse`."""
    lines: list[str] = ["\n#### 4) TG 公开频道只读参考（免登录自动去重）"]
    chs = tg.get("channels") or []
    new_cands = tg.get("new_candidates") or []
    new_filt = tg.get("new_filtered") or []
    skipped = int(tg.get("skipped_total") or 0)
    errs = tg.get("errors") or []

    status_bits = [
        f"频道 `{','.join(chs)}`",
        f"新增待筛 **`{len(new_cands)}`**",
        f"规则拦广告/噪音 `{len(new_filt)}`",
        f"去重跳过 `{skipped}`",
    ]
    if errs:
        status_bits.append(f"⚠️抓取异常 `{len(errs)}`")
    lines.append("- " + " | ".join(status_bits))

    if new_cands:
        lines.append("- ⚡ **[TG_FLASH_SCREEN_NEEDED]** 检测到新增候选消息，请派 `flash` 子智能体过滤广告/晒单并提炼有效只读信号：")
        for m in new_cands[-12:]:
            sym_tag = f" `[{','.join(m['symbols'][:4])}]`" if m.get("symbols") else ""
            rep_tag = f" (回复: {_one_line(m.get('reply_text', ''), 45)})" if m.get("reply_text") else ""
            img_tag = " [图]" if m.get("has_photo") else ""
            lines.append(
                f"  - `{m['post_key']}` ({_fmt_bjt_short(m.get('published_at', ''))} BJT | {m.get('channel_title', m['channel'])}){sym_tag}{img_tag}: "
                f"{_one_line(m.get('text', ''), 140)}{rep_tag}"
            )
    else:
        lines.append("- 暂无新增有效频道消息（本轮无需唤醒 `flash` 筛选）。")
    return "\n".join(lines)


def format_tg_intel_report(
    res: dict[str, Any],
    *,
    include_ads: bool = False,
    unscreened_list: list[dict[str, Any]] | None = None,
) -> str:
    """Detailed standalone markdown report for `ba.py tg-intel`."""
    lines: list[str] = [
        f"### TG 公开频道只读情报同步 (频道 `{', '.join(res.get('channels') or [])}`)",
        f"- **同步汇总**: 抓取 `{res.get('fetched_total', 0)}` 条 | 新增入库 **`{res.get('inserted_total', 0)}`** 条 (待筛 `{len(res.get('new_candidates') or [])}` / 规则拦截 `{len(res.get('new_filtered') or [])}`) | 去重跳过 `{res.get('skipped_total', 0)}` 条",
    ]
    if res.get("errors"):
        lines.append(f"- ⚠️ **抓取异常**: {'; '.join(res['errors'])}")

    new_cands = res.get("new_candidates") or []
    if new_cands:
        lines.append("\n#### 新增待筛选候选（喂给 `flash` 子智能体去广告）")
        for m in new_cands:
            sym_tag = f" `[{','.join(m['symbols'][:5])}]`" if m.get("symbols") else ""
            rep_tag = f" | 回复 `{m['reply_to_id']}`: {_one_line(m.get('reply_text', ''), 60)}" if m.get("reply_text") else ""
            img_tag = " [图]" if m.get("has_photo") else ""
            lines.append(
                f"- `{m['post_key']}` [{_fmt_bjt_short(m.get('published_at', ''))} BJT | {m.get('channel_title', m['channel'])}]{sym_tag}{img_tag}: "
                f"{_one_line(m.get('text', ''), 180)}{rep_tag}"
            )
    else:
        lines.append("\n- ✅ 无新增未读候选消息。")

    if include_ads and res.get("new_filtered"):
        lines.append("\n#### 本次规则已拦截（广告/系统噪音）")
        for m in res["new_filtered"]:
            lines.append(
                f"- `{m['post_key']}` [{m.get('rule_verdict')}:{m.get('rule_reason')}]: {_one_line(m.get('text', ''), 120)}"
            )

    recent = res.get("recent_candidates") or []
    if recent:
        lines.append(f"\n#### 近期已入库候选（共 {len(recent)} 条）")
        for m in recent:
            lv = m.get("llm_verdict") or "UNSCREENED"
            ls = f" → {m['llm_summary']}" if m.get("llm_summary") else ""
            sym_tag = f" `[{','.join(m['symbols'][:4])}]`" if m.get("symbols") else ""
            lines.append(
                f"- `{m['post_key']}` [{_fmt_bjt_short(m.get('published_at', ''))} BJT | {lv}]{sym_tag}: "
                f"{_one_line(m.get('text', ''), 150)}{ls}"
            )

    if unscreened_list is not None:
        lines.append(f"\n#### 未经 `flash` 筛选队列（共 {len(unscreened_list)} 条）")
        for m in unscreened_list:
            sym_tag = f" `[{','.join(m['symbols'][:4])}]`" if m.get("symbols") else ""
            rep_tag = f" (回复: {_one_line(m.get('reply_text', ''), 50)})" if m.get("reply_text") else ""
            lines.append(
                f"- `{m['post_key']}` [{_fmt_bjt_short(m.get('published_at', ''))} BJT | {m.get('channel_title', m['channel'])}]{sym_tag}: "
                f"{_one_line(m.get('text', ''), 180)}{rep_tag}"
            )

    return "\n".join(lines)


def _compute_deadline_utc(deadline_bjt: str | None) -> datetime | None:
    if not deadline_bjt:
        return None
    hh, mm = [int(x) for x in deadline_bjt.strip().split(":", 1)]
    bjt_tz = timezone(timedelta(hours=8))
    now_bjt = datetime.now(bjt_tz)
    target = now_bjt.replace(hour=hh, minute=mm, second=0, microsecond=0)
    if target <= now_bjt:
        target = target + timedelta(days=1)
    return target.astimezone(timezone.utc)


def run_tg_sentinel(
    settings: Settings,
    *,
    channels: list[str] | None = None,
    interval_seconds: float = 45.0,
    burst_window_seconds: float = 12.0,
    deadline_bjt: str | None = None,
    transport: httpx.BaseTransport | None = None,
    store: DeskStateStore | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
    max_loops: int | None = None,
) -> dict[str, Any]:
    """Zero-token event-driven TG watcher: sleeps quietly on duplicates/ads, wakes on new CANDIDATE posts."""
    target_channels = [
        c.strip().lower().lstrip("@")
        for c in (channels if channels else load_tg_channels(settings.data_dir))
        if c.strip()
    ]
    db = store or default_state_store(settings.data_dir)
    deadline_utc = _compute_deadline_utc(deadline_bjt)
    bjt_tz = timezone(timedelta(hours=8))
    now_bjt_str = datetime.now(bjt_tz).strftime("%m-%d %H:%M:%S BJT")
    dl_label = deadline_bjt or "unlimited"
    print(
        f"[{now_bjt_str}] tg-sentinel started | channels={','.join(target_channels)} "
        f"| interval={interval_seconds:.0f}s | burst={burst_window_seconds:.0f}s | deadline={dl_label}",
        flush=True,
    )

    loops = 0
    while True:
        if deadline_utc is not None and datetime.now(timezone.utc) >= deadline_utc:
            ev = {
                "event": "TG_SENTINEL_DEADLINE",
                "timestamp_bjt": datetime.now(bjt_tz).strftime("%Y-%m-%d %H:%M:%S"),
                "channels": target_channels,
                "new_candidates": [],
            }
            print(json.dumps(ev, ensure_ascii=False), flush=True)
            return ev

        loops += 1
        res = sync_tg_channels(
            settings,
            channels=target_channels,
            timeout=12.0,
            transport=transport,
            store=db,
        )
        cands: list[dict[str, Any]] = list(res.get("new_candidates") or [])
        filt_cnt = len(res.get("new_filtered") or [])

        if cands:
            # Coalesce rapid multi-message bursts (e.g. text + chart + SL update within a few seconds)
            if burst_window_seconds > 0:
                sleep_fn(burst_window_seconds)
                res2 = sync_tg_channels(
                    settings,
                    channels=target_channels,
                    timeout=12.0,
                    transport=transport,
                    store=db,
                )
                cands.extend(res2.get("new_candidates") or [])
                filt_cnt += len(res2.get("new_filtered") or [])

            ev = {
                "event": "TG_NEW_CANDIDATES",
                "timestamp_bjt": datetime.now(bjt_tz).strftime("%Y-%m-%d %H:%M:%S"),
                "channels": target_channels,
                "candidate_count": len(cands),
                "rule_filtered_count": filt_cnt,
                "new_candidates": [
                    {
                        "post_key": m["post_key"],
                        "channel": m["channel"],
                        "channel_title": m.get("channel_title", ""),
                        "published_bjt": _fmt_bjt_short(m.get("published_at", "")),
                        "symbols": m.get("symbols") or [],
                        "has_photo": bool(m.get("has_photo")),
                        "text": m.get("text", ""),
                        "reply_to_id": m.get("reply_to_id"),
                        "reply_text": m.get("reply_text", ""),
                    }
                    for m in cands
                ],
            }
            print(json.dumps(ev, ensure_ascii=False), flush=True)
            return ev

        if max_loops is not None and loops >= max_loops:
            return {
                "event": "TG_SENTINEL_MAX_LOOPS",
                "timestamp_bjt": datetime.now(bjt_tz).strftime("%Y-%m-%d %H:%M:%S"),
                "channels": target_channels,
                "new_candidates": [],
                "rule_filtered_count": filt_cnt,
            }

        sleep_fn(max(5.0, float(interval_seconds)))

