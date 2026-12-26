from __future__ import annotations

from pathlib import Path

import httpx

from binance_assistant.config import Settings
from binance_assistant.pulse import format_pulse_report
from binance_assistant.state_store import DeskStateStore
from binance_assistant.tg_intel import (
    classify_tg_message_rule,
    format_tg_pulse_block,
    parse_tg_channel_html,
    run_tg_sentinel,
    sync_tg_channels,
)

SAMPLE_TG_HTML = """
<!DOCTYPE html>
<html>
<head><meta property="og:title" content="DemoMarketFeed"></head>
<body>
<div class="tgme_widget_message_wrap js-widget_message_wrap">
  <div class="tgme_widget_message service_message js-widget_message" data-post="demo_alpha_ch/10377">
    <div class="tgme_widget_message_text">DemoMarketFeed pinned a photo</div>
    <time datetime="2026-12-23T13:44:30+00:00">13:44</time>
  </div>
</div>
<div class="tgme_widget_message_wrap js-widget_message_wrap">
  <div class="tgme_widget_message js-widget_message" data-post="demo_alpha_ch/10375">
    <div class="tgme_widget_message_text js-message_text">#Demo內部會員群 獲利持續不停～ 《點擊加入內部會員群》</div>
    <span class="tgme_widget_message_views">512</span>
    <time datetime="2026-12-23T03:30:48+00:00">03:30</time>
  </div>
</div>
<div class="tgme_widget_message_wrap js-widget_message_wrap">
  <div class="tgme_widget_message js-widget_message" data-post="demo_alpha_ch/10379">
    <a class="tgme_widget_message_photo_wrap" href="https://t.me/demo_alpha_ch/10379"></a>
    <div class="tgme_widget_message_text js-message_text"><a href="?q=%23SKHYNIX">#SKHYNIX</a> 空頭預期，等待反彈進場</div>
    <span class="tgme_widget_message_views">310</span>
    <time datetime="2026-12-24T01:59:18+00:00">01:59</time>
  </div>
</div>
<div class="tgme_widget_message_wrap js-widget_message_wrap">
  <div class="tgme_widget_message js-widget_message" data-post="demo_alpha_ch/10383">
    <a class="tgme_widget_message_reply" href="https://t.me/demo_alpha_ch/10378">
      <div class="tgme_widget_message_text js-message_reply_text">#ONDO 市價多</div>
    </a>
    <a class="tgme_widget_message_photo_wrap" href="https://t.me/demo_alpha_ch/10383"></a>
    <div class="tgme_widget_message_text js-message_text"><a href="?q=%23ONDO">#ONDO</a> 翻倍💋</div>
    <span class="tgme_widget_message_views">189</span>
    <time datetime="2026-12-24T04:15:55+00:00">04:15</time>
  </div>
</div>
</body>
</html>
"""


def test_parse_tg_html_separates_reply_service_and_ads() -> None:
    posts = parse_tg_channel_html("demo_alpha_ch", SAMPLE_TG_HTML)
    assert [p["message_id"] for p in posts] == [10375, 10377, 10379, 10383]

    by_id = {p["message_id"]: p for p in posts}
    assert by_id[10375]["rule_verdict"] == "AD_RULE"
    assert by_id[10377]["rule_verdict"] == "NOISE_RULE"
    assert by_id[10377]["is_service"] is True

    assert by_id[10379]["rule_verdict"] == "CANDIDATE"
    assert by_id[10379]["symbols"] == ["SKHYNIX"]
    assert by_id[10379]["has_photo"] is True

    # Reply text must NOT overwrite main text, and pure after-the-fact profit brag is auto-filtered
    assert by_id[10383]["text"] == "#ONDO 翻倍💋"
    assert by_id[10383]["rule_verdict"] == "BRAG_RULE"
    assert by_id[10383]["reply_to_id"] == 10378
    assert by_id[10383]["reply_text"] == "#ONDO 市價多"
    assert by_id[10383]["symbols"] == ["ONDO"]


def test_concrete_signal_levels_not_dropped_even_if_group_mentioned() -> None:
    verdict, _ = classify_tg_message_rule(
        {
            "text": "#MU 📉 EP：806 TP：720 SL：832 具體點位同步內部會員群",
            "reply_text": "",
            "is_service": False,
        }
    )
    assert verdict == "CANDIDATE"


def test_sync_tg_channels_deduplicates_idempotently_and_persists_screening(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/s/demo_alpha_ch":
            return httpx.Response(200, text=SAMPLE_TG_HTML)
        return httpx.Response(404, text="not found")

    settings = Settings(
        environment="mainnet",
        api_key="k",
        api_secret="s",
        allow_trading=False,
        data_dir=tmp_path,
    )
    store = DeskStateStore(tmp_path / "desk_state.db")
    transport = httpx.MockTransport(handler)

    first = sync_tg_channels(
        settings,
        channels=["demo_alpha_ch"],
        transport=transport,
        store=store,
    )
    assert first["inserted_total"] == 4
    assert first["skipped_total"] == 0
    assert len(first["new_candidates"]) == 1
    assert len(first["new_filtered"]) == 3
    assert first["needs_flash_screen"] is True

    # Second sync with same HTML -> 0 inserted, 4 skipped, no flash wake needed!
    second = sync_tg_channels(
        settings,
        channels=["demo_alpha_ch"],
        transport=transport,
        store=store,
    )
    assert second["inserted_total"] == 0
    assert second["skipped_total"] == 4
    assert second["new_candidates"] == []
    assert second["needs_flash_screen"] is False

    # Mark flash screening verdict and verify unscreened queue shrinks
    updated = store.update_tg_screening("demo_alpha_ch", 10379, "SIGNAL", "SKHYNIX 空头等待反弹入场")
    assert updated is not None
    assert updated["llm_verdict"] == "SIGNAL"
    unscreened = store.list_tg_messages(channels=["demo_alpha_ch"], unscreened_only=True)
    assert unscreened == []

    # Pulse markdown formatter cleanly embeds TG block
    block = format_tg_pulse_block(first)
    assert "TG_FLASH_SCREEN_NEEDED" in block
    assert "demo_alpha_ch/10379" in block
    rep_md = format_pulse_report(
        {
            "equity_usdt": 107.0,
            "risk_equity_usdt": 96.0,
            "available_usdt": 80.0,
            "btc_change_24h_pct": 0.1,
            "benchmarks": {},
            "regime": {},
            "session": {},
            "positions": [],
            "pending_orders": [],
            "long_challengers": [],
            "short_challengers": [],
            "action_queue": [],
            "tg_intel": second,
        }
    )
    assert "TG 公开频道只读参考" in rep_md
    assert "无需唤醒 `flash`" in rep_md


def test_tg_sentinel_ignores_ads_and_coalesces_new_candidate_burst(tmp_path: Path) -> None:
    # Poll 1: seed existing messages (handled before sentinel or initial baseline)
    # Poll 2: only an AD message arrives -> sentinel MUST NOT wake
    # Poll 3: a real CANDIDATE arrives -> sentinel waits burst window -> Poll 4 adds a 2nd burst candidate -> wakes with both!
    ad_only_html = """
    <div class="tgme_widget_message_wrap"><div class="tgme_widget_message" data-post="demo_beta_ch/100">
      <div class="tgme_widget_message_text js-message_text">全自動一鍵跟單聯繫助理 @foo</div>
      <time datetime="2026-12-24T05:00:00+00:00">05:00</time>
    </div></div>
    """
    cand1_html = ad_only_html + """
    <div class="tgme_widget_message_wrap"><div class="tgme_widget_message" data-post="demo_beta_ch/101">
      <div class="tgme_widget_message_text js-message_text">#SOL 回踩58.2做多</div>
      <time datetime="2026-12-24T05:01:00+00:00">05:01</time>
    </div></div>
    """
    cand2_html = cand1_html + """
    <div class="tgme_widget_message_wrap"><div class="tgme_widget_message" data-post="demo_beta_ch/102">
      <div class="tgme_widget_message_text js-message_text">SOL 止損放在 56.5</div>
      <time datetime="2026-12-24T05:01:08+00:00">05:01</time>
    </div></div>
    """
    pages = [ad_only_html, cand1_html, cand2_html]
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        idx = min(calls["n"], len(pages) - 1)
        calls["n"] += 1
        return httpx.Response(200, text=pages[idx])

    settings = Settings(
        environment="mainnet",
        api_key="k",
        api_secret="s",
        allow_trading=False,
        data_dir=tmp_path,
    )
    store = DeskStateStore(tmp_path / "desk_state.db")
    sleeps: list[float] = []
    ev = run_tg_sentinel(
        settings,
        channels=["demo_beta_ch"],
        interval_seconds=45.0,
        burst_window_seconds=12.0,
        transport=httpx.MockTransport(handler),
        store=store,
        sleep_fn=lambda s: sleeps.append(s),
        max_loops=5,
    )
    assert ev["event"] == "TG_NEW_CANDIDATES"
    # Poll 1 was ad-only (slept 45s without waking), Poll 2 saw 101 (slept 12s burst window), Poll 3 coalesced 102!
    assert sleeps == [45.0, 12.0]
    assert ev["candidate_count"] == 2
    assert [m["post_key"] for m in ev["new_candidates"]] == ["demo_beta_ch/101", "demo_beta_ch/102"]

