from __future__ import annotations

import io
import json
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from binance_assistant.analytics import MacroKlineCache
from binance_assistant.cli import main as cli_main
from binance_assistant.client import BinanceClient
from binance_assistant.cockpit import create_app
from binance_assistant.config import Settings
from binance_assistant.planner import ActionPlanner, RiskGuardrailError
from binance_assistant.state_store import default_state_store


def _make_settings(tmp_path: Path, **overrides: Any) -> Settings:
    defaults: dict[str, Any] = {
        "binance_api_key": "test_key_v7",
        "binance_api_secret": "test_secret_v7",
        "allow_trading": True,
        "max_single_order_usdt": 1500.0,
        "max_futures_leverage": 50,
        "default_futures_leverage": 20,
        "plan_ttl_seconds": 180,
        "custom_data_dir": tmp_path / "data",
    }
    defaults.update(overrides)
    return Settings(_env_file=None, **defaults)


def _build_flat_klines(
    base_price: float,
    spread_pct: float,
    count: int = 24,
    interval_ms: int = 3600_000,
    end_ms: int | None = None,
) -> list[list[Any]]:
    now_ms = end_ms or int(time.time() * 1000)
    start_ms = now_ms - count * interval_ms
    half = base_price * (spread_pct / 100.0) / 2.0
    rows: list[list[Any]] = []
    for i in range(count):
        ot = start_ms + i * interval_ms
        rows.append([
            ot,
            str(round(base_price, 6)),
            str(round(base_price + half, 6)),
            str(round(base_price - half, 6)),
            str(round(base_price, 6)),
            "1000.0",
            ot + interval_ms - 1,
        ])
    return rows


def _seed_wall_klines_cache(
    data_dir: Path,
    symbol: str,
    *,
    shelf_high: float = 0.1112,
    box_low: float = 0.1000,
    last_close: float = 0.1095,
    prior_close: float | None = None,
) -> None:
    """Populate MacroKlineCache with deterministic 1d(75) and 4h(215) klines forming a clear ceiling wall."""
    cache = MacroKlineCache(data_dir)
    now_ms = int(time.time() * 1000)
    day_ms = 86_400_000
    h4_ms = 4 * 3600_000

    base_cl = prior_close if prior_close is not None else (box_low + (shelf_high - box_low) * 0.55)
    # 75 daily bars: gentle range below shelf_high, last 4 days forming a tight 3D_6D_SHELF cluster at shelf_high
    kl1d: list[list[Any]] = []
    for i in range(75):
        ot = ((now_ms // day_ms) - (74 - i)) * day_ms
        hi = shelf_high if i >= 69 else max(shelf_high * 0.995, base_cl * 1.005)
        lo = box_low if i >= 69 else min(box_low * 0.99, base_cl * 0.99)
        cl = last_close if i == 74 else base_cl
        kl1d.append([ot, cl, hi, lo, cl, 50000.0, ot + day_ms - 1])

    # 215 4h bars: consistent with range below shelf_high
    kl4h: list[list[Any]] = []
    for i in range(215):
        ot = ((now_ms // h4_ms) - (214 - i)) * h4_ms
        hi = max(shelf_high * 0.998, base_cl * 1.005) if i < 210 else shelf_high
        lo = min(box_low * 1.005, base_cl * 0.99)
        cl = last_close if i == 214 else base_cl
        kl4h.append([ot, cl, hi, lo, cl, 8000.0, ot + h4_ms - 1])

    cache.put(symbol, "1d", kl1d)
    cache.put(symbol, "4h", kl4h)


# ---------------------------------------------------------------------------
# 1. US equity holiday / half-day hard block via market_calendar
# ---------------------------------------------------------------------------


def test_us_equity_christmas_holiday_and_halfday_hard_block(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v2/account":
            return httpx.Response(200, json={"totalWalletBalance": "100.0", "totalMarginBalance": "100.0", "availableBalance": "90.0"})
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/income":
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/openOrders" or path == "/fapi/v1/openAlgoOrders":
            return httpx.Response(200, json=[])
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)

        # Christmas Day 2026-12-25 15:00 UTC (10:00 EST) -> US_CLOSED_HOLIDAY hard block
        xmas_utc = datetime(2026, 12, 25, 15, 0, tzinfo=timezone.utc)
        with pytest.raises(RiskGuardrailError, match="US_CLOSED_HOLIDAY"):
            planner.check_autonomous_guardrails(
                symbol="NVDAUSDT",
                side="BUY",
                entry_price=140.0,
                stop_price=137.5,
                quantity=1.0,
                atr_1h_pct=1.2,
                now_utc=xmas_utc,
            )

        # Christmas Eve 2026-12-24 20:30 BJT (= 12:30 UTC / 07:30 EST) -> US_EARLY_CLOSE_THIN hard block
        eve_utc = datetime(2026, 12, 24, 12, 30, tzinfo=timezone.utc)
        with pytest.raises(RiskGuardrailError, match="US_EARLY_CLOSE_THIN"):
            planner.check_autonomous_guardrails(
                symbol="METAUSDT",
                side="BUY",
                entry_price=720.0,
                stop_price=714.0,
                quantity=0.5,
                atr_1h_pct=1.1,
                now_utc=eve_utc,
            )

        # Weekend 2026-12-26 15:00 UTC -> US_CLOSED_WEEKEND hard block
        weekend_utc = datetime(2026, 12, 26, 15, 0, tzinfo=timezone.utc)
        with pytest.raises(RiskGuardrailError, match="US_CLOSED_WEEKEND"):
            planner.check_autonomous_guardrails(
                symbol="NVDAUSDT",
                side="SELL",
                entry_price=140.0,
                stop_price=142.5,
                quantity=1.0,
                atr_1h_pct=1.2,
                now_utc=weekend_utc,
            )

        # Regular NYSE open 2026-12-23 15:00 UTC (10:00 EST) -> PASS!
        open_utc = datetime(2026, 12, 23, 15, 0, tzinfo=timezone.utc)
        res_open = planner.check_autonomous_guardrails(
            symbol="NVDAUSDT",
            side="BUY",
            entry_price=140.0,
            stop_price=137.5,
            quantity=1.0,
            atr_1h_pct=1.2,
            now_utc=open_utc,
        )
        assert res_open["ok"] is True
        assert res_open["us_equity_session"]["status"] == "US_OPEN"

        # Crypto (24/7) on Christmas Day -> PASS!
        res_btc = planner.check_autonomous_guardrails(
            symbol="BTCUSDT",
            side="BUY",
            entry_price=48000.0,
            stop_price=47500.0,
            quantity=0.005,
            atr_1h_pct=0.9,
            now_utc=xmas_utc,
        )
        assert res_btc["ok"] is True


# ---------------------------------------------------------------------------
# 2. plan bracket omitting atr_1h_pct auto-backfills & blocks <0.40% low-ATR
# ---------------------------------------------------------------------------


def test_plan_bracket_auto_backfills_atr_and_blocks_low_vol_fee_wall(tmp_path: Path) -> None:
    low_vol_klines = _build_flat_klines(base_price=100.0, spread_pct=0.18, count=24)
    kline_calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v1/positionSide/dual":
            return httpx.Response(200, json={"dualSidePosition": True})
        if path == "/fapi/v1/klines":
            iv = request.url.params.get("interval")
            if iv == "1h":
                kline_calls["n"] += 1
                return httpx.Response(200, json=low_vol_klines)
            return httpx.Response(200, json=[])
        if path == "/fapi/v2/account":
            return httpx.Response(200, json={"totalWalletBalance": "100.0", "totalMarginBalance": "100.0", "availableBalance": "90.0"})
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/income":
            return httpx.Response(200, json=[])
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        # Call create_plan("futures_bracket") WITHOUT atr_1h_pct -> auto-fetches 1h klines and blocks <0.40%
        with pytest.raises(RiskGuardrailError, match="0.40%|LOW_ATR_FEE_WALL"):
            planner.create_plan(
                action="futures_bracket",
                market="FUTURES",
                symbol="SOLUSDT",
                params={
                    "entry": {"side": "BUY", "type": "LIMIT", "quantity": 1.0, "price": 100.0},
                    "stop_loss": {"stopPrice": 98.0},
                    "take_profit": {"stopPrice": 106.0},
                },
                autonomous=True,
                check_macro_structure=False,
            )
        assert kline_calls["n"] >= 1


def test_cli_plan_bracket_omitting_atr_blocks_low_vol(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    low_vol_klines = _build_flat_klines(base_price=100.0, spread_pct=0.18, count=24)

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v1/positionSide/dual":
            return httpx.Response(200, json={"dualSidePosition": True})
        if path == "/fapi/v1/klines":
            if request.url.params.get("interval") == "1h":
                return httpx.Response(200, json=low_vol_klines)
            return httpx.Response(200, json=[])
        if path == "/fapi/v2/account":
            return httpx.Response(200, json={"totalWalletBalance": "100.0", "totalMarginBalance": "100.0", "availableBalance": "90.0"})
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/income":
            return httpx.Response(200, json=[])
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    monkeypatch.setattr("binance_assistant.cli.load_settings", lambda: settings)
    monkeypatch.setattr(
        "binance_assistant.cli.BinanceClient",
        lambda cfg: BinanceClient(cfg, transport=httpx.MockTransport(handler)),
    )

    rc = cli_main(
        [
            "plan",
            "bracket",
            "--symbol",
            "SOLUSDT",
            "--side",
            "BUY",
            "--qty",
            "1.0",
            "--price",
            "100.0",
            "--sl",
            "98.0",
            "--tp",
            "106.0",
            "--autonomous",
        ]
    )
    assert rc != 0
    captured = capsys.readouterr()
    combined = (captured.out or "") + (captured.err or "")
    assert "0.40%" in combined or "LOW_ATR_FEE_WALL" in combined


# ---------------------------------------------------------------------------
# 3. Pre-trade macro structure check (Plan A): soft red/yellow card for BOTH autonomous & manual
# ---------------------------------------------------------------------------


def test_pre_trade_structure_check_soft_warns_both_autonomous_and_manual(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v1/positionSide/dual":
            return httpx.Response(200, json={"dualSidePosition": True})
        if path == "/fapi/v2/account":
            return httpx.Response(200, json={"totalWalletBalance": "100.0", "totalMarginBalance": "100.0", "availableBalance": "90.0"})
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/income":
            return httpx.Response(200, json=[])
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    # Seed warm MacroKlineCache with an overhead 1D_EMA20/50 wall (~0.1112)
    _seed_wall_klines_cache(settings.data_dir, "ALGOUSDT", shelf_high=0.1125, box_low=0.1000, last_close=0.1095, prior_close=0.1115)
    # Seed a second symbol with ONLY a short-term 3D_6D_SHELF ceiling (1D EMA20/50 far below entry)
    _seed_wall_klines_cache(settings.data_dir, "SUIUSDT", shelf_high=0.1112, box_low=0.0950, last_close=0.1095, prior_close=0.1020)

    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)

        # Entry 0.1088, SL 0.1050 (1R=0.0038), wall at 0.1112 -> room < 1.8R & BE/TP1 outside wall!
        bracket_params = {
            "entry": {"side": "BUY", "type": "LIMIT", "quantity": 1000.0, "price": 0.1088},
            "stop_loss": {"stopPrice": 0.1050},
            "take_profit": {"stopPrice": 0.1180},
            "atr_1h_pct": 1.2,
        }

        # Plan A: autonomous=True -> ALLOWED (no RiskGuardrailError!), with 🔴 MACRO_STRUCTURE_WARNING & structure_advisory!
        auto_plan = planner.create_plan(
            action="futures_bracket",
            market="FUTURES",
            symbol="ALGOUSDT",
            params=dict(bracket_params),
            autonomous=True,
            check_macro_structure=True,
        )
        assert auto_plan.status == "PENDING"
        assert any(w.startswith("🔴 MACRO_STRUCTURE_WARNING") for w in (auto_plan.params.get("warnings") or []))
        assert any(n.startswith("🔴 MACRO_STRUCTURE_WARNING") for n in auto_plan.risk_notes)
        advisory = auto_plan.params.get("structure_advisory")
        assert isinstance(advisory, dict)
        assert len(advisory.get("guardrail_blocks") or []) > 0
        assert advisory.get("tp_or_be_outside_wall") is True

        # autonomous=False (manual) -> ALLOWED, with 🔴 MACRO_STRUCTURE_WARNING & structure_advisory!
        manual_plan = planner.create_plan(
            action="futures_bracket",
            market="FUTURES",
            symbol="ALGOUSDT",
            params=dict(bracket_params),
            autonomous=False,
            check_macro_structure=True,
        )
        assert manual_plan.status == "PENDING"
        assert any(w.startswith("🔴 MACRO_STRUCTURE_WARNING") for w in (manual_plan.params.get("warnings") or []))
        assert any(n.startswith("🔴 MACRO_STRUCTURE_WARNING") for n in manual_plan.risk_notes)
        assert isinstance(manual_plan.params.get("structure_advisory"), dict)

        # Short-term 3D_6D_SHELF only -> autonomous=True passes with 🟡 SHELF_NEAR_WARNING!
        shelf_plan = planner.create_plan(
            action="futures_bracket",
            market="FUTURES",
            symbol="SUIUSDT",
            params=dict(bracket_params),
            autonomous=True,
            check_macro_structure=True,
        )
        assert shelf_plan.status == "PENDING"
        assert any(w.startswith("🟡 SHELF_NEAR_WARNING") for w in (shelf_plan.params.get("warnings") or []))
        assert any(n.startswith("🟡 SHELF_NEAR_WARNING") for n in shelf_plan.risk_notes)

        # Physical guardrail sanity: over-risk (> 8.5U at 100U equity) STILL hard-blocks with RiskGuardrailError!
        over_risk_params = {
            "entry": {"side": "BUY", "type": "LIMIT", "quantity": 5000.0, "price": 0.1088},
            "stop_loss": {"stopPrice": 0.1050},
            "take_profit": {"stopPrice": 0.1180},
            "atr_1h_pct": 1.2,
        }
        with pytest.raises(RiskGuardrailError, match="单笔含费止损风险"):
            planner.create_plan(
                action="futures_bracket",
                market="FUTURES",
                symbol="ALGOUSDT",
                params=over_risk_params,
                autonomous=True,
                check_macro_structure=True,
            )


# ---------------------------------------------------------------------------
# 4. AI -12% soft fuse fallback (order_tags + today's income) & injected pnl
# ---------------------------------------------------------------------------


def test_ai_soft_fuse_triggers_via_order_tags_income_fallback_and_injected_pnl(tmp_path: Path) -> None:
    now_ms = int(time.time() * 1000)
    income_rows = [
        {"time": now_ms - 10_000, "symbol": "SOLUSDT", "incomeType": "REALIZED_PNL", "income": "-12.2"},
        {"time": now_ms - 9_000, "symbol": "SOLUSDT", "incomeType": "COMMISSION", "income": "-0.3"},
        {"time": now_ms - 8_000, "symbol": "ETHUSDT", "incomeType": "REALIZED_PNL", "income": "1.0"},
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v2/account":
            return httpx.Response(200, json={"totalWalletBalance": "100.0", "totalMarginBalance": "100.0", "availableBalance": "90.0"})
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/income":
            return httpx.Response(200, json=income_rows)
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)
    # Note: trade_ledger intentionally has 0 rows today! Only order_tags stains SOLUSDT as AI.
    store.tag_order("SOLUSDT", 90001, source="AI_AUTONOMOUS", track="A", plan_id="plan_ai_1")

    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        res = planner.check_autonomous_guardrails(
            symbol="BTCUSDT",
            side="BUY",
            entry_price=48000.0,
            stop_price=47500.0,
            quantity=0.005,
            atr_1h_pct=0.9,
        )
        assert res["ok"] is True
        # 100U accel tier -> daily fuse -15U -> 80% soft fuse threshold = -12.0U; SOL AI loss = -12.5U
        assert res["daily"]["ai_soft_fuse"] is True
        assert res["daily"]["ai_net_today"] == pytest.approx(-12.5, abs=0.01)
        assert res["daily"]["ai_net_source"] == "order_tags_income_fallback"
        assert any("AI_SOFT_FUSE_RED_LIGHT" in w for w in res["warnings"])

        # Also verify explicit ai_realized_pnl_today injection triggers soft fuse
        res_inj = planner.check_autonomous_guardrails(
            symbol="BTCUSDT",
            side="BUY",
            entry_price=48000.0,
            stop_price=47500.0,
            quantity=0.005,
            atr_1h_pct=0.9,
            ai_realized_pnl_today=-13.0,
        )
        assert res_inj["daily"]["ai_soft_fuse"] is True
        assert res_inj["daily"]["ai_net_today"] == -13.0
        assert res_inj["daily"]["ai_net_source"] == "injected"


# ---------------------------------------------------------------------------
# 5. CLI tg-intel --mark populates signal_direction & ref_price_at_post
# ---------------------------------------------------------------------------


def test_cli_tg_intel_mark_populates_direction_and_ref_price(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)
    store.upsert_tg_messages(
        [
            {
                "channel": "alpha_desk",
                "message_id": 42,
                "published_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                "text": "SOLUSDT 突破回踩做多，关注 120 支撑",
                "symbols": ["SOLUSDT"],
                "rule_verdict": "CANDIDATE",
            }
        ]
    )

    # Patch load_settings & local 8890 overview fetch
    monkeypatch.setattr("binance_assistant.cli.load_settings", lambda: settings)

    class _FakeResp(io.BytesIO):
        def __enter__(self) -> "_FakeResp":
            return self

        def __exit__(self, *a: Any) -> None:
            return None

    fake_ov = json.dumps({"futures_positions": [{"symbol": "SOLUSDT", "mark_price": 123.45}]}).encode("utf-8")
    monkeypatch.setattr("urllib.request.urlopen", lambda req, timeout=0.8: _FakeResp(fake_ov))

    rc = cli_main(["tg-intel", "--mark", "alpha_desk/42", "--verdict", "SIGNAL", "--summary", "做多信号", "--json"])
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    upd = out["updated"]
    assert upd["llm_verdict"] == "SIGNAL"
    assert upd["signal_direction"] == "LONG"
    assert upd["ref_price_at_post"] == pytest.approx(123.45, abs=1e-4)


# ---------------------------------------------------------------------------
# 6. Cockpit /api/overview: M2_Champ single-source alignment & macro wall fields
# ---------------------------------------------------------------------------


def test_cockpit_overview_m2_champ_suppresses_legacy_1r_and_exposes_macro_wall(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    _seed_wall_klines_cache(settings.data_dir, "ALGOUSDT", shelf_high=0.1112, box_low=0.1000, last_close=0.1095)

    # Pre-seed an active M2_Champ exit policy in DeskStateStore
    store = default_state_store(settings.data_dir)
    store.upsert_position_guard(
        "ALGOUSDT:LONG",
        {
            "symbol": "ALGOUSDT",
            "position_side": "LONG",
            "be_trigger": 0.1120,
            "be_sl": 0.1062,
        },
        stage="HALF_RISK",
        policy_version="m2_champ_v1",
        policy_json={
            "symbol": "ALGOUSDT",
            "position_side": "LONG",
            "policy_version": "m2_champ_v1",
            "horizon": "MID",
            "regime": "RANGE",
            "stage": "HALF_RISK",
            "entry_price": 0.1060,
            "initial_sl": 0.1040,
            "current_sl": 0.1050,
            "half_risk_trigger": 0.1080,
            "be_trigger": 0.1120,
            "be_sl": 0.1062,
            "trim_price": 0.1135,
            "trim_filled": True,
            "chandelier_k_atr": 2.5,
            "move_count": 1,
        },
    )

    kline_rest_calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v1/klines":
            kline_rest_calls["n"] += 1
            return httpx.Response(200, json=[])
        if path == "/fapi/v2/account":
            return httpx.Response(
                200,
                json={
                    "totalMarginBalance": "105.0",
                    "totalWalletBalance": "100.0",
                    "availableBalance": "85.0",
                    "totalUnrealizedProfit": "5.0",
                    "totalMaintMargin": "1.0",
                },
            )
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "ALGOUSDT",
                        "positionSide": "LONG",
                        "positionAmt": "1000.0",
                        "entryPrice": "0.1060",
                        "markPrice": "0.1095",
                        "liquidationPrice": "0.0800",
                        "leverage": "10",
                        "marginType": "cross",
                        "unRealizedProfit": "3.50",  # +1.75R (> +1.0R and > +1.5R!)
                        "notional": "109.5",
                    }
                ],
            )
        if path == "/fapi/v1/openOrders":
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/openAlgoOrders":
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "ALGOUSDT",
                        "algoId": 77001,
                        "side": "SELL",
                        "positionSide": "LONG",
                        "orderType": "STOP_MARKET",
                        "triggerPrice": "0.1050",
                        "closePosition": True,
                        "algoStatus": "NEW",
                    }
                ],
            )
        if path == "/fapi/v1/premiumIndex":
            return httpx.Response(200, json={"symbol": "ALGOUSDT", "lastFundingRate": "0.0001"})
        if path == "/fapi/v1/income":
            return httpx.Response(200, json=[])
        if path == "/api/v3/account":
            return httpx.Response(200, json={"balances": []})
        if path == "/api/v3/openOrders":
            return httpx.Response(200, json=[])
        if path == "/api/v3/ticker/price":
            return httpx.Response(200, json=[])
        return httpx.Response(200, json={})

    app = create_app(
        settings=settings,
        client_factory=lambda cfg: BinanceClient(cfg, transport=httpx.MockTransport(handler)),
        enable_embedded_guards=False,
        enable_ws_hub=False,
    )
    with TestClient(app) as tc:
        resp = tc.get("/api/overview")
        assert resp.status_code == 200
        data = resp.json()

    # Zero extra REST kline calls from /api/overview (pure hot-cache read)
    assert kline_rest_calls["n"] == 0

    lm = data["live_management"]
    assert len(lm) == 1
    algo = lm[0]
    assert algo["symbol"] == "ALGOUSDT"
    # Single-source M2_Champ fields exposed
    assert algo["m2_policy"] is not None
    assert algo["m2_policy"]["stage"] == "HALF_RISK"
    assert algo["m2_policy"]["horizon"] == "MID"
    assert algo["m2_policy"]["be_trigger"] == pytest.approx(0.1120)
    assert algo["m2_policy"]["be_sl"] == pytest.approx(0.1062)
    assert algo["m2_policy"]["trim_price"] == pytest.approx(0.1135)
    assert algo["m2_policy"]["trim_filled"] is True
    assert algo["m2_policy"]["chandelier_k_atr"] == pytest.approx(2.5)
    assert algo["m2_policy"]["current_sl"] == pytest.approx(0.1050)
    assert algo["suggested_be_sl"] == pytest.approx(0.1062, abs=1e-4)

    # Macro wall fields exposed from warm cache
    assert algo["macro_regime"] in {"BOX_RANGE", "AT_WALL_CEILING", "BREAKOUT_TREND"}
    assert algo["nearest_wall_price"] is not None
    assert algo["wall_type"] is not None
    assert algo["room_to_wall_r"] is not None
    # be_trigger=0.1120 and trim_price=0.1135 are both above shelf_high=0.1112 -> outside wall!
    assert algo["tp_or_be_outside_wall"] is True

    sig_codes = {s["code"] for s in algo["signals"]}
    # Legacy +1.0R BE & partial-TP hints MUST be suppressed when M2_Champ is active!
    assert "LIVE_BREAKEVEN_READY" not in sig_codes
    assert "LIVE_PARTIAL_TP_READY" not in sig_codes
    assert "TP_OR_BE_OUTSIDE_WALL" in sig_codes

    # Minimal UI alignment sanity check in static/index.html
    html_text = (Path(__file__).resolve().parent.parent / "static" / "index.html").read_text(encoding="utf-8")
    assert "buildMacroWallBadgeHtml" in html_text
    assert "tp_or_be_outside_wall" in html_text
    assert html_text.count("function fmtPx(") == 1
    assert "function fmtPx(val, prec = null)" in html_text
    assert html_text.index('id="limitOrderBackdrop"') < html_text.index("<script>")
    assert "equityPill" not in html_text
    assert "pnl24Pill" not in html_text
    assert "fngPill" not in html_text
    assert "黄金独立双槽" in html_text


def test_cockpit_overview_gold_dual_slot_and_risk_equity_alignment(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    sl_state = {"sl_price": "3450.0"}  # Below entry 3500 -> un-BE initially

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v2/account":
            # wallet=100, margin=120 -> RiskEquity=100 (accel_80_300u), even though spot has 500 USDT!
            return httpx.Response(
                200,
                json={
                    "totalWalletBalance": "100.0",
                    "totalMarginBalance": "120.0",
                    "availableBalance": "95.0",
                    "totalUnrealizedProfit": "20.0",
                    "totalMaintMargin": "1.5",
                },
            )
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "XAUUSDT",
                        "positionSide": "LONG",
                        "positionAmt": "0.1",
                        "entryPrice": "3500.0",
                        "markPrice": "3550.0",
                        "liquidationPrice": "2500.0",
                        "leverage": "20",
                        "marginType": "cross",
                        "unRealizedProfit": "5.0",
                        "notional": "355.0",
                    }
                ],
            )
        if path == "/fapi/v1/openOrders":
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/openAlgoOrders":
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "XAUUSDT",
                        "algoId": 88001,
                        "side": "SELL",
                        "positionSide": "LONG",
                        "orderType": "STOP_MARKET",
                        "triggerPrice": sl_state["sl_price"],
                        "closePosition": True,
                        "algoStatus": "NEW",
                    }
                ],
            )
        if path == "/fapi/v1/premiumIndex":
            return httpx.Response(200, json={"symbol": "XAUUSDT", "lastFundingRate": "0.0001"})
        if path == "/fapi/v1/income":
            return httpx.Response(200, json=[])
        if path == "/api/v3/account":
            return httpx.Response(200, json={"balances": [{"asset": "USDT", "free": "500.0", "locked": "0.0"}]})
        if path in {"/api/v3/openOrders", "/api/v3/ticker/price", "/sapi/v1/asset/get-funding-asset"}:
            return httpx.Response(200, json=[])
        if path in {"/sapi/v1/simple-earn/flexible/position", "/sapi/v1/simple-earn/locked/position"}:
            return httpx.Response(200, json={"rows": []})
        return httpx.Response(200, json={})

    # Case 1: Slot 1 NOT yet BE-locked -> slot2_unlocked=False, tier follows RiskEquity=100U (accel_80_300u)
    app1 = create_app(
        settings=settings,
        client_factory=lambda cfg: BinanceClient(cfg, transport=httpx.MockTransport(handler)),
        enable_embedded_guards=False,
        enable_ws_hub=False,
    )
    with TestClient(app1) as tc1:
        ov1 = tc1.get("/api/overview").json()
    sc1 = ov1["slot_capacity"]
    assert sc1["tier"] == "accel_80_300u"
    assert sc1["risk_equity_usdt"] == pytest.approx(100.0)
    assert [sc1[k + "_risk_cap_pct"] for k in ("regular", "core", "gold", "global")] == [13, 5, 7, 25]
    assert sc1["regular"]["un_be_risk_usdt"] == sc1["core"]["un_be_risk_usdt"] == 0
    assert sc1["all_tracks_un_be_risk_usdt"] == sc1["gold"]["un_be_risk_usdt"]
    assert sc1["gold"]["max"] == 2
    assert sc1["gold"]["used"] == 1
    assert sc1["gold"]["un_be"] == 1
    assert sc1["gold"]["slot2_unlocked"] is False
    assert sc1["gold"]["combined_notional_mult"] == pytest.approx(3.55, abs=0.01)
    assert sc1["gold"]["max_notional_mult"] == pytest.approx(8.0)
    # Risk ~ (3500-3450)*0.1 + 3450*0.1*0.0015 = 5.5175U -> 5.5% of RiskEquity=100U (not 620U total!)
    assert sc1["un_be_risk_pct"] == pytest.approx(5.5, abs=0.2)

    # Case 2: Slot 1 BE-locked (SL=3506.3 >= 3500) -> slot2_unlocked=True!
    sl_state["sl_price"] = "3506.3"
    app2 = create_app(
        settings=settings,
        client_factory=lambda cfg: BinanceClient(cfg, transport=httpx.MockTransport(handler)),
        enable_embedded_guards=False,
        enable_ws_hub=False,
    )
    with TestClient(app2) as tc2:
        ov2 = tc2.get("/api/overview").json()
    sc2 = ov2["slot_capacity"]
    assert sc2["gold"]["used"] == 1
    assert sc2["gold"]["un_be"] == 0
    assert sc2["gold"]["slot2_unlocked"] is True
    assert sc2["un_be_risk_usdt"] == pytest.approx(0.0)
    assert sc2["un_be_risk_pct"] == pytest.approx(0.0)
