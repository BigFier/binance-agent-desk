from __future__ import annotations

import hashlib
import hmac
import time
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import httpx
import pytest

from binance_assistant.analytics import compute_snapshot_delta
from binance_assistant.client import (
    ApprovalToken,
    AuthorizationGateError,
    BinanceClient,
    BinanceGeoBlockError,
)
from binance_assistant.config import Settings
from binance_assistant.snapshot import SnapshotService


def _make_settings(tmp_path: Path, **overrides) -> Settings:
    defaults = {
        "binance_api_key": "test_api_key_123456",
        "binance_api_secret": "test_secret_abcdef",
        "allow_trading": False,
        "custom_data_dir": tmp_path / "data",
        "watch_symbols": "BTCUSDT",
        "alert_liq_distance_pct": 10.0,
        "alert_position_loss_usdt": 50.0,
        "alert_funding_rate_abs": 0.0005,
        "alert_margin_ratio_pct": 40.0,
    }
    defaults.update(overrides)
    return Settings(_env_file=None, **defaults)


def _sample_klines(base: float = 90000.0, count: int = 60) -> list[list]:
    rows = []
    for i in range(count):
        o = base + i * 10.0
        h = o + 50.0
        l = o - 40.0
        c = o + 20.0
        rows.append([1700000000000 + i * 3600000, str(o), str(h), str(l), str(c), "100.0"])
    return rows


def test_hmac_signature_and_time_sync(tmp_path: Path) -> None:
    captured: list[httpx.Request] = []
    now_ms = int(time.time() * 1000)

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        path = request.url.path
        if path == "/api/v3/time":
            return httpx.Response(200, json={"serverTime": now_ms + 2500})
        if path == "/fapi/v1/time":
            return httpx.Response(200, json={"serverTime": now_ms - 1200})
        if path == "/api/v3/account":
            return httpx.Response(200, json={"balances": []})
        return httpx.Response(404, json={"msg": "unexpected"})

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        offsets = client.sync_time()
        assert abs(offsets["spot_time_offset_ms"] - 2500) < 500
        assert abs(offsets["futures_time_offset_ms"] + 1200) < 500
        res = client.get_spot_account()
        assert res == {"balances": []}

    acct_req = [r for r in captured if r.url.path == "/api/v3/account"][0]
    assert acct_req.headers["X-MBX-APIKEY"] == "test_api_key_123456"
    raw_query = acct_req.url.query.decode("utf-8")
    qs_before_sig, sig_part = raw_query.rsplit("&signature=", 1)
    expected_sig = hmac.new(
        b"test_secret_abcdef",
        qs_before_sig.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()
    assert sig_part == expected_sig
    parsed = parse_qs(raw_query)
    assert "timestamp" in parsed
    assert "recvWindow" in parsed


def test_http_451_raises_geo_block_error(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            451,
            json={"code": 0, "msg": "Service unavailable from a restricted location."},
        )

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(BinanceGeoBlockError) as exc_info:
            client.ping_spot()
        assert "HTTP 451" in str(exc_info.value)
        assert "BINANCE_PROXY_URL" in str(exc_info.value)


def test_signed_read_gate_and_no_withdraw_endpoints(tmp_path: Path) -> None:
    called: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        called.append(f"{request.method} {request.url.path}")
        if request.url.path == "/sapi/v1/asset/get-funding-asset":
            return httpx.Response(200, json=[{"asset": "USDT", "free": "10", "locked": "0"}])
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path, allow_trading=True)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        # No withdrawal method exposed on BinanceClient
        withdraw_attrs = [a for a in dir(client) if "withdraw" in a.lower()]
        assert withdraw_attrs == []

        # Arbitrary POST/DELETE via _request_signed_read must fail
        with pytest.raises(AuthorizationGateError):
            client._request_signed_read(
                settings.effective_spot_base_url, "/api/v3/order", method="POST"
            )
        with pytest.raises(AuthorizationGateError):
            client._request_signed_read(
                settings.effective_spot_base_url, "/api/v3/order", method="DELETE"
            )

        # Allowlisted read-only POST for Funding Wallet succeeds
        funding = client.get_funding_assets()
        assert funding == [{"asset": "USDT", "free": "10", "locked": "0"}]

        # Defense-in-depth blocks any withdraw path in _request_signed_write
        token = ApprovalToken(plan_id="p1", payload_sha256="abc", user_approval="ok")
        with pytest.raises(AuthorizationGateError):
            client._request_signed_write(
                settings.effective_spot_base_url,
                "POST",
                "/sapi/v1/capital/withdraw/apply",
                {"coin": "USDT", "amount": 10},
                token,
            )


def test_full_snapshot_collection_alerts_and_partial_failure_resilience(tmp_path: Path) -> None:
    klines = _sample_klines()

    def make_handler(fail_earn: bool = False, withdraw_enabled: bool = True):
        def handler(request: httpx.Request) -> httpx.Response:
            path = request.url.path
            if path == "/api/v3/ticker/price":
                return httpx.Response(
                    200,
                    json=[
                        {"symbol": "BTCUSDT", "price": "90000.0"},
                        {"symbol": "ETHUSDT", "price": "3000.0"},
                    ],
                )
            if path == "/sapi/v1/account/apiRestrictions":
                return httpx.Response(
                    200,
                    json={
                        "ipRestrict": False,
                        "enableReading": True,
                        "enableSpotAndMarginTrading": False,
                        "enableFutures": False,
                        "enableWithdrawals": withdraw_enabled,
                        "enableInternalTransfer": False,
                    },
                )
            if path == "/api/v3/account":
                return httpx.Response(
                    200,
                    json={
                        "balances": [
                            {"asset": "USDT", "free": "1000.0", "locked": "0.0"},
                            {"asset": "ETH", "free": "0.5", "locked": "0.0"},
                        ]
                    },
                )
            if path == "/api/v3/openOrders":
                return httpx.Response(200, json=[])
            if path == "/fapi/v2/account":
                return httpx.Response(
                    200,
                    json={
                        "totalMarginBalance": "2000.0",
                        "totalWalletBalance": "2060.0",
                        "availableBalance": "1200.0",
                        "totalUnrealizedProfit": "-60.0",
                        "totalMaintMargin": "900.0",
                    },
                )
            if path == "/fapi/v1/premiumIndex":
                sym = parse_qs(request.url.query.decode()).get("symbol", [None])[0]
                item = {
                    "symbol": "BTCUSDT",
                    "lastFundingRate": "0.0008",
                    "nextFundingTime": 1700008000000,
                }
                return httpx.Response(200, json=item if sym else [item])
            if path == "/fapi/v2/positionRisk":
                return httpx.Response(
                    200,
                    json=[
                        {
                            "symbol": "BTCUSDT",
                            "positionSide": "BOTH",
                            "positionAmt": "0.05",
                            "entryPrice": "91200.0",
                            "markPrice": "90000.0",
                            "liquidationPrice": "86400.0",
                            "leverage": "10",
                            "marginType": "isolated",
                            "notional": "4500.0",
                            "unRealizedProfit": "-60.0",
                        }
                    ],
                )
            if path == "/fapi/v1/openOrders":
                # No SL order -> should trigger NAKED_POSITION
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/income":
                now_ms = int(time.time() * 1000)
                return httpx.Response(
                    200,
                    json=[
                        {"incomeType": "REALIZED_PNL", "income": "120.5", "time": now_ms - 1000},
                        {"incomeType": "FUNDING_FEE", "income": "-2.5", "time": now_ms - 2000},
                        {"incomeType": "COMMISSION", "income": "-1.0", "time": now_ms - 3000},
                    ],
                )
            if path == "/sapi/v1/asset/get-funding-asset":
                return httpx.Response(
                    200,
                    json=[{"asset": "USDT", "free": "500.0", "locked": "0", "freeze": "0", "withdrawing": "0"}],
                )
            if path == "/sapi/v1/simple-earn/flexible/position":
                if fail_earn:
                    return httpx.Response(500, json={"code": -1000, "msg": "earn temporary error"})
                return httpx.Response(
                    200,
                    json={"rows": [{"asset": "USDT", "totalAmount": "300.0", "latestAnnualPercentageRate": "0.04"}]},
                )
            if path == "/sapi/v1/simple-earn/locked/position":
                return httpx.Response(200, json={"rows": []})
            if path == "/fapi/v1/ticker/24hr":
                return httpx.Response(
                    200,
                    json={"lastPrice": "90000.0", "priceChangePercent": "-1.2", "quoteVolume": "500000000"},
                )
            if path == "/api/v3/ticker/24hr":
                return httpx.Response(
                    200,
                    json={"lastPrice": "3000.0", "priceChangePercent": "2.5", "quoteVolume": "100000000"},
                )
            if path == "/fapi/v1/openInterest":
                return httpx.Response(200, json={"openInterest": "80000"})
            if path == "/futures/data/globalLongShortAccountRatio":
                return httpx.Response(200, json=[{"longShortRatio": "1.35"}])
            if path in {"/fapi/v1/klines", "/api/v3/klines"}:
                return httpx.Response(200, json=klines)
            return httpx.Response(404, json={"msg": f"unhandled {path}"})

        return handler

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(make_handler(fail_earn=False))) as client:
        svc = SnapshotService(client, settings)
        snap1 = svc.collect_account_snapshot(save=True)

    # Spot = 1000 + 0.5*3000 = 2500; Futures margin = 2000; Funding = 500; Earn = 300 => 5300
    assert snap1.spot_usdt == pytest.approx(2500.0)
    assert snap1.futures_margin_balance_usdt == pytest.approx(2000.0)
    assert snap1.funding_usdt == pytest.approx(500.0)
    assert snap1.earn_usdt == pytest.approx(300.0)
    assert snap1.total_equity_usdt == pytest.approx(5300.0)
    assert snap1.futures_margin_ratio_pct == pytest.approx(45.0)
    assert snap1.errors == []

    assert len(snap1.futures_positions) == 1
    pos = snap1.futures_positions[0]
    assert pos.side == "LONG"
    assert pos.liquidation_distance_pct == pytest.approx(4.0)  # (90000-86400)/90000*100
    assert pos.roe_pct == pytest.approx(-13.33, abs=0.05)  # -60 / (4500/10) * 100
    assert pos.has_stop_loss is False

    alert_codes = {a.code for a in snap1.alerts}
    assert "API_WITHDRAWAL_ENABLED" in alert_codes
    assert "HIGH_MARGIN_RATIO" in alert_codes
    assert "NAKED_POSITION" in alert_codes
    assert "LIQUIDATION_NEAR" in alert_codes
    assert "POSITION_LOSS_LIMIT" in alert_codes
    assert "EXTREME_FUNDING_RATE" in alert_codes

    assert snap1.income_24h is not None
    assert snap1.income_24h.net_total == pytest.approx(117.0)
    assert "BTCUSDT" in snap1.market_context
    assert "1h" in snap1.market_context["BTCUSDT"].timeframes

    # Partial failure resilience: Earn fails, other modules still populate
    with BinanceClient(
        settings, transport=httpx.MockTransport(make_handler(fail_earn=True, withdraw_enabled=False))
    ) as client2:
        svc2 = SnapshotService(client2, settings)
        snap2 = svc2.collect_account_snapshot(save=True)

    assert len(snap2.errors) == 1
    assert "理财账户采集失败" in snap2.errors[0]
    assert snap2.spot_usdt == pytest.approx(2500.0)
    assert snap2.futures_margin_balance_usdt == pytest.approx(2000.0)
    assert snap2.total_equity_usdt == pytest.approx(5000.0)

    delta = compute_snapshot_delta(snap1, snap2)
    assert delta["has_previous"] is True
    assert delta["equity_delta_usdt"] == pytest.approx(-300.0)


def test_hedge_mode_protection_isolation_and_small_account_loss_alert(tmp_path: Path) -> None:
    from binance_assistant.analytics import attach_position_protections, evaluate_alerts
    from binance_assistant.models import AccountSnapshot, FuturesPosition, OpenOrder

    pos_long = FuturesPosition(
        symbol="SOLUSDT",
        position_side="LONG",
        side="LONG",
        quantity=3.0,
        entry_price=55.0,
        mark_price=55.5,
        leverage=20,
        unrealized_pnl=1.5,
    )
    pos_short = FuturesPosition(
        symbol="SOLUSDT",
        position_side="SHORT",
        side="SHORT",
        quantity=3.44,
        entry_price=57.92,
        mark_price=59.0,
        leverage=20,
        unrealized_pnl=-3.7,
    )
    long_sl = OpenOrder(
        market="FUTURES",
        symbol="SOLUSDT",
        order_id=9001,
        side="SELL",
        position_side="LONG",
        order_type="STOP_MARKET",
        stop_price=53.5,
        close_position=True,
        is_algo=True,
    )
    long_trail = OpenOrder(
        market="FUTURES",
        symbol="SOLUSDT",
        order_id=9002,
        side="SELL",
        position_side="LONG",
        order_type="TRAILING_STOP_MARKET",
        stop_price=58.0,
        orig_qty=1.0,
        is_algo=True,
    )
    attached = attach_position_protections([pos_long, pos_short], [long_sl, long_trail])
    assert attached[0].has_stop_loss is True
    # TRAILING_STOP_MARKET activation price must NOT pollute hard stop_loss_prices (prevents false BE)
    assert attached[0].stop_loss_prices == [53.5]
    # Opposite SHORT side MUST remain marked unprotected even though long_sl has close_position=True
    assert attached[1].has_stop_loss is False
    assert attached[1].stop_loss_prices == []

    settings = _make_settings(tmp_path, alert_position_loss_usdt=100.0)
    snap = AccountSnapshot(
        timestamp_utc="2026-12-13T12:00:00Z",
        environment="mainnet",
        total_equity_usdt=20.0,
        futures_positions=attached,
    )
    alerts = evaluate_alerts(snap, settings)
    loss_alerts = [a for a in alerts if a.code == "POSITION_LOSS_LIMIT"]
    assert len(loss_alerts) == 1
    assert loss_alerts[0].symbol == "SOLUSDT"
    assert loss_alerts[0].threshold == pytest.approx(-3.0)
    assert any(a.code == "NAKED_POSITION" and "SHORT" in a.message for a in alerts)


def test_dual_proxy_failover_resolution(tmp_path: Path) -> None:
    import socket

    dead_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    dead_sock.bind(("127.0.0.1", 0))
    dead_port = dead_sock.getsockname()[1]
    dead_sock.close()

    live_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    live_sock.bind(("127.0.0.1", 0))
    live_sock.listen(1)
    live_port = live_sock.getsockname()[1]

    try:
        dead_url = f"http://127.0.0.1:{dead_port}"
        live_url = f"http://127.0.0.1:{live_port}"
        settings = _make_settings(
            tmp_path,
            binance_proxy_url=f" {dead_url} , {live_url} , {dead_url} ",
        )
        assert settings.proxy_urls == [dead_url, live_url]
        assert settings.proxy_url == live_url
        assert settings.resolve_proxy_url(exclude=live_url) == ""
    finally:
        live_sock.close()


def test_safe_int_preserves_64bit_binance_order_id() -> None:
    from binance_assistant.snapshot import _safe_int

    assert _safe_int(8389766342110325523) == 8389766342110325523
    assert _safe_int("8389766342110325523") == 8389766342110325523
    assert _safe_int("12.0") == 12
