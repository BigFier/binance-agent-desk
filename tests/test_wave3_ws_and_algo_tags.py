from __future__ import annotations

import asyncio
import threading
import time
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from binance_assistant.client import BinanceClient
from binance_assistant.cockpit import create_app
from binance_assistant.config import Settings
from binance_assistant.guard_manager import EmbeddedGuardManager
from binance_assistant.planner import ActionPlanner
from binance_assistant.state_store import default_state_store
from binance_assistant.ws_hub import BinanceWsHub, FastOcoOrderRouter


def _make_settings(tmp_path: Path, **overrides: Any) -> Settings:
    defaults: dict[str, Any] = {
        "binance_api_key": "test_key_1234",
        "binance_api_secret": "test_secret_5678",
        "allow_trading": True,
        "max_single_order_usdt": 1500.0,
        "max_futures_leverage": 50,
        "default_futures_leverage": 20,
        "plan_ttl_seconds": 180,
        "custom_data_dir": tmp_path / "data",
    }
    defaults.update(overrides)
    return Settings(_env_file=None, **defaults)


def _sample_exchange_info() -> dict[str, Any]:
    return {
        "symbols": [
            {
                "symbol": "ALGOUSDT",
                "filters": [
                    {"filterType": "PRICE_FILTER", "tickSize": "0.0001"},
                    {"filterType": "LOT_SIZE", "stepSize": "0.1", "minQty": "0.1"},
                    {"filterType": "MIN_NOTIONAL", "notional": "5.0"},
                ],
            },
            {
                "symbol": "ZECUSDT",
                "filters": [
                    {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                    {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                    {"filterType": "MIN_NOTIONAL", "notional": "5.0"},
                ],
            },
        ]
    }


# ---------------------------------------------------------------------------
# Wave 3-1: WS startup/connect failure silently degrades to REST without blocking 8890 or BE/OCO
# ---------------------------------------------------------------------------


def test_wave3_ws_failure_degrades_gracefully_without_blocking_cockpit_and_health(tmp_path: Path) -> None:
    def failing_connect(*args: Any, **kwargs: Any) -> Any:
        raise OSError("simulated WS proxy/network down")

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/fapi/v1/listenKey":
            return httpx.Response(503, json={"code": -1001, "msg": "listenKey unavailable"})
        if path == "/fapi/v2/account":
            return httpx.Response(
                200,
                json={
                    "totalMarginBalance": "110.0",
                    "totalWalletBalance": "105.0",
                    "availableBalance": "60.0",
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
                        "positionAmt": "750.0",
                        "entryPrice": "0.1062",
                        "markPrice": "0.1070",
                        "unRealizedProfit": "0.60",
                        "leverage": "20",
                    }
                ],
            )
        if path in {"/fapi/v1/openOrders", "/fapi/v1/openAlgoOrders", "/fapi/v1/income", "/fapi/v1/premiumIndex"}:
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/exchangeInfo":
            return httpx.Response(200, json=_sample_exchange_info())
        if path == "/api/v3/ticker/price":
            return httpx.Response(200, json=[])
        if path == "/api/v3/account":
            return httpx.Response(200, json={"balances": []})
        if path == "/api/v3/openOrders":
            return httpx.Response(200, json=[])
        if path in {"/sapi/v1/simple-earn/flexible/position", "/sapi/v1/simple-earn/locked/position"}:
            return httpx.Response(200, json={"rows": []})
        if path == "/sapi/v1/asset/get-funding-asset":
            return httpx.Response(200, json=[])
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)
    store.tag_order("ALGOUSDT", 15969987328, source="AI", track="A", plan_id="plan_algo_1")

    app = create_app(
        settings=settings,
        client_factory=lambda s: BinanceClient(s, transport=httpx.MockTransport(handler)),
        enable_embedded_guards=True,
        guard_client_factory=lambda: BinanceClient(settings, transport=httpx.MockTransport(handler)),
        enable_ws_hub=True,
        ws_connect_fn=failing_connect,
    )

    # Cockpit starts cleanly even though WS fails immediately
    with TestClient(app) as tc:
        h = tc.get("/api/health")
        assert h.status_code == 200
        h_body = h.json()
        assert h_body["ok"] is True
        assert "ws" in h_body
        assert set(h_body["ws"].keys()) >= {"enabled", "state", "last_msg_age_s", "reconnects"}
        assert h_body["ws"]["enabled"] is True

        ws_st = tc.get("/api/ws/status")
        assert ws_st.status_code == 200
        ws_body = ws_st.json()
        assert ws_body["enabled"] is True
        assert ws_body["state"] in {"CONNECTING", "DEGRADED_REST", "DISCONNECTED"}
        assert "reconnects" in ws_body
        assert "last_msg_age_s" in ws_body

        # Embedded BE guard still works normally while WS is failing
        be_resp = tc.post(
            "/api/guards/be",
            json={
                "symbol": "ALGOUSDT",
                "position_side": "LONG",
                "be_trigger": 0.1110,
                "be_sl": 0.1065,
                "poll_seconds": 0.5,
                "user_approval": "测试WS降级时BE守护正常启动",
            },
        )
        assert be_resp.status_code == 200
        assert be_resp.json()["status"] == "DELEGATED_TO_COCKPIT"

        # /api/overview exposes order_tags & ws summary for index.html telemetry
        ov = tc.get("/api/overview")
        assert ov.status_code == 200
        ov_body = ov.json()
        assert "order_tags" in ov_body
        assert "15969987328" in ov_body["order_tags"]
        assert ov_body["order_tags"]["15969987328"]["source"] == "AI"
        assert "ws" in ov_body


# ---------------------------------------------------------------------------
# Wave 3-2: WS and REST dual paths share idempotency lock (each fill handled ONCE)
# ---------------------------------------------------------------------------


def test_wave3_ws_and_rest_oco_dual_path_idempotent_single_execution(tmp_path: Path) -> None:
    lock = threading.Lock()
    sl_posts: list[dict[str, str]] = []
    phase_b_posts: list[dict[str, str]] = []
    sibling_cancels: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v1/exchangeInfo":
                return httpx.Response(200, json=_sample_exchange_info())
            if path == "/fapi/v1/openOrders":
                sym = str(request.url.params.get("symbol") or "")
                # ALGO #1001 already filled; ZEC #1002 still open
                if sym == "ZECUSDT":
                    return httpx.Response(
                        200,
                        json=[{"symbol": "ZECUSDT", "orderId": 1002, "status": "NEW", "executedQty": "0"}],
                    )
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/order":
                oid = int(request.url.params.get("orderId", 0))
                if oid == 1001:
                    return httpx.Response(200, json={"orderId": 1001, "status": "FILLED", "executedQty": "754.8"})
                return httpx.Response(200, json={"orderId": oid, "status": "NEW", "executedQty": "0"})
            if path == "/fapi/v2/positionRisk":
                return httpx.Response(
                    200,
                    json=[
                        {
                            "symbol": "ALGOUSDT",
                            "positionSide": "LONG",
                            "positionAmt": "754.8",
                            "entryPrice": "0.1062",
                            "markPrice": "0.1064",
                        }
                    ],
                )
            if path in {"/fapi/v1/openAlgoOrders", "/fapi/v1/klines"}:
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/premiumIndex":
                return httpx.Response(200, json={"symbol": "ALGOUSDT", "markPrice": "0.1064"})
        if request.method == "POST" and path == "/fapi/v1/algoOrder":
            params = {k: str(v) for k, v in request.url.params.items()}
            with lock:
                if params.get("type") == "STOP_MARKET":
                    sl_posts.append(params)
                else:
                    phase_b_posts.append(params)
                aid = 8000 + len(sl_posts) + len(phase_b_posts)
            return httpx.Response(200, json={"algoId": aid, "algoStatus": "NEW"})
        if request.method == "DELETE" and path == "/fapi/v1/order":
            oid = int(request.url.params["orderId"])
            with lock:
                sibling_cancels.append(oid)
            return httpx.Response(200, json={"orderId": oid, "status": "CANCELED"})
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    store = default_state_store(settings.data_dir)
    client = BinanceClient(settings, transport=httpx.MockTransport(handler))
    try:
        mgr = EmbeddedGuardManager(settings, client_factory=lambda: client, state_store=store)
        router = FastOcoOrderRouter(
            settings,
            client_factory=lambda: client,
            state_store=store,
            guard_manager=mgr,
        )

        # Register OCO group in EmbeddedGuardManager (starts REST 0.05s fallback poller too!)
        mgr.start_oco_group(
            group_id="long_slot_race_ws_rest",
            candidates=[
                {
                    "symbol": "ALGOUSDT",
                    "order_id": 1001,
                    "side": "BUY",
                    "position_side": "LONG",
                    "sl": 0.1018,
                    "tp1": 0.1113,
                    "tp2": 0.1160,
                    "tp1_ratio": 0.35,
                    "trail_activate": 0.1113,
                    "trail_cb": 2.5,
                    "trail_cb2": 3.5,
                },
                {
                    "symbol": "ZECUSDT",
                    "order_id": 1002,
                    "side": "BUY",
                    "position_side": "LONG",
                    "sl": 648.0,
                    "tp1": 778.0,
                },
            ],
            user_approval="测试WS与REST双路径幂等防重入",
            poll_seconds=0.05,
            register_cockpit_be=False,
        )

        # Immediately fire WS FILLED frame concurrently with REST fallback thread
        ws_result = asyncio.run(
            router.on_order_update(
                {
                    "symbol": "ALGOUSDT",
                    "order_id": 1001,
                    "status": "FILLED",
                    "executed_qty": 754.8,
                }
            )
        )
        # Replay the exact same WS frame a second time to verify replay idempotency
        ws_replay = asyncio.run(
            router.on_order_update(
                {
                    "symbol": "ALGOUSDT",
                    "order_id": 1001,
                    "status": "FILLED",
                    "executed_qty": 754.8,
                }
            )
        )
        assert ws_result is not None
        assert ws_replay is None or ws_replay.get("event") == "OCO_ALREADY_HANDLED"

        # Let REST thread finish its tick and exit cleanly
        time.sleep(0.25)
        mgr.stop_all()

        # Hard SL posted STRICTLY ONCE (no duplicate SL from WS Phase-B or REST!), sibling canceled STRICTLY ONCE!
        assert len(sl_posts) == 1
        assert sibling_cancels == [1002]
        # Phase B trails have unique clientAlgoIds
        trail_posts = [p for p in phase_b_posts if p.get("type") == "TRAILING_STOP_MARKET"]
        assert len(trail_posts) == 2
        trail_cids = [p.get("clientAlgoId") for p in trail_posts]
        assert len(set(trail_cids)) == 2
    finally:
        client.close()


# ---------------------------------------------------------------------------
# Wave 3-3: Unique clientAlgoId for trail_1 & trail_2 in protect_position and guard_limit_order_sl_tp (no -4116!)
# ---------------------------------------------------------------------------


def test_wave3_unique_client_algo_ids_for_split_trails_prevent_4116(tmp_path: Path) -> None:
    posted_protect: list[dict[str, str]] = []
    posted_guard: list[dict[str, str]] = []
    mode = {"cur": "protect"}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v1/positionSide/dual":
                return httpx.Response(200, json={"dualSidePosition": True})
            if path == "/fapi/v1/exchangeInfo":
                return httpx.Response(200, json=_sample_exchange_info())
            if path == "/fapi/v2/positionRisk":
                return httpx.Response(
                    200,
                    json=[
                        {
                            "symbol": "ALGOUSDT",
                            "positionSide": "LONG",
                            "positionAmt": "754.8",
                            "entryPrice": "0.1062",
                            "markPrice": "0.1064",
                        }
                    ],
                )
            if path in {"/fapi/v1/openOrders", "/fapi/v1/openAlgoOrders"}:
                return httpx.Response(200, json=[])
        if request.method == "POST" and path == "/fapi/v1/algoOrder":
            params = {k: str(v) for k, v in request.url.params.items()}
            cid = params.get("clientAlgoId")
            target_list = posted_protect if mode["cur"] == "protect" else posted_guard
            # Simulate Binance -4116 rejection if duplicate clientAlgoId is ever sent!
            if cid and any(p.get("clientAlgoId") == cid for p in target_list):
                return httpx.Response(400, json={"code": -4116, "msg": "ClientOrderId is duplicated."})
            target_list.append(params)
            return httpx.Response(200, json={"algoId": 9000 + len(target_list), "algoStatus": "NEW"})
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)

        # 1) protect_position
        mode["cur"] = "protect"
        res_p = planner.protect_position(
            symbol="ALGOUSDT",
            stop_loss=0.1018,
            user_approval="测试protect双追踪clientAlgoId唯一性",
            tp1=0.1113,
            tp2=0.1160,
            tp1_ratio=0.35,
            trail_activate=0.1113,
            trail_cb=2.5,
            trail_cb2=3.5,
            position_side="LONG",
        )
        assert res_p["status"] == "PROTECTED"
        assert res_p["warnings"] == []
        p_trails = [o for o in posted_protect if o.get("type") == "TRAILING_STOP_MARKET"]
        assert len(p_trails) == 2
        p_all_cids = [o.get("clientAlgoId") for o in posted_protect]
        assert all(p_all_cids)
        assert len(set(p_all_cids)) == len(p_all_cids)
        assert p_trails[0]["clientAlgoId"] != p_trails[1]["clientAlgoId"]
        assert all(len(c) <= 32 for c in p_all_cids if c)

        # 2) guard_limit_order_sl_tp
        mode["cur"] = "guard"
        res_g = planner.guard_limit_order_sl_tp(
            symbol="ALGOUSDT",
            order_id=15969987328,
            side="BUY",
            stop_loss=0.1018,
            partial_tp=0.1113,
            partial_tp_ratio=0.35,
            take_profit=0.1160,
            trail_activate=0.1113,
            trail_cb=2.5,
            trail_cb2=3.5,
            user_approval="测试guard-order双追踪clientAlgoId唯一性",
            position_side="LONG",
            poll_seconds=0.01,
            max_hours=0.05,
        )
        assert res_g["status"] == "ATTACHED"
        g_trails = [o for o in posted_guard if o.get("type") == "TRAILING_STOP_MARKET"]
        assert len(g_trails) == 2
        g_all_cids = [o.get("clientAlgoId") for o in posted_guard]
        assert all(g_all_cids)
        assert len(set(g_all_cids)) == len(g_all_cids)
        assert g_trails[0]["clientAlgoId"] != g_trails[1]["clientAlgoId"]
