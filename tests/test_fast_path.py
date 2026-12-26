from __future__ import annotations

import json
from pathlib import Path

import httpx

from binance_assistant.annotations import AnnotationStore
from binance_assistant.client import BinanceClient
from binance_assistant.config import Settings
from binance_assistant.planner import ActionPlanner, load_active_guards, register_active_guard
from binance_assistant.snapshot import SnapshotService


def _make_settings(tmp_path: Path, **overrides) -> Settings:
    defaults = {
        "binance_api_key": "test_key_1234",
        "binance_api_secret": "test_secret_5678",
        "allow_trading": True,
        "max_single_order_usdt": 500.0,
        "max_futures_leverage": 50,
        "default_futures_leverage": 50,
        "plan_ttl_seconds": 180,
        "custom_data_dir": tmp_path / "data",
    }
    defaults.update(overrides)
    return Settings(_env_file=None, **defaults)


def test_quick_order_sizes_annotates_and_executes_in_one_shot(tmp_path: Path) -> None:
    calls = {"income": 0, "positions": 0, "order_posts": 0, "leverage_posts": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v1/exchangeInfo":
                return httpx.Response(
                    200,
                    json={
                        "symbols": [
                            {
                                "symbol": "LTCUSDT",
                                "filters": [
                                    {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                                    {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                                    {"filterType": "MIN_NOTIONAL", "notional": "20.0"},
                                ],
                            }
                        ]
                    },
                )
            if path == "/fapi/v2/positionRisk":
                calls["positions"] += 1
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/income":
                calls["income"] += 1
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/positionSide/dual":
                return httpx.Response(200, json={"dualSidePosition": True})
            return httpx.Response(200, json={})

        if request.method == "POST":
            if path == "/fapi/v1/leverage":
                calls["leverage_posts"] += 1
                return httpx.Response(200, json={"symbol": "LTCUSDT", "leverage": 50})
            if path == "/fapi/v1/order":
                calls["order_posts"] += 1
                return httpx.Response(
                    200,
                    json={
                        "orderId": 88001,
                        "symbol": "LTCUSDT",
                        "status": "NEW",
                        "price": str(request.url.params.get("price")),
                        "origQty": str(request.url.params.get("quantity")),
                    },
                )
        return httpx.Response(404, json={})

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        res = planner.quick_order(
            symbol="LTCUSDT",
            side="BUY",
            entry_price=39.32,
            stop_loss=38.72,
            partial_tp=39.96,
            take_profit=40.86,
            risk_usdt=1.80,
            autonomous=True,
            title="快轨测试单",
            summary="回踩接多",
            counter_risk="跌破前低止损",
            path_spec="0:39.5:现价,2:39.32:入场,10:40.86:目标",
            levels_spec="SUPPORT:39.20:均线支撑",
            user_approval="快轨测试下单",
        )

        assert res["order_id"] == 88001
        assert res["status"] == "NEW"
        assert res["guard_required"] is True
        assert res["est_risk_usdt"] <= 1.80
        assert res["qty"] > 0
        assert res["elapsed_ms"] >= 0
        # Autonomous guardrail checked ONCE inside create_plan, skipped on immediate execute_plan
        assert calls["income"] == 1
        assert calls["positions"] == 1
        assert calls["order_posts"] == 1
        assert calls["leverage_posts"] == 1
        # Annotation written to cockpit store
        anns = AnnotationStore(settings).list_annotations(symbol="LTCUSDT", active_only=True)
        assert len(anns) == 1
        assert anns[0].annotation_id == res["annotation_id"]


def test_quick_cancel_cancels_order_clears_guard_and_annotation(tmp_path: Path) -> None:
    deleted: list[tuple[str, int]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "DELETE" and request.url.path == "/fapi/v1/order":
            oid = int(request.url.params["orderId"])
            deleted.append((str(request.url.params["symbol"]), oid))
            return httpx.Response(200, json={"orderId": oid, "status": "CANCELED"})
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    register_active_guard(
        settings.data_dir,
        100179707521,
        {"pid": 999999, "symbol": "BNBUSDT", "order_id": 100179707521},
    )
    AnnotationStore(settings).upsert_annotation(
        symbol="BNBUSDT",
        bias="SHORT",
        title="踏空单",
        entry_price=436.85,
        stop_loss=440.15,
        take_profit=426.35,
    )

    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        res = planner.quick_cancel(
            "BNBUSDT",
            100179707521,
            "授权撤销踏空挂单",
            clear_annotation=True,
        )
        assert res["status"] == "CANCELLED"
        assert res["cleared_annotations"] == 1
        assert deleted == [("BNBUSDT", 100179707521)]
        assert "100179707521" not in load_active_guards(settings.data_dir, prune_dead=False)
        assert AnnotationStore(settings).list_annotations(symbol="BNBUSDT", active_only=True) == []


def test_guard_order_parallel_trailing_and_handoff_to_guard_be(tmp_path: Path) -> None:
    posted_types: list[str] = []
    pos_polls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v1/positionSide/dual":
                return httpx.Response(200, json={"dualSidePosition": True})
            if path == "/fapi/v1/exchangeInfo":
                return httpx.Response(
                    200,
                    json={
                        "symbols": [
                            {
                                "symbol": "LTCUSDT",
                                "filters": [
                                    {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                                    {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                                    {"filterType": "MIN_NOTIONAL", "notional": "20.0"},
                                ],
                            }
                        ]
                    },
                )
            if path == "/fapi/v2/positionRisk":
                pos_polls["n"] += 1
                if pos_polls["n"] <= 3:
                    return httpx.Response(
                        200,
                        json=[
                            {
                                "symbol": "LTCUSDT",
                                "positionAmt": "2.9",
                                "entryPrice": "39.32",
                                "markPrice": "39.35",
                                "positionSide": "LONG",
                            }
                        ],
                    )
                return httpx.Response(
                    200,
                    json=[{"symbol": "LTCUSDT", "positionAmt": "0", "positionSide": "LONG"}],
                )
            if path in {"/fapi/v1/openAlgoOrders", "/fapi/v1/openOrders"}:
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/premiumIndex":
                return httpx.Response(200, json={"symbol": "LTCUSDT", "markPrice": "39.35"})
            if path == "/fapi/v1/klines":
                return httpx.Response(200, json=[])
            return httpx.Response(200, json={})

        if request.method == "POST" and path == "/fapi/v1/algoOrder":
            otype = str(request.url.params.get("type"))
            posted_types.append(otype)
            return httpx.Response(200, json={"algoId": 7000 + len(posted_types), "algoStatus": "NEW"})

        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        res = planner.guard_limit_order_sl_tp(
            symbol="LTCUSDT",
            order_id=46035066166,
            side="BUY",
            stop_loss=38.72,
            partial_tp=39.96,
            take_profit=40.86,
            user_approval="测试成交并发挂追踪并交接guard-be",
            position_side="LONG",
            poll_seconds=0.01,
            trail_activate=39.96,
            trail_cb=2.1,
            trail_cb2=2.8,
            be_trigger=39.92,
            be_sl=39.37,
            auto_watch_be=True,
        )
        assert res["status"] == "ATTACHED"
        # Hard STOP_MARKET strictly first before concurrent TP/Trailing batch
        assert posted_types[0] == "STOP_MARKET"
        assert posted_types.count("TAKE_PROFIT_MARKET") == 2
        assert posted_types.count("TRAILING_STOP_MARKET") == 2
        assert "trail_1" in res and "trail_2" in res
        assert res["watch_be"]["status"] == "POSITION_CLOSED"


def test_snapshot_futures_only_skips_spot_funding_earn(tmp_path: Path) -> None:
    called_paths: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        called_paths.append(request.url.path)
        path = request.url.path
        if path == "/fapi/v2/account":
            return httpx.Response(
                200,
                json={
                    "totalMarginBalance": "23.06",
                    "totalWalletBalance": "23.06",
                    "availableBalance": "16.59",
                    "totalUnrealizedProfit": "0.0",
                    "totalMaintMargin": "0.1",
                },
            )
        if path == "/fapi/v2/positionRisk":
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/openOrders":
            return httpx.Response(200, json=[])
        if path == "/fapi/v1/openAlgoOrders":
            return httpx.Response(200, json=[])
        raise AssertionError(f"Unexpected slow endpoint called in futures_only mode: {path}")

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        svc = SnapshotService(client, settings)
        snap = svc.collect_account_snapshot(
            include_market=False,
            save=False,
            include_audit=False,
            futures_only=True,
        )
        assert snap.total_equity_usdt == 23.06
        assert snap.futures_available_usdt == 16.59
        assert set(called_paths) == {
            "/fapi/v2/account",
            "/fapi/v2/positionRisk",
            "/fapi/v1/openOrders",
            "/fapi/v1/openAlgoOrders",
        }


def test_protect_auto_breakeven_trail_cb_and_deducts_tp1_qty(tmp_path: Path) -> None:
    posted: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v2/positionRisk":
                return httpx.Response(
                    200,
                    json=[
                        {
                            "symbol": "LTCUSDT",
                            "positionAmt": "5.706",
                            "entryPrice": "39.2118",
                            "markPrice": "39.30",
                            "positionSide": "LONG",
                        }
                    ],
                )
            if path == "/fapi/v1/exchangeInfo":
                return httpx.Response(
                    200,
                    json={
                        "symbols": [
                            {
                                "symbol": "LTCUSDT",
                                "filters": [
                                    {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                                    {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                                    {"filterType": "MIN_NOTIONAL", "notional": "20.0"},
                                ],
                            }
                        ]
                    },
                )
            return httpx.Response(200, json={})

        if request.method == "POST" and path == "/fapi/v1/algoOrder":
            params = {k: str(v) for k, v in request.url.params.items()}
            posted.append(params)
            return httpx.Response(200, json={"algoId": 8100 + len(posted), "algoStatus": "NEW"})

        return httpx.Response(404, json={})

    settings = _make_settings(tmp_path)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        res = planner.protect_position(
            symbol="LTCUSDT",
            stop_loss=38.72,
            user_approval="测试按保本距离自动计算回调并扣除TP1数量",
            tp1=40.15,
            tp2=40.86,
            trail_activate=40.15,
            trail_cb=None,
            be_sl=39.26,
            position_side="LONG",
        )
        assert res["status"] == "PROTECTED"
        tp1_posts = [o for o in posted if o["type"] == "TAKE_PROFIT_MARKET" and o.get("closePosition") != "true"]
        trails = [o for o in posted if o["type"] == "TRAILING_STOP_MARKET"]
        assert len(tp1_posts) == 1
        assert float(tp1_posts[0]["quantity"]) == 2.853
        assert len(trails) == 2
        # Remaining tail 2.853 split into 1.426 + 1.427 -> total TP1 + trails == 5.706 (100%)
        assert sorted(float(o["quantity"]) for o in trails) == [1.426, 1.427]
        # (40.15 - 39.26) / 40.15 * 100 = 2.216% -> 2.2%, and cb2 = round(2.2 * 1.35, 1) = 3.0%
        assert sorted(o["callbackRate"] for o in trails) == ["2.2", "3.0"]
