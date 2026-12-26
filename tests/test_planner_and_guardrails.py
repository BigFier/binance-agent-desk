from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest

from binance_assistant.client import (
    AuthorizationGateError,
    BinanceClient,
    TradingDisabledError,
)
from binance_assistant.config import Settings
from binance_assistant.planner import ActionPlanner, PlanValidationError


def _make_settings(tmp_path: Path, **overrides) -> Settings:
    defaults = {
        "binance_api_key": "test_key_1234",
        "binance_api_secret": "test_secret_5678",
        "allow_trading": False,
        "max_single_order_usdt": 500.0,
        "max_futures_leverage": 10,
        "plan_ttl_seconds": 180,
        "custom_data_dir": tmp_path / "data",
    }
    defaults.update(overrides)
    return Settings(_env_file=None, **defaults)


def test_create_plan_never_calls_write_endpoints_and_blocks_execute_when_disabled(
    tmp_path: Path,
) -> None:
    write_calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method != "GET":
            write_calls.append(f"{request.method} {request.url.path}")
        return httpx.Response(200, json={"orderId": 999})

    settings = _make_settings(tmp_path, allow_trading=False)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        plan = planner.create_plan(
            action="spot_order",
            market="SPOT",
            symbol="BTCUSDT",
            params={"side": "BUY", "type": "LIMIT", "quantity": 0.002, "price": 90000.0},
        )
        assert plan.status == "PENDING"
        assert plan.estimated_notional_usdt == pytest.approx(180.0)
        assert write_calls == []

        with pytest.raises(TradingDisabledError):
            planner.execute_plan(plan.plan_id, user_approval="用户口头同意买入")
        assert write_calls == []

    audit_lines = (tmp_path / "data" / "audit_log.jsonl").read_text(encoding="utf-8").splitlines()
    assert len(audit_lines) == 2
    assert json.loads(audit_lines[0])["event"] == "CREATED"
    assert json.loads(audit_lines[1])["event"] == "REJECTED"


def test_guardrails_notional_leverage_transfer_and_close_position(tmp_path: Path) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/fapi/v2/positionRisk":
            return httpx.Response(
                200,
                json=[
                    {
                        "symbol": "BTCUSDT",
                        "positionSide": "BOTH",
                        "positionAmt": "0.05",
                        "markPrice": "90000.0",
                    }
                ],
            )
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path, allow_trading=True, max_single_order_usdt=500.0, max_futures_leverage=10)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)

        # Oversized open order blocked (0.01 * 90000 = 900 > 500)
        with pytest.raises(PlanValidationError):
            planner.create_plan(
                action="futures_order",
                market="FUTURES",
                symbol="BTCUSDT",
                params={"side": "BUY", "type": "LIMIT", "quantity": 0.01, "price": 90000.0},
            )

        # Risk-reducing order > 500 USDT is permitted
        reduce_plan = planner.create_plan(
            action="futures_order",
            market="FUTURES",
            symbol="BTCUSDT",
            params={
                "side": "SELL",
                "type": "LIMIT",
                "quantity": 0.05,
                "price": 92000.0,
                "reduceOnly": True,
            },
        )
        assert reduce_plan.status == "PENDING"

        # close_futures_position > 500 USDT is permitted and auto-resolves closing side & qty
        close_plan = planner.create_plan(
            action="close_futures_position",
            market="FUTURES",
            symbol="BTCUSDT",
            params={"type": "MARKET"},
        )
        assert close_plan.params["side"] == "SELL"
        assert close_plan.params["quantity"] == pytest.approx(0.05)
        assert close_plan.params["reduceOnly"] is True

        # Leverage > max_futures_leverage blocked
        with pytest.raises(PlanValidationError):
            planner.create_plan(
                action="set_futures_leverage",
                market="FUTURES",
                symbol="BTCUSDT",
                params={"leverage": 20},
            )

        # Unsupported transfer type blocked
        with pytest.raises(PlanValidationError):
            planner.create_plan(
                action="internal_transfer",
                market="ACCOUNT",
                symbol="",
                params={"type": "MAIN_MARGIN", "asset": "USDT", "amount": 100},
            )


def test_execute_once_replay_protection_expiry_and_tamper_detection(tmp_path: Path) -> None:
    write_calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method != "GET":
            write_calls.append(f"{request.method} {request.url.path}")
            return httpx.Response(200, json={"orderId": 123456, "status": "NEW"})
        return httpx.Response(200, json={})

    settings = _make_settings(tmp_path, allow_trading=True)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)

        # 1. Valid plan executes once, second attempt fails (replay protection)
        plan = planner.create_plan(
            action="futures_order",
            market="FUTURES",
            symbol="ETHUSDT",
            params={"side": "BUY", "type": "LIMIT", "quantity": 0.1, "price": 3000.0},
        )
        executed = planner.execute_plan(plan.plan_id, user_approval="用户口头确认下单ETH")
        assert executed.status == "EXECUTED"
        assert executed.exchange_response == {"orderId": 123456, "status": "NEW"}
        assert write_calls == ["POST /fapi/v1/order"]

        with pytest.raises(AuthorizationGateError):
            planner.execute_plan(plan.plan_id, user_approval="再次执行")
        assert len(write_calls) == 1

        # 2. Expired plan is rejected and marked EXPIRED
        exp_plan = planner.create_plan(
            action="spot_order",
            market="SPOT",
            symbol="ETHUSDT",
            params={"side": "BUY", "type": "LIMIT", "quantity": 0.1, "price": 3000.0},
        )
        plans_data = json.loads(planner.plans_path.read_text(encoding="utf-8"))
        for row in plans_data:
            if row["plan_id"] == exp_plan.plan_id:
                past = (datetime.now(timezone.utc) - timedelta(seconds=10)).isoformat().replace("+00:00", "Z")
                row["expires_at"] = past
        planner.plans_path.write_text(json.dumps(plans_data, indent=2), encoding="utf-8")

        with pytest.raises(AuthorizationGateError) as exc_exp:
            planner.execute_plan(exp_plan.plan_id, user_approval="口头确认")
        assert "已过期" in str(exc_exp.value)
        assert planner.get_plan(exp_plan.plan_id).status == "EXPIRED"

        # 3. Tampered payload in pending_plans.json is rejected by SHA-256 check
        tamper_plan = planner.create_plan(
            action="spot_order",
            market="SPOT",
            symbol="ETHUSDT",
            params={"side": "BUY", "type": "LIMIT", "quantity": 0.1, "price": 3000.0},
        )
        plans_data = json.loads(planner.plans_path.read_text(encoding="utf-8"))
        for row in plans_data:
            if row["plan_id"] == tamper_plan.plan_id:
                row["params"]["quantity"] = 999.0
        planner.plans_path.write_text(json.dumps(plans_data, indent=2), encoding="utf-8")

        with pytest.raises(AuthorizationGateError) as exc_tamper:
            planner.execute_plan(tamper_plan.plan_id, user_approval="口头确认")
        assert "篡改" in str(exc_tamper.value)
        assert len(write_calls) == 1


def test_move_futures_stop_loss_new_first_and_hedge_mode(tmp_path: Path) -> None:
    calls: list[tuple[str, str, str]] = []
    state = {"fail_create": False}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v2/positionRisk":
                return httpx.Response(
                    200,
                    json=[
                        {
                            "symbol": "ETHUSDT",
                            "positionSide": "LONG",
                            "positionAmt": "0.095",
                            "entryPrice": "1459.0",
                            "markPrice": "1485.0",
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
                            "symbol": "ETHUSDT",
                            "algoId": 8801,
                            "side": "SELL",
                            "orderType": "STOP_MARKET",
                            "positionSide": "LONG",
                            "triggerPrice": "1438.0",
                        }
                    ],
                )
            if path == "/fapi/v1/exchangeInfo":
                return httpx.Response(
                    200,
                    json={
                        "symbols": [
                            {
                                "symbol": "ETHUSDT",
                                "filters": [{"filterType": "PRICE_FILTER", "tickSize": "0.01"}],
                            }
                        ]
                    },
                )
            return httpx.Response(200, json={})

        calls.append((request.method, path, str(request.url.query)))
        if request.method == "POST" and path == "/fapi/v1/algoOrder":
            if state["fail_create"]:
                return httpx.Response(400, json={"code": -2021, "msg": "Order would immediately trigger."})
            return httpx.Response(200, json={"algoId": 9901, "algoStatus": "NEW"})
        if request.method == "DELETE" and path == "/fapi/v1/algoOrder":
            return httpx.Response(200, json={"algoId": 8801, "code": 200, "msg": "success"})
        return httpx.Response(404, json={})

    settings = _make_settings(tmp_path, allow_trading=True)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)

        # 1. Invalid stopPrice >= mark_price for LONG is rejected
        with pytest.raises(PlanValidationError):
            planner.create_plan(
                action="move_futures_stop_loss",
                market="FUTURES",
                symbol="ETHUSDT",
                params={"stopPrice": 1490.0},
            )

        # 2. Breakeven plan succeeds, preserves Hedge Mode positionSide, creates new Algo SL BEFORE cancelling old Algo SL
        be_plan = planner.create_plan(
            action="move_futures_stop_loss",
            market="FUTURES",
            symbol="ETHUSDT",
            params={"breakeven": True, "fee_buffer_bps": 12.0},
        )
        assert be_plan.params["new_stop_order"]["stopPrice"] == pytest.approx(1460.75)
        assert be_plan.params["new_stop_order"]["positionSide"] == "LONG"
        assert be_plan.params["cancel_algo_ids"] == [8801]

        res = planner.execute_plan(be_plan.plan_id, user_approval="用户口头确认ETH移保本")
        assert res.status == "EXECUTED"
        assert len(calls) == 2
        assert calls[0][0] == "POST" and calls[0][1] == "/fapi/v1/algoOrder"
        assert "algoType=CONDITIONAL" in calls[0][2] and "triggerPrice=1460.75" in calls[0][2]
        assert calls[1][0] == "DELETE" and calls[1][1] == "/fapi/v1/algoOrder"
        assert "algoId=8801" in calls[1][2]

        # 3. If new SL placement fails, old SL MUST NOT be cancelled (zero naked window)
        calls.clear()
        state["fail_create"] = True
        custom_plan = planner.create_plan(
            action="move_futures_stop_loss",
            market="FUTURES",
            symbol="ETHUSDT",
            params={"stopPrice": 1470.0},
        )
        with pytest.raises(Exception):
            planner.execute_plan(custom_plan.plan_id, user_approval="口头确认")
        assert len(calls) == 1
        assert calls[0][0] == "POST" and calls[0][1] == "/fapi/v1/algoOrder"


def test_guard_limit_order_sl_tp_attaches_on_fill(tmp_path: Path) -> None:
    state = {"poll": 0}
    algo_posts: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v1/positionSide/dual":
                return httpx.Response(200, json={"dualSidePosition": True})
            if path == "/fapi/v2/positionRisk":
                state["poll"] += 1
                if state["poll"] == 1:
                    return httpx.Response(200, json=[{"symbol": "SOLUSDT", "positionSide": "SHORT", "positionAmt": "0"}])
                return httpx.Response(
                    200,
                    json=[{"symbol": "SOLUSDT", "positionSide": "SHORT", "positionAmt": "-3.44", "entryPrice": "57.92"}],
                )
            if path == "/fapi/v1/openOrders":
                if state["poll"] == 0:
                    return httpx.Response(200, json=[{"symbol": "SOLUSDT", "orderId": 265474459217}])
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/openAlgoOrders":
                return httpx.Response(200, json=[])
            return httpx.Response(200, json={})
        if request.method == "POST" and path == "/fapi/v1/algoOrder":
            algo_posts.append(dict(request.url.params))
            return httpx.Response(200, json={"algoId": len(algo_posts) * 1000, "algoStatus": "NEW"})
        return httpx.Response(404, json={})

    settings = _make_settings(tmp_path, allow_trading=True)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        res = planner.guard_limit_order_sl_tp(
            symbol="SOLUSDT",
            order_id=265474459217,
            side="SELL",
            stop_loss=58.50,
            take_profit=56.15,
            user_approval="测试限价单成交后自动挂止盈止损",
            poll_seconds=0.01,
            max_hours=0.05,
        )
        assert res["status"] == "ATTACHED"
        assert len(algo_posts) == 2
        assert algo_posts[0]["type"] == "STOP_MARKET"
        assert algo_posts[0]["triggerPrice"] == "58.5"
        assert algo_posts[0]["positionSide"] == "SHORT"
        assert algo_posts[1]["type"] == "TAKE_PROFIT_MARKET"
        assert algo_posts[1]["triggerPrice"] == "56.15"
        assert algo_posts[1]["positionSide"] == "SHORT"


def test_guard_limit_order_sl_tp_auto_cancels_on_expiry_and_protects_race_fill(tmp_path: Path) -> None:
    # 1. Expires while flat -> cancels limit order
    cancels: list[dict[str, str]] = []

    def handler_flat(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v1/positionSide/dual":
                return httpx.Response(200, json={"dualSidePosition": True})
            if path == "/fapi/v2/positionRisk":
                return httpx.Response(200, json=[{"symbol": "SOLUSDT", "positionSide": "SHORT", "positionAmt": "0"}])
            if path == "/fapi/v1/openOrders":
                return httpx.Response(200, json=[{"symbol": "SOLUSDT", "orderId": 77701}])
            return httpx.Response(200, json=[])
        if request.method == "DELETE" and path == "/fapi/v1/order":
            cancels.append(dict(request.url.params))
            return httpx.Response(200, json={"orderId": 77701, "status": "CANCELED"})
        return httpx.Response(404, json={})

    settings = _make_settings(tmp_path, allow_trading=True)
    with BinanceClient(settings, transport=httpx.MockTransport(handler_flat)) as client:
        planner = ActionPlanner(client, settings)
        res = planner.guard_limit_order_sl_tp(
            symbol="SOLUSDT",
            order_id=77701,
            side="SELL",
            stop_loss=58.50,
            take_profit=56.15,
            user_approval="测试超保质期自动撤单",
            poll_seconds=0.01,
            expire_hours=0.00001,
        )
        assert res["status"] == "EXPIRED_CANCELLED"
        assert len(cancels) == 1
        assert cancels[0]["orderId"] == "77701"

    # 2. Race condition: fills right as deadline expires -> attaches SL/TP instead of leaving naked
    algo_posts: list[dict[str, str]] = []
    race_state = {"pos_calls": 0}

    def handler_race(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v1/positionSide/dual":
                return httpx.Response(200, json={"dualSidePosition": True})
            if path == "/fapi/v2/positionRisk":
                race_state["pos_calls"] += 1
                # First poll during loop is 0, expiry race-check sees filled position
                amt = "0" if race_state["pos_calls"] == 1 else "-3.44"
                return httpx.Response(200, json=[{"symbol": "SOLUSDT", "positionSide": "SHORT", "positionAmt": amt, "entryPrice": "57.92"}])
            if path == "/fapi/v1/openOrders":
                if race_state["pos_calls"] == 0:
                    return httpx.Response(200, json=[{"symbol": "SOLUSDT", "orderId": 77702}])
                return httpx.Response(200, json=[])
            return httpx.Response(200, json=[])
        if request.method == "POST" and path == "/fapi/v1/algoOrder":
            algo_posts.append(dict(request.url.params))
            return httpx.Response(200, json={"algoId": len(algo_posts), "algoStatus": "NEW"})
        if request.method == "DELETE" and path == "/fapi/v1/order":
            raise AssertionError("Should not cancel when position is already filled!")
        return httpx.Response(404, json={})

    with BinanceClient(settings, transport=httpx.MockTransport(handler_race)) as client:
        planner = ActionPlanner(client, settings)
        res2 = planner.guard_limit_order_sl_tp(
            symbol="SOLUSDT",
            order_id=77702,
            side="SELL",
            stop_loss=58.50,
            take_profit=56.15,
            user_approval="测试到期临界成交保护",
            poll_seconds=0.02,
            expire_hours=0.000005,
        )
        assert res2["status"] == "ATTACHED"
        assert len(algo_posts) == 2


def test_cancel_algo_fallback_directional_bracket_and_guard_registry(tmp_path: Path) -> None:
    import os
    from binance_assistant.planner import (
        load_active_guards,
        register_active_guard,
        unregister_active_guard,
    )

    delete_calls: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v1/positionSide/dual":
                return httpx.Response(200, json={"dualSidePosition": True})
            return httpx.Response(200, json={})
        delete_calls.append((request.method, path))
        if request.method == "DELETE" and path == "/fapi/v1/order":
            return httpx.Response(400, json={"code": -2011, "msg": "Unknown order sent."})
        if request.method == "DELETE" and path == "/fapi/v1/algoOrder":
            return httpx.Response(200, json={"algoId": 8801, "code": 200, "msg": "success"})
        if request.method == "DELETE" and path == "/fapi/v1/allOpenOrders":
            return httpx.Response(200, json={"code": 200, "msg": "The operation of cancel all open order is done."})
        if request.method == "DELETE" and path == "/fapi/v1/algoOpenOrders":
            return httpx.Response(200, json={"code": 200, "msg": "success"})
        return httpx.Response(404, json={})

    settings = _make_settings(tmp_path, allow_trading=True)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)

        # 1. Single cancel falls back to /fapi/v1/algoOrder when standard /fapi/v1/order returns -2011
        p_cancel = planner.create_plan(
            action="cancel_futures_order",
            market="FUTURES",
            symbol="SOLUSDT",
            params={"orderId": 8801},
        )
        res_cancel = planner.execute_plan(p_cancel.plan_id, user_approval="口头确认撤销条件单")
        assert res_cancel.status == "EXECUTED"
        assert delete_calls == [("DELETE", "/fapi/v1/order"), ("DELETE", "/fapi/v1/algoOrder")]

        # 2. cancel_all_futures_orders cancels both standard orders and Algo open orders
        delete_calls.clear()
        p_all = planner.create_plan(
            action="cancel_all_futures_orders",
            market="FUTURES",
            symbol="SOLUSDT",
            params={},
        )
        res_all = planner.execute_plan(p_all.plan_id, user_approval="口头确认全撤挂单")
        assert res_all.status == "EXECUTED"
        assert delete_calls == [("DELETE", "/fapi/v1/allOpenOrders"), ("DELETE", "/fapi/v1/algoOpenOrders")]
        assert res_all.exchange_response["standard"]["code"] == 200
        assert res_all.exchange_response["algo"]["code"] == 200

        # 3. futures_bracket rejects inverted SL or TP vs LIMIT entry price
        with pytest.raises(PlanValidationError):
            planner.create_plan(
                action="futures_bracket",
                market="FUTURES",
                symbol="SOLUSDT",
                params={
                    "entry": {"side": "BUY", "type": "LIMIT", "quantity": 1.0, "price": 50.0},
                    "stop_loss": {"stopPrice": 52.0},
                },
            )
        with pytest.raises(PlanValidationError):
            planner.create_plan(
                action="futures_bracket",
                market="FUTURES",
                symbol="SOLUSDT",
                params={
                    "entry": {"side": "SELL", "type": "LIMIT", "quantity": 1.0, "price": 50.0},
                    "stop_loss": {"stopPrice": 52.0},
                    "take_profit": {"stopPrice": 51.0},
                },
            )

        # 4. Guard registry PID isolation
        data_dir = settings.data_dir
        my_pid = os.getpid()
        register_active_guard(data_dir, 9991, {"pid": my_pid, "order_id": 9991, "symbol": "SOLUSDT"})
        assert "9991" in load_active_guards(data_dir, prune_dead=True)
        unregister_active_guard(data_dir, 9991, expected_pid=my_pid + 999999)
        assert "9991" in load_active_guards(data_dir, prune_dead=True)
        unregister_active_guard(data_dir, 9991, expected_pid=my_pid)
        assert "9991" not in load_active_guards(data_dir, prune_dead=True)


def test_two_stage_partial_tp_bracket_and_guard_attach(tmp_path: Path) -> None:
    algo_posts: list[dict[str, str]] = []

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
                                "symbol": "SOLUSDT",
                                "filters": [
                                    {"filterType": "LOT_SIZE", "stepSize": "0.01", "minQty": "0.01"},
                                    {"filterType": "MIN_NOTIONAL", "notional": "5.0"},
                                ],
                            }
                        ]
                    },
                )
            if path == "/fapi/v2/positionRisk":
                return httpx.Response(
                    200,
                    json=[{"symbol": "SOLUSDT", "positionSide": "SHORT", "positionAmt": "-4.33", "entryPrice": "57.65"}],
                )
            if path in {"/fapi/v1/openOrders", "/fapi/v1/openAlgoOrders"}:
                return httpx.Response(200, json=[])
            return httpx.Response(200, json={})
        if request.method == "POST" and path == "/fapi/v1/algoOrder":
            algo_posts.append(dict(request.url.params))
            return httpx.Response(200, json={"algoId": len(algo_posts) * 100, "algoStatus": "NEW"})
        if request.method == "POST" and path == "/fapi/v1/order":
            return httpx.Response(200, json={"orderId": 55501, "status": "NEW", "executedQty": "0"})
        return httpx.Response(404, json={})

    settings = _make_settings(tmp_path, allow_trading=True)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)

        # 1. Rejects inverted partial_take_profit relative to entry or final TP
        with pytest.raises(PlanValidationError):
            planner.create_plan(
                action="futures_bracket",
                market="FUTURES",
                symbol="SOLUSDT",
                params={
                    "entry": {"side": "SELL", "type": "LIMIT", "quantity": 4.33, "price": 57.6},
                    "stop_loss": {"stopPrice": 58.15},
                    "take_profit": {"stopPrice": 56.05},
                    "partial_take_profit": {"stopPrice": 55.80, "ratio": 0.5},
                },
            )

        # 2. Valid futures_bracket builds 50% TAKE_PROFIT_MARKET floored to stepSize 0.01
        plan = planner.create_plan(
            action="futures_bracket",
            market="FUTURES",
            symbol="SOLUSDT",
            params={
                "entry": {"side": "SELL", "type": "LIMIT", "quantity": 4.33, "price": 57.6},
                "stop_loss": {"stopPrice": 58.15},
                "take_profit": {"stopPrice": 56.05},
                "partial_take_profit": {"stopPrice": 56.92, "ratio": 0.5},
                "expire_hours": 3.0,
            },
        )
        ptp = plan.params["partial_take_profit"]
        assert ptp["type"] == "TAKE_PROFIT_MARKET"
        assert ptp["positionSide"] == "SHORT"
        assert "reduceOnly" not in ptp
        assert ptp["quantity"] == pytest.approx(2.16)
        assert ptp["stopPrice"] == pytest.approx(56.92)

        exec_plan = planner.execute_plan(plan.plan_id, user_approval="测试两段止盈")
        assert exec_plan.exchange_response["guard_params"]["partial_tp"] == pytest.approx(56.92)

        # 3. guard_limit_order_sl_tp attaches all 3 Algo orders on fill (SL, TP2 closePosition, TP1 partial qty)
        res = planner.guard_limit_order_sl_tp(
            symbol="SOLUSDT",
            order_id=55501,
            side="SELL",
            stop_loss=58.15,
            take_profit=56.05,
            partial_tp=56.92,
            partial_tp_ratio=0.5,
            user_approval="测试成交后自动挂三单(SL+TP1+TP2)",
            poll_seconds=0.01,
            max_hours=0.05,
        )
        assert res["status"] == "ATTACHED"
        assert len(algo_posts) == 3
        assert algo_posts[0]["type"] == "STOP_MARKET" and algo_posts[0]["triggerPrice"] == "58.15"
        assert algo_posts[1]["type"] == "TAKE_PROFIT_MARKET" and algo_posts[1]["triggerPrice"] == "56.05"
        assert algo_posts[1]["closePosition"] == "true"
        assert algo_posts[2]["type"] == "TAKE_PROFIT_MARKET" and algo_posts[2]["triggerPrice"] == "56.92"
        assert algo_posts[2]["quantity"] == "2.16"
        assert algo_posts[2]["positionSide"] == "SHORT"


def test_futures_bracket_auto_sets_default_leverage_and_fallbacks_on_4028(tmp_path: Path) -> None:
    leverage_calls: list[int] = []
    state = {"reject_50": False}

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
                                "symbol": "BNBUSDT",
                                "filters": [
                                    {"filterType": "LOT_SIZE", "stepSize": "0.01", "minQty": "0.01"},
                                    {"filterType": "MIN_NOTIONAL", "notional": "5.0"},
                                ],
                            }
                        ]
                    },
                )
            return httpx.Response(200, json={})
        if request.method == "POST" and path == "/fapi/v1/leverage":
            lev = int(request.url.params["leverage"])
            leverage_calls.append(lev)
            if state["reject_50"] and lev > 20:
                return httpx.Response(400, json={"code": -4028, "msg": "Leverage 50 is not valid"})
            return httpx.Response(200, json={"symbol": "BNBUSDT", "leverage": lev})
        if request.method == "POST" and path == "/fapi/v1/order":
            return httpx.Response(
                200,
                json={"orderId": 77701, "status": "NEW", "executedQty": "0"},
            )
        return httpx.Response(404, json={})

    settings = _make_settings(
        tmp_path,
        allow_trading=True,
        max_futures_leverage=50,
        default_futures_leverage=50,
    )
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)

        # 1. Default 50x leverage is attached to bracket plan and synced before entry order
        plan1 = planner.create_plan(
            action="futures_bracket",
            market="FUTURES",
            symbol="BNBUSDT",
            params={
                "entry": {"side": "SELL", "type": "LIMIT", "quantity": 0.41, "price": 448.63, "timeInForce": "GTX"},
                "stop_loss": {"stopPrice": 453.87},
                "take_profit": {"stopPrice": 437.43},
            },
        )
        assert plan1.params["leverage"] == 50
        assert any("50x" in note for note in plan1.risk_notes)

        exec1 = planner.execute_plan(plan1.plan_id, user_approval="测试自动设50x杠杆")
        assert leverage_calls == [50]
        assert exec1.exchange_response["leverage_set"]["leverage"] == 50

        # 2. If exchange rejects 50x with -4028, automatically falls back to 20x with a warning
        leverage_calls.clear()
        state["reject_50"] = True
        plan2 = planner.create_plan(
            action="futures_bracket",
            market="FUTURES",
            symbol="BNBUSDT",
            params={
                "entry": {"side": "SELL", "type": "LIMIT", "quantity": 0.41, "price": 448.63, "timeInForce": "GTX"},
                "stop_loss": {"stopPrice": 453.87},
                "take_profit": {"stopPrice": 437.43},
            },
        )
        exec2 = planner.execute_plan(plan2.plan_id, user_approval="测试不支持50x自动降档20x")
        assert leverage_calls == [50, 20]
        assert exec2.exchange_response["leverage_set"]["leverage"] == 20
        assert any("-4028" in w and "20x" in w for w in exec2.exchange_response["warnings"])


def test_move_sl_handles_4130_with_zero_naked_window_bridge(tmp_path: Path) -> None:
    events: list[str] = []
    open_algos: set[int] = {9001}

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path.endswith("positionRisk"):
                return httpx.Response(
                    200,
                    json=[
                        {
                            "symbol": "LTCUSDT",
                            "positionAmt": "-2.924",
                            "entryPrice": "39.53",
                            "markPrice": "39.17",
                            "positionSide": "SHORT",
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
                                ],
                            }
                        ]
                    },
                )
            if path == "/fapi/v1/openOrders":
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/openAlgoOrders":
                return httpx.Response(
                    200,
                    json=[
                        {
                            "algoId": 9001,
                            "orderType": "STOP_MARKET",
                            "side": "BUY",
                            "positionSide": "SHORT",
                            "closePosition": True,
                        }
                    ],
                )
            return httpx.Response(200, json={})

        if request.method == "POST" and path == "/fapi/v1/algoOrder":
            params = request.url.params
            is_close = str(params.get("closePosition", "")).lower() == "true"
            if is_close:
                if 9001 in open_algos:
                    events.append("POST_CLOSE_4130")
                    return httpx.Response(
                        400,
                        json={
                            "code": -4130,
                            "msg": "An open stop or take profit order with GTE and closePosition in the direction is existing.",
                        },
                    )
                open_algos.add(9003)
                events.append("POST_FINAL_CLOSE")
                return httpx.Response(200, json={"algoId": 9003, "algoStatus": "NEW"})
            assert float(params["quantity"]) == 2.924
            open_algos.add(9002)
            events.append("POST_BRIDGE")
            return httpx.Response(200, json={"algoId": 9002, "algoStatus": "NEW"})

        if request.method == "DELETE" and path == "/fapi/v1/algoOrder":
            aid = int(request.url.params["algoId"])
            open_algos.discard(aid)
            events.append(f"DELETE_{aid}")
            return httpx.Response(200, json={"algoId": aid, "code": "200", "msg": "success"})

        return httpx.Response(404, json={})

    settings = _make_settings(tmp_path, allow_trading=True)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        plan = planner.create_plan(
            action="move_futures_stop_loss",
            market="FUTURES",
            symbol="LTCUSDT",
            params={"stopPrice": 39.88},
        )
        exec_res = planner.execute_plan(plan.plan_id, user_approval="测试-4130零裸奔桥接移损")
        assert events == ["POST_CLOSE_4130", "POST_BRIDGE", "DELETE_9001", "POST_FINAL_CLOSE", "DELETE_9002"]
        assert open_algos == {9003}
        assert exec_res.exchange_response["new_stop_loss"]["algoId"] == 9003
        assert exec_res.exchange_response["cancelled_algo_ids"] == [9001]
        assert exec_res.exchange_response["warnings"] == []


def test_trailing_stop_market_maps_activate_price_and_hedge_risk_reducing(tmp_path: Path) -> None:
    posted_params: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST" and request.url.path == "/fapi/v1/algoOrder":
            posted_params.append(dict(request.url.params))
            return httpx.Response(200, json={"algoId": 777888, "algoStatus": "NEW"})
        return httpx.Response(404, json={})

    # Even with very small max_single_order_usdt=10, hedge closing TRAILING_STOP_MARKET must pass as risk-reducing
    settings = _make_settings(tmp_path, allow_trading=True)
    settings.max_single_order_usdt = 10.0
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        plan = planner.create_plan(
            action="futures_order",
            market="FUTURES",
            symbol="SOLUSDT",
            params={
                "side": "BUY",
                "type": "TRAILING_STOP_MARKET",
                "quantity": 2.02,
                "positionSide": "SHORT",
                "activationPrice": 54.62,
                "callbackRate": 1.2,
                "reduceOnly": True,
            },
        )
        assert "减仓/撤单操作，已放行风险缩减指令。" in plan.risk_notes
        assert "reduceOnly" not in plan.params
        assert plan.params["activatePrice"] == 54.62

        exec_res = planner.execute_plan(plan.plan_id, user_approval="测试挂出SOL云端跟踪保本单")
        assert exec_res.status == "EXECUTED"
        assert len(posted_params) == 1
        p = posted_params[0]
        assert p["type"] == "TRAILING_STOP_MARKET"
        assert p["activatePrice"] == "54.62"
        assert "activationPrice" not in p
        assert p["callbackRate"] == "1.2"
        assert p["positionSide"] == "SHORT"
        assert "reduceOnly" not in p


def test_guard_position_breakeven_triggers_on_1m_spike_and_cleans_orphans_on_close(tmp_path: Path) -> None:
    state = {"poll": 0, "sl_px": "56.08", "sl_algo_id": 9101, "pos_queries": []}
    events: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v2/positionRisk":
                state["pos_queries"].append(request.url.params.get("symbol"))
                state["poll"] += 1
                # Poll 1: initial lookup; Poll 2: loop check; Poll 3: _prepare_move_sl_params;
                # Poll 4: position closed (0) -> should clean remaining TP & trailing orphans
                if state["poll"] <= 3:
                    return httpx.Response(
                        200,
                        json=[
                            {
                                "symbol": "SOLUSDT",
                                "positionAmt": "-2.02",
                                "entryPrice": "55.35",
                                "markPrice": "54.85",
                                "positionSide": "SHORT",
                            }
                        ],
                    )
                return httpx.Response(
                    200,
                    json=[{"symbol": "SOLUSDT", "positionAmt": "0", "positionSide": "SHORT"}],
                )
            if path == "/fapi/v1/klines":
                return httpx.Response(
                    200,
                    json=[
                        [1700000000000, "55.10", "55.15", "54.90", "54.95", "100"],
                        [1700000060000, "54.95", "55.00", "54.55", "54.85", "150"],
                    ],
                )
            if path == "/fapi/v1/exchangeInfo":
                return httpx.Response(
                    200,
                    json={
                        "symbols": [
                            {
                                "symbol": "SOLUSDT",
                                "filters": [
                                    {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                                    {"filterType": "LOT_SIZE", "stepSize": "0.01", "minQty": "0.01"},
                                ],
                            }
                        ]
                    },
                )
            if path == "/fapi/v1/openOrders":
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/openAlgoOrders":
                orders = [
                    {
                        "algoId": 9102,
                        "orderType": "TAKE_PROFIT_MARKET",
                        "side": "BUY",
                        "positionSide": "SHORT",
                        "closePosition": True,
                        "triggerPrice": "53.26",
                    },
                    {
                        "algoId": 9103,
                        "orderType": "TRAILING_STOP_MARKET",
                        "side": "BUY",
                        "positionSide": "SHORT",
                        "activatePrice": "54.62",
                    },
                ]
                if state["sl_algo_id"] is not None:
                    orders.append(
                        {
                            "algoId": state["sl_algo_id"],
                            "orderType": "STOP_MARKET",
                            "side": "BUY",
                            "positionSide": "SHORT",
                            "closePosition": True,
                            "triggerPrice": state["sl_px"],
                        }
                    )
                return httpx.Response(200, json=orders)
            return httpx.Response(200, json={})

        if request.method == "POST" and path == "/fapi/v1/algoOrder":
            params = request.url.params
            if state["sl_algo_id"] == 9101 and str(params.get("closePosition", "")).lower() == "true":
                return httpx.Response(
                    400,
                    json={"code": -4130, "msg": "existing closePosition SL"},
                )
            if str(params.get("closePosition", "")).lower() == "true":
                state["sl_px"] = str(params["triggerPrice"])
                state["sl_algo_id"] = 9105
                events.append(f"MOVED_SL_{state['sl_px']}")
                return httpx.Response(200, json={"algoId": 9105, "algoStatus": "NEW"})
            return httpx.Response(200, json={"algoId": 9104, "algoStatus": "NEW"})

        if request.method == "DELETE" and path == "/fapi/v1/algoOrder":
            aid = int(request.url.params["algoId"])
            if aid == state["sl_algo_id"]:
                state["sl_algo_id"] = None
            events.append(f"DEL_{aid}")
            return httpx.Response(200, json={"algoId": aid, "code": "200", "msg": "success"})

        return httpx.Response(404, json={})

    settings = _make_settings(tmp_path, allow_trading=True)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        res = planner.guard_position_breakeven(
            symbol="SOLUSDT",
            user_approval="测试1m尖峰推保本及平仓清孤儿单",
            be_trigger=54.62,
            be_sl=55.28,
            position_side="SHORT",
            poll_seconds=0.01,
            max_hours=0.05,
        )
        assert res["status"] == "POSITION_CLOSED"
        assert res["be_done"] is True
        assert state["pos_queries"] and all(q == "SOLUSDT" for q in state["pos_queries"])
        assert "DEL_9101" in events
        assert "MOVED_SL_55.28" in events
        assert sorted(res["orphans_cleaned"]["cleaned_algo"]) == [9102, 9103, 9105]


def test_guard_be_partial_tp_moves_to_be_only_and_waits_for_lock_trigger(tmp_path: Path) -> None:
    state = {"pos_poll": 0, "prem_poll": 0, "algo_seq": 9204, "sl_px": "39.95", "sl_algo_id": 9201}
    events: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v2/positionRisk":
                assert request.url.params.get("symbol") == "LTCUSDT"
                state["pos_poll"] += 1
                # Poll 1-2: init & poll_idx=1 -> full qty -2.924 at 38.80 (prelaunch kline ignored)
                # Poll 3-4: poll_idx=3 -> partial TP filled (-1.462) at 38.55 (> 38.40 lock_trigger):
                #   MUST move to Stage-1 BE (39.45) ONLY, NOT jump to Stage-2 (38.95)!
                # Poll 5-6: poll_idx=4 -> mark drops to 38.35 (<= 38.40 lock_trigger):
                #   NOW triggers Stage-2 LOCK_PROFIT (38.95)!
                # Poll 7+: position closed (0)
                if state["pos_poll"] <= 2:
                    return httpx.Response(
                        200,
                        json=[
                            {
                                "symbol": "LTCUSDT",
                                "positionAmt": "-2.924",
                                "entryPrice": "39.53",
                                "markPrice": "38.80",
                                "positionSide": "SHORT",
                            }
                        ],
                    )
                if state["pos_poll"] <= 4:
                    return httpx.Response(
                        200,
                        json=[
                            {
                                "symbol": "LTCUSDT",
                                "positionAmt": "-1.462",
                                "entryPrice": "39.53",
                                "markPrice": "38.55",
                                "positionSide": "SHORT",
                            }
                        ],
                    )
                if state["pos_poll"] <= 6:
                    return httpx.Response(
                        200,
                        json=[
                            {
                                "symbol": "LTCUSDT",
                                "positionAmt": "-1.462",
                                "entryPrice": "39.53",
                                "markPrice": "38.35",
                                "positionSide": "SHORT",
                            }
                        ],
                    )
                return httpx.Response(
                    200,
                    json=[{"symbol": "LTCUSDT", "positionAmt": "0", "positionSide": "SHORT"}],
                )
            if path == "/fapi/v1/premiumIndex":
                state["prem_poll"] += 1
                if state["prem_poll"] <= 2:
                    px = "38.80"
                elif state["prem_poll"] == 3:
                    px = "38.55"
                else:
                    px = "38.35"
                return httpx.Response(200, json={"symbol": "LTCUSDT", "markPrice": px})
            if path == "/fapi/v1/klines":
                # 12-element Binance kline closed long before guard-be launched (close_time < started_at_ms),
                # with low=38.20 that MUST be ignored so Stage 2 does not false-trigger before partial TP.
                return httpx.Response(
                    200,
                    json=[
                        [
                            1700000000000,
                            "38.90",
                            "39.00",
                            "38.20",
                            "38.80",
                            "100",
                            1700000059999,
                            "3880",
                            50,
                            "50",
                            "1940",
                            "0",
                        ]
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
                                ],
                            }
                        ]
                    },
                )
            if path == "/fapi/v1/openOrders":
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/openAlgoOrders":
                orders = [
                    {
                        "algoId": 9202,
                        "orderType": "TAKE_PROFIT_MARKET",
                        "side": "BUY",
                        "positionSide": "SHORT",
                        "closePosition": True,
                        "triggerPrice": "37.42",
                    }
                ]
                if state["sl_algo_id"] is not None:
                    orders.append(
                        {
                            "algoId": state["sl_algo_id"],
                            "orderType": "STOP_MARKET",
                            "side": "BUY",
                            "positionSide": "SHORT",
                            "closePosition": True,
                            "triggerPrice": state["sl_px"],
                        }
                    )
                return httpx.Response(200, json=orders)
            return httpx.Response(200, json={})

        if request.method == "POST" and path == "/fapi/v1/algoOrder":
            params = request.url.params
            state["algo_seq"] += 1
            new_id = state["algo_seq"]
            state["sl_px"] = str(params["triggerPrice"])
            state["sl_algo_id"] = new_id
            events.append(f"MOVED_SL_{state['sl_px']}@poll{state['pos_poll']}")
            return httpx.Response(200, json={"algoId": new_id, "algoStatus": "NEW"})

        if request.method == "DELETE" and path == "/fapi/v1/algoOrder":
            aid = int(request.url.params["algoId"])
            if aid == state["sl_algo_id"]:
                state["sl_algo_id"] = None
            events.append(f"DEL_{aid}")
            return httpx.Response(200, json={"algoId": aid, "code": "200", "msg": "success"})

        return httpx.Response(404, json={})

    settings = _make_settings(tmp_path, allow_trading=True)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        res = planner.guard_position_breakeven(
            symbol="LTCUSDT",
            user_approval="测试半仓止盈仅推一段保本并等待二段触发价再锁盈",
            be_trigger=38.50,
            be_sl=39.45,
            lock_trigger=38.40,
            lock_sl=38.95,
            position_side="SHORT",
            poll_seconds=0.01,
            max_hours=0.05,
            partial_filled_qty_threshold=2.0,
        )
        assert res["status"] == "POSITION_CLOSED"
        assert res["be_done"] is True
        assert res["lock_done"] is True
        assert events == [
            "MOVED_SL_39.45@poll4",
            "DEL_9201",
            "MOVED_SL_38.95@poll6",
            "DEL_9205",
            "DEL_9202",
            "DEL_9206",
        ]


def test_protect_position_fast_arms_sl_first_then_parallel_tp_trailing_and_caches_rules(
    tmp_path: Path,
) -> None:
    import threading

    lock = threading.Lock()
    state = {"exchange_info_calls": 0, "algo_seq": 7000}
    posted_orders: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if request.method == "GET":
            if path == "/fapi/v2/positionRisk":
                sym = request.url.params.get("symbol")
                if sym == "INITUSDT":
                    return httpx.Response(
                        200,
                        json=[
                            {
                                "symbol": "INITUSDT",
                                "positionAmt": "-603.0",
                                "entryPrice": "0.14738",
                                "markPrice": "0.14732",
                                "positionSide": "SHORT",
                            }
                        ],
                    )
                if sym == "BTCUSDT":
                    return httpx.Response(
                        200,
                        json=[
                            {
                                "symbol": "BTCUSDT",
                                "positionAmt": "-0.002",
                                "entryPrice": "45198.7",
                                "markPrice": "45250.0",
                                "positionSide": "SHORT",
                            }
                        ],
                    )
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/exchangeInfo":
                with lock:
                    state["exchange_info_calls"] += 1
                return httpx.Response(
                    200,
                    json={
                        "symbols": [
                            {
                                "symbol": "INITUSDT",
                                "filters": [
                                    {"filterType": "PRICE_FILTER", "tickSize": "0.00001"},
                                    {"filterType": "LOT_SIZE", "stepSize": "1.0", "minQty": "1.0"},
                                    {"filterType": "MIN_NOTIONAL", "notional": "5.0"},
                                ],
                            },
                            {
                                "symbol": "BTCUSDT",
                                "filters": [
                                    {"filterType": "PRICE_FILTER", "tickSize": "0.1"},
                                    {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                                    {"filterType": "MIN_NOTIONAL", "notional": "50.0"},
                                ],
                            },
                        ]
                    },
                )
            return httpx.Response(200, json={})

        if request.method == "POST" and path == "/fapi/v1/algoOrder":
            params = {k: str(v) for k, v in request.url.params.items()}
            with lock:
                state["algo_seq"] += 1
                aid = state["algo_seq"]
                posted_orders.append(params)
            return httpx.Response(200, json={"algoId": aid, "algoStatus": "NEW"})

        return httpx.Response(404, json={})

    settings = _make_settings(tmp_path, allow_trading=True)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        res = planner.protect_position(
            symbol="INITUSDT",
            stop_loss=0.15125,
            user_approval="测试单进程极速补齐INIT保护",
            tp1=0.13925,
            tp2=0.13145,
            trail_activate=0.13925,
            trail_cb=2.4,
            position_side="SHORT",
        )
        assert res["status"] == "PROTECTED"
        assert res["warnings"] == []
        assert state["exchange_info_calls"] == 1
        assert set(res["orders"].keys()) == {"hard_sl", "tp2", "tp1", "trail_1", "trail_2"}

        # Hard SL MUST be posted strictly first
        assert posted_orders[0]["type"] == "STOP_MARKET"
        assert posted_orders[0]["closePosition"] == "true"
        assert posted_orders[0]["triggerPrice"] == "0.15125"

        trailing_posts = [o for o in posted_orders if o["type"] == "TRAILING_STOP_MARKET"]
        assert len(trailing_posts) == 2
        # 603 - 301(TP1) = 302 remaining tail, split 151 + 151 so total exit == 100% (never 150%)
        assert sorted(float(o["quantity"]) for o in trailing_posts) == [151.0, 151.0]
        assert sorted(o["callbackRate"] for o in trailing_posts) == ["2.4", "3.2"]
        for o in trailing_posts:
            assert o["activatePrice"] == "0.13925"
            assert o["positionSide"] == "SHORT"
            assert "reduceOnly" not in o

        # Verify 6h disk cache works even on a brand-new ActionPlanner instance (0 extra exchangeInfo calls)
        planner2 = ActionPlanner(client, settings)
        assert planner2._lookup_futures_symbol_rules("INITUSDT") == (0.00001, 1.0, 1.0, 5.0)
        assert state["exchange_info_calls"] == 1

        # Verify minNotional fallback on BTC 0.002 (half 0.001 * 44185 < 50.0 -> trail_full, TP1 skipped)
        posted_orders.clear()
        res_btc = planner2.protect_position(
            symbol="BTCUSDT",
            stop_loss=45895.0,
            user_approval="测试BTC最小名义金额降级为整仓追踪",
            tp1=44185.0,
            tp2=43785.0,
            trail_activate=44185.0,
            trail_cb=1.4,
            position_side="SHORT",
        )
        assert state["exchange_info_calls"] == 1
        assert set(res_btc["orders"].keys()) == {"hard_sl", "tp2", "trail_full"}
        assert len(res_btc["warnings"]) == 1
        trail_btc = [o for o in posted_orders if o["type"] == "TRAILING_STOP_MARKET"]
        assert len(trail_btc) == 1
        assert trail_btc[0]["quantity"] == "0.002"


def test_compute_autonomous_tier_limits() -> None:
    from binance_assistant.planner import compute_autonomous_tier_limits

    assert compute_autonomous_tier_limits(16.2) == {
        "tier": "spark_lt_20u",
        "risk_pct": 15.0,
        "daily_fuse_pct": 30.0,
        "portfolio_risk_pct": None,
        "core_risk_pct": None,
        "total_with_core_pct": None,
        "max_positions": 2,
        "max_risk_usdt": 2.0,
        "daily_loss_limit_usdt": 4.0,
    }
    assert compute_autonomous_tier_limits(50.0) == {
        "tier": "growth_20_80u",
        "risk_pct": 8.0,
        "daily_fuse_pct": 15.0,
        "portfolio_risk_pct": None,
        "core_risk_pct": None,
        "total_with_core_pct": None,
        "max_positions": 2,
        "max_risk_usdt": 4.0,
        "daily_loss_limit_usdt": 7.5,
    }
    assert compute_autonomous_tier_limits(100.0) == {
        "tier": "accel_80_300u",
        "risk_pct": 8.5,
        "daily_fuse_pct": 15.0,
        "portfolio_risk_pct": 13.0,
        "core_risk_pct": 5.0,
        "gold_risk_pct": 7.0,
        "total_with_core_pct": 25.0,
        "max_positions": 3,
        "max_risk_usdt": 8.5,
        "daily_loss_limit_usdt": 15.0,
    }
    assert compute_autonomous_tier_limits(400.0) == {
        "tier": "compound_300_800u",
        "risk_pct": 5.5,
        "daily_fuse_pct": 10.0,
        "portfolio_risk_pct": 9.0,
        "core_risk_pct": 5.0,
        "total_with_core_pct": 12.0,
        "max_positions": 3,
        "max_risk_usdt": 22.0,
        "daily_loss_limit_usdt": 40.0,
    }
    assert compute_autonomous_tier_limits(1000.0) == {
        "tier": "preserve_ge_800u",
        "risk_pct": 4.0,
        "daily_fuse_pct": 8.0,
        "portfolio_risk_pct": 7.0,
        "core_risk_pct": 4.0,
        "total_with_core_pct": 10.0,
        "max_positions": 3,
        "max_risk_usdt": 40.0,
        "daily_loss_limit_usdt": 80.0,
    }


def test_guard_limit_order_waits_for_full_fill_and_no_dup_sl(tmp_path: Path) -> None:
    state = {"pos_poll": 0, "open_poll": 0}
    algo_posts: list[dict[str, str]] = []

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
                                "symbol": "ANTUSDT",
                                "filters": [
                                    {"filterType": "PRICE_FILTER", "tickSize": "0.01"},
                                    {"filterType": "LOT_SIZE", "stepSize": "0.01", "minQty": "0.01"},
                                    {"filterType": "MIN_NOTIONAL", "notional": "5.0"},
                                ],
                            }
                        ]
                    },
                )
            if path == "/fapi/v2/positionRisk":
                state["pos_poll"] += 1
                if state["pos_poll"] == 1:
                    return httpx.Response(200, json=[{"symbol": "ANTUSDT", "positionSide": "LONG", "positionAmt": "0.03", "entryPrice": "154.34"}])
                return httpx.Response(200, json=[{"symbol": "ANTUSDT", "positionSide": "LONG", "positionAmt": "0.35", "entryPrice": "154.34"}])
            if path == "/fapi/v1/openOrders":
                state["open_poll"] += 1
                if state["open_poll"] == 1:
                    return httpx.Response(200, json=[{"symbol": "ANTUSDT", "orderId": 925916179}])
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/openAlgoOrders":
                return httpx.Response(200, json=[])
            return httpx.Response(200, json={})
        if request.method == "POST" and path == "/fapi/v1/algoOrder":
            algo_posts.append(dict(request.url.params))
            return httpx.Response(200, json={"algoId": len(algo_posts) * 100, "algoStatus": "NEW"})
        return httpx.Response(404, json={})

    settings = _make_settings(tmp_path, allow_trading=True)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        res = planner.guard_limit_order_sl_tp(
            symbol="ANTUSDT",
            order_id=925916179,
            side="BUY",
            stop_loss=149.85,
            take_profit=169.85,
            partial_tp=159.15,
            partial_tp_ratio=0.25,
            trail_activate=159.15,
            trail_cb=2.1,
            trail_cb2=2.9,
            user_approval="测试ANT部分成交先挂硬损、等满仓0.35再挂TP1和双追踪",
            poll_seconds=0.01,
            max_hours=0.05,
        )
        assert res["status"] == "ATTACHED"
        sls = [o for o in algo_posts if o["type"] == "STOP_MARKET"]
        assert len(sls) == 1
        tp1 = [o for o in algo_posts if o["type"] == "TAKE_PROFIT_MARKET" and o.get("closePosition") != "true"]
        trails = [o for o in algo_posts if o["type"] == "TRAILING_STOP_MARKET"]
        assert len(tp1) == 1 and float(tp1[0]["quantity"]) == 0.08
        assert len(trails) == 2
        assert round(float(tp1[0]["quantity"]) + sum(float(t["quantity"]) for t in trails), 4) == 0.35


def test_guard_limit_order_ignores_preexisting_position_while_unfilled(tmp_path: Path) -> None:
    state = {"open_poll": 0}
    algo_posts: list[dict[str, str]] = []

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
                                "symbol": "BTCUSDT",
                                "filters": [
                                    {"filterType": "PRICE_FILTER", "tickSize": "0.1"},
                                    {"filterType": "LOT_SIZE", "stepSize": "0.001", "minQty": "0.001"},
                                    {"filterType": "MIN_NOTIONAL", "notional": "100.0"},
                                ],
                            }
                        ]
                    },
                )
            if path == "/fapi/v2/positionRisk":
                # Pre-existing 0.002 SHORT position exists while new re-entry order is still NEW/0 filled!
                qty = "-0.002" if state["open_poll"] < 3 else "-0.004"
                return httpx.Response(
                    200,
                    json=[{"symbol": "BTCUSDT", "positionSide": "SHORT", "positionAmt": qty, "entryPrice": "45980.0"}],
                )
            if path == "/fapi/v1/openOrders":
                state["open_poll"] += 1
                if state["open_poll"] < 3:
                    return httpx.Response(
                        200,
                        json=[{"symbol": "BTCUSDT", "orderId": 999001, "status": "NEW", "executedQty": "0.000"}],
                    )
                return httpx.Response(200, json=[])
            if path == "/fapi/v1/openAlgoOrders":
                return httpx.Response(200, json=[])
            return httpx.Response(200, json={})
        if request.method == "POST" and path == "/fapi/v1/algoOrder":
            algo_posts.append(dict(request.url.params))
            return httpx.Response(200, json={"algoId": len(algo_posts) * 100, "algoStatus": "NEW"})
        return httpx.Response(404, json={})

    settings = _make_settings(tmp_path, allow_trading=True)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        res = planner.guard_limit_order_sl_tp(
            symbol="BTCUSDT",
            order_id=999001,
            side="SELL",
            stop_loss=46780.0,
            take_profit=43850.0,
            user_approval="测试同向已有老仓时未成交二次接针单不误判提前退出",
            poll_seconds=0.01,
            max_hours=0.05,
        )
        assert res["status"] == "ATTACHED"
        assert state["open_poll"] >= 3
        sls = [o for o in algo_posts if o["type"] == "STOP_MARKET"]
        assert len(sls) == 1
        assert float(sls[0]["triggerPrice"]) == 46780.0


def test_partial_tp_auto_bumps_to_min_notional_within_cap_and_conserves_qty(tmp_path: Path) -> None:
    algo_posts: list[dict[str, str]] = []
    state = {"pos_qty": "243.2"}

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
                                "symbol": "STRKUSDT",
                                "filters": [
                                    {"filterType": "PRICE_FILTER", "tickSize": "0.00001"},
                                    {"filterType": "LOT_SIZE", "stepSize": "0.1", "minQty": "0.1"},
                                    {"filterType": "MIN_NOTIONAL", "notional": "5.0"},
                                ],
                            }
                        ]
                    },
                )
            if path == "/fapi/v2/positionRisk":
                return httpx.Response(
                    200,
                    json=[
                        {
                            "symbol": "STRKUSDT",
                            "positionSide": "LONG",
                            "positionAmt": state["pos_qty"],
                            "entryPrice": "0.05012",
                            "markPrice": "0.05050",
                        }
                    ],
                )
            if path in {"/fapi/v1/openOrders", "/fapi/v1/openAlgoOrders"}:
                return httpx.Response(200, json=[])
            return httpx.Response(200, json={})
        if request.method == "POST" and path == "/fapi/v1/algoOrder":
            algo_posts.append(dict(request.url.params))
            return httpx.Response(200, json={"algoId": len(algo_posts) * 10, "algoStatus": "NEW"})
        return httpx.Response(404, json={})

    settings = _make_settings(tmp_path, allow_trading=True)
    with BinanceClient(settings, transport=httpx.MockTransport(handler)) as client:
        planner = ActionPlanner(client, settings)
        # Case 1: 243.2 * 0.30 = 72.9 -> 72.9 * 0.05982 = 4.36U < 5U; auto-bumps to 84.5 (34.7%, 5.05U)
        res = planner.protect_position(
            symbol="STRKUSDT",
            stop_loss=0.04688,
            user_approval="测试STRK小仓TP1自动上调至5U门槛且守恒",
            tp1=0.05982,
            tp1_ratio=0.30,
            tp2=0.06800,
            trail_activate=0.05982,
            trail_cb=2.2,
            trail_cb2=3.0,
            position_side="LONG",
        )
        assert res["status"] == "PROTECTED"
        assert "tp1" in res["orders"]
        assert any("已自动上调" in w for w in res["warnings"])
        tp1_posts = [o for o in algo_posts if o["type"] == "TAKE_PROFIT_MARKET" and o.get("closePosition") != "true"]
        trail_posts = [o for o in algo_posts if o["type"] == "TRAILING_STOP_MARKET"]
        assert len(tp1_posts) == 1
        tp1_q = float(tp1_posts[0]["quantity"])
        assert tp1_q == pytest.approx(84.5)
        assert tp1_q * 0.05982 >= 5.0
        assert round(tp1_q + sum(float(t["quantity"]) for t in trail_posts), 4) == 243.2

        # Case 2: Tiny 100 STRK (~5.98U total) cannot satisfy both TP1 >= 5U and remainder >= 5U -> skips cleanly
        algo_posts.clear()
        state["pos_qty"] = "100.0"
        res_tiny = planner.protect_position(
            symbol="STRKUSDT",
            stop_loss=0.04688,
            user_approval="测试超小仓余仓不足5U时跳过TP1",
            tp1=0.05982,
            tp1_ratio=0.30,
            tp2=0.06800,
            trail_activate=0.05982,
            trail_cb=2.2,
            position_side="LONG",
        )
        assert "tp1" not in res_tiny["orders"]
        assert any("已跳过 TP1" in w for w in res_tiny["warnings"])


def test_annotation_store_prune_expired_respects_live_symbols(tmp_path: Path) -> None:
    from datetime import datetime, timedelta, timezone
    from binance_assistant.annotations import AnnotationStore

    settings = _make_settings(tmp_path)
    store = AnnotationStore(settings)
    store.upsert_annotation(symbol="ANTUSDT", bias="SHORT", title="过期无仓位方案", valid_hours=1.0)
    store.upsert_annotation(symbol="ETHUSDT", bias="LONG", title="过期但仍有持仓", valid_hours=1.0)
    store.upsert_annotation(symbol="BTCUSDT", bias="WAIT", title="未过期观察", valid_hours=8.0)

    future = datetime.now(timezone.utc) + timedelta(hours=2.0)
    pruned = store.prune_expired(now_utc=future, keep_symbols={"ETHUSDT"})
    assert pruned == 1
    active_syms = {a.symbol for a in store.list_annotations(active_only=True)}
    assert active_syms == {"ETHUSDT", "BTCUSDT"}
    hist = store.list_history(symbol="ANTUSDT")
    assert len(hist) == 1 and hist[0].final_status == "EXPIRED"

@pytest.mark.parametrize("pool,cap", [("regular", 13), ("core", 5), ("gold", 7)])
def test_accel_pool_and_global_limits(pool, cap):
    from binance_assistant.planner import check_pool_budget, compute_autonomous_tier_limits, RiskGuardrailError
    tier = compute_autonomous_tier_limits(100)
    live = dict(regular=13, core=5, gold=7)
    live[pool] = 0
    reserved = dict.fromkeys(live, 0.0)
    check_pool_budget(tier, 100, pool, cap, live, reserved, 0)
    with pytest.raises(RiskGuardrailError, match="全账户"):
        check_pool_budget(tier, 100, pool, cap, live, reserved, 0.01)
    reserved[pool] = 0.01
    with pytest.raises(RiskGuardrailError, match=f"{cap}% 上限"):
        check_pool_budget(tier, 100, pool, cap, live, reserved, 0.01)
