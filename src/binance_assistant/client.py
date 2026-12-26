from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import threading
import time
from dataclasses import dataclass
from typing import Any, Literal
from urllib.parse import urlencode

import httpx

from .config import Settings

ALLOWED_POST_READ_PATHS = frozenset({"/sapi/v1/asset/get-funding-asset"})
ALLOWED_APIKEY_PATHS = frozenset({"/fapi/v1/listenKey"})
ALLOWED_TRANSFER_TYPES = frozenset({"MAIN_UMFUTURE", "UMFUTURE_MAIN"})
CONDITIONAL_FUTURES_TYPES = frozenset(
    {"STOP_MARKET", "STOP", "TAKE_PROFIT_MARKET", "TAKE_PROFIT", "TRAILING_STOP_MARKET"}
)
WEIGHT_SOFT_LIMIT = 1200
WEIGHT_CRITICAL_LIMIT = 1800
WEIGHT_TTL_SECONDS = 65.0


class BinanceApiError(RuntimeError):
    """Error returned by Binance REST API or transport."""

    def __init__(
        self,
        status_code: int,
        code: int | None,
        message: str,
        endpoint: str = "",
    ) -> None:
        self.status_code = status_code
        self.code = code
        self.message = message
        self.endpoint = endpoint
        code_part = f" code={code}" if code is not None else ""
        ep_part = f" [{endpoint}]" if endpoint else ""
        super().__init__(f"HTTP {status_code}{code_part}{ep_part}: {message}")


class BinanceGeoBlockError(BinanceApiError):
    """Raised when Binance returns HTTP 451 due to restricted egress IP/region."""


class TradingDisabledError(RuntimeError):
    """Raised when a write operation is attempted while ALLOW_TRADING is false."""


class AuthorizationGateError(RuntimeError):
    """Raised when a write/read security gate is violated."""


@dataclass(frozen=True)
class ApprovalToken:
    """Explicit authorization token constructed only by ActionPlanner after approval."""

    plan_id: str
    payload_sha256: str
    user_approval: str


def _normalize_params(params: dict[str, Any] | None) -> list[tuple[str, str]]:
    if not params:
        return []
    items: list[tuple[str, str]] = []
    for key, val in params.items():
        if val is None:
            continue
        if isinstance(val, bool):
            items.append((str(key), "true" if val else "false"))
        else:
            items.append((str(key), str(val)))
    return items


class BinanceClient:
    """Thin, security-gated REST client for Binance Spot, USD-M Futures, Funding, and Earn."""

    def __init__(
        self,
        settings: Settings,
        transport: httpx.BaseTransport | None = None,
        timeout: float = 15.0,
    ) -> None:
        self.settings = settings
        self.spot_time_offset_ms: int = 0
        self.futures_time_offset_ms: int = 0
        self.last_used_weight: dict[str, str] = {}
        self._weight_lock = threading.Lock()
        self._used_weight_1m: int = 0
        self._used_weight_updated_mono: float = 0.0
        self._timeout = timeout
        self._transport = transport
        self._proxy_lock = threading.Lock()
        self._active_proxy: str | None = (
            (settings.resolve_proxy_url() or None) if transport is None else None
        )
        self._http = self._build_http_client(self._active_proxy)

    def _build_http_client(self, proxy_url: str | None) -> httpx.Client:
        kwargs: dict[str, Any] = {
            "timeout": self._timeout,
            "proxy": proxy_url,
            "transport": self._transport,
            "limits": httpx.Limits(max_keepalive_connections=16, max_connections=32),
            "headers": {"User-Agent": "binance-assistant/0.1.0"},
        }
        if self._transport is None:
            kwargs["trust_env"] = False
        return httpx.Client(**kwargs)

    def _try_failover_proxy(self) -> bool:
        if self._transport is not None or len(self.settings.proxy_urls) <= 1:
            return False
        with self._proxy_lock:
            new_proxy = self.settings.resolve_proxy_url(exclude=self._active_proxy)
            if not new_proxy or new_proxy == self._active_proxy:
                return False
            old_http = self._http
            self._http = self._build_http_client(new_proxy)
            self._active_proxy = new_proxy
            try:
                old_http.close()
            except Exception:
                pass
            return True

    def __enter__(self) -> BinanceClient:
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()

    def close(self) -> None:
        self._http.close()

    def reset_http(self) -> None:
        """Rebuild the underlying httpx.Client to recover from stale keep-alive sockets."""
        with self._proxy_lock:
            old_http = self._http
            self._http = self._build_http_client(self._active_proxy)
            try:
                old_http.close()
            except Exception:
                pass

    def _is_futures_base(self, base_url: str) -> bool:
        return base_url.rstrip("/") == self.settings.effective_futures_base_url.rstrip("/")

    def _current_timestamp_ms(self, base_url: str) -> int:
        offset = self.futures_time_offset_ms if self._is_futures_base(base_url) else self.spot_time_offset_ms
        return int(time.time() * 1000) + offset

    def _sign(self, query_string: str) -> str:
        secret = self.settings.binance_api_secret.strip()
        if not secret:
            raise AuthorizationGateError("未配置 BINANCE_API_SECRET，无法签名私有请求。")
        return hmac.new(
            secret.encode("utf-8"),
            query_string.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()

    @property
    def used_weight_1m(self) -> int:
        """Return latest Binance 1m used-weight reading (auto-expires after 65s)."""
        with self._weight_lock:
            if self._used_weight_1m <= 0:
                return 0
            if (time.monotonic() - self._used_weight_updated_mono) > WEIGHT_TTL_SECONDS:
                self._used_weight_1m = 0
                return 0
            return self._used_weight_1m

    def _record_weight(self, headers: httpx.Headers) -> None:
        parsed_1m: int | None = None
        for header_key in ("x-mbx-used-weight-1m", "x-mbx-used-weight", "x-sapi-used-ip-weight-1m"):
            val = headers.get(header_key)
            if val is not None:
                self.last_used_weight[header_key] = val
                if header_key in ("x-mbx-used-weight-1m", "x-mbx-used-weight") and parsed_1m is None:
                    try:
                        parsed_1m = int(str(val).strip())
                    except (TypeError, ValueError):
                        pass
        if parsed_1m is not None:
            with self._weight_lock:
                self._used_weight_1m = parsed_1m
                self._used_weight_updated_mono = time.monotonic()

    def _parse_error(self, response: httpx.Response, endpoint: str) -> BinanceApiError:
        code: int | None = None
        msg = response.text.strip() or response.reason_phrase
        try:
            payload = response.json()
            if isinstance(payload, dict):
                code = payload.get("code")
                msg = str(payload.get("msg") or msg)
        except Exception:
            pass

        if response.status_code == 451:
            return BinanceGeoBlockError(
                status_code=451,
                code=code,
                message=(
                    f"Binance 返回 HTTP 451 地域限制（{msg}）。"
                    "请在 .env 中配置 BINANCE_PROXY_URL（例如 http://127.0.0.1:PORT）或切换代理出口地区。"
                ),
                endpoint=endpoint,
            )
        return BinanceApiError(
            status_code=response.status_code,
            code=code,
            message=msg,
            endpoint=endpoint,
        )

    def _cooldown_file(self):
        return self.settings.data_dir / "rate_limit_cooldown.json"

    def _get_active_cooldown_ms(self) -> int:
        if self._transport is not None:
            return 0
        now_ms = int(time.time() * 1000)
        p = self._cooldown_file()
        try:
            if p.exists():
                obj = json.loads(p.read_text(encoding="utf-8"))
                until_ms = int(obj.get("banned_until_ms", 0) or 0)
                if until_ms > now_ms:
                    return until_ms
        except Exception:
            pass
        return 0

    def _record_rate_limit_cooldown(self, response: httpx.Response, msg: str) -> None:
        if self._transport is not None:
            return
        now_ms = int(time.time() * 1000)
        until_ms = 0
        m = re.search(r"banned until\s+(\d{12,15})", msg, re.I)
        if m:
            until_ms = int(m.group(1)) + 5_000
        else:
            ra = response.headers.get("Retry-After")
            if ra and ra.isdigit():
                until_ms = now_ms + (int(ra) + 5) * 1000
            else:
                until_ms = now_ms + (60_000 if response.status_code == 418 else 15_000)
        try:
            p = self._cooldown_file()
            p.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = p.with_name(f"{p.name}.tmp.{os.getpid()}.{threading.get_ident()}")
            payload = json.dumps({"banned_until_ms": until_ms, "status": response.status_code})
            tmp_path.write_text(payload, encoding="utf-8")
            for attempt in range(3):
                try:
                    os.replace(tmp_path, p)
                    break
                except OSError:
                    if attempt == 2:
                        try:
                            tmp_path.unlink(missing_ok=True)
                        except Exception:
                            pass
                        break
                    time.sleep(0.05)
        except Exception:
            pass

    def _send(
        self,
        base_url: str,
        method: str,
        path: str,
        query_string: str = "",
        headers: dict[str, str] | None = None,
        priority: Literal["low", "normal", "critical"] = "normal",
    ) -> Any:
        cooldown_until = self._get_active_cooldown_ms()
        if cooldown_until > 0:
            rem = max(1, int((cooldown_until - int(time.time() * 1000)) / 1000))
            raise BinanceApiError(
                418,
                -1003,
                f"本地速率熔断退避中（剩余约 {rem}s，暂停向 Binance 发包防升级封禁）",
                endpoint=path,
            )
        cur_weight = self.used_weight_1m
        if cur_weight >= WEIGHT_CRITICAL_LIMIT and priority != "critical":
            raise BinanceApiError(
                429,
                -1003,
                f"本地权重门控保护中 (used_weight_1m={cur_weight}>={WEIGHT_CRITICAL_LIMIT})，仅放行 critical 逃生通道(SL/撤单/平仓/单币风控)",
                endpoint=path,
            )
        if cur_weight >= WEIGHT_SOFT_LIMIT and priority == "low":
            raise BinanceApiError(
                429,
                -1003,
                f"本地权重门控降频中 (used_weight_1m={cur_weight}>={WEIGHT_SOFT_LIMIT})，暂停低优先级扫描请求",
                endpoint=path,
            )
        url = f"{base_url.rstrip('/')}{path}"
        if query_string:
            url = f"{url}?{query_string}"
        try:
            response = self._http.request(method, url, headers=headers)
        except (httpx.ConnectError, httpx.ProxyError) as exc:
            if self._try_failover_proxy():
                try:
                    response = self._http.request(method, url, headers=headers)
                except httpx.HTTPError as retry_exc:
                    raise BinanceApiError(0, None, f"网络请求失败: {retry_exc}", endpoint=path) from retry_exc
            else:
                raise BinanceApiError(0, None, f"网络请求失败: {exc}", endpoint=path) from exc
        except httpx.HTTPError as exc:
            raise BinanceApiError(0, None, f"网络请求失败: {exc}", endpoint=path) from exc

        self._record_weight(response.headers)
        if response.status_code >= 400:
            err = self._parse_error(response, endpoint=path)
            if response.status_code in (418, 429) or err.code == -1003:
                self._record_rate_limit_cooldown(response, err.message)
            raise err
        if not response.text.strip():
            return {}
        return response.json()

    def _request_public(
        self,
        base_url: str,
        method: str,
        path: str,
        params: dict[str, Any] | None = None,
        priority: Literal["low", "normal", "critical"] = "normal",
    ) -> Any:
        query_string = urlencode(_normalize_params(params))
        return self._send(base_url, method.upper(), path, query_string=query_string, priority=priority)

    def _request_apikey_only(
        self,
        base_url: str,
        method: str,
        path: str,
        params: dict[str, Any] | None = None,
        priority: Literal["low", "normal", "critical"] = "critical",
    ) -> Any:
        """Allowlisted API-KEY-only channel (strictly for User Data Stream listenKey lifecycle)."""
        if path not in ALLOWED_APIKEY_PATHS:
            raise AuthorizationGateError(f"API-KEY 通道禁止访问非白名单接口: {method.upper()} {path}")
        api_key = self.settings.binance_api_key.strip()
        if not api_key:
            raise AuthorizationGateError("未配置 BINANCE_API_KEY，无法管理 User Data Stream listenKey。")
        query_string = urlencode(_normalize_params(params))
        headers = {"X-MBX-APIKEY": api_key}
        return self._send(
            base_url,
            method.upper(),
            path,
            query_string=query_string,
            headers=headers,
            priority=priority,
        )

    def _build_signed_query(self, base_url: str, params: dict[str, Any] | None = None) -> tuple[str, dict[str, str]]:
        api_key = self.settings.binance_api_key.strip()
        if not api_key:
            raise AuthorizationGateError("未配置 BINANCE_API_KEY，无法访问私有接口。")
        items = _normalize_params(params)
        has_recv = any(k == "recvWindow" for k, _ in items)
        if not has_recv:
            items.append(("recvWindow", "5000"))
        items.append(("timestamp", str(self._current_timestamp_ms(base_url))))
        raw_qs = urlencode(items)
        signature = self._sign(raw_qs)
        signed_qs = f"{raw_qs}&signature={signature}"
        headers = {"X-MBX-APIKEY": api_key}
        return signed_qs, headers

    def _request_signed_read(
        self,
        base_url: str,
        path: str,
        params: dict[str, Any] | None = None,
        method: str = "GET",
        priority: Literal["low", "normal", "critical"] = "normal",
    ) -> Any:
        method_upper = method.upper()
        if method_upper != "GET" and not (method_upper == "POST" and path in ALLOWED_POST_READ_PATHS):
            raise AuthorizationGateError(
                f"只读通道禁止非 GET 请求: {method_upper} {path}"
            )
        if "withdraw" in path.lower():
            raise AuthorizationGateError(f"禁止访问提现相关接口: {path}")

        signed_qs, headers = self._build_signed_query(base_url, params)
        try:
            return self._send(
                base_url, method_upper, path, query_string=signed_qs, headers=headers, priority=priority
            )
        except BinanceApiError as exc:
            if exc.code == -1021:
                self.sync_time()
                signed_qs, headers = self._build_signed_query(base_url, params)
                return self._send(
                    base_url, method_upper, path, query_string=signed_qs, headers=headers, priority=priority
                )
            raise

    def _request_signed_write(
        self,
        base_url: str,
        method: str,
        path: str,
        params: dict[str, Any] | None,
        approval_token: ApprovalToken,
        priority: Literal["low", "normal", "critical"] = "critical",
    ) -> Any:
        if not self.settings.allow_trading:
            raise TradingDisabledError(
                "ALLOW_TRADING=false，当前处于只读/预演锁定模式，禁止发送任何真实写入请求。"
            )
        if "withdraw" in path.lower():
            raise AuthorizationGateError(f"系统硬锁禁止提现/出金接口: {path}")
        if not isinstance(approval_token, ApprovalToken):
            raise AuthorizationGateError("缺少有效的 ApprovalToken，拒绝执行写入操作。")
        if (
            not approval_token.plan_id.strip()
            or not approval_token.payload_sha256.strip()
            or not approval_token.user_approval.strip()
        ):
            raise AuthorizationGateError("ApprovalToken 缺少 plan_id、摘要或用户授权记录，拒绝执行。")

        signed_qs, headers = self._build_signed_query(base_url, params)
        try:
            return self._send(
                base_url, method.upper(), path, query_string=signed_qs, headers=headers, priority=priority
            )
        except BinanceApiError as exc:
            if exc.code == -1021:
                self.sync_time()
                signed_qs, headers = self._build_signed_query(base_url, params)
                return self._send(
                    base_url, method.upper(), path, query_string=signed_qs, headers=headers, priority=priority
                )
            raise

    # ------------------------------------------------------------------
    # Public & Time Sync Endpoints
    # ------------------------------------------------------------------

    def ping_spot(self) -> dict[str, Any]:
        return self._request_public(self.settings.effective_spot_base_url, "GET", "/api/v3/ping")

    def ping_futures(self) -> dict[str, Any]:
        return self._request_public(self.settings.effective_futures_base_url, "GET", "/fapi/v1/ping")

    def sync_time(self) -> dict[str, int]:
        spot_res = self._request_public(self.settings.effective_spot_base_url, "GET", "/api/v3/time")
        now_ms = int(time.time() * 1000)
        if isinstance(spot_res, dict) and "serverTime" in spot_res:
            self.spot_time_offset_ms = int(spot_res["serverTime"]) - now_ms

        try:
            fut_res = self._request_public(self.settings.effective_futures_base_url, "GET", "/fapi/v1/time")
            now_ms_fut = int(time.time() * 1000)
            if isinstance(fut_res, dict) and "serverTime" in fut_res:
                self.futures_time_offset_ms = int(fut_res["serverTime"]) - now_ms_fut
        except BinanceApiError:
            pass
        return {
            "spot_time_offset_ms": self.spot_time_offset_ms,
            "futures_time_offset_ms": self.futures_time_offset_ms,
        }

    def get_spot_prices(self) -> list[dict[str, Any]]:
        return self._request_public(self.settings.effective_spot_base_url, "GET", "/api/v3/ticker/price")

    def get_spot_ticker_24hr(self, symbol: str) -> dict[str, Any]:
        return self._request_public(
            self.settings.effective_spot_base_url,
            "GET",
            "/api/v3/ticker/24hr",
            {"symbol": symbol.upper()},
        )

    def get_spot_klines(self, symbol: str, interval: str, limit: int = 100) -> list[list[Any]]:
        return self._request_public(
            self.settings.effective_spot_base_url,
            "GET",
            "/api/v3/klines",
            {"symbol": symbol.upper(), "interval": interval, "limit": limit},
        )

    def get_spot_exchange_info(self, symbol: str | None = None) -> dict[str, Any]:
        params = {"symbol": symbol.upper()} if symbol else None
        return self._request_public(
            self.settings.effective_spot_base_url,
            "GET",
            "/api/v3/exchangeInfo",
            params,
        )

    def get_futures_premium_index(self, symbol: str | None = None) -> Any:
        params = {"symbol": symbol.upper()} if symbol else None
        return self._request_public(
            self.settings.effective_futures_base_url,
            "GET",
            "/fapi/v1/premiumIndex",
            params,
        )

    def get_futures_open_interest(self, symbol: str) -> dict[str, Any]:
        return self._request_public(
            self.settings.effective_futures_base_url,
            "GET",
            "/fapi/v1/openInterest",
            {"symbol": symbol.upper()},
        )

    def get_futures_ticker_24hr(self, symbol: str) -> dict[str, Any]:
        return self._request_public(
            self.settings.effective_futures_base_url,
            "GET",
            "/fapi/v1/ticker/24hr",
            {"symbol": symbol.upper()},
        )

    def get_futures_klines(self, symbol: str, interval: str, limit: int = 100) -> list[list[Any]]:
        return self._request_public(
            self.settings.effective_futures_base_url,
            "GET",
            "/fapi/v1/klines",
            {"symbol": symbol.upper(), "interval": interval, "limit": limit},
        )

    def get_futures_long_short_ratio(
        self, symbol: str, period: str = "1h", limit: int = 1
    ) -> list[dict[str, Any]]:
        return self._request_public(
            self.settings.effective_futures_base_url,
            "GET",
            "/futures/data/globalLongShortAccountRatio",
            {"symbol": symbol.upper(), "period": period, "limit": limit},
            priority="low",
        )

    def get_futures_exchange_info(self) -> dict[str, Any]:
        return self._request_public(
            self.settings.effective_futures_base_url,
            "GET",
            "/fapi/v1/exchangeInfo",
        )

    def get_futures_book_ticker(self, symbol: str | None = None) -> Any:
        params = {"symbol": symbol.upper()} if symbol else None
        return self._request_public(
            self.settings.effective_futures_base_url,
            "GET",
            "/fapi/v1/ticker/bookTicker",
            params,
            priority="critical" if symbol else "low",
        )

    def get_futures_depth(self, symbol: str, limit: int = 20) -> dict[str, Any]:
        return self._request_public(
            self.settings.effective_futures_base_url,
            "GET",
            "/fapi/v1/depth",
            {"symbol": symbol.upper(), "limit": limit},
        )

    def get_futures_oi_hist(
        self, symbol: str, period: str = "1h", limit: int = 25
    ) -> list[dict[str, Any]]:
        return self._request_public(
            self.settings.effective_futures_base_url,
            "GET",
            "/futures/data/openInterestHist",
            {"symbol": symbol.upper(), "period": period, "limit": limit},
            priority="low",
        )

    def get_futures_top_position_ratio(
        self, symbol: str, period: str = "1h", limit: int = 6
    ) -> list[dict[str, Any]]:
        return self._request_public(
            self.settings.effective_futures_base_url,
            "GET",
            "/futures/data/topLongShortPositionRatio",
            {"symbol": symbol.upper(), "period": period, "limit": limit},
            priority="low",
        )

    def get_futures_taker_ratio(
        self, symbol: str, period: str = "1h", limit: int = 6
    ) -> list[dict[str, Any]]:
        return self._request_public(
            self.settings.effective_futures_base_url,
            "GET",
            "/futures/data/takerlongshortRatio",
            {"symbol": symbol.upper(), "period": period, "limit": limit},
            priority="low",
        )

    def get_futures_funding_rate_hist(
        self, symbol: str, limit: int = 30
    ) -> list[dict[str, Any]]:
        return self._request_public(
            self.settings.effective_futures_base_url,
            "GET",
            "/fapi/v1/fundingRate",
            {"symbol": symbol.upper(), "limit": limit},
            priority="low",
        )

    def get_futures_all_tickers_24hr(self) -> list[dict[str, Any]]:
        return self._request_public(
            self.settings.effective_futures_base_url,
            "GET",
            "/fapi/v1/ticker/24hr",
            priority="low",
        )

    # ------------------------------------------------------------------
    # Futures User Data Stream listenKey Lifecycle (API-KEY only)
    # ------------------------------------------------------------------

    def create_futures_listen_key(self) -> str:
        res = self._request_apikey_only(
            self.settings.effective_futures_base_url,
            "POST",
            "/fapi/v1/listenKey",
        )
        key = str(res.get("listenKey") or "").strip() if isinstance(res, dict) else ""
        if not key:
            raise BinanceApiError(502, None, "Binance 未返回有效的 listenKey", endpoint="/fapi/v1/listenKey")
        return key

    def keepalive_futures_listen_key(self) -> dict[str, Any]:
        res = self._request_apikey_only(
            self.settings.effective_futures_base_url,
            "PUT",
            "/fapi/v1/listenKey",
        )
        return res if isinstance(res, dict) else {}

    def close_futures_listen_key(self) -> dict[str, Any]:
        res = self._request_apikey_only(
            self.settings.effective_futures_base_url,
            "DELETE",
            "/fapi/v1/listenKey",
        )
        return res if isinstance(res, dict) else {}

    # ------------------------------------------------------------------
    # Signed Read Endpoints
    # ------------------------------------------------------------------

    def get_api_restrictions(self) -> dict[str, Any]:
        return self._request_signed_read(
            self.settings.effective_spot_base_url,
            "/sapi/v1/account/apiRestrictions",
        )

    def get_spot_account(self) -> dict[str, Any]:
        return self._request_signed_read(
            self.settings.effective_spot_base_url,
            "/api/v3/account",
            {"omitZeroBalances": "true"},
        )

    def get_spot_open_orders(self, symbol: str | None = None) -> list[dict[str, Any]]:
        params = {"symbol": symbol.upper()} if symbol else None
        return self._request_signed_read(
            self.settings.effective_spot_base_url,
            "/api/v3/openOrders",
            params,
        )

    def get_funding_assets(self) -> list[dict[str, Any]]:
        return self._request_signed_read(
            self.settings.effective_spot_base_url,
            "/sapi/v1/asset/get-funding-asset",
            {"needBtcValuation": "false"},
            method="POST",
            priority="low",
        )

    def get_simple_earn_flexible(self) -> dict[str, Any]:
        return self._request_signed_read(
            self.settings.effective_spot_base_url,
            "/sapi/v1/simple-earn/flexible/position",
            {"size": 100},
            priority="low",
        )

    def get_simple_earn_locked(self) -> dict[str, Any]:
        return self._request_signed_read(
            self.settings.effective_spot_base_url,
            "/sapi/v1/simple-earn/locked/position",
            {"size": 100},
            priority="low",
        )

    def get_futures_account(self) -> dict[str, Any]:
        return self._request_signed_read(
            self.settings.effective_futures_base_url,
            "/fapi/v2/account",
        )

    def get_futures_positions(self, symbol: str | None = None) -> list[dict[str, Any]]:
        params = {"symbol": symbol.upper()} if symbol else None
        return self._request_signed_read(
            self.settings.effective_futures_base_url,
            "/fapi/v2/positionRisk",
            params,
            priority="critical" if symbol else "normal",
        )

    def get_futures_open_orders(self, symbol: str | None = None) -> list[dict[str, Any]]:
        params = {"symbol": symbol.upper()} if symbol else None
        return self._request_signed_read(
            self.settings.effective_futures_base_url,
            "/fapi/v1/openOrders",
            params,
            priority="critical" if symbol else "normal",
        )

    def get_futures_order(self, symbol: str, order_id: int) -> dict[str, Any]:
        return self._request_signed_read(
            self.settings.effective_futures_base_url,
            "/fapi/v1/order",
            {"symbol": symbol.upper(), "orderId": int(order_id)},
            priority="critical",
        )

    def get_futures_position_mode(self) -> dict[str, Any]:
        return self._request_signed_read(
            self.settings.effective_futures_base_url,
            "/fapi/v1/positionSide/dual",
        )

    def get_futures_open_algo_orders(self, symbol: str | None = None) -> list[dict[str, Any]]:
        params = {"symbol": symbol.upper()} if symbol else None
        res = self._request_signed_read(
            self.settings.effective_futures_base_url,
            "/fapi/v1/openAlgoOrders",
            params,
            priority="critical" if symbol else "normal",
        )
        if isinstance(res, dict) and isinstance(res.get("orders"), list):
            return res["orders"]
        return res if isinstance(res, list) else []

    def get_futures_income(
        self, start_time_ms: int | None = None, limit: int = 1000
    ) -> list[dict[str, Any]]:
        params: dict[str, Any] = {"limit": limit}
        if start_time_ms is not None:
            params["startTime"] = start_time_ms
        return self._request_signed_read(
            self.settings.effective_futures_base_url,
            "/fapi/v1/income",
            params,
        )

    def get_futures_user_trades(
        self, symbol: str, start_time_ms: int | None = None, limit: int = 100
    ) -> list[dict[str, Any]]:
        params: dict[str, Any] = {"symbol": symbol.upper(), "limit": limit}
        if start_time_ms is not None:
            params["startTime"] = start_time_ms
        return self._request_signed_read(
            self.settings.effective_futures_base_url,
            "/fapi/v1/userTrades",
            params,
        )

    # ------------------------------------------------------------------
    # Signed Write Endpoints (ApprovalToken Required)
    # ------------------------------------------------------------------

    def create_spot_order(self, params: dict[str, Any], approval_token: ApprovalToken) -> dict[str, Any]:
        return self._request_signed_write(
            self.settings.effective_spot_base_url,
            "POST",
            "/api/v3/order",
            params,
            approval_token,
        )

    def cancel_spot_order(
        self, symbol: str, order_id: int, approval_token: ApprovalToken
    ) -> dict[str, Any]:
        return self._request_signed_write(
            self.settings.effective_spot_base_url,
            "DELETE",
            "/api/v3/order",
            {"symbol": symbol.upper(), "orderId": order_id},
            approval_token,
        )

    def cancel_all_spot_orders(self, symbol: str, approval_token: ApprovalToken) -> Any:
        return self._request_signed_write(
            self.settings.effective_spot_base_url,
            "DELETE",
            "/api/v3/openOrders",
            {"symbol": symbol.upper()},
            approval_token,
        )

    def create_futures_order(self, params: dict[str, Any], approval_token: ApprovalToken) -> dict[str, Any]:
        order_type = str(params.get("type", "")).upper()
        if order_type in CONDITIONAL_FUTURES_TYPES:
            return self.create_futures_algo_order(params, approval_token)
        return self._request_signed_write(
            self.settings.effective_futures_base_url,
            "POST",
            "/fapi/v1/order",
            params,
            approval_token,
        )

    def create_futures_algo_order(
        self, params: dict[str, Any], approval_token: ApprovalToken
    ) -> dict[str, Any]:
        algo_params = dict(params)
        algo_params.setdefault("algoType", "CONDITIONAL")
        if "triggerPrice" not in algo_params and "stopPrice" in algo_params:
            algo_params["triggerPrice"] = algo_params.pop("stopPrice")
        else:
            algo_params.pop("stopPrice", None)
        if "activatePrice" not in algo_params and "activationPrice" in algo_params:
            algo_params["activatePrice"] = algo_params.pop("activationPrice")
        else:
            algo_params.pop("activationPrice", None)
        return self._request_signed_write(
            self.settings.effective_futures_base_url,
            "POST",
            "/fapi/v1/algoOrder",
            algo_params,
            approval_token,
        )

    def cancel_futures_algo_order(
        self, symbol: str, algo_id: int, approval_token: ApprovalToken
    ) -> dict[str, Any]:
        return self._request_signed_write(
            self.settings.effective_futures_base_url,
            "DELETE",
            "/fapi/v1/algoOrder",
            {"symbol": symbol.upper(), "algoId": algo_id},
            approval_token,
        )

    def cancel_all_futures_algo_orders(
        self, symbol: str, approval_token: ApprovalToken
    ) -> dict[str, Any]:
        return self._request_signed_write(
            self.settings.effective_futures_base_url,
            "DELETE",
            "/fapi/v1/algoOpenOrders",
            {"symbol": symbol.upper()},
            approval_token,
        )

    def cancel_futures_order(
        self, symbol: str, order_id: int, approval_token: ApprovalToken
    ) -> dict[str, Any]:
        return self._request_signed_write(
            self.settings.effective_futures_base_url,
            "DELETE",
            "/fapi/v1/order",
            {"symbol": symbol.upper(), "orderId": order_id},
            approval_token,
        )

    def cancel_all_futures_orders(self, symbol: str, approval_token: ApprovalToken) -> dict[str, Any]:
        return self._request_signed_write(
            self.settings.effective_futures_base_url,
            "DELETE",
            "/fapi/v1/allOpenOrders",
            {"symbol": symbol.upper()},
            approval_token,
        )

    def set_futures_leverage(
        self, symbol: str, leverage: int, approval_token: ApprovalToken
    ) -> dict[str, Any]:
        return self._request_signed_write(
            self.settings.effective_futures_base_url,
            "POST",
            "/fapi/v1/leverage",
            {"symbol": symbol.upper(), "leverage": leverage},
            approval_token,
        )

    def set_futures_margin_type(
        self, symbol: str, margin_type: str, approval_token: ApprovalToken
    ) -> dict[str, Any]:
        return self._request_signed_write(
            self.settings.effective_futures_base_url,
            "POST",
            "/fapi/v1/marginType",
            {"symbol": symbol.upper(), "marginType": margin_type.upper()},
            approval_token,
        )

    def internal_transfer(
        self,
        transfer_type: str,
        asset: str,
        amount: float | str,
        approval_token: ApprovalToken,
    ) -> dict[str, Any]:
        t_type = transfer_type.upper()
        if t_type not in ALLOWED_TRANSFER_TYPES:
            raise AuthorizationGateError(
                f"不支持的内部划转类型: {t_type}（仅允许 {', '.join(sorted(ALLOWED_TRANSFER_TYPES))}）"
            )
        return self._request_signed_write(
            self.settings.effective_spot_base_url,
            "POST",
            "/sapi/v1/asset/transfer",
            {"type": t_type, "asset": asset.upper(), "amount": amount},
            approval_token,
        )
