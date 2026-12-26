from __future__ import annotations

import socket
from pathlib import Path
from urllib.parse import urlparse
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_ENV_FILE = PROJECT_ROOT / ".env"

MAINNET_SPOT_URL = "https://api.binance.com"
MAINNET_FUTURES_URL = "https://fapi.binance.com"
TESTNET_SPOT_URL = "https://testnet.binance.vision"
TESTNET_FUTURES_URL = "https://testnet.binancefuture.com"


def _is_proxy_reachable(proxy_url: str, timeout: float = 0.25) -> bool:
    """Quick local TCP check so dead fallback proxy ports fail over immediately."""
    parsed = urlparse(proxy_url)
    host = parsed.hostname
    port = parsed.port
    if not host or not port:
        return True
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


class Settings(BaseSettings):
    """Runtime settings loaded from .env and environment variables."""

    model_config = SettingsConfigDict(
        env_file=str(DEFAULT_ENV_FILE),
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    binance_api_key: str = ""
    binance_api_secret: str = ""
    binance_proxy_url: str = ""
    binance_testnet: bool = False
    binance_spot_base_url: str = MAINNET_SPOT_URL
    binance_futures_base_url: str = MAINNET_FUTURES_URL

    allow_trading: bool = False
    max_single_order_usdt: float = Field(default=500.0, gt=0)
    max_futures_leverage: int = Field(default=10, ge=1, le=125)
    default_futures_leverage: int | None = Field(default=None, ge=1, le=125)
    plan_ttl_seconds: int = Field(default=180, ge=10, le=3600)

    watch_symbols: str = "BTCUSDT,ETHUSDT,SOLUSDT,BNBUSDT"
    watch_interval_seconds: int = Field(default=300, ge=10)

    alert_liq_distance_pct: float = Field(default=8.0, gt=0)
    alert_position_loss_usdt: float = Field(default=100.0, gt=0)
    alert_funding_rate_abs: float = Field(default=0.0005, gt=0)
    alert_margin_ratio_pct: float = Field(default=50.0, gt=0)

    custom_data_dir: Path | None = None

    @property
    def proxy_urls(self) -> list[str]:
        seen: list[str] = []
        for raw in self.binance_proxy_url.split(","):
            item = raw.strip()
            if item and item not in seen:
                seen.append(item)
        return seen

    def resolve_proxy_url(self, exclude: str | None = None) -> str:
        urls = self.proxy_urls
        if not urls:
            return ""
        if len(urls) == 1:
            return "" if (exclude and urls[0] == exclude) else urls[0]
        for url in urls:
            if exclude and url == exclude:
                continue
            if _is_proxy_reachable(url):
                return url
        return "" if exclude else urls[0]

    @property
    def proxy_url(self) -> str:
        return self.resolve_proxy_url()

    @property
    def effective_spot_base_url(self) -> str:
        url = self.binance_spot_base_url.strip().rstrip("/")
        if self.binance_testnet and url == MAINNET_SPOT_URL:
            return TESTNET_SPOT_URL
        return url or (TESTNET_SPOT_URL if self.binance_testnet else MAINNET_SPOT_URL)

    @property
    def effective_futures_base_url(self) -> str:
        url = self.binance_futures_base_url.strip().rstrip("/")
        if self.binance_testnet and url == MAINNET_FUTURES_URL:
            return TESTNET_FUTURES_URL
        return url or (TESTNET_FUTURES_URL if self.binance_testnet else MAINNET_FUTURES_URL)

    @property
    def environment_name(self) -> str:
        return "testnet" if self.binance_testnet else "mainnet"

    @property
    def data_dir(self) -> Path:
        if self.custom_data_dir is not None:
            return Path(self.custom_data_dir)
        return PROJECT_ROOT / "data"

    @property
    def has_credentials(self) -> bool:
        return bool(self.binance_api_key.strip() and self.binance_api_secret.strip())

    @property
    def watch_symbols_list(self) -> list[str]:
        items: list[str] = []
        for raw in self.watch_symbols.split(","):
            sym = raw.strip().upper()
            if sym and sym not in items:
                items.append(sym)
        return items

    def masked_api_key(self) -> str:
        key = self.binance_api_key.strip()
        if not key:
            return "(未配置)"
        if len(key) <= 8:
            return "*" * len(key)
        return f"{key[:4]}...{key[-4:]}"


def load_settings(env_file: Path | str | None = None) -> Settings:
    """Load settings from the given .env path or default project .env."""
    if env_file is not None:
        return Settings(_env_file=str(env_file))
    return Settings()
