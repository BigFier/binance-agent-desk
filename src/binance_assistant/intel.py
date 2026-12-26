from __future__ import annotations

import httpx

from .config import Settings
from .models import FearGreedReading

FNG_URL = "https://api.alternative.me/fng/?limit=2"


def fetch_fear_and_greed(
    settings: Settings,
    transport: httpx.BaseTransport | None = None,
    timeout: float = 8.0,
) -> FearGreedReading | None:
    """Fetch Crypto Fear & Greed Index from alternative.me; returns None on error."""
    try:
        with httpx.Client(
            timeout=timeout,
            proxy=settings.proxy_url or None,
            transport=transport,
            headers={"User-Agent": "binance-assistant/0.1.0"},
        ) as http:
            resp = http.get(FNG_URL)
            if resp.status_code >= 400:
                return None
            payload = resp.json()
    except Exception:
        return None

    rows = payload.get("data") if isinstance(payload, dict) else None
    if not rows or not isinstance(rows, list):
        return None
    latest = rows[0]
    prev = rows[1] if len(rows) > 1 else None
    try:
        return FearGreedReading(
            value=int(latest["value"]),
            classification=str(latest.get("value_classification", "")),
            previous_value=int(prev["value"]) if prev and "value" in prev else None,
            timestamp=str(latest.get("timestamp", "")),
        )
    except Exception:
        return None
