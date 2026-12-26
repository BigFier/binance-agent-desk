from __future__ import annotations

import urllib.error
import urllib.parse
import urllib.request
from typing import Any

import httpx
import pytest

_LOCAL_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
_COCKPIT_PORT = 8890


def _is_live_cockpit_8890(url: Any) -> bool:
    if isinstance(url, httpx.URL):
        host = (url.host or "").strip().lower()
        port = url.port
        return host in _LOCAL_HOSTS and port == _COCKPIT_PORT
    raw = url.full_url if isinstance(url, urllib.request.Request) else str(url or "")
    if not raw:
        return False
    try:
        parsed = urllib.parse.urlparse(raw)
        host = (parsed.hostname or "").strip().lower()
        port = parsed.port
        return host in _LOCAL_HOSTS and port == _COCKPIT_PORT
    except Exception:
        return False


@pytest.fixture(autouse=True)
def _block_live_cockpit_8890(monkeypatch: pytest.MonkeyPatch) -> None:
    """Prevent pytest runs from sending real HTTP requests to a live 8890 cockpit daemon.

    Note: fastapi.testclient.TestClient uses a custom ASGI transport (not httpx.HTTPTransport)
    against http://testserver, so in-process FastAPI tests are unaffected.
    """
    orig_client_send = httpx.Client.send
    orig_async_send = httpx.AsyncClient.send
    orig_urlopen = urllib.request.urlopen

    def _guarded_send(self: httpx.Client, request: httpx.Request, *args: Any, **kwargs: Any) -> httpx.Response:
        transport = getattr(self, "_transport", None)
        if isinstance(transport, httpx.HTTPTransport) and _is_live_cockpit_8890(request.url):
            raise httpx.ConnectError(
                f"Blocked live HTTP request to cockpit 8890 during pytest: {request.url}",
                request=request,
            )
        return orig_client_send(self, request, *args, **kwargs)

    async def _guarded_async_send(
        self: httpx.AsyncClient, request: httpx.Request, *args: Any, **kwargs: Any
    ) -> httpx.Response:
        transport = getattr(self, "_transport", None)
        if isinstance(transport, httpx.AsyncHTTPTransport) and _is_live_cockpit_8890(request.url):
            raise httpx.ConnectError(
                f"Blocked live async HTTP request to cockpit 8890 during pytest: {request.url}",
                request=request,
            )
        return await orig_async_send(self, request, *args, **kwargs)

    def _guarded_urlopen(url: Any, *args: Any, **kwargs: Any) -> Any:
        if _is_live_cockpit_8890(url):
            raise urllib.error.URLError(
                f"Blocked live urllib request to cockpit 8890 during pytest: {url}"
            )
        return orig_urlopen(url, *args, **kwargs)

    monkeypatch.setattr(httpx.Client, "send", _guarded_send)
    monkeypatch.setattr(httpx.AsyncClient, "send", _guarded_async_send)
    monkeypatch.setattr(urllib.request, "urlopen", _guarded_urlopen)
