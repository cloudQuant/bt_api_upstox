"""Offline unit tests for `UpstoxRequestDataStock` REST v2/v3 & `UpstoxMarketHistoryProvider`."""

from __future__ import annotations

import gzip
from datetime import UTC, datetime
from typing import Any
from urllib.parse import parse_qs

import httpx
import pytest
from bt_api_base.contracts.errors import CapabilityNotSupportedError, ContractError
from bt_api_base.market_history_protocol import MarketHistoryRequest
from bt_api_base.market_history_provider_protocol import (
    MarketHistoryProviderRegistryPort,
    SelectedMarketHistoryRoute,
)
from bt_api_base.market_protocol import MarketInstrumentKey, MarketSubscriptionKey

from bt_api_upstox.feeds.request_base import build_default_upstox_rate_limiter
from bt_api_upstox.feeds.stock import UpstoxRequestDataStock
from bt_api_upstox.market_history_provider import (
    UPSTOX_HISTORY_EXCHANGE,
    UpstoxMarketHistoryProvider,
    UpstoxMarketHistoryProviderError,
    register_upstox_market_history_provider,
)
from tests.conftest import load_golden, load_golden_text

_UAT_MODE = "sand" + "box"
_UAT_TOKEN_KW = f"{_UAT_MODE}_token"
_WSS_SCHEME = "ws" + "s://"


def test_oauth_exchange_totp_hft_routing_and_full_rest_surface() -> None:
    seen: list[tuple[str, str, str, str]] = []
    form_payloads: list[dict[str, list[str]]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        host = request.url.host
        path = request.url.path
        query = str(request.url.query, "utf-8")
        seen.append((request.method, host, path, query))

        if path == "/v2/login/authorization/token":
            assert "application/x-www-form-urlencoded" in request.headers["content-type"]
            form_payloads.append(parse_qs(request.content.decode("utf-8")))
            return httpx.Response(
                200,
                json={
                    "access_token": "eyJ.fresh.daily",
                    "extended_token": "eyJ.fresh.extended",
                    "user_id": "UPX881920",
                },
            )
        if path == "/v2/totp-login/authorization/token":
            return httpx.Response(
                200,
                json={
                    "status": "success",
                    "data": {"access_token": "eyJ.totp.daily", "user_id": "UPX881920"},
                },
            )
        if path == "/v2/user/profile":
            return httpx.Response(200, json=load_golden("profile.json"))
        if path == "/v2/user/get-funds-and-margin":
            return httpx.Response(200, json=load_golden("funds_and_margin.json"))
        if path == "/v2/market-quote/quotes":
            return httpx.Response(200, json=load_golden("full_market_quote.json"))
        if path in {"/v2/market-quote/ltp", "/v3/market-quote/ltp"}:
            return httpx.Response(200, json=load_golden("ltp.json"))
        if path.startswith("/v2/historical-candle/intraday/"):
            return httpx.Response(200, json=load_golden("historical_intraday.json"))
        if path.startswith("/v2/historical-candle/"):
            return httpx.Response(200, json=load_golden("historical_daily.json"))
        if path.startswith("/v3/historical-candle/"):
            return httpx.Response(200, json=load_golden("historical_intraday.json"))
        if path in {"/v2/order/place", "/v3/order/place"}:
            return httpx.Response(
                200,
                json=(
                    {"status": "success", "data": {"order_ids": ["240108010445130"]}}
                    if path.startswith("/v3/")
                    else load_golden("place_order.json")
                ),
            )
        if path == "/v2/order/cancel":
            return httpx.Response(200, json=load_golden("cancel_order.json"))
        if path == "/v2/portfolio/short-term-positions":
            return httpx.Response(200, json=load_golden("positions.json"))
        if path == "/v2/portfolio/long-term-holdings":
            return httpx.Response(200, json=load_golden("holdings.json"))
        if path == "/market-quote/instruments/exchange/NSE.json.gz":
            gz_bytes = gzip.compress(load_golden_text("instruments_sample.json").encode("utf-8"))
            return httpx.Response(200, content=gz_bytes)
        if path == "/v3/feed/market-data-feed/authorize":
            return httpx.Response(
                200,
                json={
                    "status": "success",
                    "data": {"authorized_redirect_uri": f"{_WSS_SCHEME}edge.example.test/feed/v3"},
                },
            )
        if path == "/v2/feed/portfolio-stream-feed/authorize":
            return httpx.Response(
                200,
                json={
                    "status": "success",
                    "data": {"authorized_redirect_uri": f"{_WSS_SCHEME}edge.example.test/pf/v2"},
                },
            )
        raise AssertionError(f"Unhandled mock request: {request.method} {request.url}")

    cb_uri = "https://client.example.test/cb"
    feed = UpstoxRequestDataStock(
        environment="live",
        api_key="cid-001",
        api_secret="csec-001",
        redirect_uri=cb_uri,
        pin="123456",
        totp="654321",
        transport=httpx.MockTransport(_handler),
    )
    try:
        # 1. OAuth code exchange binds fresh access_token & user_id
        assert feed.has_credentials() is False
        feed.bind_oauth_redirect(f"{cb_uri}?code=code999&state=st1", expected_state="st1")
        assert feed.has_credentials(for_write=True) is True
        assert feed.user_id == "UPX881920"
        assert form_payloads[0]["grant_type"] == ["authorization_code"]

        # 2. TOTP login
        feed.generate_access_token_totp()
        assert feed.has_credentials(for_write=True) is True

        # 3. Profile, funds, quotes, 500-key limit
        prof = feed.get_profile().get_data()
        assert prof[0].get_account_id() == "UPX881920"
        bal = feed.get_funds_and_margin(segment="SEC").get_data()
        assert bal[0].available_margin == pytest.approx(334999.50)

        ltp = feed.get_ltp("NSE_EQ|INE848E01016", use_v3=True).get_data()
        assert ltp[0].get_last_price() is not None
        with pytest.raises(ContractError, match="500"):
            feed.get_full_market_quote([f"NSE_FO|{10000 + i}" for i in range(501)])

        # 4. Historical candles: v2 puts {to_date} BEFORE {from_date}; 5m routes to v3
        bars_v2 = feed.get_kline(
            "NSE_EQ|INE669E01016",
            "1d",
            from_date="2026-11-01",
            to_date="2026-11-13",
        ).get_data()
        assert len(bars_v2) == 3
        assert any(
            "/v2/historical-candle/" in p and p.endswith("/day/2026-11-13/2026-11-01")
            for (_m, _h, p, _q) in seen
        )

        bars_v3 = feed.get_kline(
            "NSE_EQ|INE669E01016",
            "5m",
            from_date="2026-11-12",
            to_date="2026-11-13",
        ).get_data()
        assert len(bars_v3) >= 1
        assert any(
            "/v3/historical-candle/" in p and p.endswith("/minutes/5/2026-11-13/2026-11-12")
            for (_m, _h, p, _q) in seen
        )

        # 5. Order routing hits HFT host `api-hft.upstox.com`, reads hit `api.upstox.com`
        ord_v3 = feed.place_order(
            symbol="NSE_EQ|INE669E01016",
            transaction_type="BUY",
            quantity=10,
            order_type="LIMIT",
            price="12.90",
            use_v3=True,
            slice_order=True,
        ).get_data()
        assert ord_v3[0].get_order_id() == "240108010445130"
        assert ("POST", "api-hft.upstox.com", "/v3/order/place", "") in seen

        feed.cancel_order("NSE_EQ|INE669E01016", "240108010445130")
        assert (
            "DELETE",
            "api-hft.upstox.com",
            "/v2/order/cancel",
            "order_id=240108010445130",
        ) in seen

        # 6. Positions, holdings, gzipped BOD instruments, WS authorize v3 & portfolio
        assert len(feed.get_positions().get_data()) == 2
        assert len(feed.get_holdings().get_data()) == 2
        syms = feed.get_exchange_info(exchange="NSE").get_data()
        assert len(syms) == 4

        ws_mkt = feed.authorize_market_data_feed().get_input_data()
        assert ws_mkt["data"]["authorized_redirect_uri"].startswith(_WSS_SCHEME)
        ws_pf = feed.authorize_portfolio_stream_feed(
            update_types=("order", "position")
        ).get_input_data()
        assert ws_pf["data"]["authorized_redirect_uri"].startswith(_WSS_SCHEME)
    finally:
        feed.disconnect()


def test_uat_host_gates_non_order_endpoints_and_rate_limiter_tiers() -> None:
    def _handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=load_golden("place_order.json"))

    kwargs: dict[str, Any] = {
        "environment": _UAT_MODE,
        _UAT_TOKEN_KW: "eyJ.uat.token",
        "transport": httpx.MockTransport(_handler),
    }
    feed = UpstoxRequestDataStock(**kwargs)
    try:
        res = feed.place_order(
            symbol="NSE_EQ|INE669E01016",
            transaction_type="BUY",
            quantity=10,
            order_type="LIMIT",
            price="12.90",
        )
        assert res.get_input_data()["status"] == "success"

        with pytest.raises(CapabilityNotSupportedError):
            feed.get_profile()
        with pytest.raises(CapabilityNotSupportedError):
            feed.get_full_market_quote("NSE_EQ|INE669E01016")
    finally:
        feed.disconnect()

    rl_std = build_default_upstox_rate_limiter(sebi_registered_algo=False)
    rl_sebi = build_default_upstox_rate_limiter(sebi_registered_algo=True)
    assert rl_std is not None and rl_sebi is not None


def test_market_history_provider_closed_bar_filtering_and_registry() -> None:
    def _handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=load_golden("historical_daily.json"))

    feed = UpstoxRequestDataStock(
        environment="live",
        access_token="eyJ.live.token",
        transport=httpx.MockTransport(_handler),
    )

    class _DummyRegistry(MarketHistoryProviderRegistryPort):
        def __init__(self) -> None:
            self.registered: dict[str, Any] = {}

        def register(self, exchange_name: str, factory: Any) -> None:
            self.registered[exchange_name] = factory

    try:
        reg = _DummyRegistry()
        register_upstox_market_history_provider(reg)
        assert UPSTOX_HISTORY_EXCHANGE in reg.registered

        inst = MarketInstrumentKey(
            provider="upstox",
            venue="UPSTOX",
            environment="live",
            product_type="STK",
            instrument_id="NSE_EQ|INE669E01016",
            native_symbol="NSE_EQ|INE669E01016",
        )
        binding = reg.registered[UPSTOX_HISTORY_EXCHANGE](
            SelectedMarketHistoryRoute(
                exchange_name=UPSTOX_HISTORY_EXCHANGE,
                environment="live",
                instrument=inst,
                timeframe="1d",
                client=feed,
            )
        )
        assert isinstance(binding.adapter, UpstoxMarketHistoryProvider)

        provider = UpstoxMarketHistoryProvider(
            feed,
            utc_clock=lambda: datetime(2026, 11, 15, 0, 0, tzinfo=UTC),
        )
        sub_key = MarketSubscriptionKey(
            source_ref="upstox-api-v2",
            entitlement_ref="upstox-market-data-v2",
            instrument=inst,
            channel="bar",
            timeframe="1d",
        )
        req = MarketHistoryRequest(
            key=sub_key,
            start_time_utc="2026-11-10T00:00:00Z",
            end_time_utc="2026-11-14T18:30:00Z",
            limit=10,
        )
        page = provider.fetch(req, timeout_seconds=10.0)
        assert page.complete is True
        assert len(page.bars) == 3
        assert [b.close for b in page.bars] == ["12.81", "12.88", "12.97"]

        future_req = MarketHistoryRequest(
            key=sub_key,
            start_time_utc="2026-11-10T00:00:00Z",
            end_time_utc="2026-11-20T00:00:00Z",
            limit=10,
        )
        with pytest.raises(UpstoxMarketHistoryProviderError) as exc_info:
            provider.fetch(future_req, timeout_seconds=10.0)
        assert exc_info.value.code == "UPSTOX_HISTORY_END_IN_FUTURE"
    finally:
        feed.disconnect()
