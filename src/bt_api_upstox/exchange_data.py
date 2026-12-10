"""Exchange endpoint catalog & metadata for Upstox API v2/v3 (`UpstoxExchangeDataStock`).

Covers the verified official Upstox Developer API v2 (+ coexisting v3) REST surface:
- Auth & Login: `/login/authorization/dialog`, `/login/authorization/token`,
  `/totp-login/authorization/token`, `/login/auth/token/request/{client_id}` (v3), `/logout`
- Account, Funds, IP & Kill-Switch: `/user/profile`, `/user/get-funds-and-margin`, `/user/ip`,
  `/user/kill-switch`, `/charges/brokerage`, `/charges/margin`
- Orders & Trading (v2 + HFT v3 + GTT v3): `/order/place`, `/order/modify`, `/order/cancel` (query
  `order_id`), `/order/multi/place`, `/order/multi/cancel`, `/order/positions/exit`,
  `/order/retrieve-all`, `/order/details`, `/order/history`, `/order/trades/get-trades-for-day`,
  `/order/trades`, `/charges/historical-trades`, `/order/gtt/{place,modify,cancel}` (v3),
  `/order/gtt` (v3)
- Portfolio: `/portfolio/short-term-positions`, `/portfolio/long-term-holdings`,
  `/portfolio/convert-position`, `/portfolio/mtf-positions` (v3)
- Market Quotes & Option Chain: `/market-quote/quotes`, `/market-quote/ltp`, `/market-quote/ohlc`,
  `/option/contract`, `/option/chain`
- Historical & Intraday Candles (v2 & v3):
  `/historical-candle/{instrument_key}/{interval}/{to_date}/{from_date}`,
  `/historical-candle/intraday/{instrument_key}/{interval}`,
  `/historical-candle/{instrument_key}/{unit}/{interval}/{to_date}/{from_date}` (v3),
  `/historical-candle/intraday/{instrument_key}/{unit}/{interval}` (v3)
- Market Timings, Holidays & Status: `/market/holidays`, `/market/holidays/{date}`,
  `/market/timings/{date}`, `/market/status/{exchange}`
- WebSocket Feed Authorization: `/feed/market-data-feed/authorize` (v2 & v3),
  `/feed/portfolio-stream-feed/authorize`
"""

from __future__ import annotations

from urllib.parse import quote

from bt_api_base.containers.exchanges.exchange_data import ExchangeData

from bt_api_upstox.environment import (
    HFT_ORDER_ENDPOINT_KEYS,
    UpstoxEndpointProfile,
    resolve_upstox_endpoint_profile,
)

__all__ = [
    "UPSTOX_REST_ENDPOINTS",
    "UPSTOX_V3_ENDPOINT_KEYS",
    "UpstoxExchangeData",
    "UpstoxExchangeDataStock",
]

# endpoint_key -> (HTTP_METHOD, path_relative_to_version_root)
UPSTOX_REST_ENDPOINTS: dict[str, tuple[str, str]] = {
    # Login & Session
    "oauth_authorize_dialog": ("GET", "/login/authorization/dialog"),
    "oauth_get_token": ("POST", "/login/authorization/token"),
    "totp_get_token": ("POST", "/totp-login/authorization/token"),
    "request_access_token_v3": ("POST", "/login/auth/token/request/{client_id}"),
    "logout": ("DELETE", "/logout"),
    # Account, Funds, Charges, Margin, Static IP & Kill Switch
    "get_profile": ("GET", "/user/profile"),
    "get_funds_and_margin": ("GET", "/user/get-funds-and-margin"),
    "get_funds_and_margin_v3": ("GET", "/user/get-funds-and-margin"),
    "get_user_ip": ("GET", "/user/ip"),
    "update_user_ip": ("PUT", "/user/ip"),
    "get_kill_switch": ("GET", "/user/kill-switch"),
    "update_kill_switch": ("POST", "/user/kill-switch"),
    "get_brokerage": ("GET", "/charges/brokerage"),
    "post_margin": ("POST", "/charges/margin"),
    # Orders (v2 & HFT v3)
    "place_order": ("POST", "/order/place"),
    "modify_order": ("PUT", "/order/modify"),
    "cancel_order": ("DELETE", "/order/cancel"),
    "place_order_v3": ("POST", "/order/place"),
    "modify_order_v3": ("PUT", "/order/modify"),
    "cancel_order_v3": ("DELETE", "/order/cancel"),
    "place_multi_order": ("POST", "/order/multi/place"),
    "cancel_multi_order": ("DELETE", "/order/multi/cancel"),
    "exit_all_positions": ("POST", "/order/positions/exit"),
    "get_order_book": ("GET", "/order/retrieve-all"),
    "get_order_details": ("GET", "/order/details"),
    "get_order_history": ("GET", "/order/history"),
    "get_trades_for_day": ("GET", "/order/trades/get-trades-for-day"),
    "get_order_trades": ("GET", "/order/trades"),
    "get_historical_trades": ("GET", "/charges/historical-trades"),
    # GTT Orders (v3)
    "place_gtt_order": ("POST", "/order/gtt/place"),
    "modify_gtt_order": ("PUT", "/order/gtt/modify"),
    "cancel_gtt_order": ("DELETE", "/order/gtt/cancel"),
    "get_gtt_orders": ("GET", "/order/gtt"),
    # Portfolio
    "get_positions": ("GET", "/portfolio/short-term-positions"),
    "get_holdings": ("GET", "/portfolio/long-term-holdings"),
    "convert_position": ("PUT", "/portfolio/convert-position"),
    "get_mtf_positions": ("GET", "/portfolio/mtf-positions"),
    # Market Quotes & Options
    "get_full_market_quote": ("GET", "/market-quote/quotes"),
    "get_market_quote_ltp": ("GET", "/market-quote/ltp"),
    "get_market_quote_ohlc": ("GET", "/market-quote/ohlc"),
    "get_market_quote_ltp_v3": ("GET", "/market-quote/ltp"),
    "get_market_quote_ohlc_v3": ("GET", "/market-quote/ohlc"),
    "get_option_greek_v3": ("GET", "/market-quote/option-greek"),
    "get_option_contracts": ("GET", "/option/contract"),
    "get_option_chain": ("GET", "/option/chain"),
    # Historical & Intraday Candles (v2 & v3)
    "get_historical_candle": (
        "GET",
        "/historical-candle/{instrument_key}/{interval}/{to_date}/{from_date}",
    ),
    "get_intraday_candle": (
        "GET",
        "/historical-candle/intraday/{instrument_key}/{interval}",
    ),
    "get_historical_candle_v3": (
        "GET",
        "/historical-candle/{instrument_key}/{unit}/{interval}/{to_date}/{from_date}",
    ),
    "get_intraday_candle_v3": (
        "GET",
        "/historical-candle/intraday/{instrument_key}/{unit}/{interval}",
    ),
    # Market Information
    "get_market_holidays": ("GET", "/market/holidays"),
    "get_market_holiday_by_date": ("GET", "/market/holidays/{date}"),
    "get_market_timings": ("GET", "/market/timings/{date}"),
    "get_market_status": ("GET", "/market/status/{exchange}"),
    # WebSocket Stream Authorize
    "authorize_market_data_feed_v2": ("GET", "/feed/market-data-feed/authorize"),
    "authorize_market_data_feed_v3": ("GET", "/feed/market-data-feed/authorize"),
    "authorize_portfolio_stream_feed": ("GET", "/feed/portfolio-stream-feed/authorize"),
}

UPSTOX_V3_ENDPOINT_KEYS: frozenset[str] = frozenset(
    {
        "request_access_token_v3",
        "get_funds_and_margin_v3",
        "place_order_v3",
        "modify_order_v3",
        "cancel_order_v3",
        "place_gtt_order",
        "modify_gtt_order",
        "cancel_gtt_order",
        "get_gtt_orders",
        "get_mtf_positions",
        "get_market_quote_ltp_v3",
        "get_market_quote_ohlc_v3",
        "get_option_greek_v3",
        "get_historical_candle_v3",
        "get_intraday_candle_v3",
        "authorize_market_data_feed_v3",
    }
)


class UpstoxExchangeData(ExchangeData):
    """Upstox v2/v3 exchange configuration & URL resolver."""

    def __init__(
        self,
        *,
        asset_type: str = "STK",
        paper: bool | None = None,
        environment: str | None = None,
        use_hft_order_host: bool = True,
        custom_rest_url: str | None = None,
        custom_order_url: str | None = None,
        custom_ws_url: str | None = None,
        custom_portfolio_ws_url: str | None = None,
        allow_untrusted_host: bool = False,
    ) -> None:
        super().__init__()
        self.profile: UpstoxEndpointProfile = resolve_upstox_endpoint_profile(
            environment=environment,
            paper=paper,
            use_hft_order_host=use_hft_order_host,
            custom_rest_url=custom_rest_url,
            custom_order_url=custom_order_url,
            custom_ws_url=custom_ws_url,
            custom_portfolio_ws_url=custom_portfolio_ws_url,
            allow_untrusted_host=allow_untrusted_host,
        )
        self.exchange_name = "UPSTOX"
        self.asset_type = asset_type.strip().upper() or "STK"
        self.environment = self.profile.environment
        self.paper = self.profile.paper
        self.rest_url = self.profile.rest_base_url
        self.order_rest_url = self.profile.order_base_url
        self.wss_url = self.profile.market_ws_url or ""
        self.acct_wss_url = self.profile.portfolio_ws_url or ""
        self.rest_paths: dict[str, str] = {k: v[1] for k, v in UPSTOX_REST_ENDPOINTS.items()}
        self.rest_methods: dict[str, str] = {k: v[0] for k, v in UPSTOX_REST_ENDPOINTS.items()}
        self.kline_periods = {
            "1m": "1minute",
            "5m": "minutes/5",
            "15m": "minutes/15",
            "30m": "30minute",
            "1h": "hours/1",
            "1d": "day",
            "1w": "week",
            "1M": "month",
        }
        self.reverse_kline_periods = {v: k for k, v in self.kline_periods.items()}
        self.legal_currency = ["INR"]

    def get_rest_method(self, key: str) -> str:
        method = self.rest_methods.get(key)
        if not method:
            self.raise_path_error(self.exchange_name, key)
        return str(method)

    def get_rest_path(self, key: str, **params: str) -> str:
        template = self.rest_paths.get(key)
        if not template:
            self.raise_path_error(self.exchange_name, key)
        encoded_params: dict[str, str] = {}
        for k, v in params.items():
            raw_str = str(v)
            if any(ord(ch) < 32 or 127 <= ord(ch) <= 159 for ch in raw_str):
                raise ValueError(f"[UPSTOX] Invalid path parameter {k}={v!r}")
            text = raw_str.strip()
            if not text or text in {".", ".."}:
                raise ValueError(f"[UPSTOX] Invalid path parameter {k}={v!r}")
            encoded_params[k] = quote(text, safe="")
        rendered = str(template).format(**encoded_params)
        if "{" in rendered or "}" in rendered:
            raise ValueError(f"[UPSTOX] Unresolved path placeholder in {rendered!r}")
        return rendered

    def get_base_url_for_key(self, key: str) -> str:
        is_v3 = key in UPSTOX_V3_ENDPOINT_KEYS
        is_order = key in HFT_ORDER_ENDPOINT_KEYS
        if is_order:
            return self.profile.order_v3_base_url if is_v3 else self.profile.order_base_url
        return self.profile.rest_v3_base_url if is_v3 else self.profile.rest_base_url

    def get_rest_url(self, key: str, **params: str) -> tuple[str, str]:
        method = self.get_rest_method(key)
        path = self.get_rest_path(key, **params)
        base = self.get_base_url_for_key(key)
        return method, f"{base}{path}"


class UpstoxExchangeDataStock(UpstoxExchangeData):
    """Route-bound `ExchangeData` for `UPSTOX___STK`."""

    def __init__(
        self,
        *,
        paper: bool | None = None,
        environment: str | None = None,
        use_hft_order_host: bool = True,
        custom_rest_url: str | None = None,
        custom_order_url: str | None = None,
        custom_ws_url: str | None = None,
        custom_portfolio_ws_url: str | None = None,
        allow_untrusted_host: bool = False,
    ) -> None:
        super().__init__(
            asset_type="STK",
            paper=paper,
            environment=environment,
            use_hft_order_host=use_hft_order_host,
            custom_rest_url=custom_rest_url,
            custom_order_url=custom_order_url,
            custom_ws_url=custom_ws_url,
            custom_portfolio_ws_url=custom_portfolio_ws_url,
            allow_untrusted_host=allow_untrusted_host,
        )
