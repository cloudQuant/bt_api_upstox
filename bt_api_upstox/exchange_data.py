from __future__ import annotations

from bt_api_base.containers.exchanges.exchange_data import ExchangeData

from bt_api_upstox.auth import LIVE_BASE_URL, PAPER_BASE_URL

PAPER_WSS_URL = "wss://api.upstox.com/v2/feed/market-data"
LIVE_WSS_URL = "wss://api.upstox.com/v2/feed/market-data"

__all__ = ["UpstoxExchangeData", "UpstoxExchangeDataStock"]


class UpstoxExchangeData(ExchangeData):
    def __init__(self, asset_type: str = "STK", paper: bool = True) -> None:
        super().__init__()
        self.exchange_name = "UPSTOX"
        self.asset_type = asset_type
        self.rest_url = PAPER_BASE_URL if paper else LIVE_BASE_URL
        self.wss_url = PAPER_WSS_URL if paper else LIVE_WSS_URL
        self.acct_wss_url = self.wss_url
        self.rest_paths = {
            "get_account": "/user/profile",
            "get_balances": "/user/get-funds-and-margin",
            "get_positions": "/portfolio/short-term-positions",
            "get_orders": "/order/retrieve-all",
            "get_quote": "/market-quote/quotes",
            "get_history": "/historical-candle/{instrument_key}/{interval}",
        }
        self.kline_periods = {
            "1Min": "1minute",
            "1D": "day",
            "1W": "week",
        }
        self.reverse_kline_periods = {value: key for key, value in self.kline_periods.items()}
        self.legal_currency = ["INR"]

    def get_rest_path(self, key: str) -> str:
        path = self.rest_paths.get(key)
        if not path:
            self.raise_path_error(self.exchange_name, key)
        return str(path)

    def get_rest_url(self, key: str, **params: str) -> tuple[str, str]:
        path = self.get_rest_path(key).format(**params)
        return "GET", f"{self.rest_url}{path}"


class UpstoxExchangeDataStock(UpstoxExchangeData):
    def __init__(self) -> None:
        super().__init__(asset_type="STK", paper=True)
