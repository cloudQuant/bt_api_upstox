"""Frozen-safe Upstox v2/v3 Market Quote / Ticker container (`/market-quote/{quotes,ltp,ohlc}`)."""

from __future__ import annotations

import json
import time
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.tickers.ticker import TickerData

from bt_api_upstox.containers._helpers import (
    decode_upstox_json,
    extract_upstox_quote_item,
    opt_decimal_float,
    parse_epoch_seconds,
    snapshot_payload,
)
from bt_api_upstox.containers.orderbooks import parse_upstox_depth_side
from bt_api_upstox.normalization import to_decimal

__all__ = ["UpstoxTickerData"]


class UpstoxTickerData(TickerData):
    """Frozen-safe Upstox v2/v3 ticker container (`quotes`, `ltp`, `ohlc`)."""

    def __init__(
        self,
        ticker_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
    ) -> None:
        isolated = snapshot_payload(ticker_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name: str = "UPSTOX"
        self.local_update_time: float = time.time()
        self.symbol_name: str = symbol_name
        self.asset_type: str = asset_type
        self.ticker_data: Any = isolated if has_been_json_encoded else None
        self.ticker_symbol_name: str | None = None
        self.server_time: float | None = None
        self.bid_price: float | None = None
        self.ask_price: float | None = None
        self.bid_volume: float | None = None
        self.ask_volume: float | None = None
        self.last_price: float | None = None
        self.last_volume: float | None = None
        self.open_24h: float | None = None
        self.high_24h: float | None = None
        self.low_24h: float | None = None
        self.prev_close: float | None = None
        self.vol_24h: float | None = None
        self.open_interest: float | None = None
        self.average_price: float | None = None
        self.all_data: dict[str, Any] | None = None
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.ticker_data = decode_upstox_json(
                self.ticker_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        resolved_sym, item = extract_upstox_quote_item(self.ticker_data, self.symbol_name)
        self.ticker_symbol_name = resolved_sym or self.symbol_name
        self.server_time = parse_epoch_seconds(
            item.get("last_trade_time") or item.get("timestamp") or item.get("ltt")
        )
        self.last_price = opt_decimal_float(
            item.get("last_price") if item.get("last_price") is not None else item.get("ltp")
        )
        self.last_volume = opt_decimal_float(
            item.get("ltq") if item.get("ltq") is not None else item.get("last_quantity")
        )
        self.vol_24h = opt_decimal_float(item.get("volume"))
        self.average_price = opt_decimal_float(item.get("average_price"))
        self.open_interest = opt_decimal_float(item.get("oi"))

        raw_ohlc = item.get("ohlc") or item.get("live_ohlc") or item.get("prev_ohlc")
        ohlc: Mapping[str, Any] = raw_ohlc if isinstance(raw_ohlc, Mapping) else {}
        self.open_24h = opt_decimal_float(ohlc.get("open"))
        self.high_24h = opt_decimal_float(ohlc.get("high"))
        self.low_24h = opt_decimal_float(ohlc.get("low"))
        self.prev_close = opt_decimal_float(
            ohlc.get("close") if ohlc.get("close") is not None else item.get("cp")
        )

        raw_depth = item.get("depth")
        depth: Mapping[str, Any] = raw_depth if isinstance(raw_depth, Mapping) else {}
        bids = parse_upstox_depth_side(depth.get("buy"), descending=True)
        asks = parse_upstox_depth_side(depth.get("sell"), descending=False)
        if bids:
            self.bid_price = float(bids[0][0])
            self.bid_volume = float(bids[0][1])
        elif item.get("bid_price") is not None:
            self.bid_price = opt_decimal_float(item.get("bid_price"))
            self.bid_volume = opt_decimal_float(item.get("bid_size"))
        if asks:
            self.ask_price = float(asks[0][0])
            self.ask_volume = float(asks[0][1])
        elif item.get("ask_price") is not None:
            self.ask_price = opt_decimal_float(item.get("ask_price"))
            self.ask_volume = opt_decimal_float(item.get("ask_size"))

        self.all_data = {
            "exchange_name": self.exchange_name,
            "symbol_name": self.symbol_name,
            "ticker_symbol_name": self.ticker_symbol_name,
            "asset_type": self.asset_type,
            "server_time": self.server_time,
            "local_update_time": self.local_update_time,
            "last_price": self.last_price,
            "bid_price": self.bid_price,
            "ask_price": self.ask_price,
            "bid_volume": self.bid_volume,
            "ask_volume": self.ask_volume,
            "open_24h": self.open_24h,
            "high_24h": self.high_24h,
            "low_24h": self.low_24h,
            "prev_close": self.prev_close,
            "vol_24h": self.vol_24h,
            "last_volume": self.last_volume,
            "average_price": self.average_price,
            "open_interest": self.open_interest,
        }
        self.has_been_init_data = True
        return self

    def get_all_data(self) -> dict[str, Any]:
        if not self.has_been_init_data:
            self.init_data()
        return dict(self.all_data or {})

    def get_exchange_name(self) -> str:
        return str(self.exchange_name)

    def get_local_update_time(self) -> float:
        return float(self.local_update_time)

    def get_symbol_name(self) -> str:
        return str(self.symbol_name)

    def get_ticker_symbol_name(self) -> str | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.ticker_symbol_name

    def get_asset_type(self) -> str:
        return str(self.asset_type)

    def get_server_time(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.server_time

    def get_bid_price(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.bid_price

    def get_ask_price(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.ask_price

    def get_bid_volume(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.bid_volume

    def get_ask_volume(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.ask_volume

    def get_last_price(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.last_price

    def get_last_volume(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.last_volume

    def get_open_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.open_24h

    def get_high_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.high_24h

    def get_low_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.low_24h

    def get_vol_24h(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.vol_24h

    def extract_decimals_inr(self) -> dict[str, Decimal | None]:
        """Extract exact `Decimal` INR prices and BBO sizes without float drift."""
        if not self.has_been_init_data:
            self.init_data()
        _sym, item = extract_upstox_quote_item(self.ticker_data, self.symbol_name)

        def _pos_dec(raw_val: Any) -> Decimal | None:
            if raw_val is None or isinstance(raw_val, bool) or str(raw_val).strip() == "":
                return None
            dec = to_decimal(raw_val, default=None)
            return dec if dec > Decimal("0") else None

        raw_depth = item.get("depth")
        depth: Mapping[str, Any] = raw_depth if isinstance(raw_depth, Mapping) else {}
        bids = parse_upstox_depth_side(depth.get("buy"), descending=True)
        asks = parse_upstox_depth_side(depth.get("sell"), descending=False)

        return {
            "last_price": _pos_dec(
                item.get("last_price") if item.get("last_price") is not None else item.get("ltp")
            ),
            "bid_price": bids[0][0] if bids else _pos_dec(item.get("bid_price")),
            "bid_size": bids[0][1] if bids else _pos_dec(item.get("bid_size")),
            "ask_price": asks[0][0] if asks else _pos_dec(item.get("ask_price")),
            "ask_size": asks[0][1] if asks else _pos_dec(item.get("ask_size")),
        }

    def __str__(self) -> str:
        return json.dumps(self.get_all_data())

    def __repr__(self) -> str:
        return self.__str__()
