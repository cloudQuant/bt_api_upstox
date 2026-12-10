"""Frozen-safe Upstox v2/v3 Market Depth (`/market-quote/quotes` & Protobuf WS D5/D30) container."""

from __future__ import annotations

import time
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.orderbooks.orderbook import OrderBookData

from bt_api_upstox.containers._helpers import (
    decode_upstox_json,
    extract_upstox_quote_item,
    snapshot_payload,
)
from bt_api_upstox.normalization import to_decimal

__all__ = [
    "UpstoxOrderBookData",
    "parse_upstox_depth_side",
]


def parse_upstox_depth_side(
    levels: Any,
    *,
    descending: bool,
) -> tuple[tuple[Decimal, Decimal, int], ...]:
    """Parse, filter zero-padded slots, aggregate duplicate prices, and sort Upstox depth levels.

    Official Upstox v2 `GET /market-quote/quotes` depth format:
    `"depth": {"buy": [{"quantity": 1200, "price": 12.96, "orders": 4}, ...], "sell": [...]}`
    Upstox pads empty levels with `{"quantity": 0, "price": 0.0, "orders": 0}` (filtered).
    Also supports Protobuf WS `bidAskQuote` entries (`bidQ`/`bidP`/`askQ`/`askP`).
    """
    if not isinstance(levels, list | tuple):
        return ()
    aggregated: dict[Decimal, tuple[Decimal, int]] = {}
    for item in levels:
        if isinstance(item, Mapping):
            raw_px = item.get("price")
            raw_qty = item.get("quantity")
            raw_orders = item.get("orders", 0)
        elif isinstance(item, list | tuple) and len(item) >= 2:
            raw_px, raw_qty = item[0], item[1]
            raw_orders = item[2] if len(item) >= 3 else 0
        else:
            continue
        if raw_px is None or raw_qty is None:
            continue
        px = to_decimal(raw_px, "0")
        qty = to_decimal(raw_qty, "0")
        orders = int(to_decimal(raw_orders, "0"))
        if px <= Decimal("0") or qty <= Decimal("0"):
            continue
        prev_qty, prev_orders = aggregated.get(px, (Decimal("0"), 0))
        aggregated[px] = (prev_qty + qty, prev_orders + max(0, orders))

    sorted_prices = sorted(aggregated.keys(), reverse=descending)
    return tuple((px, aggregated[px][0], aggregated[px][1]) for px in sorted_prices)


class UpstoxOrderBookData(OrderBookData):
    """Frozen-safe Upstox D5 / D30 Market Depth container."""

    def __init__(
        self,
        order_book_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
    ) -> None:
        isolated = snapshot_payload(order_book_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "UPSTOX"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self.has_been_init_data = False

    def _extract_depth_dict(self) -> tuple[str | None, Mapping[str, Any]]:
        resolved_sym, item = extract_upstox_quote_item(self.order_book_data, self.symbol_name or "")
        if isinstance(item.get("depth"), Mapping):
            return resolved_sym, item["depth"]
        if "buy" in item or "sell" in item:
            return resolved_sym, item
        if isinstance(self.order_book_data, Mapping) and (
            "buy" in self.order_book_data or "sell" in self.order_book_data
        ):
            return resolved_sym, self.order_book_data
        return resolved_sym, {}

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.order_book_data = decode_upstox_json(
                self.order_book_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        resolved_sym, depth_map = self._extract_depth_dict()
        self.order_book_symbol_name = resolved_sym or self.symbol_name

        bids = parse_upstox_depth_side(depth_map.get("buy"), descending=True)
        asks = parse_upstox_depth_side(depth_map.get("sell"), descending=False)

        self.bid_price_list = [float(px) for px, _qty, _cnt in bids]
        self.bid_volume_list = [float(qty) for _px, qty, _cnt in bids]
        self.bid_trade_nums = [cnt for _px, _qty, cnt in bids]
        self.ask_price_list = [float(px) for px, _qty, _cnt in asks]
        self.ask_volume_list = [float(qty) for _px, qty, _cnt in asks]
        self.ask_trade_nums = [cnt for _px, _qty, cnt in asks]
        self.has_been_init_data = True
        return self

    def get_bid_price_list(self) -> list[float] | None:
        if not self.has_been_init_data:
            self.init_data()
        return list(self.bid_price_list) if self.bid_price_list is not None else None

    def get_ask_price_list(self) -> list[float] | None:
        if not self.has_been_init_data:
            self.init_data()
        return list(self.ask_price_list) if self.ask_price_list is not None else None

    def get_bid_volume_list(self) -> list[float] | None:
        if not self.has_been_init_data:
            self.init_data()
        return list(self.bid_volume_list) if self.bid_volume_list is not None else None

    def get_ask_volume_list(self) -> list[float] | None:
        if not self.has_been_init_data:
            self.init_data()
        return list(self.ask_volume_list) if self.ask_volume_list is not None else None

    def get_bid_trade_nums(self) -> list[int] | None:
        if not self.has_been_init_data:
            self.init_data()
        return list(self.bid_trade_nums) if self.bid_trade_nums is not None else None

    def get_ask_trade_nums(self) -> list[int] | None:
        if not self.has_been_init_data:
            self.init_data()
        return list(self.ask_trade_nums) if self.ask_trade_nums is not None else None

    def extract_decimal_levels(
        self,
    ) -> tuple[tuple[tuple[Decimal, Decimal], ...], tuple[tuple[Decimal, Decimal], ...]]:
        """Return exact `(bids, asks)` tuples in INR `Decimal` without float loss."""
        if not self.has_been_init_data:
            self.init_data()
        _sym, depth_map = self._extract_depth_dict()
        bids = parse_upstox_depth_side(depth_map.get("buy"), descending=True)
        asks = parse_upstox_depth_side(depth_map.get("sell"), descending=False)
        return (
            tuple((px, qty) for px, qty, _ in bids),
            tuple((px, qty) for px, qty, _ in asks),
        )
