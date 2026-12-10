"""Frozen-safe Upstox v2/v3 Trade container (`get-trades-for-day` & `/order/trades`)."""

from __future__ import annotations

import contextlib
import time
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base.containers.trades.trade import TradeData

from bt_api_upstox.containers._helpers import (
    decode_upstox_json,
    opt_decimal_float,
    parse_epoch_seconds,
    snapshot_payload,
)
from bt_api_upstox.normalization import to_decimal
from bt_api_upstox.symbol_codec import parse_upstox_symbol

__all__ = [
    "UpstoxTradeData",
    "compute_upstox_trade_fee_inr",
    "extract_upstox_trade_row",
]


def compute_upstox_trade_fee_inr(row: Mapping[str, Any]) -> Decimal:
    """Extract brokerage/charges if present (e.g., `/charges/historical-trades`), else `0`."""
    if row.get("brokerage") is not None or row.get("charges") is not None:
        total = max(Decimal("0"), to_decimal(row.get("brokerage"), "0"))
        raw_charges = row.get("charges")
        if isinstance(raw_charges, Mapping):
            if raw_charges.get("total") is not None:
                return max(Decimal("0"), to_decimal(raw_charges.get("total"), "0"))
            for v in raw_charges.values():
                if isinstance(v, int | float | str | Decimal) and not isinstance(v, bool):
                    total += max(Decimal("0"), to_decimal(v, "0"))
        elif raw_charges is not None:
            total += max(Decimal("0"), to_decimal(raw_charges, "0"))
        return total
    return Decimal("0")


def extract_upstox_trade_row(
    raw: Any,
    *,
    target_trade_id: str | None = None,
) -> Mapping[str, Any]:
    if isinstance(raw, list):
        rows = [r for r in raw if isinstance(r, Mapping)]
    elif isinstance(raw, Mapping):
        data_val = raw.get("data")
        if isinstance(data_val, list):
            rows = [r for r in data_val if isinstance(r, Mapping)]
        elif isinstance(data_val, Mapping):
            return dict(data_val)
        else:
            return raw
    else:
        return {}

    if not rows:
        return {}
    if target_trade_id:
        want = target_trade_id.strip()
        for row in rows:
            tid = str(row.get("trade_id") or "").strip()
            if tid == want:
                return row
        return {}
    return rows[0]


class UpstoxTradeData(TradeData):
    """Frozen-safe Upstox v2/v3 execution fill/trade container."""

    def __init__(
        self,
        trade_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        target_trade_id: str | None = None,
    ) -> None:
        isolated = snapshot_payload(trade_info)
        super().__init__(
            isolated,
            has_been_json_encoded=has_been_json_encoded,
            symbol_name=symbol_name,
            asset_type=asset_type,
        )
        self.exchange_name = "UPSTOX"
        self.local_update_time = time.time()
        self._target_trade_id = target_trade_id
        self.has_been_init_data = False

    def init_data(self) -> UpstoxTradeData:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.trade_data = decode_upstox_json(
                self.trade_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        row = extract_upstox_trade_row(self.trade_data, target_trade_id=self._target_trade_id)
        raw_ikey = str(row.get("instrument_key") or row.get("instrument_token") or "").strip()
        resolved_sym: str | None = None
        if raw_ikey and "|" in raw_ikey:
            with contextlib.suppress(Exception):
                s_seg, s_id = parse_upstox_symbol(raw_ikey)
                resolved_sym = f"{s_seg}|{s_id}"
        self.trade_symbol_name = resolved_sym or str(
            row.get("trading_symbol")
            or row.get("tradingsymbol")
            or row.get("scrip_name")
            or self.symbol_name
            or ""
        )

        tid = str(row.get("trade_id") or "").strip()
        oid = str(row.get("order_id") or "").strip()
        self.trade_id = tid if (tid and tid != "0") else (f"{oid}:fill" if oid else None)
        self.order_id = oid or None
        side_raw = str(row.get("transaction_type") or "").strip().upper()
        if side_raw in {"B", "BUY"}:
            self.trade_side = "BUY"
        elif side_raw in {"S", "SELL"}:
            self.trade_side = "SELL"
        else:
            self.trade_side = side_raw or None
        self.trade_type = str(row.get("product") or "").strip().upper() or None
        self.trade_price = opt_decimal_float(
            row.get("average_price") if row.get("average_price") is not None else row.get("price")
        )
        self.trade_volume = opt_decimal_float(row.get("quantity"))
        self.trade_time = parse_epoch_seconds(
            row.get("exchange_timestamp") or row.get("order_timestamp") or row.get("trade_date")
        )
        self.server_time = self.trade_time
        self.trade_fee = float(compute_upstox_trade_fee_inr(row))
        self.trade_fee_symbol = "INR"
        self.has_been_init_data = True
        return self
