"""Frozen-safe Upstox v2/v3 Position & Holding container (`short-term-positions`, `holdings`).

Official Upstox v2 Portfolio schemas:
- `GET /v2/portfolio/short-term-positions`:
  `exchange`, `multiplier`, `value`, `pnl`, `product` (`I`/`D`/`CO`/`MTF`),
  `instrument_token` (`NSE_EQ|INE848E01016`), `average_price`, `buy_value`, `overnight_quantity`,
  `day_buy_value`, `day_buy_price`, `overnight_buy_amount`, `overnight_buy_quantity`,
  `day_buy_quantity`, `day_sell_value`, `day_sell_price`, `overnight_sell_amount`,
  `overnight_sell_quantity`, `day_sell_quantity`, `quantity` (signed net quantity),
  `last_price`, `unrealised`, `realised`, `sell_value`, `trading_symbol` / `tradingsymbol`,
  `close_price`, `buy_price`, `sell_price`.
- `GET /v2/portfolio/long-term-holdings`:
  `isin`, `cnc_used_quantity`, `collateral_type`, `company_name`, `haircut`, `product` (`D`),
  `quantity`, `t1_quantity`, `trading_symbol` / `tradingsymbol`, `last_price`, `close_price`,
  `pnl`, `day_change`, `day_change_percentage`, `instrument_token`, `average_price`,
  `collateral_quantity`, `collateral_update_quantity`, `exchange`.
"""

from __future__ import annotations

import contextlib
import time
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.positions.position import PositionData

from bt_api_upstox.containers._helpers import (
    decode_upstox_json,
    opt_decimal_float,
    snapshot_payload,
)
from bt_api_upstox.normalization import to_decimal
from bt_api_upstox.symbol_codec import parse_upstox_symbol

__all__ = [
    "UpstoxPositionData",
    "extract_upstox_position_row",
    "resolve_upstox_row_instrument_key",
]


def extract_upstox_position_row(
    raw: Any,
    *,
    target_symbol: str | None = None,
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
    clean_target = str(target_symbol or "").strip()
    if clean_target:
        want_canon: str | None = None
        if "|" in clean_target:
            with contextlib.suppress(Exception):
                s_seg, s_id = parse_upstox_symbol(clean_target)
                want_canon = f"{s_seg}|{s_id}"
        want_upper = clean_target.upper()
        for row in rows:
            row_ikey = resolve_upstox_row_instrument_key(row)
            if want_canon is not None and row_ikey == want_canon:
                return row
            tsym = str(row.get("trading_symbol") or row.get("tradingsymbol") or "").strip().upper()
            if row_ikey.upper() == want_upper or tsym == want_upper:
                return row
        return {}
    return rows[0]


def resolve_upstox_row_instrument_key(
    row: Mapping[str, Any],
    *,
    fallback_symbol: str = "",
) -> str:
    raw_ikey = str(row.get("instrument_key") or row.get("instrument_token") or "").strip()
    if raw_ikey and "|" in raw_ikey:
        with contextlib.suppress(Exception):
            seg, ident = parse_upstox_symbol(raw_ikey)
            return f"{seg}|{ident}"
    isin = str(row.get("isin") or "").strip().upper()
    exch = str(row.get("exchange") or "NSE").strip().upper()
    if isin:
        seg_prefix = "BSE_EQ" if exch == "BSE" else "NSE_EQ"
        return f"{seg_prefix}|{isin}"
    return fallback_symbol


class UpstoxPositionData(PositionData):
    """Frozen-safe Upstox v2/v3 trading position & demat holding container."""

    def __init__(
        self,
        position_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
    ) -> None:
        isolated = snapshot_payload(position_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "UPSTOX"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.position_data = decode_upstox_json(
                self.position_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        row = extract_upstox_position_row(self.position_data, target_symbol=self.symbol_name)
        self.position_symbol_name = resolve_upstox_row_instrument_key(
            row, fallback_symbol=self.symbol_name or ""
        )
        self.margin_type = str(row.get("product") or "D").strip().upper() or None

        has_intraday_fields = (
            "day_buy_quantity" in row or "day_sell_quantity" in row or "overnight_quantity" in row
        )
        is_holding = (
            str(row.get("update_type") or "").strip().lower() == "holding"
            or "t1_quantity" in row
            or "cnc_used_quantity" in row
            or ("isin" in row and not has_intraday_fields and (self.margin_type in {"D", "CNC"}))
        )
        if is_holding:
            base_qty = to_decimal(row.get("quantity"), "0")
            t1_qty = to_decimal(row.get("t1_quantity"), "0")
            total_qty = base_qty + max(Decimal("0"), t1_qty)
            self.position_volume = float(abs(total_qty))
            self.position_side = "LONG" if total_qty > Decimal("0") else "NET"
            self.avg_price = opt_decimal_float(row.get("average_price"))
            self.mark_price = opt_decimal_float(row.get("last_price"))
            if row.get("pnl") is not None:
                self.position_unrealized_pnl = opt_decimal_float(row.get("pnl"))
            elif (
                total_qty > Decimal("0")
                and self.avg_price is not None
                and self.mark_price is not None
            ):
                ltp_dec = to_decimal(row.get("last_price"), "0")
                avg_dec = to_decimal(row.get("average_price"), "0")
                self.position_unrealized_pnl = float((ltp_dec - avg_dec) * total_qty)
            self.position_id = str(row.get("isin") or self.position_symbol_name)
            self.has_been_init_data = True
            return self

        # Short-term / MTF Position
        net_qty = to_decimal(row.get("quantity"), "0")
        self.position_volume = float(abs(net_qty))
        if net_qty == Decimal("0"):
            self.position_side = "NET"
        elif net_qty > Decimal("0"):
            self.position_side = "LONG"
        else:
            self.position_side = "SHORT"

        avg_px = opt_decimal_float(row.get("average_price"))
        if avg_px is not None and avg_px > 0:
            self.avg_price = avg_px
        elif self.position_side == "SHORT":
            self.avg_price = opt_decimal_float(
                row.get("sell_price")
                if row.get("sell_price") is not None
                else row.get("day_sell_price")
            )
        else:
            self.avg_price = opt_decimal_float(
                row.get("buy_price")
                if row.get("buy_price") is not None
                else row.get("day_buy_price")
            )

        self.mark_price = opt_decimal_float(row.get("last_price"))
        self.position_unrealized_pnl = opt_decimal_float(
            row.get("unrealised") if row.get("unrealised") is not None else row.get("pnl")
        )
        self.position_realized_pnl = opt_decimal_float(row.get("realised"))
        self.position_id = f"{self.position_symbol_name}:{self.margin_type or 'I'}"
        self.has_been_init_data = True
        return self
