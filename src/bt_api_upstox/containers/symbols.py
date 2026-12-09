"""Frozen-safe Upstox BOD Instrument specification container (`complete.json` / `complete.csv`)."""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any

from bt_api_base.containers.symbols.symbol import SymbolData

from bt_api_upstox.containers._helpers import decode_upstox_json, snapshot_payload
from bt_api_upstox.instrument_rules import project_single_upstox_instrument_row

__all__ = ["UpstoxSymbolData"]


def _extract_instrument_row(
    raw: Any,
    *,
    target_instrument_key: str | None = None,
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
    if target_instrument_key:
        want = target_instrument_key.strip().upper()
        for row in rows:
            cand = str(row.get("instrument_key") or row.get("instrument_token") or "").strip()
            if cand.upper() == want:
                return row
        return {}
    return rows[0]


class UpstoxSymbolData(SymbolData):
    """Frozen-safe Upstox BOD instrument specification container."""

    def __init__(
        self,
        symbol_info: Any,
        has_been_json_encoded: bool = False,
        *,
        asset_type: str = "STK",
        target_instrument_key: str | None = None,
        tick_in_paisa: bool | None = None,
    ) -> None:
        isolated = snapshot_payload(symbol_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "UPSTOX"
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._target_instrument_key = target_instrument_key
        self._tick_in_paisa = tick_in_paisa
        self.symbol_data: Any = isolated if has_been_json_encoded else None
        self.has_been_init_data = False

    def init_data(self) -> UpstoxSymbolData:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.symbol_data = decode_upstox_json(
                self.symbol_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        row = _extract_instrument_row(
            self.symbol_data, target_instrument_key=self._target_instrument_key
        )
        spec = project_single_upstox_instrument_row(
            row, market_type=self.asset_type, tick_in_paisa=self._tick_in_paisa
        )
        if spec is not None:
            self.symbol_name = spec.instrument_id.canonical_symbol
            self.base_asset = spec.instrument_id.base_ccy
            self.price_unit = float(spec.tick_size)
            self.qty_unit = float(spec.lot_size)
            self.min_qty = float(spec.min_qty)
            self.max_qty = float(spec.max_qty) if spec.max_qty is not None else None
            self.contract_multiplier = float(spec.contract_multiplier)
        else:
            self.symbol_name = str(row.get("instrument_key") or "")
            self.base_asset = (
                str(row.get("trading_symbol") or row.get("tradingsymbol") or "").strip() or None
            )
            self.price_unit = 0.05
            self.qty_unit = 1.0
            self.min_qty = 1.0
            self.max_qty = None
            self.contract_multiplier = 1.0

        self.quote_asset = "INR"
        self.fee_currency = "INR"
        self.order_types = ("MARKET", "LIMIT", "SL", "SL-M")
        self.time_in_force = ("DAY", "IOC")
        self.has_been_init_data = True
        return self
