"""Frozen-safe Upstox v2/v3 Order container (`/order/*` & Portfolio Stream WS).

Maps all 17 official Upstox Order Status Appendix values
(`https://upstox.com/developer/api-documentation/appendix/order-status/`):
- `put order req received`, `validation pending`, `open pending`,
  `after market order req received`, `modify after market order req received`,
  `modify validation pending`, `modify pending`: -> `OrderStatus.SUBMITTED`
- `open`, `trigger pending`, `modified`, `not modified`, `not cancelled`,
  `cancel pending`: -> `OrderStatus.ACCEPTED` (or `PARTIAL` when `filled_quantity > 0`)
- `complete`: -> `OrderStatus.COMPLETED`
- `cancelled`, `cancelled after market order`: -> `OrderStatus.CANCELED`
- `rejected`: -> `OrderStatus.REJECTED`
"""

from __future__ import annotations

import contextlib
import time
from collections.abc import Mapping, Sequence
from decimal import Decimal
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.orders.order import OrderData, OrderStatus

from bt_api_upstox.containers._helpers import (
    decode_upstox_json,
    opt_decimal_float,
    parse_epoch_seconds,
    snapshot_payload,
)
from bt_api_upstox.normalization import to_decimal
from bt_api_upstox.symbol_codec import parse_upstox_symbol

__all__ = [
    "UpstoxOrderData",
    "extract_upstox_order_row",
    "map_upstox_container_order_status",
]

_UPSTOX_CONTAINER_STATUS_MAP: dict[str, OrderStatus] = {
    "put order req received": OrderStatus.SUBMITTED,
    "validation pending": OrderStatus.SUBMITTED,
    "open pending": OrderStatus.SUBMITTED,
    "after market order req received": OrderStatus.SUBMITTED,
    "modify after market order req received": OrderStatus.SUBMITTED,
    "modify validation pending": OrderStatus.SUBMITTED,
    "modify pending": OrderStatus.SUBMITTED,
    "submitted": OrderStatus.SUBMITTED,
    "open": OrderStatus.ACCEPTED,
    "trigger pending": OrderStatus.ACCEPTED,
    "modified": OrderStatus.ACCEPTED,
    "not modified": OrderStatus.ACCEPTED,
    "not cancelled": OrderStatus.ACCEPTED,
    "cancel pending": OrderStatus.ACCEPTED,
    "partial": OrderStatus.PARTIAL,
    "partially_filled": OrderStatus.PARTIAL,
    "complete": OrderStatus.COMPLETED,
    "completed": OrderStatus.COMPLETED,
    "filled": OrderStatus.COMPLETED,
    "traded": OrderStatus.COMPLETED,
    "cancelled": OrderStatus.CANCELED,
    "canceled": OrderStatus.CANCELED,
    "cancelled after market order": OrderStatus.CANCELED,
    "rejected": OrderStatus.REJECTED,
    "expired": OrderStatus.EXPIRED,
}

_TERMINAL_ORDER_STATUS_KEYS: frozenset[str] = frozenset(
    {
        "complete",
        "completed",
        "filled",
        "traded",
        "cancelled",
        "canceled",
        "cancelled after market order",
        "rejected",
        "expired",
    }
)

_ORDER_STAGE_RANK: dict[str, int] = {
    "put order req received": 0,
    "after market order req received": 0,
    "validation pending": 1,
    "open pending": 1,
    "submitted": 1,
    "open": 2,
    "trigger pending": 2,
    "modify after market order req received": 3,
    "modify validation pending": 3,
    "modify pending": 3,
    "modified": 3,
    "not modified": 3,
    "cancel pending": 3,
    "not cancelled": 3,
    "partial": 4,
    "partially_filled": 4,
}


def map_upstox_container_order_status(
    raw_status: Any,
    *,
    filled_qty: float | None = None,
    orig_qty: float | None = None,
    is_place_ack: bool = False,
) -> OrderStatus:
    if raw_status is None or not str(raw_status).strip():
        return OrderStatus.SUBMITTED if is_place_ack else OrderStatus.UNKNOWN
    key = str(raw_status).strip().lower()
    mapped = _UPSTOX_CONTAINER_STATUS_MAP.get(key, OrderStatus.UNKNOWN)
    if (
        mapped in {OrderStatus.SUBMITTED, OrderStatus.ACCEPTED}
        and filled_qty is not None
        and filled_qty > 0.0
    ):
        if orig_qty is not None and orig_qty > 0.0 and filled_qty >= orig_qty:
            return OrderStatus.COMPLETED
        return OrderStatus.PARTIAL
    return mapped


def _order_row_authority_key(
    idx: int, row: Mapping[str, Any]
) -> tuple[int, Decimal, float, int, int]:
    """Rank history rows for the same `order_id` regardless of ascending/descending array order."""
    st = str(row.get("status") or "").strip().lower()
    term_rank = 1 if st in _TERMINAL_ORDER_STATUS_KEYS else 0
    filled_dec = to_decimal(row.get("filled_quantity", row.get("traded_quantity", "0")), "0")
    ts_sec = (
        parse_epoch_seconds(
            row.get("exchange_timestamp")
            or row.get("order_timestamp")
            or row.get("exchange_time")
            or row.get("time_in_micro")
        )
        or 0.0
    )
    stage_rank = 5 if term_rank else _ORDER_STAGE_RANK.get(st, 2)
    return (term_rank, filled_dec, ts_sec, stage_rank, idx)


def _select_most_authoritative_order_row(rows: Sequence[Mapping[str, Any]]) -> Mapping[str, Any]:
    best_idx = max(range(len(rows)), key=lambda i: _order_row_authority_key(i, rows[i]))
    return rows[best_idx]


def extract_upstox_order_row(
    raw: Any,
    *,
    target_order_id: str | None = None,
) -> Mapping[str, Any]:
    """Extract the most authoritative order dict from Upstox REST or Portfolio WS payloads."""
    want = target_order_id.strip() if (target_order_id and target_order_id.strip()) else None
    if isinstance(raw, list):
        rows = [r for r in raw if isinstance(r, Mapping)]
    elif isinstance(raw, Mapping):
        data_val = raw.get("data")
        if isinstance(data_val, list):
            rows = [r for r in data_val if isinstance(r, Mapping)]
        elif isinstance(data_val, Mapping):
            # Upstox V3 Place/Modify/Cancel returns `{"data": {"order_ids": ["240108..."]}}`
            if "order_id" not in data_val and isinstance(data_val.get("order_ids"), list):
                oids = data_val["order_ids"]
                first_oid = str(oids[0]).strip() if oids else ""
                merged = dict(data_val)
                if first_oid:
                    merged["order_id"] = first_oid
                if want and merged.get("order_id") and str(merged["order_id"]).strip() != want:
                    return {}
                return merged
            cand_oid = str(data_val.get("order_id") or "").strip()
            if want and cand_oid and cand_oid != want:
                return {}
            return dict(data_val)
        else:
            cand_oid = str(raw.get("order_id") or "").strip()
            if want and cand_oid and cand_oid != want:
                return {}
            return raw
    else:
        return {}

    if not rows:
        return {}
    if want:
        matched = [r for r in rows if str(r.get("order_id") or "").strip() == want]
        return _select_most_authoritative_order_row(matched) if matched else {}
    if len(rows) > 1 and len({str(r.get("order_id") or "").strip() for r in rows}) == 1:
        return _select_most_authoritative_order_row(rows)
    return rows[0]


class UpstoxOrderData(OrderData):
    """Frozen-safe Upstox v2/v3 order container."""

    def __init__(
        self,
        order_info: Any,
        symbol_name: str,
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        target_order_id: str | None = None,
    ) -> None:
        isolated = snapshot_payload(order_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "UPSTOX"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._target_order_id = target_order_id
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.order_data = decode_upstox_json(
                self.order_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        row = extract_upstox_order_row(self.order_data, target_order_id=self._target_order_id)
        exch = str(row.get("exchange") or "").strip().upper()
        self.order_exchange_id = exch or None

        raw_ikey = str(row.get("instrument_key") or row.get("instrument_token") or "").strip()
        resolved_sym: str | None = None
        if raw_ikey and "|" in raw_ikey:
            with contextlib.suppress(Exception):
                s_seg, s_id = parse_upstox_symbol(raw_ikey)
                resolved_sym = f"{s_seg}|{s_id}"
        self.order_symbol_name = resolved_sym or str(
            row.get("trading_symbol") or row.get("tradingsymbol") or self.symbol_name
        )

        oid = str(row.get("order_id") or "").strip()
        self.order_id = oid or None
        tag_val = str(row.get("tag") or row.get("order_ref_id") or "").strip()
        self.client_order_id = tag_val if (tag_val and tag_val not in {"NA", "None"}) else None

        side_raw = str(row.get("transaction_type") or "").strip().upper()
        if side_raw in {"B", "BUY"}:
            self.order_side = "BUY"
        elif side_raw in {"S", "SELL"}:
            self.order_side = "SELL"
        else:
            self.order_side = None

        otype_raw = str(row.get("order_type") or "").strip().upper()
        if otype_raw == "M":
            otype_raw = "MARKET"
        elif otype_raw == "L":
            otype_raw = "LIMIT"
        self.order_type = otype_raw or None
        self.origin_order_type = str(row.get("product") or "").strip().upper() or None
        self.order_time_in_force = (
            str(row.get("validity") or row.get("duration") or "").strip().upper() or None
        )

        self.order_size = opt_decimal_float(row.get("quantity"))
        raw_filled = (
            row.get("filled_quantity")
            if row.get("filled_quantity") is not None
            else row.get("traded_quantity")
        )
        self.executed_qty = opt_decimal_float(raw_filled)
        self.order_price = opt_decimal_float(row.get("price"))
        self.order_avg_price = opt_decimal_float(row.get("average_price"))
        self.stop_loss_trigger_price = opt_decimal_float(row.get("trigger_price"))

        is_place_ack = bool(self.order_id and "quantity" not in row and "status" not in row)
        self.order_status = map_upstox_container_order_status(
            row.get("status"),
            filled_qty=self.executed_qty,
            orig_qty=self.order_size,
            is_place_ack=is_place_ack,
        )
        self.server_time = parse_epoch_seconds(
            row.get("exchange_timestamp")
            or row.get("order_timestamp")
            or row.get("exchange_time")
            or row.get("time_in_micro")
        )
        self.has_been_init_data = True
        return self
