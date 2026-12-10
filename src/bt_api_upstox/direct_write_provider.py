"""Single-attempt `DirectWriteProviderPort` for Upstox API v2/v3 (`UPSTOX___STK`).

Enforces L0 write-safety and Upstox API v2/v3 invariants:
1. Atomically consumes `WriteAdmissionGrant.consume(expected_generation=...)` ONCE before wire I/O.
2. Blocks read-only `analytics_token` / `extended_token` before wire I/O (`UDAPI100067` /
   `WriteAdmissionDeniedError`).
3. Never fabricates `FILLED` on `POST /v2/order/place` acks: official Upstox `POST /order/place`
   returns `{"status": "success", "data": {"order_id": "240108010445130"}}`, projected honestly as
   `OrderLifecycleStatus.SUBMITTED` with `filled_quantity = Decimal("0")`.
4. Supports atomic order modification via `PUT /v2/order/modify` (`amend_atomic`), resolving
   `order_id` from tracked `client_order_id` or `GET /v2/order/history?tag=<tag>` when omitted.
5. Supports single-order cancellation via `DELETE /v2/order/cancel?order_id=<order_id>`, while
   failing closed on `cancel_all` because Upstox's `DELETE /v2/order/multi/cancel` caps batches at
   10 orders and `POST /v2/order/positions/exit` liquidates positions.
6. Maps `AmbiguousWriteError`, post-wire timeouts/5xx, and `UDAPI100500` to
   `WriteStatus.EXECUTION_UNKNOWN` (`execution_unknown=True`) without retrying.
"""

from __future__ import annotations

import contextlib
import inspect
import json
import threading
from collections import OrderedDict
from collections.abc import Callable, Mapping
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from bt_api_base.contracts.errors import (
    AmbiguousWriteError,
    CapabilityNotSupportedError,
    ContractError,
    UnsupportedQuantityConversionError,
    WriteAdmissionDeniedError,
)
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    InstrumentSpec,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderSnapshot,
    OrderType,
    PositionEffect,
    QuantityUnit,
    TimeInForce,
)
from bt_api_base.contracts.write_safety import (
    NativeOrderIdentity,
    WriteAdmissionGrant,
    WriteOutcome,
    WriteStatus,
)
from bt_api_base.error import UnifiedRateLimitError
from bt_api_base.exceptions import RequestFailedError

from bt_api_upstox.containers import extract_upstox_order_row
from bt_api_upstox.errors import (
    classify_upstox_error,
    extract_upstox_error_from_exception,
    is_upstox_payload_error,
    redact_upstox_sensitive_data,
)
from bt_api_upstox.feeds.stock import UpstoxRequestDataStock
from bt_api_upstox.normalization import (
    derive_upstox_order_tag,
    normalize_upstox_order_type,
    normalize_upstox_product_code,
    parse_upstox_timestamp_utc,
    resolve_upstox_order_quantity,
    to_decimal,
    validate_upstox_quantity_unit,
    validate_upstox_sl_price_order,
)
from bt_api_upstox.symbol_codec import UpstoxSymbolCodec, is_commodity_lot_segment

__all__ = [
    "UPSTOX_MAX_CLIENT_ORDER_ID_LEN",
    "UPSTOX_MAX_TRACKED_ORDERS",
    "UpstoxDirectWriteProvider",
    "create_upstox_direct_write_provider",
    "map_upstox_lifecycle_status",
    "project_upstox_order_snapshot",
]

UPSTOX_MAX_CLIENT_ORDER_ID_LEN = 128
UPSTOX_MAX_TRACKED_ORDERS = 10_000
_ACTIVE_STATUSES: frozenset[OrderLifecycleStatus] = frozenset(
    {
        OrderLifecycleStatus.SUBMITTED,
        OrderLifecycleStatus.OPEN,
        OrderLifecycleStatus.PARTIALLY_FILLED,
    }
)
_ALLOWED_RAW_WRITES: frozenset[str] = frozenset(
    {
        "place_order",
        "make_order",
        "modify_order",
        "cancel_order",
        "place_multi_order",
        "cancel_multi_order",
        "exit_all_positions",
        "place_gtt_order",
        "modify_gtt_order",
        "cancel_gtt_order",
        "convert_position",
        "update_kill_switch",
        "update_user_ip",
    }
)


def _clean_id(raw: object) -> str | None:
    if raw is None or isinstance(raw, bool):
        return None
    text = str(raw).strip()
    return text if (text and text not in {"NA", "None"}) else None


def map_upstox_lifecycle_status(
    raw_status: Any,
    *,
    filled_qty: Decimal,
    orig_qty: Decimal,
    is_place_ack: bool = False,
) -> OrderLifecycleStatus:
    """Map all 17 official Upstox Order Status Appendix values to L0 `OrderLifecycleStatus`."""
    if raw_status is None or not str(raw_status).strip():
        return OrderLifecycleStatus.SUBMITTED if is_place_ack else OrderLifecycleStatus.OPEN

    text = str(raw_status).strip().lower()
    if text in {"cancelled", "canceled", "cancelled after market order"}:
        return OrderLifecycleStatus.CANCELED
    if text in {"complete", "completed", "filled", "traded"}:
        return OrderLifecycleStatus.FILLED
    if text in {"partial", "partially_filled"}:
        return OrderLifecycleStatus.PARTIALLY_FILLED
    if text in {"rejected", "failed", "error"}:
        return OrderLifecycleStatus.REJECTED
    if text == "expired":
        return OrderLifecycleStatus.EXPIRED
    if text in {
        "put order req received",
        "validation pending",
        "open pending",
        "after market order req received",
        "modify after market order req received",
        "modify validation pending",
        "modify pending",
        "submitted",
    }:
        if filled_qty > Decimal("0"):
            if orig_qty > Decimal("0") and filled_qty >= orig_qty:
                return OrderLifecycleStatus.FILLED
            return OrderLifecycleStatus.PARTIALLY_FILLED
        return OrderLifecycleStatus.SUBMITTED
    if text in {
        "open",
        "trigger pending",
        "modified",
        "not modified",
        "not cancelled",
        "cancel pending",
    }:
        if filled_qty > Decimal("0"):
            if orig_qty > Decimal("0") and filled_qty >= orig_qty:
                return OrderLifecycleStatus.FILLED
            return OrderLifecycleStatus.PARTIALLY_FILLED
        return OrderLifecycleStatus.OPEN
    return OrderLifecycleStatus.SUBMITTED if is_place_ack else OrderLifecycleStatus.OPEN


def _map_order_type(raw_type: Any, fallback: OrderType | None = None) -> OrderType:
    text = str(raw_type or "").strip().upper()
    if text in {"LIMIT", "L"}:
        return OrderType.LIMIT
    if text in {"MARKET", "M"}:
        return OrderType.MARKET
    if text in {"SL", "SL-L", "STOP_LIMIT", "STOP_LOSS"}:
        return OrderType.STOP_LIMIT
    if text in {"SL-M", "SLM", "STOP_MARKET", "STOP_LOSS_MARKET"}:
        return OrderType.STOP_MARKET
    return fallback if fallback is not None else OrderType.LIMIT


def project_upstox_order_snapshot(
    payload: Any,
    *,
    route: str,
    account_id: str,
    codec: UpstoxSymbolCodec,
    symbol_fallback: str,
    fallback_order_id: str | None = None,
    client_order_id: str | None = None,
    strategy_id: str | None = None,
    fallback_side: OrderSide = OrderSide.BUY,
    fallback_order_type: OrderType | None = None,
    fallback_qty: Decimal | None = None,
    fallback_quantity_unit: QuantityUnit | None = None,
    fallback_price: Decimal | None = None,
    fallback_filled_qty: Decimal | None = None,
    fallback_avg_fill_price: Decimal | None = None,
    fallback_disclosed_qty: int | None = None,
    position_effect: PositionEffect = PositionEffect.AUTO,
    force_status: OrderLifecycleStatus | None = None,
    is_place_ack: bool = False,
) -> OrderSnapshot:
    """Project an Upstox v2/v3 order ack, book/details/history row, or Portfolio WS update."""
    row = extract_upstox_order_row(payload, target_order_id=fallback_order_id)
    raw_ikey = str(row.get("instrument_key") or row.get("instrument_token") or "").strip()
    canon_sym = ""
    if raw_ikey and "|" in raw_ikey:
        with contextlib.suppress(Exception):
            canon_sym = codec.to_canonical_symbol(raw_ikey)
    if not canon_sym:
        canon_sym = codec.to_canonical_symbol(symbol_fallback)

    oid = (
        _clean_id(row.get("order_id"))
        or (_clean_id(payload.get("order_id")) if isinstance(payload, Mapping) else None)
        or _clean_id(fallback_order_id)
        or ""
    )
    tag_val = _clean_id(row.get("tag"))
    eff_coid = client_order_id or tag_val

    side_raw = str(row.get("transaction_type") or "").strip().upper()
    if side_raw in {"SELL", "S"}:
        side = OrderSide.SELL
    elif side_raw in {"BUY", "B"}:
        side = OrderSide.BUY
    else:
        side = fallback_side

    o_type = _map_order_type(row.get("order_type"), fallback_order_type)

    raw_orig = row.get("quantity")
    orig_qty = (
        to_decimal(raw_orig, "0")
        if raw_orig is not None
        else (fallback_qty if fallback_qty is not None else Decimal("0"))
    )

    raw_filled = (
        row.get("filled_quantity")
        if row.get("filled_quantity") is not None
        else row.get("traded_quantity")
    )
    filled_qty = (
        to_decimal(raw_filled, "0")
        if raw_filled is not None
        else (fallback_filled_qty if fallback_filled_qty is not None else Decimal("0"))
    )

    price: Decimal | None = None
    if row.get("price") is not None:
        px_dec = to_decimal(row.get("price"), "0")
        if px_dec > Decimal("0"):
            price = px_dec
    if price is None and fallback_price is not None and fallback_price > Decimal("0"):
        price = fallback_price

    avg_fill_px: Decimal | None = None
    if row.get("average_price") is not None:
        avg_dec = to_decimal(row.get("average_price"), "0")
        if avg_dec > Decimal("0"):
            avg_fill_px = avg_dec
    if (
        avg_fill_px is None
        and fallback_avg_fill_price is not None
        and fallback_avg_fill_price > Decimal("0")
    ):
        avg_fill_px = fallback_avg_fill_price

    status = (
        force_status
        if force_status is not None
        else map_upstox_lifecycle_status(
            row.get("status"),
            filled_qty=filled_qty,
            orig_qty=orig_qty,
            is_place_ack=is_place_ack,
        )
    )

    ts_raw = (
        row.get("exchange_timestamp")
        or row.get("order_timestamp")
        or row.get("exchange_time")
        or row.get("time_in_micro")
    )
    updated_at = parse_upstox_timestamp_utc(ts_raw) if ts_raw is not None else datetime.now(UTC)

    extensions: dict[str, Any] = {"exchange": "UPSTOX"}
    if row.get("exchange"):
        extensions["market_exchange"] = str(row["exchange"]).strip().upper()
    if row.get("product"):
        extensions["product"] = str(row["product"]).strip().upper()
    if row.get("validity"):
        extensions["validity"] = str(row["validity"]).strip().upper()
    if row.get("disclosed_quantity") is not None:
        extensions["disclosed_quantity"] = int(to_decimal(row.get("disclosed_quantity"), "0"))
    elif fallback_disclosed_qty is not None and fallback_disclosed_qty > 0:
        extensions["disclosed_quantity"] = fallback_disclosed_qty
    if tag_val:
        extensions["tag"] = tag_val
    if row.get("exchange_order_id"):
        extensions["exchange_order_id"] = str(row["exchange_order_id"]).strip()
    if row.get("status_message"):
        extensions["status_message"] = str(row["status_message"]).strip()
    if isinstance(payload, Mapping) and isinstance(payload.get("metadata"), Mapping):
        lat = payload["metadata"].get("latency")
        if lat is not None:
            extensions["latency_ms"] = lat

    return OrderSnapshot(
        route=route,
        account_id=account_id,
        symbol=canon_sym,
        order_id=oid,
        client_order_id=eff_coid,
        side=side,
        order_type=o_type,
        status=status,
        quantity=orig_qty,
        filled_quantity=filled_qty,
        quantity_unit=(
            fallback_quantity_unit
            if fallback_quantity_unit is not None
            else ("lots" if is_commodity_lot_segment(canon_sym) else "shares")
        ),
        price=price,
        avg_fill_price=avg_fill_px,
        position_effect=position_effect,
        strategy_id=strategy_id,
        updated_at_utc=updated_at,
        venue_extensions=extensions,
    )


class UpstoxDirectWriteProvider:
    """Single-attempt Upstox v2/v3 writer implementing L0 `DirectWriteProviderPort`."""

    def __init__(
        self,
        feed: UpstoxRequestDataStock | None = None,
        *,
        route: str = "UPSTOX___STK",
        max_tracked_orders: int = UPSTOX_MAX_TRACKED_ORDERS,
        spec_resolver: Callable[[str], InstrumentSpec | None] | None = None,
    ) -> None:
        self.route = str(route or "UPSTOX___STK").strip().upper()
        self._feed = feed if feed is not None else UpstoxRequestDataStock(exchange_name=self.route)
        self.execution_ids_trading_day_scoped: bool = False
        self._codec = UpstoxSymbolCodec("STK")
        self._spec_resolver = spec_resolver
        self._lock = threading.RLock()
        self._generation = 1
        self._seq = 0
        self._max_tracked_orders = max(16, int(max_tracked_orders))
        self._order_id_by_coid: OrderedDict[str, str] = OrderedDict()
        self._order_id_by_acct_coid: OrderedDict[tuple[str, str], str] = OrderedDict()
        self._order_id_by_tag: OrderedDict[tuple[str, str], str] = OrderedDict()
        self._coid_by_order_id: OrderedDict[str, str] = OrderedDict()
        self._strategy_by_order_id: OrderedDict[str, str | None] = OrderedDict()
        self._last_order_by_id: OrderedDict[str, OrderSnapshot] = OrderedDict()

    @property
    def feed(self) -> UpstoxRequestDataStock:
        return self._feed

    def current_session_generation(self) -> int:
        with self._lock:
            return self._generation

    def bump_session_generation(self) -> int:
        with self._lock:
            self._generation += 1
            return self._generation

    def reserve_native_identity(
        self,
        *,
        account_id: str,
        client_order_id: str | None = None,
    ) -> NativeOrderIdentity:
        with self._lock:
            self._seq += 1
            coid = client_order_id or f"UPX-{self._seq:08d}"
            return NativeOrderIdentity(
                route=self.route,
                account_id=account_id,
                client_order_id=coid,
                execution_ids_trading_day_scoped=False,
            )

    def lookup_venue_order_id(
        self,
        client_order_id: str,
        *,
        account_id: str | None = None,
    ) -> str | None:
        with self._lock:
            if account_id is not None:
                found = self._order_id_by_acct_coid.get((account_id, client_order_id))
                if found is not None:
                    return found
                tag = derive_upstox_order_tag(client_order_id)
                if tag:
                    return self._order_id_by_tag.get((account_id, tag))
                return None
            return self._order_id_by_coid.get(client_order_id)

    def lookup_client_order_id(
        self,
        venue_order_id: str,
        *,
        tag: str | None = None,
        account_id: str | None = None,
    ) -> str | None:
        with self._lock:
            coid = self._coid_by_order_id.get(str(venue_order_id))
            if coid is not None:
                return coid
            if tag and account_id:
                oid = self._order_id_by_tag.get((account_id, tag))
                if oid is not None:
                    return self._coid_by_order_id.get(oid)
            return tag

    def lookup_strategy_id(self, venue_order_id: str) -> str | None:
        with self._lock:
            return self._strategy_by_order_id.get(str(venue_order_id))

    def lookup_tracked_order(
        self,
        *,
        order_id: str | None = None,
        client_order_id: str | None = None,
        account_id: str | None = None,
    ) -> OrderSnapshot | None:
        oid_clean = _clean_id(order_id)
        with self._lock:
            found: OrderSnapshot | None = None
            if oid_clean is not None and oid_clean in self._last_order_by_id:
                found = self._last_order_by_id[oid_clean]
            elif client_order_id:
                oid = self.lookup_venue_order_id(client_order_id, account_id=account_id)
                if oid is not None:
                    found = self._last_order_by_id.get(oid)
            if found is not None and account_id is not None and found.account_id != account_id:
                return None
            return found

    def _record_tracked_order(
        self,
        *,
        oid_str: str,
        coid_str: str,
        tag_str: str,
        snap: OrderSnapshot,
        strategy_id: str | None,
    ) -> None:
        acct_key = (snap.account_id, coid_str)
        with self._lock:
            self._order_id_by_coid[coid_str] = oid_str
            self._order_id_by_coid.move_to_end(coid_str)
            self._order_id_by_acct_coid[acct_key] = oid_str
            self._order_id_by_acct_coid.move_to_end(acct_key)
            if tag_str:
                tag_key = (snap.account_id, tag_str)
                self._order_id_by_tag[tag_key] = oid_str
                self._order_id_by_tag.move_to_end(tag_key)
            self._coid_by_order_id[oid_str] = coid_str
            self._coid_by_order_id.move_to_end(oid_str)
            self._last_order_by_id[oid_str] = snap
            self._last_order_by_id.move_to_end(oid_str)
            if strategy_id is not None:
                self._strategy_by_order_id[oid_str] = strategy_id
                self._strategy_by_order_id.move_to_end(oid_str)

            while len(self._coid_by_order_id) > self._max_tracked_orders:
                evict_oid = next(
                    (
                        cand
                        for cand in self._coid_by_order_id
                        if (s := self._last_order_by_id.get(cand)) is None
                        or s.status not in _ACTIVE_STATUSES
                    ),
                    None,
                )
                if evict_oid is not None:
                    evicted_oid = evict_oid
                    evicted_coid = self._coid_by_order_id.pop(evicted_oid)
                else:
                    evicted_oid, evicted_coid = self._coid_by_order_id.popitem(last=False)
                evicted_snap = self._last_order_by_id.pop(evicted_oid, None)
                self._strategy_by_order_id.pop(evicted_oid, None)
                if self._order_id_by_coid.get(evicted_coid) == evicted_oid:
                    self._order_id_by_coid.pop(evicted_coid, None)
                if evicted_snap is not None:
                    ev_acct = (evicted_snap.account_id, evicted_coid)
                    if self._order_id_by_acct_coid.get(ev_acct) == evicted_oid:
                        self._order_id_by_acct_coid.pop(ev_acct, None)
                    for cand_tag in {
                        str(evicted_snap.venue_extensions.get("tag") or "").strip(),
                        derive_upstox_order_tag(evicted_coid),
                    }:
                        if cand_tag:
                            t_key = (evicted_snap.account_id, cand_tag)
                            if self._order_id_by_tag.get(t_key) == evicted_oid:
                                self._order_id_by_tag.pop(t_key, None)

    def _redact(self, msg: object) -> str:
        return redact_upstox_sensitive_data(str(msg), self._feed.credential_binding)

    def _reject(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        code: str,
        message: object,
    ) -> WriteOutcome:
        return WriteOutcome(
            status=WriteStatus.DEFINITE_REJECT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            error_code=code,
            error_message=self._redact(message),
        )

    def _unknown(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        code: str,
        message: object,
    ) -> WriteOutcome:
        return WriteOutcome(
            status=WriteStatus.EXECUTION_UNKNOWN,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            error_code=code,
            error_message=self._redact(message),
            execution_unknown=True,
        )

    def _classify_exception(
        self,
        exc: Exception,
        *,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
    ) -> WriteOutcome:
        if isinstance(exc, WriteAdmissionDeniedError):
            raise exc
        if isinstance(exc, AmbiguousWriteError):
            return self._unknown(grant, native_id, "EXECUTION_UNKNOWN", exc)
        if isinstance(exc, UnifiedRateLimitError):
            return self._reject(grant, native_id, "UDAPI10005", exc)
        if isinstance(exc, RequestFailedError):
            extracted = extract_upstox_error_from_exception(
                exc, binding=self._feed.credential_binding
            )
            if extracted is not None:
                if extracted.execution_unknown:
                    return self._unknown(grant, native_id, extracted.code, extracted.message)
                return self._reject(grant, native_id, extracted.code, extracted.message)
            raw_sc = getattr(exc, "status_code", None)
            sc = raw_sc if (isinstance(raw_sc, int) and not isinstance(raw_sc, bool)) else None
            if sc is not None and (sc >= 500 or sc == 408):
                return self._unknown(grant, native_id, f"HTTP_{sc}", exc)
            return self._reject(
                grant,
                native_id,
                f"HTTP_{sc}" if sc else "WRITE_NOT_SENT",
                exc,
            )
        return self._unknown(grant, native_id, type(exc).__name__, exc)

    def _classify_payload(
        self,
        resp: Any,
        *,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        allow_empty: bool = False,
    ) -> tuple[Any, WriteOutcome | None]:
        payload = resp.get_input_data() if hasattr(resp, "get_input_data") else resp
        if allow_empty and (payload is None or payload == ""):
            return {}, None
        if not isinstance(payload, Mapping | list):
            return None, self._unknown(
                grant,
                native_id,
                "MALFORMED_WRITE_RESPONSE",
                "Non-JSON payload returned by Upstox write endpoint",
            )
        if isinstance(payload, Mapping) and is_upstox_payload_error(payload):
            classified = classify_upstox_error(payload, binding=self._feed.credential_binding)
            if classified is not None and classified.definite_reject:
                return None, self._reject(grant, native_id, classified.code, classified.message)
            return None, self._unknown(
                grant,
                native_id,
                classified.code if classified else "EXECUTION_UNKNOWN",
                classified.message if classified else "Unconfirmed Upstox write response",
            )
        return payload, None

    def _precheck(
        self,
        grant: WriteAdmissionGrant,
        operation: str,
        request: object,
    ) -> None:
        if grant.route != self.route:
            raise WriteAdmissionDeniedError(
                f"[{self.route}] WriteAdmissionGrant route mismatch: {grant.route!r}"
            )
        if not self._feed.is_connected():
            raise WriteAdmissionDeniedError(
                f"[{self.route}] Upstox feed is disconnected; cannot execute {operation!r}"
            )
        if not self._feed.has_credentials(for_write=True):
            raise WriteAdmissionDeniedError(
                f"[{self.route}] Missing, expired, or read-only Analytics token for {operation!r}"
            )
        if operation in {"cancel_all", "cancel_all_orders"}:
            raise CapabilityNotSupportedError(
                "[UPSTOX___STK] Upstox DELETE /v2/order/multi/cancel caps batches at 10 orders; "
                "cancel open orders individually via cancel_order"
            )
        if operation == "place_order":
            if not isinstance(request, OrderRequest):
                raise ContractError(f"[{self.route}] place_order requires OrderRequest")
            if request.time_in_force == TimeInForce.FOK:
                raise CapabilityNotSupportedError(
                    "[UPSTOX___STK] Official Upstox v2 validity supports DAY and IOC only"
                )
            return
        if operation == "cancel_order":
            if not isinstance(request, CancelOrderRequest):
                raise ContractError(f"[{self.route}] cancel_order requires CancelOrderRequest")
            return
        if operation == "amend_order":
            if not isinstance(request, AmendOrderRequest):
                raise ContractError(f"[{self.route}] amend_order requires AmendOrderRequest")
            return
        if operation.startswith("raw:"):
            raw_method = operation[4:].strip()
            if raw_method not in _ALLOWED_RAW_WRITES:
                raise CapabilityNotSupportedError(
                    f"[{self.route}] Unsupported Upstox raw write method {raw_method!r}"
                )
            return
        raise CapabilityNotSupportedError(
            f"[{self.route}] Unsupported Upstox write operation {operation!r}"
        )

    def send_single_write(
        self,
        grant: WriteAdmissionGrant,
        operation: str,
        request: object,
    ) -> WriteOutcome:
        self._precheck(grant, operation, request)
        native_id = grant.consume(expected_generation=self.current_session_generation())

        if len(native_id.client_order_id) > UPSTOX_MAX_CLIENT_ORDER_ID_LEN:
            return self._reject(
                grant,
                native_id,
                "CLIENT_ORDER_ID_TOO_LONG",
                f"client_order_id exceeds {UPSTOX_MAX_CLIENT_ORDER_ID_LEN} characters",
            )

        if operation == "place_order" and isinstance(request, OrderRequest):
            return self._send_place_order(grant, native_id, request)
        if operation == "cancel_order" and isinstance(request, CancelOrderRequest):
            return self._send_cancel_order(grant, native_id, request)
        if operation == "amend_order" and isinstance(request, AmendOrderRequest):
            return self._send_amend_order(grant, native_id, request)
        if operation.startswith("raw:"):
            return self._send_raw_write(grant, native_id, operation[4:].strip(), request)

        raise CapabilityNotSupportedError(
            f"[{self.route}] Unsupported Upstox write operation {operation!r}"
        )

    @staticmethod
    def _validate_price_against_spec(
        price: Decimal | None,
        stop_price: Decimal | None,
        spec: InstrumentSpec | None,
    ) -> tuple[str, str] | None:
        if spec is None or spec.tick_size <= Decimal("0"):
            return None
        if price is not None and price > Decimal("0") and (price % spec.tick_size) != Decimal("0"):
            return (
                "UDAPI100038",
                f"Order price {price} is not aligned to tick_size {spec.tick_size}",
            )
        if (
            stop_price is not None
            and stop_price > Decimal("0")
            and (stop_price % spec.tick_size) != Decimal("0")
        ):
            return (
                "UDAPI100038",
                f"Trigger price {stop_price} is not aligned to tick_size {spec.tick_size}",
            )
        return None

    @staticmethod
    def _parse_disclosed_quantity(raw_disc: Any, *, wire_qty: int) -> int:
        if raw_disc is None:
            return 0
        if isinstance(raw_disc, bool):
            raise ContractError("[UPSTOX] disclosed_quantity must not be a boolean")
        disc_dec = to_decimal(raw_disc, default=None)
        if disc_dec < Decimal("0") or disc_dec != disc_dec.to_integral_value():
            raise ContractError(
                f"[UPSTOX] disclosed_quantity must be a non-negative integer, got {raw_disc!r}"
            )
        disc_int = int(disc_dec)
        if disc_int > wire_qty:
            raise ContractError(
                f"[UPSTOX] disclosed_quantity ({disc_int}) cannot exceed quantity ({wire_qty})"
            )
        return disc_int

    def _resolve_order_row_from_tag(
        self,
        client_order_id: str | None,
        *,
        account_id: str,
        symbol: str,
    ) -> tuple[str | None, Mapping[str, Any]]:
        if not client_order_id:
            return None, {}
        local_oid = self.lookup_venue_order_id(client_order_id, account_id=account_id)
        if local_oid is not None:
            return local_oid, {}
        tag = derive_upstox_order_tag(client_order_id)
        if not tag:
            return None, {}
        try:
            resp = self._feed.get_order_history(tag=tag, symbol=symbol)
            raw = resp.get_input_data()
            if isinstance(raw, Mapping) and is_upstox_payload_error(raw):
                return None, {}
            row = extract_upstox_order_row(raw)
            return _clean_id(row.get("order_id")), row
        except Exception:
            return None, {}

    def _send_place_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: OrderRequest,
    ) -> WriteOutcome:
        ext = request.venue_extensions
        if request.post_only or request.order_type == OrderType.POST_ONLY:
            return self._reject(
                grant,
                native_id,
                "UNSUPPORTED_ORDER_TYPE",
                "[UPSTOX___STK] Upstox API v2 does not support post_only orders",
            )

        try:
            validate_upstox_quantity_unit(self.route, request)
            canon_sym = self._codec.to_canonical_symbol(request.symbol)
        except (UnsupportedQuantityConversionError, ContractError) as exc:
            return self._reject(grant, native_id, "UDAPI100038", exc)

        spec = self._spec_resolver(canon_sym) if self._spec_resolver is not None else None
        try:
            wire_qty, snap_qty = resolve_upstox_order_quantity(
                request, spec, canonical_symbol=canon_sym
            )
            coid = request.client_order_id or native_id.client_order_id
            explicit_tag = str(ext.get("tag")).strip() if ext.get("tag") is not None else None
            tag_str = derive_upstox_order_tag(coid, explicit_tag=explicit_tag)
            default_prod = "I" if ("_FO|" in canon_sym or "_COM|" in canon_sym) else "D"
            prod_code = normalize_upstox_product_code(
                str(ext.get("product") or ext.get("product_type") or default_prod)
            )
        except (CapabilityNotSupportedError, ContractError) as exc:
            return self._reject(grant, native_id, "UDAPI100038", exc)

        existing_active = self.lookup_tracked_order(
            client_order_id=coid,
            account_id=native_id.account_id,
        )
        if existing_active is not None and existing_active.status in _ACTIVE_STATUSES:
            return self._reject(
                grant,
                native_id,
                "DUPLICATE_CLIENT_ORDER_ID",
                (
                    f"Active order {existing_active.order_id} already exists for "
                    f"client_order_id={coid!r}"
                ),
            )

        if request.order_type in {OrderType.LIMIT, OrderType.STOP_LIMIT}:
            if request.price is None or request.price <= Decimal("0"):
                return self._reject(
                    grant,
                    native_id,
                    "UDAPI100038",
                    f"{request.order_type.value} order requires price > 0",
                )
        elif (
            request.order_type in {OrderType.MARKET, OrderType.STOP_MARKET}
            and request.price is not None
            and request.price != Decimal("0")
        ):
            return self._reject(
                grant,
                native_id,
                "UDAPI100038",
                f"{request.order_type.value} order must not set a non-zero limit price",
            )

        if request.order_type == OrderType.STOP_LIMIT:
            upx_otype = "SL"
            trig_px = (
                request.stop_price
                if request.stop_price is not None
                else to_decimal(ext.get("trigger_price"), "0")
            )
            if trig_px <= Decimal("0"):
                return self._reject(
                    grant,
                    native_id,
                    "UDAPI100038",
                    "SL order requires stop_price / trigger_price > 0",
                )
            assert request.price is not None
            sl_err = validate_upstox_sl_price_order(request.side.value, request.price, trig_px)
            if sl_err is not None:
                return self._reject(grant, native_id, "UDAPI100038", sl_err)
        elif request.order_type == OrderType.STOP_MARKET:
            upx_otype = "SL-M"
            trig_px = (
                request.stop_price
                if request.stop_price is not None
                else to_decimal(ext.get("trigger_price"), "0")
            )
            if trig_px <= Decimal("0"):
                return self._reject(
                    grant,
                    native_id,
                    "UDAPI100038",
                    "SL-M order requires stop_price / trigger_price > 0",
                )
        elif request.order_type == OrderType.MARKET:
            upx_otype = "MARKET"
            trig_px = Decimal("0")
        else:
            upx_otype = "LIMIT"
            trig_px = Decimal("0")

        px_err = self._validate_price_against_spec(
            request.price if upx_otype in {"LIMIT", "SL"} else None,
            trig_px if upx_otype in {"SL", "SL-M"} else None,
            spec,
        )
        if px_err is not None:
            return self._reject(grant, native_id, px_err[0], px_err[1])

        try:
            disc_qty = self._parse_disclosed_quantity(
                ext.get("disclosed_quantity", 0), wire_qty=wire_qty
            )
        except ContractError as disc_exc:
            return self._reject(grant, native_id, "UDAPI100038", disc_exc)

        validity = "IOC" if request.time_in_force == TimeInForce.IOC else "DAY"
        raw_mp = ext.get("market_protection")
        if isinstance(raw_mp, bool):
            return self._reject(
                grant, native_id, "UDAPI100038", "market_protection must not be a boolean"
            )
        mp_val = int(raw_mp) if raw_mp is not None else None

        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = self._feed.place_order(
                    symbol=canon_sym,
                    transaction_type=request.side.value,
                    quantity=wire_qty,
                    order_type=upx_otype,
                    product=prod_code,
                    validity=validity,
                    price=request.price if request.price is not None else Decimal("0"),
                    trigger_price=trig_px,
                    disclosed_quantity=disc_qty,
                    is_amo=bool(ext.get("is_amo", False)),
                    tag=tag_str,
                    market_protection=mp_val,
                    slice_order=bool(ext.get("slice", False)),
                    use_v3=bool(ext.get("use_v3", False)),
                    algo_name=str(ext["algo_name"]) if ext.get("algo_name") else None,
                )
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "UDAPI100038", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(resp, grant=grant, native_id=native_id)
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        row = extract_upstox_order_row(payload)
        oid = _clean_id(row.get("order_id"))
        if oid is None:
            return self._unknown(
                grant,
                native_id,
                "MISSING_ORDER_ID",
                "Upstox place_order response omitted order_id",
            )

        snap = project_upstox_order_snapshot(
            payload,
            route=self.route,
            account_id=native_id.account_id,
            codec=self._codec,
            symbol_fallback=canon_sym,
            fallback_order_id=oid,
            client_order_id=coid,
            strategy_id=request.strategy_id,
            fallback_side=request.side,
            fallback_order_type=request.order_type,
            fallback_qty=snap_qty,
            fallback_quantity_unit=request.quantity_unit,
            fallback_price=request.price,
            fallback_filled_qty=Decimal("0"),
            fallback_disclosed_qty=disc_qty,
            position_effect=request.position_effect,
            is_place_ack=True,
        )
        self._record_tracked_order(
            oid_str=oid,
            coid_str=coid,
            tag_str=tag_str,
            snap=snap,
            strategy_id=request.strategy_id,
        )
        if snap.status == OrderLifecycleStatus.REJECTED:
            return self._reject(
                grant,
                native_id,
                "UDAPI1250",
                snap.venue_extensions.get("status_message") or "Order rejected by Upstox OMS",
            )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=snap,
        )

    def _send_amend_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: AmendOrderRequest,
    ) -> WriteOutcome:
        try:
            canon_sym = self._codec.to_canonical_symbol(request.symbol)
        except ContractError as exc:
            return self._reject(grant, native_id, "UDAPI100038", exc)

        explicit_oid = _clean_id(request.order_id)
        tag_oid: str | None = None
        tag_row: Mapping[str, Any] = {}
        if explicit_oid is None:
            tag_oid, tag_row = self._resolve_order_row_from_tag(
                request.client_order_id, account_id=native_id.account_id, symbol=canon_sym
            )
        target_oid = explicit_oid or tag_oid
        if target_oid is None:
            return self._reject(
                grant,
                native_id,
                "UDAPI1023",
                "Upstox modify_order requires order_id (or resolvable tag/client_order_id)",
            )

        prior = self.lookup_tracked_order(
            order_id=target_oid,
            client_order_id=request.client_order_id,
            account_id=native_id.account_id,
        )
        if prior is not None:
            if canon_sym != prior.symbol:
                return self._reject(
                    grant,
                    native_id,
                    "ORDER_SYMBOL_MISMATCH",
                    f"Amend symbol {canon_sym!r} != tracked order symbol {prior.symbol!r}",
                )
            if prior.status not in _ACTIVE_STATUSES:
                return self._reject(
                    grant,
                    native_id,
                    "UDAPI1250",
                    f"Order {target_oid} is already in terminal state {prior.status.value}",
                )
            if request.quantity_unit is not None and request.quantity_unit != prior.quantity_unit:
                return self._reject(
                    grant,
                    native_id,
                    "UDAPI100038",
                    "Cannot change quantity_unit during amend_order",
                )

        remote_row: Mapping[str, Any] = (
            tag_row if (_clean_id(tag_row.get("order_id")) == target_oid) else {}
        )
        if prior is None and not remote_row:
            with contextlib.suppress(Exception):
                detail_raw = self._feed.get_order_details(
                    target_oid, symbol=canon_sym
                ).get_input_data()
                if not is_upstox_payload_error(detail_raw):
                    cand_row = extract_upstox_order_row(detail_raw, target_order_id=target_oid)
                    if _clean_id(cand_row.get("order_id")) in {None, target_oid}:
                        remote_row = cand_row

        if remote_row:
            rem_ikey = str(
                remote_row.get("instrument_key") or remote_row.get("instrument_token") or ""
            ).strip()
            if rem_ikey and "|" in rem_ikey:
                with contextlib.suppress(Exception):
                    rem_canon = self._codec.to_canonical_symbol(rem_ikey)
                    if rem_canon != canon_sym:
                        return self._reject(
                            grant,
                            native_id,
                            "ORDER_SYMBOL_MISMATCH",
                            f"Amend symbol {canon_sym!r} != remote order symbol {rem_canon!r}",
                        )
            if remote_row.get("status") is not None:
                rem_filled_check = to_decimal(
                    remote_row.get("filled_quantity", remote_row.get("traded_quantity", "0")), "0"
                )
                rem_orig_check = to_decimal(remote_row.get("quantity"), "0")
                rem_status = map_upstox_lifecycle_status(
                    remote_row.get("status"),
                    filled_qty=rem_filled_check,
                    orig_qty=rem_orig_check,
                )
                if rem_status not in _ACTIVE_STATUSES:
                    return self._reject(
                        grant,
                        native_id,
                        "UDAPI1250",
                        f"Order {target_oid} is already in terminal state {rem_status.value}",
                    )

        ext = request.venue_extensions
        raw_otype_in = (
            ext.get("new_order_type")
            or remote_row.get("order_type")
            or (prior.order_type.value if prior is not None else "LIMIT")
        )
        try:
            raw_otype = normalize_upstox_order_type(str(raw_otype_in))
        except ContractError as ot_exc:
            return self._reject(grant, native_id, "UDAPI100038", ot_exc)

        eff_price = (
            request.new_price
            if request.new_price is not None
            else (
                prior.price
                if prior is not None and prior.price is not None
                else to_decimal(remote_row.get("price"), "0")
            )
        )
        if raw_otype in {"LIMIT", "SL"} and eff_price <= Decimal("0"):
            return self._reject(
                grant,
                native_id,
                "UDAPI100038",
                f"Amended {raw_otype} order requires price > 0, got {eff_price}",
            )
        if (
            raw_otype in {"MARKET", "SL-M"}
            and request.new_price is not None
            and request.new_price != Decimal("0")
        ):
            return self._reject(
                grant,
                native_id,
                "UDAPI100038",
                f"Amended {raw_otype} order must not specify non-zero new_price",
            )

        eff_trig = to_decimal(ext.get("trigger_price", remote_row.get("trigger_price", "0")), "0")
        if raw_otype in {"SL", "SL-M"} and eff_trig <= Decimal("0"):
            return self._reject(
                grant,
                native_id,
                "UDAPI100038",
                f"Amended {raw_otype} order requires trigger_price > 0",
            )
        if raw_otype == "SL":
            amend_side = (
                prior.side.value
                if prior is not None
                else str(remote_row.get("transaction_type") or "").strip().upper()
            )
            if amend_side:
                sl_err = validate_upstox_sl_price_order(amend_side, eff_price, eff_trig)
                if sl_err is not None:
                    return self._reject(grant, native_id, "UDAPI100038", sl_err)

        eff_qty = (
            request.new_quantity
            if request.new_quantity is not None
            else (
                prior.quantity if prior is not None else to_decimal(remote_row.get("quantity"), "0")
            )
        )
        if eff_qty <= Decimal("0") or eff_qty != eff_qty.to_integral_value():
            return self._reject(
                grant,
                native_id,
                "UDAPI100038",
                f"Amended quantity must be a positive integer, got {eff_qty}",
            )

        spec = self._spec_resolver(canon_sym) if self._spec_resolver is not None else None
        q_unit: QuantityUnit = (
            request.quantity_unit
            if request.quantity_unit is not None
            else (prior.quantity_unit if prior is not None else "shares")
        )
        dummy_req = OrderRequest(
            symbol=canon_sym,
            side=prior.side if prior is not None else OrderSide.BUY,
            order_type=OrderType.MARKET,
            quantity=eff_qty,
            quantity_unit=q_unit,
        )
        try:
            wire_qty, snap_qty = resolve_upstox_order_quantity(
                dummy_req, spec, canonical_symbol=canon_sym
            )
            if ext.get("disclosed_quantity") is not None:
                disc_qty = self._parse_disclosed_quantity(
                    ext.get("disclosed_quantity"), wire_qty=wire_qty
                )
            else:
                prev_disc_raw = remote_row.get(
                    "disclosed_quantity",
                    prior.venue_extensions.get("disclosed_quantity", 0) if prior is not None else 0,
                )
                prev_disc = max(0, int(to_decimal(prev_disc_raw, "0")))
                disc_qty = min(prev_disc, wire_qty)
        except ContractError as exc:
            return self._reject(grant, native_id, "UDAPI100038", exc)

        if prior is not None and snap_qty <= prior.filled_quantity:
            return self._reject(
                grant,
                native_id,
                "UDAPI100038",
                f"Amended quantity {snap_qty} must exceed filled_quantity {prior.filled_quantity}",
            )
        if remote_row:
            rem_filled = to_decimal(
                remote_row.get("filled_quantity", remote_row.get("traded_quantity", "0")), "0"
            )
            if Decimal(wire_qty) <= rem_filled:
                return self._reject(
                    grant,
                    native_id,
                    "UDAPI100038",
                    f"Amended quantity {wire_qty} must exceed filled_quantity {rem_filled}",
                )

        px_err = self._validate_price_against_spec(
            eff_price if raw_otype in {"LIMIT", "SL"} else None,
            eff_trig if raw_otype in {"SL", "SL-M"} else None,
            spec,
        )
        if px_err is not None:
            return self._reject(grant, native_id, px_err[0], px_err[1])

        validity = (
            str(
                ext.get("validity")
                or remote_row.get("validity")
                or (prior.venue_extensions.get("validity") if prior else "")
                or "DAY"
            )
            .strip()
            .upper()
        )

        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = self._feed.modify_order(
                    order_id=target_oid,
                    order_type=raw_otype,
                    quantity=wire_qty,
                    price=eff_price if raw_otype in {"LIMIT", "SL"} else Decimal("0"),
                    validity=validity,
                    disclosed_quantity=disc_qty,
                    trigger_price=eff_trig,
                    use_v3=bool(ext.get("use_v3", False)),
                    symbol=canon_sym,
                    algo_name=str(ext["algo_name"]) if ext.get("algo_name") else None,
                )
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "UDAPI100038", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(resp, grant=grant, native_id=native_id)
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        coid_out = (
            request.client_order_id
            or (prior.client_order_id if prior is not None else None)
            or self.lookup_client_order_id(target_oid, account_id=native_id.account_id)
        )
        strat_out = (
            request.strategy_id
            or (prior.strategy_id if prior is not None else None)
            or self.lookup_strategy_id(target_oid)
        )
        snap = project_upstox_order_snapshot(
            payload,
            route=self.route,
            account_id=native_id.account_id,
            codec=self._codec,
            symbol_fallback=canon_sym,
            fallback_order_id=target_oid,
            client_order_id=coid_out,
            strategy_id=strat_out,
            fallback_side=prior.side if prior is not None else OrderSide.BUY,
            fallback_order_type=prior.order_type if prior is not None else OrderType.LIMIT,
            fallback_qty=snap_qty,
            fallback_quantity_unit=q_unit,
            fallback_price=eff_price,
            fallback_filled_qty=prior.filled_quantity if prior is not None else Decimal("0"),
            fallback_avg_fill_price=prior.avg_fill_price if prior is not None else None,
            fallback_disclosed_qty=disc_qty,
            position_effect=prior.position_effect if prior is not None else PositionEffect.AUTO,
            is_place_ack=False,
        )
        self._record_tracked_order(
            oid_str=target_oid,
            coid_str=coid_out or native_id.client_order_id,
            tag_str=str(snap.venue_extensions.get("tag") or ""),
            snap=snap,
            strategy_id=strat_out,
        )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=snap,
        )

    def _send_cancel_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: CancelOrderRequest,
    ) -> WriteOutcome:
        canon_sym = ""
        if request.symbol and request.symbol.strip():
            try:
                canon_sym = self._codec.to_canonical_symbol(request.symbol)
            except ContractError as exc:
                return self._reject(grant, native_id, "UDAPI100038", exc)

        explicit_oid = _clean_id(request.order_id)
        tag_oid: str | None = None
        tag_row: Mapping[str, Any] = {}
        if explicit_oid is None:
            tag_oid, tag_row = self._resolve_order_row_from_tag(
                request.client_order_id,
                account_id=native_id.account_id,
                symbol=canon_sym,
            )
        target_oid = explicit_oid or tag_oid
        if target_oid is None:
            return self._reject(
                grant,
                native_id,
                "UDAPI1023",
                "Upstox cancel_order requires order_id (or resolvable tag/client_order_id)",
            )

        prior = self.lookup_tracked_order(
            order_id=target_oid,
            client_order_id=request.client_order_id,
            account_id=native_id.account_id,
        )
        if prior is not None:
            if canon_sym and canon_sym != prior.symbol:
                return self._reject(
                    grant,
                    native_id,
                    "ORDER_SYMBOL_MISMATCH",
                    f"Cancel symbol {canon_sym!r} != tracked order symbol {prior.symbol!r}",
                )
            if prior.status not in _ACTIVE_STATUSES:
                return self._reject(
                    grant,
                    native_id,
                    "UDAPI1250",
                    f"Order {target_oid} is already in terminal state {prior.status.value}",
                )

        remote_row: Mapping[str, Any] = (
            tag_row if (_clean_id(tag_row.get("order_id")) == target_oid) else {}
        )
        if prior is None and not remote_row:
            with contextlib.suppress(Exception):
                detail_raw = self._feed.get_order_details(
                    target_oid, symbol=canon_sym
                ).get_input_data()
                if not is_upstox_payload_error(detail_raw):
                    cand_row = extract_upstox_order_row(detail_raw, target_order_id=target_oid)
                    if _clean_id(cand_row.get("order_id")) in {None, target_oid}:
                        remote_row = cand_row

        if remote_row:
            rem_ikey = str(
                remote_row.get("instrument_key") or remote_row.get("instrument_token") or ""
            ).strip()
            if rem_ikey and "|" in rem_ikey:
                with contextlib.suppress(Exception):
                    rem_canon = self._codec.to_canonical_symbol(rem_ikey)
                    if canon_sym and canon_sym != rem_canon:
                        return self._reject(
                            grant,
                            native_id,
                            "ORDER_SYMBOL_MISMATCH",
                            f"Cancel symbol {canon_sym!r} != remote order symbol {rem_canon!r}",
                        )
                    if not canon_sym:
                        canon_sym = rem_canon
            if remote_row.get("status") is not None:
                rem_filled_check = to_decimal(
                    remote_row.get("filled_quantity", remote_row.get("traded_quantity", "0")), "0"
                )
                rem_orig_check = to_decimal(remote_row.get("quantity"), "0")
                rem_status = map_upstox_lifecycle_status(
                    remote_row.get("status"),
                    filled_qty=rem_filled_check,
                    orig_qty=rem_orig_check,
                )
                if rem_status not in _ACTIVE_STATUSES:
                    return self._reject(
                        grant,
                        native_id,
                        "UDAPI1250",
                        f"Order {target_oid} is already in terminal state {rem_status.value}",
                    )

        sym_fb = prior.symbol if prior is not None else canon_sym
        if not sym_fb:
            return self._reject(
                grant,
                native_id,
                "UDAPI100038",
                "CancelOrderRequest requires symbol when order instrument cannot be resolved",
            )

        ext = request.venue_extensions
        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = self._feed.cancel_order(
                    sym_fb,
                    target_oid,
                    use_v3=bool(ext.get("use_v3", False)),
                    algo_name=str(ext["algo_name"]) if ext.get("algo_name") else None,
                )
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "UDAPI1023", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(
            resp, grant=grant, native_id=native_id, allow_empty=True
        )
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        coid_out = (
            request.client_order_id
            or (prior.client_order_id if prior is not None else None)
            or self.lookup_client_order_id(target_oid, account_id=native_id.account_id)
        )
        strat_out = (
            request.strategy_id
            or (prior.strategy_id if prior is not None else None)
            or self.lookup_strategy_id(target_oid)
        )
        snap = project_upstox_order_snapshot(
            payload,
            route=self.route,
            account_id=native_id.account_id,
            codec=self._codec,
            symbol_fallback=sym_fb,
            fallback_order_id=target_oid,
            client_order_id=coid_out,
            strategy_id=strat_out,
            fallback_side=prior.side if prior is not None else OrderSide.BUY,
            fallback_order_type=prior.order_type if prior is not None else OrderType.LIMIT,
            fallback_qty=(
                prior.quantity if prior is not None else to_decimal(remote_row.get("quantity"), "0")
            ),
            fallback_quantity_unit=prior.quantity_unit if prior is not None else None,
            fallback_price=(
                prior.price
                if prior is not None
                else (
                    to_decimal(remote_row.get("price"), "0")
                    if remote_row.get("price") is not None
                    else None
                )
            ),
            fallback_filled_qty=(
                prior.filled_quantity
                if prior is not None
                else to_decimal(
                    remote_row.get("filled_quantity", remote_row.get("traded_quantity", "0")), "0"
                )
            ),
            fallback_avg_fill_price=prior.avg_fill_price if prior is not None else None,
            position_effect=prior.position_effect if prior is not None else PositionEffect.AUTO,
            force_status=OrderLifecycleStatus.CANCELED,
        )
        self._record_tracked_order(
            oid_str=target_oid,
            coid_str=coid_out or native_id.client_order_id,
            tag_str=str(snap.venue_extensions.get("tag") or ""),
            snap=snap,
            strategy_id=strat_out,
        )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=snap,
        )

    def _send_raw_write(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        raw_method: str,
        request: object,
    ) -> WriteOutcome:
        target_fn = getattr(self._feed, raw_method, None)
        if not callable(target_fn):
            raise CapabilityNotSupportedError(
                f"[{self.route}] Raw write method {raw_method!r} is not available"
            )
        call_args: tuple[Any, ...] = ()
        call_kwargs: dict[str, Any] = {}
        if isinstance(request, tuple) and len(request) == 3:
            _name, raw_args, raw_kwargs = request
            if not isinstance(raw_args, tuple | list) or not isinstance(raw_kwargs, Mapping):
                return self._reject(
                    grant, native_id, "INVALID_RAW_WRITE_REQUEST", "Malformed 3-tuple envelope"
                )
            call_args = tuple(raw_args)
            call_kwargs = {str(k): v for k, v in raw_kwargs.items()}
        elif isinstance(request, tuple) and len(request) == 2:
            raw_args, raw_kwargs = request
            if not isinstance(raw_args, tuple | list) or not isinstance(raw_kwargs, Mapping):
                return self._reject(
                    grant, native_id, "INVALID_RAW_WRITE_REQUEST", "Malformed 2-tuple envelope"
                )
            call_args = tuple(raw_args)
            call_kwargs = {str(k): v for k, v in raw_kwargs.items()}
        elif isinstance(request, Mapping):
            call_kwargs = {str(k): v for k, v in request.items()}
        elif request is not None:
            return self._reject(
                grant, native_id, "INVALID_RAW_WRITE_REQUEST", "Unsupported raw request type"
            )

        try:
            inspect.signature(target_fn).bind(*call_args, **call_kwargs)
        except TypeError as sig_exc:
            return self._reject(grant, native_id, "INVALID_RAW_WRITE_REQUEST", sig_exc)

        with self._feed.track_wire_entry() as wire_state:
            try:
                resp = target_fn(*call_args, **call_kwargs)
            except (WriteAdmissionDeniedError, CapabilityNotSupportedError):
                raise
            except AmbiguousWriteError as amb_exc:
                return self._classify_exception(amb_exc, grant=grant, native_id=native_id)
            except (json.JSONDecodeError, UnicodeError) as dec_exc:
                if wire_state.entered:
                    return self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", dec_exc)
                return self._reject(grant, native_id, "INVALID_RAW_WRITE_REQUEST", dec_exc)
            except (TypeError, ValueError, ContractError) as val_exc:
                if wire_state.entered:
                    return self._classify_exception(val_exc, grant=grant, native_id=native_id)
                return self._reject(grant, native_id, "INVALID_RAW_WRITE_REQUEST", val_exc)
            except Exception as exc:
                return self._classify_exception(exc, grant=grant, native_id=native_id)

        payload, err_out = self._classify_payload(
            resp, grant=grant, native_id=native_id, allow_empty=True
        )
        if err_out is not None or payload is None:
            return (
                err_out
                if err_out is not None
                else self._unknown(grant, native_id, "MALFORMED_WRITE_RESPONSE", "Empty payload")
            )

        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.route,
            native_identity=native_id,
            order=None,
        )


def create_upstox_direct_write_provider(
    feed: UpstoxRequestDataStock | None = None,
    *,
    route: str = "UPSTOX___STK",
    spec_resolver: Callable[[str], InstrumentSpec | None] | None = None,
) -> UpstoxDirectWriteProvider:
    """Factory bound to `RouteDescriptor.direct_write_provider_ref`."""
    return UpstoxDirectWriteProvider(feed, route=route, spec_resolver=spec_resolver)
