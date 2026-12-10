"""Explicitly isolated local paper simulation mixin for `UpstoxLiveRouteDriver`.

IMPORTANT EVIDENCE BOUNDARY:
- Active ONLY when `execution_backend == "local_paper"` (`environment == "paper"`).
- Every emitted snapshot sets `venue_extensions["execution_backend"] = "local_paper"` and
  `venue_extensions["simulated"] = True` so local paper state is NEVER confused with real Upstox I/O.
- Resting `LIMIT` orders remain `OrderLifecycleStatus.OPEN` until crossed by an explicitly seeded
  BBO (`seed_ticker`), and tick/lot/tag rules match live Upstox API v2 invariants.
"""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from bt_api_base.contracts.errors import ContractError, UnsupportedQuantityConversionError
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    FillSnapshot,
    InstrumentSpec,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderSnapshot,
    OrderType,
    PositionSnapshot,
    TickerSnapshot,
)
from bt_api_base.contracts.plugins import RouteDescriptor
from bt_api_base.contracts.write_safety import (
    NativeOrderIdentity,
    WriteAdmissionGrant,
    WriteOutcome,
    WriteStatus,
)

from bt_api_upstox.normalization import (
    derive_upstox_order_tag,
    resolve_upstox_order_quantity,
    validate_upstox_quantity_unit,
)

__all__ = [
    "ACTIVE_PAPER_STATUSES",
    "DEFAULT_PAPER_REF_PRICES_INR",
    "UpstoxPaperExecutionMixin",
]

ACTIVE_PAPER_STATUSES: frozenset[OrderLifecycleStatus] = frozenset(
    {
        OrderLifecycleStatus.SUBMITTED,
        OrderLifecycleStatus.OPEN,
        OrderLifecycleStatus.PARTIALLY_FILLED,
    }
)

DEFAULT_PAPER_REF_PRICES_INR: dict[str, str] = {
    "NSE_EQ|INE002A01018": "1475.00",
    "NSE_EQ|INE040A01034": "1685.00",
    "NSE_EQ|INE467B01029": "4520.00",
    "NSE_EQ|INE062A01020": "845.00",
    "NSE_EQ|INE848E01016": "84.35",
    "NSE_EQ|INE669E01016": "12.97",
    "BSE_EQ|INE002A01018": "1474.85",
    "NSE_FO|43919": "24280.00",
    "NSE_FO|62864": "52150.00",
    "MCX_FO|432110": "76500.00",
    "NSE_INDEX|Nifty 50": "24250.00",
    "NSE_INDEX|Nifty Bank": "52100.00",
}


class UpstoxPaperExecutionMixin:
    """Deterministic INR local paper ledger strictly isolated from `venue_live` / `venue_uat`."""

    descriptor: RouteDescriptor
    _lock: Any
    _initial_inr: Decimal
    _paper_balances: dict[str, dict[str, Decimal]]
    _paper_locked_by_oid: dict[str, tuple[str, Decimal]]
    _paper_orders: OrderedDict[str, OrderSnapshot]
    _paper_order_id_by_coid: dict[tuple[str, str], str]
    _paper_fills: list[FillSnapshot]
    _paper_positions: dict[tuple[str, str], PositionSnapshot]
    _paper_seq: int
    _tickers: OrderedDict[str, TickerSnapshot]
    canonical_symbol: Callable[[str], str]
    get_instrument_spec: Callable[[str], InstrumentSpec]
    _emit_event: Callable[..., None]

    def _ensure_paper_account_locked(self, account_id: str) -> dict[str, Decimal]:
        if account_id not in self._paper_balances:
            self._paper_balances[account_id] = {
                "free": self._initial_inr,
                "locked": Decimal("0"),
            }
        return self._paper_balances[account_id]

    def _release_paper_order_lock_locked(self, order_id: str) -> None:
        locked_entry = self._paper_locked_by_oid.pop(order_id, None)
        if locked_entry is None:
            return
        acct_id, locked_amt = locked_entry
        bal = self._ensure_paper_account_locked(acct_id)
        release = min(bal["locked"], locked_amt)
        bal["locked"] -= release
        bal["free"] += release

    def _apply_paper_fill_locked(
        self,
        *,
        order: OrderSnapshot,
        fill_price: Decimal,
        fill_qty: Decimal,
        now_utc: datetime,
    ) -> tuple[OrderSnapshot, FillSnapshot, PositionSnapshot]:
        self._paper_seq += 1
        bal = self._ensure_paper_account_locked(order.account_id)
        notional = (fill_price * fill_qty).quantize(Decimal("0.01"))

        if order.side == OrderSide.BUY:
            locked_entry = self._paper_locked_by_oid.pop(order.order_id, None)
            if locked_entry is not None:
                _acct, reserved = locked_entry
                bal["locked"] = max(Decimal("0"), bal["locked"] - reserved)
                bal["free"] += reserved - notional
            else:
                bal["free"] -= notional
        else:
            self._release_paper_order_lock_locked(order.order_id)
            bal["free"] += notional

        pos_key = (order.account_id, order.symbol)
        existing_pos = self._paper_positions.get(pos_key)
        signed_existing = Decimal("0")
        prev_avg = fill_price
        if existing_pos is not None:
            prev_avg = existing_pos.avg_entry_price or fill_price
            signed_existing = (
                existing_pos.quantity
                if existing_pos.position_side != "SHORT"
                else -existing_pos.quantity
            )
        delta = fill_qty if order.side == OrderSide.BUY else -fill_qty
        new_signed = signed_existing + delta

        if new_signed == Decimal("0"):
            new_side = "NET"
            new_avg = Decimal("0")
        elif (signed_existing >= Decimal("0") and delta > Decimal("0")) or (
            signed_existing <= Decimal("0") and delta < Decimal("0")
        ):
            new_side = "LONG" if new_signed > Decimal("0") else "SHORT"
            total_abs = abs(signed_existing) + abs(delta)
            new_avg = ((abs(signed_existing) * prev_avg) + (abs(delta) * fill_price)) / total_abs
        else:
            new_side = "LONG" if new_signed > Decimal("0") else "SHORT"
            new_avg = prev_avg if (signed_existing * new_signed) > Decimal("0") else fill_price

        pos_snap = PositionSnapshot(
            route=self.descriptor.route_key,
            account_id=order.account_id,
            symbol=order.symbol,
            position_side=new_side,  # type: ignore[arg-type]
            quantity=abs(new_signed),
            quantity_unit=order.quantity_unit,
            avg_entry_price=new_avg if new_signed != Decimal("0") else None,
            mark_price=fill_price,
            unrealized_pnl=Decimal("0"),
            strategy_id=order.strategy_id,
            observed_at_utc=now_utc,
            venue_extensions={
                "exchange": "UPSTOX",
                "execution_backend": "local_paper",
                "simulated": True,
            },
        )
        if new_signed == Decimal("0"):
            self._paper_positions.pop(pos_key, None)
        else:
            self._paper_positions[pos_key] = pos_snap

        filled_order = OrderSnapshot(
            route=order.route,
            account_id=order.account_id,
            symbol=order.symbol,
            order_id=order.order_id,
            client_order_id=order.client_order_id,
            side=order.side,
            order_type=order.order_type,
            status=OrderLifecycleStatus.FILLED,
            quantity=order.quantity,
            filled_quantity=fill_qty,
            quantity_unit=order.quantity_unit,
            price=order.price,
            avg_fill_price=fill_price,
            position_effect=order.position_effect,
            strategy_id=order.strategy_id,
            updated_at_utc=now_utc,
            venue_extensions={
                **dict(order.venue_extensions),
                "execution_backend": "local_paper",
                "simulated": True,
            },
        )
        self._paper_orders[filled_order.order_id] = filled_order

        fill_snap = FillSnapshot(
            route=self.descriptor.route_key,
            account_id=order.account_id,
            symbol=order.symbol,
            fill_id=f"PAPER-TRD-{self._paper_seq:08d}",
            order_id=order.order_id,
            client_order_id=order.client_order_id,
            side=order.side,
            price=fill_price,
            quantity=fill_qty,
            quantity_unit=order.quantity_unit,
            fee=Decimal("0"),
            fee_currency="INR",
            strategy_id=order.strategy_id,
            occurred_at_utc=now_utc,
            venue_extensions={
                "exchange": "UPSTOX",
                "execution_backend": "local_paper",
                "simulated": True,
            },
        )
        self._paper_fills.append(fill_snap)
        return filled_order, fill_snap, pos_snap

    def _match_resting_paper_orders_locked(
        self,
        canon_symbol: str,
        ticker: TickerSnapshot,
    ) -> list[tuple[str | None, object]]:
        events: list[tuple[str | None, object]] = []
        now_utc = ticker.observed_at_utc
        ask_px = ticker.ask_price or ticker.last_price
        bid_px = ticker.bid_price or ticker.last_price
        for order in list(self._paper_orders.values()):
            if order.symbol != canon_symbol or order.status not in ACTIVE_PAPER_STATUSES:
                continue
            if order.price is None:
                continue
            if order.side == OrderSide.BUY and ask_px is not None and order.price >= ask_px:
                f_ord, f_fill, _ = self._apply_paper_fill_locked(
                    order=order,
                    fill_price=min(order.price, ask_px),
                    fill_qty=order.quantity,
                    now_utc=now_utc,
                )
                events.append((f_ord.strategy_id, f_ord))
                events.append((f_fill.strategy_id, f_fill))
            elif order.side == OrderSide.SELL and bid_px is not None and order.price <= bid_px:
                f_ord, f_fill, _ = self._apply_paper_fill_locked(
                    order=order,
                    fill_price=max(order.price, bid_px),
                    fill_qty=order.quantity,
                    now_utc=now_utc,
                )
                events.append((f_ord.strategy_id, f_ord))
                events.append((f_fill.strategy_id, f_fill))
        return events

    def _paper_place_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: OrderRequest,
    ) -> WriteOutcome:
        ext = request.venue_extensions
        if request.post_only or request.order_type == OrderType.POST_ONLY:
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="UNSUPPORTED_ORDER_TYPE",
                error_message="Upstox API v2 does not support post_only orders",
            )

        try:
            validate_upstox_quantity_unit(self.descriptor.route_key, request)
            canon = self.canonical_symbol(request.symbol)
            spec = self.get_instrument_spec(canon)
            _wire_qty, eff_units = resolve_upstox_order_quantity(
                request, spec, canonical_symbol=canon
            )
            coid = request.client_order_id or native_id.client_order_id
            explicit_tag = str(ext.get("tag")).strip() if ext.get("tag") is not None else None
            tag_str = derive_upstox_order_tag(coid, explicit_tag=explicit_tag)
        except (UnsupportedQuantityConversionError, ContractError) as exc:
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="UDAPI100038",
                error_message=str(exc),
            )

        if request.price is not None and (request.price % spec.tick_size) != Decimal("0"):
            return WriteOutcome(
                status=WriteStatus.DEFINITE_REJECT,
                intent_id=grant.intent_id,
                route=self.descriptor.route_key,
                native_identity=native_id,
                error_code="UDAPI100038",
                error_message=f"Price {request.price} not aligned to tick_size {spec.tick_size}",
            )

        with self._lock:
            self._paper_seq += 1
            oid = f"PAPER-{self._paper_seq:08d}"
            now_utc = datetime.now(UTC)
            bal = self._ensure_paper_account_locked(native_id.account_id)

            seeded_tk = self._tickers.get(canon)
            mkt_ref_px = (
                (seeded_tk.ask_price if request.side == OrderSide.BUY else seeded_tk.bid_price)
                or seeded_tk.last_price
                if seeded_tk is not None
                else Decimal(DEFAULT_PAPER_REF_PRICES_INR.get(canon, "100.00"))
            )
            reserve_px = request.price if request.price is not None else mkt_ref_px
            if request.side == OrderSide.BUY and reserve_px is not None:
                required = (reserve_px * eff_units).quantize(Decimal("0.01"))
                if bal["free"] < required:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="UDAPI1087",
                        error_message=(
                            f"Insufficient paper INR balance: free={bal['free']} < {required}"
                        ),
                    )
                bal["free"] -= required
                bal["locked"] += required
                self._paper_locked_by_oid[oid] = (native_id.account_id, required)

            snap = OrderSnapshot(
                route=self.descriptor.route_key,
                account_id=native_id.account_id,
                symbol=canon,
                order_id=oid,
                client_order_id=coid,
                side=request.side,
                order_type=request.order_type,
                status=OrderLifecycleStatus.OPEN,
                quantity=eff_units,
                filled_quantity=Decimal("0"),
                quantity_unit=request.quantity_unit,
                price=request.price,
                avg_fill_price=None,
                position_effect=request.position_effect,
                strategy_id=request.strategy_id,
                updated_at_utc=now_utc,
                venue_extensions={
                    "exchange": "UPSTOX",
                    "execution_backend": "local_paper",
                    "simulated": True,
                    "tag": tag_str,
                },
            )
            self._paper_orders[oid] = snap
            self._paper_order_id_by_coid[(native_id.account_id, coid)] = oid

            fill_ev: FillSnapshot | None = None
            if request.order_type == OrderType.MARKET and mkt_ref_px is not None:
                snap, fill_ev, _ = self._apply_paper_fill_locked(
                    order=snap,
                    fill_price=mkt_ref_px,
                    fill_qty=eff_units,
                    now_utc=now_utc,
                )
            elif seeded_tk is not None and request.price is not None:
                ask_px = seeded_tk.ask_price or seeded_tk.last_price
                bid_px = seeded_tk.bid_price or seeded_tk.last_price
                if request.side == OrderSide.BUY and ask_px is not None and request.price >= ask_px:
                    snap, fill_ev, _ = self._apply_paper_fill_locked(
                        order=snap,
                        fill_price=min(request.price, ask_px),
                        fill_qty=eff_units,
                        now_utc=now_utc,
                    )
                elif (
                    request.side == OrderSide.SELL
                    and bid_px is not None
                    and request.price <= bid_px
                ):
                    snap, fill_ev, _ = self._apply_paper_fill_locked(
                        order=snap,
                        fill_price=max(request.price, bid_px),
                        fill_qty=eff_units,
                        now_utc=now_utc,
                    )

        if fill_ev is not None:
            self._emit_event(
                strategy_scope=fill_ev.strategy_id, payload=fill_ev, allow_coalesce=False
            )
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.descriptor.route_key,
            native_identity=native_id,
            order=snap,
        )

    def _paper_amend_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: AmendOrderRequest,
    ) -> WriteOutcome:
        with self._lock:
            oid = request.order_id or self._paper_order_id_by_coid.get(
                (native_id.account_id, request.client_order_id or "")
            )
            existing = self._paper_orders.get(oid or "")
            if existing is None or existing.account_id != native_id.account_id:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="UDAPI100010",
                    error_message="Target paper order not found for amend",
                )
            if existing.status not in ACTIVE_PAPER_STATUSES:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="UDAPI1250",
                    error_message=(
                        f"Paper order {existing.order_id} is already {existing.status.value}"
                    ),
                )

            new_px = request.new_price if request.new_price is not None else existing.price
            new_qty = (
                request.new_quantity if request.new_quantity is not None else existing.quantity
            )
            spec = self.get_instrument_spec(existing.symbol)
            if new_px is not None and (new_px % spec.tick_size) != Decimal("0"):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="UDAPI100038",
                    error_message=(
                        f"Amended price {new_px} not aligned to tick_size {spec.tick_size}"
                    ),
                )
            if (new_qty % spec.lot_size) != Decimal("0"):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="UDAPI100038",
                    error_message=(
                        f"Amended quantity {new_qty} not aligned to lot_size {spec.lot_size}"
                    ),
                )

            if existing.side == OrderSide.BUY and new_px is not None:
                self._release_paper_order_lock_locked(existing.order_id)
                bal = self._ensure_paper_account_locked(existing.account_id)
                required = (new_px * new_qty).quantize(Decimal("0.01"))
                if bal["free"] < required:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="UDAPI1087",
                        error_message="Insufficient paper INR balance for amended order",
                    )
                bal["free"] -= required
                bal["locked"] += required
                self._paper_locked_by_oid[existing.order_id] = (existing.account_id, required)

            amended = OrderSnapshot(
                route=existing.route,
                account_id=existing.account_id,
                symbol=existing.symbol,
                order_id=existing.order_id,
                client_order_id=existing.client_order_id,
                side=existing.side,
                order_type=existing.order_type,
                status=existing.status,
                quantity=new_qty,
                filled_quantity=existing.filled_quantity,
                quantity_unit=(
                    request.quantity_unit
                    if request.quantity_unit is not None
                    else existing.quantity_unit
                ),
                price=new_px,
                avg_fill_price=existing.avg_fill_price,
                position_effect=existing.position_effect,
                strategy_id=existing.strategy_id,
                updated_at_utc=datetime.now(UTC),
                venue_extensions=dict(existing.venue_extensions),
            )
            self._paper_orders[amended.order_id] = amended
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.descriptor.route_key,
            native_identity=native_id,
            order=amended,
        )

    def _paper_cancel_order(
        self,
        grant: WriteAdmissionGrant,
        native_id: NativeOrderIdentity,
        request: CancelOrderRequest,
    ) -> WriteOutcome:
        with self._lock:
            oid = request.order_id or self._paper_order_id_by_coid.get(
                (native_id.account_id, request.client_order_id or "")
            )
            existing = self._paper_orders.get(oid or "")
            if existing is None or existing.account_id != native_id.account_id:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="UDAPI100010",
                    error_message="Target paper order not found for cancel",
                )
            if existing.status == OrderLifecycleStatus.CANCELED:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="UDAPI1250",
                    error_message="Order is already cancelled",
                )
            if existing.status == OrderLifecycleStatus.FILLED:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="UDAPI1250",
                    error_message="Order is already complete",
                )

            self._release_paper_order_lock_locked(existing.order_id)
            canceled = OrderSnapshot(
                route=existing.route,
                account_id=existing.account_id,
                symbol=existing.symbol,
                order_id=existing.order_id,
                client_order_id=existing.client_order_id,
                side=existing.side,
                order_type=existing.order_type,
                status=OrderLifecycleStatus.CANCELED,
                quantity=existing.quantity,
                filled_quantity=existing.filled_quantity,
                quantity_unit=existing.quantity_unit,
                price=existing.price,
                avg_fill_price=existing.avg_fill_price,
                position_effect=existing.position_effect,
                strategy_id=existing.strategy_id,
                updated_at_utc=datetime.now(UTC),
                venue_extensions=dict(existing.venue_extensions),
            )
            self._paper_orders[canceled.order_id] = canceled
        return WriteOutcome(
            status=WriteStatus.SENT,
            intent_id=grant.intent_id,
            route=self.descriptor.route_key,
            native_identity=native_id,
            order=canceled,
        )
