"""Explicitly isolated local paper simulation mixin for `UpstoxLiveRouteDriver`.

IMPORTANT EVIDENCE BOUNDARY:
- Active ONLY when `execution_backend == "local_paper"` (`environment == "paper"`).
- Every emitted snapshot sets `venue_extensions["execution_backend"] = "local_paper"` and
  `venue_extensions["simulated"] = True` so local paper state is never confused with real I/O.
- Resting `LIMIT` / `STOP_LIMIT` / `STOP_MARKET` orders remain `OrderLifecycleStatus.OPEN` until
  triggered/crossed by an explicitly seeded BBO (`seed_ticker`), and tick/lot/tag/margin rules
  (including double-entry short collateral + short proceeds escrow) match live Upstox invariants.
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
    TimeInForce,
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
    to_decimal,
    validate_upstox_quantity_unit,
    validate_upstox_sl_price_order,
)
from bt_api_upstox.symbol_codec import is_commodity_lot_segment

__all__ = [
    "ACTIVE_PAPER_STATUSES",
    "DEFAULT_PAPER_REF_PRICES_INR",
    "MAX_PAPER_LEDGER_HISTORY",
    "UpstoxPaperExecutionMixin",
]

MAX_PAPER_LEDGER_HISTORY = 16_384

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
    _paper_short_escrow: dict[tuple[str, str], Decimal]
    _paper_orders: OrderedDict[str, OrderSnapshot]
    _paper_order_id_by_coid: dict[tuple[str, str], str]
    _paper_fills: list[FillSnapshot]
    _paper_positions: dict[tuple[str, str], PositionSnapshot]
    _paper_seq: int
    _tickers: OrderedDict[str, TickerSnapshot]
    canonical_symbol: Callable[[str], str]
    get_instrument_spec: Callable[[str], InstrumentSpec]
    _emit_event: Callable[..., None]

    def _paper_unit_multiplier(
        self,
        canon_symbol: str,
        spec: InstrumentSpec,
        quantity_unit: str,
    ) -> Decimal:
        if is_commodity_lot_segment(canon_symbol):
            if quantity_unit in {"lots", "contracts"}:
                return (
                    spec.contract_multiplier
                    if spec.contract_multiplier > Decimal("1")
                    else max(Decimal("1"), spec.lot_size)
                )
            return Decimal("1")
        if quantity_unit in {"lots", "contracts"}:
            return max(Decimal("1"), spec.lot_size)
        return Decimal("1")

    def _paper_notional_inr(
        self,
        canon_symbol: str,
        spec: InstrumentSpec,
        price: Decimal,
        qty: Decimal,
        quantity_unit: str,
    ) -> Decimal:
        mult = self._paper_unit_multiplier(canon_symbol, spec, quantity_unit)
        return (price * qty * mult).quantize(Decimal("0.01"))

    def _prune_paper_history_locked(self) -> None:
        if len(self._paper_fills) > MAX_PAPER_LEDGER_HISTORY:
            excess = len(self._paper_fills) - MAX_PAPER_LEDGER_HISTORY
            del self._paper_fills[:excess]

        if len(self._paper_orders) <= MAX_PAPER_LEDGER_HISTORY:
            return
        for oid, snap in list(self._paper_orders.items()):
            if len(self._paper_orders) <= MAX_PAPER_LEDGER_HISTORY:
                break
            if snap.status not in ACTIVE_PAPER_STATUSES:
                self._paper_orders.pop(oid, None)
                if snap.client_order_id:
                    coid_key = (snap.account_id, snap.client_order_id)
                    if self._paper_order_id_by_coid.get(coid_key) == oid:
                        self._paper_order_id_by_coid.pop(coid_key, None)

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

    def _compute_paper_required_margin_locked(
        self,
        *,
        account_id: str,
        canon_symbol: str,
        side: OrderSide,
        spec: InstrumentSpec,
        reserve_px: Decimal,
        rem_qty: Decimal,
        quantity_unit: str,
        exclude_order_id: str | None = None,
    ) -> Decimal:
        """Compute cash margin required from `bal['free']` for BUY or uncovered SELL orders."""
        if rem_qty <= Decimal("0") or reserve_px <= Decimal("0"):
            return Decimal("0")
        pos_key = (account_id, canon_symbol)
        pos = self._paper_positions.get(pos_key)
        signed_pos = Decimal("0")
        if pos is not None and pos.quantity > Decimal("0"):
            signed_pos = pos.quantity if pos.position_side != "SHORT" else -pos.quantity

        if side == OrderSide.SELL:
            long_qty = max(Decimal("0"), signed_pos)
            other_sell_qty = sum(
                (o.quantity - o.filled_quantity)
                for o in self._paper_orders.values()
                if o.account_id == account_id
                and o.symbol == canon_symbol
                and o.side == OrderSide.SELL
                and o.status in ACTIVE_PAPER_STATUSES
                and o.order_id != exclude_order_id
            )
            avail_covered = max(Decimal("0"), long_qty - other_sell_qty)
            covered_qty = min(rem_qty, avail_covered)
            uncovered_short_qty = rem_qty - covered_qty
            if uncovered_short_qty <= Decimal("0"):
                return Decimal("0")
            return self._paper_notional_inr(
                canon_symbol, spec, reserve_px, uncovered_short_qty, quantity_unit
            )

        # BUY order: existing SHORT escrow backs unencumbered short-covering quantity
        short_qty = max(Decimal("0"), -signed_pos)
        if short_qty <= Decimal("0"):
            return self._paper_notional_inr(canon_symbol, spec, reserve_px, rem_qty, quantity_unit)

        other_buy_qty = sum(
            (o.quantity - o.filled_quantity)
            for o in self._paper_orders.values()
            if o.account_id == account_id
            and o.symbol == canon_symbol
            and o.side == OrderSide.BUY
            and o.status in ACTIVE_PAPER_STATUSES
            and o.order_id != exclude_order_id
        )
        avail_cover = max(Decimal("0"), short_qty - other_buy_qty)
        cover_qty = min(rem_qty, avail_cover)
        open_long_qty = rem_qty - cover_qty
        total_escrow = self._paper_short_escrow.get(pos_key, Decimal("0"))
        escrow_backing = (
            (total_escrow * cover_qty / short_qty).quantize(Decimal("0.01"))
            if cover_qty > Decimal("0")
            else Decimal("0")
        )
        cover_cost = (
            self._paper_notional_inr(canon_symbol, spec, reserve_px, cover_qty, quantity_unit)
            if cover_qty > Decimal("0")
            else Decimal("0")
        )
        open_cost = (
            self._paper_notional_inr(canon_symbol, spec, reserve_px, open_long_qty, quantity_unit)
            if open_long_qty > Decimal("0")
            else Decimal("0")
        )
        return max(Decimal("0"), cover_cost - escrow_backing) + open_cost

    def _apply_paper_fill_locked(
        self,
        *,
        order: OrderSnapshot,
        fill_price: Decimal,
        fill_qty: Decimal,
        now_utc: datetime,
    ) -> tuple[OrderSnapshot, FillSnapshot, PositionSnapshot]:
        self._paper_seq += 1
        spec = self.get_instrument_spec(order.symbol)
        bal = self._ensure_paper_account_locked(order.account_id)

        # 1. Release proportional/full order-level margin lock back to `free` before settlement
        rem_before = order.quantity - order.filled_quantity
        locked_entry = self._paper_locked_by_oid.get(order.order_id)
        if locked_entry is not None:
            acct_id, reserved = locked_entry
            if fill_qty >= rem_before or rem_before <= Decimal("0"):
                self._paper_locked_by_oid.pop(order.order_id, None)
                rel_amt = min(bal["locked"], reserved)
            else:
                rel_amt = min(
                    bal["locked"],
                    (reserved * fill_qty / rem_before).quantize(Decimal("0.01")),
                )
                self._paper_locked_by_oid[order.order_id] = (
                    acct_id,
                    max(Decimal("0"), reserved - rel_amt),
                )
            bal["locked"] -= rel_amt
            bal["free"] += rel_amt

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

        # 2. Double-entry cash & short-escrow settlement (supports close, open, and flip)
        if order.side == OrderSide.SELL:
            close_long_qty = min(fill_qty, max(Decimal("0"), signed_existing))
            open_short_qty = fill_qty - close_long_qty
            if close_long_qty > Decimal("0"):
                bal["free"] += self._paper_notional_inr(
                    order.symbol, spec, fill_price, close_long_qty, order.quantity_unit
                )
            if open_short_qty > Decimal("0"):
                short_notional = self._paper_notional_inr(
                    order.symbol, spec, fill_price, open_short_qty, order.quantity_unit
                )
                bal["free"] -= short_notional
                escrow_add = short_notional * Decimal("2")
                bal["locked"] += escrow_add
                self._paper_short_escrow[pos_key] = (
                    self._paper_short_escrow.get(pos_key, Decimal("0")) + escrow_add
                )
        else:
            existing_short_qty = max(Decimal("0"), -signed_existing)
            cover_short_qty = min(fill_qty, existing_short_qty)
            open_long_qty = fill_qty - cover_short_qty
            if cover_short_qty > Decimal("0"):
                cover_cost = self._paper_notional_inr(
                    order.symbol, spec, fill_price, cover_short_qty, order.quantity_unit
                )
                if cover_short_qty >= existing_short_qty:
                    escrow_rel = self._paper_short_escrow.pop(pos_key, Decimal("0"))
                else:
                    tot_esc = self._paper_short_escrow.get(pos_key, Decimal("0"))
                    escrow_rel = (tot_esc * cover_short_qty / existing_short_qty).quantize(
                        Decimal("0.01")
                    )
                    self._paper_short_escrow[pos_key] = max(Decimal("0"), tot_esc - escrow_rel)
                actual_lock_rel = min(bal["locked"], escrow_rel)
                bal["locked"] -= actual_lock_rel
                bal["free"] += actual_lock_rel - cover_cost
            if open_long_qty > Decimal("0"):
                bal["free"] -= self._paper_notional_inr(
                    order.symbol, spec, fill_price, open_long_qty, order.quantity_unit
                )

        delta = fill_qty if order.side == OrderSide.BUY else -fill_qty
        new_signed = signed_existing + delta

        if new_signed == Decimal("0"):
            new_side = "NET"
            new_avg = Decimal("0")
            unrl = Decimal("0")
        elif (signed_existing >= Decimal("0") and delta > Decimal("0")) or (
            signed_existing <= Decimal("0") and delta < Decimal("0")
        ):
            new_side = "LONG" if new_signed > Decimal("0") else "SHORT"
            total_abs = abs(signed_existing) + abs(delta)
            new_avg = ((abs(signed_existing) * prev_avg) + (abs(delta) * fill_price)) / total_abs
            unit_mult = self._paper_unit_multiplier(order.symbol, spec, order.quantity_unit)
            unrl = ((fill_price - new_avg) * new_signed * unit_mult).quantize(Decimal("0.01"))
        else:
            new_side = "LONG" if new_signed > Decimal("0") else "SHORT"
            new_avg = prev_avg if (signed_existing * new_signed) > Decimal("0") else fill_price
            unit_mult = self._paper_unit_multiplier(order.symbol, spec, order.quantity_unit)
            unrl = ((fill_price - new_avg) * new_signed * unit_mult).quantize(Decimal("0.01"))

        pos_snap = PositionSnapshot(
            route=self.descriptor.route_key,
            account_id=order.account_id,
            symbol=order.symbol,
            position_side=new_side,  # type: ignore[arg-type]
            quantity=abs(new_signed),
            quantity_unit=order.quantity_unit,
            avg_entry_price=new_avg if new_signed != Decimal("0") else None,
            mark_price=fill_price,
            unrealized_pnl=unrl,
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
            self._paper_short_escrow.pop(pos_key, None)
        else:
            if new_side == "LONG":
                self._paper_short_escrow.pop(pos_key, None)
            self._paper_positions[pos_key] = pos_snap

        total_filled = order.filled_quantity + fill_qty
        prev_fill_px = order.avg_fill_price or fill_price
        avg_exec_px = (
            ((order.filled_quantity * prev_fill_px) + (fill_qty * fill_price)) / total_filled
            if order.filled_quantity > Decimal("0")
            else fill_price
        )
        new_status = (
            OrderLifecycleStatus.FILLED
            if total_filled >= order.quantity
            else OrderLifecycleStatus.PARTIALLY_FILLED
        )

        filled_order = OrderSnapshot(
            route=order.route,
            account_id=order.account_id,
            symbol=order.symbol,
            order_id=order.order_id,
            client_order_id=order.client_order_id,
            side=order.side,
            order_type=order.order_type,
            status=new_status,
            quantity=order.quantity,
            filled_quantity=total_filled,
            quantity_unit=order.quantity_unit,
            price=order.price,
            avg_fill_price=avg_exec_px,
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
        self._prune_paper_history_locked()
        return filled_order, fill_snap, pos_snap

    def _try_match_single_paper_order_locked(
        self,
        order: OrderSnapshot,
        ticker: TickerSnapshot,
    ) -> tuple[OrderSnapshot, FillSnapshot | None]:
        now_utc = ticker.observed_at_utc
        ask_px = ticker.ask_price or ticker.last_price
        bid_px = ticker.bid_price or ticker.last_price
        rem_qty = order.quantity - order.filled_quantity
        if rem_qty <= Decimal("0"):
            return order, None

        if order.order_type in {OrderType.STOP_MARKET, OrderType.STOP_LIMIT}:
            already_triggered = bool(order.venue_extensions.get("stop_triggered"))
            if not already_triggered:
                raw_trig = order.venue_extensions.get("trigger_price")
                stop_px = to_decimal(raw_trig, "0")
                trig_ref = ticker.last_price or (ask_px if order.side == OrderSide.BUY else bid_px)
                if stop_px <= Decimal("0") or trig_ref is None:
                    return order, None
                is_hit = trig_ref >= stop_px if order.side == OrderSide.BUY else trig_ref <= stop_px
                if not is_hit:
                    return order, None
                order = OrderSnapshot(
                    route=order.route,
                    account_id=order.account_id,
                    symbol=order.symbol,
                    order_id=order.order_id,
                    client_order_id=order.client_order_id,
                    side=order.side,
                    order_type=order.order_type,
                    status=order.status,
                    quantity=order.quantity,
                    filled_quantity=order.filled_quantity,
                    quantity_unit=order.quantity_unit,
                    price=order.price,
                    avg_fill_price=order.avg_fill_price,
                    position_effect=order.position_effect,
                    strategy_id=order.strategy_id,
                    updated_at_utc=now_utc,
                    venue_extensions={
                        **dict(order.venue_extensions),
                        "stop_triggered": True,
                    },
                )
                self._paper_orders[order.order_id] = order

            if order.order_type == OrderType.STOP_MARKET:
                exec_px = ask_px if order.side == OrderSide.BUY else bid_px
                if exec_px is None:
                    return order, None
                f_ord, f_fill, _ = self._apply_paper_fill_locked(
                    order=order,
                    fill_price=exec_px,
                    fill_qty=rem_qty,
                    now_utc=now_utc,
                )
                return f_ord, f_fill

        if order.price is None:
            return order, None
        if order.side == OrderSide.BUY and ask_px is not None and order.price >= ask_px:
            f_ord, f_fill, _ = self._apply_paper_fill_locked(
                order=order,
                fill_price=min(order.price, ask_px),
                fill_qty=rem_qty,
                now_utc=now_utc,
            )
            return f_ord, f_fill
        if order.side == OrderSide.SELL and bid_px is not None and order.price <= bid_px:
            f_ord, f_fill, _ = self._apply_paper_fill_locked(
                order=order,
                fill_price=max(order.price, bid_px),
                fill_qty=rem_qty,
                now_utc=now_utc,
            )
            return f_ord, f_fill
        return order, None

    def _update_paper_positions_mtm_locked(
        self,
        canon_symbol: str,
        ticker: TickerSnapshot,
    ) -> None:
        ask_px = ticker.ask_price
        bid_px = ticker.bid_price
        mark_px = ticker.last_price
        if mark_px is None:
            if ask_px is not None and bid_px is not None:
                mark_px = (ask_px + bid_px) / Decimal("2")
            else:
                mark_px = ask_px or bid_px
        if mark_px is None or mark_px <= Decimal("0"):
            return

        spec = self.get_instrument_spec(canon_symbol)
        for pos_key, pos in list(self._paper_positions.items()):
            if pos.symbol != canon_symbol or pos.quantity <= Decimal("0"):
                continue
            avg_entry = pos.avg_entry_price or mark_px
            signed_qty = pos.quantity if pos.position_side != "SHORT" else -pos.quantity
            unit_mult = self._paper_unit_multiplier(canon_symbol, spec, pos.quantity_unit)
            unrl = ((mark_px - avg_entry) * signed_qty * unit_mult).quantize(Decimal("0.01"))
            self._paper_positions[pos_key] = PositionSnapshot(
                route=pos.route,
                account_id=pos.account_id,
                symbol=pos.symbol,
                position_side=pos.position_side,
                quantity=pos.quantity,
                quantity_unit=pos.quantity_unit,
                avg_entry_price=pos.avg_entry_price,
                mark_price=mark_px,
                unrealized_pnl=unrl,
                strategy_id=pos.strategy_id,
                observed_at_utc=ticker.observed_at_utc,
                venue_extensions=dict(pos.venue_extensions),
            )

    def _match_resting_paper_orders_locked(
        self,
        canon_symbol: str,
        ticker: TickerSnapshot,
    ) -> list[tuple[str | None, object]]:
        self._update_paper_positions_mtm_locked(canon_symbol, ticker)
        events: list[tuple[str | None, object]] = []
        for order in list(self._paper_orders.values()):
            if order.symbol != canon_symbol or order.status not in ACTIVE_PAPER_STATUSES:
                continue
            f_ord, f_fill = self._try_match_single_paper_order_locked(order, ticker)
            if f_fill is not None:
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

        if request.order_type in {OrderType.MARKET, OrderType.STOP_MARKET}:
            if request.price is not None and request.price != Decimal("0"):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="UDAPI100038",
                    error_message=(
                        f"Paper {request.order_type.value} order must not specify a limit price"
                    ),
                )
        elif request.order_type in {OrderType.LIMIT, OrderType.STOP_LIMIT}:
            if request.price is None or request.price <= Decimal("0"):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="UDAPI100038",
                    error_message=f"Paper {request.order_type.value} order requires price > 0",
                )
            if (request.price % spec.tick_size) != Decimal("0"):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="UDAPI100038",
                    error_message=(
                        f"Price {request.price} not aligned to tick_size {spec.tick_size}"
                    ),
                )

        stop_px: Decimal | None = None
        if request.order_type in {OrderType.STOP_LIMIT, OrderType.STOP_MARKET}:
            raw_stop = (
                request.stop_price if request.stop_price is not None else ext.get("trigger_price")
            )
            cand_stop = to_decimal(raw_stop, "0") if raw_stop is not None else Decimal("0")
            if cand_stop <= Decimal("0"):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="UDAPI100038",
                    error_message=(
                        f"Paper {request.order_type.value} order requires stop_price > 0"
                    ),
                )
            if (cand_stop % spec.tick_size) != Decimal("0"):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="UDAPI100038",
                    error_message=(
                        f"Stop trigger_price {cand_stop} not aligned to tick_size {spec.tick_size}"
                    ),
                )
            if request.order_type == OrderType.STOP_LIMIT and request.price is not None:
                sl_err = validate_upstox_sl_price_order(
                    request.side.value, request.price, cand_stop
                )
                if sl_err is not None:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="UDAPI100038",
                        error_message=sl_err,
                    )
            stop_px = cand_stop

        with self._lock:
            existing_oid = self._paper_order_id_by_coid.get((native_id.account_id, coid))
            if existing_oid is not None:
                existing_ord = self._paper_orders.get(existing_oid)
                if existing_ord is not None and existing_ord.status in ACTIVE_PAPER_STATUSES:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="DUPLICATE_CLIENT_ORDER_ID",
                        error_message=(
                            f"Active paper order already exists for client_order_id={coid!r}"
                        ),
                    )

            bal = self._ensure_paper_account_locked(native_id.account_id)
            seeded_tk = self._tickers.get(canon)
            mkt_ref_px = (
                (seeded_tk.ask_price if request.side == OrderSide.BUY else seeded_tk.bid_price)
                or seeded_tk.last_price
                if seeded_tk is not None
                else Decimal(DEFAULT_PAPER_REF_PRICES_INR.get(canon, "100.00"))
            )
            reserve_px = (
                request.price
                if (request.price is not None and request.price > Decimal("0"))
                else (stop_px if stop_px is not None else mkt_ref_px)
            )
            required = Decimal("0")
            if reserve_px is not None:
                required = self._compute_paper_required_margin_locked(
                    account_id=native_id.account_id,
                    canon_symbol=canon,
                    side=request.side,
                    spec=spec,
                    reserve_px=reserve_px,
                    rem_qty=eff_units,
                    quantity_unit=request.quantity_unit,
                )
                if bal["free"] < required:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="UDAPI1087",
                        error_message=(
                            f"Insufficient paper INR margin: free={bal['free']} < {required}"
                        ),
                    )

            self._paper_seq += 1
            oid = f"PAPER-{self._paper_seq:08d}"
            now_utc = datetime.now(UTC)
            if required > Decimal("0"):
                bal["free"] -= required
                bal["locked"] += required
                self._paper_locked_by_oid[oid] = (native_id.account_id, required)

            validity_str = "IOC" if request.time_in_force == TimeInForce.IOC else "DAY"
            snap_ext: dict[str, Any] = {
                "exchange": "UPSTOX",
                "execution_backend": "local_paper",
                "simulated": True,
                "tag": tag_str,
                "validity": validity_str,
            }
            if stop_px is not None:
                snap_ext["trigger_price"] = str(stop_px)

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
                price=(
                    request.price
                    if (request.price is not None and request.price > Decimal("0"))
                    else None
                ),
                avg_fill_price=None,
                position_effect=request.position_effect,
                strategy_id=request.strategy_id,
                updated_at_utc=now_utc,
                venue_extensions=snap_ext,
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
            elif seeded_tk is not None:
                snap, fill_ev = self._try_match_single_paper_order_locked(snap, seeded_tk)

            # IOC semantics: cancel any remaining unfilled portion immediately and release lock
            if request.time_in_force == TimeInForce.IOC and snap.status in ACTIVE_PAPER_STATUSES:
                self._release_paper_order_lock_locked(oid)
                snap = OrderSnapshot(
                    route=snap.route,
                    account_id=snap.account_id,
                    symbol=snap.symbol,
                    order_id=snap.order_id,
                    client_order_id=snap.client_order_id,
                    side=snap.side,
                    order_type=snap.order_type,
                    status=OrderLifecycleStatus.CANCELED,
                    quantity=snap.quantity,
                    filled_quantity=snap.filled_quantity,
                    quantity_unit=snap.quantity_unit,
                    price=snap.price,
                    avg_fill_price=snap.avg_fill_price,
                    position_effect=snap.position_effect,
                    strategy_id=snap.strategy_id,
                    updated_at_utc=now_utc,
                    venue_extensions=dict(snap.venue_extensions),
                )
                self._paper_orders[oid] = snap

            self._prune_paper_history_locked()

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
        fill_ev: FillSnapshot | None = None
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
            if request.symbol and str(request.symbol).strip():
                try:
                    req_canon = self.canonical_symbol(request.symbol)
                except ContractError as exc:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="UDAPI100038",
                        error_message=str(exc),
                    )
                if req_canon != existing.symbol:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="ORDER_SYMBOL_MISMATCH",
                        error_message=(
                            f"Order {existing.order_id} belongs to {existing.symbol}, "
                            f"not {req_canon}"
                        ),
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
            if existing.order_type == OrderType.MARKET:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="UDAPI100038",
                    error_message="Cannot amend MARKET order",
                )
            if (
                request.quantity_unit is not None
                and request.quantity_unit != existing.quantity_unit
            ):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="UDAPI100038",
                    error_message="Cannot change quantity_unit during amend_order",
                )

            new_px = request.new_price if request.new_price is not None else existing.price
            new_qty = (
                request.new_quantity if request.new_quantity is not None else existing.quantity
            )
            spec = self.get_instrument_spec(existing.symbol)

            if new_qty <= Decimal("0") or new_qty != new_qty.to_integral_value():
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="UDAPI100038",
                    error_message=f"Amended quantity must be a positive integer, got {new_qty}",
                )
            if new_qty <= existing.filled_quantity:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="UDAPI100038",
                    error_message=(
                        f"Amended quantity {new_qty} must exceed filled_quantity "
                        f"{existing.filled_quantity}"
                    ),
                )

            is_comm = is_commodity_lot_segment(existing.symbol)
            units_for_check = (
                new_qty * spec.lot_size
                if (not is_comm and existing.quantity_unit in {"lots", "contracts"})
                else new_qty
            )
            if not is_comm and (units_for_check % spec.lot_size) != Decimal("0"):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="UDAPI100038",
                    error_message=(
                        f"Amended quantity {units_for_check} not aligned to lot_size "
                        f"{spec.lot_size}"
                    ),
                )
            if spec.max_qty is not None and units_for_check > spec.max_qty:
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="UDAPI100038",
                    error_message=(
                        f"Amended quantity {units_for_check} exceeds max_qty {spec.max_qty}"
                    ),
                )

            if existing.order_type in {OrderType.LIMIT, OrderType.STOP_LIMIT}:
                if new_px is None or new_px <= Decimal("0"):
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="UDAPI100038",
                        error_message=(
                            f"Amended {existing.order_type.value} order requires price > 0"
                        ),
                    )
                if (new_px % spec.tick_size) != Decimal("0"):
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
            elif (
                existing.order_type == OrderType.STOP_MARKET
                and request.new_price is not None
                and request.new_price != Decimal("0")
            ):
                return WriteOutcome(
                    status=WriteStatus.DEFINITE_REJECT,
                    intent_id=grant.intent_id,
                    route=self.descriptor.route_key,
                    native_identity=native_id,
                    error_code="UDAPI100038",
                    error_message="STOP_MARKET order cannot set a limit price",
                )

            new_ext = dict(existing.venue_extensions)
            req_ext = request.venue_extensions
            raw_new_trig = req_ext.get("trigger_price")
            if raw_new_trig is not None:
                trig_dec = to_decimal(raw_new_trig, "0")
                if trig_dec <= Decimal("0") or (trig_dec % spec.tick_size) != Decimal("0"):
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="UDAPI100038",
                        error_message=(
                            f"Amended trigger_price {raw_new_trig!r} must be > 0 and aligned to "
                            f"tick_size {spec.tick_size}"
                        ),
                    )
                new_ext["trigger_price"] = str(trig_dec)

            if existing.order_type == OrderType.STOP_LIMIT and new_px is not None:
                eff_trig = to_decimal(new_ext.get("trigger_price"), "0")
                if eff_trig > Decimal("0"):
                    sl_err = validate_upstox_sl_price_order(existing.side.value, new_px, eff_trig)
                    if sl_err is not None:
                        return WriteOutcome(
                            status=WriteStatus.DEFINITE_REJECT,
                            intent_id=grant.intent_id,
                            route=self.descriptor.route_key,
                            native_identity=native_id,
                            error_code="UDAPI100038",
                            error_message=sl_err,
                        )

            # Atomic BUY & uncovered SELL margin check BEFORE mutating locks or balance
            seeded_tk = self._tickers.get(existing.symbol)
            fallback_px = (
                (seeded_tk.ask_price if existing.side == OrderSide.BUY else seeded_tk.bid_price)
                or seeded_tk.last_price
                if seeded_tk is not None
                else Decimal(DEFAULT_PAPER_REF_PRICES_INR.get(existing.symbol, "100.00"))
            )
            trig_fallback = (
                to_decimal(new_ext.get("trigger_price"), "0")
                if new_ext.get("trigger_price") is not None
                else Decimal("0")
            )
            reserve_px = (
                new_px
                if (new_px is not None and new_px > Decimal("0"))
                else (trig_fallback if trig_fallback > Decimal("0") else fallback_px)
            )
            if reserve_px is not None:
                rem_qty = new_qty - existing.filled_quantity
                required = self._compute_paper_required_margin_locked(
                    account_id=existing.account_id,
                    canon_symbol=existing.symbol,
                    side=existing.side,
                    spec=spec,
                    reserve_px=reserve_px,
                    rem_qty=rem_qty,
                    quantity_unit=existing.quantity_unit,
                    exclude_order_id=existing.order_id,
                )
                bal = self._ensure_paper_account_locked(existing.account_id)
                old_entry = self._paper_locked_by_oid.get(existing.order_id)
                old_reserved = (
                    min(bal["locked"], old_entry[1]) if old_entry is not None else Decimal("0")
                )
                if (bal["free"] + old_reserved) < required:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="UDAPI1087",
                        error_message="Insufficient paper INR margin for amended order",
                    )
                self._release_paper_order_lock_locked(existing.order_id)
                if required > Decimal("0"):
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
                quantity_unit=existing.quantity_unit,
                price=(new_px if (new_px is not None and new_px > Decimal("0")) else None),
                avg_fill_price=existing.avg_fill_price,
                position_effect=existing.position_effect,
                strategy_id=existing.strategy_id,
                updated_at_utc=datetime.now(UTC),
                venue_extensions=new_ext,
            )
            self._paper_orders[amended.order_id] = amended
            if seeded_tk is not None:
                amended, fill_ev = self._try_match_single_paper_order_locked(amended, seeded_tk)

        if fill_ev is not None:
            self._emit_event(
                strategy_scope=fill_ev.strategy_id, payload=fill_ev, allow_coalesce=False
            )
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
            if request.symbol and str(request.symbol).strip():
                try:
                    req_canon = self.canonical_symbol(request.symbol)
                except ContractError as exc:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="UDAPI100038",
                        error_message=str(exc),
                    )
                if req_canon != existing.symbol:
                    return WriteOutcome(
                        status=WriteStatus.DEFINITE_REJECT,
                        intent_id=grant.intent_id,
                        route=self.descriptor.route_key,
                        native_identity=native_id,
                        error_code="ORDER_SYMBOL_MISMATCH",
                        error_message=(
                            f"Order {existing.order_id} belongs to {existing.symbol}, "
                            f"not {req_canon}"
                        ),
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
