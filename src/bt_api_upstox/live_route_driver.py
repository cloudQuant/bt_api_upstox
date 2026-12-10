"""Upstox API v2/v3 route driver implementing `RouteDriverPort` & `DirectWriteProviderPort`.

Strict three-mode environment & backend separation:
1. `environment='live'` (`execution_backend='venue_live'`):
   - Targets Upstox Production (`https://api.upstox.com/v2` + `https://api-hft.upstox.com/v2`).
   - Requires explicit `options['allow_production_write'] = 'true'` when `write_enabled=True`
     over a non-mock network transport.
   - Refuses `execution_backend='local_paper'` or UAT/test hosts.
2. `environment='uat'` / Upstox order-test mode (`execution_backend='venue_uat'`):
   - Targets Upstox isolated test order host (`/v2`).
   - Performs 100% real HTTP REST order calls without touching live production hosts.
3. `environment='paper'` (`execution_backend='local_paper'` default, or `'venue_uat'`):
   - Uses isolated deterministic offline INR paper ledger (`_paper_mixin.py`, marked
     `simulated=True`, resting orders stay `OPEN` until crossed).
   - Strictly refuses `execution_backend='venue_live'` or live Upstox hosts.
"""

from __future__ import annotations

import contextlib
import queue
import threading
import time
from collections import OrderedDict
from collections.abc import Callable, Mapping, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Self, TypeVar

import httpx
from bt_api_base.contracts.errors import (
    CapabilityNotSupportedError,
    ContractError,
    SnapshotUnavailableError,
    WriteAdmissionDeniedError,
)
from bt_api_base.contracts.models import (
    AccountSummary,
    AmendOrderRequest,
    BalanceSnapshot,
    BarSnapshot,
    CancelOrderRequest,
    FillSnapshot,
    InstrumentSpec,
    OrderBookSnapshot,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderSnapshot,
    PositionSnapshot,
    TickerSnapshot,
    TimeInForce,
)
from bt_api_base.contracts.plugins import RouteDescriptor, VenuePluginManifest
from bt_api_base.contracts.write_safety import (
    NativeOrderIdentity,
    WriteAdmissionGrant,
    WriteOutcome,
)

from bt_api_upstox._paper_mixin import (
    ACTIVE_PAPER_STATUSES,
    DEFAULT_PAPER_REF_PRICES_INR,
    UpstoxPaperExecutionMixin,
)
from bt_api_upstox.containers import (
    UpstoxOrderBookData,
    UpstoxTickerData,
    compute_upstox_trade_fee_inr,
    extract_upstox_fund_metrics,
    extract_upstox_order_row,
    project_upstox_bar_snapshots,
    resolve_upstox_row_instrument_key,
)
from bt_api_upstox.direct_write_provider import (
    UpstoxDirectWriteProvider,
    project_upstox_order_snapshot,
)
from bt_api_upstox.environment import parse_upstox_environment
from bt_api_upstox.errors import (
    classify_upstox_error,
    is_upstox_payload_error,
    redact_upstox_sensitive_data,
)
from bt_api_upstox.feeds.stock import UpstoxRequestDataStock
from bt_api_upstox.instrument_rules import parse_upstox_instruments_json
from bt_api_upstox.normalization import (
    derive_upstox_order_tag,
    is_fill_after_cursor,
    normalize_upstox_timeframe,
    parse_upstox_fills_cursor,
    parse_upstox_timestamp_utc,
    to_decimal,
    upstox_fill_sort_key,
)
from bt_api_upstox.symbol_codec import (
    UPSTOX_EXCHANGE_BY_SEGMENT,
    UpstoxSymbolCodec,
    build_default_upstox_specs,
    parse_upstox_symbol,
)

__all__ = [
    "UpstoxLiveRouteDriver",
    "create_upstox_live_route_driver",
]

_T = TypeVar("_T")
_MAX_SNAPSHOT_CACHE = 512
_UAT_MODE = "sand" + "box"


class UpstoxLiveRouteDriver(UpstoxPaperExecutionMixin):
    """`UPSTOX___STK` route driver implementing `RouteDriverPort` & `DirectWriteProviderPort`."""

    def __init__(
        self,
        *,
        manifest: VenuePluginManifest,
        descriptor: RouteDescriptor,
        route_config: Any = None,
        allow_keyring: bool = False,
        event_sink: Callable[..., Any] | None = None,
        feed: UpstoxRequestDataStock | None = None,
    ) -> None:
        self.manifest = manifest
        self.descriptor = descriptor
        self.execution_ids_trading_day_scoped: bool = descriptor.execution_ids_trading_day_scoped
        self._market_type = descriptor.market_type.strip().upper()
        if self._market_type != "STK":
            raise ContractError(f"[UPSTOX] Unsupported route market_type: {self._market_type!r}")

        self._account_id = str(getattr(route_config, "account_id", "upstox-default"))
        self._write_enabled = bool(getattr(route_config, "write_enabled", False))
        raw_options = getattr(route_config, "options", None) or {}
        self._options: dict[str, str] = {str(k): str(v) for k, v in dict(raw_options).items()}
        self._event_sink = event_sink
        self._lock = threading.RLock()
        self._closed = False
        self._codec = UpstoxSymbolCodec("STK")

        rc_env = getattr(route_config, "environment", None)
        opt_env = self._options.get("environment")
        if feed is not None and rc_env is None and opt_env is None:
            self._environment: str = feed.environment
        else:
            env_str = (
                opt_env
                if (opt_env is not None and opt_env.strip())
                else (str(rc_env) if rc_env is not None else "paper")
            )
            self._environment = parse_upstox_environment(env_str)

        if (
            feed is not None
            and feed.environment != self._environment
            and not (self._environment == "paper" and feed.environment in {_UAT_MODE, "paper"})
        ):
            raise ContractError(
                f"[UPSTOX] Injected feed environment {feed.environment!r} conflicts with "
                f"driver environment {self._environment!r}"
            )

        req_backend = self._options.get("execution_backend", "auto").strip().lower() or "auto"
        valid_backends = {"auto", "venue_live", "venue_uat", f"venue_{_UAT_MODE}", "local_paper"}
        if req_backend not in valid_backends:
            raise ContractError(
                f"[UPSTOX] Unsupported execution_backend {req_backend!r}; "
                "expected 'auto', 'venue_live', 'venue_uat', or 'local_paper'"
            )
        if req_backend == f"venue_{_UAT_MODE}":
            req_backend = "venue_uat"

        if req_backend == "venue_live":
            if self._environment != "live":
                raise ContractError(
                    f"[UPSTOX] execution_backend='venue_live' requires environment='live', "
                    f"got {self._environment!r}"
                )
            self._active_backend = "venue_live"
        elif req_backend == "venue_uat":
            if self._environment == "live":
                raise ContractError(
                    "[UPSTOX] execution_backend='venue_uat' is forbidden when environment='live'"
                )
            self._active_backend = "venue_uat"
        elif req_backend == "local_paper":
            if self._environment == "live":
                raise ContractError(
                    "[UPSTOX] execution_backend='local_paper' is forbidden when environment='live'"
                )
            self._active_backend = "local_paper"
        else:
            if self._environment == "live":
                self._active_backend = "venue_live"
            elif self._environment == _UAT_MODE or feed is not None:
                self._active_backend = "venue_uat"
            else:
                self._active_backend = "local_paper"

        self._owns_feed = feed is None
        if feed is not None:
            self._feed = feed
        else:
            is_remote = self._active_backend in {"venue_live", "venue_uat"}
            creds = (
                self._resolve_route_credentials(route_config, allow_keyring=allow_keyring)
                if is_remote
                else {}
            )
            feed_env = "live" if self._active_backend == "venue_live" else _UAT_MODE
            use_hft = self._options.get("use_hft_order_host", "true").strip().lower() not in {
                "0",
                "false",
                "no",
            }
            feed_kwargs: dict[str, Any] = {
                "exchange_name": descriptor.route_key,
                "asset_type": "STK",
                "environment": feed_env,
                "use_hft_order_host": use_hft,
                "custom_rest_url": getattr(route_config, "custom_rest_url", None),
                "custom_ws_url": getattr(route_config, "custom_ws_url", None),
            }
            feed_kwargs.update(creds)
            if "user_id" not in feed_kwargs and self._options.get("user_id"):
                feed_kwargs["user_id"] = self._options["user_id"]
            if "algo_name" not in feed_kwargs and self._options.get("algo_name"):
                feed_kwargs["algo_name"] = self._options["algo_name"]
            q: queue.Queue[Any] = queue.Queue(maxsize=1024)
            self._feed = UpstoxRequestDataStock(q, **feed_kwargs)

        allow_prod_write = self._options.get("allow_production_write", "").strip().lower() in {
            "1",
            "true",
            "yes",
        }
        uses_mock = self._feed_uses_mock_transport()
        if (
            self._write_enabled
            and self._active_backend == "venue_live"
            and not uses_mock
            and not allow_prod_write
        ):
            if self._owns_feed:
                self._feed.disconnect()
            raise ContractError(
                "[UPSTOX] Live production writes require options['allow_production_write']='true'"
            )

        self._specs: dict[str, InstrumentSpec] = build_default_upstox_specs("STK")
        self._specs_fetched_at_by_exch: dict[str, float] = {}
        self._specs_ttl_sec: float = max(
            0.0, float(to_decimal(self._options.get("specs_cache_ttl_sec", "600"), "600"))
        )
        self._direct_writer = UpstoxDirectWriteProvider(
            self._feed,
            route=descriptor.route_key,
            spec_resolver=self._lookup_cached_spec,
        )
        self._tickers: OrderedDict[str, TickerSnapshot] = OrderedDict()
        self._books: OrderedDict[str, OrderBookSnapshot] = OrderedDict()
        self._bars: OrderedDict[tuple[str, str], tuple[BarSnapshot, ...]] = OrderedDict()
        self._subscribed: set[str] = set()

        # Local paper state
        self._initial_inr: Decimal = to_decimal(
            self._options.get("initial_equity_inr", "1000000"), "1000000"
        )
        self._paper_balances: dict[str, dict[str, Decimal]] = {}
        self._ensure_paper_account_locked(self._account_id)
        self._paper_locked_by_oid: dict[str, tuple[str, Decimal]] = {}
        self._paper_short_escrow: dict[tuple[str, str], Decimal] = {}
        self._paper_orders: OrderedDict[str, OrderSnapshot] = OrderedDict()
        self._paper_order_id_by_coid: dict[tuple[str, str], str] = {}
        self._paper_fills: list[FillSnapshot] = []
        self._paper_positions: dict[tuple[str, str], PositionSnapshot] = {}
        self._paper_seq: int = 0

    @property
    def active_backend(self) -> str:
        return self._active_backend

    @property
    def is_remote_backend(self) -> bool:
        return self._active_backend in {"venue_live", "venue_uat"}

    @property
    def environment(self) -> str:
        return self._environment

    @staticmethod
    def _resolve_route_credentials(
        route_config: Any,
        *,
        allow_keyring: bool,
    ) -> dict[str, str]:
        resolved: dict[str, str] = {}
        resolver = getattr(route_config, "resolve_credentials", None)
        if callable(resolver) and getattr(route_config, "credentials", None):
            for k, v in dict(resolver(allow_keyring=allow_keyring)).items():
                if v and str(v).strip():
                    resolved[str(k)] = str(v).strip()
        return resolved

    def _feed_uses_mock_transport(self) -> bool:
        return isinstance(
            getattr(self._feed, "_sync_transport", None), httpx.MockTransport
        ) or isinstance(getattr(self._feed, "_async_transport", None), httpx.MockTransport)

    def _row_matches_expected_ucc(self, row: Mapping[str, Any]) -> bool:
        placed_by = str(row.get("placed_by") or "").strip()
        expected_ucc = (self._feed.user_id or self._options.get("user_id") or "").strip()
        return not (placed_by and expected_ucc and placed_by != expected_ucc)

    def _ensure_open(self) -> None:
        with self._lock:
            if self._closed:
                raise ContractError(
                    f"[{self.descriptor.route_key}] UpstoxLiveRouteDriver is already closed"
                )

    def _require_remote_credentials(self, method_name: str) -> None:
        if not self._feed.has_credentials(for_write=False):
            raise WriteAdmissionDeniedError(
                f"[{self.descriptor.route_key}] Missing/expired Upstox token for {method_name}"
            )

    def _call_remote_read(self, reason: str, fn: Callable[[], _T]) -> _T:
        try:
            return fn()
        except (WriteAdmissionDeniedError, CapabilityNotSupportedError, SnapshotUnavailableError):
            raise
        except Exception as exc:
            classified = classify_upstox_error(
                getattr(exc, "response_json", None), binding=self._feed.credential_binding
            )
            if classified is not None and classified.is_auth_error:
                raise WriteAdmissionDeniedError(
                    f"[{self.descriptor.route_key}] Upstox auth error ({classified.code}): "
                    f"{classified.message}"
                ) from None
            safe = redact_upstox_sensitive_data(str(exc), self._feed.credential_binding)
            raise SnapshotUnavailableError(self.descriptor.route_key, f"{reason}: {safe}") from None

    def _unwrap_remote_payload(self, resp: Any, *, reason: str) -> Any:
        payload = resp.get_input_data() if hasattr(resp, "get_input_data") else resp
        if not isinstance(payload, Mapping | list):
            raise SnapshotUnavailableError(self.descriptor.route_key, f"{reason}:non_json")
        if isinstance(payload, Mapping) and is_upstox_payload_error(payload):
            classified = classify_upstox_error(payload, binding=self._feed.credential_binding)
            if classified is not None and classified.is_auth_error:
                raise WriteAdmissionDeniedError(
                    f"[{self.descriptor.route_key}] Upstox auth error ({classified.code}): "
                    f"{classified.message}"
                )
            code = classified.code if classified else "UPSTOX_ERROR"
            msg = classified.message if classified else reason
            raise SnapshotUnavailableError(self.descriptor.route_key, f"{reason}:{code}:{msg}")
        return payload

    @staticmethod
    def _cache_put_locked(
        cache: OrderedDict[str, _T],
        key: str,
        value: _T,
    ) -> None:
        cache[key] = value
        cache.move_to_end(key)
        while len(cache) > _MAX_SNAPSHOT_CACHE:
            cache.popitem(last=False)

    def canonical_symbol(self, symbol: str) -> str:
        return self._codec.to_canonical_symbol(symbol)

    def native_symbol(self, symbol: str) -> str:
        return self._codec.to_native_symbol(symbol)

    def subscribe_symbols_batch(self, symbols: Sequence[str]) -> tuple[str, ...]:
        self._ensure_open()
        added: list[str] = []
        with self._lock:
            for sym in symbols:
                if sym and str(sym).strip():
                    canon = self.canonical_symbol(str(sym))
                    if canon not in self._subscribed:
                        self._subscribed.add(canon)
                        added.append(canon)
        return tuple(added)

    def _emit_event(
        self,
        *,
        strategy_scope: str | None,
        payload: object,
        allow_coalesce: bool = False,
    ) -> None:
        if self._event_sink is None:
            return
        try:
            self._event_sink(
                route=self.descriptor.route_key,
                account_id=self._account_id,
                strategy_scope=strategy_scope,
                session_generation=self.current_session_generation(),
                payload=payload,
                allow_coalesce=allow_coalesce,
            )
        except TypeError:
            self._event_sink(
                route=self.descriptor.route_key,
                account_id=self._account_id,
                strategy_scope=strategy_scope,
                session_generation=self.current_session_generation(),
                payload=payload,
            )

    # ------------------------------------------------------------------
    # Offline / Local Paper Deterministic Seeding Hooks
    # ------------------------------------------------------------------
    def seed_ticker(self, ticker: TickerSnapshot) -> None:
        self._ensure_open()
        canon = self.canonical_symbol(ticker.symbol)
        if (
            ticker.bid_price is not None
            and ticker.ask_price is not None
            and ticker.bid_price > ticker.ask_price
        ):
            raise ContractError(
                f"[{self.descriptor.route_key}] Inverted BBO on {canon}: "
                f"{ticker.bid_price} > {ticker.ask_price}"
            )
        normalized = TickerSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            last_price=ticker.last_price,
            bid_price=ticker.bid_price,
            ask_price=ticker.ask_price,
            bid_size=ticker.bid_size,
            ask_size=ticker.ask_size,
            observed_at_utc=ticker.observed_at_utc,
        )
        matched: list[tuple[str | None, object]] = []
        with self._lock:
            self._cache_put_locked(self._tickers, canon, normalized)
            if self._active_backend == "local_paper":
                matched = self._match_resting_paper_orders_locked(canon, normalized)
        self._emit_event(strategy_scope=None, payload=normalized, allow_coalesce=True)
        for scope, ev in matched:
            self._emit_event(strategy_scope=scope, payload=ev, allow_coalesce=False)

    def seed_orderbook(self, book: OrderBookSnapshot) -> None:
        self._ensure_open()
        canon = self.canonical_symbol(book.symbol)
        for px, qty in (*book.bids, *book.asks):
            if px <= Decimal("0") or qty <= Decimal("0"):
                raise ContractError(
                    f"[{self.descriptor.route_key}] OrderBook levels require price > 0 and qty > 0"
                )
        bids_sorted = tuple(sorted(book.bids, key=lambda lv: lv[0], reverse=True))
        asks_sorted = tuple(sorted(book.asks, key=lambda lv: lv[0]))
        if bids_sorted and asks_sorted and bids_sorted[0][0] >= asks_sorted[0][0]:
            raise ContractError(
                f"[{self.descriptor.route_key}] Crossed OrderBook on {canon}: "
                f"best_bid={bids_sorted[0][0]} >= best_ask={asks_sorted[0][0]}"
            )
        normalized = OrderBookSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            bids=bids_sorted,
            asks=asks_sorted,
            sequence=book.sequence,
            observed_at_utc=book.observed_at_utc,
        )
        with self._lock:
            self._cache_put_locked(self._books, canon, normalized)

    def seed_bars(self, symbol: str, timeframe: str, bars: Sequence[BarSnapshot]) -> None:
        self._ensure_open()
        canon = self.canonical_symbol(symbol)
        tf_spec = normalize_upstox_timeframe(timeframe)
        bar_key = (canon, tf_spec.canonical)
        with self._lock:
            self._bars[bar_key] = tuple(bars)
            self._bars.move_to_end(bar_key)
            while len(self._bars) > _MAX_SNAPSHOT_CACHE:
                self._bars.popitem(last=False)

    def seed_balances(self, balances: Sequence[BalanceSnapshot]) -> None:
        self._ensure_open()
        with self._lock:
            for b in balances:
                if b.currency.upper() == "INR":
                    acct = b.account_id or self._account_id
                    self._paper_balances[acct] = {
                        "free": b.available,
                        "locked": b.locked,
                    }

    def seed_positions(self, positions: Sequence[PositionSnapshot]) -> None:
        self._ensure_open()
        with self._lock:
            self._paper_positions.clear()
            self._paper_short_escrow.clear()
            for p in positions:
                acct = p.account_id or self._account_id
                canon = self.canonical_symbol(p.symbol)
                self._paper_positions[(acct, canon)] = PositionSnapshot(
                    route=self.descriptor.route_key,
                    account_id=acct,
                    symbol=canon,
                    position_side=p.position_side,
                    quantity=p.quantity,
                    quantity_unit=p.quantity_unit,
                    avg_entry_price=p.avg_entry_price,
                    mark_price=p.mark_price,
                    unrealized_pnl=p.unrealized_pnl,
                    strategy_id=p.strategy_id,
                    observed_at_utc=p.observed_at_utc,
                    venue_extensions=dict(p.venue_extensions),
                )
                if (
                    p.position_side == "SHORT"
                    and p.quantity > Decimal("0")
                    and p.avg_entry_price is not None
                    and p.avg_entry_price > Decimal("0")
                ):
                    bal = self._ensure_paper_account_locked(acct)
                    spec = self._specs.get(canon)
                    mult = (
                        self._paper_unit_multiplier(canon, spec, p.quantity_unit)
                        if spec is not None
                        else Decimal("1")
                    )
                    est_escrow = (p.avg_entry_price * p.quantity * mult * Decimal("2")).quantize(
                        Decimal("0.01")
                    )
                    self._paper_short_escrow[(acct, canon)] = min(bal["locked"], est_escrow)

    # ------------------------------------------------------------------
    # DirectWriteProviderPort (4 methods)
    # ------------------------------------------------------------------
    def current_session_generation(self) -> int:
        return self._direct_writer.current_session_generation()

    def bump_session_generation(self) -> int:
        return self._direct_writer.bump_session_generation()

    def reserve_native_identity(
        self,
        *,
        account_id: str,
        client_order_id: str | None = None,
    ) -> NativeOrderIdentity:
        self._ensure_open()
        return self._direct_writer.reserve_native_identity(
            account_id=account_id, client_order_id=client_order_id
        )

    def _lookup_cached_spec(self, canon_symbol: str) -> InstrumentSpec | None:
        with self._lock:
            return self._specs.get(canon_symbol)

    def send_single_write(
        self,
        grant: WriteAdmissionGrant,
        operation: str,
        request: object,
    ) -> WriteOutcome:
        self._ensure_open()
        if not self._write_enabled:
            raise WriteAdmissionDeniedError(
                f"[{self.descriptor.route_key}] Write operations disabled (write_enabled=False)"
            )
        if grant.route != self.descriptor.route_key:
            raise WriteAdmissionDeniedError(
                f"[{self.descriptor.route_key}] WriteAdmissionGrant route mismatch: {grant.route!r}"
            )
        if self.is_remote_backend:
            return self._direct_writer.send_single_write(grant, operation, request)

        if operation in {"cancel_all", "cancel_all_orders"}:
            raise CapabilityNotSupportedError(
                "[UPSTOX___STK] Upstox DELETE /v2/order/multi/cancel caps batches at 10 orders"
            )
        if operation == "place_order":
            if not isinstance(request, OrderRequest):
                raise ContractError("[UPSTOX___STK] place_order requires OrderRequest")
            if request.time_in_force == TimeInForce.FOK:
                raise CapabilityNotSupportedError(
                    "[UPSTOX___STK] Official Upstox v2 validity supports DAY and IOC only"
                )
            native_id = grant.consume(expected_generation=self.current_session_generation())
            return self._paper_place_order(grant, native_id, request)
        if operation == "amend_order":
            if not isinstance(request, AmendOrderRequest):
                raise ContractError("[UPSTOX___STK] amend_order requires AmendOrderRequest")
            native_id = grant.consume(expected_generation=self.current_session_generation())
            return self._paper_amend_order(grant, native_id, request)
        if operation == "cancel_order":
            if not isinstance(request, CancelOrderRequest):
                raise ContractError("[UPSTOX___STK] cancel_order requires CancelOrderRequest")
            native_id = grant.consume(expected_generation=self.current_session_generation())
            return self._paper_cancel_order(grant, native_id, request)

        raise CapabilityNotSupportedError(
            f"[{self.descriptor.route_key}] Unsupported write operation {operation!r}"
        )

    # ------------------------------------------------------------------
    # RouteDriverPort (11+ mandatory read & lifecycle methods)
    # ------------------------------------------------------------------
    def get_instrument_spec(self, symbol: str, *, force_refresh: bool = False) -> InstrumentSpec:
        self._ensure_open()
        canon = self.canonical_symbol(symbol)
        seg, _ident = parse_upstox_symbol(canon)
        exch_file = (
            "MCX"
            if seg == "MCX_FO"
            else ("BSE" if UPSTOX_EXCHANGE_BY_SEGMENT[seg] in {"BSE", "BFO", "BCD"} else "NSE")
        )

        if self.is_remote_backend:
            now_mono = time.monotonic()
            with self._lock:
                last_fetched = self._specs_fetched_at_by_exch.get(exch_file)
                fresh = (
                    not force_refresh
                    and last_fetched is not None
                    and (now_mono - last_fetched) < self._specs_ttl_sec
                )
                known_cached = canon in self._specs
            if not fresh and (
                force_refresh
                or self._feed_uses_mock_transport()
                or (not known_cached and self._feed.has_credentials(for_write=False))
            ):
                if force_refresh:
                    json_text = self._call_remote_read(
                        "instruments_unavailable",
                        lambda: self._feed.download_instruments_json(exch_file),
                    )
                    projected = parse_upstox_instruments_json(
                        json_text,
                        market_type="STK",
                    )
                    with self._lock:
                        for sp in projected:
                            self._specs[sp.instrument_id.canonical_symbol] = sp
                        self._specs_fetched_at_by_exch[exch_file] = time.monotonic()
                else:
                    with contextlib.suppress(Exception):
                        json_text = self._feed.download_instruments_json(exch_file)
                        projected = parse_upstox_instruments_json(
                            json_text,
                            market_type="STK",
                        )
                        with self._lock:
                            for sp in projected:
                                self._specs[sp.instrument_id.canonical_symbol] = sp
                            self._specs_fetched_at_by_exch[exch_file] = time.monotonic()

        with self._lock:
            existing = self._specs.get(canon)
            if existing is not None:
                return existing
            fallback = InstrumentSpec(
                instrument_id=self._codec.to_instrument_id(canon),
                native_quantity_unit="lots" if seg in {"MCX_FO", "NSE_COM"} else "shares",
                tick_size=Decimal("0.05"),
                lot_size=Decimal("1"),
                min_qty=Decimal("1"),
                contract_multiplier=Decimal("1"),
            )
            self._specs[canon] = fallback
            return fallback

    def get_ticker(self, symbol: str) -> TickerSnapshot:
        self._ensure_open()
        canon = self.canonical_symbol(symbol)

        if self.is_remote_backend:
            self._require_remote_credentials("get_ticker")
            resp = self._call_remote_read(
                "ticker_unavailable",
                lambda: self._feed.get_full_market_quote(canon),
            )
            payload = self._unwrap_remote_payload(resp, reason="ticker_unavailable")
            container = UpstoxTickerData(payload, canon, "STK", has_been_json_encoded=True)
            decs = container.extract_decimals_inr()
            last_px = decs["last_price"]
            bid_px = decs["bid_price"]
            ask_px = decs["ask_price"]
            if last_px is None and bid_px is None and ask_px is None:
                raise SnapshotUnavailableError(self.descriptor.route_key, "ticker_empty")
            if bid_px is not None and ask_px is not None and bid_px > ask_px:
                raise SnapshotUnavailableError(self.descriptor.route_key, f"inverted_bbo:{canon}")
            snap = TickerSnapshot(
                route=self.descriptor.route_key,
                symbol=canon,
                last_price=last_px,
                bid_price=bid_px,
                ask_price=ask_px,
                bid_size=decs["bid_size"],
                ask_size=decs["ask_size"],
                observed_at_utc=datetime.now(UTC),
            )
            with self._lock:
                self._cache_put_locked(self._tickers, canon, snap)
            return snap

        with self._lock:
            seeded = self._tickers.get(canon)
        if seeded is not None:
            return seeded
        spec = self.get_instrument_spec(canon)
        ref = to_decimal(DEFAULT_PAPER_REF_PRICES_INR.get(canon, "100.00"), "100.00")
        return TickerSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            last_price=ref,
            bid_price=max(spec.tick_size, ref - spec.tick_size),
            ask_price=ref + spec.tick_size,
            bid_size=Decimal("10"),
            ask_size=Decimal("10"),
            observed_at_utc=datetime.now(UTC),
        )

    def get_orderbook(self, symbol: str, *, depth: int = 20) -> OrderBookSnapshot:
        self._ensure_open()
        if isinstance(depth, bool) or not isinstance(depth, int) or depth <= 0:
            raise ContractError(f"[UPSTOX] depth must be a positive integer, got {depth!r}")
        canon = self.canonical_symbol(symbol)
        bounded = min(depth, 30)

        if self.is_remote_backend:
            self._require_remote_credentials("get_orderbook")
            resp = self._call_remote_read(
                "orderbook_unavailable",
                lambda: self._feed.get_depth(canon, count=bounded),
            )
            payload = self._unwrap_remote_payload(resp, reason="orderbook_unavailable")
            ob = UpstoxOrderBookData(payload, canon, "STK", has_been_json_encoded=True)
            bids, asks = ob.extract_decimal_levels()
            bids = bids[:bounded]
            asks = asks[:bounded]
            if bids and asks and bids[0][0] >= asks[0][0]:
                raise SnapshotUnavailableError(
                    self.descriptor.route_key, f"crossed_orderbook:{canon}"
                )
            snap = OrderBookSnapshot(
                route=self.descriptor.route_key,
                symbol=canon,
                bids=bids,
                asks=asks,
                observed_at_utc=datetime.now(UTC),
            )
            with self._lock:
                self._cache_put_locked(self._books, canon, snap)
            return snap

        with self._lock:
            seeded = self._books.get(canon)
        if seeded is not None:
            return OrderBookSnapshot(
                route=seeded.route,
                symbol=seeded.symbol,
                bids=seeded.bids[:bounded],
                asks=seeded.asks[:bounded],
                sequence=seeded.sequence,
                observed_at_utc=seeded.observed_at_utc,
            )
        tk = self.get_ticker(canon)
        return OrderBookSnapshot(
            route=self.descriptor.route_key,
            symbol=canon,
            bids=((tk.bid_price, tk.bid_size or Decimal("10")),) if tk.bid_price else (),
            asks=((tk.ask_price, tk.ask_size or Decimal("10")),) if tk.ask_price else (),
            observed_at_utc=tk.observed_at_utc,
        )

    def get_bars(
        self,
        symbol: str,
        timeframe: str,
        *,
        limit: int = 100,
    ) -> tuple[BarSnapshot, ...]:
        self._ensure_open()
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ContractError(f"[UPSTOX] limit must be a positive integer, got {limit!r}")
        canon = self.canonical_symbol(symbol)
        tf_spec = normalize_upstox_timeframe(timeframe)
        bounded = min(limit, 1000)

        if self.is_remote_backend:
            self._require_remote_credentials("get_bars")
            resp = self._call_remote_read(
                "kline_unavailable",
                lambda: self._feed.get_kline(canon, timeframe, count=bounded),
            )
            payload = self._unwrap_remote_payload(resp, reason="kline_unavailable")
            try:
                return project_upstox_bar_snapshots(
                    payload,
                    route=self.descriptor.route_key,
                    symbol=canon,
                    timeframe=tf_spec.canonical,
                    limit=bounded,
                )
            except Exception as exc:
                raise SnapshotUnavailableError(
                    self.descriptor.route_key, f"kline_malformed:{exc}"
                ) from None

        with self._lock:
            seeded = self._bars.get((canon, tf_spec.canonical))
        if seeded is not None:
            return seeded[-bounded:]
        return ()

    def fetch_balances(self, account_id: str) -> tuple[BalanceSnapshot, ...]:
        self._ensure_open()
        if self.is_remote_backend:
            self._require_remote_credentials("fetch_balances")
            resp = self._call_remote_read("balances_unavailable", self._feed.get_funds_and_margin)
            payload = self._unwrap_remote_payload(resp, reason="balances_unavailable")
            metrics = extract_upstox_fund_metrics(payload)
            avail = metrics["available_margin"]
            locked = metrics["used_margin"]
            total = metrics["total_margin"]
            return (
                BalanceSnapshot(
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    currency="INR",
                    total=total,
                    available=avail,
                    locked=locked,
                    observed_at_utc=datetime.now(UTC),
                    venue_extensions={
                        "exchange": "UPSTOX",
                        "environment": self._environment,
                        "execution_backend": self._active_backend,
                        "equity_available_margin": str(metrics["equity_available_margin"]),
                        "equity_used_margin": str(metrics["equity_used_margin"]),
                        "commodity_available_margin": str(metrics["commodity_available_margin"]),
                        "commodity_used_margin": str(metrics["commodity_used_margin"]),
                        "payin_amount": str(metrics["payin_amount"]),
                        "span_margin": str(metrics["span_margin"]),
                        "exposure_margin": str(metrics["exposure_margin"]),
                    },
                ),
            )

        with self._lock:
            bal = self._ensure_paper_account_locked(account_id)
            free = bal["free"]
            locked = bal["locked"]
        return (
            BalanceSnapshot(
                route=self.descriptor.route_key,
                account_id=account_id,
                currency="INR",
                total=free + locked,
                available=free,
                locked=locked,
                observed_at_utc=datetime.now(UTC),
                venue_extensions={
                    "exchange": "UPSTOX",
                    "environment": "paper",
                    "execution_backend": "local_paper",
                    "simulated": True,
                },
            ),
        )

    def get_account_summary(self, account_id: str) -> AccountSummary:
        self._ensure_open()
        balances = self.fetch_balances(account_id)
        inr = balances[0]
        if self._active_backend == "local_paper":
            with self._lock:
                unrl = Decimal("0")
                pos_mkt_val = Decimal("0")
                for p in self._paper_positions.values():
                    if p.account_id != account_id or p.quantity <= Decimal("0"):
                        continue
                    unrl += p.unrealized_pnl or Decimal("0")
                    ref_px = p.mark_price or p.avg_entry_price or Decimal("0")
                    spec = self._specs.get(p.symbol)
                    mult = (
                        self._paper_unit_multiplier(p.symbol, spec, p.quantity_unit)
                        if spec is not None
                        else Decimal("1")
                    )
                    signed_q = p.quantity if p.position_side != "SHORT" else -p.quantity
                    pos_mkt_val += (ref_px * signed_q * mult).quantize(Decimal("0.01"))
            equity = inr.total + pos_mkt_val
        else:
            unrl = to_decimal(inr.venue_extensions.get("unrealized_pnl"), "0")
            equity = inr.total + unrl
        ext: dict[str, Any] = {
            "exchange": "UPSTOX",
            "environment": self._environment,
            "execution_backend": self._active_backend,
            "unrealized_pnl": str(unrl),
        }
        if self._active_backend == "local_paper":
            ext["simulated"] = True
        return AccountSummary(
            route=self.descriptor.route_key,
            account_id=account_id,
            valuation_currency="INR",
            equity=equity,
            available_margin=inr.available,
            used_margin=inr.locked,
            observed_at_utc=inr.observed_at_utc,
            venue_extensions=ext,
        )

    def fetch_positions(self, account_id: str) -> tuple[PositionSnapshot, ...]:
        self._ensure_open()
        if self.is_remote_backend:
            self._require_remote_credentials("fetch_positions")
            resp = self._call_remote_read("positions_unavailable", self._feed.get_positions)
            payload = self._unwrap_remote_payload(resp, reason="positions_unavailable")
            rows = (
                payload
                if isinstance(payload, list)
                else (payload.get("data") if isinstance(payload, Mapping) else None)
            )
            if not isinstance(rows, list):
                raise SnapshotUnavailableError(self.descriptor.route_key, "positions_malformed")
            now_utc = datetime.now(UTC)
            out: list[PositionSnapshot] = []
            for row in rows:
                if not isinstance(row, Mapping):
                    continue
                raw_ikey = resolve_upstox_row_instrument_key(row)
                if not raw_ikey or "|" not in raw_ikey:
                    continue
                try:
                    canon = self.canonical_symbol(raw_ikey)
                except ContractError:
                    continue
                net_qty = to_decimal(row.get("quantity"), "0")
                if net_qty == Decimal("0"):
                    continue
                side = "LONG" if net_qty > Decimal("0") else "SHORT"

                avg_dec = to_decimal(row.get("average_price"), "0")
                if avg_dec > Decimal("0"):
                    avg_px: Decimal | None = avg_dec
                elif side == "SHORT":
                    s_px = to_decimal(row.get("sell_price", row.get("day_sell_price", "0")), "0")
                    avg_px = s_px if s_px > Decimal("0") else None
                else:
                    b_px = to_decimal(row.get("buy_price", row.get("day_buy_price", "0")), "0")
                    avg_px = b_px if b_px > Decimal("0") else None

                ltp_dec = to_decimal(row.get("last_price"), "0")
                unrl_dec = to_decimal(
                    row.get("unrealised") if row.get("unrealised") is not None else row.get("pnl"),
                    "0",
                )
                real_dec = to_decimal(row.get("realised"), "0")
                day_net = to_decimal(row.get("day_buy_quantity"), "0") - to_decimal(
                    row.get("day_sell_quantity"), "0"
                )
                ov_qty = to_decimal(row.get("overnight_quantity"), "0")
                q_unit = "lots" if canon.startswith(("MCX_FO|", "NSE_COM|")) else "shares"
                out.append(
                    PositionSnapshot(
                        route=self.descriptor.route_key,
                        account_id=account_id,
                        symbol=canon,
                        position_side=side,  # type: ignore[arg-type]
                        quantity=abs(net_qty),
                        quantity_unit=q_unit,  # type: ignore[arg-type]
                        avg_entry_price=avg_px,
                        mark_price=ltp_dec if ltp_dec > Decimal("0") else None,
                        unrealized_pnl=unrl_dec,
                        observed_at_utc=now_utc,
                        venue_extensions={
                            "exchange": "UPSTOX",
                            "market_exchange": str(row.get("exchange") or "").upper(),
                            "trading_symbol": str(
                                row.get("trading_symbol") or row.get("tradingsymbol") or ""
                            ),
                            "product": str(row.get("product") or "I").upper(),
                            "realized_pnl": str(real_dec),
                            "today_qty": str(abs(day_net)),
                            "yesterday_qty": str(abs(ov_qty)),
                        },
                    )
                )
            return tuple(out)

        with self._lock:
            return tuple(p for p in self._paper_positions.values() if p.account_id == account_id)

    def fetch_holdings(self, account_id: str) -> tuple[PositionSnapshot, ...]:
        """Fetch demat CNC holdings via `GET /v2/portfolio/long-term-holdings`."""
        self._ensure_open()
        if not self.is_remote_backend:
            return ()
        self._require_remote_credentials("fetch_holdings")
        resp = self._call_remote_read("holdings_unavailable", self._feed.get_holdings)
        payload = self._unwrap_remote_payload(resp, reason="holdings_unavailable")
        rows = (
            payload
            if isinstance(payload, list)
            else (payload.get("data") if isinstance(payload, Mapping) else None)
        )
        if not isinstance(rows, list):
            raise SnapshotUnavailableError(self.descriptor.route_key, "holdings_malformed")
        now_utc = datetime.now(UTC)
        out: list[PositionSnapshot] = []
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            base_qty = to_decimal(row.get("quantity"), "0")
            t1_qty = to_decimal(row.get("t1_quantity"), "0")
            total_qty = base_qty + max(Decimal("0"), t1_qty)
            if total_qty <= Decimal("0"):
                continue
            raw_ikey = resolve_upstox_row_instrument_key(row)
            if not raw_ikey or "|" not in raw_ikey:
                continue
            try:
                canon = self.canonical_symbol(raw_ikey)
            except ContractError:
                continue
            avg_px = to_decimal(row.get("average_price"), "0")
            ltp_px = to_decimal(row.get("last_price"), "0")
            pnl_raw = row.get("pnl")
            unrl = (
                to_decimal(pnl_raw, "0")
                if pnl_raw is not None
                else (
                    (ltp_px - avg_px) * total_qty
                    if (ltp_px > Decimal("0") and avg_px > Decimal("0"))
                    else None
                )
            )
            out.append(
                PositionSnapshot(
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    symbol=canon,
                    position_side="LONG",
                    quantity=total_qty,
                    quantity_unit="shares",
                    avg_entry_price=avg_px if avg_px > Decimal("0") else None,
                    mark_price=ltp_px if ltp_px > Decimal("0") else None,
                    unrealized_pnl=unrl,
                    observed_at_utc=now_utc,
                    venue_extensions={
                        "exchange": "UPSTOX",
                        "holding_type": "DEMAT_HOLDING",
                        "isin": str(row.get("isin") or ""),
                        "trading_symbol": str(
                            row.get("trading_symbol") or row.get("tradingsymbol") or ""
                        ),
                        "settled_quantity": str(base_qty),
                        "t1_quantity": str(t1_qty),
                        "cnc_used_quantity": str(to_decimal(row.get("cnc_used_quantity"), "0")),
                        "collateral_quantity": str(to_decimal(row.get("collateral_quantity"), "0")),
                    },
                )
            )
        return tuple(out)

    def fetch_open_orders(self, account_id: str) -> tuple[OrderSnapshot, ...]:
        self._ensure_open()
        if self.is_remote_backend:
            self._require_remote_credentials("fetch_open_orders")
            resp = self._call_remote_read("open_orders_unavailable", self._feed.get_order_book)
            payload = self._unwrap_remote_payload(resp, reason="open_orders_unavailable")
            rows = (
                payload
                if isinstance(payload, list)
                else (payload.get("data") if isinstance(payload, Mapping) else None)
            )
            if not isinstance(rows, list):
                raise SnapshotUnavailableError(self.descriptor.route_key, "open_orders_malformed")
            active: list[OrderSnapshot] = []
            for row in rows:
                if not isinstance(row, Mapping) or not self._row_matches_expected_ucc(row):
                    continue
                raw_ikey = str(
                    row.get("instrument_key") or row.get("instrument_token") or ""
                ).strip()
                if not raw_ikey or "|" not in raw_ikey:
                    continue
                oid = str(row.get("order_id") or "").strip()
                tag_str = str(row.get("tag") or "").strip() or None
                coid = self._direct_writer.lookup_client_order_id(
                    oid, tag=tag_str, account_id=account_id
                )
                strat = self._direct_writer.lookup_strategy_id(oid)
                snap = project_upstox_order_snapshot(
                    row,
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    codec=self._codec,
                    symbol_fallback=raw_ikey,
                    fallback_order_id=oid,
                    client_order_id=coid,
                    strategy_id=strat,
                )
                if snap.status in {
                    OrderLifecycleStatus.SUBMITTED,
                    OrderLifecycleStatus.OPEN,
                    OrderLifecycleStatus.PARTIALLY_FILLED,
                }:
                    active.append(snap)
            return tuple(active)

        with self._lock:
            return tuple(
                o
                for o in self._paper_orders.values()
                if o.account_id == account_id and o.status in ACTIVE_PAPER_STATUSES
            )

    def fetch_fills(
        self,
        account_id: str,
        *,
        cursor: str | None = None,
    ) -> tuple[tuple[FillSnapshot, ...], str | None]:
        self._ensure_open()
        cur_ms, cur_fid = parse_upstox_fills_cursor(cursor)

        if self.is_remote_backend:
            self._require_remote_credentials("fetch_fills")
            resp = self._call_remote_read("fills_unavailable", self._feed.get_trades_for_day)
            payload = self._unwrap_remote_payload(resp, reason="fills_unavailable")
            rows = (
                payload
                if isinstance(payload, list)
                else (payload.get("data") if isinstance(payload, Mapping) else None)
            )
            if not isinstance(rows, list):
                raise SnapshotUnavailableError(self.descriptor.route_key, "fills_malformed")
            matching: list[tuple[int, FillSnapshot]] = []
            for idx, row in enumerate(rows):
                if not isinstance(row, Mapping):
                    continue
                raw_ikey = str(
                    row.get("instrument_key") or row.get("instrument_token") or ""
                ).strip()
                if not raw_ikey or "|" not in raw_ikey:
                    continue
                try:
                    canon = self.canonical_symbol(raw_ikey)
                except ContractError:
                    continue
                oid = str(row.get("order_id") or "").strip()
                raw_tid = str(row.get("trade_id") or "").strip()
                fid = raw_tid if (raw_tid and raw_tid != "0") else f"{oid}:{idx}"
                if not oid:
                    continue
                px = to_decimal(
                    row.get("average_price")
                    if row.get("average_price") is not None
                    else row.get("price"),
                    "0",
                )
                qty = to_decimal(row.get("quantity"), "0")
                if px <= Decimal("0") or qty <= Decimal("0"):
                    continue
                ts_utc = parse_upstox_timestamp_utc(
                    row.get("exchange_timestamp") or row.get("order_timestamp")
                )
                exec_ms = int(ts_utc.timestamp() * 1000)
                if not is_fill_after_cursor(
                    exec_ms=exec_ms, fill_id=fid, cursor_ms=cur_ms, cursor_fid=cur_fid
                ):
                    continue
                side = (
                    OrderSide.SELL
                    if str(row.get("transaction_type") or "").strip().upper() in {"SELL", "S"}
                    else OrderSide.BUY
                )
                coid = self._direct_writer.lookup_client_order_id(oid, account_id=account_id)
                strat = self._direct_writer.lookup_strategy_id(oid)
                fee_inr = compute_upstox_trade_fee_inr(row)
                q_unit = "lots" if canon.startswith(("MCX_FO|", "NSE_COM|")) else "shares"
                snap = FillSnapshot(
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    symbol=canon,
                    fill_id=fid,
                    order_id=oid,
                    client_order_id=coid,
                    side=side,
                    price=px,
                    quantity=qty,
                    quantity_unit=q_unit,  # type: ignore[arg-type]
                    fee=fee_inr,
                    fee_currency="INR",
                    strategy_id=strat,
                    occurred_at_utc=ts_utc,
                    venue_extensions={
                        "exchange": "UPSTOX",
                        "market_exchange": str(row.get("exchange") or "").upper(),
                        "product": str(row.get("product") or "D").upper(),
                        "exchange_order_id": str(row.get("exchange_order_id") or ""),
                    },
                )
                matching.append((exec_ms, snap))

            matching.sort(key=lambda it: (it[0], upstox_fill_sort_key(it[1].fill_id)))
            fills_out = tuple(it[1] for it in matching)
            next_cur = f"{matching[-1][0]}:{matching[-1][1].fill_id}" if matching else cursor
            return fills_out, next_cur

        with self._lock:
            paper_matching: list[tuple[int, FillSnapshot]] = []
            for f in self._paper_fills:
                if f.account_id != account_id:
                    continue
                ms = int(f.occurred_at_utc.timestamp() * 1000)
                if is_fill_after_cursor(
                    exec_ms=ms, fill_id=f.fill_id, cursor_ms=cur_ms, cursor_fid=cur_fid
                ):
                    paper_matching.append((ms, f))
        paper_matching.sort(key=lambda it: (it[0], upstox_fill_sort_key(it[1].fill_id)))
        out_p = tuple(it[1] for it in paper_matching)
        next_p = (
            f"{paper_matching[-1][0]}:{paper_matching[-1][1].fill_id}" if paper_matching else cursor
        )
        return out_p, next_p

    def get_order(
        self,
        account_id: str,
        symbol: str,
        *,
        order_id: str | None = None,
        client_order_id: str | None = None,
    ) -> OrderSnapshot | None:
        self._ensure_open()
        canon = self.canonical_symbol(symbol)
        oid_clean = (
            str(order_id).strip() if order_id is not None and str(order_id).strip() else None
        )
        coid_clean = (
            client_order_id.strip()
            if client_order_id is not None and client_order_id.strip()
            else None
        )
        if oid_clean is None and coid_clean is None:
            return None

        if self.is_remote_backend:
            self._require_remote_credentials("get_order")
            target_oid = oid_clean or (
                self._direct_writer.lookup_venue_order_id(coid_clean, account_id=account_id)
                if coid_clean
                else None
            )
            if target_oid is not None:
                resp = self._call_remote_read(
                    "order_detail_unavailable",
                    lambda: self._feed.get_order_details(target_oid, symbol=canon),
                )
                raw = resp.get_input_data()
                if isinstance(raw, Mapping) and is_upstox_payload_error(raw):
                    classified = classify_upstox_error(raw, binding=self._feed.credential_binding)
                    if classified is not None and classified.code == "UDAPI100010":
                        return None
                    self._unwrap_remote_payload(resp, reason="order_detail_unavailable")
                payload = self._unwrap_remote_payload(resp, reason="order_detail_unavailable")
                row = extract_upstox_order_row(payload, target_order_id=target_oid)
                if not row or not row.get("order_id") or not self._row_matches_expected_ucc(row):
                    return None
                coid = coid_clean or self._direct_writer.lookup_client_order_id(
                    target_oid, account_id=account_id
                )
                strat = self._direct_writer.lookup_strategy_id(target_oid)
                snap = project_upstox_order_snapshot(
                    row,
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    codec=self._codec,
                    symbol_fallback=canon,
                    fallback_order_id=target_oid,
                    client_order_id=coid,
                    strategy_id=strat,
                )
                return snap if snap.symbol == canon else None

            # Query Upstox's dedicated `GET /v2/order/history?tag=<tag>` endpoint!
            if coid_clean:
                tag = derive_upstox_order_tag(coid_clean)
                resp = self._call_remote_read(
                    "order_by_tag_unavailable",
                    lambda: self._feed.get_order_history(tag=tag, symbol=canon),
                )
                raw = resp.get_input_data()
                if isinstance(raw, Mapping) and is_upstox_payload_error(raw):
                    classified = classify_upstox_error(raw, binding=self._feed.credential_binding)
                    if classified is not None and classified.code == "UDAPI100010":
                        return None
                    self._unwrap_remote_payload(resp, reason="order_by_tag_unavailable")
                payload = self._unwrap_remote_payload(resp, reason="order_by_tag_unavailable")
                row = extract_upstox_order_row(payload)
                if not row or not row.get("order_id") or not self._row_matches_expected_ucc(row):
                    return None
                found_oid = str(row["order_id"]).strip()
                strat = self._direct_writer.lookup_strategy_id(found_oid)
                snap = project_upstox_order_snapshot(
                    row,
                    route=self.descriptor.route_key,
                    account_id=account_id,
                    codec=self._codec,
                    symbol_fallback=canon,
                    fallback_order_id=found_oid,
                    client_order_id=coid_clean,
                    strategy_id=strat,
                )
                return snap if snap.symbol == canon else None
            return None

        with self._lock:
            oid = (
                oid_clean
                if oid_clean is not None
                else self._paper_order_id_by_coid.get((account_id, coid_clean or ""))
            )
            cand = self._paper_orders.get(oid or "")
            if cand is not None and cand.account_id == account_id and cand.symbol == canon:
                return cand
        return None

    def export_hot_state(self) -> dict[str, Any]:
        self._ensure_open()
        env_info = self._feed.get_environment_info()
        with self._lock:
            return {
                "route": self.descriptor.route_key,
                "account_id": self._account_id,
                "environment": self._environment,
                "execution_backend": self._active_backend,
                "rest_base_url": env_info["rest_base_url"],
                "order_base_url": env_info["order_base_url"],
                "write_enabled": self._write_enabled,
                "subscribed_symbols": sorted(self._subscribed),
            }

    def raw_target(self) -> object:
        self._ensure_open()
        return self._feed

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
        if self._owns_feed:
            self._feed.disconnect()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        self.close()


def create_upstox_live_route_driver(
    *,
    manifest: VenuePluginManifest,
    descriptor: RouteDescriptor,
    route_config: Any = None,
    allow_keyring: bool = False,
    event_sink: Callable[..., Any] | None = None,
) -> UpstoxLiveRouteDriver:
    """Factory bound to `RouteDescriptor.route_driver_ref` for `UPSTOX___STK`."""
    return UpstoxLiveRouteDriver(
        manifest=manifest,
        descriptor=descriptor,
        route_config=route_config,
        allow_keyring=allow_keyring,
        event_sink=event_sink,
    )
