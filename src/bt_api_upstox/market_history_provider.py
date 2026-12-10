"""Bounded, closed-only Upstox v2/v3 market history provider (`UPSTOX___STK`).

Grounded in Upstox Historical Candle Data v2 & v3:
- v2 (`/v2/historical-candle/{instrument_key}/{interval}/{to_date}/{from_date}`):
  `1m` (`1minute`, 1-month window), `30m` (`30minute`, 1-year window), `1d` (`day`, 1-year window),
  `1w` (`week`, 10-year window), `1M` (`month`, 10-year window).
- v3 (`/v3/historical-candle/{instrument_key}/{unit}/{interval}/{to_date}/{from_date}`):
  `5m` (`minutes/5`), `15m` (`minutes/15`), `1h` (`hours/1`).
- Same-day intraday bars (`/v2/historical-candle/intraday/...` and
  `/v3/historical-candle/intraday/...`) are merged automatically when an intraday timeframe window
  spans the current IST trading day.
"""

from __future__ import annotations

import contextlib
import math
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

from bt_api_base.contracts.errors import ContractError
from bt_api_base.market_history_protocol import MarketBar, MarketHistoryPage, MarketHistoryRequest
from bt_api_base.market_history_provider_protocol import (
    MarketHistoryProviderBinding,
    MarketHistoryProviderContractError,
    MarketHistoryProviderRegistryPort,
    SelectedMarketHistoryRoute,
)
from bt_api_base.market_protocol import MarketInstrumentKey, MarketSubscriptionKey

from bt_api_upstox.auth import UPSTOX_IST_TZ
from bt_api_upstox.containers.bars import project_upstox_bar_snapshots
from bt_api_upstox.errors import is_upstox_payload_error
from bt_api_upstox.feeds.stock import UpstoxRequestDataStock
from bt_api_upstox.normalization import normalize_upstox_timeframe
from bt_api_upstox.symbol_codec import parse_upstox_symbol

__all__ = [
    "UPSTOX_HISTORY_EXCHANGE",
    "UPSTOX_HISTORY_TIMEFRAMES",
    "UpstoxMarketHistoryProvider",
    "UpstoxMarketHistoryProviderError",
    "register_upstox_market_history_provider",
]

UPSTOX_HISTORY_EXCHANGE = "UPSTOX___STK"
_SOURCE_REF = "upstox-api-v2"
_ENTITLEMENT_REF = "upstox-market-data-v2"
_MAX_REQUEST_TIMEOUT_SECONDS = 300.0
_UPSTOX_PAGE_LIMIT = 500
_MAX_SCAN_WINDOWS = 16
UPSTOX_HISTORY_TIMEFRAMES: frozenset[str] = frozenset({"1m", "5m", "15m", "30m", "1h", "1d", "1w"})


class UpstoxMarketHistoryProviderError(RuntimeError):
    """Finite diagnostics for Upstox v2/v3 historical candle queries."""

    _CODES = frozenset(
        {
            "INVALID_HISTORY_REQUEST",
            "UNSUPPORTED_UPSTOX_HISTORY_KEY",
            "UNSUPPORTED_UPSTOX_HISTORY_TIMEFRAME",
            "UPSTOX_HISTORY_END_IN_FUTURE",
            "INVALID_HISTORY_TIMEOUT",
            "HISTORY_PROVIDER_CLOSED",
            "HISTORY_PROVIDER_SCAN_LIMIT",
            "HISTORY_PROVIDER_TIMEOUT",
            "UPSTOX_HISTORY_REQUEST_FAILED",
            "INVALID_UPSTOX_HISTORY_RESPONSE",
        }
    )

    def __init__(self, code: str) -> None:
        if type(code) is not str or code not in self._CODES:
            code = "UPSTOX_HISTORY_REQUEST_FAILED"
        self.code = code
        super().__init__(code)


class UpstoxMarketHistoryProvider:
    """Fetch closed-only Upstox v2/v3 historical candles in strictly bounded windows."""

    def __init__(
        self,
        request_data: UpstoxRequestDataStock,
        *,
        owns_request_data: bool = False,
        monotonic_clock: Callable[[], float] = time.monotonic,
        utc_clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        if not callable(getattr(request_data, "get_kline", None)):
            raise UpstoxMarketHistoryProviderError("UPSTOX_HISTORY_REQUEST_FAILED")
        self._request_data = request_data
        self._owns_request_data = bool(owns_request_data)
        self._monotonic = monotonic_clock
        self._utc_clock = utc_clock
        self._closed = False

    def fetch(self, request: MarketHistoryRequest, timeout_seconds: float) -> MarketHistoryPage:
        if self._closed or bool(getattr(self._request_data, "is_closed", False)):
            raise UpstoxMarketHistoryProviderError("HISTORY_PROVIDER_CLOSED")
        if type(request) is not MarketHistoryRequest:
            raise UpstoxMarketHistoryProviderError("INVALID_HISTORY_REQUEST")
        try:
            timeout = float(timeout_seconds)
        except (OverflowError, TypeError, ValueError):
            raise UpstoxMarketHistoryProviderError("INVALID_HISTORY_TIMEOUT") from None
        if (
            isinstance(timeout_seconds, bool)
            or type(timeout_seconds) not in (int, float)
            or not math.isfinite(timeout)
            or not 0 < timeout <= _MAX_REQUEST_TIMEOUT_SECONDS
        ):
            raise UpstoxMarketHistoryProviderError("INVALID_HISTORY_TIMEOUT")

        key = request.key
        instrument = key.instrument
        if (
            type(key) is not MarketSubscriptionKey
            or key.source_ref != _SOURCE_REF
            or key.entitlement_ref != _ENTITLEMENT_REF
            or instrument.provider != "upstox"
            or instrument.venue != "UPSTOX"
            or instrument.environment not in {"live", "production"}
            or instrument.product_type != "STK"
            or key.channel != "bar"
            or key.depth is not None
        ):
            raise UpstoxMarketHistoryProviderError("UNSUPPORTED_UPSTOX_HISTORY_KEY")
        try:
            seg, ident = parse_upstox_symbol(instrument.native_symbol)
            canon_symbol = f"{seg}|{ident}"
        except ContractError:
            raise UpstoxMarketHistoryProviderError("UNSUPPORTED_UPSTOX_HISTORY_KEY") from None

        timeframe = key.timeframe
        if timeframe not in UPSTOX_HISTORY_TIMEFRAMES:
            raise UpstoxMarketHistoryProviderError("UNSUPPORTED_UPSTOX_HISTORY_TIMEFRAME")
        tf_spec = normalize_upstox_timeframe(timeframe)
        if (
            type(request.limit) is not int
            or request.limit <= 0
            or type(request.bar_duration_seconds) is not int
            or request.bar_duration_seconds != tf_spec.bar_duration_seconds
        ):
            raise UpstoxMarketHistoryProviderError("INVALID_HISTORY_REQUEST")

        start = _parse_utc(request.start_time_utc)
        end = _parse_utc(request.end_time_utc)
        if start >= end:
            raise UpstoxMarketHistoryProviderError("INVALID_HISTORY_REQUEST")
        now = self._utc_clock().astimezone(UTC)
        if end > now:
            raise UpstoxMarketHistoryProviderError("UPSTOX_HISTORY_END_IN_FUTURE")

        has_creds = getattr(self._request_data, "has_credentials", None)
        if callable(has_creds) and not has_creds(for_write=False):
            raise UpstoxMarketHistoryProviderError("UPSTOX_HISTORY_REQUEST_FAILED")

        today_ist = now.astimezone(UPSTOX_IST_TZ).strftime("%Y-%m-%d")
        deadline = self._monotonic() + timeout
        duration = timedelta(seconds=tf_spec.bar_duration_seconds)
        pad_days = max(2, (tf_spec.bar_duration_seconds // 86400) + 2)
        max_chunk = timedelta(days=max(1, tf_spec.max_lookback_days - pad_days))

        found: dict[datetime, Any] = {}
        cursor = start
        windows = 0
        exhausted = False
        fetched_intraday_today = False

        while cursor < end and windows < _MAX_SCAN_WINDOWS:
            if (deadline - self._monotonic()) <= 0:
                break
            seg_end = min(cursor + max_chunk, end)
            from_ist = (cursor - duration).astimezone(UPSTOX_IST_TZ).strftime("%Y-%m-%d")
            to_ist = seg_end.astimezone(UPSTOX_IST_TZ).strftime("%Y-%m-%d")
            try:
                resp = self._request_data.get_kline(
                    canon_symbol,
                    period=timeframe,
                    count=request.limit + 1,
                    from_date=from_ist,
                    to_date=to_ist,
                )
                raw = resp.get_input_data()
            except Exception:
                raise UpstoxMarketHistoryProviderError("UPSTOX_HISTORY_REQUEST_FAILED") from None

            if is_upstox_payload_error(raw):
                raise UpstoxMarketHistoryProviderError("UPSTOX_HISTORY_REQUEST_FAILED")
            try:
                snaps = list(
                    project_upstox_bar_snapshots(
                        raw,
                        route=UPSTOX_HISTORY_EXCHANGE,
                        symbol=canon_symbol,
                        timeframe=timeframe,
                    )
                )
            except Exception:
                raise UpstoxMarketHistoryProviderError("INVALID_UPSTOX_HISTORY_RESPONSE") from None

            if (
                tf_spec.is_intraday_capable
                and not fetched_intraday_today
                and from_ist <= today_ist <= to_ist
                and (deadline - self._monotonic()) > 0
            ):
                fetched_intraday_today = True
                if not snaps:
                    try:
                        intra_resp = self._request_data.get_kline(
                            canon_symbol,
                            period=timeframe,
                            count=request.limit + 1,
                            intraday_only=True,
                        )
                        intra_raw = intra_resp.get_input_data()
                    except Exception:
                        raise UpstoxMarketHistoryProviderError(
                            "UPSTOX_HISTORY_REQUEST_FAILED"
                        ) from None
                    if is_upstox_payload_error(intra_raw):
                        raise UpstoxMarketHistoryProviderError("UPSTOX_HISTORY_REQUEST_FAILED")
                    try:
                        snaps.extend(
                            project_upstox_bar_snapshots(
                                intra_raw,
                                route=UPSTOX_HISTORY_EXCHANGE,
                                symbol=canon_symbol,
                                timeframe=timeframe,
                            )
                        )
                    except Exception:
                        raise UpstoxMarketHistoryProviderError(
                            "INVALID_UPSTOX_HISTORY_RESPONSE"
                        ) from None
                else:
                    with contextlib.suppress(Exception):
                        intra_resp = self._request_data.get_kline(
                            canon_symbol,
                            period=timeframe,
                            count=request.limit + 1,
                            intraday_only=True,
                        )
                        intra_raw = intra_resp.get_input_data()
                        if not is_upstox_payload_error(intra_raw):
                            snaps.extend(
                                project_upstox_bar_snapshots(
                                    intra_raw,
                                    route=UPSTOX_HISTORY_EXCHANGE,
                                    symbol=canon_symbol,
                                    timeframe=timeframe,
                                )
                            )

            windows += 1
            observed_now = self._utc_clock().astimezone(UTC)
            for snap in snaps:
                closed_at = snap.open_time_utc + duration
                if snap.open_time_utc >= start and closed_at <= end and closed_at <= observed_now:
                    found[snap.open_time_utc] = snap

            cursor = seg_end
            exhausted = cursor >= end
            if len(found) > request.limit:
                break

        ordered = [found[dt] for dt in sorted(found.keys())]
        has_more = len(ordered) > request.limit
        selected = ordered[: request.limit]
        bars = tuple(
            MarketBar(
                open_time_utc=_format_utc(b.open_time_utc),
                close_time_utc=_format_utc(b.open_time_utc + duration),
                open=format(b.open, "f"),
                high=format(b.high, "f"),
                low=format(b.low, "f"),
                close=format(b.close, "f"),
                volume=format(b.volume, "f"),
            )
            for b in selected
        )

        if has_more:
            complete = False
        elif exhausted:
            complete = True
        elif bars:
            complete = False
        else:
            raise UpstoxMarketHistoryProviderError(
                "HISTORY_PROVIDER_TIMEOUT"
                if self._monotonic() >= deadline
                else "HISTORY_PROVIDER_SCAN_LIMIT"
            )

        observed = self._utc_clock().astimezone(UTC)
        next_start = None if complete else bars[-1].close_time_utc
        return MarketHistoryPage(
            request=request,
            bars=bars,
            complete=complete,
            next_start_time_utc=next_start,
            observed_at_utc=_format_utc(observed),
        )

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._owns_request_data:
            self._request_data.disconnect()


def register_upstox_market_history_provider(
    registry: MarketHistoryProviderRegistryPort,
) -> None:
    """Register `UPSTOX___STK` into `MarketHistoryProviderRegistryPort`."""
    if not isinstance(registry, MarketHistoryProviderRegistryPort):
        raise MarketHistoryProviderContractError("MARKET_HISTORY_PROVIDER_ADAPTER_INVALID")
    registry.register(UPSTOX_HISTORY_EXCHANGE, _create_upstox_market_history_binding)


def _create_upstox_market_history_binding(
    route: SelectedMarketHistoryRoute,
) -> MarketHistoryProviderBinding:
    if type(route) is not SelectedMarketHistoryRoute:
        raise MarketHistoryProviderContractError("MARKET_HISTORY_PROVIDER_ROUTE_INVALID")
    if (
        route.exchange_name != UPSTOX_HISTORY_EXCHANGE
        or not isinstance(route.client, UpstoxRequestDataStock)
        or route.environment not in {"live", "production"}
        or type(route.instrument) is not MarketInstrumentKey
        or route.instrument.provider != "upstox"
        or route.instrument.venue != "UPSTOX"
        or route.instrument.product_type != "STK"
    ):
        raise MarketHistoryProviderContractError("MARKET_HISTORY_PROVIDER_ROUTE_INVALID")
    try:
        parse_upstox_symbol(route.instrument.native_symbol)
    except ContractError:
        raise MarketHistoryProviderContractError("MARKET_HISTORY_PROVIDER_ROUTE_INVALID") from None
    if route.timeframe not in UPSTOX_HISTORY_TIMEFRAMES:
        raise MarketHistoryProviderContractError("MARKET_HISTORY_PROVIDER_TIMEFRAME_UNAVAILABLE")
    key = MarketSubscriptionKey(
        source_ref=_SOURCE_REF,
        entitlement_ref=_ENTITLEMENT_REF,
        instrument=route.instrument,
        channel="bar",
        timeframe=route.timeframe,
    )
    adapter = UpstoxMarketHistoryProvider(route.client)
    return MarketHistoryProviderBinding(
        key=key,
        adapter=adapter,
        default_limit=_UPSTOX_PAGE_LIMIT,
        page_size=_UPSTOX_PAGE_LIMIT,
        max_pages=_MAX_SCAN_WINDOWS,
        max_rows=_UPSTOX_PAGE_LIMIT * _MAX_SCAN_WINDOWS,
        request_timeout_seconds=30.0,
    )


def _parse_utc(value: str) -> datetime:
    if type(value) is not str or not value or value != value.strip():
        raise UpstoxMarketHistoryProviderError("INVALID_HISTORY_REQUEST")
    iso_text = value[:-1] + "+00:00" if value.endswith(("Z", "z")) else value
    try:
        parsed = datetime.fromisoformat(iso_text)
    except Exception:
        raise UpstoxMarketHistoryProviderError("INVALID_HISTORY_REQUEST") from None
    if parsed.tzinfo is None or parsed.utcoffset() != timedelta(0):
        raise UpstoxMarketHistoryProviderError("INVALID_HISTORY_REQUEST")
    return parsed.astimezone(UTC)


def _format_utc(value: datetime) -> str:
    text = value.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
    if "." in text:
        text = text.replace(".000000Z", "Z")
    return text
