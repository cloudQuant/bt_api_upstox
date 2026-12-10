"""Full official Upstox API v2/v3 REST surface for `UPSTOX___STK` (`UpstoxRequestDataStock`)."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from bt_api_base.containers.requestdatas.request_data import RequestData
from bt_api_base.contracts.errors import ContractError

from bt_api_upstox.auth import UPSTOX_IST_TZ, validate_no_control_chars
from bt_api_upstox.containers import (
    UpstoxAccountData,
    UpstoxBalanceData,
    UpstoxOrderBookData,
    UpstoxOrderData,
    UpstoxPositionData,
    UpstoxSymbolData,
    UpstoxTickerData,
    UpstoxTradeData,
    expand_upstox_historical_bars,
)
from bt_api_upstox.errors import is_upstox_payload_error
from bt_api_upstox.feeds.request_base import UpstoxRequestData
from bt_api_upstox.instrument_rules import parse_upstox_instruments_json
from bt_api_upstox.normalization import (
    default_upstox_date_window,
    derive_upstox_order_tag,
    normalize_upstox_order_type,
    normalize_upstox_product_code,
    normalize_upstox_timeframe,
    normalize_upstox_validity,
    to_decimal,
    validate_upstox_sl_price_order,
)
from bt_api_upstox.symbol_codec import UpstoxSymbolCodec

__all__ = ["UpstoxRequestDataStock"]

UPSTOX_MAX_QUOTE_INSTRUMENTS = 500
UPSTOX_MAX_MULTI_CANCEL_ORDERS = 10
UPSTOX_MAX_MULTI_PLACE_ORDERS = 25


def _require_positive_int(raw: Any, *, field_name: str) -> int:
    if isinstance(raw, bool) or raw is None:
        raise ContractError(f"[UPSTOX] {field_name} must be a positive integer, got {raw!r}")
    dec = to_decimal(raw, default=None)
    if dec <= Decimal("0") or dec != dec.to_integral_value():
        raise ContractError(f"[UPSTOX] {field_name} must be a positive integer, got {raw!r}")
    return int(dec)


def _require_non_negative_int(raw: Any, *, field_name: str, max_value: int | None = None) -> int:
    if isinstance(raw, bool) or raw is None:
        raise ContractError(f"[UPSTOX] {field_name} must be a non-negative integer, got {raw!r}")
    dec = to_decimal(raw, default=None)
    if dec < Decimal("0") or dec != dec.to_integral_value():
        raise ContractError(f"[UPSTOX] {field_name} must be a non-negative integer, got {raw!r}")
    val = int(dec)
    if max_value is not None and val > max_value:
        raise ContractError(f"[UPSTOX] {field_name} ({val}) cannot exceed {max_value}")
    return val


def _validate_iso_date(raw_date: str, *, field_name: str) -> str:
    cleaned = validate_no_control_chars(str(raw_date or "").strip(), field_name=field_name)
    try:
        dt = datetime.strptime(cleaned, "%Y-%m-%d")
    except ValueError as exc:
        raise ContractError(
            f"[UPSTOX] {field_name} must be YYYY-MM-DD calendar date, got {raw_date!r}"
        ) from exc
    return dt.strftime("%Y-%m-%d")


def _validate_iso_date_window(
    from_date: str,
    to_date: str,
    *,
    from_field: str = "from_date",
    to_field: str = "to_date",
) -> tuple[str, str]:
    clean_from = _validate_iso_date(from_date, field_name=from_field)
    clean_to = _validate_iso_date(to_date, field_name=to_field)
    if clean_from > clean_to:
        raise ContractError(
            f"[UPSTOX] Inverted date range: {from_field} ({clean_from}) > {to_field} ({clean_to})"
        )
    return clean_from, clean_to


def _extract_rows_list(raw: Any) -> list[Mapping[str, Any]]:
    if isinstance(raw, list):
        return [r for r in raw if isinstance(r, Mapping)]
    if isinstance(raw, Mapping):
        data_val = raw.get("data")
        if isinstance(data_val, list):
            return [r for r in data_val if isinstance(r, Mapping)]
        if isinstance(data_val, Mapping):
            return [data_val]
    return []


def _norm_result(items: list[Any], raw: Any) -> tuple[list[Any], bool]:
    for item in items:
        freeze_fn = getattr(item, "freeze", None)
        if callable(freeze_fn):
            freeze_fn()
    return items, not is_upstox_payload_error(raw)


class UpstoxRequestDataStock(UpstoxRequestData):
    """Complete Upstox API v2/v3 feed covering Orders, Portfolio, Quotes, Candles, & WS Auth."""

    def __init__(self, data_queue: Any = None, **kwargs: Any) -> None:
        super().__init__(data_queue, **kwargs)
        self._codec = UpstoxSymbolCodec(self.asset_type)

    # ------------------------------------------------------------------
    # 1. Account, Profile, Funds, Static IP, Kill Switch & Margins
    # ------------------------------------------------------------------
    def get_profile(self, *, extra_data: Mapping[str, Any] | None = None) -> RequestData:
        """`GET /v2/user/profile`."""
        return self.request(
            "get_profile",
            extra_data=extra_data,
            operation_kind="read",
            normalize_func=lambda raw, ed: _norm_result(
                [UpstoxAccountData(raw, "INR", ed.get("asset_type", "STK"), True).init_data()],
                raw,
            ),
        )

    def get_account(
        self,
        symbol: Any = "INR",
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del kwargs
        return self.get_funds_and_margin(
            extra_data=extra_data if isinstance(extra_data, Mapping) else {"symbol_name": symbol}
        )

    def get_funds_and_margin(
        self,
        *,
        segment: str | None = None,
        use_v3: bool = False,
        extra_data: Mapping[str, Any] | None = None,
    ) -> RequestData:
        """`GET /v2/user/get-funds-and-margin` (optional `segment` = `SEC` or `COM`)."""
        params: dict[str, Any] = {}
        if segment and str(segment).strip():
            seg = validate_no_control_chars(str(segment).strip().upper(), field_name="segment")
            if seg not in {"SEC", "COM"}:
                raise ContractError(f"[UPSTOX] segment must be 'SEC' or 'COM', got {segment!r}")
            params["segment"] = seg
        key = "get_funds_and_margin_v3" if use_v3 else "get_funds_and_margin"
        return self.request(
            key,
            params=params or None,
            extra_data=extra_data,
            operation_kind="read",
            normalize_func=lambda raw, ed: _norm_result(
                [
                    UpstoxBalanceData(
                        raw,
                        "INR",
                        ed.get("asset_type", "STK"),
                        True,
                        account_id=self.user_id or None,
                    ).init_data()
                ],
                raw,
            ),
        )

    def get_balance(
        self,
        symbol: Any = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del symbol
        seg = kwargs.get("segment")
        return self.get_funds_and_margin(
            segment=str(seg) if seg is not None else None,
            extra_data=extra_data if isinstance(extra_data, Mapping) else None,
        )

    def get_user_ip(self) -> RequestData:
        """`GET /v2/user/ip` — view registered primary & secondary static IPs."""
        return self.request("get_user_ip", operation_kind="read")

    def update_user_ip(
        self,
        *,
        primary_ip: str,
        secondary_ip: str | None = None,
    ) -> RequestData:
        """`PUT /v2/user/ip` — configure registered static IPs for SEBI algo compliance."""
        p_ip = validate_no_control_chars(str(primary_ip or "").strip(), field_name="primary_ip")
        if not p_ip:
            raise ContractError("[UPSTOX] primary_ip must be non-empty")
        body: dict[str, Any] = {"primary_ip": p_ip}
        if secondary_ip and str(secondary_ip).strip():
            body["secondary_ip"] = validate_no_control_chars(
                str(secondary_ip).strip(), field_name="secondary_ip"
            )
        return self.request("update_user_ip", body=body, operation_kind="write")

    def get_kill_switch(self) -> RequestData:
        """`GET /v2/user/kill-switch`."""
        return self.request("get_kill_switch", operation_kind="read")

    def update_kill_switch(self, segments: Sequence[str]) -> RequestData:
        """`POST /v2/user/kill-switch` — disable specified trading segments (12h cooldown)."""
        cleaned = [
            validate_no_control_chars(str(s).strip().upper(), field_name="segment")
            for s in segments
            if str(s).strip()
        ]
        if not cleaned:
            raise ContractError("[UPSTOX] update_kill_switch requires at least one segment")
        return self.request("update_kill_switch", body=cleaned, operation_kind="write")

    def get_brokerage(
        self,
        *,
        instrument_token: str,
        quantity: int,
        product: str,
        transaction_type: str,
        price: Decimal | float | str,
    ) -> RequestData:
        """`GET /v2/charges/brokerage`."""
        canon = self._codec.to_canonical_symbol(instrument_token)
        prod = normalize_upstox_product_code(product)
        txn = str(transaction_type).strip().upper()
        if txn not in {"BUY", "SELL"}:
            raise ContractError(f"[UPSTOX] transaction_type must be BUY or SELL, got {txn!r}")
        qty_int = _require_positive_int(quantity, field_name="quantity")
        px_dec = to_decimal(price, default=None)
        if px_dec < Decimal("0"):
            raise ContractError(f"[UPSTOX] price must be >= 0, got {price!r}")
        return self.request(
            "get_brokerage",
            params={
                "instrument_token": canon,
                "quantity": qty_int,
                "product": prod,
                "transaction_type": txn,
                "price": float(px_dec),
            },
            operation_kind="read",
        )

    def calculate_margin(self, instruments: Sequence[Mapping[str, Any]]) -> RequestData:
        """`POST /v2/charges/margin` (up to 20 instruments)."""
        if not instruments or len(instruments) > 20:
            raise ContractError("[UPSTOX] calculate_margin requires 1..20 instruments")
        return self.request(
            "post_margin", body={"instruments": list(instruments)}, operation_kind="read"
        )

    # ------------------------------------------------------------------
    # 2. Market Quotes, LTP, OHLC, Depth & Option Chain (v2/v3)
    # ------------------------------------------------------------------
    def _join_instrument_keys(self, symbols: str | Sequence[str]) -> tuple[str, str]:
        if isinstance(symbols, str):
            raw_list = [s.strip() for s in symbols.split(",") if s.strip()]
        else:
            raw_list = [str(s).strip() for s in symbols if str(s).strip()]
        if not raw_list:
            raise ContractError("[UPSTOX] At least one instrument_key is required")
        if len(raw_list) > UPSTOX_MAX_QUOTE_INSTRUMENTS:
            raise ContractError(
                f"[UPSTOX] Market Quote API caps requests at {UPSTOX_MAX_QUOTE_INSTRUMENTS} "
                f"instrument_keys (got {len(raw_list)})"
            )
        canons = [self._codec.to_canonical_symbol(s) for s in raw_list]
        return canons[0], ",".join(canons)

    def get_full_market_quote(
        self,
        symbols: str | Sequence[str],
        *,
        extra_data: Mapping[str, Any] | None = None,
    ) -> RequestData:
        """`GET /v2/market-quote/quotes?instrument_key=...` (up to 500 keys)."""
        primary, joined = self._join_instrument_keys(symbols)
        return self.request(
            "get_full_market_quote",
            params={"instrument_key": joined},
            extra_data={"symbol_name": primary, **(dict(extra_data) if extra_data else {})},
            operation_kind="read",
            normalize_func=lambda raw, ed: _norm_result(
                [
                    UpstoxTickerData(
                        raw, ed.get("symbol_name", primary), ed.get("asset_type", "STK"), True
                    ).init_data()
                ],
                raw,
            ),
        )

    def get_ltp(
        self,
        symbols: str | Sequence[str],
        *,
        use_v3: bool = False,
        extra_data: Mapping[str, Any] | None = None,
    ) -> RequestData:
        """`GET /v2/market-quote/ltp?instrument_key=...` (or `/v3/market-quote/ltp`)."""
        primary, joined = self._join_instrument_keys(symbols)
        key = "get_market_quote_ltp_v3" if use_v3 else "get_market_quote_ltp"
        return self.request(
            key,
            params={"instrument_key": joined},
            extra_data={"symbol_name": primary, **(dict(extra_data) if extra_data else {})},
            operation_kind="read",
            normalize_func=lambda raw, ed: _norm_result(
                [
                    UpstoxTickerData(
                        raw, ed.get("symbol_name", primary), ed.get("asset_type", "STK"), True
                    ).init_data()
                ],
                raw,
            ),
        )

    def get_ohlc(
        self,
        symbols: str | Sequence[str],
        *,
        interval: str = "1d",
        use_v3: bool = False,
        extra_data: Mapping[str, Any] | None = None,
    ) -> RequestData:
        """`GET /v2/market-quote/ohlc?instrument_key=...&interval=1d|I1|I30`."""
        primary, joined = self._join_instrument_keys(symbols)
        iv = validate_no_control_chars(str(interval or "1d").strip(), field_name="interval")
        key = "get_market_quote_ohlc_v3" if use_v3 else "get_market_quote_ohlc"
        return self.request(
            key,
            params={"instrument_key": joined, "interval": iv},
            extra_data={"symbol_name": primary, **(dict(extra_data) if extra_data else {})},
            operation_kind="read",
            normalize_func=lambda raw, ed: _norm_result(
                [
                    UpstoxTickerData(
                        raw, ed.get("symbol_name", primary), ed.get("asset_type", "STK"), True
                    ).init_data()
                ],
                raw,
            ),
        )

    def get_tick(self, symbol: Any, extra_data: Any = None, **kwargs: Any) -> RequestData:
        """Standard `Feed.get_tick` backed by `GET /v2/market-quote/ltp` (or full quote)."""
        if kwargs.get("full"):
            return self.get_full_market_quote(
                str(symbol),
                extra_data=extra_data if isinstance(extra_data, Mapping) else None,
            )
        return self.get_ltp(
            str(symbol),
            extra_data=extra_data if isinstance(extra_data, Mapping) else None,
        )

    def get_depth(
        self,
        symbol: Any,
        count: int = 5,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        """Standard `Feed.get_depth` backed by `GET /v2/market-quote/quotes` 5-level depth."""
        del count, kwargs
        primary, joined = self._join_instrument_keys(str(symbol))
        return self.request(
            "get_full_market_quote",
            params={"instrument_key": joined},
            extra_data={
                "symbol_name": primary,
                **(dict(extra_data) if isinstance(extra_data, Mapping) else {}),
            },
            operation_kind="read",
            normalize_func=lambda raw, ed: _norm_result(
                [
                    UpstoxOrderBookData(
                        raw, ed.get("symbol_name", primary), ed.get("asset_type", "STK"), True
                    ).init_data()
                ],
                raw,
            ),
        )

    def get_option_contracts(
        self,
        instrument_key: str,
        *,
        expiry_date: str | None = None,
    ) -> RequestData:
        """`GET /v2/option/contract?instrument_key=...&expiry_date=YYYY-MM-DD`."""
        canon = self._codec.to_canonical_symbol(instrument_key)
        params: dict[str, Any] = {"instrument_key": canon}
        if expiry_date:
            params["expiry_date"] = validate_no_control_chars(
                expiry_date.strip(), field_name="expiry_date"
            )
        return self.request("get_option_contracts", params=params, operation_kind="read")

    def get_option_chain(
        self,
        instrument_key: str,
        *,
        expiry_date: str,
    ) -> RequestData:
        """`GET /v2/option/chain?instrument_key=...&expiry_date=YYYY-MM-DD`."""
        canon = self._codec.to_canonical_symbol(instrument_key)
        exp = validate_no_control_chars(str(expiry_date).strip(), field_name="expiry_date")
        if not exp:
            raise ContractError("[UPSTOX] get_option_chain requires expiry_date ('YYYY-MM-DD')")
        return self.request(
            "get_option_chain",
            params={"instrument_key": canon, "expiry_date": exp},
            operation_kind="read",
        )

    def get_option_greeks(self, symbols: str | Sequence[str]) -> RequestData:
        """`GET /v3/market-quote/option-greek?instrument_key=...`."""
        _primary, joined = self._join_instrument_keys(symbols)
        return self.request(
            "get_option_greek_v3",
            params={"instrument_key": joined},
            operation_kind="read",
        )

    # ------------------------------------------------------------------
    # 3. Historical & Intraday Candles (v2 `{to_date}/{from_date}` & v3)
    # ------------------------------------------------------------------
    def get_historical_candle(
        self,
        symbol: str,
        *,
        interval: str,
        to_date: str,
        from_date: str,
        extra_data: Mapping[str, Any] | None = None,
    ) -> RequestData:
        """`GET /v2/historical-candle/{instrument_key}/{interval}/{to_date}/{from_date}`."""
        canon = self._codec.to_canonical_symbol(symbol)
        clean_iv = validate_no_control_chars(str(interval or "").strip(), field_name="interval")
        if not clean_iv:
            raise ContractError("[UPSTOX] interval must be non-empty")
        clean_from, clean_to = _validate_iso_date_window(from_date, to_date)
        return self.request(
            "get_historical_candle",
            path_params={
                "instrument_key": canon,
                "interval": clean_iv,
                "to_date": clean_to,
                "from_date": clean_from,
            },
            extra_data={"symbol_name": canon, **(dict(extra_data) if extra_data else {})},
            operation_kind="read",
            normalize_func=lambda raw, ed: (
                (
                    expand_upstox_historical_bars(
                        raw,
                        symbol_name=ed.get("symbol_name", canon),
                        timeframe=clean_iv,
                        asset_type=ed.get("asset_type", "STK"),
                    ),
                    True,
                )
                if not is_upstox_payload_error(raw)
                else ([], False)
            ),
        )

    def get_intraday_candle(
        self,
        symbol: str,
        *,
        interval: str = "1minute",
        extra_data: Mapping[str, Any] | None = None,
    ) -> RequestData:
        """`GET /v2/historical-candle/intraday/{instrument_key}/{interval}` (`1m` | `30m`)."""
        canon = self._codec.to_canonical_symbol(symbol)
        clean_iv = validate_no_control_chars(str(interval or "").strip(), field_name="interval")
        if not clean_iv:
            raise ContractError("[UPSTOX] interval must be non-empty")
        return self.request(
            "get_intraday_candle",
            path_params={"instrument_key": canon, "interval": clean_iv},
            extra_data={"symbol_name": canon, **(dict(extra_data) if extra_data else {})},
            operation_kind="read",
            normalize_func=lambda raw, ed: (
                (
                    expand_upstox_historical_bars(
                        raw,
                        symbol_name=ed.get("symbol_name", canon),
                        timeframe=clean_iv,
                        asset_type=ed.get("asset_type", "STK"),
                    ),
                    True,
                )
                if not is_upstox_payload_error(raw)
                else ([], False)
            ),
        )

    def get_historical_candle_v3(
        self,
        symbol: str,
        *,
        unit: str,
        interval: str,
        to_date: str,
        from_date: str,
        extra_data: Mapping[str, Any] | None = None,
    ) -> RequestData:
        """`GET /v3/historical-candle/{instrument_key}/{unit}/{interval}/{to_date}/{from_date}`."""
        canon = self._codec.to_canonical_symbol(symbol)
        clean_unit = validate_no_control_chars(str(unit or "").strip(), field_name="unit")
        clean_iv = validate_no_control_chars(str(interval or "").strip(), field_name="interval")
        if not clean_unit or not clean_iv:
            raise ContractError("[UPSTOX] v3 candle unit and interval must be non-empty")
        clean_from, clean_to = _validate_iso_date_window(from_date, to_date)
        return self.request(
            "get_historical_candle_v3",
            path_params={
                "instrument_key": canon,
                "unit": clean_unit,
                "interval": clean_iv,
                "to_date": clean_to,
                "from_date": clean_from,
            },
            extra_data={"symbol_name": canon, **(dict(extra_data) if extra_data else {})},
            operation_kind="read",
            normalize_func=lambda raw, ed: (
                (
                    expand_upstox_historical_bars(
                        raw,
                        symbol_name=ed.get("symbol_name", canon),
                        timeframe=f"{clean_unit}/{clean_iv}",
                        asset_type=ed.get("asset_type", "STK"),
                    ),
                    True,
                )
                if not is_upstox_payload_error(raw)
                else ([], False)
            ),
        )

    def get_intraday_candle_v3(
        self,
        symbol: str,
        *,
        unit: str = "minutes",
        interval: str = "1",
        extra_data: Mapping[str, Any] | None = None,
    ) -> RequestData:
        """`GET /v3/historical-candle/intraday/{instrument_key}/{unit}/{interval}`."""
        canon = self._codec.to_canonical_symbol(symbol)
        clean_unit = validate_no_control_chars(str(unit or "").strip(), field_name="unit")
        clean_iv = validate_no_control_chars(str(interval or "").strip(), field_name="interval")
        if not clean_unit or not clean_iv:
            raise ContractError("[UPSTOX] v3 candle unit and interval must be non-empty")
        return self.request(
            "get_intraday_candle_v3",
            path_params={"instrument_key": canon, "unit": clean_unit, "interval": clean_iv},
            extra_data={"symbol_name": canon, **(dict(extra_data) if extra_data else {})},
            operation_kind="read",
            normalize_func=lambda raw, ed: (
                (
                    expand_upstox_historical_bars(
                        raw,
                        symbol_name=ed.get("symbol_name", canon),
                        timeframe=f"{clean_unit}/{clean_iv}",
                        asset_type=ed.get("asset_type", "STK"),
                    ),
                    True,
                )
                if not is_upstox_payload_error(raw)
                else ([], False)
            ),
        )

    def get_kline(
        self,
        symbol: Any,
        period: str,
        count: int = 100,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        """Standard `Feed.get_kline` routing v2 native intervals & v3 granular intervals."""
        canon = self._codec.to_canonical_symbol(str(symbol))
        tf = normalize_upstox_timeframe(period)
        cnt_int = _require_positive_int(count, field_name="count")
        ed = dict(extra_data) if isinstance(extra_data, Mapping) else {}
        if kwargs.get("intraday_only"):
            if tf.v2_interval is not None and tf.is_intraday_capable and not kwargs.get("use_v3"):
                return self.get_intraday_candle(canon, interval=tf.v2_interval, extra_data=ed)
            return self.get_intraday_candle_v3(
                canon, unit=tf.v3_unit, interval=tf.v3_interval, extra_data=ed
            )

        def_from, def_to = default_upstox_date_window(tf, limit=cnt_int)
        raw_from = str(kwargs.get("from_date") or def_from).strip()
        raw_to = str(kwargs.get("to_date") or def_to).strip()
        from_date, to_date = _validate_iso_date_window(raw_from, raw_to)

        if tf.v2_interval is not None and not kwargs.get("use_v3"):
            return self.get_historical_candle(
                canon,
                interval=tf.v2_interval,
                to_date=to_date,
                from_date=from_date,
                extra_data=ed,
            )
        return self.get_historical_candle_v3(
            canon,
            unit=tf.v3_unit,
            interval=tf.v3_interval,
            to_date=to_date,
            from_date=from_date,
            extra_data=ed,
        )

    # ------------------------------------------------------------------
    # 4. Orders & Trading (v2 & HFT v3 + Multi-Order + GTT v3)
    # ------------------------------------------------------------------
    def place_order(
        self,
        *,
        symbol: str,
        transaction_type: str,
        quantity: int,
        order_type: str = "LIMIT",
        product: str = "D",
        validity: str = "DAY",
        price: Decimal | float | str = Decimal("0"),
        trigger_price: Decimal | float | str = Decimal("0"),
        disclosed_quantity: int = 0,
        is_amo: bool = False,
        tag: str | None = None,
        market_protection: int | None = None,
        slice_order: bool = False,
        use_v3: bool = False,
        algo_name: str | None = None,
    ) -> RequestData:
        """`POST /v2/order/place` (or `/v3/order/place` on `api-hft.upstox.com`)."""
        canon = self._codec.to_canonical_symbol(symbol)
        txn = str(transaction_type or "").strip().upper()
        if txn not in {"BUY", "SELL"}:
            raise ContractError(f"[UPSTOX] transaction_type must be BUY or SELL, got {txn!r}")
        otype = normalize_upstox_order_type(order_type)
        prod = normalize_upstox_product_code(product)
        val = normalize_upstox_validity(validity)
        qty_int = _require_positive_int(quantity, field_name="quantity")
        disc_int = _require_non_negative_int(
            disclosed_quantity, field_name="disclosed_quantity", max_value=qty_int
        )

        if otype in {"LIMIT", "SL"}:
            px_dec = to_decimal(price, default=None)
            if px_dec <= Decimal("0"):
                raise ContractError(f"[UPSTOX] {otype} order requires price > 0, got {price!r}")
        else:
            px_dec = Decimal("0")

        if otype in {"SL", "SL-M"}:
            trig_dec = to_decimal(trigger_price, default=None)
            if trig_dec <= Decimal("0"):
                raise ContractError(
                    f"[UPSTOX] {otype} order requires trigger_price > 0, got {trigger_price!r}"
                )
            if otype == "SL":
                sl_err = validate_upstox_sl_price_order(txn, px_dec, trig_dec)
                if sl_err is not None:
                    raise ContractError(f"[UPSTOX] {sl_err}")
        else:
            trig_dec = Decimal("0")
        clean_tag = derive_upstox_order_tag(tag) if tag else ""

        body: dict[str, Any] = {
            "quantity": qty_int,
            "product": prod,
            "validity": val,
            "price": float(px_dec),
            "instrument_token": canon,
            "order_type": otype,
            "transaction_type": txn,
            "disclosed_quantity": disc_int,
            "trigger_price": float(trig_dec),
            "is_amo": bool(is_amo),
        }
        if clean_tag:
            body["tag"] = clean_tag
        if isinstance(market_protection, bool):
            raise ContractError("[UPSTOX] market_protection must not be a boolean")
        if otype in {"MARKET", "SL-M"}:
            mp = -1 if market_protection is None else int(market_protection)
            body["market_protection"] = mp
        elif market_protection is not None:
            body["market_protection"] = int(market_protection)

        if use_v3 or slice_order:
            body["slice"] = bool(slice_order)

        key = "place_order_v3" if use_v3 else "place_order"
        return self.request(
            key,
            body=body,
            operation_kind="write",
            algo_name=algo_name,
            client_order_id=clean_tag or None,
            extra_data={"symbol_name": canon},
            normalize_func=lambda raw, ed: _norm_result(
                [UpstoxOrderData(raw, canon, ed.get("asset_type", "STK"), True).init_data()],
                raw,
            ),
        )

    def make_order(
        self,
        symbol: Any,
        volume: Any,
        price: Any = None,
        order_type: str = "buy-limit",
        offset: str = "open",
        post_only: bool = False,
        client_order_id: str | None = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        """Standard `Feed.make_order` delegating to real `POST /v2/order/place`."""
        del offset
        if post_only:
            raise ContractError("[UPSTOX] Upstox API v2 does not support post_only orders")
        if order_type is None or not str(order_type).strip():
            raise ContractError("[UPSTOX] order_type must be non-empty")
        ot_norm = str(order_type).strip().lower()
        if "-" in ot_norm:
            side_part, type_part = ot_norm.split("-", 1)
        else:
            raw_side = kwargs.get("side")
            if raw_side is None or not str(raw_side).strip():
                raise ContractError(
                    "[UPSTOX] Explicit side ('BUY'/'SELL') is required "
                    f"for order_type={order_type!r}"
                )
            side_part = str(raw_side).strip().lower()
            type_part = ot_norm
        if side_part in {"buy", "b"}:
            txn = "BUY"
        elif side_part in {"sell", "s"}:
            txn = "SELL"
        else:
            raise ContractError(
                f"[UPSTOX] Invalid order side {side_part!r} in order_type={order_type!r}; "
                "expected 'buy' or 'sell'"
            )
        qty_int = _require_positive_int(volume, field_name="volume")
        ed = extra_data if isinstance(extra_data, Mapping) else {}
        prod = str(kwargs.get("product") or ed.get("product") or "D")
        val = str(kwargs.get("validity") or ed.get("validity") or "DAY")
        raw_trig = kwargs.get("trigger_price")
        if raw_trig is None:
            raw_trig = ed.get("trigger_price")
        trig_dec = to_decimal(raw_trig, "0")
        return self.place_order(
            symbol=str(symbol),
            transaction_type=txn,
            quantity=qty_int,
            order_type=type_part,
            product=prod,
            validity=val,
            price=to_decimal(price, default=None) if price is not None else Decimal("0"),
            trigger_price=trig_dec,
            tag=client_order_id,
            use_v3=bool(kwargs.get("use_v3", False)),
        )

    def modify_order(
        self,
        *,
        order_id: str,
        order_type: str,
        quantity: int,
        price: Decimal | float | str,
        validity: str = "DAY",
        disclosed_quantity: int = 0,
        trigger_price: Decimal | float | str = Decimal("0"),
        market_protection: int | None = None,
        use_v3: bool = False,
        symbol: str = "",
        algo_name: str | None = None,
    ) -> RequestData:
        """`PUT /v2/order/modify` (or `/v3/order/modify` on `api-hft.upstox.com`)."""
        oid = validate_no_control_chars(str(order_id or "").strip(), field_name="order_id")
        if not oid:
            raise ContractError("[UPSTOX] modify_order requires non-empty order_id")
        otype = normalize_upstox_order_type(order_type)
        val = normalize_upstox_validity(validity)
        qty_int = _require_positive_int(quantity, field_name="quantity")
        disc_int = _require_non_negative_int(
            disclosed_quantity, field_name="disclosed_quantity", max_value=qty_int
        )
        if otype in {"LIMIT", "SL"}:
            px_dec = to_decimal(price, default=None)
            if px_dec <= Decimal("0"):
                raise ContractError(f"[UPSTOX] {otype} modify_order requires price > 0")
        else:
            px_dec = Decimal("0")
        if otype in {"SL", "SL-M"}:
            trig_dec = to_decimal(trigger_price, default=None)
            if trig_dec <= Decimal("0"):
                raise ContractError(f"[UPSTOX] {otype} modify_order requires trigger_price > 0")
        else:
            trig_dec = Decimal("0")
        if isinstance(market_protection, bool):
            raise ContractError("[UPSTOX] market_protection must not be a boolean")

        body: dict[str, Any] = {
            "quantity": qty_int,
            "validity": val,
            "price": float(px_dec),
            "order_id": oid,
            "order_type": otype,
            "disclosed_quantity": disc_int,
            "trigger_price": float(trig_dec),
        }
        if otype in {"MARKET", "SL-M"}:
            body["market_protection"] = -1 if market_protection is None else int(market_protection)
        elif market_protection is not None:
            body["market_protection"] = int(market_protection)

        key = "modify_order_v3" if use_v3 else "modify_order"
        return self.request(
            key,
            body=body,
            operation_kind="write",
            algo_name=algo_name,
            extra_data={"symbol_name": symbol},
            normalize_func=lambda raw, ed: _norm_result(
                [UpstoxOrderData(raw, symbol, ed.get("asset_type", "STK"), True).init_data()],
                raw,
            ),
        )

    def cancel_order(
        self,
        symbol: Any,
        order_id: Any,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        """`DELETE /v2/order/cancel?order_id=<order_id>` (query parameter, NOT v1 path param!)."""
        oid = validate_no_control_chars(str(order_id or "").strip(), field_name="order_id")
        if not oid:
            raise ContractError("[UPSTOX] UDAPI1023: cancel_order requires non-empty order_id")
        use_v3 = bool(kwargs.get("use_v3", False))
        sym_str = str(symbol or "")
        key = "cancel_order_v3" if use_v3 else "cancel_order"
        return self.request(
            key,
            params={"order_id": oid},
            operation_kind="write",
            algo_name=kwargs.get("algo_name"),
            extra_data={
                "symbol_name": sym_str,
                **(dict(extra_data) if isinstance(extra_data, Mapping) else {}),
            },
            normalize_func=lambda raw, ed: _norm_result(
                [UpstoxOrderData(raw, sym_str, ed.get("asset_type", "STK"), True).init_data()],
                raw,
            ),
        )

    def place_multi_order(self, orders: Sequence[Mapping[str, Any]]) -> RequestData:
        """`POST /v2/order/multi/place` (1..25 orders per batch)."""
        if not orders or len(orders) > UPSTOX_MAX_MULTI_PLACE_ORDERS:
            raise ContractError(
                f"[UPSTOX] place_multi_order supports 1..{UPSTOX_MAX_MULTI_PLACE_ORDERS} orders"
            )
        return self.request("place_multi_order", body=list(orders), operation_kind="write")

    def cancel_multi_order(
        self,
        *,
        segment: str | None = None,
        tag: str | None = None,
    ) -> RequestData:
        """`DELETE /v2/order/multi/cancel` (Upstox server limit: max 10 open orders per call)."""
        params: dict[str, Any] = {}
        if segment and str(segment).strip():
            params["segment"] = validate_no_control_chars(
                str(segment).strip().upper(), field_name="segment"
            )
        if tag and str(tag).strip():
            params["tag"] = derive_upstox_order_tag(None, explicit_tag=str(tag).strip())
        return self.request("cancel_multi_order", params=params or None, operation_kind="write")

    def exit_all_positions(
        self,
        *,
        segment: str | None = None,
        tag: str | None = None,
    ) -> RequestData:
        """`POST /v2/order/positions/exit` (exits open positions; never wired to `cancel_all`)."""
        params: dict[str, Any] = {}
        if segment and str(segment).strip():
            params["segment"] = validate_no_control_chars(
                str(segment).strip().upper(), field_name="segment"
            )
        if tag and str(tag).strip():
            params["tag"] = derive_upstox_order_tag(None, explicit_tag=str(tag).strip())
        return self.request("exit_all_positions", params=params or None, operation_kind="write")

    def get_order_book(self, *, extra_data: Mapping[str, Any] | None = None) -> RequestData:
        """`GET /v2/order/retrieve-all`."""
        return self.request(
            "get_order_book",
            extra_data=extra_data,
            operation_kind="read",
            normalize_func=lambda raw, ed: _norm_result(
                [
                    UpstoxOrderData(row, "", ed.get("asset_type", "STK"), True).init_data()
                    for row in _extract_rows_list(raw)
                ],
                raw,
            ),
        )

    def get_open_orders(
        self,
        symbol: Any = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del symbol, kwargs
        return self.get_order_book(
            extra_data=extra_data if isinstance(extra_data, Mapping) else None
        )

    def get_order_details(
        self,
        order_id: str,
        *,
        symbol: str = "",
        extra_data: Mapping[str, Any] | None = None,
    ) -> RequestData:
        """`GET /v2/order/details?order_id=<order_id>`."""
        oid = validate_no_control_chars(str(order_id or "").strip(), field_name="order_id")
        if not oid:
            raise ContractError("[UPSTOX] get_order_details requires non-empty order_id")
        return self.request(
            "get_order_details",
            params={"order_id": oid},
            extra_data={"symbol_name": symbol, **(dict(extra_data) if extra_data else {})},
            operation_kind="read",
            normalize_func=lambda raw, ed: _norm_result(
                [UpstoxOrderData(raw, symbol, ed.get("asset_type", "STK"), True).init_data()],
                raw,
            ),
        )

    def get_order_history(
        self,
        *,
        order_id: str | None = None,
        tag: str | None = None,
        symbol: str = "",
        extra_data: Mapping[str, Any] | None = None,
    ) -> RequestData:
        """`GET /v2/order/history?order_id=...&tag=...` (requires `order_id` or `tag`)."""
        params: dict[str, str] = {}
        if order_id and str(order_id).strip():
            params["order_id"] = validate_no_control_chars(
                str(order_id).strip(), field_name="order_id"
            )
        if tag and str(tag).strip():
            params["tag"] = derive_upstox_order_tag(str(tag).strip())
        if not params:
            raise ContractError("[UPSTOX] get_order_history requires order_id or tag")
        return self.request(
            "get_order_history",
            params=params,
            extra_data={"symbol_name": symbol, **(dict(extra_data) if extra_data else {})},
            operation_kind="read",
            normalize_func=lambda raw, ed: _norm_result(
                [UpstoxOrderData(raw, symbol, ed.get("asset_type", "STK"), True).init_data()],
                raw,
            ),
        )

    def query_order(
        self,
        symbol: Any,
        order_id: Any = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        """Standard `Feed.query_order` supporting lookup by `order_id` or `tag`."""
        tag = kwargs.get("tag") or kwargs.get("client_order_id")
        ed = extra_data if isinstance(extra_data, Mapping) else None
        if order_id is not None and str(order_id).strip():
            return self.get_order_details(str(order_id), symbol=str(symbol or ""), extra_data=ed)
        if tag is not None and str(tag).strip():
            return self.get_order_history(tag=str(tag), symbol=str(symbol or ""), extra_data=ed)
        raise ContractError("[UPSTOX] query_order requires order_id or tag/client_order_id")

    def get_trades_for_day(self, *, extra_data: Mapping[str, Any] | None = None) -> RequestData:
        """`GET /v2/order/trades/get-trades-for-day`."""
        return self.request(
            "get_trades_for_day",
            extra_data=extra_data,
            operation_kind="read",
            normalize_func=lambda raw, ed: _norm_result(
                [
                    UpstoxTradeData(row, "", ed.get("asset_type", "STK"), True).init_data()
                    for row in _extract_rows_list(raw)
                ],
                raw,
            ),
        )

    def get_order_trades(self, order_id: str, *, symbol: str = "") -> RequestData:
        """`GET /v2/order/trades?order_id=<order_id>`."""
        oid = validate_no_control_chars(str(order_id or "").strip(), field_name="order_id")
        if not oid:
            raise ContractError("[UPSTOX] get_order_trades requires non-empty order_id")
        return self.request(
            "get_order_trades",
            params={"order_id": oid},
            operation_kind="read",
            normalize_func=lambda raw, ed: _norm_result(
                [
                    UpstoxTradeData(row, symbol, ed.get("asset_type", "STK"), True).init_data()
                    for row in _extract_rows_list(raw)
                ],
                raw,
            ),
        )

    def get_historical_trades(
        self,
        *,
        start_date: str,
        end_date: str,
        page_number: int = 1,
        page_size: int = 100,
        segment: str | None = None,
    ) -> RequestData:
        """`GET /v2/charges/historical-trades`."""
        clean_start, clean_end = _validate_iso_date_window(
            start_date, end_date, from_field="start_date", to_field="end_date"
        )
        p_num = _require_positive_int(page_number, field_name="page_number")
        p_size = _require_positive_int(page_size, field_name="page_size")
        params: dict[str, Any] = {
            "start_date": clean_start,
            "end_date": clean_end,
            "page_number": p_num,
            "page_size": p_size,
        }
        if segment:
            params["segment"] = validate_no_control_chars(
                segment.strip().upper(), field_name="segment"
            )
        return self.request("get_historical_trades", params=params, operation_kind="read")

    def get_deals(
        self,
        symbol: Any = None,
        count: int = 100,
        start_time: Any = None,
        end_time: Any = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del symbol, count, start_time, end_time, kwargs
        return self.get_trades_for_day(
            extra_data=extra_data if isinstance(extra_data, Mapping) else None
        )

    # GTT Orders (v3)
    def place_gtt_order(self, body: Mapping[str, Any]) -> RequestData:
        """`POST /v3/order/gtt/place`."""
        return self.request("place_gtt_order", body=body, operation_kind="write")

    def modify_gtt_order(self, body: Mapping[str, Any]) -> RequestData:
        """`PUT /v3/order/gtt/modify`."""
        return self.request("modify_gtt_order", body=body, operation_kind="write")

    def cancel_gtt_order(self, gtt_order_id: str) -> RequestData:
        """`DELETE /v3/order/gtt/cancel`."""
        gid = validate_no_control_chars(str(gtt_order_id or "").strip(), field_name="gtt_order_id")
        if not gid:
            raise ContractError("[UPSTOX] cancel_gtt_order requires gtt_order_id")
        return self.request("cancel_gtt_order", body={"gtt_order_id": gid}, operation_kind="write")

    def get_gtt_orders(self, *, gtt_order_id: str | None = None) -> RequestData:
        """`GET /v3/order/gtt`."""
        params = (
            {
                "gtt_order_id": validate_no_control_chars(
                    gtt_order_id.strip(), field_name="gtt_order_id"
                )
            }
            if gtt_order_id
            else None
        )
        return self.request("get_gtt_orders", params=params, operation_kind="read")

    # ------------------------------------------------------------------
    # 5. Portfolio: Positions, Holdings, MTF & Position Conversion
    # ------------------------------------------------------------------
    def get_positions(self, *, extra_data: Mapping[str, Any] | None = None) -> RequestData:
        """`GET /v2/portfolio/short-term-positions`."""
        return self.request(
            "get_positions",
            extra_data=extra_data,
            operation_kind="read",
            normalize_func=lambda raw, ed: _norm_result(
                [
                    UpstoxPositionData(row, "", ed.get("asset_type", "STK"), True).init_data()
                    for row in _extract_rows_list(raw)
                ],
                raw,
            ),
        )

    def get_position(
        self,
        symbol: Any = None,
        extra_data: Any = None,
        **kwargs: Any,
    ) -> RequestData:
        del symbol, kwargs
        return self.get_positions(
            extra_data=extra_data if isinstance(extra_data, Mapping) else None
        )

    def get_holdings(self, *, extra_data: Mapping[str, Any] | None = None) -> RequestData:
        """`GET /v2/portfolio/long-term-holdings`."""
        return self.request(
            "get_holdings",
            extra_data=extra_data,
            operation_kind="read",
            normalize_func=lambda raw, ed: _norm_result(
                [
                    UpstoxPositionData(row, "", ed.get("asset_type", "STK"), True).init_data()
                    for row in _extract_rows_list(raw)
                ],
                raw,
            ),
        )

    def get_mtf_positions(self) -> RequestData:
        """`GET /v3/portfolio/mtf-positions`."""
        return self.request("get_mtf_positions", operation_kind="read")

    def convert_position(
        self,
        *,
        instrument_token: str,
        new_product: str,
        old_product: str,
        transaction_type: str,
        quantity: int,
    ) -> RequestData:
        """`PUT /v2/portfolio/convert-position`."""
        canon = self._codec.to_canonical_symbol(instrument_token)
        new_p = normalize_upstox_product_code(new_product)
        old_p = normalize_upstox_product_code(old_product)
        txn = str(transaction_type).strip().upper()
        if txn not in {"BUY", "SELL"}:
            raise ContractError(f"[UPSTOX] transaction_type must be BUY or SELL, got {txn!r}")
        qty_int = _require_positive_int(quantity, field_name="quantity")
        return self.request(
            "convert_position",
            body={
                "instrument_token": canon,
                "new_product": new_p,
                "old_product": old_p,
                "transaction_type": txn,
                "quantity": qty_int,
            },
            operation_kind="write",
        )

    # ------------------------------------------------------------------
    # 6. Market Information, BOD Exchange Info & WebSocket Authorize
    # ------------------------------------------------------------------
    def get_market_holidays(self, *, date_str: str | None = None) -> RequestData:
        """`GET /v2/market/holidays` or `GET /v2/market/holidays/{date}`."""
        if date_str:
            d = validate_no_control_chars(date_str.strip(), field_name="date")
            return self.request(
                "get_market_holiday_by_date", path_params={"date": d}, operation_kind="read"
            )
        return self.request("get_market_holidays", operation_kind="read")

    def get_market_timings(self, *, date_str: str | None = None) -> RequestData:
        """`GET /v2/market/timings/{date}` (defaults to current IST date)."""
        d = (
            validate_no_control_chars(date_str.strip(), field_name="date")
            if date_str
            else datetime.now(UTC).astimezone(UPSTOX_IST_TZ).strftime("%Y-%m-%d")
        )
        return self.request("get_market_timings", path_params={"date": d}, operation_kind="read")

    def get_market_status(self, exchange: str = "NSE") -> RequestData:
        """`GET /v2/market/status/{exchange}` (`NSE`, `BSE`, `NFO`, `BFO`, `CDS`, `BCD`, `MCX`)."""
        ex = validate_no_control_chars(exchange.strip().upper(), field_name="exchange")
        return self.request(
            "get_market_status", path_params={"exchange": ex}, operation_kind="read"
        )

    def get_exchange_info(
        self,
        *,
        exchange: str = "NSE",
        instrument_key: str | None = None,
        segment: str | None = None,
    ) -> RequestData:
        """Download BOD instruments JSON from `assets.upstox.com` and wrap in `UpstoxSymbolData`."""
        json_text = self.download_instruments_json(exchange=exchange)
        specs = parse_upstox_instruments_json(
            json_text,
            market_type=self.asset_type,
            target_instrument_key=instrument_key,
            target_segment=segment,
        )
        symbols: list[UpstoxSymbolData] = []
        for sp in specs:
            sym_item = UpstoxSymbolData(
                {
                    "instrument_key": sp.instrument_id.canonical_symbol,
                    "trading_symbol": sp.instrument_id.base_ccy or "",
                    "lot_size": str(sp.lot_size),
                    "tick_size": str(sp.tick_size),
                    "freeze_quantity": str(sp.max_qty) if sp.max_qty is not None else "0",
                },
                has_been_json_encoded=True,
                asset_type=self.asset_type,
                tick_in_paisa=False,
            ).init_data()
            sym_item.freeze()
            symbols.append(sym_item)
        return RequestData(
            symbols,
            {
                "exchange_name": self.exchange_name,
                "asset_type": self.asset_type,
                "request_type": "get_exchange_info",
            },
            status=True,
            normalize_func=lambda raw, _ed: (raw, True),
        )

    def authorize_market_data_feed(self, *, use_v2_deprecated: bool = False) -> RequestData:
        """Call `GET /v3/feed/market-data-feed/authorize` (V2 discontinued 2025-08-22)."""
        key = (
            "authorize_market_data_feed_v2"
            if use_v2_deprecated
            else "authorize_market_data_feed_v3"
        )
        return self.request(key, operation_kind="read")

    def authorize_portfolio_stream_feed(
        self,
        *,
        update_types: Sequence[str] = ("order", "position", "holding"),
    ) -> RequestData:
        """Call `GET /v2/feed/portfolio-stream-feed/authorize?update_types=...`."""
        allowed = {"order", "gtt_order", "position", "holding"}
        cleaned: list[str] = []
        for ut in update_types:
            norm = str(ut).strip().lower()
            if norm not in allowed:
                raise ContractError(
                    f"[UPSTOX] Unsupported portfolio stream update_type {ut!r}; "
                    f"expected {sorted(allowed)}"
                )
            if norm not in cleaned:
                cleaned.append(norm)
        params = {"update_types": ",".join(cleaned)} if cleaned else None
        return self.request("authorize_portfolio_stream_feed", params=params, operation_kind="read")

    # ------------------------------------------------------------------
    # 7. Async REST Parity Methods (`async_*`)
    # ------------------------------------------------------------------
    async def async_get_profile(
        self, *, extra_data: Mapping[str, Any] | None = None
    ) -> RequestData:
        """Async `GET /v2/user/profile`."""
        return await self.async_request(
            "get_profile",
            extra_data=extra_data,
            operation_kind="read",
            normalize_func=lambda raw, ed: _norm_result(
                [UpstoxAccountData(raw, "INR", ed.get("asset_type", "STK"), True).init_data()],
                raw,
            ),
        )

    async def async_get_funds_and_margin(
        self,
        *,
        segment: str | None = None,
        use_v3: bool = False,
        extra_data: Mapping[str, Any] | None = None,
    ) -> RequestData:
        """Async `GET /v2/user/get-funds-and-margin`."""
        params: dict[str, Any] = {}
        if segment and str(segment).strip():
            seg = validate_no_control_chars(str(segment).strip().upper(), field_name="segment")
            if seg not in {"SEC", "COM"}:
                raise ContractError(f"[UPSTOX] segment must be 'SEC' or 'COM', got {segment!r}")
            params["segment"] = seg
        key = "get_funds_and_margin_v3" if use_v3 else "get_funds_and_margin"
        return await self.async_request(
            key,
            params=params or None,
            extra_data=extra_data,
            operation_kind="read",
            normalize_func=lambda raw, ed: _norm_result(
                [
                    UpstoxBalanceData(
                        raw,
                        "INR",
                        ed.get("asset_type", "STK"),
                        True,
                        account_id=self.user_id or None,
                    ).init_data()
                ],
                raw,
            ),
        )

    async def async_get_full_market_quote(
        self,
        symbols: str | Sequence[str],
        *,
        extra_data: Mapping[str, Any] | None = None,
    ) -> RequestData:
        """Async `GET /v2/market-quote/quotes`."""
        primary, joined = self._join_instrument_keys(symbols)
        return await self.async_request(
            "get_full_market_quote",
            params={"instrument_key": joined},
            extra_data={"symbol_name": primary, **(dict(extra_data) if extra_data else {})},
            operation_kind="read",
            normalize_func=lambda raw, ed: _norm_result(
                [
                    UpstoxTickerData(
                        raw, ed.get("symbol_name", primary), ed.get("asset_type", "STK"), True
                    ).init_data()
                ],
                raw,
            ),
        )

    async def async_get_ltp(
        self,
        symbols: str | Sequence[str],
        *,
        use_v3: bool = False,
        extra_data: Mapping[str, Any] | None = None,
    ) -> RequestData:
        """Async `GET /v2/market-quote/ltp` (or `/v3/market-quote/ltp`)."""
        primary, joined = self._join_instrument_keys(symbols)
        key = "get_market_quote_ltp_v3" if use_v3 else "get_market_quote_ltp"
        return await self.async_request(
            key,
            params={"instrument_key": joined},
            extra_data={"symbol_name": primary, **(dict(extra_data) if extra_data else {})},
            operation_kind="read",
            normalize_func=lambda raw, ed: _norm_result(
                [
                    UpstoxTickerData(
                        raw, ed.get("symbol_name", primary), ed.get("asset_type", "STK"), True
                    ).init_data()
                ],
                raw,
            ),
        )

    async def async_get_order_book(
        self, *, extra_data: Mapping[str, Any] | None = None
    ) -> RequestData:
        """Async `GET /v2/order/retrieve-all`."""
        return await self.async_request(
            "get_order_book",
            extra_data=extra_data,
            operation_kind="read",
            normalize_func=lambda raw, ed: _norm_result(
                [
                    UpstoxOrderData(row, "", ed.get("asset_type", "STK"), True).init_data()
                    for row in _extract_rows_list(raw)
                ],
                raw,
            ),
        )

    async def async_get_positions(
        self, *, extra_data: Mapping[str, Any] | None = None
    ) -> RequestData:
        """Async `GET /v2/portfolio/short-term-positions`."""
        return await self.async_request(
            "get_positions",
            extra_data=extra_data,
            operation_kind="read",
            normalize_func=lambda raw, ed: _norm_result(
                [
                    UpstoxPositionData(row, "", ed.get("asset_type", "STK"), True).init_data()
                    for row in _extract_rows_list(raw)
                ],
                raw,
            ),
        )

    async def async_get_holdings(
        self, *, extra_data: Mapping[str, Any] | None = None
    ) -> RequestData:
        """Async `GET /v2/portfolio/long-term-holdings`."""
        return await self.async_request(
            "get_holdings",
            extra_data=extra_data,
            operation_kind="read",
            normalize_func=lambda raw, ed: _norm_result(
                [
                    UpstoxPositionData(row, "", ed.get("asset_type", "STK"), True).init_data()
                    for row in _extract_rows_list(raw)
                ],
                raw,
            ),
        )

    async def async_get_trades_for_day(
        self, *, extra_data: Mapping[str, Any] | None = None
    ) -> RequestData:
        """Async `GET /v2/order/trades/get-trades-for-day`."""
        return await self.async_request(
            "get_trades_for_day",
            extra_data=extra_data,
            operation_kind="read",
            normalize_func=lambda raw, ed: _norm_result(
                [
                    UpstoxTradeData(row, "", ed.get("asset_type", "STK"), True).init_data()
                    for row in _extract_rows_list(raw)
                ],
                raw,
            ),
        )
