"""Normalization policy, v1->v2 enum migration, Decimal precision, IST time, and `tag` rules."""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any

from bt_api_base.contracts.errors import (
    CapabilityNotSupportedError,
    ContractError,
    UnsupportedQuantityConversionError,
)
from bt_api_base.contracts.models import InstrumentSpec, OrderRequest
from bt_api_base.contracts.plugins import VenueNormalizationSpec

from bt_api_upstox.auth import UPSTOX_IST_TZ
from bt_api_upstox.symbol_codec import is_commodity_lot_segment

__all__ = [
    "UPSTOX_MAX_DECIMAL_EXPONENT",
    "UPSTOX_MAX_DECIMAL_TEXT_LEN",
    "UPSTOX_MAX_TAG_LEN",
    "UpstoxTimeframeSpec",
    "build_upstox_normalization_spec",
    "default_upstox_date_window",
    "derive_upstox_order_tag",
    "is_fill_after_cursor",
    "normalize_upstox_order_type",
    "normalize_upstox_product_code",
    "normalize_upstox_timeframe",
    "normalize_upstox_validity",
    "parse_upstox_fills_cursor",
    "parse_upstox_timestamp_utc",
    "resolve_upstox_order_quantity",
    "to_decimal",
    "upstox_fill_sort_key",
    "validate_upstox_quantity_unit",
    "validate_upstox_sl_price_order",
]

UPSTOX_MAX_TAG_LEN = 40
UPSTOX_MAX_DECIMAL_TEXT_LEN = 64
UPSTOX_MAX_DECIMAL_EXPONENT = 28

# Upstox `tag` field pattern: alphanumeric + `-` / `_`, max 40 chars
_TAG_RE = re.compile(r"^[A-Za-z0-9_-]{1,40}$")
_DISALLOWED_TAG_CHARS_RE = re.compile(r"[^A-Za-z0-9_-]+")


@dataclass(frozen=True, slots=True)
class UpstoxTimeframeSpec:
    """Normalized historical candle timeframe supporting both Upstox v2 and v3 paths."""

    canonical: str
    v2_interval: str | None
    v3_unit: str
    v3_interval: str
    bar_duration_seconds: int
    is_intraday_capable: bool
    max_lookback_days: int


_TIMEFRAME_MAP: dict[str, UpstoxTimeframeSpec] = {
    # Official v2 intervals (`1minute`, `30minute`, `day`, `week`, `month`)
    "1m": UpstoxTimeframeSpec("1m", "1minute", "minutes", "1", 60, True, 30),
    "1min": UpstoxTimeframeSpec("1m", "1minute", "minutes", "1", 60, True, 30),
    "1minute": UpstoxTimeframeSpec("1m", "1minute", "minutes", "1", 60, True, 30),
    "30m": UpstoxTimeframeSpec("30m", "30minute", "minutes", "30", 1800, True, 365),
    "30min": UpstoxTimeframeSpec("30m", "30minute", "minutes", "30", 1800, True, 365),
    "30minute": UpstoxTimeframeSpec("30m", "30minute", "minutes", "30", 1800, True, 365),
    "1d": UpstoxTimeframeSpec("1d", "day", "days", "1", 86400, False, 365),
    "d": UpstoxTimeframeSpec("1d", "day", "days", "1", 86400, False, 365),
    "day": UpstoxTimeframeSpec("1d", "day", "days", "1", 86400, False, 365),
    "daily": UpstoxTimeframeSpec("1d", "day", "days", "1", 86400, False, 365),
    "1w": UpstoxTimeframeSpec("1w", "week", "weeks", "1", 604800, False, 3650),
    "w": UpstoxTimeframeSpec("1w", "week", "weeks", "1", 604800, False, 3650),
    "week": UpstoxTimeframeSpec("1w", "week", "weeks", "1", 604800, False, 3650),
    "weekly": UpstoxTimeframeSpec("1w", "week", "weeks", "1", 604800, False, 3650),
    "1mo": UpstoxTimeframeSpec("1M", "month", "months", "1", 2592000, False, 3650),
    "month": UpstoxTimeframeSpec("1M", "month", "months", "1", 2592000, False, 3650),
    "monthly": UpstoxTimeframeSpec("1M", "month", "months", "1", 2592000, False, 3650),
    # Official v3 custom intervals (`/v3/historical-candle/{key}/{unit}/{interval}/{to}/{from}`)
    "5m": UpstoxTimeframeSpec("5m", None, "minutes", "5", 300, True, 30),
    "5min": UpstoxTimeframeSpec("5m", None, "minutes", "5", 300, True, 30),
    "15m": UpstoxTimeframeSpec("15m", None, "minutes", "15", 900, True, 30),
    "15min": UpstoxTimeframeSpec("15m", None, "minutes", "15", 900, True, 30),
    "1h": UpstoxTimeframeSpec("1h", None, "hours", "1", 3600, True, 365),
    "60m": UpstoxTimeframeSpec("1h", None, "hours", "1", 3600, True, 365),
}


def build_upstox_normalization_spec(market_type: str = "STK") -> VenueNormalizationSpec:
    """Declarative `VenueNormalizationSpec` for `UPSTOX___STK`."""
    return VenueNormalizationSpec(
        venue="UPSTOX",
        market_type=market_type.strip().upper() or "STK",
        default_quantity_unit="shares",
        requires_explicit_close_offset=False,
        supports_client_order_id=True,
    )


def validate_upstox_quantity_unit(route: str, request: OrderRequest) -> None:
    """Validate order quantity unit on Upstox (`shares`, `base`, `lots`, `contracts`)."""
    if request.quantity_unit not in {"shares", "base", "lots", "contracts"}:
        raise UnsupportedQuantityConversionError(
            f"[{route}] Upstox does not support quantity_unit={request.quantity_unit!r}; "
            "use 'shares' (or 'lots'/'contracts')"
        )


def resolve_upstox_order_quantity(
    request: OrderRequest,
    spec: InstrumentSpec | None,
    *,
    canonical_symbol: str,
) -> tuple[int, Decimal]:
    """Resolve `OrderRequest.quantity` into `(wire_int_quantity, canonical_snapshot_quantity)`.

    Per official Upstox Place Order v2/v3 docs
    (`https://upstox.com/developer/api-documentation/place-order/`):
    - Commodity segments (`MCX_FO`, `NSE_COM`): wire `quantity` is **number of lots**.
    - Equities, F&O, Currency (`NSE_EQ`, `BSE_EQ`, `NSE_FO`, `BSE_FO`, `NCD_FO`, `BCD_FO`):
      wire `quantity` is **number of units/shares** (exact integer multiple of `lot_size`).
    """
    lot_size = (
        spec.lot_size if (spec is not None and spec.lot_size > Decimal("0")) else Decimal("1")
    )
    mult = (
        spec.contract_multiplier
        if (spec is not None and spec.contract_multiplier > Decimal("0"))
        else Decimal("1")
    )
    qty = request.quantity
    if qty <= Decimal("0"):
        raise ContractError(f"[UPSTOX] Order quantity must be > 0, got {qty}")

    is_comm = is_commodity_lot_segment(canonical_symbol)

    if is_comm:
        if request.quantity_unit in {"lots", "contracts"}:
            lots_dec = qty
        else:
            divisor = mult if mult > Decimal("1") else lot_size
            if (qty % divisor) != Decimal("0"):
                raise ContractError(
                    f"[UPSTOX] Commodity base quantity {qty} is not an exact multiple of {divisor}"
                )
            lots_dec = qty / divisor
        if lots_dec <= Decimal("0") or lots_dec != lots_dec.to_integral_value():
            raise ContractError(
                f"[UPSTOX] Commodity lot quantity must be a positive integer, got {lots_dec}"
            )
        if spec is not None and spec.max_qty is not None and lots_dec > spec.max_qty:
            raise ContractError(
                f"[UPSTOX] Commodity lots {lots_dec} exceeds freeze/max_qty {spec.max_qty}"
            )
        snap_qty = qty if request.quantity_unit in {"lots", "contracts"} else lots_dec
        return int(lots_dec), snap_qty

    # Equity / F&O / Currency: wire expects unit count in multiples of `lot_size`
    if request.quantity_unit in {"lots", "contracts"}:
        if qty != qty.to_integral_value():
            raise ContractError(
                f"[UPSTOX] Quantity in {request.quantity_unit!r} must be an integer, got {qty}"
            )
        units_dec = qty * lot_size
    else:
        units_dec = qty

    if units_dec != units_dec.to_integral_value():
        raise ContractError(
            f"[UPSTOX] Resolved share/unit quantity must be an integer, got {units_dec}"
        )
    if (units_dec % lot_size) != Decimal("0"):
        raise ContractError(
            f"[UPSTOX] Quantity {units_dec} is not an exact multiple of lot_size {lot_size}"
        )
    if spec is not None and spec.max_qty is not None and units_dec > spec.max_qty:
        raise ContractError(f"[UPSTOX] Quantity {units_dec} exceeds freeze/max_qty {spec.max_qty}")
    snap_qty = qty if request.quantity_unit in {"lots", "contracts"} else units_dec
    return int(units_dec), snap_qty


def normalize_upstox_order_type(raw_order_type: str) -> str:
    """Normalize v1 (`M`, `L`) & L0 (`STOP_LIMIT`, `STOP_MARKET`) order types to Upstox v2 enum."""
    norm = str(raw_order_type or "").strip().upper()
    mapping = {
        "M": "MARKET",
        "MARKET": "MARKET",
        "L": "LIMIT",
        "LIMIT": "LIMIT",
        "SL": "SL",
        "SL-L": "SL",
        "STOP_LIMIT": "SL",
        "STOP_LOSS": "SL",
        "SL-M": "SL-M",
        "SLM": "SL-M",
        "STOP_MARKET": "SL-M",
        "STOP_LOSS_MARKET": "SL-M",
    }
    resolved = mapping.get(norm)
    if resolved is None:
        raise ContractError(
            f"[UPSTOX] Unsupported order_type {raw_order_type!r}; "
            "Upstox API v2 supports MARKET, LIMIT, SL, SL-M"
        )
    return resolved


def normalize_upstox_product_code(raw_product: str) -> str:
    """Normalize product codes to Upstox v2 (`I`, `D`, `CO`, `MTF`) and reject legacy v1 `OCO`."""
    norm = str(raw_product or "").strip().upper()
    if norm in {"OCO", "BO", "BRACKET"}:
        raise CapabilityNotSupportedError(
            "[UPSTOX___STK] Legacy Upstox v1 'OCO' (bracket order) is discontinued in API v2; "
            "use GTT multi-leg orders ('/v3/order/gtt/place') or 'I'/'D'/'MTF'"
        )
    aliases = {
        "I": "I",
        "INTRADAY": "I",
        "MIS": "I",
        "D": "D",
        "DELIVERY": "D",
        "CNC": "D",
        "NRML": "D",
        "CO": "CO",
        "COVER": "CO",
        "MTF": "MTF",
    }
    resolved = aliases.get(norm)
    if resolved is None:
        raise ContractError(
            f"[UPSTOX] Unsupported product {raw_product!r}; Upstox API v2 supports I, D, CO, MTF"
        )
    return resolved


def normalize_upstox_validity(raw_validity: str) -> str:
    """Normalize v1 `duration` / L0 `TimeInForce` to Upstox v2 `validity` (`DAY`, `IOC`)."""
    norm = str(raw_validity or "").strip().upper()
    if norm in {"DAY", "GTC", ""}:
        return "DAY"
    if norm == "IOC":
        return "IOC"
    if norm in {"GTD", "GTT"}:
        raise CapabilityNotSupportedError(
            "[UPSTOX___STK] Legacy v1 'GTD' duration moved to '/v3/order/gtt/place' in API v2/v3; "
            "standard order validity supports DAY and IOC"
        )
    raise CapabilityNotSupportedError(
        f"[UPSTOX___STK] Upstox API v2 validity supports DAY and IOC only (got {raw_validity!r})"
    )


def derive_upstox_order_tag(
    client_order_id: str | None,
    *,
    explicit_tag: str | None = None,
) -> str:
    """Normalize or deterministically shorten order `tag` (`^[A-Za-z0-9_-]{1,40}$`)."""
    if explicit_tag is not None and explicit_tag.strip():
        cand = explicit_tag.strip()
        if not _TAG_RE.fullmatch(cand):
            raise ContractError(
                f"[UPSTOX] Explicit order tag {cand!r} violates Upstox pattern "
                f"(max {UPSTOX_MAX_TAG_LEN} chars, allowed [A-Za-z0-9_-])"
            )
        return cand

    raw = str(client_order_id or "").strip()
    if not raw:
        return ""
    if _TAG_RE.fullmatch(raw):
        return raw

    sanitized = _DISALLOWED_TAG_CHARS_RE.sub("-", raw).strip("-") or "tag"
    if len(sanitized) <= UPSTOX_MAX_TAG_LEN and sanitized == raw:
        return sanitized
    digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:8]
    prefix = sanitized[:31]
    return f"{prefix}-{digest}"


def validate_upstox_sl_price_order(
    side: str,
    price: Decimal,
    trigger_price: Decimal,
) -> str | None:
    """Validate NSE/BSE/MCX `SL` (`STOP_LIMIT`) directional limit-vs-trigger price ordering."""
    norm_side = str(side or "").strip().upper()
    if norm_side in {"BUY", "B"} and price < trigger_price:
        return (
            f"BUY SL (STOP_LIMIT) order requires limit price ({price}) >= "
            f"trigger_price ({trigger_price})"
        )
    if norm_side in {"SELL", "S"} and price > trigger_price:
        return (
            f"SELL SL (STOP_LIMIT) order requires limit price ({price}) <= "
            f"trigger_price ({trigger_price})"
        )
    return None


def to_decimal(raw: Any, default: str | None = "0") -> Decimal:
    """Safely convert numeric/string input into bounded finite `Decimal` (anti-exponent-bomb)."""
    if raw is None or isinstance(raw, bool):
        if default is None:
            raise ContractError(f"[UPSTOX] Expected finite numeric value, got {raw!r}")
        return Decimal(default)
    if isinstance(raw, Decimal):
        if not raw.is_finite() or (
            raw != Decimal("0") and abs(raw.adjusted()) > UPSTOX_MAX_DECIMAL_EXPONENT
        ):
            if default is None:
                raise ContractError(f"[UPSTOX] Out-of-bounds or non-finite Decimal: {raw!r}")
            return Decimal(default)
        return raw
    text = repr(raw) if isinstance(raw, float) else str(raw).strip()
    if not text or text == "NA":
        if default is None:
            raise ContractError("[UPSTOX] Empty numeric string")
        return Decimal(default)
    if len(text) > UPSTOX_MAX_DECIMAL_TEXT_LEN:
        if default is None:
            raise ContractError(
                f"[UPSTOX] Numeric lexeme exceeds {UPSTOX_MAX_DECIMAL_TEXT_LEN} chars"
            )
        return Decimal(default)
    try:
        dec = Decimal(text)
    except InvalidOperation as exc:
        if default is None:
            raise ContractError(f"[UPSTOX] Invalid Decimal lexeme {raw!r}") from exc
        return Decimal(default)
    if not dec.is_finite() or (
        dec != Decimal("0") and abs(dec.adjusted()) > UPSTOX_MAX_DECIMAL_EXPONENT
    ):
        if default is None:
            raise ContractError(f"[UPSTOX] Out-of-bounds or non-finite Decimal lexeme {raw!r}")
        return Decimal(default)
    return dec


def parse_upstox_timestamp_utc(raw_ts: Any, *, strict: bool = False) -> datetime:
    """Parse Upstox ISO-8601 IST strings, `DD-Mon-YYYY HH:MM:SS`, or epoch ms/us/s into UTC."""
    if raw_ts is None or isinstance(raw_ts, bool):
        if strict:
            raise ContractError(f"[UPSTOX] Missing or invalid timestamp: {raw_ts!r}")
        return datetime.now(UTC)

    if isinstance(raw_ts, int | float):
        val = float(raw_ts)
        if not (val > 0.0 and val < 1e18):
            if strict:
                raise ContractError(f"[UPSTOX] Out-of-range numeric timestamp: {raw_ts!r}")
            return datetime.now(UTC)
        if val >= 100_000_000_000_000:  # microseconds (e.g. legacy v1 `time_in_micro`)
            val /= 1_000_000.0
        elif val >= 100_000_000_000:  # milliseconds (e.g. WS `ltt` / `currentTs`)
            val /= 1000.0
        return datetime.fromtimestamp(val, tz=UTC)

    text = str(raw_ts).strip()
    if not text or text in {"0", "NA", "--", "1970-01-01 00:00:00"}:
        if strict:
            raise ContractError(f"[UPSTOX] Placeholder or empty timestamp: {raw_ts!r}")
        return datetime.now(UTC)

    if text.isdigit():
        num = int(text)
        if num >= 100_000_000_000_000:
            return datetime.fromtimestamp(num / 1_000_000.0, tz=UTC)
        if num >= 100_000_000_000:
            return datetime.fromtimestamp(num / 1000.0, tz=UTC)
        if num > 0:
            return datetime.fromtimestamp(float(num), tz=UTC)

    try:
        iso = text[:-1] + "+00:00" if text.endswith(("Z", "z")) else text
        dt = datetime.fromisoformat(iso)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UPSTOX_IST_TZ)
        return dt.astimezone(UTC)
    except ValueError:
        pass

    for fmt in (
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%d %H:%M:%S.%f",
        "%d-%b-%Y %H:%M:%S",
        "%d/%m/%Y %H:%M:%S",
        "%Y-%m-%d",
    ):
        try:
            dt = datetime.strptime(text, fmt)
            return dt.replace(tzinfo=UPSTOX_IST_TZ).astimezone(UTC)
        except ValueError:
            continue

    if strict:
        raise ContractError(f"[UPSTOX] Unparseable timestamp string: {raw_ts!r}")
    return datetime.now(UTC)


def normalize_upstox_timeframe(timeframe: str) -> UpstoxTimeframeSpec:
    """Normalize timeframe string to `UpstoxTimeframeSpec` (`1m`..`1M`)."""
    raw = str(timeframe or "").strip()
    key = "1mo" if raw == "1M" else raw.lower()
    spec = _TIMEFRAME_MAP.get(key)
    if spec is None:
        raise ContractError(
            f"[UPSTOX] Unsupported historical timeframe {timeframe!r}; "
            "supported: 1m, 5m, 15m, 30m, 1h, 1d, 1w, 1M"
        )
    return spec


def parse_upstox_fills_cursor(cursor: str | None) -> tuple[int, str]:
    """Parse deterministic fill pagination cursor `<epoch_ms>:<fill_id>`."""
    if cursor is None or not str(cursor).strip():
        return -1, ""
    raw = str(cursor).strip()
    if ":" not in raw:
        raise ContractError(
            f"[UPSTOX] Malformed fills cursor {cursor!r}; expected '<ms>:<fill_id>'"
        )
    left, right = raw.split(":", 1)
    if not left.isdigit() or not right.strip():
        raise ContractError(
            f"[UPSTOX] Malformed fills cursor {cursor!r}; expected '<ms>:<fill_id>'"
        )
    return int(left), right.strip()


_FILL_TOKEN_RE = re.compile(r"\d+|\D+")


def upstox_fill_sort_key(fill_id: str) -> tuple[tuple[int, int | str], ...]:
    """Natural alphanumeric sort key so `'100000000' > '50091509'` and `'OID:10' > 'OID:9'`."""
    parts = _FILL_TOKEN_RE.findall(str(fill_id or "").strip())
    return tuple((0, int(p)) if p.isdigit() else (1, p) for p in parts)


def is_fill_after_cursor(
    *,
    exec_ms: int,
    fill_id: str,
    cursor_ms: int,
    cursor_fid: str,
) -> bool:
    if cursor_ms < 0:
        return True
    return (exec_ms, upstox_fill_sort_key(fill_id)) > (
        cursor_ms,
        upstox_fill_sort_key(cursor_fid),
    )


def default_upstox_date_window(
    spec: UpstoxTimeframeSpec,
    *,
    limit: int,
    now_utc: datetime | None = None,
) -> tuple[str, str]:
    """Compute IST `(from_date, to_date)` strings honoring Upstox per-interval lookback caps."""
    now_ist = (now_utc or datetime.now(UTC)).astimezone(UPSTOX_IST_TZ)
    to_date = now_ist.strftime("%Y-%m-%d")
    if spec.bar_duration_seconds < 86400:
        est_days = max(3, int((limit * spec.bar_duration_seconds) / (375 * 60)) + 4)
    else:
        est_days = max(7, int((limit * spec.bar_duration_seconds) / 86400 * 1.6) + 7)
    bounded_days = min(spec.max_lookback_days - 1, est_days)
    from_date = (now_ist - timedelta(days=max(1, bounded_days))).strftime("%Y-%m-%d")
    return from_date, to_date
