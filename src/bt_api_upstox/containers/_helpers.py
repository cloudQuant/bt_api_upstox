"""Shared pure helpers for frozen-safe Upstox API v2/v3 L1 containers."""

from __future__ import annotations

import contextlib
import json
import math
from collections.abc import Mapping
from decimal import Decimal
from typing import Any

from bt_api_base.contracts.errors import MalformedPayloadError

from bt_api_upstox.normalization import parse_upstox_timestamp_utc, to_decimal
from bt_api_upstox.symbol_codec import parse_upstox_symbol

__all__ = [
    "decode_upstox_json",
    "extract_upstox_fund_metrics",
    "extract_upstox_quote_item",
    "opt_decimal_float",
    "parse_epoch_seconds",
    "snapshot_payload",
]


def snapshot_payload(value: Any) -> Any:
    """Create a detached plain copy of incoming JSON mappings/sequences."""
    if isinstance(value, Mapping):
        return {str(k): snapshot_payload(v) for k, v in value.items()}
    if isinstance(value, list | tuple):
        return [snapshot_payload(v) for v in value]
    return value


def decode_upstox_json(raw: Any, *, container_name: str) -> Any:
    """Decode JSON string/bytes or snapshot an already-parsed mapping/sequence."""
    if isinstance(raw, str | bytes):
        text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
        try:
            parsed = json.loads(text)
        except Exception as exc:
            raise MalformedPayloadError(
                f"[UPSTOX] {container_name} received malformed JSON payload: {exc}"
            ) from exc
        return snapshot_payload(parsed)
    if isinstance(raw, Mapping | list | tuple):
        return snapshot_payload(raw)
    raise MalformedPayloadError(
        f"[UPSTOX] {container_name} expected JSON str or Mapping/list, got {type(raw).__name__}"
    )


def opt_decimal_float(raw: Any) -> float | None:
    """Convert numeric field to finite `float` via `Decimal`, or `None` if absent."""
    if raw is None or isinstance(raw, bool):
        return None
    text = str(raw).strip()
    if not text or text in {"NA", "--"}:
        return None
    dec = to_decimal(text, default=None)
    val = float(dec)
    return val if math.isfinite(val) else None


def parse_epoch_seconds(raw_ts: Any) -> float | None:
    """Parse Upstox IST ISO-8601 / human timestamp or epoch ms/us/s into Unix float seconds."""
    if raw_ts is None or isinstance(raw_ts, bool):
        return None
    text = str(raw_ts).strip()
    if not text or text in {"0", "NA", "--", "1970-01-01 00:00:00"}:
        return None
    return parse_upstox_timestamp_utc(raw_ts).timestamp()


def _extract_segment_bucket(seg_data: Any) -> dict[str, Decimal]:
    bucket: Mapping[str, Any] = seg_data if isinstance(seg_data, Mapping) else {}
    avail = to_decimal(bucket.get("available_margin"), "0")
    used = max(Decimal("0"), to_decimal(bucket.get("used_margin"), "0"))
    payin = to_decimal(bucket.get("payin_amount"), "0")
    span = to_decimal(bucket.get("span_margin"), "0")
    adhoc = to_decimal(bucket.get("adhoc_margin"), "0")
    notional = to_decimal(bucket.get("notional_cash"), "0")
    exposure = to_decimal(bucket.get("exposure_margin"), "0")
    return {
        "available_margin": avail,
        "used_margin": used,
        "payin_amount": payin,
        "span_margin": span,
        "adhoc_margin": adhoc,
        "notional_cash": notional,
        "exposure_margin": exposure,
    }


def extract_upstox_fund_metrics(raw: Any) -> dict[str, Decimal]:
    """Extract canonical INR margin/balance metrics from `GET /v2/user/get-funds-and-margin`.

    Official Upstox v2 response schema:
    ```json
    {
      "status": "success",
      "data": {
        "equity": {
          "used_margin": 12500.50,
          "payin_amount": 0.0,
          "span_margin": 0.0,
          "adhoc_margin": 0.0,
          "notional_cash": 0.0,
          "available_margin": 287499.50,
          "exposure_margin": 0.0
        },
        "commodity": {
          "used_margin": 0.0,
          "payin_amount": 0.0,
          "span_margin": 0.0,
          "adhoc_margin": 0.0,
          "notional_cash": 0.0,
          "available_margin": 50000.00,
          "exposure_margin": 0.0
        }
      }
    }
    ```
    """
    data: Mapping[str, Any] = {}
    if isinstance(raw, Mapping):
        inner = raw.get("data")
        data = inner if isinstance(inner, Mapping) else raw

    has_eq = isinstance(data.get("equity"), Mapping)
    has_com = isinstance(data.get("commodity"), Mapping)

    if has_eq or has_com:
        eq = _extract_segment_bucket(data.get("equity"))
        com = _extract_segment_bucket(data.get("commodity"))
        available = eq["available_margin"] + com["available_margin"]
        used = eq["used_margin"] + com["used_margin"]
        payin = eq["payin_amount"] + com["payin_amount"]
        span = eq["span_margin"] + com["span_margin"]
        adhoc = eq["adhoc_margin"] + com["adhoc_margin"]
        notional = eq["notional_cash"] + com["notional_cash"]
        exposure = eq["exposure_margin"] + com["exposure_margin"]
        eq_avail = eq["available_margin"]
        eq_used = eq["used_margin"]
        com_avail = com["available_margin"]
        com_used = com["used_margin"]
    else:
        flat = _extract_segment_bucket(data)
        available = flat["available_margin"]
        used = flat["used_margin"]
        payin = flat["payin_amount"]
        span = flat["span_margin"]
        adhoc = flat["adhoc_margin"]
        notional = flat["notional_cash"]
        exposure = flat["exposure_margin"]
        eq_avail = available
        eq_used = used
        com_avail = Decimal("0")
        com_used = Decimal("0")

    total = available + used
    unrealized = to_decimal(data.get("unrealized_pnl", "0"), "0")

    return {
        "total_margin": total,
        "available_margin": available,
        "used_margin": used,
        "equity_available_margin": eq_avail,
        "equity_used_margin": eq_used,
        "commodity_available_margin": com_avail,
        "commodity_used_margin": com_used,
        "payin_amount": payin,
        "span_margin": span,
        "adhoc_margin": adhoc,
        "notional_cash": notional,
        "exposure_margin": exposure,
        "unrealized_pnl": unrealized,
    }


def extract_upstox_quote_item(
    raw: Any,
    symbol_name: str = "",
) -> tuple[str | None, Mapping[str, Any]]:
    """Extract `(canonical_instrument_key, quote_item)` from `/market-quote/{quotes,ltp,ohlc}`.

    Handles Upstox's colon-keyed `data` map (`{"NSE_EQ:NHPC": {"instrument_token": ...}}`)
    by matching inner `instrument_token` / `instrument_key` first, then outer dict keys.
    """
    if not isinstance(raw, Mapping):
        return (symbol_name or None), {}

    data = raw.get("data") if isinstance(raw.get("data"), Mapping) else raw
    if not isinstance(data, Mapping):
        return (symbol_name or None), {}

    want_canon: str | None = None
    if symbol_name and "|" in symbol_name:
        with contextlib.suppress(Exception):
            seg, ident = parse_upstox_symbol(symbol_name)
            want_canon = f"{seg}|{ident}"

    # 1. Exact inner `instrument_token` / `instrument_key` match (solves `NSE_EQ:NHPC` colon quirk!)
    if want_canon is not None:
        direct = data.get(want_canon)
        if isinstance(direct, Mapping):
            return want_canon, direct
        for item_val in data.values():
            if not isinstance(item_val, Mapping):
                continue
            inner_tok = str(
                item_val.get("instrument_token") or item_val.get("instrument_key") or ""
            ).strip()
            if inner_tok and "|" in inner_tok:
                with contextlib.suppress(Exception):
                    s_seg, s_id = parse_upstox_symbol(inner_tok)
                    if f"{s_seg}|{s_id}" == want_canon:
                        return want_canon, item_val

    # 2. Exact outer key match (e.g. if caller passed `NSE_EQ:NHPC`, case-insensitive)
    clean_req = symbol_name.strip()
    if clean_req:
        if clean_req in data and isinstance(data[clean_req], Mapping):
            found_item: Mapping[str, Any] = data[clean_req]
            tok = str(
                found_item.get("instrument_token") or found_item.get("instrument_key") or ""
            ).strip()
            if tok and "|" in tok:
                with contextlib.suppress(Exception):
                    s_seg, s_id = parse_upstox_symbol(tok)
                    return f"{s_seg}|{s_id}", found_item
            return clean_req, found_item
        upper_req = clean_req.upper()
        for outer_k, item_v in data.items():
            if str(outer_k).strip().upper() == upper_req and isinstance(item_v, Mapping):
                tok = str(
                    item_v.get("instrument_token") or item_v.get("instrument_key") or ""
                ).strip()
                if tok and "|" in tok:
                    with contextlib.suppress(Exception):
                        s_seg, s_id = parse_upstox_symbol(tok)
                        return f"{s_seg}|{s_id}", item_v
                return str(outer_k), item_v

    # 3. Flat quote object fallback (verify no conflicting inner `instrument_token`)
    if any(k in data for k in ("last_price", "ltp", "ohlc", "depth")):
        flat_tok = str(data.get("instrument_token") or data.get("instrument_key") or "").strip()
        if want_canon is not None and flat_tok and "|" in flat_tok:
            with contextlib.suppress(Exception):
                f_seg, f_id = parse_upstox_symbol(flat_tok)
                if f"{f_seg}|{f_id}" != want_canon:
                    return want_canon, {}
        return (want_canon or clean_req or None), data

    # 4. First nested quote dict ONLY when caller did NOT request a specific symbol
    if not clean_req:
        for outer_key, item_val in data.items():
            if isinstance(item_val, Mapping) and any(
                k in item_val for k in ("last_price", "ltp", "ohlc", "depth", "instrument_token")
            ):
                tok = str(
                    item_val.get("instrument_token") or item_val.get("instrument_key") or ""
                ).strip()
                if tok and "|" in tok:
                    with contextlib.suppress(Exception):
                        s_seg, s_id = parse_upstox_symbol(tok)
                        return f"{s_seg}|{s_id}", item_val
                return str(outer_key), item_val

    return (want_canon or clean_req or None), {}
