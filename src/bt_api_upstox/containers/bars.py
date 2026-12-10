"""Frozen-safe Upstox v2/v3 Historical & Intraday Candle container (`/historical-candle/*`).

Official Upstox v2/v3 Historical & Intraday Candle schema:
```json
{
  "status": "success",
  "data": {
    "candles": [
      ["2026-11-13T15:15:00+05:30", 2305.3, 2307.05, 2301.0, 2304.65, 559982, 0],
      ["2026-11-13T14:45:00+05:30", 2309.1, 2310.75, 2305.25, 2305.3, 740124, 0]
    ]
  }
}
```
Note: Upstox returns `data.candles` in **reverse-chronological** order (newest first), where each
element is `[timestamp_iso8601_ist, open, high, low, close, volume, open_interest]`. Both
`expand_upstox_historical_bars` and `project_upstox_bar_snapshots` sort candles into strictly
ascending chronological order.
"""

from __future__ import annotations

import time
from collections.abc import Mapping
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from bt_api_base.containers.bars.bar import BarData
from bt_api_base.contracts.errors import ContractError, MalformedPayloadError
from bt_api_base.contracts.models import BarSnapshot

from bt_api_upstox.containers._helpers import (
    decode_upstox_json,
    opt_decimal_float,
    snapshot_payload,
)
from bt_api_upstox.normalization import (
    normalize_upstox_timeframe,
    parse_upstox_timestamp_utc,
    to_decimal,
)

__all__ = [
    "UpstoxBarData",
    "expand_upstox_historical_bars",
    "project_upstox_bar_snapshots",
]


def _resolve_bar_duration_seconds(timeframe: str) -> int:
    raw = str(timeframe or "").strip()
    try:
        return normalize_upstox_timeframe(raw).bar_duration_seconds
    except ContractError:
        if "/" in raw:
            unit, iv_str = raw.split("/", 1)
            if iv_str.strip().isdigit():
                mult = int(iv_str.strip())
                u_low = unit.strip().lower()
                if u_low.startswith("min"):
                    return 60 * mult
                if u_low.startswith("hour"):
                    return 3600 * mult
                if u_low.startswith("day"):
                    return 86400 * mult
                if u_low.startswith("week"):
                    return 604800 * mult
                if u_low.startswith("month"):
                    return 2592000 * mult
        return 0


def _candle_array_to_dict(item: Any) -> dict[str, Any]:
    if isinstance(item, Mapping):
        return {str(k): v for k, v in item.items()}
    if isinstance(item, list | tuple) and len(item) >= 6:
        row: dict[str, Any] = {
            "timestamp": item[0],
            "open": item[1],
            "high": item[2],
            "low": item[3],
            "close": item[4],
            "volume": item[5],
        }
        if len(item) >= 7:
            row["open_interest"] = item[6]
        return row
    raise MalformedPayloadError(
        "[UPSTOX] Historical candle row must be a 6/7-element [ts, o, h, l, c, v, oi] array"
    )


def _extract_candle_rows(raw: Any) -> list[dict[str, Any]]:
    if isinstance(raw, list | tuple):
        if raw and not isinstance(raw[0], list | tuple | Mapping):
            return [_candle_array_to_dict(raw)]
        return [_candle_array_to_dict(c) for c in raw]
    if not isinstance(raw, Mapping):
        raise MalformedPayloadError("[UPSTOX] Historical candle payload must be a JSON object/list")

    data_cand = raw.get("data")
    data: Mapping[str, Any] = data_cand if isinstance(data_cand, Mapping) else raw
    if "candles" in data:
        candles = data.get("candles")
        if not isinstance(candles, list):
            raise MalformedPayloadError("[UPSTOX] data.candles must be a JSON array")
        return [_candle_array_to_dict(c) for c in candles]
    if "timestamp" in data and "open" in data:
        return [_candle_array_to_dict(data)]
    raise MalformedPayloadError("[UPSTOX] Missing 'candles' array in historical candle response")


class UpstoxBarData(BarData):
    """Frozen-safe Upstox v2/v3 OHLCV candle container."""

    def __init__(
        self,
        bar_info: Any,
        symbol_name: str = "",
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        timeframe: str = "1d",
        bar_index: int = 0,
    ) -> None:
        isolated = snapshot_payload(bar_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "UPSTOX"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.timeframe = timeframe
        self.local_update_time = time.time()
        self._bar_index = bar_index
        self.bar_data: Any = isolated if has_been_json_encoded else None
        self.open_interest: float | None = None
        self.has_been_init_data = False

    def init_data(self) -> UpstoxBarData:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.bar_data = decode_upstox_json(self.bar_info, container_name=type(self).__name__)
            self.has_been_json_encoded = True

        rows = _extract_candle_rows(self.bar_data)
        row = rows[self._bar_index] if 0 <= self._bar_index < len(rows) else {}
        raw_ts = row.get("timestamp")
        ts_sec: float | None = None
        if raw_ts is not None and not isinstance(raw_ts, bool):
            ts_sec = parse_upstox_timestamp_utc(raw_ts).timestamp()

        dur_sec = _resolve_bar_duration_seconds(self.timeframe)
        self.server_time = ts_sec
        self.open_time = ts_sec
        self.close_time = (ts_sec + float(dur_sec)) if ts_sec is not None else None
        self.open_price = opt_decimal_float(row.get("open"))
        self.high_price = opt_decimal_float(row.get("high"))
        self.low_price = opt_decimal_float(row.get("low"))
        self.close_price = opt_decimal_float(row.get("close"))
        self.volume = opt_decimal_float(row.get("volume"))
        self.base_asset_volume = self.volume
        self.open_interest = opt_decimal_float(row.get("open_interest"))
        self.bar_status = True
        self.has_been_init_data = True
        return self


def expand_upstox_historical_bars(
    payload: Any,
    *,
    symbol_name: str,
    timeframe: str = "1d",
    asset_type: str = "STK",
) -> list[UpstoxBarData]:
    """Expand an Upstox `data.candles` response into chronologically sorted `UpstoxBarData`."""
    decoded = (
        decode_upstox_json(payload, container_name="UpstoxBarData")
        if isinstance(payload, str | bytes)
        else payload
    )
    rows = _extract_candle_rows(decoded)
    rows.sort(key=lambda r: parse_upstox_timestamp_utc(r.get("timestamp")).timestamp())
    return [
        UpstoxBarData(
            row,
            symbol_name=symbol_name,
            asset_type=asset_type,
            has_been_json_encoded=True,
            timeframe=timeframe,
        ).init_data()
        for row in rows
    ]


def project_upstox_bar_snapshots(
    payload: Any,
    *,
    route: str,
    symbol: str,
    timeframe: str,
    limit: int | None = None,
) -> tuple[BarSnapshot, ...]:
    """Project Upstox `data.candles` response into chronologically ordered `BarSnapshot`s."""
    decoded = (
        decode_upstox_json(payload, container_name="BarSnapshot")
        if isinstance(payload, str | bytes)
        else payload
    )
    rows = _extract_candle_rows(decoded)
    by_ts: dict[datetime, BarSnapshot] = {}
    for row in rows:
        try:
            open_dt = parse_upstox_timestamp_utc(row.get("timestamp"), strict=True).astimezone(UTC)
        except ContractError as exc:
            raise MalformedPayloadError(
                f"[UPSTOX] Corrupt candle timestamp on {symbol}: {row.get('timestamp')!r}"
            ) from exc
        o_dec = to_decimal(row.get("open"), default=None)
        h_dec = to_decimal(row.get("high"), default=None)
        l_dec = to_decimal(row.get("low"), default=None)
        c_dec = to_decimal(row.get("close"), default=None)
        v_dec = to_decimal(row.get("volume"), "0")
        if l_dec <= Decimal("0") or h_dec < max(o_dec, c_dec, l_dec) or l_dec > min(o_dec, c_dec):
            raise MalformedPayloadError(
                f"[UPSTOX] Invalid OHLC bar invariant on {symbol} at {open_dt.isoformat()}"
            )
        if v_dec < Decimal("0"):
            raise MalformedPayloadError(
                f"[UPSTOX] Negative bar volume on {symbol} at {open_dt.isoformat()}"
            )
        by_ts[open_dt] = BarSnapshot(
            route=route,
            symbol=symbol,
            timeframe=timeframe,
            open_time_utc=open_dt,
            open=o_dec,
            high=h_dec,
            low=l_dec,
            close=c_dec,
            volume=v_dec,
            is_closed=True,
        )

    ordered = tuple(by_ts[k] for k in sorted(by_ts.keys()))
    if limit is not None and limit > 0:
        return ordered[-limit:]
    return ordered
