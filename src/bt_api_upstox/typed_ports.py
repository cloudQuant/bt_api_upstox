"""Concrete L0 typed ports & pure-Python Protobuf WS decoder for Upstox API v2/v3 (`UPSTOX___STK`).

Implements:
- `UpstoxSymbolCodec` (`SymbolCodecPort`)
- `UpstoxStreamAdapter` (`MarketStreamPort`):
  - Builds official Upstox Market Data Feed V3/V2 binary UTF-8 JSON subscription frames
    (`{"guid": "...", "method": "sub"|"change_mode"|"unsub", "data": {...}}`).
  - Decodes official Upstox `MarketDataFeed.proto` / `MarketDataFeedV3.proto` binary Proto3
    `FeedResponse` packets (`type`, `map<string, Feed> feeds`, `currentTs`, `LTPC`, `FullFeed`,
    `MarketFullFeed`, `IndexFullFeed`, `MarketLevel.bidAskQuote`, `OptionGreeks`, `MarketOHLC`)
    with bounded nesting depth and without external `protobuf` deps, emitting coalesceable
    `TickerSnapshot` and `OrderBookSnapshot` `StreamEventEnvelope`s.
  - Ingests official Upstox Portfolio Stream Feed JSON messages (`update_type` in
    `{"order", "position", "holding", "gtt_order"}`), computing exact marginal fill prices across
    multi-step partial fills and emitting non-coalesceable `OrderSnapshot`, `FillSnapshot`, and
    `PositionSnapshot` `StreamEventEnvelope`s.
- `UpstoxAccountSessionAdapter` (`AccountSessionPort` — thread-safe generation & `/user/profile`)
- `UpstoxMarketSessionAdapter` (`MarketSessionProviderPort` — verifies daily or Analytics token)
- `UpstoxExecutionIdentityAssuranceAdapter` (`ExecutionIdentityAssurancePort` — verifies remote
  `user_id` UCC and `broker == "UPSTOX"` from `GET /user/profile` + environment match)
- `UpstoxOrderPositionEvidenceAdapter` (`OrderPositionEvidencePort` — verifies authoritative
  `GET /order/retrieve-all` + `GET /portfolio/short-term-positions` cuts)
"""

from __future__ import annotations

import contextlib
import json
import math
import struct
import threading
import uuid
from collections import OrderedDict, deque
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from bt_api_base.contracts.envelopes import EventPage, StreamEventEnvelope
from bt_api_base.contracts.errors import (
    CapabilityNotSupportedError,
    ContractError,
    MalformedPayloadError,
)
from bt_api_base.contracts.models import (
    FillSnapshot,
    OrderBookSnapshot,
    PositionSnapshot,
    TickerSnapshot,
)
from bt_api_base.contracts.ports import (
    AccountSessionPort,
    ExecutionIdentityAssurancePort,
    MarketSessionProviderPort,
    MarketStreamPort,
    OrderPositionEvidencePort,
)

from bt_api_upstox.containers.positions import resolve_upstox_row_instrument_key
from bt_api_upstox.direct_write_provider import project_upstox_order_snapshot
from bt_api_upstox.environment import parse_upstox_environment
from bt_api_upstox.errors import is_upstox_payload_error
from bt_api_upstox.feeds.stock import UpstoxRequestDataStock
from bt_api_upstox.normalization import parse_upstox_timestamp_utc, to_decimal
from bt_api_upstox.symbol_codec import UpstoxSymbolCodec

__all__ = [
    "UPSTOX_MAX_PROTO_DEPTH",
    "UPSTOX_MAX_WS_FRAME_BYTES",
    "UpstoxAccountSessionAdapter",
    "UpstoxExecutionIdentityAssuranceAdapter",
    "UpstoxMarketSessionAdapter",
    "UpstoxOrderPositionEvidenceAdapter",
    "UpstoxStreamAdapter",
    "UpstoxSymbolCodec",
    "build_upstox_ws_subscription_frame",
    "create_upstox_account_session_port",
    "create_upstox_identity_assurance_port",
    "create_upstox_market_session_port",
    "create_upstox_order_position_evidence_port",
    "create_upstox_stream_port",
    "create_upstox_symbol_codec",
    "decode_upstox_protobuf_feed_response",
    "encode_upstox_protobuf_feed_response",
]

UPSTOX_MAX_WS_FRAME_BYTES = 4 * 1024 * 1024
UPSTOX_MAX_PROTO_DEPTH = 16
_MAX_TRACKED_WS_ORDERS = 10_000
_WS_MODES: frozenset[str] = frozenset({"ltpc", "full", "option_greeks", "full_d30"})
_WS_METHODS: frozenset[str] = frozenset({"sub", "change_mode", "unsub"})
_PORTFOLIO_TOPICS: frozenset[str] = frozenset(
    {"order", "orders", "position", "positions", "holding", "gtt_order"}
)
_FEED_RESPONSE_TYPES: dict[int, str] = {
    0: "initial_feed",
    1: "live_feed",
    2: "market_info",
}


def _trim_decimal(val: Decimal) -> Decimal:
    text = format(val, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return Decimal(text or "0")


def _check_proto_depth(depth: int) -> None:
    if depth > UPSTOX_MAX_PROTO_DEPTH:
        raise ValueError(f"Protobuf nesting depth ({depth}) exceeds {UPSTOX_MAX_PROTO_DEPTH}")


# ----------------------------------------------------------------------
# Pure-Python Proto3 Wire Decoder & Encoder for Upstox MarketDataFeedV3
# ----------------------------------------------------------------------
def _read_varint(buf: bytes | memoryview, pos: int) -> tuple[int, int]:
    result = 0
    shift = 0
    length = len(buf)
    while pos < length:
        byte = buf[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        if not (byte & 0x80):
            return result, pos
        shift += 7
        if shift >= 70:
            raise ValueError("Protobuf varint overflow")
    raise ValueError("Truncated Protobuf varint")


def _iter_proto_fields(buf: bytes | memoryview, *, depth: int = 0) -> list[tuple[int, int, Any]]:
    _check_proto_depth(depth)
    fields: list[tuple[int, int, Any]] = []
    pos = 0
    length = len(buf)
    mv = memoryview(buf)
    while pos < length:
        tag, pos = _read_varint(mv, pos)
        field_num = tag >> 3
        wire_type = tag & 0x07
        if field_num <= 0:
            raise ValueError(f"Invalid Protobuf field number {field_num}")
        if wire_type == 0:  # varint
            val, pos = _read_varint(mv, pos)
            if val >= (1 << 63):
                val -= 1 << 64
            fields.append((field_num, wire_type, val))
        elif wire_type == 1:  # 64-bit (double / fixed64)
            if pos + 8 > length:
                raise ValueError("Truncated Protobuf 64-bit field")
            raw8 = bytes(mv[pos : pos + 8])
            pos += 8
            fields.append((field_num, wire_type, raw8))
        elif wire_type == 2:  # length-delimited
            size, pos = _read_varint(mv, pos)
            if size < 0 or pos + size > length:
                raise ValueError("Truncated Protobuf length-delimited field")
            chunk = bytes(mv[pos : pos + size])
            pos += size
            fields.append((field_num, wire_type, chunk))
        elif wire_type == 5:  # 32-bit (float / fixed32)
            if pos + 4 > length:
                raise ValueError("Truncated Protobuf 32-bit field")
            raw4 = bytes(mv[pos : pos + 4])
            pos += 4
            fields.append((field_num, wire_type, raw4))
        else:
            raise ValueError(f"Unsupported Protobuf wire_type {wire_type}")
    return fields


def _as_double(wire_type: int, val: Any) -> float:
    if wire_type == 1 and isinstance(val, bytes):
        return float(struct.unpack("<d", val)[0])
    if wire_type == 5 and isinstance(val, bytes):
        return float(struct.unpack("<f", val)[0])
    if wire_type == 0 and isinstance(val, int):
        return float(val)
    return 0.0


def _decode_ltpc_proto(chunk: bytes, *, depth: int) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for fnum, wtype, val in _iter_proto_fields(chunk, depth=depth):
        if fnum == 1:
            out["ltp"] = _as_double(wtype, val)
        elif fnum == 2 and wtype == 0:
            out["ltt"] = int(val)
        elif fnum == 3 and wtype == 0:
            out["ltq"] = int(val)
        elif fnum == 4:
            out["cp"] = _as_double(wtype, val)
    return out


def _decode_quote_proto(chunk: bytes, *, depth: int) -> dict[str, Any]:
    out: dict[str, Any] = {"bidQ": 0, "bidP": 0.0, "askQ": 0, "askP": 0.0}
    for fnum, wtype, val in _iter_proto_fields(chunk, depth=depth):
        if fnum == 1 and wtype == 0:
            out["bidQ"] = int(val)
        elif fnum == 2:
            out["bidP"] = _as_double(wtype, val)
        elif fnum == 3 and wtype == 0:
            out["askQ"] = int(val)
        elif fnum == 4:
            out["askP"] = _as_double(wtype, val)
    return out


def _decode_option_greeks_proto(chunk: bytes, *, depth: int) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for fnum, wtype, val in _iter_proto_fields(chunk, depth=depth):
        if fnum == 1:
            out["delta"] = _as_double(wtype, val)
        elif fnum == 2:
            out["theta"] = _as_double(wtype, val)
        elif fnum == 3:
            out["gamma"] = _as_double(wtype, val)
        elif fnum == 4:
            out["vega"] = _as_double(wtype, val)
        elif fnum == 5:
            out["iv"] = _as_double(wtype, val)
    return out


def _decode_ohlc_item_proto(chunk: bytes, *, depth: int) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for fnum, wtype, val in _iter_proto_fields(chunk, depth=depth):
        if fnum == 1 and wtype == 2:
            out["interval"] = val.decode("utf-8", errors="replace")
        elif fnum == 2:
            out["open"] = _as_double(wtype, val)
        elif fnum == 3:
            out["high"] = _as_double(wtype, val)
        elif fnum == 4:
            out["low"] = _as_double(wtype, val)
        elif fnum == 5:
            out["close"] = _as_double(wtype, val)
        elif fnum == 6 and wtype == 0:
            out["vol"] = int(val)
        elif fnum == 7 and wtype == 0:
            out["ts"] = int(val)
    return out


def _decode_market_ohlc_proto(chunk: bytes, *, depth: int) -> list[dict[str, Any]]:
    items: list[dict[str, Any]] = []
    for fnum, wtype, val in _iter_proto_fields(chunk, depth=depth):
        if fnum == 1 and wtype == 2:
            items.append(_decode_ohlc_item_proto(val, depth=depth + 1))
    return items


def _decode_market_level_proto(chunk: bytes, *, depth: int) -> list[dict[str, Any]]:
    quotes: list[dict[str, Any]] = []
    for fnum, wtype, val in _iter_proto_fields(chunk, depth=depth):
        if fnum == 1 and wtype == 2:
            quotes.append(_decode_quote_proto(val, depth=depth + 1))
    return quotes


def _decode_market_ff_proto(chunk: bytes, *, depth: int) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for fnum, wtype, val in _iter_proto_fields(chunk, depth=depth):
        if fnum == 1 and wtype == 2:
            out["ltpc"] = _decode_ltpc_proto(val, depth=depth + 1)
        elif fnum == 2 and wtype == 2:
            out["marketLevel"] = {"bidAskQuote": _decode_market_level_proto(val, depth=depth + 1)}
        elif fnum == 3 and wtype == 2:
            out["optionGreeks"] = _decode_option_greeks_proto(val, depth=depth + 1)
        elif fnum == 4 and wtype == 2:
            out["marketOHLC"] = {"ohlc": _decode_market_ohlc_proto(val, depth=depth + 1)}
        elif fnum == 5:
            out["atp"] = _as_double(wtype, val)
        elif fnum == 6 and wtype == 0:
            out["vtt"] = int(val)
        elif fnum == 7:
            out["oi"] = _as_double(wtype, val)
        elif fnum == 8:
            out["iv"] = _as_double(wtype, val)
    return out


def _decode_index_ff_proto(chunk: bytes, *, depth: int) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for fnum, wtype, val in _iter_proto_fields(chunk, depth=depth):
        if fnum == 1 and wtype == 2:
            out["ltpc"] = _decode_ltpc_proto(val, depth=depth + 1)
        elif fnum == 2 and wtype == 2:
            out["marketOHLC"] = {"ohlc": _decode_market_ohlc_proto(val, depth=depth + 1)}
    return out


def _decode_full_feed_proto(chunk: bytes, *, depth: int) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for fnum, wtype, val in _iter_proto_fields(chunk, depth=depth):
        if fnum == 1 and wtype == 2:
            out["marketFF"] = _decode_market_ff_proto(val, depth=depth + 1)
        elif fnum == 2 and wtype == 2:
            out["indexFF"] = _decode_index_ff_proto(val, depth=depth + 1)
    return out


def _decode_first_level_greeks_proto(chunk: bytes, *, depth: int) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for fnum, wtype, val in _iter_proto_fields(chunk, depth=depth):
        if fnum == 1 and wtype == 2:
            out["ltpc"] = _decode_ltpc_proto(val, depth=depth + 1)
        elif fnum == 2 and wtype == 2:
            out["firstDepth"] = _decode_quote_proto(val, depth=depth + 1)
        elif fnum == 3 and wtype == 2:
            out["optionGreeks"] = _decode_option_greeks_proto(val, depth=depth + 1)
        elif fnum == 4 and wtype == 0:
            out["vtt"] = int(val)
        elif fnum == 5:
            out["oi"] = _as_double(wtype, val)
        elif fnum == 6:
            out["iv"] = _as_double(wtype, val)
    return out


def _decode_feed_proto(chunk: bytes, *, depth: int) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for fnum, wtype, val in _iter_proto_fields(chunk, depth=depth):
        if fnum == 1 and wtype == 2:
            out["ltpc"] = _decode_ltpc_proto(val, depth=depth + 1)
        elif fnum == 2 and wtype == 2:
            out["fullFeed"] = _decode_full_feed_proto(val, depth=depth + 1)
        elif fnum == 3 and wtype == 2:
            out["firstLevelWithGreeks"] = _decode_first_level_greeks_proto(val, depth=depth + 1)
        elif fnum == 4 and wtype == 0:
            out["requestMode"] = int(val)
        # Enforce max nesting depth even on unknown length-delimited extension fields
        elif wtype == 2:
            _check_proto_depth(depth + 1)
    return out


def _verify_nested_proto_depth(chunk: bytes, *, depth: int) -> None:
    """Recursively validate deeply nested unknown length-delimited Protobuf payloads."""
    _check_proto_depth(depth)
    for _fnum, wtype, val in _iter_proto_fields(chunk, depth=depth):
        if wtype == 2 and isinstance(val, bytes) and val:
            with contextlib.suppress(UnicodeDecodeError):
                # Plain UTF-8 text leaf does not recurse unless it parses cleanly as submessage
                if all(32 <= b < 127 for b in val):
                    continue
            try:
                sub_fields = _iter_proto_fields(val, depth=depth + 1)
            except ValueError as exc:
                if "nesting depth" in str(exc):
                    raise
                continue
            for _sf, sw, sv in sub_fields:
                if sw == 2 and isinstance(sv, bytes) and sv:
                    _verify_nested_proto_depth(sv, depth=depth + 2)


def decode_upstox_protobuf_feed_response(packet: bytes) -> dict[str, Any]:
    """Decode an official Upstox Proto3 `FeedResponse` binary WebSocket frame into a Python dict."""
    if len(packet) > UPSTOX_MAX_WS_FRAME_BYTES:
        raise MalformedPayloadError(
            f"[UPSTOX] Market Data Feed Proto3 packet exceeds {UPSTOX_MAX_WS_FRAME_BYTES} bytes"
        )
    resp_type = "live_feed"
    current_ts = 0
    feeds: dict[str, dict[str, Any]] = {}
    try:
        for fnum, wtype, val in _iter_proto_fields(packet, depth=0):
            if fnum == 1 and wtype == 0:
                resp_type = _FEED_RESPONSE_TYPES.get(int(val), "live_feed")
            elif fnum == 2 and wtype == 2:
                entry_key = ""
                entry_feed: dict[str, Any] = {}
                for ef_num, ef_wtype, ef_val in _iter_proto_fields(val, depth=1):
                    if ef_num == 1 and ef_wtype == 2:
                        entry_key = ef_val.decode("utf-8", errors="replace")
                    elif ef_num == 2 and ef_wtype == 2:
                        _verify_nested_proto_depth(ef_val, depth=2)
                        entry_feed = _decode_feed_proto(ef_val, depth=2)
                if entry_key:
                    feeds[entry_key] = entry_feed
            elif fnum == 3 and wtype == 0:
                current_ts = int(val)
            elif wtype == 2 and isinstance(val, bytes):
                _verify_nested_proto_depth(val, depth=1)
    except (ValueError, struct.error) as exc:
        raise MalformedPayloadError(
            f"[UPSTOX] Malformed Market Data Feed Proto3 packet: {exc}"
        ) from exc
    return {
        "type": resp_type,
        "feeds": feeds,
        "currentTs": current_ts,
    }


def _enc_varint(value: int) -> bytes:
    if value < 0:
        value += 1 << 64
    out = bytearray()
    while True:
        bits = value & 0x7F
        value >>= 7
        if value:
            out.append(bits | 0x80)
        else:
            out.append(bits)
            return bytes(out)


def _enc_tag(field_num: int, wire_type: int) -> bytes:
    return _enc_varint((field_num << 3) | wire_type)


def _enc_double(field_num: int, val: float) -> bytes:
    return _enc_tag(field_num, 1) + struct.pack("<d", float(val))


def _enc_int64(field_num: int, val: int) -> bytes:
    return _enc_tag(field_num, 0) + _enc_varint(int(val))


def _enc_bytes(field_num: int, payload: bytes) -> bytes:
    return _enc_tag(field_num, 2) + _enc_varint(len(payload)) + payload


def _encode_ltpc_bytes(lt: Mapping[str, Any]) -> bytes:
    lt_buf = bytearray()
    if lt.get("ltp") is not None:
        lt_buf.extend(_enc_double(1, float(lt["ltp"])))
    if lt.get("ltt") is not None:
        lt_buf.extend(_enc_int64(2, int(lt["ltt"])))
    if lt.get("ltq") is not None:
        lt_buf.extend(_enc_int64(3, int(lt["ltq"])))
    if lt.get("cp") is not None:
        lt_buf.extend(_enc_double(4, float(lt["cp"])))
    return bytes(lt_buf)


def _encode_greeks_bytes(gk: Mapping[str, Any]) -> bytes:
    gk_buf = bytearray()
    for idx, name in ((1, "delta"), (2, "theta"), (3, "gamma"), (4, "vega"), (5, "iv")):
        if gk.get(name) is not None:
            gk_buf.extend(_enc_double(idx, float(gk[name])))
    return bytes(gk_buf)


def encode_upstox_protobuf_feed_response(
    feeds: Mapping[str, Mapping[str, Any]],
    *,
    feed_type: int = 1,
    current_ts: int = 0,
) -> bytes:
    """Encode a `FeedResponse` dict into wire-compatible Upstox Proto3 bytes (used for tests)."""
    buf = bytearray()
    if feed_type:
        buf.extend(_enc_int64(1, feed_type))
    for ikey, feed_obj in feeds.items():
        feed_buf = bytearray()
        if isinstance(feed_obj.get("ltpc"), Mapping):
            feed_buf.extend(_enc_bytes(1, _encode_ltpc_bytes(feed_obj["ltpc"])))
        if isinstance(feed_obj.get("fullFeed"), Mapping):
            ff = feed_obj["fullFeed"]
            ff_buf = bytearray()
            if isinstance(ff.get("marketFF"), Mapping):
                mff = ff["marketFF"]
                mff_buf = bytearray()
                if isinstance(mff.get("ltpc"), Mapping):
                    mff_buf.extend(_enc_bytes(1, _encode_ltpc_bytes(mff["ltpc"])))
                if isinstance(mff.get("marketLevel"), Mapping):
                    ml_quotes = mff["marketLevel"].get("bidAskQuote") or []
                    ml_buf = bytearray()
                    for q in ml_quotes:
                        if isinstance(q, Mapping):
                            q_buf = bytearray()
                            if q.get("bidQ"):
                                q_buf.extend(_enc_int64(1, int(q["bidQ"])))
                            if q.get("bidP"):
                                q_buf.extend(_enc_double(2, float(q["bidP"])))
                            if q.get("askQ"):
                                q_buf.extend(_enc_int64(3, int(q["askQ"])))
                            if q.get("askP"):
                                q_buf.extend(_enc_double(4, float(q["askP"])))
                            ml_buf.extend(_enc_bytes(1, bytes(q_buf)))
                    mff_buf.extend(_enc_bytes(2, bytes(ml_buf)))
                if isinstance(mff.get("optionGreeks"), Mapping):
                    mff_buf.extend(_enc_bytes(3, _encode_greeks_bytes(mff["optionGreeks"])))
                ff_buf.extend(_enc_bytes(1, bytes(mff_buf)))
            feed_buf.extend(_enc_bytes(2, bytes(ff_buf)))
        if isinstance(feed_obj.get("firstLevelWithGreeks"), Mapping):
            flg = feed_obj["firstLevelWithGreeks"]
            flg_buf = bytearray()
            if isinstance(flg.get("ltpc"), Mapping):
                flg_buf.extend(_enc_bytes(1, _encode_ltpc_bytes(flg["ltpc"])))
            if isinstance(flg.get("firstDepth"), Mapping):
                fd = flg["firstDepth"]
                fd_buf = bytearray()
                if fd.get("bidQ"):
                    fd_buf.extend(_enc_int64(1, int(fd["bidQ"])))
                if fd.get("bidP"):
                    fd_buf.extend(_enc_double(2, float(fd["bidP"])))
                if fd.get("askQ"):
                    fd_buf.extend(_enc_int64(3, int(fd["askQ"])))
                if fd.get("askP"):
                    fd_buf.extend(_enc_double(4, float(fd["askP"])))
                flg_buf.extend(_enc_bytes(2, bytes(fd_buf)))
            if isinstance(flg.get("optionGreeks"), Mapping):
                flg_buf.extend(_enc_bytes(3, _encode_greeks_bytes(flg["optionGreeks"])))
            feed_buf.extend(_enc_bytes(3, bytes(flg_buf)))

        entry_buf = bytearray()
        entry_buf.extend(_enc_bytes(1, str(ikey).encode("utf-8")))
        entry_buf.extend(_enc_bytes(2, bytes(feed_buf)))
        buf.extend(_enc_bytes(2, bytes(entry_buf)))

    if current_ts > 0:
        buf.extend(_enc_int64(3, current_ts))
    return bytes(buf)


def build_upstox_ws_subscription_frame(
    symbols: Sequence[str],
    *,
    mode: str = "full",
    method: str = "sub",
    guid: str | None = None,
) -> bytes:
    """Build official Upstox Market Data Feed V3 binary UTF-8 JSON subscription frame."""
    norm_mode = str(mode or "full").strip().lower()
    norm_method = str(method or "sub").strip().lower()
    if norm_mode not in _WS_MODES:
        raise ContractError(
            f"[UPSTOX] Unsupported WS subscription mode {mode!r}; expected {sorted(_WS_MODES)}"
        )
    if norm_method not in _WS_METHODS:
        raise ContractError(
            f"[UPSTOX] Unsupported WS method {method!r}; expected {sorted(_WS_METHODS)}"
        )
    codec = UpstoxSymbolCodec("STK")
    keys: list[str] = []
    seen: set[str] = set()
    for sym in symbols:
        canon = codec.to_canonical_symbol(sym)
        if canon not in seen:
            seen.add(canon)
            keys.append(canon)
    if not keys:
        raise ContractError("[UPSTOX] WS subscription requires at least one instrument_key")
    if norm_mode == "full_d30" and len(keys) > 50:
        raise ContractError("[UPSTOX] Upstox Plus full_d30 mode caps subscriptions at 50 keys")

    data_obj: dict[str, Any] = {"instrumentKeys": keys}
    if norm_method in {"sub", "change_mode"}:
        data_obj["mode"] = norm_mode

    payload = {
        "guid": guid or uuid.uuid4().hex[:20],
        "method": norm_method,
        "data": data_obj,
    }
    return json.dumps(payload, separators=(",", ":")).encode("utf-8")


def _f64_to_decimal(val: Any) -> Decimal | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        f = float(val)
    except (OverflowError, TypeError, ValueError):
        return None
    if not math.isfinite(f) or f <= 0.0:
        return None
    return _trim_decimal(Decimal(f"{f:.8f}"))


class UpstoxStreamAdapter(MarketStreamPort):
    """`MarketStreamPort` parsing Upstox Protobuf Market Data Feed & JSON Portfolio Stream Feed."""

    def __init__(
        self,
        route: str = "UPSTOX___STK",
        *,
        account_id: str = "upstox-default",
        session_generation: int = 1,
        capacity: int = 4096,
    ) -> None:
        self._route = route.strip().upper()
        self._account_id = account_id
        self._session_generation = session_generation
        self._capacity = max(16, int(capacity))
        self._codec = UpstoxSymbolCodec("STK")
        self._lock = threading.RLock()
        self._epoch = f"upstox-epoch-{uuid.uuid4().hex[:12]}"
        self._started = False
        self._recovery_required = False
        self._seq = 0
        self._subscribed: set[str] = set()
        self._last_filled_by_order: OrderedDict[str, tuple[Decimal, Decimal]] = OrderedDict()
        self._events: deque[StreamEventEnvelope] = deque(maxlen=self._capacity)

    @property
    def stream_epoch(self) -> str:
        with self._lock:
            return self._epoch

    @property
    def is_healthy(self) -> bool:
        with self._lock:
            return self._started and not self._recovery_required

    @property
    def subscribed_topics(self) -> tuple[str, ...]:
        with self._lock:
            return tuple(sorted(self._subscribed))

    def set_session_generation(self, generation: int) -> None:
        if isinstance(generation, bool) or not isinstance(generation, int) or generation < 1:
            raise ContractError(
                f"[{self._route}] session_generation must be an int >= 1, got {generation!r}"
            )
        with self._lock:
            self._session_generation = generation

    def start(self) -> None:
        with self._lock:
            if not self._started:
                self._epoch = f"upstox-epoch-{uuid.uuid4().hex[:12]}"
                self._seq = 0
                self._recovery_required = False
                self._last_filled_by_order.clear()
                self._events.clear()
                self._started = True

    def stop(self) -> None:
        with self._lock:
            self._started = False

    def mark_disconnected(self) -> None:
        with self._lock:
            self._recovery_required = True

    def mark_reconciled(self) -> None:
        with self._lock:
            self._recovery_required = False

    def _normalize_topic(self, raw: str) -> str:
        norm = str(raw or "").strip()
        lower = norm.lower()
        if lower in _PORTFOLIO_TOPICS:
            return lower
        if ":" in norm and "|" in norm:
            mode_part, sym_part = norm.split(":", 1)
            m_low = mode_part.strip().lower()
            if m_low not in _WS_MODES:
                raise CapabilityNotSupportedError(
                    f"[{self._route}] Unsupported Upstox WS mode {mode_part!r}"
                )
            canon = self._codec.to_canonical_symbol(sym_part)
            return f"{m_low}:{canon}"
        if "|" in norm:
            canon = self._codec.to_canonical_symbol(norm)
            return f"full:{canon}"
        raise CapabilityNotSupportedError(
            f"[{self._route}] Unsupported Upstox stream topic: {raw!r}"
        )

    def subscribe(self, topics: Sequence[str], *, ack_timeout_sec: float = 5.0) -> tuple[str, ...]:
        del ack_timeout_sec
        accepted: list[str] = []
        with self._lock:
            for raw in topics:
                if not str(raw or "").strip():
                    continue
                topic_key = self._normalize_topic(str(raw))
                self._subscribed.add(topic_key)
                accepted.append(topic_key)
        return tuple(accepted)

    def unsubscribe(self, topics: Sequence[str]) -> tuple[str, ...]:
        removed: list[str] = []
        with self._lock:
            for raw in topics:
                if not str(raw or "").strip():
                    continue
                topic_key = self._normalize_topic(str(raw))
                if topic_key in self._subscribed:
                    self._subscribed.remove(topic_key)
                    removed.append(topic_key)
        return tuple(removed)

    def _append_envelope_locked(
        self,
        *,
        dedup_key: str,
        payload: object,
        coalesceable: bool,
        occurred_at: datetime | None = None,
    ) -> StreamEventEnvelope:
        self._seq += 1
        env = StreamEventEnvelope(
            route=self._route,
            account_id=self._account_id,
            strategy_scope=None,
            session_generation=self._session_generation,
            stream_epoch=self._epoch,
            sequence=self._seq,
            dedup_key=dedup_key,
            payload=payload,
            coalesceable=coalesceable,
            occurred_at_utc=occurred_at or datetime.now(UTC),
        )
        self._events.append(env)
        return env

    def ingest_portfolio_stream_json(
        self,
        frame: str | bytes | Mapping[str, Any],
    ) -> tuple[StreamEventEnvelope, ...]:
        """Ingest an official `wss://api.upstox.com/v2/feed/portfolio-stream-feed` JSON frame."""
        if isinstance(frame, str | bytes):
            raw_bytes = frame.encode("utf-8") if isinstance(frame, str) else bytes(frame)
            if len(raw_bytes) > UPSTOX_MAX_WS_FRAME_BYTES:
                raise MalformedPayloadError(
                    f"[{self._route}] Portfolio Stream frame exceeds "
                    f"{UPSTOX_MAX_WS_FRAME_BYTES} bytes"
                )
            try:
                parsed = json.loads(raw_bytes.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise MalformedPayloadError(
                    f"[{self._route}] Malformed Portfolio Stream JSON frame: {exc}"
                ) from exc
        else:
            parsed = frame
        if not isinstance(parsed, Mapping):
            return ()

        update_type = str(parsed.get("update_type") or "order").strip().lower()

        if update_type in {"position", "holding"}:
            raw_ikey = resolve_upstox_row_instrument_key(parsed)
            if not raw_ikey or "|" not in raw_ikey:
                return ()
            try:
                canon = self._codec.to_canonical_symbol(raw_ikey)
            except ContractError:
                return ()
            qty_dec = to_decimal(parsed.get("quantity"), "0")
            if update_type == "holding":
                qty_dec += max(Decimal("0"), to_decimal(parsed.get("t1_quantity"), "0"))
                side = "LONG" if qty_dec > Decimal("0") else "NET"
            else:
                side = (
                    "NET"
                    if qty_dec == Decimal("0")
                    else ("LONG" if qty_dec > Decimal("0") else "SHORT")
                )
            avg_px = to_decimal(parsed.get("average_price"), "0")
            ltp_px = to_decimal(parsed.get("last_price"), "0")
            unrl = to_decimal(
                parsed.get("unrealised")
                if parsed.get("unrealised") is not None
                else parsed.get("pnl"),
                "0",
            )
            now_utc = datetime.now(UTC)
            pos_snap = PositionSnapshot(
                route=self._route,
                account_id=self._account_id,
                symbol=canon,
                position_side=side,  # type: ignore[arg-type]
                quantity=abs(qty_dec),
                quantity_unit="lots" if canon.startswith(("MCX_FO|", "NSE_COM|")) else "shares",
                avg_entry_price=avg_px if avg_px > Decimal("0") else None,
                mark_price=ltp_px if ltp_px > Decimal("0") else None,
                unrealized_pnl=unrl,
                observed_at_utc=now_utc,
                venue_extensions={"exchange": "UPSTOX", "update_type": update_type},
            )
            with self._lock:
                pos_seq = self._seq + 1
                return (
                    self._append_envelope_locked(
                        dedup_key=f"{update_type}:{canon}:{qty_dec}:{ltp_px}:{pos_seq}",
                        payload=pos_snap,
                        coalesceable=False,
                        occurred_at=now_utc,
                    ),
                )

        if update_type != "order":
            return ()

        oid = str(parsed.get("order_id") or "").strip()
        raw_ikey = str(parsed.get("instrument_key") or parsed.get("instrument_token") or "").strip()
        if not oid or not raw_ikey or "|" not in raw_ikey:
            return ()

        ord_snap = project_upstox_order_snapshot(
            parsed,
            route=self._route,
            account_id=self._account_id,
            codec=self._codec,
            symbol_fallback=raw_ikey,
            fallback_order_id=oid,
        )

        emitted: list[StreamEventEnvelope] = []
        with self._lock:
            ord_seq = self._seq + 1
            ord_env = self._append_envelope_locked(
                dedup_key=(
                    f"order:{oid}:{ord_snap.status.value}:{ord_snap.filled_quantity}:{ord_seq}"
                ),
                payload=ord_snap,
                coalesceable=False,
                occurred_at=ord_snap.updated_at_utc,
            )
            emitted.append(ord_env)

            prev_filled, prev_cum_avg = self._last_filled_by_order.get(
                oid, (Decimal("0"), Decimal("0"))
            )
            delta_qty = ord_snap.filled_quantity - prev_filled
            if ord_snap.filled_quantity > prev_filled:
                cum_avg_px = ord_snap.avg_fill_price or ord_snap.price or Decimal("0")
                if (
                    prev_filled > Decimal("0")
                    and prev_cum_avg > Decimal("0")
                    and cum_avg_px > Decimal("0")
                ):
                    marginal_notional = (ord_snap.filled_quantity * cum_avg_px) - (
                        prev_filled * prev_cum_avg
                    )
                    cand_px = _trim_decimal(
                        (marginal_notional / delta_qty).quantize(Decimal("0.0001"))
                    )
                    fill_px = cand_px if cand_px > Decimal("0") else cum_avg_px
                else:
                    fill_px = cum_avg_px

                self._last_filled_by_order[oid] = (
                    ord_snap.filled_quantity,
                    cum_avg_px if cum_avg_px > Decimal("0") else prev_cum_avg,
                )
                self._last_filled_by_order.move_to_end(oid)
                while len(self._last_filled_by_order) > _MAX_TRACKED_WS_ORDERS:
                    self._last_filled_by_order.popitem(last=False)

                if fill_px > Decimal("0") and delta_qty > Decimal("0"):
                    fid = f"{oid}:{ord_snap.filled_quantity}"
                    fill_snap = FillSnapshot(
                        route=self._route,
                        account_id=self._account_id,
                        symbol=ord_snap.symbol,
                        fill_id=fid,
                        order_id=oid,
                        client_order_id=ord_snap.client_order_id,
                        side=ord_snap.side,
                        price=fill_px,
                        quantity=delta_qty,
                        quantity_unit=ord_snap.quantity_unit,
                        fee=Decimal("0"),
                        fee_currency="INR",
                        occurred_at_utc=ord_snap.updated_at_utc,
                        venue_extensions={"exchange": "UPSTOX", "source": "portfolio_stream_ws"},
                    )
                    fill_env = self._append_envelope_locked(
                        dedup_key=f"fill:{fid}",
                        payload=fill_snap,
                        coalesceable=False,
                        occurred_at=ord_snap.updated_at_utc,
                    )
                    emitted.append(fill_env)
        return tuple(emitted)

    def ingest_market_feed_dict(
        self,
        decoded: Mapping[str, Any],
    ) -> tuple[StreamEventEnvelope, ...]:
        """Project a decoded `FeedResponse` dict into coalesceable Ticker & OrderBook envelopes."""
        raw_feeds = decoded.get("feeds")
        if not isinstance(raw_feeds, Mapping):
            return ()
        current_ts = decoded.get("currentTs")
        emitted: list[StreamEventEnvelope] = []

        for raw_key, feed_val in raw_feeds.items():
            if not isinstance(feed_val, Mapping):
                continue
            try:
                canon = self._codec.to_canonical_symbol(str(raw_key))
            except ContractError:
                continue

            ltpc_map: Mapping[str, Any] = {}
            quote_rows: Sequence[Any] = ()

            if isinstance(feed_val.get("ltpc"), Mapping):
                ltpc_map = feed_val["ltpc"]
            if isinstance(feed_val.get("fullFeed"), Mapping):
                ff = feed_val["fullFeed"]
                if isinstance(ff.get("marketFF"), Mapping):
                    mff = ff["marketFF"]
                    if isinstance(mff.get("ltpc"), Mapping) and not ltpc_map:
                        ltpc_map = mff["ltpc"]
                    ml = mff.get("marketLevel")
                    if isinstance(ml, Mapping) and isinstance(ml.get("bidAskQuote"), list):
                        quote_rows = ml["bidAskQuote"]
                elif isinstance(ff.get("indexFF"), Mapping):
                    iff = ff["indexFF"]
                    if isinstance(iff.get("ltpc"), Mapping) and not ltpc_map:
                        ltpc_map = iff["ltpc"]
            elif isinstance(feed_val.get("firstLevelWithGreeks"), Mapping):
                flg = feed_val["firstLevelWithGreeks"]
                if isinstance(flg.get("ltpc"), Mapping) and not ltpc_map:
                    ltpc_map = flg["ltpc"]
                if isinstance(flg.get("firstDepth"), Mapping):
                    quote_rows = [flg["firstDepth"]]

            ltt_raw = ltpc_map.get("ltt") or current_ts
            obs_utc = (
                parse_upstox_timestamp_utc(ltt_raw)
                if ltt_raw not in (None, 0, "0")
                else datetime.now(UTC)
            )
            ltp_dec = _f64_to_decimal(ltpc_map.get("ltp"))

            agg_bids: dict[Decimal, Decimal] = {}
            agg_asks: dict[Decimal, Decimal] = {}
            for q in quote_rows:
                if not isinstance(q, Mapping):
                    continue
                bp = _f64_to_decimal(q.get("bidP"))
                bq = to_decimal(q.get("bidQ"), "0")
                ap = _f64_to_decimal(q.get("askP"))
                aq = to_decimal(q.get("askQ"), "0")
                if bp is not None and bq > Decimal("0"):
                    agg_bids[bp] = agg_bids.get(bp, Decimal("0")) + bq
                if ap is not None and aq > Decimal("0"):
                    agg_asks[ap] = agg_asks.get(ap, Decimal("0")) + aq
            bids = sorted(agg_bids.items(), key=lambda lv: lv[0], reverse=True)
            asks = sorted(agg_asks.items(), key=lambda lv: lv[0])
            if bids and asks and bids[0][0] >= asks[0][0]:
                bids = []
                asks = []

            if ltp_dec is None and not bids and not asks:
                continue

            tk = TickerSnapshot(
                route=self._route,
                symbol=canon,
                last_price=ltp_dec,
                bid_price=bids[0][0] if bids else None,
                ask_price=asks[0][0] if asks else None,
                bid_size=bids[0][1] if bids else None,
                ask_size=asks[0][1] if asks else None,
                observed_at_utc=obs_utc,
            )
            dedup_ts = str(ltt_raw or int(obs_utc.timestamp() * 1000))
            with self._lock:
                tk_seq = self._seq + 1
                emitted.append(
                    self._append_envelope_locked(
                        dedup_key=f"tk:{canon}:{dedup_ts}:{tk_seq}",
                        payload=tk,
                        coalesceable=True,
                        occurred_at=obs_utc,
                    )
                )
                if bids or asks:
                    ob_seq = self._seq + 1
                    ob = OrderBookSnapshot(
                        route=self._route,
                        symbol=canon,
                        bids=tuple(bids),
                        asks=tuple(asks),
                        observed_at_utc=obs_utc,
                    )
                    emitted.append(
                        self._append_envelope_locked(
                            dedup_key=f"ob:{canon}:{dedup_ts}:{ob_seq}",
                            payload=ob,
                            coalesceable=True,
                            occurred_at=obs_utc,
                        )
                    )
        return tuple(emitted)

    def ingest_market_feed_protobuf(self, packet: bytes) -> tuple[StreamEventEnvelope, ...]:
        """Decode an official Upstox Proto3 binary `FeedResponse` frame and emit L0 snapshots."""
        if not isinstance(packet, bytes | bytearray) or not packet:
            return ()
        decoded = decode_upstox_protobuf_feed_response(bytes(packet))
        return self.ingest_market_feed_dict(decoded)

    def poll_events(self, *, after_sequence: int = 0, limit: int = 256) -> EventPage:
        bounded = max(1, int(limit))
        with self._lock:
            candidates = [ev for ev in self._events if ev.sequence > after_sequence]
            page = tuple(candidates[:bounded])
            has_more = len(candidates) > bounded
            next_seq = page[-1].sequence if page else after_sequence
            return EventPage(
                stream_epoch=self._epoch,
                events=page,
                next_after_sequence=next_seq,
                has_more=has_more,
                recovery_required=self._recovery_required,
            )


class UpstoxAccountSessionAdapter(AccountSessionPort):
    """Thread-safe authenticated account session port verified via `GET /v2/user/profile`."""

    def __init__(self, feed: UpstoxRequestDataStock) -> None:
        self._feed = feed
        self._lock = threading.RLock()
        self._generation = 1
        self._verified_ok = False

    def bump_generation(self) -> int:
        with self._lock:
            self._generation += 1
            self._verified_ok = False
            return self._generation

    def session_generation(self) -> int:
        with self._lock:
            return self._generation

    def verify_once(self) -> bool:
        with self._lock:
            gen_before = self._generation
        if self._feed.is_closed or not self._feed.has_credentials():
            with self._lock:
                if self._generation == gen_before:
                    self._verified_ok = False
            return False
        try:
            raw = self._feed.get_profile().get_input_data()
            if not isinstance(raw, Mapping) or is_upstox_payload_error(raw):
                with self._lock:
                    if self._generation == gen_before:
                        self._verified_ok = False
                return False
            inner = raw.get("data") if isinstance(raw.get("data"), Mapping) else raw
            ok = (
                isinstance(inner, Mapping)
                and bool(str(inner.get("user_id") or "").strip())
                and inner.get("is_active") is not False
            )
            with self._lock:
                if self._generation == gen_before:
                    self._verified_ok = ok
                    return ok
                return False
        except Exception:
            with self._lock:
                if self._generation == gen_before:
                    self._verified_ok = False
            return False

    def is_ready(self) -> bool:
        if self._feed.is_closed or not self._feed.has_credentials():
            return False
        with self._lock:
            return self._verified_ok


class UpstoxMarketSessionAdapter(MarketSessionProviderPort):
    """Market session readiness port supporting both daily OAuth and long-lived Analytics tokens."""

    def __init__(
        self,
        feed: UpstoxRequestDataStock,
        stream: MarketStreamPort | None = None,
    ) -> None:
        self._feed = feed
        self._stream = stream

    def verify_exchange_open(self, exchange: str = "NSE") -> bool:
        if self._feed.is_closed or not self._feed.has_credentials():
            return False
        with contextlib.suppress(Exception):
            raw = self._feed.get_market_status(exchange).get_input_data()
            if isinstance(raw, Mapping) and not is_upstox_payload_error(raw):
                data_cand = raw.get("data")
                inner: Mapping[str, Any] = data_cand if isinstance(data_cand, Mapping) else raw
                status_str = str(inner.get("status") or "").strip().upper()
                return "OPEN" in status_str
        return False

    def is_market_ready(self) -> bool:
        if self._feed.is_closed:
            return False
        if self._stream is not None and self._stream.is_healthy:
            return True
        return self._feed.is_connected() and self._feed.has_credentials(for_write=False)


class UpstoxExecutionIdentityAssuranceAdapter(ExecutionIdentityAssurancePort):
    """Verifies configured environment (`live`/test/`paper`) and remote `user_id` (UCC)."""

    def __init__(
        self,
        feed: UpstoxRequestDataStock,
        account_id: str = "upstox-default",
        *,
        expected_user_id: str | None = None,
    ) -> None:
        self._feed = feed
        self._account_id = account_id
        self._explicit_expected_user_id = (
            expected_user_id.strip() if expected_user_id and expected_user_id.strip() else None
        )

    def verify_account_identity(self, expected_account_id: str, expected_environment: str) -> bool:
        if self._feed.is_closed or expected_account_id != self._account_id:
            return False
        try:
            norm_env = parse_upstox_environment(expected_environment)
        except Exception:
            return False
        env_info = self._feed.get_environment_info()
        if not env_info.get("verified") or env_info.get("environment") != norm_env:
            return False
        if not self._feed.has_credentials():
            return False
        try:
            raw = self._feed.get_profile().get_input_data()
            if not isinstance(raw, Mapping) or is_upstox_payload_error(raw):
                return False
            inner = raw.get("data") if isinstance(raw.get("data"), Mapping) else raw
            if not isinstance(inner, Mapping):
                return False
            remote_uid = str(inner.get("user_id") or "").strip()
            broker = str(inner.get("broker") or "UPSTOX").strip().upper()
            if not remote_uid or broker != "UPSTOX":
                return False
            expected_uid = self._explicit_expected_user_id or (self._feed.user_id or None)
            return expected_uid is None or remote_uid == expected_uid
        except Exception:
            return False


class UpstoxOrderPositionEvidenceAdapter(OrderPositionEvidencePort):
    """Verifies authoritative open-order (`/order/retrieve-all`) and position cuts."""

    def __init__(
        self,
        feed: UpstoxRequestDataStock,
        account_id: str = "upstox-default",
    ) -> None:
        self._feed = feed
        self._account_id = account_id

    def has_authoritative_cut(self, account_id: str) -> bool:
        if self._feed.is_closed or account_id != self._account_id:
            return False
        if not self._feed.has_credentials():
            return False
        try:
            ord_raw = self._feed.get_order_book().get_input_data()
            pos_raw = self._feed.get_positions().get_input_data()
            if is_upstox_payload_error(ord_raw) or is_upstox_payload_error(pos_raw):
                return False
            ord_list = ord_raw.get("data") if isinstance(ord_raw, Mapping) else ord_raw
            pos_list = pos_raw.get("data") if isinstance(pos_raw, Mapping) else pos_raw
            return isinstance(ord_list, list) and isinstance(pos_list, list)
        except Exception:
            return False


def create_upstox_symbol_codec() -> UpstoxSymbolCodec:
    return UpstoxSymbolCodec("STK")


def create_upstox_stream_port(route: str = "UPSTOX___STK", **kwargs: Any) -> UpstoxStreamAdapter:
    return UpstoxStreamAdapter(route=route, **kwargs)


def create_upstox_account_session_port(
    feed: UpstoxRequestDataStock,
) -> UpstoxAccountSessionAdapter:
    return UpstoxAccountSessionAdapter(feed)


def create_upstox_market_session_port(
    feed: UpstoxRequestDataStock,
    stream: MarketStreamPort | None = None,
) -> UpstoxMarketSessionAdapter:
    return UpstoxMarketSessionAdapter(feed, stream=stream)


def create_upstox_identity_assurance_port(
    feed: UpstoxRequestDataStock,
    account_id: str = "upstox-default",
    *,
    expected_user_id: str | None = None,
) -> UpstoxExecutionIdentityAssuranceAdapter:
    return UpstoxExecutionIdentityAssuranceAdapter(
        feed, account_id=account_id, expected_user_id=expected_user_id
    )


def create_upstox_order_position_evidence_port(
    feed: UpstoxRequestDataStock,
    account_id: str = "upstox-default",
) -> UpstoxOrderPositionEvidenceAdapter:
    return UpstoxOrderPositionEvidenceAdapter(feed, account_id=account_id)
