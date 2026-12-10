"""Project Upstox BOD Instrument JSON / CSV (`assets.upstox.com`) into L0 `InstrumentSpec`s.

Official Upstox BOD Instruments schema (`https://upstox.com/developer/api-documentation/instruments/`):
- `segment`: `NSE_EQ`, `BSE_EQ`, `NSE_FO`, `BSE_FO`, `MCX_FO`, `NCD_FO`, `BCD_FO`, `NSE_COM`,
  `NSE_INDEX`, `BSE_INDEX`
- `instrument_key`: Pipe-delimited `<SEGMENT>|<ISIN_OR_TOKEN>` (e.g. `NSE_EQ|INE002A01018`)
- `name`: Full company / underlying name
- `trading_symbol` (JSON) / `tradingsymbol` (CSV): Human symbol (e.g. `RELIANCE`, `NIFTY26DECFUT`)
- `exchange`: `NSE`, `BSE`, `MCX`
- `isin`: ISIN for equities
- `instrument_type`: `EQ`, `FUT`, `CE`, `PE`, `INDEX`, etc.
- `lot_size`: Minimum order lot size (`1` for equities, contract lot size for F&O/MCX)
- `freeze_quantity`: Exchange single-order freeze limit (e.g. `1800` for NIFTY, `100000.0`)
- `exchange_token`: Numeric exchange token
- `tick_size`: Note that Upstox BOD **JSON** files encode `tick_size` in **paisa** (e.g. `5.0` for
  INR `0.05` on `NSE_EQ`/`NSE_FO`, `100.0` for INR `1.00` on `MCX_FO`), whereas BOD **CSV** files
  commonly encode `tick_size` in **INR** (`0.05`). `_normalize_upstox_tick_size` handles both
  formats deterministically via `tick_in_paisa`.
"""

from __future__ import annotations

import csv
import gzip
import io
import json
from collections.abc import Iterable, Mapping
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, Literal

from bt_api_base.contracts.errors import ContractError
from bt_api_base.contracts.models import InstrumentId, InstrumentSpec

from bt_api_upstox.auth import UPSTOX_IST_TZ
from bt_api_upstox.normalization import to_decimal
from bt_api_upstox.symbol_codec import (
    UPSTOX_EXCHANGE_BY_SEGMENT,
    is_commodity_lot_segment,
    parse_upstox_symbol,
)

__all__ = [
    "UPSTOX_MAX_DECOMPRESSED_INSTRUMENTS_BYTES",
    "decompress_upstox_instruments_bytes",
    "parse_upstox_instruments_csv",
    "parse_upstox_instruments_json",
    "project_single_upstox_instrument_row",
    "project_upstox_instrument_rules",
]

UPSTOX_MAX_DECOMPRESSED_INSTRUMENTS_BYTES = 128 * 1024 * 1024


def decompress_upstox_instruments_bytes(
    raw_bytes: bytes,
    *,
    max_decompressed_bytes: int = UPSTOX_MAX_DECOMPRESSED_INSTRUMENTS_BYTES,
) -> str:
    """Bounded decompression of `.gz` (magic `1f 8b`) or plain UTF-8 BOD instrument payloads."""
    if isinstance(max_decompressed_bytes, bool) or max_decompressed_bytes <= 0:
        raise ContractError("[UPSTOX] max_decompressed_bytes must be a positive integer")
    if len(raw_bytes) >= 2 and raw_bytes[:2] == b"\x1f\x8b":
        try:
            with gzip.GzipFile(fileobj=io.BytesIO(raw_bytes)) as gz:
                chunk = gz.read(max_decompressed_bytes + 1)
        except (OSError, EOFError) as exc:
            raise ContractError(f"[UPSTOX] Corrupted gzip BOD instruments payload: {exc}") from exc
        if len(chunk) > max_decompressed_bytes:
            raise ContractError(
                f"[UPSTOX] Decompressed BOD instruments payload exceeds "
                f"{max_decompressed_bytes} bytes limit"
            )
        return chunk.decode("utf-8")
    if len(raw_bytes) > max_decompressed_bytes:
        raise ContractError(
            f"[UPSTOX] BOD instruments payload exceeds {max_decompressed_bytes} bytes limit"
        )
    return raw_bytes.decode("utf-8")


def _normalize_upstox_tick_size(
    raw_tick: Any,
    *,
    segment: str,
    tick_in_paisa: bool | None = None,
) -> Decimal:
    """Normalize Upstox BOD `tick_size` into INR `Decimal` (`> 0`)."""
    dec = to_decimal(raw_tick, "0.05")
    if dec <= Decimal("0"):
        return Decimal("0.05")
    if tick_in_paisa is True:
        scaled = dec / Decimal("100")
        return scaled if scaled > Decimal("0") else Decimal("0.05")
    if tick_in_paisa is False:
        return dec
    # Auto-detect when source format wasn't flagged: NSE/BSE/NFO/BFO/CDS equities & F&O never have
    # INR >= 1.0 tick sizes (paisa JSON encodes 0.05 INR as 5.0 and 0.01 INR as 1.0)
    if segment in {"NSE_EQ", "BSE_EQ", "NSE_FO", "BSE_FO", "NCD_FO", "BCD_FO"} and dec >= Decimal(
        "1"
    ):
        scaled = dec / Decimal("100")
        return scaled if scaled > Decimal("0") else Decimal("0.05")
    if segment in {"MCX_FO", "NSE_COM"} and dec >= Decimal("100"):
        scaled = dec / Decimal("100")
        return scaled if scaled > Decimal("0") else Decimal("1.00")
    return dec


def _normalize_expiry_str(raw_expiry: Any) -> str | None:
    if raw_expiry is None or isinstance(raw_expiry, bool):
        return None
    if isinstance(raw_expiry, int | float) and raw_expiry > 0:
        val = float(raw_expiry)
        if val >= 100_000_000_000:
            val /= 1000.0
        return datetime.fromtimestamp(val, tz=UTC).astimezone(UPSTOX_IST_TZ).strftime("%Y-%m-%d")
    text = str(raw_expiry).strip()
    if not text or text in {"0", "NA"}:
        return None
    if text.isdigit():
        num = int(text)
        if num >= 100_000_000_000:
            return (
                datetime.fromtimestamp(num / 1000.0, tz=UTC)
                .astimezone(UPSTOX_IST_TZ)
                .strftime("%Y-%m-%d")
            )
    return text.split("T", 1)[0].split(" ", 1)[0]


def project_single_upstox_instrument_row(
    row: Mapping[str, Any],
    *,
    market_type: str = "STK",
    tick_in_paisa: bool | None = None,
) -> InstrumentSpec | None:
    """Project one Upstox BOD JSON/CSV row into an `InstrumentSpec`, or `None` if unmapped."""
    raw_ikey = str(
        row.get("instrument_key") or row.get("instrument_token") or row.get("symbol") or ""
    ).strip()
    if not raw_ikey:
        seg_hint = str(row.get("segment") or row.get("exchange") or "").strip()
        tok_hint = str(row.get("isin") or row.get("exchange_token") or "").strip()
        if seg_hint and tok_hint:
            raw_ikey = f"{seg_hint}|{tok_hint}"
    if not raw_ikey or "|" not in raw_ikey:
        return None

    try:
        seg, ident = parse_upstox_symbol(raw_ikey)
    except Exception:
        return None

    canon = f"{seg}|{ident}"
    lot_dec = to_decimal(row.get("lot_size", row.get("lotSize", "1")), "1")
    if lot_dec <= Decimal("0"):
        lot_dec = Decimal("1")

    # Detect JSON vs CSV heuristic if `tick_in_paisa` not explicitly supplied:
    # Upstox BOD JSON uses `trading_symbol` + numeric `tick_size` in paisa; CSV uses `tradingsymbol`
    inferred_paisa = tick_in_paisa
    if (
        inferred_paisa is None
        and "trading_symbol" in row
        and isinstance(row.get("tick_size"), int | float)
    ):
        inferred_paisa = True
    tick_dec = _normalize_upstox_tick_size(
        row.get("tick_size", row.get("tickSize", "0.05")),
        segment=seg,
        tick_in_paisa=inferred_paisa,
    )

    max_qty: Decimal | None = None
    raw_freeze = row.get("freeze_quantity", row.get("freezeQuantity"))
    if raw_freeze not in (None, "", 0, "0", 0.0):
        freeze_dec = to_decimal(raw_freeze, "0")
        if freeze_dec > Decimal("0"):
            max_qty = freeze_dec

    mult_dec = to_decimal(row.get("qty_multiplier", row.get("multiplier", "1")), "1")
    if mult_dec <= Decimal("0"):
        mult_dec = Decimal("1")

    inst_type = str(row.get("instrument_type") or "").strip().upper()
    opt_right: Literal["C", "P"] | None = None
    if inst_type in {"CE", "CALL", "C"}:
        opt_right = "C"
    elif inst_type in {"PE", "PUT", "P"}:
        opt_right = "P"

    strike_dec: Decimal | None = None
    raw_strike = row.get("strike_price", row.get("strike"))
    if opt_right is not None and raw_strike not in (None, "", 0, "0", 0.0):
        cand_strike = to_decimal(raw_strike, "0")
        if cand_strike > Decimal("0"):
            strike_dec = cand_strike

    expiry_val = _normalize_expiry_str(row.get("expiry"))
    trading_sym = str(
        row.get("trading_symbol") or row.get("tradingsymbol") or row.get("short_name") or ""
    ).strip()

    raw_ex_tok = str(row.get("exchange_token") or "").strip()
    if raw_ex_tok.endswith(".0") and raw_ex_tok[:-2].isdigit():
        raw_ex_tok = raw_ex_tok[:-2]
    conid = int(raw_ex_tok) if raw_ex_tok.isdigit() else (int(ident) if ident.isdigit() else None)

    is_comm = is_commodity_lot_segment(canon)
    native_unit: Literal["lots", "shares"] = "lots" if is_comm else "shares"
    eff_min_qty = Decimal("1") if is_comm else lot_dec
    eff_lot_size = Decimal("1") if is_comm else lot_dec

    inst_id = InstrumentId(
        venue="UPSTOX",
        market_type=market_type.strip().upper() or "STK",
        canonical_symbol=canon,
        native_symbol=canon,
        base_ccy=trading_sym or None,
        quote_ccy="INR",
        settle_ccy="INR",
        exchange_code=UPSTOX_EXCHANGE_BY_SEGMENT[seg],
        conid=conid,
        expiry=expiry_val,
        option_right=opt_right,
        strike=strike_dec,
    )
    return InstrumentSpec(
        instrument_id=inst_id,
        native_quantity_unit=native_unit,
        tick_size=tick_dec,
        lot_size=eff_lot_size,
        min_qty=eff_min_qty,
        max_qty=max_qty,
        contract_multiplier=mult_dec if not is_comm else (lot_dec * mult_dec),
    )


def parse_upstox_instruments_json(
    payload: str | bytes | Iterable[Mapping[str, Any]],
    *,
    market_type: str = "STK",
    target_instrument_key: str | None = None,
    target_segment: str | None = None,
    max_rows: int = 250_000,
) -> tuple[InstrumentSpec, ...]:
    """Parse Upstox BOD `complete.json[.gz]` / `NSE.json[.gz]` into `InstrumentSpec`s."""
    if isinstance(payload, bytes):
        text = decompress_upstox_instruments_bytes(payload)
        parsed = json.loads(text)
    elif isinstance(payload, str):
        parsed = json.loads(payload)
    else:
        parsed = payload

    rows: Iterable[Any]
    if isinstance(parsed, Mapping):
        rows = parsed.get("data", [parsed]) if isinstance(parsed.get("data"), list) else [parsed]
    elif isinstance(parsed, Iterable):
        rows = parsed
    else:
        return ()

    want_key = None
    if target_instrument_key:
        seg, ident = parse_upstox_symbol(target_instrument_key)
        want_key = f"{seg}|{ident}"
    want_seg = target_segment.strip().upper() if target_segment else None

    specs: list[InstrumentSpec] = []
    for idx, item in enumerate(rows):
        if idx >= max_rows:
            break
        if not isinstance(item, Mapping):
            continue
        spec = project_single_upstox_instrument_row(
            item, market_type=market_type, tick_in_paisa=True
        )
        if spec is None:
            continue
        if want_key is not None and spec.instrument_id.canonical_symbol != want_key:
            continue
        if want_seg is not None and not spec.instrument_id.canonical_symbol.startswith(
            f"{want_seg}|"
        ):
            continue
        specs.append(spec)
    return tuple(specs)


def parse_upstox_instruments_csv(
    csv_text: str,
    *,
    market_type: str = "STK",
    target_instrument_key: str | None = None,
    target_segment: str | None = None,
    max_rows: int = 250_000,
) -> tuple[InstrumentSpec, ...]:
    """Parse Upstox BOD `complete.csv[.gz]` into `InstrumentSpec`s."""
    if not csv_text or not csv_text.strip():
        return ()
    want_key = None
    if target_instrument_key:
        seg, ident = parse_upstox_symbol(target_instrument_key)
        want_key = f"{seg}|{ident}"
    want_seg = target_segment.strip().upper() if target_segment else None

    reader = csv.DictReader(io.StringIO(csv_text.lstrip("\ufeff")))
    specs: list[InstrumentSpec] = []
    for idx, raw_row in enumerate(reader):
        if idx >= max_rows:
            break
        cleaned = {str(k or "").strip(): v for k, v in raw_row.items()}
        spec = project_single_upstox_instrument_row(
            cleaned, market_type=market_type, tick_in_paisa=False
        )
        if spec is None:
            continue
        if want_key is not None and spec.instrument_id.canonical_symbol != want_key:
            continue
        if want_seg is not None and not spec.instrument_id.canonical_symbol.startswith(
            f"{want_seg}|"
        ):
            continue
        specs.append(spec)
    return tuple(specs)


def project_upstox_instrument_rules(
    payload: Any,
    *,
    market_type: str = "STK",
) -> tuple[InstrumentSpec, ...]:
    """Generic mapper bound to `RouteDescriptor.instrument_rules_mapper_ref`."""
    if isinstance(payload, bytes):
        text = decompress_upstox_instruments_bytes(payload)
        return project_upstox_instrument_rules(text, market_type=market_type)
    if isinstance(payload, str):
        stripped = payload.lstrip()
        if stripped.startswith(("[", "{")):
            return parse_upstox_instruments_json(stripped, market_type=market_type)
        return parse_upstox_instruments_csv(payload, market_type=market_type)
    if isinstance(payload, Mapping):
        if isinstance(payload.get("data"), list):
            return tuple(
                sp
                for item in payload["data"]
                if isinstance(item, Mapping)
                and (sp := project_single_upstox_instrument_row(item, market_type=market_type))
                is not None
            )
        single = project_single_upstox_instrument_row(payload, market_type=market_type)
        return (single,) if single is not None else ()
    if isinstance(payload, Iterable):
        return tuple(
            sp
            for item in payload
            if isinstance(item, Mapping)
            and (sp := project_single_upstox_instrument_row(item, market_type=market_type))
            is not None
        )
    return ()
