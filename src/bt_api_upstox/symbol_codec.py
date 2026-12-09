"""Two-key `(UPSTOX, STK)` lossless symbol codec & v1->v2 `instrument_key` normalization.

CRITICAL UPSTOX v1 -> v2 INSTRUMENT KEY INVARIANTS
(`https://upstox.com/developer/api-documentation/instruments/`):
1. Legacy Upstox v1 passed separate `exchange` (`NSE_EQ`, `NFO`, etc.) and human `symbol`
   (`RELIANCE`, `SBIN`). Upstox v2 replaces this across ALL APIs with a single pipe-delimited
   `instrument_key` (`<SEGMENT>|<IDENTIFIER>`):
   - Equities (`NSE_EQ`, `BSE_EQ`): `<SEGMENT>|<ISIN>` (e.g. `NSE_EQ|INE002A01018` RELIANCE,
     `NSE_EQ|INE848E01016` NHPC, `NSE_EQ|INE669E01016` IDEA, `NSE_EQ|INE062A01020` SBIN)
   - Derivatives & Commodities (`NSE_FO`, `BSE_FO`, `MCX_FO`, `NCD_FO`, `BCD_FO`, `NSE_COM`):
     `<SEGMENT>|<EXCHANGE_TOKEN>` (e.g. `NSE_FO|43919`, `NSE_FO|62864`, `MCX_FO|432110`)
   - Indices (`NSE_INDEX`, `BSE_INDEX`): `<SEGMENT>|<INDEX_NAME>` preserving official mixed-case
     names (e.g. `NSE_INDEX|Nifty 50`, `NSE_INDEX|Nifty Bank`, `BSE_INDEX|SENSEX`).
2. **Market Quote Colon-Key Quirk**:
   Upstox `GET /v2/market-quote/{quotes,ltp,ohlc}` accepts `instrument_key=NSE_EQ|INE848E01016`
   (pipe `|`), yet keys the returned `data` object by `<SEGMENT>:<TRADING_SYMBOL>` (colon `:`,
   e.g. `"NSE_EQ:NHPC"`) while placing `"instrument_token": "NSE_EQ|INE848E01016"` inside the
   value dict! Bare `<SEGMENT>:<TRADING_SYMBOL>` without ISIN/token cannot be sent to Order APIs,
   so `parse_upstox_symbol` strictly enforces pipe-delimited `<SEGMENT>|<IDENTIFIER>` (and only
   resolves bare trading symbols when an explicit `catalog` is passed to `to_instrument_id`).
3. Legacy v1 exchange shorthand prefixes (`NFO|43919` -> `NSE_FO|43919`, `BFO|...` -> `BSE_FO|...`,
   `CDS|...` -> `NCD_FO|...`, `BCD|...` -> `BCD_FO|...`, `MCX|...` -> `MCX_FO|...`) are normalized
   deterministically to official v2 segments.
"""

from __future__ import annotations

import re
from collections.abc import Sequence
from decimal import Decimal

from bt_api_base.contracts.errors import AmbiguousInstrumentError, ContractError
from bt_api_base.contracts.models import InstrumentId, InstrumentSpec
from bt_api_base.contracts.ports import SymbolCodecPort

__all__ = [
    "UPSTOX_COMMODITY_LOT_SEGMENTS",
    "UPSTOX_EXCHANGE_BY_SEGMENT",
    "UPSTOX_SEGMENTS",
    "UpstoxSymbolCodec",
    "build_default_upstox_specs",
    "is_commodity_lot_segment",
    "parse_upstox_symbol",
]

UPSTOX_EXCHANGE_BY_SEGMENT: dict[str, str] = {
    "NSE_EQ": "NSE",
    "BSE_EQ": "BSE",
    "NSE_FO": "NFO",
    "BSE_FO": "BFO",
    "MCX_FO": "MCX",
    "NCD_FO": "CDS",
    "BCD_FO": "BCD",
    "NSE_COM": "NSCOM",
    "NSE_INDEX": "NSE",
    "BSE_INDEX": "BSE",
}

UPSTOX_SEGMENTS: frozenset[str] = frozenset(UPSTOX_EXCHANGE_BY_SEGMENT.keys())

# Per official Place Order v2/v3 docs: "For commodity - number of lots is accepted.
# For other Futures & Options and equities - number of units is accepted."
UPSTOX_COMMODITY_LOT_SEGMENTS: frozenset[str] = frozenset({"MCX_FO", "NSE_COM"})

# Legacy v1 exchange codes normalized to official v2 segment prefixes when pipe `|` is present
_V1_SEGMENT_ALIASES: dict[str, str] = {
    "NSE": "NSE_EQ",
    "BSE": "BSE_EQ",
    "NFO": "NSE_FO",
    "BFO": "BSE_FO",
    "MCX": "MCX_FO",
    "CDS": "NCD_FO",
    "NCD": "NCD_FO",
    "BCD": "BCD_FO",
    "NSCOM": "NSE_COM",
}

# Canonical casing for well-known Upstox Index keys so case-insensitive lookups stay lossless
_CANONICAL_INDEX_NAMES: dict[str, str] = {
    "NIFTY 50": "Nifty 50",
    "NIFTY BANK": "Nifty Bank",
    "NIFTY FIN SERVICE": "Nifty Fin Service",
    "INDIA VIX": "India VIX",
    "SENSEX": "SENSEX",
    "BANKEX": "BANKEX",
}

_IDENTIFIER_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9 _.-]{0,63}$")


def is_commodity_lot_segment(symbol_or_segment: str) -> bool:
    """Return True if the Upstox segment accepts commodity lot counts on `place_order`."""
    seg = symbol_or_segment.split("|", 1)[0].strip().upper()
    return seg in UPSTOX_COMMODITY_LOT_SEGMENTS


def parse_upstox_symbol(symbol: str) -> tuple[str, str]:
    """Parse `<SEGMENT>|<IDENTIFIER>` into validated `(segment, identifier)`."""
    raw = str(symbol or "").strip()
    if not raw or "|" not in raw:
        raise AmbiguousInstrumentError("UPSTOX", str(symbol), candidates=0)

    left, right = raw.split("|", 1)
    seg_raw = left.strip().upper()
    seg = _V1_SEGMENT_ALIASES.get(seg_raw, seg_raw)
    ident_raw = right.strip()

    if seg not in UPSTOX_SEGMENTS:
        raise ContractError(
            f"[UPSTOX] Unsupported segment {left!r} in instrument_key {symbol!r}; "
            f"expected one of {sorted(UPSTOX_SEGMENTS)}"
        )
    if not ident_raw or "|" in ident_raw or not _IDENTIFIER_RE.fullmatch(ident_raw):
        raise ContractError(
            f"[UPSTOX] Invalid instrument identifier {right!r} in instrument_key {symbol!r}"
        )

    if seg in {"NSE_INDEX", "BSE_INDEX"}:
        ident = _CANONICAL_INDEX_NAMES.get(ident_raw.upper(), ident_raw)
    else:
        ident = ident_raw.upper()
    return seg, ident


class UpstoxSymbolCodec(SymbolCodecPort):
    """Lossless `(UPSTOX, STK)` symbol encoder/decoder implementing `SymbolCodecPort`."""

    def __init__(self, market_type: str = "STK") -> None:
        self.venue = "UPSTOX"
        self.market_type = market_type.strip().upper() or "STK"

    def to_canonical_symbol(self, native_symbol: str) -> str:
        seg, ident = parse_upstox_symbol(native_symbol)
        return f"{seg}|{ident}"

    def to_native_symbol(self, canonical_symbol: str) -> str:
        seg, ident = parse_upstox_symbol(canonical_symbol)
        return f"{seg}|{ident}"

    def to_instrument_id(
        self,
        symbol: str,
        *,
        catalog: Sequence[InstrumentSpec] | None = None,
    ) -> InstrumentId:
        raw = str(symbol or "").strip()
        if "|" not in raw and catalog:
            # Allow disambiguating legacy v1 bare symbol / colon symbol via explicit BOD catalog
            norm_target = raw.upper()
            matches: list[InstrumentSpec] = []
            for spec in catalog:
                iid = spec.instrument_id
                if iid.canonical_symbol.upper() == norm_target:
                    matches = [spec]
                    break
                if ":" in norm_target:
                    want_seg, want_tsym = norm_target.split(":", 1)
                    resolved_seg = _V1_SEGMENT_ALIASES.get(want_seg.strip(), want_seg.strip())
                    if (
                        iid.canonical_symbol.startswith(f"{resolved_seg}|")
                        and (iid.base_ccy or "").upper() == want_tsym.strip()
                    ):
                        matches.append(spec)
                elif (iid.base_ccy or "").upper() == norm_target:
                    matches.append(spec)
            if len(matches) == 1:
                return matches[0].instrument_id
            raise AmbiguousInstrumentError("UPSTOX", raw, candidates=len(matches))

        canon = self.to_canonical_symbol(raw)
        if catalog:
            for spec in catalog:
                if spec.instrument_id.canonical_symbol == canon:
                    return spec.instrument_id

        seg, ident = parse_upstox_symbol(canon)
        exch_code = UPSTOX_EXCHANGE_BY_SEGMENT[seg]
        conid = int(ident) if ident.isdigit() else None
        return InstrumentId(
            venue=self.venue,
            market_type=self.market_type,
            canonical_symbol=canon,
            native_symbol=canon,
            quote_ccy="INR",
            settle_ccy="INR",
            exchange_code=exch_code,
            conid=conid,
        )


def build_default_upstox_specs(market_type: str = "STK") -> dict[str, InstrumentSpec]:
    """Return baseline verified NSE/BSE/F&O/MCX/Index `InstrumentSpec`s from Upstox v2 docs."""
    codec = UpstoxSymbolCodec(market_type)
    # (instrument_key, trading_symbol, tick_size, lot_size, native_unit, multiplier)
    defaults: tuple[tuple[str, str, str, str, str, str], ...] = (
        ("NSE_EQ|INE002A01018", "RELIANCE", "0.05", "1", "shares", "1"),
        ("NSE_EQ|INE040A01034", "HDFCBANK", "0.05", "1", "shares", "1"),
        ("NSE_EQ|INE467B01029", "TCS", "0.05", "1", "shares", "1"),
        ("NSE_EQ|INE062A01020", "SBIN", "0.05", "1", "shares", "1"),
        ("NSE_EQ|INE848E01016", "NHPC", "0.01", "1", "shares", "1"),
        ("NSE_EQ|INE669E01016", "IDEA", "0.01", "1", "shares", "1"),
        ("BSE_EQ|INE002A01018", "RELIANCE", "0.05", "1", "shares", "1"),
        ("NSE_FO|43919", "NIFTY26DECFUT", "0.05", "25", "shares", "1"),
        ("NSE_FO|62864", "BANKNIFTY26DECFUT", "0.05", "15", "shares", "1"),
        ("MCX_FO|432110", "GOLDM26DECFUT", "1.00", "1", "lots", "100"),
        ("NSE_INDEX|Nifty 50", "Nifty 50", "0.05", "1", "shares", "1"),
        ("NSE_INDEX|Nifty Bank", "Nifty Bank", "0.05", "1", "shares", "1"),
    )
    out: dict[str, InstrumentSpec] = {}
    for ikey, tsym, tick, lot, unit, mult in defaults:
        base_id = codec.to_instrument_id(ikey)
        enriched_id = InstrumentId(
            venue=base_id.venue,
            market_type=base_id.market_type,
            canonical_symbol=base_id.canonical_symbol,
            native_symbol=base_id.native_symbol,
            base_ccy=tsym,
            quote_ccy="INR",
            settle_ccy="INR",
            exchange_code=base_id.exchange_code,
            conid=base_id.conid,
        )
        lot_dec = Decimal(lot)
        out[ikey] = InstrumentSpec(
            instrument_id=enriched_id,
            native_quantity_unit=unit,  # type: ignore[arg-type]
            tick_size=Decimal(tick),
            lot_size=lot_dec,
            min_qty=lot_dec,
            contract_multiplier=Decimal(mult),
        )
    return out
