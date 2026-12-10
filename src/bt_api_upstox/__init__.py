"""Upstox API v2/v3 Indian Stock, F&O & Commodity L1 provider for `bt_api` (`bt_api_base` 1.x)."""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from bt_api_upstox.containers import (
        UpstoxAccountData,
        UpstoxBalanceData,
        UpstoxBarData,
        UpstoxOrderBookData,
        UpstoxOrderData,
        UpstoxPositionData,
        UpstoxSymbolData,
        UpstoxTickerData,
        UpstoxTradeData,
    )
    from bt_api_upstox.direct_write_provider import (
        UpstoxDirectWriteProvider,
        create_upstox_direct_write_provider,
    )
    from bt_api_upstox.errors import UpstoxErrorTranslator, classify_upstox_error
    from bt_api_upstox.exchange_data import UpstoxExchangeData, UpstoxExchangeDataStock
    from bt_api_upstox.feeds.stock import UpstoxRequestDataStock
    from bt_api_upstox.live_route_driver import (
        UpstoxLiveRouteDriver,
        create_upstox_live_route_driver,
    )
    from bt_api_upstox.manifest import build_manifest
    from bt_api_upstox.market_history_provider import (
        UpstoxMarketHistoryProvider,
        register_upstox_market_history_provider,
    )
    from bt_api_upstox.symbol_codec import UpstoxSymbolCodec, parse_upstox_symbol
    from bt_api_upstox.typed_ports import (
        UpstoxAccountSessionAdapter,
        UpstoxExecutionIdentityAssuranceAdapter,
        UpstoxMarketSessionAdapter,
        UpstoxOrderPositionEvidenceAdapter,
        UpstoxStreamAdapter,
        create_upstox_account_session_port,
        create_upstox_identity_assurance_port,
        create_upstox_market_session_port,
        create_upstox_order_position_evidence_port,
        create_upstox_stream_port,
        create_upstox_symbol_codec,
    )

__version__ = "1.0.0"

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "UpstoxAccountData": ("bt_api_upstox.containers", "UpstoxAccountData"),
    "UpstoxBalanceData": ("bt_api_upstox.containers", "UpstoxBalanceData"),
    "UpstoxBarData": ("bt_api_upstox.containers", "UpstoxBarData"),
    "UpstoxOrderBookData": ("bt_api_upstox.containers", "UpstoxOrderBookData"),
    "UpstoxOrderData": ("bt_api_upstox.containers", "UpstoxOrderData"),
    "UpstoxPositionData": ("bt_api_upstox.containers", "UpstoxPositionData"),
    "UpstoxSymbolData": ("bt_api_upstox.containers", "UpstoxSymbolData"),
    "UpstoxTickerData": ("bt_api_upstox.containers", "UpstoxTickerData"),
    "UpstoxTradeData": ("bt_api_upstox.containers", "UpstoxTradeData"),
    "UpstoxDirectWriteProvider": (
        "bt_api_upstox.direct_write_provider",
        "UpstoxDirectWriteProvider",
    ),
    "create_upstox_direct_write_provider": (
        "bt_api_upstox.direct_write_provider",
        "create_upstox_direct_write_provider",
    ),
    "UpstoxErrorTranslator": ("bt_api_upstox.errors", "UpstoxErrorTranslator"),
    "classify_upstox_error": ("bt_api_upstox.errors", "classify_upstox_error"),
    "UpstoxExchangeData": ("bt_api_upstox.exchange_data", "UpstoxExchangeData"),
    "UpstoxExchangeDataStock": ("bt_api_upstox.exchange_data", "UpstoxExchangeDataStock"),
    "UpstoxRequestDataStock": ("bt_api_upstox.feeds.stock", "UpstoxRequestDataStock"),
    "UpstoxLiveRouteDriver": ("bt_api_upstox.live_route_driver", "UpstoxLiveRouteDriver"),
    "create_upstox_live_route_driver": (
        "bt_api_upstox.live_route_driver",
        "create_upstox_live_route_driver",
    ),
    "build_manifest": ("bt_api_upstox.manifest", "build_manifest"),
    "UpstoxMarketHistoryProvider": (
        "bt_api_upstox.market_history_provider",
        "UpstoxMarketHistoryProvider",
    ),
    "register_upstox_market_history_provider": (
        "bt_api_upstox.market_history_provider",
        "register_upstox_market_history_provider",
    ),
    "UpstoxSymbolCodec": ("bt_api_upstox.symbol_codec", "UpstoxSymbolCodec"),
    "parse_upstox_symbol": ("bt_api_upstox.symbol_codec", "parse_upstox_symbol"),
    "UpstoxAccountSessionAdapter": ("bt_api_upstox.typed_ports", "UpstoxAccountSessionAdapter"),
    "UpstoxExecutionIdentityAssuranceAdapter": (
        "bt_api_upstox.typed_ports",
        "UpstoxExecutionIdentityAssuranceAdapter",
    ),
    "UpstoxMarketSessionAdapter": ("bt_api_upstox.typed_ports", "UpstoxMarketSessionAdapter"),
    "UpstoxOrderPositionEvidenceAdapter": (
        "bt_api_upstox.typed_ports",
        "UpstoxOrderPositionEvidenceAdapter",
    ),
    "UpstoxStreamAdapter": ("bt_api_upstox.typed_ports", "UpstoxStreamAdapter"),
    "create_upstox_account_session_port": (
        "bt_api_upstox.typed_ports",
        "create_upstox_account_session_port",
    ),
    "create_upstox_identity_assurance_port": (
        "bt_api_upstox.typed_ports",
        "create_upstox_identity_assurance_port",
    ),
    "create_upstox_market_session_port": (
        "bt_api_upstox.typed_ports",
        "create_upstox_market_session_port",
    ),
    "create_upstox_order_position_evidence_port": (
        "bt_api_upstox.typed_ports",
        "create_upstox_order_position_evidence_port",
    ),
    "create_upstox_stream_port": ("bt_api_upstox.typed_ports", "create_upstox_stream_port"),
    "create_upstox_symbol_codec": ("bt_api_upstox.typed_ports", "create_upstox_symbol_codec"),
}

__all__ = [
    "UpstoxAccountData",
    "UpstoxAccountSessionAdapter",
    "UpstoxBalanceData",
    "UpstoxBarData",
    "UpstoxDirectWriteProvider",
    "UpstoxErrorTranslator",
    "UpstoxExchangeData",
    "UpstoxExchangeDataStock",
    "UpstoxExecutionIdentityAssuranceAdapter",
    "UpstoxLiveRouteDriver",
    "UpstoxMarketHistoryProvider",
    "UpstoxMarketSessionAdapter",
    "UpstoxOrderBookData",
    "UpstoxOrderData",
    "UpstoxOrderPositionEvidenceAdapter",
    "UpstoxPositionData",
    "UpstoxRequestDataStock",
    "UpstoxStreamAdapter",
    "UpstoxSymbolCodec",
    "UpstoxSymbolData",
    "UpstoxTickerData",
    "UpstoxTradeData",
    "__version__",
    "build_manifest",
    "classify_upstox_error",
    "create_upstox_account_session_port",
    "create_upstox_direct_write_provider",
    "create_upstox_identity_assurance_port",
    "create_upstox_live_route_driver",
    "create_upstox_market_session_port",
    "create_upstox_order_position_evidence_port",
    "create_upstox_stream_port",
    "create_upstox_symbol_codec",
    "parse_upstox_symbol",
    "register_upstox_market_history_provider",
]


def __getattr__(name: str) -> Any:
    target = _LAZY_EXPORTS.get(name)
    if target is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    mod_name, attr_name = target
    mod = importlib.import_module(mod_name)
    val = getattr(mod, attr_name)
    globals()[name] = val
    return val


def __dir__() -> list[str]:
    return sorted(set(globals().keys()) | set(__all__))
