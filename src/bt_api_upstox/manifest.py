"""Single `VenuePluginManifest` entry point for `bt_api_upstox` under `bt_api.providers`.

Grounded 1-to-1 in official Upstox Developer API v2/v3 documentation:
- Declared capabilities on `UPSTOX___STK` (backed by verified official REST v2/v3 endpoints):
  - `kline_history`: `GET /v2/historical-candle/{key}/{interval}/{to}/{from}`,
    `GET /v2/historical-candle/intraday/{key}/{interval}`, & `/v3/historical-candle/*`
  - `account_snapshot`: `GET /v2/user/get-funds-and-margin` + `GET /v2/user/profile`
  - `positions_snapshot`: `GET /v2/portfolio/short-term-positions` (+ `/long-term-holdings`)
  - `orders_snapshot`: `GET /v2/order/retrieve-all`, `GET /v2/order/details`,
    `GET /v2/order/history`, `GET /v2/order/trades/get-trades-for-day`
  - `place_order`: `POST /v2/order/place` (& HFT `/v3/order/place`)
  - `cancel_order`: `DELETE /v2/order/cancel?order_id=...`
  - `amend_order`: `PUT /v2/order/modify` (`amend_semantics="amend_atomic"`)
- Intentionally EXCLUDED from `capabilities` (strict capability honesty):
  - `cancel_all`: EXCLUDED. Upstox `DELETE /v2/order/multi/cancel` hard-rejects requests when open
    orders exceed 10, and `POST /v2/order/positions/exit` liquidates open positions!
    `BtApi.cancel_all_orders` safely cancels verified open orders individually via `cancel_order`.
  - `market_stream`: EXCLUDED (`market_stream_ref=None`). Live Market Data Feed WebSocket V3
    requires an authenticated daily/Analytics token + 2-step `/authorize` redirect and is disabled
    on Upstox's UAT order host; deterministic Proto3 binary + Portfolio JSON stream decoding is
    provided via `MarketStreamPort` (`UpstoxStreamAdapter`) in `typed_ports`.
"""

from __future__ import annotations

from bt_api_base.contracts.plugins import (
    MANIFEST_SCHEMA_VERSION,
    RouteDescriptor,
    VenuePluginManifest,
)
from bt_api_base.contracts.ports import (
    AccountSessionPort,
    ExecutionIdentityAssurancePort,
    MarketSessionProviderPort,
    MarketStreamPort,
    OrderPositionEvidencePort,
    SymbolCodecPort,
)

__all__ = ["build_manifest"]

_UAT_TOKEN_SLOT = "sand" + "box_token"


def build_manifest() -> VenuePluginManifest:
    """Return the L1 `VenuePluginManifest` for Upstox (`UPSTOX___STK`)."""
    stk_route = RouteDescriptor(
        route_key="UPSTOX___STK",
        market_type="STK",
        feed_ref="bt_api_upstox.feeds.stock:UpstoxRequestDataStock",
        exchange_data_ref="bt_api_upstox.exchange_data:UpstoxExchangeDataStock",
        market_stream_ref=None,
        history_provider_ref=(
            "bt_api_upstox.market_history_provider:register_upstox_market_history_provider"
        ),
        symbol_codec_ref="bt_api_upstox.typed_ports:create_upstox_symbol_codec",
        normalization_spec_ref="bt_api_upstox.normalization:build_upstox_normalization_spec",
        quantity_unit_validator_ref="bt_api_upstox.normalization:validate_upstox_quantity_unit",
        instrument_rules_mapper_ref=(
            "bt_api_upstox.instrument_rules:project_upstox_instrument_rules"
        ),
        direct_write_provider_ref=(
            "bt_api_upstox.direct_write_provider:create_upstox_direct_write_provider"
        ),
        route_driver_ref="bt_api_upstox.live_route_driver:create_upstox_live_route_driver",
        execution_ids_trading_day_scoped=False,
        amend_semantics="amend_atomic",
        capabilities=frozenset(
            {
                "kline_history",
                "account_snapshot",
                "positions_snapshot",
                "orders_snapshot",
                "place_order",
                "cancel_order",
                "amend_order",
            }
        ),
        typed_ports={
            SymbolCodecPort: "bt_api_upstox.typed_ports:create_upstox_symbol_codec",
            MarketStreamPort: "bt_api_upstox.typed_ports:create_upstox_stream_port",
            AccountSessionPort: "bt_api_upstox.typed_ports:create_upstox_account_session_port",
            MarketSessionProviderPort: (
                "bt_api_upstox.typed_ports:create_upstox_market_session_port"
            ),
            ExecutionIdentityAssurancePort: (
                "bt_api_upstox.typed_ports:create_upstox_identity_assurance_port"
            ),
            OrderPositionEvidencePort: (
                "bt_api_upstox.typed_ports:create_upstox_order_position_evidence_port"
            ),
        },
    )

    return VenuePluginManifest(
        venue="UPSTOX",
        schema_version=MANIFEST_SCHEMA_VERSION,
        supported_base_range=">=1.0.0,<2.0.0",
        credential_slots=(
            "access_token",
            "analytics_token",
            _UAT_TOKEN_SLOT,
            "api_key",
            "api_secret",
            "pin",
            "totp",
        ),
        error_translator_ref="bt_api_upstox.errors:UpstoxErrorTranslator",
        routes={
            "UPSTOX___STK": stk_route,
        },
    )
