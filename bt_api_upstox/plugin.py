from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from bt_api_base.gateway.registrar import GatewayRuntimeRegistrar
    from bt_api_base.registry import ExchangeRegistry

from bt_api_base.plugins.protocol import PluginInfo

from bt_api_upstox import __version__
from bt_api_upstox.gateway.adapter import UpstoxGatewayAdapter
from bt_api_upstox.registry_registration import register_upstox


def register_plugin(
    registry: type[ExchangeRegistry], runtime_factory: type[GatewayRuntimeRegistrar]
) -> PluginInfo:
    register_upstox(registry)
    runtime_factory.register_adapter("UPSTOX", UpstoxGatewayAdapter)

    return PluginInfo(
        name="bt_api_upstox",
        version=__version__,
        core_requires=">=0.15,<1.0",
        supported_exchanges=("UPSTOX___STK",),
        supported_asset_types=("STK",),
    )
