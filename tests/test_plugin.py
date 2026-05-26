from bt_api_base.plugins.protocol import PluginInfo
from bt_api_base.registry import ExchangeRegistry

from bt_api_upstox import __version__
from bt_api_upstox.exchange_data import UpstoxExchangeDataStock
from bt_api_upstox.gateway.adapter import UpstoxGatewayAdapter
from bt_api_upstox.plugin import register_plugin
from bt_api_upstox.runtime.feed import UpstoxRequestDataStock


class _RuntimeFactory:
    adapters: dict[str, type] = {}

    @classmethod
    def register_adapter(cls, exchange: str, adapter: type) -> None:
        cls.adapters[exchange] = adapter


def test_register_plugin_returns_plugin_info() -> None:
    _RuntimeFactory.adapters = {}
    ExchangeRegistry.clear()

    info = register_plugin(ExchangeRegistry, _RuntimeFactory)

    assert isinstance(info, PluginInfo)
    assert info.name == "bt_api_upstox"
    assert info.version == __version__
    assert info.core_requires == ">=0.15,<1.0"
    assert info.supported_exchanges == ("UPSTOX___STK",)
    assert info.supported_asset_types == ("STK",)
    assert _RuntimeFactory.adapters["UPSTOX"] is UpstoxGatewayAdapter
    assert ExchangeRegistry.get_feed_class("UPSTOX___STK") is UpstoxRequestDataStock
    assert ExchangeRegistry.get_exchange_data_class("UPSTOX___STK") is UpstoxExchangeDataStock
    assert ExchangeRegistry.get_balance_handler("UPSTOX___STK") is not None
    assert ExchangeRegistry.get_stream_class("UPSTOX___STK", "subscribe") is not None
