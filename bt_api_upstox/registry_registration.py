from __future__ import annotations

from bt_api_base.balance_utils import simple_balance_handler
from bt_api_base.registry import ExchangeRegistry

from bt_api_upstox.exchange_data import UpstoxExchangeDataStock
from bt_api_upstox.runtime.feed import UpstoxRequestDataStock


def _upstox_subscribe_handler(data_queue, exchange_params, topics, bt_api):
    kwargs = dict(exchange_params.items()) if hasattr(exchange_params, "items") else dict(exchange_params or {})
    feed = UpstoxRequestDataStock(data_queue, **kwargs)
    for topic in topics:
        topic_name = str(topic.get("topic") or "").strip().lower()
        symbol = str(topic.get("symbol") or "").strip().upper()
        if topic_name in {"ticker", "market_data"} and symbol:
            data_queue.put(feed.get_tick(symbol))
        elif topic_name == "kline" and symbol:
            period = str(topic.get("period") or "1D")
            count = int(topic.get("count") or 1)
            bars = feed.get_kline(symbol, period, count=count)
            bars.init_data()
            for row in bars.get_data():
                data_queue.put(row)


def register_upstox(registry: ExchangeRegistry) -> None:
    registry.register_feed("UPSTOX___STK", UpstoxRequestDataStock)
    registry.register_exchange_data("UPSTOX___STK", UpstoxExchangeDataStock)
    registry.register_balance_handler("UPSTOX___STK", simple_balance_handler)
    registry.register_stream("UPSTOX___STK", "subscribe", _upstox_subscribe_handler)
