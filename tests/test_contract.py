from bt_api_upstox.gateway.adapter import UpstoxGatewayAdapter


def test_gateway_adapter_connect_balance_and_positions() -> None:
    adapter = UpstoxGatewayAdapter(access_token="demo-token", paper=True)

    adapter.connect()
    balance = adapter.get_balance()
    positions = adapter.get_positions()
    adapter.disconnect()

    assert balance["cash"] == 300000.0
    assert balance["value"] == 300000.0
    assert balance["buying_power"] == 600000.0
    assert positions == []


def test_gateway_adapter_subscribe_place_and_cancel_order() -> None:
    adapter = UpstoxGatewayAdapter(access_token="demo-token", paper=True)

    subscribed = adapter.subscribe_symbols(["RELIANCE"])
    order = adapter.place_order({"symbol": "RELIANCE", "side": "buy", "volume": 2, "price": 2865.0})
    cancelled = adapter.cancel_order({"order_id": order["order_id"]})

    assert subscribed == {"symbols": ["RELIANCE"]}
    assert order["symbol"] == "RELIANCE"
    assert order["status"] == "filled"
    assert cancelled["order_id"] == order["order_id"]
