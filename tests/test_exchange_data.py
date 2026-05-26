from bt_api_upstox import UpstoxExchangeDataStock
from bt_api_upstox.exchange_data import UpstoxExchangeData


def test_exchange_data_stock_exposes_expected_rest_url_and_exchange_name() -> None:
    data = UpstoxExchangeDataStock()

    assert isinstance(data, UpstoxExchangeData)
    assert data.exchange_name == "UPSTOX"
    assert data.rest_url.startswith("https://")
    assert data.wss_url.startswith("wss://")
