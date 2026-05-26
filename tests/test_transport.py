from bt_api_upstox.transport import UpstoxTransportConfig, build_request_context


def test_transport_config_uses_timeout_and_base_url() -> None:
    config = UpstoxTransportConfig(base_url="https://api.upstox.com/v2", timeout_sec=12.5)

    assert config.base_url == "https://api.upstox.com/v2"
    assert config.timeout_sec == 12.5


def test_build_request_context_combines_method_path_headers_and_timeout() -> None:
    context = build_request_context(
        method="GET",
        path="/user/get-funds-and-margin",
        headers={"Authorization": "Bearer demo"},
        timeout_sec=8.0,
    )

    assert context["method"] == "GET"
    assert context["path"] == "/user/get-funds-and-margin"
    assert context["headers"]["Authorization"] == "Bearer demo"
    assert context["timeout_sec"] == 8.0
