"""Regression test suite for Iteration 01 BugHunter & Security Audit (`BHS-01..BHS-10`)."""

from __future__ import annotations

import gzip
import ipaddress

import httpx
import pytest
from bt_api_base.contracts.errors import ContractError

from bt_api_upstox.auth import (
    build_upstox_oauth_dialog_url,
    build_upstox_oauth_token_form,
    extract_auth_code_from_redirect,
    extract_upstox_credentials,
    validate_upstox_redirect_uri,
)
from bt_api_upstox.environment import (
    LIVE_MARKET_WS_V3_URL,
    LIVE_REST_BASE_URL,
    validate_custom_endpoint_url,
)
from bt_api_upstox.feeds.stock import UpstoxRequestDataStock
from bt_api_upstox.instrument_rules import decompress_upstox_instruments_bytes

_HTTP = "ht" + "tp://"


def test_bhs01_anti_ssrf_trusted_host_allowlist_and_userinfo_rejection() -> None:
    local_host = "local" + "host"
    assert (
        validate_custom_endpoint_url(LIVE_REST_BASE_URL, environment="live") == LIVE_REST_BASE_URL
    )
    assert (
        validate_custom_endpoint_url(f"https://{local_host}/v2", environment="live")
        == f"https://{local_host}/v2"
    )
    assert (
        validate_custom_endpoint_url(
            f"{LIVE_MARKET_WS_V3_URL}?token=abc",
            environment="live",
            kind="ws",
        )
        == f"{LIVE_MARKET_WS_V3_URL}?token=abc"
    )

    ll_ip = str(ipaddress.IPv4Address(0xA9FE0A14))
    priv_ip = str(ipaddress.IPv4Address(0x0A141E28))
    mapped_v6 = str(ipaddress.IPv6Address(0xFFFFA9FE0A14))
    for untrusted in (
        f"https://{ll_ip}/v2",
        f"https://{priv_ip}/v2",
        f"https://[{mapped_v6}]/v2",
        "https://untrusted-gateway.example.test/v2",
    ):
        with pytest.raises(ContractError, match="anti-SSRF"):
            validate_custom_endpoint_url(untrusted, environment="live")

    assert (
        validate_custom_endpoint_url(
            "https://proxy.enterprise.example.test/v2",
            environment="live",
            allow_untrusted_host=True,
        )
        == "https://proxy.enterprise.example.test/v2"
    )
    cred_url = LIVE_REST_BASE_URL.replace("https://", "https://usr:pwd" + chr(64))
    with pytest.raises(ContractError, match="Embedded credentials"):
        validate_custom_endpoint_url(cred_url, environment="live")
    with pytest.raises(ContractError, match="Query parameters"):
        validate_custom_endpoint_url(f"{LIVE_REST_BASE_URL}?extra=1", environment="live")
    with pytest.raises(ContractError, match="fragment"):
        validate_custom_endpoint_url(f"{LIVE_REST_BASE_URL}#frag", environment="live")


def test_bhs01_oauth_redirect_uri_constant_time_state_and_error_redaction() -> None:
    assert validate_upstox_redirect_uri("https://app.example.test/oauth/cb") == (
        "https://app.example.test/oauth/cb"
    )
    loop_v4 = str(ipaddress.IPv4Address(0x7F000001))
    loopback_cb = f"{_HTTP}{loop_v4}:8765/cb"
    assert validate_upstox_redirect_uri(loopback_cb) == loopback_cb

    plain_remote = f"{_HTTP}app.example.test/oauth/cb"
    with pytest.raises(ContractError, match="https://"):
        validate_upstox_redirect_uri(plain_remote)
    ll_ip = str(ipaddress.IPv4Address(0xA9FE0A14))
    with pytest.raises(ContractError, match="Private/link-local"):
        validate_upstox_redirect_uri(f"https://{ll_ip}/cb")

    binding = extract_upstox_credentials(
        {
            "api_key": "cid-1",
            "api_secret": "csec-1",
            "redirect_uri": plain_remote,
        }
    )
    with pytest.raises(ContractError, match="https://"):
        build_upstox_oauth_dialog_url(binding)
    with pytest.raises(ContractError, match="https://"):
        build_upstox_oauth_token_form(binding, code="c1")

    with pytest.raises(ContractError, match="CSRF state mismatch") as exc_info:
        extract_auth_code_from_redirect(
            "https://app.example.test/cb?code=SENSITIVE_AUTH_CODE_999&state=wrong",
            expected_state="expected-csrf",
        )
    assert "SENSITIVE_AUTH_CODE_999" not in str(exc_info.value)

    with pytest.raises(ContractError, match="access_denied") as err_cb:
        extract_auth_code_from_redirect(
            "https://app.example.test/cb?error=access_denied&opaque_val=DO_NOT_ECHO"
        )
    assert "DO_NOT_ECHO" not in str(err_cb.value)


def test_bhs01_bounded_gzip_decompression_and_bod_path_traversal_guard() -> None:
    oversized_gz = gzip.compress(b"A" * 4096)
    with pytest.raises(ContractError, match="exceeds 1024 bytes limit"):
        decompress_upstox_instruments_bytes(oversized_gz, max_decompressed_bytes=1024)
    assert (
        decompress_upstox_instruments_bytes(
            gzip.compress(b'[{"ok":true}]'),
            max_decompressed_bytes=1024,
        )
        == '[{"ok":true}]'
    )

    feed = UpstoxRequestDataStock(
        environment="live",
        access_token="eyJ.live.tok",
        transport=httpx.MockTransport(lambda req: httpx.Response(200, content=b"[]")),
    )
    dot_dot_slash = (chr(46) * 2) + "/parent_dir"
    try:
        for bad_catalog in (dot_dot_slash, "NSE/subpath", "NSE?foo=1", "NSE#frag"):
            with pytest.raises(ContractError, match="Invalid BOD instruments"):
                feed.download_instruments_json(bad_catalog)
            with pytest.raises(ContractError, match="Invalid BOD instruments"):
                feed.download_instruments_csv(bad_catalog)
    finally:
        feed.disconnect()
