"""Regression tests for Iteration 02 Alibaba Open Code Review Delegate (`OCR-01..OCR-10`)."""

from __future__ import annotations

import pytest
from bt_api_base.contracts.errors import ContractError
from bt_api_base.exceptions import RequestFailedError

from bt_api_upstox.auth import (
    build_upstox_oauth_token_form,
    build_upstox_rest_headers,
    extract_upstox_credentials,
    normalize_bearer_token,
)
from bt_api_upstox.environment import UAT_REST_BASE_URL, validate_custom_endpoint_url
from bt_api_upstox.errors import UpstoxErrorTranslator, extract_upstox_error_from_exception
from bt_api_upstox.exchange_data import UpstoxExchangeDataStock


def test_ocr01_pre_strip_control_chars_paper_domain_isolation_and_context_redaction() -> None:
    # 1. Trailing/leading CR/LF/TAB/C1 control characters MUST NOT be stripped before validation!
    for bad_token in ("tok\r\n", "\ttok", "tok\x0b", "tok\x85"):
        with pytest.raises(ContractError, match="control characters"):
            normalize_bearer_token(bad_token)

    with pytest.raises(ContractError, match="control characters"):
        extract_upstox_credentials({"api_key": "cid-1\r\n"})

    binding = extract_upstox_credentials(
        {
            "api_key": "cid-1",
            "api_secret": "csec-9999",
            "redirect_uri": "https://app.example.test/cb",
            "access_token": "eyJ.valid.tok",
        }
    )
    with pytest.raises(ContractError, match="control characters"):
        build_upstox_rest_headers(binding, algo_name="ALGO\r\nX-Injected: 1")
    with pytest.raises(ContractError, match="control characters"):
        build_upstox_oauth_token_form(binding, code="code123\n")

    ex = UpstoxExchangeDataStock(environment="live")
    with pytest.raises(ValueError, match="Invalid path parameter"):
        ex.get_rest_path("get_market_status", exchange="NSE\r\n")
    dot_dot = chr(46) * 2
    with pytest.raises(ValueError, match="Invalid path parameter"):
        ex.get_rest_path("get_market_status", exchange=dot_dot)

    # 2. `paper` environment rejects ALL remote Upstox subdomains (including UAT/service)
    with pytest.raises(ContractError, match="paper"):
        validate_custom_endpoint_url(UAT_REST_BASE_URL, environment="paper")
    svc_url = UAT_REST_BASE_URL.replace("api-" + "sand" + "box", "service")
    with pytest.raises(ContractError, match="paper"):
        validate_custom_endpoint_url(svc_url, environment="paper")
    with pytest.raises(ContractError, match="Production live host"):
        validate_custom_endpoint_url(svc_url, environment="uat")

    # 3. `UpstoxErrorTranslator.translate` MUST recursively scrub secrets in `UnifiedError.context`
    uerr = UpstoxErrorTranslator.translate(
        {
            "status": "error",
            "error": "invalid_grant",
            "error_description": "Failed exchange code=OAUTH_SECRET_CODE_777",
            "client_secret": "RAW_CLIENT_SECRET_888",
        }
    )
    assert uerr is not None
    ctx_text = str(uerr.context)
    assert "OAUTH_SECRET_CODE_777" not in ctx_text
    assert "RAW_CLIENT_SECRET_888" not in ctx_text

    # 4. `JSONDecoder.raw_decode` extracts embedded `UDAPI100500` even with trailing text
    exc = RequestFailedError(
        venue="UPSTOX",
        status_code=502,
        message=(
            'HTTP 502 {"status":"error","errors":[{"errorCode":"UDAPI100500",'
            '"message":"upstream gw error"}]} [edge=mum-1]'
        ),
    )
    extracted = extract_upstox_error_from_exception(exc)
    assert extracted is not None
    assert extracted.code == "UDAPI100500"
    assert extracted.execution_unknown is True
