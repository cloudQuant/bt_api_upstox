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


def test_ocr02_decimal_exponent_bomb_natural_fill_cursor_and_sl_price_ordering() -> None:
    from decimal import Decimal
    from types import SimpleNamespace

    import httpx
    from bt_api_base.contracts.models import OrderRequest, OrderSide, OrderType
    from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

    from bt_api_upstox.direct_write_provider import UpstoxDirectWriteProvider
    from bt_api_upstox.feeds.stock import UpstoxRequestDataStock
    from bt_api_upstox.live_route_driver import UpstoxLiveRouteDriver
    from bt_api_upstox.manifest import build_manifest
    from bt_api_upstox.normalization import (
        is_fill_after_cursor,
        to_decimal,
        upstox_fill_sort_key,
    )

    # 1. `to_decimal` blocks exponent bombs (`1e5000000`) and >64-char numeric strings
    with pytest.raises(ContractError, match="Out-of-bounds"):
        to_decimal("1e5000000", default=None)
    with pytest.raises(ContractError, match="exceeds"):
        to_decimal("9" * 80, default=None)
    assert to_decimal("1e5000000", default="0") == Decimal("0")

    # 2. Natural numeric fill ordering (`100000000 > 50091509` and `OID:10 > OID:9` at same ms)
    assert upstox_fill_sort_key("100000000") > upstox_fill_sort_key("50091509")
    assert is_fill_after_cursor(
        exec_ms=1763006401000,
        fill_id="100000000",
        cursor_ms=1763006401000,
        cursor_fid="50091509",
    )
    assert is_fill_after_cursor(
        exec_ms=1763006401000,
        fill_id="OID:10",
        cursor_ms=1763006401000,
        cursor_fid="OID:9",
    )

    def _mock_trades(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "status": "success",
                "data": [
                    {
                        "trade_id": "100000000",
                        "order_id": "O1",
                        "instrument_token": "NSE_EQ|INE669E01016",
                        "transaction_type": "BUY",
                        "average_price": 12.95,
                        "quantity": 10,
                        "exchange_timestamp": "2026-11-13 09:30:01",
                    },
                    {
                        "trade_id": "50091509",
                        "order_id": "O1",
                        "instrument_token": "NSE_EQ|INE669E01016",
                        "transaction_type": "BUY",
                        "average_price": 12.90,
                        "quantity": 10,
                        "exchange_timestamp": "2026-11-13 09:30:01",
                    },
                ],
            },
        )

    manifest = build_manifest()
    desc = manifest.routes["UPSTOX___STK"]
    with UpstoxRequestDataStock(
        environment="live",
        access_token="eyJ.live.tok",
        transport=httpx.MockTransport(_mock_trades),
    ) as feed:
        drv = UpstoxLiveRouteDriver(
            manifest=manifest,
            descriptor=desc,
            route_config=SimpleNamespace(
                account_id="U1", environment="live", write_enabled=False, options={}
            ),
            feed=feed,
        )
        fills, cur = drv.fetch_fills("U1")
        assert [f.fill_id for f in fills] == ["50091509", "100000000"]
        assert cur is not None and cur.endswith(":100000000")

        # 3. `SL` (`STOP_LIMIT`) directional limit-vs-trigger invariant enforced pre-wire
        with pytest.raises(ContractError, match="BUY SL"):
            feed.place_order(
                symbol="NSE_EQ|INE669E01016",
                transaction_type="BUY",
                quantity=10,
                order_type="SL",
                price="12.80",
                trigger_price="12.90",
            )
        with pytest.raises(ContractError, match="SELL SL"):
            feed.place_order(
                symbol="NSE_EQ|INE669E01016",
                transaction_type="SELL",
                quantity=10,
                order_type="SL",
                price="13.00",
                trigger_price="12.90",
            )

        writer = UpstoxDirectWriteProvider(feed)
        nid = writer.reserve_native_identity(account_id="U1", client_order_id="sl-inv-1")
        grant = WriteAdmissionGrant(
            intent_id="i-sl-1",
            route="UPSTOX___STK",
            session_generation=writer.current_session_generation(),
            native_identity=nid,
        )
        out = writer.send_single_write(
            grant,
            "place_order",
            OrderRequest(
                symbol="NSE_EQ|INE669E01016",
                side=OrderSide.SELL,
                order_type=OrderType.STOP_LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("13.10"),
                stop_price=Decimal("13.00"),
            ),
        )
        assert out.status == WriteStatus.DEFINITE_REJECT
        assert out.error_code == "UDAPI100038"

    with UpstoxLiveRouteDriver(
        manifest=manifest,
        descriptor=desc,
        route_config=SimpleNamespace(
            account_id="P1", environment="paper", write_enabled=True, options={}
        ),
    ) as pdrv:
        p_nid = pdrv.reserve_native_identity(account_id="P1", client_order_id="p-sl-inv")
        p_grant = WriteAdmissionGrant(
            intent_id="pi-sl-1",
            route="UPSTOX___STK",
            session_generation=pdrv.current_session_generation(),
            native_identity=p_nid,
        )
        p_out = pdrv.send_single_write(
            p_grant,
            "place_order",
            OrderRequest(
                symbol="NSE_EQ|INE669E01016",
                side=OrderSide.BUY,
                order_type=OrderType.STOP_LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("12.80"),
                stop_price=Decimal("12.90"),
            ),
        )
        assert p_out.status == WriteStatus.DEFINITE_REJECT
        assert p_out.error_code == "UDAPI100038"


def test_ocr03_paper_short_margin_double_entry_escrow_duplicate_coid_and_ioc_cancel() -> None:
    from datetime import UTC, datetime
    from decimal import Decimal
    from types import SimpleNamespace

    from bt_api_base.contracts.models import (
        CancelOrderRequest,
        OrderLifecycleStatus,
        OrderRequest,
        OrderSide,
        OrderType,
        TickerSnapshot,
        TimeInForce,
    )
    from bt_api_base.contracts.write_safety import (
        WriteAdmissionGrant,
        WriteOutcome,
        WriteStatus,
    )

    from bt_api_upstox.live_route_driver import UpstoxLiveRouteDriver
    from bt_api_upstox.manifest import build_manifest

    manifest = build_manifest()
    desc = manifest.routes["UPSTOX___STK"]

    def _send(
        drv: UpstoxLiveRouteDriver,
        acct: str,
        op: str,
        req: object,
        coid: str | None = None,
    ) -> WriteOutcome:
        nid = drv.reserve_native_identity(account_id=acct, client_order_id=coid)
        grant = WriteAdmissionGrant(
            intent_id=f"i-{nid.client_order_id}",
            route="UPSTOX___STK",
            session_generation=drv.current_session_generation(),
            native_identity=nid,
        )
        return drv.send_single_write(grant, op, req)

    # 1. Naked short exceeding free INR balance MUST reject with UDAPI1087 (no money printing!)
    with UpstoxLiveRouteDriver(
        manifest=manifest,
        descriptor=desc,
        route_config=SimpleNamespace(
            account_id="P_SMALL",
            environment="paper",
            write_enabled=True,
            options={"initial_equity_inr": "1000"},
        ),
    ) as small_drv:
        rej = _send(
            small_drv,
            "P_SMALL",
            "place_order",
            OrderRequest(
                symbol="NSE_EQ|INE002A01018",
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                quantity=Decimal("1000"),
                quantity_unit="shares",
            ),
            coid="naked-short-1",
        )
        assert rej.status == WriteStatus.DEFINITE_REJECT
        assert rej.error_code == "UDAPI1087"
        assert small_drv.fetch_balances("P_SMALL")[0].available == Decimal("1000")

    # 2. Double-entry short collateral + escrow, MTM equity, partial cover, and SHORT->LONG flip
    with UpstoxLiveRouteDriver(
        manifest=manifest,
        descriptor=desc,
        route_config=SimpleNamespace(
            account_id="P_SHORT",
            environment="paper",
            write_enabled=True,
            options={"initial_equity_inr": "200000"},
        ),
    ) as drv:
        drv.seed_ticker(
            TickerSnapshot(
                route="UPSTOX___STK",
                symbol="NSE_EQ|INE002A01018",
                last_price=Decimal("1500.00"),
                bid_price=Decimal("1500.00"),
                ask_price=Decimal("1500.05"),
                observed_at_utc=datetime(2026, 12, 10, 4, 0, tzinfo=UTC),
            )
        )
        short_out = _send(
            drv,
            "P_SHORT",
            "place_order",
            OrderRequest(
                symbol="NSE_EQ|INE002A01018",
                side=OrderSide.SELL,
                order_type=OrderType.MARKET,
                quantity=Decimal("100"),
                quantity_unit="shares",
                client_order_id="short-open-1",
            ),
            coid="short-open-1",
        )
        assert short_out.status == WriteStatus.SENT
        bal = drv.fetch_balances("P_SHORT")[0]
        assert bal.available == Decimal("50000.00")
        assert bal.locked == Decimal("300000.00")
        summary = drv.get_account_summary("P_SHORT")
        assert summary.equity == Decimal("200000.00")

        # Price drops to 1450 -> +5000 unrealized short profit
        drv.seed_ticker(
            TickerSnapshot(
                route="UPSTOX___STK",
                symbol="NSE_EQ|INE002A01018",
                last_price=Decimal("1450.00"),
                bid_price=Decimal("1449.95"),
                ask_price=Decimal("1450.00"),
                observed_at_utc=datetime(2026, 12, 10, 4, 1, tzinfo=UTC),
            )
        )
        assert drv.get_account_summary("P_SHORT").equity == Decimal("205000.00")

        # Cover 60 shares @ 1450, then flip remaining 40 SHORT -> 20 LONG via BUY 60 @ 1450
        cov1 = _send(
            drv,
            "P_SHORT",
            "place_order",
            OrderRequest(
                symbol="NSE_EQ|INE002A01018",
                side=OrderSide.BUY,
                order_type=OrderType.MARKET,
                quantity=Decimal("60"),
                quantity_unit="shares",
                client_order_id="short-cov-1",
            ),
            coid="short-cov-1",
        )
        assert cov1.status == WriteStatus.SENT
        assert drv.get_account_summary("P_SHORT").equity == Decimal("205000.00")

        flip_out = _send(
            drv,
            "P_SHORT",
            "place_order",
            OrderRequest(
                symbol="NSE_EQ|INE002A01018",
                side=OrderSide.BUY,
                order_type=OrderType.MARKET,
                quantity=Decimal("60"),
                quantity_unit="shares",
                client_order_id="short-flip-1",
            ),
            coid="short-flip-1",
        )
        assert flip_out.status == WriteStatus.SENT
        pos = drv.fetch_positions("P_SHORT")
        assert len(pos) == 1
        assert pos[0].position_side == "LONG"
        assert pos[0].quantity == Decimal("20")
        assert drv.fetch_balances("P_SHORT")[0].locked == Decimal("0")
        assert drv.get_account_summary("P_SHORT").equity == Decimal("205000.00")

        # 3. Duplicate active `client_order_id` rejected; allowed after cancel
        rest1 = _send(
            drv,
            "P_SHORT",
            "place_order",
            OrderRequest(
                symbol="NSE_EQ|INE002A01018",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("5"),
                quantity_unit="shares",
                price=Decimal("1400.00"),
                client_order_id="dup-coid-1",
            ),
            coid="dup-coid-1",
        )
        assert rest1.status == WriteStatus.SENT
        dup_rej = _send(
            drv,
            "P_SHORT",
            "place_order",
            OrderRequest(
                symbol="NSE_EQ|INE002A01018",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("5"),
                quantity_unit="shares",
                price=Decimal("1400.00"),
                client_order_id="dup-coid-1",
            ),
            coid="dup-coid-1",
        )
        assert dup_rej.status == WriteStatus.DEFINITE_REJECT
        assert dup_rej.error_code == "DUPLICATE_CLIENT_ORDER_ID"
        can1 = _send(
            drv,
            "P_SHORT",
            "cancel_order",
            CancelOrderRequest(symbol="NSE_EQ|INE002A01018", client_order_id="dup-coid-1"),
        )
        assert can1.status == WriteStatus.SENT

        # 4. Non-marketable `TimeInForce.IOC` cancels immediately and unlocks 100% of funds
        ioc_out = _send(
            drv,
            "P_SHORT",
            "place_order",
            OrderRequest(
                symbol="NSE_EQ|INE002A01018",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("1400.00"),
                time_in_force=TimeInForce.IOC,
                client_order_id="ioc-unfilled-1",
            ),
            coid="ioc-unfilled-1",
        )
        assert ioc_out.status == WriteStatus.SENT
        assert ioc_out.order is not None
        assert ioc_out.order.status == OrderLifecycleStatus.CANCELED
        assert drv.fetch_balances("P_SHORT")[0].locked == Decimal("0")
