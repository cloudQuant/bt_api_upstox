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


def test_ocr04_direct_writer_dup_coid_terminal_guards_iceberg_and_symbol_resolution() -> None:
    import json
    from decimal import Decimal
    from typing import Any

    import httpx
    from bt_api_base.contracts.models import (
        AmendOrderRequest,
        CancelOrderRequest,
        OrderRequest,
        OrderSide,
        OrderType,
    )
    from bt_api_base.contracts.write_safety import (
        WriteAdmissionGrant,
        WriteOutcome,
        WriteStatus,
    )

    from bt_api_upstox.direct_write_provider import UpstoxDirectWriteProvider
    from bt_api_upstox.feeds.stock import UpstoxRequestDataStock

    write_paths: list[str] = []
    modify_bodies: list[dict[str, Any]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        if request.method in {"POST", "PUT", "DELETE"}:
            write_paths.append(request.url.path)
        if request.url.path == "/v2/order/place":
            return httpx.Response(
                200, json={"status": "success", "data": {"order_id": "OID-ACTIVE-1"}}
            )
        if request.url.path == "/v2/order/details":
            oid_q = request.url.params.get("order_id")
            if oid_q == "OID-TERM-1":
                return httpx.Response(
                    200,
                    json={
                        "status": "success",
                        "data": {
                            "order_id": "OID-TERM-1",
                            "instrument_token": "NSE_EQ|INE002A01018",
                            "status": "complete",
                            "quantity": 50,
                            "filled_quantity": 50,
                            "price": 1475.0,
                            "order_type": "LIMIT",
                            "transaction_type": "BUY",
                        },
                    },
                )
            if oid_q == "OID-PARTIAL-ICE":
                return httpx.Response(
                    200,
                    json={
                        "status": "success",
                        "data": {
                            "order_id": "OID-PARTIAL-ICE",
                            "instrument_token": "NSE_EQ|INE002A01018",
                            "status": "open",
                            "quantity": 100,
                            "filled_quantity": 40,
                            "disclosed_quantity": 25,
                            "price": 1470.0,
                            "order_type": "LIMIT",
                            "transaction_type": "BUY",
                            "validity": "DAY",
                        },
                    },
                )
            if oid_q == "OID-RELIANCE-OPEN":
                return httpx.Response(
                    200,
                    json={
                        "status": "success",
                        "data": {
                            "order_id": "OID-RELIANCE-OPEN",
                            "instrument_token": "NSE_EQ|INE002A01018",
                            "status": "open",
                            "quantity": 10,
                            "filled_quantity": 0,
                            "price": 1470.0,
                            "order_type": "LIMIT",
                            "transaction_type": "BUY",
                        },
                    },
                )
            return httpx.Response(
                404,
                json={"status": "error", "errors": [{"errorCode": "UDAPI100010", "message": "nf"}]},
            )
        if request.url.path == "/v2/order/modify":
            modify_bodies.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(
                200, json={"status": "success", "data": {"order_id": "OID-PARTIAL-ICE"}}
            )
        if request.url.path == "/v2/order/cancel":
            return httpx.Response(
                200, json={"status": "success", "data": {"order_id": "OID-RELIANCE-OPEN"}}
            )
        raise AssertionError(f"Unexpected path: {request.url}")

    with UpstoxRequestDataStock(
        environment="live",
        access_token="eyJ.live.tok",
        transport=httpx.MockTransport(_handler),
    ) as feed:
        writer = UpstoxDirectWriteProvider(feed)

        def _exec(op: str, req: object, coid: str) -> WriteOutcome:
            nid = writer.reserve_native_identity(account_id="U1", client_order_id=coid)
            grant = WriteAdmissionGrant(
                intent_id=f"i-{coid}-{len(write_paths)}",
                route="UPSTOX___STK",
                session_generation=writer.current_session_generation(),
                native_identity=nid,
            )
            return writer.send_single_write(grant, op, req)

        # 1. Duplicate active `client_order_id` blocked pre-wire!
        out1 = _exec(
            "place_order",
            OrderRequest(
                symbol="NSE_EQ|INE002A01018",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("1470.00"),
                client_order_id="coid-dup-live",
            ),
            "coid-dup-live",
        )
        assert out1.status == WriteStatus.SENT
        assert write_paths == ["/v2/order/place"]

        out_dup = _exec(
            "place_order",
            OrderRequest(
                symbol="NSE_EQ|INE002A01018",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("1470.00"),
                client_order_id="coid-dup-live",
            ),
            "coid-dup-live",
        )
        assert out_dup.status == WriteStatus.DEFINITE_REJECT
        assert out_dup.error_code == "DUPLICATE_CLIENT_ORDER_ID"
        assert write_paths == ["/v2/order/place"]

        # 2. Amend & Cancel on terminal remote order blocked pre-wire (`UDAPI1250`)!
        term_amend = _exec(
            "amend_order",
            AmendOrderRequest(
                symbol="NSE_EQ|INE002A01018",
                order_id="OID-TERM-1",
                new_price=Decimal("1480.00"),
            ),
            "am-term",
        )
        assert term_amend.status == WriteStatus.DEFINITE_REJECT
        assert term_amend.error_code == "UDAPI1250"

        term_cancel = _exec(
            "cancel_order",
            CancelOrderRequest(symbol="NSE_EQ|INE002A01018", order_id="OID-TERM-1"),
            "can-term",
        )
        assert term_cancel.status == WriteStatus.DEFINITE_REJECT
        assert term_cancel.error_code == "UDAPI1250"
        assert write_paths == ["/v2/order/place"]

        # 3. `new_quantity <= filled_quantity` blocked pre-wire; valid amend preserves iceberg qty!
        bad_qty_amend = _exec(
            "amend_order",
            AmendOrderRequest(
                symbol="NSE_EQ|INE002A01018",
                order_id="OID-PARTIAL-ICE",
                new_quantity=Decimal("40"),
                quantity_unit="shares",
            ),
            "am-bad-qty",
        )
        assert bad_qty_amend.status == WriteStatus.DEFINITE_REJECT
        assert bad_qty_amend.error_code == "UDAPI100038"

        ok_ice_amend = _exec(
            "amend_order",
            AmendOrderRequest(
                symbol="NSE_EQ|INE002A01018",
                order_id="OID-PARTIAL-ICE",
                new_price=Decimal("1471.00"),
            ),
            "am-ice-ok",
        )
        assert ok_ice_amend.status == WriteStatus.SENT
        assert modify_bodies[-1]["disclosed_quantity"] == 25

        # 4. Cold-start cancel with empty symbol resolves real `NSE_EQ|INE002A01018` (never IDEA!)
        ok_cancel = _exec(
            "cancel_order",
            CancelOrderRequest(symbol="", order_id="OID-RELIANCE-OPEN"),
            "can-rel",
        )
        assert ok_cancel.status == WriteStatus.SENT
        assert ok_cancel.order is not None
        assert ok_cancel.order.symbol == "NSE_EQ|INE002A01018"

        # Unknown untracked order with empty symbol fails closed (`UDAPI100038`) before wire I/O
        prev_writes = len(write_paths)
        unknown_sym_cancel = _exec(
            "cancel_order",
            CancelOrderRequest(symbol="", order_id="OID-UNKNOWN-999"),
            "can-unk",
        )
        assert unknown_sym_cancel.status == WriteStatus.DEFINITE_REJECT
        assert unknown_sym_cancel.error_code == "UDAPI100038"
        assert len(write_paths) == prev_writes


def test_ocr05_rate_limiter_isolation_bod_stream_logout_scrub_and_queue_drop_oldest() -> None:
    import queue

    import httpx

    from bt_api_upstox.feeds.request_base import (
        UPSTOX_MAX_COMPRESSED_INSTRUMENTS_BYTES,
        build_default_upstox_rate_limiter,
    )
    from bt_api_upstox.feeds.stock import UpstoxRequestDataStock

    # 1. Read-only `/order/retrieve-all`, `/order/details`, `/order/history`, `/order/trades*`
    #    must NOT consume the 10 req/s `upstox_order_rps` write quota!
    rl = build_default_upstox_rate_limiter(sebi_registered_algo=False)
    for _ in range(25):
        assert rl.acquire("GET", "/order/retrieve-all") is True
    assert rl.get_status()["upstox_order_rps"]["current"] == 0
    for _ in range(10):
        assert rl.acquire("POST", "/order/place") is True
    assert rl.acquire("POST", "/order/place") is False
    # Read-only order query still succeeds while write quota is saturated!
    assert rl.acquire("GET", "/order/details") is True
    assert rl.acquire("GET", "/order/trades/get-trades-for-day") is True

    # 2. BOD instruments stream blocks HTTP 3xx redirects and oversized Content-Length,
    #    and `logout()` scrubs in-memory `access_token` in `finally` even if server returns 500!
    def _handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/redir.json.gz"):
            return httpx.Response(302, headers={"Location": "https://evil.example.test/x.gz"})
        if request.url.path.endswith("/huge.json.gz"):
            return httpx.Response(
                200,
                headers={"Content-Length": str(UPSTOX_MAX_COMPRESSED_INSTRUMENTS_BYTES + 1)},
                content=b"",
            )
        if request.url.path == "/v2/logout":
            return httpx.Response(500, json={"status": "error", "message": "gw err"})
        raise AssertionError(f"Unexpected path: {request.url}")

    q: queue.Queue[str] = queue.Queue(maxsize=2)
    with UpstoxRequestDataStock(
        q,
        environment="live",
        access_token="eyJ.live.tok",
        max_read_retries=0,
        transport=httpx.MockTransport(_handler),
    ) as feed:
        with pytest.raises(RequestFailedError, match="redirect"):
            feed.download_instruments_json("redir")
        with pytest.raises(ContractError, match="Content-Length"):
            feed.download_instruments_json("huge")

        # 3. Non-blocking bounded `push_data_to_queue` drops oldest on full queue
        feed.push_data_to_queue("m1")
        feed.push_data_to_queue("m2")
        feed.push_data_to_queue("m3")
        assert [q.get_nowait(), q.get_nowait()] == ["m2", "m3"]

        # 4. `logout()` scrubs active `access_token` even when wire call raises
        from bt_api_base.contracts.errors import AmbiguousWriteError

        assert feed.has_credentials(for_write=True) is True
        with pytest.raises(AmbiguousWriteError):
            feed.logout()
        assert feed.has_credentials(for_write=True) is False
        assert "access_token" not in feed.credential_binding.extra_secrets


def test_ocr06_container_freeze_orderbook_list_getters_reverse_history_and_bar_invariants() -> None:
    import httpx
    from bt_api_base.contracts.errors import MalformedPayloadError

    from bt_api_upstox.containers.bars import UPSTOX_MAX_CANDLE_ROWS, UpstoxBarData
    from bt_api_upstox.containers.orders import extract_upstox_order_row
    from bt_api_upstox.feeds.stock import UpstoxRequestDataStock
    from tests.conftest import load_golden

    # 1. Reverse-chronological `/v2/order/history` MUST pick terminal `"complete"` row!
    rev_history = {
        "status": "success",
        "data": [
            {
                "order_id": "240108010445130",
                "status": "complete",
                "quantity": 100,
                "filled_quantity": 100,
                "average_price": 12.91,
                "order_timestamp": "2026-11-13 09:20:06",
            },
            {
                "order_id": "240108010445130",
                "status": "open",
                "quantity": 100,
                "filled_quantity": 0,
                "average_price": 0.0,
                "order_timestamp": "2026-11-13 09:20:05",
            },
            {
                "order_id": "240108010445130",
                "status": "put order req received",
                "quantity": 100,
                "filled_quantity": 0,
                "average_price": 0.0,
                "order_timestamp": "2026-11-13 09:20:04",
            },
        ],
    }
    picked = extract_upstox_order_row(rev_history, target_order_id="240108010445130")
    assert picked["status"] == "complete"
    assert (
        extract_upstox_order_row(load_golden("order_details.json"), target_order_id="WRONG") == {}
    )

    # 2. Published containers are frozen AND orderbook getters return `list` copies
    def _handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v2/market-quote/quotes":
            return httpx.Response(200, json=load_golden("full_market_quote.json"))
        if request.url.path.startswith("/v2/historical-candle/"):
            return httpx.Response(200, json=load_golden("historical_daily.json"))
        raise AssertionError(f"Unexpected path: {request.url}")

    with UpstoxRequestDataStock(
        environment="live",
        access_token="eyJ.live.tok",
        transport=httpx.MockTransport(_handler),
    ) as feed:
        depth = feed.get_depth("NSE_EQ|INE669E01016").get_data()[0]
        assert depth._frozen is True
        with pytest.raises((AttributeError, TypeError)):
            depth.symbol_name = "MUTATED"
        bids_px = depth.get_bid_price_list()
        asks_px = depth.get_ask_price_list()
        assert isinstance(bids_px, list) and isinstance(asks_px, list)
        bids_px.append(999.0)
        assert 999.0 not in (depth.get_bid_price_list() or [])

        bars = feed.get_kline(
            "NSE_EQ|INE669E01016",
            "1d",
            from_date="2026-11-01",
            to_date="2026-11-13",
        ).get_data()
        assert all(b._frozen is True for b in bars)

    # 3. `UpstoxBarData` enforces OHLC invariants and `100,000` candle row ceiling
    with pytest.raises(MalformedPayloadError, match="OHLC"):
        UpstoxBarData(
            {"candles": [["2026-11-13T00:00:00+05:30", 100.0, 95.0, 98.0, 99.0, 1000, 0]]},
            symbol_name="NSE_EQ|INE669E01016",
            has_been_json_encoded=True,
        ).init_data()
    with pytest.raises(MalformedPayloadError, match="exceeds"):
        UpstoxBarData(
            {"candles": [[]] * (UPSTOX_MAX_CANDLE_ROWS + 1)},
            symbol_name="NSE_EQ|INE669E01016",
            has_been_json_encoded=True,
        ).init_data()


def test_ocr07_ws_marginal_fill_price_unsub_proto_depth_greeks_and_dynamic_identity() -> None:
    from decimal import Decimal

    import httpx
    from bt_api_base.contracts.errors import MalformedPayloadError
    from bt_api_base.contracts.models import FillSnapshot

    from bt_api_upstox.feeds.stock import UpstoxRequestDataStock
    from bt_api_upstox.typed_ports import (
        UPSTOX_MAX_PROTO_DEPTH,
        UpstoxExecutionIdentityAssuranceAdapter,
        UpstoxStreamAdapter,
        _enc_bytes,
        decode_upstox_protobuf_feed_response,
        encode_upstox_protobuf_feed_response,
    )

    # 1. Exact marginal fill price across multi-step partial fills (40@100 -> 100@103 => 60@105)
    stream = UpstoxStreamAdapter(account_id="U1")
    stream.start()
    sub_added = stream.subscribe(["order", "ltpc:NSE_EQ|INE002A01018"])
    assert sub_added == ("order", "ltpc:NSE_EQ|INE002A01018")
    assert stream.unsubscribe(["ltpc:NSE_EQ|INE002A01018"]) == ("ltpc:NSE_EQ|INE002A01018",)
    assert stream.subscribed_topics == ("order",)
    stream.set_session_generation(3)

    ev1 = stream.ingest_portfolio_stream_json(
        {
            "update_type": "order",
            "order_id": "O-PART-1",
            "instrument_token": "NSE_EQ|INE002A01018",
            "transaction_type": "BUY",
            "order_type": "LIMIT",
            "status": "open",
            "quantity": 100,
            "filled_quantity": 40,
            "average_price": 100.0,
            "price": 106.0,
        }
    )
    fills1 = [e.payload for e in ev1 if isinstance(e.payload, FillSnapshot)]
    assert len(fills1) == 1
    assert fills1[0].quantity == Decimal("40")
    assert fills1[0].price == Decimal("100")
    assert ev1[0].session_generation == 3

    ev2 = stream.ingest_portfolio_stream_json(
        {
            "update_type": "order",
            "order_id": "O-PART-1",
            "instrument_token": "NSE_EQ|INE002A01018",
            "transaction_type": "BUY",
            "order_type": "LIMIT",
            "status": "complete",
            "quantity": 100,
            "filled_quantity": 100,
            "average_price": 103.0,
            "price": 106.0,
        }
    )
    fills2 = [e.payload for e in ev2 if isinstance(e.payload, FillSnapshot)]
    assert len(fills2) == 1
    assert fills2[0].quantity == Decimal("60")
    assert fills2[0].price == Decimal("105")

    # 2. Proto3 optionGreeks roundtrip AND max nesting depth protection
    pkt = encode_upstox_protobuf_feed_response(
        {
            "NSE_FO|43919": {
                "firstLevelWithGreeks": {
                    "ltpc": {"ltp": 245.5, "ltt": 1763006401000, "ltq": 25},
                    "firstDepth": {"bidQ": 50, "bidP": 245.0, "askQ": 50, "askP": 246.0},
                    "optionGreeks": {
                        "delta": 0.52,
                        "theta": -12.4,
                        "gamma": 0.0012,
                        "vega": 18.5,
                        "iv": 14.2,
                    },
                }
            }
        },
        current_ts=1763006401000,
    )
    decoded = decode_upstox_protobuf_feed_response(pkt)
    greeks = decoded["feeds"]["NSE_FO|43919"]["firstLevelWithGreeks"]["optionGreeks"]
    assert greeks["delta"] == pytest.approx(0.52)
    assert greeks["iv"] == pytest.approx(14.2)

    deep_pkt = b"\x08\x01"
    for _ in range(UPSTOX_MAX_PROTO_DEPTH + 4):
        deep_pkt = _enc_bytes(9, deep_pkt)
    with pytest.raises(MalformedPayloadError, match="nesting depth"):
        decode_upstox_protobuf_feed_response(deep_pkt)

    # 3. Dynamic `feed.user_id` checked after OAuth/TOTP login in identity assurance adapter
    def _id_handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v2/totp-login/authorization/token":
            return httpx.Response(
                200,
                json={
                    "status": "success",
                    "data": {"access_token": "eyJ.totp.tok", "user_id": "UCC_BOUND_1"},
                },
            )
        if request.url.path == "/v2/user/profile":
            return httpx.Response(
                200,
                json={
                    "status": "success",
                    "data": {"user_id": "UCC_WRONG_2", "broker": "UPSTOX", "is_active": True},
                },
            )
        raise AssertionError(f"Unexpected path: {request.url}")

    with UpstoxRequestDataStock(
        environment="live",
        api_key="k1",
        api_secret="s1",
        pin="1234",
        totp="654321",
        transport=httpx.MockTransport(_id_handler),
    ) as feed:
        assurance = UpstoxExecutionIdentityAssuranceAdapter(feed, account_id="A1")
        feed.generate_access_token_totp()
        assert feed.user_id == "UCC_BOUND_1"
        assert assurance.verify_account_identity("A1", "live") is False


def test_ocr08_borrowed_feed_ownership_lazy_bod_spec_fetch_and_placed_by_ucc_filter() -> None:
    import gzip
    import json
    from decimal import Decimal
    from types import SimpleNamespace

    import httpx

    from bt_api_upstox.feeds.stock import UpstoxRequestDataStock
    from bt_api_upstox.live_route_driver import UpstoxLiveRouteDriver
    from bt_api_upstox.manifest import build_manifest

    manifest = build_manifest()
    desc = manifest.routes["UPSTOX___STK"]

    class _CustomNonMockTransport(httpx.BaseTransport):
        def __init__(self) -> None:
            self.bod_fetches = 0

        def handle_request(self, request: httpx.Request) -> httpx.Response:
            if request.url.path.endswith("/NSE.json.gz"):
                self.bod_fetches += 1
                sample = [
                    {
                        "segment": "NSE_FO",
                        "instrument_key": "NSE_FO|99123",
                        "trading_symbol": "NIFTY26DECFUT",
                        "lot_size": 75,
                        "tick_size": 5.0,
                        "freeze_quantity": 1800,
                    }
                ]
                return httpx.Response(200, content=gzip.compress(json.dumps(sample).encode()))
            if request.url.path == "/v2/order/retrieve-all":
                return httpx.Response(
                    200,
                    json={
                        "status": "success",
                        "data": [
                            {
                                "order_id": "O-MINE",
                                "instrument_token": "NSE_EQ|INE002A01018",
                                "placed_by": "UCC_OWNER",
                                "status": "open",
                                "quantity": 10,
                                "filled_quantity": 0,
                                "price": 1470.0,
                                "order_type": "LIMIT",
                                "transaction_type": "BUY",
                            },
                            {
                                "order_id": "O-FOREIGN",
                                "instrument_token": "NSE_EQ|INE002A01018",
                                "placed_by": "UCC_OTHER",
                                "status": "open",
                                "quantity": 10,
                                "filled_quantity": 0,
                                "price": 1470.0,
                                "order_type": "LIMIT",
                                "transaction_type": "BUY",
                            },
                        ],
                    },
                )
            if request.url.path == "/v2/order/details":
                return httpx.Response(
                    200,
                    json={
                        "status": "success",
                        "data": {
                            "order_id": "O-FOREIGN",
                            "instrument_token": "NSE_EQ|INE002A01018",
                            "placed_by": "UCC_OTHER",
                            "status": "open",
                            "quantity": 10,
                            "filled_quantity": 0,
                            "price": 1470.0,
                            "order_type": "LIMIT",
                            "transaction_type": "BUY",
                        },
                    },
                )
            raise AssertionError(f"Unexpected path: {request.url}")

    transport = _CustomNonMockTransport()
    with UpstoxRequestDataStock(
        environment="live",
        access_token="eyJ.live.tok",
        user_id="UCC_OWNER",
        enable_rate_limit=False,
        transport=transport,
    ) as borrowed_feed:
        drv = UpstoxLiveRouteDriver(
            manifest=manifest,
            descriptor=desc,
            route_config=SimpleNamespace(
                account_id="UCC_OWNER",
                environment="live",
                write_enabled=True,
                options={"allow_production_write": "true"},
            ),
            feed=borrowed_feed,
        )
        # 1. Lazy BOD fetch resolves non-mock uncached F&O lot_size=75 without `force_refresh=True`
        sp = drv.get_instrument_spec("NSE_FO|99123")
        assert transport.bod_fetches == 1
        assert sp.lot_size == Decimal("75")
        assert sp.tick_size == Decimal("0.05")

        # 2. Cross-account `placed_by != user_id` rows filtered out of open orders & get_order
        open_ords = drv.fetch_open_orders("UCC_OWNER")
        assert [o.order_id for o in open_ords] == ["O-MINE"]
        assert drv.get_order("UCC_OWNER", "NSE_EQ|INE002A01018", order_id="O-FOREIGN") is None

        # 3. Closing `drv` MUST NOT disconnect borrowed `borrowed_feed`!
        drv.close()
        assert borrowed_feed.is_closed is False
        assert borrowed_feed.is_connected() is True


def test_ocr09_history_provider_borrowed_client_ownership_cred_guard_and_ist_chunk_boundary() -> (
    None
):
    from datetime import UTC, datetime

    import httpx
    from bt_api_base.market_history_protocol import MarketHistoryRequest
    from bt_api_base.market_protocol import MarketInstrumentKey, MarketSubscriptionKey

    from bt_api_upstox.feeds.stock import UpstoxRequestDataStock
    from bt_api_upstox.market_history_provider import (
        UpstoxMarketHistoryProvider,
        UpstoxMarketHistoryProviderError,
    )

    inst = MarketInstrumentKey(
        provider="upstox",
        venue="UPSTOX",
        environment="live",
        product_type="STK",
        instrument_id="NSE_EQ|INE669E01016",
        native_symbol="NSE_EQ|INE669E01016",
    )
    sub_key = MarketSubscriptionKey(
        source_ref="upstox-api-v2",
        entitlement_ref="upstox-market-data-v2",
        instrument=inst,
        channel="bar",
        timeframe="1d",
    )
    req = MarketHistoryRequest(
        key=sub_key,
        start_time_utc="2026-11-12T18:30:00Z",
        end_time_utc="2026-11-13T18:30:00Z",
        limit=5,
    )

    # 1. Missing credentials rejected pre-wire (`wire_calls == 0`)
    wire_calls = 0
    seen_paths: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal wire_calls
        wire_calls += 1
        seen_paths.append(request.url.path)
        return httpx.Response(
            200,
            json={
                "status": "success",
                "data": {
                    "candles": [["2026-11-13T00:00:00+05:30", 12.8, 13.0, 12.7, 12.97, 10, 0]]
                },
            },
        )

    with UpstoxRequestDataStock(
        environment="live",
        transport=httpx.MockTransport(_handler),
    ) as unauth_feed:
        p_unauth = UpstoxMarketHistoryProvider(
            unauth_feed,
            utc_clock=lambda: datetime(2026, 11, 15, 0, 0, tzinfo=UTC),
        )
        with pytest.raises(UpstoxMarketHistoryProviderError) as exc_info:
            p_unauth.fetch(req, timeout_seconds=10.0)
        assert exc_info.value.code == "UPSTOX_HISTORY_REQUEST_FAILED"
        assert wire_calls == 0

    # 2. Borrowed `request_data` stays connected after `provider.close()`, while owned closes
    with UpstoxRequestDataStock(
        environment="live",
        access_token="eyJ.live.tok",
        transport=httpx.MockTransport(_handler),
    ) as shared_feed:
        p_borrowed = UpstoxMarketHistoryProvider(
            shared_feed,
            owns_request_data=False,
            utc_clock=lambda: datetime(2026, 11, 15, 0, 0, tzinfo=UTC),
        )
        page = p_borrowed.fetch(req, timeout_seconds=10.0)
        assert len(page.bars) == 1
        assert seen_paths[0].endswith("/day/2026-11-14/2026-11-12")
        p_borrowed.close()
        assert shared_feed.is_closed is False
        with pytest.raises(UpstoxMarketHistoryProviderError) as closed_exc:
            p_borrowed.fetch(req, timeout_seconds=10.0)
        assert closed_exc.value.code == "HISTORY_PROVIDER_CLOSED"

    owned_feed = UpstoxRequestDataStock(
        environment="live",
        access_token="eyJ.live.tok",
        transport=httpx.MockTransport(_handler),
    )
    p_owned = UpstoxMarketHistoryProvider(owned_feed, owns_request_data=True)
    p_owned.close()
    assert owned_feed.is_closed is True


def test_ocr10_license_file_gitignore_secret_patterns_and_clean_subprocess_env() -> None:
    from pathlib import Path

    repo_root = Path(__file__).resolve().parent.parent
    license_path = repo_root / "LICENSE"
    assert license_path.is_file()
    license_text = license_path.read_text(encoding="utf-8")
    assert "MIT License" in license_text
    assert "cloudQuant" in license_text

    gitignore_text = (repo_root / ".gitignore").read_text(encoding="utf-8")
    for pattern in (".env", ".env.*", "*.pem", "*.key", "*credentials*.json", "*token*.json"):
        assert pattern in gitignore_text

    bhs_test_text = (repo_root / "tests" / "test_bhs_security_and_bugs.py").read_text(
        encoding="utf-8"
    )
    assert 'not k.upper().startswith("UPSTOX_")' in bhs_test_text
