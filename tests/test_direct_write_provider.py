"""Offline unit tests for `UpstoxDirectWriteProvider` write-safety & Upstox v2/v3 order rules."""

from __future__ import annotations

import json
from decimal import Decimal
from typing import Any

import httpx
import pytest
from bt_api_base.contracts.errors import (
    CapabilityNotSupportedError,
    WriteAdmissionDeniedError,
)
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderType,
    TimeInForce,
)
from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

from bt_api_upstox.direct_write_provider import UpstoxDirectWriteProvider
from bt_api_upstox.feeds.stock import UpstoxRequestDataStock
from bt_api_upstox.symbol_codec import build_default_upstox_specs
from tests.conftest import load_golden


def _make_grant(
    writer: UpstoxDirectWriteProvider,
    *,
    account_id: str = "UPX881920",
    client_order_id: str = "upx-coid-001",
    intent_id: str = "intent-001",
) -> WriteAdmissionGrant:
    native_id = writer.reserve_native_identity(
        account_id=account_id,
        client_order_id=client_order_id,
    )
    return WriteAdmissionGrant(
        intent_id=intent_id,
        route="UPSTOX___STK",
        session_generation=writer.current_session_generation(),
        native_identity=native_id,
    )


def test_place_order_projects_submitted_and_enforces_single_use_grant() -> None:
    captured_bodies: list[dict[str, Any]] = []
    captured_headers: list[dict[str, str]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        assert request.url.host == "api-hft.upstox.com"
        assert request.url.path == "/v2/order/place"
        captured_headers.append(dict(request.headers))
        captured_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json=load_golden("place_order.json"))

    feed = UpstoxRequestDataStock(
        environment="live",
        access_token="eyJ.live.token",
        transport=httpx.MockTransport(_handler),
    )
    specs = build_default_upstox_specs("STK")
    writer = UpstoxDirectWriteProvider(feed, spec_resolver=specs.get)
    try:
        grant = _make_grant(writer)
        req = OrderRequest(
            symbol="NSE_EQ|INE669E01016",
            side=OrderSide.BUY,
            order_type=OrderType.LIMIT,
            quantity=Decimal("100"),
            quantity_unit="shares",
            price=Decimal("12.90"),
            client_order_id="upx-coid-001",
            strategy_id="strat-alpha",
        )
        outcome = writer.send_single_write(grant, "place_order", req)
        assert outcome.status == WriteStatus.SENT
        assert outcome.execution_unknown is False
        assert outcome.order is not None
        assert outcome.order.order_id == "240108010445130"
        assert outcome.order.status == OrderLifecycleStatus.SUBMITTED
        assert outcome.order.filled_quantity == Decimal("0")
        assert outcome.order.client_order_id == "upx-coid-001"
        assert outcome.order.strategy_id == "strat-alpha"

        assert captured_headers[0]["api-version"] == "2.0"
        assert captured_bodies[0]["instrument_token"] == "NSE_EQ|INE669E01016"
        assert captured_bodies[0]["product"] == "D"
        assert captured_bodies[0]["tag"] == "upx-coid-001"

        with pytest.raises(WriteAdmissionDeniedError):
            writer.send_single_write(grant, "place_order", req)
    finally:
        feed.disconnect()


def test_market_order_injects_market_protection_and_commodity_uses_lot_count() -> None:
    captured: list[dict[str, Any]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        captured.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, json=load_golden("place_order.json"))

    feed = UpstoxRequestDataStock(
        environment="live",
        access_token="eyJ.live.token",
        transport=httpx.MockTransport(_handler),
    )
    specs = build_default_upstox_specs("STK")
    writer = UpstoxDirectWriteProvider(feed, spec_resolver=specs.get)
    try:
        # 1. Equity/F&O NSE_FO|43919 (lot_size=25): 2 lots -> wire quantity = 50 units
        g1 = _make_grant(writer, client_order_id="nfo-01", intent_id="i-1")
        out1 = writer.send_single_write(
            g1,
            "place_order",
            OrderRequest(
                symbol="NSE_FO|43919",
                side=OrderSide.BUY,
                order_type=OrderType.MARKET,
                quantity=Decimal("2"),
                quantity_unit="lots",
                client_order_id="nfo-01",
            ),
        )
        assert out1.status == WriteStatus.SENT
        assert captured[0]["quantity"] == 50
        assert captured[0]["product"] == "I"
        assert captured[0]["market_protection"] == -1

        # 2. Commodity MCX_FO|432110 (multiplier=100, native=lots): 300 shares -> wire qty = 3 lots
        g2 = _make_grant(writer, client_order_id="mcx-01", intent_id="i-2")
        out2 = writer.send_single_write(
            g2,
            "place_order",
            OrderRequest(
                symbol="MCX_FO|432110",
                side=OrderSide.SELL,
                order_type=OrderType.LIMIT,
                quantity=Decimal("300"),
                quantity_unit="shares",
                price=Decimal("75200.00"),
                client_order_id="mcx-01",
            ),
        )
        assert out2.status == WriteStatus.SENT
        assert captured[1]["quantity"] == 3
        assert captured[1]["instrument_token"] == "MCX_FO|432110"
    finally:
        feed.disconnect()


def test_read_only_analytics_token_blocks_writes_before_wire_io() -> None:
    wire_calls = 0

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal wire_calls
        wire_calls += 1
        return httpx.Response(200, json=load_golden("place_order.json"))

    feed = UpstoxRequestDataStock(
        environment="live",
        analytics_token="eyJ.analytics.readonly",
        transport=httpx.MockTransport(_handler),
    )
    writer = UpstoxDirectWriteProvider(feed)
    try:
        assert feed.has_credentials(for_write=False) is True
        assert feed.has_credentials(for_write=True) is False
        grant = _make_grant(writer)
        with pytest.raises(WriteAdmissionDeniedError, match="Analytics"):
            writer.send_single_write(
                grant,
                "place_order",
                OrderRequest(
                    symbol="NSE_EQ|INE669E01016",
                    side=OrderSide.BUY,
                    order_type=OrderType.LIMIT,
                    quantity=Decimal("10"),
                    quantity_unit="shares",
                    price=Decimal("12.90"),
                ),
            )
        assert wire_calls == 0
    finally:
        feed.disconnect()


def test_amend_and_cancel_by_client_order_id_and_cancel_all_rejected() -> None:
    calls: list[tuple[str, str, str]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path, str(request.url.query, "utf-8")))
        if request.url.path == "/v2/order/history":
            return httpx.Response(200, json=load_golden("order_history.json"))
        if request.url.path == "/v2/order/details":
            return httpx.Response(200, json=load_golden("order_details.json"))
        if request.url.path == "/v2/order/modify":
            return httpx.Response(200, json=load_golden("modify_order.json"))
        if request.url.path == "/v2/order/cancel":
            return httpx.Response(200, json=load_golden("cancel_order.json"))
        raise AssertionError(f"Unexpected path: {request.url}")

    feed = UpstoxRequestDataStock(
        environment="live",
        access_token="eyJ.live.token",
        transport=httpx.MockTransport(_handler),
    )
    writer = UpstoxDirectWriteProvider(feed)
    try:
        g_amend = _make_grant(writer, client_order_id="upx-coid-001", intent_id="i-amend")
        amend_out = writer.send_single_write(
            g_amend,
            "amend_order",
            AmendOrderRequest(
                symbol="NSE_EQ|INE669E01016",
                client_order_id="upx-coid-001",
                new_price=Decimal("12.95"),
                new_quantity=Decimal("120"),
                quantity_unit="shares",
            ),
        )
        assert amend_out.status == WriteStatus.SENT
        assert amend_out.order is not None
        assert amend_out.order.order_id == "240108010445130"
        assert amend_out.order.price == Decimal("12.95")
        assert amend_out.order.quantity == Decimal("120")

        g_cancel = _make_grant(writer, client_order_id="upx-coid-001", intent_id="i-cancel")
        cancel_out = writer.send_single_write(
            g_cancel,
            "cancel_order",
            CancelOrderRequest(
                symbol="NSE_EQ|INE669E01016",
                client_order_id="upx-coid-001",
            ),
        )
        assert cancel_out.status == WriteStatus.SENT
        assert cancel_out.order is not None
        assert cancel_out.order.status == OrderLifecycleStatus.CANCELED
        assert ("DELETE", "/v2/order/cancel", "order_id=240108010445130") in calls

        g_fok = _make_grant(writer, client_order_id="fok-01", intent_id="i-fok")
        with pytest.raises(CapabilityNotSupportedError):
            writer.send_single_write(
                g_fok,
                "place_order",
                OrderRequest(
                    symbol="NSE_EQ|INE669E01016",
                    side=OrderSide.BUY,
                    order_type=OrderType.LIMIT,
                    quantity=Decimal("10"),
                    quantity_unit="shares",
                    price=Decimal("12.90"),
                    time_in_force=TimeInForce.FOK,
                ),
            )

        g_ca = _make_grant(writer, client_order_id="ca-01", intent_id="i-ca")
        with pytest.raises(CapabilityNotSupportedError):
            writer.send_single_write(g_ca, "cancel_all", None)
    finally:
        feed.disconnect()


def test_single_attempt_execution_unknown_on_timeout_and_udapi100500() -> None:
    timeout_attempts = 0

    def _timeout_handler(request: httpx.Request) -> httpx.Response:
        nonlocal timeout_attempts
        timeout_attempts += 1
        raise httpx.ReadTimeout("post-send socket read timeout", request=request)

    feed_to = UpstoxRequestDataStock(
        environment="live",
        access_token="eyJ.live.token",
        transport=httpx.MockTransport(_timeout_handler),
    )
    writer_to = UpstoxDirectWriteProvider(feed_to)
    try:
        g1 = _make_grant(writer_to, client_order_id="to-01", intent_id="i-to")
        out_to = writer_to.send_single_write(
            g1,
            "place_order",
            OrderRequest(
                symbol="NSE_EQ|INE669E01016",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("12.90"),
            ),
        )
        assert timeout_attempts == 1
        assert out_to.status == WriteStatus.EXECUTION_UNKNOWN
        assert out_to.execution_unknown is True
    finally:
        feed_to.disconnect()

    err_attempts = 0
    errors_golden = load_golden("errors.json")

    def _udapi500_handler(request: httpx.Request) -> httpx.Response:
        nonlocal err_attempts
        err_attempts += 1
        return httpx.Response(200, json=errors_golden["internal_server_ambiguous"])

    feed_500 = UpstoxRequestDataStock(
        environment="live",
        access_token="eyJ.live.token",
        transport=httpx.MockTransport(_udapi500_handler),
    )
    writer_500 = UpstoxDirectWriteProvider(feed_500)
    try:
        g2 = _make_grant(writer_500, client_order_id="u500-01", intent_id="i-500")
        out_500 = writer_500.send_single_write(
            g2,
            "place_order",
            OrderRequest(
                symbol="NSE_EQ|INE669E01016",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("12.90"),
            ),
        )
        assert err_attempts == 1
        assert out_500.status == WriteStatus.EXECUTION_UNKNOWN
        assert out_500.execution_unknown is True
        assert out_500.error_code == "UDAPI100500"
    finally:
        feed_500.disconnect()
