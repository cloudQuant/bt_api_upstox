"""Tests for `UpstoxLiveRouteDriver`, `typed_ports` (Proto3 WS + Portfolio WS), & L2 `BtApi`."""

from __future__ import annotations

import gzip
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import httpx
import pytest
from bt_api_base.contracts.errors import ContractError
from bt_api_base.contracts.models import (
    AmendOrderRequest,
    CancelOrderRequest,
    FillSnapshot,
    OrderBookSnapshot,
    OrderLifecycleStatus,
    OrderRequest,
    OrderSide,
    OrderSnapshot,
    OrderType,
    PositionSnapshot,
    TickerSnapshot,
)
from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

from bt_api_upstox.feeds.stock import UpstoxRequestDataStock
from bt_api_upstox.live_route_driver import UpstoxLiveRouteDriver
from bt_api_upstox.manifest import build_manifest
from bt_api_upstox.typed_ports import (
    build_upstox_ws_subscription_frame,
    create_upstox_account_session_port,
    create_upstox_identity_assurance_port,
    create_upstox_market_session_port,
    create_upstox_order_position_evidence_port,
    create_upstox_stream_port,
    encode_upstox_protobuf_feed_response,
)
from tests.conftest import load_golden, load_golden_text


@dataclass
class _StubRouteConfig:
    account_id: str = "UPX881920"
    environment: str = "paper"
    write_enabled: bool = True
    options: dict[str, str] = field(default_factory=dict)


def _grant_for_driver(
    driver: UpstoxLiveRouteDriver,
    *,
    account_id: str = "UPX881920",
    coid: str = "paper-coid-1",
    intent_id: str = "intent-p1",
) -> WriteAdmissionGrant:
    nid = driver.reserve_native_identity(account_id=account_id, client_order_id=coid)
    return WriteAdmissionGrant(
        intent_id=intent_id,
        route="UPSTOX___STK",
        session_generation=driver.current_session_generation(),
        native_identity=nid,
    )


def test_local_paper_route_driver_resting_limit_amend_fill_and_cancel() -> None:
    manifest = build_manifest()
    desc = manifest.routes["UPSTOX___STK"]
    events: list[tuple[object, bool]] = []

    def _sink(**kwargs: Any) -> None:
        events.append((kwargs["payload"], bool(kwargs.get("allow_coalesce", False))))

    driver = UpstoxLiveRouteDriver(
        manifest=manifest,
        descriptor=desc,
        route_config=_StubRouteConfig(
            environment="paper",
            write_enabled=True,
            options={"initial_equity_inr": "500000"},
        ),
        event_sink=_sink,
    )
    with driver:
        assert driver.active_backend == "local_paper"
        bal0 = driver.fetch_balances("UPX881920")[0]
        assert bal0.available == Decimal("500000")
        assert bal0.venue_extensions["simulated"] is True

        # Seed market at ask=13.00 so BUY LIMIT @ 12.80 rests OPEN (never immediately fake-filled!)
        driver.seed_ticker(
            TickerSnapshot(
                route="UPSTOX___STK",
                symbol="NSE_EQ|INE669E01016",
                last_price=Decimal("12.99"),
                bid_price=Decimal("12.98"),
                ask_price=Decimal("13.00"),
                bid_size=Decimal("500"),
                ask_size=Decimal("500"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        out_place = driver.send_single_write(
            _grant_for_driver(driver, coid="p-ord-1", intent_id="ip-1"),
            "place_order",
            OrderRequest(
                symbol="NSE_EQ|INE669E01016",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("100"),
                quantity_unit="shares",
                price=Decimal("12.80"),
                client_order_id="p-ord-1",
            ),
        )
        assert out_place.status == WriteStatus.SENT
        assert out_place.order is not None
        assert out_place.order.status == OrderLifecycleStatus.OPEN
        assert out_place.order.filled_quantity == Decimal("0")
        assert out_place.order.venue_extensions["simulated"] is True
        assert len(driver.fetch_open_orders("UPX881920")) == 1

        # Amend resting limit to 12.85
        out_amend = driver.send_single_write(
            _grant_for_driver(driver, coid="p-ord-1", intent_id="ip-2"),
            "amend_order",
            AmendOrderRequest(
                symbol="NSE_EQ|INE669E01016",
                client_order_id="p-ord-1",
                new_price=Decimal("12.85"),
            ),
        )
        assert out_amend.order is not None
        assert out_amend.order.price == Decimal("12.85")
        assert out_amend.order.status == OrderLifecycleStatus.OPEN

        # Cross market ask down to 12.85 -> fills resting limit order & updates position!
        driver.seed_ticker(
            TickerSnapshot(
                route="UPSTOX___STK",
                symbol="NSE_EQ|INE669E01016",
                last_price=Decimal("12.85"),
                bid_price=Decimal("12.84"),
                ask_price=Decimal("12.85"),
                bid_size=Decimal("500"),
                ask_size=Decimal("500"),
                observed_at_utc=datetime.now(UTC),
            )
        )
        assert len(driver.fetch_open_orders("UPX881920")) == 0
        positions = driver.fetch_positions("UPX881920")
        assert len(positions) == 1
        assert positions[0].quantity == Decimal("100")
        fills, cur = driver.fetch_fills("UPX881920")
        assert len(fills) == 1
        assert fills[0].price == Decimal("12.85")
        assert cur is not None
        fills_after, _ = driver.fetch_fills("UPX881920", cursor=cur)
        assert len(fills_after) == 0

        # Place another resting order and cancel it
        driver.send_single_write(
            _grant_for_driver(driver, coid="p-ord-2", intent_id="ip-3"),
            "place_order",
            OrderRequest(
                symbol="NSE_EQ|INE669E01016",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("50"),
                quantity_unit="shares",
                price=Decimal("12.00"),
                client_order_id="p-ord-2",
            ),
        )
        out_cancel = driver.send_single_write(
            _grant_for_driver(driver, coid="p-ord-2", intent_id="ip-4"),
            "cancel_order",
            CancelOrderRequest(symbol="NSE_EQ|INE669E01016", client_order_id="p-ord-2"),
        )
        assert out_cancel.order is not None
        assert out_cancel.order.status == OrderLifecycleStatus.CANCELED
        summary = driver.get_account_summary("UPX881920")
        assert summary.valuation_currency == "INR"
        assert len(events) >= 3


def test_remote_venue_live_route_driver_all_11_plus_methods_and_prod_guard() -> None:
    manifest = build_manifest()
    desc = manifest.routes["UPSTOX___STK"]

    with pytest.raises(ContractError, match="allow_production_write"):
        UpstoxLiveRouteDriver(
            manifest=manifest,
            descriptor=desc,
            route_config=_StubRouteConfig(environment="live", write_enabled=True),
        )

    def _handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/market-quote/instruments/exchange/NSE.json.gz":
            return httpx.Response(
                200,
                content=gzip.compress(load_golden_text("instruments_sample.json").encode("utf-8")),
            )
        if path == "/v2/market-quote/quotes":
            return httpx.Response(200, json=load_golden("full_market_quote.json"))
        if path.startswith("/v2/historical-candle/"):
            return httpx.Response(200, json=load_golden("historical_daily.json"))
        if path == "/v2/user/get-funds-and-margin":
            return httpx.Response(200, json=load_golden("funds_and_margin.json"))
        if path == "/v2/portfolio/short-term-positions":
            return httpx.Response(200, json=load_golden("positions.json"))
        if path == "/v2/portfolio/long-term-holdings":
            return httpx.Response(200, json=load_golden("holdings.json"))
        if path == "/v2/order/retrieve-all":
            return httpx.Response(200, json=load_golden("order_book.json"))
        if path == "/v2/order/trades/get-trades-for-day":
            return httpx.Response(200, json=load_golden("trades_for_day.json"))
        if path == "/v2/order/details":
            return httpx.Response(200, json=load_golden("order_details.json"))
        if path == "/v2/order/history":
            return httpx.Response(200, json=load_golden("order_history.json"))
        raise AssertionError(f"Unhandled path: {path}")

    feed = UpstoxRequestDataStock(
        environment="live",
        access_token="eyJ.live.token",
        user_id="UPX881920",
        transport=httpx.MockTransport(_handler),
    )
    driver = UpstoxLiveRouteDriver(
        manifest=manifest,
        descriptor=desc,
        route_config=_StubRouteConfig(environment="live", write_enabled=True),
        feed=feed,
    )
    with driver:
        assert driver.active_backend == "venue_live"
        assert driver.subscribe_symbols_batch(["NSE_EQ|INE669E01016"]) == ("NSE_EQ|INE669E01016",)

        spec = driver.get_instrument_spec("NSE_EQ|INE669E01016", force_refresh=True)
        assert spec.tick_size == Decimal("0.01")

        tk = driver.get_ticker("NSE_EQ|INE669E01016")
        assert tk.last_price == Decimal("12.97")
        assert tk.bid_price == Decimal("12.96")
        assert tk.ask_price == Decimal("12.98")

        ob = driver.get_orderbook("NSE_EQ|INE669E01016", depth=5)
        assert ob.bids[0] == (Decimal("12.96"), Decimal("2000"))
        assert ob.asks[0] == (Decimal("12.98"), Decimal("1500"))

        bars = driver.get_bars("NSE_EQ|INE669E01016", "1d", limit=3)
        assert len(bars) == 3
        assert bars[-1].close == Decimal("12.97")

        bals = driver.fetch_balances("UPX881920")
        assert bals[0].available == Decimal("334999.50")
        acct = driver.get_account_summary("UPX881920")
        assert acct.equity == Decimal("350000.00")

        positions = driver.fetch_positions("UPX881920")
        assert len(positions) == 1
        assert positions[0].symbol == "NSE_EQ|INE669E01016"

        holdings = driver.fetch_holdings("UPX881920")
        assert len(holdings) == 2
        assert holdings[0].quantity == Decimal("10")

        open_orders = driver.fetch_open_orders("UPX881920")
        assert len(open_orders) == 2

        fills, cursor = driver.fetch_fills("UPX881920")
        assert len(fills) == 1
        assert fills[0].fill_id == "50091502"
        assert cursor is not None

        ord_by_id = driver.get_order("UPX881920", "NSE_EQ|INE002A01018", order_id="240108010445132")
        assert ord_by_id is not None
        assert ord_by_id.status == OrderLifecycleStatus.FILLED

        ord_by_tag = driver.get_order(
            "UPX881920", "NSE_EQ|INE669E01016", client_order_id="upx-coid-001"
        )
        assert ord_by_tag is not None
        assert ord_by_tag.order_id == "240108010445130"

        hot = driver.export_hot_state()
        assert hot["execution_backend"] == "venue_live"
        assert driver.raw_target() is feed


def test_typed_ports_proto3_market_ws_portfolio_ws_and_assurance_ports() -> None:
    sub_bytes = build_upstox_ws_subscription_frame(
        ["NSE_EQ|INE669E01016", "NSE_INDEX|Nifty 50"],
        mode="full",
        method="sub",
        guid="guid123",
    )
    assert b'"method":"sub"' in sub_bytes
    assert b'"mode":"full"' in sub_bytes
    with pytest.raises(ContractError, match="50"):
        build_upstox_ws_subscription_frame(
            [f"NSE_FO|{10000 + i}" for i in range(51)],
            mode="full_d30",
        )

    stream = create_upstox_stream_port(account_id="UPX881920")
    stream.start()
    assert stream.is_healthy is True
    topics = stream.subscribe(["full:NSE_EQ|INE669E01016", "order", "position"])
    assert "full:NSE_EQ|INE669E01016" in topics

    proto_pkt = encode_upstox_protobuf_feed_response(
        {
            "NSE_EQ|INE669E01016": {
                "fullFeed": {
                    "marketFF": {
                        "ltpc": {
                            "ltp": 12.97,
                            "ltt": 1763027100000,
                            "ltq": 250,
                            "cp": 12.81,
                        },
                        "marketLevel": {
                            "bidAskQuote": [
                                {"bidQ": 2000, "bidP": 12.96, "askQ": 1500, "askP": 12.98},
                                {"bidQ": 2500, "bidP": 12.95, "askQ": 3100, "askP": 12.99},
                            ]
                        },
                    }
                }
            }
        },
        feed_type=1,
        current_ts=1763027100100,
    )
    mkt_envs = stream.ingest_market_feed_protobuf(proto_pkt)
    assert len(mkt_envs) == 2
    assert mkt_envs[0].coalesceable is True
    assert isinstance(mkt_envs[0].payload, TickerSnapshot)
    assert mkt_envs[0].payload.last_price == Decimal("12.97")
    assert isinstance(mkt_envs[1].payload, OrderBookSnapshot)
    assert mkt_envs[1].payload.bids[0] == (Decimal("12.96"), Decimal("2000"))

    ws_golden = load_golden("portfolio_stream_ws.json")
    ord_envs = stream.ingest_portfolio_stream_json(ws_golden["order_update"])
    assert len(ord_envs) == 2
    assert all(e.coalesceable is False for e in ord_envs)
    assert isinstance(ord_envs[0].payload, OrderSnapshot)
    assert isinstance(ord_envs[1].payload, FillSnapshot)
    assert ord_envs[1].payload.quantity == Decimal("60")

    pos_envs = stream.ingest_portfolio_stream_json(ws_golden["position_update"])
    assert len(pos_envs) == 1
    assert isinstance(pos_envs[0].payload, PositionSnapshot)

    page = stream.poll_events(after_sequence=0, limit=10)
    assert len(page.events) == 5

    def _handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/v2/user/profile":
            return httpx.Response(200, json=load_golden("profile.json"))
        if path == "/v2/market/status/NSE":
            return httpx.Response(
                200,
                json={"status": "success", "data": {"exchange": "NSE", "status": "NORMAL_OPEN"}},
            )
        if path == "/v2/order/retrieve-all":
            return httpx.Response(200, json=load_golden("order_book.json"))
        if path == "/v2/portfolio/short-term-positions":
            return httpx.Response(200, json=load_golden("positions.json"))
        raise AssertionError(f"Unhandled path: {path}")

    feed = UpstoxRequestDataStock(
        environment="live",
        access_token="eyJ.live.token",
        user_id="UPX881920",
        transport=httpx.MockTransport(_handler),
    )
    try:
        acct_port = create_upstox_account_session_port(feed)
        assert acct_port.verify_once() is True
        assert acct_port.is_ready() is True

        mkt_port = create_upstox_market_session_port(feed, stream)
        assert mkt_port.is_market_ready() is True
        assert mkt_port.verify_exchange_open("NSE") is True

        id_port = create_upstox_identity_assurance_port(feed, account_id="UPX881920")
        assert id_port.verify_account_identity("UPX881920", "live") is True
        assert id_port.verify_account_identity("UPX881920", "paper") is False

        ev_port = create_upstox_order_position_evidence_port(feed, account_id="UPX881920")
        assert ev_port.has_authoritative_cut("UPX881920") is True
    finally:
        stream.stop()
        feed.disconnect()


def test_l2_bt_api_discovery_and_paper_session_integration() -> None:
    bt_api_py = pytest.importorskip("bt_api_py")
    from bt_api_py.config import BtApiConfig, RouteConfig
    from bt_api_py.discovery import PluginCatalog

    catalog = PluginCatalog((build_manifest(),))
    assert catalog.list_routes() == ("UPSTOX___STK",)

    cfg = BtApiConfig(
        write_enabled=True,
        routes=(
            RouteConfig(
                route="UPSTOX___STK",
                account_id="UPX881920",
                environment="paper",
                driver_mode="live",
                write_enabled=True,
                options={"initial_equity_inr": "250000"},
            ),
        ),
    )
    api = bt_api_py.BtApi(cfg, catalog=catalog)
    with api:
        summary = api.get_account_summary("UPSTOX___STK")
        assert summary.valuation_currency == "INR"
        assert summary.equity == Decimal("250000")

        placed = api.place_order(
            "UPSTOX___STK",
            OrderRequest(
                symbol="NSE_EQ|INE669E01016",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("10.00"),
                client_order_id="l2-upx-1",
            ),
        )
        assert placed.status == WriteStatus.SENT
        assert placed.order is not None
        assert placed.order.status == OrderLifecycleStatus.OPEN
        canceled = api.cancel_all_orders("UPSTOX___STK", scope="account_wide")
        assert len(canceled) == 1
        assert canceled[0].order is not None
        assert canceled[0].order.status == OrderLifecycleStatus.CANCELED
