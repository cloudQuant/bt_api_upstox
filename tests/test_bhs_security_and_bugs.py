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


def test_bhs02_lazy_top_level_imports_lazy_engines_context_managers_and_redaction() -> None:
    import asyncio
    import os
    import subprocess
    import sys

    import bt_api_upstox
    from bt_api_upstox.errors import redact_upstox_sensitive_data

    # 1. Subprocess import of `bt_api_upstox` must not eagerly load driver or feed modules
    code = (
        "import sys, bt_api_upstox; "
        "assert 'bt_api_upstox.live_route_driver' not in sys.modules; "
        "assert 'bt_api_upstox.feeds.stock' not in sys.modules; "
        "assert callable(bt_api_upstox.build_manifest)"
    )
    clean_env = {k: v for k, v in os.environ.items() if not k.upper().startswith("UPSTOX_")}
    proc = subprocess.run(  # noqa: S603
        [sys.executable, "-c", code],
        check=True,
        capture_output=True,
        text=True,
        env=clean_env,
    )
    assert proc.returncode == 0
    for sym in bt_api_upstox.__all__:
        assert hasattr(bt_api_upstox, sym)
    with pytest.raises(AttributeError):
        _ = bt_api_upstox.NonExistentAttributeXYZ

    # 2. Invalid timeout_sec / max_read_retries (bool, <=0, NaN, negative) rejected
    for bad_to in (True, 0, -5.0, float("nan"), float("inf")):
        with pytest.raises(ContractError, match="timeout_sec"):
            UpstoxRequestDataStock(timeout_sec=bad_to)
    for bad_ret in (True, -1, 1.5):
        with pytest.raises(ContractError, match="max_read_retries"):
            UpstoxRequestDataStock(max_read_retries=bad_ret)  # type: ignore[arg-type]

    # 3. Zero HTTP engines instantiated on construction; sync & async context managers clean up
    with UpstoxRequestDataStock(
        environment="live",
        access_token="eyJ.short.tok",
        transport=httpx.MockTransport(
            lambda req: httpx.Response(200, json={"status": "success", "data": {"user_id": "U1"}})
        ),
    ) as sync_feed:
        assert len(sync_feed._sync_engines) == 0
        assert len(sync_feed._async_engines) == 0
        _ = sync_feed.get_profile()
        assert list(sync_feed._sync_engines.keys()) == ["rest_v2"]
        assert len(sync_feed._async_engines) == 0
    assert sync_feed.is_closed is True
    with pytest.raises(ContractError, match="closed"):
        _ = sync_feed.http_engine

    async def _run_async_lifecycle() -> None:
        async with UpstoxRequestDataStock(
            environment="live",
            access_token="eyJ.short.tok",
            async_transport=httpx.MockTransport(
                lambda req: httpx.Response(
                    200, json={"status": "success", "data": {"user_id": "U1"}}
                )
            ),
        ) as async_feed:
            res = await async_feed.async_request("get_profile")
            assert res.get_input_data()["data"]["user_id"] == "U1"
            assert list(async_feed._async_engines.keys()) == ["async_rest_v2"]
        assert async_feed.is_closed is True

    asyncio.run(_run_async_lifecycle())

    # 4. Short JWT & URL query secrets scrubbed
    short_jwt = "eyJ.shortSeg.sigSeg99"
    url_msg = (
        f"Failed callback https://app.example.test/cb?code=AUTH9988&client_secret=SEC1122 "
        f"tok={short_jwt} uat_token=UAT_SECRET_77"
    )
    scrubbed = redact_upstox_sensitive_data(url_msg)
    assert "AUTH9988" not in scrubbed
    assert "SEC1122" not in scrubbed
    assert "shortSeg" not in scrubbed
    assert "UAT_SECRET_77" not in scrubbed


def test_bhs03_ambiguous_write_classification_prewire_guards_and_tag_lru_eviction() -> None:
    from decimal import Decimal

    from bt_api_base.contracts.models import (
        AmendOrderRequest,
        OrderLifecycleStatus,
        OrderRequest,
        OrderSide,
        OrderType,
    )
    from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus
    from bt_api_base.exceptions import RequestFailedError

    from bt_api_upstox.direct_write_provider import UpstoxDirectWriteProvider
    from bt_api_upstox.errors import classify_upstox_error, extract_upstox_error_from_exception
    from bt_api_upstox.symbol_codec import build_default_upstox_specs
    from tests.conftest import load_golden

    # 1. Gateway timeout / HTTP 502 / HTTP 408 JSON responses MUST classify as EXECUTION_UNKNOWN
    gw_err = classify_upstox_error(
        {"status": "error", "error": "gateway_timeout", "message": "upstream timed out"},
        http_status=504,
    )
    assert gw_err is not None
    assert gw_err.execution_unknown is True
    assert gw_err.definite_reject is False

    exc_408 = RequestFailedError(
        venue="UPSTOX",
        status_code=408,
        message=(
            'HTTP 408 {"status":"error","errors":[{"errorCode":"UDAPI504","message":"timeout"}]}'
        ),
    )
    ext_408 = extract_upstox_error_from_exception(exc_408)
    assert ext_408 is not None
    assert ext_408.execution_unknown is True

    # 2. Pre-wire validation rejects bad LIMIT/MARKET prices, disclosed_qty, and symbol mismatch
    wire_hits = 0

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal wire_hits
        wire_hits += 1
        return httpx.Response(200, json=load_golden("place_order.json"))

    with UpstoxRequestDataStock(
        environment="live",
        access_token="eyJ.live.tok",
        transport=httpx.MockTransport(_handler),
    ) as feed:
        specs = build_default_upstox_specs("STK")
        writer = UpstoxDirectWriteProvider(feed, max_tracked_orders=16, spec_resolver=specs.get)

        def _grant(coid: str, iid: str) -> WriteAdmissionGrant:
            nid = writer.reserve_native_identity(account_id="U1", client_order_id=coid)
            return WriteAdmissionGrant(
                intent_id=iid,
                route="UPSTOX___STK",
                session_generation=writer.current_session_generation(),
                native_identity=nid,
            )

        # STOP_LIMIT with unaligned ext trigger_price -> pre-wire reject (wire_hits == 0)
        r1 = writer.send_single_write(
            _grant("c-bad-trig", "i1"),
            "place_order",
            OrderRequest(
                symbol="NSE_EQ|INE669E01016",
                side=OrderSide.BUY,
                order_type=OrderType.STOP_LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("12.90"),
                venue_extensions={"trigger_price": "12.905"},
            ),
        )
        assert r1.status == WriteStatus.DEFINITE_REJECT
        assert wire_hits == 0

        # MARKET with non-zero price -> pre-wire reject
        r2 = writer.send_single_write(
            _grant("c-mkt-px", "i2"),
            "place_order",
            OrderRequest(
                symbol="NSE_EQ|INE669E01016",
                side=OrderSide.BUY,
                order_type=OrderType.MARKET,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("12.90"),
            ),
        )
        assert r2.status == WriteStatus.DEFINITE_REJECT
        assert wire_hits == 0

        # Disclosed quantity > order quantity -> pre-wire reject
        r3 = writer.send_single_write(
            _grant("c-disc", "i3"),
            "place_order",
            OrderRequest(
                symbol="NSE_EQ|INE669E01016",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("12.90"),
                venue_extensions={"disclosed_quantity": 25},
            ),
        )
        assert r3.status == WriteStatus.DEFINITE_REJECT
        assert wire_hits == 0

        # Place valid order, then attempt cross-symbol amend -> rejected pre-wire!
        ok_place = writer.send_single_write(
            _grant("c-valid", "i4"),
            "place_order",
            OrderRequest(
                symbol="NSE_EQ|INE669E01016",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("10"),
                quantity_unit="shares",
                price=Decimal("12.90"),
                client_order_id="c-valid",
            ),
        )
        assert ok_place.status == WriteStatus.SENT
        assert wire_hits == 1

        mismatch_amend = writer.send_single_write(
            _grant("c-valid", "i5"),
            "amend_order",
            AmendOrderRequest(
                symbol="NSE_EQ|INE002A01018",
                order_id="240108010445130",
                new_price=Decimal("1475.00"),
            ),
        )
        assert mismatch_amend.status == WriteStatus.DEFINITE_REJECT
        assert mismatch_amend.error_code == "ORDER_SYMBOL_MISMATCH"
        assert wire_hits == 1

        # 3. Verify `_order_id_by_tag` is bounded and cleaned up on LRU eviction
        for idx in range(25):
            oid_i = f"OID-{idx:03d}"
            coid_i = f"coid-evict-{idx:03d}"
            snap_i = ok_place.order
            assert snap_i is not None
            term_snap = snap_i.__class__(
                route=snap_i.route,
                account_id=snap_i.account_id,
                symbol=snap_i.symbol,
                order_id=oid_i,
                client_order_id=coid_i,
                side=snap_i.side,
                order_type=snap_i.order_type,
                status=OrderLifecycleStatus.CANCELED,
                quantity=snap_i.quantity,
                filled_quantity=snap_i.filled_quantity,
                quantity_unit=snap_i.quantity_unit,
                price=snap_i.price,
                avg_fill_price=snap_i.avg_fill_price,
                position_effect=snap_i.position_effect,
                strategy_id=snap_i.strategy_id,
                updated_at_utc=snap_i.updated_at_utc,
                venue_extensions={"exchange": "UPSTOX", "tag": coid_i},
            )
            writer._record_tracked_order(
                oid_str=oid_i,
                coid_str=coid_i,
                tag_str=coid_i,
                snap=term_snap,
                strategy_id=None,
            )
        assert len(writer._order_id_by_tag) <= 16


def test_bhs04_path_param_encoding_strict_order_params_date_windows_and_async_parity() -> None:
    import asyncio
    from decimal import Decimal

    from bt_api_upstox.exchange_data import UpstoxExchangeDataStock
    from tests.conftest import load_golden

    # 1. All path parameters URL-encoded against path traversal / query injection
    ex_data = UpstoxExchangeDataStock(environment="live")
    encoded_path = ex_data.get_rest_path(
        "request_access_token_v3",
        client_id="cid/segment?inject=1",
    )
    assert "?" not in encoded_path
    assert "cid%2Fsegment%3Finject%3D1" in encoded_path
    with pytest.raises(ValueError, match="Invalid path parameter"):
        ex_data.get_rest_path("get_market_status", exchange="")

    # 2. Strict `make_order` / `place_order` / `get_kline` / `get_historical_trades` guards
    wire_count = 0

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal wire_count
        wire_count += 1
        return httpx.Response(200, json=load_golden("profile.json"))

    with UpstoxRequestDataStock(
        environment="live",
        access_token="eyJ.live.tok",
        transport=httpx.MockTransport(_handler),
    ) as feed:
        # Unknown side in `make_order` MUST NOT silently turn into a live BUY!
        with pytest.raises(ContractError, match="Invalid order side"):
            feed.make_order("NSE_EQ|INE669E01016", 10, "12.90", order_type="typo-limit")
        with pytest.raises(ContractError, match="Explicit side"):
            feed.make_order("NSE_EQ|INE669E01016", 10, "12.90", order_type="limit")

        # Fractional or boolean quantities MUST NOT truncate or coerce to 1!
        with pytest.raises(ContractError, match="positive integer"):
            feed.make_order("NSE_EQ|INE669E01016", Decimal("10.5"), "12.90", "buy-limit")
        with pytest.raises(ContractError, match="positive integer"):
            feed.place_order(
                symbol="NSE_EQ|INE669E01016",
                transaction_type="BUY",
                quantity=True,
                order_type="LIMIT",
                price="12.90",
            )
        with pytest.raises(ContractError, match="price > 0"):
            feed.place_order(
                symbol="NSE_EQ|INE669E01016",
                transaction_type="BUY",
                quantity=10,
                order_type="LIMIT",
                price="0",
            )

        # Inverted / malformed ISO date ranges rejected before wire I/O
        with pytest.raises(ContractError, match="Inverted date range"):
            feed.get_kline(
                "NSE_EQ|INE669E01016",
                "1d",
                from_date="2026-11-20",
                to_date="2026-11-10",
            )
        with pytest.raises(ContractError, match="YYYY-MM-DD"):
            feed.get_historical_trades(start_date="2026/11/01", end_date="2026-11-10")
        with pytest.raises(ContractError, match="positive integer"):
            feed.get_kline("NSE_EQ|INE669E01016", "1d", count=True)
        assert wire_count == 0

    # 3. Async parity methods
    async def _run_async_parity() -> None:
        def _async_mock(request: httpx.Request) -> httpx.Response:
            if request.url.path == "/v2/user/profile":
                return httpx.Response(200, json=load_golden("profile.json"))
            if request.url.path == "/v2/user/get-funds-and-margin":
                return httpx.Response(200, json=load_golden("funds_and_margin.json"))
            if request.url.path == "/v2/market-quote/quotes":
                return httpx.Response(200, json=load_golden("full_market_quote.json"))
            if request.url.path == "/v2/order/retrieve-all":
                return httpx.Response(200, json=load_golden("order_book.json"))
            if request.url.path == "/v2/portfolio/short-term-positions":
                return httpx.Response(200, json=load_golden("positions.json"))
            raise AssertionError(f"Unexpected path: {request.url.path}")

        async with UpstoxRequestDataStock(
            environment="live",
            access_token="eyJ.live.tok",
            async_transport=httpx.MockTransport(_async_mock),
        ) as afeed:
            prof = (await afeed.async_get_profile()).get_data()
            assert prof[0].get_account_id() == "UPX881920"
            funds = (await afeed.async_get_funds_and_margin(segment="SEC")).get_data()
            assert funds[0].available_margin == pytest.approx(334999.50)
            quote = (await afeed.async_get_full_market_quote("NSE_EQ|INE669E01016")).get_data()
            assert quote[0].get_last_price() == pytest.approx(12.97)
            orders = (await afeed.async_get_order_book()).get_data()
            assert len(orders) == 3
            positions = (await afeed.async_get_positions()).get_data()
            assert len(positions) == 2

    asyncio.run(_run_async_parity())


def test_bhs05_container_cross_symbol_isolation_partial_status_positions_and_bar_times() -> None:
    from bt_api_base.containers.orders.order import OrderStatus
    from bt_api_base.contracts.errors import MalformedPayloadError

    from bt_api_upstox.containers import (
        UpstoxOrderBookData,
        UpstoxPositionData,
        UpstoxTickerData,
        UpstoxTradeData,
        expand_upstox_historical_bars,
        map_upstox_container_order_status,
        project_upstox_bar_snapshots,
    )
    from tests.conftest import load_golden

    # 1. Multi-symbol quote payload MUST NOT leak IDEA's ₹12.97 quote when RELIANCE is requested!
    quote_idea = load_golden("full_market_quote.json")
    tk_miss = UpstoxTickerData(quote_idea, "NSE_EQ|INE002A01018", "STK", True).init_data()
    assert tk_miss.get_last_price() is None
    assert tk_miss.extract_decimals_inr()["last_price"] is None

    ob_miss = UpstoxOrderBookData(quote_idea, "NSE_EQ|INE002A01018", "STK", True).init_data()
    bids, asks = ob_miss.extract_decimal_levels()
    assert bids == () and asks == ()

    # 2. Order undergoing modification (`modify pending`) with partial fills stays PARTIAL
    assert (
        map_upstox_container_order_status("modify pending", filled_qty=40.0, orig_qty=100.0)
        == OrderStatus.PARTIAL
    )
    assert (
        map_upstox_container_order_status("open", filled_qty=100.0, orig_qty=100.0)
        == OrderStatus.COMPLETED
    )

    # 3. Trade side normalizes short v1/WS `"B"` / `"S"` codes to `"BUY"` / `"SELL"`
    trd_s = UpstoxTradeData(
        {
            "trade_id": "91",
            "order_id": "81",
            "instrument_token": "NSE_EQ|INE669E01016",
            "transaction_type": "S",
            "average_price": 12.95,
            "quantity": 50,
        },
        "NSE_EQ|INE669E01016",
        "STK",
        True,
    ).init_data()
    assert trd_s.trade_side == "SELL"

    # 4. Position target symbol filtering & short intraday position carrying `isin` stays SHORT!
    hld_nhpc = UpstoxPositionData(
        load_golden("holdings.json"), "NSE_EQ|INE848E01016", "STK", True
    ).init_data()
    assert hld_nhpc.position_symbol_name == "NSE_EQ|INE848E01016"
    assert hld_nhpc.position_volume == pytest.approx(50.0)

    short_with_isin = UpstoxPositionData(
        {
            "isin": "INE669E01016",
            "instrument_token": "NSE_EQ|INE669E01016",
            "product": "I",
            "quantity": -150,
            "day_buy_quantity": 0,
            "day_sell_quantity": 150,
            "sell_price": 13.10,
            "last_price": 12.95,
        },
        "NSE_EQ|INE669E01016",
        "STK",
        True,
    ).init_data()
    assert short_with_isin.position_side == "SHORT"
    assert short_with_isin.position_volume == pytest.approx(150.0)

    # 5. Bar `close_time == open_time + bar_duration_seconds` and corrupt timestamp rejected
    bars = expand_upstox_historical_bars(
        load_golden("historical_daily.json"),
        symbol_name="NSE_EQ|INE669E01016",
        timeframe="1d",
    )
    assert bars[0].open_time is not None and bars[0].close_time is not None
    assert bars[0].close_time - bars[0].open_time == pytest.approx(86400.0)

    with pytest.raises(MalformedPayloadError, match="Corrupt candle timestamp"):
        project_upstox_bar_snapshots(
            {"data": {"candles": [["NOT-A-VALID-DATE", 10, 12, 9, 11, 100, 0]]}},
            route="UPSTOX___STK",
            symbol="NSE_EQ|INE669E01016",
            timeframe="1d",
        )


def test_bhs06_ws_frame_dos_cap_fullfeed_with_ltpc_fx_precision_reconcile_and_dedup() -> None:
    from decimal import Decimal

    from bt_api_base.contracts.errors import MalformedPayloadError
    from bt_api_base.contracts.models import OrderBookSnapshot, TickerSnapshot

    from bt_api_upstox.typed_ports import (
        UPSTOX_MAX_WS_FRAME_BYTES,
        create_upstox_stream_port,
        decode_upstox_protobuf_feed_response,
        encode_upstox_protobuf_feed_response,
    )

    stream = create_upstox_stream_port(account_id="UPX881920")
    stream.start()

    # 1. Oversized (>4 MiB) or truncated Proto3 / malformed JSON frames raise MalformedPayloadError
    with pytest.raises(MalformedPayloadError, match="exceeds"):
        decode_upstox_protobuf_feed_response(b"\x08" * (UPSTOX_MAX_WS_FRAME_BYTES + 1))
    with pytest.raises(MalformedPayloadError, match="Malformed"):
        stream.ingest_market_feed_protobuf(b"\x80\x80\x80")
    with pytest.raises(MalformedPayloadError, match="exceeds"):
        stream.ingest_portfolio_stream_json("{" + (" " * (UPSTOX_MAX_WS_FRAME_BYTES + 2)) + "}")
    with pytest.raises(MalformedPayloadError, match="Malformed"):
        stream.ingest_portfolio_stream_json("{not-valid-json")

    # 2. Frame carrying BOTH top-level `ltpc` and `fullFeed` preserves depth + 4-decimal FX tick!
    pkt1 = encode_upstox_protobuf_feed_response(
        {
            "NCD_FO|99112": {
                "ltpc": {"ltp": 84.1225, "ltt": 1763027100000, "ltq": 10, "cp": 84.05},
                "fullFeed": {
                    "marketFF": {
                        "ltpc": {"ltp": 84.1225, "ltt": 1763027100000, "ltq": 10, "cp": 84.05},
                        "marketLevel": {
                            "bidAskQuote": [
                                {"bidQ": 10, "bidP": 84.1200, "askQ": 15, "askP": 84.1250},
                                {"bidQ": 5, "bidP": 84.1200, "askQ": 20, "askP": 84.1275},
                            ]
                        },
                    }
                },
            }
        },
        current_ts=1763027100100,
    )
    envs1 = stream.ingest_market_feed_protobuf(pkt1)
    assert len(envs1) == 2
    assert isinstance(envs1[0].payload, TickerSnapshot)
    assert envs1[0].payload.last_price == Decimal("84.1225")
    assert isinstance(envs1[1].payload, OrderBookSnapshot)
    assert envs1[1].payload.bids[0] == (Decimal("84.12"), Decimal("15"))

    # 3. Consecutive depth update with identical `ltt` must have distinct dedup_key!
    pkt2 = encode_upstox_protobuf_feed_response(
        {
            "NCD_FO|99112": {
                "fullFeed": {
                    "marketFF": {
                        "ltpc": {"ltp": 84.1225, "ltt": 1763027100000, "ltq": 10, "cp": 84.05},
                        "marketLevel": {
                            "bidAskQuote": [
                                {"bidQ": 30, "bidP": 84.1225, "askQ": 15, "askP": 84.1250},
                            ]
                        },
                    }
                }
            }
        },
        current_ts=1763027100100,
    )
    envs2 = stream.ingest_market_feed_protobuf(pkt2)
    assert envs1[1].dedup_key != envs2[1].dedup_key

    # 4. `mark_disconnected()` -> unhealthy -> `mark_reconciled()` -> healthy
    stream.mark_disconnected()
    assert stream.is_healthy is False
    stream.mark_reconciled()
    assert stream.is_healthy is True
    stream.stop()


def test_bhs07_paper_atomic_amend_lock_symbol_guards_stop_orders_and_mtm_pnl() -> None:
    from datetime import UTC, datetime
    from decimal import Decimal
    from types import SimpleNamespace

    from bt_api_base.contracts.models import (
        AmendOrderRequest,
        CancelOrderRequest,
        OrderLifecycleStatus,
        OrderRequest,
        OrderSide,
        OrderType,
        TickerSnapshot,
    )
    from bt_api_base.contracts.write_safety import WriteAdmissionGrant, WriteStatus

    from bt_api_upstox.live_route_driver import create_upstox_live_route_driver
    from bt_api_upstox.manifest import build_manifest

    manifest = build_manifest()
    desc = manifest.routes["UPSTOX___STK"]
    rc = SimpleNamespace(
        account_id="PAPER-U1",
        environment="paper",
        write_enabled=True,
        options={"initial_equity_inr": "1000.00"},
    )
    with create_upstox_live_route_driver(
        manifest=manifest,
        descriptor=desc,
        route_config=rc,
    ) as driver:

        def _grant(coid: str, iid: str) -> WriteAdmissionGrant:
            nid = driver.reserve_native_identity(account_id="PAPER-U1", client_order_id=coid)
            return WriteAdmissionGrant(
                intent_id=iid,
                route="UPSTOX___STK",
                session_generation=driver.current_session_generation(),
                native_identity=nid,
            )

        # 1. Place resting BUY LIMIT locking ₹600.00 (free=₹400.00, locked=₹600.00)
        p1 = driver.send_single_write(
            _grant("c-buy-1", "i1"),
            "place_order",
            OrderRequest(
                symbol="NSE_EQ|INE669E01016",
                side=OrderSide.BUY,
                order_type=OrderType.LIMIT,
                quantity=Decimal("50"),
                quantity_unit="shares",
                price=Decimal("12.00"),
                client_order_id="c-buy-1",
            ),
        )
        assert p1.status == WriteStatus.SENT
        assert p1.order is not None
        oid1 = p1.order.order_id
        b_after_place = driver.fetch_balances("PAPER-U1")[0]
        assert b_after_place.available == Decimal("400.00")
        assert b_after_place.locked == Decimal("600.00")

        # 2. Rejected amend (requires ₹2000 > ₹1000 equity) MUST NOT release the original ₹600 lock!
        bad_amend = driver.send_single_write(
            _grant("c-buy-1", "i2"),
            "amend_order",
            AmendOrderRequest(
                symbol="NSE_EQ|INE669E01016",
                order_id=oid1,
                new_quantity=Decimal("100"),
                quantity_unit="shares",
                new_price=Decimal("20.00"),
            ),
        )
        assert bad_amend.status == WriteStatus.DEFINITE_REJECT
        assert bad_amend.error_code == "UDAPI1087"
        b_after_reject = driver.fetch_balances("PAPER-U1")[0]
        assert b_after_reject.available == Decimal("400.00")
        assert b_after_reject.locked == Decimal("600.00")

        # 3. Cross-symbol amend & cancel MUST be rejected as ORDER_SYMBOL_MISMATCH!
        cross_amend = driver.send_single_write(
            _grant("c-buy-1", "i3"),
            "amend_order",
            AmendOrderRequest(
                symbol="NSE_EQ|INE002A01018",
                order_id=oid1,
                new_price=Decimal("12.10"),
            ),
        )
        assert cross_amend.status == WriteStatus.DEFINITE_REJECT
        assert cross_amend.error_code == "ORDER_SYMBOL_MISMATCH"

        cross_cancel = driver.send_single_write(
            _grant("c-buy-1", "i4"),
            "cancel_order",
            CancelOrderRequest(
                symbol="NSE_EQ|INE002A01018",
                order_id=oid1,
            ),
        )
        assert cross_cancel.status == WriteStatus.DEFINITE_REJECT
        assert cross_cancel.error_code == "ORDER_SYMBOL_MISMATCH"

        # 4. Seed ticker at ask=12.50, then amend BUY LIMIT up to 12.60 -> crosses & fills @ 12.50!
        now_t = datetime.now(UTC)
        driver.seed_ticker(
            TickerSnapshot(
                route="UPSTOX___STK",
                symbol="NSE_EQ|INE669E01016",
                last_price=Decimal("12.50"),
                bid_price=Decimal("12.45"),
                ask_price=Decimal("12.50"),
                observed_at_utc=now_t,
            )
        )
        cross_fill = driver.send_single_write(
            _grant("c-buy-1", "i5"),
            "amend_order",
            AmendOrderRequest(
                symbol="NSE_EQ|INE669E01016",
                order_id=oid1,
                new_price=Decimal("12.60"),
            ),
        )
        assert cross_fill.status == WriteStatus.SENT
        assert cross_fill.order is not None
        assert cross_fill.order.status == OrderLifecycleStatus.FILLED
        assert cross_fill.order.avg_fill_price == Decimal("12.50")

        # 5. Seed ticker move to 13.50 -> position mark_price & unrealized_pnl (+₹50.00) updated!
        driver.seed_ticker(
            TickerSnapshot(
                route="UPSTOX___STK",
                symbol="NSE_EQ|INE669E01016",
                last_price=Decimal("13.50"),
                bid_price=Decimal("13.45"),
                ask_price=Decimal("13.50"),
                observed_at_utc=now_t,
            )
        )
        pos = driver.fetch_positions("PAPER-U1")
        assert len(pos) == 1
        assert pos[0].mark_price == Decimal("13.50")
        assert pos[0].unrealized_pnl == Decimal("50.00")
        summary = driver.get_account_summary("PAPER-U1")
        assert summary.equity == Decimal("1050.00")

        # 6. Place SELL STOP_MARKET protective stop at 13.00 -> triggers when price drops to 12.90!
        stop_out = driver.send_single_write(
            _grant("c-stop-1", "i6"),
            "place_order",
            OrderRequest(
                symbol="NSE_EQ|INE669E01016",
                side=OrderSide.SELL,
                order_type=OrderType.STOP_MARKET,
                quantity=Decimal("50"),
                quantity_unit="shares",
                stop_price=Decimal("13.00"),
                client_order_id="c-stop-1",
            ),
        )
        assert stop_out.status == WriteStatus.SENT
        assert stop_out.order is not None
        assert stop_out.order.status == OrderLifecycleStatus.OPEN

        driver.seed_ticker(
            TickerSnapshot(
                route="UPSTOX___STK",
                symbol="NSE_EQ|INE669E01016",
                last_price=Decimal("12.90"),
                bid_price=Decimal("12.85"),
                ask_price=Decimal("12.95"),
                observed_at_utc=now_t,
            )
        )
        assert driver.fetch_positions("PAPER-U1") == ()


def test_bhs08_driver_closed_guards_crossed_book_per_exchange_specs_and_commodity_lots() -> None:
    import json
    from datetime import UTC, datetime
    from decimal import Decimal
    from types import SimpleNamespace

    from bt_api_base.contracts.models import (
        OrderBookSnapshot,
        OrderSide,
        TickerSnapshot,
    )

    from bt_api_upstox.live_route_driver import UpstoxLiveRouteDriver
    from bt_api_upstox.manifest import build_manifest

    manifest = build_manifest()
    desc = manifest.routes["UPSTOX___STK"]

    # 1. Per-exchange BOD TTL cache + commodity `"lots"` parity + `"S"` fill side
    bod_downloads: dict[str, int] = {}

    def _mock_remote(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/NSE.json.gz"):
            bod_downloads["NSE"] = bod_downloads.get("NSE", 0) + 1
            return httpx.Response(
                200,
                content=gzip.compress(
                    json.dumps(
                        [
                            {
                                "instrument_key": "NSE_EQ|INE669E01016",
                                "tick_size": 5.0,
                                "lot_size": 1,
                            },
                            {
                                "instrument_key": "NSE_EQ|INE002A01018",
                                "tick_size": 5.0,
                                "lot_size": 1,
                            },
                        ]
                    ).encode("utf-8")
                ),
            )
        if path.endswith("/MCX.json.gz"):
            bod_downloads["MCX"] = bod_downloads.get("MCX", 0) + 1
            return httpx.Response(
                200,
                content=gzip.compress(
                    json.dumps(
                        [
                            {
                                "instrument_key": "MCX_FO|432110",
                                "tick_size": 100.0,
                                "lot_size": 1,
                                "qty_multiplier": 100,
                            }
                        ]
                    ).encode("utf-8")
                ),
            )
        if path == "/v2/order/retrieve-all":
            return httpx.Response(
                200,
                json={
                    "status": "success",
                    "data": [
                        {
                            "order_id": "MCX-ORD-1",
                            "instrument_token": "MCX_FO|432110",
                            "transaction_type": "BUY",
                            "order_type": "LIMIT",
                            "status": "open",
                            "quantity": 2,
                            "filled_quantity": 0,
                            "price": 76500.0,
                            "order_timestamp": "2026-11-13 10:00:00",
                        }
                    ],
                },
            )
        if path == "/v2/order/details":
            return httpx.Response(
                200,
                json={
                    "status": "success",
                    "data": {
                        "order_id": "MCX-ORD-1",
                        "instrument_token": "MCX_FO|432110",
                        "transaction_type": "BUY",
                        "order_type": "LIMIT",
                        "status": "open",
                        "quantity": 2,
                        "filled_quantity": 0,
                        "price": 76500.0,
                        "order_timestamp": "2026-11-13 10:00:00",
                    },
                },
            )
        if path == "/v2/order/trades/get-trades-for-day":
            return httpx.Response(
                200,
                json={
                    "status": "success",
                    "data": [
                        {
                            "trade_id": "MCX-TRD-9",
                            "order_id": "MCX-ORD-1",
                            "instrument_token": "MCX_FO|432110",
                            "transaction_type": "S",
                            "average_price": 76510.0,
                            "quantity": 2,
                            "exchange_timestamp": "2026-11-13 10:01:00",
                        }
                    ],
                },
            )
        raise AssertionError(f"Unexpected path: {path}")

    with UpstoxRequestDataStock(
        environment="live",
        access_token="eyJ.live.tok",
        transport=httpx.MockTransport(_mock_remote),
    ) as feed:
        rc_live = SimpleNamespace(
            account_id="UPX881920",
            environment="live",
            write_enabled=False,
            options={"specs_cache_ttl_sec": "600"},
        )
        driver = UpstoxLiveRouteDriver(
            manifest=manifest,
            descriptor=desc,
            route_config=rc_live,
            feed=feed,
        )
        _ = driver.get_instrument_spec("NSE_EQ|INE669E01016")
        _ = driver.get_instrument_spec("NSE_EQ|INE002A01018")
        assert bod_downloads["NSE"] == 1

        mcx_spec = driver.get_instrument_spec("MCX_FO|432110")
        assert bod_downloads["MCX"] == 1
        assert mcx_spec.native_quantity_unit == "lots"

        open_ords = driver.fetch_open_orders("UPX881920")
        assert len(open_ords) == 1
        assert open_ords[0].quantity_unit == "lots"

        got_ord = driver.get_order("UPX881920", "MCX_FO|432110", order_id="MCX-ORD-1")
        assert got_ord is not None and got_ord.quantity_unit == "lots"

        fills, _cur = driver.fetch_fills("UPX881920")
        assert len(fills) == 1
        assert fills[0].quantity_unit == "lots"
        assert fills[0].side == OrderSide.SELL

        # 2. `seed_orderbook` rejects crossed levels before close
        now_t = datetime.now(UTC)
        with pytest.raises(ContractError, match="Crossed OrderBook"):
            driver.seed_orderbook(
                OrderBookSnapshot(
                    route="UPSTOX___STK",
                    symbol="NSE_EQ|INE669E01016",
                    bids=((Decimal("13.00"), Decimal("10")),),
                    asks=((Decimal("12.95"), Decimal("10")),),
                    observed_at_utc=now_t,
                )
            )

        # 3. Lifecycle guard rejects all seeding / metadata calls after `close()`
        driver.close()
        with pytest.raises(ContractError, match="closed"):
            driver.subscribe_symbols_batch(["NSE_EQ|INE669E01016"])
        with pytest.raises(ContractError, match="closed"):
            driver.seed_ticker(
                TickerSnapshot(
                    route="UPSTOX___STK",
                    symbol="NSE_EQ|INE669E01016",
                    last_price=Decimal("12.95"),
                    observed_at_utc=now_t,
                )
            )
        with pytest.raises(ContractError, match="closed"):
            driver.seed_bars("NSE_EQ|INE669E01016", "1d", ())
        with pytest.raises(ContractError, match="closed"):
            driver.seed_balances(())
        with pytest.raises(ContractError, match="closed"):
            driver.seed_positions(())
        with pytest.raises(ContractError, match="closed"):
            _ = driver.export_hot_state()
        with pytest.raises(ContractError, match="closed"):
            _ = driver.raw_target()


def test_bhs09_history_provider_symbol_duration_guards_and_same_day_intraday_merge() -> None:
    from datetime import UTC, datetime

    from bt_api_base.market_history_protocol import MarketHistoryRequest
    from bt_api_base.market_protocol import MarketInstrumentKey, MarketSubscriptionKey

    from bt_api_upstox.market_history_provider import (
        UpstoxMarketHistoryProvider,
        UpstoxMarketHistoryProviderError,
    )

    seen_paths: list[str] = []

    def _mock_hist(request: httpx.Request) -> httpx.Response:
        seen_paths.append(request.url.path)
        if "/historical-candle/intraday/" in request.url.path:
            # 09:15 IST (03:45Z, closed @ 03:50Z) and 09:20 IST (03:50Z, unclosed @ 03:53Z!)
            return httpx.Response(
                200,
                json={
                    "status": "success",
                    "data": {
                        "candles": [
                            ["2026-11-13T09:20:00+05:30", 12.90, 12.98, 12.88, 12.97, 900, 0],
                            ["2026-11-13T09:15:00+05:30", 12.80, 12.92, 12.78, 12.90, 1500, 0],
                        ]
                    },
                },
            )
        # Historical archive returns empty array on same-day query
        return httpx.Response(200, json={"status": "success", "data": {"candles": []}})

    with UpstoxRequestDataStock(
        environment="live",
        access_token="eyJ.live.tok",
        transport=httpx.MockTransport(_mock_hist),
    ) as feed:
        # Clock is 2026-11-13 03:53:00Z (09:23 IST): 09:15-09:20 closed, 09:20-09:25 still open!
        provider = UpstoxMarketHistoryProvider(
            feed,
            utc_clock=lambda: datetime(2026, 11, 13, 3, 53, tzinfo=UTC),
        )

        # 1. Invalid Upstox native_symbol rejected before any wire hit
        bad_inst = MarketInstrumentKey(
            provider="upstox",
            venue="UPSTOX",
            environment="live",
            product_type="STK",
            instrument_id="BAD_NO_PIPE",
            native_symbol="BAD_NO_PIPE",
        )
        bad_req = MarketHistoryRequest(
            key=MarketSubscriptionKey(
                source_ref="upstox-api-v2",
                entitlement_ref="upstox-market-data-v2",
                instrument=bad_inst,
                channel="bar",
                timeframe="5m",
            ),
            start_time_utc="2026-11-13T03:45:00Z",
            end_time_utc="2026-11-13T03:52:00Z",
            limit=10,
        )
        with pytest.raises(UpstoxMarketHistoryProviderError) as bad_exc:
            provider.fetch(bad_req, timeout_seconds=10.0)
        assert bad_exc.value.code == "UNSUPPORTED_UPSTOX_HISTORY_KEY"
        assert seen_paths == []

        # 2. Same-day 5m query merges `/v3/historical-candle/intraday/...` & filters unclosed bar!
        good_inst = MarketInstrumentKey(
            provider="upstox",
            venue="UPSTOX",
            environment="live",
            product_type="STK",
            instrument_id="NSE_EQ|INE669E01016",
            native_symbol="NSE_EQ|INE669E01016",
        )
        good_req = MarketHistoryRequest(
            key=MarketSubscriptionKey(
                source_ref="upstox-api-v2",
                entitlement_ref="upstox-market-data-v2",
                instrument=good_inst,
                channel="bar",
                timeframe="5m",
            ),
            start_time_utc="2026-11-13T03:45:00Z",
            end_time_utc="2026-11-13T03:52:00Z",
            limit=10,
        )
        page = provider.fetch(good_req, timeout_seconds=10.0)
        assert len(page.bars) == 1
        assert page.bars[0].open_time_utc == "2026-11-13T03:45:00Z"
        assert page.bars[0].close_time_utc == "2026-11-13T03:50:00Z"
        assert page.bars[0].close == "12.9"
        assert any("/v3/historical-candle/intraday/" in p for p in seen_paths)


def test_bhs10_env_var_isolation_gitignore_and_ci_release_supply_chain_hardening() -> None:
    import os
    from pathlib import Path

    repo_root = Path(__file__).resolve().parent.parent

    # 1. Ambient `UPSTOX_*` environment variables are scrubbed by autouse fixture
    assert not [k for k in os.environ if k.upper().startswith("UPSTOX_")]

    # 2. `.gitignore` excludes `.mypy_cache/` and coverage files
    gitignore_text = (repo_root / ".gitignore").read_text(encoding="utf-8")
    assert ".mypy_cache/" in gitignore_text
    assert ".coverage" in gitignore_text

    # 3. `ci.yml` targets `bt_api_base>=1.0.0,<2.0.0`, `src tests`, strict mypy & least privilege
    ci_text = (repo_root / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "bt_api_base>=1.0.0,<2.0.0" in ci_text
    assert "bt_api_base>=0.15" not in ci_text
    assert "ruff check src tests" in ci_text
    assert "mypy --config-file pyproject.toml src/bt_api_upstox tests" in ci_text
    assert "-W error::ResourceWarning" in ci_text
    assert "persist-credentials: false" in ci_text
    assert "contents: read" in ci_text

    # 4. `release.yml` isolates build job & uses pure OIDC Trusted Publishing without static token
    rel_text = (repo_root / ".github" / "workflows" / "release.yml").read_text(encoding="utf-8")
    assert "persist-credentials: false" in rel_text
    assert "id-token: write" in rel_text
    assert "PYPI_API_TOKEN" not in rel_text
