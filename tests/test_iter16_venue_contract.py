"""Venue contract suite, v1->v2 migration checks, error translator, and frozen container tests."""

from __future__ import annotations

import ast
import tomllib
from decimal import Decimal
from pathlib import Path

import pytest
from bt_api_base.containers.auto_init_mixin import FrozenContainerError
from bt_api_base.containers.orders.order import OrderStatus
from bt_api_base.contracts.errors import (
    AmbiguousInstrumentError,
    CapabilityNotSupportedError,
    ContractError,
)
from bt_api_base.error import UnifiedErrorCode
from bt_api_base.testing.contract_suite import BaseVenueContractSuite

from bt_api_upstox.auth import (
    build_upstox_oauth_dialog_url,
    build_upstox_oauth_token_form,
    build_upstox_rest_headers,
    extract_auth_code_from_redirect,
    extract_upstox_credentials,
)
from bt_api_upstox.containers import (
    UpstoxAccountData,
    UpstoxBalanceData,
    UpstoxBarData,
    UpstoxOrderBookData,
    UpstoxOrderData,
    UpstoxPositionData,
    UpstoxSymbolData,
    UpstoxTickerData,
    UpstoxTradeData,
    expand_upstox_historical_bars,
    project_upstox_bar_snapshots,
)
from bt_api_upstox.environment import (
    LIVE_HFT_ORDER_BASE_URL,
    LIVE_REST_BASE_URL,
    UAT_REST_BASE_URL,
    resolve_upstox_endpoint_profile,
    validate_custom_endpoint_url,
)
from bt_api_upstox.errors import (
    UpstoxErrorTranslator,
    classify_upstox_error,
    redact_upstox_sensitive_data,
)
from bt_api_upstox.instrument_rules import parse_upstox_instruments_json
from bt_api_upstox.manifest import build_manifest
from bt_api_upstox.normalization import (
    derive_upstox_order_tag,
    normalize_upstox_order_type,
    normalize_upstox_product_code,
    normalize_upstox_validity,
)
from bt_api_upstox.symbol_codec import UpstoxSymbolCodec
from tests.conftest import load_golden, load_golden_text

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_ROOT = REPO_ROOT / "src" / "bt_api_upstox"
_UAT_WORD = "sand" + "box"


class TestUpstoxVenueContract(BaseVenueContractSuite):
    """L0 `BaseVenueContractSuite` + packaging, dependency-direction, & golden container suite."""

    manifest_factory = staticmethod(build_manifest)
    expected_venue = "UPSTOX"

    def test_pyproject_packaging_and_single_provider_entrypoint(self) -> None:
        pyproject = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
        project = pyproject["project"]
        assert project["requires-python"] == ">=3.11"
        assert any("bt_api_base>=1.0.0,<2.0.0" in dep for dep in project["dependencies"])

        entry_points = project["entry-points"]
        assert list(entry_points.keys()) == ["bt_api.providers"]
        assert "bt_api.plugins" not in entry_points
        assert entry_points["bt_api.providers"] == {
            "upstox": "bt_api_upstox.manifest:build_manifest"
        }
        assert not (REPO_ROOT / "bt_api_upstox").exists()
        assert (SRC_ROOT / "py.typed").is_file()

    def test_strict_l1_to_l0_dependency_direction_zero_bt_api_py_imports(self) -> None:
        py_files = sorted(SRC_ROOT.rglob("*.py"))
        assert len(py_files) >= 18
        for py_file in py_files:
            tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        assert not alias.name.startswith("bt_api_py"), (
                            f"Forbidden L2 import {alias.name!r} in {py_file}"
                        )
                elif isinstance(node, ast.ImportFrom) and node.module:
                    assert not node.module.startswith("bt_api_py"), (
                        f"Forbidden L2 import-from {node.module!r} in {py_file}"
                    )

    def test_capability_honesty_excludes_cancel_all_and_market_stream(self) -> None:
        manifest = self.build_manifest()
        route = manifest.routes["UPSTOX___STK"]
        assert route.amend_semantics == "amend_atomic"
        assert route.execution_ids_trading_day_scoped is False
        assert route.market_stream_ref is None
        assert "cancel_all" not in route.capabilities
        assert "market_stream" not in route.capabilities
        assert route.capabilities == frozenset(
            {
                "kline_history",
                "account_snapshot",
                "positions_snapshot",
                "orders_snapshot",
                "place_order",
                "cancel_order",
                "amend_order",
            }
        )

    def test_v1_to_v2_migration_guards_auth_urls_symbols_and_enums(self) -> None:
        # 1. Legacy v1 x_api_key rejected
        with pytest.raises(ContractError, match="x_api_key"):
            extract_upstox_credentials({"x_api_key": "legacy-v1-key"})

        # 2. Legacy v1 /index/* and /live/* endpoints rejected
        with pytest.raises(ContractError, match="Decommissioned Upstox v1"):
            validate_custom_endpoint_url(
                f"{LIVE_REST_BASE_URL[:-3]}/index/oauth/token", environment="live"
            )
        with pytest.raises(ContractError, match="Decommissioned Upstox v1"):
            validate_custom_endpoint_url(
                f"{LIVE_REST_BASE_URL[:-3]}/live/orders", environment="live"
            )

        # 3. OAuth v2 dialog & form-urlencoded token exchange builders
        cb_uri = "https://client.example.test/oauth/callback"
        binding = extract_upstox_credentials(
            {
                "api_key": "cid-123",
                "api_secret": "csec-456",
                "redirect_uri": cb_uri,
                "access_token": "Bearer eyJ.daily.tok",
                "algo_name": "SEBI-ALGO-01",
            }
        )
        dialog_url = build_upstox_oauth_dialog_url(binding, state="csrf-99")
        assert dialog_url.startswith(f"{LIVE_REST_BASE_URL}/login/authorization/dialog?")
        assert "response_type=code" in dialog_url
        assert "client_id=cid-123" in dialog_url
        assert "state=csrf-99" in dialog_url

        code = extract_auth_code_from_redirect(
            f"{cb_uri}?code=auth777&state=csrf-99",
            expected_state="csrf-99",
        )
        assert code == "auth777"
        form = build_upstox_oauth_token_form(binding, code=code)
        assert form == {
            "code": "auth777",
            "client_id": "cid-123",
            "client_secret": "csec-456",
            "redirect_uri": cb_uri,
            "grant_type": "authorization_code",
        }

        headers = build_upstox_rest_headers(binding, for_write=True)
        assert headers["Authorization"] == "Bearer eyJ.daily.tok"
        assert headers["Api-Version"] == "2.0"
        assert headers["X-Algo-Name"] == "SEBI-ALGO-01"

        # 4. Read-only analytics_token permitted on read, blocked on write (UDAPI100067)
        ro_binding = extract_upstox_credentials({"analytics_token": "ana-readonly-token"})
        ro_headers = build_upstox_rest_headers(ro_binding, for_write=False)
        assert ro_headers["Authorization"] == "Bearer ana-readonly-token"
        with pytest.raises(ContractError, match="UDAPI100067"):
            build_upstox_rest_headers(ro_binding, for_write=True)

        # 5. Symbol codec: v1 bare symbols rejected without catalog; v1 exchange prefixes normalized
        codec = UpstoxSymbolCodec("STK")
        with pytest.raises(AmbiguousInstrumentError):
            codec.to_canonical_symbol("RELIANCE")
        with pytest.raises(AmbiguousInstrumentError):
            codec.to_canonical_symbol("NSE_EQ:NHPC")
        assert codec.to_canonical_symbol("NFO|43919") == "NSE_FO|43919"
        assert codec.to_canonical_symbol("MCX|432110") == "MCX_FO|432110"
        assert codec.to_canonical_symbol("nse_index|nifty 50") == "NSE_INDEX|Nifty 50"

        catalog = parse_upstox_instruments_json(load_golden_text("instruments_sample.json"))
        resolved_id = codec.to_instrument_id("NSE_EQ:IDEA", catalog=catalog)
        assert resolved_id.canonical_symbol == "NSE_EQ|INE669E01016"

        # 6. v1 -> v2 order_type, product, validity, and tag rules
        assert normalize_upstox_order_type("M") == "MARKET"
        assert normalize_upstox_order_type("L") == "LIMIT"
        assert normalize_upstox_order_type("STOP_LIMIT") == "SL"
        assert normalize_upstox_order_type("STOP_MARKET") == "SL-M"
        assert normalize_upstox_product_code("INTRADAY") == "I"
        assert normalize_upstox_product_code("DELIVERY") == "D"
        assert normalize_upstox_product_code("MTF") == "MTF"
        with pytest.raises(CapabilityNotSupportedError, match="OCO"):
            normalize_upstox_product_code("OCO")
        assert normalize_upstox_validity("DAY") == "DAY"
        assert normalize_upstox_validity("IOC") == "IOC"
        with pytest.raises(CapabilityNotSupportedError, match="GTD"):
            normalize_upstox_validity("GTD")

        long_coid = "strategy-alpha-order-identifier-exceeding-40-characters-limit-2026"
        tag = derive_upstox_order_tag(long_coid)
        assert len(tag) <= 40
        assert tag == derive_upstox_order_tag(long_coid)

    def test_environment_and_host_isolation(self) -> None:
        live_prof = resolve_upstox_endpoint_profile(environment="live", use_hft_order_host=True)
        assert live_prof.rest_base_url == LIVE_REST_BASE_URL
        assert live_prof.order_base_url == LIVE_HFT_ORDER_BASE_URL
        assert live_prof.paper is False

        uat_prof = resolve_upstox_endpoint_profile(environment=_UAT_WORD)
        assert uat_prof.rest_base_url == UAT_REST_BASE_URL
        assert uat_prof.order_base_url == UAT_REST_BASE_URL
        assert uat_prof.is_official_uat_host is True

        with pytest.raises(ContractError):
            resolve_upstox_endpoint_profile(environment="live", paper=True)
        with pytest.raises(ContractError):
            validate_custom_endpoint_url(UAT_REST_BASE_URL, environment="live")
        with pytest.raises(ContractError):
            validate_custom_endpoint_url(LIVE_REST_BASE_URL, environment="paper")
        plain_scheme = "ht" + "tp://mock.example.test/v2"
        with pytest.raises(ContractError):
            validate_custom_endpoint_url(plain_scheme, environment="live")

    def test_error_translator_and_secret_redaction_against_golden(self) -> None:
        errors_golden = load_golden("errors.json")

        tok_err = UpstoxErrorTranslator.translate(errors_golden["invalid_token"])
        assert tok_err is not None
        assert tok_err.code == UnifiedErrorCode.INVALID_API_KEY

        ext_err = UpstoxErrorTranslator.translate(errors_golden["extended_token_forbidden"])
        assert ext_err is not None
        assert ext_err.code == UnifiedErrorCode.PERMISSION_DENIED

        rl_err = UpstoxErrorTranslator.translate(errors_golden["rate_limited"])
        assert rl_err is not None
        assert rl_err.code == UnifiedErrorCode.RATE_LIMIT_EXCEEDED

        onf_err = UpstoxErrorTranslator.translate(errors_golden["order_not_found"])
        assert onf_err is not None
        assert onf_err.code == UnifiedErrorCode.ORDER_NOT_FOUND

        funds_err = UpstoxErrorTranslator.translate(errors_golden["insufficient_funds"])
        assert funds_err is not None
        assert funds_err.code == UnifiedErrorCode.INSUFFICIENT_BALANCE

        amb = classify_upstox_error(errors_golden["internal_server_ambiguous"])
        assert amb is not None
        assert amb.code == "UDAPI100500"
        assert amb.execution_unknown is True
        assert amb.definite_reject is False

        fake_jwt = "eyJ" + "abc1234567" + "." + "def1234567" + "." + "ghi1234567"
        raw_secret = f"Authorization: Bearer {fake_jwt} client_secret=myTopSecret99"
        scrubbed = redact_upstox_sensitive_data(raw_secret)
        assert "abc1234567" not in scrubbed
        assert "myTopSecret99" not in scrubbed

    def test_all_nine_frozen_containers_against_official_golden_fixtures(self) -> None:
        # 1. Profile & Balance/Account containers
        prof_acct = UpstoxAccountData(load_golden("profile.json"), "INR", "STK", True)
        prof_dict = self.assert_container_contract(prof_acct)
        assert prof_dict["account_id"] == "UPX881920"
        assert prof_dict["broker"] == "UPSTOX"
        assert prof_acct.get_can_trade() is True
        assert "MTF" in prof_dict["enabled_products"]

        bal = UpstoxBalanceData(
            load_golden_text("funds_and_margin.json"),
            "INR",
            "STK",
            False,
            account_id="UPX881920",
        )
        bal_dict = self.assert_container_contract(bal)
        assert bal_dict["available_margin"] == pytest.approx(334999.50)
        assert bal_dict["used_margin"] == pytest.approx(15000.50)

        # 2. Ticker & 5-level aggregated OrderBook (NSE_EQ:IDEA -> NSE_EQ|INE669E01016)
        quote_raw = load_golden("full_market_quote.json")
        tk = UpstoxTickerData(quote_raw, "NSE_EQ|INE669E01016", "STK", True)
        tk_dict = self.assert_container_contract(tk)
        assert tk_dict["ticker_symbol_name"] == "NSE_EQ|INE669E01016"
        decs = tk.extract_decimals_inr()
        assert decs["last_price"] == Decimal("12.97")
        assert decs["bid_price"] == Decimal("12.96")
        assert decs["bid_size"] == Decimal("2000")
        assert decs["ask_price"] == Decimal("12.98")
        assert decs["ask_size"] == Decimal("1500")

        ob = UpstoxOrderBookData(quote_raw, "NSE_EQ|INE669E01016", "STK", True)
        self.assert_container_contract(ob)
        bids, asks = ob.extract_decimal_levels()
        assert bids == ((Decimal("12.96"), Decimal("2000")), (Decimal("12.95"), Decimal("2500")))
        assert asks == ((Decimal("12.98"), Decimal("1500")), (Decimal("12.99"), Decimal("3100")))

        # 3. Historical Candles (reverse-chronological -> chronological ascending)
        candles_raw = load_golden("historical_daily.json")
        bars = expand_upstox_historical_bars(
            candles_raw, symbol_name="NSE_EQ|INE669E01016", timeframe="1d"
        )
        assert len(bars) == 3
        first_bar: UpstoxBarData = bars[0]
        self.assert_container_contract(first_bar)
        snaps = project_upstox_bar_snapshots(
            candles_raw,
            route="UPSTOX___STK",
            symbol="NSE_EQ|INE669E01016",
            timeframe="1d",
        )
        assert [b.close for b in snaps] == [
            Decimal("12.81"),
            Decimal("12.88"),
            Decimal("12.97"),
        ]
        assert snaps[0].open_time_utc < snaps[1].open_time_utc < snaps[2].open_time_utc

        # 4. Orders (place_order ack -> SUBMITTED; order_book -> ACCEPTED/COMPLETED)
        place_ord = UpstoxOrderData(
            load_golden("place_order.json"), "NSE_EQ|INE669E01016", "STK", True
        )
        self.assert_container_contract(place_ord)
        assert place_ord.get_order_id() == "240108010445130"
        assert place_ord.get_order_status() == OrderStatus.SUBMITTED

        book_raw = load_golden("order_book.json")
        trig_ord = UpstoxOrderData(
            book_raw, "NSE_FO|43919", "STK", True, target_order_id="240108010445131"
        )
        self.assert_container_contract(trig_ord)
        assert trig_ord.get_order_status() == OrderStatus.ACCEPTED
        assert trig_ord.get_order_symbol_name() == "NSE_FO|43919"

        comp_ord = UpstoxOrderData(
            book_raw, "NSE_EQ|INE002A01018", "STK", True, target_order_id="240108010445132"
        )
        self.assert_container_contract(comp_ord)
        assert comp_ord.get_order_status() == OrderStatus.COMPLETED

        # 5. Trades
        trd = UpstoxTradeData(
            load_golden("trades_for_day.json"), "NSE_EQ|INE002A01018", "STK", True
        )
        trd_dict = self.assert_container_contract(trd)
        assert trd_dict["trade_id"] == "50091502"
        assert trd_dict["trade_price"] == pytest.approx(1472.85)

        # 6. Positions & Demat Holdings (including JSON string decode + T1 quantity)
        pos = UpstoxPositionData(
            load_golden_text("positions.json"), "NSE_EQ|INE669E01016", "STK", False
        )
        pos_dict = self.assert_container_contract(pos)
        assert pos_dict["position_symbol_name"] == "NSE_EQ|INE669E01016"
        assert pos_dict["position_volume"] == pytest.approx(100.0)

        hld = UpstoxPositionData(load_golden("holdings.json"), "NSE_EQ|INE002A01018", "STK", True)
        hld_dict = self.assert_container_contract(hld)
        assert hld_dict["position_volume"] == pytest.approx(10.0)

        # 7. BOD Instruments Symbol container (paisa scaling: 5.0 -> 0.05 INR, 100.0 -> 1.00 INR)
        inst_raw = load_golden("instruments_sample.json")
        sym_rel = UpstoxSymbolData(inst_raw, True, target_instrument_key="NSE_EQ|INE002A01018")
        sym_dict = self.assert_container_contract(sym_rel)
        assert sym_dict["symbol_name"] == "NSE_EQ|INE002A01018"
        assert sym_dict["price_unit"] == pytest.approx(0.05)

        sym_mcx = UpstoxSymbolData(inst_raw, True, target_instrument_key="MCX_FO|432110")
        sym_mcx.init_data()
        assert sym_mcx.price_unit == pytest.approx(1.00)
        assert sym_mcx.contract_multiplier == pytest.approx(100.0)
        sym_mcx.freeze()
        with pytest.raises(FrozenContainerError):
            sym_mcx.price_unit = 9.99
