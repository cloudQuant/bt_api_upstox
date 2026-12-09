"""Frozen-safe Upstox v2/v3 Balance & Account containers (`/user/get-funds-and-margin`, `/user/profile`)."""

from __future__ import annotations

import time
from collections.abc import Mapping
from typing import Any

from bt_api_base._compat import Self
from bt_api_base.containers.accounts.account import AccountData
from bt_api_base.containers.balances.balance import BalanceData

from bt_api_upstox.containers._helpers import (
    decode_upstox_json,
    extract_upstox_fund_metrics,
    snapshot_payload,
)

__all__ = [
    "UpstoxAccountData",
    "UpstoxBalanceData",
]


class UpstoxBalanceData(BalanceData):
    """Frozen-safe Upstox INR funds & margin container (`GET /user/get-funds-and-margin`)."""

    def __init__(
        self,
        balance_info: Any,
        symbol_name: str = "INR",
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        account_id: str | None = None,
    ) -> None:
        isolated = snapshot_payload(balance_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "UPSTOX"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._explicit_account_id = account_id
        self.balance_data: Any = isolated if has_been_json_encoded else None
        self.equity_available_margin: float = 0.0
        self.commodity_available_margin: float = 0.0
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.balance_data = decode_upstox_json(
                self.balance_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        metrics = extract_upstox_fund_metrics(self.balance_data)
        raw: Mapping[str, Any] = self.balance_data if isinstance(self.balance_data, Mapping) else {}
        raw_inner = raw.get("data")
        inner: Mapping[str, Any] = raw_inner if isinstance(raw_inner, Mapping) else raw

        self.account_id = self._explicit_account_id or str(
            inner.get("user_id") or inner.get("account_id") or ""
        )
        self.account_type = str(inner.get("currency") or self.symbol_name or "INR")
        self.margin = float(metrics["total_margin"])
        self.available_margin = float(metrics["available_margin"])
        self.used_margin = float(metrics["used_margin"])
        self.unrealized_profit = float(metrics["unrealized_pnl"])
        self.max_withdraw_amount = float(metrics["available_margin"])
        self.equity_available_margin = float(metrics["equity_available_margin"])
        self.commodity_available_margin = float(metrics["commodity_available_margin"])
        self.has_been_init_data = True
        return self


class UpstoxAccountData(AccountData):
    """Frozen-safe Upstox account container (`GET /user/get-funds-and-margin` & `GET /user/profile`)."""

    def __init__(
        self,
        account_info: Any,
        symbol_name: str = "INR",
        asset_type: str = "STK",
        has_been_json_encoded: bool = False,
        *,
        account_id: str | None = None,
    ) -> None:
        isolated = snapshot_payload(account_info)
        super().__init__(isolated, has_been_json_encoded)
        self.exchange_name = "UPSTOX"
        self.symbol_name = symbol_name
        self.asset_type = asset_type
        self.local_update_time = time.time()
        self._explicit_account_id = account_id
        self.account_data: Any = isolated if has_been_json_encoded else None
        self.total_margin: float = 0.0
        self.total_available_margin: float = 0.0
        self.total_used_margin: float = 0.0
        self.total_unrealized_profit: float = 0.0
        self.total_wallet_balance: float = 0.0
        self.broker: str | None = None
        self.user_name: str | None = None
        self.is_active: bool | None = None
        self.enabled_exchanges: tuple[str, ...] = ()
        self.enabled_products: tuple[str, ...] = ()
        self.enabled_order_types: tuple[str, ...] = ()
        self.has_been_init_data = False

    def init_data(self) -> Self:
        if self.has_been_init_data:
            return self
        if not self.has_been_json_encoded:
            self.account_data = decode_upstox_json(
                self.account_info, container_name=type(self).__name__
            )
            self.has_been_json_encoded = True

        metrics = extract_upstox_fund_metrics(self.account_data)
        raw: Mapping[str, Any] = self.account_data if isinstance(self.account_data, Mapping) else {}
        raw_inner = raw.get("data")
        inner: Mapping[str, Any] = raw_inner if isinstance(raw_inner, Mapping) else raw

        self.account_id = self._explicit_account_id or str(
            inner.get("user_id") or inner.get("userId") or inner.get("account_id") or ""
        )
        self.account_type = str(inner.get("user_type") or inner.get("currency") or "INR")
        self.broker = str(inner.get("broker")).strip() if inner.get("broker") else None
        self.user_name = str(inner.get("user_name")).strip() if inner.get("user_name") else None
        if isinstance(inner.get("is_active"), bool):
            self.is_active = bool(inner["is_active"])
        if isinstance(inner.get("exchanges"), list):
            self.enabled_exchanges = tuple(str(x) for x in inner["exchanges"])
        if isinstance(inner.get("products"), list):
            self.enabled_products = tuple(str(x) for x in inner["products"])
        if isinstance(inner.get("order_types"), list):
            self.enabled_order_types = tuple(str(x) for x in inner["order_types"])

        self.total_margin = float(metrics["total_margin"])
        self.total_available_margin = float(metrics["available_margin"])
        self.total_used_margin = float(metrics["used_margin"])
        self.total_unrealized_profit = float(metrics["unrealized_pnl"])
        self.total_wallet_balance = float(metrics["total_margin"] + metrics["unrealized_pnl"])
        self.all_data = {
            "exchange_name": self.exchange_name,
            "symbol_name": self.symbol_name,
            "asset_type": self.asset_type,
            "local_update_time": self.local_update_time,
            "account_id": self.account_id,
            "account_type": self.account_type,
            "broker": self.broker,
            "user_name": self.user_name,
            "is_active": self.is_active,
            "enabled_exchanges": self.enabled_exchanges,
            "enabled_products": self.enabled_products,
            "enabled_order_types": self.enabled_order_types,
            "total_margin": self.total_margin,
            "total_available_margin": self.total_available_margin,
            "total_used_margin": self.total_used_margin,
            "total_unrealized_profit": self.total_unrealized_profit,
            "total_wallet_balance": self.total_wallet_balance,
        }
        self.has_been_init_data = True
        return self

    def get_all_data(self) -> dict[str, Any]:
        if not self.has_been_init_data:
            self.init_data()
        return dict(self.all_data or {})

    def get_exchange_name(self) -> str:
        return str(self.exchange_name or "UPSTOX")

    def get_symbol_name(self) -> str | None:
        return self.symbol_name

    def get_asset_type(self) -> str:
        return str(self.asset_type or "STK")

    def get_server_time(self) -> float | None:
        return self.server_time

    def get_local_update_time(self) -> float:
        return float(self.local_update_time or 0.0)

    def get_account_id(self) -> str | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.account_id

    def get_account_type(self) -> str | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.account_type

    def get_can_trade(self) -> bool | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.is_active

    def get_margin(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.total_margin

    def get_total_margin(self) -> float | None:
        return self.get_margin()

    def get_used_margin(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.total_used_margin

    def get_total_used_margin(self) -> float | None:
        return self.get_used_margin()

    def get_available_margin(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.total_available_margin

    def get_total_available_margin(self) -> float | None:
        return self.get_available_margin()

    def get_unrealized_profit(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.total_unrealized_profit

    def get_total_unrealized_profit(self) -> float | None:
        return self.get_unrealized_profit()

    def get_total_wallet_balance(self) -> float | None:
        if not self.has_been_init_data:
            self.init_data()
        return self.total_wallet_balance
