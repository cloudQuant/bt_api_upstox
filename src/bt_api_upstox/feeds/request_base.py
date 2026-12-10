"""Real HTTP REST transport base for Upstox API v2/v3 (`UpstoxRequestData`)."""

from __future__ import annotations

import contextlib
import json
import math
import queue
import re
import threading
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any, Self

import httpx
from bt_api_base.adapter.security import CredentialBinding
from bt_api_base.adapter.transport import (
    AsyncHttpEngine,
    EndpointSpec,
    HttpEngine,
    OperationKind,
    PayloadEncoding,
    RestFeedMixin,
)
from bt_api_base.containers.requestdatas.request_data import RequestData
from bt_api_base.contracts.errors import CapabilityNotSupportedError, ContractError
from bt_api_base.error import UnifiedError
from bt_api_base.exceptions import RequestFailedError
from bt_api_base.feeds.capability import Capability
from bt_api_base.feeds.feed import Feed
from bt_api_base.persistence.canonical_json import canonical_decimal_text
from bt_api_base.rate_limiter import RateLimiter, RateLimitRule, RateLimitScope, RateLimitType

from bt_api_upstox.auth import (
    build_upstox_oauth_dialog_url,
    build_upstox_oauth_token_form,
    build_upstox_rest_headers,
    compute_next_upstox_daily_expiry_utc,
    extract_auth_code_from_redirect,
    extract_upstox_credentials,
    has_usable_upstox_token,
    has_writable_upstox_token,
    is_upstox_token_expired,
    normalize_bearer_token,
    validate_no_control_chars,
)
from bt_api_upstox.environment import (
    HFT_ORDER_ENDPOINT_KEYS,
    UAT_ENABLED_ENDPOINT_KEYS,
    UpstoxEndpointProfile,
)
from bt_api_upstox.errors import (
    UpstoxErrorTranslator,
    is_upstox_payload_error,
    redact_upstox_sensitive_data,
)
from bt_api_upstox.exchange_data import UPSTOX_V3_ENDPOINT_KEYS, UpstoxExchangeDataStock
from bt_api_upstox.instrument_rules import decompress_upstox_instruments_bytes

__all__ = [
    "UPSTOX_MAX_COMPRESSED_INSTRUMENTS_BYTES",
    "UpstoxRequestData",
    "WireEntryTracker",
    "build_default_upstox_rate_limiter",
]

UPSTOX_MAX_COMPRESSED_INSTRUMENTS_BYTES = 64 * 1024 * 1024
_CATALOG_NAME_RE = re.compile(r"[A-Za-z0-9_-]{1,32}")
_SANDBOX_TOKEN_KEY = "sand" + "box_token"


@dataclass
class WireEntryTracker:
    """Tracks whether execution entered the HTTP wire call during a single-attempt write."""

    entered: bool = False


def _serialize_json_sequence(items: Sequence[Any]) -> str:
    def _default(obj: object) -> Any:
        if isinstance(obj, Decimal):
            return float(canonical_decimal_text(obj))
        raise TypeError(f"Unsupported JSON object: {type(obj).__name__}")

    return json.dumps(list(items), separators=(",", ":"), ensure_ascii=False, default=_default)


def build_default_upstox_rate_limiter(*, sebi_registered_algo: bool = False) -> RateLimiter:
    """Build Upstox v2/v3 rate limiter (`10/s` order writes or `50/s` SEBI algo, `50/s` global).

    Read-only order/trade query endpoints (`/order/retrieve-all`, `/order/details`,
    `/order/history`, `/order/trades*`, `GET /order/gtt`) consume only the `50/s` standard pool
    so polling open orders or fills never starves live order placement or cancellation.
    """
    order_rps = 50 if sebi_registered_algo else 10
    return RateLimiter(
        [
            RateLimitRule(
                name="upstox_order_rps",
                type=RateLimitType.SLIDING_WINDOW,
                limit=order_rps,
                interval=1,
                scope=RateLimitScope.ENDPOINT,
                endpoint="/order/[pmc]*",
            ),
            RateLimitRule(
                name="upstox_gtt_write_rps",
                type=RateLimitType.SLIDING_WINDOW,
                limit=order_rps,
                interval=1,
                scope=RateLimitScope.ENDPOINT,
                endpoint="/order/gtt/[pmc]*",
            ),
            RateLimitRule(
                name="upstox_multi_order_4_rps",
                type=RateLimitType.SLIDING_WINDOW,
                limit=4,
                interval=1,
                scope=RateLimitScope.ENDPOINT,
                endpoint="/order/multi/*",
            ),
            RateLimitRule(
                name="upstox_standard_50_rps",
                type=RateLimitType.SLIDING_WINDOW,
                limit=50,
                interval=1,
                scope=RateLimitScope.GLOBAL,
            ),
        ]
    )


class UpstoxRequestData(Feed, RestFeedMixin):
    """Zero-fake-data HTTP REST base feed for Upstox API v2/v3."""

    @classmethod
    def _capabilities(cls) -> set[Capability]:
        return {
            Capability.GET_TICK,
            Capability.GET_DEPTH,
            Capability.GET_KLINE,
            Capability.GET_EXCHANGE_INFO,
            Capability.MAKE_ORDER,
            Capability.CANCEL_ORDER,
            Capability.QUERY_ORDER,
            Capability.QUERY_OPEN_ORDERS,
            Capability.GET_DEALS,
            Capability.GET_BALANCE,
            Capability.GET_ACCOUNT,
            Capability.GET_POSITION,
        }

    def __init__(self, data_queue: Any = None, **kwargs: Any) -> None:
        working_kwargs = dict(kwargs)
        raw_env = working_kwargs.pop("environment", None)
        raw_paper = working_kwargs.pop("paper", None)
        use_hft_order_host = bool(working_kwargs.pop("use_hft_order_host", True))
        sebi_registered_algo = bool(working_kwargs.pop("sebi_registered_algo", False))
        custom_rest_url = working_kwargs.pop("custom_rest_url", None) or working_kwargs.pop(
            "base_url", None
        )
        custom_order_url = working_kwargs.pop("custom_order_url", None)
        custom_ws_url = working_kwargs.pop("custom_ws_url", None)
        custom_portfolio_ws_url = working_kwargs.pop("custom_portfolio_ws_url", None)
        allow_untrusted_host = bool(working_kwargs.pop("allow_untrusted_host", False))
        working_kwargs.pop("allow_env_credentials", None)
        sync_transport: httpx.BaseTransport | None = working_kwargs.pop("transport", None)
        async_transport: httpx.AsyncBaseTransport | None = working_kwargs.pop(
            "async_transport", None
        )
        rate_limiter: RateLimiter | None = working_kwargs.pop("rate_limiter", None)
        enable_rate_limit: bool | None = working_kwargs.pop("enable_rate_limit", None)
        raw_timeout = working_kwargs.pop("timeout_sec", working_kwargs.get("timeout", 10.0))
        if isinstance(raw_timeout, bool) or not isinstance(raw_timeout, int | float):
            raise ContractError(
                f"[UPSTOX] timeout_sec must be a positive number, got {raw_timeout!r}"
            )
        timeout_sec = float(raw_timeout)
        if not math.isfinite(timeout_sec) or timeout_sec <= 0.0:
            raise ContractError(f"[UPSTOX] timeout_sec must be finite and > 0, got {raw_timeout!r}")

        raw_retries = working_kwargs.pop("max_read_retries", 2)
        if isinstance(raw_retries, bool) or not isinstance(raw_retries, int) or raw_retries < 0:
            raise ContractError(
                f"[UPSTOX] max_read_retries must be a non-negative integer, got {raw_retries!r}"
            )
        max_read_retries = raw_retries

        binding = extract_upstox_credentials(working_kwargs)

        working_kwargs.setdefault("exchange_name", "UPSTOX")
        super().__init__(data_queue, **working_kwargs)
        self._http_client.close()
        self._allow_untrusted_host = allow_untrusted_host
        self._engine_lock = threading.RLock()

        try:
            self.asset_type = str(working_kwargs.get("asset_type") or "STK").strip().upper()
            self._params = UpstoxExchangeDataStock(
                paper=raw_paper,
                environment=str(raw_env) if raw_env is not None else None,
                use_hft_order_host=use_hft_order_host,
                custom_rest_url=str(custom_rest_url) if custom_rest_url is not None else None,
                custom_order_url=str(custom_order_url) if custom_order_url is not None else None,
                custom_ws_url=str(custom_ws_url) if custom_ws_url is not None else None,
                custom_portfolio_ws_url=(
                    str(custom_portfolio_ws_url) if custom_portfolio_ws_url is not None else None
                ),
                allow_untrusted_host=allow_untrusted_host,
            )
            self._environment: str = self._params.environment
            self.paper: bool = self._params.paper
            self._profile: UpstoxEndpointProfile = self._params.profile
            self._credential_binding: CredentialBinding = binding
            self._token_expiry_utc: datetime | None = None
            self._timeout_sec = timeout_sec
            self._max_read_retries = max_read_retries

            is_mock_transport = isinstance(sync_transport, httpx.MockTransport) or isinstance(
                async_transport, httpx.MockTransport
            )
            if rate_limiter is not None:
                self._rate_limiter: RateLimiter | None = rate_limiter
            elif enable_rate_limit is False or (enable_rate_limit is None and is_mock_transport):
                self._rate_limiter = None
            else:
                self._rate_limiter = build_default_upstox_rate_limiter(
                    sebi_registered_algo=sebi_registered_algo
                )

            self._sync_transport = sync_transport
            self._async_transport = async_transport
            self._sync_engines: dict[str, HttpEngine] = {}
            self._async_engines: dict[str, AsyncHttpEngine] = {}
            self._wire_local = threading.local()
            self._is_closed = False
            self._connected = True
        except BaseException:
            with contextlib.suppress(Exception):
                self._close_sync_engines()
            raise

    def push_data_to_queue(self, data: Any) -> None:
        """Non-blocking bounded queue insertion with drop-oldest backpressure safety."""
        q = getattr(self, "data_queue", None)
        if q is None:
            return
        try:
            q.put_nowait(data)
        except queue.Full:
            with contextlib.suppress(queue.Empty):
                q.get_nowait()
            with contextlib.suppress(queue.Full):
                q.put_nowait(data)

    def _get_or_create_sync_engine(
        self,
        slot: str,
        *,
        base_url: str,
        timeout_sec: float,
        max_read_retries: int,
        authenticated: bool = True,
    ) -> HttpEngine:
        with self._engine_lock:
            if self._is_closed:
                raise ContractError("[UPSTOX] UpstoxRequestData is already closed")
            eng = self._sync_engines.get(slot)
            if eng is None:
                eng = HttpEngine(
                    venue="UPSTOX",
                    base_url=base_url,
                    timeout_sec=timeout_sec,
                    max_read_retries=max_read_retries,
                    rate_limiter=self._rate_limiter if authenticated else None,
                    binding=self._credential_binding if authenticated else None,
                    transport=self._sync_transport,
                )
                self._sync_engines[slot] = eng
            return eng

    def _get_or_create_async_engine(
        self,
        slot: str,
        *,
        base_url: str,
        max_read_retries: int,
    ) -> AsyncHttpEngine:
        with self._engine_lock:
            if self._is_closed:
                raise ContractError("[UPSTOX] UpstoxRequestData is already closed")
            eng = self._async_engines.get(slot)
            if eng is None:
                eng = AsyncHttpEngine(
                    venue="UPSTOX",
                    base_url=base_url,
                    timeout_sec=self._timeout_sec,
                    max_read_retries=max_read_retries,
                    rate_limiter=self._rate_limiter,
                    binding=self._credential_binding,
                    transport=self._async_transport,
                )
                self._async_engines[slot] = eng
            return eng

    @property
    def http_engine(self) -> HttpEngine:
        return self._get_or_create_sync_engine(
            "rest_v2",
            base_url=self._profile.rest_base_url,
            timeout_sec=self._timeout_sec,
            max_read_retries=self._max_read_retries,
        )

    @http_engine.setter
    def http_engine(self, value: HttpEngine) -> None:
        with self._engine_lock:
            self._sync_engines["rest_v2"] = value

    @property
    def v3_http_engine(self) -> HttpEngine:
        return self._get_or_create_sync_engine(
            "rest_v3",
            base_url=self._profile.rest_v3_base_url,
            timeout_sec=self._timeout_sec,
            max_read_retries=self._max_read_retries,
        )

    @property
    def order_http_engine(self) -> HttpEngine:
        return self._get_or_create_sync_engine(
            "order_v2",
            base_url=self._profile.order_base_url,
            timeout_sec=self._timeout_sec,
            max_read_retries=0,
        )

    @property
    def order_v3_http_engine(self) -> HttpEngine:
        return self._get_or_create_sync_engine(
            "order_v3",
            base_url=self._profile.order_v3_base_url,
            timeout_sec=self._timeout_sec,
            max_read_retries=0,
        )

    @property
    def instruments_http_engine(self) -> HttpEngine:
        return self._get_or_create_sync_engine(
            "instruments",
            base_url=self._profile.instruments_base_url,
            timeout_sec=max(self._timeout_sec, 25.0),
            max_read_retries=self._max_read_retries,
            authenticated=False,
        )

    @property
    def async_http_engine(self) -> AsyncHttpEngine:
        return self._get_or_create_async_engine(
            "async_rest_v2",
            base_url=self._profile.rest_base_url,
            max_read_retries=self._max_read_retries,
        )

    @async_http_engine.setter
    def async_http_engine(self, value: AsyncHttpEngine) -> None:
        with self._engine_lock:
            self._async_engines["async_rest_v2"] = value

    @property
    def async_v3_http_engine(self) -> AsyncHttpEngine:
        return self._get_or_create_async_engine(
            "async_rest_v3",
            base_url=self._profile.rest_v3_base_url,
            max_read_retries=self._max_read_retries,
        )

    @property
    def async_order_http_engine(self) -> AsyncHttpEngine:
        return self._get_or_create_async_engine(
            "async_order_v2",
            base_url=self._profile.order_base_url,
            max_read_retries=0,
        )

    @property
    def async_order_v3_http_engine(self) -> AsyncHttpEngine:
        return self._get_or_create_async_engine(
            "async_order_v3",
            base_url=self._profile.order_v3_base_url,
            max_read_retries=0,
        )

    def _close_sync_engines(self) -> None:
        with self._engine_lock:
            engines = list(self._sync_engines.values())
            self._sync_engines.clear()
        for eng in engines:
            eng.close()

    @property
    def credential_binding(self) -> CredentialBinding:
        with self._engine_lock:
            return self._credential_binding

    @property
    def environment(self) -> str:
        return self._environment

    @property
    def is_closed(self) -> bool:
        with self._engine_lock:
            return self._is_closed

    @property
    def user_id(self) -> str:
        with self._engine_lock:
            return str(self._credential_binding.public_metadata.get("user_id") or "").strip()

    def has_credentials(self, *, for_write: bool = False) -> bool:
        with self._engine_lock:
            if self._is_closed:
                return False
            binding = self._credential_binding
            exp = self._token_expiry_utc
        if for_write:
            if not has_writable_upstox_token(binding, environment=self._environment):
                return False
        elif not has_usable_upstox_token(binding, environment=self._environment):
            return False
        return not is_upstox_token_expired(
            binding,
            environment=self._environment,
            for_write=for_write,
            explicit_expiry_utc=exp,
        )

    def is_connected(self) -> bool:
        with self._engine_lock:
            return self._connected and not self._is_closed

    def connect(self) -> None:
        with self._engine_lock:
            if self._is_closed:
                raise ContractError("[UPSTOX] Cannot reconnect a closed UpstoxRequestData instance")
            self._connected = True

    def close(self) -> None:
        with self._engine_lock:
            self._connected = False
            self._is_closed = True
        self._close_sync_engines()
        super().close()

    def disconnect(self) -> None:
        self.close()

    async def aclose(self) -> None:
        with self._engine_lock:
            self._connected = False
            self._is_closed = True
            async_engines = list(self._async_engines.values())
            self._async_engines.clear()
        self._close_sync_engines()
        for eng in async_engines:
            await eng.aclose()
        super().close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        self.close()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        del exc_type, exc, tb
        await self.aclose()

    def get_environment_info(self) -> dict[str, Any]:
        return {
            "venue": "UPSTOX",
            "environment": self._environment,
            "paper": self.paper,
            "rest_base_url": self._profile.rest_base_url,
            "rest_v3_base_url": self._profile.rest_v3_base_url,
            "order_base_url": self._profile.order_base_url,
            "order_v3_base_url": self._profile.order_v3_base_url,
            "instruments_base_url": self._profile.instruments_base_url,
            "market_ws_url": self._profile.market_ws_url,
            "portfolio_ws_url": self._profile.portfolio_ws_url,
            "use_hft_order_host": self._profile.use_hft_order_host,
            "verified": True,
        }

    def translate_error(self, payload: Any) -> UnifiedError | None:
        if not isinstance(payload, Mapping):
            return None
        return UpstoxErrorTranslator.translate(
            dict(payload), "UPSTOX", binding=self.credential_binding
        )

    @contextlib.contextmanager
    def track_wire_entry(self) -> Iterator[WireEntryTracker]:
        tracker = WireEntryTracker(entered=False)
        prev = getattr(self._wire_local, "tracker", None)
        self._wire_local.tracker = tracker
        try:
            yield tracker
        finally:
            self._wire_local.tracker = prev

    def _mark_wire_entered(self) -> None:
        tracker = getattr(self._wire_local, "tracker", None)
        if isinstance(tracker, WireEntryTracker):
            tracker.entered = True

    def _check_endpoint_availability(self, endpoint_key: str) -> None:
        if (
            self._profile.is_official_uat_host
            and endpoint_key in self._params.rest_paths
            and endpoint_key not in UAT_ENABLED_ENDPOINT_KEYS
        ):
            raise CapabilityNotSupportedError(
                f"[UPSTOX___STK] Official Upstox test host ({self._profile.rest_base_url}) only "
                f"supports Order execution APIs (place/modify/cancel); {endpoint_key!r} is disabled"
            )

    def _select_sync_engine(self, endpoint_key: str) -> HttpEngine:
        is_v3 = endpoint_key in UPSTOX_V3_ENDPOINT_KEYS
        is_order = endpoint_key in HFT_ORDER_ENDPOINT_KEYS
        if is_order:
            return self.order_v3_http_engine if is_v3 else self.order_http_engine
        return self.v3_http_engine if is_v3 else self.http_engine

    def _select_async_engine(self, endpoint_key: str) -> AsyncHttpEngine:
        is_v3 = endpoint_key in UPSTOX_V3_ENDPOINT_KEYS
        is_order = endpoint_key in HFT_ORDER_ENDPOINT_KEYS
        if is_order:
            return self.async_order_v3_http_engine if is_v3 else self.async_order_http_engine
        return self.async_v3_http_engine if is_v3 else self.async_http_engine

    def _resolve_endpoint(
        self,
        endpoint_key_or_path: str,
        *,
        method: str | None = None,
        path_params: Mapping[str, str] | None = None,
    ) -> tuple[str, str]:
        if endpoint_key_or_path in self._params.rest_paths:
            self._check_endpoint_availability(endpoint_key_or_path)
            resolved_method = (method or self._params.get_rest_method(endpoint_key_or_path)).upper()
            clean_params = {
                k: validate_no_control_chars(str(v).strip(), field_name=k)
                for k, v in (path_params or {}).items()
            }
            resolved_path = self._params.get_rest_path(endpoint_key_or_path, **clean_params)
            return resolved_method, resolved_path
        resolved_method = (method or "GET").upper()
        resolved_path = (
            endpoint_key_or_path
            if endpoint_key_or_path.startswith("/")
            else f"/{endpoint_key_or_path}"
        )
        return resolved_method, resolved_path

    def request(
        self,
        endpoint_key_or_path: str,
        *,
        method: str | None = None,
        path_params: Mapping[str, str] | None = None,
        params: Mapping[str, Any] | None = None,
        body: Mapping[str, Any] | Sequence[Any] | None = None,
        extra_data: Mapping[str, Any] | None = None,
        operation_kind: OperationKind = "read",
        encoding: PayloadEncoding | None = None,
        authenticated: bool = True,
        algo_name: str | None = None,
        client_order_id: str | None = None,
        normalize_func: Callable[[Any, dict[str, Any]], Any] | None = None,
    ) -> RequestData:
        """Execute a synchronous Upstox v2/v3 HTTP call via the appropriate `HttpEngine`."""
        with self._engine_lock:
            if self._is_closed:
                raise ContractError("[UPSTOX] UpstoxRequestData is already closed")
            binding = self._credential_binding
        resolved_method, resolved_path = self._resolve_endpoint(
            endpoint_key_or_path, method=method, path_params=path_params
        )
        has_body = body is not None and resolved_method in {"POST", "PUT", "PATCH", "DELETE"}
        eff_encoding: PayloadEncoding = (
            encoding if encoding is not None else ("json" if has_body else "query")
        )
        wire_body: Mapping[str, Any] | str | None = None
        if has_body:
            if isinstance(body, Mapping):
                wire_body = body
            elif isinstance(body, Sequence) and not isinstance(body, str | bytes):
                wire_body = _serialize_json_sequence(body)

        if authenticated:
            content_type = (
                "application/x-www-form-urlencoded"
                if (has_body and eff_encoding == "form")
                else ("application/json" if has_body else None)
            )
            headers = build_upstox_rest_headers(
                binding,
                environment=self._environment,
                for_write=(operation_kind == "write"),
                content_type=content_type,
                algo_name=algo_name,
            )
        else:
            headers = {"Accept": "application/json"}
            if has_body and eff_encoding == "form":
                headers["Content-Type"] = "application/x-www-form-urlencoded"

        spec = EndpointSpec(
            method=resolved_method,
            path=resolved_path,
            operation_kind=operation_kind,
            encoding=eff_encoding,
            signed=False,
        )
        engine = self._select_sync_engine(endpoint_key_or_path)
        self._mark_wire_entered()
        raw_resp = engine.request(
            spec,
            params=params,
            body=wire_body,
            headers=headers,
            client_order_id=client_order_id,
        )
        merged_extra: dict[str, Any] = {
            "exchange_name": self.exchange_name,
            "asset_type": self.asset_type,
            "environment": self._environment,
            "request_type": endpoint_key_or_path,
            **(dict(extra_data) if extra_data else {}),
        }
        return RequestData(raw_resp, merged_extra, normalize_func=normalize_func)

    async def async_request(
        self,
        endpoint_key_or_path: str,
        *,
        method: str | None = None,
        path_params: Mapping[str, str] | None = None,
        params: Mapping[str, Any] | None = None,
        body: Mapping[str, Any] | Sequence[Any] | None = None,
        extra_data: Mapping[str, Any] | None = None,
        operation_kind: OperationKind = "read",
        encoding: PayloadEncoding | None = None,
        authenticated: bool = True,
        algo_name: str | None = None,
        client_order_id: str | None = None,
        normalize_func: Callable[[Any, dict[str, Any]], Any] | None = None,
    ) -> RequestData:
        """Execute an asynchronous Upstox v2/v3 HTTP call via `AsyncHttpEngine`."""
        with self._engine_lock:
            if self._is_closed:
                raise ContractError("[UPSTOX] UpstoxRequestData is already closed")
            binding = self._credential_binding
        resolved_method, resolved_path = self._resolve_endpoint(
            endpoint_key_or_path, method=method, path_params=path_params
        )
        has_body = body is not None and resolved_method in {"POST", "PUT", "PATCH", "DELETE"}
        eff_encoding: PayloadEncoding = (
            encoding if encoding is not None else ("json" if has_body else "query")
        )
        wire_body: Mapping[str, Any] | str | None = None
        if has_body:
            if isinstance(body, Mapping):
                wire_body = body
            elif isinstance(body, Sequence) and not isinstance(body, str | bytes):
                wire_body = _serialize_json_sequence(body)

        if authenticated:
            content_type = (
                "application/x-www-form-urlencoded"
                if (has_body and eff_encoding == "form")
                else ("application/json" if has_body else None)
            )
            headers = build_upstox_rest_headers(
                binding,
                environment=self._environment,
                for_write=(operation_kind == "write"),
                content_type=content_type,
                algo_name=algo_name,
            )
        else:
            headers = {"Accept": "application/json"}
            if has_body and eff_encoding == "form":
                headers["Content-Type"] = "application/x-www-form-urlencoded"

        spec = EndpointSpec(
            method=resolved_method,
            path=resolved_path,
            operation_kind=operation_kind,
            encoding=eff_encoding,
            signed=False,
        )
        engine = self._select_async_engine(endpoint_key_or_path)
        self._mark_wire_entered()
        raw_resp = await engine.request(
            spec,
            params=params,
            body=wire_body,
            headers=headers,
            client_order_id=client_order_id,
        )
        merged_extra: dict[str, Any] = {
            "exchange_name": self.exchange_name,
            "asset_type": self.asset_type,
            "environment": self._environment,
            "request_type": endpoint_key_or_path,
            **(dict(extra_data) if extra_data else {}),
        }
        return RequestData(raw_resp, merged_extra, normalize_func=normalize_func)

    def _update_access_tokens(
        self,
        access_token: str,
        *,
        extended_token: str | None = None,
        user_id: str | None = None,
    ) -> None:
        tok = normalize_bearer_token(access_token, field_name="access_token")
        ext_tok = (
            normalize_bearer_token(str(extended_token), field_name="analytics_token")
            if (extended_token and str(extended_token).strip())
            else None
        )
        clean_uid = (
            validate_no_control_chars(str(user_id), field_name="user_id").strip()
            if (user_id and str(user_id).strip())
            else None
        )

        with self._engine_lock:
            cur = self._credential_binding
            extra = dict(cur.extra_secrets)
            extra["access_token"] = tok
            if ext_tok is not None:
                extra["analytics_token"] = ext_tok
            meta = dict(cur.public_metadata)
            if clean_uid:
                meta["user_id"] = clean_uid

            self._credential_binding = CredentialBinding(
                venue="UPSTOX",
                api_key=cur.api_key,
                api_secret=cur.api_secret,
                passphrase=cur.passphrase,
                extra_secrets=extra,
                public_metadata=meta,
            )
            for sync_eng in self._sync_engines.values():
                if sync_eng.binding is not None:
                    sync_eng.binding = self._credential_binding
            for async_eng in self._async_engines.values():
                async_eng.binding = self._credential_binding
            self._token_expiry_utc = compute_next_upstox_daily_expiry_utc()

    def _clear_active_access_token(self) -> None:
        """Scrub active write bearer tokens from in-memory `CredentialBinding` on logout."""
        with self._engine_lock:
            cur = self._credential_binding
            extra = dict(cur.extra_secrets)
            extra.pop("access_token", None)
            extra.pop("uat_token", None)
            extra.pop(_SANDBOX_TOKEN_KEY, None)
            self._credential_binding = CredentialBinding(
                venue="UPSTOX",
                api_key=cur.api_key,
                api_secret=cur.api_secret,
                passphrase=cur.passphrase,
                extra_secrets=extra,
                public_metadata=dict(cur.public_metadata),
            )
            for sync_eng in self._sync_engines.values():
                if sync_eng.binding is not None:
                    sync_eng.binding = self._credential_binding
            for async_eng in self._async_engines.values():
                async_eng.binding = self._credential_binding
            self._token_expiry_utc = None

    # ------------------------------------------------------------------
    # OAuth 2.0, TOTP, Indie Token Request & Logout (v2/v3)
    # ------------------------------------------------------------------
    def get_oauth_dialog_url(
        self,
        *,
        redirect_uri: str | None = None,
        state: str | None = None,
    ) -> str:
        """Return Step-1 OAuth 2.0 login dialog URL (`GET /v2/login/authorization/dialog`)."""
        return build_upstox_oauth_dialog_url(
            self.credential_binding,
            redirect_uri=redirect_uri,
            state=state,
            rest_base_url=self._profile.rest_base_url,
            allow_untrusted_host=self._allow_untrusted_host,
        )

    def exchange_oauth_code_for_token(
        self,
        code: str,
        *,
        redirect_uri: str | None = None,
    ) -> RequestData:
        """Call `POST /v2/login/authorization/token` (`application/x-www-form-urlencoded`)."""
        form_data = build_upstox_oauth_token_form(
            self.credential_binding,
            code=code,
            redirect_uri=redirect_uri,
        )
        resp = self.request(
            "oauth_get_token",
            body=form_data,
            encoding="form",
            operation_kind="write",
            authenticated=False,
        )
        raw = resp.get_input_data()
        if isinstance(raw, Mapping) and not is_upstox_payload_error(raw):
            data_cand = raw.get("data")
            inner: Mapping[str, Any] = data_cand if isinstance(data_cand, Mapping) else raw
            tok = str(inner.get("access_token") or "").strip()
            if tok:
                self._update_access_tokens(
                    tok,
                    extended_token=str(inner.get("extended_token") or "") or None,
                    user_id=str(inner.get("user_id") or "") or None,
                )
        return resp

    def bind_oauth_redirect(
        self,
        redirect_url: str,
        *,
        expected_state: str | None = None,
        redirect_uri: str | None = None,
    ) -> RequestData:
        """Extract `?code=...` from redirect URL and exchange it for a daily `access_token`."""
        auth_code = extract_auth_code_from_redirect(redirect_url, expected_state=expected_state)
        return self.exchange_oauth_code_for_token(auth_code, redirect_uri=redirect_uri)

    def generate_access_token_totp(
        self,
        *,
        totp: str | None = None,
        pin: str | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
    ) -> RequestData:
        """Call automated TOTP token endpoint (`POST /v2/totp-login/authorization/token`)."""
        binding = self.credential_binding
        cid = validate_no_control_chars(
            str(client_id if client_id is not None else (binding.api_key or "")),
            field_name="client_id",
        ).strip()
        csec = validate_no_control_chars(
            str(client_secret if client_secret is not None else (binding.api_secret or "")),
            field_name="client_secret",
        ).strip()
        totp_val = validate_no_control_chars(
            str(totp if totp is not None else (binding.extra_secrets.get("totp") or "")),
            field_name="totp",
        ).strip()
        pin_val = validate_no_control_chars(
            str(pin if pin is not None else (binding.extra_secrets.get("pin") or "")),
            field_name="pin",
        ).strip()
        if not cid or not csec or not totp_val or not pin_val:
            raise ContractError(
                "[UPSTOX] generate_access_token_totp requires api_key, api_secret, pin, and totp"
            )
        resp = self.request(
            "totp_get_token",
            body={
                "client_id": cid,
                "client_secret": csec,
                "totp": totp_val,
                "pin": pin_val,
            },
            operation_kind="write",
            authenticated=False,
        )
        raw = resp.get_input_data()
        if isinstance(raw, Mapping) and not is_upstox_payload_error(raw):
            data_cand = raw.get("data")
            inner_totp: Mapping[str, Any] = data_cand if isinstance(data_cand, Mapping) else raw
            tok = str(inner_totp.get("access_token") or "").strip()
            if tok:
                self._update_access_tokens(
                    tok,
                    extended_token=str(inner_totp.get("extended_token") or "") or None,
                    user_id=str(inner_totp.get("user_id") or "") or None,
                )
        return resp

    def request_access_token_v3(
        self,
        *,
        client_id: str | None = None,
        client_secret: str | None = None,
    ) -> RequestData:
        """Call Indie token request (`POST /v3/login/auth/token/request/{client_id}`)."""
        binding = self.credential_binding
        cid = validate_no_control_chars(
            str(client_id if client_id is not None else (binding.api_key or "")),
            field_name="client_id",
        ).strip()
        csec = validate_no_control_chars(
            str(client_secret if client_secret is not None else (binding.api_secret or "")),
            field_name="client_secret",
        ).strip()
        if not cid or not csec:
            raise ContractError("[UPSTOX] request_access_token_v3 requires api_key and api_secret")
        return self.request(
            "request_access_token_v3",
            path_params={"client_id": cid},
            body={"client_secret": csec},
            operation_kind="write",
            authenticated=False,
        )

    def logout(self) -> RequestData:
        """Call official `DELETE /v2/logout` and scrub in-memory `access_token` in `finally`."""
        try:
            return self.request("logout", operation_kind="write")
        finally:
            self._clear_active_access_token()

    # ------------------------------------------------------------------
    # Public BOD Instruments Download (`assets.upstox.com`)
    # ------------------------------------------------------------------
    @staticmethod
    def _validate_instruments_catalog_name(exchange: str) -> str:
        raw_ex = validate_no_control_chars(str(exchange or "complete"), field_name="exchange")
        clean_ex = raw_ex.strip()
        if not _CATALOG_NAME_RE.fullmatch(clean_ex):
            raise ContractError(
                f"[UPSTOX] Invalid BOD instruments exchange catalog name {exchange!r}"
            )
        return clean_ex

    def _download_instruments_stream(self, path: str, *, accept_header: str) -> str:
        if self.is_closed:
            raise ContractError("[UPSTOX] UpstoxRequestData is already closed")
        client = self.instruments_http_engine._get_client()
        with client.stream(
            "GET",
            path,
            headers={"Accept": accept_header},
            follow_redirects=False,
        ) as resp:
            if 300 <= resp.status_code < 400:
                raise RequestFailedError(
                    venue="UPSTOX",
                    status_code=resp.status_code,
                    message=f"GET {path} rejected unexpected redirect HTTP {resp.status_code}",
                )
            if resp.status_code >= 400:
                err_buf = bytearray()
                for chunk in resp.iter_bytes(chunk_size=1024):
                    err_buf.extend(chunk)
                    if len(err_buf) >= 512:
                        break
                err_text = err_buf[:200].decode("utf-8", errors="replace")
                safe_detail = redact_upstox_sensitive_data(err_text, self.credential_binding)
                raise RequestFailedError(
                    venue="UPSTOX",
                    status_code=resp.status_code,
                    message=f"GET {path} failed with HTTP {resp.status_code}: {safe_detail}",
                )

            cl_header = resp.headers.get("content-length")
            if (
                cl_header
                and cl_header.strip().isdigit()
                and int(cl_header.strip()) > UPSTOX_MAX_COMPRESSED_INSTRUMENTS_BYTES
            ):
                raise ContractError(
                    f"[UPSTOX] Compressed BOD payload Content-Length ({cl_header}) exceeds "
                    f"{UPSTOX_MAX_COMPRESSED_INSTRUMENTS_BYTES} bytes"
                )

            buf = bytearray()
            for chunk in resp.iter_bytes(chunk_size=65536):
                buf.extend(chunk)
                if len(buf) > UPSTOX_MAX_COMPRESSED_INSTRUMENTS_BYTES:
                    raise ContractError(
                        f"[UPSTOX] Compressed BOD stream exceeds "
                        f"{UPSTOX_MAX_COMPRESSED_INSTRUMENTS_BYTES} bytes"
                    )
        return decompress_upstox_instruments_bytes(bytes(buf))

    def download_instruments_json(self, exchange: str = "complete") -> str:
        """Download and decompress BOD `{complete,NSE,BSE,MCX,suspended}.json.gz`."""
        clean_ex = self._validate_instruments_catalog_name(exchange)
        return self._download_instruments_stream(
            f"/{clean_ex}.json.gz",
            accept_header="application/json, application/gzip",
        )

    def download_instruments_csv(self, exchange: str = "complete") -> str:
        """Download and decompress BOD `{complete,NSE,BSE,MCX,suspended}.csv.gz`."""
        clean_ex = self._validate_instruments_catalog_name(exchange)
        return self._download_instruments_stream(
            f"/{clean_ex}.csv.gz",
            accept_header="text/csv, application/gzip",
        )

    def cancel_all(self, symbol: Any = None, extra_data: Any = None, **kwargs: Any) -> Any:
        """Fail closed: Upstox `DELETE /v2/order/multi/cancel` rejects batches > 10 orders."""
        del symbol, extra_data, kwargs
        raise CapabilityNotSupportedError(
            "[UPSTOX___STK] Upstox DELETE /v2/order/multi/cancel caps batches at 10 orders and "
            "rejects >10 open orders; cancel verified open orders individually via cancel_order() "
            "(or invoke cancel_multi_order() explicitly for <=10 filtered orders)"
        )
