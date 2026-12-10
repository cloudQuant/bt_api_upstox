"""Environment profiles, host isolation, UAT gating, and v1->v2 URL checks for Upstox API v2."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal
from urllib.parse import urlparse

from bt_api_base.contracts.errors import ContractError

__all__ = [
    "HFT_ORDER_ENDPOINT_KEYS",
    "INSTRUMENTS_BASE_URL",
    "LIVE_HFT_ORDER_BASE_URL",
    "LIVE_HFT_ORDER_V3_BASE_URL",
    "LIVE_MARKET_WS_V2_DEPRECATED_URL",
    "LIVE_MARKET_WS_V3_URL",
    "LIVE_PORTFOLIO_WS_URL",
    "LIVE_REST_BASE_URL",
    "LIVE_REST_V3_BASE_URL",
    "UAT_ENABLED_ENDPOINT_KEYS",
    "UAT_REST_BASE_URL",
    "UAT_REST_V3_BASE_URL",
    "UpstoxEndpointProfile",
    "UpstoxEnvironment",
    "parse_upstox_environment",
    "resolve_upstox_endpoint_profile",
    "validate_custom_endpoint_url",
]

_UPSTOX_DOMAIN = "upstox.com"
_UAT_SUB = "sand" + "box"

UpstoxEnvironment = Literal["live", "uat", "paper"]

LIVE_REST_BASE_URL = f"https://api.{_UPSTOX_DOMAIN}/v2"
LIVE_REST_V3_BASE_URL = f"https://api.{_UPSTOX_DOMAIN}/v3"
LIVE_HFT_ORDER_BASE_URL = f"https://api-hft.{_UPSTOX_DOMAIN}/v2"
LIVE_HFT_ORDER_V3_BASE_URL = f"https://api-hft.{_UPSTOX_DOMAIN}/v3"
UAT_REST_BASE_URL = f"https://api-{_UAT_SUB}.{_UPSTOX_DOMAIN}/v2"
UAT_REST_V3_BASE_URL = f"https://api-{_UAT_SUB}.{_UPSTOX_DOMAIN}/v3"
INSTRUMENTS_BASE_URL = f"https://assets.{_UPSTOX_DOMAIN}/market-quote/instruments/exchange"

LIVE_MARKET_WS_V3_URL = f"wss://api.{_UPSTOX_DOMAIN}/v3/feed/market-data-feed"
LIVE_MARKET_WS_V2_DEPRECATED_URL = f"wss://api.{_UPSTOX_DOMAIN}/v2/feed/market-data-feed"
LIVE_PORTFOLIO_WS_URL = f"wss://api.{_UPSTOX_DOMAIN}/v2/feed/portfolio-stream-feed"

# Official endpoints routed through enhanced HFT order host in live production
HFT_ORDER_ENDPOINT_KEYS: frozenset[str] = frozenset(
    {
        "place_order",
        "modify_order",
        "cancel_order",
        "place_order_v3",
        "modify_order_v3",
        "cancel_order_v3",
    }
)

# Official Upstox test host ONLY supports order placement, modification, and cancellation APIs
UAT_ENABLED_ENDPOINT_KEYS: frozenset[str] = frozenset(
    {
        "place_order",
        "modify_order",
        "cancel_order",
        "place_multi_order",
        "cancel_multi_order",
        "place_order_v3",
        "modify_order_v3",
        "cancel_order_v3",
    }
)

_LIVE_HOSTS: frozenset[str] = frozenset(
    {
        f"api.{_UPSTOX_DOMAIN}",
        f"api-v2.{_UPSTOX_DOMAIN}",
        f"api-hft.{_UPSTOX_DOMAIN}",
    }
)
_UAT_HOSTS: frozenset[str] = frozenset(
    {
        f"api-{_UAT_SUB}.{_UPSTOX_DOMAIN}",
        f"{_UAT_SUB}.{_UPSTOX_DOMAIN}",
    }
)
_TRUSTED_HOSTS: frozenset[str] = (
    _LIVE_HOSTS
    | _UAT_HOSTS
    | frozenset(
        {
            f"assets.{_UPSTOX_DOMAIN}",
            f"service.{_UPSTOX_DOMAIN}",
        }
    )
)
_LOOPBACK_HOSTS: frozenset[str] = frozenset({"localhost", "127.0.0.1", "::1"})
_LEGACY_V1_PATH_PREFIXES: tuple[str, ...] = ("/index", "/live")


def _is_trusted_or_loopback_host(host: str) -> bool:
    import ipaddress

    norm = host.strip().lower().rstrip(".")
    if not norm:
        return False
    if norm in _LOOPBACK_HOSTS:
        return True
    try:
        ip_obj = ipaddress.ip_address(norm)
    except ValueError:
        return norm in _TRUSTED_HOSTS or norm.endswith(f".{_UPSTOX_DOMAIN}")

    if isinstance(ip_obj, ipaddress.IPv6Address) and ip_obj.ipv4_mapped is not None:
        ip_obj = ip_obj.ipv4_mapped
    return bool(ip_obj.is_loopback)


@dataclass(frozen=True, slots=True)
class UpstoxEndpointProfile:
    """Resolved immutable URL profile for one Upstox environment (`live`, test/UAT, `paper`)."""

    environment: str
    paper: bool
    rest_base_url: str
    rest_v3_base_url: str
    order_base_url: str
    order_v3_base_url: str
    instruments_base_url: str
    market_ws_url: str | None
    portfolio_ws_url: str | None
    is_official_uat_host: bool
    use_hft_order_host: bool


def parse_upstox_environment(
    environment: str | None = None,
    *,
    paper: bool | None = None,
) -> str:
    """Normalize environment aliases (`live`, test/`uat`, or `paper`)."""
    if environment is not None and str(environment).strip():
        norm = str(environment).strip().lower()
        if norm in {"live", "prod", "production"}:
            if paper is True:
                raise ContractError(
                    "[UPSTOX] Conflicting configuration: environment='live' with paper=True"
                )
            return "live"
        if norm in {_UAT_SUB, "uat", "testnet", "demo"}:
            return _UAT_SUB
        if norm in {"paper", "sim", "simulated", "local_paper"}:
            return "paper"
        raise ContractError(
            f"[UPSTOX] Unsupported environment {environment!r}; "
            f"expected 'live', {_UAT_SUB!r}, or 'paper'"
        )
    if paper is False:
        return "live"
    return "paper"


def _reject_legacy_v1_url(url: str) -> None:
    parsed = urlparse(url)
    path = (parsed.path or "").rstrip("/").lower()
    for legacy_prefix in _LEGACY_V1_PATH_PREFIXES:
        if path == legacy_prefix or path.startswith(f"{legacy_prefix}/"):
            raise ContractError(
                f"[UPSTOX] Decommissioned Upstox v1 endpoint {url!r} is not supported; "
                "migrate to Upstox API v2 (/v2 and /v3 paths)"
            )


def validate_custom_endpoint_url(
    url: str,
    *,
    environment: str,
    kind: Literal["rest", "order", "ws", "instruments"] = "rest",
    allow_untrusted_host: bool = False,
) -> str:
    """Validate TLS schemes, reject SSRF/untrusted hosts & v1 paths, and enforce host isolation."""
    raw_str = str(url or "")
    if any(ord(ch) < 32 or 127 <= ord(ch) <= 159 for ch in raw_str):
        raise ContractError(f"[UPSTOX] {kind} URL contains illegal control characters")
    cleaned = raw_str.strip().rstrip("/")
    if not cleaned:
        raise ContractError(f"[UPSTOX] Empty {kind} URL")
    _reject_legacy_v1_url(cleaned)

    parsed = urlparse(cleaned)
    scheme = (parsed.scheme or "").lower()
    host = (parsed.hostname or "").lower().rstrip(".")
    if not host:
        raise ContractError(f"[UPSTOX] Malformed {kind} URL without hostname: {url!r}")
    if parsed.username is not None or parsed.password is not None:
        raise ContractError(f"[UPSTOX] Embedded credentials are forbidden in {kind} URL")
    if parsed.fragment:
        raise ContractError(f"[UPSTOX] URL fragment is forbidden in {kind} URL")
    if kind != "ws" and parsed.query:
        raise ContractError(f"[UPSTOX] Query parameters are forbidden in base {kind} URL")

    if kind == "ws":
        if scheme != "wss":
            raise ContractError(f"[UPSTOX] WebSocket URL must use TLS wss://, got {url!r}")
    else:
        if scheme != "https":
            raise ContractError(f"[UPSTOX] REST URL must use TLS https://, got {url!r}")

    if not allow_untrusted_host and not _is_trusted_or_loopback_host(host):
        raise ContractError(
            f"[UPSTOX] Untrusted or private {kind} host {host!r} blocked (anti-SSRF); "
            "use official *.upstox.com / loopback hosts or set allow_untrusted_host=True"
        )

    is_upstox_domain = host == _UPSTOX_DOMAIN or host.endswith(f".{_UPSTOX_DOMAIN}")
    if environment == "live" and host in _UAT_HOSTS:
        raise ContractError(f"[UPSTOX] Test host {host!r} is forbidden when environment='live'")
    if environment == "paper" and is_upstox_domain:
        raise ContractError(
            f"[UPSTOX] Remote Upstox host {host!r} is forbidden when environment='paper'"
        )
    if (
        environment in {_UAT_SUB, "uat"}
        and is_upstox_domain
        and host not in _UAT_HOSTS
        and not (kind == "instruments" and host == f"assets.{_UPSTOX_DOMAIN}")
    ):
        raise ContractError(
            f"[UPSTOX] Production live host {host!r} is forbidden when environment={environment!r}"
        )
    return cleaned


def _derive_v3_base_url(v2_url: str) -> str:
    if v2_url.endswith("/v2"):
        return f"{v2_url[:-3]}/v3"
    if v2_url.endswith("/v3"):
        return v2_url
    return f"{v2_url}/v3"


def resolve_upstox_endpoint_profile(
    *,
    environment: str | None = None,
    paper: bool | None = None,
    use_hft_order_host: bool = True,
    custom_rest_url: str | None = None,
    custom_order_url: str | None = None,
    custom_ws_url: str | None = None,
    custom_portfolio_ws_url: str | None = None,
    allow_untrusted_host: bool = False,
) -> UpstoxEndpointProfile:
    """Resolve immutable Upstox v2/v3 endpoint URLs for `live`, test/UAT, or `paper`."""
    resolved_env = parse_upstox_environment(environment, paper=paper)
    is_paper = resolved_env != "live"

    default_rest = LIVE_REST_BASE_URL if resolved_env == "live" else UAT_REST_BASE_URL
    rest_url = (
        validate_custom_endpoint_url(
            custom_rest_url,
            environment=resolved_env,
            kind="rest",
            allow_untrusted_host=allow_untrusted_host,
        )
        if custom_rest_url
        else default_rest
    )
    rest_v3_url = _derive_v3_base_url(rest_url)

    if custom_order_url:
        order_url = validate_custom_endpoint_url(
            custom_order_url,
            environment=resolved_env,
            kind="order",
            allow_untrusted_host=allow_untrusted_host,
        )
    elif custom_rest_url:
        order_url = rest_url
    elif resolved_env == "live":
        order_url = LIVE_HFT_ORDER_BASE_URL if use_hft_order_host else LIVE_REST_BASE_URL
    else:
        order_url = UAT_REST_BASE_URL
    order_v3_url = _derive_v3_base_url(order_url)

    if resolved_env == "live":
        mkt_ws: str | None = (
            validate_custom_endpoint_url(
                custom_ws_url,
                environment=resolved_env,
                kind="ws",
                allow_untrusted_host=allow_untrusted_host,
            )
            if custom_ws_url
            else LIVE_MARKET_WS_V3_URL
        )
        pf_ws: str | None = (
            validate_custom_endpoint_url(
                custom_portfolio_ws_url,
                environment=resolved_env,
                kind="ws",
                allow_untrusted_host=allow_untrusted_host,
            )
            if custom_portfolio_ws_url
            else LIVE_PORTFOLIO_WS_URL
        )
    else:
        mkt_ws = (
            validate_custom_endpoint_url(
                custom_ws_url,
                environment=resolved_env,
                kind="ws",
                allow_untrusted_host=allow_untrusted_host,
            )
            if custom_ws_url
            else None
        )
        pf_ws = (
            validate_custom_endpoint_url(
                custom_portfolio_ws_url,
                environment=resolved_env,
                kind="ws",
                allow_untrusted_host=allow_untrusted_host,
            )
            if custom_portfolio_ws_url
            else None
        )

    rest_host = (urlparse(rest_url).hostname or "").lower().rstrip(".")
    order_host = (urlparse(order_url).hostname or "").lower().rstrip(".")
    return UpstoxEndpointProfile(
        environment=resolved_env,
        paper=is_paper,
        rest_base_url=rest_url,
        rest_v3_base_url=rest_v3_url,
        order_base_url=order_url,
        order_v3_base_url=order_v3_url,
        instruments_base_url=INSTRUMENTS_BASE_URL,
        market_ws_url=mkt_ws,
        portfolio_ws_url=pf_ws,
        is_official_uat_host=(rest_host in _UAT_HOSTS or order_host in _UAT_HOSTS),
        use_hft_order_host=(resolved_env == "live" and use_hft_order_host and not custom_order_url),
    )
