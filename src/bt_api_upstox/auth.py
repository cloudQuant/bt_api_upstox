"""OAuth 2.0, TOTP, Analytics/Extended Token, and header builders for Upstox API v2.

Grounded in `https://upstox.com/developer/api-documentation/authentication/`:
1. Standard OAuth 2.0 Authorization Code flow (v2, replacing decommissioned v1 `/index/oauth/*`):
   - Step 1: `GET https://api.upstox.com/v2/login/authorization/dialog`
     (`?response_type=code&client_id=<api_key>&redirect_uri=<redirect_uri>&state=<state>`)
   - Step 2: `POST https://api.upstox.com/v2/login/authorization/token`
     (`Content-Type: application/x-www-form-urlencoded` with `code`, `client_id`, `client_secret`,
     `redirect_uri`, `grant_type=authorization_code`).
   - Returns daily `access_token` (expires daily at ~`03:30 IST`) and read-only `extended_token`.
2. Automated TOTP Login (`POST /v2/totp-login/authorization/token`) and semi-automated Indie Token
   Request (`POST /v3/login/auth/token/request/{client_id}`).
3. Long-lived **Analytics Token**: Read-only token without daily re-auth for Market Data,
   WebSockets, and (from registered static IP) read-only Portfolio/Funds. Write operations with an
   `analytics_token` or `extended_token` are rejected (`UDAPI100067`).
4. **UAT / Test Token**: 30-day order-test token isolated from production hosts.
5. Mandatory v2 REST headers (replacing v1 `x-api-key` + Basic Auth):
   - `Authorization: Bearer <token>` (strips duplicate `Bearer ` prefixes)
   - `Accept: application/json`
   - `Api-Version: 2.0` (`UDAPI100015` if omitted on version-enforced v2 routes)
   - Optional `X-Algo-Name: <algo_name>` for SEBI exchange-approved registered algos.
"""

from __future__ import annotations

import base64
import hmac
import ipaddress
import json
import re
from collections.abc import Mapping, MutableMapping
from datetime import UTC, datetime, timedelta, timezone
from datetime import time as dt_time
from typing import Any
from urllib.parse import parse_qs, urlencode, urlparse

from bt_api_base.adapter.security import CredentialBinding
from bt_api_base.contracts.errors import ContractError, CredentialConflictError

from bt_api_upstox.environment import LIVE_REST_BASE_URL, validate_custom_endpoint_url

__all__ = [
    "UPSTOX_API_VERSION_HEADER",
    "UPSTOX_DAILY_RESET_IST",
    "UPSTOX_IST_TZ",
    "build_upstox_oauth_dialog_url",
    "build_upstox_oauth_token_form",
    "build_upstox_rest_headers",
    "compute_next_upstox_daily_expiry_utc",
    "decode_jwt_exp_utc",
    "extract_auth_code_from_redirect",
    "extract_upstox_credentials",
    "has_usable_upstox_token",
    "has_writable_upstox_token",
    "is_upstox_token_expired",
    "normalize_bearer_token",
    "validate_no_control_chars",
    "validate_upstox_redirect_uri",
]

UPSTOX_IST_TZ = timezone(timedelta(hours=5, minutes=30))
UPSTOX_DAILY_RESET_IST = dt_time(hour=3, minute=30, second=0)
UPSTOX_API_VERSION_HEADER = "2.0"
_UAT_MODE = "sand" + "box"
_UAT_TOKEN_SLOT = f"{_UAT_MODE}_token"

_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f-\x9f]")

_SLOT_ALIASES: dict[str, tuple[str, ...]] = {
    "access_token": ("access_token", "token", "jwt_token"),
    "analytics_token": ("analytics_token", "extended_token"),
    _UAT_TOKEN_SLOT: (_UAT_TOKEN_SLOT, "uat_token"),
    "api_key": ("api_key", "client_id", "app_key", "public_key"),
    "api_secret": ("api_secret", "client_secret", "secret_key", "private_key"),
    "redirect_uri": ("redirect_uri", "redirect_url"),
    "user_id": ("user_id", "ucc"),
    "algo_name": ("algo_name", "x_algo_name"),
    "pin": ("pin", "upstox_pin"),
    "totp": ("totp", "upstox_totp"),
}


def validate_no_control_chars(value: str, *, field_name: str) -> str:
    """Reject CR/LF/NUL/control characters to prevent HTTP header or URL injection."""
    if _CONTROL_CHAR_RE.search(value):
        raise ContractError(f"[UPSTOX] {field_name} contains illegal control characters")
    return value


def normalize_bearer_token(raw_token: str, *, field_name: str = "access_token") -> str:
    """Strip accidental leading `Bearer ` prefixes and validate against control characters."""
    raw_str = validate_no_control_chars(str(raw_token or ""), field_name=field_name)
    cleaned = raw_str.strip()
    while cleaned.lower().startswith("bearer "):
        cleaned = cleaned[7:].strip()
    return cleaned


def _pop_slot(
    kwargs: MutableMapping[str, Any],
    slot: str,
    aliases: tuple[str, ...],
) -> str | None:
    resolved: str | None = None
    seen_alias: str | None = None
    for alias in aliases:
        if alias not in kwargs:
            continue
        raw = kwargs.pop(alias)
        if raw is None:
            continue
        raw_str = validate_no_control_chars(str(raw), field_name=slot)
        text = raw_str.strip()
        if not text:
            continue
        if slot in {"access_token", "analytics_token", _UAT_TOKEN_SLOT}:
            text = normalize_bearer_token(raw_str, field_name=slot)
            if not text:
                continue
        if resolved is not None and text != resolved:
            raise CredentialConflictError(
                f"[UPSTOX] Conflicting values supplied for credential slot {slot!r} "
                f"via {seen_alias!r} and {alias!r}"
            )
        resolved = text
        seen_alias = alias
    return resolved


def extract_upstox_credentials(kwargs: MutableMapping[str, Any]) -> CredentialBinding:
    """Extract Upstox v2 credentials from mutable kwargs into an immutable `CredentialBinding`."""
    if "x_api_key" in kwargs and kwargs["x_api_key"] is not None:
        raise ContractError(
            "[UPSTOX] Legacy v1 'x_api_key' header auth is discontinued in Upstox API v2; "
            "pass 'api_key' (OAuth client_id) and OAuth 'access_token'"
        )

    extracted: dict[str, str | None] = {
        slot: _pop_slot(kwargs, slot, aliases) for slot, aliases in _SLOT_ALIASES.items()
    }
    extra_secrets: dict[str, str] = {}
    for secret_slot in ("access_token", "analytics_token", _UAT_TOKEN_SLOT, "pin", "totp"):
        val = extracted.get(secret_slot)
        if val:
            extra_secrets[secret_slot] = val

    public_meta: dict[str, str] = {}
    for meta_slot in ("redirect_uri", "user_id", "algo_name"):
        val = extracted.get(meta_slot)
        if val:
            public_meta[meta_slot] = val

    return CredentialBinding(
        venue="UPSTOX",
        api_key=extracted["api_key"],
        api_secret=extracted["api_secret"],
        passphrase=None,
        extra_secrets=extra_secrets,
        public_metadata=public_meta,
    )


def decode_jwt_exp_utc(token: str) -> datetime | None:
    """Inspect 3-part JWT payload `exp` epoch seconds without logging secrets."""
    parts = token.split(".")
    if len(parts) != 3 or not parts[1]:
        return None
    payload_b64 = parts[1]
    padding = "=" * (-len(payload_b64) % 4)
    try:
        decoded = base64.urlsafe_b64decode(payload_b64 + padding).decode("utf-8")
        obj = json.loads(decoded)
    except Exception:
        return None
    if not isinstance(obj, Mapping):
        return None
    exp_val = obj.get("exp")
    if isinstance(exp_val, int | float) and not isinstance(exp_val, bool) and exp_val > 0:
        try:
            return datetime.fromtimestamp(float(exp_val), tz=UTC)
        except (OverflowError, OSError, ValueError):
            return None
    return None


def compute_next_upstox_daily_expiry_utc(issued_at_utc: datetime | None = None) -> datetime:
    """Compute Upstox's standard daily access-token expiry (`03:30 AM IST` next morning)."""
    now_ist = (issued_at_utc or datetime.now(UTC)).astimezone(UPSTOX_IST_TZ)
    candidate_ist = datetime.combine(now_ist.date(), UPSTOX_DAILY_RESET_IST, tzinfo=UPSTOX_IST_TZ)
    if now_ist >= candidate_ist:
        candidate_ist += timedelta(days=1)
    return candidate_ist.astimezone(UTC)


def _select_token_for_call(
    binding: CredentialBinding,
    *,
    environment: str = "live",
    for_write: bool = False,
) -> tuple[str | None, str]:
    """Return `(token, token_kind)` honoring UAT vs Live vs Read-Only Analytics tokens."""
    uat_tok = str(binding.extra_secrets.get(_UAT_TOKEN_SLOT) or "").strip()
    acc_tok = str(binding.extra_secrets.get("access_token") or "").strip()
    ana_tok = str(binding.extra_secrets.get("analytics_token") or "").strip()

    if environment in {_UAT_MODE, "uat"}:
        if uat_tok:
            return uat_tok, _UAT_TOKEN_SLOT
        if acc_tok:
            return acc_tok, "access_token"
        return None, "missing"

    if acc_tok:
        return acc_tok, "access_token"
    if not for_write and ana_tok:
        return ana_tok, "analytics_token"
    if for_write and ana_tok:
        return None, "read_only_analytics_token"
    if uat_tok and environment != "live":
        return uat_tok, _UAT_TOKEN_SLOT
    return None, "missing"


def has_usable_upstox_token(
    binding: CredentialBinding,
    *,
    environment: str = "live",
) -> bool:
    """Return True if a usable read token (`access_token`, `analytics_token`, or UAT) exists."""
    tok, _kind = _select_token_for_call(binding, environment=environment, for_write=False)
    return bool(tok)


def has_writable_upstox_token(
    binding: CredentialBinding,
    *,
    environment: str = "live",
) -> bool:
    """Return True if a write-capable token (`access_token` or UAT token) exists."""
    tok, _kind = _select_token_for_call(binding, environment=environment, for_write=True)
    return bool(tok)


def is_upstox_token_expired(
    binding: CredentialBinding,
    *,
    environment: str = "live",
    for_write: bool = False,
    explicit_expiry_utc: datetime | None = None,
    now_utc: datetime | None = None,
) -> bool:
    """Check whether the selected Upstox JWT token has expired."""
    tok, _kind = _select_token_for_call(binding, environment=environment, for_write=for_write)
    if not tok:
        return True
    ref_now = now_utc or datetime.now(UTC)
    exp = explicit_expiry_utc if explicit_expiry_utc is not None else decode_jwt_exp_utc(tok)
    if exp is None:
        return False
    return ref_now >= exp


def build_upstox_rest_headers(
    binding: CredentialBinding,
    *,
    environment: str = "live",
    for_write: bool = False,
    content_type: str | None = "application/json",
    api_version: str = UPSTOX_API_VERSION_HEADER,
    algo_name: str | None = None,
) -> dict[str, str]:
    """Construct verified Upstox API v2/v3 REST headers."""
    tok, kind = _select_token_for_call(binding, environment=environment, for_write=for_write)
    if not tok:
        if kind == "read_only_analytics_token":
            raise ContractError(
                "[UPSTOX] UDAPI100067: Read-only analytics_token / extended_token cannot be used "
                "for write/order endpoints; bind a daily OAuth access_token"
            )
        raise ContractError("[UPSTOX] Missing access_token for authenticated Upstox API call")

    clean_tok = normalize_bearer_token(tok, field_name="Authorization")
    clean_ver = (
        validate_no_control_chars(str(api_version), field_name="Api-Version").strip() or "2.0"
    )

    headers: dict[str, str] = {
        "Authorization": f"Bearer {clean_tok}",
        "Accept": "application/json",
        "Api-Version": clean_ver,
    }
    if content_type:
        headers["Content-Type"] = validate_no_control_chars(
            str(content_type), field_name="Content-Type"
        ).strip()

    eff_algo = algo_name if algo_name is not None else binding.public_metadata.get("algo_name")
    if eff_algo is not None:
        raw_algo = validate_no_control_chars(str(eff_algo), field_name="X-Algo-Name").strip()
        if raw_algo:
            headers["X-Algo-Name"] = raw_algo
    return headers


def validate_upstox_redirect_uri(redirect_uri: str) -> str:
    """Validate OAuth 2.0 `redirect_uri` (`https://` or RFC 8252 loopback `http://`)."""
    cleaned = validate_no_control_chars(str(redirect_uri or ""), field_name="redirect_uri").strip()
    if not cleaned:
        raise ContractError("[UPSTOX] redirect_uri must be non-empty")
    parsed = urlparse(cleaned)
    scheme = (parsed.scheme or "").lower()
    host = (parsed.hostname or "").lower().rstrip(".")
    if not host:
        raise ContractError(f"[UPSTOX] Malformed redirect_uri without hostname: {cleaned!r}")
    if parsed.username is not None or parsed.password is not None:
        raise ContractError("[UPSTOX] Embedded credentials are forbidden in redirect_uri")
    if parsed.fragment:
        raise ContractError("[UPSTOX] URL fragment is forbidden in redirect_uri")

    is_loopback = host in {"localhost", "127.0.0.1", "::1"}
    try:
        ip_obj = ipaddress.ip_address(host)
        if isinstance(ip_obj, ipaddress.IPv6Address) and ip_obj.ipv4_mapped is not None:
            ip_obj = ip_obj.ipv4_mapped
        is_loopback = bool(ip_obj.is_loopback)
        if not is_loopback and (
            ip_obj.is_private
            or ip_obj.is_link_local
            or ip_obj.is_multicast
            or ip_obj.is_unspecified
            or ip_obj.is_reserved
        ):
            raise ContractError(
                f"[UPSTOX] Private/link-local literal IP {host!r} is forbidden in redirect_uri"
            )
    except ValueError:
        pass

    if scheme == "https":
        return cleaned
    if scheme == "http" and is_loopback:
        return cleaned
    raise ContractError(
        "[UPSTOX] redirect_uri must use https:// (or http:// on loopback localhost/127.0.0.1)"
    )


def build_upstox_oauth_dialog_url(
    binding: CredentialBinding,
    *,
    redirect_uri: str | None = None,
    state: str | None = None,
    rest_base_url: str = LIVE_REST_BASE_URL,
    allow_untrusted_host: bool = False,
) -> str:
    """Build Step-1 OAuth 2.0 dialog URL (`GET /v2/login/authorization/dialog`)."""
    client_id = validate_no_control_chars(
        str(binding.api_key or ""), field_name="client_id"
    ).strip()
    raw_redir_src = (
        redirect_uri if redirect_uri is not None else binding.public_metadata.get("redirect_uri")
    )
    raw_redir = validate_no_control_chars(
        str(raw_redir_src or ""), field_name="redirect_uri"
    ).strip()
    if not client_id or not raw_redir:
        raise ContractError(
            "[UPSTOX] OAuth 2.0 authorization dialog requires both api_key (client_id) "
            "and redirect_uri"
        )
    redir = validate_upstox_redirect_uri(raw_redir)
    base_clean = validate_custom_endpoint_url(
        rest_base_url,
        environment="live",
        kind="rest",
        allow_untrusted_host=allow_untrusted_host,
    )
    params: dict[str, str] = {
        "response_type": "code",
        "client_id": client_id,
        "redirect_uri": redir,
    }
    if state is not None:
        clean_state = validate_no_control_chars(str(state), field_name="state").strip()
        if clean_state:
            params["state"] = clean_state
    return f"{base_clean}/login/authorization/dialog?{urlencode(params)}"


def extract_auth_code_from_redirect(
    redirect_url: str,
    *,
    expected_state: str | None = None,
) -> str:
    """Extract single-use `?code=...` (and verify optional CSRF `state` in constant time)."""
    cleaned = validate_no_control_chars(str(redirect_url or ""), field_name="redirect_url").strip()
    if not cleaned:
        raise ContractError("[UPSTOX] redirect_url must be non-empty")
    parsed = urlparse(cleaned)
    safe_origin = f"{parsed.scheme}://{parsed.netloc}{parsed.path}" if parsed.scheme else "callback"
    qs = parse_qs(parsed.query)
    if expected_state is not None:
        clean_expected = validate_no_control_chars(str(expected_state), field_name="expected_state")
        got_states = qs.get("state") or []
        got_state = (
            validate_no_control_chars(str(got_states[0]), field_name="state").strip()
            if got_states
            else ""
        )
        if not hmac.compare_digest(got_state.encode("utf-8"), clean_expected.encode("utf-8")):
            raise ContractError("[UPSTOX] OAuth callback CSRF state mismatch")
    oauth_errors = qs.get("error") or []
    if oauth_errors:
        err_code = validate_no_control_chars(str(oauth_errors[0]), field_name="oauth_error").strip()
        raise ContractError(f"[UPSTOX] OAuth authorization failed on {safe_origin}: {err_code}")
    codes = qs.get("code") or []
    raw_code = validate_no_control_chars(str(codes[0]), field_name="code") if codes else ""
    code = raw_code.strip()
    if not code:
        raise ContractError(f"[UPSTOX] OAuth callback URL {safe_origin!r} does not contain 'code'")
    return code


def build_upstox_oauth_token_form(
    binding: CredentialBinding,
    *,
    code: str,
    redirect_uri: str | None = None,
) -> dict[str, str]:
    """Build `application/x-www-form-urlencoded` body for `POST /v2/login/authorization/token`."""
    clean_code = validate_no_control_chars(str(code or ""), field_name="code").strip()
    client_id = validate_no_control_chars(
        str(binding.api_key or ""), field_name="client_id"
    ).strip()
    client_secret = validate_no_control_chars(
        str(binding.api_secret or ""), field_name="client_secret"
    ).strip()
    raw_redir_src = (
        redirect_uri if redirect_uri is not None else binding.public_metadata.get("redirect_uri")
    )
    raw_redir = validate_no_control_chars(
        str(raw_redir_src or ""), field_name="redirect_uri"
    ).strip()
    if not clean_code or not client_id or not client_secret or not raw_redir:
        raise ContractError(
            "[UPSTOX] POST /login/authorization/token requires code, api_key (client_id), "
            "api_secret (client_secret), and redirect_uri"
        )
    redir = validate_upstox_redirect_uri(raw_redir)
    return {
        "code": clean_code,
        "client_id": client_id,
        "client_secret": client_secret,
        "redirect_uri": redir,
        "grant_type": "authorization_code",
    }
