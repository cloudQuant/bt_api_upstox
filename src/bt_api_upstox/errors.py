"""Official Upstox API v2/v3 `UDAPI*` error translation, write-safety classification, & redaction.

Grounded in `https://upstox.com/developer/api-documentation/error-codes/` and endpoint docs:
- Standard Upstox v2 error envelope:
  `{"status": "error", "errors": [{"errorCode": "UDAPI100050", "message": "..."}]}`
- Official `UDAPI*` error codes:
  - `UDAPI10000`: Request not supported / malformed URL -> `INVALID_PARAMETER`
  - `UDAPI10005`: Too Many Requests Sent (HTTP 429) -> `RATE_LIMIT_EXCEEDED`
  - `UDAPI100010`: Order not found -> `ORDER_NOT_FOUND`
  - `UDAPI100015`: API Version does not exist (missing `Api-Version` header) -> `INVALID_PARAMETER`
  - `UDAPI100016`: Invalid Credentials (OAuth code / secret invalid) -> `INVALID_API_KEY`
  - `UDAPI100036` / `UDAPI100038`: Invalid Input -> `INVALID_PARAMETER`
  - `UDAPI100050`: Invalid or expired access token -> `INVALID_API_KEY` (auth error)
  - `UDAPI100067`: Not permitted with `extended_token` / `analytics_token` -> `PERMISSION_DENIED`
  - `UDAPI100068`: Invalid OAuth `redirect_uri` / `client_id` -> `INVALID_API_KEY`
  - `UDAPI100073`: Your `client_id` is inactive -> `PERMISSION_DENIED`
  - `UDAPI100074`: Place Order API accessible only 5:30 AM to 12:00 AM IST -> `PERMISSION_DENIED`
  - `UDAPI1010`: Order ID accepts only alphanumeric characters and `-` -> `INVALID_PARAMETER`
  - `UDAPI1023`: Order ID is required -> `INVALID_PARAMETER`
  - `UDAPI1052`: AMO orders cannot be placed during active market hours -> `INVALID_ORDER`
  - `UDAPI1087` / `UDAPI1088`: Insufficient funds / margin -> `INSUFFICIENT_BALANCE`
  - `UDAPI1158`: Market orders restricted without market protection -> `INVALID_ORDER`
  - `UDAPI1161`: MCX orders via API temporarily disabled -> `PERMISSION_DENIED`
  - `UDAPI100500`: Unexpected internal server error -> `INTERNAL_ERROR` (`EXECUTION_UNKNOWN`!)
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, ClassVar

from bt_api_base.adapter.errors import DeclarativeErrorTranslator
from bt_api_base.adapter.security import CredentialBinding
from bt_api_base.error import UnifiedError, UnifiedErrorCode

__all__ = [
    "ClassifiedUpstoxError",
    "UPSTOX_AMBIGUOUS_WRITE_CODES",
    "UPSTOX_AUTH_ERROR_CODES",
    "UpstoxErrorTranslator",
    "classify_upstox_error",
    "extract_upstox_error_fields",
    "extract_upstox_error_from_exception",
    "is_upstox_payload_error",
    "redact_upstox_payload",
    "redact_upstox_sensitive_data",
]

UPSTOX_AUTH_ERROR_CODES: frozenset[str] = frozenset(
    {
        "UDAPI100016",
        "UDAPI100050",
        "UDAPI100068",
        "UDAPI100073",
    }
)
UPSTOX_AMBIGUOUS_WRITE_CODES: frozenset[str] = frozenset(
    {
        "UDAPI100500",
        "UDAPI500",
    }
)

_JWT_PATTERN = re.compile(r"\beyJ[A-Za-z0-9_-]*\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b")
_BEARER_PATTERN = re.compile(r"(?i)(Bearer\s+)([A-Za-z0-9._~+/-]+)")
_TOKEN_KV_PATTERN = re.compile(
    r"(?i)(access[-_]token|analytics[-_]token|extended[-_]token|sandbox[-_]token|uat[-_]token|"
    r"client_secret|api_secret|x[-_]api[-_]key|pin|totp|code)"
    r"([\"'\s:=]+)([^\s\"',}&]+)"
)
_URL_SECRET_QUERY_PATTERN = re.compile(
    r"(?i)([?&](?:code|token|access_token|analytics_token|extended_token|client_secret|"
    r"api_secret|pin|totp)=)([^&#\s\"']+)"
)


@dataclass(frozen=True, slots=True)
class ClassifiedUpstoxError:
    """Structured Upstox error classification driving write-safety & snapshot checks."""

    code: str
    property_path: str
    message: str
    unified_code: UnifiedErrorCode
    definite_reject: bool
    execution_unknown: bool
    is_auth_error: bool


_SENSITIVE_DICT_KEYS: frozenset[str] = frozenset(
    {
        "access_token",
        "analytics_token",
        "extended_token",
        "sandbox_token",
        "uat_token",
        "token",
        "jwt_token",
        "authorization",
        "api_secret",
        "client_secret",
        "secret_key",
        "private_key",
        "x_api_key",
        "x-api-key",
        "pin",
        "totp",
        "code",
    }
)


def redact_upstox_payload(
    value: Any,
    binding: CredentialBinding | None = None,
) -> Any:
    """Recursively scrub secrets from error mappings/sequences before attaching to `context`."""
    if isinstance(value, str):
        return redact_upstox_sensitive_data(value, binding)
    if isinstance(value, Mapping):
        out: dict[str, Any] = {}
        for k, v in value.items():
            k_str = str(k)
            if k_str.strip().lower() in _SENSITIVE_DICT_KEYS and v is not None:
                out[k_str] = "***REDACTED***"
            else:
                out[k_str] = redact_upstox_payload(v, binding)
        return out
    if isinstance(value, list):
        return [redact_upstox_payload(item, binding) for item in value]
    if isinstance(value, tuple):
        return tuple(redact_upstox_payload(item, binding) for item in value)
    return value


def redact_upstox_sensitive_data(
    text: str,
    binding: CredentialBinding | None = None,
) -> str:
    """Scrub OAuth Bearer JWTs, client secrets, auth codes, PINs, and TOTPs from diagnostics."""
    if not text:
        return ""
    scrubbed = _JWT_PATTERN.sub("***REDACTED_JWT***", text)
    scrubbed = _BEARER_PATTERN.sub(r"\1***REDACTED***", scrubbed)
    scrubbed = _URL_SECRET_QUERY_PATTERN.sub(r"\1***REDACTED***", scrubbed)
    scrubbed = _TOKEN_KV_PATTERN.sub(r"\1\2***REDACTED***", scrubbed)
    if binding is not None:
        candidates = [
            binding.api_key,
            binding.api_secret,
            binding.passphrase,
            *binding.extra_secrets.values(),
        ]
        for secret in candidates:
            if secret and len(secret) >= 4:
                scrubbed = scrubbed.replace(secret, "***REDACTED***")
    return scrubbed


def extract_upstox_error_fields(payload: Any) -> tuple[str, str, str] | None:
    """Extract `(error_code, property_path, message)` from Upstox v2/v3 error JSON."""
    if not isinstance(payload, Mapping):
        return None

    status = str(payload.get("status") or "").strip().lower()
    raw_errors = payload.get("errors")

    # 1. Official Upstox v2 `errors: [{"errorCode" | "error_code": "UDAPI...", "message": "..."}]`
    if isinstance(raw_errors, list) and raw_errors and status != "success":
        first = raw_errors[0]
        if isinstance(first, Mapping):
            code = str(
                first.get("errorCode")
                or first.get("error_code")
                or first.get("code")
                or "UPSTOX_ERROR"
            ).strip()
            prop = str(first.get("propertyPath") or first.get("property_path") or "").strip()
            msg = str(first.get("message") or first.get("errorMessage") or code).strip()
            return code, prop, msg

    # 2. Direct single error object / Problem schema (`errorCode` / `error_code`)
    direct_code = payload.get("errorCode") or payload.get("error_code")
    if direct_code is not None and status != "success":
        code = str(direct_code).strip()
        prop = str(payload.get("propertyPath") or payload.get("property_path") or "").strip()
        msg = str(
            payload.get("message") or payload.get("errorMessage") or payload.get("detail") or code
        ).strip()
        return code, prop, msg

    # 3. OAuth / Gateway error envelope (`status == "error"` or `"error": "invalid_grant"`)
    if status in {"error", "failure", "failed"}:
        err_key = str(payload.get("error") or "UPSTOX_ERROR").strip()
        msg = str(
            payload.get("error_description")
            or payload.get("message")
            or payload.get("title")
            or "Upstox API returned status=error"
        ).strip()
        return err_key, "", msg

    if (
        status != "success"
        and payload.get("error") is not None
        and isinstance(payload.get("error"), str)
    ):
        err_code = str(payload["error"]).strip()
        msg = str(payload.get("error_description") or payload.get("message") or err_code).strip()
        return err_code, "", msg

    return None


def is_upstox_payload_error(payload: Any) -> bool:
    """Return True if a parsed JSON payload represents an Upstox error response."""
    return extract_upstox_error_fields(payload) is not None


def _refine_message_unified_code(
    code: str, message: str, default: UnifiedErrorCode
) -> UnifiedErrorCode:
    lower = message.lower()
    if "insufficient" in lower or "shortfall" in lower or "margin" in lower and "exceed" in lower:
        return UnifiedErrorCode.INSUFFICIENT_BALANCE
    if "order not found" in lower or "no order found" in lower:
        return UnifiedErrorCode.ORDER_NOT_FOUND
    if "already cancel" in lower:
        return UnifiedErrorCode.ORDER_CANCELLED
    if "already complete" in lower or "already traded" in lower or "already filled" in lower:
        return UnifiedErrorCode.ORDER_ALREADY_FILLED
    if "rate limit" in lower or "too many request" in lower:
        return UnifiedErrorCode.RATE_LIMIT_EXCEEDED
    if "invalid token" in lower or "token expired" in lower:
        return UnifiedErrorCode.INVALID_API_KEY
    if "instrument" in lower and ("invalid" in lower or "not found" in lower):
        return UnifiedErrorCode.INVALID_SYMBOL
    if "tick size" in lower or "circuit" in lower or "price band" in lower:
        return UnifiedErrorCode.INVALID_PRICE
    if code in {"invalid_client", "invalid_grant", "unauthorized"}:
        return UnifiedErrorCode.INVALID_API_KEY
    return default


class UpstoxErrorTranslator(DeclarativeErrorTranslator):
    """Declarative Upstox API v2/v3 error translator registered in `VenuePluginManifest`."""

    CODE_FIELDS: ClassVar[tuple[str, ...]] = ("errorCode", "error_code", "error")
    MESSAGE_FIELDS: ClassVar[tuple[str, ...]] = ("message", "error_description", "errorMessage")
    normalize_code_to_str: ClassVar[bool] = True

    ERROR_MAP: ClassVar[dict[str, tuple[UnifiedErrorCode | None, str]]] = {
        "UDAPI10000": (
            UnifiedErrorCode.INVALID_PARAMETER,
            "Request is not supported by Upstox API or URL is malformed",
        ),
        "UDAPI10005": (
            UnifiedErrorCode.RATE_LIMIT_EXCEEDED,
            "Too Many Requests Sent: Upstox API rate limit exceeded",
        ),
        "UDAPI100010": (
            UnifiedErrorCode.ORDER_NOT_FOUND,
            "Order not found on Upstox",
        ),
        "UDAPI100015": (
            UnifiedErrorCode.INVALID_PARAMETER,
            "API Version does not exist or Api-Version header missing",
        ),
        "UDAPI100016": (
            UnifiedErrorCode.INVALID_API_KEY,
            "Invalid Upstox OAuth credentials or authorization code",
        ),
        "UDAPI100036": (
            UnifiedErrorCode.INVALID_PARAMETER,
            "Invalid input parameter passed to Upstox API",
        ),
        "UDAPI100038": (
            UnifiedErrorCode.INVALID_PARAMETER,
            "Invalid input value passed to Upstox API",
        ),
        "UDAPI100050": (
            UnifiedErrorCode.INVALID_API_KEY,
            "Invalid or expired token used to access Upstox API",
        ),
        "UDAPI100067": (
            UnifiedErrorCode.PERMISSION_DENIED,
            "Endpoint is not permitted with a read-only extended_token / analytics_token",
        ),
        "UDAPI100068": (
            UnifiedErrorCode.INVALID_API_KEY,
            "Invalid client_id or redirect_uri for OAuth flow",
        ),
        "UDAPI100073": (
            UnifiedErrorCode.PERMISSION_DENIED,
            "Upstox client_id is inactive",
        ),
        "UDAPI100074": (
            UnifiedErrorCode.PERMISSION_DENIED,
            "Place Order API is accessible only from 5:30 AM to 12:00 AM IST",
        ),
        "UDAPI1010": (
            UnifiedErrorCode.INVALID_PARAMETER,
            "Order ID accepts only alphanumeric characters and '-'",
        ),
        "UDAPI1023": (
            UnifiedErrorCode.INVALID_PARAMETER,
            "Order ID is required",
        ),
        "UDAPI1052": (
            UnifiedErrorCode.INVALID_ORDER,
            "AMO orders cannot be placed during active market hours",
        ),
        "UDAPI1087": (
            UnifiedErrorCode.INSUFFICIENT_BALANCE,
            "Insufficient funds or margin for order",
        ),
        "UDAPI1088": (
            UnifiedErrorCode.INSUFFICIENT_BALANCE,
            "Insufficient margin available in segment",
        ),
        "UDAPI1158": (
            UnifiedErrorCode.INVALID_ORDER,
            "Market orders require valid market_protection or limit price",
        ),
        "UDAPI1161": (
            UnifiedErrorCode.PERMISSION_DENIED,
            "MCX orders via API are disabled for this account",
        ),
        "UDAPI1250": (
            UnifiedErrorCode.INVALID_ORDER,
            "Order rejected by Upstox RMS / exchange rules",
        ),
        "UDAPI100500": (
            UnifiedErrorCode.INTERNAL_ERROR,
            "Unexpected Upstox internal server error",
        ),
    }

    @classmethod
    def translate(
        cls,
        raw_error: dict[str, Any],
        venue: str = "UPSTOX",
        *,
        binding: CredentialBinding | None = None,
    ) -> UnifiedError | None:
        classified = classify_upstox_error(raw_error, binding=binding)
        if classified is None:
            return None
        return UnifiedError(
            code=classified.unified_code,
            category=cls._get_category(classified.unified_code),
            venue=venue,
            message=classified.message,
            original_error=f"{classified.code}: {classified.message}",
            context={"raw_response": redact_upstox_payload(raw_error, binding)},
        )


_AMBIGUOUS_CODE_LOWER: frozenset[str] = frozenset(
    {
        "upstox_error",
        "gateway_timeout",
        "bad_gateway",
        "service_unavailable",
        "internal_server_error",
        "request_timeout",
        "timeout",
    }
)


def _is_ambiguous_write_error(
    norm_code: str,
    message: str,
    *,
    http_status: int | None = None,
) -> bool:
    if http_status is not None and (http_status == 408 or http_status >= 500):
        return True
    if norm_code in UPSTOX_AMBIGUOUS_WRITE_CODES:
        return True
    if norm_code.startswith(("UDAPI5", "UDAPI1005")):
        return True
    if norm_code.lower() in _AMBIGUOUS_CODE_LOWER:
        return True
    low_msg = message.lower()
    return any(
        phrase in low_msg
        for phrase in (
            "timed out",
            "gateway timeout",
            "bad gateway",
            "service unavailable",
            "temporarily unavailable",
            "internal server error",
        )
    )


def classify_upstox_error(
    payload: Any,
    *,
    binding: CredentialBinding | None = None,
    http_status: int | None = None,
) -> ClassifiedUpstoxError | None:
    """Classify an Upstox error payload into definite-reject vs `EXECUTION_UNKNOWN` semantics."""
    extracted = extract_upstox_error_fields(payload)
    if extracted is None:
        return None
    raw_code, prop_path, raw_msg = extracted
    norm_code = raw_code.upper() if raw_code.upper().startswith("UDAPI") else raw_code
    safe_msg = redact_upstox_sensitive_data(raw_msg, binding)

    eff_status = (
        int(http_status)
        if (isinstance(http_status, int) and not isinstance(http_status, bool))
        else None
    )
    is_ambiguous = _is_ambiguous_write_error(norm_code, safe_msg, http_status=eff_status)

    mapped = UpstoxErrorTranslator.ERROR_MAP.get(norm_code)
    if is_ambiguous:
        low_all = f"{norm_code} {safe_msg}".lower()
        default_unified = (
            UnifiedErrorCode.NETWORK_TIMEOUT
            if (eff_status == 408 or "timeout" in low_all or "timed out" in low_all)
            else UnifiedErrorCode.INTERNAL_ERROR
        )
    else:
        default_unified = (
            mapped[0]
            if (mapped is not None and mapped[0] is not None)
            else (
                UnifiedErrorCode.INVALID_PARAMETER
                if norm_code.startswith("UDAPI1")
                else UnifiedErrorCode.INTERNAL_ERROR
            )
        )
    unified_code = (
        default_unified
        if is_ambiguous
        else _refine_message_unified_code(norm_code, safe_msg, default_unified)
    )
    is_auth = not is_ambiguous and (
        norm_code in UPSTOX_AUTH_ERROR_CODES or unified_code == UnifiedErrorCode.INVALID_API_KEY
    )
    return ClassifiedUpstoxError(
        code=norm_code,
        property_path=prop_path,
        message=safe_msg or (mapped[1] if mapped else norm_code),
        unified_code=unified_code,
        definite_reject=not is_ambiguous,
        execution_unknown=is_ambiguous,
        is_auth_error=is_auth,
    )


def extract_upstox_error_from_exception(
    exc: BaseException,
    *,
    binding: CredentialBinding | None = None,
) -> ClassifiedUpstoxError | None:
    """Extract structured Upstox `UDAPI*` error fields from an HTTP `RequestFailedError`."""
    raw_sc = getattr(exc, "status_code", None)
    sc: int | None = None
    if isinstance(raw_sc, int) and not isinstance(raw_sc, bool):
        sc = raw_sc

    decoder = json.JSONDecoder()
    sources: list[str] = []
    body_text = getattr(exc, "response_text", None) or getattr(exc, "body", None)
    if isinstance(body_text, str) and body_text.strip():
        sources.append(body_text.strip())
    msg_str = str(exc)
    if msg_str:
        sources.append(msg_str)

    for src in sources:
        search_pos = 0
        while True:
            brace_idx = src.find("{", search_pos)
            if brace_idx < 0:
                break
            search_pos = brace_idx + 1
            try:
                parsed, _end = decoder.raw_decode(src, brace_idx)
            except ValueError:
                continue
            classified = classify_upstox_error(parsed, binding=binding, http_status=sc)
            if classified is not None:
                return classified

    if sc is not None:
        safe = redact_upstox_sensitive_data(msg_str, binding)
        if sc == 408 or sc >= 500:
            return ClassifiedUpstoxError(
                code=f"HTTP_{sc}",
                property_path="",
                message=safe,
                unified_code=(
                    UnifiedErrorCode.NETWORK_TIMEOUT
                    if sc == 408
                    else UnifiedErrorCode.INTERNAL_ERROR
                ),
                definite_reject=False,
                execution_unknown=True,
                is_auth_error=False,
            )
        if sc == 401:
            return ClassifiedUpstoxError(
                code="UDAPI100050",
                property_path="",
                message=safe,
                unified_code=UnifiedErrorCode.INVALID_API_KEY,
                definite_reject=True,
                execution_unknown=False,
                is_auth_error=True,
            )
        if sc == 403:
            return ClassifiedUpstoxError(
                code="UDAPI100067",
                property_path="",
                message=safe,
                unified_code=UnifiedErrorCode.PERMISSION_DENIED,
                definite_reject=True,
                execution_unknown=False,
                is_auth_error=False,
            )
        if sc == 429:
            return ClassifiedUpstoxError(
                code="UDAPI10005",
                property_path="",
                message=safe,
                unified_code=UnifiedErrorCode.RATE_LIMIT_EXCEEDED,
                definite_reject=True,
                execution_unknown=False,
                is_auth_error=False,
            )
        if sc in {400, 404, 405, 422, 423}:
            return ClassifiedUpstoxError(
                code="UDAPI100036",
                property_path="",
                message=safe,
                unified_code=UnifiedErrorCode.INVALID_PARAMETER,
                definite_reject=True,
                execution_unknown=False,
                is_auth_error=False,
            )
    return None
