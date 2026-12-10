# bt-api-upstox

Official Indian **Upstox Developer API v2 / v3** L1 provider package for `bt_api` (`bt_api_base>=1.0.0,<2.0.0`, Python `>=3.11`, `src/` layout, single `[project.entry-points."bt_api.providers"]` entry point).

## Key Features

- **L1 -> L0 Pure Contract Architecture**: Depends solely on `bt_api_base>=1.0.0,<2.0.0` with zero runtime `bt_api_py` imports, registered via `upstox = "bt_api_upstox.manifest:build_manifest"`.
- **Upstox API v1 -> v2 Migration & Coexisting v3 Support**:
  - Standard OAuth 2.0 Authorization Code flow (`/v2/login/authorization/dialog` + `application/x-www-form-urlencoded` `/v2/login/authorization/token`), Automated TOTP (`/v2/totp-login/authorization/token`), Indie Token Request (`/v3/login/auth/token/request/{client_id}`), and read-only **Analytics Token** (`UDAPI100067` pre-wire write block).
  - Pipe-delimited v2 `instrument_key` (`<SEGMENT>|<ISIN_OR_TOKEN>`, e.g. `NSE_EQ|INE002A01018`, `NSE_FO|43919`, `MCX_FO|432110`, `NSE_INDEX|Nifty 50`), plus automatic resolution of `/v2/market-quote/*` colon-keyed responses (`NSE_EQ:IDEA` -> `NSE_EQ|INE669E01016`).
  - Enhanced low-latency HFT order host routing (`api-hft.upstox.com` for `/order/place`, `/order/modify`, `/order/cancel`), `DELETE /v2/order/cancel?order_id=...` query-parameter cancellation, commodity (`MCX_FO`/`NSE_COM`) lot-count vs equity/F&O unit-count resolution, and automatic `market_protection = -1` on `MARKET` / `SL-M` orders.
  - Historical & Intraday Candles across v2 (`/v2/historical-candle/{key}/{interval}/{to_date}/{from_date}`) and v3 custom intervals (`5m`, `15m`, `1h`), sorted chronologically from Upstox's reverse-chronological `[iso_ist, o, h, l, c, v, oi]` arrays.
  - Pure-Python Proto3 `FeedResponse` decoder for Market Data Feed WebSocket V3 (`ltpc`, `full`, `option_greeks`, `full_d30`) and JSON Portfolio Stream Feed V2 (`order`, `position`, `holding`, `gtt_order`).
- **Three-Environment Isolation**:
  - `live` (`venue_live`): Production Upstox APIs (requires `options["allow_production_write"] = "true"` when `write_enabled=True`).
  - `uat` (`venue_uat`): Isolated Upstox order-testing host (strictly gated to Upstox's 8 supported order execution endpoints).
  - `paper` (`local_paper`): Deterministic offline INR paper ledger (`simulated=True`; resting `LIMIT` orders stay `OPEN` until crossed).
- **Frozen-Safe L1 Containers**: `UpstoxAccountData`, `UpstoxBalanceData`, `UpstoxTickerData`, `UpstoxOrderBookData`, `UpstoxBarData`, `UpstoxOrderData`, `UpstoxTradeData`, `UpstoxPositionData`, and `UpstoxSymbolData`.

## Verification

```bash
pytest -v
ruff check src tests
mypy --config-file pyproject.toml src/bt_api_upstox tests
```
