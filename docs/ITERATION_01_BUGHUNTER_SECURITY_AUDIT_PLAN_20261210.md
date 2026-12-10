# Iteration 01: `bt_api_upstox` 全仓 BugHunter 与安全审计改进迭代计划

- **审计日期**：2026-12-10
- **审计基线**：`dev` 分支 `0e3a5b2`（`main` 分支保持 `2fd888b` 零改动）
- **审计方法**：`claude-bughunter`（状态机/账本事务回滚/并发锁/资源生命周期/数值假值与边界探针）+ `security-audit-skill`（SSRF 与授信主机白名单/常量时间比对/路径穿越与 Gzip 炸弹防护/全链路凭据脱敏/CI-CD 供应链最小权限）
- **审计范围**：100% 覆盖 `src/bt_api_upstox/` 全部 27 个 Python 源文件、`tests/` 全部 6 个测试文件与 18 份 Golden 样本、`pyproject.toml`、`.gitignore` 及 `.github/workflows/{ci,release}.yml`
- **交付门禁**：逐项独立修复 -> 补充确定性离线回归测试 -> `ruff check` + `ruff format --check` + 严格 `mypy` + 双模式 `pytest -W error::ResourceWarning` 全绿 -> 独立原子提交（`BHS-01..BHS-10`），仅修改 `dev` 分支

## 一、已核实缺陷、安全隐患与优化项总览

| 编号 | 严重度 | 类别 | 定位文件（行号） | 问题摘要 | 状态 | 提交哈希 |
|---|---|---|---|---|---|---|
| `BHS-01` | High | 安全 / SSRF / OAuth / DoS | `environment.py:139-174`, `auth.py:296-383`, `instrument_rules.py:45-49`, `feeds/request_base.py:514-548` | `validate_custom_endpoint_url` 未限制授信主机白名单且未拦截云元数据/内网 IP/userinfo（存在 SSRF 与 Bearer Token 外泄风险）；OAuth `redirect_uri` 未校验安全协议、`state` 比对未使用 `hmac.compare_digest` 且 `?error=` 回调会回显原始敏感查询串；BOD `.gz` 解压无字节上限（Gzip 炸弹 OOM）且 `exchange` 文件名未防路径穿越 | Completed | `7de7e6e` |
| `BHS-02` | High | 资源生命周期 / 并发 / 脱敏 | `__init__.py:1-97`, `feeds/request_base.py:139-316,421-460,514-548`, `errors.py:72-108` | 顶层 `__init__.py` 导入即全量加载 HTTP/Driver 重依赖；`UpstoxRequestData` 初始化即急切创建 9 个同步/异步 `HttpEngine`、`aclose()` 漏调 `super().disconnect()`、无上下文管理器、`_update_access_tokens` 无并发锁、`timeout_sec`/`max_read_retries` 未拦截 `bool`/`NaN`/`<=0`；`redact_upstox_sensitive_data` 漏脱敏短段 JWT、URL 查询参数与 `uat_token`/`api_key` | Completed | `a894f3f` |
| `BHS-03` | High | 写安全 / 错误分类 / 索引泄漏 | `errors.py:293-387`, `direct_write_provider.py:322-366,480-810` | `classify_upstox_error` 与 `extract_upstox_error_from_exception` 将网关超时/5xx JSON（如 `UDAPI502`、`gateway_timeout`、HTTP `408` 带 JSON 体）误判为 `DEFINITE_REJECT` 且未排除 `bool` 状态码；直写层发包前未拦截缺正 `price` 的 `LIMIT`/`SL`、带非零 `price` 的 `MARKET`/`SL-M`、越界 `disclosed_quantity`、跨标的 `amend_order` 与未对齐 Tick 的改单触发价；LRU 淘汰漏删 `_order_id_by_tag` 导致内存与陈旧映射永久泄漏 | Completed | `94397d5` |
| `BHS-04` | High | REST 参数安全 / 路径注入 / 异步对等 | `exchange_data.py:194-205`, `feeds/stock.py:163-196,293-575,677-697`, `feeds/request_base.py:70-76` | `get_rest_path` 仅编码 `instrument_key`，`{client_id}`/`{date}`/`{exchange}` 等路径参数未 URL 编码存在路径穿越风险；`make_order` 对拼写错误的 `order_type`/`side` 静默回退为实盘 `"BUY"` 单且 `int(Decimal)` 静默截断小数数量；`place_order`/`modify_order` 未拦截 `bool` 数量与非正限价/触发价；历史 K 线与历史成交未校验 `YYYY-MM-DD` 与 `from_date <= to_date`；缺失 `async_*` 对等方法 | Completed | `11c1736` |
| `BHS-05` | High | 容器跨标的污染 / 状态映射 / K 线时间 | `containers/_helpers.py:168-231`, `orders.py:67-118`, `positions.py:42-159`, `trades.py:98-137`, `bars.py:96-175`, `normalization.py:309-358` | `extract_upstox_quote_item` 在多标的报价字典未命中请求标的时静默回退首个无关股票报价（跨品种行情与盘口污染）；`map_upstox_container_order_status` 对处于 `SUBMITTED`/改单中但已有部分成交的订单漏标 `PARTIAL`；`UpstoxTradeData` 未归一化 `"B"`/`"S"` 方向；`UpstoxPositionData` 忽略目标 `symbol_name` 且含 `isin` 的日内空头仓位会被误判为交割持仓；`UpstoxBarData` `close_time == open_time` 且损坏 K 线时间戳被静默替换为当前时间 | Completed | `f7fcc1a` |
| `BHS-06` | High | WebSocket DoS / Proto3 解码 / 去重与恢复 | `typed_ports.py:72-240,322-610` | Protobuf 与 Portfolio JSON 流缺失 `4 MiB` 单帧字节上限且损坏 Proto3 帧未统一转 `MalformedPayloadError`；`ingest_market_feed_dict` 中 `if ltpc ... elif fullFeed` 分支互斥导致同时携带 `ltpc` 与 `fullFeed` 时丢弃整张五档/三十档盘口；`_f64_to_decimal` 未防 `NaN`/`Inf` 且 `:.4f` 截断汇率衍生品精度；盘口同价档位未聚合且未拦倒挂盘口；缺失 `mark_reconciled()`、`_last_filled_by_order` 无界增长、盘口变动但 `ltt` 未变时 `dedup_key` 碰撞导致实时盘口更新被吞没 | Completed | `a5d16db` |
| `BHS-07` | High | `local_paper` 账本安全 / 负数改单漏洞 / 止损与浮盈 | `_paper_mixin.py:72-475` | **严重账本漏洞**：`_paper_amend_order` 未校验 `new_quantity > 0` 与 `new_quantity >= filled_quantity`（传负数 `-100` 通过 `(-100 % 1) == 0` 会扣减负保证金凭空套出无限可用现金！），且资金不足拒单前已释放原单冻结资金未回滚导致原挂单零保证金裸奔；`LIMIT` 缺 `price` 永久锁死资金；`STOP_LIMIT`/`STOP_MARKET` 缺触发校验与穿盘触发；撤单/改单未校验 `symbol` 归属；改单穿价未即时撮合；`seed_ticker` 未刷新持仓浮盈；订单与成交列表无界增长 | Completed | `0038b8f` |
| `BHS-08` | Medium | Driver 关闭守卫 / 分交易所 BOD 缓存 / 商品单位 | `live_route_driver.py:322-538,650-905` | `subscribe_symbols_batch`、`seed_*`、`export_hot_state`、`raw_target` 缺 `_ensure_open()` 关闭围栏；`_bars` 缓存无界且 `seed_orderbook` 未校验倒挂/非正档位；`get_instrument_spec` 用单一标量 `_specs_fetched_at` 且按单标的过滤解析导致多标的反复重拉 BOD 文件；`fetch_open_orders` 与 `get_order` 对 `MCX_FO`/`NSE_COM` 商品单未统一 `quantity_unit="lots"` | Completed | `a0a8490` |
| `BHS-09` | Medium | 历史 K 线门禁 / 周期时长一致性 / 当日日内回退 | `market_history_provider.py:42-225` | `UpstoxMarketHistoryProvider.fetch` 未校验 `request.bar_duration_seconds == tf_spec.bar_duration_seconds`（传小 duration 会提前放行未收盘 K 线并污染 `close_time_utc`）；未前置校验 `instrument.native_symbol` 合法性；查询当日 IST 日内周期时若历史接口尚未归档当日 K 线缺乏日内端点兜底合并 | Completed | `87d840d` |
| `BHS-10` | Medium | 测试环境隔离 / `.gitignore` / CI-CD 供应链加固 | `tests/conftest.py`, `.gitignore`, `.github/workflows/{ci,release}.yml` | `tests/conftest.py` 未隔离宿主机 `UPSTOX_*` 环境变量；`.gitignore` 漏忽略 `.mypy_cache/`；`ci.yml` 仍残留旧世代 `bt_api_base>=0.15,<1.0` 与不存在的 `ruff check bt_api_upstox` 且缺 `dev` 分支/`mypy`/`-W error::ResourceWarning`/`persist-credentials: false`；`release.yml` 重复构建、缺 `twine check` 制品隔离且无条件传空 `PYPI_API_TOKEN` 破坏 OIDC Trusted Publishing | Completed | `b4fa532` |

## 二、逐项修复方案与验收标准

### 1. `BHS-01`：授信主机白名单与反 SSRF、OAuth 常量时间校验与错误脱敏、BOD Gzip 限额与防路径穿越
- **修复内容**：在 `environment.py` 为 `validate_custom_endpoint_url` 增加授信 Upstox 域名白名单（生产/HFT/UAT/`assets.upstox.com`/`*.upstox.com` 及本地回环测试地址）、拒绝 URL 内嵌 userinfo/query/fragment 及私网/链路本地 `169.254.0.0/16`/多播/保留 IP（除非显式 `allow_untrusted_host=True`）；在 `auth.py` 校验 `redirect_uri` 协议（`https://` 或本地回环 `http://`），对 OAuth `state` 采用 `hmac.compare_digest` 常量时间比对，并对含 `?error=` 或缺 `code` 的回调 URL 脱敏报错；在 `instrument_rules.py` 为 `decompress_upstox_instruments_bytes` 增加流式 `max_decompressed_bytes`（默认 `128 MiB`）防 Gzip 炸弹；在 `feeds/request_base.py` 严格校验 BOD `exchange` 标识符 `^[A-Za-z0-9_-]{1,32}$`。
- **验收断言**：云元数据 IP、非授信外部域名、内嵌账密 URL、伪造 OAuth `state`、超限 Gzip 载荷与 `../` 路径穿越均被确定性拦截。

### 2. `BHS-02`：顶层 PEP 562 惰性导出、`UpstoxRequestData` 惰性并发安全引擎与上下文生命周期及全链路脱敏
- **修复内容**：将 `src/bt_api_upstox/__init__.py` 改为 `TYPE_CHECKING` + PEP 562 `__getattr__`/`__dir__` 惰性加载；在 `UpstoxRequestData` 中校验正有限 `timeout_sec` 与非负整数 `max_read_retries`（拒绝 `bool`），在 `RLock` 保护下按需惰性创建次级同步与全部 `AsyncHttpEngine`，补齐 `close()`、`__enter__`/`__exit__`/`__aenter__`/`__aexit__` 及 `aclose()` 中的 `super().disconnect()`，并对 BOD 下载错误与令牌更新加锁与脱敏；在 `errors.py` 增强 `redact_upstox_sensitive_data` 覆盖任意段长 `eyJ*` JWT、URL 查询敏感参数与全部凭据槽位。
- **验收断言**：导入 `bt_api_upstox` 零 `HttpEngine` 实例化；`with` / `async with` 正常释放同步与异步引擎且零 `ResourceWarning`；短 JWT 与 URL `?code=...&client_secret=...` 全部脱敏。

### 3. `BHS-03`：写安全模糊错误归类、发包前委托与改单不变量校验及活跃单 Tag 索引淘汰清理
- **修复内容**：在 `errors.py` 排除 `bool` 状态码，将 HTTP `408`/`>=500`、`UDAPI5*`/`UDAPI1005*` 及 `gateway_timeout`/`service_unavailable`/`timeout` 模糊错误统一归类为 `execution_unknown=True`；在 `UpstoxDirectWriteProvider` 发包前拦截缺正 `price` 的 `LIMIT`/`SL`、带非零 `price` 的 `MARKET`/`SL-M`、非法 `disclosed_quantity`（`bool`/负数/`> wire_qty`）、跨标的 `amend_order`、非正或未对齐 `tick_size` 的改单价格/触发价；在 `_record_tracked_order` LRU 淘汰时同步清理 `_order_id_by_tag`。
- **验收断言**：HTTP 502/408 带 JSON 错误体返回 `WriteStatus.EXECUTION_UNKNOWN`；非法限价/市价/冰山量/跨标的改单在 `wire_attempts == 0` 前置确定性拒单；超容量淘汰后 `_order_id_by_tag` 无陈旧泄漏。

### 4. `BHS-04`：路径参数全量 URL 编码、REST 严格参数门禁（禁静默转买单/截断数量）与 `async_*` 对等接口
- **修复内容**：在 `exchange_data.py` 对 `get_rest_path` 所有模板参数执行非空与控制字符校验及 `quote(val, safe="")`；在 `feeds/stock.py` 移除 `make_order` 未知方向静默回退 `"BUY"` 与小数数量静默截断，严格校验 `place_order`/`modify_order`/`get_brokerage`/`convert_position` 的非 `bool` 正整数数量及非负有限价格，校验历史 K 线与历史成交 `YYYY-MM-DD` 格式及 `from_date <= to_date`；补齐核心 `async_*` REST 方法。
- **验收断言**：路径参数含 `/` 或 `?` 被安全编码或拦截；`make_order(..., order_type="typo-limit")`、`quantity=True`、`volume="1.5"`、`from_date > to_date` 均抛 `ContractError`；`async_*` 方法通过 `MockTransport` 验证。

### 5. `BHS-05`：容器跨标的防污染、部分成交状态对齐、买卖方向归一化、持仓精确匹配与 K 线时间严谨化
- **修复内容**：修复 `extract_upstox_quote_item` 在指定 `symbol_name` 未命中多标的报价字典时返回空字典而非首项其他股票；统一 `map_upstox_container_order_status` 在 `SUBMITTED`/`ACCEPTED` 下对 `0 < filled < orig` 映射 `PARTIAL`、`filled >= orig > 0` 映射 `COMPLETED`；在 `UpstoxTradeData` 与 `live_route_driver.py` 归一化 `"B"`/`"S"` 为 `"BUY"`/`"SELL"`；为 `extract_upstox_position_row` 增加 `target_symbol` 过滤并收紧 `is_holding` 判定防止含 `isin` 的日内空头仓位被误判；修正 `UpstoxBarData.close_time = open_time + bar_duration_seconds` 并在 `project_upstox_bar_snapshots` 开启严格时间戳解析。
- **验收断言**：多标的报文查询不存在标的绝不返回其他股票价格；改单中部分成交单状态为 `PARTIAL`；含 `isin` 的日内 `-100` 仓位保持 `SHORT`；损坏 K 线时间戳抛 `MalformedPayloadError`。

### 6. `BHS-06`：WebSocket `4 MiB` 帧限额、`fullFeed` 盘口保留、8 位小数安全转换、`mark_reconciled()` 与无碰撞去重
- **修复内容**：在 `typed_ports.py` 为 Protobuf 与 JSON 流入口增加 `4 MiB` 帧大小上限并将损坏 Proto3 帧统一转为 `MalformedPayloadError`；修复 `ingest_market_feed_dict` 优先合并 `fullFeed` + `ltpc` 防止丢弃盘口；加固 `_f64_to_decimal` 拦截 `NaN`/`Inf` 并保留 8 位小数精度（兼容汇率衍生品 `0.0025` Tick）；合并盘口同价档位并拦截倒挂盘口；新增 `mark_reconciled()`、将 `_last_filled_by_order` 升级为有界 `OrderedDict` LRU，并为盘口/行情/持仓 `dedup_key` 纳入 `currentTs` 与帧序号防止 `ltt` 不变时丢弃实时盘口更新。
- **验收断言**：`>4 MiB` 或截断 Proto3 帧抛 `MalformedPayloadError`；同 `ltt` 下连续 BBO 变动帧均完整产出且盘口不丢失；`mark_reconciled()` 恢复 `is_healthy == True`。

### 7. `BHS-07`：`local_paper` 负数改单套现漏洞封堵、锁原子回滚、限价/止损撮合、撤改标的校验与持仓浮盈记账
- **修复内容**：在 `_paper_place_order` 强制校验 `LIMIT`/`STOP_LIMIT` 正 `price`、`STOP_LIMIT`/`STOP_MARKET` 正 `stop_price`（及 `tick_size` 对齐）；在 `_paper_amend_order` 与 `_paper_cancel_order` 校验 `request.symbol` 与原单一致；封堵 `_paper_amend_order` 负数/零数量与 `< filled_quantity` 或 `> max_qty` 漏洞，保证新保证金不足拒单时原冻结资金 100% 原子保留，并在改单后若价格穿盘立即撮合；在 `seed_ticker` 支持止损单触发与敞口持仓 `mark_price`/`unrealized_pnl` 动态重算（同步计入 `get_account_summary`）；对 `_paper_orders` 与 `_paper_fills` 实施 `16384` 有界容量控制。
- **验收断言**：负数/零改单量、跨标的撤改单、无价格限价单全部确定性拒单且原冻结余额零损；资金不足改单失败后原挂单锁定保证金不变；改价穿盘与止损穿盘即时成交；行情变动后持仓与账户总权益浮盈精确更新。

### 8. `BHS-08`：`UpstoxLiveRouteDriver` 全方法关闭围栏、有界 K 线缓存、按交易所 BOD 缓存与商品 `"lots"` 单位统一
- **修复内容**：为 `subscribe_symbols_batch`、`seed_*`、`export_hot_state`、`raw_target` 补齐 `_ensure_open()`；将 `_bars` 升级为 `OrderedDict` LRU（`512` 上限）并在 `seed_orderbook` 校验正价格/数量与非倒挂盘口；将 BOD 合约缓存升级为按交易所文件（`NSE`/`BSE`/`MCX`）全量解析与独立 TTL 计时；在 `fetch_open_orders` 与 `get_order` 中对 `MCX_FO`/`NSE_COM` 统一设置 `quantity_unit="lots"`。
- **验收断言**：`driver.close()` 后调用任意种子/订阅/导出方法必抛 `ContractError`；同一交易所多标的查询在 TTL 内仅下载一次 `.json.gz`；MCX 挂单与查单 `quantity_unit == "lots"`。

### 9. `BHS-09`：`UpstoxMarketHistoryProvider` 周期时长一致性校验、标的前置校验与当日日内 K 线兜底
- **修复内容**：在 `UpstoxMarketHistoryProvider.fetch` 强制校验 `request.bar_duration_seconds == tf_spec.bar_duration_seconds` 与 `parse_upstox_symbol(instrument.native_symbol)`；当查询窗口覆盖当日 IST 日期、周期支持日内且历史归档返回空时，自动合并 `intraday_only=True` 当日已收盘 K 线。
- **验收断言**：篡改 `bar_duration_seconds` 必抛 `INVALID_HISTORY_REQUEST`；当日日内窗口可平滑获取已收盘分钟线且严格过滤未收盘 bar。

### 10. `BHS-10`：测试宿主机环境隔离、`.gitignore` 完善与 GitHub Actions CI/Release 供应链加固
- **修复内容**：在 `tests/conftest.py` 增加 `autouse` fixture 清理宿主机 `UPSTOX_*` 环境变量；在 `.gitignore` 补齐 `.mypy_cache/`、`.coverage`、`coverage.xml`；重写 `.github/workflows/ci.yml`（覆盖 `main`/`dev` 分支、Python `3.11`/`3.12`/`3.13`、`bt_api_base>=1.0.0,<2.0.0`、`ruff check src tests`、`ruff format --check src tests`、`mypy`、`pytest -W error::ResourceWarning`、`permissions: contents: read`、`persist-credentials: false`）与 `.github/workflows/release.yml`（无特权 `build` + `twine check` 制品上传 -> 最小权限 `github-release` 与纯 OIDC `pypi-publish`）。
- **验收断言**：工作流 YAML 语法与权限最小化校验通过；全仓 `ruff check`、`ruff format --check`、严格 `mypy` 与双模式 `pytest` 100% 零错误零警告通过。
