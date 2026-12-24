# GMGN 战壕 WebSocket（trs_ws）新币订阅与翻译字段结论

本文记录对 GMGN 战壕 WebSocket `wss://ws.gmgn.ai/trs_ws` 的实测结论，以及本仓库 `gmgn_ws_logger` / `speedtrench` 的实现方式。结论基于 2026-12-14 的实时抓包与接口返回。

## 摘要

- `trs_ws` 上实际配置的数据频道是 `trenches_delta`（v1 链）和 `trs_delta`（v2 链）；直接订阅 `new_creation` 会返回 `unknown_channel`。
- 不能只凭频道推送新币：需要先调用 `trenches_rank` HTTP 接口拿 `filter_id`、`version` 和初始代币列表，再按 `(filter_id, version)` 订阅。
- 每条链的新币查询都必须带该链的 `launchpad_platform` 和 `quote_address_type`；Solana 默认是 `Pump.fun` / `[4,5,3,1,13,26,0]`，BSC 与 Robinhood 有内置预设（见第 7 节）。不带这些过滤条件时接口会返回空 `tokens` 和空 `version`，后续订阅不会收到数据。
- 初始快照只作为基线；订阅后首次出现、且不在快照里的地址才作为新币输出。
- GMGN 的翻译字段是 `ts_n` / `ts_s` / `ts_n_cn` / `ts_s_cn`（长字段名 `trans_name` / `trans_symbol` / `trans_name_zhcn` / `trans_symbol_zhcn`）。
- 翻译通常不在新币首次出现的帧里，而是在之后的更新帧里到达。本仓库在收到翻译后会额外输出一条 `event:"translation_update"` 记录。
- 名称/符号是纯 emoji 的代币（例如 `👍`），GMGN 可能只返回 `ts_n:"👍"`、`ts_s:"👍"`，而没有 `ts_n_cn` / `ts_s_cn`。这是 GMGN 没有提供额外翻译，不是客户端漏字段。

## 1. 端点与连接参数

```text
wss://ws.gmgn.ai/trs_ws
```

浏览器 Worker 使用的查询参数包括：

```text
device_id=<uuid>
tab_id=worker_<随机串>
fp_did=<32hex>
client_id=gmgn_web_<app_ver>
from_app=gmgn
app_ver=<版本>
tz_name=Asia/Shanghai
tz_offset=28800
app_lang=zh-CN
os=web
uuid=<16hex>
reconnect=0
```

WebSocket 握手使用浏览器风格的头：

```text
Origin: https://gmgn.ai
User-Agent: Mozilla/5.0 ... Chrome/...
Accept-Language: zh-CN,zh;q=0.9,en-US;q=0.8,en;q=0.7
Cache-Control: no-cache
Pragma: no-cache
```

本仓库会自动生成 `device_id` / `tab_id` / `fp_did` / `uuid` 等值；如果需要完全复现浏览器会话，可以直接把 DevTools 里的完整 URL 传给 `--ws-url` 或 `GMGN_WS_URL`。

连接建立后服务端首先发送：

```json
{"type":"connected","conn_id":"...","rg":"hk","ts":1797247280145}
```

后续 HTTP 快照请求和订阅都会用到 `conn_id` 和 `rg`（区域）。

## 2. 先获取过滤器和版本：`trenches_rank`

前端 Worker 的流程是：先连 WebSocket 拿到 `conn_id`/`rg`，再 POST 快照接口，最后订阅。

接口：

```text
POST https://gmgn.ai/trs/api/v1/trenches_rank
POST https://gmgn.ai/trs/api/v2/trenches_rank   # 仅部分链开启
```

请求体示例：

```json
{
  "meta": {"rg": "hk", "conn_id": "..."},
  "params": [{
    "chain": "sol",
    "new_creation": {
      "limit": 60,
      "launchpad_platform": ["Pump.fun"],
      "quote_address_type": [4,5,3,1,13,26,0]
    }
  }]
}
```

响应示例（截断）：

```json
{
  "code": 0,
  "message": "success",
  "data": [{
    "chain": "sol",
    "source": "api",
    "rg": "hk",
    "new_creation": {
      "filter_id": "sol_nc_1b612cb2a2fd52e4",
      "version": "C788F154D60A9838",
      "tokens": [
        {
          "a": "<mint>",
          "nm": "skylrk",
          "s": "skylrk",
          "ts_n_cn": "天穹游侠",
          "ts_s_cn": "SKYLRK",
          "ct": 1797250000,
          "lpp": "Pump.fun"
        }
      ]
    }
  }]
}
```

关键字段：

- `filter_id`：形如 `<chain>_<nc|ncp|cp>_<16hex>`，其中 `nc` 对应新创建，`ncp` 对应接近完成，`cp` 对应已毕业。这个 ID 由服务端生成，应按响应原样使用，不要自己拼接。
- `version`：订阅时的版本基线。为空通常说明当前查询没有可用数据或过滤条件不完整。
- `tokens`：快照里的初始代币列表，用来建立“已存在”基线。
- `rg`：区域；订阅时作为顶层 `rg` 传回。

不同代币下发的翻译字段并不完全一致：有的带 `ts_n` / `ts_s`，有的只带 `ts_n_cn` / `ts_s_cn`，需要按字段是否存在来处理。

### 2.1 为什么必须带 `launchpad_platform` 和 `quote_address_type`

实测在 Solana 上（BSC / Robinhood 道理相同，只是平台和 quote 列表不同）：

- 只传 `limit`，或者只传 `launchpad_platform` 而不传 `quote_address_type`，接口虽然返回 `code:0`，但 `tokens: []`、`version: ""`。
- 同时传 `launchpad_platform` 和 `quote_address_type` 后，接口返回完整 `tokens` 和非空 `version`。
- 没有 `version` 时，订阅会收到 `ack`，但服务端不会推送增量数据。

因此 `trenches_rank` 返回的版本和过滤器是 `trs_ws` 数据流的前置条件，不能只用频道名称硬订阅。

## 3. WebSocket 订阅

v1 链（例如 Solana、BSC）使用 `trenches_delta`：

```json
{
  "action": "subscribe",
  "channel": "trenches_delta",
  "f": "w",
  "id": "sol_nc_1b612cb2a2fd52e4",
  "rg": "hk",
  "data": [{
    "chain": "sol",
    "filter_id": "sol_nc_1b612cb2a2fd52e4",
    "version": "C788F154D60A9838"
  }]
}
```

v2 链（例如 Robinhood）使用 `trs_delta`，`filter_id` 形如 `rb_nc_<16hex>`。2026-12-23 实测：Solana 页面（真实 Chrome 抓包）走 v1 + `trenches_delta`；BSC 走 v2 + `trs_delta`（本工具实测为实时推送）；Robinhood 仍按 v2 + `trs_delta`（本次未重新验证）。Solana 的 `trs/api/v2/trenches_rank` 现在也会返回数据，但 `trs_delta` 约每分钟才批量推送一次（比链上晚约 30 秒），因此自动模式在 Solana 上只用 v1，不回退 v2。

订阅成功后的应答：

```json
{"channel":"ack","data":[{"ack_id":"sol_nc_...-multi"}],"fids":["sol_nc_..."]}
```

心跳格式（约每 10 秒发送一次）：

```json
{"action":"heartbeat","client_ts":1797247286747,"srv_ts":1797247286747}
```

服务端返回：

```json
{"channel":"heartbeat","conn_id":"...","data":[{"server_ts":1797247287042,"client_ts":1797247286747}]}
```

用响应里的 `client_ts` 可以计算一个简单的 RTT。

### 3.1 错误码

- `unknown_channel`：频道未配置。`new_creation` 不是 `trs_ws` 频道。
- `invalid_filter_id`：`trs_delta` 需要 v2 alias 形式的 filter_id（例如 `rb_nc_<16hex>`）；把 v1 的 `sol_nc_...` 发给 `trs_delta` 会被拒绝。
- `version_too_old`：版本过旧；需要重新拉取 `trenches_rank` 快照并重新订阅。

## 4. 增量数据与新币识别

当前数据帧形态：

```json
{
  "channel": "trenches_delta",
  "data": {
    "fid": "sol_nc_1b612cb2a2fd52e4",
    "v": "C788F26901522A28",
    "t": [
      {"c": "sol", "a": "<mint>", "f": {"nm": "...", "s": "...", "pg": 0.123}}
    ]
  }
}
```

- `t` 是代币更新列表；每一项通常有 `c`（链）、`a`（地址）、`f`（字段表）。
- 旧格式还可能包含 `a`（新增地址列表）、`r`（移除地址列表）、`t`（代币列表），本仓库解析时都做兼容。
- 翻译字段也可能出现在 `f` 里，键名同样是 `ts_n` / `ts_s` / `ts_n_cn` / `ts_s_cn`。

新币判定逻辑：

1. 连接时用快照里的 `tokens` 初始化已知集合。
2. 增量帧里出现的地址，如果不在已知集合里，输出 `new_token`，并加入集合。
3. 已经在集合里的地址，只做字段合并；如果这次更新带来了新的翻译字段，输出 `translation_update`。
4. 同一帧里重复出现的地址做合并去重；断线重连后重新拉快照作为基线。

因此，快照里已有的代币不会被当成新币；如果某个代币在断线期间创建、重连后只存在于新快照里，它也不会被倒推成“本次新币”。

## 5. 翻译字段

### 5.1 字段对照

| GMGN 原始字段 | 含义 | 本仓库输出字段 |
| --- | --- | --- |
| `ts_n` / `trans_name` | 翻译展示名 | `trans_name` |
| `ts_s` / `trans_symbol` | 翻译展示符号 | `trans_symbol` |
| `ts_n_cn` / `trans_name_zhcn` | 中文名称 | `trans_name_zhcn` |
| `ts_s_cn` / `trans_symbol_zhcn` | 中文符号 | `trans_symbol_zhcn` |

中文场景通常优先使用 `trans_name_zhcn` / `trans_symbol_zhcn`，没有时再回退到 `trans_name` / `trans_symbol` 或原始 `name` / `symbol`（具体展示以 GMGN 前端为准）。

### 5.2 翻译通常晚于新币

实时抓包中，一个新币的首次 `new_token` 帧通常只包含原始 `nm` / `s`，不包含 `ts_n_cn` / `ts_s_cn`。GMGN 的翻译服务处理完成后，会在后续更新帧里只下发 `ts_n_cn` / `ts_s_cn`。本仓库现在会把这个变化单独输出为：

```json
{
  "event": "translation_update",
  "mint": "<同一个 mint>",
  "name": "P≠NP",
  "symbol": "PDEQNP",
  "trans_name_zhcn": "P不等于NP",
  "trans_symbol_zhcn": "PDEQNP"
}
```

实测例子（时间来自日志）：

```text
new_token          P≠NP      PDEQNP   12:21:39.716
translation_update P不等于NP  PDEQNP   12:21:40.167

new_token          Inscribe  INSCRIBE 12:21:58.895
translation_update 铭刻       INSCRIBE 12:21:59.041
```

另一个抓包例子：

```text
new_token          Stormy Otter / SOSTO
translation_update 风暴水獭 / SOS代币
```

`translation_update` 输出的是合并后的完整 token 状态：除了翻译字段，GMGN 在后续帧里补来的 `progress`、`market_cap`、`holder_count` 等字段也会一并出现在这条记录里。

### 5.3 `👍` 案例

用户反馈的代币（`28qcT6n7wqTmsnfnJEc5WMXekdCeVtasDbMFqLbapump`）在 GMGN 原始数据中：

```json
"nm": "👍",
"s": "👍",
"ts_n": "👍",
"ts_s": "👍"
```

没有 `ts_n_cn` / `ts_s_cn`。所以 GMGN 本身没有给这个代币额外的中文翻译，网页上显示的也是 `👍`。这不是解析漏字段，也不会产生 `translation_update`。纯 emoji / 翻译服务跳过时都可能出现这种情况。

### 5.4 本仓库输出事件

| `event` | 含义 | 是否计入基准到达延迟 |
| --- | --- | --- |
| `new_token` | 首次看到该地址（不在初始快照里） | 是 |
| `translation_update` | 已输出的代币收到/更新了翻译字段 | 否 |

`speedtrench` 会把两种记录都写入 `logs/gmgn_ws.jsonl`，但只有 `new_token` 参与延迟配对；`translation_update` 只用于补充翻译信息。`gmgn_ws_logger` 则同时输出两种事件。

## 6. 本仓库中的使用方式

```bash
cd speedtrench
cargo build --release --locked

# 独立记录器
./target/release/gmgn_ws_logger --duration 60

# 使用浏览器 DevTools 里复制的完整 URL
./target/release/gmgn_ws_logger \
  --ws-url 'wss://ws.gmgn.ai/trs_ws?device_id=...&tab_id=worker_...' \
  --duration 60

# 基准测试里作为 GMGN 源
./target/release/speedtrench \
  --geyser publicnode_ws=wss://solana-rpc.publicnode.com \
  --gmgn-mode trenches \
  --okx-mode public \
  --duration 60 \
  --html-out logs/report.html
```

常用参数：

- `--chain sol|bsc|robinhood`（默认 `sol`）
- `--launchpad-platform`：可重复或逗号分隔；省略时按 `--chain` 使用内置预设（sol: `Pump.fun,pump_mayhem`；bsc: GMGN BSC 默认列表；robinhood: GMGN Robinhood 默认列表）
- `--quote-address-type`：省略时同上（sol: `4,5,3,1,13,26,0`；bsc: `6,7,1,19,16,8,3,9,10,2,17,18,27,26,0`；robinhood: `11,20,24,12,26,0`）
- `--api auto|v1|v2`（auto：Solana 只用 v1，其他链先 v2 后 v1）
- `--limit 60`
- `--proxy` / `SPEEDTRENCH_PROXY`
- `--log-path` / `--no-log-file` / `--duration`

筛选翻译更新：

```bash
jq -c 'select(.event=="translation_update")' logs/gmgn_ws.jsonl
```

## 7. 其他链（BSC / Robinhood）

本仓库为 `sol`、`bsc`、`robinhood` 内置了 GMGN 战壕默认过滤预设。BSC 与 Robinhood 已用实时 WebSocket 验证过。

| 链 | API / 频道 | filter_id | 默认 launchpad_platform | quote_address_type |
| --- | --- | --- | --- | --- |
| sol | v1 / `trenches_delta` | `sol_nc_*` | `Pump.fun` | `4,5,3,1,13,26,0` |
| bsc | v1 / `trenches_delta` | `bsc_nc_*` | 40 个平台（`fourmeme`、`flap` 等） | `6,7,1,19,16,8,3,9,10,2,17,18,27,26,0` |
| robinhood | v2 / `trs_delta` | `rb_nc_*` | 71 个平台（`pons_v3`、`flap`、`pool_uniswap_v4` 等） | `11,20,24,12,26,0` |

完整的内置平台列表见 `src/feeds/gmgn.rs` 中的 `GMGN_BSC_LAUNCHPAD_PLATFORMS` / `GMGN_ROBINHOOD_LAUNCHPAD_PLATFORMS`。这些列表来自 GMGN 战壕页面默认参数；GMGN 调整默认列表时可继续用 `--launchpad-platform` / `--quote-address-type` 覆盖。

```bash
# BSC：自动尝试 v2、回退 v1，并使用内置 BSC 过滤
./target/release/gmgn_ws_logger --chain bsc --duration 60

# Robinhood：自动使用 v2 / trs_delta 和内置 Robinhood 过滤
./target/release/gmgn_ws_logger --chain robinhood --duration 60
```

实测结果：

- BSC：`channel=trenches_delta`、`filter_id=bsc_nc_...`，返回 `chain:"bsc"` 的 EVM 地址；新币和翻译更新均可收到，`launchpad_platform` 例如 `flap`。
- Robinhood：`channel=trs_delta`、`filter_id=rb_nc_...`，返回 `chain:"robinhood"` 的 EVM 地址；`launchpad_platform` 例如 `pons_v2`、`flap`，翻译字段同样会在后续帧到达。
- 其他链没有内置预设：需要显式传 `--launchpad-platform` 和 `--quote-address-type`，否则工具会打印警告，接口也会返回空数据。

`speedtrench` 也支持 `--gmgn-chain bsc|robinhood`，但它的 Geyser/OKX 源仍按 Solana 使用；跨链比较请使用 `gmgn_ws_logger`，或另外接入对应链的数据源。

## 8. HTTP 访问与 Cloudflare

GMGN 的 HTTP 接口会对非浏览器 TLS/HTTP 指纹返回 Cloudflare 401/403。本仓库的策略是：

1. 使用 `wreq`（BoringSSL `Emulation::Chrome149`）原生模拟 Chrome 浏览器 TLS/HTTP2 指纹直接请求 `trenches_rank`，不再调用外部 `curl` 子进程；
2. WebSocket 使用 rustls/tungstenite 直连，配合浏览器风格的 `Origin` / `User-Agent` 等头；
3. 两者统一支持通过 `--proxy` 或 `SPEEDTRENCH_PROXY` 走 HTTP 代理。

## 9. 已知限制

- 初始快照里的代币只作为基线，不会作为 `new_token` 输出。
- 翻译是异步的，`new_token` 首次出现时可能没有中文；需要等待后续 `translation_update`。
- 纯 emoji 或 GMGN 翻译服务未处理的代币可能永远没有 `_cn` 字段。
- 长时间运行时，当前实现会为每个见过的地址保留状态用于去重和翻译合并；如果运行数天，需要额外做状态清理。
- 各链实际使用的接口版本由 GMGN 决定；自动模式在 Solana 上只用 v1（失败时报错并重试，不回退到推送很慢的 v2），其他链先试 v2 再回退 v1。GMGN 把大量 Pump.fun 新币归到 `pump_mayhem` 平台，Solana 预设因此同时包含 `Pump.fun` 和 `pump_mayhem`。
- 内置链预设目前覆盖 `sol` / `bsc` / `robinhood`；其他链需要显式提供平台和 quote 过滤条件。
- 当前只处理 `new_creation` 列；`near_completion` / `completed` 的过滤和订阅逻辑尚未作为新币源接入。

## 10. 相关文件

- [src/feeds/gmgn.rs](../src/feeds/gmgn.rs)：GMGN 协议、快照解析、订阅、心跳、翻译字段合并
- [src/bin/gmgn_ws_logger.rs](../src/bin/gmgn_ws_logger.rs)：独立新币/翻译记录器
- [src/bin/speedtrench.rs](../src/bin/speedtrench.rs)：基准测试中的 GMGN 源接入
- [README.md](../README.md)：安装、Docker 与完整参数说明
