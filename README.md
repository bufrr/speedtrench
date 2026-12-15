# speedtrench

面向 Solana Pump.fun 新币发现（`create` / `create_v2`）的高性能 Rust 工具集，支持：

- **多节点并发监听与横向测速（混合 Yellowstone gRPC + 免 Token Solana RPC WS）**：
  - `https://` / `http://` 自动走 **Yellowstone gRPC (Geyser)**，完整解析顶层指令、CPI 内部指令（Bundler/Router）及 Solana v0 ALT 账户；
  - `wss://` / `ws://` 自动走 **Solana RPC `logsSubscribe`**（无需额外 `getTransaction`，如 `wss://solana-rpc.publicnode.com` 可免 Token 开箱即用），并每 10 秒发送 WebSocket Ping 统计节点 RTT；
  - 同一进程共享单调时钟（`std::time::Instant`），输出最近秩 `Min / P25 / P50 / P75 / P90 / Max / Avg`、胜率与漏报统计。
- **OKX WebSocket 新币推送记录与对比**：同时支持 `dex-market-memepump-new-token`（`ipublic`）与 `dex-market-meme-token-private`（`iprivate`），内置 25 秒 `ping`/`pong` 心跳与 RTT 采样。
- **GMGN 战壕 WebSocket 新币订阅**：支持 `wss://ws.gmgn.ai/trs_ws`（`trenches_delta` / `trs_delta`），先拉取 `trenches_rank` 快照拿到 `filter_id`、`version` 与初始代币，再按 `new_creation` 实时增量订阅并输出去重后的新币信息。
- **实时测速 + 自包含 CSP 安全 HTML 报告**：一键输出 `OKX/GMGN − 各节点`、`OKX createTime − 各节点` 与 `节点 B − 节点 A` 延迟矩阵，支持导出 JSON 摘要与零外部 CDN、零 `<script>`、零 `on*=` 的离线静态 HTML 报告（内联 CSS + 内联 SVG 水平条形图 + 节点状态/RTT/覆盖率表 + 逐代币到达时间矩阵），且自动将代理 IP 掩码为 `/24`（不暴露凭据与端口）。
- **HTTP CONNECT 代理支持**：通过 `--proxy http://host:port`（或 `SPEEDTRENCH_PROXY`）统一代理 Yellowstone gRPC、Solana RPC WS 与 OKX WebSocket，方便经香港等出口节点实测。

---

## 目录结构

| 组件 | 路径 | 说明 |
| --- | --- | --- |
| `speedtrench`（默认主程序） | `src/bin/speedtrench.rs` | 单时钟多 Geyser/RPC-WS + OKX/GMGN WS 并发基准测试与 HTML/JSON 报告生成器 |
| `pump_geyser_parser` | `src/bin/pump_geyser_parser.rs` | 单/多节点实时监听与 JSONL 输出（≥2 节点时自动输出对比汇总） |
| `okx_ws_logger` | `src/bin/okx_ws_logger.rs` | OKX WebSocket 实时订阅与原始帧 JSONL 记录器 |
| `gmgn_ws_logger` | `src/bin/gmgn_ws_logger.rs` | GMGN 战壕 WebSocket（`trs_ws`）新币订阅与 JSONL 记录器 |
| `gmgn`（库模块） | `src/gmgn.rs` | GMGN WebSocket/HTTP 协议、快照解析、新币去重与心跳实现 |
| GMGN 协议文档 | `docs/gmgn-trs-ws.md` | `trs_ws` 频道、快照、新币识别、翻译字段与实测结论 |
| `pump_geyser.py` | `pump_geyser.py` | 零依赖 Python 备用脚本 |
| 订阅与配置模板 | `okx_subscribe.json`、`okx_subscribe_public.json`、`geysers.example.json`、`.env.example` | OKX 订阅负载与多节点示例配置（不含任何真实密钥） |
| 容器化配置 | `Dockerfile`、`docker-compose.yml`、`.dockerignore` | 多阶段构建镜像与一键编排 |

---

## 编译与测试

```bash
# 运行全部单元测试
cargo test

# 编译 Release 版本（产出 speedtrench、pump_geyser_parser、okx_ws_logger、gmgn_ws_logger）
cargo build --release
```

---

## 1. 配置单个或多个节点 URL（支持 gRPC 与 RPC WS 混排）

`speedtrench` 与 `pump_geyser_parser` 自动按 URL 协议分发：`https://` / `http://` 走 Yellowstone gRPC，`wss://` / `ws://` 走 Solana RPC `logsSubscribe`。支持 4 种配置方式：

### 方式 A：JSON 配置文件（推荐用于固定多节点对比）

```bash
cp geysers.example.json geysers.json
# Token 建议通过环境变量 x_token_env 注入，避免明文写入文件
export GEYSER_X_TOKEN_PUBLICNODE_GRPC="YOUR_PUBLICNODE_GRPC_TOKEN"
export GEYSER_X_TOKEN_PROVIDER_B="YOUR_PROVIDER_B_TOKEN"

./target/release/speedtrench --config geysers.json --duration 60 --html-out logs/report.html
```

`geysers.example.json` 示例（支持 `"enabled": true/false` 开关，省略时默认为 `true`；默认仅启用免 Token 的 `publicnode_ws`，复制即可直接运行）：

```json
[
  {
    "name": "publicnode_ws",
    "endpoint": "wss://solana-rpc.publicnode.com",
    "commitment": "processed",
    "enabled": true
  },
  {
    "name": "publicnode_grpc",
    "endpoint": "https://solana-yellowstone-grpc.publicnode.com:443",
    "x_token_env": "GEYSER_X_TOKEN_PUBLICNODE_GRPC",
    "commitment": "processed",
    "enabled": false
  },
  {
    "name": "provider_b",
    "endpoint": "https://your-geyser-b.example.com:443",
    "x_token_env": "GEYSER_X_TOKEN_PROVIDER_B",
    "commitment": "processed",
    "enabled": false
  }
]
```

### 方式 B：命令行可重复 `--geyser` 参数

格式为 `name=https://host:443`、`name=wss://host`（自动读取 `GEYSER_X_TOKEN_<UPPER_NAME>`）或 `name=url|token`：

```bash
export GEYSER_X_TOKEN_HELIUS="YOUR_HELIUS_TOKEN"

./target/release/speedtrench \
  --geyser publicnode_ws=wss://solana-rpc.publicnode.com \
  --geyser helius=https://your-helius-geyser.example.com:443 \
  --okx-mode public \
  --duration 60 \
  --html-out logs/report.html
```

### 方式 C：环境变量 `GEYSER_ENDPOINTS`

```bash
export GEYSER_ENDPOINTS="publicnode_ws=wss://solana-rpc.publicnode.com,provider_b=https://your-geyser-b.example.com:443"
export GEYSER_X_TOKEN_PROVIDER_B="YOUR_TOKEN_B"

./target/release/pump_geyser_parser --duration 60 --html-out logs/geyser_compare.html
```

### 方式 D：单节点默认兼容模式（`GEYSER_ENDPOINT` + `GEYSER_X_TOKEN`）

```bash
# 免 Token 体验（Solana RPC WS）
GEYSER_ENDPOINT="wss://solana-rpc.publicnode.com" \
./target/release/pump_geyser_parser

# 或 Yellowstone gRPC（默认 endpoint 为 https://solana-yellowstone-grpc.publicnode.com:443）
GEYSER_ENDPOINT="https://solana-yellowstone-grpc.publicnode.com:443" \
GEYSER_X_TOKEN="YOUR_TOKEN" \
./target/release/pump_geyser_parser
```

单节点模式输出的 JSONL 保持精简格式（不含 `source` 字段）：

```json
{"slot":399000123,"observed_at":"2026-12-14T06:32:33.123Z","signature":"...","coin":{"mint":"...","name":"...","symbol":"...","uri":"...","instruction":"create_v2"}}
```

多节点模式（≥2 个端点）会自动附加 `"source":"<name>"`，在 `stderr` 实时输出跨节点差值，并在退出时打印完整对比汇总。

---

## 2. 通过 HTTP CONNECT 代理测试（如香港中转节点）

使用 `--proxy http://host:port` 或环境变量 `SPEEDTRENCH_PROXY` 将全部 Yellowstone gRPC、Solana RPC WS 与 OKX WebSocket 连接统一路由至 HTTP CONNECT 代理：

```bash
# 命令行传参（经 HK HTTP 代理实测 60 秒并生成 HTML 报告）
./target/release/speedtrench \
  --geyser publicnode_ws=wss://solana-rpc.publicnode.com \
  --okx-mode public \
  --proxy http://127.0.0.1:7890 \
  --duration 60 \
  --html-out logs/hk_report.html

# 或通过环境变量配置（支持 Basic 鉴权 http://user:pass@host:port；HTML 报告中自动将 IP 掩码为 /24 且隐藏账号与端口）
export SPEEDTRENCH_PROXY="http://127.0.0.1:7890"
./target/release/okx_ws_logger --duration 60
```

> 安全提示：切勿将真实 Token、代理账号密码或私有代理 IP/端口提交到 Git 或写入示例文件；`.env`、`geysers.json` 与 `logs/` 已加入 `.gitignore`。GMGN 的 `device_id`/`tab_id` 等浏览器身份参数通常无需保密，但也建议不要提交包含真实会话信息的完整 `GMGN_WS_URL`。

---

## 3. 实时测速并输出 HTML 报告

### 零 Token 开箱实测（PublicNode RPC WS vs OKX 公开通道）

```bash
./target/release/speedtrench \
  --geyser publicnode_ws=wss://solana-rpc.publicnode.com \
  --okx-mode public \
  --duration 60 \
  --grace 8 \
  --summary-out logs/summary.json \
  --html-out logs/report.html
```

### 多 Geyser + OKX 公开/私有双通道综合测速

```bash
./target/release/speedtrench \
  --config geysers.json \
  --okx-mode both \
  --duration 60 \
  --grace 8 \
  --summary-out logs/summary.json \
  --html-out logs/report.html
```

支持的 `--okx-mode` 选项：
- `public`（默认）：订阅 `wss://wsdexpri.okx.com/ws/v5/ipublic`（`dex-market-memepump-new-token`，Solana `chainIndex: "501"`）
- `private`：订阅 `wss://wsdexpri.okx.com/ws/v5/iprivate`（`dex-market-meme-token-private`）
- `both`：同时并发订阅 `okx:ipublic` 与 `okx:iprivate`
- `none`：仅对比多个 Geyser / RPC WS 节点，不连 OKX

### 纯多节点 Geyser/RPC-WS 对比并导出 HTML 报告

```bash
./target/release/pump_geyser_parser \
  --geyser publicnode_ws=wss://solana-rpc.publicnode.com \
  --geyser provider_b=https://your-geyser-b.example.com:443 \
  --duration 60 \
  --summary-out logs/geyser_summary.json \
  --html-out logs/geyser_report.html
```

生成的 HTML 报告为**完全自包含、CSP 安全的静态单文件**（零外部 CDN、零 `<script>`、零 `on*=` 事件属性、所有链上代币名称/符号严格 HTML 转义），包含：
- 顶部 KPI 概览（测试时长、唯一新币数、活跃源数、最高覆盖率、脱敏后的路由/代理 `/24` 信息）
- 成对延迟分布内联 SVG 水平条形图（`P50` 柱 + `P25–P90` 须线）与 `Min / P25 / P50 / P75 / P90 / Max / Avg / 胜率` 矩阵表
- `OKX createTime − 节点` UTC 墙钟对比表（如有 OKX 源）
- 各数据源连接协议、状态、Ping/Connect RTT、原始事件数、覆盖率与漏报统计表（含 SVG 覆盖率图）
- 逐代币到达时间线矩阵（标出每枚新币的最快源 `★` 与其余源的相对延迟 `+XX.X ms`）

### 将 GMGN 战壕 WS 纳入基准对比

```bash
./target/release/speedtrench \
  --geyser publicnode_ws=wss://solana-rpc.publicnode.com \
  --okx-mode public \
  --gmgn-mode trenches \
  --gmgn-chain sol \
  --duration 60 \
  --html-out logs/report.html
```

GMGN 源在报告中的名称是 `gmgn:<chain>`（默认 `gmgn:sol`），transport 为 `gmgn-ws`。它只把订阅后新增（不在初始 `new_creation` 快照中）的代币计入到达事件；初始快照用于避免把历史新币误判为本次发现的代币。`translation_update` 记录会写入日志，但不会作为新的到达事件计入延迟统计。需要更多平台时使用 `--gmgn-launchpad-platform Pump.fun,letsbonk`。GMGN 新币/翻译更新记录默认追加到 `logs/gmgn_ws.jsonl`。

---

## 4. 独立运行 OKX WebSocket 记录器 (`okx_ws_logger`)

默认连接 `wss://wsdexpri.okx.com/ws/v5/iprivate`，发送内嵌的 `okx_subscribe.json`（订阅 `dex-market-meme-token-private`），将每条推送同时输出至 `stdout` 与 `logs/okx_ws.jsonl`：

```bash
# 默认私有通道
./target/release/okx_ws_logger

# 公开通道 + 代理 + 限时 60 秒
./target/release/okx_ws_logger \
  --ws-url wss://wsdexpri.okx.com/ws/v5/ipublic \
  --subscribe-file okx_subscribe_public.json \
  --proxy http://127.0.0.1:7890 \
  --duration 60
```

每行输出格式严格为：

```json
{"received_at":"2026-12-14T06:32:33.123Z","content":"..."}
```

---

## 5. GMGN 战壕 WebSocket 记录器 (`gmgn_ws_logger`)

`gmgn_ws_logger` 使用 GMGN 网页“战壕”的 `wss://ws.gmgn.ai/trs_ws` 连接，实时输出 `new_creation` 列新增的代币。完整抓包/接口结论见 [docs/gmgn-trs-ws.md](docs/gmgn-trs-ws.md)。

```bash
# 默认 Solana / Pump.fun，持续 120 秒
./target/release/gmgn_ws_logger --duration 120

# 运行直到 Ctrl+C，按行输出并追加 logs/gmgn_ws.jsonl
./target/release/gmgn_ws_logger
```

新币通常会先输出一条 `new_token`，GMGN 稍后翻译完成时再输出一条 `translation_update`：

```json
{"received_at":"2026-12-14T11:49:12.345Z","source":"gmgn:sol","event":"new_token","channel":"trenches_delta","filter_id":"sol_nc_...","snapshot_version":"C788...","chain":"sol","mint":"...","name":"Stormy Otter","symbol":"SOSTO","launchpad_platform":"Pump.fun","created_timestamp":1797248822,"progress":0.084,"market_cap":1764.27,"liquidity":0.89,"holder_count":3}
{"received_at":"2026-12-14T11:49:15.678Z","source":"gmgn:sol","event":"translation_update","channel":"trenches_delta","filter_id":"sol_nc_...","snapshot_version":"C788...","chain":"sol","mint":"...","name":"Stormy Otter","symbol":"SOSTO","trans_name_zhcn":"风暴水獭","trans_symbol_zhcn":"SOS代币","launchpad_platform":"Pump.fun","created_timestamp":1797248822,"progress":0.084,"market_cap":1764.27,"liquidity":0.89,"holder_count":3}
```

翻译字段说明：

- `name` / `symbol`：代币原始名称和符号（GMGN 字段 `nm` / `s`）。
- `trans_name` / `trans_symbol`：GMGN 的翻译展示名称和符号（GMGN 字段 `ts_n` / `ts_s`，长字段名 `trans_name` / `trans_symbol`）。
- `trans_name_zhcn` / `trans_symbol_zhcn`：中文翻译（GMGN 字段 `ts_n_cn` / `ts_s_cn`，长字段名 `trans_name_zhcn` / `trans_symbol_zhcn`）。
- **翻译通常不在新币首次出现的帧里**：GMGN 会先在 `new_token` 里给出原始名称/符号，翻译完成后在后续更新帧中只下发 `ts_n_cn` / `ts_s_cn` 等字段。记录器会为每个已输出的代币补发一条 `event:"translation_update"` 记录（断线重连后如果快照里已经带出翻译，也会补发）。
- 如果某个代币没有可用翻译，GMGN 可能返回与原名相同的值，或者不下发 `ts_n_cn` / `ts_s_cn`。例如名称/符号都是 `👍` 的代币，其 `ts_n`、`ts_s` 仍然是 `👍`，并且没有中文字段；这不是工具漏字段，而是 GMGN 没有提供额外翻译，因此也不会产生 `translation_update`。

默认配置与常用参数：

- `--chain sol`：监控链，可选 `sol`（默认）、`bsc`、`robinhood`；其他链需显式传过滤条件。
- `--launchpad-platform` / `--quote-address-type`：省略时按 `--chain` 使用内置预设：
  - `sol`：`Pump.fun` / `4,5,3,1,13,26,0`
  - `bsc`：GMGN BSC 战壕默认平台列表（含 `fourmeme`、`flap` 等）/ `6,7,1,19,16,8,3,9,10,2,17,18,27,26,0`
  - `robinhood`：GMGN Robinhood 战壕默认平台列表（含 `pons_v3`、`flap`、`pool_uniswap_v4` 等）/ `11,20,24,12,26,0`

  显式传入时覆盖预设；自定义其他链时这两项都需要提供，否则接口可能返回空 `tokens` / 空 `version`。
- `--limit 60`：`new_creation` 初始快照数量。
- `--api auto`：先尝试 `/trs/api/v2/trenches_rank`，不可用时回退 `/trs/api/v1/trenches_rank`。BSC 走 v1、Robinhood 走 v2。
- `--ws-url` / `GMGN_WS_URL`：直接传入浏览器 DevTools 中复制的完整 `wss://ws.gmgn.ai/trs_ws?...` 地址（使用自己的 `device_id` / `tab_id` 等）。
- `--proxy` / `SPEEDTRENCH_PROXY`：HTTP CONNECT 代理（同时作用于快照 HTTP 与 WebSocket）。
- `--log-path`、`--no-log-file`、`--duration` 与 OKX 记录器一致。

### 其他链（BSC / Robinhood）

```bash
# BSC：自动使用 v1 / trenches_delta 和内置 BSC 过滤
./target/release/gmgn_ws_logger --chain bsc --duration 60

# Robinhood：自动使用 v2 / trs_delta 和内置 Robinhood 过滤
./target/release/gmgn_ws_logger --chain robinhood --duration 60
```

实测 BSC 返回 `bsc_nc_*`、Robinhood 返回 `rb_nc_*`，两者都能收到 `new_token` 与后续 `translation_update`。`speedtrench` 也支持 `--gmgn-chain bsc|robinhood`，但它的 Geyser/OKX 源是 Solana 的；如需跨链比较，请使用 `gmgn_ws_logger`，或接入对应链的其他数据源。

### 协议流程（与网页 Worker 一致）

1. 连接 `trs_ws`，带上 `device_id`、`tab_id=worker_...`、`fp_did`、`client_id`、`from_app`、`app_ver`、`tz_name`、`tz_offset`、`app_lang`、`os`、`uuid`、`reconnect=0`。
2. 等待服务端 `{"type":"connected","conn_id":"...","rg":"hk","ts":...}`，取出 `conn_id` 与区域 `rg`。
3. POST `https://gmgn.ai/trs/api/v1/trenches_rank`（或 v2），请求体形如：

   ```json
   {
     "meta": {"rg": "hk", "conn_id": "..."},
     "params": [{"chain": "sol", "new_creation": {
       "limit": 60,
       "launchpad_platform": ["Pump.fun"],
       "quote_address_type": [4,5,3,1,13,26,0]
     }}]
   }
   ```

   响应中的 `new_creation.filter_id`、`new_creation.version` 与 `new_creation.tokens` 分别用于订阅、版本基线与初始代币集合。**`launchpad_platform` 与 `quote_address_type` 必须提供，否则可能得到空 `tokens` / 空 `version`。**
4. 订阅（v1 链）：

   ```json
   {
     "action": "subscribe",
     "channel": "trenches_delta",
     "f": "w",
     "id": "sol_nc_<16hex>",
     "rg": "hk",
     "data": [{"chain": "sol", "filter_id": "sol_nc_<16hex>", "version": "C788..."}]
   }
   ```

   v2 链（例如 Robinhood）使用频道 `trs_delta`，`filter_id` 形如 `rb_nc_<16hex>`。
5. 每 10 秒发送 `{"action":"heartbeat","client_ts":...,"srv_ts":...}`，并用响应中的 `client_ts` 计算 RTT。
6. 增量帧形如 `{"channel":"trenches_delta","data":{"fid":"...","v":"...","t":[{"c":"sol","a":"<mint>","f":{...}}]}}`。工具以初始快照为基线，只把之后首次出现的地址作为新币输出，并对同一帧内重复地址去重；断线重连后会重新拉取快照并继续以新快照为基线。
7. 代币记录里的翻译字段位于 `ts_n` / `ts_s` / `ts_n_cn` / `ts_s_cn`（对应 `trans_name` / `trans_symbol` / `trans_name_zhcn` / `trans_symbol_zhcn`）。它们通常不在该地址首次出现的新币帧里，而是在后续更新帧到达；记录器会额外输出 `event:"translation_update"` 记录。若 GMGN 没有为该代币提供翻译（例如纯 emoji 名称），则 `_cn` 字段不存在。

> 说明：GMGN 的 HTTP 快照接口（`trenches_rank`）通过内置的 `wreq`（BoringSSL `Chrome131` TLS/HTTP2 指纹模拟）原生请求，无需外部 `curl` 回退；如出口网络受限可配合 `--proxy` / `SPEEDTRENCH_PROXY` 使用。

---

## 6. Docker / Docker Compose 快速运行

仓库提供多阶段构建的 `Dockerfile`（`rust:1-slim-bookworm` 构建并校验产物 → `debian:bookworm-slim` 运行时，内置 `speedtrench`、`pump_geyser_parser`、`okx_ws_logger`、`gmgn_ws_logger` 四个二进制）与 `docker-compose.yml`（默认仅输出 JSON 报告 `./logs/summary.json`，不生成 HTML）。

### Git `pre-push` Docker 校验钩子

仓库内置 [`.githooks/pre-push`](.githooks/pre-push)，会在 `git push` 之前自动用 Docker 构建并运行单元测试与容器二进制冒烟校验。新克隆仓库可执行以下命令启用：

```bash
git config core.hooksPath .githooks
```

### 三行命令零修改直接运行

```bash
cp geysers.example.json geysers.json
cp .env.example .env
docker compose up -d
```

查看实时日志与输出的 JSON 结果：

```bash
docker compose logs -f speedtrench
cat ./logs/summary.json
```

### 启用多个 Geyser 节点与常用 `.env` 参数

1. 编辑 `geysers.json`：将需要测速的节点改为 `"enabled": true`（或新增任意 Yellowstone gRPC `https://...` / Solana RPC WS `wss://...` 节点）。
2. 编辑 `.env` 配置对应 Token 与测速参数（`env_file: [.env]` 会自动把全部 `GEYSER_X_TOKEN_<NAME>` 注入容器）：
   - `DURATION=60`：测速时长（秒）；设为 `0` 表示持续运行直到执行 `docker compose stop`（已优雅捕获 `SIGTERM`，停止时自动刷盘输出 `./logs/summary.json`）
   - `GRACE=8`：结束后的迟到配对宽限期（秒）
   - `OKX_MODE=public`：`public` | `private` | `both` | `none`
   - `GMGN_MODE=none`：`none` | `trenches`；设为 `trenches` 时基准测试会同时接入 GMGN 战壕 WS（详细参数见第 5 节）
   - `GMGN_CHAIN=sol`：`sol` | `bsc` | `robinhood`；默认过滤按链自动选择，其他链需显式指定过滤参数
   - `SPEEDTRENCH_PROXY=http://host.docker.internal:7890`：可选 HTTP CONNECT 代理
3. 重新运行 `docker compose up -d`（如需后台长期运行独立工具，使用 `docker compose --profile tools up -d pump_geyser_parser okx_ws_logger gmgn_ws_logger`）。

> 提示：如需额外生成离线 HTML 报告，仍可手动传入可选参数 `--html-out /app/logs/report.html`（如 `docker compose run --rm speedtrench --duration 60 --summary-out /app/logs/summary.json --html-out /app/logs/report.html`）。如需指定宿主机 UID/GID，可传入 `--user "$(id -u):$(id -g)"` 或在 `docker-compose.yml` 中配置 `user:`。

---

## 7. Python 零依赖备用脚本 (`pump_geyser.py`)

```bash
python3 pump_geyser.py --help
```
