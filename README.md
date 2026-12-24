# speedtrench

面向多链新币发现的高性能 Rust 延迟基准工具集，主程序按场景区分命令（`speedtrench sol` / `speedtrench bsc` / `speedtrench shred`），支持：

- **Solana（`speedtrench sol`）多节点并发监听与横向测速（Pump.fun `create` / `create_v2`，混合 Yellowstone gRPC + 免 Token Solana RPC WS + 原始 UDP Shreds）**：
  - `https://` / `http://` 自动走 **Yellowstone gRPC (Geyser)**，完整解析顶层指令、CPI 内部指令（Bundler/Router）及 Solana v0 ALT 账户；
  - `wss://` / `ws://` 自动走 **Solana RPC `logsSubscribe`**（无需额外 `getTransaction`，如 `wss://solana-rpc.publicnode.com` 可免 Token 开箱即用），并每 10 秒发送 WebSocket Ping 统计节点 RTT；
  - `udp://` 自动走 **原始 UDP Shreds 本地解析（`shred-udp`）**：直接接收 Validator / Turbine / Jito ShredStream 转发的原始 UDP Shred 包，在本地完成 Merkle Shred 解析、Reed-Solomon GF(2⁸) FEC 丢包恢复、SIMD-0504 提前组包（无需等末尾空填充 shred）与 `Vec<Entry>`（Legacy / v0 / v1 交易）解码，在交易执行前提前提取与 Yellowstone 相同的 `mint / name / symbol / uri / signature / slot`（标注 `pre_exec: true`，报告中单独统计仅 shreds 见到的未确认新币数）；
- **BSC（`speedtrench bsc`）多源 WS 新币测速（Four.meme V2 & Flap Portal）**：
  - 链上通过 `eth_subscribe("logs", ...)`（默认 `wss://bsc-rpc.publicnode.com`，支持多节点 `--rpc` / `--config bsc_rpcs.json`）直接零依赖解码 Four.meme V2 `TokenCreate` 与 Flap Portal `TokenCreated` 事件，并每 10 秒采样 WS Ping RTT；
  - 同一进程共享单调时钟（`std::time::Instant`），与 OKX BSC（`chainIndex: "56"`）、GMGN BSC 实时配对（所有 EVM `0x...` 地址统一归一化为小写），输出最近秩 `Min / P25 / P50 / P75 / P90 / Max / Avg`、胜率与漏报统计。
- **多端口原始 Solana UDP Shred 速度与 First-Seen 对比（`speedtrench shred`）**：
  - 同时监听 2 个或多个本地 UDP 端口（如 `--shred a=0.0.0.0:8001 --shred b=0.0.0.0:8002`），每个端口独占一条 OS 接收线程，在 `recv()` 返回后第一时间打单调时钟时间戳（`std::time::Instant`）并用零分配头部解析器按 `(slot, is_code, index)` 精确匹配；
  - 输出 **Per-Shred First-Seen**（全部 / 仅 Data / 仅 Coding）、**Per-Slot First-Seen**（每个 Slot 首个到达 shred）与 **Deshredded Entry-Batch Ready**（各端口独立后台线程执行 Reed-Solomon FEC 恢复与组包，不阻塞收包打点）的 `Min / P10 / P25 / P50 / P75 / P90 / P95 / P99 / Max / Avg`（0.01ms 精度）及胜率、重复包、丢包/覆盖率与 FEC 恢复统计。
- **OKX WebSocket 新币推送记录与对比**：同时支持 `dex-market-memepump-new-token`（`ipublic`，支持 Solana `501` 与 BSC `56`）与 `dex-market-meme-token-private`（`iprivate`），内置 25 秒 `ping`/`pong` 心跳与 RTT 采样。
- **GMGN 战壕 WebSocket 新币订阅**：支持 `wss://ws.gmgn.ai/trs_ws`（`trenches_delta` / `trs_delta`），先拉取 `trenches_rank` 快照拿到 `filter_id`、`version` 与初始代币，再按 `new_creation` 实时增量订阅并输出去重后的新币信息。
- **实时测速 + 自包含 CSP 安全 HTML 报告**：一键输出 `OKX/GMGN − 各节点`、`OKX sendTimestamp − 各节点` 与 `节点 B − 节点 A` 延迟矩阵，支持导出 JSON 摘要与零外部 CDN、零 `<script>`、零 `on*=` 的离线静态 HTML 报告（内联 CSS + 内联 SVG 水平条形图 + 节点状态/RTT/覆盖率表 + 逐代币到达时间矩阵），且自动将代理 IP 掩码为 `/24`（不暴露凭据与端口）。
- **HTTP CONNECT 代理支持**：通过 `--proxy http://host:port`（或 `SPEEDTRENCH_PROXY`）统一代理 Yellowstone gRPC、Solana/BSC RPC WS、OKX 与 GMGN 连接，方便经香港等出口节点实测。

---

## 目录结构

| 组件 | 路径 | 说明 |
| --- | --- | --- |
| `speedtrench`（默认主程序） | `src/bin/speedtrench.rs` | 按链/场景区分命令（`sol` / `bsc` / `shred`）的单时钟多源并发基准测试与 HTML/JSON 报告生成器 |
| `pump_geyser_parser` | `src/bin/pump_geyser_parser.rs` | Solana 单/多节点实时监听与 JSONL 输出（≥2 节点时自动输出对比汇总） |
| `okx_ws_logger` | `src/bin/okx_ws_logger.rs` | OKX WebSocket 实时订阅与原始帧 JSONL 记录器（支持 `--chain sol\|bsc`） |
| `gmgn_ws_logger` | `src/bin/gmgn_ws_logger.rs` | GMGN 战壕 WebSocket（`trs_ws`）新币订阅与 JSONL 记录器 |
| `evm_logs_logger` | `src/bin/evm_logs_logger.rs` | 通用 EVM logs 监听器（`--launchpad` 选择解码器） |
| `evm_pending_logger` | `src/bin/evm_pending_logger.rs` | 通用 EVM pending 交易监听器（`--launchpad` 选择解码器） |
| `core`（公共基础库模块） | `src/core/`（`mod.rs`、`chain.rs`、`proxy.rs`、`stats.rs`、`report.rs`） | 跨链公共运行时/时钟/信号/JSONL 工具、链标识与地址归一化、HTTP CONNECT 代理、延迟分位数统计与 CSP 安全静态 HTML 报告 |
| `feeds`（外部行情源模块） | `src/feeds/`（`okx.rs`、`gmgn.rs`） | OKX（`ipublic` / `iprivate`）与 GMGN 战壕（`trs_ws` + `trenches_rank` 快照）WebSocket 协议、去重与心跳实现 |
| `sol`（Solana 模块） | `src/sol/`（`geyser.rs`、`pump.rs`、`shred.rs`、`shred_compare.rs`） | Yellowstone gRPC / Solana RPC WS 订阅、Pump.fun `create`/`create_v2` 解析、原始 UDP Shreds 本地 Reed-Solomon FEC 组包与多端口 First-Seen 对比引擎 |
| `bsc`（BSC / EVM 模块） | `src/bsc/`（`rpc_ws.rs`、`logs.rs`、`pending.rs`、`token.rs`、`log_decoders.rs`、`pending_decoders.rs`、`launchpads/`） | BSC RPC WS `eth_subscribe("logs")`（Four.meme V2 / Flap Portal）、通用 EVM logs / pending 订阅引擎与可插拔 launchpad 解码器（`launchpads/fourmeme.rs`、`launchpads/fourmeme_pending.rs`） |
| GMGN 协议文档 | `docs/gmgn-trs-ws.md` | `trs_ws` 频道、快照、新币识别、翻译字段与实测结论 |
| `pump_geyser.py` | `pump_geyser.py` | 零依赖 Python 备用脚本 |
| 订阅与配置模板 | `okx_subscribe.json`、`okx_subscribe_public.json`、`geysers.example.json`、`bsc_rpcs.example.json`、`.env.example` | OKX 订阅负载与 Solana/BSC 多节点示例配置（不含任何真实密钥） |
| 容器化配置 | `Dockerfile`、`docker-compose.yml`、`.dockerignore` | 多阶段构建镜像与一键编排 |

---

## 编译与测试

```bash
# 运行全部单元测试
cargo test

# 编译 Release 版本（产出 speedtrench、pump_geyser_parser、okx_ws_logger、gmgn_ws_logger、evm_logs_logger、evm_pending_logger）
cargo build --release
```

---

## 1. 配置单个或多个节点 URL（支持 gRPC、RPC WS 与原始 UDP Shreds 混排）

`speedtrench` 与 `pump_geyser_parser` 自动按 URL 协议分发：`https://` / `http://` 走 Yellowstone gRPC，`wss://` / `ws://` 走 Solana RPC `logsSubscribe`，`udp://` 走原始 UDP Shreds 本地 FEC 组包解析（标签为 `shred:<name>`，transport 为 `shred-udp`）。支持 4 种配置方式：

### 方式 A：JSON 配置文件（推荐用于固定多节点对比）

```bash
cp geysers.example.json geysers.json
# Token 建议通过环境变量 x_token_env 注入，避免明文写入文件
export GEYSER_X_TOKEN_PUBLICNODE_GRPC="YOUR_PUBLICNODE_GRPC_TOKEN"
export GEYSER_X_TOKEN_PROVIDER_B="YOUR_PROVIDER_B_TOKEN"

./target/release/speedtrench sol --config geysers.json --duration 60 --html-out logs/report.html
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
  },
  {
    "name": "local_shred",
    "endpoint": "udp://0.0.0.0:8001",
    "enabled": false
  }
]
```

### 方式 B：命令行可重复 `--geyser` / `--shred` 参数

`--geyser` 格式为 `name=https://host:443`、`name=wss://host`、`name=udp://0.0.0.0:8001`（自动读取 `GEYSER_X_TOKEN_<UPPER_NAME>`）或 `name=url|token`；`--shred` 专用于原始 UDP Shreds（省略 `udp://` 时自动补全）：

```bash
export GEYSER_X_TOKEN_HELIUS="YOUR_HELIUS_TOKEN"

./target/release/speedtrench sol \
  --geyser publicnode_ws=wss://solana-rpc.publicnode.com \
  --geyser helius=https://your-helius-geyser.example.com:443 \
  --shred local_shred=udp://0.0.0.0:8001?shred_version=50093 \
  --okx-mode public \
  --duration 60 \
  --html-out logs/report.html
```

**UDP Shreds URL 可选查询参数**：
- `shred_version=<u16>`：仅接收指定集群 shred version 的包（不填则接收任意版本）；
- `multicast=<ip>&iface=<ipv4_or_idx>`：加入 IPv4/IPv6 组播组（如 DoubleZero / 局域网组播转发）；
- `recv_buf_kb=<usize>`：设置 UDP `SO_RCVBUF` 大小（默认 `16384` = 16 MiB）。

**Pre-exec（未确认）语义与边界说明**：
- 原始 UDP Shreds 在交易执行前到达，不含 `TransactionStatusMeta`（无交易成功/失败状态，也不含 CPI 内部指令与链上 ALT 查找表），JSONL 中每条事件会带 `"pre_exec":true`，可用于提前触发 `uri` metadata JSON 预拉取；
- `mint` 始终是 `create` / `create_v2` 的签名账户（位于静态账户表），可稳定提取 `mint / name / symbol / uri / signature / slot`；对于把 Pump.fun Program ID 放入 ALT 的 v0 交易，还会通过 `accounts[1] == PUMP_MINT_AUTHORITY` 安全回退匹配；
- 对比报告中 `shred:<name>` 会与 `geyser:*`、`okx:*`、`gmgn:*` 共享同一单调时钟计算提前量，同时对仅被 pre-exec 源见到、未被任何已执行源确认的代币标注 `unconfirmed_only: true`（Markdown 汇总附说明，HTML 报告中带 `unconfirmed` 徽章）；
- `--proxy` / `SPEEDTRENCH_PROXY`（HTTP CONNECT）仅作用于 TCP/gRPC/WS，不影响本地绑定的 UDP Shreds 端口，两者可同时开启。

### 方式 C：环境变量 `GEYSER_ENDPOINTS` / `SHRED_UDP_ENDPOINTS`

```bash
export GEYSER_ENDPOINTS="publicnode_ws=wss://solana-rpc.publicnode.com,provider_b=https://your-geyser-b.example.com:443"
export SHRED_UDP_ENDPOINTS="local_shred=udp://0.0.0.0:8001"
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
./target/release/speedtrench sol \
  --geyser publicnode_ws=wss://solana-rpc.publicnode.com \
  --okx-mode public \
  --proxy http://127.0.0.1:7890 \
  --duration 60 \
  --html-out logs/hk_report.html

# 或通过环境变量配置（支持 Basic 鉴权 http://user:pass@host:port；HTML 报告中自动将 IP 掩码为 /24 且隐藏账号与端口）
export SPEEDTRENCH_PROXY="http://127.0.0.1:7890"
./target/release/okx_ws_logger --duration 60
```

> 安全提示：切勿将真实 Token、代理账号密码或私有代理 IP/端口提交到 Git 或写入示例文件；`.env`、`geysers.json`、`bsc_rpcs.json` 与 `logs/` 已加入 `.gitignore`。GMGN 的 `device_id`/`tab_id` 等浏览器身份参数通常无需保密，但也建议不要提交包含真实会话信息的完整 `GMGN_WS_URL`。

---

## 3. 实时测速并输出 HTML 报告

### Solana 零 Token 开箱实测（PublicNode RPC WS vs OKX 公开通道）

```bash
./target/release/speedtrench sol \
  --geyser publicnode_ws=wss://solana-rpc.publicnode.com \
  --okx-mode public \
  --duration 60 \
  --grace 8 \
  --summary-out logs/summary.json \
  --html-out logs/report.html
```

### Solana 多 Geyser + OKX 公开/私有双通道综合测速

```bash
./target/release/speedtrench sol \
  --config geysers.json \
  --okx-mode both \
  --duration 60 \
  --grace 8 \
  --summary-out logs/summary.json \
  --html-out logs/report.html
```

支持的 `--okx-mode` 选项：
- `public`（默认）：订阅 `wss://wsdexpri.okx.com/ws/v5/ipublic`（`dex-market-memepump-new-token`，`sol` 自动用 `chainIndex: "501"`，`bsc` 自动用 `chainIndex: "56"`）
- `private`：订阅 `wss://wsdexpri.okx.com/ws/v5/iprivate`（`dex-market-meme-token-private`；内置负载面向 Solana，`bsc` 需配合 `--okx-subscribe-file`）
- `both`：同时并发订阅 `okx:ipublic` 与 `okx:iprivate`
- `none`：仅对比链上节点（或 GMGN），不连 OKX

### BSC 链多源 WS 测速（`speedtrench bsc`：BSC RPC WS vs OKX vs GMGN）

使用 `speedtrench bsc` 进入 BSC 主网测速命令：
- 链上默认订阅 `wss://bsc-rpc.publicnode.com` 的 `eth_subscribe("logs", ...)`，直接解码 **Four.meme V2**（`0x5c952063c7fc8610ffdb798152d69f0b9550762b` `TokenCreate`）与 **Flap Portal**（`0xe2ce6ab80874fa9fa2aae65d277dd6b8e65c9de0` `TokenCreated`）新币事件，并每 10 秒采样 WS Ping RTT；
- `--okx-mode public` 自动订阅 OKX `dex-market-memepump-new-token`（`chainIndex: "56"`）；
- `--gmgn-mode trenches` 自动使用 GMGN BSC 预设（`fourmeme`、`flap` 等），所有 EVM 地址自动归一化为小写 `0x...` 配对。

```bash
# 零配置开箱实测（PublicNode BSC WS vs OKX BSC vs GMGN BSC）
./target/release/speedtrench bsc \
  --okx-mode public \
  --gmgn-mode trenches \
  --duration 60 \
  --grace 8 \
  --summary-out logs/bsc_summary.json \
  --html-out logs/bsc_report.html

# 对比多个 BSC RPC WS 节点（或使用 --config bsc_rpcs.json）
./target/release/speedtrench bsc \
  --rpc publicnode_bsc=wss://bsc-rpc.publicnode.com \
  --rpc provider_b=wss://your-bsc-rpc-ws.example.com/ws \
  --okx-mode public \
  --gmgn-mode trenches \
  --duration 60 \
  --html-out logs/bsc_report.html
```

### 多端口原始 UDP Shred 速度与 First-Seen 对比（`speedtrench shred`）

把两路或多路 Solana Shred 流转发到本机的不同 UDP 端口后，可直接对比每颗 Shred 的 First-Seen 胜率、微秒级延迟分布、每个 Slot 的首次到达时间，以及考虑丢包与本地 Reed-Solomon FEC 恢复后的完整 Entry 组包就绪时间：

```bash
# 对比两个本地 UDP 端口（默认开启后台独立 FEC 组包对比，每 5 秒打印一次实时进度）
./target/release/speedtrench shred \
  --shred a=0.0.0.0:8001 \
  --shred b=0.0.0.0:8002 \
  --duration 60 \
  --grace 2 \
  --summary-out logs/shred_compare.json \
  --html-out logs/shred_compare.html

# 按 shred_version 过滤，或关闭后台 FEC 组包只测纯 UDP 收包速度（--no-deshred）
./target/release/speedtrench shred \
  --shred jito=udp://0.0.0.0:8001?shred_version=50093 \
  --shred self_node=udp://0.0.0.0:8002?shred_version=50093 \
  --duration 60 \
  --slot-log-path logs/shred_slots.jsonl
```

指标口径说明：
- **单调时钟 + 零干扰打点**：每个端口运行独立 OS 接收线程，在 `recv()` 返回后立即记录 `Instant::now()`，再调用零分配 `parse_shred_header` 解析；若开启 FEC 组包对比（默认开启），数据包会通过有界通道异步交给各端口独立的后台 `ShredReassembler` 线程，绝不阻塞主收包线程打点；
- **唯一键与去重**：按 `(slot, is_code, index)` 区分 Data Shred 与 Coding Shred，同源重复到达只取首次到达时间并计入 `Dup`；
- **符号约定**：所有成对表均为 `B - A`（单位 ms，保留 2 位小数），**正值（`+`）表示 A 更快，负值（`-`）表示 B 更快**。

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
- `OKX sendTimestamp − 节点` 与 `OKX 接收 − sendTimestamp` UTC 墙钟对比表（如有 OKX 源）
- 各数据源连接协议、状态、Ping/Connect RTT、原始事件数、覆盖率与漏报统计表（含 SVG 覆盖率图）
  - 覆盖率 = `Seen / (Seen + Missed)`，只统计该数据源覆盖的发射平台：链上源为其订阅的平台（Solana 为 Pump.fun，BSC 为 Four.meme / Flap），其余由本次运行中该源实际推送过的代币的平台标签推断
  - 其他平台的代币计入 `Other Launchpads`（JSON 字段 `other_launchpads`），不算漏报；平台未知的代币，以及整场没有推送任何代币的数据源，仍全部按漏报计算
  - JSON 摘要中每枚代币的 `launchpads` 列出各源给出的平台标签（OKX 为 `okx:<protoId>`），可用于核对
  - BSC：区块时间早于测速开始的代币对所有数据源都不计入（只有滞后的节点还会推送它们），数量见 `ignored_pre_run`；链上源的到达时间比区块时间晚的中位数见 `block_lag_p50_ms`，达到 3 秒时报告会给出警告，此时不要使用该源的延迟数据
- 逐代币到达时间线矩阵（标出每枚新币的最快源 `★` 与其余源的相对延迟 `+XX.X ms`）

### 将 GMGN 战壕 WS 纳入基准对比

```bash
# Solana 三方对比（PublicNode RPC WS vs OKX vs GMGN）
./target/release/speedtrench sol \
  --geyser publicnode_ws=wss://solana-rpc.publicnode.com \
  --okx-mode public \
  --gmgn-mode trenches \
  --duration 60 \
  --html-out logs/report.html
```

GMGN 源在报告中的名称按子命令自动对应为 `gmgn:sol` 或 `gmgn:bsc`，transport 为 `gmgn-ws`。它只把订阅后新增（不在初始 `new_creation` 快照中）的代币计入到达事件；初始快照用于避免把历史新币误判为本次发现的代币。`translation_update` 记录会写入日志，但不会作为新的到达事件计入延迟统计。需要自定义平台时使用 `--gmgn-launchpad-platform Pump.fun,letsbonk`。GMGN 新币/翻译更新记录默认追加到 `logs/gmgn_ws.jsonl`。

---

## 4. 独立运行 OKX WebSocket 记录器 (`okx_ws_logger`)

默认连接 `wss://wsdexpri.okx.com/ws/v5/iprivate`，发送内嵌的 `okx_subscribe.json`（订阅 `dex-market-meme-token-private`），将每条推送同时输出至 `stdout` 与 `logs/okx_ws.jsonl`：

```bash
# 默认私有通道（Solana）
./target/release/okx_ws_logger

# BSC 公开通道（自动连接 ipublic 并订阅 chainIndex=56）
./target/release/okx_ws_logger --chain bsc --duration 60

# Solana 公开通道 + 代理 + 限时 60 秒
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
  - `sol`：`Pump.fun,pump_mayhem` / `4,5,3,1,13,26,0`
  - `bsc`：GMGN BSC 战壕默认平台列表（含 `fourmeme`、`flap` 等）/ `6,7,1,19,16,8,3,9,10,2,17,18,27,26,0`
  - `robinhood`：GMGN Robinhood 战壕默认平台列表（含 `pons_v3`、`flap`、`pool_uniswap_v4` 等）/ `11,20,24,12,26,0`

  显式传入时覆盖预设；自定义其他链时这两项都需要提供，否则接口可能返回空 `tokens` / 空 `version`。
- `--limit 60`：`new_creation` 初始快照数量。
- `--api auto`：按 GMGN 页面实际用法选择版本。Solana 只用 `/trs/api/v1/trenches_rank`（频道 `trenches_delta`），失败时报错并重试，不回退 v2；其他链先试 v2（频道 `trs_delta`），不可用时回退 v1。Solana 的 v2 接口也会返回数据，但 `trs_delta` 约每分钟才批量推送一次，不能用于测速；确需使用时可显式传 `--api v2`。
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

实测 BSC 返回 `bsc_nc_*`、Robinhood 返回 `rb_nc_*`，两者都能收到 `new_token` 与后续 `translation_update`。BSC 三方延迟对比请直接使用 `speedtrench bsc --okx-mode public --gmgn-mode trenches`；Robinhood 等尚未接入链上/OKX 数据源的链可使用 `gmgn_ws_logger` 独立采集。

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

> 说明：GMGN 的 HTTP 快照接口（`trenches_rank`）通过内置的 `wreq`（BoringSSL `Chrome149` TLS/HTTP2 指纹模拟）原生请求，无需外部 `curl` 回退；如出口网络受限可配合 `--proxy` / `SPEEDTRENCH_PROXY` 使用。

---

## 5.1 通用 EVM logs 新币记录器 (`evm_logs_logger`)

通过标准 Ethereum WebSocket JSON-RPC 的 `eth_subscribe(logs)` 订阅事件日志，再交给可插拔的 launchpad 解码器：

```bash
# 通用入口：选择 fourmeme 解码器
./target/release/evm_logs_logger \
  --launchpad fourmeme \
  --duration 120

# 指定 OKX fullnode BSC WS（能否连通取决于本地网络/代理）
./target/release/evm_logs_logger \
  --launchpad fourmeme \
  --ws-url wss://www.okx.com/fullnode/bsc/discover/ws \
  --duration 60
```

结构：

- `src/bsc/logs.rs`：链无关的 `eth_subscribe(logs)` 订阅、重连、合并 filter、去重与输出。
  - `LogLaunchpadDecoder` trait：`id()` / `filter()` / `decode(log)`
  - `LogFilterSpec`：按地址和 `topic0` 组成的过滤条件，多个解码器的地址/topic 取并集
  - `LogDecoderRegistry`：按顺序尝试解码器
- `src/bsc/launchpads/fourmeme.rs`：four.meme `TokenCreate` 日志解码器
  - 订阅目标为 `TokenManager2`（V2）地址 `0x5c952063c7fc8610ffdb798152d69f0b9550762b`
  - `topic0 = keccak256("TokenCreate(address,address,uint256,string,string,uint256,uint256,uint256)") = 0x396d5e902b675b032348d3d2e9517ee8f0c4a926603fbc075d3d282ff00cad20`
  - `TokenCreate` 没有 indexed 参数，`creator` / `token` / `name` / `symbol` 等字段从 `log.data` 解码
- `src/bsc/log_decoders.rs`：内置 launchpad 解码器注册表（当前内置 `fourmeme`）
- `src/bsc/token.rs`：pending/logs 共用的 `NewTokenInfo`、`DecodedNewToken` 数据结构
- 新增 launchpad 时：实现 `LogLaunchpadDecoder`，返回其地址/topic0 filter，并在 `src/bsc/log_decoders.rs` 注册 `id`；订阅、重连、去重和 JSONL 输出核心不用改。

每条匹配日志输出一行 JSON（大整数用十进制字符串）：

```json
{"received_at_ms":1765712345678,"received_at":"2026-12-14T08:19:05.678Z","source":"fourmeme:logs","launchpad":"fourmeme","event":"new_token","pending":false,"block_number":139300453,"block_hash":"0x...","transaction_hash":"0x...","log_index":807,"removed":false,"token":"0x63a1beb8d43b67f940159f6795282ae787aaffff","creator":"0x811e57757cc77617268d83d6282e3df47a73b124","name":"Monolith","symbol":"MONO","request_id":"103458063","total_supply":"1000000000000000000000000000","launch_time":"0","launch_fee":"0"}
```

行为与注意：

- 断线自动指数退避重连（0.5s → 15s），每 20 秒发送 WebSocket Ping，收到服务端 Ping 时回 Pong。
- 重连后会重新 `eth_subscribe`，默认不补断线期间的日志；需要严格连续的数据时，应记录最后处理的区块，用 `eth_getLogs` 补齐。
- 订阅的是 four.meme `TokenManager2`（V2）；V1 只覆盖 2024-09-05 之前创建的老币。
- 只订阅/解码各解码器声明的 `topic0`；four.meme 当前只解码 `TokenCreate`，曲线买卖/迁移事件需要另加 decoder 或 filter。
- 合并 filter 目前支持所有解码器的 `address` 并集和 `topic0` 并集（地址 × topic0 会做客户端侧复筛）；如果未来某个 launchpad 需要更复杂的 indexed 参数过滤，建议扩展为每个 decoder 独立订阅。
- OKX 等 RPC 若要求认证或使用非标准 JSON-RPC 推送格式，需要按供应商文档调整请求头/订阅负载；当前实现是标准 EVM JSON-RPC 订阅。

---

## 5.2 通用 EVM pending 交易监听器 (`evm_pending_logger`)

使用 EVM 标准 `eth_subscribe("newPendingTransactions", true)` 获取**完整的 pending 交易对象**，再交给可插拔的 launchpad 解码器：

```bash
# 通用入口：选择 fourmeme 解码器，运行 120 秒
./target/release/evm_pending_logger \
  --launchpad fourmeme \
  --duration 120

# 多个解码器可用逗号或重复参数（当前仅内置 fourmeme）
# ./target/release/evm_pending_logger --launchpad fourmeme

# 经 HTTP CONNECT 代理
./target/release/evm_pending_logger \
  --launchpad fourmeme \
  --proxy http://127.0.0.1:7890
```

当前内置解码器只有 `fourmeme`。

### 结构

- `src/bsc/pending.rs`：链无关部分
  - `newPendingTransactions` full-tx 订阅、重连、心跳、去重
  - `PendingLaunchpadDecoder` trait
  - `DecoderRegistry`：按顺序尝试解码器
  - `NewTokenInfo` 通用字段（token/creator/name/symbol/request_id/total_supply/额外字段）
  - `PendingNewTokenEvent` 统一输出和 JSONL 写入循环
- `src/bsc/launchpads/fourmeme_pending.rs`：four.meme launchpad 解码器
  - 只处理 `tx.to == TokenManager2` 且 selector 为 `0x519ebb10` 的交易
  - 解码 `createArg` 得到 `requestId`、`salt`、`name`、`symbol`、`totalSupply`
  - 当前 classic four.meme token 由 factory `0x6e0c4ba9ce0c901f1bba6af55cd66da3b0443ef1` 以 CREATE2 部署，init code 为固定 EIP-1167 clone（init code hash `0x701a364cab6ae8867f16bae0a17fa0b01fe43e0770fa3655f31a03a54262e134`）；用 `createArg` 里的 salt 可在 pending 阶段算出最终 token 地址
- `src/bsc/pending_decoders.rs`：内置 launchpad id 到 decoder 的注册表；新增 launchpad 时只需实现 `PendingLaunchpadDecoder` 并在这里注册，订阅/重连/去重/输出核心不用改。

输出示例（fourmeme 解码器会填满通用字段）：

```json
{"received_at_ms":1797299228995,"received_at":"2026-12-15T01:47:08.995Z","source":"fourmeme:pending","launchpad":"fourmeme","event":"new_token","pending":true,"tx_hash":"0x04b4a2b174e0659663b69617b2684eaf67efc0be8907d7bf4ba59c714094e816","token":"0xdf52d2918eb8cd86e28fc4bd8ac7b4ec36c6ffff","creator":"0x88395993d8d86717fc45340f8add237dbc5e07d1","name":"Aibaby","symbol":"AiBaby","request_id":"103459649","total_supply":"1000000000000000000000000000"}
```

`NewTokenInfo` 的字段都是可选的：某个 launchpad 拿不到 token 地址或 `requestId` 时会省略该字段；解码器可通过 `extra` 输出自己的额外字段。

限制和注意：

- **这是预测事件**：交易可能 revert、被替换或永远不进块，token 地址也不代表最终一定部署成功；
- 通用引擎只处理直接调用目标合约的交易；如果 launchpad 通过 router/合约转发创建交易，需要对应解码器自行处理或扩展；
- 需要节点支持 `newPendingTransactions` 的 `fullTx=true` 参数（PublicNode、NodeReal 的 BSC 端点实测支持）；若节点只返回 tx hash，程序会告警并忽略；
- four.meme 的地址推导依赖当前 token factory/implementation；如果升级合约，需要更新 fourmeme 解码器常量；
- 图片、描述、社交链接等链下元数据仍需用 `requestId` 查询 four.meme API；
- 订阅 `newPendingTransactions` 会收到链上所有 pending 交易，消息量较大，建议使用自建节点或支持该订阅的专用节点；
- pending 订阅的质量高度依赖节点的 txpool 可见性：实测 PublicNode 的 pending 流可能漏掉部分 `createToken` 交易，且通知时间有时会晚于区块里的 `TokenCreate` 日志；NodeReal 公共端点的样本中多数 pending 通知早于确认日志，但同样可能漏交易。生产环境建议自建节点并先对比 pending 与 `TokenCreate` 的覆盖率、提前量。

---

## 6. Docker / Docker Compose 快速运行

仓库提供多阶段构建的 `Dockerfile`（`rust:1-slim-bookworm` 构建并校验产物 → `debian:bookworm-slim` 运行时，内置 `speedtrench`、`pump_geyser_parser`、`okx_ws_logger`、`gmgn_ws_logger`、`evm_logs_logger`、`evm_pending_logger` 六个二进制）与 `docker-compose.yml`（默认仅输出 JSON 报告 `./logs/summary.json`，不生成 HTML）。

### Git `pre-push` Docker 校验钩子

仓库内置 [`.githooks/pre-push`](.githooks/pre-push)，会在 `git push` 之前自动用 Docker 构建并运行单元测试与容器二进制冒烟校验。新克隆仓库可执行以下命令启用：

```bash
git config core.hooksPath .githooks
```

### 三行命令零修改直接运行（Solana / BSC）

```bash
# Solana（默认服务运行 `speedtrench sol`）
cp geysers.example.json geysers.json
cp .env.example .env
docker compose up -d

# Solana 原始 UDP Shreds 对比（专用服务 `speedtrench_shred`，默认 host 网络免 UDP NAT 丢包）
# 注意：使用 `run --rm` 或显式指定服务名 `up speedtrench_shred`，避免同时拉起默认 `speedtrench`
SHRED_UDP_ENDPOINTS=local_shred=udp://0.0.0.0:8001 \
  docker compose --profile shred run --rm speedtrench_shred

# 多端口原始 UDP Shred 速度与 First-Seen 对比（Port A vs Port B，host 网络免 UDP NAT）
SHRED_COMPARE_ENDPOINTS=a=0.0.0.0:8001,b=0.0.0.0:8002 \
  docker compose --profile shred-compare run --rm speedtrench_shred_compare

# BSC 三方对比（专用服务运行 `speedtrench bsc`：PublicNode BSC WS vs OKX vs GMGN）
docker compose --profile bsc run --rm speedtrench_bsc
```

也可以直接用 `docker run` 按子命令运行：

```bash
# BSC 60 秒实测并导出 JSON + HTML 报告
docker run --rm --user "$(id -u):$(id -g)" -v "$(pwd)/logs:/app/logs" \
  speedtrench:latest bsc \
  --okx-mode public --gmgn-mode trenches \
  --duration 60 --grace 8 \
  --summary-out /app/logs/bsc_summary.json \
  --html-out /app/logs/bsc_report.html
```

查看实时日志与输出的 JSON 结果：

```bash
docker compose logs -f speedtrench
cat ./logs/summary.json
```

### 启用多个节点与常用 `.env` 参数

1. 编辑 `geysers.json`（Solana）或复制 `bsc_rpcs.example.json` 为 `bsc_rpcs.json`（BSC）：将需要测速的节点改为 `"enabled": true`。
2. 编辑 `.env` 配置对应 Token 与测速参数（`env_file: [.env]` 会自动把全部 `GEYSER_X_TOKEN_<NAME>` 注入容器）：
   - `DURATION=60`：测速时长（秒）；设为 `0` 表示持续运行直到执行 `docker compose stop`（已优雅捕获 `SIGTERM`，停止时自动刷盘输出 JSON 报告）
   - `GRACE=8`：结束后的迟到配对宽限期（秒）
   - `OKX_MODE=public`：`public` | `private` | `both` | `none`
   - `GMGN_MODE=none`：`none` | `trenches`；`speedtrench`（Solana）的 GMGN 开关
   - `BSC_GMGN_MODE=trenches`：`speedtrench_bsc`（BSC）的 GMGN 开关，默认开启
   - `SPEEDTRENCH_PROXY=http://host.docker.internal:7890`：可选 HTTP CONNECT 代理
3. 重新运行 `docker compose up -d`（如需后台长期运行独立工具，使用 `docker compose --profile tools up -d pump_geyser_parser okx_ws_logger gmgn_ws_logger evm_logs_logger evm_pending_logger`）。

> 提示：如需额外生成离线 HTML 报告，可手动传入可选参数 `--html-out /app/logs/report.html`（如 `docker compose run --rm speedtrench sol --duration 60 --summary-out /app/logs/summary.json --html-out /app/logs/report.html`）。如需指定宿主机 UID/GID，可传入 `--user "$(id -u):$(id -g)"` 或在 `docker-compose.yml` 中配置 `user:`。

---

## 7. Python 零依赖备用脚本 (`pump_geyser.py`)

```bash
python3 pump_geyser.py --help
```
