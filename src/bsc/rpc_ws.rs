use std::{
    collections::{HashSet, VecDeque},
    fmt,
    path::Path,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use futures::{SinkExt, StreamExt};
use http::{HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
    net::TcpStream,
    sync::{mpsc, watch},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, client_async_tls_with_config,
    tungstenite::{Message as WsMessage, client::IntoClientRequest},
};
use tracing::{debug, error, info, warn};
use url::Url;

use crate::core::{
    chain::normalize_evm_address, init_crypto_provider, now_utc, proxy::connect_via_http_proxy,
    stats::SourceTelemetryEvent,
};

/// Default free, tokenless BSC RPC WebSocket endpoint.
pub const DEFAULT_BSC_RPC_WS_ENDPOINT: &str = "wss://bsc-rpc.publicnode.com";
pub const BSC_RPC_WS_TRANSPORT: &str = "bsc-rpc-ws";
const WS_PING_INTERVAL_SECS: u64 = 10;
const WS_DEDUP_CAPACITY: usize = 4096;

/// Four.meme TokenManager2 factory on BSC mainnet.
pub const FOURMEME_V2_CONTRACT: &str = "0x5c952063c7fc8610ffdb798152d69f0b9550762b";
/// `TokenCreate(address creator, address token, uint256 requestId, string name, string symbol, uint256 totalSupply, uint256 launchTime, uint256 launchFee)`
pub const FOURMEME_V2_TOKEN_CREATE_TOPIC0: &str =
    "0x396d5e902b675b032348d3d2e9517ee8f0c4a926603fbc075d3d282ff00cad20";

/// Flap Portal factory on BSC mainnet.
pub const FLAP_PORTAL_CONTRACT: &str = "0xe2ce6ab80874fa9fa2aae65d277dd6b8e65c9de0";
/// `TokenCreated(uint256 ts, address creator, uint256 nonce, address token, string name, string symbol, string meta)`
pub const FLAP_PORTAL_TOKEN_CREATED_TOPIC0: &str =
    "0x504e7f360b2e5fe33cbaaae4c593bc55305328341bf79009e43e0e3b7f699603";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BscLaunchpad {
    Fourmeme,
    Flap,
}

impl BscLaunchpad {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Fourmeme => "fourmeme",
            Self::Flap => "flap",
        }
    }
}

impl fmt::Display for BscLaunchpad {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BscNewToken {
    pub address: String,
    pub name: String,
    pub symbol: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uri: Option<String>,
    pub creator: String,
    pub launchpad: BscLaunchpad,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BscTokenEvent {
    pub block_number: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub block_timestamp: Option<u64>,
    pub observed_at: String,
    pub tx_hash: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    pub token: BscNewToken,
}

#[derive(Debug, Clone)]
pub struct ObservedBscEvent {
    pub source_name: String,
    pub observed_instant: Instant,
    pub wall_utc_ms: i64,
    pub event: BscTokenEvent,
}

const fn default_enabled() -> bool {
    true
}

#[derive(Clone, Deserialize)]
pub struct BscRpcEndpointConfig {
    pub name: String,
    pub endpoint: String,
    #[serde(default)]
    pub x_token: Option<String>,
    #[serde(default)]
    pub x_token_env: Option<String>,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
}

impl fmt::Debug for BscRpcEndpointConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BscRpcEndpointConfig")
            .field("name", &self.name)
            .field("endpoint", &self.endpoint)
            .field("has_x_token", &self.x_token.is_some())
            .field("x_token_env", &self.x_token_env)
            .field("enabled", &self.enabled)
            .finish()
    }
}

impl BscRpcEndpointConfig {
    pub fn resolve_x_token(&self) -> Option<String> {
        if let Some(tok) = self
            .x_token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(tok.to_owned());
        }
        if let Some(env_name) = self
            .x_token_env
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            && let Ok(val) = std::env::var(env_name)
        {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_owned());
            }
        }
        None
    }

    pub fn validate(&self) -> Result<()> {
        if self.name.trim().is_empty() {
            bail!("BSC RPC endpoint name cannot be empty");
        }
        let parsed = Url::parse(self.endpoint.trim())
            .with_context(|| format!("invalid BSC RPC endpoint URL '{}'", self.endpoint))?;
        if !matches!(parsed.scheme(), "ws" | "wss") {
            bail!(
                "unsupported BSC RPC endpoint scheme '{}' for '{}' (expected ws:// or wss://)",
                parsed.scheme(),
                self.name
            );
        }
        if parsed.host_str().is_none() {
            bail!("BSC RPC endpoint '{}' is missing a host", self.endpoint);
        }
        Ok(())
    }
}

/// Parse a CLI/env BSC RPC endpoint spec:
/// - `name=wss://host/ws` (auto-binds `BSC_RPC_TOKEN_<UPPER_NAME>` if present in env)
/// - `name=wss://host/ws|token`
/// - `wss://host/ws` (auto-derives a short name from host)
pub fn parse_bsc_rpc_spec(raw: &str) -> Result<BscRpcEndpointConfig> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("empty BSC RPC endpoint specification");
    }

    let (name, rest) = if let Some((left, right)) = trimmed.split_once('=')
        && !left.contains("://")
    {
        (left.trim().to_owned(), right.trim())
    } else {
        (default_name_for_endpoint(trimmed), trimmed)
    };

    let (endpoint, x_token) = match rest.split_once('|') {
        Some((ep, tok)) => {
            let tok = tok.trim();
            (
                ep.trim().to_owned(),
                (!tok.is_empty()).then(|| tok.to_owned()),
            )
        }
        None => (rest.to_owned(), None),
    };

    let env_key = format!(
        "BSC_RPC_TOKEN_{}",
        name.chars()
            .map(|c| if c.is_ascii_alphanumeric() {
                c.to_ascii_uppercase()
            } else {
                '_'
            })
            .collect::<String>()
    );

    let cfg = BscRpcEndpointConfig {
        name,
        endpoint,
        x_token,
        x_token_env: Some(env_key),
        enabled: true,
    };
    cfg.validate()?;
    Ok(cfg)
}

fn default_name_for_endpoint(url: &str) -> String {
    let Ok(parsed) = Url::parse(url) else {
        return "bsc_rpc".to_owned();
    };
    let host = parsed.host_str().unwrap_or("bsc_rpc");
    let parts: Vec<&str> = host.split('.').collect();
    let label = if parts.len() >= 2 {
        parts[parts.len() - 2]
    } else {
        parts[0]
    };
    let clean: String = label
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .collect();
    if clean.is_empty() {
        "bsc_rpc".to_owned()
    } else {
        clean.to_ascii_lowercase()
    }
}

pub fn load_bsc_rpc_config_file(path: &Path) -> Result<Vec<BscRpcEndpointConfig>> {
    let content = std::fs::read_to_string(path)
        .with_context(|| format!("failed to read BSC RPC config file {}", path.display()))?;
    parse_bsc_rpc_config_json(&content, &path.display().to_string())
}

pub fn parse_bsc_rpc_config_json(
    content: &str,
    source_desc: &str,
) -> Result<Vec<BscRpcEndpointConfig>> {
    let raw_list: Vec<BscRpcEndpointConfig> = serde_json::from_str(content)
        .with_context(|| format!("failed to parse BSC RPC config JSON in {source_desc}"))?;
    if raw_list.is_empty() {
        bail!("BSC RPC config file {source_desc} contains no endpoints");
    }
    let mut active = Vec::with_capacity(raw_list.len());
    for mut ep in raw_list {
        ep.name = ep.name.trim().to_owned();
        ep.endpoint = ep.endpoint.trim().to_owned();
        if !ep.enabled {
            continue;
        }
        ep.validate()?;
        active.push(ep);
    }
    if active.is_empty() {
        bail!(
            "BSC RPC config file {source_desc} has no enabled endpoints (set \"enabled\": true on at least one entry)"
        );
    }
    Ok(active)
}

/// Resolve 1..N BSC RPC WebSocket endpoints with priority:
/// `--bsc-config` + `--rpc` CLI args > `BSC_RPC_ENDPOINTS` env > single fallback endpoint.
pub fn resolve_bsc_rpc_endpoints(
    config_path: Option<&Path>,
    cli_rpcs: &[String],
    env_endpoints: Option<&str>,
    fallback_endpoint: &str,
) -> Result<Vec<BscRpcEndpointConfig>> {
    let mut endpoints = Vec::new();

    if let Some(path) = config_path {
        endpoints.extend(load_bsc_rpc_config_file(path)?);
    }

    for spec in cli_rpcs {
        endpoints.push(parse_bsc_rpc_spec(spec)?);
    }

    if endpoints.is_empty()
        && let Some(raw_list) = env_endpoints.map(str::trim).filter(|s| !s.is_empty())
    {
        for part in raw_list.split(',') {
            let item = part.trim();
            if !item.is_empty() {
                endpoints.push(parse_bsc_rpc_spec(item)?);
            }
        }
    }

    if endpoints.is_empty() {
        let endpoint = fallback_endpoint.trim().to_owned();
        let name = if endpoint == DEFAULT_BSC_RPC_WS_ENDPOINT {
            "publicnode_bsc".to_owned()
        } else {
            default_name_for_endpoint(&endpoint)
        };
        let cfg = BscRpcEndpointConfig {
            name,
            endpoint,
            x_token: None,
            x_token_env: Some("BSC_RPC_TOKEN".to_owned()),
            enabled: true,
        };
        cfg.validate()?;
        endpoints.push(cfg);
    }

    let mut seen_names = HashSet::with_capacity(endpoints.len());
    for ep in &endpoints {
        if !seen_names.insert(ep.name.clone()) {
            bail!(
                "duplicate BSC RPC endpoint name '{}' (each endpoint must have a unique name)",
                ep.name
            );
        }
    }

    Ok(endpoints)
}

/// Build the EVM JSON-RPC `eth_subscribe("logs", ...)` request covering Four.meme V2 and Flap Portal.
pub fn build_bsc_logs_subscribe_payload() -> String {
    json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "eth_subscribe",
        "params": [
            "logs",
            {
                "address": [
                    FOURMEME_V2_CONTRACT,
                    FLAP_PORTAL_CONTRACT
                ],
                "topics": [[
                    FOURMEME_V2_TOKEN_CREATE_TOPIC0,
                    FLAP_PORTAL_TOKEN_CREATED_TOPIC0
                ]]
            }
        ]
    })
    .to_string()
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum RpcWsControlFrame {
    SubscribeAck(String),
    RpcError(String),
    Other,
}

fn classify_rpc_ws_control_frame(raw_text: &str) -> RpcWsControlFrame {
    let Ok(root) = serde_json::from_str::<Value>(raw_text) else {
        return RpcWsControlFrame::Other;
    };
    if let Some(err) = root.get("error") {
        return RpcWsControlFrame::RpcError(err.to_string());
    }
    if root.get("id").and_then(Value::as_u64) == Some(1)
        && let Some(result) = root.get("result")
        && !result.is_null()
    {
        let sub_id = match result {
            Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        return RpcWsControlFrame::SubscribeAck(sub_id);
    }
    RpcWsControlFrame::Other
}

/// Parse a raw EVM `eth_subscription` log frame into a `BscTokenEvent` if it matches
/// Four.meme V2 `TokenCreate` or Flap Portal `TokenCreated`.
///
/// Returns `None` for non-notification frames, reorg-removed logs (`removed: true`),
/// unknown contracts/topics, or malformed ABI data.
pub fn parse_bsc_log_notification_frame(
    raw_text: &str,
    observed_at: &str,
    source: Option<&str>,
) -> Option<BscTokenEvent> {
    let root: Value = serde_json::from_str(raw_text).ok()?;
    if root.get("method").and_then(Value::as_str) != Some("eth_subscription") {
        return None;
    }

    let result = root.get("params")?.get("result")?;
    if result.get("removed").and_then(Value::as_bool) == Some(true) {
        return None;
    }

    let contract = normalize_evm_address(result.get("address").and_then(Value::as_str)?)?;
    let topic0 = result
        .get("topics")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(Value::as_str)?
        .trim()
        .to_ascii_lowercase();
    let data_hex = result.get("data").and_then(Value::as_str)?;
    let data = decode_hex_bytes(data_hex)?;

    let token = match (contract.as_str(), topic0.as_str()) {
        (FOURMEME_V2_CONTRACT, FOURMEME_V2_TOKEN_CREATE_TOPIC0) => decode_fourmeme_create(&data)?,
        (FLAP_PORTAL_CONTRACT, FLAP_PORTAL_TOKEN_CREATED_TOPIC0) => decode_flap_created(&data)?,
        _ => return None,
    };

    let block_number = result
        .get("blockNumber")
        .and_then(Value::as_str)
        .and_then(parse_hex_u64)
        .unwrap_or(0);
    let block_timestamp = result
        .get("blockTimestamp")
        .and_then(Value::as_str)
        .and_then(parse_hex_u64);
    let tx_hash = result
        .get("transactionHash")
        .and_then(Value::as_str)
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())?;

    Some(BscTokenEvent {
        block_number,
        block_timestamp,
        observed_at: observed_at.to_owned(),
        tx_hash,
        source: source.map(str::to_owned),
        token,
    })
}

/// Decode Four.meme TokenManager2 `TokenCreate(address creator, address token, uint256 requestId, string name, string symbol, uint256 totalSupply, uint256 launchTime, uint256 launchFee)`.
fn decode_fourmeme_create(data: &[u8]) -> Option<BscNewToken> {
    // 8 static head words (8 * 32 = 256 bytes minimum)
    if data.len() < 8 * 32 {
        return None;
    }
    let creator = read_abi_address(data, 0)?;
    let address = read_abi_address(data, 1)?;
    let name = read_abi_string_at_word(data, 3)?;
    let symbol = read_abi_string_at_word(data, 4)?;
    Some(BscNewToken {
        address,
        name,
        symbol,
        uri: None,
        creator,
        launchpad: BscLaunchpad::Fourmeme,
    })
}

/// Decode Flap Portal `TokenCreated(uint256 ts, address creator, uint256 nonce, address token, string name, string symbol, string meta)`.
fn decode_flap_created(data: &[u8]) -> Option<BscNewToken> {
    // 7 static head words (7 * 32 = 224 bytes minimum)
    if data.len() < 7 * 32 {
        return None;
    }
    let creator = read_abi_address(data, 1)?;
    let address = read_abi_address(data, 3)?;
    let name = read_abi_string_at_word(data, 4)?;
    let symbol = read_abi_string_at_word(data, 5)?;
    let meta = read_abi_string_at_word(data, 6)?;
    let uri = (!meta.is_empty()).then_some(meta);
    Some(BscNewToken {
        address,
        name,
        symbol,
        uri,
        creator,
        launchpad: BscLaunchpad::Flap,
    })
}

fn read_abi_word(data: &[u8], word_idx: usize) -> Option<&[u8]> {
    let start = word_idx.checked_mul(32)?;
    let end = start.checked_add(32)?;
    data.get(start..end)
}

fn read_abi_usize(data: &[u8], byte_offset: usize) -> Option<usize> {
    let word = data.get(byte_offset..byte_offset.checked_add(32)?)?;
    if word[..24].iter().any(|&b| b != 0) {
        return None;
    }
    let val = u64::from_be_bytes(word[24..32].try_into().ok()?);
    usize::try_from(val).ok()
}

fn read_abi_address(data: &[u8], word_idx: usize) -> Option<String> {
    let word = read_abi_word(data, word_idx)?;
    let addr_bytes = &word[12..32];
    let mut out = String::with_capacity(42);
    out.push_str("0x");
    const HEX: &[u8; 16] = b"0123456789abcdef";
    for &b in addr_bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    Some(out)
}

fn read_abi_string_at_word(data: &[u8], word_idx: usize) -> Option<String> {
    let offset = read_abi_usize(data, word_idx.checked_mul(32)?)?;
    let len = read_abi_usize(data, offset)?;
    let str_start = offset.checked_add(32)?;
    let str_end = str_start.checked_add(len)?;
    let bytes = data.get(str_start..str_end)?;
    Some(
        String::from_utf8_lossy(bytes)
            .trim_end_matches('\0')
            .to_owned(),
    )
}

fn decode_hex_bytes(raw: &str) -> Option<Vec<u8>> {
    let hex = raw.trim().strip_prefix("0x").or_else(|| raw.trim().strip_prefix("0X"))?;
    if !hex.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(hex.len() / 2);
    let bytes = hex.as_bytes();
    for pair in bytes.chunks_exact(2) {
        let hi = hex_nibble(pair[0])?;
        let lo = hex_nibble(pair[1])?;
        out.push((hi << 4) | lo);
    }
    Some(out)
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn parse_hex_u64(raw: &str) -> Option<u64> {
    let trimmed = raw.trim();
    let hex = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    u64::from_str_radix(hex, 16).ok()
}

/// Connect to a BSC RPC WebSocket endpoint directly or via an HTTP CONNECT proxy.
pub async fn connect_bsc_rpc_ws(
    ws_url: &str,
    x_token: Option<&str>,
    proxy_url: Option<&str>,
) -> Result<WebSocketStream<MaybeTlsStream<TcpStream>>> {
    init_crypto_provider();

    let parsed = Url::parse(ws_url.trim()).context("invalid BSC RPC WebSocket URL")?;
    if !matches!(parsed.scheme(), "ws" | "wss") {
        bail!(
            "unsupported WebSocket scheme '{}' (expected ws:// or wss://)",
            parsed.scheme()
        );
    }
    let host = parsed
        .host_str()
        .context("BSC RPC WebSocket URL is missing host")?;
    let port = parsed
        .port_or_known_default()
        .unwrap_or(if parsed.scheme() == "wss" { 443 } else { 80 });

    let tcp = if let Some(proxy) = proxy_url.map(str::trim).filter(|s| !s.is_empty()) {
        connect_via_http_proxy(proxy, host, port)
            .await
            .context("failed to open HTTP CONNECT tunnel for BSC RPC WebSocket")?
    } else {
        let stream =
            tokio::time::timeout(Duration::from_secs(15), TcpStream::connect((host, port)))
                .await
                .context("BSC RPC WebSocket TCP connect timed out")?
                .context("failed to establish TCP connection to BSC RPC WebSocket")?;
        let _ = stream.set_nodelay(true);
        stream
    };

    let mut request = ws_url
        .trim()
        .into_client_request()
        .context("failed to build BSC RPC WebSocket upgrade request")?;

    if let Some(tok) = x_token.map(str::trim).filter(|s| !s.is_empty()) {
        let header_val =
            HeaderValue::from_str(tok).context("invalid x-token header for BSC RPC WebSocket")?;
        request
            .headers_mut()
            .insert(HeaderName::from_static("x-token"), header_val);
    }

    let (ws_stream, _response) = tokio::time::timeout(
        Duration::from_secs(15),
        client_async_tls_with_config(request, tcp, None, None),
    )
    .await
    .context("BSC RPC WebSocket TLS/upgrade handshake timed out")?
    .context("BSC RPC WebSocket TLS/upgrade handshake failed")?;

    Ok(ws_stream)
}

/// Run a resilient BSC RPC WebSocket (`eth_subscribe` logs) feed with 10s WS ping RTT tracking
/// and automatic reconnect.
pub async fn run_bsc_rpc_ws_stream(
    config: BscRpcEndpointConfig,
    proxy_url: Option<String>,
    source_label: String,
    include_source_in_event: bool,
    tx: mpsc::UnboundedSender<ObservedBscEvent>,
    telemetry_tx: Option<mpsc::UnboundedSender<SourceTelemetryEvent>>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let mut backoff = Duration::from_millis(500);
    let max_backoff = Duration::from_secs(15);
    let transport = BSC_RPC_WS_TRANSPORT;
    let resolved_token = config.resolve_x_token();
    let subscribe_payload = build_bsc_logs_subscribe_payload();
    let mut dedup = RingDedup::new(WS_DEDUP_CAPACITY);
    let mut ping_seq: u64 = 0;

    loop {
        if *shutdown.borrow() {
            return Ok(());
        }

        emit_status(&telemetry_tx, &source_label, transport, "connecting");
        info!(
            source = %source_label,
            transport = transport,
            endpoint = %config.endpoint,
            via_proxy = proxy_url.is_some(),
            has_token = resolved_token.is_some(),
            "connecting to BSC RPC WebSocket (eth_subscribe logs)..."
        );

        let ws_stream = tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown) => return Ok(()),
            res = connect_bsc_rpc_ws(&config.endpoint, resolved_token.as_deref(), proxy_url.as_deref()) => {
                match res {
                    Ok(ws) => ws,
                    Err(err) => {
                        emit_status(&telemetry_tx, &source_label, transport, "reconnecting");
                        error!(
                            source = %source_label,
                            error = %format!("{err:#}"),
                            retry_in = ?backoff,
                            "BSC RPC WS connection failed; retrying"
                        );
                        if sleep_or_shutdown(backoff, &mut shutdown).await {
                            return Ok(());
                        }
                        backoff = (backoff * 2).min(max_backoff);
                        continue;
                    }
                }
            }
        };

        let (mut write, mut read) = ws_stream.split();
        if let Err(err) = write
            .send(WsMessage::Text(subscribe_payload.clone().into()))
            .await
        {
            emit_status(&telemetry_tx, &source_label, transport, "reconnecting");
            error!(
                source = %source_label,
                error = %err,
                retry_in = ?backoff,
                "failed to send BSC eth_subscribe request; retrying"
            );
            if sleep_or_shutdown(backoff, &mut shutdown).await {
                return Ok(());
            }
            backoff = (backoff * 2).min(max_backoff);
            continue;
        }

        emit_status(&telemetry_tx, &source_label, transport, "connected");
        info!(
            source = %source_label,
            factories = "fourmeme,flap",
            "BSC RPC WS eth_subscribe sent; listening for Four.meme / Flap new tokens"
        );

        let mut ping_interval = tokio::time::interval_at(
            tokio::time::Instant::now() + Duration::from_secs(2),
            Duration::from_secs(WS_PING_INTERVAL_SECS),
        );
        let mut pending_ping: Option<(Vec<u8>, Instant)> = None;

        loop {
            tokio::select! {
                biased;
                _ = wait_for_shutdown(&mut shutdown) => {
                    let _ = write.close().await;
                    return Ok(());
                }
                _ = ping_interval.tick() => {
                    ping_seq = ping_seq.wrapping_add(1);
                    let payload = ping_seq.to_le_bytes().to_vec();
                    let sent_at = Instant::now();
                    if let Err(err) = write.send(WsMessage::Ping(payload.clone().into())).await {
                        warn!(
                            source = %source_label,
                            error = %err,
                            "failed to send BSC RPC WS ping; reconnecting"
                        );
                        break;
                    }
                    pending_ping = Some((payload, sent_at));
                }
                frame = read.next() => {
                    match frame {
                        Some(Ok(WsMessage::Text(text))) => {
                            let observed_instant = Instant::now();
                            let (wall_utc_ms, observed_at) = now_utc();
                            let raw = text.as_str();
                            backoff = Duration::from_millis(500);

                            let source_field = if include_source_in_event {
                                Some(config.name.as_str())
                            } else {
                                None
                            };

                            if let Some(event) = parse_bsc_log_notification_frame(raw, &observed_at, source_field) {
                                emit_raw_event(&telemetry_tx, &source_label);
                                if !dedup.insert((event.tx_hash.clone(), event.token.address.clone())) {
                                    continue;
                                }
                                if tx.send(ObservedBscEvent {
                                    source_name: source_label.clone(),
                                    observed_instant,
                                    wall_utc_ms,
                                    event,
                                }).is_err() {
                                    return Ok(());
                                }
                                continue;
                            }

                            match classify_rpc_ws_control_frame(raw) {
                                RpcWsControlFrame::SubscribeAck(sub_id) => {
                                    info!(
                                        source = %source_label,
                                        sub_id = %sub_id,
                                        "BSC RPC WS eth_subscribe confirmed"
                                    );
                                }
                                RpcWsControlFrame::RpcError(err_json) => {
                                    emit_status(&telemetry_tx, &source_label, transport, "reconnecting");
                                    warn!(
                                        source = %source_label,
                                        rpc_error = %err_json,
                                        retry_in = ?backoff,
                                        "BSC RPC WS returned JSON-RPC error; reconnecting"
                                    );
                                    break;
                                }
                                RpcWsControlFrame::Other => {
                                    debug!(source = %source_label, "ignoring non-matching BSC RPC WS frame");
                                }
                            }
                        }
                        Some(Ok(WsMessage::Ping(payload))) => {
                            if let Err(err) = write.send(WsMessage::Pong(payload)).await {
                                warn!(
                                    source = %source_label,
                                    error = %err,
                                    "failed to reply to BSC RPC WS ping; reconnecting"
                                );
                                break;
                            }
                        }
                        Some(Ok(WsMessage::Pong(payload))) => {
                            if let Some((expected, sent_at)) = pending_ping.as_ref()
                                && payload.as_ref() == expected.as_slice()
                            {
                                let rtt_ms = sent_at.elapsed().as_secs_f64() * 1000.0;
                                emit_rtt(&telemetry_tx, &source_label, rtt_ms);
                                debug!(
                                    source = %source_label,
                                    rtt_ms = format!("{rtt_ms:.1}"),
                                    "received BSC RPC WS pong"
                                );
                                pending_ping = None;
                            }
                        }
                        Some(Ok(WsMessage::Close(frame))) => {
                            emit_status(&telemetry_tx, &source_label, transport, "reconnecting");
                            warn!(
                                source = %source_label,
                                close = ?frame,
                                retry_in = ?backoff,
                                "BSC RPC WS closed by remote; reconnecting"
                            );
                            break;
                        }
                        Some(Ok(_)) => {}
                        Some(Err(err)) => {
                            emit_status(&telemetry_tx, &source_label, transport, "reconnecting");
                            warn!(
                                source = %source_label,
                                error = %err,
                                retry_in = ?backoff,
                                "BSC RPC WS read error; reconnecting"
                            );
                            break;
                        }
                        None => {
                            emit_status(&telemetry_tx, &source_label, transport, "reconnecting");
                            warn!(
                                source = %source_label,
                                retry_in = ?backoff,
                                "BSC RPC WS stream ended; reconnecting"
                            );
                            break;
                        }
                    }
                }
            }
        }

        if sleep_or_shutdown(backoff, &mut shutdown).await {
            return Ok(());
        }
        backoff = (backoff * 2).min(max_backoff);
    }
}

struct RingDedup<T> {
    capacity: usize,
    set: HashSet<T>,
    order: VecDeque<T>,
}

impl<T: Eq + std::hash::Hash + Clone> RingDedup<T> {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            set: HashSet::with_capacity(capacity),
            order: VecDeque::with_capacity(capacity),
        }
    }

    fn insert(&mut self, item: T) -> bool {
        if !self.set.insert(item.clone()) {
            return false;
        }
        self.order.push_back(item);
        while self.order.len() > self.capacity {
            if let Some(evicted) = self.order.pop_front() {
                self.set.remove(&evicted);
            }
        }
        true
    }
}

fn emit_status(
    tx: &Option<mpsc::UnboundedSender<SourceTelemetryEvent>>,
    source: &str,
    transport: &str,
    status: &str,
) {
    if let Some(tx) = tx {
        let _ = tx.send(SourceTelemetryEvent::Status {
            source: source.to_owned(),
            transport: transport.to_owned(),
            status: status.to_owned(),
        });
    }
}

fn emit_raw_event(tx: &Option<mpsc::UnboundedSender<SourceTelemetryEvent>>, source: &str) {
    if let Some(tx) = tx {
        let _ = tx.send(SourceTelemetryEvent::RawEvent {
            source: source.to_owned(),
        });
    }
}

fn emit_rtt(tx: &Option<mpsc::UnboundedSender<SourceTelemetryEvent>>, source: &str, rtt_ms: f64) {
    if let Some(tx) = tx {
        let _ = tx.send(SourceTelemetryEvent::RttMs {
            source: source.to_owned(),
            rtt_ms,
        });
    }
}

async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
    if *shutdown.borrow() {
        return;
    }
    let _ = shutdown.changed().await;
}

async fn sleep_or_shutdown(dur: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    tokio::select! {
        biased;
        _ = wait_for_shutdown(shutdown) => true,
        _ = tokio::time::sleep(dur) => *shutdown.borrow(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn abi_word_u64(v: u64) -> [u8; 32] {
        let mut w = [0u8; 32];
        w[24..32].copy_from_slice(&v.to_be_bytes());
        w
    }

    fn abi_word_addr(hex40: &str) -> [u8; 32] {
        let mut w = [0u8; 32];
        let raw = decode_hex_bytes(&format!("0x{hex40}")).unwrap();
        assert_eq!(raw.len(), 20);
        w[12..32].copy_from_slice(&raw);
        w
    }

    fn abi_encode_string(s: &str) -> Vec<u8> {
        let bytes = s.as_bytes();
        let padded_len = bytes.len().div_ceil(32) * 32;
        let mut out = Vec::with_capacity(32 + padded_len);
        out.extend_from_slice(&abi_word_u64(bytes.len() as u64));
        out.extend_from_slice(bytes);
        out.resize(32 + padded_len, 0);
        out
    }

    fn to_hex(bytes: &[u8]) -> String {
        let mut s = String::with_capacity(2 + bytes.len() * 2);
        s.push_str("0x");
        const HEX: &[u8; 16] = b"0123456789abcdef";
        for &b in bytes {
            s.push(HEX[(b >> 4) as usize] as char);
            s.push(HEX[(b & 0x0f) as usize] as char);
        }
        s
    }

    #[test]
    fn builds_bsc_logs_subscribe_payload_for_fourmeme_and_flap() {
        let v: Value = serde_json::from_str(&build_bsc_logs_subscribe_payload()).unwrap();
        assert_eq!(v["method"], "eth_subscribe");
        assert_eq!(v["params"][0], "logs");
        assert_eq!(v["params"][1]["address"][0], FOURMEME_V2_CONTRACT);
        assert_eq!(v["params"][1]["address"][1], FLAP_PORTAL_CONTRACT);
        assert_eq!(v["params"][1]["topics"][0][0], FOURMEME_V2_TOKEN_CREATE_TOPIC0);
        assert_eq!(v["params"][1]["topics"][0][1], FLAP_PORTAL_TOKEN_CREATED_TOPIC0);
    }

    #[test]
    fn parses_fourmeme_v2_token_create_notification() {
        let name_enc = abi_encode_string("nova popstar");
        let sym_enc = abi_encode_string("NOVA");
        let name_off = 8 * 32;
        let sym_off = name_off + name_enc.len();

        let mut data = Vec::new();
        data.extend_from_slice(&abi_word_addr("c8033af1b8896e8c850b867d0bdae963a6959b7e"));
        data.extend_from_slice(&abi_word_addr("100b4dcf4837981a7f5bf441ed4fbeb3aeaaffff"));
        data.extend_from_slice(&abi_word_u64(103_460_124));
        data.extend_from_slice(&abi_word_u64(name_off as u64));
        data.extend_from_slice(&abi_word_u64(sym_off as u64));
        data.extend_from_slice(&abi_word_u64(1_000_000_000));
        data.extend_from_slice(&abi_word_u64(0));
        data.extend_from_slice(&abi_word_u64(0));
        data.extend_from_slice(&name_enc);
        data.extend_from_slice(&sym_enc);

        let frame = json!({
            "jsonrpc": "2.0",
            "method": "eth_subscription",
            "params": {
                "subscription": "0xabc",
                "result": {
                    "address": FOURMEME_V2_CONTRACT,
                    "topics": [FOURMEME_V2_TOKEN_CREATE_TOPIC0],
                    "data": to_hex(&data),
                    "blockNumber": "0x84ff5e1",
                    "blockTimestamp": "0x6b20fae9",
                    "transactionHash": "0x1111111111111111111111111111111111111111111111111111111111111111",
                    "removed": false
                }
            }
        })
        .to_string();

        let ev = parse_bsc_log_notification_frame(&frame, "2026-12-15T08:30:00.000Z", Some("pn"))
            .expect("should parse Four.meme V2 TokenCreate");
        assert_eq!(ev.block_number, 0x84ff5e1);
        assert_eq!(ev.block_timestamp, Some(0x6b20fae9));
        assert_eq!(ev.source.as_deref(), Some("pn"));
        assert_eq!(ev.token.launchpad, BscLaunchpad::Fourmeme);
        assert_eq!(
            ev.token.address,
            "0x100b4dcf4837981a7f5bf441ed4fbeb3aeaaffff"
        );
        assert_eq!(
            ev.token.creator,
            "0xc8033af1b8896e8c850b867d0bdae963a6959b7e"
        );
        assert_eq!(ev.token.name, "nova popstar");
        assert_eq!(ev.token.symbol, "NOVA");
        assert_eq!(ev.token.uri, None);
    }

    #[test]
    fn parses_flap_portal_token_created_notification_and_skips_removed() {
        let name_enc = abi_encode_string("Modu-i");
        let sym_enc = abi_encode_string("모두아이");
        let meta_enc = abi_encode_string("bafkreihkqznundlculd54nks3cld7xdhkwmkcup5lpjnk423auxuwdxch4");
        let name_off = 7 * 32;
        let sym_off = name_off + name_enc.len();
        let meta_off = sym_off + sym_enc.len();

        let mut data = Vec::new();
        data.extend_from_slice(&abi_word_u64(1_797_312_507));
        data.extend_from_slice(&abi_word_addr("533ab99073a03404328e387f4566b7abdcd7c21b"));
        data.extend_from_slice(&abi_word_u64(3_936_967));
        data.extend_from_slice(&abi_word_addr("91aa4d7ff02c4f0a285a48693d2181f89e507777"));
        data.extend_from_slice(&abi_word_u64(name_off as u64));
        data.extend_from_slice(&abi_word_u64(sym_off as u64));
        data.extend_from_slice(&abi_word_u64(meta_off as u64));
        data.extend_from_slice(&name_enc);
        data.extend_from_slice(&sym_enc);
        data.extend_from_slice(&meta_enc);

        let frame = json!({
            "jsonrpc": "2.0",
            "method": "eth_subscription",
            "params": {
                "subscription": "0xdef",
                "result": {
                    "address": FLAP_PORTAL_CONTRACT,
                    "topics": [FLAP_PORTAL_TOKEN_CREATED_TOPIC0],
                    "data": to_hex(&data),
                    "blockNumber": "0x84f9003",
                    "transactionHash": "0x2222222222222222222222222222222222222222222222222222222222222222",
                    "removed": false
                }
            }
        })
        .to_string();

        let ev = parse_bsc_log_notification_frame(&frame, "2026-12-15T08:30:00.000Z", None)
            .expect("should parse Flap TokenCreated");
        assert_eq!(ev.token.launchpad, BscLaunchpad::Flap);
        assert_eq!(
            ev.token.address,
            "0x91aa4d7ff02c4f0a285a48693d2181f89e507777"
        );
        assert_eq!(ev.token.name, "Modu-i");
        assert_eq!(ev.token.symbol, "모두아이");
        assert_eq!(
            ev.token.uri.as_deref(),
            Some("bafkreihkqznundlculd54nks3cld7xdhkwmkcup5lpjnk423auxuwdxch4")
        );

        let removed_frame = frame.replace("\"removed\":false", "\"removed\":true");
        assert!(parse_bsc_log_notification_frame(&removed_frame, "2026-12-15T08:30:00.000Z", None).is_none());
    }

    #[test]
    fn resolves_default_and_multi_bsc_rpc_specs() {
        let default_list =
            resolve_bsc_rpc_endpoints(None, &[], None, DEFAULT_BSC_RPC_WS_ENDPOINT).unwrap();
        assert_eq!(default_list.len(), 1);
        assert_eq!(default_list[0].name, "publicnode_bsc");
        assert_eq!(default_list[0].endpoint, DEFAULT_BSC_RPC_WS_ENDPOINT);

        let multi = resolve_bsc_rpc_endpoints(
            None,
            &[
                "publicnode=wss://bsc-rpc.publicnode.com".to_owned(),
                "custom=wss://bsc.example.com/ws|secret-tok".to_owned(),
            ],
            None,
            DEFAULT_BSC_RPC_WS_ENDPOINT,
        )
        .unwrap();
        assert_eq!(multi.len(), 2);
        assert_eq!(multi[1].resolve_x_token().as_deref(), Some("secret-tok"));
        assert!(!format!("{:?}", multi[1]).contains("secret-tok"));

        assert!(parse_bsc_rpc_spec("bad=https://bsc-rpc.publicnode.com").is_err());
    }

    #[test]
    fn loads_bsc_rpcs_example_json_file() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("bsc_rpcs.example.json");
        let list = load_bsc_rpc_config_file(&path).unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].name, "publicnode_bsc");
        assert_eq!(list[0].endpoint, DEFAULT_BSC_RPC_WS_ENDPOINT);
        assert!(list[0].enabled);
        assert!(list.iter().all(|ep| ep.x_token.is_none()));
    }
}
