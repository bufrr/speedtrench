use std::{
    collections::{HashMap, HashSet, VecDeque},
    fmt,
    path::Path,
    str::FromStr,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use clap::ValueEnum;
use futures::{SinkExt, StreamExt};
use http::{HeaderName, HeaderValue};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use tokio::{
    net::TcpStream,
    sync::{mpsc, watch},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, client_async_tls_with_config,
    tungstenite::{Message as WsMessage, client::IntoClientRequest},
};
use tonic::{
    metadata::AsciiMetadataValue,
    transport::{Channel, ClientTlsConfig, Endpoint, Uri},
};
use tracing::{debug, error, info, warn};
use url::Url;
use yellowstone_grpc_client::InterceptorXToken;
use yellowstone_grpc_proto::prelude::{
    CommitmentLevel, SubscribeRequest, SubscribeRequestFilterTransactions, SubscribeRequestPing,
    geyser_client::GeyserClient, subscribe_update::UpdateOneof,
};

use crate::{
    core::{
        init_crypto_provider, now_utc, proxy::connect_via_http_proxy,
        stats::SourceTelemetryEvent,
    },
    sol::pump::{
        CoinEvent, PUMP_MINT_AUTHORITY_STR, PUMP_PROGRAM_ID_STR, parse_logs_notification_frame,
        parse_transaction_update,
    },
};

pub const DEFAULT_GEYSER_ENDPOINT: &str = "https://solana-yellowstone-grpc.publicnode.com:443";
pub const DEFAULT_SOLANA_RPC_WS_ENDPOINT: &str = "wss://solana-rpc.publicnode.com";
const MAX_DECODING_MESSAGE_SIZE: usize = 64 * 1024 * 1024;
const WS_PING_INTERVAL_SECS: u64 = 10;
const WS_DEDUP_CAPACITY: usize = 4096;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EndpointTransport {
    YellowstoneGrpc,
    SolanaRpcWs,
    ShredUdp,
}

impl EndpointTransport {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::YellowstoneGrpc => "yellowstone-grpc",
            Self::SolanaRpcWs => "solana-rpc-ws",
            Self::ShredUdp => "shred-udp",
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CommitmentArg {
    #[default]
    Processed,
    Confirmed,
    Finalized,
}

impl CommitmentArg {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Processed => "processed",
            Self::Confirmed => "confirmed",
            Self::Finalized => "finalized",
        }
    }
}

impl fmt::Display for CommitmentArg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for CommitmentArg {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "processed" => Ok(Self::Processed),
            "confirmed" => Ok(Self::Confirmed),
            "finalized" => Ok(Self::Finalized),
            other => bail!(
                "invalid commitment '{other}' (expected processed, confirmed, or finalized)"
            ),
        }
    }
}

impl From<CommitmentArg> for CommitmentLevel {
    fn from(value: CommitmentArg) -> Self {
        match value {
            CommitmentArg::Processed => Self::Processed,
            CommitmentArg::Confirmed => Self::Confirmed,
            CommitmentArg::Finalized => Self::Finalized,
        }
    }
}

/// Clap `value_parser` for `CommitmentArg` that treats empty/whitespace env values
/// (e.g. `GEYSER_COMMITMENT=""` from Docker Compose) as the default (`processed`).
pub fn parse_commitment_or_default(raw: &str) -> std::result::Result<CommitmentArg, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        Ok(CommitmentArg::Processed)
    } else {
        trimmed.parse::<CommitmentArg>().map_err(|e| e.to_string())
    }
}

const fn default_enabled_true() -> bool {
    true
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GeyserEndpointConfig {
    pub name: String,
    pub endpoint: String,
    #[serde(default)]
    pub x_token: Option<String>,
    #[serde(default)]
    pub x_token_env: Option<String>,
    #[serde(default)]
    pub commitment: CommitmentArg,
    #[serde(default = "default_enabled_true")]
    pub enabled: bool,
}

impl fmt::Debug for GeyserEndpointConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GeyserEndpointConfig")
            .field("name", &self.name)
            .field("endpoint", &self.endpoint)
            .field("x_token", &self.x_token.as_ref().map(|_| "<redacted>"))
            .field("x_token_env", &self.x_token_env)
            .field("commitment", &self.commitment)
            .field("enabled", &self.enabled)
            .finish()
    }
}

impl GeyserEndpointConfig {
    /// Detect transport automatically from URL scheme:
    /// - `ws://` / `wss://` => Solana RPC WS (`logsSubscribe`)
    /// - `udp://` => Raw Solana UDP Shreds (local FEC + deshred; pre-exec)
    /// - `http://` / `https://` => Yellowstone gRPC
    pub fn transport(&self) -> EndpointTransport {
        let lower = self.endpoint.trim().to_ascii_lowercase();
        if lower.starts_with("ws://") || lower.starts_with("wss://") {
            EndpointTransport::SolanaRpcWs
        } else if lower.starts_with("udp://") {
            EndpointTransport::ShredUdp
        } else {
            EndpointTransport::YellowstoneGrpc
        }
    }

    /// Canonical source label used in `LatencyTracker` and reports (`shred:<name>` for raw UDP
    /// shreds, `geyser:<name>` for Yellowstone gRPC and Solana RPC WS).
    pub fn source_label(&self) -> String {
        match self.transport() {
            EndpointTransport::ShredUdp => format!("shred:{}", self.name),
            EndpointTransport::YellowstoneGrpc | EndpointTransport::SolanaRpcWs => {
                format!("geyser:{}", self.name)
            }
        }
    }

    /// Resolve `x-token` from inline `x_token`, `x_token_env`, or `GEYSER_X_TOKEN_<UPPER_NAME>`.
    pub fn resolve_x_token(&self) -> Option<String> {
        if let Some(tok) = self
            .x_token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(tok.to_owned());
        }

        if let Some(env_key) = self
            .x_token_env
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            && let Ok(val) = std::env::var(env_key)
        {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_owned());
            }
        }

        let convention_key = default_token_env_name(&self.name);
        if let Ok(val) = std::env::var(&convention_key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_owned());
            }
        }

        None
    }

    pub fn validate(&self) -> Result<()> {
        if self.name.trim().is_empty() {
            bail!("geyser endpoint name must not be empty");
        }
        let parsed = Url::parse(self.endpoint.trim())
            .with_context(|| format!("invalid endpoint URL for '{}'", self.name))?;
        if !matches!(parsed.scheme(), "http" | "https" | "ws" | "wss" | "udp") {
            bail!(
                "unsupported scheme '{}' for '{}' (expected http://, https://, ws://, wss://, or udp://)",
                parsed.scheme(),
                self.name
            );
        }
        if parsed.host_str().is_none() {
            bail!("endpoint '{}' is missing host", self.name);
        }
        if parsed.scheme() == "udp" {
            crate::sol::shred::ShredUdpBindConfig::parse_url(&self.endpoint)
                .with_context(|| format!("invalid UDP shred config for '{}'", self.name))?;
        }
        Ok(())
    }
}

/// Convert an endpoint name like `provider-b` to `GEYSER_X_TOKEN_PROVIDER_B`.
pub fn default_token_env_name(name: &str) -> String {
    let sanitized: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_uppercase()
            } else {
                '_'
            }
        })
        .collect();
    format!("GEYSER_X_TOKEN_{sanitized}")
}

/// Derive a concise display name from an endpoint URL when no explicit name is given.
pub fn default_name_for_endpoint(endpoint_url: &str) -> String {
    if let Ok(parsed) = Url::parse(endpoint_url.trim()) {
        if parsed.scheme() == "udp" {
            return match parsed.port() {
                Some(port) => format!("shred-udp-{port}"),
                None => "shred-udp".to_owned(),
            };
        }
        if let Some(host) = parsed.host_str() {
            if host.contains("publicnode") {
                return if matches!(parsed.scheme(), "ws" | "wss") {
                    "publicnode-ws".to_owned()
                } else {
                    "publicnode".to_owned()
                };
            }
            return host.to_owned();
        }
    }
    "primary".to_owned()
}

/// Parse a CLI / env endpoint spec:
/// - `name=https://host:443` or `name=wss://host`
/// - `name=https://host:443|token` or `name=wss://host|token`
/// - bare URL `https://host:443` / `wss://host` (name derived from host)
pub fn parse_geyser_spec(
    spec: &str,
    default_commitment: CommitmentArg,
) -> Result<GeyserEndpointConfig> {
    let trimmed = spec.trim();
    if trimmed.is_empty() {
        bail!("empty --geyser specification");
    }

    let (lhs, x_token) = match trimmed.split_once('|') {
        Some((before, tok)) => {
            let tok = tok.trim();
            let token_opt = if tok.is_empty() {
                None
            } else {
                Some(tok.to_owned())
            };
            (before.trim(), token_opt)
        }
        None => (trimmed, None),
    };

    let scheme_pos = lhs.find("://");
    let eq_pos = lhs.find('=');

    let (name, endpoint) = match (eq_pos, scheme_pos) {
        (Some(eq), Some(scheme)) if eq < scheme => {
            (lhs[..eq].trim().to_owned(), lhs[eq + 1..].trim().to_owned())
        }
        (Some(eq), None) => (lhs[..eq].trim().to_owned(), lhs[eq + 1..].trim().to_owned()),
        _ => (default_name_for_endpoint(lhs), lhs.to_owned()),
    };

    let x_token_env = if x_token.is_none() {
        Some(default_token_env_name(&name))
    } else {
        None
    };

    let cfg = GeyserEndpointConfig {
        name,
        endpoint,
        x_token,
        x_token_env,
        commitment: default_commitment,
        enabled: true,
    };
    cfg.validate()?;
    Ok(cfg)
}

/// Parse a CLI / env raw UDP shred endpoint spec:
/// - `name=udp://0.0.0.0:8001[?shred_version=50093&multicast=...]`
/// - `name=0.0.0.0:8001` (auto-prefixes `udp://`)
/// - `udp://0.0.0.0:8001` or bare `0.0.0.0:8001`
pub fn parse_shred_spec(
    spec: &str,
    default_commitment: CommitmentArg,
) -> Result<GeyserEndpointConfig> {
    let trimmed = spec.trim();
    if trimmed.is_empty() {
        bail!("empty --shred specification");
    }

    let scheme_pos = trimmed.find("://");
    let eq_pos = trimmed.find('=');

    let (name_opt, raw_addr) = match (eq_pos, scheme_pos) {
        (Some(eq), Some(scheme)) if eq < scheme => {
            (Some(trimmed[..eq].trim()), trimmed[eq + 1..].trim())
        }
        (Some(eq), None) => (Some(trimmed[..eq].trim()), trimmed[eq + 1..].trim()),
        _ => (None, trimmed),
    };

    let endpoint = if raw_addr.contains("://") {
        raw_addr.to_owned()
    } else {
        format!("udp://{raw_addr}")
    };

    let name = match name_opt {
        Some(n) => n.to_owned(),
        None => default_name_for_endpoint(&endpoint),
    };

    let cfg = GeyserEndpointConfig {
        name,
        endpoint,
        x_token: None,
        x_token_env: None,
        commitment: default_commitment,
        enabled: true,
    };
    cfg.validate()?;
    if cfg.transport() != EndpointTransport::ShredUdp {
        bail!(
            "--shred endpoint '{}' must use udp:// scheme (got '{}')",
            cfg.name,
            cfg.endpoint
        );
    }
    Ok(cfg)
}

/// Load a JSON array of [`GeyserEndpointConfig`] from disk, filtering out entries
/// where `"enabled": false`.
pub fn load_geyser_config_file(path: &Path) -> Result<Vec<GeyserEndpointConfig>> {
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("failed to read geyser config file {}", path.display()))?;
    parse_geyser_config_json(&raw, &path.display().to_string())
}

fn parse_geyser_config_json(raw: &str, label: &str) -> Result<Vec<GeyserEndpointConfig>> {
    let all: Vec<GeyserEndpointConfig> =
        serde_json::from_str(raw).with_context(|| format!("failed to parse JSON array in {label}"))?;
    let mut enabled = Vec::with_capacity(all.len());
    for ep in all {
        if !ep.enabled {
            info!(name = %ep.name, "skipping disabled endpoint in config file");
            continue;
        }
        ep.validate()?;
        enabled.push(ep);
    }
    if enabled.is_empty() {
        bail!("geyser config file {label} contains no enabled endpoints");
    }
    Ok(enabled)
}

/// Resolve 1..N Solana endpoints from `--config`, repeatable `--geyser` / `--shred`,
/// `GEYSER_ENDPOINTS` / `SHRED_UDP_ENDPOINTS`, or the single-endpoint fallback
/// (`GEYSER_ENDPOINT` + `GEYSER_X_TOKEN`).
#[allow(clippy::too_many_arguments)]
pub fn resolve_geyser_endpoints(
    config_path: Option<&Path>,
    cli_geysers: &[String],
    cli_shreds: &[String],
    env_endpoints: Option<&str>,
    env_shreds: Option<&str>,
    fallback_endpoint: &str,
    fallback_x_token: Option<&str>,
    default_commitment: CommitmentArg,
) -> Result<Vec<GeyserEndpointConfig>> {
    let mut endpoints = Vec::new();

    if let Some(path) = config_path {
        endpoints.extend(load_geyser_config_file(path)?);
    }

    for spec in cli_geysers {
        endpoints.push(parse_geyser_spec(spec, default_commitment)?);
    }

    for spec in cli_shreds {
        endpoints.push(parse_shred_spec(spec, default_commitment)?);
    }

    if endpoints.is_empty()
        && let Some(raw_list) = env_endpoints.map(str::trim).filter(|s| !s.is_empty())
    {
        for part in raw_list.split(',') {
            let item = part.trim();
            if !item.is_empty() {
                endpoints.push(parse_geyser_spec(item, default_commitment)?);
            }
        }
    }

    if let Some(raw_shreds) = env_shreds.map(str::trim).filter(|s| !s.is_empty()) {
        for part in raw_shreds.split(',') {
            let item = part.trim();
            if !item.is_empty() {
                endpoints.push(parse_shred_spec(item, default_commitment)?);
            }
        }
    }

    if endpoints.is_empty() {
        let endpoint = fallback_endpoint.trim().to_owned();
        let name = default_name_for_endpoint(&endpoint);
        let x_token = fallback_x_token
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let cfg = GeyserEndpointConfig {
            name,
            endpoint,
            x_token,
            x_token_env: Some("GEYSER_X_TOKEN".to_owned()),
            commitment: default_commitment,
            enabled: true,
        };
        cfg.validate()?;
        endpoints.push(cfg);
    }

    let mut seen_labels = HashSet::with_capacity(endpoints.len());
    for ep in &endpoints {
        if !seen_labels.insert(ep.source_label()) {
            bail!(
                "duplicate endpoint '{}' (each endpoint must have a unique source label)",
                ep.source_label()
            );
        }
    }

    Ok(endpoints)
}

/// Build a configured `tonic::transport::Endpoint` (with TLS roots when `https://`).
pub fn build_tonic_endpoint(endpoint_url: &str) -> Result<Endpoint> {
    init_crypto_provider();

    let mut endpoint = Endpoint::from_shared(endpoint_url.to_owned())
        .context("invalid Geyser endpoint URL")?
        .connect_timeout(Duration::from_secs(10))
        .tcp_nodelay(true)
        .http2_adaptive_window(true)
        .http2_keep_alive_interval(Duration::from_secs(15))
        .keep_alive_timeout(Duration::from_secs(10))
        .keep_alive_while_idle(true);

    if endpoint_url.starts_with("https://") {
        let tls = ClientTlsConfig::new().with_enabled_roots();
        endpoint = endpoint
            .tls_config(tls)
            .context("failed to configure TLS for Geyser endpoint")?;
    }

    Ok(endpoint)
}

/// Establish a `tonic::transport::Channel`, optionally tunnelled through an HTTP CONNECT proxy.
pub async fn connect_geyser_channel(
    endpoint_url: &str,
    proxy_url: Option<&str>,
) -> Result<Channel> {
    let endpoint = build_tonic_endpoint(endpoint_url)?;

    if let Some(proxy) = proxy_url.map(str::trim).filter(|s| !s.is_empty()) {
        let proxy = proxy.to_owned();
        let connector = tower::service_fn(move |uri: Uri| {
            let proxy = proxy.clone();
            async move {
                let host = uri
                    .host()
                    .ok_or_else(|| std::io::Error::other("Geyser URI is missing host"))?
                    .to_owned();
                let default_port = if uri.scheme_str() == Some("https") {
                    443
                } else {
                    80
                };
                let port = uri.port_u16().unwrap_or(default_port);

                let stream = connect_via_http_proxy(&proxy, &host, port)
                    .await
                    .map_err(|err| std::io::Error::other(format!("{err:#}")))?;
                Ok::<_, std::io::Error>(TokioIo::new(stream))
            }
        });
        endpoint
            .connect_with_connector(connector)
            .await
            .context("failed to connect to Geyser over HTTP CONNECT proxy")
    } else {
        endpoint
            .connect()
            .await
            .context("failed to connect to Geyser endpoint")
    }
}

pub fn build_subscribe_request(commitment: CommitmentLevel) -> SubscribeRequest {
    let mut transactions = HashMap::with_capacity(1);
    transactions.insert(
        "pump_fun".to_owned(),
        SubscribeRequestFilterTransactions {
            vote: Some(false),
            failed: Some(false),
            signature: None,
            account_include: vec![PUMP_PROGRAM_ID_STR.to_owned()],
            account_exclude: Vec::new(),
            account_required: Vec::new(),
            cuckoo_account_include: None,
            token_accounts: None,
        },
    );

    SubscribeRequest {
        transactions,
        commitment: Some(commitment as i32),
        ..Default::default()
    }
}

/// Build the Solana RPC JSON-RPC `logsSubscribe` request targeting Pump.fun's mint authority PDA.
pub fn build_logs_subscribe_payload(commitment: CommitmentArg) -> String {
    serde_json::json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "logsSubscribe",
        "params": [
            { "mentions": [PUMP_MINT_AUTHORITY_STR] },
            { "commitment": commitment.as_str() }
        ]
    })
    .to_string()
}

#[derive(Debug, Clone)]
pub struct ObservedGeyserEvent {
    pub source_name: String,
    pub observed_instant: Instant,
    pub wall_utc_ms: i64,
    pub event: CoinEvent,
}

/// Run a resilient Pump.fun stream for one endpoint, automatically dispatching:
/// - `https://` / `http://` -> Yellowstone gRPC (`Geyser`)
/// - `wss://` / `ws://` -> Solana RPC WebSocket (`logsSubscribe`)
/// - `udp://` -> Raw Solana UDP Shreds (local Reed-Solomon FEC + deshred, pre-exec)
pub async fn run_geyser_stream(
    config: GeyserEndpointConfig,
    proxy_url: Option<String>,
    source_label: String,
    include_source_in_event: bool,
    tx: mpsc::UnboundedSender<ObservedGeyserEvent>,
    telemetry_tx: Option<mpsc::UnboundedSender<SourceTelemetryEvent>>,
    shutdown: watch::Receiver<bool>,
) -> Result<()> {
    match config.transport() {
        EndpointTransport::YellowstoneGrpc => {
            run_yellowstone_grpc_stream(
                config,
                proxy_url,
                source_label,
                include_source_in_event,
                tx,
                telemetry_tx,
                shutdown,
            )
            .await
        }
        EndpointTransport::SolanaRpcWs => {
            run_solana_rpc_ws_stream(
                config,
                proxy_url,
                source_label,
                include_source_in_event,
                tx,
                telemetry_tx,
                shutdown,
            )
            .await
        }
        EndpointTransport::ShredUdp => {
            crate::sol::shred::run_shred_udp_stream(
                config,
                proxy_url,
                source_label,
                include_source_in_event,
                tx,
                telemetry_tx,
                shutdown,
            )
            .await
        }
    }
}

async fn run_yellowstone_grpc_stream(
    config: GeyserEndpointConfig,
    proxy_url: Option<String>,
    source_label: String,
    include_source_in_event: bool,
    tx: mpsc::UnboundedSender<ObservedGeyserEvent>,
    telemetry_tx: Option<mpsc::UnboundedSender<SourceTelemetryEvent>>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let mut backoff = Duration::from_millis(500);
    let max_backoff = Duration::from_secs(15);
    let commitment: CommitmentLevel = config.commitment.into();
    let transport = EndpointTransport::YellowstoneGrpc.as_str();

    let resolved_token = config.resolve_x_token();
    let x_token_header = resolved_token
        .as_deref()
        .map(AsciiMetadataValue::try_from)
        .transpose()
        .with_context(|| format!("invalid x-token metadata header for '{}'", config.name))?;

    loop {
        if *shutdown.borrow() {
            return Ok(());
        }

        emit_status(&telemetry_tx, &source_label, transport, "connecting");
        info!(
            source = %source_label,
            transport = transport,
            endpoint = %config.endpoint,
            commitment = %config.commitment,
            via_proxy = proxy_url.is_some(),
            has_token = x_token_header.is_some(),
            "connecting to Yellowstone gRPC Geyser..."
        );

        let connect_start = Instant::now();
        let channel = tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown) => return Ok(()),
            res = connect_geyser_channel(&config.endpoint, proxy_url.as_deref()) => {
                match res {
                    Ok(ch) => ch,
                    Err(err) => {
                        emit_status(&telemetry_tx, &source_label, transport, "reconnecting");
                        error!(
                            source = %source_label,
                            error = %format!("{err:#}"),
                            retry_in = ?backoff,
                            "Geyser connection failed; retrying"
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
        emit_rtt(
            &telemetry_tx,
            &source_label,
            connect_start.elapsed().as_secs_f64() * 1000.0,
        );

        let interceptor = InterceptorXToken {
            x_token: x_token_header.clone(),
            x_request_snapshot: false,
        };
        let mut client = GeyserClient::with_interceptor(channel, interceptor)
            .max_decoding_message_size(MAX_DECODING_MESSAGE_SIZE);

        let request = build_subscribe_request(commitment);
        let (mut subscribe_tx, subscribe_rx) = futures::channel::mpsc::channel(1000);
        subscribe_tx
            .send(request)
            .await
            .context("failed to enqueue initial Geyser subscribe request")?;

        let mut stream = tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown) => return Ok(()),
            res = client.subscribe(subscribe_rx) => {
                match res {
                    Ok(resp) => resp.into_inner(),
                    Err(status) => {
                        if is_auth_error(&status) {
                            emit_status(&telemetry_tx, &source_label, transport, "auth-error");
                            bail!(
                                "Geyser authentication failed for '{}' ({:?}): {}. Check --x-token, x_token_env, or GEYSER_X_TOKEN",
                                config.name,
                                status.code(),
                                status.message()
                            );
                        }
                        emit_status(&telemetry_tx, &source_label, transport, "reconnecting");
                        error!(
                            source = %source_label,
                            error = %status,
                            retry_in = ?backoff,
                            "Geyser subscribe request failed; retrying"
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

        emit_status(&telemetry_tx, &source_label, transport, "connected");
        info!(
            source = %source_label,
            program = PUMP_PROGRAM_ID_STR,
            "Geyser stream active; listening for Pump.fun create / create_v2"
        );

        loop {
            tokio::select! {
                biased;
                _ = wait_for_shutdown(&mut shutdown) => {
                    return Ok(());
                }
                msg = stream.next() => {
                    match msg {
                        Some(Ok(update)) => {
                            backoff = Duration::from_millis(500);
                            match update.update_oneof {
                                Some(UpdateOneof::Transaction(tx_update)) => {
                                    let observed_instant = Instant::now();
                                    let (wall_utc_ms, observed_at) = now_utc();
                                    emit_raw_event(&telemetry_tx, &source_label);
                                    let source_field = if include_source_in_event {
                                        Some(config.name.as_str())
                                    } else {
                                        None
                                    };
                                    let events = parse_transaction_update(
                                        &tx_update,
                                        &observed_at,
                                        source_field,
                                    );
                                    for event in events {
                                        if tx.send(ObservedGeyserEvent {
                                            source_name: source_label.clone(),
                                            observed_instant,
                                            wall_utc_ms,
                                            event,
                                        }).is_err() {
                                            return Ok(());
                                        }
                                    }
                                }
                                Some(UpdateOneof::Ping(_)) => {
                                    let pong_req = SubscribeRequest {
                                        ping: Some(SubscribeRequestPing { id: 1 }),
                                        ..Default::default()
                                    };
                                    if let Err(err) = subscribe_tx.send(pong_req).await {
                                        warn!(
                                            source = %source_label,
                                            error = %err,
                                            "failed to reply to Geyser ping; reconnecting"
                                        );
                                        break;
                                    }
                                }
                                _ => {}
                            }
                        }
                        Some(Err(status)) => {
                            if is_auth_error(&status) {
                                emit_status(&telemetry_tx, &source_label, transport, "auth-error");
                                bail!(
                                    "Geyser authentication failed for '{}' ({:?}): {}. Check --x-token, x_token_env, or GEYSER_X_TOKEN",
                                    config.name,
                                    status.code(),
                                    status.message()
                                );
                            }
                            emit_status(&telemetry_tx, &source_label, transport, "reconnecting");
                            warn!(
                                source = %source_label,
                                error = %status,
                                retry_in = ?backoff,
                                "Geyser stream error; reconnecting"
                            );
                            break;
                        }
                        None => {
                            emit_status(&telemetry_tx, &source_label, transport, "reconnecting");
                            warn!(
                                source = %source_label,
                                retry_in = ?backoff,
                                "Geyser stream closed; reconnecting"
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

async fn connect_solana_rpc_ws(
    ws_url: &str,
    x_token: Option<&str>,
    proxy_url: Option<&str>,
) -> Result<WebSocketStream<MaybeTlsStream<TcpStream>>> {
    init_crypto_provider();

    let parsed = Url::parse(ws_url.trim()).context("invalid Solana RPC WebSocket URL")?;
    if !matches!(parsed.scheme(), "ws" | "wss") {
        bail!(
            "unsupported WebSocket scheme '{}' (expected ws:// or wss://)",
            parsed.scheme()
        );
    }
    let host = parsed
        .host_str()
        .context("Solana RPC WebSocket URL is missing host")?;
    let port = parsed
        .port_or_known_default()
        .unwrap_or(if parsed.scheme() == "wss" { 443 } else { 80 });

    let tcp = if let Some(proxy) = proxy_url.map(str::trim).filter(|s| !s.is_empty()) {
        connect_via_http_proxy(proxy, host, port)
            .await
            .context("failed to open HTTP CONNECT tunnel for Solana RPC WebSocket")?
    } else {
        let stream =
            tokio::time::timeout(Duration::from_secs(15), TcpStream::connect((host, port)))
                .await
                .context("Solana RPC WebSocket TCP connect timed out")?
                .context("failed to establish TCP connection to Solana RPC WebSocket")?;
        let _ = stream.set_nodelay(true);
        stream
    };

    let mut request = ws_url
        .trim()
        .into_client_request()
        .context("failed to build Solana RPC WebSocket upgrade request")?;

    if let Some(tok) = x_token.map(str::trim).filter(|s| !s.is_empty()) {
        let header_val =
            HeaderValue::from_str(tok).context("invalid x-token header for WebSocket endpoint")?;
        request
            .headers_mut()
            .insert(HeaderName::from_static("x-token"), header_val);
    }

    let (ws_stream, _response) = tokio::time::timeout(
        Duration::from_secs(15),
        client_async_tls_with_config(request, tcp, None, None),
    )
    .await
    .context("Solana RPC WebSocket TLS/upgrade handshake timed out")?
    .context("Solana RPC WebSocket TLS/upgrade handshake failed")?;

    Ok(ws_stream)
}

async fn run_solana_rpc_ws_stream(
    config: GeyserEndpointConfig,
    proxy_url: Option<String>,
    source_label: String,
    include_source_in_event: bool,
    tx: mpsc::UnboundedSender<ObservedGeyserEvent>,
    telemetry_tx: Option<mpsc::UnboundedSender<SourceTelemetryEvent>>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let mut backoff = Duration::from_millis(500);
    let max_backoff = Duration::from_secs(15);
    let transport = EndpointTransport::SolanaRpcWs.as_str();
    let resolved_token = config.resolve_x_token();
    let subscribe_payload = build_logs_subscribe_payload(config.commitment);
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
            commitment = %config.commitment,
            via_proxy = proxy_url.is_some(),
            has_token = resolved_token.is_some(),
            "connecting to Solana RPC WebSocket (logsSubscribe)..."
        );

        let ws_stream = tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown) => return Ok(()),
            res = connect_solana_rpc_ws(&config.endpoint, resolved_token.as_deref(), proxy_url.as_deref()) => {
                match res {
                    Ok(ws) => ws,
                    Err(err) => {
                        emit_status(&telemetry_tx, &source_label, transport, "reconnecting");
                        error!(
                            source = %source_label,
                            error = %format!("{err:#}"),
                            retry_in = ?backoff,
                            "Solana RPC WS connection failed; retrying"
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
                "failed to send logsSubscribe request; retrying"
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
            mentions = PUMP_MINT_AUTHORITY_STR,
            "Solana RPC WS logsSubscribe sent; listening for Pump.fun create / create_v2"
        );

        // Send an initial ping shortly after connect (~2s) then every 10s to track WS RTT.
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
                    let payload = ping_seq.to_be_bytes().to_vec();
                    let sent_at = Instant::now();
                    if let Err(err) = write.send(WsMessage::Ping(payload.clone().into())).await {
                        warn!(
                            source = %source_label,
                            error = %err,
                            "failed to send Solana RPC WS ping; reconnecting"
                        );
                        break;
                    }
                    pending_ping = Some((payload, sent_at));
                }
                frame = read.next() => {
                    match frame {
                        Some(Ok(WsMessage::Text(text))) => {
                            backoff = Duration::from_millis(500);
                            let observed_instant = Instant::now();
                            let (wall_utc_ms, observed_at) = now_utc();
                            let raw = text.as_str();
                            let source_field = if include_source_in_event {
                                Some(config.name.as_str())
                            } else {
                                None
                            };

                            if let Some(events) = parse_logs_notification_frame(raw, &observed_at, source_field) {
                                emit_raw_event(&telemetry_tx, &source_label);
                                for event in events {
                                    if !dedup.insert_if_new((event.signature.clone(), event.coin.mint.clone())) {
                                        continue;
                                    }
                                    if tx.send(ObservedGeyserEvent {
                                        source_name: source_label.clone(),
                                        observed_instant,
                                        wall_utc_ms,
                                        event,
                                    }).is_err() {
                                        return Ok(());
                                    }
                                }
                            } else {
                                log_rpc_ws_control_frame(&source_label, raw);
                            }
                        }
                        Some(Ok(WsMessage::Pong(payload))) => {
                            if let Some((expected, sent_at)) = pending_ping.as_ref()
                                && (payload.as_ref() == expected.as_slice() || payload.is_empty())
                            {
                                let rtt_ms = sent_at.elapsed().as_secs_f64() * 1000.0;
                                emit_rtt(&telemetry_tx, &source_label, rtt_ms);
                                debug!(source = %source_label, rtt_ms = format!("{rtt_ms:.1}"), "Solana RPC WS pong RTT");
                                pending_ping = None;
                            }
                        }
                        Some(Ok(WsMessage::Ping(payload))) => {
                            if let Err(err) = write.send(WsMessage::Pong(payload)).await {
                                warn!(source = %source_label, error = %err, "failed to reply to WS ping; reconnecting");
                                break;
                            }
                        }
                        Some(Ok(WsMessage::Close(frame))) => {
                            emit_status(&telemetry_tx, &source_label, transport, "reconnecting");
                            warn!(source = %source_label, close = ?frame, retry_in = ?backoff, "Solana RPC WS closed; reconnecting");
                            break;
                        }
                        Some(Ok(_)) => {}
                        Some(Err(err)) => {
                            emit_status(&telemetry_tx, &source_label, transport, "reconnecting");
                            warn!(source = %source_label, error = %err, retry_in = ?backoff, "Solana RPC WS read error; reconnecting");
                            break;
                        }
                        None => {
                            emit_status(&telemetry_tx, &source_label, transport, "reconnecting");
                            warn!(source = %source_label, retry_in = ?backoff, "Solana RPC WS stream ended; reconnecting");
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

struct RingDedup<K> {
    capacity: usize,
    queue: VecDeque<K>,
    set: HashSet<K>,
}

impl<K: Eq + std::hash::Hash + Clone> RingDedup<K> {
    fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            queue: VecDeque::with_capacity(capacity),
            set: HashSet::with_capacity(capacity),
        }
    }

    fn insert_if_new(&mut self, key: K) -> bool {
        if self.set.contains(&key) {
            return false;
        }
        if self.queue.len() >= self.capacity
            && let Some(oldest) = self.queue.pop_front()
        {
            self.set.remove(&oldest);
        }
        self.queue.push_back(key.clone());
        self.set.insert(key);
        true
    }
}

fn log_rpc_ws_control_frame(source_label: &str, raw: &str) {
    match classify_rpc_ws_control_frame(raw) {
        RpcWsControlFrame::SubscribeAck(sub_id) => {
            info!(
                source = %source_label,
                sub_id = %sub_id,
                "Solana RPC WS logsSubscribe confirmed"
            );
        }
        RpcWsControlFrame::RpcError(err_json) => {
            warn!(
                source = %source_label,
                error = %err_json,
                "Solana RPC WS returned JSON-RPC error"
            );
        }
        RpcWsControlFrame::Other => {
            debug!(
                source = %source_label,
                "received non-create RPC WS frame (e.g. failed tx)"
            );
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum RpcWsControlFrame {
    SubscribeAck(String),
    RpcError(String),
    Other,
}

fn classify_rpc_ws_control_frame(raw: &str) -> RpcWsControlFrame {
    let Ok(val) = serde_json::from_str::<serde_json::Value>(raw) else {
        return RpcWsControlFrame::Other;
    };
    if let Some(err_val) = val.get("error")
        && !err_val.is_null()
    {
        return RpcWsControlFrame::RpcError(err_val.to_string());
    }
    if val.get("id").and_then(|v| v.as_u64()) == Some(1)
        && let Some(sub_id) = val.get("result")
        && !sub_id.is_null()
    {
        return RpcWsControlFrame::SubscribeAck(sub_id.to_string());
    }
    RpcWsControlFrame::Other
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

fn is_auth_error(status: &tonic::Status) -> bool {
    matches!(
        status.code(),
        tonic::Code::Unauthenticated | tonic::Code::PermissionDenied
    )
}

async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
    if *shutdown.borrow() {
        return;
    }
    while shutdown.changed().await.is_ok() {
        if *shutdown.borrow() {
            return;
        }
    }
}

async fn sleep_or_shutdown(duration: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    tokio::select! {
        biased;
        _ = wait_for_shutdown(shutdown) => true,
        _ = tokio::time::sleep(duration) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn builds_https_endpoint_lazily_without_tls_error() {
        let ep = build_tonic_endpoint(DEFAULT_GEYSER_ENDPOINT).expect("TLS endpoint should build");
        let _channel = ep.connect_lazy();
    }

    #[test]
    fn builds_pump_subscribe_filter_and_logs_subscribe_payload() {
        let req = build_subscribe_request(CommitmentLevel::Processed);
        let filter = req.transactions.get("pump_fun").unwrap();
        assert_eq!(filter.vote, Some(false));
        assert_eq!(filter.failed, Some(false));
        assert_eq!(filter.account_include, vec![PUMP_PROGRAM_ID_STR.to_owned()]);
        assert_eq!(req.commitment, Some(CommitmentLevel::Processed as i32));

        let ws_sub: serde_json::Value =
            serde_json::from_str(&build_logs_subscribe_payload(CommitmentArg::Processed)).unwrap();
        assert_eq!(ws_sub["method"], "logsSubscribe");
        assert_eq!(ws_sub["params"][0]["mentions"][0], PUMP_MINT_AUTHORITY_STR);
        assert_eq!(ws_sub["params"][1]["commitment"], "processed");
    }

    #[test]
    fn parses_grpc_and_ws_specs_and_redacts_debug_token() {
        let grpc = parse_geyser_spec(
            "publicnode=https://solana-yellowstone-grpc.publicnode.com:443",
            CommitmentArg::Processed,
        )
        .unwrap();
        assert_eq!(grpc.name, "publicnode");
        assert_eq!(grpc.transport(), EndpointTransport::YellowstoneGrpc);
        assert_eq!(grpc.x_token_env.as_deref(), Some("GEYSER_X_TOKEN_PUBLICNODE"));

        let ws = parse_geyser_spec(
            "publicnode_ws=wss://solana-rpc.publicnode.com",
            CommitmentArg::Processed,
        )
        .unwrap();
        assert_eq!(ws.name, "publicnode_ws");
        assert_eq!(ws.endpoint, DEFAULT_SOLANA_RPC_WS_ENDPOINT);
        assert_eq!(ws.transport(), EndpointTransport::SolanaRpcWs);

        let authed = parse_geyser_spec(
            "provider-b=https://geyser-b.example.com:443|super-secret-tok",
            CommitmentArg::Confirmed,
        )
        .unwrap();
        assert_eq!(authed.x_token.as_deref(), Some("super-secret-tok"));
        let dbg = format!("{authed:?}");
        assert!(!dbg.contains("super-secret-tok"));
        assert!(dbg.contains("<redacted>"));

        let bare_ws =
            parse_geyser_spec("wss://solana-rpc.publicnode.com", CommitmentArg::Processed).unwrap();
        assert_eq!(bare_ws.name, "publicnode-ws");
        assert_eq!(bare_ws.transport(), EndpointTransport::SolanaRpcWs);
    }

    #[test]
    fn resolves_mixed_grpc_ws_and_udp_shred_endpoints_and_rejects_duplicates() {
        let list = resolve_geyser_endpoints(
            None,
            &[],
            &["local_shred=0.0.0.0:8001?shred_version=50093".to_owned()],
            Some(
                "pub_ws=wss://solana-rpc.publicnode.com,fast_grpc=https://fast.example.com:443",
            ),
            Some("udp://127.0.0.1:8002"),
            DEFAULT_GEYSER_ENDPOINT,
            None,
            CommitmentArg::Processed,
        )
        .unwrap();
        // When cli_shreds is non-empty, env_endpoints is skipped (same precedence as cli_geysers),
        // while env_shreds appends cleanly.
        assert_eq!(list.len(), 2);
        assert_eq!(list[0].name, "local_shred");
        assert_eq!(list[0].transport(), EndpointTransport::ShredUdp);
        assert_eq!(list[0].source_label(), "shred:local_shred");
        assert_eq!(list[1].name, "shred-udp-8002");
        assert_eq!(list[1].transport(), EndpointTransport::ShredUdp);

        let mixed = resolve_geyser_endpoints(
            None,
            &[],
            &[],
            Some(
                "pub_ws=wss://solana-rpc.publicnode.com,fast_grpc=https://fast.example.com:443",
            ),
            Some("local=udp://0.0.0.0:8001"),
            DEFAULT_GEYSER_ENDPOINT,
            None,
            CommitmentArg::Processed,
        )
        .unwrap();
        assert_eq!(mixed.len(), 3);
        assert_eq!(mixed[0].transport(), EndpointTransport::SolanaRpcWs);
        assert_eq!(mixed[1].transport(), EndpointTransport::YellowstoneGrpc);
        assert_eq!(mixed[2].transport(), EndpointTransport::ShredUdp);
        assert_eq!(mixed[2].source_label(), "shred:local");

        let dup = resolve_geyser_endpoints(
            None,
            &[
                "same=wss://a.example.com".to_owned(),
                "same=https://b.example.com:443".to_owned(),
            ],
            &[],
            None,
            None,
            DEFAULT_GEYSER_ENDPOINT,
            None,
            CommitmentArg::Processed,
        );
        assert!(dup.is_err());

        // --shred rejects non-udp schemes
        assert!(parse_shred_spec("bad=https://example.com:443", CommitmentArg::Processed).is_err());
    }

    #[test]
    fn loads_geysers_example_json_file() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("geysers.example.json");
        let list = load_geyser_config_file(&path).unwrap();
        assert_eq!(list.len(), 1);
        assert_eq!(list[0].name, "publicnode_ws");
        assert_eq!(list[0].transport(), EndpointTransport::SolanaRpcWs);
        assert!(list[0].enabled);
        assert!(list.iter().all(|ep| ep.x_token.is_none()));
    }

    #[test]
    fn skips_disabled_endpoints_and_defaults_omitted_enabled_to_true() {
        let raw = r#"[
            { "name": "implicit_on", "endpoint": "wss://solana-rpc.publicnode.com" },
            { "name": "explicit_on", "endpoint": "https://a.example.com:443", "enabled": true },
            { "name": "disabled_entry", "endpoint": "https://disabled.example.com:443", "enabled": false }
        ]"#;
        let list = parse_geyser_config_json(raw, "inline.json").unwrap();
        assert_eq!(list.len(), 2);
        assert_eq!(list[0].name, "implicit_on");
        assert_eq!(list[1].name, "explicit_on");

        let all_disabled = r#"[
            { "name": "off", "endpoint": "https://disabled.example.com:443", "enabled": false }
        ]"#;
        assert!(parse_geyser_config_json(all_disabled, "off.json").is_err());
    }

    #[test]
    fn classifies_rpc_ws_subscribe_ack_and_jsonrpc_errors() {
        assert_eq!(
            classify_rpc_ws_control_frame(r#"{"jsonrpc":"2.0","result":987654,"id":1}"#),
            RpcWsControlFrame::SubscribeAck("987654".to_owned())
        );
        assert_eq!(
            classify_rpc_ws_control_frame(
                r#"{"jsonrpc":"2.0","error":{"code":429,"message":"Too many requests"},"id":1}"#
            ),
            RpcWsControlFrame::RpcError(r#"{"code":429,"message":"Too many requests"}"#.to_owned())
        );
        assert_eq!(
            classify_rpc_ws_control_frame(r#"{"jsonrpc":"2.0","method":"logsNotification"}"#),
            RpcWsControlFrame::Other
        );
    }
}
