//! Generic EVM logs-subscription listener.
//!
//! Chain-agnostic `eth_subscribe("logs")` handling with pluggable launchpad log
//! decoders. The subscription filter is the union of all selected decoders'
//! `address` and `topic0` filters; decoders still re-check the log themselves.
//! The pending-transaction engine lives in [`crate::bsc::pending`].

use std::{
    collections::{BTreeSet, HashSet},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use anyhow::{Context, Result, bail};
use futures::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
    net::TcpStream,
    sync::{mpsc, watch},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, client_async_tls_with_config,
    tungstenite::{Message, client::IntoClientRequest},
};
use tracing::{debug, error, info, warn};
use url::Url;

use crate::{
    bsc::token::{DecodedNewToken, NewTokenInfo},
    core::{
        JsonlWriter, init_crypto_provider, now_utc, proxy::connect_via_http_proxy,
        wait_for_shutdown_signal,
    },
};

/// Default EVM WebSocket endpoint for the logs listener.
pub const DEFAULT_EVM_LOGS_WS_URL: &str = "wss://bsc-rpc.publicnode.com";

/// Address/topic0 filter contributed by one launchpad log decoder.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LogFilterSpec {
    pub addresses: Vec<String>,
    /// Values for topic position 0 (event signature OR list).
    pub topics: Vec<String>,
}

/// Pluggable launchpad log decoder.
pub trait LogLaunchpadDecoder: Send + Sync {
    /// Stable id used in `source`/`launchpad` and for decoder selection.
    fn id(&self) -> &'static str;

    /// Addresses and topic0 values used to build the logs subscription filter.
    fn filter(&self) -> LogFilterSpec;

    /// Decode one log object. Return `Ok(None)` for unrelated logs.
    fn decode(&self, log: &Value) -> Result<Option<DecodedNewToken>>;
}

/// Registry of launchpad log decoders, tried in order.
#[derive(Clone, Default)]
pub struct LogDecoderRegistry {
    decoders: Vec<Arc<dyn LogLaunchpadDecoder>>,
}

impl LogDecoderRegistry {
    pub fn new(decoders: Vec<Arc<dyn LogLaunchpadDecoder>>) -> Self {
        Self { decoders }
    }

    pub fn is_empty(&self) -> bool {
        self.decoders.is_empty()
    }

    pub fn decode(&self, log: &Value) -> Result<Option<(String, DecodedNewToken)>> {
        for decoder in &self.decoders {
            match decoder.decode(log) {
                Ok(Some(decoded)) => {
                    return Ok(Some((decoder.id().to_owned(), decoded)));
                }
                Ok(None) => {}
                Err(err) => {
                    return Err(err.context(format!("decoder '{}' failed", decoder.id())));
                }
            }
        }
        Ok(None)
    }

    /// Union of all decoders' addresses and topic0 values.
    pub fn subscription_filter(&self) -> Result<LogFilterSpec> {
        let mut addresses = BTreeSet::new();
        let mut topics = BTreeSet::new();

        for decoder in &self.decoders {
            let spec = decoder.filter();
            for address in spec.addresses {
                let address = address.trim();
                if address.is_empty() {
                    bail!("decoder '{}' has an empty address filter", decoder.id());
                }
                addresses.insert(address.to_ascii_lowercase());
            }
            for topic in spec.topics {
                let topic = topic.trim();
                if topic.is_empty() {
                    bail!("decoder '{}' has an empty topic filter", decoder.id());
                }
                topics.insert(topic.to_ascii_lowercase());
            }
        }

        if addresses.is_empty() {
            bail!("no log addresses configured");
        }
        if topics.is_empty() {
            bail!("no topic0 filters configured");
        }

        Ok(LogFilterSpec {
            addresses: addresses.into_iter().collect(),
            topics: topics.into_iter().collect(),
        })
    }
}

/// Build the JSON-RPC `eth_subscribe("logs", ...)` request for a filter spec.
pub fn logs_subscription(id: u64, filter: &LogFilterSpec) -> Value {
    let address = if filter.addresses.len() == 1 {
        json!(filter.addresses[0])
    } else {
        json!(filter.addresses)
    };
    let topics = if filter.topics.len() == 1 {
        json!([filter.topics[0]])
    } else {
        json!([filter.topics])
    };

    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "eth_subscribe",
        "params": [
            "logs",
            {
                "address": address,
                "topics": topics
            }
        ]
    })
}

/// Event emitted for every decoded new token from a matching EVM log.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogNewTokenEvent {
    pub received_at_ms: i64,
    pub received_at: String,
    pub source: String,
    pub launchpad: String,
    pub event: String,
    pub pending: bool,
    pub block_number: u64,
    pub block_hash: String,
    pub transaction_hash: String,
    pub log_index: u64,
    pub removed: bool,
    #[serde(flatten)]
    pub info: NewTokenInfo,
}

fn parse_quantity(raw: &str) -> Result<u64> {
    let trimmed = raw.trim();
    let hex = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    if hex.is_empty() {
        bail!("empty quantity");
    }
    u64::from_str_radix(hex, 16).context("invalid hex quantity")
}

async fn connect_evm_logs_ws(
    ws_url: &str,
    proxy_url: Option<&str>,
) -> Result<WebSocketStream<MaybeTlsStream<TcpStream>>> {
    init_crypto_provider();

    let parsed = Url::parse(ws_url.trim()).context("invalid EVM logs WebSocket URL")?;
    if !matches!(parsed.scheme(), "ws" | "wss") {
        bail!(
            "unsupported WebSocket scheme '{}' (expected ws:// or wss://)",
            parsed.scheme()
        );
    }
    let host = parsed
        .host_str()
        .context("EVM logs WebSocket URL is missing host")?;
    let port = parsed
        .port_or_known_default()
        .unwrap_or(if parsed.scheme() == "wss" { 443 } else { 80 });

    let tcp = if let Some(proxy) = proxy_url.map(str::trim).filter(|s| !s.is_empty()) {
        connect_via_http_proxy(proxy, host, port)
            .await
            .context("failed to open HTTP CONNECT tunnel for EVM logs WebSocket")?
    } else {
        let stream =
            tokio::time::timeout(Duration::from_secs(15), TcpStream::connect((host, port)))
                .await
                .context("EVM logs WebSocket TCP connect timed out")?
                .context("failed to establish TCP connection to EVM logs WebSocket")?;
        let _ = stream.set_nodelay(true);
        stream
    };

    let request = ws_url
        .trim()
        .into_client_request()
        .context("failed to build WebSocket upgrade request")?;

    let (ws_stream, _response) = tokio::time::timeout(
        Duration::from_secs(15),
        client_async_tls_with_config(request, tcp, None, None),
    )
    .await
    .context("EVM logs WebSocket TLS/upgrade handshake timed out")?
    .context("EVM logs WebSocket TLS/upgrade handshake failed")?;

    Ok(ws_stream)
}

/// Subscribe to EVM logs and forward decoded new-token events. Reconnects with
/// exponential backoff.
pub async fn run_evm_logs_ws(
    ws_url: String,
    proxy_url: Option<String>,
    registry: Arc<LogDecoderRegistry>,
    tx: mpsc::UnboundedSender<LogNewTokenEvent>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    if registry.is_empty() {
        bail!("no launchpad log decoders configured");
    }
    let filter = registry.subscription_filter()?;

    let mut backoff = Duration::from_millis(500);
    let max_backoff = Duration::from_secs(15);
    let mut seen = HashSet::new();

    loop {
        if *shutdown.borrow() {
            return Ok(());
        }

        info!(
            ws_url = %ws_url,
            via_proxy = proxy_url.is_some(),
            filter_addresses = ?filter.addresses,
            filter_topics = ?filter.topics,
            "connecting to EVM logs WebSocket..."
        );

        let ws_stream = tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown) => return Ok(()),
            res = connect_evm_logs_ws(&ws_url, proxy_url.as_deref()) => match res {
                Ok(ws) => ws,
                Err(err) => {
                    error!(
                        error = %format!("{err:#}"),
                        retry_in = ?backoff,
                        "EVM logs WebSocket connection failed; retrying"
                    );
                    if sleep_or_shutdown(backoff, &mut shutdown).await {
                        return Ok(());
                    }
                    backoff = (backoff * 2).min(max_backoff);
                    continue;
                }
            }
        };

        let (mut write, mut read) = ws_stream.split();
        let subscription = logs_subscription(1, &filter);
        if let Err(err) = write
            .send(Message::Text(subscription.to_string().into()))
            .await
        {
            error!(error = %err, "failed to send eth_subscribe(logs) request; retrying");
            if sleep_or_shutdown(backoff, &mut shutdown).await {
                return Ok(());
            }
            backoff = (backoff * 2).min(max_backoff);
            continue;
        }

        info!("sent eth_subscribe(logs)");

        let mut ping_interval = tokio::time::interval(Duration::from_secs(20));
        ping_interval.tick().await;

        loop {
            tokio::select! {
                biased;
                _ = wait_for_shutdown(&mut shutdown) => {
                    let _ = write.send(Message::Close(None)).await;
                    return Ok(());
                }
                _ = ping_interval.tick() => {
                    if let Err(err) = write.send(Message::Ping(Vec::new().into())).await {
                        warn!(error = %err, "failed to send WebSocket ping; reconnecting");
                        break;
                    }
                }
                maybe_message = read.next() => {
                    match maybe_message {
                        Some(Ok(Message::Text(text))) => {
                            let text = text.to_string();
                            let Ok(root) = serde_json::from_str::<Value>(&text) else {
                                debug!(raw = %text, "ignoring non-JSON EVM logs WS frame");
                                continue;
                            };

                            if let Some(error_value) = root.get("error") {
                                error!(error = %error_value, "eth_subscribe(logs) returned an error");
                                break;
                            }

                            if root.get("id").is_some() && root.get("result").is_some() {
                                info!(result = %root["result"], "eth_subscribe(logs) accepted");
                                backoff = Duration::from_millis(500);
                                continue;
                            }

                            if root.get("method").and_then(Value::as_str) == Some("eth_subscription") {
                                let Some(result) = root.pointer("/params/result") else {
                                    continue;
                                };
                                if !result.is_object() {
                                    continue;
                                }

                                let Some(transaction_hash) = result
                                    .get("transactionHash")
                                    .and_then(Value::as_str)
                                    .map(str::to_ascii_lowercase)
                                else {
                                    warn!("EVM log notification is missing transactionHash");
                                    continue;
                                };
                                let Some(block_number) = result
                                    .get("blockNumber")
                                    .and_then(Value::as_str)
                                    .and_then(|value| parse_quantity(value).ok())
                                else {
                                    warn!(tx_hash = %transaction_hash, "EVM log notification has invalid blockNumber");
                                    continue;
                                };
                                let Some(log_index) = result
                                    .get("logIndex")
                                    .and_then(Value::as_str)
                                    .and_then(|value| parse_quantity(value).ok())
                                else {
                                    warn!(tx_hash = %transaction_hash, "EVM log notification has invalid logIndex");
                                    continue;
                                };
                                let block_hash = result
                                    .get("blockHash")
                                    .and_then(Value::as_str)
                                    .unwrap_or_default()
                                    .to_owned();
                                let removed = result
                                    .get("removed")
                                    .and_then(Value::as_bool)
                                    .unwrap_or(false);

                                let (received_at_ms, received_at) = now_utc();
                                match registry.decode(result) {
                                    Ok(Some((launchpad, decoded))) => {
                                        let event = LogNewTokenEvent {
                                            received_at_ms,
                                            received_at,
                                            source: format!("{launchpad}:logs"),
                                            launchpad,
                                            event: "new_token".to_owned(),
                                            pending: false,
                                            block_number,
                                            block_hash,
                                            transaction_hash,
                                            log_index,
                                            removed,
                                            info: decoded.info,
                                        };
                                        if seen.len() > 200_000 {
                                            seen.clear();
                                        }
                                        if seen.insert((event.transaction_hash.clone(), event.log_index, event.removed))
                                            && tx.send(event).is_err()
                                        {
                                            return Ok(());
                                        }
                                    }
                                    Ok(None) => {}
                                    Err(err) => {
                                        warn!(
                                            error = %err,
                                            tx_hash = %transaction_hash,
                                            "failed to decode EVM log transaction"
                                        );
                                    }
                                }
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            if let Err(err) = write.send(Message::Pong(payload)).await {
                                warn!(error = %err, "failed to reply WebSocket pong; reconnecting");
                                break;
                            }
                        }
                        Some(Ok(Message::Pong(_))) => {}
                        Some(Ok(Message::Close(frame))) => {
                            info!(?frame, "EVM logs WebSocket closed by server; reconnecting");
                            break;
                        }
                        Some(Ok(_)) => {}
                        Some(Err(err)) => {
                            warn!(error = %err, "EVM logs WebSocket read error; reconnecting");
                            break;
                        }
                        None => {
                            warn!("EVM logs WebSocket stream ended; reconnecting");
                            break;
                        }
                    }
                }
            }
        }

        if *shutdown.borrow() {
            return Ok(());
        }
        if sleep_or_shutdown(backoff, &mut shutdown).await {
            return Ok(());
        }
        backoff = (backoff * 2).min(max_backoff);
    }
}

/// Run the complete EVM logs logger lifecycle (channel, worker, shutdown,
/// duration, JSONL output).
pub async fn run_logs_logger(
    ws_url: String,
    proxy_url: Option<String>,
    log_path: PathBuf,
    no_log_file: bool,
    duration: Option<u64>,
    registry: Arc<LogDecoderRegistry>,
) -> Result<()> {
    let mut log_writer = if no_log_file {
        None
    } else {
        Some(JsonlWriter::open_append(&log_path)?)
    };

    let (msg_tx, mut msg_rx) = mpsc::unbounded_channel::<LogNewTokenEvent>();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let worker = tokio::spawn(run_evm_logs_ws(
        ws_url,
        proxy_url,
        registry,
        msg_tx,
        shutdown_rx,
    ));

    let deadline = duration.filter(|&d| d > 0).map(Duration::from_secs);
    let sleep_fut = async move {
        match deadline {
            Some(dur) => tokio::time::sleep(dur).await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::pin!(sleep_fut);

    let shutdown_sig = wait_for_shutdown_signal();
    tokio::pin!(shutdown_sig);

    loop {
        tokio::select! {
            biased;
            _ = &mut shutdown_sig => {
                info!("received shutdown signal (SIGINT/SIGTERM); stopping EVM logs logger...");
                let _ = shutdown_tx.send(true);
                break;
            }
            _ = &mut sleep_fut => {
                info!("duration elapsed; stopping EVM logs logger...");
                let _ = shutdown_tx.send(true);
                break;
            }
            maybe_msg = msg_rx.recv() => {
                let Some(event) = maybe_msg else {
                    break;
                };
                emit_event(&event, log_writer.as_mut());
            }
        }
    }

    while let Ok(event) = msg_rx.try_recv() {
        emit_event(&event, log_writer.as_mut());
    }

    let _ = tokio::time::timeout(Duration::from_secs(2), worker).await;
    Ok(())
}

fn emit_event(event: &LogNewTokenEvent, log_writer: Option<&mut JsonlWriter>) {
    if let Ok(line) = serde_json::to_string(event) {
        let stdout = std::io::stdout();
        let mut handle = stdout.lock();
        use std::io::Write as _;
        let _ = writeln!(handle, "{line}");
        let _ = handle.flush();

        if let Some(writer) = log_writer
            && let Err(err) = writer.write_line(&line)
        {
            warn!(error = %err, "failed to append EVM new_token record to JSONL log");
        }
    }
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

    struct TestDecoder;

    impl LogLaunchpadDecoder for TestDecoder {
        fn id(&self) -> &'static str {
            "test"
        }

        fn filter(&self) -> LogFilterSpec {
            LogFilterSpec {
                addresses: vec!["0xabc".to_owned()],
                topics: vec!["0xtopic".to_owned()],
            }
        }

        fn decode(&self, log: &Value) -> Result<Option<DecodedNewToken>> {
            if log.get("address").and_then(Value::as_str) != Some("0xabc") {
                return Ok(None);
            }
            let Some(tx_hash) = log.get("transactionHash").and_then(Value::as_str) else {
                bail!("missing transactionHash");
            };
            Ok(Some(DecodedNewToken {
                tx_hash: tx_hash.to_ascii_lowercase(),
                info: NewTokenInfo {
                    token: Some("0xtoken".to_owned()),
                    ..Default::default()
                },
            }))
        }
    }

    #[test]
    fn subscription_builds_single_filter() {
        let filter = LogFilterSpec {
            addresses: vec!["0xabc".to_owned()],
            topics: vec!["0xtopic".to_owned()],
        };
        let payload = logs_subscription(1, &filter);
        assert_eq!(payload["method"], "eth_subscribe");
        assert_eq!(payload["params"][0], "logs");
        assert_eq!(payload["params"][1]["address"], "0xabc");
        assert_eq!(payload["params"][1]["topics"], json!(["0xtopic"]));
    }

    #[test]
    fn registry_unions_filters_and_decodes_logs() {
        let registry = LogDecoderRegistry::new(vec![Arc::new(TestDecoder)]);
        let filter = registry.subscription_filter().unwrap();
        assert_eq!(filter.addresses, vec!["0xabc".to_owned()]);
        assert_eq!(filter.topics, vec!["0xtopic".to_owned()]);

        let log = json!({
            "address": "0xabc",
            "transactionHash": "0x1234"
        });
        let (launchpad, decoded) = registry.decode(&log).unwrap().unwrap();
        assert_eq!(launchpad, "test");
        assert_eq!(decoded.tx_hash, "0x1234");
        assert_eq!(decoded.info.token.as_deref(), Some("0xtoken"));
        assert!(
            registry
                .decode(&json!({"address": "0xdef", "transactionHash": "0x1234"}))
                .unwrap()
                .is_none()
        );
    }
}
