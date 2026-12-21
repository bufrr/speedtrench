//! Generic EVM pending-transaction listener.
//!
//! This module handles the chain-agnostic part: subscribing to full pending
//! transactions, reconnecting, filtering/decoding through pluggable launchpad
//! decoders, deduplicating, and writing new-token events. A launchpad adapter
//! only needs to implement [`PendingLaunchpadDecoder`].

use std::{collections::HashSet, path::PathBuf, sync::Arc, time::Duration};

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

use crate::core::{
    JsonlWriter, init_crypto_provider, now_utc, proxy::connect_via_http_proxy,
    wait_for_shutdown_signal,
};

/// Default EVM WebSocket endpoint for the pending listener.
pub const DEFAULT_EVM_PENDING_WS_URL: &str = "wss://bsc-rpc.publicnode.com";

/// Event emitted for every pending new token decoded by a launchpad adapter.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PendingNewTokenEvent {
    pub received_at_ms: i64,
    pub received_at: String,
    pub source: String,
    pub launchpad: String,
    pub event: String,
    pub pending: bool,
    pub tx_hash: String,
    #[serde(flatten)]
    pub info: NewTokenInfo,
}

pub use crate::bsc::token::{DecodedNewToken, NewTokenInfo};

/// Pluggable launchpad decoder.
///
/// Implementations should return `Ok(None)` for unrelated transactions and only
/// parse transactions that match their target contract(s)/selector(s).
pub trait PendingLaunchpadDecoder: Send + Sync {
    /// Stable id used in `source`/`launchpad` and for decoder selection.
    fn id(&self) -> &'static str;

    /// Decode one full pending transaction object.
    fn decode(&self, tx: &Value) -> Result<Option<DecodedNewToken>>;
}

/// Registry of launchpad decoders, tried in order.
#[derive(Clone, Default)]
pub struct DecoderRegistry {
    decoders: Vec<Arc<dyn PendingLaunchpadDecoder>>,
}

impl DecoderRegistry {
    pub fn new(decoders: Vec<Arc<dyn PendingLaunchpadDecoder>>) -> Self {
        Self { decoders }
    }

    pub fn is_empty(&self) -> bool {
        self.decoders.is_empty()
    }

    pub fn decode(&self, tx: &Value) -> Result<Option<(String, DecodedNewToken)>> {
        for decoder in &self.decoders {
            match decoder.decode(tx) {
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
}

/// JSON-RPC subscription request for full pending transaction objects.
pub fn pending_tx_subscription(id: u64) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "method": "eth_subscribe",
        "params": ["newPendingTransactions", true]
    })
}

async fn connect_evm_pending_ws(
    ws_url: &str,
    proxy_url: Option<&str>,
) -> Result<WebSocketStream<MaybeTlsStream<TcpStream>>> {
    init_crypto_provider();

    let parsed = Url::parse(ws_url.trim()).context("invalid EVM pending WebSocket URL")?;
    if !matches!(parsed.scheme(), "ws" | "wss") {
        bail!(
            "unsupported WebSocket scheme '{}' (expected ws:// or wss://)",
            parsed.scheme()
        );
    }
    let host = parsed
        .host_str()
        .context("EVM pending WebSocket URL is missing host")?;
    let port = parsed
        .port_or_known_default()
        .unwrap_or(if parsed.scheme() == "wss" { 443 } else { 80 });

    let tcp = if let Some(proxy) = proxy_url.map(str::trim).filter(|s| !s.is_empty()) {
        connect_via_http_proxy(proxy, host, port)
            .await
            .context("failed to open HTTP CONNECT tunnel for EVM pending WebSocket")?
    } else {
        let stream =
            tokio::time::timeout(Duration::from_secs(15), TcpStream::connect((host, port)))
                .await
                .context("EVM pending WebSocket TCP connect timed out")?
                .context("failed to establish TCP connection to EVM pending WebSocket")?;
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
    .context("EVM pending WebSocket TLS/upgrade handshake timed out")?
    .context("EVM pending WebSocket TLS/upgrade handshake failed")?;

    Ok(ws_stream)
}

/// Subscribe to full pending transactions and forward decoded launchpad new
/// token events. Reconnects with exponential backoff.
///
/// Requires a node/provider that supports `eth_subscribe("newPendingTransactions", true)`.
pub async fn run_evm_pending_ws(
    ws_url: String,
    proxy_url: Option<String>,
    registry: Arc<DecoderRegistry>,
    tx: mpsc::UnboundedSender<PendingNewTokenEvent>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    if registry.is_empty() {
        bail!("no launchpad decoders configured");
    }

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
            "connecting to EVM pending WebSocket..."
        );

        let ws_stream = tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown) => return Ok(()),
            res = connect_evm_pending_ws(&ws_url, proxy_url.as_deref()) => match res {
                Ok(ws) => ws,
                Err(err) => {
                    error!(
                        error = %format!("{err:#}"),
                        retry_in = ?backoff,
                        "EVM pending WebSocket connection failed; retrying"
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
        let subscription = pending_tx_subscription(1);
        if let Err(err) = write
            .send(Message::Text(subscription.to_string().into()))
            .await
        {
            error!(error = %err, "failed to send newPendingTransactions eth_subscribe request; retrying");
            if sleep_or_shutdown(backoff, &mut shutdown).await {
                return Ok(());
            }
            backoff = (backoff * 2).min(max_backoff);
            continue;
        }

        info!("sent eth_subscribe(newPendingTransactions, fullTx=true)");

        let mut ping_interval = tokio::time::interval(Duration::from_secs(20));
        ping_interval.tick().await;
        let mut warned_hash_only = false;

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
                                debug!(raw = %text, "ignoring non-JSON EVM pending WS frame");
                                continue;
                            };

                            if let Some(error_value) = root.get("error") {
                                error!(error = %error_value, "eth_subscribe(newPendingTransactions) returned an error");
                                break;
                            }

                            if root.get("id").is_some() && root.get("result").is_some() {
                                info!(result = %root["result"], "eth_subscribe(newPendingTransactions, fullTx=true) accepted");
                                backoff = Duration::from_millis(500);
                                continue;
                            }

                            if root.get("method").and_then(Value::as_str) == Some("eth_subscription") {
                                let Some(result) = root.pointer("/params/result") else {
                                    continue;
                                };
                                let (received_at_ms, received_at) = now_utc();

                                if result.is_object() {
                                    match registry.decode(result) {
                                        Ok(Some((launchpad, decoded))) => {
                                            let event = PendingNewTokenEvent {
                                                received_at_ms,
                                                received_at,
                                                source: format!("{launchpad}:pending"),
                                                launchpad,
                                                event: "new_token".to_owned(),
                                                pending: true,
                                                tx_hash: decoded.tx_hash,
                                                info: decoded.info,
                                            };
                                            if seen.len() > 200_000 {
                                                seen.clear();
                                            }
                                            if seen.insert(event.tx_hash.clone()) && tx.send(event).is_err() {
                                                return Ok(());
                                            }
                                        }
                                        Ok(None) => {}
                                        Err(err) => {
                                            warn!(error = %err, "failed to decode pending EVM transaction");
                                        }
                                    }
                                } else if result.is_string() && !warned_hash_only {
                                    warned_hash_only = true;
                                    warn!(
                                        "provider returned pending tx hashes despite fullTx=true; use a node/provider that supports eth_subscribe(newPendingTransactions, true)"
                                    );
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
                            info!(?frame, "EVM pending WebSocket closed by server; reconnecting");
                            break;
                        }
                        Some(Ok(_)) => {}
                        Some(Err(err)) => {
                            warn!(error = %err, "EVM pending WebSocket read error; reconnecting");
                            break;
                        }
                        None => {
                            warn!("EVM pending WebSocket stream ended; reconnecting");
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

/// Run the complete pending logger lifecycle (channel, worker, shutdown,
/// duration, JSONL output).
pub async fn run_pending_logger(
    ws_url: String,
    proxy_url: Option<String>,
    log_path: PathBuf,
    no_log_file: bool,
    duration: Option<u64>,
    registry: Arc<DecoderRegistry>,
) -> Result<()> {
    let mut log_writer = if no_log_file {
        None
    } else {
        Some(JsonlWriter::open_append(&log_path)?)
    };

    let (msg_tx, mut msg_rx) = mpsc::unbounded_channel::<PendingNewTokenEvent>();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let worker = tokio::spawn(run_evm_pending_ws(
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
                info!("received shutdown signal (SIGINT/SIGTERM); stopping EVM pending logger...");
                let _ = shutdown_tx.send(true);
                break;
            }
            _ = &mut sleep_fut => {
                info!("duration elapsed; stopping EVM pending logger...");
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

fn emit_event(event: &PendingNewTokenEvent, log_writer: Option<&mut JsonlWriter>) {
    if let Ok(line) = serde_json::to_string(event) {
        let stdout = std::io::stdout();
        let mut handle = stdout.lock();
        use std::io::Write as _;
        let _ = writeln!(handle, "{line}");
        let _ = handle.flush();

        if let Some(writer) = log_writer
            && let Err(err) = writer.write_line(&line)
        {
            warn!(error = %err, "failed to append pending new_token record to JSONL log");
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

    impl PendingLaunchpadDecoder for TestDecoder {
        fn id(&self) -> &'static str {
            "test"
        }

        fn decode(&self, tx: &Value) -> Result<Option<DecodedNewToken>> {
            if tx.get("to").and_then(Value::as_str) != Some("0xabc") {
                return Ok(None);
            }
            let Some(tx_hash) = tx.get("hash").and_then(Value::as_str) else {
                bail!("missing hash");
            };
            let mut info = NewTokenInfo {
                token: Some("0xtoken".to_owned()),
                name: Some("Test".to_owned()),
                ..Default::default()
            };
            info.extra.insert("custom".to_owned(), json!("value"));
            Ok(Some(DecodedNewToken {
                tx_hash: tx_hash.to_ascii_lowercase(),
                info,
            }))
        }
    }

    #[test]
    fn subscription_requests_full_pending_transactions() {
        let payload = pending_tx_subscription(7);
        assert_eq!(payload["jsonrpc"], "2.0");
        assert_eq!(payload["id"], 7);
        assert_eq!(payload["method"], "eth_subscribe");
        assert_eq!(payload["params"][0], "newPendingTransactions");
        assert_eq!(payload["params"][1], true);
    }

    #[test]
    fn registry_uses_first_matching_decoder_and_preserves_extra_fields() {
        let registry = DecoderRegistry::new(vec![Arc::new(TestDecoder)]);
        let tx = json!({"hash": "0x1234", "to": "0xabc"});
        let (launchpad, decoded) = registry.decode(&tx).unwrap().unwrap();
        assert_eq!(launchpad, "test");
        assert_eq!(decoded.tx_hash, "0x1234");
        assert_eq!(decoded.info.token.as_deref(), Some("0xtoken"));
        assert_eq!(decoded.info.name.as_deref(), Some("Test"));
        assert_eq!(decoded.info.extra["custom"], "value");

        assert!(
            registry
                .decode(&json!({"hash": "0x1234", "to": "0xdef"}))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn event_serializes_token_info_at_top_level() {
        let event = PendingNewTokenEvent {
            received_at_ms: 1,
            received_at: "t".to_owned(),
            source: "test:pending".to_owned(),
            launchpad: "test".to_owned(),
            event: "new_token".to_owned(),
            pending: true,
            tx_hash: "0x1234".to_owned(),
            info: NewTokenInfo {
                token: Some("0xtoken".to_owned()),
                name: Some("Test".to_owned()),
                extra: [("custom".to_owned(), json!("value"))]
                    .into_iter()
                    .collect(),
                ..Default::default()
            },
        };
        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(value["token"], "0xtoken");
        assert_eq!(value["name"], "Test");
        assert_eq!(value["launchpad"], "test");
        assert_eq!(value["custom"], "value");
        assert!(value.get("info").is_none());
    }
}
