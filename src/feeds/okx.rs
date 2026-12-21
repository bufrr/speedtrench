use std::{
    collections::HashSet,
    time::{Duration, Instant},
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

use crate::core::{
    chain::Chain, init_crypto_provider, now_utc, proxy::connect_via_http_proxy,
    stats::SourceTelemetryEvent,
};

pub const OKX_PRIVATE_WS_URL: &str = "wss://wsdexpri.okx.com/ws/v5/iprivate";
pub const OKX_PUBLIC_WS_URL: &str = "wss://wsdexpri.okx.com/ws/v5/ipublic";
pub const DEFAULT_PING_INTERVAL_SECS: u64 = 25;
pub const SOLANA_CHAIN_ID: &str = "501";
pub const BSC_CHAIN_ID: &str = "56";

/// Build the OKX `ipublic` subscription payload (`dex-market-memepump-new-token`) for `chain`.
pub fn build_public_subscribe_json(chain: Chain) -> String {
    json!({
        "op": "subscribe",
        "args": [{
            "channel": "dex-market-memepump-new-token",
            "chainIndex": chain.okx_chain_id(),
        }]
    })
    .to_string()
}

/// Exact JSONL output record for `okx_ws_logger` and `speedtrench` (`logs/okx_ws.jsonl`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OkxWsLogEntry {
    pub received_at: String,
    pub content: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OkxMintHit {
    pub channel: Option<String>,
    pub mint: String,
    pub send_timestamp_ms: Option<i64>,
    pub symbol: Option<String>,
    pub name: Option<String>,
}

#[derive(Debug, Clone)]
pub struct OkxWsMessage {
    pub source_name: String,
    pub observed_instant: Instant,
    pub wall_utc_ms: i64,
    pub received_at: String,
    pub content: String,
    pub mint_hits: Vec<OkxMintHit>,
}

/// Extract Solana (`chainId` / `chainIndex` = `501`) new-token mints from an OKX WS JSON payload.
pub fn extract_solana_mints(raw_text: &str) -> Vec<OkxMintHit> {
    extract_mints_for_chain(raw_text, Chain::Sol)
}

/// Extract new-token hits for `chain` (Solana `501` or BSC `56`) from an OKX WS JSON payload.
///
/// Supports both:
/// - `dex-market-memepump-new-token` (`data[].ca` + `data[].sendTimestamp`)
/// - `dex-market-meme-token-private` (`tokenContractAddress` / `ca` / `tokenAddress`, flat or nested)
pub fn extract_mints_for_chain(raw_text: &str, chain: Chain) -> Vec<OkxMintHit> {
    let trimmed = raw_text.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("pong") {
        return Vec::new();
    }

    let Ok(root) = serde_json::from_str::<Value>(trimmed) else {
        return Vec::new();
    };
    let Some(obj) = root.as_object() else {
        return Vec::new();
    };

    let Some(data) = obj.get("data") else {
        return Vec::new();
    };

    let arg = obj.get("arg").and_then(Value::as_object);
    let channel = arg
        .and_then(|a| a.get("channel"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let arg_chain = arg.and_then(extract_chain_id);
    let root_send_ts = extract_send_timestamp_ms(obj);

    let mut out = Vec::new();
    let mut seen = HashSet::new();
    collect_mints_from_value(
        data,
        chain,
        channel.as_deref(),
        arg_chain.as_deref(),
        root_send_ts,
        &mut seen,
        &mut out,
    );
    out
}

fn collect_mints_from_value(
    val: &Value,
    target_chain: Chain,
    channel: Option<&str>,
    inherited_chain: Option<&str>,
    inherited_send_ts: Option<i64>,
    seen: &mut HashSet<String>,
    out: &mut Vec<OkxMintHit>,
) {
    match val {
        Value::Array(items) => {
            for item in items {
                collect_mints_from_value(
                    item,
                    target_chain,
                    channel,
                    inherited_chain,
                    inherited_send_ts,
                    seen,
                    out,
                );
            }
        }
        Value::Object(map) => {
            let local_chain = extract_chain_id(map);
            let effective_chain = local_chain.as_deref().or(inherited_chain);
            let effective_send_ts = extract_send_timestamp_ms(map).or(inherited_send_ts);

            if let Some(raw_addr) = extract_mint_address(map)
                && is_chain_allowed(effective_chain, target_chain)
                && let Some(mint) = target_chain.normalize_token_address(&raw_addr)
                && seen.insert(mint.clone())
            {
                let symbol =
                    extract_non_empty_str(map, &["symbol", "smbl", "tokenSymbol", "ticker"]);
                let name = extract_non_empty_str(map, &["name", "tokenName"]);
                out.push(OkxMintHit {
                    channel: channel.map(str::to_owned),
                    mint,
                    send_timestamp_ms: effective_send_ts,
                    symbol,
                    name,
                });
            }

            for nested_key in [
                "data",
                "list",
                "tokens",
                "tokenList",
                "newList",
                "newTokenList",
                "tokenRankingList",
                "items",
                "rows",
            ] {
                if let Some(nested) = map.get(nested_key) {
                    collect_mints_from_value(
                        nested,
                        target_chain,
                        channel,
                        effective_chain,
                        effective_send_ts,
                        seen,
                        out,
                    );
                }
            }
        }
        _ => {}
    }
}

fn extract_chain_id(map: &serde_json::Map<String, Value>) -> Option<String> {
    for key in ["chainIndex", "chainId", "chain"] {
        if let Some(v) = map.get(key) {
            if let Some(s) = v.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                return Some(s.to_owned());
            }
            if let Some(n) = v.as_u64() {
                return Some(n.to_string());
            }
            if let Some(n) = v.as_i64() {
                return Some(n.to_string());
            }
        }
    }
    None
}

fn is_chain_allowed(chain: Option<&str>, target: Chain) -> bool {
    match chain {
        Some(c) => c == target.okx_chain_id(),
        None => true,
    }
}

fn extract_mint_address(map: &serde_json::Map<String, Value>) -> Option<String> {
    extract_non_empty_str(map, &["tokenContractAddress", "ca", "tokenAddress", "mint"])
}

fn extract_non_empty_str(map: &serde_json::Map<String, Value>, keys: &[&str]) -> Option<String> {
    for key in keys {
        if let Some(s) = map
            .get(*key)
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(s.to_owned());
        }
    }
    None
}

fn extract_send_timestamp_ms(map: &serde_json::Map<String, Value>) -> Option<i64> {
    let v = map.get("sendTimestamp")?;
    let parsed = match v {
        Value::Number(n) => n.as_i64(),
        Value::String(s) => s.trim().parse::<i64>().ok(),
        _ => None,
    }?;
    if parsed >= 1_000_000_000_000 {
        return Some(parsed);
    }
    if parsed >= 1_000_000_000 {
        return Some(parsed * 1000);
    }
    None
}

/// Connect to an OKX WebSocket endpoint directly or via an HTTP CONNECT proxy.
pub async fn connect_okx_ws(
    ws_url: &str,
    proxy_url: Option<&str>,
) -> Result<WebSocketStream<MaybeTlsStream<TcpStream>>> {
    init_crypto_provider();

    let parsed = Url::parse(ws_url.trim()).context("invalid OKX WebSocket URL")?;
    if !matches!(parsed.scheme(), "ws" | "wss") {
        bail!(
            "unsupported WebSocket scheme '{}' (expected ws:// or wss://)",
            parsed.scheme()
        );
    }
    let host = parsed
        .host_str()
        .context("OKX WebSocket URL is missing host")?;
    let port = parsed
        .port_or_known_default()
        .unwrap_or(if parsed.scheme() == "wss" { 443 } else { 80 });

    let tcp = if let Some(proxy) = proxy_url.map(str::trim).filter(|s| !s.is_empty()) {
        connect_via_http_proxy(proxy, host, port)
            .await
            .context("failed to open HTTP CONNECT tunnel for OKX WebSocket")?
    } else {
        let stream = tokio::time::timeout(
            Duration::from_secs(15),
            TcpStream::connect((host, port)),
        )
        .await
        .context("OKX WebSocket TCP connect timed out")?
        .context("failed to establish TCP connection to OKX WebSocket")?;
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
    .context("OKX WebSocket TLS/upgrade handshake timed out")?
    .context("OKX WebSocket TLS/upgrade handshake failed")?;

    Ok(ws_stream)
}

/// Run an OKX WebSocket feed with 25s `"ping"` / `"pong"` heartbeat, RTT telemetry, and auto-reconnect.
pub async fn run_okx_ws_stream(
    source_name: String,
    chain: Chain,
    ws_url: String,
    subscribe_json: String,
    proxy_url: Option<String>,
    tx: mpsc::UnboundedSender<OkxWsMessage>,
    telemetry_tx: Option<mpsc::UnboundedSender<SourceTelemetryEvent>>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let mut backoff = Duration::from_millis(500);
    let max_backoff = Duration::from_secs(15);
    let transport = "okx-ws";

    loop {
        if *shutdown.borrow() {
            return Ok(());
        }

        emit_status(&telemetry_tx, &source_name, transport, "connecting");
        info!(
            source = %source_name,
            ws_url = %ws_url,
            via_proxy = proxy_url.is_some(),
            "connecting to OKX WebSocket..."
        );

        let ws_stream = tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown) => return Ok(()),
            res = connect_okx_ws(&ws_url, proxy_url.as_deref()) => {
                match res {
                    Ok(ws) => ws,
                    Err(err) => {
                        emit_status(&telemetry_tx, &source_name, transport, "reconnecting");
                        error!(
                            source = %source_name,
                            error = %format!("{err:#}"),
                            retry_in = ?backoff,
                            "OKX WebSocket connection failed; retrying"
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
        if let Err(err) = write.send(Message::Text(subscribe_json.clone().into())).await {
            emit_status(&telemetry_tx, &source_name, transport, "reconnecting");
            error!(
                source = %source_name,
                error = %err,
                retry_in = ?backoff,
                "failed to send OKX subscribe payload; retrying"
            );
            if sleep_or_shutdown(backoff, &mut shutdown).await {
                return Ok(());
            }
            backoff = (backoff * 2).min(max_backoff);
            continue;
        }

        emit_status(&telemetry_tx, &source_name, transport, "connected");
        info!(source = %source_name, "OKX WebSocket subscribed");

        // Probe RTT ~2s after subscribe and maintain the standard 25s OKX "ping" heartbeat.
        let mut ping_interval = tokio::time::interval_at(
            tokio::time::Instant::now() + Duration::from_secs(2),
            Duration::from_secs(DEFAULT_PING_INTERVAL_SECS),
        );
        let mut pending_ping_sent: Option<Instant> = None;

        loop {
            tokio::select! {
                biased;
                _ = wait_for_shutdown(&mut shutdown) => {
                    let _ = write.close().await;
                    return Ok(());
                }
                _ = ping_interval.tick() => {
                    let sent_at = Instant::now();
                    if let Err(err) = write.send(Message::Text("ping".into())).await {
                        warn!(
                            source = %source_name,
                            error = %err,
                            "failed to send OKX heartbeat ping; reconnecting"
                        );
                        break;
                    }
                    pending_ping_sent = Some(sent_at);
                    debug!(source = %source_name, "sent OKX heartbeat ping");
                }
                frame = read.next() => {
                    match frame {
                        Some(Ok(Message::Text(text))) => {
                            backoff = Duration::from_millis(500);
                            let raw = text.as_str();
                            if raw.trim().eq_ignore_ascii_case("pong") {
                                if let Some(sent_at) = pending_ping_sent.take() {
                                    let rtt_ms = sent_at.elapsed().as_secs_f64() * 1000.0;
                                    emit_rtt(&telemetry_tx, &source_name, rtt_ms);
                                    debug!(source = %source_name, rtt_ms = format!("{rtt_ms:.1}"), "received OKX heartbeat pong");
                                }
                                continue;
                            }
                            if raw.trim().eq_ignore_ascii_case("ping") {
                                if let Err(err) = write.send(Message::Text("pong".into())).await {
                                    warn!(
                                        source = %source_name,
                                        error = %err,
                                        "failed to reply to OKX server text ping; reconnecting"
                                    );
                                    break;
                                }
                                debug!(source = %source_name, "replied pong to OKX server text ping");
                            }
                            let observed_instant = Instant::now();
                            let (wall_utc_ms, received_at) = now_utc();
                            emit_raw_event(&telemetry_tx, &source_name);
                            let mint_hits = extract_mints_for_chain(raw, chain);
                            if tx.send(OkxWsMessage {
                                source_name: source_name.clone(),
                                observed_instant,
                                wall_utc_ms,
                                received_at,
                                content: raw.to_owned(),
                                mint_hits,
                            }).is_err() {
                                return Ok(());
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            if let Err(err) = write.send(Message::Pong(payload)).await {
                                warn!(
                                    source = %source_name,
                                    error = %err,
                                    "failed to reply to WS ping; reconnecting"
                                );
                                break;
                            }
                        }
                        Some(Ok(Message::Pong(_))) => {
                            debug!(source = %source_name, "received WS pong frame");
                        }
                        Some(Ok(Message::Close(frame))) => {
                            emit_status(&telemetry_tx, &source_name, transport, "reconnecting");
                            warn!(
                                source = %source_name,
                                close = ?frame,
                                retry_in = ?backoff,
                                "OKX WebSocket closed by remote; reconnecting"
                            );
                            break;
                        }
                        Some(Ok(_)) => {}
                        Some(Err(err)) => {
                            emit_status(&telemetry_tx, &source_name, transport, "reconnecting");
                            warn!(
                                source = %source_name,
                                error = %err,
                                retry_in = ?backoff,
                                "OKX WebSocket read error; reconnecting"
                            );
                            break;
                        }
                        None => {
                            emit_status(&telemetry_tx, &source_name, transport, "reconnecting");
                            warn!(
                                source = %source_name,
                                retry_in = ?backoff,
                                "OKX WebSocket stream ended; reconnecting"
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

    fn sample_mint(byte: u8) -> String {
        bs58::encode([byte; 32]).into_string()
    }

    #[test]
    fn extracts_mints_from_memepump_public_channel() {
        let m1 = sample_mint(11);
        let m2 = sample_mint(22);
        let msg = format!(
            r#"{{
                "arg": {{ "channel": "dex-market-memepump-new-token", "chainIndex": "501" }},
                "data": [
                    {{ "ca": "{m1}", "createTime": "1734157953000", "sendTimestamp": "1734157953123", "symbol": "ALPHA", "name": "Alpha Coin" }},
                    {{ "ca": "{m2}", "createTime": "1734157953000", "sendTimestamp": 1734157954000, "symbol": "BETA", "name": "Beta Coin" }},
                    {{ "ca": "{m1}", "sendTimestamp": "1734157953999" }}
                ]
            }}"#
        );

        let hits = extract_solana_mints(&msg);
        assert_eq!(hits.len(), 2);
        assert_eq!(
            hits[0].channel.as_deref(),
            Some("dex-market-memepump-new-token")
        );
        assert_eq!(hits[0].mint, m1);
        assert_eq!(hits[0].send_timestamp_ms, Some(1_734_157_953_123));
        assert_eq!(hits[0].symbol.as_deref(), Some("ALPHA"));
        assert_eq!(hits[0].name.as_deref(), Some("Alpha Coin"));

        assert_eq!(hits[1].mint, m2);
        assert_eq!(hits[1].send_timestamp_ms, Some(1_734_157_954_000));
    }

    #[test]
    fn extracts_mints_from_private_channel_and_filters_non_solana() {
        let m_sol_1 = sample_mint(33);
        let m_sol_2 = sample_mint(44);
        let m_sol_3 = sample_mint(55);
        let m_bsc = sample_mint(66);

        let msg = format!(
            r#"{{
                "arg": {{ "channel": "dex-market-meme-token-private" }},
                "data": [
                    {{
                        "chainId": "501",
                        "list": [
                            {{ "tokenContractAddress": "{m_sol_1}", "createTime": "1734157960000", "sendTimestamp": "1734157960500", "tokenSymbol": "PRIV1", "tokenName": "Private One" }},
                            {{ "tokenAddress": "{m_sol_2}", "createTime": "1734157961000" }}
                        ]
                    }},
                    {{ "chainIndex": "501", "ca": "{m_sol_3}", "symbol": "PRIV3" }},
                    {{ "chainId": "56", "tokenContractAddress": "{m_bsc}" }},
                    {{ "chainId": "501", "tokenContractAddress": "not-a-valid-solana-mint" }}
                ]
            }}"#
        );

        let hits = extract_solana_mints(&msg);
        assert_eq!(hits.len(), 3);
        assert_eq!(hits[0].mint, m_sol_1);
        assert_eq!(hits[0].send_timestamp_ms, Some(1_734_157_960_500));
        assert_eq!(hits[0].symbol.as_deref(), Some("PRIV1"));
        assert_eq!(hits[0].name.as_deref(), Some("Private One"));

        assert_eq!(hits[1].mint, m_sol_2);
        assert_eq!(hits[1].send_timestamp_ms, None);

        assert_eq!(hits[2].mint, m_sol_3);
    }

    #[test]
    fn ignores_control_messages_and_serializes_log_entry() {
        assert!(extract_solana_mints("pong").is_empty());
        assert!(
            extract_solana_mints(
                r#"{"event":"subscribe","arg":{"channel":"dex-market-meme-token-private"}}"#
            )
            .is_empty()
        );

        let entry = OkxWsLogEntry {
            received_at: "2026-12-14T06:32:33.123Z".to_owned(),
            content: r#"{"event":"subscribe"}"#.to_owned(),
        };
        assert_eq!(
            serde_json::to_string(&entry).unwrap(),
            r#"{"received_at":"2026-12-14T06:32:33.123Z","content":"{\"event\":\"subscribe\"}"}"#
        );
    }

    #[test]
    fn extracts_bsc_tokens_normalizes_evm_case_and_filters_solana() {
        let sol_mint = sample_mint(77);
        let msg = format!(
            r#"{{
                "arg": {{ "channel": "dex-market-memepump-new-token", "chainIndex": "56" }},
                "data": [
                    {{ "ca": "0x06C7aaB740eab3f24acbc1137977ce3ac21b7777", "chain": "56", "createTime": "1797323497000", "sendTimestamp": 1797323497820, "name": "吉羊羊", "smbl": "JYY" }},
                    {{ "ca": "{sol_mint}", "chain": "501", "createTime": "1797323498000", "sendTimestamp": 1797323498111, "smbl": "SOLONLY" }}
                ]
            }}"#
        );

        let hits = extract_mints_for_chain(&msg, Chain::Bsc);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].mint, "0x06c7aab740eab3f24acbc1137977ce3ac21b7777");
        assert_eq!(hits[0].send_timestamp_ms, Some(1_797_323_497_820));
        assert_eq!(hits[0].symbol.as_deref(), Some("JYY"));
        assert_eq!(hits[0].name.as_deref(), Some("吉羊羊"));

        let sub: Value = serde_json::from_str(&build_public_subscribe_json(Chain::Bsc)).unwrap();
        assert_eq!(sub["args"][0]["chainIndex"], "56");
    }
}
