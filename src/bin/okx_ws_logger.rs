use std::{
    io::Write,
    path::PathBuf,
    time::Duration,
};

use anyhow::{Context, Result};
use clap::Parser;
use tokio::sync::{mpsc, watch};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use speedtrench::{
    JsonlWriter,
    okx::{OKX_PRIVATE_WS_URL, OkxWsLogEntry, OkxWsMessage, run_okx_ws_stream},
};

const WS_URL: &str = OKX_PRIVATE_WS_URL;
const SUBSCRIPTION_JSON: &str = include_str!("../../okx_subscribe.json");
const LOG_PATH: &str = "logs/okx_ws.jsonl";

#[derive(Debug, Parser)]
#[command(
    name = "okx_ws_logger",
    about = "Subscribe to OKX WebSocket new-token channel and log raw frames to stdout + JSONL"
)]
struct Cli {
    /// OKX WebSocket URL
    #[arg(long, env = "OKX_WS_URL", default_value = WS_URL)]
    ws_url: String,

    /// Optional JSON file overriding the built-in okx_subscribe.json payload
    #[arg(long, env = "OKX_SUBSCRIBE_FILE")]
    subscribe_file: Option<PathBuf>,

    /// Path to append JSONL WebSocket frames
    #[arg(long, env = "OKX_LOG_PATH", default_value = LOG_PATH)]
    log_path: PathBuf,

    /// Disable writing frames to --log-path (still writes JSONL to stdout)
    #[arg(long, default_value_t = false)]
    no_log_file: bool,

    /// Optional HTTP CONNECT proxy URL (e.g. http://host:port)
    #[arg(long, env = "SPEEDTRENCH_PROXY")]
    proxy: Option<String>,

    /// Optional run duration in seconds (omit to run until Ctrl+C)
    #[arg(long)]
    duration: Option<u64>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let _ = dotenvy::dotenv();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .with_writer(std::io::stderr)
        .init();

    let cli = Cli::parse();

    let subscribe_json = match cli.subscribe_file.as_deref() {
        Some(path) => std::fs::read_to_string(path)
            .with_context(|| format!("failed to read subscribe file {}", path.display()))?,
        None => SUBSCRIPTION_JSON.to_owned(),
    };

    // Validate JSON syntax before opening the WebSocket connection.
    let _: serde_json::Value =
        serde_json::from_str(&subscribe_json).context("subscription payload is not valid JSON")?;

    let mut log_writer = if cli.no_log_file {
        None
    } else {
        Some(JsonlWriter::open_append(&cli.log_path)?)
    };

    let (msg_tx, mut msg_rx) = mpsc::unbounded_channel::<OkxWsMessage>();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let worker = tokio::spawn(run_okx_ws_stream(
        "okx:ws".to_owned(),
        cli.ws_url,
        subscribe_json,
        cli.proxy,
        msg_tx,
        None,
        shutdown_rx,
    ));

    let deadline = cli.duration.filter(|&d| d > 0).map(Duration::from_secs);
    let sleep_fut = async move {
        match deadline {
            Some(dur) => tokio::time::sleep(dur).await,
            None => std::future::pending::<()>().await,
        }
    };
    tokio::pin!(sleep_fut);

    loop {
        tokio::select! {
            biased;
            _ = tokio::signal::ctrl_c() => {
                info!("received Ctrl+C; stopping OKX WebSocket logger...");
                let _ = shutdown_tx.send(true);
                break;
            }
            _ = &mut sleep_fut => {
                info!("duration elapsed; stopping OKX WebSocket logger...");
                let _ = shutdown_tx.send(true);
                break;
            }
            maybe_msg = msg_rx.recv() => {
                let Some(msg) = maybe_msg else {
                    break;
                };
                emit_entry(msg, log_writer.as_mut());
            }
        }
    }

    while let Ok(msg) = msg_rx.try_recv() {
        emit_entry(msg, log_writer.as_mut());
    }

    let _ = tokio::time::timeout(Duration::from_secs(2), worker).await;
    Ok(())
}

fn emit_entry(msg: OkxWsMessage, log_writer: Option<&mut JsonlWriter>) {
    let entry = OkxWsLogEntry {
        received_at: msg.received_at,
        content: msg.content,
    };
    if let Ok(line) = serde_json::to_string(&entry) {
        let stdout = std::io::stdout();
        let mut handle = stdout.lock();
        let _ = writeln!(handle, "{line}");
        let _ = handle.flush();

        if let Some(writer) = log_writer
            && let Err(err) = writer.write_line(&line)
        {
            warn!(error = %err, "failed to append OKX WS frame to JSONL log");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscription_payload_targets_expected_channel() {
        let payload: serde_json::Value =
            serde_json::from_str(SUBSCRIPTION_JSON).expect("valid subscribe json");
        assert_eq!(payload["op"], "subscribe");
        assert_eq!(
            payload["args"][0]["channel"],
            "dex-market-meme-token-private"
        );
    }
}
