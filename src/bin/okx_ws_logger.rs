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
    core::{
        JsonlWriter,
        chain::{Chain, parse_chain_or_default},
        non_empty_or, optional_non_empty_path, optional_non_empty_str, wait_for_shutdown_signal,
    },
    feeds::okx::{
        OKX_PRIVATE_WS_URL, OKX_PUBLIC_WS_URL, OkxWsLogEntry, OkxWsMessage,
        build_public_subscribe_json, run_okx_ws_stream,
    },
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
    /// Target chain for token extraction (sol or bsc, default: sol)
    #[arg(
        long,
        env = "SPEEDTRENCH_CHAIN",
        default_value = "sol",
        value_parser = parse_chain_or_default
    )]
    chain: Chain,

    /// OKX WebSocket URL (defaults to iprivate for sol, ipublic for bsc)
    #[arg(long, env = "OKX_WS_URL")]
    ws_url: Option<String>,

    /// Optional JSON file overriding the built-in okx_subscribe.json payload
    #[arg(long, env = "OKX_SUBSCRIBE_FILE")]
    subscribe_file: Option<String>,

    /// Path to append JSONL WebSocket frames
    #[arg(long, env = "OKX_LOG_PATH", default_value = LOG_PATH)]
    log_path: String,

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

impl Cli {
    fn effective_ws_url(&self) -> String {
        optional_non_empty_str(self.ws_url.as_deref())
            .unwrap_or(match self.chain {
                Chain::Sol => WS_URL,
                Chain::Bsc => OKX_PUBLIC_WS_URL,
            })
            .to_owned()
    }

    fn default_subscribe_json(&self) -> String {
        match self.chain {
            Chain::Sol => SUBSCRIPTION_JSON.to_owned(),
            Chain::Bsc => build_public_subscribe_json(Chain::Bsc),
        }
    }

    fn effective_subscribe_file(&self) -> Option<PathBuf> {
        optional_non_empty_path(self.subscribe_file.as_deref())
    }

    fn effective_log_path(&self) -> PathBuf {
        PathBuf::from(non_empty_or(&self.log_path, LOG_PATH))
    }

    fn effective_proxy(&self) -> Option<String> {
        optional_non_empty_str(self.proxy.as_deref()).map(str::to_owned)
    }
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
    let subscribe_file = cli.effective_subscribe_file();
    let log_path = cli.effective_log_path();
    let ws_url = cli.effective_ws_url();
    let proxy = cli.effective_proxy();

    let subscribe_json = match subscribe_file.as_deref() {
        Some(path) => std::fs::read_to_string(path)
            .with_context(|| format!("failed to read subscribe file {}", path.display()))?,
        None => cli.default_subscribe_json(),
    };

    // Validate JSON syntax before opening the WebSocket connection.
    let _: serde_json::Value =
        serde_json::from_str(&subscribe_json).context("subscription payload is not valid JSON")?;

    let mut log_writer = if cli.no_log_file {
        None
    } else {
        Some(JsonlWriter::open_append(&log_path)?)
    };

    let (msg_tx, mut msg_rx) = mpsc::unbounded_channel::<OkxWsMessage>();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let worker = tokio::spawn(run_okx_ws_stream(
        "okx:ws".to_owned(),
        cli.chain,
        ws_url,
        subscribe_json,
        proxy,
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

    let shutdown_sig = wait_for_shutdown_signal();
    tokio::pin!(shutdown_sig);

    loop {
        tokio::select! {
            biased;
            _ = &mut shutdown_sig => {
                info!("received shutdown signal (SIGINT/SIGTERM); stopping OKX WebSocket logger...");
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

    #[test]
    fn cli_handles_empty_optional_and_defaulted_values_cleanly() {
        let cli = Cli::try_parse_from([
            "okx_ws_logger",
            "--ws-url",
            "",
            "--subscribe-file",
            "",
            "--log-path",
            "",
            "--proxy",
            "",
        ])
        .expect("empty CLI/env strings should not fail clap parsing");

        assert_eq!(cli.effective_ws_url(), WS_URL);
        assert_eq!(cli.effective_subscribe_file(), None);
        assert_eq!(cli.effective_log_path(), PathBuf::from(LOG_PATH));
        assert_eq!(cli.effective_proxy(), None);
    }

    #[test]
    fn cli_defaults_to_public_bsc_channel_when_chain_is_bsc() {
        let cli = Cli::try_parse_from(["okx_ws_logger", "--chain", "bsc"])
            .expect("bsc chain flag should parse");
        assert_eq!(cli.chain, Chain::Bsc);
        assert_eq!(cli.effective_ws_url(), OKX_PUBLIC_WS_URL);
        let sub: serde_json::Value =
            serde_json::from_str(&cli.default_subscribe_json()).expect("valid bsc subscribe json");
        assert_eq!(sub["args"][0]["chainIndex"], "56");
    }
}
