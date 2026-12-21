use std::{path::PathBuf, sync::Arc};

use anyhow::Result;
use clap::Parser;
use tracing_subscriber::EnvFilter;

use speedtrench::{
    bsc::{
        pending::{DEFAULT_EVM_PENDING_WS_URL, DecoderRegistry, run_pending_logger},
        pending_decoders::build_decoders,
    },
    core::{non_empty_or, optional_non_empty_str},
};

const LOG_PATH: &str = "logs/evm_pending.jsonl";

#[derive(Debug, Parser)]
#[command(
    name = "evm_pending_logger",
    about = "Generic EVM pending tx listener with pluggable launchpad decoders; currently built-in: fourmeme"
)]
struct Cli {
    /// EVM WebSocket RPC URL supporting eth_subscribe(newPendingTransactions, true)
    #[arg(long, env = "EVM_PENDING_WS_URL", default_value = DEFAULT_EVM_PENDING_WS_URL)]
    ws_url: String,

    /// Launchpad decoder id; repeatable or comma-separated (built-in: fourmeme)
    #[arg(long, env = "EVM_PENDING_LAUNCHPADS", default_value = "fourmeme")]
    launchpad: Vec<String>,

    /// Path to append JSONL pending new_token records
    #[arg(long, env = "EVM_PENDING_LOG_PATH", default_value = LOG_PATH)]
    log_path: String,

    /// Disable writing records to --log-path (still writes JSONL to stdout)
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
        non_empty_or(&self.ws_url, DEFAULT_EVM_PENDING_WS_URL).to_owned()
    }

    fn effective_log_path(&self) -> PathBuf {
        PathBuf::from(non_empty_or(&self.log_path, LOG_PATH))
    }

    fn effective_proxy(&self) -> Option<String> {
        optional_non_empty_str(self.proxy.as_deref()).map(str::to_owned)
    }

    fn effective_launchpads(&self) -> Vec<String> {
        let values: Vec<String> = self
            .launchpad
            .iter()
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .map(str::to_owned)
            .collect();
        if values.is_empty() {
            vec!["fourmeme".to_owned()]
        } else {
            values
        }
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
    let decoders = build_decoders(&cli.effective_launchpads())?;
    let registry = Arc::new(DecoderRegistry::new(decoders));

    run_pending_logger(
        cli.effective_ws_url(),
        cli.effective_proxy(),
        cli.effective_log_path(),
        cli.no_log_file,
        cli.duration,
        registry,
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_handles_empty_optional_and_defaulted_values_cleanly() {
        let cli = Cli::try_parse_from([
            "evm_pending_logger",
            "--ws-url",
            "",
            "--log-path",
            "",
            "--proxy",
            "",
            "--launchpad",
            "",
        ])
        .expect("empty CLI/env strings should not fail clap parsing");

        assert_eq!(cli.effective_ws_url(), DEFAULT_EVM_PENDING_WS_URL);
        assert_eq!(cli.effective_log_path(), PathBuf::from(LOG_PATH));
        assert_eq!(cli.effective_proxy(), None);
        assert_eq!(cli.effective_launchpads(), vec!["fourmeme"]);
    }
}
