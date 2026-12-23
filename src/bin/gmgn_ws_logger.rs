use std::{io::Write, path::PathBuf, time::Duration};

use anyhow::Result;
use clap::Parser;
use tokio::sync::{mpsc, watch};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use speedtrench::{
    core::{JsonlWriter, non_empty_or, optional_non_empty_str, wait_for_shutdown_signal},
    feeds::gmgn::{
        GMGN_DEFAULT_HTTP_BASE, GMGN_DEFAULT_LIMIT, GmgnApiMode, GmgnConfig, GmgnIdentity,
        GmgnTrenchesQuery, GmgnWsMessage, normalize_default_i64s, normalize_default_strings,
        run_gmgn_ws_stream,
    },
};

const LOG_PATH: &str = "logs/gmgn_ws.jsonl";

#[derive(Debug, Parser)]
#[command(
    name = "gmgn_ws_logger",
    about = "Subscribe to GMGN's trenches WebSocket (trs_ws / trenches_delta) and log newly listed tokens as JSONL"
)]
struct Cli {
    /// Chain to monitor: sol, bsc, robinhood (other chains need explicit filters)
    #[arg(long, env = "GMGN_CHAIN", default_value = "sol")]
    chain: String,

    /// Launchpad platform filter; repeat or comma-separate. Defaults depend on --chain.
    #[arg(
        long = "launchpad-platform",
        value_delimiter = ',',
        env = "GMGN_LAUNCHPAD_PLATFORMS"
    )]
    launchpad_platforms: Vec<String>,

    /// GMGN quote_address_type filter values (comma-separated). Defaults depend on --chain.
    #[arg(
        long = "quote-address-type",
        value_delimiter = ',',
        env = "GMGN_QUOTE_ADDRESS_TYPES"
    )]
    quote_address_types: Vec<i64>,

    /// Optional GMGN filter flags (comma-separated, e.g. notHR,HR,floatNotHR,floatHR)
    #[arg(long = "filter", value_delimiter = ',', env = "GMGN_FILTERS")]
    filters: Vec<String>,

    /// Maximum number of initial snapshot tokens requested for new_creation
    #[arg(long, env = "GMGN_LIMIT", default_value_t = GMGN_DEFAULT_LIMIT)]
    limit: u32,

    /// GMGN trenches_rank API version: auto tries v1 then v2 on Solana, v2 then v1 elsewhere
    #[arg(long, value_enum, env = "GMGN_API", default_value = "auto")]
    api: GmgnApiMode,

    /// Complete GMGN WebSocket URL (e.g. copied from browser DevTools)
    #[arg(long, env = "GMGN_WS_URL")]
    ws_url: Option<String>,

    /// GMGN HTTP origin used for the snapshot/filter lookup
    #[arg(long, env = "GMGN_HTTP_BASE", default_value = GMGN_DEFAULT_HTTP_BASE)]
    http_base: String,

    /// Path to append new-token JSONL records
    #[arg(long, env = "GMGN_LOG_PATH", default_value = LOG_PATH)]
    log_path: String,

    /// Disable writing records to --log-path (stdout is still written)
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
    fn effective_chain(&self) -> String {
        non_empty_or(&self.chain, "sol").trim().to_ascii_lowercase()
    }

    fn effective_log_path(&self) -> PathBuf {
        PathBuf::from(non_empty_or(&self.log_path, LOG_PATH))
    }

    fn effective_http_base(&self) -> String {
        non_empty_or(&self.http_base, GMGN_DEFAULT_HTTP_BASE)
            .trim_end_matches('/')
            .to_owned()
    }

    fn effective_ws_url(&self) -> Option<String> {
        optional_non_empty_str(self.ws_url.as_deref()).map(str::to_owned)
    }

    fn effective_proxy(&self) -> Option<String> {
        optional_non_empty_str(self.proxy.as_deref()).map(str::to_owned)
    }
}

fn build_config(cli: &Cli) -> GmgnConfig {
    let chain = cli.effective_chain();
    let query = GmgnTrenchesQuery {
        chain: chain.clone(),
        limit: cli.limit,
        launchpad_platforms: normalize_default_strings(
            &cli.launchpad_platforms,
            GmgnTrenchesQuery::chain_default_platforms(&chain),
        ),
        quote_address_types: normalize_default_i64s(
            &cli.quote_address_types,
            GmgnTrenchesQuery::chain_default_quote_address_types(&chain),
        ),
        filters: cli
            .filters
            .iter()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect(),
    };
    if !GmgnTrenchesQuery::has_chain_preset(&chain)
        && (query.launchpad_platforms.is_empty() || query.quote_address_types.is_empty())
    {
        warn!(
            chain = %chain,
            "no built-in GMGN filter preset for this chain; pass --launchpad-platform and --quote-address-type"
        );
    }
    GmgnConfig {
        source_name: format!("gmgn:{chain}"),
        ws_url: cli.effective_ws_url(),
        http_base: cli.effective_http_base(),
        identity: GmgnIdentity::from_env_or_random(),
        query,
        api_mode: cli.api,
        proxy_url: cli.effective_proxy(),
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
    let config = build_config(&cli);
    let log_path = cli.effective_log_path();
    let mut log_writer = if cli.no_log_file {
        None
    } else {
        Some(JsonlWriter::open_append(&log_path)?)
    };

    let (msg_tx, mut msg_rx) = mpsc::unbounded_channel::<GmgnWsMessage>();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let worker = tokio::spawn(run_gmgn_ws_stream(config, msg_tx, None, shutdown_rx));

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
                info!("received shutdown signal (SIGINT/SIGTERM); stopping GMGN WebSocket logger...");
                let _ = shutdown_tx.send(true);
                break;
            }
            _ = &mut sleep_fut => {
                info!("duration elapsed; stopping GMGN WebSocket logger...");
                let _ = shutdown_tx.send(true);
                break;
            }
            maybe_msg = msg_rx.recv() => {
                let Some(msg) = maybe_msg else {
                    break;
                };
                emit_entries(msg, log_writer.as_mut());
            }
        }
    }

    while let Ok(msg) = msg_rx.try_recv() {
        emit_entries(msg, log_writer.as_mut());
    }

    if let Ok(Ok(Err(err))) = tokio::time::timeout(Duration::from_secs(2), worker).await {
        warn!(error = %format!("{err:#}"), "GMGN WebSocket worker exited with error");
    }
    Ok(())
}

fn emit_entries(msg: GmgnWsMessage, mut log_writer: Option<&mut JsonlWriter>) {
    for entry in msg.log_entries() {
        if let Ok(line) = serde_json::to_string(&entry) {
            let stdout = std::io::stdout();
            let mut handle = stdout.lock();
            let _ = writeln!(handle, "{line}");
            let _ = handle.flush();

            if let Some(writer) = log_writer.as_deref_mut()
                && let Err(err) = writer.write_line(&line)
            {
                warn!(error = %err, "failed to append GMGN token record to JSONL log");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_handles_empty_optional_and_defaulted_values_cleanly() {
        let cli = Cli::try_parse_from([
            "gmgn_ws_logger",
            "--chain",
            "",
            "--http-base",
            "",
            "--ws-url",
            "",
            "--log-path",
            "",
            "--proxy",
            "",
        ])
        .expect("empty CLI/env strings should not fail clap parsing");

        assert_eq!(cli.effective_chain(), "sol");
        assert_eq!(cli.effective_http_base(), GMGN_DEFAULT_HTTP_BASE);
        assert_eq!(cli.effective_ws_url(), None);
        assert_eq!(cli.effective_log_path(), PathBuf::from(LOG_PATH));
        assert_eq!(cli.effective_proxy(), None);
    }

    #[test]
    fn normalizes_empty_filters_to_chain_defaults() {
        let sol_platforms = GmgnTrenchesQuery::chain_default_platforms("sol");
        let sol_quote_types = GmgnTrenchesQuery::chain_default_quote_address_types("sol");
        let default_platforms = normalize_default_strings(&[], sol_platforms);
        assert_eq!(
            default_platforms,
            vec!["Pump.fun".to_owned(), "pump_mayhem".to_owned()]
        );
        let default_quote_types = normalize_default_i64s(&[], sol_quote_types);
        assert_eq!(default_quote_types, sol_quote_types.to_vec());
        assert_eq!(
            normalize_default_strings(&["Pump.fun".to_owned(), "".to_owned()], &["Pump.fun"]),
            vec!["Pump.fun".to_owned()]
        );
    }
}
