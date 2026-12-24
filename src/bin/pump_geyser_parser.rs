use std::{
    io::Write,
    path::PathBuf,
    time::Duration,
};

use anyhow::Result;
use clap::Parser;
use tokio::{
    sync::{mpsc, watch},
    task::JoinSet,
};
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

use speedtrench::{
    core::{
        JsonlWriter, non_empty_or, optional_non_empty_path, optional_non_empty_str,
        proxy::mask_proxy_for_display,
        report::write_html_report,
        stats::{
            LatencyTracker, ObservationMeta, SourceTelemetryEvent, format_summary_markdown,
            write_summary_json,
        },
        wait_for_shutdown_signal,
    },
    sol::geyser::{
        CommitmentArg, DEFAULT_GEYSER_ENDPOINT, ObservedGeyserEvent, parse_commitment_or_default,
        resolve_geyser_endpoints, run_geyser_stream,
    },
};

const DEFAULT_LOG_PATH: &str = "logs/pump_geyser.jsonl";

#[derive(Debug, Parser)]
#[command(
    name = "pump_geyser_parser",
    about = "Listen to 1..N Yellowstone gRPC Geyser (https://), Solana RPC WS (wss://), or raw UDP Shreds (udp://) endpoints for Pump.fun create / create_v2 tokens"
)]
struct Cli {
    /// Single-endpoint fallback URL (supports https:// Yellowstone gRPC, wss:// Solana RPC logsSubscribe, or udp:// raw Shreds)
    #[arg(
        short,
        long,
        env = "GEYSER_ENDPOINT",
        default_value = DEFAULT_GEYSER_ENDPOINT
    )]
    endpoint: String,

    /// Single-endpoint fallback x-token header (optional)
    #[arg(short = 't', long, env = "GEYSER_X_TOKEN")]
    x_token: Option<String>,

    /// Repeatable endpoint spec: `name=https://host:443[|token]`, `name=wss://host[|token]`, or `name=udp://host:port`
    #[arg(long = "geyser", value_name = "NAME=URL[|TOKEN]")]
    geysers: Vec<String>,

    /// Repeatable raw Solana UDP shred listener spec: `name=udp://0.0.0.0:8001[?shred_version=N&multicast=IP]` or `name=0.0.0.0:8001`
    #[arg(long = "shred", value_name = "NAME=UDP_ADDR")]
    shreds: Vec<String>,

    /// Path to multi-endpoint JSON config file (array of endpoint objects)
    #[arg(long, env = "GEYSER_CONFIG")]
    config: Option<String>,

    /// Subscription commitment level (default: processed for lowest latency)
    #[arg(
        short,
        long,
        env = "GEYSER_COMMITMENT",
        default_value = "processed",
        value_parser = parse_commitment_or_default
    )]
    commitment: CommitmentArg,

    /// Optional HTTP CONNECT proxy URL (e.g. http://host:port)
    #[arg(long, env = "SPEEDTRENCH_PROXY")]
    proxy: Option<String>,

    /// Path to append JSONL Pump.fun events
    #[arg(long, env = "PUMP_GEYSER_LOG_PATH", default_value = DEFAULT_LOG_PATH)]
    log_path: String,

    /// Disable writing events to --log-path (still writes JSONL to stdout)
    #[arg(long, default_value_t = false)]
    no_log_file: bool,

    /// Optional run duration in seconds (omit to run until Ctrl+C)
    #[arg(long)]
    duration: Option<u64>,

    /// Optional path to write JSON comparison summary on exit
    #[arg(long)]
    summary_out: Option<PathBuf>,

    /// Optional path to write a self-contained HTML comparison report on exit
    #[arg(long)]
    html_out: Option<PathBuf>,
}

impl Cli {
    fn effective_endpoint(&self) -> &str {
        non_empty_or(&self.endpoint, DEFAULT_GEYSER_ENDPOINT)
    }

    fn effective_x_token(&self) -> Option<&str> {
        optional_non_empty_str(self.x_token.as_deref())
    }

    fn effective_config(&self) -> Option<PathBuf> {
        optional_non_empty_path(self.config.as_deref())
    }

    fn effective_proxy(&self) -> Option<String> {
        optional_non_empty_str(self.proxy.as_deref()).map(str::to_owned)
    }

    fn effective_log_path(&self) -> PathBuf {
        PathBuf::from(non_empty_or(&self.log_path, DEFAULT_LOG_PATH))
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
    let env_endpoints = std::env::var("GEYSER_ENDPOINTS").ok();
    let env_shreds = std::env::var("SHRED_UDP_ENDPOINTS").ok();
    let config_path = cli.effective_config();
    let proxy = cli.effective_proxy();
    let log_path = cli.effective_log_path();

    let endpoints = resolve_geyser_endpoints(
        config_path.as_deref(),
        &cli.geysers,
        &cli.shreds,
        env_endpoints.as_deref(),
        env_shreds.as_deref(),
        cli.effective_endpoint(),
        cli.effective_x_token(),
        cli.commitment,
    )?;

    let multi_source = endpoints.len() >= 2;
    let source_labels: Vec<String> = endpoints.iter().map(|ep| ep.source_label()).collect();

    let mut log_writer = if cli.no_log_file {
        None
    } else {
        Some(JsonlWriter::open_append(&log_path)?)
    };

    let mut tracker = LatencyTracker::new(source_labels.clone());
    tracker.set_proxy_display(proxy.as_deref().map(mask_proxy_for_display));
    for (ep, label) in endpoints.iter().zip(source_labels.iter()) {
        tracker.set_source_transport(label, ep.transport().as_str());
    }

    let (event_tx, mut event_rx) = mpsc::unbounded_channel::<ObservedGeyserEvent>();
    let (telemetry_tx, mut telemetry_rx) = mpsc::unbounded_channel::<SourceTelemetryEvent>();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    let mut workers = JoinSet::new();
    for (ep, label) in endpoints.into_iter().zip(source_labels.into_iter()) {
        let proxy = proxy.clone();
        let tx = event_tx.clone();
        let t_tx = Some(telemetry_tx.clone());
        let rx = shutdown_rx.clone();
        workers.spawn(async move {
            let name = label.clone();
            let res = run_geyser_stream(ep, proxy, label, multi_source, tx, t_tx, rx).await;
            (name, res)
        });
    }
    drop(event_tx);
    drop(telemetry_tx);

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

    let mut fatal_err: Option<anyhow::Error> = None;

    loop {
        tokio::select! {
            biased;
            _ = &mut shutdown_sig => {
                info!("received shutdown signal (SIGINT/SIGTERM); stopping streams...");
                let _ = shutdown_tx.send(true);
                break;
            }
            _ = &mut sleep_fut => {
                info!("duration elapsed; stopping streams...");
                let _ = shutdown_tx.send(true);
                break;
            }
            Some(join_res) = workers.join_next() => {
                match join_res {
                    Ok((src, Err(err))) => {
                        error!(source = %src, error = %format!("{err:#}"), "stream exited with fatal error");
                        if !multi_source || workers.is_empty() {
                            fatal_err = Some(err);
                            let _ = shutdown_tx.send(true);
                            break;
                        }
                    }
                    Ok((src, Ok(()))) => {
                        warn!(source = %src, "stream ended");
                        if workers.is_empty() {
                            break;
                        }
                    }
                    Err(join_err) => {
                        error!(error = %join_err, "worker panicked");
                        if workers.is_empty() {
                            break;
                        }
                    }
                }
            }
            Some(telem) = telemetry_rx.recv() => {
                tracker.apply_telemetry(telem);
            }
            maybe_ev = event_rx.recv() => {
                let Some(obs) = maybe_ev else {
                    break;
                };
                handle_event(obs, multi_source, &mut tracker, log_writer.as_mut());
            }
        }
    }

    while let Ok(telem) = telemetry_rx.try_recv() {
        tracker.apply_telemetry(telem);
    }
    while let Ok(obs) = event_rx.try_recv() {
        handle_event(obs, multi_source, &mut tracker, log_writer.as_mut());
    }

    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        while workers.join_next().await.is_some() {}
    })
    .await;

    let summary = tracker.summarize();

    if multi_source {
        eprint!("{}", format_summary_markdown(&summary));
    }

    if let Some(path) = cli.summary_out.as_deref() {
        write_summary_json(&summary, path)?;
        info!(path = %path.display(), "wrote JSON summary");
    }

    if let Some(path) = cli.html_out.as_deref() {
        write_html_report(&summary, path)?;
        info!(path = %path.display(), "wrote HTML report");
    }

    if let Some(err) = fatal_err {
        return Err(err);
    }

    Ok(())
}

fn handle_event(
    obs: ObservedGeyserEvent,
    multi_source: bool,
    tracker: &mut LatencyTracker,
    log_writer: Option<&mut JsonlWriter>,
) {
    if let Ok(line) = serde_json::to_string(&obs.event) {
        let stdout = std::io::stdout();
        let mut handle = stdout.lock();
        let _ = writeln!(handle, "{line}");
        let _ = handle.flush();

        if let Some(writer) = log_writer
            && let Err(err) = writer.write_line(&line)
        {
            warn!(error = %err, "failed to append event to JSONL log");
        }
    }

    let meta = ObservationMeta {
        slot: Some(obs.event.slot),
        signature: Some(obs.event.signature.clone()),
        instruction: Some(obs.event.coin.instruction.to_string()),
        name: Some(obs.event.coin.name.clone()),
        symbol: Some(obs.event.coin.symbol.clone()),
        okx_send_timestamp_ms: None,
        pre_exec: obs.event.pre_exec,
        launchpad: None,
    };

    if let Some(outcome) = tracker.record(
        &obs.source_name,
        &obs.event.coin.mint,
        obs.observed_instant,
        obs.wall_utc_ms,
        obs.event.observed_at.clone(),
        meta,
        true,
    ) && multi_source
        && !outcome.deltas_vs_existing.is_empty()
    {
        let parts: Vec<String> = outcome
            .deltas_vs_existing
            .iter()
            .map(|d| format!("{:+.1} ms vs {}", d.delta_ms, d.earlier_source))
            .collect();
        eprintln!(
            "[delta] {} ({}) {} -> {}",
            obs.event.coin.mint,
            obs.event.coin.symbol,
            obs.source_name,
            parts.join(", ")
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_handles_empty_optional_and_defaulted_values_cleanly() {
        let cli = Cli::try_parse_from([
            "pump_geyser_parser",
            "--endpoint",
            "",
            "--x-token",
            "",
            "--config",
            "",
            "--commitment",
            "",
            "--proxy",
            "",
            "--log-path",
            "",
        ])
        .expect("empty CLI/env strings should not fail clap parsing");

        assert_eq!(cli.effective_endpoint(), DEFAULT_GEYSER_ENDPOINT);
        assert_eq!(cli.effective_x_token(), None);
        assert_eq!(cli.effective_config(), None);
        assert_eq!(cli.commitment, CommitmentArg::Processed);
        assert_eq!(cli.effective_proxy(), None);
        assert_eq!(cli.effective_log_path(), PathBuf::from(DEFAULT_LOG_PATH));
    }
}
