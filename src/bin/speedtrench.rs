use std::{path::PathBuf, time::Duration};

use anyhow::{Context, Result, bail};
use clap::{Parser, ValueEnum};
use tokio::{
    sync::{mpsc, watch},
    task::JoinSet,
};
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

use speedtrench::{
    JsonlWriter,
    geyser::{
        CommitmentArg, DEFAULT_GEYSER_ENDPOINT, ObservedGeyserEvent, parse_commitment_or_default,
        resolve_geyser_endpoints, run_geyser_stream,
    },
    gmgn::{
        GMGN_DEFAULT_HTTP_BASE, GMGN_DEFAULT_LIMIT, GmgnApiMode, GmgnConfig, GmgnEvent,
        GmgnIdentity, GmgnTrenchesQuery, GmgnWsMessage, normalize_default_i64s,
        normalize_default_strings, run_gmgn_ws_stream,
    },
    non_empty_or,
    okx::{OKX_PRIVATE_WS_URL, OKX_PUBLIC_WS_URL, OkxWsLogEntry, OkxWsMessage, run_okx_ws_stream},
    optional_non_empty_path, optional_non_empty_str,
    proxy::mask_proxy_for_display,
    report::write_html_report,
    stats::{
        LatencyTracker, ObservationMeta, SourceTelemetryEvent, format_summary_markdown,
        write_summary_json,
    },
    wait_for_shutdown_signal,
};

const OKX_PRIVATE_SUBSCRIBE_JSON: &str = include_str!("../../okx_subscribe.json");
const OKX_PUBLIC_SUBSCRIBE_JSON: &str = include_str!("../../okx_subscribe_public.json");
const DEFAULT_GEYSER_LOG_PATH: &str = "logs/pump_geyser.jsonl";
const DEFAULT_OKX_LOG_PATH: &str = "logs/okx_ws.jsonl";
const DEFAULT_GMGN_LOG_PATH: &str = "logs/gmgn_ws.jsonl";

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum OkxMode {
    Public,
    Private,
    Both,
    None,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum GmgnMode {
    None,
    Trenches,
}

#[derive(Debug, Parser)]
#[command(
    name = "speedtrench",
    about = "Unified single-clock benchmark comparing 1..N Yellowstone Geyser (https://) / Solana RPC WS (wss://) endpoints and OKX/GMGN WebSocket new-token feeds"
)]
struct Cli {
    /// Repeatable endpoint spec: `name=https://host:443[|token]` or `name=wss://host[|token]`
    #[arg(long = "geyser", value_name = "NAME=URL[|TOKEN]")]
    geysers: Vec<String>,

    /// Path to multi-endpoint JSON config file (array of endpoint objects)
    #[arg(long, env = "GEYSER_CONFIG")]
    config: Option<String>,

    /// Single-endpoint fallback URL (supports https:// Yellowstone gRPC or wss:// Solana RPC logsSubscribe)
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

    /// Subscription commitment level (default: processed)
    #[arg(
        short,
        long,
        env = "GEYSER_COMMITMENT",
        default_value = "processed",
        value_parser = parse_commitment_or_default
    )]
    commitment: CommitmentArg,

    /// OKX WebSocket channel mode
    #[arg(long, value_enum, default_value_t = OkxMode::Public)]
    okx_mode: OkxMode,

    /// Override OKX WebSocket URL (valid with --okx-mode public or private)
    #[arg(long)]
    okx_ws_url: Option<String>,

    /// Override OKX subscribe JSON payload file (valid with --okx-mode public or private)
    #[arg(long)]
    okx_subscribe_file: Option<String>,

    /// GMGN trenches WebSocket feed mode
    #[arg(long, value_enum, env = "GMGN_MODE", default_value = "none")]
    gmgn_mode: GmgnMode,

    /// Chain for the GMGN trenches feed: sol, bsc, robinhood (default: sol)
    #[arg(long, env = "GMGN_CHAIN", default_value = "sol")]
    gmgn_chain: String,

    /// GMGN launchpad platform filter; repeat or comma-separate. Defaults depend on --gmgn-chain.
    #[arg(
        long = "gmgn-launchpad-platform",
        value_delimiter = ',',
        env = "GMGN_LAUNCHPAD_PLATFORMS"
    )]
    gmgn_launchpad_platforms: Vec<String>,

    /// GMGN quote_address_type filter values (comma-separated). Defaults depend on --gmgn-chain.
    #[arg(
        long = "gmgn-quote-address-type",
        value_delimiter = ',',
        env = "GMGN_QUOTE_ADDRESS_TYPES"
    )]
    gmgn_quote_address_types: Vec<i64>,

    /// Optional GMGN filter flags (comma-separated)
    #[arg(long = "gmgn-filter", value_delimiter = ',', env = "GMGN_FILTERS")]
    gmgn_filters: Vec<String>,

    /// Maximum number of initial snapshot tokens requested for new_creation
    #[arg(long, env = "GMGN_LIMIT", default_value_t = GMGN_DEFAULT_LIMIT)]
    gmgn_limit: u32,

    /// GMGN trenches_rank API version: auto tries v2 then v1
    #[arg(long, value_enum, env = "GMGN_API", default_value = "auto")]
    gmgn_api: GmgnApiMode,

    /// Complete GMGN WebSocket URL (e.g. copied from browser DevTools)
    #[arg(long, env = "GMGN_WS_URL")]
    gmgn_ws_url: Option<String>,

    /// GMGN HTTP origin used for the snapshot/filter lookup
    #[arg(long, env = "GMGN_HTTP_BASE", default_value = GMGN_DEFAULT_HTTP_BASE)]
    gmgn_http_base: String,

    /// Path to append GMGN new-token JSONL records
    #[arg(long, env = "GMGN_LOG_PATH", default_value = DEFAULT_GMGN_LOG_PATH)]
    gmgn_log_path: String,

    /// Optional HTTP CONNECT proxy URL applied to both Geyser/RPC-WS and OKX WebSocket
    #[arg(long, env = "SPEEDTRENCH_PROXY")]
    proxy: Option<String>,

    /// Measurement duration in seconds (0 = run until Ctrl+C)
    #[arg(long, default_value_t = 60)]
    duration: u64,

    /// Post-duration grace drain in seconds to capture late arrivals for already-seen mints
    #[arg(long, default_value_t = 8)]
    grace: u64,

    /// Path to append Geyser JSONL events (exact pump_geyser_parser format)
    #[arg(long, default_value = DEFAULT_GEYSER_LOG_PATH)]
    geyser_log_path: String,

    /// Path to append OKX WS JSONL frames (exact okx_ws_logger format)
    #[arg(long, default_value = DEFAULT_OKX_LOG_PATH)]
    okx_log_path: String,

    /// Optional path to export JSON summary
    #[arg(long)]
    summary_out: Option<PathBuf>,

    /// Optional path to export self-contained HTML report
    #[arg(long)]
    html_out: Option<PathBuf>,

    /// Disable writing raw logs/pump_geyser.jsonl and logs/okx_ws.jsonl files
    #[arg(long, default_value_t = false)]
    no_log_files: bool,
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

    fn effective_okx_ws_url(&self) -> Option<String> {
        optional_non_empty_str(self.okx_ws_url.as_deref()).map(str::to_owned)
    }

    fn effective_okx_subscribe_file(&self) -> Option<PathBuf> {
        optional_non_empty_path(self.okx_subscribe_file.as_deref())
    }

    fn effective_gmgn_ws_url(&self) -> Option<String> {
        optional_non_empty_str(self.gmgn_ws_url.as_deref()).map(str::to_owned)
    }

    fn effective_gmgn_http_base(&self) -> String {
        non_empty_or(&self.gmgn_http_base, GMGN_DEFAULT_HTTP_BASE)
            .trim_end_matches('/')
            .to_owned()
    }

    fn effective_gmgn_log_path(&self) -> PathBuf {
        PathBuf::from(non_empty_or(&self.gmgn_log_path, DEFAULT_GMGN_LOG_PATH))
    }

    fn effective_geyser_log_path(&self) -> PathBuf {
        PathBuf::from(non_empty_or(&self.geyser_log_path, DEFAULT_GEYSER_LOG_PATH))
    }

    fn effective_okx_log_path(&self) -> PathBuf {
        PathBuf::from(non_empty_or(&self.okx_log_path, DEFAULT_OKX_LOG_PATH))
    }
}

enum UnifiedEvent {
    Geyser(ObservedGeyserEvent),
    Okx(OkxWsMessage),
    Gmgn(GmgnWsMessage),
}

struct OkxFeedSpec {
    source_name: String,
    ws_url: String,
    subscribe_json: String,
}

fn build_okx_feeds(cli: &Cli) -> Result<Vec<OkxFeedSpec>> {
    let okx_ws_url = cli.effective_okx_ws_url();
    let okx_sub_file = cli.effective_okx_subscribe_file();

    if cli.okx_mode == OkxMode::Both && (okx_ws_url.is_some() || okx_sub_file.is_some()) {
        bail!(
            "--okx-ws-url and --okx-subscribe-file cannot be used with --okx-mode both; choose --okx-mode public or private"
        );
    }

    let custom_sub = match okx_sub_file.as_deref() {
        Some(path) => Some(
            std::fs::read_to_string(path)
                .with_context(|| format!("failed to read OKX subscribe file {}", path.display()))?,
        ),
        None => None,
    };

    let feeds = match cli.okx_mode {
        OkxMode::None => Vec::new(),
        OkxMode::Public => vec![OkxFeedSpec {
            source_name: "okx:ipublic".to_owned(),
            ws_url: okx_ws_url.unwrap_or_else(|| OKX_PUBLIC_WS_URL.to_owned()),
            subscribe_json: custom_sub.unwrap_or_else(|| OKX_PUBLIC_SUBSCRIBE_JSON.to_owned()),
        }],
        OkxMode::Private => vec![OkxFeedSpec {
            source_name: "okx:iprivate".to_owned(),
            ws_url: okx_ws_url.unwrap_or_else(|| OKX_PRIVATE_WS_URL.to_owned()),
            subscribe_json: custom_sub.unwrap_or_else(|| OKX_PRIVATE_SUBSCRIBE_JSON.to_owned()),
        }],
        OkxMode::Both => vec![
            OkxFeedSpec {
                source_name: "okx:ipublic".to_owned(),
                ws_url: OKX_PUBLIC_WS_URL.to_owned(),
                subscribe_json: OKX_PUBLIC_SUBSCRIBE_JSON.to_owned(),
            },
            OkxFeedSpec {
                source_name: "okx:iprivate".to_owned(),
                ws_url: OKX_PRIVATE_WS_URL.to_owned(),
                subscribe_json: OKX_PRIVATE_SUBSCRIBE_JSON.to_owned(),
            },
        ],
    };

    for feed in &feeds {
        let _: serde_json::Value =
            serde_json::from_str(&feed.subscribe_json).with_context(|| {
                format!(
                    "invalid OKX subscription JSON payload for '{}'",
                    feed.source_name
                )
            })?;
    }

    Ok(feeds)
}

fn build_gmgn_config(cli: &Cli) -> Result<Option<GmgnConfig>> {
    if cli.gmgn_mode == GmgnMode::None {
        return Ok(None);
    }
    let chain = non_empty_or(&cli.gmgn_chain, "sol")
        .trim()
        .to_ascii_lowercase();
    let query = GmgnTrenchesQuery {
        chain: chain.clone(),
        limit: cli.gmgn_limit,
        launchpad_platforms: normalize_default_strings(
            &cli.gmgn_launchpad_platforms,
            GmgnTrenchesQuery::chain_default_platforms(&chain),
        ),
        quote_address_types: normalize_default_i64s(
            &cli.gmgn_quote_address_types,
            GmgnTrenchesQuery::chain_default_quote_address_types(&chain),
        ),
        filters: cli
            .gmgn_filters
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
            "no built-in GMGN filter preset for this chain; pass --gmgn-launchpad-platform and --gmgn-quote-address-type"
        );
    }
    Ok(Some(GmgnConfig {
        source_name: format!("gmgn:{chain}"),
        ws_url: cli.effective_gmgn_ws_url(),
        http_base: cli.effective_gmgn_http_base(),
        identity: GmgnIdentity::from_env_or_random(),
        query,
        api_mode: cli.gmgn_api,
        proxy_url: cli.effective_proxy(),
    }))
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
    let config_path = cli.effective_config();
    let proxy = cli.effective_proxy();
    let geyser_log_path = cli.effective_geyser_log_path();
    let okx_log_path = cli.effective_okx_log_path();
    let gmgn_log_path = cli.effective_gmgn_log_path();

    let endpoints = resolve_geyser_endpoints(
        config_path.as_deref(),
        &cli.geysers,
        env_endpoints.as_deref(),
        cli.effective_endpoint(),
        cli.effective_x_token(),
        cli.commitment,
    )?;
    let okx_feeds = build_okx_feeds(&cli)?;
    let gmgn_config = build_gmgn_config(&cli)?;

    let multi_geyser = endpoints.len() >= 2;
    let mut initial_sources: Vec<String> = endpoints
        .iter()
        .map(|ep| format!("geyser:{}", ep.name))
        .collect();
    for feed in &okx_feeds {
        initial_sources.push(feed.source_name.clone());
    }
    if let Some(config) = &gmgn_config {
        initial_sources.push(config.source_name.clone());
    }

    let mut geyser_writer = if cli.no_log_files {
        None
    } else {
        Some(JsonlWriter::open_append(&geyser_log_path)?)
    };
    let mut okx_writer = if cli.no_log_files || okx_feeds.is_empty() {
        None
    } else {
        Some(JsonlWriter::open_append(&okx_log_path)?)
    };
    let mut gmgn_writer = if cli.no_log_files || gmgn_config.is_none() {
        None
    } else {
        Some(JsonlWriter::open_append(&gmgn_log_path)?)
    };

    let mut tracker = LatencyTracker::new(initial_sources.clone());
    tracker.set_proxy_display(proxy.as_deref().map(mask_proxy_for_display));
    for ep in &endpoints {
        tracker.set_source_transport(&format!("geyser:{}", ep.name), ep.transport().as_str());
    }
    for feed in &okx_feeds {
        tracker.set_source_transport(&feed.source_name, "okx-ws");
    }
    if let Some(config) = &gmgn_config {
        tracker.set_source_transport(&config.source_name, "gmgn-ws");
    }

    let (unified_tx, mut unified_rx) = mpsc::unbounded_channel::<UnifiedEvent>();
    let (telemetry_tx, mut telemetry_rx) = mpsc::unbounded_channel::<SourceTelemetryEvent>();
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    info!(
        sources = ?initial_sources,
        duration_secs = cli.duration,
        grace_secs = cli.grace,
        via_proxy = proxy.is_some(),
        "starting speedtrench single-clock benchmark"
    );

    let mut workers = JoinSet::new();

    for ep in endpoints {
        let label = format!("geyser:{}", ep.name);
        let proxy = proxy.clone();
        let rx = shutdown_rx.clone();
        let t_tx = Some(telemetry_tx.clone());
        let (g_tx, mut g_rx) = mpsc::unbounded_channel::<ObservedGeyserEvent>();
        let forward_tx = unified_tx.clone();
        tokio::spawn(async move {
            while let Some(ev) = g_rx.recv().await {
                if forward_tx.send(UnifiedEvent::Geyser(ev)).is_err() {
                    break;
                }
            }
        });
        workers.spawn(async move {
            let name = label.clone();
            let res = run_geyser_stream(ep, proxy, label, multi_geyser, g_tx, t_tx, rx).await;
            (name, res)
        });
    }

    for feed in okx_feeds {
        let label = feed.source_name.clone();
        let proxy = proxy.clone();
        let rx = shutdown_rx.clone();
        let t_tx = Some(telemetry_tx.clone());
        let (o_tx, mut o_rx) = mpsc::unbounded_channel::<OkxWsMessage>();
        let forward_tx = unified_tx.clone();
        tokio::spawn(async move {
            while let Some(msg) = o_rx.recv().await {
                if forward_tx.send(UnifiedEvent::Okx(msg)).is_err() {
                    break;
                }
            }
        });
        workers.spawn(async move {
            let name = label.clone();
            let res = run_okx_ws_stream(
                feed.source_name,
                feed.ws_url,
                feed.subscribe_json,
                proxy,
                o_tx,
                t_tx,
                rx,
            )
            .await;
            (name, res)
        });
    }
    if let Some(config) = gmgn_config {
        let label = config.source_name.clone();
        let rx = shutdown_rx.clone();
        let t_tx = Some(telemetry_tx.clone());
        let (g_tx, mut g_rx) = mpsc::unbounded_channel::<GmgnWsMessage>();
        let forward_tx = unified_tx.clone();
        tokio::spawn(async move {
            while let Some(msg) = g_rx.recv().await {
                if forward_tx.send(UnifiedEvent::Gmgn(msg)).is_err() {
                    break;
                }
            }
        });
        workers.spawn(async move {
            let name = label.clone();
            let res = run_gmgn_ws_stream(config, g_tx, t_tx, rx).await;
            (name, res)
        });
    }
    drop(unified_tx);
    drop(telemetry_tx);

    let mut allow_new_mints = true;
    let mut in_grace = false;
    let mut phase_deadline: Option<tokio::time::Instant> = if cli.duration > 0 {
        Some(tokio::time::Instant::now() + Duration::from_secs(cli.duration))
    } else {
        None
    };

    let shutdown_sig = wait_for_shutdown_signal();
    tokio::pin!(shutdown_sig);

    loop {
        let timer_fut = async {
            match phase_deadline {
                Some(dl) => tokio::time::sleep_until(dl).await,
                None => std::future::pending::<()>().await,
            }
        };

        tokio::select! {
            biased;
            _ = &mut shutdown_sig => {
                info!("received shutdown signal (SIGINT/SIGTERM); finalizing report...");
                let _ = shutdown_tx.send(true);
                break;
            }
            _ = timer_fut => {
                if !in_grace && cli.grace > 0 {
                    in_grace = true;
                    allow_new_mints = false;
                    info!(
                        grace_secs = cli.grace,
                        unique_mints = tracker.unique_mints(),
                        "measurement window ended; draining late arrivals for already-seen mints"
                    );
                    phase_deadline = Some(tokio::time::Instant::now() + Duration::from_secs(cli.grace));
                } else {
                    info!("benchmark window complete; finalizing report...");
                    let _ = shutdown_tx.send(true);
                    break;
                }
            }
            Some(join_res) = workers.join_next() => {
                match join_res {
                    Ok((src, Err(err))) => {
                        error!(source = %src, error = %format!("{err:#}"), "feed worker exited with error");
                        if workers.is_empty() {
                            break;
                        }
                    }
                    Ok((src, Ok(()))) => {
                        warn!(source = %src, "feed worker exited");
                        if workers.is_empty() {
                            break;
                        }
                    }
                    Err(join_err) => {
                        error!(error = %join_err, "feed worker panicked");
                        if workers.is_empty() {
                            break;
                        }
                    }
                }
            }
            Some(telem) = telemetry_rx.recv() => {
                tracker.apply_telemetry(telem);
            }
            maybe_ev = unified_rx.recv() => {
                let Some(ev) = maybe_ev else {
                    break;
                };
                process_event(
                    ev,
                    allow_new_mints,
                    &mut tracker,
                    geyser_writer.as_mut(),
                    okx_writer.as_mut(),
                    gmgn_writer.as_mut(),
                );
            }
        }
    }

    while let Ok(telem) = telemetry_rx.try_recv() {
        tracker.apply_telemetry(telem);
    }
    while let Ok(ev) = unified_rx.try_recv() {
        process_event(
            ev,
            allow_new_mints,
            &mut tracker,
            geyser_writer.as_mut(),
            okx_writer.as_mut(),
            gmgn_writer.as_mut(),
        );
    }

    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        while workers.join_next().await.is_some() {}
    })
    .await;

    let summary = tracker.summarize();
    print!("{}", format_summary_markdown(&summary));

    if let Some(path) = cli.summary_out.as_deref() {
        write_summary_json(&summary, path)?;
        info!(path = %path.display(), "wrote JSON summary");
    }

    if let Some(path) = cli.html_out.as_deref() {
        write_html_report(&summary, path)?;
        info!(path = %path.display(), "wrote HTML report");
    }

    Ok(())
}

fn process_event(
    ev: UnifiedEvent,
    allow_new_mints: bool,
    tracker: &mut LatencyTracker,
    geyser_writer: Option<&mut JsonlWriter>,
    okx_writer: Option<&mut JsonlWriter>,
    mut gmgn_writer: Option<&mut JsonlWriter>,
) {
    match ev {
        UnifiedEvent::Geyser(obs) => {
            if let Some(writer) = geyser_writer
                && let Ok(line) = serde_json::to_string(&obs.event)
                && let Err(err) = writer.write_line(&line)
            {
                warn!(error = %err, "failed to append Geyser JSONL log");
            }

            let meta = ObservationMeta {
                slot: Some(obs.event.slot),
                signature: Some(obs.event.signature.clone()),
                instruction: Some(obs.event.coin.instruction.to_string()),
                name: Some(obs.event.coin.name.clone()),
                symbol: Some(obs.event.coin.symbol.clone()),
                okx_create_time_ms: None,
            };

            if let Some(outcome) = tracker.record(
                &obs.source_name,
                &obs.event.coin.mint,
                obs.observed_instant,
                obs.wall_utc_ms,
                obs.event.observed_at.clone(),
                meta,
                allow_new_mints,
            ) {
                if outcome.is_first_overall {
                    info!(
                        source = %obs.source_name,
                        mint = %obs.event.coin.mint,
                        symbol = %obs.event.coin.symbol,
                        ix = %obs.event.coin.instruction,
                        slot = obs.event.slot,
                        "first seen"
                    );
                } else {
                    let deltas: Vec<String> = outcome
                        .deltas_vs_existing
                        .iter()
                        .map(|d| format!("{:+.1} ms vs {}", d.delta_ms, d.earlier_source))
                        .collect();
                    info!(
                        source = %obs.source_name,
                        mint = %obs.event.coin.mint,
                        symbol = %obs.event.coin.symbol,
                        deltas = %deltas.join(", "),
                        "matched arrival"
                    );
                }
            }
        }
        UnifiedEvent::Okx(msg) => {
            if let Some(writer) = okx_writer {
                let entry = OkxWsLogEntry {
                    received_at: msg.received_at.clone(),
                    content: msg.content.clone(),
                };
                if let Ok(line) = serde_json::to_string(&entry)
                    && let Err(err) = writer.write_line(&line)
                {
                    warn!(error = %err, "failed to append OKX JSONL log");
                }
            }

            for hit in msg.mint_hits {
                let meta = ObservationMeta {
                    slot: None,
                    signature: None,
                    instruction: None,
                    name: hit.name.clone(),
                    symbol: hit.symbol.clone(),
                    okx_create_time_ms: hit.create_time_ms,
                };
                if let Some(outcome) = tracker.record(
                    &msg.source_name,
                    &hit.mint,
                    msg.observed_instant,
                    msg.wall_utc_ms,
                    msg.received_at.clone(),
                    meta,
                    allow_new_mints,
                ) {
                    if outcome.is_first_overall {
                        info!(
                            source = %msg.source_name,
                            mint = %hit.mint,
                            symbol = ?hit.symbol,
                            "first seen"
                        );
                    } else {
                        let deltas: Vec<String> = outcome
                            .deltas_vs_existing
                            .iter()
                            .map(|d| format!("{:+.1} ms vs {}", d.delta_ms, d.earlier_source))
                            .collect();
                        info!(
                            source = %msg.source_name,
                            mint = %hit.mint,
                            deltas = %deltas.join(", "),
                            "matched arrival"
                        );
                    }
                }
            }
        }
        UnifiedEvent::Gmgn(msg) => {
            let is_new_token = msg.event == GmgnEvent::NewToken;
            let entries = msg.log_entries();
            for entry in entries {
                if let Some(writer) = gmgn_writer.as_deref_mut()
                    && let Ok(line) = serde_json::to_string(&entry)
                    && let Err(err) = writer.write_line(&line)
                {
                    warn!(error = %err, "failed to append GMGN token JSONL log");
                }

                if !is_new_token {
                    continue;
                }

                let meta = ObservationMeta {
                    slot: None,
                    signature: None,
                    instruction: None,
                    name: entry.token.name.clone(),
                    symbol: entry.token.symbol.clone(),
                    okx_create_time_ms: None,
                };
                if let Some(outcome) = tracker.record(
                    &entry.source,
                    &entry.token.mint,
                    msg.observed_instant,
                    msg.wall_utc_ms,
                    entry.received_at.clone(),
                    meta,
                    allow_new_mints,
                ) {
                    if outcome.is_first_overall {
                        info!(
                            source = %entry.source,
                            mint = %entry.token.mint,
                            symbol = ?entry.token.symbol,
                            "first seen"
                        );
                    } else {
                        let deltas: Vec<String> = outcome
                            .deltas_vs_existing
                            .iter()
                            .map(|d| format!("{:+.1} ms vs {}", d.delta_ms, d.earlier_source))
                            .collect();
                        info!(
                            source = %entry.source,
                            mint = %entry.token.mint,
                            symbol = ?entry.token.symbol,
                            deltas = %deltas.join(", "),
                            "matched arrival"
                        );
                    }
                }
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
            "speedtrench",
            "--config",
            "",
            "--endpoint",
            "",
            "--x-token",
            "",
            "--commitment",
            "",
            "--okx-ws-url",
            "",
            "--okx-subscribe-file",
            "",
            "--proxy",
            "",
            "--geyser-log-path",
            "",
            "--okx-log-path",
            "",
        ])
        .expect("empty CLI/env strings should not fail clap parsing");

        assert_eq!(cli.effective_config(), None);
        assert_eq!(cli.effective_endpoint(), DEFAULT_GEYSER_ENDPOINT);
        assert_eq!(cli.effective_x_token(), None);
        assert_eq!(cli.commitment, CommitmentArg::Processed);
        assert_eq!(cli.effective_okx_ws_url(), None);
        assert_eq!(cli.effective_okx_subscribe_file(), None);
        assert_eq!(cli.effective_proxy(), None);
        assert_eq!(
            cli.effective_geyser_log_path(),
            PathBuf::from(DEFAULT_GEYSER_LOG_PATH)
        );
        assert_eq!(
            cli.effective_okx_log_path(),
            PathBuf::from(DEFAULT_OKX_LOG_PATH)
        );
    }
}
