use std::{path::PathBuf, time::Duration};

use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand, ValueEnum};
use tokio::{
    sync::{mpsc, watch},
    task::JoinSet,
};
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

use speedtrench::{
    bsc::rpc_ws::{
        BSC_RPC_WS_TRANSPORT, BscLaunchpad, DEFAULT_BSC_RPC_WS_ENDPOINT, ObservedBscEvent,
        resolve_bsc_rpc_endpoints, run_bsc_rpc_ws_stream,
    },
    core::{
        JsonlWriter,
        chain::Chain,
        non_empty_or, optional_non_empty_path, optional_non_empty_str,
        proxy::mask_proxy_for_display,
        report::write_html_report,
        stats::{
            LatencyTracker, ObservationMeta, SourceTelemetryEvent, format_summary_markdown,
            write_summary_json,
        },
        wait_for_shutdown_signal,
    },
    feeds::{
        gmgn::{
            GMGN_DEFAULT_HTTP_BASE, GMGN_DEFAULT_LIMIT, GmgnApiMode, GmgnConfig, GmgnEvent,
            GmgnIdentity, GmgnTrenchesQuery, GmgnWsMessage, normalize_default_i64s,
            normalize_default_strings, run_gmgn_ws_stream,
        },
        okx::{
            OKX_PRIVATE_WS_URL, OKX_PUBLIC_WS_URL, OkxWsLogEntry, OkxWsMessage,
            build_public_subscribe_json, run_okx_ws_stream,
        },
    },
    sol::{
        geyser::{
            CommitmentArg, DEFAULT_GEYSER_ENDPOINT, ObservedGeyserEvent,
            parse_commitment_or_default, resolve_geyser_endpoints, run_geyser_stream,
        },
        pump::PUMP_LAUNCHPAD,
        shred_compare::{
            ShredCompareConfig, format_shred_compare_markdown, resolve_shred_compare_sources,
            run_shred_compare, write_shred_compare_html, write_shred_compare_json,
        },
    },
};

const OKX_PRIVATE_SUBSCRIBE_JSON: &str = include_str!("../../okx_subscribe.json");
const DEFAULT_GEYSER_LOG_PATH: &str = "logs/pump_geyser.jsonl";
const DEFAULT_BSC_LOG_PATH: &str = "logs/bsc_rpc.jsonl";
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
    about = "Unified single-clock new-token & raw UDP shred latency benchmark (`sol` / `bsc` / `shred`)"
)]
struct Cli {
    #[command(subcommand)]
    command: ChainCommand,
}

#[derive(Debug, Subcommand)]
enum ChainCommand {
    /// Benchmark Solana Pump.fun feeds (Yellowstone gRPC / Solana RPC WS / raw UDP Shreds vs OKX / GMGN WS)
    Sol(SolArgs),
    /// Benchmark BSC new-token feeds (BSC RPC WS Four.meme & Flap vs OKX / GMGN WS)
    Bsc(BscArgs),
    /// Compare raw Solana UDP Shred arrival speed & first-seen latency across 2+ local UDP ports
    Shred(ShredCompareArgs),
}

#[derive(Debug, Args)]
struct SolArgs {
    /// Repeatable Solana endpoint spec: `name=https://host:443[|token]`, `name=wss://host[|token]`, or `name=udp://host:port`
    #[arg(long = "geyser", value_name = "NAME=URL[|TOKEN]")]
    geysers: Vec<String>,

    /// Repeatable raw Solana UDP shred listener spec: `name=udp://0.0.0.0:8001[?shred_version=N&multicast=IP]` or `name=0.0.0.0:8001`
    #[arg(long = "shred", value_name = "NAME=UDP_ADDR")]
    shreds: Vec<String>,

    /// Path to multi-endpoint Solana JSON config file (array of endpoint objects)
    #[arg(long, env = "GEYSER_CONFIG")]
    config: Option<String>,

    /// Single-endpoint Solana fallback URL (supports https:// Yellowstone gRPC or wss:// Solana RPC logsSubscribe)
    #[arg(
        short,
        long,
        env = "GEYSER_ENDPOINT",
        default_value = DEFAULT_GEYSER_ENDPOINT
    )]
    endpoint: String,

    /// Single-endpoint Solana fallback x-token header (optional)
    #[arg(short = 't', long, env = "GEYSER_X_TOKEN")]
    x_token: Option<String>,

    /// Solana subscription commitment level (default: processed)
    #[arg(
        short,
        long,
        env = "GEYSER_COMMITMENT",
        default_value = "processed",
        value_parser = parse_commitment_or_default
    )]
    commitment: CommitmentArg,

    /// Path to append Solana Geyser/RPC-WS JSONL events (exact pump_geyser_parser format)
    #[arg(long, default_value = DEFAULT_GEYSER_LOG_PATH)]
    geyser_log_path: String,

    #[command(flatten)]
    common: CommonArgs,
}

#[derive(Debug, Args)]
struct BscArgs {
    /// Repeatable BSC RPC WebSocket spec: `name=wss://host[|token]`
    #[arg(long = "rpc", value_name = "NAME=WSS_URL[|TOKEN]")]
    rpcs: Vec<String>,

    /// Path to multi-endpoint BSC RPC JSON config file (array of endpoint objects)
    #[arg(long, env = "BSC_RPC_CONFIG")]
    config: Option<String>,

    /// Single-endpoint BSC RPC WebSocket fallback URL
    #[arg(
        short,
        long,
        env = "BSC_RPC_ENDPOINT",
        default_value = DEFAULT_BSC_RPC_WS_ENDPOINT
    )]
    endpoint: String,

    /// Path to append BSC RPC WS JSONL events
    #[arg(long, env = "BSC_LOG_PATH", default_value = DEFAULT_BSC_LOG_PATH)]
    rpc_log_path: String,

    #[command(flatten)]
    common: CommonArgs,
}

#[derive(Debug, Args)]
struct ShredCompareArgs {
    /// Repeatable raw Solana UDP shred listener spec: `name=0.0.0.0:8001` or `name=udp://0.0.0.0:8001[?shred_version=N&multicast=IP&recv_buf_kb=16384]`
    #[arg(long = "shred", value_name = "NAME=UDP_ADDR")]
    shreds: Vec<String>,

    /// Optional JSON config file containing `udp://` shred endpoints (non-UDP entries are ignored)
    #[arg(long, env = "SHRED_COMPARE_CONFIG")]
    config: Option<String>,

    /// Measurement duration in seconds (0 = run until Ctrl+C / SIGTERM)
    #[arg(long, default_value_t = 60)]
    duration: u64,

    /// Post-duration grace drain in seconds to capture late arrivals for already-seen shreds/slots
    #[arg(long, default_value_t = 2)]
    grace: u64,

    /// Disable per-source background Reed-Solomon FEC deshredding & entry-batch ready latency
    #[arg(
        long,
        env = "SHRED_COMPARE_NO_DESHRED",
        default_value_t = false,
        default_missing_value = "true",
        num_args = 0..=1,
        value_parser = parse_bool_or_false
    )]
    no_deshred: bool,

    /// Periodic live progress log interval in seconds (0 = disable periodic progress logs)
    #[arg(long, env = "SHRED_COMPARE_PROGRESS_SECS", default_value_t = 5)]
    progress_secs: u64,

    /// Optional path to export JSON summary
    #[arg(long)]
    summary_out: Option<PathBuf>,

    /// Optional path to export self-contained HTML report
    #[arg(long, env = "SHRED_COMPARE_HTML_OUT")]
    html_out: Option<String>,

    /// Optional path to append per-slot first-seen comparison JSONL records
    #[arg(long, env = "SHRED_COMPARE_SLOT_LOG_PATH")]
    slot_log_path: Option<String>,
}

fn parse_bool_or_false(raw: &str) -> std::result::Result<bool, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "" | "0" | "false" | "no" | "off" => Ok(false),
        "1" | "true" | "yes" | "on" => Ok(true),
        other => Err(format!(
            "invalid boolean value '{other}' (expected true/false/1/0)"
        )),
    }
}

impl ShredCompareArgs {
    fn effective_config(&self) -> Option<PathBuf> {
        optional_non_empty_path(self.config.as_deref())
    }

    fn effective_html_out(&self) -> Option<PathBuf> {
        optional_non_empty_path(self.html_out.as_deref())
    }

    fn effective_slot_log_path(&self) -> Option<PathBuf> {
        optional_non_empty_path(self.slot_log_path.as_deref())
    }
}

#[derive(Debug, Args)]
struct CommonArgs {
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

    /// GMGN launchpad platform filter; repeat or comma-separate (defaults to chain preset)
    #[arg(
        long = "gmgn-launchpad-platform",
        value_delimiter = ',',
        env = "GMGN_LAUNCHPAD_PLATFORMS"
    )]
    gmgn_launchpad_platforms: Vec<String>,

    /// GMGN quote_address_type filter values; comma-separated (defaults to chain preset)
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

    /// GMGN trenches_rank API version: auto uses v1 on Solana, v2 then v1 elsewhere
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

    /// Optional HTTP CONNECT proxy URL applied to all feeds
    #[arg(long, env = "SPEEDTRENCH_PROXY")]
    proxy: Option<String>,

    /// Measurement duration in seconds (0 = run until Ctrl+C)
    #[arg(long, default_value_t = 60)]
    duration: u64,

    /// Post-duration grace drain in seconds to capture late arrivals for already-seen tokens
    #[arg(long, default_value_t = 8)]
    grace: u64,

    /// Path to append OKX WS JSONL frames (exact okx_ws_logger format)
    #[arg(long, env = "OKX_LOG_PATH", default_value = DEFAULT_OKX_LOG_PATH)]
    okx_log_path: String,

    /// Optional path to export JSON summary
    #[arg(long)]
    summary_out: Option<PathBuf>,

    /// Optional path to export self-contained HTML report
    #[arg(long)]
    html_out: Option<PathBuf>,

    /// Disable writing raw JSONL feed log files
    #[arg(long, default_value_t = false)]
    no_log_files: bool,
}

impl SolArgs {
    fn effective_endpoint(&self) -> &str {
        non_empty_or(&self.endpoint, DEFAULT_GEYSER_ENDPOINT)
    }

    fn effective_x_token(&self) -> Option<&str> {
        optional_non_empty_str(self.x_token.as_deref())
    }

    fn effective_config(&self) -> Option<PathBuf> {
        optional_non_empty_path(self.config.as_deref())
    }

    fn effective_geyser_log_path(&self) -> PathBuf {
        PathBuf::from(non_empty_or(&self.geyser_log_path, DEFAULT_GEYSER_LOG_PATH))
    }
}

impl BscArgs {
    fn effective_endpoint(&self) -> &str {
        non_empty_or(&self.endpoint, DEFAULT_BSC_RPC_WS_ENDPOINT)
    }

    fn effective_config(&self) -> Option<PathBuf> {
        optional_non_empty_path(self.config.as_deref())
    }

    fn effective_rpc_log_path(&self) -> PathBuf {
        PathBuf::from(non_empty_or(&self.rpc_log_path, DEFAULT_BSC_LOG_PATH))
    }
}

impl CommonArgs {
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

    fn effective_okx_log_path(&self) -> PathBuf {
        PathBuf::from(non_empty_or(&self.okx_log_path, DEFAULT_OKX_LOG_PATH))
    }
}

enum UnifiedEvent {
    Geyser(ObservedGeyserEvent),
    Bsc(ObservedBscEvent),
    Okx(OkxWsMessage),
    Gmgn(GmgnWsMessage),
}

struct OkxFeedSpec {
    source_name: String,
    chain: Chain,
    ws_url: String,
    subscribe_json: String,
}

fn build_okx_feeds(chain: Chain, common: &CommonArgs) -> Result<Vec<OkxFeedSpec>> {
    let okx_ws_url = common.effective_okx_ws_url();
    let okx_sub_file = common.effective_okx_subscribe_file();

    if common.okx_mode == OkxMode::Both && (okx_ws_url.is_some() || okx_sub_file.is_some()) {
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

    if chain != Chain::Sol
        && matches!(common.okx_mode, OkxMode::Private | OkxMode::Both)
        && custom_sub.is_none()
    {
        bail!(
            "built-in OKX private subscription targets Solana only; for `speedtrench {chain}`, use --okx-mode public or pass --okx-subscribe-file"
        );
    }

    let default_public_sub = build_public_subscribe_json(chain);

    let feeds = match common.okx_mode {
        OkxMode::None => Vec::new(),
        OkxMode::Public => vec![OkxFeedSpec {
            source_name: "okx:ipublic".to_owned(),
            chain,
            ws_url: okx_ws_url.unwrap_or_else(|| OKX_PUBLIC_WS_URL.to_owned()),
            subscribe_json: custom_sub.unwrap_or(default_public_sub),
        }],
        OkxMode::Private => vec![OkxFeedSpec {
            source_name: "okx:iprivate".to_owned(),
            chain,
            ws_url: okx_ws_url.unwrap_or_else(|| OKX_PRIVATE_WS_URL.to_owned()),
            subscribe_json: custom_sub.unwrap_or_else(|| OKX_PRIVATE_SUBSCRIBE_JSON.to_owned()),
        }],
        OkxMode::Both => vec![
            OkxFeedSpec {
                source_name: "okx:ipublic".to_owned(),
                chain,
                ws_url: OKX_PUBLIC_WS_URL.to_owned(),
                subscribe_json: default_public_sub,
            },
            OkxFeedSpec {
                source_name: "okx:iprivate".to_owned(),
                chain,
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

fn build_gmgn_config(chain: Chain, common: &CommonArgs) -> Result<Option<GmgnConfig>> {
    if common.gmgn_mode == GmgnMode::None {
        return Ok(None);
    }
    let gmgn_chain = chain.gmgn_chain().to_owned();
    let query = GmgnTrenchesQuery {
        chain: gmgn_chain.clone(),
        limit: common.gmgn_limit,
        launchpad_platforms: normalize_default_strings(
            &common.gmgn_launchpad_platforms,
            GmgnTrenchesQuery::chain_default_platforms(&gmgn_chain),
        ),
        quote_address_types: normalize_default_i64s(
            &common.gmgn_quote_address_types,
            GmgnTrenchesQuery::chain_default_quote_address_types(&gmgn_chain),
        ),
        filters: common
            .gmgn_filters
            .iter()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect(),
    };
    Ok(Some(GmgnConfig {
        source_name: format!("gmgn:{gmgn_chain}"),
        ws_url: common.effective_gmgn_ws_url(),
        http_base: common.effective_gmgn_http_base(),
        identity: GmgnIdentity::from_env_or_random(),
        query,
        api_mode: common.gmgn_api,
        proxy_url: common.effective_proxy(),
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
    let command = match cli.command {
        ChainCommand::Shred(args) => return run_shred_subcommand(args).await,
        other => other,
    };
    let (chain, common, sol_endpoints, geyser_log_path, bsc_endpoints, bsc_log_path) = match command
    {
        ChainCommand::Sol(args) => {
            let env_endpoints = std::env::var("GEYSER_ENDPOINTS").ok();
            let env_shreds = std::env::var("SHRED_UDP_ENDPOINTS").ok();
            let config_path = args.effective_config();
            let eps = resolve_geyser_endpoints(
                config_path.as_deref(),
                &args.geysers,
                &args.shreds,
                env_endpoints.as_deref(),
                env_shreds.as_deref(),
                args.effective_endpoint(),
                args.effective_x_token(),
                args.commitment,
            )?;
            let geyser_log = args.effective_geyser_log_path();
            (
                Chain::Sol,
                args.common,
                eps,
                Some(geyser_log),
                Vec::new(),
                None,
            )
        }
        ChainCommand::Bsc(args) => {
            let env_endpoints = std::env::var("BSC_RPC_ENDPOINTS").ok();
            let config_path = args.effective_config();
            let eps = resolve_bsc_rpc_endpoints(
                config_path.as_deref(),
                &args.rpcs,
                env_endpoints.as_deref(),
                args.effective_endpoint(),
            )?;
            let bsc_log = args.effective_rpc_log_path();
            (Chain::Bsc, args.common, Vec::new(), None, eps, Some(bsc_log))
        }
        ChainCommand::Shred(_) => unreachable!("handled above"),
    };

    let proxy = common.effective_proxy();
    let okx_log_path = common.effective_okx_log_path();
    let gmgn_log_path = common.effective_gmgn_log_path();

    let okx_feeds = build_okx_feeds(chain, &common)?;
    let gmgn_config = build_gmgn_config(chain, &common)?;

    let multi_geyser = sol_endpoints.len() >= 2;
    let multi_bsc = bsc_endpoints.len() >= 2;
    let mut initial_sources: Vec<String> = Vec::new();
    for ep in &sol_endpoints {
        initial_sources.push(ep.source_label());
    }
    for ep in &bsc_endpoints {
        initial_sources.push(format!("bsc:{}", ep.name));
    }
    for feed in &okx_feeds {
        initial_sources.push(feed.source_name.clone());
    }
    if let Some(config) = &gmgn_config {
        initial_sources.push(config.source_name.clone());
    }

    let mut geyser_writer = match (common.no_log_files, geyser_log_path.as_deref()) {
        (false, Some(path)) if !sol_endpoints.is_empty() => Some(JsonlWriter::open_append(path)?),
        _ => None,
    };
    let mut bsc_writer = match (common.no_log_files, bsc_log_path.as_deref()) {
        (false, Some(path)) if !bsc_endpoints.is_empty() => Some(JsonlWriter::open_append(path)?),
        _ => None,
    };
    let mut okx_writer = if common.no_log_files || okx_feeds.is_empty() {
        None
    } else {
        Some(JsonlWriter::open_append(&okx_log_path)?)
    };
    let mut gmgn_writer = if common.no_log_files || gmgn_config.is_none() {
        None
    } else {
        Some(JsonlWriter::open_append(&gmgn_log_path)?)
    };

    let mut tracker = LatencyTracker::new(initial_sources.clone());
    tracker.set_proxy_display(proxy.as_deref().map(mask_proxy_for_display));
    for ep in &sol_endpoints {
        tracker.set_source_transport(&ep.source_label(), ep.transport().as_str());
        tracker.set_source_launchpads(&ep.source_label(), &[PUMP_LAUNCHPAD]);
    }
    for ep in &bsc_endpoints {
        let source = format!("bsc:{}", ep.name);
        tracker.set_source_transport(&source, BSC_RPC_WS_TRANSPORT);
        tracker.set_source_launchpads(
            &source,
            &[BscLaunchpad::Fourmeme.as_str(), BscLaunchpad::Flap.as_str()],
        );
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
        chain = %chain,
        sources = ?initial_sources,
        duration_secs = common.duration,
        grace_secs = common.grace,
        via_proxy = proxy.is_some(),
        "starting speedtrench single-clock benchmark"
    );

    let mut workers = JoinSet::new();

    for ep in sol_endpoints {
        let label = ep.source_label();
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

    for ep in bsc_endpoints {
        let label = format!("bsc:{}", ep.name);
        let proxy = proxy.clone();
        let rx = shutdown_rx.clone();
        let t_tx = Some(telemetry_tx.clone());
        let (b_tx, mut b_rx) = mpsc::unbounded_channel::<ObservedBscEvent>();
        let forward_tx = unified_tx.clone();
        tokio::spawn(async move {
            while let Some(ev) = b_rx.recv().await {
                if forward_tx.send(UnifiedEvent::Bsc(ev)).is_err() {
                    break;
                }
            }
        });
        workers.spawn(async move {
            let name = label.clone();
            let res = run_bsc_rpc_ws_stream(ep, proxy, label, multi_bsc, b_tx, t_tx, rx).await;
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
                feed.chain,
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
    let mut phase_deadline: Option<tokio::time::Instant> = if common.duration > 0 {
        Some(tokio::time::Instant::now() + Duration::from_secs(common.duration))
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
                if !in_grace && common.grace > 0 {
                    in_grace = true;
                    allow_new_mints = false;
                    info!(
                        grace_secs = common.grace,
                        unique_mints = tracker.unique_mints(),
                        "measurement window ended; draining late arrivals for already-seen tokens"
                    );
                    phase_deadline = Some(tokio::time::Instant::now() + Duration::from_secs(common.grace));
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
                    bsc_writer.as_mut(),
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
            bsc_writer.as_mut(),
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

    if let Some(path) = common.summary_out.as_deref() {
        write_summary_json(&summary, path)?;
        info!(path = %path.display(), "wrote JSON summary");
    }

    if let Some(path) = common.html_out.as_deref() {
        write_html_report(&summary, path)?;
        info!(path = %path.display(), "wrote HTML report");
    }

    Ok(())
}

async fn run_shred_subcommand(args: ShredCompareArgs) -> Result<()> {
    let config_path = args.effective_config();
    let compare_env = std::env::var("SHRED_COMPARE_ENDPOINTS").ok();
    let shred_env = std::env::var("SHRED_UDP_ENDPOINTS").ok();
    let sources = resolve_shred_compare_sources(
        config_path.as_deref(),
        &args.shreds,
        compare_env.as_deref(),
        shred_env.as_deref(),
    )?;

    if sources.len() < 2 {
        warn!(
            source_count = sources.len(),
            "fewer than 2 UDP shred sources configured; pairwise latency tables require at least 2 ports"
        );
    }

    let source_list: Vec<String> = sources
        .iter()
        .map(|s| format!("{}={}", s.name, s.bind.bind_addr))
        .collect();
    info!(
        sources = %source_list.join(", "),
        duration_secs = args.duration,
        grace_secs = args.grace,
        deshred = !args.no_deshred,
        "starting speedtrench raw UDP shred speed comparison"
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let signal_task = tokio::spawn(async move {
        wait_for_shutdown_signal().await;
        let _ = shutdown_tx.send(true);
    });

    let cfg = ShredCompareConfig {
        sources,
        duration: Duration::from_secs(args.duration),
        grace: Duration::from_secs(args.grace),
        deshred: !args.no_deshred,
        progress_interval: (args.progress_secs > 0)
            .then(|| Duration::from_secs(args.progress_secs)),
        slot_log_path: args.effective_slot_log_path(),
    };

    let summary = run_shred_compare(cfg, shutdown_rx).await?;
    signal_task.abort();

    println!("\n{}", format_shred_compare_markdown(&summary));

    if let Some(path) = args.summary_out.as_deref() {
        write_shred_compare_json(&summary, path)?;
        info!(path = %path.display(), "wrote shred compare JSON summary");
    }
    if let Some(path) = args.effective_html_out() {
        write_shred_compare_html(&summary, &path)?;
        info!(path = %path.display(), "wrote shred compare HTML report");
    }

    Ok(())
}

fn process_event(
    ev: UnifiedEvent,
    allow_new_mints: bool,
    tracker: &mut LatencyTracker,
    geyser_writer: Option<&mut JsonlWriter>,
    bsc_writer: Option<&mut JsonlWriter>,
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
                okx_send_timestamp_ms: None,
                pre_exec: obs.event.pre_exec,
                launchpad: Some(PUMP_LAUNCHPAD.to_owned()),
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
                        pre_exec = obs.event.pre_exec,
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
        UnifiedEvent::Bsc(obs) => {
            if let Some(writer) = bsc_writer
                && let Ok(line) = serde_json::to_string(&obs.event)
                && let Err(err) = writer.write_line(&line)
            {
                warn!(error = %err, "failed to append BSC RPC JSONL log");
            }

            if let Some(block_timestamp) = obs.event.block_timestamp
                && tracker.note_block_time(
                    &obs.source_name,
                    &obs.event.token.address,
                    block_timestamp,
                    obs.wall_utc_ms,
                )
            {
                info!(
                    source = %obs.source_name,
                    token = %obs.event.token.address,
                    block = obs.event.block_number,
                    "ignored token created before the run started"
                );
                return;
            }

            let meta = ObservationMeta {
                slot: Some(obs.event.block_number),
                signature: Some(obs.event.tx_hash.clone()),
                instruction: Some(obs.event.token.launchpad.to_string()),
                name: Some(obs.event.token.name.clone()),
                symbol: Some(obs.event.token.symbol.clone()),
                okx_send_timestamp_ms: None,
                pre_exec: false,
                launchpad: Some(obs.event.token.launchpad.to_string()),
            };

            if let Some(outcome) = tracker.record(
                &obs.source_name,
                &obs.event.token.address,
                obs.observed_instant,
                obs.wall_utc_ms,
                obs.event.observed_at.clone(),
                meta,
                allow_new_mints,
            ) {
                if outcome.is_first_overall {
                    info!(
                        source = %obs.source_name,
                        token = %obs.event.token.address,
                        symbol = %obs.event.token.symbol,
                        launchpad = %obs.event.token.launchpad,
                        block = obs.event.block_number,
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
                        token = %obs.event.token.address,
                        symbol = %obs.event.token.symbol,
                        launchpad = %obs.event.token.launchpad,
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
                    okx_send_timestamp_ms: hit.send_timestamp_ms,
                    pre_exec: false,
                    launchpad: hit.proto_id.as_ref().map(|id| format!("okx:{id}")),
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
                    okx_send_timestamp_ms: None,
                    pre_exec: false,
                    launchpad: entry
                        .token
                        .launchpad_platform
                        .as_deref()
                        .map(str::to_ascii_lowercase),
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
    fn sol_subcommand_handles_empty_optional_and_defaulted_values_cleanly() {
        let cli = Cli::try_parse_from([
            "speedtrench",
            "sol",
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

        let ChainCommand::Sol(args) = cli.command else {
            panic!("expected Sol subcommand");
        };
        assert_eq!(args.effective_config(), None);
        assert_eq!(args.effective_endpoint(), DEFAULT_GEYSER_ENDPOINT);
        assert_eq!(args.effective_x_token(), None);
        assert_eq!(args.commitment, CommitmentArg::Processed);
        assert_eq!(args.common.effective_okx_ws_url(), None);
        assert_eq!(args.common.effective_okx_subscribe_file(), None);
        assert_eq!(args.common.effective_proxy(), None);
        assert_eq!(
            args.effective_geyser_log_path(),
            PathBuf::from(DEFAULT_GEYSER_LOG_PATH)
        );
        assert_eq!(
            args.common.effective_okx_log_path(),
            PathBuf::from(DEFAULT_OKX_LOG_PATH)
        );
    }

    #[test]
    fn bsc_subcommand_aligns_okx_gmgn_and_rpc_defaults() {
        let cli = Cli::try_parse_from([
            "speedtrench",
            "bsc",
            "--config",
            "",
            "--endpoint",
            "",
            "--rpc-log-path",
            "",
            "--okx-mode",
            "public",
            "--gmgn-mode",
            "trenches",
        ])
        .expect("BSC subcommand flags should parse");

        let ChainCommand::Bsc(args) = cli.command else {
            panic!("expected Bsc subcommand");
        };
        assert_eq!(args.effective_config(), None);
        assert_eq!(args.effective_endpoint(), DEFAULT_BSC_RPC_WS_ENDPOINT);
        assert_eq!(
            args.effective_rpc_log_path(),
            PathBuf::from(DEFAULT_BSC_LOG_PATH)
        );

        let okx = build_okx_feeds(Chain::Bsc, &args.common).unwrap();
        assert_eq!(okx.len(), 1);
        assert_eq!(okx[0].chain, Chain::Bsc);
        let sub: serde_json::Value = serde_json::from_str(&okx[0].subscribe_json).unwrap();
        assert_eq!(sub["args"][0]["chainIndex"], "56");

        let gmgn = build_gmgn_config(Chain::Bsc, &args.common)
            .unwrap()
            .unwrap();
        assert_eq!(gmgn.source_name, "gmgn:bsc");
        assert_eq!(gmgn.query.chain, "bsc");
        assert!(gmgn.query.launchpad_platforms.iter().any(|p| p == "fourmeme"));
        assert!(gmgn.query.launchpad_platforms.iter().any(|p| p == "flap"));
    }

    #[test]
    fn sol_subcommand_parses_shred_flags_alongside_geyser() {
        let cli = Cli::try_parse_from([
            "speedtrench",
            "sol",
            "--geyser",
            "helius=https://laserstream-mainnet-tyo.helius-rpc.com:443",
            "--shred",
            "local=0.0.0.0:8001?shred_version=50093",
            "--okx-mode",
            "none",
        ])
        .expect("sol --shred flag should parse");

        let ChainCommand::Sol(args) = cli.command else {
            panic!("expected Sol subcommand");
        };
        let eps = resolve_geyser_endpoints(
            None,
            &args.geysers,
            &args.shreds,
            None,
            None,
            args.effective_endpoint(),
            args.effective_x_token(),
            args.commitment,
        )
        .unwrap();
        assert_eq!(eps.len(), 2);
        assert_eq!(eps[0].source_label(), "geyser:helius");
        assert_eq!(eps[1].source_label(), "shred:local");
        assert_eq!(eps[1].transport().as_str(), "shred-udp");
    }

    #[test]
    fn shred_subcommand_parses_multi_port_compare_flags() {
        let cli = Cli::try_parse_from([
            "speedtrench",
            "shred",
            "--shred",
            "a=0.0.0.0:8001",
            "--shred",
            "b=udp://0.0.0.0:8002?shred_version=50093",
            "--duration",
            "30",
            "--grace",
            "2",
            "--no-deshred",
            "--progress-secs",
            "10",
            "--config",
            "",
            "--html-out",
            "",
            "--slot-log-path",
            "",
        ])
        .expect("shred subcommand flags should parse");

        let ChainCommand::Shred(args) = cli.command else {
            panic!("expected Shred subcommand");
        };
        assert_eq!(args.duration, 30);
        assert_eq!(args.grace, 2);
        assert!(args.no_deshred);
        assert_eq!(args.progress_secs, 10);
        assert_eq!(args.effective_config(), None);
        assert_eq!(args.effective_html_out(), None);
        assert_eq!(args.effective_slot_log_path(), None);

        let sources = resolve_shred_compare_sources(None, &args.shreds, None, None).unwrap();
        assert_eq!(sources.len(), 2);
        assert_eq!(sources[0].name, "a");
        assert_eq!(sources[0].bind.bind_addr.port(), 8001);
        assert_eq!(sources[1].name, "b");
        assert_eq!(sources[1].bind.bind_addr.port(), 8002);
        assert_eq!(sources[1].bind.shred_version, Some(50093));
    }
}
