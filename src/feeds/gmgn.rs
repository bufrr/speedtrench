use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use clap::ValueEnum;
use futures::{SinkExt, StreamExt};
use http::HeaderValue;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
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
use wreq_util::Emulation;

use crate::core::{
    init_crypto_provider, now_utc,
    proxy::connect_via_http_proxy,
    stats::SourceTelemetryEvent,
    stream::{emit_raw_event, emit_rtt, emit_status, sleep_or_shutdown, wait_for_shutdown},
};

/// Default GMGN trenches ("战壕") WebSocket endpoint.
pub const GMGN_WS_URL: &str = "wss://ws.gmgn.ai/trs_ws";

/// Default GMGN HTTP origin used to obtain the filter/version snapshot.
pub const GMGN_DEFAULT_HTTP_BASE: &str = "https://gmgn.ai";

pub const GMGN_TRENCHES_V1_PATH: &str = "/trs/api/v1/trenches_rank";
pub const GMGN_TRENCHES_V2_PATH: &str = "/trs/api/v2/trenches_rank";

pub const GMGN_TRENCHES_CHANNEL_V1: &str = "trenches_delta";
pub const GMGN_TRENCHES_CHANNEL_V2: &str = "trs_delta";

pub const GMGN_DEFAULT_APP_VER: &str = "20261214-1896-465c7db7";
pub const GMGN_DEFAULT_USER_AGENT: &str = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36";
pub const GMGN_DEFAULT_ACCEPT_LANGUAGE: &str = "zh-CN,zh;q=0.9,en-US;q=0.8,en;q=0.7";

/// Default launchpad platforms used by the Solana Pump.fun trenches stream. GMGN files a
/// large share of Pump.fun creations under `pump_mayhem`; with `Pump.fun` alone most new
/// tokens are missing from the feed.
pub const GMGN_DEFAULT_LAUNCHPAD_PLATFORMS: &[&str] = &["Pump.fun", "pump_mayhem"];
/// Default `quote_address_type` values used by GMGN's Solana trenches page.
pub const GMGN_DEFAULT_QUOTE_ADDRESS_TYPES: &[i64] = &[4, 5, 3, 1, 13, 26, 0];
/// GMGN's default BSC new-creation filters (captured from the trenches page).
/// Override with `--launchpad-platform` / `--quote-address-type` when GMGN changes them.
pub const GMGN_BSC_LAUNCHPAD_PLATFORMS: &[&str] = &[
    "geniusfun",
    "fourmeme",
    "fourmeme_agent",
    "openfour",
    "credit_tax",
    "binance_agent",
    "cubepeg",
    "likwid",
    "goplus_creator",
    "goplus_skills",
    "tapeout",
    "bn_fourmeme",
    "four_xmode_agent",
    "flap",
    "flap_stocks",
    "flap_pool_launch",
    "flap_pve",
    "flap_aioracle",
    "floor",
    "gang",
    "cook",
    "pangea",
    "o1_rwa",
    "o1",
    "brew",
    "stoxes_tax",
    "stoxes",
    "memecoinfun_v2",
    "printr",
    "cheesepad_launchpad",
    "cheesepad_microsale",
    "cheesepad_melt",
    "clanker",
    "lunafun",
    "pool_uniswap",
    "pool_pancake",
    "pancake_v4_cl",
    "pancake_v4_bin",
    "pool_metric",
    "pool_thena_v3",
];
pub const GMGN_BSC_QUOTE_ADDRESS_TYPES: &[i64] =
    &[6, 7, 1, 19, 16, 8, 3, 9, 10, 2, 17, 18, 27, 26, 0];

/// GMGN's default Robinhood new-creation filters (captured from the trenches page).
pub const GMGN_ROBINHOOD_LAUNCHPAD_PLATFORMS: &[&str] = &[
    "pons_v3",
    "pons_v2",
    "pons",
    "longxyz",
    "o1_rwa",
    "o1",
    "bankr",
    "trench_tax",
    "trench_v3_tax",
    "trench_v3_tax_callout",
    "trench",
    "trench_v3",
    "pools_trade_instant",
    "flap",
    "flap_stocks",
    "flap_pve",
    "pools_trade_cca",
    "openfour",
    "floor",
    "standard_reserve",
    "roostlaunch",
    "pair_fund",
    "pair_fund_v2",
    "letscash",
    "bags",
    "bags_v3",
    "pangea",
    "lift",
    "bowfun",
    "varo",
    "pools_fun",
    "stonkbroker_v2",
    "stonkbroker",
    "dontblink",
    "sentry",
    "sushi",
    "sushi_v2",
    "circus",
    "rally",
    "orbofi",
    "arrowfinance",
    "motion",
    "arenatrade",
    "stoxes_tax",
    "stoxes",
    "lunch_v3",
    "lunch_v4",
    "lunch_pair_v3",
    "lunch_pair_v4",
    "holoworld",
    "pewfun",
    "livo",
    "virtuals_v2",
    "clanker",
    "klik",
    "printr",
    "dyorswap",
    "dyorfun_v3",
    "apestore",
    "noxa",
    "noxafi",
    "noxafi_v2",
    "pool_uniswap_v2",
    "pool_uniswap_v3",
    "pool_uniswap_v4",
    "pool_pancake",
    "pool_sushiswap",
    "pool_ramses_v2",
    "pool_ramses_v3",
    "pool_ramses_dlmm",
    "pool_up",
];
pub const GMGN_ROBINHOOD_QUOTE_ADDRESS_TYPES: &[i64] = &[11, 20, 24, 12, 26, 0];

pub const GMGN_DEFAULT_LIMIT: u32 = 60;
pub const GMGN_HEARTBEAT_INTERVAL_SECS: u64 = 10;

/// GMGN HTTP endpoint version. Each version pairs with its own WebSocket channel;
/// which one carries a chain's live pushes is GMGN's choice (see [`GmgnApiMode`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum GmgnApiVersion {
    V1,
    V2,
}

impl GmgnApiVersion {
    pub fn label(self) -> &'static str {
        match self {
            Self::V1 => "v1",
            Self::V2 => "v2",
        }
    }

    pub fn path(self) -> &'static str {
        match self {
            Self::V1 => GMGN_TRENCHES_V1_PATH,
            Self::V2 => GMGN_TRENCHES_V2_PATH,
        }
    }

    pub fn channel(self) -> &'static str {
        match self {
            Self::V1 => GMGN_TRENCHES_CHANNEL_V1,
            Self::V2 => GMGN_TRENCHES_CHANNEL_V2,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ValueEnum)]
pub enum GmgnApiMode {
    #[default]
    Auto,
    V1,
    V2,
}

impl GmgnApiMode {
    /// API versions to try for `chain`, in order.
    ///
    /// `Auto` follows what GMGN's own trenches page uses. Solana is v1 (`trenches_delta`)
    /// with no fallback: v2 answers there too, but its `trs_delta` channel only delivers a
    /// batch about once a minute, which would be reported as GMGN being ~30 s late. A failed
    /// v1 request is retried instead. Other chains use v2 and fall back to v1.
    pub fn versions_for(self, chain: &str) -> &'static [GmgnApiVersion] {
        match self {
            Self::V1 => &[GmgnApiVersion::V1],
            Self::V2 => &[GmgnApiVersion::V2],
            Self::Auto if chain.eq_ignore_ascii_case("sol") => &[GmgnApiVersion::V1],
            Self::Auto => &[GmgnApiVersion::V2, GmgnApiVersion::V1],
        }
    }
}

/// Stable per-process identifiers placed in the GMGN WebSocket URL / API query.
///
/// The values are not credentials; they mirror the browser worker parameters.
#[derive(Debug, Clone)]
pub struct GmgnIdentity {
    pub device_id: String,
    pub tab_id: String,
    pub fp_did: String,
    pub client_id: String,
    pub from_app: String,
    pub app_ver: String,
    pub tz_name: String,
    pub tz_offset: i32,
    pub app_lang: String,
    pub os: String,
    pub uuid: String,
    pub reconnect: String,
}

impl GmgnIdentity {
    /// Read optional `GMGN_*` environment overrides and generate a browser-like
    /// identity for any missing values.
    pub fn from_env_or_random() -> Self {
        let app_ver =
            env_non_empty("GMGN_APP_VER").unwrap_or_else(|| GMGN_DEFAULT_APP_VER.to_owned());
        let client_id =
            env_non_empty("GMGN_CLIENT_ID").unwrap_or_else(|| format!("gmgn_web_{app_ver}"));
        let device_id =
            env_non_empty("GMGN_DEVICE_ID").unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let tab_suffix: String = uuid::Uuid::new_v4()
            .simple()
            .to_string()
            .chars()
            .take(12)
            .collect();
        let tab_id = env_non_empty("GMGN_TAB_ID").unwrap_or_else(|| format!("worker_{tab_suffix}"));
        let fp_did = env_non_empty("GMGN_FP_DID")
            .unwrap_or_else(|| uuid::Uuid::new_v4().simple().to_string());
        let uuid_param: String = uuid::Uuid::new_v4()
            .simple()
            .to_string()
            .chars()
            .take(16)
            .collect();
        let uuid = env_non_empty("GMGN_UUID").unwrap_or(uuid_param);
        let tz_offset = env_non_empty("GMGN_TZ_OFFSET")
            .and_then(|s| s.parse::<i32>().ok())
            .unwrap_or(28_800);

        Self {
            device_id,
            tab_id,
            fp_did,
            client_id,
            from_app: env_non_empty("GMGN_FROM_APP").unwrap_or_else(|| "gmgn".to_owned()),
            app_ver,
            tz_name: env_non_empty("GMGN_TZ_NAME").unwrap_or_else(|| "Asia/Shanghai".to_owned()),
            tz_offset,
            app_lang: env_non_empty("GMGN_APP_LANG").unwrap_or_else(|| "zh-CN".to_owned()),
            os: env_non_empty("GMGN_OS").unwrap_or_else(|| "web".to_owned()),
            uuid,
            reconnect: env_non_empty("GMGN_RECONNECT").unwrap_or_else(|| "0".to_owned()),
        }
    }

    pub fn query_pairs(&self) -> Vec<(&'static str, String)> {
        vec![
            ("device_id", self.device_id.clone()),
            ("tab_id", self.tab_id.clone()),
            ("fp_did", self.fp_did.clone()),
            ("client_id", self.client_id.clone()),
            ("from_app", self.from_app.clone()),
            ("app_ver", self.app_ver.clone()),
            ("tz_name", self.tz_name.clone()),
            ("tz_offset", self.tz_offset.to_string()),
            ("app_lang", self.app_lang.clone()),
            ("os", self.os.clone()),
            ("uuid", self.uuid.clone()),
            ("reconnect", self.reconnect.clone()),
        ]
    }
}

#[derive(Debug, Clone)]
pub struct GmgnTrenchesQuery {
    pub chain: String,
    pub limit: u32,
    pub launchpad_platforms: Vec<String>,
    pub quote_address_types: Vec<i64>,
    pub filters: Vec<String>,
}

impl GmgnTrenchesQuery {
    /// Default launchpad platforms for a chain. Unknown chains have no preset;
    /// callers must supply `--launchpad-platform` explicitly.
    pub fn chain_default_platforms(chain: &str) -> &'static [&'static str] {
        match chain.to_ascii_lowercase().as_str() {
            "sol" => GMGN_DEFAULT_LAUNCHPAD_PLATFORMS,
            "bsc" => GMGN_BSC_LAUNCHPAD_PLATFORMS,
            "robinhood" => GMGN_ROBINHOOD_LAUNCHPAD_PLATFORMS,
            _ => &[],
        }
    }

    /// Default `quote_address_type` values for a chain. Unknown chains have no
    /// preset and must be supplied explicitly.
    pub fn chain_default_quote_address_types(chain: &str) -> &'static [i64] {
        match chain.to_ascii_lowercase().as_str() {
            "sol" => GMGN_DEFAULT_QUOTE_ADDRESS_TYPES,
            "bsc" => GMGN_BSC_QUOTE_ADDRESS_TYPES,
            "robinhood" => GMGN_ROBINHOOD_QUOTE_ADDRESS_TYPES,
            _ => &[],
        }
    }

    pub fn has_chain_preset(chain: &str) -> bool {
        matches!(
            chain.to_ascii_lowercase().as_str(),
            "sol" | "bsc" | "robinhood"
        )
    }

    /// Build a query using the built-in filters for `chain`. Unknown chains get
    /// empty filters and require explicit CLI values.
    pub fn for_chain(chain: &str) -> Self {
        let chain = chain.to_ascii_lowercase();
        Self {
            chain: chain.clone(),
            limit: GMGN_DEFAULT_LIMIT,
            launchpad_platforms: Self::chain_default_platforms(&chain)
                .iter()
                .map(|s| (*s).to_owned())
                .collect(),
            quote_address_types: Self::chain_default_quote_address_types(&chain).to_vec(),
            filters: Vec::new(),
        }
    }

    pub fn sol_default() -> Self {
        Self::for_chain("sol")
    }

    /// The `new_creation` column query posted to `trenches_rank`.
    ///
    /// The server derives `filter_id` from this object (ignoring `limit`), so the
    /// same shape must be used for both HTTP snapshot fetches and any manual
    /// debugging. The `launchpad_platform` and `quote_address_type` filters are
    /// required for the Solana new-creation stream to return tokens.
    pub fn new_creation_value(&self) -> Value {
        let mut map = Map::new();
        map.insert("limit".to_owned(), json!(self.limit));
        if !self.launchpad_platforms.is_empty() {
            map.insert(
                "launchpad_platform".to_owned(),
                json!(self.launchpad_platforms),
            );
        }
        if !self.quote_address_types.is_empty() {
            map.insert(
                "quote_address_type".to_owned(),
                json!(self.quote_address_types),
            );
        }
        if !self.filters.is_empty() {
            map.insert("filters".to_owned(), json!(self.filters));
        }
        Value::Object(map)
    }

    pub fn request_body(&self, meta: Option<&GmgnConnectionMeta>) -> Value {
        let mut root = Map::new();
        if let Some(meta) = meta {
            root.insert(
                "meta".to_owned(),
                json!({
                    "rg": meta.rg,
                    "conn_id": meta.conn_id,
                }),
            );
        }
        root.insert(
            "params".to_owned(),
            json!([{
                "chain": self.chain,
                "new_creation": self.new_creation_value(),
            }]),
        );
        Value::Object(root)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GmgnConnectionMeta {
    pub conn_id: String,
    pub rg: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GmgnToken {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chain: Option<String>,
    pub mint: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
    /// GMGN's translated display name (`ts_n` / `trans_name`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trans_name: Option<String>,
    /// GMGN's translated display symbol (`ts_s` / `trans_symbol`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trans_symbol: Option<String>,
    /// Chinese translation of the name (`ts_n_cn` / `trans_name_zhcn`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trans_name_zhcn: Option<String>,
    /// Chinese translation of the symbol (`ts_s_cn` / `trans_symbol_zhcn`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trans_symbol_zhcn: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub launchpad_platform: Option<String>,
    /// Unix timestamp in seconds, when supplied by GMGN.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub created_timestamp: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub creator: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub progress: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub market_cap: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub liquidity: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub holder_count: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GmgnTokenLogEntry {
    pub received_at: String,
    pub source: String,
    pub event: String,
    pub channel: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filter_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub snapshot_version: Option<String>,
    #[serde(flatten)]
    pub token: GmgnToken,
}

#[derive(Debug, Clone)]
pub struct GmgnSnapshot {
    pub chain: String,
    pub rg: Option<String>,
    pub filter_id: String,
    pub version: String,
    pub api: GmgnApiVersion,
    pub tokens: Vec<GmgnToken>,
}

impl GmgnSnapshot {
    pub fn channel(&self) -> &'static str {
        self.api.channel()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GmgnEvent {
    NewToken,
    TranslationUpdate,
}

impl GmgnEvent {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::NewToken => "new_token",
            Self::TranslationUpdate => "translation_update",
        }
    }
}

#[derive(Debug, Clone)]
pub struct GmgnWsMessage {
    pub source_name: String,
    pub channel: String,
    pub filter_id: String,
    pub snapshot_version: String,
    pub observed_instant: Instant,
    pub wall_utc_ms: i64,
    pub received_at: String,
    pub event: GmgnEvent,
    pub tokens: Vec<GmgnToken>,
}

impl GmgnWsMessage {
    pub fn log_entries(&self) -> Vec<GmgnTokenLogEntry> {
        self.tokens
            .iter()
            .map(|token| GmgnTokenLogEntry {
                received_at: self.received_at.clone(),
                source: self.source_name.clone(),
                event: self.event.as_str().to_owned(),
                channel: self.channel.clone(),
                filter_id: Some(self.filter_id.clone()),
                snapshot_version: Some(self.snapshot_version.clone()),
                token: token.clone(),
            })
            .collect()
    }
}

#[derive(Debug, Clone)]
struct KnownToken {
    token: GmgnToken,
    announced: bool,
}

#[derive(Debug, Clone)]
pub struct GmgnConfig {
    pub source_name: String,
    /// Either a complete WebSocket URL (kept as-is when it already contains a
    /// query string) or a base URL to which identity parameters are appended.
    pub ws_url: Option<String>,
    pub http_base: String,
    pub identity: GmgnIdentity,
    pub query: GmgnTrenchesQuery,
    pub api_mode: GmgnApiMode,
    pub proxy_url: Option<String>,
}

impl GmgnConfig {
    pub fn resolved_ws_url(&self) -> Result<String> {
        match self.ws_url.as_deref() {
            Some(url) if url.contains('?') => Ok(url.to_owned()),
            Some(url) => build_gmgn_ws_url(url, &self.identity),
            None => build_gmgn_ws_url(GMGN_WS_URL, &self.identity),
        }
    }
}

/// Trim, drop empty values, and fall back to `defaults` when nothing remains.
pub fn normalize_default_strings(values: &[String], defaults: &[&str]) -> Vec<String> {
    let normalized: Vec<String> = values
        .iter()
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect();
    if normalized.is_empty() {
        defaults.iter().map(|s| (*s).to_owned()).collect()
    } else {
        normalized
    }
}

/// Use `defaults` when the caller supplied no numeric filter values.
pub fn normalize_default_i64s(values: &[i64], defaults: &[i64]) -> Vec<i64> {
    if values.is_empty() {
        defaults.to_vec()
    } else {
        values.to_vec()
    }
}

pub fn build_gmgn_ws_url(base: &str, identity: &GmgnIdentity) -> Result<String> {
    let mut url = Url::parse(base.trim()).context("invalid GMGN WebSocket URL")?;
    if !matches!(url.scheme(), "ws" | "wss") {
        bail!(
            "unsupported GMGN WebSocket scheme '{}' (expected ws:// or wss://)",
            url.scheme()
        );
    }
    {
        let mut pairs = url.query_pairs_mut();
        for (key, value) in identity.query_pairs() {
            pairs.append_pair(key, &value);
        }
    }
    Ok(url.to_string())
}

pub fn build_subscribe_value(snapshot: &GmgnSnapshot, chain: &str, rg: Option<&str>) -> Value {
    let mut msg = Map::new();
    msg.insert("action".to_owned(), json!("subscribe"));
    msg.insert("channel".to_owned(), json!(snapshot.channel()));
    msg.insert("f".to_owned(), json!("w"));
    msg.insert("id".to_owned(), json!(snapshot.filter_id));
    if let Some(rg) = rg {
        msg.insert("rg".to_owned(), json!(rg));
    }
    msg.insert(
        "data".to_owned(),
        json!([{
            "chain": chain,
            "filter_id": snapshot.filter_id,
            "version": snapshot.version,
        }]),
    );
    Value::Object(msg)
}

/// Parse a `trenches_rank` HTTP response into the snapshot metadata and initial
/// `new_creation` token list.
pub fn parse_trenches_snapshot_response(
    expected_chain: &str,
    api: GmgnApiVersion,
    raw_text: &str,
    fallback_rg: Option<&str>,
) -> Result<GmgnSnapshot> {
    let root: Value = serde_json::from_str(raw_text).context("GMGN returned invalid JSON")?;
    if let Some(code) = root.get("code").and_then(Value::as_i64)
        && code != 0
    {
        let reason = root.get("reason").and_then(Value::as_str).unwrap_or("");
        let message = root.get("message").and_then(Value::as_str).unwrap_or("");
        bail!("GMGN API error code {code}: {message} {reason}");
    }

    let entries: &[Value] = if let Some(arr) = root.get("data").and_then(Value::as_array) {
        arr.as_slice()
    } else if let Some(arr) = root
        .get("data")
        .and_then(|d| d.get("data"))
        .and_then(Value::as_array)
    {
        arr.as_slice()
    } else if let Some(arr) = root.as_array() {
        arr.as_slice()
    } else {
        bail!("GMGN response is missing a data array");
    };

    let item = entries
        .iter()
        .find(|v| v.get("chain").and_then(Value::as_str) == Some(expected_chain))
        .or_else(|| entries.first())
        .context("GMGN response contains no columns")?;

    let column = item
        .get("new_creation")
        .or_else(|| item.get("new_creations"))
        .context("GMGN response is missing new_creation column")?;
    let filter_id = column
        .get("filter_id")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim()
        .to_owned();
    if filter_id.is_empty() {
        bail!("GMGN response did not include a filter_id for new_creation");
    }
    let version = column
        .get("version")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .trim()
        .to_owned();
    let rg = column
        .get("rg")
        .and_then(Value::as_str)
        .or_else(|| item.get("rg").and_then(Value::as_str))
        .or_else(|| root.get("rg").and_then(Value::as_str))
        .or(fallback_rg)
        .map(str::to_owned);

    let mut tokens = Vec::new();
    if let Some(arr) = column.get("tokens").and_then(Value::as_array) {
        for value in arr {
            if let Some(token) = parse_token_record(value, expected_chain) {
                tokens.push(token);
            }
        }
    }

    Ok(GmgnSnapshot {
        chain: expected_chain.to_owned(),
        rg,
        filter_id,
        version,
        api,
        tokens,
    })
}

/// Extract all token records from a `trenches_delta` / `trs_delta` frame.
///
/// Current GMGN frames look like:
/// `{"channel":"trenches_delta","data":{"fid":"...","v":"...","t":[{"c":"sol","a":"<mint>","f":{...}}]}}`
/// Older frames may contain `a` (added addresses), `r` (removed addresses) and
/// `t` (token deltas) arrays. All variants are handled here.
pub fn extract_ws_token_records(root: &Value, expected_chain: &str) -> Vec<GmgnToken> {
    let Some(data) = root.get("data") else {
        return Vec::new();
    };
    let mut merged: Vec<GmgnToken> = Vec::new();
    let mut index = std::collections::HashMap::<String, usize>::new();
    collect_token_records(data, expected_chain, &mut merged, &mut index);
    merged
}

fn collect_token_records(
    value: &Value,
    expected_chain: &str,
    out: &mut Vec<GmgnToken>,
    index: &mut std::collections::HashMap<String, usize>,
) {
    match value {
        Value::Array(items) => {
            for item in items {
                collect_token_records(item, expected_chain, out, index);
            }
        }
        Value::Object(map) => {
            let has_t_array = map.get("t").is_some_and(Value::is_array);
            let has_r_array = map.get("r").is_some_and(Value::is_array);
            let is_message_object =
                map.contains_key("fid") || map.contains_key("src") || has_t_array || has_r_array;

            if let Some(deltas) = map.get("t").filter(|value| value.is_array()) {
                collect_token_records(deltas, expected_chain, out, index);
            }

            // Message-level additions: `data.a = ["mint-1", "mint-2"]`.
            if is_message_object && let Some(Value::Array(additions)) = map.get("a") {
                for addition in additions {
                    if let Some(token) = parse_token_record(addition, expected_chain) {
                        merge_token(out, index, token);
                    }
                }
            }

            // A token record is an object with an address (and usually `f`).
            if let Some(token) = parse_token_record(value, expected_chain) {
                // Do not treat the message object itself as a token if it only
                // happens to carry a nested `f` field; real token records have
                // an address and no message-level fid/v/t.
                if !is_message_object {
                    merge_token(out, index, token);
                }
            }
        }
        _ => {}
    }
}

fn merge_token(out: &mut Vec<GmgnToken>, index: &mut HashMap<String, usize>, token: GmgnToken) {
    if let Some(&slot) = index.get(&token.mint) {
        merge_missing_fields(&mut out[slot], &token);
        merge_translation_fields(&mut out[slot], &token);
        return;
    }
    index.insert(token.mint.clone(), out.len());
    out.push(token);
}

fn merge_missing_fields(existing: &mut GmgnToken, update: &GmgnToken) {
    if existing.chain.is_none() {
        existing.chain = update.chain.clone();
    }
    if existing.name.is_none() {
        existing.name = update.name.clone();
    }
    if existing.symbol.is_none() {
        existing.symbol = update.symbol.clone();
    }
    if existing.launchpad_platform.is_none() {
        existing.launchpad_platform = update.launchpad_platform.clone();
    }
    if existing.created_timestamp.is_none() {
        existing.created_timestamp = update.created_timestamp;
    }
    if existing.creator.is_none() {
        existing.creator = update.creator.clone();
    }
    if existing.progress.is_none() {
        existing.progress = update.progress;
    }
    if existing.market_cap.is_none() {
        existing.market_cap = update.market_cap;
    }
    if existing.liquidity.is_none() {
        existing.liquidity = update.liquidity;
    }
    if existing.holder_count.is_none() {
        existing.holder_count = update.holder_count;
    }
}

/// Merge GMGN's translation fields, returning true when a translation value was
/// added or changed. Translations can arrive in a frame after the token itself.
fn merge_translation_fields(existing: &mut GmgnToken, update: &GmgnToken) -> bool {
    let mut changed = false;
    if let Some(value) = &update.trans_name
        && existing.trans_name.as_ref() != Some(value)
    {
        existing.trans_name = Some(value.clone());
        changed = true;
    }
    if let Some(value) = &update.trans_symbol
        && existing.trans_symbol.as_ref() != Some(value)
    {
        existing.trans_symbol = Some(value.clone());
        changed = true;
    }
    if let Some(value) = &update.trans_name_zhcn
        && existing.trans_name_zhcn.as_ref() != Some(value)
    {
        existing.trans_name_zhcn = Some(value.clone());
        changed = true;
    }
    if let Some(value) = &update.trans_symbol_zhcn
        && existing.trans_symbol_zhcn.as_ref() != Some(value)
    {
        existing.trans_symbol_zhcn = Some(value.clone());
        changed = true;
    }
    changed
}

fn parse_token_record(value: &Value, expected_chain: &str) -> Option<GmgnToken> {
    let chain =
        token_string(value, &["n", "c", "chain"]).unwrap_or_else(|| expected_chain.to_owned());
    if chain != expected_chain {
        return None;
    }
    let mint = token_string(
        value,
        &[
            "a",
            "address",
            "mint",
            "token_address",
            "tokenAddress",
            "base_address",
        ],
    )?;
    if !is_valid_address(&chain, &mint) {
        return None;
    }
    let mint = if chain != "sol" && looks_like_evm_address(&mint) {
        mint.to_ascii_lowercase()
    } else {
        mint
    };
    let created_timestamp = token_i64(value, &["ct", "created_timestamp", "createdTimestamp"])
        .map(normalize_seconds_timestamp);

    Some(GmgnToken {
        chain: Some(chain),
        mint,
        name: token_string(value, &["nm", "name", "tokenName", "token_name"]),
        symbol: token_string(value, &["s", "symbol", "tokenSymbol", "token_symbol"]),
        trans_name: token_string(value, &["ts_n", "trans_name"]),
        trans_symbol: token_string(value, &["ts_s", "trans_symbol"]),
        trans_name_zhcn: token_string(value, &["ts_n_cn", "trans_name_zhcn"]),
        trans_symbol_zhcn: token_string(value, &["ts_s_cn", "trans_symbol_zhcn"]),
        launchpad_platform: token_string(
            value,
            &[
                "lpp",
                "launchpad_platform",
                "launchpadPlatform",
                "launchpad",
            ],
        ),
        created_timestamp,
        creator: token_string(
            value,
            &["d_ct", "creator", "creator_address", "creatorAddress"],
        ),
        progress: token_f64(value, &["pg", "progress"]),
        market_cap: token_f64(
            value,
            &[
                "mc",
                "usd_market_cap",
                "market_cap",
                "marketcap",
                "marketCap",
            ],
        ),
        liquidity: token_f64(value, &["lq", "liquidity"]),
        holder_count: token_i64(value, &["hd", "holder_count", "holderCount"]),
    })
}

fn normalize_seconds_timestamp(value: i64) -> i64 {
    if value >= 1_000_000_000_000 {
        value / 1_000
    } else {
        value
    }
}

fn token_field<'a>(token: &'a Value, keys: &[&str]) -> Option<&'a Value> {
    let obj = token.as_object()?;
    let nested = obj.get("f").and_then(Value::as_object);
    for key in keys {
        if let Some(value) = obj.get(*key)
            && usable_value(value)
        {
            return Some(value);
        }
        if let Some(fields) = nested
            && let Some(value) = fields.get(*key)
            && usable_value(value)
        {
            return Some(value);
        }
    }
    None
}

fn usable_value(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::String(s) => !s.trim().is_empty(),
        _ => true,
    }
}

fn token_string(token: &Value, keys: &[&str]) -> Option<String> {
    token_field(token, keys).and_then(value_to_string)
}

fn token_i64(token: &Value, keys: &[&str]) -> Option<i64> {
    token_field(token, keys).and_then(value_to_i64)
}

fn token_f64(token: &Value, keys: &[&str]) -> Option<f64> {
    token_field(token, keys).and_then(value_to_f64)
}

fn value_to_string(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                None
            } else {
                Some(trimmed.to_owned())
            }
        }
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn value_to_i64(value: &Value) -> Option<i64> {
    match value {
        Value::Number(n) => n.as_i64().or_else(|| n.as_f64().map(|v| v.round() as i64)),
        Value::String(s) => s.trim().parse::<i64>().ok().or_else(|| {
            s.trim()
                .parse::<f64>()
                .ok()
                .filter(|v| v.is_finite())
                .map(|v| v.round() as i64)
        }),
        _ => None,
    }
}

fn value_to_f64(value: &Value) -> Option<f64> {
    match value {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok().filter(|v| v.is_finite()),
        _ => None,
    }
}

fn is_valid_solana_pubkey(candidate: &str) -> bool {
    if !(32..=44).contains(&candidate.len()) {
        return false;
    }
    bs58::decode(candidate)
        .into_vec()
        .map(|bytes| bytes.len() == 32)
        .unwrap_or(false)
}

fn looks_like_evm_address(candidate: &str) -> bool {
    candidate.len() == 42
        && candidate.starts_with("0x")
        && candidate[2..].chars().all(|c| c.is_ascii_hexdigit())
}

fn is_valid_address(chain: &str, candidate: &str) -> bool {
    if chain == "sol" {
        is_valid_solana_pubkey(candidate)
    } else if chain.is_empty() {
        is_valid_solana_pubkey(candidate) || looks_like_evm_address(candidate)
    } else {
        !candidate.is_empty() && candidate.len() <= 128
    }
}

fn env_non_empty(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}

fn parse_ws_connected(value: &Value) -> Option<GmgnConnectionMeta> {
    if value.get("type").and_then(Value::as_str) != Some("connected") {
        return None;
    }
    let conn_id = value.get("conn_id").and_then(Value::as_str)?.to_owned();
    let rg = value.get("rg").and_then(Value::as_str)?.to_owned();
    Some(GmgnConnectionMeta { conn_id, rg })
}

fn parse_ws_error(value: &Value) -> Option<(Option<String>, Option<String>)> {
    if value.get("type").and_then(Value::as_str) != Some("error") {
        return None;
    }
    let code = value.get("code").and_then(value_to_string);
    let message = value
        .get("message")
        .and_then(Value::as_str)
        .map(str::to_owned);
    Some((code, message))
}

fn parse_heartbeat_client_ts(value: &Value) -> Option<i64> {
    if value.get("channel").and_then(Value::as_str) != Some("heartbeat") {
        return None;
    }
    let data = value.get("data")?;
    let item = data.as_array().and_then(|arr| arr.first()).unwrap_or(data);
    item.get("client_ts").and_then(value_to_i64)
}

/// GMGN HTTP snapshot client using browser TLS/HTTP2 emulation (`wreq` + BoringSSL)
/// so Cloudflare edge checks pass natively in Rust without spawning `curl`.
struct GmgnHttpClient {
    client: wreq::Client,
    http_base: String,
}

impl GmgnHttpClient {
    fn new(http_base: &str, proxy_url: Option<&str>) -> Result<Self> {
        let mut headers = http::HeaderMap::new();
        headers.insert("accept", HeaderValue::from_static("*/*"));
        headers.insert("origin", HeaderValue::from_static("https://gmgn.ai"));
        headers.insert("referer", HeaderValue::from_static("https://gmgn.ai/"));
        headers.insert("cache-control", HeaderValue::from_static("no-cache"));
        headers.insert("pragma", HeaderValue::from_static("no-cache"));
        headers.insert(
            "accept-language",
            HeaderValue::from_static(GMGN_DEFAULT_ACCEPT_LANGUAGE),
        );
        headers.insert(
            "content-type",
            HeaderValue::from_static("application/json"),
        );

        // Keep this close to the current Chrome release: GMGN's Cloudflare began rejecting
        // the Chrome131 profile in December 2026 while newer profiles still pass.
        let mut builder = wreq::Client::builder()
            .emulation(Emulation::Chrome149)
            .default_headers(headers)
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(20))
            .redirect(wreq::redirect::Policy::none());
        if let Some(proxy) = proxy_url.map(str::trim).filter(|s| !s.is_empty()) {
            builder =
                builder.proxy(wreq::Proxy::all(proxy).context("invalid GMGN HTTP proxy URL")?);
        }
        let client = builder
            .build()
            .context("failed to build GMGN HTTP client")?;

        Ok(Self {
            client,
            http_base: http_base.trim_end_matches('/').to_owned(),
        })
    }

    fn api_url(&self, api: GmgnApiVersion) -> String {
        format!("{}{}", self.http_base, api.path())
    }

    async fn fetch_snapshot(
        &self,
        query: &GmgnTrenchesQuery,
        api_mode: GmgnApiMode,
        meta: Option<&GmgnConnectionMeta>,
    ) -> Result<GmgnSnapshot> {
        let body = query.request_body(meta).to_string();
        let mut failures = Vec::new();
        for &api in api_mode.versions_for(&query.chain) {
            match self.try_api(api, &body, &query.chain, meta).await {
                Ok(snapshot) => return Ok(snapshot),
                Err(err) => {
                    debug!(
                        api = api.label(),
                        error = %format!("{err:#}"),
                        "GMGN trenches snapshot unavailable"
                    );
                    failures.push(format!("GMGN {} failed: {err:#}", api.label()));
                }
            }
        }
        bail!("{}", failures.join("; "))
    }

    async fn try_api(
        &self,
        api: GmgnApiVersion,
        body: &str,
        chain: &str,
        meta: Option<&GmgnConnectionMeta>,
    ) -> Result<GmgnSnapshot> {
        let (status, text) = self.post(api, body).await?;
        if status != 200 {
            bail!(
                "GMGN {} API returned HTTP {}: {}",
                api.path(),
                status,
                text.chars().take(300).collect::<String>()
            );
        }
        parse_trenches_snapshot_response(chain, api, &text, meta.map(|m| m.rg.as_str()))
    }

    async fn post(&self, api: GmgnApiVersion, body: &str) -> Result<(u16, String)> {
        let resp = self
            .client
            .post(self.api_url(api))
            .body(body.to_owned())
            .send()
            .await
            .with_context(|| format!("GMGN {} HTTP request failed", api.path()))?;
        let status = resp.status().as_u16();
        let text = resp.text().await.context("failed to read GMGN HTTP body")?;
        if matches!(status, 401 | 403) || is_cloudflare_challenge(&text) {
            bail!(
                "GMGN {} HTTP request rejected by Cloudflare (HTTP {})",
                api.path(),
                status
            );
        }
        Ok((status, text))
    }
}

fn is_cloudflare_challenge(body: &str) -> bool {
    let lower = body.to_ascii_lowercase();
    lower.contains("<title>just a moment") || lower.contains("attention required! | cloudflare")
}

/// Connect to GMGN's WS endpoint either directly or through an HTTP CONNECT proxy.
async fn connect_gmgn_ws(
    ws_url: &str,
    proxy_url: Option<&str>,
) -> Result<WebSocketStream<MaybeTlsStream<TcpStream>>> {
    init_crypto_provider();

    let parsed = Url::parse(ws_url.trim()).context("invalid GMGN WebSocket URL")?;
    if !matches!(parsed.scheme(), "ws" | "wss") {
        bail!(
            "unsupported GMGN WebSocket scheme '{}' (expected ws:// or wss://)",
            parsed.scheme()
        );
    }
    let host = parsed
        .host_str()
        .context("GMGN WebSocket URL is missing host")?;
    let port = parsed
        .port_or_known_default()
        .unwrap_or(if parsed.scheme() == "wss" { 443 } else { 80 });

    let tcp = if let Some(proxy) = proxy_url.map(str::trim).filter(|s| !s.is_empty()) {
        connect_via_http_proxy(proxy, host, port)
            .await
            .context("failed to open HTTP CONNECT tunnel for GMGN WebSocket")?
    } else {
        let stream =
            tokio::time::timeout(Duration::from_secs(15), TcpStream::connect((host, port)))
                .await
                .context("GMGN WebSocket TCP connect timed out")?
                .context("failed to establish TCP connection to GMGN WebSocket")?;
        let _ = stream.set_nodelay(true);
        stream
    };

    let mut request = ws_url
        .trim()
        .into_client_request()
        .context("failed to build GMGN WebSocket upgrade request")?;
    {
        let headers = request.headers_mut();
        headers.insert("Origin", HeaderValue::from_static("https://gmgn.ai"));
        headers.insert(
            "User-Agent",
            HeaderValue::from_static(GMGN_DEFAULT_USER_AGENT),
        );
        headers.insert(
            "Accept-Language",
            HeaderValue::from_static(GMGN_DEFAULT_ACCEPT_LANGUAGE),
        );
        headers.insert("Cache-Control", HeaderValue::from_static("no-cache"));
        headers.insert("Pragma", HeaderValue::from_static("no-cache"));
    }

    let (ws_stream, _response) = tokio::time::timeout(
        Duration::from_secs(15),
        client_async_tls_with_config(request, tcp, None, None),
    )
    .await
    .context("GMGN WebSocket TLS/upgrade handshake timed out")?
    .context("GMGN WebSocket TLS/upgrade handshake failed")?;

    Ok(ws_stream)
}

async fn wait_for_connected(
    ws: &mut WebSocketStream<MaybeTlsStream<TcpStream>>,
    timeout: Duration,
) -> Result<GmgnConnectionMeta> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            bail!("timed out waiting for GMGN connected frame");
        }
        match tokio::time::timeout(remaining, ws.next()).await {
            Err(_) => bail!("timed out waiting for GMGN connected frame"),
            Ok(Some(Ok(Message::Text(text)))) => {
                let Ok(value) = serde_json::from_str::<Value>(text.as_str()) else {
                    continue;
                };
                if let Some(meta) = parse_ws_connected(&value) {
                    return Ok(meta);
                }
                if let Some((code, message)) = parse_ws_error(&value) {
                    bail!(
                        "GMGN WebSocket error before subscribe: {} {}",
                        code.unwrap_or_default(),
                        message.unwrap_or_default()
                    );
                }
            }
            Ok(Some(Ok(Message::Ping(payload)))) => {
                ws.send(Message::Pong(payload))
                    .await
                    .context("failed to reply to GMGN WebSocket ping")?;
            }
            Ok(Some(Ok(Message::Close(frame)))) => {
                bail!("GMGN WebSocket closed before connected frame: {frame:?}");
            }
            Ok(Some(Ok(_))) => {}
            Ok(Some(Err(err))) => {
                bail!("GMGN WebSocket error before connected frame: {err}");
            }
            Ok(None) => bail!("GMGN WebSocket stream ended before connected frame"),
        }
    }
}

/// Run a GMGN trenches WebSocket stream until shutdown.
///
/// The flow mirrors GMGN's web worker:
/// 1. connect with browser-like query parameters,
/// 2. wait for the `connected` frame (`rg` + `conn_id`),
/// 3. fetch the `trenches_rank` snapshot (filter_id + version + initial tokens),
/// 4. subscribe to `trenches_delta` (v1) or `trs_delta` (v2),
/// 5. emit only tokens that were not present in the initial snapshot.
pub async fn run_gmgn_ws_stream(
    config: GmgnConfig,
    tx: mpsc::UnboundedSender<GmgnWsMessage>,
    telemetry_tx: Option<mpsc::UnboundedSender<SourceTelemetryEvent>>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let source_name = config.source_name.clone();
    let transport = "gmgn-ws";
    let ws_url = config.resolved_ws_url()?;
    let http = GmgnHttpClient::new(&config.http_base, config.proxy_url.as_deref())?;
    let mut known_tokens: HashMap<String, KnownToken> = HashMap::new();
    let mut backoff = Duration::from_millis(500);
    let max_backoff = Duration::from_secs(15);

    loop {
        if *shutdown.borrow() {
            return Ok(());
        }

        emit_status(&telemetry_tx, &source_name, transport, "connecting");
        info!(
            source = %source_name,
            ws_url = %ws_url,
            chain = %config.query.chain,
            api_mode = ?config.api_mode,
            via_proxy = config.proxy_url.is_some(),
            "connecting to GMGN trenches WebSocket..."
        );

        let mut ws = tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown) => return Ok(()),
            res = connect_gmgn_ws(&ws_url, config.proxy_url.as_deref()) => {
                match res {
                    Ok(ws) => ws,
                    Err(err) => {
                        emit_status(&telemetry_tx, &source_name, transport, "reconnecting");
                        error!(
                            source = %source_name,
                            error = %format!("{err:#}"),
                            retry_in = ?backoff,
                            "GMGN WebSocket connection failed; retrying"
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

        let connection = tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown) => return Ok(()),
            res = wait_for_connected(&mut ws, Duration::from_secs(15)) => res,
        };
        let connection = match connection {
            Ok(meta) => meta,
            Err(err) => {
                emit_status(&telemetry_tx, &source_name, transport, "reconnecting");
                error!(
                    source = %source_name,
                    error = %format!("{err:#}"),
                    retry_in = ?backoff,
                    "GMGN WebSocket did not become ready; retrying"
                );
                let _ = ws.close(None).await;
                if sleep_or_shutdown(backoff, &mut shutdown).await {
                    return Ok(());
                }
                backoff = (backoff * 2).min(max_backoff);
                continue;
            }
        };

        let snapshot = tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown) => return Ok(()),
            res = http.fetch_snapshot(&config.query, config.api_mode, Some(&connection)) => res,
        };
        let snapshot = match snapshot {
            Ok(snapshot) => snapshot,
            Err(err) => {
                emit_status(&telemetry_tx, &source_name, transport, "reconnecting");
                error!(
                    source = %source_name,
                    error = %format!("{err:#}"),
                    retry_in = ?backoff,
                    "GMGN snapshot fetch failed; retrying"
                );
                let _ = ws.close(None).await;
                if sleep_or_shutdown(backoff, &mut shutdown).await {
                    return Ok(());
                }
                backoff = (backoff * 2).min(max_backoff);
                continue;
            }
        };

        if snapshot.version.trim().is_empty() {
            emit_status(&telemetry_tx, &source_name, transport, "reconnecting");
            error!(
                source = %source_name,
                filter_id = %snapshot.filter_id,
                chain = %config.query.chain,
                "GMGN returned an empty snapshot version; check launchpad-platform/quote-address-type filters"
            );
            let _ = ws.close(None).await;
            if sleep_or_shutdown(backoff, &mut shutdown).await {
                return Ok(());
            }
            backoff = (backoff * 2).min(max_backoff);
            continue;
        }

        let rg = snapshot.rg.clone().unwrap_or_else(|| connection.rg.clone());
        let subscribe = build_subscribe_value(&snapshot, &config.query.chain, Some(&rg));
        let (mut write, mut read) = ws.split();
        if let Err(err) = write
            .send(Message::Text(subscribe.to_string().into()))
            .await
        {
            emit_status(&telemetry_tx, &source_name, transport, "reconnecting");
            error!(
                source = %source_name,
                error = %err,
                retry_in = ?backoff,
                "failed to send GMGN subscribe payload; retrying"
            );
            if sleep_or_shutdown(backoff, &mut shutdown).await {
                return Ok(());
            }
            backoff = (backoff * 2).min(max_backoff);
            continue;
        }

        // Snapshot tokens are the baseline. Tokens that arrive later via the
        // delta stream and were not in any previous snapshot are reported once.
        // If a previously announced token gained a translation while we were
        // disconnected, the refreshed snapshot is used to emit that translation.
        let snapshot_observed_instant = Instant::now();
        let (snapshot_wall_utc_ms, snapshot_received_at) = now_utc();
        let mut snapshot_translation_updates = Vec::new();
        for token in &snapshot.tokens {
            if let Some(known) = known_tokens.get_mut(&token.mint) {
                merge_missing_fields(&mut known.token, token);
                if merge_translation_fields(&mut known.token, token) && known.announced {
                    snapshot_translation_updates.push(known.token.clone());
                }
            } else {
                known_tokens.insert(
                    token.mint.clone(),
                    KnownToken {
                        token: token.clone(),
                        announced: false,
                    },
                );
            }
        }
        if !snapshot_translation_updates.is_empty()
            && tx
                .send(GmgnWsMessage {
                    source_name: source_name.clone(),
                    channel: snapshot.channel().to_owned(),
                    filter_id: snapshot.filter_id.clone(),
                    snapshot_version: snapshot.version.clone(),
                    observed_instant: snapshot_observed_instant,
                    wall_utc_ms: snapshot_wall_utc_ms,
                    received_at: snapshot_received_at,
                    event: GmgnEvent::TranslationUpdate,
                    tokens: snapshot_translation_updates,
                })
                .is_err()
        {
            return Ok(());
        }

        backoff = Duration::from_millis(500);
        emit_status(&telemetry_tx, &source_name, transport, "connected");
        info!(
            source = %source_name,
            channel = %snapshot.channel(),
            filter_id = %snapshot.filter_id,
            version = %snapshot.version,
            initial_tokens = snapshot.tokens.len(),
            "GMGN trenches WebSocket subscribed"
        );

        let mut heartbeat = tokio::time::interval_at(
            tokio::time::Instant::now() + Duration::from_secs(2),
            Duration::from_secs(GMGN_HEARTBEAT_INTERVAL_SECS),
        );
        let mut pending_heartbeat: Option<(i64, Instant)> = None;
        loop {
            tokio::select! {
                biased;
                _ = wait_for_shutdown(&mut shutdown) => {
                    let _ = write.close().await;
                    return Ok(());
                }
                _ = heartbeat.tick() => {
                    let now_ms = now_utc().0;
                    let payload = json!({
                        "action": "heartbeat",
                        "client_ts": now_ms,
                        "srv_ts": now_ms,
                    });
                    if let Err(err) = write.send(Message::Text(payload.to_string().into())).await {
                        warn!(source = %source_name, error = %err, "failed to send GMGN heartbeat; reconnecting");
                        break;
                    }
                    pending_heartbeat = Some((now_ms, Instant::now()));
                    debug!(source = %source_name, "sent GMGN heartbeat");
                }
                frame = read.next() => {
                    match frame {
                        Some(Ok(Message::Text(text))) => {
                            let observed_instant = Instant::now();
                            let (wall_utc_ms, received_at) = now_utc();
                            let raw = text.as_str();
                            let Ok(value) = serde_json::from_str::<Value>(raw) else {
                                debug!(source = %source_name, "ignored non-JSON GMGN frame");
                                continue;
                            };

                            if let Some(meta) = parse_ws_connected(&value) {
                                debug!(source = %source_name, conn_id = %meta.conn_id, rg = %meta.rg, "GMGN connection metadata refreshed");
                                continue;
                            }

                            if let Some((code, message)) = parse_ws_error(&value) {
                                let fatal = matches!(
                                    code.as_deref(),
                                    Some("version_too_old" | "invalid_filter_id" | "unknown_channel")
                                );
                                if fatal {
                                    emit_status(&telemetry_tx, &source_name, transport, "reconnecting");
                                }
                                error!(
                                    source = %source_name,
                                    code = %code.clone().unwrap_or_default(),
                                    message = %message.clone().unwrap_or_default(),
                                    fatal,
                                    "GMGN WebSocket error"
                                );
                                if fatal {
                                    break;
                                }
                                continue;
                            }

                            if let Some(client_ts) = parse_heartbeat_client_ts(&value) {
                                if let Some((sent_ts, sent_at)) = pending_heartbeat
                                    && sent_ts == client_ts
                                {
                                    pending_heartbeat = None;
                                    let rtt_ms = sent_at.elapsed().as_secs_f64() * 1000.0;
                                    emit_rtt(&telemetry_tx, &source_name, rtt_ms);
                                    debug!(source = %source_name, rtt_ms = format!("{rtt_ms:.1}"), "GMGN heartbeat RTT");
                                }
                                continue;
                            }

                            if value.get("channel").and_then(Value::as_str) == Some("ack") {
                                debug!(source = %source_name, "GMGN subscription acknowledged");
                                continue;
                            }

                            if value.get("channel").and_then(Value::as_str)
                                != Some(snapshot.channel())
                            {
                                continue;
                            }

                            emit_raw_event(&telemetry_tx, &source_name);
                            let records = extract_ws_token_records(&value, &config.query.chain);
                            if records.is_empty() {
                                continue;
                            }
                            let mut new_tokens = Vec::new();
                            let mut translation_updates = Vec::new();
                            for record in records {
                                if let Some(known) = known_tokens.get_mut(&record.mint) {
                                    merge_missing_fields(&mut known.token, &record);
                                    let translation_changed =
                                        merge_translation_fields(&mut known.token, &record);
                                    if known.announced && translation_changed {
                                        translation_updates.push(known.token.clone());
                                    }
                                } else {
                                    known_tokens.insert(
                                        record.mint.clone(),
                                        KnownToken {
                                            token: record.clone(),
                                            announced: true,
                                        },
                                    );
                                    new_tokens.push(record);
                                }
                            }
                            for (event, tokens) in [
                                (GmgnEvent::NewToken, new_tokens),
                                (GmgnEvent::TranslationUpdate, translation_updates),
                            ] {
                                if tokens.is_empty() {
                                    continue;
                                }
                                if tx
                                    .send(GmgnWsMessage {
                                        source_name: source_name.clone(),
                                        channel: snapshot.channel().to_owned(),
                                        filter_id: snapshot.filter_id.clone(),
                                        snapshot_version: snapshot.version.clone(),
                                        observed_instant,
                                        wall_utc_ms,
                                        received_at: received_at.clone(),
                                        event,
                                        tokens,
                                    })
                                    .is_err()
                                {
                                    return Ok(());
                                }
                            }
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            if let Err(err) = write.send(Message::Pong(payload)).await {
                                warn!(source = %source_name, error = %err, "failed to reply to GMGN WebSocket ping; reconnecting");
                                break;
                            }
                        }
                        Some(Ok(Message::Pong(_))) => {}
                        Some(Ok(Message::Close(frame))) => {
                            warn!(source = %source_name, frame = ?frame, "GMGN WebSocket closed by server; reconnecting");
                            break;
                        }
                        Some(Ok(_)) => {}
                        Some(Err(err)) => {
                            warn!(source = %source_name, error = %err, "GMGN WebSocket read error; reconnecting");
                            break;
                        }
                        None => {
                            warn!(source = %source_name, "GMGN WebSocket stream ended; reconnecting");
                            break;
                        }
                    }
                }
            }
        }

        emit_status(&telemetry_tx, &source_name, transport, "reconnecting");
        if sleep_or_shutdown(backoff, &mut shutdown).await {
            return Ok(());
        }
        backoff = (backoff * 2).min(max_backoff);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_mint(byte: u8) -> String {
        bs58::encode([byte; 32]).into_string()
    }

    fn sample_identity() -> GmgnIdentity {
        GmgnIdentity {
            device_id: "00000000-0000-4000-8000-000000000001".to_owned(),
            tab_id: "worker_0123456789ab".to_owned(),
            fp_did: "0123456789abcdef0123456789abcdef".to_owned(),
            client_id: "gmgn_web_test".to_owned(),
            from_app: "gmgn".to_owned(),
            app_ver: "test".to_owned(),
            tz_name: "Asia/Shanghai".to_owned(),
            tz_offset: 28_800,
            app_lang: "zh-CN".to_owned(),
            os: "web".to_owned(),
            uuid: "0123456789abcdef".to_owned(),
            reconnect: "0".to_owned(),
        }
    }

    #[test]
    fn builds_ws_url_with_browser_identity_params() {
        let url = build_gmgn_ws_url(GMGN_WS_URL, &sample_identity()).unwrap();
        assert!(url.starts_with("wss://ws.gmgn.ai/trs_ws?"));
        assert!(url.contains("device_id=00000000-0000-4000-8000-000000000001"));
        assert!(url.contains("tab_id=worker_0123456789ab"));
        assert!(url.contains("client_id=gmgn_web_test"));
        assert!(url.contains("tz_offset=28800"));
        assert!(url.contains("reconnect=0"));
    }

    #[test]
    fn auto_mode_uses_only_v1_on_solana_and_v2_then_v1_elsewhere() {
        use GmgnApiVersion::{V1, V2};
        assert_eq!(GmgnApiMode::Auto.versions_for("sol"), [V1]);
        assert_eq!(GmgnApiMode::Auto.versions_for("SOL"), [V1]);
        assert_eq!(GmgnApiMode::Auto.versions_for("bsc"), [V2, V1]);
        assert_eq!(GmgnApiMode::Auto.versions_for("robinhood"), [V2, V1]);
        assert_eq!(GmgnApiMode::V1.versions_for("bsc"), [V1]);
        assert_eq!(GmgnApiMode::V2.versions_for("sol"), [V2]);
    }

    /// Serve the trenches endpoints on localhost: `failing` answers HTTP 503, the other version
    /// answers with a valid snapshot. Returns the base URL and the request paths seen so far.
    async fn mock_trenches_api(
        failing: GmgnApiVersion,
    ) -> (String, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let paths = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = paths.clone();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let mut req = Vec::new();
                let mut buf = [0u8; 4096];
                loop {
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    req.extend_from_slice(&buf[..n]);
                    let text = String::from_utf8_lossy(&req).to_ascii_lowercase();
                    let complete = text.split_once("\r\n\r\n").is_some_and(|(head, body)| {
                        let len = head
                            .lines()
                            .find_map(|l| l.strip_prefix("content-length:"))
                            .and_then(|v| v.trim().parse::<usize>().ok())
                            .unwrap_or(0);
                        body.len() >= len
                    });
                    if n == 0 || complete {
                        break;
                    }
                }
                let head = String::from_utf8_lossy(&req).into_owned();
                let path = head.split_whitespace().nth(1).unwrap_or("").to_owned();
                let (status, body) = if path == failing.path() {
                    ("503 Service Unavailable", "unavailable")
                } else {
                    (
                        "200 OK",
                        r#"{"code":0,"data":[{"new_creation":{"filter_id":"f_nc_1","version":"C1","tokens":[]}}]}"#,
                    )
                };
                seen.lock().unwrap().push(path);
                let resp = format!(
                    "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });
        (base, paths)
    }

    fn local_http_client(http_base: String) -> GmgnHttpClient {
        GmgnHttpClient {
            client: wreq::Client::builder().no_proxy().build().unwrap(),
            http_base,
        }
    }

    #[tokio::test]
    async fn auto_mode_reports_solana_v1_failure_instead_of_using_v2() {
        let (base, paths) = mock_trenches_api(GmgnApiVersion::V1).await;
        let err = local_http_client(base)
            .fetch_snapshot(
                &GmgnTrenchesQuery::for_chain("sol"),
                GmgnApiMode::Auto,
                None,
            )
            .await
            .expect_err("a failed v1 request must not be hidden by the slow v2 feed");
        assert!(format!("{err:#}").contains("HTTP 503"), "{err:#}");
        assert_eq!(*paths.lock().unwrap(), [GMGN_TRENCHES_V1_PATH]);
    }

    #[tokio::test]
    async fn auto_mode_still_falls_back_to_v1_on_bsc() {
        let (base, paths) = mock_trenches_api(GmgnApiVersion::V2).await;
        let snapshot = local_http_client(base)
            .fetch_snapshot(
                &GmgnTrenchesQuery::for_chain("bsc"),
                GmgnApiMode::Auto,
                None,
            )
            .await
            .unwrap();
        assert_eq!(snapshot.filter_id, "f_nc_1");
        assert_eq!(
            *paths.lock().unwrap(),
            [GMGN_TRENCHES_V2_PATH, GMGN_TRENCHES_V1_PATH]
        );
    }

    #[test]
    fn query_body_contains_required_solana_filters() {
        let query = GmgnTrenchesQuery::sol_default();
        let body = query.request_body(None);
        assert_eq!(body["params"][0]["chain"], "sol");
        assert_eq!(body["params"][0]["new_creation"]["limit"], 60);
        assert_eq!(
            body["params"][0]["new_creation"]["launchpad_platform"],
            json!(["Pump.fun", "pump_mayhem"])
        );
        assert_eq!(
            body["params"][0]["new_creation"]["quote_address_type"][0],
            4
        );
        assert!(body["meta"].is_null());
    }

    #[test]
    fn parses_snapshot_metadata_and_tokens() {
        let mint_a = sample_mint(7);
        let mint_b = sample_mint(8);
        let body = format!(
            r#"{{
                "code": 0,
                "data": [{{
                    "chain": "sol",
                    "rg": "hk",
                    "new_creation": {{
                        "filter_id": "sol_nc_0123456789abcdef",
                        "version": "C788E2411CBAA850",
                        "tokens": [
                            {{"n":"sol","a":"{mint_a}","nm":"Alpha","s":"ALPHA","ts_n":"Alpha","ts_s":"ALPHA","ts_n_cn":"阿尔法","ts_s_cn":"阿尔法","ct":1797248822,"lpp":"Pump.fun","pg":0.12,"mc":1234.5,"lq":99.0,"hd":3}},
                            {{"n":"sol","a":"not-a-mint","nm":"Bad","s":"BAD"}},
                            {{"n":"sol","a":"{mint_b}","name":"Beta","symbol":"BETA","trans_name":"Beta","trans_symbol":"BETA","created_timestamp":1797248823000}}
                        ]
                    }}
                }}]
            }}"#
        );
        let snapshot =
            parse_trenches_snapshot_response("sol", GmgnApiVersion::V1, &body, None).unwrap();
        assert_eq!(snapshot.filter_id, "sol_nc_0123456789abcdef");
        assert_eq!(snapshot.version, "C788E2411CBAA850");
        assert_eq!(snapshot.rg.as_deref(), Some("hk"));
        assert_eq!(snapshot.tokens.len(), 2);
        assert_eq!(snapshot.tokens[0].mint, mint_a);
        assert_eq!(snapshot.tokens[0].name.as_deref(), Some("Alpha"));
        assert_eq!(snapshot.tokens[0].symbol.as_deref(), Some("ALPHA"));
        assert_eq!(snapshot.tokens[0].trans_name.as_deref(), Some("Alpha"));
        assert_eq!(snapshot.tokens[0].trans_symbol.as_deref(), Some("ALPHA"));
        assert_eq!(
            snapshot.tokens[0].trans_name_zhcn.as_deref(),
            Some("阿尔法")
        );
        assert_eq!(
            snapshot.tokens[0].trans_symbol_zhcn.as_deref(),
            Some("阿尔法")
        );
        assert_eq!(snapshot.tokens[0].created_timestamp, Some(1_797_248_822));
        assert_eq!(snapshot.tokens[0].holder_count, Some(3));
        assert_eq!(snapshot.tokens[1].mint, mint_b);
        assert_eq!(snapshot.tokens[1].trans_name.as_deref(), Some("Beta"));
        assert_eq!(snapshot.tokens[1].trans_symbol.as_deref(), Some("BETA"));
        assert_eq!(snapshot.tokens[1].created_timestamp, Some(1_797_248_823));
    }

    #[test]
    fn parses_emoji_translation_without_chinese_translation() {
        let mint = sample_mint(41);
        let body = format!(
            r#"{{
                "code": 0,
                "data": [{{
                    "chain": "sol",
                    "new_creation": {{
                        "filter_id": "sol_nc_0123456789abcdef",
                        "version": "C788E2411CBAA850",
                        "tokens": [
                            {{"n":"sol","a":"{mint}","nm":"👍","s":"👍","ts_n":"👍","ts_s":"👍"}}
                        ]
                    }}
                }}]
            }}"#
        );
        let snapshot =
            parse_trenches_snapshot_response("sol", GmgnApiVersion::V1, &body, None).unwrap();
        let token = &snapshot.tokens[0];
        assert_eq!(token.name.as_deref(), Some("👍"));
        assert_eq!(token.symbol.as_deref(), Some("👍"));
        assert_eq!(token.trans_name.as_deref(), Some("👍"));
        assert_eq!(token.trans_symbol.as_deref(), Some("👍"));
        // GMGN did not send a Chinese-specific translation for this emoji.
        assert_eq!(token.trans_name_zhcn, None);
        assert_eq!(token.trans_symbol_zhcn, None);
    }

    #[test]
    fn extracts_v2_style_delta_tokens() {
        let mint_a = sample_mint(11);
        let mint_b = sample_mint(12);
        let message = json!({
            "channel": "trenches_delta",
            "data": {
                "fid": "sol_nc_0123456789abcdef",
                "v": "C788E2411CBAA851",
                "t": [
                    {"c": "sol", "a": mint_a, "f": {"nm": "New Coin", "s": "NEW", "ts_n": "New Coin", "ts_s": "NEW", "ts_n_cn": "新币", "ts_s_cn": "新币", "ct": 1797249000, "mc": 12345.0, "hd": 7}},
                    {"c": "sol", "a": mint_b, "f": {"nm": "Old Coin", "s": "OLD"}}
                ]
            }
        });
        let records = extract_ws_token_records(&message, "sol");
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].mint, mint_a);
        assert_eq!(records[0].name.as_deref(), Some("New Coin"));
        assert_eq!(records[0].symbol.as_deref(), Some("NEW"));
        assert_eq!(records[0].trans_name.as_deref(), Some("New Coin"));
        assert_eq!(records[0].trans_symbol.as_deref(), Some("NEW"));
        assert_eq!(records[0].trans_name_zhcn.as_deref(), Some("新币"));
        assert_eq!(records[0].trans_symbol_zhcn.as_deref(), Some("新币"));
        assert_eq!(records[0].market_cap, Some(12345.0));
        assert_eq!(records[0].holder_count, Some(7));
        assert_eq!(records[1].mint, mint_b);
    }

    #[test]
    fn merges_legacy_additions_with_delta_fields() {
        let mint_a = sample_mint(21);
        let message = json!({
            "channel": "trs_delta",
            "data": {
                "a": [mint_a, "not-a-mint"],
                "fid": "rb_nc_0123456789abcdef",
                "t": [
                    {"c": "sol", "a": mint_a, "f": {"s": "MERGED", "nm": "Merged Coin"}}
                ]
            }
        });
        let records = extract_ws_token_records(&message, "sol");
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].mint, mint_a);
        assert_eq!(records[0].symbol.as_deref(), Some("MERGED"));
        assert_eq!(records[0].name.as_deref(), Some("Merged Coin"));
    }

    #[test]
    fn builds_subscription_payload() {
        let snapshot = GmgnSnapshot {
            chain: "sol".to_owned(),
            rg: Some("hk".to_owned()),
            filter_id: "sol_nc_0123456789abcdef".to_owned(),
            version: "C788E2411CBAA850".to_owned(),
            api: GmgnApiVersion::V1,
            tokens: Vec::new(),
        };
        let value = build_subscribe_value(&snapshot, "sol", Some("hk"));
        assert_eq!(value["action"], "subscribe");
        assert_eq!(value["channel"], "trenches_delta");
        assert_eq!(value["f"], "w");
        assert_eq!(value["id"], "sol_nc_0123456789abcdef");
        assert_eq!(value["rg"], "hk");
        assert_eq!(value["data"][0]["chain"], "sol");
        assert_eq!(value["data"][0]["version"], "C788E2411CBAA850");
    }

    #[test]
    fn log_entry_flattens_token_fields() {
        let entry = GmgnTokenLogEntry {
            received_at: "2026-12-14T06:32:33.123Z".to_owned(),
            source: "gmgn:sol".to_owned(),
            event: "new_token".to_owned(),
            channel: "trenches_delta".to_owned(),
            filter_id: Some("sol_nc_0123456789abcdef".to_owned()),
            snapshot_version: Some("C788E2411CBAA850".to_owned()),
            token: GmgnToken {
                chain: Some("sol".to_owned()),
                mint: sample_mint(31),
                name: Some("Test".to_owned()),
                symbol: Some("TST".to_owned()),
                trans_name: Some("测试".to_owned()),
                trans_symbol: Some("测试".to_owned()),
                trans_name_zhcn: Some("测试".to_owned()),
                trans_symbol_zhcn: Some("测试".to_owned()),
                launchpad_platform: Some("Pump.fun".to_owned()),
                created_timestamp: None,
                creator: None,
                progress: None,
                market_cap: None,
                liquidity: None,
                holder_count: None,
            },
        };
        let value = serde_json::to_value(&entry).unwrap();
        assert_eq!(value["event"], "new_token");
        assert_eq!(value["source"], "gmgn:sol");
        assert!(value["mint"].as_str().is_some());
        assert_eq!(value["trans_name"], "测试");
        assert_eq!(value["trans_name_zhcn"], "测试");
        assert!(value.get("token").is_none());
        assert!(value.get("created_timestamp").is_none());
    }

    #[test]
    fn parses_heartbeat_and_connected_frames() {
        let connected = json!({
            "type": "connected",
            "conn_id": "conn-1",
            "rg": "hk",
            "ts": 1797247280145_i64
        });
        let meta = parse_ws_connected(&connected).unwrap();
        assert_eq!(meta.conn_id, "conn-1");
        assert_eq!(meta.rg, "hk");

        let heartbeat = json!({
            "channel": "heartbeat",
            "conn_id": "conn-1",
            "data": [{"server_ts": 1797247287042_i64, "client_ts": 1797247286747_i64}]
        });
        assert_eq!(
            parse_heartbeat_client_ts(&heartbeat),
            Some(1_797_247_286_747)
        );
    }
    fn sample_token(mint: String) -> GmgnToken {
        GmgnToken {
            chain: Some("sol".to_owned()),
            mint,
            name: None,
            symbol: None,
            trans_name: None,
            trans_symbol: None,
            trans_name_zhcn: None,
            trans_symbol_zhcn: None,
            launchpad_platform: None,
            created_timestamp: None,
            creator: None,
            progress: None,
            market_cap: None,
            liquidity: None,
            holder_count: None,
        }
    }

    #[test]
    fn translation_fields_merge_and_report_one_change() {
        let mint = sample_mint(51);
        let mut existing = sample_token(mint.clone());
        existing.name = Some("Stormy Otter".to_owned());
        existing.symbol = Some("SOSTO".to_owned());

        let mut update = sample_token(mint);
        update.trans_name_zhcn = Some("风暴水獭".to_owned());
        update.trans_symbol_zhcn = Some("SOS代币".to_owned());

        assert!(merge_translation_fields(&mut existing, &update));
        assert_eq!(existing.name.as_deref(), Some("Stormy Otter"));
        assert_eq!(existing.trans_name_zhcn.as_deref(), Some("风暴水獭"));
        assert_eq!(existing.trans_symbol_zhcn.as_deref(), Some("SOS代币"));
        // Applying the same translation again must not produce a second event.
        assert!(!merge_translation_fields(&mut existing, &update));
    }

    #[test]
    fn message_log_entries_use_event_kind() {
        let token = sample_token(sample_mint(52));
        let message = GmgnWsMessage {
            source_name: "gmgn:sol".to_owned(),
            channel: "trenches_delta".to_owned(),
            filter_id: "sol_nc_0123456789abcdef".to_owned(),
            snapshot_version: "C788E2411CBAA850".to_owned(),
            observed_instant: Instant::now(),
            wall_utc_ms: 1_797_250_000_000,
            received_at: "2026-12-14T12:17:50.696Z".to_owned(),
            event: GmgnEvent::TranslationUpdate,
            tokens: vec![token],
        };
        let entries = message.log_entries();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].event, "translation_update");
        assert_eq!(entries[0].source, "gmgn:sol");
    }
    #[test]
    fn chain_presets_cover_bsc_and_robinhood() {
        let bsc = GmgnTrenchesQuery::for_chain("BSC");
        assert_eq!(bsc.chain, "bsc");
        assert!(bsc.launchpad_platforms.iter().any(|p| p == "fourmeme"));
        assert!(bsc.launchpad_platforms.iter().any(|p| p == "flap"));
        assert_eq!(
            bsc.quote_address_types,
            vec![6, 7, 1, 19, 16, 8, 3, 9, 10, 2, 17, 18, 27, 26, 0]
        );
        assert!(GmgnTrenchesQuery::has_chain_preset("bsc"));

        let robinhood = GmgnTrenchesQuery::for_chain("robinhood");
        assert_eq!(robinhood.chain, "robinhood");
        assert!(robinhood.launchpad_platforms.iter().any(|p| p == "pons_v3"));
        assert!(
            robinhood
                .launchpad_platforms
                .iter()
                .any(|p| p == "pool_uniswap_v4")
        );
        assert_eq!(robinhood.quote_address_types, vec![11, 20, 24, 12, 26, 0]);
        assert!(GmgnTrenchesQuery::has_chain_preset("robinhood"));

        assert!(!GmgnTrenchesQuery::has_chain_preset("unknown-chain"));
        let unknown = GmgnTrenchesQuery::for_chain("unknown-chain");
        assert!(unknown.launchpad_platforms.is_empty());
        assert!(unknown.quote_address_types.is_empty());

        let bsc_frame = json!({
            "data": {
                "t": [{
                    "c": "bsc",
                    "a": "0x06C7aaB740eab3F24acbc1137977ce3ac21b7777",
                    "f": { "nm": "TestBSC", "s": "TBSC", "lpp": "flap" }
                }]
            }
        });
        let parsed = extract_ws_token_records(&bsc_frame, "bsc");
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].mint, "0x06c7aab740eab3f24acbc1137977ce3ac21b7777");
    }
}
