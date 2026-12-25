use std::{
    collections::{BTreeSet, HashMap, HashSet},
    fmt::Write as _,
    path::Path,
    time::Instant,
};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use crate::core::{now_rfc3339_millis, now_utc};

/// Median delay behind block time above which a source is reported as lagging. Healthy BSC
/// nodes measured 0.4-0.8 s (1.5 s at most), a lagging route 6-15 s.
const BLOCK_LAG_WARNING_MS: f64 = 3_000.0;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservationMeta {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub slot: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signature: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instruction: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub okx_send_timestamp_ms: Option<i64>,
    /// True when observed pre-execution (e.g. raw UDP shreds) without transaction status meta.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pre_exec: bool,
    /// Launchpad label in the reporting source's own terms: a plain name from on-chain sources
    /// and GMGN (`pump.fun`, `flap`, ...), `okx:<protoId>` from OKX. Only used to decide which
    /// tokens a source can be expected to deliver.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub launchpad: Option<String>,
}

/// Runtime telemetry updates emitted by Geyser gRPC, Solana RPC WS, UDP shred, and WS workers.
#[derive(Debug, Clone)]
pub enum SourceTelemetryEvent {
    Status {
        source: String,
        transport: String,
        status: String,
    },
    RawEvent {
        source: String,
    },
    RawEventBatch {
        source: String,
        count: usize,
    },
    RttMs {
        source: String,
        rtt_ms: f64,
    },
}

#[derive(Debug, Clone)]
struct SourceRuntimeState {
    transport: String,
    status: String,
    raw_events: usize,
    rtt_samples_ms: Vec<f64>,
    block_lag_samples_ms: Vec<f64>,
}

impl SourceRuntimeState {
    fn block_lag_p50_ms(&self) -> Option<f64> {
        let mut sorted = self.block_lag_samples_ms.clone();
        sorted.sort_by(|a, b| a.total_cmp(b));
        (!sorted.is_empty()).then(|| nearest_rank_percentile(&sorted, 50))
    }
}

impl Default for SourceRuntimeState {
    fn default() -> Self {
        Self {
            transport: "unknown".to_owned(),
            status: "idle".to_owned(),
            raw_events: 0,
            rtt_samples_ms: Vec::new(),
            block_lag_samples_ms: Vec::new(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct FirstSeen {
    pub instant: Instant,
    pub wall_utc_ms: i64,
    pub wall_utc_rfc3339: String,
    pub meta: ObservationMeta,
}

#[derive(Debug, Clone)]
pub struct LiveDelta {
    pub earlier_source: String,
    pub delta_ms: f64,
}

#[derive(Debug, Clone)]
pub struct RecordOutcome {
    pub is_first_overall: bool,
    pub deltas_vs_existing: Vec<LiveDelta>,
}

fn is_zero(v: &usize) -> bool {
    *v == 0
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SourceStats {
    pub source: String,
    pub transport: String,
    pub status: String,
    pub raw_events: usize,
    pub total_seen: usize,
    pub unique_only: usize,
    /// Mints observed by this source that were ONLY seen by pre-execution sources (never confirmed
    /// by any executed source such as Yellowstone gRPC, Solana RPC WS, OKX, or GMGN).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub unconfirmed_only: usize,
    /// Tokens this source did not deliver although it covers their launchpad (or the launchpad
    /// is unknown).
    pub missed: usize,
    /// Tokens this source did not deliver from launchpads it does not cover; not counted as missed.
    #[serde(default)]
    pub other_launchpads: usize,
    /// `total_seen / (total_seen + missed)`.
    pub coverage_pct: f64,
    pub rtt_samples: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rtt_min_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rtt_p50_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rtt_avg_ms: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rtt_max_ms: Option<f64>,
    /// Median of arrival time minus block time, for sources that report block times.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub block_lag_p50_ms: Option<f64>,
}

impl SourceStats {
    /// The median delay behind block time when it is large enough to distort the comparison.
    pub fn excessive_block_lag_ms(&self) -> Option<f64> {
        self.block_lag_p50_ms
            .filter(|ms| *ms >= BLOCK_LAG_WARNING_MS)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PairwiseStats {
    pub source_a: String,
    pub source_b: String,
    pub label: String,
    pub n: usize,
    pub a_first: usize,
    pub b_first: usize,
    pub ties: usize,
    pub a_win_rate_pct: f64,
    pub b_win_rate_pct: f64,
    pub min_ms: f64,
    pub p25_ms: f64,
    pub p50_ms: f64,
    pub p75_ms: f64,
    pub p90_ms: f64,
    pub max_ms: f64,
    pub avg_ms: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TokenSourceArrival {
    pub source: String,
    pub observed_at: String,
    pub delta_from_first_ms: f64,
    pub is_fastest: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub okx_send_timestamp_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pre_exec: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TokenArrivalRow {
    pub mint: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub slot: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instruction: Option<String>,
    pub first_seen_at: String,
    pub fastest_source: String,
    /// True when every observation for this mint came from pre-execution (e.g. raw UDP shreds)
    /// sources with no confirmed/executed confirmation in the measurement window.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unconfirmed_only: bool,
    /// Launchpad labels reported for this token by any source.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub launchpads: Vec<String>,
    pub arrivals: Vec<TokenSourceArrival>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BenchmarkSummary {
    pub generated_at: String,
    pub elapsed_secs: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proxy_display: Option<String>,
    pub total_unique_mints: usize,
    /// Tokens left out because their block predates the run, so only a late source could
    /// still deliver them.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub ignored_pre_run: usize,
    pub sources: Vec<SourceStats>,
    pub pairwise: Vec<PairwiseStats>,
    pub okx_send_timestamp_vs_observation: Vec<PairwiseStats>,
    pub tokens: Vec<TokenArrivalRow>,
}

/// Single-clock (`std::time::Instant`) multi-source first-seen tracker.
pub struct LatencyTracker {
    started_at: Instant,
    started_wall_utc_ms: i64,
    proxy_display: Option<String>,
    sources: Vec<String>,
    runtime_state: HashMap<String, SourceRuntimeState>,
    per_mint: HashMap<String, HashMap<String, FirstSeen>>,
    subscribed_launchpads: HashMap<String, Vec<&'static str>>,
    pre_run_mints: HashSet<String>,
}

fn launchpad_labels(observations: &HashMap<String, FirstSeen>) -> BTreeSet<&str> {
    observations
        .values()
        .filter_map(|o| o.meta.launchpad.as_deref())
        .collect()
}

impl LatencyTracker {
    pub fn new(initial_sources: Vec<String>) -> Self {
        let mut sources = Vec::new();
        for s in initial_sources {
            if !sources.contains(&s) {
                sources.push(s);
            }
        }
        Self {
            started_at: Instant::now(),
            started_wall_utc_ms: now_utc().0,
            proxy_display: None,
            sources,
            runtime_state: HashMap::new(),
            per_mint: HashMap::new(),
            subscribed_launchpads: HashMap::new(),
            pre_run_mints: HashSet::new(),
        }
    }

    pub fn set_proxy_display(&mut self, masked: Option<String>) {
        self.proxy_display = masked;
    }

    pub fn register_source(&mut self, source: &str) {
        if !self.sources.iter().any(|s| s == source) {
            self.sources.push(source.to_owned());
        }
    }

    pub fn set_source_transport(&mut self, source: &str, transport: &str) {
        self.register_source(source);
        let state = self.runtime_state.entry(source.to_owned()).or_default();
        state.transport = transport.to_owned();
    }

    /// Declare the launchpads a source subscribes to, so that delivering none of a launchpad's
    /// tokens still counts as missing them.
    pub fn set_source_launchpads(&mut self, source: &str, launchpads: &[&'static str]) {
        self.register_source(source);
        self.subscribed_launchpads
            .insert(source.to_owned(), launchpads.to_vec());
    }

    /// Count the tokens `source` did not deliver whose launchpad it does not cover.
    ///
    /// A source covers the launchpads it subscribes to plus every label seen on a token it did
    /// deliver; the latter links the sources' different names for one launchpad. Doubtful cases
    /// stay "missed": tokens without any label, and everything when the source delivered nothing.
    fn count_other_launchpads(&self, source: &str) -> usize {
        let mut covered: BTreeSet<&str> = BTreeSet::new();
        let mut delivered_any = false;
        for obs_map in self.per_mint.values() {
            if obs_map.contains_key(source) {
                delivered_any = true;
                covered.extend(launchpad_labels(obs_map));
            }
        }
        if !delivered_any {
            return 0;
        }
        if let Some(subscribed) = self.subscribed_launchpads.get(source) {
            covered.extend(subscribed);
        }
        self.per_mint
            .values()
            .filter(|obs_map| !obs_map.contains_key(source))
            .map(launchpad_labels)
            .filter(|labels| !labels.is_empty() && labels.is_disjoint(&covered))
            .count()
    }

    pub fn apply_telemetry(&mut self, ev: SourceTelemetryEvent) {
        match ev {
            SourceTelemetryEvent::Status {
                source,
                transport,
                status,
            } => {
                self.register_source(&source);
                let state = self.runtime_state.entry(source).or_default();
                state.transport = transport;
                state.status = status;
            }
            SourceTelemetryEvent::RawEvent { source } => {
                self.register_source(&source);
                let state = self.runtime_state.entry(source).or_default();
                state.raw_events += 1;
            }
            SourceTelemetryEvent::RawEventBatch { source, count } => {
                if count > 0 {
                    self.register_source(&source);
                    let state = self.runtime_state.entry(source).or_default();
                    state.raw_events += count;
                }
            }
            SourceTelemetryEvent::RttMs { source, rtt_ms } => {
                if rtt_ms.is_finite() && rtt_ms >= 0.0 {
                    self.register_source(&source);
                    let state = self.runtime_state.entry(source).or_default();
                    state.rtt_samples_ms.push(rtt_ms);
                }
            }
        }
    }

    /// Note the block time (Unix seconds) of a token delivered by `source`. Call before `record`.
    ///
    /// A token whose block predates the run is dropped from the comparison for every source:
    /// the others may have reported it before the run began, so its absence there is no miss and
    /// its arrival says nothing about speed. Returns `true` in that case. Block times are whole
    /// seconds, so a token from the second the run started in is kept.
    pub fn note_block_time(
        &mut self,
        source: &str,
        mint: &str,
        block_timestamp_secs: u64,
        wall_utc_ms: i64,
    ) -> bool {
        self.register_source(source);
        let block_secs = i64::try_from(block_timestamp_secs).unwrap_or(i64::MAX);
        let state = self.runtime_state.entry(source.to_owned()).or_default();
        state
            .block_lag_samples_ms
            .push(wall_utc_ms.saturating_sub(block_secs.saturating_mul(1000)) as f64);

        let pre_run = block_secs < self.started_wall_utc_ms.div_euclid(1000);
        if pre_run {
            self.per_mint.remove(mint);
            self.pre_run_mints.insert(mint.to_owned());
        }
        pre_run
    }

    /// Record a `(source, mint)` observation using the shared process monotonic clock.
    ///
    /// When `allow_new_mints` is `false` (used during post-duration grace drain),
    /// observations for mints not already seen by another source are ignored.
    /// Returns `None` if `(source, mint)` was already recorded, skipped by grace mode, or the
    /// token predates the run (see [`Self::note_block_time`]).
    #[allow(clippy::too_many_arguments)]
    pub fn record(
        &mut self,
        source: &str,
        mint: &str,
        instant: Instant,
        wall_utc_ms: i64,
        wall_utc_rfc3339: String,
        meta: ObservationMeta,
        allow_new_mints: bool,
    ) -> Option<RecordOutcome> {
        self.register_source(source);

        if self.pre_run_mints.contains(mint)
            || (!allow_new_mints && !self.per_mint.contains_key(mint))
        {
            return None;
        }

        let entry = self.per_mint.entry(mint.to_owned()).or_default();
        if entry.contains_key(source) {
            return None;
        }

        let is_first_overall = entry.is_empty();
        let mut deltas_vs_existing: Vec<LiveDelta> = entry
            .iter()
            .map(|(other_src, other_obs)| LiveDelta {
                earlier_source: other_src.clone(),
                delta_ms: signed_delta_ms(other_obs.instant, instant),
            })
            .collect();
        deltas_vs_existing.sort_by(|a, b| a.earlier_source.cmp(&b.earlier_source));

        entry.insert(
            source.to_owned(),
            FirstSeen {
                instant,
                wall_utc_ms,
                wall_utc_rfc3339,
                meta,
            },
        );

        Some(RecordOutcome {
            is_first_overall,
            deltas_vs_existing,
        })
    }

    pub fn unique_mints(&self) -> usize {
        self.per_mint.len()
    }

    pub fn summarize(&self) -> BenchmarkSummary {
        let elapsed_secs = self.started_at.elapsed().as_secs_f64();
        let total_unique_mints = self.per_mint.len();

        let sources: Vec<SourceStats> = self
            .sources
            .iter()
            .map(|src| {
                let mut total_seen = 0usize;
                let mut unique_only = 0usize;
                let mut unconfirmed_only = 0usize;
                for obs_map in self.per_mint.values() {
                    if let Some(obs) = obs_map.get(src) {
                        total_seen += 1;
                        if obs_map.len() == 1 {
                            unique_only += 1;
                        }
                        if obs.meta.pre_exec && obs_map.values().all(|o| o.meta.pre_exec) {
                            unconfirmed_only += 1;
                        }
                    }
                }
                let other_launchpads = self.count_other_launchpads(src);
                let expected = total_unique_mints.saturating_sub(other_launchpads);
                let missed = expected.saturating_sub(total_seen);
                let coverage_pct = if expected > 0 {
                    (total_seen as f64 / expected as f64) * 100.0
                } else {
                    0.0
                };
                let state = self.runtime_state.get(src);
                let (rtt_samples, rtt_min_ms, rtt_p50_ms, rtt_avg_ms, rtt_max_ms) = state
                    .filter(|s| !s.rtt_samples_ms.is_empty())
                    .map(|s| {
                        let mut sorted = s.rtt_samples_ms.clone();
                        sorted.sort_by(|a, b| a.total_cmp(b));
                        let n = sorted.len();
                        let sum: f64 = sorted.iter().sum();
                        (
                            n,
                            Some(sorted[0]),
                            Some(nearest_rank_percentile(&sorted, 50)),
                            Some(sum / n as f64),
                            Some(sorted[n - 1]),
                        )
                    })
                    .unwrap_or((0, None, None, None, None));

                SourceStats {
                    source: src.clone(),
                    transport: state
                        .map(|s| s.transport.clone())
                        .unwrap_or_else(|| default_transport_label(src).to_owned()),
                    status: state
                        .map(|s| s.status.clone())
                        .unwrap_or_else(|| "idle".to_owned()),
                    raw_events: state.map(|s| s.raw_events).unwrap_or(total_seen),
                    total_seen,
                    unique_only,
                    unconfirmed_only,
                    missed,
                    other_launchpads,
                    coverage_pct,
                    rtt_samples,
                    rtt_min_ms,
                    rtt_p50_ms,
                    rtt_avg_ms,
                    rtt_max_ms,
                    block_lag_p50_ms: state.and_then(SourceRuntimeState::block_lag_p50_ms),
                }
            })
            .collect();

        let geyser_sources: Vec<&str> = self
            .sources
            .iter()
            .filter(|s| !is_okx_source(s))
            .map(String::as_str)
            .collect();
        let okx_sources: Vec<&str> = self
            .sources
            .iter()
            .filter(|s| is_okx_source(s))
            .map(String::as_str)
            .collect();

        let mut ordered_pairs: Vec<(&str, &str)> = Vec::new();
        // 1. OKX - each Geyser (source_a = geyser, source_b = okx)
        for &okx in &okx_sources {
            for &geyser in &geyser_sources {
                ordered_pairs.push((geyser, okx));
            }
        }
        // 2. Geyser_B - Geyser_A
        for i in 0..geyser_sources.len() {
            for j in (i + 1)..geyser_sources.len() {
                ordered_pairs.push((geyser_sources[i], geyser_sources[j]));
            }
        }
        // 3. OKX_B - OKX_A (e.g. iprivate - ipublic)
        for i in 0..okx_sources.len() {
            for j in (i + 1)..okx_sources.len() {
                ordered_pairs.push((okx_sources[i], okx_sources[j]));
            }
        }

        let mut pairwise = Vec::new();
        for (src_a, src_b) in ordered_pairs {
            let mut deltas = Vec::new();
            for obs_map in self.per_mint.values() {
                if let (Some(a), Some(b)) = (obs_map.get(src_a), obs_map.get(src_b)) {
                    deltas.push(signed_delta_ms(a.instant, b.instant));
                }
            }
            if let Some(stats) = compute_pairwise_from_deltas(
                src_a,
                src_b,
                format!("{src_b} - {src_a}"),
                &deltas,
            ) {
                pairwise.push(stats);
            }
        }

        let mut okx_send_timestamp_vs_observation = Vec::new();
        for &okx in &okx_sources {
            for &other in &geyser_sources {
                let mut deltas = Vec::new();
                for obs_map in self.per_mint.values() {
                    if let (Some(g_obs), Some(o_obs)) = (obs_map.get(other), obs_map.get(okx))
                        && let Some(send_ms) = o_obs.meta.okx_send_timestamp_ms
                    {
                        deltas.push((send_ms - g_obs.wall_utc_ms) as f64);
                    }
                }
                if let Some(stats) = compute_pairwise_from_deltas(
                    other,
                    okx,
                    format!("{okx}[sendTimestamp] - {other}"),
                    &deltas,
                ) {
                    okx_send_timestamp_vs_observation.push(stats);
                }
            }

            let mut delivery_deltas = Vec::new();
            for obs_map in self.per_mint.values() {
                if let Some(o_obs) = obs_map.get(okx)
                    && let Some(send_ms) = o_obs.meta.okx_send_timestamp_ms
                {
                    delivery_deltas.push((o_obs.wall_utc_ms - send_ms) as f64);
                }
            }
            if let Some(stats) = compute_pairwise_from_deltas(
                &format!("{okx}[sendTimestamp]"),
                okx,
                format!("{okx} - {okx}[sendTimestamp]"),
                &delivery_deltas,
            ) {
                okx_send_timestamp_vs_observation.push(stats);
            }
        }

        let mut token_entries: Vec<(Instant, TokenArrivalRow)> = self
            .per_mint
            .iter()
            .filter_map(|(mint, obs_map)| {
                let (fastest_src, fastest_obs) = obs_map
                    .iter()
                    .min_by(|(s1, o1), (s2, o2)| {
                        o1.instant.cmp(&o2.instant).then_with(|| s1.cmp(s2))
                    })?;

                let mut symbol: Option<String> = None;
                let mut name: Option<String> = None;
                let mut slot: Option<u64> = None;
                let mut instruction: Option<String> = None;

                for src in &self.sources {
                    if let Some(obs) = obs_map.get(src) {
                        if slot.is_none() {
                            slot = obs.meta.slot;
                        }
                        if instruction.is_none() {
                            instruction = obs.meta.instruction.clone();
                        }
                        if symbol.is_none() {
                            symbol = obs.meta.symbol.clone();
                        }
                        if name.is_none() {
                            name = obs.meta.name.clone();
                        }
                    }
                }

                let unconfirmed_only = obs_map.values().all(|o| o.meta.pre_exec);
                let mut arrivals = Vec::new();
                for src in &self.sources {
                    if let Some(obs) = obs_map.get(src) {
                        let delta_from_first_ms =
                            signed_delta_ms(fastest_obs.instant, obs.instant).max(0.0);
                        arrivals.push(TokenSourceArrival {
                            source: src.clone(),
                            observed_at: obs.wall_utc_rfc3339.clone(),
                            delta_from_first_ms,
                            is_fastest: obs.instant == fastest_obs.instant,
                            okx_send_timestamp_ms: obs.meta.okx_send_timestamp_ms,
                            pre_exec: obs.meta.pre_exec,
                        });
                    }
                }

                Some((
                    fastest_obs.instant,
                    TokenArrivalRow {
                        mint: mint.clone(),
                        symbol,
                        name,
                        slot,
                        instruction,
                        first_seen_at: fastest_obs.wall_utc_rfc3339.clone(),
                        fastest_source: fastest_src.clone(),
                        unconfirmed_only,
                        launchpads: launchpad_labels(obs_map)
                            .into_iter()
                            .map(str::to_owned)
                            .collect(),
                        arrivals,
                    },
                ))
            })
            .collect();

        token_entries.sort_by(|(t1, r1), (t2, r2)| t1.cmp(t2).then_with(|| r1.mint.cmp(&r2.mint)));
        let tokens = token_entries.into_iter().map(|(_, row)| row).collect();

        BenchmarkSummary {
            generated_at: now_rfc3339_millis(),
            elapsed_secs,
            proxy_display: self.proxy_display.clone(),
            total_unique_mints,
            ignored_pre_run: self.pre_run_mints.len(),
            sources,
            pairwise,
            okx_send_timestamp_vs_observation,
            tokens,
        }
    }
}

fn is_okx_source(source: &str) -> bool {
    source.starts_with("okx:")
}

fn default_transport_label(source: &str) -> &'static str {
    if is_okx_source(source) {
        "okx-ws"
    } else if source.starts_with("gmgn:") {
        "gmgn-ws"
    } else if source.starts_with("shred:") {
        "shred-udp"
    } else if source.starts_with("bsc:") || source.starts_with("rpc:") {
        "bsc-rpc-ws"
    } else {
        "yellowstone-grpc"
    }
}

/// Signed monotonic delta `b - a` in milliseconds.
///
/// Positive means `a` arrived earlier than `b`.
pub fn signed_delta_ms(a: Instant, b: Instant) -> f64 {
    if b >= a {
        b.duration_since(a).as_secs_f64() * 1000.0
    } else {
        -(a.duration_since(b).as_secs_f64() * 1000.0)
    }
}

/// Nearest-rank percentile (`p` in `1..=100`) on a non-empty sorted slice.
pub fn nearest_rank_percentile(sorted: &[f64], p: usize) -> f64 {
    debug_assert!(!sorted.is_empty());
    let n = sorted.len();
    let idx = (p * n).div_ceil(100).saturating_sub(1).min(n - 1);
    sorted[idx]
}

/// Compute nearest-rank latency statistics from signed deltas (`source_b - source_a` in ms).
pub fn compute_pairwise_from_deltas(
    source_a: &str,
    source_b: &str,
    label: String,
    deltas: &[f64],
) -> Option<PairwiseStats> {
    if deltas.is_empty() {
        return None;
    }

    let mut sorted = deltas.to_vec();
    sorted.sort_by(|x, y| x.total_cmp(y));

    let n = sorted.len();
    let mut a_first = 0usize;
    let mut b_first = 0usize;
    let mut ties = 0usize;
    let mut sum = 0.0f64;

    for &d in &sorted {
        sum += d;
        if d > 0.0 {
            a_first += 1;
        } else if d < 0.0 {
            b_first += 1;
        } else {
            ties += 1;
        }
    }

    let nf = n as f64;
    Some(PairwiseStats {
        source_a: source_a.to_owned(),
        source_b: source_b.to_owned(),
        label,
        n,
        a_first,
        b_first,
        ties,
        a_win_rate_pct: (a_first as f64 / nf) * 100.0,
        b_win_rate_pct: (b_first as f64 / nf) * 100.0,
        min_ms: sorted[0],
        p25_ms: nearest_rank_percentile(&sorted, 25),
        p50_ms: nearest_rank_percentile(&sorted, 50),
        p75_ms: nearest_rank_percentile(&sorted, 75),
        p90_ms: nearest_rank_percentile(&sorted, 90),
        max_ms: sorted[n - 1],
        avg_ms: sum / nf,
    })
}

/// Plain-text caveats about data quality, shared by the Markdown and HTML reports.
pub fn data_quality_notes(summary: &BenchmarkSummary) -> Vec<String> {
    let mut notes: Vec<String> = summary
        .sources
        .iter()
        .filter_map(|s| {
            s.excessive_block_lag_ms().map(|ms| {
                format!(
                    "Warning: {} runs {:.1} s behind block time (median). Its node or route is lagging, or this machine's clock is wrong; do not use its latency numbers.",
                    s.source,
                    ms / 1000.0
                )
            })
        })
        .collect();
    if summary.ignored_pre_run > 0 {
        notes.push(format!(
            "Note: {} token(s) created before the run started were ignored.",
            summary.ignored_pre_run
        ));
    }
    notes
}

/// Format a [`BenchmarkSummary`] as readable Markdown / ASCII tables.
pub fn format_summary_markdown(summary: &BenchmarkSummary) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "\n=== Speedtrench Latency Comparison Summary ({:.1}s, {} unique mints{}) ===",
        summary.elapsed_secs,
        summary.total_unique_mints,
        summary
            .proxy_display
            .as_deref()
            .map(|p| format!(", proxy: {p}"))
            .unwrap_or_default()
    );

    let _ = writeln!(out, "\n### Per-Source Status, RTT & Coverage");
    let _ = writeln!(
        out,
        "| Source | Transport | Status | Events | Seen | Unique | Missed | Other Launchpads | Coverage | RTT P50 (ms) |"
    );
    let _ = writeln!(
        out,
        "| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    );
    for s in &summary.sources {
        let rtt_text = s
            .rtt_p50_ms
            .map(|v| format!("{v:.1} (n={})", s.rtt_samples))
            .unwrap_or_else(|| "—".to_owned());
        let _ = writeln!(
            out,
            "| {} | {} | {} | {} | {} | {} | {} | {} | {:.1}% | {} |",
            s.source,
            s.transport,
            s.status,
            s.raw_events,
            s.total_seen,
            s.unique_only,
            s.missed,
            s.other_launchpads,
            s.coverage_pct,
            rtt_text
        );
    }
    for note in data_quality_notes(summary) {
        let _ = writeln!(out, "\n> {note}");
    }
    if summary.sources.iter().any(|s| s.other_launchpads > 0) {
        let _ = writeln!(
            out,
            "\n> Note: \"Other Launchpads\" counts tokens from launchpads a source does not cover. They are not missed and do not lower its coverage."
        );
    }

    let has_pre_exec = summary.sources.iter().any(|s| s.transport == "shred-udp")
        || summary.tokens.iter().any(|t| t.unconfirmed_only);
    if has_pre_exec {
        let unconfirmed_mints = summary.tokens.iter().filter(|t| t.unconfirmed_only).count();
        let _ = writeln!(
            out,
            "\n> Note: `shred-udp` parses raw pre-execution transactions without tx status (`pre_exec: true`). Unconfirmed-only mints (seen only by pre-exec sources): {} / {}.",
            unconfirmed_mints, summary.total_unique_mints
        );
    }

    let _ = writeln!(
        out,
        "\n### Pairwise Arrival Latency (Monotonic Clock, B - A in ms; positive => A faster)"
    );
    if summary.pairwise.is_empty() {
        let _ = writeln!(out, "_No overlapping mints observed across source pairs._");
    } else {
        write_pairwise_table(&mut out, &summary.pairwise);
    }

    if !summary.okx_send_timestamp_vs_observation.is_empty() {
        let _ = writeln!(
            out,
            "\n### OKX sendTimestamp vs Observation (Wall-Clock UTC, ms)"
        );
        write_pairwise_table(&mut out, &summary.okx_send_timestamp_vs_observation);
    }

    out
}

fn write_pairwise_table(out: &mut String, rows: &[PairwiseStats]) {
    let _ = writeln!(
        out,
        "| Comparison (B - A) | N | A Faster | B Faster | Ties | Min | P25 | P50 | P75 | P90 | Max | Avg |"
    );
    let _ = writeln!(
        out,
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    );
    for p in rows {
        let _ = writeln!(
            out,
            "| {} | {} | {} ({:.1}%) | {} ({:.1}%) | {} | {:+.1} | {:+.1} | {:+.1} | {:+.1} | {:+.1} | {:+.1} | {:+.1} |",
            p.label,
            p.n,
            p.a_first,
            p.a_win_rate_pct,
            p.b_first,
            p.b_win_rate_pct,
            p.ties,
            p.min_ms,
            p.p25_ms,
            p.p50_ms,
            p.p75_ms,
            p.p90_ms,
            p.max_ms,
            p.avg_ms,
        );
    }
}

pub fn write_summary_json(summary: &BenchmarkSummary, path: &Path) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create directory {}", parent.display()))?;
    }
    let json = serde_json::to_string_pretty(summary).context("failed to serialize summary JSON")?;
    std::fs::write(path, json)
        .with_context(|| format!("failed to write summary JSON to {}", path.display()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn nearest_rank_percentiles_match_definition() {
        assert_eq!(nearest_rank_percentile(&[42.0], 25), 42.0);
        assert_eq!(nearest_rank_percentile(&[42.0], 90), 42.0);

        let four = [10.0, 20.0, 30.0, 40.0];
        assert_eq!(nearest_rank_percentile(&four, 25), 10.0);
        assert_eq!(nearest_rank_percentile(&four, 50), 20.0);
        assert_eq!(nearest_rank_percentile(&four, 75), 30.0);
        assert_eq!(nearest_rank_percentile(&four, 90), 40.0);

        let ten = [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0];
        assert_eq!(nearest_rank_percentile(&ten, 25), 3.0);
        assert_eq!(nearest_rank_percentile(&ten, 50), 5.0);
        assert_eq!(nearest_rank_percentile(&ten, 75), 8.0);
        assert_eq!(nearest_rank_percentile(&ten, 90), 9.0);
    }

    #[test]
    fn tracker_computes_pairwise_win_rates_missed_rtt_and_grace_filtering() {
        let mut tracker = LatencyTracker::new(vec![
            "geyser:pub".to_owned(),
            "geyser:fast".to_owned(),
            "okx:ipublic".to_owned(),
        ]);

        tracker.apply_telemetry(SourceTelemetryEvent::Status {
            source: "geyser:pub".to_owned(),
            transport: "solana-rpc-ws".to_owned(),
            status: "connected".to_owned(),
        });
        tracker.apply_telemetry(SourceTelemetryEvent::RttMs {
            source: "geyser:pub".to_owned(),
            rtt_ms: 42.5,
        });
        tracker.apply_telemetry(SourceTelemetryEvent::RttMs {
            source: "geyser:pub".to_owned(),
            rtt_ms: 57.5,
        });
        tracker.apply_telemetry(SourceTelemetryEvent::RawEvent {
            source: "geyser:pub".to_owned(),
        });

        let t0 = Instant::now();
        let wall0 = 1_734_157_950_000i64;

        let _ = tracker.record(
            "geyser:fast",
            "MintA",
            t0,
            wall0,
            "2026-12-14T06:32:30.000Z".to_owned(),
            ObservationMeta {
                slot: Some(100),
                instruction: Some("create_v2".to_owned()),
                symbol: Some("AAA".to_owned()),
                name: Some("Coin A".to_owned()),
                ..Default::default()
            },
            true,
        );
        let outcome = tracker
            .record(
                "geyser:pub",
                "MintA",
                t0 + Duration::from_millis(100),
                wall0 + 100,
                "2026-12-14T06:32:30.100Z".to_owned(),
                ObservationMeta::default(),
                true,
            )
            .unwrap();
        assert!(!outcome.is_first_overall);
        assert_eq!(outcome.deltas_vs_existing.len(), 1);
        assert!((outcome.deltas_vs_existing[0].delta_ms - 100.0).abs() < 0.01);

        let _ = tracker.record(
            "okx:ipublic",
            "MintA",
            t0 + Duration::from_millis(350),
            wall0 + 350,
            "2026-12-14T06:32:30.350Z".to_owned(),
            ObservationMeta {
                okx_send_timestamp_ms: Some(wall0 + 200),
                ..Default::default()
            },
            true,
        );

        let _ = tracker.record(
            "geyser:pub",
            "MintB",
            t0 + Duration::from_millis(1000),
            wall0 + 1000,
            "2026-12-14T06:32:31.000Z".to_owned(),
            ObservationMeta {
                slot: Some(101),
                symbol: Some("BBB".to_owned()),
                ..Default::default()
            },
            true,
        );
        let _ = tracker.record(
            "geyser:fast",
            "MintB",
            t0 + Duration::from_millis(1050),
            wall0 + 1050,
            "2026-12-14T06:32:31.050Z".to_owned(),
            ObservationMeta::default(),
            false,
        );

        let ignored = tracker.record(
            "geyser:fast",
            "MintC",
            t0 + Duration::from_millis(2000),
            wall0 + 2000,
            "2026-12-14T06:32:32.000Z".to_owned(),
            ObservationMeta::default(),
            false,
        );
        assert!(ignored.is_none());

        let summary = tracker.summarize();
        assert_eq!(summary.total_unique_mints, 2);

        let pub_src = summary
            .sources
            .iter()
            .find(|s| s.source == "geyser:pub")
            .unwrap();
        assert_eq!(pub_src.transport, "solana-rpc-ws");
        assert_eq!(pub_src.status, "connected");
        assert_eq!(pub_src.raw_events, 1);
        assert_eq!(pub_src.rtt_samples, 2);
        assert!((pub_src.rtt_avg_ms.unwrap() - 50.0).abs() < 0.01);

        let okx_src = summary
            .sources
            .iter()
            .find(|s| s.source == "okx:ipublic")
            .unwrap();
        assert_eq!(okx_src.total_seen, 1);
        assert_eq!(okx_src.missed, 1);
        assert!((okx_src.coverage_pct - 50.0).abs() < 0.01);

        let g_pair = summary
            .pairwise
            .iter()
            .find(|p| p.label == "geyser:fast - geyser:pub")
            .unwrap();
        assert_eq!(g_pair.n, 2);
        assert_eq!(g_pair.a_first, 1);
        assert_eq!(g_pair.b_first, 1);

        let o_fast = summary
            .pairwise
            .iter()
            .find(|p| p.label == "okx:ipublic - geyser:fast")
            .unwrap();
        assert!((o_fast.p50_ms - 350.0).abs() < 0.01);

        let st_fast = summary
            .okx_send_timestamp_vs_observation
            .iter()
            .find(|p| p.label == "okx:ipublic[sendTimestamp] - geyser:fast")
            .unwrap();
        assert!((st_fast.p50_ms - 200.0).abs() < 0.01);

        let st_delivery = summary
            .okx_send_timestamp_vs_observation
            .iter()
            .find(|p| p.label == "okx:ipublic - okx:ipublic[sendTimestamp]")
            .unwrap();
        assert!((st_delivery.p50_ms - 150.0).abs() < 0.01);

        let md = format_summary_markdown(&summary);
        assert!(md.contains("solana-rpc-ws"));
        assert!(md.contains("geyser:fast - geyser:pub"));
    }

    /// Record `(source, mint, launchpad label)` observations and return the per-source stats.
    fn source_stats(
        tracker: &mut LatencyTracker,
        observations: &[(&str, &str, Option<&str>)],
    ) -> HashMap<String, SourceStats> {
        for (source, mint, launchpad) in observations {
            let _ = tracker.record(
                source,
                mint,
                Instant::now(),
                0,
                String::new(),
                ObservationMeta {
                    launchpad: launchpad.map(str::to_owned),
                    ..Default::default()
                },
                true,
            );
        }
        tracker
            .summarize()
            .sources
            .into_iter()
            .map(|s| (s.source.clone(), s))
            .collect()
    }

    #[test]
    fn coverage_only_counts_launchpads_a_source_covers() {
        let mut tracker = LatencyTracker::new(vec!["geyser:a".to_owned(), "okx:pub".to_owned()]);
        let stats = source_stats(
            &mut tracker,
            &[
                ("geyser:a", "M1", Some("pump.fun")),
                ("okx:pub", "M1", Some("okx:100")),
                ("geyser:a", "M2", Some("pump.fun")),
                ("okx:pub", "M2", Some("okx:200")),
                ("geyser:a", "M3", Some("pump.fun")),
                ("geyser:a", "M4", Some("pump.fun")),
                // Same OKX launchpad id as a token the on-chain source delivered: a real miss.
                ("okx:pub", "Missed", Some("okx:200")),
                // An id the on-chain source never delivered: another launchpad.
                ("okx:pub", "Other1", Some("okx:900")),
                ("okx:pub", "Other2", Some("okx:900")),
            ],
        );
        let chain = &stats["geyser:a"];
        assert_eq!(
            (chain.total_seen, chain.missed, chain.other_launchpads),
            (4, 1, 2)
        );
        assert!((chain.coverage_pct - 80.0).abs() < 0.01);
        // OKX covers Pump.fun too, so the two tokens it did not send are missed.
        let okx = &stats["okx:pub"];
        assert_eq!(
            (okx.total_seen, okx.missed, okx.other_launchpads),
            (5, 2, 0)
        );

        let summary = tracker.summarize();
        let row = |mint: &str| summary.tokens.iter().find(|t| t.mint == mint).unwrap();
        assert_eq!(row("M1").launchpads, ["okx:100", "pump.fun"]);
        assert_eq!(row("Other1").launchpads, ["okx:900"]);
        assert!(format_summary_markdown(&summary).contains("| 1 | 2 | 80.0% |"));
    }

    #[test]
    fn coverage_keeps_doubtful_tokens_as_missed() {
        let mut tracker = LatencyTracker::new(vec![
            "bsc:a".to_owned(),
            "bsc:dead".to_owned(),
            "gmgn:bsc".to_owned(),
        ]);
        tracker.set_source_launchpads("bsc:a", &["fourmeme", "flap"]);
        tracker.set_source_launchpads("bsc:dead", &["fourmeme", "flap"]);
        let stats = source_stats(
            &mut tracker,
            &[
                ("bsc:a", "T1", Some("flap")),
                ("gmgn:bsc", "T1", Some("flap")),
                // Subscribed launchpad, although none of its tokens were delivered.
                ("gmgn:bsc", "T2", Some("fourmeme")),
                ("gmgn:bsc", "T3", None),
                ("gmgn:bsc", "T4", Some("geniusfun")),
            ],
        );
        let a = &stats["bsc:a"];
        assert_eq!((a.total_seen, a.missed, a.other_launchpads), (1, 2, 1));
        // A source that delivered nothing gets no benefit of the doubt.
        let dead = &stats["bsc:dead"];
        assert_eq!(
            (dead.total_seen, dead.missed, dead.other_launchpads),
            (0, 4, 0)
        );
        assert_eq!(dead.coverage_pct, 0.0);
    }

    #[test]
    fn tokens_created_before_the_run_are_ignored_for_every_source() {
        let mut tracker = LatencyTracker::new(vec!["bsc:late".to_owned(), "okx:pub".to_owned()]);
        let start_ms = tracker.started_wall_utc_ms;
        let start_secs = u64::try_from(start_ms / 1000).unwrap();

        // OKX reported a pre-run token too; the late block-stamped arrival removes it again.
        source_stats(&mut tracker, &[("okx:pub", "Old", Some("okx:1"))]);
        assert!(tracker.note_block_time("bsc:late", "Old", start_secs - 5, start_ms + 9_000));
        // Blocks from the second the run started in, and later ones, count.
        assert!(!tracker.note_block_time("bsc:late", "New", start_secs, start_ms + 1_000));
        let stats = source_stats(
            &mut tracker,
            &[
                ("bsc:late", "Old", Some("flap")),
                ("okx:pub", "Old", Some("okx:1")),
                ("bsc:late", "New", Some("flap")),
                ("okx:pub", "New", Some("okx:1")),
            ],
        );
        for source in ["bsc:late", "okx:pub"] {
            let s = &stats[source];
            assert_eq!((s.total_seen, s.missed), (1, 0), "{source}");
        }
        let summary = tracker.summarize();
        assert_eq!(
            (summary.total_unique_mints, summary.ignored_pre_run),
            (1, 1)
        );
        assert!(
            format_summary_markdown(&summary)
                .contains("1 token(s) created before the run started were ignored")
        );
    }

    #[test]
    fn warns_when_a_source_lags_behind_block_time() {
        let mut tracker = LatencyTracker::new(vec!["bsc:ok".to_owned(), "bsc:late".to_owned()]);
        let start_ms = tracker.started_wall_utc_ms;
        let block = u64::try_from(start_ms / 1000).unwrap() + 10;
        let block_ms = i64::try_from(block).unwrap() * 1000;
        for (i, lag) in [400, 700, 1_500].into_iter().enumerate() {
            tracker.note_block_time("bsc:ok", &format!("T{i}"), block, block_ms + lag);
            tracker.note_block_time("bsc:late", &format!("T{i}"), block, block_ms + lag * 20);
        }
        let summary = tracker.summarize();
        let lag = |name: &str| {
            let s = summary.sources.iter().find(|s| s.source == name).unwrap();
            (s.block_lag_p50_ms, s.excessive_block_lag_ms())
        };
        assert_eq!(lag("bsc:ok"), (Some(700.0), None));
        assert_eq!(lag("bsc:late"), (Some(14_000.0), Some(14_000.0)));

        let notes = data_quality_notes(&summary);
        assert_eq!(notes.len(), 1);
        assert!(notes[0].contains("bsc:late runs 14.0 s behind block time"));
        assert!(crate::core::report::render_html_report(&summary).contains("bsc:late runs 14.0 s"));
    }

    #[test]
    fn tracker_marks_pre_exec_shred_only_mints_as_unconfirmed() {
        let mut tracker = LatencyTracker::new(vec![
            "shred:local".to_owned(),
            "geyser:helius".to_owned(),
        ]);
        tracker.apply_telemetry(SourceTelemetryEvent::Status {
            source: "shred:local".to_owned(),
            transport: "shred-udp".to_owned(),
            status: "connected".to_owned(),
        });
        tracker.apply_telemetry(SourceTelemetryEvent::RawEventBatch {
            source: "shred:local".to_owned(),
            count: 250,
        });

        let t0 = Instant::now();
        let wall0 = 1_734_157_950_000i64;

        // MintConfirmed: seen by shred at t0, confirmed by geyser at t0 + 35ms
        let _ = tracker.record(
            "shred:local",
            "MintConfirmed",
            t0,
            wall0,
            "2026-12-16T06:00:00.000Z".to_owned(),
            ObservationMeta {
                slot: Some(500),
                instruction: Some("create_v2".to_owned()),
                symbol: Some("CONF".to_owned()),
                pre_exec: true,
                ..Default::default()
            },
            true,
        );
        let _ = tracker.record(
            "geyser:helius",
            "MintConfirmed",
            t0 + Duration::from_millis(35),
            wall0 + 35,
            "2026-12-16T06:00:00.035Z".to_owned(),
            ObservationMeta {
                slot: Some(500),
                instruction: Some("create_v2".to_owned()),
                symbol: Some("CONF".to_owned()),
                pre_exec: false,
                ..Default::default()
            },
            true,
        );

        // MintFailedTx: seen ONLY by shred (e.g. failed transaction)
        let _ = tracker.record(
            "shred:local",
            "MintFailedTx",
            t0 + Duration::from_millis(100),
            wall0 + 100,
            "2026-12-16T06:00:00.100Z".to_owned(),
            ObservationMeta {
                slot: Some(501),
                instruction: Some("create".to_owned()),
                symbol: Some("FAIL".to_owned()),
                pre_exec: true,
                ..Default::default()
            },
            true,
        );

        let summary = tracker.summarize();
        let shred_src = summary
            .sources
            .iter()
            .find(|s| s.source == "shred:local")
            .unwrap();
        assert_eq!(shred_src.transport, "shred-udp");
        assert_eq!(shred_src.raw_events, 250);
        assert_eq!(shred_src.total_seen, 2);
        assert_eq!(shred_src.unconfirmed_only, 1);

        let conf_row = summary
            .tokens
            .iter()
            .find(|t| t.mint == "MintConfirmed")
            .unwrap();
        assert!(!conf_row.unconfirmed_only);
        assert!(
            conf_row
                .arrivals
                .iter()
                .find(|a| a.source == "shred:local")
                .unwrap()
                .pre_exec
        );

        let fail_row = summary
            .tokens
            .iter()
            .find(|t| t.mint == "MintFailedTx")
            .unwrap();
        assert!(fail_row.unconfirmed_only);

        let pair = summary
            .pairwise
            .iter()
            .find(|p| p.label == "geyser:helius - shred:local")
            .unwrap();
        assert_eq!(pair.n, 1);
        assert!((pair.p50_ms - 35.0).abs() < 0.01);

        let md = format_summary_markdown(&summary);
        assert!(md.contains("shred-udp"));
        assert!(md.contains("Unconfirmed-only mints"));
    }
}
