use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    fmt::Write as _,
    io,
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc as std_mpsc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use chrono::{SecondsFormat, TimeZone, Utc};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, watch};
use tracing::{info, warn};

use crate::{
    core::{
        JsonlWriter, now_rfc3339_millis,
        report::escape_html,
        stats::{nearest_rank_percentile, signed_delta_ms},
    },
    sol::{
        geyser::{CommitmentArg, EndpointTransport, load_geyser_config_file, parse_shred_spec},
        shred::{
            SHRED_UDP_TRANSPORT, ShredHeaderInfo, ShredReassembler, ShredUdpBindConfig,
            bind_shred_std_udp_socket, parse_shred_header,
        },
    },
};

/// Number of recent slots retained in the active per-shred map before finalizing into compact
/// per-pair delta vectors (~28s on Solana mainnet at 400ms/slot).
const SLOT_EVICT_LAG: u64 = 64;
/// Bounded per-source queue depth for background Reed-Solomon deshredding so extreme UDP bursts
/// never block the hot timestamping thread or grow RAM unboundedly.
const DESHRED_CHANNEL_CAPACITY: usize = 16_384;
/// Read timeout on blocking UDP receive sockets so shutdown/duration timers finish promptly.
const UDP_READ_TIMEOUT: Duration = Duration::from_millis(50);
/// Maximum per-slot rows rendered into the static HTML report table (JSON always keeps all rows).
const MAX_HTML_SLOT_ROWS: usize = 500;

/// Single UDP shred source configured for head-to-head comparison.
#[derive(Debug, Clone)]
pub struct ShredCompareSourceConfig {
    pub name: String,
    pub endpoint: String,
    pub bind: ShredUdpBindConfig,
}

/// Top-level configuration for a multi-port raw UDP shred speed comparison run.
#[derive(Debug, Clone)]
pub struct ShredCompareConfig {
    pub sources: Vec<ShredCompareSourceConfig>,
    pub duration: Duration,
    pub grace: Duration,
    pub deshred: bool,
    pub progress_interval: Option<Duration>,
    pub slot_log_path: Option<PathBuf>,
}

/// Resolve 1..N UDP shred sources from `--config`, repeatable `--shred`, `SHRED_COMPARE_ENDPOINTS`,
/// or `SHRED_UDP_ENDPOINTS`.
pub fn resolve_shred_compare_sources(
    config_path: Option<&Path>,
    cli_specs: &[String],
    compare_env: Option<&str>,
    shred_env: Option<&str>,
) -> Result<Vec<ShredCompareSourceConfig>> {
    let mut raw_endpoints = Vec::new();

    if let Some(path) = config_path {
        for ep in load_geyser_config_file(path)? {
            if ep.transport() == EndpointTransport::ShredUdp {
                raw_endpoints.push(ep);
            }
        }
    }

    for spec in cli_specs {
        let trimmed = spec.trim();
        if trimmed.is_empty() {
            continue;
        }
        raw_endpoints.push(parse_shred_spec(trimmed, CommitmentArg::Processed)?);
    }

    if raw_endpoints.is_empty() {
        let env_raw = compare_env
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| shred_env.map(str::trim).filter(|s| !s.is_empty()));

        if let Some(list) = env_raw {
            for spec in list.split(',') {
                let trimmed = spec.trim();
                if trimmed.is_empty() {
                    continue;
                }
                raw_endpoints.push(parse_shred_spec(trimmed, CommitmentArg::Processed)?);
            }
        }
    }

    if raw_endpoints.is_empty() {
        bail!(
            "no UDP shred sources configured; pass at least two --shred flags (e.g. \
             `--shred a=0.0.0.0:8001 --shred b=0.0.0.0:8002`) or set SHRED_COMPARE_ENDPOINTS"
        );
    }

    let mut seen_names = HashSet::new();
    let mut seen_addrs: HashSet<SocketAddr> = HashSet::new();
    let mut resolved = Vec::with_capacity(raw_endpoints.len());

    for ep in raw_endpoints {
        if !seen_names.insert(ep.name.clone()) {
            bail!("duplicate shred source name '{}'", ep.name);
        }
        let bind = ShredUdpBindConfig::parse_url(&ep.endpoint)
            .with_context(|| format!("invalid UDP shred URL for '{}'", ep.name))?;
        if bind.bind_addr.port() != 0 && !seen_addrs.insert(bind.bind_addr) {
            bail!(
                "duplicate UDP bind address '{}' for source '{}'; each shred source must listen on a distinct port",
                bind.bind_addr,
                ep.name
            );
        }
        resolved.push(ShredCompareSourceConfig {
            name: ep.name,
            endpoint: ep.endpoint,
            bind,
        });
    }

    Ok(resolved)
}

#[derive(Debug, Clone)]
pub struct BoundSourceDescriptor {
    pub name: String,
    pub endpoint: String,
    pub bind_addr: SocketAddr,
    pub recv_buf_bytes: usize,
    pub shred_version_filter: Option<u16>,
}

/// Per-source aggregate counters and coverage statistics.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ShredSourceStats {
    pub source: String,
    pub transport: String,
    pub endpoint: String,
    pub bind_addr: String,
    pub recv_buf_bytes: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub shred_version_filter: Option<u16>,
    pub packets_received: u64,
    pub valid_shreds: u64,
    pub data_shreds: u64,
    pub coding_shreds: u64,
    pub duplicates: u64,
    pub invalid_packets: u64,
    pub filtered_version_packets: u64,
    pub unique_shreds: u64,
    pub unique_data_shreds: u64,
    pub unique_coding_shreds: u64,
    pub unique_only: u64,
    pub missed: u64,
    pub coverage_pct: f64,
    pub shred_first_wins: u64,
    pub shred_first_win_rate_pct: f64,
    pub slots_seen: u64,
    pub slot_first_wins: u64,
    pub slot_first_win_rate_pct: f64,
    pub pps: f64,
    pub shred_versions: Vec<u16>,
    pub deshred_batches: u64,
    pub fec_recovered_data_shreds: u64,
    pub fec_recovery_errors: u64,
    pub deshred_dropped_packets: u64,
}

/// Pairwise monotonic arrival latency distribution (`source_b - source_a` in ms).
///
/// Positive values mean `source_a` arrived earlier (faster) than `source_b`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ShredPairwiseStats {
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
    pub p10_ms: f64,
    pub p25_ms: f64,
    pub p50_ms: f64,
    pub p75_ms: f64,
    pub p90_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
    pub avg_ms: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SlotSourceArrival {
    pub source: String,
    pub observed_at: String,
    pub first_shred_index: u32,
    pub first_shred_is_code: bool,
    pub delta_from_first_ms: f64,
    pub is_fastest: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SlotComparisonRow {
    pub slot: u64,
    pub fastest_source: String,
    pub first_observed_at: String,
    pub arrivals: Vec<SlotSourceArrival>,
}

/// Full report payload serialized to JSON and rendered to Markdown / HTML.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ShredCompareSummary {
    pub generated_at: String,
    pub elapsed_secs: f64,
    pub deshred_enabled: bool,
    pub total_unique_shreds: u64,
    pub total_unique_data_shreds: u64,
    pub total_unique_coding_shreds: u64,
    pub total_unique_slots: u64,
    pub total_unique_batches: u64,
    pub sources: Vec<ShredSourceStats>,
    pub per_shred_all: Vec<ShredPairwiseStats>,
    pub per_shred_data: Vec<ShredPairwiseStats>,
    pub per_shred_code: Vec<ShredPairwiseStats>,
    pub per_slot_first_seen: Vec<ShredPairwiseStats>,
    pub per_entry_batch_ready: Vec<ShredPairwiseStats>,
    pub slots: Vec<SlotComparisonRow>,
}

#[derive(Debug, Clone, Default)]
struct SourceCounters {
    packets_received: u64,
    valid_shreds: u64,
    data_shreds: u64,
    coding_shreds: u64,
    duplicates: u64,
    invalid_packets: u64,
    filtered_version_packets: u64,
    unique_shreds: u64,
    unique_data_shreds: u64,
    unique_coding_shreds: u64,
    unique_only: u64,
    shred_first_wins: u64,
    shred_shared_participated: u64,
    shred_versions: BTreeSet<u16>,
    deshred_batches: u64,
    fec_recovered_data_shreds: u64,
    fec_recovery_errors: u64,
    deshred_dropped_packets: u64,
}

#[derive(Debug, Clone, Copy)]
struct SlotFirstArrival {
    instant: Instant,
    wall_utc_ms: i64,
    shred_index: u32,
    is_code: bool,
}

#[derive(Debug, Default)]
struct SlotShredBucket {
    /// Key: `((is_code as u64) << 32) | u64::from(index)`
    shreds: HashMap<u64, Box<[Option<Instant>]>>,
}

#[derive(Debug, Default)]
struct SlotBatchBucket {
    /// Key: `(start_shred_index, end_shred_index)`
    batches: HashMap<(u32, u32), Box<[Option<Instant>]>>,
}

/// Sliding-window multi-port shred comparison tracker.
///
/// Retains exact per-shred first-seen instants for the most recent [`SLOT_EVICT_LAG`] slots,
/// then folds older slots into compact `f32` millisecond delta vectors so long/high-PPS runs
/// stay bounded in memory while preserving exact nearest-rank percentiles.
pub struct ShredCompareTracker {
    descriptors: Vec<BoundSourceDescriptor>,
    deshred_enabled: bool,
    counters: Vec<SourceCounters>,
    highest_slot_seen: u64,
    evicted_up_to_slot: Option<u64>,
    active_shred_slots: BTreeMap<u64, SlotShredBucket>,
    active_batch_slots: BTreeMap<u64, SlotBatchBucket>,
    slot_first_seen: BTreeMap<u64, Box<[Option<SlotFirstArrival>]>>,
    logged_slots: HashSet<u64>,
    total_unique_shreds: u64,
    total_unique_data_shreds: u64,
    total_unique_coding_shreds: u64,
    total_unique_batches: u64,
    pair_indices: Vec<(usize, usize)>,
    pair_deltas_all: Vec<Vec<f32>>,
    pair_deltas_data: Vec<Vec<f32>>,
    pair_deltas_code: Vec<Vec<f32>>,
    pair_deltas_batch: Vec<Vec<f32>>,
}

impl ShredCompareTracker {
    pub fn new(descriptors: Vec<BoundSourceDescriptor>, deshred_enabled: bool) -> Self {
        let n = descriptors.len();
        let mut pair_indices = Vec::new();
        for a in 0..n {
            for b in (a + 1)..n {
                pair_indices.push((a, b));
            }
        }
        let pair_count = pair_indices.len();
        Self {
            descriptors,
            deshred_enabled,
            counters: vec![SourceCounters::default(); n],
            highest_slot_seen: 0,
            evicted_up_to_slot: None,
            active_shred_slots: BTreeMap::new(),
            active_batch_slots: BTreeMap::new(),
            slot_first_seen: BTreeMap::new(),
            logged_slots: HashSet::new(),
            total_unique_shreds: 0,
            total_unique_data_shreds: 0,
            total_unique_coding_shreds: 0,
            total_unique_batches: 0,
            pair_indices,
            pair_deltas_all: vec![Vec::new(); pair_count],
            pair_deltas_data: vec![Vec::new(); pair_count],
            pair_deltas_code: vec![Vec::new(); pair_count],
            pair_deltas_batch: vec![Vec::new(); pair_count],
        }
    }

    pub fn record_invalid_packet(&mut self, source_idx: usize) {
        if let Some(c) = self.counters.get_mut(source_idx) {
            c.packets_received += 1;
            c.invalid_packets += 1;
        }
    }

    pub fn record_filtered_version(&mut self, source_idx: usize) {
        if let Some(c) = self.counters.get_mut(source_idx) {
            c.packets_received += 1;
            c.filtered_version_packets += 1;
        }
    }

    pub fn record_deshred_dropped(&mut self, source_idx: usize) {
        if let Some(c) = self.counters.get_mut(source_idx) {
            c.deshred_dropped_packets += 1;
        }
    }

    pub fn record_deshred_stats(
        &mut self,
        source_idx: usize,
        fec_recovered_data_shreds: u64,
        fec_recovery_errors: u64,
    ) {
        if let Some(c) = self.counters.get_mut(source_idx) {
            c.fec_recovered_data_shreds = fec_recovered_data_shreds;
            c.fec_recovery_errors = fec_recovery_errors;
        }
    }

    /// Record a parsed raw shred arrival for `source_idx`.
    ///
    /// When `allow_new_keys` is `false` (post-duration grace window), only shreds/slots already
    /// opened during the active window are updated.
    pub fn record_shred(
        &mut self,
        source_idx: usize,
        header: ShredHeaderInfo,
        observed_instant: Instant,
        wall_utc_ms: i64,
        allow_new_keys: bool,
        slot_log_writer: Option<&mut JsonlWriter>,
    ) {
        let num_sources = self.descriptors.len();
        let Some(c) = self.counters.get_mut(source_idx) else {
            return;
        };
        c.packets_received += 1;
        c.valid_shreds += 1;
        if header.is_code {
            c.coding_shreds += 1;
        } else {
            c.data_shreds += 1;
        }
        c.shred_versions.insert(header.version);

        if let Some(cutoff) = self.evicted_up_to_slot
            && header.slot <= cutoff
        {
            return;
        }

        // 1. Update per-slot first seen.
        let slot_entry_opt = if allow_new_keys {
            Some(
                self.slot_first_seen
                    .entry(header.slot)
                    .or_insert_with(|| vec![None; num_sources].into_boxed_slice()),
            )
        } else {
            self.slot_first_seen.get_mut(&header.slot)
        };
        if let Some(slot_arrivals) = slot_entry_opt
            && slot_arrivals[source_idx].is_none_or(|prev| observed_instant < prev.instant)
        {
            slot_arrivals[source_idx] = Some(SlotFirstArrival {
                instant: observed_instant,
                wall_utc_ms,
                shred_index: header.index,
                is_code: header.is_code,
            });
        }

        // 2. Update per-shred first seen (unique key = (slot, is_code, index)).
        let shred_key = pack_shred_key(header.is_code, header.index);
        if allow_new_keys {
            let bucket = self.active_shred_slots.entry(header.slot).or_default();
            let arrivals = bucket
                .shreds
                .entry(shred_key)
                .or_insert_with(|| vec![None; num_sources].into_boxed_slice());
            if let Some(prev) = arrivals[source_idx] {
                self.counters[source_idx].duplicates += 1;
                if observed_instant < prev {
                    arrivals[source_idx] = Some(observed_instant);
                }
            } else {
                arrivals[source_idx] = Some(observed_instant);
            }
        } else if let Some(bucket) = self.active_shred_slots.get_mut(&header.slot)
            && let Some(arrivals) = bucket.shreds.get_mut(&shred_key)
        {
            if let Some(prev) = arrivals[source_idx] {
                self.counters[source_idx].duplicates += 1;
                if observed_instant < prev {
                    arrivals[source_idx] = Some(observed_instant);
                }
            } else {
                arrivals[source_idx] = Some(observed_instant);
            }
        }

        // 3. Advance sliding window and fold old slots into compact pairwise deltas.
        if header.slot > self.highest_slot_seen {
            self.highest_slot_seen = header.slot;
            self.evict_old_slots(slot_log_writer);
        }
    }

    /// Record when a source's independent [`ShredReassembler`] completed an entry batch
    /// `(slot, start_shred_index, end_shred_index)`.
    pub fn record_batch_ready(
        &mut self,
        source_idx: usize,
        slot: u64,
        start_shred_index: u32,
        end_shred_index: u32,
        ready_instant: Instant,
        allow_new_keys: bool,
    ) {
        if source_idx >= self.descriptors.len() {
            return;
        }
        if let Some(cutoff) = self.evicted_up_to_slot
            && slot <= cutoff
        {
            return;
        }
        let num_sources = self.descriptors.len();
        let key = (start_shred_index, end_shred_index);
        let allow_for_slot = allow_new_keys || self.slot_first_seen.contains_key(&slot);

        if allow_for_slot {
            let bucket = self.active_batch_slots.entry(slot).or_default();
            let arrivals = bucket
                .batches
                .entry(key)
                .or_insert_with(|| vec![None; num_sources].into_boxed_slice());
            if arrivals[source_idx].is_none_or(|prev| ready_instant < prev) {
                arrivals[source_idx] = Some(ready_instant);
            }
        } else if let Some(bucket) = self.active_batch_slots.get_mut(&slot)
            && let Some(arrivals) = bucket.batches.get_mut(&key)
            && arrivals[source_idx].is_none_or(|prev| ready_instant < prev)
        {
            arrivals[source_idx] = Some(ready_instant);
        }
    }

    fn evict_old_slots(&mut self, mut slot_log_writer: Option<&mut JsonlWriter>) {
        let cutoff = self.highest_slot_seen.saturating_sub(SLOT_EVICT_LAG);
        if cutoff == 0 {
            return;
        }

        let old_shred_slots: Vec<u64> = self
            .active_shred_slots
            .range(..=cutoff)
            .map(|(&slot, _)| slot)
            .collect();
        for slot in old_shred_slots {
            if let Some(bucket) = self.active_shred_slots.remove(&slot) {
                self.fold_shred_bucket(bucket);
            }
            self.maybe_write_slot_log(slot, slot_log_writer.as_deref_mut());
        }

        let old_batch_slots: Vec<u64> = self
            .active_batch_slots
            .range(..=cutoff)
            .map(|(&slot, _)| slot)
            .collect();
        for slot in old_batch_slots {
            if let Some(bucket) = self.active_batch_slots.remove(&slot) {
                self.fold_batch_bucket(bucket);
            }
        }

        self.evicted_up_to_slot = Some(self.evicted_up_to_slot.map_or(cutoff, |prev| prev.max(cutoff)));
    }

    fn fold_shred_bucket(&mut self, bucket: SlotShredBucket) {
        for (packed_key, arrivals) in bucket.shreds {
            let is_code = unpack_shred_is_code(packed_key);
            self.total_unique_shreds += 1;
            if is_code {
                self.total_unique_coding_shreds += 1;
            } else {
                self.total_unique_data_shreds += 1;
            }

            let mut seen_count = 0usize;
            let mut only_source = 0usize;
            let mut earliest: Option<Instant> = None;
            let mut earliest_source: Option<usize> = None;
            let mut earliest_tied = false;

            for (idx, ts_opt) in arrivals.iter().enumerate() {
                if let Some(ts) = *ts_opt {
                    seen_count += 1;
                    only_source = idx;
                    let c = &mut self.counters[idx];
                    c.unique_shreds += 1;
                    if is_code {
                        c.unique_coding_shreds += 1;
                    } else {
                        c.unique_data_shreds += 1;
                    }

                    match earliest {
                        None => {
                            earliest = Some(ts);
                            earliest_source = Some(idx);
                            earliest_tied = false;
                        }
                        Some(best) if ts < best => {
                            earliest = Some(ts);
                            earliest_source = Some(idx);
                            earliest_tied = false;
                        }
                        Some(best) if ts == best => {
                            earliest_tied = true;
                        }
                        _ => {}
                    }
                }
            }

            if seen_count == 1 {
                self.counters[only_source].unique_only += 1;
            } else if seen_count >= 2 {
                for (idx, ts_opt) in arrivals.iter().enumerate() {
                    if ts_opt.is_some() {
                        self.counters[idx].shred_shared_participated += 1;
                    }
                }
                if !earliest_tied
                    && let Some(winner) = earliest_source
                {
                    self.counters[winner].shred_first_wins += 1;
                }
            }

            for (pair_idx, &(a, b)) in self.pair_indices.iter().enumerate() {
                if let (Some(ta), Some(tb)) = (arrivals[a], arrivals[b]) {
                    let delta = signed_delta_ms(ta, tb) as f32;
                    self.pair_deltas_all[pair_idx].push(delta);
                    if is_code {
                        self.pair_deltas_code[pair_idx].push(delta);
                    } else {
                        self.pair_deltas_data[pair_idx].push(delta);
                    }
                }
            }
        }
    }

    fn fold_batch_bucket(&mut self, bucket: SlotBatchBucket) {
        for (_key, arrivals) in bucket.batches {
            self.total_unique_batches += 1;
            for (idx, ts_opt) in arrivals.iter().enumerate() {
                if ts_opt.is_some() {
                    self.counters[idx].deshred_batches += 1;
                }
            }
            for (pair_idx, &(a, b)) in self.pair_indices.iter().enumerate() {
                if let (Some(ta), Some(tb)) = (arrivals[a], arrivals[b]) {
                    let delta = signed_delta_ms(ta, tb) as f32;
                    self.pair_deltas_batch[pair_idx].push(delta);
                }
            }
        }
    }

    fn maybe_write_slot_log(&mut self, slot: u64, slot_log_writer: Option<&mut JsonlWriter>) {
        let Some(writer) = slot_log_writer else {
            return;
        };
        if !self.logged_slots.insert(slot) {
            return;
        }
        let Some(arrivals) = self.slot_first_seen.get(&slot) else {
            return;
        };
        if let Some(row) = build_slot_comparison_row(slot, &self.descriptors, arrivals)
            && let Ok(line) = serde_json::to_string(&row)
            && let Err(err) = writer.write_line(&line)
        {
            warn!(slot, error = %err, "failed to write slot comparison JSONL line");
        }
    }

    /// Format a lightweight periodic status line for console progress updates.
    pub fn format_live_progress(&self, elapsed_secs: f64) -> String {
        let denom = elapsed_secs.max(0.001);
        let mut parts = Vec::with_capacity(self.descriptors.len());
        for (idx, desc) in self.descriptors.iter().enumerate() {
            let c = &self.counters[idx];
            let pps = (c.valid_shreds as f64) / denom;
            parts.push(format!(
                "{}:{}shreds({:.0}/s,dup={})",
                desc.name, c.valid_shreds, pps, c.duplicates
            ));
        }

        let active_shreds: usize = self
            .active_shred_slots
            .values()
            .map(|b| b.shreds.len())
            .sum();
        let total_shreds_so_far = self.total_unique_shreds + active_shreds as u64;
        format!(
            "elapsed={:.1}s slots={} unique_shreds={} [{}]",
            elapsed_secs,
            self.slot_first_seen.len(),
            total_shreds_so_far,
            parts.join(" | ")
        )
    }

    /// Flush all active sliding-window buckets and build the complete [`ShredCompareSummary`].
    pub fn finalize(
        mut self,
        elapsed_secs: f64,
        mut slot_log_writer: Option<&mut JsonlWriter>,
    ) -> ShredCompareSummary {
        let remaining_shred_slots: Vec<u64> = self.active_shred_slots.keys().copied().collect();
        for slot in remaining_shred_slots {
            if let Some(bucket) = self.active_shred_slots.remove(&slot) {
                self.fold_shred_bucket(bucket);
            }
        }

        let remaining_batch_slots: Vec<u64> = self.active_batch_slots.keys().copied().collect();
        for slot in remaining_batch_slots {
            if let Some(bucket) = self.active_batch_slots.remove(&slot) {
                self.fold_batch_bucket(bucket);
            }
        }

        // Write any unlogged slots to JSONL before building summary.
        let all_slots: Vec<u64> = self.slot_first_seen.keys().copied().collect();
        for slot in all_slots {
            self.maybe_write_slot_log(slot, slot_log_writer.as_deref_mut());
        }

        let num_sources = self.descriptors.len();
        let mut slots_seen_per_source = vec![0u64; num_sources];
        let mut slot_first_wins = vec![0u64; num_sources];
        let mut slot_shared_participated = vec![0u64; num_sources];
        let mut pair_deltas_slot: Vec<Vec<f64>> = vec![Vec::new(); self.pair_indices.len()];
        let mut slot_rows = Vec::with_capacity(self.slot_first_seen.len());

        for (&slot, arrivals) in &self.slot_first_seen {
            let mut seen_count = 0usize;
            let mut earliest: Option<Instant> = None;
            let mut earliest_source: Option<usize> = None;
            let mut earliest_tied = false;

            for (idx, arr_opt) in arrivals.iter().enumerate() {
                if let Some(arr) = *arr_opt {
                    seen_count += 1;
                    slots_seen_per_source[idx] += 1;
                    match earliest {
                        None => {
                            earliest = Some(arr.instant);
                            earliest_source = Some(idx);
                            earliest_tied = false;
                        }
                        Some(best) if arr.instant < best => {
                            earliest = Some(arr.instant);
                            earliest_source = Some(idx);
                            earliest_tied = false;
                        }
                        Some(best) if arr.instant == best => {
                            earliest_tied = true;
                        }
                        _ => {}
                    }
                }
            }

            if seen_count >= 2 {
                for (idx, arr_opt) in arrivals.iter().enumerate() {
                    if arr_opt.is_some() {
                        slot_shared_participated[idx] += 1;
                    }
                }
                if !earliest_tied
                    && let Some(winner) = earliest_source
                {
                    slot_first_wins[winner] += 1;
                }
            }

            for (pair_idx, &(a, b)) in self.pair_indices.iter().enumerate() {
                if let (Some(aa), Some(ab)) = (arrivals[a], arrivals[b]) {
                    pair_deltas_slot[pair_idx].push(signed_delta_ms(aa.instant, ab.instant));
                }
            }

            if let Some(row) = build_slot_comparison_row(slot, &self.descriptors, arrivals) {
                slot_rows.push(row);
            }
        }

        let denom = elapsed_secs.max(0.001);
        let total_unique_shreds = self.total_unique_shreds;
        let sources: Vec<ShredSourceStats> = self
            .descriptors
            .iter()
            .enumerate()
            .map(|(idx, desc)| {
                let c = &self.counters[idx];
                let missed = total_unique_shreds.saturating_sub(c.unique_shreds);
                let coverage_pct = if total_unique_shreds == 0 {
                    0.0
                } else {
                    (c.unique_shreds as f64 / total_unique_shreds as f64) * 100.0
                };
                let shred_first_win_rate_pct = if c.shred_shared_participated == 0 {
                    0.0
                } else {
                    (c.shred_first_wins as f64 / c.shred_shared_participated as f64) * 100.0
                };
                let slot_first_win_rate_pct = if slot_shared_participated[idx] == 0 {
                    0.0
                } else {
                    (slot_first_wins[idx] as f64 / slot_shared_participated[idx] as f64) * 100.0
                };
                ShredSourceStats {
                    source: desc.name.clone(),
                    transport: SHRED_UDP_TRANSPORT.to_owned(),
                    endpoint: desc.endpoint.clone(),
                    bind_addr: desc.bind_addr.to_string(),
                    recv_buf_bytes: desc.recv_buf_bytes,
                    shred_version_filter: desc.shred_version_filter,
                    packets_received: c.packets_received,
                    valid_shreds: c.valid_shreds,
                    data_shreds: c.data_shreds,
                    coding_shreds: c.coding_shreds,
                    duplicates: c.duplicates,
                    invalid_packets: c.invalid_packets,
                    filtered_version_packets: c.filtered_version_packets,
                    unique_shreds: c.unique_shreds,
                    unique_data_shreds: c.unique_data_shreds,
                    unique_coding_shreds: c.unique_coding_shreds,
                    unique_only: c.unique_only,
                    missed,
                    coverage_pct,
                    shred_first_wins: c.shred_first_wins,
                    shred_first_win_rate_pct,
                    slots_seen: slots_seen_per_source[idx],
                    slot_first_wins: slot_first_wins[idx],
                    slot_first_win_rate_pct,
                    pps: (c.valid_shreds as f64) / denom,
                    shred_versions: c.shred_versions.iter().copied().collect(),
                    deshred_batches: c.deshred_batches,
                    fec_recovered_data_shreds: c.fec_recovered_data_shreds,
                    fec_recovery_errors: c.fec_recovery_errors,
                    deshred_dropped_packets: c.deshred_dropped_packets,
                }
            })
            .collect();

        let per_shred_all = self.build_pairwise_from_f32(&self.pair_deltas_all);
        let per_shred_data = self.build_pairwise_from_f32(&self.pair_deltas_data);
        let per_shred_code = self.build_pairwise_from_f32(&self.pair_deltas_code);
        let per_entry_batch_ready = self.build_pairwise_from_f32(&self.pair_deltas_batch);

        let mut per_slot_first_seen = Vec::new();
        for (pair_idx, &(a, b)) in self.pair_indices.iter().enumerate() {
            let name_a = &self.descriptors[a].name;
            let name_b = &self.descriptors[b].name;
            if let Some(stats) = compute_shred_pairwise(
                name_a,
                name_b,
                format!("{name_b} - {name_a}"),
                &pair_deltas_slot[pair_idx],
            ) {
                per_slot_first_seen.push(stats);
            }
        }

        ShredCompareSummary {
            generated_at: now_rfc3339_millis(),
            elapsed_secs,
            deshred_enabled: self.deshred_enabled,
            total_unique_shreds,
            total_unique_data_shreds: self.total_unique_data_shreds,
            total_unique_coding_shreds: self.total_unique_coding_shreds,
            total_unique_slots: slot_rows.len() as u64,
            total_unique_batches: self.total_unique_batches,
            sources,
            per_shred_all,
            per_shred_data,
            per_shred_code,
            per_slot_first_seen,
            per_entry_batch_ready,
            slots: slot_rows,
        }
    }

    fn build_pairwise_from_f32(&self, buckets: &[Vec<f32>]) -> Vec<ShredPairwiseStats> {
        let mut out = Vec::new();
        for (pair_idx, &(a, b)) in self.pair_indices.iter().enumerate() {
            if buckets[pair_idx].is_empty() {
                continue;
            }
            let deltas: Vec<f64> = buckets[pair_idx].iter().map(|&v| f64::from(v)).collect();
            let name_a = &self.descriptors[a].name;
            let name_b = &self.descriptors[b].name;
            if let Some(stats) =
                compute_shred_pairwise(name_a, name_b, format!("{name_b} - {name_a}"), &deltas)
            {
                out.push(stats);
            }
        }
        out
    }
}

fn pack_shred_key(is_code: bool, index: u32) -> u64 {
    ((u64::from(is_code)) << 32) | u64::from(index)
}

fn unpack_shred_is_code(packed: u64) -> bool {
    (packed >> 32) != 0
}

fn format_utc_millis(wall_utc_ms: i64) -> String {
    Utc.timestamp_millis_opt(wall_utc_ms)
        .single()
        .map(|dt| dt.to_rfc3339_opts(SecondsFormat::Millis, true))
        .unwrap_or_else(|| wall_utc_ms.to_string())
}

fn build_slot_comparison_row(
    slot: u64,
    descriptors: &[BoundSourceDescriptor],
    arrivals: &[Option<SlotFirstArrival>],
) -> Option<SlotComparisonRow> {
    let mut earliest: Option<Instant> = None;
    let mut fastest_idx: Option<usize> = None;
    let mut first_wall_ms = 0i64;

    for (idx, arr_opt) in arrivals.iter().enumerate() {
        if let Some(arr) = *arr_opt
            && earliest.is_none_or(|best| arr.instant < best)
        {
            earliest = Some(arr.instant);
            fastest_idx = Some(idx);
            first_wall_ms = arr.wall_utc_ms;
        }
    }

    let earliest = earliest?;
    let fastest_idx = fastest_idx?;

    let mut per_source = Vec::new();
    for (idx, arr_opt) in arrivals.iter().enumerate() {
        if let Some(arr) = *arr_opt {
            let delta = signed_delta_ms(earliest, arr.instant);
            per_source.push(SlotSourceArrival {
                source: descriptors[idx].name.clone(),
                observed_at: format_utc_millis(arr.wall_utc_ms),
                first_shred_index: arr.shred_index,
                first_shred_is_code: arr.is_code,
                delta_from_first_ms: delta,
                is_fastest: arr.instant == earliest,
            });
        }
    }
    per_source.sort_by(|a, b| {
        a.delta_from_first_ms
            .total_cmp(&b.delta_from_first_ms)
            .then_with(|| a.source.cmp(&b.source))
    });

    Some(SlotComparisonRow {
        slot,
        fastest_source: descriptors[fastest_idx].name.clone(),
        first_observed_at: format_utc_millis(first_wall_ms),
        arrivals: per_source,
    })
}

/// Compute extended nearest-rank percentiles (`min / p10 / p25 / p50 / p75 / p90 / p95 / p99 / max / avg`)
/// from signed millisecond deltas (`source_b - source_a`; positive => `source_a` faster).
pub fn compute_shred_pairwise(
    source_a: &str,
    source_b: &str,
    label: String,
    deltas: &[f64],
) -> Option<ShredPairwiseStats> {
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
    Some(ShredPairwiseStats {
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
        p10_ms: nearest_rank_percentile(&sorted, 10),
        p25_ms: nearest_rank_percentile(&sorted, 25),
        p50_ms: nearest_rank_percentile(&sorted, 50),
        p75_ms: nearest_rank_percentile(&sorted, 75),
        p90_ms: nearest_rank_percentile(&sorted, 90),
        p95_ms: nearest_rank_percentile(&sorted, 95),
        p99_ms: nearest_rank_percentile(&sorted, 99),
        max_ms: sorted[n - 1],
        avg_ms: sum / nf,
    })
}

enum CompareEvent {
    Shred {
        source_idx: usize,
        header: ShredHeaderInfo,
        observed_instant: Instant,
        wall_utc_ms: i64,
    },
    InvalidPacket {
        source_idx: usize,
    },
    FilteredVersion {
        source_idx: usize,
    },
    DeshredDropped {
        source_idx: usize,
    },
    BatchReady {
        source_idx: usize,
        slot: u64,
        start_shred_index: u32,
        end_shred_index: u32,
        ready_instant: Instant,
    },
    DeshredStats {
        source_idx: usize,
        fec_recovered_data_shreds: u64,
        fec_recovery_errors: u64,
    },
}

/// Bind all configured UDP sockets and run the multi-port raw shred latency comparison.
pub async fn run_shred_compare(
    config: ShredCompareConfig,
    shutdown: watch::Receiver<bool>,
) -> Result<ShredCompareSummary> {
    if config.sources.is_empty() {
        bail!("cannot run shred comparison with zero sources");
    }

    let mut bound = Vec::with_capacity(config.sources.len());
    for src in &config.sources {
        let (socket, recv_buf_bytes) = bind_shred_std_udp_socket(&src.bind, false)
            .with_context(|| format!("failed to bind shred compare source '{}'", src.name))?;
        let local_addr = socket
            .local_addr()
            .with_context(|| format!("failed to read local_addr for '{}'", src.name))?;
        bound.push((
            BoundSourceDescriptor {
                name: src.name.clone(),
                endpoint: src.endpoint.clone(),
                bind_addr: local_addr,
                recv_buf_bytes,
                shred_version_filter: src.bind.shred_version,
            },
            socket,
        ));
    }

    run_shred_compare_bound(
        bound,
        config.duration,
        config.grace,
        config.deshred,
        config.progress_interval,
        config.slot_log_path,
        shutdown,
    )
    .await
}

/// Run the comparison against pre-bound UDP sockets (also used by deterministic loopback tests).
pub async fn run_shred_compare_bound(
    bound_sources: Vec<(BoundSourceDescriptor, std::net::UdpSocket)>,
    duration: Duration,
    grace: Duration,
    deshred: bool,
    progress_interval: Option<Duration>,
    slot_log_path: Option<PathBuf>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<ShredCompareSummary> {
    let mut slot_log_writer = match slot_log_path.as_deref() {
        Some(path) => Some(JsonlWriter::open_append(path)?),
        None => None,
    };

    let descriptors: Vec<BoundSourceDescriptor> =
        bound_sources.iter().map(|(d, _)| d.clone()).collect();
    for d in &descriptors {
        info!(
            source = %d.name,
            bind = %d.bind_addr,
            so_rcvbuf_bytes = d.recv_buf_bytes,
            shred_version_filter = ?d.shred_version_filter,
            deshred,
            "shred compare UDP listener bound"
        );
    }

    let (event_tx, mut event_rx) = mpsc::unbounded_channel::<CompareEvent>();
    let stop_flag = Arc::new(AtomicBool::new(false));
    let mut rx_handles: Vec<JoinHandle<()>> = Vec::with_capacity(bound_sources.len());
    let mut deshred_handles: Vec<JoinHandle<()>> = Vec::new();

    for (source_idx, (desc, socket)) in bound_sources.into_iter().enumerate() {
        socket
            .set_read_timeout(Some(UDP_READ_TIMEOUT))
            .with_context(|| format!("failed to set read timeout for '{}'", desc.name))?;

        let deshred_tx = if deshred {
            let (dtx, drx) = std_mpsc::sync_channel::<(Vec<u8>, Instant)>(DESHRED_CHANNEL_CAPACITY);
            let ev_tx = event_tx.clone();
            let version_filter = desc.shred_version_filter;
            let thread_name = format!("shred-fec-{}", sanitize_thread_name(&desc.name));
            let handle = thread::Builder::new()
                .name(thread_name)
                .spawn(move || {
                    run_deshred_worker(source_idx, version_filter, drx, ev_tx);
                })
                .context("failed to spawn shred FEC deshred worker thread")?;
            deshred_handles.push(handle);
            Some(dtx)
        } else {
            None
        };

        let ev_tx = event_tx.clone();
        let stop = Arc::clone(&stop_flag);
        let version_filter = desc.shred_version_filter;
        let source_name = desc.name.clone();
        let thread_name = format!("shred-rx-{}", sanitize_thread_name(&desc.name));
        let handle = thread::Builder::new()
            .name(thread_name)
            .spawn(move || {
                run_udp_receiver_thread(
                    source_idx,
                    source_name,
                    socket,
                    version_filter,
                    stop,
                    ev_tx,
                    deshred_tx,
                );
            })
            .context("failed to spawn shred UDP receiver thread")?;
        rx_handles.push(handle);
    }
    drop(event_tx);

    let mut tracker = ShredCompareTracker::new(descriptors, deshred);
    let started_at = Instant::now();
    let finite_duration = !duration.is_zero();
    let active_deadline = if finite_duration {
        Some(tokio::time::Instant::now() + duration)
    } else {
        None
    };

    let mut progress_tick = progress_interval.map(|interval| {
        let mut tick = tokio::time::interval(interval);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        tick
    });
    if let Some(tick) = progress_tick.as_mut() {
        // Consume immediate t=0 tick.
        tick.tick().await;
    }

    let mut in_grace = false;
    let mut grace_deadline: Option<tokio::time::Instant> = None;

    loop {
        if *shutdown.borrow() {
            info!("shutdown signal received; stopping shred comparison");
            break;
        }

        let current_deadline = if in_grace {
            grace_deadline
        } else {
            active_deadline
        };

        tokio::select! {
            maybe_ev = event_rx.recv() => {
                match maybe_ev {
                    Some(ev) => apply_event(&mut tracker, ev, !in_grace, slot_log_writer.as_mut()),
                    None => break,
                }
            }
            _ = async {
                if let Some(deadline) = current_deadline {
                    tokio::time::sleep_until(deadline).await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                if !in_grace {
                    if grace.is_zero() {
                        break;
                    }
                    in_grace = true;
                    grace_deadline = Some(tokio::time::Instant::now() + grace);
                    info!(
                        grace_secs = grace.as_secs_f64(),
                        "measurement duration elapsed; draining late shred arrivals in grace period"
                    );
                } else {
                    break;
                }
            }
            _ = async {
                if let Some(tick) = progress_tick.as_mut() {
                    tick.tick().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {
                info!(
                    progress = %tracker.format_live_progress(started_at.elapsed().as_secs_f64()),
                    "shred compare live progress"
                );
            }
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    info!("shutdown signal received; stopping shred comparison");
                    break;
                }
            }
        }
    }

    // Stop receiver threads first (drops deshred_tx senders), then join deshred workers so final
    // DeshredStats and any in-flight batches are flushed before draining event_rx.
    stop_flag.store(true, Ordering::Relaxed);
    for handle in rx_handles {
        let _ = handle.join();
    }
    for handle in deshred_handles {
        let _ = handle.join();
    }
    while let Ok(ev) = event_rx.try_recv() {
        apply_event(&mut tracker, ev, false, slot_log_writer.as_mut());
    }

    let elapsed_secs = started_at.elapsed().as_secs_f64();
    Ok(tracker.finalize(elapsed_secs, slot_log_writer.as_mut()))
}

fn sanitize_thread_name(name: &str) -> String {
    name.chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .take(16)
        .collect()
}

fn run_udp_receiver_thread(
    source_idx: usize,
    source_name: String,
    socket: std::net::UdpSocket,
    shred_version_filter: Option<u16>,
    stop: Arc<AtomicBool>,
    event_tx: mpsc::UnboundedSender<CompareEvent>,
    deshred_tx: Option<std_mpsc::SyncSender<(Vec<u8>, Instant)>>,
) {
    let mut buf = [0u8; 2048];
    while !stop.load(Ordering::Relaxed) {
        match socket.recv(&mut buf) {
            Ok(n) => {
                let observed_instant = Instant::now();
                let packet = &buf[..n];
                let Some(header) = parse_shred_header(packet) else {
                    let _ = event_tx.send(CompareEvent::InvalidPacket { source_idx });
                    continue;
                };
                if let Some(expected) = shred_version_filter
                    && header.version != expected
                {
                    let _ = event_tx.send(CompareEvent::FilteredVersion { source_idx });
                    continue;
                }
                let wall_utc_ms = Utc::now().timestamp_millis();
                if event_tx
                    .send(CompareEvent::Shred {
                        source_idx,
                        header,
                        observed_instant,
                        wall_utc_ms,
                    })
                    .is_err()
                {
                    break;
                }
                if let Some(ref dtx) = deshred_tx {
                    match dtx.try_send((packet.to_vec(), observed_instant)) {
                        Ok(()) => {}
                        Err(std_mpsc::TrySendError::Full(_)) => {
                            let _ = event_tx.send(CompareEvent::DeshredDropped { source_idx });
                        }
                        Err(std_mpsc::TrySendError::Disconnected(_)) => {}
                    }
                }
            }
            Err(err)
                if matches!(
                    err.kind(),
                    io::ErrorKind::WouldBlock
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::Interrupted
                ) => {}
            Err(err) => {
                warn!(source = %source_name, error = %err, "UDP shred recv error");
                thread::sleep(Duration::from_millis(5));
            }
        }
    }
}

fn run_deshred_worker(
    source_idx: usize,
    shred_version_filter: Option<u16>,
    rx: std_mpsc::Receiver<(Vec<u8>, Instant)>,
    event_tx: mpsc::UnboundedSender<CompareEvent>,
) {
    let mut reassembler = ShredReassembler::new(shred_version_filter);
    while let Ok((packet, observed_instant)) = rx.recv() {
        let decode_start = Instant::now();
        let batches = reassembler.ingest_packet(&packet);
        if !batches.is_empty() {
            let ready_instant = observed_instant + decode_start.elapsed();
            for batch in batches {
                if batch.payload.is_empty() {
                    continue;
                }
                if event_tx
                    .send(CompareEvent::BatchReady {
                        source_idx,
                        slot: batch.slot,
                        start_shred_index: batch.start_shred_index,
                        end_shred_index: batch.end_shred_index,
                        ready_instant,
                    })
                    .is_err()
                {
                    return;
                }
            }
        }
    }
    let _ = event_tx.send(CompareEvent::DeshredStats {
        source_idx,
        fec_recovered_data_shreds: reassembler.stats.fec_recovered_data_shreds,
        fec_recovery_errors: reassembler.stats.fec_recovery_errors,
    });
}

fn apply_event(
    tracker: &mut ShredCompareTracker,
    event: CompareEvent,
    allow_new_keys: bool,
    slot_log_writer: Option<&mut JsonlWriter>,
) {
    match event {
        CompareEvent::Shred {
            source_idx,
            header,
            observed_instant,
            wall_utc_ms,
        } => {
            tracker.record_shred(
                source_idx,
                header,
                observed_instant,
                wall_utc_ms,
                allow_new_keys,
                slot_log_writer,
            );
        }
        CompareEvent::InvalidPacket { source_idx } => tracker.record_invalid_packet(source_idx),
        CompareEvent::FilteredVersion { source_idx } => tracker.record_filtered_version(source_idx),
        CompareEvent::DeshredDropped { source_idx } => tracker.record_deshred_dropped(source_idx),
        CompareEvent::BatchReady {
            source_idx,
            slot,
            start_shred_index,
            end_shred_index,
            ready_instant,
        } => {
            tracker.record_batch_ready(
                source_idx,
                slot,
                start_shred_index,
                end_shred_index,
                ready_instant,
                allow_new_keys,
            );
        }
        CompareEvent::DeshredStats {
            source_idx,
            fec_recovered_data_shreds,
            fec_recovery_errors,
        } => {
            tracker.record_deshred_stats(
                source_idx,
                fec_recovered_data_shreds,
                fec_recovery_errors,
            );
        }
    }
}

/// Format a [`ShredCompareSummary`] as readable Markdown tables.
pub fn format_shred_compare_markdown(summary: &ShredCompareSummary) -> String {
    let mut out = String::new();
    let _ = writeln!(
        out,
        "=== Speedtrench Raw Shred Speed Comparison ({:.1}s, {} unique shreds, {} slots) ===",
        summary.elapsed_secs, summary.total_unique_shreds, summary.total_unique_slots
    );
    let _ = writeln!(out);

    let _ = writeln!(out, "### Per-Source Shred Throughput, Coverage & First-Seen Wins");
    let _ = writeln!(
        out,
        "| Source | Bind | Valid Shreds | Unique | Unique-Only | Missed | Coverage | Dup | PPS | Shred 1st Wins | Slots | Slot 1st Wins | Versions | FEC Recov |"
    );
    let _ = writeln!(
        out,
        "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: |"
    );
    for s in &summary.sources {
        let versions = if s.shred_versions.is_empty() {
            "—".to_owned()
        } else {
            s.shred_versions
                .iter()
                .map(u16::to_string)
                .collect::<Vec<_>>()
                .join(",")
        };
        let fec = if summary.deshred_enabled {
            format!("{} ({}b)", s.fec_recovered_data_shreds, s.deshred_batches)
        } else {
            "off".to_owned()
        };
        let _ = writeln!(
            out,
            "| {} | {} | {} | {} | {} | {} | {:.1}% | {} | {:.1} | {} ({:.1}%) | {} | {} ({:.1}%) | {} | {} |",
            s.source,
            s.bind_addr,
            s.valid_shreds,
            s.unique_shreds,
            s.unique_only,
            s.missed,
            s.coverage_pct,
            s.duplicates,
            s.pps,
            s.shred_first_wins,
            s.shred_first_win_rate_pct,
            s.slots_seen,
            s.slot_first_wins,
            s.slot_first_win_rate_pct,
            versions,
            fec
        );
    }

    append_pairwise_md_section(
        &mut out,
        "Per-Shred First-Seen Latency — All Shreds (Monotonic Clock, B - A in ms; positive => A faster)",
        &summary.per_shred_all,
    );
    append_pairwise_md_section(
        &mut out,
        "Per-Shred First-Seen Latency — Data Shreds Only (B - A in ms; positive => A faster)",
        &summary.per_shred_data,
    );
    append_pairwise_md_section(
        &mut out,
        "Per-Shred First-Seen Latency — Coding Shreds Only (B - A in ms; positive => A faster)",
        &summary.per_shred_code,
    );
    append_pairwise_md_section(
        &mut out,
        "Per-Slot First-Seen Arrival Latency (Earliest Shred per Slot, B - A in ms; positive => A faster)",
        &summary.per_slot_first_seen,
    );
    if summary.deshred_enabled && !summary.per_entry_batch_ready.is_empty() {
        append_pairwise_md_section(
            &mut out,
            "Deshredded Entry-Batch Ready Latency (Incl. Local Reed-Solomon FEC, B - A in ms; positive => A faster)",
            &summary.per_entry_batch_ready,
        );
    }

    out
}

fn append_pairwise_md_section(out: &mut String, heading: &str, rows: &[ShredPairwiseStats]) {
    let _ = writeln!(out);
    let _ = writeln!(out, "### {heading}");
    if rows.is_empty() {
        let _ = writeln!(out, "(no overlapping observations between any two sources)");
        return;
    }
    let _ = writeln!(
        out,
        "| Comparison (B - A) | N | A Faster | B Faster | Ties | Min | P10 | P25 | P50 | P75 | P90 | P95 | P99 | Max | Avg |"
    );
    let _ = writeln!(
        out,
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"
    );
    for r in rows {
        let _ = writeln!(
            out,
            "| {} | {} | {} ({:.1}%) | {} ({:.1}%) | {} | {:+.2} | {:+.2} | {:+.2} | {:+.2} | {:+.2} | {:+.2} | {:+.2} | {:+.2} | {:+.2} | {:+.2} |",
            r.label,
            r.n,
            r.a_first,
            r.a_win_rate_pct,
            r.b_first,
            r.b_win_rate_pct,
            r.ties,
            r.min_ms,
            r.p10_ms,
            r.p25_ms,
            r.p50_ms,
            r.p75_ms,
            r.p90_ms,
            r.p95_ms,
            r.p99_ms,
            r.max_ms,
            r.avg_ms,
        );
    }
}

/// Write a pretty-printed JSON [`ShredCompareSummary`] to disk, creating parent directories if needed.
pub fn write_shred_compare_json(summary: &ShredCompareSummary, path: &Path) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create directory {}", parent.display()))?;
    }
    let body = serde_json::to_string_pretty(summary)
        .context("failed to serialize shred compare summary")?;
    std::fs::write(path, body)
        .with_context(|| format!("failed to write shred compare JSON {}", path.display()))?;
    Ok(())
}

/// Render a self-contained, CSP-safe static HTML5 report for raw UDP shred comparison.
///
/// Guarantees zero external assets, zero `<script>` tags, and zero inline event handlers.
pub fn render_shred_compare_html(summary: &ShredCompareSummary) -> String {
    let mut html = String::with_capacity(16 * 1024);

    let fastest_shred_summary = summary
        .per_shred_all
        .first()
        .map(|p| {
            let winner = if p.p50_ms >= 0.0 {
                &p.source_a
            } else {
                &p.source_b
            };
            format!("{winner} (P50 {:+.2} ms)", p.p50_ms)
        })
        .unwrap_or_else(|| "—".to_owned());

    let _ = writeln!(
        html,
        r#"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Speedtrench Raw Shred Speed Report</title>
<style>
:root {{
  --bg: #0b1120;
  --surface: #111827;
  --surface-alt: #172033;
  --border: #263248;
  --text: #e5edf7;
  --muted: #93a4bc;
  --accent: #38bdf8;
  --good: #22c55e;
  --good-soft: rgba(34, 197, 94, 0.14);
  --warn: #f97316;
  --warn-soft: rgba(249, 115, 22, 0.14);
  --mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, "Liberation Mono", monospace;
  --sans: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
}}
* {{ box-sizing: border-box; }}
body {{
  margin: 0;
  padding: 28px 20px 56px;
  background: var(--bg);
  color: var(--text);
  font-family: var(--sans);
  line-height: 1.5;
}}
.container {{ max-width: 1360px; margin: 0 auto; }}
header {{
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: baseline;
  gap: 12px;
  margin-bottom: 24px;
  padding-bottom: 16px;
  border-bottom: 1px solid var(--border);
}}
h1 {{ margin: 0; font-size: 1.6rem; letter-spacing: -0.02em; }}
.subtitle {{ color: var(--muted); font-size: 0.88rem; font-family: var(--mono); margin-top: 4px; }}
.kpis {{
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(210px, 1fr));
  gap: 14px;
  margin-bottom: 24px;
}}
.kpi {{
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 10px;
  padding: 14px 16px;
}}
.kpi-label {{ font-size: 0.76rem; text-transform: uppercase; letter-spacing: 0.06em; color: var(--muted); }}
.kpi-value {{ margin-top: 6px; font-size: 1.24rem; font-weight: 700; font-family: var(--mono); font-variant-numeric: tabular-nums; }}
.card {{
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 12px;
  padding: 18px 20px;
  margin-bottom: 22px;
}}
.card h2 {{ margin: 0 0 6px; font-size: 1.08rem; }}
.card p.note {{ margin: 0 0 14px; font-size: 0.85rem; color: var(--muted); }}
.chart-wrap {{ overflow-x: auto; padding: 6px 0 12px; }}
.table-wrap {{ overflow-x: auto; }}
table {{ width: 100%; border-collapse: collapse; font-size: 0.84rem; font-variant-numeric: tabular-nums; }}
th, td {{ padding: 8px 10px; border-bottom: 1px solid var(--border); text-align: left; white-space: nowrap; }}
th {{ background: var(--surface-alt); color: var(--muted); font-weight: 600; font-size: 0.74rem; text-transform: uppercase; letter-spacing: 0.04em; }}
td.num, th.num {{ text-align: right; font-family: var(--mono); }}
tbody tr:hover {{ background: rgba(56, 189, 248, 0.05); }}
.mono {{ font-family: var(--mono); }}
.badge {{ display: inline-block; padding: 2px 7px; border-radius: 999px; font-size: 0.75rem; font-family: var(--mono); font-weight: 600; }}
.badge-fast {{ background: var(--good-soft); color: var(--good); }}
.badge-slow {{ background: var(--warn-soft); color: var(--warn); }}
footer {{ margin-top: 28px; color: var(--muted); font-size: 0.8rem; font-family: var(--mono); text-align: center; }}
</style>
</head>
<body>
<div class="container">
<header>
  <div>
    <h1>Speedtrench Raw Shred Speed Report</h1>
    <div class="subtitle">Generated {} &middot; Single-process monotonic clock (std::time::Instant)</div>
  </div>
  <div class="subtitle">Deshred + FEC: {}</div>
</header>
<section class="kpis">
  <div class="kpi"><div class="kpi-label">Duration</div><div class="kpi-value">{:.1}s</div></div>
  <div class="kpi"><div class="kpi-label">Unique Shreds</div><div class="kpi-value">{} ({}d / {}c)</div></div>
  <div class="kpi"><div class="kpi-label">Unique Slots</div><div class="kpi-value">{}</div></div>
  <div class="kpi"><div class="kpi-label">Lead Pair (All Shreds)</div><div class="kpi-value">{}</div></div>
</section>"#,
        escape_html(&summary.generated_at),
        if summary.deshred_enabled { "enabled" } else { "disabled" },
        summary.elapsed_secs,
        summary.total_unique_shreds,
        summary.total_unique_data_shreds,
        summary.total_unique_coding_shreds,
        summary.total_unique_slots,
        escape_html(&fastest_shred_summary),
    );

    // Per-source table
    let _ = writeln!(
        html,
        r#"<section class="card">
<h2>Per-Source Throughput, Coverage &amp; First-Seen Wins</h2>
<p class="note">Each port runs on a dedicated OS receive thread with monotonic timestamps captured immediately after UDP recv().</p>
<div class="table-wrap"><table>
<thead><tr>
  <th>Source</th><th>Bind</th><th class="num">Valid</th><th class="num">Unique</th>
  <th class="num">Unique-Only</th><th class="num">Missed</th><th class="num">Coverage</th>
  <th class="num">Dup</th><th class="num">PPS</th><th class="num">Shred 1st Wins</th>
  <th class="num">Slots</th><th class="num">Slot 1st Wins</th><th>Versions</th><th class="num">FEC Recov</th>
</tr></thead><tbody>"#
    );
    for s in &summary.sources {
        let versions = if s.shred_versions.is_empty() {
            "—".to_owned()
        } else {
            s.shred_versions
                .iter()
                .map(u16::to_string)
                .collect::<Vec<_>>()
                .join(",")
        };
        let _ = writeln!(
            html,
            "<tr><td class=\"mono\">{}</td><td class=\"mono\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{}</td><td class=\"num\">{:.1}%</td><td class=\"num\">{}</td><td class=\"num\">{:.1}</td><td class=\"num\">{} ({:.1}%)</td><td class=\"num\">{}</td><td class=\"num\">{} ({:.1}%)</td><td class=\"mono\">{}</td><td class=\"num\">{}</td></tr>",
            escape_html(&s.source),
            escape_html(&s.bind_addr),
            s.valid_shreds,
            s.unique_shreds,
            s.unique_only,
            s.missed,
            s.coverage_pct,
            s.duplicates,
            s.pps,
            s.shred_first_wins,
            s.shred_first_win_rate_pct,
            s.slots_seen,
            s.slot_first_wins,
            s.slot_first_win_rate_pct,
            escape_html(&versions),
            s.fec_recovered_data_shreds,
        );
    }
    let _ = writeln!(html, "</tbody></table></div></section>");

    append_pairwise_html_card(
        &mut html,
        "Per-Shred First-Seen Latency — All Shreds",
        "Signed monotonic delta B - A in ms. Positive (+) means A received the shred earlier than B.",
        &summary.per_shred_all,
        true,
    );
    append_pairwise_html_card(
        &mut html,
        "Per-Shred First-Seen Latency — Data Shreds Only",
        "Data shreds carry ledger entries directly; coding shreds are excluded.",
        &summary.per_shred_data,
        false,
    );
    append_pairwise_html_card(
        &mut html,
        "Per-Shred First-Seen Latency — Coding Shreds Only",
        "Reed-Solomon parity coding shreds only.",
        &summary.per_shred_code,
        false,
    );
    append_pairwise_html_card(
        &mut html,
        "Per-Slot First-Seen Arrival Latency",
        "Compares the earliest shred arriving for each slot on Port A vs Port B.",
        &summary.per_slot_first_seen,
        true,
    );
    if summary.deshred_enabled && !summary.per_entry_batch_ready.is_empty() {
        append_pairwise_html_card(
            &mut html,
            "Deshredded Entry-Batch Ready Latency (Incl. Local FEC Recovery)",
            "Time when each port's independent ShredReassembler completed a decodable entry segment (slot, start_idx..=end_idx).",
            &summary.per_entry_batch_ready,
            true,
        );
    }

    // Per-slot timeline matrix (capped to keep HTML lightweight)
    let _ = writeln!(
        html,
        r#"<section class="card">
<h2>Per-Slot First-Seen Timeline</h2>"#
    );
    if summary.slots.len() > MAX_HTML_SLOT_ROWS {
        let _ = writeln!(
            html,
            "<p class=\"note\">Showing latest {} of {} slots (all slots are preserved in the JSON summary).</p>",
            MAX_HTML_SLOT_ROWS,
            summary.slots.len()
        );
    } else {
        let _ = writeln!(
            html,
            "<p class=\"note\">Earliest shred observed per slot across each UDP source (showing {} slots).</p>",
            summary.slots.len()
        );
    }

    let _ = writeln!(html, "<div class=\"table-wrap\"><table><thead><tr><th>Slot</th><th>First Observed (UTC)</th><th>Fastest</th>");
    for s in &summary.sources {
        let _ = write!(html, "<th class=\"num\">{}</th>", escape_html(&s.source));
    }
    let _ = writeln!(html, "</tr></thead><tbody>");

    let start_idx = summary.slots.len().saturating_sub(MAX_HTML_SLOT_ROWS);
    for row in &summary.slots[start_idx..] {
        let _ = write!(
            html,
            "<tr><td class=\"mono\">{}</td><td class=\"mono\">{}</td><td><span class=\"badge badge-fast\">{}</span></td>",
            row.slot,
            escape_html(&row.first_observed_at),
            escape_html(&row.fastest_source),
        );
        for s in &summary.sources {
            if let Some(arr) = row.arrivals.iter().find(|a| a.source == s.source) {
                let kind = if arr.first_shred_is_code { "c" } else { "d" };
                let badge = if arr.is_fastest {
                    format!(
                        "<span class=\"badge badge-fast\">0.00 ms (#{}{kind})</span>",
                        arr.first_shred_index
                    )
                } else {
                    format!(
                        "<span class=\"badge badge-slow\">+{:.2} ms (#{}{kind})</span>",
                        arr.delta_from_first_ms, arr.first_shred_index
                    )
                };
                let _ = write!(html, "<td class=\"num\">{badge}</td>");
            } else {
                let _ = write!(html, "<td class=\"num\">—</td>");
            }
        }
        let _ = writeln!(html, "</tr>");
    }

    let _ = writeln!(
        html,
        r#"</tbody></table></div></section>
<footer>Speedtrench raw UDP shred speed benchmark &middot; zero external scripts or assets</footer>
</div>
</body>
</html>"#
    );

    html
}

fn append_pairwise_html_card(
    html: &mut String,
    title: &str,
    note: &str,
    rows: &[ShredPairwiseStats],
    include_chart: bool,
) {
    let _ = writeln!(
        html,
        "<section class=\"card\"><h2>{}</h2><p class=\"note\">{}</p>",
        escape_html(title),
        escape_html(note),
    );
    if rows.is_empty() {
        let _ = writeln!(
            html,
            "<p class=\"note\">(no overlapping observations between any two sources)</p></section>"
        );
        return;
    }

    if include_chart {
        let _ = writeln!(html, "<div class=\"chart-wrap\">{}</div>", render_pairwise_svg(rows));
    }

    let _ = writeln!(
        html,
        r#"<div class="table-wrap"><table>
<thead><tr>
  <th>Comparison (B - A)</th><th class="num">N</th><th class="num">A Faster</th>
  <th class="num">B Faster</th><th class="num">Ties</th><th class="num">Min</th>
  <th class="num">P10</th><th class="num">P25</th><th class="num">P50</th>
  <th class="num">P75</th><th class="num">P90</th><th class="num">P95</th>
  <th class="num">P99</th><th class="num">Max</th><th class="num">Avg</th>
</tr></thead><tbody>"#
    );
    for r in rows {
        let p50_class = if r.p50_ms >= 0.0 {
            "badge-fast"
        } else {
            "badge-slow"
        };
        let _ = writeln!(
            html,
            "<tr><td class=\"mono\">{}</td><td class=\"num\">{}</td><td class=\"num\">{} ({:.1}%)</td><td class=\"num\">{} ({:.1}%)</td><td class=\"num\">{}</td><td class=\"num\">{:+.2}</td><td class=\"num\">{:+.2}</td><td class=\"num\">{:+.2}</td><td class=\"num\"><span class=\"badge {}\">{:+.2}</span></td><td class=\"num\">{:+.2}</td><td class=\"num\">{:+.2}</td><td class=\"num\">{:+.2}</td><td class=\"num\">{:+.2}</td><td class=\"num\">{:+.2}</td><td class=\"num\">{:+.2}</td></tr>",
            escape_html(&r.label),
            r.n,
            r.a_first,
            r.a_win_rate_pct,
            r.b_first,
            r.b_win_rate_pct,
            r.ties,
            r.min_ms,
            r.p10_ms,
            r.p25_ms,
            p50_class,
            r.p50_ms,
            r.p75_ms,
            r.p90_ms,
            r.p95_ms,
            r.p99_ms,
            r.max_ms,
            r.avg_ms,
        );
    }
    let _ = writeln!(html, "</tbody></table></div></section>");
}

fn render_pairwise_svg(rows: &[ShredPairwiseStats]) -> String {
    let width = 920.0f64;
    let label_w = 240.0f64;
    let right_pad = 130.0f64;
    let plot_w = width - label_w - right_pad;
    let row_h = 34.0f64;
    let top_pad = 24.0f64;
    let height = top_pad + (rows.len() as f64) * row_h + 20.0;

    let max_abs = rows
        .iter()
        .flat_map(|r| [r.p10_ms.abs(), r.p50_ms.abs(), r.p90_ms.abs()])
        .fold(1.0f64, f64::max)
        * 1.15;
    let zero_x = label_w + plot_w / 2.0;
    let to_x = |v: f64| -> f64 { zero_x + (v / max_abs) * (plot_w / 2.0) };

    let mut svg = String::new();
    let _ = writeln!(
        svg,
        "<svg viewBox=\"0 0 {width:.0} {height:.0}\" width=\"100%\" style=\"max-width:{width:.0}px\" xmlns=\"http://www.w3.org/2000/svg\">"
    );
    let _ = writeln!(
        svg,
        "<line x1=\"{zero_x:.1}\" y1=\"{top_pad:.1}\" x2=\"{zero_x:.1}\" y2=\"{:.1}\" stroke=\"#475569\" stroke-dasharray=\"3,3\"/>",
        height - 14.0
    );
    let _ = writeln!(
        svg,
        "<text x=\"{zero_x:.1}\" y=\"14\" text-anchor=\"middle\" fill=\"#93a4bc\" font-size=\"11\" font-family=\"monospace\">0 ms (right = A faster, left = B faster; bar = P25..P75, dot = P50)</text>"
    );

    for (idx, r) in rows.iter().enumerate() {
        let cy = top_pad + (idx as f64) * row_h + row_h / 2.0;
        let x25 = to_x(r.p25_ms);
        let x75 = to_x(r.p75_ms);
        let x50 = to_x(r.p50_ms);
        let bar_x = x25.min(x75);
        let bar_w = (x75 - x25).abs().max(2.0);
        let color = if r.p50_ms >= 0.0 {
            "#22c55e"
        } else {
            "#f97316"
        };

        let _ = writeln!(
            svg,
            "<text x=\"{:.1}\" y=\"{:.1}\" text-anchor=\"end\" fill=\"#e5edf7\" font-size=\"12\" font-family=\"monospace\">{}</text>",
            label_w - 12.0,
            cy + 4.0,
            escape_html(&r.label)
        );
        let _ = writeln!(
            svg,
            "<rect x=\"{bar_x:.1}\" y=\"{:.1}\" width=\"{bar_w:.1}\" height=\"10\" rx=\"3\" fill=\"{color}\" opacity=\"0.45\"/>",
            cy - 5.0
        );
        let _ = writeln!(
            svg,
            "<circle cx=\"{x50:.1}\" cy=\"{cy:.1}\" r=\"5\" fill=\"{color}\"/>"
        );
        let _ = writeln!(
            svg,
            "<text x=\"{:.1}\" y=\"{:.1}\" fill=\"#e5edf7\" font-size=\"12\" font-family=\"monospace\">P50 {:+.2} ms</text>",
            width - right_pad + 10.0,
            cy + 4.0,
            r.p50_ms
        );
    }

    let _ = writeln!(svg, "</svg>");
    svg
}

/// Write a static HTML5 [`ShredCompareSummary`] report to disk.
pub fn write_shred_compare_html(summary: &ShredCompareSummary, path: &Path) -> Result<()> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("failed to create directory {}", parent.display()))?;
    }
    let html = render_shred_compare_html(summary);
    std::fs::write(path, html)
        .with_context(|| format!("failed to write shred compare HTML {}", path.display()))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sol::shred::{
        MerkleParams,
        tests::{build_merkle_fec_set, encode_entries_bincode, encode_legacy_tx},
    };

    #[test]
    fn resolves_cli_env_and_rejects_duplicate_names_or_ports() {
        let sources = resolve_shred_compare_sources(
            None,
            &[
                "jito=0.0.0.0:8001?shred_version=50093".to_owned(),
                "helius=udp://0.0.0.0:8002?recv_buf_kb=8192".to_owned(),
            ],
            None,
            None,
        )
        .unwrap();
        assert_eq!(sources.len(), 2);
        assert_eq!(sources[0].name, "jito");
        assert_eq!(sources[0].bind.bind_addr.port(), 8001);
        assert_eq!(sources[0].bind.shred_version, Some(50093));
        assert_eq!(sources[1].name, "helius");
        assert_eq!(sources[1].bind.bind_addr.port(), 8002);
        assert_eq!(sources[1].bind.recv_buf_bytes, 8192 * 1024);

        // Env fallback
        let env_sources = resolve_shred_compare_sources(
            None,
            &[],
            Some("a=127.0.0.1:9001,b=127.0.0.1:9002"),
            None,
        )
        .unwrap();
        assert_eq!(env_sources.len(), 2);
        assert_eq!(env_sources[0].name, "a");
        assert_eq!(env_sources[1].name, "b");

        // Duplicate name rejected
        assert!(
            resolve_shred_compare_sources(
                None,
                &["a=127.0.0.1:9001".to_owned(), "a=127.0.0.1:9002".to_owned()],
                None,
                None,
            )
            .is_err()
        );

        // Duplicate non-zero port rejected
        assert!(
            resolve_shred_compare_sources(
                None,
                &["a=127.0.0.1:9001".to_owned(), "b=127.0.0.1:9001".to_owned()],
                None,
                None,
            )
            .is_err()
        );

        // Ephemeral port 0 allowed twice for tests
        let eph = resolve_shred_compare_sources(
            None,
            &["a=127.0.0.1:0".to_owned(), "b=127.0.0.1:0".to_owned()],
            None,
            None,
        )
        .unwrap();
        assert_eq!(eph.len(), 2);
    }

    #[test]
    fn tracker_separates_data_and_code_namespaces_dedups_and_evicts_sliding_window() {
        let descs = vec![
            BoundSourceDescriptor {
                name: "a".to_owned(),
                endpoint: "udp://127.0.0.1:8001".to_owned(),
                bind_addr: "127.0.0.1:8001".parse().unwrap(),
                recv_buf_bytes: 1024,
                shred_version_filter: None,
            },
            BoundSourceDescriptor {
                name: "b".to_owned(),
                endpoint: "udp://127.0.0.1:8002".to_owned(),
                bind_addr: "127.0.0.1:8002".parse().unwrap(),
                recv_buf_bytes: 1024,
                shred_version_filter: None,
            },
        ];

        let mut tracker = ShredCompareTracker::new(descs, false);
        let t0 = Instant::now();

        // Same slot=100, index=0 for BOTH data and coding shreds must be tracked separately!
        let data0 = ShredHeaderInfo {
            slot: 100,
            index: 0,
            version: 50093,
            fec_set_index: 0,
            is_code: false,
            data_complete: true,
            last_in_slot: false,
        };
        let code0 = ShredHeaderInfo {
            slot: 100,
            index: 0,
            version: 50093,
            fec_set_index: 0,
            is_code: true,
            data_complete: false,
            last_in_slot: false,
        };

        // Data shred 0: a faster by 10ms, plus duplicate on a
        tracker.record_shred(0, data0, t0, 1_700_000_000_000, true, None);
        tracker.record_shred(
            0,
            data0,
            t0 + Duration::from_millis(50),
            1_700_000_000_050,
            true,
            None,
        );
        tracker.record_shred(
            1,
            data0,
            t0 + Duration::from_millis(10),
            1_700_000_000_010,
            true,
            None,
        );

        // Coding shred 0: b faster by 4ms
        tracker.record_shred(
            1,
            code0,
            t0 + Duration::from_millis(2),
            1_700_000_000_002,
            true,
            None,
        );
        tracker.record_shred(
            0,
            code0,
            t0 + Duration::from_millis(6),
            1_700_000_000_006,
            true,
            None,
        );

        // Trigger sliding-window eviction by advancing > SLOT_EVICT_LAG slots
        let later = ShredHeaderInfo {
            slot: 100 + SLOT_EVICT_LAG + 5,
            index: 0,
            version: 50093,
            fec_set_index: 0,
            is_code: false,
            data_complete: true,
            last_in_slot: true,
        };
        tracker.record_shred(
            0,
            later,
            t0 + Duration::from_millis(100),
            1_700_000_000_100,
            true,
            None,
        );
        // Verify slot 100 was evicted from active map
        assert!(!tracker.active_shred_slots.contains_key(&100));

        // Grace-period packet for an unseen shred must NOT create a new unique key
        let grace_unseen = ShredHeaderInfo {
            slot: 100 + SLOT_EVICT_LAG + 5,
            index: 9,
            version: 50093,
            fec_set_index: 0,
            is_code: false,
            data_complete: false,
            last_in_slot: false,
        };
        tracker.record_shred(
            1,
            grace_unseen,
            t0 + Duration::from_millis(105),
            1_700_000_000_105,
            false,
            None,
        );

        let summary = tracker.finalize(1.0, None);
        assert_eq!(summary.total_unique_shreds, 3); // data0, code0, later
        assert_eq!(summary.total_unique_data_shreds, 2);
        assert_eq!(summary.total_unique_coding_shreds, 1);
        assert_eq!(summary.sources[0].duplicates, 1);
        assert_eq!(summary.sources[0].unique_only, 1); // `later`
        assert_eq!(summary.sources[1].missed, 1);

        assert_eq!(summary.per_shred_data.len(), 1);
        assert_eq!(summary.per_shred_data[0].n, 1);
        assert!((summary.per_shred_data[0].p50_ms - 10.0).abs() < 0.05);

        assert_eq!(summary.per_shred_code.len(), 1);
        assert_eq!(summary.per_shred_code[0].n, 1);
        assert!((summary.per_shred_code[0].p50_ms - (-4.0)).abs() < 0.05);

        assert_eq!(summary.per_shred_all[0].n, 2);
        assert_eq!(summary.per_shred_all[0].a_first, 1);
        assert_eq!(summary.per_shred_all[0].b_first, 1);

        // Slot 100 first-seen: a saw data0 at t0, b saw code0 at t0+2ms -> delta = +2ms (a faster)
        assert_eq!(summary.per_slot_first_seen.len(), 1);
        assert!((summary.per_slot_first_seen[0].p50_ms - 2.0).abs() < 0.05);
    }

    #[tokio::test]
    async fn end_to_end_two_port_udp_loopback_compares_shred_slot_and_fec_batch_latency() {
        let cfg_a = ShredUdpBindConfig::parse_url("udp://127.0.0.1:0?shred_version=50093").unwrap();
        let cfg_b = ShredUdpBindConfig::parse_url("udp://127.0.0.1:0?shred_version=50093").unwrap();
        let (sock_a, buf_a) = bind_shred_std_udp_socket(&cfg_a, false).unwrap();
        let (sock_b, buf_b) = bind_shred_std_udp_socket(&cfg_b, false).unwrap();
        let addr_a = sock_a.local_addr().unwrap();
        let addr_b = sock_b.local_addr().unwrap();

        let bound = vec![
            (
                BoundSourceDescriptor {
                    name: "port_a".to_owned(),
                    endpoint: format!("udp://{addr_a}?shred_version=50093"),
                    bind_addr: addr_a,
                    recv_buf_bytes: buf_a,
                    shred_version_filter: Some(50093),
                },
                sock_a,
            ),
            (
                BoundSourceDescriptor {
                    name: "port_b".to_owned(),
                    endpoint: format!("udp://{addr_b}?shred_version=50093"),
                    bind_addr: addr_b,
                    recv_buf_bytes: buf_b,
                    shred_version_filter: Some(50093),
                },
                sock_b,
            ),
        ];

        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        let runner = tokio::spawn(async move {
            run_shred_compare_bound(
                bound,
                Duration::from_millis(450),
                Duration::from_millis(150),
                true,
                None,
                None,
                shutdown_rx,
            )
            .await
        });

        let merkle = MerkleParams {
            proof_size: 6,
            chained: true,
            resigned: false,
        };
        // Valid Solana legacy transactions spanning multiple data shreds (>2 KB per slot).
        let make_slot_payload = |seed: u8| {
            let txs: Vec<Vec<u8>> = (0..10u8)
                .map(|i| {
                    encode_legacy_tx(
                        [seed.wrapping_add(i); 64],
                        &[[1u8; 32], [2u8; 32], [3u8; 32]],
                        &[(2, &[0, 1], &[seed; 80])],
                    )
                })
                .collect();
            encode_entries_bincode(&[txs])
        };
        let payload1 = make_slot_payload(0x11);
        let (data1, code1) =
            build_merkle_fec_set(470_000_001, 50093, 0, merkle, 4, 4, &payload1, true);
        let payload2 = make_slot_payload(0x22);
        let (data2, code2) =
            build_merkle_fec_set(470_000_002, 50093, 0, merkle, 4, 4, &payload2, true);

        let sender = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;

        // Slot 1: port_a receives data[1..4] + code[0] immediately (drops data[0], recovers via FEC!)
        // plus one duplicate of data[1] and one invalid beacon packet.
        for pkt in &data1[1..] {
            sender.send_to(pkt, addr_a).await.unwrap();
        }
        sender.send_to(&code1[0], addr_a).await.unwrap();
        sender.send_to(&data1[1], addr_a).await.unwrap(); // dup on port_a
        sender.send_to(&[0u8; 32], addr_a).await.unwrap(); // invalid packet

        // 20ms later, port_b receives all data[0..4] + code[0].
        tokio::time::sleep(Duration::from_millis(20)).await;
        for pkt in &data1 {
            sender.send_to(pkt, addr_b).await.unwrap();
        }
        sender.send_to(&code1[0], addr_b).await.unwrap();

        // Slot 2: send all shreds to port_a first, then 25ms later to port_b.
        tokio::time::sleep(Duration::from_millis(20)).await;
        for pkt in &data2 {
            sender.send_to(pkt, addr_a).await.unwrap();
        }
        sender.send_to(&code2[0], addr_a).await.unwrap();
        tokio::time::sleep(Duration::from_millis(25)).await;
        for pkt in &data2 {
            sender.send_to(pkt, addr_b).await.unwrap();
        }
        sender.send_to(&code2[0], addr_b).await.unwrap();

        let summary = runner.await.unwrap().unwrap();
        assert_eq!(summary.total_unique_slots, 2);
        // Slot 1: 4 data + 1 code = 5 unique; Slot 2: 4 data + 1 code = 5 unique => 10 unique
        assert_eq!(summary.total_unique_shreds, 10);
        assert_eq!(summary.sources[0].source, "port_a");
        assert_eq!(summary.sources[0].unique_shreds, 9); // missed data1[0]
        assert_eq!(summary.sources[0].missed, 1);
        assert_eq!(summary.sources[0].duplicates, 1);
        assert_eq!(summary.sources[0].invalid_packets, 1);
        assert_eq!(summary.sources[0].fec_recovered_data_shreds, 1);
        assert_eq!(summary.sources[0].deshred_batches, 2);

        assert_eq!(summary.sources[1].source, "port_b");
        assert_eq!(summary.sources[1].unique_shreds, 10);
        assert_eq!(summary.sources[1].unique_only, 1); // data1[0]
        assert_eq!(summary.sources[1].deshred_batches, 2);

        // port_a should win 100% of overlapping shreds, slots, and deshredded batches with +15..+40ms lead
        let all = &summary.per_shred_all[0];
        assert_eq!(all.n, 9);
        assert_eq!(all.a_first, 9);
        assert_eq!(all.b_first, 0);
        assert!(all.p50_ms >= 12.0 && all.p50_ms <= 80.0, "unexpected p50={}", all.p50_ms);

        let slot_cmp = &summary.per_slot_first_seen[0];
        assert_eq!(slot_cmp.n, 2);
        assert_eq!(slot_cmp.a_first, 2);
        assert!(slot_cmp.p50_ms >= 12.0);

        let batch_cmp = &summary.per_entry_batch_ready[0];
        assert_eq!(batch_cmp.n, 2);
        assert_eq!(batch_cmp.a_first, 2);
        assert!(batch_cmp.p50_ms >= 12.0);

        // Verify Markdown & CSP-safe HTML output
        let md = format_shred_compare_markdown(&summary);
        assert!(md.contains("Per-Source Shred Throughput"));
        assert!(md.contains("port_b - port_a"));
        assert!(md.contains("Deshredded Entry-Batch Ready Latency"));

        let html = render_shred_compare_html(&summary);
        assert!(html.contains("Speedtrench Raw Shred Speed Report"));
        assert!(html.contains("<svg "));
        assert!(!html.contains("<script"));
        assert!(!html.contains("onclick="));
    }
}
