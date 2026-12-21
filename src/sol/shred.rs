use std::{
    collections::{HashMap, HashSet, VecDeque},
    net::{IpAddr, Ipv4Addr, SocketAddr, ToSocketAddrs},
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use reed_solomon_erasure::galois_8::ReedSolomon;
use socket2::{Domain, Protocol, Socket, Type};
use tokio::{
    net::UdpSocket,
    sync::{mpsc, watch},
};
use tracing::{debug, info, warn};
use url::Url;

use crate::{
    core::{now_utc, stats::SourceTelemetryEvent},
    sol::{
        geyser::{GeyserEndpointConfig, ObservedGeyserEvent},
        pump::{RawCompiledInstruction, parse_raw_transaction_instructions},
    },
};

pub const SHRED_UDP_TRANSPORT: &str = "shred-udp";
pub const DEFAULT_SHRED_RECV_BUF_KB: usize = 16 * 1024; // 16 MiB
const MIN_SHRED_RECV_BUF_KB: usize = 64;

// Agave wire-format constants (verified against anza-xyz/agave shred/wire-format).
pub const SIZE_OF_SIGNATURE: usize = 64;
pub const SIZE_OF_COMMON_HEADER: usize = 19;
pub const SIZE_OF_DATA_HEADER: usize = 5;
pub const SIZE_OF_CODE_HEADER: usize = 6;
pub const SIZE_OF_DATA_SHRED_HEADERS: usize =
    SIZE_OF_SIGNATURE + SIZE_OF_COMMON_HEADER + SIZE_OF_DATA_HEADER; // 88
pub const SIZE_OF_CODE_SHRED_HEADERS: usize =
    SIZE_OF_SIGNATURE + SIZE_OF_COMMON_HEADER + SIZE_OF_CODE_HEADER; // 89
pub const SIZE_OF_MERKLE_ROOT: usize = 32;
pub const SIZE_OF_MERKLE_PROOF_ENTRY: usize = 20;
pub const SIZE_OF_MERKLE_DATA_PAYLOAD: usize = 1203;
pub const SIZE_OF_MERKLE_CODE_PAYLOAD: usize = 1228;

pub const DATA_COMPLETE_SHRED_FLAG: u8 = 0b0100_0000;
pub const LAST_SHRED_IN_SLOT_FLAG: u8 = 0b1100_0000;

const MAX_DATA_SHREDS_PER_SLOT: usize = 32_768;
const MAX_SHREDS_PER_FEC_SET: usize = 128;
const SLOT_LOOKBACK: u64 = 64;
const MAX_TRACKED_SLOTS: usize = 128;
const MAX_ENTRIES_PER_BATCH: usize = 65_536;
const MAX_TXS_PER_ENTRY: usize = 65_536;
const DEDUP_CAPACITY: usize = 4096;
const UDP_RECV_BUF_SIZE: usize = 2048;
const MAX_DRAIN_BURST: usize = 64;
const TELEMETRY_FLUSH_INTERVAL_MS: u64 = 250;
const TELEMETRY_FLUSH_BATCH_SIZE: usize = 1024;

// V1 transaction config mask bits (SIMD-0385).
const V1_CFG_PRIORITY_FEE_MASK: u32 = 0b11;
const V1_CFG_COMPUTE_UNIT_LIMIT: u32 = 0b100;
const V1_CFG_LOADED_ACCOUNTS_DATA_SIZE_LIMIT: u32 = 0b1000;
const V1_CFG_HEAP_SIZE: u32 = 0b10000;
const V1_CFG_KNOWN_BITS: u32 = V1_CFG_PRIORITY_FEE_MASK
    | V1_CFG_COMPUTE_UNIT_LIMIT
    | V1_CFG_LOADED_ACCOUNTS_DATA_SIZE_LIMIT
    | V1_CFG_HEAP_SIZE;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShredUdpBindConfig {
    pub bind_addr: SocketAddr,
    pub multicast_group: Option<IpAddr>,
    pub multicast_iface_v4: Ipv4Addr,
    pub multicast_iface_v6: u32,
    pub shred_version: Option<u16>,
    pub recv_buf_bytes: usize,
}

impl ShredUdpBindConfig {
    /// Parse a `udp://host:port[?shred_version=N&multicast=IP&iface=IP_OR_IDX&recv_buf_kb=N]` URL.
    pub fn parse_url(raw_url: &str) -> Result<Self> {
        let parsed = Url::parse(raw_url.trim())
            .with_context(|| format!("invalid UDP shred URL '{raw_url}'"))?;
        if parsed.scheme() != "udp" {
            bail!(
                "expected udp:// scheme for raw UDP shreds, got '{}'",
                parsed.scheme()
            );
        }
        let host = parsed
            .host_str()
            .context("UDP shred URL is missing bind host")?;
        let port = parsed
            .port()
            .context("UDP shred URL must specify an explicit port (e.g. udp://0.0.0.0:8001)")?;

        let host_clean = host.trim_start_matches('[').trim_end_matches(']');
        let bind_addr = if let Ok(ip) = host_clean.parse::<IpAddr>() {
            SocketAddr::new(ip, port)
        } else {
            (host_clean, port)
                .to_socket_addrs()
                .with_context(|| format!("failed to resolve UDP bind host '{host_clean}:{port}'"))?
                .next()
                .with_context(|| format!("no socket address resolved for '{host_clean}:{port}'"))?
        };

        let mut multicast_group: Option<IpAddr> = None;
        let mut multicast_iface_v4 = Ipv4Addr::UNSPECIFIED;
        let mut multicast_iface_v6 = 0u32;
        let mut shred_version: Option<u16> = None;
        let mut recv_buf_kb = DEFAULT_SHRED_RECV_BUF_KB;

        for (k, v) in parsed.query_pairs() {
            let val = v.trim();
            if val.is_empty() {
                continue;
            }
            match k.as_ref() {
                "shred_version" => {
                    let parsed_ver = val
                        .parse::<u16>()
                        .with_context(|| format!("invalid shred_version '{val}'"))?;
                    shred_version = Some(parsed_ver);
                }
                "multicast" => {
                    let ip = val
                        .parse::<IpAddr>()
                        .with_context(|| format!("invalid multicast IP '{val}'"))?;
                    if !ip.is_multicast() {
                        bail!("multicast address '{ip}' is not a valid multicast IP");
                    }
                    multicast_group = Some(ip);
                }
                "iface" => {
                    if let Ok(v4) = val.parse::<Ipv4Addr>() {
                        multicast_iface_v4 = v4;
                    } else if let Ok(idx) = val.parse::<u32>() {
                        multicast_iface_v6 = idx;
                    } else {
                        bail!(
                            "invalid iface '{val}' (expected IPv4 address or IPv6 interface index)"
                        );
                    }
                }
                "recv_buf_kb" => {
                    let kb = val
                        .parse::<usize>()
                        .with_context(|| format!("invalid recv_buf_kb '{val}'"))?;
                    recv_buf_kb = kb.max(MIN_SHRED_RECV_BUF_KB);
                }
                other => {
                    bail!(
                        "unsupported UDP shred query parameter '{other}' (supported: shred_version, multicast, iface, recv_buf_kb)"
                    );
                }
            }
        }

        if let Some(group) = multicast_group
            && group.is_ipv4() != bind_addr.is_ipv4()
        {
            bail!("multicast group '{group}' address family does not match bind_addr '{bind_addr}'");
        }

        Ok(Self {
            bind_addr,
            multicast_group,
            multicast_iface_v4,
            multicast_iface_v6,
            shred_version,
            recv_buf_bytes: recv_buf_kb.saturating_mul(1024),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShredVariant {
    LegacyCode,
    LegacyData,
    MerkleCode {
        proof_size: u8,
        chained: bool,
        resigned: bool,
    },
    MerkleData {
        proof_size: u8,
        chained: bool,
        resigned: bool,
    },
}

impl ShredVariant {
    pub fn from_byte(v: u8) -> Option<Self> {
        match v {
            0x5a => Some(Self::LegacyCode),
            0xa5 => Some(Self::LegacyData),
            _ => {
                let proof_size = v & 0x0F;
                match v & 0xF0 {
                    0x40 => Some(Self::MerkleCode {
                        proof_size,
                        chained: false,
                        resigned: false,
                    }),
                    0x60 => Some(Self::MerkleCode {
                        proof_size,
                        chained: true,
                        resigned: false,
                    }),
                    0x70 => Some(Self::MerkleCode {
                        proof_size,
                        chained: true,
                        resigned: true,
                    }),
                    0x80 => Some(Self::MerkleData {
                        proof_size,
                        chained: false,
                        resigned: false,
                    }),
                    0x90 => Some(Self::MerkleData {
                        proof_size,
                        chained: true,
                        resigned: false,
                    }),
                    0xb0 => Some(Self::MerkleData {
                        proof_size,
                        chained: true,
                        resigned: true,
                    }),
                    _ => None,
                }
            }
        }
    }

    pub fn merkle_data_byte(proof_size: u8, chained: bool, resigned: bool) -> Option<u8> {
        if proof_size > 0x0F {
            return None;
        }
        let high = match (chained, resigned) {
            (false, false) => 0x80,
            (true, false) => 0x90,
            (true, true) => 0xb0,
            (false, true) => return None,
        };
        Some(high | proof_size)
    }

    pub fn merkle_code_byte(proof_size: u8, chained: bool, resigned: bool) -> Option<u8> {
        if proof_size > 0x0F {
            return None;
        }
        let high = match (chained, resigned) {
            (false, false) => 0x40,
            (true, false) => 0x60,
            (true, true) => 0x70,
            (false, true) => return None,
        };
        Some(high | proof_size)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MerkleParams {
    pub proof_size: u8,
    pub chained: bool,
    pub resigned: bool,
}

impl MerkleParams {
    pub const fn trailer_size(self) -> usize {
        (if self.chained { SIZE_OF_MERKLE_ROOT } else { 0 })
            + (self.proof_size as usize) * SIZE_OF_MERKLE_PROOF_ENTRY
            + (if self.resigned { SIZE_OF_SIGNATURE } else { 0 })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShredCommonHeader {
    pub variant: ShredVariant,
    pub slot: u64,
    pub index: u32,
    pub version: u16,
    pub fec_set_index: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedDataShred {
    pub common: ShredCommonHeader,
    pub parent_offset: u16,
    pub flags: u8,
    pub data_complete: bool,
    pub last_in_slot: bool,
    /// True when `size < end_of_body` on a Merkle data shred (SIMD-0504 early-decode boundary
    /// before trailing empty padding shreds in a 32:32 FEC block).
    pub is_partial_end: bool,
    /// Useful ledger bytes (`payload[88..size]`).
    pub data: Vec<u8>,
    /// Erasure-coded slice (`payload[64..end_of_body]`) for Merkle data shreds.
    pub merkle: Option<(MerkleParams, Vec<u8>)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedCodingShred {
    pub common: ShredCommonHeader,
    pub num_data_shreds: u16,
    pub num_coding_shreds: u16,
    pub position: u16,
    pub merkle: MerkleParams,
    /// Erasure-coded parity slice (`payload[89..end_of_body]`).
    pub erasure_shard: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParsedShred {
    Data(ParsedDataShred),
    Code(ParsedCodingShred),
}

/// Lightweight, zero-allocation header summary extracted from a raw UDP shred datagram.
///
/// Designed for hot-path UDP arrival benchmarking where every packet is timestamped on a
/// monotonic clock before any heap allocation or Reed-Solomon decoding occurs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShredHeaderInfo {
    pub slot: u64,
    pub index: u32,
    pub version: u16,
    pub fec_set_index: u32,
    pub is_code: bool,
    pub data_complete: bool,
    pub last_in_slot: bool,
}

/// Zero-allocation header parser with the exact same validity checks as [`parse_shred_packet`].
///
/// Returns `None` for non-shred UDP packets (e.g. Jito `TraceShred` beacons, legacy coding
/// shreds, or truncated/malformed datagrams).
pub fn parse_shred_header(packet: &[u8]) -> Option<ShredHeaderInfo> {
    if packet.len() < SIZE_OF_DATA_SHRED_HEADERS {
        return None;
    }

    let variant = ShredVariant::from_byte(packet[64])?;
    let slot = u64::from_le_bytes(packet[65..73].try_into().ok()?);
    let index = u32::from_le_bytes(packet[73..77].try_into().ok()?);
    let version = u16::from_le_bytes(packet[77..79].try_into().ok()?);
    let fec_set_index = u32::from_le_bytes(packet[79..83].try_into().ok()?);

    match variant {
        ShredVariant::MerkleData {
            proof_size,
            chained,
            resigned,
        } => {
            if packet.len() < SIZE_OF_MERKLE_DATA_PAYLOAD {
                return None;
            }
            if index < fec_set_index || (index as usize) >= MAX_DATA_SHREDS_PER_SLOT {
                return None;
            }
            if ((index - fec_set_index) as usize) >= MAX_SHREDS_PER_FEC_SET {
                return None;
            }
            let merkle = MerkleParams {
                proof_size,
                chained,
                resigned,
            };
            let end_of_body = SIZE_OF_MERKLE_DATA_PAYLOAD.checked_sub(merkle.trailer_size())?;
            if end_of_body < SIZE_OF_DATA_SHRED_HEADERS {
                return None;
            }
            let flags = packet[85];
            let size = u16::from_le_bytes(packet[86..88].try_into().ok()?) as usize;
            if size < SIZE_OF_DATA_SHRED_HEADERS || size > end_of_body {
                return None;
            }
            Some(ShredHeaderInfo {
                slot,
                index,
                version,
                fec_set_index,
                is_code: false,
                data_complete: (flags & DATA_COMPLETE_SHRED_FLAG) != 0,
                last_in_slot: (flags & LAST_SHRED_IN_SLOT_FLAG) == LAST_SHRED_IN_SLOT_FLAG,
            })
        }
        ShredVariant::LegacyData => {
            if index < fec_set_index || (index as usize) >= MAX_DATA_SHREDS_PER_SLOT {
                return None;
            }
            let max_len = packet.len().min(SIZE_OF_MERKLE_CODE_PAYLOAD);
            let flags = packet[85];
            let size = u16::from_le_bytes(packet[86..88].try_into().ok()?) as usize;
            if size < SIZE_OF_DATA_SHRED_HEADERS || size > max_len {
                return None;
            }
            Some(ShredHeaderInfo {
                slot,
                index,
                version,
                fec_set_index,
                is_code: false,
                data_complete: (flags & DATA_COMPLETE_SHRED_FLAG) != 0,
                last_in_slot: (flags & LAST_SHRED_IN_SLOT_FLAG) == LAST_SHRED_IN_SLOT_FLAG,
            })
        }
        ShredVariant::MerkleCode {
            proof_size,
            chained,
            resigned,
        } => {
            if packet.len() < SIZE_OF_MERKLE_CODE_PAYLOAD {
                return None;
            }
            let merkle = MerkleParams {
                proof_size,
                chained,
                resigned,
            };
            let end_of_body = SIZE_OF_MERKLE_CODE_PAYLOAD.checked_sub(merkle.trailer_size())?;
            if end_of_body < SIZE_OF_CODE_SHRED_HEADERS {
                return None;
            }
            let num_data_shreds = u16::from_le_bytes(packet[83..85].try_into().ok()?);
            let num_coding_shreds = u16::from_le_bytes(packet[85..87].try_into().ok()?);
            let position = u16::from_le_bytes(packet[87..89].try_into().ok()?);
            if num_data_shreds == 0
                || num_coding_shreds == 0
                || position >= num_coding_shreds
                || usize::from(num_data_shreds) + usize::from(num_coding_shreds)
                    > MAX_SHREDS_PER_FEC_SET
            {
                return None;
            }
            Some(ShredHeaderInfo {
                slot,
                index,
                version,
                fec_set_index,
                is_code: true,
                data_complete: false,
                last_in_slot: false,
            })
        }
        ShredVariant::LegacyCode => None,
    }
}

/// Parse a single raw UDP datagram into a Solana data or coding shred.
///
/// Handles both standard MTU shreds (1203B Merkle data / 1228B Merkle code) and packets carrying
/// trailing zero-padding or a 4-byte repair nonce. Returns `None` for non-shred UDP packets
/// (e.g. Jito `TraceShred` beacons or malformed datagrams).
pub fn parse_shred_packet(packet: &[u8]) -> Option<ParsedShred> {
    if packet.len() < SIZE_OF_DATA_SHRED_HEADERS {
        return None;
    }

    let variant = ShredVariant::from_byte(packet[64])?;
    let slot = u64::from_le_bytes(packet[65..73].try_into().ok()?);
    let index = u32::from_le_bytes(packet[73..77].try_into().ok()?);
    let version = u16::from_le_bytes(packet[77..79].try_into().ok()?);
    let fec_set_index = u32::from_le_bytes(packet[79..83].try_into().ok()?);

    let common = ShredCommonHeader {
        variant,
        slot,
        index,
        version,
        fec_set_index,
    };

    match variant {
        ShredVariant::MerkleData {
            proof_size,
            chained,
            resigned,
        } => {
            if packet.len() < SIZE_OF_MERKLE_DATA_PAYLOAD {
                return None;
            }
            if index < fec_set_index || (index as usize) >= MAX_DATA_SHREDS_PER_SLOT {
                return None;
            }
            let pos = (index - fec_set_index) as usize;
            if pos >= MAX_SHREDS_PER_FEC_SET {
                return None;
            }

            let payload = &packet[..SIZE_OF_MERKLE_DATA_PAYLOAD];
            let merkle = MerkleParams {
                proof_size,
                chained,
                resigned,
            };
            let end_of_body = SIZE_OF_MERKLE_DATA_PAYLOAD.checked_sub(merkle.trailer_size())?;
            if end_of_body < SIZE_OF_DATA_SHRED_HEADERS {
                return None;
            }

            let parent_offset = u16::from_le_bytes(payload[83..85].try_into().ok()?);
            let flags = payload[85];
            let size = u16::from_le_bytes(payload[86..88].try_into().ok()?) as usize;
            if size < SIZE_OF_DATA_SHRED_HEADERS || size > end_of_body {
                return None;
            }

            Some(ParsedShred::Data(ParsedDataShred {
                common,
                parent_offset,
                flags,
                data_complete: (flags & DATA_COMPLETE_SHRED_FLAG) != 0,
                last_in_slot: (flags & LAST_SHRED_IN_SLOT_FLAG) == LAST_SHRED_IN_SLOT_FLAG,
                is_partial_end: size < end_of_body,
                data: payload[SIZE_OF_DATA_SHRED_HEADERS..size].to_vec(),
                merkle: Some((merkle, payload[SIZE_OF_SIGNATURE..end_of_body].to_vec())),
            }))
        }
        ShredVariant::LegacyData => {
            if index < fec_set_index || (index as usize) >= MAX_DATA_SHREDS_PER_SLOT {
                return None;
            }
            let max_len = packet.len().min(SIZE_OF_MERKLE_CODE_PAYLOAD);
            let parent_offset = u16::from_le_bytes(packet[83..85].try_into().ok()?);
            let flags = packet[85];
            let size = u16::from_le_bytes(packet[86..88].try_into().ok()?) as usize;
            if size < SIZE_OF_DATA_SHRED_HEADERS || size > max_len {
                return None;
            }

            Some(ParsedShred::Data(ParsedDataShred {
                common,
                parent_offset,
                flags,
                data_complete: (flags & DATA_COMPLETE_SHRED_FLAG) != 0,
                last_in_slot: (flags & LAST_SHRED_IN_SLOT_FLAG) == LAST_SHRED_IN_SLOT_FLAG,
                is_partial_end: false,
                data: packet[SIZE_OF_DATA_SHRED_HEADERS..size].to_vec(),
                merkle: None,
            }))
        }
        ShredVariant::MerkleCode {
            proof_size,
            chained,
            resigned,
        } => {
            if packet.len() < SIZE_OF_MERKLE_CODE_PAYLOAD {
                return None;
            }
            let payload = &packet[..SIZE_OF_MERKLE_CODE_PAYLOAD];
            let merkle = MerkleParams {
                proof_size,
                chained,
                resigned,
            };
            let end_of_body = SIZE_OF_MERKLE_CODE_PAYLOAD.checked_sub(merkle.trailer_size())?;
            if end_of_body < SIZE_OF_CODE_SHRED_HEADERS {
                return None;
            }

            let num_data_shreds = u16::from_le_bytes(payload[83..85].try_into().ok()?);
            let num_coding_shreds = u16::from_le_bytes(payload[85..87].try_into().ok()?);
            let position = u16::from_le_bytes(payload[87..89].try_into().ok()?);

            if num_data_shreds == 0
                || num_coding_shreds == 0
                || position >= num_coding_shreds
                || usize::from(num_data_shreds) + usize::from(num_coding_shreds)
                    > MAX_SHREDS_PER_FEC_SET
            {
                return None;
            }

            Some(ParsedShred::Code(ParsedCodingShred {
                common,
                num_data_shreds,
                num_coding_shreds,
                position,
                merkle,
                erasure_shard: payload[SIZE_OF_CODE_SHRED_HEADERS..end_of_body].to_vec(),
            }))
        }
        ShredVariant::LegacyCode => None,
    }
}

/// Decoded Solana entry batch extracted from a contiguous `DATA_COMPLETE` data-shred segment.
#[derive(Debug, Clone)]
pub struct DeshreddedBatch {
    pub slot: u64,
    pub start_shred_index: u32,
    pub end_shred_index: u32,
    pub payload: Vec<u8>,
}

/// Cumulative runtime counters for UDP shred ingestion and recovery diagnostics.
#[derive(Debug, Clone, Default)]
pub struct ShredRuntimeStats {
    pub packets_received: u64,
    pub invalid_packets: u64,
    pub filtered_version_packets: u64,
    pub data_shreds_received: u64,
    pub coding_shreds_received: u64,
    pub fec_recovered_data_shreds: u64,
    pub fec_recovery_errors: u64,
    pub deshredded_batches: u64,
    pub decoded_entries: u64,
    pub decoded_transactions: u64,
    pub bincode_errors: u64,
    pub pump_events_emitted: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DataSlotStatus {
    NotComplete,
    Complete,
}

struct StoredDataShred {
    status: DataSlotStatus,
    is_partial_end: bool,
    data: Option<Vec<u8>>,
}

#[derive(Default)]
struct FecSetBuffer {
    version: Option<u16>,
    merkle: Option<MerkleParams>,
    shard_len: Option<usize>,
    num_data_shreds: u16,
    num_coding_shreds: u16,
    data_shards: HashMap<usize, Vec<u8>>,
    coding_shards: HashMap<usize, Vec<u8>>,
}

#[derive(Default)]
struct SlotTracker {
    data_shreds: HashMap<u32, StoredDataShred>,
    already_deshredded: HashSet<u32>,
    already_recovered_fec_sets: HashSet<u32>,
    fec_sets: HashMap<u32, FecSetBuffer>,
}

/// Stateful per-slot UDP shred reassembler with Reed-Solomon GF(2^8) FEC recovery.
pub struct ShredReassembler {
    shred_version_filter: Option<u16>,
    highest_slot_seen: u64,
    slots: HashMap<u64, SlotTracker>,
    rs_cache: HashMap<(usize, usize), ReedSolomon>,
    pub stats: ShredRuntimeStats,
}

impl ShredReassembler {
    pub fn new(shred_version_filter: Option<u16>) -> Self {
        Self {
            shred_version_filter,
            highest_slot_seen: 0,
            slots: HashMap::new(),
            rs_cache: HashMap::new(),
            stats: ShredRuntimeStats::default(),
        }
    }

    /// Ingest a single raw UDP datagram, returning any newly completed & deshredded entry payloads.
    pub fn ingest_packet(&mut self, packet: &[u8]) -> Vec<DeshreddedBatch> {
        self.stats.packets_received += 1;
        let Some(shred) = parse_shred_packet(packet) else {
            self.stats.invalid_packets += 1;
            return Vec::new();
        };

        let common = match &shred {
            ParsedShred::Data(d) => d.common,
            ParsedShred::Code(c) => c.common,
        };

        if let Some(expected) = self.shred_version_filter
            && common.version != expected
        {
            self.stats.filtered_version_packets += 1;
            return Vec::new();
        }

        if common.slot < self.highest_slot_seen.saturating_sub(SLOT_LOOKBACK) {
            return Vec::new();
        }
        if common.slot > self.highest_slot_seen {
            self.highest_slot_seen = common.slot;
            self.evict_old_slots();
        }

        let slot = common.slot;
        let fec_set_index = common.fec_set_index;
        let mut touched_indices: Vec<u32> = Vec::new();
        let mut can_try_fec = false;

        {
            let slot_state = self.slots.entry(slot).or_default();

            match shred {
                ParsedShred::Data(data_shred) => {
                    self.stats.data_shreds_received += 1;
                    let idx = data_shred.common.index;
                    if slot_state.already_deshredded.contains(&idx)
                        || slot_state.data_shreds.contains_key(&idx)
                    {
                        return Vec::new();
                    }

                    let status = if data_shred.data_complete || data_shred.last_in_slot {
                        DataSlotStatus::Complete
                    } else {
                        DataSlotStatus::NotComplete
                    };
                    slot_state.data_shreds.insert(
                        idx,
                        StoredDataShred {
                            status,
                            is_partial_end: data_shred.is_partial_end,
                            data: Some(data_shred.data),
                        },
                    );
                    touched_indices.push(idx);

                    if !slot_state.already_recovered_fec_sets.contains(&fec_set_index)
                        && let Some((merkle, shard)) = data_shred.merkle
                    {
                        let pos = (idx - fec_set_index) as usize;
                        let fec = slot_state.fec_sets.entry(fec_set_index).or_default();
                        if matches_fec_metadata(fec, common.version, merkle, shard.len()) {
                            fec.data_shards.entry(pos).or_insert(shard);
                            can_try_fec = fec.num_data_shreds > 0;
                        }
                    }
                }
                ParsedShred::Code(code_shred) => {
                    self.stats.coding_shreds_received += 1;
                    if slot_state.already_recovered_fec_sets.contains(&fec_set_index) {
                        return Vec::new();
                    }
                    let fec = slot_state.fec_sets.entry(fec_set_index).or_default();
                    if !matches_fec_metadata(
                        fec,
                        common.version,
                        code_shred.merkle,
                        code_shred.erasure_shard.len(),
                    ) {
                        return Vec::new();
                    }
                    if fec.num_data_shreds == 0 {
                        fec.num_data_shreds = code_shred.num_data_shreds;
                        fec.num_coding_shreds = code_shred.num_coding_shreds;
                    } else if fec.num_data_shreds != code_shred.num_data_shreds
                        || fec.num_coding_shreds != code_shred.num_coding_shreds
                    {
                        return Vec::new();
                    }
                    fec.coding_shards
                        .entry(usize::from(code_shred.position))
                        .or_insert(code_shred.erasure_shard);
                    can_try_fec = true;
                }
            }
        }

        if can_try_fec {
            let recovered = self.try_recover_fec_set(slot, fec_set_index);
            touched_indices.extend(recovered);
        }

        if touched_indices.is_empty() {
            return Vec::new();
        }
        touched_indices.sort_unstable();
        touched_indices.dedup();

        self.try_deshred_segments(slot, &touched_indices)
    }

    fn try_recover_fec_set(&mut self, slot: u64, fec_set_index: u32) -> Vec<u32> {
        let Some(slot_state) = self.slots.get_mut(&slot) else {
            return Vec::new();
        };
        if slot_state.already_recovered_fec_sets.contains(&fec_set_index) {
            return Vec::new();
        }

        let Some(fec) = slot_state.fec_sets.get(&fec_set_index) else {
            return Vec::new();
        };

        let num_data = usize::from(fec.num_data_shreds);
        let num_coding = usize::from(fec.num_coding_shreds);
        if num_data == 0 || num_coding == 0 {
            return Vec::new();
        }

        // All data shreds already arrived directly; release FEC buffer memory.
        if fec.data_shards.len() >= num_data {
            slot_state.already_recovered_fec_sets.insert(fec_set_index);
            slot_state.fec_sets.remove(&fec_set_index);
            return Vec::new();
        }

        // Need at least `num_data` total (data + coding) shards for Reed-Solomon reconstruction.
        if fec.data_shards.len() + fec.coding_shards.len() < num_data {
            return Vec::new();
        }

        let (Some(expected_version), Some(merkle), Some(shard_len)) =
            (fec.version, fec.merkle, fec.shard_len)
        else {
            return Vec::new();
        };
        let Some(expected_data_variant) =
            ShredVariant::merkle_data_byte(merkle.proof_size, merkle.chained, merkle.resigned)
        else {
            return Vec::new();
        };

        let mut shards: Vec<Option<Vec<u8>>> = vec![None; num_data + num_coding];
        for (&pos, bytes) in &fec.data_shards {
            if pos < num_data && bytes.len() == shard_len {
                shards[pos] = Some(bytes.clone());
            }
        }
        for (&pos, bytes) in &fec.coding_shards {
            if pos < num_coding && bytes.len() == shard_len {
                shards[num_data + pos] = Some(bytes.clone());
            }
        }

        let present_count = shards.iter().filter(|s| s.is_some()).count();
        if present_count < num_data {
            return Vec::new();
        }

        let rs = match self.rs_cache.entry((num_data, num_coding)) {
            std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
            std::collections::hash_map::Entry::Vacant(v) => {
                let Ok(codec) = ReedSolomon::new(num_data, num_coding) else {
                    self.stats.fec_recovery_errors += 1;
                    return Vec::new();
                };
                v.insert(codec)
            }
        };

        if rs.reconstruct_data(&mut shards).is_err() {
            self.stats.fec_recovery_errors += 1;
            return Vec::new();
        }

        // Validate every reconstructed data shard's embedded headers before committing any of them.
        let mut recovered_records: Vec<(u32, StoredDataShred)> = Vec::new();
        let max_valid_size = SIZE_OF_SIGNATURE + shard_len;
        let Some(slot_state) = self.slots.get_mut(&slot) else {
            return Vec::new();
        };
        let Some(fec_ref) = slot_state.fec_sets.get(&fec_set_index) else {
            return Vec::new();
        };

        for (pos, shard_opt) in shards.iter().take(num_data).enumerate() {
            if fec_ref.data_shards.contains_key(&pos) {
                continue;
            }
            let Some(shard) = shard_opt.as_deref() else {
                self.stats.fec_recovery_errors += 1;
                return Vec::new();
            };
            if shard.len() < SIZE_OF_COMMON_HEADER + SIZE_OF_DATA_HEADER {
                self.stats.fec_recovery_errors += 1;
                return Vec::new();
            }

            let rec_variant = shard[0];
            let rec_slot = u64::from_le_bytes(shard[1..9].try_into().unwrap());
            let rec_index = u32::from_le_bytes(shard[9..13].try_into().unwrap());
            let rec_version = u16::from_le_bytes(shard[13..15].try_into().unwrap());
            let rec_fec_set_index = u32::from_le_bytes(shard[15..19].try_into().unwrap());
            let rec_flags = shard[21];
            let rec_size = u16::from_le_bytes(shard[22..24].try_into().unwrap()) as usize;

            let expected_index = fec_set_index.saturating_add(pos as u32);
            if rec_variant != expected_data_variant
                || rec_slot != slot
                || rec_index != expected_index
                || rec_version != expected_version
                || rec_fec_set_index != fec_set_index
                || rec_size < SIZE_OF_DATA_SHRED_HEADERS
                || rec_size > max_valid_size
                || (rec_index as usize) >= MAX_DATA_SHREDS_PER_SLOT
            {
                self.stats.fec_recovery_errors += 1;
                return Vec::new();
            }

            let data_end_in_shard = rec_size - SIZE_OF_SIGNATURE;
            let data = shard[SIZE_OF_COMMON_HEADER + SIZE_OF_DATA_HEADER..data_end_in_shard].to_vec();
            let status = if (rec_flags & DATA_COMPLETE_SHRED_FLAG) != 0 {
                DataSlotStatus::Complete
            } else {
                DataSlotStatus::NotComplete
            };
            recovered_records.push((
                rec_index,
                StoredDataShred {
                    status,
                    is_partial_end: rec_size < max_valid_size,
                    data: Some(data),
                },
            ));
        }

        let mut newly_added = Vec::with_capacity(recovered_records.len());
        for (idx, rec) in recovered_records {
            if !slot_state.already_deshredded.contains(&idx)
                && !slot_state.data_shreds.contains_key(&idx)
            {
                slot_state.data_shreds.insert(idx, rec);
                newly_added.push(idx);
            }
        }

        self.stats.fec_recovered_data_shreds += newly_added.len() as u64;
        slot_state.already_recovered_fec_sets.insert(fec_set_index);
        slot_state.fec_sets.remove(&fec_set_index);
        newly_added
    }

    fn try_deshred_segments(&mut self, slot: u64, touched_indices: &[u32]) -> Vec<DeshreddedBatch> {
        let mut batches = Vec::new();
        let Some(slot_state) = self.slots.get_mut(&slot) else {
            return batches;
        };

        for &idx in touched_indices {
            if slot_state.already_deshredded.contains(&idx) {
                continue;
            }
            let Some((start, end, unknown_start, speculative_partial)) =
                find_complete_segment(slot_state, idx)
            else {
                continue;
            };

            let mut total_len = 0usize;
            let mut missing_payload = false;
            for i in start..=end {
                match slot_state.data_shreds.get(&i).and_then(|s| s.data.as_ref()) {
                    Some(bytes) => total_len += bytes.len(),
                    None => {
                        missing_payload = true;
                        break;
                    }
                }
            }
            if missing_payload {
                continue;
            }
            // Empty trailing padding shreds in a 32:32 FEC block must wait for the real
            // DATA_COMPLETE_SHRED flag so they don't prematurely finalize before earlier shreds.
            if speculative_partial && total_len == 0 {
                continue;
            }

            let mut payload = Vec::with_capacity(total_len);
            for i in start..=end {
                if let Some(bytes) = slot_state.data_shreds.get(&i).and_then(|s| s.data.as_ref()) {
                    payload.extend_from_slice(bytes);
                }
            }

            // Validate bincode entry structure before marking shreds deshredded so out-of-order
            // packets (when `unknown_start` or `speculative_partial` is true) can retry once
            // missing shreds arrive.
            if decode_entries_bincode(&payload).is_err() {
                if !unknown_start && !speculative_partial {
                    self.stats.bincode_errors += 1;
                }
                continue;
            }

            for i in start..=end {
                slot_state.already_deshredded.insert(i);
                if let Some(rec) = slot_state.data_shreds.get_mut(&i) {
                    rec.data = None;
                }
            }
            if speculative_partial
                && let Some(end_rec) = slot_state.data_shreds.get_mut(&end)
            {
                end_rec.status = DataSlotStatus::Complete;
            }

            self.stats.deshredded_batches += 1;
            batches.push(DeshreddedBatch {
                slot,
                start_shred_index: start,
                end_shred_index: end,
                payload,
            });
        }

        batches
    }

    fn evict_old_slots(&mut self) {
        let min_slot = self.highest_slot_seen.saturating_sub(SLOT_LOOKBACK);
        self.slots.retain(|&slot, _| slot >= min_slot);

        while self.slots.len() > MAX_TRACKED_SLOTS {
            let Some(&oldest) = self.slots.keys().min() else {
                break;
            };
            self.slots.remove(&oldest);
        }
    }
}

fn matches_fec_metadata(
    fec: &mut FecSetBuffer,
    version: u16,
    merkle: MerkleParams,
    shard_len: usize,
) -> bool {
    if let Some(v) = fec.version {
        if v != version {
            return false;
        }
    } else {
        fec.version = Some(version);
    }

    if let Some(m) = fec.merkle {
        if m != merkle {
            return false;
        }
    } else {
        fec.merkle = Some(merkle);
    }

    if let Some(len) = fec.shard_len {
        if len != shard_len {
            return false;
        }
    } else {
        fec.shard_len = Some(shard_len);
    }

    true
}

/// Find the inclusive `[start, end]` range of a complete data-shred segment containing `index`:
/// - `end` is the first `DataSlotStatus::Complete` (or SIMD-0504 partial-end shred) at or after
///   `index` with no gaps.
/// - `start` is immediately after the previous `DataSlotStatus::Complete` (or 0), allowing an
///   `unknown_start = true` best-effort boundary if an earlier FEC set was dropped.
fn find_complete_segment(slot_state: &SlotTracker, index: u32) -> Option<(u32, u32, bool, bool)> {
    let mut end = index;
    let speculative_partial;
    loop {
        if slot_state.already_deshredded.contains(&end) {
            return None;
        }
        let rec = slot_state.data_shreds.get(&end)?;
        match rec.status {
            DataSlotStatus::Complete => {
                speculative_partial = false;
                break;
            }
            DataSlotStatus::NotComplete if rec.is_partial_end => {
                speculative_partial = true;
                break;
            }
            DataSlotStatus::NotComplete => {
                end = end.checked_add(1)?;
                if (end as usize) >= MAX_DATA_SHREDS_PER_SLOT {
                    return None;
                }
            }
        }
    }

    if end == 0 || index == 0 {
        return Some((0, end, false, speculative_partial));
    }

    let mut start = index;
    while start > 0 {
        let prev = start - 1;
        match slot_state.data_shreds.get(&prev) {
            Some(rec) => match rec.status {
                DataSlotStatus::Complete => return Some((start, end, false, speculative_partial)),
                DataSlotStatus::NotComplete => {
                    if slot_state.already_deshredded.contains(&prev) {
                        return None;
                    }
                    start = prev;
                }
            },
            None => {
                // Previous shred missing: either out-of-order arrival or dropped prior FEC set.
                // Caller verifies full bincode deserialization before marking shreds deshredded.
                return Some((start, end, true, speculative_partial));
            }
        }
    }

    Some((0, end, false, speculative_partial))
}

/// Decoded Solana transaction extracted from a deshredded `Entry` (borrowed instruction slices).
#[derive(Debug, Clone)]
pub struct DecodedRawTransaction<'a> {
    pub signature: &'a [u8],
    pub static_account_keys: Vec<[u8; 32]>,
    pub instructions: Vec<RawCompiledInstruction<'a>>,
}

/// Decoded Solana PoH entry containing 0..N transactions.
#[derive(Debug, Clone)]
pub struct DecodedRawEntry<'a> {
    pub num_hashes: u64,
    pub hash: [u8; 32],
    pub transactions: Vec<DecodedRawTransaction<'a>>,
}

/// Deserialize a bincode-encoded `Vec<solana_entry::entry::Entry>` into borrowed transaction views.
///
/// Supports Legacy, Versioned v0 (with Address Lookup Tables), and Versioned v1 (SIMD-0385)
/// transactions without pulling in `solana-sdk` or `solana-ledger`.
pub fn decode_entries_bincode(payload: &[u8]) -> Result<Vec<DecodedRawEntry<'_>>> {
    if payload.is_empty() {
        return Ok(Vec::new());
    }

    let mut cur = ByteCursor::new(payload);
    let num_entries_u64 = cur.read_u64_le()?;
    let num_entries = usize::try_from(num_entries_u64).context("entry count overflow")?;
    if num_entries > MAX_ENTRIES_PER_BATCH {
        bail!("entry count {num_entries} exceeds safety limit");
    }

    let mut entries = Vec::with_capacity(num_entries.min(128));
    for _ in 0..num_entries {
        let num_hashes = cur.read_u64_le()?;
        let hash = cur.read_array::<32>()?;
        let num_txs_u64 = cur.read_u64_le()?;
        let num_txs = usize::try_from(num_txs_u64).context("transaction count overflow")?;
        if num_txs > MAX_TXS_PER_ENTRY {
            bail!("transaction count {num_txs} exceeds safety limit");
        }

        let mut transactions = Vec::with_capacity(num_txs.min(64));
        for _ in 0..num_txs {
            transactions.push(decode_versioned_transaction(&mut cur)?);
        }

        entries.push(DecodedRawEntry {
            num_hashes,
            hash,
            transactions,
        });
    }

    // Reject trailing non-zero garbage so speculative `unknown_start` slices cannot false-match.
    if cur.remaining().iter().any(|&b| b != 0) {
        bail!("unexpected non-zero trailing bytes after Vec<Entry>");
    }

    Ok(entries)
}

fn decode_versioned_transaction<'a>(cur: &mut ByteCursor<'a>) -> Result<DecodedRawTransaction<'a>> {
    let sig_count = usize::from(cur.read_compact_u16()?);
    let sig_bytes = cur.take_slice(sig_count.checked_mul(SIZE_OF_SIGNATURE).context("sig len overflow")?)?;
    let signature = if sig_count > 0 {
        &sig_bytes[..SIZE_OF_SIGNATURE]
    } else {
        &[]
    };

    let first_byte = cur.peek_u8()?;
    if first_byte & 0x80 == 0 {
        // Legacy message
        decode_legacy_or_v0_message(cur, signature, false)
    } else {
        let version = first_byte & 0x7F;
        cur.read_u8()?; // consume version prefix byte
        match version {
            0 => decode_legacy_or_v0_message(cur, signature, true),
            1 => decode_v1_message(cur, signature),
            other => bail!("unsupported Solana transaction message version {other}"),
        }
    }
}

fn decode_legacy_or_v0_message<'a>(
    cur: &mut ByteCursor<'a>,
    signature: &'a [u8],
    has_alt_lookups: bool,
) -> Result<DecodedRawTransaction<'a>> {
    // MessageHeader (3 bytes: num_required_signatures, num_readonly_signed, num_readonly_unsigned)
    let _header = cur.take_slice(3)?;

    let key_count = usize::from(cur.read_compact_u16()?);
    let keys_bytes = cur.take_slice(key_count.checked_mul(32).context("key len overflow")?)?;
    let static_account_keys: Vec<[u8; 32]> = keys_bytes.as_chunks::<32>().0.to_vec();

    // recent_blockhash (32 bytes)
    let _blockhash = cur.take_slice(32)?;

    let ix_count = usize::from(cur.read_compact_u16()?);
    let mut instructions = Vec::with_capacity(ix_count);
    for _ in 0..ix_count {
        let program_id_index = cur.read_u8()?;
        let acc_len = usize::from(cur.read_compact_u16()?);
        let accounts = cur.take_slice(acc_len)?;
        let data_len = usize::from(cur.read_compact_u16()?);
        let data = cur.take_slice(data_len)?;
        instructions.push(RawCompiledInstruction {
            program_id_index,
            accounts,
            data,
        });
    }

    if has_alt_lookups {
        let lookup_count = usize::from(cur.read_compact_u16()?);
        for _ in 0..lookup_count {
            let _table_key = cur.take_slice(32)?;
            let writable_len = usize::from(cur.read_compact_u16()?);
            let _writable = cur.take_slice(writable_len)?;
            let readonly_len = usize::from(cur.read_compact_u16()?);
            let _readonly = cur.take_slice(readonly_len)?;
        }
    }

    Ok(DecodedRawTransaction {
        signature,
        static_account_keys,
        instructions,
    })
}

fn decode_v1_message<'a>(
    cur: &mut ByteCursor<'a>,
    signature: &'a [u8],
) -> Result<DecodedRawTransaction<'a>> {
    // Fixed header: MessageHeader (3) + TransactionConfigMask (4) + Hash (32) + num_ix (1) + num_addr (1)
    let _header = cur.take_slice(3)?;
    let config_mask = u32::from_le_bytes(cur.read_array::<4>()?);
    let _lifetime = cur.take_slice(32)?;
    let num_instructions = usize::from(cur.read_u8()?);
    let num_addresses = usize::from(cur.read_u8()?);

    if (config_mask & !V1_CFG_KNOWN_BITS) != 0 {
        bail!("invalid V1 transaction config mask 0x{config_mask:08x}");
    }
    let prio_bits = config_mask & V1_CFG_PRIORITY_FEE_MASK;
    if prio_bits == 0b01 || prio_bits == 0b10 {
        bail!("invalid V1 priority fee bit pair in config mask 0x{config_mask:08x}");
    }

    let keys_bytes = cur.take_slice(num_addresses * 32)?;
    let static_account_keys: Vec<[u8; 32]> = keys_bytes.as_chunks::<32>().0.to_vec();

    if prio_bits == V1_CFG_PRIORITY_FEE_MASK {
        let _ = cur.take_slice(8)?;
    }
    if (config_mask & V1_CFG_COMPUTE_UNIT_LIMIT) != 0 {
        let _ = cur.take_slice(4)?;
    }
    if (config_mask & V1_CFG_LOADED_ACCOUNTS_DATA_SIZE_LIMIT) != 0 {
        let _ = cur.take_slice(4)?;
    }
    if (config_mask & V1_CFG_HEAP_SIZE) != 0 {
        let _ = cur.take_slice(4)?;
    }

    let ix_headers_bytes = cur.take_slice(num_instructions * 4)?;
    let mut instructions = Vec::with_capacity(num_instructions);
    for hdr in ix_headers_bytes.as_chunks::<4>().0 {
        let program_id_index = hdr[0];
        let num_accounts = usize::from(hdr[1]);
        let data_len = usize::from(u16::from_le_bytes([hdr[2], hdr[3]]));
        let accounts = cur.take_slice(num_accounts)?;
        let data = cur.take_slice(data_len)?;
        instructions.push(RawCompiledInstruction {
            program_id_index,
            accounts,
            data,
        });
    }

    Ok(DecodedRawTransaction {
        signature,
        static_account_keys,
        instructions,
    })
}

struct ByteCursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> ByteCursor<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn remaining(&self) -> &'a [u8] {
        &self.buf[self.pos..]
    }

    fn peek_u8(&self) -> Result<u8> {
        self.buf
            .get(self.pos)
            .copied()
            .context("unexpected EOF while peeking byte")
    }

    fn read_u8(&mut self) -> Result<u8> {
        let b = self.peek_u8()?;
        self.pos += 1;
        Ok(b)
    }

    fn take_slice(&mut self, len: usize) -> Result<&'a [u8]> {
        let end = self
            .pos
            .checked_add(len)
            .context("slice length overflow in bincode stream")?;
        if end > self.buf.len() {
            bail!(
                "unexpected EOF: needed {} bytes at offset {}, len={}",
                len,
                self.pos,
                self.buf.len()
            );
        }
        let slice = &self.buf[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn read_array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let slice = self.take_slice(N)?;
        let mut out = [0u8; N];
        out.copy_from_slice(slice);
        Ok(out)
    }

    fn read_u64_le(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.read_array::<8>()?))
    }

    /// Decode Solana's canonical `compact-u16` (`short_vec`) integer encoding.
    fn read_compact_u16(&mut self) -> Result<u16> {
        let b0 = self.read_u8()?;
        let mut val = u16::from(b0 & 0x7F);
        if (b0 & 0x80) == 0 {
            return Ok(val);
        }

        let b1 = self.read_u8()?;
        if b1 == 0 {
            bail!("non-canonical compact-u16 (zero 2nd byte)");
        }
        val |= u16::from(b1 & 0x7F) << 7;
        if (b1 & 0x80) == 0 {
            return Ok(val);
        }

        let b2 = self.read_u8()?;
        if b2 == 0 || b2 > 3 {
            bail!("invalid compact-u16 3rd byte 0x{b2:02x}");
        }
        val |= u16::from(b2) << 14;
        Ok(val)
    }
}

/// Bind a tuned standard library UDP socket (SO_REUSEADDR, enlarged SO_RCVBUF, optional multicast).
///
/// Set `nonblocking = false` when using a dedicated blocking OS thread (`std::thread`) for
/// sub-microsecond arrival timestamping, or `nonblocking = true` for Tokio async sockets.
pub fn bind_shred_std_udp_socket(
    cfg: &ShredUdpBindConfig,
    nonblocking: bool,
) -> Result<(std::net::UdpSocket, usize)> {
    let domain = if cfg.bind_addr.is_ipv4() {
        Domain::IPV4
    } else {
        Domain::IPV6
    };
    let sock = Socket::new(domain, Type::DGRAM, Some(Protocol::UDP))
        .context("failed to create UDP shred socket")?;
    let _ = sock.set_reuse_address(true);
    if let Err(err) = sock.set_recv_buffer_size(cfg.recv_buf_bytes) {
        warn!(
            requested_bytes = cfg.recv_buf_bytes,
            error = %err,
            "failed to enlarge UDP SO_RCVBUF; continuing with OS default"
        );
    }
    let actual_buf = sock.recv_buffer_size().unwrap_or(0);
    sock.set_nonblocking(nonblocking)
        .context("failed to configure UDP shred socket nonblocking mode")?;
    sock.bind(&cfg.bind_addr.into())
        .with_context(|| format!("failed to bind UDP shred socket on {}", cfg.bind_addr))?;

    if let Some(group) = cfg.multicast_group {
        match group {
            IpAddr::V4(v4) => {
                sock.join_multicast_v4(&v4, &cfg.multicast_iface_v4)
                    .with_context(|| {
                        format!(
                            "failed to join IPv4 multicast group {v4} on iface {}",
                            cfg.multicast_iface_v4
                        )
                    })?;
            }
            IpAddr::V6(v6) => {
                sock.join_multicast_v6(&v6, cfg.multicast_iface_v6)
                    .with_context(|| {
                        format!(
                            "failed to join IPv6 multicast group {v6} on iface {}",
                            cfg.multicast_iface_v6
                        )
                    })?;
            }
        }
    }

    let std_udp: std::net::UdpSocket = sock.into();
    Ok((std_udp, actual_buf))
}

/// Bind a tuned non-blocking Tokio UDP socket (SO_REUSEADDR, enlarged SO_RCVBUF, optional multicast).
pub fn bind_shred_udp_socket(cfg: &ShredUdpBindConfig) -> Result<(UdpSocket, usize)> {
    let (std_udp, actual_buf) = bind_shred_std_udp_socket(cfg, true)?;
    let tokio_udp =
        UdpSocket::from_std(std_udp).context("failed to convert UDP shred socket to tokio")?;
    Ok((tokio_udp, actual_buf))
}

/// Run a resilient raw UDP Solana shred listener, performing local Reed-Solomon FEC recovery,
/// deshredding into Solana entries, and emitting pre-execution Pump.fun `create` / `create_v2`
/// events (`pre_exec = true`).
pub async fn run_shred_udp_stream(
    config: GeyserEndpointConfig,
    proxy_url: Option<String>,
    source_label: String,
    include_source_in_event: bool,
    tx: mpsc::UnboundedSender<ObservedGeyserEvent>,
    telemetry_tx: Option<mpsc::UnboundedSender<SourceTelemetryEvent>>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let bind_cfg = ShredUdpBindConfig::parse_url(&config.endpoint)?;
    if proxy_url.is_some() {
        info!(
            source = %source_label,
            endpoint = %config.endpoint,
            "UDP shred listener binds locally; HTTP CONNECT proxy does not apply to raw UDP"
        );
    }

    emit_status(&telemetry_tx, &source_label, SHRED_UDP_TRANSPORT, "connecting");
    let (socket, actual_rcvbuf) = match bind_shred_udp_socket(&bind_cfg) {
        Ok(pair) => pair,
        Err(err) => {
            emit_status(&telemetry_tx, &source_label, SHRED_UDP_TRANSPORT, "error");
            return Err(err);
        }
    };
    let local_addr = socket.local_addr().unwrap_or(bind_cfg.bind_addr);

    emit_status(&telemetry_tx, &source_label, SHRED_UDP_TRANSPORT, "listening");
    info!(
        source = %source_label,
        transport = SHRED_UDP_TRANSPORT,
        bind = %local_addr,
        multicast = ?bind_cfg.multicast_group,
        shred_version = ?bind_cfg.shred_version,
        rcvbuf_kb = actual_rcvbuf / 1024,
        "listening for raw Solana UDP shreds (local FEC + deshred; pre-exec)"
    );

    run_shred_udp_loop(
        socket,
        bind_cfg.shred_version,
        config.name,
        source_label,
        include_source_in_event,
        tx,
        telemetry_tx,
        &mut shutdown,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_shred_udp_loop(
    socket: UdpSocket,
    shred_version_filter: Option<u16>,
    endpoint_name: String,
    source_label: String,
    include_source_in_event: bool,
    tx: mpsc::UnboundedSender<ObservedGeyserEvent>,
    telemetry_tx: Option<mpsc::UnboundedSender<SourceTelemetryEvent>>,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    let mut reassembler = ShredReassembler::new(shred_version_filter);
    let mut dedup = RingDedup::new(DEDUP_CAPACITY);
    let mut buf = [0u8; UDP_RECV_BUF_SIZE];
    let mut saw_valid_shred = false;
    let mut pending_raw_events: usize = 0;
    let mut flush_interval =
        tokio::time::interval(Duration::from_millis(TELEMETRY_FLUSH_INTERVAL_MS));
    flush_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        if *shutdown.borrow() {
            break;
        }

        tokio::select! {
            biased;
            _ = wait_for_shutdown(shutdown) => {
                break;
            }
            _ = flush_interval.tick() => {
                flush_raw_events(&telemetry_tx, &source_label, &mut pending_raw_events);
            }
            recv_res = socket.recv(&mut buf) => {
                match recv_res {
                    Ok(len) => {
                        let stop = handle_datagram(
                            &buf[..len],
                            &mut reassembler,
                            &mut dedup,
                            &mut saw_valid_shred,
                            &mut pending_raw_events,
                            &endpoint_name,
                            &source_label,
                            include_source_in_event,
                            &tx,
                            &telemetry_tx,
                        );
                        if stop {
                            break;
                        }

                        // Drain queued bursts non-blockingly to cut epoll wake overhead.
                        for _ in 0..MAX_DRAIN_BURST {
                            match socket.try_recv(&mut buf) {
                                Ok(n) => {
                                    let stop = handle_datagram(
                                        &buf[..n],
                                        &mut reassembler,
                                        &mut dedup,
                                        &mut saw_valid_shred,
                                        &mut pending_raw_events,
                                        &endpoint_name,
                                        &source_label,
                                        include_source_in_event,
                                        &tx,
                                        &telemetry_tx,
                                    );
                                    if stop {
                                        flush_raw_events(&telemetry_tx, &source_label, &mut pending_raw_events);
                                        log_final_shred_stats(&source_label, &reassembler.stats);
                                        return Ok(());
                                    }
                                }
                                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => break,
                                Err(err) => {
                                    warn!(source = %source_label, error = %err, "UDP shred try_recv error");
                                    break;
                                }
                            }
                        }

                        if pending_raw_events >= TELEMETRY_FLUSH_BATCH_SIZE {
                            flush_raw_events(&telemetry_tx, &source_label, &mut pending_raw_events);
                        }
                    }
                    Err(err) => {
                        warn!(source = %source_label, error = %err, "UDP shred recv error");
                    }
                }
            }
        }
    }

    flush_raw_events(&telemetry_tx, &source_label, &mut pending_raw_events);
    log_final_shred_stats(&source_label, &reassembler.stats);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn handle_datagram(
    packet: &[u8],
    reassembler: &mut ShredReassembler,
    dedup: &mut RingDedup<(String, String)>,
    saw_valid_shred: &mut bool,
    pending_raw_events: &mut usize,
    endpoint_name: &str,
    source_label: &str,
    include_source_in_event: bool,
    tx: &mpsc::UnboundedSender<ObservedGeyserEvent>,
    telemetry_tx: &Option<mpsc::UnboundedSender<SourceTelemetryEvent>>,
) -> bool {
    let prev_valid = reassembler.stats.data_shreds_received + reassembler.stats.coding_shreds_received;
    let batches = reassembler.ingest_packet(packet);
    let now_valid = reassembler.stats.data_shreds_received + reassembler.stats.coding_shreds_received;

    if now_valid > prev_valid {
        *pending_raw_events += 1;
        if !*saw_valid_shred {
            *saw_valid_shred = true;
            emit_status(telemetry_tx, source_label, SHRED_UDP_TRANSPORT, "connected");
            info!(
                source = %source_label,
                "receiving valid Solana UDP shreds; decoding Pump.fun create / create_v2 pre-exec"
            );
        }
    }

    if batches.is_empty() {
        return false;
    }

    let observed_instant = Instant::now();
    let (wall_utc_ms, observed_at) = now_utc();
    let source_field = if include_source_in_event {
        Some(endpoint_name)
    } else {
        None
    };

    for batch in batches {
        let Ok(entries) = decode_entries_bincode(&batch.payload) else {
            reassembler.stats.bincode_errors += 1;
            continue;
        };
        reassembler.stats.decoded_entries += entries.len() as u64;

        for entry in entries {
            reassembler.stats.decoded_transactions += entry.transactions.len() as u64;
            for decoded_tx in entry.transactions {
                let events = parse_raw_transaction_instructions(
                    batch.slot,
                    decoded_tx.signature,
                    &decoded_tx.static_account_keys,
                    &decoded_tx.instructions,
                    &observed_at,
                    source_field,
                    true,
                );
                for event in events {
                    if !dedup.insert_if_new((event.signature.clone(), event.coin.mint.clone())) {
                        continue;
                    }
                    reassembler.stats.pump_events_emitted += 1;
                    debug!(
                        source = %source_label,
                        slot = batch.slot,
                        shreds = format!("{}..={}", batch.start_shred_index, batch.end_shred_index),
                        mint = %event.coin.mint,
                        symbol = %event.coin.symbol,
                        "decoded Pump.fun create from raw UDP shreds (pre-exec)"
                    );
                    if tx
                        .send(ObservedGeyserEvent {
                            source_name: source_label.to_owned(),
                            observed_instant,
                            wall_utc_ms,
                            event,
                        })
                        .is_err()
                    {
                        return true;
                    }
                }
            }
        }
    }

    false
}

fn log_final_shred_stats(source_label: &str, stats: &ShredRuntimeStats) {
    info!(
        source = %source_label,
        packets = stats.packets_received,
        data_shreds = stats.data_shreds_received,
        coding_shreds = stats.coding_shreds_received,
        fec_recovered = stats.fec_recovered_data_shreds,
        fec_errors = stats.fec_recovery_errors,
        batches = stats.deshredded_batches,
        entries = stats.decoded_entries,
        txs = stats.decoded_transactions,
        pump_events = stats.pump_events_emitted,
        invalid_packets = stats.invalid_packets,
        filtered_version = stats.filtered_version_packets,
        bincode_errors = stats.bincode_errors,
        "UDP shred listener stopped"
    );
}

fn emit_status(
    tx: &Option<mpsc::UnboundedSender<SourceTelemetryEvent>>,
    source: &str,
    transport: &str,
    status: &str,
) {
    if let Some(tx) = tx {
        let _ = tx.send(SourceTelemetryEvent::Status {
            source: source.to_owned(),
            transport: transport.to_owned(),
            status: status.to_owned(),
        });
    }
}

fn flush_raw_events(
    tx: &Option<mpsc::UnboundedSender<SourceTelemetryEvent>>,
    source: &str,
    pending: &mut usize,
) {
    if *pending == 0 {
        return;
    }
    let count = std::mem::take(pending);
    if let Some(tx) = tx {
        let _ = tx.send(SourceTelemetryEvent::RawEventBatch {
            source: source.to_owned(),
            count,
        });
    }
}

async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
    if *shutdown.borrow() {
        return;
    }
    while shutdown.changed().await.is_ok() {
        if *shutdown.borrow() {
            return;
        }
    }
}

struct RingDedup<K> {
    capacity: usize,
    queue: VecDeque<K>,
    set: HashSet<K>,
}

impl<K: Eq + std::hash::Hash + Clone> RingDedup<K> {
    fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            queue: VecDeque::with_capacity(capacity),
            set: HashSet::with_capacity(capacity),
        }
    }

    fn insert_if_new(&mut self, key: K) -> bool {
        if self.set.contains(&key) {
            return false;
        }
        if self.queue.len() >= self.capacity
            && let Some(oldest) = self.queue.pop_front()
        {
            self.set.remove(&oldest);
        }
        self.queue.push_back(key.clone());
        self.set.insert(key);
        true
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::sol::pump::{
        CREATE_DISCRIMINATOR, CREATE_V2_DISCRIMINATOR, CreateKind, PUMP_MINT_AUTHORITY,
        PUMP_PROGRAM_ID,
    };

    fn write_compact_u16(out: &mut Vec<u8>, mut val: u16) {
        loop {
            let mut byte = (val & 0x7F) as u8;
            val >>= 7;
            if val != 0 {
                byte |= 0x80;
            }
            out.push(byte);
            if val == 0 {
                break;
            }
        }
    }

    fn borsh_string(s: &str) -> Vec<u8> {
        let mut out = Vec::with_capacity(4 + s.len());
        out.extend_from_slice(&(s.len() as u32).to_le_bytes());
        out.extend_from_slice(s.as_bytes());
        out
    }

    fn build_pump_ix_data(disc: [u8; 8], name: &str, symbol: &str, uri: &str) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&disc);
        out.extend_from_slice(&borsh_string(name));
        out.extend_from_slice(&borsh_string(symbol));
        out.extend_from_slice(&borsh_string(uri));
        out.extend_from_slice(&[7u8; 32]); // creator pubkey
        out
    }

    pub(crate) fn encode_legacy_tx(
        sig: [u8; 64],
        keys: &[[u8; 32]],
        ixs: &[(u8, &[u8], &[u8])],
    ) -> Vec<u8> {
        let mut out = Vec::new();
        write_compact_u16(&mut out, 1);
        out.extend_from_slice(&sig);
        out.extend_from_slice(&[1, 0, 1]); // header
        write_compact_u16(&mut out, keys.len() as u16);
        for k in keys {
            out.extend_from_slice(k);
        }
        out.extend_from_slice(&[0xAB; 32]); // recent_blockhash
        write_compact_u16(&mut out, ixs.len() as u16);
        for (prog_idx, accs, data) in ixs {
            out.push(*prog_idx);
            write_compact_u16(&mut out, accs.len() as u16);
            out.extend_from_slice(accs);
            write_compact_u16(&mut out, data.len() as u16);
            out.extend_from_slice(data);
        }
        out
    }

    fn encode_v0_tx(
        sig: [u8; 64],
        keys: &[[u8; 32]],
        ixs: &[(u8, &[u8], &[u8])],
        alt_key: [u8; 32],
    ) -> Vec<u8> {
        let mut out = Vec::new();
        write_compact_u16(&mut out, 1);
        out.extend_from_slice(&sig);
        out.push(0x80); // V0 prefix
        out.extend_from_slice(&[2, 0, 1]); // header
        write_compact_u16(&mut out, keys.len() as u16);
        for k in keys {
            out.extend_from_slice(k);
        }
        out.extend_from_slice(&[0xCD; 32]); // recent_blockhash
        write_compact_u16(&mut out, ixs.len() as u16);
        for (prog_idx, accs, data) in ixs {
            out.push(*prog_idx);
            write_compact_u16(&mut out, accs.len() as u16);
            out.extend_from_slice(accs);
            write_compact_u16(&mut out, data.len() as u16);
            out.extend_from_slice(data);
        }
        // 1 ALT lookup
        write_compact_u16(&mut out, 1);
        out.extend_from_slice(&alt_key);
        write_compact_u16(&mut out, 1);
        out.push(0);
        write_compact_u16(&mut out, 2);
        out.extend_from_slice(&[1, 2]);
        out
    }

    fn encode_v1_tx(
        sig: [u8; 64],
        keys: &[[u8; 32]],
        ixs: &[(u8, &[u8], &[u8])],
    ) -> Vec<u8> {
        let mut out = Vec::new();
        write_compact_u16(&mut out, 1);
        out.extend_from_slice(&sig);
        out.push(0x81); // V1 prefix
        out.extend_from_slice(&[2, 0, 1]); // header
        let mask: u32 = V1_CFG_PRIORITY_FEE_MASK | V1_CFG_COMPUTE_UNIT_LIMIT;
        out.extend_from_slice(&mask.to_le_bytes());
        out.extend_from_slice(&[0xEF; 32]); // lifetime_specifier
        out.push(ixs.len() as u8);
        out.push(keys.len() as u8);
        for k in keys {
            out.extend_from_slice(k);
        }
        out.extend_from_slice(&50_000u64.to_le_bytes()); // priority_fee
        out.extend_from_slice(&200_000u32.to_le_bytes()); // compute_unit_limit
        for (prog_idx, accs, data) in ixs {
            out.push(*prog_idx);
            out.push(accs.len() as u8);
            out.extend_from_slice(&(data.len() as u16).to_le_bytes());
        }
        for (_, accs, data) in ixs {
            out.extend_from_slice(accs);
            out.extend_from_slice(data);
        }
        out
    }

    pub(crate) fn encode_entries_bincode(entries: &[Vec<Vec<u8>>]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&(entries.len() as u64).to_le_bytes());
        for (idx, txs) in entries.iter().enumerate() {
            out.extend_from_slice(&((idx as u64) + 1).to_le_bytes()); // num_hashes
            out.extend_from_slice(&[(idx as u8).wrapping_add(1); 32]); // hash
            out.extend_from_slice(&(txs.len() as u64).to_le_bytes());
            for tx in txs {
                out.extend_from_slice(tx);
            }
        }
        out
    }

    /// Build a complete Merkle FEC set (data + Reed-Solomon parity coding shreds) matching Agave's
    /// exact wire format (`0x96`/`0x66` or `0xb6`/`0x76` or `0x86`/`0x46`).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn build_merkle_fec_set(
        slot: u64,
        version: u16,
        fec_set_index: u32,
        merkle: MerkleParams,
        num_data: usize,
        num_coding: usize,
        entry_payload: &[u8],
        mark_last_in_slot: bool,
    ) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
        let data_variant =
            ShredVariant::merkle_data_byte(merkle.proof_size, merkle.chained, merkle.resigned)
                .unwrap();
        let code_variant =
            ShredVariant::merkle_code_byte(merkle.proof_size, merkle.chained, merkle.resigned)
                .unwrap();

        let data_end_of_body = SIZE_OF_MERKLE_DATA_PAYLOAD - merkle.trailer_size();
        let data_body_cap = data_end_of_body - SIZE_OF_DATA_SHRED_HEADERS;
        let code_end_of_body = SIZE_OF_MERKLE_CODE_PAYLOAD - merkle.trailer_size();
        let erasure_shard_len = data_end_of_body - SIZE_OF_SIGNATURE;
        assert_eq!(erasure_shard_len, code_end_of_body - SIZE_OF_CODE_SHRED_HEADERS);

        let chunks: Vec<&[u8]> = if entry_payload.is_empty() {
            vec![&[]]
        } else {
            entry_payload.chunks(data_body_cap).collect()
        };
        assert!(
            chunks.len() <= num_data,
            "payload needs {} data shreds, num_data={}",
            chunks.len(),
            num_data
        );

        let mut data_packets = Vec::with_capacity(num_data);
        let mut shards: Vec<Vec<u8>> = Vec::with_capacity(num_data + num_coding);

        for pos in 0..num_data {
            let mut pkt = vec![0u8; SIZE_OF_MERKLE_DATA_PAYLOAD];
            pkt[0..64].fill(0x11); // leader sig
            pkt[64] = data_variant;
            pkt[65..73].copy_from_slice(&slot.to_le_bytes());
            pkt[73..77].copy_from_slice(&(fec_set_index + pos as u32).to_le_bytes());
            pkt[77..79].copy_from_slice(&version.to_le_bytes());
            pkt[79..83].copy_from_slice(&fec_set_index.to_le_bytes());
            pkt[83..85].copy_from_slice(&1u16.to_le_bytes()); // parent_offset

            let chunk = chunks.get(pos).copied().unwrap_or(&[]);
            // Mirror Agave SIMD-0504: DATA_COMPLETE / LAST_SHRED_IN_SLOT sits on the final
            // shred of the 32:32 FEC block (empty padding shreds follow the partial shred).
            let is_last_shred_in_fec = pos + 1 == num_data;
            let flags = if is_last_shred_in_fec {
                if mark_last_in_slot {
                    LAST_SHRED_IN_SLOT_FLAG | 0x05
                } else {
                    DATA_COMPLETE_SHRED_FLAG | 0x05
                }
            } else {
                0x05
            };
            pkt[85] = flags;
            let size = (SIZE_OF_DATA_SHRED_HEADERS + chunk.len()) as u16;
            pkt[86..88].copy_from_slice(&size.to_le_bytes());
            pkt[SIZE_OF_DATA_SHRED_HEADERS..SIZE_OF_DATA_SHRED_HEADERS + chunk.len()]
                .copy_from_slice(chunk);

            // Chained root / proof / resigned filler bytes in trailer
            pkt[data_end_of_body..].fill(0x33);

            shards.push(pkt[SIZE_OF_SIGNATURE..data_end_of_body].to_vec());
            data_packets.push(pkt);
        }

        for _ in 0..num_coding {
            shards.push(vec![0u8; erasure_shard_len]);
        }

        let rs = ReedSolomon::new(num_data, num_coding).unwrap();
        rs.encode(&mut shards).unwrap();

        let mut coding_packets = Vec::with_capacity(num_coding);
        for pos in 0..num_coding {
            let mut pkt = vec![0u8; SIZE_OF_MERKLE_CODE_PAYLOAD];
            pkt[0..64].fill(0x11);
            pkt[64] = code_variant;
            pkt[65..73].copy_from_slice(&slot.to_le_bytes());
            pkt[73..77].copy_from_slice(&(fec_set_index + pos as u32).to_le_bytes());
            pkt[77..79].copy_from_slice(&version.to_le_bytes());
            pkt[79..83].copy_from_slice(&fec_set_index.to_le_bytes());
            pkt[83..85].copy_from_slice(&(num_data as u16).to_le_bytes());
            pkt[85..87].copy_from_slice(&(num_coding as u16).to_le_bytes());
            pkt[87..89].copy_from_slice(&(pos as u16).to_le_bytes());
            pkt[SIZE_OF_CODE_SHRED_HEADERS..code_end_of_body]
                .copy_from_slice(&shards[num_data + pos]);
            pkt[code_end_of_body..].fill(0x44);
            coding_packets.push(pkt);
        }

        (data_packets, coding_packets)
    }

    #[test]
    fn parses_udp_shred_url_and_query_params() {
        let cfg = ShredUdpBindConfig::parse_url(
            "udp://0.0.0.0:8001?shred_version=50093&multicast=239.0.1.2&iface=127.0.0.1&recv_buf_kb=4096",
        )
        .unwrap();
        assert_eq!(cfg.bind_addr, "0.0.0.0:8001".parse().unwrap());
        assert_eq!(
            cfg.multicast_group,
            Some(IpAddr::V4(Ipv4Addr::new(239, 0, 1, 2)))
        );
        assert_eq!(cfg.multicast_iface_v4, Ipv4Addr::LOCALHOST);
        assert_eq!(cfg.shred_version, Some(50093));
        assert_eq!(cfg.recv_buf_bytes, 4096 * 1024);

        assert!(ShredUdpBindConfig::parse_url("udp://0.0.0.0").is_err());
        assert!(ShredUdpBindConfig::parse_url("https://example.com:443").is_err());
        assert!(
            ShredUdpBindConfig::parse_url("udp://0.0.0.0:8001?multicast=1.2.3.4").is_err()
        );
    }

    #[test]
    fn decodes_legacy_v0_and_v1_transactions_and_extracts_pump_creates() {
        let mint_legacy = [10u8; 32];
        let mint_v0_alt = [20u8; 32];
        let mint_v1 = [30u8; 32];
        let payer = [40u8; 32];
        let other_prog = [50u8; 32];

        let tx_legacy = encode_legacy_tx(
            [1u8; 64],
            &[payer, mint_legacy, PUMP_PROGRAM_ID, PUMP_MINT_AUTHORITY],
            &[(
                2,
                &[1, 3],
                &build_pump_ix_data(
                    CREATE_DISCRIMINATOR,
                    "Legacy Shred",
                    "LEG",
                    "https://ipfs.io/ipfs/legacy",
                ),
            )],
        );

        // V0 tx where PUMP_PROGRAM_ID is in an ALT (index 5 >= static keys len 3)
        let tx_v0 = encode_v0_tx(
            [2u8; 64],
            &[payer, mint_v0_alt, PUMP_MINT_AUTHORITY],
            &[(
                5,
                &[1, 2],
                &build_pump_ix_data(
                    CREATE_V2_DISCRIMINATOR,
                    "V0 ALT Shred",
                    "V0ALT",
                    "https://ipfs.io/ipfs/v0alt",
                ),
            )],
            [99u8; 32],
        );

        let tx_v1 = encode_v1_tx(
            [3u8; 64],
            &[payer, mint_v1, PUMP_PROGRAM_ID, PUMP_MINT_AUTHORITY],
            &[(
                2,
                &[1, 3],
                &build_pump_ix_data(
                    CREATE_V2_DISCRIMINATOR,
                    "V1 Shred",
                    "V1SH",
                    "https://ipfs.io/ipfs/v1",
                ),
            )],
        );

        let tx_noise = encode_legacy_tx(
            [4u8; 64],
            &[payer, other_prog],
            &[(1, &[0], &[1, 2, 3, 4, 5])],
        );

        let payload = encode_entries_bincode(&[vec![tx_noise, tx_legacy], vec![tx_v0, tx_v1]]);
        let entries = decode_entries_bincode(&payload).unwrap();
        assert_eq!(entries.len(), 2);

        let mut events = Vec::new();
        for entry in entries {
            for tx in entry.transactions {
                events.extend(parse_raw_transaction_instructions(
                    450_000_001,
                    tx.signature,
                    &tx.static_account_keys,
                    &tx.instructions,
                    "2026-12-16T06:00:00.000Z",
                    Some("local_shred"),
                    true,
                ));
            }
        }
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].coin.instruction, CreateKind::Create);
        assert_eq!(events[0].coin.symbol, "LEG");
        assert!(events[0].pre_exec);
        assert_eq!(events[1].coin.instruction, CreateKind::CreateV2);
        assert_eq!(events[1].coin.symbol, "V0ALT");
        assert_eq!(events[2].coin.instruction, CreateKind::CreateV2);
        assert_eq!(events[2].coin.symbol, "V1SH");
    }

    #[test]
    fn recovers_dropped_merkle_shreds_via_reed_solomon_and_deshreds_multi_shred_entries() {
        let mint1 = [61u8; 32];
        let mint2 = [62u8; 32];
        let payer = [63u8; 32];

        // Create a multi-shred payload (> 2500 bytes, spanning 3+ data shreds).
        let long_uri = format!("https://ipfs.io/ipfs/{}", "a".repeat(900));
        let tx1 = encode_legacy_tx(
            [11u8; 64],
            &[payer, mint1, PUMP_PROGRAM_ID, PUMP_MINT_AUTHORITY],
            &[(
                2,
                &[1, 3],
                &build_pump_ix_data(CREATE_V2_DISCRIMINATOR, "FEC Coin 1", "FEC1", &long_uri),
            )],
        );
        let tx2 = encode_v0_tx(
            [12u8; 64],
            &[payer, mint2, PUMP_PROGRAM_ID, PUMP_MINT_AUTHORITY],
            &[(
                2,
                &[1, 3],
                &build_pump_ix_data(CREATE_DISCRIMINATOR, "FEC Coin 2", "FEC2", &long_uri),
            )],
            [88u8; 32],
        );
        let entry_payload = encode_entries_bincode(&[vec![tx1], vec![tx2]]);
        assert!(entry_payload.len() > 2200);

        for merkle in [
            MerkleParams {
                proof_size: 6,
                chained: true,
                resigned: false,
            },
            MerkleParams {
                proof_size: 6,
                chained: true,
                resigned: true,
            },
            MerkleParams {
                proof_size: 6,
                chained: false,
                resigned: false,
            },
        ] {
            // Test realistic 32:32 mainnet FEC block geometry
            let (data_pkts, code_pkts) = build_merkle_fec_set(
                450_123_456,
                50093,
                32,
                merkle,
                32,
                32,
                &entry_payload,
                true,
            );

            let mut reassembler = ShredReassembler::new(Some(50093));

            // Feed noise + wrong version packet (must be ignored safely)
            assert!(reassembler.ingest_packet(b"not-a-solana-shred").is_empty());
            let mut wrong_ver = data_pkts[0].clone();
            wrong_ver[77..79].copy_from_slice(&12345u16.to_le_bytes());
            assert!(reassembler.ingest_packet(&wrong_ver).is_empty());

            // Drop data shreds 0, 1, 2 (the exact shreds carrying our transactions + DATA_COMPLETE!)
            // plus 10 more data shreds, and send remaining 19 data shreds + 13 coding shreds out of order,
            // some with a trailing 4-byte repair nonce.
            let mut incoming: Vec<Vec<u8>> = Vec::new();
            for (i, pkt) in data_pkts.iter().enumerate() {
                if i >= 13 {
                    let mut with_nonce = pkt.clone();
                    with_nonce.extend_from_slice(&0xDEADBEEFu32.to_le_bytes());
                    incoming.push(with_nonce);
                }
            }
            for pkt in code_pkts.iter().take(13) {
                incoming.push(pkt.clone());
            }
            incoming.reverse();

            let mut all_batches = Vec::new();
            for pkt in &incoming {
                all_batches.extend(reassembler.ingest_packet(pkt));
            }
            // Feeding duplicates again must yield zero extra batches
            for pkt in &incoming {
                assert!(reassembler.ingest_packet(pkt).is_empty());
            }

            // Notice: with SIMD-0504 early-decode, the non-empty partial shred decodes
            // immediately, and the trailing empty padding shreds decode cleanly as an empty batch
            // when the final DATA_COMPLETE shred arrives.
            let non_empty_batches: Vec<&DeshreddedBatch> = all_batches
                .iter()
                .filter(|b| !b.payload.is_empty())
                .collect();
            assert_eq!(non_empty_batches.len(), 1);
            assert_eq!(non_empty_batches[0].slot, 450_123_456);
            assert_eq!(non_empty_batches[0].start_shred_index, 32);
            assert!(reassembler.stats.fec_recovered_data_shreds >= 13);

            let entries = decode_entries_bincode(&non_empty_batches[0].payload).unwrap();
            assert_eq!(entries.len(), 2);
            let mut found_symbols = Vec::new();
            for entry in entries {
                for tx in entry.transactions {
                    for ev in parse_raw_transaction_instructions(
                        non_empty_batches[0].slot,
                        tx.signature,
                        &tx.static_account_keys,
                        &tx.instructions,
                        "2026-12-16T06:00:00.000Z",
                        Some("test_shred"),
                        true,
                    ) {
                        found_symbols.push(ev.coin.symbol);
                    }
                }
            }
            assert_eq!(found_symbols, vec!["FEC1", "FEC2"]);
        }
    }

    #[test]
    fn early_decodes_simd0504_padded_fec_block_before_empty_padding_shreds_arrive() {
        let mint = [81u8; 32];
        let payer = [82u8; 32];
        let tx = encode_legacy_tx(
            [83u8; 64],
            &[payer, mint, PUMP_PROGRAM_ID, PUMP_MINT_AUTHORITY],
            &[(
                2,
                &[1, 3],
                &build_pump_ix_data(
                    CREATE_V2_DISCRIMINATOR,
                    "Early SIMD0504",
                    "EARLY",
                    "https://ipfs.io/ipfs/early",
                ),
            )],
        );
        let entry_payload = encode_entries_bincode(&[vec![tx]]);
        let merkle = MerkleParams {
            proof_size: 6,
            chained: true,
            resigned: false,
        };
        // Full 32:32 FEC block where entry fits in shred 0 (partial), shreds 1..=31 are empty,
        // and only shred 31 carries DATA_COMPLETE_SHRED.
        let (data_pkts, _) =
            build_merkle_fec_set(452_000_000, 50093, 0, merkle, 32, 32, &entry_payload, true);

        let mut reassembler = ShredReassembler::new(Some(50093));
        // Feed ONLY shred 0 (without shreds 1..=31!)
        let batches = reassembler.ingest_packet(&data_pkts[0]);
        assert_eq!(batches.len(), 1);
        let entries = decode_entries_bincode(&batches[0].payload).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].transactions.len(), 1);

        // Feeding the remaining empty padding shreds 1..=31 must not duplicate the entry batch
        let mut extra_non_empty = 0usize;
        for pkt in &data_pkts[1..] {
            for b in reassembler.ingest_packet(pkt) {
                if !b.payload.is_empty() {
                    extra_non_empty += 1;
                }
            }
        }
        assert_eq!(extra_non_empty, 0);
    }

    #[tokio::test]
    async fn end_to_end_udp_loopback_recovers_shreds_and_emits_pre_exec_events() {
        let mint = [71u8; 32];
        let payer = [72u8; 32];
        let tx = encode_legacy_tx(
            [73u8; 64],
            &[payer, mint, PUMP_PROGRAM_ID, PUMP_MINT_AUTHORITY],
            &[(
                2,
                &[1, 3],
                &build_pump_ix_data(
                    CREATE_V2_DISCRIMINATOR,
                    "Loopback Shred",
                    "LBS",
                    "https://ipfs.io/ipfs/loopback",
                ),
            )],
        );
        let entry_payload = encode_entries_bincode(&[vec![tx]]);
        let merkle = MerkleParams {
            proof_size: 6,
            chained: true,
            resigned: false,
        };
        let (data_pkts, code_pkts) = build_merkle_fec_set(
            451_000_001,
            50093,
            0,
            merkle,
            4,
            4,
            &entry_payload,
            true,
        );

        let bind_cfg = ShredUdpBindConfig::parse_url("udp://127.0.0.1:0?shred_version=50093").unwrap();
        let (socket, _) = bind_shred_udp_socket(&bind_cfg).unwrap();
        let target_addr = socket.local_addr().unwrap();

        let (ev_tx, mut ev_rx) = mpsc::unbounded_channel::<ObservedGeyserEvent>();
        let (telem_tx, mut telem_rx) = mpsc::unbounded_channel::<SourceTelemetryEvent>();
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        let worker = tokio::spawn(async move {
            run_shred_udp_loop(
                socket,
                Some(50093),
                "local_shred".to_owned(),
                "shred:local_shred".to_owned(),
                true,
                ev_tx,
                Some(telem_tx),
                &mut shutdown_rx,
            )
            .await
        });

        let sender = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        // Drop data shred 0 (the one carrying our tx!) and send data[1..4] + code[0]
        for pkt in &data_pkts[1..] {
            sender.send_to(pkt, target_addr).await.unwrap();
        }
        sender.send_to(&code_pkts[0], target_addr).await.unwrap();
        // Send duplicate packet to verify dedup
        sender.send_to(&data_pkts[0], target_addr).await.unwrap();

        let observed = tokio::time::timeout(Duration::from_secs(3), ev_rx.recv())
            .await
            .expect("timed out waiting for UDP shred event")
            .expect("event channel closed");

        assert_eq!(observed.source_name, "shred:local_shred");
        assert_eq!(observed.event.slot, 451_000_001);
        assert!(observed.event.pre_exec);
        assert_eq!(observed.event.source.as_deref(), Some("local_shred"));
        assert_eq!(observed.event.coin.mint, bs58::encode(mint).into_string());
        assert_eq!(observed.event.coin.symbol, "LBS");
        assert_eq!(observed.event.coin.instruction, CreateKind::CreateV2);

        let _ = shutdown_tx.send(true);
        worker.await.unwrap().unwrap();

        // Ensure no duplicate event was emitted
        assert!(ev_rx.try_recv().is_err());

        let mut saw_connected = false;
        let mut raw_total = 0usize;
        while let Ok(t) = telem_rx.try_recv() {
            match t {
                SourceTelemetryEvent::Status { status, .. } if status == "connected" => {
                    saw_connected = true;
                }
                SourceTelemetryEvent::RawEventBatch { count, .. } => {
                    raw_total += count;
                }
                _ => {}
            }
        }
        assert!(saw_connected);
        assert_eq!(raw_total, 5);
    }

    #[test]
    fn parse_shred_header_matches_parse_shred_packet_across_variants() {
        let merkle = MerkleParams {
            proof_size: 6,
            chained: true,
            resigned: false,
        };
        let payload = encode_entries_bincode(&[vec![vec![1u8; 64]]]);
        let (data_pkts, code_pkts) =
            build_merkle_fec_set(460_000_123, 50093, 32, merkle, 4, 4, &payload, true);

        for pkt in &data_pkts {
            let full = parse_shred_packet(pkt).expect("valid merkle data shred");
            let hdr = parse_shred_header(pkt).expect("valid merkle data header");
            let ParsedShred::Data(d) = full else {
                panic!("expected Data shred");
            };
            assert_eq!(hdr.slot, d.common.slot);
            assert_eq!(hdr.index, d.common.index);
            assert_eq!(hdr.version, d.common.version);
            assert_eq!(hdr.fec_set_index, d.common.fec_set_index);
            assert!(!hdr.is_code);
            assert_eq!(hdr.data_complete, d.data_complete);
            assert_eq!(hdr.last_in_slot, d.last_in_slot);
        }

        for pkt in &code_pkts {
            let full = parse_shred_packet(pkt).expect("valid merkle code shred");
            let hdr = parse_shred_header(pkt).expect("valid merkle code header");
            let ParsedShred::Code(c) = full else {
                panic!("expected Code shred");
            };
            assert_eq!(hdr.slot, c.common.slot);
            assert_eq!(hdr.index, c.common.index);
            assert_eq!(hdr.version, c.common.version);
            assert_eq!(hdr.fec_set_index, c.common.fec_set_index);
            assert!(hdr.is_code);
            assert!(!hdr.data_complete);
            assert!(!hdr.last_in_slot);
        }

        // Legacy data shred
        let mut legacy = vec![0u8; 160];
        legacy[64] = 0xa5;
        legacy[65..73].copy_from_slice(&460_000_124u64.to_le_bytes());
        legacy[73..77].copy_from_slice(&5u32.to_le_bytes());
        legacy[77..79].copy_from_slice(&50093u16.to_le_bytes());
        legacy[79..83].copy_from_slice(&0u32.to_le_bytes());
        legacy[85] = DATA_COMPLETE_SHRED_FLAG;
        legacy[86..88].copy_from_slice(&120u16.to_le_bytes());
        assert!(parse_shred_packet(&legacy).is_some());
        let lhdr = parse_shred_header(&legacy).expect("valid legacy data header");
        assert_eq!(lhdr.slot, 460_000_124);
        assert_eq!(lhdr.index, 5);
        assert!(!lhdr.is_code);
        assert!(lhdr.data_complete);
        assert!(!lhdr.last_in_slot);

        // Malformed / too short / legacy coding shred must return None in both
        assert!(parse_shred_header(&[0u8; 32]).is_none());
        let mut legacy_code = vec![0u8; 1228];
        legacy_code[64] = 0x5a;
        assert!(parse_shred_packet(&legacy_code).is_none());
        assert!(parse_shred_header(&legacy_code).is_none());
    }
}
