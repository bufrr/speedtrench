use std::{collections::HashSet, fmt};

use base64::Engine as _;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use yellowstone_grpc_proto::prelude::{
    Message, SubscribeUpdateTransaction, SubscribeUpdateTransactionInfo, TransactionStatusMeta,
};

/// Pump.fun Bonding Curve Program ID: `6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P`
pub const PUMP_PROGRAM_ID_STR: &str = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P";

/// Launchpad name for everything the on-chain Pump.fun decoders emit.
pub const PUMP_LAUNCHPAD: &str = "pump.fun";

/// Pre-decoded 32-byte Pump.fun Program ID for zero-allocation comparison on hot path.
pub const PUMP_PROGRAM_ID: [u8; 32] = [
    1, 86, 224, 246, 147, 102, 90, 207, 68, 219, 21, 104, 191, 23, 91, 170, 81, 137, 203, 151,
    245, 210, 255, 59, 101, 93, 43, 182, 253, 109, 24, 176,
];

/// Pump.fun mint_authority PDA (`seeds=["mint-authority"]`), mentioned only on `create` / `create_v2`.
pub const PUMP_MINT_AUTHORITY_STR: &str = "TSLvdd1pWpHVjahSpsvCXUbgwsL3JAcvokwaKt1eokM";

/// Pre-decoded 32-byte Pump.fun mint_authority PDA for zero-allocation matching on raw shreds.
pub const PUMP_MINT_AUTHORITY: [u8; 32] = [
    6, 197, 193, 206, 99, 141, 37, 103, 210, 100, 104, 176, 94, 185, 81, 209, 162, 141, 204, 110,
    18, 52, 130, 181, 198, 117, 20, 151, 112, 230, 43, 242,
];

/// SPL Token-2022 Program ID (used by Pump.fun `create_v2`).
pub const TOKEN_2022_PROGRAM_ID: [u8; 32] = [
    6, 221, 246, 225, 238, 117, 143, 222, 24, 66, 93, 188, 228, 108, 205, 218, 182, 26, 252, 77,
    131, 185, 13, 39, 254, 189, 249, 40, 216, 161, 139, 252,
];

/// Anchor instruction discriminator for `create`: `sha256("global:create")[..8]`
pub const CREATE_DISCRIMINATOR: [u8; 8] = [24, 30, 200, 40, 5, 28, 7, 119];

/// Anchor instruction discriminator for `create_v2`: `sha256("global:create_v2")[..8]`
pub const CREATE_V2_DISCRIMINATOR: [u8; 8] = [214, 144, 76, 236, 95, 139, 49, 180];

/// Anchor event discriminator for `CreateEvent`: `sha256("event:CreateEvent")[..8]`
pub const CREATE_EVENT_DISCRIMINATOR: [u8; 8] = [27, 114, 169, 77, 222, 235, 99, 118];

/// Mint account index in both `create` and `create_v2` instruction account lists (per official Pump.fun IDL).
const MINT_ACCOUNT_INDEX_IN_IX: usize = 0;

/// Mint authority PDA index in both `create` and `create_v2` instruction account lists (per official Pump.fun IDL).
const MINT_AUTHORITY_ACCOUNT_INDEX_IN_IX: usize = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CreateKind {
    #[serde(rename = "create")]
    Create,
    #[serde(rename = "create_v2")]
    CreateV2,
}

impl CreateKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Create => "create",
            Self::CreateV2 => "create_v2",
        }
    }
}

impl fmt::Display for CreateKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewCoin {
    pub mint: String,
    pub name: String,
    pub symbol: String,
    pub uri: String,
    pub instruction: CreateKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CoinEvent {
    pub slot: u64,
    pub observed_at: String,
    pub signature: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// True when decoded pre-execution (e.g. from raw UDP shreds) without transaction status meta.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pre_exec: bool,
    pub coin: NewCoin,
}

/// Borrowed compiled instruction from a raw deshredded Solana transaction.
#[derive(Debug, Clone, Copy)]
pub struct RawCompiledInstruction<'a> {
    pub program_id_index: u8,
    pub accounts: &'a [u8],
    pub data: &'a [u8],
}

/// Extract Pump.fun `create` / `create_v2` events from raw top-level instructions of an
/// unexecuted transaction (e.g. reconstructed from raw UDP shreds).
///
/// Notes on pre-execution parsing without `TransactionStatusMeta`:
/// - Execution status (`err`) is unknown; `pre_exec` is recorded on every emitted [`CoinEvent`].
/// - Only top-level instructions exist pre-execution (CPI inner instructions are unavailable).
/// - `mint` is always a transaction signer for `create` / `create_v2` and therefore always lives
///   in `static_account_keys`. If `program_id_index` references an ALT-loaded key in a v0 tx,
///   we still match safely when `accounts[1]` resolves statically to [`PUMP_MINT_AUTHORITY`].
pub fn parse_raw_transaction_instructions(
    slot: u64,
    sig_bytes: &[u8],
    static_account_keys: &[[u8; 32]],
    instructions: &[RawCompiledInstruction<'_>],
    observed_at: &str,
    source: Option<&str>,
    pre_exec: bool,
) -> Vec<CoinEvent> {
    if sig_bytes.is_empty() || static_account_keys.is_empty() || instructions.is_empty() {
        return Vec::new();
    }

    let mut events = Vec::new();
    let mut cached_signature: Option<String> = None;

    for ix in instructions {
        let program_idx = ix.program_id_index as usize;
        let is_pump_program = if let Some(program_key) = static_account_keys.get(program_idx) {
            *program_key == PUMP_PROGRAM_ID
        } else {
            // ALT-loaded program ID in a v0 transaction: verify account[1] is Pump.fun's unique
            // mint_authority PDA so unrelated Anchor `create` instructions never false-match.
            ix.accounts
                .get(MINT_AUTHORITY_ACCOUNT_INDEX_IN_IX)
                .and_then(|&idx| static_account_keys.get(idx as usize))
                .is_some_and(|key| *key == PUMP_MINT_AUTHORITY)
        };
        if !is_pump_program {
            continue;
        }

        let Some((instruction, payload)) = match_create_discriminator(ix.data) else {
            continue;
        };

        let Some(&mint_idx) = ix.accounts.get(MINT_ACCOUNT_INDEX_IN_IX) else {
            continue;
        };
        let Some(mint_bytes) = static_account_keys.get(mint_idx as usize) else {
            continue;
        };

        let Some((name, symbol, uri)) = decode_create_metadata_args(payload) else {
            continue;
        };

        let signature = cached_signature
            .get_or_insert_with(|| bs58::encode(sig_bytes).into_string())
            .clone();
        let mint = bs58::encode(mint_bytes).into_string();

        events.push(CoinEvent {
            slot,
            observed_at: observed_at.to_owned(),
            signature,
            source: source.map(str::to_owned),
            pre_exec,
            coin: NewCoin {
                mint,
                name,
                symbol,
                uri,
                instruction,
            },
        });
    }

    events
}

/// Extract all `create` and `create_v2` events from a Yellowstone `SubscribeUpdateTransaction`.
pub fn parse_transaction_update(
    update: &SubscribeUpdateTransaction,
    observed_at: &str,
    source: Option<&str>,
) -> Vec<CoinEvent> {
    let Some(tx_info) = update.transaction.as_ref() else {
        return Vec::new();
    };
    parse_transaction_info(update.slot, tx_info, observed_at, source)
}

/// Extract all `create` and `create_v2` events from a `SubscribeUpdateTransactionInfo` at `slot`.
///
/// Supports:
/// - Top-level instructions
/// - CPI inner instructions (routers, bundlers, wrapper programs)
/// - Legacy and Versioned (v0) transactions with Address Lookup Tables (ALTs)
pub fn parse_transaction_info(
    slot: u64,
    tx_info: &SubscribeUpdateTransactionInfo,
    observed_at: &str,
    source: Option<&str>,
) -> Vec<CoinEvent> {
    if tx_info.is_vote {
        return Vec::new();
    }

    let meta = tx_info.meta.as_ref();
    if meta.and_then(|m| m.err.as_ref()).is_some() {
        return Vec::new();
    }

    let Some(tx) = tx_info.transaction.as_ref() else {
        return Vec::new();
    };
    let Some(message) = tx.message.as_ref() else {
        return Vec::new();
    };

    let sig_bytes = if !tx_info.signature.is_empty() {
        tx_info.signature.as_slice()
    } else {
        tx.signatures.first().map(Vec::as_slice).unwrap_or_default()
    };

    let mut events = Vec::new();
    let mut cached_signature: Option<String> = None;

    for (top_idx, ix) in message.instructions.iter().enumerate() {
        if let Some(ev) = try_parse_instruction(
            slot,
            observed_at,
            source,
            sig_bytes,
            &mut cached_signature,
            message,
            meta,
            ix.program_id_index,
            &ix.accounts,
            &ix.data,
        ) {
            events.push(ev);
        }

        if let Some(meta) = meta {
            for inner_group in &meta.inner_instructions {
                if inner_group.index == top_idx as u32 {
                    for inner_ix in &inner_group.instructions {
                        if let Some(ev) = try_parse_instruction(
                            slot,
                            observed_at,
                            source,
                            sig_bytes,
                            &mut cached_signature,
                            message,
                            Some(meta),
                            inner_ix.program_id_index,
                            &inner_ix.accounts,
                            &inner_ix.data,
                        ) {
                            events.push(ev);
                        }
                    }
                }
            }
        }
    }

    events
}

/// Extract Pump.fun `create` / `create_v2` events directly from a Solana RPC `logsSubscribe`
/// notification's `logs` lines without requiring extra `getTransaction` calls.
///
/// Mirrors the stack-tracking + Anchor `CreateEvent` Borsh decoding in `pump_geyser.py`:
/// - Tracks `Program 6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P invoke [` / `success` / `failed`
///   and `Program log: Instruction: Create` / `CreateV2`.
/// - Decodes `Program data: <base64>` matching `CREATE_EVENT_DISCRIMINATOR`, extracting
///   `(name, symbol, uri)` + 32-byte `mint`, with fallback detection of `TOKEN_2022_PROGRAM_ID`
///   at `pos + 168..pos + 200` when the stack lacked an explicit instruction log.
/// - Deduplicates by `(signature, mint)` within the notification.
pub fn parse_logs_notification(
    slot: u64,
    signature: &str,
    logs: &[String],
    observed_at: &str,
    source: Option<&str>,
) -> Vec<CoinEvent> {
    let invoke_prefix = format!("Program {PUMP_PROGRAM_ID_STR} invoke [");
    let end_prefix_ok = format!("Program {PUMP_PROGRAM_ID_STR} success");
    let end_prefix_fail = format!("Program {PUMP_PROGRAM_ID_STR} failed");

    let mut events = Vec::new();
    let mut seen_mints = HashSet::new();
    let mut pump_ix_stack: Vec<Option<CreateKind>> = Vec::new();

    for line in logs {
        if line.starts_with(&invoke_prefix) {
            pump_ix_stack.push(None);
        } else if line.starts_with(&end_prefix_ok) || line.starts_with(&end_prefix_fail) {
            pump_ix_stack.pop();
        } else if !pump_ix_stack.is_empty() && line == "Program log: Instruction: Create" {
            if let Some(top) = pump_ix_stack.last_mut() {
                *top = Some(CreateKind::Create);
            }
        } else if !pump_ix_stack.is_empty() && line == "Program log: Instruction: CreateV2" {
            if let Some(top) = pump_ix_stack.last_mut() {
                *top = Some(CreateKind::CreateV2);
            }
        } else if let Some(b64_part) = line.strip_prefix("Program data: ") {
            let Ok(raw) = base64::engine::general_purpose::STANDARD.decode(b64_part.trim()) else {
                continue;
            };
            if raw.len() < 8 + 12 + 32 || raw[..8] != CREATE_EVENT_DISCRIMINATOR {
                continue;
            }

            let mut cursor = &raw[8..];
            let Some((name, symbol, uri)) = decode_create_metadata_args_mut(&mut cursor) else {
                continue;
            };
            let pos = raw.len() - cursor.len();
            if pos + 32 > raw.len() {
                continue;
            }
            let mint_bytes = &raw[pos..pos + 32];
            let mint = bs58::encode(mint_bytes).into_string();

            if !seen_mints.insert(mint.clone()) {
                continue;
            }

            let instruction = pump_ix_stack
                .iter()
                .rev()
                .find_map(|k| *k)
                .unwrap_or_else(|| {
                    if pos + 200 <= raw.len() && raw[pos + 168..pos + 200] == TOKEN_2022_PROGRAM_ID
                    {
                        CreateKind::CreateV2
                    } else {
                        CreateKind::Create
                    }
                });

            events.push(CoinEvent {
                slot,
                observed_at: observed_at.to_owned(),
                signature: signature.to_owned(),
                source: source.map(str::to_owned),
                pre_exec: false,
                coin: NewCoin {
                    mint,
                    name,
                    symbol,
                    uri,
                    instruction,
                },
            });
        }
    }

    events
}

/// Parse a raw JSON-RPC `logsNotification` frame into `CoinEvent`s.
///
/// Returns `None` if the frame is not a valid successful `logsNotification` (e.g. subscribe ack
/// or failed transaction with `value.err != null`).
pub fn parse_logs_notification_frame(
    raw_text: &str,
    observed_at: &str,
    source: Option<&str>,
) -> Option<Vec<CoinEvent>> {
    let root: Value = serde_json::from_str(raw_text).ok()?;
    if root.get("method").and_then(Value::as_str) != Some("logsNotification") {
        return None;
    }

    let result = root.get("params")?.get("result")?;
    let value = result.get("value")?;
    if !value.get("err").is_none_or(Value::is_null) {
        return None;
    }

    let signature = value.get("signature").and_then(Value::as_str)?;
    if signature.is_empty() {
        return None;
    }

    let slot = result
        .get("context")
        .and_then(|c| c.get("slot"))
        .and_then(Value::as_u64)
        .unwrap_or(0);

    let logs: Vec<String> = value
        .get("logs")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();

    Some(parse_logs_notification(
        slot,
        signature,
        &logs,
        observed_at,
        source,
    ))
}

#[allow(clippy::too_many_arguments)]
fn try_parse_instruction(
    slot: u64,
    observed_at: &str,
    source: Option<&str>,
    sig_bytes: &[u8],
    cached_signature: &mut Option<String>,
    message: &Message,
    meta: Option<&TransactionStatusMeta>,
    program_id_index: u32,
    accounts: &[u8],
    data: &[u8],
) -> Option<CoinEvent> {
    let program_id = resolve_account(message, meta, program_id_index as usize)?;
    if program_id != PUMP_PROGRAM_ID {
        return None;
    }

    let (instruction, payload) = match_create_discriminator(data)?;

    let mint_account_idx = *accounts.get(MINT_ACCOUNT_INDEX_IN_IX)? as usize;
    let mint_bytes = resolve_account(message, meta, mint_account_idx)?;
    if mint_bytes.len() != 32 {
        return None;
    }

    let (name, symbol, uri) = decode_create_metadata_args(payload)?;

    let signature = cached_signature
        .get_or_insert_with(|| bs58::encode(sig_bytes).into_string())
        .clone();
    let mint = bs58::encode(mint_bytes).into_string();

    Some(CoinEvent {
        slot,
        observed_at: observed_at.to_owned(),
        signature,
        source: source.map(str::to_owned),
        pre_exec: false,
        coin: NewCoin {
            mint,
            name,
            symbol,
            uri,
            instruction,
        },
    })
}

/// Resolve an account index across static `message.account_keys` and v0 ALT
/// `loaded_writable_addresses` / `loaded_readonly_addresses` without heap allocation.
fn resolve_account<'a>(
    message: &'a Message,
    meta: Option<&'a TransactionStatusMeta>,
    index: usize,
) -> Option<&'a [u8]> {
    let static_len = message.account_keys.len();
    if index < static_len {
        return Some(message.account_keys[index].as_slice());
    }

    let meta = meta?;
    let rem = index - static_len;
    let writable_len = meta.loaded_writable_addresses.len();
    if rem < writable_len {
        return Some(meta.loaded_writable_addresses[rem].as_slice());
    }

    let rem = rem - writable_len;
    meta.loaded_readonly_addresses.get(rem).map(Vec::as_slice)
}

/// Check the 8-byte Anchor instruction discriminator for `create` or `create_v2`.
fn match_create_discriminator(data: &[u8]) -> Option<(CreateKind, &[u8])> {
    let (disc, rest) = data.split_first_chunk::<8>()?;
    match *disc {
        CREATE_DISCRIMINATOR => Some((CreateKind::Create, rest)),
        CREATE_V2_DISCRIMINATOR => Some((CreateKind::CreateV2, rest)),
        _ => None,
    }
}

/// Decode the leading Borsh `(name: String, symbol: String, uri: String)` arguments.
fn decode_create_metadata_args(mut cursor: &[u8]) -> Option<(String, String, String)> {
    decode_create_metadata_args_mut(&mut cursor)
}

fn decode_create_metadata_args_mut(cursor: &mut &[u8]) -> Option<(String, String, String)> {
    let name = read_borsh_string(cursor)?;
    let symbol = read_borsh_string(cursor)?;
    let uri = read_borsh_string(cursor)?;
    Some((name, symbol, uri))
}

fn read_borsh_string(cursor: &mut &[u8]) -> Option<String> {
    let (len_bytes, rest) = cursor.split_first_chunk::<4>()?;
    let len = u32::from_le_bytes(*len_bytes) as usize;
    if rest.len() < len {
        return None;
    }
    let (str_bytes, remaining) = rest.split_at(len);
    *cursor = remaining;

    let s = std::str::from_utf8(str_bytes).ok()?;
    Some(s.trim_end_matches('\0').to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use yellowstone_grpc_proto::prelude::{
        CompiledInstruction, InnerInstruction, InnerInstructions, Transaction, TransactionError,
    };

    fn borsh_string(s: &str) -> Vec<u8> {
        let mut out = Vec::with_capacity(4 + s.len());
        out.extend_from_slice(&(s.len() as u32).to_le_bytes());
        out.extend_from_slice(s.as_bytes());
        out
    }

    fn build_create_ix_data(
        discriminator: [u8; 8],
        name: &str,
        symbol: &str,
        uri: &str,
        trailing: &[u8],
    ) -> Vec<u8> {
        let mut data = Vec::new();
        data.extend_from_slice(&discriminator);
        data.extend_from_slice(&borsh_string(name));
        data.extend_from_slice(&borsh_string(symbol));
        data.extend_from_slice(&borsh_string(uri));
        data.extend_from_slice(trailing);
        data
    }

    fn build_create_event_b64(
        name: &str,
        symbol: &str,
        uri: &str,
        mint: [u8; 32],
        token_program: Option<[u8; 32]>,
    ) -> String {
        let mut raw = Vec::new();
        raw.extend_from_slice(&CREATE_EVENT_DISCRIMINATOR);
        raw.extend_from_slice(&borsh_string(name));
        raw.extend_from_slice(&borsh_string(symbol));
        raw.extend_from_slice(&borsh_string(uri));
        raw.extend_from_slice(&mint);
        if let Some(tp) = token_program {
            // 168 - 32 = 136 bytes of intervening CreateEvent fields before token_program at pos + 168
            raw.extend_from_slice(&[0u8; 136]);
            raw.extend_from_slice(&tp);
        }
        base64::engine::general_purpose::STANDARD.encode(raw)
    }

    #[test]
    fn program_id_constant_matches_base58() {
        let decoded = bs58::decode(PUMP_PROGRAM_ID_STR).into_vec().unwrap();
        assert_eq!(decoded.as_slice(), &PUMP_PROGRAM_ID);
        let decoded_auth = bs58::decode(PUMP_MINT_AUTHORITY_STR).into_vec().unwrap();
        assert_eq!(decoded_auth.as_slice(), &PUMP_MINT_AUTHORITY);
    }

    #[test]
    fn parses_raw_transaction_instructions_static_and_alt_program_fallback() {
        let mint1 = [12u8; 32];
        let mint2 = [13u8; 32];
        let other_program = [99u8; 32];
        let sig = [77u8; 64];

        let create_data = build_create_ix_data(
            CREATE_DISCRIMINATOR,
            "Shred Coin",
            "SHRD",
            "https://ipfs.io/ipfs/QmShred1",
            &[1u8; 32],
        );
        let create_v2_data = build_create_ix_data(
            CREATE_V2_DISCRIMINATOR,
            "Shred V2",
            "SHR2",
            "https://ipfs.io/ipfs/QmShred2",
            &[2u8; 32],
        );

        let keys = [
            mint1,
            mint2,
            PUMP_PROGRAM_ID,
            PUMP_MINT_AUTHORITY,
            other_program,
        ];
        let ixs = [
            // Static Pump.fun program create
            RawCompiledInstruction {
                program_id_index: 2,
                accounts: &[0, 3],
                data: &create_data,
            },
            // ALT-loaded program ID (index 9 >= keys.len()), verified via PUMP_MINT_AUTHORITY at accounts[1]
            RawCompiledInstruction {
                program_id_index: 9,
                accounts: &[1, 3],
                data: &create_v2_data,
            },
            // Unrelated static program with same Anchor `create` discriminator must NOT match
            RawCompiledInstruction {
                program_id_index: 4,
                accounts: &[0, 3],
                data: &create_data,
            },
            // ALT-loaded unrelated program without PUMP_MINT_AUTHORITY must NOT match
            RawCompiledInstruction {
                program_id_index: 9,
                accounts: &[0, 4],
                data: &create_data,
            },
        ];

        let events = parse_raw_transaction_instructions(
            420_000_001,
            &sig,
            &keys,
            &ixs,
            "2026-12-16T06:00:00.000Z",
            Some("local_shred"),
            true,
        );
        assert_eq!(events.len(), 2);
        assert!(events[0].pre_exec);
        assert_eq!(events[0].coin.instruction, CreateKind::Create);
        assert_eq!(events[0].coin.mint, bs58::encode(mint1).into_string());
        assert_eq!(events[0].coin.symbol, "SHRD");
        assert_eq!(events[0].coin.uri, "https://ipfs.io/ipfs/QmShred1");

        assert!(events[1].pre_exec);
        assert_eq!(events[1].coin.instruction, CreateKind::CreateV2);
        assert_eq!(events[1].coin.mint, bs58::encode(mint2).into_string());
        assert_eq!(events[1].coin.symbol, "SHR2");

        let json_pre = serde_json::to_string(&events[0]).unwrap();
        assert!(json_pre.contains(r#""pre_exec":true"#));

        let mut confirmed = events[0].clone();
        confirmed.pre_exec = false;
        let json_confirmed = serde_json::to_string(&confirmed).unwrap();
        assert!(!json_confirmed.contains("pre_exec"));
    }

    #[test]
    fn parses_top_level_create_and_create_v2() {
        let mint_v1 = [11u8; 32];
        let mint_v2 = [22u8; 32];
        let user = [33u8; 32];
        let sig = [99u8; 64];

        let ix_v1_data = build_create_ix_data(
            CREATE_DISCRIMINATOR,
            "Pump Classic",
            "PUMP1",
            "https://ipfs.io/ipfs/QmClassic111",
            &user,
        );

        let mut v2_trailing = Vec::from(user);
        v2_trailing.extend_from_slice(&[1, 0, 1, 50, 0, 0, 0, 0, 0, 0, 0, 1]);
        let ix_v2_data = build_create_ix_data(
            CREATE_V2_DISCRIMINATOR,
            "Pump V2 Token 🚀",
            "PUMP2",
            "https://ipfs.io/ipfs/QmV2Token222",
            &v2_trailing,
        );

        let tx_info = SubscribeUpdateTransactionInfo {
            signature: sig.to_vec(),
            is_vote: false,
            transaction: Some(Transaction {
                signatures: vec![sig.to_vec()],
                message: Some(Message {
                    header: None,
                    account_keys: vec![
                        user.to_vec(),
                        PUMP_PROGRAM_ID.to_vec(),
                        mint_v1.to_vec(),
                        mint_v2.to_vec(),
                    ],
                    recent_blockhash: vec![0u8; 32],
                    instructions: vec![
                        CompiledInstruction {
                            program_id_index: 1,
                            accounts: vec![2, 0],
                            data: ix_v1_data,
                        },
                        CompiledInstruction {
                            program_id_index: 1,
                            accounts: vec![3, 0],
                            data: ix_v2_data,
                        },
                    ],
                    versioned: true,
                    address_table_lookups: vec![],
                    config: None,
                }),
            }),
            meta: Some(TransactionStatusMeta {
                err: None,
                ..Default::default()
            }),
            index: 7,
        };

        let ts = "2026-12-14T06:32:33.123Z";
        let events = parse_transaction_info(399_000_123, &tx_info, ts, None);
        assert_eq!(events.len(), 2);

        assert_eq!(events[0].slot, 399_000_123);
        assert_eq!(events[0].observed_at, ts);
        assert_eq!(events[0].signature, bs58::encode(sig).into_string());
        assert_eq!(events[0].source, None);
        assert_eq!(events[0].coin.instruction, CreateKind::Create);
        assert_eq!(events[0].coin.mint, bs58::encode(mint_v1).into_string());
        assert_eq!(events[0].coin.name, "Pump Classic");
        assert_eq!(events[0].coin.symbol, "PUMP1");
        assert_eq!(events[0].coin.uri, "https://ipfs.io/ipfs/QmClassic111");

        assert_eq!(events[1].slot, 399_000_123);
        assert_eq!(events[1].coin.instruction, CreateKind::CreateV2);
        assert_eq!(events[1].coin.mint, bs58::encode(mint_v2).into_string());
        assert_eq!(events[1].coin.name, "Pump V2 Token 🚀");
        assert_eq!(events[1].coin.symbol, "PUMP2");
        assert_eq!(events[1].coin.uri, "https://ipfs.io/ipfs/QmV2Token222");
    }

    #[test]
    fn parses_cpi_inner_instruction_with_alt_accounts_and_ignores_anchor_event_cpi() {
        let router_program = [44u8; 32];
        let mint_in_writable_alt = [55u8; 32];
        let sig = [77u8; 64];

        let mut minimal_v2_trailing = vec![88u8; 32];
        minimal_v2_trailing.push(0);
        let cpi_create_v2_data = build_create_ix_data(
            CREATE_V2_DISCRIMINATOR,
            "Bundled Coin",
            "BNDL",
            "https://arweave.net/bundled-meta.json",
            &minimal_v2_trailing,
        );

        let mut anchor_event_cpi_data = vec![228, 69, 165, 46, 81, 203, 154, 29];
        anchor_event_cpi_data.extend_from_slice(&CREATE_EVENT_DISCRIMINATOR);

        let tx_info = SubscribeUpdateTransactionInfo {
            signature: sig.to_vec(),
            is_vote: false,
            transaction: Some(Transaction {
                signatures: vec![sig.to_vec()],
                message: Some(Message {
                    header: None,
                    account_keys: vec![router_program.to_vec()],
                    recent_blockhash: vec![0u8; 32],
                    instructions: vec![CompiledInstruction {
                        program_id_index: 0,
                        accounts: vec![1, 2],
                        data: vec![1, 2, 3],
                    }],
                    versioned: true,
                    address_table_lookups: vec![],
                    config: None,
                }),
            }),
            meta: Some(TransactionStatusMeta {
                err: None,
                loaded_writable_addresses: vec![mint_in_writable_alt.to_vec()],
                loaded_readonly_addresses: vec![PUMP_PROGRAM_ID.to_vec()],
                inner_instructions: vec![InnerInstructions {
                    index: 0,
                    instructions: vec![
                        InnerInstruction {
                            program_id_index: 2,
                            accounts: vec![1],
                            data: cpi_create_v2_data,
                            stack_height: Some(2),
                        },
                        InnerInstruction {
                            program_id_index: 2,
                            accounts: vec![1],
                            data: anchor_event_cpi_data,
                            stack_height: Some(3),
                        },
                    ],
                }],
                ..Default::default()
            }),
            index: 1,
        };

        let events = parse_transaction_info(
            400_555_999,
            &tx_info,
            "2026-12-14T06:32:33.456Z",
            Some("provider_a"),
        );
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].source.as_deref(), Some("provider_a"));
        assert_eq!(events[0].coin.instruction, CreateKind::CreateV2);
        assert_eq!(
            events[0].coin.mint,
            bs58::encode(mint_in_writable_alt).into_string()
        );
        assert_eq!(events[0].coin.name, "Bundled Coin");
        assert_eq!(events[0].coin.symbol, "BNDL");
        assert_eq!(events[0].coin.uri, "https://arweave.net/bundled-meta.json");
    }

    #[test]
    fn skips_failed_transactions() {
        let mint = [11u8; 32];
        let sig = [22u8; 64];
        let ix_data = build_create_ix_data(
            CREATE_DISCRIMINATOR,
            "Failed Coin",
            "FAIL",
            "https://example.com/fail.json",
            &[0u8; 32],
        );

        let tx_info = SubscribeUpdateTransactionInfo {
            signature: sig.to_vec(),
            is_vote: false,
            transaction: Some(Transaction {
                signatures: vec![sig.to_vec()],
                message: Some(Message {
                    account_keys: vec![PUMP_PROGRAM_ID.to_vec(), mint.to_vec()],
                    instructions: vec![CompiledInstruction {
                        program_id_index: 0,
                        accounts: vec![1],
                        data: ix_data,
                    }],
                    ..Default::default()
                }),
            }),
            meta: Some(TransactionStatusMeta {
                err: Some(TransactionError { err: vec![1] }),
                ..Default::default()
            }),
            index: 0,
        };

        assert!(
            parse_transaction_info(123, &tx_info, "2026-12-14T00:00:00.000Z", None).is_empty()
        );
    }

    #[test]
    fn parse_logs_notification_handles_create_create_v2_and_token2022_fallback() {
        let mint1 = [15u8; 32];
        let mint2 = [25u8; 32];
        let mint3 = [35u8; 32];
        let b64_create = build_create_event_b64(
            "Classic WS",
            "CWS",
            "https://ipfs.io/ipfs/classic",
            mint1,
            None,
        );
        let b64_v2_labeled = build_create_event_b64(
            "V2 Labeled",
            "V2L",
            "https://ipfs.io/ipfs/v2l",
            mint2,
            None,
        );
        let b64_v2_token2022 = build_create_event_b64(
            "V2 Unlabeled",
            "V2U",
            "https://ipfs.io/ipfs/v2u",
            mint3,
            Some(TOKEN_2022_PROGRAM_ID),
        );

        let logs = vec![
            format!("Program {PUMP_PROGRAM_ID_STR} invoke [1]"),
            "Program log: Instruction: Create".to_owned(),
            format!("Program data: {b64_create}"),
            // Duplicate Program data for same mint in same tx should be deduplicated
            format!("Program data: {b64_create}"),
            format!("Program {PUMP_PROGRAM_ID_STR} success"),
            format!("Program {PUMP_PROGRAM_ID_STR} invoke [2]"),
            "Program log: Instruction: CreateV2".to_owned(),
            format!("Program data: {b64_v2_labeled}"),
            format!("Program {PUMP_PROGRAM_ID_STR} success"),
            // Unlabeled frame falls back to TOKEN_2022_PROGRAM_ID at pos + 168..pos + 200
            format!("Program data: {b64_v2_token2022}"),
            // Invalid / non-matching log lines must be safely ignored
            "Program data: !!!not_base64!!!".to_owned(),
            "Program data: AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA".to_owned(),
        ];

        let events = parse_logs_notification(
            410_000_001,
            "SigLogs111",
            &logs,
            "2026-12-14T06:40:00.000Z",
            Some("publicnode-ws"),
        );

        assert_eq!(events.len(), 3);
        assert_eq!(events[0].slot, 410_000_001);
        assert_eq!(events[0].signature, "SigLogs111");
        assert_eq!(events[0].source.as_deref(), Some("publicnode-ws"));
        assert_eq!(events[0].coin.mint, bs58::encode(mint1).into_string());
        assert_eq!(events[0].coin.name, "Classic WS");
        assert_eq!(events[0].coin.symbol, "CWS");
        assert_eq!(events[0].coin.instruction, CreateKind::Create);

        assert_eq!(events[1].coin.mint, bs58::encode(mint2).into_string());
        assert_eq!(events[1].coin.instruction, CreateKind::CreateV2);

        assert_eq!(events[2].coin.mint, bs58::encode(mint3).into_string());
        assert_eq!(events[2].coin.instruction, CreateKind::CreateV2);
    }

    #[test]
    fn parse_logs_notification_frame_rejects_errors_and_non_notifications() {
        let ack = r#"{"jsonrpc":"2.0","result":42,"id":1}"#;
        assert!(parse_logs_notification_frame(ack, "2026-12-14T00:00:00.000Z", None).is_none());

        let failed_tx = r#"{
            "jsonrpc": "2.0",
            "method": "logsNotification",
            "params": {
                "result": {
                    "context": { "slot": 123 },
                    "value": { "signature": "SigFail", "err": {"InstructionError": [0, "Custom"]}, "logs": [] }
                }
            }
        }"#;
        assert!(
            parse_logs_notification_frame(failed_tx, "2026-12-14T00:00:00.000Z", None).is_none()
        );

        let mint = [42u8; 32];
        let b64 = build_create_event_b64("Ok Coin", "OKC", "https://example.com/ok", mint, None);
        let ok_frame = serde_json::json!({
            "jsonrpc": "2.0",
            "method": "logsNotification",
            "params": {
                "result": {
                    "context": { "slot": 410_123_456 },
                    "value": {
                        "signature": "SigOk",
                        "err": null,
                        "logs": [
                            format!("Program {PUMP_PROGRAM_ID_STR} invoke [1]"),
                            "Program log: Instruction: CreateV2",
                            format!("Program data: {b64}"),
                            format!("Program {PUMP_PROGRAM_ID_STR} success"),
                        ]
                    }
                }
            }
        })
        .to_string();

        let parsed =
            parse_logs_notification_frame(&ok_frame, "2026-12-14T06:41:00.123Z", None).unwrap();
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].slot, 410_123_456);
        assert_eq!(parsed[0].coin.mint, bs58::encode(mint).into_string());
        assert_eq!(parsed[0].coin.instruction, CreateKind::CreateV2);
    }

    #[test]
    fn coin_event_jsonl_schema_matches_single_and_multi_source() {
        let coin = NewCoin {
            mint: "Mint111".to_owned(),
            name: "Demo".to_owned(),
            symbol: "DEMO".to_owned(),
            uri: "https://example.com/meta.json".to_owned(),
            instruction: CreateKind::CreateV2,
        };

        let single = CoinEvent {
            slot: 42,
            observed_at: "2026-12-14T06:32:33.123Z".to_owned(),
            signature: "Sig111".to_owned(),
            source: None,
            pre_exec: false,
            coin: coin.clone(),
        };
        assert_eq!(
            serde_json::to_string(&single).unwrap(),
            r#"{"slot":42,"observed_at":"2026-12-14T06:32:33.123Z","signature":"Sig111","coin":{"mint":"Mint111","name":"Demo","symbol":"DEMO","uri":"https://example.com/meta.json","instruction":"create_v2"}}"#
        );

        let multi = CoinEvent {
            source: Some("publicnode".to_owned()),
            ..single
        };
        assert_eq!(
            serde_json::to_string(&multi).unwrap(),
            r#"{"slot":42,"observed_at":"2026-12-14T06:32:33.123Z","signature":"Sig111","source":"publicnode","coin":{"mint":"Mint111","name":"Demo","symbol":"DEMO","uri":"https://example.com/meta.json","instruction":"create_v2"}}"#
        );
    }
}
