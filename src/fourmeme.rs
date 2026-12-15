//! four.meme `TokenCreate` log decoder for the generic EVM logs engine.
//!
//! The generic subscription/filter/reconnect logic lives in
//! [`crate::evm_logs`]. This module only adapts four.meme's TokenManager2
//! `TokenCreate` log format into [`crate::evm_token::NewTokenInfo`].

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{
    evm_logs::{LogFilterSpec, LogLaunchpadDecoder},
    evm_token::{DecodedNewToken, NewTokenInfo},
};

/// TokenManager2 (V2) on BNB Smart Chain: current four.meme creation/trading contract.
pub const TOKEN_MANAGER2_ADDRESS: &str = "0x5c952063c7fc8610ffdb798152d69f0b9550762b";

/// `TokenManager` (V1), only for tokens created before 2024-09-05.
pub const TOKEN_MANAGER1_ADDRESS: &str = "0xec4549cadce5da21df6e6422d448034b5233bfbc";

/// `keccak256("TokenCreate(address,address,uint256,string,string,uint256,uint256,uint256)")`.
pub const TOKEN_CREATE_TOPIC: &str =
    "0x396d5e902b675b032348d3d2e9517ee8f0c4a926603fbc075d3d282ff00cad20";

/// TokenCreate event fields decoded from the official V2 lite ABI.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenCreateEvent {
    pub creator: String,
    pub token: String,
    /// Decimal string: `requestId` is a uint256, so do not round-trip it through JSON numbers.
    pub request_id: String,
    pub name: String,
    pub symbol: String,
    /// Decimal string (uint256), usually 1_000_000_000 * 10^18.
    pub total_supply: String,
    /// Decimal string (uint256, usually a millisecond timestamp or 0).
    pub launch_time: String,
    /// Decimal string (uint256).
    pub launch_fee: String,
}

/// four.meme log decoder.
#[derive(Debug, Default, Clone, Copy)]
pub struct FourMemeLogDecoder;

impl LogLaunchpadDecoder for FourMemeLogDecoder {
    fn id(&self) -> &'static str {
        "fourmeme"
    }

    fn filter(&self) -> LogFilterSpec {
        LogFilterSpec {
            addresses: vec![TOKEN_MANAGER2_ADDRESS.to_owned()],
            topics: vec![TOKEN_CREATE_TOPIC.to_owned()],
        }
    }

    fn decode(&self, log: &Value) -> Result<Option<DecodedNewToken>> {
        let Some(address) = log.get("address").and_then(Value::as_str) else {
            return Ok(None);
        };
        if !address.eq_ignore_ascii_case(TOKEN_MANAGER2_ADDRESS) {
            return Ok(None);
        }

        let Some(topics) = log.get("topics").and_then(Value::as_array) else {
            return Ok(None);
        };
        let Some(topic0) = topics.first().and_then(Value::as_str) else {
            return Ok(None);
        };
        if !topic0.eq_ignore_ascii_case(TOKEN_CREATE_TOPIC) {
            return Ok(None);
        }

        let data = log
            .get("data")
            .and_then(Value::as_str)
            .context("TokenCreate log is missing data")?;
        let token_create = decode_token_create_data(data)?;
        let tx_hash = log
            .get("transactionHash")
            .and_then(Value::as_str)
            .context("TokenCreate log is missing transactionHash")?
            .to_ascii_lowercase();

        let mut info = NewTokenInfo {
            token: Some(token_create.token),
            creator: Some(token_create.creator),
            name: Some(token_create.name),
            symbol: Some(token_create.symbol),
            request_id: Some(token_create.request_id),
            total_supply: Some(token_create.total_supply),
            extra: Default::default(),
        };
        info.extra.insert(
            "launch_time".to_owned(),
            Value::String(token_create.launch_time),
        );
        info.extra.insert(
            "launch_fee".to_owned(),
            Value::String(token_create.launch_fee),
        );

        Ok(Some(DecodedNewToken { tx_hash, info }))
    }
}

/// Decode a `TokenCreate` event `data` field (no indexed args) into its fields.
pub fn decode_token_create_data(data_hex: &str) -> Result<TokenCreateEvent> {
    let data = decode_hex(data_hex).context("TokenCreate data is not valid hex")?;
    if data.len() < 8 * 32 {
        bail!(
            "TokenCreate data too short: {} bytes (need at least 256)",
            data.len()
        );
    }

    let creator = word_address(&data, 0)?;
    let token = word_address(&data, 1)?;
    let request_id = word_decimal(&data, 2);
    let name_offset = word_usize(&data, 3)?;
    let symbol_offset = word_usize(&data, 4)?;
    let total_supply = word_decimal(&data, 5);
    let launch_time = word_decimal(&data, 6);
    let launch_fee = word_decimal(&data, 7);

    let name = dynamic_string(&data, name_offset).context("failed to decode TokenCreate name")?;
    let symbol =
        dynamic_string(&data, symbol_offset).context("failed to decode TokenCreate symbol")?;

    Ok(TokenCreateEvent {
        creator,
        token,
        request_id,
        name,
        symbol,
        total_supply,
        launch_time,
        launch_fee,
    })
}

fn decode_hex(input: &str) -> Result<Vec<u8>> {
    let trimmed = input.trim();
    let s = trimmed.strip_prefix("0x").unwrap_or(trimmed);
    if s.len() % 2 != 0 {
        bail!("hex data has odd length {}", s.len());
    }
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.chunks_exact(2) {
        let hi = hex_nibble(pair[0]).context("invalid hex digit")?;
        let lo = hex_nibble(pair[1]).context("invalid hex digit")?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn word(data: &[u8], index: usize) -> Result<&[u8]> {
    let start = index.checked_mul(32).context("ABI word index overflow")?;
    let end = start.checked_add(32).context("ABI word offset overflow")?;
    data.get(start..end)
        .with_context(|| format!("ABI data too short for word {index}"))
}

fn word_address(data: &[u8], index: usize) -> Result<String> {
    let w = word(data, index)?;
    if w[..12].iter().any(|&b| b != 0) {
        bail!("ABI address word {index} has non-zero high bytes");
    }
    let mut out = String::with_capacity(42);
    out.push_str("0x");
    for byte in &w[12..] {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    Ok(out)
}

/// Convert a 32-byte big-endian uint256 to a decimal string without external bigint deps.
fn word_decimal(data: &[u8], index: usize) -> String {
    let Ok(w) = word(data, index) else {
        return String::new();
    };
    let mut number = [0u8; 32];
    number.copy_from_slice(w);
    if number.iter().all(|&b| b == 0) {
        return "0".to_owned();
    }

    let mut digits = Vec::with_capacity(78); // ceil(256 / log2(10)) = 78
    while number.iter().any(|&b| b != 0) {
        let mut remainder: u16 = 0;
        for byte in &mut number {
            let current = (remainder << 8) | u16::from(*byte);
            *byte = (current / 10) as u8;
            remainder = current % 10;
        }
        digits.push(b'0' + remainder as u8);
    }
    digits.reverse();
    String::from_utf8(digits).unwrap_or_else(|_| "0".to_owned())
}

fn word_usize(data: &[u8], index: usize) -> Result<usize> {
    let w = word(data, index)?;
    if w[..24].iter().any(|&b| b != 0) {
        bail!("ABI offset word {index} is too large");
    }
    let mut value = 0usize;
    for &byte in &w[24..] {
        value = value
            .checked_mul(256)
            .and_then(|v| v.checked_add(usize::from(byte)))
            .context("ABI offset word overflows usize")?;
    }
    Ok(value)
}

fn dynamic_string(data: &[u8], offset: usize) -> Result<String> {
    if offset % 32 != 0 {
        bail!("dynamic string offset {offset} is not 32-byte aligned");
    }
    let len = word_usize(data, offset / 32)
        .with_context(|| format!("invalid dynamic string length at offset {offset}"))?;
    let start = offset
        .checked_add(32)
        .context("dynamic string data offset overflow")?;
    let end = start
        .checked_add(len)
        .context("dynamic string length overflow")?;
    let bytes = data
        .get(start..end)
        .with_context(|| format!("dynamic string at offset {offset} is out of bounds"))?;
    String::from_utf8(bytes.to_vec()).context("dynamic string is not valid UTF-8")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const SAMPLE_DATA: &str = "0x000000000000000000000000811e57757cc77617268d83d6282e3df47a73b12400000000000000000000000063a1beb8d43b67f940159f6795282ae787aaffff00000000000000000000000000000000000000000000000000000000062aa50f000000000000000000000000000000000000000000000000000000000000010000000000000000000000000000000000000000000000000000000000000001400000000000000000000000000000000000000000033b2e3c9fd0803ce80000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000084d6f6e6f6c69746800000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000044d4f4e4f00000000000000000000000000000000000000000000000000000000";

    fn sample_log() -> Value {
        json!({
            "address": TOKEN_MANAGER2_ADDRESS,
            "topics": [TOKEN_CREATE_TOPIC],
            "data": SAMPLE_DATA,
            "blockNumber": "0x84d8d65",
            "blockHash": "0x6c2722ee4df200ea371ece829e008cc2146ac1e165494a3d4092ce58383c8fa9",
            "transactionHash": "0x452cab854b68b6989bdad29c71b793d2d5380c673eb8bcc8d234d57a17543454",
            "logIndex": "0x327",
            "removed": false
        })
    }

    #[test]
    fn filter_targets_token_manager2_and_token_create_topic() {
        let filter = FourMemeLogDecoder.filter();
        assert_eq!(filter.addresses, vec![TOKEN_MANAGER2_ADDRESS.to_owned()]);
        assert_eq!(filter.topics, vec![TOKEN_CREATE_TOPIC.to_owned()]);
    }

    #[test]
    fn decodes_real_token_create_payload() {
        let event = decode_token_create_data(SAMPLE_DATA).unwrap();
        assert_eq!(event.creator, "0x811e57757cc77617268d83d6282e3df47a73b124");
        assert_eq!(event.token, "0x63a1beb8d43b67f940159f6795282ae787aaffff");
        assert_eq!(event.request_id, "103458063");
        assert_eq!(event.name, "Monolith");
        assert_eq!(event.symbol, "MONO");
        assert_eq!(event.total_supply, "1000000000000000000000000000");
        assert_eq!(event.launch_time, "0");
        assert_eq!(event.launch_fee, "0");
    }

    #[test]
    fn decodes_token_create_log_into_generic_info() {
        let decoded = FourMemeLogDecoder.decode(&sample_log()).unwrap().unwrap();
        assert_eq!(
            decoded.tx_hash,
            "0x452cab854b68b6989bdad29c71b793d2d5380c673eb8bcc8d234d57a17543454"
        );
        assert_eq!(decoded.info.name.as_deref(), Some("Monolith"));
        assert_eq!(decoded.info.symbol.as_deref(), Some("MONO"));
        assert_eq!(
            decoded.info.token.as_deref(),
            Some("0x63a1beb8d43b67f940159f6795282ae787aaffff")
        );
        assert_eq!(decoded.info.extra["launch_time"], json!("0"));
        assert_eq!(decoded.info.extra["launch_fee"], json!("0"));
    }

    #[test]
    fn ignores_wrong_topic_and_wrong_contract() {
        let mut wrong_topic = sample_log();
        wrong_topic["topics"] = json!(["0x"]);
        assert!(FourMemeLogDecoder.decode(&wrong_topic).unwrap().is_none());

        let mut wrong_contract = sample_log();
        wrong_contract["address"] = json!("0x0000000000000000000000000000000000000001");
        assert!(
            FourMemeLogDecoder
                .decode(&wrong_contract)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn formats_u256() {
        let mut data = vec![0u8; 32];
        data[31] = 255;
        assert_eq!(word_decimal(&data, 0), "255");
    }
}
