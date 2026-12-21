//! four.meme launchpad decoder for the generic EVM pending engine.
//!
//! [`FourMemeDecoder`] parses direct `TokenManager2.createToken(bytes, bytes)`
//! calls, derives the token address from four.meme's CREATE2 factory
//! configuration, and maps the result into the generic
//! [`crate::bsc::pending::PendingNewTokenEvent`] shape.

use anyhow::{Context, Result, bail};
use serde_json::Value;
use tiny_keccak::{Hasher, Keccak};

use crate::bsc::{
    launchpads::fourmeme::TOKEN_MANAGER2_ADDRESS,
    pending::PendingLaunchpadDecoder,
    token::{DecodedNewToken, NewTokenInfo},
};

/// `createToken(bytes,bytes)` selector.
pub const CREATE_TOKEN_SELECTOR: [u8; 4] = [0x51, 0x9e, 0xbb, 0x10];

/// four.meme token CREATE2 factory (observed on BSC mainnet).
pub const TOKEN_FACTORY_ADDRESS: &str = "0x6e0c4ba9ce0c901f1bba6af55cd66da3b0443ef1";

/// EIP-1167 minimal-proxy init-code hash used by the token factory.
///
/// Init code:
/// `0x3d602d80600a3d3981f3363d3d373d3d3d363d737330d8865f4b6800b72bdd73e2007833a5d45c945af43d82803e903d91602b57fd5bf3`
pub const TOKEN_INIT_CODE_HASH: &str =
    "0x701a364cab6ae8867f16bae0a17fa0b01fe43e0770fa3655f31a03a54262e134";

/// Decoded `createArg` fields needed for a pending new-token alert.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateArgFields {
    pub request_id: String,
    pub salt: [u8; 32],
    pub name: String,
    pub symbol: String,
    pub total_supply: String,
}

/// four.meme launchpad decoder.
#[derive(Debug, Default, Clone, Copy)]
pub struct FourMemeDecoder;

impl PendingLaunchpadDecoder for FourMemeDecoder {
    fn id(&self) -> &'static str {
        "fourmeme"
    }

    fn decode(&self, tx: &Value) -> Result<Option<DecodedNewToken>> {
        let Some(to) = tx.get("to").and_then(Value::as_str) else {
            return Ok(None);
        };
        if !to.eq_ignore_ascii_case(TOKEN_MANAGER2_ADDRESS) {
            return Ok(None);
        }

        let Some(input) = tx.get("input").and_then(Value::as_str) else {
            return Ok(None);
        };
        let hex = input.strip_prefix("0x").unwrap_or(input);
        if hex
            .get(..8)
            .map(|s| !s.eq_ignore_ascii_case("519ebb10"))
            .unwrap_or(true)
        {
            return Ok(None);
        }

        let fields = decode_create_token_calldata(input).with_context(|| {
            format!("failed to decode pending createToken {:?}", tx.get("hash"))
        })?;
        let tx_hash = tx
            .get("hash")
            .and_then(Value::as_str)
            .context("pending transaction is missing hash")?
            .to_ascii_lowercase();
        let creator = tx
            .get("from")
            .and_then(Value::as_str)
            .context("pending transaction is missing from")?
            .to_ascii_lowercase();
        let token = predict_token_address(&fields.salt)?;

        Ok(Some(DecodedNewToken {
            tx_hash,
            info: NewTokenInfo {
                token: Some(token),
                creator: Some(creator),
                name: Some(fields.name),
                symbol: Some(fields.symbol),
                request_id: Some(fields.request_id),
                total_supply: Some(fields.total_supply),
                extra: Default::default(),
            },
        }))
    }
}

/// Decode `createToken(bytes args, bytes signature)` calldata.
pub fn decode_create_token_calldata(input_hex: &str) -> Result<CreateArgFields> {
    let data = decode_hex(input_hex).context("createToken calldata is not valid hex")?;
    if data.len() < 4 {
        bail!("createToken calldata is too short");
    }
    if data[..4] != CREATE_TOKEN_SELECTOR[..] {
        bail!("calldata selector is not createToken(bytes,bytes)");
    }

    let body = &data[4..];
    let args_offset = read_usize_at(body, 0).context("invalid createToken args offset")?;
    let args = read_dynamic_bytes(body, args_offset).context("invalid createToken args bytes")?;
    decode_create_arg(args)
}

/// Predict four.meme token address with CREATE2(factory, salt, init_code).
pub fn predict_token_address(salt: &[u8; 32]) -> Result<String> {
    let factory = decode_hex(TOKEN_FACTORY_ADDRESS).context("invalid four.meme factory address")?;
    let init_hash =
        decode_hex(TOKEN_INIT_CODE_HASH).context("invalid four.meme token init-code hash")?;
    if factory.len() != 20 || init_hash.len() != 32 {
        bail!("four.meme CREATE2 constants have invalid lengths");
    }

    let mut input = Vec::with_capacity(1 + 20 + 32 + 32);
    input.push(0xff);
    input.extend_from_slice(&factory);
    input.extend_from_slice(salt);
    input.extend_from_slice(&init_hash);
    let digest = keccak256(&input);
    Ok(format!("0x{}", hex_encode(&digest[12..])))
}

fn decode_create_arg(args: &[u8]) -> Result<CreateArgFields> {
    let tuple_start = read_usize_at(args, 0).context("invalid createArg tuple offset")?;
    let tuple_head_end = tuple_start
        .checked_add(5 * 32)
        .context("createArg tuple head overflow")?;
    if args.len() < tuple_head_end {
        bail!("createArg data too short");
    }

    let request_id = read_decimal_at(args, tuple_start)?;
    let salt_word = word_at(args, tuple_start + 32)?;
    let salt: [u8; 32] = salt_word
        .try_into()
        .context("createArg salt is not 32 bytes")?;
    let name_offset = read_usize_at(args, tuple_start + 64)?;
    let symbol_offset = read_usize_at(args, tuple_start + 96)?;
    let total_supply = read_decimal_at(args, tuple_start + 128)?;

    let name = read_dynamic_string(args, tuple_start, name_offset).context("invalid token name")?;
    let symbol =
        read_dynamic_string(args, tuple_start, symbol_offset).context("invalid token symbol")?;

    Ok(CreateArgFields {
        request_id,
        salt,
        name,
        symbol,
        total_supply,
    })
}

fn decode_hex(input: &str) -> Result<Vec<u8>> {
    let trimmed = input.trim();
    let hex = trimmed.strip_prefix("0x").unwrap_or(trimmed);
    if hex.len() % 2 != 0 {
        bail!("hex data has odd length");
    }
    let bytes = hex.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.chunks_exact(2) {
        out.push((hex_nibble(pair[0])? << 4) | hex_nibble(pair[1])?);
    }
    Ok(out)
}

fn hex_nibble(byte: u8) -> Result<u8> {
    match byte {
        b'0'..=b'9' => Ok(byte - b'0'),
        b'a'..=b'f' => Ok(byte - b'a' + 10),
        b'A'..=b'F' => Ok(byte - b'A' + 10),
        _ => bail!("invalid hex digit"),
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn word_at(data: &[u8], offset: usize) -> Result<&[u8]> {
    let end = offset.checked_add(32).context("ABI word offset overflow")?;
    data.get(offset..end)
        .with_context(|| format!("ABI word at offset {offset} is out of bounds"))
}

fn read_usize_at(data: &[u8], offset: usize) -> Result<usize> {
    let word = word_at(data, offset)?;
    if word[..24].iter().any(|&byte| byte != 0) {
        bail!("ABI offset word at offset {offset} is too large");
    }
    let mut value = 0usize;
    for &byte in &word[24..] {
        value = value
            .checked_mul(256)
            .and_then(|v| v.checked_add(usize::from(byte)))
            .context("ABI offset overflows usize")?;
    }
    Ok(value)
}

fn read_decimal_at(data: &[u8], offset: usize) -> Result<String> {
    Ok(word_decimal(word_at(data, offset)?))
}

/// Convert a 32-byte big-endian uint256 to decimal without external bigint deps.
fn word_decimal(word: &[u8]) -> String {
    let mut number = [0u8; 32];
    number.copy_from_slice(word);
    if number.iter().all(|&b| b == 0) {
        return "0".to_owned();
    }

    let mut digits = Vec::with_capacity(78);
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

fn read_dynamic_bytes<'a>(data: &'a [u8], offset: usize) -> Result<&'a [u8]> {
    let len = read_usize_at(data, offset).context("invalid dynamic bytes length")?;
    let start = offset
        .checked_add(32)
        .context("dynamic bytes start overflow")?;
    let end = start
        .checked_add(len)
        .context("dynamic bytes length overflow")?;
    data.get(start..end)
        .with_context(|| format!("dynamic bytes at offset {offset} are out of bounds"))
}

fn read_dynamic_string(data: &[u8], tuple_start: usize, offset: usize) -> Result<String> {
    let absolute = tuple_start
        .checked_add(offset)
        .context("dynamic string offset overflow")?;
    let bytes = read_dynamic_bytes(data, absolute)?;
    String::from_utf8(bytes.to_vec()).context("dynamic string is not valid UTF-8")
}

fn keccak256(data: &[u8]) -> [u8; 32] {
    let mut hasher = Keccak::v256();
    hasher.update(data);
    let mut output = [0u8; 32];
    hasher.finalize(&mut output);
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE_SALT: &str = "b3e67b1b714d5e49deb04edb067a3d2ed6ce4b87ec622e3404e1df14b703d99b";
    const SAMPLE_TOKEN: &str = "0xed7f00d0e5c3390006b2b1b2bac4bffb98a2ffff";
    const SAMPLE_CREATOR: &str = "0xcc5ca4509f67f661146771105f8755721b7ca6fd";

    fn word_u128(value: u128) -> [u8; 32] {
        let mut word = [0u8; 32];
        word[16..].copy_from_slice(&value.to_be_bytes());
        word
    }

    fn build_create_arg(
        request_id: u128,
        salt: &[u8; 32],
        name: &str,
        symbol: &str,
        total_supply: u128,
    ) -> Vec<u8> {
        // The real createArg is a dynamic tuple whose first word points at the
        // tuple head (0x20). The decoder only reads the first five head words.
        let tuple_start = 0x20usize;
        let head_words = 5usize;
        let name_offset = head_words * 32;
        let name_bytes = name.as_bytes();
        let name_padded = (name_bytes.len() + 31) / 32 * 32;
        let symbol_offset = name_offset + 32 + name_padded;
        let symbol_bytes = symbol.as_bytes();
        let symbol_padded = (symbol_bytes.len() + 31) / 32 * 32;

        let mut args = Vec::new();
        args.extend_from_slice(&word_u128(tuple_start as u128));
        args.extend_from_slice(&word_u128(request_id));
        args.extend_from_slice(salt);
        args.extend_from_slice(&word_u128(name_offset as u128));
        args.extend_from_slice(&word_u128(symbol_offset as u128));
        args.extend_from_slice(&word_u128(total_supply));

        args.extend_from_slice(&word_u128(name_bytes.len() as u128));
        args.extend_from_slice(name_bytes);
        args.resize(args.len() + (name_padded - name_bytes.len()), 0);
        args.extend_from_slice(&word_u128(symbol_bytes.len() as u128));
        args.extend_from_slice(symbol_bytes);
        args.resize(args.len() + (symbol_padded - symbol_bytes.len()), 0);
        args
    }

    fn encode_two_bytes_call(args: &[u8], signature: &[u8]) -> Vec<u8> {
        let head = 64usize;
        let args_offset = head;
        let args_padded = (args.len() + 31) / 32 * 32;
        let signature_offset = args_offset + 32 + args_padded;
        let signature_padded = (signature.len() + 31) / 32 * 32;

        let mut out = Vec::new();
        out.extend_from_slice(&CREATE_TOKEN_SELECTOR);
        out.extend_from_slice(&word_u128(args_offset as u128));
        out.extend_from_slice(&word_u128(signature_offset as u128));
        out.extend_from_slice(&word_u128(args.len() as u128));
        out.extend_from_slice(args);
        out.resize(out.len() + (args_padded - args.len()), 0);
        out.extend_from_slice(&word_u128(signature.len() as u128));
        out.extend_from_slice(signature);
        out.resize(out.len() + (signature_padded - signature.len()), 0);
        out
    }

    fn sample_tx() -> Value {
        let salt: [u8; 32] = decode_hex(SAMPLE_SALT).unwrap().try_into().unwrap();
        let args = build_create_arg(
            103_458_090,
            &salt,
            "抖仔",
            "抖仔",
            1_000_000_000_000_000_000_000_000_000,
        );
        let input = encode_two_bytes_call(&args, &[0u8; 65]);
        serde_json::json!({
            "hash": "0x96a6e18d36e90bfea28e38612d292010eeb7274ca4ac0755fd2b3113e5f1c6a2",
            "from": SAMPLE_CREATOR,
            "to": TOKEN_MANAGER2_ADDRESS,
            "input": format!("0x{}", hex_encode(&input))
        })
    }

    #[test]
    fn derives_known_fourmeme_token_from_create2_salt() {
        let salt: [u8; 32] = decode_hex(SAMPLE_SALT).unwrap().try_into().unwrap();
        assert_eq!(predict_token_address(&salt).unwrap(), SAMPLE_TOKEN);
    }

    #[test]
    fn decodes_pending_create_token_transaction() {
        let decoded = FourMemeDecoder
            .decode(&sample_tx())
            .unwrap()
            .expect("four.meme pending createToken should match");
        let info = decoded.info;
        assert_eq!(
            decoded.tx_hash,
            "0x96a6e18d36e90bfea28e38612d292010eeb7274ca4ac0755fd2b3113e5f1c6a2"
        );
        assert_eq!(info.token.as_deref(), Some(SAMPLE_TOKEN));
        assert_eq!(info.creator.as_deref(), Some(SAMPLE_CREATOR));
        assert_eq!(info.name.as_deref(), Some("抖仔"));
        assert_eq!(info.symbol.as_deref(), Some("抖仔"));
        assert_eq!(info.request_id.as_deref(), Some("103458090"));
        assert_eq!(
            info.total_supply.as_deref(),
            Some("1000000000000000000000000000")
        );
    }

    #[test]
    fn ignores_unrelated_transactions() {
        let mut tx = sample_tx();
        tx["to"] = serde_json::json!("0x0000000000000000000000000000000000000001");
        assert!(FourMemeDecoder.decode(&tx).unwrap().is_none());

        let mut tx = sample_tx();
        tx["input"] = serde_json::json!("0x12345678");
        assert!(FourMemeDecoder.decode(&tx).unwrap().is_none());
    }
}
