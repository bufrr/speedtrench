use std::fmt;

use anyhow::{Result, bail};
use clap::ValueEnum;
use serde::{Deserialize, Serialize};

/// Supported blockchain targets for `speedtrench`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Chain {
    #[default]
    Sol,
    Bsc,
}

impl Chain {
    pub const fn slug(self) -> &'static str {
        match self {
            Self::Sol => "sol",
            Self::Bsc => "bsc",
        }
    }

    pub const fn okx_chain_id(self) -> &'static str {
        match self {
            Self::Sol => "501",
            Self::Bsc => "56",
        }
    }

    pub const fn gmgn_chain(self) -> &'static str {
        self.slug()
    }

    pub const fn is_evm(self) -> bool {
        match self {
            Self::Sol => false,
            Self::Bsc => true,
        }
    }

    /// Validate and normalize a token address for this chain:
    /// - Solana: base58-encoded 32-byte pubkey, preserving exact case.
    /// - EVM (BSC): `0x` + 40 ASCII hex digits, normalized to lowercase so all feeds pair cleanly.
    pub fn normalize_token_address(self, raw: &str) -> Option<String> {
        let trimmed = raw.trim();
        match self {
            Self::Sol => is_valid_solana_pubkey(trimmed).then(|| trimmed.to_owned()),
            Self::Bsc => normalize_evm_address(trimmed),
        }
    }
}

impl fmt::Display for Chain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.slug())
    }
}

/// Custom clap value parser so empty env vars (e.g. `SPEEDTRENCH_CHAIN=`) default cleanly to `sol`.
pub fn parse_chain_or_default(raw: &str) -> Result<Chain> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(Chain::Sol);
    }
    match trimmed.to_ascii_lowercase().as_str() {
        "sol" | "solana" => Ok(Chain::Sol),
        "bsc" | "bnb" => Ok(Chain::Bsc),
        other => bail!("invalid chain '{other}' (expected sol or bsc)"),
    }
}

pub fn is_valid_solana_pubkey(candidate: &str) -> bool {
    if !(32..=44).contains(&candidate.len()) {
        return false;
    }
    bs58::decode(candidate)
        .into_vec()
        .map(|bytes| bytes.len() == 32)
        .unwrap_or(false)
}

pub fn normalize_evm_address(candidate: &str) -> Option<String> {
    let trimmed = candidate.trim();
    if trimmed.len() == 42
        && (trimmed.starts_with("0x") || trimmed.starts_with("0X"))
        && trimmed[2..].bytes().all(|b| b.is_ascii_hexdigit())
    {
        Some(format!("0x{}", trimmed[2..].to_ascii_lowercase()))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_solana_and_evm_addresses_strictly() {
        let sol_mint = bs58::encode([7u8; 32]).into_string();
        assert_eq!(
            Chain::Sol.normalize_token_address(&sol_mint).as_deref(),
            Some(sol_mint.as_str())
        );
        assert_eq!(
            Chain::Sol.normalize_token_address("0x06c7aab740eab3f24acbc1137977ce3ac21b7777"),
            None
        );

        assert_eq!(
            Chain::Bsc
                .normalize_token_address("0x06C7aaB740eab3F24acbc1137977ce3ac21b7777")
                .as_deref(),
            Some("0x06c7aab740eab3f24acbc1137977ce3ac21b7777")
        );
        assert_eq!(Chain::Bsc.normalize_token_address(&sol_mint), None);
        assert_eq!(Chain::Bsc.normalize_token_address("0x1234"), None);
    }

    #[test]
    fn parses_chain_names_and_empty_default() {
        assert_eq!(parse_chain_or_default("").unwrap(), Chain::Sol);
        assert_eq!(parse_chain_or_default("sol").unwrap(), Chain::Sol);
        assert_eq!(parse_chain_or_default("BSC").unwrap(), Chain::Bsc);
        assert!(parse_chain_or_default("eth").is_err());
    }
}
