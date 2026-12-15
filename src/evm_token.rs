//! Shared new-token data types used by the EVM pending and log engines.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Launchpad-agnostic new-token fields. Missing fields are omitted from JSON.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NewTokenInfo {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub creator: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_supply: Option<String>,
    /// Launchpad-specific fields that do not have a common slot.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

/// A decoded new-token result from one launchpad adapter.
#[derive(Debug, Clone)]
pub struct DecodedNewToken {
    pub tx_hash: String,
    pub info: NewTokenInfo,
}
