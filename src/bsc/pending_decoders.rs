//! Registry wiring for built-in EVM launchpad decoders.
//!
//! To add another launchpad: implement `PendingLaunchpadDecoder` in its own
//! module, then add the id and constructor here. The pending subscription,
//! reconnect, dedupe and output pipeline in [`crate::bsc::pending`] stays unchanged.

use std::{collections::HashSet, sync::Arc};

use anyhow::{Result, bail};

use crate::bsc::{
    launchpads::fourmeme_pending::FourMemeDecoder, pending::PendingLaunchpadDecoder,
};

/// Launchpad ids currently compiled into the binary.
pub const BUILTIN_LAUNCHPADS: &[&str] = &["fourmeme"];

/// Build the decoder list from CLI values such as
/// `--launchpad fourmeme --launchpad flap` or `--launchpad fourmeme,flap`.
pub fn build_decoders(names: &[String]) -> Result<Vec<Arc<dyn PendingLaunchpadDecoder>>> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();

    for raw in names {
        for name in raw
            .split(',')
            .map(str::trim)
            .filter(|name| !name.is_empty())
        {
            let normalized = name.to_ascii_lowercase();
            if !seen.insert(normalized.clone()) {
                continue;
            }
            match normalized.as_str() {
                "fourmeme" => {
                    out.push(Arc::new(FourMemeDecoder) as Arc<dyn PendingLaunchpadDecoder>)
                }
                other => bail!(
                    "unsupported launchpad '{other}' (built-in: {})",
                    BUILTIN_LAUNCHPADS.join(", ")
                ),
            }
        }
    }

    if out.is_empty() {
        bail!("no launchpad decoders selected");
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_fourmeme_decoder_and_skips_duplicates() {
        let decoders =
            build_decoders(&["fourmeme,fourmeme".to_owned(), " FOURMEME ".to_owned()]).unwrap();
        assert_eq!(decoders.len(), 1);
        assert_eq!(decoders[0].id(), "fourmeme");
    }

    #[test]
    fn rejects_unknown_or_empty_launchpad() {
        assert!(build_decoders(&["unknown".to_owned()]).is_err());
        assert!(build_decoders(&[]).is_err());
        assert!(build_decoders(&[" , ".to_owned()]).is_err());
    }
}
