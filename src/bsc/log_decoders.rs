//! Registry wiring for built-in launchpad log decoders.
//!
//! To add another launchpad: implement `LogLaunchpadDecoder` in its module and
//! register the id/constructor here. The subscription, reconnect, filter and
//! output pipeline in [`crate::bsc::logs`] stays unchanged.

use std::collections::HashSet;
use std::sync::Arc;

use anyhow::{Result, bail};

use crate::bsc::{launchpads::fourmeme::FourMemeLogDecoder, logs::LogLaunchpadDecoder};

/// Launchpad ids currently compiled into the binary.
pub const BUILTIN_LAUNCHPADS: &[&str] = &["fourmeme"];

/// Build the log-decoder list from CLI values such as
/// `--launchpad fourmeme --launchpad other` or `--launchpad fourmeme,other`.
pub fn build_log_decoders(names: &[String]) -> Result<Vec<Arc<dyn LogLaunchpadDecoder>>> {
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
                    out.push(Arc::new(FourMemeLogDecoder) as Arc<dyn LogLaunchpadDecoder>)
                }
                other => bail!(
                    "unsupported launchpad '{other}' (built-in: {})",
                    BUILTIN_LAUNCHPADS.join(", ")
                ),
            }
        }
    }

    if out.is_empty() {
        bail!("no launchpad log decoders selected");
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_fourmeme_log_decoder_and_skips_duplicates() {
        let decoders =
            build_log_decoders(&["fourmeme,fourmeme".to_owned(), " FOURMEME ".to_owned()]).unwrap();
        assert_eq!(decoders.len(), 1);
        assert_eq!(decoders[0].id(), "fourmeme");
    }

    #[test]
    fn rejects_unknown_or_empty_launchpad() {
        assert!(build_log_decoders(&["unknown".to_owned()]).is_err());
        assert!(build_log_decoders(&[]).is_err());
        assert!(build_log_decoders(&[" , ".to_owned()]).is_err());
    }
}
