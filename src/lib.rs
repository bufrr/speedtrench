pub mod bsc;
pub mod chain;
pub mod evm_logs;
pub mod evm_pending;
pub mod evm_token;
pub mod fourmeme;
pub mod fourmeme_pending;
pub mod geyser;
pub mod gmgn;
pub mod log_decoders;
pub mod okx;
pub mod pending_decoders;
pub mod proxy;
pub mod pump;
pub mod report;
pub mod shred;
pub mod shred_compare;
pub mod stats;

use std::{
    fs::{File, OpenOptions},
    io::{BufWriter, Write},
    path::Path,
};

use anyhow::{Context, Result};
use chrono::{SecondsFormat, Utc};

/// Ensure a default rustls CryptoProvider (`ring`) is installed once per process.
///
/// Both `tonic` (`tls-ring`) and `tokio-tungstenite` (`rustls-tls-webpki-roots`)
/// use `rustls` 0.23; explicitly installing the `ring` provider avoids panics if
/// multiple providers are linked in the dependency graph.
pub fn init_crypto_provider() {
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
}

/// Current UTC wall-clock timestamp as `(unix_millis, rfc3339_millis_utc)`.
pub fn now_utc() -> (i64, String) {
    let now = Utc::now();
    (
        now.timestamp_millis(),
        now.to_rfc3339_opts(SecondsFormat::Millis, true),
    )
}

/// Current UTC wall-clock timestamp formatted as RFC3339 with millisecond precision (`...Z`).
pub fn now_rfc3339_millis() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// Return trimmed `value` when non-empty, otherwise fall back to `default`.
pub fn non_empty_or<'a>(value: &'a str, default: &'a str) -> &'a str {
    let trimmed = value.trim();
    if trimmed.is_empty() { default } else { trimmed }
}

/// Convert an optional raw string (e.g. from CLI/env) to `Option<PathBuf>`, treating
/// empty or whitespace-only values as `None`.
pub fn optional_non_empty_path(value: Option<&str>) -> Option<std::path::PathBuf> {
    value
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(std::path::PathBuf::from)
}

/// Return trimmed non-empty `Option<&str>`, treating empty/whitespace values as `None`.
pub fn optional_non_empty_str(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|s| !s.is_empty())
}

/// Wait until either `SIGINT` (Ctrl+C) or Unix `SIGTERM` (e.g. `docker compose stop`) arrives.
///
/// Pin this future once outside event loops so signal handlers are registered only once.
pub async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut sigterm) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = sigterm.recv() => {}
                }
            }
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Buffered append-only JSONL file writer that creates parent directories on open.
pub struct JsonlWriter {
    writer: BufWriter<File>,
}

impl JsonlWriter {
    pub fn open_append(path: &Path) -> Result<Self> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("failed to create log directory {}", parent.display()))?;
        }
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .with_context(|| format!("failed to open log file {}", path.display()))?;
        Ok(Self {
            writer: BufWriter::new(file),
        })
    }

    pub fn write_line(&mut self, line: &str) -> Result<()> {
        writeln!(self.writer, "{line}")?;
        self.writer.flush()?;
        Ok(())
    }
}
