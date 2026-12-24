//! Plumbing shared by every long-running source task: telemetry emission,
//! shutdown waiting and bounded de-duplication.

use std::{
    collections::{HashSet, VecDeque},
    time::Duration,
};

use tokio::sync::{mpsc, watch};

use crate::core::stats::SourceTelemetryEvent;

pub(crate) fn emit_status(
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

pub(crate) fn emit_raw_event(
    tx: &Option<mpsc::UnboundedSender<SourceTelemetryEvent>>,
    source: &str,
) {
    if let Some(tx) = tx {
        let _ = tx.send(SourceTelemetryEvent::RawEvent {
            source: source.to_owned(),
        });
    }
}

pub(crate) fn emit_rtt(
    tx: &Option<mpsc::UnboundedSender<SourceTelemetryEvent>>,
    source: &str,
    rtt_ms: f64,
) {
    if let Some(tx) = tx {
        let _ = tx.send(SourceTelemetryEvent::RttMs {
            source: source.to_owned(),
            rtt_ms,
        });
    }
}

/// Resolves once the shutdown flag is `true` or its sender has been dropped.
pub(crate) async fn wait_for_shutdown(shutdown: &mut watch::Receiver<bool>) {
    if *shutdown.borrow() {
        return;
    }
    while shutdown.changed().await.is_ok() {
        if *shutdown.borrow() {
            return;
        }
    }
}

/// Sleeps for `duration`; returns `true` if shutdown was requested first.
pub(crate) async fn sleep_or_shutdown(
    duration: Duration,
    shutdown: &mut watch::Receiver<bool>,
) -> bool {
    tokio::select! {
        biased;
        _ = wait_for_shutdown(shutdown) => true,
        _ = tokio::time::sleep(duration) => false,
    }
}

/// Remembers the most recent `capacity` keys so repeats can be dropped.
pub(crate) struct RingDedup<K> {
    capacity: usize,
    queue: VecDeque<K>,
    set: HashSet<K>,
}

impl<K: Eq + std::hash::Hash + Clone> RingDedup<K> {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            queue: VecDeque::with_capacity(capacity),
            set: HashSet::with_capacity(capacity),
        }
    }

    /// Returns `false` if `key` is still remembered, otherwise records it.
    pub(crate) fn insert_if_new(&mut self, key: K) -> bool {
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
