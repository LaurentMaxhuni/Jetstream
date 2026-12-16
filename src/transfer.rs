//! Shared, per-download application-layer pacing and transfer counters.
use anyhow::{ensure, Result};
use std::sync::{Mutex, atomic::{AtomicBool, AtomicU64, Ordering}};
use std::time::Duration;
use tokio::time::{Instant, sleep_until};

pub struct Transfer {
    rate: u64,
    next: Mutex<Instant>,
    received: AtomicU64,
    completed: AtomicU64,
    total: AtomicU64,
}

#[derive(Debug, Clone, Copy)]
pub struct Snapshot {
    pub received: u64,
    pub completed: u64,
    /// Zero means unknown (or an empty file).
    pub total: u64,
}

impl Transfer {
    /// A zero rate disables pacing. Rate is measured in bytes per second.
    pub fn new(rate: u64) -> Self {
        Self { rate, next: Mutex::new(Instant::now()), received: AtomicU64::new(0),
            completed: AtomicU64::new(0), total: AtomicU64::new(0) }
    }
    pub fn snapshot(&self) -> Snapshot {
        Snapshot { received: self.received.load(Ordering::Relaxed),
            completed: self.completed.load(Ordering::Relaxed), total: self.total.load(Ordering::Relaxed) }
    }
    pub(crate) fn record_received(&self, n: u64) { self.received.fetch_add(n, Ordering::Relaxed); }
    pub(crate) fn add_completed(&self, n: u64) { self.completed.fetch_add(n, Ordering::Relaxed); }
    pub(crate) fn set_completed(&self, n: u64) { self.completed.store(n, Ordering::Relaxed); }
    pub(crate) fn reset_completed(&self) { self.set_completed(0); }
    pub(crate) fn set_total(&self, n: u64) { self.total.store(n, Ordering::Relaxed); }
    pub(crate) async fn pace(&self, bytes: u64, cancel: &AtomicBool) -> Result<()> {
        if self.rate == 0 { return Ok(()); }
        let deadline = {
            let mut next = self.next.lock().unwrap_or_else(|e| e.into_inner());
            let start = (*next).max(Instant::now());
            *next = start + Duration::from_secs_f64(bytes as f64 / self.rate as f64);
            *next
        };
        loop {
            ensure!(!cancel.load(Ordering::Relaxed), "Download interrupted");
            let now = Instant::now();
            if now >= deadline { return Ok(()); }
            sleep_until(deadline.min(now + Duration::from_millis(100))).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn shared_pacing_accounts_for_both_workers() {
        let transfer = Transfer::new(10_000);
        let cancel = AtomicBool::new(false);
        let start = Instant::now();
        let (a,b) = tokio::join!(transfer.pace(1000, &cancel), transfer.pace(1000, &cancel));
        a.unwrap(); b.unwrap();
        assert!(start.elapsed() >= Duration::from_millis(190));
    }
}
