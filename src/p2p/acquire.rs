//! Compact acquisition records, separate from local HTTP/export delivery.
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Instant;

static CLOCK_ORIGIN: OnceLock<Instant> = OnceLock::new();
static CLOCK_ID: OnceLock<String> = OnceLock::new();

/// One clock domain per process lifetime; never merge clocks across restarts.
pub(super) struct AcquisitionTimer {
    started_ns: u64,
}

fn monotonic_ns() -> u64 {
    CLOCK_ORIGIN.get_or_init(Instant::now).elapsed().as_nanos() as u64
}

impl AcquisitionTimer {
    pub(super) fn start() -> Self {
        CLOCK_ID.get_or_init(|| uuid::Uuid::now_v7().to_string());
        Self {
            started_ns: monotonic_ns(),
        }
    }

    pub(super) fn finish(self) -> AcquisitionInterval {
        AcquisitionInterval {
            start_ns: self.started_ns,
            end_ns: monotonic_ns(),
        }
    }
}

pub(super) struct AcquisitionInterval {
    start_ns: u64,
    end_ns: u64,
}

type ByteCounter = tokio::sync::Mutex<Option<u64>>;
type ObservationMap = Mutex<HashMap<String, Weak<ByteCounter>>>;

/// Concurrent downloads of one blob share a verified-byte high-water mark.
/// Sampling, not downloading, holds the counter lock. A new idle group takes
/// a fresh baseline so old cache contents cannot be counted as new traffic.
#[derive(Default)]
pub(super) struct DownloadObservations(Arc<ObservationMap>);

pub(super) struct DownloadObservation {
    pub(super) counter: Arc<ByteCounter>,
    registry: Arc<ObservationMap>,
    key: String,
}

impl DownloadObservation {
    pub(super) fn growth(counter: &mut Option<u64>, after: Option<u64>) -> Option<u64> {
        let bytes = (*counter)
            .zip(after)
            .map(|(before, after)| after.saturating_sub(before));
        if let Some(after) = after {
            *counter = Some((*counter).unwrap_or(after).max(after));
        }
        bytes
    }
}

impl DownloadObservations {
    pub(super) fn lease(&self, key: String) -> DownloadObservation {
        let mut registry = self.0.lock().unwrap();
        let counter = registry
            .get(&key)
            .and_then(Weak::upgrade)
            .unwrap_or_else(|| {
                let counter = Arc::new(tokio::sync::Mutex::new(None));
                registry.insert(key.clone(), Arc::downgrade(&counter));
                counter
            });
        DownloadObservation {
            counter,
            registry: self.0.clone(),
            key,
        }
    }
}

impl Drop for DownloadObservation {
    fn drop(&mut self) {
        let mut registry = self.registry.lock().unwrap();
        if Arc::strong_count(&self.counter) == 1 {
            registry.remove(&self.key);
        }
    }
}

pub(super) fn record(
    backend: &str,
    key: &str,
    operation: &str,
    interval: AcquisitionInterval,
    ok: bool,
    bytes: Option<u64>,
    byte_basis: &str,
) {
    let event = serde_json::json!({
        "schema": "agentenv.p2p-acquire.v2",
        "clock_id": CLOCK_ID.get().expect("acquisition clock initialized"),
        "start_ns": interval.start_ns,
        "end_ns": interval.end_ns,
        "backend": backend,
        "key": key,
        "operation": operation,
        "status": if ok { "ok" } else { "error" },
        "bytes": bytes,
        "byte_basis": byte_basis,
        "duration_ms": (interval.end_ns - interval.start_ns) as f64 / 1_000_000.0,
    });
    tracing::info!(target: "agentenv::p2p::acquire", "AENV_P2P_ACQUIRE {}", event);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn concurrent_blob_samples_count_growth_once_and_reset_after_idle() {
        let registry = DownloadObservations::default();
        let a = registry.lease("blob".to_owned());
        let b = registry.lease("blob".to_owned());
        assert!(Arc::ptr_eq(&a.counter, &b.counter));
        let mut counter = a.counter.try_lock().unwrap();
        *counter = Some(10);
        assert_eq!(
            DownloadObservation::growth(&mut counter, Some(100)),
            Some(90)
        );
        assert_eq!(
            DownloadObservation::growth(&mut counter, Some(100)),
            Some(0)
        );
        assert_eq!(
            DownloadObservation::growth(&mut counter, Some(150)),
            Some(50)
        );
        assert_eq!(DownloadObservation::growth(&mut counter, None), None);
        assert_eq!(*counter, Some(150));
        drop(counter);
        drop(a);
        assert_eq!(registry.0.lock().unwrap().len(), 1);
        drop(b);
        assert!(registry.0.lock().unwrap().is_empty());
        let next = registry.lease("blob".to_owned());
        assert!(next.counter.try_lock().unwrap().is_none());
    }

    #[test]
    fn acquisition_intervals_share_one_monotonic_origin() {
        let a = AcquisitionTimer::start();
        let b = AcquisitionTimer::start();
        let a = a.finish();
        let b = b.finish();
        assert!(a.start_ns <= b.start_ns);
        assert!(b.start_ns <= a.end_ns);
        assert!(a.end_ns <= b.end_ns);
    }
}
