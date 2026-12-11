//! Compact acquisition records, separate from local HTTP/export delivery.
use std::time::Duration;

pub(super) fn record(
    backend: &str,
    key: &str,
    operation: &str,
    duration: Duration,
    ok: bool,
    bytes: Option<u64>,
    byte_basis: &str,
) {
    let event = serde_json::json!({
        "schema": "agentenv.p2p-acquire.v1",
        "backend": backend,
        "key": key,
        "operation": operation,
        "status": if ok { "ok" } else { "error" },
        "bytes": bytes,
        "byte_basis": byte_basis,
        "duration_ms": duration.as_secs_f64() * 1000.0,
    });
    tracing::info!(target: "agentenv::p2p::acquire", "AENV_P2P_ACQUIRE {}", event);
}
