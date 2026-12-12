//! Opt-in read-source diagnostics. These probes deliberately change neither
//! cache policy nor data routing and should be disabled for performance runs.

pub fn enabled() -> bool {
    std::env::var("AENV_LAYER_READ_DIAGNOSTICS").as_deref() == Ok("1")
}

pub fn record(mut event: serde_json::Value) {
    if !enabled() {
        return;
    }
    event["schema"] = "agentenv.layer-read-diagnostic.v1".into();
    tracing::info!("AENV_LAYER_DIAGNOSTIC {}", event);
}
