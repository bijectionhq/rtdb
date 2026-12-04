use std::sync::OnceLock;

use serde_json::Value;

pub trait DiagnosticTrace: Send + Sync {
    fn enabled(&self) -> bool;
    fn record(&self, event: &'static str, fields: Value);
    fn store_gate(&self, _stage: &str) -> Option<&'static dyn StoreGate> { None }
}

#[async_trait::async_trait]
pub trait StoreGate: Send + Sync {
    async fn await_release(&self);
}

static TRACE: OnceLock<&'static dyn DiagnosticTrace> = OnceLock::new();

pub fn install(trace: &'static dyn DiagnosticTrace) {
    let _ = TRACE.set(trace);
}

pub fn trace() -> Option<&'static dyn DiagnosticTrace> {
    TRACE.get().copied()
}

pub fn enabled() -> bool {
    trace().is_some_and(DiagnosticTrace::enabled)
}

pub fn record(event: &'static str, fields: impl FnOnce() -> Value) {
    if let Some(trace) = trace().filter(|trace| trace.enabled()) {
        trace.record(event, fields());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Mutex, atomic::{AtomicBool, Ordering}};
    use serde_json::json;

    struct Recorder {
        enabled: AtomicBool,
        events: Mutex<Vec<(&'static str, Value)>>,
    }

    impl DiagnosticTrace for Recorder {
        fn enabled(&self) -> bool { self.enabled.load(Ordering::Relaxed) }
        fn record(&self, event: &'static str, fields: Value) {
            self.events.lock().unwrap().push((event, fields));
        }
    }

    #[test]
    fn diagnostic_fields_are_only_built_for_the_enabled_recorder() {
        static RECORDER: Recorder = Recorder {
            enabled: AtomicBool::new(false),
            events: Mutex::new(Vec::new()),
        };
        record("uninstalled", || panic!("fields are only built when recorded"));
        install(&RECORDER);
        record("disabled", || panic!("fields are only built when recorded"));
        RECORDER.enabled.store(true, Ordering::Relaxed);
        record("reclamation_cas", || json!({"expected_revision": 9}));
        assert_eq!(*RECORDER.events.lock().unwrap(), [("reclamation_cas", json!({"expected_revision": 9}))]);
    }
}
