//! Opt-in observations of runtime authority decisions.
//!
//! Callers install the output path explicitly via [`install`] (the server and Multi binaries do so
//! from `RTDB_AUTHORITY_TRACE_PATH` at startup); this library reads no environment.

use std::{fs::{File, OpenOptions}, io::Write, path::PathBuf, sync::{Mutex, OnceLock}};

use serde::Serialize;
use serde_json::Value;

struct TraceSink {
    path: PathBuf,
    file: Mutex<Option<File>>,
}

static TRACE: OnceLock<TraceSink> = OnceLock::new();

#[derive(Serialize)]
struct Observation {
    event: &'static str,
    #[serde(flatten)]
    fields: Value,
}

/// Installs the process's authority trace file.
///
/// Passing `None` leaves tracing disabled (and fails if a trace path was already installed).
/// Passing `Some(path)` creates a new JSONL file (`0o600` on Unix) and enables recording into it;
/// re-installing the same path succeeds, while installing a different path fails.
pub fn install(path: Option<PathBuf>) -> rtdb_value::error::Result<()> {
    crate::storage_trace::install();
    let Some(path) = path else {
        if TRACE.get().is_some() {
            return Err(rtdb_value::error::Anomaly::fault(
                "rtdb.authority-trace/already-installed",
                "A authority trace path was already installed",
            ));
        }
        return Ok(());
    };
    if let Some(existing) = TRACE.get() {
        return if existing.path == path {
            Ok(())
        } else {
            Err(rtdb_value::error::Anomaly::fault(
                "rtdb.authority-trace/already-installed",
                "A different authority trace path was already installed",
            ))
        };
    }
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let file = options.open(&path).map_err(|error| {
        rtdb_value::error::Anomaly::fault(
            "rtdb.authority-trace/open-failed",
            format!("Could not start the authority trace at {}: {error}", path.display()),
        )
    })?;
    match TRACE.set(TraceSink { path: path.clone(), file: Mutex::new(Some(file)) }) {
        Ok(()) => Ok(()),
        Err(_) => {
            if TRACE.get().is_some_and(|existing| existing.path == path) {
                Ok(())
            } else {
                Err(rtdb_value::error::Anomaly::fault(
                    "rtdb.authority-trace/already-installed",
                    "A different authority trace path was already installed",
                ))
            }
        }
    }
}

fn sink() -> Option<&'static Mutex<Option<File>>> {
    TRACE.get().map(|sink| &sink.file)
}

pub fn record(event: &'static str, fields: impl FnOnce() -> Value) {
    let Some(trace) = sink() else { return; };
    let Ok(mut trace) = trace.lock() else { return; };
    let Some(file) = trace.as_mut() else { return; };
    let mut bytes = serde_json::to_vec(&Observation { event, fields: fields() }).expect("authority trace fields are JSON");
    bytes.push(b'\n');
    if let Err(error) = file.write_all(&bytes) {
        *trace = None;
        tracing::warn!(target: "rtdb_metrics::authority_trace", "Authority trace stopped after a write error: {error}");
    }
}

pub fn enabled() -> bool { sink().is_some() }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn authority_trace_is_disabled_until_installed_explicitly() {
        assert!(!enabled());
        install(None).unwrap();
        let path = std::env::temp_dir().join(format!("rtdb-authority-trace-{}.jsonl", uuid::Uuid::new_v4()));
        install(Some(path.clone())).unwrap();
        assert!(enabled());
        // Re-installing the same path is idempotent; a different path or disabling fails.
        install(Some(path.clone())).unwrap();
        assert!(install(Some(path.with_extension("other"))).is_err());
        assert!(install(None).is_err());
        record("test-event", || serde_json::json!({ "ok": true }));
        let line = std::fs::read_to_string(&path).unwrap();
        let parsed: Value = serde_json::from_str(line.trim()).unwrap();
        assert_eq!(parsed["event"], "test-event");
        assert_eq!(parsed["ok"], true);
        let _ = std::fs::remove_file(&path);
    }
}
