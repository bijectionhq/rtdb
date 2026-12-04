//! Opt-in observations of runtime authority decisions.
//!
//! Callers install the output path explicitly via [`install`] (the server and Multi binaries do so
//! from `RTDB_AUTHORITY_TRACE_PATH` at startup); this library reads no environment.

use std::{fs::{File, OpenOptions}, io::Write, path::PathBuf, sync::{Arc, Mutex, OnceLock}, time::Instant};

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
pub fn install(path: Option<PathBuf>) -> rtdb_types::Result<()> {
    let Some(path) = path else {
        if TRACE.get().is_some() {
            return Err(rtdb_types::Anomaly::fault(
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
            Err(rtdb_types::Anomaly::fault(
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
        rtdb_types::Anomaly::fault(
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
                Err(rtdb_types::Anomaly::fault(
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
        tracing::warn!("Authority trace stopped after a write error: {error}");
    }
}

pub fn enabled() -> bool { sink().is_some() }

pub async fn observe_point_scheduling<T>(point: impl std::future::Future<Output = T>) -> T {
    use std::{future::poll_fn, pin::pin, sync::atomic::{AtomicU64, Ordering}, task::Context};
    use futures::task::{ArcWake, AtomicWaker, waker_ref};

    struct ReadWake {
        start: Instant,
        ready: AtomicU64,
        parent: AtomicWaker,
    }

    impl ArcWake for ReadWake {
        fn wake_by_ref(wake: &Arc<Self>) {
            let now = (wake.start.elapsed().as_nanos() as u64).saturating_add(1);
            let _ = wake.ready.compare_exchange(0, now, Ordering::AcqRel, Ordering::Relaxed);
            wake.parent.wake();
        }
    }

    let started_ns = crate::point_trace::now_ns();
    let wake = Arc::new(ReadWake { start: Instant::now(), ready: AtomicU64::new(0), parent: AtomicWaker::new() });
    let mut point = pin!(point);
    let mut poll_ended = 0;
    let mut execution_wait_ns = 0u64;
    let output = poll_fn(|context| {
        wake.parent.register(context.waker());
        let ready = wake.ready.swap(0, Ordering::AcqRel);
        let now = wake.start.elapsed().as_nanos() as u64;
        if ready != 0 { execution_wait_ns = execution_wait_ns.saturating_add(now.saturating_sub(ready.max(poll_ended))); }
        let waker = waker_ref(&wake);
        let result = point.as_mut().poll(&mut Context::from_waker(&waker));
        poll_ended = wake.start.elapsed().as_nanos() as u64;
        result
    }).await;
    let end_ns = crate::point_trace::now_ns();
    record("point-execution", || serde_json::json!({
        "start_ns": started_ns, "end_ns": end_ns, "execution_wait_ns": execution_wait_ns,
    }));
    output
}

pub struct PointPageDecode(Instant);

impl PointPageDecode {
    pub fn start() -> Option<Self> { enabled().then(|| Self(Instant::now())) }

    pub fn record(self) {
        let elapsed_ns = self.0.elapsed().as_nanos() as u64;
        let end_ns = crate::point_trace::now_ns();
        record("point-page-decode", || serde_json::json!({
            "end_ns": end_ns, "elapsed_ns": elapsed_ns,
        }));
    }
}

pub fn logkeeper_publication(
    stream: &str, epoch: u64, ensemble: &[u8], through: i64, quorum: usize,
    installed: impl FnOnce() -> Vec<usize>, decision: Option<[u8; 32]>,
) {
    record("quorum-publication", || serde_json::json!({
        "stream": stream, "epoch": epoch, "ensemble": ensemble, "through": through,
        "quorum": quorum, "installed": installed(), "decision": decision,
    }));
}

pub fn logkeeper_receipt(
    stream: &str, epoch: u64, ensemble: &[u8], through: i64, decision_through: i64, decision: Option<[u8; 32]>,
) {
    record("quorum-receipt", || serde_json::json!({
        "stream": stream, "epoch": epoch, "ensemble": ensemble, "through": through,
        "decision_through": decision_through, "decision": decision,
    }));
}


/// Correlates one authenticated loglet decision with the catalog selected for its read.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct CertifiedRead {
    pub invocation: [u8; 16],
    pub stream: String,
    pub epoch: u64,
    pub ensemble: [u8; 32],
    pub through: i64,
    pub decision: [u8; 32],
}

impl CertifiedRead {
    pub fn observe(&self, event: &'static str) {
        record(event, || serde_json::to_value(self).expect("read identity encodes"));
    }
}

#[derive(Serialize)]
pub struct CertifiedDecision<'a> {
    pub stream: &'a str,
    pub epoch: u64,
    pub ensemble: &'a [u8],
    pub through: i64,
    pub predecessor: i64,
    pub decision: [u8; 32],
    pub statement: Vec<u8>,
    pub prefix_digest: &'a [u8],
    pub predecessor_digest: &'a [u8],
    pub roster: &'a [String],
    pub quorum: u32,
    pub voters: Vec<String>,
    pub installers: Vec<String>,
}

pub fn logkeeper_decision<'a>(decision: impl FnOnce() -> CertifiedDecision<'a>) {
    record("certified-decision", || serde_json::to_value(decision()).expect("decision identity encodes"));
}


#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn point_scheduling_forwards_the_child_wake() {
        use std::{future::poll_fn, task::Poll, time::Duration};

        let mut polled = false;
        let point = poll_fn(|context| {
            if std::mem::replace(&mut polled, true) { return Poll::Ready(42); }
            context.waker().wake_by_ref();
            Poll::Pending
        });
        let value = tokio::time::timeout(Duration::from_secs(1), observe_point_scheduling(point)).await.unwrap();
        assert_eq!(value, 42);
    }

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
