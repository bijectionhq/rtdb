use std::{
    fs::{File, OpenOptions},
    io::{BufWriter, Write},
    path::Path,
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

use rtdb_observe::storage_trace::QueryStage;
use serde::Serialize;

const CAPACITY: usize = 32_768;
const APPLICATION_NAME: &str = "rtdb-point-benchmark";
static CAPTURE: OnceLock<Capture> = OnceLock::new();

#[derive(Clone, Copy, Serialize)]
#[serde(tag = "event", rename_all = "kebab-case")]
pub enum Event {
    Pgwire {
        port: u16,
        tag: char,
        arrived_ns: u64,
        started_ns: u64,
        ended_ns: u64,
        flush_started_ns: Option<u64>,
        flush_ended_ns: Option<u64>,
    },
    Query {
        stage: QueryStage,
        started_ns: u64,
        ended_ns: u64,
    },
    Storage {
        object: u64,
        range_start: u64,
        range_end: u64,
        started_ns: u64,
        ended_ns: u64,
    },
}

impl From<rtdb_observe::storage_trace::PgwirePoint> for Event {
    fn from(point: rtdb_observe::storage_trace::PgwirePoint) -> Self {
        let rtdb_observe::storage_trace::PgwirePoint {
            port, tag, arrived_ns, started_ns, ended_ns, flush_started_ns, flush_ended_ns,
        } = point;
        Self::Pgwire { port, tag, arrived_ns, started_ns, ended_ns, flush_started_ns, flush_ended_ns }
    }
}

struct Capture {
    events: Mutex<Vec<Event>>,
    dropped: AtomicU64,
    capacity: usize,
}

impl Capture {
    fn new(capacity: usize) -> Self {
        Self {
            events: Mutex::new(Vec::with_capacity(capacity)),
            dropped: AtomicU64::new(0),
            capacity,
        }
    }

    fn record(&self, event: Event) {
        if let Ok(mut events) = self.events.try_lock()
            && events.len() < self.capacity {
                events.push(event);
                return;
            }
        self.dropped.fetch_add(1, Ordering::Relaxed);
    }

    fn export(&self, mut output: impl Write) -> std::io::Result<()> {
        #[derive(Serialize)]
        struct Report<'a> {
            dropped: u64,
            events: &'a [Event],
        }

        let events = self.events.lock().map_err(|_| std::io::Error::other("Point timing buffer is poisoned"))?;
        let report = Report { dropped: self.dropped.load(Ordering::Relaxed), events: &events };
        serde_json::to_writer(&mut output, &report)?;
        output.flush()
    }
}

/// Owns the export file for one process capture. Finish after the serving tasks stop.
pub struct Output(File);

impl Output {
    pub fn from_environment() -> std::io::Result<Option<Self>> {
        std::env::var_os("RTDB_POINT_TRACE_PATH").filter(|path| !path.is_empty())
            .map(|path| Self::open(Path::new(&path))).transpose()
    }

    pub fn open(path: &Path) -> std::io::Result<Self> {
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let file = options.open(path)?;
        CAPTURE.set(Capture::new(CAPACITY))
            .map_err(|_| std::io::Error::other("Point timing is already enabled"))?;
        crate::storage_trace::install();
        Ok(Self(file))
    }

    pub fn finish(self) -> std::io::Result<()> {
        CAPTURE.get().expect("point timing owns its capture").export(BufWriter::new(self.0))
    }
}

pub fn enabled() -> bool { CAPTURE.get().is_some() }

pub fn selects_application(name: Option<&str>) -> bool {
    enabled() && name == Some(APPLICATION_NAME)
}

pub fn now_ns() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos() as u64
}

pub fn record(event: Event) {
    if let Some(capture) = CAPTURE.get() {
        capture.record(event);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_point_trace_keeps_the_stage_and_bounds() {
        let event = Event::Query { stage: QueryStage::DecodePage, started_ns: 7, ended_ns: 9 };
        assert_eq!(
            serde_json::to_value(event).unwrap(),
            serde_json::json!({"event": "query", "stage": "decode-page", "started_ns": 7, "ended_ns": 9}),
        );
    }

    #[test]
    fn pgwire_point_trace_keeps_the_flush_interval() {
        let point = rtdb_observe::storage_trace::PgwirePoint {
            port: 5432, tag: 'Q', arrived_ns: 10, started_ns: 12, ended_ns: 50,
            flush_started_ns: Some(40), flush_ended_ns: Some(48),
        };
        let row = serde_json::to_value(Event::from(point)).unwrap();
        assert_eq!(row["event"], "pgwire");
        assert_eq!(row["flush_started_ns"], 40);
        assert_eq!(row["flush_ended_ns"], 48);
    }

    #[test]
    fn point_trace_counts_contention_and_capacity_drops() {
        let capture = Capture::new(1);
        let event = Event::Query { stage: QueryStage::Point, started_ns: 1, ended_ns: 2 };
        let held = capture.events.lock().unwrap();
        capture.record(event);
        drop(held);
        capture.record(event);
        capture.record(event);

        let mut output = Vec::new();
        capture.export(&mut output).unwrap();
        let report: serde_json::Value = serde_json::from_slice(&output).unwrap();
        assert_eq!(report["dropped"], 2);
        assert_eq!(report["events"].as_array().unwrap().len(), 1);
        assert_eq!(report["events"][0]["stage"], "point");
    }
}
