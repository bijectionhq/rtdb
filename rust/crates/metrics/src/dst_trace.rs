use std::{
    io::{self, Write},
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
};

use rtdb_observe::diagnostic_trace::{self, DiagnosticTrace};
use serde::Serialize;
use serde_json::Value;

static ENABLED: AtomicBool = AtomicBool::new(false);
static NEXT_SEQ: AtomicU64 = AtomicU64::new(1);

#[derive(Serialize)]
struct Observation {
    schema_version: u8,
    seq: u64,
    event: &'static str,
    #[serde(flatten)]
    fields: Value,
}

struct Recorder;

impl DiagnosticTrace for Recorder {
    fn enabled(&self) -> bool { enabled() }

    fn record(&self, event: &'static str, fields: Value) {
        record(event, || fields);
    }
}

pub(crate) fn install() {
    diagnostic_trace::install(&Recorder);
}

pub fn enable() {
    crate::storage_trace::install();
    ENABLED.store(true, Ordering::Relaxed);
}

pub fn enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

pub fn record(event: &'static str, fields: impl FnOnce() -> Value) {
    if !enabled() {
        return;
    }
    let fields = fields();
    let mut stderr = io::stderr().lock();
    let seq = NEXT_SEQ.fetch_add(1, Ordering::Relaxed);
    let observation = Observation { schema_version: 1, seq, event, fields };
    let _ = write_observation(&mut stderr, &observation);
}

fn write_observation(mut output: impl Write, observation: &Observation) -> io::Result<()> {
    let mut bytes = b"RTDB_DST ".to_vec();
    serde_json::to_writer(&mut bytes, observation)?;
    bytes.push(b'\n');
    output.write_all(&bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    #[test]
    fn observation_is_a_single_prefixed_json_line() {
        let observation = Observation {
            schema_version: 1, seq: 2, event: "store_request",
            fields: serde_json::json!({"key_sha256": format!("{:x}", Sha256::digest(b"key"))}),
        };
        let mut bytes = Vec::new();
        write_observation(&mut bytes, &observation).unwrap();
        let line = std::str::from_utf8(&bytes).unwrap();
        assert_eq!(line.lines().count(), 1);
        let decoded: Value = serde_json::from_str(line.strip_prefix("RTDB_DST ").unwrap()).unwrap();
        assert_eq!(decoded["event"], "store_request");
        assert_eq!(decoded["schema_version"], 1);
        assert_eq!(decoded["seq"], 2);
        assert_eq!(decoded["key_sha256"], "2c70e12b7a0646f92279f427c7b38e7334d8e5389cff167a1dc30e73f826b683");
    }
}
