use std::{
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{OnceLock, atomic::{AtomicBool, AtomicU64, Ordering}},
};

use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};

static ENABLED: AtomicBool = AtomicBool::new(false);
static NEXT_SEQ: AtomicU64 = AtomicU64::new(1);
static DEV_CHECKPOINT_KEY: OnceLock<String> = OnceLock::new();
static DEV_STORE_GATE: OnceLock<PathBuf> = OnceLock::new();

#[cfg(feature = "dst")]
pub enum StoreReplyDecision { Deliver, Lose }

#[cfg(feature = "dst")]
pub type StoreReplyHook = Box<dyn Fn(Value) -> std::pin::Pin<Box<dyn std::future::Future<Output = StoreReplyDecision> + Send>> + Send + Sync>;

#[cfg(feature = "dst")]
static STORE_REPLY_HOOK: OnceLock<StoreReplyHook> = OnceLock::new();

#[cfg(feature = "dst")]
pub type CheckpointCaptureHook = Box<dyn Fn(u64) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send + Sync>;

#[cfg(feature = "dst")]
static CHECKPOINT_CAPTURE_HOOK: OnceLock<CheckpointCaptureHook> = OnceLock::new();

#[derive(Serialize)]
struct Observation {
    schema_version: u8,
    seq: u64,
    event: &'static str,
    #[serde(flatten)]
    fields: Value,
}

pub fn enable() {
    ENABLED.store(true, Ordering::Relaxed);
}

pub fn enabled() -> bool {
    ENABLED.load(Ordering::Relaxed)
}

pub fn digest(value: &[u8]) -> String {
    format!("{:x}", Sha256::digest(value))
}

pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(&mut encoded, "{byte:02x}").expect("writing to String succeeds");
    }
    encoded
}

pub fn set_dev_checkpoint_key(key: String) -> bool {
    enabled() && key.len() == 64 && key.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        && DEV_CHECKPOINT_KEY.set(key).is_ok()
}

pub fn dev_checkpoint_matches(key: &[u8]) -> bool {
    DEV_CHECKPOINT_KEY.get().is_some_and(|expected| *expected == digest(key))
}

pub fn set_dev_store_gate(path: PathBuf) -> bool {
    enabled() && path.is_absolute() && DEV_STORE_GATE.set(path).is_ok()
}

pub fn dev_store_gate(stage: &str) -> Option<&'static Path> {
    selected_gate(DEV_STORE_GATE.get()?, stage)
}

#[cfg(feature = "dst")]
pub fn set_store_reply_hook(hook: StoreReplyHook) -> bool {
    enabled() && STORE_REPLY_HOOK.set(hook).is_ok()
}

#[cfg(feature = "dst")]
pub fn store_reply_hook() -> Option<&'static StoreReplyHook> { STORE_REPLY_HOOK.get() }

#[cfg(feature = "dst")]
pub fn set_checkpoint_capture_hook(hook: CheckpointCaptureHook) -> bool {
    enabled() && CHECKPOINT_CAPTURE_HOOK.set(hook).is_ok()
}

#[cfg(feature = "dst")]
pub fn checkpoint_capture_hook() -> Option<&'static CheckpointCaptureHook> { CHECKPOINT_CAPTURE_HOOK.get() }

fn selected_gate<'a>(path: &'a Path, stage: &str) -> Option<&'a Path> {
    let armed = std::fs::read_to_string(path).ok()?;
    (armed.trim() == stage).then_some(path)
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

    #[test]
    fn store_gate_holds_only_the_selected_stage_and_can_be_released() {
        let path = std::env::temp_dir().join(format!("rtdb-store-gate-{}", uuid::Uuid::new_v4()));
        let unarmed = selected_gate(&path, "before_choice");
        std::fs::write(&path, "after_choice\n").unwrap();
        let other_stage = selected_gate(&path, "before_choice");
        let selected = selected_gate(&path, "after_choice");
        std::fs::remove_file(&path).unwrap();
        assert_eq!(unarmed, None);
        assert_eq!(other_stage, None);
        assert_eq!(selected, Some(path.as_path()));
        assert_eq!(selected_gate(&path, "after_choice"), None);
    }

    #[test]
    fn observation_is_a_single_prefixed_json_line() {
        let observation = Observation {
            schema_version: 1, seq: 2, event: "store_request",
            fields: serde_json::json!({"key_sha256": digest(b"key")}),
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
