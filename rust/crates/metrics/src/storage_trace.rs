use rtdb_observe::storage_trace::{CertifiedRead, PointStorageRead, StorageTrace};
use rtdb_types::Result;

use crate::{authority_trace, dst_trace, point_trace};

struct ProcessStorageTrace;

pub fn install() {
    rtdb_observe::storage_trace::install(&ProcessStorageTrace);
}

impl StorageTrace for ProcessStorageTrace {
    fn point_enabled(&self) -> bool { point_trace::enabled() }
    fn point_now_ns(&self) -> u64 { point_trace::now_ns() }

    fn point_read(&self, read: PointStorageRead) {
        let PointStorageRead { object, range_start, range_end, started_ns, ended_ns } = read;
        point_trace::record(point_trace::Event::Storage { object, range_start, range_end, started_ns, ended_ns });
    }

    fn authority_enabled(&self) -> bool { authority_trace::enabled() }

    fn provider_queue(&self, key: &str, bytes: usize, elapsed_ns: u64, end_ns: u64) {
        authority_trace::record("provider-read-queue", || serde_json::json!({
            "key": key, "bytes": bytes, "elapsed_ns": elapsed_ns, "end_ns": end_ns,
        }));
    }

    fn certified_answer(&self, read: &CertifiedRead) {
        authority_trace::record("certified-answer", || serde_json::to_value(read).expect("read identity encodes"));
    }

    fn reclamation_cas(&self, expected: u64, replacement: u64, result: &Result<bool>) {
        dst_trace::record("reclamation_cas", || serde_json::json!({
            "expected_revision": expected,
            "replacement_revision": replacement,
            "outcome": match result {
                Ok(true) => "committed",
                Ok(false) => "conflict",
                Err(_) => "unknown",
            },
        }));
    }
}
