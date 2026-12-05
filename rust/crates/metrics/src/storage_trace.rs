use rtdb_observe::storage_trace::{CertifiedRead, PgwirePoint, QueryStage, PointStorageRead, StorageTrace, StoreAppendEvent};
use rtdb_value::error::Result;

use crate::{authority_trace, dst_trace, point_trace};

struct ProcessStorageTrace;

pub fn install() {
    rtdb_observe::storage_trace::install(&ProcessStorageTrace);
    dst_trace::install();
}

impl StorageTrace for ProcessStorageTrace {
    fn point_enabled(&self) -> bool { point_trace::enabled() }
    fn point_now_ns(&self) -> u64 { point_trace::now_ns() }

    fn point_read(&self, read: PointStorageRead) {
        let PointStorageRead { object, range_start, range_end, started_ns, ended_ns } = read;
        point_trace::record(point_trace::Event::Storage { object, range_start, range_end, started_ns, ended_ns });
    }

    fn point_selects_application(&self, application_name: Option<&str>) -> bool {
        point_trace::selects_application(application_name)
    }

    fn point_pgwire(&self, point: PgwirePoint) {
        point_trace::record(point.into());
    }

    fn point_query(&self, stage: QueryStage, started_ns: u64, ended_ns: u64) {
        point_trace::record(point_trace::Event::Query { stage, started_ns, ended_ns });
    }

    fn point_execution(&self, started_ns: u64, ended_ns: u64, execution_wait_ns: u64) {
        authority_trace::record("point-execution", || serde_json::json!({
            "start_ns": started_ns, "end_ns": ended_ns, "execution_wait_ns": execution_wait_ns,
        }));
    }

    fn point_page_decode(&self, elapsed_ns: u64, end_ns: u64) {
        authority_trace::record("point-page-decode", || serde_json::json!({
            "end_ns": end_ns, "elapsed_ns": elapsed_ns,
        }));
    }

    #[cfg(feature = "checkpoint-bench")]
    fn write_path_start(&self, database: &str) -> Option<u64> {
        crate::write_path_trace::start(database)
    }

    #[cfg(feature = "checkpoint-bench")]
    fn write_path_record(&self, database: &str, source: i64, stage: &str, at: Option<u64>) {
        crate::write_path_trace::record(database, source, stage, at);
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

    fn store_append_enabled(&self) -> bool { dst_trace::enabled() }

    fn store_append(&self, key_sha256: &str, event: StoreAppendEvent<'_>) {
        let name = match event {
            StoreAppendEvent::Requested => "store_request",
            StoreAppendEvent::Refused { .. } => "store_reply_refused",
            StoreAppendEvent::Encoded { .. } => "store_reply_encoded",
            StoreAppendEvent::Outside { .. } => "store_reply_outside",
        };
        dst_trace::record(name, || append_fields(key_sha256, event));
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


fn append_fields(key_sha256: &str, event: StoreAppendEvent<'_>) -> serde_json::Value {
    use serde_json::json;

    match event {
        StoreAppendEvent::Requested => json!({"key_sha256": key_sha256}),
        StoreAppendEvent::Refused { grpc_code, code } =>
            json!({"key_sha256": key_sha256, "grpc_code": grpc_code, "code": code}),
        StoreAppendEvent::Encoded { position, store_reading_micros } =>
            json!({"key_sha256": key_sha256, "position": position, "store_reading_micros": store_reading_micros}),
        StoreAppendEvent::Outside { side } => json!({"key_sha256": key_sha256, "side": side}),
    }
}

#[cfg(test)]
#[test]
fn store_append_trace_preserves_encoded_and_refused_fields() {
    use serde_json::json;

    assert_eq!(
        append_fields("key", StoreAppendEvent::Encoded { position: 4, store_reading_micros: 9 }),
        json!({"key_sha256": "key", "position": 4, "store_reading_micros": 9}),
    );
    assert_eq!(
        append_fields("key", StoreAppendEvent::Refused { grpc_code: "Aborted", code: None }),
        json!({"key_sha256": "key", "grpc_code": "Aborted", "code": null}),
    );
}
