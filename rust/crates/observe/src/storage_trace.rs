use std::sync::OnceLock;

use rtdb_value::error::Result;
use serde::Serialize;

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

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum QueryStage {
    Point,
    ReadPage,
    DecodePage,
    Gather,
}

pub struct PointStorageRead {
    pub object: u64,
    pub range_start: u64,
    pub range_end: u64,
    pub started_ns: u64,
    pub ended_ns: u64,
}

pub struct PgwirePoint {
    pub port: u16,
    pub tag: char,
    pub arrived_ns: u64,
    pub started_ns: u64,
    pub ended_ns: u64,
    pub flush_started_ns: Option<u64>,
    pub flush_ended_ns: Option<u64>,
}

pub enum StoreAppendEvent<'a> {
    Requested,
    Refused { grpc_code: &'a str, code: Option<&'a str> },
    Encoded { position: u64, store_reading_micros: i64 },
    Outside { side: Option<&'a str> },
}

/// The process recording ports used by storage, installed by a runtime that enables recording.
pub trait StorageTrace: Send + Sync {
    fn point_enabled(&self) -> bool;
    fn point_now_ns(&self) -> u64;
    fn point_read(&self, read: PointStorageRead);
    fn point_selects_application(&self, application_name: Option<&str>) -> bool;
    fn point_pgwire(&self, point: PgwirePoint);
    fn point_query(&self, stage: QueryStage, started_ns: u64, ended_ns: u64);
    fn point_execution(&self, started_ns: u64, ended_ns: u64, execution_wait_ns: u64);
    fn point_page_decode(&self, elapsed_ns: u64, end_ns: u64);
    fn write_path_start(&self, _database: &str) -> Option<u64> { None }
    fn write_path_record(&self, _database: &str, _source: i64, _stage: &str, _at: Option<u64>) {}
    fn authority_enabled(&self) -> bool;
    fn provider_queue(&self, key: &str, bytes: usize, elapsed_ns: u64, end_ns: u64);
    fn certified_answer(&self, read: &CertifiedRead);
    fn store_append_enabled(&self) -> bool;
    fn store_append(&self, key_sha256: &str, event: StoreAppendEvent<'_>);
    fn reclamation_cas(&self, expected: u64, replacement: u64, result: &Result<bool>);
}

static TRACE: OnceLock<&'static dyn StorageTrace> = OnceLock::new();

pub fn install(trace: &'static dyn StorageTrace) {
    let _ = TRACE.set(trace);
}

pub fn trace() -> Option<&'static dyn StorageTrace> {
    TRACE.get().copied()
}
