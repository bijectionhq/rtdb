use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use rtdb_value::{error::Anomaly, timestamp::Timestamp, position::WireBasis as Basis};

pub type AppendDecision = std::result::Result<AppendReceipt, AppendError>;

pub struct AppendReceipt {
    pub key: Vec<u8>,
    pub basis: Basis,
    pub reading: Option<Timestamp>,
    pub outcome: AppendOutcome,
}

pub enum AppendOutcome {
    Then,
    Otherwise { failed: Vec<usize> },
    Denied,
    WriterClosed,
    Refused { error: Anomaly, kind: AppendRefusal },
}

#[derive(Clone, Copy)]
pub enum AppendRefusal {
    OwnErasure,
    Bound,
    Claim,
    Other,
}

pub enum AppendError {
    OutsideEarly,
    OutsideLate,
    Other(Anomaly),
}

/// One write of a store append: `value: None` deletes the key. A placeholder
/// is the offset of 16 zero bytes the resolver overwrites with the stamp.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StoreWrite {
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,
    pub key_stamp: Option<u32>,
    pub value_stamp: Option<u32>,
}

/// One atomic bounded-counter update of a store append over a 64-bit signed
/// big-endian integer stored at `key` (absent key = `0`). At the append's
/// version, the resolver adds `delta` and refuses the whole append if the sum
/// leaves `[min, max]` or overflows `i64`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StoreBound {
    pub key: Vec<u8>,
    pub delta: i64,
    pub min: i64,
    pub max: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreDenial {
    pub check: StoreDenialCheck,
    pub writes: Vec<StoreWrite>,
    pub derives: Vec<Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StoreDenialCheck {
    Claims(BTreeSet<Vec<u8>>),
    Bound(usize),
    BoundGroup,
}

#[cfg(test)]
#[test]
fn store_denial_keeps_its_ordered_bound_selector() {
    let denial = StoreDenial { check: StoreDenialCheck::Bound(2), writes: Vec::new(), derives: Vec::new() };
    let encoded = serde_json::to_value(&denial).unwrap();
    assert_eq!(encoded, serde_json::json!({"check": {"Bound": 2}, "writes": [], "derives": []}));
    assert_eq!(serde_json::from_value::<StoreDenial>(encoded).unwrap(), denial);
}

#[derive(Default)]
pub struct AppendWindow {
    pub not_before: Option<Timestamp>,
    pub before: Option<Timestamp>,
}

pub struct AppendRoute {
    pub partition: [u8; 16],
    pub world: [u8; 16],
    pub relation: [u8; 16],
}

pub enum AppendClose {
    Address {
        family_token: [u8; 32],
        source: AppendRoute,
        routes: Vec<AppendRoute>,
        excluded_epochs: Vec<u64>,
        hold_window_micros: i64,
    },
    Fact {
        logical_fact_id: String,
        source: AppendRoute,
        routes: Vec<AppendRoute>,
        policy: Vec<u8>,
    },
}

pub struct EpochSeeds {
    pub database_id: [u8; 16],
    pub request_sha256: [u8; 32],
    pub archive_manifest_sha256: [u8; 32],
    pub parts: Vec<EpochPart>,
}

pub struct EpochPart {
    pub partition: [u8; 16],
    pub manifest_sha256: [u8; 32],
    pub source_cut: [u8; 16],
    pub epochs: Vec<EpochSeed>,
}

pub struct EpochSeed {
    pub relation: [u8; 16],
    pub family_token: [u8; 32],
    pub original_store: [u8; 16],
    pub next_epoch: u64,
}

pub enum AppendWriter {
    Fence(super::writer::StoreWriterFence),
    Claim(super::writer::StoreWriterClaim),
}

pub struct AdmittedAppend<Close, Seeds> {
    pub key: Vec<u8>,
    pub since: Basis,
    pub required_basis: Option<Basis>,
    pub writer: Option<AppendWriter>,
    pub reads: Vec<super::read::KeyRange>,
    pub writes: Vec<StoreWrite>,
    pub bounds: Vec<StoreBound>,
    pub derives: Vec<Vec<u8>>,
    pub window: AppendWindow,
    pub alternative: Option<StoreDenial>,
    pub closes: Vec<Close>,
    pub epoch_seeds: Option<Seeds>,
}

/// Admits Store commands to the database's write path after protocol decoding.
pub trait StoreAppendPort {
    type Close;
    type Seeds;
    type Transaction;

    fn check_writes(writes: &[StoreWrite], bounds: &[StoreBound], derives: &[Vec<u8>]) -> rtdb_value::error::Result<()>;
    fn has_native_index_maintenance(writes: &[StoreWrite]) -> bool;
    fn admit_close(close: AppendClose) -> rtdb_value::error::Result<Self::Close>;
    fn check_closes(closes: &[Self::Close]) -> rtdb_value::error::Result<()>;
    fn is_fact_close(close: &Self::Close) -> bool;
    fn admit_epoch_seeds(seeds: EpochSeeds) -> rtdb_value::error::Result<Self::Seeds>;
    fn transaction(
        append: AdmittedAppend<Self::Close, Self::Seeds>,
        memory: std::sync::Arc<rtdb_budget::memory::MemoryReservation>,
    ) -> Self::Transaction;
}
