use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::{Anomaly, Timestamp, rtdb_v1::Basis};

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
