//! What the frontier of the retired entries says.
//!
//! Verus area `ledger_marks`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A durable commitment through one ledger position. Deletion can follow only a published record.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct Retirement {
    pub through: u64,
    /// Exclusive ledger boundary reported on retired purge receipts.
    pub floor: u64,
    pub digest: [u8; 32],
    /// How many entries of the ledger were retired. A reader adds the ones it lists, and compares with the masking mark.
    pub entries: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn frontier_of(retired: Option<Retirement>) -> Option<u64> {
    match retired { Some(record) => Some(record.through), None => None }
}

pub open spec fn gone_of(retired: Option<Retirement>) -> u64 {
    match retired { Some(record) => record.entries, None => 0 }
}

}

/// The last retired position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == frontier_of(retired)))]
pub(crate) fn through(retired: Option<Retirement>) -> Option<u64> {
    match retired { Some(record) => Some(record.through), None => None }
}

/// How many entries were retired.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == gone_of(retired)))]
pub(crate) fn entries(retired: Option<Retirement>) -> u64 {
    match retired { Some(record) => record.entries, None => 0 }
}
