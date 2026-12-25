//! The fields of the summary of a cold manifest, where a slip lets a read pass over a file that has its row, taken under
//! their own names.
//!
//! Each function takes the whole struct apart, without `..`, and builds the other one in the same expression.
//! `verification/verus/told` proves each against the declaration of this record.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use rtdb_catalog::RunsThrough;
use rtdb_value::{coord::Version, timestamp::Timestamp};

use crate::proto::cold_archive_index::{SectionKey, Summary};

/// A summary, every field as it was stored.
pub(super) struct SummaryFields {
    pub(super) manifest_sha256: Vec<u8>,
    pub(super) manifest_key: String,
    pub(super) min_system_from: Option<Timestamp>,
    pub(super) max_system_from: Option<Timestamp>,
    pub(super) min_recency: Option<Timestamp>,
    pub(super) max_recency: Option<Timestamp>,
    pub(super) run_count: Option<u32>,
    pub(super) byte_len: Option<u64>,
    pub(super) erase_settled_through: Option<Version>,
    pub(super) compartment: Option<Vec<u8>>,
    pub(super) max_through: Option<RunsThrough>,
    pub(super) sections: Vec<SectionKey>,
}

/// The same as its writer has it.
pub(super) struct SummaryRow {
    pub(super) manifest_sha256: Vec<u8>,
    pub(super) manifest_key: String,
    pub(super) min_system_from: Timestamp,
    pub(super) max_system_from: Timestamp,
    pub(super) min_recency: Timestamp,
    pub(super) max_recency: Timestamp,
    pub(super) run_count: u32,
    pub(super) byte_len: u64,
    pub(super) erase_settled_through: Version,
    pub(super) compartment: Option<Vec<u8>>,
    pub(super) max_through: RunsThrough,
    pub(super) sections: Vec<SectionKey>,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

pub open spec fn time_told(at: Option<i64>) -> Option<Timestamp> {
    match at { Some(at) => Some(Timestamp(at)), None => None }
}

pub open spec fn version_told(at: Option<u64>) -> Option<Version> {
    match at { Some(at) => Some(Version(at)), None => None }
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == time_told(at)))]
fn time(at: Option<i64>) -> Option<Timestamp> {
    match at { Some(at) => Some(Timestamp(at)), None => None }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.manifest_sha256 == wire.manifest_sha256, out.manifest_key == wire.manifest_key,
    out.min_system_from == time_told(wire.min_system_from), out.max_system_from == time_told(wire.max_system_from),
    out.min_recency == time_told(wire.min_recency), out.max_recency == time_told(wire.max_recency),
    out.run_count == wire.run_count, out.byte_len == wire.byte_len,
    out.erase_settled_through == version_told(wire.erase_settled_through), out.compartment == wire.compartment,
    out.max_through == (match wire.max_through { Some(at) => Some(RunsThrough(Version(at))), None => None }),
    out.sections == wire.sections,
))]
pub(super) fn summary(wire: Summary) -> SummaryFields {
    let Summary {
        manifest_key, min_system_from, max_system_from, min_recency, max_recency, run_count, byte_len, erase_settled_through, compartment,
        max_through, manifest_sha256, sections,
    } = wire;
    SummaryFields {
        manifest_sha256, manifest_key, min_system_from: time(min_system_from), max_system_from: time(max_system_from),
        min_recency: time(min_recency), max_recency: time(max_recency), run_count, byte_len,
        erase_settled_through: match erase_settled_through { Some(at) => Some(Version(at)), None => None },
        compartment,
        max_through: match max_through { Some(at) => Some(RunsThrough(Version(at))), None => None },
        sections,
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.manifest_sha256 == row.manifest_sha256, out.manifest_key == row.manifest_key,
    out.min_system_from == Some(row.min_system_from.0), out.max_system_from == Some(row.max_system_from.0),
    out.min_recency == Some(row.min_recency.0), out.max_recency == Some(row.max_recency.0),
    out.run_count == Some(row.run_count), out.byte_len == Some(row.byte_len),
    out.erase_settled_through == Some(row.erase_settled_through.0), out.compartment == row.compartment,
    out.max_through == Some(row.max_through.0.0), out.sections == row.sections,
))]
pub(super) fn summary_message(row: SummaryRow) -> Summary {
    let SummaryRow {
        manifest_sha256, manifest_key, min_system_from, max_system_from, min_recency, max_recency, run_count, byte_len,
        erase_settled_through, compartment, max_through, sections,
    } = row;
    Summary {
        manifest_key, min_system_from: Some(min_system_from.0), max_system_from: Some(max_system_from.0),
        min_recency: Some(min_recency.0), max_recency: Some(max_recency.0), run_count: Some(run_count), byte_len: Some(byte_len),
        erase_settled_through: Some(erase_settled_through.0), compartment, max_through: Some(max_through.0.0), manifest_sha256, sections,
    }
}
