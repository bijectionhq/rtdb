//! The fields of a restore section, where a slip rewinds a database to another version or names another database, taken
//! under their own names.
//!
//! Each function takes the whole struct apart, without `..`, and builds the other one in the same expression.
//! `verification/verus/told` proves each against the declarations of these records.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use rtdb_value::coord::{Lsn, Version};

use crate::proto::{restore_scope_change::Proof, KeptFork, RestoreScopeChange, Restored};

/// A restore section, every field as it was stored.
pub(super) struct RestoredFields {
    pub(super) cap: Option<i64>,
    pub(super) marker_commit_micros: Option<i64>,
    /// The version that the restore went back to.
    pub(super) position: Option<Version>,
    /// The log position of the root that it was made from.
    pub(super) at: Option<Lsn>,
    pub(super) root: Option<Vec<u8>>,
    pub(super) kept: Option<KeptFork>,
    pub(super) scope_change: Option<RestoreScopeChange>,
    /// The marker of the restore before this one, and `None` for the first one.
    pub(super) previous_marker: Option<Version>,
}

/// The same as its writer has it.
pub(super) struct RestoredRow {
    pub(super) cap: i64,
    pub(super) marker_commit_micros: i64,
    pub(super) position: Version,
    pub(super) at: Lsn,
    pub(super) root: Vec<u8>,
    pub(super) kept: Option<KeptFork>,
    pub(super) scope_change: Option<RestoreScopeChange>,
    pub(super) previous_marker: Option<Version>,
}

/// The scope of a restore, every field as it was stored.
pub(super) struct ScopeFields {
    /// The database that was restored.
    pub(super) database: Option<Vec<u8>>,
    pub(super) retry_digest: Option<Vec<u8>>,
    pub(super) predecessor_epoch: Option<u64>,
    pub(super) successor_epoch: Option<u64>,
    pub(super) pool: Option<String>,
    pub(super) cell: Option<String>,
    pub(super) cut_time_micros: Option<i64>,
    pub(super) proof: Option<Proof>,
    /// The fork that keeps what was undone, and `None` where nothing is kept.
    pub(super) kept_database: Option<Vec<u8>>,
}

/// The same as its writer has it.
pub(super) struct ScopeRow {
    pub(super) database: Vec<u8>,
    pub(super) retry_digest: Vec<u8>,
    pub(super) predecessor_epoch: u64,
    pub(super) successor_epoch: u64,
    pub(super) pool: String,
    pub(super) cell: String,
    pub(super) cut_time_micros: Option<i64>,
    pub(super) proof: Proof,
    pub(super) kept_database: Option<Vec<u8>>,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

pub open spec fn version_told(at: Option<u64>) -> Option<Version> {
    match at { Some(at) => Some(Version(at)), None => None }
}

}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == version_told(at)))]
fn version(at: Option<u64>) -> Option<Version> {
    match at { Some(at) => Some(Version(at)), None => None }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.cap == wire.cap, out.marker_commit_micros == wire.marker_commit_micros, out.position == version_told(wire.position),
    out.at == (match wire.at { Some(at) => Some(Lsn(at)), None => None }),
    out.root == wire.root, out.kept == wire.kept, out.scope_change == wire.scope_change,
    out.previous_marker == version_told(wire.previous_marker),
))]
pub(super) fn restored(wire: Restored) -> RestoredFields {
    let Restored { cap, position, at, root, kept, scope_change, previous_marker, marker_commit_micros } = wire;
    RestoredFields {
        cap, marker_commit_micros, position: version(position), at: match at { Some(at) => Some(Lsn(at)), None => None }, root, kept,
        scope_change, previous_marker: version(previous_marker),
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.cap == Some(row.cap), out.marker_commit_micros == Some(row.marker_commit_micros), out.position == Some(row.position.0),
    out.at == Some(row.at.0), out.root == Some(row.root), out.kept == row.kept, out.scope_change == row.scope_change,
    version_told(out.previous_marker) == row.previous_marker,
))]
pub(super) fn restored_message(row: RestoredRow) -> Restored {
    let RestoredRow { cap, marker_commit_micros, position, at, root, kept, scope_change, previous_marker } = row;
    Restored {
        cap: Some(cap), marker_commit_micros: Some(marker_commit_micros), position: Some(position.0), at: Some(at.0), root: Some(root),
        kept, scope_change, previous_marker: match previous_marker { Some(marker) => Some(marker.0), None => None },
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.database == wire.database, out.retry_digest == wire.retry_digest, out.predecessor_epoch == wire.predecessor_epoch,
    out.successor_epoch == wire.successor_epoch, out.pool == wire.pool, out.cell == wire.cell,
    out.cut_time_micros == wire.cut_time_micros, out.proof == wire.proof, out.kept_database == wire.kept_database,
))]
pub(super) fn scope(wire: RestoreScopeChange) -> ScopeFields {
    let RestoreScopeChange {
        database, retry_digest, predecessor_epoch, successor_epoch, pool, cell, cut_time_micros, kept_database, proof,
    } = wire;
    ScopeFields { database, retry_digest, predecessor_epoch, successor_epoch, pool, cell, cut_time_micros, proof, kept_database }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.database == Some(row.database), out.retry_digest == Some(row.retry_digest),
    out.predecessor_epoch == Some(row.predecessor_epoch), out.successor_epoch == Some(row.successor_epoch),
    out.pool == Some(row.pool), out.cell == Some(row.cell), out.cut_time_micros == row.cut_time_micros,
    out.proof == Some(row.proof), out.kept_database == row.kept_database,
))]
pub(super) fn scope_message(row: ScopeRow) -> RestoreScopeChange {
    let ScopeRow {
        database, retry_digest, predecessor_epoch, successor_epoch, pool, cell, cut_time_micros, proof, kept_database,
    } = row;
    RestoreScopeChange {
        database: Some(database), retry_digest: Some(retry_digest), predecessor_epoch: Some(predecessor_epoch),
        successor_epoch: Some(successor_epoch), pool: Some(pool), cell: Some(cell), cut_time_micros, proof: Some(proof), kept_database,
    }
}
