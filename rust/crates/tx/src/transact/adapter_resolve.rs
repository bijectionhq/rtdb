//! `rtdb.v1.tables.Submit` over typed tables, resolved in the ordered transaction pipeline (`dev/doc/typed-tables.adoc`).
//!
//! A typed table is an ordinary table: each row's entity id is its `_id` bytes under the keyed iid, stored as
//! [`cells`] describes, with its definition a row of the registry [`cells::definitions`].
//! A submission resolves against [`ViewPredecessor`], the immutable predecessor the prefetched view gives it, and its
//! typed writes are lowered to ordinary declarations, puts, deletes and erases.
//! Its record carries its submit frame, which a follower checks the record against instead of resolving it again.

use std::borrow::Cow;
use rtdb_read::summary_witness::SummaryWitness;
use rtdb_read::filter::WitnessSelection;
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_storage_encoding::index_key::{KeyRange, split_ordered_component};
use rtdb_storage_encoding::coord::{LogCut, LogId, Version};
use rtdb_domain::scope::RowAccess;

use super::candidate::{Candidate, Decided, NotApplied};
use super::decide::{Decision, TypedArtifacts};
use rtdb_storage_encoding::coord::TimedCut as Cut;
use super::db_writer::{event_after, event_version, point, row_read, typed_row, whole_table};
use crate::record_effect::Effect;
use rtdb_fold_persisted::persisted::{CountRange, ReadKey};
use rtdb_fold_core::erasure::{EraseMark, Slot};
use super::state::View;
use super::*;
use rtdb_submit::submit::BatchOutcome;
use rtdb_query::judge::{Resolution, SubmitJudge};
use crate::adapter::SubmitFrame;
use super::frame::GrantedTime;
use rtdb_submit::submit::{
    self as adapter, ChangeError, Evidence, ExpiredEvent, Head, IndexedGuardBasis, IndexedGuardError,
    IndexedGuardSelection, Refusal, RetainedReceipt, TableChanges, UniqueRead, UnitVersion, VersionAt,
};
use rtdb_query::submit::Predecessor;
use crate::typed::cells;
use rtdb_index::lifecycle::SectionCoverage;
use rtdb_read::filter::Predicate;
use rtdb_typed_index::seek as index;
use rtdb_typed_index::seek::Index;
use rtdb_schema::model::{self as typed, Defined, TableDef, TableName};
use rtdb_query::sections::seek::PartitionSeeks;
use crate::erased_units;
use rtdb_index::section::{SectionKey, SignedEntry};
use rtdb_index_witness::{footprint::{Effect as Matched, Use}, witness::WitnessEvidence};
use rtdb_query::sections::query_witness::QueryReplay;

/// How long an adapter receipt answers a retry by default, as the lifecycle's retry keys do, and at most.
pub use rtdb_domain::retry_identity::RECEIPT_RETENTION as ADAPTER_RECEIPT_RETENTION;

/// The retention of an adapter receipt configured to `configured` in a database keeping `history_window`: bounded by the
/// window, past which the guards a retry was judged under are no longer readable, and by [`ADAPTER_RECEIPT_RETENTION`],
/// past which the archive no longer keeps the frame a retry returns.
pub fn adapter_receipt_retention(configured: std::time::Duration, history_window: std::time::Duration) -> std::time::Duration {
    match shortest(configured.as_nanos(), ADAPTER_RECEIPT_RETENTION.as_nanos(), history_window.as_nanos()) {
        Retention::Configured => configured,
        Retention::Standard => ADAPTER_RECEIPT_RETENTION,
        Retention::Window => history_window,
    }
}

pub(super) use rtdb_domain::lapse::expired_deadline;

fn entity_id(id: &[u8]) -> EntityId {
    EntityId::Binary(id.to_vec())
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod adapter_resolve_w35_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod basis_held;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod closing_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod counted_erase;
mod judgment;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod licence;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod live_verdict;
mod lowering;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod page_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod part_room;
mod predecessor;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod predecessor_step;
mod read_pieces;
mod replay;

pub(super) use judgment::{AdapterResolve, answer, resolve_adapter};
pub(super) use lowering::{Lowered, LoweredOp, TypedBatch, closed_units, lower, lower_batch, step_into_op, steps_require_batch_own_tracking};
pub(super) use predecessor::{definitions, definitions_arc, erased_unit, read_keys};
pub(super) use replay::{AuthorSubmission, check_record, check_record_with_author};

use adapter_resolve_w35_step::{Miss, Retention, missed, shortest};
pub(super) use judgment::recorded_refusal;
use lowering::reclaim_effects;
pub(super) use predecessor::Piece;
pub(super) use predecessor_step::is_closed;
use predecessor::{ViewPredecessor, definitions_at};
use predecessor_step::GuardSeek;

#[cfg(test)]
use predecessor::change_keys;
#[cfg(test)]
pub(crate) use replay::check_decision;

pub(super) mod erasure;
mod witness;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod witness_line;
mod expiry;
mod receipt_admission;
pub(super) use receipt_admission::retry_adapter;
mod rows;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod whole_change;
mod staged;

pub(super) use expiry::{expired_event, verify_expiry_transfers};
use expiry::{expired_put, expiry_group, expiring_rows};
use rows::{
    change_basis_time, changed_points, changed_rows, definition_at_or_before, entity_rows, erased_rows, family_members,
    place_changes, points, prefix_eligible, rows_since, seeks, selected_rows, sought_rows, staged_absence_rows,
    staged_place_changes, standing, unmasked, unmasked_generation, untold,
};
pub use witness::live_witness;
use witness_line::WitnessCheck;
use witness::{witnessed_changes, indexed_guard_selection, answer_changed, inherited_erase_since, ledger_erase_after};
#[cfg(test)]
use witness::{WitnessPart, first_calibration, first_router_change, judge_unchanged_witness_parts, judge_witness_parts};

/// Ask for every missing read in one round.
/// A caller filling its own destination must discard it if the round fails.
fn read_round<K>(keys: impl IntoIterator<Item = K>, mut read: impl FnMut(K) -> Result<()>) -> Result<()> {
    let mut missing = None;
    for key in keys {
        if let Err(error) = read(key) { note_miss(&mut missing, error)?; }
    }
    missing.map_or(Ok(()), Err)
}

pub(super) fn all_read<T>(reads: impl IntoIterator<Item = Result<T>>) -> Result<Vec<T>> {
    let reads = reads.into_iter();
    let count = reads.size_hint().0;
    let mut found = Vec::new();
    read_round(reads, |read| {
        let value = read?;
        if found.is_empty() { found.reserve_exact(count); }
        found.push(value);
        Ok(())
    })?;
    Ok(found)
}

/// Every unit is asked for at once. The reads of the write itself come first.
fn note_miss(missing: &mut Option<Anomaly>, error: Anomaly) -> Result<()> {
    let erases_unknown = error.code == rtdb_domain::errors::ERASES_NOT_KNOWN;
    match missed(db_writer::needs_reads(&error), erases_unknown, missing.is_some()) {
        Miss::Kept => *missing = Some(error),
        Miss::Passed => {}
        Miss::Ends => return Err(error),
    }
    Ok(())
}

#[cfg(test)]
mod tests;
