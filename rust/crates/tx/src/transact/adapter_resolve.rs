//! `rtdb.data.v1.Submit` over typed tables, resolved in the ordered transaction pipeline (`dev/doc/typed-tables.adoc`).
//!
//! A typed table is an ordinary table: each row's entity id is its `_id` bytes under the keyed iid, stored as
//! [`cells`] describes, with its definition a row of the registry [`cells::definitions`].
//! A submission resolves against [`ViewPredecessor`], the immutable predecessor the prefetched view gives it, and its
//! typed writes are lowered to ordinary declarations, puts, deletes and erases.
//! Its record carries its submit frame, which a follower checks the record against instead of resolving it again.

use std::borrow::Cow;
use rtdb_typed_model::summary_witness::SummaryWitness;
use rtdb_typed_model::filter::WitnessSelection;
use rtdb_typed_engine::place_census;
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_value::index_key::{KeyRange, split_ordered_place};
use rtdb_value::coord::{LogCut, LogId, Version};
use rtdb_domain::scope::RowAccess;

use super::candidate::{Candidate, Decided, NotApplied};
use super::decide::{Decision, TypedArtifacts};
use rtdb_value::coord::TimedCut as Cut;
use super::db_writer::{event_after, event_version, point, row_read, typed_row, whole_table};
use crate::record_effect::Effect;
use rtdb_fold_persisted::persisted::{CountRange, ReadKey};
use rtdb_fold_core::erasure::{EraseMark, Slot};
use super::state::View;
use super::*;
use rtdb_typed_model::judge::BatchOutcome;
use rtdb_typed_engine::judge::{Resolution, SubmitJudge};
use crate::adapter::SubmitFrame;
use super::frame::GrantedTime;
use rtdb_typed_model::submit::{
    self as adapter, ChangeError, Evidence, ExpiredEvent, Head, HeldDeadline, IndexedGuardBasis, IndexedGuardError,
    IndexedGuardSelection, Refusal, RetainedReceipt, TableChanges, UniqueRead, UnitVersion, VersionAt,
};
use rtdb_typed_engine::submit::Predecessor;
use crate::typed::cells;
use rtdb_index::lifecycle::SectionCoverage;
use rtdb_typed_model::{
    filter::Predicate, model::{self as typed, Defined, TableDef, TableName}, seek::{self as index, Index},
};
use rtdb_typed_engine::seek::PlaceSeeks;
use crate::erased_units;
use rtdb_index::section::{SectionKey, SignedEntry};
use rtdb_index_witness::{footprint::{Effect as Matched, Use}, witness::WitnessEvidence};
use rtdb_typed_engine::recorded_answer::RecordedAnswer;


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
mod binding;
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

pub use binding::probe_single_log_descendant_bindings;
pub(super) use binding::require_vacant_unit_binding;
pub(super) use judgment::{AdapterResolve, answer, resolve_adapter};
pub(super) use lowering::{Lowered, LoweredOp, closed_units, lower};
pub(super) use predecessor::{definitions, definitions_arc, erased_unit, read_keys};
pub(super) use licence::Occasion;
pub(super) use replay::check_record;

use adapter_resolve_w35_step::{Miss, Retention, missed, shortest};
use binding::{binding_unit_state, unit_binding_state};
use predecessor_step::BindingUnitStatus;
pub(super) use judgment::recorded_refusal;
use lowering::reclaim_effects;
pub(super) use predecessor::Piece;
pub(super) use predecessor_step::is_closed;
use predecessor::{ViewPredecessor, definitions_at};
use predecessor_step::GuardSeek;

#[cfg(test)]
use {predecessor::change_keys, replay::check_bound_put};
#[cfg(test)]
pub(crate) use replay::check_decision;

pub(super) mod erasure;
mod witness;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod witness_line;
mod deadlines;
mod expiry;
mod receipt_admission;
pub(super) use receipt_admission::retry_adapter;
mod rows;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod whole_change;
mod staged;

pub(super) use deadlines::{cancelled_deadlines, emptied_rows};
pub(super) use expiry::{expired_event, verify_expiry_transfers};
use deadlines::{AskedRow, asked_row, deadline_ranges, erase_names_row, held_deadlines};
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

/// Every read of `reads`, each requested before any miss refuses the round, so that one round asks for every read the
/// next needs instead of one at a time.
pub(super) fn all_read<T>(reads: impl IntoIterator<Item = Result<T>>) -> Result<Vec<T>> {
    let mut found = Vec::new();
    let mut missing: Option<Anomaly> = None;
    for read in reads {
        match read {
            Ok(value) => found.push(value),
            Err(error) => note_miss(&mut missing, error)?,
        }
    }
    missing.map_or(Ok(found), Err)
}

/// Every unit is asked for at once. The reads of the write itself come first.
fn note_miss(missing: &mut Option<Anomaly>, error: Anomaly) -> Result<()> {
    let erases_unknown = error.code == rtdb_erase_ledger::errors::ERASES_NOT_KNOWN;
    match missed(db_writer::needs_reads(&error), erases_unknown, missing.is_some()) {
        Miss::Kept => *missing = Some(error),
        Miss::Passed => {}
        Miss::Ends => return Err(error),
    }
    Ok(())
}

#[cfg(test)]
mod tests;
