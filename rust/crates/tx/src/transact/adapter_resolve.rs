//! `rtdb.data.v1.Submit` over typed tables, resolved in the ordered transaction pipeline (`dev/doc/typed-tables.adoc`).
//!
//! A typed table is an ordinary table: each row's entity id is its `_id` bytes under the keyed iid, stored as
//! [`cells`] describes, with its definition a row of the registry [`cells::definitions`].
//! A submission resolves against [`ViewPredecessor`], the immutable predecessor the prefetched view gives it, and its
//! typed writes are lowered to ordinary declarations, puts, deletes and erases.
//! Its record carries its submit frame, which a follower checks the record against instead of resolving it again.

use std::borrow::Cow;
use rtdb_typed::summary_witness::SummaryWitness;
use rtdb_typed::filter::WitnessSelection;
use rtdb_typed::place_census;
use rtdb_format::event::{StoredEvent, StoredOperation};
use rtdb_value::index_key::{KeyRange, split_ordered_place};
use rtdb_value::coord::{LogCut, LogId, Version};
use rtdb_value::labels::RowAccess;

use super::candidate::{Candidate, Decided};
use super::decide::{Decision, TypedArtifacts};
use rtdb_value::coord::TimedCut as Cut;
use super::db_writer::{event_after, event_version, point, typed_point, whole_table};
use crate::record_effect::Effect;
use rtdb_fold_persisted::persisted::{CountRange, ReadKey};
use rtdb_fold_core::erasure::{EraseMark, Slot};
use super::state::View;
use super::*;
use {rtdb_typed::judge::{BatchOutcome, Resolution, SubmitJudge}, crate::adapter::SubmitFrame};
use super::frame::GrantedTime;
use rtdb_typed::submit::{self as adapter, ChangeError, Evidence, ExpiredEvent, Head, HeldDeadline, IndexedGuardBasis, IndexedGuardError, IndexedGuardSelection, Predecessor, Refusal, RetainedReceipt, TableChanges, UniqueRead, UnitVersion, VersionAt};
use {
    crate::typed::cells,
    rtdb_index::lifecycle::SectionCoverage,
    rtdb_typed::{filter::Predicate, seek::{self as index, Index, PlaceSeeks}, model::{self as typed, Defined, TableDef, TableName}},
};
use crate::erased_units;
use rtdb_index::section::{SectionKey, SignedEntry};
use rtdb_index_witness::{footprint::{Effect as Matched, Use}, witness::WitnessEvidence};
use rtdb_typed::recorded_answer::RecordedAnswer;


/// How long an adapter receipt answers a retry by default, as the lifecycle's retry keys do.
pub const ADAPTER_RECEIPT_RETENTION: std::time::Duration = std::time::Duration::from_secs(24 * 3600);

/// The retention of an adapter receipt configured to `configured` in a database keeping `history_window`: bounded by the
/// window, past which the guards a retry was judged under are no longer readable.
pub fn adapter_receipt_retention(configured: std::time::Duration, history_window: std::time::Duration) -> std::time::Duration {
    configured.min(history_window)
}

/// The instant a receipt, or a retry, stamped `time` stops answering: `retention` armed on `time` by the one arming rule
/// ([`rtdb_value::lapse::arm`]), rounded up. `None` past the timestamp range: a retention never armed never lapses, so
/// the receipt keeps answering (silence never ends a claim).
pub(super) fn receipt_deadline(time: Timestamp, retention: std::time::Duration) -> Option<Timestamp> {
    rtdb_value::lapse::arm(time, retention)
}

/// Whether a receipt, or a retry, stamped `time` has expired once the folded keeper-witnessed lower bound on now
/// passes its [`receipt_deadline`]. The node's clock never decides it, so every replica of the log agrees.
pub(super) fn receipt_expired(time: Timestamp, retention: std::time::Duration, witnessed_lo: Option<Timestamp>) -> bool {
    receipt_deadline(time, retention).is_some_and(|deadline| rtdb_value::lapse::lapsed(deadline, witnessed_lo))
}

fn entity_id(id: &[u8]) -> EntityId {
    EntityId::Binary(id.to_vec())
}

mod binding;
mod judgment;
mod lowering;
mod predecessor;
mod replay;

pub use binding::probe_single_log_descendant_bindings;
pub(super) use binding::{check_binding_copy, require_vacant_unit_binding};
pub(super) use judgment::{AdapterResolve, answer, resolve_adapter};
pub(super) use lowering::{LoweredOp, closed_units, lower};
pub(super) use predecessor::{definitions, definitions_arc, erased_unit, read_keys};
pub(super) use replay::check_record;

use binding::{BindingUnitStatus, binding_unit_state, unit_binding_state};
pub(super) use judgment::recorded_refusal;
use lowering::reclaim_effects;
use predecessor::{GuardSeek, ViewPredecessor, definitions_at, head};

#[cfg(test)]
use {binding::check_binding_copy_vacancy, predecessor::change_keys, replay::check_bound_put};

pub(super) mod erasure;
mod witness;
mod deadlines;
mod expiry;
mod receipt_admission;
pub(super) use receipt_admission::retry_adapter;
pub use receipt_admission::retired_sources_evidence;
mod rows;
mod staged;

pub(super) use deadlines::cancelled_deadlines;
pub(super) use expiry::{expired_event, verify_expiry_transfers};
use deadlines::{deadline_ranges, held_deadlines};
use expiry::{expired_put, expiry_group, expiring_rows};
use rows::{
    change_basis_time, changed_rows, definition_at_or_before, entity_rows, family_members, place_changes,
    points, prefix_eligible, seeks, selected_rows, sought_rows, staged_absence_rows,
    staged_place_changes, unmasked, unmasked_generation,
};
pub use witness::{Owns, OwnsTablePlace, WitnessPart, indexed_guard_part, witness_part, witness_part_for_tables, judge_unchanged_witness_parts, judge_witness_parts, live_witness};
use witness::{WitnessCheck, witnessed_changes, indexed_guard_selection, answer_changed, ledger_erase_after, inherited_erase_since};
#[cfg(test)]
use witness::{first_calibration, first_router_change};

/// Every read of `reads`, each requested before any miss refuses the round, so that one round asks for every read the
/// next needs instead of one at a time.
pub(super) fn all_read<T>(reads: impl IntoIterator<Item = Result<T>>) -> Result<Vec<T>> {
    let mut found = Vec::new();
    let mut missing = None;
    for read in reads {
        match read {
            Ok(value) => found.push(value),
            Err(error) if db_writer::needs_reads(&error) => missing = Some(error),
            Err(error) => return Err(error),
        }
    }
    missing.map_or(Ok(found), Err)
}

#[cfg(test)]
mod tests;
