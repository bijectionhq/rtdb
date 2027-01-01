//! Pure verified decision steps for `db_writer.rs`.
//!
//! Covers valid-time read widening, claim-read dispatch, generation filtering, kept-event
//! authentication checks, table-drop cut checks, pin settlement, OID restaging convergence,
//! application-table filtering, and text-publication mode selection.
//!
//! `verification/verus/fold_tx_engine_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a read of a row must widen to `Timestamp::MIN` (typed data table that is not a bound).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> is_typed_data && !is_bound_table,
))]
pub fn reads_all_valid_time(is_typed_data: bool, is_bound_table: bool) -> bool {
    is_typed_data && !is_bound_table
}

/// Read mode for judging a claimed row at a cut.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClaimReadKind {
    ChangesSince,
    FullHistory,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is ChangesSince <==> standing,
        out is FullHistory <==> !standing,
))]
pub fn claim_read_kind(standing: bool) -> ClaimReadKind {
    if standing {
        ClaimReadKind::ChangesSince
    } else {
        ClaimReadKind::FullHistory
    }
}

/// Whether a version belongs to the current table generation (deletes always pass; puts must not predate it).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !has_cells || !predates_gen,
))]
pub fn version_in_generation(has_cells: bool, predates_gen: bool) -> bool {
    !has_cells || !predates_gen
}

/// Whether a `ReceiptRow`'s admission column holds a non-empty binary payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> is_binary && bytes_len > 0,
))]
pub fn receipt_admission_present(is_binary: bool, bytes_len: usize) -> bool {
    is_binary && bytes_len > 0
}

/// Authenticates a kept event's target table, place, IID, and ended-version membership.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> same_table && same_place && same_iid && version_ended,
))]
pub fn kept_event_target_valid(
    same_table: bool,
    same_place: bool,
    same_iid: bool,
    version_ended: bool,
) -> bool {
    same_table && same_place && same_iid && version_ended
}

/// Authenticates a kept event's projection identity and table generation at the cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> same_projection && match table_generation {
            Some(g) => g == event_generation,
            None => false,
        },
))]
pub fn kept_event_section_valid(
    same_projection: bool,
    table_generation: Option<u64>,
    event_generation: u64,
) -> bool {
    let gen_matches = match table_generation {
        Some(g) => g == event_generation,
        None => false,
    };
    same_projection && gen_matches
}

/// The first fact of a kept event that its sealed record contradicts.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeptEventFault {
    Record,
    Row,
    Section,
    Owner,
    Expired,
}

/// Judges a kept event by each fact that its record states. Only an event that agrees with all of them is settled.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> record && row && section && owner && unexpired,
        out == Some(KeptEventFault::Record) <==> !record,
        out == Some(KeptEventFault::Row) <==> record && !row,
        out == Some(KeptEventFault::Section) <==> record && row && !section,
        out == Some(KeptEventFault::Owner) <==> record && row && section && !owner,
))]
pub fn kept_event_fault(record: bool, row: bool, section: bool, owner: bool, unexpired: bool) -> Option<KeptEventFault> {
    if !record { return Some(KeptEventFault::Record); }
    if !row { return Some(KeptEventFault::Row); }
    if !section { return Some(KeptEventFault::Section); }
    if !owner { return Some(KeptEventFault::Owner); }
    if unexpired { None } else { Some(KeptEventFault::Expired) }
}

/// Whether a put stores its row under a byte key. The id says so, whoever decided the record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !out <==> !typed && !binary_id,
))]
pub fn stores_byte_key(typed: bool, binary_id: bool) -> bool {
    typed || binary_id
}

/// Whether a table definition ended at `cut_position` (dropped or redeclared with a fresh generation).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> dropped || generation == cut_position,
))]
pub fn table_ended_at_cut(dropped: bool, generation: u64, cut_position: u64) -> bool {
    dropped || generation == cut_position
}

/// Whether a folded receipt settles its armed history pins as committed.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> outcome_is_then && adapter_applied,
))]
pub fn pins_settled_as_committed(outcome_is_then: bool, adapter_applied: bool) -> bool {
    outcome_is_then && adapter_applied
}

/// Only a prefetch miss yields a key to retry. Preserve every other failure intact.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        missed ==> out == Ok(key),
        !missed ==> out == Err(error),
))]
pub fn route_read_failure<K, E>(missed: bool, key: K, error: E) -> Result<K, E> {
    if missed { Ok(key) } else { Err(error) }
}

/// With no addressed table there is no OID to reconcile.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (match addressed {
        None => true,
        Some((left, right)) => left == right,
    }),
))]
pub fn oid_stable(addressed: Option<(Option<u32>, Option<u32>)>) -> bool {
    match addressed {
        None | Some((None, None)) => true,
        Some((Some(a), Some(b))) => a == b,
        Some((Some(_), None)) | Some((None, Some(_))) => false,
    }
}

/// Whether `stage_unsettled` can stage in one pass without estimating new table OIDs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> renewed_empty && all_addressed_known,
))]
pub fn stage_single_pass(renewed_empty: bool, all_addressed_known: bool) -> bool {
    renewed_empty && all_addressed_known
}

/// Whether `count_key` reads presence across columns or a bounded key range.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CountReadKind {
    Present,
    KeyRange,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Present <==> unbounded,
        out is KeyRange <==> !unbounded,
))]
pub fn count_read_kind(unbounded: bool) -> CountReadKind {
    if unbounded {
        CountReadKind::Present
    } else {
        CountReadKind::KeyRange
    }
}

/// Whether the writer authors signed `RowAddresses` slots for this staged record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> is_author && schema_admitted,
))]
pub fn address_authoring_enabled(is_author: bool, schema_admitted: bool) -> bool {
    is_author && schema_admitted
}

/// Mode for advancing `DbHead` at a cut (expiry sweep vs normal transaction).
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdvanceMode {
    Sweep,
    Normal,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Sweep <==> sweep,
        out is Normal <==> !sweep,
))]
pub fn advance_mode(sweep: bool) -> AdvanceMode {
    if sweep {
        AdvanceMode::Sweep
    } else {
        AdvanceMode::Normal
    }
}

/// Whether an author plans text-erase source transitions for the current write.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> admits_corrections && has_erase_effect,
))]
pub fn author_text_erases_planned(admits_corrections: bool, has_erase_effect: bool) -> bool {
    admits_corrections && has_erase_effect
}

/// Whether `stage_over` must restage without due-room counting because text updates overflowed the room.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> due_counted && has_updates && !leaves_room,
))]
pub fn text_writes_restage_needed(
    due_counted: bool,
    has_updates: bool,
    leaves_room: bool,
) -> bool {
    due_counted && has_updates && !leaves_room
}

/// Validates exclusivity between expiry-folded count projections and grouped contributions.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> is_expiry_folded_count != has_group,
))]
pub fn expiry_fold_group_valid(is_expiry_folded_count: bool, has_group: bool) -> bool {
    is_expiry_folded_count != has_group
}

/// Whether a table receives incremental census-index updates (included in census and not dropped).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> included && !dropped,
))]
pub fn census_table_applies(included: bool, dropped: bool) -> bool {
    included && !dropped
}

/// Whether an erase-after check has already detected an erasure via retired entries or open closings.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> retired_after || closing_after || named_after,
))]
pub fn erased_after_metadata_hit(
    retired_after: bool,
    closing_after: bool,
    named_after: bool,
) -> bool {
    retired_after || closing_after || named_after
}

