//! Pure verified decision steps for index derivation, text-epoch replay, witness filtering,
//! and section publication carved from `tx/src/typed/derive.rs`.
//!
//! `verification/verus/w8_tx_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Classification of one history event during `asserted` timeline replay.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum AssertedEventAction {
    SkipErased,
    SkipPriorGeneration,
    ShowPut,
    HideOther,
}

/// Classification of an unheld text-statistics section key.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum UnheldNameKind {
    Own,
    Other,
    Undeclared,
    Unexplained,
}

/// Action for a replayed text-statistics edit at one `(name, place)`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReplayTextAction {
    RefuseConflict,
    SkipOtherBuildUncounted,
    Publish,
}

/// Registry read plan for `TypedProjections::maintained_for`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RegistryReadPlan {
    WholeTable,
    Point,
    Skip,
}

/// Classifies one history event in `asserted`: hidden erases and prior-generation puts are skipped,
/// unmasked puts show, and deletes/erases/masked puts hide.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is SkipErased <==> (!is_erase && slot_is_erased),
        out is SkipPriorGeneration <==> (!(!is_erase && slot_is_erased) && is_put && predates_gen),
        out is ShowPut <==> (!(!is_erase && slot_is_erased) && is_put && !predates_gen && slot_is_none),
        out is HideOther <==> (
            !(!is_erase && slot_is_erased)
            && !(is_put && predates_gen)
            && !(is_put && !predates_gen && slot_is_none)
        ),
))]
pub fn classify_asserted_event(
    is_erase: bool,
    slot_is_erased: bool,
    slot_is_none: bool,
    is_put: bool,
    predates_gen: bool,
) -> AssertedEventAction {
    if !is_erase && slot_is_erased {
        AssertedEventAction::SkipErased
    } else if is_put && predates_gen {
        AssertedEventAction::SkipPriorGeneration
    } else if is_put && slot_is_none {
        AssertedEventAction::ShowPut
    } else {
        AssertedEventAction::HideOther
    }
}

/// Classifies an unheld text-statistics key relative to this build's known typed and SQL indexes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Own <==> is_own,
        out is Other <==> (!is_own && is_typed_other),
        out is Undeclared <==> (!is_own && !is_typed_other && is_known_or_dropped_table),
        out is Unexplained <==> (!is_own && !is_typed_other && !is_known_or_dropped_table),
))]
pub fn classify_unheld_name(
    is_own: bool,
    is_typed_other: bool,
    is_known_or_dropped_table: bool,
) -> UnheldNameKind {
    if is_own {
        UnheldNameKind::Own
    } else if is_typed_other {
        UnheldNameKind::Other
    } else if is_known_or_dropped_table {
        UnheldNameKind::Undeclared
    } else {
        UnheldNameKind::Unexplained
    }
}

/// When a write touches no typed tables, any replay text-write map must be empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!has_replay || replay_empty),
))]
pub fn empty_typed_replay_valid(has_replay: bool, replay_empty: bool) -> bool {
    !has_replay || replay_empty
}

/// Whether automatic expiry tracking runs for a table write.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (table_expires && has_expiry_changes),
))]
pub fn expiry_tracking_enabled(table_expires: bool, has_expiry_changes: bool) -> bool {
    table_expires && has_expiry_changes
}

/// Whether a committed router matches a table and generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (router_gen == table_gen && same_table),
))]
pub fn router_matches_table_generation(
    router_gen: u64,
    table_gen: u64,
    same_table: bool,
) -> bool {
    router_gen == table_gen && same_table
}

/// Judges one replayed text-statistics edit against erase evidence and local epochs.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is RefuseConflict <==> erase_covers,
        out is SkipOtherBuildUncounted <==> (!erase_covers && !name_is_own && is_advance && !has_epochs),
        out is Publish <==> (!erase_covers && (name_is_own || !is_advance || has_epochs)),
))]
pub fn replay_text_edit_action(
    erase_covers: bool,
    name_is_own: bool,
    is_advance: bool,
    has_epochs: bool,
) -> ReplayTextAction {
    if erase_covers {
        ReplayTextAction::RefuseConflict
    } else if !name_is_own && is_advance && !has_epochs {
        ReplayTextAction::SkipOtherBuildUncounted
    } else {
        ReplayTextAction::Publish
    }
}

/// A committed witness event must carry a nonnegative transaction position strictly after `after_pos`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (has_position && tx_nonneg && at > after_pos),
))]
pub fn witness_event_after_valid(
    has_position: bool,
    tx_nonneg: bool,
    at: u64,
    after_pos: u64,
) -> bool {
    has_position && tx_nonneg && at > after_pos
}

/// Whether a signed witness entry's expiry payload has already expired at `live_at`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (has_expiry && expiry <= live_at),
))]
pub fn witness_entry_expired(has_expiry: bool, expiry: i64, live_at: i64) -> bool {
    has_expiry && expiry <= live_at
}

/// Whether a stored event yields a retained image in the table's current generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (is_put && !predates_gen),
))]
pub fn retained_put_in_generation(is_put: bool, predates_gen: bool) -> bool {
    is_put && !predates_gen
}

/// Whether a publication record carries any section retirement, addition, or backfill to verify.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!retired_empty || !added_empty || has_backfill),
))]
pub fn section_publication_needs_check(
    retired_empty: bool,
    added_empty: bool,
    has_backfill: bool,
) -> bool {
    !retired_empty || !added_empty || has_backfill
}

/// Whether detached-stage overlap checks are needed for a section publication.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!retiring_empty || !added_empty),
))]
pub fn section_publication_needs_detached_check(
    retiring_empty: bool,
    added_empty: bool,
) -> bool {
    !retiring_empty || !added_empty
}

/// Retiring identities must all be detached, and newly added identities must be disjoint from detached stages.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (retiring_subset_detached && added_disjoint_detached),
))]
pub fn section_publication_detached_valid(
    retiring_subset_detached: bool,
    added_disjoint_detached: bool,
) -> bool {
    retiring_subset_detached && added_disjoint_detached
}

/// Selects how `maintained_for` reads the definition registry for an optional target table.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is WholeTable <==> !has_table,
        out is Point <==> (has_table && has_point),
        out is Skip <==> (has_table && !has_point),
))]
pub fn registry_read_plan(has_table: bool, has_point: bool) -> RegistryReadPlan {
    if !has_table {
        RegistryReadPlan::WholeTable
    } else if has_point {
        RegistryReadPlan::Point
    } else {
        RegistryReadPlan::Skip
    }
}

/// Whether a table's definition and generation remained unchanged across a registry update.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (same_def && next_gen == held_gen),
))]
pub fn table_definition_unchanged(same_def: bool, next_gen: u64, held_gen: u64) -> bool {
    same_def && next_gen == held_gen
}

/// Whether a newly defined table begins maintaining non-temporal text sections.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!is_valid_time && !begun_empty),
))]
pub fn begun_text_table_eligible(is_valid_time: bool, begun_empty: bool) -> bool {
    !is_valid_time && !begun_empty
}

/// Whether a staged write event belongs to the post-erase row set of a place.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (inserted_here || row_already_present),
))]
pub fn place_after_erase_takes_event(
    inserted_here: bool,
    row_already_present: bool,
) -> bool {
    inserted_here || row_already_present
}

/// Whether a candidate registry event supersedes the currently held newest event for an IID.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == (!has_existing || existing_less),
))]
pub fn event_replaces_newest(has_existing: bool, existing_less: bool) -> bool {
    !has_existing || existing_less
}
