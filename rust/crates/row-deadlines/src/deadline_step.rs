//! Pure verified decision steps for `row-deadlines/src/lib.rs`.
//!
//! Covers due-target classification, removal emptiness/membership, timer rearm retention,
//! paged slot scanning, slot-edit and fired-slot transitions, birth/inherited version gates,
//! automatic expiry staging, and CoW tree apply/empty-root invariants.
//!
//! `verification/verus/coord_engine_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure mirror of `DueTarget` for verified routing decisions.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum TargetKind {
    Unsharded,
    Shard(u32),
}

/// Whether a due target names an unsharded home owner.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> target is Unsharded,
))]
pub fn target_is_unsharded(target: TargetKind) -> bool {
    matches!(target, TargetKind::Unsharded)
}

/// Whether a `RowRemovals` set removes no rows, tables, or single slots.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (rows_empty && tables_empty && slots_empty),
))]
pub fn removals_empty(rows_empty: bool, tables_empty: bool, slots_empty: bool) -> bool {
    rows_empty && tables_empty && slots_empty
}

/// A row is removed when it is listed directly or its table is dropped.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (in_rows || table_removed),
))]
pub fn row_is_removed(in_rows: bool, table_removed: bool) -> bool {
    in_rows || table_removed
}

/// A restored armed timer is omitted from rearming when the held slots already carry the exact same arming.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !(in_held && same_role && same_event && same_at),
))]
pub fn should_rearm_timer(
    in_held: bool,
    same_role: bool,
    same_event: bool,
    same_at: bool,
) -> bool {
    !(in_held && same_role && same_event && same_at)
}

/// A paged scan completes when the page returned fewer rows than the page limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        page_size > 0,
    ensures
        out <==> row_count < page_size,
))]
pub fn page_is_complete(row_count: usize, page_size: usize) -> bool {
    row_count < page_size
}

/// Action for a single row's slot entry in `edit_rows`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SlotChangeAction {
    Unchanged,
    Delete,
    Store,
}

/// Classifies whether a slot row edit is skipped, deleted, or encoded and stored.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unchanged <==> before_eq_next,
        out is Delete <==> !before_eq_next && next_empty,
        out is Store <==> !before_eq_next && !next_empty,
))]
pub fn slot_change_action(before_eq_next: bool, next_empty: bool) -> SlotChangeAction {
    if before_eq_next {
        SlotChangeAction::Unchanged
    } else if next_empty {
        SlotChangeAction::Delete
    } else {
        SlotChangeAction::Store
    }
}

/// Result of checking a create-only deadline page/root write against a concurrent sweep or conflict.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CreatePageOutcome {
    Created,
    Missing,
    Mismatch,
}

/// Validates the stored bytes after a create-only write finds an existing object (or race with sweep).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Created <==> (applied || (has_stored && bytes_equal)),
        out is Missing <==> (!applied && !has_stored),
        out is Mismatch <==> (!applied && has_stored && !bytes_equal),
))]
pub fn create_page_outcome(
    applied: bool,
    has_stored: bool,
    bytes_equal: bool,
) -> CreatePageOutcome {
    if applied {
        CreatePageOutcome::Created
    } else if !has_stored {
        CreatePageOutcome::Missing
    } else if bytes_equal {
        CreatePageOutcome::Created
    } else {
        CreatePageOutcome::Mismatch
    }
}

/// Transition of a fired slot between the prior and next slot maps.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FiredTransition {
    Unchanged,
    Ended,
    Added,
    Replaced,
}

/// Classifies how a fired slot entry changes between `previous` and `pending`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unchanged <==> ((!was_pending && !now_pending) || (was_pending && now_pending && same_firing)),
        out is Ended <==> (was_pending && !now_pending),
        out is Added <==> (!was_pending && now_pending),
        out is Replaced <==> (was_pending && now_pending && !same_firing),
))]
pub fn fired_slot_transition(
    was_pending: bool,
    now_pending: bool,
    same_firing: bool,
) -> FiredTransition {
    match (was_pending, now_pending) {
        (false, false) => FiredTransition::Unchanged,
        (true, false) => FiredTransition::Ended,
        (false, true) => FiredTransition::Added,
        (true, true) => {
            if same_firing {
                FiredTransition::Unchanged
            } else {
                FiredTransition::Replaced
            }
        }
    }
}

/// Action when visiting one entry in `moved_automatic_expiries`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum MovedExpiryAction {
    KeyMismatch,
    Collect,
    Skip,
}

/// Validates an automatic-expiry row key and decides whether to include it in the moved handoff set.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is KeyMismatch <==> !same_key,
        out is Collect <==> (same_key && is_moved),
        out is Skip <==> (same_key && !is_moved),
))]
pub fn moved_expiry_action(same_key: bool, is_moved: bool) -> MovedExpiryAction {
    if !same_key {
        MovedExpiryAction::KeyMismatch
    } else if is_moved {
        MovedExpiryAction::Collect
    } else {
        MovedExpiryAction::Skip
    }
}

/// Action when visiting one indexed fired-row entry in `visit_fired`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FiredVisitAction {
    KeyMismatch,
    Skip,
    Visit,
}

/// Validates a fired-row entry's indexed key and range membership before invoking the visitor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is KeyMismatch <==> !same_key,
        out is Skip <==> (same_key && !in_range),
        out is Visit <==> (same_key && in_range),
))]
pub fn fired_visit_action(same_key: bool, in_range: bool) -> FiredVisitAction {
    if !same_key {
        FiredVisitAction::KeyMismatch
    } else if !in_range {
        FiredVisitAction::Skip
    } else {
        FiredVisitAction::Visit
    }
}

/// Automatic-expiry staging is a no-op when both removals and entries are empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (removals_empty && entries_empty),
))]
pub fn expiry_stage_noop(removals_empty: bool, entries_empty: bool) -> bool {
    removals_empty && entries_empty
}

/// Edit action for one automatic-expiry index key (`row_key` or `time_key`).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ExpiryEditAction {
    RemovePendingEdit,
    WriteDelete,
    WritePut,
}

/// Decides whether an automatic-expiry key edit is unchanged, deleted, or written.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is RemovePendingEdit <==> ((!has_existing && !armed) || (has_existing && armed && matches_existing)),
        out is WriteDelete <==> (has_existing && !armed),
        out is WritePut <==> (armed && (!has_existing || !matches_existing)),
))]
pub fn expiry_edit_action(
    armed: bool,
    has_existing: bool,
    matches_existing: bool,
) -> ExpiryEditAction {
    if armed {
        if has_existing && matches_existing {
            ExpiryEditAction::RemovePendingEdit
        } else {
            ExpiryEditAction::WritePut
        }
    } else if has_existing {
        ExpiryEditAction::WriteDelete
    } else {
        ExpiryEditAction::RemovePendingEdit
    }
}

/// A CoW tree apply is a no-op when there are neither edits nor an inline rewind cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (edits_empty && !has_inline_cut),
))]
pub fn apply_noop(edits_empty: bool, has_inline_cut: bool) -> bool {
    edits_empty && !has_inline_cut
}

/// An empty resulting CoW tree is valid only when no inline rewind cut is being attached.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> !has_inline_cut,
))]
pub fn empty_root_valid(has_inline_cut: bool) -> bool {
    !has_inline_cut
}

/// A named-slot lookup matches only when the slot exists and hashes back to the requested timer id.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (has_slot && same_id),
))]
pub fn named_slot_matches(has_slot: bool, same_id: bool) -> bool {
    has_slot && same_id
}
