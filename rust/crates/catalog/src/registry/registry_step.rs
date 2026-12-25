//! Pure verified decision steps for `registry.rs`.
//!
//! Covers sketch generation counters, row-delta folding bounds, schema/definition/placement
//! recording gates, definition event end-marking, allocation diff steps, and unnamed-sketch
//! drop eligibility.
//!
//! `verification/verus/coord_engine_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Pure sketch-generation pair `(changes, cleared)`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct SketchGen {
    pub changes: u64,
    pub cleared: u64,
}

/// Advances the change count of a table's column sketches by one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        changes < u64::MAX,
    ensures
        out.changes == changes + 1,
        out.cleared == cleared,
))]
pub fn sketch_changed(changes: u64, cleared: u64) -> SketchGen {
    SketchGen {
        changes: changes + 1,
        cleared,
    }
}

/// Advances both change and clear counts together when column sketches are cleared.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        changes < u64::MAX,
    ensures
        out.changes == changes + 1,
        out.cleared == changes + 1,
        out.cleared == out.changes,
))]
pub fn sketch_cleared(changes: u64) -> SketchGen {
    let next = changes + 1;
    SketchGen {
        changes: next,
        cleared: next,
    }
}

/// Whether sketches were cleared strictly after `before_changes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> cleared > before_changes,
))]
pub fn sketch_cleared_since(cleared: u64, before_changes: u64) -> bool {
    cleared > before_changes
}

/// Result of validating and adding a block's row-count delta.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RowDeltaOutcome {
    NegativeDelta,
    Overflow,
    Total(i64),
}

/// Rejects negative deltas and `i64` overflow when folding a block's row delta.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is NegativeDelta <==> delta < 0,
        out is Overflow <==> delta >= 0 && (current as int + delta as int) > i64::MAX as int,
        out is Total <==> delta >= 0 && (current as int + delta as int) <= i64::MAX as int,
        out matches RowDeltaOutcome::Total(total) ==> total as int == current as int + delta as int,
))]
pub fn fold_row_delta(current: i64, delta: i64) -> RowDeltaOutcome {
    if delta < 0 {
        RowDeltaOutcome::NegativeDelta
    } else if current > i64::MAX - delta {
        RowDeltaOutcome::Overflow
    } else {
        RowDeltaOutcome::Total(current + delta)
    }
}

/// A non-built-in schema may only take an oid at or above `first_table_oid`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!is_built_in && oid >= first_table_oid),
))]
pub fn schema_id_allowed(is_built_in: bool, oid: u32, first_table_oid: u32) -> bool {
    !is_built_in && oid >= first_table_oid
}

/// Validation gate for a schema or definition id restored from a schema page.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RecordedIdGate {
    Accept,
    NotBelowHighWater,
    Duplicate,
}

/// Rejects recorded ids at or above `next_oid` and duplicate entries on a schema page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is NotBelowHighWater <==> id >= next_oid,
        out is Duplicate <==> id < next_oid && already_present,
        out is Accept <==> id < next_oid && !already_present,
))]
pub fn recorded_id_gate(id: u32, next_oid: u32, already_present: bool) -> RecordedIdGate {
    if id >= next_oid {
        RecordedIdGate::NotBelowHighWater
    } else if already_present {
        RecordedIdGate::Duplicate
    } else {
        RecordedIdGate::Accept
    }
}

/// Validation gate for a table placement recorded on a schema page.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PlacementRecordGate {
    Accept,
    UnknownTable,
    HomeRecorded,
    Duplicate,
}

/// Checks table existence, non-home class, and uniqueness for a schema-page placement.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is UnknownTable <==> !has_table,
        out is HomeRecorded <==> has_table && is_home,
        out is Duplicate <==> has_table && !is_home && already_placed,
        out is Accept <==> has_table && !is_home && !already_placed,
))]
pub fn recorded_placement_gate(
    has_table: bool,
    is_home: bool,
    already_placed: bool,
) -> PlacementRecordGate {
    if !has_table {
        PlacementRecordGate::UnknownTable
    } else if is_home {
        PlacementRecordGate::HomeRecorded
    } else if already_placed {
        PlacementRecordGate::Duplicate
    } else {
        PlacementRecordGate::Accept
    }
}

/// Action when recording a table's placement class in place.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum HoldPlacementAction {
    Noop,
    Insert,
    ImmutableConflict,
}

/// Placement is immutable once non-home: repeating the same class or `Home` is a no-op;
/// switching an existing placed class is refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Noop <==> (is_home || same_as_held),
        out is ImmutableConflict <==> (!is_home && !same_as_held && already_placed),
        out is Insert <==> (!is_home && !same_as_held && !already_placed),
))]
pub fn hold_placement_action(
    is_home: bool,
    same_as_held: bool,
    already_placed: bool,
) -> HoldPlacementAction {
    if is_home || same_as_held {
        HoldPlacementAction::Noop
    } else if already_placed {
        HoldPlacementAction::ImmutableConflict
    } else {
        HoldPlacementAction::Insert
    }
}

/// Whether an onward definition event ends a previously held definition version on the same row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (onward && same_scope && same_row && !already_ended && !is_same_key),
))]
pub fn definition_end_applies(
    onward: bool,
    same_scope: bool,
    same_row: bool,
    already_ended: bool,
    is_same_key: bool,
) -> bool {
    onward && same_scope && same_row && !already_ended && !is_same_key
}

/// Decision when diffing one definition from another registry in `lacks_of`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DefLacksStep {
    TakeDefinition,
    Skip,
    RowConflict,
    RecordEnd,
}

/// Classifies how a definition version in an allocated registry merges into this registry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is TakeDefinition <==> takes,
        out is Skip <==> !takes && (!has_mine || (same_row && (mine_ended || !other_ended))),
        out is RowConflict <==> !takes && has_mine && !same_row,
        out is RecordEnd <==> !takes && has_mine && same_row && !mine_ended && other_ended,
))]
pub fn definition_lacks_step(
    takes: bool,
    has_mine: bool,
    same_row: bool,
    mine_ended: bool,
    other_ended: bool,
) -> DefLacksStep {
    if takes {
        DefLacksStep::TakeDefinition
    } else if !has_mine {
        DefLacksStep::Skip
    } else if !same_row {
        DefLacksStep::RowConflict
    } else if !mine_ended && other_ended {
        DefLacksStep::RecordEnd
    } else {
        DefLacksStep::Skip
    }
}

/// Whether a non-home placement in an allocated registry is missing or differs from this registry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!is_home && !same_as_held),
))]
pub fn placement_lacks(is_home: bool, same_as_held: bool) -> bool {
    !is_home && !same_as_held
}

/// Advances the allocator's `next_oid` high-water mark only strictly upward.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> other > mine,
        out matches Some(v) ==> v == other && v > mine,
))]
pub fn next_oid_advance(mine: u32, other: u32) -> Option<u32> {
    if other > mine {
        Some(other)
    } else {
        None
    }
}

/// Whether adopting allocations and staged index declarations produces a changed catalog.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (!lacks_empty || !indexes_equal),
))]
pub fn allocations_changed(lacks_empty: bool, indexes_equal: bool) -> bool {
    !lacks_empty || !indexes_equal
}

/// Whether a table's column sketches may still hold a value of an unnamed erased row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        untyped_may_write ==> (out <==> (carries_units && predates)),
        !untyped_may_write ==> (out <==> (!survives_restore && (carries_units || is_units)
            && (holds_undone || (predates && has_earlier)))),
))]
#[allow(clippy::too_many_arguments)]
pub fn unnamed_sketch_needs_drop(
    untyped_may_write: bool,
    carries_units: bool,
    is_units: bool,
    survives_restore: bool,
    predates: bool,
    holds_undone: bool,
    has_earlier: bool,
) -> bool {
    if untyped_may_write {
        carries_units && predates
    } else {
        !survives_restore
            && (carries_units || is_units)
            && (holds_undone || (predates && has_earlier))
    }
}
