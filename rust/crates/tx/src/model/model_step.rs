//! Pure Verus-verified decision predicates for `tx/src/model.rs`.
//!
//! `verification/verus/w12_ta_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Resolution kind for a native row cell value.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CellKind {
    Literal,
    TxTime,
    TxBasis,
}

/// Whether a cut at `position` lies strictly below the shared answer floor `floor`.
#[cfg_attr(verus_keep_ghost, verus_spec(passed =>
    ensures
        passed == (position < floor),
))]
pub fn answer_floor_passed(position: u64, floor: u64) -> bool {
    position < floor
}

/// Whether an optional fingerprint input is present and must be mixed into the retry digest.
#[cfg_attr(verus_keep_ghost, verus_spec(bind =>
    ensures
        bind == has_input,
))]
pub fn should_bind_fingerprint(has_input: bool) -> bool {
    has_input
}

/// Whether an adapter submission itself requires predecessor reads to decide unique constraints.
#[cfg_attr(verus_keep_ghost, verus_spec(reads =>
    ensures
        reads == (has_unique_conditions || has_require_unique_op),
))]
pub fn adapter_reads_for_decision(
    has_unique_conditions: bool,
    has_require_unique_op: bool,
) -> bool {
    has_unique_conditions || has_require_unique_op
}

/// Whether a guarded write requires predecessor reads before deciding its branch.
#[cfg_attr(verus_keep_ghost, verus_spec(reads =>
    ensures
        reads == (has_guards || has_requires || adapter_reads || has_if_absent_put),
))]
pub fn write_reads_for_decision(
    has_guards: bool,
    has_requires: bool,
    adapter_reads: bool,
    has_if_absent_put: bool,
) -> bool {
    has_guards || has_requires || adapter_reads || has_if_absent_put
}

/// Whether a `Grant` refusal was `Ungranted::Uncovered` rather than a time-refusal reason.
#[cfg_attr(verus_keep_ghost, verus_spec(uncovered =>
    ensures
        uncovered == is_uncovered,
))]
pub fn ungranted_is_uncovered(is_uncovered: bool) -> bool {
    is_uncovered
}

/// Resolves a native `Cell` variant into its concrete `CellKind`.
#[cfg_attr(verus_keep_ghost, verus_spec(kind =>
    ensures
        kind is Literal <==> is_value,
        kind is TxTime <==> (!is_value && is_tx_time),
        kind is TxBasis <==> (!is_value && !is_tx_time),
))]
pub fn cell_resolution_kind(is_value: bool, is_tx_time: bool) -> CellKind {
    if is_value {
        CellKind::Literal
    } else if is_tx_time {
        CellKind::TxTime
    } else {
        CellKind::TxBasis
    }
}

/// Only the operations actually carried by this request can retain its authenticated actor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if adds_counters { actor } else { None },
))]
pub(crate) fn counter_actor_for<T>(actor: Option<T>, adds_counters: bool) -> Option<T> {
    if adds_counters { actor } else { None }
}

/// Both an unauthenticated add and an extraneous actor invalidate the encoding.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (adds_counters <==> has_actor),
))]
pub(crate) fn counter_actor_matches(adds_counters: bool, has_actor: bool) -> bool {
    adds_counters == has_actor
}
