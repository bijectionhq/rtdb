//! Pure Verus-verified resolve-stage admission, retry, memory-fault, and parallel-wave sizing
//! decisions for `writer/src/pipeline/writer/decisions.rs`.
//!
//! `verification/verus/w9_we_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Classification of an erase memory-budget refusal that maps to a server-fault operator incident.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EraseMemoryFault {
    HistoryTooLong,
    PageTooLarge,
    Other,
}

/// Retry disposition inside `Writes::apply_resolution` after one attempt fails.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ResolutionRetryAction {
    ShrinkBudget,
    WaitAndRetry,
    ClampToLeast,
    Stop,
}

/// Retry disposition inside `Writes::apply_held_copies` after one attempt fails.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum HeldCopiesRetryAction {
    ShrinkBatch,
    WaitAndRetry,
    Stop,
}

/// Whether a resolve error indicates an ancestor erase outran cached successors or ledgers.
#[cfg_attr(verus_keep_ghost, verus_spec(lags =>
    ensures
        lags == (is_erased_since_basis || is_key_lost),
))]
pub fn lags_an_erase_error(is_erased_since_basis: bool, is_key_lost: bool) -> bool {
    is_erased_since_basis || is_key_lost
}

/// Whether a request requires erase-ancestry admission before deciding.
#[cfg_attr(verus_keep_ghost, verus_spec(needed =>
    ensures
        needed == (uses_erasure || has_bound_or_binding_op),
))]
pub fn needs_erasure_admit_flags(uses_erasure: bool, has_bound_or_binding_op: bool) -> bool {
    uses_erasure || has_bound_or_binding_op
}

/// Whether a workload grant has expired at `now_micros` (inclusive of `expiry_micros`).
#[cfg_attr(verus_keep_ghost, verus_spec(expired =>
    ensures
        expired == (now_micros >= expiry_micros),
))]
pub fn grant_expired(now_micros: i64, expiry_micros: i64) -> bool {
    now_micros >= expiry_micros
}

/// Whether the erase memory-reserve wait loop may sleep and retry again.
#[cfg_attr(verus_keep_ghost, verus_spec(continues =>
    ensures
        continues == (elapsed_micros < limit_micros),
))]
pub fn reserve_wait_continues(elapsed_micros: u128, limit_micros: u128) -> bool {
    elapsed_micros < limit_micros
}

/// Classifies an erase memory-budget refusal into its operator incident kind.
#[cfg_attr(verus_keep_ghost, verus_spec(kind =>
    ensures
        reads_too_long ==> (kind is HistoryTooLong),
        (!reads_too_long && page_too_large) ==> (kind is PageTooLarge),
        (!reads_too_long && !page_too_large) ==> (kind is Other),
))]
pub fn erase_memory_fault_kind(reads_too_long: bool, page_too_large: bool) -> EraseMemoryFault {
    if reads_too_long {
        EraseMemoryFault::HistoryTooLong
    } else if page_too_large {
        EraseMemoryFault::PageTooLarge
    } else {
        EraseMemoryFault::Other
    }
}

/// Decides how `Writes::apply_resolution` reacts to a failed attempt in strict priority order.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        record_too_large ==> (action is ShrinkBudget),
        (!record_too_large && reserve_lent && waited) ==> (action is WaitAndRetry),
        (!record_too_large && !(reserve_lent && waited) && reads_too_long && budget > least)
            ==> (action is ClampToLeast),
        (!record_too_large && !(reserve_lent && waited) && !(reads_too_long && budget > least))
            ==> (action is Stop),
))]
pub fn resolution_retry_action(
    record_too_large: bool,
    reserve_lent: bool,
    waited: bool,
    reads_too_long: bool,
    budget: u64,
    least: u64,
) -> ResolutionRetryAction {
    if record_too_large {
        ResolutionRetryAction::ShrinkBudget
    } else if reserve_lent && waited {
        ResolutionRetryAction::WaitAndRetry
    } else if reads_too_long && budget > least {
        ResolutionRetryAction::ClampToLeast
    } else {
        ResolutionRetryAction::Stop
    }
}

/// Decides how `Writes::apply_held_copies` reacts to a failed attempt in strict priority order.
#[cfg_attr(verus_keep_ghost, verus_spec(action =>
    ensures
        too_large_or_long ==> (action is ShrinkBatch),
        (!too_large_or_long && reserve_lent && waited) ==> (action is WaitAndRetry),
        (!too_large_or_long && !(reserve_lent && waited)) ==> (action is Stop),
))]
pub fn held_copies_retry_action(
    too_large_or_long: bool,
    reserve_lent: bool,
    waited: bool,
) -> HeldCopiesRetryAction {
    if too_large_or_long {
        HeldCopiesRetryAction::ShrinkBatch
    } else if reserve_lent && waited {
        HeldCopiesRetryAction::WaitAndRetry
    } else {
        HeldCopiesRetryAction::Stop
    }
}

/// Whether `enrich_group_request` must take the slow path to enrich erasure ancestry or local fences.
#[cfg_attr(verus_keep_ghost, verus_spec(needed =>
    ensures
        needed == (needs_erasure || needs_fences),
))]
pub fn enrich_group_needed(needs_erasure: bool, needs_fences: bool) -> bool {
    needs_erasure || needs_fences
}

/// Whether a pre-resolved adapter candidate can be judged directly without re-running full read resolution.
#[cfg_attr(verus_keep_ghost, verus_spec(eligible =>
    ensures
        eligible == (has_prepared && has_resolved && same_mark),
))]
pub fn preresolved_eligible(has_prepared: bool, has_resolved: bool, same_mark: bool) -> bool {
    has_prepared && has_resolved && same_mark
}

/// Computes the offload worker count for a parallel adapter wave, clamped to `[2, max_width]` when parallel.
#[cfg_attr(verus_keep_ghost, verus_spec(workers =>
    requires
        max_width >= 2,
    ensures
        !parallel ==> workers == 1,
        parallel ==> (2 <= workers && workers <= max_width),
        (parallel && jobs / 8 < 2) ==> workers == 2,
        (parallel && jobs / 8 > max_width) ==> workers == max_width,
        (parallel && 2 <= jobs / 8 && jobs / 8 <= max_width) ==> workers == jobs / 8,
))]
pub fn parallel_wave_workers(parallel: bool, jobs: usize, max_width: usize) -> usize {
    if !parallel {
        return 1;
    }
    let scaled = jobs / 8;
    if scaled < 2 {
        2
    } else if scaled > max_width {
        max_width
    } else {
        scaled
    }
}

/// Whether a serial transaction answer was already recorded (either newly positioned or replayed).
#[cfg_attr(verus_keep_ghost, verus_spec(recorded =>
    ensures
        recorded == (has_new_position || replayed),
))]
pub fn serial_answer_is_recorded(has_new_position: bool, replayed: bool) -> bool {
    has_new_position || replayed
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ReadAction {
    Ready,
    Defer,
    Fetch,
}

/// Only pinned decisions may wait for replay, missing keys or deadline settlement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Ready) == (!needs_task && !deadline_due),
    (out is Defer) == ((needs_task || deadline_due) && !pinned),
    (out is Fetch) == ((needs_task || deadline_due) && pinned),
))]
pub fn read_action(needs_task: bool, deadline_due: bool, pinned: bool) -> ReadAction {
    if !needs_task && !deadline_due {
        ReadAction::Ready
    } else if pinned {
        ReadAction::Fetch
    } else {
        ReadAction::Defer
    }
}

/// The captured hold publishes only the notice of this exact committed occurrence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (owed == Some(position)),
))]
pub fn hold_publication_due(owed: Option<u64>, position: u64) -> bool {
    match owed {
        Some(at) => at == position,
        None => false,
    }
}
