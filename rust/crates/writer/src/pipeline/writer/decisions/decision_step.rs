//! Pure Verus-verified resolve-stage admission, retry, memory-fault, and parallel-wave sizing
//! decisions for `writer/src/pipeline/writer/decisions.rs`.
//!
//! `verification/verus/w9_we_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Classification of an erase memory-budget refusal that maps to a server-fault operator incident.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EraseMemoryFault {
    HistoryTooLong,
    PageTooLarge,
    Other,
}

/// Retry disposition inside `Writes::apply_resolution` after one attempt fails.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResolutionRetryAction {
    ShrinkBudget,
    WaitAndRetry,
    ClampToLeast,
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

/// Round up the jobs per worker without adding to a potentially full wave.
#[cfg_attr(verus_keep_ghost, verus_spec(width =>
    requires workers > 0,
    ensures
        jobs == 0 ==> width == 0,
        jobs > 0 ==> 1 <= width <= jobs && width == (jobs - 1) / (workers as int) + 1,
))]
pub fn wave_chunk_width(jobs: usize, workers: usize) -> usize {
    if jobs == 0 { return 0; }
    let last = jobs - 1;
    let rows = last / workers;
    #[cfg(verus_keep_ghost)]
    proof! {
        vstd::arithmetic::div_mod::lemma_fundamental_div_mod(last as int, workers as int);
        vstd::arithmetic::div_mod::lemma_mod_pos_bound(last as int, workers as int);
        vstd::arithmetic::mul::lemma_mul_inequality(1, workers as int, rows as int);
        assert(rows <= workers * rows <= last);
    }
    rows + 1
}

/// Start of the chunk containing the last job, unless only the original buffer remains.
#[cfg_attr(verus_keep_ghost, verus_spec(split =>
    requires jobs == 0 || width > 0,
    ensures match split {
        None => jobs <= width,
        Some(at) => jobs > width && 0 < at < jobs && jobs - at <= width
            && at == (jobs - 1) - (jobs - 1) % (width as int),
    },
))]
pub fn wave_suffix(jobs: usize, width: usize) -> Option<usize> {
    if jobs <= width { return None; }
    let last = jobs - 1;
    #[cfg(verus_keep_ghost)]
    proof! {
        vstd::arithmetic::div_mod::lemma_mod_pos_bound(last as int, width as int);
    }
    Some(last - last % width)
}

/// Whether a serial transaction answer was already recorded (either newly positioned or replayed).
#[cfg_attr(verus_keep_ghost, verus_spec(recorded =>
    ensures
        recorded == (has_new_position || replayed),
))]
pub fn serial_answer_is_recorded(has_new_position: bool, replayed: bool) -> bool {
    has_new_position || replayed
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadAction {
    Ready,
    Defer,
    Fetch,
}

/// Only pinned decisions may wait for replay or missing keys.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Ready) == (!needs_task),
    (out is Defer) == (needs_task && !pinned),
    (out is Fetch) == (needs_task && pinned),
))]
pub fn read_action(needs_task: bool, pinned: bool) -> ReadAction {
    if !needs_task {
        ReadAction::Ready
    } else if pinned {
        ReadAction::Fetch
    } else {
        ReadAction::Defer
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CensusSource {
    Live(i64),
    Ordinary,
}

/// A live cutoff still needs a lapse check.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match cutoff {
        Some(end) => CensusSource::Live(end),
        None => CensusSource::Ordinary,
    },
))]
pub fn census_source(cutoff: Option<i64>) -> CensusSource {
    match cutoff {
        Some(end) => CensusSource::Live(end),
        None => CensusSource::Ordinary,
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ValidationTime<T> {
    Witnessed(T),
    Keeper,
    Durable,
}

/// Validation reuses its witness. Without one, either time bound needs a fresh keeper reading.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match witnessed {
        Some(time) => out == ValidationTime::<T>::Witnessed(time),
        None => out == if not_before || horizon { ValidationTime::<T>::Keeper } else { ValidationTime::<T>::Durable },
    },
))]
pub(super) fn validation_time_step<T>(witnessed: Option<T>, not_before: bool, horizon: bool) -> ValidationTime<T> {
    match witnessed {
        Some(time) => ValidationTime::Witnessed(time),
        None if not_before || horizon => ValidationTime::Keeper,
        None => ValidationTime::Durable,
    }
}

/// A group member cannot move the census clock behind the speculative predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= ordered, out >= predecessor, out == ordered || out == predecessor,
))]
pub fn member_moment(ordered: i64, predecessor: i64) -> i64 {
    if ordered >= predecessor { ordered } else { predecessor }
}
