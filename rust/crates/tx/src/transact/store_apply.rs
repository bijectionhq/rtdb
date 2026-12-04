//! Pure Verus-checked resolution and application transition gate for
//! `TransactState::resolve_store` (`rtdb.store.v1.Append`).
//!
//! Binds writer fence admission, wire-ordered deciding read conflict detection,
//! exclusive clock window judgment (`store_judge::Admitted`), strict version
//! advancement (`position > head_version`), primary vs. denial alternative
//! selection, and atomic zero-effect refusal semantics.
//!
//! EVERY VERUS ANNOTATION IS `cfg`-GATED ON `verus_keep_ghost`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (primary && reading < cutoff),
))]
pub(super) fn timed_store_may_publish(primary: bool, reading: i64, cutoff: i64) -> bool {
    primary && reading < cutoff
}

/// Clock admission outcome forwarded from `store_clock::judge_store_clock`.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, PartialEq, Eq))]
pub enum ClockVerdict {
    Committed { micros: i64, version: u64 },
    Validated { version: u64 },
    OutsideEarly,
    OutsideLate,
    Regressed,
    Exhausted,
}

/// Exact atomic resolution decision produced by `TransactState::resolve_store`.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Copy, Debug, PartialEq, Eq))]
pub enum StoreApplyDecision {
    /// Stale or missing writer fence: reject before ordering (`rtdb.store/stale-writer`), zero effects.
    RejectStaleWriter,
    /// Raw clock regressed below `last_store_reading`: reject before ordering, zero effects.
    RejectClockRegressed,
    /// Clock sample fell before `not_before`: reject without receipt, zero effects.
    RejectOutsideEarly,
    /// Clock sample reached or passed `before`: reject without receipt, zero effects.
    RejectOutsideLate,
    /// Version space exhausted or `position <= head_version`: reject before ordering, zero effects.
    RejectOrderFault,
    /// First wire read range touched after `since`: record `Outcome::Otherwise { failed }`, zero effects.
    RecordConflict { first_read: usize },
    /// Bound failed without matching denial alternative: record `Outcome::Refused(STORE_BOUND)`, zero effects.
    RecordBoundRefusal { bound: usize },
    /// Unique claim failed without matching denial alternative: record `Outcome::Refused(STORE_CLAIM)`, zero effects.
    RecordClaimRefusal { derive: usize },
    /// Primary applied commit: atomically stamp and apply `derived ++ writes ++ bound_writes` at `(micros, position)`.
    ApplyPrimary { micros: i64, version: u64 },
    /// Selected denial alternative: clear primary bounds and atomically stamp and apply `denial_derives ++ denial_writes`.
    ApplyDenialAlternative { micros: i64, version: u64 },
    /// Write-free validation: record `Outcome::Then` at `position`, zero effects.
    RecordValidation { version: u64 },
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn decide_store_apply_spec(
    writer_ok: bool,
    first_failed_read: Option<usize>,
    clock: ClockVerdict,
    head_version: u64,
    position: u64,
    mutates: bool,
    failed_bound: Option<usize>,
    failed_claim: Option<usize>,
    selected_denial: bool,
) -> StoreApplyDecision {
    if !writer_ok {
        StoreApplyDecision::RejectStaleWriter
    } else if clock is Regressed {
        StoreApplyDecision::RejectClockRegressed
    } else {
        match first_failed_read {
            Some(read) => {
                if position <= head_version {
                    StoreApplyDecision::RejectOrderFault
                } else {
                    StoreApplyDecision::RecordConflict { first_read: read }
                }
            },
            None => match clock {
                ClockVerdict::Regressed => StoreApplyDecision::RejectClockRegressed,
                ClockVerdict::OutsideEarly => StoreApplyDecision::RejectOutsideEarly,
                ClockVerdict::OutsideLate => StoreApplyDecision::RejectOutsideLate,
                ClockVerdict::Exhausted => StoreApplyDecision::RejectOrderFault,
                ClockVerdict::Validated { .. } => {
                    if position <= head_version || mutates {
                        StoreApplyDecision::RejectOrderFault
                    } else {
                        StoreApplyDecision::RecordValidation { version: position }
                    }
                },
                ClockVerdict::Committed { micros, .. } => {
                    if position <= head_version {
                        StoreApplyDecision::RejectOrderFault
                    } else {
                        match (selected_denial, failed_bound, failed_claim) {
                            (false, Some(b), _) => StoreApplyDecision::RecordBoundRefusal { bound: b },
                            (_, _, Some(d)) => StoreApplyDecision::RecordClaimRefusal { derive: d },
                            (true, _, None) => StoreApplyDecision::ApplyDenialAlternative { micros, version: position },
                            (false, None, None) => {
                                if mutates {
                                    StoreApplyDecision::ApplyPrimary { micros, version: position }
                                } else {
                                    StoreApplyDecision::RecordValidation { version: position }
                                }
                            },
                        }
                    }
                },
            },
        }
    }
}

} // verus!

pub struct StoreApplyInput {
    pub writer_ok: bool,
    pub first_failed_read: Option<usize>,
    pub clock: ClockVerdict,
    pub head_version: u64,
    pub position: u64,
    pub mutates: bool,
    pub failed_bound: Option<usize>,
    pub failed_claim: Option<usize>,
    pub selected_denial: bool,
}

/// Pure resolution decision governing `TransactState::resolve_store`'s exact
/// state transition and effect polarity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == decide_store_apply_spec(
        input.writer_ok, input.first_failed_read, input.clock, input.head_version, input.position, input.mutates,
        input.failed_bound, input.failed_claim, input.selected_denial
    ),
))]
pub fn decide_store_apply(input: StoreApplyInput) -> StoreApplyDecision {
    let StoreApplyInput {
        writer_ok, first_failed_read, clock, head_version, position, mutates, failed_bound, failed_claim, selected_denial,
    } = input;
    if !writer_ok {
        return StoreApplyDecision::RejectStaleWriter;
    }
    if matches!(clock, ClockVerdict::Regressed) {
        return StoreApplyDecision::RejectClockRegressed;
    }
    if let Some(read) = first_failed_read {
        if position <= head_version {
            return StoreApplyDecision::RejectOrderFault;
        }
        return StoreApplyDecision::RecordConflict { first_read: read };
    }
    match clock {
        ClockVerdict::Regressed => StoreApplyDecision::RejectClockRegressed,
        ClockVerdict::OutsideEarly => StoreApplyDecision::RejectOutsideEarly,
        ClockVerdict::OutsideLate => StoreApplyDecision::RejectOutsideLate,
        ClockVerdict::Exhausted => StoreApplyDecision::RejectOrderFault,
        ClockVerdict::Validated { .. } => {
            if position <= head_version || mutates {
                StoreApplyDecision::RejectOrderFault
            } else {
                StoreApplyDecision::RecordValidation { version: position }
            }
        },
        ClockVerdict::Committed { micros, .. } => {
            if position <= head_version {
                return StoreApplyDecision::RejectOrderFault;
            }
            if !selected_denial {
                if let Some(bound) = failed_bound {
                    return StoreApplyDecision::RecordBoundRefusal { bound };
                }
            }
            if let Some(derive) = failed_claim {
                return StoreApplyDecision::RecordClaimRefusal { derive };
            }
            if selected_denial {
                StoreApplyDecision::ApplyDenialAlternative { micros, version: position }
            } else if mutates {
                StoreApplyDecision::ApplyPrimary { micros, version: position }
            } else {
                StoreApplyDecision::RecordValidation { version: position }
            }
        },
    }
}

/// Primary bounded-counter updates apply iff the denial alternative was NOT
/// selected (`bound_updates.clear()` on `selected_denial`).
#[cfg_attr(verus_keep_ghost, verus_spec(apply => ensures apply == !selected_denial))]
pub fn should_apply_primary_bounds(selected_denial: bool) -> bool {
    !selected_denial
}

/// The ordered grouped budget owns each of its counters on both plans.
/// Check the fully stamped and derived keys before reading the counters.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!primary_overlaps && !denial_overlaps),
))]
pub fn admits_grouped_close_arms(primary_overlaps: bool, denial_overlaps: bool) -> bool {
    !primary_overlaps && !denial_overlaps
}

/// The ordered close and its epoch exclusions belong to the primary arm.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*decision is ApplyPrimary),))]
pub fn should_stage_primary_closes(decision: &StoreApplyDecision) -> bool {
    matches!(decision, StoreApplyDecision::ApplyPrimary { .. })
}
