//! Pure verified decision steps for `memory/decided.rs`.
//!
//! Covers decided-record withholding, wire-format header classification, record
//! coherence invariants, journal install predecessor/successor gating, pin-fence
//! settlement checks, custody-edep advancement, and reaction-apply eligibility.
//!
//! `verification/verus/w7_typed_mem_steps` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Verdict for `MemoryDatabase::check_pin_fence`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PinFenceVerdict {
    Allowed,
    KeyConflict,
    OutsideLateWindow,
}

/// Checks the applied-arm payload invariants of a decoded `DecidedSubmit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (digest_matches && deadlines_len == arm_deadlines_len),
))]
pub fn applied_payload_coherent(
    digest_matches: bool,
    deadlines_len: usize,
    arm_deadlines_len: usize,
) -> bool {
    digest_matches && deadlines_len == arm_deadlines_len
}

/// Checks full structural coherence of a decoded `DecidedSubmit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (
            has_time
            && through != 0u64
            && same_log
            && fp_matches
            && (!withheld || erases)
            && payload_ok
        ),
))]
pub fn decided_coherent(
    has_time: bool,
    through: u64,
    same_log: bool,
    fp_matches: bool,
    withheld: bool,
    erases: bool,
    payload_ok: bool,
) -> bool {
    has_time && through != 0 && same_log && fp_matches && (!withheld || erases) && payload_ok
}

/// Evaluates `PinFenceSettlement` for an incoming submission against the retention register.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Allowed <==> (!has_settlements || (!request_refused && within_fence)),
        out is KeyConflict <==> (has_settlements && request_refused),
        out is OutsideLateWindow <==> (has_settlements && !request_refused && !within_fence),
))]
pub fn pin_fence_verdict(
    has_settlements: bool,
    request_refused: bool,
    within_fence: bool,
) -> PinFenceVerdict {
    if !has_settlements {
        PinFenceVerdict::Allowed
    } else if request_refused {
        PinFenceVerdict::KeyConflict
    } else if !within_fence {
        PinFenceVerdict::OutsideLateWindow
    } else {
        PinFenceVerdict::Allowed
    }
}

/// Computes the monotonic updated custody-edep watermark for a committed decision.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !raises_cover ==> out == current,
        raises_cover ==> match (current, cover) {
            (Some(a), Some(b)) => out == Some(if a >= b { a } else { b }),
            (Some(a), None) => out == Some(a),
            (None, Some(b)) => out == Some(b),
            (None, None) => out is None,
        },
))]
pub fn custody_edep_next(
    current: Option<u64>,
    cover: Option<u64>,
    raises_cover: bool,
) -> Option<u64> {
    if !raises_cover {
        return current;
    }
    match (current, cover) {
        (Some(a), Some(b)) => Some(if a >= b { a } else { b }),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

/// Checks whether `MemoryDatabase::commit` must run reaction application.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_branch && !(arm_reactions_empty && state_reactions_empty)),
))]
pub fn should_apply_reactions(
    has_branch: bool,
    arm_reactions_empty: bool,
    state_reactions_empty: bool,
) -> bool {
    has_branch && !(arm_reactions_empty && state_reactions_empty)
}
