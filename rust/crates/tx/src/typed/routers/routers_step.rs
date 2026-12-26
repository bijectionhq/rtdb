//! What the lifecycle rows of a place router say: its phase and dates, its calibration, and what a request for it carries.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a router request changes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: scope_verdict
pub(super) enum ChangeKind {
    Stage,
    Activate,
    Taint,
    Retire,
}

/// The phase that a lifecycle row states.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Phase {
    Staged,
    Active,
    Tainted,
    Retired,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: scope_verdict = RTDB.Writer.SuspensionKind.routerTag
pub(super) open spec fn tag(kind: ChangeKind) -> u8 {
    match kind {
        ChangeKind::Stage => 0,
        ChangeKind::Activate => 1,
        ChangeKind::Taint => 2,
        ChangeKind::Retire => 3,
    }
}

// lean-link: scope_verdict = RTDB.Writer.SuspensionKind.routerKind
pub(super) open spec fn router_erases_spec(kind: ChangeKind) -> bool {
    kind is Taint || kind is Retire
}

/// The version at which a phase began to move readers. No reader follows a staged router.
pub(super) open spec fn moved(phase: Phase, at: u64) -> Option<u64> {
    if phase is Staged { None } else { Some(at) }
}

pub(super) open spec fn activated(phase: Phase, at: u64) -> Option<u64> {
    if phase is Active { Some(at) } else { None }
}

pub(super) open spec fn dated(phase: Phase, staged_at: u64, at: u64) -> bool {
    phase is Staged ==> staged_at == at
}

}

/// The bytes that a body and its 32-byte units take in memory, or the largest count where they take more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    body as int + 32 * (units as int) <= u64::MAX as int ==> out as int == body as int + 32 * (units as int),
    body as int + 32 * (units as int) > u64::MAX as int ==> out == u64::MAX,
))]
pub(super) fn carried_bytes(body: u64, units: u64) -> u64 {
    if units > u64::MAX / 32 {
        return u64::MAX;
    }
    let units = units * 32;
    if body > u64::MAX - units { u64::MAX } else { body + units }
}

/// The byte that tells the requests of one kind from those of another in a retry key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == tag(kind),
))]
pub(super) fn request_tag(kind: ChangeKind) -> u8 {
    match kind {
        ChangeKind::Stage => 0,
        ChangeKind::Activate => 1,
        ChangeKind::Taint => 2,
        ChangeKind::Retire => 3,
    }
}

/// Only changes that withdraw a model can proceed under an erasure-only seat.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == router_erases_spec(kind)))]
pub(super) fn router_erases(kind: ChangeKind) -> bool {
    match kind {
        ChangeKind::Stage | ChangeKind::Activate => false,
        ChangeKind::Taint | ChangeKind::Retire => true,
    }
}

#[cfg(test)]
#[test]
fn only_the_two_model_withdrawal_tags_can_pass_a_suspension() {
    for (kind, tag, admits) in [
        (ChangeKind::Stage, 0, false),
        (ChangeKind::Activate, 1, false),
        (ChangeKind::Taint, 2, true),
        (ChangeKind::Retire, 3, true),
    ] {
        assert_eq!((request_tag(kind), router_erases(kind)), (tag, admits));
    }
}

/// The marker of the last restore, or 0, before the first commit, where there was none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    restored is None ==> out == 0,
    restored matches Some(marker) ==> out == marker,
))]
pub(super) fn restore_marker(restored: Option<u64>) -> u64 {
    match restored {
        None => 0,
        Some(marker) => marker,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == moved(phase, at),
))]
pub(super) fn transition_at(phase: Phase, at: u64) -> Option<u64> {
    match phase {
        Phase::Staged => None,
        Phase::Active | Phase::Tainted | Phase::Retired => Some(at),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == activated(phase, at),
))]
pub(super) fn activation_of(phase: Phase, at: u64) -> Option<u64> {
    match phase {
        Phase::Active => Some(at),
        Phase::Staged | Phase::Tainted | Phase::Retired => None,
    }
}

/// A calibration stands only for the activation that it was measured at.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    calibrated is None ==> out,
    calibrated is Some ==> (out <==> activation == calibrated),
))]
pub(super) fn calibration_current(calibrated: Option<u64>, activation: Option<u64>) -> bool {
    match (calibrated, activation) {
        (None, _) => true,
        (Some(calibrated), Some(activation)) => calibrated == activation,
        (Some(_), None) => false,
    }
}

/// A staged row states the version that its id names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> dated(phase, staged_at, at),
))]
pub(super) fn record_dated(phase: Phase, staged_at: u64, at: u64) -> bool {
    match phase {
        Phase::Staged => staged_at == at,
        Phase::Active | Phase::Tainted | Phase::Retired => true,
    }
}

/// Whether a generation still has a model to offer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> phase is Tainted || phase is Retired,
))]
pub(super) fn offers_router(phase: Phase) -> bool {
    match phase {
        Phase::Staged | Phase::Active => true,
        Phase::Tainted | Phase::Retired => false,
    }
}

/// Whether bytes hold whole 32-byte units.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes % 32 == 0,
))]
pub(super) fn units_framed(bytes: usize) -> bool {
    bytes % 32 == 0
}

/// Whether a calibration moves the readers of a window. An event without a position is not ordered yet, so it always does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> positioned && !within,
))]
pub(super) fn change_counts(positioned: bool, within: bool) -> bool {
    !positioned || within
}
