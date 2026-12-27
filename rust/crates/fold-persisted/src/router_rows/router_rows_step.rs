//! What the lifecycle rows of a place router say: its phase and dates, and whether its calibration stands.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match phase {
        Phase::Staged => out@ == "staged"@,
        Phase::Active => out@ == "active"@,
        Phase::Tainted => out@ == "tainted"@,
        Phase::Retired => out@ == "retired"@,
    },
))]
pub(super) fn phase_name(phase: Phase) -> &'static str {
    match phase {
        Phase::Staged => "staged",
        Phase::Active => "active",
        Phase::Tainted => "tainted",
        Phase::Retired => "retired",
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if name@ == "staged"@ { Some(Phase::Staged) }
           else if name@ == "active"@ { Some(Phase::Active) }
           else if name@ == "tainted"@ { Some(Phase::Tainted) }
           else if name@ == "retired"@ { Some(Phase::Retired) }
           else { None },
))]
pub(super) fn phase_named(name: &str) -> Option<Phase> {
    if name == "staged" { Some(Phase::Staged) }
    else if name == "active" { Some(Phase::Active) }
    else if name == "tainted" { Some(Phase::Tainted) }
    else if name == "retired" { Some(Phase::Retired) }
    else { None }
}
