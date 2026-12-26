//! Pure Verus-verifiable answer-egress admission predicates.
//!
//! `verification/verus/retained_store_delivery` mounts this file.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: answer_egress = RTDB.Read.Changes.heldAdmits
pub(super) open spec fn admits_egress_spec(closed: bool, cutoff_live: bool, grants_live: bool) -> bool {
    cutoff_live && grants_live && !closed
}

// lean-link: answer_egress = RTDB.Read.Changes.egressAllowed
pub(super) open spec fn admits_cutoff_spec(closed: bool, new_live: bool, prior_live: bool) -> bool {
    new_live && prior_live && !closed
}

// lean-link: answer_egress = RTDB.Read.Changes.boundedRelay
pub(super) open spec fn relay_allowed(windows: usize, limited: bool) -> bool {
    windows > 0 && limited
}

// lean-link: answer_egress = RTDB.Read.Changes.egressAllowed
pub(super) open spec fn frame_allowed(inspection: Option<bool>) -> bool {
    inspection == Some(true)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures admitted == admits_egress_spec(closed, cutoff_live, grants_live),
        admitted == (!closed && cutoff_live && grants_live),
))]
pub(super) fn admits_egress(closed: bool, cutoff_live: bool, grants_live: bool) -> bool {
    !closed && cutoff_live && grants_live
}

#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures admitted == admits_cutoff_spec(closed, new_live, prior_live),
        admitted == (!closed && new_live && prior_live),
))]
pub(super) fn admits_cutoff(closed: bool, new_live: bool, prior_live: bool) -> bool {
    !closed && new_live && prior_live
}

/// Intersecting no windows leaves the announced cutoff unchanged but supplies no release authority.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> relay_allowed(windows, limited is Some),
    out == if windows == 0 { None } else { limited },
))]
pub(super) fn bounded_relay<T>(windows: usize, limited: Option<T>) -> Option<T> {
    if windows == 0 { return None; }
    limited
}

/// A lapsed window permits no inspection. A live one preserves the first custody refusal or the original frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> inspection is None,
    (out matches Some(Ok(_))) <==> frame_allowed(match inspection {
        None => None,
        Some(check) => Some(check is Ok),
    }),
    out matches Some(Ok(sent)) ==> sent == frame,
    inspection matches Some(Err(error)) ==> out == Some(Err(error)),
))]
pub(super) fn checked_frame<T, E>(frame: T, inspection: Option<Result<(), E>>) -> Option<Result<T, E>> {
    match inspection {
        None => None,
        Some(Err(error)) => Some(Err(error)),
        Some(Ok(())) => Some(Ok(frame)),
    }
}
