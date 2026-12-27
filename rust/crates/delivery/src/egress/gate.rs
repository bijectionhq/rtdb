//! Pure Verus-verifiable answer-egress admission predicates.
//!
//! `verification/verus/retained_store_delivery` mounts this file.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: answer_egress = RTDB.Read.Changes.egressAllowed
pub(super) open spec fn closed_after_lock_spec(closed: bool, poisoned: bool) -> bool {
    poisoned || closed
}

// lean-link: answer_egress = RTDB.Read.Changes.heldCutoff
pub(super) open spec fn installed_cutoff_spec<T>(incoming: T, intersection: Option<T>) -> T {
    match intersection { None => incoming, Some(bound) => bound }
}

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

/// Acquiring a healthy lock preserves closure. Poison permanently fences the stream.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == closed_after_lock_spec(closed, poisoned),
    !out <==> !closed && !poisoned,
))]
pub(super) fn closed_after_lock(closed: bool, poisoned: bool) -> bool {
    closed || poisoned
}

/// Only the first admission may use the incoming cutoff without intersecting it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == installed_cutoff_spec(incoming, intersection),
    intersection is None ==> out == incoming,
    intersection matches Some(bound) ==> out == bound,
))]
pub(super) fn installed_cutoff<T>(incoming: T, intersection: Option<T>) -> T {
    match intersection {
        Some(earlier) => earlier,
        None => incoming,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures admitted == admits_egress_spec(closed, cutoff_live, grants_live),
        admitted == (!closed && cutoff_live && grants_live),
))]
pub fn admits_egress(closed: bool, cutoff_live: bool, grants_live: bool) -> bool {
    !closed && cutoff_live && grants_live
}

#[cfg_attr(verus_keep_ghost, verus_spec(admitted =>
    ensures admitted == admits_cutoff_spec(closed, new_live, prior_live),
        admitted == (!closed && new_live && prior_live),
))]
pub fn admits_cutoff(closed: bool, new_live: bool, prior_live: bool) -> bool {
    !closed && new_live && prior_live
}

/// Intersecting no windows leaves the announced cutoff unchanged but supplies no release authority.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> relay_allowed(windows, limited is Some),
    out == if windows == 0 { None } else { limited },
))]
pub fn bounded_relay<T>(windows: usize, limited: Option<T>) -> Option<T> {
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
pub fn checked_frame<T, E>(frame: T, inspection: Option<Result<(), E>>) -> Option<Result<T, E>> {
    match inspection {
        None => None,
        Some(Err(error)) => Some(Err(error)),
        Some(Ok(())) => Some(Ok(frame)),
    }
}
