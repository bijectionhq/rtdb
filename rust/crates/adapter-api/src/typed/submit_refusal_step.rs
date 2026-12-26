//! How a refusal names an operation of the request on the wire, whose ordinals have 32 bits.
//!
//! `verification/verus/w24_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a refusal says instead where the ordinal of its operation does not fit.
pub(super) enum Unnamed {
    History,
    Request,
}

/// How a refusal that must name its operation goes out.
pub(super) enum Named {
    At(u32),
    History,
    Request,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The ordinal of an operation, unless it does not fit.
pub(super) open spec fn told(index: int) -> Option<u32> {
    if 0 <= index <= u32::MAX { Some(index as u32) } else { None }
}
}

/// The ordinal of an operation or a guard. One that does not fit is left out, never cut short.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == told(index as int)))]
pub(super) fn ordinal(index: usize) -> Option<u32> {
    if index <= u32::MAX as usize { Some(index as u32) } else { None }
}

/// How a refusal goes out that says nothing without its operation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    told(index as int) matches Some(at) ==> out == Named::At(at),
    told(index as int) is None && unnamed is History ==> out is History,
    told(index as int) is None && unnamed is Request ==> out is Request,
))]
pub(super) fn named(index: usize, unnamed: Unnamed) -> Named {
    match (ordinal(index), unnamed) {
        (Some(at), _) => Named::At(at),
        (None, Unnamed::History) => Named::History,
        (None, Unnamed::Request) => Named::Request,
    }
}

/// A carrier-local reference can fit even when its mutation does not, and conversely.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == told(mutation as int),
    out.1 == told(reference as int),
))]
pub(super) fn binding_coordinates(mutation: usize, reference: usize) -> (Option<u32>, Option<u32>) {
    (ordinal(mutation), ordinal(reference))
}

/// What prevented the resolver from establishing a decision.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Gap {
    DeferredReservation,
    RetiredProbe,
    UnreadDescendant,
    InvalidKey,
    MissingEvidence,
    Bound,
    Unique,
    ScopedHolders,
    ArmObservations,
    HoldDestinations,
    Binding,
    ParkedBinding,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Report {
    Unavailable,
    EraseRetired,
    Busy,
    IncompleteHistory,
}

/// Only an unread descendant reports a busy resolver. A deferred reservation is unavailable.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unavailable <==> gap is DeferredReservation,
    out is EraseRetired <==> gap is RetiredProbe,
    out is Busy <==> gap is UnreadDescendant,
    out is IncompleteHistory <==> !(gap is DeferredReservation || gap is RetiredProbe || gap is UnreadDescendant),
))]
pub(super) fn report(gap: Gap) -> Report {
    match gap {
        Gap::DeferredReservation => Report::Unavailable,
        Gap::RetiredProbe => Report::EraseRetired,
        Gap::UnreadDescendant => Report::Busy,
        Gap::InvalidKey | Gap::MissingEvidence | Gap::Bound | Gap::Unique | Gap::ScopedHolders
        | Gap::ArmObservations | Gap::HoldDestinations | Gap::Binding | Gap::ParkedBinding => Report::IncompleteHistory,
    }
}
