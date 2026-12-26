//! When the control process exports its metrics, and what its member record says of its readiness.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Presence {
    Starting,
    Active,
    Lapsed,
    Displaced,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Readiness {
    Ready,
    Wait,
    Refused,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> modules > 0,
))]
pub(crate) fn exports(modules: usize) -> bool {
    modules > 0
}

/// A lapsed member record can be renewed. One that another process holds never comes back.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Ready <==> presence is Active,
    out is Refused <==> presence is Displaced,
    out is Wait <==> (presence is Starting || presence is Lapsed),
))]
pub(crate) fn readiness(presence: Presence) -> Readiness {
    match presence {
        Presence::Active => Readiness::Ready,
        Presence::Displaced => Readiness::Refused,
        Presence::Starting | Presence::Lapsed => Readiness::Wait,
    }
}
