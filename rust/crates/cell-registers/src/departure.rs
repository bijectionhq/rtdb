//! What a pool answers for a database whose log is in another pool.
//!
//! Callers read the standing and the cell's route and ask here. "Gone" is final for whoever reads it: a client drops its
//! handle and a fence census records a disposal. So only the standing may say it. The log does not name the pool that owns
//! it to another one, so the route alone says where the database went. `verification/verus/departure` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The pool that the cell's route names.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Routed {
    /// No route stands.
    Nowhere,
    /// The pool that asks.
    Here,
    /// Another pool.
    Elsewhere,
}

/// `route` says whether the route names the asking pool. One that does establishes no departure.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match route {
        None => Routed::Nowhere,
        Some(here) => if here { Routed::Here } else { Routed::Elsewhere },
    },
))]
pub(crate) fn classify_departure_route(route: Option<bool>) -> Routed {
    match route {
        None => Routed::Nowhere,
        Some(true) => Routed::Here,
        Some(false) => Routed::Elsewhere,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum DepartureStep {
    Gone,
    /// The database lives where the route says.
    Moved,
    /// A move has not settled. A later read answers.
    InFlight,
    /// This pool never held the database, so it says nothing about where it is.
    NotHeld,
}

/// `ended` says that the standing is an end, and `left` that a published move took the database out of the asking pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Gone <==> ended,
        out is Moved <==> !ended && left && routed is Elsewhere,
        out is NotHeld <==> !ended && !left && !(routed is Here),
))]
pub fn departure_step(ended: bool, routed: Routed, left: bool) -> DepartureStep {
    if ended {
        return DepartureStep::Gone;
    }
    match routed {
        Routed::Here => DepartureStep::InFlight,
        Routed::Elsewhere if left => DepartureStep::Moved,
        _ if left => DepartureStep::InFlight,
        _ => DepartureStep::NotHeld,
    }
}
