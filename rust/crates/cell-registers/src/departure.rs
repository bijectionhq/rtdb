//! What a pool answers for a database whose head is in another pool.
//!
//! Callers read the head and the cell's route and ask here. "Gone" is final for whoever reads it: a client drops its
//! handle and a fence census records a disposal. So only the head may say it, and a route that does not agree with the
//! head yet says nothing about the end. `verification/verus/departure` mounts this file.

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
    /// The pool that holds the head.
    AtHead,
    /// Neither: the head and the route were read on different sides of a move.
    Other,
}

/// A route back to the asking pool cannot establish a departure, even if the head agrees.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match route {
        None => Routed::Nowhere,
        Some((here, at_head)) => if here { Routed::Here } else if at_head { Routed::AtHead } else { Routed::Other },
    },
))]
pub(crate) fn classify_departure_route(route: Option<(bool, bool)>) -> Routed {
    match route {
        None => Routed::Nowhere,
        Some((true, _)) => Routed::Here,
        Some((false, true)) => Routed::AtHead,
        Some((false, false)) => Routed::Other,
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

/// `ended` says that the head is an End, and `left` that a published move took the database out of the asking pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Gone <==> ended,
        out is Moved <==> !ended && left && routed is AtHead,
        out is NotHeld <==> !ended && !left && !(routed is Here),
))]
pub fn departure_step(ended: bool, routed: Routed, left: bool) -> DepartureStep {
    if ended {
        return DepartureStep::Gone;
    }
    match routed {
        Routed::Here => DepartureStep::InFlight,
        Routed::AtHead if left => DepartureStep::Moved,
        _ if left => DepartureStep::InFlight,
        _ => DepartureStep::NotHeld,
    }
}
