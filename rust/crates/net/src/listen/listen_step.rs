//! What a listener does with a connection: it serves, refuses or closes it, and it ends one whose peer lets it wait.
//!
//! Every client of this process comes in through [`super::Listening`], which asks these steps and does the I/O around them.
//! `verification/verus/listen_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What becomes of a connection that was accepted.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Arrival {
    /// It takes a place.
    Serve,
    /// It takes one of the places in which a client is told that none is free.
    Refuse,
    /// It is closed without a word.
    Close,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn arrival(serving: u64, refusing: u64, places: u64) -> Arrival {
    if serving < places { Arrival::Serve } else if refusing < places { Arrival::Refuse } else { Arrival::Close }
}

/// Since when a peer lets the listener wait, after one more try at `now`.
pub open spec fn waits_since(before: Option<u64>, waits: bool, now: u64) -> Option<u64> {
    if !waits { None } else if before is Some { before } else { Some(now) }
}

pub open spec fn late(since: Option<u64>, now: u64, limit: u64) -> bool {
    since matches Some(start) && now - start >= limit
}

} // verus!

/// What becomes of a new connection while `serving` are served and `refusing` are told that no place is free.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == arrival(serving, refusing, places)))]
pub(super) fn admit(serving: u64, refusing: u64, places: u64) -> Arrival {
    if serving < places {
        Arrival::Serve
    } else if refusing < places {
        Arrival::Refuse
    } else {
        Arrival::Close
    }
}

/// Keeps the first instant of a wait. Only a peer that did its part ends it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == waits_since(before, waits, now)))]
pub(super) fn waiting(before: Option<u64>, waits: bool, now: u64) -> Option<u64> {
    if !waits {
        return None;
    }
    match before {
        Some(start) => Some(start),
        None => Some(now),
    }
}

/// Whether a wait has lasted for `limit`, and its connection ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == late(since, now, limit)))]
pub(super) fn overdue(since: Option<u64>, now: u64, limit: u64) -> bool {
    match since {
        Some(start) => now >= start && now - start >= limit,
        None => false,
    }
}
