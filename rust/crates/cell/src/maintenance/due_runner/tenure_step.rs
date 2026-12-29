//! When a tenure reads the next page of its queue, after each act that can change it.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// When the next page of the queue is read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Repair<T> {
    /// Nothing says that the queue holds more than the tenure knows.
    Settled,
    AtOnce,
    At(T),
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn fired<T>(held: Repair<T>, retry: Option<T>) -> Repair<T> {
    match (held, retry) {
        (Repair::Settled, Some(at)) => Repair::At(at),
        _ => held,
    }
}

pub open spec fn merged<T>(held: Repair<T>, retry: Option<T>) -> Repair<T> {
    match retry {
        Some(at) => Repair::At(at),
        None => held,
    }
}

pub open spec fn listed<T>(again: bool, changed: bool, at: T) -> Repair<T> {
    if again { Repair::At(at) } else if changed { Repair::AtOnce } else { Repair::Settled }
}

pub open spec fn pages<T>(sweeping: bool, repair: Repair<T>) -> bool {
    !sweeping && !(repair is Settled)
}
}

/// Whether a tenure that waits reads the owed page now that its time has come. A sweep reads none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> pages(sweeping, *repair),
))]
pub(super) fn pages_now<T>(sweeping: bool, repair: &Repair<T>) -> bool {
    match repair {
        Repair::Settled => false,
        Repair::AtOnce | Repair::At(_) => !sweeping,
    }
}

/// What is owed after a fire. A page that is owed already keeps its time.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fired(held, retry),
))]
pub(super) fn after_fire<T>(held: Repair<T>, retry: Option<T>) -> Repair<T> {
    match (held, retry) {
        (Repair::Settled, Some(at)) => Repair::At(at),
        (held, _) => held,
    }
}

/// What is owed after a merge. A failed one sets the time anew.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == merged(held, retry),
))]
pub(super) fn after_merge<T>(held: Repair<T>, retry: Option<T>) -> Repair<T> {
    match retry {
        Some(at) => Repair::At(at),
        None => held,
    }
}

/// Whether announced work has to be tried again after one more page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (held || page),
))]
pub(super) fn leaves_retry(held: bool, page: bool) -> bool {
    held || page
}

/// What is owed after a complete listing. `again`: a page left work to try again. `changed`: something changed under it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == listed(again, changed, at),
))]
pub(super) fn after_listing<T>(again: bool, changed: bool, at: T) -> Repair<T> {
    if again {
        Repair::At(at)
    } else if changed {
        Repair::AtOnce
    } else {
        Repair::Settled
    }
}
