//! Visibility, stop transitions and the next judgment of log-space attempts.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An unfinished retry still answers with the last refusal.
/// A stopped attempt without one has no entry in the watch.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Activity<E> {
    Running(Option<E>),
    Refused(E),
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn earlier(a: u64, b: u64) -> u64 {
    if a <= b { a } else { b }
}

pub open spec fn scheduled(held: Option<u64>, runs: bool, due: u64) -> Option<u64> {
    if !runs { held } else {
        match held {
            Some(at) => Some(earlier(at, due)),
            None => Some(due),
        }
    }
}

pub open spec fn retained(runs: bool, refused: bool) -> bool {
    runs || refused
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (told is Some),
))]
pub(crate) fn visible(told: Option<u64>) -> bool {
    match told { Some(_) => true, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == retained(runs, refused),
))]
pub(crate) fn keep_mark(runs: bool, refused: bool) -> bool {
    refused || runs
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match refused {
        Some(error) => Activity::Refused(error),
        None => Activity::Running(previous),
    },
))]
pub(super) fn activity<E>(previous: Option<E>, refused: Option<E>) -> Activity<E> {
    if let Some(error) = refused { Activity::Refused(error) } else { Activity::Running(previous) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*current is Running)))]
pub(super) fn running<E>(current: &Activity<E>) -> bool {
    matches!(current, Activity::Running(_))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match current {
        Activity::Running(previous) => match previous {
            None => None,
            Some(error) => Some(Activity::Refused(error)),
        },
        Activity::Refused(error) => Some(Activity::Refused(error)),
    },
))]
pub(super) fn after_stop<E>(current: Activity<E>) -> Option<Activity<E>> {
    match current {
        Activity::Running(None) => None,
        Activity::Running(Some(error)) | Activity::Refused(error) => Some(Activity::Refused(error)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == earlier(a, b),
))]
pub(crate) fn first_due(a: u64, b: u64) -> u64 {
    if b < a { b } else { a }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match held { Some(at) => earlier(at, due), None => due },
))]
pub(crate) fn add_due(held: Option<u64>, due: u64) -> u64 {
    match held { Some(at) => first_due(at, due), None => due }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == scheduled(held, runs, due),
))]
pub(crate) fn next_due(held: Option<u64>, runs: bool, due: u64) -> Option<u64> {
    if runs { Some(add_due(held, due)) } else { held }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if runs { Some(epoch) } else { None },
))]
pub(crate) fn running_epoch(runs: bool, epoch: u64) -> Option<u64> {
    if runs { Some(epoch) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if runs { Some((epoch, true)) } else { None },
))]
pub(crate) fn timer_attempt(runs: bool, epoch: u64) -> Option<(u64, bool)> {
    match running_epoch(runs, epoch) {
        Some(active) => Some((active, true)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires unit > 0,
    ensures out == elapsed / unit,
))]
pub(crate) fn whole_units(elapsed: u64, unit: u64) -> u64 {
    elapsed / unit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == lasted_ns / 1_000_000_000,
))]
pub(crate) fn seconds(lasted_ns: u64) -> u64 {
    whole_units(lasted_ns, 1_000_000_000)
}
