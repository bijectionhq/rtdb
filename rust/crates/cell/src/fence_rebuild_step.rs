//! Drain high-water marks and the ordered merge of enrollment and standing cursors.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FenceHomePresence {
    Live,
    Absent,
    Unknown,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn frontier(a: u64, b: u64) -> u64 {
    if a < b { b } else { a }
}

pub open spec fn at_front(key: Option<u128>, other: Option<u128>) -> bool {
    match key {
        None => false,
        Some(k) => match other { None => true, Some(h) => k <= h },
    }
}

pub open spec fn first_key(a: Option<u128>, b: Option<u128>) -> Option<u128> {
    if at_front(a, b) { a } else { b }
}

pub open spec fn belongs(enrolled: bool, damaged: bool) -> bool {
    damaged || enrolled
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == frontier(previous, through),
))]
pub(crate) fn drained_through(previous: u64, through: u64) -> u64 {
    if previous > through { previous } else { through }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out == Some(true)) == (presence is Live),
        (out == Some(false)) == (presence is Absent),
        (out is None) == (presence is Unknown),
))]
pub(crate) fn resume(presence: FenceHomePresence) -> Option<bool> {
    match presence {
        FenceHomePresence::Live => Some(true),
        FenceHomePresence::Absent => Some(false),
        FenceHomePresence::Unknown => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == at_front(key, other),
))]
pub(crate) fn leads(key: Option<u128>, other: Option<u128>) -> bool {
    match (key, other) {
        (None, _) => false,
        (Some(_), None) => true,
        (Some(a), Some(b)) => a <= b,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == first_key(enrolled, observed),
))]
pub(crate) fn member_key(enrolled: Option<u128>, observed: Option<u128>) -> Option<u128> {
    if leads(enrolled, observed) { enrolled } else { observed }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is None) == (enrollment is None && standing is None),
        out matches Some((id, left, right)) ==> first_key(enrollment, standing) == Some(id)
            && left == (enrollment == Some(id)) && right == (standing == Some(id)),
))]
pub(crate) fn advance(enrollment: Option<u128>, standing: Option<u128>) -> Option<(u128, bool, bool)> {
    match member_key(enrollment, standing) {
        None => None,
        Some(id) => Some((id, leads(enrollment, standing), leads(standing, enrollment))),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == belongs(enrolled, damaged),
))]
pub(crate) fn include(enrolled: bool, damaged: bool) -> bool {
    enrolled || damaged
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match observed { None => unborn, Some(value) => value },
))]
pub(crate) fn standing_or_unborn<T>(observed: Option<T>, unborn: T) -> T {
    match observed { Some(value) => value, None => unborn }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) == belongs(enrolled, damaged),
        out matches Some(value) ==> value == match observed { Some(head) => head, None => unborn },
))]
pub(crate) fn member_standing<T>(enrolled: bool, damaged: bool, observed: Option<T>, unborn: T) -> Option<T> {
    if include(enrolled, damaged) {
        Some(standing_or_unborn(observed, unborn))
    } else {
        None
    }
}
