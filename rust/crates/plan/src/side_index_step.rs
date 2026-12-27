//! The expiration clock and inclusive IID bounds shared by both scan populations.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match recorded {
        Some(at) => at,
        None => system_lower,
    },
))]
pub(super) fn expiration_clock(recorded: Option<i64>, system_lower: i64) -> i64 {
    match recorded {
        Some(time) => time,
        None => system_lower,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Span { All, Empty, Point(u128), Between(u128, u128) }

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn covers(span: Span, iid: u128) -> bool {
    match span {
        Span::All => true,
        Span::Empty => false,
        Span::Point(at) => iid == at,
        Span::Between(first, last) => first <= iid <= last,
    }
}

pub(super) open spec fn bounded(first: u128, last: u128) -> Span {
    if last < first { Span::Empty }
    else if first == last { Span::Point(first) }
    else { Span::Between(first, last) }
}

pub(super) open spec fn population(range: Option<(u128, u128)>) -> Span {
    match range {
        None => Span::All,
        Some(pair) => bounded(pair.0, pair.1),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first > last),
))]
pub(super) fn reversed(first: u128, last: u128) -> bool {
    first > last
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (left == right),
))]
pub(super) fn same_iid(left: u128, right: u128) -> bool {
    left == right
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(first, last),
))]
pub(super) fn closed(first: u128, last: u128) -> Span {
    if reversed(first, last) { Span::Empty }
    else if same_iid(first, last) { Span::Point(first) }
    else { Span::Between(first, last) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == population(range),
))]
pub(super) fn span(range: Option<(u128, u128)>) -> Span {
    match range {
        None => Span::All,
        Some((first, last)) => closed(first, last),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first <= iid),
))]
pub(super) fn above_floor(first: u128, iid: u128) -> bool {
    iid >= first
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (iid <= last),
))]
pub(super) fn below_ceiling(last: u128, iid: u128) -> bool {
    iid <= last
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first <= iid <= last),
))]
pub(super) fn between(first: u128, iid: u128, last: u128) -> bool {
    above_floor(first, iid) && below_ceiling(last, iid)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == covers(population(range), iid),
))]
pub(super) fn may_contain(range: Option<(u128, u128)>, iid: u128) -> bool {
    match span(range) {
        Span::All => true,
        Span::Empty => false,
        Span::Point(at) => same_iid(iid, at),
        Span::Between(first, last) => between(first, iid, last),
    }
}
