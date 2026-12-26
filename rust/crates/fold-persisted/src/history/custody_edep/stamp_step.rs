//! Ordinary custody stamps compared with the last version and its erasure bound.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Rise { Higher, Held, Twice, Late }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn admissible(at: u64, last: u64) -> bool { at > 0 && last <= at }

pub(crate) open spec fn update(last: u64, held: u64, at: u64, stamp: u64) -> Rise {
    if !admissible(at, last) { Rise::Late }
    else if stamp <= held { Rise::Held }
    else if last == at { Rise::Twice }
    else { Rise::Higher }
}

pub(crate) open spec fn ordinary(tip: Option<(u64, u64)>, at: u64, stamp: u64) -> Rise {
    match tip {
        None => if at == 0 { Rise::Late } else { Rise::Higher },
        Some((last, held)) => update(last, held, at, stamp),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (at > 0),
))]
pub(crate) fn has_version(at: u64) -> bool {
    at != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> admissible(at, last),
))]
pub(crate) fn can_follow(at: u64, last: u64) -> bool {
    has_version(at) && at >= last
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (stamp <= held),
))]
pub(crate) fn covers_stamp(held: u64, stamp: u64) -> bool {
    held >= stamp
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires last <= at,
    ensures out == if last == at { Rise::Twice } else { Rise::Higher },
))]
pub(crate) fn increase(last: u64, at: u64) -> Rise {
    if last == at { Rise::Twice } else { Rise::Higher }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires admissible(at, last),
    ensures out == update(last, held, at, stamp),
))]
pub(crate) fn offer(last: u64, held: u64, at: u64, stamp: u64) -> Rise {
    if covers_stamp(held, stamp) { Rise::Held } else { increase(last, at) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == update(last, held, at, stamp),
))]
pub(crate) fn against_tip(last: u64, held: u64, at: u64, stamp: u64) -> Rise {
    if can_follow(at, last) { offer(last, held, at, stamp) } else { Rise::Late }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ordinary(None, at, 0),
))]
pub(crate) fn first_offer(at: u64) -> Rise {
    if has_version(at) { Rise::Higher } else { Rise::Late }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ordinary(tip, at, stamp),
))]
pub(crate) fn classify(tip: Option<(u64, u64)>, at: u64, stamp: u64) -> Rise {
    match tip {
        None => first_offer(at),
        Some((last, held)) => against_tip(last, held, at, stamp),
    }
}
