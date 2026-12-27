//! Which scheme reaches a cell, and which connection of a set carries a call.
//!
//! `verification/verus/w37_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes of `https`.
pub(super) open spec fn spells_https(text: Seq<u8>) -> bool {
    text.len() == 5 && text[0] == 104 && text[1] == 116 && text[2] == 116 && text[3] == 112 && text[4] == 115
}

pub(super) open spec fn secured(scheme: Option<&[u8]>) -> bool {
    match scheme { Some(text) => spells_https(text@), None => false }
}

/// The numbers of the connections go round.
pub(super) open spec fn next(lane: usize) -> usize {
    if lane == usize::MAX { 0 } else { (lane + 1) as usize }
}

pub(super) open spec fn beyond_first(count: usize) -> usize {
    if count == 0 { 0 } else { (count - 1) as usize }
}

/// The place among the `rest` of the connections. None is the first connection, which every set has.
pub(super) open spec fn placed(lane: usize, rest: usize) -> Option<usize> {
    if rest < usize::MAX && lane as int % (rest + 1) > 0 {
        Some((lane as int % (rest + 1) - 1) as usize)
    } else {
        None
    }
}

}

/// Whether an origin with this scheme authenticates its server.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> secured(scheme)))]
pub(super) fn is_https(scheme: Option<&[u8]>) -> bool {
    match scheme {
        Some(text) => text.len() == 5
            && text[0] == 104 && text[1] == 116 && text[2] == 116 && text[3] == 112 && text[4] == 115,
        None => false,
    }
}

/// The number after `lane`, for a second copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == next(lane)))]
pub(super) fn beside(lane: usize) -> usize {
    if lane < usize::MAX { lane + 1 } else { 0 }
}

/// How many connections a set of `count` opens beside its first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == beyond_first(count)))]
pub(super) fn further(count: usize) -> usize {
    if count > 0 { count - 1 } else { 0 }
}

/// Which of the `rest` connections carries `lane`, or None for the first one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == placed(lane, rest),
        out matches Some(at) ==> at < rest,
))]
pub(super) fn place(lane: usize, rest: usize) -> Option<usize> {
    if rest == usize::MAX {
        return None;
    }
    let at = lane % (rest + 1);
    if at == 0 { None } else { Some(at - 1) }
}
