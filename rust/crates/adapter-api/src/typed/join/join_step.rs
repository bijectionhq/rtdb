//! What names a place of a join on the wire, and which answer is the one that was asked for.
//!
//! `verification/verus/w39_c09_steps` mounts this file and `rust/crates/adapter-api` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the rows of an answer are to the request.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Judged {
    Taken,
    /// More rows than the limit, or one of another width.
    Unasked,
    /// The join goes on, and the answer took it no further.
    Stalled,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The largest place that the wire can name.
pub(super) open spec fn has_word(at: usize) -> bool { at <= 0xffff_ffff }

pub(super) open spec fn standing(rows: usize, limit: u32, wide: bool, more: bool) -> Judged {
    if rows > limit || !wide { Judged::Unasked } else if more && rows == 0 { Judged::Stalled } else { Judged::Taken }
}

}

/// The number that names a relation or a value on the wire. None for one that has no form there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> has_word(at),
    out matches Some(word) ==> word == at,
))]
pub(super) fn word(at: usize) -> Option<u32> {
    if at as u64 <= 0xffff_ffffu64 { Some(at as u32) } else { None }
}

/// The place that a number of the wire names. One that is left out names none, and never the first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> told is Some,
    out matches Some(at) ==> (told matches Some(word) && at == word),
))]
#[allow(clippy::manual_map)] // The contract needs the explicit match.
pub(super) fn place_of(told: Option<u32>) -> Option<usize> {
    match told {
        Some(word) => Some(word as usize),
        None => None,
    }
}

/// Whether a row has exactly the values that the request asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> values == width))]
pub(super) fn is_wide(values: usize, width: usize) -> bool {
    values == width
}

/// What an answer of `rows` rows is to a request for at most `limit`. `wide` says that each row has the width asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == standing(rows, limit, wide, more)))]
pub(super) fn judged(rows: usize, limit: u32, wide: bool, more: bool) -> Judged {
    if rows as u64 > limit as u64 || !wide {
        return Judged::Unasked;
    }
    if more && rows == 0 { Judged::Stalled } else { Judged::Taken }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RankFault {
    MissingInt64,
    OutsideWindow,
}

/// Ranks are one-based. An absent partition limit leaves the upper end unbounded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match rank {
        None => out == Err(RankFault::MissingInt64),
        Some(value) => {
            let inside = value >= 1 && (limit matches Some(k) ==> value <= k);
            &&& (out is Ok <==> inside)
            &&& (out == Err(RankFault::OutsideWindow) <==> !inside)
        },
    },
))]
pub(super) fn rank_step(rank: Option<i64>, limit: Option<u32>) -> Result<(), RankFault> {
    let Some(value) = rank else { return Err(RankFault::MissingInt64) };
    if value < 1 { return Err(RankFault::OutsideWindow); }
    match limit {
        Some(k) if value > k as i64 => Err(RankFault::OutsideWindow),
        _ => Ok(()),
    }
}
