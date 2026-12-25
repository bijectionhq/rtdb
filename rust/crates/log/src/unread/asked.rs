//! Which uncovered positions a caller asks about, and which ones it leaves out.
//!
//! `verification/verus/asked_history` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use {super::accounting::within, vstd::prelude::*};

use super::accounting;

/// Which uncovered positions must be accounted for.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Asked {
    /// A living relative can miss an erase in any of them.
    Every,
    /// Nobody else can read the family. Only the last segment is asked about, which the disposal could have certified: an
    /// outage there must not end as a recorded loss.
    LastSegment,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn covers(ranges: Seq<(u64, u64)>, position: int) -> bool {
    exists|i: int| 0 <= i < ranges.len() && within(Some(#[trigger] ranges[i]), position)
}

/// A caller needs an answer for `position`, where the last segment starts at `last_from`.
pub open spec fn needs(asked: Asked, last_from: Option<u64>, position: int) -> bool {
    match asked {
        Asked::Every => true,
        Asked::LastSegment => last_from matches Some(from) && from <= position,
    }
}

proof fn one_more(ranges: Seq<(u64, u64)>, range: (u64, u64), position: int)
    ensures covers(ranges.push(range), position) == (covers(ranges, position) || within(Some(range), position)),
{
    let longer = ranges.push(range);
    if covers(ranges, position) {
        let i = choose|i: int| 0 <= i < ranges.len() && within(Some(#[trigger] ranges[i]), position);
        assert(longer[i] == ranges[i]);
    }
    if within(Some(range), position) { assert(longer[ranges.len() as int] == range); }
    if covers(longer, position) {
        let i = choose|i: int| 0 <= i < longer.len() && within(Some(#[trigger] longer[i]), position);
        if i < ranges.len() { assert(longer[i] == ranges[i]); }
    }
}

}

/// `ranges` with `range` behind it, when there is one.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures forall|p: int| #[trigger] covers(final(ranges)@, p) == (covers(old(ranges)@, p) || within(range, p)),
))]
fn append(ranges: &mut Vec<(u64, u64)>, range: Option<(u64, u64)>) {
    if let Some(range) = range {
        ranges.push(range);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|p: int| #[trigger] covers(ranges@, p) == (covers(old(ranges)@, p) || within(Some(range), p)) by {
                one_more(old(ranges)@, range, p);
            }
        }
    }
}

/// The part of `ranges` that `asked` needs, and the part that it leaves out, where the last segment starts at `last_from`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|p: int| #[trigger] covers(out.0@, p) == (covers(ranges@, p) && needs(asked, last_from, p)),
        forall|p: int| #[trigger] covers(out.1@, p) == (covers(ranges@, p) && !needs(asked, last_from, p)),
))]
pub(super) fn split_asked(
    asked: Asked, ranges: &[(u64, u64)], last_from: Option<u64>,
) -> (Vec<(u64, u64)>, Vec<(u64, u64)>) {
    let from = match asked {
        Asked::Every => Some(0),
        Asked::LastSegment => last_from,
    };
    let (mut needed, mut left_out) = (Vec::new(), Vec::new());
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= ranges@.len(),
            from == (if asked is Every { Some(0u64) } else { last_from }),
            forall|p: int| #[trigger] covers(needed@, p) == (covers(ranges@.take(at as int), p) && needs(asked, last_from, p)),
            forall|p: int| #[trigger] covers(left_out@, p) == (covers(ranges@.take(at as int), p) && !needs(asked, last_from, p)),
        decreases ranges@.len() - at,
    ))]
    while at < ranges.len() {
        let range = ranges[at];
        let (asked_part, rest) = match from {
            Some(from) => accounting::split(range, from),
            None => (None, Some(range)),
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(ranges@.take(at + 1) =~= ranges@.take(at as int).push(range));
            assert forall|p: int| #[trigger] covers(ranges@.take(at + 1), p)
                == (covers(ranges@.take(at as int), p) || within(Some(range), p)) by {
                one_more(ranges@.take(at as int), range, p);
            }
            assert forall|p: int| within(asked_part, p) == (within(Some(range), p) && needs(asked, last_from, p)) by {}
            assert forall|p: int| within(rest, p) == (within(Some(range), p) && !needs(asked, last_from, p)) by {}
        }
        append(&mut needed, asked_part);
        append(&mut left_out, rest);
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(ranges@.take(at as int) =~= ranges@); }
    (needed, left_out)
}
