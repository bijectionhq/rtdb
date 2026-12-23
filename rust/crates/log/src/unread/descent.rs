//! The steps from the end of a log down to the segment that holds one position.
//!
//! Each step must lead to an older segment, so a descent ends. A segment holds the position only between its own base and
//! end.
//!
//! `verification/verus/loss_accounting` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The segment from `base` through `last` holds the position.
// lean-link: unread_descent = RTDB.Reclaim.UnreadDisposal.Chain.Segment.holds
pub open spec fn holds(base: u64, last: u64, position: u64) -> bool {
    base <= position && position <= last
}

} // verus!

#[derive(Clone, Copy)]
pub enum Descent {
    /// The segment holds the position.
    Holds,
    /// The position lies below the segment.
    Older,
    /// The segment does not lie below the one before it, or no segment holds the position.
    Broken,
}

/// The step at a segment from `base` through `end`, on the way to `at`. `above` is the base of the segment that led here.
/// Two empty segments can share a base, and nothing else can fail to move down.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Holds ==> holds(base, end, at),
        out is Older ==> at < base,
        !(out is Broken) ==> (above matches Some(newer) ==> base <= newer && end < newer),
        out is Broken ==> (above matches Some(newer) && (base > newer || end >= newer)) || (base <= at && end < at),
))]
pub fn descend(above: Option<u64>, base: u64, end: u64, at: u64) -> Descent {
    let below = match above {
        Some(newer) => base <= newer && end < newer,
        None => true,
    };
    if !below { return Descent::Broken; }
    if at < base {
        Descent::Older
    } else if at <= end {
        Descent::Holds
    } else {
        Descent::Broken
    }
}

/// What a segment on record is for a position below a lost segment.
#[derive(Clone, Copy)]
pub enum BesideLost {
    /// It is newer than the lost one. A head swap that lost left it on record, and it holds nothing.
    Newer,
    /// It holds positions of the lost segment, which one log cannot have.
    Overlaps,
    /// It ends before the lost one begins.
    Older,
}

/// A segment on record from `base` through `end`, beside a lost one that begins at `lost_base`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Newer <==> base > lost_base,
        out is Older <==> base <= lost_base && end < lost_base,
))]
pub fn beside_lost(base: u64, end: u64, lost_base: u64) -> BesideLost {
    if base > lost_base {
        BesideLost::Newer
    } else if end >= lost_base {
        BesideLost::Overlaps
    } else {
        BesideLost::Older
    }
}

/// Whether the older segment that ends at `end` carries the descent on in place of the one held so far.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (held matches Some(held) ==> held < end)))]
pub fn carries_on(held: Option<u64>, end: u64) -> bool {
    match held {
        Some(held) => held < end,
        None => true,
    }
}
