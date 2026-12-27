//! Where the segments and the records of the embedded log stand, what an append and a barrier may do, and when a checkpoint is due.
//!
//! `verification/verus/w33_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// An ended segment beside the first position of the one after it.
pub(super) enum Reach {
    /// It holds records up to there.
    Holds,
    /// It ended before its first record.
    Empty,
    /// It begins behind the one after it.
    Disorder,
}

/// What the log said of an append that failed.
pub(super) enum Said {
    Busy,
    Fenced,
    /// Any other refusal, which is definite.
    Refused,
    /// The append may have taken effect.
    Unknown,
}

/// What follows where the log took nothing.
pub(super) enum Unsent {
    /// The writer has no room yet.
    Wait,
    Superseded,
    NotSent,
}

/// What a sent append came to when it was not held.
pub(super) enum Failure {
    Superseded,
    Excluded,
    Unknown,
}

pub(super) enum Admission {
    NotSent,
    OutOfOrder,
    TooLarge,
    Fits,
}

/// What a barrier does where no claim is unsettled.
pub(super) enum Barrier {
    /// Nothing waits, and the last decision is held.
    Held,
    NotSent,
    Write,
}

/// One record of a page, for a replay that stands at a position.
pub(super) enum Delivery {
    /// The replay is at its end.
    Behind,
    /// The page goes on from another position.
    Gap,
    Opening,
    Decision,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn full_handover(through: u64, end: u64) -> bool { through == end }

/// The position `count` records after `at`, if the log has one.
pub open spec fn next_at(at: int, count: int) -> Option<u64> {
    if at + count <= u64::MAX { Some((at + count) as u64) } else { None }
}

/// The sequence behind the record at `last` of a segment that begins at `base` with an opening on `opens`.
pub open spec fn sequence_at(opens: u64, base: u64, last: u64) -> Option<u64> {
    if base <= last { next_at(opens as int, last - base) } else { None }
}

pub open spec fn least(one: int, other: int) -> int {
    if one <= other { one } else { other }
}

pub(super) open spec fn reaches(start: u64, next: u64) -> Reach {
    if start < next { Reach::Holds } else if start == next { Reach::Empty } else { Reach::Disorder }
}

pub(super) open spec fn delivered(at: u64, next: u64, found: u64, base: u64) -> Delivery {
    if at == next {
        Delivery::Behind
    } else if found != at {
        Delivery::Gap
    } else if at == base {
        Delivery::Opening
    } else {
        Delivery::Decision
    }
}

pub(super) open spec fn admitted(open: bool, in_order: bool, full: bool, bytes: usize, most: usize) -> Admission {
    if !open {
        Admission::NotSent
    } else if !in_order {
        Admission::OutOfOrder
    } else if full || bytes > most {
        Admission::TooLarge
    } else {
        Admission::Fits
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    at == 0 ==> out is None,
    at > 0 ==> out == Some((at - 1) as u64),
))]
pub(super) fn position_before(at: u64) -> Option<u64> {
    if at == 0 { None } else { Some(at - 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == next_at(at as int, count as int)))]
pub(super) fn position_after(at: u64, count: usize) -> Option<u64> {
    let count = count as u64;
    if count <= u64::MAX - at { Some(at + count) } else { None }
}

/// The opening of a segment is no decision, and every record behind it is one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == sequence_at(opens, base, last)))]
pub(super) fn tail_sequence(opens: u64, base: u64, last: u64) -> Option<u64> {
    if last < base {
        return None;
    }
    let behind = last - base;
    if behind <= u64::MAX - opens { Some(opens + behind) } else { None }
}

/// A checkpoint can replace its predecessor only at the exact signed end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == full_handover(through, end)))]
pub(super) fn covers_end(through: u64, end: u64) -> bool {
    through == end
}

/// The first position that no root covers. The image that the log was created over covers position zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    through is None ==> out == Some(1u64),
    through matches Some(at) ==> out == next_at(at as int, 1),
))]
pub(super) fn first_uncovered(through: Option<u64>) -> Option<u64> {
    match through {
        None => Some(1),
        Some(at) => if at < u64::MAX { Some(at + 1) } else { None },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reaches(start, next)))]
pub(super) fn reach(start: u64, next: u64) -> Reach {
    if start > next {
        Reach::Disorder
    } else if start == next {
        Reach::Empty
    } else {
        Reach::Holds
    }
}

/// Spend a keeper silence interval only if another seal can follow it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (attempt + 1 < limit)))]
pub(super) fn another_seal(attempt: usize, limit: usize) -> bool {
    attempt < limit && attempt + 1 < limit
}

/// Only a busy writer is worth another attempt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Wait <==> said is Busy && attempts < most,
    out is Superseded <==> said is Fenced,
))]
pub(super) fn unsent(said: Said, attempts: usize, most: usize) -> Unsent {
    match said {
        Said::Busy => if attempts < most { Unsent::Wait } else { Unsent::NotSent },
        Said::Fenced => Unsent::Superseded,
        Said::Refused | Said::Unknown => Unsent::NotSent,
    }
}

/// A definite refusal settles that the append is not in the log. Every other failure settles nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unknown <==> said is Unknown,
    out is Superseded <==> said is Fenced,
))]
pub(super) fn failure(said: Said) -> Failure {
    match said {
        Said::Fenced => Failure::Superseded,
        Said::Busy | Said::Refused => Failure::Excluded,
        Said::Unknown => Failure::Unknown,
    }
}

/// The bytes that wait for a barrier once one more record joins them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == least(held + body + overhead, usize::MAX as int)))]
pub(super) fn buffered(held: usize, body: usize, overhead: usize) -> usize {
    if body <= usize::MAX - held && overhead <= usize::MAX - held - body { held + body + overhead } else { usize::MAX }
}

/// `full` says that the append holds as many records as it may.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == admitted(open, in_order, full, bytes, most)))]
pub(super) fn admission(open: bool, in_order: bool, full: bool, bytes: usize, most: usize) -> Admission {
    if !open {
        return Admission::NotSent;
    }
    if !in_order {
        return Admission::OutOfOrder;
    }
    if full || bytes > most { Admission::TooLarge } else { Admission::Fits }
}

/// A log without a writer holds nothing more, so its barrier confirms nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Write <==> !empty,
    out is Held <==> empty && open,
))]
pub(super) fn barrier(empty: bool, open: bool) -> Barrier {
    if !empty {
        Barrier::Write
    } else if open {
        Barrier::Held
    } else {
        Barrier::NotSent
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == least(appended + bytes, u64::MAX as int)))]
pub(super) fn grown(appended: u64, bytes: usize) -> u64 {
    let bytes = bytes as u64;
    if bytes <= u64::MAX - appended { appended + bytes } else { u64::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == delivered(at, next, found, base)))]
pub(super) fn delivery(at: u64, next: u64, found: u64, base: u64) -> Delivery {
    if at == next {
        return Delivery::Behind;
    }
    if found != at {
        return Delivery::Gap;
    }
    if at == base { Delivery::Opening } else { Delivery::Decision }
}

/// Whether the segments with the open one, or the bytes or decisions since the root, reached their limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> spans + 1 >= segments || appended >= bytes || past_root >= records,
))]
pub(super) fn compacts(spans: usize, segments: usize, appended: u64, bytes: u64, past_root: u64, records: u64) -> bool {
    segments == 0 || spans >= segments - 1 || appended >= bytes || past_root >= records
}
