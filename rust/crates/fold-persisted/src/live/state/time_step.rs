//! What a batch time that was once looked up proves about the positions after it.
//!
//! The batch at a position is the last one at or below it. A batch at `start` and no other through `through` answer every
//! position from `start` to `through`, and no position beyond. [`predecessors`] makes such ranges from the batch times that
//! leave the live index, and [`known`] answers from one.
//!
//! `verification/verus/live_cut` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Batch times from the newest to the oldest, none above the boundary.
pub(super) open spec fn newest_first<T>(times: Seq<(u64, T)>, boundary: u64) -> bool {
    &&& forall|i: int| 0 <= i < times.len() ==> (#[trigger] times[i]).0 <= boundary
    &&& forall|i: int, j: int| 0 <= i < j < times.len() ==> (#[trigger] times[j]).0 < (#[trigger] times[i]).0
}

/// No batch lies after `start` and at or below `through`.
pub(super) open spec fn alone<T>(times: Seq<(u64, T)>, start: u64, through: u64) -> bool {
    forall|i: int| 0 <= i < times.len() ==> !(start < (#[trigger] times[i]).0 <= through)
}

}

/// Each of `times` with the last position that it is the predecessor of, up to `boundary`: `(start, through, time)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@.len() == times@.len(),
    forall|i: int| 0 <= i < times@.len() ==> (#[trigger] out@[i]).0 == times@[i].0 && out@[i].2 == times@[i].1,
    newest_first(times@, boundary) ==> forall|i: int| 0 <= i < times@.len() ==>
        (#[trigger] out@[i]).0 <= out@[i].1 <= boundary && alone(times@, out@[i].0, out@[i].1),
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sum in range.")]
pub(super) fn predecessors<T: Copy>(times: &[(u64, T)], boundary: u64) -> Vec<(u64, u64, T)> {
    let mut out: Vec<(u64, u64, T)> = Vec::new();
    let mut through = boundary;
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= times@.len(), out@.len() == i,
            forall|k: int| 0 <= k < i ==> (#[trigger] out@[k]).0 == times@[k].0 && out@[k].2 == times@[k].1,
            through == (if i == 0 { boundary as int } else if times@[i - 1].0 == 0 { 0 } else { times@[i - 1].0 - 1 }),
            newest_first(times@, boundary) ==> forall|k: int| 0 <= k < i ==>
                (#[trigger] out@[k]).0 <= out@[k].1 <= boundary && alone(times@, out@[k].0, out@[k].1),
        decreases times@.len() - i,
    ))]
    while i < times.len() {
        let row = times[i];
        let at = row.0;
        #[cfg(verus_keep_ghost)]
        proof! {
            if newest_first(times@, boundary) {
                assert(times@[i as int].0 <= boundary);
                if i > 0 { assert(times@[i as int].0 < times@[i - 1].0); }
                assert forall|j: int| 0 <= j < times@.len() implies !(at < (#[trigger] times@[j]).0 <= through) by {
                    if j < i - 1 { assert(times@[i - 1].0 < times@[j].0); }
                    if j > i { assert(times@[j].0 < times@[i as int].0); }
                }
            }
        }
        out.push((at, through, row.1));
        through = if at == 0 { 0 } else { at - 1 };
        i += 1;
    }
    out
}

/// Whether rows of a transaction at `next` can follow those of a table whose last transaction was at `last`. The rows of a
/// table are read in the order of their appends, so an earlier time would put a row below one that it replaced.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (last is Some ==> last->0 <= next)))]
pub(super) fn may_follow(last: Option<i64>, next: i64) -> bool {
    match last { Some(last) => last <= next, None => true }
}

/// Whether an erase at `erase` can reach a version. An erase of exact versions writes no event, so its own position counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (version <= erase)))]
pub(super) fn reached(version: u64, erase: u64) -> bool { version <= erase }

/// The end of a range after the same batch was found for `through` too.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if end < through { through } else { end }))]
pub(super) fn reaches(end: u64, through: u64) -> u64 { if end < through { through } else { end } }

/// What the last range that starts at or below `at` says of `at`. None says that it proves nothing there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) <==> (range is Some && at <= (range->0).1),
    (out == Some(None)) <==> (range is Some && at <= (range->0).1 && (range->0).2 is None),
    out matches Some(row) ==> row == match (range->0).2 {
        Some(time) => Some(((range->0).0, time)),
        None => None,
    },
))]
pub(super) fn known<T>(range: Option<(u64, u64, Option<T>)>, at: u64) -> Option<Option<(u64, T)>> {
    match range {
        Some((start, end, time)) => if at <= end {
            Some(match time { Some(time) => Some((start, time)), None => None })
        } else {
            None
        },
        None => None,
    }
}

/// Whether a full history keeps a range: it answers for the crossing or for the position before it, the two that the next
/// search of the time line asks first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (crossing is Some && start <= crossing->0 && crossing->0 <= end + 1),
    crossing matches Some(at) ==> (start <= end ==> (out <==>
        (start <= at <= end || (at > 0 && start <= at - 1 <= end)))),
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the difference in range.")]
pub(super) fn guards(start: u64, end: u64, crossing: Option<u64>) -> bool {
    match crossing {
        Some(at) => start <= at && (at == 0 || at - 1 <= end),
        None => false,
    }
}

/// The position whose predecessor the files hold for `at`. They hold no batch above `flushed`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if at <= flushed { at } else { flushed }))]
pub(super) fn filed(at: u64, flushed: u64) -> u64 { if at <= flushed { at } else { flushed } }
