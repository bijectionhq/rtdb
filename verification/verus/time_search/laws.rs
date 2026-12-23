//! A search by time ends at the edge between the versions that the time has seen and those that it has not.

use crate::time_search::Candidates;
use vstd::prelude::*;

verus! {

/// Whether the clock at `asked` has seen a version with this recorded time. A version that no data time reaches comes first.
pub(crate) open spec fn seen(time: Option<i64>, asked: i64) -> bool { time matches Some(at) ==> at <= asked }

pub(crate) open spec fn reaches(time: Option<i64>, asked: i64) -> bool { time matches Some(at) && at >= asked }

/// The recorded times of a surviving span never go down, and none is missing after the first that is there.
pub(crate) open spec fn in_order(times: Seq<Option<i64>>) -> bool {
    forall|v: int, w: int| 0 <= v <= w < times.len() && (#[trigger] times[v]) is Some
        ==> (#[trigger] times[w]) is Some && times[v]->Some_0 <= times[w]->Some_0
}

/// TIME-SEARCH-1: a read as of an instant takes the last version that the instant has seen, and leaves out no later one.
pub(crate) fn an_instant_takes_the_last_version_that_it_has_seen(times: &Vec<Option<i64>>, first: u64, last: u64, asked: i64) -> (found: u64)
    requires first <= last < times@.len(), in_order(times@), seen(times@[first as int], asked),
    ensures
        first <= found <= last,
        seen(times@[found as int], asked),
        forall|w: int| found < w <= last ==> !seen(#[trigger] times@[w], asked),
{
    let count = times.len();
    let mut left = Candidates { first, last };
    loop
        invariant
            count == times@.len(), in_order(times@),
            first <= left.first <= left.last <= last < count,
            seen(times@[left.first as int], asked),
            forall|w: int| left.last < w <= last ==> !seen(#[trigger] times@[w], asked),
        decreases left.last - left.first,
    {
        let at = match left.far() { Some(at) => at, None => { return left.first; } };
        let known = match times[at as usize] { Some(time) => time <= asked, None => true };
        proof {
            if !known {
                assert forall|w: int| at <= w <= last implies !seen(#[trigger] times@[w], asked) by {
                    assert(times@[at as int] is Some);
                }
            }
        }
        left = left.after_seen(at, known);
    }
}

/// TIME-SEARCH-2: a bound in time becomes the first version that reaches it, and none only where no version does. The hint of
/// an earlier search changes which versions are asked for, never the answer.
pub(crate) fn a_time_is_reached_first_at_one_version(times: &Vec<Option<i64>>, first: u64, last: u64, hint: u64, asked: i64) -> (found: Option<u64>)
    requires first <= last < times@.len(), in_order(times@),
    ensures
        match found {
            Some(at) => first <= at <= last && reaches(times@[at as int], asked)
                && forall|w: int| first <= w < at ==> !reaches(#[trigger] times@[w], asked),
            None => forall|w: int| first <= w <= last ==> !reaches(#[trigger] times@[w], asked),
        },
{
    let count = times.len();
    let mut left = Candidates { first, last };
    if first <= hint && hint <= last {
        let reached = match times[hint as usize] { Some(time) => time >= asked, None => false };
        proof { up_to(times@, hint as int, asked); }
        left = left.after_reached(hint, reached);
        if reached {
            if left.first < hint {
                let before = hint - 1;
                let earlier = match times[before as usize] { Some(time) => time >= asked, None => false };
                proof { up_to(times@, before as int, asked); }
                left = left.after_reached(before, earlier);
            }
            if left.first == hint { return Some(hint); }
        }
    }
    loop
        invariant
            count == times@.len(), in_order(times@),
            first <= left.first <= left.last <= last < count,
            left.last == last || reaches(times@[left.last as int], asked),
            forall|w: int| first <= w < left.first ==> !reaches(#[trigger] times@[w], asked),
        decreases left.last - left.first,
    {
        let at = match left.middle() {
            Some(at) => at,
            None => {
                return match times[left.first as usize] {
                    Some(time) => if time >= asked { Some(left.first) } else { None },
                    None => None,
                };
            },
        };
        let reached = match times[at as usize] { Some(time) => time >= asked, None => false };
        proof { up_to(times@, at as int, asked); }
        left = left.after_reached(at, reached);
    }
}

/// Before a version that does not reach a time, none does.
proof fn up_to(times: Seq<Option<i64>>, at: int, asked: i64)
    requires in_order(times), 0 <= at < times.len(),
    ensures !reaches(times[at], asked) ==> forall|w: int| 0 <= w <= at ==> !reaches(#[trigger] times[w], asked),
{
}

}
