//! A search by time ends at the edge between the versions that the time has seen and those that it has not.
//!
//! The searches in `History::select_time` and `History::first_surviving_version_at_or_after` begin one, read the recorded time of
//! each version that it asks for, tell it, and return its answer. A round keeps the search sound and leaves fewer versions, so it
//! ends, and at the end the answer is the one that [`last_seen`] or [`first_reached`] names.
//!
//! Read and not proved: that the two loops do no more than that (shells `hosted-history-basis` and `version-time`), and [`clocked`].

use crate::basis::RestoreLink;
use crate::coord::Version;
use crate::time_search::*;
use crate::time_span::stretch;
use crate::timestamp::Timestamp;
use vstd::prelude::*;

verus! {

/// TIME-SEARCH-1: a read as of an instant ends at the last version that the instant has seen, and leaves out no later one.
fn a_round_finds_the_last_version_seen<F: Fn(Version) -> Option<Timestamp>>(
    search: LastSeen, read: F, head: Version, Ghost(restores): Ghost<Seq<RestoreLink>>, Ghost(first): Ghost<Version>, Ghost(last): Ghost<Version>,
) -> (out: Result<Version, LastSeen>)
    requires
        clocked(head, restores),
        stretch(head, restores, search.asked, first, last),
        search.sound(first.0, last.0),
        forall|at: Version| read.requires((at,)),
        forall|at: Version, time: Option<Timestamp>| read.ensures((at,), time) ==> time == recorded(at.0),
    ensures
        out matches Ok(at) ==> last_seen(first.0, last.0, search.asked, at.0),
        out matches Err(next) ==> next.asked == search.asked && next.sound(first.0, last.0)
            && next.left.last - next.left.first < search.left.last - search.left.first,
{
    match search.next() {
        Some(at) => Err(search.told(at, read(at))),
        None => Ok(search.answer()),
    }
}

/// TIME-SEARCH-2: a bound in time ends at the first version that reaches it, and at none only where no version does.
fn a_round_finds_the_first_version_that_reaches<F: Fn(Version) -> Option<Timestamp>>(
    search: FirstReached, read: F, head: Version, Ghost(restores): Ghost<Seq<RestoreLink>>, Ghost(first): Ghost<Version>, Ghost(last): Ghost<Version>,
) -> (out: Result<Option<Version>, FirstReached>)
    requires
        clocked(head, restores),
        stretch(head, restores, search.asked, first, last),
        search.sound(first.0, last.0),
        forall|at: Version| read.requires((at,)),
        forall|at: Version, time: Option<Timestamp>| read.ensures((at,), time) ==> time == recorded(at.0),
    ensures
        out matches Ok(found) ==> first_reached(first.0, last.0, search.asked, found),
        out matches Err(next) ==> next.asked == search.asked && next.sound(first.0, last.0) && next.unknown() < search.unknown(),
{
    match search.next() {
        Some(at) => Err(search.told(at, read(at))),
        None => Ok(search.answer()),
    }
}

/// TIME-SEARCH-3: at one instant one version counts.
proof fn one_version_counts_at_an_instant(first: u64, last: u64, asked: Timestamp, one: u64, other: u64)
    requires last_seen(first, last, asked, one), last_seen(first, last, asked, other),
    ensures one == other,
{
}

}
