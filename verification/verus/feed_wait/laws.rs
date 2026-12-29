//! An idle feed misses no version.

use super::feed_wait::{FeedWait, Window};
use super::watched::{Gaps, Look, WatchChange};
use vstd::prelude::*;

verus! {

pub(crate) open spec fn taken(windows: Seq<Window>, version: u64) -> bool {
    exists|k: int| 0 <= k < windows.len() && (#[trigger] windows[k]).holds(version)
}

/// FEED-WAIT-1: over any run of heads, each version above the earlier cursor of the feed and through a head that it found
/// lies in a window that it looked at. A head that goes back takes nothing away.
fn every_new_version_is_looked_at(
    observed: u64, witnessed: Option<u64>, heads: &Vec<u64>,
) -> (windows: Ghost<Seq<Window>>)
    ensures forall|i: int, version: u64| 0 <= i < heads@.len() && FeedWait::start(observed, witnessed) < version
        && version <= #[trigger] heads@[i] ==> #[trigger] taken(windows@, version),
{
    let mut wait = FeedWait::begin(observed, witnessed, None);
    let ghost mut windows: Seq<Window> = Seq::empty();
    let ghost start = FeedWait::start(observed, witnessed);
    let mut i: usize = 0;
    while i < heads.len()
        invariant
            i <= heads@.len(),
            start == FeedWait::start(observed, witnessed),
            forall|k: int| 0 <= k < i ==> #[trigger] heads@[k] <= wait.looked_through(),
            forall|version: u64| start < version && version <= wait.looked_through() ==> #[trigger] taken(windows, version),
        decreases heads@.len() - i,
    {
        let ghost before = windows;
        let ghost looked = wait.looked_through();
        let window = wait.look(heads[i]);
        proof {
            windows = before.push(window);
            assert forall|version: u64| start < version && version <= wait.looked_through()
                implies #[trigger] taken(windows, version) by
            {
                if version <= looked {
                    assert(taken(before, version));
                    let k = choose|k: int| 0 <= k < before.len() && (#[trigger] before[k]).holds(version);
                    assert(windows[k] == before[k]);
                } else {
                    assert(windows[before.len() as int] == window);
                    assert(window.holds(version));
                }
            }
        }
        i += 1;
    }
    Ghost(windows)
}

/// The registrations of a posting that no withdrawal has answered yet.
#[verifier::opaque]
pub open spec fn standing(changes: Seq<WatchChange>) -> int
    decreases changes.len(),
{
    if changes.len() == 0 { 0 } else {
        standing(changes.drop_last()) + if changes.last() is Register { 1int } else { -1int }
    }
}

/// FEED-WAIT-2: whatever the order of registrations and withdrawals, a posting stands exactly while a registration does.
/// So no feed that detaches takes the wake of another one with it.
fn a_posting_stands_while_a_registration_does(changes: &Vec<WatchChange>) -> (out: Option<usize>)
    ensures out matches Some(count) ==> count == standing(changes@),
{
    assert(standing(changes@.take(0)) == 0) by { reveal(standing); }
    let mut count: usize = 0;
    let mut i: usize = 0;
    while i < changes.len()
        invariant i <= changes@.len(), count == standing(changes@.take(i as int)),
        decreases changes@.len() - i,
    {
        proof {
            let next = changes@.take(i + 1);
            assert(next.drop_last() =~= changes@.take(i as int));
            assert(next.last() == changes@[i as int]);
            assert(standing(next) == standing(changes@.take(i as int))
                + if changes@[i as int] is Register { 1int } else { -1int }) by {
                reveal(standing);
            }
        }
        match changes[i].counted(count) {
            Some(next) => { count = next; }
            None => { return None; }
        }
        i += 1;
    }
    assert(changes@.take(i as int) =~= changes@);
    Some(count)
}

/// FEED-WAIT-3: a feed never sleeps past a new version whose addresses may leave a change out.
fn an_uncertain_version_goes_back_to_the_page(wait: &mut FeedWait, applied: u64, gaps: Gaps) -> (out: Look)
    ensures
        old(wait).looked_through() < applied && gaps.may_miss(old(wait).looked_through()) ==> out is Judge,
        old(wait).looked_through() < applied ==> !(out is Nothing),
{
    let window = wait.look(applied);
    gaps.look(window.after, window.through)
}

}
