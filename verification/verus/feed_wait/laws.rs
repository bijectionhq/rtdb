//! An idle feed misses no version.

use super::feed_wait::{FeedWait, Window};
use vstd::prelude::*;

verus! {

pub open spec fn taken(windows: Seq<Window>, version: u64) -> bool {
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
    let mut wait = FeedWait::begin(observed, witnessed, None, false);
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

}
