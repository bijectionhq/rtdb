//! Laws of the head that a followed replica shows for a read of the present.

use vstd::prelude::*;

use crate::still_head::{Found, still_head};

verus! {

// LAW: the old prefix of a fenced segment is never told as the newest head. `prefix` is what the replica held, and
// `acknowledged` a commit from before the read. The two premises are the log's: a segment that answers a round was not
// fenced before it, and a prefix read from a segment that nobody fenced holds every commit acknowledged before the read.
pub fn a_fenced_prefix_is_not_told_as_the_head(opened: u64, now: u64, answered: bool, fenced: Ghost<bool>, prefix: u64, acknowledged: u64)
    requires
        answered ==> !fenced@,
        !fenced@ ==> acknowledged <= prefix,
{
    if still_head(opened, now, Found::Awake { answered }) {
        assert(answered);
        assert(acknowledged <= prefix);
    }
}

// LAW: a database that woke, parked or moved after the replica opened is followed afresh.
pub fn a_moved_head_is_followed_afresh(opened: u64, now: u64, found: Found)
    requires opened != now,
{
    let stands = still_head(opened, now, found);
    assert(!stands);
}

}
