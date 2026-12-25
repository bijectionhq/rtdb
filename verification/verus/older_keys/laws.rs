//! What a pass over older keys may rest on.

use crate::{key_step::{Barrier, Key, opens}, older_keys::*};
use vstd::prelude::*;

verus! {

/// The decisions in the order of the driver. A pass begins only with a published root, only below a segment of this
/// database that both regions and the keepers let go, and no position of it comes after the limit or reaches the walk.
pub(crate) fn a_pass_begins_only_below_a_purged_segment(
    seen: Seen, below: Below, next_base: u64, limit: u64, covered: bool, accounted: bool, key: Key, keepers: Keepers,
) -> (out: Option<Barrier>)
    ensures
        out matches Some(barrier) ==> {
            &&& published(seen.root) && !seen.lost && seen.whole
            &&& barrier.end <= limit && barrier.end < next_base
            &&& key is Tombstoned && keepers is Without
            &&& !(below matches Below::Checkpoint { same_database, .. } && !same_database)
        },
{
    if !stands(seen) { return None; }
    let found = match barrier(below, next_base) {
        Some(found) => found,
        None => return None,
    };
    if !opens(found, limit, covered, accounted) || !purged(key, keepers) { return None; }
    Some(found)
}

}
