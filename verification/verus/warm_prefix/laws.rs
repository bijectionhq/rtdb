// The prefix that a writer goes on from (`rtdb_writer` `take_reusable_prewarmed`).
use crate::warm_prefix::{Branch, Warm, WonLog, reusable};
use vstd::prelude::*;

verus! {

/// Every position after the won root's image is in the reused prefix or still ahead of it in the won log.
pub(crate) fn a_reused_prefix_leaves_no_gap(warm: Warm, won: WonLog, same_root: bool, branch: Option<Branch>, at: u64)
    requires won.opened < at <= won.through,
{
    let reused = reusable(warm, won, same_root, branch);
    assert(reused ==> (warm.image->0 < at <= warm.head || warm.head < at <= won.through));
}

/// A prefix that ran past the won log, or that holds a record of a later writer, is replayed again even from the same root.
pub(crate) fn a_prefix_of_another_log_is_not_reused(warm: Warm, won: WonLog, same_root: bool, branch: Option<Branch>)
    requires warm.head > won.through || warm.epoch > won.epoch,
{
    let reused = reusable(warm, won, same_root, branch);
    assert(!reused);
}

/// Only the root itself is reused while an inherited erase is owed.
pub(crate) fn an_owed_erase_needs_the_same_root(warm: Warm, won: WonLog, branch: Branch)
    requires branch.owes,
{
    let reused = reusable(warm, won, false, Some(branch));
    assert(!reused);
}

}
